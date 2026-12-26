#!/usr/bin/env python3
"""Read-only Polymarket US Ed25519 WebSocket market-data recorder (gated by Participant Agreement §19).

Refuses to connect unless `--confirm-s19-approved` is explicitly passed after written archival/API
confirmation from Polymarket US. Zero order submission authority.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
from datetime import datetime, timezone
import json
from pathlib import Path
import signal
import sys
import time
from typing import Any, Sequence

import urllib.error
import urllib.parse
import urllib.request

from parquet_sink import (
    DEFAULT_ENV_PATH,
    DEFAULT_MIN_FREE_GIB,
    DiskGuardError,
    MemGuardError,
    ParquetTableSink,
    load_env_0600,
)

PMUS_REST_BASE = "https://api.polymarket.us"
PMUS_WS_URL = "wss://api.polymarket.us/v1/ws/markets"
PMUS_WS_PATH = "/v1/ws/markets"
DEFAULT_OUT_ROOT = Path("/mnt/data/market-data/local/prediction-markets/native-live/polymarket-us")
DEFAULT_DISCOVERY_CATEGORIES = ("crypto", "climate", "finance", "macro", "sports")
DEFAULT_SUBSCRIPTION_TYPES = ("SUBSCRIPTION_TYPE_MARKET_DATA", "SUBSCRIPTION_TYPE_TRADE")
SUBSCRIBE_CHUNK_SIZE = 50
DEFAULT_MAX_SLUGS = 400
MAX_ACTIVE_SUBSCRIBED_SLUGS = 1500

RAW_FRAME_SCHEMA = (
    ("ts_recv_ns", "int64"),
    ("event_type", "string"),
    ("market_slug", "string"),
    ("payload_json", "string"),
)


def polymarket_us_auth_headers(
    api_key_id: str,
    api_secret_b64: str,
    method: str,
    path: str,
    *,
    ts_ms: int | None = None,
) -> dict[str, str]:
    """Build Polymarket US Ed25519 authentication headers."""
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey

    raw_sec = base64.b64decode(api_secret_b64)
    if len(raw_sec) < 32:
        raise ValueError("Polymarket US Ed25519 secret must decode to at least 32 bytes")
    pk = Ed25519PrivateKey.from_private_bytes(raw_sec[:32])
    ts_str = str(int(time.time() * 1000) if ts_ms is None else int(ts_ms))
    sign_path = path.split("?", 1)[0]
    sig = base64.b64encode(pk.sign(f"{ts_str}{method.upper()}{sign_path}".encode("utf-8"))).decode("ascii")
    return {
        "X-PM-Access-Key": api_key_id,
        "X-PM-Timestamp": ts_str,
        "X-PM-Signature": sig,
    }


def _paced_auth_get_json(
    api_key_id: str,
    api_secret_b64: str,
    path_and_query: str,
    *,
    min_interval_s: float = 0.25,
    max_retries: int = 4,
) -> dict[str, Any]:
    backoff = 1.0
    path = path_and_query.split("?", 1)[0]
    url = f"{PMUS_REST_BASE}{path_and_query}"
    for attempt in range(max_retries):
        if attempt > 0:
            time.sleep(backoff)
        hdrs = polymarket_us_auth_headers(api_key_id, api_secret_b64, "GET", path)
        hdrs["User-Agent"] = "pm-polymarket-us-recorder/1.0"
        hdrs["Accept"] = "application/json"
        req = urllib.request.Request(url, headers=hdrs)
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                raw = r.read()
            data = json.loads(raw.decode("utf-8"))
            time.sleep(min_interval_s)
            return data
        except urllib.error.HTTPError as exc:
            if exc.code == 429 or 500 <= exc.code < 600:
                ra = exc.headers.get("Retry-After")
                backoff = float(ra) if ra and ra.isdigit() else min(30.0, backoff * 2.0)
                continue
            raise
    raise RuntimeError(f"Exhausted retries fetching {url}")


def discover_active_slugs(
    api_key_id: str,
    api_secret_b64: str,
    *,
    categories: Sequence[str] = DEFAULT_DISCOVERY_CATEGORIES,
    max_slugs: int = DEFAULT_MAX_SLUGS,
    per_category_limit: int | None = None,
    fetch_json_fn: Any = None,
) -> list[str]:
    """Discover active open Polymarket US slugs across priority categories and top volume."""
    if max_slugs <= 0:
        return []
    fetcher = fetch_json_fn or (lambda pq: _paced_auth_get_json(api_key_id, api_secret_b64, pq))
    active_cats = [c.strip() for c in categories if c and c.strip()]
    # Reserve top-volume slots whenever max_slugs >= 2 so volume coverage is never starved.
    vol_reserve = max(1, max_slugs // (len(active_cats) + 1)) if (active_cats and max_slugs >= 2) else 0
    cat_budget = max(0, max_slugs - vol_reserve) if active_cats else 0
    cat_cap = (
        per_category_limit
        if per_category_limit is not None
        else (max(1, cat_budget // len(active_cats)) if (active_cats and cat_budget > 0) else 0)
    )
    seen: set[str] = set()
    ordered: list[str] = []

    def _collect(base_params: dict[str, Any], cap: int, total_limit: int) -> None:
        if cap <= 0 or len(ordered) >= total_limit:
            return
        added = 0
        offset = 0
        while added < cap and len(ordered) < total_limit:
            page_limit = min(200, cap - added, total_limit - len(ordered))
            params = dict(base_params)
            params["limit"] = page_limit
            if offset > 0:
                params["offset"] = offset
            data = fetcher(f"/v1/markets?{urllib.parse.urlencode(params)}")
            markets = data.get("markets") or ()
            if not markets:
                break
            for m in markets:
                if not isinstance(m, dict):
                    continue
                if m.get("active") is not True or m.get("closed") is not False:
                    continue
                slug = str(m.get("slug") or m.get("marketSlug") or "").strip()
                if not slug or slug in seen:
                    continue
                seen.add(slug)
                ordered.append(slug)
                added += 1
                if len(ordered) >= total_limit or added >= cap:
                    break
            if len(markets) < page_limit:
                break
            offset += len(markets)

    for cat in active_cats:
        if len(ordered) >= cat_budget:
            break
        _collect(
            {
                "active": "true",
                "closed": "false",
                "categories": cat,
                "orderBy": "created_at",
                "orderDirection": "desc",
            },
            cat_cap,
            cat_budget,
        )

    if len(ordered) < max_slugs:
        rem = max_slugs - len(ordered)
        _collect(
            {
                "active": "true",
                "closed": "false",
                "orderBy": "volume",
                "orderDirection": "desc",
            },
            rem,
            max_slugs,
        )

    return ordered


def build_subscribe_messages(
    slugs: Sequence[str],
    *,
    subscription_types: Sequence[str] = DEFAULT_SUBSCRIPTION_TYPES,
    chunk_size: int = SUBSCRIBE_CHUNK_SIZE,
    start_req_id: int = 1,
) -> tuple[list[dict[str, Any]], int]:
    """Build Polymarket US WS subscribe frames wrapped in the required outer `subscribe` object."""
    if chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    clean_slugs = [s.strip() for s in slugs if s and s.strip()]
    msgs: list[dict[str, Any]] = []
    req_id = start_req_id
    for sub_type in subscription_types:
        for i in range(0, len(clean_slugs), chunk_size):
            msgs.append({
                "subscribe": {
                    "requestId": f"pm-rec-{req_id}",
                    "subscriptionType": sub_type,
                    "marketSlugs": clean_slugs[i : i + chunk_size],
                }
            })
            req_id += 1
    return msgs, req_id


def parse_polymarket_us_ws_message(obj: dict[str, Any], recv_ns: int) -> tuple[Any, ...] | None:
    """Capture normalized Polymarket US market-data/trade frame preserving full payload fidelity."""
    if not isinstance(obj, dict):
        return None
    ev_type = str(
        obj.get("eventType")
        or obj.get("event_type")
        or obj.get("type")
        or obj.get("subscriptionType")
        or ("error" if "error" in obj else "unknown")
    )
    nested_slug = ""
    for nested_key in ("marketData", "trade", "marketTrade", "data"):
        nested = obj.get(nested_key)
        if isinstance(nested, dict):
            cand = nested.get("marketSlug") or nested.get("market_slug") or nested.get("slug")
            if cand:
                nested_slug = str(cand)
                break
    slug = str(obj.get("marketSlug") or obj.get("market_slug") or nested_slug or "")
    return (recv_ns, ev_type, slug, json.dumps(obj, separators=(",", ":"), sort_keys=True))


async def record_ws(
    *,
    out_root: Path,
    slugs: Sequence[str],
    categories: Sequence[str],
    max_slugs: int,
    env_file: Path,
    duration_secs: float | None,
    min_free_gib: int,
    refresh_secs: float = 300.0,
) -> int:
    import websockets

    stop = False

    def _sig(_n, _f):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)

    sink = ParquetTableSink(out_root, "ws_frames", RAW_FRAME_SCHEMA, min_free_gib=min_free_gib)
    start_mono = time.monotonic()
    backoff = 2.0
    explicit_slugs = [s.strip() for s in slugs if s.strip()]

    def _deadline_reached() -> bool:
        return stop or (duration_secs is not None and (time.monotonic() - start_mono) >= duration_secs)

    while not _deadline_reached():
        try:
            env = load_env_0600(env_file)
            api_key_id = env["POLYMARKET_US_API_KEY_ID"]
            api_secret = env["POLYMARKET_US_API_SECRET"]
            if explicit_slugs:
                initial_slugs = list(explicit_slugs)
            else:
                initial_slugs = await asyncio.to_thread(
                    discover_active_slugs,
                    api_key_id,
                    api_secret,
                    categories=categories,
                    max_slugs=max_slugs,
                )
            if _deadline_reached():
                break
            if not initial_slugs:
                print(
                    f"[{datetime.now(timezone.utc).isoformat()}] Polymarket US: 0 active slugs found; retrying",
                    flush=True,
                )
                wait_s = 30.0
                if duration_secs is not None:
                    wait_s = max(0.0, min(wait_s, duration_secs - (time.monotonic() - start_mono)))
                if wait_s > 0:
                    await asyncio.sleep(wait_s)
                continue

            hdrs = polymarket_us_auth_headers(api_key_id, api_secret, "GET", PMUS_WS_PATH)
            subscribed: set[str] = set()
            req_slugs: dict[str, list[str]] = {}
            req_id = 1
            reconnect_requested = False

            async def _send_subs(ws_conn: Any, batch_slugs: Sequence[str]) -> None:
                nonlocal req_id
                msgs, req_id = build_subscribe_messages(batch_slugs, start_req_id=req_id)
                # Register slugs before awaiting sends so mid-batch WS rejections are never overwritten.
                subscribed.update(batch_slugs)
                for payload in msgs:
                    sub = payload["subscribe"]
                    req_slugs[str(sub["requestId"])] = list(sub["marketSlugs"])
                    await ws_conn.send(json.dumps(payload))

            async def _refresh_loop(ws_conn: Any) -> None:
                nonlocal reconnect_requested
                while not _deadline_reached():
                    await asyncio.sleep(refresh_secs)
                    if _deadline_reached():
                        return
                    if len(subscribed) > MAX_ACTIVE_SUBSCRIBED_SLUGS:
                        reconnect_requested = True
                        return
                    try:
                        latest = await asyncio.to_thread(
                            discover_active_slugs,
                            api_key_id,
                            api_secret,
                            categories=categories,
                            max_slugs=max_slugs,
                        )
                        added = [s for s in latest if s not in subscribed]
                        if added and not _deadline_reached():
                            await _send_subs(ws_conn, added)
                            print(
                                f"[{datetime.now(timezone.utc).isoformat()}] Polymarket US WS subscribed "
                                f"+{len(added)} newly active slugs (total={len(subscribed)})",
                                flush=True,
                            )
                    except asyncio.CancelledError:
                        raise
                    except Exception as exc:
                        # Isolate transient REST discovery errors from the healthy WS stream.
                        print(
                            f"[{datetime.now(timezone.utc).isoformat()}] Polymarket US slug refresh skipped after {type(exc).__name__}: {exc}",
                            flush=True,
                        )

            async with websockets.connect(PMUS_WS_URL, extra_headers=hdrs, open_timeout=15, max_size=16 * 1024 * 1024) as ws:
                await _send_subs(ws, initial_slugs)
                backoff = 2.0
                print(
                    f"[{datetime.now(timezone.utc).isoformat()}] Polymarket US WS connected "
                    f"({len(subscribed)} slugs, channels={','.join(DEFAULT_SUBSCRIPTION_TYPES)})",
                    flush=True,
                )
                refresh_task = None if explicit_slugs else asyncio.create_task(_refresh_loop(ws))
                try:
                    while not _deadline_reached():
                        if reconnect_requested:
                            break
                        sink.maybe_flush()
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                        except asyncio.TimeoutError:
                            continue
                        try:
                            obj = json.loads(raw)
                        except json.JSONDecodeError as exc:
                            print(
                                f"[{datetime.now(timezone.utc).isoformat()}] Polymarket US WS ignored malformed JSON frame: {exc}",
                                flush=True,
                            )
                            continue
                        if isinstance(obj, dict) and "error" in obj:
                            rid = str(obj.get("requestId") or obj.get("request_id") or "")
                            rejected = req_slugs.pop(rid, [])
                            if rejected:
                                subscribed.difference_update(rejected)
                                print(
                                    f"[{datetime.now(timezone.utc).isoformat()}] Polymarket US WS subscription error for {rid} "
                                    f"({len(rejected)} slugs unsubscribed): {obj.get('error')}",
                                    flush=True,
                                )
                        row = parse_polymarket_us_ws_message(obj, time.time_ns())
                        if row is not None:
                            sink.append(row)
                finally:
                    if refresh_task is not None:
                        refresh_task.cancel()
                        try:
                            await refresh_task
                        except asyncio.CancelledError:
                            pass
        except (DiskGuardError, MemGuardError) as exc:
            print(f"[{datetime.now(timezone.utc).isoformat()}] {exc}", file=sys.stderr, flush=True)
            raise
        except Exception as exc:
            print(f"[{datetime.now(timezone.utc).isoformat()}] Polymarket US WS reconnecting after {type(exc).__name__}: {exc}", flush=True)
            sink.flush()
            if not _deadline_reached():
                await asyncio.sleep(backoff)
                backoff = min(60.0, backoff * 2.0)

    sink.flush()
    return sink.total_written_rows


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(
        description="Read-only Polymarket US WS recorder (§19-gated)",
        allow_abbrev=False,
    )
    ap.add_argument("--confirm-s19-approved", action="store_true",
                    help="Required explicit confirmation that Polymarket US §19 written archival approval is on file")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT_ROOT)
    ap.add_argument("--slugs", default="", help="Comma-separated market slugs to subscribe (auto-discovers when omitted)")
    ap.add_argument("--categories", default=",".join(DEFAULT_DISCOVERY_CATEGORIES),
                    help="Comma-separated categories for active slug auto-discovery")
    ap.add_argument("--max-slugs", type=int, default=DEFAULT_MAX_SLUGS,
                    help="Maximum active slugs to auto-discover per refresh")
    ap.add_argument("--refresh-secs", type=float, default=300.0,
                    help="Interval in seconds between active-slug discovery refreshes")
    ap.add_argument("--env-file", type=Path, default=DEFAULT_ENV_PATH)
    ap.add_argument("--duration-secs", type=float, default=None)
    ap.add_argument("--min-free-gib", type=int, default=DEFAULT_MIN_FREE_GIB)
    args = ap.parse_args(argv)

    if not args.confirm_s19_approved:
        print(
            "BLOCKED: Refusing to start Polymarket US production WS archival without --confirm-s19-approved "
            "(confirm Participant Agreement §19 written approval with data-licensing@polymarket.com first).",
            file=sys.stderr,
        )
        return 2

    slugs = [s.strip() for s in args.slugs.split(",") if s.strip()]
    categories = [c.strip() for c in args.categories.split(",") if c.strip()]
    try:
        n = asyncio.run(record_ws(
            out_root=args.out,
            slugs=slugs,
            categories=categories,
            max_slugs=args.max_slugs,
            env_file=args.env_file,
            duration_secs=args.duration_secs,
            min_free_gib=args.min_free_gib,
            refresh_secs=args.refresh_secs,
        ))
        print(json.dumps({"venue": "polymarket_us", "rows_written": n}), flush=True)
        return 0
    except DiskGuardError:
        return 42
    except MemGuardError:
        return 46


if __name__ == "__main__":
    raise SystemExit(main())
