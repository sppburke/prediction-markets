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

from parquet_sink import (
    DEFAULT_ENV_PATH,
    DEFAULT_MIN_FREE_GIB,
    DiskGuardError,
    MemGuardError,
    ParquetTableSink,
    load_env_0600,
)

PMUS_WS_URL = "wss://api.polymarket.us/v1/ws/markets"
PMUS_WS_PATH = "/v1/ws/markets"
DEFAULT_OUT_ROOT = Path("/mnt/data/market-data/local/prediction-markets/native-live/polymarket-us")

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


def parse_polymarket_us_ws_message(obj: dict[str, Any], recv_ns: int) -> tuple[Any, ...] | None:
    """Capture normalized Polymarket US market-data frame preserving full payload fidelity."""
    if not isinstance(obj, dict):
        return None
    ev_type = str(obj.get("eventType") or obj.get("event_type") or obj.get("type") or "unknown")
    slug = str(
        obj.get("marketSlug")
        or obj.get("market_slug")
        or (obj.get("marketData") or {}).get("marketSlug")
        or ""
    )
    return (recv_ns, ev_type, slug, json.dumps(obj, separators=(",", ":"), sort_keys=True))


async def record_ws(
    *,
    out_root: Path,
    slugs: Sequence[str],
    env_file: Path,
    duration_secs: float | None,
    min_free_gib: int,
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

    while not stop:
        if duration_secs is not None and (time.monotonic() - start_mono) >= duration_secs:
            break
        try:
            env = load_env_0600(env_file)
            hdrs = polymarket_us_auth_headers(
                env["POLYMARKET_US_API_KEY_ID"],
                env["POLYMARKET_US_API_SECRET"],
                "GET",
                PMUS_WS_PATH,
            )
            async with websockets.connect(PMUS_WS_URL, extra_headers=hdrs, open_timeout=15, max_size=16 * 1024 * 1024) as ws:
                if slugs:
                    await ws.send(json.dumps({
                        "requestId": "pm-rec-1",
                        "subscriptionType": "SUBSCRIPTION_TYPE_MARKET_DATA",
                        "marketSlugs": list(slugs),
                    }))
                backoff = 2.0
                print(
                    f"[{datetime.now(timezone.utc).isoformat()}] Polymarket US WS connected ({len(slugs)} slugs)",
                    flush=True,
                )
                while not stop:
                    if duration_secs is not None and (time.monotonic() - start_mono) >= duration_secs:
                        stop = True
                        break
                    sink.maybe_flush()
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                    except asyncio.TimeoutError:
                        continue
                    row = parse_polymarket_us_ws_message(json.loads(raw), time.time_ns())
                    if row is not None:
                        sink.append(row)
        except (DiskGuardError, MemGuardError) as exc:
            print(f"[{datetime.now(timezone.utc).isoformat()}] {exc}", file=sys.stderr, flush=True)
            raise
        except Exception as exc:
            print(f"[{datetime.now(timezone.utc).isoformat()}] Polymarket US WS reconnecting after {type(exc).__name__}: {exc}", flush=True)
            sink.flush()
            if not stop:
                await asyncio.sleep(backoff)
                backoff = min(60.0, backoff * 2.0)

    sink.flush()
    return sink.total_written_rows


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Read-only Polymarket US WS recorder (§19-gated)")
    ap.add_argument("--confirm-s19-approved", action="store_true",
                    help="Required explicit confirmation that Polymarket US §19 written archival approval is on file")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT_ROOT)
    ap.add_argument("--slugs", default="", help="Comma-separated market slugs to subscribe")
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
    try:
        n = asyncio.run(record_ws(
            out_root=args.out,
            slugs=slugs,
            env_file=args.env_file,
            duration_secs=args.duration_secs,
            min_free_gib=args.min_free_gib,
        ))
        print(json.dumps({"venue": "polymarket_us", "rows_written": n}), flush=True)
        return 0
    except DiskGuardError:
        return 42
    except MemGuardError:
        return 46


if __name__ == "__main__":
    raise SystemExit(main())
