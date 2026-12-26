#!/usr/bin/env python3
"""Read-only production Kalshi WebSocket v2 L2/trade/ticker recorder and historical REST helper.

Uses production market-data endpoints ONLY (never demo.kalshi.co), auto-detects Ed25519 vs
RSA-PSS private keys, parses Kalshi's fixed-point `*_dollars_fp` schemas into ZSTD Parquet,
and enforces the 255 GiB /mnt/data disk floor. Zero order submission authority.
"""
from __future__ import annotations

import argparse
import asyncio
import base64
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import signal
import sys
import time
from typing import Any, Callable, Sequence
import urllib.error
import urllib.request

from parquet_sink import (
    DEFAULT_ENV_PATH,
    DEFAULT_MIN_FREE_GIB,
    DiskGuardError,
    MemGuardError,
    ParquetTableSink,
    load_env_0600,
    to_float,
    to_micros,
)

KALSHI_REST_BASE = "https://api.elections.kalshi.com/trade-api/v2"
KALSHI_WS_URL = "wss://api.elections.kalshi.com/trade-api/ws/v2"
KALSHI_WS_PATH = "/trade-api/ws/v2"
DEFAULT_OUT_ROOT = Path("/mnt/data/market-data/local/prediction-markets/native-live/kalshi")

DEFAULT_PRIORITY_SERIES = (
    "KXBTC15M", "KXETH15M", "KXSOL15M", "KXXRP15M",
    "KXGOLD15M", "KXSILVER15M", "KXEURUSD15M", "KXUSDJPY15M",
)
CLI_CODE_RE = re.compile(r"\(CLI([A-Z]{3})\)")

BOOK_SCHEMA = (
    ("ts_recv_ns", "int64"),
    ("ts_venue_ms", "int64"),
    ("seq", "int64"),
    ("clock", "int64"),
    ("ticker", "string"),
    ("is_snapshot", "bool"),
    ("side", "string"),
    ("price_micros", "int64"),
    ("size_micros", "int64"),
    ("price", "float64"),
    ("size", "float64"),
)

TRADE_SCHEMA = (
    ("ts_recv_ns", "int64"),
    ("ts_venue_ms", "int64"),
    ("seq", "int64"),
    ("trade_id", "string"),
    ("ticker", "string"),
    ("yes_price_micros", "int64"),
    ("no_price_micros", "int64"),
    ("count_micros", "int64"),
    ("yes_price", "float64"),
    ("count", "float64"),
    ("taker_side", "string"),
    ("taker_book_side", "string"),
    ("is_block_trade", "bool"),
)

TICKER_SCHEMA = (
    ("ts_recv_ns", "int64"),
    ("ts_venue_ms", "int64"),
    ("seq", "int64"),
    ("ticker", "string"),
    ("price_micros", "int64"),
    ("yes_bid_micros", "int64"),
    ("yes_ask_micros", "int64"),
    ("volume_micros", "int64"),
    ("open_interest_micros", "int64"),
    ("yes_bid_size_micros", "int64"),
    ("yes_ask_size_micros", "int64"),
)


def kalshi_auth_headers(
    api_key_id: str,
    private_key_pem: bytes,
    method: str,
    path: str,
    *,
    ts_ms: int | None = None,
) -> dict[str, str]:
    """Build Kalshi signed headers supporting both Ed25519 and RSA-PSS private keys."""
    from cryptography.hazmat.primitives import hashes
    from cryptography.hazmat.primitives.asymmetric import padding
    from cryptography.hazmat.primitives.asymmetric.ed25519 import Ed25519PrivateKey
    from cryptography.hazmat.primitives.serialization import load_pem_private_key

    key = load_pem_private_key(private_key_pem, password=None)
    ts_str = str(int(time.time() * 1000) if ts_ms is None else int(ts_ms))
    sign_path = path.split("?", 1)[0]
    payload = f"{ts_str}{method.upper()}{sign_path}".encode("utf-8")
    if isinstance(key, Ed25519PrivateKey):
        raw_sig = key.sign(payload)
    else:
        raw_sig = key.sign(
            payload,
            padding.PSS(mgf=padding.MGF1(hashes.SHA256()), salt_length=padding.PSS.DIGEST_LENGTH),
            hashes.SHA256(),
        )
    return {
        "KALSHI-ACCESS-KEY": api_key_id,
        "KALSHI-ACCESS-TIMESTAMP": ts_str,
        "KALSHI-ACCESS-SIGNATURE": base64.b64encode(raw_sig).decode("ascii"),
    }


def parse_kalshi_ws_message(obj: dict[str, Any], recv_ns: int) -> tuple[str | None, list[tuple[Any, ...]]]:
    """Normalize a Kalshi WS v2 JSON frame into typed rows for book_l2, trades, or ticker."""
    mtype = obj.get("type")
    msg = obj.get("msg")
    if not isinstance(msg, dict):
        return None, []
    seq = int(obj.get("seq") or 0)
    sending_ts_ms = int(obj.get("sending_ts_ms") or msg.get("ts_ms") or 0)
    ticker = str(msg.get("market_ticker") or "")

    if mtype == "orderbook_snapshot":
        clock = int(msg.get("clock") or 0)
        rows: list[tuple[Any, ...]] = []
        for field, side in (("yes_dollars_fp", "yes"), ("no_dollars_fp", "no")):
            for pair in msg.get(field) or ():
                if len(pair) < 2:
                    continue
                p_str, s_str = str(pair[0]), str(pair[1])
                rows.append((
                    recv_ns, sending_ts_ms, seq, clock, ticker, True, side,
                    to_micros(p_str), to_micros(s_str), to_float(p_str), to_float(s_str),
                ))
        if not rows and ticker:
            # Preserve completely empty snapshots as an explicit clear marker so downstream books reset cleanly.
            rows.append((recv_ns, sending_ts_ms, seq, clock, ticker, True, "", 0, 0, 0.0, 0.0))
        return "book_l2", rows

    if mtype == "orderbook_delta":
        clock = int(msg.get("clock") or 0)
        ts_ms = int(msg.get("ts_ms") or sending_ts_ms)
        p_str = str(msg.get("price_dollars") or "")
        d_str = str(msg.get("delta_fp") or "")
        side = str(msg.get("side") or "")
        return "book_l2", [(
            recv_ns, ts_ms, seq, clock, ticker, False, side,
            to_micros(p_str), to_micros(d_str), to_float(p_str), to_float(d_str),
        )]

    if mtype == "trade":
        ts_ms = int(msg.get("ts_ms") or (int(msg.get("ts") or 0) * 1000))
        yp = str(msg.get("yes_price_dollars") or "")
        np_ = str(msg.get("no_price_dollars") or "")
        cnt = str(msg.get("count_fp") or msg.get("count") or "")
        return "trades", [(
            recv_ns, ts_ms, seq, str(msg.get("trade_id") or ""), ticker,
            to_micros(yp), to_micros(np_), to_micros(cnt),
            to_float(yp), to_float(cnt),
            str(msg.get("taker_side") or ""), str(msg.get("taker_book_side") or ""),
            bool(msg.get("is_block_trade", False)),
        )]

    if mtype == "ticker":
        ts_ms = int(msg.get("ts_ms") or sending_ts_ms)
        return "ticker", [(
            recv_ns, ts_ms, seq, ticker,
            to_micros(msg.get("price_dollars")),
            to_micros(msg.get("yes_bid_dollars")),
            to_micros(msg.get("yes_ask_dollars")),
            to_micros(msg.get("volume_fp")),
            to_micros(msg.get("open_interest_fp")),
            to_micros(msg.get("yes_bid_size_fp")),
            to_micros(msg.get("yes_ask_size_fp")),
        )]

    return None, []


def _paced_get_json_with_ts(url: str, *, min_interval_s: float = 0.35, max_retries: int = 4) -> tuple[dict[str, Any], int]:
    backoff = 1.0
    for attempt in range(max_retries):
        if attempt > 0:
            time.sleep(backoff)
        req = urllib.request.Request(url, headers={"User-Agent": "pm-kalshi-recorder/1.0", "Accept": "application/json"})
        try:
            with urllib.request.urlopen(req, timeout=15) as r:
                raw = r.read()
                recv_ns = time.time_ns()
            data = json.loads(raw.decode("utf-8"))
            time.sleep(min_interval_s)
            return data, recv_ns
        except urllib.error.HTTPError as e:
            if e.code == 429 or 500 <= e.code < 600:
                ra = e.headers.get("Retry-After")
                backoff = float(ra) if ra and ra.isdigit() else min(30.0, backoff * 2.0)
                continue
            raise
    raise RuntimeError(f"Exhausted retries fetching {url}")


def _paced_get_json(url: str, *, min_interval_s: float = 0.35, max_retries: int = 4) -> dict[str, Any]:
    data, _ = _paced_get_json_with_ts(url, min_interval_s=min_interval_s, max_retries=max_retries)
    return data


def discover_us_weather_series() -> list[str]:
    """Return active US Kalshi daily-high/low weather series tickers."""
    data = _paced_get_json(f"{KALSHI_REST_BASE}/series?category=Climate%20and%20Weather")
    out = []
    for s in data.get("series", []):
        t = str(s.get("ticker") or "")
        # Exclude international KXHIGHC* prefixes; verify (CLIxxx) on market fetch.
        if (t.startswith("KXHIGH") and not t.startswith("KXHIGHC")) or t.startswith("KXLOWT"):
            out.append(t)
    return sorted(set(out))


def discover_open_tickers(
    series_list: Sequence[str], *, require_cli_on_weather: bool = True, should_stop: Callable[[], bool] | None = None,
) -> list[str]:
    """Fetch open market tickers for target series with 429-safe pacing."""
    tickers: list[str] = []
    for ser in series_list:
        if should_stop and should_stop():
            break
        data = _paced_get_json(f"{KALSHI_REST_BASE}/markets?series_ticker={ser}&status=open&limit=200")
        mkts = data.get("markets") or []
        if ser in DEFAULT_PRIORITY_SERIES:
            print(f"Kalshi {ser} open={len(mkts)}", flush=True)
        if not mkts:
            continue
        if require_cli_on_weather and (ser.startswith("KXHIGH") or ser.startswith("KXLOW")):
            rp = str(mkts[0].get("rules_primary") or "")
            if not CLI_CODE_RE.search(rp):
                continue
        for m in mkts:
            tk = m.get("ticker")
            if tk:
                tickers.append(str(tk))
    return sorted(set(tickers))


class _Subscriptions:
    """Request IDs and subscription feedback belong to a single connection."""

    def __init__(self, ws: Any):
        self.ws = ws
        self.request_ids: dict[str, int] = {}
        self.priority_by_id: dict[int, str] = {}
        self.awaiting_book = set(DEFAULT_PRIORITY_SERIES)

    async def subscribe(self, tickers: Sequence[str]) -> None:
        added = sorted(set(tickers).difference(self.request_ids))
        for i in range(0, len(added), 100):
            chunk = added[i : i + 100]
            req_id = len(self.priority_by_id) + 1
            await self.ws.send(json.dumps({
                "id": req_id,
                "cmd": "subscribe",
                "params": {"channels": ["orderbook_delta", "trade", "ticker"], "market_tickers": chunk},
            }))
            self.request_ids.update(dict.fromkeys(chunk, req_id))
            priority = ",".join(t for t in chunk if t.partition("-")[0] in DEFAULT_PRIORITY_SERIES)
            self.priority_by_id[req_id] = priority
            print(f"Kalshi WS subscribe id={req_id} priority={priority} markets={len(chunk)}", flush=True)

    def log_response(self, obj: dict[str, Any]) -> None:
        req_id = obj.get("id")
        priority = self.priority_by_id.get(req_id, "")
        print(f"Kalshi WS {obj['type']} id={req_id} priority={priority} msg={obj.get('msg')}", flush=True)

    def recorded_book(self, ticker: str) -> None:
        series = ticker.partition("-")[0]
        if series in self.awaiting_book:
            self.awaiting_book.remove(series)
            print(f"Kalshi WS first book {ticker} id={self.request_ids.get(ticker)}", flush=True)


async def record_ws(
    *,
    out_root: Path,
    series_list: Sequence[str],
    include_weather: bool,
    env_file: Path,
    duration_secs: float | None,
    min_free_gib: int,
    refresh_secs: float = 300.0,
) -> dict[str, int]:
    import websockets

    stop = False

    def _sig(_n, _f):
        nonlocal stop
        stop = True

    signal.signal(signal.SIGTERM, _sig)
    signal.signal(signal.SIGINT, _sig)

    sinks = {
        "book_l2": ParquetTableSink(out_root, "book_l2", BOOK_SCHEMA, min_free_gib=min_free_gib),
        "trades": ParquetTableSink(out_root, "trades", TRADE_SCHEMA, min_free_gib=min_free_gib),
        "ticker": ParquetTableSink(out_root, "ticker", TICKER_SCHEMA, min_free_gib=min_free_gib),
    }

    start_mono = time.monotonic()
    backoff = 2.0
    target_series = None if include_weather else list(series_list)
    tickers: list[str] = []
    # Cancelling to_thread cannot stop its worker, so keep one refresh across disconnects.
    refresh: asyncio.Task[list[str]] | None = None

    def finished() -> bool:
        return stop or (duration_secs is not None and time.monotonic() - start_mono >= duration_secs)

    async def discover(*, initial: bool) -> list[str]:
        try:
            return await asyncio.to_thread(discover_open_tickers, target_series, should_stop=finished)
        except Exception as exc:
            if initial:
                raise
            print(f"Kalshi ticker refresh skipped after {type(exc).__name__}: {exc}", flush=True)
            return []

    try:
        while not finished():
            try:
                env = load_env_0600(env_file)
                pem_bytes = Path(env["KALSHI_PRIVATE_KEY_PATH"]).expanduser().read_bytes()
                if target_series is None:
                    weather = await asyncio.to_thread(discover_us_weather_series)
                    target_series = sorted(set(series_list).union(weather))
                if not tickers:
                    tickers = await discover(initial=True)
                    if finished():
                        break
                    if not tickers:
                        print(f"[{datetime.now(timezone.utc).isoformat()}] Kalshi: 0 open tickers found; retrying in 30s", flush=True)
                        await asyncio.sleep(30.0)
                        continue
                    next_refresh = time.monotonic() + refresh_secs
                elif refresh is None:
                    next_refresh = time.monotonic()

                hdrs = kalshi_auth_headers(env["KALSHI_API_KEY_ID"], pem_bytes, "GET", KALSHI_WS_PATH)
                async with websockets.connect(KALSHI_WS_URL, extra_headers=hdrs, open_timeout=15, max_size=16 * 1024 * 1024) as ws:
                    subscriptions = _Subscriptions(ws)
                    await subscriptions.subscribe(tickers)
                    backoff = 2.0
                    print(
                        f"[{datetime.now(timezone.utc).isoformat()}] Kalshi WS connected: {len(tickers)} markets across {len(target_series)} series",
                        flush=True,
                    )
                    while not finished():
                        if refresh is not None and refresh.done():
                            latest = refresh.result()
                            refresh = None
                            if latest:
                                tickers = latest
                                subscribed = subscriptions.request_ids.keys()
                                if len(subscribed) > 1500 and subscribed - set(tickers):
                                    break  # Drop expired subscriptions on a fresh socket.
                                await subscriptions.subscribe(tickers)
                        if refresh is None and time.monotonic() >= next_refresh:
                            refresh = asyncio.create_task(discover(initial=False))
                            next_refresh = time.monotonic() + refresh_secs
                        for sk in sinks.values():
                            sk.maybe_flush()
                        try:
                            raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                        except asyncio.TimeoutError:
                            continue
                        recv_ns = time.time_ns()
                        obj = json.loads(raw)
                        if obj.get("type") in ("subscribed", "ok", "error"):
                            subscriptions.log_response(obj)
                            continue
                        table, rows = parse_kalshi_ws_message(obj, recv_ns)
                        if table and rows:
                            sinks[table].extend(rows)
                            if table == "book_l2" and rows[0][6]:
                                subscriptions.recorded_book(rows[0][4])
            except (DiskGuardError, MemGuardError) as exc:
                print(f"[{datetime.now(timezone.utc).isoformat()}] {exc}", file=sys.stderr, flush=True)
                raise
            except Exception as exc:
                print(f"[{datetime.now(timezone.utc).isoformat()}] Kalshi WS reconnecting after {type(exc).__name__}: {exc}", flush=True)
                for sk in sinks.values():
                    sk.flush()
                if not finished():
                    await asyncio.sleep(backoff)
                    backoff = min(60.0, backoff * 2.0)
    finally:
        stop = True
        if refresh is not None:
            refresh.cancel()
            await asyncio.gather(refresh, return_exceptions=True)

    for sk in sinks.values():
        sk.flush()
    return {name: sk.total_written_rows for name, sk in sinks.items()}


def backfill_historical_markets(
    out_root: Path,
    series_list: Sequence[str],
    *,
    max_pages_per_series: int = 10,
    min_free_gib: int = DEFAULT_MIN_FREE_GIB,
) -> int:
    """Pull free GET /historical/markets metadata snapshots into ZSTD Parquet."""
    schema = (
        ("ts_recv_ns", "int64"),
        ("series", "string"),
        ("ticker", "string"),
        ("status", "string"),
        ("result", "string"),
        ("close_time", "string"),
        ("payload_json", "string"),
    )
    sink = ParquetTableSink(out_root, "historical_markets", schema, min_free_gib=min_free_gib)
    for ser in series_list:
        cursor = ""
        for _ in range(max_pages_per_series):
            url = f"{KALSHI_REST_BASE}/historical/markets?series_ticker={ser}&limit=200"
            if cursor:
                url += f"&cursor={cursor}"
            data, recv_ns = _paced_get_json_with_ts(url)
            mkts = data.get("markets") or []
            for m in mkts:
                sink.append((
                    recv_ns,
                    ser,
                    str(m.get("ticker") or ""),
                    str(m.get("status") or ""),
                    str(m.get("result") or ""),
                    str(m.get("close_time") or ""),
                    json.dumps(m, separators=(",", ":"), sort_keys=True),
                ))
            cursor = str(data.get("cursor") or "")
            if not cursor or not mkts:
                break
    sink.flush()
    return sink.total_written_rows


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Read-only Kalshi WS v2 L2/trade/ticker Parquet recorder")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT_ROOT)
    ap.add_argument("--series", default=",".join(DEFAULT_PRIORITY_SERIES))
    ap.add_argument("--include-weather", action="store_true", help="Also subscribe to all active US (CLIxxx) weather series")
    ap.add_argument("--env-file", type=Path, default=DEFAULT_ENV_PATH)
    ap.add_argument("--duration-secs", type=float, default=None, help="Finite capture duration for smoke tests")
    ap.add_argument("--backfill-historical", action="store_true", help="Fetch free /historical/markets snapshots and exit")
    ap.add_argument("--max-hist-pages", type=int, default=10)
    ap.add_argument("--min-free-gib", type=int, default=DEFAULT_MIN_FREE_GIB)
    args = ap.parse_args(argv)

    series = [s.strip() for s in args.series.split(",") if s.strip()]
    try:
        if args.backfill_historical:
            n = backfill_historical_markets(
                args.out, series, max_pages_per_series=args.max_hist_pages, min_free_gib=args.min_free_gib
            )
            print(json.dumps({"venue": "kalshi", "historical_markets_written": n}), flush=True)
            return 0
        counts = asyncio.run(record_ws(
            out_root=args.out,
            series_list=series,
            include_weather=args.include_weather,
            env_file=args.env_file,
            duration_secs=args.duration_secs,
            min_free_gib=args.min_free_gib,
        ))
        print(json.dumps({"venue": "kalshi", "rows_written": counts}), flush=True)
        return 0
    except DiskGuardError:
        return 42
    except MemGuardError:
        return 46


if __name__ == "__main__":
    raise SystemExit(main())
