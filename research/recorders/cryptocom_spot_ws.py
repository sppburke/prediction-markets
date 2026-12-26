#!/usr/bin/env python3
"""Read-only Crypto.com Exchange US public WebSocket spot L2/trade ZSTD Parquet recorder.

Uses strictly public market-data channels (zero credentials, zero order submission).
"""
from __future__ import annotations

import argparse
import asyncio
from datetime import datetime, timezone
import json
from pathlib import Path
import signal
import sys
import time
from typing import Any, Sequence

from parquet_sink import (
    DEFAULT_MIN_FREE_GIB,
    DiskGuardError,
    MemGuardError,
    ParquetTableSink,
    to_float,
    to_micros,
)

CRYPTOCOM_WS_URL = "wss://stream.crypto.com/exchange/v1/market"
DEFAULT_OUT_ROOT = Path("/mnt/data/market-data/local/prediction-markets/native-live/cryptocom-us")

DEFAULT_SPOT_PAIRS = (
    "BTC_USD", "ETH_USD", "SOL_USD", "XRP_USD", "DOGE_USD",
    "ADA_USD", "AVAX_USD", "LINK_USD", "DOT_USD", "LTC_USD",
    "BCH_USD", "UNI_USD", "NEAR_USD", "SUI_USD", "AAVE_USD",
    "ATOM_USD", "XLM_USD", "HBAR_USD", "ARB_USD", "OP_USD",
)

BOOK_SCHEMA = (
    ("ts_recv_ns", "int64"),
    ("ts_venue_ms", "int64"),
    ("update_seq", "int64"),
    ("instrument", "string"),
    ("side", "string"),
    ("level_idx", "int64"),
    ("price_micros", "int64"),
    ("qty_micros", "int64"),
    ("price", "float64"),
    ("qty", "float64"),
    ("order_count", "int64"),
)

TRADE_SCHEMA = (
    ("ts_recv_ns", "int64"),
    ("ts_venue_ms", "int64"),
    ("trade_id", "string"),
    ("instrument", "string"),
    ("side", "string"),
    ("price_micros", "int64"),
    ("qty_micros", "int64"),
    ("price", "float64"),
    ("qty", "float64"),
)


def parse_cryptocom_ws_message(obj: dict[str, Any], recv_ns: int) -> tuple[str | None, list[tuple[Any, ...]]]:
    """Normalize Crypto.com Exchange public WS book and trade frames into typed rows."""
    res = obj.get("result")
    if not isinstance(res, dict):
        return None, []
    channel = res.get("channel")
    inst = str(res.get("instrument_name") or "")
    data = res.get("data") or []

    if channel == "book":
        rows: list[tuple[Any, ...]] = []
        for snap in data:
            ts_ms = int(snap.get("t") or 0)
            u_seq = int(snap.get("u") or 0)
            for key, side in (("bids", "bid"), ("asks", "ask")):
                for idx, lvl in enumerate(snap.get(key) or ()):
                    if len(lvl) < 3:
                        continue
                    p_str, q_str, cnt = str(lvl[0]), str(lvl[1]), int(lvl[2])
                    rows.append((
                        recv_ns, ts_ms, u_seq, inst, side, idx,
                        to_micros(p_str), to_micros(q_str), to_float(p_str), to_float(q_str), cnt,
                    ))
        return "book_l2", rows

    if channel == "trade":
        rows = []
        for tr in data:
            p_str, q_str = str(tr.get("p") or ""), str(tr.get("q") or "")
            rows.append((
                recv_ns, int(tr.get("t") or 0), str(tr.get("d") or ""),
                str(tr.get("i") or inst), str(tr.get("s") or ""),
                to_micros(p_str), to_micros(q_str), to_float(p_str), to_float(q_str),
            ))
        return "trades", rows

    return None, []


async def record_ws(
    *,
    out_root: Path,
    pairs: Sequence[str],
    depth: int,
    duration_secs: float | None,
    min_free_gib: int,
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
    }

    channels = []
    for p in pairs:
        channels.append(f"book.{p}.{depth}")
        channels.append(f"trade.{p}")

    start_mono = time.monotonic()
    backoff = 2.0
    last_book_ns: dict[str, int] = {}
    recovering: set[str] = set()

    while not stop:
        if duration_secs is not None and (time.monotonic() - start_mono) >= duration_secs:
            break
        try:
            async with websockets.connect(CRYPTOCOM_WS_URL, open_timeout=15, max_size=16 * 1024 * 1024) as ws:
                await asyncio.sleep(1.0)  # Crypto.com recommends a 1s pause before subscribing.
                await ws.send(json.dumps({
                    "id": 1,
                    "method": "subscribe",
                    "params": {"channels": channels},
                }))
                backoff = 2.0
                print(
                    f"[{datetime.now(timezone.utc).isoformat()}] Crypto.com WS connected ({len(pairs)} pairs, depth={depth})",
                    flush=True,
                )
                while not stop:
                    if duration_secs is not None and (time.monotonic() - start_mono) >= duration_secs:
                        stop = True
                        break
                    for sk in sinks.values():
                        sk.maybe_flush()
                    try:
                        raw = await asyncio.wait_for(ws.recv(), timeout=2.0)
                    except asyncio.TimeoutError:
                        continue
                    recv_ns = time.time_ns()
                    obj = json.loads(raw)
                    if obj.get("method") == "public/heartbeat":
                        await ws.send(json.dumps({"id": obj.get("id"), "method": "public/respond-heartbeat"}))
                        continue
                    table, rows = parse_cryptocom_ws_message(obj, recv_ns)
                    if table and rows:
                        sinks[table].extend(rows)
                        if table == "book_l2":
                            instrument = rows[0][3]
                            if instrument in recovering:
                                recovering.remove(instrument)
                                previous = last_book_ns.get(instrument)
                                gap = "" if previous is None else f" gap_s={(recv_ns - previous) / 1e9:.3f}"
                                print(f"Crypto.com WS recovered {instrument}{gap}", flush=True)
                            last_book_ns[instrument] = recv_ns
        except (DiskGuardError, MemGuardError) as exc:
            print(f"[{datetime.now(timezone.utc).isoformat()}] {exc}", file=sys.stderr, flush=True)
            raise
        except Exception as exc:
            print(f"[{datetime.now(timezone.utc).isoformat()}] Crypto.com WS reconnecting after {type(exc).__name__}: {exc}", flush=True)
            recovering = set(pairs)
            for sk in sinks.values():
                sk.flush()
            if not stop:
                await asyncio.sleep(backoff)
                backoff = min(60.0, backoff * 2.0)

    for sk in sinks.values():
        sk.flush()
    return {name: sk.total_written_rows for name, sk in sinks.items()}


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(description="Read-only Crypto.com Exchange US public WS L2/trade recorder")
    ap.add_argument("--out", type=Path, default=DEFAULT_OUT_ROOT)
    ap.add_argument("--pairs", default=",".join(DEFAULT_SPOT_PAIRS))
    ap.add_argument("--depth", type=int, default=10, choices=[10, 50])
    ap.add_argument("--duration-secs", type=float, default=None)
    ap.add_argument("--min-free-gib", type=int, default=DEFAULT_MIN_FREE_GIB)
    args = ap.parse_args(argv)

    pairs = [p.strip() for p in args.pairs.split(",") if p.strip()]
    try:
        counts = asyncio.run(record_ws(
            out_root=args.out,
            pairs=pairs,
            depth=args.depth,
            duration_secs=args.duration_secs,
            min_free_gib=args.min_free_gib,
        ))
        print(json.dumps({"venue": "cryptocom_us", "rows_written": counts}), flush=True)
        return 0
    except DiskGuardError:
        return 42
    except MemGuardError:
        return 46


if __name__ == "__main__":
    raise SystemExit(main())
