#!/usr/bin/env python3
"""Deterministic offline tests for Package 1 Day-0 recorders & free US weather archive."""
from __future__ import annotations

import asyncio
import base64
from collections import defaultdict, namedtuple
from contextlib import asynccontextmanager, redirect_stderr, redirect_stdout
from datetime import datetime, timezone
import http.client
import io
import json
import math
import os
from pathlib import Path
import sys
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError, URLError

REC_DIR = Path(__file__).resolve().parents[1]
if str(REC_DIR) not in sys.path:
    sys.path.insert(0, str(REC_DIR))

import cryptocom_spot_ws
import kalshi_ws
import parquet_sink
import polymarket_us_ws
import weather_archive

try:
    import cryptography  # noqa: F401
    HAS_CRYPTOGRAPHY = True
except ImportError:
    HAS_CRYPTOGRAPHY = False

# Verbatim KAUS snippet captured from NOAA S3 blend.20261224/12/text/blend_nbptx.t12z
SAMPLE_NBM_KAUS = """\
 KAUS    NBM  NBP GUIDANCE    12/24/2026  1200 UTC
    FRI 25| SAT 26| SUN 27| MON 28| TUE 29|
 UTC    12| 00  12| 00  12| 00  12| 00  12|
 FHR    24| 36  48| 60  72| 84  96|108 120|
 TXNMN  22| 61  39| 73  39| 64  31| 64  30|
 TXNSD   2|  3   4|  3   6|  3   7|  4   4|
 TXNP1  19| 59  33| 68  32| 61  24| 59  26|
 TXNP2  21| 60  36| 71  35| 62  28| 62  28|
 TXNP5  23| 62  38| 73  39| 64  30| 65  31|
 TXNP7  24| 63  41| 75  44| 65  32| 67  33|
 TXNP9  25| 64  45| 75  47| 68  42| 68  34|
 KOTHER  NBM  NBP GUIDANCE    12/24/2026  1200 UTC
 UTC    12| 00  12|
 FHR    24| 36  48|
 TXNMN  10| 50  20|
"""


class ParquetSinkAndGuardsTests(unittest.TestCase):
    def test_to_micros_exact_fixed_point(self) -> None:
        self.assertEqual(parquet_sink.to_micros("0.5900"), 590_000)
        self.assertEqual(parquet_sink.to_micros("-1.00"), -1_000_000)
        self.assertEqual(parquet_sink.to_micros("5262169.05"), 5_262_169_050_000)
        self.assertEqual(parquet_sink.to_micros("0.0010"), 1_000)
        self.assertEqual(parquet_sink.to_micros(""), 0)

    def test_host_headroom_guards_fail_closed(self) -> None:
        Usage = namedtuple("Usage", ["total", "used", "free"])
        # Disk below 255 GiB raises DiskGuardError (exit 42)
        with self.assertRaises(parquet_sink.DiskGuardError):
            parquet_sink.check_host_headroom(
                "/tmp",
                min_free_gib=255,
                disk_usage_fn=lambda _: Usage(1000 * 1024**3, 800 * 1024**3, 200 * 1024**3),
                mem_avail_fn=lambda: 32.0,
            )
        # Memory below 8 GiB raises MemGuardError (exit 46)
        with self.assertRaises(parquet_sink.MemGuardError):
            parquet_sink.check_host_headroom(
                "/tmp",
                min_free_gib=255,
                min_mem_gib=8,
                disk_usage_fn=lambda _: Usage(1000 * 1024**3, 500 * 1024**3, 500 * 1024**3),
                mem_avail_fn=lambda: 4.0,
            )
        free_g, mem_g = parquet_sink.check_host_headroom(
            "/tmp",
            disk_usage_fn=lambda _: Usage(1000 * 1024**3, 500 * 1024**3, 500 * 1024**3),
            mem_avail_fn=lambda: 32.0,
        )
        self.assertAlmostEqual(free_g, 500.0)
        self.assertAlmostEqual(mem_g, 32.0)

    def test_load_env_0600_rejects_loose_permissions(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            p = Path(td) / "creds.env"
            p.write_text("KALSHI_API_KEY_ID=abc\n", encoding="utf-8")
            os.chmod(p, 0o644)
            with self.assertRaises(PermissionError):
                parquet_sink.load_env_0600(p)
            os.chmod(p, 0o600)
            parsed = parquet_sink.load_env_0600(p)
            self.assertEqual(parsed, {"KALSHI_API_KEY_ID": "abc"})

    @unittest.skipUnless(parquet_sink.HAS_PYARROW, "pyarrow not installed in minimal CI python")
    def test_atomic_zstd_parquet_round_trip(self) -> None:
        import pyarrow.parquet as pq

        with tempfile.TemporaryDirectory() as td:
            sink = parquet_sink.ParquetTableSink(
                td,
                "unit_tbl",
                (("ts_recv_ns", "int64"), ("ticker", "string"), ("price", "float64"), ("flag", "bool")),
                flush_rows=10,
                disk_guard_path=td,
                min_free_gib=0,
                min_mem_gib=0,
            )
            sink.append((1000, "KXBTC15M-TEST", 0.52, True))
            out_path = sink.flush(date_tag="2026-12-25")
            self.assertIsNotNone(out_path)
            assert out_path is not None
            tbl = pq.read_table(out_path)
            self.assertEqual(tbl.num_rows, 1)
            self.assertEqual(tbl.column("ticker").to_pylist(), ["KXBTC15M-TEST"])

    @unittest.skipUnless(parquet_sink.HAS_PYARROW, "pyarrow not installed in minimal CI python")
    def test_auto_flush_respects_default_date_tag(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            sink = parquet_sink.ParquetTableSink(
                td,
                "asos_tbl",
                (("station", "string"), ("obs_utc", "string"), ("tmpf", "float64")),
                flush_rows=2,
                disk_guard_path=td,
                min_free_gib=0,
                min_mem_gib=0,
                default_date_tag="2026-10",
            )
            sink.append(("KAUS", "2026-10-15 18:00", 88.0))
            sink.append(("KAUS", "2026-10-15 18:01", 89.0))
            out_files = list((Path(td) / "asos_tbl" / "2026-10").glob("*.parquet"))
            self.assertEqual(len(out_files), 1)
            date_dirs = [p.name for p in (Path(td) / "asos_tbl").iterdir() if p.is_dir()]
            self.assertEqual(date_dirs, ["2026-10"])


class ExchangeParserAndGateTests(unittest.TestCase):
    def test_kalshi_ws_v2_fixed_point_parsers(self) -> None:
        snap = {
            "type": "orderbook_snapshot",
            "sid": 1,
            "seq": 1,
            "sending_ts_ms": 1798231792000,
            "msg": {
                "market_ticker": "KXBTC15M-26DEC251600-00",
                "clock": 44534469555,
                "yes_dollars_fp": [["0.0010", "5262169.05"], ["0.3200", "100.50"]],
                "no_dollars_fp": [["0.6700", "250.25"]],
            },
        }
        tbl, rows = kalshi_ws.parse_kalshi_ws_message(snap, 999)
        self.assertEqual(tbl, "book_l2")
        self.assertEqual(len(rows), 3)
        self.assertEqual(rows[0][5], True)
        self.assertEqual(rows[0][6], "yes")
        self.assertEqual(rows[0][7], 1_000)
        self.assertEqual(rows[2][6], "no")
        self.assertEqual(rows[2][7], 670_000)

        delta = {
            "type": "orderbook_delta",
            "seq": 2,
            "sending_ts_ms": 1798231792697,
            "msg": {
                "market_ticker": "KXBTC15M-26DEC251600-00",
                "clock": 44534469622,
                "price_dollars": "0.5900",
                "delta_fp": "-1.00",
                "side": "no",
                "ts_ms": 1798231792695,
            },
        }
        tbl2, rows2 = kalshi_ws.parse_kalshi_ws_message(delta, 1001)
        self.assertEqual(tbl2, "book_l2")
        self.assertEqual(rows2[0][5], False)
        self.assertEqual(rows2[0][7], 590_000)
        self.assertEqual(rows2[0][8], -1_000_000)

        tr = {
            "type": "trade",
            "seq": 1,
            "msg": {
                "trade_id": "t-1",
                "market_ticker": "KXBTC15M-26DEC251600-00",
                "yes_price_dollars": "0.3300",
                "no_price_dollars": "0.6700",
                "count_fp": "1.44",
                "taker_side": "no",
                "taker_book_side": "ask",
                "is_block_trade": False,
                "ts_ms": 1798231792700,
            },
        }
        tbl3, rows3 = kalshi_ws.parse_kalshi_ws_message(tr, 1002)
        self.assertEqual(tbl3, "trades")
        self.assertEqual(rows3[0][5], 330_000)
        self.assertEqual(rows3[0][7], 1_440_000)

    @unittest.skipUnless(HAS_CRYPTOGRAPHY, "cryptography not installed in minimal CI python")
    def test_kalshi_and_pmus_auth_headers_ed25519_and_rsa(self) -> None:
        from cryptography.hazmat.primitives import serialization
        from cryptography.hazmat.primitives.asymmetric import ed25519, rsa

        ed_key = ed25519.Ed25519PrivateKey.generate()
        ed_pem = ed_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        h_ed = kalshi_ws.kalshi_auth_headers("kid-ed", ed_pem, "GET", "/trade-api/ws/v2", ts_ms=1700000000000)
        self.assertEqual(h_ed["KALSHI-ACCESS-KEY"], "kid-ed")
        self.assertEqual(len(base64.b64decode(h_ed["KALSHI-ACCESS-SIGNATURE"])), 64)

        rsa_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
        rsa_pem = rsa_key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.PKCS8,
            serialization.NoEncryption(),
        )
        h_rsa = kalshi_ws.kalshi_auth_headers("kid-rsa", rsa_pem, "GET", "/trade-api/ws/v2", ts_ms=1700000000000)
        self.assertEqual(len(base64.b64decode(h_rsa["KALSHI-ACCESS-SIGNATURE"])), 256)

        raw_seed = ed_key.private_bytes(
            serialization.Encoding.Raw,
            serialization.PrivateFormat.Raw,
            serialization.NoEncryption(),
        )
        b64_sec = base64.b64encode(raw_seed + b"\x00" * 32).decode("ascii")
        h_pm = polymarket_us_ws.polymarket_us_auth_headers("pm-id", b64_sec, "GET", "/v1/ws/markets", ts_ms=1700000000000)
        self.assertEqual(h_pm["X-PM-Access-Key"], "pm-id")
        self.assertEqual(len(base64.b64decode(h_pm["X-PM-Signature"])), 64)

    def test_cryptocom_ws_parsers(self) -> None:
        book_msg = {
            "result": {
                "instrument_name": "BTC_USD",
                "channel": "book",
                "data": [{"t": 1798231787000, "u": 42, "bids": [["49340.00", "0.50", "2"]], "asks": [["49348.51", "0.16820", "4"]]}],
            }
        }
        tbl, rows = cryptocom_spot_ws.parse_cryptocom_ws_message(book_msg, 555)
        self.assertEqual(tbl, "book_l2")
        self.assertEqual(len(rows), 2)
        self.assertEqual(rows[0][4], "bid")
        self.assertEqual(rows[1][4], "ask")
        self.assertEqual(rows[1][6], 49_348_510_000)

        tr_msg = {
            "result": {
                "instrument_name": "BTC_USD",
                "channel": "trade",
                "data": [{"d": "123", "t": 1798231787343, "p": "49360.75", "q": "0.00118", "s": "SELL", "i": "BTC_USD"}],
            }
        }
        tbl2, rows2 = cryptocom_spot_ws.parse_cryptocom_ws_message(tr_msg, 556)
        self.assertEqual(tbl2, "trades")
        self.assertEqual(rows2[0][5], 49_360_750_000)

    def test_polymarket_us_s19_gate_refuses_without_flag(self) -> None:
        with redirect_stderr(io.StringIO()):
            rc = polymarket_us_ws.main(["--slugs", "cpc-btc-updown-15m"])
        self.assertEqual(rc, 2)
        with redirect_stderr(io.StringIO()):
            with self.assertRaises(SystemExit) as cm:
                polymarket_us_ws.main(["--co"])
            self.assertEqual(cm.exception.code, 2)

    def test_polymarket_us_subscribe_envelope_parser_and_discovery(self) -> None:
        msgs, next_id = polymarket_us_ws.build_subscribe_messages(
            ["slug-a", "slug-b", "slug-c"],
            chunk_size=2,
            start_req_id=10,
        )
        # 2 subscription types (MARKET_DATA + TRADE) x 2 chunks each = 4 frames
        self.assertEqual(len(msgs), 4)
        self.assertEqual(next_id, 14)
        self.assertEqual(msgs[0], {
            "subscribe": {
                "requestId": "pm-rec-10",
                "subscriptionType": "SUBSCRIPTION_TYPE_MARKET_DATA",
                "marketSlugs": ["slug-a", "slug-b"],
            }
        })
        self.assertEqual(msgs[2]["subscribe"]["subscriptionType"], "SUBSCRIPTION_TYPE_TRADE")
        self.assertEqual(msgs[3]["subscribe"]["marketSlugs"], ["slug-c"])

        md_row = polymarket_us_ws.parse_polymarket_us_ws_message(
            {
                "requestId": "pm-rec-10",
                "subscriptionType": "SUBSCRIPTION_TYPE_MARKET_DATA",
                "marketData": {"marketSlug": "cpc-btc-range-hr", "bids": []},
            },
            1234,
        )
        self.assertIsNotNone(md_row)
        assert md_row is not None
        self.assertEqual(md_row[:3], (1234, "SUBSCRIPTION_TYPE_MARKET_DATA", "cpc-btc-range-hr"))

        tr_row = polymarket_us_ws.parse_polymarket_us_ws_message(
            {
                "requestId": "pm-rec-12",
                "subscriptionType": "SUBSCRIPTION_TYPE_TRADE",
                "trade": {"marketSlug": "cpc-btc-range-hr", "qty": "5.0"},
            },
            1235,
        )
        self.assertIsNotNone(tr_row)
        assert tr_row is not None
        self.assertEqual(tr_row[:3], (1235, "SUBSCRIPTION_TYPE_TRADE", "cpc-btc-range-hr"))

        err_row = polymarket_us_ws.parse_polymarket_us_ws_message({"error": "invalid_message"}, 1236)
        self.assertIsNotNone(err_row)
        assert err_row is not None
        self.assertEqual(err_row[1], "error")

        calls: list[str] = []

        def fake_fetch(pq: str) -> dict:
            calls.append(pq)
            if "categories=crypto" in pq:
                # Place closed/inactive/malformed rows BEFORE valid rows so filtering is exercised.
                return {"markets": [
                    {"slug": "cpc-closed", "active": True, "closed": True},
                    {"slug": "cpc-inactive", "active": False, "closed": False},
                    {"slug": "cpc-missing-flags"},
                    {"slug": "cpc-str-flags", "active": "true", "closed": "false"},
                    {"slug": "cpc-btc-1", "active": True, "closed": False},
                    {"slug": "cpc-btc-2", "active": True, "closed": False},
                ]}
            if "categories=climate" in pq:
                return {"markets": [
                    {"slug": "cpc-btc-1", "active": True, "closed": False},  # duplicate skipped
                    {"slug": "windcli-1", "active": True, "closed": False},
                ]}
            if "categories=finance" in pq:
                return {"markets": [{"slug": "kpic-1", "active": True, "closed": False}]}
            if "categories=macro" in pq:
                return {"markets": [{"slug": "aaagaspc-1", "active": True, "closed": False}]}
            if "categories=sports" in pq:
                return {"markets": [{"slug": "astatc-1", "active": True, "closed": False}]}
            # Top-volume fallback paginated across 2 pages when requested.
            if "offset=200" in pq:
                return {"markets": [{"slug": f"vol-{i}", "active": True, "closed": False} for i in range(200, 260)]}
            if "limit=200" in pq:
                return {"markets": [{"slug": f"vol-{i}", "active": True, "closed": False} for i in range(200)]}
            return {"markets": [
                {"slug": "tec-nfl-1", "active": True, "closed": False},
                {"slug": "tec-nfl-2", "active": True, "closed": False},
            ]}

        # 5 categories with max_slugs=5 still reserves a volume slot (no volume starvation).
        small = polymarket_us_ws.discover_active_slugs(
            "k", "s", categories=("crypto", "climate", "finance", "macro", "sports"),
            max_slugs=5, fetch_json_fn=fake_fetch,
        )
        self.assertEqual(len(small), 5)
        self.assertIn("tec-nfl-1", small)
        self.assertTrue(any("orderBy=volume" in c for c in calls))
        self.assertNotIn("cpc-closed", small)
        self.assertNotIn("cpc-missing-flags", small)
        self.assertNotIn("cpc-str-flags", small)

        # Empty categories paginates beyond 200 up to max_slugs=250.
        paged = polymarket_us_ws.discover_active_slugs(
            "k", "s", categories=(), max_slugs=250, fetch_json_fn=fake_fetch
        )
        self.assertEqual(len(paged), 250)
        self.assertEqual(paged[0], "vol-0")
        self.assertEqual(paged[-1], "vol-249")


class WeatherArchiveParserTests(unittest.TestCase):
    def test_cli_station_extraction(self) -> None:
        self.assertEqual(weather_archive.extract_cli_station("Max temp at Chicago (CLIMDW) for Dec 26"), "KMDW")
        self.assertEqual(weather_archive.extract_cli_station("Max temp at Austin (CLIAUS) for Dec 26"), "KAUS")
        self.assertEqual(weather_archive.extract_cli_station("Max temp at Houston (CLIHOU) for Dec 26"), "KHOU")
        self.assertIsNone(weather_archive.extract_cli_station("No station code here"))

    def test_nbm_nbptx_stream_parser_exact_kaus_values(self) -> None:
        rows = weather_archive.parse_nbm_nbptx_stream(SAMPLE_NBM_KAUS.splitlines(), ["KAUS"])
        # 9 forecast columns in SAMPLE_NBM_KAUS; KOTHER ignored.
        self.assertEqual(len(rows), 9)
        self.assertTrue(all(r[1] == "KAUS" for r in rows))
        # Col 0: FHR=24, UTC=12 (overnight min -> is_high=False), TXNMN=22, SD=2, P10=19..P90=25
        self.assertEqual(rows[0][3], 24)
        self.assertEqual(rows[0][5], False)
        self.assertEqual(rows[0][6], 22.0)
        self.assertEqual(rows[0][7], 2.0)
        self.assertEqual(rows[0][8:13], (19.0, 21.0, 23.0, 24.0, 25.0))
        # Col 1: FHR=36, UTC=00 (daytime max -> is_high=True), TXNMN=61, SD=3, P10=59..P90=64
        self.assertEqual(rows[1][3], 36)
        self.assertEqual(rows[1][5], True)
        self.assertEqual(rows[1][6], 61.0)
        self.assertEqual(rows[1][8:13], (59.0, 60.0, 62.0, 63.0, 64.0))
        # Col 7 & 8: 3-digit FHR=108 & 120 stay perfectly aligned!
        self.assertEqual(rows[7][3], 108)
        self.assertEqual(rows[7][6], 64.0)
        self.assertEqual(rows[8][3], 120)
        self.assertEqual(rows[8][6], 30.0)
        self.assertEqual(rows[8][12], 34.0)

    def test_cli_nws_and_asos1m_parsers(self) -> None:
        cli_rows = weather_archive.parse_iem_cli_json({
            "results": [{"station": "KAUS", "valid": "2026-01-01", "high": 74, "low": 41, "precip": 0.0, "snow": 0.0, "product": "CLIAUS"}]
        })
        self.assertEqual(len(cli_rows), 1)
        self.assertEqual(cli_rows[0][:4], ("KAUS", "2026-01-01", 74.0, 41.0))

        nws_rows = weather_archive.parse_nws_observations_json(
            "KAUS",
            {"features": [{"properties": {"timestamp": "2026-12-25T19:15:00+00:00", "temperature": {"value": 20.0}, "dewpoint": {"value": 10.0}, "textDescription": "Clear"}}]},
            12345,
        )
        self.assertEqual(len(nws_rows), 1)
        self.assertAlmostEqual(nws_rows[0][4], 68.0)

        asos_rows = weather_archive.parse_iem_asos_1m_csv(
            "KAUS",
            "station,station_name,valid(UTC),tmpf\nAUS,Austin,2026-10-15 18:00,89\nAUS,Austin,2026-10-15 18:01,M\n",
        )
        self.assertEqual(asos_rows, [("KAUS", "2026-10-15 18:00", 89.0)])


class RecorderLifecycleTests(unittest.TestCase):
    def setUp(self):
        self.now = 0
        self.clock = SimpleNamespace(monotonic=lambda: self.now, time_ns=lambda: self.now * 10**9, sleep=Mock())
        self.output = self.enterContext(redirect_stdout(io.StringIO()))
        self.enterContext(redirect_stderr(self.output))
        self.signal = self.enterContext(patch("signal.signal"))
        self.urlopen = self.enterContext(patch("urllib.request.urlopen"))
        self.rows = defaultdict(list)
        self.flushes = defaultdict(list)

        class MemorySink(parquet_sink.ParquetTableSink):
            def flush(sink, *, date_tag=None):
                self.flushes[sink.dataset].append(self.now)
                self.rows[sink.dataset].extend(sink._rows)
                sink.total_written_rows += len(sink._rows)
                sink._rows.clear()
                sink._last_flush = self.now

        self.enterContext(patch.object(parquet_sink, "time", self.clock))
        for module in (polymarket_us_ws, kalshi_ws, cryptocom_spot_ws, weather_archive):
            self.enterContext(patch.object(module, "time", self.clock))
            dates = self.enterContext(patch.object(module, "datetime", wraps=datetime))
            dates.now.side_effect = lambda zone: datetime.fromtimestamp(self.now, zone)
            self.enterContext(patch.object(module, "ParquetTableSink", MemorySink))

    def stop(self):
        self.signal.call_args.args[1](None, None)

    def sockets(self, *sessions):
        """Replay (receipt second, frame or exception) pairs, one iterable per connection."""
        self.sent = []
        self.sleeps = []
        refresh = asyncio.Queue()
        real_sleep = asyncio.sleep

        async def sleep(seconds):
            self.sleeps.append(seconds)
            if seconds == 300:  # One Polymarket refresh deadline per scripted receive.
                await refresh.get()
            else:
                self.now += seconds
                await real_sleep(0)

        async def inline(fn, *args, **kwargs):
            return fn(*args, **kwargs)

        @asynccontextmanager
        async def connect(*args, **kwargs):
            sent = []
            self.sent.append(sent)
            if len(self.sent) > len(sessions):
                self.stop()
                raise AssertionError("Unexpected reconnect")
            frames = iter(sessions[len(self.sent) - 1])

            async def send(raw):
                sent.append(json.loads(raw))

            async def recv():
                await real_sleep(0)
                event = next(frames, None)
                if event is None:
                    self.stop()
                    raise asyncio.TimeoutError
                self.now, frame = event
                refresh.put_nowait(None)
                await real_sleep(0)
                if isinstance(frame, Exception):
                    raise frame
                return json.dumps(frame)

            yield SimpleNamespace(send=send, recv=recv)

        self.enterContext(patch.dict(sys.modules, websockets=SimpleNamespace(connect=connect)))
        self.enterContext(patch("asyncio.sleep", sleep))
        self.offload = self.enterContext(patch("asyncio.to_thread", side_effect=inline))
        self.enterContext(patch.object(polymarket_us_ws, "load_env_0600", return_value={
            "POLYMARKET_US_API_KEY_ID": "test", "POLYMARKET_US_API_SECRET": "test",
        }))
        self.enterContext(patch.object(polymarket_us_ws, "polymarket_us_auth_headers", return_value={}))
        self.enterContext(patch.object(kalshi_ws, "load_env_0600", return_value={
            "KALSHI_API_KEY_ID": "test", "KALSHI_PRIVATE_KEY_PATH": "unused",
        }))
        self.enterContext(patch.object(Path, "read_bytes", return_value=b"test"))
        self.enterContext(patch.object(kalshi_ws, "kalshi_auth_headers", return_value={}))

    def assert_subscriptions(self, messages, slugs):
        chunks = [slugs[i:i + 50] for i in range(0, len(slugs), 50)]
        self.assertEqual(len(messages), 2 * len(chunks))
        for channel in ("SUBSCRIPTION_TYPE_MARKET_DATA", "SUBSCRIPTION_TYPE_TRADE"):
            self.assertEqual([m["subscribe"]["marketSlugs"] for m in messages
                              if m["subscribe"]["subscriptionType"] == channel], chunks)

    def test_polymarket_replaces_membership_without_retrying_rejected_batches(self):
        initial = [f"m{i}" for i in range(200)]
        selections = [initial]
        for count in (1, 35, 66):
            selections.append(selections[-1][count:] + [f"new{count}-{i}" for i in range(count)])
        selections.append(selections[-1][:42])
        rejected = {"requestId": "pm-rec-2", "error": {"message": "subscription capacity exceeded"}}
        self.sockets([(1, rejected), (301, {}), (601, {}), (901, {}), (1201, {})],
                     [(1501, {})], [(1801, {})], [(2101, {})], [])
        oversized = [f"m{i}" for i in range(251)]
        discoveries = [initial, initial, initial[::-1], URLError("DNS"), oversized, *selections[1:]]
        with patch.object(polymarket_us_ws, "discover_active_slugs", side_effect=discoveries) as discover:
            self.assertEqual(polymarket_us_ws.main(["--confirm-s19-approved"]), 0)
        self.assertEqual(discover.call_count, len(discoveries))
        self.assertEqual(discover.call_args.kwargs["max_slugs"], 200)
        self.assertEqual(len(self.sent), len(selections))
        for messages, selection in zip(self.sent, selections):
            self.assert_subscriptions(messages, selection)
        self.assertEqual(json.loads(self.rows["ws_frames"][0][-1]), rejected)
        self.assertIn("URLError", self.output.getvalue())
        self.assertIn("12 subscription requests", self.output.getvalue())
        self.assertEqual(set(self.sleeps), {300})

    def test_polymarket_approval_and_request_budget_before_connect(self):
        self.sockets([])
        slugs = [f"m{i}" for i in range(251)]
        self.assertEqual(polymarket_us_ws.main([]), 2)
        with self.assertRaises(SystemExit) as blocked:
            polymarket_us_ws.main(["--confirm-s19"])
        self.assertEqual(blocked.exception.code, 2)
        approved = ["--confirm-s19-approved"]
        self.assertNotEqual(polymarket_us_ws.main(approved + ["--slugs", ",".join(slugs)]), 0)
        with patch.object(polymarket_us_ws, "discover_active_slugs", return_value=slugs):
            self.assertNotEqual(polymarket_us_ws.main(approved + ["--max-slugs", "251"]), 0)
        self.assertEqual(self.sent, [])
        self.assertEqual(self.sleeps, [])
        self.assertEqual(polymarket_us_ws.main(approved + ["--slugs", ",".join(slugs[:250])]), 0)
        self.assertEqual(len(self.sent), 1)
        self.assert_subscriptions(self.sent[0], slugs[:250])

    gold = "KXGOLD15M-26DEC251600-00"

    def snapshot(self):
        return {"type": "orderbook_snapshot", "seq": 7, "msg": {
            "market_ticker": self.gold, "yes_dollars_fp": [["0.4400", "1"]], "no_dollars_fp": [["0.5300", "2"]],
        }}

    def test_kalshi_weather_startup_recovery_and_gold_telemetry(self):
        from pm_harness.telemetry_physics import kalshi_book_rows_to_observations

        self.sockets([(3, {"id": 2, "type": "subscribed", "msg": {"channel": "orderbook_delta"}}),
                      (4, {"id": 2, "type": "ok"}), (5, self.snapshot()), (6, ConnectionResetError())], [])
        btc = [f"KXBTC15M-{i:03}" for i in range(100)]
        weather = {"series": [{"ticker": "KXHIGHMDW"}, {"ticker": "KXLOWTSEA"}]}
        markets = [{"markets": [{"ticker": t} for t in btc]}, {"markets": [{"ticker": self.gold}]},
                   {"markets": [{"ticker": "KXHIGHMDW-A", "rules_primary": "(CLIMDW)"}]},
                   {"markets": [{"ticker": "KXLOWTSEA-B"}]}]
        replies = [URLError("DNS"), weather, *markets, *markets]
        with patch.object(kalshi_ws, "_paced_get_json", side_effect=replies) as get:
            self.assertEqual(kalshi_ws.main(["--series", "KXBTC15M,KXGOLD15M", "--include-weather"]), 0)
        self.assertEqual(self.sleeps, [2, 2])
        self.assertEqual(sum("/series?" in c.args[0] for c in get.call_args_list), 2)
        calls = self.offload.await_args_list
        self.assertEqual([c.args[0] for c in calls].count(kalshi_ws.discover_us_weather_series), 2)
        self.assertEqual([c.args[1] for c in calls if c.args[0] is kalshi_ws.discover_open_tickers],
                         [["KXBTC15M", "KXGOLD15M", "KXHIGHMDW", "KXLOWTSEA"]] * 2)
        self.assertEqual(len(self.sent), 2)
        for batches in self.sent:
            self.assertEqual([(m["id"], m["params"]["market_tickers"]) for m in batches],
                             [(1, btc), (2, [self.gold, "KXHIGHMDW-A"])])
        log = self.output.getvalue()
        self.assertIn("KXGOLD15M open=1", log)
        for status in ("subscribe", "subscribed", "ok"):
            self.assertIn(f"{status} id=2 priority={self.gold}", log)
        self.assertIn(f"first book {self.gold} id=2", log)
        names = [name for name, _ in kalshi_ws.BOOK_SCHEMA]
        rows = [dict(zip(names, row, strict=True)) for row in self.rows["book_l2"]]
        self.assertEqual([(r["ticker"], r["side"]) for r in rows], [(self.gold, "yes"), (self.gold, "no")])
        observations = kalshi_book_rows_to_observations(rows)
        self.assertEqual([o["spread_ticks"] for o in observations], [3])

    def test_kalshi_empty_gold_then_rejected_rolled_subscription(self):
        self.sockets([(300, {}), (301, {}), (302, {"id": 2, "type": "error", "msg": {"code": 9}})])
        btc = {"markets": [{"ticker": "KXBTC15M-A"}]}
        with patch.object(kalshi_ws, "_paced_get_json", side_effect=[
            btc, {"markets": []}, btc, {"markets": [{"ticker": self.gold}]},
        ]):
            self.assertEqual(kalshi_ws.main(["--series", "KXBTC15M,KXGOLD15M"]), 0)
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(self.sent[0][1]["params"]["market_tickers"], [self.gold])
        log = self.output.getvalue()
        self.assertIn("KXGOLD15M open=0", log)
        self.assertIn(f"error id=2 priority={self.gold}", log)
        self.assertNotIn("first book", log)
        self.assertFalse(self.rows["book_l2"])

    def test_kalshi_single_background_refresh_does_not_interrupt_books_or_flushes(self):
        rolled = "KXGOLD15M-26DEC251615-00"
        release = asyncio.Event()
        starts = []

        async def discover(fn, series, **kwargs):
            starts.append(self.now)
            if len(starts) == 1:
                return [self.gold]
            if len(starts) == 2:
                await release.wait()
            if len(starts) == 3:
                raise URLError("refresh failed")
            return [self.gold, rolled]

        def stream():
            for second in (10, 25, 40, 59):
                yield second, self.snapshot()
            yield 60, asyncio.TimeoutError()
            yield 75, self.snapshot()
            release.set()
            for second in (76, 90, 91, 105, 106):
                yield second, self.snapshot()

        self.sockets(stream())
        self.offload.side_effect = discover
        capture = kalshi_ws.record_ws(out_root=Path("."), series_list=["KXGOLD15M"], include_weather=False,
                                      env_file=Path("unused"), duration_secs=120, min_free_gib=0, refresh_secs=10)
        counts = asyncio.run(asyncio.wait_for(capture, timeout=2))
        self.assertEqual(starts[:2], [0, 10])
        self.assertGreaterEqual(len(starts), 4)
        self.assertGreaterEqual(starts[2], 75)
        self.assertIn("refresh failed", self.output.getvalue())
        self.assertEqual(self.sleeps, [])
        self.assertEqual(len(self.sent), 1)
        self.assertEqual(self.sent[0], [
            {"id": i, "cmd": "subscribe", "params": {"channels": ["orderbook_delta", "trade", "ticker"],
                                                     "market_tickers": [ticker]}}
            for i, ticker in enumerate((self.gold, rolled), 1)
        ])
        self.assertEqual(self.flushes["book_l2"][0], 60)
        self.assertEqual(counts["book_l2"], 20)
        self.assertEqual([r[0] // 10**9 for r in self.rows["book_l2"][::2]], [10, 25, 40, 59, 75, 76, 90, 91, 105, 106])
        self.assertEqual(self.output.getvalue().count("first book"), 1)

    def test_kalshi_reconnect_reuses_inflight_discovery_on_new_socket(self):
        release = asyncio.Event()
        started = []
        rolled = "KXGOLD15M-26DEC251615-00"

        async def discover(fn, series, **kwargs):
            started.append(self.now)
            if len(started) == 1:
                return [self.gold]
            async with asyncio.timeout(2):
                await release.wait()
            return [rolled]

        def reconnect():
            yield 305, self.snapshot()
            release.set()
            yield 306, {}
            yield 307, {"id": 2, "type": "ok"}

        self.sockets([(300, {}), (301, ConnectionResetError())], reconnect())
        self.offload.side_effect = discover
        self.assertEqual(kalshi_ws.main(["--series", "KXGOLD15M", "--duration-secs", "310"]), 0)
        self.assertEqual(started, [0, 300])
        self.assertEqual([[m["params"]["market_tickers"] for m in s] for s in self.sent],
                         [[[self.gold]], [[self.gold], [rolled]]])
        self.assertIn(f"ok id=2 priority={rolled}", self.output.getvalue())

    def test_kalshi_stop_during_refresh_skips_remaining_series(self):
        self.sockets([(300, {}), (301, {})])

        def market(url):
            if self.now >= 300:
                self.stop()
            return {"markets": [{"ticker": self.gold}]}

        with patch.object(kalshi_ws, "_paced_get_json", side_effect=market) as get:
            self.assertEqual(kalshi_ws.main(["--series", "KXGOLD15M,KXBTC15M"]), 0)
        self.assertEqual(get.call_count, 3)  # Both initial series, then only the first on refresh.

    def test_kalshi_empty_snapshot_logs_first_book_once(self):
        empty_snap = {"type": "orderbook_snapshot", "seq": 1, "msg": {"market_ticker": self.gold, "yes": [], "no": []}}
        delta = {"type": "orderbook_delta", "seq": 2, "msg": {"market_ticker": self.gold, "price": 50, "delta": 5, "side": "yes"}}
        self.sockets([(1, {"id": 1, "type": "subscribed", "msg": {"sid": 1}}), (2, empty_snap), (3, delta)])
        with patch.object(kalshi_ws, "discover_open_tickers", return_value=[self.gold]):
            self.assertEqual(kalshi_ws.main(["--series", "KXGOLD15M"]), 0)
        self.assertEqual(len(self.rows["book_l2"]), 2)
        self.assertEqual(self.output.getvalue().count(f"Kalshi WS first book {self.gold} id=1"), 1)

    def test_cryptocom_recovery_waits_for_nonempty_books(self):
        def book(pair, seq, bids=True):
            data = {"u": seq, "bids": [["3", "2", "1"]] if bids else []}
            return {"result": {"instrument_name": pair, "channel": "book", "data": [data]}}

        before = []

        def reconnect():
            yield 10, {"id": 1, "code": 0}
            yield 11, book("BTC_USD", 999, bids=False)
            yield 12, {"result": {"channel": "trade", "data": [{"i": "BTC_USD", "p": "3", "q": "2"}]}}
            before.append(self.output.getvalue())
            yield 69, book("BTC_USD", 1)
            yield 70, book("BTC_USD", 5)
            yield 71, book("ETH_USD", 22)

        self.sockets([(2, {"id": 81, "method": "public/heartbeat"}), (3, book("BTC_USD", 80)),
                      (5, book("BTC_USD", 93)), (6, ConnectionResetError())], reconnect())
        self.assertEqual(cryptocom_spot_ws.main(["--pairs", "BTC_USD,ETH_USD"]), 0)
        subscribe = {"id": 1, "method": "subscribe", "params": {"channels": [
            "book.BTC_USD.10", "trade.BTC_USD", "book.ETH_USD.10", "trade.ETH_USD",
        ]}}
        self.assertEqual(self.sent, [[subscribe, {"id": 81, "method": "public/respond-heartbeat"}], [subscribe]])
        self.assertEqual(self.sleeps, [1, 2, 1])
        for table in ("book_l2", "trades"):
            self.assertEqual(self.flushes[table][0], 6)
        self.assertEqual([row[2] for row in self.rows["book_l2"]], [80, 93, 1, 5, 22])
        self.assertNotIn("recovered", before[0])
        logs = [line for line in self.output.getvalue().splitlines() if "recovered" in line]
        self.assertEqual(len(logs), 2)
        self.assertIn("recovered BTC_USD gap_s=64.000", logs[0])
        self.assertIn("recovered ETH_USD", logs[1])
        self.assertNotIn("gap_s=", logs[1])

    observation = b'{"features":[{"properties":{"timestamp":"2026-12-24T01:00:00Z"}}]}'

    def test_nws_station_failures_preserve_successes_before_and_after(self):
        broken = io.BytesIO()
        broken.read = Mock(side_effect=http.client.IncompleteRead(b"incomplete"))
        self.urlopen.side_effect = [
            io.BytesIO(self.observation), URLError(TimeoutError("handshake timed out")), TimeoutError(),
            ConnectionResetError(), broken, io.BytesIO(self.observation),
        ]
        self.assertEqual(weather_archive.main(["--nws-live", "--stations", "KAUS,KSEA,KLAX,KPHX,KBOS,KMDW"]), 0)
        self.assertEqual([r[1] for r in self.rows["nws_obs_5m"]], ["KAUS", "KMDW"])
        self.assertEqual(len(self.flushes["nws_obs_5m"]), 1)

    def bulletin(self, body=SAMPLE_NBM_KAUS.encode(), length=None):
        response = io.BytesIO(body)
        response.headers = {"Content-Length": str(len(body) if length is None else length)}
        return response

    def poll_weather(self, times, bulletins, *args, iem_error=None):
        polls = iter(times)
        stamp = None
        requests = []
        iem_polls = []
        responses = iter(bulletins)

        def open_response(req, timeout):
            nonlocal stamp
            url = req.full_url
            if url.startswith(weather_archive.NBM_S3_BASE):
                requests.append((stamp, url.split("/blend.")[1].split("/text/")[0]))
                response = next(responses)
                if isinstance(response, Exception):
                    raise response
                return response
            if url.startswith(weather_archive.IEM_CLI_URL):
                iem_polls.append(stamp)
                if iem_error:
                    raise iem_error
                return io.BytesIO(b'{"results":[]}')
            self.assertIn("/stations/KAUS/observations", url)
            stamp = next(polls)
            self.now = int(datetime.fromisoformat(stamp).replace(tzinfo=timezone.utc).timestamp())
            if stamp == times[-1]:
                self.stop()
            return io.BytesIO(self.observation)

        self.urlopen.side_effect = open_response
        self.assertEqual(weather_archive.main(["--live-poll-secs", "1", "--stations", "KAUS", *args]), 0)
        self.assertEqual(len(self.rows["nws_obs_5m"]), len(times))
        return requests, iem_polls

    def test_weather_live_retries_due_cycle_independently_of_iem(self):
        times = ["2026-12-24T01:05", "2026-12-24T01:10", "2026-12-24T01:15", "2026-12-24T07:00"]
        requests, iem = self.poll_weather(
            times, [HTTPError("nbm", 404, "pending", {}, None), self.bulletin(), self.bulletin()],
            iem_error=ConnectionResetError(),
        )
        self.assertEqual(requests, [(times[0], "20261224/01"), (times[1], "20261224/01"), (times[3], "20261224/07")])
        self.assertEqual(iem, [times[0], times[3]])
        self.assertEqual(len(self.rows["nbm_station"]), 18)

    def test_weather_live_retries_incomplete_or_empty_bulletins(self):
        times = [f"2026-12-24T13:{minute:02}" for minute in range(0, 35, 5)]

        class Interrupted(io.BytesIO):
            headers = {}

            def __iter__(self):
                yield from SAMPLE_NBM_KAUS.encode().splitlines(True)
                raise http.client.IncompleteRead(b"")

        requests, iem = self.poll_weather(times, [
            HTTPError("nbm", 503, "unavailable", {}, None), URLError("DNS"), Interrupted(),
            self.bulletin(SAMPLE_NBM_KAUS.encode()[:491], 602), self.bulletin(b""), self.bulletin(),
        ], iem_error=URLError("DNS"))
        self.assertEqual(requests, [(t, "20261224/13") for t in times[:-1]])
        self.assertEqual(iem, [times[0]])
        self.assertEqual(len(self.rows["nbm_station"]), 9)
        self.assertIn("491/602", self.output.getvalue())

    def test_weather_live_custom_cycles_and_midnight_rollover(self):
        times = ["2026-12-24T23:55", "2026-12-25T00:05", "2026-12-25T03:00", "2026-12-26T03:00"]
        requests, iem = self.poll_weather(
            times, [HTTPError("nbm", 404, "pending", {}, None), self.bulletin(b""), self.bulletin(), self.bulletin()],
            "--nbm-cycles", "21,3",
        )
        self.assertEqual(requests, list(zip(times, ["20261224/21", "20261224/21", "20261225/03", "20261226/03"])))
        self.assertEqual(iem, [times[0], times[2], times[3]])

    def test_weather_historical_full_cycles(self):
        no_length = self.bulletin()
        no_length.headers.clear()
        self.urlopen.side_effect = [no_length, self.bulletin(length="unknown"), self.bulletin(), self.bulletin()]
        self.assertEqual(weather_archive.main(["--nbm-date", "2026-12-24", "--stations", "KAUS"]), 0)
        self.assertEqual([c.args[0].full_url for c in self.urlopen.call_args_list], [
            f"{weather_archive.NBM_S3_BASE}/blend.20261224/{hour}/text/blend_nbptx.t{hour}z"
            for hour in ("01", "07", "13", "19")
        ])
        self.assertEqual(len(self.rows["nbm_station"]), 36)

    def test_weather_nbm_auto_flush_keeps_requested_partition_across_midnight(self):
        def slow_download(req, timeout):
            self.now += 65
            return self.bulletin()

        self.urlopen.side_effect = slow_download
        if not parquet_sink.HAS_PYARROW:
            self.enterContext(patch.multiple(parquet_sink, HAS_PYARROW=True, pa=Mock(), pq=Mock()))
            parquet_sink.pa.schema.return_value = []
            parquet_sink.pq.write_table.side_effect = lambda table, path, compression: path.touch()
        self.enterContext(patch.object(parquet_sink, "check_host_headroom"))
        self.enterContext(patch.object(weather_archive, "ParquetTableSink", parquet_sink.ParquetTableSink))
        with tempfile.TemporaryDirectory() as root, patch.object(parquet_sink, "datetime") as clock:
            clock.now.return_value = datetime(2026, 12, 25, 0, 0, 5, tzinfo=timezone.utc)
            self.assertEqual(weather_archive.collect_nbm(Path(root), ["KAUS"], "2026-12-24", ["19"], 0), 9)
            files = list((Path(root) / "nbm_station").glob("*/*.parquet"))
            self.assertEqual([p.parent.name for p in files], ["2026-12-24"])

    def test_weather_live_storage_and_parser_errors_propagate(self):
        self.urlopen.side_effect = [self.bulletin(), io.BytesIO(self.observation), io.BytesIO(b"{}")]
        with patch.object(weather_archive.ParquetTableSink, "extend", side_effect=OSError("storage")):
            with self.assertRaisesRegex(OSError, "storage"):
                weather_archive.collect_nbm(Path("."), ["KAUS"], "2026-12-24", ["19"], 0, live=True)
            with self.assertRaisesRegex(OSError, "storage"):
                weather_archive.collect_nws_live(Path("."), ["KAUS"], 1, 0)
        with patch.object(weather_archive, "parse_iem_cli_json", side_effect=OSError("parser")):
            with self.assertRaisesRegex(OSError, "parser"):
                weather_archive.collect_iem_cli(Path("."), ["KAUS"], 2026, 0, live=True)

    def test_disk_and_memory_guards_exit_at_all_four_entry_points(self):
        book = {"result": {"channel": "book", "instrument_name": "BTC_USD",
                           "data": [{"bids": [["3", "2", "1"]]}]}}
        cases = [
            (polymarket_us_ws, ["--confirm-s19-approved", "--slugs", "a"], "append"),
            (kalshi_ws, [], "extend"),
            (cryptocom_spot_ws, ["--pairs", "BTC_USD"], "extend"),
            (weather_archive, ["--nws-live", "--stations", "KAUS"], "extend"),
        ]
        sessions = [[(1, {})], [(2, self.snapshot())], [(4, ConnectionResetError())], [(8, book)]]
        self.sockets(*sessions, *sessions)
        self.enterContext(patch.object(kalshi_ws, "discover_open_tickers", return_value=[self.gold]))
        for guard, code in ((parquet_sink.DiskGuardError, 42), (parquet_sink.MemGuardError, 46)):
            for module, args, method in cases:
                with self.subTest(module=module.__name__, guard=guard.__name__):
                    self.urlopen.return_value = io.BytesIO(self.observation)
                    with patch.object(module.ParquetTableSink, method, side_effect=guard("guard")):
                        self.assertEqual(module.main(args), code)
        self.assertNotIn("first book", self.output.getvalue())
        self.assertNotIn("recovered", self.output.getvalue())


if __name__ == "__main__":
    unittest.main()
