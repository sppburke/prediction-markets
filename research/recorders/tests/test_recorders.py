#!/usr/bin/env python3
"""Deterministic offline tests for Package 1 Day-0 recorders & free US weather archive."""
from __future__ import annotations

import base64
from collections import namedtuple
from contextlib import redirect_stderr
import io
import math
import os
from pathlib import Path
import sys
import tempfile
import unittest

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


if __name__ == "__main__":
    unittest.main()
