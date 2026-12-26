#!/usr/bin/env python3
"""Deterministic regression & acceptance tests for Pipeline Optimization v2 pillars."""
from __future__ import annotations

from contextlib import redirect_stdout
from datetime import datetime, timezone
from decimal import Decimal
import io
import json
from pathlib import Path
import sys
import tempfile
import unittest

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from pm_harness import (
    cli,
    firewall,
    ledger,
    portfolio,
    preflight,
    registration,
    replay,
    stats,
    telemetry_physics,
    venue_physics,
)


class FirewallAndPreflightV2Tests(unittest.TestCase):
    def test_strict_bounds_bi5_invalid_date_and_unknown_hub_paths(self) -> None:
        # Lower bound enforced in dev_train (PM US starts 2026-11-11) & private_exam (starts 2026-12-01)
        pm_base = "/mnt/data/market-data/local/prediction-markets/pmdata-polymarket-us/data"
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{pm_base}/2026-11-06/btc.parquet", "dev_train")
        firewall.validate_path_for_stage(f"{pm_base}/2026-11-15/btc.parquet", "dev_train")

        ke_base = "/mnt/data/market-data/local/prediction-markets/kalshi-eye/data/book_l2"
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{ke_base}/date=2026-11-30/book.parquet", "private_exam")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{ke_base}/date=2026-02-30/book.parquet", "dev_train")

        # Dukascopy BI5 0-based months (2026/00 = Jan 2026 -> blocked in dev_train, allowed in private_exam)
        dk_base = "/mnt/data/market-data/local/fx/dukascopy-s3/XAUUSD"
        firewall.validate_path_for_stage(f"{dk_base}/2025/11/15_ticks.bi5", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{dk_base}/2026/00/15_ticks.bi5", "dev_train")
        firewall.validate_path_for_stage(f"{dk_base}/2026/00/15_ticks.bi5", "private_exam")

        # Unknown hub provider rejected; aggregate batch MANIFEST.json concealed; stage preflight_manifest allowed
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage("/mnt/data/market-data/local/unknown_vendor/2026-11-15.parquet", "dev_train")
        batch = "/mnt/data/market-data/local/batches/pm-wave-01"
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{batch}/MANIFEST.json", "dev_train")
        firewall.validate_path_for_stage(f"{batch}/dev_train/preflight_manifest.json", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(
                f"{batch}/dev_train/kalshi_eye/2026-11-20.parquet",
                "dev_train",
                approved_batch_id="pm-other-batch",
            )

    def test_preflight_catches_r08_r18_r21_failures_before_coding(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            bdir = Path(td) / "pm-wave-99"
            stage_dir = bdir / "dev_train"
            stage_dir.mkdir(parents=True)
            manifest = {
                "schema": "market-data-preflight/v1",
                "batch_id": "pm-wave-99",
                "stage": "dev_train",
                "datasets": {
                    "kalshi_eye": {
                        "status": "present",
                        "allowed_dates": ["2026-10-12", "2026-11-30"],
                        "observed_dates": ["2026-10-12", "2026-11-30"],
                        "tables": {
                            "book_l2": {
                                "status": "present",
                                "files": 50,
                                "rows": 1000,
                                "covered_days": 50,
                                "series": {
                                    "KXBTC15M": {"files": 25, "rows": 500, "covered_days": 25},
                                    "KXEARN": {"files": 25, "rows": 500, "covered_days": 25},
                                },
                            },
                            "trades": {
                                "status": "present",
                                "files": 25,
                                "rows": 300,
                                "covered_days": 25,
                                "series": {"KXBTC15M": {"files": 25, "rows": 300, "covered_days": 25}},
                            },
                        },
                        "capabilities": {
                            "has_markets": False,
                            "has_fee_metadata": False,
                            "has_settlements": False,
                            "book_trade_overlap_days_total": 25,
                            "book_trade_overlap_days": {"KXBTC15M": 25},
                            "book_trade_series": ["KXBTC15M"],
                            "book_without_trade_series": ["KXEARN"],
                        },
                    },
                    "the_odds_api": {
                        "status": "present",
                        "allowed_dates": ["2025-08-15", "2026-11-30"],
                        "observed_dates": ["2026-10-12", "2026-11-30"],
                        "tables": {
                            "data": {
                                "status": "present",
                                "files": 50,
                                "rows": 5000,
                                "covered_days": 50,
                                "sports": {"icehockey_nhl": {"files": 50, "rows": 5000, "covered_days": 50}},
                            }
                        },
                        "capabilities": {"has_markets": False, "has_fee_metadata": False, "has_settlements": False, "book_trade_overlap_days_total": 0, "book_trade_overlap_days": {}, "book_trade_series": [], "book_without_trade_series": []},
                    },
                },
            }
            (stage_dir / "preflight_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

            # Ready check for KXBTC15M maker replay (without markets/settlements) passes
            r_ok = preflight.check_preflight(
                bdir, dataset="kalshi_eye", tables=["book_l2", "trades"], series=["KXBTC15M"], require_maker_replay=True
            )
            self.assertTrue(r_ok.passed)

            # r21: KXEARN has book_l2 but NO trades -> BLOCKED_DATA
            r21 = preflight.check_preflight(
                bdir, dataset="kalshi_eye", tables=["book_l2"], series=["KXEARN"], require_maker_replay=True
            )
            self.assertFalse(r21.passed)
            self.assertEqual(r21.status, "BLOCKED_DATA")
            self.assertTrue(any("NO_MATCHING_TRADE_SERIES" in x for x in r21.reasons))

            # r08: missing markets & settlements -> BLOCKED_DATA
            r08 = preflight.check_preflight(
                bdir, dataset="kalshi_eye", require_markets=True, require_official_settlement=True
            )
            self.assertFalse(r08.passed)
            self.assertTrue(any("MISSING_MARKETS" in x for x in r08.reasons))
            self.assertTrue(any("MISSING_SETTLEMENTS" in x for x in r08.reasons))

            # r18: NBA missing from sports -> BLOCKED_DATA
            r18 = preflight.check_preflight(bdir, dataset="the_odds_api", sports=["basketball_nba"])
            self.assertFalse(r18.passed)
            self.assertTrue(any("MISSING_OR_THIN_SPORT" in x for x in r18.reasons))

    def test_preflight_overlap_empty_rows_fee_meta_and_structured_bounds(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            # Batch ID carrying a Dec 2026 administrative timestamp MUST NOT fail valid Nov dev_train coverage
            bdir = Path(td) / "pm-2026-12-25"
            stage_dir = bdir / "dev_train"
            stage_dir.mkdir(parents=True)
            manifest = {
                "schema": "market-data-preflight/v1",
                "batch_id": "pm-2026-12-25",
                "stage": "dev_train",
                "created_utc": "2026-12-25T18:00:00Z",
                "datasets": {
                    "kalshi_eye": {
                        "status": "present",
                        "allowed_dates": ["2026-10-12", "2026-11-30"],
                        "observed_dates": ["2026-11-01", "2026-11-30"],
                        "tables": {
                            "book_l2": {
                                "status": "present",
                                "files": 25,
                                "rows": 500,
                                "covered_days": 25,
                                "series": {"KXTHIN": {"files": 25, "rows": 500, "covered_days": 25}},
                            },
                            "trades": {
                                "status": "present",
                                "files": 1,
                                "rows": 10,
                                "covered_days": 1,
                                "series": {"KXTHIN": {"files": 1, "rows": 10, "covered_days": 1}},
                            },
                            "empty_tbl": {"status": "present", "files": 5, "rows": 0, "covered_days": 5},
                            "markets": {"status": "present", "files": 1, "rows": 10, "covered_days": 1, "schema_columns": {"ticker": "VARCHAR"}},
                        },
                        "capabilities": {
                            "has_markets": True,
                            "has_fee_metadata": False,
                            "has_settlements": False,
                            "book_trade_overlap_days_total": 1,
                            "book_trade_overlap_days": {"KXTHIN": 1},
                            "book_trade_series": ["KXTHIN"],
                        },
                    },
                },
            }
            (stage_dir / "preflight_manifest.json").write_text(json.dumps(manifest), encoding="utf-8")

            # 25 book days + 1 overlapping trade day fails min_days=10 maker replay (both with and without --series)
            r_thin = preflight.check_preflight(
                bdir, dataset="kalshi_eye", series=["KXTHIN"], min_days=10, require_maker_replay=True
            )
            self.assertFalse(r_thin.passed)
            self.assertTrue(any("INSUFFICIENT_MAKER_OVERLAP_DAYS" in x for x in r_thin.reasons))

            r_noser = preflight.check_preflight(
                bdir, dataset="kalshi_eye", min_days=10, require_maker_replay=True
            )
            self.assertFalse(r_noser.passed)
            self.assertTrue(any("INSUFFICIENT_BOOK_TRADE_OVERLAP" in x for x in r_noser.reasons))

            # Empty table (rows=0) fails preflight
            r_empty = preflight.check_preflight(bdir, dataset="kalshi_eye", tables=["empty_tbl"])
            self.assertFalse(r_empty.passed)
            self.assertTrue(any("EMPTY_TABLE_ZERO_ROWS" in x for x in r_empty.reasons))

            # Markets table lacking fee_type/fee_multiplier fails --require-markets on Kalshi
            r_nofee = preflight.check_preflight(bdir, dataset="kalshi_eye", require_markets=True)
            self.assertFalse(r_nofee.passed)
            self.assertTrue(any("MISSING_FEE_METADATA" in x for x in r_nofee.reasons))

            # Separate batch with cme_1s reporting Jan 2026 in dev_train triggers dataset-specific PermissionError!
            bdir_bad = Path(td) / "pm-cme-bad"
            (bdir_bad / "dev_train").mkdir(parents=True)
            (bdir_bad / "dev_train" / "preflight_manifest.json").write_text(
                json.dumps({
                    "schema": "market-data-preflight/v1",
                    "batch_id": "pm-cme-bad",
                    "stage": "dev_train",
                    "datasets": {
                        "cme_1s": {
                            "status": "present",
                            "allowed_dates": ["2025-05-01", "2025-12-31"],
                            "observed_dates": ["2025-06-01", "2026-01-10"],
                            "tables": {"data": {"status": "present", "files": 5, "rows": 100, "covered_days": 5}},
                            "capabilities": {},
                        }
                    },
                }),
                encoding="utf-8",
            )
            with self.assertRaises(PermissionError):
                preflight.check_preflight(bdir_bad, dataset="cme_1s")

    def test_firewall_slash_dates_monthly_asos_and_daily_bi5_candles(self) -> None:
        wf = "/mnt/data/market-data/local/weather/iem_asos_1m"
        firewall.validate_path_for_stage(f"{wf}/2026-11/KAUS.parquet", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{wf}/2026-12/KAUS.parquet", "dev_train")
        # 2026-12 monthly file spans Dec 1..31, crossing the Dec 17 private_exam boundary -> blocked in private_exam!
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{wf}/2026-12/KAUS.parquet", "private_exam")
        ke = "/mnt/data/market-data/local/prediction-markets/kalshi-eye/data/book_l2"
        firewall.validate_path_for_stage(f"{ke}/2026/11/30/book.parquet", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{ke}/2026/12/01/book.parquet", "dev_train")
        dk = "/mnt/data/market-data/local/fx/dukascopy-s3/BUNDTREUR"
        firewall.validate_path_for_stage(f"{dk}/2025/11/31/BID_candles_min_1.bi5", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{dk}/2026/00/02/ASK_candles_min_1.bi5", "dev_train")

    def test_review_regressions_all_pillars_end_to_end(self) -> None:
        # 1. Kalshi multi-level order-level rounding passed DIRECTLY (no lambda tuple swap!) + fractional fills
        book = replay.L2Book()
        book.apply(ts_recv_ns=10, side="no", price="0.95", size="1", is_snapshot=True, seq=1)  # YES ask 0.05
        book.apply(ts_recv_ns=10, side="no", price="0.94", size="1", is_snapshot=True, seq=1)  # YES ask 0.06
        walk = book.walk_taker("yes", "2", order_fee_fn=venue_physics.kalshi_multi_fill_fee)
        self.assertTrue(walk.complete)
        self.assertEqual(walk.total_fee_usd, Decimal("0.01"))
        b_frac = replay.L2Book()
        b_frac.apply(ts_recv_ns=11, side="no", price="0.80", size="0.9", is_snapshot=True, seq=2)  # YES ask 0.20
        b_frac.apply(ts_recv_ns=11, side="no", price="0.79", size="0.9", is_snapshot=True, seq=2)  # YES ask 0.21
        w_frac = b_frac.walk_taker("yes", "1.8", order_fee_fn=venue_physics.kalshi_multi_fill_fee)
        self.assertEqual(w_frac.total_fee_usd, Decimal("0.03"))
        # Polymarket US combo taker includes 0.60 * p^8 * C * p * (1 - p): 100 @ 0.90 = $2.95
        self.assertEqual(venue_physics.polymarket_us_fee(100, "0.90", role="taker", is_combo=True), Decimal("2.95"))

        # 2. Dutch-book routes through contract-level fee_type (maker fees turn +$0.01 into -$0.03)
        self.assertEqual(
            venue_physics.dutch_book_net_edge(
                ["0.26", "0.25", "0.24", "0.24"],
                venue="kalshi",
                role="maker",
                fee_type="quadratic_with_maker_fees",
                fee_multiplier="1.0",
            ),
            Decimal("-0.03"),
        )
        # CLI fee-calc supports fractional contracts + --fee-type + --fee-multiplier
        buf = io.StringIO()
        with redirect_stdout(buf):
            rc = cli.main([
                "fee-calc", "--venue", "kalshi", "--role", "maker",
                "--contracts", "10.5", "--price", "0.50",
                "--fee-type", "quadratic_with_maker_fees", "--fee-multiplier", "1.0",
            ])
        self.assertEqual(rc, 0)
        self.assertEqual(json.loads(buf.getvalue())["fee_usd"], "0.05")

        # 3. Snapshot corruption persists across same (ts, seq); crossed book refuses taker walk; native empty works
        b2 = replay.L2Book()
        b2.apply(ts_recv_ns=50, side="yes", price="0.40", size="-1", is_snapshot=True, seq=5)
        b2.apply(ts_recv_ns=50, side="no", price="0.50", size="10", is_snapshot=True, seq=5)
        self.assertFalse(b2.valid)
        self.assertEqual(b2.walk_taker("yes", "1").filled_qty, Decimal("0"))
        # Crossed book (YES bid 0.55, NO bid 0.50 -> YES ask 0.50 <= YES bid 0.55) refuses taker walk
        b2.apply(ts_recv_ns=60, side="yes", price="0.55", size="10", is_snapshot=True, seq=6)
        b2.apply(ts_recv_ns=60, side="no", price="0.50", size="10", is_snapshot=True, seq=6)
        self.assertTrue(b2.is_crossed())
        self.assertEqual(b2.walk_taker("yes", "1").filled_qty, Decimal("0"))
        # Native kalshi_ws empty snapshot (side="", price=0, size=0) leaves book valid=True and accepts deltas
        b2.apply(ts_recv_ns=70, side="", price="0", size="0", is_snapshot=True, seq=7)
        self.assertTrue(b2.valid)
        b2.apply(ts_recv_ns=80, side="yes", price="0.48", size="5", is_snapshot=False, seq=8)
        b2.apply(ts_recv_ns=81, side="no", price="0.50", size="5", is_snapshot=False, seq=9)
        self.assertTrue(b2.is_two_sided_uncrossed())

        # 4. Cancel-on-move FifoMakerSimulator + causal markouts + required coverage check
        ord_m = replay.FifoMakerOrder(side="yes", price="0.48", qty="2", effective_entry_ns=100, queue_ahead="0")
        sim = replay.FifoMakerSimulator(ord_m, reference_yes_mid="0.49", adverse_move_threshold="0.02", cancel_delay_ns=50)
        b2.apply(ts_recv_ns=110, side="yes", price="0.45", size="5", is_snapshot=True, seq=10)
        b2.apply(ts_recv_ns=110, side="no", price="0.53", size="5", is_snapshot=True, seq=10)  # mid = 0.46 -> drop 0.03 >= 0.02
        self.assertTrue(sim.on_book_update(b2, ts_recv_ns=110))
        self.assertEqual(ord_m.effective_cancel_ns, 160)
        self.assertEqual(sim.on_trade(ts_recv_ns=150, trade_price="0.48", trade_qty="1", aggressor_hits_bid=True), Decimal("1"))
        self.assertEqual(sim.on_trade(ts_recv_ns=161, trade_price="0.48", trade_qty="1", aggressor_hits_bid=True), Decimal("0"))
        mo = replay.compute_maker_markouts(
            ord_m.fills,
            [(100, "0.49"), (100_000_000, "0.47"), (1_000_000_000, "0.46"), (5_000_000_000, "0.45"), (6_000_000_000, "0.45")],
            side="yes",
        )
        self.assertEqual(mo["observed_counts"], {"100ms": 1, "1s": 1, "5s": 1})
        self.assertEqual(mo["markout_100ms_cents"], Decimal("1"))
        # Missing coverage fails closed on check_markout_ceilings
        ok_nocov, br_nocov = venue_physics.check_markout_ceilings({"100ms": "0", "1s": "0", "5s": "0"})
        self.assertFalse(ok_nocov)
        self.assertTrue(any("coverage" in b.lower() for b in br_nocov))

        # 5. Romano-Wolf degenerate resample counterexample + collapsed constant null + constant arm + [0.11]*10 + finite + simplex
        p_deg = stats.romano_wolf_maxt_pvalues([[1.0] * 14 + [-1.0] * 3], block_len=5, replicates=1000, seed=0)
        self.assertGreaterEqual(p_deg[0], 0.14)
        with self.assertRaises(ValueError):
            stats.romano_wolf_maxt_pvalues([[0.0, 0.0, 0.0, 0.0, 1.25] * 4], block_len=5, replicates=200, seed=0)
        with self.assertRaises(ValueError):
            stats.romano_wolf_maxt_pvalues([[1.0] * 17], block_len=5, replicates=100, seed=0)
        ok_c, corrs_c = stats.check_per_book_independence([0.11] * 10, {"inc": [1.0, -1.0] * 5})
        self.assertFalse(ok_c)
        self.assertIsNone(corrs_c["inc"])
        with self.assertRaises(ValueError):
            stats.shrink_edge_empirical_bayes(0.19, 0.08, prior_mean=0.03, prior_sd=float("nan"))
        with self.assertRaises(ValueError):
            portfolio.incremental_log_growth([100.0, 100.0], [100.0, float("inf")])
        ok_s, tot_s = stats.validate_binary_simplex_allocation([0.2] * 6)
        self.assertFalse(ok_s)
        self.assertAlmostEqual(tot_s, 1.2)
        scaled_w = stats.allocate_quarter_kelly_simplex([{"true_prob": 0.90, "market_price": 0.50}] * 6)
        self.assertLessEqual(sum(scaled_w), 1.0 + 1e-12)

        # 6. Isolated per-position margin, partial exit residual notional, and cumulative event_id cap
        iso_breach = portfolio.replay_capital(
            [
                {"kind": "perp_entry", "ts_ns": 0, "position_id": "A", "collateral_usd": "100", "notional_usd": "400"},
                {"kind": "perp_entry", "ts_ns": 1, "position_id": "B", "collateral_usd": "100", "notional_usd": "400"},
                {"kind": "perp_mark", "ts_ns": 2, "position_id": "A", "unrealized_pnl_usd": "-30", "notional_usd": "430"},
            ],
            initial_cash_usd="500",
            maintenance_margin_ratio="0.20",
        )
        self.assertFalse(iso_breach.feasible)
        part_breach = portfolio.replay_capital(
            [
                {"kind": "perp_entry", "ts_ns": 0, "position_id": "A", "collateral_usd": "100", "notional_usd": "400"},
                {"kind": "perp_exit", "ts_ns": 1, "position_id": "A", "released_collateral_usd": "59.99", "closed_notional_usd": "200", "realized_pnl_usd": "0"},
                {"kind": "perp_funding", "ts_ns": 2, "position_id": "A", "cashflow_usd": "-0.02"},
            ],
            initial_cash_usd="500",
            maintenance_margin_ratio="0.20",
        )
        self.assertFalse(part_breach.feasible)
        # Partial exit scales remaining unrealized PnL by remaining notional (not collateral): $38.50/$195 = 19.74% < 20%
        notional_scale_breach = portfolio.replay_capital(
            [
                {"kind": "perp_entry", "ts_ns": 0, "position_id": "A", "collateral_usd": "100", "notional_usd": "400"},
                {"kind": "perp_mark", "ts_ns": 1, "position_id": "A", "unrealized_pnl_usd": "-10", "notional_usd": "390"},
                {"kind": "perp_exit", "ts_ns": 2, "position_id": "A", "released_collateral_usd": "56.50", "remaining_notional_usd": "195", "realized_pnl_usd": "-5"},
            ],
            initial_cash_usd="500",
            maintenance_margin_ratio="0.20",
        )
        self.assertFalse(notional_scale_breach.feasible)
        # Funding without position_id rejected when multiple isolated positions are open
        with self.assertRaises(ValueError):
            portfolio.replay_capital(
                [
                    {"kind": "perp_entry", "ts_ns": 0, "position_id": "A", "collateral_usd": "100", "notional_usd": "400"},
                    {"kind": "perp_entry", "ts_ns": 1, "position_id": "B", "collateral_usd": "100", "notional_usd": "400"},
                    {"kind": "perp_funding", "ts_ns": 2, "cashflow_usd": "-10"},
                ],
                initial_cash_usd="500",
            )
        split_ev = portfolio.replay_capital(
            [
                {"kind": "binary_entry", "ts_ns": 0, "event_id": "EV1", "debit_usd": "3.00", "fee_usd": "0.05"},
                {"kind": "binary_entry", "ts_ns": 1, "event_id": "EV1", "debit_usd": "3.00", "fee_usd": "0.05"},
            ],
            initial_cash_usd="100",
            max_event_debit_usd="5.00",
        )
        self.assertFalse(split_ev.feasible)
        self.assertTrue(split_ev.breached_event_cap)

        # 7. Telemetry tied-timestamp invariance, full duplicate check, verify-telemetry digest requirement,
        #    and kalshi_ws empty snapshot -> observation adapter -> build_execution_physics
        base_obs = [
            {
                "obs_id": f"obs-{i:04d}",
                "venue": "kalshi",
                "execution_mode": "tape_dev",
                "ts_event_ns": 100 + i * 10,
                "ts_recv_ns": 102 + i * 10,
                "ts_avail_ns": 103 + i * 10,
                "ts_horizon_end_ns": 105 + i * 10,
                "spread_ticks": 1,
                "entry_effective_ms": 20,
                "cancel_effective_ms": None,
            }
            for i in range(30)
        ]
        p30 = telemetry_physics.build_execution_physics(base_obs, venue="kalshi", execution_mode="tape_dev", cutoff_ns=10_000)
        tied = list(base_obs) + [{
            "obs_id": "0000-lex-earlier",
            "venue": "kalshi",
            "execution_mode": "tape_dev",
            "ts_event_ns": 100 + 29 * 10,
            "ts_recv_ns": 102 + 29 * 10,
            "ts_avail_ns": 103 + 29 * 10,
            "ts_horizon_end_ns": 105 + 29 * 10,
            "spread_ticks": 9,
            "entry_effective_ms": 99,
            "cancel_effective_ms": 38,
        }]
        p31_tied = telemetry_physics.build_execution_physics(tied, venue="kalshi", execution_mode="tape_dev", cutoff_ns=10_000)
        self.assertEqual(p30.artifact_sha256, p31_tied.artifact_sha256)
        # Conflicting ts_recv_ns with same obs_max rejected
        dup_bad = list(base_obs) + [{**base_obs[0], "ts_recv_ns": 101}]
        with self.assertRaises(ValueError):
            telemetry_physics.build_execution_physics(dup_bad, venue="kalshi", execution_mode="tape_dev", cutoff_ns=10_000)

        # Native empty snapshot + multi-row atomic snapshot (30 NO levels = 1 obs, NOT 30!) + venue cutoff check
        multi_snap = [
            {"ts_recv_ns": 1000, "ts_venue_ms": 0, "seq": 1, "ticker": "KXTEST", "is_snapshot": True, "side": "yes", "price_micros": 490000, "size_micros": 5000000},
        ] + [
            {"ts_recv_ns": 1000, "ts_venue_ms": 0, "seq": 1, "ticker": "KXTEST", "is_snapshot": True, "side": "no", "price_micros": (21 + k) * 10000, "size_micros": 5000000}
            for k in range(30)
        ]
        obs_atomic = telemetry_physics.kalshi_book_rows_to_observations(multi_snap, execution_mode="tape_dev", cutoff_ns=999999)
        self.assertEqual(len(obs_atomic), 1)
        self.assertEqual(obs_atomic[0]["spread_ticks"], 1)  # best_no_bid = 0.50 -> yes_ask = 0.50 -> spread = 1 tick!
        # Future ts_venue_ms beyond cutoff_ns excluded before mutating replay state
        future_frame = [
            {"ts_recv_ns": 1000, "ts_venue_ms": 500, "seq": 1, "ticker": "KXFUT", "is_snapshot": True, "side": "yes", "price_micros": 480000, "size_micros": 5000000},
            {"ts_recv_ns": 1000, "ts_venue_ms": 500, "seq": 1, "ticker": "KXFUT", "is_snapshot": True, "side": "no", "price_micros": 500000, "size_micros": 5000000},
        ]
        self.assertEqual(
            telemetry_physics.kalshi_book_rows_to_observations(future_frame, execution_mode="tape_dev", cutoff_ns=100_000_000),
            [],
        )

        # Native empty snapshot -> 30 distinct snapshots -> telemetry adapter -> build_execution_physics
        book_rows = [
            {"ts_recv_ns": 1000, "ts_venue_ms": 0, "seq": 1, "ticker": "KXTEST", "is_snapshot": True, "side": "", "price_micros": 0, "size_micros": 0},
        ]
        for k in range(30):
            ts = 2000 + k * 100
            book_rows.append({"ts_recv_ns": ts, "ts_venue_ms": 0, "seq": 2 + k * 2, "ticker": "KXTEST", "is_snapshot": True, "side": "yes", "price_micros": 480000, "size_micros": 5000000})
            book_rows.append({"ts_recv_ns": ts, "ts_venue_ms": 0, "seq": 2 + k * 2, "ticker": "KXTEST", "is_snapshot": True, "side": "no", "price_micros": 500000, "size_micros": 5000000})
        obs_from_ws = telemetry_physics.kalshi_book_rows_to_observations(book_rows, execution_mode="tape_dev", cutoff_ns=999999)
        self.assertEqual(len(obs_from_ws), 30)
        pub_ws = telemetry_physics.build_execution_physics(obs_from_ws, venue="kalshi", execution_mode="tape_dev", cutoff_ns=999999)
        self.assertEqual(pub_ws.profile["spread_ticks_p95"], 2)

        # 8. Golden trace strict typing (False != 0, Decimal precision, non-empty) + verify-telemetry CLI + UCB1 active-tier + BLOCKED_DATA retry
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            out_p = root / "kalshi.json"
            telemetry_physics.publish_execution_physics(p30, public_out=out_p)
            import hashlib
            self.assertEqual(hashlib.sha256(out_p.read_bytes()).hexdigest(), p30.artifact_sha256)
            with redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main(["verify-telemetry", str(out_p)]), 2)
                self.assertEqual(cli.main(["verify-telemetry", str(out_p), "--schema-only", "--expected-sha256", p30.artifact_sha256]), 2)
                self.assertEqual(cli.main(["verify-telemetry", str(out_p), "--expected-sha256", p30.artifact_sha256]), 0)

            e_empty, a_empty = root / "e0.jsonl", root / "a0.jsonl"
            e_empty.write_text("", encoding="utf-8")
            a_empty.write_text("", encoding="utf-8")
            self.assertFalse(registration.compare_golden_traces(e_empty, a_empty)[0])
            e_bool, a_bool = root / "eb.jsonl", root / "ab.jsonl"
            e_bool.write_text('{"filled":false}\n', encoding="utf-8")
            a_bool.write_text('{"filled":0}\n', encoding="utf-8")
            self.assertFalse(registration.compare_golden_traces(e_bool, a_bool)[0])
            e_dec, a_dec = root / "ed.jsonl", root / "ad.jsonl"
            e_dec.write_text('{"price":0.50000000000000001}\n', encoding="utf-8")
            a_dec.write_text('{"price":0.5}\n', encoding="utf-8")
            self.assertFalse(registration.compare_golden_traces(e_dec, a_dec)[0])

            # Ledger: BLOCKED_DATA retry allowed + Tier-0 fully explored keeps exploration inside Tier-0!
            cl = ledger.CampaignLedger(root / "dev_trials.jsonl")
            hyp_txt = (
                "# Hypothesis\n\n## Explain the Mechanism First\n\n"
                "### 1. Interaction with Live Alpha\n" + "Valid detailed explanation of alpha interaction. " * 2 + "\n\n"
                "### 2. Economic Mechanism and Counterparty\n" + "Valid detailed explanation of counterparty flow. " * 2 + "\n\n"
                "### 3. Regime-Shift Survival\n" + "Valid detailed explanation of regime shift survival. " * 2 + "\n\n"
                "### 4. Non-Overlap with Closed Dead Ends\n" + "Valid detailed explanation of non-overlap dead ends. " * 2 + "\n"
            )
            for fam_idx, fam in enumerate(("weather_emos", "crypto_15m_maker", "metals_fix_15m", "intra_venue_structural_arb")):
                pd_i = root / f"p_{fam}"
                pd_i.mkdir()
                (pd_i / "HYPOTHESIS.md").write_text(hyp_txt, encoding="utf-8")
                (pd_i / "strategy.py").write_text("PARAM_GRID = [{'x': 1}]\n", encoding="utf-8")
                cl.reserve(
                    trial_id=f"t_{fam_idx}", pack_id=f"p_{fam}", mechanism_key=f"m_{fam}",
                    family=fam, venue="kalshi", asset_class="test", aum_tier="tier0",
                    params={"x": 1}, hypothesis_summary="Tier0 test", literature_refs=[], pack_dir=pd_i,
                    execution_profile_sha256=p30.artifact_sha256,
                )
                cl.complete(trial_id=f"t_{fam_idx}", verdict="NULL", dev_metrics={}, kill_reason="null")
            summ = cl.summarize(worker_count=10)
            protected = [f for f in summ["frontier"] if f["allocation_bucket"] == "PROTECTED_20_EXPLORATION"]
            self.assertTrue(len(protected) >= 1)
            self.assertTrue(all(f["authorized_in_active_tier"] for f in protected))

            # Blocked trial can be retried with identical fingerprint once data is restored
            pd_blk = root / "p_retry"
            pd_blk.mkdir()
            (pd_blk / "HYPOTHESIS.md").write_text(hyp_txt, encoding="utf-8")
            (pd_blk / "strategy.py").write_text("PARAM_GRID = [{'x': 9}]\n", encoding="utf-8")
            cl.reserve(
                trial_id="t_blk1", pack_id="p_retry", mechanism_key="m_retry",
                family="weather_emos", venue="kalshi", asset_class="weather", aum_tier="tier0",
                params={"x": 9}, hypothesis_summary="Initial blocked try", literature_refs=[], pack_dir=pd_blk,
            )
            cl.complete(trial_id="t_blk1", verdict="BLOCKED_DATA", dev_metrics={}, kill_reason="missing trades")
            # Retry with identical fingerprint succeeds!
            cl.reserve(
                trial_id="t_blk2", pack_id="p_retry", mechanism_key="m_retry",
                family="weather_emos", venue="kalshi", asset_class="weather", aum_tier="tier0",
                params={"x": 9}, hypothesis_summary="Retried after data restored", literature_refs=[], pack_dir=pd_blk,
            )
            cl.complete(trial_id="t_blk2", verdict="SURVIVED_DEV", dev_metrics={"sharpe_ann": 2.0})
            self.assertTrue(cl.ledger.verify_chain()[0])

    def test_live_hub_stage_producer_to_preflight_and_sandbox_rag(self) -> None:
        hub_stage_py = Path("/mnt/data/market-data/scripts/hub_stage.py")
        hub_py = Path("/mnt/data/market-data/.venv/bin/python")
        py_bin = str(hub_py) if hub_py.is_file() else sys.executable
        if hub_stage_py.is_file():
            try:
                import duckdb
            except ImportError:
                duckdb = None  # type: ignore[assignment]
            import subprocess

            if duckdb is not None and (hub_py.is_file() or __import__("importlib").util.find_spec("pyarrow")):
                with tempfile.TemporaryDirectory() as td:
                    root = Path(td)
                    src = root / "kalshi_src"
                    (src / "book_l2" / "series=KXTEST" / "date=2026-11-18").mkdir(parents=True)
                    (src / "trades" / "series=KXTEST" / "date=2026-11-18").mkdir(parents=True)
                    (src / "book_l2" / "series=KXBOOKONLY" / "date=2026-11-19").mkdir(parents=True)
                    (src / "trades" / "series=KXTRADEONLY" / "date=2026-11-19").mkdir(parents=True)
                    (src / "markets").mkdir(parents=True)
                    (src / "settlements").mkdir(parents=True)
                    con = duckdb.connect(":memory:")
                    con.execute(
                        f"COPY (SELECT 50 AS px) TO '{src}/book_l2/series=KXTEST/date=2026-11-18/KXTEST-26NOV18.parquet' (FORMAT PARQUET)"
                    )
                    con.execute(
                        f"COPY (SELECT 50 AS px) TO '{src}/trades/series=KXTEST/date=2026-11-18/KXTEST-26NOV18.parquet' (FORMAT PARQUET)"
                    )
                    con.execute(
                        f"COPY (SELECT 50 AS px) TO '{src}/book_l2/series=KXBOOKONLY/date=2026-11-19/KXBOOKONLY-26NOV19.parquet' (FORMAT PARQUET)"
                    )
                    con.execute(
                        f"COPY (SELECT 50 AS px) TO '{src}/trades/series=KXTRADEONLY/date=2026-11-19/KXTRADEONLY-26NOV19.parquet' (FORMAT PARQUET)"
                    )
                    con.execute(
                        f"COPY (SELECT 'KXTEST-26NOV18' AS ticker, 'quadratic' AS fee_type, 1.0 AS fee_multiplier, '2026-11-18T12:00:00Z' AS close_time) "
                        f"TO '{src}/markets/markets.parquet' (FORMAT PARQUET)"
                    )
                    con.execute(
                        f"COPY (SELECT 'KXTEST-26NOV18' AS ticker, 'yes' AS result, '2026-11-18T12:05:00Z' AS settlement_ts) "
                        f"TO '{src}/settlements/settlements.parquet' (FORMAT PARQUET)"
                    )
                    con.close()
                    mf = root / "manifest.json"
                    mf.write_text(
                        json.dumps({"datasets": {"kalshi_eye": {"path": str(src), "dev_train": ["2026-10-12", "2026-11-30"]}}}),
                        encoding="utf-8",
                    )
                    br = root / "batches"
                    disk_guard_target = "/mnt/data" if Path("/mnt/data").is_dir() else str(root)
                    proc = subprocess.run(
                        [
                            py_bin,
                            "-B",
                            str(hub_stage_py),
                            "build",
                            "--batch",
                            "pm-2026-12-25",
                            "--manifest",
                            str(mf),
                            "--batches-root",
                            str(br),
                            "--stage",
                            "dev_train",
                            "--disk-guard-path",
                            disk_guard_target,
                            "--min-free-gib",
                            "0",
                        ],
                        capture_output=True,
                        text=True,
                        check=True,
                    )
                    self.assertIn("pm-2026-12-25", proc.stdout)
                    bdir = br / "pm-2026-12-25"
                    # 1. Valid maker preflight on KXTEST passes
                    res = preflight.check_preflight(
                        bdir,
                        stage="dev_train",
                        dataset="kalshi_eye",
                        tables=["book_l2", "trades"],
                        series=["KXTEST"],
                        min_days=1,
                        require_maker_replay=True,
                        require_markets=True,
                        require_official_settlement=True,
                    )
                    self.assertTrue(res.passed, res.reasons)
                    # 2. Non-maker preflight including global metadata tables (`markets,settlements`) with --series passes!
                    res_nonmaker = preflight.check_preflight(
                        bdir,
                        stage="dev_train",
                        dataset="kalshi_eye",
                        tables=["book_l2", "markets", "settlements"],
                        series=["KXTEST"],
                        min_days=1,
                    )
                    self.assertTrue(res_nonmaker.passed, res_nonmaker.reasons)
                    # 3. Maker preflight without --series requiring 2 days rejects (only 1 matched series-day, even though
                    #    mismatched KXBOOKONLY + KXTRADEONLY add a 2nd unrelated date in book_trade_overlap_days_total!)
                    res_mismatch = preflight.check_preflight(
                        bdir,
                        stage="dev_train",
                        dataset="kalshi_eye",
                        min_days=2,
                        require_maker_replay=True,
                    )
                    self.assertFalse(res_mismatch.passed)
                    ctx = preflight.BatchContext(bdir, stage="dev_train")
                    self.assertIn("kalshi_eye__book_l2", ctx.manifest["views"])
                    con2 = ctx.connect_duckdb(temp_dir=str(root / "duckdb_tmp"))
                    try:
                        cnt = con2.execute("SELECT COUNT(*) FROM kalshi_eye__book_l2").fetchone()[0]
                        self.assertEqual(cnt, 2)
                    finally:
                        con2.close()

        # Verify sandbox.sh exports ACADEMIC_PAPERS_DB whenever papers RAG exists
        sandbox_sh = Path(__file__).resolve().parents[1] / "scripts" / "sandbox.sh"
        self.assertIn("ACADEMIC_PAPERS_DB", sandbox_sh.read_text(encoding="utf-8"))


class TelemetryPhysicsTests(unittest.TestCase):
    def _make_obs(self, n: int, *, mode: str = "tape_dev", cutoff: int = 10_000, extra_private: dict | None = None) -> list[dict]:
        rows = []
        for i in range(n):
            row = {
                "obs_id": f"obs-{i:04d}",
                "venue": "kalshi",
                "execution_mode": mode,
                "ts_event_ns": 100 + i * 10,
                "ts_recv_ns": 102 + i * 10,
                "ts_avail_ns": 103 + i * 10,
                "ts_horizon_end_ns": 105 + i * 10,
                "spread_ticks": 1 + (i % 4),
                "entry_effective_ms": 20 + (i % 15),
                "cancel_effective_ms": 40 + (i % 30),
            }
            if extra_private:
                row.update(extra_private)
            rows.append(row)
        return rows

    def test_cadence_invariance_outcome_invariance_and_temporal_firewall(self) -> None:
        # 29 obs -> UNCALIBRATED
        with self.assertRaises(ValueError):
            telemetry_physics.build_execution_physics(self._make_obs(29), venue="kalshi", execution_mode="tape_dev", cutoff_ns=10_000)

        # 30 vs 59 obs produce byte-identical profile (partial batch never leaks activity!)
        pub30 = telemetry_physics.build_execution_physics(self._make_obs(30), venue="kalshi", execution_mode="tape_dev", cutoff_ns=10_000)
        pub59 = telemetry_physics.build_execution_physics(self._make_obs(59), venue="kalshi", execution_mode="tape_dev", cutoff_ns=10_000)
        self.assertEqual(pub30.artifact_sha256, pub59.artifact_sha256)
        self.assertEqual(pub30.profile, pub59.profile)

        # Outcome invariance: altering private PnL/direction/shelving fields produces identical bytes!
        pub30_priv = telemetry_physics.build_execution_physics(
            self._make_obs(30, extra_private={"private_pnl": -999.0, "shelved": True, "signed_markout": 0.42}),
            venue="kalshi",
            execution_mode="tape_dev",
            cutoff_ns=10_000,
        )
        self.assertEqual(pub30.artifact_sha256, pub30_priv.artifact_sha256)

        # Lookahead horizon crossing cutoff_ns rejected!
        bad_future = self._make_obs(30)
        bad_future[0]["ts_horizon_end_ns"] = 10_001
        with self.assertRaises(PermissionError):
            telemetry_physics.build_execution_physics(bad_future, venue="kalshi", execution_mode="tape_dev", cutoff_ns=10_000)

        # Mixed modes rejected!
        mixed = self._make_obs(30)
        mixed[5]["execution_mode"] = "live"
        with self.assertRaises(ValueError):
            telemetry_physics.build_execution_physics(mixed, venue="kalshi", execution_mode="tape_dev", cutoff_ns=10_000)

        # Insufficient per-metric latency support (only 1 entry latency among 30 obs) -> null pair!
        sparse = self._make_obs(30)
        for r in sparse[1:]:
            r["entry_effective_ms"] = None
        pub_sparse = telemetry_physics.build_execution_physics(sparse, venue="kalshi", execution_mode="tape_dev", cutoff_ns=10_000)
        self.assertIsNone(pub_sparse.profile["entry_effective_ms_p50"])
        self.assertIsNone(pub_sparse.profile["entry_effective_ms_p95"])

        # Publish + verify CLI roundtrip and digest tamper rejection
        with tempfile.TemporaryDirectory() as td:
            out_p = Path(td) / "kalshi.json"
            rec_p = Path(td) / "receipt.json"
            telemetry_physics.publish_execution_physics(pub30, public_out=out_p, private_receipt_out=rec_p)
            doc, sha = telemetry_physics.verify_execution_physics(out_p, expected_sha256=pub30.artifact_sha256)
            self.assertEqual(sha, pub30.artifact_sha256)
            self.assertEqual(doc["venue"], "kalshi")
            with self.assertRaises(ValueError):
                telemetry_physics.verify_execution_physics(out_p, expected_sha256="0" * 64)


class StatsReplayPortfolioAndLedgerV2Tests(unittest.TestCase):
    def test_bootstrap_rejects_22_day_21_block_counterexample_and_shrinkage_works(self) -> None:
        fair_22 = [1.0] * 13 + [-1.0] * 9
        with self.assertRaises(ValueError):
            stats.romano_wolf_maxt_pvalues([fair_22], block_len=21, replicates=200, seed=1)
        self.assertEqual(stats.adaptive_block_lengths(17), [5])
        self.assertEqual(stats.adaptive_block_lengths(50), [5, 21])

        # Concentration-adjusted N_cluster matches r10 calculation: 24 paired + 3 single = 26.27
        exposures = [2.0] * 24 + [1.0] * 3
        self.assertAlmostEqual(stats.event_effective_sample_size(exposures), 26.272727, places=4)
        self.assertGreater(stats.required_effective_sample_size(0.10, 0.49), 140.0)

        eb = stats.shrink_edge_empirical_bayes(0.19, 0.08, prior_mean=0.0, prior_sd=0.05)
        self.assertLess(eb["posterior_mean"], 0.19)
        self.assertLess(eb["conservative_lower_bound"], eb["posterior_mean"])

        # Zero-variance series fails closed in check_per_book_independence
        ok, corrs = stats.check_per_book_independence([0.0, 0.0, 0.0, 0.0], {"inc": [1.0, -1.0, 1.0, -1.0]})
        self.assertFalse(ok)
        self.assertIsNone(corrs["inc"])

    def test_kalshi_two_type_empty_snapshot_walk_and_fifo_maker(self) -> None:
        book = replay.L2Book()
        book.apply(ts_recv_ns=100, side="yes", price="0.45", size="10.5", is_snapshot=True, seq=1)
        book.apply(ts_recv_ns=100, side="no", price="0.50", size="5.0", is_snapshot=True, seq=1)
        self.assertTrue(book.is_two_sided_uncrossed())

        # Walk BUY_NO against YES bids (1 - 0.45 = 0.55)
        w = book.walk_taker("no", "4.5", fee_fn=lambda q, p: venue_physics.kalshi_event_fee(q, p, role="taker"))
        self.assertTrue(w.complete)
        self.assertEqual(w.gross_cost_usd, Decimal("2.475"))

        # Known-empty snapshot (side=None, seq present, ts_venue_ns=None) clears ladders cleanly (valid=True)
        book.apply(ts_recv_ns=200, side=None, price=None, size=None, is_snapshot=True, seq=2, ts_venue_ns=None)
        self.assertTrue(book.valid)
        self.assertIsNone(book.best_yes_bid())

        # Unknown reset (side=None, seq=None) invalidates book (valid=False)
        book.apply(ts_recv_ns=300, side=None, price=None, size=None, is_snapshot=True, seq=None, ts_venue_ns=300)
        self.assertFalse(book.valid)

        # FIFO maker order tags cancel-race fills cleanly
        order = replay.FifoMakerOrder(side="yes", price="0.45", qty="2", effective_entry_ns=1000, queue_ahead="3")
        self.assertEqual(order.on_trade(ts_recv_ns=1100, trade_price="0.45", trade_qty="2", aggressor_hits_bid=True), Decimal("0"))
        order.request_cancel(request_ns=1200, cancel_delay_ns=500)
        filled = order.on_trade(ts_recv_ns=1500, trade_price="0.45", trade_qty="3", aggressor_hits_bid=True)
        self.assertEqual(filled, Decimal("2"))
        self.assertTrue(order.fills[0].in_cancel_race)

    def test_portfolio_catches_r30_margin_breach_r10_event_cap_and_displacement(self) -> None:
        # r10-style $5.70 order exceeds Tier 0 $5.00 max_event_debit
        r10 = portfolio.replay_capital(
            [{"kind": "binary_entry", "ts_ns": 0, "debit_usd": "5.55", "fee_usd": "0.15"}],
            initial_cash_usd="1000",
            max_event_debit_usd="5.00",
        )
        self.assertFalse(r10.feasible)
        self.assertTrue(r10.breached_event_cap)

        # r30-style isolated perp short margin breach halts immediately
        r30 = portfolio.replay_capital(
            [
                {"kind": "perp_entry", "ts_ns": 0, "collateral_usd": "500", "notional_usd": "500", "fee_usd": "0.50"},
                {"kind": "perp_mark", "ts_ns": 3_600_000_000_000, "unrealized_pnl_usd": "-420", "notional_usd": "920"},
            ],
            initial_cash_usd="1000",
            maintenance_margin_ratio="0.20",
        )
        self.assertFalse(r30.feasible)
        self.assertIn("margin breach", r30.failure_reason or "")

        # Matched-day incremental log growth negative when candidate displaces stronger baseline
        dg = portfolio.incremental_log_growth([100.0, 105.0, 110.25], [100.0, 101.0, 102.01])
        self.assertLess(dg, 0.0)

    def test_ledger_blocked_data_never_poisons_stagnation_and_golden_traces_compare(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            lp = root / "dev_trials.jsonl"
            cl = ledger.CampaignLedger(lp)
            hyp_txt = (
                "# Hypothesis\n\n## Explain the Mechanism First\n\n"
                "### 1. Interaction with Live Alpha\n" + "Valid detailed explanation of alpha interaction. " * 2 + "\n\n"
                "### 2. Economic Mechanism and Counterparty\n" + "Valid detailed explanation of counterparty flow. " * 2 + "\n\n"
                "### 3. Regime-Shift Survival\n" + "Valid detailed explanation of regime shift survival. " * 2 + "\n\n"
                "### 4. Non-Overlap with Closed Dead Ends\n" + "Valid detailed explanation of non-overlap dead ends. " * 2 + "\n"
            )
            for i in range(12):
                pdir = root / f"p_blk_{i}"
                pdir.mkdir()
                (pdir / "HYPOTHESIS.md").write_text(hyp_txt, encoding="utf-8")
                (pdir / "strategy.py").write_text("PARAM_GRID = [{'a': 1}]\n", encoding="utf-8")
                cl.reserve(
                    trial_id=f"blk_{i}",
                    pack_id=f"p_blk_{i}",
                    mechanism_key=f"m_blk_{i}",
                    family="weather_emos",
                    venue="kalshi",
                    asset_class="weather",
                    aum_tier="tier0",
                    params={"a": i},
                    hypothesis_summary="Blocked missing data test",
                    literature_refs=[],
                    pack_dir=pdir,
                )
                cl.complete(trial_id=f"blk_{i}", verdict="BLOCKED_DATA", dev_metrics={}, kill_reason="missing trades")

            summ = cl.summarize()
            we = next(f for f in summ["frontier"] if f["family"] == "weather_emos")
            self.assertEqual(we["blocked_trials"], 12)
            self.assertEqual(we["scientific_trials"], 0)
            self.assertEqual(we["consecutive_nulls"], 0)
            self.assertFalse(we["stagnation_breaker_due"])

            # Golden trace comparison catches refusal mismatches
            exp = root / "expected.jsonl"
            act = root / "actual.jsonl"
            exp.write_text('{"id":1,"action":"SKIP","reason":"wide"}\n{"id":2,"action":"BUY_NO","fee":"0.02"}\n', encoding="utf-8")
            act.write_text('{"id":1,"action":"SKIP","reason":"wide"}\n{"id":2,"action":"BUY_NO","fee":"0.02"}\n', encoding="utf-8")
            with redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main(["compare-traces", str(exp), str(act)]), 0)
            act.write_text('{"id":1,"action":"BUY_NO","reason":"wide"}\n{"id":2,"action":"BUY_NO","fee":"0.02"}\n', encoding="utf-8")
            ok, diffs = registration.compare_golden_traces(exp, act)
            self.assertFalse(ok)
            self.assertTrue(any("action" in d for d in diffs))

    def test_kalshi_fee_resolver_and_60s_complete_settlement(self) -> None:
        self.assertEqual(
            venue_physics.resolve_kalshi_event_fee(100, "0.50", role="maker", fee_type="quadratic_with_maker_fees", fee_multiplier="1.0"),
            Decimal("0.44"),
        )
        with self.assertRaises(ValueError):
            venue_physics.resolve_kalshi_event_fee(10, "0.50", role="maker", fee_type=None, fee_multiplier="1.0")
        ticks = [(1000 - 60 + i, Decimal("100")) for i in range(60)] + [(1000, Decimal("200"))]
        self.assertEqual(
            venue_physics.settlement_averaging_mean(ticks, 1000, venue="kalshi", require_complete=True),
            Decimal("100"),
        )
        with self.assertRaises(ValueError):
            venue_physics.settlement_averaging_mean(ticks[:59], 1000, venue="kalshi", require_complete=True)
        status, _ = venue_physics.evaluate_equivalence_certificate(
            {
                "certificate_id": "c1",
                "venue_a": "kalshi",
                "venue_b": "polymarket_us",
                "market_a": "A",
                "market_b": "B",
                "underlying_oracle": "BRTI",
                "averaging_window_match": True,
                "tie_void_forfeit_match": True,
                "verified_by": "lead",
                "expires_utc": "2026-01-01T00:00:00Z",
            },
            now_utc=datetime(2026, 12, 25, tzinfo=timezone.utc),
        )
        self.assertEqual(status, "MISMATCH")


if __name__ == "__main__":
    unittest.main()
