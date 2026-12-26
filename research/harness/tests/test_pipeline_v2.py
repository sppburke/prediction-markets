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
                            "has_settlements": False,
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
                        "capabilities": {"has_markets": False, "has_settlements": False, "book_trade_series": [], "book_without_trade_series": []},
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
