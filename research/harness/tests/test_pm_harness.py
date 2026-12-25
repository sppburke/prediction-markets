#!/usr/bin/env python3
"""Deterministic pure-Python unit tests for pm_harness (zero network, zero external data)."""
from __future__ import annotations

from contextlib import redirect_stdout
from decimal import Decimal
import io
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from pm_harness import cli, evidence, firewall, ledger, registration, stats, venue_physics


class EvidenceAndLedgerTests(unittest.TestCase):
    def test_envelope_publish_verify_and_tamper_detection(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            art_file = root / "artifact.txt"
            art_file.write_text("deterministic-payload\n", encoding="utf-8")
            store = root / "store"
            store.mkdir()

            ref = evidence.ArtifactRef.from_file(root, "artifact.txt")
            env1 = evidence.EvidenceEnvelope(kind="pm.test/v1", payload={"x": 1}, artifacts=(ref,))
            p1 = evidence.publish_envelope(store, env1, require_new=True)
            self.assertEqual(p1.stat().st_mode & 0o777, 0o444)
            # Idempotent retry allowed when require_new=False; rejected when require_new=True.
            evidence.publish_envelope(store, env1, require_new=False)
            with self.assertRaises(FileExistsError):
                evidence.publish_envelope(store, env1, require_new=True)

            env2 = evidence.EvidenceEnvelope(
                kind="pm.child/v1",
                payload={"y": 2},
                dependencies=(env1.object_id,),
            )
            evidence.publish_envelope(store, env2, require_new=True)
            self.assertEqual(evidence.verify_store(store, root), 2)

            # Mutating bound artifact fails verification.
            art_file.write_text("tampered\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                evidence.verify_store(store, root)

    def test_artifact_rejects_symlink_and_escape(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            real = root / "real.txt"
            real.write_text("ok", encoding="utf-8")
            link = root / "link.txt"
            link.symlink_to(real)
            with self.assertRaises(ValueError):
                evidence.ArtifactRef.from_file(root, "link.txt")
            with self.assertRaises(ValueError):
                evidence.ArtifactRef.from_file(root, "../escape.txt")

    def test_trial_ledger_hash_chain_and_tamper(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            lp = Path(td) / "trials.jsonl"
            tl = evidence.TrialLedger(lp)
            tl.append("PRE_REGISTERED", {"trial_id": "t1"})
            self.assertEqual(tl.open_trial_ids(), ["t1"])
            tl.append("COMPLETED", {"trial_id": "t1", "ev": 0.02})
            self.assertEqual(tl.open_trial_ids(), [])
            ok, _ = tl.verify_chain()
            self.assertTrue(ok)

            # Tamper with record payload -> chain fails.
            raw = lp.read_text(encoding="utf-8").replace("0.02", "0.99")
            lp.write_text(raw, encoding="utf-8")
            ok2, msg = tl.verify_chain()
            self.assertFalse(ok2)
            self.assertIn("tamper", msg)


class FirewallTests(unittest.TestCase):
    def test_three_way_dataset_date_firewall(self) -> None:
        base = "/mnt/data/market-data/local/prediction-markets/kalshi-eye/data/book_l2"
        # Dev train allows <= 2026-11-30, blocks private_exam and sealed_holdout.
        firewall.validate_path_for_stage(f"{base}/date=2026-11-20/book.parquet", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{base}/date=2026-12-05/book.parquet", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{base}/date=2026-12-20/book.parquet", "dev_train")

        # Private exam allows 2026-12-05, still blocks sealed_holdout >= 2026-12-18.
        firewall.validate_path_for_stage(f"{base}/date=2026-12-05/book.parquet", "private_exam")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{base}/date=2026-12-18/book.parquet", "private_exam")

        # TickFoundry and Day-0 native_live are strictly sealed from dev_train and private_exam.
        tf = "/mnt/data/market-data/local/prediction-markets/tickfoundry-kalshi/data/2026-12-20.parquet"
        nl = "/mnt/data/market-data/local/prediction-markets/native-live/kalshi/book_l2/2026-12-25/f.parquet"
        for sealed_p in (tf, nl):
            with self.assertRaises(PermissionError):
                firewall.validate_path_for_stage(sealed_p, "dev_train")
            with self.assertRaises(PermissionError):
                firewall.validate_path_for_stage(sealed_p, "private_exam")
            firewall.validate_path_for_stage(sealed_p, "holdout")

        # Free weather archive enforces 3-way split cutoffs.
        wf = "/mnt/data/market-data/local/weather/nbm_station"
        firewall.validate_path_for_stage(f"{wf}/2026-11-30/nbm.parquet", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{wf}/2026-12-05/nbm.parquet", "dev_train")
        firewall.validate_path_for_stage(f"{wf}/2026-12-05/nbm.parquet", "private_exam")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{wf}/2026-12-18/nbm.parquet", "private_exam")

        # Secrets blocked in all stages.
        for st in ("dev_train", "private_exam", "holdout"):
            with self.assertRaises(PermissionError):
                firewall.validate_path_for_stage("/mnt/data/market-data/.env.vendors", st)

    def test_execution_physics_outcome_blind_contract(self) -> None:
        valid = {
            "schema": "execution_physics.v1",
            "generated_utc": "2027-01-10T00:00:00Z",
            "venue": "kalshi",
            "sample_signals": 30,
            "pooled_entry_slippage_cents": "0.15",
        }
        firewall.validate_execution_physics(valid)
        # Non-multiple of 30 rejected.
        with self.assertRaises(ValueError):
            firewall.validate_execution_physics({**valid, "sample_signals": 29})
        # Unknown key rejected.
        with self.assertRaises(ValueError):
            firewall.validate_execution_physics({**valid, "extra": 1})
        # Outcome leak inside value rejected.
        with self.assertRaises(ValueError):
            firewall.validate_execution_physics({**valid, "venue_rule_notes": "win_rate improved"})


class VenuePhysicsTests(unittest.TestCase):
    def test_exact_decimal_fees_reject_float_and_match_schedule(self) -> None:
        with self.assertRaises(TypeError):
            venue_physics.kalshi_event_fee(10, 0.50)  # type: ignore[arg-type]
        self.assertEqual(venue_physics.kalshi_event_fee(1, "0.50", role="taker"), Decimal("0.02"))
        self.assertEqual(venue_physics.kalshi_event_fee(100, "0.50", role="taker"), Decimal("1.75"))
        self.assertEqual(venue_physics.kalshi_event_fee(100, "0.50", role="maker"), Decimal("0"))
        self.assertEqual(
            venue_physics.kalshi_event_fee(100, "0.50", role="maker", series_type="maker_fee"),
            Decimal("0.44"),
        )
        self.assertEqual(venue_physics.polymarket_us_fee(1, "0.50", role="taker"), Decimal("0.0175"))
        self.assertEqual(venue_physics.polymarket_us_fee(100, "0.50", role="maker"), Decimal("0"))
        self.assertEqual(
            venue_physics.polymarket_us_fee(10, "0.50", role="maker", is_combo=True),
            Decimal("0.0750"),
        )
        self.assertEqual(venue_physics.kalshi_perp_fee("10000", role="maker"), Decimal("0.1200"))
        self.assertEqual(
            venue_physics.kalshi_perp_fee("10000", role="maker", unlocked_zero_maker=True),
            Decimal("0"),
        )
        self.assertEqual(venue_physics.cryptocom_spot_fee("1000", vip_tier=0, role="taker"), Decimal("5.0000"))
        self.assertEqual(venue_physics.cryptocom_spot_fee("1000", vip_tier=2, role="maker"), Decimal("0.0000"))

    def test_settlement_averaging_boundaries(self) -> None:
        ticks = [(1000 - 60, Decimal("100")), (1000 - 1, Decimal("102")), (1000, Decimal("110"))]
        # Kalshi includes T: (100 + 102 + 110) / 3 = 104
        self.assertEqual(venue_physics.settlement_averaging_mean(ticks, 1000, venue="kalshi"), Decimal("104"))
        # Polymarket US excludes T (half-open [T-60, T-1]): (100 + 102) / 2 = 101
        self.assertEqual(venue_physics.settlement_averaging_mean(ticks, 1000, venue="polymarket_us"), Decimal("101"))

    def test_dutch_book_equivalence_capacity_markout_and_cusum(self) -> None:
        # 46c + 46c = 92c; taker fees 2c + 2c = 4c -> net +4c
        self.assertEqual(venue_physics.dutch_book_net_edge(["0.46", "0.46"], venue="kalshi", role="taker"), Decimal("0.04"))
        # Equivalence cert rejects mismatched averaging window.
        cert = {
            "certificate_id": "eq-1",
            "venue_a": "kalshi",
            "venue_b": "polymarket_us",
            "market_a": "KXBTC15M",
            "market_b": "cpc-btc-15m",
            "underlying_oracle": "CF_BRTI",
            "averaging_window_match": False,
            "tie_void_forfeit_match": True,
            "verified_by": "lead",
            "expires_utc": "2027-06-01T00:00:00Z",
        }
        with self.assertRaises(ValueError):
            venue_physics.validate_equivalence_certificate(cert)
        venue_physics.validate_equivalence_certificate({**cert, "averaging_window_match": True})

        cap = venue_physics.sqrt_impact_capacity(0.01, 0.50, 1_000_000.0, y_const=0.5)
        self.assertAlmostEqual(cap.breakeven_q_usd, 1600.0, places=6)
        self.assertAlmostEqual(cap.marginal_sharpe_cliff_usd, 1600.0 / 9.0, places=6)
        self.assertAlmostEqual(cap.peak_profit_q_usd, 1600.0 * 4.0 / 9.0, places=6)

        ok, breaches = venue_physics.check_markout_ceilings({"100ms": "0.0020", "1s": "0.0030", "5s": "0.0040"})
        self.assertTrue(ok)
        self.assertEqual(breaches, [])
        ok_bad, breaches_bad = venue_physics.check_markout_ceilings({"100ms": "0.0030", "1s": "0.0030", "5s": "0.0040"})
        self.assertFalse(ok_bad)
        self.assertEqual(len(breaches_bad), 1)

        trig, idx, _ = venue_physics.page_cusum_shelve([0.02, -0.05, -0.05, -0.05], 0.02, slack=0.01, threshold=0.15)
        self.assertTrue(trig)
        self.assertEqual(idx, 3)


class StatsTests(unittest.TestCase):
    def test_calibration_bh_maxt_independence_and_kelly(self) -> None:
        self.assertAlmostEqual(stats.brier_score([0.8, 0.2], [1, 0]), 0.04, places=9)
        self.assertLess(stats.log_loss([0.9, 0.1], [1, 0]), stats.log_loss([0.5, 0.5], [1, 0]))
        self.assertAlmostEqual(stats.expected_calibration_error([0.8, 0.8], [1, 1]), 0.2, places=9)
        self.assertEqual(stats.required_bootstrap_replicates(10), 1100)

        bh = stats.benjamini_hochberg([0.001, 0.02, 0.40, 0.80], q=0.05)
        self.assertTrue(bh[0]["passed"])
        self.assertTrue(bh[1]["passed"])
        self.assertFalse(bh[2]["passed"])

        # Deterministic maxT: strong positive arm beats pure zero/noise arm.
        pvals = stats.romano_wolf_maxt_pvalues(
            [[1.0, 1.2, 0.9, 1.1, 1.0, 1.3, 0.8, 1.1, 1.0, 1.2], [-0.1, 0.1, -0.1, 0.1, -0.1, 0.1, -0.1, 0.1, -0.1, 0.1]],
            block_len=2,
            replicates=200,
            seed=42,
        )
        self.assertLess(pvals[0], 0.05)
        self.assertGreater(pvals[1], 0.2)

        ok, corrs = stats.check_per_book_independence([1, -1, 1, -1], {"inc_a": [1, 1, -1, -1], "inc_b": [1, -1, 1, -1]})
        self.assertFalse(ok)
        self.assertAlmostEqual(corrs["inc_b"], 1.0, places=9)
        self.assertAlmostEqual(stats.effective_independent_bets([[1.0, 0.0], [0.0, 1.0]]), 2.0, places=9)
        self.assertAlmostEqual(stats.quarter_kelly_binary_fraction(0.60, 0.50), 0.05, places=9)


class RegistrationAndCampaignLedgerTests(unittest.TestCase):
    def test_registration_lock_tamper_and_causality_suite(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pack = Path(td) / "pack1"
            pack.mkdir()
            (pack / "HYPOTHESIS.md").write_text("# Hyp\n", encoding="utf-8")
            (pack / "REGISTRATION.md").write_text("# Reg\n", encoding="utf-8")
            (pack / "strategy.py").write_text("x = 1\n", encoding="utf-8")
            registration.write_registration_manifest(pack, chmod_readonly=False)
            verified = registration.verify_registration_manifest(pack)
            self.assertEqual(set(verified.keys()), {"HYPOTHESIS.md", "REGISTRATION.md", "strategy.py"})
            # Post-lock edit trips verification.
            (pack / "strategy.py").write_text("x = 2\n", encoding="utf-8")
            with self.assertRaises(ValueError):
                registration.verify_registration_manifest(pack)

        stream = [{"ts_recv_ns": i * 1000, "price": 0.45 + 0.01 * (i % 5), "size": 10.0} for i in range(20)]

        def causal_fn(ev_stream, params):
            return [{"decision_ts_ns": e["ts_recv_ns"], "p": e["price"]} for e in ev_stream if e["price"] > 0.47]

        def peeking_fn(ev_stream, params):
            future_max = max(e["price"] for e in ev_stream)
            return [{"decision_ts_ns": e["ts_recv_ns"], "p": future_max} for e in ev_stream]

        ok_c, errs_c = registration.verify_causality_suite(causal_fn, stream, {})
        self.assertTrue(ok_c, errs_c)
        ok_p, errs_p = registration.verify_causality_suite(peeking_fn, stream, {})
        self.assertFalse(ok_p)
        self.assertTrue(len(errs_p) >= 1)

    def test_campaign_ledger_dedup_dead_end_stagnation_and_frontier_brief(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            lp = Path(td) / "dev_trials.jsonl"
            cl = ledger.CampaignLedger(lp)
            # Closed dead-end blocked immediately.
            with self.assertRaises(ValueError):
                cl.reserve(
                    trial_id="t0",
                    pack_id="p0",
                    mechanism_key="naive_taker_taker_cross_arb",
                    family="intra_venue_structural_arb",
                    venue="kalshi",
                    asset_class="sports",
                    aum_tier="tier0",
                    params={"a": 1},
                    hypothesis_summary="test",
                    literature_refs=[],
                )
            # Reserve and complete a surviving trial.
            cl.reserve(
                trial_id="t1",
                pack_id="p1",
                mechanism_key="emos_nbm_asos_v1",
                family="weather_emos",
                venue="kalshi",
                asset_class="weather",
                aum_tier="tier0",
                params={"min_edge_cents": 2.0},
                hypothesis_summary="Station calibrated EMOS with intraday ASOS running max",
                literature_refs=["EMOS 2015"],
            )
            # Duplicate mechanism/params blocked.
            with self.assertRaises(ValueError):
                cl.reserve(
                    trial_id="t1_dup",
                    pack_id="p1b",
                    mechanism_key="emos_nbm_asos_v1",
                    family="weather_emos",
                    venue="kalshi",
                    asset_class="weather",
                    aum_tier="tier0",
                    params={"min_edge_cents": 2.0},
                    hypothesis_summary="dup",
                    literature_refs=[],
                )
            cl.complete(
                trial_id="t1",
                verdict="SURVIVED_DEV",
                dev_metrics={"sharpe_ann": 2.4, "net_ev_bps": 140},
                lessons_learned="Running-max ASOS update added +1.8c edge",
            )
            brief = cl.render_frontier_brief()
            self.assertIn("Research Frontier Brief", brief)
            self.assertIn("weather_emos", brief)
            self.assertIn("crypto_15m_maker", brief)
            with redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main(["verify-ledger", str(lp)]), 0)

                # Verify CLI reserve, complete, stagnation breaker (10 consecutive nulls), and frontier --write.
                for idx in range(10):
                    rc = cli.main([
                        "reserve", "--ledger", str(lp),
                        "--trial-id", f"null_{idx}",
                        "--pack-id", f"p_null_{idx}",
                        "--mechanism-key", f"mech_null_{idx}",
                        "--family", "crypto_15m_maker",
                        "--venue", "kalshi",
                        "--asset-class", "crypto",
                        "--params-json", json.dumps({"idx": idx}),
                        "--hypothesis", "Null streak test",
                    ])
                    self.assertEqual(rc, 0)
                    rc2 = cli.main([
                        "complete", "--ledger", str(lp),
                        "--trial-id", f"null_{idx}",
                        "--verdict", "KILLED_MARKOUT",
                        "--kill-reason", "1s markout > 0.35c",
                    ])
                    self.assertEqual(rc2, 0)
                brief_path = Path(td) / "FRONTIER_BRIEF.md"
                self.assertEqual(cli.main(["frontier", "--ledger", str(lp), "--write", str(brief_path)]), 0)
                brief_text = brief_path.read_text(encoding="utf-8")
                self.assertIn("STAGNATION AUTOPSY DUE", brief_text)
                self.assertEqual(cli.main(["verify-ledger", str(lp)]), 0)

    def test_template_strategy_passes_causality_suite(self) -> None:
        template_dir = Path(__file__).resolve().parents[2] / "packs" / "_template"
        sys.path.insert(0, str(template_dir))
        try:
            import strategy as tpl_strategy  # type: ignore[import-not-found]
        finally:
            sys.path.remove(str(template_dir))
        stream = [
            {"ts_recv_ns": i * 1_000_000, "market_id": "KXHIGH-AUS", "best_bid": 0.45, "best_ask": 0.47, "fair_prob": 0.51 if i % 3 == 0 else 0.46}
            for i in range(25)
        ]
        ok, errs = registration.verify_causality_suite(tpl_strategy.generate_signals, stream, tpl_strategy.PARAM_GRID[0])
        self.assertTrue(ok, errs)


if __name__ == "__main__":
    unittest.main()
