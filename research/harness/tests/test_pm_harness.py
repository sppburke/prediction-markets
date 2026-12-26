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
from unittest import mock

SRC_DIR = Path(__file__).resolve().parents[1] / "src"
if str(SRC_DIR) not in sys.path:
    sys.path.insert(0, str(SRC_DIR))

from pm_harness import cli, evidence, firewall, ledger, preflight, registration, stats, venue_physics

APPROVED = preflight.AssignmentResult(
    batch_id="example", preflight_sha256="a" * 64, assignment_sha256="b" * 64, reasons=(), exit_code=0,
)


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

        # Layer-2 local/clean/ compacted daily Parquets inherit exact dataset date & sealed cutoffs.
        clean_ke = "/mnt/data/market-data/local/clean/prediction-markets/kalshi-eye-book_l2"
        firewall.validate_path_for_stage(f"{clean_ke}/date=2026-11-20/book.parquet", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{clean_ke}/date=2026-12-05/book.parquet", "dev_train")
        firewall.validate_path_for_stage(f"{clean_ke}/date=2026-12-05/book.parquet", "private_exam")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{clean_ke}/date=2026-12-18/book.parquet", "private_exam")
        clean_tf = "/mnt/data/market-data/local/clean/prediction-markets/tickfoundry-kalshi/2026-12-20.parquet"
        clean_nat = "/mnt/data/market-data/local/clean/prediction-markets/native-kalshi-book-l2/date=2026-12-25/book.parquet"
        for sealed_clean in (clean_tf, clean_nat):
            with self.assertRaises(PermissionError):
                firewall.validate_path_for_stage(sealed_clean, "dev_train")
            with self.assertRaises(PermissionError):
                firewall.validate_path_for_stage(sealed_clean, "private_exam")
        # Wildcard globs (dated or undated, including batch/provider globs) and undated Layer-2 clean/ dirs fail closed.
        for bad_glob in (
            f"{clean_ke}/date=*/*.parquet",
            f"{clean_ke}/date=2026-11-*/book.parquet",
            "/mnt/data/market-data/local/batches/pm-*/dev_train/kalshi_eye/2026-11-20.parquet",
            clean_ke,
        ):
            with self.assertRaises(PermissionError):
                firewall.validate_path_for_stage(bad_glob, "dev_train")
            with self.assertRaises(PermissionError):
                firewall.validate_path_for_stage(bad_glob, "private_exam")

        # Layer-3 local/batches/ enforces both stage-artifact and dataset date boundaries
        # (dates in batch_id itself, e.g. pm-2026-12-25, do not falsely reject valid dev_train slices).
        batch = "/mnt/data/market-data/local/batches/pm-2026-12-25"
        firewall.validate_path_for_stage(f"{batch}/dev_train/kalshi_eye/2026-11-20.parquet", "dev_train")
        firewall.validate_path_for_stage(f"{batch}/dev_train.duckdb", "dev_train")
        firewall.validate_path_for_stage(f"{batch}/dev_train/preflight_manifest.json", "dev_train")
        firewall.validate_path_for_stage(f"{batch}/pmticks_dev_train/KXBTC15M.pmticks", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{batch}/MANIFEST.json", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{batch}/dev_train/kalshi_eye/2026-12-05.parquet", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{batch}/private_exam/kalshi_eye/2026-12-05.parquet", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{batch}/private_exam.duckdb", "dev_train")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{batch}/sealed_holdout/kalshi_eye/2026-12-20.parquet", "private_exam")
        with self.assertRaises(PermissionError):
            firewall.validate_path_for_stage(f"{batch}/dev_train/unknown_ds/2026-11-20.parquet", "dev_train")
        firewall.validate_path_for_stage(f"{batch}/private_exam/kalshi_eye/2026-12-05.parquet", "private_exam")

    def test_execution_physics_outcome_blind_contract(self) -> None:
        valid = {
            "schema": "execution_physics.v1",
            "venue": "kalshi",
            "spread_ticks_p95": 3,
            "entry_effective_ms_p50": 24,
            "entry_effective_ms_p95": 83,
            "cancel_effective_ms_p50": 36,
            "cancel_effective_ms_p95": 121,
        }
        firewall.validate_execution_physics(valid)
        # Inverted quantiles rejected.
        with self.assertRaises(ValueError):
            firewall.validate_execution_physics({**valid, "entry_effective_ms_p95": 10})
        # Unknown / removed keys (timestamps, counts, slippage, notes) rejected.
        with self.assertRaises(ValueError):
            firewall.validate_execution_physics({**valid, "generated_utc": "2026-11-30T00:00:00Z"})
        with self.assertRaises(ValueError):
            firewall.validate_execution_physics({**valid, "extra": 1})
        # Boolean masquerading as integer rejected.
        with self.assertRaises(ValueError):
            firewall.validate_execution_physics({**valid, "spread_ticks_p95": True})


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
        # Verified official Polymarket US schedule (docs.polymarket.us/fees):
        # Straight taker: round_half_even(0.0695 * C * p * (1 - p), $0.01) -> 100 @ 0.50 = $1.74, 1 @ 0.50 = $0.02
        # Combo maker:    round_half_even(0.03 * C * p * (1 - p), $0.01)   -> 100 @ 0.10 = $0.27
        self.assertEqual(venue_physics.polymarket_us_fee(1, "0.50", role="taker"), Decimal("0.02"))
        self.assertEqual(venue_physics.polymarket_us_fee(100, "0.50", role="taker"), Decimal("1.74"))
        self.assertEqual(venue_physics.polymarket_us_fee(100, "0.50", role="maker"), Decimal("0"))
        self.assertEqual(
            venue_physics.polymarket_us_fee(100, "0.10", role="maker", is_combo=True),
            Decimal("0.27"),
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
        # Verified r11 Kalshi (3,666/3,666) & PM US 60-sample window [T-60, T-1]: (100 + 102) / 2 = 101
        self.assertEqual(venue_physics.settlement_averaging_mean(ticks, 1000, venue="kalshi"), Decimal("101"))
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

        cov = {"100ms": (30, 30), "1s": (30, 30), "5s": (30, 30)}
        ok, breaches = venue_physics.check_markout_ceilings(
            {"100ms": "0.0020", "1s": "0.0030", "5s": "0.0040"}, coverage_counts=cov
        )
        self.assertTrue(ok)
        self.assertEqual(breaches, [])
        ok_bad, breaches_bad = venue_physics.check_markout_ceilings(
            {"100ms": "0.0030", "1s": "0.0030", "5s": "0.0040"}, coverage_counts=cov
        )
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


VALID_HYPOTHESIS_MD = """# Hypothesis: test_pack

- **Mechanism family:** `weather_emos`
- **Venue & contract class:** `kalshi_events`
- **Target AUM tier:** `tier0`
- **Stage-1 data scope:** `dev_train` ONLY (strictly `<= 2026-11-30`; zero unseen exam/holdout access)

## Explain the Mechanism First

### 1. Interaction with Live Alpha

The active baseline focuses on pre-dawn NBM calibration and avoids afternoon peak brackets where
running-max ASOS truncation dominates, so quoting afternoon dead brackets never displaces winning
morning legs or triggers SMP collisions on shared tickers.

### 2. Economic Mechanism and Counterparty

Retail directional takers chase stale day-before forecast brackets after intraday ASOS station
readings already eliminate lower brackets; passive 0c maker quotes harvest spread after post-Dec-31
standard fees and 500ms delay.

### 3. Regime-Shift Survival

Only two monotonic free parameters (`min_edge_cents` and `quote_size`) scale directly with NBM
station dispersion `txn_sd_f`, preserving calibration across calm and synoptic-front volatility regimes
without clock-phase fragility.

### 4. Non-Overlap with Closed Dead Ends

Unlike `naive_day_before_gfs_weather` or `blind_two_sided_mm`, quotes are strictly one-sided 0c maker
anchored to calibrated NBM dispersion plus causal intraday ASOS running-max truncation.
"""


class RegistrationAndCampaignLedgerTests(unittest.TestCase):
    @mock.patch.object(preflight, "verify_assignment", autospec=True)
    def test_reserve_preserves_sandbox_resource_exit_codes_and_records_one_block(self, verify) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            path = root / "dev_trials.jsonl"
            pack = root / "scout"
            pack.mkdir()
            (pack / "HYPOTHESIS.md").write_text(VALID_HYPOTHESIS_MD, encoding="utf-8")
            args = [
                "reserve", "--ledger", str(path), "--trial-id", "retry", "--pack-id", pack.name,
                "--pack-dir", str(pack), "--family", "weather_emos", "--venue", "kalshi",
                "--asset-class", "weather", "--mechanism-key", "mech_retry", "--hypothesis", "Scout",
                "--batch-dir", str(root / "example"), "--assignment", str(root / "assignment.json"),
            ]
            for attempt, code in enumerate((42, 46), start=1):
                verify.return_value = preflight.AssignmentResult(reasons=("PREFLIGHT_INFRA_FAILURE",), exit_code=code)
                with redirect_stdout(io.StringIO()) as out:
                    self.assertEqual(cli.main(args), code)
                records = evidence.TrialLedger(path).read_all()
                self.assertEqual(len(records), attempt)
                self.assertEqual(records[-1], json.loads(out.getvalue()))
                self.assertEqual(records[-1]["event"], "PREFLIGHT_BLOCKED")
                payload = records[-1]["payload"]
                self.assertEqual(payload["verdict"], "BLOCKED_INFRA")
                self.assertEqual(payload["failure_tags"], ["blocked_infra"])
                self.assertEqual(payload["kill_reason"], "PREFLIGHT_INFRA_FAILURE")

    def test_registration_lock_tamper_and_causality_suite(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            pack = Path(td) / "pack1"
            pack.mkdir()
            (pack / "HYPOTHESIS.md").write_text(VALID_HYPOTHESIS_MD, encoding="utf-8")
            (pack / "REGISTRATION.md").write_text("# Reg\n", encoding="utf-8")
            (pack / "strategy.py").write_text("PARAM_GRID = [{'min_edge_cents': 2.0, 'quote_size': 5}]\n", encoding="utf-8")
            registration.write_registration_manifest(pack, chmod_readonly=False)
            verified = registration.verify_registration_manifest(pack)
            self.assertEqual(set(verified.keys()), {"HYPOTHESIS.md", "REGISTRATION.md", "strategy.py"})
            # Post-lock edit trips verification.
            (pack / "strategy.py").write_text("PARAM_GRID = [{'min_edge_cents': 3.0, 'quote_size': 5}]\n", encoding="utf-8")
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

    def test_explain_mechanism_first_gate_and_param_caps(self) -> None:
        # Unmodified template must fail mechanism gate on ALL 4 placeholders (including <= in subsection 3).
        template_dir = Path(__file__).resolve().parents[2] / "packs" / "_template"
        tpl_errs = registration.validate_mechanism_first(template_dir)
        placeholder_errs = [e for e in tpl_errs if "placeholder" in e]
        self.assertEqual(len(placeholder_errs), 4, tpl_errs)

        with tempfile.TemporaryDirectory() as td:
            pack = Path(td) / "pack_mech"
            pack.mkdir()
            (pack / "HYPOTHESIS.md").write_text(VALID_HYPOTHESIS_MD, encoding="utf-8")
            (pack / "REGISTRATION.md").write_text("# Reg\n", encoding="utf-8")
            (pack / "strategy.py").write_text("PARAM_GRID = [{'a': 1, 'b': 2}]\n", encoding="utf-8")
            self.assertEqual(registration.validate_mechanism_first(pack), [])
            with redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main(["check-mechanism", str(pack)]), 0)

            # >2 free parameters in PARAM_GRID fails gate.
            (pack / "strategy.py").write_text("PARAM_GRID = [{'a': 1, 'b': 2, 'c': 3}]\n", encoding="utf-8")
            errs_p = registration.validate_mechanism_first(pack)
            self.assertTrue(any("free parameters" in e for e in errs_p), errs_p)
            with self.assertRaises(ValueError):
                registration.write_registration_manifest(pack, chmod_readonly=False)

            # Missing PARAM_GRID, post-assignment mutation, and >2 union params across arms all fail.
            (pack / "strategy.py").write_text("def generate_signals(s, p): return []\n", encoding="utf-8")
            self.assertTrue(any("PARAM_GRID" in e for e in registration.validate_mechanism_first(pack)))
            (pack / "strategy.py").write_text(
                "PARAM_GRID = [{'a': 1}]\nPARAM_GRID.extend([{'a': i} for i in range(7)])\n",
                encoding="utf-8",
            )
            self.assertTrue(any("mutate PARAM_GRID" in e for e in registration.validate_mechanism_first(pack)))
            (pack / "strategy.py").write_text(
                "PARAM_GRID = [{'a': 1, 'b': 2}]\nPARAM_GRID[0]['max_spread'] = 3\n",
                encoding="utf-8",
            )
            self.assertTrue(any("mutate PARAM_GRID" in e for e in registration.validate_mechanism_first(pack)))
            (pack / "strategy.py").write_text(
                "PARAM_GRID = [{'a': 1, 'b': 2}]\nPARAM_GRID[0].update({'c': 3})\n",
                encoding="utf-8",
            )
            self.assertTrue(any("mutate PARAM_GRID" in e for e in registration.validate_mechanism_first(pack)))
            (pack / "strategy.py").write_text("PARAM_GRID = [{'a': 1, 'b': 2}, {'c': 3}]\n", encoding="utf-8")
            self.assertTrue(any("distinct free parameters" in e for e in registration.validate_mechanism_first(pack)))

            # Multiline wrapped placeholder fails; subsections outside parent H2 fail;
            # legitimate inequalities and autolinks do not false-positive.
            (pack / "strategy.py").write_text("PARAM_GRID = [{'a': 1, 'b': 2}]\n", encoding="utf-8")
            wrapped_tpl = VALID_HYPOTHESIS_MD.replace(
                "The active baseline focuses on pre-dawn NBM calibration",
                "<fill in:\nmultiline wrapped placeholder text>",
            )
            (pack / "HYPOTHESIS.md").write_text(wrapped_tpl, encoding="utf-8")
            self.assertTrue(any("placeholder" in e for e in registration.validate_mechanism_first(pack)))

            math_and_link = VALID_HYPOTHESIS_MD.replace(
                "without clock-phase fragility.",
                "when risk<cap and edge>fees per <https://example.com/spec> without clock-phase fragility.",
            )
            (pack / "HYPOTHESIS.md").write_text(math_and_link, encoding="utf-8")
            self.assertEqual(registration.validate_mechanism_first(pack), [])

            misplaced = (
                "# Hypothesis\n\n## Explain the Mechanism First\n\n## Other Section\n\n"
                + VALID_HYPOTHESIS_MD.split("## Explain the Mechanism First", 1)[1]
            )
            (pack / "HYPOTHESIS.md").write_text(misplaced, encoding="utf-8")
            self.assertGreaterEqual(len(registration.validate_mechanism_first(pack)), 4)

            # Unseen ISO timestamp, EXAM_FAILED, and leaks inside REGISTRATION.md or strategy.py fail gate.
            (pack / "HYPOTHESIS.md").write_text(
                VALID_HYPOTHESIS_MD + "\nNote: checked 2026-12-05T12:30:00Z EXAM_FAILED.\n",
                encoding="utf-8",
            )
            errs_leak = registration.validate_mechanism_first(pack)
            self.assertTrue(any("2026-12-05" in e for e in errs_leak), errs_leak)
            self.assertTrue(any("EXAM_FAILED" in e for e in errs_leak), errs_leak)
            with redirect_stdout(io.StringIO()):
                self.assertEqual(cli.main(["check-mechanism", str(pack)]), 1)

            (pack / "HYPOTHESIS.md").write_text(VALID_HYPOTHESIS_MD, encoding="utf-8")
            (pack / "REGISTRATION.md").write_text("# Reg\nResult: EXAM_PASS\n", encoding="utf-8")
            self.assertTrue(any("REGISTRATION.md" in e for e in registration.validate_mechanism_first(pack)))
            (pack / "REGISTRATION.md").write_text("# Reg\n", encoding="utf-8")
            (pack / "strategy.py").write_text(
                "# Tuned for EXAM_PASS\nPARAM_GRID = [{'a': 1, 'b': 2}]\n",
                encoding="utf-8",
            )
            self.assertTrue(any("strategy.py" in e for e in registration.validate_mechanism_first(pack)))

            # Missing subsection fails gate.
            (pack / "strategy.py").write_text("PARAM_GRID = [{'a': 1, 'b': 2}]\n", encoding="utf-8")
            (pack / "HYPOTHESIS.md").write_text("# Hypothesis\n\n## Explain the Mechanism First\n", encoding="utf-8")
            errs_sub = registration.validate_mechanism_first(pack)
            self.assertGreaterEqual(len(errs_sub), 4)

    @mock.patch.object(preflight, "verify_assignment", autospec=True, return_value=APPROVED)
    def test_priors_pinning_line_cap_and_distill_lesson_firewall(self, verify) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            lp = root / "dev_trials.jsonl"
            priors = root / "RESEARCH_PRIORS.md"
            priors.write_text(
                "# Research Priors\n\n## How Our Live Alpha Works\n\n"
                "- Strictly dev_train <= 2026-11-30 verified anatomy.\n\n"
                "## Distilled Design-Slice Round Lessons\n\n"
                "## Appendix\n\nKeep me below lessons.\n",
                encoding="utf-8",
            )
            pack = root / "p1"
            pack.mkdir()
            (pack / "HYPOTHESIS.md").write_text(VALID_HYPOTHESIS_MD, encoding="utf-8")
            (pack / "strategy.py").write_text("PARAM_GRID = [{'edge': 2.0}]\n", encoding="utf-8")

            cl = ledger.CampaignLedger(lp)
            # >2 free parameters, non-dict params, or mismatched pack_id rejected at reservation.
            with self.assertRaises(ValueError):
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id="too_many",
                    pack_id="p1",
                    mechanism_key="m_too_many",
                    family="weather_emos",
                    venue="kalshi",
                    asset_class="weather",
                    aum_tier="tier0",
                    params={"a": 1, "b": 2, "c": 3},
                    hypothesis_summary="three params",
                    literature_refs=[],
                    pack_dir=pack,
                )
            with self.assertRaises(ValueError):
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id="bad_params_type",
                    pack_id="p1",
                    mechanism_key="m_bad_type",
                    family="weather_emos",
                    venue="kalshi",
                    asset_class="weather",
                    aum_tier="tier0",
                    params=[{"a": 1, "b": 2, "c": 3}],  # type: ignore[arg-type]
                    hypothesis_summary="list params bypass attempt",
                    literature_refs=[],
                    pack_dir=pack,
                )
            with self.assertRaises(ValueError):
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id="wrong_pack",
                    pack_id="p_other",
                    mechanism_key="m_wrong_pack",
                    family="weather_emos",
                    venue="kalshi",
                    asset_class="weather",
                    aum_tier="tier0",
                    params={"edge": 2.0},
                    hypothesis_summary="unrelated valid pack attempt",
                    literature_refs=[],
                    pack_dir=pack,
                )

            # Valid pack_dir passes reserve; leaking lesson or multiline metric fails BEFORE closing the trial.
            verify.assert_not_called()
            cl.reserve(
                batch_dir=root / "example", assignment=root / "assignment.json",
                trial_id="weather-2026-12-25",
                pack_id="p1",
                mechanism_key="m_priors",
                family="weather_emos",
                venue="kalshi",
                asset_class="weather",
                aum_tier="tier0",
                params={"edge": 2.0},
                hypothesis_summary="ASOS afternoon maker truncation",
                literature_refs=[],
                pack_dir=pack,
            )
            with self.assertRaises(PermissionError):
                cli.main([
                    "complete", "--ledger", str(lp), "--priors", str(priors), "--distill-priors",
                    "--trial-id", "weather-2026-12-25", "--verdict", "KILLED_MARKOUT",
                    "--lesson", "Saw EXAM_PASS on 2026-12-05T12:00:00Z.",
                ])
            with self.assertRaises(PermissionError):
                cl.complete(
                    trial_id="weather-2026-12-25",
                    verdict="NULL",
                    dev_metrics={"note": "Results:\nEXAM_FAILED"},
                )
            self.assertEqual(cl.ledger.open_trial_ids(), ["weather-2026-12-25"])
            self.assertNotIn("EXAM_PASS", cl.render_frontier_brief(priors_path=priors))

            # --distill-priors without --lesson or --kill-reason fails BEFORE closing the trial.
            with self.assertRaises(ValueError):
                cli.main([
                    "complete", "--ledger", str(lp), "--priors", str(priors), "--distill-priors",
                    "--trial-id", "weather-2026-12-25", "--verdict", "NULL",
                ])
            self.assertEqual(cl.ledger.open_trial_ids(), ["weather-2026-12-25"])

            with redirect_stdout(io.StringIO()):
                rc = cli.main([
                    "complete", "--ledger", str(lp), "--priors", str(priors), "--distill-priors",
                    "--trial-id", "weather-2026-12-25", "--verdict", "KILLED_MARKOUT",
                    "--lesson", "Afternoon quotes within 30m of NWS CLI release suffer 0.41c 1s markout.",
                ])
            self.assertEqual(rc, 0)
            priors_txt = priors.read_text(encoding="utf-8")
            self.assertIn("`weather-2026-12-25` (`weather_emos` -> `KILLED_MARKOUT`)", priors_txt)
            # Lesson inserted inside Distilled Lessons section, strictly BEFORE ## Appendix.
            self.assertLess(
                priors_txt.index("`weather-2026-12-25` (`weather_emos` -> `KILLED_MARKOUT`)"),
                priors_txt.index("## Appendix"),
            )
            # Symlinked priors destination rejected.
            sym_priors = root / "sym_priors.md"
            sym_priors.symlink_to(priors)
            with self.assertRaises(ValueError):
                ledger.append_design_lesson(
                    sym_priors, trial_id="t_sym", family="weather_emos", verdict="NULL", lesson="clean"
                )
            # Duplicate distill is idempotent.
            self.assertFalse(
                ledger.append_design_lesson(
                    priors, trial_id="weather-2026-12-25", family="weather_emos", verdict="KILLED_MARKOUT", lesson="dup"
                )
            )
            # OOS/holdout leak refused in distill-lesson.
            with self.assertRaises(PermissionError):
                ledger.append_design_lesson(
                    priors,
                    trial_id="t_leak",
                    family="weather_emos",
                    verdict="SURVIVED_DEV",
                    lesson="Cleared EXAM_PASS on 2026-12-08.",
                )

            # Frontier brief pins 'How Our Live Alpha Works' BEFORE Priority Frontier Queue & Closed Dead-Ends.
            brief = cl.render_frontier_brief(priors_path=priors)
            idx_alpha = brief.index("## How Our Live Alpha Works")
            idx_queue = brief.index("## Priority Frontier Queue")
            idx_dead = brief.index("## Closed Dead-Ends")
            self.assertLess(idx_alpha, idx_queue)
            self.assertLess(idx_queue, idx_dead)

            # >=80-line live alpha section rejected (must stay strictly < 80 lines).
            bloated = root / "bloated.md"
            bloated.write_text("## How Our Live Alpha Works\n" + "\n".join(f"- line {i}" for i in range(79)), encoding="utf-8")
            with self.assertRaises(ValueError):
                ledger.extract_live_alpha_section(bloated)

    def test_repo_shared_memory_files_are_valid_and_leak_free(self) -> None:
        priors = ledger.DEFAULT_PRIORS_PATH
        anatomy = priors.parent / "ALPHA_ANATOMY.md"
        self.assertTrue(priors.is_file(), f"Missing {priors}")
        self.assertTrue(anatomy.is_file(), f"Missing {anatomy}")
        section = ledger.extract_live_alpha_section(priors)
        self.assertIn("## How Our Live Alpha Works", section)
        self.assertLessEqual(len(section.splitlines()), ledger.MAX_LIVE_ALPHA_LINES)
        self.assertEqual(registration.find_oos_leaks(priors.read_text(encoding="utf-8")), [])
        self.assertEqual(registration.find_oos_leaks(anatomy.read_text(encoding="utf-8")), [])

    @mock.patch.object(preflight, "verify_assignment", autospec=True, return_value=APPROVED)
    def test_campaign_ledger_dedup_dead_end_stagnation_and_frontier_brief(self, verify) -> None:
        with tempfile.TemporaryDirectory() as td:
            root = Path(td)
            lp = root / "dev_trials.jsonl"
            cl = ledger.CampaignLedger(lp)

            def _mk_pack(name: str) -> Path:
                p = root / name
                p.mkdir(exist_ok=True)
                (p / "HYPOTHESIS.md").write_text(VALID_HYPOTHESIS_MD, encoding="utf-8")
                (p / "strategy.py").write_text("PARAM_GRID = [{'min_edge_cents': 2.0}]\n", encoding="utf-8")
                return p

            # Closed dead-end blocked immediately.
            with self.assertRaises(ValueError):
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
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
                    pack_dir=_mk_pack("p0"),
                )
            # Active-tier and authorized-family fail-closed enforcement.
            with self.assertRaises(ValueError):
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id="t_wrong_tier",
                    pack_id="p_wrong_tier",
                    mechanism_key="tier1_sports_test",
                    family="sports_sharp_pregame",
                    venue="kalshi_events",
                    asset_class="sports",
                    aum_tier="tier1",
                    params={"a": 1},
                    hypothesis_summary="Tier 1 blocked while tier0 active",
                    literature_refs=[],
                    pack_dir=_mk_pack("p_wrong_tier"),
                )
            with self.assertRaises(ValueError):
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id="t_wrong_fam",
                    pack_id="p_wrong_fam",
                    mechanism_key="tier1_fam_in_tier0",
                    family="sports_sharp_pregame",
                    venue="kalshi_events",
                    asset_class="sports",
                    aum_tier="tier0",
                    params={"a": 1},
                    hypothesis_summary="Out-of-tier family blocked in tier0",
                    literature_refs=[],
                    pack_dir=_mk_pack("p_wrong_fam"),
                )
            bad_cfg_no_active = dict(cl.aum_config)
            bad_cfg_no_active.pop("active_tier", None)
            with self.assertRaises(ValueError):
                ledger.CampaignLedger(lp, aum_config=bad_cfg_no_active).reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id="t_no_active",
                    pack_id="p_no_active",
                    mechanism_key="missing_active_tier_test",
                    family="weather_emos",
                    venue="kalshi_events",
                    asset_class="weather",
                    aum_tier="tier0",
                    params={"a": 1},
                    hypothesis_summary="Missing active_tier must fail closed",
                    literature_refs=[],
                    pack_dir=_mk_pack("p_no_active"),
                )
            bad_cfg_empty_fams = json.loads(json.dumps(cl.aum_config))
            bad_cfg_empty_fams["tiers"][0]["authorized_families"] = []
            with self.assertRaises(ValueError):
                ledger.CampaignLedger(lp, aum_config=bad_cfg_empty_fams).reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id="t_empty_fams",
                    pack_id="p_empty_fams",
                    mechanism_key="empty_auth_fams_test",
                    family="weather_emos",
                    venue="kalshi_events",
                    asset_class="weather",
                    aum_tier="tier0",
                    params={"a": 1},
                    hypothesis_summary="Empty authorized_families must fail closed",
                    literature_refs=[],
                    pack_dir=_mk_pack("p_empty_fams"),
                )
            # Reserve and complete a surviving trial.
            verify.assert_not_called()
            cl.reserve(
                batch_dir=root / "example", assignment=root / "assignment.json",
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
                pack_dir=_mk_pack("p1"),
            )
            # Duplicate mechanism/params blocked.
            with self.assertRaises(ValueError):
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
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
                    pack_dir=_mk_pack("p1b"),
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
                    p_null = _mk_pack(f"p_null_{idx}")
                    rc = cli.main([
                        "reserve", "--ledger", str(lp),
                        "--batch-dir", str(root / "example"), "--assignment", str(root / "assignment.json"),
                        "--trial-id", f"null_{idx}",
                        "--pack-id", f"p_null_{idx}",
                        "--mechanism-key", f"mech_null_{idx}",
                        "--family", "crypto_15m_maker",
                        "--venue", "kalshi",
                        "--asset-class", "crypto",
                        "--params-json", json.dumps({"idx": idx}),
                        "--hypothesis", "Null streak test",
                        "--pack-dir", str(p_null),
                    ])
                    self.assertEqual(rc, 0)
                    verify.assert_called_with(
                        root / "example", root / "assignment.json", trial_id=f"null_{idx}", pack_id=f"p_null_{idx}",
                        venue="kalshi", screen_stage="full_pack",
                    )
                    rc2 = cli.main([
                        "complete", "--ledger", str(lp),
                        "--trial-id", f"null_{idx}",
                        "--verdict", "KILLED_MARKOUT",
                        "--kill-reason", "1s markout > 0.35c",
                    ])
                    self.assertEqual(rc2, 0)
                brief_path = root / "FRONTIER_BRIEF.md"
                self.assertEqual(cli.main(["frontier", "--ledger", str(lp), "--write", str(brief_path)]), 0)
                brief_text = brief_path.read_text(encoding="utf-8")
                self.assertIn("STAGNATION AUTOPSY DUE", brief_text)
                self.assertEqual(cli.main(["verify-ledger", str(lp)]), 0)

    def test_trial_ledger_tracks_open_exam_start_until_terminal(self) -> None:
        with tempfile.TemporaryDirectory() as td:
            tl = evidence.TrialLedger(Path(td) / "exam_trials.jsonl")
            tl.append("EXAM_START", {"trial_id": "exam_1", "pack_id": "p1"})
            self.assertEqual(tl.open_trial_ids(), ["exam_1"])
            # Dev terminal must NOT close an open exam.
            tl.append("COMPLETED", {"trial_id": "exam_1"})
            self.assertEqual(tl.open_trial_ids(), ["exam_1"])
            tl.append("EXAM_COMPLETE", {"trial_id": "exam_1"})
            self.assertEqual(tl.open_trial_ids(), [])
            # A repeated EXAM_START re-opens the trial chronologically.
            tl.append("EXAM_START", {"trial_id": "exam_1", "pack_id": "p1"})
            self.assertEqual(tl.open_trial_ids(), ["exam_1"])
            tl.append("EXAM_FAILED", {"trial_id": "exam_1"})
            self.assertEqual(tl.open_trial_ids(), [])

    def test_dutch_book_accepts_kalshi_events_and_rejects_unknown_venue(self) -> None:
        e1 = venue_physics.dutch_book_net_edge(["0.48", "0.48"], venue="kalshi")
        e2 = venue_physics.dutch_book_net_edge(["0.48", "0.48"], venue="kalshi_events")
        self.assertEqual(e1, e2)
        with self.assertRaises(ValueError):
            venue_physics.dutch_book_net_edge(["0.48", "0.48"], venue="unknown_venue")

    def test_template_strategy_passes_causality_suite_and_detects_cross_field_peek(self) -> None:
        from decimal import Decimal

        template_dir = Path(__file__).resolve().parents[2] / "packs" / "_template"
        sys.path.insert(0, str(template_dir))
        try:
            import strategy as tpl_strategy  # type: ignore[import-not-found]
        finally:
            sys.path.remove(str(template_dir))
        self.assertEqual(tpl_strategy.PACK_META["mode"], "taker")
        stream = [
            {
                "ts_recv_ns": i * 1_000_000,
                "market_id": "KXHIGH-AUS",
                "best_bid": "0.45",
                "best_ask": "0.47",
                "fair_prob": "0.51" if i % 3 == 0 else "0.46",
                "size": "10",
            }
            for i in range(25)
        ]
        ok, errs = registration.verify_causality_suite(tpl_strategy.generate_signals, stream, tpl_strategy.PARAM_GRID[0])
        self.assertTrue(ok, errs)

        # Valid causal strategy relying on Decimal types, integer string size, and positive bid<ask spread must pass.
        dec_stream = [
            {
                "ts_recv_ns": i * 1_000_000,
                "price": Decimal("0.45"),
                "size": Decimal("10"),
                "best_bid": Decimal("0.45"),
                "best_ask": Decimal("0.47"),
                "int_size_str": "10",
            }
            for i in range(21)
        ]

        def _strict_causal(events, params):
            out = []
            for ev in events:
                spread = ev["best_ask"] - ev["best_bid"]
                assert spread > Decimal("0"), f"Invalid spread {spread}"
                notional = ev["price"] * ev["size"]
                out.append({"decision_ts_ns": ev["ts_recv_ns"], "notional": str(notional)})
            return out

        ok_dec, errs_dec = registration.verify_causality_suite(_strict_causal, dec_stream, {})
        self.assertTrue(ok_dec, errs_dec)

        # Valid causal strategy with integer cent quotes (45, 47) and integer-string size must preserve ints and spread > 0.
        int_stream = [
            {"ts_recv_ns": i * 1_000_000, "best_bid": 45, "best_ask": 47, "size": "10"}
            for i in range(21)
        ]

        def _int_causal(events, params):
            out = []
            for ev in events:
                spread = ev["best_ask"] - ev["best_bid"]
                assert isinstance(ev["best_bid"], int) and isinstance(ev["best_ask"], int) and spread > 0
                qty = int(ev["size"])
                out.append({"decision_ts_ns": ev["ts_recv_ns"], "inv_spread": qty / spread})
            return out

        ok_int, errs_int = registration.verify_causality_suite(_int_causal, int_stream, {})
        self.assertTrue(ok_int, errs_int)

        # Constant-input strategy comparing NEXT event's price vs fair_prob with >= defeats simultaneous flip & truncation.
        for price_s, fp_s in (("0.45", "0.48"), ("0.55", "0.58")):
            const_stream = [
                {"ts_recv_ns": i * 1_000_000, "price": price_s, "fair_prob": fp_s}
                for i in range(21)
            ]

            def _cross_field_peeker(events, params):
                out = []
                for i, ev in enumerate(events):
                    nxt = events[i + 1] if i + 1 < len(events) else ev
                    if Decimal(nxt["fair_prob"]) >= Decimal(nxt["price"]):
                        out.append({"decision_ts_ns": ev["ts_recv_ns"], "side": "buy"})
                return out

            ok_peek, errs_peek = registration.verify_causality_suite(_cross_field_peeker, const_stream, {})
            self.assertFalse(ok_peek, f"Missed cross-field peek for {price_s}/{fp_s}")
            self.assertTrue(any("perturbation" in e for e in errs_peek), errs_peek)

        # Integer fair_prob=0 lookahead must also be caught.
        zero_fp_stream = [{"ts_recv_ns": i * 1_000_000, "fair_prob": 0, "price": "0.45"} for i in range(21)]

        def _zero_fp_peeker(events, params):
            return [
                {"decision_ts_ns": ev["ts_recv_ns"], "side": "yes" if events[min(i + 1, len(events) - 1)]["fair_prob"] > 0.5 else "no"}
                for i, ev in enumerate(events)
            ]

        ok_z, errs_z = registration.verify_causality_suite(_zero_fp_peeker, zero_fp_stream, {})
        self.assertFalse(ok_z)
        self.assertTrue(any("perturbation" in e for e in errs_z), errs_z)


if __name__ == "__main__":
    unittest.main()
