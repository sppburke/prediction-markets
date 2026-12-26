"""Deterministic unit and subprocess lifecycle tests for pm_harness v3 recursive research pipeline."""
from __future__ import annotations

import copy
import json
import math
import os
from pathlib import Path
import random
import subprocess
import sys
import tempfile
import threading
import unittest
from unittest import mock

from pm_harness import evidence, ledger, preflight, recursive, registration, stats

HARNESS_SRC = Path(__file__).resolve().parents[1] / "src"

APPROVED = preflight.AssignmentResult(
    batch_id="example", preflight_sha256="a" * 64, assignment_sha256="b" * 64, reasons=(), exit_code=0,
)


def _frozen_head_romano_wolf_maxt(
    arm_series: list[list[float]],
    *,
    block_len: int,
    replicates: int = 1000,
    seed: int = 0,
) -> list[float]:
    """Frozen verbatim HEAD reference implementation (aee69fb) for exact parity assertions."""
    arms = [[float(x) for x in s] for s in arm_series]
    n = len(arms[0])
    obs_means = [sum(a) / n for a in arms]
    obs_t = [
        m / (math.sqrt(sum((x - m) ** 2 for x in a) / max(n - 1, 1)) / math.sqrt(n))
        for a, m in zip(arms, obs_means)
    ]
    centered = [[x - m for x in a] for a, m in zip(arms, obs_means)]
    rng = random.Random(seed)
    n_blocks = (n + block_len - 1) // block_len
    exceed = [0] * len(arms)
    for _ in range(replicates):
        idxs: list[int] = []
        for _ in range(n_blocks):
            st = rng.randrange(n)
            for off in range(block_len):
                if len(idxs) >= n:
                    break
                idxs.append((st + off) % n)
        max_null_t = -math.inf
        for c_arm in centered:
            vals = [c_arm[i] for i in idxs]
            bm = sum(vals) / n
            if min(vals) == max(vals):
                bt = math.inf if bm > 0.0 else (-math.inf if bm < 0.0 else 0.0)
            else:
                bsd = math.sqrt(sum((v - bm) ** 2 for v in vals) / max(n - 1, 1))
                bt = (math.inf if bm > 0.0 else (-math.inf if bm < 0.0 else 0.0)) if bsd == 0.0 else bm / (bsd / math.sqrt(n))
            if bt > max_null_t:
                max_null_t = bt
        for idx, t_val in enumerate(obs_t):
            if max_null_t >= t_val:
                exceed[idx] += 1
    return [(e + 1) / (replicates + 1) for e in exceed]


def _make_hypothesis_pack(pack_dir: Path, *, tag: str = "a", lock: bool = False) -> Path:
    pack_dir.mkdir(parents=True, exist_ok=True)
    (pack_dir / "HYPOTHESIS.md").write_text(
        f"""# Hypothesis {tag}

## Explain the Mechanism First

### 1. Interaction with Live Alpha
Does not displace baseline legs on dev_train; targets distinct window {tag} with explicit collateral budget.

### 2. Economic Mechanism and Counterparty
Retail flow misprices intraday updating after post-Dec-31 standard venue fees and realistic latency delay.

### 3. Regime-Shift Survival
Uses at most 2 free parameters without stacked thresholds across volatility regimes.

### 4. Non-Overlap with Closed Dead Ends
Distinct from blind two-sided MM and naive day-before deterministic GFS bots.

## Citations
- EMOS 2015 (`library/weather/emos.pdf`, pp. 1-4)
""",
        encoding="utf-8",
    )
    if lock:
        (pack_dir / "strategy.py").write_text(
            f"""PACK_META = {{"mechanism_key": "mech_{tag}", "venue": "kalshi", "asset_class": "weather", "aum_tier": "tier0", "mode": "maker"}}
PARAM_GRID = [{{"min_edge_cents": 2.0}}]
def generate_signals(stream, params):
    return []
""",
            encoding="utf-8",
        )
        (pack_dir / "REGISTRATION.md").write_text(
            f"# Registration {tag}\n\n## Frozen Rules\nFrozen dev_train candidate {tag}.\n",
            encoding="utf-8",
        )
        registration.write_registration_manifest(pack_dir, chmod_readonly=False)
    return pack_dir


def _run_cli(
    args: list[str],
    *,
    cwd: Path,
    extra_env: dict[str, str | None] | None = None,
) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["PYTHONPATH"] = str(HARNESS_SRC)
    env.pop("PM_HARNESS_STAGE", None)
    env.pop("PM_MARKET_DATA_BATCH", None)
    if extra_env:
        for k, v in extra_env.items():
            if v is None:
                env.pop(k, None)
            else:
                env[k] = v
    command = ["-m", "pm_harness"]
    if args[0] == "reserve" and "--assignment" in args and "--batch-dir" in args:
        # Exercise the real entry point and parser with just the host projection isolated.
        command = ["-c", """
import runpy
from unittest.mock import patch
from pm_harness import preflight

approved = preflight.AssignmentResult(
    batch_id="example", preflight_sha256="a" * 64, assignment_sha256="b" * 64, reasons=(), exit_code=0,
)
with patch.object(preflight, "verify_assignment", autospec=True, return_value=approved):
    runpy.run_module("pm_harness", run_name="__main__")
"""]
    return subprocess.run(
        [sys.executable, "-B", *command, *args],
        cwd=str(cwd),
        env=env,
        capture_output=True,
        text=True,
        check=False,
    )


class CircularBlockJointInferenceTests(unittest.TestCase):
    def test_exact_bit_for_bit_parity_all_seven_counterexamples_and_ties(self) -> None:
        g = 0.27 - 0.18
        cases: list[tuple[str, list[list[float]], int, int, int]] = [
            ("RevA_R1_tie", [[0.18 if i in {1, 7, 8, 9, 10, 12, 13, 18} else -0.03 for i in range(1, 22)]], 5, 1000, 0),
            ("RevB_R1_tie", [[2.99] * 3 + [-0.92] * 5 + [2.99] * 4 + [-0.92] * 5], 5, 1000, 0),
            ("RevA_R2_cancel", [[0.0001, 0, 0, 0, 0, 0.0001, 0, 0, 0, -16.9002], [1.6901] * 2 + [1.69] * 8], 5, 1000, 0),
            ("RevA_R2_const", [[0.0] * 16 + [-1.0]], 5, 1000, 1),
            (
                "RevB_R2_cancel",
                [
                    [500, 500, 499.99, 500.01, 500, 500, 500, -1000, -1000, -1500],
                    [500, 500, 499.99, 500.01, 500, 499.99, 500, 500, 500, 500.01],
                ],
                5,
                1000,
                0,
            ),
            ("RevB_R3_micro", [[2500.0] * 5 + [2500.000001] * 2 + [-5833.333334] * 3, [2500.0] * 8 + [2500.000001] * 2], 5, 1000, 0),
            ("RevA_R3_cent", [[0.0] * 5 + [g - 0.09] * 4 + [-0.90], [0.09] * 8 + [g] * 2], 5, 1000, 0),
            ("constant_resample_reg", [[0.0] * 17 + [1.0, 1.0, 1.0]], 5, 1000, 0),
        ]
        for name, arms, blen, reps, seed in cases:
            with self.subTest(case=name):
                ref = _frozen_head_romano_wolf_maxt(arms, block_len=blen, replicates=reps, seed=seed)
                got_rw = stats.romano_wolf_maxt_pvalues(arms, block_len=blen, replicates=reps, seed=seed)
                got_joint = stats.circular_block_joint_inference(arms, block_len=blen, replicates=reps, seed=seed)
                self.assertEqual(got_rw, ref)
                self.assertEqual(got_joint["maxt_p"], ref)
                # Independently verify each arm's marginal raw_p against single-arm frozen HEAD reference.
                exp_raw = [
                    _frozen_head_romano_wolf_maxt([arm], block_len=blen, replicates=reps, seed=seed)[0]
                    for arm in arms
                ]
                self.assertEqual(got_joint["raw_p"], exp_raw)
                bh_ref = stats.benjamini_hochberg(exp_raw, q=0.05)
                self.assertEqual(got_joint["bh_q"], [float(r["q_adjusted"]) for r in bh_ref])
                self.assertEqual(got_joint["bh_passed"], [bool(r["passed"]) for r in bh_ref])

        # Identical arms produce tied raw p-values handled identically to benjamini_hochberg.
        arm = [0.5, -0.1, 0.4, 0.2, 0.6, -0.2, 0.3, 0.5, 0.1, 0.4, 0.3, -0.1, 0.5, 0.2]
        tied = stats.circular_block_joint_inference([arm, list(arm)], block_len=3, replicates=200, seed=4)
        self.assertEqual(tied["raw_p"][0], tied["raw_p"][1])
        self.assertEqual(tied["bh_q"][0], tied["bh_q"][1])
        self.assertEqual(tied["maxt_p"][0], tied["maxt_p"][1])

    def test_per_arm_marginal_collapse_rejected_and_study_index_enforced(self) -> None:
        collapsed_arm = [0.0, 0.0, 0.0, 0.0, 1.25] * 4
        normal_arm = [1.0, -1.0] * 10
        # Legacy maxT preserves established joint-only behavior.
        rw = stats.romano_wolf_maxt_pvalues([collapsed_arm, normal_arm], block_len=5, replicates=200, seed=0)
        self.assertEqual(len(rw), 2)
        # Joint inference rejects collapsed marginal arm before publishing raw_p or BH.
        with self.assertRaisesRegex(ValueError, "Collapsed zero-variance marginal"):
            stats.circular_block_joint_inference([collapsed_arm, normal_arm], block_len=5, replicates=200, seed=0)

        # study_index_s = 10 requires 1,100 draws (rejects 1,000, accepts 1,100).
        good = [0.4 + 0.05 * ((i % 3) - 1) for i in range(20)]
        with self.assertRaisesRegex(ValueError, "under-powered"):
            stats.circular_block_joint_inference([good], block_len=5, replicates=1000, seed=0, study_index_s=10)
        res = stats.circular_block_joint_inference([good], block_len=5, replicates=1100, seed=0, study_index_s=10)
        self.assertEqual(res["study_index_s"], 10)
        thr10 = stats.alpha_spending_threshold(10)
        self.assertAlmostEqual(res["alpha_spending_threshold"], thr10)
        self.assertEqual(res["passes_alpha_spending"], [p <= thr10 for p in res["maxt_p"]])
        self.assertEqual(res["passes_alpha_spending"], [True])
        # Verify negative spending decision on a zero-mean noisy arm.
        weak = [(-1.0) ** i for i in range(20)]
        res_weak = stats.circular_block_joint_inference([weak], block_len=5, replicates=1100, seed=0, study_index_s=10)
        self.assertEqual(res_weak["passes_alpha_spending"], [False])


class CampaignLedgerCoolingAndPromotionTests(unittest.TestCase):
    @mock.patch.object(preflight, "verify_assignment", autospec=True)
    def test_failed_assignment_retries_and_ledger_write_failure(self, verify) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            cl = ledger.CampaignLedger(root / "dev_trials.jsonl")
            reservation = dict(
                trial_id="retry", pack_id="scout", pack_dir=_make_hypothesis_pack(root / "scout"),
                family="weather_emos", mechanism_key="mech_retry", venue="kalshi", asset_class="weather",
                aum_tier="tier0", params={"k": 1}, literature_refs=["EMOS"], hypothesis_summary="Retry",
            )
            paths = {"batch_dir": root / "example", "assignment": root / "assignment.json"}
            for missing in paths:
                with self.assertRaisesRegex(TypeError, missing):
                    cl.reserve(**reservation, **{k: v for k, v in paths.items() if k != missing})
            verify.assert_not_called()

            verify.return_value = preflight.AssignmentResult(
                reasons=("MISSING_MANIFEST", "INSUFFICIENT_COVERAGE"), exit_code=1,
            )
            with mock.patch.object(cl.ledger, "locked_append", side_effect=OSError("write failed")):
                with self.assertRaisesRegex(OSError, "write failed"):
                    cl.reserve(**reservation, **paths)
            self.assertEqual(cl.ledger.read_all(), [])

            for attempt in (1, 2):
                with self.assertRaises(preflight.AssignmentBlocked) as blocked:
                    cl.reserve(**reservation, **paths)
                records = cl.ledger.read_all()
                self.assertEqual([r["event"] for r in records], ["PREFLIGHT_BLOCKED"] * attempt)
                self.assertEqual(records[-1], blocked.exception.record)
                payload = records[-1]["payload"]
                self.assertEqual(payload["verdict"], "BLOCKED_DATA")
                self.assertEqual(payload["failure_tags"], ["blocked_data"])
                self.assertNotIn("assigned_study_index_s", payload)
            self.assertEqual(cl.ledger.open_trial_ids(), [])
            verify.return_value = APPROVED
            record = cl.reserve(**reservation, **paths)
            self.assertEqual(record["event"], "PRE_REGISTERED")
            self.assertEqual(record["payload"]["assigned_study_index_s"], 1)
            self.assertEqual(record["payload"]["fingerprint"], payload["fingerprint"])
            for key in ("batch_id", "preflight_sha256", "assignment_sha256"):
                self.assertEqual(record["payload"][key], getattr(APPROVED, key))
            for key in ("params", "literature_refs"):
                self.assertEqual(record["payload"][key], reservation[key])
            self.assertTrue(cl.ledger.verify_chain()[0])

    @mock.patch.object(preflight, "verify_assignment", autospec=True, return_value=APPROVED)
    def test_prescreen_promotion_cross_worktree_identity_and_legacy_pathless(self, verify) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            lp = root / "dev_trials.jsonl"
            cl = ledger.CampaignLedger(lp)

            pack_a = _make_hypothesis_pack(root / "treeA" / "research" / "packs" / "emos_same", tag="A", lock=False)
            pack_b = _make_hypothesis_pack(root / "treeB" / "research" / "packs" / "emos_same", tag="B", lock=True)
            pack_other = _make_hypothesis_pack(root / "treeA" / "research" / "packs" / "emos_other", tag="C", lock=True)

            # Reserve hypothesis-only scout in treeA.
            r1 = cl.reserve(
                batch_dir=root / "example", assignment=root / "assignment.json",
                trial_id="scout_a",
                pack_id="emos_same",
                mechanism_key="mech_a",
                family="weather_emos",
                venue="kalshi",
                asset_class="weather",
                aum_tier="tier0",
                params={"k": 1},
                hypothesis_summary="Scout A",
                literature_refs=[],
                pack_dir=pack_a,
                provenance="paper",
                screen_stage="tier0_prescreen",
            )
            self.assertEqual(r1["payload"]["assigned_study_index_s"], 1)
            self.assertEqual(r1["payload"]["pack_dir"], str(pack_a.resolve()))
            verify.assert_called_once_with(
                root / "example", root / "assignment.json", trial_id="scout_a", pack_id="emos_same",
                venue="kalshi", screen_stage="tier0_prescreen",
            )

            # Concurrent reservation in treeB with SAME basename but distinct mechanism/params.
            r2 = cl.reserve(
                batch_dir=root / "example", assignment=root / "assignment.json",
                trial_id="full_b",
                pack_id="emos_same",
                mechanism_key="mech_b",
                family="weather_emos",
                venue="kalshi",
                asset_class="weather",
                aum_tier="tier0",
                params={"k": 2},
                hypothesis_summary="Full B",
                literature_refs=[],
                pack_dir=pack_b,
                provenance="structural_lead",
                screen_stage="full_pack",
            )
            self.assertEqual(r2["payload"]["assigned_study_index_s"], 2)
            verify.assert_called_with(
                root / "example", root / "assignment.json", trial_id="full_b", pack_id="emos_same",
                venue="kalshi", screen_stage="full_pack",
            )

            # Scout cannot close as SURVIVED_DEV without promotion + pack_dir.
            with self.assertRaisesRegex(ValueError, "full_pack"):
                cl.complete(trial_id="scout_a", verdict="SURVIVED_DEV", dev_metrics={})

            # Even a full_pack reservation cannot downgrade to screen_stage="tier0_prescreen" on SURVIVED_DEV!
            with self.assertRaisesRegex(ValueError, "full_pack"):
                cl.complete(
                    trial_id="full_b",
                    verdict="SURVIVED_DEV",
                    dev_metrics={},
                    screen_stage="tier0_prescreen",
                )

            # Scout rejects differently named locked pack.
            with self.assertRaisesRegex(ValueError, "does not match reserved pack_dir"):
                cl.complete(
                    trial_id="scout_a",
                    verdict="SURVIVED_DEV",
                    dev_metrics={},
                    screen_stage="full_pack",
                    pack_dir=pack_other,
                )

            # Scout rejects identically named locked pack in treeB!
            with self.assertRaisesRegex(ValueError, "does not match reserved pack_dir"):
                cl.complete(
                    trial_id="scout_a",
                    verdict="SURVIVED_DEV",
                    dev_metrics={},
                    screen_stage="full_pack",
                    pack_dir=pack_b,
                )

            # Lock pack_a properly -> promotion succeeds and binds verified digest.
            _make_hypothesis_pack(pack_a, tag="A", lock=True)
            c1 = cl.complete(
                trial_id="scout_a",
                verdict="SURVIVED_DEV",
                dev_metrics={"sharpe_ann": 2.1},
                screen_stage="full_pack",
                pack_dir=pack_a,
                wall_seconds=12.5,
                tokens_used=50000,
            )
            self.assertTrue(c1["payload"]["registration_verified"])
            self.assertEqual(len(c1["payload"]["registration_sha256"]), 64)

            # Legacy pathless reservation (manually appended without pack_dir):
            # rejects supplied pack_dir verification, preserves unverified completion when omitted.
            cl.ledger.append(
                "PRE_REGISTERED",
                {
                    "trial_id": "legacy_open",
                    "pack_id": "emos_same",
                    "mechanism_key": "legacy_mech",
                    "family": "weather_emos",
                    "venue": "kalshi",
                    "asset_class": "weather",
                    "aum_tier": "tier0",
                    "fingerprint": "legacy-non-hashed-fp",
                    "params": {"k": 9},
                    "hypothesis_summary": "Legacy open",
                    "literature_refs": [],
                },
            )
            # Canonicalized legacy fingerprint duplicate is rejected even though stored fp was non-hashed!
            pack_dup = _make_hypothesis_pack(root / "treeA" / "research" / "packs" / "dup_leg", tag="D")
            with self.assertRaisesRegex(ValueError, "Duplicate mechanism/param fingerprint"):
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id="dup_of_legacy",
                    pack_id="dup_leg",
                    mechanism_key="legacy_mech",
                    family="weather_emos",
                    venue="kalshi",
                    asset_class="weather",
                    aum_tier="tier0",
                    params={"k": 9},
                    hypothesis_summary="Dup",
                    literature_refs=[],
                    pack_dir=pack_dup,
                )
            with self.assertRaisesRegex(ValueError, "Legacy reservation .* lacks recorded pack_dir"):
                cl.complete(
                    trial_id="legacy_open",
                    verdict="SURVIVED_DEV",
                    dev_metrics={},
                    pack_dir=pack_b,
                )
            c_leg = cl.complete(trial_id="legacy_open", verdict="SURVIVED_DEV", dev_metrics={})
            self.assertFalse(c_leg["payload"].get("registration_verified", False))
            self.assertEqual(c_leg["payload"]["registration_sha256"], "")

    @mock.patch.object(preflight, "verify_assignment", autospec=True, return_value=APPROVED)
    def test_persistent_latched_hard_cooling_concurrent_survivor_all_cooled_and_unlock(self, verify) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            lp = root / "dev_trials.jsonl"
            cfg = copy.deepcopy(ledger.load_aum_config())
            # Narrow tier0 to 2 families so we can test all_active_cooled cleanly.
            cfg["tiers"][0]["authorized_families"] = ["crypto_15m_maker", "weather_emos"]
            cl = ledger.CampaignLedger(lp, aum_config=cfg)

            # Reserve one early concurrent trial on crypto_15m_maker that will close SURVIVED_DEV AFTER cooling.
            p_conc = _make_hypothesis_pack(root / "packs" / "p_conc", tag="conc")
            cl.reserve(
                batch_dir=root / "example", assignment=root / "assignment.json",
                trial_id="conc_surv",
                pack_id="p_conc",
                mechanism_key="conc_mech",
                family="crypto_15m_maker",
                venue="kalshi",
                asset_class="crypto",
                aum_tier="tier0",
                params={"c": 0},
                hypothesis_summary="Concurrent survivor",
                literature_refs=[],
                pack_dir=p_conc,
            )

            # 10 consecutive scientific failures latch hard cooling.
            for i in range(10):
                p = _make_hypothesis_pack(root / "packs" / f"ck_{i}", tag=f"ck{i}")
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id=f"ck_{i}",
                    pack_id=f"ck_{i}",
                    mechanism_key=f"m_ck_{i}",
                    family="crypto_15m_maker",
                    venue="kalshi",
                    asset_class="crypto",
                    aum_tier="tier0",
                    params={"i": i},
                    hypothesis_summary=f"Kill {i}",
                    literature_refs=[],
                    pack_dir=p,
                )
                cl.complete(trial_id=f"ck_{i}", verdict="KILLED_MARKOUT", dev_metrics={})

            # 11th reservation is rejected fail-closed inside reserve().
            p11 = _make_hypothesis_pack(root / "packs" / "ck_10", tag="ck10")
            with self.assertRaisesRegex(ValueError, "auto-cooled"):
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id="ck_10",
                    pack_id="ck_10",
                    mechanism_key="m_ck_10",
                    family="crypto_15m_maker",
                    venue="kalshi",
                    asset_class="crypto",
                    aum_tier="tier0",
                    params={"i": 10},
                    hypothesis_summary="Blocked by cooling",
                    literature_refs=[],
                    pack_dir=p11,
                )

            # Late-closing concurrent SURVIVED_DEV does NOT un-cool the latched family!
            cl.complete(trial_id="conc_surv", verdict="SURVIVED_DEV", dev_metrics={"sharpe_ann": 1.5})
            with self.assertRaisesRegex(ValueError, "auto-cooled"):
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id="ck_10_after_conc",
                    pack_id="ck_10",
                    mechanism_key="m_ck_10",
                    family="crypto_15m_maker",
                    venue="kalshi",
                    asset_class="crypto",
                    aum_tier="tier0",
                    params={"i": 10},
                    hypothesis_summary="Still cooled",
                    literature_refs=[],
                    pack_dir=p11,
                )

            # Cool the second authorized family too -> all_active_cooled = True, allocatable_exploration_slots = 0.
            for i in range(10):
                p = _make_hypothesis_pack(root / "packs" / f"wk_{i}", tag=f"wk{i}")
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id=f"wk_{i}",
                    pack_id=f"wk_{i}",
                    mechanism_key=f"m_wk_{i}",
                    family="weather_emos",
                    venue="kalshi",
                    asset_class="weather",
                    aum_tier="tier0",
                    params={"i": i},
                    hypothesis_summary=f"WKill {i}",
                    literature_refs=[],
                    pack_dir=p,
                )
                cl.complete(trial_id=f"wk_{i}", verdict="NULL", dev_metrics={})

            summ = cl.summarize(worker_count=10)
            self.assertTrue(summ["all_active_cooled"])
            self.assertEqual(summ["allocatable_exploration_slots"], 0)
            self.assertEqual(summ["protected_exploration_slots"], 2)
            by_fam = {f["family"]: f for f in summ["frontier"]}
            self.assertEqual(by_fam["crypto_15m_maker"]["voi_score"], 0.0)
            self.assertEqual(by_fam["crypto_15m_maker"]["allocation_bucket"], "AUTO_COOLED_0PCT")
            self.assertEqual(by_fam["crypto_15m_maker"]["study_index_s"], 11)

            # Explicit FAMILY_UNLOCKED (positional signature check!) clears cooling while preserving study_index_s!
            cl.record_family_unlock(
                "crypto_15m_maker",
                "new_dataset",
                "Added full native L2 depth stream",
                ref_id="unlock-1",
            )
            summ2 = cl.summarize(worker_count=10)
            self.assertFalse(summ2["all_active_cooled"])
            self.assertEqual(summ2["allocatable_exploration_slots"], 2)
            by_fam2 = {f["family"]: f for f in summ2["frontier"]}
            self.assertFalse(by_fam2["crypto_15m_maker"]["auto_cooled"])
            self.assertEqual(by_fam2["crypto_15m_maker"]["consecutive_nulls"], 0)
            self.assertEqual(by_fam2["crypto_15m_maker"]["study_index_s"], 11)

            r_after = cl.reserve(
                batch_dir=root / "example", assignment=root / "assignment.json",
                trial_id="ck_11_unlocked",
                pack_id="ck_10",
                mechanism_key="m_ck_11",
                family="crypto_15m_maker",
                venue="kalshi",
                asset_class="crypto",
                aum_tier="tier0",
                params={"i": 11},
                hypothesis_summary="Unlocked reservation",
                literature_refs=[],
                pack_dir=p11,
            )
            self.assertEqual(r_after["payload"]["assigned_study_index_s"], 22)


class ScorecardAndExamBrakeTests(unittest.TestCase):
    @mock.patch.object(preflight, "verify_assignment", autospec=True, return_value=APPROVED)
    def test_scorecard_edge_cases_preflight_retries_tag_separation_and_queues(self, verify) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            lp = root / "dev_trials.jsonl"
            cl = ledger.CampaignLedger(lp)

            # 1. Empty ledger: every zero-denominator ratio is None (JSON null, Markdown n/a), counts 0.
            sc_empty = recursive.build_yield_scorecard(lp)
            ov = sc_empty["overall"]
            for key in (
                "f0_to_f1_hygiene",
                "f1_to_f2_prescreen_filter_rate",
                "f2_to_f3_stage1_yield_per_100",
                "yield_per_10m_tokens",
                "token_coverage_ratio",
                "wall_coverage_ratio",
                "wasted_compute_ratio",
            ):
                self.assertIsNone(ov[key], key)
            self.assertIn('"f0_to_f1_hygiene": null', json.dumps(sc_empty))
            md_empty = recursive.render_scorecard_markdown(sc_empty)
            self.assertIn("| n/a | n/a |", md_empty)

            # 2. Five PREFLIGHT_BLOCKED retries on SAME trial_id count as 5 closed operational attempts,
            #    trigger operational_block_alerts, and NEVER enter forced_mutations_due!
            for idx in range(5):
                cl.record_preflight_block(
                    trial_id="retry_same_id",
                    pack_id="p_retry",
                    mechanism_key="m_retry",
                    family="weather_emos",
                    venue="kalshi",
                    asset_class="weather",
                    aum_tier="tier0",
                    params={"p": 1},
                    block_reason=f"Missing data attempt {idx}",
                    verdict="BLOCKED_DATA",
                    wall_seconds=1.0,
                    tokens_used=0,
                )
            sc_blk = recursive.build_yield_scorecard(lp)
            self.assertEqual(sc_blk["overall"]["total_closed_attempts"], 5)
            self.assertEqual(sc_blk["overall"]["blocked_attempts"], 5)
            self.assertEqual(sc_blk["overall"]["scientific_trials"], 0)
            self.assertEqual(sc_blk["overall"]["f0_to_f1_hygiene"], 0.0)
            self.assertIsNone(sc_blk["overall"]["f2_to_f3_stage1_yield_per_100"])
            self.assertIsNone(sc_blk["overall"]["yield_per_10m_tokens"])
            self.assertEqual(sc_blk["forced_mutations_due"], [])
            self.assertEqual(len(sc_blk["operational_block_alerts"]), 1)
            self.assertEqual(sc_blk["operational_block_alerts"][0]["failure_tag"], "blocked_data")

            # Explicit empty [] tags on record_preflight_block stay empty (do not fall back to default).
            cl.record_preflight_block(
                trial_id="retry_empty_tags",
                pack_id="p_retry2",
                mechanism_key="m_retry2",
                family="weather_emos",
                venue="kalshi",
                asset_class="weather",
                aum_tier="tier0",
                params={"p": 2},
                block_reason="Explicit empty tags",
                verdict="BLOCKED_POWER",
                failure_tags=[],
            )
            sc_blk2 = recursive.build_yield_scorecard(lp)
            self.assertEqual(sc_blk2["operational_block_counts"].get("blocked_power", 0), 0)

            # 3. Cross-category tags & near_miss misuse rejected fail-closed.
            p_retry = _make_hypothesis_pack(root / "packs" / "p_retry", tag="retry")
            cl.reserve(
                batch_dir=root / "example", assignment=root / "assignment.json",
                trial_id="retry_same_id",
                pack_id="p_retry",
                mechanism_key="m_retry",
                family="weather_emos",
                venue="kalshi",
                asset_class="weather",
                aum_tier="tier0",
                params={"p": 1},
                hypothesis_summary="Now data exists",
                literature_refs=[],
                pack_dir=p_retry,
                screen_stage="tier0_prescreen",
            )
            with self.assertRaisesRegex(ValueError, "OPERATIONAL_BLOCK_TAGS"):
                cl.complete(trial_id="retry_same_id", verdict="BLOCKED_POWER", dev_metrics={}, failure_tags=["low_power"])
            with self.assertRaisesRegex(ValueError, "SCIENTIFIC_FAILURE_TAGS"):
                cl.complete(trial_id="retry_same_id", verdict="KILLED_FEES", dev_metrics={}, failure_tags=["blocked_data"])
            with self.assertRaisesRegex(ValueError, "near_miss"):
                cl.complete(trial_id="retry_same_id", verdict="BLOCKED_DATA", dev_metrics={}, near_miss=True)

            # Duplicate failure tags on one attempt deduplicate to count once; zero-token prescreen yields None token yield.
            cl.complete(
                trial_id="retry_same_id",
                verdict="KILLED_FEES",
                dev_metrics={},
                failure_tags=["fee_death", "fee_death"],
                tokens_used=0,
                wall_seconds=0.5,
                near_miss=True,
            )
            sc_ps = recursive.build_yield_scorecard(lp)
            self.assertEqual(sc_ps["overall"]["scientific_trials"], 1)
            self.assertEqual(sc_ps["overall"]["blocked_attempts"], 6)
            self.assertEqual(sc_ps["overall"]["prescreen_kills"], 1)
            self.assertEqual(sc_ps["scientific_failure_counts"]["fee_death"], 1)
            self.assertIsNone(sc_ps["overall"]["yield_per_10m_tokens"])
            self.assertEqual(len(sc_ps["near_miss_autopsies_due"]), 1)

            # Record autopsy (positional args check!) -> clears near_miss_autopsies_due.
            cl.record_autopsy_completed("retry_same_id", "Fee drag autopsy complete")
            self.assertEqual(recursive.build_yield_scorecard(lp)["near_miss_autopsies_due"], [])

            # 4. Legacy alias events (SURVIVED_DEV, DEV_COMPLETE before COMPLETED) + extra historical family
            #    + untagged SURVIVED_DEV contributing () failure tags + metered cohort token yield!
            cl.ledger.append(
                "PRE_REGISTERED",
                {
                    "trial_id": "leg_alias_surv",
                    "pack_id": "p_leg_alias",
                    "mechanism_key": "leg_alias",
                    "family": "crypto_spot_statarb",
                    "venue": "cryptocom",
                    "asset_class": "crypto",
                    "aum_tier": "tier0",
                    "fingerprint": "legacy_fp_raw",
                    "params": {},
                    "hypothesis_summary": "Legacy extra family",
                    "literature_refs": [],
                },
            )
            cl.ledger.append("SURVIVED_DEV", {"trial_id": "leg_alias_surv", "verdict": "SURVIVED_DEV"})
            cl.ledger.append("DEV_COMPLETE", {"trial_id": "leg_alias_surv", "verdict": "SURVIVED_DEV"})
            cl.ledger.append("COMPLETED", {"trial_id": "leg_alias_surv", "verdict": "SURVIVED_DEV", "dev_metrics": {}})

            # Trigger 4 more fee_death kills (total 5) -> forced_mutations_due fires, then resets after PIPELINE_MUTATION.
            for idx in range(4):
                pk = _make_hypothesis_pack(root / "packs" / f"fd_{idx}", tag=f"fd{idx}")
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id=f"fd_{idx}",
                    pack_id=f"fd_{idx}",
                    mechanism_key=f"m_fd_{idx}",
                    family="metals_fix_15m",
                    venue="kalshi",
                    asset_class="metals",
                    aum_tier="tier0",
                    params={"idx": idx},
                    hypothesis_summary="Fee kill",
                    literature_refs=[],
                    pack_dir=pk,
                )
                cl.complete(
                    trial_id=f"fd_{idx}",
                    verdict="KILLED_FEES",
                    dev_metrics={},
                    tokens_used=100_000,
                    wall_seconds=10.0,
                )

            # One operational block BEFORE ok_metered and one AFTER so window=1 vs window=6 have distinct operational counts!
            cl.record_preflight_block(
                trial_id="roll_pf_blk",
                pack_id="p_rpf",
                mechanism_key="m_rpf",
                family="metals_fix_15m",
                venue="kalshi",
                asset_class="metals",
                aum_tier="tier0",
                params={"b": 1},
                block_reason="Intervening preflight block before final survivor",
                verdict="BLOCKED_DATA",
            )

            # One metered survivor + one explicit-empty-tags kill.
            pk_ok = _make_hypothesis_pack(root / "packs" / "ok_metered", tag="okm", lock=True)
            cl.reserve(
                batch_dir=root / "example", assignment=root / "assignment.json",
                trial_id="ok_metered",
                pack_id="ok_metered",
                mechanism_key="m_okm",
                family="weather_emos",
                venue="kalshi",
                asset_class="weather",
                aum_tier="tier0",
                params={"k": 5},
                hypothesis_summary="Metered survivor",
                literature_refs=[],
                pack_dir=pk_ok,
            )
            cl.complete(
                trial_id="ok_metered",
                verdict="SURVIVED_DEV",
                dev_metrics={"sharpe_ann": 2.0},
                tokens_used=600_000,
                wall_seconds=20.0,
                pack_dir=pk_ok,
            )

            sc_mid = recursive.build_yield_scorecard(lp)
            self.assertEqual(sc_mid["extra_historical_families"]["families"], ["crypto_spot_statarb"])
            self.assertEqual(sc_mid["extra_historical_families"]["survived_trials"], 1)
            # Metered cohort: 1 metered survivor (ok_metered) out of 1,000,000 metered tokens -> 10.0 per 10M tokens
            # (unmetered leg_alias_surv is NOT counted in metered numerator!).
            self.assertEqual(sc_mid["overall"]["metered_token_survivors"], 1)
            self.assertEqual(sc_mid["overall"]["metered_tokens_total"], 1_000_000)
            self.assertAlmostEqual(sc_mid["overall"]["yield_per_10m_tokens"], 10.0)
            self.assertEqual([m["failure_tag"] for m in sc_mid["forced_mutations_due"]], ["fee_death"])

            cl.record_pipeline_mutation(
                "fee_death",
                "tier0_prescreen_guard",
                "Added 2x fee prescreen hurdle",
            )
            self.assertEqual(recursive.build_yield_scorecard(lp)["forced_mutations_due"], [])

            # Rolling breakdown test across window=1 vs window=6 (intervening preflight block + trailing reserved block).
            pk_rb = _make_hypothesis_pack(root / "packs" / "p_res_blk", tag="rb")
            cl.reserve(
                batch_dir=root / "example", assignment=root / "assignment.json",
                trial_id="roll_res_blk",
                pack_id="p_res_blk",
                mechanism_key="m_rb",
                family="metals_fix_15m",
                venue="kalshi",
                asset_class="metals",
                aum_tier="tier0",
                params={"b": 2},
                hypothesis_summary="Trailing reserved block in rolling window",
                literature_refs=[],
                pack_dir=pk_rb,
            )
            cl.complete(trial_id="roll_res_blk", verdict="BLOCKED_INFRA", dev_metrics={})

            sc_w1 = recursive.build_yield_scorecard(lp, window=1)
            sc_w6 = recursive.build_yield_scorecard(lp, window=6)
            w1_fams = {f["family"]: f["scientific_trials"] for f in sc_w1["rolling"]["by_family"]}
            w6_fams = {f["family"]: f["scientific_trials"] for f in sc_w6["rolling"]["by_family"]}
            self.assertEqual(w1_fams["weather_emos"], 1)
            self.assertEqual(w1_fams["metals_fix_15m"], 0)
            self.assertEqual(w6_fams["metals_fix_15m"], 4)
            self.assertEqual(sc_w1["rolling"]["blocked_attempts"], 1)
            self.assertEqual(sc_w1["rolling"]["operational_block_counts"], {"blocked_infra": 1})
            self.assertEqual(sc_w6["rolling"]["blocked_attempts"], 2)
            self.assertEqual(sc_w6["rolling"]["operational_block_counts"], {"blocked_data": 1, "blocked_infra": 1})
            self.assertEqual(sc_w1["rolling"]["scientific_failure_counts"], {})
            self.assertEqual(sc_w6["rolling"]["scientific_failure_counts"]["fee_death"], 4)
            self.assertEqual(sc_w6["rolling"]["scientific_since_last_mutation"], {})
            self.assertEqual(sc_w6["rolling"]["extra_historical_families"]["families"], ["crypto_spot_statarb"])
            self.assertNotEqual(sc_w1["rolling"]["by_provenance"], sc_w6["rolling"]["by_provenance"])

            # Push to 20 scientific trials -> retrospective_due True, then reset after RETROSPECTIVE_COMPLETED.
            for idx in range(13):
                fam = "intra_venue_structural_arb" if idx < 7 else "weather_emos"
                pk = _make_hypothesis_pack(root / "packs" / f"ret_{idx}", tag=f"ret{idx}")
                cl.reserve(
                    batch_dir=root / "example", assignment=root / "assignment.json",
                    trial_id=f"ret_{idx}",
                    pack_id=f"ret_{idx}",
                    mechanism_key=f"m_ret_{idx}",
                    family=fam,
                    venue="kalshi",
                    asset_class="weather",
                    aum_tier="tier0",
                    params={"idx": idx},
                    hypothesis_summary="Retro test",
                    literature_refs=[],
                    pack_dir=pk,
                )
                cl.complete(trial_id=f"ret_{idx}", verdict="NULL", dev_metrics={}, failure_tags=[])
            sc_20 = recursive.build_yield_scorecard(lp)
            self.assertEqual(sc_20["overall"]["scientific_trials"], 20)
            self.assertEqual(sc_20["scientific_failure_counts"].get("null_edge", 0), 0)
            self.assertTrue(sc_20["retrospective_due"])
            # Dynamic cadence label check (custom cadence=1 renders "1-study", not hardcoded "20-study").
            cfg1 = copy.deepcopy(ledger.load_aum_config())
            cfg1["recursive_loop"]["retrospective_cadence"] = 1
            brief_c1 = ledger.CampaignLedger(lp, aum_config=cfg1).render_frontier_brief()
            self.assertIn("1-study pipeline retrospective due", brief_c1)
            cl.record_retrospective("20-study review completed", proposals=["Upgrade prescreen"])
            self.assertFalse(recursive.build_yield_scorecard(lp)["retrospective_due"])

    @mock.patch.object(preflight, "verify_assignment", autospec=True, return_value=APPROVED)
    def test_exam_brake_isolation_allowlist_grading_and_zero_leak_invariance(self, verify) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            fake_repo = root / "repo"
            fake_repo.mkdir()
            ext_dir = root / "lead_external"
            ext_dir.mkdir()

            dev_lp = fake_repo / "dev_trials.jsonl"
            exam_lp = ext_dir / "exam_ledger.jsonl"
            cl = ledger.CampaignLedger(dev_lp)
            etl = evidence.TrialLedger(exam_lp)

            # 1. Worker sandbox env denials BEFORE opening files.
            old_stage = os.environ.get("PM_HARNESS_STAGE")
            old_batch = os.environ.get("PM_MARKET_DATA_BATCH")
            try:
                os.environ["PM_HARNESS_STAGE"] = "dev_train"
                with self.assertRaises(PermissionError):
                    recursive.evaluate_lead_overfit_brake(dev_lp, exam_lp, repo_root=fake_repo)
                os.environ.pop("PM_HARNESS_STAGE", None)
                os.environ["PM_MARKET_DATA_BATCH"] = "/tmp/fake_batch"
                with self.assertRaises(PermissionError):
                    recursive.evaluate_lead_overfit_brake(dev_lp, exam_lp, repo_root=fake_repo)
            finally:
                if old_stage is None:
                    os.environ.pop("PM_HARNESS_STAGE", None)
                else:
                    os.environ["PM_HARNESS_STAGE"] = old_stage
                if old_batch is None:
                    os.environ.pop("PM_MARKET_DATA_BATCH", None)
                else:
                    os.environ["PM_MARKET_DATA_BATCH"] = old_batch

            # 2. Path isolation: exam ledger inside repo_root (direct or symlink) or same file as dev_lp rejected.
            inside_exam = fake_repo / "exam_inside.jsonl"
            inside_exam.write_text("", encoding="utf-8")
            with self.assertRaises(PermissionError):
                recursive.evaluate_lead_overfit_brake(dev_lp, inside_exam, repo_root=fake_repo)
            sym_exam = ext_dir / "sym_to_repo.jsonl"
            sym_exam.symlink_to(inside_exam)
            with self.assertRaises(PermissionError):
                recursive.evaluate_lead_overfit_brake(dev_lp, sym_exam, repo_root=fake_repo)
            with self.assertRaises(PermissionError):
                recursive.evaluate_lead_overfit_brake(dev_lp, dev_lp, repo_root=fake_repo)

            # 3. Empty & ungraded-only exam ledgers -> INSUFFICIENT_SAMPLE, None / null / n/a rates, 0 counts.
            rep_empty = recursive.evaluate_lead_overfit_brake(dev_lp, exam_lp, repo_root=fake_repo)
            self.assertEqual(rep_empty["status"], "INSUFFICIENT_SAMPLE")
            self.assertEqual(rep_empty["exam_graded_total"], 0)
            self.assertIsNone(rep_empty["dev_reported_survivor_rate"])
            self.assertIsNone(rep_empty["overall_conversion_rate"])
            self.assertIsNone(rep_empty["rolling_conversion_rate"])
            self.assertIn('"overall_conversion_rate": null', json.dumps(rep_empty))
            self.assertIn("| n/a |", recursive.render_exam_brake_markdown(rep_empty))

            # Ungraded EXAM_COMPLETE only (never counted as PASS!).
            for idx in range(4):
                etl.append("EXAM_START", {"trial_id": f"ug_{idx}"})
                etl.append("EXAM_COMPLETE", {"trial_id": f"ug_{idx}"})
            rep_ug = recursive.evaluate_lead_overfit_brake(dev_lp, exam_lp, repo_root=fake_repo)
            self.assertEqual(rep_ug["exam_graded_total"], 0)
            self.assertEqual(rep_ug["exam_ungraded_complete_total"], 4)
            self.assertIsNone(rep_ug["overall_conversion_rate"])
            self.assertEqual(rep_ug["status"], "INSUFFICIENT_SAMPLE")

            # 4. Mixed-ledger rejection in BOTH directions (including EXAM_FAIL in dev, PREFLIGHT_BLOCKED & COMPLETED in exam,
            #    AND refusing all 4 dev writers from contaminating an exam ledger while leaving bytes unchanged!).
            mixed_dev = fake_repo / "mixed_dev.jsonl"
            evidence.TrialLedger(mixed_dev).append("EXAM_START", {"trial_id": "leak_1"})
            with self.assertRaises(PermissionError):
                recursive.evaluate_lead_overfit_brake(mixed_dev, exam_lp, repo_root=fake_repo)
            with self.assertRaises(PermissionError):
                ledger.CampaignLedger(mixed_dev).summarize()

            mixed_dev_fail = fake_repo / "mixed_dev_exam_fail.jsonl"
            evidence.TrialLedger(mixed_dev_fail).append("EXAM_FAIL", {"trial_id": "leak_2"})
            with self.assertRaises(PermissionError):
                ledger.CampaignLedger(mixed_dev_fail).reduce_history()

            exam_bytes_guard = exam_lp.read_bytes()
            exam_cl = ledger.CampaignLedger(exam_lp)
            with self.assertRaises(PermissionError):
                exam_cl.record_preflight_block(
                    trial_id="bad_blk", pack_id="p", mechanism_key="m", family="weather_emos",
                    venue="kalshi", asset_class="weather", aum_tier="tier0", params={}, block_reason="err",
                )
            with self.assertRaises(PermissionError):
                exam_cl.record_family_unlock("weather_emos", "new_dataset", "reason")
            with self.assertRaises(PermissionError):
                exam_cl.record_pipeline_mutation("fee_death", "priors_rule", "summary")
            with self.assertRaises(PermissionError):
                exam_cl.record_retrospective("summary")
            self.assertEqual(exam_lp.read_bytes(), exam_bytes_guard)

            for bad_ev, bad_name in (
                ("PREFLIGHT_BLOCKED", "mixed_exam_preflight.jsonl"),
                ("COMPLETED", "mixed_exam_completed.jsonl"),
                ("PIPELINE_MUTATION", "mixed_exam_gov.jsonl"),
            ):
                bad_ex = ext_dir / bad_name
                btl = evidence.TrialLedger(bad_ex)
                btl.append("EXAM_START", {"trial_id": "x1"})
                btl.append("EXAM_PASS", {"trial_id": "x1"})
                btl.append(bad_ev, {"trial_id": "x2"})
                with self.assertRaises(PermissionError):
                    recursive.evaluate_lead_overfit_brake(dev_lp, bad_ex, repo_root=fake_repo)

            # 5. Threshold boundaries (4 graded, 0.25, 0.35), chronological reopen override, zero identifying strings,
            #    and byte-identical dev frontier/scorecard when exam outcomes change.
            pk = _make_hypothesis_pack(fake_repo / "packs" / "dev_surv_pack", tag="ds", lock=True)
            cl.reserve(
                batch_dir=root / "example", assignment=root / "assignment.json",
                trial_id="dev_surv_1",
                pack_id="dev_surv_pack",
                mechanism_key="m_ds",
                family="weather_emos",
                venue="kalshi",
                asset_class="weather",
                aum_tier="tier0",
                params={"a": 1},
                hypothesis_summary="Dev survivor",
                literature_refs=[],
                pack_dir=pk,
            )
            cl.complete(trial_id="dev_surv_1", verdict="SURVIVED_DEV", dev_metrics={}, pack_dir=pk)
            frontier_before = cl.render_frontier_brief()
            scorecard_before = json.dumps(recursive.build_yield_scorecard(dev_lp), sort_keys=True)

            # Case A: 0/4 graded -> META_OVERFIT_BRAKE_TRIGGERED (reopened ug_0 transitions UNGRADED -> FAIL).
            ex_a = ext_dir / "exam_a.jsonl"
            ta = evidence.TrialLedger(ex_a)
            ta.append("EXAM_START", {"trial_id": "reopen_1"})
            ta.append("EXAM_PASS", {"trial_id": "reopen_1"})
            ta.append("EXAM_START", {"trial_id": "reopen_1"})
            ta.append("EXAM_FAILED", {"trial_id": "reopen_1"})  # Supersedes earlier PASS!
            for idx in range(3):
                ta.append("EXAM_START", {"trial_id": f"f_{idx}"})
                ta.append("EXAM_FAILED", {"trial_id": f"f_{idx}"})
            ta.append("EXAM_START", {"trial_id": "still_open"})
            rep_a = recursive.evaluate_lead_overfit_brake(dev_lp, ex_a, repo_root=fake_repo)
            self.assertEqual(rep_a["exam_graded_total"], 4)
            self.assertEqual(rep_a["exam_passed_total"], 0)
            self.assertEqual(rep_a["exam_open_total"], 1)
            self.assertEqual(rep_a["overall_conversion_rate"], 0.0)
            self.assertEqual(rep_a["status"], "META_OVERFIT_BRAKE_TRIGGERED")

            # Case B: 1/4 = 0.25 -> WATCH; 2/4 = 0.50 -> HEALTHY; exact 0.35 boundary (7/20 -> HEALTHY).
            ex_b = ext_dir / "exam_b.jsonl"
            tb = evidence.TrialLedger(ex_b)
            for idx, ev in enumerate(["EXAM_PASS", "EXAM_FAILED", "EXAM_FAILED", "EXAM_FAILED"]):
                tb.append("EXAM_START", {"trial_id": f"b_{idx}"})
                tb.append(ev, {"trial_id": f"b_{idx}"})
            rep_b = recursive.evaluate_lead_overfit_brake(dev_lp, ex_b, repo_root=fake_repo)
            self.assertAlmostEqual(rep_b["overall_conversion_rate"], 0.25)
            self.assertEqual(rep_b["status"], "WATCH")

            ex_c = ext_dir / "exam_c.jsonl"
            tc = evidence.TrialLedger(ex_c)
            for idx in range(20):
                tc.append("EXAM_START", {"trial_id": f"c_{idx}"})
                tc.append("EXAM_PASS" if idx < 7 else "EXAM_FAILED", {"trial_id": f"c_{idx}"})
            # Last 5 are all FAIL -> rolling conversion = 0.0 < 0.25 triggers brake even though overall is 0.35!
            rep_c_roll = recursive.evaluate_lead_overfit_brake(dev_lp, ex_c, repo_root=fake_repo)
            self.assertAlmostEqual(rep_c_roll["overall_conversion_rate"], 0.35)
            self.assertEqual(rep_c_roll["rolling_conversion_rate"], 0.0)
            self.assertEqual(rep_c_roll["status"], "META_OVERFIT_BRAKE_TRIGGERED")

            ex_d = ext_dir / "exam_d.jsonl"
            td = evidence.TrialLedger(ex_d)
            # Interleave 7 passes across 20 so overall=0.35 AND rolling(5)=2/5=0.40 -> HEALTHY!
            pass_idxs = {0, 3, 6, 9, 12, 16, 19}
            for idx in range(20):
                td.append("EXAM_START", {"trial_id": f"d_{idx}"})
                td.append("EXAM_PASS" if idx in pass_idxs else "EXAM_FAILED", {"trial_id": f"d_{idx}"})
            rep_d = recursive.evaluate_lead_overfit_brake(dev_lp, ex_d, repo_root=fake_repo)
            self.assertAlmostEqual(rep_d["overall_conversion_rate"], 0.35)
            self.assertAlmostEqual(rep_d["rolling_conversion_rate"], 0.40)
            self.assertEqual(rep_d["status"], "HEALTHY")

            # Assert zero identifying strings (no family, pack_id, trial_id, ticker) in brake outputs.
            blob = json.dumps(rep_d) + "\n" + recursive.render_exam_brake_markdown(rep_d)
            for forbidden in ("weather_emos", "dev_surv_pack", "dev_surv_1", "d_19", "KXHIGH"):
                self.assertNotIn(forbidden, blob)

            # Assert dev outputs are byte-identical regardless of exam outcomes.
            self.assertEqual(cl.render_frontier_brief(), frontier_before)
            self.assertEqual(json.dumps(recursive.build_yield_scorecard(dev_lp), sort_keys=True), scorecard_before)


class EndToEndSubprocessLifecycleTests(unittest.TestCase):
    def test_missing_reservation_arguments_never_write_to_the_ledger(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / "dev_trials.jsonl"
            pack = _make_hypothesis_pack(root / "example_pack")
            base = [
                "reserve", "--ledger", str(path), "--trial-id", "scout", "--pack-id", pack.name,
                "--pack-dir", str(pack), "--family", "weather_emos", "--venue", "kalshi",
                "--asset-class", "weather", "--mechanism-key", "mech_scout", "--hypothesis", "Scout",
            ]
            for stage in ([], ["--screen-stage", "full_pack"], ["--screen-stage", "tier0_prescreen"]):
                for present, absent in (("--batch-dir", "--assignment"), ("--assignment", "--batch-dir")):
                    with self.subTest(stage=stage, absent=absent):
                        proc = _run_cli([*base, *stage, present, str(root / "example")], cwd=root)
                        self.assertEqual(proc.returncode, 2, proc.stderr)
                        self.assertIn(absent, proc.stderr.splitlines()[-1])
                        self.assertFalse(path.exists())

    @mock.patch.object(preflight, "verify_assignment", autospec=True, return_value=APPROVED)
    def test_two_worktree_cli_lifecycle_study_index_10_and_exam_brake(self, verify) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            tree_a = root / "treeA"
            tree_b = root / "treeB"
            tree_a.mkdir()
            tree_b.mkdir()
            shared_ledger = root / "shared_campaign" / "dev_trials.jsonl"
            exam_ledger = root / "lead_only_external" / "exam_ledger.jsonl"
            env_shared = {"PM_RESEARCH_LEDGER": str(shared_ledger)}
            evidence_args = ["--batch-dir", str(root / "example"), "--assignment", str(root / "assignment.json")]

            # Identically named packs across two worktrees with distinct hypotheses & fingerprints.
            pack_a = _make_hypothesis_pack(tree_a / "research" / "packs" / "shared_emos", tag="treeA", lock=False)
            pack_b = _make_hypothesis_pack(tree_b / "research" / "packs" / "shared_emos", tag="treeB", lock=True)

            # 1. Preflight block retry in treeA (does NOT consume study index or block reservation).
            p_blk = _run_cli(
                [
                    "record-block",
                    "--trial-id", "t_scout_a",
                    "--pack-id", "shared_emos",
                    "--mechanism-key", "mech_tree_a",
                    "--family", "weather_emos",
                    "--venue", "kalshi",
                    "--asset-class", "weather",
                    "--params-json", '{"x": 1}',
                    "--reason", "Temporary staging gap",
                    "--verdict", "BLOCKED_DATA",
                    "--wall-seconds", "1.5",
                    "--tokens-used", "0",
                ],
                cwd=tree_a,
                extra_env=env_shared,
            )
            self.assertEqual(p_blk.returncode, 0, p_blk.stderr)

            # 2. Reserve scout in treeA (s=1) and concurrent full_pack in treeB (s=2) sharing same basename!
            r1 = _run_cli(
                [
                    "reserve", *evidence_args,
                    "--trial-id", "t_scout_a",
                    "--pack-id", "shared_emos",
                    "--mechanism-key", "mech_tree_a",
                    "--family", "weather_emos",
                    "--venue", "kalshi",
                    "--asset-class", "weather",
                    "--params-json", '{"x": 1}',
                    "--hypothesis", "TreeA scout",
                    "--pack-dir", str(pack_a),
                    "--provenance", "paper",
                    "--screen-stage", "tier0_prescreen",
                ],
                cwd=tree_a,
                extra_env=env_shared,
            )
            self.assertEqual(r1.returncode, 0, r1.stderr)
            self.assertEqual(json.loads(r1.stdout)["payload"]["assigned_study_index_s"], 1)

            r2 = _run_cli(
                [
                    "reserve", *evidence_args,
                    "--trial-id", "t_full_b",
                    "--pack-id", "shared_emos",
                    "--mechanism-key", "mech_tree_b",
                    "--family", "weather_emos",
                    "--venue", "kalshi",
                    "--asset-class", "weather",
                    "--params-json", '{"x": 2}',
                    "--hypothesis", "TreeB full pack",
                    "--pack-dir", str(pack_b),
                    "--provenance", "structural_lead",
                    "--screen-stage", "full_pack",
                ],
                cwd=tree_b,
                extra_env=env_shared,
            )
            self.assertEqual(r2.returncode, 0, r2.stderr)
            self.assertEqual(json.loads(r2.stdout)["payload"]["assigned_study_index_s"], 2)

            # Wrong-worktree manifest promotion (passing treeB/shared_emos for treeA scout) MUST FAIL!
            bad_prom = _run_cli(
                [
                    "complete",
                    "--trial-id", "t_scout_a",
                    "--verdict", "SURVIVED_DEV",
                    "--screen-stage", "full_pack",
                    "--pack-dir", str(pack_b),
                ],
                cwd=tree_a,
                extra_env=env_shared,
            )
            self.assertNotEqual(bad_prom.returncode, 0)

            # Lock treeA pack and promote cleanly.
            _make_hypothesis_pack(pack_a, tag="treeA", lock=True)
            ok_prom = _run_cli(
                [
                    "complete",
                    "--trial-id", "t_scout_a",
                    "--verdict", "SURVIVED_DEV",
                    "--metrics-json", '{"sharpe_ann": 2.3}',
                    "--screen-stage", "full_pack",
                    "--pack-dir", str(pack_a),
                    "--wall-seconds", "30.0",
                    "--tokens-used", "120000",
                ],
                cwd=tree_a,
                extra_env=env_shared,
            )
            self.assertEqual(ok_prom.returncode, 0, ok_prom.stderr)
            self.assertTrue(json.loads(ok_prom.stdout)["payload"]["registration_verified"])

            # Close treeB as BLOCKED_INFRA so we prove monotonic s even after a reserved block!
            c2 = _run_cli(
                [
                    "complete",
                    "--trial-id", "t_full_b",
                    "--verdict", "BLOCKED_INFRA",
                    "--kill-reason", "Disk stall",
                    "--wall-seconds", "5.0",
                    "--tokens-used", "10000",
                ],
                cwd=tree_b,
                extra_env=env_shared,
            )
            self.assertEqual(c2.returncode, 0, c2.stderr)

            # 3. Run 7 scientific kills on metals_fix_15m across treeA & treeB (s=3..9) + reserve 10th (s=10).
            for idx in range(7):
                wt = tree_a if idx % 2 == 0 else tree_b
                pk = _make_hypothesis_pack(wt / "research" / "packs" / f"m_{idx}", tag=f"m{idx}")
                res_p = _run_cli(
                    [
                        "reserve", *evidence_args,
                        "--trial-id", f"t_m_{idx}",
                        "--pack-id", f"m_{idx}",
                        "--mechanism-key", f"mech_m_{idx}",
                        "--family", "metals_fix_15m",
                        "--venue", "kalshi",
                        "--asset-class", "metals",
                        "--params-json", json.dumps({"idx": idx}),
                        "--hypothesis", f"Metals test {idx}",
                        "--pack-dir", str(pk),
                        "--provenance", "orthogonal",
                    ],
                    cwd=wt,
                    extra_env=env_shared,
                )
                self.assertEqual(res_p.returncode, 0, res_p.stderr)
                self.assertEqual(json.loads(res_p.stdout)["payload"]["assigned_study_index_s"], 3 + idx)
                cmp_args = [
                    "complete",
                    "--trial-id", f"t_m_{idx}",
                    "--verdict", "KILLED_FEES",
                    "--failure-tag", "fee_death",
                    "--failure-tag", "fee_death",
                    "--wall-seconds", "10.0",
                    "--tokens-used", "50000",
                ]
                if idx == 0:
                    cmp_args.append("--near-miss")
                cmp_p = _run_cli(cmp_args, cwd=wt, extra_env=env_shared)
                self.assertEqual(cmp_p.returncode, 0, cmp_p.stderr)

            # 4. Reserve study s=10 in treeB and consume the EXACT returned assigned_study_index_s in inference!
            pk10 = _make_hypothesis_pack(tree_b / "research" / "packs" / "m_study10", tag="m10")
            r10 = _run_cli(
                [
                    "reserve", *evidence_args,
                    "--trial-id", "t_study_10",
                    "--pack-id", "m_study10",
                    "--mechanism-key", "mech_m_10",
                    "--family", "metals_fix_15m",
                    "--venue", "kalshi",
                    "--asset-class", "metals",
                    "--params-json", '{"idx": 10}',
                    "--hypothesis", "Study 10 index handoff",
                    "--pack-dir", str(pk10),
                ],
                cwd=tree_b,
                extra_env=env_shared,
            )
            self.assertEqual(r10.returncode, 0, r10.stderr)
            returned_s = json.loads(r10.stdout)["payload"]["assigned_study_index_s"]
            self.assertEqual(returned_s, 10)

            sample = [0.35 + 0.04 * ((i % 4) - 1.5) for i in range(20)]
            with self.assertRaises(ValueError):
                stats.circular_block_joint_inference([sample], block_len=5, replicates=1000, seed=0, study_index_s=returned_s)
            inf10 = stats.circular_block_joint_inference([sample], block_len=5, replicates=1100, seed=0, study_index_s=returned_s)
            self.assertEqual(inf10["study_index_s"], 10)
            self.assertAlmostEqual(inf10["alpha_spending_threshold"], stats.alpha_spending_threshold(10))
            self.assertEqual(inf10["passes_alpha_spending"], [True])

            c10 = _run_cli(
                [
                    "complete",
                    "--trial-id", "t_study_10",
                    "--verdict", "KILLED_FEES",
                    "--wall-seconds", "12.0",
                    "--tokens-used", "60000",
                ],
                cwd=tree_b,
                extra_env=env_shared,
            )
            self.assertEqual(c10.returncode, 0, c10.stderr)

            # 5. Finish cooling metals_fix_15m (2 more kills -> 10 consecutive), verify refusal & unlock!
            for idx in (8, 9):
                pk = _make_hypothesis_pack(tree_a / "research" / "packs" / f"m_{idx}", tag=f"mc{idx}")
                self.assertEqual(
                    _run_cli(
                        [
                            "reserve", *evidence_args, "--trial-id", f"t_m_{idx}", "--pack-id", f"m_{idx}",
                            "--mechanism-key", f"mech_m_{idx}", "--family", "metals_fix_15m",
                            "--venue", "kalshi", "--asset-class", "metals",
                            "--params-json", json.dumps({"idx": idx}),
                            "--hypothesis", "Cool", "--pack-dir", str(pk),
                        ],
                        cwd=tree_a,
                        extra_env=env_shared,
                    ).returncode,
                    0,
                )
                self.assertEqual(
                    _run_cli(
                        ["complete", "--trial-id", f"t_m_{idx}", "--verdict", "KILLED_FEES"],
                        cwd=tree_a,
                        extra_env=env_shared,
                    ).returncode,
                    0,
                )

            pk_denied = _make_hypothesis_pack(tree_a / "research" / "packs" / "m_denied", tag="md")
            denied = _run_cli(
                [
                    "reserve", *evidence_args, "--trial-id", "t_m_denied", "--pack-id", "m_denied",
                    "--mechanism-key", "mech_m_denied", "--family", "metals_fix_15m",
                    "--venue", "kalshi", "--asset-class", "metals",
                    "--params-json", '{"idx": 99}', "--hypothesis", "Should fail", "--pack-dir", str(pk_denied),
                ],
                cwd=tree_a,
                extra_env=env_shared,
            )
            self.assertNotEqual(denied.returncode, 0)
            self.assertIn("auto-cooled", denied.stderr)

            # 6. Check scorecard JSON + --markdown + --write byte parity, refuse --write to input ledger, and check exact numbers!
            sc_json = _run_cli(["scorecard"], cwd=tree_a, extra_env=env_shared)
            self.assertEqual(sc_json.returncode, 0, sc_json.stderr)
            sc_data = json.loads(sc_json.stdout)
            self.assertEqual(sc_data["overall"]["scientific_trials"], 11)
            self.assertEqual(sc_data["overall"]["blocked_attempts"], 2)
            self.assertEqual(sc_data["overall"]["wasted_attempts"], 12)
            self.assertEqual(sc_data["overall"]["total_closed_attempts"], 13)
            self.assertEqual([m["failure_tag"] for m in sc_data["forced_mutations_due"]], ["fee_death"])
            self.assertEqual([m["trial_id"] for m in sc_data["near_miss_autopsies_due"]], ["t_m_0"])

            # Refuse overwriting input ledger (direct path AND hardlink) AND preserve ledger named report.md.tmp!
            ledger_bytes_safe = shared_ledger.read_bytes()
            bad_sw = _run_cli(["scorecard", "--write", str(shared_ledger)], cwd=tree_a, extra_env=env_shared)
            self.assertNotEqual(bad_sw.returncode, 0)
            bad_fw = _run_cli(["frontier", "--write", str(shared_ledger)], cwd=tree_a, extra_env=env_shared)
            self.assertNotEqual(bad_fw.returncode, 0)
            hl_path = root / "hardlink_to_ledger.md"
            os.link(shared_ledger, hl_path)
            self.assertNotEqual(_run_cli(["scorecard", "--write", str(hl_path)], cwd=tree_a, extra_env=env_shared).returncode, 0)
            self.assertNotEqual(_run_cli(["frontier", "--write", str(hl_path)], cwd=tree_a, extra_env=env_shared).returncode, 0)
            self.assertEqual(shared_ledger.read_bytes(), ledger_bytes_safe)

            # Ledger named <out>.tmp must NOT be clobbered or renamed away when writing <out>!
            tmp_named_ledger = root / "report.md.tmp"
            tmp_named_ledger.write_bytes(ledger_bytes_safe)
            out_report = root / "report.md"
            ok_sc_tmp = _run_cli(
                ["scorecard", "--ledger", str(tmp_named_ledger), "--write", str(out_report)],
                cwd=tree_a,
            )
            self.assertEqual(ok_sc_tmp.returncode, 0, ok_sc_tmp.stderr)
            self.assertTrue(tmp_named_ledger.is_file())
            self.assertEqual(tmp_named_ledger.read_bytes(), ledger_bytes_safe)
            ok_fr_tmp = _run_cli(
                ["frontier", "--ledger", str(tmp_named_ledger), "--write", str(out_report)],
                cwd=tree_a,
            )
            self.assertEqual(ok_fr_tmp.returncode, 0, ok_fr_tmp.stderr)
            self.assertTrue(tmp_named_ledger.is_file())
            self.assertEqual(tmp_named_ledger.read_bytes(), ledger_bytes_safe)

            sc_md = _run_cli(["scorecard", "--markdown"], cwd=tree_a, extra_env=env_shared)
            self.assertEqual(sc_md.returncode, 0, sc_md.stderr)
            sc_out = root / "SCORECARD.md"
            sc_w = _run_cli(["scorecard", "--write", str(sc_out)], cwd=tree_a, extra_env=env_shared)
            self.assertEqual(sc_w.returncode, 0, sc_w.stderr)
            self.assertEqual(sc_md.stdout, sc_out.read_text(encoding="utf-8"))
            self.assertIn("13 (11 / 2)", sc_md.stdout)
            self.assertIn("92.3%", sc_md.stdout)

            # Projection must run outside the ledger lock, so both workers can enter it together.
            pk_p1 = _make_hypothesis_pack(tree_a / "research" / "packs" / "par_1", tag="p1")
            pk_p2 = _make_hypothesis_pack(tree_b / "research" / "packs" / "par_2", tag="p2")
            barrier = threading.Barrier(2)

            def project(*args, **kwargs):
                barrier.wait(timeout=10)
                return APPROVED

            verify.side_effect = project
            results_par: list[int] = []
            errs_par: list[BaseException] = []

            def _worker(tid: str, pid: str, mkey: str, pval: int, pdir: Path) -> None:
                try:
                    cl_w = ledger.CampaignLedger(shared_ledger)
                    rec = cl_w.reserve(
                        batch_dir=root / "example", assignment=root / "assignment.json",
                        trial_id=tid,
                        pack_id=pid,
                        mechanism_key=mkey,
                        family="weather_emos",
                        venue="kalshi",
                        asset_class="weather",
                        aum_tier="tier0",
                        params={"p": pval},
                        hypothesis_summary=f"Concurrent {tid}",
                        literature_refs=[],
                        pack_dir=pdir,
                    )
                    results_par.append(int(rec["payload"]["assigned_study_index_s"]))
                except BaseException as exc:
                    errs_par.append(exc)

            t1 = threading.Thread(target=_worker, args=("t_par_1", "par_1", "mech_par_1", 1, pk_p1))
            t2 = threading.Thread(target=_worker, args=("t_par_2", "par_2", "mech_par_2", 2, pk_p2))
            t1.start()
            t2.start()
            t1.join(timeout=15)
            t2.join(timeout=15)
            self.assertEqual(errs_par, [])
            self.assertEqual(sorted(results_par), [13, 14])
            self.assertEqual(_run_cli(["complete", "--trial-id", "t_par_1", "--verdict", "NULL"], cwd=tree_a, extra_env=env_shared).returncode, 0)
            self.assertEqual(_run_cli(["complete", "--trial-id", "t_par_2", "--verdict", "NULL"], cwd=tree_b, extra_env=env_shared).returncode, 0)

            # 7. Run governance CLI commands (unlock-family, record-mutation, record-autopsy, record-retrospective).
            self.assertEqual(
                _run_cli(
                    [
                        "unlock-family", "--family", "metals_fix_15m",
                        "--unlock-type", "autopsy_mutation", "--reason", "Fixed entry timing",
                    ],
                    cwd=tree_a,
                    extra_env=env_shared,
                ).returncode,
                0,
            )
            self.assertEqual(
                _run_cli(
                    [
                        "record-mutation", "--failure-tag", "fee_death",
                        "--mutation-type", "tier0_prescreen_guard", "--summary", "Added fee floor",
                    ],
                    cwd=tree_a,
                    extra_env=env_shared,
                ).returncode,
                0,
            )
            self.assertEqual(
                _run_cli(
                    [
                        "record-autopsy", "--source-trial-id", "t_m_0",
                        "--summary", "Fee drag diagnosed",
                    ],
                    cwd=tree_a,
                    extra_env=env_shared,
                ).returncode,
                0,
            )
            self.assertEqual(
                _run_cli(
                    [
                        "record-retrospective", "--summary", "First retrospective", "--proposal", "Tighten fee check",
                    ],
                    cwd=tree_a,
                    extra_env=env_shared,
                ).returncode,
                0,
            )

            sc_after = json.loads(_run_cli(["scorecard"], cwd=tree_a, extra_env=env_shared).stdout)
            self.assertEqual(sc_after["forced_mutations_due"], [])
            self.assertEqual(sc_after["near_miss_autopsies_due"], [])

            fr_md = _run_cli(["frontier", "--markdown"], cwd=tree_a, extra_env=env_shared)
            self.assertEqual(fr_md.returncode, 0, fr_md.stderr)
            self.assertIn("Research Frontier Brief", fr_md.stdout)

            # Verify ledger hash chain & zero open trials.
            vl = _run_cli(["verify-ledger", str(shared_ledger)], cwd=tree_a, extra_env=env_shared)
            self.assertEqual(vl.returncode, 0, vl.stderr)
            self.assertEqual(json.loads(vl.stdout)["open_trials"], [])

            # 8. Lead-only exam-brake via CLI subprocess (outside repo root) + unchanged input bytes check!
            etl = evidence.TrialLedger(exam_ledger)
            for idx, ev in enumerate(["EXAM_PASS", "EXAM_PASS", "EXAM_FAILED", "EXAM_FAILED"]):
                etl.append("EXAM_START", {"trial_id": f"ex_{idx}"})
                etl.append(ev, {"trial_id": f"ex_{idx}"})
            dev_bytes_before = shared_ledger.read_bytes()
            exam_bytes_before = exam_ledger.read_bytes()

            eb_json = _run_cli(
                ["exam-brake", "--dev-ledger", str(shared_ledger), "--exam-ledger", str(exam_ledger)],
                cwd=tree_a,
            )
            self.assertEqual(eb_json.returncode, 0, eb_json.stderr)
            eb_data = json.loads(eb_json.stdout)
            self.assertEqual(eb_data["schema"], "pm-lead-overfit-brake/v1")
            self.assertEqual(eb_data["status"], "HEALTHY")
            self.assertEqual(eb_data["exam_graded_total"], 4)
            self.assertEqual(eb_data["exam_passed_total"], 2)

            eb_md = _run_cli(
                ["exam-brake", "--dev-ledger", str(shared_ledger), "--exam-ledger", str(exam_ledger), "--markdown"],
                cwd=tree_a,
            )
            self.assertEqual(eb_md.returncode, 0, eb_md.stderr)
            self.assertIn("HEALTHY", eb_md.stdout)

            # Worker env denied via CLI subprocess!
            eb_denied = _run_cli(
                ["exam-brake", "--dev-ledger", str(shared_ledger), "--exam-ledger", str(exam_ledger)],
                cwd=tree_a,
                extra_env={"PM_HARNESS_STAGE": "dev_train"},
            )
            self.assertNotEqual(eb_denied.returncode, 0)

            # Input files strictly unmodified (read-only)!
            self.assertEqual(shared_ledger.read_bytes(), dev_bytes_before)
            self.assertEqual(exam_ledger.read_bytes(), exam_bytes_before)


if __name__ == "__main__":
    unittest.main()
