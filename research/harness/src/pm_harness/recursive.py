"""Recursive research yield scorecard (dev_train-only) and lead-only coarse conversion monitor.

Strict one-way firewall:
  - build_yield_scorecard / render_scorecard_markdown consume ONLY CampaignLedger.reduce_history()
    on dev_train ledgers (zero exam, holdout, or live data).
  - evaluate_lead_overfit_brake / render_exam_brake_markdown run ONLY on the lead host outside
    worker sandboxes and emit strictly coarse aggregate conversion metrics with zero per-family,
    per-pack, or trade-level details.
"""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

from . import ledger as camp_ledger, registration
from .evidence import TrialLedger

DEFAULT_REPO_ROOT = Path(__file__).resolve().parents[4]


def _safe_ratio(num: float, den: float) -> float | None:
    return None if den == 0 else (num / den)


def _fmt_pct(val: float | None) -> str:
    return "n/a" if val is None else f"{100.0 * val:.1f}%"


def _fmt_float(val: float | None, decimals: int = 2) -> str:
    return "n/a" if val is None else f"{val:.{decimals}f}"


def _cohort_metrics(attempts: list[dict[str, Any]]) -> dict[str, Any]:
    total_closed = len(attempts)
    sci = [a for a in attempts if a["is_scientific"]]
    blocked = [a for a in attempts if not a["is_scientific"]]
    sci_n = len(sci)
    blocked_n = len(blocked)
    survived_n = sum(1 for a in sci if a["verdict"] == "SURVIVED_DEV")
    prescreen_kills = sum(
        1 for a in sci if a["screen_stage"] == "tier0_prescreen" and a["verdict"] != "SURVIVED_DEV"
    )
    full_pack_preventable = sum(
        1
        for a in sci
        if a["screen_stage"] == "full_pack"
        and a["verdict"] != "SURVIVED_DEV"
        and any(t in camp_ledger.PREVENTABLE_SCIENTIFIC_TAGS for t in a["effective_tags"])
    )
    # Blocked attempts and scientific kills are mutually exclusive partitions of closed attempts.
    wasted_n = blocked_n + full_pack_preventable

    metered_tok = [a for a in attempts if a.get("tokens_used") is not None]
    metered_tok_n = len(metered_tok)
    metered_tok_survivors = sum(1 for a in metered_tok if a["is_scientific"] and a["verdict"] == "SURVIVED_DEV")
    metered_tok_total = sum(int(a["tokens_used"]) for a in metered_tok)

    metered_wall = [a for a in attempts if a.get("wall_seconds") is not None]
    metered_wall_n = len(metered_wall)
    metered_wall_total = sum(float(a["wall_seconds"]) for a in metered_wall)

    return {
        "total_closed_attempts": total_closed,
        "scientific_trials": sci_n,
        "blocked_attempts": blocked_n,
        "survived_trials": survived_n,
        "prescreen_kills": prescreen_kills,
        "full_pack_preventable_scientific_kills": full_pack_preventable,
        "wasted_attempts": wasted_n,
        "f0_to_f1_hygiene": _safe_ratio(sci_n, total_closed),
        "f1_to_f2_prescreen_filter_rate": _safe_ratio(prescreen_kills, sci_n),
        "f2_to_f3_stage1_yield_per_100": None if sci_n == 0 else (100.0 * survived_n / sci_n),
        "metered_token_attempts": metered_tok_n,
        "metered_token_survivors": metered_tok_survivors,
        "metered_tokens_total": metered_tok_total,
        "yield_per_10m_tokens": (
            None if metered_tok_total == 0 else (10_000_000.0 * metered_tok_survivors / metered_tok_total)
        ),
        "token_coverage_ratio": _safe_ratio(metered_tok_n, total_closed),
        "metered_wall_attempts": metered_wall_n,
        "metered_wall_seconds_total": metered_wall_total,
        "wall_coverage_ratio": _safe_ratio(metered_wall_n, total_closed),
        "wasted_compute_ratio": _safe_ratio(wasted_n, total_closed),
    }


def _cohort_breakdowns(
    attempts: list[dict[str, Any]],
    hist: dict[str, Any],
) -> dict[str, Any]:
    """Compute per-family, extra-historical, per-provenance, and partitioned failure breakdowns for one cohort."""
    by_family: dict[str, dict[str, Any]] = {}
    for fam, tier, _desc in camp_ledger.FRONTIER_FAMILIES:
        by_family[fam] = {
            "family": fam,
            "tier": tier,
            "scientific_trials": 0,
            "survived_trials": 0,
            "blocked_attempts": 0,
            "prescreen_kills": 0,
            "consecutive_nulls": hist["fam_streak"].get(fam, 0),
            "auto_cooled": hist["fam_cooled"].get(fam, False),
        }
    extra_fam: dict[str, int] = {
        "scientific_trials": 0,
        "survived_trials": 0,
        "blocked_attempts": 0,
        "prescreen_kills": 0,
    }
    extra_names: set[str] = set()
    by_provenance: dict[str, dict[str, int]] = {}
    sci_fail: dict[str, int] = {}
    sci_since: dict[str, int] = {}
    ops_fail: dict[str, int] = {}
    ops_since: dict[str, int] = {}
    last_mut = hist["last_mutation_seq"]

    for att in attempts:
        fam = att["family"]
        if fam in by_family:
            target = by_family[fam]
        else:
            extra_names.add(fam)
            target = extra_fam
        if att["is_scientific"]:
            target["scientific_trials"] += 1
            if att["verdict"] == "SURVIVED_DEV":
                target["survived_trials"] += 1
            elif att["screen_stage"] == "tier0_prescreen":
                target["prescreen_kills"] += 1
            if att["verdict"] != "SURVIVED_DEV":
                for tag in att["effective_tags"]:
                    if tag in camp_ledger.SCIENTIFIC_FAILURE_TAGS:
                        sci_fail[tag] = sci_fail.get(tag, 0) + 1
                        if att["seq"] > last_mut.get(tag, 0):
                            sci_since[tag] = sci_since.get(tag, 0) + 1
        else:
            target["blocked_attempts"] += 1
            for tag in att["effective_tags"]:
                if tag in camp_ledger.OPERATIONAL_BLOCK_TAGS:
                    ops_fail[tag] = ops_fail.get(tag, 0) + 1
                    if att["seq"] > last_mut.get(tag, 0):
                        ops_since[tag] = ops_since.get(tag, 0) + 1

        prov = att["provenance"]
        p_row = by_provenance.setdefault(
            prov, {"total_closed_attempts": 0, "scientific_trials": 0, "survived_trials": 0, "blocked_attempts": 0}
        )
        p_row["total_closed_attempts"] += 1
        if att["is_scientific"]:
            p_row["scientific_trials"] += 1
            if att["verdict"] == "SURVIVED_DEV":
                p_row["survived_trials"] += 1
        else:
            p_row["blocked_attempts"] += 1

    fam_rows = [
        {
            **row,
            "stage1_yield_per_100": (
                None if row["scientific_trials"] == 0 else 100.0 * row["survived_trials"] / row["scientific_trials"]
            ),
        }
        for row in by_family.values()
    ]
    prov_rows = [
        {
            "provenance": prov,
            **row,
            "stage1_yield_per_100": (
                None if row["scientific_trials"] == 0 else 100.0 * row["survived_trials"] / row["scientific_trials"]
            ),
        }
        for prov, row in sorted(by_provenance.items())
    ]
    return {
        "by_family": fam_rows,
        "extra_historical_families": {
            "families": sorted(extra_names),
            **extra_fam,
            "stage1_yield_per_100": (
                None if extra_fam["scientific_trials"] == 0 else 100.0 * extra_fam["survived_trials"] / extra_fam["scientific_trials"]
            ),
        },
        "by_provenance": prov_rows,
        "scientific_failure_counts": dict(sorted(sci_fail.items())),
        "scientific_since_last_mutation": dict(sorted(sci_since.items())),
        "operational_block_counts": dict(sorted(ops_fail.items())),
        "operational_since_last_mutation": dict(sorted(ops_since.items())),
    }


def build_yield_scorecard(
    ledger_path: str | Path = camp_ledger.DEFAULT_DEV_LEDGER,
    *,
    aum_config: dict[str, Any] | None = None,
    window: int | None = None,
) -> dict[str, Any]:
    """Build dev_train-only recursive yield scorecard delegating history reduction to CampaignLedger."""
    cl = camp_ledger.CampaignLedger(ledger_path, aum_config=aum_config)
    snapshot = cl.ledger.read_all()
    ok_chain, chain_msg = camp_ledger.verify_records_chain(snapshot)
    if not ok_chain:
        raise ValueError(f"Development ledger hash-chain verification failed: {chain_msg}")

    rec_cfg = cl.recursive_cfg
    win = int(rec_cfg["scorecard_window"]) if window is None else window
    if isinstance(win, bool) or not isinstance(win, int) or win < 1:
        raise ValueError(f"window must be an integer >= 1, got {win!r}")

    hist = cl.reduce_history(snapshot)
    queues = cl.compute_action_queues(hist)
    closed = hist["closed_attempts"]

    sci_attempts = [a for a in closed if a["is_scientific"]]
    if not sci_attempts:
        rolling_attempts = list(closed)
    else:
        win_sci = sci_attempts[-win:]
        min_seq = win_sci[0]["seq"]
        rolling_attempts = [a for a in closed if a["seq"] >= min_seq]

    overall_bd = _cohort_breakdowns(closed, hist)
    rolling_bd = _cohort_breakdowns(rolling_attempts, hist)

    return {
        "schema": "pm-dev-yield-scorecard/v1",
        "chain_ok": ok_chain,
        "chain_msg": chain_msg,
        "window_scientific_size": win,
        "open_trials_count": len(hist["open_trial_ids"]),
        "overall": _cohort_metrics(closed),
        "rolling": {**_cohort_metrics(rolling_attempts), **rolling_bd},
        "by_family": overall_bd["by_family"],
        "extra_historical_families": overall_bd["extra_historical_families"],
        "by_provenance": overall_bd["by_provenance"],
        "scientific_failure_counts": queues["scientific_failure_counts"],
        "scientific_since_last_mutation": queues["scientific_since_last_mutation"],
        "operational_block_counts": queues["operational_block_counts"],
        "operational_since_last_mutation": queues["operational_since_last_mutation"],
        "forced_mutations_due": queues["forced_mutations_due"],
        "operational_block_alerts": queues["operational_block_alerts"],
        "near_miss_autopsies_due": queues["near_miss_autopsies_due"],
        "scientific_trials_since_last_retrospective": queues["scientific_trials_since_last_retrospective"],
        "retrospective_cadence": queues["retrospective_cadence"],
        "retrospective_due": queues["retrospective_due"],
    }


def render_scorecard_markdown(scorecard: dict[str, Any]) -> str:
    """Render dev_train-only recursive yield scorecard to leak-checked Markdown."""
    ov = scorecard["overall"]
    rl = scorecard["rolling"]
    lines = [
        "# Research Yield Scorecard (Dev-Train Only — Zero Exam/Holdout Data)",
        "",
        f"- Ledger integrity: `{scorecard['chain_msg']}` | Open trials: `{scorecard['open_trials_count']}` | Rolling window: last `{scorecard['window_scientific_size']}` scientific trials",
        "",
        "## Funnel & Compute Efficiency",
        "",
        "| Metric | Overall | Rolling Window |",
        "|---|---:|---:|",
        f"| Closed attempts (sci / blocked) | {ov['total_closed_attempts']} ({ov['scientific_trials']} / {ov['blocked_attempts']}) | {rl['total_closed_attempts']} ({rl['scientific_trials']} / {rl['blocked_attempts']}) |",
        f"| F0->F1 Execution hygiene | {_fmt_pct(ov['f0_to_f1_hygiene'])} | {_fmt_pct(rl['f0_to_f1_hygiene'])} |",
        f"| F1->F2 Tier-0 prescreen filter rate | {_fmt_pct(ov['f1_to_f2_prescreen_filter_rate'])} | {_fmt_pct(rl['f1_to_f2_prescreen_filter_rate'])} |",
        f"| F2->F3 Stage-1 yield / 100 sci | {_fmt_float(ov['f2_to_f3_stage1_yield_per_100'])} | {_fmt_float(rl['f2_to_f3_stage1_yield_per_100'])} |",
        f"| Yield / 10M tokens (metered cohort) | {_fmt_float(ov['yield_per_10m_tokens'])} | {_fmt_float(rl['yield_per_10m_tokens'])} |",
        f"| Token telemetry coverage | {_fmt_pct(ov['token_coverage_ratio'])} | {_fmt_pct(rl['token_coverage_ratio'])} |",
        f"| Wall-time telemetry coverage | {_fmt_pct(ov['wall_coverage_ratio'])} | {_fmt_pct(rl['wall_coverage_ratio'])} |",
        f"| Wasted compute ratio (single-counted) | {_fmt_pct(ov['wasted_compute_ratio'])} | {_fmt_pct(rl['wasted_compute_ratio'])} |",
        "",
        "## Action Queues",
        "",
        f"- Forced scientific mutations due: `{len(scorecard['forced_mutations_due'])}`",
        f"- Operational block alerts (separate): `{len(scorecard['operational_block_alerts'])}`",
        f"- Near-miss autopsies due: `{len(scorecard['near_miss_autopsies_due'])}`",
        f"- Retrospective due (`{scorecard['scientific_trials_since_last_retrospective']}/{scorecard['retrospective_cadence']}`): `{scorecard['retrospective_due']}`",
        "",
        "## Family Summary",
        "",
        "| Family | Tier | Sci | Survived | Blocked | Prescreen Kills | Yield/100 | Streak | Cooled |",
        "|---|---|---:|---:|---:|---:|---:|---:|---|",
    ]
    for f in scorecard["by_family"]:
        lines.append(
            f"| `{f['family']}` | `{f['tier']}` | {f['scientific_trials']} | {f['survived_trials']} | "
            f"{f['blocked_attempts']} | {f['prescreen_kills']} | {_fmt_float(f['stage1_yield_per_100'])} | "
            f"{f['consecutive_nulls']} | {f['auto_cooled']} |"
        )
    ex = scorecard["extra_historical_families"]
    if ex["families"]:
        lines.append(
            f"| `extra_historical` ({', '.join(ex['families'])}) | `legacy` | {ex['scientific_trials']} | "
            f"{ex['survived_trials']} | {ex['blocked_attempts']} | {ex['prescreen_kills']} | "
            f"{_fmt_float(ex['stage1_yield_per_100'])} | 0 | False |"
        )
    rendered = "\n".join(lines) + "\n"
    leaks = registration.find_oos_leaks(rendered)
    if leaks:
        raise PermissionError(f"OOS/holdout leak detected in rendered scorecard: {', '.join(leaks)}")
    return rendered


def evaluate_lead_overfit_brake(
    dev_ledger_path: str | Path,
    exam_ledger_path: str | Path,
    *,
    aum_config: dict[str, Any] | None = None,
    repo_root: str | Path | None = None,
) -> dict[str, Any]:
    """Strictly lead-only, read-only coarse aggregate exam conversion monitor.

    Enforces isolation BEFORE opening any file:
      1. Rejects execution when PM_HARNESS_STAGE == 'dev_train' or PM_MARKET_DATA_BATCH is set.
      2. Rejects exam_ledger_path resolving inside repo_root or equal to dev_ledger_path.
      3. Verifies both hash chains and enforces strict event-type separation on both ledgers.
    """
    if os.environ.get("PM_HARNESS_STAGE") == "dev_train":
        raise PermissionError("exam-brake is strictly lead-only and forbidden under PM_HARNESS_STAGE=dev_train")
    if os.environ.get("PM_MARKET_DATA_BATCH"):
        raise PermissionError("exam-brake is strictly lead-only and forbidden when PM_MARKET_DATA_BATCH is set")

    resolved_repo = Path(repo_root).resolve() if repo_root is not None else DEFAULT_REPO_ROOT.resolve()
    dev_res = Path(dev_ledger_path).resolve()
    exam_res = Path(exam_ledger_path).resolve()

    if exam_res == dev_res:
        raise PermissionError("exam_ledger_path must be physically separate from dev_ledger_path")
    if exam_res.is_relative_to(resolved_repo):
        raise PermissionError(
            f"exam_ledger_path ({exam_res}) must live strictly outside repository root ({resolved_repo})"
        )

    rec_cfg = camp_ledger.resolve_recursive_config(aum_config)
    min_graded = int(rec_cfg["exam_brake_min_graded"])
    min_conv = float(rec_cfg["exam_brake_min_conversion"])
    roll_win = int(rec_cfg["exam_brake_rolling_window"])

    dev_cl = camp_ledger.CampaignLedger(dev_res, aum_config=aum_config)
    dev_recs = dev_cl.ledger.read_all()
    dev_ok, dev_msg = camp_ledger.verify_records_chain(dev_recs)
    if not dev_ok:
        raise ValueError(f"Dev ledger hash-chain verification failed: {dev_msg}")
    dev_hist = dev_cl.reduce_history(dev_recs)

    exam_tl = TrialLedger(exam_res)
    exam_recs = exam_tl.read_all()
    exam_ok, exam_msg = camp_ledger.verify_records_chain(exam_recs)
    if not exam_ok:
        raise ValueError(f"Exam ledger hash-chain verification failed: {exam_msg}")

    # Chronological exam state reduction with strict 4-event allowlist.
    attempt_state: dict[str, tuple[str, int]] = {}
    for idx, rec in enumerate(exam_recs, start=1):
        ev = str(rec.get("event", ""))
        seq = int(rec.get("seq", idx))
        if ev not in camp_ledger.EXAM_EVENT_TYPES:
            raise PermissionError(
                f"Exam ledger contains non-exam event {ev!r} at seq={seq}; only "
                f"{sorted(camp_ledger.EXAM_EVENT_TYPES)} are permitted"
            )
        p = rec.get("payload", {}) if isinstance(rec.get("payload"), dict) else {}
        tid = str(p.get("trial_id") or "")
        if not tid:
            continue
        if ev == "EXAM_START":
            attempt_state[tid] = ("OPEN", seq)
        elif ev == "EXAM_PASS":
            attempt_state[tid] = ("PASS", seq)
        elif ev == "EXAM_FAILED":
            attempt_state[tid] = ("FAIL", seq)
        elif ev == "EXAM_COMPLETE":
            attempt_state[tid] = ("UNGRADED_COMPLETE", seq)

    graded = sorted((seq, st) for st, seq in attempt_state.values() if st in ("PASS", "FAIL"))
    exam_graded_total = len(graded)
    exam_passed_total = sum(1 for _, st in graded if st == "PASS")
    exam_ungraded_complete_total = sum(1 for st, _ in attempt_state.values() if st == "UNGRADED_COMPLETE")
    exam_open_total = sum(1 for st, _ in attempt_state.values() if st == "OPEN")

    roll_slice = graded[-roll_win:] if graded else []
    rolling_graded = len(roll_slice)
    rolling_passed = sum(1 for _, st in roll_slice if st == "PASS")

    overall_conv = _safe_ratio(exam_passed_total, exam_graded_total)
    rolling_conv = _safe_ratio(rolling_passed, rolling_graded)

    dev_sci = dev_hist["completed_scientific_count"]
    dev_reported_survivors = sum(
        1 for a in dev_hist["closed_attempts"] if a["is_scientific"] and a["verdict"] == "SURVIVED_DEV"
    )
    dev_reported_rate = _safe_ratio(dev_reported_survivors, dev_sci)

    if exam_graded_total < min_graded:
        status = "INSUFFICIENT_SAMPLE"
    elif (overall_conv is not None and overall_conv < min_conv) or (
        rolling_graded >= min_graded and rolling_conv is not None and rolling_conv < min_conv
    ):
        status = "META_OVERFIT_BRAKE_TRIGGERED"
    elif overall_conv is not None and overall_conv < 0.35:
        status = "WATCH"
    else:
        status = "HEALTHY"

    return {
        "schema": "pm-lead-overfit-brake/v1",
        "dev_scientific_trials": dev_sci,
        "dev_reported_survivors": dev_reported_survivors,
        "dev_reported_survivor_rate": dev_reported_rate,
        "exam_graded_total": exam_graded_total,
        "exam_passed_total": exam_passed_total,
        "exam_ungraded_complete_total": exam_ungraded_complete_total,
        "exam_open_total": exam_open_total,
        "overall_conversion_rate": overall_conv,
        "rolling_window": roll_win,
        "rolling_graded": rolling_graded,
        "rolling_passed": rolling_passed,
        "rolling_conversion_rate": rolling_conv,
        "min_graded_threshold": min_graded,
        "min_conversion_threshold": min_conv,
        "status": status,
    }


def render_exam_brake_markdown(report: dict[str, Any]) -> str:
    """Render strictly coarse aggregate lead-only conversion monitor report."""
    lines = [
        "# Lead-Only Exam Conversion Monitor (Coarse Aggregate — NEVER Feed To Stage-1 Workers)",
        "",
        f"- Status: **`{report['status']}`** (min graded: `{report['min_graded_threshold']}`, brake floor: `{_fmt_pct(report['min_conversion_threshold'])}`)",
        "",
        "| Metric | Value |",
        "|---|---:|",
        f"| Dev scientific trials | {report['dev_scientific_trials']} |",
        f"| Dev reported survivors | {report['dev_reported_survivors']} |",
        f"| Dev reported survivor rate | {_fmt_pct(report['dev_reported_survivor_rate'])} |",
        f"| Exam graded total (`EXAM_PASS` + `EXAM_FAILED`) | {report['exam_graded_total']} |",
        f"| Exam passed total (`EXAM_PASS`) | {report['exam_passed_total']} |",
        f"| Exam ungraded completions (`EXAM_COMPLETE`) | {report['exam_ungraded_complete_total']} |",
        f"| Exam open attempts | {report['exam_open_total']} |",
        f"| Overall conversion rate | {_fmt_pct(report['overall_conversion_rate'])} |",
        f"| Rolling conversion (last {report['rolling_window']}: {report['rolling_passed']}/{report['rolling_graded']}) | {_fmt_pct(report['rolling_conversion_rate'])} |",
    ]
    return "\n".join(lines) + "\n"
