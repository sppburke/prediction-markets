"""Campaign research ledger, mechanism deduplication, hard family cooling, and frontier allocator.

Keeps every completed research attempt, coordinator telemetry, governance action, strategy result,
kill reason, and AUM-tier coverage gap in a tamper-evident hash-chained dev_train ledger so every
successive research agent attacks the highest-EV uncrowded orthogonal frontier instead of repeating
dead ends or cooled families.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import tempfile
from typing import Any, Sequence

from . import preflight, registration
from .evidence import GENESIS_PREV, TrialLedger, canonical_json_bytes

AUM_TIERS_PATH = Path(__file__).resolve().parents[2] / "configs" / "aum_tiers.json"
DEFAULT_PRIORS_PATH = Path(__file__).resolve().parents[3] / "memory" / "RESEARCH_PRIORS.md"
LIVE_ALPHA_HEADING = "## How Our Live Alpha Works"
DISTILLED_LESSONS_HEADING = "## Distilled Design-Slice Round Lessons"
MAX_LIVE_ALPHA_LINES = 79
DEFAULT_DEV_LEDGER = Path(
    os.environ.get("PM_RESEARCH_LEDGER")
    or (Path(__file__).resolve().parents[2] / "ledger" / "dev_trials.jsonl")
)

# Canonical 10 orthogonal causal mechanism families mapped to AUM tiers & slots.
FRONTIER_FAMILIES = (
    ("weather_emos", "tier0", "Kalshi Weather EMOS + Intraday ASOS Nowcasting (24+ cities, 0c maker)"),
    ("crypto_15m_maker", "tier0", "Kalshi / PM US 5m & 15m Crypto 60s BRTI Averaging Skilled Maker"),
    ("metals_fix_15m", "tier0", "Kalshi KXGOLD15M / KXSILVER15M London 10:30 Gold & 12:00 Silver Fix"),
    ("intra_venue_structural_arb", "tier0", "Intra-Venue Dutch-Book Baskets & Strike-Ladder Monotonicity"),
    ("sports_sharp_pregame", "tier1", "Pre-Game Sharp-Book Sports Singles (Shin/Power Devig vs Kalshi/PM US)"),
    ("fx_fix_15m", "tier1", "Kalshi 15m FX Fixings (Tokyo 09:55 USD/JPY, WM/R 16:00 EUR/GBP)"),
    ("cross_venue_passive_basis", "tier1", "Passive-Taker Cross-Venue Basis (Kalshi <-> PM US w/ Equivalence Cert)"),
    ("semantic_proper_betting", "tier1", "Earnings Mentions & Calibrated Proper Betting on Thin Events"),
    ("kalshi_perps_cta_carry", "tier2", "Kalshi Perpetuals Multi-Speed Trend, Carry & Metals/FX Fixings"),
    ("options_implied_ladders", "tier2", "Breeden-Litzenberger SPXW/Deribit Options-Implied Strike Ladders"),
)

CANONICAL_FAMILY_IDS = frozenset(f[0] for f in FRONTIER_FAMILIES)

NON_SCIENTIFIC_VERDICTS = frozenset({
    "BLOCKED_DATA",
    "BLOCKED_INFRA",
    "BLOCKED_POWER",
})

VERDICTS = frozenset({
    "SURVIVED_DEV",
    "KILLED_FEES",
    "KILLED_MARKOUT",
    "KILLED_DELAY",
    "KILLED_LEAKAGE",
    "KILLED_CORRELATION",
    "KILLED_CAPACITY",
    "KILLED_OVERFIT",
    "NULL",
    "FAILED",
}) | NON_SCIENTIFIC_VERDICTS

PROVENANCE_VALUES = frozenset({
    "unspecified",
    "paper",
    "autopsy",
    "structural_lead",
    "orthogonal",
    "refinement",
})

SCREEN_STAGES = frozenset({"tier0_prescreen", "full_pack"})

SCIENTIFIC_FAILURE_TAGS = frozenset({
    "fee_death",
    "markout_breach",
    "delay_decay",
    "leakage",
    "corr_gt_035",
    "capacity_wall",
    "overfit_split",
    "regime_fail",
    "margin_breach",
    "oracle_mismatch",
    "negative_gross",
    "low_power",
    "null_edge",
    "other",
})

OPERATIONAL_BLOCK_TAGS = frozenset({
    "blocked_data",
    "blocked_infra",
    "blocked_power",
})

FAILURE_TAGS = SCIENTIFIC_FAILURE_TAGS | OPERATIONAL_BLOCK_TAGS

PREVENTABLE_SCIENTIFIC_TAGS = frozenset({"oracle_mismatch", "negative_gross", "fee_death"})

MUTATION_TYPES = frozenset({
    "tier0_prescreen_guard",
    "priors_rule",
    "harness_data_unlock",
})

UNLOCK_TYPES = frozenset({
    "new_dataset",
    "new_venue_or_contract",
    "new_fee_tier",
    "autopsy_mutation",
})

VERDICT_DEFAULT_TAGS: dict[str, tuple[str, ...]] = {
    "KILLED_FEES": ("fee_death",),
    "KILLED_MARKOUT": ("markout_breach",),
    "KILLED_DELAY": ("delay_decay",),
    "KILLED_LEAKAGE": ("leakage",),
    "KILLED_CORRELATION": ("corr_gt_035",),
    "KILLED_CAPACITY": ("capacity_wall",),
    "KILLED_OVERFIT": ("overfit_split",),
    "NULL": ("null_edge",),
    "FAILED": ("other",),
    "BLOCKED_DATA": ("blocked_data",),
    "BLOCKED_INFRA": ("blocked_infra",),
    "BLOCKED_POWER": ("blocked_power",),
}

EXAM_EVENT_TYPES = frozenset({"EXAM_START", "EXAM_PASS", "EXAM_FAILED", "EXAM_COMPLETE"})


def verify_records_chain(recs: Sequence[dict[str, Any]]) -> tuple[bool, str]:
    """Verify hash-chain integrity over a single captured ledger snapshot."""
    prev = GENESIS_PREV
    for idx, rec in enumerate(recs, start=1):
        if rec.get("seq") != idx:
            return False, f"Sequence mismatch at line {idx}: got {rec.get('seq')}"
        if rec.get("prev_hash") != prev:
            return False, f"prev_hash broken at seq {idx}"
        expected = TrialLedger._record_hash({k: v for k, v in rec.items() if k != "record_hash"})
        if rec.get("record_hash") != expected:
            return False, f"record_hash tamper detected at seq {idx}"
        prev = expected
    return True, f"OK ({len(recs)} records)"


def load_aum_config(path: Path = AUM_TIERS_PATH) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


def resolve_recursive_config(aum_config: dict[str, Any] | None = None) -> dict[str, Any]:
    """Resolve recursive_loop settings from aum_config, falling back once to canonical aum_tiers.json."""
    canonical = load_aum_config()["recursive_loop"]
    if aum_config is None or not isinstance(aum_config.get("recursive_loop"), dict):
        return dict(canonical)
    merged = dict(canonical)
    merged.update(aum_config["recursive_loop"])
    return merged


def _validate_wall_seconds(wall_seconds: float | None) -> float | None:
    if wall_seconds is None:
        return None
    if isinstance(wall_seconds, bool) or not isinstance(wall_seconds, (int, float)):
        raise ValueError(f"wall_seconds must be a finite number >= 0, got {wall_seconds!r}")
    val = float(wall_seconds)
    if not math.isfinite(val) or val < 0.0:
        raise ValueError(f"wall_seconds must be a finite number >= 0, got {wall_seconds!r}")
    return val


def _validate_tokens_used(tokens_used: int | None) -> int | None:
    if tokens_used is None:
        return None
    if isinstance(tokens_used, bool) or not isinstance(tokens_used, int) or tokens_used < 0:
        raise ValueError(f"tokens_used must be an integer >= 0, got {tokens_used!r}")
    return tokens_used


def _validate_and_normalize_tags(
    verdict: str,
    failure_tags: Sequence[str] | None,
    *,
    is_preflight: bool = False,
) -> list[str] | None:
    if failure_tags is None:
        return None
    if isinstance(failure_tags, (str, bytes)):
        raise ValueError("failure_tags must be a sequence of tag strings, not a bare string")
    deduped = list(dict.fromkeys(str(t).strip() for t in failure_tags))
    if any(not t for t in deduped):
        raise ValueError("failure_tags must not contain empty tags")
    if verdict == "SURVIVED_DEV":
        if deduped:
            raise ValueError(f"SURVIVED_DEV cannot carry failure_tags: {deduped}")
        return []
    if is_preflight or verdict in NON_SCIENTIFIC_VERDICTS:
        bad = [t for t in deduped if t not in OPERATIONAL_BLOCK_TAGS]
        if bad:
            raise ValueError(
                f"Operational verdict {verdict!r} accepts only OPERATIONAL_BLOCK_TAGS "
                f"({sorted(OPERATIONAL_BLOCK_TAGS)}), got {bad}"
            )
        return deduped
    bad = [t for t in deduped if t not in SCIENTIFIC_FAILURE_TAGS]
    if bad:
        raise ValueError(
            f"Scientific verdict {verdict!r} accepts only SCIENTIFIC_FAILURE_TAGS, got {bad}"
        )
    return deduped


def effective_failure_tags(verdict: str, failure_tags: Sequence[str] | None) -> tuple[str, ...]:
    """Resolve effective deduplicated tags: survivors yield (); non-survivors default only when None."""
    if verdict == "SURVIVED_DEV":
        return ()
    if failure_tags is None:
        return VERDICT_DEFAULT_TAGS[verdict]
    return tuple(dict.fromkeys(str(t) for t in failure_tags))


def extract_live_alpha_section(priors_path: str | Path = DEFAULT_PRIORS_PATH) -> str:
    """Read the pinned dev-train-only 'How Our Live Alpha Works' section (< 80 lines)."""
    p = Path(priors_path)
    if not p.is_file():
        return ""
    lines = p.read_text(encoding="utf-8").splitlines()
    start = None
    for idx, line in enumerate(lines):
        if line.strip() == LIVE_ALPHA_HEADING:
            start = idx
            break
    if start is None:
        return ""
    out = [lines[start]]
    for line in lines[start + 1 :]:
        if line.startswith("## "):
            break
        out.append(line)
    section = "\n".join(out).strip()
    if len(out) > MAX_LIVE_ALPHA_LINES:
        raise ValueError(
            f"{LIVE_ALPHA_HEADING} in {p} is {len(out)} lines (must stay <= {MAX_LIVE_ALPHA_LINES} lines)"
        )
    leaks = registration.find_oos_leaks(section)
    if leaks:
        raise PermissionError(f"OOS/holdout leak detected in {p}: {', '.join(leaks)}")
    return section


def append_design_lesson(
    priors_path: str | Path,
    *,
    trial_id: str,
    family: str,
    verdict: str,
    lesson: str,
) -> bool:
    """Atomically append one verified design-slice lesson to shared RESEARCH_PRIORS.md."""
    clean_lesson = " ".join(lesson.strip().splitlines()).strip()
    if not clean_lesson:
        raise ValueError("Design-slice lesson must be non-empty")
    leaks = registration.find_oos_leaks(clean_lesson)
    if leaks:
        raise PermissionError(f"Refused to append OOS/holdout leak to priors: {', '.join(leaks)}")

    p = Path(priors_path)
    if p.is_symlink():
        raise ValueError(f"Refusing to write symlinked priors file: {p}")
    p.parent.mkdir(parents=True, exist_ok=True)
    lock_path = p.with_suffix(p.suffix + ".lock")
    bullet = f"- `{trial_id}` (`{family}` -> `{verdict}`): {clean_lesson}"
    with lock_path.open("a+", encoding="utf-8") as lf:
        fcntl.flock(lf.fileno(), fcntl.LOCK_EX)
        try:
            text = p.read_text(encoding="utf-8") if p.exists() else f"# Research Priors\n\n{DISTILLED_LESSONS_HEADING}\n"
            lines = text.splitlines()
            sec_idx = next((i for i, ln in enumerate(lines) if ln.strip() == DISTILLED_LESSONS_HEADING), None)
            if sec_idx is None:
                new_text = text.rstrip() + f"\n\n{DISTILLED_LESSONS_HEADING}\n\n{bullet}\n"
            else:
                ins_idx = len(lines)
                for j in range(sec_idx + 1, len(lines)):
                    if lines[j].startswith("## "):
                        ins_idx = j
                        break
                section_slice = "\n".join(lines[sec_idx:ins_idx])
                if f"- `{trial_id}` (" in section_slice:
                    return False
                while ins_idx > sec_idx + 1 and not lines[ins_idx - 1].strip():
                    ins_idx -= 1
                if ins_idx == sec_idx + 1:
                    lines.insert(ins_idx, "")
                    ins_idx += 1
                lines.insert(ins_idx, bullet)
                new_text = "\n".join(lines).rstrip() + "\n"
            tmp_name: str | None = None
            try:
                with tempfile.NamedTemporaryFile(
                    mode="w",
                    encoding="utf-8",
                    dir=p.parent,
                    prefix=f".{p.name}.",
                    suffix=".tmp",
                    delete=False,
                ) as tf:
                    tf.write(new_text)
                    tmp_name = tf.name
                os.replace(tmp_name, p)
                tmp_name = None
            finally:
                if tmp_name is not None and os.path.exists(tmp_name):
                    os.unlink(tmp_name)
            return True
        finally:
            fcntl.flock(lf.fileno(), fcntl.LOCK_UN)


def _flatten_strings(obj: Any) -> str:
    """Recursively extract raw unescaped strings from nested JSON-like metrics for OOS leak checks."""
    parts: list[str] = []
    if isinstance(obj, str):
        parts.append(obj)
    elif isinstance(obj, dict):
        for k, v in obj.items():
            parts.append(str(k))
            parts.append(_flatten_strings(v))
    elif isinstance(obj, (list, tuple)):
        for item in obj:
            parts.append(_flatten_strings(item))
    return "\n".join(p for p in parts if p)


def mechanism_fingerprint(mechanism_key: str, venue: str, asset_class: str, params: dict[str, Any]) -> str:
    payload = {
        "mechanism_key": mechanism_key.strip().lower(),
        "venue": venue.strip().lower(),
        "asset_class": asset_class.strip().lower(),
        "params": params,
    }
    return hashlib.sha256(canonical_json_bytes(payload)).hexdigest()[:16]


def _canonical_record_fingerprint(payload: dict[str, Any]) -> str:
    mkey = payload.get("mechanism_key")
    venue = payload.get("venue")
    asset_class = payload.get("asset_class")
    params = payload.get("params")
    if (
        isinstance(mkey, str)
        and mkey.strip()
        and isinstance(venue, str)
        and venue.strip()
        and isinstance(asset_class, str)
        and asset_class.strip()
        and isinstance(params, dict)
    ):
        return mechanism_fingerprint(mkey, venue, asset_class, params)
    return str(payload.get("fingerprint", ""))


class CampaignLedger:
    """Dev-train-safe research campaign ledger, hard cooling gate, and next-agent frontier allocator."""

    def __init__(self, path: str | Path = DEFAULT_DEV_LEDGER, *, aum_config: dict[str, Any] | None = None) -> None:
        self.ledger = TrialLedger(path)
        self.aum_config = aum_config or load_aum_config()
        self.recursive_cfg = resolve_recursive_config(self.aum_config)

    def closed_dead_ends(self) -> dict[str, str]:
        return {item["key"]: item["reason"] for item in self.aum_config.get("closed_dead_ends", [])}

    def reduce_history(self, recs: Sequence[dict[str, Any]] | None = None) -> dict[str, Any]:
        """Single chronological dev-only ledger reducer shared by reserve, complete, frontier, and scorecard."""
        records = list(self.ledger.read_all()) if recs is None else list(recs)
        auto_cool_streak = int(self.recursive_cfg["auto_cool_null_streak"])

        by_id: dict[str, dict[str, Any]] = {}
        preflight_blocks: list[dict[str, Any]] = []
        closed_attempts: list[dict[str, Any]] = []
        completion_order: list[tuple[str, str]] = []

        fam_streak: dict[str, int] = {}
        fam_cooled: dict[str, bool] = {}
        last_mutation_seq: dict[str, int] = {}
        autopsied_trials: set[str] = set()
        last_retro_sci_count = 0

        completed_scientific_count = 0
        max_assigned_study_index_s = 0

        for idx, rec in enumerate(records, start=1):
            ev = str(rec.get("event", ""))
            seq = int(rec.get("seq", idx))
            p = rec.get("payload", {}) if isinstance(rec.get("payload"), dict) else {}

            if ev.startswith("EXAM_"):
                raise PermissionError(f"Development ledger must not contain exam event {ev!r} (seq={seq})")

            if ev == "FAMILY_UNLOCKED":
                fam = str(p.get("family", ""))
                fam_cooled[fam] = False
                fam_streak[fam] = 0
                continue
            if ev == "PIPELINE_MUTATION":
                tag = str(p.get("failure_tag", ""))
                if tag:
                    last_mutation_seq[tag] = seq
                continue
            if ev == "AUTOPSY_COMPLETED":
                src_tid = str(p.get("source_trial_id", ""))
                if src_tid:
                    autopsied_trials.add(src_tid)
                continue
            if ev == "RETROSPECTIVE_COMPLETED":
                last_retro_sci_count = completed_scientific_count
                continue

            if ev == "PREFLIGHT_BLOCKED":
                verdict = str(p.get("verdict", "BLOCKED_DATA"))
                raw_tags = p.get("failure_tags") if "failure_tags" in p else None
                eff_tags = effective_failure_tags(verdict, raw_tags)
                entry = {
                    "seq": seq,
                    "kind": "preflight_blocked",
                    "trial_id": str(p.get("trial_id", "")),
                    "family": str(p.get("family", "")),
                    "verdict": verdict,
                    "provenance": str(p.get("provenance") or "unspecified"),
                    "screen_stage": "preflight",
                    "wall_seconds": p.get("wall_seconds"),
                    "tokens_used": p.get("tokens_used"),
                    "failure_tags": list(raw_tags) if isinstance(raw_tags, list) else None,
                    "effective_tags": eff_tags,
                    "near_miss": False,
                    "is_scientific": False,
                }
                preflight_blocks.append({"seq": seq, **p})
                closed_attempts.append(entry)
                continue

            tid = p.get("trial_id")
            if not tid:
                continue

            if ev == "PRE_REGISTERED":
                assigned_s = p.get("assigned_study_index_s")
                if isinstance(assigned_s, int) and not isinstance(assigned_s, bool) and assigned_s > max_assigned_study_index_s:
                    max_assigned_study_index_s = assigned_s
                by_id[tid] = {
                    **p,
                    "seq": seq,
                    "canonical_fingerprint": _canonical_record_fingerprint(p),
                    "pack_dir": p.get("pack_dir"),
                    "provenance": str(p.get("provenance") or "unspecified"),
                    "screen_stage": str(p.get("screen_stage") or "full_pack"),
                    "assigned_study_index_s": assigned_s,
                    "status": "OPEN",
                    "terminal_seq": None,
                    "verdict": None,
                    "dev_metrics": {},
                    "kill_reason": "",
                    "lessons_learned": "",
                    "registration_sha256": "",
                    "registration_verified": False,
                    "wall_seconds": None,
                    "tokens_used": None,
                    "failure_tags": None,
                    "effective_tags": (),
                    "near_miss": False,
                }
            elif tid in by_id and ev in ("COMPLETED", "KILLED", "FAILED"):
                # Canonical dev terminals close a trial exactly once; ignore legacy aliases or duplicates.
                if by_id[tid]["status"] != "OPEN":
                    continue
                verdict = str(p.get("verdict", ""))
                raw_tags = p.get("failure_tags") if "failure_tags" in p else None
                eff_tags = effective_failure_tags(verdict, raw_tags) if verdict in VERDICTS else ()
                term_stage = str(p.get("screen_stage") or by_id[tid]["screen_stage"] or "full_pack")
                by_id[tid].update({
                    "status": ev,
                    "terminal_seq": seq,
                    "verdict": verdict,
                    "dev_metrics": p.get("dev_metrics", {}),
                    "kill_reason": p.get("kill_reason", ""),
                    "lessons_learned": p.get("lessons_learned", ""),
                    "registration_sha256": p.get("registration_sha256", ""),
                    "registration_verified": bool(p.get("registration_verified", False)),
                    "wall_seconds": p.get("wall_seconds"),
                    "tokens_used": p.get("tokens_used"),
                    "failure_tags": list(raw_tags) if isinstance(raw_tags, list) else None,
                    "effective_tags": eff_tags,
                    "near_miss": bool(p.get("near_miss", False)),
                    "screen_stage": term_stage,
                })
                completion_order.append((tid, verdict))
                is_sci = verdict not in NON_SCIENTIFIC_VERDICTS
                closed_attempts.append({
                    "seq": seq,
                    "kind": "scientific" if is_sci else "reserved_blocked",
                    "trial_id": tid,
                    "family": str(by_id[tid].get("family", "")),
                    "verdict": verdict,
                    "provenance": by_id[tid]["provenance"],
                    "screen_stage": term_stage,
                    "wall_seconds": by_id[tid]["wall_seconds"],
                    "tokens_used": by_id[tid]["tokens_used"],
                    "failure_tags": by_id[tid]["failure_tags"],
                    "effective_tags": eff_tags,
                    "near_miss": by_id[tid]["near_miss"],
                    "is_scientific": is_sci,
                })
                if is_sci:
                    completed_scientific_count += 1
                    fam = str(by_id[tid].get("family", ""))
                    if verdict == "SURVIVED_DEV":
                        # Latched cooling cannot be cleared implicitly by a late-closing concurrent survivor.
                        if not fam_cooled.get(fam, False):
                            fam_streak[fam] = 0
                    else:
                        fam_streak[fam] = fam_streak.get(fam, 0) + 1
                        if fam_streak[fam] >= auto_cool_streak:
                            fam_cooled[fam] = True

        open_trial_ids = sorted(tid for tid, row in by_id.items() if row["status"] == "OPEN")
        return {
            "by_id": by_id,
            "open_trial_ids": open_trial_ids,
            "preflight_blocks": preflight_blocks,
            "closed_attempts": closed_attempts,
            "completion_order": completion_order,
            "fam_streak": fam_streak,
            "fam_cooled": fam_cooled,
            "completed_scientific_count": completed_scientific_count,
            "max_assigned_study_index_s": max_assigned_study_index_s,
            "last_mutation_seq": last_mutation_seq,
            "autopsied_trials": autopsied_trials,
            "last_retro_sci_count": last_retro_sci_count,
        }

    def compute_action_queues(self, hist: dict[str, Any]) -> dict[str, Any]:
        """Compute dev_train-only recursive action queues from reduced campaign history."""
        mut_thr = int(self.recursive_cfg["forced_mutation_threshold"])
        retro_cadence = int(self.recursive_cfg["retrospective_cadence"])
        last_mut = hist["last_mutation_seq"]

        sci_total: dict[str, int] = {}
        sci_since: dict[str, int] = {}
        ops_total: dict[str, int] = {}
        ops_since: dict[str, int] = {}

        for att in hist["closed_attempts"]:
            seq = att["seq"]
            tags = att["effective_tags"]
            if att["is_scientific"]:
                if att["verdict"] == "SURVIVED_DEV":
                    continue
                for tag in tags:
                    if tag not in SCIENTIFIC_FAILURE_TAGS:
                        continue
                    sci_total[tag] = sci_total.get(tag, 0) + 1
                    if seq > last_mut.get(tag, 0):
                        sci_since[tag] = sci_since.get(tag, 0) + 1
            else:
                for tag in tags:
                    if tag not in OPERATIONAL_BLOCK_TAGS:
                        continue
                    ops_total[tag] = ops_total.get(tag, 0) + 1
                    if seq > last_mut.get(tag, 0):
                        ops_since[tag] = ops_since.get(tag, 0) + 1

        forced_mutations_due = [
            {"failure_tag": tag, "count_since_last_mutation": cnt, "threshold": mut_thr}
            for tag, cnt in sorted(sci_since.items(), key=lambda kv: (-kv[1], kv[0]))
            if cnt >= mut_thr
        ]
        operational_block_alerts = [
            {"failure_tag": tag, "count_since_last_mutation": cnt, "threshold": mut_thr}
            for tag, cnt in sorted(ops_since.items(), key=lambda kv: (-kv[1], kv[0]))
            if cnt >= mut_thr
        ]
        near_miss_autopsies_due = [
            {
                "trial_id": att["trial_id"],
                "family": att["family"],
                "verdict": att["verdict"],
                "seq": att["seq"],
            }
            for att in hist["closed_attempts"]
            if att["is_scientific"]
            and att["near_miss"]
            and att["trial_id"] not in hist["autopsied_trials"]
        ]
        sci_since_retro = hist["completed_scientific_count"] - hist["last_retro_sci_count"]
        return {
            "scientific_failure_counts": dict(sorted(sci_total.items())),
            "scientific_since_last_mutation": dict(sorted(sci_since.items())),
            "operational_block_counts": dict(sorted(ops_total.items())),
            "operational_since_last_mutation": dict(sorted(ops_since.items())),
            "forced_mutations_due": forced_mutations_due,
            "operational_block_alerts": operational_block_alerts,
            "near_miss_autopsies_due": near_miss_autopsies_due,
            "scientific_trials_since_last_retrospective": sci_since_retro,
            "retrospective_cadence": retro_cadence,
            "retrospective_due": sci_since_retro >= retro_cadence,
        }

    def reserve(
        self,
        *,
        trial_id: str,
        pack_id: str,
        mechanism_key: str,
        family: str,
        venue: str,
        asset_class: str,
        aum_tier: str,
        params: dict[str, Any],
        hypothesis_summary: str,
        literature_refs: list[str],
        pack_dir: str | Path,
        batch_dir: str | Path,
        assignment: str | Path,
        execution_profile_sha256: str = "",
        provenance: str = "unspecified",
        screen_stage: str = "full_pack",
    ) -> dict[str, Any]:
        """Atomically pre-register a Stage-1 dev_train trial (scout or full_pack) under exclusive flock."""
        dead = self.closed_dead_ends()
        if mechanism_key in dead:
            raise ValueError(f"Mechanism {mechanism_key!r} is a closed dead-end: {dead[mechanism_key]}")
        if family not in CANONICAL_FAMILY_IDS:
            raise ValueError(f"Unknown family {family!r}; expected one of {sorted(CANONICAL_FAMILY_IDS)}")
        if provenance not in PROVENANCE_VALUES:
            raise ValueError(f"Unknown provenance {provenance!r}; expected one of {sorted(PROVENANCE_VALUES)}")
        if screen_stage not in SCREEN_STAGES:
            raise ValueError(f"Unknown screen_stage {screen_stage!r}; expected one of {sorted(SCREEN_STAGES)}")
        active_tier = self.aum_config.get("active_tier")
        if not isinstance(active_tier, str) or not active_tier.strip():
            raise ValueError("aum_tiers.json must define a non-empty active_tier")
        tier_obj = next((t for t in self.aum_config.get("tiers", []) if t.get("id") == aum_tier), None)
        if tier_obj is None:
            raise ValueError(f"Unknown aum_tier {aum_tier!r}")
        if aum_tier != active_tier:
            raise ValueError(f"aum_tier {aum_tier!r} is locked; active_tier is {active_tier!r}")
        raw_fams = tier_obj.get("authorized_families")
        if not isinstance(raw_fams, list) or not raw_fams:
            raise ValueError(f"Tier {aum_tier!r} must define non-empty authorized_families")
        auth_fams = set(raw_fams)
        if "all_domestic_capped" not in auth_fams and family not in auth_fams:
            raise ValueError(
                f"Family {family!r} is not authorized in {aum_tier!r}; authorized: {sorted(auth_fams)}"
            )
        if not isinstance(params, dict):
            raise ValueError("params must be a JSON object mapping parameter names to values")
        if len(params) > 2:
            raise ValueError(f"Free-parameter cap exceeded: {len(params)} > 2 ({sorted(params.keys())})")
        leaks = registration.find_oos_leaks(hypothesis_summary)
        if leaks:
            raise PermissionError(f"OOS/holdout leak in hypothesis_summary: {', '.join(leaks)}")
        pdir = Path(pack_dir)
        if pdir.name != pack_id:
            raise ValueError(f"pack_dir basename {pdir.name!r} must match pack_id {pack_id!r}")
        registration.assert_mechanism_first(pdir)

        resolved_pack_dir = str(pdir.resolve())
        fp = mechanism_fingerprint(mechanism_key, venue, asset_class, params)
        auto_cool_streak = int(self.recursive_cfg["auto_cool_null_streak"])

        # Only the final duplicate, cooling and index checks need the append lock.
        result = preflight.verify_assignment(
            batch_dir, assignment, trial_id=trial_id, pack_id=pack_id, venue=venue, screen_stage=screen_stage,
        )
        if not result.passed:
            code = result.reasons[0]
            verdict = "BLOCKED_INFRA" if code == "PREFLIGHT_INFRA_FAILURE" else "BLOCKED_DATA"
            record = self.record_preflight_block(
                trial_id=trial_id, pack_id=pack_id, mechanism_key=mechanism_key,
                family=family, venue=venue, asset_class=asset_class, aum_tier=aum_tier,
                params=params, provenance=provenance, block_reason=code, verdict=verdict,
                failure_tags=[verdict.lower()],
            )
            raise preflight.AssignmentBlocked(record, result.exit_code)

        payload: dict[str, Any] = {
            "batch_id": result.batch_id,
            "preflight_sha256": result.preflight_sha256,
            "assignment_sha256": result.assignment_sha256,
            "trial_id": trial_id,
            "pack_id": pack_id,
            "pack_dir": resolved_pack_dir,
            "mechanism_key": mechanism_key,
            "family": family,
            "venue": venue,
            "asset_class": asset_class,
            "aum_tier": aum_tier,
            "fingerprint": fp,
            "params": params,
            "hypothesis_summary": hypothesis_summary,
            "literature_refs": literature_refs,
            "provenance": provenance,
            "screen_stage": screen_stage,
        }
        if execution_profile_sha256:
            payload["execution_profile_sha256"] = execution_profile_sha256.lower()

        def _validate(recs: list[dict[str, Any]]) -> None:
            hist = self.reduce_history(recs)
            if trial_id in hist["by_id"]:
                raise ValueError(f"Duplicate trial_id: {trial_id!r}")
            if hist["fam_cooled"].get(family, False):
                raise ValueError(
                    f"Family {family!r} is auto-cooled after {auto_cool_streak} consecutive scientific failures; "
                    "record an explicit FAMILY_UNLOCKED event before reserving"
                )
            for prev_tid, prev_row in hist["by_id"].items():
                if prev_row["canonical_fingerprint"] != fp:
                    continue
                prev_verdict = prev_row.get("verdict")
                if prev_verdict not in NON_SCIENTIFIC_VERDICTS:
                    raise ValueError(
                        f"Duplicate mechanism/param fingerprint {fp} already reserved by trial {prev_tid!r} "
                        f"(verdict={prev_verdict or 'OPEN'})"
                    )
            assigned_s = (
                max(
                    hist["completed_scientific_count"] + len(hist["open_trial_ids"]),
                    hist["max_assigned_study_index_s"],
                )
                + 1
            )
            payload["assigned_study_index_s"] = assigned_s

        return self.ledger.locked_append("PRE_REGISTERED", payload, validate=_validate)

    def record_preflight_block(
        self,
        *,
        trial_id: str,
        pack_id: str,
        mechanism_key: str,
        family: str,
        venue: str,
        asset_class: str,
        aum_tier: str,
        params: dict[str, Any],
        block_reason: str,
        verdict: str = "BLOCKED_DATA",
        provenance: str = "unspecified",
        wall_seconds: float | None = None,
        tokens_used: int | None = None,
        failure_tags: Sequence[str] | None = None,
    ) -> dict[str, Any]:
        """Record a pre-reservation preflight block without consuming a scientific trial or blocking retries."""
        if verdict not in NON_SCIENTIFIC_VERDICTS:
            raise ValueError(f"record_preflight_block requires a non-scientific verdict, got {verdict!r}")
        if family not in CANONICAL_FAMILY_IDS:
            raise ValueError(f"Unknown family {family!r}; expected one of {sorted(CANONICAL_FAMILY_IDS)}")
        if provenance not in PROVENANCE_VALUES:
            raise ValueError(f"Unknown provenance {provenance!r}; expected one of {sorted(PROVENANCE_VALUES)}")
        wall_val = _validate_wall_seconds(wall_seconds)
        tok_val = _validate_tokens_used(tokens_used)
        norm_tags = _validate_and_normalize_tags(verdict, failure_tags, is_preflight=True)
        leaks = registration.find_oos_leaks(block_reason)
        if leaks:
            raise PermissionError(f"OOS/holdout leak in block_reason: {', '.join(leaks)}")
        fp = mechanism_fingerprint(mechanism_key, venue, asset_class, params)
        payload: dict[str, Any] = {
            "trial_id": trial_id,
            "pack_id": pack_id,
            "mechanism_key": mechanism_key,
            "family": family,
            "venue": venue,
            "asset_class": asset_class,
            "aum_tier": aum_tier,
            "fingerprint": fp,
            "params": params,
            "verdict": verdict,
            "kill_reason": block_reason,
            "lessons_learned": block_reason,
            "provenance": provenance,
        }
        if wall_val is not None:
            payload["wall_seconds"] = wall_val
        if tok_val is not None:
            payload["tokens_used"] = tok_val
        if norm_tags is not None:
            payload["failure_tags"] = norm_tags
        return self.ledger.locked_append("PREFLIGHT_BLOCKED", payload, validate=self.reduce_history)

    def complete(
        self,
        *,
        trial_id: str,
        verdict: str,
        dev_metrics: dict[str, Any],
        kill_reason: str = "",
        lessons_learned: str = "",
        registration_sha256: str = "",
        wall_seconds: float | None = None,
        tokens_used: int | None = None,
        failure_tags: Sequence[str] | None = None,
        near_miss: bool = False,
        screen_stage: str | None = None,
        pack_dir: str | Path | None = None,
    ) -> dict[str, Any]:
        """Atomically record terminal dev_train result for an open reservation under exclusive flock."""
        if verdict not in VERDICTS:
            raise ValueError(f"Invalid verdict {verdict!r}; expected one of {sorted(VERDICTS)}")
        if screen_stage is not None and screen_stage not in SCREEN_STAGES:
            raise ValueError(f"Unknown screen_stage {screen_stage!r}; expected one of {sorted(SCREEN_STAGES)}")
        if not isinstance(near_miss, bool):
            raise ValueError("near_miss must be a boolean")
        if near_miss and (verdict == "SURVIVED_DEV" or verdict in NON_SCIENTIFIC_VERDICTS):
            raise ValueError(f"near_miss=True is forbidden for verdict {verdict!r}")
        wall_val = _validate_wall_seconds(wall_seconds)
        tok_val = _validate_tokens_used(tokens_used)
        norm_tags = _validate_and_normalize_tags(verdict, failure_tags)

        for field_name, field_val in (
            ("kill_reason", kill_reason),
            ("lessons_learned", lessons_learned),
            ("dev_metrics", _flatten_strings(dev_metrics)),
        ):
            leaks = registration.find_oos_leaks(field_val)
            if leaks:
                raise PermissionError(f"OOS/holdout leak in {field_name}: {', '.join(leaks)}")

        event = "COMPLETED" if verdict == "SURVIVED_DEV" else ("FAILED" if verdict == "FAILED" else "KILLED")
        payload: dict[str, Any] = {
            "trial_id": trial_id,
            "verdict": verdict,
            "dev_metrics": dev_metrics,
            "kill_reason": kill_reason,
            "lessons_learned": lessons_learned,
            "registration_sha256": registration_sha256,
        }
        if wall_val is not None:
            payload["wall_seconds"] = wall_val
        if tok_val is not None:
            payload["tokens_used"] = tok_val
        if norm_tags is not None:
            payload["failure_tags"] = norm_tags
        if near_miss:
            payload["near_miss"] = True
        if screen_stage is not None:
            payload["screen_stage"] = screen_stage

        def _validate(recs: list[dict[str, Any]]) -> None:
            hist = self.reduce_history(recs)
            if trial_id not in hist["open_trial_ids"]:
                raise ValueError(f"trial_id {trial_id!r} is not currently open in ledger")
            res = hist["by_id"][trial_id]
            res_stage = res["screen_stage"]
            eff_stage = screen_stage or res_stage

            if verdict == "SURVIVED_DEV" and eff_stage != "full_pack":
                raise ValueError(
                    f"SURVIVED_DEV requires effective screen_stage='full_pack', got {eff_stage!r}"
                )

            if res_stage == "tier0_prescreen" and verdict == "SURVIVED_DEV":
                if pack_dir is None:
                    raise ValueError(
                        "A tier0_prescreen reservation cannot close as SURVIVED_DEV without "
                        "screen_stage='full_pack' and reservation-bound pack_dir manifest verification"
                    )

            if pack_dir is not None:
                recorded_dir = res.get("pack_dir")
                if not isinstance(recorded_dir, str) or not recorded_dir:
                    raise ValueError(
                        f"Legacy reservation {trial_id!r} lacks recorded pack_dir; "
                        "omit pack_dir for unverified legacy completion"
                    )
                supplied_resolved = str(Path(pack_dir).resolve())
                if supplied_resolved != recorded_dir:
                    raise ValueError(
                        f"Supplied pack_dir {supplied_resolved!r} does not match reserved pack_dir {recorded_dir!r}"
                    )
                registration.verify_registration_manifest(pack_dir)
                manifest_sha = hashlib.sha256((Path(pack_dir) / "REGISTRATION.sha256").read_bytes()).hexdigest()
                if registration_sha256 and registration_sha256.lower() != manifest_sha:
                    raise ValueError(
                        f"Caller registration_sha256 {registration_sha256!r} disagrees with verified "
                        f"REGISTRATION.sha256 digest {manifest_sha!r}"
                    )
                payload["registration_sha256"] = manifest_sha
                payload["registration_verified"] = True

        return self.ledger.locked_append(event, payload, validate=_validate)

    def record_family_unlock(
        self,
        family: str,
        unlock_type: str,
        reason: str,
        *,
        ref_id: str = "",
    ) -> dict[str, Any]:
        """Explicitly clear hard auto-cooling on a family while preserving cumulative study counts."""
        if family not in CANONICAL_FAMILY_IDS:
            raise ValueError(f"Unknown family {family!r}; expected one of {sorted(CANONICAL_FAMILY_IDS)}")
        if unlock_type not in UNLOCK_TYPES:
            raise ValueError(f"Unknown unlock_type {unlock_type!r}; expected one of {sorted(UNLOCK_TYPES)}")
        if not reason.strip():
            raise ValueError("Unlock reason must be non-empty")
        for field_name, val in (("reason", reason), ("ref_id", ref_id)):
            leaks = registration.find_oos_leaks(val)
            if leaks:
                raise PermissionError(f"OOS/holdout leak in {field_name}: {', '.join(leaks)}")
        return self.ledger.locked_append(
            "FAMILY_UNLOCKED",
            {
                "family": family,
                "unlock_type": unlock_type,
                "reason": reason.strip(),
                "ref_id": ref_id.strip(),
            },
            validate=self.reduce_history,
        )

    def record_pipeline_mutation(
        self,
        failure_tag: str,
        mutation_type: str,
        summary: str,
        *,
        ref_id: str = "",
    ) -> dict[str, Any]:
        """Record a verified structural pipeline mutation addressing a recurring failure mode."""
        if failure_tag not in FAILURE_TAGS:
            raise ValueError(f"Unknown failure_tag {failure_tag!r}; expected one of {sorted(FAILURE_TAGS)}")
        if mutation_type not in MUTATION_TYPES:
            raise ValueError(f"Unknown mutation_type {mutation_type!r}; expected one of {sorted(MUTATION_TYPES)}")
        if not summary.strip():
            raise ValueError("Mutation summary must be non-empty")
        for field_name, val in (("summary", summary), ("ref_id", ref_id)):
            leaks = registration.find_oos_leaks(val)
            if leaks:
                raise PermissionError(f"OOS/holdout leak in {field_name}: {', '.join(leaks)}")
        return self.ledger.locked_append(
            "PIPELINE_MUTATION",
            {
                "failure_tag": failure_tag,
                "mutation_type": mutation_type,
                "summary": summary.strip(),
                "ref_id": ref_id.strip(),
            },
            validate=self.reduce_history,
        )

    def record_autopsy_completed(
        self,
        source_trial_id: str,
        summary: str,
        *,
        spawned_trial_id: str = "",
        mutation_ref: str = "",
    ) -> dict[str, Any]:
        """Record completion of a path-level forensic autopsy for an existing closed trial."""
        if not source_trial_id.strip():
            raise ValueError("source_trial_id must be non-empty")
        if not summary.strip():
            raise ValueError("Autopsy summary must be non-empty")
        for field_name, val in (
            ("summary", summary),
            ("spawned_trial_id", spawned_trial_id),
            ("mutation_ref", mutation_ref),
        ):
            leaks = registration.find_oos_leaks(val)
            if leaks:
                raise PermissionError(f"OOS/holdout leak in {field_name}: {', '.join(leaks)}")

        def _validate(recs: list[dict[str, Any]]) -> None:
            hist = self.reduce_history(recs)
            row = hist["by_id"].get(source_trial_id)
            if row is None or row["status"] == "OPEN":
                raise ValueError(f"source_trial_id {source_trial_id!r} must refer to a closed trial in ledger")

        return self.ledger.locked_append(
            "AUTOPSY_COMPLETED",
            {
                "source_trial_id": source_trial_id.strip(),
                "summary": summary.strip(),
                "spawned_trial_id": spawned_trial_id.strip(),
                "mutation_ref": mutation_ref.strip(),
            },
            validate=_validate,
        )

    def record_retrospective(
        self,
        summary: str,
        *,
        window_trials: int | None = None,
        proposals: Sequence[str] = (),
    ) -> dict[str, Any]:
        """Record a scheduled dev-only pipeline retrospective checkpoint."""
        wt = int(self.recursive_cfg["retrospective_cadence"]) if window_trials is None else window_trials
        if isinstance(wt, bool) or not isinstance(wt, int) or wt < 1:
            raise ValueError(f"window_trials must be an integer >= 1, got {wt!r}")
        if not summary.strip():
            raise ValueError("Retrospective summary must be non-empty")
        prop_list = [str(p).strip() for p in proposals if str(p).strip()]
        for field_name, val in (("summary", summary), ("proposals", "\n".join(prop_list))):
            leaks = registration.find_oos_leaks(val)
            if leaks:
                raise PermissionError(f"OOS/holdout leak in {field_name}: {', '.join(leaks)}")
        return self.ledger.locked_append(
            "RETROSPECTIVE_COMPLETED",
            {
                "window_trials": wt,
                "summary": summary.strip(),
                "proposals": prop_list,
            },
            validate=self.reduce_history,
        )

    def summarize(self, *, worker_count: int = 10) -> dict[str, Any]:
        """Aggregate completed trials, survivors, hard-cooled streaks, alerts, and active-tier UCB1 frontier."""
        if worker_count < 1:
            raise ValueError("worker_count must be >= 1")
        snapshot = self.ledger.read_all()
        ok_chain, chain_msg = verify_records_chain(snapshot)
        hist = self.reduce_history(snapshot)
        queues = self.compute_action_queues(hist)
        by_id = hist["by_id"]
        preflight_blocks = hist["preflight_blocks"]
        completion_order = hist["completion_order"]

        active_tier = str(self.aum_config.get("active_tier") or "tier0")
        tier_obj = next((t for t in self.aum_config.get("tiers", []) if t.get("id") == active_tier), None)
        raw_auth = tier_obj.get("authorized_families", []) if isinstance(tier_obj, dict) else []
        auth_fams = set(raw_auth)
        all_authorized = "all_domestic_capped" in auth_fams

        fam_stats: dict[str, dict[str, Any]] = {}
        for fam, tier, desc in FRONTIER_FAMILIES:
            eligible = all_authorized or (fam in auth_fams)
            fam_stats[fam] = {
                "family": fam,
                "tier": tier,
                "description": desc,
                "authorized_in_active_tier": eligible,
                "total": 0,
                "scientific_trials": 0,
                "blocked_trials": 0,
                "study_index_s": 0,
                "survived": 0,
                "killed": 0,
                "open": 0,
                "consecutive_nulls": hist["fam_streak"].get(fam, 0),
                "auto_cooled": hist["fam_cooled"].get(fam, False),
                "stagnation_breaker_due": hist["fam_cooled"].get(fam, False),
                "eb_posterior_yield": 0.2,
                "ucb1_bonus": 0.0,
                "voi_score": 0.0,
                "allocation_bucket": "VOI_80_RANKED" if eligible else "LOCKED_HIGHER_TIER",
                "best_sharpe": None,
                "best_trial_id": None,
            }

        for pb in preflight_blocks:
            fam = pb.get("family")
            if fam in fam_stats:
                fam_stats[fam]["blocked_trials"] += 1

        extra_historical_scientific = 0
        for tid, row in by_id.items():
            fam = row.get("family")
            if fam not in fam_stats:
                if row["status"] != "OPEN" and row["verdict"] not in NON_SCIENTIFIC_VERDICTS:
                    extra_historical_scientific += 1
                continue
            st = fam_stats[fam]
            st["total"] += 1
            if row["status"] == "OPEN":
                st["open"] += 1
            elif row["verdict"] in NON_SCIENTIFIC_VERDICTS:
                st["blocked_trials"] += 1
            elif row["verdict"] == "SURVIVED_DEV":
                st["scientific_trials"] += 1
                st["study_index_s"] += 1
                st["survived"] += 1
                sh = row["dev_metrics"].get("sharpe_ann")
                if isinstance(sh, (int, float)) and (st["best_sharpe"] is None or sh > st["best_sharpe"]):
                    st["best_sharpe"] = float(sh)
                    st["best_trial_id"] = tid
            else:
                st["scientific_trials"] += 1
                st["study_index_s"] += 1
                st["killed"] += 1

        tier_rank = {"tier0": 0, "tier1": 1, "tier2": 2}
        eligible_stats = [s for s in fam_stats.values() if s["authorized_in_active_tier"]]
        total_eligible_sci = sum(s["scientific_trials"] for s in eligible_stats)
        log_term = math.log(max(total_eligible_sci, 1) + 2.0)

        for st in fam_stats.values():
            eb_yield = (st["survived"] + 1.0) / (st["scientific_trials"] + 5.0)
            ucb_bonus = math.sqrt((2.0 * log_term) / (st["scientific_trials"] + 1.0))
            st["eb_posterior_yield"] = round(eb_yield, 4)
            st["ucb1_bonus"] = round(ucb_bonus, 4)
            if not st["authorized_in_active_tier"]:
                st["voi_score"] = 0.0
                st["allocation_bucket"] = "LOCKED_HIGHER_TIER"
            elif st["auto_cooled"]:
                st["voi_score"] = 0.0
                st["allocation_bucket"] = "AUTO_COOLED_0PCT"
            else:
                st["voi_score"] = round(eb_yield + 0.5 * ucb_bonus, 4)

        frontier = sorted(
            fam_stats.values(),
            key=lambda s: (
                0 if s["authorized_in_active_tier"] else 1,
                1 if s["auto_cooled"] else 0,
                -s["voi_score"],
                tier_rank.get(s["tier"], 9),
                s["scientific_trials"],
                s["family"],
            ),
        )

        protected_slots = max(1, math.ceil(0.20 * worker_count))
        eligible_uncooled = sorted(
            (s for s in frontier if s["authorized_in_active_tier"] and not s["auto_cooled"]),
            key=lambda s: (s["scientific_trials"], -s["ucb1_bonus"], s["family"]),
        )
        all_active_cooled = bool(eligible_stats) and not eligible_uncooled
        allocatable_exploration_slots = 0 if all_active_cooled else protected_slots
        max_tagged_fams = (
            min(protected_slots, max(1, len(eligible_uncooled) - 1))
            if len(eligible_uncooled) > 1
            else len(eligible_uncooled)
        )
        for s in eligible_uncooled[:max_tagged_fams]:
            s["allocation_bucket"] = "PROTECTED_20_EXPLORATION"

        recent_completed = [by_id[tid] for tid, _ in completion_order[-12:]]
        blocked_ids = [r["trial_id"] for r in by_id.values() if r.get("verdict") in NON_SCIENTIFIC_VERDICTS] + [
            str(pb["trial_id"]) for pb in preflight_blocks
        ]
        recursive_alerts = {
            "near_miss_autopsies_due": queues["near_miss_autopsies_due"],
            "forced_mutations_due": queues["forced_mutations_due"],
            "operational_block_alerts": queues["operational_block_alerts"],
            "retrospective_due": queues["retrospective_due"],
            "retrospective_cadence": queues["retrospective_cadence"],
            "scientific_trials_since_last_retrospective": queues["scientific_trials_since_last_retrospective"],
            "all_active_cooled": all_active_cooled,
        }
        return {
            "chain_ok": ok_chain,
            "chain_msg": chain_msg,
            "active_tier": active_tier,
            "worker_count": worker_count,
            "protected_exploration_slots": protected_slots,
            "allocatable_exploration_slots": allocatable_exploration_slots,
            "all_active_cooled": all_active_cooled,
            "total_trials": len(by_id),
            "scientific_trials": hist["completed_scientific_count"],
            "extra_historical_scientific_trials": extra_historical_scientific,
            "next_study_index_s": max(
                hist["completed_scientific_count"] + len(hist["open_trial_ids"]),
                hist["max_assigned_study_index_s"],
            )
            + 1,
            "open_trials": hist["open_trial_ids"],
            "survivors": [r for r in by_id.values() if r.get("verdict") == "SURVIVED_DEV"],
            "blocked_data_trials": blocked_ids,
            "recursive_alerts": recursive_alerts,
            "recent_lessons": [
                {
                    "trial_id": r["trial_id"],
                    "family": r["family"],
                    "verdict": r["verdict"],
                    "lesson": r["lessons_learned"] or r["kill_reason"],
                }
                for r in recent_completed
                if r.get("lessons_learned") or r.get("kill_reason")
            ],
            "frontier": frontier,
        }

    def render_frontier_brief(self, *, priors_path: str | Path = DEFAULT_PRIORS_PATH, worker_count: int = 10) -> str:
        """Generate a dev-train-safe Markdown brief pinned with live alpha anatomy first."""
        s = self.summarize(worker_count=worker_count)
        alerts = s["recursive_alerts"]
        lines = [
            "# Research Frontier Brief (Dev-Train Safe — Zero Exam/Holdout Data)",
            "",
            f"- Ledger integrity: `{s['chain_msg']}` | Active tier: `{s['active_tier']}` | Total trials: `{s['total_trials']}` (`{s['scientific_trials']}` scientific) | Open: `{len(s['open_trials'])}` | Dev survivors: `{len(s['survivors'])}` | Blocked (data/infra/power): `{len(s['blocked_data_trials'])}` | Next `study_index_s`: `{s['next_study_index_s']}`",
            f"- Allocator: **Active-Tier UCB1 80/20 + Hard Cooling** (`worker_count={s['worker_count']}`, `protected_exploration_slots={s['protected_exploration_slots']}`, `allocatable_exploration_slots={s['allocatable_exploration_slots']}`; cooled families require explicit `FAMILY_UNLOCKED`).",
            "",
        ]
        live_alpha = extract_live_alpha_section(priors_path)
        if live_alpha:
            lines.extend([live_alpha, ""])

        alert_lines: list[str] = []
        if alerts["all_active_cooled"]:
            alert_lines.append("- **ALL ACTIVE-TIER FAMILIES AUTO-COOLED:** No uncooled slots remain until an explicit `FAMILY_UNLOCKED` structural unlock is recorded.")
        if alerts["forced_mutations_due"]:
            tags_str = ", ".join(f"`{m['failure_tag']}` ({m['count_since_last_mutation']})" for m in alerts["forced_mutations_due"])
            alert_lines.append(f"- **Forced scientific mutations due:** {tags_str}")
        if alerts["operational_block_alerts"]:
            ops_str = ", ".join(f"`{m['failure_tag']}` ({m['count_since_last_mutation']})" for m in alerts["operational_block_alerts"])
            alert_lines.append(f"- **Operational block alerts (separate from scientific mutations):** {ops_str}")
        if alerts["near_miss_autopsies_due"]:
            nm_str = ", ".join(f"`{m['trial_id']}`" for m in alerts["near_miss_autopsies_due"])
            alert_lines.append(f"- **Near-miss autopsies due:** {nm_str}")
        if alerts["retrospective_due"]:
            cadence = alerts["retrospective_cadence"]
            alert_lines.append(
                f"- **{cadence}-study pipeline retrospective due:** `{alerts['scientific_trials_since_last_retrospective']}` scientific trials since last retrospective."
            )
        if alert_lines:
            lines.extend(["## Recursive Pipeline Alerts (Dev-Train Only)", "", *alert_lines, ""])

        lines.extend([
            "## Priority Frontier Queue (Active-Tier UCB1 Ranked — Attack Highest UCB1 & Protected Exploration Slots)",
            "",
            "| Priority | Tier | Family | Survived / Sci (Blocked) | Study s | UCB1 Score | Bucket | Consec. Nulls | Status | Description |",
            "|---:|---|---|---:|---:|---:|---|---:|---|---|",
        ])
        for idx, f in enumerate(s["frontier"], start=1):
            if not f["authorized_in_active_tier"]:
                status = "LOCKED (HIGHER TIER)"
            elif f["auto_cooled"]:
                status = "AUTO-COOLED / STAGNATION AUTOPSY DUE"
            elif f["scientific_trials"] == 0:
                status = "UNEXPLORED"
            else:
                status = "ACTIVE"
            lines.append(
                f"| {idx} | `{f['tier']}` | `{f['family']}` | {f['survived']} / {f['scientific_trials']} ({f['blocked_trials']}) | {f['study_index_s']} | {f['voi_score']:.4f} | `{f['allocation_bucket']}` | {f['consecutive_nulls']} | {status} | {f['description']} |"
            )
        lines.extend(["", "## Closed Dead-Ends (Never Re-Grind)", ""])
        for k, reason in self.closed_dead_ends().items():
            lines.append(f"- `{k}`: {reason}")
        if s["recent_lessons"]:
            lines.extend(["", "## Recent Lessons Learned (Avoid Repeating)", ""])
            for item in s["recent_lessons"]:
                lesson_leaks = registration.find_oos_leaks(str(item["lesson"]))
                if lesson_leaks:
                    raise PermissionError(
                        f"OOS/holdout leak detected in lesson for {item['trial_id']!r}: {', '.join(lesson_leaks)}"
                    )
                lines.append(f"- `{item['trial_id']}` (`{item['family']}` -> `{item['verdict']}`): {item['lesson']}")
        return "\n".join(lines) + "\n"
