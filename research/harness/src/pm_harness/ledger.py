"""Campaign research ledger, mechanism deduplication, stagnation breaker, and frontier allocator.

Keeps every completed research attempt, strategy result, kill reason, and AUM-tier coverage gap
in a tamper-evident hash-chained ledger so every successive research agent attacks the highest-EV
uncrowded orthogonal frontier instead of repeating dead ends or correlated cousins.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
import math
import os
from pathlib import Path
import tempfile
from typing import Any

from . import registration
from .evidence import TrialLedger, canonical_json_bytes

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


def load_aum_config(path: Path = AUM_TIERS_PATH) -> dict[str, Any]:
    return json.loads(path.read_text(encoding="utf-8"))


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
                # Trim trailing blank lines immediately before insertion point to keep list compact.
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


class CampaignLedger:
    """Dev-train-safe research campaign ledger and next-agent frontier allocator."""

    def __init__(self, path: str | Path = DEFAULT_DEV_LEDGER, *, aum_config: dict[str, Any] | None = None) -> None:
        self.ledger = TrialLedger(path)
        self.aum_config = aum_config or load_aum_config()

    def closed_dead_ends(self) -> dict[str, str]:
        return {item["key"]: item["reason"] for item in self.aum_config.get("closed_dead_ends", [])}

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
        execution_profile_sha256: str = "",
    ) -> dict[str, Any]:
        """Atomically pre-register a Stage-1 dev_train trial under exclusive flock."""
        dead = self.closed_dead_ends()
        if mechanism_key in dead:
            raise ValueError(f"Mechanism {mechanism_key!r} is a closed dead-end: {dead[mechanism_key]}")
        valid_fams = {f[0] for f in FRONTIER_FAMILIES}
        if family not in valid_fams:
            raise ValueError(f"Unknown family {family!r}; expected one of {sorted(valid_fams)}")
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

        fp = mechanism_fingerprint(mechanism_key, venue, asset_class, params)

        def _validate(recs: list[dict[str, Any]]) -> None:
            verdict_by_tid: dict[str, str | None] = {}
            fp_by_tid: dict[str, str] = {}
            for rec in recs:
                ev = rec.get("event")
                p = rec.get("payload", {})
                tid = p.get("trial_id")
                if ev == "PRE_REGISTERED" and tid:
                    if tid == trial_id:
                        raise ValueError(f"Duplicate trial_id: {trial_id!r}")
                    verdict_by_tid[tid] = None
                    fp_by_tid[tid] = str(p.get("fingerprint", ""))
                elif ev in ("COMPLETED", "KILLED", "FAILED") and tid in verdict_by_tid:
                    verdict_by_tid[tid] = str(p.get("verdict", ""))
            # Allow re-reserving a fingerprint ONLY if every prior trial with that fingerprint closed
            # with a non-scientific verdict (BLOCKED_DATA / BLOCKED_INFRA / BLOCKED_POWER).
            for prev_tid, prev_fp in fp_by_tid.items():
                if prev_fp != fp:
                    continue
                prev_verdict = verdict_by_tid.get(prev_tid)
                if prev_verdict not in NON_SCIENTIFIC_VERDICTS:
                    raise ValueError(
                        f"Duplicate mechanism/param fingerprint {fp} already reserved by trial {prev_tid!r} "
                        f"(verdict={prev_verdict or 'OPEN'})"
                    )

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
            "hypothesis_summary": hypothesis_summary,
            "literature_refs": literature_refs,
        }
        if execution_profile_sha256:
            payload["execution_profile_sha256"] = execution_profile_sha256.lower()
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
    ) -> dict[str, Any]:
        """Record a pre-reservation preflight block without consuming a scientific trial or blocking retries."""
        if verdict not in NON_SCIENTIFIC_VERDICTS:
            raise ValueError(f"record_preflight_block requires a non-scientific verdict, got {verdict!r}")
        valid_fams = {f[0] for f in FRONTIER_FAMILIES}
        if family not in valid_fams:
            raise ValueError(f"Unknown family {family!r}; expected one of {sorted(valid_fams)}")
        leaks = registration.find_oos_leaks(block_reason)
        if leaks:
            raise PermissionError(f"OOS/holdout leak in block_reason: {', '.join(leaks)}")
        fp = mechanism_fingerprint(mechanism_key, venue, asset_class, params)
        return self.ledger.locked_append(
            "PREFLIGHT_BLOCKED",
            {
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
            },
        )

    def complete(
        self,
        *,
        trial_id: str,
        verdict: str,
        dev_metrics: dict[str, Any],
        kill_reason: str = "",
        lessons_learned: str = "",
        registration_sha256: str = "",
    ) -> dict[str, Any]:
        """Atomically record terminal dev_train result for an open reservation under exclusive flock."""
        if verdict not in VERDICTS:
            raise ValueError(f"Invalid verdict {verdict!r}; expected one of {sorted(VERDICTS)}")
        for field_name, field_val in (
            ("kill_reason", kill_reason),
            ("lessons_learned", lessons_learned),
            ("dev_metrics", _flatten_strings(dev_metrics)),
        ):
            leaks = registration.find_oos_leaks(field_val)
            if leaks:
                raise PermissionError(f"OOS/holdout leak in {field_name}: {', '.join(leaks)}")
        event = "COMPLETED" if verdict == "SURVIVED_DEV" else ("FAILED" if verdict == "FAILED" else "KILLED")

        def _validate(recs: list[dict[str, Any]]) -> None:
            opened: set[str] = set()
            closed: set[str] = set()
            for rec in recs:
                ev = rec.get("event")
                tid = rec.get("payload", {}).get("trial_id")
                if not tid:
                    continue
                if ev == "PRE_REGISTERED":
                    opened.add(tid)
                elif ev in ("COMPLETED", "KILLED", "FAILED"):
                    closed.add(tid)
            if trial_id not in (opened - closed):
                raise ValueError(f"trial_id {trial_id!r} is not currently open in ledger")

        return self.ledger.locked_append(
            event,
            {
                "trial_id": trial_id,
                "verdict": verdict,
                "dev_metrics": dev_metrics,
                "kill_reason": kill_reason,
                "lessons_learned": lessons_learned,
                "registration_sha256": registration_sha256,
            },
            validate=_validate,
        )

    def summarize(self, *, worker_count: int = 10) -> dict[str, Any]:
        """Aggregate completed trials, survivors, chronological null streaks, and active-tier UCB1 frontier."""
        if worker_count < 1:
            raise ValueError("worker_count must be >= 1")
        recs = self.ledger.read_all()
        by_id: dict[str, dict[str, Any]] = {}
        preflight_blocks: list[dict[str, Any]] = []
        completion_order: list[tuple[str, str]] = []

        for rec in recs:
            p = rec.get("payload", {})
            tid = p.get("trial_id")
            if not tid:
                continue
            if rec["event"] == "PRE_REGISTERED":
                by_id[tid] = {
                    **p,
                    "status": "OPEN",
                    "verdict": None,
                    "dev_metrics": {},
                    "kill_reason": "",
                    "lessons_learned": "",
                }
            elif rec["event"] == "PREFLIGHT_BLOCKED":
                preflight_blocks.append(p)
            elif tid in by_id and rec["event"] in ("COMPLETED", "KILLED", "FAILED"):
                verdict = str(p.get("verdict", ""))
                by_id[tid].update({
                    "status": rec["event"],
                    "verdict": verdict,
                    "dev_metrics": p.get("dev_metrics", {}),
                    "kill_reason": p.get("kill_reason", ""),
                    "lessons_learned": p.get("lessons_learned", ""),
                    "registration_sha256": p.get("registration_sha256", ""),
                })
                completion_order.append((tid, verdict))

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
                "consecutive_nulls": 0,
                "stagnation_breaker_due": False,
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

        for tid, row in by_id.items():
            fam = row.get("family")
            if fam not in fam_stats:
                continue
            st = fam_stats[fam]
            st["total"] += 1
            if row["status"] == "OPEN":
                st["open"] += 1
            elif row["verdict"] in NON_SCIENTIFIC_VERDICTS:
                # Data, infra, and power blocks must NEVER poison scientific trial counts or stagnation breakers.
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

        # Compute consecutive scientific non-survivor streaks in exact chronological completion order.
        for tid, verdict in completion_order:
            fam = by_id[tid].get("family")
            if fam not in fam_stats or verdict in NON_SCIENTIFIC_VERDICTS:
                continue
            if verdict == "SURVIVED_DEV":
                fam_stats[fam]["consecutive_nulls"] = 0
            else:
                fam_stats[fam]["consecutive_nulls"] += 1

        tier_rank = {"tier0": 0, "tier1": 1, "tier2": 2}
        eligible_stats = [s for s in fam_stats.values() if s["authorized_in_active_tier"]]
        total_eligible_sci = sum(s["scientific_trials"] for s in eligible_stats)
        log_term = math.log(max(total_eligible_sci, 1) + 2.0)

        for st in fam_stats.values():
            st["stagnation_breaker_due"] = st["consecutive_nulls"] >= 10
            # Empirical-Bayes Beta(1, 4) mean + UCB1 uncertainty bonus sqrt(2 * ln(N + 2) / (n + 1)).
            eb_yield = (st["survived"] + 1.0) / (st["scientific_trials"] + 5.0)
            ucb_bonus = math.sqrt((2.0 * log_term) / (st["scientific_trials"] + 1.0))
            stagnation_mult = 0.15 if st["stagnation_breaker_due"] else 1.0
            st["eb_posterior_yield"] = round(eb_yield, 4)
            st["ucb1_bonus"] = round(ucb_bonus, 4)
            if st["authorized_in_active_tier"]:
                st["voi_score"] = round((eb_yield + 0.5 * ucb_bonus) * stagnation_mult, 4)
            else:
                st["voi_score"] = 0.0

        # Active-tier families ALWAYS rank before locked higher-tier families.
        frontier = sorted(
            fam_stats.values(),
            key=lambda s: (
                0 if s["authorized_in_active_tier"] else 1,
                1 if s["stagnation_breaker_due"] else 0,
                -s["voi_score"],
                tier_rank.get(s["tier"], 9),
                s["scientific_trials"],
                s["family"],
            ),
        )
        # Protected 20% exploration budget scaled by worker_count, strictly within active-tier authorized families.
        protected_slots = max(1, math.ceil(0.20 * worker_count))
        eligible_non_stagnant = sorted(
            (s for s in frontier if s["authorized_in_active_tier"] and not s["stagnation_breaker_due"]),
            key=lambda s: (s["scientific_trials"], -s["ucb1_bonus"], s["family"]),
        )
        # Keep at least 1 slot for VOI exploitation when >=2 eligible families exist.
        max_tagged_fams = min(protected_slots, max(1, len(eligible_non_stagnant) - 1)) if len(eligible_non_stagnant) > 1 else len(eligible_non_stagnant)
        for s in eligible_non_stagnant[:max_tagged_fams]:
            s["allocation_bucket"] = "PROTECTED_20_EXPLORATION"

        ok_chain, chain_msg = self.ledger.verify_chain()
        recent_completed = [by_id[tid] for tid, _ in completion_order[-12:]]
        blocked_ids = [r["trial_id"] for r in by_id.values() if r.get("verdict") in NON_SCIENTIFIC_VERDICTS] + [
            str(pb["trial_id"]) for pb in preflight_blocks
        ]
        return {
            "chain_ok": ok_chain,
            "chain_msg": chain_msg,
            "active_tier": active_tier,
            "worker_count": worker_count,
            "protected_exploration_slots": protected_slots,
            "total_trials": len(by_id),
            "open_trials": self.ledger.open_trial_ids(),
            "survivors": [r for r in by_id.values() if r.get("verdict") == "SURVIVED_DEV"],
            "blocked_data_trials": blocked_ids,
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
        lines = [
            "# Research Frontier Brief (Dev-Train Safe — Zero Exam/Holdout Data)",
            "",
            f"- Ledger integrity: `{s['chain_msg']}` | Active tier: `{s['active_tier']}` | Total trials: `{s['total_trials']}` | Open: `{len(s['open_trials'])}` | Dev survivors: `{len(s['survivors'])}` | Blocked (data/infra/power): `{len(s['blocked_data_trials'])}`",
            f"- Allocator: **Active-Tier UCB1 80/20** (`worker_count={s['worker_count']}`, `protected_exploration_slots={s['protected_exploration_slots']}`; `BLOCKED_DATA`/`BLOCKED_INFRA`/`BLOCKED_POWER` never poison stagnation streaks or lock fingerprints).",
            "",
        ]
        live_alpha = extract_live_alpha_section(priors_path)
        if live_alpha:
            lines.extend([live_alpha, ""])
        lines.extend([
            "## Priority Frontier Queue (Active-Tier UCB1 Ranked — Attack Highest UCB1 & Protected Exploration Slots)",
            "",
            "| Priority | Tier | Family | Survived / Sci (Blocked) | Study s | UCB1 Score | Bucket | Consec. Nulls | Status | Description |",
            "|---:|---|---|---:|---:|---:|---|---:|---|---|",
        ])
        for idx, f in enumerate(s["frontier"], start=1):
            if not f["authorized_in_active_tier"]:
                status = "LOCKED (HIGHER TIER)"
            elif f["stagnation_breaker_due"]:
                status = "STAGNATION AUTOPSY DUE"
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
