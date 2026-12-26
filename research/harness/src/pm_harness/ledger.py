"""Campaign research ledger, mechanism deduplication, stagnation breaker, and frontier allocator.

Keeps every completed research attempt, strategy result, kill reason, and AUM-tier coverage gap
in a tamper-evident hash-chained ledger so every successive research agent attacks the highest-EV
uncrowded orthogonal frontier instead of repeating dead ends or correlated cousins.
"""
from __future__ import annotations

import fcntl
import hashlib
import json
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
            for rec in recs:
                if rec.get("event") == "PRE_REGISTERED":
                    p = rec.get("payload", {})
                    if p.get("trial_id") == trial_id:
                        raise ValueError(f"Duplicate trial_id: {trial_id!r}")
                    if p.get("fingerprint") == fp:
                        raise ValueError(
                            f"Duplicate mechanism/param fingerprint {fp} already reserved by trial {p.get('trial_id')!r}"
                        )

        return self.ledger.locked_append(
            "PRE_REGISTERED",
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
                "hypothesis_summary": hypothesis_summary,
                "literature_refs": literature_refs,
            },
            validate=_validate,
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

    def summarize(self) -> dict[str, Any]:
        """Aggregate completed trials, survivors, chronological null streaks, and frontier priorities."""
        recs = self.ledger.read_all()
        by_id: dict[str, dict[str, Any]] = {}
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

        fam_stats: dict[str, dict[str, Any]] = {}
        for fam, tier, desc in FRONTIER_FAMILIES:
            fam_stats[fam] = {
                "family": fam,
                "tier": tier,
                "description": desc,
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
                "voi_score": 0.0,
                "allocation_bucket": "VOI_80_RANKED",
                "best_sharpe": None,
                "best_trial_id": None,
            }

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

        active_tier = str(self.aum_config.get("active_tier") or "tier0")
        tier_rank = {"tier0": 0, "tier1": 1, "tier2": 2}
        active_rank = tier_rank.get(active_tier, 0)

        for st in fam_stats.values():
            st["stagnation_breaker_due"] = st["consecutive_nulls"] >= 10
            # Empirical-Bayes Beta(1, 4) posterior yield (20% prior) with orthogonal novelty bonus & stagnation penalty.
            eb_yield = (st["survived"] + 1.0) / (st["scientific_trials"] + 5.0)
            novelty = 1.35 if st["scientific_trials"] == 0 else (1.0 / (1.0 + 0.08 * st["scientific_trials"]))
            stagnation_mult = 0.15 if st["stagnation_breaker_due"] else 1.0
            tier_mult = 1.25 if tier_rank.get(st["tier"], 9) <= active_rank else 0.70
            st["eb_posterior_yield"] = round(eb_yield, 4)
            st["voi_score"] = round(eb_yield * novelty * stagnation_mult * tier_mult, 4)

        # Rank 80% by VOI score (active tier + non-stagnant + highest EB expected yield),
        # while tagging unexplored/least-tested orthogonal families for the protected 20% exploration budget.
        frontier = sorted(
            fam_stats.values(),
            key=lambda s: (
                1 if s["stagnation_breaker_due"] else 0,
                -s["voi_score"],
                tier_rank.get(s["tier"], 9),
                s["scientific_trials"],
            ),
        )
        # Designate the top 2 least-explored non-stagnant families as protected 20% orthogonal exploration targets.
        ortho_candidates = sorted(
            (s for s in frontier if not s["stagnation_breaker_due"]),
            key=lambda s: (s["scientific_trials"], tier_rank.get(s["tier"], 9), s["family"]),
        )
        for s in ortho_candidates[:2]:
            s["allocation_bucket"] = "PROTECTED_20_EXPLORATION"
        ok_chain, chain_msg = self.ledger.verify_chain()
        recent_completed = [by_id[tid] for tid, _ in completion_order[-12:]]
        return {
            "chain_ok": ok_chain,
            "chain_msg": chain_msg,
            "total_trials": len(by_id),
            "open_trials": self.ledger.open_trial_ids(),
            "survivors": [r for r in by_id.values() if r.get("verdict") == "SURVIVED_DEV"],
            "blocked_data_trials": [
                r["trial_id"] for r in by_id.values() if r.get("verdict") in NON_SCIENTIFIC_VERDICTS
            ],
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

    def render_frontier_brief(self, *, priors_path: str | Path = DEFAULT_PRIORS_PATH) -> str:
        """Generate a dev-train-safe Markdown brief pinned with live alpha anatomy first."""
        s = self.summarize()
        lines = [
            "# Research Frontier Brief (Dev-Train Safe — Zero Exam/Holdout Data)",
            "",
            f"- Ledger integrity: `{s['chain_msg']}` | Total trials: `{s['total_trials']}` | Open: `{len(s['open_trials'])}` | Dev survivors: `{len(s['survivors'])}` | Blocked (data/infra/power): `{len(s['blocked_data_trials'])}`",
            "- Allocator: **Empirical-Bayes VOI 80/20** (`80%` ranked by expected risk-adjusted yield + `20%` protected orthogonal exploration; `BLOCKED_DATA`/`BLOCKED_INFRA`/`BLOCKED_POWER` never poison stagnation streaks).",
            "",
        ]
        live_alpha = extract_live_alpha_section(priors_path)
        if live_alpha:
            lines.extend([live_alpha, ""])
        lines.extend([
            "## Priority Frontier Queue (VOI 80/20 Ranked — Attack Highest Yield & Protected Orthogonal Slots)",
            "",
            "| Priority | Tier | Family | Survived / Sci (Blocked) | Study s | VOI | Bucket | Consec. Nulls | Status | Description |",
            "|---:|---|---|---:|---:|---:|---|---:|---|---|",
        ])
        for idx, f in enumerate(s["frontier"], start=1):
            status = "STAGNATION AUTOPSY DUE" if f["stagnation_breaker_due"] else ("UNEXPLORED" if f["scientific_trials"] == 0 else "ACTIVE")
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
