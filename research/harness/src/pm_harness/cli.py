"""Unified CLI for pm_harness verification, firewall checks, venue physics, and campaign ledger."""
from __future__ import annotations

import argparse
import json
from pathlib import Path

from . import evidence, firewall, ledger as camp_ledger, registration, venue_physics


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="pm_harness", description="Prediction-markets offline research harness CLI")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p_lp = sub.add_parser("lock-pack", help="Write REGISTRATION.sha256 and lock pack files read-only")
    p_lp.add_argument("pack_dir", type=Path)
    p_lp.add_argument("--no-chmod", action="store_true")

    p_vp = sub.add_parser("verify-pack", help="Verify REGISTRATION.sha256 byte-for-byte")
    p_vp.add_argument("pack_dir", type=Path)

    p_vl = sub.add_parser("verify-ledger", help="Verify hash chain and confirm zero open trials")
    p_vl.add_argument("ledger_path", type=Path)
    p_vl.add_argument("--allow-open", action="store_true")

    p_fw = sub.add_parser("check-firewall", help="Validate path against dev_train/private_exam/holdout rules")
    p_fw.add_argument("stage", choices=sorted(firewall.VALID_STAGES))
    p_fw.add_argument("path")

    p_fee = sub.add_parser("fee-calc", help="Compute exact Decimal venue fee")
    p_fee.add_argument("--venue", required=True, choices=["kalshi", "polymarket_us", "kalshi_perp", "cryptocom_spot"])
    p_fee.add_argument("--role", default="taker", choices=["taker", "maker"])
    p_fee.add_argument("--contracts", type=int, default=1)
    p_fee.add_argument("--price", default="0.50")
    p_fee.add_argument("--notional", default="1000")
    p_fee.add_argument("--series-type", default="standard")
    p_fee.add_argument("--vip-tier", type=int, default=0)

    p_cap = sub.add_parser("capacity", help="Compute square-root impact capacity ceiling")
    p_cap.add_argument("--edge-bps", type=float, required=True)
    p_cap.add_argument("--daily-vol-pct", type=float, required=True)
    p_cap.add_argument("--daily-volume-usd", type=float, required=True)

    p_cm = sub.add_parser("check-mechanism", help="Verify pre-code Explain-the-Mechanism-First gate on a pack")
    p_cm.add_argument("pack_dir", type=Path)

    p_dl = sub.add_parser("distill-lesson", help="Append one verified dev_train lesson to RESEARCH_PRIORS.md")
    p_dl.add_argument("--priors", type=Path, default=camp_ledger.DEFAULT_PRIORS_PATH)
    p_dl.add_argument("--trial-id", required=True)
    p_dl.add_argument("--family", required=True, choices=[f[0] for f in camp_ledger.FRONTIER_FAMILIES])
    p_dl.add_argument("--verdict", required=True, choices=sorted(camp_ledger.VERDICTS))
    p_dl.add_argument("--lesson", required=True)

    p_res = sub.add_parser("reserve", help="Atomically pre-register a dev_train trial in the campaign ledger")
    p_res.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_res.add_argument("--trial-id", required=True)
    p_res.add_argument("--pack-id", required=True)
    p_res.add_argument("--mechanism-key", required=True)
    p_res.add_argument("--family", required=True, choices=[f[0] for f in camp_ledger.FRONTIER_FAMILIES])
    p_res.add_argument("--venue", required=True)
    p_res.add_argument("--asset-class", required=True)
    p_res.add_argument("--aum-tier", default="tier0")
    p_res.add_argument("--params-json", default="{}")
    p_res.add_argument("--hypothesis", required=True)
    p_res.add_argument("--lit-ref", action="append", default=[])
    p_res.add_argument("--pack-dir", type=Path, required=True, help="Pack dir validated via Explain-the-Mechanism-First before reserving")

    p_cmp = sub.add_parser("complete", help="Atomically close an open dev_train trial in the campaign ledger")
    p_cmp.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_cmp.add_argument("--trial-id", required=True)
    p_cmp.add_argument("--verdict", required=True, choices=sorted(camp_ledger.VERDICTS))
    p_cmp.add_argument("--metrics-json", default="{}")
    p_cmp.add_argument("--kill-reason", default="")
    p_cmp.add_argument("--lesson", default="")
    p_cmp.add_argument("--registration-sha256", default="")
    p_cmp.add_argument("--distill-priors", action="store_true", help="Also append sanitized design-slice lesson to RESEARCH_PRIORS.md")
    p_cmp.add_argument("--priors", type=Path, default=camp_ledger.DEFAULT_PRIORS_PATH)

    p_st = sub.add_parser("frontier", help="Show campaign ledger summary or render FRONTIER_BRIEF.md")
    p_st.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_st.add_argument("--priors", type=Path, default=camp_ledger.DEFAULT_PRIORS_PATH)
    p_st.add_argument("--markdown", action="store_true")
    p_st.add_argument("--write", type=Path, default=None, help="Write rendered Markdown brief atomically to path")

    args = ap.parse_args(argv)

    if args.cmd == "lock-pack":
        digests = registration.write_registration_manifest(args.pack_dir, chmod_readonly=not args.no_chmod)
        print(json.dumps({"locked": True, "files": digests}, indent=2))
        return 0

    if args.cmd == "verify-pack":
        digests = registration.verify_registration_manifest(args.pack_dir)
        print(json.dumps({"verified": True, "files": digests}, indent=2))
        return 0

    if args.cmd == "verify-ledger":
        tl = evidence.TrialLedger(args.ledger_path)
        ok, msg = tl.verify_chain()
        open_ids = tl.open_trial_ids()
        print(json.dumps({"chain_ok": ok, "message": msg, "open_trials": open_ids}, indent=2))
        if not ok or (open_ids and not args.allow_open):
            return 1
        return 0

    if args.cmd == "check-firewall":
        try:
            firewall.validate_path_for_stage(args.path, args.stage)
            print(json.dumps({"allowed": True, "stage": args.stage, "path": args.path}))
            return 0
        except PermissionError as exc:
            print(json.dumps({"allowed": False, "stage": args.stage, "reason": str(exc)}))
            return 1

    if args.cmd == "fee-calc":
        if args.venue == "kalshi":
            fee = venue_physics.kalshi_event_fee(args.contracts, args.price, role=args.role, series_type=args.series_type)
        elif args.venue == "polymarket_us":
            fee = venue_physics.polymarket_us_fee(args.contracts, args.price, role=args.role, is_combo=(args.series_type == "combo"))
        elif args.venue == "kalshi_perp":
            fee = venue_physics.kalshi_perp_fee(args.notional, role=args.role)
        else:
            fee = venue_physics.cryptocom_spot_fee(args.notional, vip_tier=args.vip_tier, role=args.role)
        print(json.dumps({"venue": args.venue, "role": args.role, "fee_usd": str(fee)}))
        return 0

    if args.cmd == "capacity":
        est = venue_physics.sqrt_impact_capacity(
            args.edge_bps / 10000.0,
            args.daily_vol_pct / 100.0,
            args.daily_volume_usd,
        )
        print(json.dumps({
            "breakeven_q_usd": round(est.breakeven_q_usd, 2),
            "marginal_sharpe_cliff_usd": round(est.marginal_sharpe_cliff_usd, 2),
            "peak_profit_q_usd": round(est.peak_profit_q_usd, 2),
            "peak_profit_per_day_usd": round(est.peak_profit_per_day_usd, 2),
        }, indent=2))
        return 0

    if args.cmd == "check-mechanism":
        errors = registration.validate_mechanism_first(args.pack_dir)
        print(json.dumps({"passed": not errors, "pack_dir": str(args.pack_dir), "errors": errors}, indent=2))
        return 0 if not errors else 1

    if args.cmd == "distill-lesson":
        added = camp_ledger.append_design_lesson(
            args.priors,
            trial_id=args.trial_id,
            family=args.family,
            verdict=args.verdict,
            lesson=args.lesson,
        )
        print(json.dumps({"appended": added, "priors": str(args.priors), "trial_id": args.trial_id}, indent=2))
        return 0

    if args.cmd == "reserve":
        cl = camp_ledger.CampaignLedger(args.ledger)
        rec = cl.reserve(
            trial_id=args.trial_id,
            pack_id=args.pack_id,
            mechanism_key=args.mechanism_key,
            family=args.family,
            venue=args.venue,
            asset_class=args.asset_class,
            aum_tier=args.aum_tier,
            params=json.loads(args.params_json),
            hypothesis_summary=args.hypothesis,
            literature_refs=args.lit_ref,
            pack_dir=args.pack_dir,
        )
        print(json.dumps(rec, indent=2))
        return 0

    if args.cmd == "complete":
        if args.distill_priors and not (args.lesson.strip() or args.kill_reason.strip()):
            raise ValueError("--distill-priors requires a non-empty --lesson or --kill-reason")
        if args.distill_priors and args.priors.is_symlink():
            raise ValueError(f"Refusing to write symlinked priors file: {args.priors}")
        cl = camp_ledger.CampaignLedger(args.ledger)
        rec = cl.complete(
            trial_id=args.trial_id,
            verdict=args.verdict,
            dev_metrics=json.loads(args.metrics_json),
            kill_reason=args.kill_reason,
            lessons_learned=args.lesson,
            registration_sha256=args.registration_sha256,
        )
        if args.distill_priors:
            # Look up family from ledger reservation so the distilled bullet stays canonical.
            fam = next(
                (r["payload"]["family"] for r in cl.ledger.read_all()
                 if r.get("event") == "PRE_REGISTERED" and r.get("payload", {}).get("trial_id") == args.trial_id),
                "unknown",
            )
            camp_ledger.append_design_lesson(
                args.priors,
                trial_id=args.trial_id,
                family=fam,
                verdict=args.verdict,
                lesson=args.lesson or args.kill_reason,
            )
        print(json.dumps(rec, indent=2))
        return 0

    if args.cmd == "frontier":
        cl = camp_ledger.CampaignLedger(args.ledger)
        if args.write is not None:
            brief = cl.render_frontier_brief(priors_path=args.priors)
            args.write.parent.mkdir(parents=True, exist_ok=True)
            tmp = args.write.with_suffix(args.write.suffix + ".tmp")
            tmp.write_text(brief, encoding="utf-8")
            tmp.replace(args.write)
            print(json.dumps({"wrote": str(args.write), "bytes": len(brief.encode("utf-8"))}))
        elif args.markdown:
            print(cl.render_frontier_brief(priors_path=args.priors), end="")
        else:
            print(json.dumps(cl.summarize(), indent=2))
        return 0

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
