"""Unified CLI for pm_harness verification, firewall checks, venue physics, and campaign ledger."""
from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
import tempfile

from . import evidence, firewall, ledger as camp_ledger, preflight, recursive, registration, telemetry_physics, venue_physics


def _atomic_write_report(dest: Path, content: str, *, input_ledger: Path) -> None:
    """Atomically write Markdown report via a unique temp file while refusing to overwrite the input ledger."""
    dest_res = dest.resolve()
    ledger_res = input_ledger.resolve()
    if dest_res == ledger_res or (dest_res.exists() and ledger_res.exists() and os.path.samefile(dest_res, ledger_res)):
        raise ValueError("--write output path must not resolve to the input ledger file")
    dest.parent.mkdir(parents=True, exist_ok=True)
    tmp_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            dir=dest.parent,
            prefix=f".{dest.name}.",
            suffix=".tmp",
            delete=False,
        ) as tf:
            tmp_name = tf.name
            tf.write(content)
        os.replace(tmp_name, dest)
        tmp_name = None
    finally:
        if tmp_name is not None and os.path.exists(tmp_name):
            os.unlink(tmp_name)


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
    p_fee.add_argument("--contracts", default="1", help="Exact Decimal contract quantity (supports fractional sizes)")
    p_fee.add_argument("--price", default="0.50")
    p_fee.add_argument("--notional", default="1000")
    p_fee.add_argument("--series-type", default="standard")
    p_fee.add_argument("--fee-type", default=None, help="Contract-level Kalshi fee_type metadata (e.g. quadratic, quadratic_with_maker_fees)")
    p_fee.add_argument("--fee-multiplier", default="1", help="Contract-level Kalshi fee_multiplier metadata")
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
    p_res.add_argument("--batch-dir", type=Path, required=True)
    p_res.add_argument("--assignment", type=Path, required=True)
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
    p_res.add_argument("--execution-profile-sha256", default="", help="Optional frozen execution_physics.v1 SHA-256 bound to this reservation")
    p_res.add_argument("--provenance", default="unspecified", choices=sorted(camp_ledger.PROVENANCE_VALUES))
    p_res.add_argument("--screen-stage", default="full_pack", choices=sorted(camp_ledger.SCREEN_STAGES))

    p_rb = sub.add_parser("record-block", help="Record a pre-reservation BLOCKED_DATA/INFRA/POWER event without locking the fingerprint")
    p_rb.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_rb.add_argument("--trial-id", required=True)
    p_rb.add_argument("--pack-id", required=True)
    p_rb.add_argument("--mechanism-key", required=True)
    p_rb.add_argument("--family", required=True, choices=[f[0] for f in camp_ledger.FRONTIER_FAMILIES])
    p_rb.add_argument("--venue", required=True)
    p_rb.add_argument("--asset-class", required=True)
    p_rb.add_argument("--aum-tier", default="tier0")
    p_rb.add_argument("--params-json", default="{}")
    p_rb.add_argument("--reason", required=True)
    p_rb.add_argument("--verdict", default="BLOCKED_DATA", choices=sorted(camp_ledger.NON_SCIENTIFIC_VERDICTS))
    p_rb.add_argument("--provenance", default="unspecified", choices=sorted(camp_ledger.PROVENANCE_VALUES))
    p_rb.add_argument("--wall-seconds", type=float, default=None)
    p_rb.add_argument("--tokens-used", type=int, default=None)
    p_rb.add_argument("--failure-tag", action="append", default=None, choices=sorted(camp_ledger.OPERATIONAL_BLOCK_TAGS))

    p_cmp = sub.add_parser("complete", help="Atomically close an open dev_train trial in the campaign ledger")
    p_cmp.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_cmp.add_argument("--trial-id", required=True)
    p_cmp.add_argument("--verdict", required=True, choices=sorted(camp_ledger.VERDICTS))
    p_cmp.add_argument("--metrics-json", default="{}")
    p_cmp.add_argument("--kill-reason", default="")
    p_cmp.add_argument("--lesson", default="")
    p_cmp.add_argument("--registration-sha256", default="")
    p_cmp.add_argument("--wall-seconds", type=float, default=None)
    p_cmp.add_argument("--tokens-used", type=int, default=None)
    p_cmp.add_argument("--failure-tag", action="append", default=None, choices=sorted(camp_ledger.FAILURE_TAGS))
    p_cmp.add_argument("--near-miss", action="store_true")
    p_cmp.add_argument("--screen-stage", default=None, choices=sorted(camp_ledger.SCREEN_STAGES))
    p_cmp.add_argument("--pack-dir", type=Path, default=None, help="Reserved pack dir verified via verify_registration_manifest")
    p_cmp.add_argument("--distill-priors", action="store_true", help="Also append sanitized design-slice lesson to RESEARCH_PRIORS.md")
    p_cmp.add_argument("--priors", type=Path, default=camp_ledger.DEFAULT_PRIORS_PATH)

    p_uf = sub.add_parser("unlock-family", help="Explicitly unlock an auto-cooled family after structural change")
    p_uf.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_uf.add_argument("--family", required=True, choices=[f[0] for f in camp_ledger.FRONTIER_FAMILIES])
    p_uf.add_argument("--unlock-type", required=True, choices=sorted(camp_ledger.UNLOCK_TYPES))
    p_uf.add_argument("--reason", required=True)
    p_uf.add_argument("--ref-id", default="")

    p_rm = sub.add_parser("record-mutation", help="Record a verified pipeline mutation addressing a failure tag")
    p_rm.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_rm.add_argument("--failure-tag", required=True, choices=sorted(camp_ledger.FAILURE_TAGS))
    p_rm.add_argument("--mutation-type", required=True, choices=sorted(camp_ledger.MUTATION_TYPES))
    p_rm.add_argument("--summary", required=True)
    p_rm.add_argument("--ref-id", default="")

    p_ra = sub.add_parser("record-autopsy", help="Record a completed path-level forensic autopsy for a closed trial")
    p_ra.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_ra.add_argument("--source-trial-id", required=True)
    p_ra.add_argument("--summary", required=True)
    p_ra.add_argument("--spawned-trial-id", default="")
    p_ra.add_argument("--mutation-ref", default="")

    p_rr = sub.add_parser("record-retrospective", help="Record a scheduled dev-only pipeline retrospective checkpoint")
    p_rr.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_rr.add_argument("--summary", required=True)
    p_rr.add_argument("--window-trials", type=int, default=None)
    p_rr.add_argument("--proposal", action="append", default=[])

    p_sc = sub.add_parser("scorecard", help="Render dev_train-only recursive research yield scorecard")
    p_sc.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_sc.add_argument("--window", type=int, default=None)
    p_sc.add_argument("--markdown", action="store_true")
    p_sc.add_argument("--write", type=Path, default=None, help="Write rendered Markdown scorecard atomically to path")

    p_eb = sub.add_parser("exam-brake", help="Lead-only, read-only coarse aggregate exam conversion monitor")
    p_eb.add_argument("--dev-ledger", type=Path, required=True)
    p_eb.add_argument("--exam-ledger", type=Path, required=True)
    p_eb.add_argument("--markdown", action="store_true")

    p_st = sub.add_parser("frontier", help="Show campaign ledger summary or render FRONTIER_BRIEF.md")
    p_st.add_argument("--ledger", type=Path, default=camp_ledger.DEFAULT_DEV_LEDGER)
    p_st.add_argument("--priors", type=Path, default=camp_ledger.DEFAULT_PRIORS_PATH)
    p_st.add_argument("--workers", type=int, default=10, help="Concurrent research worker count for 20-percent exploration floor")
    p_st.add_argument("--markdown", action="store_true")
    p_st.add_argument("--write", type=Path, default=None, help="Write rendered Markdown brief atomically to path")

    p_pf = sub.add_parser("preflight", help="Fast zero-scan coverage preflight on staged batch preflight_manifest.json")
    p_pf.add_argument("--batch-dir", type=Path, required=True)
    p_pf.add_argument("--stage", default="dev_train", choices=sorted(firewall.VALID_STAGES))
    source = p_pf.add_mutually_exclusive_group(required=True)
    source.add_argument("--dataset")
    source.add_argument("--assignment", type=Path)
    p_pf.add_argument("--tables", default="")
    p_pf.add_argument("--series", default="")
    p_pf.add_argument("--sports", default="")
    p_pf.add_argument("--min-days", type=int, default=1)
    p_pf.add_argument("--require-maker-replay", action="store_true")
    p_pf.add_argument("--require-official-settlement", action="store_true")
    p_pf.add_argument("--require-markets", action="store_true")

    p_pt = sub.add_parser("publish-telemetry", help="Sanitize & publish outcome-blind execution_physics.v1 JSON")
    p_pt.add_argument("--input-jsonl", type=Path, required=True)
    p_pt.add_argument("--venue", required=True, choices=sorted(firewall.APPROVED_EXECUTION_VENUES))
    p_pt.add_argument("--execution-mode", required=True, choices=sorted(telemetry_physics.VALID_EXECUTION_MODES))
    p_pt.add_argument("--cutoff-ns", type=int, required=True)
    p_pt.add_argument("--public-out", type=Path, required=True)
    p_pt.add_argument("--private-receipt-out", type=Path, default=None)

    p_vt = sub.add_parser("verify-telemetry", help="Verify worker-visible execution_physics.v1 JSON & SHA-256")
    p_vt.add_argument("profile_path", type=Path)
    p_vt.add_argument("--expected-sha256", default=None)
    p_vt.add_argument("--schema-only", action="store_true", help="Validate schema/canonical bytes only (reports verified=false)")

    p_ct = sub.add_parser("compare-traces", help="Compare golden_inputs/intents/execution JSONL traces for exact parity")
    p_ct.add_argument("expected_jsonl", type=Path)
    p_ct.add_argument("actual_jsonl", type=Path)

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
            if args.fee_type is not None:
                fee = venue_physics.resolve_kalshi_event_fee(
                    args.contracts,
                    args.price,
                    role=args.role,
                    fee_type=args.fee_type,
                    fee_multiplier=args.fee_multiplier,
                )
            else:
                fee = venue_physics.kalshi_event_fee(
                    args.contracts,
                    args.price,
                    role=args.role,
                    series_type=args.series_type,
                    fee_multiplier=args.fee_multiplier,
                )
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
        try:
            rec = cl.reserve(
                batch_dir=args.batch_dir,
                assignment=args.assignment,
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
                execution_profile_sha256=args.execution_profile_sha256,
                provenance=args.provenance,
                screen_stage=args.screen_stage,
            )
        except preflight.AssignmentBlocked as exc:
            print(json.dumps(exc.record, indent=2))
            return exc.exit_code
        print(json.dumps(rec, indent=2))
        return 0

    if args.cmd == "record-block":
        cl = camp_ledger.CampaignLedger(args.ledger)
        rec = cl.record_preflight_block(
            trial_id=args.trial_id,
            pack_id=args.pack_id,
            mechanism_key=args.mechanism_key,
            family=args.family,
            venue=args.venue,
            asset_class=args.asset_class,
            aum_tier=args.aum_tier,
            params=json.loads(args.params_json),
            block_reason=args.reason,
            verdict=args.verdict,
            provenance=args.provenance,
            wall_seconds=args.wall_seconds,
            tokens_used=args.tokens_used,
            failure_tags=args.failure_tag,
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
            wall_seconds=args.wall_seconds,
            tokens_used=args.tokens_used,
            failure_tags=args.failure_tag,
            near_miss=args.near_miss,
            screen_stage=args.screen_stage,
            pack_dir=args.pack_dir,
        )
        if args.distill_priors:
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

    if args.cmd == "unlock-family":
        cl = camp_ledger.CampaignLedger(args.ledger)
        rec = cl.record_family_unlock(
            family=args.family,
            unlock_type=args.unlock_type,
            reason=args.reason,
            ref_id=args.ref_id,
        )
        print(json.dumps(rec, indent=2))
        return 0

    if args.cmd == "record-mutation":
        cl = camp_ledger.CampaignLedger(args.ledger)
        rec = cl.record_pipeline_mutation(
            failure_tag=args.failure_tag,
            mutation_type=args.mutation_type,
            summary=args.summary,
            ref_id=args.ref_id,
        )
        print(json.dumps(rec, indent=2))
        return 0

    if args.cmd == "record-autopsy":
        cl = camp_ledger.CampaignLedger(args.ledger)
        rec = cl.record_autopsy_completed(
            source_trial_id=args.source_trial_id,
            summary=args.summary,
            spawned_trial_id=args.spawned_trial_id,
            mutation_ref=args.mutation_ref,
        )
        print(json.dumps(rec, indent=2))
        return 0

    if args.cmd == "record-retrospective":
        cl = camp_ledger.CampaignLedger(args.ledger)
        rec = cl.record_retrospective(
            summary=args.summary,
            window_trials=args.window_trials,
            proposals=args.proposal,
        )
        print(json.dumps(rec, indent=2))
        return 0

    if args.cmd == "scorecard":
        sc = recursive.build_yield_scorecard(args.ledger, window=args.window)
        if args.write is not None:
            md = recursive.render_scorecard_markdown(sc)
            _atomic_write_report(args.write, md, input_ledger=args.ledger)
            print(json.dumps({"wrote": str(args.write), "bytes": len(md.encode("utf-8"))}))
        elif args.markdown:
            print(recursive.render_scorecard_markdown(sc), end="")
        else:
            print(json.dumps(sc, indent=2))
        return 0

    if args.cmd == "exam-brake":
        rep = recursive.evaluate_lead_overfit_brake(args.dev_ledger, args.exam_ledger)
        if args.markdown:
            print(recursive.render_exam_brake_markdown(rep), end="")
        else:
            print(json.dumps(rep, indent=2))
        return 0

    if args.cmd == "frontier":
        cl = camp_ledger.CampaignLedger(args.ledger)
        if args.write is not None:
            brief = cl.render_frontier_brief(priors_path=args.priors, worker_count=args.workers)
            _atomic_write_report(args.write, brief, input_ledger=args.ledger)
            print(json.dumps({"wrote": str(args.write), "bytes": len(brief.encode("utf-8"))}))
        elif args.markdown:
            print(cl.render_frontier_brief(priors_path=args.priors, worker_count=args.workers), end="")
        else:
            print(json.dumps(cl.summarize(worker_count=args.workers), indent=2))
        return 0

    if args.cmd == "preflight":
        if args.assignment is not None:
            if (args.stage != "dev_train" or args.tables or args.series or args.sports or args.min_days != 1
                    or args.require_maker_replay or args.require_official_settlement or args.require_markets):
                ap.error("Assignment preflight requires dev_train and takes requirements only from --assignment")
            result = preflight.verify_assignment(args.batch_dir, args.assignment)
            print(json.dumps(result.to_dict(), indent=2))
            return result.exit_code
        res = preflight.check_preflight(
            args.batch_dir,
            stage=args.stage,
            dataset=args.dataset,
            tables=[t.strip() for t in args.tables.split(",") if t.strip()],
            series=[s.strip() for s in args.series.split(",") if s.strip()],
            sports=[s.strip() for s in args.sports.split(",") if s.strip()],
            min_days=args.min_days,
            require_maker_replay=args.require_maker_replay,
            require_official_settlement=args.require_official_settlement,
            require_markets=args.require_markets,
        )
        print(json.dumps(res.to_dict(), indent=2))
        return 0 if res.passed else 1

    if args.cmd == "publish-telemetry":
        obs = [json.loads(ln) for ln in args.input_jsonl.read_text(encoding="utf-8").splitlines() if ln.strip()]
        prior_ids = None
        if args.private_receipt_out is not None and args.private_receipt_out.is_file():
            prior_doc = json.loads(args.private_receipt_out.read_text(encoding="utf-8"))
            if isinstance(prior_doc, dict) and isinstance(prior_doc.get("published_obs_ids"), list):
                prior_ids = prior_doc["published_obs_ids"]
        pub = telemetry_physics.build_execution_physics(
            obs,
            venue=args.venue,
            execution_mode=args.execution_mode,
            cutoff_ns=args.cutoff_ns,
            prior_published_ids=prior_ids,
        )
        out_meta = telemetry_physics.publish_execution_physics(
            pub,
            public_out=args.public_out,
            private_receipt_out=args.private_receipt_out,
        )
        print(json.dumps({**out_meta, "qualified_count": pub.qualified_count, "published_cadence_n": pub.published_cadence_n}, indent=2))
        return 0

    if args.cmd == "verify-telemetry":
        if args.schema_only and args.expected_sha256:
            print(json.dumps({"verified": False, "error": "Pass either --expected-sha256 or --schema-only, not both."}))
            return 2
        if not args.expected_sha256 and not args.schema_only:
            print(
                json.dumps({
                    "verified": False,
                    "error": "Provide --expected-sha256 from the reservation ledger, or pass --schema-only for schema validation.",
                }),
            )
            return 2
        doc, sha = telemetry_physics.verify_execution_physics(
            args.profile_path,
            expected_sha256=args.expected_sha256,
            require_expected_sha256=not args.schema_only,
        )
        print(json.dumps({
            "verified": bool(args.expected_sha256) and not args.schema_only,
            "schema_valid": True,
            "artifact_sha256": sha,
            "profile": doc,
        }, indent=2))
        return 0

    if args.cmd == "compare-traces":
        ok, diffs = registration.compare_golden_traces(args.expected_jsonl, args.actual_jsonl)
        print(json.dumps({"matched": ok, "diffs": diffs}, indent=2))
        return 0 if ok else 1

    return 2


if __name__ == "__main__":
    raise SystemExit(main())
