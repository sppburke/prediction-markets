# Offline Research Playbook (`research/harness`)

End-to-end discipline for discovering, validating, locking, examining, and graduating quantitative trading
strategies across **Kalshi**, **Polymarket US**, and **Crypto.com Exchange US**.

## Phase 0 — Alpha Anatomy, Mechanism-First Gate & Pre-Registration

1. Read `research/memory/RESEARCH_PRIORS.md` (pinned `## How Our Live Alpha Works` at the top, strictly
   `dev_train <= 2026-11-30`), `research/memory/ALPHA_ANATOMY.md`, and the dev-train-safe frontier brief
   (`PYTHONPATH=research/harness/src python3 -B -m pm_harness frontier --markdown`, which allocates
   capacity adaptively via active-tier UCB1 scoring plus a worker-scaled 20% exploration floor strictly
   inside active-tier authorized families rather than blind fixed quotas) to pick an uncrowded family
   strictly inside the active tier's `authorized_families` in `research/harness/configs/aum_tiers.json`
   and verify the mechanism is NOT in `closed_dead_ends`.
2. **Publish on the host before assigning a worker.** Use a fresh batch ID for each build. Select
   registered sources, including `pmdata_polymarket_us` for Polymarket US. Rebuild incomplete or
   manually linked batches through the publisher. Never patch a published directory.

   ```bash
   HUB_ROOT=/mnt/data/market-data
   TZ=UTC "$HUB_ROOT/.venv/bin/python" -B "$HUB_ROOT/scripts/hub_stage.py" build \
     --stage dev_train --batch "$BATCH" --manifest "$PWD/research/harness/configs/datasets.json" \
     --datasets kalshi_eye,weather_free
   BATCH_DIR="$HUB_ROOT/local/batches/$BATCH"
   ```

   Check the host `MANIFEST.json` completion receipt. The fast `preflight --dataset` diagnostic
   reads only the stage manifest. Before seeing outcomes, freeze the
   [assignment](README.md#assignment-evidence) with the exact published digest, identity, decision
   windows, contracts, sources and minimum coverage. Keep the host receipt out of worker inputs.
   Match the assignment's `venue` and the reservation's `$VENUE` to the registered dataset. Use
   `kalshi` for `kalshi_eye` and `polymarket_us` for `pmdata_polymarket_us`. Replace the template's
   `kalshi_events` placeholder in your pack copy. For `iem_asos_1m` and `iem_cli`, supply the station's
   verified `standard_utc_offset_minutes` for local standard time year-round.
3. Mine `~/git/academic-papers` via `research/harness/scripts/query_papers_ro.py` and complete ALL FOUR
   required subsections under `## Explain the Mechanism First` in `research/packs/<pack>/HYPOTHESIS.md`
   (interaction with live alpha & capital displacement, economic mechanism & counterparty, regime-shift
   survival with `<= 2` free parameters, and non-overlap with closed dead ends) plus citations, explicit
   `mechanism_key` / `asset_class` / `venue`, and explicit falsifiers BEFORE writing `strategy.py`.
4. Validate the gate (`PYTHONPATH=research/harness/src python3 -B -m pm_harness check-mechanism research/packs/<pack>`).
   The host verifies the continuing `PM_RESEARCH_LEDGER` and prior campaign history, then runs

   ```bash
   PYTHONPATH=research/harness/src python3 -B -m pm_harness reserve \
     --ledger "$PM_RESEARCH_LEDGER" --batch-dir "$BATCH_DIR" --assignment "$ASSIGNMENT" \
     --trial-id "$TRIAL_ID" --pack-id "$PACK" --pack-dir "research/packs/$PACK" \
     --mechanism-key "$MECHANISM_KEY" --family "$FAMILY" --venue "$VENUE" \
     --asset-class "$ASSET_CLASS" --screen-stage "$SCREEN_STAGE" --provenance "$PROVENANCE" \
     --params-json "$PARAMS_JSON" --hypothesis "$HYPOTHESIS"
   ```

   Both `tier0_prescreen` and `full_pack` require the assignment. The coordinator verifies publication,
   runs the row checks in the development sandbox, then checks duplicates, cooling and study allocation
   under the ledger lock. Dispatch only on exit zero and `PRE_REGISTERED`, matching `batch_id`,
   `preflight_sha256` and `assignment_sha256`, and a positive integer `payload.assigned_study_index_s`.
   Pass that exact integer into screening. Promote a scout under its original reservation.
   A failed assignment records one operational block. Do not launch, complete or record another block.
   Repair the evidence before retrying the same trial. Preserve guard exits 42 and 46.
   After verifying an operational fix, use `record-mutation --failure-tag blocked_data --mutation-type harness_data_unlock`
   with a summary and evidence reference. A reservation alone leaves prior alerts in force.
5. On round completion, the worker records the design-slice lesson and exact verdict in `RESULT.md`, and
   the **host coordinator** closes the reservation with coordinator-measured telemetry (`--wall-seconds`,
   `--tokens-used`, verdict-compatible `--failure-tag`, optional `--near-miss`, and reservation-bound
   `--pack-dir` verification on promotion/lock) and distills verified design-slice lessons (never
   exam/holdout answers) back into `research/memory/RESEARCH_PRIORS.md` via
   `PYTHONPATH=research/harness/src python3 -B -m pm_harness complete --trial-id <id> --verdict <verdict> [--screen-stage full_pack --pack-dir research/packs/<pack>] --lesson "<lesson>" --distill-priors`
   (passing `--screen-stage full_pack` on promoted full-pack outcomes and `--pack-dir` for verified `SURVIVED_DEV` locks).
   Track dev-only yield, token coverage, wasted compute, scientific 5-kill forced mutations
   (`record-mutation`), near-miss autopsies (`record-autopsy`), and 20-study retrospectives
   (`record-retrospective`) via `PYTHONPATH=research/harness/src python3 -B -m pm_harness scorecard --markdown`.

## Phase 1 — Stage-1 `dev_train` Discovery (`sandbox.sh --mode=agent --stage=dev_train --pack "$PACK"`)

- Use the verified development batch from Phase 0 and pass `--batch "$BATCH"` to every data job.
  `sandbox.sh` enforces a **positive allowlist** over `/mnt/data/market-data/local/` (bind-mounting ONLY the
  approved `<batch>/<stage>/`, `<stage>.duckdb`, and optional `pmticks_<stage>` while keeping raw archives,
  `local/clean/`, `.env*`, host `MANIFEST.json`, and sibling stages absent from the sandbox namespace), backed
  in-process by `firewall.py` (which enforces exact dataset split bounds, Dukascopy 0-based BI5 paths, and fails
  closed on globs or undated clean paths). Enforce exact dataset-specific date boundaries from
  `research/harness/configs/datasets.json`:
  - Kalshi Eye: `2026-10-12 .. 2026-11-30` (clean core `>= 2026-11-11`).
  - PMData Polymarket US: `2026-11-11 .. 2026-11-30`.
  - Direct Chainlink, The Odds API, Macro, and Free Weather: `<= 2026-11-30` (for weather nowcasting,
    verify actual observation availability/receipt timestamps before point-in-time replay).
  - Multi-year external anchors (CME 1s, Dukascopy, 0DTE options, Binance 1m): `<= 2025-12-31`.
- Never use Kalshi Demo for pricing or shadow calibration.
- Always price fills via exact L2 depth walk using **post-Dec-31 standard zero-promo fees** at actual order
  sizes and contract-level `fee_type` (`quadratic` vs `quadratic_with_maker_fees`) + `fee_multiplier`
  (`venue_physics.py`, which also encodes exact Kalshi & PM US `[T-60, T-1]` BRTI averaging parity). Use
  `pm_harness.replay` (`L2Book`, `FifoMakerOrder`, `FifoMakerSimulator`, `compute_maker_markouts`) for
  deterministic FIFO maker queue, cancel-on-move, cancellation-race, and markout simulation; treat
  `research/engine/` (`pm-replay`) as a prototype compiled helper until per-market streams and fractional
  sizes land.
- Pass ALL Stage-1 bars:
  1. Causality suite (`pm_harness.registration.verify_causality_suite`: future truncation + separate
     market and `fair_prob` future perturbations across `>= 5` distinct **active decision timestamps**
     covering the strategy's actual inputs — callers must verify non-zero decision coverage — PLUS a
     separate deliberately peeking negative control confirmed to fail).
  2. Latency delay (`+1` tick / `+500ms` or `+1` bar) AND `1.5x` spread/slippage + `+1` tick adverse-fill
     stress stay net positive.
  3. Maker realism: adverse-selection markouts at or below ceilings (`100ms <= 0.25c`, `1s <= 0.35c`,
     `5s <= 0.45c`), queue-position sensitivity, and cancel-on-move stress.
  4. Binary calibration (Brier score, log-loss, ECE, break-even win rate) plus chronological split-half
     (`H1` and `H2`) net EV > 0, worst-week / leave-one-week-out stability, and `+-15%` parameter plateau.
  5. Honest trial count logged in `TrialLedger`; family-wise testing (`pm_harness.stats.circular_block_joint_inference`
     returning exact single-pass raw `p`, step-up BH `q <= 0.05`, and Romano-Wolf `maxT` with per-arm
     marginal collapse checks and `study_index_s=assigned_study_index_s` enforcing
     `B >= max(1000, ceil(10 * s * (s + 1)))` and `alpha_spending_threshold(s)`).
  6. Per-book correlation `max(|rho_daily|, |rho_trade|) <= 0.35` against EVERY active incumbent separately
     (evaluating daily and trade series separately on non-constant inputs).
  7. Square-root impact capacity check (`marginal_sharpe_cliff = 1/9` break-even, `peak_profit = 4/9`) and
     aggregate binary simplex collateral budget (`sum w_i <= 1`).

## Phase 2 — Cryptographic Lock (`REGISTRATION.md` + `REGISTRATION.sha256`)

Only after every Stage-1 bar passes, write `research/packs/$PACK/REGISTRATION.md` per
`.agents/skills/strategy-research/SKILL.md` §5, then lock inside `sandbox.sh` with `--pack` writable:

```bash
research/harness/scripts/sandbox.sh --mode=agent --stage=dev_train \
  --pack "$PACK" -- python3 -B -m pm_harness lock-pack "research/packs/$PACK"
```

This hashes `REGISTRATION.md`, `HYPOTHESIS.md`, and `strategy.py` into `REGISTRATION.sha256` and marks them
`0444`. `lock-pack` performs structural/hash validation only (not statistical screening); the host
coordinator reconciles frozen rules, Stage-1 evidence, trial records, and digest before exam admission.
Stop immediately at lock; any edit after lock invalidates the submission.

## Phase 3 — Lead-Only Private Unseen Exam (`--stage=private_exam`)

Executed solely by the lead (`.agents/skills/strategy-portfolio/SKILL.md`) on `2026-12-01 .. 2026-12-17`
(or `2026-01-01 .. 2026-07-31` for multi-year anchors) with zero retuning:
- Verify `REGISTRATION.sha256` byte-for-byte first and record `EXAM_START` (with a unique attempt
  `trial_id`) -> `EXAM_PASS` / `EXAM_FAILED` in the lead-only ledger plus an immutable `EvidenceEnvelope`.
- Require positive net EV overall, on both halves, ex-top-2 trades / ex-best day, under delay and `1.5x`
  friction stress, markout ceilings (`<= 0.25c / 0.35c / 0.45c`), calibration superiority, step-up
  Benjamini-Hochberg (`q <= 0.05`), and Romano-Wolf `maxT` (`L in {5, 21}` days). Because
  `stats.validate_block_length` requires `1 <= block_len <= n // 2` (so `L = 21` requires `n >= 42`
  observations to prevent degenerate complete-sample rotations), a `<= 41`-day unseen sample (including
  `Dec 1–17`, `17` days) cannot satisfy `L = 21` days on its own: score `adaptive_block_lengths(n)` (e.g.
  `L = 5` on `Dec 1–17`) and classify `< 42` daily observations as insufficient evidence for `L = 21`
  graduation until `n >= 42` unseen exam days accumulate (or an owner-approved short-window statistical
  design is pre-registered).
- Require independent zero-shared-code reproduction from `REGISTRATION.md` (`0` unexplained diffs) and
  portfolio admission under `.agents/skills/strategy-portfolio/SKILL.md` §2.
- For any cross-venue basis strategy, require a signed Equivalence Certificate passing both structural
  validation (`venue_physics.validate_equivalence_certificate`) and independent lead verification of
  signatures, expiration, oracle, 1s averaging boundaries, and settlement rules.
- **Lead-only conversion monitoring (`pm_harness exam-brake`):** Periodically run the read-only,
  coarse-aggregate `exam-brake` monitor strictly on the lead host against an external exam ledger outside
  the repository root to audit overall and rolling `EXAM_PASS / (EXAM_PASS + EXAM_FAILED)` conversion.
  Never feed even aggregate brake output back into Stage-1 workers, `frontier`, `scorecard`, or shared
  `RESEARCH_PRIORS.md`.

## Phase 4 — Single-Use Sealed Holdout Veto (`--stage=holdout`)

The `>= 2026-12-18` window (cross-vendor Kalshi Eye + TickFoundry + PMData + The Odds API overlap, plus
virgin native live L2 `>= 2026-12-25`) is strictly a single-use veto unlocked ONLY via explicit lead
receipt after `EXAM_PASS` on an adequate unseen sample, independent reproduction, portfolio admission,
frozen git commit, and explicit written owner approval. Perform the Kalshi Eye vs. TickFoundry cross-vendor
audit inside the authorized holdout veto (never before unlock, because TickFoundry is itself sealed).

## Phase 5 — Production Rust Graduation & Live Monitoring (Graduation Prerequisites)

1. Graduate surviving strategy into pure Rust (`strategies/<name>/`, `venues/<venue>/`, `platform/`) via
   `.agents/skills/dev-cycle/SKILL.md` with `0` replay diffs against offline L2 frames. (Domestic venue
   adapters, centralized risk/netting/SMP, production `execution_physics.v1` exporter, and Page-CUSUM
   shelving automation are graduation prerequisites not yet implemented in `Cargo.toml`.)
2. Run native production shadow (`>= 14–30` days; Polymarket US requires documented written §19 approval
   and `--confirm-s19-approved`), then minimum-size `$1/event` live pilot (only on explicit owner go-ahead
   per `AGENTS.md`).
3. Enforce post-settlement live-vs-backtest parity, outcome-blind `execution_physics.v1` exports
   (closed 7-key mechanical telemetry built solely by `pm_harness.telemetry_physics.build_execution_physics`
   and validated by `firewall.validate_execution_physics`: `schema`, `venue`, `spread_ticks_p95`,
   `entry_effective_ms_p50`, `entry_effective_ms_p95`, `cancel_effective_ms_p50`, `cancel_effective_ms_p95`
   — strictly zero timestamps, fill counts, slippage, markouts, or PnL!), and owner-authorized resetting
   Page-CUSUM shelving built on `venue_physics.page_cusum_shelve`.
