---
name: strategy-portfolio
description: >-
  Lead-only lifecycle owner for prediction-markets: run private unseen exams on checksum-locked
  strategy-research packs, perform independent zero-shared-code reproduction, enforce cross-venue
  Equivalence Certificates, govern AUM-tier portfolio admission and correlation/capacity caps, control
  single-use sealed holdout vetoes, verify Rust production parity, and manage staged rollout, live
  markout drift monitoring, and Page-CUSUM auto-shelving.
---

# Strategy portfolio (Private exam, admission, parity & lifecycle)

Lead-only governance for advancing checksum-locked `strategy-research` packs from private unseen exam
through portfolio admission, sealed holdout veto, Rust production graduation, staged live rollout, and
continuous post-settlement monitoring. Read `.agents/skills/research-harness/SKILL.md` and
`research/harness/configs/aum_tiers.json` first. `AGENTS.md` applies without restatement.

## 1. Private unseen exam (`--stage=private_exam`)

Run strictly by the lead inside `research/harness/scripts/sandbox.sh --mode=sweep --stage=private_exam --pack <pack>`
— never inside Stage-1 `dev_train` workers and never leaking exam outcomes back into `strategy-research`
prompts.

1. **Fail-closed lock & mechanism verification:** Run
   `pm_harness.registration.verify_registration_manifest(pack_dir)` byte-for-byte before reading any exam
   file. Reject symlinks, path escapes, missing files, post-lock edits, missing Explain-the-Mechanism-First
   sections, `> 2` free parameters, or OOS/holdout leakage markers.
2. **Zero-retuning frozen scoring:** Evaluate every registered arm (`<= 6`) on the unseen `private_exam`
   window (`2026-12-01..2026-12-17` for Kalshi/PM US/Odds API; `2026-01-01..2026-07-31` for multi-year
   external anchors) with ZERO threshold, feature, direction or asset changes.
3. **Mandatory exam marks (ALL required for `EXAM_PASS`):**
   - **Causality & exact fees:** Full causality suite passes; strictly positive post-fee net EV under
     post-Dec-31 standard venue fees (`venue_physics.py`) AND `1.5×` spread/slippage stress AND `+1` tick
     / `+500ms` latency delay.
   - **Chronological split-half consistency:** Positive post-fee net EV separately on BOTH halves of
     `private_exam` (`H1` and `H2`) and ex-top-2 trades / ex-best-day survival.
   - **Markout & calibration:** Maker markouts remain at or below Week-1 kill ceilings (`100ms <= 0.25¢`,
     `1s <= 0.35¢`, `5s <= 0.45¢`); binary forecasters beat market Brier/log-loss and break-even win rate.
   - **Multiple-testing control:** Step-up Benjamini-Hochberg (`q <= 0.05`) across all registered arms in
     the pack and multi-pack batch, plus Romano-Wolf `maxT` (`alpha_s = 0.10 / (s·(s+1))`) on circular-block
     bootstraps using non-degenerate block lengths enforced by `pm_harness.stats.validate_block_length`
     (`block_len <= n // 2`, preventing the 22-day / 21-block fair-coin false-positive degeneracy!). On the
     17-day `2026-12-01..2026-12-17` window, `adaptive_block_lengths(17)` scores `L = 5` and classifies
     `n < 42` unseen exam days as insufficient for `L = 21` block graduation until adequate independent
     clusters (`event_effective_sample_size`) and statistical power accumulate.
   - **Capital feasibility & incremental growth:** Verify `pm_harness.portfolio.replay_capital` passes at
     actual tier pilot/target sizes (catching isolated-margin breaches and event-cap overruns) and verify
     positive matched-day `incremental_log_growth` ($\Delta g > 0$) against the incumbent portfolio.
   - **Tamper-evident recording:** Record `EXAM_START` with a unique attempt `trial_id` before scoring and
     `EXAM_PASS`, `EXAM_COMPLETE`, or `EXAM_FAILED` in the lead-only hash-chained ledger
     (`evidence.TrialLedger`, kept strictly outside every worker-mounted repository root).
     Periodically audit overall and rolling `EXAM_PASS / (EXAM_PASS + EXAM_FAILED)` conversion strictly on
     the lead host via `PYTHONPATH=research/harness/src python3 -B -m pm_harness exam-brake --dev-ledger <dev_trials.jsonl> --exam-ledger <external_exam_ledger.jsonl> --markdown`
     (which fails closed inside worker environments or on repo-internal exam paths, enforces the 4-event
     exam allowlist, excludes ungraded `EXAM_COMPLETE` and open attempts, and emits coarse aggregate metrics
     only — NEVER feed its output back into Stage-1 workers, `frontier`, `scorecard`, or `RESEARCH_PRIORS.md`).
     Seal every exam with an immutable `EvidenceEnvelope`.
4. **Independent zero-shared-code reproduction:** Before advancing any `EXAM_PASS` candidate, an independent
   auditor re-implements the frozen `REGISTRATION.md` rules from raw data without importing the author's
   `strategy.py` and verifies exact trade/fill/PnL parity (`0` unexplained diffs).

## 2. Portfolio admission, correlation, capacity and Equivalence Certificates

Admit an independently reproduced `EXAM_PASS` strategy only when it improves portfolio risk-adjusted log
growth under `research/harness/configs/aum_tiers.json`:

1. **Individual per-book orthogonality (never pooled):** Verify `max(|rho_daily|, |rho_trade|) <= 0.35`
   against EVERY active/pending strategy in the portfolio separately (excluding only the replaced target
   in an explicit 1-for-1 replacement). Track spectral effective independent bets `N_eff`.
2. **Capacity & AUM-tier fit:** Verify square-root impact capacity (`1/9` marginal-Sharpe cliff, `4/9`
   peak profit), enforce Quarter-Kelly sizing with binary simplex collateral constraint (`sum w_i <= 1`),
   and obey AUM-tier venue caps:
   - Tier 0 (`$3k → $15k`): 6 core configs, `$0/mo` recurring data burn, `$1–$5/event`, `$10–$30` max
     simultaneous stressed loss.
   - Tier 1 (`$15k → $100k`): up to 18 configs, Kalshi `55%` / PM US `25%` / Crypto.com US `20%`, freeze
     saturated weather city dollar size as books fill.
   - Tier 2 (`$100k → $1M`): up to 60 configs, activate Kalshi Perpetuals (`15%`), multi-market logit-space
     0¢ MM, Breeden-Litzenberger options ladders, Sports Combo copula pilots (keep funded sports `<= 10%`
     NAV while monitoring Texas legislative risk).
   - Tier 3 (`$1M → $10M`): up to 300 configs, unlock Kalshi Perps 0 bp maker (`$10M` 30d vol), Crypto.com
     VIP 2 0 bp maker (`$5M` 30d vol), Kalshi RFQ Combos, PM US maker rebates.
   - Tier 4–5 (`$10M → $300M+`): respect domestic 3-venue saturation (`~$15M` base cap: `$6M` Kalshi Events,
     `$6M` Kalshi Perps, `$2M` PM US, `$1M` Crypto.com US; `$25M–$50M` only with institutional DMM/RFQ)
     and rotate `10% → 95%` into external CME/Cboe/Prime FX venues.
3. **Mandatory Equivalence Certificate for cross-venue basis arbitrage:** No passive-taker cross-venue
   strategy (Kalshi ↔ PM US or Perps ↔ Spot) may advance without a signed Equivalence Certificate passing
   both the structural schema check (`pm_harness.venue_physics.validate_equivalence_certificate`, which
   validates required fields, distinct venues, and boolean flags) and independent lead verification of
   signatures, expiration date, identical underlying oracle, exact 1-second averaging boundaries, and
   identical tie/OT/forfeit/void settlement rules.

## 3. Sealed single-use holdout veto (`--stage=holdout`)

1. The sealed holdout (`>= 2026-12-18` cross-vendor Kalshi Eye + TickFoundry + PMData + Odds API overlap,
   plus virgin native Day-0 L2 `>= 2026-12-25`) is strictly a **single-use veto**, never proof of edge and
   never re-opened for tuning.
2. Unlock ONLY via explicit lead-only holdout receipt after: (a) `EXAM_PASS` on an adequate unseen sample,
   (b) independent zero-shared-code reproduction, (c) portfolio admission approval, (d) frozen git commit,
   and (e) explicit written owner approval. Perform the Kalshi Eye vs. TickFoundry (`2026-12-18..2026-12-24`)
   cross-vendor clock/fill audit **inside** the authorized single-use holdout veto (never before unlock, as
   TickFoundry is itself a sealed-holdout dataset).

## 4. Rust graduation prerequisites, centralized risk/netting and staged live rollout

Currently `Cargo.toml` contains only the switched-off Polymarket International adapter and copy-trade
strategy. Domestic venue adapters under `venues/` (Kalshi, Polymarket US, Crypto.com US), centralized
risk/netting/SMP, live drift monitoring, and Page-CUSUM shelving automation are **graduation prerequisites**
that must be built and verified via `dev-cycle` before any domestic strategy runs live.

1. **Production graduation (`dev-cycle`):** Translate verified strategy logic cleanly into pure Rust under
   `strategies/<strategy>/` emitting typed `OrderIntent`s only (`rust_decimal`, zero floats, deterministic
   replay), backed by its venue adapter under `venues/<venue>/` and shared `platform/` core (single
   serialized risk writer, internal target-position netting, exchange SMP `taker_at_cross` / FIX / `stp_id`,
   append-only `platform/event-log`). Verify `0` signal/fill diffs between Python research replay and Rust
   production replay on identical recorded L2 inputs.
2. **Staged live activation (explicit owner go-ahead required per `AGENTS.md`):**
   - **Stage A — Native Production Shadow (`>= 14–30` days):** Run against live production WebSocket L2
     (never Kalshi Demo!; for Polymarket US, documented written Participant Agreement §19 archival approval
     and `--confirm-s19-approved` are required before production WebSocket recording) recording
     hypothetical fills, queue estimates, markouts and latency waterfalls.
   - **Stage B — Minimum-Size Live Pilot:** 1 venue & 1 strategy at a time, `$1/event`, `$10` open cap,
     `$10` Week-1 venue loss cap, live markout kill switches (`100ms > 0.25¢`, `1s > 0.35¢`, `5s > 0.45¢`).
   - **Stage C — Tier Scaling:** Graduate only after post-settlement live-vs-backtest parity (`0` outcome
     or clock mismatches) and realized markout/slippage reconciliation confirm modeled execution costs.

## 5. Live drift monitoring, outcome-blind firewall and shelving (graduation prerequisites)

- **Post-settlement live-vs-backtest parity:** Compare every settled live trade 1-for-1 against recorded
  L2 + settlement-oracle replay (verified 60-sample `[T-60, T-1]` CF Benchmarks BRTI window on both Kalshi
  and Polymarket US, station CLI report, and contract-level fees). Any outcome or clock mismatch halts that
  strategy immediately as a P0 execution bug.
- **Outcome-blind live-to-research firewall (`execution_physics.v1`):** The lead owns private execution
  mirrors, lifecycle reconciliation, fee drift, realized markouts, settlement parity, and Page-CUSUM
  monitoring. Only `pm_harness publish-telemetry` may generate worker-visible `execution_physics.v1`
  profiles (strict 7-key mechanical schema, single execution mode, source-level temporal eligibility
  `<= cutoff_ns`, fixed `30`-observation cadence with per-metric support, private evidence receipt, and
  independent SHA-256 verification before exam admission). Never pass live PnL, win rates, markouts,
  equity curves, or shelving outcomes back into `strategy-research`.
- **Resetting Page-CUSUM shelving (`pm_harness.venue_physics.page_cusum_shelve`):** The harness currently
  provides the pure drift detector only; production integration that monitors live realized edge vs.
  modeled edge and shelves a strategy to shadow on drift or markout breach is a graduation prerequisite
  and must obey `AGENTS.md` ("Production") owner authorization before activation or intervention.
- **Frozen Development Reference vs. Operational Roster:** Maintain independent operational and development
  reference portfolios. Graduation and shelving update operational state ONLY and NEVER trigger a Stage-1
  `RESEARCH_PRIORS.md` / `ALPHA_ANATOMY.md` refresh or alter discovery worker priorities. Refresh discovery
  references strictly on a pre-registered `dev_train`-only schedule with zero `private_exam`,
  `sealed_holdout`, or live-PnL numbers.
