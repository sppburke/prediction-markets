# Offline Research Playbook (`research/harness`)

End-to-end discipline for discovering, validating, locking, examining, and graduating quantitative trading
strategies across **Kalshi**, **Polymarket US**, and **Crypto.com Exchange US**.

## Phase 0 — Alpha Anatomy, Mechanism-First Gate & Pre-Registration

1. Read `research/memory/RESEARCH_PRIORS.md` (pinned `## How Our Live Alpha Works` at the top, strictly
   `dev_train <= 2026-11-30`), `research/memory/ALPHA_ANATOMY.md`, and the dev-train-safe frontier brief
   (`PYTHONPATH=research/harness/src python3 -B -m pm_harness frontier --markdown`) to pick an uncrowded,
   active-tier orthogonal family (`weather_emos`, `crypto_15m_maker`, `metals_fix_15m`,
   `intra_venue_structural_arb`, `sports_sharp_pregame`, etc.) and verify the mechanism is NOT in
   `research/harness/configs/aum_tiers.json` `closed_dead_ends`.
2. Mine `~/git/academic-papers` via `research/harness/scripts/query_papers_ro.py` and complete ALL FOUR
   required subsections under `## Explain the Mechanism First` in `research/packs/<pack>/HYPOTHESIS.md`
   (interaction with live alpha & capital displacement, economic mechanism & counterparty, regime-shift
   survival with `<= 2` free parameters, and non-overlap with closed dead ends) plus citations and explicit
   falsifiers BEFORE writing `strategy.py`.
3. Validate the gate (`PYTHONPATH=research/harness/src python3 -B -m pm_harness check-mechanism research/packs/<pack>`).
   Then the **host coordinator** reserves `(mechanism_key, venue, asset_class, params)` in `CampaignLedger`
   (`PYTHONPATH=research/harness/src python3 -B -m pm_harness reserve --pack-dir research/packs/<pack> ...`)
   outside the read-only sandbox BEFORE running any backtest so ungrounded ideas and duplicate cells fail at
   zero compute cost.
4. On round completion, the worker records the design-slice lesson in `RESULT.md` and the **host
   coordinator** closes the trial and distills verified design-slice lessons (never exam/holdout answers)
   back into `research/memory/RESEARCH_PRIORS.md` via
   `PYTHONPATH=research/harness/src python3 -B -m pm_harness complete --distill-priors ...`.

## Phase 1 — Stage-1 `dev_train` Discovery (`sandbox.sh --mode=agent --stage=dev_train`)

- Enforce strict date boundaries from `research/harness/configs/datasets.json`:
  - Kalshi Eye: `2026-10-12 .. 2026-11-30` (clean core `>= 2026-11-11`).
  - PMData Polymarket US: `2026-11-11 .. 2026-11-30`.
  - Direct Chainlink & The Odds API: `<= 2026-11-30`.
  - Multi-year external anchors (CME 1s, Dukascopy, ThetaData, Binance 1m): `<= 2025-12-31`.
- Never use Kalshi Demo for pricing or shadow calibration.
- Always price fills via L2 depth walk using **post-Dec-31 standard zero-promo fees** (`venue_physics.py`
  / `research/engine/`).
- Pass ALL Stage-1 bars:
  1. Causality suite (`pm_harness.registration.verify_causality_suite`: future truncation + future
     perturbation + negative peeking test).
  2. Latency delay (`+1` tick / `+500ms` or `+1` bar) and `1.5x` spread/slippage stress stay positive.
  3. Maker markout ceilings (`100ms <= 0.25c`, `1s <= 0.35c`, `5s <= 0.45c`).
  4. Chronological split-half (`H1` and `H2`) net EV > 0 and `+-15%` parameter plateau stability.
  5. Honest trial count logged in `TrialLedger`; bootstrap `B >= max(1000, ceil(10 * s * (s + 1)))`.
  6. Per-book correlation `max(|rho_daily|, |rho_trade|) <= 0.35` against EVERY active incumbent separately.
  7. Square-root impact capacity check (`marginal_sharpe_cliff = 1/9` break-even, `peak_profit = 4/9`).

## Phase 2 — Cryptographic Lock (`REGISTRATION.md` + `REGISTRATION.sha256`)

Run `python3 -B -m pm_harness lock-pack research/packs/<pack>` once every Stage-1 bar passes. This hashes
`REGISTRATION.md`, `HYPOTHESIS.md`, and `strategy.py` into `REGISTRATION.sha256` and marks them `0444`.
Stop immediately at lock; any edit after lock invalidates the submission.

## Phase 3 — Lead-Only Private Unseen Exam (`--stage=private_exam`)

Executed solely by the lead (`strategy-portfolio`) on `2026-12-01 .. 2026-12-17` (or `2026-01-01 .. 2026-07-31`
for multi-year anchors) with zero retuning:
- Verify `REGISTRATION.sha256` byte-for-byte first.
- Require positive net EV overall, on both halves, under delay and `1.5x` friction stress, passing
  markout ceilings, step-up Benjamini-Hochberg (`q <= 0.05`), and Romano-Wolf `maxT` (`L in {5, 21}`).
- Require independent zero-shared-code reproduction from `REGISTRATION.md` (`0` unexplained diffs).
- For any cross-venue basis strategy, require a valid signed Equivalence Certificate
  (`venue_physics.validate_equivalence_certificate`).

## Phase 4 — Single-Use Sealed Holdout Veto (`--stage=holdout`)

The `>= 2026-12-18` window (cross-vendor Kalshi Eye + TickFoundry + PMData + The Odds API overlap, plus
virgin native live L2 `>= 2026-12-25`) is strictly a single-use veto unlocked only after `EXAM_PASS`,
independent reproduction, frozen commit, and explicit written owner approval.

## Phase 5 — Production Rust Graduation & Live Monitoring

1. Graduate surviving strategy into pure Rust (`strategies/<name>/`, `venues/<venue>/`, `platform/`) via
   `.agents/skills/dev-cycle/SKILL.md` with `0` replay diffs against offline L2 frames.
2. Run native production shadow (`>= 14–30` days), then minimum-size `$1/event` live pilot (only on
   explicit owner go-ahead per `AGENTS.md`).
3. Enforce post-settlement live-vs-backtest parity, outcome-blind `execution_physics.v1` exports every
   `30` fills, and resetting Page-CUSUM auto-shelving (`venue_physics.page_cusum_shelve`).
