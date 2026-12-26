---
name: strategy-research
description: >-
  Use when discovering, designing, prototyping, or screening an offline trading strategy for Kalshi
  (Events or Perpetuals), Polymarket US, or Crypto.com US strictly on dev_train data through
  cryptographic registration lock (REGISTRATION.md + REGISTRATION.sha256) for the lead's private exam.
  Grants zero private-exam, sealed-holdout, live-order, or deployment authority.
---

# Strategy research (Stage-1 alpha discovery)

Discover genuinely durable, capacity-aware trading alpha for **Kalshi (Events + Perpetuals)**,
**Polymarket US (`QCX LLC`)**, and **Crypto.com Exchange US** strictly on physically isolated `dev_train`
data, then freeze passing candidates for the lead's private unseen exam. Read
`.agents/skills/research-harness/SKILL.md` and `research/harness/PLAYBOOK.md` first. `AGENTS.md` applies
without restatement.

Use `.agents/skills/strategy-portfolio/SKILL.md` for private exams, zero-shared-code reproduction,
portfolio admission, sealed holdout vetoes, Rust production parity and live rollout. Use
`.agents/skills/feature-dev/SKILL.md` and `.agents/skills/dev-cycle/SKILL.md` for shared codebase changes.

## 1. Non-negotiable data firewall and mission scope

1. **Stage-1 `dev_train` ONLY & mandatory zero-scan preflight:** Run inside
   `research/harness/scripts/sandbox.sh --mode=agent --stage=dev_train --pack <pack> --batch <batch_id>`
   against a host-staged, atomically published `dev_train` batch (positive-allowlist mounts expose ONLY
   `<batch>/dev_train/`, `dev_train.duckdb`, and optional frozen `execution_physics.v1` — zero raw/clean/other-stage
   visibility). Before writing a single line of `strategy.py`, run `pm_harness preflight` on
   `dev_train/preflight_manifest.json` (`<100 ms`); if required datasets, tables, trades, sports, or
   settlements are absent, exit immediately with `BLOCKED_DATA` instead of burning compute. Never list, stat
   or read `private_exam`, `sealed_holdout`, live credentials, live PnL, live fills, or exam ledgers.
   Validate every input path with `pm_harness.firewall.validate_path_for_stage(..., "dev_train")`.
2. **Return-blind execution physics ONLY:** Before replay, verify any host-pinned `execution_physics.v1`
   profile and its SHA-256 via `pm_harness verify-telemetry` against the original research reservation. Use
   only calibration observations available before the evaluated decisions, freeze the profile across all
   registered arms and stress scenarios, apply measured entry/cancel delays to `pm_harness.replay.L2Book` /
   `FifoMakerOrder`, and keep missing execution evidence explicitly uncalibrated. Never access raw
   operational telemetry, profile history, or live drift reports.
3. **Closed dead-ends (never re-grind unless a new structural mechanism is proved):**
   - Blind two-sided market making without a superior fair-value model (empirical ordinary makers lose
     after adverse selection);
   - Routine 50¢ binary taker trading (Kalshi parabolic taker fee rounded up to `$0.01`/order = `2¢` at 1
     contract / `1.75¢` per contract at 100 contracts + spread requires `>52.25%` hurdle; PM US
     post-Dec-31 standard taker fees eliminate thin taker edges);
   - Naive taker-taker cross-venue binary arbitrage (post-Dec-31 combined Kalshi + PM US standard API
     taker fees at `50¢` via `venue_physics.py` are `4¢` at 1 contract or `3.49¢`/contract at 100
     contracts, plus spreads and semantic non-fungibility risk);
   - Continuous expiry-minute linear perpetual delta hedging of ATM binaries (`~$835` notional per `$1`
     ATM binary destroys edge in hedge fees);
   - Naive day-before deterministic GFS weather bots (decayed ~76% in Q3 2026);
   - Public-nowcast Kalshi headline CPI / FOMC directional betting (Kalshi matches or beats Bloomberg and
     Fed Funds);
   - Crypto.com Exchange US high-turnover spot churning at VIP 0 (`25/50 bp`) or OG/CDNA flat-`2¢`
     binaries;
   - Fixed-basis-point (non-volatility/ATR-scaled) stops on perpetual futures.

## 2. Concurrency-adaptive discovery discipline

Never relax a statistical, fee, markout or firewall gate at any worker count; adapt only pre-screening and
hypothesis concentration:

- **Precision tier (`1–3` concurrent workers):** Run a fast deterministic dev-only scout first (testing
  signal frequency, raw gross edge `>= 2×` post-Dec-31 fees, and per-book correlation `<= 0.35` against
  active incumbents) before committing a full pack. Lock tight, high-power plans (`<= 2` free parameters,
  `<= 6` pre-registered rules) aimed at the highest-EV uncrowded frontiers for the active AUM tier.
- **Balanced tier (`4–12` concurrent workers):** Follow the active-tier UCB1 `80/20` allocator in
  `ledger.py` (`80%` ranked by Empirical-Bayes posterior yield + UCB1 uncertainty bonus + `20%`
  worker-scaled protected orthogonal exploration inside active-tier authorized families) while enforcing
  exact-cell deduplication `(mechanism_key, venue, asset_class, params)` and coordinator review for
  near-duplicate parameter variants.
- **Surge tier (`13+` concurrent workers):** Fan out deduplicated pathway matrices across distinct causal
  mechanisms under strict memory (`MemAvailable >= 8 GiB`) and disk (`>= 255 GiB` free) admission guards.

## 3. Mandatory Alpha Anatomy, Explain-the-Mechanism-First gate & literature mining

1. **Read shared live alpha anatomy FIRST:** Before reading closed dead-ends, querying literature, or
   designing any rule, read `research/memory/RESEARCH_PRIORS.md` (pinned `## How Our Live Alpha Works`,
   strictly `dev_train <= 2026-11-30`) and `research/memory/ALPHA_ANATOMY.md` so you know exactly how
   active/baseline sleeves earn edge, where adverse markouts or collateral lockups destroy return, and
   which market states remain unharvested.
2. **Mandatory literature mining (`~/git/academic-papers`):** Query the local read-only RAG database
   (`0.1s`, zero WAL writes inside sandboxes):

```bash
python3 -B research/harness/scripts/query_papers_ro.py query --query "<mechanism, pricing, execution, or sizing question>" --top-k 8
python3 -B research/harness/scripts/query_papers_ro.py research-brief --query "<hypothesis topic>" --top-k 12
```

3. **Mandatory pre-code "Explain the Mechanism First" gate:** **Before writing `strategy.py` or running
   any `dev_train` sweep**, complete `## Explain the Mechanism First` inside
   `research/packs/<pack>/HYPOTHESIS.md` answering all four questions:
   - **`### 1. Interaction with Live Alpha`:** How active/baseline sleeves behave in this market/window,
     and how this idea avoids displacing higher-earning baseline legs (or explicitly beats the displaced
     leg's return-per-collateral-hour budget) and avoids SMP collisions on shared tickers.
   - **`### 2. Economic Mechanism and Counterparty`:** Who is taking the losing side, and why that flow
     produces persistent net edge after realistic execution delay and post-Dec-31 standard venue fees.
   - **`### 3. Regime-Shift Survival` (`<= 2` free parameters):** Why the edge holds across changing
     volatility, spread, and session/synoptic regimes without clock-phase fragility or stacked thresholds.
   - **`### 4. Non-Overlap with Closed Dead Ends`:** Why already-falsified ideas in
     `research/harness/configs/aum_tiers.json` and `research/memory/RESEARCH_PRIORS.md` do not already
     rule this out.
   Also record retrieved citations (`title`, `category`, `path`, `page_start-page_end`), target venue/tier,
   and pre-registered falsifiers. Validate fail-closed BEFORE coding or reserving:

```bash
PYTHONPATH=research/harness/src python3 -B -m pm_harness check-mechanism research/packs/<pack>
```

   Before examining outcomes, the host freezes the [assignment](../../../research/harness/README.md#assignment-evidence)
   against the completed publisher receipt. Replace `kalshi_events` in the template copy. Use `kalshi`
   for `kalshi_eye` or `polymarket_us` for `pmdata_polymarket_us` in the pack, assignment and `$VENUE`.
   Both `iem_asos_1m` and `iem_cli` require the station's verified `standard_utc_offset_minutes`.
   The development sandbox checks contract, day and weather evidence. Launch screening only for a matching
   `PRE_REGISTERED` record with an integer study index. An automatic block needs no second ledger entry.

   Both host-side `PYTHONPATH=research/harness/src python3 -B -m pm_harness reserve --batch-dir "$BATCH_DIR" --assignment "$ASSIGNMENT" --venue "$VENUE" --pack-dir ... --screen-stage <tier0_prescreen|full_pack>` and
   `PYTHONPATH=research/harness/src python3 -B -m pm_harness lock-pack` run the automated structural checks
   (required headings, `<= 2` free parameters across static `PARAM_GRID` when present, `<= 6` arms, known
   OOS/holdout pattern scan, active-tier family check, and hard auto-cooling check on `reserve`); the host
   coordinator additionally binds resolved `pack_dir` identity, conveys the exact returned integer
   `assigned_study_index_s` into the worker invocation, owns wall/token telemetry recording, and reconciles
   frozen rules, Stage-1 evidence, trial records, and reservation-bound manifest verification
   (`complete --pack-dir ...`) before exam admission. Tier-0 `$0` scouts reserve hypothesis-only directories
   with `--screen-stage tier0_prescreen` and can promote to `SURVIVED_DEV` ONLY via `--screen-stage full_pack`
   plus verified `REGISTRATION.sha256` on the exact reserved pack directory. Because
   `sandbox.sh --mode=agent --pack <pack>` mounts the shared campaign ledger and
   `research/memory/RESEARCH_PRIORS.md` read-only and strips host env vars, the **host coordinator** runs
   `reserve` and `complete --trial-id <id> --verdict <verdict> --lesson "<lesson>" --distill-priors` outside
   the sandbox while the worker writes strictly inside `research/packs/<pack>` and `/tmp`.

## 4. Honest Stage-1 development screening

Start `research/packs/<pack>/RESULT.md` immediately and record every tested variant, failure and null so
future rounds never repeat closed cells.

1. **Causal strategy contract (`research/packs/<pack>/strategy.py`):** Self-contained, deterministic,
   zero-network module exporting `PACK_META` (`venue`, `asset_class`, `mode`, `aum_tier`, `mechanism_key`),
   `PARAM_GRID` (`<= 2` monotonic free parameters / `<= 6` arms), and pure causal `generate_signals(stream, params)`
   using only information available at `ts_recv_ns <= decision_ts_ns`.
2. **Venue-exact L2 book-walk & fee physics (`pm_harness.venue_physics`):**
   - Price every fill against real L2 order-book depth using `pm_harness.replay.L2Book` / `FifoMakerOrder`
     and `pm_harness.venue_physics.resolve_kalshi_event_fee` (reading contract-level `fee_type` and
     `fee_multiplier` strictly from `markets` metadata; zero float money math, zero expired 2026 promo
     rebates). Enforce account-level cash, tier event-debit caps, and isolated-perp maintenance-margin
     survival via `pm_harness.portfolio.replay_capital` (failing immediately on any margin breach or
     oversized pilot debit!).
   - Respect exact settlement clocks & availability timestamps: verified 60-sample `[T-60, T-1]` CF
     Benchmarks BRTI averaging for Kalshi (`3,666/3,666` parity) and Polymarket US (`require_complete=True`);
     NWS station LST climate-day boundaries AND demonstrated observation availability/receipt timestamps for
     weather nowcasting; exact `Europe/London` `10:30`/`12:00` / Tokyo `09:55` / WM/R `16:00` clocks;
     Shin/Power-devigged sharp books at frozen pre-game horizons.
   - Verify statistical power (`event_effective_sample_size`, `required_effective_sample_size`), non-degenerate
     block lengths (`validate_block_length` / `adaptive_block_lengths`), Empirical-Bayes shrinkage
     (`shrink_edge_empirical_bayes`), and emit `golden_inputs.jsonl` / `golden_intents.jsonl` /
     `golden_execution.jsonl` traces (including skips/refusals) verified via `pm_harness compare-traces`
     for zero-friction zero-shared-code audit and Rust parity.
   - For probability forecasters, compare **Proper Betting** (keyed to strictly proper scoring rules) vs.
     fractional Kelly — never assume raw Brier-score accuracy converts into positive trading PnL.
3. **Mandatory Stage-1 survival checks (ALL required before locking):**
   - **Causality suite (`pm_harness.registration.verify_causality_suite`):** future-truncation invariance
     + separate future-perturbation invariance (market quotes/price/size and `fair_prob` perturbed
     independently while preserving numeric types and uncrossed quotes) across `>= 5` distinct **active
     decision timestamps** covering the strategy's actual inputs (callers must verify non-zero decision
     coverage rather than relying on default indices alone) + a separate deliberately peeking negative
     control confirmed to fail.
   - **Execution & markout realism:**
     - Maker strategies: verify adverse-selection markouts clear Week-1 ceilings (`100ms <= 0.25¢`,
       `1s <= 0.35¢`, `5s <= 0.45¢`), include queue-position sensitivity, and test cancel-on-move behavior.
     - Latency delay check: shift decisions `+1` tick / `+500ms` (or `+1` bar for slow/weather/sports
       models) and require net positive post-fee EV after delay.
     - Fee/slippage stress: positive net EV under `1.5×` spread/slippage and `+1` tick adverse fill shift.
   - **Calibration & stability:**
     - Binary models: report Brier score, log-loss, ECE, break-even win rate, and positive net EV across
       both chronological halves of `dev_train` (`H1` and `H2`) plus worst week / leave-one-week-out.
     - Parameter plateau: verify `±15%` neighboring parameter stability (reject single-point spikes).
     - Honest trial count: record EVERY hypothesis and parameter arm tried in `TrialLedger` (no silent
       pruning); evaluate family-wise error control via
       `pm_harness.stats.circular_block_joint_inference(..., study_index_s=assigned_study_index_s)`
       (exact single-pass raw `p`, step-up BH `q <= 0.05`, and Romano-Wolf `maxT` with per-arm marginal
       collapse checks and mandatory `B >= max(1000, ceil(10·s·(s+1)))` using the coordinator-supplied
       campaign-wide `assigned_study_index_s`).
   - **Capacity & orthogonality check:**
     - Compute standalone square-root impact capacity (`pm_harness.venue_physics.sqrt_impact_capacity`:
       marginal-Sharpe cliff at `1/9` break-even, peak dollar profit at `4/9`).
     - Verify per-book daily and trade correlation `<= 0.35` against each active incumbent (or the frozen
       `dev_train` baseline reference in `research/memory/ALPHA_ANATOMY.md` when no live sleeve is active)
       separately on non-constant inputs using development-safe summaries only.

## 5. Cryptographic lock and handoff (`REGISTRATION.md` + `REGISTRATION.sha256`)

Only when a candidate clears **every** Stage-1 check above:

1. Write `research/packs/<pack>/REGISTRATION.md` freezing exact signal/quoting rules, venue & fee
   schedule, `PARAM_GRID` (`<= 6` arms), mechanism rationale, literature citations, exact `dev_train`
   trial count, capacity estimate, and `dev_train` metrics.
2. Lock with `PYTHONPATH=research/harness/src python3 -B -m pm_harness lock-pack research/packs/<pack>`
   (writes `REGISTRATION.sha256` covering `REGISTRATION.md`, `HYPOTHESIS.md`, and `strategy.py` and sets
   read-only `0444` on locked artifacts).
3. **Stop immediately at lock.** Never edit registered files after hashing, never inspect `private_exam`
   or `sealed_holdout` data, record the concise design-slice lesson in `RESULT.md` for the host
   coordinator to close the reservation and distill into `research/memory/RESEARCH_PRIORS.md` via
   `PYTHONPATH=research/harness/src python3 -B -m pm_harness complete --trial-id <id> --verdict SURVIVED_DEV --screen-stage full_pack --pack-dir research/packs/<pack> --lesson "<lesson>" --distill-priors`
   (`distill-lesson` alone does not close a reservation; zero exam/holdout content), and hand off to
   `.agents/skills/strategy-portfolio/SKILL.md`.

If no candidate clears Stage 1, leave no `REGISTRATION.sha256`, record all tested mechanisms, kill
diagnostics, exact `KILLED_*` / `NULL` / `FAILED` verdict, and the proposed design-slice lesson truthfully
in `RESULT.md` so the host coordinator closes the reservation in `ledger.py` with
`complete --trial-id <id> --verdict <verdict> [--screen-stage full_pack] --lesson "<lesson>" --distill-priors`
(passing `--screen-stage full_pack` when a scout promoted to full-pack evaluation before failing), and clean
all scratch files.
