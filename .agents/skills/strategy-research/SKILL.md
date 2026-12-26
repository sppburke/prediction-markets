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

1. **Stage-1 `dev_train` ONLY:** Run inside `research/harness/scripts/sandbox.sh --mode=agent --stage=dev_train --pack <pack> [--batch <batch_id>]`
   against a host-staged, independently verified `dev_train` batch (`sandbox.sh` masks configured OOS/holdout
   paths over a read-only host root rather than enforcing a strict positive-allowlist filesystem). Never
   list, stat or read `private_exam` (`2026-12-01..2026-12-17`; external anchors `2026-01-01..2026-07-31`),
   `sealed_holdout` (`>= 2026-12-18`, including TickFoundry cross-check slices and virgin native live L2;
   external anchors `>= 2026-08-01`), live credentials, live PnL, live fills, or exam ledgers. Validate every
   registered input path with `pm_harness.firewall.validate_path_for_stage(..., "dev_train")`.
2. **Return-blind execution physics ONLY:** Consume live execution reality strictly through validated
   `execution_physics.v1` (closed schema with `sample_signals` in multiples of `30`; source-side verified
   for 30-fill aggregation and outcome removal) and `research/harness/configs/venue_physics.json` (fees,
   latencies, depth, settlement clocks, venue rules — never live win/loss outcomes or PnL).
3. **Closed dead-ends (never re-grind unless a new structural mechanism is proved):**
   - Blind two-sided market making without a superior fair-value model (empirical ordinary makers lose
     after adverse selection);
   - Routine 50¢ binary taker trading (Kalshi parabolic taker fee rounded up to `$0.01`/order = `2¢` at 1
     contract / `1.75¢` per contract at 100 contracts + spread requires `>52.25%` hurdle; PM US
     post-Dec-31 standard taker fees eliminate thin taker edges);
   - Naive taker-taker cross-venue binary arbitrage (post-Dec-31 combined taker fees at `50¢` via
     `venue_physics.py` are `3.75¢` at 1 contract or `3.50¢`/contract at 100 contracts, plus spreads and
     semantic non-fungibility risk);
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
- **Balanced tier (`4–12` concurrent workers):** Interleave `40% Deeper / 40% Adjacent / 20% Different`
  mechanisms plus literature-grounded wildcards while enforcing exact-cell deduplication
  `(mechanism_key, venue, asset_class, params)` in `ledger.py` and coordinator review for near-duplicate
  parameter variants.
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

   Both host-side `PYTHONPATH=research/harness/src python3 -B -m pm_harness reserve --pack-dir ...` and
   `PYTHONPATH=research/harness/src python3 -B -m pm_harness lock-pack` run the automated structural checks
   (required headings, `<= 2` free parameters across static `PARAM_GRID` when present, `<= 6` arms, known
   OOS/holdout pattern scan, and active-tier family check on `reserve`); the host coordinator additionally
   reconciles frozen rules, Stage-1 evidence, trial records, and digest before exam admission. Because
   `sandbox.sh --mode=agent --pack <pack>` mounts the shared campaign ledger and
   `research/memory/RESEARCH_PRIORS.md` read-only, the **host coordinator** runs `reserve` and
   `complete --trial-id <id> --verdict <verdict> --lesson "<lesson>" --distill-priors` outside the sandbox
   while the worker writes strictly inside `research/packs/<pack>` and `/tmp`.

## 4. Honest Stage-1 development screening

Start `research/packs/<pack>/RESULT.md` immediately and record every tested variant, failure and null so
future rounds never repeat closed cells.

1. **Causal strategy contract (`research/packs/<pack>/strategy.py`):** Self-contained, deterministic,
   zero-network module exporting `PACK_META` (`venue`, `asset_class`, `mode`, `aum_tier`, `mechanism_key`),
   `PARAM_GRID` (`<= 2` monotonic free parameters / `<= 6` arms), and pure causal `generate_signals(stream, params)`
   using only information available at `ts_recv_ns <= decision_ts_ns`.
2. **Venue-exact L2 book-walk & fee physics (`pm_harness.venue_physics`):**
   - Price every fill against real L2 order-book depth (never mid-price or last-trade-price fills!) using
     exact `Decimal` **post-Dec-31 standard fee schedules** at actual order sizes (`ceil` to `$0.01`/order
     on Kalshi, `$0.0001`/order on PM US; zero temporary promo rebates!). Compiled `.pmticks` / `pm-replay`
     are limited single-series book-replay and fee helpers (whole-contract rounded sizes; trade frames only
     increment a counter while signal frames generate fills, assuming passive maker signals fill; unresolved
     markouts are omitted from the mean and return `0` only when none resolve at that horizon) — treat them
     as a fast helper only, and require per-market separation, preserved fractional sizes, modeled maker
     fills, and observed markout coverage before accepting execution evidence.
   - Respect exact settlement clocks & availability timestamps: Kalshi `[T-60, T]` CF Benchmarks RTI vs.
     Polymarket US half-open `[T-60, T-1]` BRTI averaging; NWS station LST climate-day boundaries AND
     demonstrated observation availability/receipt timestamps for weather nowcasting (historical IEM 1m
     ASOS carries no receipt timestamp); exact `Europe/London` `10:30` (Gold) and `12:00` (Silver) / Tokyo
     `09:55` / WM/R `16:00` clocks for fixings; Shin/Power-devigged sharp books (Pinnacle/Circa/Betfair) at
     frozen pre-game horizons (`6h`, `2h`, `30m`) for sports.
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
       pruning); evaluate family-wise error control (`pm_harness.stats`) with `B >= max(1000, ceil(10·s·(s+1)))`.
   - **Capacity & orthogonality check:**
     - Compute standalone square-root impact capacity (`pm_harness.venue_physics.sqrt_impact_capacity`:
       marginal-Sharpe cliff at `1/9` break-even, peak dollar profit at `4/9`).
     - Verify per-book daily and trade correlation `<= 0.35` against each active incumbent separately
       (using development-safe summaries only).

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
   `PYTHONPATH=research/harness/src python3 -B -m pm_harness complete --trial-id <id> --verdict SURVIVED_DEV --lesson "<lesson>" --distill-priors`
   (`distill-lesson` alone does not close a reservation; zero exam/holdout content), and hand off to
   `.agents/skills/strategy-portfolio/SKILL.md`.

If no candidate clears Stage 1, leave no `REGISTRATION.sha256`, record all tested mechanisms, kill
diagnostics, exact `KILLED_*` / `NULL` / `FAILED` verdict, and the proposed design-slice lesson truthfully
in `RESULT.md` so the host coordinator closes the reservation in `ledger.py` with
`complete --trial-id <id> --verdict <verdict> --lesson "<lesson>" --distill-priors`, and clean all scratch
files.
