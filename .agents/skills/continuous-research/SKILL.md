---
name: continuous-research
description: >-
  Use when scheduling, orchestrating, auditing, or refilling the continuous 10+1 (40/40/20 + Slot 11
  Execution Forensics) autonomous strategy research loop in prediction-markets across Kalshi,
  Polymarket US, and Crypto.com US under the active AUM-tier mission lock and host resource guardrails.
  Never pivots AUM tiers or starts live trading without explicit owner direction.
---

# Continuous 10+1 strategy research & forensics loop

Autonomous, continuously improving quantitative research operating system built natively on
`research/harness/` and `~/git/academic-papers`. Read `.agents/skills/research-harness/SKILL.md`,
`.agents/skills/strategy-research/SKILL.md` and `.agents/skills/strategy-portfolio/SKILL.md` before
launching rounds. `AGENTS.md` applies without restatement.

## 1. Active mission & AUM-tier lock

Do not drift into out-of-tier venues or strategies on your own. Active research tracks follow the locked
roadmap in `research/ROADMAP_AND_EXECUTION_PLAN.md` and `research/harness/configs/aum_tiers.json`:

| Active Tier | Status | Authorized Research Tracks | Data Substrates (Dev-Train Only) |
|---|---|---|---|
| **Tier 0–1 (ACTIVE NOW: `$3k → $100k`)** | **ACTIVE** | **Track 1:** Kalshi Weather EMOS + Intraday ASOS Nowcasting (`24+` cities, coherent 6-bracket 0¢ maker)<br>**Track 2:** `KXBTC15M` / `KXETH15M` / `KXGOLD15M` / altcoin 15m 60s BRTI averaging & London `10:30` gold fix skilled maker<br>**Track 3:** Intra-venue structural arb (Dutch-book baskets & strike-ladder monotonicity)<br>**Track 4:** Pre-game sharp-book sports singles (`S1` — Shin/Power-devigged Pinnacle/Circa/Betfair vs Kalshi & PM US at `6h`/`2h`/`30m`)<br>**Track 5 (shadow prep):** Passive-taker cross-venue basis arb (requires Equivalence Certificate) | Kalshi Eye (`2026-10-12..2026-11-30`), PMData Polymarket US (`2026-11-11..2026-11-30`) + Direct Chainlink (`2026-06-07..2026-11-30`), The Odds API (`<= 2026-11-30`), CME 1s (`<= 2025-12-31`), Dukascopy (`<= 2025-12-31`), NOAA NBM/HRRR/ECMWF/IEM |
| **Tier 2 (`$100k → $1M`)** | **STAGED (unlock after Tier 0–1 shadow passes)** | Kalshi Perpetuals (Gold/FX/Indices/Crypto trend/carry/fixings), Multi-Market Logit-Space 0¢ MM, Breeden-Litzenberger SPXW Options Ladders, Sports Combo Copula Pilots | Above + ThetaData/SPXW 0DTE + CME/Databento 16-yr futures |
| **Tier 3–5 (`$1M → $300M+`)** | **LOCKED (owner pivot)** | Kalshi Institutional RFQ Combos, Crypto.com US VIP 2 300-pair stat-arb, External CME/Cboe/Prime FX scaling | Unlocked only by explicit owner pivot |

## 2. The 10+1 slot architecture & concurrency-adaptive scaling

Preserve the `40 / 40 / 20 + Forensics` portfolio diversity split at EVERY worker count:

| Slot Group | Share | Mission Role |
|---|---:|---|
| **Deeper (Slots 1–4)** | **40%** | Structural improvements to leading active-track mechanisms (e.g., EMOS dispersion/running-max updating, BRTI micro-price + OFI skew, sharp-book devigging/line-movement timing) — never micro-grinding 1-parameter tweaks |
| **Adjacent (Slots 5–8)** | **40%** | Transfer proven mechanisms across neighboring horizons, cities, coins, sports or venues (e.g., `KXGOLD15M` → `KXSILVER15M` / `KXWTI15M` / `KXEURUSD15M`; `KXBTC15M` → `KXSOL15M` / `KXXRP15M` / Polymarket US 5m/15m) |
| **Different (Slots 9–10)** | **20%** | Genuinely orthogonal causal mechanisms from `~/git/academic-papers` targeting `max(|rho_daily|, |rho_trade|) <= 0.35` vs all incumbents (e.g., Proper Betting on non-sports calibration bias, Earnings Mentions, options-implied densities) |
| **Slot 11 (Execution Forensics)** | **Special** | Continuous latency, queue-position, fee-tier, settlement-clock, live-vs-backtest parity, and outcome-blind `execution_physics.v1` auditor. Never leaks live outcomes back into Slots 1–10 |

**Adapt worker depth to available compute capacity without weakening any gate:**
- **`1–3` concurrent workers (`Precision`):** Require fast deterministic dev-only scout pre-filtering before
  launching a full pack; cap each plan at `<= 6` high-conviction rules on the highest-EV uncrowded tracks.
- **`4–12` concurrent workers (`Balanced`):** Run interleaved `40/40/20` waves across Tracks 1–4 with
  automatic mechanism deduplication via `research/harness/src/pm_harness/ledger.py`.
- **`13+` concurrent workers (`Surge`):** Expand deduplicated pathway matrices across bounded worker pools
  while strictly serializing heavy `sweep` / `private_exam` jobs (`flock` single-slot admission).

## 3. Event-driven orchestration & host hygiene

1. **Individual task refill (never polling crons):** Launch each research pack as an isolated background
   worker with its own PID, log, exit file and scratch directory, and refill each slot individually upon
   completion notification rather than burning idle polling loops.
2. **Anatomy-first worker briefing, pre-code mechanism gate & deduplication:** Every worker launch brief
   must start with `research/memory/RESEARCH_PRIORS.md` (pinned `## How Our Live Alpha Works` at the top)
   and `PYTHONPATH=research/harness/src python3 -B -m pm_harness frontier --markdown` (which embeds that
   section BEFORE the frontier queue and closed dead-ends). Because `sandbox.sh --mode=agent --pack <pack>`
   grants write access ONLY to `research/packs/<pack>` and `/tmp`, keep shared-state writes on the **host
   coordinator**:
   - The worker drafts `research/packs/<pack>/HYPOTHESIS.md` and validates it inside the sandbox via
     `PYTHONPATH=research/harness/src python3 -B -m pm_harness check-mechanism research/packs/<pack>` (all 4
     Explain-the-Mechanism-First sections, `<= 2` free parameters, zero OOS/holdout leaks).
   - The **host coordinator** runs
     `PYTHONPATH=research/harness/src python3 -B -m pm_harness reserve --pack-dir research/packs/<pack> ...`
     BEFORE granting `strategy.py` sweeps so ungrounded ideas, duplicate mechanisms, and closed dead-ends
     fail at `$0` compute cost.
3. **Self-compounding design-slice memory & mandatory cleanup on exit:** After every completed round
   (survivor, kill or null), the **host coordinator** closes the reservation and distills newly verified
   `dev_train`-only lessons (never `private_exam` or `sealed_holdout` answers) back into
   `research/memory/RESEARCH_PRIORS.md` via
   `PYTHONPATH=research/harness/src python3 -B -m pm_harness complete --distill-priors ...` (or
   `distill-lesson`). Every worker cleans its temporary scratch directory via `trap` on exit, never leaves
   orphan processes, and respects `sandbox.sh` caps (`CPUQuota=400%`, `MemoryMax=8G`, `MemorySwapMax=0`,
   `/mnt/data >= 255 GiB` free, `MemAvailable >= 8 GiB`).
4. **Immediate lead handoff:** As soon as a Stage-1 pack writes a valid `REGISTRATION.sha256`, queue it
   immediately for lead-only `strategy-portfolio` private unseen exam and zero-shared-code P0 audit (never
   wait for an entire wave to finish before grading verified locks).

## 4. Stagnation circuit-breaker & live-to-research firewall

- **Stagnation circuit-breaker (`10–15` consecutive nulls):** If `10–15` consecutive completed runs in a
  track return `KEEP` / `REJECT` / `INSUFFICIENT_EVIDENCE`, pause incremental variants on that track and
  execute a mandatory first-principles failure-mode autopsy + fresh `~/git/academic-papers` literature
  mining pass (`query_papers_ro.py research-brief`) to pivot structurally (different pricing model,
  feature class, execution order type or contract horizon).
- **One-way outcome-blind firewall (zero tolerance):** Live fills, win/loss flags, PnL, equity curves,
  `private_exam` scores and `sealed_holdout` outcomes NEVER enter Stage-1 prompts, priorities or inputs.
  Only validated `execution_physics.v1` JSON (published strictly at multiples of `30` verified fills) may
  update research cost/latency/depth assumptions. Any firewall breach immediately invalidates the round
  (`HOLD` / development-only), patches isolation and restarts under a fresh pack ID.
- **No silent activation:** Passing offline research, private exam and holdout veto authorizes a Rust
  `dev-cycle` graduation PR; starting any live trading or real-money account always obeys `AGENTS.md`
  ("Production") and explicit owner authorization.
