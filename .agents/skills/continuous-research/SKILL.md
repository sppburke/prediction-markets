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

Do not drift into out-of-tier venues or strategies on your own. Active research tracks follow
`research/harness/configs/aum_tiers.json` (`active_tier` is currently `tier0`) and
`research/ROADMAP_AND_EXECUTION_PLAN.md`. Before dispatching or reserving any pack, the host coordinator
MUST intersect the proposed `family` with the active tier's `authorized_families` (enforced fail-closed by
`CampaignLedger.reserve()`):

| Tier (`aum_tiers.json`) | Status | Authorized Research Tracks | Data Substrates (Dev-Train Only) |
|---|---|---|---|
| **Tier 0 (ACTIVE NOW: `$3k → $15k`)** | **ACTIVE** | **Track 1 (`weather_emos`):** Kalshi Weather EMOS + intraday ASOS nowcasting (`24+` cities, coherent 6-bracket 0¢ maker)<br>**Track 2a (`crypto_15m_maker`):** `KXBTC15M` / `KXETH15M` / `KXSOL15M` / PM US 5m & 15m 60s BRTI averaging skilled maker<br>**Track 2b (`metals_fix_15m`):** `KXGOLD15M` / `KXSILVER15M` London local-time metals fix<br>**Track 3 (`intra_venue_structural_arb`):** Intra-venue structural arb (Dutch-book baskets & strike-ladder monotonicity) | Kalshi Eye (`2026-10-12..2026-11-30`), PMData Polymarket US (`2026-11-11..2026-11-30`) + Direct Chainlink (`2026-06-07..2026-11-30`), CME 1s (`<= 2025-12-31`), Dukascopy (`<= 2025-12-31`), implemented free weather archives (`<= 2026-11-30`: NOAA NBM, IEM NWS CLI, IEM 1m ASOS; external HRRR/GEFS/ECMWF only if independently acquired and staged) |
| **Tier 1 (`$15k → $100k`)** | **STAGED (owner pivot)** | Pre-game sharp-book sports singles (`sports_sharp_pregame`), passive-taker cross-venue basis arb (`cross_venue_passive_basis`, requires Equivalence Certificate), FX 15m fixings (`fx_fix_15m`), semantic/mentions (`semantic_proper_betting`) | Above + The Odds API (`<= 2026-11-30`) |
| **Tier 2 (`$100k → $1M`)** | **STAGED (owner pivot)** | Kalshi Perpetuals (Gold/FX/Indices/Crypto trend/carry/fixings), Multi-Market Logit-Space 0¢ MM, Breeden-Litzenberger SPXW Options Ladders, Sports Combo Copula Pilots | Above + ThetaData/SPXW 0DTE (`<= 2025-12-31`) |
| **Tier 3–5 (`$1M → $300M+`)** | **LOCKED (owner pivot)** | Kalshi Institutional RFQ Combos, Crypto.com US VIP 2 300-pair stat-arb, External CME/Cboe/Prime FX scaling | Unlocked only by explicit owner pivot |

## 2. Empirical-Bayes VOI 80/20 + Slot 11 Forensics allocation

Replace blind equal-share allocation with an **Empirical-Bayes Value-of-Information (`80/20`) + Execution
Forensics** allocator enforced by `research/harness/src/pm_harness/ledger.py`:

| Slot Group | Share | Mission Role |
|---|---:|---|
| **VOI-Ranked Yield & High-Signal Follow-Ups** | **80%** | Dynamically ranked by `ledger.py` VOI score (active AUM tier × data readiness × Empirical-Bayes posterior yield × expected capital velocity × orthogonality) — pursuing highest-EV untested paths and high-signal targeted fixes (e.g., fixing a verified calibration or margin defect) while immediately dropping dead tracks once falsified |
| **Protected Orthogonal Exploration** | **20%** | Explicitly reserved (`max(1, ceil(0.20 * worker_count))` slots, strictly inside active-tier `authorized_families`) for genuinely untested or least-tested causal mechanisms from `~/git/academic-papers` targeting `max(|rho_daily|, |rho_trade|) <= 0.35` vs all incumbents (prevents local-optima lock-in while capping blind churn) |
| **Slot 11 (Execution Forensics)** | **Special** | Runs in two physically separated contexts: (a) `dev_train` tape forensics for historical execution modeling, and (b) lead-only private operational forensics for drift/integrity monitoring. Stage-1 workers receive ONLY an immutable, independently verified `execution_physics.v1` snapshot eligible for their evaluation window |

**Adapt worker depth to available compute capacity without weakening any gate:**
- **`1–3` concurrent workers (`Precision`):** Require fast deterministic dev-only scout pre-filtering before
  launching a full pack; cap each plan at `<= 6` high-conviction rules on the highest-EV uncrowded tracks.
- **`4–12` concurrent workers (`Balanced`):** Run active-tier UCB1 `80/20` waves (`--workers <N>`)
  across active-tier authorized families with exact-cell deduplication
  `(mechanism_key, venue, asset_class, params)` via `research/harness/src/pm_harness/ledger.py` plus
  coordinator review to avoid near-duplicate parameter grinding (set `PM_RESEARCH_LEDGER` to a shared
  path when coordinating multiple worktrees).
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
     BEFORE granting `strategy.py` sweeps so ungrounded ideas, out-of-tier families, exact-cell duplicates,
     and closed dead-ends fail at `$0` compute cost, and manually checks for structurally equivalent
     parameter variants across worktrees (using a shared `PM_RESEARCH_LEDGER` if multiple worktrees run).
3. **Self-compounding design-slice memory & mandatory cleanup on exit:** After every completed round
   (survivor, kill or null), the **host coordinator** closes the reservation and distills newly verified
   `dev_train`-only lessons (never `private_exam` or `sealed_holdout` answers) back into
   `research/memory/RESEARCH_PRIORS.md` via:
   `PYTHONPATH=research/harness/src python3 -B -m pm_harness complete --trial-id <id> --verdict <verdict> --lesson "<lesson>" --distill-priors`
   supervising host process/cleanup trap responsible for removing temporary scratch directories and
   checking that no orphan processes remain. Run sandboxed workers with both `systemd-run --user` and
   `bwrap` installed so cgroup/wall-time caps apply (`CPUQuota=400%`, `MemoryMax=8G`, `MemorySwapMax=0`,
   disk floor `PM_HARNESS_MIN_DISK_GIB`, memory floor `PM_HARNESS_MIN_MEM_GIB` in
   `research/harness/scripts/sandbox.sh`).
4. **Immediate lead handoff:** As soon as a Stage-1 pack writes a valid `REGISTRATION.sha256`, the host
   coordinator reconciles the registered arms, frozen rules, Stage-1 evidence, trial records, and manifest
   digest (`verify-pack` checks file hashes, required headings, static `PARAM_GRID` when present, and
   known leak patterns, not full statistical completeness), then immediately queues valid candidates for
   lead-only `strategy-portfolio` private unseen exam and zero-shared-code audit (never wait for an entire
   wave to finish before grading verified locks).

## 4. Stagnation circuit-breaker & live-to-research firewall

- **Stagnation circuit-breaker (`stagnation_breaker_due`) & non-scientific block separation:** Scientific
  verdicts are `SURVIVED_DEV`, `NULL`, `FAILED`, and `KILLED_*` (`KILLED_FEES`, `KILLED_MARKOUT`,
  `KILLED_DELAY`, `KILLED_LEAKAGE`, `KILLED_CORRELATION`, `KILLED_CAPACITY`, `KILLED_OVERFIT`). Infrastructure
  or coverage blocks (`BLOCKED_DATA`, `BLOCKED_INFRA`, `BLOCKED_POWER` — caught before coding via
  `pm_harness preflight`) are recorded separately and **never** increment `consecutive_nulls` or poison
  stagnation autopsies. When `ledger.py` sets `stagnation_breaker_due: true` (after `10` consecutive
  scientific non-`SURVIVED_DEV` runs in a family), pause incremental variants on that family and execute a
  mandatory first-principles failure-mode autopsy plus a fresh `~/git/academic-papers` literature pass
  (`python3 -B research/harness/scripts/query_papers_ro.py research-brief --query "<topic>"`) to pivot
  structurally.
- **One-way outcome-blind firewall (zero tolerance):** Slot 11 operates in two physically separated
  contexts. Development forensics uses approved `dev_train` evidence only. Operational forensics remains
  lead-only and may inspect authorized private telemetry for execution integrity and drift monitoring.
  Stage-1 workers receive only an immutable, independently verified `execution_physics.v1` snapshot (strict
  7-key mechanical schema built by `pm_harness publish-telemetry` and verified by `pm_harness verify-telemetry`)
  eligible for their evaluation window, published on a pre-registered `30`-observation cadence with separate
  verified support per mode and metric. Live performance, anomaly timing, shelving, deployment changes, and
  private verdicts must never influence discovery priorities, prompts, shared memory, or worker allocation.
  Any firewall breach immediately invalidates the round (`HOLD` / development-only), patches isolation and
  restarts under a fresh pack ID.
- **No silent activation:** Passing offline research, private exam and holdout veto authorizes a Rust
  `dev-cycle` graduation PR; starting any live trading or real-money account always obeys `AGENTS.md`
  ("Production") and explicit owner authorization.
