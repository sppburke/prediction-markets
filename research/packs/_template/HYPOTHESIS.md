# Hypothesis: `<pack_name>`

- **Mechanism family:** `<weather_emos | crypto_15m_maker | metals_fix_15m | intra_venue_structural_arb | sports_sharp_pregame | fx_fix_15m | cross_venue_passive_basis | semantic_proper_betting | kalshi_perps_cta_carry | options_implied_ladders>`
- **Venue & contract class:** `<kalshi_events | kalshi_perps | polymarket_us | crypto_com_us>`
- **Target AUM tier:** `<tier0 | tier1 | tier2>`
- **Stage-1 data scope:** `dev_train` ONLY (strictly `<= 2026-11-30`; zero `private_exam` or `sealed_holdout` access)
- **Priors & anatomy checked:** `research/memory/RESEARCH_PRIORS.md` and `research/memory/ALPHA_ANATOMY.md`

## Explain the Mechanism First

Complete all four sections BEFORE writing `strategy.py` or running any `dev_train` sweep. Validate with
`PYTHONPATH=research/harness/src python3 -B -m pm_harness check-mechanism research/packs/<pack>`.

### 1. Interaction with Live Alpha

<fill in: how active live/baseline sleeves behave in this market, session, and clock window; how this avoids displacing higher-earning baseline legs or beats their return per collateral-hour budget under the tier simplex cap; and how it avoids SMP collisions on shared tickers>

### 2. Economic Mechanism and Counterparty

<fill in: who takes the losing side of this trade and why that flow produces persistent net edge after realistic execution delay (+1 tick / +500ms) and post-Dec-31 standard venue fees>

### 3. Regime-Shift Survival

<fill in: exact free parameters (<= 2 monotonic parameters, <= 6 arms) and why this edge holds across changing volatility, spread, and synoptic/session regimes without clock-phase fragility or stacked thresholds>

### 4. Non-Overlap with Closed Dead Ends

<fill in: why already-falsified ideas in research/harness/configs/aum_tiers.json and research/memory/RESEARCH_PRIORS.md do not already rule this mechanism out>

## Literature Mining (`~/git/academic-papers`)

Query run: `python3 -B research/harness/scripts/query_papers_ro.py research-brief --query "<query>"`

- Citation 1: `<Title>` (`<category>`, `<path>`, p.`<start>-<end>`) — key takeaway
- Citation 2: `<Title>` (`<category>`, `<path>`, p.`<start>-<end>`) — key takeaway

## Pre-Registered Parameter Grid (`<= 2` free parameters, `<= 6` arms)

| Arm | Parameters | Rationale |
|---|---|---|
| `arm_0` | `{...}` | Baseline |

## Pre-Registered Falsifier (Kill Conditions — Written Before Scoring)

Kill immediately if ANY of the following holds on `dev_train`:
- Net post-fee EV <= 0 under post-Dec-31 standard venue fees or under `1.5x` spread/slippage stress;
- Net post-fee EV <= 0 after `+1` tick / `+500ms` latency delay;
- Maker adverse-selection markout breaches `100ms > 0.25c`, `1s > 0.35c`, or `5s > 0.45c`;
- Chronological split-half (`H1` or `H2`) net EV <= 0 or `+-15%` parameter neighbors fail stability;
- Causality suite fails future-truncation or future-perturbation probe;
- Per-book `max(|rho_daily|, |rho_trade|) > 0.35` against any active incumbent.
