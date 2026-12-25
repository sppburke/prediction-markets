# Hypothesis: `<pack_name>`

- **Mechanism family:** `<weather_emos | crypto_15m_maker | metals_fix_15m | intra_venue_structural_arb | sports_sharp_pregame | fx_fix_15m | cross_venue_passive_basis | semantic_proper_betting | kalshi_perps_cta_carry | options_implied_ladders>`
- **Venue & contract class:** `<kalshi_events | kalshi_perps | polymarket_us | crypto_com_us>`
- **Target AUM tier:** `<tier0 | tier1 | tier2>`
- **Stage-1 data scope:** `dev_train` ONLY (zero `private_exam` or `sealed_holdout` access)

## 1. Causal Economic / Physical Mechanism

Explain what causes the mispricing and **who takes the losing side** (e.g., uninformed retail flow,
uncalibrated point-forecast overreaction, benchmark averaging variance collapse, or structural basket
inconsistency).

## 2. Literature Mining (`~/git/academic-papers`)

Query run: `python3 -B research/harness/scripts/query_papers_ro.py research-brief --query "<query>"`

- Citation 1: `<Title>` (`<category>`, `<path>`, p.`<start>-<end>`) — key takeaway
- Citation 2: ...

## 3. Pre-Registered Parameter Grid (`<= 2` free parameters, `<= 6` arms)

| Arm | Parameters | Rationale |
|---|---|---|
| `arm_0` | `{...}` | Baseline |

## 4. Pre-Registered Falsifier (Kill Conditions — Written Before Scoring)

Kill immediately if ANY of the following holds on `dev_train`:
- Net post-fee EV <= 0 under post-Dec-31 standard venue fees or under `1.5x` spread/slippage stress;
- Net post-fee EV <= 0 after `+1` tick / `+500ms` latency delay;
- Maker adverse-selection markout breaches `100ms > 0.25c`, `1s > 0.35c`, or `5s > 0.45c`;
- Chronological split-half (`H1` or `H2`) net EV <= 0 or `+-15%` parameter neighbors fail stability;
- Causality suite fails future-truncation or future-perturbation probe;
- Per-book `max(|rho_daily|, |rho_trade|) > 0.35` against any active incumbent.
