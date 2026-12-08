# 19 — Winner-Follow Strategy

> See `_BASELINE.md` for the Rust-only implementation rule, toolchain pin, lints, and common acceptance gate.
> See `_GLOSSARY.md` for vocabulary (wallet/trader/leader/candidate), type aliases, latency budget, rate limits, and configuration defaults.

**This file is the canonical source of truth for Winner-Follow risk caps, Kelly fractions, eligibility thresholds, execution modes, and paper measurement.** Other files reference this file rather than restating these values.

## Objective

Make Winner-Follow the first deployable strategy. The system continuously identifies the fastest-compounding public traders, selects the subset whose future trades are likely to remain profitable after copy delay and costs, and mirrors qualifying entries using risk-capped fractional Kelly.

The goal is not to copy famous accounts. The goal is to maximize **follower bankroll log-growth per day** while minimizing ruin risk, overfitting, copy slippage, hidden liquidity risk, and false skill.

## Edge claim (must hold; otherwise the strategy is disabled)

```text
leader skill + public detectability + speed + liquidity + risk sizing
    > fees + slippage + adverse selection + decay
```

If walk-forward evidence cannot support that inequality at the configured Kelly fraction, the affected leader is demoted to paper or off (see "Demotion criteria" in `_GLOSSARY.md`).

## Venue support

### Polymarket — primary

Polymarket is the primary Winner-Follow venue because public data supports user-level reconstruction:

- leaderboard snapshots;
- user-filtered trades;
- current positions;
- closed positions;
- user activity;
- market/orderbook websocket state;
- transaction hashes for timing validation.

### Kalshi — conditional

Kalshi public trades are useful for market-flow analysis, but public trade events do not identify the trader. Kalshi Winner-Follow requires one of:

1. official public trader-level data sufficient for attribution;
2. a trader who explicitly consents and provides API/portfolio access;
3. a future endpoint that lawfully exposes public user-level trade history.

Until then, Kalshi copy-following is disabled by default; Kalshi remains a source/resolver and market-flow venue.

## System pipeline

> Winner-Follow follows public economic actors at the **wallet** level. The
> wallet→operator clustering layer (operator identity, funding graph, inherited
> priors, cluster coordination) was removed end-to-end in #326 — see
> `docs/28-OPERATOR-GRAPH-ARCHIVE.md` for the archived design and rationale. Copy
> decisions use per-wallet deterministic criteria, with [copy-scope gate F](#copy-scope-gates-service-side-issue-290)'s
> 15-minute-series scope (Polymarket's `polyv2` test series excluded, [#869](https://github.com/sppburke/prediction-markets/issues/869)) and gate E's group-level YES exception. First-entry history remains per wallet; the ranker scores only first entries in those 15-minute-series markets, at their taker rate ([#784](https://github.com/sppburke/prediction-markets/issues/784)), and its scope excludes the same test and unidentified series ([#871](https://github.com/sppburke/prediction-markets/issues/871), [`ranker_market_scope`](_GLOSSARY.md#ranker-market-scope)) and every event whose own slug fails the same rule ([#892](https://github.com/sppburke/prediction-markets/issues/892)).

```text
Discover candidates
  -> hydrate public profiles/trades/positions
  -> reconstruct trader ledgers
  -> label entries/adds/exits/flips
  -> settle historical outcomes
  -> simulate follower execution walk-forward
  -> rank by lower-confidence daily log growth
  -> watch top-`active_watchlist_size` leaders continuously
  -> classify new trade events
  -> estimate current copied-trade p
  -> fractional Kelly sizing
  -> risk gates
  -> idempotent OrderIntent
  -> execution and reconciliation
  -> live decay feedback
```

## Candidate discovery

### Bootstrap quality filters (also applied continuously in live stream)

The `pe-bootstrap` Dune query seeds the initial watchlist using four quality filters. These same
criteria **must be mirrored as continuous live eligibility gates** in
`strategy-winner-follow` so that wallets that degrade after bootstrap are demoted or excluded:

| Filter | Canonical default | Env override |
|---|---|---|
| Distinct resolved binary markets traded | `> bootstrap_dune_min_closed_markets` (15) | `PE_BOOTSTRAP_DUNE_MIN_MARKETS` |
| Win rate on those markets | `> bootstrap_dune_min_win_rate_pct` (95%) | `PE_BOOTSTRAP_DUNE_MIN_WIN_RATE_PCT` |
| At least one trade on a resolved market within recent window | within `bootstrap_dune_active_window_days` (30 days) | `PE_BOOTSTRAP_DUNE_ACTIVE_DAYS` |
| Average hours from first entry to market resolution | `< bootstrap_dune_max_avg_hours_to_resolution` (72 h) | `PE_BOOTSTRAP_DUNE_MAX_AVG_HOURS` |

Canonical default values are in `_GLOSSARY.md` "Bootstrap defaults" table. The live stream gate
uses the same thresholds computed over rolling windows; a wallet falling below any threshold
transitions to the incubator tier and stops receiving copy signals until it recovers.

Discovery cadences:

| Job | Interval |
|---|---|
| Active watchlist health | 5 minutes |
| Category leader refresh | 30 minutes |
| Full candidate refresh | 6 hours |
| Full rank rebuild + backtest report | 24 hours |

Candidate sources:

1. Polymarket overall leaderboard.
2. Polymarket category leaderboards: politics, sports, crypto, culture, mentions, weather, and any newly documented category.
3. Wallets that appear repeatedly in profitable short-duration markets.
4. Wallets whose trades lead favorable post-trade drift.
5. Wallets with strong realized performance in markets resolving within 1–7 days.
6. Incubator accounts with too little sample but unusually strong live drift.

## Ledger reconstruction

```rust
pub struct TraderLedger {
    pub wallet: WalletAddress,
    pub reconstruction_quality: ReconstructionQuality,
    pub closed_trades: Vec<ClosedTrade>,
    pub open_positions: Vec<OpenPosition>,
    pub audit_window_days: u32,
}
```

A ledger event is one of buy/open, add, trim, exit, flip, settlement, merge/split/redemption/accounting action, or unknown. `Unknown` events are never copied. `reconstruction_quality < 60` demotes the leader to research-only.

## Eligibility thresholds

| Metric | Active leader | Incubator |
|---|---:|---:|
| Audit window | 180 days | 90 days |
| Closed trades | ≥ 60 | ≥ 20 |
| Resolved markets | ≥ 30 | ≥ 10 |
| Closed trades in last 30 days | ≥ 12 | ≥ 5 |
| Median capital-weighted hold | ≤ 72 h | ≤ 96 h |
| p75 hold | ≤ 7 d | ≤ 10 d |
| Lower 5 % daily log-growth | > 0 (after costs) | not required |
| Max profit from one market | ≤ 20 % | ≤ 35 % |
| Max uncopiable profit | ≤ 35 % | ≤ 50 % |
| Max drawdown in follower sim | per bankroll tier | observation only |
| Min simulated follower turnover | ≥ 0.35 bankroll/day | not required |
| Watchlist size | Every survivor by default; optional rank-ordered `active_watchlist_size` cap ([contract](_GLOSSARY.md#active-watchlist-size)) | up to `incubator_watchlist_size` ([_GLOSSARY.md](_GLOSSARY.md)) |

The incubator list is for research and paper-copying; it cannot receive meaningful live capital until promoted.

## Ranking objective

Walk-forward lower-confidence daily compounding:

```text
leader_score = LCB_5pct(E[log(B_t / B_{t-1}) per day after costs])
             + recency_bonus
             + latency_survivability_bonus
             + capacity_bonus
             + exit_clarity_bonus
             - concentration_penalty
             - drawdown_penalty
             - reconstruction_penalty
             - drift_penalty
```

The bonus/penalty weights in `03-PHASE-MODEL-ENGINE.md` are illustrative starting values; final weights are tuned by walk-forward optimization and persisted with the model artifact.

Why log growth: it directly optimizes compounding and penalizes overbetting. A trader who doubles once and then sits illiquid may have high PnL but poor daily compounding for a follower.

**Scope.** The production ranker scores only first entries in gate F's 15-minute series, using the selected print's match-time taker rate ([scope](_GLOSSARY.md#ranker-market-scope), [fee schedule](_GLOSSARY.md#ranker-fee-rate); [#784](https://github.com/sppburke/prediction-markets/issues/784)). The service skips Polymarket's `polyv2` test series and series without a usable slug ([#869](https://github.com/sppburke/prediction-markets/issues/869)), and the ranker's scope excludes the same series ([#871](https://github.com/sppburke/prediction-markets/issues/871)) and, because Polymarket also lists test events inside production series, every event whose own slug fails that rule ([#892](https://github.com/sppburke/prediction-markets/issues/892); the service's matching check is a separate change). The ranked recurrences are a cycle setting (`PE_RANK_MARKET_RECURRENCES`; meaning and default under `bootstrap_market_recurrences` in [_GLOSSARY.md](_GLOSSARY.md)); widening it to `15m,5m` waits for gate F to copy the same markets.

The scheduled wrapper produces no prior-ranking snapshot or before/after comparison. Explicit
comparison flags remain available for unsealed or synthetic runs.

## Copy survivability

Edge decay measured at `latency-attribution-profiler` buckets:

| Delay bucket | Question |
|---|---|
| 250 ms | Could colocated/fast polling copy near leader price? |
| 1 s | Could a Rust service copy through normal API latency? |
| 3 s | Could AWS + public API copy? |
| 10 s | Does the signal persist for realistic production jitter? |
| 30 s | Is it still profitable for slower polling? |
| 120 s | Is the trade based on durable research rather than immediate repricing? |

A leader with high historical PnL but negative edge after 3–10 s is not a good copy target unless the infrastructure can reliably act faster (see production latency budget in `_GLOSSARY.md`).

## Signal classification

```rust
pub enum LeaderAction {
    Entry,
    Add,
    Trim,
    Exit,
    Flip,
    Unknown,
}

pub struct LeaderSignal {
    pub leader: TraderId,
    pub venue: VenueId,
    pub market_id: MarketId,
    pub outcome_id: OutcomeId,
    pub action: LeaderAction,
    pub leader_side: Side,
    pub leader_price: Price,
    pub leader_size: Quantity,
    pub observed_at: OffsetDateTime,
    pub received_at: OffsetDateTime,
    pub reconstruction_quality: ReconstructionQuality,
    pub source_trade_id: SourceTradeId,
    pub action_confidence_ppm: ProbabilityPpm,
}
```

Action eligibility:

| Action | Live copy? | Notes |
|---|---|---|
| `Entry` + `Buy` | yes | The only action/side admitted by the current production copy-scope gate |
| `Entry` + `Sell` | block | Always rejected as `GateReject::NotBuy`; production Winner-Follow never opens a short |
| `Add` | block | Classified for ledger/replay, but the current first-entry gate does not copy it |
| `Trim` | block | Classified for ledger/replay; the current strategy holds copied BUYs to resolution |
| `Exit` | block | Same as Trim |
| `Flip` | block | The current first-entry gate blocks it; any future copy profile must also require `flip_human_approved = true` |
| `Unknown` | block | Always |

The classifier and strategy types retain generic SELL/reduction shapes for replay and a future
inventory-backed exit profile. That lower-layer support does not make SELL reachable from the
current production orchestrator. In the financial era, the orchestrator-owned paper writer is the
sole serializer of `FinancialPrepared`/`FinancialFinal`: it synchronizes Prepared, applies the
authority result and local projection, and synchronizes Final; recovery redrives the oldest unmatched
Prepared through that same serialized writer before later financial work proceeds.

Idempotency key: `(leader, source_trade_id, market, outcome, side, observed_at_bucket)` where `observed_at_bucket = floor(observed_at_ms / 1_000)` (1-second buckets).

## Kelly sizing

For a binary contract priced at `c`, paying `1` if correct, with calibrated probability `p`:

```text
b       = (1 - c) / c
f_full  = (b * p - (1 - p)) / b = (p - c) / (1 - c)
f_live  = max(0, f_full) * kelly_fraction
stake   = bankroll * f_live
contracts = floor(stake / c)
```

`c` is the **net** price (after fees, expected slippage, adverse-selection buffer). Reject trades where `f_live > 0` only because `p` is stale or uncalibrated.

Kelly fractions:

| Mode | Kelly fraction |
|---|---:|
| Backtest sanity | 0.10 |
| Paper | 0.10 |
| Live-tiny | 0.25 |
| Promoted | 0.25 |
| Maximum (with `kelly_fraction_above_default_human_approved`) | 0.50 |

Above 0.50 requires a separate, signed config change.

`p` estimation: the backtest uses a Bayesian Beta(α, β) shrinkage prior on the leader's empirical win-rate with N_eff (effective sample size) scaling — see `_GLOSSARY.md` `kelly_p_prior_alpha_default` / `kelly_p_prior_beta_default` / `kelly_p_k_per_market_default`. `(α=0, β=0, k=0)` reproduces raw empirical rate; the default `(α=10, β=10, k=6)` shrinks small-sample extremes toward 0.5 and down-weights specialists with narrow market breadth. N_eff = min(total_trades, distinct_markets × k); scaled_wins = wins × N_eff / total; shrunk_p = (scaled_wins + α + extra) / (N_eff + α + β + 2·extra), where `extra` is the snapshot-aware additive prior (issue #129) — see `_GLOSSARY.md` `kelly_p_min_snapshots_default` / `kelly_p_extra_per_missing_snapshot_default`. Defaults `min=4, extra_per_missing=5`. As `extra` grows, the effective prior point migrates from `α/(α+β)` toward 0.5 (least-informative) — newly-entering leaders with thin visible history are shrunk harder than long-history leaders with the same observed win-rate.

`p` source (live system):

```text
p = calibrated_probability(
      leader,
      market_family,
      odds_bucket,
      action_type,
      side,
      current_copy_price,
      liquidity_bucket,
      copy_delay_bucket,
      recency_state,
      resolver_confidence
    )
```

## Venue-owned cap configuration

The strategy returns its configured fixed quantity or monetary allocation unchanged. It does not
apply a book, depth, or notional cap.

**Owner decision (#508, recorded): the reviewed production `service_config.per_trade_cap` row is
`unlimited`** after the #508 Phase-A cutover, and the **price-impact cap** (`price_impact_cap_bps`,
`_GLOSSARY.md`) is the production policy order-size limit, below the always-applying
available-bankroll affordability bound. `sizing_dollar_usd` stays the sizing input, not a cap.
The one-time #544 activation boot requires `unlimited`; after activation every valid row is a
legitimate operator input (see below), and whatever cap is applied is recorded in each live risk
snapshot so strict replay reuses the recorded value (#545).

The `PerTradeCap` enum (set in `WinnerFollowConfig.per_trade_cap`) resolves as follows:

| Variant | Resolved cap | Use |
|---|---|---|
| `ModeDefault` (default) | 25 bps LiveTiny / 100 bps Promoted | Boot/outage posture; backtest default; valid post-activation row |
| `Bps(n)` | `n` bps of bankroll | Research / tuning; valid post-activation row (`bps:1..=10000`) |
| `Unlimited` | 10 000 bps (full bankroll) | **Reviewed production value (#508, #544 activation)**; backtest Kelly-fraction study |

The service completes and validates the mandatory Supabase hot snapshot before any producer starts.
There is no configuration-outage producer posture: the one-time #544 activation boot requires the
reviewed `per_trade_cap=unlimited` together with the mandatory impact cap, or boot fails closed.
After activation an ordinary boot or hot poll accepts any valid `per_trade_cap` row
(`unlimited`, `mode_default`, or `bps:1..=10000`); the resolved cap is recorded in every live risk
snapshot and strict replay reuses that recorded value (#545), so a later edit never makes an
earlier admission unreplayable.

The venue planner alone evaluates the requested allocation against the current ask ladder, venue
minimum, and resolved monetary bounds. Historical paper, ordinary live and backtest return
`InsufficientDepth` when the complete request cannot fill inside its price bounds. Only
continuation-7 paper Dollar and CashFraction sizing use `BuySizing::DollarUpTo` to sign the principal that fits,
subject to the admission minimum. All policies return `CapExceeded` when signed principal plus
fee reserve exceeds a monetary bound. Contract mode either plans exactly the configured quantity
or declines; it never silently reduces an over-cap or under-depth request.

The risk engine retains `PerTradeSizeExceeded` as an independent proposal gate. The proposal supplied
to it is derived from the exact sized plan rather than from a preliminary strategy-side notional.

Backtest override: `PE_BACKTEST_PER_TRADE_CAP=unlimited` (or `bps:N` / `mode_default`). Canonical defaults: `per_trade_cap_default` and `per_trade_cap_unlimited_resolved_bps` in `_GLOSSARY.md`.

### Sizing modes (issue #161, #398 WS2)

`WinnerFollowConfig.sizing_mode` (a `SizingMode` enum; replaced `flat_usd_per_trade` in #398 WS2) selects how `evaluate()` performs steps 4–5:

```text
Kelly                  → fractional-Kelly (the full c/p/bankroll math)
Dollar { usd }         → principal = the conservative compact-fee budget principal
Contract { contracts } → minimum shares = exactly N
CashFraction { fraction } → causal-cash all-in budget, clipped at the era cash floor
```

All modes share one signed ask ladder and compact CLOB fee schedule. Its worst accepted tick is the
signed price; signed principal is exact collateral and minimum shares use tick scale plus two share
decimals. The fee is computed once for the final aggregate quantity at that price and truncated to
five decimals. Kelly first derives a candidate from the one-share all-in cost, recomputes the
aggregate all-in cost for that candidate, resizes once, and takes the smaller size. Dollar mode
derives conservative principal from its monetary budget; continuation-7 paper can reduce that
principal to available in-band capacity once. CashFraction derives its budget from causal cash
and the era start, then uses that partial policy in paper and the complete-request policy in live.
Historical paper, ordinary live and backtest retain
the complete-request Dollar policy; economic wire 2 does not select partial sizing. Contract passes
exactly its configured shares, and Kelly remains exact-or-decline. Every monetary cap bounds
principal plus the conservative fee reserve. Quantity below the admission minimum, unusable depth,
stale evidence, or an invalid all-in price is a typed rejection with no fixed-point loop.

**When to use `Dollar`/`Contract`:** when the Kelly `p` input is a per-leader constant with no per-trade information (e.g. a blended historical win rate). A constant `p` collapses Kelly to a pure function of price, which is noise with respect to per-trade edge; the fixed modes eliminate that noise and also eliminate bankroll compounding — position size does not grow with bankroll.

Default: `Kelly`; the service boot/seed default remains `Dollar` (canonical values in `_GLOSSARY.md`
`sizing_mode_default`). The existing Supabase `sizing_mode` key accepts `cash_fraction:<f>`; the
flat dollar/contract keys and account schema stay unchanged. The [cash-fraction contract](_GLOSSARY.md#cash-fraction-sizing)
defines the selected fraction, cash floor, rounding and causal balance. Paper and live record an
ordinary Dollar audit with the derived budget; qualification uses recorded `cash_before` and the
Start-bound era bankroll. At/below the floor or below the venue share minimum, no order is placed.
Other modes keep their sizing contracts. NULL account mode inherits the shared setting; an explicit
account mode overrides it.

## Anti-gaming flags

The operator-clustering anti-gaming flags (`BaitWalletSuspect`, `DilutionAttack`,
`LaunderedFunder`, `WashCluster`) were removed with the operator graph in #326 —
see `docs/28-OPERATOR-GRAPH-ARCHIVE.md`. No anti-gaming flag is computed in live
code. The surviving per-wallet concern, market narrowness, is enforced
structurally rather than as a flag: the eligibility table caps single-market
profit share ("Max profit from one market"), and the ranking objective subtracts
a `concentration_penalty`.

## Canonical risk caps (single source of truth)

All values in basis points (1 bp = 0.01 %). Comments show the percent equivalent.

```toml
# winner-follow.toml — canonical risk caps. Other docs reference this block.
#
# Enforcement status (#508 Phase A owner decision, recorded):
# - Per-trade bps caps: the reviewed production row is per_trade_cap = unlimited (required at the
#   one-time #544 activation boot; ModeDefault stays the boot/outage posture). Any valid row
#   (unlimited, mode_default, bps:1..=10000) is accepted after activation and the resolved cap
#   is recorded in every live risk snapshot for strict replay (#545). The price-impact cap is
#   the policy size limit — production default 100 bps of best ask (`price_impact_cap_bps`,
#   _GLOSSARY.md).
# - Concentration caps: UN-ENFORCED BY DECISION on the production copy path. The values below
#   remain canonical for backtest/tests, carried as `RiskSnapshot.concentration_caps =
#   Some(ConcentrationCaps::CANONICAL)`; production passes `None` (typed, not accidental).
# - Drawdown policy: every new paper/live decision records KillOnly; absolute loss alone
#   is armed from exact owner-local snapshots and durable evidence. Historical Stops snapshots
#   retain their recorded rules (_GLOSSARY.md drawdown_policy). Current copy-latency halt is retired.

[winner_follow.modes]
leader_follow                = "live_tiny"   # ordinary live mode; promoted remains deferred

[winner_follow.kelly]
fraction_backtest_sanity     = 0.10
fraction_paper               = 0.10
fraction_leader_live_tiny    = 0.25          # = 0.25x Kelly
fraction_leader_promoted     = 0.25          # raise to 0.50 only with kelly_fraction_above_default_human_approved
fraction_hard_max            = 0.50          # absolute ceiling without separate signed config change

[winner_follow.risk]
# Per-trade caps (ModeDefault resolution; the reviewed production row is `unlimited`, and any valid
# post-activation row is accepted and recorded for strict replay — see the header note)
max_trade_live_tiny_bps              = 25    # 0.25 % bankroll
max_trade_promoted_bps               = 100   # 1.00 %

# Concentration caps (backtest/tests; un-enforced by decision in production — header note)
max_leader_bps                       = 300   # 3.00 % per leader
max_market_bps                       = 200   # 2.00 % per market
max_family_bps                       = 800   # 8.00 % per MarketFamily
max_total_copy_bps                   = 2500  # 25.00 % total open copy exposure

# Drawdown (fixed owner-local baseline and denominator)
drawdown_policy                      = "kill_only" # recorded by every new paper/live decision
kill_only_drawdown_bps               = -3000 # -30.00 % bankroll absolute kill; manual release
# Historical `stops` snapshots keep their recorded rules
kill_switch_drawdown_bps             = -1000 # -10.00 % bankroll absolute kill
intraday_stop_bps                    = -200  # -2.00 % intraday
rolling_7d_stop_bps                  = -600  # -6.00 % over rolling 7d

[winner_follow.copy]
order_validity_seconds               = 30    # cancel if unfilled within window
prefer_market_order                  = false # only true when "very liquid" gate passes (see _GLOSSARY.md)
```

The TOML above is the only authoritative copy. README, `04-PHASE-TRADING-STRATEGY.md`, and `14-COMPLIANCE-AND-RISK.md` reference this block by file path.

## Copy-scope gates (service-side, issue #290)

These gates live in `crates/service` (the orchestrator copy path), fire **before** the strategy-level gates below: a copied trade must be a **per-wallet first BUY entry** under its frozen source authority, **in a market whose Gamma series recurs every 15 minutes and is not a Polymarket `polyv2` test series**, whose scheduled marker's next UTC midnight is **within `[min, max)` of now**, **held to resolution**, with usable current market and mandatory book evidence inside `[min_fill_price, max_fill_price)`. They are production-only (the orchestrator path is not exercised in backtest, which uses `simulation.rs`). The leader-price band of the original 72hr cohort was **removed in #339**; a **current fill-basis floor returned at the 2026-07-03 run28 cutover** (`min_fill_price`, #468 selection↔deployment parity — the run28 eval filtered forward copies to the band) alongside the pre-existing `max_fill_price` cap.

Gate order in `orchestrator.rs::handle_trade`, after dedup → watchlist → classify:

| # | Gate | Condition (copy iff …) | Source | Rationale |
|---|---|---|---|---|
| A | Hold-to-resolution | continuation 7 applies no same-market cross-leader paper hold, subject to gate E; continuations through 6 require `(market, outcome)` not already held | frozen continuation and coherent exact financial snapshot | Each wallet's first entry can copy into a held market on either outcome; same-outcome fills accumulate. Per-wallet history still prevents a second entry. Older paper decisions keep the outcome-keyed `paper_held` check. SELLs remain ignored and copied BUYs are held to resolution. |
| B | BUY-only first-ever entry | `signal.leader_side == Buy` **and** `signal.action == Entry` **and** `signal.market_id ∉ history[leader]` | authority-specific frame or wallet-second commit + durable `entry_gate_results` / `wallet_market_history_v2`; `CopyEntryGate` is the rebuilt projection | Frame authority takes the first qualifying admission-time Entry in receipt order; complete reads prove the first-ever BUY from history. Continuation-7 homogeneous same-second same-outcome BUY pieces admit only the minimum-source-ID representative; mixed outcomes remain ambiguous. Older continuations retain their ambiguity rule. SELL, `Add`/`Trim`/`Exit`/`Flip` and re-entry never copy; admission consumes history despite later rejection. See the [authority contract](_GLOSSARY.md#continuation-and-commitment-compatibility-588). |
| F | 15-minute series | before first staging, the market's Gamma `events[0].series[0].recurrence` is `15m` and its `slug` is a usable string that does not start with `polyv2` | admission's recorded raw Gamma reply, read best-effort: absent or malformed means no copy, never an admission or replay failure; a blank slug counts as absent | [#782](https://github.com/sppburke/prediction-markets/issues/782): the [#779](https://github.com/sppburke/prediction-markets/issues/779) execution study found 15-minute crypto copies kept +10.2% per copy at the calibrated copy price, against +3.3% for 5-minute crypto and +1.1% elsewhere; the owner chose 15-minute-only copying with unchanged size, and since [#784](https://github.com/sppburke/prediction-markets/issues/784) the ranker scores the same 15-minute markets. On 2026-10-15 exactly eight series did, the crypto up-or-down windows (`15-SOURCES.md`). [#869](https://github.com/sppburke/prediction-markets/issues/869): Polymarket's `polyv2` series ("PolyV2 Soak …", "PolyV2 … Canary") are venue test series, and the owner chose to copy none of them (2026-11-07); an unusable slug fails closed. The prefix is an inference from the series census in `15-SOURCES.md`, not a venue guarantee; the ranker's scope applies the same rule ([#871](https://github.com/sppburke/prediction-markets/issues/871), [`ranker_market_scope`](_GLOSSARY.md#ranker-market-scope)). It skips paper and live together; staged decisions retain admission. A refusal records `series_recurrence:<recurrence or none>`, or after a `15m` recurrence `series_slug:<slug or none>`, in the hashed terminal document; structural replay consumes the reason and qualification does not re-evaluate the gate. |
| C | Resolution horizon | `min_resolution_horizon_secs ≤ next_utc_midnight(scheduled_end_unix) − now < max_resolution_horizon_secs` | admission's recorded raw CLOB-long `scheduled_end_unix` | The marker names the scheduled end's UTC day; gate C uses the next midnight, with inclusive floor and exclusive ceiling ([defaults](_GLOSSARY.md#copy-entry-gate-first-ever-buy-entry-issues-290-339)). The same admission read supplies horizon/economics; dashboard market-end cache is not consulted. Each bound's `0` disables it. Missing or overflowing end evidence fails closed while either bound is enabled. Raw marker stays in replay evidence. |
| E | Neg-risk group YES hold | before first staging, a grouped neg-risk outcome-0 BUY has no outcome-0 `buy` fill on another market of that group without a `settled_markets` row | admission's recorded CLOB `neg_risk_market_id`; write-once `meta` mapping and paper fills/settlements | [#752](https://github.com/sppburke/prediction-markets/issues/752) E1–E2 estimated that sibling YES copies lost money; the owner chose this any-leader exception for every group, with unchanged ranker scoring. It skips paper and live together; staged decisions retain admission. Same-market YES and all NO legs are unaffected. The gate maps accepted markets before filling; the resolution poll maps unresolved holdings bought before deploy or restored by recovery. Until successfully mapped, a holding does not block siblings. Gate store errors stop intake; poll store errors fail that market's pass and retry next time. A refusal records a `group_yes_gate` clock and `group_yes_held:<group>:<lowest held sibling market>` in the hashed terminal document; structural replay consumes the reason and qualification does not re-evaluate the gate. |
| D | Signed-price band | current admission and book evidence are usable, and the signed ladder's worst accepted tick is `≥ min_fill_price` and `< max_fill_price` | shared venue ladder/economic-preparation owner | Continuation 7 checks accepted asks once: inclusive floor, exclusive ceiling and impact ceiling; no later VWAP band refusal or decision mid acquisition/refusal. Horizon, admission, book freshness and risk remain mandatory. Accounting retains VWAP; older paper checks and ordinary-live policy remain frozen. The upper boundary skips and the lower boundary fills. |

**Scoped exclusions (#823).** Immediately before staging, after admission supplies the market's
neg-risk membership, a paper decision whose source second is at or after its wallet's market or
event drop terminates `no_copy:scope_dropped_before_dispatch`, on either outcome. Staged decisions
repeat this check on resume. Imports serialize with paper dispatch through `FinancialPrepared`;
after Prepared, recovery completes the fill. Known dropped frames route `Ignored`; dispatch checks
unknown membership. The shared classifier, cumulative drops and evidence contract are canonical in
[_GLOSSARY.md](_GLOSSARY.md#history-format-3-and-classifier-6-739).

**Copy-latency budget (both provenances).** The owner permits copies through 120 s after
the leader trade while the ranker's Δ stays 2 s. REST poll and activity-websocket observations pass an
early freshness gate and the shared pre-dispatch gate. In websocket-primary mode, expiry at either
gate records a typed no-copy disposition and stages no copy. Continuation 5 freezes its freshness
policy at bucket commit and adds a final paper-only freshness decision at the Prepared boundary,
after awaited evidence and recovery work. Its precise `paper_prepared_staleness_gate` clock binds
that decision; expiry records `paper_stale_before_prepared`, consumes the entry, and releases
already-staged live targets with a no-fill paper outcome. The budget, frozen policy, source-time
rule, and version compatibility are canonical in the glossary's
[`copy_latency_budget_secs`](_GLOSSARY.md#polymarket-public-source-pollingconfig) and
[continuation contract](_GLOSSARY.md#continuation-and-commitment-compatibility-588).

Ordinary live checks the same frozen continuation policy and verified earliest source time at the
SDK's final send instant, after authenticated header creation. An expired copy records
`copy_expired_before_post` without an HTTP attempt. Missing continuation evidence keeps the target
pending and stops submission.

**Fail posture (gate B history unknown).** Missing or incomplete reconciled history fails closed: the wallet cannot be published into live membership, and any attempted entry receives the typed `wallet_history_incomplete` disposition. Version-two paper-state records are the authority. The captured legacy history file is a one-time migration input only: a valid import is a conservative seed and remains incomplete until a reconciled-history proof is durably recorded (#544).

“History complete” means complete over attributable rows: rows whose asset no configured metadata authority can verify are recorded `raw_only` and cannot contribute a market to first-entry history.

A rejected copy-scope gate logs the typed reason and commits a no-fill. Complete-read routing mirrors the leader ledger outside dropped scopes; a frame decision creates no leader effect, and its later authenticated REST counterpart applies once without another decision. SELL-only buckets do not consume history. Every effective BUY, including a non-entry or dropped-scope BUY, consumes history under classifier 6. Defaults for the remaining gate config keys (`min_resolution_horizon_secs`, `max_resolution_horizon_secs`, `min_fill_price`, `max_fill_price`) live in `_GLOSSARY.md` "Copy-entry gate".

**Current economic sizing (#545).** Production and replay consume the same `EconomicPrepared` value:
market/admission receipts, signed ladder, exact sizing, compact fee and reserve, risk decision,
balance proof, applied configuration hash, and source observation. The signal's leader execution is
frozen audit evidence and cannot substitute for current-book evidence. Paper semantics 2 and 3 walk the
current ask ladder up to the applied best-ask impact cap, inside `[min_fill_price, max_fill_price)`,
and sign the ladder's tick-aligned limit without a leader-price ceiling. Semantic 3 selects
continuation-7 paper partial Dollar sizing, including the derived CashFraction budget; intent
contracts equal the checked whole-contract conversion of signed shares. Its per-ask band check has no subsequent VWAP refusal or decision
mid gate. Semantic 2 retains its historical policy. Paper admission permits
positive or absent matching delay. Ordinary live uses the same current-book impact cap and neutral
chase ceiling, with a strict zero-delay check on a fresh target-specific admission read. The
isolated V2 canary has its own contract.

## Strategy-level trade gates

The strategy evaluator owns flip, mode, zero-allocation, and risk decisions. The venue planner owns
book, minimum, and cap decisions. A gate returning `Err(WinnerFollowError::*)` means the evaluator
does not emit an intent; a planner error produces no sized plan. Ordinary live fanout preserves
`InsufficientDepth` and `CapExceeded` as distinct terminal decline reasons.

| # | Gate | Condition | Source | `WinnerFollowError` | Rationale |
|---|---|---|---|---|---|
| 1 | Flip not approved | `signal.action == Flip && !config.flip_human_approved` | `evaluate.rs:62–64` | `FlipNotApproved` | Position flips (exit + re-enter opposite side) are high-risk and default-deny. The flag prevents automated flip copying until an operator approves it via the audit-logged Supabase admin panel (`service_config`, #398 Decision #2). |
| 2 | Shadow mode | `effective_mode == Shadow` | `evaluate.rs:70–72` | `ShadowMode` | Shadow is record-only; no order is emitted. Returned as `Err` (not a hard failure) so callers can distinguish "intentionally suppressed" from "legitimately blocked". |
| 3 | Zero strategy allocation | Dollar truncation or Kelly sizing returns zero | `evaluate.rs` | `NoEdge` | The evaluator emits no zero-sized intent. Contract passes its configured nonzero `N` unchanged. |
| 4 | Invalid aggregate all-in price | the venue sizing chain cannot construct `Price((principal + fee) / minimum_shares × (1 + slippage_rate))` | shared ladder/sizing owner | typed sizing decline | Exact aggregate fee and slippage leave no valid payoff geometry. |
| 5 | Budget, book, or venue minimum | principal plus reserve exceeds a monetary cap, depth is insufficient, or exact shares are below the market minimum | shared ladder/sizing owner | typed sizing decline | No whole-share fallback is permitted; Contract is declined rather than clamped. |

Gates 1–5 fire in order. Gate 6 onward is the risk-engine (`evaluate_risk`), which returns `RiskDecision::Blocked(reason)` → `Err(WinnerFollowError::Blocked(reason))`. See the risk-block taxonomy below for the ordinary risk-engine block reasons.
Every strategy refusal is stored as the isomorphic `WinnerFollowDeclineAudit`; display text is not
the replay contract. Risk refusal remains `RiskDecision::Blocked(reason)` converted to the typed
strategy decline.

**Relationship between layers:**

```
simulation.rs gates (backtest only, lines 457-518)
  → shared venue sizing/book gates
      → strategy flip/mode/allocation gate
          → risk-engine evaluate_risk() → 9 ordinary RiskBlock variants
```

## Risk-block taxonomy and halt scope

`risk-engine` returns one of these block reasons; halt scope is recorded inline:

| Block reason | Halt scope |
|---|---|
| `KillSwitchDrawdown` | strategy-wide new entries at the recorded policy's absolute threshold; new decisions use `KillOnly` ([policy](_GLOSSARY.md#drawdown-policy)). Absolute loss stays latched until its own audited append hash releases it. |
| `IntradayDrawdownStop` | historical `Stops` snapshots only; releases mechanically when the fixed-denominator intraday value clears its recorded threshold. No day gate for new `KillOnly` decisions, even with a recorded cause. |
| `Rolling7dDrawdownStop` | historical `Stops` snapshots only; releases mechanically as closes age out or the fixed-denominator value clears its recorded threshold. No week gate for new `KillOnly` decisions, even with a recorded cause. |
| `CopyLatencyKillSwitch` | historical semantic-1 replay only; retired for current paper and live decisions |
| `PerTradeSizeExceeded` | this trade |
| `LeaderConcentrationExceeded` | this trade |
| `MarketConcentrationExceeded` | this trade |
| `FamilyConcentrationExceeded` | this trade |
| `TotalCopyExposureExceeded` | this trade |

## Execution rules

1. Submit limit orders, not market orders, unless `prefer_market_order = true` AND the market passes the "very liquid" gate (`_GLOSSARY.md`).
2. Use the idempotency key above so duplicate signals cannot double-enter.
3. Cancel if the order is not filled within `order_validity_seconds`.
4. Recheck risk after partial fills.
5. Reconcile against venue state before the next order.
6. Current production Winner-Follow ignores all SELL/Trim/Exit signals and holds copied BUYs to resolution. Any future exit-following profile must require matching inventory and `action_confidence_ppm ≥ exit_high_confidence_threshold_ppm`.
7. Require current source-health/readiness and resolver-card tradability before risk evaluation;
   missing, stale, ambiguous, or deferred resolver evidence fails closed independently of the
   owner-local financial risk snapshot.

## Isolated Polymarket V2 canary

The canary is orthogonal to `ExecutionMode`, ordinary `live_tiny`, and promotion evidence. It
starts inactive, cannot be armed by Supabase/runtime configuration, and never advances the
promotion ladder. A separately reviewed campaign may consume at most three individually
authorized probes followed by five automatic ordinary Winner-Follow attempts over at most seven
days.

The campaign starts from exactly $200.000000 of freshly reconciled free pUSD cash, no positions or
orders, and one standard-V2-exchange allowance no greater than $8.000000. Each BUY-only,
fee-free, standard-exchange, binary Geopolitics attempt is a whole-share V2 limit FOK with exact
worst-case debit bounded by both $1.000000 and `floor_to_collateral_atomic(50 bps ×
canary_bankroll)`. The monotonic sum of reserved worst-case debits and the approved allowance are
each capped at $8.000000; rejection or a smaller realized debit restores neither a slot nor
commitment. The campaign accepts the entire $8.000000 commitment as loss exposure and has no
canary drawdown measure or drawdown stop; the dynamic per-order percentage cap and the remaining
free bankroll can still reduce executable aggregate debit below $8.000000.

`canary_bankroll` is freshly reconciled free deposit-wallet pUSD minus a pending reservation. No
conditional-token mark is included. Exposure basis points round positive values outward against
that denominator. Missing or stale resolver, account, geoblock, closed-only, watchlist/history,
position, fee/category/delay, or book evidence fails before reservation. Any post-reservation
reject, timeout, ambiguity, partial/live state, drift, external activity, expiry, or kill closes
admission.

For canary admission, geoblock means API order restriction, not frontend availability. The raw
same-egress response country must exactly match the authority-bound boot jurisdiction. IE, JP, MT,
and NL are treated as frontend-only close-only jurisdictions under the current official contract;
`blocked: true` for any other country remains API-blocked. Authenticated account `closed_only`
status is independent and always fails admission when true.

Organic attempts retain the ordinary eligible `LeaderSignal`, calibrated ranking `p`, canonical
idempotency key, BUY-entry/history/latency/resolution gates, and concentration checks. Their Kelly
cost is `leader_price × 1.0075`, quantized down to the venue tick, with proven zero fee, canonical
live Kelly fraction, and the caps above. Operator probes bypass leader/Kelly gates but bind one
campaign/ordinal, condition/outcome/token, an exact integer share quantity, absolute worst price/debit,
resolver hash, and canonical authority hash. Both origins converge on one immutable quote,
exact-risk, V2 preparation, synced reservation, and exactly-one-POST path.

See [`36-POLYMARKET-V2-CANARY-RUNBOOK.md`](36-POLYMARKET-V2-CANARY-RUNBOOK.md) for inactive
installation and later authority boundaries.

## Ordinary live execution (#508)

Ordinary `pe-service` has per-account modes `off | live_tiny`. `promoted` is deferred because it
has no distinct financial contract under the current cap policy (the reviewed production row is
`unlimited`; `ModeDefault` resolves 25 bps for LiveTiny and 100 bps for Promoted only when that row
is selected); a distinct promoted contract remains deferred. The account grammar,
dispatch retention, and redemption surfacing
threshold live only in `_GLOSSARY.md`.

The owner uses **Request mode** to set `requested_live_mode`. The service reconciles
`effective_live_mode` to that request through the locked `account_set_effective_mode` RPC.
An account is armed when both observed modes are `live_tiny`, regardless of historical `enabled`,
account count, qualification, review, credentials, or venue probes. A fresh `requested=off` control
snapshot stops new staging and first POSTs for work not yet submitted. Credentials, source, resolver,
venue, financial, risk, redemption, and idempotency checks remain separate order checks; a failed
order check does not demote the requested mode. A pending, ambiguous, or failed redemption closes
new-BUY admission for that account until custody reconciliation.

### Live settlement and custody

Venue settlement is payoff authority (Decision 11). Ordinary live admission composes an automated
`VenueSettlementRecord` from resolver evidence with fresh market evidence: condition, outcome, and
trading ID must agree. The compact CLOB response supplies the runtime fee schedule. See the
[admission tick rule](_GLOSSARY.md#market-admission-tick) and
[live BUY routes](_GLOSSARY.md#polymarket-live-buy-routes).

CLOB `/markets/{condition}` resolves the held condition once its orders clear, its ordered IDs
match, and `BinaryPayoutVector` accepts a winner or an even split. Credit floors per outcome.
Every resolved holding, including a losing position, remains a receivable until custody
reconciliation (Decision 12).

Verified prepared orders and finalized fills identify the held route and amounts. Deposit Wallet
custody submits through the Relayer. CTF holdings use the appropriate collateral adapter and its
existing retry policy. Protocol V2 holdings redeem through a Router batch, with a
`redeem(bytes31,uint256,uint256)` call in outcome order for every positive holding, including
losing shares. A journal reservation precedes the send. Confirmation requires the
Relayer-reported transaction's canonical finalized Polygon receipt, with a distinct Router event
matching the wallet, position ID, and amount for each call. A matching removed log invalidates
proof. The receipt block timestamp must fall within the reservation and signed deadline. Runtime and
strict replay require each Polygon observation to follow the confirming Relayer response and each
response to arrive before the signed deadline. The collector uses the remaining monotonic time
in the shared POST and polling budget.

After confirmation, the service reconciles inventory and pUSD before clearing the receivable and
reopening BUY admission. An unresolved Router attempt keeps BUY admission closed, including after
restart. The shared action machine keeps the family closed after an unidentified reservation,
failed attempt or ambiguous proof. The [glossary](_GLOSSARY.md#dispatch-custody-and-reconciliation) defines the retry and
evidence-stamp rules. [#808](https://github.com/sppburke/prediction-markets/issues/808) owns recovery
of unresolved Router attempts.

### Dispatch staging and recovery

The dispatch aggregate is durably staged at shared signal admission, before the paper outcome can
be durable, with frozen ordered account targets and credential bindings. The seed moves
`pending_paper -> ready` atomically with a typed paper outcome. That outcome records sequencing and
recovery state only: paper fills and paper-only skips never gate an otherwise admitted live target.

Fresh live dispatch and Approved recovery check the wallet's market/event drops inside the
transaction that records the target `submitted`. Missing target membership is first recorded from
its admission's CLOB receipt, or acquired through the shared CLOB read; without it submission waits.
A target at or after the drop's start terminalizes through journaled preparation failure as
`scope_dropped_before_post`, then projects that result. Submitted and ambiguous orders keep
reconciling. This check also covers targets staged before the upgrade and both outcomes.

## Paper qualification measurement

```
historical reconstruction
  -> walk-forward backtest passes (LCB_5pct > 0)
  -> the generation's first corrected financial era records exact paper decisions and economics
  -> the first eligible mark synchronizes QualificationSealed
  -> network-free exact replay emits Pass, Fail, or InsufficientEvidence
```

The exact quantitative gate is owned by `_GLOSSARY.md`. The observation begins at the first valid
post-Start mark. Underperformance or inactivity membership demotion moves the anchor to the next
valid mark; rank rotation and capacity change do not. Paper continues after the seal. While the
generation is unsealed, a changed financial semantic or canonical economic hash seals insufficient
before publication. An unrelated build with identical semantics does not reset the era.

Qualification measurement and structural membership are generation-scoped; money follows the latest
financial era, and the generation's seal names its first Start and closes measurement for every
successor. The #770 reset appends a Start with empty membership, re-pins no members and creates no
seal or report; later measurement requires a fresh generation, as defined in the
[glossary](_GLOSSARY.md#paper-qualification-measurement--quantified).

## Paper measurement criteria

See `_GLOSSARY.md` for the quantified paper measurement and
typed qualification-anchor semantics.

## Backtest acceptance

Backtest acceptance remains useful before paper observation, but it does not control live mode.
The paper verifier requires:

- exact equality with recorded classification, ladder, fee, risk, accounting, marks, membership,
  financial Finals, and the seal;
- the sealed observed-paper growth, drawdown, close, duration, and latency gate from `_GLOSSARY.md`;
- complete immutable decision evidence selected by `(source_trade_id, semantic_revision)`.

## Live monitoring

Typed maintenance changes can reset the paper measurement anchor for underperformance or
inactivity. They do not change the owner's requested live mode.

## Watchlist refresh

The followed-wallet set is refreshed from Supabase `latest_ranking`, filtered to the ranker's
`survives` verdict. Score-only refresh stays on its existing locked path and never changes structural
membership. Capacity changes retain their atomic contract. Full-rerank and knockout backfill publish
each newcomer after its own accepted bracket, anchor installation and history check. Each publication
uses its batch's selection restricted to structural members and ready wallets, with immutable proofs
for exactly that record's additions. The writer lock rechecks the structural set and proof digests
before synchronizing each `MembershipChanged` record and publishing its exact snapshot. Typed wallet
failures defer that wallet and replan from the same ranked bench. A later shared failure stops further
publication and keeps acknowledged records; knockout can still publish independently decided
evictions when no record has carried them. Each round offers newcomers and eligible non-failed
re-entries together through the existing wallet queue; failed re-entries wait behind additions in the
closing call. See [`_GLOSSARY.md`](./_GLOSSARY.md#live-wallet-source-supabase-ranking-handoff-issue-339)
for failure, deadline and qualification-anchor semantics.
Boot replays the initial membership and later structural records before producers, then applies the
separate wallet fences. Before using any ranking batch, it imports that batch's published drops and
group set; boot includes the first-Start batch and every batch applied by membership replay before
brackets or decision recovery. Runtime imports serialize with bucket commits and paper dispatch;
a failed import leaves prior applied state intact. A scope drop never removes a followed wallet.
Allowlisted legacy causal recovery commits the exact fence clearance with
first-entry history repair and its authoritative anchor, as defined in
[`_GLOSSARY.md`](./_GLOSSARY.md#copy-entry-gate-first-ever-buy-entry-issues-290-339).
Admission shares the maintenance launch deadline and completion-based transient cooldown; retained
structural members can remain absent from live eligibility until their proof passes.
`wallet_lifecycle_events` remains a best-effort projection, not an authority. No membership table or scheduler exists.
