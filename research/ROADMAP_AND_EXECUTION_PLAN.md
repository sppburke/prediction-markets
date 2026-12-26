# Master Multi-Venue Strategy & Engineering Execution Plan

Concrete engineering and research roadmap for transitioning this repository from retired offshore
Polymarket International copy-trading to a multi-venue, multi-strategy systematic trading platform across
**Kalshi (Events + Perpetuals)**, **Polymarket US (`QCX LLC`)**, and **Crypto.com US (`Exchange US` +
`FCM`)**, scaling from `$3,000` (`$1,000`/venue) to `$100M–$300M+` AUM.

> **Production boundary (`AGENTS.md`):** Offshore copy trading is switched off on purpose (`2026-12-24`).
> Nothing in this plan starts live trading or restarts stopped production services without the owner's
> explicit words.

## 1. Physical Laws Governing Strategy Selection & Scaling

1. **Velocity wins at `$3k–$100k`; leverage & depth win at `$100k–$300M+`.** Fast-turnover 15-minute and
   daily contracts compound far faster at small scale than locked multi-month binaries. Past `$1M–$10M`,
   binary contracts hit two hard physics ceilings: `0.50` terminal volatility (100x–500x worse liquidity
   ratio than linear futures) and 100% collateralization (`sum weights <= 1`). Scaling past `$10M–$15M`
   domestic saturation requires rotating `10% -> 95%` into leveraged linear venues (Kalshi Perpetuals,
   then external CME / Cboe / Prime FX).
2. **Square-root impact caps every single strategy.** Under `DeltaP = Y * sigma * sqrt(Q / V)`, marginal
   Sharpe halves at `1/9` of break-even size and total dollar profit peaks at `4/9`. Every strategy is
   capped at its impact cliff; wealth grows by adding orthogonal causal mechanisms.
3. **Orthogonality (`max(|rho_daily|, |rho_trade|) <= 0.35`) drives portfolio Sharpe.** Populating
   `2,000–3,000+` configurations across `10–40` distinct causal mechanisms yields `~10–15+` effective
   independent bets (`N_eff`), lifting Sharpe `2.5x–3.1x` and capacity `30x–50x`.

## 2. Historical & Live Data Substrate Matrix (`/mnt/data/market-data/local`)

| Dataset | Local Hub Path / Source | Granularity & Span | Primary Strategy Tracks Served | Firewall Split |
|---|---|---|---|---|
| **Kalshi Eye Full Book** | `/mnt/data/market-data/local/prediction-markets/kalshi-eye` | Full incremental `book_l2` (100+ priority series), `trades`, `bbo_1m`, `markets`, `settlements`, `cf_index`, `chainlink`, `spot`, `coinbase_*`, `kraken_*` (`2026-10-12..2026-12-24`) | Track 1 Weather EMOS, Track 2 `KXBTC15M`/`KXGOLD15M` maker, Track 3 Intra-Venue Arb, Track 4 Sharp-Book Sports, Tier 2 Options Ladders | Dev `<= 2026-11-30`; Exam `12-01..12-17`; Holdout `>= 12-18` |
| **PMData Polymarket US + Direct Chainlink** | `/mnt/data/market-data/local/prediction-markets/pmdata-polymarket-us` & `/mnt/data/market-data/local/crypto/pmdata-chainlink` | Polymarket US `l2` + `trades` (`2026-11-11..2026-12-24` clean window) + Direct Chainlink `streams`, `twap30s`, `twap60s` (`2026-06-07..2026-12-24`, 7 coins) | Track 2 PM US 5m/15m skilled maker, Track 3 Intra-Venue Arb, Track 4 Sharp-Book Sports, Track 5 Cross-Venue Passive Basis | Dev `<= 2026-11-30`; Exam `12-01..12-17`; Holdout `>= 12-18` |
| **TickFoundry Kalshi Starter** | `/mnt/data/market-data/local/prediction-markets/tickfoundry-kalshi` | Independent two-leg WS `kalshi_l1`, `kalshi_trades`, `kalshi_ticker` (`2026-12-18..2026-12-24`, 59 priority series, 946M rows) | Cross-vendor clock, trade & BBO parity verification against Kalshi Eye | Strictly `sealed_holdout` (`>= 2026-12-18`) |
| **The Odds API (5M credits)** | `/mnt/data/market-data/local/sports/the-odds-api` | 10-book synchronized odds (`pinnacle`, `betfair_ex_eu`, `circasports`, `lowvig`, `draftkings`, `fanduel`, `kalshi`, `polymarket_us`, `novig`, `prophetx`) — 5m/10m overlap + 1h/2h/4h multi-season (`2025-08..2026-12-25`) | Track 4 Pre-Game Sharp-Book Sports (`S1`), Track 5 Cross-Venue Sports Basis, Tier 2 Sports Combo Copulas | Dev `<= 2026-11-30`; Exam `12-01..12-17`; Holdout `>= 12-18` |
| **Existing Multi-Year Anchors** | `/mnt/data/market-data/local/{futures,fx,options,crypto}` | 16-yr CME `ES/NQ/MNQ/MES`, 1s CME `GC/SI/6E/6J`, 15-yr Dukascopy FX/Gold/Oil ticks, 15-yr ThetaData/SPXW 0DTE options, Binance 1m spot/futures | London 10:30 Gold / 12:00 Silver Fix (`KXGOLD15M` / `KXSILVER15M` / Perps), FX fixings, Breeden-Litzenberger SPXW ladders, Kalshi Perpetuals CTA/Carry | Dev `<= 2025-12-31`; Exam `2026-01..07`; Holdout `>= 2026-08-01` |
| **Macro Archives** | `/mnt/data/market-data/local/macro` | Official US macro calendars and releases | Macro event benchmarking | Dev `<= 2026-11-30`; Exam `12-01..12-17`; Holdout `>= 12-18` |
| **Implemented Free Weather Collectors** | `/mnt/data/market-data/local/weather` (`research/recorders/weather_archive.py`: NOAA NBM, IEM NWS CLI, historical IEM 1m ASOS, live NWS station observations) | Forecast percentiles (`TXNP1/2/5/7/9`), NWS CLI verification, historical 1m ASOS (no receipt timestamp — retrospective calibration unless availability is proven), live NWS observations (`recv_ns` post-fetch) | Track 1 Weather EMOS/nowcasting calibration (separate retrospective calibration from point-in-time causal replay; external HRRR/GEFS/ECMWF require separate acquisition) | Dev `<= 2026-11-30`; Exam `12-01..12-17`; Holdout `>= 12-18` |
| **Native Day-0 Live Recorders** | `/mnt/data/market-data/local/prediction-markets/native-live` (`kalshi_ws.py`, `cryptocom_spot_ws.py`, §19-gated `polymarket_us_ws.py`) | Production WebSocket L2/trade/ticker capture (`kalshi_ws.py` with optional weather discovery; `cryptocom_spot_ws.py` public spot; `polymarket_us_ws.py` disabled until written §19 approval) | Rolling virgin forward holdout & future shadow verification | Strictly `sealed_holdout` (`>= 2026-12-25`) |

## 3. Arbitrage Strategy Policy

| Arb Class | Target Tier | Mechanism & Venues | Modeled Capacity | Mandatory Guardrail |
|---|---|---|---|---|
| **1. Intra-Venue Structural** | Tier 0 (`$3k–$15k`) | Same-venue Kalshi or PM US mutually exclusive baskets (`sum ask + fees < $1`), strike-ladder monotonicity, Combo-vs-Single Frechet bounds | `$5k–$50k` | Zero oracle-mismatch or transfer lag; priced on post-Dec-31 standard fees at actual order sizes |
| **2. Passive-Taker Cross-Venue Basis** | Tier 1–2 (`$15k–$1M`) | Quote `0c` maker on wider book (Kalshi or PM US); hedge fills immediately on tighter venue or Kalshi Perps (implemented `venue_physics.py` taker schedules: `0.72 bp` `metals_indices`, `1.68 bp` `fx`) and unwind early on spread compression | `$50k–$500k` (up to `$2M` w/ Combos) | Requires signed `Equivalence Certificate` passing both structural schema validation (`pm_harness.venue_physics.validate_equivalence_certificate`) and independent lead verification of signatures, expiry, oracle, 1s boundary, and tie/void/forfeit rules |
| **3. Derivatives & Institutional Basis** | Tier 2–4 (`$100k–$100M`) | Kalshi S&P/Nasdaq/BTC/Gold strike ladders vs SPXW/Deribit & Kalshi Perps; FOMC/CPI vs CME Fed Funds/SOFR; Combo RFQ vs constituent singles | `$1M–$10M` domestic; `$50M+` external | Delta-hedged linear leg; no expiry-minute ATM binary gamma chasing |
| **SKIP: Naive Taker-Taker Binary Arb** | Never (unless certified gap clears exact fees + spreads) | Crossing both asks across Kalshi + PM US | `~$0` | Post-Dec-31 combined standard taker fees at `50c` via `venue_physics.py` are `3.75c` at 1 contract (`3.50c`/contract at 100 contracts) plus spreads, making naive taker-taker negative EV |

## 4. AUM Ladder & Capital Allocation (`research/harness/configs/aum_tiers.json`)

Configured target allocations and tier boundaries in `aum_tiers.json` (active tier: `tier0`; Tiers 0–3
configure `allocations_pct`, while Tiers 4–5 configure hard `domestic_caps_usd` totaling `$15M` — `$6M`
Kalshi Events, `$6M` Kalshi Perps, `$2M` PM US, `$1M` Crypto.com US — with all incremental NAV allocated
externally):

| AUM Tier (`aum_tiers.json`) | Kalshi Events | Kalshi Perps | Polymarket US | Crypto.com US | External (CME/Cboe/FX) | Configured Configs (`aum_tiers.json`) | Configured `N_eff` Target | Max Recurring Data |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Tier 0 (`$3k -> $15k`, ACTIVE)** | `33%` | `0%` | `33%` | `33%` | `0%` | `6` | `2.3` | `$0/mo` |
| **Tier 1 (`$15k -> $100k`)** | `55%` | `0%` | `25%` | `20%` | `0%` | `18` | `3.8` | `$119/mo` |
| **Tier 2 (`$100k -> $1M`)** | `45%` | `15%` | `25%` | `15%` | `0%` | `60` | `5.7` | `$999/mo` |
| **Tier 3 (`$1M -> $10M`)** | `35%` | `35%` | `20%` | `10%` | `0%` | `300` | `7.3` | `$5k/mo` |
| **Tier 4 (`$10M -> $100M`)** | `$6M` cap (`6%` at `$100M`) | `$6M` cap (`6%` at `$100M`) | `$2M` cap (`2%` at `$100M`) | `$1M` cap (`1%` at `$100M`) | Remainder above `$15M` (`85%` at `$100M`) | `960` | `8.4` | `$25k/mo` |
| **Tier 5 (`$100M -> $300M+`)** | `$6M` cap (`2%` at `$300M`) | `$6M` cap (`2%` at `$300M`) | `$2M` cap (`0.67%` at `$300M`) | `$1M` cap (`0.33%` at `$300M`) | Remainder above `$15M` (`95%` at `$300M`) | `2,500` (modeled `2,000–3,000+`) | `12.0` (modeled `10–15+`) | `$100k/mo` |

## 5. Current Repository Capability & Graduation Authorization Matrix

All future production builds are scoped in reviewed GitHub issues (`.agents/skills/feature-dev/SKILL.md` ->
`.agents/skills/plan-review/SKILL.md` -> `.agents/skills/dev-cycle/SKILL.md`) while preserving
`scripts/check_layer_boundaries.py`. Current repository state:

| Capability Area | Implemented in Repository Now | Graduation / Authorization Prerequisites Before Live Use |
|---|---|---|
| **Agent Skills & Governance** | 10 repository skills in `.agents/skills/` (`.claude/skills/` symlinks verified by `scripts/check_skill_parity.sh`) covering engineering, research, hub consumption, portfolio governance, and operations | Keep `.agents/skills/` and `AGENTS.md` aligned in the same PR as code changes |
| **Offline Research Harness & Replay** | `research/harness/` (3-way manifest & firewall checks, exact `Decimal` venue fees/payoffs, tamper-evident campaign ledger, Alpha Anatomy memory, `sandbox.sh`, read-only literature RAG) + standalone Rust `research/engine/` (`pm-replay` binary-book/fee helper) | Stage-1 packs follow `.agents/skills/strategy-research/SKILL.md`; lead exams, zero-shared-code reproduction, portfolio admission, and owner-authorized single-use holdout vetoes follow `.agents/skills/strategy-portfolio/SKILL.md` |
| **Day-0 Native & Weather Recorders** | `research/recorders/kalshi_ws.py` (with optional weather discovery), `cryptocom_spot_ws.py`, §19-gated `polymarket_us_ws.py`, `weather_archive.py` (NBM, IEM CLI, historical ASOS, live NWS), and `parquet_sink.py` | Written Polymarket US Participant Agreement §19 approval (`--confirm-s19-approved`) required before Polymarket US WebSocket archival; Crypto.com US FCM automation requires Annex IX confirmation; HRRR/GEFS/ECMWF and PM US history endpoints are not implemented in `research/recorders/` |
| **Production Rust Workspace (`Cargo.toml`)** | Shared `platform/` crates plus switched-off Polymarket International adapter (`venues/polymarket-intl/`) and copy-trade strategy (`strategies/copy-trade/`) | Domestic venue adapters under `venues/` (Kalshi, Polymarket US, Crypto.com US), single serialized multi-strategy risk/netting writer, exchange SMP, production `execution_physics.v1` exporter, and Page-CUSUM shelving integration are not yet implemented and must ship via `dev-cycle` before shadow/live trading |
| **Live Trading Activation** | `0` domestic strategies live; legacy offshore copy trading switched off (`AGENTS.md`) | Requires full `.agents/skills/strategy-portfolio/SKILL.md` graduation (including `>= 21` unseen exam days or owner-approved short-window design, independent reproduction, portfolio admission, owner-authorized holdout veto, `0`-diff Rust parity, `>= 14–30` days native shadow) AND explicit owner authorization per `AGENTS.md` ("Production") |
