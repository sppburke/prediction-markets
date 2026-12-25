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
| **Existing Multi-Year Anchors** | `/mnt/data/market-data/local/{futures,fx,options,crypto,macro}` | 16-yr CME `ES/NQ/MNQ/MES`, 1s CME `GC/SI/6E/6J`, 15-yr Dukascopy FX/Gold/Oil ticks, 15-yr ThetaData/SPXW 0DTE options, Binance 1m spot/futures, official US macro calendar | London 10:30 Gold Fix (`KXGOLD15M` / Perps), FX fixings, Breeden-Litzenberger SPXW ladders, Kalshi Perpetuals CTA/Carry | Dev `<= 2025-12-31`; Exam `2026-01..07`; Holdout `>= 2026-08-01` |
| **`$0` Free Weather & Native Feeds (Next Build)** | AWS S3 (`noaa-nbm`, `noaa-hrrr`), ECMWF Open Data, IEM NWS CLI/1m ASOS, Kalshi/PM US/Crypto.com production WS | Real-time & historical station forecasts, 1m ASOS running max, native Day-0 L2 capture (`~3–5 GB/day`) | Track 1 Weather EMOS/ASOS calibration + rolling virgin forward holdout | Strictly causal timestamps |

## 3. Arbitrage Strategy Policy

| Arb Class | Start Window | Mechanism & Venues | Capacity | Mandatory Guardrail |
|---|---|---|---|---|
| **1. Intra-Venue Structural** | Month 1 (shadow) -> Month 2 (live `$3k`) | Same-venue Kalshi or PM US mutually exclusive baskets (`sum ask + fees < $1`), strike-ladder monotonicity, Combo-vs-Single Frechet bounds | `$5k–$50k` | Zero oracle-mismatch or transfer lag; priced on post-Dec-31 standard fees |
| **2. Passive-Taker Cross-Venue Basis** | Months 4–6 (`$15k–$100k`, Tier 1–2) | Quote `0c` maker on wider book (Kalshi or PM US); hedge fills immediately on tighter venue or Kalshi Perps (`0.12–0.28 bp`) and unwind early on spread compression | `$50k–$500k` (up to `$2M` w/ Combos) | Requires signed `Equivalence Certificate` (`pm_harness.venue_physics`) proving identical oracle, 1s boundary, tie/void/forfeit rules |
| **3. Derivatives & Institutional Basis** | Months 9–18 (`$100k–$10M+`, Tier 2–4) | Kalshi S&P/Nasdaq/BTC/Gold strike ladders vs SPXW/Deribit & Kalshi Perps; FOMC/CPI vs CME Fed Funds/SOFR; Combo RFQ vs constituent singles | `$1M–$10M` domestic; `$50M+` external | Delta-hedged linear leg; no expiry-minute ATM binary gamma chasing |
| **SKIP: Naive Taker-Taker Binary Arb** | Never (unless certified gap `> 4.5c`) | Crossing both asks across Kalshi + PM US | `~$0` | Post-Dec-31 combined taker fees (`3.49c` at 50c) + spreads make naive taker-taker negative EV |

## 4. AUM Ladder & Capital Allocation (`research/harness/configs/aum_tiers.json`)

| AUM Tier | Kalshi Events | Kalshi Perps | Polymarket US | Crypto.com US | External (CME/Cboe/FX) | Active Configs | Target `N_eff` | Max Recurring Data |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| **Tier 0 (`$3k -> $15k`)** | `33%` | `0%` | `33%` | `33%` | `0%` | `6` | `~2.3` | `$0/mo` |
| **Tier 1 (`$15k -> $100k`)** | `55%` | `0%` | `25%` | `20%` | `0%` | `18` | `~3.8` | `$19–$119/mo` |
| **Tier 2 (`$100k -> $1M`)** | `45%` | `15%` | `25%` | `15%` | `0%` | `60` | `~5.7` | `$188–$999/mo` |
| **Tier 3 (`$1M -> $10M`)** | `35%` | `35%` | `20%` | `10%` | `0%` | `300` | `~7.3` | `$2.2k–$5k/mo` |
| **Tier 4 (`$10M -> $50M`)** | `30%->12%` (`$6M` cap) | `35%->12%` (`$6M` cap) | `15%->4%` (`$2M` cap) | `10%->2%` (`$1M` cap) | `10%->70%` | `960` | `~8.4` | `$12.5k–$25k/mo` |
| **Tier 5 (`$100M -> $300M+`)** | `6%->2%` (`$6M` cap) | `6%->2%` (`$6M` cap) | `2%->0.67%` (`$2M` cap) | `1%->0.33%` (`$1M` cap) | `85%->95%` | `2,000–3,000+` | `~10–15+` | `$62.5k–$100k/mo` |

## 5. Phased Implementation Backlog (Next `feature-dev` -> `dev-cycle` Packages)

Every implementation package follows `.agents/skills/feature-dev/SKILL.md` -> `.agents/skills/plan-review/SKILL.md` -> `.agents/skills/dev-cycle/SKILL.md`, preserving `scripts/check_layer_boundaries.py`:

1. **Package 0 (THIS PR — Foundation):** Bespoke 9-skill agent catalog (`.agents/skills/`), fast hybrid
   Rust + DuckDB + Python research harness (`research/engine/`, `research/harness/`), 3-way split
   firewall, campaign research ledger + frontier brief generator, and this master plan.
2. **Package 1 (Days 0–7 — Permissions, Free Weather Archive & Day-0 Native Recorders):**
   - Confirm written production API/archival clarification for Polymarket US (Participant Agreement §19)
     and Crypto.com US FCM (Annex IX).
   - Repair stalled Tastytrade dxLink recorder (`/mnt/data/tastytrade-dxlink-historical/`).
   - Build `$0/mo` scoped production WS L2 + trade recorders (`~3–5 GB/day` into `/mnt/data/market-data/local/`):
     Kalshi (`KXBTC15M`, `KXETH15M`, `KXGOLD15M`, `KXSILVER15M`, 24+ `KXHIGH*` weather cities, Kalshi
     Perpetuals), Polymarket US (`l2` + `/v1/asset-prices/history`), Crypto.com Exchange US top spot pairs,
     plus free NOAA NBM/HRRR/GEFS + ECMWF + IEM NWS CLI/1m ASOS weather archive (`~3 MB/day`).
3. **Package 2 (Days 8–21 — Shared Multi-Venue Rust Platform Core & Venue Adapters):**
   - Extend `platform/risk-engine`, `platform/venue-core`, and `platform/kelly-sizer` with single
     serialized risk writer, internal target-position netting, exchange SMP configuration (`taker_at_cross`
     / FIX / `stp_id`), gross-win/loss ledger, and resetting Page-CUSUM shelving hooks.
   - Add pure Rust venue crates under `venues/` (separate folder per venue: Kalshi, Polymarket US,
     Crypto.com US; `source-*` never depends on `venue-*`), verified on Kalshi Demo for wire/auth ONLY
     and on recorded production L2 for fill/fee parity.
4. **Package 3 (Days 15–30 — Tier 0 Offline Research Packs & Native Shadow Engines):**
   - **Track 1 (`weather_emos`):** Station-calibrated EMOS + 1m ASOS intraday running-max nowcasting across
     24+ Kalshi daily-high cities (`6`-bracket coherent `0c` maker quoting).
   - **Track 2 (`crypto_15m_maker` & `metals_fix_15m`):** Exact 60s BRTI averaging variance model on
     `KXBTC15M`/`KXETH15M`/PM US 5m/15m + London 10:30 Gold Fix replay on `KXGOLD15M` real L2 asks,
     priced on post-Dec-31 standard fees with Week-1 markout ceilings (`100ms <= 0.25c`, `1s <= 0.35c`,
     `5s <= 0.45c`).
   - **Track 3 (`intra_venue_structural_arb`):** Mutually exclusive basket & strike-ladder monotonicity
     scanner on Kalshi and Polymarket US.
   - Graduate passing packs (after `EXAM_PASS` + independent zero-shared-code reproduction + single-use
     sealed holdout veto) into `strategies/` Rust shadow engines.
5. **Package 4 (Days 31–90 — Minimum-Size Live Pilots & Tier 1 Expansion):**
   - Only on explicit owner go-ahead after `>= 14–30` days clean native shadow parity: 1 venue & 1
     strategy at a time (`$1/event`, `$10` open cap, `$10` Week-1 loss cap, automated markout kills).
   - In parallel offline research: validate **Track 4 (`sports_sharp_pregame` S1)** on downloaded The Odds
     API + Kalshi/PM US L2, **Track 5 (`cross_venue_passive_basis`)** with signed Equivalence Certificates,
     and **FX 15m fixings / altcoin 15m lead-lag**.
6. **Package 5 (Months 7–12+ — Tier 2–5 Scaling):**
   - Activate Kalshi Perpetuals CTA/carry/fixing pods, multi-market logit-space 0c MM, Breeden-Litzenberger
     SPXW options ladders, Sports Combo copula pilots, VIP/0-bp fee-tier unlocks, institutional RFQ/DMM/ECP
     access, and external CME/Cboe/Prime FX expansion beyond `$15M` domestic capacity.
