# Alpha Anatomy Forensic Study (`dev_train` Design Slice Only)

- **Study type:** Design-only baseline & market-physics forensic anatomy (**zero strategy optimization, zero
  strategy registration**).
- **Strict data boundary:** Executed entirely inside `research/harness/scripts/sandbox.sh --mode=build --stage=dev_train`
  with every Parquet path validated through `pm_harness.firewall.validate_path_for_stage(..., "dev_train")`
  (`2026-10-12 .. 2026-11-30` Kalshi Eye, `2026-11-11 .. 2026-11-30` clean CF BRTI & Polymarket US,
  `<= 2026-11-30` NOAA NBM / NWS CLI / The Odds API). Zero access to unseen December exam or sealed holdout
  windows.
- **Active portfolio context:** Legacy offshore Polymarket International 15m copy-trading
  ([strategies/copy-trade/docs/strategy.md](../../strategies/copy-trade/docs/strategy.md)) is switched off by
  owner directive (`AGENTS.md`). `prediction-markets` starts Tier 0 (`$3,000` total; `$1,000`/venue across
  Kalshi Events, Polymarket US, Crypto.com US) with `0` live US sleeves graduated yet. This study establishes
  the empirical anatomy of both the retired legacy baseline and the Tier 0 US venue baselines before Stage-1
  packs launch.

---

## 1. Sub-Path, Direction, Clock-Window & Price-Bucket Decomposition

### 1A. Retired Legacy Baseline (Why It Cannot Port to US Venues)

The retired offshore baseline (`strategies/copy-trade/ranking/latency_shift_rerank.py`, `entry_gate.rs`,
`orchestrator.rs`, `strategy-winner-follow/src/config.rs`) copied first buys (regardless of maker/taker
status) of wallets surviving a 180-day `30d`-half-life latency-shifted (`+2s..+120s`, `+0.5c` slippage over
taker prints) rerank (`MIN_TRL=20`, `MIN_ACTIVE_DAYS=10`, `MAKER_SHARE_CAP < 50%`, `FLOOR_TSTAT >= 3`) on
`[0.15, 0.65)` 15m contracts, holding to settlement under a `30%` `KILL_ONLY_DRAWDOWN_BPS` halt
(`platform/risk-engine/src/lib.rs`). Copy trading is switched off per owner directive (`AGENTS.md`), and the
signal is structurally non-portable to US CFTC venues: (1) Kalshi and Polymarket US public tapes expose no
wallet identities, and (2) delayed taker execution pays full post-Dec-31 parabolic taker fees (`0.59c–1.28c`
realized avg; up to `1.75c` at `50c`) plus adverse selection, which is negative across every US 15m class.

### 1B. US Venue Core Trade Anatomy (`dev_train <= 2026-11-30`, Exact Post-Dec-31 Fee Physics)

| Series (`dev_train` span) | Trades | Contracts | Notional (USD) | Mean / Med Spread | Taker Gross (c) | Avg Taker Fee (c) | Taker Net (c) | Blind `0c` Maker (c) | Pos. Maker Days |
|---|---:|---:|---:|---:|---:|---:|---:|---:|---:|
| `KXBTC15M` (50d full) | 207,881,602 | 16,936,266,665 | $7,742,938,585 | 0.94c / 1.00c | -0.193c | 0.789c | -0.983c | +0.193c | — |
| `KXBTC15M` (20d clean) | 95,928,914 | 7,976,373,703 | $3,558,471,186 | 0.94c / 1.00c | -0.167c | 0.795c | -0.962c | +0.167c | 17 / 20 |
| `KXETH15M` (20d clean) | 10,524,483 | 509,869,024 | $235,704,049 | 1.40c / 1.00c | -0.065c | 0.807c | -0.872c | +0.065c | 10 / 20 |
| `KXSOL15M` (50d) | 15,752,371 | 527,452,447 | $236,440,789 | 1.57c / 1.00c | -0.190c | 0.777c | -0.967c | +0.190c | 38 / 50 |
| `KXGOLD15M` (50d) | 21,451,556 | 1,481,602,243 | $674,476,720 | 0.76c / 1.00c | -0.233c | 0.789c | -1.022c | +0.233c | 32 / 43 |
| `KXSILVER15M` (50d) | 5,786,451 | 225,355,244 | $104,127,413 | 0.96c / 1.00c | -0.124c | 0.816c | -0.940c | +0.124c | 27 / 43 |
| `KXHIGH*` (25 cities, 50d) | 3,190,712 | 57,416,395 | $20,065,365 | 2.34c / — | -0.070c | 0.590c | -0.660c | +0.070c | 33 / 50 |
| `KXNFLGAME` (50d) | 14,802,881 | 2,928,541,658 | $1,309,453,691 | — | +0.262c | 1.115c | -0.853c | **-0.262c** | — |
| `KXNBAGAME` (50d) | 15,174,707 | 2,333,308,453 | $1,057,016,900 | — | -0.105c | 1.095c | -1.200c | +0.105c | — |
| `KXNHLGAME` (50d) | 3,025,182 | 316,241,027 | $154,816,996 | — | +0.683c | 1.277c | -0.594c | **-0.683c** | — |
| `PM US BTC 5m/15m` (800-file sample, Nov 11–30) | 5,281,203 | 69,580,121 | — | 1.16c / 1.00c (`600+` L1) | — | 1.385c | — | `0c` maker fee | — |

### 1C. Time-to-Expiry (TTE) Decomposition — Blind `0c` Maker EV (cents/contract)

| TTE Window | `KXBTC15M` | `KXETH15M` | `KXSOL15M` | `KXGOLD15M` | `KXSILVER15M` | Weather TTE | `KXHIGH*` (25 cities) |
|---|---:|---:|---:|---:|---:|---|---:|
| `10m–15m` | **+0.192c** | **+0.440c** | **+0.369c** | **+0.566c** | **+0.398c** | `>24h` (day prior) | -0.295c |
| `5m–10m` | **+0.447c** | +0.125c | **+0.494c** | +0.211c | +0.288c | `16h–24h` (overnight) | +0.347c |
| `2m–5m` | +0.017c | **-0.186c** | +0.158c | +0.160c | +0.193c | `10h–16h` (morning) | **-0.463c** |
| `60s–2m` | **-0.028c** | +0.000c | +0.074c | +0.125c | **-0.040c** | `5h–10h` (afternoon) | **+0.574c** |
| `0s–60s` (FINAL) | +0.125c | +0.069c | **-0.149c** | +0.083c | **-0.181c** | `0h–5h` (post-peak) | **+1.030c** |

### 1D. Taker Price-Bucket Decomposition — Blind `0c` Maker EV (cents/contract)

| Taker Price Bucket | `KXBTC15M` | `KXETH15M` | `KXSOL15M` | `KXGOLD15M` | `KXSILVER15M` | `KXHIGH*` (25 cities) |
|---|---:|---:|---:|---:|---:|---:|
| `01–19c` (longshot) | +0.211c | **+0.401c** | +0.014c | **+0.609c** | **+0.797c** | +0.008c |
| `20–39c` | **-0.519c** | +0.052c | **-1.042c** | +0.327c | +0.637c | **+0.992c** |
| `40–59c` (ATM) | +0.174c | -0.098c | +0.125c | +0.498c | **-0.389c** | **-1.280c** |
| `60–79c` | **+1.325c** | -0.228c | **+1.364c** | -0.210c | **-0.917c** | **-3.033c** (taker **+1.566c**!) |
| `80–99c` (favorite) | +0.019c | -0.125c | +0.502c | -0.271c | -0.184c | **+1.599c** |

### 1E. UTC Session & LBMA Auction Natural Experiment

- **Crypto session split (`BTC` / `ETH` / `SOL` blind maker):** `11–14Z` LDN-NY pre-open is negative on ALL
  three coins (`-0.250c`, `-0.170c`, `-0.106c`), while `14–17Z` NY Open (`+0.317c`, `+0.234c`, `+0.510c`) and
  `17–21Z` US Afternoon (`+0.164c`, `+0.145c`, `+0.563c`) are strongly positive on all three.
- **LBMA Gold & Silver Fix Natural Experiment (`Oct 12–Nov 30` across Oct 25 UK BST -> GMT DST switch):**

| Series & Window | UK DST Regime | Markets | YES Wins | NO Win Rate | `T-10m` NO Bid / Ask | `0c` Maker NO EV | Taker Net NO EV |
|---|---|---:|---:|---:|---:|---:|---:|
| `KXGOLD15M` `09:30Z` (London `10:30` BST) | BST (`Oct 12–24`) | 10 | 2 | **80.0%** | — | — | — |
| `KXGOLD15M` `10:30Z` (1h after `09:30Z` BST fix) | BST (`Oct 12–24`) | 11 | 6 | 45.5% | — | — | — |
| `KXGOLD15M` `10:30Z` (London `10:30` GMT) | GMT (`Oct 25–Nov 30`) | 26 | 3 | **88.5%** | 58.2c / 59.1c | **+29.11c** | **+26.82c** |
| `KXGOLD15M` `10:45Z` / `11:00Z` (post-fix) | GMT (`Oct 25–Nov 30`) | 26 / 26 | 18 / 19 | 30.8% / 26.9% | — | — | — |
| `KXSILVER15M` `12:00Z` (fixed-UTC slice — NOT BST-aligned) | Mixed (`Oct 12–24` BST = `11:00Z` fix; `Oct 25–Nov 30` GMT = `12:00Z` fix) | 36 | 7 | 80.6% (unaligned) | 52.8c / 53.8c | +21.21c | +18.93c |

Across all 36 `dev_train` trading days, `KXGOLD15M` at `Europe/London 10:30` settled NO `31/36` (`86.1%`,
binomial `p = 1.3e-5`), bleeding passive makers `-2.813c`/contract on `$5.09M` of `10:30Z` flow.
*(Methodological caveat: LBMA Silver Price is set at `12:00 Europe/London` — `11:00Z` during BST and
`12:00Z` during GMT. The fixed-`12:00Z` row above mixes 10 post-fix BST sessions with 26 GMT fix sessions;
Stage-1 packs must anchor silver strictly to `Europe/London 12:00`.)*

---

## 2. Why Skilled Rules Beat Naive Alternatives

1. **Parabolic fee asymmetry (`0c` maker vs `0.590c–1.277c` realized avg taker fee):** Crossing the book
   blindly loses `-0.594c` to `-1.200c` across every series (`KXBTC15M` `-0.983c`, `KXGOLD15M` `-1.022c`,
   `KXHIGH*` `-0.660c`, `KXNHLGAME` `-0.594c`, `KXNBAGAME` `-1.200c`). On `KXHIGH*`, even an uncalibrated
   `>= 5c`-edge signal loses `-2.29c` to `-3.86c` as a taker while earning `+0.52c` (15Z) to `+4.21c` (23Z)
   at `0c` maker.
2. **Weather forecast alignment & live nowcasting (`-12h` NBM trap):** NOAA NBM `is_high=true` `valid_utc`
   is stamped `00:00Z` of the NEXT UTC day. Naive date joins (`+0h`) suffer `4.34F` MAE (`5.73F` RMSE);
   shifting `-12h` restores `1.74F` MAE (`2.34F` RMSE, `80.6%` `p10–p90` coverage). Yet even `-12h`-aligned
   static NBM Gaussian loses Brier to live Kalshi weather (`0.1812` vs `0.1217` at `15Z`; `0.2532` vs `0.0890`
   at `21Z`) because live participants condition on intraday ASOS/HRRR — proving why naive day-before
   forecast bots decay and why causal ASOS running-max updating + passive quoting is mandatory.
3. **Selective filtering beats blind market making:** Blind makers bleed heavily on `KXNFLGAME` (`-0.262c`),
   `KXNHLGAME` (`-0.683c`), `KXHIGH*` `60–79c` (`-3.033c`), `KXBTC15M`/`KXSOL15M` `20–39c` (`-0.519c` /
   `-1.042c`), `11–14Z` crypto (`-0.11c` to `-0.25c`), and `KXGOLD15M` `10:30` fix (`-2.813c`). Filtering out
   known toxic states and anchoring to causal fair value (CF BRTI 60s averaging: `|spot - avg_60s| = 3.11 bps`
   mean / `9.39 bps` p95 across `10.03M` BTC rows, `143.5ms` mean recv lag) captures `+0.45c` to `+1.60c`
   maker pockets without absorbing directional snipes.
4. **Maker-first structural baskets beat pure taker Dutch-book:** Across `278,388` `KXHIGH*` 6-bracket
   event-minutes (`mean sum_ask = 1.0835`, `mean sum_bid = 0.9434`), large-clip (`C >= 100`) continuous-fee
   taker Dutch-books (`sum_ask < 0.94`) appeared just `8` times (`0.003%`), while at `C=1` Tier-0 size
   (`ceil` whole-cent fee rounding imposes at least `1c` per leg = `6c–12c` across 6 brackets), `94c–99c`
   baskets earn `<= 0c` net and even a `93c` basket yields at most `+1c` (vs `+5.4c` at `C >= 100`). By
   contrast, passive quote-sum disequilibria (`sum_ask < 0.99`: `5,329`; `sum_bid > 1.01`: `18,244`)
   appeared `23,573` times (`8.5%`) — candidate passive-quoting states (fills must still be verified via L2
   replay).

---

## 3. Excursion, Markout & Trade-Resolution Physics

| Series | Winner MFE (from `T-12m`) | Winner MAE (from `T-12m`) | Touch `>=80c` / `<=20c` Giveback Rate | Final-60s `>=70c` Reversal Rate | `5m–15m` 1s / 5s / 30s Adv. Markout | `0s–60s` 1s / 5s / 30s Adv. Markout |
|---|---:|---:|---:|---:|---:|---:|
| `KXBTC15M` | 41.0c | 19.5c | 22.05% | 4.62% | -0.000c / +0.010c / +0.038c | -0.001c / +0.004c / -0.002c |
| `KXETH15M` | 40.7c | 20.3c | 22.86% | 4.88% | -0.118c / -0.122c / -0.143c | -0.016c / -0.039c / **+0.390c** |
| `KXSOL15M` | 40.4c | 20.7c | 23.23% | 5.25% | — | — |
| `KXGOLD15M` | 37.3c | 18.5c | 19.62% | 4.82% | -0.074c / -0.079c / -0.049c | +0.029c / +0.006c / -0.151c |
| `KXSILVER15M` | 37.7c | 18.7c | 19.69% | 3.45% | — | — |

- **Binary excursion physics:** Even winning 15m positions endure `~19c–21c` average adverse excursion before
  settling at `$1`, and `~20%–23%` of contracts touching `80c` reverse to `$0`. Tight mid-price stop-losses
  get whipsawed out of winners; risk control must happen via **pre-trade sizing, cancel-on-move before fills,
  and exiting passive quotes before `T-60s`** (where `KXETH15M` 30s adverse markout jumps `+0.533c` from
  `-0.143c` to `+0.390c`).

---

## 4. Contract, Portfolio, Collateral-Simplex & Ruin Anatomy

1. **Collateral-hour velocity & displacement (`$1,000`/venue Tier 0 cap):** Binary contracts require `100%`
   upfront collateral (`sum w_i <= 1`). Under continuous utilization, a 15m sleeve (`0.25h` avg hold) turns
   over `48x–72x` faster than a `12–18h` morning weather lockup (`12x–32x` faster than a `3–8h` afternoon
   hold). A slow sleeve therefore cannot win dollar-for-dollar competition against active 15m slots unless
   its edge per locked dollar exceeds `48x–72x` (`12x–32x` afternoon); as an **untested allocation
   hypothesis** (not an `aum_tiers.json` configured cap), placing slow sleeves in a capped non-competing
   collateral slice (e.g., `<= 35%` Kalshi NAV) preserves turnover while capturing uncorrelated Sharpe.
2. **Correlated ruin clusters observed on `dev_train`:**
   - **Metals Sunday futures reopen:** The 3 worst blind-maker days for BOTH `KXGOLD15M` (`-1.74c`, `-1.39c`,
     `-1.19c`) and `KXSILVER15M` (`-3.39c`, `-2.25c`, `-2.15c`) were the exact same 3 Sundays (`2026-11-01`,
     `2026-11-22`, `2026-11-29`). Passive metals quoting MUST pause across Sunday weekly opens.
   - **Weather synoptic fronts:** On `2026-11-26`, `8/25` US cities busted NBM `12–36h` forecasts by `>= 4F`
     simultaneously (`7` cold `<= -3F`, mean `-1.16F`); `2026-11-19` drove a `-6.44c` weather maker drawdown.
     Never treat 25 US cities as 25 independent Kelly bets; enforce regional/synoptic exposure caps.
   - **Self-Trade Prevention (SMP) & netting:** Multiple strategies targeting shared `KXBTC15M` or `KXHIGH*`
     tickers must route through a single serialized risk/netting writer with venue SMP (`taker_at_cross` /
     `stp_id`) before Strategy #2 goes live.

---

## 5. Unharvested Edge Map (States Where Baselines Are Flat or Weak)

- **LBMA Gold (`10:30 Europe/London`) & Silver (`12:00 Europe/London`) Fix + Post-Fix Rebound:**
  Structurally unharvested by passive makers (`-2.81c` gold maker bleed); zero overlap with crypto or
  weather. Anchor both metals to `Europe/London` local time across UK BST/GMT transitions.
- **Afternoon/Post-Peak Weather (`0h–10h` TTE, `20–39c` & `80–99c`):** Wide `2.34c` spreads, high `0c` maker
  EV (`+0.57c` to `+1.60c`), and `3x` faster capital turnover than overnight quotes — while staying strictly
  flat during toxic `10h–16h` morning `60–79c` sharp-bot sniping (`-3.03c`). *(Note: separate retrospective
  calibration from point-in-time causal replay because historical IEM 1m ASOS carries no receipt timestamp;
  use host-generated daily `obs_utc` partitions preserving immutable raw archives and verify station/date
  coverage before screening weather packs.)*
- **NBA Sharp-Book Pre-Game Singles (`Tier 1`):** `KXNBAGAME` (`$1.06B` `dev_train` notional) diverges
  `>= 3c` from Pinnacle on `5.4%` of 5m snapshots (`5.6%` on Polymarket US) — `4.5x` NFL's `1.2%` — with
  lower headline vig (`4.06%` Kalshi / `3.93%` PM US) than Pinnacle (`6.33%`).
- **Polymarket US 5m/15m Crypto `0c` Straight Maker:** Tight `1.00c` median spread, `600+` L1 depth, `0c`
  maker fee (pending written §19 production API confirmation; strictly priced on half-open `[T-60, T-1]` BRTI
  averaging and post-Dec-31 zero-promo taker fees).

---

## 6. Actionable Synthesis & Living Portfolio Refresh Protocol

- The `< 80`-line **"How Our Live Alpha Works"** synthesis is pinned at the top of
  [research/memory/RESEARCH_PRIORS.md](RESEARCH_PRIORS.md) and embedded automatically by
  `PYTHONPATH=research/harness/src python3 -B -m pm_harness frontier --markdown`; the **Top 3 Untested
  `<= 2`-Parameter Hypotheses** live directly below it in `RESEARCH_PRIORS.md` (backed by literature from
  `~/git/academic-papers`: *The Microstructure of Wealth Transfer in Prediction Markets* `c9175e` p.3–4,
  *Adverse Selection in Prediction Markets: Evidence from Kalshi* `d37364` p.6–9, *Agreeing to Disagree*
  `060810` p.41, and *Multivariate Post-Processing EMOS-ECC* `dcfddb` p.3).
- **Living Refresh Protocol (Frozen Development Reference vs. Operational Roster):** Maintain two
  separate portfolios to prevent operational outcome leakage into Stage-1 discovery: (1) a **Frozen
  Development Reference Portfolio** refreshed ONLY on a pre-registered `dev_train`-only schedule, and
  (2) an **Operational Active Portfolio** (graduations, shadow/live risk, Page-CUSUM shelving) owned
  strictly by the lead under `.agents/skills/strategy-portfolio/SKILL.md`. Operational shelving or
  live performance NEVER triggers a Stage-1 discovery-memory refresh or alters worker frontier priority.
