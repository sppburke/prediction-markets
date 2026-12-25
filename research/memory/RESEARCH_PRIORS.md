# Shared Research Priors & Live Alpha Memory (`dev_train` Only)

Every Stage-1 research worker reads this file BEFORE consulting closed dead-ends, querying
`~/git/academic-papers`, or writing `strategy.py`. Contains **strictly `dev_train` (`<= 2026-11-30`)
facts** and zero unseen exam, sealed holdout, or live-PnL outcomes. Full forensic tables live in
[research/memory/ALPHA_ANATOMY.md](ALPHA_ANATOMY.md).

## How Our Live Alpha Works

- **Active US portfolio state:** `0` US sleeves live yet; legacy offshore 15m wallet copy-trading
  (`strategies/copy-trade/docs/strategy.md`) is retired (per `AGENTS.md` owner directive) because Kalshi and
  Polymarket US tapes have no wallet identity and delayed taker copying (`+2s..+120s`, `+0.5c` slippage)
  cannot clear post-Dec-31 parabolic taker fees. Tier 0 (`$3,000` total; `$1,000`/venue) targets Kalshi
  Events, Polymarket US, and Crypto.com US (reference/low-turnover only until VIP 2).
- **Universal execution law (`dev_train`, `360M+` Kalshi trades, `$12B+` notional):** Routine takers lose
  `-0.66c` to `-1.20c`/contract after Kalshi parabolic fees (`ceil(0.07*C*p*(1-p))`, avg `0.59c–0.82c`);
  Polymarket US BTC 5m/15m has `1.16c` mean (`1.00c` median) spreads, `600+` L1 depth, and `1.385c`
  post-Dec-31 taker fees vs `0c` straight maker. Durable baseline edge MUST be **skilled `0c` maker** or
  **high-conviction structural auction/mispricing** exceeding `>= 2x` taker fees.
- **15m Crypto (`KXBTC15M` / `KXETH15M` / `KXSOL15M`, `0.94c–1.57c` spread):**
  - *Where edge lives:* Early window (`5m–15m` TTE: BTC `+0.447c`/`+0.192c`, ETH `+0.440c`, SOL `+0.494c`
    blind maker) and `14–21Z` US sessions (`+0.15c` to `+0.56c`), harvested from retail takers overpaying
    in `60–79c` (`KXBTC15M` `+1.325c`, `KXSOL15M` `+1.364c` maker EV) and `01–19c` longshots.
  - *Where makers bleed:* `20–39c` contrarian takers beat price (`BTC -0.519c`, `SOL -1.042c` maker);
    `11–14Z` LDN-NY pre-open is negative on all 3 coins (`-0.11c` to `-0.25c`); final `60s` reverses
    `4.6%–5.3%` of `>= 70c` leaders and spikes ETH 30s adverse markout from `-0.143c` to `+0.390c`.
  - *Settlement physics:* CF Benchmarks BRTI 60s averaging separates spot from 60s mean by `3.11 bps`
    mean (`9.39 bps` p95), creating mispricing vs naive spot-anchored books (`143.5ms` mean recv lag).
- **15m Metals (`KXGOLD15M` / `KXSILVER15M`, `0.76c–0.96c` spread):**
  - *LBMA Auction anomaly (DST-verified natural experiment):* `KXGOLD15M` settled NO on `31/36` (`86.1%`)
    London `10:30` local-time fixes (`09:30Z` pre-Oct-25 BST: `8/10`; `10:30Z` post-Oct-25 GMT: `23/26`,
    `T-10m` NO priced `58.2c/59.1c` -> `+29.11c` maker / `+26.82c` taker EV; passive makers lose `-2.81c`
    leaving quotes up!). `KXSILVER15M` `12:00Z` fix settled NO `29/36` (`80.6%`, `T-10m` `+21.21c` maker /
    `+18.93c` taker EV), followed by `10:45Z–11:00Z` gold bounce (`69%–73%` YES).
  - *Ruin cluster:* Worst blind-maker days on BOTH gold and silver were the exact same 3 Sundays
    (`2026-11-01`, `2026-11-22`, `2026-11-29`, `-1.19c` to `-3.39c`) at weekly futures reopen.
- **25-City Weather (`KXHIGH*`, `2.34c` spread, `$20.1M` notional):**
  - *Alignment law:* NOAA NBM `is_high=true` `valid_utc` is `00:00Z` NEXT day; `-12h` shift drops `12–24h`
    MAE from `4.34F` to `1.74F` (`RMSE 2.34F`, `p10–p90` cov `80.6%`). Yet static raw NBM loses Brier to
    the live market (`0.181` vs `0.122` at 15Z; `0.253` vs `0.089` at 21Z) — live ASOS/HRRR is mandatory.
  - *Where makers win vs bleed:* Afternoon/post-peak (`0h–10h` TTE: `+0.574c` / `+1.030c`) and `20–39c` /
    `80–99c` (`+0.992c` / `+1.599c`) earn strong `0c` maker EV. Morning (`10h–16h`: `-0.463c`) and `60–79c`
    (`-3.033c` maker bleed; takers win `+1.566c` net!) are heavily sniped by sharp weather bots.
  - *Structural baskets & ruin:* Pure 6-bracket taker Dutch-book (`sum ask < 0.94`) occurred `8/278,388`
    event-mins (`0.003%`), whereas passive coherent `0c` maker baskets (`sum ask < 0.99` or `sum bid > 1.01`)
    occurred `23,573` event-mins (`8.5%`). Synoptic cold fronts bust up to `8/25` cities `>= 4F` together
    (`2026-11-26`), making uncapped 25-city sizing a correlated ruin hazard (`2026-11-19`: `-6.44c`).
- **Major Sports & Collateral Displacement:** Blind makers lose on `KXNFLGAME` (`-0.262c`) and `KXNHLGAME`
  (`-0.683c`) to informed takers; `KXNBAGAME` (`+0.105c` maker) diverges `>= 3c` from Pinnacle `5.4%` of
  snapshots (`4.5x` NFL's `1.2%`). At `$1,000`/venue, 15m binaries cycle `96x/day` (`0.25h` hold) vs
  `12–18h` weather lockups: slow sleeves must either earn `>= 10x` edge per locked dollar or stay within a
  capped non-displacing collateral slice (`<= 35%` Kalshi NAV) with centralized netting & SMP.

## Top 3 Untested Low-Parameter Hypotheses (`<= 2` Free Parameters)

1. **`metals_fix_15m` — London Local-Time LBMA Auction Skew & Post-Fix Reversion (`KXGOLD15M` + `KXSILVER15M`):**
   - *Mechanism & counterparty:* Institutional bullion producer/hedger selling concentrates into the LBMA
     `Europe/London 10:30` gold auction (`31/36 = 86.1%` NO across UK BST->GMT switch) and `12:00Z` silver
     auction (`29/36 = 80.6%` NO). Automated Kalshi makers leave standard ~`52–59c` NO quotes up at `T-14m`
     to `T-10m` and absorb `-2.81c` adverse flow; post-fix inventory unwind lifts `10:45Z`/`11:00Z` gold.
   - *Parameters (`2`):* `entry_tte_min` (e.g. `10`–`14`m) and `max_no_price_cents` (e.g. `62`–`68c`).
   - *Return ceiling vs hurdle:* `dev_train` `T-10m` NO EV was `+26.82c` taker / `+29.11c` maker on gold and
     `+18.93c` taker / `+21.21c` maker on silver (far above `~1.7c` taker fee + `1c` spread hurdle; ~250
     events/yr per metal). Runs in 2 isolated 15m windows/day — zero displacement of continuous sleeves.
   - *Falsifier:* Kill if 14-year Dukascopy `XAUUSD`/`XAGUSD` (`<= 2025-12-31`) fails to confirm structural
     LBMA auction drift outside Oct–Nov 2026, or if L2 book-walk depth at `T-10m` + `+500ms` delay fails to
     clear `1.5x` friction across `H1`/`H2` of `dev_train`.
2. **`crypto_15m_maker` — Asymmetric Early-Window `0c` Maker Filtered by BRTI 60s Fair Value (`KXBTC15M` / `KXSOL15M` / `PM US`):**
   - *Mechanism & counterparty:* Retail momentum chasers overpay in `60–79c` (`+1.325c` BTC / `+1.364c` SOL
     maker EV) and `01–19c` longshots during `5m–15m` TTE and `14–21Z` US sessions, while ignoring the
     60s CF BRTI arithmetic-averaging variance collapse (`3.11 bps` mean / `9.39 bps` p95 spot-vs-avg60 gap).
     Quoting strictly `0c` maker outside toxic `20–39c` (`-0.52c` to `-1.04c` bleed), `11–14Z` pre-NY, and
     `< 60s` expiry harvests spread while cutting tail adverse markouts.
   - *Parameters (`2`):* `min_edge_cents` (fair-value skew above L1) and `cutoff_tte_secs` (`>= 90s`).
   - *Return ceiling vs hurdle:* `+0.50c` to `+1.20c`/contract net at `0c` maker fee across 30–60 contracts/day
     (`2.4%–5%+` per collateral-hour at `$1k` seed). Hurdle: `100ms <= 0.25c`, `1s <= 0.35c`, `5s <= 0.45c`.
   - *Falsifier:* Kill if simulated FIFO queue-fill rate + `1.5x` adverse markout turns `H1` or `H2` net EV
     `<= 0`, or if `1s`/`5s` realized markout breaches ceilings under `+500ms` cancel latency.
3. **`weather_emos` — Afternoon/Post-Peak Coherent 6-Bracket `0c` Maker with `-12h` NBM EMOS + ASOS Floor (`KXHIGH*`):**
   - *Mechanism & counterparty:* Recreational takers cross `2.34c` weather spreads (`-2.29c` to `-3.86c` net)
     and misprice `20–39c` (`+0.992c` maker) and `80–99c` (`+1.599c` maker) brackets after peak heating
     (`0h–10h` TTE: `+0.574c` to `+1.030c` maker). Restricting passive quoting to afternoon/post-peak windows
     using `-12h`-aligned NBM station dispersion + live ASOS running-max truncation avoids morning sharp-bot
     sniping in `60–79c` (`-3.033c` bleed!) and cuts collateral lockup `3x` (`3–8h` vs `18–24h`).
   - *Parameters (`2`):* `min_edge_cents` (calibrated vs L1) and `synoptic_city_cap` (max simultaneous
     same-sign regional exposure across 25 cities).
   - *Return ceiling vs hurdle:* `+1.0c` to `+3.0c`/contract net at `0c` maker fee across 25 cities (~150
     brackets/day), strictly orthogonal (`|rho| < 0.15`) to crypto and metals.
   - *Falsifier:* Kill if `-12h`-aligned EMOS + causal 1m ASOS fails to beat live market Brier score at entry
     time across all 25 cities on `dev_train`, or if synoptic bust days (`2026-11-19`, `2026-11-26`) breach
     Tier 0 daily loss caps under quarter-Kelly sizing.

## Closed Dead Ends (Synced with `research/harness/configs/aum_tiers.json`)

- `blind_two_sided_mm`, `routine_50c_taker`, `naive_taker_taker_cross_arb`, `expiry_minute_perp_delta_hedge`,
  `naive_day_before_gfs_weather`, `public_nowcast_kalshi_macro`, `cryptocom_vip0_spot_churn`,
  `og_cdna_binary_contracts`, `fixed_bp_non_atr_perp_stops`.

## Distilled Design-Slice Round Lessons

- `anatomy_day0_nbm_shift` (`weather_emos` -> `SURVIVED_DEV`): NOAA NBM `is_high=true` `valid_utc` is `00:00Z` next UTC day; shifting `-12h` drops `12–24h` MAE from `4.34F` to `1.74F` (`RMSE 2.34F`, `p10–p90` cov `80.6%`), whereas unshifted joins silently forecast yesterday's high.
- `anatomy_day0_weather_snipe` (`weather_emos` -> `KILLED_MARKOUT`): Static raw NBM loses Brier to live Kalshi weather (`0.181` vs `0.122` at 15Z), and passive makers in `60–79c` weather brackets lose `-3.033c`/contract (`-0.463c` in `10h–16h` morning window) to informed ASOS/HRRR snipers.
- `anatomy_day0_metals_sundays` (`metals_fix_15m` -> `KILLED_MARKOUT`): Worst passive-maker days on BOTH `KXGOLD15M` (`-1.19c` to `-1.74c`) and `KXSILVER15M` (`-2.15c` to `-3.39c`) occurred on the exact same 3 Sundays (`2026-11-01`, `2026-11-22`, `2026-11-29`) at weekly futures reopen; flat-out Sunday reopen and LBMA fix windows for passive quoting.
- `anatomy_day0_asos_partition` (`weather_emos` -> `NULL`): Historical Oct–Nov `iem_asos_1m` backfill placed 24 stations under an ingestion-date directory instead of observation month `2026-10`/`2026-11`, causing `firewall.py` to admit only `KTTN`; re-partition ASOS files by observation month before launching `weather_emos` Stage-1 packs.
- `anatomy_day0_duckdb_epoch` (`crypto_15m_maker` -> `NULL`): Calling `extract('hour' ...)` or `CAST(ts_recv AS DATE)` on `TIMESTAMPTZ` across `100M+` trade rows triggers per-row ICU timezone conversion (`>2m`); pure integer `CAST(epoch(ts_recv) AS BIGINT)` arithmetic runs `50x` faster (`<10s`).
