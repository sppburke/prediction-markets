# Outside services

Use only permitted sources that are official or clearly public, and first check their terms, data
licence, rate limits and who may use them. Never bypass access controls or use non-public information.

Check requests, responses and errors against the official references. Keep links current.
Find Rust files in each crate's `src/` under `platform/`, `venues/`, and `strategies/copy-trade/crates/` and Python files under `strategies/copy-trade/`.
Service settings come from `strategies/copy-trade/crates/service/src/config.rs`. Limits below describe our clients.

## Polymarket Data API

Read public wallets at `polymarket_base_url`. A condition ID names a market. A token ID names an outcome.

| GET path | Caller | Purpose |
|---|---|---|
| `/v2/activity` | `trade_poller.rs`, `position_seeder.rs` | Read wallet activity newest first |
| `/v2/activity` | `cache_migration.rs` | Collect activity in ascending time order |
| `/v2/positions` | `position_seeder.rs`, `live_fanout.rs` | Check watched and custody wallets |
| `/v2/trades` | `wallet_discovery.rs` | Find maker and taker wallets for ranking |
| `/activity` | `cache_migration.rs`, `organic_canary.rs` | Frozen runs, resumes before v5, canary trades |
| `/positions` | `organic_canary.rs`, `live_canary.rs` | Seed the canary and reconcile custody |
| `/v2/activity` | `missed_copy_check.py` | Audit trade coverage |
| `/` | `pe_watchdog.py` | Time the secure connection |

Rust v2 callers repeat filters on **every page**. Send `limit` only on page one (`V2_PAGE_LIMIT` in
`endpoint.rs` for activity and positions). Pass `next_cursor` unchanged as `cursor`. Reject repeated
cursors. The last page requires `has_more=false` and `next_cursor=null`. `reconciliation/v2.rs`
reads TRADE, SPLIT, MERGE, REDEEM and CONVERSION. Keep the inclusive `end` fixed. Convert the exclusive
start once to `max(1, start + 1)`. Full history starts at 1. Read `current_size` and `redeemable` in
one `OPEN` walk with archived rows, a zero threshold and `sort_by=TOKENS` in ascending order.

A whole window can belong to **another wallet**. Check `proxy_wallet` on each row. Bootstrap
collection version 5 records other wallets' valid rows as anomalies. Ordinary polling and seeding reject
that window with `WalletMismatch`. `activity.rs` weights `price` by `size` (shares before fees).
Count equal fills in one second separately. Collapse later listings of a transaction group only when
each repeats the first second's fills with identical counts. Keep `usdc_size` for audit.

To find both sides of a trade, `wallet_discovery.rs` sends comma-separated conditions, `taker_only=false` and
`filter_amount=0.0000001`. It rejects increasing timestamps and stops early only after a strict decrease
and a row below the cutoff. It sets `PARTICIPANT_MARKET_CHUNK`, `PARTICIPANT_PAGE_LIMIT`,
`PARTICIPANT_CONCURRENCY` and `PARTICIPANT_MIN_INTERVAL_MS`.

`trade_poll_interval_secs` sets the poll interval. `ReqwestFetcher` in `fetcher.rs` uses `MIN_INTERVAL_MS`,
`REQUEST_TIMEOUT_SECS` and `MAX_RETRIES`. It backs off on transport errors, 408, 5xx and incomplete JSON.
For reconciliation, activity collection and participant reads, it retries 429s within a fetch only if
`Retry-After` fits `RECONCILIATION_RATE_LIMIT_RETRY_SECS`, up to `RECONCILIATION_RATE_LIMIT_MAX_RETRIES`.
`trade_poller.rs` can retry reconciliation later. Bootstrap can retry the window within the wallet's
time budget in `cache_migration.rs`. For activity, `strategies/copy-trade/crates/bootstrap/src/main.rs` sets
`ACTIVITY_COLLECTION_REQUEST_TIMEOUT_SECS` and `ACTIVITY_COLLECTION_TRANSIENT_RETRIES`.

Check both unversioned [canary](../strategies/copy-trade/docs/canary-runbook.md) routes. Its public GETs skip retries.
`organic_canary.rs` caps offset reads via `PAGE_SIZE`, `ACTIVITY_MAX_PAGES` and `POSITION_MAX_PAGES`.
It seeds with `redeemable=false` without rechecking activity after positions. Even outside organic trading,
`live_canary.rs` reads `/positions` without `redeemable` (`PAGE_SIZE`, `PAGE_LIMIT`, `sizeThreshold=0`).

- [Account activity](https://docs.polymarket.com/api-reference/feeds/list-account-activity.md)
- [Data API v2 schema](https://data-api.polymarket.com/v2/openapi.json)
- [Positions](https://data-api.polymarket.com/v2/positions)
- [Participant trades](https://data-api.polymarket.com/v2/trades)
- [Rate limits](https://docs.polymarket.com/api-reference/rate-limits)

## Polymarket activity WebSocket

Polymarket gives no public guarantee of completeness, order or uptime for the
[live feed](https://docs.polymarket.com/market-data/realtime-data.md). HTTP polling stays on
regardless of `polymarket_activity_ws_enabled`.

Before deploying a reader change, use Python with `websockets` at the repository root. Reruns are safe.

```bash
python3 strategies/copy-trade/tools/probe_activity_ws.py
```

Wait for `Activity live-data` after the order book probe. Compare its URL and the script's
`activity` / `trades` subscription with `ACTIVITY_WS_URL` and `ACTIVITY_WS_SUBSCRIBE` in `activity_ws.rs`.
Expect `event counts`, `[trades] payload keys` and wallet samples. Match keys such as `proxyWallet` to
`parse_activity_trade_observation` in `activity.rs`. Hold the change on errors, missing trades or mismatches.

`activity_ws.rs` sets `ACTIVITY_WS_READER_COUNT`. Each reader has its own reconnect timer,
`ACTIVITY_WS_NORMALIZED_ACTIVITY_TIMEOUT_SECS`. Delays double up to `ACTIVITY_WS_BACKOFF_CAP_SECS`.
In `activity_ingest.rs`, parsing an unwatched trade resets the timer. A watched trade resets it on
delivery. The reader keeps its socket while delivery blocks, even past the timeout. Pings do not count.
With the feed on, `health.rs` blocks new copies if both sources fail.

## Gamma

The service reads market details at `gamma_base_url`.

| GET path | Caller | Purpose |
|---|---|---|
| `/markets?condition_ids=<id>` | `mid_price_cache.rs`, `market_end_cache.rs` | Prices and end times |
| `/markets?condition_ids=<id>` | `gamma.rs` | Schedules and liquidity |
| `/markets` by `clob_token_ids` or `condition_ids` | `asset_identity.rs` | Match tokens to outcomes |
| `/markets?condition_ids=<id>&closed=true` | `mark_prices.rs` | Verify closure for paper pricing |
| `/markets?condition_ids=<id>&include_tag=true` | `live_venue_adapter.rs` | Check markets before trading |
| `/markets` with `include_tag=true`, `/tags/100265` | `bin/pe-service-live-canary.rs` | Verify direct tags |
| `/markets` | `site/app/api/marks/route.ts` | Cache site prices with `TTL_MS` and `MARKETS_PER_REQUEST` |
| `/markets` | `missed_copy_check.py` | Check recurrence and protocol |
| `/events` | `events.rs` | Map conditions to events and tokens by offset |
| `/series?exclude_events=true` | `market_scope.rs` | List series by offset |
| `/series/<id>` | `market_scope.rs` | Check a saved series ID, slug and recurrence |
| `/events/keyset` | `market_scope.rs` | Collect markets and fee fields for each series |

For **token identity**, repeat `condition_ids` or `clob_token_ids` per ID. Retry misses with `closed=true`.
`gamma_markets.rs` takes outcome order from `clobTokenIds` and rejects blank or duplicate tokens. It sets
`GAMMA_BATCH_SIZE`, `GAMMA_BATCH_LIMIT_PARAM` and `GAMMA_CONCURRENCY`.

`live_admission.rs` routes ordinary live buys by Gamma `version`. With `v1`, `negRisk` selects the standard or
negative-risk exchange for `clobTokenIds`. `v2` requires `negRisk=false` and ordered `positionIds`
for ExchangeV3. The canary needs `geopolitics` and its ID on the tag and market, `feesEnabled=false`
and no fee schedule. The service checks ordered IDs against both market responses from the exchange.

Only paper trading widens an empty price window (`CLOSED_MARK_LOOKBACK_SECS` in `risk_inputs.rs`). Require
`closed=true` and `closedTime` by the cutoff. Scheduled end alone is insufficient.

For **ranking**, repeat `series_id` and `end_date_min`. Pass `next_cursor` as `after_cursor`.
`latency_shift_rerank.py` uses `PRE_CUTOVER_FEE_RATE` for matches before `FEE_CUTOVER_UNIX`, then Gamma fees.

`gamma.rs` and `mid_price_cache.rs` set `GAMMA_MIN_INTERVAL_MS`. Both event readers set
`EVENTS_PAGE_LIMIT` to avoid gzip. `events.rs` adds `EVENTS_PAGE_MAX_RETRIES`. `market_scope.rs` sets
`SCOPE_MIN_INTERVAL_MS`, `SERIES_PAGE_LIMIT`, `SERIES_MAX_PAGES`, `EVENTS_MAX_PAGES_PER_SERIES` and
`PAGE_MAX_RETRIES`. `live_venue_adapter.rs` reads Gamma and both market formats from the order book
in parallel with `MARKET_REQUEST_TIMEOUT_SECS` per request.

- [Markets](https://docs.polymarket.com/api-reference/markets/list-markets)
- [Tags](https://docs.polymarket.com/api-reference/tags/get-tag-by-id)
- [Events](https://docs.polymarket.com/api-reference/events/list-events)
- [Event pagination](https://docs.polymarket.com/api-reference/events/list-events-keyset-pagination.md)
- [Series schema](https://docs.polymarket.com/api-spec/gamma-openapi.yaml)

## CLOB

The central limit order book (CLOB) supplies quotes, orders and payouts at `polymarket_clob_base_url`.
`venues/polymarket-intl/venue/src/v2.rs` uses the client in `third_party/polymarket_client_sdk_v2/src/clob/`.

| Request | Caller | Purpose |
|---|---|---|
| GET `/markets?closed=true` | `clob.rs` | Collect closed markets in bulk |
| GET `/markets/<condition>` | `strategies/copy-trade/crates/service/src/main.rs`, `live_fanout.rs`, `clob.rs` | Check payouts |
| GET `/markets/<condition>` | `market_membership.rs` | Find a negative-risk group |
| GET `/markets/<condition>`, `/clob-markets/<condition>` | `live_venue_adapter.rs` | Compare market rules |
| GET `/book?token_id=<id>` | `clob_book.rs`, `bin/pe-service-live-canary.rs` | Price a buy against asks |
| GET `/prices-history?market=<token>` | `mark_prices.rs` | Value positions |
| GET `/version` | Bundled `order_builder.rs`, `client.rs` | Negotiate unless given a v2 timestamp |
| GET `https://polymarket.com/api/geoblock` | `v2.rs` | Check the outbound IP's country |
| GET `/auth/ban-status/closed-only` | `v2.rs` | Check account restrictions independently |
| GET `/balance-allowance` | `v2.rs` | Check collateral and spender allowance with `signature_type=3` |
| POST `/order` | `v2.rs` | Submit a buy that must fill in full or cancel |
| GET `/data/order/<hash>` | `v2.rs` | Locate an uncertain order |
| GET `/data/orders`, `/data/trades` | `v2.rs` | Reconcile open orders and trades |
| DELETE `/order` | `v2.rs` | Cancel one order |
| GET `/` | `pe_watchdog.py` | Time the secure connection |

Only 404 `{"error":"market not found"}` and 400 `{"error":"Invalid market"}` prove absence
for group lookups. Retry other errors, cancellations and wrong conditions. Never infer a group from a 404.
For ordinary payouts, `clob_resolution.rs` requires `closed=true` and two distinct tokens.
For `is_50_50_outcome=false`, require one winner at 1 and the loser at 0. For `true`, require both
winner flags false and both prices exactly 0.5. Otherwise the payout stays unresolved.

Take the lowest **ask** (offer to sell) regardless of order. `ladder.rs` checks signed shares
against `minimum_order_size` (compact `mos`). The budget must cover principal plus the fee reserve.
A tick is the minimum price step. `live_admission.rs` accepts equal positive ticks or the pair `0.01`
and `0.001`, using `0.01` for that pair. `clob_book.rs` uses the quoted book's tick for the order.
A missing tick falls back to the admitted value. An invalid or incompatible tick blocks trading.

`fee.rs` uses only the compact fee curve `fd` when present. It requires exactly `r` (0 ≤ rate < 1),
`e=1` and `to=true`. Without `fd`, both `mbf` and `tbf` must be missing or zero. The canary accepts
only this second case (`CompactFeeSchedule::Zero`). Ticks and minimum sizes must match both market
responses and the book. It requires `seconds_delay=0` on `/markets/<condition>` and ignores `itode`.

For IE, JP, MT and NL the clients treat `blocked=true` as a frontend restriction. The canary also
checks the configured country. Deposit-wallet buys use `POLY_1271`. The exchange sets the signing
domain and spender. Submit once without redirects or retries. Reconcile uncertain orders by hash.
Ordinary trading cancels after reconciliation. The canary tries to cancel before it, but only when a 2xx reply
names an order that failed or was not matched.

`clob.rs` follows `next_cursor` until missing, empty or `LTE=`. It sets `CLOB_PAGE_LIMIT`,
`CLOB_PAGE_MAX_RETRIES` and `CLOB_PAGE_RETRY_BASE_MS`. In `strategies/copy-trade/crates/bootstrap/src/lib.rs`,
`cache-populate-payout-v2` uses `CLOB_PAYOUT_REQUEST_TIMEOUT_SECS` and disables retries inside the
fetcher with `CLOB_PAYOUT_FETCH_RETRIES`. `resolutions` keeps the timeout and retries from `fetcher.rs`.
The authenticated lists of orders and of trades in `v2.rs` must each end with `LTE=` within `PAGE_LIMIT` pages.

`clob_book.rs` sets `CLOB_MIN_INTERVAL_MS` and `CLOB_REQUEST_TIMEOUT_SECS`. `orchestrator.rs` adds
`CLOB_BOOK_HOT_PATH_TIMEOUT_SECS`. `live_venue_adapter.rs` sets `LIVE_ORDER_REQUEST_TIMEOUT_SECS`
and `RECONCILIATION_TIMEOUT_SECS`. Paper payout checks use `gamma_resolution_poll_interval_secs`.
`mark_prices.rs` makes one attempt per window with `fidelity=1` minute.

- [Book schema](https://docs.polymarket.com/api-spec/clob-openapi.yaml)
- [Orders](https://docs.polymarket.com/trading/place-orders)
- [Fees](https://docs.polymarket.com/trading/fees.md)
- [Errors](https://docs.polymarket.com/resources/error-codes)
- [Geoblock](https://docs.polymarket.com/api-reference/geoblock)

## Polygon RPC

Ordinary live trading checks fills and ExchangeV3 router redemptions on Polygon at `polygon_receipt_rpc_url`.
Conditional-token redemptions use Relayer confirmation and checks of wallet positions and cash.

| JSON-RPC method by POST | Caller | Purpose |
|---|---|---|
| `eth_chainId` | `live_venue_adapter.rs` | Require `FINALIZED_CHAIN_ID` from `receipt.rs` |
| `eth_getTransactionReceipt` | `live_venue_adapter.rs` | Check transaction events by hash |
| `eth_getBlockByNumber` | `live_venue_adapter.rs` | Read `finalized` and any earlier receipt block |

A missing receipt leaves proof incomplete. Verify block height and hash against the finalized chain.
`live_journal.rs` requires the exact signed principal and at least the signed shares. In `fee.rs`,
the fee must fit the reserve and be a multiple of ten atomic units (millionths). Each call gets one try.
`strategies/copy-trade/crates/service/src/main.rs` sets the `live_http_client` timeout for Polygon and custody.

- [RPC endpoints](https://docs.polygon.technology/pos/reference/rpc-endpoints)
- [Finality](https://docs.polygon.technology/pos/concepts/finality/finality)

## Relayer

Redemption at `RELAYER_BASE_URL` in `redemption.rs` requires a deposit wallet and Relayer API keys.

| Request | Caller | Purpose |
|---|---|---|
| GET `/v1/account/transactions/params` | `redemption.rs` | Get the signer's next nonce with `type=WALLET` |
| POST `/submit` | `redemption.rs` | Submit once per signed attempt |
| GET `/v1/account/transactions/<id>` | `redemption.rs`, `live_venue_adapter.rs` | Poll or recover by ID |

Use the signer's `address` for the nonce. `STATE_MINED` is pending. `STATE_CONFIRMED` needs the same ID and
a transaction hash. For conditional tokens, the service can sign again after the retry delay for a failure
or after the deadline for an attempt without a transaction ID.

`live_fanout.rs` sets the timeout and interval in `redemption_poll_policy` with `REDEMPTION_MAXIMUM_POLLS`.
It uses `REDEMPTION_RETRY_SECS` while any non-rejected account still needs a custody check on settled
holdings, even for zero payouts. Otherwise it uses `REDEMPTION_RECONCILE_CADENCE_SECS`.
`router_redemption.rs` checks Polygon events and block time within the remaining attempt budget and
`DEPOSIT_WALLET_REDEMPTION_DEADLINE_SECS` from `live_fanout.rs`.

- [Wallet authentication](https://docs.polymarket.com/trading/wallets-auth)
- [Submit](https://docs.polymarket.com/api-reference/relayer/submit-a-transaction)

## Datadash

Bootstrap finds wallet groups (cohorts) at `DEFAULT_DATADASH_API_URL` in `strategies/copy-trade/crates/bootstrap/src/config.rs`.

| POST path | Caller | Purpose |
|---|---|---|
| `/cohort.rpc.v1.CohortService/ListCohorts` | `datadash_discovery.rs` | List groups and sizes |
| `/cohort.rpc.v1.CohortService/ListCohortWallets` | `datadash_discovery.rs` | Page through members |

An empty `datadash_api_url` disables the source. The config sets `datadash_request_interval_ms` and
`datadash_max_cohort_wallets`. `datadash_discovery.rs` skips larger groups. It sets `DATADASH_PAGE_LIMIT`
and `DATADASH_REQUEST_TIMEOUT_SECS`. It stops on a short page or error and keeps prior pages without retry.
`winner_discovery.rs` logs outages and continues with zero counts.

## Supabase

Supabase serves rankings, accounts and paper trades through its HTTP API (PostgREST) under `/rest/v1/` at
`supabase_url`. `rpc/` calls a database function. Site routes start in `site/app/`.

| Request | Caller | Purpose |
|---|---|---|
| GET `latest_ranking`, `ranking_batches`, `ranking_entries` | `supabase_reader.rs` | Select ranked wallets |
| GET `ranking_batches` | `cache_migration.rs`, `pe_watchdog.py`, `push_ranking_to_supabase.py` | Verify publication and freshness |
| GET `ranking_scope_drops`, `ranking_neg_risk_group_spans` | `scope_drops.rs` | Check excluded markets |
| POST `rpc/publish_ranking_batch_v2` | `push_ranking_to_supabase.py` | Publish a complete batch |
| DELETE `ranking_batches` | `push_ranking_to_supabase.py` | Prune excess batches after publication |
| GET, PATCH `service_config` | `config_poller.rs`, `api/config/route.ts`, `admin/page.tsx` | Read or edit existing settings |
| GET `service_runtime` | `supabase_refresh.rs`, `site/lib/data.ts` | Read watchlist size and update token |
| POST `rpc/service_watchlist_replace_v1` | `supabase_refresh.rs` | Replace the list if the token matches |
| POST `wallet_lifecycle_events` | `supabase_reader.rs` | Try to record watchlist removals only |
| GET, POST `paper_bankroll`, `paper_positions` | `supabase_state.rs` | Load state or backfill it |
| POST `rpc/seed_financial_start` | `supabase_state.rs` | Bind the start of paper accounting |
| POST `rpc/commit_fill_v2`, `rpc/apply_resolution_v2` | `supabase_state.rs` | Commit a fill or payout |
| POST `paper_fills`, `settled_markets`, `fill_market_snapshots` | `supabase_sink.rs` | Publish analytics |
| GET, POST `supabase_sink_hwm` | `supabase_sink.rs` | Track the last copied fill sequence |
| GET `accounts`, `account_credentials` | `live_accounts.rs`, `live_fanout.rs` | Controls and credentials |
| POST `live_fills`, `live_positions`, `live_account_state` | `live_projections.rs` | Update the dashboard |
| POST `rpc/account_set_effective_mode` | `live_projections.rs` | Apply and audit a mode change |
| GET `wallet_live_stats_mv`, `ranking_batches`, `service_watchlist` | `site/lib/data.ts` | Show rankings |
| GET `paper_fills`, `settled_markets` | `site/lib/data.ts` | Show paper performance |
| GET `service_watchlist`, `paper_fills` | `missed_copy_check.py` | Check for missed buys |
| GET `accounts`, `account_credentials` | `admin/accounts/page.tsx` | List accounts and key versions |
| GET `accounts` | `site/auth.ts`, `site/lib/authz.ts` | Map login to account |
| GET `accounts`, `live_fills`, `live_positions`, `live_account_state` | `live/page.tsx` | Show trades |
| POST `rpc/account_create` | `api/accounts/route.ts` | Create an account |
| POST `rpc/account_set_login_email`, `rpc/account_update_live_settings` | `[account]/route.ts` | Edit user |
| POST `rpc/account_request_mode` | `[account]/route.ts` | Request a trading mode |
| GET `account_credentials` | `admin/accounts/page.tsx`, `[account]/credentials/route.ts` | Read credential bundle version |
| POST `rpc/account_rotate_credentials` | `[account]/credentials/route.ts` | Rotate the sealed bundle |

`[account]` sits under `api/accounts/`. The service sets the effective mode. `config_poller.rs` keeps valid
settings on failure. `CONFIG_POLL_INTERVAL_SECS` paces account and config reads. `CONFIG_FETCH_TIMEOUT_SECS`
bounds config reads. `live_accounts.rs` uses `LIVE_ACCOUNTS_POLL_ATTEMPTS` and `LIVE_ACCOUNTS_RETRY_BACKOFF`.
If the poll fails or controls reach `LIVE_ACCOUNTS_STALE_AFTER_SECS`, new buys and recovery of unprepared
orders pause. Orders in flight can reconcile. Redemption waits for recovery to finish.

`push_ranking_to_supabase.py` retries transient errors with the same key under `SUPABASE_MAX_RETRIES`
and `SUPABASE_RETRY_MAX_SECS`. `SUPABASE_PUBLISH_TIMEOUT_SECS` bounds the POST. `supabase_reader.rs`
pins one batch, filters `survives=is.true` and pages by `RANKING_PAGE_SIZE`. `supabase_refresh_interval_secs`
sets the refresh rate. Fill catch-up stops at the first failed write.

`supabase_state.rs` reads positions until an empty page. `PAPER_POSITIONS_PAGE_LIMIT` and
`PAPER_POSITIONS_MAX_ROWS` bound reads. `AUTHORITATIVE_MUTATION_TIMEOUT` leaves a paper write uncertain.
Retry the seed from its original `Start` receipt. Recover fills and payouts from `Prepared` records.

Live writes ignore duplicate fills. `supabase_sink_reconcile_interval_secs` sets retries for live projections
and, when `supabase_authoritative` is false, paper fills and settlements. Failed `fill_market_snapshots`
uploads stay local. `snapshot_worker.rs` does not retry them.

## Offline research recorders (`research/recorders/`)

Read-only data capture for offline backtesting and shadow calibration into `/mnt/data/market-data/local/`
(zero order submission; bounded by `DEFAULT_MIN_FREE_GIB` and `DEFAULT_MIN_MEM_GIB` in
`research/recorders/parquet_sink.py`). Operator policy keeps credentials at mode `0600` outside git;
`DEFAULT_ENV_PATH` (`~/.config/prediction-markets/recorders.env`, overridable via `--env-file`) is checked
for no group/other permissions, and Kalshi separately reads its private key from `KALSHI_PRIVATE_KEY_PATH`.

| Source | Script | Endpoint & Auth | Notes |
|---|---|---|---|
| Kalshi production WS v2 & REST | `research/recorders/kalshi_ws.py` | `wss://api.elections.kalshi.com/trade-api/ws/v2` (`Ed25519` or `RSA-PSS`); public `/trade-api/v2/markets`, `/series`, and `/historical/markets` | Parses snapshot `*_dollars_fp` levels plus delta `price_dollars`/`delta_fp`, trades, and ticker; paces public REST via `min_interval_s` with `429` and `5xx` retry backoff; never uses `demo.kalshi.co` for market data |
| Crypto.com Exchange US public WS | `research/recorders/cryptocom_spot_ws.py` | `wss://stream.crypto.com/exchange/v1/market` (public, zero auth) | Records top USD spot pairs (`book.{pair}.{--depth}`, `trade.{pair}`) with heartbeat responses |
| Polymarket US WS & REST | `research/recorders/polymarket_us_ws.py` | `wss://api.polymarket.us/v1/ws/markets` and `https://api.polymarket.us/v1/markets` (`Ed25519` headers) | Disabled by default; refuses to run without `--confirm-s19-approved` pending written Participant Agreement §19 archival confirmation; auto-discovers active open slugs across priority categories and top volume (with `offset` pagination) and subscribes to `SUBSCRIPTION_TYPE_MARKET_DATA` and `SUBSCRIPTION_TYPE_TRADE` |
| Free US Weather Archive | `research/recorders/weather_archive.py` | NOAA NBM S3 (`blend_nbptx`), IEM NWS CLI (`json/cli.py`), IEM 1m ASOS (`asos1min.py`), NWS API (`api.weather.gov/stations/{icao}/observations`) | Zero-cost public feeds covering `DEFAULT_US_STATIONS` (`TXNMN`, `TXNSD`, `TXNP1`, `TXNP2`, `TXNP5`, `TXNP7`, `TXNP9` percentiles + CLI settlement + historical 1m ASOS + live NWS obs) |

## Not used in production trading

- Kalshi, Polymarket US, and Crypto.com Exchange US currently have offline read-only research recorders and
  backtest support in `research/`, but no production trading venue adapters under `venues/` yet.
- Dune has cache fields but no API caller.
- Leaderboard endpoints have no caller. Discovery requires `PE_BOOTSTRAP_LEADERBOARD_TOP_N` to be `0`.
