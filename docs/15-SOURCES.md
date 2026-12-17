# 15 — Sources and Implementation References

> Re-verify per the staleness rule in [`21-RESEARCH-AND-SOURCE-DISCOVERY.md`](21-RESEARCH-AND-SOURCE-DISCOVERY.md).

## Per-class re-verification TTL

| Class | TTL | Notes |
|---|---:|---|
| Venue API reference (Polymarket / Kalshi) | 60 days | Official `docs.*` references |
| Venue help-center market rules | 14 days | Help-center pages change without versioning |
| Public source resolver pages | 60 days | NWS, BLS, Spotify chart pages |
| Public chain provider docs | 90 days | Polygon RPC, archive provider |
| Rust ecosystem docs | 180 days | tokio, axum, polars, etc. |
| AWS service docs | 90 days | ECS, IAM, Secrets Manager |
| Third-party research references | re-check before use | CrowdIntel, etc. |

`Last checked` and `Re-verify by` columns are added per link below as research passes complete.

## Kalshi

| Link | Last checked | Re-verify by |
|---|---|---|
| https://docs.kalshi.com/welcome | 2026-05-07 | 2026-07-06 |
| https://docs.kalshi.com/getting_started/quick_start_websockets | 2026-05-07 | 2026-07-06 |
| https://docs.kalshi.com/getting_started/quick_start_market_data | 2026-05-07 | 2026-07-06 |
| https://docs.kalshi.com/getting_started/orderbook_responses | 2026-05-07 | 2026-07-06 |
| https://docs.kalshi.com/api-reference/orders/get-order-queue-position | 2026-05-07 | 2026-07-06 |
| https://docs.kalshi.com/api-reference/order-groups/create-order-group | 2026-05-07 | 2026-07-06 |
| https://docs.kalshi.com/changelog | 2026-05-07 | 2026-07-06 |
| https://help.kalshi.com/en/articles/13823837-weather-markets | — | — |
| https://help.kalshi.com/en/articles/13823838-crypto-markets | — | — |
| https://help.kalshi.com/en/articles/13823839-spotify-markets | — | — |
| https://help.kalshi.com/en/articles/13823840-netflix-markets | — | — |
| https://help.kalshi.com/en/articles/13823841-top-app-markets | — | — |
| https://help.kalshi.com/en/articles/13823807-what-are-trading-hours | — | — |
| https://help.kalshi.com/en/articles/13823851-liquidity-incentive-program | — | — |
| https://help.kalshi.com/en/articles/13823820-combos | — | — |

## Polymarket

<a id="data-api-v2-retirement-and-contract-phase-1"></a>

> **Data API v2 retirement and contract (phase 1).** Last checked: **2026-11-02**;
> re-verify by **2027-01-01**. The official
> [v1→v2 migration guide](https://docs.polymarket.com/migrate/data-api-v1-to-v2.md)
> announces v1 retirement on November 2, 2026. Supplied live checks (T2) on that date found
> every v1 Data API route returning HTTP 410:
> `{"error":"Data API v1 has been retired","migration":"https://data-api.polymarket.com/v2/","docs":"https://docs.polymarket.com/api-reference/data-api/overview"}`.
> `/v2/activity`, `/v2/positions` and `/v2/trades` returned HTTP 200 with `data` arrays and
> `pagination`. Following the raw `next_cursor` with the same filters returned the next page.
>
> The downloaded official [OpenAPI spec](https://data-api.polymarket.com/v2/openapi.json)
> (version 0.1.0, captured 2026-11-02; T3) requires cursor-only paging; an `offset` query is
> rejected with HTTP 400. Fields are snake_case, `market` becomes `condition`, and the former
> position surfaces fold into `/v2/positions` with status selection. The canonical condition-id
> bound, status set, pe-service request defaults, cursor completeness and replay schemas live in
> the [glossary's v2 contract](_GLOSSARY.md#data-api-v2-contract-pe-service-phase-1).
> V2 HTTP 429 carries `Retry-After` and uses the existing retry policy.
>
> Phase 1 migrates pe-service activity and positions; bootstrap callers are phase 2. V1 endpoint
> and offset contracts below are historical. These dates retain the supplied source-pass and live
> check provenance; this documentation pass read the local spec and made no network requests.

> **Paper-copy and ranker fee source check (2026-12-07).** The Data API v2 activity
> feed uses a wallet, time bounds and cursors. The rate-limit reference lists 200 requests
> per 10 seconds for v2 activity and 300 for v2 trades. Seven sampled RTDS subscriptions
> returned no confirmed Protocol V2 trades in the capture window. Gamma keyset pages carried
> fee evidence for the scoped series, including non-crypto markets. Archived and current
> Gamma values differ for the same closed June BTC condition. The venue fee page describes
> match-time application. Builder fees and split fills make grouped surcharges unreliable
> as platform-rate evidence. The [ranker schedule](_GLOSSARY.md#ranker-fee-rate) uses the
> receipt-linked BTC transition and the bracketed 100 bps-family evidence. The latter has
> no independent exact-second witness.
>
> The checked dates below record the December 7 discovery pass. The earlier route probes
> retain their original dates.

> **Ranker v1 caller retirement (#842).** The legacy bulk fetch/backfill/all pipeline,
> cold density probe, leaderboard HTTP acquisition, trader-index auto-fetcher, wallet-history
> auditor and activity-latency harness are retired. Production schema-two collection and
> participant discovery retain their existing scope and proof contracts. Leaderboard config
> and the disabled spool slot remain; discovery requires `PE_BOOTSTRAP_LEADERBOARD_TOP_N=0`.
> Recorded v1 parsing, receipts, history and frozen-payload verification remain available.
> Residual v1 acquisition is intentionally retained for frozen-reference
> `cache-populate-activity-v2` (`populate_activity_v2`), recorded pre-five identity resumes
> (`walk.read` / `fetch_complete_activity_semantic`), and pe-service's canary (#499).
> Retiring those compatibility paths requires an explicit lifecycle revision. No external
> source was re-checked for this cleanup; historical check dates remain unchanged.

> **Bootstrap `/v2/activity` contract (phase 2).** Last checked: **2026-12-17**;
> re-verify by **2027-02-15**. The [activity reference](https://docs.polymarket.com/api-reference/feeds/list-account-activity.md)
> states that for an account's active wallet "the feed holds every wallet's activity; each row's
> `proxy_wallet` names the wallet it belongs to" (#926: whole 5,000-row windows can be another wallet's). The official
> [OpenAPI spec](https://data-api.polymarket.com/v2/openapi.json) documents keyset order by
> `(block_timestamp, sequence_id)`, ASC on request, inclusive `start`/`end`, and `start=1`
> for full history. Feed cursors carry the seek anchor and page size; every page must repeat
> identical filters. The [rate-limit reference](https://docs.polymarket.com/api-reference/rate-limits)
> lists 200 requests per 10 seconds. Bootstrap's page size, bounded windows, nonempty
> continuation rule and accepted proof forms are canonical in the
> [identity-5 contract](_GLOSSARY.md#identity-5-acquisition-4-and-classifier-7-822).
>
> **Bootstrap `/v2/trades` participant contract.** Last checked: **2026-11-03**;
> re-verify by **2027-01-02**. The same spec documents `condition` chunks, cursor paging,
> `taker_only=false` for maker and taker rows, and a fixed three-year condition feed that
> ignores `start`/`end`. It does not state a direction; the approved 11/3 source pass observed
> newest-first order with no inversions in seven complete walks. Bootstrap checks timestamp
> order and requires a strict decrease before stopping below its lower bound; otherwise it
> reads to the terminal page. Chunk size, size filter, concurrency, pacing and window guard
> live in [`participant_lookback_secs`](_GLOSSARY.md#bootstrap-defaults-pe-bootstrap).
> The rate-limit reference lists 300 requests per 10 seconds. The approved dust probe found
> a positive fill below the default size floor only when a smaller filter was sent; the
> configured filter sits below the six-decimal share unit. These live observations retain
> the approved source pass's provenance; this docs pass re-read the official spec and rate
> limits without repeating the live walks.

> **Scheduled-end day and leaderboard paging (#757).** Last checked: **2026-10-09** for
> CLOB `end_date_iso`: the supplied issue evidence measured UTC-midnight markers in 99.19% of
> 1,442,086 markets. The marker names the scheduled end's UTC day; scoring and gate C use its
> next UTC midnight, preserving the raw marker as evidence. This is a scheduled-day projection,
> not proof of actual closure or a Gamma real-time end lookup. Re-verify by **2026-12-08**.
> Last checked: **2026-10-10** for the [leaderboard contract](https://docs.polymarket.com/api-reference/core/get-trader-leaderboard-rankings):
> `/v1/leaderboard` accepts `offset` through **1000**; historical discovery paged to the canonical
> [`bootstrap_leaderboard_top_n`](_GLOSSARY.md#bootstrap-defaults-pe-bootstrap) depth.
> Re-verify by **2026-12-09**. These dates retain the issue's source-pass provenance;
> the documentation implementation made no network requests.

> **Historical Data API v1 `/trades` for market participants (#800/#821).** Last checked: **2026-10-31**
> for the recorded 10/30–10/31 participant and history probes; re-verify by **2026-12-30**.
> The [official user-or-markets trades reference](https://docs.polymarket.com/api-reference/core/get-trades-for-a-user-or-markets)
> documents comma-separated condition ids in `market`, `limit` at most 10,000, offsets
> 0–10,000 (HTTP 400 past the cap), and deeper reads via `start`/`end` time windows.
> `takerOnly` defaulted to true; participant discovery sent `takerOnly=false` to read
> **both maker and taker wallets**. Rows carry `proxyWallet` and `timestamp`; the recorded
> seven-day probe found 102 of 476 heavy non-seed wallets only as makers. This is the public
> Data API, separate from authenticated CLOB trades. Inclusive wire `start=lo&end=hi−1`
> represents each half-open `[lo, hi)` discovery window.
>
> The 10/31 complementary sweep found 67 trades outside the markets' trading-life windows:
> 42 up to 3.7 h after June markets' recorded end/close, and 25 in four markets ending
> 2026-08-05 that were still open and accepting orders at the check, trading through 9/21.
> A market can therefore trade after its end or remain open months later; its end/close
> cannot certify participant coverage. Discovery reads every ranking-scope market over the
> whole interval (`docs/27`). Recorded old-data queries matching more than about 6,000 trades
> from four to six months earlier returned HTTP 500/408 after about 5.5 s; recent windows
> returned 10,000 rows in under 2 s. These are observations, not endpoint latency bounds;
> production-reader completion time for a full-window sweep was not established.
>
> The related 10/31 `/activity` probe still found a 2026-03-26 SELL priced 3.1968021978 in
> `0x1b5f1fc3…`'s public history. The recorded journal also contains invalid outcome mappings
> and exact-decimal parser rejections. Under Forge acquisition 4 (#822), these rows are retained
> as authenticated, non-executable anomalies: drop their resolved market (or the neg-risk event
> for CONVERSION/unknown types), preserve the wallet's healthy history, and count/report unresolved
> anomalies. Frozen acquisition-3-or-earlier exclusions retain the #821 per-cycle reported exception
> (`docs/26`). Other malformed rows still fail the read.
> These dates retain #821's probe provenance; this documentation update made no venue requests.

> **CLOB neg-risk groups (#739/#588), Last checked: 2026-10-05; re-verify by
> 2026-12-04.** The official [long-market schema](https://docs.polymarket.com/api-spec/clob-openapi.yaml)
> exposes boolean `neg_risk` and string `neg_risk_market_id`. The approved #739 source pass records
> these fields on every row of the first [CLOB `/markets` cursor page](https://clob.polymarket.com/markets)
> (1,000 rows), and matching CLOB/Gamma group ids on six live neg-risk markets in four groups.
> Single-market `/markets/{condition_id}` rows also carry these fields: the 2026-10-07 capture
> and 2026-10-08 fetch in [#752](https://github.com/sppburke/prediction-markets/issues/752) cover the open YES holdings.
> Empty group ids become NULL; a neg-risk market without a group id remains ungrouped. The complete
> read-only walk recorded 45 such markets; neither a Gamma event id nor `market_events` substitutes
> for the CLOB group. Provenance: [#739's approved evidence](https://github.com/sppburke/prediction-markets/issues/739),
> `one-go/clob-groups-summary-1005.out` and `one-go/clob-neg-risk-without-group-1005.txt`.
> A separate read-only comparison on 2026-10-06 at 02:58 AM CT found that `/markets` ignores
> `closed=true`: the first and two late pages matched without it, including open markets and group
> ids (`one-go/closed-probe/summary.txt`, #739). The payout walk therefore obtains groups from the
> same all-market cursor traversal; the query parameter is not proof that returned rows are closed.
>
> Polymarket's [negative-risk page](https://docs.polymarket.com/concepts/negative-risk) explains
> conversion between a No position and Yes positions in the event's other outcomes, and augmented
> events whose outcomes can be named later. This is the event-scope basis; ordinary independent
> markets are not grouped by a Gamma event. Page/schema were also read directly for this docs lane
> on 2026-10-06 (Markdown page and OpenAPI `Market` properties); no fresh live-market probe was run.
> The tracked dates below retain the supplied 2026-10-05 source-pass provenance.

> **CLOB market not-found contract (#823).** Last checked: **2026-10-31**; re-verify by
> **2026-12-30**. The [official error-codes page](https://docs.polymarket.com/resources/error-codes),
> read on 10/31 between 2:13 and 2:26 PM CT, documents `GET /markets/{condition_id}` returning
> HTTP 404 `{"error":"market not found"}` when no market exists and HTTP 400
> `{"error":"Invalid market"}` for an invalid condition-id format. Its status override maps an
> error containing `context canceled` to HTTP 400; that is not a terminal no-market answer.
> The approved #823 probe on 10/31 at 2:11–2:13 PM CT returned that 404 for both a fabricated id
> and a real neg-risk group id, and 200 with `neg_risk_market_id` for the group's market.
> A 404 therefore proves only market absence, never group membership. Only the exact terminal
> status/body pairs above record `absent`; cancellation, other statuses, network/timeout failure
> and a response naming another market record nothing and retry. These dates retain the plan's
> evidence provenance. This docs pass also read the official page on 2026-11-01, confirming the
> error/status contract without a live venue probe.

> **Closed prices, closure clocks and minimum shares (#730 Part 1), Last checked:
> 2026-10-03; re-verify by 2026-12-02.** The captured official
> [market details](https://docs.polymarket.com/market-data/market-details) describe `closed`
> as resolved or closed to further trading. The read-only Gamma closed-query probe returned
> `closed=true` and `closedTime` separately from `endDate`; the captured timestamp uses a
> space-separated UTC offset form. Scheduled end is not proof of actual closure. The
> [prices and order books](https://docs.polymarket.com/market-data/prices-order-books) page
> describes historical-price reads; the captured legacy CLOB `/prices-history` probe returned
> historical points after close over a wider range while the final short window was empty.
> This establishes availability for that sampled token, not completeness or a last-minute
> sample guarantee. The paper mark's closure proof and bounded fallback use
> [`closed_mark_lookback_secs`](_GLOSSARY.md); ordinary live retains its existing mark window.
> The [place-orders](https://docs.polymarket.com/trading/place-orders) and
> [error-code](https://docs.polymarket.com/resources/error-codes) pages, together with the book's
> `min_order_size`, confirm the minimum is an order quantity in shares, not collateral.
> These pages and `probe15_prices_history.json` / `probe16_closure_fields.json` were read from
> the supplied 2026-10-03 captures; no new live request was made for this implementation.

> **Short-429 retry budget (#588, #800), Last checked: 2026-10-26; re-verify by
> 2026-12-25.** The [official rate-limit reference](https://docs.polymarket.com/api-reference/rate-limits)
> still describes IP-based Cloudflare throttling on sliding windows, with requests queued
> rather than rejected. It lists legacy `/trades` at 200 requests/10 seconds and v2
> `/activity` at the same limit; it does not separately list legacy `/activity` or promise a
> one-second `Retry-After`. The short-429 policy remains grounded in the reported Forge
> responses (`/activity` pages, #588; participant `/trades` pages on 2026-10-24 and
> 2026-10-25, #800), with unchanged request pacing and a separate bounded retry budget
> (see `_GLOSSARY.md`).

> **Reply completeness (#703), Last checked: 2026-10-13; re-verify by 2026-12-12.** The official
> [activity](https://docs.polymarket.com/api-reference/core/get-user-activity),
> [positions](https://docs.polymarket.com/api-reference/core/get-current-positions-for-a-user),
> [markets](https://docs.polymarket.com/api-reference/markets/list-markets) and
> [prices-history](https://docs.polymarket.com/api-reference/markets/get-prices-history) references document their
> success replies as `200 application/json`. A live HTTP/1.1 `/activity` read on 2026-10-13 (the service's protocol)
> was `Transfer-Encoding: chunked` with no `Content-Length`, through Cloudflare, so a cleanly terminated reply can still
> hold a cut-off document. The shared fetcher retries a success reply that is not one complete JSON document (see
> `polymarket_max_retries` in `_GLOSSARY.md`).

> **SUPERSEDED (2026-08-25, issue #530 re-verification): RTDS DOES carry attributed trades.**
> The 2026-06-03 conclusion below no longer holds for `wss://ws-live-data.polymarket.com`:
> subscribing `{"action":"subscribe","subscriptions":[{"topic":"activity","type":"trades"}]}`
> streams **every platform trade with `proxyWallet`** (the identity axis `latest_ranking`
> ranks), plus `conditionId`, `asset`, `outcome`/`outcomeIndex`, `price`, `size`, `side`,
> `timestamp` (seconds, as a string), `transactionHash`, and profile fields; `fee` is
> optional per trade. No authentication. Measured 2026-08-24: p50 0.80s / p95 1.32s /
> p99 1.41s trade-timestamp→receipt over 6,293 trades; a 14h soak found the stream live
> only ~113/840 minutes on ping-alive sockets (subscription lapses silently — 1,442
> thirty-second silences vs 16 hard disconnects). Read-only experiments on 2026-08-31 (#546)
> showed the failure is connection-local: one of three or four parallel connections stalled
> while the others kept delivering every watched row, re-sending the subscription did not
> revive a stalled connection, a fresh connection delivered its first trade 0.6 s after a
> 187 ms handshake, and the largest activity gap on a healthy connection was 4.775 s. So
> `pe-service` runs `activity_ws_reader_count` independent readers with a
> `activity_ws_normalized_activity_timeout_secs` normalized-row timeout and direct reconnect
> (`_GLOSSARY.md`); the always-on REST poll remains the whole-process backstop. This is an
> **officially listed real-time data endpoint** (`docs.polymarket.com/getting-started/api`,
> "Real-Time Data") **whose activity subscription and payload are published by the
> first-party client** (`github.com/Polymarket/real-time-data-client`, `src/client.ts`:
> `DEFAULT_HOST`, `{"action":"subscribe",…}`, and a 5 s literal `ping` keepalive that
> `pe-service` deliberately does not send — no evidence ties it to delivery), **without
> published completeness, uptime, ordering, continuity, or resume guarantees**: re-check the
> endpoint, subscription shape, and payload keys before each deploy that relies on it
> (`scripts/probe_activity_ws.py`). Continuation-7 paper entries are decided from synchronized
> activity frames without waiting for REST; complete history supplies missed entries and leader
> balances. Admitted frames create no after-the-fact feed audit or incident latch. Durable copy
> ownership prevents matching REST groups from copying again; after restart, one fresh REST read
> must publish a frontier before feed admission resumes
> (see the [frontier and copy-ownership contract](_GLOSSARY.md#continuation-and-commitment-compatibility-588)).
> Re-run the probe and record source verification before the Part 2 deploy; update `Last checked`
> only after that re-verification. Owner: `source-polymarket-public::activity_ws`
> (transport/envelope/constants) and `pe-service::activity_ingest` (readers, liveness,
> fan-in); the service's `trade_parser` normalizes identically to the REST path. The CLOB
> market channel remains wallet-anonymous — the note below stands for THAT feed.
> Last checked: 2026-11-13 (`scripts/probe_activity_ws.py` at 4:20 PM CT for #881, sending
> production's activity subscription: 1,594 `trades` frames in 60 s, no connection error, envelope
> keys `connection_id`, `payload`, `timestamp`, `topic` and `type`, and both sampled payloads
> carrying `asset`, `conditionId`, `outcomeIndex`, `price`, `proxyWallet`, `side`, `size`,
> `timestamp` and `transactionHash`, plus one empty non-JSON frame; 2026-10-08: 2,537 frames in 60 s;
> 2026-10-05: 2,002; 2026-10-04: 2,694 and 1,970, same keys).
> A 45 s payload-key capture on 2026-10-05 at 6:11 AM CT (1,816 payloads; 2,726 on 2026-10-04) found `asset`,
> `conditionId`, `outcome`, `outcomeIndex`, `price`, `proxyWallet`, `side`, `size`, `timestamp` and
> `transactionHash` on every payload (plus display fields, and `fee` on 694) and **no combo flag**:
> frame admission therefore treats feed trades as non-combo; none of the 4 combo BUYs in watched
> wallets' public history for 2026-09-04→10-03 appeared on the feed, and a combo REST
> counterpart contradicts an admitted frame.
>
> **Historical (2026-06-03, issue #282 Phase 2 verification — CLOB channel still true; RTDS part superseded above).**
> `wss://ws-subscriptions-clob.polymarket.com/ws/market` (`last_trade_price` events) does not include the **wallet address**; wallet-level trade identification is impossible from the frame alone.
>
> **Correction (2026-06-09, issue #300 live capture).** A live `last_trade_price` market-channel frame **does** carry `transaction_hash` — verified against 2,581 captured frames (100% present, one unique hash per print, zero collisions). The earlier note that it omits `transaction_hash` is superseded; only the wallet address is absent, so wallet-level identity still requires an on-chain tx lookup, but the print is uniquely keyable. Full frame shape: `{market, asset_id, price, size, side, timestamp, fee_rate_bps, event_type, transaction_hash}` — `market` is the condition_id (authoritative, present on every print). `pe-crypto-shadow` keys `clob_trades` on `transaction_hash` and attributes via `market`.
>
> **Heartbeat contract (2026-06-10, issue #317, `wss-overview`).** The CLOB market **and** user channels require an **application-level** heartbeat: the client sends the text message `PING` every ~10s and the server replies the text `PONG`; the troubleshooting section attributes "connection drops after about 10 seconds" to a missing heartbeat. This is **not** a WS protocol Ping frame — it is a literal text payload. `pe-crypto-shadow` sends `Message::Text("PING")` every `crypto_shadow_clob_ping_interval_secs` (10) and filters the `PONG` reply (case-insensitive — sports channel lowercases it) out of the frame stream. The same page documents dynamic-subscription ops `{"operation":"subscribe"|"unsubscribe"}`; the harness intentionally does not use `unsubscribe` (prune applies at the next reconnect — a filed follow-up). The heartbeat lives only on this overview page, which is why it was missed until #317 (the `market-channel` page, checked 2026-06-09, has no heartbeat section).
>
> **`/activity` indexing latency measured (2026-06-14).** The REST `data-api.polymarket.com/activity` feed (the wallet-attributed FALLBACK source since #530; the activity websocket above is primary) indexes a trade within **~1–4s of its `timestamp`** — proven lower bound p50 1.2s / p95 3.8s / p99 5.2s / max 23s, from 4,655 live trades (the jitter-free lower-bound harness, retired with #842; recorded measurement retained). End-to-end FALLBACK-path copy latency (indexing + the 30s production poll + order placement) ≈ **~20–35s**, so a **1-minute** TTR floor is reliably copyable for near-resolution first-bets. Full methodology + run record: `docs/29-ACTIVITY-LATENCY-MEASUREMENT.md`.
>
> **CLOB `/book` is public/no-auth (2026-06-16, issue #350 WS2 PR-G live re-confirm).** `GET https://clob.polymarket.com/book?token_id=<id>` returns HTTP **200 with no auth header**; a bogus token id returns **404** `{"error":"No orderbook exists for the requested token id"}`. Body shape: `asks`/`bids` are arrays of `{price, size}` where **both fields are strings** (Decimal-safe), plus scalar string meta (`market`, `asset_id`, `tick_size`, `min_order_size`, `last_trade_price`, `timestamp`, `hash`) and `neg_risk` (bool). Asks are returned **high→low price** (best/lowest ask is not at index 0). `crates/service/src/clob_book.rs` parses the ask side only (liquidity capture is buy-only) into `Decimal`, deriving `best_ask` as the minimum price. Re-checked 2026-11-13 (#881): the [OpenAPI](https://docs.polymarket.com/api-spec/clob-openapi.yaml) documents `tick_size` and `min_order_size` as strings and `neg_risk` as a boolean beside the levels, as one snapshot without a documented linearizability guarantee, and `clob_book.rs` now also reads `tick_size` as the walked book's order tick ([rule](_GLOSSARY.md#market-admission-tick)).
>
> **CLOB `/markets?closed=true` does NOT populate `tokens[].winner` on old markets (2026-06-18, issue #369 PR1 live reconciliation).** Response: `{count, limit, next_cursor, data:[…]}`; each market carries snake_case `condition_id`, `closed`, `end_date_iso`, and `tokens:[{outcome, price, token_id, winner}]`; `next_cursor` terminator is `LTE=`. **Gotcha:** for old markets (≈2022–2023) the resolved winner is reflected only in the terminal token `price` (~1.0 winner / ~0.0 loser) — `tokens[].winner` is `false` on **every** token, so `clob.rs::winner_index` reports the market as voided. Measured against `source='polygon'` over 848,098 traded markets: 0 winner *contradictions* (99.976% agreement) but 202 CLOB-null-vs-polygon-winner, **all** in 2022–2023; by 2024 winner-flag coverage is complete (2024 0/11,674, 2025 2/125,388, 2026 10/709,318 null). Benign for issue #369 because the 1.19M `source='polygon'` rows are kept; CLOB only needs correctness for new markets. Also confirmed: 0 traded multi-outcome (>2-token) markets, so the positional `winner_index`↔`outcome_id` mapping risk is empirically binary-only.

### Forge forward activity window lookup (#747)

Last checked: **2026-10-07**. Re-verify by: **2026-12-06**.
The [official user activity reference](https://docs.polymarket.com/api-reference/core/get-user-activity)
supports ASC/DESC ordering, bounded timestamps, `limit=1`, and offsets through 5,000.
The collection lookup is exactly
`/activity?user=W&type=TRADE%2CSPLIT%2CMERGE%2CREDEEM%2CCONVERSION&limit=1&offset=4999&sortDirection=ASC&start=lo+1&end=E`:
`lo` is exclusive, so its wire start is `lo + 1`. Empty means read through `E`; otherwise its
row's second `b` places the descending window end at `b − 1`, or `b` when `b − 1 ≤ lo`.
Only the descending pages supply receipt evidence; the lookup has no completeness authority.

Five separately captured live checks on 2026-10-07 (10:34 AM, 12:22 PM, 1:05 PM, 1:48 PM and
2:07 PM CT) agree. For wallet `0x7e531479cc3da5f014c891de002ca6fcdf94a456`, ASC offset 4,999/limit 1
returned `b=1786327777`; DESC pages with wire `start=1`, `end=1786327776`, limit 500 and offsets
0 through 4,500 returned nine full pages plus 499 rows: exactly 4,999. The final capture used
`E=1791381404` and the same parameters (with explicit `sortBy=TIMESTAMP` on its boundary/pages);
a lookup with `start=1791377804&end=1791381404` was empty. The second checked wallet,
`0x9f47f1fcb1701bf9eaf31236ad39875e5d60af93`, returned `b=1721617075` with wire start 1.
Reproduce the exact lookup and paginate DESC through `b − 1` before deploying a changed venue
contract; timestamp ties can place fewer rows in a window, and a saturated terminal second remains
incomplete. These captures verify boundary sizing, not immutability of later historical responses.

### Activity listing a transaction's fills twice (#747)

Last checked: **2026-10-07**. Re-verify by: **2026-12-06**.
`/activity` and `/trades?takerOnly=false` sometimes list every fill of a transaction a second
time, identical except that the copy's `timestamp` is 1–8 s later. A live re-read on 2026-10-07 of
all 299 wallets generation 9 excluded for mixed timestamps found 338 such groups, all `TRADE`, each
with exactly two times, and in every one the later rows equal the earlier rows as a multiset of
(size, price, `usdcSize`). Polygonscan for four of them in three transactions (`0x0493b71e…6836`,
`0xbb900f69…0687` and `0x6cd07ac3…63c8`) shows the block time equal to the earlier listing; the
1+1 and 2+2 groups' fills transferred once each, and the 6+6 group's displayed transfers match its
earlier listing (the page did not display every transfer row). Raw RPC receipts were not obtainable
from the checking networks. `aggregate_activity_rows` therefore treats a group whose later times exactly repeat its
earliest time's rows as that earliest listing and still refuses any other mixed-time group.

> **Incremental bootstrap acquisition (#648), Last checked: 2026-09-17;
> re-verify by 2026-11-16.** Re-read the [official activity reference](https://docs.polymarket.com/api-reference/core/get-user-activity):
> positive wire start is required for full DESC history, and bounded windows retain stable offset
> pagination. The [freshness reference](https://docs.polymarket.com/api-reference/service/get-data-freshness)
> describes service freshness, not immutable historical buckets. Incremental generations certify their
> observed windows; selected full replacement reconciles older revisions. No live-wallet completeness
> or production performance measurement was performed for this source check.
>
> Re-read SQLite's [WAL documentation](https://www.sqlite.org/wal.html) and
> [record format](https://www.sqlite.org/fileformat2.html#record_format) for the carry-write gate:
> automatic checkpoints recycle WAL, readers can prevent checkpoint completion, large transactions
> can exceed the checkpoint threshold, and integer encodings have width boundaries. Measure effective
> pragmas on the actual writer; `open_existing_rw` does not inherit `WalletCache` connection tuning.
> See the #648 measurement/handoff procedure in `26-DATA-REFRESH-AND-REOPTIMIZATION-RUNBOOK.md`.

> **Service bracket full-history repair (#641), Last checked: 2026-09-16;
> re-verify by 2026-11-15.** Implementation-time review of the
> [official activity reference](https://docs.polymarket.com/api-reference/core/get-user-activity)
> reconfirmed the positive-start requirement for full history on descending `/activity` reads.
> The service's direct boot bracket requests exclusive `Some(0)`, translated by the existing reader
> to wire `start=1`, on all three walks; every runtime bracket makes one such full baseline read,
> then three stability reads from the baseline's fixed end minus `REENTRY_HISTORY_OVERLAP_SECS`,
> as defined by the [Copy-entry gate](_GLOSSARY.md#copy-entry-gate-first-ever-buy-entry-issues-290-339).
> Each walk retains its sampled end and the existing split pagination.
> Omitted/zero wire start selects the documented recent default window. This is
> a documentation contract check, not a measurement of production-wallet exposure or of the
> exact live default-window boundary. The existing reader and its other callers are unchanged.

> **Schema-one bootstrap history contract (#608), Last checked: 2026-09-12;
> re-verify by 2026-11-11.** The [official activity reference](https://docs.polymarket.com/api-reference/core/get-user-activity)
> confirms that omitted/zero `start` on DESC reads uses the most recent roughly
> three years; positive `start=1` reaches full history. Each request retains its
> bounded `end`. Stable DESC offset ordering is documented, page size is capped
> at 500, and offsets above 5,000 return 400. Bootstrap therefore completes every
> boundary second before stepping below it, using inclusive `start`/`end` as
> recorded by the reconciliation check below. A full terminal single-second
> page is incomplete, never a success. The #608/#609 walk freezes
> `hi = now - ACTIVITY_SETTLE_LAG_SECS` and acquires complete forward windows
> above a durable frontier. A legacy anchor re-covers the cached maximum second.
> Requested coverage excludes inherited gaps below that anchor and rows first
> visible after their crossing request; the source promises no immutable bucket
> closure. The settled discipline and accepted schema-one retention limits are
> specified in `docs/26`. Re-read the official reference on 2026-09-12 for this
> implementation; no fresh live-wallet completeness claim is made.

> **Data-API reconciliation contract re-verified live (2026-09-03, issues #544/#555/#557).**
> `/activity` accepts one comma-separated `type` parameter: the production request
> `TRADE,SPLIT,MERGE,REDEEM,CONVERSION` returned mixed position-changing activity in one response.
> Its documented maximum offset is 5,000. `/positions` accepts `limit=500`, maximum offset
> 10,000, and the deterministic `sizeThreshold=0&sortBy=TOKENS&sortDirection=ASC` request used by
> the reconciliation reader. Explicit `redeemable=false` and `redeemable=true` walks are disjoint
> partitions and must both complete; no omitted-filter inference substitutes for either partition.
> A live #557 incident-wallet check observed `/positions` `size` at four decimal places
> (`34.0795`), while the same wallet's incident `/activity?type=REDEEM` `size` carried five decimal places.
> Across the seven incident anchors, position balances carried at most four decimal places. This is
> an observed source precision, not a parser rounding rule: the reader retains the exact lexical
> decimal, and the canonical REDEEM residual bound and rationale live in `docs/_GLOSSARY.md`.
> Captured URLs, fetch times, byte lengths, and SHA-256 hashes are recorded in the issue-#544
> fixture `MANIFEST.json`. **`/activity` `start` is INCLUSIVE (2026-09-01, #544 activation
> rehearsal):** a request with `start=S` returns rows whose `timestamp` equals `S`, proven live
> when a saturated-window split re-received boundary-second rows. The reconciliation reader keeps
> its exclusive `(start, end]` window contract internally and puts `start + 1` on the wire
> (`crates/source-polymarket-public/src/reconciliation.rs`); `end` remains inclusive as observed.
> **`/activity` REDEEM rows may omit the outcome (2026-09-01, #544 activation rehearsal + 79-wallet
> sweep):** some redemptions carry `outcomeIndex: 999` with an empty `outcome` label, empty `side`,
> and empty `asset` — 191 of 299,175 rows across 17 of 79 live watchlist wallets, every one
> winner-priced (`usdcSize == size`). Combo ("A AND B") redemptions use the same sentinel with a
> zero-padded composite condition id. Batch redemption transactions carry sibling REDEEM legs for
> other markets, so the sentinel row is the complete record for its condition. Zero-size REDEEM legs
> and `outcomeIndex: 999` sentinel rows do not identify the burn scope: the venue's redemption call
> accepts arbitrary index sets, and the public feed carries no calldata. Combo rows stay raw-only;
> ordinary rows with unknowable burn scope never infer a ledger effect. Known-condition
> `RequiresAnchor` redemptions reaching ordinary routing now record `raw_only` and leave that
> condition's balances unchanged until the next successful anchor. Outcome restamp twins and the
> retained late/covered/non-twin exceptions follow the canonical
> [causal re-anchor rule](_GLOSSARY.md#causal-re-anchor-and-rehearsal-rules-557). **On
> multi-outcome markets, one asset id can appear with two different `outcomeIndex` values:** for wallet `0x180e62e6…` and condition `0xd21e5817…`, four rows carry
> index 1 and three carry index 0. Activity `outcomeIndex` is therefore not a reliable identity on
> those markets, and the bracket defers such wallets. The `/positions` endpoint, walked through both
> `redeemable` partitions with `sizeThreshold=0&includeArchived=true`, reports the wallet's true
> current balances and is the authority for absolute balances at an anchor (issue #555).

> **Historical Data API v2 captured official contracts (2026-09-10, issue #588).** The
> [account activity feed](https://docs.polymarket.com/api-reference/feeds/list-account-activity)
> uses keyset pagination on `(block_timestamp, sequence_id)`.
> [Data freshness](https://docs.polymarket.com/api-reference/service/get-data-freshness)
> is served from a background-refreshed snapshot; `computed_at` and `age_seconds` expose the
> snapshot's age, and the endpoint returns `503` before its first refresh. The
> [migration guide](https://docs.polymarket.com/api-reference/data-api/migrating-from-v1)
> said the original routes remained available at that time; the retirement verified above
> supersedes that availability claim. This Data API migration is unrelated to CLOB V2.
> Neither the activity nor freshness page establishes immutable bucket closure or two-second
> execution. The service then retained its v1 `/activity` interface; current pe-service reads use
> the [canonical v2 contract](_GLOSSARY.md#data-api-v2-contract-pe-service-phase-1). Captured pages:
> `/home/sean/reports/issue-588-plan-2026-09-10/review/{list-account-activity,get-data-freshness,migrating-from-v1}.md`.

> **Gamma `/markets?clob_token_ids=` is the asset identity authority (Last checked: 2026-10-09; issue #555 addendum, live probes 2026-09-02).** The venue's activity feed mis-stamps individual rows: on wallet `0x0857…` / market `0xba9968…` six TRADE rows carried asset `9361629…` as `outcomeIndex 0` ("Yes") and one row carried the same asset as `outcomeIndex 1` while still labeled "Yes". Gamma resolves the token unambiguously (`clobTokenIds[0]` = that asset on a binary market), so a token's `(conditionId, outcome index)` comes from the market's `clobTokenIds` array position, never from activity rows alone. Query form: repeat-key `clob_token_ids=A&clob_token_ids=B…` (comma-joined ids are a validation error, `{"type":"validation error","error":"invalid clob token ids"}`); the plain query returned nothing for the sampled closed tokens and `&closed=true` returned their markets, so the open variant is tried first and the closed variant for leftovers. Gamma carries no combo classification: `Ordinary|Combo` stays activity-derived and must be unanimous per asset. When the wallet has SPLIT/MERGE activity naming a condition, its outcome tokens are discovered through repeat-key `/markets?condition_ids=` pages, with an open lookup first and a closed lookup for unresolved conditions. SPLIT/MERGE combo flags must be unanimous per condition; disagreement leaves it unresolved. These pages are recorded and verified through the same resolver, combined-page conflict checks, durable rejection markers, and provenance as token lookups; cached identities cannot bypass fresh discovery evidence, and discovery cannot overwrite an activity-derived mapping. Completed condition discoveries, including empty results, are remembered once per resolver process lifetime and reuse token-cache identities and original provenance subject to later rejections, so bracket stability reads make no further condition requests or page recordings. A position-only asset whose market has no wallet activity is deferred, not guessed. Every fetched metadata page is recorded through the source log before its identities are used, and accepted discovery provenance joins the bracket proof's `metadata_reads`. The [official list-markets contract](https://docs.polymarket.com/api-reference/markets/list-markets) documents `condition_ids` (checked 2026-10-09).

> **Gamma `/markets?condition_ids=` + CLOB `/markets?closed=true` — UA blocklist & repeat-key batching (2026-06-20, issue #382 Phase-0 live probe `scripts/probe_gamma_ua.py`).** The `&closed=true` 403 is triggered by the literal `Python-urllib/*` default User-Agent (an anti-bot blocklist), **not** by a missing browser UA: both endpoints return **200** for a headerless request (a bare `reqwest::Client` = the shipped Rust clients), an empty UA, a product UA (`prediction-edge/1.0`), and a browser UA — and **403 only** for `Python-urllib/3.11`. The shipped UA-less clients therefore do not 403, but this transport health did not prevent the 2026-06-24 through 2026-08-21 persisted-terminator cursor wedge from stopping repeat resolution ingestion. Repeat-key batching (`?condition_ids=A&condition_ids=B…&limit=500`) works for **both** the plain (open) and `&closed=true` Gamma variants — 50/50 and 100/100 returned, demux-by-`conditionId` clean, no cross-market leak; comma-separated joining returns 0 (repeat-key mandatory); observed batch cap ≥ 100 (kept at `gamma_batch_size`=50). This supersedes the stale `crates/bootstrap/src/gamma.rs:5-6` "batching fails silently" claim for the repeat-key form.

| Link | Last checked | Re-verify by |
|---|---|---|
| https://docs.polymarket.com/developers/CLOB/websocket/wss-overview | 2026-06-10 | 2026-08-09 |
| https://docs.polymarket.com/ | 2026-05-02 | 2026-07-01 |
| https://docs.polymarket.com/llms.txt | — | — |
| https://docs.polymarket.com/market-data/market-details | 2026-11-13 | 2027-01-12 |
| https://docs.polymarket.com/market-data/prices-order-books | 2026-10-03 | 2026-12-02 |
| https://docs.polymarket.com/trading/place-orders | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/resources/error-codes | 2026-11-13 | 2027-01-12 |
| https://docs.polymarket.com/api-reference/rate-limits | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/market-data/websocket/overview | 2026-05-02 | 2026-07-01 |
| https://docs.polymarket.com/market-data/websocket/market-channel | 2026-06-09 | 2026-09-01 |
| https://docs.polymarket.com/market-data/websocket/user-channel | 2026-06-03 | 2026-09-01 |
| https://docs.polymarket.com/market-data/websocket/sports | — | — |
| https://docs.polymarket.com/market-data/realtime-data.md (RTDS guide) | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/v2-migration | 2026-10-26 | 2026-12-25 |
| https://docs.polymarket.com/trading/overview | 2026-07-17 | 2026-09-15 |
| https://docs.polymarket.com/trading/orders/create | 2026-08-11 | 2026-10-10 |
| https://docs.polymarket.com/trading/fees.md | 2026-12-08 | 2027-02-06 |
| https://docs.polymarket.com/programs/builders/fees.md | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/trading/deposit-wallets | 2026-07-17 | 2026-09-15 |
| https://docs.polymarket.com/trading/wallets-auth | 2026-10-27 | 2026-12-26 |
| https://docs.polymarket.com/resources/onchain-position-data | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/trading/positions/manage | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/trading/clients/l2 | 2026-07-17 | 2026-09-15 |
| https://docs.polymarket.com/concepts/order-lifecycle | — | — |
| https://docs.polymarket.com/api-reference/authentication | 2026-07-17 | 2026-09-15 |
| https://docs.polymarket.com/api-reference/geoblock | 2026-07-20 | 2026-09-18 |
| https://docs.polymarket.com/api-reference/introduction | 2026-05-02 | 2026-07-01 |
| https://docs.polymarket.com/polymarket-101 | 2026-05-02 | 2026-07-01 |
| https://docs.polymarket.com/trading/bridge/deposit | 2026-05-02 | 2026-07-01 |
| https://docs.polymarket.com/trading/bridge/supported-assets | — | — |
| https://docs.polymarket.com/trading/bridge/status | — | — |
| https://docs.polymarket.com/resources/contracts | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/migrate/polymarket-v2/overview | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/migrate/polymarket-v2/api-integrations | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/migrate/polymarket-v2/contract-integrations | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/api-reference/relayer/submit-a-transaction | 2026-10-26 | 2026-12-25 |
| https://docs.polymarket.com/api-reference/relayer/get-relayer-address-and-nonce | 2026-10-26 | 2026-12-25 |
| https://docs.polymarket.com/api-reference/relayer/get-a-transaction-by-id | 2026-10-26 | 2026-12-25 |
| https://docs.polymarket.com/programs/taker-rebates | 2026-10-26 | 2026-12-25 |
| https://docs.polymarket.com/api-reference/core/get-trader-leaderboard-rankings (v1 route retired, HTTP 410) | 2026-11-02 | 2027-01-01 |
| https://docs.polymarket.com/api-reference/core/get-trades-for-a-user-or-markets (v1 route retired, HTTP 410) | 2026-11-02 | 2027-01-01 |
| https://docs.polymarket.com/api-reference/core/get-user-activity (v1 route retired, HTTP 410; historical `TAKER_REBATE` check above) | 2026-11-02 | 2027-01-01 |
| https://docs.polymarket.com/api-reference/data-api/overview.md (linked by the v1 HTTP 410 body) | 2026-12-07 | 2027-02-05 |
| https://docs.polymarket.com/migrate/data-api-v1-to-v2.md | 2026-11-02 | 2027-01-01 |
| https://data-api.polymarket.com/v2/openapi.json (official spec; `Activity.is_combo` marks combo trades and is omitted from non-combo rows) | 2026-12-12 | 2027-02-10 |
| https://data-api.polymarket.com/v2/activity (bootstrap ASC cursor contract above) | 2026-12-17 | 2027-02-15 |
| https://data-api.polymarket.com/v2/positions | 2026-11-02 | 2027-01-01 |
| https://data-api.polymarket.com/v2/trades (condition-feed participant contract above) | 2026-11-03 | 2027-01-02 |
| https://docs.polymarket.com/api-reference/feeds/list-account-activity.md (v2 wallet activity; merged account history) | 2026-12-17 | 2027-02-15 |
| https://docs.polymarket.com/api-reference/service/get-data-freshness | 2026-09-10 | 2026-11-09 |
| https://docs.polymarket.com/api-reference/data-api/migrating-from-v1 (historical capture; availability claim superseded above) | 2026-09-10 | 2026-11-09 |
| https://clob.polymarket.com/markets?closed=true | 2026-10-09 | 2026-12-08 |
| https://docs.polymarket.com/api-reference/markets/list-markets | 2026-10-13 | 2026-12-12 |
| https://docs.polymarket.com/api-reference/events/list-events | 2026-07-28 | 2026-09-26 |
| https://docs.polymarket.com/api-reference/markets/get-market-by-id | 2026-09-27 | 2026-11-26 |
| https://docs.polymarket.com/api-reference/markets/get-clob-market-info | 2026-09-27 | 2026-11-26 |
| https://docs.polymarket.com/api-reference/market-data/get-order-book | 2026-09-27 | 2026-11-26 |
| https://docs.polymarket.com/api-reference/trade/get-user-orders | 2026-07-17 | 2026-09-15 |
| https://docs.polymarket.com/api-reference/trade/get-trades | 2026-07-17 | 2026-09-15 |
| https://docs.polymarket.com/api-reference/core/get-current-positions-for-a-user (v1 route retired, HTTP 410) | 2026-11-02 | 2027-01-01 |
| https://docs.polymarket.com/concepts/resolution | 2026-09-01 | 2026-10-31 |
| https://docs.polygon.technology/pos/reference/rpc-endpoints | 2026-09-05 | 2026-12-04 |
| https://docs.polygon.technology/pos/concepts/finality/finality | 2026-09-05 | 2026-12-04 |
| https://polygon.publicnode.com (`eth_chainId`, `eth_getTransactionReceipt`, `eth_getBlockByNumber`) | 2026-09-05 | 2026-12-04 |
| https://docs.polymarket.com/api-reference/tags/get-tag-by-id | 2026-07-18 | 2026-09-16 |
| https://clob.polymarket.com/markets/{condition_id} | 2026-11-13 | 2027-01-12 |
| https://clob.polymarket.com/clob-markets/{condition_id} (compact `mts`, `mos`, `nr`) | 2026-11-13 | 2027-01-12 |
| https://clob.polymarket.com/markets (`neg_risk`, `neg_risk_market_id`) | 2026-10-05 | 2026-12-04 |
| https://docs.polymarket.com/api-spec/clob-openapi.yaml (`Market` neg-risk fields) | 2026-10-05 | 2026-12-04 |
| https://docs.polymarket.com/api-spec/clob-openapi.yaml (`BalanceAllowanceResponse`, `/balance-allowance/update`) | 2026-10-27 | 2026-12-26 |
| https://docs.polymarket.com/api-spec/clob-openapi.yaml (`/book` `tick_size`, `min_order_size`, `neg_risk`) | 2026-11-13 | 2027-01-12 |
| https://docs.polymarket.com/concepts/negative-risk | 2026-10-05 | 2026-12-04 |
| https://clob.polymarket.com/book?token_id={tokenId} | 2026-11-13 | 2027-01-12 |
| https://clob.polymarket.com/prices-history?market={tokenId} | 2026-09-01 | 2026-10-31 |
| https://clob.polymarket.com/prices-history?market={tokenId}&startTs={start}&endTs={cutoff}&fidelity=1 | 2026-09-18 | 2026-11-17 |
| https://docs.polymarket.com/api-reference/markets/get-prices-history | 2026-10-13 | 2026-12-12 |
| https://gamma-api.polymarket.com/markets?condition_ids={id}&include_tag=true | 2026-11-08 | 2027-01-07 |
| https://docs.polymarket.com/api-spec/gamma-openapi.yaml (`Market.events`, `Event.series`, `Series.recurrence`, `Series.slug`) | 2026-11-08 | 2027-01-07 |
| https://gamma-api.polymarket.com/series?exclude_events=true&limit=50&offset={k} (discover additions to the covered set) | 2026-11-08 | 2027-01-07 |
| https://gamma-api.polymarket.com/series/{id} (read each covered series by id; verify its slug and recurrence for discovery and ranking) | 2026-11-08 | 2027-01-07 |
| https://gamma-api.polymarket.com/events/keyset?series_id={id}&end_date_min={iso}&limit=50&after_cursor={cursor} (documented in gamma-openapi.yaml; pages above 50 are gzip-only) | 2026-12-08 | 2027-02-06 |
| https://docs.polymarket.com/api-reference/events/list-events-keyset-pagination.md | 2026-12-07 | 2027-02-05 |
| https://gamma-api.polymarket.com/markets?clob_token_ids={token}&closed=true | 2026-09-02 | 2026-11-01 |
| https://docs.polymarket.com/developers/clob/markets | 2026-05-12 | 2026-07-11 |
| https://raw.githubusercontent.com/Polymarket/agent-skills/91ee44ae113e958affd20cd505c6e9d9d6100e0b/websocket.md (`tick_size_change` trigger) | 2026-11-13 | 2027-01-12 |
| https://raw.githubusercontent.com/Polymarket/clob-client-v2/a60f223e38fefbf4779a35ff7a7c524aba2cd229/src/client.ts (tick cache from compact `mts`) | 2026-11-13 | 2027-01-12 |
| https://raw.githubusercontent.com/Polymarket/ts-sdk/3f0d9b85532d745b513596f4715aa49647acea1d/packages/client/src/actions/orders/market.ts (market-order tick from the walked `/book`) | 2026-11-13 | 2027-01-12 |

## Public sources

- **Tick refinement propagation (#881). Last checked: 2026-11-13; re-verify by 2027-01-12.**
  Polymarket refines a trading market's minimum tick from `0.01` to `0.001`; the official
  [websocket guide](https://raw.githubusercontent.com/Polymarket/agent-skills/91ee44ae113e958affd20cd505c6e9d9d6100e0b/websocket.md)
  (fetched 18:50:19 UTC) gives the trigger as "Price hits >0.96 or <0.04". On 2026-11-13,
  18:46:42-19:16 UTC, 452 public GETs sampled two BTC 15-minute markets
  (`btc-updown-15m-1794595500`, `btc-updown-15m-1794596400`) about every 15 s. Compact
  `/clob-markets/{condition_id}` showed `0.001` first (18:56:08 and 19:14:14 UTC); the books followed
  19-50 s later; long `/markets/{condition_id}` followed 12 s and 74 s after compact and, in the
  first market, returned `0.01` again for about 15 s; Gamma (`/markets?slug=`) followed 9 s after
  compact in the first market and still returned `0.01` 118 s after compact in the second
  (`Cache-Control: public, max-age=300`, `Age: 221`). Minimum size stayed 5 everywhere and no book
  returned to `0.01`. These are sampled observations, not a venue guarantee. Ticks must divide an
  order's price ([market details](https://docs.polymarket.com/market-data/market-details), fetched
  18:47:51 UTC); a violation is HTTP 400 "Price ({price}) breaks minimum tick size rule: {tick}"
  ([error codes](https://docs.polymarket.com/resources/error-codes), fetched 18:47:50 UTC). The
  official V2 clients cache compact `mts`
  ([TypeScript](https://raw.githubusercontent.com/Polymarket/clob-client-v2/a60f223e38fefbf4779a35ff7a7c524aba2cd229/src/client.ts));
  the unified TypeScript SDK takes a market order's tick from the `/book` response it walks
  ([`market.ts`](https://raw.githubusercontent.com/Polymarket/ts-sdk/3f0d9b85532d745b513596f4715aa49647acea1d/packages/client/src/actions/orders/market.ts));
  none compares sources. pe-service's rule is in the [glossary](_GLOSSARY.md#market-admission-tick).
- **Series listing and covered set. Last checked: 2026-11-08; re-verify by 2027-01-07.**
  The official [listing](https://docs.polymarket.com/api-reference/series/list-series) and
  [by-id](https://docs.polymarket.com/api-reference/series/get-series-by-id) references expose
  series ids, slugs and recurrences. The approved 11/3 source pass's paged listing returned
  the ten `15m` series then covered. Listings can omit series: a 10/28 sweep omitted the two
  `zec` series, whose by-id reads succeeded. Discovery therefore unions the covered set with
  every listed series of the configured recurrences, reading covered series by id and additions
  back to the coverage start. Schema-two ranking reads that explicit covered set by id; it
  has no configured series pin. A missing, renamed or changed-recurrence covered series fails
  temporarily rather than shrinking scope. The one policy exception is gate F's slug rule (#871,
  [`ranker_market_scope`](_GLOSSARY.md#ranker-market-scope)): a series whose slug starts with
  `polyv2` or is unusable (the OpenAPI declares `Series.slug` nullable) is excluded and recorded,
  and each kept series' keyset events must embed a passing slug in their first series.
  Recurrences and coverage are canonical in
  [_GLOSSARY.md](_GLOSSARY.md#bootstrap-defaults-pe-bootstrap).
  The recorded 10/28 fee reads across the 18 `15m`/`5m` series found `feeType` `crypto_fees_v2`
  with `feeSchedule` `{"exponent":1,"rate":0.07,"takerOnly":true,"rebateRate":0.2}`, equal to
  pass 2's taker rate. Re-capture every series and its fees before widening to `15m,5m`.
  This docs pass re-read the official references; the catalog observations retain the approved
  source pass's provenance.

| Link | Last checked | Re-verify by |
|---|---|---|
| https://polygon.technology/ | 2026-05-07 | 2026-08-05 |
| https://www.weather.gov/ | — | — |
| https://aviationweather.gov/data/api/ | — | — |
| https://rapidrefresh.noaa.gov/hrrr/ | — | — |
| https://vlab.noaa.gov/web/mdl/nbm | — | — |
| https://earthquake.usgs.gov/earthquakes/feed/ | — | — |
| https://www.nhc.noaa.gov/ | — | — |
| https://firms.modaps.eosdis.nasa.gov/ | — | — |
| https://www.bls.gov/ | — | — |
| https://www.bea.gov/ | — | — |
| https://www.census.gov/ | — | — |
| https://www.federalreserve.gov/ | — | — |
| https://home.treasury.gov/ | — | — |
| https://www.sec.gov/edgar | — | — |

## Rust implementation references

| Link | Last checked | Re-verify by |
|---|---|---|
| https://doc.rust-lang.org/edition-guide/rust-2024/index.html | — | — |
| https://blog.rust-lang.org/2026/04/16/Rust-1.95.0/ | 2026-05-02 | 2026-11-02 |
| https://tokio.rs/ | — | — |
| https://docs.rs/tokio | — | — |
| https://docs.rs/axum/latest/axum/ | — | — |
| https://opentelemetry.io/docs/languages/rust/ | — | — |
| https://docs.rs/tracing-opentelemetry | — | — |
| https://docs.pola.rs/api/rust/dev/polars/ | — | — |
| https://docs.pola.rs/user-guide/concepts/streaming/ | — | — |
| https://datafusion.apache.org/ | — | — |
| https://huggingface.github.io/candle/ | — | — |
| https://burn.dev/ | — | — |
| https://onnxruntime.ai/docs/ | — | — |
| https://docs.rs/ort | — | — |
| https://rust-ml.github.io/linfa/ | — | — |
| https://docs.rs/serde | — | — |
| https://docs.rs/simd-json | — | — |
| https://docs.rs/rust_decimal/latest/rust_decimal/ | — | — |
| https://docs.rs/async-nats/latest/async_nats/jetstream/index.html | — | — |
| https://docs.nats.io/nats-concepts/jetstream | — | — |
| https://docs.rs/loom/latest/loom/ | — | — |
| https://docs.rs/shuttle/latest/shuttle/ | — | — |

## AWS / CI references

| Link | Last checked | Re-verify by |
|---|---|---|
| https://docs.github.com/en/actions/deployment/security-hardening-your-deployments/configuring-openid-connect-in-amazon-web-services | — | — |
| https://docs.aws.amazon.com/AmazonECS/latest/developerguide/Welcome.html | 2026-05-07 | 2026-08-05 |
| https://docs.aws.amazon.com/AmazonECR/latest/userguide/what-is-ecr.html | 2026-05-07 | 2026-08-05 |
| https://docs.aws.amazon.com/secretsmanager/latest/userguide/intro.html | 2026-05-07 | 2026-08-05 |

## Research-only references

Treat as research inspiration; not a production decision input unless an authorized, replayable export/API is reviewed.

| Link | Last checked | Re-verify by |
|---|---|---|
| https://crowdintel.xyz/network | 2026-05-02 | 2026-07-01 |
| https://crowdintel.xyz/methodology | 2026-05-02 | 2026-07-01 |
| https://crowdintel.xyz/docs/copy-trading-polymarket | 2026-05-02 | 2026-07-01 |
| https://crowdintel.xyz/docs | 2026-05-02 | 2026-07-01 |

## Last research pass

- 2026-12-07 CT (#910): re-read the Protocol V2 migration, position, contract, order, and fee
  references above. The sampled Gamma and CLOB market and book responses agreed on V2 identity.
  The closed sample preserved the IDs and its winner flags agreed with a pinned payout read.
  Pinned Polygon evidence confirmed the ExchangeV3 signing domain and typed order hash, the
  shared fill event layout, and the Router redemption event. The
  [fixture manifest](../crates/venue-polymarket/tests/fixtures/protocol_v2/captures.json) maps the
  public response files to their UTC capture times and digests. See the
  [live BUY routes](_GLOSSARY.md#polymarket-live-buy-routes) and
  [D3 pre-arm checks](35-PE-SERVICE-DEPLOY-RUNBOOK.md#d3_v2_prearm).

- 2026-11-12 (Gamma page size, #877): Gamma now refuses `/events` and `/events/keyset` pages whose `limit`
  is above 50 unless the request sends `Accept-Encoding: gzip`: `HTTP 406 {"error":"gzip_required","hint":"send the
  header Accept-Encoding: gzip. /events and /events/keyset pages with limit above 50 are served compressed only."}`.
  Probes about 09:50 CT from the development box and Forge: keyset `limit=100` 406, the same with gzip 200, `limit=50`
  200; `/events?limit=100` 406; `/events` at the default size and `/markets?limit=500` 200. The ranker had walked
  every scope series at `limit=100` until 04:04 CT that day. pe-bootstrap pages both endpoints at 50, because the
  workspace HTTP client does not negotiate gzip.

- 2026-11-23 (ranker event slugs, #892): the official
  [keyset reference](https://docs.polymarket.com/api-reference/events/list-events-keyset-pagination), read 2026-11-23,
  types each event's `id` as a string and `slug` as a nullable string, with `series[]` (`id`, `slug`, `recurrence`) and
  `markets[].conditionId`; it says nothing about test events. Gamma's listing of production series 12518
  `zec-up-or-down-15m` (2026-11-23 15:00–15:03Z, end ≥ 2026-05-26) held 14,425 events, 3,736 of them with their own
  slug `polyv2zec-updown-15m-<ts>` (ending 2026-10-13 21:45Z – 2026-11-21 19:30Z) and the production series embedded,
  so the series rule kept them; the other 12 series with events held none, and all 141,476 events walked carried a
  non-blank slug and one market. The prefix stays an inference from this census, not a venue guarantee. Evidence:
  `/mnt/data/pm-study/v26-testevents-1123/census-20261123/`.

- 2026-11-08 (ranker scope, #871): re-read the official `gamma-openapi.yaml` (`Series.slug`
  `type: string, nullable: true`) and re-ran the full `/series?exclude_events=true` listing
  (06:01–06:02Z: 52 pages, 2,582 series, every slug a non-blank string; 38 `polyv2` slugs, 10 of
  them `15m`; 20 `15m` series = ten production + ten soak). `/series/13011` named
  `polyv2-soak-xrp-up-or-down-15m`; `/events/keyset` for soak series 13011 and 13005 held 0 events.
  Every production series' whole keyset chain from the ranker's floor (2026-05-11T00:00Z,
  06:19:53–06:46:40Z: 1,336 pages, 133,408 events) embedded the walked id, recurrence `15m` and the
  catalog slug in each event's first series: no event lacked a usable slug. Raw replies, the census
  and the walk are in `/mnt/data/pm-815-limits-evidence/polyv2-ranker-20261108/`.
- 2026-11-08 (test-series exclusion, #869): the official Gamma OpenAPI declares `Series.slug` a
  nullable string. Admission-shaped `/markets?condition_ids=…&include_tag=true` replies carry
  `events[0].series[0]` as `{id, slug, title, recurrence}`: the open soak market
  `0x01bea569…000000` (00:16Z) named `polyv2-soak-xrp-up-or-down-15m` (id 13011, "PolyV2 Soak —
  XRP Up or Down 15m", `15m`) and omitted `negRisk`, which admission requires, as did a closed soak
  reply; an open production BTC market (06:02Z) named `btc-up-or-down-15m` (id 10192) with
  `negRisk` present. The full `/series?exclude_events=true` listing (2026-11-07 23:40Z, re-run
  2026-11-08 06:02Z) held 2,582 series, every slug a non-blank string. 20 recur `15m`: ten
  production `{bnb,btc,doge,eth,gold,hype,silver,sol,xrp,zec}-up-or-down-15m` and ten
  `polyv2-soak-…-up-or-down-15m`. Exactly 38 slugs start with `polyv2` (35 "PolyV2 Soak — …" and
  three daily "PolyV2 … Canary": `polyv2-nba`, `polyv2-weather`, `polyv2bkbsl`), and no other slug
  contains it; six other test-looking names (`testsetset`, `testtest`, `testtesttest`,
  `testtesttesttest`, `mustafa-test`, `gaytest`) do not recur every 15 minutes. No other marker
  separates soak from production: `restricted` is true on 1,037 series, including production sol,
  xrp, gold and silver 15m; tags and `version` `v2` are shared; the condition-id shape ending in 30
  zero hex digits is undocumented. `/events/keyset?series_id=…` returned 0 events for all ten soak
  series at 00:15Z, against 100 for production BTC. The prefix rule is an inference from this
  listing, not a venue guarantee; a paged listing can omit series (2026-10-15 entry).
- 2026-10-27 (ordinary-live go-live, #808): re-read the official
  [Wallets and Authentication](https://docs.polymarket.com/trading/wallets-auth) page (unchanged
  since 2026-10-26) and [Onchain Position Data](https://docs.polymarket.com/resources/onchain-position-data).
  - Approvals: besides the pUSD approvals for the two V2 exchanges, negative-risk buys need a pUSD
    approval for the Neg Risk Adapter `0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296` ("The CLOB
    rejects buy orders without the pUSD approval"), which `setupTradingApprovals()` does not grant.
    pe-service places only buy orders, so the exchanges' Conditional Tokens approvals (sell orders)
    are not required; its redemptions need Conditional Tokens approval for both collateral
    adapters. Live read (public Polygon RPC): all 35 Deposit Wallets (documented beacon) among the
    top 40 ranked wallets held every one of these approvals, each pUSD allowance exactly
    `2^256 - 1`.
  - CLOB allowances: the official CLOB OpenAPI types `balance-allowance` `allowances` as a map of
    spender to string amount, refreshed from chain by `/balance-allowance/update`. A recorded
    Deposit Wallet answer ([Polymarket/py-sdk #305](https://github.com/Polymarket/py-sdk/issues/305),
    opened 2026-09-16) lists `115792089237316195423570985008687907853269984665640564039457584007913129639935`
    for both exchanges and `0` for the Neg Risk Adapter. The same issue records the CLOB rejecting
    a negative-risk buy: `the allowance is not enough -> spender: 0xd91E80cF2E7be2e162c6513ceD06f1dD0dA35296`.
    pe-service reads an allowance above `u64::MAX` atomic units as `u64::MAX`.
  - Relayer: `GET /v1/account/transactions/params?address=<signer>&type=WALLET` answered 200 with
    no key and with a dummy key, naming a different address each time. Only an answer naming the
    signer passes pe-service's nonce check (`crates/venue-polymarket/src/redemption.rs`).
  - Position systems: Gamma listed active Protocol V2 markets, including sports and weather
    markets created on 2026-10-25. All 138 markets paper copied in the 7 days to 2026-10-27
    were `"v1"`. For the shipped routing contract, see
    [live BUY routes](_GLOSSARY.md#polymarket-live-buy-routes).

- 2026-10-15 (copy-scope gate F, #779 follow-up): the official Gamma OpenAPI
  (`/api-spec/gamma-openapi.yaml`) documents `Market.events` → `Event.series` →
  `Series.recurrence` (string, nullable), and List markets returns `Market` rows. Live probes:
  all 2,497 series (`/series?exclude_events=true`, paged) carry recurrence `15m` on exactly eight,
  `{bnb,btc,doge,eth,hype,sol,xrp,zec}-up-or-down-15m`; admission-shaped
  `/markets?condition_ids=…&include_tag=true` replies for 15-minute, 5-minute, hourly, 4-hour,
  daily, weekly, monthly, sports and weather markets each carried one event with one series. The
  undocumented `cryptoMarketConfig.duration` is null on older window markets and is not used.
- 2026-10-15 (ranker 15-minute scope, #784): the OpenAPI documents `GET /events/keyset` with
  `series_id` (integer array), `end_date_min`, `limit` (maximum 100), `after_cursor` and a
  `next_cursor` reply field; `offset` is rejected. `/events` itself does not document `series_id`,
  and the `/series` and `/events` `recurrence` filters reject `15m` (422). Live probes (about 50
  GETs, plus a full sweep): `/series?exclude_events=true` caps pages at 50 rows (47 at offset 2,450,
  0 at 2,497); `closed=true` lists none, so the default listing hides no closed series. A paged walk
  is still not a complete snapshot: on 2026-10-28 one returned 12 of the 18 15m/5m series while direct
  reads (by slug, and `/series/{id}` for the two `zec` series) returned the other six. Keyset pages hold at
  most 100 events (`limit=101` capped), honor an ISO `end_date_min` exactly, return open and closed
  events (175 = 79 closed + 96 open, matching separate queries), keep their head and cursor across
  new events, end with a page without `next_cursor`, return zero events for an unknown series and
  422 for an invalid cursor. Every 15-minute event's first series was the requested one with
  recurrence `15m` and one market; events exist about 24 hours before their window ends. A full
  sweep back to 2026-04-17 took 1,352 pages (8 series), 14 min at 2 requests/s, and labeled
  129,822 markets.

- 2026-10-05 (#739/#588, supplied source-pass evidence): CLOB `/markets` neg-risk fields and group
  identity, plus the official negative-risk conversion/augmented-event semantics. The 2026-10-06
  `closed=true` comparison is separately dated in the provenance note above. This documentation lane
  read the official Markdown page and OpenAPI schema on 2026-10-06, without a new live API probe.

- 2026-09-27: For the paper fill-rule change, re-read the official Gamma list/get market response
  schemas (`secondsDelay` is nullable), compact CLOB market info (tokens, minimum size/tick,
  `mbf`/`tbf` and `fd`), and `/book` response (string ask price and size). This was a docs-only
  check; no live endpoint was probed. The official long-CLOB OpenAPI YAML could not be rendered
  by the documentation reader, so its `seconds_delay` authority retains the 2026-09-15 check
  above. No venue wire contract or runtime fee policy was changed by this research pass.

- 2026-09-15: Re-verified the Polymarket market-admission wire for issue #638 against the official
  Gamma and CLOB OpenAPI documents (`/api-spec/gamma-openapi.yaml`, `/api-spec/clob-openapi.yaml`)
  and live responses. Gamma `secondsDelay` is a nullable integer and was absent on 47 of the top 80
  markets by 24 h volume (present values 0 and 1); the long CLOB market always reported
  `seconds_delay`, so it is the delay authority and Gamma may only corroborate. The compact
  `/clob-markets/{condition_id}` `mbf`/`tbf` fields are documented as the maker/taker "base fee in
  basis points" and were `1000` on every fee-bearing market sampled across categories, while `fd`
  ("fee curve parameters": `r`, `e`, `to`) carried the documented per-category taker rate (`0.05`
  weather/sports/economics, `0.04` politics) with `e = 1` and `to = true`; a fee-free geopolitics
  market omitted `mbf`, `tbf`, and `fd` (Gamma `feesEnabled = false`); `/fee-rate` returned
  `{"base_fee": 1000}` for a `0.05` market; the fees page states "Makers are never charged fees."
  The vendored SDK documents both base fees as legacy V1 values unused in V2 settlement. Runtime
  consequence: `fd`, when present, is the whole fee schedule and the base-fee lexemes are not
  classified; without `fd` the absent-or-zero base-fee rule is unchanged.

- 2026-09-05: Re-verified the corrected Winner-Follow fee and live-finality contracts for #545.
  Compact CLOB `fd` is the sole runtime fee authority: accepted economics are taker-only,
  exponent one, with one aggregate `shares × rate × price × (1 − price)` calculation truncated
  once to five decimal collateral places. Gamma fee fields never classify or gate it. The signed
  repository builder code is zero, so separately observed nonzero builder fees are unreachable.
  Finalized `OrderFilled` logs, not authenticated trade settlement ratios, provide live principal,
  exact fractional quantity, and fee. Polygon chain 137 finalized-height and canonical block-hash
  evidence is required before a live Fill Final; pending or conflicting evidence remains a recorded
  reconciliation outcome. Primary references are the Polymarket fee/compact-market documentation,
  Polygon RPC/finality documentation, and CTF Exchange v2 source at commit `ccc0596`.
  Paper and live daily marks share the recorded CLOB `/prices-history` request with `fidelity=1`;
  the successful response is appended before the latest at-or-before-cutoff sample is classified.
  Ordinary-live fill finality reads `eth_chainId`, each distinct `eth_getTransactionReceipt`, the
  finalized block, and any required canonical receipt-height block through the configured Polygon
  JSON-RPC endpoint before decoding supported V2 `OrderFilled` logs.

- 2026-09-10: Re-verified the user-activity `end=<unix>` upper bound and fixed `limit=500` page
  for issue #589 across 52 read-only GETs (four wallets, 13 monthly anchors): every returned row
  carried the requested `proxyWallet`, every page respected `max(timestamp) <= end`, and pages
  anchored before a wallet's first activity returned an empty list rather than an error
  (`data/archive/research-2026-09-exclusion-review/recapture-summary.json`).

- 2026-09-03: Re-verified `/positions` size precision for issue #557 against an incident wallet.
  The current-position size was `34.0795`; the same wallet's incident REDEEM activity size was
  `33.32222`, and all seven incident anchor balances used no more than four decimal places. This
  supports the glossary's one-reported-quantum residual rationale but does not change exact-decimal
  parsing or assert a documented venue guarantee.

- 2026-09-01: Re-verified issue #544's user-activity, current-position, price-history, and CLOB
  resolution contracts. Live captures confirmed the comma-separated multi-type activity request,
  the fixed `limit=500` reconciliation page size, documented offset maxima (activity 5,000;
  positions 10,000), deterministic position sort, and disjoint explicit redeemable partitions.
  The fixture manifest records every captured URL, fetch timestamp, size, and SHA-256.

- 2026-08-11: Re-verified the #508 ordinary-live Polymarket contracts and transports. Polygon 137
  lists `CtfCollateralAdapter` `0xAdA100Db00Ca00073811820692005400218FcE1f`,
  `NegRiskCtfCollateralAdapter` `0xadA2005600Dec949baf300f4C6120000bDB6eAab`, Conditional Tokens
  `0x4D97DCd97eC945f40cF65F87097ACe5EA0476045`, pUSD
  `0xC011a7E12a19f7B1f670d46F03B03f3342E82DFB`, and Deposit Wallet Factory
  `0x00000000000Fb5C9ADea0298D729A0CB3823Cc07`. Adapter redemption is amounts-free
  `redeemPositions(address,bytes32,bytes32,uint256[])` (selector `0x01b7037c`) with a zero
  `parentCollectionId` and `indexSets [1,2]`. Deposit Wallet transport uses
  `GET /v1/account/transactions/params?address=<signer>&type=WALLET`, `POST /submit`, then
  `GET /v1/account/transactions/<id>` through `STATE_CONFIRMED`; Proxy/Safe retains
  `/relay-payload` plus `/transaction?id=`. Auth is `RELAYER_API_KEY` plus
  `RELAYER_API_KEY_ADDRESS`, or a Builder key/secret/passphrase emitting `POLY_BUILDER_*` headers
  whose signature is padded URL-safe-Base64 HMAC-SHA256 over `timestamp + method + path + body`.
  The CTF route selects the standard or NegRisk exchange from the admitted market context.

- 2026-07-28: Re-verified the official Gamma `GET /events` reference for issue #506. It continues
  to expose offset/limit pagination and embedded `markets[]` rows carrying `conditionId` and
  `clobTokenIds`, matching the existing `pe-bootstrap events` parser. This pass changes retry and
  recovery behavior only; it does not change the endpoint or parsed payload contract.

- 2026-07-20: Re-verified the official geoblock reference. It classifies IE, JP, MT, and NL as
  close-only on the frontend and explicitly says the API is not restricted for those jurisdictions.
  Its field description and examples still describe `blocked` as general order availability, so the
  boolean alone is insufficient to distinguish this documented frontend-only group. A live
  same-egress read from the intended Ireland VPS returned `blocked=true`, `country=IE`, and the VPS
  address, while the public CLOB time endpoint remained reachable. The canary therefore requires
  the returned country to match its authority-bound boot jurisdiction and derives API eligibility
  from the documented country class; malformed or mismatched evidence fails closed. This pass does
  not establish authenticated account `closed_only` state or authenticated order acceptance.

- 2026-07-18: The official Gamma `List markets` contract exposes `include_tag` and direct
  `Market.tags`. For active standard Geopolitics condition
  `0x6bd56627aa21311850825edb27e53434a0e17a4f782be0086bc07f71eee00d0d`, the public
  `condition_ids` response omitted nested `events[].tags`; adding `include_tag=true` returned direct
  tag ID `100265` / slug `geopolitics`. The same sample explicitly reported Gamma `negRisk=false`,
  `feesEnabled=false`, `feeSchedule=null`, and `secondsDelay=null`; the long CLOB market reported
  active/accepting, `neg_risk=false`, `seconds_delay=0`, matching two-token identity, minimum order
  size 5, and tick 0.01. Its compact CLOB response omitted `nr`, `fd`, and `itode` (and both base-fee
  fields), while the public book agreed on condition/token identity, `neg_risk=false`, minimum size,
  and tick with nonempty string-valued bid/ask levels. This historical pass supports requesting
  documented direct tags and independent market, delay, compact metadata, and book checks. Its
  Gamma-assisted absent-fee inference was retired by #545; compact CLOB fee evidence now stands on
  its own and fails closed when it cannot produce the accepted schedule.

- 2026-07-17: Re-verified the production CLOB V2 migration/host, order/FOK behavior, fees,
  builder fees, deposit-wallet `POLY_1271` identity, authentication, standard V2 contracts,
  Gamma tag/market mapping, CLOB long/short market metadata and book, geoblock, authenticated
  closed-only/balance/orders/trades reads, and Data positions. Current sampled
  `/clob-markets/{condition_id}` responses may omit `nr`, `fd`, and `itode`: the canary accepts an
  absent `nr` only when independent long-market and book evidence explicitly prove standard
  `neg_risk == false`. Its former acceptance of absent `fd` using Gamma and base-fee fields is
  historical and was retired by #545; corrected economics require the compact parser's own
  accepted zero/taker schedule. The pass accepts absent `itode` only under the pinned SDK
  0.7.0/parser-version omission rule while the long-form market explicitly reports
  `seconds_delay == 0`. Any present `nr == true`, nonzero `fd`/base fee, `itode == true`, positive
  delay, source disagreement, or schema drift fails closed. Re-verify these observations before
  operational authority; documentation examples show these fields but do not establish that every
  live response includes them.

- 2026-05-07: Checked Kalshi REST/WS API reference, changelog, and core market spec pages. No breaking changes relative to prior implementation assumptions.
- 2026-05-07: Checked Polygon RPC docs and AWS ECS/ECR/Secrets Manager welcome pages for structural changes. No breaking changes noted.
- 2026-05-02: Checked Polymarket official docs for public Data/Gamma/CLOB read endpoints, proxy wallets, signature type/funder behavior, and bridge deposit/pUSD collateral flow.
- 2026-05-02: Checked CrowdIntel public pages for funding-network methodology. Treat as research inspiration only unless an authorized replayable API/export exists.
- 2026-05-12: Verified CTF deploy block (4_023_686, Sep-03-2020) on PolygonScan and computed `TOPIC_CONDITION_RESOLUTION` keccak hash via `alloy::primitives::keccak256` of the canonical signature for issue #149 multi-source pipeline. Verified CLOB `/markets?closed=true` paginated listing endpoint exists; confirmed `next_cursor=LTE=` terminator convention from Polymarket CLOB documentation.
- 2026-06-18: Re-verified CLOB `/markets?closed=true` live (issue #369 PR1) — response shape `{count, limit, next_cursor, data:[{condition_id, closed, end_date_iso, tokens:[{outcome, price, token_id, winner}]}]}`, `LTE=` terminator. Found `tokens[].winner` is unset on old (≈2022–2023) markets (winner encoded only in terminal price); see the CLOB `/markets` correction note above. Reconciled 848,098 traded markets vs `source='polygon'`: 0 winner contradictions, benign 202 CLOB-null all pre-2024, 0 traded multi-outcome markets.
- 2026-06-18: Retired the Polygon JSON-RPC market-resolution scan (issue #369 PR2). CLOB `/markets?closed=true` is now the **sole** market-resolution source; the Polygon JSON-RPC / `eth_getLogs` CTF-`ConditionResolution` source entries and the CTF contract-page reference are removed (their constants/scan were deleted from `pe-bootstrap`). Existing `source='polygon'` rows are retained, so historical resolution accuracy is unchanged.
- 2026-06-20: Re-verified live (issue #382 Phase-0 probe `scripts/probe_gamma_ua.py`) that Gamma `/markets?condition_ids=` and CLOB `/markets?closed=true` 403 **only** on the `Python-urllib/*` default User-Agent — headerless / empty / product (`prediction-edge/1.0`) / browser UAs all return 200, so the shipped UA-less Rust clients are unaffected and CLOB-as-sole-resolution-source is not silently failing. Confirmed repeat-key `condition_ids=` batching works for **both** the plain and `&closed=true` Gamma variants (50/50, 100/100, clean demux-by-`conditionId`; comma-separated returns 0; cap ≥ 100). See the Polymarket-section note above; supersedes the stale `gamma.rs:5-6` "batching fails silently" claim.
- 2026-08-21: Re-verified the CLOB closed-list and per-condition market responses, including terminal pagination, `end_date_iso`, and `tokens[].winner`. The endpoint remained healthy; a persisted terminal cursor had prevented every later resolution walk since 2026-06-24.
