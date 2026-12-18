# Glossary — vocabulary, types, acronyms, defaults

Single source of truth for terms used across `docs/`. When a definition changes, update it here and let other files reference back.

## Vocabulary: wallet vs trader vs leader vs candidate

| Term | Definition |
|---|---|
| **Wallet** | A single Polygon address (or venue equivalent). Observable, public, but not necessarily a distinct economic actor. |
| **Trader** | A venue-account-level identity. On Polymarket, currently 1:1 with a public proxy wallet. On Kalshi, a venue user (anonymous in public trade messages). |
| **Candidate** | A trader currently being evaluated for inclusion in the watchlist. |
| **Leader** | A candidate that has passed eligibility thresholds and is in the active watchlist, subject to `active_watchlist_size` (every survivor by default). |

Ranking, sizing, and risk caps apply per wallet. (The wallet→operator clustering layer was removed in #326 — see `docs/28-OPERATOR-GRAPH-ARCHIVE.md`.)

## Phase vs Strategy index

Two orthogonal numbering axes are used:

- **Phase N** (in `17-RUST-IMPLEMENTATION-ROADMAP.md`) — build/sequencing order. Phase 0 = toolchain, Phase 0A = Winner-Follow first milestone, Phase 1+ = remaining work.
- **Strategy N** (everywhere else) — strategy index. Strategy 0 = Winner-Follow. Strategy 1+ = resolver/source arbitrage, cross-venue, microstructure.

A "Phase 0A" engineer is *building* Winner-Follow infrastructure. A "Strategy 0" trader is *running* Winner-Follow. They are not the same number.

## Production latency budget

End-to-end target from `leader_trade_observed_at` (gateway receive) to `follower_order_submitted_at` (venue ack received):

| Percentile | Target |
|---:|---:|
| p50 | ≤ 800 ms |
| p95 | ≤ 2.0 s |
| p99 | ≤ 3.0 s |

The copy-latency kill switch is retired for current paper and live decisions. Historical
paper semantic-1 replay still derives it from nearest-rank p95 values for the last two
completed prior UTC clock hours. Two consecutive available values strictly above the
historical engage threshold activate it. While active, a missing value or a value above
the historical release threshold holds it; the first available value at or below that
threshold releases it. A missing hour breaks the engage pair while inactive.

Paper samples span the chosen source envelope's `received_at` to the synchronized
`FinancialFinal` envelope's `received_at`. Live samples span request start to every
transport-successful `OrderPosted` response's `received_at`, irrespective of HTTP status or later
classification; transport failures and chain-finality time are excluded. Samples belong to the
hour containing that endpoint. These sample definitions retain their historical replay meaning;
current decisions ignore an active durable `CopyLatency` cause. New decisions also ignore recorded
day/week causes under `KillOnly`; the absolute-loss cause still blocks and latches.

> **Two latency metrics, deliberately distinct (#530).** The budget above measures
> `gateway receive → venue ack` (the service's internal span). The ranker's latency
> shift (Δ, `LATENCY_SHIFT_SECS`) uses the longer `leader trade timestamp → durable
> paper fill` span, which includes venue feed delay. The owner keeps Δ at 2 s while
> permitting copies through the 120 s budget. Late-copy measurements are reported
> with admitted copies, fills, no-fill dispositions, missing spans, and clock exclusions;
> they do not direct an automatic Δ increase.

Per-stage budgets are illustrative and refined by `latency-attribution-profiler`:

| Stage | p95 budget |
|---:|---:|
| Source poll/socket → normalized event | 250 ms |
| Normalized event → leader signal classification | 150 ms |
| Classification → fair-value/Kelly | 80 ms |
| Sizing → risk gates | 30 ms |
| Risk pass → venue submission | 200 ms |
| Venue submission → ack | 250 ms |
| Slack/jitter buffer | 1 040 ms |

## Venue rate limits

Production budgets are conservative; they reduce automatically on 429/5xx. The "documented limit" column is filled by the protocol in `21-RESEARCH-AND-SOURCE-DISCOVERY.md`; values below are operator defaults until a research pass updates them.

| Venue / surface | Documented limit | Production budget | Burst |
|---|---|---|---|
| Polymarket Data API | 200 req/10s on `/v2/activity`; historical v1: legacy `/activity` not listed separately, 100 req/s general | ≤ 20 req/s sustained on pe-service `/v2/activity` | page bursts DO return HTTP 429 with `Retry-After: 1` (observed 2026-09-02, #555; participant `/trades` pages on Forge 2026-10-24 and 2026-10-25, #800); the service's reconciliation fetcher, the bootstrap activity collection (`cache-populate-activity-v2`) and winner discovery's participant `/trades` reader wait out `Retry-After` ≤ `reconciliation_rate_limit_retry_secs` (1 s) inside the separate `reconciliation_rate_limit_max_retries` budget |
| Polymarket Gamma API | verify | ≤ 2 req/s sustained | 10-req burst |
| Polymarket CLOB REST | verify | ≤ 5 req/s sustained | 10-req burst |
| Polymarket WebSocket | per-account socket cap | ≤ 4 concurrent sockets | n/a |
| Kalshi REST | verify | ≤ 10 req/s sustained | 30-req burst |
| Kalshi WebSocket | per-account socket cap | ≤ 4 concurrent sockets | n/a |
| Polygon archive RPC | provider-specific | ≤ 25 req/s sustained per worker | provider |

## Acronyms

| Acronym | Expansion |
|---|---|
| AMM | Automated Market Maker |
| AWC | Aviation Weather Center |
| BEA | Bureau of Economic Analysis |
| BLS | Bureau of Labor Statistics |
| bps | basis points (1 bp = 0.01 %) |
| CDK | AWS Cloud Development Kit |
| CEX | Centralized exchange |
| CLOB | Central Limit Order Book |
| ECR | AWS Elastic Container Registry |
| ECS | AWS Elastic Container Service |
| EDGAR | SEC Electronic Data Gathering, Analysis, and Retrieval |
| EKS | AWS Elastic Kubernetes Service |
| EOA | Externally Owned Account (Ethereum/Polygon) |
| FIRMS | NASA Fire Information for Resource Management System |
| HRRR | High-Resolution Rapid Refresh (NOAA model) |
| KMS | AWS Key Management Service |
| L1/L2 (Polymarket auth) | Layer 1 (EOA signature) / Layer 2 (CLOB API key) authentication |
| LCB_5pct | Lower Confidence Bound at 5th percentile |
| METAR | Meteorological Aerodrome Report |
| NBM | National Blend of Models (NOAA) |
| NHC | National Hurricane Center |
| NWS | National Weather Service |
| OIDC | OpenID Connect |
| PTP | Precision Time Protocol |
| ppm | parts per million (1 ppm = 0.0001 %) |
| pUSD | Polymarket USDC representation; collateral token used on Polygon for Polymarket markets |
| RDS | AWS Relational Database Service |
| RTDS | Real-Time Data Stream (Polymarket) |
| SEV | Severity (incident grading) |
| SLA | Service Level Agreement / target |
| TTL | Time To Live |
| USDC.e | bridged USDC on Polygon (legacy, multichain) |
| USGS | United States Geological Survey |

## Type aliases (illustrative; canonical in `core-types`)

These types are referenced across the docs but defined once in `crates/core-types`. Bodies are illustrative.

```rust
// Identifiers
pub struct VenueId(&'static str);
pub struct VenueMarketId(pub String);
pub struct MarketId(pub VenueMarketId);
pub struct OutcomeId(pub u8);                 // 0 = Yes / first outcome, 1 = No / second outcome, ...
pub struct MarketOutcomeId(pub MarketId, pub OutcomeId);
pub struct ResolverCardId(pub uuid::Uuid);
pub struct SourceId(pub String);
pub struct StrategyId(pub String);
pub struct ModelId(pub String);
pub struct OrderLocalId(pub uuid::Uuid);
pub struct SourceTradeId(pub String);        // v2: "g2:" + 64 lowercase BLAKE3 hex digits
pub enum SourceTradeIdentityVersion { TransactionHashV1, ReconciledGroupV2 }
pub struct EventSeq(pub u64);

// Identities
pub struct WalletAddress(pub [u8; 20]);
pub struct TraderId(pub WalletAddress);       // Polymarket; Kalshi traders use VenueAccountId
pub struct VenueAccountId(pub String);

// Quantities, prices, probabilities
pub struct ContractQty(pub u64);
pub struct Quantity(pub ContractQty);
pub struct ShareAmount(u64);                 // exact 6-dp shares, stored as integer atomics
pub struct CollateralAmount(u64);            // exact 6-dp collateral, stored as integer atomics
pub struct KalshiPriceCents(pub u8);          // 0..=100
pub struct PolymarketPriceDecimal(pub rust_decimal::Decimal); // 0.0..=1.0, 4dp
pub struct Price(pub rust_decimal::Decimal);  // 0.0..=1.0
pub struct Probability(pub rust_decimal::Decimal); // 0.0..=1.0; model/strategy estimate, distinct from market price
pub struct PriceDelta(pub rust_decimal::Decimal);
pub struct ProbabilityPpm(pub u32);           // 0..=1_000_000
pub struct BasisPoints(pub i32);
pub struct KellyFraction(pub rust_decimal::Decimal); // 0.0..=1.0

// Time
pub struct SourceTimestamp(pub time::OffsetDateTime);
pub struct ReceivedAt(pub time::OffsetDateTime);
pub struct ObservedAtBucket(pub i64);         // floor(observed_at_ms / BUCKET_MS); BUCKET_MS = 1_000

// Ledger reconstruction
pub struct ReconstructionQuality(pub u8);     // 0..=100

// Sides
pub enum Side { Buy, Sell }                   // venue adapters map Yes/No → Side per outcome
```

`SourceTradeId` is generation-aware (#544). Historical version-one frames retain their
transaction-hash identity. A version-two normalized activity group is keyed by
`g2:<lowercase BLAKE3>` over the canonical length-prefixed group components; its
`transaction_hash` remains separate evidence and does not define group identity or causal
ordering; frame/REST copy ownership uses the tuple defined below. Only the exact 67-byte lowercase `g2:` encoding is version two. `ShareAmount`
and `CollateralAmount` preserve venue decimals exactly to six places as checked `u64` atomics;
lossy fractional input, negative input, and overflow are rejected rather than rounded.

## Resolver-card sub-types

Defined in `resolver-card`. Each variant has explicit semantics.

```rust
pub enum MarketFamily {
    Weather,
    CryptoBenchmarkWindow,
    CryptoSpotPath,
    SportsOfficial,
    MacroRelease,
    ChartRanking,
    Documents,
    EventFeed,
    PoliticsElections,
    Other,
}

pub enum ResolverSource {
    NamedOfficialPage(String),                // resolver URL exact
    OfficialApi(String),                      // resolver API endpoint
    ChainlinkStream { feed_id: String },
    KalshiBenchmark { source: String, window: WindowSpec },
    StationHistory { station_id: String, page: String },
    LeagueOfficial { league: String, game_id: String },
    Custom { description: String },
}

pub enum OutputSpace {
    Binary,                                   // YES/NO
    Categorical { n: u8 },
    NumericRange { min: rust_decimal::Decimal, max: rust_decimal::Decimal, ticks: u32 },
    Threshold { value: rust_decimal::Decimal, direction: Direction },
}

pub enum TimingRule {
    PointInTime(SourceTimestamp),
    Window(WindowSpec),
    BusinessDayClose { tz: String },
    OnFirstPublicationAfter(SourceTimestamp),
    OnNthOccurrence { n: u32 },
}

pub struct WindowSpec {
    pub start: SourceTimestamp,
    pub end: SourceTimestamp,
    pub tz: String,
    pub sample_policy: SamplePolicy,
}

pub enum SamplePolicy { ArithmeticMean, TwapByMillisecond, MedianOfSamples, FirstObserved, LastObserved }

pub enum RoundingRule {
    None,
    HalfEven { dp: u8 },
    DownToTick { tick: rust_decimal::Decimal },
    AsPublished,
}

pub enum TieRule {
    NoTradePastEqual,
    YesOnEqual,
    NoOnEqual,
    SourceDefined,
}

pub enum FinalityRule {
    AsPublished,
    AfterStablePeriod { hours: u32 },
    AfterRevisionsCleared,
    AfterOfficialMark,
}

pub enum RevisionPolicy {
    NoRevisions,
    AcceptUntilFinal,
    AcceptOnlyOfficialCorrections,
    HumanReviewRequired,
}

pub enum Direction { GreaterEqual, Greater, LessEqual, Less, Equal }
```

## Example resolver card

Fully populated, illustrative.

```rust
let card = ResolverCard {
    venue: Venue::Kalshi,
    market_id: VenueMarketId("KXBTCD-26MAY02-100000".to_string()),
    family: MarketFamily::CryptoBenchmarkWindow,
    resolver_source: ResolverSource::KalshiBenchmark {
        source: "Coinbase BTC-USD trades".to_string(),
        window: WindowSpec {
            start: parse_iso("2026-05-02T11:55:00Z"),
            end:   parse_iso("2026-05-02T12:00:00Z"),
            tz: "UTC".to_string(),
            sample_policy: SamplePolicy::ArithmeticMean,
        },
    },
    upstream_sources: vec![
        ResolverSource::Custom { description: "Coinbase Pro WS trades stream".into() },
        ResolverSource::Custom { description: "Pyth BTC/USD reference feed (shadow)".into() },
    ],
    output_space: OutputSpace::Threshold {
        value: dec!(100_000),
        direction: Direction::GreaterEqual,
    },
    timing: TimingRule::Window(WindowSpec {
        start: parse_iso("2026-05-02T11:55:00Z"),
        end:   parse_iso("2026-05-02T12:00:00Z"),
        tz: "UTC".to_string(),
        sample_policy: SamplePolicy::ArithmeticMean,
    }),
    rounding: RoundingRule::HalfEven { dp: 2 },
    tie_rule: TieRule::YesOnEqual,
    finality: FinalityRule::AsPublished,
    revision_policy: RevisionPolicy::NoRevisions,
};
```

## Configuration defaults — concrete values

Where the docs use vague qualifiers, these are the canonical defaults. They live in code as `WinnerFollowConfig` and are restated here for cross-reference.

### Polymarket public source (`PollingConfig`)

| Key | Default | Meaning |
|---|---:|---|
| `polymarket_base_url` | `https://data-api.polymarket.com` | Unchanged Data API host; pe-service appends the `/v2` paths in the [v2 contract](#data-api-v2-contract-pe-service-phase-1) |
| `polymarket_request_timeout_secs` | 10 | Per-request HTTP timeout before the request is abandoned |
| `polymarket_max_retries` | 3 | Retries on network errors, 5xx and a success reply that is not one complete JSON document (4 total attempts: initial + 3 retries). Such a reply stays in observed evidence as the `Response` it was; once the budget is spent the fetcher returns `Transient`. A cleanly framed reply can still be cut short upstream (#703). Valid JSON of an unexpected shape is the parser's concern |
| `activity_collection_transient_retries` | 16 | **Binary const** `ACTIVITY_COLLECTION_TRANSIENT_RETRIES` in `pe-bootstrap`'s `main.rs` (not a TOML/env key). Overrides `polymarket_max_retries` for `cache-populate-activity-v2` only. Without a wallet budget, one failing page in a legacy read or identity-4 walk window ends the whole collection with exit 75 and cancels every unfinished wallet read (wallets the writer already accepted are kept and skipped on resume), costing the supervisor's 60 s wait, a restart and those unfinished reads. A recoverable identity-4 probe failure advances to the walk regardless of budget. With `bootstrap_polymarket_wallet_timeout_secs` set (#681), a page failure that exhausts these retries no longer ends the collection: identity 4 retries the failed window in place while its single deadline allows and keeps proved windows on expiry; identities 1–3 retry the whole read. Backoff is 200 ms doubling, capped at 30 s: eight retries wait about 51 s in total and sixteen about 291 s; historically, with the 10 s request timeout, a persistent failure exited after at most about eight minutes plus rate-gate waits (today's timeout is in the next row). Observed on Forge on 2026-09-18 with eight: five exits between 13:18Z and 15:41Z, each on one page 1,000 to 2,500 rows deep in a large wallet ("error sending request"), while the other wallets kept receiving 10 to 15 pages/s; four of the five wallets were then read in full without error right after the restart, and a DNS and TCP-connect probe of the venue host every 5 s saw no failure around the fifth. A stuck page holds only its own wallet slot. The cause, found afterwards, is the venue answering those pages just after the 10 s request timeout (see `activity_collection_request_timeout_secs`); a retry succeeds only once the venue has that answer warm (#588). |
| `activity_collection_request_timeout_secs` | 30 | **Binary const** `ACTIVITY_COLLECTION_REQUEST_TIMEOUT_SECS` in `pe-bootstrap`'s `main.rs` (not a TOML/env key). Overrides `polymarket_request_timeout_secs` for `cache-populate-activity-v2` only; the timeout covers a request from connect to the end of its body. Measured on Forge on 2026-09-18: the two pages of wallet `0x59ee6c6a…` whose failures ended the collection at 16:09Z and 16:34Z answered `200` from a cold venue after 10.4 s and 11.1 s, and after 0.13 s once warm, so each first attempt timed out at 10 s and its retries repeated the cold query. Among 133,747 gaps between consecutive received pages of one wallet (which include retries and rate waits), 246 exceeded 10 s and 47 exceeded 30 s. Thirty seconds is about three times the observed cold answer; with sixteen transient retries a persistent failure exits 75 after at most about 13 minutes plus rate-gate waits (#588). |
| `activity_collection_wallet_fetches` | 32 | **Module const** `MAX_ACTIVITY_WALLET_FETCHES` in `pe-bootstrap`'s `cache_migration.rs` (not a TOML/env key). Wallet reads in flight during `cache-populate-activity-v2`, also the bound of the completed-wallet queue in front of the serial SQLite writer. Each wallet pages serially, so this width sets throughput until another bound binds; it leaves the fetcher's shared rate gate (≤ 20 req/s on `/activity`, above) unchanged. Measured on Forge on 2026-09-18 from committed page timestamps over fixed windows, counted after every wallet active in a window had finished: 16.8 pages/s at 16 (four windows, 16.0–17.6) and 18.3 pages/s at 32 (five windows, 17.6–19.3). Counting sooner undercounts the wider setting more, because each wallet takes longer to finish (#588). |
| `activity_walk_held_rows` | 2,000,000 | **Module const** `ACTIVITY_WALK_HELD_ROWS` in `pe-bootstrap`'s `cache_migration.rs` (not a TOML/env key). Shared proved walk rows held until wallet commit or failure, including completions waiting to send or queued. A walk always attempts its first window; subsequent windows start only while the count is below this limit. Probe-complete reads are not counted. With the canonical reader/queue width, all held source rows are bounded by this limit plus 65 × 5,500. |
| `activity_walk_max_anomalies` | 1,000,000 | **Module const** `ACTIVITY_WALK_MAX_ANOMALIES` in `pe-bootstrap`'s `cache_migration.rs` (not a TOML/env key). Anomalies (including `foreign_wallet` evidence) one acquisition-4 walk keeps; subsequent windows start only below this limit, otherwise the walk stops as a proved partial (`activity walk anomaly limit reached`) and a successor continues after its proved end. A linked wallet's whole history can be evidence (#926). Observed anomalies serialize to about 550 bytes, so a receipt at this limit is about 0.56 GB, below SQLite's 1,000,000,000-byte value limit; the limit counts anomalies, not bytes. |
| `projection_chunk_aggregates` | 100,000 | **Module const** `PROJECTION_CHUNK_AGGREGATES` in `pe-bootstrap`'s `cache_migration/projection_v3.rs` (not a TOML/env key). Aggregates finalize hands a classifier at once per wallet, cut only at whole seconds: a second larger than this stays whole, so a chunk holds at most the larger of the two. The scan fills the next chunk while the wallet's classifier works on the previous one, so finalize holds at most two chunks of one wallet's aggregates instead of its whole history (#747), and at most `projection_classifiers` + 1 chunks across wallets. |
| `projection_classifiers` | 2 | **Module const** `MAX_PROJECTION_CLASSIFIERS` in `pe-bootstrap`'s `cache_migration/projection_v3.rs` (not a TOML/env key). Classifier threads in finalize's verified pass, at most the host's cores minus two and at least one. The n-th classified wallet goes to classifier n mod the count, which keeps that wallet's state across its chunks. Each classifier holds at most one chunk whose output the reading thread has not received, so at most this many outputs wait unreceived, plus the one the reading thread holds while it hands that classifier its next chunk; outputs are written in wallet order, then chunk order, so the spool, its digest, the certificates, the carried drops and the report are identical for any count. Failures are reported by dispatched chunk: the pending chunks are written before a failure the reading thread finds, and nothing is written once SQLite has rolled the finalize transaction back. On Forge on 2026-11-03 the one classifier was the pass's busiest thread in every sample (64–98% busy) (#815). |
| `quick_check_prefetch_lead_bytes` | 1,073,741,824 (1 GiB) | **Module const** `LEAD_BYTES` in `pe-bootstrap`'s `cache_migration/walk_prefetch.rs` (not a TOML/env key). Lead for Linux `quick_check` advice on the `activation_candidate`, `activation_missing_side` and `staging_fixed` checks, divided by SQLite page size. In the walk, advised tree pages (roots included) never pass SQLite's progress count plus this lead; on a healthy cache that count lags the pages fetched by at most one `quick_check_prefetch_progress_step_pages` step plus the page in flight. The row scan that follows is advised page by page in SQLite's read order, interior pages included, and paced by the checking thread's `syscr` since the hand-off: a heuristic, because overflow and header reads also count (#694). |
| `quick_check_prefetch_chunk_bytes` | 131,072 (128 KiB) | **Module const** `ADVICE_CHUNK_BYTES` in `pe-bootstrap`'s `cache_migration/walk_prefetch.rs` (not a TOML/env key). Maximum bytes per `fadvise(WillNeed)` call during the walk and the row scan. The kernel reads at most `max(io_pages, ra_pages)` of one call (`force_page_cache_ra`), so a larger call is silently cut short: on a device with 128 KiB read-ahead, one 4 MiB call cached 32 of 1,024 pages, and 32 calls of 128 KiB cached all of them (kernel 7.0, 10/12). 128 KiB is the default read-ahead window (#694). |
| `quick_check_prefetch_progress_step_pages` | 256 | **Module const** `PROGRESS_STEP_PAGES` in `pe-bootstrap`'s `cache_migration/walk_prefetch.rs` (not a TOML/env key). The progress-handler interval for `quick_check` advice: SQLite calls the handler every 256 tree-page steps of the walk (and every 256 virtual-machine opcodes outside it), and each call adds 256 to the progress count. The walk counts as finished once that count plus 256 exceeds the helper's walk total; advice then continues into the row scan (#694). |
| `history_read_ahead_connections` | 8 | **Module const** `HISTORY_READ_AHEAD_CONNECTIONS` in `pe-bootstrap`'s `cache_migration/incremental/history_read_ahead.rs` (not a TOML/env key). Maximum private read-only receipt readers per full history-proof walk; advice only, released before the walk returns (#873). |
| `history_read_ahead_cache_kib` | 2,048 (2 MiB) | **Module const** `HISTORY_READ_AHEAD_CACHE_KIB` in the same module. SQLite page-cache budget per reader, not a process-memory ceiling; overflow cursor indexes and connection/thread overhead are additional (#873). |
| `history_read_ahead_chunk_bytes` | 65,536 (64 KiB) | **Module const** `HISTORY_READ_AHEAD_CHUNK_BYTES` in the same module. One reused incremental-BLOB buffer per reader for both JSON columns (#873). |
| `history_read_ahead_lead_generations` | 8 | **Module const** `HISTORY_READ_AHEAD_LEAD_GENERATIONS` in the same module. A generation starts only below verifier position plus this lead; a scheduling bound, not a bound on reclaimable kernel page cache (#873). |
| `activity_recoverable_retry_secs` | 30 | **Module const** `ACTIVITY_RECOVERABLE_RETRY_SECS` in `pe-bootstrap`'s `cache_migration.rs` (not a TOML/env key). Seconds between in-place retries of a recoverable read failure (transient transport or venue rate limit) under an enabled wallet budget; the venue's own `Retry-After` is honoured when longer. |
| `activity_wallet_mismatch_max_attempts` | 3 | **Module const** `ACTIVITY_WALLET_MISMATCH_MAX_ATTEMPTS` in `pe-bootstrap`'s `cache_migration.rs` (not a TOML/env key). Total attempts, including the initial read, on wallet mismatch under strict wallet binding (a page in acquisition 3 or earlier and legacy reads; acquisition 4 keeps another wallet's rows as evidence). Retry the same window (whole history for legacy reads) after `activity_recoverable_retry_secs`, with both the wait and retry bounded by the wallet acquisition deadline when enabled. Exhaustion retains the wallet-mismatch exclusion; no other parse or identity failure is retried by this policy. |
| `reconciliation_rate_limit_retry_secs` | 1 | **Crate const** `RECONCILIATION_RATE_LIMIT_RETRY_SECS` in `pe-source-polymarket-public` (not a TOML/env key). HTTP 429 `Retry-After` at or below this is waited out inside `reconciliation_rate_limit_max_retries` by these readers only: the service's Data-API reconciliation fetcher and `pe-bootstrap cache-populate-activity-v2` (#588; on Forge every such answer otherwise ended the collection with exit 75, nine times on 2026-09-17, seven of them between 12:01:08Z and 12:44:24Z), and winner discovery's participant `/trades` reader (#800; one such answer otherwise ended the source for the cycle, in generations 27 and 28). Every other fetcher returns 429 to its caller unretried |
| `reconciliation_rate_limit_max_retries` | 10 | **Module const** `RECONCILIATION_RATE_LIMIT_MAX_RETRIES` in `source-polymarket-public::fetcher` (not a TOML/env key). Per-page short-429 retries for the opted-in readers named under `reconciliation_rate_limit_retry_secs`, independent of `polymarket_max_retries`; neither budget resets or consumes the other. Ten one-second waits span a venue rate window and are cheaper than the approximately two-minute supervised restart reported on Forge (#588). Persistent short 429s return `SourceError::RateLimited` on the eleventh rate-limited response. Every attempt still reserves a rate-gate slot; non-opted-in and long-429 behavior is unchanged. |
| `trade_reconciliation_concurrency` | 3 | **Module const** `TRADE_RECONCILIATION_CONCURRENCY` in `service::trade_poller` (not a TOML/env key). Bounded in-flight poller operations: one urgent wallet reconciliation, one backstop or daily-boundary operation, and one anchor refresh or refresh retry. A wallet has at most one operation across all three slots. A queued or selected refresh never excludes a websocket obligation; validation yields before install handoff unless the wallet must re-anchor and no daily boundary is pending (it cannot admit new copy decisions while flagged, and a busy wallet's full-history baseline would otherwise never finish), while a sent install retains wallet ownership through acknowledgement. An unflagged refresh is also cancelled before handoff when an admission with wallets waits for the shared bracket lock, logging `routine refresh yielded to a waiting admission`; while one runs and the poller is scheduling (not draining after a failure or shutdown), it rechecks at least every `trade_poll_interval_secs`, so the cancellation starts within one interval. The admission takes the lock once the refresh unwinds and any earlier holder in line finishes; a flagged refresh and a sent install are never cancelled for an admission. A backstop visit yields to a new same-wallet obligation after any sent bucket commit is acknowledged. Only completed visits count toward poll health; a wallet held by refresh is deferred to the next round. |
| `polymarket_channel_capacity` | 256 | Bounded mpsc channel capacity between trade poller and orchestrator |
| <a id="trade_poll_interval_secs"></a>`trade_poll_interval_secs` | 30 | Seconds from completion of a Polymarket backstop round to the next round. The installed `smoke-test/service.toml` sets a 5 s wait. Boot resolves the Rust default, then the TOML value, then the `PE_TRADE_POLL_INTERVAL_SECS` override. Trigger-driven urgent wallet reconciliation wakes without waiting for this cadence and runs alongside backstop and refresh work under `trade_reconciliation_concurrency`. Duplicate triggers coalesce and a wallet never has overlapping operations. With the activity websocket enabled, periodic polling remains the always-on correctness backstop. |
| `polymarket_activity_ws_enabled` | false | #530: websocket-primary trade observation via the officially listed real-time data endpoint whose activity subscription and payload are published by the first-party client, without published completeness, uptime, ordering, continuity, or resume guarantees (`docs/15` entry + re-check policy). #546 runs `activity_ws_reader_count` independent readers per process. Boot-owned; false = poll-only, byte-identical to pre-#530. With websocket mode on, REST observations older than the copy budget still fail closed; websocket-off bypasses these age checks. Reverse-order rollback still requires publishing and applying a Δ=20 batch before disabling websocket mode. After the #705 durable reader boundary, recover forward with a compatible binary. |
| `copy_latency_budget_secs` | 120 | #530/#546/#588/#710: while websocket-primary, strict `age > budget` rejects copying from either REST poll or activity websocket at the early admission gate and shared pre-dispatch gate (`no_copy_dispositions`: `stale_fallback_past_copy_budget` / `stale_activity_ws_past_copy_budget`). Continuation 5 freezes `PaperFreshnessPolicy { activity_ws_enabled, copy_latency_budget_secs }` at bucket commit and uses the earliest verified bound source time. Its final paper-only freshness decision at the Prepared boundary records the precise `paper_prepared_staleness_gate` clock; expiry becomes `paper_stale_before_prepared`, consumes the entry, and releases staged live targets with a no-fill paper outcome. Older continuations keep their frozen budget. The ranker Δ stays 2 s by owner decision. |
| `activity_ws_reader_count` | 3 | #546: independent activity-websocket reader connections per `pe-service` process, each owning its socket and reconnect backoff; two survive the measured connection-local silent failure. Code constant in `source-polymarket-public::activity_ws` |
| `activity_ws_normalized_activity_timeout_secs` | 30 | #546: a reader with no normalizer-accepted activity row for this long is not live — while reading it drops its socket at the deadline and re-dials after its own backoff (1, 2, 4 … 60 s, reset only by a normalized row); while blocked on a full fan-in send it keeps the socket and its retained row, derives non-live in health, and drops only after that frame drains. Acknowledgements, keepalives, control frames, unrelated topics, envelope errors, and parser-rejected payloads never refresh it (they advance wire health only). Readiness: 0 live readers or a poisoned sink ⇒ `activity_ws_unavailable`; exactly 1 ⇒ `activity_ws_redundancy_degraded`; unavailable + unhealthy poll ⇒ `copy_admission_blocked` |
| `poll_unhealthy_error_streak` | 3 | #530: consecutive all-error poll rounds at which the REST source counts unhealthy. A successful round resets the streak. |
| <a id="poll_round_stale_secs"></a>`poll_round_stale_secs` | `max(90, 3 × trade_poll_interval_secs)` | Shared boot-resolved REST health and frame admission bound in seconds, saturated at the signed integer maximum. REST health compares the age of the last successful round, or the age since the poller started its first round while success is pending. Equality passes. This is a derived value. |
| `polymarket_clob_base_url` | `https://clob.polymarket.com` | Polymarket CLOB REST API base URL for order submission and status polling |
| `polygon_receipt_rpc_url` | `https://polygon.publicnode.com` | Boot-owned, key-free Polygon JSON-RPC endpoint used only for ordinary-live receipt finality. `ServiceConfig` field set by `PE_POLYGON_RECEIPT_RPC_URL`; the code default is owned by [`default_polygon_receipt_rpc_url`](../crates/service/src/config.rs). |
| `polymarket_clob_min_interval_ms` | 200 | Minimum interval between CLOB requests (5 req/s sustained limit per rate-limit table above) |
| `polymarket_clob_poll_interval_ms` | 100 | Interval between GET /order/{id} polls while waiting for terminal status |
| `clob_book_request_timeout_secs` | 5 | Fixed `crates/service/src/clob_book.rs` constant `CLOB_REQUEST_TIMEOUT_SECS` (no env override): per-request timeout for public CLOB `/book` reads shared by the copy decision and liquidity-capture snapshot worker. The decision runs on the fill hot path under its own whole-fetch `clob_book_hot_path_timeout_secs` budget and fails closed on timeout; the snapshot worker degrades to a partial snapshot. Reuses `polymarket_clob_min_interval_ms`. |
| `absorbable_depth_bps` | 100 | Fixed `crates/service/src/snapshot_worker.rs` constant `ABSORBABLE_DEPTH_BPS` (no env override): ask-depth band for `absorbable_usd_100bps` (issue #350 WS2 PR-H). Σ price·size over ask levels priced within this many basis points of the best ask. 100 bps = 1 %; baked into the column name `absorbable_usd_100bps`, so it is a constant rather than an operator knob. |
| `reconciliation_page_limit` | 500 | Historical v1 **module const** in `source-polymarket-public` (not a TOML/env key). Fixed page size for the #544 activity and current-position proof readers; retained for recorded v1 pages after retirement. Current pe-service uses the [v2 contract](#data-api-v2-contract-pe-service-phase-1). |
| `activity_max_offset` | 5,000 | Historical v1 **module const** in `source-polymarket-public` (not a TOML/env key; v1 retired). For recorded v1 reads, a full terminal `/activity` page at this offset is split at an integer-second boundary; a still-full one-second terminal window is typed-incomplete and blocks reconciliation (#544). No v2 offset ceiling. |
| `positions_max_offset` | 10,000 | Historical v1 **module const** in `source-polymarket-public` (not a TOML/env key; v1 retired). For recorded v1 reads, each explicit `redeemable=false` and `redeemable=true` current-position partition is walked independently through this offset. A full terminal page is typed-incomplete (#544). No v2 offset ceiling. |
| <a id="anchor_refresh_secs"></a>`anchor_refresh_secs` | 3,600 | **Module const** `ANCHOR_REFRESH_SECS` in `service::trade_poller` (not a TOML/env key). Seconds between best-effort per-wallet position re-anchors and the refresh-only cooldown for every terminal `Deferred`. Refresh deadlines use monotonic time captured immediately after terminal completion, before coordinator handling, and gate normal selection, retry selection and queued launch. Successful anchoring clears the refresh deadline; cancelled, skipped and unstarted work create none. A queued wallet still busy or holding activity obligations when the next backstop round ends yields its turn to the next due wallet and comes round again with the cursor. Cooldowns survive membership/ranking-batch changes and reset on restart. Admission uses [`admission_retry_secs`](#admission_retry_secs). An owner-selected operational default, not a calibrated value. |
| <a id="feed_history_skew_secs"></a>`feed_history_skew_secs` | 60 | **Module const** `FEED_HISTORY_SKEW_SECS` in `service::trade_poller` (not a TOML/env key). An obligation read starts this many seconds before the earliest unresolved feed observation's own second. The venue's history can stamp a trade earlier than the feed did: feed minus history was −2 to +9 s over 14,115 trades with one feed timestamp each (2026-10-08 to 10-10). Without the margin, a history row already behind the cursor never binds its observation, and the observation holds every later bucket of the wallet. Extra rows inside the margin route under the existing stored, twin, late and revision rules. An operational margin, not a calibrated value. |
| <a id="admission_retry_secs"></a>`admission_retry_secs` | 300 | **Module const** `ADMISSION_RETRY_SECS` in `service::watchlist_admission` (not a TOML/env key). Base of the in-memory cooldown from a `WalletTransient` bracket failure's monotonic completion time until the wallet becomes eligible again (#749): after a wallet's n-th consecutive counted failure the cooldown is this value × 2^(n−1), capped at [`admission_retry_max_secs`](#admission_retry_max_secs) (`admission_retry_after`). A counted failure is a `WalletTransient` deferral of a started bracket in boot or maintenance admission (validation or anchor install, including one carried by a `Shared` abort); fence-check, seed, proof-capture and apply-time deferrals and re-parkings do not count, and the capacity worker neither counts nor reads cooldowns. Boot's `boot_transient_retry_at` in `main.rs` records a first failure and the maintenance loop seeds its count from boot's cooldowns; runtime maintenance's `BatchSync::completed` counts and `park_persistent` applies the cooldown. Each counted failure logs `admission retry backoff` (`wallet`, `kind`, `consecutive_failures`, `retry_after_secs`). A wallet's count clears when it is in the live set at a maintenance tick's start, logging `admission retry backoff cleared`; counts and cooldowns survive ranking-batch changes and reset on restart; successful preparation clears the wallet's cooldown but not its count. |
| <a id="admission_retry_max_secs"></a>`admission_retry_max_secs` | 21,600 | **Module const** `ADMISSION_RETRY_MAX_SECS` in `service::watchlist_admission` (not a TOML/env key). Cap of the doubled admission cooldown in [`admission_retry_secs`](#admission_retry_secs) (#749). An operational default, not a calibrated value. |
| `bracket_identity_chunk_retry` | 4 additional retries; waits of 2, 4, 8 and 16 s | Compiled retry schedule in `service::asset_identity` (`resolve_historical_for_bracket` / `resolve_inner`), not a TOML/env key. An admission bracket retries a chunk whose fetch exhausted the fetcher's transient retries; each retry passes through the shared rate gate. Rate-limited, fatal, parse and recording failures receive no additional chunk retry. The poller's `resolve_live` retains one attempt per chunk, including the fetcher's own retry policy. |
| `asset_identities` | Installed activation binding | Additive paper-state cache keyed by `(generation, token)`, with a non-unique index on `(generation, condition_id, outcome)`. Generation is canonical JSON of the installed migration activation tails, stable across restarts; first-migration boot stays memory-only. Resolution checks memory, then an indexed lookup for requested misses in this generation, then Gamma (open before closed). One resolver mutex serializes one fetch attempt for a miss chunk of at most `gamma_batch_size` tokens or conditions: recheck memory and the table (or the completed-condition memo for discovery), fetch open before closed leftovers, verify and compare intersecting original pages, save, then release. Transient bracket retry backoff sleeps with the mutex released; each retry reacquires it and rechecks memory and the table before fetching remaining misses. Original pages are authenticated once per distinct receipt within a request. The mutex is first-in, first-out: a waiting live lookup can be preceded by one fetch attempt from each caller already queued, while each caller releases it between attempts and chunks. Rows contain token, condition, outcome, original source-log sequence and canonical page hash; identities and provenance are rebuilt from those columns. Before restore, each original page is read once through the receipt index and authenticated against its envelope hash, source/schema/parser/content-type contract, canonical hash and the existing Gamma identity verifier. Invalid rows are deleted and fetched again; valid rows retain original provenance. Every verified market's tokens are saved, siblings included. Before using fresh identities, the verifier checks fresh pages together with original pages intersecting by token or condition. Synchronized boot pages retain raw bytes, evidence and receipts until `boot.extend` indexes them. A conflict evicts every involved condition's identities, including cached siblings, and commits independent `meta` markers keyed by `rejected_asset_condition:<generation>:<condition_id>`, whose value is the conflict page's receipt sequence. Rows stay available as evidence; all tokens of a marked condition remain unverified across restarts, even when it has no row of its own. Memory hits check the rejected-condition set; table and Gamma identities check the condition marker before entering memory. Non-conflicting progress before a failed chunk is kept while the original error still rejects admission. Missing token identities are never saved. A completed open-and-closed lookup records absent tokens in `meta` under `absent_asset_token:<generation>:<token>`, with the last recorded page's receipt sequence; failed lookups record no absences. Historical bracket and anchor/re-entry lookups return marked tokens as unresolved without Gamma requests, including across restarts. Live frame and decision lookups ignore absence markers and can discover later listings. Authenticated identities take precedence over absence markers. Rejected-condition markers remain authoritative for both lookup purposes. Observed tokens of rejected conditions also retain `rejected_asset_token:<generation>:<token>` markers with a recorded receipt sequence, committed with the condition markers; historical lookups skip these tokens even when ambiguity left no identity row. Foreign generations neither satisfy lookup nor block insertion. Every mutation commits before acknowledgement at boot and runtime. `PaperStateDb` holds its connection mutex across an autocommit check and its own short transaction, with at most `ASSET_IDENTITY_INSERT_LIMIT` rows per statement (matching `gamma_batch_size`). Rejection and absence markers commit with their accompanying row changes. While a bracket batch is open, the resolver releases the connection mutex and retries asynchronously every 10 ms, failing after 30 s without acknowledging identities. No boot buffer, existing-data migration or backfill. |
| `bracket_concurrency` | 4 | **Module const** `BRACKET_CONCURRENCY` in `service` (not a TOML/env key). Maximum wallet brackets in flight at once during the boot bracket and runtime admission batches (#555 addendum D9). Chosen from the measured per-wallet peak of ~304 MB resident on the largest wallet against the then 2 GB production host (8 GB since). Boot's direct bracket reads full history three times; every runtime bracket (admission, re-entry, refresh) reads one full baseline, then three stability reads from the baseline's fixed end minus `REENTRY_HISTORY_OVERLAP_SECS`, as defined by the [Copy-entry gate](#copy-entry-gate-first-ever-buy-entry-issues-290-339). |
| `redeem_residual_limit_atomic` | 100 | **Exclusive module const** `REDEEM_RESIDUAL_LIMIT_ATOMIC` in `position-ledger` (#557). A REDEEM underflow residual of 1..=99 atomic units clamps the position closed and is recorded in the version-3 effect document; 100 or more drops the resolved market under [classifier 6](#history-format-3-and-classifier-6-739). `ShareAmount` has six decimal places, so 100 atomic units equal one ten-thousandth of a position: the limit is one four-decimal `/positions` reporting quantum and accepts venue-display quantization residue without hiding a full reported quantum. SELL and MERGE remain strict, and the tolerance cannot stack within a bucket. |
| `rehearsal_quiescence` | production unit policy at run time | The #545 rehearsal reads the production `pe-service` unit's `TimeoutStopSec` as its exact quiescence bound and requires `KillSignal` to be SIGINT, the signal handled by the service. The harness owns no separate numeric shutdown bound (#586). |

### Data API v2 contract (pe-service, phase 1)

Data API v1 is retired; verification provenance is in
[`15-SOURCES.md`](15-SOURCES.md#data-api-v2-retirement-and-contract-phase-1).
The host remains `polymarket_base_url` above. Both pe-service first pages set `limit=1000`;
subsequent pages omit `limit` and send `cursor` equal to the preceding raw `next_cursor`,
re-sending the same wallet anchor, filters, bounds and sort on every page. Requests never send
`offset`; the response's `pagination.offset` is cosmetic.

| Surface | Path | First-page filters (plus the shared limit above) |
|---|---|---|
| Activity | `/v2/activity` | `user=W&type=TRADE,SPLIT,MERGE,REDEEM,CONVERSION&start=S&end=E&sort_direction=DESC` |
| Positions | `/v2/positions` | `user=W&status=OPEN&filter_type=TOKENS&filter_amount=0&include_archived=true&sort_by=TOKENS&sort_direction=ASC` |

Activity wire bounds are inclusive epoch seconds: internal `(start, end]` sends `start + 1`,
never below 1, and full history sends `start=1`. Ordering is keyset `(block_timestamp, sequence_id)`; the cursor
binds the direction. Fields are snake_case; `token_id` supplies the activity asset identity.
The former `market` query becomes `condition`, with at most 20 distinct condition ids.

The positions route unifies the former position surfaces with statuses
`OPEN | REDEEMABLE | REDEEMABLE_LOST | MERGEABLE | CLOSED`. `OPEN` is the default superset,
including settled-but-unredeemed positions, so one walk replaces both v1 `redeemable` partitions.
`filter_type`/`filter_amount` replaces `sizeThreshold`. Holding size is `current_size`, never
lifetime `total_size`; `redeemable` and `negative_risk` remain required evidence. Wallet checks,
verified token identity, exact amounts, duplicate rejection and the semantic position hash retain
their existing meaning.

A **complete v2 cursor read** requires `{data: [...], pagination: {limit, offset, has_more,
next_cursor}}` on every page, with `data` an array. Economic rows retain their original numeric
lexemes. Missing or null `data`, or invalid pagination, is incomplete evidence: record the page
where recording applies, but advance no cursor and install no anchor. Complete means exactly one
terminal page whose raw `has_more` is false and `next_cursor` is null; contradictory flags fail.
Authentication checks acquisition order, exact request URLs and cursor links, bounds, row counts,
anomalies and both page hashes against the raw bodies. Repeated cursors, reordered or omitted
pages, pages after termination and mixed v1/v2 reads fail. V1 offset ceilings, window splits and
saturated-second rules apply only to historical v1 activity page-evidence schema 2.

V2 activity uses **page-evidence schema 3** (v2 cursor page); the activity row schema and parser
remain 2. Evidence adds optional boolean `has_more` and string `next_cursor`, omitted when absent, preserving
v1 evidence bytes and receipt digests. Evidence `offset` equals raw `pagination.offset`, and
`request_url` includes the cursor. Service verifiers require the evidence values to equal those
reparsed from the raw page. V2 positions use **position-proof schema 2**, with `partition = None`.
Recorded generation selects the format; v1 bare-array parsing and historical hash formats and
domains are unchanged.

Live-inventory request descriptors are versioned with the response parser. **Parser 1** retains
the v1 `redeemable=` family and request offset. **Parser 2** uses the `status=OPEN` family and
descriptor offset equal to the zero-based page index, retaining the exact ordered query including the cursor
in `SanitizedHttpRequestDescriptor`. Retained-response validation and both replay paths dispatch
by parser version and reject mixed generations within a walk.

Phase 1 covers pe-service activity and positions; bootstrap callers migrate in phase 2. Stopped
canaries and other deferred v1 consumers still fail if started against the retired routes.

### Non-executable activity-row anomalies (#822)

The shared REST API offers four `ActivityRowAcceptance` modes. `mapping_relaxed()` is true
only for `Acquisition3` and `Acquisition4`; `salvage_enabled()` is true only for
`StrictWithAnomalies` and `Acquisition4`; `foreign_wallet_enabled()` is true only for
`Acquisition4`. Every pe-service activity read selects
`StrictWithAnomalies`: all seeder modes (installed and migration boot, admission and refresh) and
the poller. Forge's activation is [identity 5, acquisition 4 and classifier
7](#identity-5-acquisition-4-and-classifier-7-822). The websocket parser remains strict.

An anomaly-enabled parser validates wallet (including an optional requested-wallet match except
under the acquisition-4 foreign-evidence contract), timestamp, type and transaction hash before
interpreting lexeme-preserved outcome and numeric fields. It
retains `Price::new` rejection as `price_out_of_range`, REST outcome-mapping failures (including
numeric indices outside `u16`) as `unmapped_outcome`, and `ExactDecimal` rejection of `price`, `size`
or `usdcSize` as `unrepresentable_decimal`. Unsupported defects, including independent defects on
the same row, still fail the whole page. Missing numeric fields and parsed decimals rejected by
`ShareAmount` or `CollateralAmount` are unsupported. Unquoted JSON numbers outside
`serde_json::Value`'s range fail inside the parser; quoted numeric text has no such JSON-range
restriction. Zero-share/combo exemptions apply only to type-specific requirements, after outcome
parsing; the valid outcome sentinel retains its existing meaning.

`ActivityRowAnomaly` carries exactly `row_index` (zero-based page index), `kind`, `field` (source
wire name), `wallet`, `source_time` (`SourceTimestamp` RFC3339), `activity_type`, `transaction_hash`,
optional `condition_id`, `asset` and `side`, `is_combo`, and `raw_row_hash` (lowercase BLAKE3 of the
exact row bytes). It has no executable price, quantity or outcome semantics.
`NormalizedActivityWindow` and `ReconciliationPageEvidence` retain `anomalies`, defaulted when
absent and omitted when empty, preserving historical serialized bytes and hashes.
`CompleteActivityRead.anomalies` is in-memory only. Saturated segments retain anomalies in page
evidence only; admitted read anomalies come from completed terminal segments.

`parse_activity_response_with_acceptance`, `parse_activity_row_with_acceptance` (optional requested
wallet, returning `ParsedActivityRow::Row` or `Anomaly`),
`fetch_complete_activity_with_acceptance`, `fetch_activity_window_semantic_with_acceptance` and
`activity_window_end_with_acceptance` expose caller-selected acceptance. Existing entry points keep
their Strict defaults; ascending lookup and unsplit walk helpers keep Acquisition3.
`fetch_complete_activity_semantic` retains its explicit mode. Source-row page counts, bounds,
termination, saturation and split minima include anomalies; `aggregates()` and `buckets()` remain
aggregate-only. Consumers must explicitly merge aggregate and anomaly seconds.

Service page envelopes select both producer generation and replay parse mode through
`activity_page_generation`:

| Envelope schema | Generation | Parse mode | Recording producer |
|---|---|---|---|
| 2 | Historical (v1) | `Strict` | Migration boot (recorded pages only) |
| 3 | Committed (v1) | `Strict` | Poller (recorded pages only) |
| 4 | Committed (v1) | `StrictWithAnomalies` | Poller (recorded pages only) |
| 5 | Historical (v1) | `StrictWithAnomalies` | Migration boot (recorded pages only) |
| 6 | Historical (v2) | `StrictWithAnomalies` | Migration boot's activity and positions bodies |
| 7 | Committed (v2) | `StrictWithAnomalies` | Poller's activity bodies |

Schemas 2–5 retain their v1 meanings: only a successfully parsed activity page containing an
anomaly used its producer's anomaly schema; healthy, empty, positions and unparseable pages kept
the original schema. New v2 recordings use the v2 producer schema regardless of page contents,
with the same source id and envelope row parser version; raw bodies append before parse. The
[v2 contract](#data-api-v2-contract-pe-service-phase-1) defines page evidence separately.
Continuation-generation matching is unchanged. All service page verifiers retain historical
Strict failures and anomalies under their recorded schemas. Installed-boot, admission and refresh
seeder reads remain unrecorded, retaining hash-only page and anomaly-drop proofs in decision inputs.

The boundary predicate is unchanged: a v2 activity page preclassified with an anomaly durably
records `meta.scope_drop_boundary_unix` before append, first write wins. Healthy, empty, positions,
malformed and wallet-mismatched pages create no marker. A marker failure prevents append and read;
parse failures still fail the read.

`ActivityAssetMapping::from_rows_with_anomalies` includes anomaly ordinary/combo classification,
registers anomaly assets without stamped outcome identity, and retains anomalous SPLIT/MERGE
conditions for metadata-backed held-position discovery, including asset-less rows.
`CompleteActivityRead::asset_mapping` delegates to it. Metadata verification and conflict checks
still apply; `from_rows` retains its existing behavior.

`classify_scoped_second_with_anomalies` and `classify_scoped_historical_second_with_anomalies`
accept anomaly slices alongside records and explicit wallet/source second, including empty records.
Every anomaly must match that wallet and second. Resolved anomalies produce cumulative inclusive
`unrepresentable` scope problems; unresolved anomalies enter `ScopedSecond.ignored` as evidence ID
and activity type. They never enter `apply`, `decisions` or `consumed`. The public
`activity_row_anomaly_trigger` derives a `SourceTradeId` by prefixing the exact raw-row hash with
`ACTIVITY_ROW_ANOMALY_NAMESPACE` (`activity-row-anomaly:v1:`), separate from group identity.
`resolve_anomaly_scope` reuses condition-first, verified-token-second scope resolution; only
CONVERSION and unknown activity types can resolve to an event. Existing classifiers pass empty
anomaly slices and retain their behavior. A second remains unscored only for a new resolvable drop
or a certified drop starting there, under the [shared scoped rule](#history-format-3-and-classifier-6-739).

Service `wallet_scope_drops` persists the shared `unrepresentable` cause as the local
`unrepresentable_activity_row`, with proof exactly `{page_raw_hash, page_row_index, raw_row_hash,
kind}`: the raw page's BLAKE3 hash, the zero-based row index, the exact raw-row BLAKE3 hash and the
anomaly kind. `source_trade_id` is the anomaly evidence trigger, never an executable group identity.
An anomaly-only second commits its drop or ignored outcome, exact observation retirements and
cursor atomically without a fabricated aggregate, mutation, gate or decision. The wallet remains
admitted and later healthy scopes can copy. The
[scope-drop compatibility boundary](#history-format-3-and-classifier-6-739) also covers recorded
anomaly pages.

### Causal re-anchor and rehearsal rules (#557)

**Late-group scope drops (#823).** A previously unseen effective position mutation arriving at or
before an already-committed source epoch drops only its wallet's resolved market or neg-risk event
from its own second. Partially recorded seconds follow the same scoped rule. Raw-only late records
drop nothing and consume no history; covered late effects retain `anchor_covered_late`, stay unapplied
and keep anchor balances and history repair. None requests a wallet-wide re-anchor. An all-twin
bucket remains unchanged: outcome restamps whose unattributed member rows reproduce a recorded
group's id and semantic revision (and whose outcome agrees with a recorded trade correction) are
recorded `raw_only`, with no ledger, first-entry history, re-anchor or fence effect, including under
anchor coverage and beside exact recorded groups. In feed correlation, a twin listed beside its
recorded original counts with it as one candidate, so an `activity/trades` observation stamped
like neither binds the original. An observation of either stamp of a pair first seen together
(neither recorded), or one fitting genuinely distinct candidates, drops the observation's effective
market from the earliest observation/candidate second. Its exact retirement commits with that drop
before later buckets run; without an effective market it is retired and counted. Without a feed
observation, such a pair keeps ordinary routing. Position brackets recognize twins the same way. A routine refresh's preflight permits proven twins; a
twin first recorded in a later stability walk keeps the existing bounded retry. A twin mixed with a genuinely new
group follows the scoped rule for its new records. A changed revision drops its original applied
market, if any, and its revised non-raw-only resolved scope. No-scope revisions stay `raw_only` and
are counted, without consumption or problem-second demotion. The wallet stays followed.

Known-condition `RequiresAnchor` redemptions and TRADE/REDEEM combos reaching ordinary routing
record `raw_only` without a wallet re-anchor. An unexpressible redemption leaves that resolved
condition's balances and first-entry history unchanged until the next successful anchor; routine
refresh deferrals can postpone replacement. Unknown-condition redemptions, conversions, unknown
effects, invalid mappings and arithmetic anomalies use [classifier 6](#history-format-3-and-classifier-6-739).
Only classifier errors or failure to apply its returned mutations fence the wallet as integrity
failures. Existing fences and their recovery, `identity_unresolved` re-anchors and pre-upgrade
re-anchor flags retain their behavior.

Missing-group confirmation retries add no interval: the attempt becomes eligible when its read
completes, and the single urgent slot selects the least recently launched eligible wallet. Control
acknowledgement retains the slot, wallet exclusivity and the attempt deadline remain, and every
request uses the existing shared reconciliation gate and 429 policy. Only forced refresh reads keep
the next-whole-second wake; periodic work retains its cadence. A held urgent slot adds no retry wake.

**Installed-boot anchor reuse.** An ordinary installed boot reuses a wallet's `leader_positions`
mirror only when the wallet is unfenced and history-complete, has a delivery cursor and non-null
activity cutoff, has an installed anchor regardless of age, and has
`reanchor_required = false`. Any failed condition selects the wallet for `validate_direct`.
The durable `position_anchors` proof selected by coverage must also retain all three full-history
activity walks: each walk includes its original page-zero request with exclusive start zero and
that walk's fixed end. A proof can instead retain a full `baseline_walk`, as every runtime
bracket's does, with that page-zero evidence plus three tail walks whose page-zero starts are at
or before the baseline's fixed end and whose ends equal their own fixed ends. Split pages keep
their narrower bounds.
Missing or older proof shapes,
including omitted-start walks, require validation even when an old completion flag is true.
`position_validation_current` is not a reuse prerequisite: ordinary activity can delete that
temporary projection without deleting the durable anchor. Only reused wallets and wallets accepted
by direct validation can enter the boot universe; a deferred walk cannot reuse an old complete flag.
When Supabase is configured and `maintenance_interval_secs` is positive, an ordinary progressive
boot skips validation waves if a post-Start membership record has replayed, even when all anchors
are stale. Reusable stale anchors stay live while the unchanged runtime refresh rechecks them in
the background. Structural members that fail the reuse conditions await runtime admission, whose
first maintenance tick runs at startup. Without that record, an eligible reused wallet still skips
fresh boot validation;
otherwise boot validates `BRACKET_CONCURRENCY`-sized waves until a wallet passes the final fence,
durable-history and acceptance filters. A successful bracket without seeded history does not stop
the waves. Migration, `--exit-after-anchors` and disabled maintenance retain complete validation.
Remaining structural members await runtime admission.
When a required `validate_direct` walk fails, boot defers every wallet-scoped failure class plus
the legacy deferral predicate (including the invalid-price row observed in #594, transient and
rate-limited source reads). Only accepted wallets install anchors atomically, and only their seeded
history promotes to complete. Deferred wallets stay unvalidated for runtime admission; a wallet
reused on an installed anchor is not re-read at boot. Shared infrastructure and consistency failures
outside the legacy predicate retain their boot failure policy. Venue refusals, rejected venue replies
and venue-origin identity failures follow the wallet-transient admission policy below; deferred
wallets await runtime admission. Boot still refuses zero eligible wallets unless a post-Start
membership record was replayed. A deferred refresh warns with wallet, kind and error, keeps the
current anchor usable under existing eligibility rules and starts the refresh-only cooldown (#597).
A deferred routine refresh still gets its immediate incremental follow-up; success consumes that
reconciliation marker and queues a cooldown-gated refresh retry. Urgent scheduling and ordinary data-read retries retain their existing behavior;
venue-origin identity failures keep their reconciliation obligations for retry.

**Rehearsal isolation.** A #557 rehearsal uses a copy of production durable state at dedicated
paths, an exclusive loopback bind, and a complete environment that explicitly sets `PE_BIND` plus
every state/log/history path override. It talks to the real read sources but puts the Supabase
publishable key in `PE_SUPABASE_SECRET_KEY`; no service-role key may exist in its environment or
process. The database privilege matrix and representative refused HTTP canaries prove that every
reachable service write site remains unavailable. Isolation is an operational credential/path
boundary, not an application mode or write-suppression code path.

**Generation verification.** A #557 generation reaches `verified` only on the ranking batch frozen in
`prechecked`, with `status.json.updated_at` newer than the recorded systemd invocation's
`ActiveEnterTimestamp`. The signed-in site check is a recorded operator confirmation because Google
single sign-on prevents automation: the activation manifest stores `site_confirmed_by` and
`site_confirmed_at`, and non-interactive driver runs require `--site-confirmed` before Forge is restored.

### Isolated Polymarket V2 canary (`pe-service-live-canary`)

The canary is a boot-frozen campaign role, not an `ExecutionMode` or promotion state. It is
installed inactive and remains isolated from ordinary `pe-service`, whose #508 path instead uses
per-account sealed credentials and ships dark until an account is armed. The dedicated canary actor
owns its credentialed client, one mode-0600 event log, command serialization, reservation, one-shot
POST, reconciliation, and recovery.

| Key | Canonical value | Meaning |
|---|---:|---|
| `canary_command_queue_capacity` | 1 | Capacity of the normal actor mailbox; saturation rejects before acceptance. |
| `canary_post_timeout_secs` | 10 | Total budget for the one allowed POST attempt; timeout is ambiguous and closes admission. |
| `canary_reconciliation_timeout_secs` | 30 | Budget for one authenticated reconciliation pass. |
| `canary_reconciliation_interval_secs` | 30 | Non-overlapping observation cadence while armed or closed with unresolved state. |
| `canary_ranking_max_age_secs` | 21,600 | Maximum age of the one strictly matched Supabase ranking batch used for organic admission (6 hours). |
| `canary_shutdown_work_deadline_secs` | 40 | Signal-to-work cutoff for POST completion and the one designated final reconciliation; the final 5 seconds are reserved for durable terminal state/status. |
| `canary_shutdown_deadline_secs` | 45 | Application drain deadline; systemd's 50-second guard is outer-only. |

Campaign financial limits and eligibility are canonical in
[`19-WINNER-FOLLOW-STRATEGY.md`](19-WINNER-FOLLOW-STRATEGY.md#isolated-polymarket-v2-canary).

### Ordinary multi-account live execution (`pe-service`, issue #508)

#### Polymarket live BUY routes

The repository's `CTF_EXCHANGE_V2`, `NEG_RISK_CTF_EXCHANGE_V2`, and `v2.rs` names come from the
older CTF exchanges with EIP-712 domain `"2"`. Polymarket Protocol V2 markets use ExchangeV3 with
domain `"3"`. Ordinary live selects the route from Gamma's retained market `version`.

| Gamma version | Trading IDs | Exchange |
|---|---|---|
| `v1` | `clobTokenIds` | Standard or negative-risk CTF |
| `v2` | `positionIds` | ExchangeV3, for binary, non-negative-risk markets |

The CLOB server's `/version` describes the API server. The route is reconstructed from recorded
evidence in replay. See [admission and signing](08-VENUE-POLYMARKET.md#ordinary-live-buy-foks).

For the supported Protocol V2 exponent-one fee schedule, signed principal times the compact CLOB
taker rate, rounded up to the fee quantum, bounds the FOK fee even below the walked ask. Monetary
caps, free pUSD, and the admitted spender's allowance each cover principal plus reserve. A missing
spender allowance counts as zero. Expected-price economics use the expected fee.

#### Dispatch, custody, and reconciliation

| Key | Canonical value | Meaning |
|---|---:|---|
| `site_service_ready_timeout_secs` | 2 | Server-side admin-page read of the configured loopback `PE_SERVICE_READY_URL` readiness endpoint. A timeout reports the service as unreachable; Request mode remains visible. |
| `live_accounts_stale_after_secs` | 120 | Accounts-snapshot freshness bound (#514): 4 × `config_poll_interval_secs`, the polled-source block threshold (see Source freshness defaults). While the last successful accounts poll is older than this (or never happened, or is future-dated), the service stages no new dispatch aggregates, pauses `pending` targets, and writes no effective-mode transitions; in-flight order recovery and redemption reconciliation are deliberately not gated. Module const `live_accounts::LIVE_ACCOUNTS_STALE_AFTER_SECS`. |
| `account_id` | `[a-z0-9_-]{1,32}` | Immutable lowercase account slug grammar, enforced by `core-types::AccountId` and `accounts.account_id`. |
| `dispatch_seed_retention_days` | 30 | Retain terminal dispatch aggregates for this many days after finalization, then prune seed and target rows together. |
| `live_redemption_surface_after_attempts` | 3 | Compiled threshold for surfacing an unresolved CTF redemption prominently. Router failures surface their typed reason on the attempt. |
| `live_order_request_timeout_secs` | 10 | Compiled `LIVE_ORDER_REQUEST_TIMEOUT_SECS` in `live_venue_adapter`: preparation, POST and cancel each have this budget. A timed-out POST becomes `Timeout` ambiguity, reconciled by signed order hash and never reposted; a timed-out cancel remains ambiguous for reconciliation. |
| `redemption_reconcile_cadence_secs` | 300 | Compiled `REDEMPTION_RECONCILE_CADENCE_SECS` in `live_fanout`; `redemption_cadence_secs` uses this cadence when no live account has custody work. |
| `redemption_retry_secs` | 30 | Compiled `REDEMPTION_RETRY_SECS` in `live_fanout`; reconciliation cadence while any live account has custody work, including zero-payout receivables. |
| Live external credit | `C − E` when reserved = `R` = 0 and `C > E` | `C` is authenticated pUSD collateral, `E` journal economic cash, `R` the receivable sum. `ensure_live_portfolio_marks_at` journals `CollateralCredited` with Daily-mark account and inventory evidence, re-derives, then requires `C + R == E`; otherwise that exact check stands. `ProjectionReducer` accepts only the exact `collateral_credit` result. Redemption custody accepts `C + (R − r) ≥ E` for the condition's receivable `r`, adding any surplus to `E`; a deficit fails. Credits raise cash and equity without changing the Baseline, the [absolute-loss floor](19-WINNER-FOLLOW-STRATEGY.md#canonical-risk-caps-single-source-of-truth), or latched halts. |
| External credit sources | venue payments or third-party transfers | [Polymarket taker rebates](https://docs.polymarket.com/programs/taker-rebates) pay daily at midnight UTC in pUSD to the trading wallet, with a minimum accrued payout of $1; level-up bonuses also pay pUSD. Any third-party transfer uses the same credit rule. |
| Zero-payout receivables | retained until custody | `ProjectionReducer` keeps every resolution in `receivable_by_condition`, including value zero. Losing positions redeem like winners. |
| CTF redemption retry | one unresolved family per account | `drive_redemptions` finishes the unresolved family before starting another. `redemption_needs_fresh_submission` retries an unidentified submission after its journaled request deadline and a Relayer-reported failure after its backoff. A known transaction keeps reconciling until confirmed or failed. |
| Router redemption | one submission attempt per family | A reservation without a durable Relayer ID reconstructs as unidentified. An in-flight ID can resume proof within the original attempt window. The collector enforces the shared monotonic request and polling budget. Strict replay checks the signed deadline and retained observation order. An unidentified reservation, failure or ambiguous proof yields a closed action and keeps new BUYs closed. See [live settlement and custody](19-WINNER-FOLLOW-STRATEGY.md#live-settlement-and-custody). |
| Redemption custody kind | NULL means `deposit_wallet` | `drive_redemptions` submits only for deposit-wallet custody. Any other `accounts.custody_wallet_kind` closes redemption with `redemption submission unsupported for <kind> custody`. |
| Live inventory equality | mask venue `redeemable` | `without_redeemable` masks the flag only for journal-versus-venue comparisons; raw-page-versus-record checks stay exact. The Data API can mark on-chain resolution before CLOB reports closure; redemption still waits for the journal's own resolution. |
| Live evidence stamp | later of clock and newest cited receipt | `stamp_after_evidence` stamps Baseline, Daily mark, resolution, custody and credit records. `require_evidence_before_stamp` rejects later-received cited evidence with `EvidenceAfterStamp`. Router identification, receipt transitions and custody also cap backdating at their predecessor and the latest retained response or transport failure. Pre-Baseline records are exempt from the cited-source stamp check. |
| Live journal views | decode once; apply at most once per view | `LiveJournal::open` decodes each record once; `LiveJournal::append` decodes each written frame before publication. `sync_live` applies each new record at most once to financial and recovery views; `ProjectionFold` does the same per UTC cutoff copy. Boot, retention, shutdown and offline integrity scans still read the file. |

### Paper trading state (`paper-state`, issue #282)

| Key | Default | Meaning |
|---|---:|---|
| `paper_state_db_path` | `./paper_state.db` | Path to the crash-safe paper-state SQLite mirror. Schema three stores quantities, principal, and fees as exact decimal strings and binds each financial mutation to its prepared sequence and `QualificationStarted` identity. It also durably owns reconciled activity revisions, first-entry evidence, terminal `decision_pending`, wallet fences with atomic causal clearance, cumulative `wallet_scope_drops`, position validations, and machine-owned migration metadata. |
| `gamma_base_url` | `https://gamma-api.polymarket.com` | Base URL for Polymarket Gamma market metadata and mark-price reads. Resolution payout evidence comes from the CLOB market endpoint. Shares the same 50 ms / 20 req/s rate limit as `bootstrap_gamma_min_interval_ms`. |
| `gamma_resolution_poll_interval_secs` | 120 | Legacy-named cadence for the service's CLOB resolution poll. The poll is limited to conditions with open unsettled positions; Gamma is not a payout authority. |
| `max_resolution_horizon_secs` | 86_400 (24 h) | `ServiceConfig` field. Gate C measures from its decision clock to the **next UTC midnight after the recorded CLOB `scheduled_end_unix` marker**, not to the marker itself. The ceiling is exclusive: remaining seconds `>=` this value reject. `0` disables the upper bound. Paired with the inclusive `min_resolution_horizon_secs` floor; one admission read serves both. Missing or overflowing end evidence fails closed while either bound is enabled. Evidence retains the raw marker for replay. The scoring twin is `ranker_ttr_hours`. Existing `service_config` rows require an explicit deploy update; `on conflict do nothing` does not change them. |
| `min_resolution_horizon_secs` | 60 | `ServiceConfig` field. Gate C rejects when seconds to the scheduled marker's next UTC midnight are strictly below this inclusive floor. `0` disables the lower bound. Aligned with the ranker's [`MIN_TTR_SECS`](#ranking-horizon-floor); historical decisions retain their recorded configuration and horizon evidence. |

### Copy-entry gate (first-ever BUY entry; issues #290, #339)

Copies only a leader's first BUY entry into a market that resolves within the configured horizon. Complete-read authority proves the first-ever entry from attributable history; continuation-7 `activity_frame` authority uses the first qualifying admission-time knowledge described below. Version-two `wallet_market_history_v2`, `entry_gate_results`, and `wallet_history_status_v2` rows in paper-state are the sole runtime history owner; `CopyEntryGate` is rebuilt from them before producers. Missing or incomplete reconciled history blocks membership publication. The captured legacy history file is a one-time migration input selected by boot-owned `legacy_wallet_history_path`: its source hash and import result are durable; it must stay present and unchanged until the migration reaches phase `installed`, after which file edits are inert. It is not a runtime sidecar. SELLs remain non-consuming.

“History complete” means complete over attributable rows: rows whose asset no configured metadata authority can verify are recorded `raw_only` and cannot contribute a market to first-entry history.

Boot's direct bracket requests full attributable history through exclusive `Some(0)` (wire
`start=1`) for each of its three independently bounded activity walks. Every runtime bracket
(admission, re-entry and refresh) makes one such full baseline read and catch-up commit, then
three stability reads from the baseline's fixed end minus `REENTRY_HISTORY_OVERLAP_SECS`, with the
second tail's fixed end as the cutoff. A row absent from the baseline and timestamped before that
overlap may escape re-detection at such a bracket, including a row that becomes visible during the sequential baseline acquisition or
before the bracket completes.

| Constant | Canonical value | Owner |
|---|---:|---|
| `REENTRY_HISTORY_OVERLAP_SECS` | 3,600 s | Compiled `pub const` in `crates/service/src/position_seeder.rs`; no runtime key. |

During catch-up, verified prior purchases for unfenced wallets consume all missing markets
through the existing bucket
transaction and history projection, including while reanchoring is required and when a group was
already stored without history. Existing fenced bracket reconciliation defers all covered-history repair to installation. Legacy fence recovery permits
only the existing order-dependent, underflow, overflow, late-group and conversion causes, or a revised
aggregate with a unique durably dispositioned trigger matching original wallet/source epoch, canonical
transaction identity and fence recording time. The second activity read's fixed end must be strictly
after the integer fence bucket epoch (the second tail for re-entry). Missing or ambiguous evidence
refuses recovery.
Fresh metadata-prepared and immutable recorded originals plus all attributable revisions must contain
no effective unknown effect. At serialized installation their BUY evidence through
the cutoff repairs each missing market using the earliest `(source_epoch, source_trade_id)`; SELL,
conversion and raw-only effects consume no history, as in catch-up, and the anchor's authoritative
balances stand. Clearance requires the accepted cutoff to be at or after the wallet's captured activity
cursor; an earlier cutoff (for example after a clock rollback) refuses it and the wallet stays
fenced. Exact fence comparison, history repair, authoritative
balances, validation, coverage, history completion and fence deletion commit together. Version-one
anchor proof optionally binds the exact deleted record in `cleared_fence`. Projections publish only
after commit. Retained original effects, dispositions, proofs and earlier decisions remain immutable;
intentional paper-evidence disposal follows the source-retention contract below.
Known disposed revisions with matching canonical transaction identity are idempotent while any
fence is active and, after clearance, within anchor coverage; this recognition never widens
clearance eligibility. Exact revisions retained as `scope_dropped` or no-scope `raw_only` are also
recognized without a fence. Their originals and earlier decisions stay immutable; qualification
accepts the retained revision as an explanation across reads without replacing a decision's own
revision. Every newly retained non-original revision advances the existing coverage generation once
and invalidates the current bracket, including on its first read; exact retries do not advance it.
Committed clearance is a forward-only recovery boundary.
Existing complete records and historical membership proof snapshots remain intact; the corrected
durable anchor proves current full-history coverage (#641).

A runtime bracket adds only `baseline_walk` to the existing proof; ledger replay is unchanged and
no runtime key or migration is required. A rollback reader that requires three full walks refuses
tail-installed anchors and leaves those wallets awaiting its full-history runtime admission,
without deleting their durable state. Each runtime bracket attempt logs `bracket attempt` with its
outcome (`cancelled` when the attempt is dropped before returning), baseline duration and
stability-window duration for deployment measurement.

For validator-backed runtime admission, a successful full-history bracket carries
`WalletHistoryStatusRecord` through `AnchorInstall.history_status` into the accepted anchor
transaction. That transaction inserts missing or completes incomplete `wallet_history_status_v2`
rows. After commit, `BucketCommitEngine::apply_history_projection` publishes completion into
`complete_history` and `CopyEntryGate` before the installer acknowledges preparation. Failed,
deferred, invalidated, or fenced brackets and failed anchor installs publish no completion.
Validator-free admission still requires complete history. Direct boot retains seeded-only
promotion through `mark_seeded_history_validated`; installing an anchor alone does not complete
an unseeded wallet's history.

Complete-read activity groups in one wallet/epoch bucket commit atomically against immutable pre-bucket gate
state. A single first BUY consumes history even if a later copy gate rejects it. Continuations
through 6 record multiple same-market candidates in one second as ambiguous. Continuation-7
complete reads treat homogeneous same-wallet, market, second and outcome BUY pieces as one entry:
only the minimum-source-ID representative is admitted, its order-dependent suppression is cleared,
every real aggregate applies once, and history is consumed once. Mixed outcomes remain
`AmbiguousFirstEntrySameSecond`. `decision_pending` bridges
the durable ledger/gate/history commit to the later production-only continuation: `open` is
closed only by a terminal disposition, and replay consumes the recorded transition without
executing the continuation. Receipt-bearing continuations pair `ActivityWs` provenance with a
websocket source receipt exactly; REST provenance has no websocket receipt. Scoped anomalies commit
their drops, `scope_dropped` dispositions, exact observation retirements, retained revisions, gates
and consumed BUY history atomically with the bucket. Unresolvable problems are `raw_only` and
counted, with no application or consumption. Only integrity failures create new durable
`wallet_fences` rows. Fenced wallets are removed
from effective membership/projection and cannot copy. Only the atomic anchor recovery described
above can clear an eligible fence; unsafe or unprovable fences remain quarantined.

#### Continuation and commitment compatibility (#588)

| Continuation wire version | Activity-page envelope | Complete-read commitment | Decision/replay contract |
|---|---|---|---|
| 2 | Legacy receipt-free continuation | None | Exact pre-#545 `RuntimeConfig` decoding as `Legacy17`; legacy complete-second proof. |
| 3 | Historical activity pages ([page modes](#non-executable-activity-row-anomalies-822)) | None | Receipt-bearing historical activity; legacy complete-second proof. |
| 4 | Committed activity pages ([page modes](#non-executable-activity-row-anomalies-822)) | Envelope schema 1 / parser 1 / payload 1 / domain `prediction-edge/activity-read-commitment/v1` | Legacy complete-second proof. |
| 5 | Committed activity pages ([page modes](#non-executable-activity-row-anomalies-822)) | Envelope schema 2 / parser 1 / payload 2 / domain `prediction-edge/activity-read-commitment/v2`, with observation bindings | Frozen `PaperFreshnessPolicy`, repaired complete-second proof, and precise final paper Prepared freshness clock. |
| 6 | Same source and commitment contract as 5 | Same payload-2 commitment and authenticated observation bindings as 5 | Paper financial semantic 2: delay-tolerant paper admission, current-book ladder without a leader-price ceiling, signed ladder intent limit, and economic wire 2. Checkpoint and terminal-evidence wire numbers remain unchanged. |
| 7 | `source_authority` is required: `activity_frame` or `complete_read`; historical encodings omit it | Complete reads retain the payload-2 contract; frames freeze their authenticated receipt and admission prefix without decision-time REST pages or target | Paper financial semantic 3: receipt-order frame decisions, per-wallet first entries without a same-market cross-leader paper hold, subject to shared copy-scope gate E, partial Dollar/CashFraction sizing, one per-ask band check and no decision mid gate. |

The first durable payload-2 commitment is itself a compatibility-boundary write: the poller
appends it before bucket application and boot authenticates it, so a reader without the v2
contract is no longer a rollback target after that write even when no continuation-5 decision
followed (see the deploy runbook's #588 compatibility boundary).

“Continuation 5” names the wire generation decoded by `DecisionContinuationV3`, distinct from
`decision_replay::TERMINAL_EVIDENCE_VERSION = 5`. Historical continuations keep their authentic
decoding and `classify_complete_second_legacy` proof; continuation 5 uses
`classify_complete_second`. Its `ObservationBinding` records authenticate the stream receipt and
history target, semantic revision, page occurrence, and any identity correction. Freshness uses
`DecisionContinuationV3::verified_source_time`, preserving the earliest bound source timestamp;
the canonical history epoch and financial operation identity remain unchanged. The final
`DecisionClockEvidence` retains `unix_millis` plus `submillisecond_nanos` for exact replay of the
strict budget comparison.

Pre-Start continuation 2 retains its field-free semantic-0 evidence bytes and legacy hash.
Start-bound continuations 2–5 retain semantic 1 and their recorded price and admission policy.
`DecisionContinuationV3::financial_semantic` owns the mapping: continuations 2–5 → 1, 6 → 2,
7 → 3. Legacy field-free evidence retains semantic 0. Continuations 6 and 7 bind their semantic
in checkpoint and terminal evidence; a pre-economic no-fill contains no economic record.
Paper semantics 2 and 3 and ordinary live select economic wire 2 and hash
that exact wire; historical live records retain economic wire 1. Checkpoint wire 4,
terminal-evidence wire 5 and economic wires 1/2 are unchanged. A later fresh-generation seal can
select continuation-6 receipt proof under the same source-prefix rules as continuation 5.
The isolated live-wrapper qualification check compares historical wire-1 economics with the same
recorded paper fields expressed as wire 1, and compares wire-2 economics directly with paper wire 2.
The paper wire-2 core hash remains separately bound in both cases.

**Frame authority (#730 Part 2).** After source synchronization, the first qualifying frame in
receipt order is classified against the admission-time confirmed ledger, consumed history and
earlier frames. Only positive-share, non-combo BUY Entries from copy-eligible, history-complete,
unfenced wallets without a re-anchor requirement can enter with a current frontier after the
financial Start. Before Start, synchronized frames only trigger
reconciliation, as in Part 1; they create no admission, decision or incident.
An earlier unresolved BUY blocks later frames of that wallet/market only; REST
winning first consumes history before frame admission. The frame transaction writes gate,
wallet-market history and pending decision together. Later declines never undo consumption.
Frames create no activity-group/revision rows, leader-balance effects or delivery-cursor progress.
REST applies each matching counterpart once, including aliases, without another decision or
any change to the frame's pending row, terminal or Prepared inputs. Copy ownership survives
restart; equal identifiers retain the frame-owned gate and single terminal. Genuine late
arrivals follow the scoped rule above. Frames in known dropped scopes route `Ignored`; unknown
membership is checked at dispatch and does not block the frame.

The admission capture retains the frame receipt, source/receive/admission clocks, compact
`AdmissionLedgerCapture`, append-only activity row boundary, frame-market anchor balances and
post-anchor groups, a single market-consumption fact, and only
the admitting wallet's preceding unresolved BUYs or obligations. Eligibility, history/fence/coverage,
frontier/staleness and paper prefix remain frozen. Historical incident/release fields remain
decodable and frozen proofs remain verifiable. Durable anchor/group
owners authenticate the scoped rebuild through the recovery reducer; the frame transaction's
`wallet_market_history_v2` row proves first consumption. Configuration, sizing basis and quality
live in continuation facts; frame payload/hash and parser/schema contracts resolve from its
receipt. The continuation stores the scoped body once; the compact source-log admission artifact stores
its version, frame receipt and `capture_digest` (the domain-separated frame revision).
Version-two admissions additionally freeze the shared resolver’s verified asset provenance and
original Gamma receipt, authenticate the condition and outcome before consuming history, and
record admission without a feed check. Version-one admissions retain their original digest and
verification rules. Unavailable or mismatched identity routes to REST without consuming history. Eligibility and
copy freshness are checked again after identity resolution, before history is consumed.
Classification uses the position rebuilt from these inputs. Resolved
barriers for fallback observations retire through the owner's acknowledged disposition at runtime;
boot rebuilds the same coalesced unresolved receipts. An admitted frame leaves the unresolved
set immediately and creates no reconciliation obligation. Its durable decision rejects repeated
feed messages as `identity_seen`. For remaining observations, retain the earliest positive-share,
non-combo BUY, then the earliest synchronized receipt, including across source epochs. Admission
supersedes an earlier excluded zero-share receipt of that identity.
Unrelated wallets/positions/history cannot grow the body.

First-entry history is per wallet and market. Continuation 7 copies each wallet's first entry
whatever the paper book holds there, on the same or opposite outcome, subject to
[copy-scope gate E](19-WINNER-FOLLOW-STRATEGY.md#copy-scope-gates-service-side-issue-290):
a YES skips while another market of its neg-risk group holds an open YES. A held-outcome fill
accumulates and leader statistics remain per fill. Continuations through 6 retain the
outcome-keyed `paper_held` check. Continuation-7 paper Dollar and CashFraction decisions use `BuySizing::DollarUpTo`:
sign the lesser of requested principal and collateral-rounded in-band capacity once, preserving
fee reserve, affordability, caps and the admission minimum. Below-minimum signed shares return
`BelowMinimum`; intent contracts must equal the checked whole-contract conversion of signed
shares. Historical paper, ordinary live and backtest retain the complete-request `Dollar` policy; live
CashFraction uses that policy with its derived budget. Kelly and Contract remain exact-or-decline. Economic wire 2 alone never selects partial sizing.

**Frame/REST copy ownership.** A durable frame decision owns one TRADE counterpart key:
wallet, transaction hash, verified asset and side. Every matching REST group is disposed without
another copy, regardless of candidate count, quantity, price or timestamp; partial fills aggregate
within their group. Read-proven restamp pairs retain their existing collapse and ledger semantics.
A different asset or side in the same transaction is an independent leg and keeps ordinary routing,
including when it arrives alone after restart. An eligible BUY in a different, unconsumed market
can copy; SELLs and same-market legs retain the entry gates. The frame's asset and side come from its recorded
feed message. REST winning first retains exact-ID and consumed-market refusal. A feed/REST asset
disagreement is a different trade under this key; runtime no longer checks for feed contradictions
or absence and produces no feed incidents. Economics and financial semantic versions are unchanged.

**Feed history frontier.** Versioned `FeedHistoryFrontier` values under the
`feed_history_frontiers` key in `meta` record the latest contiguous complete read's fixed end H,
commitment, pages and occurrences. Publish a freshly authenticated frontier only after every bucket
and ordinary observation-retirement acknowledgement. H cannot cross an unresolved wallet
observation whose authenticated source time is at or before H, including a qualifying fallback.
Admitted frames create no barrier. Launches, failed acknowledgements and incomplete reads never
advance H. Empty reads first persist a proofless payload-2 commitment.

Boot starts with an empty verified-frontier map. Persisted `fixed_end` is only a read-start hint:
`start = min(start, fixed_end − 1)`, without frontier verification. The stored collection is loaded
once as unverified hints; publication overlays this invocation's authenticated entries so a wallet's
fresh read preserves every other wallet's hint. Hints never authorize admission. Feed copies resume after the
first fresh REST read publishes a frontier; until then frames use REST fallback. Open frame
continuations still authenticate their own frozen frontier. For frame receipt r and admission a,
history is required if H is absent, H > r, a − H exceeds `poll_round_stale_secs`, or an earlier
fallback obligation has waited longer than that bound. Admission freezes the shared boot
[`poll_round_stale_secs`](#poll_round_stale_secs) in `FrameAdmissionInputs` for replay. Equality passes.

**Ordinary observation retirement and recovery.** Binding commitments continue to bind fallback
observations to their authenticated REST targets, including corrections with a different group ID.
During the hash-chained source-log walk, `ActivityCandidates` records each commitment’s bindings
and obligation receipts. Boot first drops admitted-frame candidates, exact durable observation
retirements and observations whose own group is disposed. Parsed bindings locate commitments;
they never prove retirement by themselves. Only commitments needed to prove an ordinary
obligation’s retirement, support a surviving ordinary obligation or verify an open continuation
are authenticated. Scenario counters distinguish these three uses. Deployed checkpoint format 1,
activity reducer 2 stores only commitment receipts; hydration reads each payload once through the
receipt index, without re-authenticating the complete read, and advances to reducer 3. Reducer 1
still requires a full walk. Runtime publication prunes current work through the shared paper-state
handle, then requires a complete `wal_checkpoint(PASSIVE)` durability barrier before installing
the pruned manifest: busy is zero and every WAL frame is checkpointed. The barrier never waits on
readers: it refuses while a batch is open on the shared connection, then runs up to three passive
checkpoints on the handle's checkpoint connection, so the shared connection (which keeps
`synchronous=NORMAL`) is never held through their syncs. A concurrent commit can leave one attempt
partial. An incomplete or failed barrier skips publication until the next hourly attempt. Read-only
preparation and compatibility conversion keep unpruned candidates. Manifest bytes and retained
collection counts are logged.
New commitments produce no frame bindings or counterpart-basis receipts. Historical commitment
fields and basis-bearing proofs remain decodable and verifiable when selected by an open
continuation or qualification. Qualification retains feed-audit verification and the frozen
paper-prefix latch comparison for version-one frame admissions and skips both for version two;
economic and financial versions are unchanged.

A qualifying frame routed to history appends one versioned artifact under
`pe-service.activity-frame-fallback`, with `frame_receipt`, `routing_clock`, typed `reason`,
evaluated `frontier` and the compatible `latest_incident_basis` field. Current reasons are
`history_behind`, `earlier_unresolved_buy`, `wallet_not_ready`, `identity_unverified` and
`copy_expired`; historical `latched` and paper-log
incident records remain decodable. Wallet and market derive from the authenticated frame. This
artifact consumes no entry and is not a decision input; measure routing from the earliest artifact
per frame. `pe-service.activity-frame-admission` authenticates the frozen admission digest.
Ordinary obligations retire through the owner acknowledgement, retaining their exact receipt and
whether retirement was unbound under `retired_activity_observation:<sequence>` in `meta` so fence
clearance and restart cannot restore an obsolete ordering barrier. Bound observations retain their
disposed-target retirement semantics. Independent risk halts keep their existing release path.

**History-only bracket disposition.** `history_only_bracket` (`HISTORY_ONLY_BRACKET`) records an
admitted first entry whose copying a causal bracket suppresses. It is an applied activity
disposition and a `no_copy_dispositions` reason with `reconciled_rest` provenance: the entry's
history is consumed, with no copy continuation. Wallet-ledger replay and qualification both
recognize it as applied. Historical `not_copy_eligible` rows retain their recorded meaning and
are not relabeled. Its first durable write independently requires a reader that recognizes it,
even before any continuation-5 write.

### Hot runtime configuration (`service_config`, issues #544 and #545)

The service derives `ConfigEra` once from the verified paper log. Before
`QualificationStarted`, `Legacy17` accepts the historical complete snapshot only to preserve its
canonical pre-Start hash; its two superseded values are private compatibility data and never enter
corrected economics. After Start, `Financial15` accepts exactly the economic names below. In either
era every era-owned key is mandatory exactly once except `kelly_fraction_override`, which may be
absent. A separate optional `risk_halt_release_hash` row is incident control and is excluded from
the economic configuration hash.

`active_watchlist_size`, `mode`, `max_fill_price`, `min_fill_price`,
`min_resolution_horizon_secs`, `max_resolution_horizon_secs`, `price_impact_cap_bps`,
`flip_human_approved`, `kelly_fraction_above_default_human_approved`,
`kelly_fraction_override`, `per_trade_cap`, `slippage_rate`, `sizing_mode`,
`sizing_dollar_usd`, and `sizing_contracts`.

A version-2 decision continuation written before #545 carries the pre-#545 `RuntimeConfig` shape (no
`era`, with `fill_mode` and `polymarket_fee_rate` at the top level); readers decode exactly that
shape as `Legacy17` with those values as compatibility data, and every later continuation version
carries the era-bearing shape.

Missing, duplicate, unknown, malformed, cross-era, or cross-field-inconsistent rows reject the
whole proposal and retain the whole last-good snapshot. The one canonical applied identity is a
BLAKE3 hash of that era's values actually applied; a pending watchlist-capacity transition
continues to hash the old applied capacity. Before a changed economic hash or capacity publishes,
the orchestrator synchronizes an insufficient-evidence qualification seal. Rejected raw rows and
their typed error are status evidence, not a second revision.

After `QualificationStarted`, optional text row `risk_halt_release_hash` is incident control, not
economic configuration. The boot and poll paths partition it before exact-key parsing and exclude
it from the applied economic hash. A value must be exactly 64 lowercase hexadecimal characters
and name the append hash of a currently active `RiskHaltChanged` engagement. A risk release
may release only that same absolute-loss cause, or a historical latency cause held by a missing
sample; the synchronized release consumes it. Missing, empty, malformed, stale, already-consumed, or cause-mismatched
values only warn and change neither economics nor halt state.

The guarded operator migration removes these database rows while preserving the corresponding
restart-owned `ServiceConfig` TOML/environment contracts where they still exist:
`bankroll_usd`, `bench_overfetch`, `demotion_cb_alpha`, `demotion_min_trades`,
`demotion_pnl_window_secs`, `gamma_resolution_poll_interval_secs`,
`inactivity_hard_cap_secs`, `inactivity_threshold_secs`, `log_retention_days`,
`maintenance_interval_secs`, `status_interval_secs`, `supabase_refresh_interval_secs`, and
`supabase_sink_reconcile_interval_secs`. It also deletes the retired keys
`entry_gate_fail_closed`, `position_page_limit`, `position_reseed_interval_secs`,
`position_size_threshold`, `wallet_market_history_path`,
and `trade_poll_interval_secs`. Any database key outside
the exact hot or removal sets stops `scripts/migrate_service_config_544.sql` before mutation.

| Key | Default | Meaning |
|---|---:|---|
| `max_fill_price` | `0.65` | Hot decimal value. The signed ladder's worst accepted tick must be strictly below this ceiling. Paper semantics 2 and 3 and ordinary live use the applied best-ask price-impact ceiling without a leader-price ceiling. `0` disables this band edge, not the mandatory book gate. |
| `min_fill_price` | `0.15` | Hot decimal value, added at the 2026-07-03 run28 cutover. Continuations through 6 skip a BUY whose resolved VWAP fill basis is `<` this. Continuation 7 applies the inclusive floor to each accepted ask, without a subsequent VWAP-floor refusal. The boundary itself fills. `0` disables this band edge, not the mandatory book gate. |

Paper semantics 2 and 3 admit otherwise valid markets with positive or absent matching delay. Ordinary
live re-reads each staged target through strict admission and refuses either delay before an order
request. Both paths retain state, token mapping, minimum size, freshness, and compact-fee checks.

<a id="market-admission-tick"></a>**Tick (#881).** Gamma, long CLOB and compact CLOB ticks must be
positive. Equal ticks admit Gamma's value unchanged. Polymarket refines a trading market's tick from
`0.01` to `0.001`, and its sources publish the change at different times, so any mix of exactly those
two values admits `0.01`; every other disagreement refuses. The order is then planned, signed and
recorded on the tick of the `/book` snapshot it walks: an absent book `tick_size` keeps the admitted
tick, an equal one keeps it unchanged, and the other value of that pair replaces it. Any other book
tick makes the book unusable: a value that is not a string of ASCII digits with an optional `.` and
1 to 28 fractional digits, a value above 1, or a different tick. Paper then records the shared
book-unusable no-copy, live terminalizes the target `book_tick_inconsistent` before any order
request, and replay fails. Replay re-derives both ticks from the recorded receipts. The isolated V2
canary keeps its separate admission and price contract.

### Live wallet source (Supabase ranking handoff, issue #339)

The local latency-shift ranker pushes append-only ranking batches to Supabase (`scripts/push_ranking_to_supabase.py`); `pe-service` pins the latest batch identifier on an interval, then reads its `ranking_entries` survivors in ordered 1,000-row pages. Publication keeps every survivor, plus non-survivor bench rows when needed to reach the publisher's requested minimum. Admission reads are filtered to `survives=is.true` since #518; a batch with no verdict admits nobody (fail-closed). The service refreshes scores of the live working set (`crate::live_watchlist::LiveWatchlist`, an `ArcSwap`) subject to `active_watchlist_size`: every survivor by default, or a rank-ordered cap. A failed page or foreign batch identifier rejects the whole read before application. Structural membership is the Start-bound generation plus synchronized `MembershipChanged` records that the paper log replays. Live membership is its eligible projection: durable fences and wallets deferred by this boot's history or position bracket stay out of live. MEMBERSHIP follows `watchlist_membership_mode`: maintenance-tick knockout/backfill (`knockout`, issue #350 WS1) or per-batch structural replacement (`full_rerank`, the 2026-07-03 cutover production mode). Every structural addition — capacity grow, full-rerank swap, or knockout backfill — is first prepared through one shared serialized preparer (`crate::watchlist_admission`, #542): validator-backed preparation completes the wallet's prior-market history and validates current positions through the five-step causal bracket; the orchestrator persists completion in the anchor transaction and publishes the running history projection before acknowledgement and membership publication (see [Copy-entry gate](#copy-entry-gate-first-ever-buy-entry-issues-290-339)). Validator-free preparation still requires complete history. Typed wallet-data and wallet-state failures defer only the named wallet (wallet-transient or wallet-persistent); a replan fills its slot from the same pinned ranked bench without preparing already accepted wallets again. Venue refusals (HTTP 4xx other than 408/429), rejected venue JSON shapes and envelopes, missing row fields, invalid wallet bindings and out-of-range timestamps, conflicting combo or causal rows, venue-row amount/weighted-sum overflow, repeated live cursors, and venue-origin identity lookup failures other than rate limits are wallet-transient. Existing wallet-persistent invalid-value, mapping and wallet-state cases stay persistent. Data-read transport failures stay shared; rate limits and locally generated failures, including identity storage, recording, provenance, caller bounds and evidence re-authentication, keep their stage-specific propagation. A shared admission failure stops further publication; acknowledged full-rerank prefixes remain applied, while capacity retries its atomic unit unchanged. Failed reads authorize no new anchor, cursor advance or bucket commit; activity committed by an earlier bracket step remains durable. A qualifying unresolved reconciliation obligation still holds the shared paper midnight mark, and paper decisions decline while their required mark is missing; ordinary-live account marks and admission remain independent. A shared knockout backfill failure still publishes independently decided evictions without backfill. No count-based outage heuristic retains a wallet the current ranking rejected. Each accepted newcomer publishes its pinned batch selection restricted to structural members and prepared wallets. Each synchronized `MembershipChanged` record cites complete proofs for exactly its additions; subsequent records retain acknowledged members. The first knockout record carries the tick's evictions and their exact causal evidence; later records carry neither again. Each streamed knockout record resets the qualification anchor to the next valid portfolio mark, so the wave's last knockout record determines that anchor. A later shared failure keeps acknowledged publications and stops further publication. An uncertain append stops further publication, anchor installation and deferral auditing. Capacity changes retain their atomic contract. `full_rerank: ready wallets published` and `knockout: ready wallets published` record the batch, added wallet ids and synchronized paper sequence immediately after acknowledgement. Deferrals are recorded after the known outcome in the audit-only source id `pe-service.watchlist-deferral`; readers and verifiers do not depend on that artifact. A boot-deferred wallet retained by a later ranked step can re-enter live after proved admission without a structural record. Bench admission and live re-entry trust ranked survivors regardless of the pinned-batch `last_trade_unix` value's age. A missing value stays excluded from bench reads or parked for re-entry; a future value also parks re-entry until another batch. Under `knockout` mode, inactivity belongs to the existing knockout from the activity clock, kept current by bracket commits and accepted bracket installation (see `inactivity_threshold_secs`), and an inactive survivor stays live until the next successful knockout publication that includes it. Under `full_rerank` the knockout removes only underperformers, so an idle survivor stays live until a batch drops it (owner 2026-11-04). `maintenance_interval_secs` is a post-tick sleep, not an eviction deadline. Remembered evictions prevent repeat backfill within the maintenance-loop lifetime and applied batch; a batch transition clears them and a restart resets them. Persistent-failure parking and admission backoff remain unchanged. A full-rerank transition reads `ranking_entries` pinned to the batch identifier that triggered it, so the applied rows and the committed batch marker always name one batch. Supabase is the sole pre-Start wallet source (issue #370): there is no leaderboard/seed fallback, so an empty or unreachable pre-Start or Start-pinned ranking read refuses boot. A replayed post-Start generation may be empty and then boots with zero live wallets. The Supabase keys follow the secret precedent (plain `String`, empty default, never logged).

The refresh task is also the sole serialized public-projection worker (#544). Boot, a successful
score/rank refresh, and every membership or durable-fence transition coalesce into one bounded
dirty signal. The worker snapshots effective membership (live membership minus durable fences)
and invokes service-role-only `service_watchlist_replace_v1(expected_token, entries)`. The RPC
locks `service_runtime`, compare-and-swaps its `updated_at` token, validates unique lowercase
wallet/rank/`leader_score_bps` rows, replaces the whole `service_watchlist`, updates the matching
count, and returns the new token. A stale writer loses without exposing a partial set; projection
failure records typed analytics degradation and retries without failing trading readiness. The
site reads runtime token → the whole watchlist in unique-wallet-key pages → runtime token and accepts even an empty set only when
both tokens and row count agree, retrying one token race before returning typed unavailable.

| Key | Default | Meaning |
|---|---:|---|
| `supabase_url` | `""` | `ServiceConfig` field. Supabase project REST base URL (e.g. `https://<ref>.supabase.co`); the **sole** wallet source (#370). If it resolves empty or unreachable the service hard-fails at boot (no fallback). Set via `PE_SUPABASE_URL`. |
| `supabase_secret_key` | `""` | `ServiceConfig` field (secret). The service-role key, sent in **both** the `apikey` and `Authorization: Bearer` headers — Supabase's `sb_` keys are not JWTs, so PostgREST 401s (`PGRST301`) if the two headers differ. Bypasses RLS for the server-side read. `PE_SUPABASE_SECRET_KEY` from `.env`. |
| `supabase_anon_key` | `""` | `ServiceConfig` field (secret). Publishable/anon fallback used for both headers **only when `supabase_secret_key` is empty**; ignored otherwise. `PE_SUPABASE_ANON_KEY` from `.env`. |
| `supabase_refresh_interval_secs` | 300 | `ServiceConfig` field. Seconds between live-watchlist refresh polls. The refresh loop is spawned only when `supabase_url` is non-empty and this is `> 0`. |
| `config_poll_interval_secs` | 30 | Seconds between `service_config` runtime-config polls (issue #398 WS1, `config_poller::CONFIG_POLL_INTERVAL_SECS`). Boot-frozen const (the poll cadence cannot govern itself); the loop is spawned only when `supabase_url` is non-empty. A valid config edit is observed within this window with no restart; a watchlist-capacity change is published only after its safe admission preparation finishes. |
| `supabase_sink_enabled` | `false` | `ServiceConfig` field. Enables the best-effort paper-fill/settlement sink to Supabase (issue #343). The sink task is spawned only when this is `true` **and** `supabase_url` is non-empty. Requires `supabase_secret_key` — under RLS the anon key can only read, so anon-only writes 403. `PE_SUPABASE_SINK_ENABLED`. |
| `supabase_sink_channel_capacity` | 256 | `ServiceConfig` field. Bounded mpsc capacity for the trade-path → sink event channel. Backpressure: drop-on-full (the periodic reconcile re-derives dropped fills/settlements from `paper_state`, so a drop self-heals). `PE_SUPABASE_SINK_CHANNEL_CAPACITY`. |
| `supabase_sink_reconcile_interval_secs` | 300 | `ServiceConfig` field. Seconds between periodic sink reconciles: a contiguous-prefix fill HWM catch-up over `list_fills()` plus a full re-upsert of `list_settled_markets()`, healing any dropped or failed live writes. `PE_SUPABASE_SINK_RECONCILE_INTERVAL_SECS`. |
| `supabase_authoritative` | `false` | `ServiceConfig` field (issue #397). Makes Supabase the **authoritative system of record** for paper-state's money + book: `paper_bankroll`, `paper_positions`, `paper_fills`, and `settled_markets`. After `QualificationStarted`, the orchestrator serializes each paper financial mutation as `FinancialPrepared` → Start- and predecessor-bound `commit_fill_v2` or `apply_resolution_v2` → local SQLite projection → `FinancialFinal`. Both RPC requests bind the exact Start receipt and completed prior Prepared sequence; an unmatched Prepared is recovered before any successor. `run_sink` is not spawned in authoritative mode. Requires the service-role `supabase_secret_key`. Off by default; set explicitly in `.env`. Schema + RPCs live in `scripts/supabase_paper_state_schema.sql`; the one-time backfill and legacy frame walk are pre-Start only. `PE_SUPABASE_AUTHORITATIVE`. |
| `snapshot_channel_capacity` | 256 | `ServiceConfig` field (issue #350 WS2 PR-H). Bounded mpsc capacity for the trade-path → liquidity-snapshot worker channel. Drop-on-full: a full channel drops the snapshot request so the BUY fill path never blocks (capture is best-effort analytics). The snapshot worker is spawned under the same gate as the Supabase sink (`supabase_sink_enabled` + non-empty `supabase_url`). `PE_SNAPSHOT_CHANNEL_CAPACITY`. |
| `supabase_paper_positions_page_limit` | 1_000 | **Module const** in `supabase_state.rs` (#516). Requested page size for the authoritative boot `paper_positions` pull; the walk advances by the ACTUAL returned length and terminates only on an empty page, so a server `db-max-rows` below this value still pulls everything. |
| `supabase_paper_positions_max_rows` | 500_000 | **Module const** in `supabase_state.rs` (#516). Inclusive bound on total pulled position rows — turns an ignored/repeating offset into a loud boot failure instead of an unbounded loop. |
| `LS_TSTAT_BPS_SCALE` | 1_000 | **Module const** in `supabase_reader.rs`. t-stat → `leader_score_bps` scale (ordering only, not a gate). A t-stat of 2.5 maps to 2500 bps. |
| `upload_active_window_hours` | 72 | `--active-window-hours` in `scripts/push_ranking_to_supabase.py` (issue #350 WS3). The ranking push drops wallets with no cached trade (`wallet_cache.db`) in the last N hours, so wallets idle at upload never reach the bench; a survivor that goes idle later is removed by the service's inactivity knockout under `knockout` mode, and under `full_rerank` stays followed until the next applied publication's filter drops it. Off unless `--db` is given; `scripts/rank_and_push.sh` always passes it. Drift-guarded by `scripts/test_push_ranking_filter.py`. |
| `ACTIVE_WINDOW_HOURS` | 72 | **Module const** (`i64`) in `crates/service/src/supabase_reader.rs`. Strict-canary ranked-trade freshness bound in `fetch_canary_observed`; ordinary bench admission and live re-entry have no ranked-value age bound. |
| `candidate_top_up_reserve_hours` | 7 | Module const `TOP_UP_RESERVE_HOURS` in `scripts/rank_cycle_manifest.py`. After completion and coverage obligations clear, only the cycle's initial head takes a reserve-only successor when its age plus this reserve exceeds `upload_max_cache_staleness_hours`. Later linked heads proceed within the maximum age and hold above it; completion successors have no fixed count. Provisional: payout through prepare start, measured by the preparation benchmark. |
| `upload_max_cache_staleness_hours` | 24 | `--max-cache-staleness-hours` in `scripts/push_ranking_to_supabase.py` (issues #350/#519). The push aborts (non-zero exit, no Supabase write) unless the newest trade, newest resolution fetch, and present completed CLOB sweep marker (`value=''`) are all within this bound. Backfill before pushing (docs/26). Drift-guarded by `scripts/test_push_ranking_filter.py`. |
| <a id="catch-up-freshness"></a>`MAX_CACHE_STALENESS_HOURS` interim (#739) | 96 | Owner-authorized `.env` override: 48 for the one-time catch-up, raised to 96 on 2026-10-08 and kept through the quiet-wallet re-read wave, whose weekly full reads rewrite stored histories that the venue now returns with fewer old rows. As of 2026-10-31 (#821), new admissions no longer defer quiet wallets or schedule weekly full reads; historical deferred predecessors read in full, complete predecessors incrementally, and older venue revisions require explicit full-read repair. Remove between cycles once a cycle reaches its prepared request within `upload_max_cache_staleness_hours` minus `candidate_top_up_reserve_hours` of its activity fixed end and its preparation-time trade, resolution-fetch and completed-sweep ages are also within `upload_max_cache_staleness_hours`; the canonical `upload_max_cache_staleness_hours` then applies (an empty `MAX_CACHE_STALENESS_HOURS=` passes no override). The 15/5-minute loop's `.env` dropped it on 2026-11-03, after the cycle published as batch 111 met this condition; the `pe-rank-loop` checkout (unit stopped and disabled) still sets it. Saved requests retain their accepted clocks and limits. |
| `ranking_publish_max_retries` | 5 | Maximum transient Supabase retries for each atomic ranking-publication request in `scripts/push_ranking_to_supabase.py`; the initial attempt is additional. Only transport/timeouts and HTTP 408/425/429/5xx retry. |
| `ranking_publish_retry_base_secs` | 1 | Initial exponential-backoff delay for transient ranking-publication retries. Backoff doubles to `ranking_publish_retry_max_secs`; a numeric `Retry-After` overrides the exponential delay within the same bound. |
| `ranking_publish_retry_max_secs` | 30 | Maximum per-request transient retry delay for ranking publication. |
| `ranking_publish_timeout_secs` | 150 | Socket wait for the atomic publish RPC `publish_ranking_batch_v2` (the publisher's only POST), above its 120 s `statement_timeout` and Supabase's 60 s client-API cap; every other Supabase request in `scripts/push_ranking_to_supabase.py` waits 30 s (#926). |
| `discovery_spool_refused_exit` | 77 | `winner-discovery --apply-from` refuses an invalid version/settings/outcome, role collision, lock failure or raw-coverage mismatch before any writable cache open. The wrapper falls back to ordinary discovery only for this apply status or a nonzero collector status; source/application failures retain their ordinary status. |
| <a id="discovery-spool"></a>`discovery_spool` | format version 1 | Attempt-unique cycle hand-off from `winner-discovery --defer-activation --collect-to SPOOL --coverage-from FIXED_DB --not-before UNIX --participant-audit AUDIT` to `--apply-from SPOOL`. Stores the discovery settings projection, raw coverage binding and ordered source outcomes (collected wallets/counts, disabled, datadash soft failure or terminal code/message); collected participants include their clock and new coverage. Collection takes no cache lock and uses no WalletCache opener. Both split modes require deferred activation. Completed spools and abandoned atomic-write temporary files remain cycle evidence; later attempts never consume earlier spools. |
| `participant_audit` | format version 1 | Attempt-unique cycle evidence from collecting `winner-discovery --participant-audit PATH`: JSON `version`, unchanged summary `record`, `chunks` and `pages` (Gamma sweep then trades, per-stream ordinals, renumbered on every exit), and a top-level `excluded_events` holding the retained sweeps' events left out by their own slug ([#892](https://github.com/sppburke/prediction-markets/issues/892); omitted when none; the summary carries only their count, `excluded_events`). Both subset sweeps finish, are retained and pass the scope's membership checks before any trades request; a breach, like any sweep error, fails `failed:gamma`. The summary's top-level `excluded_series` lists the series `ranker_market_scope`'s slug rule excluded once classification ran (covered drops, then listed exclusions not still covered; null before classification); an attempt that fails before any sweep completes still carries its completed listing pages (#871). Required with positive participant lookback; optional with zero, forbidden on apply. Written and synced at the participant emission boundary, including failed/incomplete statuses, before participant effects and the collector spool. One summary journal event adds `audit_path`, readback `audit_sha256` and `audit_bytes`; no chunk/page events. Existing targets, symlinks and protected-role aliases refuse before source requests with exit 1. Local audit errors are fatal without participant effects or a collector spool; earlier foreground source commits and opener migrations remain. Pre-boundary failures have no persistence guarantee. The wrapper uses fresh `participant_audit.<pid>.<UTC ns>.json` paths for collection, fallback and serial retries; completed audits and abandoned temporary files remain cycle evidence. |
| `rank_and_push_tempfail_exit` | 75 | Exit code used when a bounded retryable rank-cycle operation exhausts its in-process retries or the resolution audit is blocked (`blocked > 0 \|\| clipped > 0` — a market whose available venue truth could not be recorded, or a repair-cap clip; venue-side incompleteness such as lagged/extended/inactive/pending markets is counted and retried without blocking, issue #523). Emitters include enabled participant discovery that fails or is incomplete (#821; retries before recording an activation batch), Gamma `events` page exhaustion, the Gamma `market-scope` sweep after its page retries (#784), CLOB closed-markets page exhaustion in the `resolutions` command (`Transient`/`RateLimited` exhausted after `clob_page_max_retries`, issue #534), a blocked resolution audit, ranking publication, and an activity read during `cache-populate-activity-v2` that exhausted the fetcher's transient retries or was still rate-limited by the venue after waiting out short `Retry-After` answers (#588; every completed wallet keeps its durable receipt, so the retry fetches only the remainder). The production loop preserves and resumes the applicable durable logical-cycle or exact-publication pointer; permanent failures remain non-75 and stop the loop. |
| `rank_and_push_loop_retry_secs` | 60 | Delay between loop-level retries of a durable logical cycle or pending ranking publication. The loop checks its run flag once per second during this delay so an operator stop remains prompt. |
| `PE_RANK_SCHEMA_TWO_CUTOVER` | `0` | `.env` opt-in read by `scripts/rank_and_push.sh` for lane selection only when a zero-argument production cycle is created, and re-read before any cache activation on every entry to honor `prepare` (#588). `1` enters the schema-two private-candidate lane while the installed cache is still schema one (the one-time initial cutover); `prepare` does the same but stops after exact request preparation (exit 2, which stops the supervisor) with the pending pointer retained, so the full-union collection is measured through the publisher's unchanged freshness checks before any activation; both recovery entries refuse to activate (exit 2) while the value stays `prepare`, and setting it to `1` lets the ordinary pending-publication recovery activate and publish exactly that request. An installed schema-two cache selects the lane regardless of the value. The chosen lane is frozen in the cycle's `cycle_configuration.json` as `cache_lane` (`fresh_v2`; absent means the legacy schema-one contract) and a resumed cycle keeps it. |
| `rank_and_push_cycle_pointer` | `data/eval-results/rank_and_push.cycle` | One-line repository-relative pointer to the active zero-argument production `cron-<UTC>` run directory. Written atomically after preflight/run-lock acquisition and directory creation but before discovery or activation mutates the cache. A retry reuses the same path and therefore the same deterministic activation batch; compare-and-cleared only after exact publication verification and an accepted record (full legacy capture or fresh-lane lane record). Only cycles starting from installed schema one take the same-day unchanged-watermark gate; installed schema two starts a fresh cycle. Parameterized research runs neither create nor consume it. |
| `ranking_publish_top_n` | 200 | Wrapper `TOP_N` / publisher `--top-n`: requested minimum bench depth, not a survivor ceiling. After activity filtering, survivors sort first; publish `rows[:max(top_n, survivors)]`, including every survivor. Publisher read-back and explicit `--snapshot-current` pin `latest_ranking`'s head batch id and read `ranking_entries` in 1,000-row rank-ordered pages; a failed page, foreign batch, missing/repeated rank or read-back of a batch other than the just-published one fails the operation. |
| `ranking_batches_retention` | 1080 | `--keep-batches` in `scripts/push_ranking_to_supabase.py` (issue #411; raised 180 → 1080 at the 2026-07-03 run28 cutover). After a successful push, prune `ranking_batches` to the newest N rows (CASCADE drops their `ranking_entries`), bounding append-only epoch history. The 1080 batches cover whatever span the actual push cadence gives. `latest_ranking` reads only `max(batch_id)`, so pruning older batches never affects the live read path or the `wallet_live_stats_mv` matview. `0` disables the prune (history-preserving research re-push). Best-effort: a prune failure logs HTTP status+body and does **not** fail the push (bounded + self-heals next run). Drift-guarded by `scripts/test_push_ranking_filter.py`. |
| `ranker_window_days` | 180 | `DEFAULT_WINDOW_DAYS` in `scripts/ranker_decay.py` (issue #366). Relative entry-date window: the standalone ranker defaults to `win_end = today UTC-midnight`, `win_start = win_end − this`. Replaces the old fixed calendar window (`2025-12-01 → 2026-06-01`); production `scripts/rank_and_push.sh` resolves the end once from the `cron-<UTC>` directory's creation day, before discovery/collection, and keeps it across refresh, retries and pauses (#821). Window bounds, market floor (start minus one day), discovery, candidate checks, ranking and default `AS_OF` share those clocks; the ranking market list is still read after refresh. Parameterized wrapper runs keep today's default. Explicit `WIN_START`/`WIN_END` and `AS_OF` override their defaults; Python uses `--win-start`/`--win-end`. Drift-guarded by `scripts/test_ranker_decay.py`. |
| `ranker_half_life_days` | 30 | `DEFAULT_HALF_LIFE_DAYS` in `scripts/ranker_decay.py` (issue #366). Exponential recency-decay half-life (days) for the edge/t-stat score in BOTH ranking passes (`rank_72hr_buyandhold.py`, `latency_shift_rerank.py`): a trade one half-life old weighs 0.5. `0` disables decay (flat weights; `weighted_stats` is then bitwise-identical to the legacy unweighted statistic). Both the standalone Python scripts and the production wrapper `scripts/rank_and_push.sh` default to **30** (issue #370 adopted 30-day decay after the half-life sweep, flipping the #366 flat wrapper default). Override with `--half-life-days N`; for the first full-universe run, stage with `--half-life-days 0` so a cohort shift is attributable to the wider universe vs decay. Eligibility/activity gates and `hit_rate` stay raw. Drift-guarded by `scripts/test_ranker_decay.py`. |
| `ranker_universe_source` | all-trade-wallets | Production ranking enumerates distinct trade wallets, then excludes every schema-one `backfill_partial=1` wallet (including inactive rows) before limiting. Unmarked wallets and wallets without a pile row remain eligible. Both `--universe-from-trades` and research `--universe <file>` use the same exclusion. Schema two is unchanged. |
| <a id="ranker-market-scope"></a>`ranker_market_scope` | Gamma series recurrence `15m` | Gate F's markets ([#784](https://github.com/sppburke/prediction-markets/issues/784)): the 15-minute recurrence, then gate F's slug rule ([#869](https://github.com/sppburke/prediction-markets/issues/869), [#871](https://github.com/sppburke/prediction-markets/issues/871)). A series of a requested recurrence stays in scope only with a usable slug (a string not blank under `str::trim`) that does not start with `POLYMARKET_TEST_SERIES_SLUG_PREFIX` (`polyv2`); otherwise it is excluded as `test_series` or `no_slug` (the latter logged at WARN). The rule applies to the catalog listing (current slugs), discovery's covered set (recorded slugs), `--series` pins before any by-id read, and the discovery spool's apply check; an excluded series is never read, walked or swept. Each kept series' keyset events must embed a passing slug in their first series, the object gate F reads, or the walk fails temporarily (exit 75; split collection records a terminal 75 that apply returns). The scope file lists exclusions as `excluded_series` (`{id, slug, reason}`, omitted when none). Each event of a kept series must also pass the rule by its own `slug` ([#892](https://github.com/sppburke/prediction-markets/issues/892)): Polymarket lists test events (`polyv2zec-updown-15m-<ts>`) inside production series. A failing event's markets stay out of the scope, which lists the event under `excluded_events` (`{series_id, event_id, slug, reason, condition_ids}`, reason `test_event` or `no_slug`, the id as canonical decimal text, a string slug verbatim, sorted ids; omitted when none). Its markets are validated as any; an excluded event without a decimal id is a reply anomaly (exit 1). A market listed by both a kept and an excluded event, or one excluded event id seen again with a different series, slug, reason or markets, fails the walk temporarily (exit 75); identical repeats count once. Each schema-two ranking cycle, the wrapper passes the explicit `participant_discovery_coverage` series set to `pe-bootstrap market-scope --series`; each series is read by id and must retain its recorded slug and requested recurrence. Schema-one cycles list Gamma series by `--recurrences` (the wrapper's `PE_RANK_MARKET_RECURRENCES`; see `bootstrap_market_recurrences`). The command walks each one's `/events/keyset` pages back to the window start minus one day at ≤ 2 requests/s, and writes `market_scope.json` (sorted condition ids, digest, each page's hash, cursor chain and request/receipt/source times) in the cycle directory. The ranking artifact alone also carries `fee_schedules_by_condition` from those pages, keyed by sorted condition id. Identical observations coalesce and a null entry records conflicting evidence. The membership digest continues to hash only the sorted ids. Pass one validates membership only. Pass two checks each entry against that membership, resolves the fee evidence of every pass-one condition before labelling, and refuses for fee coverage only where `ranker_fee_rate` requires a rate that does not resolve. Any reply anomaly fails the step (exit 1); exhausted transient fetches exit 75. |
| `ranker_ttr_hours` | 24 | Production pass-two exclusive horizon ceiling, `TTR_HOURS` in `scripts/rank_and_push.sh`, converted to seconds for `--ttr-max-secs`. Horizon is the scheduled marker's next UTC midnight minus `entry_ts + latency_shift_secs`; the floor is inclusive. The wrapper also passes `--ttr-hours` to pass one (standalone default 72; the filename is historical), but schema-two extraction applies no horizon or price filter: pass two owns both. Publication takes `ranking_batches.ttr_max_secs` and the other scoring limits from the validated oracle manifest bound to the ranked CSV. The copy-time twin is `max_resolution_horizon_secs`. |
| <a id="ranking-horizon-floor"></a>`MIN_TTR_SECS` | 60 | Wrapper-local value in `scripts/rank_and_push.sh` feeds pass two's inclusive horizon floor. No environment or configuration override. The publisher reads it from the validated manifest's `scheduled_horizon`; gate C aligns through `min_resolution_horizon_secs`. Each zero bound disables itself; unknown or overflowing end evidence fails closed. |
| `ranker_prod_min_trl` | 20 | Production MinTRL: `MIN_TRL` in `scripts/rank_and_push.sh` → `--min-trl` in both passes (standalone defaults remain 0). Schema-two pass two evaluates wallets with more than one and at least this many in-horizon positions, then requires at least this many **repriced** positions for eligibility. It bypasses pass-one eligibility/t/mean filters. Pass one still receives `--min-avg-per-month 0 --min-active-months 0`; those options and the coverage gate are removed from pass two. Distinct from the bake-off grid's `ranker_min_trl`. |
| `ranker_min_active_days` | 10 | `MIN_ACTIVE_DAYS` in `scripts/latency_shift_rerank.py`, recorded in the oracle manifest (`min_active_days`): survival requires repriced positions on at least this many distinct UTC entry days, the clusters of `ranker_floor_tstat`'s t. Owner decision 2026-10-21 (#798). |
| <a id="ranking-copy-price"></a>`ranker_scoring_price` | first-entry taker print | Oracle `first-entry-taker-print`, version 10 in `scripts/latency_shift_rerank.py`. On each market/outcome, choose the first eligible print second in `[entry + latency_shift_secs, entry + fill_window_secs]`, inclusive, and take the highest fee-paying first-entry price in that second. The candidate wallet's own first entry predates the lookup window, so eligible prints come from other wallets in the certified projection. The fee label compares source USDC (`U`) and price-weighted shares (`P`) as `DECIMAL(38,12)`. Before the [fee cut](#ranker-fee-rate), a row is fee-paying if `U > P × 1.0005`. From the cut, the persisted row second governs and a row is fee-paying if `U > P` and `140 × (U − P) > rate × P` with the condition's exact decimal rate. A post-cut row with `U ≤ P` is fee-free. With `U > P` and unresolved fee evidence it remains unlabelled, and pass two refuses if the maker-share join reaches it or it wins the first print match for an in-scope candidate inside the window, even outside the price band. Print price is price-weighted shares / shares. The print tail is independent of `as_of`, which anchors decay only. No print produces `no_print`; out-of-band effective price produces `price_band`; outside the horizon produces `scheduled_horizon`; only `repriced` positions are scored. |
| `ranker_latency_shift_secs` | 2 | First eligible print delay in the wrapper and pass two; distinct from the service's copy-latency budget. |
| `ranker_fill_window_secs` | 120 | Last eligible print delay, inclusive; one second later is excluded. |
| `ranker_slip_cents` | 0.5 | Pass-two cushion, `--slip-cents`: `eff = min(print_price + 0.005, 0.999)`. Pass-one leader-price statistics retain their diagnostic slip; schema-two survival uses pass two. |
| <a id="ranker-fee-rate"></a>`ranker_fee_rate` | 700 bps before 2026-11-21 00:02:59 UTC (`1795219379`); venue schedule from that second | Post-cut [fee labels](#ranking-copy-price) use the row's persisted second, and repricing uses the selected print's integer fill block second (`sample_t`). Pass two resolves each pass-one condition's scope evidence before labelling and requires a validated rate for each actionable unlabelled row and post-cut repriced position. A validated rate requires `feesEnabled=true`, `exponent=1`, `takerOnly=true`, and an exact family/rate pair (`crypto_btc_5m_15m_fees` → 500 bps or `crypto_fees_v2` → 100 bps). Earlier repriced positions use the historical rate. Net return is `payoff / (eff × (1 + fee_rate × (1 − eff))) − 1`, with the existing slipped price and rounding. |
| `ranker_price_band` | [0.15, 0.65) | Applied to slipped effective print price: inclusive floor and exclusive ceiling. Wrapper passes both limits to the ranker and manifest; current defaults match the copy band. |
| `ranker_maker_share_cap` | 0.5 | `MAKER_SHARE_CAP`: survival requires maker share **strictly below** this value. Share is unweighted window first entries in scope markets [labelled fee-free](#ranking-copy-price) / all such entries, before pair, horizon, price and pricing filters, with no print-tail extension. |
| `ranker_floor_tstat` | 3.0 | `FLOOR_TSTAT` / `--floor-tstat`: survival requires a defined decay-weighted t-stat at least this large, its standard error clustered by UTC entry day (`day_clustered_tstat`, `scripts/ranker_decay.py`: positions entered on one day count as one piece of evidence), positive weighted mean, more than one and at least `ranker_prod_min_trl` repriced positions on at least `ranker_min_active_days` distinct UTC days, and maker share below its cap. `tstat_net_ls` (`ls_tstat`) publishes this t. Coverage remains published as `fill_rate = n_filled / (n_total − price_band_drops)` (zero for an empty denominator); it is not a survival gate. `oracle_outcomes.csv` retains per-position evidence; Oracle 9 records `fee_rate_counts` for all repriced positions (keys formatted to three decimal places), `market_scope` and `inputs.market_scope_sha256` for the scope bytes it parsed. Publication preparation verifies those bytes for v9 and later; resume loads the saved request. The canonical hash of `oracle_manifest.json` is stored and read back as `ranking_batches.config_hash`. |
| `ranker_fdr_q` | 0.05 | Family significance / false-coverage-rate target for the #421 bake-off harness honesty layer (`docs/31-RANKER-BAKEOFF-METHODOLOGY.md`). The canonical strategy-level significance level — the `select_winner_or_nogo` winner gate and `winner_uncertainty` FCR `top_q` now read the named constant `RANKER_FDR_Q` (issue #436 A6); the Romano-Wolf StepM, Hansen-SPA, and AKM/MRSW inference in `scripts/ranker/oos_validation.py` still take it as their own method-level `size`/`alpha` default `0.05`. Bootstrap reps/seeds and CSCV group counts are method-internal parameters, **not** glossary'd (see `oos_validation.py` header). |
| `ranker_pbo_max` | 0.5 | Probability-of-Backtest-Overfitting ceiling in the #421 winner gate (`select_winner_or_nogo`, `scripts/ranker/bakeoff.py`): a config can only be declared WINNER when its CSCV `PBO < 0.5` (the IS-best config lands above the OOS median more often than not). Wired to the named constant `RANKER_PBO_MAX` (issue #436 A6 — it was glossary'd but the gate read a hardcoded `0.5`). A **degenerate** PBO (`NaN` from near-zero cross-config dispersion — #436 A7) fails the gate *safe* (`NaN < 0.5` is False → NO-GO). |
| `ranker_dsr_min` | 0.5 | Per-step Deflated-Sharpe survival gate (`apply_deflation_gate` threshold, `scripts/ranker/bakeoff.py`): within a trajectory step, candidate configs with deflated-Sharpe probability `< 0.5` are dropped before the policy acts. Wired to `RANKER_DSR_MIN` (issue #436 A6 — previously the hardcoded `threshold=0.5` default, never passed this value). Distinct from `ranker_pbo_max` (a leaderboard-level overfit ceiling) though both are 0.5. |
| `ranker_grid_dsr_min` | 0.95 | Leaderboard grid Deflated-Sharpe **advisory** floor (`RANKER_GRID_DSR_MIN`, `scripts/ranker/bakeoff.py`, issue #436 A6). The winning config's grid-DSR (`P(true SR > expected-max-of-N-nulls SR)` at the full pre-screen `N_GRID`) is surfaced in the decision (`winner_grid_dsr`) and flagged (`grid_dsr_advisory_low`) when below this bar, but is **NOT a hard gate**: the Romano-Wolf / Hansen-SPA / PBO panel already deflates the leaderboard, so gating the per-config grid-DSR on top double-counts the multiple-testing correction and would reject genuinely-good configs (a clean `+0.8`/period config deflates to grid-DSR ≈ 0.93 at `N=20`, below 0.95). `0.95` is the textbook Bailey-López-de-Prado deflated-significance level. Distinct from the per-step hard gate `ranker_dsr_min`. |
| `ranker_min_periods` | 24 | Minimum walk-forward periods (`as_of` cutoffs) the #421 winner gate requires before trusting the bootstrap panel (`RANKER_MIN_PERIODS`, `select_winner_or_nogo`, `scripts/ranker/bakeoff.py`, issue #436 B4). Below it the CSCV-PBO / Romano-Wolf / Hansen-SPA / Deflated-Sharpe gates degenerate to a **silent** always-NO-GO, so the verdict short-circuits to an **explicit** `insufficient periods: N < ranker_min_periods` NO-GO instead. `len(as_of_points)` equals the per-period return-matrix row count; `main`'s `--steps` default is raised to this and `BakeoffParams.min_periods` carries it (tests override to a low value for short synthetic trajectories). 24 ≈ two years of monthly cutoffs — the textbook minimum for stable CSCV/SPA inference; raising it pushes `as_of` further back where CLOB coverage thins (a #436 Phase E concern, surfaced not gated). |
| `ranker_eb_prior_var_floor` | 1e-9 | **Absolute** variance floor for the empirical-Bayes prior in the `eb_shrinkage_skill` estimator (`_EB_PRIOR_VAR_FLOOR`, `scripts/ranker/estimators.py`). The EB prior mean μ0 and variance τ² are **estimated from the cross-section** each scoring step (unlike the fixed `kelly_p_prior_*` Beta priors in `19-WINNER-FOLLOW-STRATEGY.md`). Since issue #436 C1, τ² is the **DerSimonian-Laird precision-weighted positive-part** estimate (not the old unweighted `Var(means) − mean(se²)`), floored to `ranker_eb_tau2_floor_frac · Var(means)`; this absolute `1e-9` is the deterministic fallback for a `<2`-finite-precision-candidate input (an undefined cross-section). |
| `ranker_eb_tau2_floor_frac` | 0.05 | Fraction-of-`Var(wallet means)` floor on the DerSimonian-Laird empirical-Bayes prior variance τ² in `eb_shrinkage_skill` (`_EB_TAU2_FLOOR_FRAC`, `scripts/ranker/estimators.py`, issue #436 C1). The precision-weighted (`1/se²`) positive-part MoM keeps short-track (`n ≤ 4`, huge `se²`) wallets from driving τ² negative, but its positive-part can still return ≈0 on a genuinely homogeneous cross-section; flooring τ² to `0.05 · Var(means)` keeps the shrinkage from fully collapsing (the old `max(prior_var, 1e-9)` sent `shrink → 0`, saturating every posterior onto μ0 and degenerating the ranking to insertion order). A **5% backstop**: it binds only when the DSL estimate is ≈0 — in normal operation the DSL value exceeds it and it never binds — and is small enough to preserve aggressive shrinkage. |
| `ranker_sd_floor` | 1e-9 | Shared per-position net-edge / CLV **dispersion** floor owned by `_SD_FLOOR` in `scripts/ranker_decay.py` (#436/#588). Both the uniform-weight and general reliability-weighted paths in `weighted_stats` return an undefined (`NaN`) t-stat when `sd <= _SD_FLOOR`, retaining their existing mean, dispersion, and effective-N reporting. Production consumers are `scripts/rank_72hr_buyandhold.py` and `scripts/latency_shift_rerank.py`; all five bake-off estimators in `scripts/ranker/estimators.py` import the same floor and drop undefined-dispersion candidates. This prevents floating-point noise in a constant-return series from becoming an extreme finite score. `day_clustered_tstat` applies the same floor to its day-clustered standard error. Distinct from `ranker_eb_prior_var_floor`, which gates the empirical-Bayes prior variance. |
| `ranker_min_trl` | 0 | Minimum track-record-length eligibility gate (`Criteria.min_trl`, `scripts/ranker/__init__.py`): a wallet is a follow-now candidate at cutoff `as_of` only with `≥ min_trl` in-sample positions. `0` = no gate (the honest permissive sentinel); the bake-off **sweeps** this in the criteria grid. The winning value fed #417: production adopted **20** at the 2026-07-03 run28 cutover — see `ranker_prod_min_trl`. |
| `ranker_embargo_secs` | 0 | Walk-forward embargo (`split_walkforward(embargo_secs=…)`, `scripts/ranker/oos_validation.py`): the forward track starts at `as_of + embargo_secs`, breaking leakage across the cutoff. `0` = no-op sentinel; swept in the grid like `ranker_min_trl`. The recency-decay anchor for the out-of-sample window is the existing `ranker_half_life_days` (#366). |
| `ranker_akm_near_tie_sigma` | 0.01 | AKM winner-inference near-tie guard (`scripts/ranker/oos_validation.py` `AKM_NEAR_TIE_SIGMA`, amendment A5 of the 2026-07-01 decision record on #417; **widened 1e-3 → 0.01 after run28**, `docs/33` §2): when the winner-vs-runner-up gap is below this many σ of the winner's SE, the conditional truncated-normal law is numerically ill-posed (CDF underflow → degenerate point CI; run24 hit this at a 0.00049σ gap, and run28's 0.003σ gap sat ABOVE the old 1e-3 guard yet still underflowed). Sized from measurement (2026-07-03): width-0 degeneracy observed at 0.001–0.003σ with jitter to ~0.005σ, well-posed by 0.01σ — 0.01 = the observed zone with 2–3× margin (docs/33's earlier '~0.08σ' estimate overstated it ~20×). Below the guard, `akm_inference_on_winners` returns the honest UNCONDITIONAL normal CI (`conditional=false`). |
| `bench_gate_eval_periods` | 6 | Forward-bench promotion gate (docs/32 §3, pre-registered): the SINGLE evaluation look happens at T0 + this many 30-day periods, using the fixed-n empirical-Bernstein bound (valid at one look). |
| `bench_gate_max_periods` | 12 | Forward-bench gate: the one pre-registered extension horizon (taken iff the CI straddles 0 at the first look). Forced decision here; default = keep incumbent. |
| `bench_gate_alpha` | "0.05" | Forward-bench gate: total error budget, Bonferroni-split evenly across the challenger arms (two arms → 0.025 each). Decimal string, parsed to `Decimal` where consumed. |
| `bench_gate_regime_guard_days` | 60 | Forward-bench gate: a challenger is adoptable only if its trailing-this-many-days paired difference is ≥ 0 at the look (regime guard — a stale early lead cannot promote). |
| `ranker_churn_cost_usd` | 0.75 | Per-admission copy entry cost (USD) for the #421 bake-off churn axis (`RANKER_CHURN_COST_USD`, `scripts/ranker/bakeoff.py`, issue #436 D3), **swept `{0.0, this}`** so the policy ranking's churn sensitivity is measured, not assumed. Anchored to a real entry cost: the copy-trader is a Polymarket **taker** on entry and **holds to resolution** (no exit leg), so per new $25 position the cost ≈ the taker fee `25·feeRate·(1−p̄) ≈ $0.625` at a blended ~`0.05` category rate and band-center `p̄≈0.5` (`fee = C·feeRate·p·(1−p)`; docs.polymarket.com/trading/fees, verified 2026-06-09), plus ~`$0.12` slippage ≈ `$0.75`. Charged on the **positive-part L1 weight movement** `Σ max(Δweightᵢ, 0)` (`_churn`): for the hard-set policies (weight 1.0) this equals the count of newly-admitted wallets; for `policy_online_weighting` it also charges a weight ramp-up. Operator-tunable (it is a sweep anchor, not a hard threshold). |
| `ranker_bakeoff_max_backtests` | 30_000 | Compute-budget ceiling on the #421 bake-off search surface (`RANKER_BAKEOFF_MAX_BACKTESTS`, `scripts/ranker/bakeoff.py`, issue #436 D2): `run_bakeoff` refuses (raises `ValueError`) a grid whose **`n_grid_full × steps`** — the naive injected-set backtest count — exceeds this, so "keep N bounded" is an enforced number, not a hope. The committed 12-level criteria sweep gives `n_grid_full = 5·2·4·12·2 = 960` configs × `ranker_min_periods`=24 steps = `23 040`, under the ceiling; the in-run `MemoizingBacktestRunner` collapses the **realized** count far below the naive bound (the churn axis 2× exactly, plus every repeated followed set). Per-run overridable via `BakeoffParams.max_backtests`. A conservative bound — screened-out estimators never run a trajectory, so real compute is lower still. |
| `clv_compare_mid_bias_max` | 0.05 | CLV source-comparison gate (issue #429 PR2, `scripts/ranker/clv_source_comparison.py` const `MID_BIAS_FLAG`): max acceptable median \|CLOB price − trades-last price\| on shared hourly buckets for the trades series to count as a sound CLV proxy. Above it (or no intersection to verify), trades is never recommended as a price-series source — the verdict falls to `clob_only`. Mirrors the issue's "flag if median abs diff > ~0.05". |
| `clv_compare_proxy_suffices_spearman` | 0.95 | CLV source-comparison gate (#429 PR2, const `PROXY_SUFFICES_SPEARMAN`): if the per-wallet `true_clv`-vs-`proxy_clv` rank Spearman is ≥ this, the CLOB series barely re-ranks vs the `proxy_clv` we already have → verdict `proxy_clv_suffices` (don't build the price-series pipeline). Sampling noise pushes the statistic toward 0, so it cannot spuriously trigger this gate. |
| `clv_compare_trades_dominates_pp` | 20 | CLV source-comparison gate (#429 PR2, const `TRADES_DOMINATES_PP`): trades-bucket coverage must exceed CLOB coverage by ≥ this many percentage points (AND be a sound proxy per `clv_compare_mid_bias_max`) to select `trades_only`. |
| `clv_compare_trades_fill_min_pp` | 5 | CLV source-comparison gate (#429 PR2, const `TRADES_FILL_MIN_PP`): min coverage (percentage points) the trades series must add beyond CLOB (AND be a sound proxy) to select `clob_primary_with_trades_fill`; below it the trades pass is dropped (`clob_only`). |
| `true_clv_coverage_warn_pct` | 30 | Warn floor (percent) for the `true_clv` estimator's *position-level* CLOB coverage, checked in `suff_stats.materialize` when the optional `market_price_history` + `token_conditions` views ARE registered (issue #429 PR4): the share of materialized positions carrying a non-NaN `true_clv_close`. `true_clv` is best-effort (PR2's ~63.6% market-level ceiling, less at position level), so 30 catches the degenerate/mis-wired case (≈0% — empty backfill or a broken join) without false-warning on the expected partial coverage. Distinct from the bootstrap-side `prices_history_coverage_warn_pct` (market-level, Rust). Const `TRUE_CLV_COVERAGE_WARN_PCT` in `scripts/ranker/suff_stats.py`. |
| `maintenance_interval_secs` | 600 | `ServiceConfig` field (issue #350 WS1 PR-D). The first maintenance tick runs at startup; this interval's sleep follows each completed tick (inactivity + underperformance knockout + streamed backfill). A tick that left wallets unstarted (possible only after its launch deadline) is followed at once. Otherwise a read of the latest ranking batch identifier at each [`maintenance_batch_check_secs`](#maintenance_batch_check_secs) check ends the sleep when it returns an identifier no tick has read and no earlier sleep woke for; a batch the ticks already read (applied or failing) keeps this interval, a failed read waits for the next check, and a read still pending at the interval's end is dropped. `0` disables the tick entirely (skipped, not a zero-duration loop). The task is spawned only when `supabase_url` is non-empty and this is `> 0`. `PE_MAINTENANCE_INTERVAL_SECS`. One monotonic launch deadline covers mutex waiting, full rerank, replanning, live reentry and knockout/backfill; while the trade poller is scheduling, an admission with wallets waiting for the mutex starts the cancellation of an unflagged routine anchor refresh within one `trade_poll_interval_secs` (see `trade_reconciliation_concurrency`) and takes the mutex once that refresh unwinds and any earlier holder in line finishes (another preparation, a retention drain, a flagged refresh, or an install already sent); a preparation with no wallets takes no mutex. Expiry prevents new brackets and optional retries; started work drains and completed acceptances use existing publication checks. Unstarted wallets remain retryable without failure, cooldown or attempted status. Launch order uses per-wallet queue keys in the shared admission preparer: first offers take keys in rank order, each started wallet moves behind every waiting wallet, and keys survive ranking-batch and capacity resynchronization. Each round observes and selects its batch before constructing live re-entry. Its first admission wave combines the due full-rerank transition's newcomers (otherwise knockout backfill candidates) with eligible non-failed re-entries, ordered by the shared per-wallet queue. A re-entry with a counted admission failure since it was last live (see [`admission_retry_secs`](#admission_retry_secs)) waits for the closing call after additions (#749); when there was no addition wave, the closing call offers the whole eligible re-entry population. A newly observed batch resets persistent parking and permits same-round reconsideration. The launch log's `first` means the first admission wave of the round. `admission launch order` reports `path`, `first`, `eligible`, `started`, `started_previous_keys` and, for a call that waited for the bracket lock, `lock_wait_started_unix_ms` and `lock_wait_ms`; `maintenance admission budget completed` reports `attempted_batch_id`, `applied_batch_id` and `capacity_generation` alongside its timing and outcome counts; a tick's first successful read of a new ranking batch identifier logs `ranking batch observed`. |
| <a id="maintenance_batch_check_secs"></a>`maintenance_batch_check_secs` | 30 | **Module const** `BATCH_CHECK_SECS` in `service::watchlist_maintenance` (not a TOML/env key). While the maintenance loop sleeps after a tick it reads the latest ranking batch identifier; each read starts this long after the previous one finished, so a batch published early enough for a check to finish before the sleep ends is noticed within this period plus the time of a read already in flight and of the read that sees it; one published later is read by the next tick, before that tick builds its admission wave. A failed read waits for the next check. Chosen equal to the `trade_poll_interval_secs` default; an operational default, not a calibrated value. |
| `inactivity_threshold_secs` | 259_200 | `ServiceConfig` field (#350 WS1 PR-D). A live wallet idle (no observed trade) ≥ this many seconds is evicted, unless it is a proven winner (then spared up to `inactivity_hard_cap_secs`). 72 h. Inactivity uses the Activity clock (#511), falling back to the delivery cursor; ranking timestamps seed that clock without an admission grace period. Every accepted anchor installation MAX-advances it to the newest acquired activity source timestamp (baseline and tails for runtime brackets, all three full reads for boot's direct bracket) before the anchor commit and membership publication, without changing the delivery cursor; neither the cutoff nor the current time supplies this update. An inactive ranked survivor is removed by the next successful knockout publication that includes it; `maintenance_interval_secs` is a post-tick sleep, not an eviction deadline. Remembered evictions prevent repeat backfill for the maintenance-loop lifetime and applied batch; a restart resets them. Applies only under `watchlist_membership_mode = knockout`; under `full_rerank` the knockout removes only underperformers (owner 2026-11-04). TOML only: not forwarded from the environment (`config.rs` allowlist). |
| `inactivity_hard_cap_secs` | 604_800 | `ServiceConfig` field (#350 WS1 PR-D). Hard ceiling on sparing a proven winner from inactivity eviction: past this idle span the wallet is evicted unconditionally (a winner silent for a week is more likely abandoned than patient). 7 d. Applies only under `watchlist_membership_mode = knockout`. TOML only: not forwarded from the environment (`config.rs` allowlist). |
| `bench_overfetch` | 10 | `ServiceConfig` field (#350 WS1 PR-D). Accepted for configuration compatibility only; no runtime effect. Membership maintenance reads every survivor of one pinned ranking batch and applies fences before the configured cap (unbounded at `active_watchlist_size = 0`). `PE_BENCH_OVERFETCH`. |
| `demotion_min_trades` | 10 | `ServiceConfig` field (#350 WS1 PR-D). Minimum settled fills before either the underperformance demotion (`WalletEdgeStats::should_demote`) or the proven-winner inactivity exception (`is_proven_winner`) applies — no judgement on small samples. `PE_DEMOTION_MIN_TRADES`. |
| `demotion_cb_alpha` | "0.10" | `ServiceConfig` field (#350 WS1 PR-D), a decimal string parsed to `Decimal` at startup (never `f64`). Empirical-Bernstein confidence level α for the demotion upper-CB and the proven-winner lower-CB over the per-fill **dollar** realized edge with the observed range `R̂ = max − min` as the bounded-support proxy (Maurer-Pontil empirical variant; in formula parity with the ranker-harness template `scripts/ranker/demotion.py` per #440). `PE_DEMOTION_CB_ALPHA`. |
| `demotion_pnl_window_secs` | 2_592_000 | `ServiceConfig` field (item 3.1 of the 2026-07-01 decision record on issue #417). Trailing window (seconds; 30 d) for the demotion realized-P&L conjunct: `WalletEdgeStats::should_demote` requires the dollar P&L over fills **settled** within this window to be negative, so a large historical winner carries no unbounded bleed allowance. Lifetime `realized_pnl` remains an audit field. `PE_DEMOTION_PNL_WINDOW_SECS`; seeded in `service_config` (admin-editable) since the 2026-07-03 cutover PR. |
| `watchlist_membership_mode` | `knockout` | `ServiceConfig` field (text), **added at the 2026-07-03 run28 cutover**. Who owns structural watchlist membership between ranking batches: `knockout` (legacy — the push is score-update-only; the maintenance tick's knockout+backfill is the sole membership path) or `full_rerank` (each batch transition replaces structural membership with the triggering batch's `ranking_entries` **survivors**, subject to `active_watchlist_size`, pinned by `batch_id` (#542) — the read is verdict-filtered since #518, so the cap bounds survivors rather than selecting a raw top-N — wallets re-earn their structural slot every push; live still excludes fenced and boot-deferred wallets until proved admission; run28 `docs/33` §5 found knockout-only the worst policy and full re-rank the most robust — note the POLICY evidence is at the weekly cadence run28 tested; the 4h push cadence was an earlier data-freshness target per the docs/32 §1 adoption entry; publication now follows each completed cycle). Run28 fixed `k=25` and did not sweep width. Earlier fixed paper widths were operator-directed experiments; the current all-survivor default is the #757 owner decision, not a run28-backed choice of N. Memoryless by design: the ranker's verdict overrides live demotion memory at each batch; the #473 demotion gate still runs BETWEEN batches as the intra-cycle rail. **Boot-frozen** (`PE_WATCHLIST_MEMBERSHIP_MODE`; the maintenance loop is built once at startup — deliberately NOT in `service_config`); parse is fail-fast when the maintenance loop is enabled (Supabase configured + non-zero interval; the mode is inert otherwise). The cutover deploy sets `full_rerank`. |

### Wallet enumeration and relocated chain primitives

Wallet discovery is now the **all-category Polymarket leaderboard** sweep
(#335). The Dune client was deleted in #335; the on-chain `eth_getLogs`
enumeration path, the delta scan, and funder discovery were deleted with the
`pe-source-onchain-polygon` crate in #326 — see `docs/28-OPERATOR-GRAPH-ARCHIVE.md`.
The on-chain CTF market-resolution scan and its `eth_getLogs` bisect primitive
were removed in #369 when CLOB became the **sole** market-resolution source. The
few Polygon PoS contract constants the surviving migration/events paths still
need were relocated into `crates/bootstrap/src/chain.rs` (each keeps its
`verified <date> from <source>` comment and a self-validating keccak test):

| Symbol | Purpose |
|---|---|
| `pe_venue_polymarket::{CTF_EXCHANGE_V2, NEG_RISK_CTF_EXCHANGE_V2, TOPIC_ORDER_FILLED_V2}` | Bootstrap re-exports the CTF identities and shared fill topic for legacy enum-state synthesis. See [live BUY routes](#polymarket-live-buy-routes). |
| `pe_bootstrap::chain::{ALL_EXCHANGE_CONTRACTS, ALL_ORDER_FILLED_TOPICS, TOPIC_ORDER_FILLED_V1}` | Legacy enum-state synthesis in `migrate::auto_migrate_legacy`; the aggregates include the venue-owned V2 constants. |
| `normalise_condition_id` | `0x` condition-id canonicalisation shared by the Gamma `/events` sweep (relocated from `dune.rs` in #335). |

Surviving cache/cursor artifacts — legacy, **read-only** on the Dune path:

| Key | Default | Meaning |
|---|---|---|
| `wallet_cache_mutation_lock` | `<cache_path>.lock` | Persistent kernel-held `flock(2)`/`fs2` inode (`pe_bootstrap::lock::CacheMutationLock`) acquired centrally before every read-write `WalletCache::open`, including named and no-argument `all`; true readers use `open_read_only`. Acquisition opens without truncation, takes the exclusive nonblocking lock, then writes only the live holder's decimal PID. Process death releases the kernel lock but never removes the inode; PID text is diagnostic and is never reclaimed. Forge activation acquires persistent loop → one-shot run → cache locks in that sole order. |
| `wallets.polymarket_contracts_seen` (column) | `i64`, default `0` | Legacy OR-merged V1/V2 CTF-exchange attribution bitmask. Its on-chain enumeration writer was removed in #326, so every wallet is now left `0`; the column persists for schema backward-compat. |
| `wallet_enum_completed_contracts` / `wallet_enum_topic_hashes` / `wallet_enum_chunk_progress` (cursors) | `source_cursor` keys (`pe_bootstrap::migrate::CURSOR_WALLET_ENUM_*`) | Legacy on-chain enumeration progress. Still written once by the `wallet_set.json` → SQLite migration (`migrate::auto_migrate_legacy` → `save_enum_state`) as a migration-audit marker, but **no longer read** — the reader (`load_enum_state`) and the `enumerate` subcommand were removed in #335. |

**Trade-fetch scope (issue #181).** The per-wallet trade-fetch list comes from
`cache.wallets_with_source_bit(SRC_LEADERBOARD)` — wallets discovered via the
leaderboard sweep / legacy migration — not `cache.all_pile_wallet_hexes()` (the
full multi-million-row pile), which would explode the per-wallet Polymarket API
call count.

### Trade classification

| Key | Default | Meaning |
|---|---:|---|
| `add_high_confidence_threshold_ppm` | 700_000 | "high-confidence Add" classification threshold (= 0.70) |
| `exit_high_confidence_threshold_ppm` | 700_000 | "high-confidence Exit/Trim" |
| `near_close_remaining_pct` | 10 | Position fraction remaining after Trim that flips it to Exit |
| `unknown_classification_blocks` | true | An `Unknown` action is never copied |
| `flip_requires_human_approval` | true | Default-deny flip until `flip_human_approved = true` is set in config |

### Winner-Follow evaluation (`WinnerFollowConfig`)

| Key | Default | Meaning |
|---|---:|---|
| `slippage_rate` | 0.01 | Expected proportional BUY slippage applied once to the all-in per-share cost after signed principal and the compact-schedule fee. Canonical default: 100 bps. |

### Service health (`HealthState`)

| Key | Default | Meaning |
|---|---:|---|
| `source_freshness_window_seconds` | 60 | Seconds without an event before a source is considered stale in `/health/ready` |
| <a id="watchdog_feed_quiet_window"></a>`watchdog_feed_quiet_window` | 20 min | Constant `FEED_QUIET_WINDOW` in `scripts/pe_watchdog.py` (merlin's watchdog), no config key. A not-ready `/health/ready` episode whose every answer lists only `activity_ws_unavailable` or `activity_ws_redundancy_degraded` messages the owner only once it has lasted this long: copying continues through the polling backup, and Polymarket's announced trading-engine restarts silence the feed for up to about 15 minutes. Any other not-ready answer in the episode messages at the second consecutive check (`docs/35` "Logs and watchdog"). |
| <a id="watchdog_slow_connect"></a>`watchdog_slow_connect` | 2 s; 30 min; 30 | Constants `SLOW_CONNECT_SECONDS`, `SLOW_WINDOW` and `SLOW_CLEAR` in `scripts/pe_watchdog.py` (merlin's watchdog), no config key. Each run opens one new connection from the VPS to `clob.polymarket.com` and one to `data-api.polymarket.com`. One that needs more than 2 s from start to completed TLS handshake, or never completes it (DNS, connect, timeout, TLS or certificate failure), is a bad sample. A second bad sample to the same endpoint less than 30 minutes after the first messages the owner; 30 good samples in a row resolve it. A probe that could not run gives no sample and leaves the count unchanged (`docs/35` "Logs and watchdog"). |
| <a id="watchdog_venue_refusals"></a>`watchdog_venue_refusals` | 12; 30 min; 20 | Constants `VENUE_REFUSALS`, `VENUE_WINDOW` and `VENUE_CLEAR` in `scripts/pe_watchdog.py` (merlin's watchdog), no config key. A refusal is a pe-service warning that Polymarket answered a request with HTTP 429 that is retried, or that a fixed-end activity reconciliation or an anchor refresh gave up its activity or positions read over HTTP 429 or a retryable HTTP status. `VENUE_REFUSALS` of them within `VENUE_WINDOW` of journal time message the owner; `VENUE_CLEAR` successful, complete reads of the VPS journal without one, while pe-service is active, resolve it: a refusal or a failed journal seek restarts that count, any other failed read, a full read and a stopped pe-service pause it. `VENUE_REFUSALS` is above what one request can log under `reconciliation_rate_limit_max_retries` (`docs/35` "Logs and watchdog"). |
| <a id="watchdog_config_reads"></a>`watchdog_config_reads` | 3; 5 min | Constants `CONFIG_READ_PROBLEM` and `CONFIG_READ_WINDOW` in `scripts/pe_watchdog.py` (merlin's watchdog), no config key. pe-service rereads its settings (`service_config`) and its live accounts (`accounts`, then `account_credentials`) from Supabase every 30 s, and the accounts once at boot, and warns when a read fails (the texts in `CONFIG_READ_FAILURES`). Each such warning counts once per journal record. `CONFIG_READ_PROBLEM` of them within `CONFIG_READ_WINDOW`, ending at one at most `CONFIG_READ_WINDOW` before the check, message the owner once, quoting that burst's record the check read last; a check that finds none within `CONFIG_READ_WINDOW`, on a complete read of the VPS journal while pe-service is active, resolves it. The `live accounts snapshot is stale …` warnings keep their own message because staleness can have other causes, so after a counted accounts-read failure either one, or both, can still message if a copy arrives or a live order is pending before the next good read (`docs/35` "Logs and watchdog"). |
| <a id="watchdog_late_batch"></a>`watchdog_late_batch` | 7 gaps; 2 h | Constants `LATE_GAPS` and `LATE_MARGIN` in `scripts/pe_watchdog.py` (merlin's watchdog), no config key. Each check reads the newest `LATE_GAPS` + 1 `ranking_batches` rows; the usual gap is the median of the `LATE_GAPS` gaps between their `created_at` times, so one long gap such as a planned stop does not move it. Once the newest batch is older than the usual gap plus `LATE_MARGIN`, the owner is messaged that the Forge loop may be stalled or stopped; a newer batch resolves it. A failed read, or one with fewer than two rows, checks the newest batch and usual gap of the last good read. The usual gap grows with the Forge cache (about 9.3 h in late November 2026, 11.0 h on 2026-12-18), which a fixed limit could not follow (`docs/35` "Logs and watchdog"). |
| <a id="watchdog_missed_copies"></a>`watchdog_missed_copies` | 08:07 America/Chicago; 2026-12-10; 1 hour; 128 MB | Constants `AUDIT_SLOT` and `CT`, `FIRST_EXPECTED_DAY`, `LOOK_BACK_SECONDS` and `MAX_LOG` in `scripts/missed_copy_check.py` (merlin's daily watchdog), no config key. Audit day D is the Central-time day before the most recent elapsed slot; detect coverage gaps since the last earlier report or the first expected day. Look back one hour for first BUYs and query service decisions and fills from one hour before D to one hour after D; only in-day fills count toward the daily total. Refuse a paper log above the 128 MiB read bound (`docs/35` "Logs and watchdog"). |
| `DISK_FREE_WARN_BYTES` | 15,000,000,000 bytes (15 GB) | Compiled `disk_monitor` constant, no TOML/env key. Below this on any durable filesystem, `status.json` reports `disk_low: true` and one ERROR logs the transition; readiness is unaffected (an alarm only; the floor stops the service). Recovery to at least this clears the flag and logs INFO. |
| `DISK_FREE_FLOOR_BYTES` | 5,000,000,000 bytes (5 GB) | Compiled `disk_monitor` constant, no TOML/env key. Startup refuses before writable initialization below this; a runtime sample below it fails the critical owner and requests coordinated shutdown. |
| `DISK_SAMPLE_SECS` | 60 s | Compiled `disk_monitor` constant, no TOML/env key. The named critical owner samples immediately, then at this cadence regardless of `status_interval_secs`; sampling errors WARN and retry at the next tick without initiating shutdown. |
| `PAPER_CHECKPOINT_SECS` | 1 s | Compiled `disk_monitor` constant, no TOML/env key. Paper-state WAL checkpoints: when the owner starts, the service's shared paper-state connection stops checkpointing inside its commits (`wal_autocheckpoint = 0`); the owner then runs `wal_checkpoint(PASSIVE)` on the handle's checkpoint connection, which writes no rows, so its syncs never hold the shared connection, immediately and at this cadence, one at a time, in a blocking task that main joins at shutdown within `POST_ABORT_JOIN_BOUND`, while free-space sampling continues. It copies only committed frames, including while a caller-owned batch is open. If the setting cannot be stopped (read back as 0), the critical owner fails. A partial checkpoint (behind a reader or a concurrent commit) or a busy one (another process checkpointing) is not a failure: the next tick continues. An SQL error logs one ERROR, retries every tick and never stops the owner, while the WAL grows; the next error-free call logs INFO. Checkpoint progress itself is not alarmed. CLI, migration and test handles keep SQLite's automatic checkpoints. |

Disk checks cover the parent directories of `source_event_log_path`, `paper_state_db_path`,
`event_log_path`, and `status_path`, once per device. Before a parent exists,
its nearest existing directory supplies the filesystem sample; startup creates no directory for
this check.

### Agent-friendly log layout

pe-service writes one snapshot file and one log stream (so an agent reads one tiny file for health
and one bounded stream for detail):

| Artifact | Shape | Use |
|---|---|---|
| `status.json` (`status_path`) | single file, atomically rewritten every `status_interval_secs` | **current health snapshot** — includes the embedded source `revision`, top-level `applied_config_hash`, sticky named `tasks` with class/state/typed failure, `status_error`, the prior financial/source/live fields, optional `runtime_config` (applied hash, applied canonical `sizing_mode` text, and separately typed rejected raw proposal), and optional `watchlist_projection` (`pending`/`applied` token, count, time plus `last_error`). Optional `live_wallets` and `live_wallets_at_unix_ms` sample the live snapshot minus durable fences (`effective_projection_entries`) together with its time under the structural writer lock. A fence-read failure omits both fields; it never substitutes an empty list. `watchlist_size` is the live snapshot's membership count before that fence subtraction; `watchlist_target_size` is the last safely applied runtime cap. Read this first; no grep. |
| stderr, stored by journald | one flattened JSON object per line; `RUST_LOG` (default `info`) selects detail and WARN/ERROR are always written | read with `journalctl -u pe-service -o json --all` (or `-o cat`); journald keeps about two weeks (`docs/35` "Logs and watchdog") |

| Config | Default | Description |
|---|---|---|
| `status_path` | `./status.json` | `ServiceConfig` field. Path of the health snapshot. `PE_STATUS_PATH`. |
| `status_interval_secs` | 30 | `ServiceConfig` field. Seconds between `status.json` writes; `0` disables. `PE_STATUS_INTERVAL_SECS`. |
| `jsonl_log_path` | `./paper.jsonl` | `ServiceConfig` field, accepted for compatibility and unused: pe-service writes no log files. `PE_JSONL_LOG_PATH`. |

### Durable log, migration, and supervisor boundaries (#544)

`pe-event-log::Scanner` is the single physical verifier for source and paper logs. It reports the
resolved path, physical verified-tail offset, last sequence, and last hash while checking file and
frame boundaries, size, checksum, decompression, envelope decode, sequence, stored raw-payload
hash, and BLAKE3 chain. Only a scanner-proven incomplete final frame may be truncated and
synchronized under the exclusive writer lock; interior corruption and every other mismatch are
fatal. Append, flush, or synchronization uncertainty poisons the writer. The account-tagged
`live_journal.log` uses its native verified replay for the same binding fields. An ordinary
installed boot holds that lock while binding the recorded activation prefix. A compatible
`<source-log>.boot-checkpoint` is format 2 at retention epoch zero and format 3 once an authority
exists: scanner/reducer versions, mode, activation, generation, path/tail/offset, window hash,
reducer projections and `receipt_count`, without a receipt list; format 3 also binds `retention_epoch`.
`<source-log>.boot-checkpoint.receipts` holds fixed 80-byte records:
32-byte receipt hash, little-endian receive milliseconds (`i64`), little-endian byte offset
(`u64`, absent encoded as `u64::MAX`), and BLAKE3 of the preceding 48 bytes. Record position i
implies source sequence i. Boot reads the named records sequentially, validating every checksum,
offset bound/order and the manifest's last sequence/hash. The in-memory receipt index holds the
records from the retention boundary to the tail plus a constant-size summary of the retired ones
(a BLAKE3 commitment over their records, their newest receive time and the two highest records);
it reads retired records from this file on demand and treats a failed read as a missing receipt
(#745). Records below the retention boundary are durable metadata,
including old fills' receipt times, and survive checkpoint loss, invalidation and recovery. Invalid
records in that prefix beside a punched log require restoration of a coherent capture. Without
retention, invalid records select a full verified walk and a fresh receipts file from record zero.
Bytes beyond `receipt_count` are uncommitted garbage only above the committed retention boundary.
A format-1 manifest converts once, synchronizing its sidecar before
atomically replacing the manifest; failed conversion retains format 1 and its boot index.
Compatibility still requires checksum, version, mode, path, activation and tail checks. With
readable inactive authority,
boot defers the exact raw-prefix BLAKE3 check and scanner-verifies only the suffix; its completion
line records `prefix_verification="deferred"`, the loaded binding and `prefix_blake3`. Missing,
damaged or incompatible checkpoints and active or unreadable invalidation authority select a
verified rebuild. With retention, rebuild authenticates every pin, restores the dense receipts
prefix, feeds reducer pins in receipt order, then walks the suffix through the committed
`retained_tail`. A shortened suffix before that tail refuses without truncation; only an incomplete
final append beyond it may be repaired. Runtime indexed reads verify individual retained frames.

The critical `source_checkpoint` owner starts after HTTP listening. Its single cancellable blocking
job slot verifies the loaded prefix, continues the same hasher to the frozen boot tail, then
serializes and publishes the frozen initial manifest and pre-consumption reducers, capturing
only receipts beyond the installed manifest count. A mismatch,
read error or binding inequality quarantines checkpoint use and triggers coordinated restart. A
failure to durably install quarantine (checkpoint lock, invalidation-record read, record rename
or directory sync) carries `CheckpointInvalidationFailed` and exits 78, including when no
checkpoint is present. Before rename nothing changes; after rename the visible active record
refuses pre-invalidation candidates even if its directory sync failed.
The checkpoint-invalidation systemd drop-in prevents automatic restart for this status. Main
retains and bounds the blocking-child join independently of async supervision; the job slot
carries a quarantine failure to main even after shutdown stopped the owner, and status 78 takes
precedence over join/shutdown timeouts. Cancellation discards late computation results and starts
no further publication; an already-started publication finishes.

All publishers share one persistent `<checkpoint>.lock` inode and the durable
`<checkpoint>.invalidation` record (`generation`, `active`, and the installed old-binary fence;
absence means generation zero/inactive). Invalidation first atomically installs and syncs the
active next-generation record, preserving the fence, then removes the manifest and cuts receipts
back to the durable prefix below the retention boundary (removing them only without retention).
The record never contains checkpoint bytes. Publication
compares artifact applicability, reducer version, tail, binding and prefix under the lock and
installs only an authorized candidate. Under that lock it writes only new receipt records at
their positions, preserving committed bytes, then fsyncs the sidecar before the manifest's
existing temporary-file/fsync/rename/directory-fsync install. A crash before manifest installation
leaves the previous manifest and its receipt prefix valid. Publication compares the captured
retention epoch with the authority under the lock; a newer epoch may replace a same-tail checkpoint
with a changed window digest, and an older epoch is refused. `--prepare-source-checkpoint` uses
the same publication path and never installs the fence. A verified current-generation publication
clears active
only after durable installation. Clearance is automatic on a verified current-generation
publication, whether by the next boot's full walk or `--prepare-source-checkpoint`; there is no
separate clearance command. Unreadable authority makes boots full-walk and refuses publication
until quiesced recovery. Once fenced, recovery installs and syncs a fenced active next-generation
record before removing the checkpoint and retaining the receipts prefix. The persistent lock,
retention authority and feed files remain. Never delete the receipts file by hand.
Preparation reads authority first, captures open rows before its finite source
bound, and full-walks when the record is active or undecodable. A proven wrong prefix digest
invalidates only the still-current artifact, generation and retention epoch; if any changed,
preparation starts again, including after an authority commit before checkpoint publication.
Its durable publication receipt is documented in the
[deploy runbook](35-PE-SERVICE-DEPLOY-RUNBOOK.md#737-release-1-checkpoint-restart-and-rollback).

Hourly scanner-verified extensions reuse the frozen reducers and hasher and retain their originating
generation. Successful walks advance that state even when publication is refused or fails. Walk,
reducer, binding or changed-generation failures trigger coordinated restart. Publication I/O
failures retain the exact serialized bytes and original capture time for retries; the next hourly
candidate replaces a pending one. Other protocol refusals discard the candidate. Every attempt
logs the age of the last binding this owner successfully published. The walked binding is reused
only while that writer remains sole appender and its synchronized tail equals its byte cursor,
which detects external length drift but not equal-length rewrites of verified bytes (#572, #737).

| Compiled checkpoint default | Value | Owner |
|---|---|---|
| `CHECKPOINT_PUBLISH_SECS` | 3,600 s | `source_checkpoint`: hourly incremental capture/publication interval; no TOML/env setting. |
| `CHECKPOINT_RETRY_SECS` | 60 s | `source_checkpoint`: retained serialized-candidate publication retry; no TOML/env setting. |

### Paper source retention (release 2)

| Term / compiled policy | Canonical value / contract |
|---|---|
| Troubleshooting buffer | 7 days by frame receipt time; decisions updated within this buffer retain all recorded source inputs. No TOML/env setting. |
| Advance cadence | At most once per 24 hours after `advanced_at`; first attempt on the owner's first hourly tick, after `CHECKPOINT_PUBLISH_SECS`. Startup finishes a committed epoch but never moves the boundary. |
| Boundary and pins | Punch unpinned whole 4 KiB blocks below the first frame in the buffer, never beyond the last frame or through the header block. Pins are sorted unique sequences with offset, hash and predecessor hash. Membership since Start means since the generation's first Start; financial evidence and projection obligations follow the latest financial era. Activation binding, decision evidence, identity pages, outstanding obligation closures, every receipt the running poller still holds (current obligations and frozen attempt selections) and reducer inputs stay readable. Open and recent decision-history pins keep their existing rules. Reducer pins alone are replayed into reducers. |
| Pauses | The entire job, including finishing a committed epoch, pauses without a Start, until the generation's seal naming its first Start exists, or while a source-referencing live-journal record or any dispatch seed holds evidence. A successor Start does not pause retention. Live evidence is never erased. |
| `<source-log>.retention` | Versioned checksummed authority, atomically installed and directory-synced: epoch, advance time, boundary, chain head, pins, pathless synced `retained_tail`, and committed feed entries (epoch, frame count, length, BLAKE3). A missing/invalid authority beside a punched log refuses boot. |
| `<source-log>.feed/<epoch>.frames` | Compact verbatim feed frames in sequence order, kept long-term. Only committed epochs are read/captured; empty epochs have no file. Each file authenticates its count, length, hash and frames against dense receipt records. Feed files are audit evidence, not boot rebuild inputs. |
| Receipts prefix | `<source-log>.boot-checkpoint.receipts` stays dense from sequence zero. Records below the boundary are durable retention metadata and survive every invalidation/recovery intermediate state; publication replaces only the suffix. Disk metadata remains unbounded; memory holds only the retained window and a constant-size commitment to the retired records, which every advance's audit rebuilds from this file (#745). |
| Old-binary fence | The service installs a field in the existing invalidation record before listening and never removes it; staged preparation never writes it. An old executable refuses checkpoint use/publication after the fence. A checkpoint loaded earlier cannot be revoked, so deploy must clear the process census with the unit disabled and stopped before swapping the binary. Recovery is fix forward. |
| `Erased` | Exact source read below the boundary without a pin fails closed, even if bytes survive in a shared block. Recheck the index after physical I/O, on success or failure, to cover a concurrent commit. Retained reads still verify normally. |
| `Retired` | A full-prefix walk ending at/below the boundary, qualification re-verification or first-era complete-prefix tool refuses before selection once required history has retired. Successor preparation and Start use the retention-aware boot-equivalent source-index rebuild. Sealing stays at boundary zero. |
| Superseded anchor proofs | Blank `proof_json` to `{}` one row per cancellable transaction (a transaction's hold grows with the proof bytes it clears), keeping each wallet's newest proof and every row's balances/cutoffs; skip already blank rows, told by their 2-byte length from the record header without reading past their balances. Within a run, each transaction resumes after the largest key the previous one blanked; a proof superseded behind that key waits for the next run, which starts from the beginning. No `VACUUM`. |
| Retention database pacing | Every hold of the shared connection by the retention job — drain-list read, blanking batch (1 row), candidate page (32 wallets), eligibility check that reads the database, wallet removal, drain transaction (at most 64 trade ids, terminal ones included) — logs its lock time and is followed by a pause at least as long as it held the connection, never under 50 ms; cancellation (for admission drains, the deadline) is checked before the next hold, and a cancelled job does not read the drain list again. Admission preparation's drains follow the same rule; its drain-list read is paced only when it then drains a listed addition, and a read that finds none of its additions listed starts no retention work and takes no pause. A check answered in memory holds nothing and takes no pause. This bounds the job's duty cycle only, not mutex fairness or any waiter's maximum wait. Wallet-scoped reads are index searches: a page takes one `activity_groups` seek per wallet and an index range of at most 32 wallets from each other wallet table, and eligibility checks, the removal's decision selection and drains use the `decision_pending(wallet_hex)` and `entry_gate_results(wallet_hex)` indexes. The identity-sequence reads in hourly pause checks and in an advance's pin collection use the covering `asset_identities(source_log_sequence)` index instead of scanning the table. Frontier-only candidates come from the `meta` JSON collection, and blanking seeks the anchor index from its resume key. Blanking, candidate pages and eligibility checks first read their rows on the paper-state maintenance connection (a second connection that only reads), and the job reads a removal's rows there before handing it to the orchestrator; these warm reads hold neither the shared connection nor the orchestrator, are not holds and take no pause. |
| Departed-wallet swap-out | Require a complete verified committed-window walk and local projection through the latest Prepared. Under the admission lock, recheck: outside structural membership, unfenced, no open or recently updated decision, no recent anchor/validation, departure outside the buffer and within this process's boot paper prefix (or no membership record), no obligation at boot or held by the running poller, no retained-window feed/read commitment, and no authority reducer pin or last-published reducer observation naming the wallet. |
| Swap-out effects | One orchestrator transaction (the removal) deletes the wallet's decisions with their seen/no-copy/revision rows, its anchors/validations, history-complete status, leader positions, cursor and persisted frontier hint, and lists it in `meta` `wallet_retirement_drains` (version 1, sorted unique wallets; absent means empty; a malformed or unsupported entry fails closed); acknowledgement drops running state and verified feed frontier. Still under the admission lock, drain transactions of at most 64 trade ids then delete its groups, then its gate results, each with their seen/no-copy/revision rows; the one that finds none left delists the wallet, and a drain of an unlisted wallet changes nothing. Serving and recovery decisions cannot reach listed leftovers under the existing eligibility guards; retention and explicit diagnostics may observe them, coherent whole-database copies carry both the leftovers and the drain list, boot does not drain them and no reader filters them. A listed wallet is drained first by the next job, or by admission preparation before its fence check, cursor seeding and catch-up (a deadline mid-drain leaves it listed and unstarted). Keep `wallet_market_history_v2` and fences. A returning wallet rebuilds by CatchUp and cannot re-copy an entered market. |
| Retention rehearsal and observation gates | First snapshot advance frees at least 26 GB allocated net of feed copies while serving; the next boot listens within 60 s and is ready within 5 min. Record every database hold's lock time and pause, memory and copy latency with readiness true and no stale-copy rejection. For each database hold kind (the pacing row's six), the nearest-rank p95 lock time is at most 250 ms and the maximum under 1 s, in the O1 rehearsal and in production O3/O4 observation. Include the largest eligible wallet; a 179,573-group fixture drains in transactions of at most 64 trade ids. |
| Runtime exit cap | `POST_ABORT_JOIN_BOUND` = 10 s. After the async entry point returns, explicit runtime `shutdown_timeout` bounds synchronous tasks that outlive async supervision; exit codes are unchanged. |

The authority commits before the new window is verified and its format-3 checkpoint published;
only durable publication permits punching. The commit writes and syncs the authority file before
taking the receipt-index lock, renames it and switches the index under the lock, and syncs its
directory after releasing it. A post-rename authority sync failure switches the index
immediately but must complete its directory sync before publication/punching. The same process or
next boot finishes that epoch first, without rewriting its committed feed file. Rebuilds need the
coherent authority, receipts prefix, verified pins and suffix through `retained_tail`; checkpoint
loss alone is recoverable. Replay and immutability apply to retained paper evidence and all live
evidence; retired bytes remain authenticated receipt commitments.

The runtime qualification seal verifies the sealed prefix with one scanner walk bounded by the
caller's candidate (the just-recorded mark tail at a completion boundary, the receipt-index tail on
configuration drift), reads the frames its decision rows reference exactly through the receipt
index, and retains no payload map (#574).

Paper schema-v1-to-v2 migration is a machine-owned roll-forward state machine:
`boundary_recorded → version_two_inputs_appending → side_state_built →
activation_tails_recorded → installed`. The record binds canonical paths, physical tails,
sequences, hashes, the immutable v1 main and backup, captured legacy-history input, exact side-main
path, binary identity, and final activation tails. Restart resumes the recorded phase and exact
side main; path, prefix, hash, identity, or phase drift fails closed. Pre-boundary v1 frames remain
audit/replay history and cannot create v2 state. Once v2 input has appended or active state has
committed, rollback to v1 is refused; restart the v2-compatible binary to resume roll-forward.

Ordinary production has one named supervisor over 16 retained owners. Activity ingest, public
poll/reconciliation, orchestrator, resolution poller, configured live-account/fan-out owners,
watchlist refresh/projection, maintenance, capacity/config workers, source checkpoint, disk monitor,
status writer, and HTTP server
are critical: an unexpected typed error, early return, channel close, or join failure sticks in
readiness/status and initiates ordered shutdown. Supabase analytics and liquidity snapshots are
best-effort and degrade status without failing trading readiness. Shutdown
orders producers → orchestrator drain → healthy sinks → HTTP → final status;
synchronization-uncertain work remains unseen for restart recovery. Expected failures are typed.
Production release profiles use `panic = "abort"`; a panic is recovered by systemd restart from
durable state, never by unwinding through service owners. Transient market-end fetch failure is not
cached and is retried on the next request.

### JSONL observability sidecar schema

Written to pe-service's stderr, which journald stores (`journalctl -u pe-service -o json --all`
returns each line in the record's `MESSAGE`). One JSON object per line.

**Required fields on every line:**

| Field | Type | Description |
|---|---|---|
| `timestamp` | RFC-3339 UTC string | When the event was emitted |
| `level` | string | `INFO`, `WARN`, `ERROR`, `DEBUG` |
| `message` | string | Human-readable description |

**Per-kind structured fields** (present when `kind` is set via `tracing::info!(kind = "...", ...)`):

| `kind` | Extra fields | Description |
|---|---|---|
| `paper_financial_prepared` / `paper_financial_final` | Prepared authority, exact economic record, synchronized receipt, canonical result | The two-frame paper financial protocol. A Final alone proves a completed fill or resolution. Legacy `paper_fill` frames remain readable only before `QualificationStarted`. |
| `membership_changed` | reason, removed/added wallets, capacity, ranking batch, structural evidence | A synchronized structural membership snapshot. Score-only refresh is unjournaled; durable wallet fences are applied independently; only a committed causal recovery can clear one. |
| `portfolio_mark` / `qualification_sealed` | mark evidence or sealed-prefix/digest evidence | Qualification observation and immutable seal records. An insufficient-evidence outcome is a seal reason, not another command or state. |

### Logging conventions (issue #184)

Runtime log lines in the workspace are JSONL, emitted via the `tracing` crate. Subscribers
are configured to `.json()` in `pe-bootstrap`, `pe-backtest`, and `pe-service` (stderr only;
journald stores it). Operators wanting human-readable console output
pipe through `jq`. Command-mode stdout also carries operator receipts and executable identities.

**Canonical field shapes:**

| Pattern | Use |
|---|---|
| `error = %e` | The canonical field name for any error value displayed via `Display`. Never use positional `%e` (becomes `fields.e` not `fields.error`). |
| `wallet = %wallet_hex` | Wallet entity context (40-char lowercase hex). |
| `market_id = %market_id`, `contract = %contract_hex` | Market/contract entity context. |
| `count = n`, `progress = n`, `total = n` | Numeric counts as structured fields, NEVER embedded in the format-string message. |

**Field-name collisions to avoid:** `tracing`'s JSON formatter uses `fields.message` for the
log message string. Passing `%message` as a field name aliases the message field and most
JSON parsers will take the last value, **silently overwriting the log message text**. Always
rename to `error = %message` or `text = %message` etc. The same applies to `%level`,
`%target`, `%timestamp` — none should appear as field names.

**Anti-pattern** (do not do this — values appear redundantly in message AND fields):
```rust
tracing::info!(progress = n, total = total_pending, "wallet backfill {}/{}", n, total_pending);
```

**Correct shape** (values are queryable fields; message is a static label):
```rust
tracing::info!(progress = n, total = total_pending, "wallet backfill progress");
```

### Retired watchlist auto-fetcher (#842)

The unused trader-index leaderboard auto-fetcher and its acquisition configuration were
removed. Service membership continues to use the Supabase ranking handoff.

### Watchlist sizes

| Key | Default | Meaning |
|---|---:|---|
| <a id="active-watchlist-size"></a>`active_watchlist_size` | 0 | `0` follows **every survivor**; `1..=200` retains rank-ordered caps. Target policy, not followed count: fences, admission deferrals and evictions can lower actual membership. `status.json.watchlist_size` reports membership; `watchlist_target_size` renders the unbounded target as `0`. Supabase `service_config` is authoritative; no TOML/env surface. Parser maps `0` once to `usize::MAX`; capacity receipts and qualification use the effective cap. Reads pin one batch and traverse all 1,000-row survivor pages before applying fences/cap; failed page or foreign batch id applies nothing. Boot loads the row; polls use `config_poll_interval_secs`. Missing, failed/malformed rows and values above the capped range preserve the last-good target. Grow prepares each added wallet's complete history and current positions through the causal bracket before the atomic membership swap; shrink uses the same swap. Typed deferrals allow a nonempty partial result with complete addition proofs to apply the target. An empty capacity result stays pending without a membership record and retries; a full-rerank empty batch empties membership, and the next nonempty batch can apply the pending target. Shared failures preserve membership/applied target. Supporting binary installation requires a normal restart; subsequent valid row edits are hot. |
| `incubator_watchlist_size` | 250 | Candidates under research |

### Ranker eligibility thresholds

Active tier (LCB_5pct > 0 required in addition):

| Key | Default | Meaning |
|---|---:|---|
| `active_window_days` | 180 | Look-back window for active-tier scoring |
| `active_min_closed_trades` | 15 | Minimum closed trades in window. Lowered from 60: N_eff shrinkage now handles statistical rigor. |
| `active_min_distinct_markets` | 1 | Minimum distinct markets traded in window. Lowered from 30: N_eff replaces the hard filter; specialists are priced correctly via shrinkage. |

Incubator tier:

| Key | Default | Meaning |
|---|---:|---|
| `incubator_window_days` | 90 | Look-back window for incubator-tier scoring |
| `incubator_min_closed_trades` | 5 | Minimum closed trades in window. Lowered from 20: N_eff handles quality. |
| `incubator_min_distinct_markets` | 1 | Minimum distinct markets traded in window. Lowered from 10: N_eff replaces the hard filter. |

### Idempotency

`observed_at_bucket = floor(observed_at_ms / 1_000)` — 1-second buckets. The tuple `(leader, source_trade_id, market, outcome, side, observed_at_bucket)` is the unique idempotency key. Two events with the same key are the same trade.

### Approval mechanism

Two flags are first-class:

- `flip_human_approved: bool` — must be set before `LeaderAction::Flip` becomes a copy-eligible action.
- `kelly_fraction_above_default_human_approved: bool` — must be set before any mode's `kelly_fraction` exceeds the table in `19-WINNER-FOLLOW-STRATEGY.md` (cap 0.50 absolute).

Both are read by `risk-engine` as part of its pure inputs. As of issue #398 (Decision #2) they are **admin-mutable at runtime** via the Supabase `service_config` table (the single-email-gated admin panel), default-deny, with each edit audit-logged in `service_config.updated_by`/`updated_at` and applied on the next ≤30s config poll. This reverses the prior "signed config change only" rule. `kelly_fraction_above_default_human_approved` is re-checked against the mode ceiling on every poll in `runtime_config::parse_config`, so an above-ceiling override without the flag is cleared rather than applied.

### Paper qualification measurement — quantified

These thresholds classify a sealed **paper measurement report**. Qualification measurement and
structural membership are generation-scoped; money is era-scoped. The generation's
`QualificationSealed`, after and naming its first `QualificationStarted`, closes measurement for
every later financial era. The semantic-2 cutover first completes verified open continuations 2–5
under their frozen semantic-1 policy, then seals an unsealed semantic-1 Start once with
`InsufficientEvidence` before current paper producers resume. An existing seal remains; paper
decisions, fills, and daily marks continue, but automatic completion and `--qualify` cannot create
another seal or report in that generation. A successive financial era (#770) archives and resets
only financial state, appends a new `QualificationStarted` with empty membership that re-pins no
members, and creates no seal or report. Membership still replays from the generation's first Start
through its structural changes. A fresh generation is required for a later qualification
measurement; the reset route is in the
[deploy runbook](35-PE-SERVICE-DEPLOY-RUNBOOK.md#770-successive-financial-era-paper-pl-reset).

The sealed observed paper system receives a `Pass` measurement only when ALL of:

| Comparison | Threshold |
|---|---|
| Walk-forward LCB_5pct of follower daily log-growth (after costs) | > 0 |
| Exact replay through the recorded seal | Pass with complete evidence |
| Nonnegative peak-to-trough paper drawdown | strictly less than 0.10 |
| Observation after the current anchor | ≥ 30 complete UTC days AND ≥ 90 closed copied trades |
| Paper copy delay | nearest-rank p95 ≤ 2,000 ms |

Quiet days count. The initial partial day does not. An underperformance or inactivity membership
demotion moves the anchor to the next valid mark and resets the promotion growth, drawdown, close,
delay, and no-demotion vectors. Normal ranker rotation, capacity change, and score refresh do not.
There is no extension, interim look, or second window. The report does not arm or disarm ordinary
live mode; the owner's requested mode alone does that.

Paper daily marks: a retryable historical-mark read (transport, 429, 5xx or an unreadable reply) appends no mark; the poller keeps the same pending boundary and publishes it again no sooner than `trade_poll_interval_secs` later (#703). Other historical-price errors still append an invalid mark, and every other boundary failure still ends the poller.

| Key | Default | Meaning |
|---|---:|---|
| `closed_mark_lookback_secs` | 1,123,200 (13 days) | **Binary const** `CLOSED_MARK_LOOKBACK_SECS` beside the historical-mark rule in `service::risk_inputs`. Only paper daily marks with an empty normal window and recorded Gamma `closed=true`, matching `conditionId`, and `closedTime` at or before the cutoff may select the latest CLOB sample in `[cutoff − closed_mark_lookback_secs, cutoff]`. Production and replay derive the same bounds; the end-anchored response cap preserves the latest sample. Live marks retain the normal historical-mark rule. |

### Demotion criteria

Qualification consumes the typed structural membership reasons. Only
`knockout_underperformance`, `knockout_inactivity`, and `knockout_inactivity_hard_cap` are
demotion anchors. Risk halts remain owner- and cause-scoped controls; they are not inferred as
membership demotions. The maintenance statistics and thresholds remain owned by their existing
configuration and implementation, rather than being redefined by the qualification report.

### "Very liquid market" threshold (when market orders are permitted)

A market is "very liquid" only when ALL of:

- top-of-book depth ≥ $50_000 notional within 50 bps of mid;
- 10-minute trailing volume ≥ $20_000 notional;
- spread ≤ 50 bps for ≥ 80 % of the prior 10 minutes.

Otherwise the engine submits limit orders.

### Source freshness defaults

| Source class | Stale threshold | Block threshold |
|---|---:|---:|
| Polymarket market WS | 2 s | 6 s |
| Kalshi market WS | 2 s | 6 s |
| Polymarket Data API (poll) | 1.5× polling interval | 4× polling interval |
| Resolver source (NWS final, BLS release, etc.) | per-source SLA in `12-SOURCE-CATALOG.md` | per-source |

### Qualification close behavior

A closed copy is one unique successful Fill Final after the current qualification anchor whose
exposure has a causal Resolution Final by the seal. Open positions and missing or noncausal
resolutions are not samples. Backtest-versus-paper distribution comparisons, resampling, interim
looks, extensions, and second windows are not inputs to this paper measurement.

### Transient bulk-root storage state (#588)

An unfinished private generation-one activity root with deferred global uniqueness uses reserved
`PRAGMA user_version=-2`. The collector retains committed wallet rows and receipts behind this
fence, then builds and verifies the unique identity index and records completion atomically with
restoring schema two. This is a storage state, not an activity/parser/identity version or config
key. Fence enforcement requires compatible tooling; see the
[bulk-root runbook](26-DATA-REFRESH-AND-REOPTIMIZATION-RUNBOOK.md#fresh-bulk-root-with-deferred-global-uniqueness-588)
for admission, supervised resume, older-binary exclusion and manual recovery.

### Bootstrap defaults (`pe-bootstrap`)

| Key | Default | Meaning |
|---|---:|---|
| `bootstrap_min_closed_trades` | 15 | Minimum closed trades for a wallet to pass the bootstrap post-filter (exclusive: must have > 15) |
| `bootstrap_min_win_rate_pct` | 95 | Minimum win-rate (percent, integer) to pass the bootstrap post-filter (exclusive: must exceed 95%) |
| `bootstrap_post_filter_active_window_days` | 30 | Recency window: wallet must have at least one trade opened within this many days of snapshot time |
| `bootstrap_post_filter_max_avg_hours_to_resolution` | 72 | Maximum average hours from first entry on a market to that market's resolution; filters out late entrants (exclusive: < 72 h) |
| `bootstrap_polymarket_audit_window_days` | `None` (unlimited) | Trade lookback window. `None` means all available history; set `PE_BOOTSTRAP_AUDIT_WINDOW_DAYS` to an integer or `unlimited`/empty for no limit. Passed as `u32::MAX` to `TradeSnapshot` internally. |
| `ACTIVITY_SETTLE_LAG_SECS` | 120 | Fresh activity settled-read bound, owned by `pe_bootstrap::cache_migration::ACTIVITY_SETTLE_LAG_SECS` (not configuration). The freshest seconds may still be indexing; historical measurement rationale is in docs/29. |
| `bootstrap_polymarket_concurrency` | 16 | Inert after #842; config serialization, aliases, default and `PE_BOOTSTRAP_POLYMARKET_CONCURRENCY` remain accepted. |
| `bootstrap_polymarket_wallet_timeout_secs` | 300 | Per-wallet acquisition budget in the schema-two collector. The legacy bulk walker was retired in #842. Identity 4 checks one non-resetting deadline before outer window retries and further walk windows, retains proved windows on expiry (#747). Except for bounded wrong-wallet retries (see `activity_wallet_mismatch_max_attempts`), it never cancels a page fetch in flight; the budget bounds when windows/retries may start, not read duration; the first walk window is always attempted. Identities 1–3 retain their whole-read deadline and exclusion behavior (#681); `0` disables the timeout. On timeout or error, every committed backward piece and forward window survives; the unfinished window is discarded. `backfill_partial=1` remains due regardless of stamp while active and non-infrastructure, and excluded from schema-one production Python ranking/new publication. `CommitProgress` lives outside the timed future and logs actual durable transactions/rows. Finalization clears the marker with the optional success stamp atomically; failure preserves the old stamp. Set via `PE_BOOTSTRAP_POLYMARKET_WALLET_TIMEOUT_SECS`. |
| `bootstrap_wallet_cache_path` | `"wallet_cache.db"` | SQLite cache. WAL retains committed backward pieces and forward windows; only in-flight transactions and unfinished window buffers are lost on interruption. Set via `PE_BOOTSTRAP_CACHE_PATH`. |
| `bootstrap_cache_page_cache_mib` | 4096 | Operator-selected SQLite page-cache budget in MiB on every writable `WalletCache` open and every activity collector writer (legacy, fresh and bulk, including resume). `BootstrapConfig.cache_page_cache_mib`; set via `PE_BOOTSTRAP_CACHE_PAGE_CACHE_MIB`. Valid range `1..=i32::MAX / 1024` MiB; converted to negative KiB for `PRAGMA cache_size`. Invalid values fail before lock/open/create. No automatic sizing. |
| `bootstrap_cache_mmap_mib` | 2047 | Operator-selected SQLite mmap ceiling in MiB on every writable `WalletCache` open and every activity collector writer (legacy, fresh and bulk, including resume); **0 disables mmap**. `BootstrapConfig.cache_mmap_mib`; set via `PE_BOOTSTRAP_CACHE_MMAP_MIB`. Bytes must fit `i64`. Default is the largest whole-MiB value below bundled SQLite's supported-platform `SQLITE_MAX_MMAP_SIZE` (`0x7fff0000` bytes); larger requests are valid but clamped. Unavailable mmap has effective ceiling 0. Requested/effective pragmas are logged from the writer connection. Read-only connections and other raw migration connections are unchanged. |
| `bootstrap_wallet_set_path` | `"wallet_set.json"` | Path to a legacy enumerated wallet address list. Consumed once by `migrate::auto_migrate_legacy` (ingested into the pile, then deleted). Not produced by any current path; set via `PE_BOOTSTRAP_WALLET_SET_PATH` |
| `bootstrap_fetch_resolutions` | `false` | Inert after #842; config serialization, aliases, default and `PE_BOOTSTRAP_FETCH_RESOLUTIONS` remain accepted. The standalone `resolutions` command runs independently of this setting. |
| `bootstrap_rebuild_resolutions` | `false` | One-shot retroactive correction (issue #149 follow-up): when `true`, stage 6 deletes every `market_resolutions` row tagged with an imprecise source (`'gamma'`, `'clob'`) before any fetcher runs; the CLOB stage then re-populates the `'clob'` rows via `INSERT OR IGNORE`. Retained `'polygon'` rows are **not** deleted — they keep their exact block-timestamp `resolved_at_unix`. **#369:** with the on-chain scan removed, CLOB is the only source that re-derives `'clob'` rows (with `end_date_iso`-approximate timestamps); there is no precise on-chain backfill. Idempotent — safe to set on every run. Set `PE_BOOTSTRAP_REBUILD_RESOLUTIONS=1` to enable. |
| `bootstrap_skip_trade_fetch` | `false` | Inert after #842; config serialization, aliases, default and `PE_BOOTSTRAP_SKIP_TRADE_FETCH` remain accepted. |
| `infra_probe_span_secs` | `3600` | Operator-only retroactive `classify-infra` threshold. Owned by `pe_bootstrap::cache::DEFAULT_INFRA_SPAN_SECS`; `PE_BOOTSTRAP_INFRA_SPAN_SECS` remains unchanged. The cold probe was retired with the v1 bulk fetcher (#842); existing flags remain permanent, with the ever-infra union excluded by fresh collection, ranking and completion rules. |
| `bootstrap_write_snapshot` | `false` | When `true`, the main `pe-bootstrap` pipeline persists a `(snapshot_at_unix, wallet)` row-set to `leaderboard_snapshots` at run time, stamped with the current `snapshot_at`. Default `false` keeps ad-hoc bootstrap runs (resolutions watchdog retries, dev shells) from polluting the snapshot timeline with near-duplicate intra-day rows — only a deliberate snapshot-producing run should opt in. Set `PE_BOOTSTRAP_WRITE_SNAPSHOT=1` to enable. |
| `bootstrap_gamma_base_url` | `https://gamma-api.polymarket.com` | Base URL for the Polymarket Gamma API. Override via `PE_GAMMA_BASE_URL` (useful for testing against a stub). |
| `bootstrap_gamma_min_interval_ms` | 50 | Minimum milliseconds between Gamma API requests (20 req/s). Live-tested ceiling is ≥ 27 req/s; 50 ms keeps ~25% margin. Enforced globally by `ReqwestFetcher`'s shared mutex regardless of caller concurrency. |
| `bootstrap_gamma_concurrency` | 10 | Number of in-flight Gamma requests issued concurrently per fetch loop (`buffer_unordered`). With ~300 ms per-request RTT, ~6 in-flight saturates the 20 req/s rate limit; 10 leaves headroom for latency spikes. The global rate cap is still enforced by `bootstrap_gamma_min_interval_ms`. |
| `gamma_batch_size` | 50 | IDs per repeat-key Gamma `/markets` request. Condition lookups use `/markets?condition_ids=A&condition_ids=B…`; token-identity lookups use `/markets?clob_token_ids=A&clob_token_ids=B…`, with the resolver owning chunking and each client call issuing one request of at most this size. Tier-1 live probe (`scripts/probe_gamma_ua.py`, 2026-06-20) confirmed condition repeat-key batching works for **both** the plain (open) and `&closed=true` variants — `n=50/50` and `n=100/100` returned, demux-by-`conditionId` clean, no cross-market leak; comma-separated joining returns 0 (repeat-key is mandatory). Observed cap ≥ 100, but 50 is kept (≈1000 markets/s at the 20 req/s gate) unless a higher cap is separately adopted. |
| `gamma_batch_limit_param` | 500 | `&limit=` value appended to batched Gamma `/markets` requests (issue #382). Live-confirmed (2026-06-20) not to truncate a full batch — a 100-id request returned all 100. Matches the proven `scripts/backfill_end_dates.py:40`. |
| `gamma_browser_ua` | `Mozilla/5.0 (X11; Linux x86_64) prediction-edge/1.0` | Defensive non-bot User-Agent for Gamma/CLOB clients (issue #382). **The 403 gate is the literal `Python-urllib/*` default UA (an anti-bot blocklist), NOT "missing browser UA":** the 2026-06-20 probe showed Gamma and CLOB `&closed=true` return 200 for a headerless request (a bare `reqwest::Client`, = what the shipped Rust clients send), an empty UA, a product UA, and a browser UA — and 403 **only** for `Python-urllib/3.11`. So the deployed Rust clients do not 403; this UA is hardening against a future bot-flagged default, not a correctness fix. |
| `bootstrap_event_orphan_warn_pct` | 99 | `pe-bootstrap events` coverage gate (issue #206): warn if more than 99% of distinct traded markets are orphans (self-mapped). Gamma's /events covers only a curated subset of all condition IDs; a 90–99% orphan rate on a large historical cache is expected and correct. The format-break hard-fail (abort if `events_seen > 0` but `conditions_mapped == 0`) replaces the old percentage-based abort. Const `ORPHAN_WARN_PCT` in `pe_bootstrap::events`. |
| `bootstrap_events_page_max_retries` | 5 | Walk-level retries on a transient / rate-limited Gamma `/events` page after `ReqwestFetcher` exhausts its fast internal attempts. The sequential sweep never skips the failed offset. Exhaustion preserves a typed temporary error and exits with `rank_and_push_tempfail_exit`; fatal HTTP, malformed payload/schema, cache, and invariant errors remain permanent. Const `EVENTS_PAGE_MAX_RETRIES` in `pe_bootstrap::events`. |
| `bootstrap_events_page_retry_base_ms` | 1_000 | Base delay for Gamma `/events` page retry. Exponential delays are capped at 30s; `RateLimited` uses the server's `Retry-After` with a one-second floor. Const `EVENTS_PAGE_RETRY_BASE_MS` in `pe_bootstrap::events`. |
| `bootstrap_clob_base_url` | `https://clob.polymarket.com` | Base URL for the Polymarket CLOB API (`/markets?closed=true` paginated listing) — the **sole** market-resolution source (#369). Override via `PE_CLOB_BASE_URL` for testing against a stub. |
| `bootstrap_clob_concurrency` | 8 | Number of in-flight CLOB requests issued concurrently per fetch loop, mirroring the Gamma `buffer_unordered` pattern. Set via `PE_BOOTSTRAP_CLOB_CONCURRENCY`. Reused as the concurrency for the `prices-history` CLOB backfill. |
| `clob_prices_history_min_interval_ms` | 10 | Minimum milliseconds between CLOB `/prices-history` requests (≈100 req/s, under the documented 1000 req/10s limit), enforced on a **dedicated** `ReqwestFetcher` so it does not loosen the 50 ms Data-API (`/trades`,`/activity`) gate (issue #421 PR4). Canonical constant `CLOB_PRICES_HISTORY_MIN_INTERVAL_MS` in `pe-source-polymarket-public`; override via `PE_BOOTSTRAP_PRICES_HISTORY_MIN_INTERVAL_MS`. |
| `clob_prices_history_fidelity_minutes` | 60 | CLOB `/prices-history` series granularity in minutes — hourly, the coarse pre-resolution series the CLV bake-off needs (testing CLV at 1h/6h/24h before close, not the final tick) (issue #421 PR4). Canonical constant `CLOB_PRICES_HISTORY_FIDELITY_MINUTES` in `pe-source-polymarket-public`; override via `PE_BOOTSTRAP_PRICES_HISTORY_FIDELITY_MINUTES`. |
| `prices_history_window_secs` | 259_200 (72h) | Pre-resolution window fetched per market by the `prices-history` backfill: the CLOB series is pulled over `[close_ref − this, close_ref]`, where `close_ref = market_schedules.end_date_unix ?? market_resolutions.resolved_at_unix`. 72h covers the 1h/6h/24h CLV horizons with margin (issue #421 PR4). Override via `PE_BOOTSTRAP_PRICES_HISTORY_WINDOW_SECS`. |
| `prices_history_token_limit` | 0 (no limit) | Per-run cap on `(market, token)` targets fetched by `pe-bootstrap prices-history` (issue #421 PR4). `0` is unbounded; a positive value bounds one run's memory/time over the ~1.4M-market universe. The backfill is resumable (skips `(market, token)` pairs already in `market_price_history`), so a capped run is re-run to continue. Override via `PE_BOOTSTRAP_PRICES_HISTORY_TOKEN_LIMIT`. |
| `clob_token_coverage_warn_pct` | 90 | Warn floor (percent) for CLOB token→condition coverage of resolved-with-winner markets, checked after a `pe-bootstrap resolutions` run (issue #429). The CLOB closed-markets sweep maps `tokens[].token_id → condition_id` with a positional `outcome_index` for the full resolved universe; a full re-walk maps ~94%+ of winner markets, so coverage below this floor flags genuine token-map starvation and self-heals on the next cycle's automatic full walk. `--reset-clob-cursor` is emergency-only and requires competing writers stopped. `0` disables the warn. Const `DEFAULT_CLOB_TOKEN_COVERAGE_WARN_PCT` in `pe_bootstrap::config`; override via `PE_BOOTSTRAP_CLOB_TOKEN_COVERAGE_WARN_PCT`. |
| `token_conditions.outcome_index` | NULL until mapped | Schema (issue #429): 0-based positional outcome ordinal on the `token_conditions` map (`0`=YES, `1`=NO for binary; positional for multi-outcome). Written by both the CLOB closed-markets sweep (`tokens[]` array position) and the Gamma `events` sweep (`clobTokenIds` array position) — the same authoritative outcome→token order. Nullable: legacy NULL rows upgrade through the conditional upsert on the next cycle's full CLOB walk; the `true_clv` join (#421/#418) skips NULL until then. The CLOB sweep cross-checks its `tokens[]` order against any non-NULL stored value and quarantines a market on divergence rather than overwriting it. |
| `prices_history_coverage_warn_pct` | 60 | Warn floor (percent) for *usable* CLOB price-series coverage of resolved-with-winner markets, checked after a `pe-bootstrap prices-history` run (issue #429 PR3). "Usable" = a market with ≥1 token carrying ≥`prices_history_min_series_points` points. 60 sits just under the ~63.6% usable-series ceiling PR2's `clv_source_comparison` memo measured, so a complete CLOB-only backfill clears it while a starved/partial run (e.g. a pre-re-walk token map) trips it. `0` disables the warn. Const `DEFAULT_PRICES_HISTORY_COVERAGE_WARN_PCT` in `pe_bootstrap::config`; override via `PE_BOOTSTRAP_PRICES_HISTORY_COVERAGE_WARN_PCT`. |
| `prices_history_min_series_points` | 3 | Minimum points in a `(market, token)` series for it to count as "usable" in the price-series coverage ledger (issue #429 PR3). Matches the ≥3-point bar PR2's `clv_source_comparison` memo used (its `MIN_SERIES_POINTS`), so the bootstrap ledger's `usable / total` is comparable to that memo's measured CLOB ceiling. Const `MIN_USABLE_SERIES_POINTS` in `pe_bootstrap::cache`. |
| `market_price_history.source` | `'clob'` | Schema (issue #429 PR3): series provenance on each `market_price_history` row. `'clob'` is the only writer today — the CLOB `/prices-history` backfill — since PR2's `clob_only` verdict dropped the planned trades pass. The column exists so a future trades-derived series is distinguishable and so the coverage ledger can attribute points; `INSERT OR IGNORE` on the `(market_id, token_id, t)` PK makes the write **write-once**, so a later source never overwrites a captured point. Nullable-free (`DEFAULT 'clob'` on the additive migration). |
| `clob_page_max_retries` | 5 | Walk-level retries on a transient / rate-limited CLOB `/markets?closed=true` page fetch before the closed-markets walk aborts (issue #429 follow-up). Sits *on top of* `ReqwestFetcher`'s internal fast retries (`polymarket_max_retries`; the payout walk overrides them with `clob_payout_fetch_retries`, so each of its page attempts is one request); rides through *sustained* flakiness (e.g. a minute of `error decoding response body`) so one bad page does not abort the ~1,457-page re-walk. `Transient` and `RateLimited` share this budget (`RateLimited` waits `retry_after`, floored at 1s); `Fatal` (4xx) errors still abort immediately as the permanent `Clob` error (exit 1), as do walk-level response-parse failures. Once the budget is exhausted, the still-transient error returns as the typed temporary `TransientSource` → `rank_and_push_tempfail_exit` (75), so the loop supervisor retries a sustained upstream outage instead of stopping (issue #534). Const `CLOB_PAGE_MAX_RETRIES` in `pe_bootstrap::clob`. |
| `clob_page_retry_base_ms` | 1_000 | Base backoff (ms) for the CLOB page retry; exponential (`base · 2^attempt`) capped at 30s. With `clob_page_max_retries=5` the inter-attempt backoff sums to ~31s (1+2+4+8+16) before giving up — total wall-time per page is higher because each attempt also spends `ReqwestFetcher`'s own retries/timeout (in the payout walk, one request of up to `clob_payout_request_timeout_secs`); `RateLimited` instead waits the server's `retry_after` (floored at 1s). Const `CLOB_PAGE_RETRY_BASE_MS` in `pe_bootstrap::clob`. |
| `clob_payout_request_timeout_secs` | 120 | **Binary const** `CLOB_PAYOUT_REQUEST_TIMEOUT_SECS` in `pe-bootstrap`'s `lib.rs` (not a TOML/env key). Overrides `polymarket_request_timeout_secs` for the CLOB `/markets?closed=true` pages of `cache-populate-payout-v2` only; the legacy `resolutions` walk keeps the shared default. The timeout covers a request from connect to the end of its body. On 2026-10-16 two pages (about 2.29 MB, `cache-control: public, max-age=30`) took 50-107 s at the origin, so every 10 s attempt was abandoned and the stage exited 75 four times, each retry also re-running winner discovery (#788). With `clob_payout_fetch_retries` 0 and `clob_page_max_retries` 5, a page that keeps timing out exits 75 after at most 6 × 120 s + 31 s, about 12.5 minutes (a `RateLimited` page waits its `retry_after` instead). |
| `clob_payout_fetch_retries` | 0 | **Binary const** `CLOB_PAYOUT_FETCH_RETRIES` in `pe-bootstrap`'s `lib.rs` (not a TOML/env key). Overrides `polymarket_max_retries` for the same payout pages: a fetcher-internal retry would re-issue the same slow query, so each of the walk's page attempts (`clob_page_max_retries`) is one request (#788). |
| `fresh_collection_json` | version 5 for format 3 | Frozen fresh acquisition identity owned by `cache_migration`. Identity 3's fields plus sorted unique `repair_wallets` and incoming `certified_digest`, all inside the identity digest. Identities 1–3 select historical format 2; an unfinished identity-2 root resumes its frozen contract and seals before admitting a format-3 successor. See [format 3](#history-format-3-and-classifier-6-739) and the historical acquisition contract below. |
| `activity_quiet_after_secs` | 2,592,000 | **Module const** `QUIET_AFTER_SECS` in `pe-bootstrap`'s `cache_migration.rs` (not a TOML/env key). Retained as the validated `quiet_after_secs` identity field in identities 3–5 for compatibility and frozen resume. New admissions defer no wallet (#821); this value no longer schedules reads. The historical format-two quiet rule remains documented below. |
| `activity_repoll_period_secs` | 604,800 | **Module const** `REPOLL_PERIOD_SECS` in `pe-bootstrap`'s `cache_migration.rs` (not a TOML/env key). Retained as the validated `repoll_period_secs` identity field in identities 3–5 for compatibility and frozen resume. New admissions perform no weekly deferral; complete predecessors read incrementally every generation, and a historical deferred predecessor reads in full (#821). |
| `activity_coverage_manifests_v2` receipt storage | marker version 2 for new fresh collections | `cursors_json = {"receipt_storage":"activity_wallet_coverage_staging_v2","version":2}`, `page_hashes_json = []`; receipts and historical manifest commitments remain retained. Version-1 retained and authentic embedded proofs remain readable; unknown versions and downgrades fail closed. `collection_identity_json TEXT NULL` archives the completed fresh identity; `acquisition_json TEXT NULL` holds acquisition-4 (identity 5) or frozen acquisition-3 (identity 4) fetched-set proof in format 3 and acquisition-2 read/carry proof in format 2. NULL selects authentic historical decoding only. |
| `activity_scan_batch_rows` | 512 | Module const `BATCH_ROWS` in `cache_migration::aggregate_scan`. Stored rows packed into one batch for a decode worker. Batching is internal: commitments see every aggregate in stored order regardless of where batches fall (#670). |
| `activity_scan_batch_text_bytes` | 4 MiB | Module const `BATCH_TEXT_BYTES` in `cache_migration::aggregate_scan`. A batch also ends once its packed text columns reach this size; a row wider than the bound forms its own batch. |
| `activity_scan_outstanding_text_bytes` | 32 MiB | Module const `OUTSTANDING_TEXT_BYTES` in `cache_migration::aggregate_scan`. Packed text queued across all workers. One batch is always admitted, so unusually wide rows still make progress, alone; this is what bounds the scan's added memory. |
| `activity_scan_workers` | `min(3, cores - 1)`, at least 1 | Module const `MAX_WORKERS` in `cache_migration::aggregate_scan`. Decode-and-serialize workers beside the reading/consuming thread, each holding at most two batches. Validation and the collection writer's carry each use one such pool. Three was the measured knee on four cores; a two-core host runs one (#670). |
| `clob_payout_evidence_count` | recorded per walk | Column `evidence_count` on `clob_payout_coverage_manifests_v2`, written from the row count of the staging-to-evidence copy. The distinct markets a payout walk committed. A market the venue returns on more than one page is summed twice by `market_count` and stored once here, so coverage verifies against this count; `NULL` marks coverage written before the column and fails closed (#672). |
| `ranker_classifier_version` | 7 | **Module const** `RANKER_CLASSIFIER_VERSION` in `bootstrap::cache_migration`. Classifier 5's reviewed #690 rules plus #588's homogeneous pieces and cumulative scoped drops; classifier 5 never shipped. New identity-5 finalization uses classifier 7, format 3 and oracle 6; frozen identity 4 uses classifier 6; `ranker_entries_v2` stays empty. Historical classifier acceptance is `1..=3 \| 6 \| 7`, distinct from the unchanged cache schema and final-stage record versions. See [the classifier contract](#history-format-3-and-classifier-6-739). |
| `bootstrap_pile_activation_min_trades` | 100 | Minimum trade count (DB `trade_count` OR Dune `dune_closed_markets`) for a non-infra wallet to be activated in the pile (issue #166). Curation-list membership (Polymarket leaderboard / 502-gap / datadash / market participants) bypasses this gate. Hardcoded as `pe_bootstrap::pile::PILE_ACTIVATION_MIN_TRADES`; changing it requires re-migrating the pile. |
| `bootstrap_pipeline_activation_batch_wallets` | 20,000 | Maximum inactive, non-infra, non-tombstoned wallets selected by the wrapper's ordinary `activate-next` batch. Discovery and backfill defer the legacy global rule inside this wrapper; `activate-next` owns deterministic, transactionally audited cohorts. If fewer remain it activates all and warns; if none remain it warns and skips. Default of `BootstrapConfig::activation_batch_wallets` (`pe_bootstrap::pile::PIPELINE_ACTIVATION_BATCH_WALLETS`); `PE_BOOTSTRAP_ACTIVATION_BATCH_WALLETS` overrides it, and `0` admits none (an info line). A recorded batch reloads only under its stored requested count, including 0. An inactive or tombstoned participant holds the candidate before collection, except an ever-infra one, which is excluded and named instead (#826); a small admission count never silently narrows the ranking. Operator completion uses additional named batches on the retained side cache without changing the original cohort or count (`docs/26`, #821). |
| `bootstrap_backfill_limit` | 0 (no limit) | Inert after #842; config serialization, aliases, default and `PE_BOOTSTRAP_BACKFILL_LIMIT` remain accepted. |
| `bootstrap_backfill_staleness_secs` | 86_400 (1 day) | Active, non-infrastructure wallets are due when `backfill_partial=1 OR last_polymarket_fetch_at IS NULL OR last_polymarket_fetch_at < now - this`. `pe_bootstrap::pile::BACKFILL_STALENESS_SECS` also supplies purge rule B's freshness gate, which additionally requires marker zero. This governs a completed wallet's next walk, independently of the loop's success wait. |
| `bootstrap_purge_enabled` | `false` | Explicitly arms either direct `pe-bootstrap purge` or direct `purge-infra`; with the default false, both commands are report-only even without `--dry-run` (#544). The production `rank_and_push.sh` never invokes either command. Set `PE_BOOTSTRAP_PURGE_ENABLED=true` only under separate operator authorization; there is no automatic deletion owner. |
| `bootstrap_purge_inactivity_secs` | 1_209_600 (14 days) | Rule-B (dead-weight) dormancy threshold (issue #385): an `is_active=1`, not-eligible wallet refreshed this run is deleted (no tombstone) when its newest trade is older than this. A zero-trade wallet (`MAX(timestamp_unix) IS NULL`) is never matched. `PE_BOOTSTRAP_PURGE_INACTIVITY_SECS` overrides. |
| `bootstrap_purge_loser_tstat_max` | -2.0 | Rule-A (proven-loser) net t-stat ceiling (issue #385): an eligible wallet is deleted **and tombstoned** when `tstat_net <= -2.0 AND mean_net < 0 AND n_eff >= bootstrap_purge_loser_neff_min`. The one `f64` bootstrap config (a t-stat is a statistic, outside the "no raw f64" money/price/probability rule). `PE_BOOTSTRAP_PURGE_LOSER_TSTAT_MAX` overrides. |
| `bootstrap_purge_loser_neff_min` | 20 | Rule-A minimum effective sample size (`n_eff`, Kish) for a proven-loser verdict (issue #385) — guards against tombstoning on a tiny sample. `PE_BOOTSTRAP_PURGE_LOSER_NEFF_MIN` overrides. |
| `bootstrap_purge_bulk_min_wallets` | 5_000 | Delete-set size at/above which a separately authorized armed direct purge uses bulk mode: marker → index drop → delete → reclaim → index rebuild. Normal publication never enters this path. A pre-existing `reclamation_pending` marker is handled only by the recovery-only `pe-bootstrap recover-reclamation` command after operator inspection; that command cannot select or delete wallets and recreates required indexes before clearing the marker. |
| `bootstrap_purge_archive_enabled` | true | Archive-before-DELETE for the armed purge (item 3.7, 2026-07-01 decision record, issue #417): every doomed wallet's `trades`/`wallets`/`leaderboard_snapshots` rows + a both-rules `purge_manifest` census are copied into the sibling archive DB before any destructive step; an archive failure ABORTS the purge (fail-closed). Disable only on a disk-constrained box. `PE_BOOTSTRAP_PURGE_ARCHIVE_ENABLED`. |
| `bootstrap_purge_archive_path` | "" (derived) | Archive DB path; empty derives `<cache_path stem>.purge-archive.db` beside the cache. `PE_BOOTSTRAP_PURGE_ARCHIVE_PATH`. |
| `tombstone_override_sources` | `SRC_LEADERBOARD` (= 16) | `SRC_LEADERBOARD` lifts any non-`infra` tombstone. Separately, participant-tagged upserts (`SRC_MARKET_PARTICIPANT`, 256) lift only `proven_loser` tombstones (#821, owner decision 2026-10-31). Infra marks are permanent (#826): `infra` tombstones stay blocked, with skipped participants counted and logged by wallet; every source, participants included, keeps a live `is_infra` flag (`MAX`); and no command removes either mark (`clear-infra-exclusion` and the reviewed-clear list are retired). The four exchange contracts stay blocked. Other sources are unchanged: datadash (128), 502-gap (64), trades (2), wallet-set-json (1), and the retired Radion bit (32) lift nothing. |
| `bootstrap_leaderboard_request_interval_ms` | 500 | Retained config/spool field; no HTTP acquisition after #842. `PE_BOOTSTRAP_LEADERBOARD_REQUEST_INTERVAL_MS` remains accepted. |
| `bootstrap_leaderboard_top_n` | 1_050 | Retained config/spool depth. `0` disables with no HTTP and zero leaderboard counts; every positive depth refuses acquisition before client construction (#842). `PE_BOOTSTRAP_LEADERBOARD_TOP_N` remains. |
| `bootstrap_market_recurrences` | `["15m"]` | Gamma series recurrences (`15m`, `5m`) whose maker and taker participants discovery reads. A non-empty list without duplicates, stored sorted. `PE_BOOTSTRAP_MARKET_RECURRENCES` is a TOML array, e.g. `'["15m","5m"]'`. The wrapper passes its ranking setting `PE_RANK_MARKET_RECURRENCES` (comma list, default `15m`) as `--recurrences` to both discovery and `market-scope`; the scope file's `recurrence` is the sorted comma-joined list. Discovery retains the covered series and adds every listed series of these recurrences, except series that `ranker_market_scope`'s slug rule excludes; schema-two ranking reads that explicit coverage set by id, with no configured series pin. A cycle records both recurrence settings and `rank_research_link_dir` in `cycle_configuration.json` when set and restores them on resume. |
| `rank_capacity_sample_secs` | unset (no samples) | Wrapper setting `PE_RANK_CAPACITY_SAMPLE_SECS` (1 to 999999 whole seconds, checked when `.env` is read): while a run lives, `scripts/capacity_sampler.py sample` appends to `<run dir>/capacity_samples.jsonl` (the first sample written before anything is staged, then one per interval) the free bytes of the cache folder's filesystem, the size of every regular file directly in that folder and the byte total of the export folder (a resumed run appends; it holds none of the run's locks and ends with the run, whose exit trap writes a last sample marked `end`; its first is marked `start`). Free bytes also cover SQLite's sort scratch, which SQLite unlinks as it opens it, so no folder total sees it. Each sample records the configured interval. `capacity_sampler.py summarize` folds the file into the run attempts and how many lack their `end`, the first sample's free bytes and file sizes, the smallest free bytes, each name's peak, the sample count, the first and last times, the largest gap within an attempt, and `qualified` (true only when every attempt ended and no gap within an attempt exceeds 3 × its recorded interval; only a qualified summary calibrates `rank_min_free_gb`). Values are sampled: a peak between two samples can be missed. Metadata only: it never opens a database. The 15/5-minute loop sets 10 (`docs/26`).
| `rank_capacity_operator_reserve_gb` | 50 | Operator reserve in `docs/26`'s estimated capacity checks for the 15/5-minute loop (first-cycle admission, revert headroom), added once on top of the estimate; not a runtime setting. |
| `rank_min_free_gb` | unset (no gate) | Wrapper setting `PE_RANK_MIN_FREE_GB` (0 to 999999 whole GB, 10^9 bytes, checked when `.env` is read): wherever a production cycle is about to make its candidate copy (a new cycle, before its pointer is written, or a retained one whose candidate does not exist), the wrapper requires the installed cache's filesystem to hold the cache's size plus this margin (a retained cycle's interrupted copy, `<candidate>.pending`, counts as free: staging removes it before copying again); if it does not, it exits 2 with `FATAL: capacity: free_bytes=… need_bytes=…` before anything is staged, and the supervisor stops. A resume whose candidate exists, and a publication resume, are not gated. The margin is a forecast from one measured cycle's capacity samples; operator qualification requires a nonempty named completion cohort whose whole collection growth is inside qualified prepare samples, with no collection outside sampled wrapper attempts; the cycle's original batch keeps its recorded count, 0 included. Without such a cohort admission stays at 0. Use the qualifying cycle's samples for the selected count and scope: with F0 and S0 the first sample's free bytes and installed-cache size and Fmin the lowest free bytes through preparation, margin = max(0, F0 − Fmin − S0) rounded up to whole GB, plus 20 GB; a change of batch or scope requalifies it (`docs/26`, 15/5-minute loop).
| `rank_research_link_dir` | unset | Wrapper setting `PE_RANK_RESEARCH_LINK_DIR`: before staging, each cycle (new, resumed or recovered) ensures `<dir>/<cycle>` is a symlink to its absolute run folder; anything else at that name stops the cycle. Keeps frozen research tools that read one folder working for a second checkout. |
| `activity_seed_drops_v3` | a table in caches made by `cache-init` | Carried cumulative drops: `pe-bootstrap cache-init --wallets FILE --drops-from OLD` copies every certified non-empty `scope_drops_json` of a verified old cache (with its tombstones and infrastructure flags) into a new seeded cache. The rows are history-guarded and committed inside the certificate digest after the certificates (`{"carried_scope_drops_json", "wallet_hex"}` in wallet order; without the table the digest is unchanged), so every stable proof authenticates them. A wallet's first finalize starts from its carried drops when it has no certificate, and its certificate write deletes the carried row in the same transaction. |
| `bootstrap_leaderboard_categories` | all 10 | Retained config/spool categories; no HTTP acquisition after #842. `PE_BOOTSTRAP_LEADERBOARD_CATEGORIES` remains accepted. |
| `bootstrap_datadash_api_url` | `https://api.datadash.xyz` | datadash.xyz cohort API base URL — the second wallet-discovery source for `winner-discovery` alongside the Polymarket leaderboard (issue #365; the retired Radion source is gone). **On by default.** Set to `""` (or null) to disable the source (the kill switch). Set via `PE_BOOTSTRAP_DATADASH_API_URL`. |
| `bootstrap_datadash_request_interval_ms` | 500 | Minimum milliseconds between datadash Connect-RPC requests during `pe-bootstrap winner-discovery` (issue #365). Applied per-fetch via the `ReqwestCohortFetcher` rate-limit gate. Set via `PE_BOOTSTRAP_DATADASH_REQUEST_INTERVAL_MS`. |
| `bootstrap_datadash_exclude_ids` | `["07NQHFRAGB6HV"]` | datadash cohort ids excluded from ingest, matched **exactly** (never substring; issue #365). Default drops the ~103k-wallet `Polymarket Twitter/X Linked Traders` cohort. Set via `PE_BOOTSTRAP_DATADASH_EXCLUDE_IDS` (TOML array of ids). |
| `bootstrap_datadash_exclude_titles` | `["Polymarket Twitter/X Linked Traders"]` | datadash cohort titles excluded from ingest, matched **exactly** (issue #365). Default drops `Polymarket Twitter/X Linked Traders` while keeping the distinct `Polymarket Twitter/X Linked with PnL >$100k` cohort. Set via `PE_BOOTSTRAP_DATADASH_EXCLUDE_TITLES` (TOML array of titles). |
| `bootstrap_datadash_max_cohort_wallets` | 10_000 | Magnitude cap: any datadash cohort whose advertised `numWallets` exceeds this is skipped with a `warn!` before its wallets are fetched (issue #365). Belt-and-braces safety net so a recreated/misnamed mega-cohort cannot flood the pile even if the id/title guards drift (largest legitimate cohort is currently 706). Set via `PE_BOOTSTRAP_DATADASH_MAX_COHORT_WALLETS`. |
| `participant_lookback_secs` | 86_400 | Participant discovery overlap. `0` disables the source with no HTTP or coverage change. `PE_BOOTSTRAP_PARTICIPANT_LOOKBACK_SECS` overrides; TOML alias `bootstrap_participant_lookback_secs`. For matching coverage recurrences and an explicit series set, covered series read `[covered_through − lookback, now)` and additions read back to `covered_from`; absent/other-scope or legacy null-set coverage starts at `now − lookback`. Every scope market is read regardless of end/open status, using the wrapper's end-date floor (window start minus one day); standalone discovery without `--end-date-min` uses the read's start as its floor. `/v2/trades?condition=<ids>&taker_only=false&filter_amount=0.0000001&limit=1000` reads both roles in chunks of at most 20 condition ids, following cursors with identical filters. The size filter is below the six-decimal share unit, retaining every positive fill. Timestamps may never increase within or across pages. Early stop requires a strict decrease first, then a page with an oldest row below the read's start; otherwise the chain reaches its terminal page. Up to 8 chunks are in flight under a global 100 ms request gate (`PARTICIPANT_CONCURRENCY`, `PARTICIPANT_MIN_INTERVAL_MS`); short 429s use the reconciliation retry constants. A start older than now minus 1,065 days (the fixed three-year window less 30 days) fails with `failed:window`. An increase, repeated cursor, empty nonterminal page, malformed envelope, invalid `proxy_wallet` or failed page upserts no participants, leaves coverage unchanged and returns `TransientSource` (exit 75). An enabled, reached collector participant arm waits for `--not-before` before sampling its clock; disabled or unreached arms neither wait nor read coverage. Earlier collection can produce earlier coverage; the next cycle retains the same overlap rule. |
| `participant_discovery_coverage` | absent | Version-1 JSON under this dedicated `meta` key (preserved in schema two when `source_cursor` is sealed). Fields: `version`, `scope={recurrences,series}` (normalized sorted recurrences and an explicit sorted `id`/`slug` set), `market_floor_unix`, `covered_from_unix`, `covered_through_unix`. The half-open interval certifies completed participant reads for every scope market ending at or after the floor. Discovery reads covered series by id and unions them with the catalog listing; an omitted covered series stays in scope, while a missing, renamed or changed-recurrence by-id result exits 75 unchanged. A covered series whose recorded slug fails `ranker_market_scope`'s slug rule leaves the set at the next discovery, and a listed one never joins it; the spool apply check accepts exactly that drop and refuses a collected set holding such a series (exit 77) (#871). Additions read back to `covered_from` before extending coverage. Only absence means no record; query, parse or validation failure stops discovery. Participant upserts commit before coverage under the cache mutation lock; interruption leaves coverage behind for an idempotent rerun. Matching recurrences with an explicit set extend the interval and keep the later floor; another recurrence scope or legacy `series: null` record is replaced. `participants-import --series` is required and may never shrink an existing explicit set of the same recurrences. The candidate hold requires matching recurrences and an explicit set; schema-two ranking derives its scope from that set. Import merge/repair and the hold are specified in `docs/27` and `docs/26`.  In spool mode the collector reads raw main-file text immutably only on reaching the enabled participant arm. Decode/validation errors become terminal outcomes; a local SQL/I/O/corruption error produces no usable spool. Apply compares that raw text under the candidate lock before any writable open. |

#### Identity 5, acquisition 4 and classifier 7 (#822)

New Forge admissions use exactly identity 5 / acquisition 4 / classifier 7. Identity 5 has
identity 4's fields and format-3 structure; projection oracle 6, export manifest 3, cache schema
two and activity row schema/parser two are unchanged. Identity 4 / acquisition 3 / classifier 6 and
the earlier supported contracts remain frozen, including their serialized bytes, verification,
resume and sealing. Unsupported version combinations fail closed. An unfinished identity-4 root
or generation completes under acquisition 3 before admitting an identity-5 successor; interrupted
identity-5 work resumes directly under acquisition 4.

Acquisition 4 accepts homogeneous page-schema-2 v1 offset proofs under their frozen rules or
homogeneous page-schema-3 v2 cursor proofs; mixed page schemas are rejected. Existing receipts
retain their bytes and resume unchanged. New identity-5 reads use `/v2/activity`: each window
is one ASC cursor chain over `(lo, hi]`, with `user`, the existing activity type filter,
`start=lo+1`, `end=hi` and first-page `limit=1000`. Every later request repeats those filters
and follows the previous `next_cursor`; no cursor repeats. Every nonterminal page contains
at least one row, `has_more=true` and a nonempty next cursor; the terminal page has
`has_more=false` and no next cursor. This requires page progress. Kept windows tile
`(start, acquired_end]`, each with at most 5,499 source rows, anomalies included. The v2
offset field is cosmetic and ignored.

The walk discards an over-cap attempt without charging or recording it. The exact retry ends
one second before the ASC 5,000th row, or reads the first single second if that bound cannot
advance. A single second over the window cap fails the collection closed; an exact retry that
grew over the cap stops with `activity window grew between reads`. The probe spans the whole
frozen interval; no budget check runs before the first kept window. Later attempts check the
deadline and shared held-row limit; recoverable retries restart the attempt from page one.
After a kept width `w`, the next width is `8w` below 2,500 rows, otherwise `w`, capped at the
generation end. The [proved held-row bound](#polymarket-public-source-pollingconfig) stays
unchanged. Uncharged in-flight rows stay below 6,500 per walk, including a discarded crossing
page; the combined bound grows by at most 65 × 1,000 rows over v1.

Acquisition 4 selects `ActivityRowAcceptance::Acquisition4` for every read.
Unrepresentable prices, outcome mappings and exact decimals become non-executable anomalies
beside normalized rows. A valid different payload wallet is retained exclusively as
`foreign_wallet` evidence (with the payload wallet, not the requested wallet) after the row
passes all other acquisition-4 validation or qualifies for a supported anomaly. Only acquisition-4
v2 cursor proofs may contain foreign evidence; frozen v1 proofs and other acceptance modes keep
strict wallet binding. A completed cursor window may hold only foreign evidence: the venue's
history for an account's active wallet merges every wallet the account owns, each row naming its
own `proxy_wallet` (#926). Missing or invalid payload wallets remain fatal.
Page evidence retains anomalies under `read_sha256`, omitting `anomalies` when
empty. Raw receipt source-row counts and held-row reservations include anomalies; fetched aggregate
digests, counts and certified history counts remain aggregate-only. Only terminal windows contribute
rows or anomalies. Forge's identity-5 walk discards an over-cap probe entirely before reading
bounded terminal windows. Where saturated-segment page evidence exists (the shared splitting reader), its anomalies
are evidence only and never count or classify.
An anomaly-only acquisition can have positive raw source rows, zero aggregates and the empty
aggregate digest. Other parse failures retain the existing exclusion/hold behavior.

Classifier 7 replays the full stored aggregate history with certified cumulative drops and the
wallet's **effective anomaly set**. Foreign evidence remains committed and counted in receipt
source rows but is excluded from this classification set; it cannot affect scope drops,
first-entry history or ranking. The set comes from a root-to-head receipt walk using the same
replacement rules as aggregate history: full reads and clearing repairs reset it; incremental
parts, committed proved partials and their successors add; exclusions without partials add nothing;
infra exclusions preserve it. The anomaly walk never uses the certificate shortcut. Thus an anomaly
unresolved in an earlier cycle is retried against later bound market/token evidence. Archived receipt
verification records a transient set of wallets with anomaly evidence. Wallets absent from that set
skip the anomaly walk when their unarchived receipts also have no anomaly evidence; wallets with
evidence retain the full walk. Effective anomaly queries require a proof of the whole chain.
Memory is proportional to the wallet set and effective anomalies; no additional aggregate-history
scan or anomaly table is introduced.

Ordered seconds merge aggregates and anomalies, including anomaly-only seconds, while preserving
whole seconds across projection chunks. The shared anomaly classifier creates cumulative
`unrepresentable` scope drops; unresolved anomalies are ignored and counted by activity type.
The finalization `classification_report.unresolved_anomalies` lists each unresolved anomaly's
`wallet_hex`, `source_time_unix`, `kind`, `field`, `condition_id`, `asset` and `raw_row_hash`.
It is omitted when empty and never written by classifier 6. The read-only measurement adapter
selects the recorded classifier and authenticates the same effective anomaly set. Classifier 7
diagnostics identify a surviving certificate drop directly when repair or seeding removed its source
trigger; frozen classifier-6 diagnostics retain their untraceable-trigger refusal.

#### History format 3 and classifier 6 (#739)

The frozen #739 contract is independent of cache `user_version`: format 3 uses collection identity 4,
acquisition 3 and export manifest 3, with cache schema two and activity schema/parser two unchanged.
Identities 1–3 remain format 2. Old readers refuse the new identity, acquisition and export versions.
New bulk roots start in format 3; an unfinished identity-2 root seals under acquisition 2 and then
admits its ordinary successor before classifier-6 finalization, regardless of head freshness.
The transition runs inside the first format-3 admission, not a separate migration command.

Identity 4 extends identity 3 with `repair_wallets` (sorted unique explicit full-read selections)
and `certified_digest` (the certificate table's incoming SHA-256). Its digest uses the existing
canonical identity encoding. A root has null `base_generation` and `base_manifest_sha256`,
`start_exclusive=0`, `deferred_wallets=[]`, the canonical quiet/repoll constants and every wallet
full-read; a new root binds the empty certificate table's digest.

**Certified history.** `activity_wallet_history_v3` has eight columns: `wallet_hex` (primary key),
`generation`, nullable `newest_source_unix` and `newest_trade_unix`, `aggregate_count`,
`source_row_count`, `ordered_digest` and `scope_drops_json`. The history digest is the existing
typed-aggregate JSON-array digest over `(source_time_unix, source_trade_id)` order. Recency comes
from verified decoded aggregates, never the `activity_type` or `coverage_generation` mirrors.
The latter retains insertion provenance; incremental reads insert only fetched rows, with no carry
or re-stamping. Certificates at the finalized head alone supply available-history counts, newest
TRADE times, publisher freshness, eligibility, entry stamps and drops. Older deferred/excluded
certificates retain audit evidence and cumulative drops but supply none of those publication inputs.

`scope_drops_json` is compact JSON text: an array of objects with keys `cause`, `dropped_at_unix`,
`scope_id`, `scope_kind`, sorted keys and elements in `(scope_kind, scope_id)` wire-string order;
`[]` means no drops. The certificate digest is `JsonArrayDigest` over every eight-column row in
`wallet_hex` order, as UTF-8 compact JSON with sorted keys, JSON-number integers, null for NULL and
`scope_drops_json` as its stored text (a JSON string), followed, in a seeded cache, by every carried
row of `activity_seed_drops_v3` as `{"carried_scope_drops_json", "wallet_hex"}` in `wallet_hex` order (a
cache without that table hashes the certificate rows alone). Before finalize, phase checks compare with
identity 4's incoming `certified_digest`; after finalize they compare with `certificate_digest`
in `ranker_projection_inputs_json`. Each check runs once per stable proof and is reused only while
data-version checks prove no outside write. Receipts and manifests authenticate through their sealed
commitments; an advanced certificate never regenerates an acquisition's predecessor.

The receipt-chain verifier owns effective history: a certificate or authenticated full receipt,
including a partial, plus later committed history parts. A full complete or partial read clears
earlier parts. An explicit repair replaces history; a failed repair resets it to empty only when
it has no partial history part. Other failed, excluded and deferred receipts authenticate audit
records without resetting the chain. Contiguous terminal descending windows prove coverage;
no original-window probe page is required.
Acquisition-3 receipt counts/digest describe the fetched set; `predecessor` is its immutable certified
history snapshot. The manifest's `aggregate_digest` commits the ordered receipts' fetched digests;
`receipt_set_digest` keeps its encoding. A partial is an acquisition-3 excluded `acquisition_failure` receipt with complete aggregation,
`start < acquired_end < generation_end`, page evidence and fetched commitments (possibly zero rows).
It atomically inserts its rows; a non-repair full partial with a history proof first verifies old
history, keeps rows with identical canonical aggregate bytes, deletes other in-window rows and the
tail after its acquired end, then strictly inserts only unkept fetched aggregates. Repairs and
full reads without a history proof retain delete-all replacement. SQL `fixed_end_unix` remains the
frozen generation end, with zero outer counts and the empty outer digest on every excluded receipt.
Complete receipts end at the generation end; aggregation failures and incremental collisions may
end at a proved earlier end. Not-attempted
receipts keep the generation end and no pages. Acquisition 2 does not accept partials.
An unchanged automatic full read writes only a receipt;
a differing non-repair full read with a history proof verifies stored history, keeps rows at the
same source second and ID with identical canonical aggregate bytes, deletes other stored rows and
strictly inserts only unkept fetched aggregates. Repairs and full reads without a history proof
retain delete-all replacement. Every non-deferral failed acquisition without a partial verifies
retained history inside its exclusion transaction, except
an explicit repair, which logs stored/certified digests and replaces even on acquisition failure.
Partial history parts are verified at finalize when the wallet completes.

Admission's atomic transition verifies the format-2 predecessor and certifies complete wallets,
including empty histories. An excluded wallet with an authenticated earlier complete receipt is
certified with unknown newest times; a proofless exclusion must have no retained rows and stays
uncertified. The format-2 transition's exclusions both next read in full. Later admissions read certificates
and receipts, not history rows. Identity-4 acquisition failures continue via `continuation()`: a
partial reads incrementally from its acquired end; a no-progress read retains its own mode and
start. Other exclusions, including historical `dormant_deferred` predecessors, read full history.
As of 2026-10-31 (#821), new identities always record `deferred_wallets=[]`; every admitted wallet
reads each generation, with complete predecessors incremental and explicit full/repair selections
winning. Identity 4 and its quiet/repoll fields remain unchanged for validation and frozen resume.
Frozen full, repair and deferred reads start at zero; frozen incremental reads use the base
receipt's continuation start when present. No automatic full-read reconciliation is scheduled;
venue revisions behind the frontier require explicit `--full-read-wallets` repair.
Finalize verifies every available wallet's whole effective history once while classifying it in
whole-second chunks (`projection_chunk_aggregates`) and replaces its certificate in the finalize
transaction after the check finishes; a failed check commits no certificate or spool.
Availability means a complete, non-excluded
head receipt, even with no fetched rows. Frozen historical deferred receipts remain unavailable;
the wrapper takes a successor to read them in full before preparation.

**Connection-local write authorization.** `BEFORE INSERT/UPDATE/DELETE` triggers guard
`activity_groups_v2`, `activity_wallet_coverage_staging_v2`, `activity_coverage_manifests_v2`,
`activity_wallet_history_v3` and `cache_v2_migration_state`. They require
`pe_history_write_authorized()` to return true. The bootstrap registers a default-deny function
whose connection-local flag opens only inside its owning admission, collector, certification or
finalize transaction. Other SQL connections fail closed; a SQL-visible flag cannot authorize them.
Schema verification checks trigger SQL. Deliberately registering the function or replacing the
schema is outside this guard. Legacy frozen verification refuses identity 4 before its first write.

**Projection spool.** `<candidate>.projection-v3.jsonl` is beside the candidate, one compact UTF-8
JSON object per newline-terminated line, keys sorted, integers as numbers and NULL as null
(Python `ensure_ascii=False`). Rows are ordered by `(wallet_hex, source_time_unix, source_trade_id)`
and have exactly these fourteen keys: `activity_generation`, `asset`, `classifier_version`,
`condition_id`, `end_date_unix`, `outcome_id`, `payout_vector_json`,
`price_weighted_share_amount_str`, `share_amount_str`, `side`, `source_time_unix`,
`source_trade_id`, `source_usdc_amount_str`, `wallet_hex`. Fields come from verified aggregates,
with token-verified outcome and the certifying head as `activity_generation`. Projection count is
the row count; its `JsonArrayDigest` is SHA-256 of `[` + comma-joined row JSON + `]`.

Finalize publishes the streamed spool by temporary file, sync, rename and parent sync before its
transaction commits. A rebuild deletes uncommitted/temporary spools first. Committed reuse leaves
the spool intact; every reader checks size and SHA-256 before reading. Missing or altered committed
spools fail closed and require pre-prepare abandonment/restaging, not regeneration. Retirement and
guarded pre-prepare abandonment delete the spool; a retained request keeps it. No later stage needs
a retired spool. Format 3 writes no marker projection and performs no marker/activity join digest.

`ranker_projection_inputs_json` keeps its existing keys and adds `oracle_version=6`,
`projection_spool={path_name,size_bytes,lines,sha256}` (`path_name` is a filename only) and finalized
`certificate_digest`. The payout digest covers `market_id`, `end_date_unix`, `payout_status`,
`payout_vector_json`, `tokens_json`, `raw_page_sha256`, `neg_risk_market_id`. The group column is
`neg_risk_market_id TEXT NULL` on `clob_payout_evidence_staging_v2` and `clob_payout_evidence_v2`;
coverage requires `group_version=1` for classifier 6 (NULL identifies older coverage). The bound payout map owns market/group lookup,
token-to-market lookup from `tokens_json` and the distinct non-NULL group-id set; neither
`market_events` nor mutable `token_conditions` supplies scopes.

Export manifest 3 uses `activity_scope="projection_spool"`, `tables` with payout-table and
`projection` count/sha256 records, and `projection={count,digest,classifier_version,oracle_version,
activity_generation,spool_sha256}`. Export writes compact Parquet from the spool, recomputes count
and digest from Parquet and writes the manifest last. Re-finalize takes `--export-manifest <path>`
alongside `--stage-record`, checks the bound export summary, certificates, spool and sealed records,
then hashes the checkpointed candidate without another history/projection scan. Its stage record
binds the export manifest's SHA-256 and summary; activation and interrupted restore use that summary.

**Classifier 6.** `position-ledger::classify_scoped_second` owns the scoped-second rule; pe-service
applies that shared rule with its recorded evidence and imported batch drops (#823). Bootstrap
calls `classify_scoped_historical_second`, which owns default signal configuration and complete
history and selects `SameSecondEntryPolicy::HomogeneousPieces`. The existing historical entry
point retains its behavior. Same-wallet/market/second/outcome homogeneous BUY pieces count once
(minimum `source_trade_id`), with every piece applied and consuming. Mixed outcomes remain ambiguous.

`ScopeKind` wire strings are `event` and `market`; `Scope.id` is canonical lowercase `0x` hex.
An event scope is a neg-risk group, not a Gamma event. `DropCause` has eight wire strings; service
anomaly activation and local proof fields follow the [activity-row contract](#non-executable-activity-row-anomalies-822):

| Cause | Scope |
|---|---|
| `conversion` | Resolved neg-risk event group, otherwise market |
| `order_dependent` | Resolved market |
| `overflow` | Resolved market |
| `underflow` | Resolved market |
| `unknown_condition` | Resolved market for a redemption needing an unknown anchor |
| `unknown_type` | Resolved neg-risk event group, otherwise market |
| `unmapped` | Resolved market for an invalid mapping or non-canonical effective position id |
| `unrepresentable` | Resolved market; event only for anomalous CONVERSION or unknown activity type |

Scope resolution normalizes `\x` to `0x` and lowercases for lookup only, trying group id, market
condition id, then token's market. Market causes do not use a group-id match. Conversion/unknown-type
uses a direct group or the resolved market's group, otherwise that market. A problem resolving to
neither group nor market is ignored, not applied or consuming, and counted by activity type.
Raw-only mappings take precedence: zero-share, combo and non-position effects stay raw-only;
a positive token-less TRADE is ignored/counted with no balance, consumption or homogeneity effect.
Zero-share REDEEM retains `RequiresAnchor`: a record carrying a condition id is a no-op, otherwise
`unknown_condition`. Acquisition 3's bootstrap-only semantic reader keeps rows whose only defect
is a missing condition id or token; public strict service readers and acquisition 2 retain their
acceptance. Effective TRADE/REDEEM/SPLIT/MERGE ids outside canonical lowercase `0x` hex are `unmapped`.

The shared function sorts by source ID, partitions remaining mutations with `mutation_components`
and reuses repaired-proof validity. A singleton underflow/overflow records that cause; other failing
components record `order_dependent` using their first input mutation. A **problem second** has a
certified drop starting then or a new resolvable problem: nothing in it is scored, all newly/already
dropped scopes are excluded from application, other valid scopes still apply, and every effective
BUY consumes its market, including BUYs in dropped scopes and markets with no payout evidence.
The caller uses `apply_all_or_none` for returned mutations (failure is a bug and fails closed),
extends BUY history from `consumed` and retains `dropped` across seconds. Earlier scored entries stay.
Later activity in a dropped scope never applies or scores; effective BUYs still consume.
An event drop covers every market with that group, including markets named after the drop.
Problems resolving to an already dropped scope are ignored silently, without a new trigger/count.
`classify_complete_second` decides over `apply` only, per market across the whole second, so separate
arithmetic components never make opposite-outcome first BUYs homogeneous. The scoped function keeps
the caller's consumed-market lookup, reconstruction quality, signal configuration and history
completeness; output is independent of record order.

Drops are cumulative per wallet and include their starting second. Certificates keep the earliest
`dropped_at_unix` and cause per scope; a tie chooses the smallest `(trigger source_trade_id, cause)`
in wire order, retaining an already certified cause on a tied second. Deferral, exclusion, replacement
and repair never remove a drop, even if the source removes its trigger. A certified starting second
remains a problem second without the trigger. Digest, decoding and chain failures remain cycle-fatal
integrity failures, not scope drops. The consumed-market lookup remains necessary at zero balance:
BUY → SELL → BUY cannot reopen first-entry eligibility.

**Service scope state (#823).** `wallet_scope_drops` keeps one row per wallet/scope, with the earliest
starting second under the same tie rule. Drops never remove a wallet from membership and survive
swap-out, return, re-entry and anchor recovery. They pin no source-log input. A later-discovered
drop changes no recorded decision: restart, replay and qualification use recorded dispositions and
effects. `scope_dropped` records an excluded, unapplied effect; ignored records remain `raw_only`.
No continuation version changes.

Membership comes from write-once recorded CLOB evidence in `meta` `neg_risk_group:<market>`: a group id,
empty for verified ungrouped, or `absent` for a terminal no-market answer. Missing and `absent`
both mean unknown membership; neither proves a group. Only HTTP 404 `{"error":"market not found"}`
and HTTP 400 `{"error":"Invalid market"}` record `absent`. A 400 `context canceled`, other failures,
timeouts or a response naming another market record nothing and retry; see
[the source contract](15-SOURCES.md#polymarket). Positive group evidence is any recorded membership
naming that group, including pre-upgrade mappings, or the newest imported batch's exact group set
in `ranker_group:<id>`. An id omitted by a newer batch loses that batch evidence; local CLOB
evidence still counts. An unknown id falls back to its verified token's market or is ignored and
counted under the shared resolver.

Missing membership is acquired only when its answer can affect classification: an event drop is
in effect, a late/revised record needs scope resolution, or a problem record needs the lookup.
Healthy seconds without drops or with only market drops require no CLOB read. Acquisition records
each CLOB response outside engine locks, commits membership independently of boot bracket batches,
then retries without cursor, retirement, revision or bucket progress. Every admitted market records
membership; Gate E and resolution polling share the same writer.

Every batch consumer imports all published drops and derives that batch's group set before using
it. Paged responses are recorded, validated and followed by a batch-existence check; a missing or
pruned batch fails the import. One transaction upserts earliest-wins drops with batch/receipt proof,
advances `ranker_group:<id>` to a newer batch's exact set and marks `scope_drop_imported:<batch>`.
Older imports cannot replace the newest set; committed imports are not read again. Boot imports
the deduplicated first-Start and applied membership-replay batches (or the pre-Start batch) before
brackets, pending decisions or live recovery. Runtime imports serialize with buckets, frames and
paper dispatch through Prepared; a failed import preserves the consumer's prior applied state.

**Scope-drop compatibility boundary.** Paper schema remains three. The first `scope_dropped`
disposition, revision retained without a fence, or live `PrePostScopeDropped` record crosses a
forward-only boundary. `meta` `scope_drop_boundary_unix` is first-write-wins, recorded in the same
savepoint as the disposition/revision or durably before the live journal append. In addition,
the poller's `RecordingFetcher` and migration boot's `DurableRecordingFetcher` durably record the
marker before their first [anomaly-schema page append](#non-executable-activity-row-anomalies-822);
failure prevents that append and read. Healthy reads create no new boundary and never reopen an
existing one. Before that key exists, installed-mode rollback may use the previous binary, which
ignores the additive table, membership values, group keys and import markers; afterwards preserve
state and fix forward. Migration's pre-installation phase/log gate remains independently binding. The
[rollback check](35-PE-SERVICE-DEPLOY-RUNBOOK.md#rollback) also requires every earlier boundary.

**Publication.** Version-1 request envelopes keep their shape: the batch adds `classifier_version`
and freezes sorted distinct `neg_risk_group_ids` from its bound CLOB evidence snapshot;
entries add `history_through_unix` (head receipt's `fixed_end_unix`) and their certificate's
`scope_drops`. Publication flattens drops to `p_scope_drops` rows with `wallet_hex`, `scope_kind`,
`scope_id`, `dropped_at_unix`, `cause`, ordered by `(wallet_hex, scope_kind, scope_id)`, and calls
`publish_ranking_batch_v2(p_publish_key,p_batch,p_entries,p_scope_drops)`. Batch, entries, drops
and group spans commit in one count-checked idempotent transaction. The RPC serializes new
publications before batch-id allocation and changes `ranking_neg_risk_group_spans(group_id,
from_batch_id,to_batch_id)` only for a new batch with the group list: missing groups close their
open span and new groups open one. Batch B contains a group iff `from_batch_id <= B < to_batch_id`,
with NULL as an open end. A request without the list changes no span; an existing-key retry also
changes none. Saved requests retain their exact set on resume. Spans have no batch foreign key and
survive pruning. Earlier batches retain NULL classifier/coverage
fields. The five batch limits come from the validated oracle manifest; integer limits must be finite,
integral and PostgreSQL-integer-sized (an integral `2.0` becomes JSON integer `2`, never rounded).
The shared authenticated request loader still supports historical envelopes for retention; publication
refuses requests missing `classifier_version` before RPC. The prior release owns pre-release requests.

#### Complete activity generations and incremental acquisition (#648)

The following is the historical **format-2** acquisition contract. New collections use
[format 3](#history-format-3-and-classifier-6-739); format-2 cache storage and activity schema/parser
versions remain readable unchanged.
A root retains the identity `{version:2,generation:N,base_generation:B,base_manifest_sha256:H,
start_exclusive:E1,fixed_end_unix:E2,wallets:[…],full_read_wallets:[…],digest:D}`. New successors
use version 3, adding `deferred_wallets:[…]`, `quiet_after_secs:Q` and `repoll_period_secs:R`
inside the digest, with Q and R from `activity_quiet_after_secs` and `activity_repoll_period_secs`
above. The sorted deferred list is a subset of `wallets` and disjoint from `full_read_wallets`.
Versions 2 and 3 use the same acquisition receipt format. Validate the
predecessor's complete content and derive membership before sampling
`E2 = now − ACTIVITY_SETTLE_LAG_SECS`. Require `0 <= E1 < E2` and N above every known generation;
numbers need not be consecutive. Freeze both bounds and lists before source I/O. The union contains
current acquisition candidates, all retained-history wallets (including inactive/infrastructure
wallets or wallets absent from the pile/projection), and predecessor exclusions. An ever-infra
wallet stays in the union but reads nothing: it gets the excluded receipt `infra exclusion (owner
2026-10-31)`, the writer neither repairs nor rescans its history, and admission leaves it out of
`repair_wallets` (#826); that receipt is never a repair, even in an identity frozen earlier with the
wallet as one. A missing or corrupt established-wallet proof is fatal. New wallets, genuine previous exclusions and explicit
`--full-read-wallets wallet1,wallet2` selections read `(0,E2]` (wire `start=1`); ordinary wallets read
`(E1,E2]` (wire `start=E1+1`). A root has null base fields, E1=0 and every wallet full-read. Resume
keeps the authentic recorded identity and skips all valid receipts, including exclusions.

At admission from predecessor P with interval `(S_P,E_P]`, the existing verified aggregate visit
finds the newest source time. A completed wallet is **quiet** when that time is strictly older than
`E_P − Q`. Its phase is the address's low 48 bits modulo R; it is **due** when an instant
`t ≡ −phase (mod R)` falls in `(S_P,E_P]`. Tiled generation intervals assign each instant to exactly
one generation admitted after the interval containing it; several instants in one long interval
coalesce into one read. A version-1 predecessor has no interval start and uses S_P=0, so every
wallet is due. A wallet is **deferred** when P's receipt is complete-and-quiet or `dormant_deferred`,
it is not due, and it is not an explicit full-read repair. Roots never defer. Due complete wallets
take the ordinary incremental read; due deferred wallets take a full read `(0,E2]` to recover
activity since deferral. Top-ups use the same rule: a just-read quiet wallet is deferred when not
due and read incrementally when due. A returning active wallet resumes ordinary incremental polling.
Admission logs deferred and due counts; completion logs the deferred count.
Resume keeps the frozen deferred list, whose full read mode also refuses a newly selected repair.

Admission archives the predecessor identity, clears the derived projection and invalidates
finalization; it preserves activity rows, receipts and manifests. Successful delta collection verifies
and re-stamps only the wallet's B rows to N, strictly inserts delta rows and writes a complete-history
receipt in one transaction. Successful full reads replace all retained rows for that wallet, including
an empty replacement. Empty delta reads carry history. Unparseable, unidentifiable or out-of-bounds
venue history, aggregation failure or any delta/predecessor ID collision excludes the whole wallet,
even for an equal semantic revision. Exclusion records zero
resulting counts and the empty history digest, keeps older rows untouched and admits no rows at N.
Unexpected N rows, foreign-wallet collisions or contradictory predecessor evidence fail the cache.
Validation never walks a zero-count receipt's older rows: the generation's row total, which must
equal its receipts' total in both receipt formats, proves that wallet owns no row at N.

The acquisition object commits read mode/window, pages, aggregation status, fetched aggregate
digest/counts, predecessor identity and manifest/wallet receipt/history commitments, whether history
was carried, and explicit complete/excluded disposition. Stable reasons are `acquisition_failure`,
`aggregation_failure`, `cross_boundary_collision` and `dormant_deferred`. A deferred wallet makes
no source call and records a full-mode exclusion with status `not_attempted`, no pages, null fetched
aggregate digest/count, zero fetched source rows and zero resulting counts, and a bound predecessor
with `carried=false`. Its older rows stay untouched and are absent from current-generation projection,
export and ranking inputs. Validation requires `dormant_deferred` for frozen deferred wallets and
refuses it elsewhere; intentional deferrals emit no per-wallet or exclusion-completion warning.
Failed acquisition has aggregation status
`not_attempted`, no page evidence, null fetched aggregate digest/count and zero fetched source rows;
it requires the receipt's nonempty `exclusion_reason`. Failed aggregation has status `failed`, null
fetched aggregate digest/count and the actual fetched source-row count. Collision retains its valid
fetched commitment with status `complete`. Existing receipt counts/digest always describe complete admitted history at N; pages describe this generation's read.

Let H be lowercase SHA-256, J compact UTF-8 JSON through `serde_json::Value` (lexical recursive keys,
ordered arrays, no trailing newline), and T the existing direct typed aggregate-vector serialization.
The encodings are:

- Identity digest: `H(J(identity with only digest omitted))`.
- Read commitment: `H(J({version:2,wallet_hex,mode,start_exclusive,fixed_end_unix,pages,
  aggregation_status,ordered_aggregate_digest:fetched_digest_or_null,
  aggregate_count:fetched_count_or_null,source_row_count:fetched_source_rows}))`.
- Wallet receipt commitment: `H(J({version:receipt_version,generation,reference_sha256,
  fixed_end_unix,receipt:authentic_proof}))`. The version-2 proof extends the original fields only
  with `acquisition`, alongside #649's optional `exclusion_reason`. The reason is omitted when absent,
  preserving ordinary proof bytes; older exclusions without a reason retain the page-rows/no-aggregates
  inference. Recording time remains outside the hash.
- Predecessor manifest commitment: `H(J({version:1,manifest:authentic_manifest,
  collection_identity:authentic_completed_identity}))`. The manifest has its existing fields,
  including completion time; new SQL metadata columns do not implicitly enter it.
- Receipt set: the unchanged `H(J({fixed_end_unix,generation,receipts,reference_sha256}))` envelope,
  with wallets sorted. Version-2 receipts intentionally change the content.
- Wallet/generation aggregate digests: H(T(rows)), ordered by `(source_time_unix,source_trade_id)`
  within wallet and by wallet first across the generation. Typed field order, escaping, decimal scale
  and timestamps remain unchanged; generation stamps are outside T. Projection digest is unchanged.

Validation separately proves fetched pages/window, predecessor binding, complete rows/counts/digest,
carried rows through E1, fetched rows after E1, and carried-plus-fetched counts. Generation and receipt
hashes stream through the existing digest owners. After the writer joins, completion certifies every
wallet and the total row count at N, then atomically installs the manifest and archived identity.
It requires no payout or classification and does not finalize the cache. First finalization classifies
complete histories from their beginning and seals activity, payout and projection evidence together;
refinalization may reuse the projection only with its unchanged recorded input binding (see the runbook).

Historical manifests in a mutated candidate are commitments, not independently queryable physical
snapshots. The immutable prior is the restore artifact. Incremental acquisition proves the observed
window; it does not rediscover changes wholly before E1. Explicit full-read selection provides repair
on a newly admitted generation; slower revision discovery is outside publication. See the operator
procedure and measurement gate in [the refresh runbook](26-DATA-REFRESH-AND-REOPTIMIZATION-RUNBOOK.md).

#### Wallet pile (`wallets` table, issue #166)

Canonical wallet identity store maintained by the `migrate` / `discovery` /
`backfill` subcommands. `wallet_hex` form is `"0x" + 40 lowercase
hex chars` (matches `WalletAddress::Display` in `crates/core-types`).

`source_bits` masks (defined in `crates/bootstrap/src/pile.rs`):

| Bit | Mask | Source |
|---:|---:|---|
| 0 | 0b0000001 | `wallet_set.json` |
| 1 | 0b0000010 | `trades` table (DB-resident) |
| 2 | 0b0000100 | _(removed #335 — was Dune CSV; gap kept, persisted)_ |
| 3 | 0b0001000 | _(removed #335 — was Dune incremental; gap kept, persisted)_ |
| 4 | 0b0010000 | Polymarket leaderboard |
| 5 | 0b0100000 | _(removed — was Radion; gap kept, persisted)_ |
| 6 | 0b1000000 | 502-gap |
| 7 | 0b10000000 | datadash.xyz cohorts (#365) |
| 8 | 0b1_0000_0000 | Ranking-scope maker and taker participants (#800/#821); preferred, lifts `proven_loser` only; infra marks stay (#826) |

`PREFERRED_SOURCE_BITS = SRC_LEADERBOARD | SRC_GAP502 | SRC_DATADASH | SRC_MARKET_PARTICIPANT`
is bound in both activation queries. These sources bypass the immediate count gate and join
the preferred tier of the controlled batch.

Activation rule (`is_infra = 0` gates every branch — a wallet listed in both
the infra CSV and a curation list stays inactive):

```sql
UPDATE wallets SET is_active = 1
WHERE is_active = 0 AND is_infra = 0
AND wallet_hex NOT IN (SELECT wallet_hex FROM purged_wallets) AND (
    COALESCE(trade_count, 0) >= 100
 OR COALESCE(dune_closed_markets, 0) >= 100
 OR (source_bits & :preferred_source_bits) != 0
)
-- bit 32 (in_radion) was dropped when the Radion source was retired; existing
-- radion-tagged rows keep the bit but no longer bypass the activation gate.
```

`is_active` is sticky under repository-owned automatic rules. `is_infra` is sticky for every
source, participant rediscovery included, and an `infra` tombstone still blocks that upsert (#826,
owner decision 2026-10-31). Re-running `migrate` (today: `wallet_set.json` plus resident trades; the
Dune CSV importer that set infra flags was removed in #335) only adds source bits; it never
removes a bit or a flag. Exclusions gate acquisition, not ranking: discovery skips tombstoned
wallets except for the lifts in `tombstone_override_sources`, activation requires `is_infra = 0` and no tombstone, backfill selects through
`active_tradeable_wallets`, and a cold-probe flag discards the fetched page, so an excluded wallet
accrues no trades. Every wallet that ever carried an infra mark (the cache's infra tombstones and
flags plus `deploy/forge/ever-infra-wallets.txt`) gets an excluded receipt with no read in fresh
collection, so it never reaches finalize, export, ranking or publication; pass 1 also drops it from
its candidates, and the completion rules never hold or wait for it (#826,
`37-WALLET-EXCLUSION-DECISION-RECORD.md` §6). Rank/export/publication otherwise apply trade-recency
and current-eligibility filters; production Python ranking and newly prepared publication
additionally exclude all schema-one partial backfills. The private-candidate wrapper holds on other
inactive or tombstoned participants before collection and preparation. Wallet fences are enforced by service admission.

The zero-argument rank-and-push pipeline is a controlled exception to the
legacy unbounded activation call sites: `winner-discovery` runs
with deferred activation, then one `activate-next` transaction records the
batch in `wallet_activation_batches` and `wallet_activation_batch_wallets`
before setting those exact wallets active. The per-run `activated_wallets.csv`
is derived from that durable batch and can be regenerated with the same batch
ID without consuming another batch. In the private-candidate lane an unadmitted participant
holds before collection; additional operator-named completion batches leave the original cohort
unchanged. Direct standalone `winner-discovery` retains the legacy immediate
activation behavior; `participants-import` only upserts and records coverage.

Direct `purge-infra` remains an operator-only maintenance command. It is report-only while
`bootstrap_purge_enabled=false`; if separately armed, its historical archive/delete and
non-liftable `purged_wallets(reason='infra')` semantics still apply. It is never a publication
stage.

#### Leaderboard snapshots (`leaderboard_snapshots` table)

Persists weekly leaderboard state in `wallet_cache.db`. One row-set per `pe-bootstrap` run, stamped `as_of = NOW()`. Read by `pe-backtest` at simulation startup to constrain the candidate-wallet pool at each weekly boundary.

Schema:
```sql
CREATE TABLE leaderboard_snapshots (
    snapshot_at_unix INTEGER NOT NULL,
    wallet_hex       TEXT    NOT NULL,
    PRIMARY KEY (snapshot_at_unix, wallet_hex)
);
```

**Backtest semantics.** At each simulated day `D`, the simulation looks up the most-recent snapshot ≤ `D` and filters reconstructed `TraderLedger`s to that wallet set before the ranker scores them. The filter is wallet-level: a wallet absent from the snapshot that week does not contribute to any score because we wouldn't have known about it then. When the table is empty the simulation falls back to "all wallets in trade history" with a single warning at start (legacy behavior; survivorship-biased).

### Backtest defaults (`pe-backtest`)

| Key | Default | Meaning |
|---|---:|---|
| `backtest_slippage_bps` | 100 | Conservative fill-cost assumption per trade; converted to a rate (`bps / 10_000`) and applied proportionally: BUY fill = `price × (1 + rate)`, SELL fill = `price × (1 − rate)`. The same rate feeds `WinnerFollowConfig.slippage_rate` so Kelly sizing and fill accounting are consistent. |
| `modeled_polymarket_fee_rate` | 0.04 | Backtest-only, non-promotional exponent-one CLOB fee model. Every BUY calls the venue fee owner once for the final aggregate quantity and signed price, stores the exact modeled fee and aggregate all-in debit, and closes from that aggregate cost. Runtime and qualification never read this setting. Set via `PE_BACKTEST_MODELED_POLYMARKET_FEE_RATE`. |
| `backtest_step_days` | 1 | Walk-forward simulation step in days; set via `PE_BACKTEST_STEP_DAYS` |
| `backtest_bankroll_usd` | 10000 | Starting bankroll in USD; set via `PE_BANKROLL_USD` |
| `backtest_audit_window_days` | 90 | Trade lookback window for ledger reconstruction during simulation; set via `PE_BACKTEST_AUDIT_WINDOW_DAYS` |
| `backtest_min_reconstruction_quality` | 0 | Minimum reconstruction quality (0–100) for watchlist eligibility in backtest. Default 0 (not 60) because Polymarket's CLOB API omits market-resolution redemption events; most positions appear "open" even when settled. The leaderboard snapshot serves as the quality proxy instead. Set via `PE_BACKTEST_MIN_QUALITY`. |
| `backtest_active_min_closed_trades` | 10 | Min closed trades in 180-day window for active tier. Relaxed from live-system default (60) due to missing resolution data. Set via `PE_BACKTEST_ACTIVE_MIN_CLOSED`. |
| `backtest_active_min_distinct_markets` | 1 | Min distinct markets in 180-day window for active tier. Lowered from 5 (was 30 in live): N_eff replaces the hard filter. Set via `PE_BACKTEST_ACTIVE_MIN_MARKETS`. |
| `backtest_incubator_min_closed_trades` | 3 | Min closed trades in 90-day window for incubator tier. Unchanged. Set via `PE_BACKTEST_INCUBATOR_MIN_CLOSED`. |
| `backtest_incubator_min_distinct_markets` | 1 | Min distinct markets in 90-day window for incubator tier. Lowered from 2 (was 10 in live): N_eff replaces the hard filter. Set via `PE_BACKTEST_INCUBATOR_MIN_MARKETS`. |
| `backtest_kelly_sweep_fractions_default` | `"0.10,0.25,0.50,0.75,1.0"` | Default sweep fractions when `PE_BACKTEST_KELLY_SWEEP` is set but empty. Each value must be in `(0.0, 1.0]`; 1.0 = full Kelly. Research only — production never sets this env var. |
| `kelly_p_prior_alpha_default` | 10 | α of the Beta(α,β) prior on leader win-rate `p`. Prior strength = α+β = 20 trades centred at 0.5. `(α=0, β=0)` reproduces the raw empirical-rate path. Set via `PE_BACKTEST_KELLY_P_PRIOR_ALPHA`. |
| `kelly_p_prior_beta_default` | 10 | β of the Beta(α,β) prior on leader win-rate `p`. See `kelly_p_prior_alpha_default`. Set via `PE_BACKTEST_KELLY_P_PRIOR_BETA`. |
| `kelly_p_k_per_market_default` | 6 | Effective-sample-size scaling factor for N_eff. `N_eff = min(total, distinct_markets × k)`. Starting point: each market ≈ 6 independent observations. `k=0` bypasses N_eff entirely (uses total directly). Set via `PE_BACKTEST_KELLY_P_K_PER_MARKET`. |
| `kelly_p_min_snapshots_default` | 4 | Snapshot-aware Beta prior threshold (issue #129). Leaders appearing in fewer historical leaderboards receive extra symmetric pseudo-observations: `extra = min_snapshots.saturating_sub(n_snapshots).saturating_mul(extra_per_missing_snapshot)`, applied as `p_shrunk = (scaled_wins + α + extra) / (N_eff + α + β + 2·extra)`. As `extra` grows the effective prior point migrates from `α/(α+β)` toward 0.5. Default 4 ≈ 1 month at weekly snapshot cadence. Inclusive cutoff matching `for_date`. Worked example: leader with 11 wins / 1 loss, k=6, n_snapshots=1 → `extra = (4-1)×5 = 15`, `p_shrunk = 36/62 ≈ 0.581` (vs `21/32 ≈ 0.656` without strengthening). Setting to `0` disables the prior entirely. Set via `PE_BACKTEST_KELLY_P_MIN_SNAPSHOTS`. |
| `kelly_p_extra_per_missing_snapshot_default` | 5 | Pseudo-observations added per missing snapshot. See `kelly_p_min_snapshots_default` for the full formula. Both ops use saturating arithmetic. Set via `PE_BACKTEST_KELLY_P_EXTRA_PER_MISSING_SNAPSHOT`. |
| `liquidity_take_fraction_default` | `0.05` | Fraction of cached Gamma `liquidity` USD the sizer may take per BUY. Applied as `max_contracts = floor(take_fraction × liquidity_usd / fill_price)` in `simulation.rs` after `evaluate()` returns. `0` disables the gate (silent passthrough). Worked example: at `liquidity_usd = $5,000`, `take_fraction = 0.05`, `fill_price = $0.50` → max contracts = `floor(5000 × 0.05 / 0.50) = 500`. Set via `PE_BACKTEST_LIQUIDITY_TAKE_FRACTION`. **Backtest staleness caveat:** stored value is depth-at-last-bootstrap-refresh (≈ now), applied uniformly across the entire historical sim window — markets that *grew* in depth get over-clamped, markets that *shrank* get under-clamped. |
| `liquidity_min_required_usd_default` | 200 | Minimum Gamma `liquidity` USD required to apply the clamp. Below this floor, depth data is too noisy to act on — clamp is bypassed (passthrough with `tracing::warn!`). Tracked via report counter `liquidity_below_floor_bypasses`. Set via `PE_BACKTEST_LIQUIDITY_MIN_REQUIRED_USD`. |
| `per_trade_cap_default` | `mode_default` | Default `PerTradeCap` variant for `WinnerFollowConfig` and backtest: resolves to 25 bps for LiveTiny, 100 bps for Promoted. Override with `PE_BACKTEST_PER_TRADE_CAP=bps:N` or `PE_BACKTEST_PER_TRADE_CAP=unlimited` in backtest. Ordinary service production requires the complete initial hot snapshot before producers; its reviewed `service_config.per_trade_cap` value is `unlimited`. |
| `per_trade_cap_unlimited_resolved_bps` | 10 000 | Effective cap in basis points when `PerTradeCap::Unlimited` is selected (the reviewed #544 activation value). Full bankroll — Kelly fraction is the only size constraint. After activation any valid row (`unlimited`, `mode_default`, `bps:1..=10000`) is accepted; live risk snapshots record the resolved cap and strict replay reuses the recorded value. |
| `sizing_mode_default` | `kelly` | `WinnerFollowConfig.sizing_mode` enum default; service boot and SQL seed remain `dollar`, `sizing_dollar_usd = 25`. Hot `sizing_mode` accepts `kelly`, `dollar`, `contract`, or `cash_fraction:<f>` with `0 < f < 1`; canonical decimal text participates in the applied hash and boot conversion. Ordinary-live NULL `accounts.live_sizing_mode` inherits the shared mode; an explicit account mode overrides it (account parser/schema unchanged). Kelly retains aggregate-fee convergence; Dollar retains conservative principal; Contract requests exact shares and declines at caps. No one-contract fallback. |
| `price_impact_cap_bps_default` | `100` | Mandatory hot `RuntimeConfig.price_impact_cap_bps` and new-install seed (#544). One recorded CLOB `/book` read feeds the sole tick-aware sized-buy planner. Every monetary cap bounds signed principal plus the conservative fee reserve, whose quantity is derived from that principal and signed limit price rather than accepted independently; unusable evidence, insufficient depth, venue dust, or a cap excess is a typed decline. Boot requires the row; edits accept only `1..=10_000`. |
| `clob_book_hot_path_timeout_secs` | `2` | Timeout for the orchestrator's single mandatory hot-path CLOB `/book` fetch. A timeout fails closed; no cap bypass or haircut fallback remains. |
| <a id="cash-fraction-sizing"></a>`cash_fraction` | operator-selected | `SizingMode::CashFraction { fraction }`, hot text `cash_fraction:<f>`; #757 rollout selects `cash_fraction:0.00375` (not boot/seed default). `cash_fraction_budget` rounds down to six collateral decimals: `min(f × cash_before, max(0, cash_before − 0.7 × S))`, where `S` is the financial era's starting bankroll (live: owner baseline equity). The 70% cash floor derives from `KillOnly`'s absolute-loss threshold; at/below it, no order. Paper reads causal cash once per decision and records the same `cash_before`; later fills in the bucket and restart recovery cannot reuse prior cash. Continuation-7 paper takes available in-band depth up to that all-in budget; ordinary live requests it all-or-nothing from free collateral. Both audit as `SizingModeAudit::Dollar { usd: budget }`. Qualification rebuilds the budget from recorded cash and the Start-bound era bankroll; economic replay keeps the Dollar contract. Other modes have no cash floor. Overflow fails closed; signed shares below the venue minimum place no order. A floor or below-minimum refusal is a paper-only skip that never suppresses live targets. Stakes never take cash below the floor, and the absolute-loss latch is evaluated only when a decision reaches risk evaluation, so under `cash_fraction` it can engage only within the last basis point above the floor (the loss measure rounds down). |
| <a id="drawdown-policy"></a>`drawdown_policy` | `Stops` when absent | `RiskSnapshot` field, snake-case wire values `stops` / `kill_only`. Missing field decodes as `Stops`; serializing `Stops` omits it, preserving historical bytes/rules. `Stops` retains the historical absolute kill, day and week stops. Every new paper/live decision, including Shadow declines and all sizing modes, records `KillOnly`: the absolute kill alone, no day/week gate. Thresholds are canonical in the [risk TOML](19-WINNER-FOLLOW-STRATEGY.md#canonical-risk-caps-single-source-of-truth). Recorded day/week halts do not gate those decisions. Qualification and strict live replay copy recorded policy; overlays/halt synchronization follow it. Absolute loss uses `(equity − starting bankroll) / starting bankroll`, stays latched and requires `risk_halt_release_hash`. Qualification's peak-to-trough drawdown metric is separate and controls no mode. Older binary cannot verify new terminal history; after the first new decision, recovery is forward. |
| `backtest_suppression_warn_threshold_pct` | 30 | Single warn threshold shared by every per-quarter BUY-signal suppression diagnostic (`expiry_filter_suppression_pct`, `high_price_suppression_pct`, …). Logged as a warning when any quarter exceeds it. Hardcoded as `SUPPRESSION_WARN_THRESHOLD` in `crates/backtest/src/simulation.rs`. |
| `backtest_require_known_expiry_default` | `true` | Strict-mode flag for the `max_hours_to_expiry` filter. `true` (default after #137 Sub-PR 3, gated on PR #154 stage 6f raising trade-set schedule coverage to 99.64%) — when both schedule and resolution are absent for a market, the BUY signal fails closed (suppressed). `false` (rollback / legacy) — both-absent allows the trade through. The fallback chain (schedule → resolution → flag) was unified in PR #139; pre-#139 the NULL-schedule path short-circuited to allow regardless of resolution. Set via `PE_BACKTEST_REQUIRE_KNOWN_EXPIRY`. |
| `backtest_max_positions_per_market_default` | `Some(1)` | Cap on concurrent open positions per `market_id` (issue #138). `None` disables the cap entirely. `Some(n)` blocks new BUY signals on any market that already has ≥ `n` open positions across every leader and outcome — leader A on outcome 0 and leader B on outcome 1 of the same binary market count against the same slot. Slot reopens when positions close via SELL or resolution sweep. `NonZeroU32` rejects `0` at deserialize-time so `PE_BACKTEST_MAX_POSITIONS_PER_MARKET=0` is an explicit error. Set via `PE_BACKTEST_MAX_POSITIONS_PER_MARKET`. |
| `backtest_max_signal_price_default` | `Some(0.85)` | Upper-bound cap on slippage-adjusted `fill_price` for BUY copies (issue #142). `None` disables the cap. `Some(cap)` skips any BUY where `fill_price >= cap` — comparison is `>=` (not `>`), so a fill at exactly `cap` is suppressed; strictly conservative. Gates on `fill_price = signal_price × (1 + slippage_rate)` rather than the leader's signal price so a 0.849 + 1% slippage = 0.857 cannot squeak past. High-price contracts have catastrophic payoff geometry (100 bps slippage on a $0.99 contract burns nearly all upside; binary $0/$1 payoff means any miss is total loss). A3 analysis showed +$20.60 oracle lift in-sample at this threshold. Set via `PE_BACKTEST_MAX_SIGNAL_PRICE`. |
| `backtest_min_signal_price_default` | `None` | Lower-bound floor on slippage-adjusted `fill_price` for BUY copies (issue #466 follow-up) — the symmetric companion to `backtest_max_signal_price_default`. `None` (default) disables the floor (legacy behaviour: no lower band). `Some(floor)` skips any BUY where `fill_price < floor` (strict `<`, so a fill at exactly `floor` passes). Gates on the same `fill_price` the cap uses, in the BUY arm before the flat-USD / Kelly sizing branches. Its purpose is to let the #421 bake-off's `--forward-criteria-filter` confine the forward copy to a config's criteria price band `[price_min, price_max]`, so the forward evaluation copies under the SAME band the wallets were selected with. Set via `PE_BACKTEST_MIN_SIGNAL_PRICE`. |
| `backtest_max_trade_count_default` | `25_000_000` | Pre-flight guard against loading the full production cache (~269M trades) into RAM. `pe-backtest` counts trades before calling `all_trades()` and refuses with a clear error if the cache exceeds this limit. `0` disables the guard. Set via `PE_BACKTEST_MAX_TRADE_COUNT` (issue #241). |

### BTC shadow harness defaults (`pe-crypto-shadow`)

Measurement-only shadow harness for BTC up/down latency-arb (issue #297, Strategy 1+). Places no orders. See `crates/crypto-shadow/`.

| Key | Default | Meaning |
|---|---:|---|
| `crypto_fees_v2_rate` | 0.07 | Historical research assumption of the standalone BTC shadow harness, based on the Polymarket crypto taker fee table checked 2026-06-08. Per-share modeled taker fee = `rate · p · (1−p)` (exponent one). Taker/entry-buy only; the archived sources were ambiguous about sell-side charges. See `crates/crypto-shadow/src/fees.rs`. |
| `crypto_shadow_channel_capacity` | 8192 | Bounded `mpsc` capacity for WS frames → join loop. Backpressure: drop-newest on full (dropped frames are **counted** per source — bounded periodic summary + `frames_dropped_*` `meta` stamps at run end; any non-zero value invalidates the tape). Raised 4096→8192 with the issue #311 batched flush: the consumer now drains far faster than it writes, and the deeper buffer absorbs a full flush window of bursty book+trade activity around a BTC move. |
| `crypto_shadow_clob_subscribe_channel_capacity` | 16 | Bounded `mpsc` capacity for CLOB subscription-set commands (`drive`'s refresh arm → CLOB task). One slot per `SubCmd` (`Add`/`Prune`/`ForceReconnect`). An undelivered `Add`/`Prune` self-retries on the next refresh tick via delivery gating in the runner (issue #311); a reconnect re-subscribes the current (pruned) set, never a cumulative one. |
| `crypto_shadow_flush_interval_ms` | 250 | Frame-buffer flush cadence in `drive` (issue #311): buffered raw frames + trade prints are batched every this-many ms, or as soon as `crypto_shadow_flush_max_frames` are buffered, whichever first (plus once at loop exit), and the batch is **enqueued to the decoupled writer** (`crypto_shadow_write_channel_capacity`, issue #317), not committed inline — so `drive` never blocks on SQLite. Replaces the per-frame auto-commit (~450–1800 ms/s of blocking at ~900 frames/s — the v2 saturation cause). Crash-loss ≤ `crypto_shadow_write_channel_capacity` in-flight batches + one flush window (steady-state the channel stays shallow as the writer outpaces the ~4-batch/s producer rate, and a crashed capture is not-clean regardless). |
| `crypto_shadow_flush_max_frames` | 256 | Buffered-frame count that triggers an immediate flush ahead of the interval — the size trigger carries the load under burst; the interval bounds staleness when quiet. |
| `crypto_shadow_write_channel_capacity` | 64 | Bounded `mpsc` capacity for the decoupled DB-writer channel (issue #317): `drive` sends batched `WriteCmd`s to a dedicated `spawn_blocking` writer task that owns all hot-path SQLite inserts, so the socket-drain task is pure CPU and never blocks on a `rusqlite` transaction (the post-#311 saturation root cause — head-of-line blocking on the single drain task). Backpressure is `send().await` (never a silent drop inside the pipeline); a writer `DbError` is fail-fast and stops the run. A shallow buffer suffices because the writer (~tens of k inserts/s) far outpaces the ~4-batch/s producer rate. |
| `crypto_shadow_prune_grace_ms` | 120000 | Grace after a market's `range_end_ms` before it is (a) pruned from the join state + CLOB subscription set and (b) refused by the admission guard at startup/refresh. One shared predicate (`join::market_expired`) backs both, so Gamma's `closed=false` lag cannot re-admit a pruned market. The grace keeps late settlement prints series-attributable. |
| `crypto_shadow_tape_validity_max_gap_secs` | 300 | Tape-validity PASS gate (issue #317): the largest gap between consecutive CLOB frames over a run (`drive` tracks it; the loop-exit tail `now − last` is folded in so a feed that dies near run-end is caught) must be **under** this, stamped to `meta` as `max_clob_gap_secs`. One of three hard-zero gate conditions alongside `frames_dropped_* = 0` and 5m-market `clob_trades` staleness < 300s. |
| `crypto_shadow_force_reconnect_after_ms` | 900000 | Minimum elapsed time since the last CLOB (re)connect before the task honors a `ForceReconnect` (sent by the refresh arm after ≥1 delivered prune). Natural reconnects (observed ~4 min cadence) apply the pruned set for free in the common case; the force fires only when reconnects stall. |
| `crypto_shadow_clob_ping_interval_secs` | 10 | CLOB market-channel application-level heartbeat cadence (issue #317): the client sends the text `PING` every this-many seconds; the server replies the text `PONG` (filtered in the read arm, never persisted). The venue-documented anti-reaping contract (`docs/15-SOURCES.md`, wss-overview) — missing heartbeats are the documented cause of connection drops. Protocol-level server pings are separately auto-ponged by tungstenite; `ws.rs` (exchange/chainlink) is untouched. |
| `crypto_shadow_clob_read_idle_limit_secs` | 120 | CLOB read-idle reconnect deadline (issue #317): if no inbound frame arrives for this long the socket is treated as half-open and the task reconnects + resubscribes. The actual half-open-peer detector (a heartbeat *send* into a vanished-but-not-RST socket succeeds for ~minutes); 12× the heartbeat cadence, so a healthy connection never trips it while bounding `max_clob_gap_secs` under the 300s gate. |
| `crypto_shadow_market_refresh_interval_secs` | 60 | Period for re-enumerating open BTC markets from Gamma during a `run`. |
| `crypto_shadow_max_open_markets` | 64 | Cap on simultaneously tracked markets per run. |
| `crypto_shadow_ws_max_backoff_secs` | 60 | Exponential-backoff cap for WS reconnect. |
| `crypto_shadow_rtt_probe_pings` | 5 | TCP-connect samples per endpoint for the startup vantage RTT probe; p50 stamped into `meta` so the measured edge carries the location it was taken from. |
| `crypto_shadow_gamma_base_url` | `https://gamma-api.polymarket.com` | Gamma API root for market enumeration. |
| `crypto_shadow_chainlink_ws_url` | `wss://ws-live-data.polymarket.com` | RTDS feed root for the Chainlink **settlement** value (`btc/usd`). Subscribe topic is `crypto_prices` + `type:update` + symbol under stringified `filters` (issue #300 fix 3); the live `btc/usd` source needs a sponsored Chainlink key (`crypto_shadow_chainlink_api_key`, deferred — AC2.3). Captured to `raw_ticks`; does not drive observations. |
| `crypto_shadow_clob_ws_url` | `wss://ws-subscriptions-clob.polymarket.com/ws/market` | CLOB market book WS. |
| `crypto_shadow_bybit_ws_url` | `wss://stream.bybit.com/v5/public/spot` | Bybit public spot trade stream (`publicTrade.BTCUSDT`) — a consensus trigger feed. |
| `crypto_shadow_okx_ws_url` | `wss://ws.okx.com:8443/ws/v5/public` | OKX public trades stream (`trades`/`BTC-USDT`) — a consensus trigger feed. |
| `crypto_shadow_coinbase_ws_url` | `wss://ws-feed.exchange.coinbase.com` | Coinbase ticker stream (`ticker`/`BTC-USD`, USD-quoted) — a consensus trigger feed. |
| `crypto_shadow_move_threshold_bps` | 3.0 | Consensus-median move size (basis points) that triggers an observation. From the feed bake-off (`docs/27`): outsized moves were defined as ≥3 bps. |
| `crypto_shadow_move_window_ms` | 300 | Look-back window (ms) over which the move is measured (reference = median ≈this long ago). |
| `crypto_shadow_move_cooldown_ms` | 1000 | Minimum gap (ms) between two move fires (debounce), so a single move emits once until it sustains past the cooldown. |
| `crypto_shadow_min_venues` | 2 | Minimum exchanges with a price before the consensus median is computed (no median ⇒ no move ⇒ no observation). |
| `crypto_shadow_chainlink_api_key` | _(unset)_ | Sponsored Chainlink Data Streams key for the `btc/usd` settlement feed (Polymarket onboarding: pm-ds-request.streams.chain.link). **Deferred** (issue #300 AC2.3): off by default; without it the Chainlink leg yields no live settlement value. |
| `crypto_shadow_sweep_grid_axes` | 480 cells | #310 offline `sweep` grid: `threshold_bps ∈ {1..10}` × `window_ms ∈ {50,100,150,200,300,500,750,1000}` × `cooldown_ms ∈ {500,1000,2000}` × `top_n_venues ∈ {2,3}`. Every cell runs `min_venues` = `crypto_shadow_min_venues` (cross-reference — no second numeric copy; with `top_n = 2` the median then requires both retained venues). The 50 ms window is near-degenerate (~40 ms aggregate inter-tick floor) and is flagged in the output, never silently excluded. Axes canonical in `crates/crypto-shadow/src/sweep/grid.rs`. |
| `crypto_shadow_sweep_venue_priority` | coinbase > okx > bybit | Fixed top-N venue ranking for the sweep (USD-proximity + freshness: coinbase is the USD-quoted venue; bybit/okx carry a ~5 bps USDT basis; ordering per the `docs/27` bake-off). No config surface in v1. `crates/crypto-shadow/src/sweep/ranking.rs`. |
| `book_index_per_token_cap` | 1000000 | Per-token cap on the #310 sweep's **per-frame** `BookIndex` entries — one entry per decoded `BookUpdate`, sides stored verbatim (`None` included, never filled from a previous entry), mirroring live book-receipt recency so `feed_to_book_lag_ms` reproduces exactly (live `on_book_update` re-stamps `received_ms` on every frame, including unchanged top-of-book `price_change`s). On overflow the token stops indexing, the drop count lands in `DecodeStats`, and lookups past the cap horizon return `None` → legs unscored, never silently wrong. |
| `crypto_shadow_scalp_horizons_s` | [10, 30, 60, 120] | #310 sweep scalp exit horizons (seconds): buy the direction-side ask at fire, exit at **that same token's** best bid at `fire+H` on the node receive clock. Unscored when `fire+H > range_end_ms`, the direction-side entry ask is absent, or no exit book/bid exists at `fire+H`. Canonical in code: `crates/crypto-shadow/src/sweep/scorers.rs`. |
| `crypto_shadow_scalp_exit_fee_model` | conservative-if-charged | Scalp exit-leg fee = `taker_fee(exit_bid)`, charged **at the exit price**: the official sell-side taker fee is ambiguous between two Polymarket sources (see `crypto_fees_v2_rate` / `fees.rs` provenance), so charging it is the conservative branch — the assumption is stamped into the sweep output (`SCALP_FEE_PROVENANCE`). |
| `maker_rebate_rate` | 0.20 | Crypto-category maker rebate rate. Source (in governing order): **(1)** the per-market Gamma `feeSchedule.rebateRate` — verified live 2026-06-09 on a `btc-up-or-down-5m` market: `feeSchedule = {"exponent": 1, "rate": 0.07, "takerOnly": true, "rebateRate": 0.2}` (`feeType = crypto_fees_v2`); the observed per-market value governs this historical assumption; **(2)** the Polymarket maker-rebates docs page for the **pool structure** — rebates are a daily pro-rata, liquidity-weighted pool of collected fees, not a per-fill credit. The #310 sweep's `maker_rebate_per_share = 0.20 · taker_fee_per_share(fill)` is therefore an **upper-bound idealization** (read the MM column as a ceiling). Single source of truth: `crates/crypto-shadow/src/fees.rs`. |
| `mm_fill_window_ms` | 1000 | #310 sweep MM fill window after a fire (node clock): the resting maker buy at the direction-side pre-move best bid fills iff a `taker_is_buy = false` print crosses at `price ≤ bid` within this window. **Deliberately decoupled from the cell's `window_ms`** so the MM column is comparable across cells. Front-of-queue assumed (v1). |

- **Held delivery cursor (#511)** — `poll_cursors.last_ts_unix` never advances past a trade
  the orchestrator has not durably marked seen (`min(unseen) − 1`; MAX-upsert holds by not
  writing). Unprovable windows (unparseable row, failed/oversized paged rescan) freeze it.
  Unseen trades WARN after 1h and are never abandoned.
- **Activity clock (#511)** — `poll_cursors.last_activity_unix`: newest trade timestamp ever
  observed per wallet (MAX-only, advances even while the delivery cursor holds). Feeds the
  inactivity knockout; `NULL` falls back to the delivery cursor.
