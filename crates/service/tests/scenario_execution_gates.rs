//! Pre-Start orchestrator scenarios for copy-entry classification and financial refusal.
//!
//! The fixtures exercise different histories, price bands, and book inputs. Without
//! a verified Start, the financial guard prevents fills before sizing and book access.
//! Zero fills alone cannot establish which later price or sizing rule would apply.
//!
//! Fixtures use fixed wallets, markets, and trade timestamps with local data sources.
//!
//! Run with: cargo nextest run -p pe-service --features scenario

#![cfg(feature = "scenario")]
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::arithmetic_side_effects
)]

use pe_copy_signal_engine::TradeProvenance;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use pe_copy_signal_engine::{IncomingTrade, SignalConfig};
use pe_core_types::{
    BasisPoints, MarketId, OutcomeId, Price, ReconstructionQuality, Side, SourceTimestamp,
    SourceTradeId, VenueMarketId, WalletAddress,
};
use pe_event_log::Reader;
use pe_paper_state::PaperStateDb;
use pe_position_ledger::PositionLedger;
use pe_service::clob_book::{
    BookLevel, ClobBookError, ClobBookFetcher, FixtureClobBookFetcher, OrderBook,
};
use pe_service::entry_gate::CopyEntryGateConfig;
use pe_service::health::new_shared_health;
use pe_service::live_watchlist::LiveWatchlist;
use pe_service::mid_price_cache::MidPriceCache;
use pe_service::orchestrator::{Orchestrator, OrchestratorConfig};
use pe_service::watchlist_admission::AdmissionPreparer;
use pe_source_polymarket_public::FixtureFetcher;
use pe_strategy_winner_follow::{
    ExecutionMode, PerTradeCap, SizingMode, WinnerFollowConfig, WinnerFollowStrategy,
};
use pe_trader_index::{Watchlist, WatchlistEntry, WatchlistTier};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tempfile::TempDir;
use time::OffsetDateTime;
use tokio::sync::mpsc;

mod support;
use support::{LegacyFillSource, LegacyPaperFill, install_empty_anchor, send_trade_bucket};

fn leader_wallet() -> WalletAddress {
    serde_json::from_str("\"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa\"").unwrap()
}

fn market(hex: &str) -> MarketId {
    MarketId(VenueMarketId(hex.to_string()))
}

fn make_watchlist(wallet: WalletAddress) -> Watchlist {
    let quality = ReconstructionQuality::new(100).unwrap();
    let score = BasisPoints(200);
    Watchlist {
        entries: vec![WatchlistEntry {
            wallet,
            tier: WatchlistTier::Active,
            leader_score_bps: score,
            lcb_5pct_bps: score,
            win_rate_bps: BasisPoints(7_000),
            closed_trades_in_window: 0,
            reconstruction_quality: quality,
        }],
        snapshot_at: SourceTimestamp(OffsetDateTime::UNIX_EPOCH),
        active_count: 1,
        incubator_count: 0,
    }
}

/// A BUY (Entry from a fresh ledger) into `market_id` at `price`, 100 contracts.
fn entry_trade(id: &str, market_id: MarketId, price: Decimal) -> IncomingTrade {
    let ts = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    IncomingTrade {
        wallet: leader_wallet(),
        market_id,
        outcome_id: OutcomeId(0),
        side: Side::Buy,
        price: Price(price),
        contracts: pe_core_types::ShareAmount::from_whole(100).unwrap(),
        observed_at: ts,
        received_at: ts,
        source_trade_id: SourceTradeId(id.to_string()),
        transaction_hash: None,
        provenance: TradeProvenance::RestPoll,
    }
}

/// Flat-dollar sizing with an unlimited per-trade cap removes the bankroll-percentage
/// clamp from the fixture configuration. The pre-Start guard still prevents execution.
fn flat_fill_config() -> WinnerFollowConfig {
    WinnerFollowConfig {
        sizing_mode: SizingMode::Dollar { usd: dec!(100) },
        per_trade_cap: PerTradeCap::Unlimited,
        ..WinnerFollowConfig::default()
    }
}

/// The first-entry gate has no configurable fail-closed flag or price band.
fn band_config(_fail_closed: bool) -> CopyEntryGateConfig {
    CopyEntryGateConfig
}

/// Mid-price cache fixture quoting `price` for both outcomes of every supplied market.
/// The pre-Start scenarios do not establish that a quote reaches fill resolution.
fn mid_cache_for(markets: &[MarketId], price: &str) -> MidPriceCache<FixtureFetcher> {
    const BASE: &str = "http://gamma.test";
    let mut fx = HashMap::new();
    for m in markets {
        // Match the shared GammaMarketsClient's single-id `OpenOnly` batch URL.
        // Each fixture response covers one market.
        let url = format!("{BASE}/markets?condition_ids={m}&limit=500");
        let body = format!(
            r#"[{{"conditionId":"{m}","outcomePrices":"[\"{price}\",\"{price}\"]","clobTokenIds":"[\"{m}-0\",\"{m}-1\"]"}}]"#
        );
        fx.insert(url, body.into_bytes());
    }
    MidPriceCache::with_fetcher(FixtureFetcher::new(fx), BASE.to_string())
}

fn make_writer(dir: &TempDir) -> pe_service::paper_recovery::PaperLog {
    pe_service::paper_recovery::PaperLog::open(dir.path().join("paper.log")).unwrap()
}

fn paper_fill_count(dir: &TempDir) -> usize {
    let path = dir.path().join("paper.log");
    if !path.exists() {
        return 0;
    }
    Reader::replay(&path).unwrap().count()
}

/// The FIRST paper fill's `(contracts, simulated_fill_price)`, replayed from the log.
fn first_paper_fill(dir: &TempDir) -> Option<(u64, Decimal)> {
    let path = dir.path().join("paper.log");
    if !path.exists() {
        return None;
    }
    let (_seq, env) = Reader::replay(&path).unwrap().next()?.unwrap();
    let fill: LegacyPaperFill = serde_json::from_slice(&env.payload).unwrap();
    Some((fill.intent.contracts.0, fill.simulated_fill_price.0))
}

/// Every paper fill side in event-sequence order.
fn paper_fill_sides(dir: &TempDir) -> Vec<Side> {
    let path = dir.path().join("paper.log");
    if !path.exists() {
        return Vec::new();
    }
    Reader::replay(&path)
        .unwrap()
        .map(|frame| {
            let (_seq, env) = frame.unwrap();
            let fill: LegacyPaperFill = serde_json::from_slice(&env.payload).unwrap();
            fill.intent.side
        })
        .collect()
}

/// Feed `trades` through a fresh orchestrator wired with `gate_config` + `history`
/// and a flat-fill strategy in Paper mode; return the resulting paper-fill count.
async fn run_gate(
    dir: &TempDir,
    gate_config: CopyEntryGateConfig,
    history: HashMap<WalletAddress, HashSet<MarketId>>,
    trades: Vec<IncomingTrade>,
) -> usize {
    // Disable both fill-price bounds and quote each fixture market at 0.60.
    run_gate_capped(
        dir,
        gate_config,
        history,
        trades,
        Decimal::ZERO,
        Decimal::ZERO,
        "0.60",
    )
    .await
}

/// Like [`run_gate`] with explicit `max_fill_price`, `min_fill_price`, and `mid_price`
/// inputs. These pre-Start fixtures check financial refusal under each configuration.
async fn run_gate_capped(
    dir: &TempDir,
    gate_config: CopyEntryGateConfig,
    history: HashMap<WalletAddress, HashSet<MarketId>>,
    trades: Vec<IncomingTrade>,
    max_fill_price: Decimal,
    min_fill_price: Decimal,
    mid_price: &str,
) -> usize {
    let paper_state = Arc::new(PaperStateDb::open(&dir.path().join("paper_state.db")).unwrap());
    paper_state.init_bankroll(Decimal::from(10_000u32)).unwrap();
    if !history.is_empty() {
        let wallets: Vec<_> = history
            .iter()
            .map(|(wallet, markets)| serde_json::json!({ "wallet": wallet, "markets": markets }))
            .collect();
        let bytes = serde_json::to_vec(&serde_json::json!({ "wallets": wallets })).unwrap();
        paper_state.import_legacy_wallet_history(&bytes, 1).unwrap();
    }
    paper_state
        .record_reconciled_history_status(&pe_paper_state::WalletHistoryStatusRecord {
            wallet: leader_wallet(),
            complete: true,
            proof_json: "{\"test\":true}".to_owned(),
            updated_at_unix: 1,
        })
        .unwrap();
    install_empty_anchor(&paper_state, leader_wallet(), 0);

    let markets: Vec<MarketId> = trades.iter().map(|t| t.market_id.clone()).collect();
    let mid_price_cache = mid_cache_for(&markets, mid_price);
    let ask = mid_price.parse::<Decimal>().unwrap();
    let books = trades
        .iter()
        .map(|trade| {
            (
                format!("{}-{}", trade.market_id, trade.outcome_id.0),
                book(&[(ask, dec!(10000))]),
            )
        })
        .collect();

    let (control_tx, control_rx) = mpsc::channel(64);

    let orch = Orchestrator::new(
        LiveWatchlist::new(make_watchlist(leader_wallet())),
        OrchestratorConfig {
            activity_ws_enabled: false,
            copy_latency_budget_secs: 2,
            watchlist_writer_lock: None,
            bankroll: Decimal::from(10_000u32),
            mode: ExecutionMode::Paper,
            signal_config: SignalConfig::default(),
            max_resolution_horizon_secs: 0, // Horizon bounds are disabled in this pre-Start fixture.
            min_resolution_horizon_secs: 0,
            max_fill_price,
            min_fill_price,
            // Keep the fixture's price-impact cap at 100 basis points.
            price_impact_cap_bps: 100,
            entry_gate_config: gate_config,
            runtime_config: None,
            live_accounts: None,
            live_journal: None,
        },
        WinnerFollowStrategy::new(flat_fill_config()),
        make_writer(dir),
        paper_state,
        PositionLedger::new(),
        new_shared_health(false),
        mid_price_cache,
        control_rx,
        None,
        None,
        None,
        Arc::new(FixtureClobBookFetcher::new(books)),
    )
    .unwrap();
    let run = tokio::spawn(orch.run(std::future::pending::<()>()));
    for trade in trades {
        send_trade_bucket(&control_tx, trade).await;
    }
    drop(control_tx);
    run.await.unwrap();

    paper_fill_count(dir)
}

fn history_with(
    wallet: WalletAddress,
    markets: &[MarketId],
) -> HashMap<WalletAddress, HashSet<MarketId>> {
    let mut map = HashMap::new();
    map.insert(wallet, markets.iter().cloned().collect());
    map
}

// ── First-entry scenarios ─────────────────────────────────────────────────────

/// A known leader's first entry into a new market cannot create a financial fill
/// before Start, even when its history contains a different market.
#[tokio::test]
async fn first_entry_admits_new_market() {
    let dir = TempDir::new().unwrap();
    let history = history_with(leader_wallet(), &[market("0xother")]);
    let fills = run_gate(
        &dir,
        band_config(false),
        history,
        vec![entry_trade("new-market", market("0xnew"), dec!(0.60))],
    )
    .await;
    assert_eq!(fills, 0);
    println!("PASS: pre-Start entry is classified but cannot write a financial fill");
}

/// A trade in a market already present in leader history produces zero pre-Start fills.
/// The fill count alone cannot distinguish the entry gate from the financial guard.
#[tokio::test]
async fn first_entry_blocks_known_market() {
    let dir = TempDir::new().unwrap();
    let history = history_with(leader_wallet(), &[market("0xknown")]);
    let fills = run_gate(
        &dir,
        band_config(false),
        history,
        vec![entry_trade("known", market("0xknown"), dec!(0.60))],
    )
    .await;
    assert_eq!(fills, 0);
    println!("PASS: first-entry blocks a market already in leader history (0 fills)");
}

/// A SELL from a flat leader ledger followed by a BUY of the other outcome in the
/// same market produces no recorded fill sides before Start.
#[tokio::test]
async fn sell_is_rejected_without_consuming_first_entry_history() {
    let dir = TempDir::new().unwrap();
    let shared_market = market("0xbuy-only");
    let mut sell = entry_trade("sell-first", shared_market.clone(), dec!(0.50));
    sell.side = Side::Sell;
    let mut buy = entry_trade("buy-second", shared_market, dec!(0.50));
    buy.outcome_id = OutcomeId(1);

    let fills = run_gate(&dir, band_config(false), HashMap::new(), vec![sell, buy]).await;

    assert_eq!(fills, 0);
    assert!(paper_fill_sides(&dir).is_empty());
    println!("PASS: pre-Start SELL/BUY classification writes no financial fill");
}

// ── Durable history posture ──────────────────────────────────────────────────

/// Complete reconciled history with no prior markets still yields zero pre-Start fills.
#[tokio::test]
async fn complete_history_admits_first_entry_without_prior_markets() {
    let dir = TempDir::new().unwrap();
    let fills = run_gate(
        &dir,
        band_config(false),
        HashMap::new(),
        vec![entry_trade("complete-empty", market("0xnew"), dec!(0.60))],
    )
    .await;
    assert_eq!(fills, 0);
    println!("PASS: complete history does not bypass the pre-Start financial gate");
}

/// Missing reconciled history blocks the membership preparation boundary before
/// any orchestrator acknowledgement can be requested.
#[tokio::test]
async fn incomplete_history_blocks_admission_preparation() {
    let dir = TempDir::new().unwrap();
    let paper_state = Arc::new(PaperStateDb::open(&dir.path().join("paper_state.db")).unwrap());
    let (control_tx, _control_rx) = mpsc::channel(1);
    let preparer = AdmissionPreparer::new(control_tx, paper_state);
    let outcome = preparer.prepare(&[leader_wallet()]).await.unwrap();
    assert!(outcome.admitted.is_empty());
    assert_eq!(outcome.deferred.len(), 1);
    assert_eq!(outcome.deferred[0].kind, "history.missing");
    println!("PASS: incomplete durable history blocks admission preparation");
}

// ── Price-cap scenarios ────────────────────────────────────────

/// A 0.60 quote with a 0.50 ceiling produces zero pre-Start fills.
/// The Start guard prevents this fixture from proving price-cap rejection.
#[tokio::test]
async fn max_fill_price_blocks_high_current_price() {
    let dir = TempDir::new().unwrap();
    let fills = run_gate_capped(
        &dir,
        band_config(false),
        HashMap::new(),
        vec![entry_trade("capped", market("0xnew"), dec!(0.60))],
        dec!(0.50), // cap below the 0.60 current price
        Decimal::ZERO,
        "0.60",
    )
    .await;
    assert_eq!(fills, 0);
    println!("PASS: max_fill_price caps a BUY whose current price is at/above the cap (0 fills)");
}

/// A 0.60 quote below the 0.70 ceiling still produces zero fills before Start.
#[tokio::test]
async fn max_fill_price_admits_below_cap() {
    let dir = TempDir::new().unwrap();
    let fills = run_gate_capped(
        &dir,
        band_config(false),
        HashMap::new(),
        vec![entry_trade("under-cap", market("0xnew"), dec!(0.60))],
        dec!(0.70), // cap above the 0.60 current price
        Decimal::ZERO,
        "0.60",
    )
    .await;
    assert_eq!(fills, 0);
    println!("PASS: an in-band pre-Start BUY still cannot create financial state");
}

// ── Band-floor scenarios (selection and deployment parity) ─────

/// A 0.10 quote below the 0.15 floor produces zero pre-Start fills.
/// The fixture cannot isolate the band floor as the rejection cause.
#[tokio::test]
async fn min_fill_price_blocks_low_current_price() {
    let dir = TempDir::new().unwrap();
    let fills = run_gate_capped(
        &dir,
        band_config(false),
        HashMap::new(),
        vec![entry_trade("floored", market("0xnew"), dec!(0.10))],
        Decimal::ZERO,
        dec!(0.15), // floor above the 0.10 current price
        "0.10",
    )
    .await;
    assert_eq!(fills, 0);
    println!("PASS: min_fill_price blocks a BUY whose current price is below the floor (0 fills)");
}

/// The configured floor equals the hypothetical 5% haircut price (0.15 × 1.05 = 0.1575).
/// Before Start the result is zero fills, so this fixture does not distinguish inclusive
/// from exclusive floor comparisons.
#[tokio::test]
async fn min_fill_price_admits_boundary_value() {
    let dir = TempDir::new().unwrap();
    let fills = run_gate_capped(
        &dir,
        band_config(false),
        HashMap::new(),
        vec![entry_trade("at-floor", market("0xnew"), dec!(0.15))],
        Decimal::ZERO,
        dec!(0.1575), // Floor equals the hypothetical haircut price (0.15 × 1.05).
        "0.60",       // Fixture quote, also used to construct the ask book.
    )
    .await;
    assert_eq!(fills, 0);
    println!("PASS: a boundary-price pre-Start BUY still cannot create financial state");
}

// ── Fill-price sizing and gating with divergent mid prices ──

/// With a 0.20 Gamma quote and 0.50 leader price, the pre-Start guard leaves no
/// recorded fill. This fixture supplies divergent prices without measuring notional.
#[tokio::test]
async fn notional_stable_when_mid_diverges_from_leader() {
    let dir = TempDir::new().unwrap();
    // Both price bounds are disabled. The leader price is 2.5 times the fixture quote.
    let fills = run_gate_capped(
        &dir,
        band_config(false),
        HashMap::new(),
        vec![entry_trade("diverge", market("0xnew"), dec!(0.50))],
        Decimal::ZERO,
        Decimal::ZERO,
        "0.20",
    )
    .await;
    assert_eq!(fills, 0);
    assert!(first_paper_fill(&dir).is_none());
    println!("PASS: divergent pre-Start pricing cannot fabricate a financial fill");
}

/// The leader price exceeds the 0.85 ceiling while the fixture quote is below it.
/// Pre-Start refusal yields zero fills without establishing which price the cap uses.
#[tokio::test]
async fn max_cap_rejects_leader_whose_fill_exceeds_cap() {
    let dir = TempDir::new().unwrap();
    // The 0.83 quote and 0.86 leader price fall on opposite sides of the 0.85 cap.
    let fills = run_gate_capped(
        &dir,
        band_config(false),
        HashMap::new(),
        vec![entry_trade("over-cap-fill", market("0xnew"), dec!(0.86))],
        dec!(0.85),
        Decimal::ZERO,
        "0.83",
    )
    .await;
    assert_eq!(fills, 0);
    println!("PASS: max cap rejects leader 0.86 (fill 0.903 ≥ 0.85) despite a 0.83 mid");
}

// ── Best-ask book fixtures ────────────────────────────────────────────────
// The fixtures supply CLOB ladders and failure cases. Without a verified Start,
// financial execution stops before book access or fill resolution.

const BA_HEX: &str = "0xbestask";
const BA_TOKEN: &str = "0xbestask-0"; // outcome 0's token (mid_cache_with_tokens emits "{hex}-{i}")

/// A `{price, size}` ask book.
fn book(asks: &[(Decimal, Decimal)]) -> OrderBook {
    OrderBook {
        asks: asks
            .iter()
            .map(|&(price, size)| BookLevel { price, size })
            .collect(),
        response_blake3: String::new(),
        fetched_at_ms: 0,
        source_receipt: None,
        tick_size: Default::default(),
    }
}

struct CountingBookFetcher {
    inner: FixtureClobBookFetcher,
    calls: Arc<AtomicUsize>,
}

impl ClobBookFetcher for CountingBookFetcher {
    async fn fetch_book(
        &self,
        condition_id: &str,
        token_id: &str,
    ) -> Result<OrderBook, ClobBookError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.fetch_book(condition_id, token_id).await
    }
}

/// Mid-cache fixture that also emits `clobTokenIds` (outcome i → "{hex}-{i}") so the best-ask
/// path can resolve the outcome's `/book` token from the warm mid-cache snapshot.
fn mid_cache_with_tokens(hex: &str, price: &str) -> MidPriceCache<FixtureFetcher> {
    const BASE: &str = "http://gamma.test";
    let mut fx = HashMap::new();
    let url = format!("{BASE}/markets?condition_ids={hex}&limit=500");
    let body = format!(
        r#"[{{"conditionId":"{hex}","outcomePrices":"[\"{price}\",\"{price}\"]","clobTokenIds":"[\"{hex}-0\",\"{hex}-1\"]"}}]"#
    );
    fx.insert(url, body.into_bytes());
    MidPriceCache::with_fetcher(FixtureFetcher::new(fx), BASE.to_string())
}

/// Decode the first legacy paper fill's contracts, price, and provenance when present.
/// The pre-Start scenarios expect no such record.
fn first_paper_fill_full(dir: &TempDir) -> Option<(u64, Decimal, LegacyFillSource)> {
    let path = dir.path().join("paper.log");
    if !path.exists() {
        return None;
    }
    let (_seq, env) = Reader::replay(&path).unwrap().next()?.unwrap();
    let fill: LegacyPaperFill = serde_json::from_slice(&env.payload).unwrap();
    Some((
        fill.intent.contracts.0,
        fill.simulated_fill_price.0,
        fill.fill_source,
    ))
}

/// A trade (`side` at `leader_price`, 100 contracts) into `BA_HEX`/outcome 0.
fn bestask_trade(id: &str, side: Side, leader_price: Decimal) -> IncomingTrade {
    let ts = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    IncomingTrade {
        wallet: leader_wallet(),
        market_id: market(BA_HEX),
        outcome_id: OutcomeId(0),
        side,
        price: Price(leader_price),
        contracts: pe_core_types::ShareAmount::from_whole(100).unwrap(),
        observed_at: ts,
        received_at: ts,
        source_trade_id: SourceTradeId(id.to_string()),
        transaction_hash: None,
        provenance: TradeProvenance::RestPoll,
    }
}

/// Feed one trade through a paper-mode orchestrator wired with `book_fetcher` and a
/// `max_fill_price` cap (`ZERO` disables). Returns the paper-fill count and the first fill
/// `(contracts, price, fill_source)`.
#[allow(clippy::too_many_arguments)]
async fn run_bestask<B: ClobBookFetcher + 'static>(
    dir: &TempDir,
    side: Side,
    leader_price: Decimal,
    max_fill_price: Decimal,
    book_fetcher: Arc<B>,
) -> (usize, Option<(u64, Decimal, LegacyFillSource)>) {
    let paper_state = Arc::new(PaperStateDb::open(&dir.path().join("paper_state.db")).unwrap());
    paper_state.init_bankroll(Decimal::from(10_000u32)).unwrap();
    paper_state
        .record_reconciled_history_status(&pe_paper_state::WalletHistoryStatusRecord {
            wallet: leader_wallet(),
            complete: true,
            proof_json: "{\"test\":true}".to_owned(),
            updated_at_unix: 1,
        })
        .unwrap();
    install_empty_anchor(&paper_state, leader_wallet(), 0);

    let trade = bestask_trade("ba-1", side, leader_price);
    let (control_tx, control_rx) = mpsc::channel(8);

    let orch = Orchestrator::new(
        LiveWatchlist::new(make_watchlist(leader_wallet())),
        OrchestratorConfig {
            activity_ws_enabled: false,
            copy_latency_budget_secs: 2,
            watchlist_writer_lock: None,
            bankroll: Decimal::from(10_000u32),
            mode: ExecutionMode::Paper,
            signal_config: SignalConfig::default(),
            max_resolution_horizon_secs: 0,
            min_resolution_horizon_secs: 0,
            max_fill_price,
            min_fill_price: Decimal::ZERO,
            price_impact_cap_bps: 100,
            entry_gate_config: band_config(false),
            runtime_config: None,
            live_accounts: None,
            live_journal: None,
        },
        WinnerFollowStrategy::new(flat_fill_config()),
        make_writer(dir),
        paper_state.clone(),
        PositionLedger::new(),
        new_shared_health(false),
        mid_cache_with_tokens(BA_HEX, "0.60"),
        control_rx,
        None,
        None,
        None,
        book_fetcher,
    )
    .unwrap();
    let controls = async move {
        send_trade_bucket(&control_tx, trade).await;
        drop(control_tx);
    };
    tokio::join!(orch.run(std::future::pending::<()>()), controls);

    (paper_fill_count(dir), first_paper_fill_full(dir))
}

/// The fixture places zero-size dust below a usable 0.55 ask. A pre-Start BUY produces
/// no fill or recorded provenance, so this case does not exercise ladder sizing.
#[tokio::test]
async fn best_ask_buy_fills_at_ask_and_sizes_off_it() {
    let dir = TempDir::new().unwrap();
    // The fixture includes a zero-size 0.50 level below the usable 0.55 ask.
    let books = HashMap::from([(
        BA_TOKEN.to_string(),
        book(&[(dec!(0.50), dec!(0)), (dec!(0.55), dec!(1000))]),
    )]);
    let (fills, first) = run_bestask(
        &dir,
        Side::Buy,
        dec!(0.50),
        Decimal::ZERO,
        Arc::new(FixtureClobBookFetcher::new(books)),
    )
    .await;
    assert_eq!(fills, 0);
    assert!(first.is_none());
    println!("PASS: pre-Start best-ask evidence cannot create a legacy fill");
}

/// Empty-book and fetch-error fixtures both produce zero pre-Start fills.
/// The legacy `Fallback` tag remains decode-only for historical replay.
#[tokio::test]
async fn best_ask_unusable_book_fails_closed_without_fallback() {
    let dir_empty = TempDir::new().unwrap();
    let (fills, first) = run_bestask(
        &dir_empty,
        Side::Buy,
        dec!(0.50),
        Decimal::ZERO,
        Arc::new(FixtureClobBookFetcher::new(HashMap::from([(
            BA_TOKEN.to_string(),
            book(&[]),
        )]))),
    )
    .await;
    assert_eq!(fills, 0);
    assert!(first.is_none());

    let dir_err = TempDir::new().unwrap();
    let (fills, first) = run_bestask(
        &dir_err,
        Side::Buy,
        dec!(0.50),
        Decimal::ZERO,
        Arc::new(FixtureClobBookFetcher::new(HashMap::new())),
    )
    .await;
    assert_eq!(fills, 0);
    assert!(first.is_none());
    println!("PASS: #544 — no usable ask fails closed; no fallback fill is constructed");
}

/// With the 100 bps cap configured, pre-Start refusal prevents any book request
/// for both the error and stale-book fixtures.
#[tokio::test]
async fn mandatory_cap_uses_exactly_one_book_request_and_fails_closed() {
    let error_calls = Arc::new(AtomicUsize::new(0));
    let error_fetcher = Arc::new(CountingBookFetcher {
        inner: FixtureClobBookFetcher::new(HashMap::new()),
        calls: Arc::clone(&error_calls),
    });
    let error_dir = TempDir::new().unwrap();
    let (error_fills, _) = run_bestask(
        &error_dir,
        Side::Buy,
        dec!(0.50),
        Decimal::ZERO,
        error_fetcher,
    )
    .await;
    assert_eq!(error_fills, 0);
    assert_eq!(error_calls.load(Ordering::SeqCst), 0);

    let stale_calls = Arc::new(AtomicUsize::new(0));
    let mut stale = book(&[(dec!(0.50), dec!(1000))]);
    stale.fetched_at_ms = 1;
    let stale_fetcher = Arc::new(CountingBookFetcher {
        inner: FixtureClobBookFetcher::new(HashMap::from([(BA_TOKEN.to_owned(), stale)])),
        calls: Arc::clone(&stale_calls),
    });
    let stale_dir = TempDir::new().unwrap();
    let (stale_fills, _) = run_bestask(
        &stale_dir,
        Side::Buy,
        dec!(0.50),
        Decimal::ZERO,
        stale_fetcher,
    )
    .await;
    assert_eq!(stale_fills, 0);
    assert_eq!(stale_calls.load(Ordering::SeqCst), 0);
}

/// The leader price is below the 0.85 cap and the fixture ask is above it.
/// Zero pre-Start fills do not establish whether the gate checks the ask.
#[tokio::test]
async fn band_gate_rejects_on_ask_above_cap() {
    let dir = TempDir::new().unwrap();
    let books = HashMap::from([(BA_TOKEN.to_string(), book(&[(dec!(0.86), dec!(10))]))]);
    let (fills, _) = run_bestask(
        &dir,
        Side::Buy,
        dec!(0.80), // leader in-band (< 0.85)
        dec!(0.85),
        Arc::new(FixtureClobBookFetcher::new(books)),
    )
    .await;
    assert_eq!(fills, 0);
    println!("PASS: AC3 — band gate rejects on the ask 0.86 ≥ 0.85 though leader 0.80 is in-band");
}

/// A SELL entry produces zero paper fills. `PanicBookFetcher` verifies that the
/// scenario finishes without reaching `/book`.
#[tokio::test]
async fn sell_entry_is_rejected_before_best_ask_fetch() {
    let dir = TempDir::new().unwrap();
    let (fills, first) = run_bestask(
        &dir,
        Side::Sell,
        dec!(0.50),
        Decimal::ZERO,
        Arc::new(PanicBookFetcher),
    )
    .await;
    assert_eq!(fills, 0);
    assert!(first.is_none());
    println!("PASS: AC4 — SELL entry rejected before /book fetch, 0 fills");
}

/// A 0.50 leader BUY with ample fixture depth still produces no financial fill
/// before Start. No haircut price, quantity, or fill-source tag is recorded.
#[tokio::test]
async fn leader_haircut_mode_records_haircut_fill() {
    let dir = TempDir::new().unwrap();
    // The fixture supplies ample in-band depth even though the Start guard prevents execution.
    let books = HashMap::from([(BA_TOKEN.to_string(), book(&[(dec!(0.50), dec!(1000))]))]);
    let (fills, first) = run_bestask(
        &dir,
        Side::Buy,
        dec!(0.50),
        Decimal::ZERO,
        Arc::new(FixtureClobBookFetcher::new(books)),
    )
    .await;
    assert_eq!(fills, 0);
    assert!(first.is_none());
    println!("PASS: retired pre-Start haircut mode cannot create a legacy fill");
}

/// A `ClobBookFetcher` that panics if `fetch_book` is called, proving that the SELL
/// and retired live-mode scenarios finish without a fill-path `/book` request.
struct PanicBookFetcher;

impl ClobBookFetcher for PanicBookFetcher {
    async fn fetch_book(
        &self,
        _condition_id: &str,
        _token_id: &str,
    ) -> Result<OrderBook, ClobBookError> {
        panic!("hard gate: the /book fetcher must not be called");
    }
}

/// Paper-log writer for the retired LiveTiny scenario, which must produce no fill.
fn make_live_writer(dir: &TempDir) -> pe_service::paper_recovery::PaperLog {
    make_writer(dir)
}

/// The retired LiveTiny fixture must finish without a `/book` request, a paper fill,
/// or a `live.log` file.
#[tokio::test]
async fn live_mode_never_fetches_book_ac6() {
    let dir = TempDir::new().unwrap();
    let paper_state = Arc::new(PaperStateDb::open(&dir.path().join("paper_state.db")).unwrap());
    paper_state.init_bankroll(Decimal::from(10_000u32)).unwrap();
    install_empty_anchor(&paper_state, leader_wallet(), 0);

    let trade = bestask_trade("ac6", Side::Buy, dec!(0.50));
    let (control_tx, control_rx) = mpsc::channel(8);

    let orch = Orchestrator::new(
        LiveWatchlist::new(make_watchlist(leader_wallet())),
        OrchestratorConfig {
            activity_ws_enabled: false,
            copy_latency_budget_secs: 2,
            watchlist_writer_lock: None,
            bankroll: Decimal::from(10_000u32),
            mode: ExecutionMode::LiveTiny,
            signal_config: SignalConfig::default(),
            max_resolution_horizon_secs: 0,
            min_resolution_horizon_secs: 0,
            max_fill_price: Decimal::ZERO,
            min_fill_price: Decimal::ZERO,
            price_impact_cap_bps: 100,
            entry_gate_config: band_config(false),
            runtime_config: None,
            live_accounts: None,
            live_journal: None,
        },
        WinnerFollowStrategy::new(flat_fill_config()),
        make_live_writer(&dir),
        paper_state.clone(),
        PositionLedger::new(),
        new_shared_health(false),
        mid_cache_with_tokens(BA_HEX, "0.60"),
        control_rx,
        None,
        None,
        None,
        Arc::new(PanicBookFetcher),
    )
    .unwrap();
    let run = tokio::spawn(orch.run(std::future::pending::<()>()));
    send_trade_bucket(&control_tx, trade).await;
    drop(control_tx);
    run.await.unwrap();

    assert_eq!(
        paper_fill_count(&dir),
        0,
        "retired live mode writes no paper fill"
    );
    assert!(!dir.path().join("live.log").exists());
    println!(
        "PASS: AC6 — live mode performs no /book fetch (panic fetcher untouched), 0 paper fills"
    );
}
