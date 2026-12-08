//! Producer-shaped activity fixtures and deterministic continuation harnesses.
//! Historical wire encoders remain test-only compatibility fixtures.

#![allow(dead_code)]

pub mod data_api_v2;

use pe_source_core::SourceError;
use pe_source_polymarket_public::{PageFetcher, ReconciliationFetcher};
use serde_json::Value;
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use tokio::sync::Notify;

use pe_copy_signal_engine::{IncomingTrade, SignalConfig, TradeProvenance};
use pe_core_types::{
    EventSeq, Price, ReceivedAt, ReconstructionQuality, Side, SourceId, SourceTimestamp,
    WalletAddress,
};
use pe_event_log::{AppendReceipt, ContentType, EnvelopeIn, Writer};
use pe_service::bucket_commit::{
    ACTIVITY_READ_COMMITMENT_PARSER_VERSION, ACTIVITY_READ_COMMITMENT_SOURCE_ID,
    ACTIVITY_READ_COMMITMENT_V1_SCHEMA_VERSION, BucketDecisionContext, PageOccurrence,
    activity_read_commitment_payload_v1,
};
use pe_service::config::ServiceConfig;
use pe_service::orchestrator_control::OrchestratorControl;
use pe_service::runtime_config::RuntimeConfig;
use pe_source_polymarket_public::{
    ACTIVITY_PARSER_VERSION, ACTIVITY_SCHEMA_VERSION, ActivityAggregate, ActivityParseContext,
    ActivityRequestBounds, ActivityTransport, PolymarketEndpoint, ReconciliationPageEvidence,
    canonical_page_hash, parse_activity_response,
};
use pe_venue_core::OrderIntent;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, oneshot};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub enum LegacyFillSource {
    ClobBestAsk,
    Fallback,
    #[default]
    LeaderHaircut,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LegacyPaperFill {
    pub intent: OrderIntent,
    pub simulated_fill_price: Price,
    pub simulated_at: SourceTimestamp,
    #[serde(default)]
    pub fill_source: LegacyFillSource,
}

/// One complete producer read: aggregates and evidence derived from identical payload bytes.
pub struct ProducerShapedRead {
    pub aggregates: Vec<ActivityAggregate>,
    pub decision_inputs_json: String,
    pub page: PageOccurrence,
    pub commitment_payload: Vec<u8>,
    pub commitment_version: u16,
}

/// Parse a short offset-zero page with no lower bound. Receive time is independent of the end.
pub fn producer_shaped_read_v1(
    wallet: WalletAddress,
    payload: &[u8],
    fixed_end: i64,
    received_unix: i64,
    page_receipt: AppendReceipt,
) -> ProducerShapedRead {
    let request_url = PolymarketEndpoint::UserPositionActivityPage {
        user: wallet.to_string(),
        end: fixed_end,
        start: None,
        offset: 0,
    }
    .url("https://data-api.polymarket.com");
    let received_at = ReceivedAt(time::OffsetDateTime::from_unix_timestamp(received_unix).unwrap());
    let parsed = parse_activity_response(
        payload,
        wallet,
        &ActivityParseContext {
            source_id: SourceId(pe_service::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
            observed_at: SourceTimestamp(received_at.0),
            received_at: received_at.clone(),
            transport: ActivityTransport::Rest,
        },
    )
    .unwrap();
    let row_count = u32::try_from(parsed.rows.len()).unwrap();
    assert!(row_count < pe_source_polymarket_public::RECONCILIATION_PAGE_LIMIT);
    let raw_hash = blake3::hash(payload).to_hex().to_string();
    let evidence = ReconciliationPageEvidence {
        has_more: None,
        next_cursor: None,
        anomalies: Vec::new(),
        request_url: request_url.clone(),
        bounds: Some(ActivityRequestBounds {
            start: None,
            end: fixed_end,
        }),
        partition: None,
        offset: 0,
        row_count,
        canonical_page_hash: canonical_page_hash(payload).unwrap(),
        raw_page_hash: raw_hash.clone(),
        received_at,
        schema_version: ACTIVITY_SCHEMA_VERSION,
        parser_version: ACTIVITY_PARSER_VERSION,
    };
    let page = PageOccurrence {
        request_url,
        raw_hash,
        receipt: page_receipt,
    };
    let commitment_payload = activity_read_commitment_payload_v1(
        wallet,
        fixed_end,
        std::slice::from_ref(&page),
        std::slice::from_ref(&evidence),
    )
    .unwrap();
    ProducerShapedRead {
        aggregates: parsed.aggregates().unwrap(),
        decision_inputs_json: serde_json::json!({"fixed_end": fixed_end, "pages": [evidence]})
            .to_string(),
        page,
        commitment_payload,
        commitment_version: 1,
    }
}

/// Current v2 read with an explicit empty binding list; pair with continuation five.
pub fn producer_shaped_read_v2(
    wallet: WalletAddress,
    payload: &[u8],
    fixed_end: i64,
    received_unix: i64,
    page_receipt: AppendReceipt,
) -> ProducerShapedRead {
    let mut read = producer_shaped_read_v1(wallet, payload, fixed_end, received_unix, page_receipt);
    let proof: serde_json::Value = serde_json::from_str(&read.decision_inputs_json).unwrap();
    let pages =
        serde_json::from_value::<Vec<ReconciliationPageEvidence>>(proof["pages"].clone()).unwrap();
    read.commitment_payload = pe_service::bucket_commit::activity_read_commitment_payload(
        wallet,
        fixed_end,
        std::slice::from_ref(&read.page),
        &pages,
    )
    .unwrap();
    read.commitment_version = 2;
    read
}

/// Synthetic receipt for scenarios that exercise the engine without a source log.
pub fn scenario_receipt(sequence: u64) -> AppendReceipt {
    AppendReceipt {
        sequence: EventSeq(sequence),
        this_hash: blake3::hash(format!("scenario-receipt-{sequence}").as_bytes()),
    }
}

/// Append a successor-generation page and its genuine commitment to a real source log.
pub fn append_committed_read_v1(
    writer: &mut Writer,
    wallet: WalletAddress,
    payload: &[u8],
    fixed_end: i64,
    received_unix: i64,
) -> (ProducerShapedRead, AppendReceipt) {
    let received_at = ReceivedAt(time::OffsetDateTime::from_unix_timestamp(received_unix).unwrap());
    let page_receipt = writer
        .append_synced(EnvelopeIn {
            source_id: SourceId(pe_service::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
            schema_version: pe_service::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION,
            parser_version: ACTIVITY_PARSER_VERSION,
            observed_at: SourceTimestamp(received_at.0),
            received_at: received_at.clone(),
            content_type: ContentType::Json,
            payload: payload.to_vec(),
        })
        .unwrap();
    let read = producer_shaped_read_v1(wallet, payload, fixed_end, received_unix, page_receipt);
    let commitment = writer
        .append_synced(EnvelopeIn {
            source_id: SourceId(ACTIVITY_READ_COMMITMENT_SOURCE_ID.to_owned()),
            schema_version: ACTIVITY_READ_COMMITMENT_V1_SCHEMA_VERSION,
            parser_version: ACTIVITY_READ_COMMITMENT_PARSER_VERSION,
            observed_at: SourceTimestamp(received_at.0),
            received_at: received_at.clone(),
            content_type: ContentType::Json,
            payload: read.commitment_payload.clone(),
        })
        .unwrap();
    (read, commitment)
}

/// Append current page and commitment v2 receipts for a continuation-five fixture.
pub fn append_committed_read_v2(
    writer: &mut Writer,
    wallet: WalletAddress,
    payload: &[u8],
    fixed_end: i64,
    received_unix: i64,
) -> (ProducerShapedRead, AppendReceipt) {
    let received_at = ReceivedAt(time::OffsetDateTime::from_unix_timestamp(received_unix).unwrap());
    let page_receipt = writer
        .append_synced(EnvelopeIn {
            source_id: SourceId(pe_service::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
            schema_version: pe_service::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION,
            parser_version: ACTIVITY_PARSER_VERSION,
            observed_at: SourceTimestamp(received_at.0),
            received_at: received_at.clone(),
            content_type: ContentType::Json,
            payload: payload.to_vec(),
        })
        .unwrap();
    let read = producer_shaped_read_v2(wallet, payload, fixed_end, received_unix, page_receipt);
    let commitment = writer
        .append_synced(EnvelopeIn {
            source_id: SourceId(ACTIVITY_READ_COMMITMENT_SOURCE_ID.to_owned()),
            schema_version: pe_service::bucket_commit::ACTIVITY_READ_COMMITMENT_SCHEMA_VERSION,
            parser_version: ACTIVITY_READ_COMMITMENT_PARSER_VERSION,
            observed_at: SourceTimestamp(received_at.0),
            received_at: received_at.clone(),
            content_type: ContentType::Json,
            payload: read.commitment_payload.clone(),
        })
        .unwrap();
    (read, commitment)
}

/// Capture one valid continuation, then alter the price of a newer continuation outside the copy.
pub fn post_snapshot_invalid_continuation(
    paper: &Arc<pe_paper_state::PaperStateDb>,
    state_path: &std::path::Path,
    source_path: &std::path::Path,
    wallet: WalletAddress,
) -> (
    std::path::PathBuf,
    std::path::PathBuf,
    pe_core_types::SourceTradeId,
) {
    install_verified_empty_anchor(paper, wallet, 0);
    paper
        .record_reconciled_history_status(&pe_paper_state::WalletHistoryStatusRecord {
            wallet,
            complete: true,
            proof_json: "{\"fixed_end_walk\":\"complete\"}".to_owned(),
            updated_at_unix: 900,
        })
        .unwrap();
    let mut engine = pe_service::bucket_commit::BucketCommitEngine::load(
        paper.clone(),
        pe_service::paper_recovery::build_leader_ledger(paper).unwrap(),
    )
    .unwrap();
    let snapshot_state = state_path.with_file_name("snapshot.db");
    let snapshot_source = source_path.with_file_name("snapshot-source.log");
    let connection = rusqlite::Connection::open(state_path).unwrap();
    let mut newer_id = None;
    for (epoch, market, size, price) in [(910, "0xca", "2", "0.4"), (911, "0xcb", "3", "0.6")] {
        let payload = serde_json::to_vec(&serde_json::json!([{
            "proxyWallet": wallet, "timestamp": epoch, "conditionId": market,
            "type": "TRADE", "size": size, "usdcSize": "999999.000000",
            "transactionHash": format!("0xboot-{epoch}"), "price": price,
            "asset": "asset-0", "side": "BUY", "outcomeIndex": 0,
            "outcome": "Yes", "isCombo": false,
        }]))
        .unwrap();
        let mut writer = Writer::open(source_path).unwrap();
        let (read, receipt) =
            append_committed_read_v2(&mut writer, wallet, &payload, epoch + 10, epoch + 11);
        drop(writer);
        let context = read_context(&read, receipt, epoch + 20);
        let committed = engine
            .commit_with_freshness_policy(
                read.aggregates,
                &context,
                pe_service::bucket_commit::FrozenDecisionBasis {
                    win_rate_p: pe_core_types::Probability::ZERO,
                    bankroll: rust_decimal::Decimal::ZERO,
                },
                Some(pe_service::bucket_commit::PaperFreshnessPolicy {
                    activity_ws_enabled: true,
                    copy_latency_budget_secs: 2,
                }),
            )
            .unwrap();
        assert_eq!(committed.pending.len(), 1);
        let id = committed.pending[0].clone();
        let row = paper.decision_pending_for(&id).unwrap().unwrap();
        assert_eq!(
            pe_service::bucket_commit::DecisionContinuationV3::from_durable(&row)
                .unwrap()
                .version(),
            7
        );
        let index = pe_service::risk_inputs::SourceReceiptIndex::replay(source_path).unwrap();
        assert_eq!(
            pe_service::bucket_commit::validate_open_continuations(paper, &index).unwrap(),
            if epoch == 910 { 1 } else { 2 }
        );
        if epoch == 910 {
            connection
                .execute("VACUUM INTO ?1", [snapshot_state.to_str().unwrap()])
                .unwrap();
            std::fs::copy(source_path, &snapshot_source).unwrap();
        } else {
            let mut frozen: Value = serde_json::from_str(&row.frozen_inputs_json).unwrap();
            frozen["price"] = serde_json::json!("0.7");
            assert_eq!(
                connection
                    .execute(
                        "UPDATE decision_pending SET frozen_inputs_json = ?1 WHERE source_trade_id = ?2",
                        rusqlite::params![frozen.to_string(), id.0],
                    )
                    .unwrap(),
                1
            );
            newer_id = Some(id);
        }
    }
    (snapshot_state, snapshot_source, newer_id.unwrap())
}

pub fn install_empty_anchor(
    paper_state: &pe_paper_state::PaperStateDb,
    wallet: pe_core_types::WalletAddress,
    cutoff_unix: i64,
) {
    if !paper_state.position_anchors(&wallet).unwrap().is_empty()
        || paper_state
            .leader_positions()
            .unwrap()
            .iter()
            .any(|position| position.wallet == wallet)
    {
        return;
    }
    paper_state.set_cursor(&wallet, cutoff_unix).unwrap();
    paper_state
        .install_anchors(&[pe_paper_state::AnchorInstallRecord {
            repaired_history: Vec::new(),
            expected_fence: None,
            history_status: None,
            wallet,
            balances: Vec::new(),
            activity_cutoff_unix: cutoff_unix,
            anchored_at_unix: cutoff_unix,
            ledger_hash_after: "scenario-empty".to_owned(),
            positions_proof_hash: "scenario-positions".to_owned(),
            activity_bounds_json: "[]".to_owned(),
            source_log_generation: "scenario".to_owned(),
            proof_json: "{}".to_owned(),
            recorded_at_unix: cutoff_unix,
        }])
        .unwrap();
}

pub fn install_full_history_anchor(
    paper_state: &pe_paper_state::PaperStateDb,
    wallet: pe_core_types::WalletAddress,
    cutoff_unix: i64,
) {
    if !paper_state.position_anchors(&wallet).unwrap().is_empty()
        || paper_state
            .leader_positions()
            .unwrap()
            .iter()
            .any(|position| position.wallet == wallet)
    {
        return;
    }
    paper_state.set_cursor(&wallet, cutoff_unix).unwrap();
    let walks = [cutoff_unix; 3].map(|end| {
        serde_json::json!({"fixed_end": end, "pages": [
            {"offset": 0, "bounds": {"start": 0, "end": end}}
        ]})
    });
    paper_state
        .install_anchors(&[pe_paper_state::AnchorInstallRecord {
            repaired_history: Vec::new(),
            expected_fence: None,
            history_status: None,
            wallet,
            balances: Vec::new(),
            activity_cutoff_unix: cutoff_unix,
            anchored_at_unix: cutoff_unix,
            ledger_hash_after: "scenario-empty".to_owned(),
            positions_proof_hash: "scenario-positions".to_owned(),
            activity_bounds_json: "[]".to_owned(),
            source_log_generation: "scenario".to_owned(),
            proof_json: serde_json::json!({"activity_walks": walks}).to_string(),
            recorded_at_unix: cutoff_unix,
        }])
        .unwrap();
}

pub(crate) fn activity_body(trade: &IncomingTrade) -> Vec<u8> {
    let side = match trade.side {
        Side::Buy => "BUY",
        Side::Sell => "SELL",
    };
    serde_json::to_vec(&serde_json::json!([{
        "proxyWallet": trade.wallet.to_string(),
        "timestamp": trade.observed_at.unix_timestamp(),
        "conditionId": trade.market_id.to_string(),
        "type": "TRADE",
        "size": trade.contracts.to_decimal().to_string(),
        "usdcSize": trade.contracts.to_decimal().checked_mul(trade.price.0).unwrap().to_string(),
        "transactionHash": trade.transaction_hash.clone().unwrap_or_else(|| trade.source_trade_id.0.clone()),
        "price": trade.price.0.to_string(),
        "asset": format!("{}-{}", trade.market_id, trade.outcome_id.0),
        "side": side,
        "outcomeIndex": trade.outcome_id.0,
        "outcome": if trade.outcome_id.0 == 0 { "Yes" } else { "No" },
        "isCombo": false,
    }]))
    .unwrap()
}

fn activity_context(trade: &IncomingTrade) -> ActivityParseContext {
    ActivityParseContext {
        source_id: SourceId("scenario.activity".to_owned()),
        observed_at: SourceTimestamp(trade.observed_at),
        received_at: ReceivedAt(trade.received_at),
        transport: ActivityTransport::Rest,
    }
}

pub fn bucket_source_trade_id(trade: &IncomingTrade) -> pe_core_types::SourceTradeId {
    parse_activity_response(
        &activity_body(trade),
        trade.wallet,
        &activity_context(trade),
    )
    .unwrap()
    .aggregates()
    .unwrap()[0]
        .group_id
        .key()
        .clone()
}

pub async fn send_trade_bucket(control: &mpsc::Sender<OrchestratorControl>, trade: IncomingTrade) {
    send_trade_bucket_with_config(
        control,
        trade,
        RuntimeConfig::from_service_config(&ServiceConfig::default()),
    )
    .await;
}

pub async fn send_trade_bucket_with_config(
    control: &mpsc::Sender<OrchestratorControl>,
    trade: IncomingTrade,
    applied_configuration: RuntimeConfig,
) {
    let body = activity_body(&trade);
    let read = producer_shaped_read_v1(
        trade.wallet,
        &body,
        trade.observed_at.unix_timestamp(),
        trade.received_at.unix_timestamp(),
        scenario_receipt(2),
    );
    let observation_provenance = read
        .aggregates
        .iter()
        .map(|aggregate| (aggregate.group_id.key().clone(), trade.provenance))
        .collect();
    let observed_source_receipts = if trade.provenance == TradeProvenance::ActivityWs {
        read.aggregates
            .iter()
            .map(|aggregate| (aggregate.group_id.key().clone(), scenario_receipt(1)))
            .collect()
    } else {
        HashMap::new()
    };
    let mut context = read_context(
        &read,
        scenario_receipt(read.page.receipt.sequence.0 + 1),
        trade.received_at.unix_timestamp(),
    );
    context.applied_configuration = applied_configuration;
    context.observation_provenance = observation_provenance;
    context.observed_source_receipts = observed_source_receipts;
    let (committed, acknowledged) = oneshot::channel();
    control
        .send(OrchestratorControl::CommitActivityBucket {
            aggregates: read.aggregates.into(),
            context: Arc::new(context),
            committed,
        })
        .await
        .unwrap();
    acknowledged.await.unwrap().unwrap();
}

/// Standard admitted-entry context, with receipt identity supplied by the caller's log.
pub fn read_context(
    read: &ProducerShapedRead,
    commitment: AppendReceipt,
    recorded_at_unix: i64,
) -> BucketDecisionContext {
    BucketDecisionContext {
        verified_read: None,
        applied_configuration: RuntimeConfig::from_service_config(&ServiceConfig::default()),
        decision_inputs_json: read.decision_inputs_json.clone(),
        page_occurrences: vec![read.page.clone()],
        read_commitment: Some(if read.commitment_version == 2 {
            pe_service::bucket_commit::ActivityReadCommitmentReceipt::BindingsV2(commitment)
        } else {
            pe_service::bucket_commit::ActivityReadCommitmentReceipt::LegacyV1(commitment)
        }),
        observed_source_receipts: HashMap::new(),
        reconstruction_quality: ReconstructionQuality::new(100).unwrap(),
        signal_config: SignalConfig::default(),
        copy_eligible: true,
        bracket_commit: false,
        recorded_at_unix,
        observation_provenance: HashMap::new(),
        no_copy_dispositions: HashMap::new(),
        identity_overrides: HashMap::new(),
        scope_tokens: HashMap::new(),
        identity_unresolved: Default::default(),
        restamp_twins: Default::default(),
        history_status: None,
    }
}

/// Production continuation owner with deterministic clocks and an admission sentinel.
/// A consumed sentinel counts an admission read; the DB and paper log count downstream effects.
pub fn continuation_orchestrator(
    paper: Arc<pe_paper_state::PaperStateDb>,
    paper_path: &std::path::Path,
    wallet: WalletAddress,
    control_rx: mpsc::Receiver<OrchestratorControl>,
    hooks: Arc<pe_service::orchestrator::ScenarioHooks>,
) -> pe_service::orchestrator::Orchestrator<
    pe_source_polymarket_public::FixtureFetcher,
    pe_service::clob_book::FixtureClobBookFetcher,
> {
    continuation_orchestrator_with_authority(paper, paper_path, wallet, control_rx, hooks, None)
}

pub fn continuation_orchestrator_with_authority(
    paper: Arc<pe_paper_state::PaperStateDb>,
    paper_path: &std::path::Path,
    wallet: WalletAddress,
    control_rx: mpsc::Receiver<OrchestratorControl>,
    hooks: Arc<pe_service::orchestrator::ScenarioHooks>,
    authority: Option<pe_service::supabase_state::SupabaseStateClient>,
) -> pe_service::orchestrator::Orchestrator<
    pe_source_polymarket_public::FixtureFetcher,
    pe_service::clob_book::FixtureClobBookFetcher,
> {
    continuation_orchestrator_with_market_evidence(
        paper,
        paper_path,
        wallet,
        control_rx,
        hooks,
        authority,
        pe_service::mid_price_cache::MidPriceCache::with_fetcher(
            pe_source_polymarket_public::FixtureFetcher::new(HashMap::new()),
            "https://scenario.test".to_owned(),
        ),
        HashMap::new(),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn continuation_orchestrator_with_market_evidence<
    F: pe_source_polymarket_public::PageFetcher + Send + Sync,
>(
    paper: Arc<pe_paper_state::PaperStateDb>,
    paper_path: &std::path::Path,
    wallet: WalletAddress,
    control_rx: mpsc::Receiver<OrchestratorControl>,
    hooks: Arc<pe_service::orchestrator::ScenarioHooks>,
    authority: Option<pe_service::supabase_state::SupabaseStateClient>,
    mids: pe_service::mid_price_cache::MidPriceCache<F>,
    books: HashMap<String, pe_service::clob_book::OrderBook>,
) -> pe_service::orchestrator::Orchestrator<F, pe_service::clob_book::FixtureClobBookFetcher> {
    use pe_core_types::{BasisPoints, SourceTimestamp};
    use pe_service::orchestrator::{Orchestrator, OrchestratorConfig};
    use pe_trader_index::{Watchlist, WatchlistEntry, WatchlistTier};
    let runtime = RuntimeConfig::from_service_config(&ServiceConfig::default());
    let ledger = pe_service::paper_recovery::build_leader_ledger(&paper).unwrap();
    let mut orchestrator = Orchestrator::new(
        pe_service::live_watchlist::LiveWatchlist::new(Watchlist {
            entries: vec![WatchlistEntry {
                wallet,
                tier: WatchlistTier::Active,
                leader_score_bps: BasisPoints(100),
                lcb_5pct_bps: BasisPoints(100),
                win_rate_bps: BasisPoints(7_000),
                closed_trades_in_window: 1,
                reconstruction_quality: ReconstructionQuality::new(100).unwrap(),
            }],
            snapshot_at: SourceTimestamp(time::OffsetDateTime::UNIX_EPOCH),
            active_count: 1,
            incubator_count: 0,
        }),
        OrchestratorConfig {
            activity_ws_enabled: false,
            copy_latency_budget_secs: 2,
            watchlist_writer_lock: None,
            bankroll: rust_decimal::Decimal::from(10_000u32),
            mode: pe_strategy_winner_follow::ExecutionMode::Paper,
            signal_config: SignalConfig::default(),
            max_resolution_horizon_secs: 0,
            min_resolution_horizon_secs: 0,
            max_fill_price: rust_decimal::Decimal::ZERO,
            min_fill_price: rust_decimal::Decimal::ZERO,
            price_impact_cap_bps: 100,
            entry_gate_config: pe_service::entry_gate::CopyEntryGateConfig,
            runtime_config: None,
            live_accounts: None,
            live_journal: None,
        },
        pe_strategy_winner_follow::WinnerFollowStrategy::new(runtime.winner_follow_config()),
        pe_service::paper_recovery::PaperLog::open(paper_path).unwrap(),
        paper,
        ledger,
        pe_service::health::new_shared_health(false),
        mids,
        control_rx,
        None,
        None,
        authority,
        Arc::new(pe_service::clob_book::FixtureClobBookFetcher::new(books)),
    )
    .unwrap();
    orchestrator.set_scenario_hooks(hooks);
    orchestrator
}

pub fn continuation_hooks(epoch: i64) -> Arc<pe_service::orchestrator::ScenarioHooks> {
    use pe_core_types::{PolymarketConditionId, PolymarketTokenId, ShareAmount};
    use pe_execution_core::{AdmissionReceipts, LiveAdmissionArtifact};
    use pe_resolver_card::{
        VENUE_SETTLEMENT_SCHEMA_VERSION, VenueResolutionStatus, VenueSettlementRecord,
    };
    use pe_source_polymarket_public::LiveMarketEvidence;
    use pe_venue_polymarket::CompactFeeSchedule;
    let hooks = Arc::new(pe_service::orchestrator::ScenarioHooks::default());
    hooks.age_clock.lock().unwrap().extend(std::iter::repeat_n(
        time::OffsetDateTime::from_unix_timestamp(epoch).unwrap(),
        32,
    ));
    hooks
        .financial_clock_unix
        .store(epoch, std::sync::atomic::Ordering::SeqCst);
    hooks
        .admission_artifacts
        .lock()
        .unwrap()
        .push_back(LiveAdmissionArtifact {
            market: LiveMarketEvidence {
                condition_id: PolymarketConditionId("scenario-admission-sentinel".to_owned()),
                ordered_outcome_token_ids: [
                    PolymarketTokenId("sentinel-0".to_owned()),
                    PolymarketTokenId("sentinel-1".to_owned()),
                ],
                neg_risk: false,
                buy_route: None,
                live_ordered_outcomes: None,
                neg_risk_market_id: None,
                series_recurrence: Some("15m".to_owned()),
                series_slug: Some("btc-up-or-down-15m".to_owned()),
                minimum_tick_size: Price::new(rust_decimal_macros::dec!(0.01)).unwrap(),
                minimum_order_size: ShareAmount::from_whole(1).unwrap(),
                scheduled_end_unix: None,
                observed_at_unix: epoch,
                schema_version: pe_source_polymarket_public::LIVE_MARKET_SCHEMA_VERSION,
                parser_version: pe_source_polymarket_public::LIVE_MARKET_PARSER_VERSION,
                freshness_window_secs: 60,
            },
            settlement: VenueSettlementRecord {
                schema_version: VENUE_SETTLEMENT_SCHEMA_VERSION,
                condition_id: PolymarketConditionId("scenario-admission-sentinel".to_owned()),
                status: VenueResolutionStatus::Unresolved,
                raw_evidence_hash: "scenario".to_owned(),
                source_timestamp_unix: None,
                observed_at_unix: epoch,
                parser_version: 1,
                freshness_window_secs: 60,
            },
            fee_schedule: CompactFeeSchedule::Zero,
            receipts: AdmissionReceipts {
                gamma: scenario_receipt(1),
                clob_long: scenario_receipt(1),
                clob_compact: scenario_receipt(1),
            },
        });
    hooks
}

pub fn assert_no_continuation_side_effects(
    paper: &pe_paper_state::PaperStateDb,
    state_path: &std::path::Path,
    paper_path: &std::path::Path,
    hooks: &pe_service::orchestrator::ScenarioHooks,
) {
    assert_eq!(
        hooks.admission_artifacts.lock().unwrap().len(),
        1,
        "zero admission reads"
    );
    let connection = rusqlite::Connection::open(state_path).unwrap();
    let seeds: u64 = connection
        .query_row("SELECT COUNT(*) FROM dispatch_seeds", [], |row| row.get(0))
        .unwrap();
    assert_eq!(seeds, 0, "zero dispatch seeds, including terminal seeds");
    assert_eq!(
        paper.financial_last_prepared_seq().unwrap(),
        None,
        "zero prepares"
    );
    assert_eq!(paper.fills_count().unwrap(), 0, "zero paper orders/fills");
    let records = pe_service::paper_recovery::scan_paper_log(paper_path).unwrap();
    assert_eq!(records.len(), 0, "zero Prepared/Final/order records");
}

/// Seal a source-census fixture through the public qualification entry point. The fixture owns
/// no membership or financial mutation; callers assert the exact source-verification outcome.
pub async fn qualify_source_census(
    directory: &std::path::Path,
    source_log: &std::path::Path,
    paper_state: &std::path::Path,
    now_unix: i64,
) -> pe_service::qualification::QualificationReport {
    use pe_event_log::Scanner;
    use pe_service::paper_recovery::{
        PAPER_LOG_SCHEMA_VERSION, PaperLogRecord, QualificationSealed, QualificationStarted,
        SealReason, TailBinding,
    };
    std::fs::create_dir_all(directory).unwrap();
    let paper_log = directory.join("paper.log");
    let live_journal = directory.join("live.log");
    let mut writer = Writer::open(&paper_log).unwrap();
    drop(pe_execution_core::LiveJournal::open(&live_journal).unwrap());
    let empty = TailBinding::from(&Scanner::verify(&paper_log).unwrap());
    // Exact empty membership manifest and binding field order owned by MembershipProofBinding.
    let manifest = r#"{"membership":[],"proofs":[]}"#;
    let proof_hash = blake3::hash(manifest.as_bytes()).to_hex().to_string();
    let start = QualificationStarted {
        starting_bankroll: pe_core_types::CollateralAmount::ZERO,
        paper_prefix: empty.clone(),
        source_prefix: empty.clone(),
        live_prefix: empty.clone(),
        artifact_blake3: "scenario".to_owned(),
        static_config_hash: "scenario".to_owned(),
        hot_config_hash: "scenario".to_owned(),
        generation: "scenario".to_owned(),
        activation_id: "scenario".to_owned(),
        ranking_batch_id: 1,
        membership: Vec::new(),
        membership_proofs_hash: format!(
            r#"{{"version":1,"proof_hash":"{proof_hash}","manifest":{manifest}}}"#
        ),
        schema_version: PAPER_LOG_SCHEMA_VERSION,
        parser_version: 1,
        financial_semantic_version: pe_service::paper_recovery::FINANCIAL_SEMANTIC_VERSION,
    };
    let envelope = |record: PaperLogRecord| {
        let timestamp = time::OffsetDateTime::from_unix_timestamp(now_unix).unwrap();
        EnvelopeIn {
            source_id: SourceId("pe-service.qualification".to_owned()),
            schema_version: PAPER_LOG_SCHEMA_VERSION,
            parser_version: 1,
            observed_at: SourceTimestamp(timestamp),
            received_at: ReceivedAt(timestamp),
            content_type: ContentType::Json,
            payload: serde_json::to_vec(&record).unwrap(),
        }
    };
    let start_receipt = writer
        .append_synced(envelope(PaperLogRecord::QualificationStarted(Arc::new(
            start,
        ))))
        .unwrap();
    let financial_prefix = TailBinding::from(&Scanner::verify(&paper_log).unwrap());
    let seal = QualificationSealed {
        start_receipt,
        source_prefix: TailBinding::from(&Scanner::verify(source_log).unwrap()),
        financial_prefix,
        live_prefix: empty,
        decision_evidence_digest: blake3::hash(b"[]").to_hex().to_string(),
        sealed_cutoff_unix: now_unix,
        reason: SealReason::Complete,
    };
    let seal_receipt = writer
        .append_synced(envelope(PaperLogRecord::QualificationSealed(Box::new(
            seal,
        ))))
        .unwrap();
    drop(writer);
    let output = directory.join("qualification.json");
    pe_service::qualification::run_qualify(&pe_service::qualification::QualifyOptions {
        paper_log,
        source_log: source_log.to_owned(),
        live_journal: Some(live_journal),
        paper_state: paper_state.to_owned(),
        seal_hash: seal_receipt.this_hash.to_hex().to_string(),
        output: output.clone(),
    })
    .await
    .unwrap();
    serde_json::from_slice(&std::fs::read(output).unwrap()).unwrap()
}

/// Retained generation-four facts in each historical continuation wire encoding.
pub fn legacy_continuation_wire(version: u16) -> serde_json::Value {
    let mut wire: serde_json::Value =
        serde_json::from_str(include_str!("../fixtures/decision_continuation_v4.json")).unwrap();
    wire["version"] = version.into();
    if version < 4 {
        wire.as_object_mut().unwrap().remove("read_commitment");
    }
    if version == 2 {
        wire.as_object_mut().unwrap().remove("page_occurrences");
        wire.as_object_mut()
            .unwrap()
            .remove("observed_source_receipt");
        let config = wire["applied_configuration"].as_object_mut().unwrap();
        assert_eq!(config.remove("era").unwrap(), "legacy17");
        let compatibility = config.remove("legacy_compatibility").unwrap();
        for (key, value) in compatibility.as_object().unwrap() {
            config.insert(key.clone(), value.clone());
        }
    }
    wire
}

/// Install an empty anchor through the bucket owner so qualification can verify its balance hash.
pub fn install_verified_empty_anchor(
    paper: &Arc<pe_paper_state::PaperStateDb>,
    wallet: WalletAddress,
    cutoff: i64,
) {
    paper.set_cursor(&wallet, cutoff).unwrap();
    use pe_service::position_seeder::{
        AnchorExpectation, AnchorInstall, AnchorProof, ledger_capture,
    };
    let mut engine = pe_service::bucket_commit::BucketCommitEngine::load(
        paper.clone(),
        pe_service::paper_recovery::build_leader_ledger(paper).unwrap(),
    )
    .unwrap();
    let captured = ledger_capture(engine.ledger(), paper, wallet).unwrap();
    engine
        .install_anchors(&[AnchorInstall {
            newest_activity_unix: None,
            fresh_history: Vec::new(),
            expected_fence: None,
            wallet,
            balances: Vec::new(),
            cutoff,
            proof: AnchorProof {
                positions_proof_hash: "scenario-positions".to_owned(),
                activity_bounds_json: "[]".to_owned(),
                source_log_generation: "scenario".to_owned(),
                document: "{}".to_owned(),
                recorded_at_unix: cutoff,
            },
            expected: AnchorExpectation {
                ledger_hash: captured.hash,
                cursor: captured.cursor,
                anchor_seq: captured.anchor_seq,
                coverage_generation: captured.coverage_generation,
            },
            history_status: None,
        }])
        .unwrap();
}

// Explicit response barriers shared by the poller and deployed-flow scenarios.
pub struct RequestedPage {
    pub url: String,
    pub respond: PageResponse,
}

pub struct PageResponse(oneshot::Sender<Result<Vec<u8>, SourceError>>);

impl PageResponse {
    pub fn send(self, payload: Vec<u8>) -> Result<(), Result<Vec<u8>, SourceError>> {
        self.0.send(Ok(payload))
    }

    pub fn rate_limited(self) {
        self.0
            .send(Err(SourceError::RateLimited {
                retry_after_secs: 1,
            }))
            .unwrap();
    }

    pub fn fail(self) {
        self.0
            .send(Err(SourceError::Transient {
                message: "injected retryable read failure".to_owned(),
            }))
            .unwrap();
    }
}

pub struct GatedFetcher {
    pub requests: mpsc::Sender<RequestedPage>,
}

impl ReconciliationFetcher for GatedFetcher {
    fn fetch<'a>(
        &'a self,
        url: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SourceError>> + Send + 'a>> {
        Box::pin(async move {
            let (respond, response) = oneshot::channel();
            self.requests
                .send(RequestedPage {
                    url: url.to_owned(),
                    respond: PageResponse(respond),
                })
                .await
                .map_err(|_| SourceError::Fatal {
                    message: "request barrier closed".to_owned(),
                })?;
            response
                .await
                .map_err(|_| SourceError::Fatal {
                    message: "response barrier closed".to_owned(),
                })?
                .map(|raw| data_api_v2::fixture_page(url, raw))
        })
    }
}

// The cold portfolio-price barrier used by the final paper freshness scenarios.
#[derive(Default)]
pub struct PriceGate {
    pub blocked: AtomicBool,
    pub market: Mutex<Option<String>>,
    pub started: Notify,
    pub release: Notify,
}
#[derive(Clone)]
pub struct Prices {
    pub gate: Arc<PriceGate>,
    pub markets: Arc<Mutex<HashMap<String, Value>>>,
}
impl PageFetcher for Prices {
    async fn fetch_page(&self, url: &str) -> Result<Vec<u8>, SourceError> {
        if self
            .gate
            .market
            .lock()
            .unwrap()
            .as_ref()
            .is_some_and(|market| url.contains(&format!("condition_ids={market}")))
            && self.gate.blocked.swap(false, Ordering::SeqCst)
        {
            self.gate.started.notify_one();
            self.gate.release.notified().await;
        }
        let markets = self.markets.lock().unwrap();
        let rows = url
            .split(['?', '&'])
            .filter_map(|part| part.strip_prefix("condition_ids="))
            .filter_map(|condition| markets.get(condition).cloned())
            .collect::<Vec<_>>();
        Ok(serde_json::to_vec(&rows).unwrap())
    }
}
pub struct Page(pub Vec<u8>);
impl ReconciliationFetcher for Page {
    fn fetch<'a>(
        &'a self,
        url: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SourceError>> + Send + 'a>> {
        Box::pin(async move { Ok(data_api_v2::fixture_page(url, self.0.clone())) })
    }
}

// Audited Prepared-fill economics shared by the authority crash matrix and the post-Start boot
// scenario.
use pe_core_types::{
    BasisPoints, CollateralAmount, KellyFraction, PolymarketConditionId, PolymarketTokenId,
    Probability, ShareAmount,
};
use pe_execution_core::{
    AdmissionReceipts, BalanceAudit, ECONOMIC_PREPARED_VERSION, EconomicPrepared, FeeAudit,
    LadderAskAudit, LadderPlanAudit, LiveAdmissionArtifactAudit, LiveMarketEvidenceAudit,
    MarketSelection, ObservationEvidence, RiskAudit, RiskDecisionAudit, SizingAudit,
    SizingModeAudit,
};
use pe_resolver_card::{
    VENUE_SETTLEMENT_SCHEMA_VERSION, VenueResolutionStatus, VenueSettlementRecord,
};
use pe_risk_engine::RiskSnapshot;
use pe_venue_polymarket::CompactFeeSchedule;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;

/// A receipt whose hash is one repeated byte, for audit receipts whose content is never re-derived.
pub fn hashed_receipt(sequence: u64, byte: u8) -> AppendReceipt {
    AppendReceipt {
        sequence: EventSeq(sequence),
        this_hash: blake3::Hash::from_bytes([byte; 32]),
    }
}

/// One fully audited Prepared fill: BUY two shares at 0.50, principal 1, zero fee, so applying it
/// debits exactly 1 from the Start cash. `financial_prefix` is the Start receipt the risk audit
/// binds to.
pub fn economic_prepared(
    source_receipt: AppendReceipt,
    financial_prefix: AppendReceipt,
) -> EconomicPrepared {
    let price = Price::new(dec!(0.5)).unwrap();
    let shares = ShareAmount::from_whole(2).unwrap();
    let principal = CollateralAmount::from_decimal_exact(dec!(1)).unwrap();
    EconomicPrepared {
        version: ECONOMIC_PREPARED_VERSION,
        market: MarketSelection {
            condition_id: PolymarketConditionId("condition".to_owned()),
            outcome_index: 0,
            token_id: PolymarketTokenId("token-0".to_owned()),
            side: Side::Buy,
            market_id: "condition".to_owned(),
        },
        admission: LiveAdmissionArtifactAudit {
            market: LiveMarketEvidenceAudit {
                condition_id: PolymarketConditionId("condition".to_owned()),
                ordered_outcome_token_ids: [
                    PolymarketTokenId("token-0".to_owned()),
                    PolymarketTokenId("token-1".to_owned()),
                ],
                neg_risk: false,
                minimum_tick_size: Price::new(dec!(0.01)).unwrap(),
                minimum_order_size: shares,
                observed_at_unix: 1_800_000_000,
                schema_version: 1,
                parser_version: 1,
                freshness_window_secs: 60,
            },
            settlement: VenueSettlementRecord {
                schema_version: VENUE_SETTLEMENT_SCHEMA_VERSION,
                condition_id: PolymarketConditionId("condition".to_owned()),
                status: VenueResolutionStatus::Unresolved,
                raw_evidence_hash: "settlement".to_owned(),
                source_timestamp_unix: Some(1_800_000_000),
                observed_at_unix: 1_800_000_000,
                parser_version: 1,
                freshness_window_secs: 60,
            },
            fee_schedule: CompactFeeSchedule::Zero,
            scheduled_end_unix: Some(1_800_003_600),
            receipts: AdmissionReceipts {
                gamma: hashed_receipt(1, 1),
                clob_long: hashed_receipt(2, 2),
                clob_compact: hashed_receipt(3, 3),
            },
        },
        ladder: LadderPlanAudit {
            used_asks: vec![LadderAskAudit { price, shares }],
            best_ask: price,
            limit_price: price,
            minimum_shares: shares,
            principal,
        },
        book_receipt: hashed_receipt(4, 4),
        observation: Some(ObservationEvidence {
            source_receipt,
            complete_bound_receipt: source_receipt,
            observed_unix_ms: 1_700_000_000_000,
            provenance: "scenario_rest".to_owned(),
        }),
        sizing: SizingAudit {
            mode: SizingModeAudit::Kelly {
                fraction: KellyFraction::new(dec!(0.25)).unwrap(),
                probability: Probability::new(dec!(0.6)).unwrap(),
            },
            budget: principal,
            principal,
            minimum_shares: shares,
            expected_shares: shares,
            expected_vwap: price,
            all_in_price: price,
            slippage_rate: Decimal::ZERO,
        },
        fee: FeeAudit {
            schedule: CompactFeeSchedule::Zero,
            expected_fee: CollateralAmount::ZERO,
            reserve: CollateralAmount::ZERO,
        },
        risk: RiskAudit {
            financial_prefix,
            snapshot: RiskSnapshot {
                leader_exposure_bps: BasisPoints::ZERO,
                market_exposure_bps: BasisPoints::ZERO,
                family_exposure_bps: BasisPoints::ZERO,
                total_copy_exposure_bps: BasisPoints::ZERO,
                intraday_pnl_bps: BasisPoints::ZERO,
                rolling_7d_pnl_bps: BasisPoints::ZERO,
                absolute_pnl_bps: BasisPoints::ZERO,
                copy_latency_kill_switch_active: false,
                proposed_trade_bps: BasisPoints(1_000),
                per_trade_cap_bps: 1_000,
                drawdown_policy: pe_risk_engine::DrawdownPolicy::Stops,
                concentration_caps: None,
            },
            decision: RiskDecisionAudit::Approved,
            price_receipts: Vec::new(),
            evaluated_at_unix_ms: 1_800_000_000_000,
        },
        balance: BalanceAudit {
            cash_before: CollateralAmount::from_decimal_exact(dec!(10)).unwrap(),
            worst_case_debit: principal,
            price_impact_cap_bps: 100,
            chase_ceiling: price,
            band_floor: Price::ZERO,
            band_ceiling_exclusive: Price::ONE,
        },
        applied_configuration_hash: "config".to_owned(),
    }
}

/// Drain both pipes concurrently and kill/reap a command that exceeds its completion bound.
pub async fn bounded_command_output(mut command: std::process::Command) -> std::process::Output {
    fn read_pipe(mut pipe: impl std::io::Read) -> Vec<u8> {
        let mut bytes = Vec::new();
        pipe.read_to_end(&mut bytes).unwrap();
        bytes
    }
    command
        .stdout(std::process::Stdio::piped())
        .stderr(std::process::Stdio::piped());
    let mut child = command.spawn().unwrap();
    let stdout = child.stdout.take().unwrap();
    let stderr = child.stderr.take().unwrap();
    let mut stdout = tokio::task::spawn_blocking(move || read_pipe(stdout));
    let mut stderr = tokio::task::spawn_blocking(move || read_pipe(stderr));
    // EOF signals process completion. A regression that starts serving must fail within a
    // bound, killing and reaping this child rather than leaving the test waiting for shutdown.
    let completed = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        tokio::join!(&mut stdout, &mut stderr)
    })
    .await;
    let timed_out = completed.is_err();
    let (stdout, stderr) = match completed {
        Ok(output) => output,
        Err(_) => {
            child.kill().unwrap();
            tokio::join!(stdout, stderr)
        }
    };
    let output = std::process::Output {
        status: tokio::task::spawn_blocking(move || child.wait().unwrap())
            .await
            .unwrap(),
        stdout: stdout.unwrap(),
        stderr: stderr.unwrap(),
    };
    assert!(
        !timed_out,
        "command exceeded its completion bound: {output:?}"
    );
    output
}

/// Historical/current terminal rehashing belongs to synthetic fixtures only.
pub fn terminal_evidence(
    body: pe_service::decision_replay::DecisionPostBoundaryEvidenceBody,
) -> Result<pe_service::decision_replay::DecisionPostBoundaryEvidence, serde_json::Error> {
    let financial_semantic_version = pe_service::paper_recovery::FINANCIAL_SEMANTIC_VERSION;
    let document_blake3 = blake3::hash(&serde_json::to_vec(&(financial_semantic_version, &body))?)
        .to_hex()
        .to_string();
    Ok(pe_service::decision_replay::DecisionPostBoundaryEvidence {
        body,
        financial_semantic_version,
        document_blake3,
    })
}

pub fn retention_controls(
    paper: pe_service::paper_recovery::PaperLog,
    state: Arc<pe_paper_state::PaperStateDb>,
    index: pe_service::risk_inputs::SourceReceiptIndex,
) -> (
    pe_service::live_watchlist::LiveWatchlist,
    pe_service::watchlist_admission::AdmissionPreparer,
    mpsc::Sender<OrchestratorControl>,
    tokio::task::JoinHandle<()>,
) {
    retention_controls_at(paper, state, index, None, None)
}

pub fn retention_controls_at(
    paper: pe_service::paper_recovery::PaperLog,
    state: Arc<pe_paper_state::PaperStateDb>,
    index: pe_service::risk_inputs::SourceReceiptIndex,
    terminal_at: Option<time::OffsetDateTime>,
    hooks: Option<Arc<pe_service::orchestrator::ScenarioHooks>>,
) -> (
    pe_service::live_watchlist::LiveWatchlist,
    pe_service::watchlist_admission::AdmissionPreparer,
    mpsc::Sender<OrchestratorControl>,
    tokio::task::JoinHandle<()>,
) {
    let (tx, rx) = mpsc::channel(4);
    let live = pe_service::live_watchlist::LiveWatchlist::new(pe_trader_index::Watchlist {
        entries: Vec::new(),
        snapshot_at: SourceTimestamp(time::OffsetDateTime::UNIX_EPOCH),
        active_count: 0,
        incubator_count: 0,
    });
    let preparer =
        pe_service::watchlist_admission::AdmissionPreparer::new(tx.clone(), state.clone());
    let mut orchestrator = pe_service::orchestrator::Orchestrator::new(
        live.clone(),
        pe_service::orchestrator::OrchestratorConfig {
            bankroll: rust_decimal::Decimal::ZERO,
            mode: pe_strategy_winner_follow::ExecutionMode::Paper,
            signal_config: Default::default(),
            max_resolution_horizon_secs: 0,
            min_resolution_horizon_secs: 0,
            max_fill_price: rust_decimal::Decimal::ZERO,
            min_fill_price: rust_decimal::Decimal::ZERO,
            price_impact_cap_bps: 100,
            entry_gate_config: pe_service::entry_gate::CopyEntryGateConfig,
            runtime_config: None,
            live_accounts: None,
            live_journal: None,
            activity_ws_enabled: false,
            copy_latency_budget_secs: 120,
            watchlist_writer_lock: None,
        },
        pe_strategy_winner_follow::WinnerFollowStrategy::new(Default::default()),
        paper.clone(),
        state.clone(),
        pe_service::paper_recovery::build_leader_ledger(&state).unwrap(),
        pe_service::health::new_shared_health(false),
        pe_service::mid_price_cache::MidPriceCache::with_fetcher(
            pe_source_polymarket_public::FixtureFetcher::new(std::collections::HashMap::new()),
            String::new(),
        ),
        rx,
        None,
        None,
        None,
        Arc::new(pe_service::clob_book::FixtureClobBookFetcher::new(
            std::collections::HashMap::new(),
        )),
    )
    .unwrap()
    .with_source_receipt_index(index.clone());
    if let Some(hooks) = hooks {
        orchestrator.set_scenario_hooks(hooks);
    }
    let control = tokio::spawn(async move {
        let run = orchestrator.run(std::future::pending::<()>());
        if let Some(at) = terminal_at {
            pe_service::orchestrator::SCENARIO_TERMINAL_CLOCK
                .scope(at, run)
                .await;
        } else {
            run.await;
        }
    });
    (live, preparer, tx, control)
}

#[derive(Clone, Default)]
pub struct RetentionLogs(Arc<std::sync::Mutex<Vec<u8>>>);

struct TokioClock(tokio::time::Instant);

impl tracing_subscriber::fmt::time::FormatTime for TokioClock {
    fn format_time(
        &self,
        writer: &mut tracing_subscriber::fmt::format::Writer<'_>,
    ) -> std::fmt::Result {
        write!(writer, "{}", self.0.elapsed().as_micros())
    }
}

impl std::io::Write for RetentionLogs {
    fn write(&mut self, bytes: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl<'a> tracing_subscriber::fmt::MakeWriter<'a> for RetentionLogs {
    type Writer = Self;

    fn make_writer(&'a self) -> Self::Writer {
        self.clone()
    }
}

impl RetentionLogs {
    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }

    pub fn subscriber(&self) -> impl tracing::Subscriber + Send + Sync + 'static {
        tracing_subscriber::fmt()
            .json()
            .flatten_event(true)
            .without_time()
            .with_writer(self.clone())
            .finish()
    }

    /// As [`Self::subscriber`], stamping each event with microseconds of Tokio time since `start`.
    /// With paused time only sleeps advance that clock, so event gaps are exactly the pauses between them.
    pub fn subscriber_on_tokio_clock(
        &self,
        start: tokio::time::Instant,
    ) -> impl tracing::Subscriber + Send + Sync + 'static {
        tracing_subscriber::fmt()
            .json()
            .flatten_event(true)
            .with_timer(TokioClock(start))
            .with_writer(self.clone())
            .finish()
    }

    pub fn last_run(&self) -> serde_json::Value {
        self.text()
            .lines()
            .map(|line| serde_json::from_str::<serde_json::Value>(line).unwrap())
            .rfind(|event| event["message"] == "source retention")
            .unwrap()
    }
}

/// One terminal anomaly-aware page, retaining the producer's ordinary commitment contract.
pub fn producer_shaped_anomaly_read(
    wallet: WalletAddress,
    payload: &[u8],
    fixed_end: i64,
    received_unix: i64,
    page_receipt: AppendReceipt,
) -> (
    ProducerShapedRead,
    Vec<pe_source_polymarket_public::ActivityRowAnomaly>,
) {
    let received_at = ReceivedAt(time::OffsetDateTime::from_unix_timestamp(received_unix).unwrap());
    let parsed = pe_source_polymarket_public::parse_activity_response_with_acceptance(
        payload,
        wallet,
        &ActivityParseContext {
            source_id: SourceId(pe_service::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
            observed_at: SourceTimestamp(received_at.0),
            received_at: received_at.clone(),
            transport: ActivityTransport::Rest,
        },
        pe_source_polymarket_public::ActivityRowAcceptance::StrictWithAnomalies,
    )
    .unwrap();
    let request_url = pe_source_polymarket_public::PolymarketEndpoint::UserPositionActivityPage {
        user: wallet.to_string(),
        end: fixed_end,
        start: None,
        offset: 0,
    }
    .url("https://data-api.polymarket.com");
    let raw_hash = blake3::hash(payload).to_hex().to_string();
    let evidence = ReconciliationPageEvidence {
        has_more: None,
        next_cursor: None,
        request_url: request_url.clone(),
        bounds: Some(ActivityRequestBounds {
            start: None,
            end: fixed_end,
        }),
        partition: None,
        offset: 0,
        row_count: u32::try_from(parsed.rows.len() + parsed.anomalies.len()).unwrap(),
        canonical_page_hash: canonical_page_hash(payload).unwrap(),
        raw_page_hash: raw_hash.clone(),
        received_at,
        schema_version: ACTIVITY_SCHEMA_VERSION,
        parser_version: ACTIVITY_PARSER_VERSION,
        anomalies: parsed.anomalies.clone(),
    };
    let page = PageOccurrence {
        request_url,
        raw_hash,
        receipt: page_receipt,
    };
    let commitment_payload = pe_service::bucket_commit::activity_read_commitment_payload_v2(
        wallet,
        fixed_end,
        std::slice::from_ref(&page),
        std::slice::from_ref(&evidence),
        &[],
    )
    .unwrap();
    (
        ProducerShapedRead {
            aggregates: parsed.aggregates().unwrap(),
            decision_inputs_json: serde_json::json!({"fixed_end":fixed_end,"pages":[evidence]})
                .to_string(),
            page,
            commitment_payload,
            commitment_version: 2,
        },
        parsed.anomalies,
    )
}
