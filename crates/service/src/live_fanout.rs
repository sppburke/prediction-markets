//! Strictly sequential ordinary-live dispatch consumer (#508 Decision 10).

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::str::FromStr as _;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use age::x25519::Identity;
use pe_copy_signal_engine::LeaderSignal;
#[cfg(test)]
use pe_core_types::ReconstructionQuality;
use pe_core_types::{
    AccountId, CollateralAmount, MarketId, MarketOutcomeId, OutcomeId, PolymarketBuyRoute,
    PolymarketConditionId, Price, Probability, RawHttpAttempt, ReceivedAt, ShareAmount, Side,
    SourceId, SourceTimestamp, SourceTradeId, TraderId, VenueId, VenueMarketId, WalletAddress,
};
use pe_event_log::{AppendReceipt, ContentType, EnvelopeIn, EventEnvelope};
use pe_execution_core::live_executor::{
    LiveAccountResponseClassification, LiveAdmissionAccountEvidence,
    LiveAdmissionClassificationInput, LiveAdmissionEvaluationError,
    classify_live_account_responses, classify_live_admission, verify_live_admission_evaluation,
};
use pe_execution_core::live_journal::{
    LiveAccountBindingAudit, LiveAdmissionArtifactAudit, LivePositionEvidenceAudit,
    LivePositionPageAudit, PolygonFinalityClassification, SanitizedHttpRequestDescriptor,
    classify_polygon_finality, verify_polygon_finalized, verify_polygon_reconciliation,
};
use pe_execution_core::{
    AdmissionReceipts, CanonicalPositionAudit, CredentialBindingIdentity, EconomicInputs,
    EconomicPrepared, FrozenLiveTarget, LiveAdmissionArtifact, LiveAdmissionRefusal,
    LiveControlMode, LiveExecutor, LiveFillProjectionIdentity, LiveJournal, LiveJournalEvent,
    LiveJournalOrderOutcome, LiveJournalPayload, LiveModeSnapshot, LiveOrderAmbiguityKind,
    LiveOrderIdentity, LiveOrderOutcome, LiveOrderReconciliationAudit, LiveOrderVenue,
    LivePrepareResult, LiveReconciliationSource, LiveRecoveryInventory, LiveVenueReconciledOutcome,
    MarkKind, ObservationEvidence, OrderFillFinalizedAudit, PreparedLiveOrder, PreparedOrderFact,
    RedemptionAttempt, RedemptionAttemptIdentity, RedemptionAttemptState, RedemptionPassInput,
    RiskAudit, RiskDecisionAudit, SizingModeAudit, TerminalAdmissionRecoveryOutcome,
    http_attempt_hashes, prepared_order_fact_matches, redemption_posture, run_redemption_pass,
};
#[cfg(test)]
use pe_execution_core::{recovery_inventory, replay_account};
use pe_kelly_sizer::{KellyInput, size_contracts};
use pe_paper_state::{DispatchSeedRow, DispatchTargetRow, PaperStateDb};
use pe_risk_engine::snapshot::{RiskSnapshot, TradingMode};
use pe_source_core::SourceError;
use pe_source_polymarket_public::{
    ActivityAssetMapping, BinaryPayoutVector, ClobPayoutResolution, ClobPricesHistoryClient,
    FixtureFetcher, GAMMA_MARKETS_PARSER_VERSION, GAMMA_MARKETS_SCHEMA_VERSION,
    GAMMA_MARKETS_SOURCE_ID, LIVE_MARKET_PARSER_VERSION, LIVE_MARKET_SCHEMA_VERSION,
    PositionClassification, ReconciliationFetcher, corroborate_clob_version,
    fetch_complete_positions, fetch_complete_positions_v2, live_gamma_route,
    parse_activity_trade_observation, parse_clob_market, validate_live_market,
    validate_live_protocol_market, validate_paper_market,
};
use pe_strategy_winner_follow::{
    ExecutionMode, SizingMode, WinnerFollowError, WinnerFollowStrategy,
};
#[cfg(test)]
use pe_venue_polymarket::plan_sized_buy;
use pe_venue_polymarket::{
    BuySizing, CustodyKind, LadderError, MatchedReceipt, ReceiptError, RedemptionTransport,
    RelayerApiKeyCredentials, RelayerPollPolicy, build_redemption_call, canonical_block_matches,
    parse_chain_id_response, parse_compact_market, parse_finalized_block_response,
    parse_receipt_response, plan_sized_buy_for_route, sign_deposit_wallet_redemption,
};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;
use tracing::{error, info, warn};

use crate::activity_ingest::SourceLogHandle;
#[cfg(test)]
use crate::bucket_commit::PageOccurrence;
use crate::bucket_commit::{CompleteActivityPage, DecisionContinuationV3};
use crate::clob_book::{
    CLOB_BOOK_PARSER_VERSION, CLOB_BOOK_SCHEMA_VERSION, CLOB_BOOK_SOURCE_ID, ReqwestClobBookFetcher,
};
use crate::live_accounts::{AccountContext, LiveAccounts};
use crate::live_credentials::{
    CredentialBinding, CredentialError, LiveAccountCredentials, decrypt_bundle,
};
use crate::live_mode::CheckOutcome;
use crate::live_projections::{
    LiveAccountStateRow, LiveFillRow, LivePositionRow, LiveProjectionWriter,
};
use crate::live_venue_adapter::{
    CLOB_COMPACT_MARKET_SOURCE_ID, CLOB_LONG_MARKET_SOURCE_ID, LIVE_MARKET_FRESHNESS_SECS,
    LiveAdmissionBuilder, LiveRedemptionAdapter, LiveVenueAdapterError, PolygonReceiptReader,
    PolygonReceiptRpc, PolymarketLiveVenue,
};
use crate::live_watchlist::LiveWatchlist;
use crate::mark_prices::HistoricalMarkAdapter;
#[cfg(test)]
use crate::mid_price_cache::{
    GAMMA_PRICE_ATTEMPT_PARSER_VERSION, GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION, GammaPriceAttemptRecord,
};
use crate::mid_price_cache::{
    MidPriceCache, MidPriceObservation, RecordedPriceAttempt, RiskPriceReplayError,
    replay_strict_risk_prices,
};
use crate::orchestrator_control::OrchestratorControl;
use crate::paper_recovery::{
    HaltState, PaperEra, RiskHaltOwner, ScannedPaperFrame, active_risk_halts, paper_era,
};
#[cfg(test)]
use crate::paper_recovery::{PaperLogRecord, scan_paper_log};
use crate::risk_inputs::{
    RiskInputsUnavailable, SourceReceiptIndex, apply_global_risk_halts,
    paper_prefix_at_financial_prefix,
};
use crate::runtime_config::LiveRuntimeConfig;
use crate::supabase_reader::auth_token;
use crate::supervisor::{ShutdownController, ShutdownPhase};

const FANOUT_INTERVAL_SECS: u64 = 2;
const PRUNE_INTERVAL_SECS: i64 = 3_600;
const DISPATCH_RETENTION_SECS: i64 = 30 * 24 * 60 * 60;
const REDEMPTION_RETRY_SECS: i64 = 30;
const REDEMPTION_MAXIMUM_POLLS: u32 = 5;

fn redemption_poll_policy() -> RelayerPollPolicy {
    RelayerPollPolicy {
        request_timeout: Duration::from_secs(10),
        poll_interval: Duration::from_secs(2),
        maximum_polls: REDEMPTION_MAXIMUM_POLLS,
    }
}
/// Ordinary redemption inventory/status reconcile cadence (Decision 12).
const REDEMPTION_RECONCILE_CADENCE_SECS: i64 = 300;
const COMPLETE_POSITIONS_SOURCE_ID: &str = "polymarket.data.complete-positions";
const COMPLETE_POSITIONS_SCHEMA_VERSION: u32 = 2;
// verified 2026-08-11 from the official four-minute Deposit Wallet batch example:
// https://github.com/Polymarket/builder-relayer-client#execute-deposit-wallet-batch
const DEPOSIT_WALLET_REDEMPTION_DEADLINE_SECS: u64 = 4 * 60;

mod router_redemption;
use router_redemption::{HeldCondition, RouterClosure, RouterFamily};

/// Inputs owned by the one strictly sequential live task.
pub struct LiveFanoutConfig {
    pub paper_state: Arc<PaperStateDb>,
    /// Shared with the paper owner; a permit follows each committed ready transition.
    pub dispatch_ready: Arc<tokio::sync::Notify>,
    pub live_accounts: LiveAccounts,
    pub live_watchlist: LiveWatchlist,
    pub runtime_config: LiveRuntimeConfig,
    /// Canonical report emitted by `--qualify`, loaded once through the boot path.
    pub identity: Option<Identity>,
    pub journal: Arc<LiveJournal>,
    pub journal_path: PathBuf,
    /// QualificationStart-bound live prefix, verified once before this fanout is constructed.
    pub era_live_prefix: Option<pe_event_log::LogTailBinding>,
    pub projection: LiveProjectionWriter,
    pub book_fetcher: Arc<ReqwestClobBookFetcher>,
    pub mid_price_cache: MidPriceCache,
    pub source_log: SourceLogHandle,
    /// Boot-verified, append-extended source receipt and evidence projection.
    pub source_receipts: SourceReceiptIndex,
    pub paper_log: crate::paper_recovery::PaperLog,
    /// Issue #599: the fanout outlives the orchestrator drain, so it must not keep the
    /// control channel open; it upgrades per send and, once the orchestrator is gone, the sync
    /// fails closed with the same error a closed channel produced.
    pub orchestrator_control: tokio::sync::mpsc::WeakSender<OrchestratorControl>,
    pub http: reqwest::Client,
    pub polygon_receipt_rpc_url: String,
    pub supabase_url: String,
    pub supabase_anon_key: String,
    pub supabase_secret_key: String,
    pub gamma_base_url: String,
    pub clob_base_url: String,
    /// Relayer origin; production passes `RELAYER_BASE_URL`.
    pub relayer_base_url: String,
    pub data_base_url: String,
    pub projection_reconcile_interval_secs: u64,
    /// Cheap ordered-shutdown probe used to revoke Approved resumption at StopProducers.
    pub shutdown: ShutdownController,
}

#[derive(Default)]
struct AdmissionClosures {
    redemption: HashMap<String, String>,
}

impl AdmissionClosures {
    fn reason(&self, account_id: &str) -> Option<&str> {
        self.redemption.get(account_id).map(String::as_str)
    }
}

struct FanoutState {
    config: LiveFanoutConfig,
    admission: LiveAdmissionBuilder,
    polygon_receipt_rpc: PolygonReceiptRpc,
    history_fetcher: HistoricalMarkAdapter,
    closures: AdmissionClosures,
    last_redemption_unix: Option<i64>,
    last_projection_unix: Option<i64>,
    last_prune_unix: Option<i64>,
    live: std::sync::Mutex<LiveState>,
    /// Receipt and stamp clock for resolution reads, position reads and Daily marks; the wall
    /// clock outside scenarios.
    clock: FanoutClock,
}

type FanoutClock = Arc<dyn Fn() -> OffsetDateTime + Send + Sync>;

/// Per-account live state advanced from the journal's published records, each applied once
/// (#808). Records inside the era's paper prefix or before an account's first Baseline are not
/// applied, as in the journal views this replaces.
#[derive(Default)]
struct LiveState {
    /// Next journal sequence to read.
    next_seq: u64,
    accounts: BTreeMap<AccountId, LiveAccountView>,
}

/// One account's records from its first Baseline on and the two folds over them. A record that
/// either fold rejects closes the account at that record.
struct LiveAccountView {
    records: Vec<Arc<LiveJournalEvent>>,
    financial: ProjectionFold,
    timeline: CopyTimeline,
    recovery: pe_execution_core::live_journal::LiveRecoveryFold,
    rejected: Option<String>,
    /// How many times each record was applied to this view.
    #[cfg(test)]
    applied: BTreeMap<u64, usize>,
}

/// Why an account's live state cannot be read.
#[derive(Debug, thiserror::Error)]
enum LiveStateError {
    #[error("live journal or record evidence unavailable: {0}")]
    Unavailable(String),
    #[error("live journal record rejected: {0}")]
    Rejected(String),
}

/// The evidence one record's checks read. Gathering it changes no state, so a failure leaves the
/// record to be applied by a later read.
struct RecordEvidence {
    sources: Vec<EventEnvelope>,
    observation_pages: LiveObservationPageIndex,
}

impl LiveAccountView {
    fn new(account_id: AccountId) -> Self {
        Self {
            records: Vec::new(),
            financial: ProjectionFold::new(account_id),
            timeline: CopyTimeline::default(),
            recovery: pe_execution_core::live_journal::LiveRecoveryFold::default(),
            rejected: None,
            #[cfg(test)]
            applied: BTreeMap::new(),
        }
    }

    /// Apply one record to both folds: the financial fold first checks an admission against the
    /// state just before it, which also answers the recovery fold's admission verification.
    fn apply(
        &mut self,
        record: &Arc<LiveJournalEvent>,
        evidence: &RecordEvidence,
        source_receipts: &SourceReceiptIndex,
        paper_frames: &[Arc<ScannedPaperFrame>],
    ) -> Result<(), String> {
        #[cfg(test)]
        {
            *self.applied.entry(record.seq).or_default() += 1;
        }
        let replay = LiveReplayEvidence {
            source_envelopes: &evidence.sources,
            source_receipts: Some(source_receipts),
            paper_frames,
            observation_pages: &evidence.observation_pages,
        };
        if let LiveJournalPayload::AdmissionEvaluated(admission) = &record.payload {
            let derived = self
                .financial
                .summary()
                .map_err(|error| error.to_string())?;
            verify_live_risk_against(&record.account_id, &derived, admission, replay)
                .map_err(|error| error.to_string())?;
            self.timeline
                .admit(&record.account_id, admission, replay)
                .map_err(|error| error.to_string())?;
        }
        self.timeline
            .check(record)
            .map_err(|error| error.to_string())?;
        self.financial
            .apply(record, &evidence.sources)
            .map_err(|error| error.to_string())?;
        self.recovery
            .apply(record, true)
            .map_err(|error| error.to_string())?;
        self.records.push(Arc::clone(record));
        Ok(())
    }
}

impl LiveState {
    fn view(&self, account_id: &AccountId) -> Result<Option<&LiveAccountView>, LiveStateError> {
        match self.accounts.get(account_id) {
            Some(LiveAccountView {
                rejected: Some(reason),
                ..
            }) => Err(LiveStateError::Rejected(reason.clone())),
            view => Ok(view),
        }
    }

    /// The account's gate summary; an account without a Baseline has the empty one.
    fn summary(&self, account_id: &AccountId) -> Result<ProjectionDerivation, LiveStateError> {
        match self.view(account_id)? {
            Some(view) => view
                .financial
                .summary()
                .map_err(|error| LiveStateError::Rejected(error.to_string())),
            None => Ok(ProjectionDerivation::default()),
        }
    }

    /// The account's view as of one UTC-midnight cutoff, for building that Daily mark.
    fn cutoff_summary(
        &self,
        account_id: &AccountId,
        cutoff_unix: i64,
    ) -> Result<ProjectionDerivation, LiveStateError> {
        match self.view(account_id)? {
            Some(view) => view
                .financial
                .cutoff_summary(cutoff_unix)
                .map_err(|error| LiveStateError::Rejected(error.to_string())),
            None => Ok(ProjectionDerivation::default()),
        }
    }

    /// Token identities of the account's accepted orders; `None` when two of them conflict.
    fn prepared_tokens(
        &self,
        account_id: &AccountId,
    ) -> Result<Option<Arc<ActivityAssetMapping>>, LiveStateError> {
        Ok(match self.view(account_id)? {
            Some(view) => view.financial.main.prepared_tokens.clone(),
            None => Some(Arc::new(ActivityAssetMapping::from_rows(&[]))),
        })
    }

    /// The account's full derivation, historical fill rows included, for projection writes.
    fn derivation(&self, account_id: &AccountId) -> Result<ProjectionDerivation, LiveStateError> {
        match self.view(account_id)? {
            Some(view) => view
                .financial
                .derivation()
                .map_err(|error| LiveStateError::Rejected(error.to_string())),
            None => Ok(ProjectionDerivation::default()),
        }
    }

    /// Every account's recovery work. As with an unreadable journal, any closed account makes the
    /// whole inventory unreadable.
    fn recovery_inventory(&self) -> Result<LiveRecoveryInventory, LiveStateError> {
        let mut inventory = LiveRecoveryInventory {
            account_ids: Vec::new(),
            approved_admissions: Vec::new(),
            terminal_admissions: Vec::new(),
            open_orders: Vec::new(),
        };
        for account_id in self.accounts.keys() {
            let Some(view) = self.view(account_id)? else {
                continue;
            };
            let account = view.recovery.inventory();
            inventory.account_ids.extend(account.account_ids);
            inventory
                .approved_admissions
                .extend(account.approved_admissions);
            inventory
                .terminal_admissions
                .extend(account.terminal_admissions);
            inventory.open_orders.extend(account.open_orders);
        }
        inventory
            .approved_admissions
            .sort_by_key(|admission| admission.admission_journal_seq);
        inventory
            .terminal_admissions
            .sort_by_key(|admission| admission.journal_seq);
        inventory
            .open_orders
            .sort_by_key(|order| order.inventory.prepared_journal_seq);
        Ok(inventory)
    }
}

fn record_evidence(
    config: &LiveFanoutConfig,
    record: &LiveJournalEvent,
) -> Result<RecordEvidence, String> {
    let record = std::slice::from_ref(record);
    let sources = source_envelopes_for_live_events(&config.source_receipts, record)
        .map_err(|error| error.to_string())?;
    let source_trade_ids = referenced_source_trade_ids(record);
    let observation_pages = if source_trade_ids.is_empty() {
        HashMap::new()
    } else {
        live_observation_page_index(&config.paper_state, &source_trade_ids)
            .map_err(|error| error.to_string())?
    };
    Ok(RecordEvidence {
        sources,
        observation_pages,
    })
}

/// Apply every record published since the last read, then hold the state for this read.
fn sync_live(state: &FanoutState) -> Result<std::sync::MutexGuard<'_, LiveState>, LiveStateError> {
    let mut live = state
        .live
        .lock()
        .map_err(|_| LiveStateError::Unavailable("live state lock poisoned".to_owned()))?;
    let records = state
        .config
        .journal
        .records_from(live.next_seq)
        .map_err(|error| LiveStateError::Unavailable(error.to_string()))?;
    let era_last = state
        .config
        .era_live_prefix
        .as_ref()
        .and_then(|prefix| prefix.last_sequence);
    let mut paper_frames = None;
    for record in records {
        let next_seq = record
            .seq
            .checked_add(1)
            .ok_or_else(|| LiveStateError::Unavailable("journal sequence overflow".to_owned()))?;
        if era_last.is_none_or(|last| record.seq > last.0) {
            let baseline = matches!(
                &record.payload,
                LiveJournalPayload::AccountPortfolioMarked(mark) if mark.kind == MarkKind::Baseline
            );
            if baseline && !live.accounts.contains_key(&record.account_id) {
                live.accounts.insert(
                    record.account_id.clone(),
                    LiveAccountView::new(record.account_id.clone()),
                );
            }
            if let Some(view) = live
                .accounts
                .get_mut(&record.account_id)
                .filter(|view| view.rejected.is_none())
            {
                let evidence =
                    record_evidence(&state.config, &record).map_err(LiveStateError::Unavailable)?;
                if paper_frames.is_none()
                    && matches!(record.payload, LiveJournalPayload::AdmissionEvaluated(_))
                {
                    paper_frames = Some(
                        state
                            .config
                            .paper_log
                            .snapshot()
                            .map_err(|error| LiveStateError::Unavailable(error.to_string()))?,
                    );
                }
                if let Err(reason) = view.apply(
                    &record,
                    &evidence,
                    &state.config.source_receipts,
                    paper_frames.as_deref().unwrap_or_default(),
                ) {
                    error!(account_id = %record.account_id, seq = record.seq, reason = %reason, "live journal record rejected; account closed");
                    view.rejected = Some(format!("record {}: {reason}", record.seq));
                }
            }
        }
        live.next_seq = next_seq;
    }
    Ok(live)
}

/// The account's gate summary from the live state.
fn live_summary(
    state: &FanoutState,
    account_id: &AccountId,
) -> Result<ProjectionDerivation, LiveStateError> {
    sync_live(state)?.summary(account_id)
}

/// Custody work polls every [`REDEMPTION_RETRY_SECS`] until done, then every
/// [`REDEMPTION_RECONCILE_CADENCE_SECS`].
fn redemption_cadence_secs(state: &FanoutState) -> i64 {
    let custody_work = sync_live(state).is_ok_and(|live| {
        live.accounts.values().any(|view| {
            view.rejected.is_none() && !view.financial.main.receivable_by_condition.is_empty()
        })
    });
    if custody_work {
        REDEMPTION_RETRY_SECS
    } else {
        REDEMPTION_RECONCILE_CADENCE_SECS
    }
}

/// The account's applied records from its first Baseline on.
#[cfg(test)]
fn live_records(
    state: &FanoutState,
    account_id: &AccountId,
) -> Result<Vec<Arc<LiveJournalEvent>>, LiveStateError> {
    Ok(sync_live(state)?
        .view(account_id)?
        .map(|view| view.records.clone())
        .unwrap_or_default())
}

/// The later of `now` and the newest receipt of the evidence a record cites, so the record is
/// never stamped before that evidence arrived.
fn stamp_after_evidence<'a>(
    state: &FanoutState,
    now: OffsetDateTime,
    receipts: impl IntoIterator<Item = &'a AppendReceipt>,
) -> Result<OffsetDateTime, String> {
    receipts.into_iter().try_fold(now, |stamp, receipt| {
        let envelope = state
            .config
            .source_receipts
            .source_envelope(*receipt)
            .map_err(|error| error.to_string())?;
        Ok(stamp.max(envelope.received_at.0))
    })
}

/// Test oracle: the account's view read back from the journal file.
#[cfg(test)]
fn replay_live_account(
    state: &FanoutState,
    account_id: &AccountId,
) -> Result<Vec<LiveJournalEvent>, pe_execution_core::LiveJournalError> {
    let mut events = replay_account(&state.config.journal_path, account_id)?;
    if let Some(prefix) = &state.config.era_live_prefix {
        events.retain(|event| prefix.last_sequence.is_none_or(|last| event.seq > last.0));
    }
    let baseline_index =
        pe_execution_core::live_journal::first_account_baseline_index(&events, account_id)
            .unwrap_or(events.len());
    Ok(events.split_off(baseline_index))
}

/// Test oracle: today's batch strict derivation of `events`.
#[cfg(test)]
fn derive_projection_rows_for_state(
    state: &FanoutState,
    account_id: &AccountId,
    events: &[LiveJournalEvent],
) -> Result<ProjectionDerivation, ProjectionReducerError> {
    let source_envelopes = source_envelopes_for_live_events(&state.config.source_receipts, events)?;
    let paper_frames = state
        .config
        .paper_log
        .snapshot()
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let observation_pages = live_observation_page_index(
        &state.config.paper_state,
        &referenced_source_trade_ids(events),
    )?;
    verify_replayed_live_risks(
        account_id,
        events,
        &source_envelopes,
        Some(&state.config.source_receipts),
        &paper_frames,
        &observation_pages,
    )?;
    derive_projection_rows_with_sources(account_id, events, &source_envelopes)
}

fn source_envelopes_for_live_events(
    source_receipts: &SourceReceiptIndex,
    events: &[LiveJournalEvent],
) -> Result<Vec<EventEnvelope>, ProjectionReducerError> {
    let mut receipts = crate::decision_replay::live_source_receipts(events).collect::<Vec<_>>();
    receipts.sort_by_key(|receipt| receipt.sequence);
    if receipts
        .windows(2)
        .any(|pair| pair[0].sequence == pair[1].sequence && pair[0] != pair[1])
    {
        return Err(ProjectionReducerError::InvalidRiskEvidence);
    }
    receipts.dedup_by_key(|receipt| receipt.sequence);
    receipts
        .into_iter()
        .map(|receipt| {
            source_receipts
                .source_envelope(receipt)
                .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)
        })
        .collect()
}

fn route_from_gamma(
    economic: &EconomicPrepared,
    gamma: &EventEnvelope,
) -> Result<PolymarketBuyRoute, ProjectionReducerError> {
    if gamma.source_id.0 != GAMMA_MARKETS_SOURCE_ID
        || gamma.schema_version != GAMMA_MARKETS_SCHEMA_VERSION
        || gamma.parser_version != GAMMA_MARKETS_PARSER_VERSION
        || gamma.content_type != ContentType::Json
    {
        return Err(ProjectionReducerError::InvalidBuyRoute);
    }
    let (route, ids) = live_gamma_route(&gamma.payload, &economic.market.condition_id)
        .map_err(|_| ProjectionReducerError::InvalidBuyRoute)?;
    if ids != economic.admission.market.ordered_outcome_token_ids
        || ids.get(usize::from(economic.market.outcome_index)) != Some(&economic.market.token_id)
        || economic.admission.market.neg_risk != (route == PolymarketBuyRoute::NegRiskCtf)
    {
        return Err(ProjectionReducerError::InvalidBuyRoute);
    }
    Ok(route)
}

fn current_live_route(
    state: &FanoutState,
    economic: &EconomicPrepared,
) -> Result<PolymarketBuyRoute, FanoutError> {
    let gamma = state
        .config
        .source_receipts
        .source_envelope(economic.admission.receipts.gamma)
        .map_err(|_| ProjectionReducerError::InvalidBuyRoute)?;
    Ok(route_from_gamma(economic, &gamma)?)
}

/// Select only source receipts consumed by the projection reducer after the first Baseline.
/// Admission route reconstruction uses the retained Gamma receipt.
/// Missing or inconsistent evidence remains the reducer's decision.
pub(crate) fn projection_source_receipts(
    account_id: &AccountId,
    events: &[LiveJournalEvent],
) -> HashSet<(pe_core_types::EventSeq, blake3::Hash)> {
    let baseline_index =
        pe_execution_core::live_journal::first_account_baseline_index(events, account_id)
            .unwrap_or(events.len());
    let mut receipts = HashSet::new();
    for event in &events[baseline_index..] {
        match &event.payload {
            LiveJournalPayload::AdmissionEvaluated(admission) => {
                let receipt = admission.economic.admission.receipts.gamma;
                receipts.insert((receipt.sequence, receipt.this_hash));
            }
            LiveJournalPayload::AccountPortfolioMarked(mark) => {
                receipts.extend(
                    mark.venue_position_evidence
                        .pages
                        .iter()
                        .map(|page| (page.receipt.sequence, page.receipt.this_hash)),
                );
                receipts.extend(
                    mark.prices
                        .iter()
                        .map(|price| (price.receipt.sequence, price.receipt.this_hash)),
                );
            }
            LiveJournalPayload::ResolutionFinalized(resolution) => {
                let receipt = resolution.source_append_receipt;
                receipts.insert((receipt.sequence, receipt.this_hash));
            }
            LiveJournalPayload::RedemptionCustodyReconciled(custody) => {
                receipts.extend(
                    custody
                        .venue_position_receipts
                        .iter()
                        .map(|receipt| (receipt.sequence, receipt.this_hash)),
                );
            }
            LiveJournalPayload::CollateralCredited(credit) => {
                receipts.extend(
                    credit
                        .venue_position_evidence
                        .pages
                        .iter()
                        .map(|page| (page.receipt.sequence, page.receipt.this_hash)),
                );
            }
            _ => {}
        }
    }
    receipts
}

/// Drive redemption, recovery, retention, and ordered fan-out.
pub async fn run_live_fanout(config: LiveFanoutConfig) {
    let _ = run_live_fanout_until(config, std::future::pending()).await;
}

/// Live fan-out owner failure surfaced to the named supervisor (#544).
#[derive(Debug, thiserror::Error)]
pub enum LiveFanoutOwnerError {
    #[error("read recovery state during shutdown: {0}")]
    ShutdownRecovery(String),
    #[error("drain live recovery during shutdown: {0}")]
    ShutdownDrain(String),
    #[error("inspect live journal poison state: {0}")]
    JournalState(#[source] pe_execution_core::LiveJournalError),
    #[error("live journal is poisoned")]
    JournalPoisoned,
    #[error("verify live journal tail: {0}")]
    VerifyJournal(#[source] pe_execution_core::LiveJournalError),
}

/// Run until the supervisor closes this sink, then finish only known in-flight recovery work and
/// verify the journal tail before returning (#544).
pub async fn run_live_fanout_until(
    config: LiveFanoutConfig,
    shutdown: impl std::future::Future<Output = ()>,
) -> Result<(), LiveFanoutOwnerError> {
    let admission = LiveAdmissionBuilder::new(
        config.http.clone(),
        config.gamma_base_url.clone(),
        config.clob_base_url.clone(),
        config.source_log.clone(),
    );
    let polygon_receipt_rpc =
        PolygonReceiptRpc::new(config.http.clone(), config.polygon_receipt_rpc_url.clone());
    let history_fetcher = HistoricalMarkAdapter::new(
        config.http.clone(),
        config.clob_base_url.clone(),
        config.source_log.clone(),
    );
    let mut state = FanoutState {
        config,
        admission,
        polygon_receipt_rpc,
        history_fetcher,
        closures: AdmissionClosures::default(),
        last_redemption_unix: None,
        last_projection_unix: None,
        last_prune_unix: None,
        live: std::sync::Mutex::new(LiveState::default()),
        clock: Arc::new(OffsetDateTime::now_utc),
    };
    reconcile_projections(&mut state, OffsetDateTime::now_utc()).await;
    state.last_projection_unix = Some(OffsetDateTime::now_utc().unix_timestamp());
    let mut ticker = tokio::time::interval(Duration::from_secs(FANOUT_INTERVAL_SECS));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    tokio::pin!(shutdown);
    loop {
        tokio::select! {
            biased;
            () = &mut shutdown => break,
            _ = ticker.tick() => {},
            () = state.config.dispatch_ready.notified() => {}
        }
        if state
            .config
            .journal
            .poisoned()
            .map_err(LiveFanoutOwnerError::JournalState)?
            .is_some()
        {
            return Err(LiveFanoutOwnerError::JournalPoisoned);
        }
        let now = OffsetDateTime::now_utc();
        let projection_interval =
            i64::try_from(state.config.projection_reconcile_interval_secs.max(1))
                .unwrap_or(i64::MAX);
        if due(
            state.last_projection_unix,
            now.unix_timestamp(),
            projection_interval,
        ) {
            reconcile_projections(&mut state, now).await;
            state.last_projection_unix = Some(now.unix_timestamp());
        }
        match recovery_is_pending(&state) {
            Ok(true) => {
                if let Err(error) =
                    run_recovery_pass(&mut state, OffsetDateTime::now_utc, true).await
                {
                    error!(error = %error, "live recovery-first pass failed; fan-out remains frozen");
                }
                // Approved/prepared recovery work is the only work allowed on this tick. If it
                // converges to a durable preparation result, ordinary work resumes next tick.
                continue;
            }
            Ok(false) => {}
            Err(error) => {
                error!(error = %error, "live recovery state unreadable; fan-out remains frozen");
                continue;
            }
        }
        if due(
            state.last_redemption_unix,
            now.unix_timestamp(),
            redemption_cadence_secs(&state),
        ) {
            drive_redemptions(&mut state, now).await;
            state.last_redemption_unix = Some(now.unix_timestamp());
        }
        if let Err(error) = run_dispatch_pass(&mut state).await {
            error!(error = %error, "live fan-out pass failed; retrying from durable state");
        }
        if due(
            state.last_prune_unix,
            now.unix_timestamp(),
            PRUNE_INTERVAL_SECS,
        ) {
            match state
                .config
                .paper_state
                .prune_terminal_dispatch(now.unix_timestamp(), DISPATCH_RETENTION_SECS)
            {
                Ok(pruned) if pruned > 0 => info!(pruned, "pruned terminal live dispatch seeds"),
                Ok(_) => {}
                Err(error) => warn!(error = %error, "live dispatch retention prune failed"),
            }
            state.last_prune_unix = Some(now.unix_timestamp());
        }
    }

    if recovery_is_pending(&state)
        .map_err(|error| LiveFanoutOwnerError::ShutdownRecovery(error.to_string()))?
    {
        run_recovery_pass(&mut state, OffsetDateTime::now_utc, false)
            .await
            .map_err(|error| LiveFanoutOwnerError::ShutdownDrain(error.to_string()))?;
    }
    if state
        .config
        .journal
        .poisoned()
        .map_err(LiveFanoutOwnerError::JournalState)?
        .is_some()
    {
        return Err(LiveFanoutOwnerError::JournalPoisoned);
    }
    LiveJournal::verified_tail(&state.config.journal_path)
        .map_err(LiveFanoutOwnerError::VerifyJournal)?;
    Ok(())
}

fn verified_recovery_inventory(state: &FanoutState) -> Result<LiveRecoveryInventory, FanoutError> {
    Ok(sync_live(state)?.recovery_inventory()?)
}

fn terminal_recovery_reason(outcome: &TerminalAdmissionRecoveryOutcome) -> &'static str {
    match outcome {
        TerminalAdmissionRecoveryOutcome::Refused(
            LiveAdmissionRefusal::CredentialVersionChanged,
        ) => "credential_version_changed",
        TerminalAdmissionRecoveryOutcome::Refused(_) => "admission_refused",
        TerminalAdmissionRecoveryOutcome::PreparationFailed(audit) => {
            audit.failure.terminal_reason(audit.control.is_some())
        }
    }
}

fn terminal_projection_is_pending(
    state: &FanoutState,
    live: &LiveState,
) -> Result<bool, FanoutError> {
    if !live
        .accounts
        .values()
        .any(|view| view.recovery.has_terminal_admissions())
    {
        return Ok(false);
    }
    let seeds = state
        .config
        .paper_state
        .unfinalized_ready_dispatch_seeds()?;
    Ok(nonterminal_dispatch_targets_for_seeds(state, &seeds)?
        .iter()
        .any(|target| {
            AccountId::new(&target.account_id).is_ok_and(|account_id| {
                live.accounts.get(&account_id).is_some_and(|view| {
                    view.recovery
                        .is_terminal_admission(&account_id, &target.dispatch_id)
                })
            })
        }))
}

fn nonterminal_dispatch_targets_for_seeds(
    state: &FanoutState,
    seeds: &[DispatchSeedRow],
) -> Result<Vec<DispatchTargetRow>, FanoutError> {
    let mut targets = Vec::new();
    for seed in seeds {
        targets.extend(
            state
                .config
                .paper_state
                .dispatch_targets(&seed.dispatch_id)?
                .into_iter()
                .filter(|target| target.state != "terminal"),
        );
    }
    Ok(targets)
}

fn recovery_is_pending(state: &FanoutState) -> Result<bool, FanoutError> {
    // An idle-work hint read from the live state; a closed account keeps recovery unreadable.
    let live = sync_live(state)?;
    for account_id in live.accounts.keys() {
        if live
            .view(account_id)?
            .is_some_and(|view| view.recovery.has_pending_work())
        {
            return Ok(true);
        }
    }
    terminal_projection_is_pending(state, &live)
}

fn reconcile_terminal_recovery_work(
    state: &FanoutState,
    inventory: &LiveRecoveryInventory,
    now: OffsetDateTime,
) -> Result<(), FanoutError> {
    for terminal in &inventory.terminal_admissions {
        let expected_reason = terminal_recovery_reason(&terminal.outcome);
        let targets = state
            .config
            .paper_state
            .dispatch_targets(&terminal.identity.dispatch_id)?;
        for target in targets
            .into_iter()
            .filter(|target| target.account_id == terminal.account_id.as_str())
        {
            if target.state == "terminal" {
                if target.terminal_reason.as_deref() != Some(expected_reason)
                    && !historical_terminal_reason_matches(
                        &terminal.outcome,
                        target.terminal_reason.as_deref(),
                    )
                {
                    return Err(FanoutError::Signal(
                        "terminal target reason contradicts live journal".to_owned(),
                    ));
                }
            } else {
                terminalize(state, &target, expected_reason, now)?;
            }
        }
        state
            .config
            .paper_state
            .finalize_dispatch_if_terminal(&terminal.identity.dispatch_id, now.unix_timestamp())?;
    }
    Ok(())
}

fn historical_terminal_reason_matches(
    outcome: &TerminalAdmissionRecoveryOutcome,
    reason: Option<&str>,
) -> bool {
    let TerminalAdmissionRecoveryOutcome::PreparationFailed(audit) = outcome else {
        return false;
    };
    use pe_execution_core::LiveOrderPreparationFailure as Failure;
    match audit.failure {
        Failure::RecoveryCredentialChanged => reason == Some("rejected"),
        Failure::PrePostRiskDayChanged
        | Failure::PrePostRiskPriceExpired
        | Failure::PrePostLadderExpired => reason == Some("rejected"),
        Failure::RecoveryAdmissionExpired if audit.control.is_none() => {
            matches!(reason, Some("rejected" | "recovery_account_not_armed"))
        }
        _ => false,
    }
}

fn due(last: Option<i64>, now: i64, interval: i64) -> bool {
    last.is_none_or(|last| now.saturating_sub(last) >= interval)
}

#[derive(Debug, thiserror::Error)]
enum FanoutError {
    #[error("paper-state: {0}")]
    Paper(#[from] pe_paper_state::PaperStateError),
    #[error("frozen signal is invalid: {0}")]
    Signal(String),
    #[error("live journal: {0}")]
    Journal(#[from] pe_execution_core::LiveJournalError),
    #[error("live executor: {0}")]
    Executor(#[from] pe_execution_core::LiveExecutorError),
    #[error("live state: {0}")]
    LiveState(#[from] LiveStateError),
    #[error("live projection: {0}")]
    Projection(#[from] ProjectionReducerError),
}

/// One authenticated matched order awaiting Polygon finality.
#[derive(Debug, Clone)]
pub struct PendingOrderFinality {
    pub prepared_journal_seq: u64,
    pub prepared: Arc<pe_execution_core::LiveOrderPreparedAudit>,
    pub transaction_hashes: Vec<String>,
    pub immutable_receipts: BTreeMap<String, MatchedReceipt>,
}

/// Exact result of one no-retry finality batch. Pending/conflict evidence is journaled through the
/// existing `OrderReconciled` record; a finalized value is appended before terminalization.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrderFinalityDisposition {
    Finalized(Box<OrderFillFinalizedAudit>),
    Pending {
        reason: String,
        evidence: Vec<RawHttpAttempt>,
    },
    Conflict {
        reason: String,
        evidence: Vec<RawHttpAttempt>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrderFinalityResult {
    pub identity: LiveOrderIdentity,
    pub order_hash: String,
    pub disposition: OrderFinalityDisposition,
}

/// Post-append target action. Conflict keeps the reservation and freezes this target; finalized
/// is the only variant that permits terminalization, release, and projection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinalityJournalEffect {
    Pending,
    Conflict,
    Finalized,
}

struct CollectedPolygonFinality {
    chain_id: Result<u64, ReceiptError>,
    chain_attempt: RawHttpAttempt,
    head: Result<pe_venue_polymarket::FinalizedBlock, ReceiptError>,
    head_attempt: RawHttpAttempt,
    receipts: BTreeMap<String, Result<Option<MatchedReceipt>, ReceiptError>>,
    receipt_attempts: BTreeMap<String, RawHttpAttempt>,
    blocks: BTreeMap<u64, Result<pe_venue_polymarket::FinalizedBlock, ReceiptError>>,
    block_attempts: BTreeMap<u64, RawHttpAttempt>,
}

/// Execute one bounded recovery pass: one chain read, one read per distinct transaction, one
/// finalized-head read, and one canonical block read per distinct lower receipt height.
pub async fn collect_order_finality(
    rpc: &dyn PolygonReceiptReader,
    orders: Vec<PendingOrderFinality>,
) -> Vec<OrderFinalityResult> {
    if orders.is_empty() {
        return Vec::new();
    }

    let chain_attempt = rpc.chain_id().await;
    let chain_id = response_body(&chain_attempt)
        .map_err(|()| ReceiptError::MalformedRpc)
        .and_then(parse_chain_id_response);

    let hashes = orders
        .iter()
        .flat_map(|order| order.transaction_hashes.iter().cloned())
        .collect::<BTreeSet<_>>();
    let mut receipts = BTreeMap::new();
    let mut receipt_attempts = BTreeMap::new();
    for hash in hashes {
        let attempt = rpc.transaction_receipt(&hash).await;
        let parsed = response_body(&attempt)
            .map_err(|_| ReceiptError::MalformedRpc)
            .and_then(|body| parse_receipt_response(body, &hash));
        receipt_attempts.insert(hash.clone(), attempt);
        receipts.insert(hash, parsed);
    }

    let head_attempt = rpc.finalized_block().await;
    let head = response_body(&head_attempt)
        .map_err(|_| ReceiptError::MalformedRpc)
        .and_then(parse_finalized_block_response);
    let mut lower_heights = BTreeSet::new();
    if let Ok(head) = &head {
        for observation in receipts.values() {
            if let Ok(Some(receipt)) = observation
                && receipt.block_number < head.number
            {
                lower_heights.insert(receipt.block_number);
            }
        }
    }
    let mut blocks = BTreeMap::new();
    let mut block_attempts = BTreeMap::new();
    for height in lower_heights {
        let attempt = rpc.block_by_number(height).await;
        let expected_hash = receipts.values().find_map(|observation| match observation {
            Ok(Some(receipt)) if receipt.block_number == height => {
                Some(receipt.block_hash.as_str())
            }
            Ok(Some(_)) | Ok(None) | Err(_) => None,
        });
        let block = match (response_body(&attempt), expected_hash) {
            (Ok(body), Some(hash)) => canonical_block_matches(body, height, hash),
            (Ok(_), None) | (Err(_), _) => Err(ReceiptError::MalformedRpc),
        };
        block_attempts.insert(height, attempt);
        blocks.insert(height, block);
    }
    let collected = CollectedPolygonFinality {
        chain_id,
        chain_attempt,
        head,
        head_attempt,
        receipts,
        receipt_attempts,
        blocks,
        block_attempts,
    };

    orders
        .into_iter()
        .map(|order| order_finality_result(order, &collected))
        .collect()
}

fn order_finality_result(
    order: PendingOrderFinality,
    collected: &CollectedPolygonFinality,
) -> OrderFinalityResult {
    let identity = order.prepared.identity.clone();
    let order_hash = order.prepared.prepared.order_hash.clone();
    let relevant_heights = order
        .transaction_hashes
        .iter()
        .filter_map(|hash| collected.receipts.get(hash))
        .filter_map(|observation| match observation {
            Ok(Some(receipt))
                if receipt.block_number < collected.head.as_ref().map_or(0, |h| h.number) =>
            {
                Some(receipt.block_number)
            }
            Ok(Some(_)) | Ok(None) | Err(_) => None,
        })
        .collect::<BTreeSet<_>>();
    let receipt_evidence = std::iter::once(collected.chain_attempt.clone())
        .chain(
            order
                .transaction_hashes
                .iter()
                .filter_map(|hash| collected.receipt_attempts.get(hash).cloned()),
        )
        .collect::<Vec<_>>();
    let block_evidence = std::iter::once(collected.head_attempt.clone())
        .chain(
            relevant_heights
                .iter()
                .filter_map(|height| collected.block_attempts.get(height).cloned()),
        )
        .collect::<Vec<_>>();
    let reconciliation_evidence = || {
        receipt_evidence
            .iter()
            .chain(&block_evidence)
            .cloned()
            .collect()
    };
    let disposition = match classify_polygon_finality(
        &order.prepared,
        &order.transaction_hashes,
        &collected.chain_id,
        &collected.head,
        &collected.receipts,
        &collected.blocks,
        &order.immutable_receipts,
    ) {
        PolygonFinalityClassification::Pending { reason } => OrderFinalityDisposition::Pending {
            reason,
            evidence: reconciliation_evidence(),
        },
        PolygonFinalityClassification::Conflict { reason } => OrderFinalityDisposition::Conflict {
            reason,
            evidence: reconciliation_evidence(),
        },
        PolygonFinalityClassification::Finalized {
            principal,
            quantity,
            fee,
            matched_logs,
            chain_id,
            finalized_head,
        } => OrderFinalityDisposition::Finalized(Box::new(OrderFillFinalizedAudit {
            identity: identity.clone(),
            prepared_journal_seq: order.prepared_journal_seq,
            principal,
            quantity,
            fee,
            matched_logs,
            chain_id,
            finalized_head,
            receipts: receipt_evidence,
            blocks: block_evidence,
        })),
    };
    OrderFinalityResult {
        identity,
        order_hash,
        disposition,
    }
}

fn response_body(attempt: &RawHttpAttempt) -> Result<&[u8], ()> {
    match attempt {
        RawHttpAttempt::Response(response) if (200..300).contains(&response.status) => {
            Ok(&response.body)
        }
        RawHttpAttempt::Response(_) | RawHttpAttempt::TransportFailure(_) => Err(()),
    }
}

/// Synchronize one finality result without changing the SQLite target. The caller may terminalize
/// and project only after this returns [`FinalityJournalEffect::Finalized`].
pub fn append_order_finality_result(
    journal: &LiveJournal,
    account_id: AccountId,
    now: OffsetDateTime,
    result: OrderFinalityResult,
) -> Result<FinalityJournalEffect, pe_execution_core::LiveJournalError> {
    let (payload, effect) = match result.disposition {
        OrderFinalityDisposition::Finalized(finalized) => (
            LiveJournalPayload::OrderFillFinalized(finalized.into()),
            FinalityJournalEffect::Finalized,
        ),
        OrderFinalityDisposition::Pending { reason, evidence } => {
            let evidence_hashes = http_attempt_hashes(&evidence)?;
            (
                LiveJournalPayload::OrderReconciled(Arc::new(LiveOrderReconciliationAudit {
                    identity: result.identity,
                    order_hash: result.order_hash,
                    source: LiveReconciliationSource::PolygonFinality,
                    outcome: LiveJournalOrderOutcome::FinalityPending { reason },
                    evidence,
                    evidence_hashes,
                })),
                FinalityJournalEffect::Pending,
            )
        }
        OrderFinalityDisposition::Conflict { reason, evidence } => {
            let evidence_hashes = http_attempt_hashes(&evidence)?;
            (
                LiveJournalPayload::OrderReconciled(Arc::new(LiveOrderReconciliationAudit {
                    identity: result.identity,
                    order_hash: result.order_hash,
                    source: LiveReconciliationSource::PolygonFinality,
                    outcome: LiveJournalOrderOutcome::FinalityConflict { reason },
                    evidence,
                    evidence_hashes,
                })),
                FinalityJournalEffect::Conflict,
            )
        }
    };
    journal.append(account_id, now, payload)?;
    Ok(effect)
}

#[derive(Debug, PartialEq, Eq)]
enum PassControl {
    Continue,
    StopSeed,
    FreezePass,
}

/// Pre-network classification of one dispatch target (#514): decided from the target's
/// durable state and the accounts snapshot BEFORE any credential, book, or order work, so
/// a paused target provably performs none of it.
#[derive(Debug, PartialEq, Eq)]
enum TargetClass {
    /// `submitted`/`ambiguous`: reconcile the in-flight order. Never terminalized by the
    /// snapshot, freshness, arming, closure, or credential-CAS gates — the order may
    /// exist on the venue, so only venue reconciliation may decide its outcome.
    RecoverInFlight,
    /// `pending` under a stale/never-successful accounts snapshot: pause (no submission,
    /// no terminalization) until the account evidence is fresh again.
    PauseStale,
    /// `pending` under a FRESH snapshot whose account is missing or unarmed: terminal.
    NotArmed,
    /// `pending`, fresh and armed, but the account's admission is closed: pause.
    PauseClosed,
    /// `pending`, fresh, armed, open: proceed to ordinary dispatch.
    Dispatch,
}

fn classify_target(
    target_state: &str,
    snapshot_is_fresh: bool,
    armed_account_present: bool,
    admission_closed: bool,
) -> TargetClass {
    if target_state == "submitted" || target_state == "ambiguous" {
        return TargetClass::RecoverInFlight;
    }
    if !snapshot_is_fresh {
        return TargetClass::PauseStale;
    }
    if !armed_account_present {
        return TargetClass::NotArmed;
    }
    if admission_closed {
        return TargetClass::PauseClosed;
    }
    TargetClass::Dispatch
}

fn pending_control_history(
    state: &FanoutState,
    target: &DispatchTargetRow,
) -> Result<Vec<pe_execution_core::live_journal::LiveTargetControlAudit>, FanoutError> {
    let account_id = AccountId::new(&target.account_id)
        .map_err(|error| FanoutError::Signal(error.to_string()))?;
    let exec_rank = u64::try_from(target.exec_rank).ok();
    Ok(state
        .config
        .journal
        .pending_target_controls(&account_id, &target.dispatch_id)?
        .into_iter()
        .filter(|audit| audit.account_id == account_id && Some(audit.exec_rank) == exec_rank)
        .collect())
}

fn verify_terminal_pending_control(
    state: &FanoutState,
    target: &DispatchTargetRow,
) -> Result<(), FanoutError> {
    if pending_control_history(state, target)?.iter().any(|audit| {
        audit.outcome == pe_execution_core::live_journal::LiveTargetControlOutcome::NotArmed
    }) && target.terminal_reason.as_deref() != Some("not_armed")
    {
        return Err(FanoutError::Signal(
            "terminal target reason contradicts pending control journal".to_owned(),
        ));
    }
    Ok(())
}

fn same_control_state(
    left: &pe_execution_core::live_journal::LiveControlObservation,
    right: &pe_execution_core::live_journal::LiveControlObservation,
) -> bool {
    let mut left = left.clone();
    let mut right = right.clone();
    left.decided_at_unix = 0;
    right.decided_at_unix = 0;
    left == right
}

fn record_pending_control(
    state: &FanoutState,
    target: &DispatchTargetRow,
    control: pe_execution_core::live_journal::LiveControlObservation,
    outcome: pe_execution_core::live_journal::LiveTargetControlOutcome,
    now: OffsetDateTime,
) -> Result<(), FanoutError> {
    use pe_execution_core::live_journal::{LiveTargetControlAudit, LiveTargetControlOutcome};
    let prior = pending_control_history(state, target)?;
    if prior.last().is_some_and(|previous| {
        previous.outcome == outcome && same_control_state(&previous.control, &control)
    }) {
        return Ok(());
    }
    let account_id = AccountId::new(&target.account_id)
        .map_err(|error| FanoutError::Signal(error.to_string()))?;
    let audit = LiveTargetControlAudit {
        dispatch_id: target.dispatch_id.clone(),
        account_id: account_id.clone(),
        exec_rank: u64::try_from(target.exec_rank)
            .map_err(|_| FanoutError::Signal("negative target rank".to_owned()))?,
        control,
        outcome: outcome.clone(),
    };
    if !audit.valid()
        || outcome == LiveTargetControlOutcome::Pause
            && prior
                .iter()
                .any(|prior| prior.outcome == LiveTargetControlOutcome::NotArmed)
    {
        return Err(FanoutError::Signal(
            "invalid pending control transition".to_owned(),
        ));
    }
    state.config.journal.append(
        account_id,
        now,
        LiveJournalPayload::PendingTargetControl(Box::new(audit)),
    )?;
    Ok(())
}

async fn run_dispatch_pass(state: &mut FanoutState) -> Result<(), FanoutError> {
    let seeds = state
        .config
        .paper_state
        .unfinalized_ready_dispatch_seeds()?;
    // With no staged seed this tick performs no account, credential, venue, or
    // projection work. The account snapshot may be empty without affecting the paper path.
    if seeds.is_empty() {
        return Ok(());
    }
    for seed in seeds {
        let frozen = parse_frozen_signal(&seed)?;
        let targets = state
            .config
            .paper_state
            .dispatch_targets(&seed.dispatch_id)?;
        verify_seed_control_reference(state, &seed, &targets, frozen.control_journal_seq)?;
        for target in targets {
            if target.state == "terminal" {
                continue;
            }
            let now = (state.clock)();
            let control = process_target(
                state,
                &seed,
                &target,
                &frozen.signal,
                &frozen.observation,
                now,
            )
            .await?;
            match control {
                PassControl::Continue => {}
                // A transient refusal cannot be overtaken by a younger seed. Resume this exact
                // oldest target on the next tick.
                PassControl::StopSeed => return Ok(()),
                PassControl::FreezePass => return Ok(()),
            }
        }
        state
            .config
            .paper_state
            .finalize_dispatch_if_terminal(&seed.dispatch_id, (state.clock)().unix_timestamp())?;
    }
    Ok(())
}

/// Recover ordinary-live work. Runtime passes may resume a currently authorized Approved
/// admission; shutdown passes reconcile only already-Prepared work and never create a POST.
enum RecoveryAuthorization {
    Ready {
        account: AccountContext,
        mode: LiveModeSnapshot,
        binding: CredentialBindingIdentity,
    },
    Pause,
    PauseControl(pe_execution_core::live_journal::LiveControlObservation),
    Terminal {
        failure: pe_execution_core::LiveOrderPreparationFailure,
        control: Option<pe_execution_core::live_journal::LiveControlObservation>,
    },
}

enum RecoveryVenueGate {
    Ready(RecoveryExecutionState),
    Control(RecoveryAuthorization),
    MarkUnavailable,
}

struct RecoveryExecutionState {
    mode: LiveModeSnapshot,
    binding: CredentialBindingIdentity,
    account_state: pe_execution_core::LiveVenueAccountState,
}

struct RecoveryVenueContext<'a, V> {
    venue: &'a V,
    account_binding: &'a LiveAccountBindingAudit,
    custody_wallet: &'a str,
}

fn recovery_authorization(
    state: &FanoutState,
    account_id: &AccountId,
    frozen_binding: &CredentialBindingIdentity,
    now: OffsetDateTime,
) -> Result<RecoveryAuthorization, FanoutError> {
    if state.config.shutdown.phase() >= ShutdownPhase::StopProducers {
        return Ok(RecoveryAuthorization::Pause);
    }
    let snapshot = state.config.live_accounts.snapshot();
    if !snapshot.is_fresh(now.unix_timestamp()) {
        let account = snapshot
            .accounts
            .iter()
            .find(|account| account.account_id == *account_id);
        return Ok(RecoveryAuthorization::PauseControl(
            snapshot.control_observation(account, now.unix_timestamp()),
        ));
    }
    let Some(mut account) = snapshot
        .accounts
        .iter()
        .find(|account| account.account_id == *account_id)
        .cloned()
    else {
        return Ok(RecoveryAuthorization::Terminal {
            failure: pe_execution_core::LiveOrderPreparationFailure::RecoveryAdmissionExpired,
            control: Some(snapshot.control_observation(None, now.unix_timestamp())),
        });
    };
    if account.requested_live_mode != "live_tiny"
        || account.effective_live_mode != "live_tiny"
        || !account.is_armed()
    {
        return Ok(RecoveryAuthorization::Terminal {
            failure: pe_execution_core::LiveOrderPreparationFailure::RecoveryAdmissionExpired,
            control: Some(snapshot.control_observation(Some(&account), now.unix_timestamp())),
        });
    }
    let binding = if snapshot.credential_metadata_available {
        account
            .credential_binding
            .as_ref()
            .map(|(version, key_id)| CredentialBindingIdentity {
                version: *version,
                key_id: key_id.clone(),
            })
    } else {
        // Frozen pending work can verify this binding by its direct credential read.
        Some(frozen_binding.clone())
    };
    let Some(binding) = binding else {
        return Ok(RecoveryAuthorization::Terminal {
            failure: pe_execution_core::LiveOrderPreparationFailure::RecoveryCredentialChanged,
            control: None,
        });
    };
    if binding != *frozen_binding {
        return Ok(RecoveryAuthorization::Terminal {
            failure: pe_execution_core::LiveOrderPreparationFailure::RecoveryCredentialChanged,
            control: None,
        });
    }
    if !snapshot.credential_metadata_available {
        account.credential_binding = Some((frozen_binding.version, frozen_binding.key_id.clone()));
    }
    let redemption_closed = sync_live(state)?.view(account_id)?.is_some_and(|view| {
        view.financial
            .main
            .redemption_attempts
            .as_map()
            .values()
            .any(|attempt| redemption_posture(&attempt.state).closes_new_buy_admission)
    });
    if state.closures.reason(account_id.as_str()).is_some()
        || redemption_closed
        || global_risk_halt_active(state, pe_risk_engine::DrawdownPolicy::KillOnly)?
    {
        return Ok(RecoveryAuthorization::Pause);
    }
    Ok(RecoveryAuthorization::Ready {
        mode: LiveModeSnapshot {
            requested: mode_value(&account.requested_live_mode),
            effective: mode_value(&account.effective_live_mode),
        },
        account,
        binding,
    })
}

fn record_approved_recovery_pause(
    state: &FanoutState,
    target: &DispatchTargetRow,
    control: pe_execution_core::live_journal::LiveControlObservation,
) -> Result<(), FanoutError> {
    record_approved_recovery_pause_in_journal(&state.config.journal, target, control)
}

fn record_approved_recovery_pause_in_journal(
    journal: &LiveJournal,
    target: &DispatchTargetRow,
    control: pe_execution_core::live_journal::LiveControlObservation,
) -> Result<(), FanoutError> {
    use pe_execution_core::live_journal::{LiveTargetControlAudit, LiveTargetControlOutcome};
    let account_id = AccountId::new(&target.account_id)
        .map_err(|error| FanoutError::Signal(error.to_string()))?;
    let prior = journal.last_approved_recovery_pause(&account_id, &target.dispatch_id)?;
    if prior
        .as_ref()
        .is_some_and(|previous| same_control_state(&previous.control, &control))
    {
        return Ok(());
    }
    let audit = LiveTargetControlAudit {
        dispatch_id: target.dispatch_id.clone(),
        account_id: account_id.clone(),
        exec_rank: u64::try_from(target.exec_rank)
            .map_err(|_| FanoutError::Signal("negative target rank".to_owned()))?,
        control,
        outcome: LiveTargetControlOutcome::Pause,
    };
    if !audit.valid() {
        return Err(FanoutError::Signal(
            "invalid approved recovery control pause".to_owned(),
        ));
    }
    let now = OffsetDateTime::from_unix_timestamp(audit.control.decided_at_unix)
        .map_err(|error| FanoutError::Signal(error.to_string()))?;
    journal.append(
        account_id,
        now,
        LiveJournalPayload::ApprovedRecoveryControlPause(Box::new(audit)),
    )?;
    Ok(())
}

async fn fresh_recovery_venue_gate<V, C>(
    state: &mut FanoutState,
    account_id: &AccountId,
    frozen_binding: &CredentialBindingIdentity,
    route: PolymarketBuyRoute,
    venue_context: &RecoveryVenueContext<'_, V>,
    clock: C,
) -> Result<RecoveryVenueGate, FanoutError>
where
    V: LiveOrderVenue,
    C: Fn() -> OffsetDateTime + Copy + Send + Sync,
{
    let account_state = match venue_context
        .venue
        .read_balance_and_allowance_for_route(route)
        .await
    {
        Ok(account_state) => account_state,
        Err(_) => {
            return match recovery_authorization(state, account_id, frozen_binding, clock())? {
                RecoveryAuthorization::Ready { .. } => Ok(RecoveryVenueGate::MarkUnavailable),
                control => Ok(RecoveryVenueGate::Control(control)),
            };
        }
    };
    let reconciliation_at = clock();
    let authorization =
        recovery_authorization(state, account_id, frozen_binding, reconciliation_at)?;
    let RecoveryAuthorization::Ready { account, .. } = &authorization else {
        return Ok(RecoveryVenueGate::Control(authorization));
    };
    if ensure_live_portfolio_marks_at(
        state,
        account,
        &account_state,
        venue_context.account_binding,
        venue_context.custody_wallet,
        reconciliation_at,
    )
    .await
        != CheckOutcome::Pass
    {
        return match recovery_authorization(state, account_id, frozen_binding, clock())? {
            RecoveryAuthorization::Ready { .. } => Ok(RecoveryVenueGate::MarkUnavailable),
            control => Ok(RecoveryVenueGate::Control(control)),
        };
    }
    match recovery_authorization(state, account_id, frozen_binding, clock())? {
        RecoveryAuthorization::Ready { mode, binding, .. } => {
            Ok(RecoveryVenueGate::Ready(RecoveryExecutionState {
                mode,
                binding,
                account_state,
            }))
        }
        control => Ok(RecoveryVenueGate::Control(control)),
    }
}

fn terminalize_unprepared_recovery(
    state: &FanoutState,
    target: &DispatchTargetRow,
    identity: LiveOrderIdentity,
    failure: pe_execution_core::LiveOrderPreparationFailure,
    control: Option<pe_execution_core::live_journal::LiveControlObservation>,
    now: OffsetDateTime,
) -> Result<(), FanoutError> {
    let reason = failure.terminal_reason(control.is_some());
    let now = control
        .as_ref()
        .and_then(|control| OffsetDateTime::from_unix_timestamp(control.decided_at_unix).ok())
        .unwrap_or(now);
    state.config.journal.append(
        AccountId::new(&target.account_id)
            .map_err(|error| FanoutError::Signal(error.to_string()))?,
        now,
        LiveJournalPayload::OrderPreparationFailed(Box::new(
            pe_execution_core::LiveOrderPreparationFailedAudit {
                identity,
                failure,
                control,
            },
        )),
    )?;
    terminalize(state, target, reason, now)
}

async fn run_recovery_pass<C>(
    state: &mut FanoutState,
    clock: C,
    resume_approved_admissions: bool,
) -> Result<(), FanoutError>
where
    C: Fn() -> OffsetDateTime + Copy + Send + Sync,
{
    let pass_started_at = clock();
    let mut freeze = false;
    let inventory = verified_recovery_inventory(state)?;
    reconcile_terminal_recovery_work(state, &inventory, clock())?;
    let LiveRecoveryInventory {
        approved_admissions,
        open_orders,
        ..
    } = inventory;
    let (finality_orders, recoverable_orders): (Vec<_>, Vec<_>) = open_orders
        .into_iter()
        .partition(|order| !order.transaction_hashes.is_empty());
    for pending in approved_admissions
        .into_iter()
        .filter(|_| resume_approved_admissions)
    {
        let recovery_check_at = clock();
        let target = state
            .config
            .paper_state
            .dispatch_targets(&pending.admission.identity.dispatch_id)?
            .into_iter()
            .find(|target| target.account_id == pending.account_id.as_str())
            .ok_or_else(|| FanoutError::Signal("approved recovery target is missing".to_owned()))?;
        if target.state != "pending"
            || target.credential_bundle_version != pending.admission.frozen_binding.version
            || target.credential_key_id != pending.admission.frozen_binding.key_id
        {
            return Err(FanoutError::Signal(
                "approved recovery target contradicts frozen admission".to_owned(),
            ));
        }
        match recovery_authorization(
            state,
            &pending.account_id,
            &pending.admission.frozen_binding,
            recovery_check_at,
        )? {
            RecoveryAuthorization::Ready { .. } => {}
            RecoveryAuthorization::Pause => {
                freeze = true;
                continue;
            }
            RecoveryAuthorization::PauseControl(control) => {
                record_approved_recovery_pause(state, &target, control)?;
                freeze = true;
                continue;
            }
            RecoveryAuthorization::Terminal { failure, control } => {
                terminalize_unprepared_recovery(
                    state,
                    &target,
                    pending.admission.identity.clone(),
                    failure,
                    control,
                    recovery_check_at,
                )?;
                continue;
            }
        }
        let preparation_check_at = clock();
        let recovery_price_expired = risk_price_expired(
            state,
            &pending.admission.economic.risk,
            preparation_check_at,
        )?;
        let recovery_risk_failure =
            if risk_day_changed(&pending.admission.economic.risk, preparation_check_at) {
                Some(pe_execution_core::LiveOrderPreparationFailure::PrePostRiskDayChanged)
            } else if recovery_price_expired {
                Some(pe_execution_core::LiveOrderPreparationFailure::PrePostRiskPriceExpired)
            } else {
                None
            };
        if let Some(failure) = recovery_risk_failure {
            state.config.journal.append(
                pending.account_id.clone(),
                preparation_check_at,
                LiveJournalPayload::OrderPreparationFailed(Box::new(
                    pe_execution_core::LiveOrderPreparationFailedAudit {
                        identity: pending.admission.identity.clone(),
                        failure,
                        control: None,
                    },
                )),
            )?;
            state.config.paper_state.set_dispatch_target_state(
                &target.dispatch_id,
                &target.account_id,
                "terminal",
                Some(failure.terminal_reason(false)),
                preparation_check_at.unix_timestamp(),
            )?;
            continue;
        }
        let credentials = match credentials_for_target(state, &target).await {
            CredentialLoad::Ready(credentials) => credentials,
            CredentialLoad::Changed => {
                let failed_at = clock();
                state.config.journal.append(
                    pending.account_id.clone(),
                    failed_at,
                    LiveJournalPayload::OrderPreparationFailed(Box::new(
                        pe_execution_core::LiveOrderPreparationFailedAudit {
                            identity: pending.admission.identity.clone(),
                            failure:
                                pe_execution_core::LiveOrderPreparationFailure::RecoveryCredentialChanged,
                            control: None,
                        },
                    )),
                )?;
                state.config.paper_state.set_dispatch_target_state(
                    &target.dispatch_id,
                    &target.account_id,
                    "terminal",
                    Some(
                        pe_execution_core::LiveOrderPreparationFailure::RecoveryCredentialChanged
                            .terminal_reason(false),
                    ),
                    failed_at.unix_timestamp(),
                )?;
                continue;
            }
            CredentialLoad::Transient(_) => {
                freeze = true;
                continue;
            }
        };
        match recovery_authorization(
            state,
            &pending.account_id,
            &pending.admission.frozen_binding,
            clock(),
        )? {
            RecoveryAuthorization::Ready { .. } => {}
            RecoveryAuthorization::Pause => {
                freeze = true;
                continue;
            }
            RecoveryAuthorization::PauseControl(control) => {
                record_approved_recovery_pause(state, &target, control)?;
                freeze = true;
                continue;
            }
            RecoveryAuthorization::Terminal { failure, control } => {
                terminalize_unprepared_recovery(
                    state,
                    &target,
                    pending.admission.identity.clone(),
                    failure,
                    control,
                    clock(),
                )?;
                continue;
            }
        }
        let venue =
            match PolymarketLiveVenue::from_credentials(&credentials, &state.config.clob_base_url)
                .await
            {
                Ok(venue) => venue.with_order_clock(state.clock.clone()),
                Err(_) => {
                    freeze = true;
                    continue;
                }
            };
        match recovery_authorization(
            state,
            &pending.account_id,
            &pending.admission.frozen_binding,
            clock(),
        )? {
            RecoveryAuthorization::Ready { .. } => {}
            RecoveryAuthorization::Pause => {
                freeze = true;
                continue;
            }
            RecoveryAuthorization::PauseControl(control) => {
                record_approved_recovery_pause(state, &target, control)?;
                freeze = true;
                continue;
            }
            RecoveryAuthorization::Terminal { failure, control } => {
                terminalize_unprepared_recovery(
                    state,
                    &target,
                    pending.admission.identity.clone(),
                    failure,
                    control,
                    clock(),
                )?;
                continue;
            }
        }
        let custody_wallet = venue.deposit_wallet();
        let venue_context = RecoveryVenueContext {
            venue: &venue,
            account_binding: venue.account_binding(),
            custody_wallet: &custody_wallet,
        };
        let route = current_live_route(state, &pending.admission.economic)?;
        let execution = match fresh_recovery_venue_gate(
            state,
            &pending.account_id,
            &pending.admission.frozen_binding,
            route,
            &venue_context,
            clock,
        )
        .await?
        {
            RecoveryVenueGate::Ready(execution) => execution,
            RecoveryVenueGate::Control(RecoveryAuthorization::Terminal { failure, control }) => {
                terminalize_unprepared_recovery(
                    state,
                    &target,
                    pending.admission.identity.clone(),
                    failure,
                    control,
                    clock(),
                )?;
                continue;
            }
            RecoveryVenueGate::Control(RecoveryAuthorization::PauseControl(control)) => {
                record_approved_recovery_pause(state, &target, control)?;
                freeze = true;
                continue;
            }
            RecoveryVenueGate::Control(_) | RecoveryVenueGate::MarkUnavailable => {
                freeze = true;
                continue;
            }
        };
        // Control and authorization outcomes above record without copy evidence; only an
        // actual submission needs the verified copy deadline.
        let copy_deadline = match approved_recovery_copy_deadline(state, &pending) {
            Ok(deadline) => deadline,
            Err(reason) => {
                warn!(account_id = %target.account_id, dispatch_id = %target.dispatch_id, reason, "Approved recovery has no verified copy deadline; target remains pending");
                freeze = true;
                continue;
            }
        };
        if resume_approved_with_venue(
            state,
            &target,
            pending,
            execution,
            copy_deadline,
            &venue_context,
            clock,
        )
        .await?
        {
            freeze = true;
        }
    }
    let snapshot = state.config.live_accounts.snapshot();
    for order in recoverable_orders.into_iter() {
        let Some(prepared) = order.prepared else {
            freeze = true;
            continue;
        };
        let target = DispatchTargetRow {
            dispatch_id: order.inventory.identity.dispatch_id,
            account_id: order.inventory.account_id.as_str().to_owned(),
            exec_rank: 0,
            credential_bundle_version: prepared.frozen_binding.version,
            credential_key_id: prepared.frozen_binding.key_id.clone(),
            state: "submitted".to_owned(),
            terminal_reason: None,
            updated_at_unix: pass_started_at.unix_timestamp(),
        };
        let context = snapshot
            .accounts
            .iter()
            .find(|account| account.account_id == order.inventory.account_id);
        if recover_in_flight_target(state, &target, context, clock()).await?
            == PassControl::FreezePass
        {
            freeze = true;
        }
    }
    let seeds = state
        .config
        .paper_state
        .unfinalized_ready_dispatch_seeds()?;

    // One Polygon batch shares chain identity, finalized head, receipts, and canonical blocks
    // across every authenticated target relevant to this recovery pass.
    let mut finality_targets = Vec::new();
    let mut pending = Vec::new();
    let nonterminal_targets = nonterminal_dispatch_targets_for_seeds(state, &seeds)?;
    for order in finality_orders {
        let Some(prepared) = order.prepared else {
            freeze = true;
            continue;
        };
        if order.transaction_hashes.is_empty() {
            continue;
        }
        let target = nonterminal_targets
            .iter()
            .find(|target| {
                target.account_id == order.inventory.account_id.as_str()
                    && target.dispatch_id == order.inventory.identity.dispatch_id
            })
            .cloned();
        pending.push(PendingOrderFinality {
            prepared_journal_seq: order.inventory.prepared_journal_seq,
            prepared,
            transaction_hashes: order.transaction_hashes,
            immutable_receipts: order.immutable_receipts,
        });
        finality_targets.push((order.inventory.account_id, target));
    }
    let results = collect_order_finality(&state.polygon_receipt_rpc, pending).await;
    for ((account_id, target), result) in finality_targets.into_iter().zip(results) {
        let result_at = clock();
        match append_order_finality_result(
            state.config.journal.as_ref(),
            account_id.clone(),
            result_at,
            result,
        )? {
            FinalityJournalEffect::Pending => {
                if let Some(target) = &target {
                    state.config.paper_state.set_dispatch_target_state(
                        &target.dispatch_id,
                        &target.account_id,
                        "submitted",
                        None,
                        result_at.unix_timestamp(),
                    )?;
                }
            }
            FinalityJournalEffect::Conflict => {
                if let Some(target) = &target {
                    state.config.paper_state.set_dispatch_target_state(
                        &target.dispatch_id,
                        &target.account_id,
                        "ambiguous",
                        Some("polygon_finality_conflict"),
                        result_at.unix_timestamp(),
                    )?;
                }
                freeze = true;
            }
            FinalityJournalEffect::Finalized => {
                if let Some(target) = &target {
                    terminalize(state, target, "filled", result_at)?;
                }
                let snapshot = state.config.live_accounts.snapshot();
                if let Some(account) = snapshot
                    .accounts
                    .iter()
                    .find(|account| account.account_id == account_id)
                {
                    reconcile_account_projection(state, &account.account_id, result_at).await;
                }
            }
        }
    }
    for seed in &seeds {
        state
            .config
            .paper_state
            .finalize_dispatch_if_terminal(&seed.dispatch_id, clock().unix_timestamp())?;
    }
    if freeze {
        warn!("one or more live targets remain frozen after recovery");
    }
    Ok(())
}

async fn ensure_target_membership(
    state: &FanoutState,
    admission: &LiveAdmissionArtifactAudit,
) -> bool {
    let condition = &admission.market.condition_id.0;
    let acquire = async {
        if let Some(membership) = state.config.paper_state.market_membership(condition)? {
            return Ok::<_, anyhow::Error>(membership != pe_paper_state::MarketMembership::Absent);
        }
        if let Ok(envelope) = state
            .config
            .source_receipts
            .source_envelope(admission.receipts.clob_long)
            && envelope.source_id.0 == CLOB_LONG_MARKET_SOURCE_ID
            && envelope.schema_version == LIVE_MARKET_SCHEMA_VERSION
            && envelope.parser_version == LIVE_MARKET_PARSER_VERSION
            && envelope.content_type == ContentType::Json
            && let Ok(market) = parse_clob_market(&envelope.payload)
            && market.condition_id.as_deref() == Some(condition.as_str())
        {
            crate::market_membership::record_market_membership(
                &state.config.paper_state,
                condition,
                market.neg_risk_market_id.as_deref(),
            )?;
            return Ok(true);
        }
        let membership = crate::market_membership::fetch_market_membership(
            &state.config.paper_state,
            &state.config.clob_base_url,
            &pe_source_polymarket_public::ReqwestFetcher::new(state.config.http.clone()),
            &state.config.source_log,
            condition,
        )
        .await?;
        Ok(membership != pe_paper_state::MarketMembership::Absent)
    }
    .await;
    match acquire {
        Ok(known) => known,
        Err(error) => {
            warn!(%error, %condition, "target membership unavailable; submission paused");
            false
        }
    }
}

fn submit_target_unless_scope_dropped(
    state: &FanoutState,
    target: &DispatchTargetRow,
    identity: &LiveOrderIdentity,
    now: OffsetDateTime,
) -> Result<bool, FanoutError> {
    let projection = identity
        .fill_projection
        .as_deref()
        .ok_or_else(|| FanoutError::Signal("live fill projection is missing".to_owned()))?;
    let source_trade_id = projection
        .source_trade_id
        .as_ref()
        .ok_or_else(|| FanoutError::Signal("live source trade identity is missing".to_owned()))?;
    let row = state
        .config
        .paper_state
        .decision_pending_for(&SourceTradeId(source_trade_id.clone()))?
        .ok_or_else(|| FanoutError::Signal("decision continuation is missing".to_owned()))?;
    let membership = state
        .config
        .paper_state
        .market_membership(&projection.market_id)?;
    let group = match &membership {
        Some(pe_paper_state::MarketMembership::Grouped(group)) => Some(group.as_str()),
        Some(pe_paper_state::MarketMembership::Ungrouped) => None,
        _ => {
            return Err(FanoutError::Signal(
                "target membership is missing".to_owned(),
            ));
        }
    };
    let submitted = state
        .config
        .paper_state
        .submit_dispatch_target_unless_scope_dropped(
            target,
            &row.wallet,
            &projection.market_id,
            group,
            row.source_epoch,
            now.unix_timestamp(),
        )?;
    if !submitted {
        state
            .config
            .paper_state
            .record_scope_drop_boundary(now.unix_timestamp())?;
    }
    Ok(submitted)
}

async fn resume_approved_with_venue<V, C>(
    state: &mut FanoutState,
    target: &DispatchTargetRow,
    pending: pe_execution_core::live_journal::ApprovedAdmissionRecoveryEntry,
    execution: RecoveryExecutionState,
    copy_deadline: Option<OffsetDateTime>,
    venue_context: &RecoveryVenueContext<'_, V>,
    clock: C,
) -> Result<bool, FanoutError>
where
    V: LiveOrderVenue,
    C: Fn() -> OffsetDateTime + Copy + Send + Sync,
{
    let route = current_live_route(state, &pending.admission.economic)?;
    let journal = state.config.journal.clone();
    let executor = LiveExecutor::new(venue_context.venue, journal.as_ref());
    let preparation_check_at = clock();
    if economic_book_receipt_is_stale(state, &pending.admission.economic, preparation_check_at)? {
        terminalize_unprepared_recovery(
            state,
            target,
            pending.admission.identity.clone(),
            pe_execution_core::LiveOrderPreparationFailure::PrePostLadderExpired,
            None,
            preparation_check_at,
        )?;
        return Ok(false);
    }
    if !ensure_target_membership(state, &pending.admission.economic.admission).await {
        return Ok(false);
    }
    match executor
        .resume_approved_admission_with_clock(
            pending.account_id,
            pending.admission,
            execution.mode,
            execution.binding,
            execution.account_state,
            Some(route),
            clock,
        )
        .await?
    {
        LivePrepareResult::Terminal(outcome) => {
            persist_outcome(state, target, &outcome, clock())?;
            Ok(false)
        }
        LivePrepareResult::Prepared(prepared) => {
            let authorization_check_at = clock();
            let initial_authorization = recovery_authorization(
                state,
                prepared.account_id(),
                &prepared.audit().frozen_binding,
                authorization_check_at,
            )?;
            if !matches!(initial_authorization, RecoveryAuthorization::Ready { .. }) {
                terminalize_prepared_authorization(
                    state,
                    target,
                    &executor,
                    prepared,
                    initial_authorization,
                    authorization_check_at,
                )?;
                return Ok(false);
            }
            let execution = match fresh_recovery_venue_gate(
                state,
                prepared.account_id(),
                &prepared.audit().frozen_binding,
                route,
                venue_context,
                clock,
            )
            .await?
            {
                RecoveryVenueGate::Ready(execution) => execution,
                RecoveryVenueGate::Control(control) => {
                    let failed_at = clock();
                    terminalize_prepared_authorization(
                        state, target, &executor, prepared, control, failed_at,
                    )?;
                    return Ok(false);
                }
                RecoveryVenueGate::MarkUnavailable => {
                    let failed_at = clock();
                    let outcome = executor.terminalize_prepared(
                        prepared,
                        failed_at,
                        pe_execution_core::LiveOrderPreparationFailure::PrePostMarkUnavailable,
                    )?;
                    persist_outcome(state, target, &outcome, failed_at)?;
                    return Ok(false);
                }
            };
            let post_check_at = clock();
            let risk_price_expired =
                prepared_risk_price_expired(state, prepared.audit(), post_check_at)?;
            let failure = if prepared_risk_day_changed(prepared.audit(), post_check_at) {
                Some(pe_execution_core::LiveOrderPreparationFailure::PrePostRiskDayChanged)
            } else if risk_price_expired {
                Some(pe_execution_core::LiveOrderPreparationFailure::PrePostRiskPriceExpired)
            } else if !prepared_admission_is_approved_at(prepared.audit(), post_check_at)
                || !prepared_admission_is_approved_with_fresh_account_at(
                    prepared.audit(),
                    &execution,
                    post_check_at,
                )?
            {
                Some(pe_execution_core::LiveOrderPreparationFailure::PrePostAdmissionExpired)
            } else {
                None
            };
            if let Some(failure) = failure {
                let outcome = executor.terminalize_prepared(prepared, post_check_at, failure)?;
                persist_outcome(state, target, &outcome, post_check_at)?;
                return Ok(false);
            }
            let final_authorization = recovery_authorization(
                state,
                prepared.account_id(),
                &prepared.audit().frozen_binding,
                clock(),
            )?;
            if !matches!(final_authorization, RecoveryAuthorization::Ready { .. }) {
                let failed_at = clock();
                terminalize_prepared_authorization(
                    state,
                    target,
                    &executor,
                    prepared,
                    final_authorization,
                    failed_at,
                )?;
                return Ok(false);
            }
            let final_post_check_at = clock();
            if prepared_ladder_is_stale(state, prepared.audit(), final_post_check_at)? {
                let outcome = executor.terminalize_prepared(
                    prepared,
                    final_post_check_at,
                    pe_execution_core::LiveOrderPreparationFailure::PrePostLadderExpired,
                )?;
                persist_outcome(state, target, &outcome, final_post_check_at)?;
                return Ok(false);
            }
            let (control, latest_at, submitted) =
                state.config.live_accounts.with_publication(|| {
                    let latest = state.config.live_accounts.snapshot();
                    let latest_at = clock();
                    let latest_account = latest
                        .accounts
                        .iter()
                        .find(|row| row.account_id == *prepared.account_id());
                    let control =
                        latest.control_observation(latest_account, latest_at.unix_timestamp());
                    let submitted = control.permits_mode()
                        && submit_target_unless_scope_dropped(
                            state,
                            target,
                            &prepared.audit().identity,
                            latest_at,
                        )?;
                    Ok::<_, FanoutError>((control, latest_at, submitted))
                })?;
            if !control.permits_mode() {
                let authorization = if control.unavailable() {
                    RecoveryAuthorization::PauseControl(control)
                } else {
                    RecoveryAuthorization::Terminal {
                        failure: pe_execution_core::LiveOrderPreparationFailure::PrePostNotArmed,
                        control: Some(control),
                    }
                };
                terminalize_prepared_authorization(
                    state,
                    target,
                    &executor,
                    prepared,
                    authorization,
                    latest_at,
                )?;
                return Ok(false);
            }
            if !submitted {
                let outcome = executor.terminalize_prepared(
                    prepared,
                    latest_at,
                    pe_execution_core::LiveOrderPreparationFailure::PrePostScopeDropped,
                )?;
                persist_outcome(state, target, &outcome, latest_at)?;
                return Ok(false);
            }
            let outcome =
                post_prepared_target(state, target, &executor, prepared, copy_deadline, clock)
                    .await?;
            let transition = outcome_transition(&outcome);
            Ok(transition.freeze)
        }
    }
}

fn terminalize_prepared_authorization<V: LiveOrderVenue>(
    state: &FanoutState,
    target: &DispatchTargetRow,
    executor: &LiveExecutor<'_, V>,
    prepared: pe_execution_core::PreparedLiveOrder<V::Submission>,
    authorization: RecoveryAuthorization,
    now: OffsetDateTime,
) -> Result<(), FanoutError> {
    let control_failure = match &authorization {
        RecoveryAuthorization::PauseControl(control) => Some((
            pe_execution_core::LiveOrderPreparationFailure::PrePostControlUnavailable,
            control.clone(),
        )),
        RecoveryAuthorization::Terminal {
            control: Some(control),
            ..
        } => Some((
            pe_execution_core::LiveOrderPreparationFailure::PrePostNotArmed,
            control.clone(),
        )),
        _ => None,
    };
    if let Some((failure, control)) = control_failure {
        let at = OffsetDateTime::from_unix_timestamp(control.decided_at_unix)
            .map_err(|error| FanoutError::Signal(error.to_string()))?;
        let outcome = executor.terminalize_prepared_with_control(prepared, at, failure, control)?;
        persist_outcome(state, target, &outcome, at)?;
    } else {
        let failure = match authorization {
            RecoveryAuthorization::Terminal { failure, .. } => failure,
            _ => pe_execution_core::LiveOrderPreparationFailure::PrePostAdmissionExpired,
        };
        let outcome = executor.terminalize_prepared(prepared, now, failure)?;
        persist_outcome(state, target, &outcome, now)?;
    }
    Ok(())
}

#[derive(Deserialize)]
struct FrozenSignal {
    schema_version: u16,
    signal: LeaderSignal,
    observation: ObservationEvidence,
    #[serde(default)]
    control_journal_seq: Option<u64>,
}

fn parse_frozen_signal(seed: &DispatchSeedRow) -> Result<FrozenSignal, FanoutError> {
    let value: serde_json::Value = serde_json::from_str(&seed.signal_json)
        .map_err(|error| FanoutError::Signal(error.to_string()))?;
    if value
        .get("schema_version")
        .and_then(serde_json::Value::as_u64)
        == Some(1)
        && value
            .get("observation")
            .is_none_or(serde_json::Value::is_null)
    {
        return Err(FanoutError::Signal(
            "schema-one live dispatch seed lacks observation evidence; activation requires no open live work"
                .to_owned(),
        ));
    }
    let frozen: FrozenSignal =
        serde_json::from_value(value).map_err(|error| FanoutError::Signal(error.to_string()))?;
    if frozen.schema_version != 1 {
        return Err(FanoutError::Signal("unsupported schema version".to_owned()));
    }
    Ok(frozen)
}

fn verify_seed_control_reference(
    state: &FanoutState,
    seed: &DispatchSeedRow,
    targets: &[DispatchTargetRow],
    journal_seq: Option<u64>,
) -> Result<(), FanoutError> {
    for target in targets.iter().filter(|target| target.state == "terminal") {
        verify_terminal_pending_control(state, target)?;
    }
    let Some(journal_seq) = journal_seq else {
        return Ok(()); // Historical seed predating control records.
    };
    let recorded = state
        .config
        .journal
        .staged_dispatch_control(journal_seq, &seed.dispatch_id)?
        .ok_or_else(|| {
            FanoutError::Signal("dispatch control journal reference is missing".to_owned())
        })?;
    if recorded.targets.len() != targets.len()
        || recorded.targets.iter().zip(targets).any(|(audit, target)| {
            audit.account_id.as_str() != target.account_id
                || i64::try_from(audit.exec_rank).ok() != Some(target.exec_rank)
                || audit.frozen_binding.version != target.credential_bundle_version
                || audit.frozen_binding.key_id != target.credential_key_id
        })
    {
        return Err(FanoutError::Signal(
            "dispatch targets contradict selected control record".to_owned(),
        ));
    }
    Ok(())
}

async fn process_target(
    state: &mut FanoutState,
    seed: &DispatchSeedRow,
    target: &DispatchTargetRow,
    signal: &LeaderSignal,
    observation: &ObservationEvidence,
    now: OffsetDateTime,
) -> Result<PassControl, FanoutError> {
    // The pass reads time only from the fanout clock, the wall clock outside tests.
    let clock = Arc::clone(&state.clock);
    if pending_control_history(state, target)?.iter().any(|audit| {
        audit.outcome == pe_execution_core::live_journal::LiveTargetControlOutcome::NotArmed
    }) {
        terminalize(state, target, "not_armed", now)?;
        return Ok(PassControl::Continue);
    }
    let accounts = state.config.live_accounts.snapshot();
    let account = accounts
        .accounts
        .iter()
        .find(|account| account.account_id.as_str() == target.account_id);
    let fresh = accounts.is_fresh(now.unix_timestamp());
    let closure_reason = state.closures.reason(&target.account_id);
    let class = classify_target(
        &target.state,
        fresh,
        account.is_some_and(AccountContext::is_armed),
        closure_reason.is_some(),
    );
    match class {
        TargetClass::RecoverInFlight => {
            // With no fresh account context the pass reconciles the order state only.
            let context = if fresh { account } else { None };
            return recover_in_flight_target(state, target, context, now).await;
        }
        TargetClass::PauseStale => {
            record_pending_control(
                state,
                target,
                accounts.control_observation(account, now.unix_timestamp()),
                pe_execution_core::live_journal::LiveTargetControlOutcome::Pause,
                now,
            )?;
            warn!(account_id = %target.account_id, "live accounts snapshot is stale; pending target paused");
            return Ok(PassControl::StopSeed);
        }
        TargetClass::NotArmed => {
            record_pending_control(
                state,
                target,
                accounts.control_observation(account, now.unix_timestamp()),
                pe_execution_core::live_journal::LiveTargetControlOutcome::NotArmed,
                now,
            )?;
            terminalize(state, target, "not_armed", now)?;
            return Ok(PassControl::Continue);
        }
        TargetClass::PauseClosed => {
            let reason = closure_reason.unwrap_or_default();
            info!(account_id = %target.account_id, reason, "live target remains pending while account admission is closed");
            return Ok(PassControl::StopSeed);
        }
        TargetClass::Dispatch => {}
    }
    let Some(account) = account else {
        // Unreachable by classification (Dispatch requires an armed account); fail closed
        // without submitting.
        return Ok(PassControl::StopSeed);
    };

    let credentials = match credentials_for_target(state, target).await {
        CredentialLoad::Ready(credentials) => credentials,
        CredentialLoad::Changed => {
            terminalize(state, target, "credential_version_changed", clock())?;
            return Ok(PassControl::Continue);
        }
        CredentialLoad::Transient(reason) => {
            warn!(account_id = %target.account_id, reason, "live credential decrypt refused transiently; seed paused");
            return Ok(PassControl::StopSeed);
        }
    };
    let venue = match PolymarketLiveVenue::from_credentials(
        &credentials,
        &state.config.clob_base_url,
    )
    .await
    {
        Ok(venue) => venue.with_order_clock(state.clock.clone()),
        Err(error) => {
            warn!(account_id = %target.account_id, error = %error, "live V2 client construction failed; seed paused");
            return Ok(PassControl::StopSeed);
        }
    };

    let condition_id = PolymarketConditionId(signal.market_id.0.0.clone());
    let admission_started_at = clock();
    let mut admission = match state
        .admission
        .build_for_live(&condition_id, admission_started_at)
        .await
    {
        Ok(admission) => admission,
        Err(error) if admission_error_is_transient(&error) => {
            warn!(account_id = %target.account_id, error = %error, "live market evidence unavailable; seed paused");
            return Ok(PassControl::StopSeed);
        }
        Err(error) => {
            terminalize(state, target, admission_terminal_reason(&error), clock())?;
            return Ok(PassControl::Continue);
        }
    };
    let route = admission
        .market
        .buy_route
        .ok_or(ProjectionReducerError::InvalidBuyRoute)?;
    let token_id = match admission
        .market
        .ordered_outcome_token_ids
        .get(usize::from(signal.outcome_id.0))
        .cloned()
    {
        Some(token) => token,
        None => {
            terminalize(state, target, "outcome_not_binary", clock())?;
            return Ok(PassControl::Continue);
        }
    };

    let account_state = match venue.read_balance_and_allowance_for_route(route).await {
        Ok(account_state) => account_state,
        Err(_) => return Ok(PassControl::StopSeed),
    };
    if ensure_live_portfolio_marks(
        state,
        account,
        &account_state,
        venue.account_binding(),
        &venue.deposit_wallet(),
    )
    .await
        != CheckOutcome::Pass
    {
        warn!(account_id = %target.account_id, "pre-risk inventory reconciliation failed; seed paused");
        return Ok(PassControl::StopSeed);
    }
    if live_financial_posture(state, account, account_state.collateral_balance, false)
        != CheckOutcome::Pass
    {
        return Ok(PassControl::StopSeed);
    }
    let book = match state
        .config
        .book_fetcher
        .fetch_book_for_route(&condition_id.0, &token_id.0, Some(route))
        .await
    {
        Ok(book) => book,
        Err(crate::clob_book::ClobBookError::ProtocolVersion) => {
            terminalize(state, target, "market_evidence_invalid", clock())?;
            return Ok(PassControl::Continue);
        }
        Err(error) => {
            warn!(account_id = %target.account_id, error = %error, "fresh per-account ladder unavailable; seed paused");
            return Ok(PassControl::StopSeed);
        }
    };
    let Some(book_receipt) = book.source_receipt else {
        warn!(account_id = %target.account_id, "recorded /book receipt missing; seed paused");
        return Ok(PassControl::StopSeed);
    };
    let now_ms = unix_ms(clock());
    if pe_venue_polymarket::ladder_is_stale(now_ms, book.fetched_at_ms) {
        return Ok(PassControl::StopSeed);
    }
    let Some(ladder) = book.ladder() else {
        terminalize(state, target, "ladder_invalid", clock())?;
        return Ok(PassControl::Continue);
    };
    let Some(best_ask) = ladder.first().map(|ask| ask.price) else {
        terminalize(state, target, "ladder_empty", clock())?;
        return Ok(PassControl::Continue);
    };
    // The order is planned, signed and journaled on the walked book's tick (#881).
    let Some(order_tick) = book.order_tick(admission.market.minimum_tick_size) else {
        terminalize(state, target, "book_tick_inconsistent", clock())?;
        return Ok(PassControl::Continue);
    };
    admission.market.minimum_tick_size = order_tick;
    let settings = match fetch_account_settings(state, &target.account_id).await {
        Ok(settings) => settings,
        Err(reason) => {
            warn!(account_id = %target.account_id, reason, "live sizing settings unavailable; seed paused");
            return Ok(PassControl::StopSeed);
        }
    };
    let runtime = state.config.runtime_config.snapshot();
    let sizing = match settings.sizing_mode(runtime.sizing_mode) {
        Ok(sizing) => sizing,
        Err(reason) => {
            terminalize(state, target, reason, clock())?;
            return Ok(PassControl::Continue);
        }
    };
    let mut strategy_config = runtime.winner_follow_config();
    strategy_config.sizing_mode = sizing;
    let strategy = WinnerFollowStrategy::new(strategy_config.clone());
    let probability = probability_for(&state.config.live_watchlist, signal);
    let per_trade_cap_bps = strategy_config
        .per_trade_cap
        .resolve_bps(TradingMode::LiveTiny);
    let initial_risk = match live_risk_audit(
        state,
        account,
        Some(signal),
        CollateralAmount::ZERO,
        per_trade_cap_bps,
    )
    .await
    {
        Ok(risk) => risk,
        Err(reason) => {
            let decline = WinnerFollowError::RiskInputsUnavailable;
            let report = format!("{decline}: {reason}");
            warn!(account_id = %target.account_id, decline = %report, "live risk inputs unavailable; seed paused");
            return Ok(PassControl::StopSeed);
        }
    };
    if sync_live_risk_halts(state, account, &initial_risk).await? {
        return Ok(PassControl::StopSeed);
    }
    if let Err(error) = evaluate_live_candidate_at_price(
        &strategy,
        signal,
        best_ask,
        probability,
        initial_risk.snapshot.clone(),
        account_state.reconciled_free_collateral.to_decimal(),
    ) {
        terminalize(
            state,
            target,
            winner_follow_terminal_reason(&error),
            clock(),
        )?;
        return Ok(PassControl::Continue);
    }
    let minimum_price = parse_band_price(runtime.min_fill_price, Price::ZERO);
    let maximum_price = parse_band_price(runtime.max_fill_price, Price(Decimal::ONE));
    let (minimum_price, maximum_price) = match (minimum_price, maximum_price) {
        (Ok(minimum), Ok(maximum)) => (minimum, maximum),
        _ => {
            terminalize(state, target, "live_price_band_invalid", clock())?;
            return Ok(PassControl::Continue);
        }
    };
    let price_impact_cap_bps = runtime.price_impact_cap_bps;
    let ceiling =
        pe_execution_core::economic::current_book_impact_ceiling(best_ask, price_impact_cap_bps)
            .map_err(|error| FanoutError::Signal(error.to_string()))?;
    let policy_cap = collateral_cap(account_state.reconciled_free_collateral, per_trade_cap_bps)
        .ok_or_else(|| FanoutError::Signal("live per-trade cap arithmetic failed".to_owned()))?;
    let kelly_allocate = live_kelly_share_allocator(
        &strategy,
        signal,
        probability,
        &initial_risk.snapshot,
        account_state.reconciled_free_collateral.to_decimal(),
    );
    let requested_sizing = match strategy_config.sizing_mode {
        SizingMode::CashFraction { fraction } => {
            let derived = live_summary(state, &account.account_id)?;
            let baseline = derived.baseline_equity.ok_or_else(|| {
                FanoutError::Signal("live cash-fraction baseline missing".to_owned())
            })?;
            let budget = pe_strategy_winner_follow::cash_fraction_budget(
                fraction,
                account_state.reconciled_free_collateral.to_decimal(),
                baseline.to_decimal(),
            )
            .ok_or_else(|| {
                FanoutError::Signal("live cash-fraction budget arithmetic failed".to_owned())
            })?;
            BuySizing::Dollar {
                budget: CollateralAmount::from_decimal_exact(budget)
                    .map_err(|error| FanoutError::Signal(error.to_string()))?,
            }
        }
        SizingMode::Dollar { usd } => {
            let budget = CollateralAmount::from_decimal_exact(
                usd.round_dp_with_strategy(6, RoundingStrategy::ToNegativeInfinity),
            )
            .map_err(|error| FanoutError::Signal(error.to_string()))?;
            BuySizing::Dollar { budget }
        }
        SizingMode::Contract { contracts } => BuySizing::Contract { contracts },
        SizingMode::Kelly => BuySizing::Kelly {
            allocate: &kelly_allocate,
            slippage_rate: strategy_config.slippage_rate,
        },
    };
    let sized = match plan_sized_buy_for_route(
        &ladder,
        admission.fee_schedule,
        requested_sizing,
        &[account_state.reconciled_free_collateral, policy_cap],
        admission.market.minimum_order_size,
        admission.market.minimum_tick_size,
        minimum_price,
        maximum_price,
        Price::ONE,
        ceiling,
        Some(route),
    ) {
        Ok(plan) => plan,
        Err(error) => {
            terminalize(state, target, ladder_terminal_reason(&error), clock())?;
            return Ok(PassControl::Continue);
        }
    };
    let plan = sized.ladder;
    let proposed_debit = plan
        .worst_case_debit
        .checked_add(sized.reserve)
        .map_err(|error| FanoutError::Signal(error.to_string()))?;
    let account_state = match venue.read_balance_and_allowance_for_route(route).await {
        Ok(account_state) => account_state,
        Err(_) => return Ok(PassControl::StopSeed),
    };
    if live_financial_posture(state, account, account_state.collateral_balance, false)
        != CheckOutcome::Pass
    {
        return Ok(PassControl::StopSeed);
    }
    if ensure_live_portfolio_marks(
        state,
        account,
        &account_state,
        venue.account_binding(),
        &venue.deposit_wallet(),
    )
    .await
        != CheckOutcome::Pass
    {
        warn!(account_id = %target.account_id, "pre-prepare inventory reconciliation failed; seed paused");
        return Ok(PassControl::StopSeed);
    }
    let risk = match live_risk_audit(
        state,
        account,
        Some(signal),
        proposed_debit,
        per_trade_cap_bps,
    )
    .await
    {
        Ok(risk) => risk,
        Err(reason) => {
            let decline = WinnerFollowError::RiskInputsUnavailable;
            let report = format!("{decline}: {reason}");
            warn!(account_id = %target.account_id, decline = %report, "live risk inputs unavailable; seed paused");
            return Ok(PassControl::StopSeed);
        }
    };
    if sync_live_risk_halts(state, account, &risk).await? {
        return Ok(PassControl::StopSeed);
    }
    let identity = build_order_identity(
        seed,
        target,
        signal,
        &admission,
        &plan,
        book_receipt,
        &strategy_config,
    )?;
    let copy_deadline = match verified_live_copy_deadline(state, &target.account_id, &identity) {
        Ok(deadline) => deadline,
        Err(reason) => {
            warn!(account_id = %target.account_id, dispatch_id = %target.dispatch_id, reason, "verified copy deadline unavailable; target remains pending");
            return Ok(PassControl::StopSeed);
        }
    };
    let outcome_index = u8::try_from(signal.outcome_id.0)
        .map_err(|_| FanoutError::Signal("outcome index exceeds u8".to_owned()))?;
    let sizing_mode = match strategy_config.sizing_mode {
        SizingMode::CashFraction { .. } => SizingModeAudit::Dollar {
            usd: sized.budget.to_decimal(),
        },
        SizingMode::Kelly => SizingModeAudit::Kelly {
            fraction: strategy.effective_kelly_fraction(ExecutionMode::LiveTiny),
            probability,
        },
        SizingMode::Dollar { usd } => SizingModeAudit::Dollar { usd },
        SizingMode::Contract { contracts } => SizingModeAudit::Contract { contracts },
    };
    let economic = EconomicPrepared::compose_wire_two(EconomicInputs {
        market: pe_execution_core::MarketSelection {
            condition_id: admission.market.condition_id.clone(),
            outcome_index,
            token_id: token_id.clone(),
            side: Side::Buy,
            market_id: signal.market_id.to_string(),
        },
        admission: &admission,
        plan: &plan,
        book_receipt,
        observation: Some(observation.clone()),
        sizing_mode,
        budget: sized.budget,
        slippage_rate: strategy_config.slippage_rate,
        risk,
        cash_before: account_state.reconciled_free_collateral,
        price_impact_cap_bps,
        chase_ceiling: Price::ONE,
        band_floor: minimum_price,
        band_ceiling_exclusive: maximum_price,
        applied_configuration_hash: identity.config_hash.clone(),
    })
    .map_err(|error| FanoutError::Signal(error.to_string()))?;
    if let Err(decline) = evaluate_live_candidate_at_price(
        &strategy,
        signal,
        economic.sizing.all_in_price,
        probability,
        economic.risk.snapshot.clone(),
        account_state.reconciled_free_collateral.to_decimal(),
    ) {
        terminalize(
            state,
            target,
            winner_follow_terminal_reason(&decline),
            clock(),
        )?;
        return Ok(PassControl::Continue);
    }
    if global_risk_halt_active(state, economic.risk.snapshot.drawdown_policy)? {
        return Ok(PassControl::StopSeed);
    }
    let binding = CredentialBindingIdentity {
        version: target.credential_bundle_version,
        key_id: target.credential_key_id.clone(),
    };
    let mut request = pe_execution_core::LiveOrderRequest {
        target: FrozenLiveTarget {
            account_id: account.account_id.clone(),
            credential_binding: binding.clone(),
        },
        current_credential_binding: binding,
        mode: LiveModeSnapshot {
            requested: mode_value(&account.requested_live_mode),
            effective: mode_value(&account.effective_live_mode),
        },
        identity,
        condition_id,
        outcome_id: signal.outcome_id,
        token_id,
        admission,
        ladder: plan.clone(),
        economic,
    };
    let prepare_check_at = clock();
    let prepare_price_expired =
        risk_price_expired(state, &request.economic.risk, prepare_check_at)?;
    if risk_day_changed(&request.economic.risk, prepare_check_at) || prepare_price_expired {
        if ensure_live_portfolio_marks(
            state,
            account,
            &account_state,
            venue.account_binding(),
            &venue.deposit_wallet(),
        )
        .await
            != CheckOutcome::Pass
        {
            warn!(account_id = %target.account_id, "boundary refresh inventory reconciliation failed; seed paused");
            return Ok(PassControl::StopSeed);
        }
        let refreshed = match live_risk_audit(
            state,
            account,
            Some(signal),
            proposed_debit,
            per_trade_cap_bps,
        )
        .await
        {
            Ok(risk) => risk,
            Err(reason) => {
                warn!(account_id = %target.account_id, decline = %reason, "boundary refresh risk inputs unavailable; seed paused");
                return Ok(PassControl::StopSeed);
            }
        };
        if sync_live_risk_halts(state, account, &refreshed).await? {
            return Ok(PassControl::StopSeed);
        }
        if let Err(decline) = evaluate_live_candidate_at_price(
            &strategy,
            signal,
            request.economic.sizing.all_in_price,
            probability,
            refreshed.snapshot.clone(),
            account_state.reconciled_free_collateral.to_decimal(),
        ) {
            terminalize(
                state,
                target,
                winner_follow_terminal_reason(&decline),
                clock(),
            )?;
            return Ok(PassControl::Continue);
        }
        request.economic.risk = refreshed;
    }
    let final_prepare_check_at = clock();
    let final_prepare_price_expired =
        risk_price_expired(state, &request.economic.risk, final_prepare_check_at)?;
    if risk_day_changed(&request.economic.risk, final_prepare_check_at)
        || final_prepare_price_expired
    {
        warn!(account_id = %target.account_id, "risk evidence expired during the boundary refresh; seed paused");
        return Ok(PassControl::StopSeed);
    }
    if economic_book_receipt_is_stale(state, &request.economic, final_prepare_check_at)? {
        warn!(account_id = %target.account_id, "ladder evidence expired before preparation; seed paused");
        return Ok(PassControl::StopSeed);
    }
    let journal = state.config.journal.clone();
    let executor = LiveExecutor::new(&venue, journal.as_ref());
    if !ensure_target_membership(state, &request.economic.admission).await {
        return Ok(PassControl::StopSeed);
    }
    match executor
        .prepare_with_observed_account_and_clock(request, account_state.clone(), || clock())
        .await?
    {
        LivePrepareResult::Terminal(outcome) => {
            if refusal_is_transient(&outcome) {
                return Ok(PassControl::StopSeed);
            }
            let transition = outcome_transition(&outcome);
            persist_outcome(state, target, &outcome, clock())?;
            Ok(if transition.freeze {
                PassControl::FreezePass
            } else {
                PassControl::Continue
            })
        }
        LivePrepareResult::Prepared(prepared) => {
            if ensure_live_portfolio_marks(
                state,
                account,
                &account_state,
                venue.account_binding(),
                &venue.deposit_wallet(),
            )
            .await
                != CheckOutcome::Pass
            {
                let outcome = executor.terminalize_prepared(
                    prepared,
                    clock(),
                    pe_execution_core::LiveOrderPreparationFailure::PrePostMarkUnavailable,
                )?;
                persist_outcome(state, target, &outcome, clock())?;
                return Ok(PassControl::StopSeed);
            }
            let post_check_at = clock();
            if prepared_ladder_is_stale(state, prepared.audit(), post_check_at)? {
                let outcome = executor.terminalize_prepared(
                    prepared,
                    post_check_at,
                    pe_execution_core::LiveOrderPreparationFailure::PrePostLadderExpired,
                )?;
                persist_outcome(state, target, &outcome, post_check_at)?;
                return Ok(PassControl::StopSeed);
            }
            let risk_price_expired =
                prepared_risk_price_expired(state, prepared.audit(), post_check_at)?;
            let risk_day_changed = prepared_risk_day_changed(prepared.audit(), post_check_at);
            let admission_expired =
                !prepared_admission_is_approved_at(prepared.audit(), post_check_at);
            if risk_day_changed || risk_price_expired || admission_expired {
                if risk_day_changed
                    && ensure_live_portfolio_marks(
                        state,
                        account,
                        &account_state,
                        venue.account_binding(),
                        &venue.deposit_wallet(),
                    )
                    .await
                        != CheckOutcome::Pass
                {
                    let outcome = executor.terminalize_prepared(
                        prepared,
                        clock(),
                        pe_execution_core::LiveOrderPreparationFailure::PrePostMarkUnavailable,
                    )?;
                    persist_outcome(state, target, &outcome, clock())?;
                    return Ok(PassControl::StopSeed);
                }
                let refreshed = live_risk_audit(
                    state,
                    account,
                    Some(signal),
                    prepared.audit().economic.balance.worst_case_debit,
                    prepared.audit().economic.risk.snapshot.per_trade_cap_bps,
                )
                .await;
                if let Ok(risk) = refreshed {
                    let _ = sync_live_risk_halts(state, account, &risk).await?;
                }
                let failure = if admission_expired {
                    pe_execution_core::LiveOrderPreparationFailure::PrePostAdmissionExpired
                } else if risk_price_expired {
                    pe_execution_core::LiveOrderPreparationFailure::PrePostRiskPriceExpired
                } else {
                    pe_execution_core::LiveOrderPreparationFailure::PrePostRiskDayChanged
                };
                let outcome = executor.terminalize_prepared(prepared, clock(), failure)?;
                persist_outcome(state, target, &outcome, clock())?;
                return Ok(PassControl::StopSeed);
            }
            // The short guard orders control publication against the final check and durable
            // submitted transition. It is released before any venue network call.
            let final_at = clock();
            let (control, submitted) = state.config.live_accounts.with_publication(|| {
                let latest = state.config.live_accounts.snapshot();
                let latest_account = latest
                    .accounts
                    .iter()
                    .find(|row| row.account_id.as_str() == target.account_id);
                let control = latest.control_observation(latest_account, final_at.unix_timestamp());
                let submitted = control.permits_mode()
                    && submit_target_unless_scope_dropped(
                        state,
                        target,
                        &prepared.audit().identity,
                        final_at,
                    )?;
                Ok::<_, FanoutError>((control, submitted))
            })?;
            if !control.permits_mode() {
                let failure = if control.unavailable() {
                    pe_execution_core::LiveOrderPreparationFailure::PrePostControlUnavailable
                } else {
                    pe_execution_core::LiveOrderPreparationFailure::PrePostNotArmed
                };
                let outcome = executor
                    .terminalize_prepared_with_control(prepared, final_at, failure, control)?;
                persist_outcome(state, target, &outcome, final_at)?;
                return Ok(PassControl::Continue);
            }
            if !submitted {
                let outcome = executor.terminalize_prepared(
                    prepared,
                    final_at,
                    pe_execution_core::LiveOrderPreparationFailure::PrePostScopeDropped,
                )?;
                persist_outcome(state, target, &outcome, final_at)?;
                return Ok(PassControl::Continue);
            }
            let outcome =
                post_prepared_target(state, target, &executor, prepared, copy_deadline, || {
                    clock()
                })
                .await?;
            let transition = outcome_transition(&outcome);
            if matches!(outcome, LiveOrderOutcome::Matched { .. }) {
                reconcile_account_projection(state, &account.account_id, clock()).await;
            }
            Ok(if transition.freeze {
                PassControl::FreezePass
            } else {
                PassControl::Continue
            })
        }
    }
}

async fn post_prepared_target<V, C>(
    state: &mut FanoutState,
    target: &DispatchTargetRow,
    executor: &LiveExecutor<'_, V>,
    prepared: PreparedLiveOrder<V::Submission>,
    copy_deadline: Option<OffsetDateTime>,
    clock: C,
) -> Result<LiveOrderOutcome, FanoutError>
where
    V: LiveOrderVenue,
    C: Fn() -> OffsetDateTime,
{
    let outcome = executor
        .submit_with_clock_and_deadline(prepared, &clock, copy_deadline)
        .await?;
    persist_outcome(state, target, &outcome, clock())?;
    Ok(outcome)
}

fn mode_value(value: &str) -> LiveControlMode {
    if value == "live_tiny" {
        LiveControlMode::LiveTiny
    } else {
        LiveControlMode::Off
    }
}

fn prepared_risk_day_changed(
    prepared: &pe_execution_core::LiveOrderPreparedAudit,
    now: OffsetDateTime,
) -> bool {
    risk_day_changed(&prepared.economic.risk, now)
}

fn prepared_ladder_is_stale(
    state: &FanoutState,
    prepared: &pe_execution_core::LiveOrderPreparedAudit,
    now: OffsetDateTime,
) -> Result<bool, FanoutError> {
    economic_book_receipt_is_stale(state, &prepared.economic, now)
}

fn economic_book_receipt_is_stale(
    state: &FanoutState,
    economic: &EconomicPrepared,
    now: OffsetDateTime,
) -> Result<bool, FanoutError> {
    Ok(state
        .config
        .source_receipts
        .received_millis(economic.book_receipt)
        .map_or(true, |observed_unix_ms| {
            ladder_observation_is_stale(unix_millis_i64(now), observed_unix_ms)
        }))
}

fn ladder_observation_is_stale(now_unix_ms: i64, observed_unix_ms: i64) -> bool {
    let (Ok(now_ms), Ok(observed_ms)) =
        (u64::try_from(now_unix_ms), u64::try_from(observed_unix_ms))
    else {
        return true;
    };
    pe_venue_polymarket::ladder_is_stale(now_ms, observed_ms)
}

fn unix_millis_i64(now: OffsetDateTime) -> i64 {
    i64::try_from(now.unix_timestamp_nanos().div_euclid(1_000_000)).unwrap_or(i64::MIN)
}

fn risk_day_changed(risk: &RiskAudit, now: OffsetDateTime) -> bool {
    risk.evaluated_at_unix_ms.div_euclid(86_400_000) != now.unix_timestamp().div_euclid(86_400)
}

fn prepared_risk_price_expired(
    state: &FanoutState,
    prepared: &pe_execution_core::LiveOrderPreparedAudit,
    now: OffsetDateTime,
) -> Result<bool, FanoutError> {
    risk_price_expired(state, &prepared.economic.risk, now)
}

fn risk_price_expired(
    state: &FanoutState,
    risk: &RiskAudit,
    now: OffsetDateTime,
) -> Result<bool, FanoutError> {
    if risk.price_receipts.is_empty() {
        return Ok(false);
    }
    let evaluated_at_unix_ms = now.unix_timestamp_nanos().div_euclid(1_000_000);
    Ok(risk.price_receipts.iter().any(|receipt| {
        state
            .config
            .source_receipts
            .received_millis(*receipt)
            .map_or(true, |observed_at_unix_ms| {
                crate::mid_price_cache::classify_strict_price_time(
                    i128::from(observed_at_unix_ms),
                    evaluated_at_unix_ms,
                )
                .is_err()
            })
    }))
}

fn prepared_admission_is_approved_at(
    prepared: &pe_execution_core::LiveOrderPreparedAudit,
    evaluated_at: OffsetDateTime,
) -> bool {
    matches!(
        classify_live_admission(LiveAdmissionClassificationInput {
            evaluated_at,
            requested_mode: LiveControlMode::LiveTiny,
            effective_mode: LiveControlMode::LiveTiny,
            frozen_binding: &prepared.frozen_binding,
            current_binding: &prepared.frozen_binding,
            identity: &prepared.identity,
            condition_id: &prepared.economic.market.condition_id,
            outcome_id: OutcomeId(u16::from(prepared.economic.market.outcome_index)),
            token_id: &prepared.economic.market.token_id,
            admission: &prepared.economic.admission,
            ladder: &prepared.economic.ladder,
            economic: &prepared.economic,
            account: LiveAdmissionAccountEvidence::State(&prepared.account_state),
        }),
        Ok(pe_execution_core::LiveAdmissionVerdict::Approved)
    )
}

fn prepared_admission_is_approved_with_fresh_account_at(
    prepared: &pe_execution_core::LiveOrderPreparedAudit,
    execution: &RecoveryExecutionState,
    evaluated_at: OffsetDateTime,
) -> Result<bool, FanoutError> {
    let account_audit = execution.account_state.audit()?;
    Ok(matches!(
        classify_live_admission(LiveAdmissionClassificationInput {
            evaluated_at,
            requested_mode: execution.mode.requested,
            effective_mode: execution.mode.effective,
            frozen_binding: &prepared.frozen_binding,
            current_binding: &execution.binding,
            identity: &prepared.identity,
            condition_id: &prepared.economic.market.condition_id,
            outcome_id: OutcomeId(u16::from(prepared.economic.market.outcome_index)),
            token_id: &prepared.economic.market.token_id,
            admission: &prepared.economic.admission,
            ladder: &prepared.economic.ladder,
            economic: &prepared.economic,
            account: LiveAdmissionAccountEvidence::State(&account_audit),
        }),
        Ok(pe_execution_core::LiveAdmissionVerdict::Approved)
    ))
}

fn unix_ms(now: OffsetDateTime) -> u64 {
    u64::try_from(now.unix_timestamp_nanos() / 1_000_000).unwrap_or(0)
}

fn parse_band_price(value: Decimal, disabled: Price) -> Result<Price, ()> {
    if value == Decimal::ZERO {
        return Ok(disabled);
    }
    Price::new(value).map_err(|_| ())
}

fn collateral_cap(bankroll: CollateralAmount, cap_bps: i32) -> Option<CollateralAmount> {
    if !(0..=10_000).contains(&cap_bps) {
        return None;
    }
    let value = bankroll
        .to_decimal()
        .checked_mul(Decimal::from(cap_bps))?
        .checked_div(Decimal::from(10_000i32))?
        .round_dp_with_strategy(6, RoundingStrategy::ToNegativeInfinity);
    CollateralAmount::from_decimal_exact(value).ok()
}

fn probability_for(live: &LiveWatchlist, signal: &LeaderSignal) -> Probability {
    let bps = live
        .snapshot()
        .entries
        .iter()
        .find(|entry| entry.wallet == signal.leader.0)
        .map(|entry| entry.win_rate_bps.0)
        .unwrap_or(0)
        .clamp(0, 10_000);
    Probability::new(Decimal::from(bps) / Decimal::from(10_000i32)).unwrap_or(Probability::ZERO)
}

/// Sole live adapter around the strategy sizing API. The LEAF integration changes only this
/// helper when removing the lane-B cap arguments from `evaluate_at_price`.
fn evaluate_live_candidate_at_price(
    strategy: &WinnerFollowStrategy,
    signal: &LeaderSignal,
    all_in_price: Price,
    probability: Probability,
    risk: RiskSnapshot,
    bankroll: Decimal,
) -> Result<pe_venue_core::OrderIntent, WinnerFollowError> {
    strategy.evaluate_at_price(
        signal,
        all_in_price,
        probability,
        risk,
        bankroll,
        ExecutionMode::LiveTiny,
    )
}

/// Sole live Kelly allocation adapter for the venue-owned convergence chain.
fn live_kelly_share_allocator<'a>(
    strategy: &'a WinnerFollowStrategy,
    signal: &'a LeaderSignal,
    probability: Probability,
    risk: &'a RiskSnapshot,
    bankroll: Decimal,
) -> impl Fn(Price) -> Result<ShareAmount, LadderError> + 'a {
    move |all_in_price| {
        let intent = evaluate_live_candidate_at_price(
            strategy,
            signal,
            all_in_price,
            probability,
            risk.clone(),
            bankroll,
        )
        .map_err(|error| match error {
            WinnerFollowError::NoEdge => LadderError::NoEdge,
            WinnerFollowError::ShadowMode
            | WinnerFollowError::FlipNotApproved
            | WinnerFollowError::Blocked(_)
            | WinnerFollowError::RiskInputsUnavailable
            | WinnerFollowError::KellySizing(_) => LadderError::KellySizing,
        })?;
        ShareAmount::from_whole(intent.contracts.0).map_err(|_| LadderError::KellySizing)
    }
}

async fn live_risk_audit(
    state: &FanoutState,
    account: &AccountContext,
    signal: Option<&LeaderSignal>,
    proposed_debit: CollateralAmount,
    per_trade_cap_bps: i32,
) -> Result<RiskAudit, RiskInputsUnavailable> {
    let derived = live_summary(state, &account.account_id)
        .map_err(|_| RiskInputsUnavailable::SnapshotSequenceMismatch)?;
    let ids = derived
        .positions
        .iter()
        .map(|position| {
            let outcome =
                u16::try_from(position.outcome_id).map_err(|_| RiskInputsUnavailable::Overflow)?;
            Ok(MarketOutcomeId::new(
                MarketId(VenueMarketId(position.market_id.clone())),
                OutcomeId(outcome),
            ))
        })
        .collect::<Result<Vec<_>, RiskInputsUnavailable>>()?;
    let price_attempt = state
        .config
        .mid_price_cache
        .fetch_mids_strict_attempt(&ids)
        .await;
    let now = price_attempt.evaluated_at;
    let mids = price_attempt.result?;
    let paper_frames = state
        .config
        .paper_log
        .snapshot()
        .map_err(|_| RiskInputsUnavailable::SnapshotSequenceMismatch)?;
    let era = paper_era_at_evaluation(&paper_frames, evaluated_at_millis(now)?)?;
    compose_live_risk_audit(
        &derived,
        &era,
        &mids,
        &price_attempt.price_receipts,
        now,
        LiveRiskProposal {
            leader_wallet: signal.map(|signal| signal.leader.to_string()),
            market_id: signal.map(|signal| signal.market_id.to_string()),
            proposed_debit,
            per_trade_cap_bps,
            drawdown_policy: pe_risk_engine::DrawdownPolicy::KillOnly,
        },
    )
}

#[derive(Debug, Clone)]
struct LiveRiskProposal {
    leader_wallet: Option<String>,
    market_id: Option<String>,
    proposed_debit: CollateralAmount,
    per_trade_cap_bps: i32,
    drawdown_policy: pe_risk_engine::DrawdownPolicy,
}

fn evaluated_at_millis(now: OffsetDateTime) -> Result<i64, RiskInputsUnavailable> {
    i64::try_from(now.unix_timestamp_nanos().div_euclid(1_000_000))
        .map_err(|_| RiskInputsUnavailable::Overflow)
}

/// Select the exact paper prefix available at the risk clock. A later frame with an earlier
/// timestamp would make cross-log causality ambiguous and therefore fails closed.
fn paper_era_at_evaluation(
    frames: &[Arc<ScannedPaperFrame>],
    evaluated_at_unix_ms: i64,
) -> Result<PaperEra, RiskInputsUnavailable> {
    let mut prefix = Vec::new();
    let mut passed_clock = false;
    for frame in frames {
        let received_at_unix_ms = i64::try_from(
            frame
                .envelope
                .received_at
                .0
                .unix_timestamp_nanos()
                .div_euclid(1_000_000),
        )
        .map_err(|_| RiskInputsUnavailable::Overflow)?;
        if received_at_unix_ms <= evaluated_at_unix_ms {
            if passed_clock {
                return Err(RiskInputsUnavailable::SnapshotSequenceMismatch);
            }
            prefix.push(frame.clone());
        } else {
            passed_clock = true;
        }
    }
    if prefix.is_empty() {
        return Err(RiskInputsUnavailable::SnapshotSequenceMismatch);
    }
    Ok(paper_era(prefix))
}

/// The one deterministic owner of an ordinary-live risk audit. Production passes freshly
/// acquired mids; strict replay reconstructs those same observations from the recorded receipts.
/// Every financial dimension is derived from the preceding live prefix, and the paper prefix owns
/// the strategy-wide halt overlay.
fn compose_live_risk_audit(
    derived: &ProjectionDerivation,
    paper_era: &PaperEra,
    mids: &BTreeMap<(String, u16), MidPriceObservation>,
    acquired_price_receipts: &[AppendReceipt],
    now: OffsetDateTime,
    proposal: LiveRiskProposal,
) -> Result<RiskAudit, RiskInputsUnavailable> {
    let baseline = derived
        .baseline_equity
        .filter(|value| *value != CollateralAmount::ZERO)
        .ok_or(RiskInputsUnavailable::BaselineNonPositive)?;
    let cash = derived
        .economic_cash
        .ok_or(RiskInputsUnavailable::BaselineNonPositive)?;
    let price_receipts = sorted_price_receipts(mids)?;
    if acquired_price_receipts != price_receipts {
        return Err(RiskInputsUnavailable::PriceConflict);
    }
    let marked_positions = derived
        .positions
        .iter()
        .map(|position| {
            if position.short_contracts != Decimal::ZERO {
                return Err(RiskInputsUnavailable::Overflow);
            }
            let quantity = ShareAmount::from_decimal_exact(position.long_contracts)
                .map_err(|_| RiskInputsUnavailable::Overflow)?;
            let outcome =
                u16::try_from(position.outcome_id).map_err(|_| RiskInputsUnavailable::Overflow)?;
            let price = mids
                .get(&(position.market_id.clone(), outcome))
                .ok_or(RiskInputsUnavailable::PriceMissing)?
                .price;
            Ok((quantity, price))
        })
        .collect::<Result<Vec<_>, RiskInputsUnavailable>>()?;
    let equity = pe_risk_engine::current_equity(&pe_risk_engine::EquityInputs {
        cash,
        positions: &marked_positions,
    })
    .map_err(|_| RiskInputsUnavailable::Overflow)?;
    let midnight = now.unix_timestamp().div_euclid(86_400) * 86_400;
    let baseline_cutoff = derived
        .baseline_cutoff_unix
        .ok_or(RiskInputsUnavailable::MarkMissing)?;
    let preceding_mark_equity = if baseline_cutoff < midnight {
        Some(
            derived
                .daily_marks
                .get(&midnight)
                .ok_or(RiskInputsUnavailable::MarkMissing)?
                .to_decimal(),
        )
    } else {
        None
    };
    let realized_closes_7d =
        pe_risk_engine::realized_closes_7d(&derived.realized_closes, now.unix_timestamp())
            .map_err(|_| RiskInputsUnavailable::Overflow)?;
    let pnl = pe_risk_engine::pnl_bps(
        equity,
        &pe_risk_engine::PnlWindow {
            starting_bankroll: baseline.to_decimal(),
            preceding_mark_equity,
            realized_closes_7d,
        },
    )
    .map_err(|_| RiskInputsUnavailable::Overflow)?;

    let exposure = |leader: Option<&str>, market: Option<&str>| {
        derived
            .open_exposures
            .iter()
            .filter(|item| leader.is_none_or(|value| item.leader_wallet == value))
            .filter(|item| market.is_none_or(|value| item.market_id == value))
            .try_fold(CollateralAmount::ZERO, |total, item| {
                total
                    .checked_add(item.debit)
                    .map_err(|_| RiskInputsUnavailable::Overflow)
            })
    };
    let total = exposure(None, None)?;
    let leader = exposure(proposal.leader_wallet.as_deref(), None)?;
    let market = exposure(None, proposal.market_id.as_deref())?;
    let to_bps = |amount| {
        pe_risk_engine::exposure_bps_ceil(amount, baseline).ok_or(RiskInputsUnavailable::Overflow)
    };
    let financial_prefix = paper_era
        .frames
        .last()
        .map(|frame| frame.receipt)
        .ok_or(RiskInputsUnavailable::SnapshotSequenceMismatch)?;
    let mut snapshot = RiskSnapshot {
        leader_exposure_bps: to_bps(leader)?,
        market_exposure_bps: to_bps(market)?,
        // The live protocol has no independent family identity. Treating every open position as
        // one family is the conservative receipt-backed view, never a fabricated zero.
        family_exposure_bps: to_bps(total)?,
        total_copy_exposure_bps: to_bps(total)?,
        intraday_pnl_bps: pnl.intraday,
        rolling_7d_pnl_bps: pnl.rolling_7d,
        absolute_pnl_bps: pnl.absolute,
        copy_latency_kill_switch_active: false,
        proposed_trade_bps: to_bps(proposal.proposed_debit)?,
        per_trade_cap_bps: proposal.per_trade_cap_bps,
        drawdown_policy: proposal.drawdown_policy,
        concentration_caps: None,
    };
    apply_global_risk_halts(&active_risk_halts(paper_era), &mut snapshot, false);
    let decision = match pe_risk_engine::evaluate_risk(&snapshot) {
        pe_risk_engine::RiskDecision::Approved => RiskDecisionAudit::Approved,
        pe_risk_engine::RiskDecision::Blocked(reason) => RiskDecisionAudit::Blocked { reason },
    };
    let evaluated_at_unix_ms = evaluated_at_millis(now)?;
    Ok(RiskAudit {
        financial_prefix,
        snapshot,
        decision,
        price_receipts,
        evaluated_at_unix_ms,
    })
}

async fn sync_live_risk_halts(
    state: &FanoutState,
    account: &AccountContext,
    risk: &RiskAudit,
) -> Result<bool, FanoutError> {
    let owner = RiskHaltOwner::LiveAccount(account.account_id.clone());
    let current = active_risk_halts(&paper_era(
        state
            .config
            .paper_log
            .snapshot()
            .map_err(|error| FanoutError::Signal(error.to_string()))?,
    ));
    let desired = [
        (
            pe_risk_engine::RiskHaltCause::IntradayDrawdown,
            risk.snapshot.drawdown_policy == pe_risk_engine::DrawdownPolicy::Stops
                && risk.snapshot.intraday_pnl_bps.0 <= pe_risk_engine::INTRADAY_STOP_BPS,
        ),
        (
            pe_risk_engine::RiskHaltCause::Rolling7dDrawdown,
            risk.snapshot.drawdown_policy == pe_risk_engine::DrawdownPolicy::Stops
                && risk.snapshot.rolling_7d_pnl_bps.0 <= pe_risk_engine::ROLLING_7D_STOP_BPS,
        ),
        (
            pe_risk_engine::RiskHaltCause::AbsoluteLoss,
            risk.snapshot.absolute_pnl_bps.0 <= risk.snapshot.drawdown_policy.absolute_loss_bps()
                || current.contains(&(owner.clone(), pe_risk_engine::RiskHaltCause::AbsoluteLoss)),
        ),
    ];
    for (cause, active) in desired {
        let was_active = current.contains(&(owner.clone(), cause));
        if active == was_active {
            continue;
        }
        let (acknowledged, receipt) = tokio::sync::oneshot::channel();
        // Issue #599: the fanout holds a weak sender so it cannot keep the orchestrator drain
        // open; once the orchestrator is gone the sync fails closed exactly as a closed channel.
        // The upgraded sender lives only for the send itself, never across the acknowledgement.
        let Some(orchestrator_control) = state.config.orchestrator_control.upgrade() else {
            return Err(FanoutError::Signal("risk halt control closed".to_owned()));
        };
        let sent = orchestrator_control
            .send(OrchestratorControl::RiskHaltChange {
                owner: owner.clone(),
                cause,
                state: if active {
                    HaltState::Engaged
                } else {
                    HaltState::Released
                },
                evidence: serde_json::json!({
                    "risk": risk,
                    "evaluated_at_unix_ms": risk.evaluated_at_unix_ms,
                }),
                acknowledged,
            })
            .await;
        drop(orchestrator_control);
        sent.map_err(|_| FanoutError::Signal("risk halt control closed".to_owned()))?;
        receipt
            .await
            .map_err(|_| FanoutError::Signal("risk halt acknowledgement dropped".to_owned()))?
            .map_err(FanoutError::Signal)?;
    }
    global_risk_halt_active(state, risk.snapshot.drawdown_policy)
}

fn global_risk_halt_active(
    state: &FanoutState,
    drawdown_policy: pe_risk_engine::DrawdownPolicy,
) -> Result<bool, FanoutError> {
    Ok(active_risk_halts(&paper_era(
        state
            .config
            .paper_log
            .snapshot()
            .map_err(|error| FanoutError::Signal(error.to_string()))?,
    ))
    .iter()
    .any(|(_, cause)| match cause {
        pe_risk_engine::RiskHaltCause::AbsoluteLoss => true,
        pe_risk_engine::RiskHaltCause::IntradayDrawdown
        | pe_risk_engine::RiskHaltCause::Rolling7dDrawdown => {
            drawdown_policy == pe_risk_engine::DrawdownPolicy::Stops
        }
        pe_risk_engine::RiskHaltCause::CopyLatency => false,
    }))
}

fn sorted_price_receipts(
    mids: &BTreeMap<(String, u16), MidPriceObservation>,
) -> Result<Vec<AppendReceipt>, RiskInputsUnavailable> {
    let mut receipts = mids
        .values()
        .map(|observation| observation.receipt)
        .collect::<Vec<_>>();
    receipts.sort_by_key(|receipt| receipt.sequence);
    if receipts
        .windows(2)
        .any(|pair| pair[0].sequence == pair[1].sequence && pair[0] != pair[1])
    {
        return Err(RiskInputsUnavailable::PriceConflict);
    }
    receipts.dedup_by_key(|receipt| receipt.sequence);
    Ok(receipts)
}

/// Receipt payload retained by the shared admission/book economic replay owner.
pub(crate) type RecordedEconomicSource = CompleteActivityPage;

impl CompleteActivityPage {
    fn received_unix_ms(&self) -> Result<i64, EconomicReplayError> {
        i64::try_from(
            self.received_at
                .0
                .unix_timestamp_nanos()
                .div_euclid(1_000_000),
        )
        .map_err(|_| economic_replay_error("economic source clock overflow"))
    }
}

/// Fail-closed source-backed economic reconstruction error shared by qualification and live replay.
#[derive(Debug, thiserror::Error)]
#[error("{0}")]
pub(crate) struct EconomicReplayError(pub(crate) String);

fn economic_replay_error(message: impl Into<String>) -> EconomicReplayError {
    EconomicReplayError(message.into())
}

/// Admission and sized ladder reconstructed from the exact four source receipts.
pub(crate) struct SourceBackedEconomicReplay {
    admission: LiveAdmissionArtifact,
    sized: pe_venue_polymarket::SizedBuyPlan,
    cash_before: CollateralAmount,
}

impl SourceBackedEconomicReplay {
    pub(crate) fn proposed_debit(&self) -> Result<CollateralAmount, EconomicReplayError> {
        self.sized.worst_case_all_in_debit().map_err(|error| {
            economic_replay_error(format!(
                "proposed risk debit reconstruction failed: {error}"
            ))
        })
    }

    /// Recompose the complete canonical record after the wrapper reconstructs its risk audit.
    pub(crate) fn recompose(
        &self,
        economic: &EconomicPrepared,
        risk: RiskAudit,
        applied_configuration_hash: String,
    ) -> Result<EconomicPrepared, EconomicReplayError> {
        let inputs = EconomicInputs {
            market: economic.market.clone(),
            admission: &self.admission,
            plan: &self.sized.ladder,
            book_receipt: economic.book_receipt,
            observation: economic.observation.clone(),
            sizing_mode: economic.sizing.mode,
            budget: self.sized.budget,
            slippage_rate: economic.sizing.slippage_rate,
            risk,
            cash_before: self.cash_before,
            price_impact_cap_bps: economic.balance.price_impact_cap_bps,
            chase_ceiling: economic.balance.chase_ceiling,
            band_floor: economic.balance.band_floor,
            band_ceiling_exclusive: economic.balance.band_ceiling_exclusive,
            applied_configuration_hash,
        };
        let recomposed =
            if economic.version == pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION {
                EconomicPrepared::compose_wire_two(inputs)
            } else {
                EconomicPrepared::compose(inputs)
            }
            .map_err(|error| {
                economic_replay_error(format!(
                    "EconomicPrepared canonical composition failed: {error}"
                ))
            })?;
        let recomposed_hash = recomposed.core_hash().map_err(|error| {
            economic_replay_error(format!("recomposed economic core hash failed: {error}"))
        })?;
        let recorded_hash = economic.core_hash().map_err(|error| {
            economic_replay_error(format!("recorded economic core hash failed: {error}"))
        })?;
        if &recomposed != economic || recomposed_hash != recorded_hash {
            return Err(economic_replay_error(
                "EconomicPrepared differs from raw-evidence canonical replay",
            ));
        }
        Ok(recomposed)
    }
}

fn exact_economic_source<L>(
    receipt: AppendReceipt,
    source_id: &str,
    schema_version: u32,
    parser_version: u32,
    evidence_cutoff_unix_ms: i64,
    lookup: &mut L,
) -> Result<RecordedEconomicSource, EconomicReplayError>
where
    L: FnMut(AppendReceipt) -> Result<RecordedEconomicSource, EconomicReplayError>,
{
    let observation = lookup(receipt).map_err(|_| {
        economic_replay_error(format!(
            "{source_id} receipt is absent from the sealed source prefix"
        ))
    })?;
    let contract_matches = if source_id == crate::trade_poller::ACTIVITY_POLL_SOURCE_ID {
        crate::bucket_commit::activity_page_generation(
            &observation.source_id,
            observation.schema_version,
            observation.parser_version,
            &observation.content_type,
        )
        .is_ok()
    } else {
        observation.source_id == source_id
            && observation.schema_version == schema_version
            && observation.parser_version == parser_version
            && observation.content_type == ContentType::Json
    };
    if !contract_matches || observation.received_unix_ms()? > evidence_cutoff_unix_ms {
        return Err(economic_replay_error(format!(
            "{source_id} receipt has the wrong source contract or is noncausal"
        )));
    }
    Ok(observation)
}

#[derive(Clone, Copy)]
struct LiveObservationBinding<'a> {
    account_id: &'a AccountId,
    identity: &'a LiveOrderIdentity,
    continuation: &'a DecisionContinuationV3,
    correction: Option<&'a pe_position_ledger::IdentityCorrection>,
}

type LiveObservationPageIndex = HashMap<
    SourceTradeId,
    (
        DecisionContinuationV3,
        Option<pe_position_ledger::IdentityCorrection>,
    ),
>;

/// Source trade ids named by the admissions in `events` (the only continuations replay needs).
fn referenced_source_trade_ids(events: &[LiveJournalEvent]) -> HashSet<SourceTradeId> {
    events
        .iter()
        .filter_map(|event| match &event.payload {
            LiveJournalPayload::AdmissionEvaluated(admission) => admission
                .identity
                .fill_projection
                .as_ref()
                .and_then(|projection| projection.source_trade_id.clone())
                .map(SourceTradeId),
            _ => None,
        })
        .collect()
}

/// The durable V3 continuations for exactly the referenced source trades, read one row each.
fn live_observation_page_index(
    paper_state: &PaperStateDb,
    source_trade_ids: &HashSet<SourceTradeId>,
) -> Result<LiveObservationPageIndex, ProjectionReducerError> {
    let mut pages = HashMap::with_capacity(source_trade_ids.len());
    for source_trade_id in source_trade_ids {
        let Some(row) = paper_state
            .decision_pending_for(source_trade_id)
            .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?
        else {
            continue;
        };
        let continuation = DecisionContinuationV3::from_durable(&row)
            .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
        continuation
            .validate_authority()
            .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
        let correction = if continuation.is_activity_frame() {
            None
        } else {
            continuation
                .facts
                .durable_group_effect(paper_state)
                .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?
                .effect
                .correction()
                .cloned()
        };
        pages.insert(
            continuation.facts.source_trade_id.clone(),
            (continuation, correction),
        );
    }
    Ok(pages)
}

/// Resolve the dispatch identity against the durable, authenticated decision clock.
/// A missing policy or receipt is a pending-target hold, never permission to POST.
fn verified_live_copy_deadline(
    state: &FanoutState,
    account_id: &str,
    identity: &LiveOrderIdentity,
) -> Result<Option<OffsetDateTime>, String> {
    let projection = identity
        .fill_projection
        .as_deref()
        .ok_or_else(|| "live fill projection is missing".to_owned())?;
    let source_trade_id = SourceTradeId(
        projection
            .source_trade_id
            .clone()
            .ok_or_else(|| "live source trade identity is missing".to_owned())?,
    );
    let row = state
        .config
        .paper_state
        .decision_pending_for(&source_trade_id)
        .map_err(|error| format!("decision continuation lookup failed: {error}"))?
        .ok_or_else(|| "decision continuation is missing".to_owned())?;
    let continuation = DecisionContinuationV3::from_durable(&row)
        .map_err(|error| format!("decision continuation is invalid: {error}"))?;
    verified_copy_deadline_for_continuation(&continuation, account_id, identity, &mut |receipt| {
        state
            .config
            .source_receipts
            .source_envelope(receipt)
            .map(CompleteActivityPage::from)
    })
}

fn approved_recovery_copy_deadline(
    state: &FanoutState,
    pending: &pe_execution_core::live_journal::ApprovedAdmissionRecoveryEntry,
) -> Result<Option<OffsetDateTime>, String> {
    // Replay verifies copy expiry only for wire 2, so a historical wire-1 admission has no
    // replayable deadline and stays pending rather than posting unchecked.
    if pending.admission.economic.version
        != pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION
    {
        return Err("historical economic wire 1 has no replayable copy deadline".to_owned());
    }
    verified_live_copy_deadline(
        state,
        pending.account_id.as_str(),
        &pending.admission.identity,
    )
}

fn verified_copy_deadline_for_continuation<L, E>(
    continuation: &DecisionContinuationV3,
    account_id: &str,
    identity: &LiveOrderIdentity,
    lookup: &mut L,
) -> Result<Option<OffsetDateTime>, String>
where
    L: FnMut(AppendReceipt) -> Result<CompleteActivityPage, E>,
    E: std::fmt::Display,
{
    let projection = identity
        .fill_projection
        .as_deref()
        .ok_or_else(|| "live fill projection is missing".to_owned())?;
    let source_trade_id = projection
        .source_trade_id
        .as_deref()
        .ok_or_else(|| "live source trade identity is missing".to_owned())?;
    if continuation.facts.source_trade_id.0 != source_trade_id
        || continuation.facts.wallet.to_string() != projection.leader_wallet
        || continuation.facts.market_id.to_string() != projection.market_id
        || i64::from(continuation.facts.outcome_id.0) != projection.outcome_id
        || continuation.facts.side != Side::Buy
        || projection.side != "buy"
    {
        return Err("decision continuation differs from dispatch identity".to_owned());
    }
    verify_live_decision_hash(continuation, account_id, identity)
        .map_err(|error| error.to_string())?;
    let policy = continuation
        .facts
        .paper_freshness_policy
        .filter(|policy| policy.valid())
        .ok_or_else(|| "frozen copy freshness policy is missing or invalid".to_owned())?;
    let (source_time, _) = continuation
        .verified_source_time(lookup)
        .map_err(|error| format!("verified source clock is unavailable: {error}"))?;
    if !policy.activity_ws_enabled {
        return Ok(None);
    }
    let seconds = i64::try_from(policy.copy_latency_budget_secs)
        .map_err(|_| "frozen copy freshness budget overflows".to_owned())?;
    source_time
        .0
        .checked_add(time::Duration::seconds(seconds))
        .map(Some)
        .ok_or_else(|| "verified copy deadline overflows".to_owned())
}

#[cfg(test)]
fn source_time_from_millis(received_unix_ms: i64) -> Result<OffsetDateTime, EconomicReplayError> {
    OffsetDateTime::from_unix_timestamp_nanos(
        i128::from(received_unix_ms)
            .checked_mul(1_000_000)
            .ok_or_else(|| economic_replay_error("economic observation clock overflow"))?,
    )
    .map_err(|_| economic_replay_error("economic observation clock is outside the supported range"))
}

fn validate_live_observation_trade(
    economic: &EconomicPrepared,
    aggregates: &[pe_source_polymarket_public::ActivityAggregate],
    selected: &RecordedEconomicSource,
    binding: LiveObservationBinding<'_>,
) -> Result<(), EconomicReplayError> {
    binding
        .continuation
        .validate_authority()
        .map_err(|error| economic_replay_error(error.to_string()))?;
    let projection =
        binding.identity.fill_projection.as_deref().ok_or_else(|| {
            economic_replay_error("current live observation has no fill projection")
        })?;
    let source_trade_id = projection.source_trade_id.as_deref().ok_or_else(|| {
        economic_replay_error("current live fill projection has no source trade identity")
    })?;
    let leader = WalletAddress::from_hex(&projection.leader_wallet)
        .map_err(|_| economic_replay_error("current live fill projection has an invalid leader"))?;
    let mut matching = aggregates
        .iter()
        .filter(|aggregate| aggregate.group_id.key().0 == source_trade_id);
    let aggregate = matching.next().ok_or_else(|| {
        economic_replay_error(
            "economic observation REST evidence does not contain the recorded trade",
        )
    })?;
    if matching.next().is_some() {
        return Err(economic_replay_error(
            "economic observation REST evidence contains duplicate recorded trades",
        ));
    }
    let frozen = &binding.continuation.facts;
    let outcome_id = u16::try_from(projection.outcome_id).map_err(|_| {
        economic_replay_error("current live fill projection has an invalid outcome")
    })?;
    let projection_matches_economic = projection.market_id == economic.market.market_id
        && outcome_id == u16::from(economic.market.outcome_index)
        && projection.side == "buy"
        && economic.market.side == Side::Buy;
    let frozen_matches_projection = frozen.wallet == leader
        && frozen.market_id.to_string() == projection.market_id
        && frozen.outcome_id == OutcomeId(outcome_id)
        && frozen.side == Side::Buy;
    if !projection_matches_economic || !frozen_matches_projection {
        return Err(economic_replay_error(
            "economic observation trade identity differs from the live admission",
        ));
    }

    if !matches!(binding.continuation.version(), 5..=7)
        && selected.source_id == crate::activity_ingest::ACTIVITY_WS_SOURCE_ID
    {
        let websocket = parse_activity_trade_observation(&selected.payload).map_err(|error| {
            economic_replay_error(format!(
                "economic observation websocket parse failed: {error}"
            ))
        })?;
        if websocket.wallet != leader
            || websocket.group_id.key().0 != source_trade_id
            || websocket.source_time != aggregate.source_time
        {
            return Err(economic_replay_error(
                "economic observation websocket differs from the reconciled trade",
            ));
        }
    }

    crate::qualification::verify_decision_continuation_facts(
        aggregate,
        &binding.continuation.facts,
        binding.correction,
    )
    .map_err(|error| {
        economic_replay_error(format!(
            "economic observation continuation fact replay failed: {error}"
        ))
    })?;

    verify_live_decision_hash(
        binding.continuation,
        binding.account_id.as_str(),
        binding.identity,
    )?;
    Ok(())
}

fn verify_live_decision_hash(
    continuation: &DecisionContinuationV3,
    account_id: &str,
    identity: &LiveOrderIdentity,
) -> Result<(), EconomicReplayError> {
    let frozen = &continuation.facts;
    let trade = continuation
        .incoming_trade()
        .map_err(|error| economic_replay_error(error.to_string()))?;
    let signal = LeaderSignal {
        leader: TraderId(frozen.wallet),
        venue: VenueId::polymarket(),
        market_id: frozen.market_id.clone(),
        outcome_id: frozen.outcome_id,
        action: frozen.pre_bucket_action,
        leader_side: frozen.side,
        leader_price: frozen.price,
        leader_size: frozen.share_amount,
        observed_at: trade.observed_at,
        received_at: trade.received_at,
        reconstruction_quality: frozen.reconstruction_quality,
        source_trade_id: frozen.source_trade_id.clone(),
        action_confidence_ppm: frozen.action_confidence_ppm,
    };
    let decision_hash = hash_json(&(
        "prediction-edge/live-decision/v1",
        &signal,
        account_id,
        &identity.config_hash,
        &identity.quote_id,
        &identity.evidence_hashes,
    ))
    .map_err(|error| economic_replay_error(format!("live decision hash replay failed: {error}")))?;
    if decision_hash != identity.decision_hash {
        return Err(economic_replay_error(
            "economic observation frozen decision facts differ from the recorded live signal",
        ));
    }
    Ok(())
}

fn validate_economic_observation<L>(
    economic: &EconomicPrepared,
    observation: &ObservationEvidence,
    evidence_cutoff_unix_ms: i64,
    live_binding: Option<LiveObservationBinding<'_>>,
    paper_continuation: Option<&DecisionContinuationV3>,
    buy_route: Option<PolymarketBuyRoute>,
    lookup: &mut L,
) -> Result<(), EconomicReplayError>
where
    L: FnMut(AppendReceipt) -> Result<RecordedEconomicSource, EconomicReplayError>,
{
    if observation.provenance == "activity_ws"
        && observation.source_receipt == observation.complete_bound_receipt
    {
        if paper_continuation.is_none_or(|continuation| !continuation.is_activity_frame())
            && live_binding.is_none_or(|binding| !binding.continuation.is_activity_frame())
        {
            return Err(economic_replay_error(
                "frame observation requires continuation 7 frame authority",
            ));
        }
        let selected = exact_economic_source(
            observation.source_receipt,
            crate::activity_ingest::ACTIVITY_WS_SOURCE_ID,
            pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
            pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
            evidence_cutoff_unix_ms,
            lookup,
        )?;
        if selected.received_unix_ms()? != observation.observed_unix_ms {
            return Err(economic_replay_error("frame observation clock differs"));
        }
        let frame = parse_activity_trade_observation(&selected.payload)
            .map_err(|error| economic_replay_error(error.to_string()))?;
        if frame.is_combo
            || frame.share_amount == ShareAmount::ZERO
            || frame.group_id.components().side != Some(Side::Buy)
        {
            return Err(economic_replay_error("invalid economic frame observation"));
        }
        let continuation = live_binding
            .map(|binding| binding.continuation)
            .or(paper_continuation)
            .ok_or_else(|| economic_replay_error("frame continuation missing"))?;
        {
            let proof: crate::frame_admission::FrameDecisionProof =
                serde_json::from_value(continuation.facts.decision_inputs.clone())
                    .map_err(|error| economic_replay_error(error.to_string()))?;
            if observation.source_receipt != proof.inputs.frame_receipt
                || observation.complete_bound_receipt != proof.inputs.frame_receipt
            {
                return Err(economic_replay_error(
                    "economic observation receipts differ from the frozen frame",
                ));
            }
            let parts = frame.group_id.components();
            let uses_position_id = buy_route == Some(PolymarketBuyRoute::ExchangeV3);
            if continuation.facts.market_id.to_string() != economic.market.market_id
                || continuation.facts.outcome_id.0 != u16::from(economic.market.outcome_index)
                || continuation.facts.side != economic.market.side
                || if uses_position_id {
                    parts.condition_id.as_ref() != Some(&economic.market.condition_id)
                } else {
                    parts.asset.as_ref() != Some(&economic.market.token_id)
                }
            {
                return Err(economic_replay_error(
                    "economic observation trade identity differs from the frame admission",
                ));
            }
            continuation
                .verify_activity_frame(lookup)
                .map_err(|error| economic_replay_error(error.to_string()))?;
        }
        if let Some(binding) = live_binding {
            let projection = binding
                .identity
                .fill_projection
                .as_ref()
                .ok_or_else(|| economic_replay_error("frame live projection missing"))?;
            if projection.source_trade_id.as_deref()
                != Some(binding.continuation.facts.source_trade_id.0.as_str())
                || projection.leader_wallet != binding.continuation.facts.wallet.to_string()
                || projection.market_id != binding.continuation.facts.market_id.to_string()
                || projection.outcome_id != i64::from(binding.continuation.facts.outcome_id.0)
            {
                return Err(economic_replay_error("frame live projection differs"));
            }
            verify_live_decision_hash(
                binding.continuation,
                binding.account_id.as_str(),
                binding.identity,
            )?;
        }
        return Ok(());
    }
    if observation.source_receipt.sequence > observation.complete_bound_receipt.sequence {
        return Err(economic_replay_error(
            "economic observation receipt is after its complete-read bound",
        ));
    }
    let complete_bound = exact_economic_source(
        observation.complete_bound_receipt,
        crate::trade_poller::ACTIVITY_POLL_SOURCE_ID,
        pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
        pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
        evidence_cutoff_unix_ms,
        lookup,
    )?;
    let selected = match observation.provenance.as_str() {
        "rest_poll" => {
            if observation.source_receipt != observation.complete_bound_receipt {
                return Err(economic_replay_error(
                    "rest-poll observation does not equal its complete-read bound",
                ));
            }
            complete_bound.clone()
        }
        "activity_ws" => {
            if observation.source_receipt.sequence >= observation.complete_bound_receipt.sequence {
                return Err(economic_replay_error(
                    "activity-websocket observation is not before its complete-read bound",
                ));
            }
            exact_economic_source(
                observation.source_receipt,
                crate::activity_ingest::ACTIVITY_WS_SOURCE_ID,
                pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                evidence_cutoff_unix_ms,
                lookup,
            )?
        }
        _ => {
            return Err(economic_replay_error(
                "economic observation provenance is unsupported",
            ));
        }
    };
    if selected.received_unix_ms()? != observation.observed_unix_ms {
        return Err(economic_replay_error(
            "economic observation receive clock is inconsistent with its receipts",
        ));
    }
    if selected.received_unix_ms()? > complete_bound.received_unix_ms()? {
        return Err(economic_replay_error(
            "economic observation receive clock is after its complete-read bound",
        ));
    }
    if let Some(binding) = live_binding {
        if binding.continuation.observation_receipt() != Some(observation.source_receipt)
            || binding.continuation.complete_bound() != Some(observation.complete_bound_receipt)
        {
            return Err(economic_replay_error(
                "economic observation receipts differ from the durable continuation",
            ));
        }
        let mut activity_page_lookup = |receipt| -> Result<_, EconomicReplayError> {
            let source = lookup(receipt)?;
            if source.received_unix_ms()? > evidence_cutoff_unix_ms {
                return Err(economic_replay_error(
                    "economic binding receipt differs or exceeds its evidence cutoff",
                ));
            }
            if Some(receipt) == binding.continuation.read_commitment {
                let (schema, parser) =
                    binding.continuation.commitment_contract().ok_or_else(|| {
                        economic_replay_error(
                            "economic continuation commitment generation is invalid",
                        )
                    })?;
                if source.source_id != crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID
                    || source.schema_version != schema
                    || source.parser_version != parser
                    || source.content_type != ContentType::Json
                {
                    return Err(economic_replay_error(
                        "economic commitment source contract differs",
                    ));
                }
            }
            Ok(source)
        };
        let aggregates = binding
            .continuation
            .reconstruct_complete_activity_read(&mut activity_page_lookup)
            .map_err(|error| {
                economic_replay_error(format!(
                    "economic observation complete activity reconstruction failed: {error}"
                ))
            })?;
        if let Some(receipt) = binding.continuation.observed_source_receipt {
            binding
                .continuation
                .verify_stream_binding(
                    &binding.continuation.facts.source_trade_id,
                    receipt,
                    &mut activity_page_lookup,
                )
                .map_err(|error| {
                    economic_replay_error(format!("economic observation binding failed: {error}"))
                })?;
        }
        validate_live_observation_trade(economic, &aggregates, &selected, binding)?;
    }
    Ok(())
}

/// Rebuild admission, compact fee authority, and the signed `/book` ladder from four exact
/// receipts. Qualification supplies its sealed-prefix lookup; live replay supplies its scoped
/// source-index lookup. No copied fee, reserve, quantity, or ladder field is trusted here.
fn replay_source_backed_economic_with_live_binding<L>(
    economic: &EconomicPrepared,
    evidence_cutoff_unix_ms: i64,
    cash_before: CollateralAmount,
    paper_continuation: Option<&DecisionContinuationV3>,
    live_binding: Option<LiveObservationBinding<'_>>,
    mut lookup: L,
) -> Result<SourceBackedEconomicReplay, EconomicReplayError>
where
    L: FnMut(AppendReceipt) -> Result<RecordedEconomicSource, EconomicReplayError>,
{
    if live_binding.is_some() && economic.observation.is_none() {
        return Err(economic_replay_error(
            "current live economic admission has no observation evidence",
        ));
    }
    if live_binding.is_some()
        && !matches!(
            economic.version,
            pe_execution_core::economic::ECONOMIC_PREPARED_VERSION
                | pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION
        )
    {
        return Err(economic_replay_error(
            "live economic wire version is invalid",
        ));
    }
    if live_binding.is_none()
        && let Some(observation) = &economic.observation
    {
        validate_economic_observation(
            economic,
            observation,
            evidence_cutoff_unix_ms,
            None,
            paper_continuation,
            None,
            &mut lookup,
        )?;
    }
    let replay = replay_economic_market_and_book(
        economic,
        evidence_cutoff_unix_ms,
        cash_before,
        paper_continuation,
        live_binding.is_some(),
        &mut lookup,
    )?;
    if let (Some(binding), Some(observation)) = (live_binding, &economic.observation) {
        validate_economic_observation(
            economic,
            observation,
            evidence_cutoff_unix_ms,
            Some(binding),
            None,
            replay.admission.market.buy_route,
            &mut lookup,
        )?;
    }
    Ok(replay)
}

fn replay_economic_market_and_book<L>(
    economic: &EconomicPrepared,
    evidence_cutoff_unix_ms: i64,
    cash_before: CollateralAmount,
    paper_continuation: Option<&DecisionContinuationV3>,
    live: bool,
    mut lookup: L,
) -> Result<SourceBackedEconomicReplay, EconomicReplayError>
where
    L: FnMut(AppendReceipt) -> Result<RecordedEconomicSource, EconomicReplayError>,
{
    let receipts = economic.admission.receipts;
    if [
        receipts.gamma.sequence,
        receipts.clob_long.sequence,
        receipts.clob_compact.sequence,
        economic.book_receipt.sequence,
    ]
    .into_iter()
    .collect::<BTreeSet<_>>()
    .len()
        != 4
    {
        return Err(economic_replay_error(
            "economic admission and book receipts are not unique",
        ));
    }
    let gamma = exact_economic_source(
        receipts.gamma,
        GAMMA_MARKETS_SOURCE_ID,
        GAMMA_MARKETS_SCHEMA_VERSION,
        GAMMA_MARKETS_PARSER_VERSION,
        evidence_cutoff_unix_ms,
        &mut lookup,
    )?;
    let clob_long = exact_economic_source(
        receipts.clob_long,
        CLOB_LONG_MARKET_SOURCE_ID,
        LIVE_MARKET_SCHEMA_VERSION,
        LIVE_MARKET_PARSER_VERSION,
        evidence_cutoff_unix_ms,
        &mut lookup,
    )?;
    let clob_compact = exact_economic_source(
        receipts.clob_compact,
        CLOB_COMPACT_MARKET_SOURCE_ID,
        LIVE_MARKET_SCHEMA_VERSION,
        LIVE_MARKET_PARSER_VERSION,
        evidence_cutoff_unix_ms,
        &mut lookup,
    )?;
    let book_observation = exact_economic_source(
        economic.book_receipt,
        CLOB_BOOK_SOURCE_ID,
        CLOB_BOOK_SCHEMA_VERSION,
        CLOB_BOOK_PARSER_VERSION,
        evidence_cutoff_unix_ms,
        &mut lookup,
    )?;
    let market_observed_at_unix = gamma
        .received_unix_ms()?
        .max(clob_long.received_unix_ms()?)
        .div_euclid(1_000);
    let settlement_observed_at_unix = clob_long.received_unix_ms()?.div_euclid(1_000);
    if economic.admission.market.freshness_window_secs != LIVE_MARKET_FRESHNESS_SECS
        || market_observed_at_unix < 0
        || settlement_observed_at_unix < 0
        || economic.admission.market.observed_at_unix != market_observed_at_unix
        || economic.admission.settlement.observed_at_unix != settlement_observed_at_unix
    {
        return Err(economic_replay_error(
            "economic admission clock or freshness contract is invalid",
        ));
    }
    let validator = if live {
        validate_live_protocol_market
    } else if economic.version == pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION {
        validate_paper_market
    } else {
        validate_live_market
    };
    let mut market = validator(
        &gamma.payload,
        &clob_long.payload,
        &economic.market.condition_id,
        market_observed_at_unix,
        LIVE_MARKET_FRESHNESS_SECS,
    )
    .map_err(|error| {
        economic_replay_error(format!("economic long-market replay failed: {error}"))
    })?;
    if live
        && market
            .ordered_outcome_token_ids
            .get(usize::from(economic.market.outcome_index))
            != Some(&economic.market.token_id)
    {
        return Err(economic_replay_error(
            "economic outcome does not select the admitted trading ID",
        ));
    }
    if let Some(route) = market.buy_route {
        corroborate_clob_version(&clob_compact.payload, true, route)
            .and_then(|()| corroborate_clob_version(&book_observation.payload, false, route))
            .map_err(|error| economic_replay_error(error.to_string()))?;
    }
    let compact = parse_compact_market(
        &clob_compact.payload,
        &economic.market.condition_id,
        &market.ordered_outcome_token_ids,
    )
    .map_err(|error| {
        economic_replay_error(format!("economic compact-market replay failed: {error}"))
    })?;
    if !crate::live_venue_adapter::reconcile_compact_rules(&mut market, &compact) {
        return Err(economic_replay_error(
            "economic compact and long market rules disagree",
        ));
    }
    let mut admission = LiveAdmissionArtifact {
        settlement: pe_resolver_card::VenueSettlementRecord {
            schema_version: pe_resolver_card::VENUE_SETTLEMENT_SCHEMA_VERSION,
            condition_id: economic.market.condition_id.clone(),
            status: pe_resolver_card::VenueResolutionStatus::Unresolved,
            raw_evidence_hash: blake3::hash(&clob_long.payload).to_hex().to_string(),
            source_timestamp_unix: None,
            observed_at_unix: settlement_observed_at_unix,
            parser_version: 1,
            freshness_window_secs: LIVE_MARKET_FRESHNESS_SECS,
        },
        market,
        fee_schedule: compact.fee_schedule,
        receipts: AdmissionReceipts {
            gamma: receipts.gamma,
            clob_long: receipts.clob_long,
            clob_compact: receipts.clob_compact,
        },
    };
    let book = crate::clob_book::OrderBook::from_book_json_with_identity(&book_observation.payload)
        .map_err(|error| economic_replay_error(format!("economic book replay failed: {error}")))?;
    book.validate_identity(
        &economic.market.token_id.0,
        Some(&economic.market.condition_id.0),
    )
    .map_err(|error| economic_replay_error(format!("economic book replay failed: {error}")))?;
    let book = book.into_order_book();
    admission.market.minimum_tick_size = book
        .order_tick(admission.market.minimum_tick_size)
        .ok_or_else(|| economic_replay_error("economic book tick contradicts admission"))?;
    let asks = book
        .ladder()
        .ok_or_else(|| economic_replay_error("economic book cannot form the production ladder"))?;
    let best_ask = asks
        .first()
        .map(|ask| ask.price)
        .ok_or_else(|| economic_replay_error("economic book has no eligible asks"))?;
    let impact_ceiling = pe_execution_core::economic::current_book_impact_ceiling(
        best_ask,
        economic.balance.price_impact_cap_bps,
    )
    .map_err(|error| economic_replay_error(error.to_string()))?;
    let allocate = |price: Price| {
        let SizingModeAudit::Kelly {
            fraction,
            probability,
        } = economic.sizing.mode
        else {
            return Err(LadderError::KellySizing);
        };
        let quantity = size_contracts(&KellyInput {
            p: probability,
            c: price,
            kelly_fraction: fraction,
            bankroll: cash_before.to_decimal(),
        })
        .map_err(|_| LadderError::KellySizing)?;
        ShareAmount::from_whole(quantity.0).map_err(|_| LadderError::Amount)
    };
    let sizing = match economic.sizing.mode {
        SizingModeAudit::Dollar { usd } => {
            let budget = CollateralAmount::from_decimal_exact(
                usd.max(Decimal::ZERO)
                    .round_dp_with_strategy(6, RoundingStrategy::ToZero),
            )
            .map_err(|error| {
                economic_replay_error(format!("economic Dollar budget is invalid: {error}"))
            })?;
            if paper_continuation.is_some_and(|continuation| continuation.version() == 7) && !live {
                BuySizing::DollarUpTo { budget }
            } else {
                BuySizing::Dollar { budget }
            }
        }
        SizingModeAudit::Contract { contracts } => BuySizing::Contract { contracts },
        SizingModeAudit::Kelly { .. } => BuySizing::Kelly {
            allocate: &allocate,
            slippage_rate: economic.sizing.slippage_rate,
        },
    };
    let proportional_cap = CollateralAmount::from_decimal_exact(
        cash_before
            .to_decimal()
            .checked_mul(Decimal::from(economic.risk.snapshot.per_trade_cap_bps))
            .and_then(|value| value.checked_div(Decimal::from(10_000u32)))
            .ok_or_else(|| economic_replay_error("economic per-trade cap arithmetic overflow"))?
            .max(Decimal::ZERO)
            .round_dp_with_strategy(6, RoundingStrategy::ToZero),
    )
    .map_err(|error| {
        economic_replay_error(format!("economic per-trade cap is invalid: {error}"))
    })?;
    let sized = plan_sized_buy_for_route(
        &asks,
        admission.fee_schedule,
        sizing,
        &[cash_before, proportional_cap],
        admission.market.minimum_order_size,
        admission.market.minimum_tick_size,
        economic.balance.band_floor,
        economic.balance.band_ceiling_exclusive,
        economic.balance.chase_ceiling,
        impact_ceiling,
        admission.market.buy_route,
    )
    .map_err(|error| {
        economic_replay_error(format!("economic sized-plan replay failed: {error}"))
    })?;

    Ok(SourceBackedEconomicReplay {
        admission,
        sized,
        cash_before,
    })
}

pub(crate) fn replay_source_backed_economic<L>(
    economic: &EconomicPrepared,
    evidence_cutoff_unix_ms: i64,
    cash_before: CollateralAmount,
    paper_continuation: Option<&DecisionContinuationV3>,
    lookup: L,
) -> Result<SourceBackedEconomicReplay, EconomicReplayError>
where
    L: FnMut(AppendReceipt) -> Result<RecordedEconomicSource, EconomicReplayError>,
{
    replay_source_backed_economic_with_live_binding(
        economic,
        evidence_cutoff_unix_ms,
        cash_before,
        paper_continuation,
        None,
        lookup,
    )
}

/// Rebuild the current-position mids from only the receipt inventory recorded on the admission.
/// Each receipt must be a valid strict Gamma acquisition that actually covered an open position;
/// the shared strict classifier remains the owner of outcome selection and freshness.
fn replay_live_risk_prices(
    positions: &[LivePositionRow],
    price_receipts: &[AppendReceipt],
    evaluated_at_unix_ms: i64,
    source_envelopes: &[EventEnvelope],
    source_receipts: Option<&SourceReceiptIndex>,
) -> Result<BTreeMap<(String, u16), MidPriceObservation>, RiskInputsUnavailable> {
    let ids = positions
        .iter()
        .map(|position| {
            let outcome =
                u16::try_from(position.outcome_id).map_err(|_| RiskInputsUnavailable::Overflow)?;
            Ok(MarketOutcomeId::new(
                MarketId(VenueMarketId(position.market_id.clone())),
                OutcomeId(outcome),
            ))
        })
        .collect::<Result<Vec<_>, RiskInputsUnavailable>>()?;
    futures::executor::block_on(replay_strict_risk_prices(
        &ids,
        price_receipts,
        evaluated_at_unix_ms,
        |receipt| {
            let envelope = match source_receipts {
                Some(index) => index.source_envelope(receipt).map_err(|error| {
                    RiskPriceReplayError::Insufficient(format!(
                        "risk price receipt lookup failed: {error}"
                    ))
                })?,
                None => source_envelopes
                    .iter()
                    .find(|envelope| {
                        envelope.seq == receipt.sequence && envelope.this_hash == receipt.this_hash
                    })
                    .cloned()
                    .ok_or_else(|| {
                        RiskPriceReplayError::Insufficient(
                            "risk price receipt is absent from the source prefix".to_owned(),
                        )
                    })?,
            };
            let received_unix_ms = i64::try_from(
                envelope
                    .received_at
                    .0
                    .unix_timestamp_nanos()
                    .div_euclid(1_000_000),
            )
            .map_err(|_| RiskPriceReplayError::Unavailable(RiskInputsUnavailable::Overflow))?;
            Ok(RecordedPriceAttempt {
                payload: envelope.payload,
                received_unix_ms,
                source_id: envelope.source_id.0,
                schema_version: envelope.schema_version,
                parser_version: envelope.parser_version,
                content_type: envelope.content_type,
            })
        },
    ))
    .map_err(|error| match error {
        RiskPriceReplayError::Unavailable(cause) => cause,
        RiskPriceReplayError::Insufficient(_) => RiskInputsUnavailable::PriceConflict,
    })
}

#[derive(Clone, Copy)]
struct LiveReplayEvidence<'a> {
    source_envelopes: &'a [EventEnvelope],
    source_receipts: Option<&'a SourceReceiptIndex>,
    paper_frames: &'a [Arc<ScannedPaperFrame>],
    observation_pages: &'a LiveObservationPageIndex,
}

#[cfg(test)]
fn verify_replayed_live_risk_with_index(
    account_id: &AccountId,
    preceding_events: &[LiveJournalEvent],
    admission: &pe_execution_core::LiveAdmissionEvaluationAudit,
    evidence: LiveReplayEvidence<'_>,
) -> Result<(), ProjectionReducerError> {
    let derived = derive_projection_rows_with_sources(
        account_id,
        preceding_events,
        evidence.source_envelopes,
    )?;
    verify_live_risk_against(account_id, &derived, admission, evidence)
}

/// Recompose one admission's risk decision and economics from the financial state just before it.
fn verify_live_risk_against(
    account_id: &AccountId,
    derived: &ProjectionDerivation,
    admission: &pe_execution_core::LiveAdmissionEvaluationAudit,
    evidence: LiveReplayEvidence<'_>,
) -> Result<(), ProjectionReducerError> {
    // Pre-Baseline history remains audit-only and owns no financial state.
    if derived.baseline_sequence.is_none() {
        return Ok(());
    }
    if admission.economic.observation.is_none() {
        return Err(ProjectionReducerError::InvalidRiskEvidence);
    }
    let projection = admission
        .identity
        .fill_projection
        .as_deref()
        .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
    let source_trade_id = SourceTradeId(
        projection
            .source_trade_id
            .clone()
            .ok_or(ProjectionReducerError::InvalidRiskEvidence)?,
    );
    let (continuation, correction) = evidence
        .observation_pages
        .get(&source_trade_id)
        .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
    if continuation.facts.wallet.to_string() != projection.leader_wallet
        || continuation.facts.market_id.to_string() != projection.market_id
        || i64::from(continuation.facts.outcome_id.0) != projection.outcome_id
        || continuation.facts.side != Side::Buy
        || projection.side != "buy"
    {
        return Err(ProjectionReducerError::InvalidRiskEvidence);
    }
    let evaluated_at_unix_ms = admission.economic.risk.evaluated_at_unix_ms;
    // Runtime sizes from authenticated free collateral, which the exact cash check equates with
    // journal cash less outstanding receivables.
    let cash_before = CollateralAmount::from_decimal_exact(
        derived
            .economic_cash
            .ok_or(ProjectionReducerError::InvalidRiskEvidence)?
            .checked_sub(derived.receivable)
            .ok_or(ProjectionReducerError::Arithmetic)?,
    )
    .map_err(|_| ProjectionReducerError::Arithmetic)?;
    let source_backed_economic = replay_source_backed_economic_with_live_binding(
        &admission.economic,
        evaluated_at_unix_ms,
        cash_before,
        None,
        Some(LiveObservationBinding {
            account_id,
            identity: &admission.identity,
            continuation,
            correction: correction.as_ref(),
        }),
        |receipt| {
            let envelope = match evidence.source_receipts {
                Some(index) => index
                    .source_envelope(receipt)
                    .map_err(|error| EconomicReplayError(error.to_string()))?,
                None => evidence
                    .source_envelopes
                    .iter()
                    .find(|envelope| {
                        envelope.seq == receipt.sequence && envelope.this_hash == receipt.this_hash
                    })
                    .cloned()
                    .ok_or_else(|| {
                        EconomicReplayError(
                            "economic source receipt is absent from the source prefix".to_owned(),
                        )
                    })?,
            };
            Ok(RecordedEconomicSource {
                payload: envelope.payload,
                observed_at: envelope.observed_at,
                received_at: envelope.received_at,
                source_id: envelope.source_id.0,
                schema_version: envelope.schema_version,
                parser_version: envelope.parser_version,
                content_type: envelope.content_type,
            })
        },
    )
    .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let proposed_debit = source_backed_economic
        .proposed_debit()
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let now = OffsetDateTime::from_unix_timestamp_nanos(
        i128::from(evaluated_at_unix_ms)
            .checked_mul(1_000_000)
            .ok_or(ProjectionReducerError::Arithmetic)?,
    )
    .map_err(|_| ProjectionReducerError::Arithmetic)?;
    let mids = replay_live_risk_prices(
        &derived.positions,
        &admission.economic.risk.price_receipts,
        evaluated_at_unix_ms,
        evidence.source_envelopes,
        evidence.source_receipts,
    )
    .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let paper_prefix = paper_prefix_at_financial_prefix(
        evidence.paper_frames,
        admission.economic.risk.financial_prefix,
        evaluated_at_unix_ms,
    )
    .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let paper_era = paper_era(paper_prefix.to_vec());
    let per_trade_cap_bps = admission.economic.risk.snapshot.per_trade_cap_bps;
    if !(1..=10_000).contains(&per_trade_cap_bps) {
        return Err(ProjectionReducerError::InvalidRiskEvidence);
    }
    let reconstructed = compose_live_risk_audit(
        derived,
        &paper_era,
        &mids,
        &admission.economic.risk.price_receipts,
        now,
        LiveRiskProposal {
            leader_wallet: Some(projection.leader_wallet.clone()),
            market_id: Some(projection.market_id.clone()),
            proposed_debit,
            per_trade_cap_bps,
            drawdown_policy: admission.economic.risk.snapshot.drawdown_policy,
        },
    )
    .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    if reconstructed != admission.economic.risk {
        return Err(ProjectionReducerError::InvalidRiskEvidence);
    }
    source_backed_economic
        .recompose(
            &admission.economic,
            reconstructed,
            admission.identity.config_hash.clone(),
        )
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    Ok(())
}

#[cfg(test)]
fn produced_decision_continuation(
    identity: &LiveOrderIdentity,
    observation: &ObservationEvidence,
    aggregate: pe_source_polymarket_public::ActivityAggregate,
    pages: Vec<(
        PageOccurrence,
        pe_source_polymarket_public::ReconciliationPageEvidence,
    )>,
) -> Result<DecisionContinuationV3, ProjectionReducerError> {
    let projection = identity
        .fill_projection
        .as_deref()
        .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
    let source_trade_id = aggregate.group_id.key().clone();
    if projection.source_trade_id.as_deref() != Some(source_trade_id.0.as_str()) {
        return Err(ProjectionReducerError::InvalidRiskEvidence);
    }
    let wallet = aggregate.group_id.components().wallet;
    let source_epoch = aggregate.source_time.0.unix_timestamp();
    let provenance = match observation.provenance.as_str() {
        "activity_ws" => pe_copy_signal_engine::TradeProvenance::ActivityWs,
        "rest_poll" => pe_copy_signal_engine::TradeProvenance::RestPoll,
        _ => return Err(ProjectionReducerError::InvalidRiskEvidence),
    };
    let page_occurrences = pages
        .iter()
        .map(|(occurrence, _)| occurrence.clone())
        .collect::<Vec<_>>();
    let mut page_evidence = pages
        .into_iter()
        .map(|(_, evidence)| evidence)
        .collect::<Vec<_>>();
    page_evidence.sort_by_key(|page| {
        let bounds = page
            .bounds
            .unwrap_or(pe_source_polymarket_public::ActivityRequestBounds {
                start: None,
                end: i64::MIN,
            });
        (bounds.end, bounds.start, page.offset)
    });
    let fixed_end = page_evidence
        .iter()
        .filter_map(|page| page.bounds.map(|bounds| bounds.end))
        .max()
        .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
    let commitment_payload = crate::bucket_commit::activity_read_commitment_payload_v1(
        wallet,
        fixed_end,
        &page_occurrences,
        &page_evidence,
    )
    .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let read_commitment = AppendReceipt {
        sequence: pe_core_types::EventSeq(
            observation
                .complete_bound_receipt
                .sequence
                .0
                .checked_add(1)
                .ok_or(ProjectionReducerError::InvalidRiskEvidence)?,
        ),
        this_hash: blake3::hash(&commitment_payload),
    };
    let configuration = crate::runtime_config::RuntimeConfig::from_service_config(
        &crate::config::ServiceConfig::default(),
    );
    let decision_inputs_json = serde_json::json!({
        "fixed_end": fixed_end,
        "pages": page_evidence,
    })
    .to_string();
    let temp = tempfile::tempdir().map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let paper_state = Arc::new(
        PaperStateDb::open(&temp.path().join("paper.db"))
            .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?,
    );
    let mut engine = crate::bucket_commit::BucketCommitEngine::load(
        Arc::clone(&paper_state),
        pe_position_ledger::PositionLedger::new(),
    )
    .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let anchor_cutoff = source_epoch.saturating_sub(1);
    paper_state
        .set_cursor(&wallet, anchor_cutoff)
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let captured = crate::position_seeder::ledger_capture(engine.ledger(), &paper_state, wallet)
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    engine
        .install_anchors(&[crate::position_seeder::AnchorInstall {
            newest_activity_unix: None,
            fresh_history: Vec::new(),
            expected_fence: None,
            history_status: None,
            wallet,
            balances: Vec::new(),
            cutoff: anchor_cutoff,
            proof: crate::position_seeder::AnchorProof {
                positions_proof_hash: "fixture-empty".to_owned(),
                activity_bounds_json: "[]".to_owned(),
                source_log_generation: "fixture".to_owned(),
                document: "{}".to_owned(),
                recorded_at_unix: anchor_cutoff,
            },
            expected: crate::position_seeder::AnchorExpectation {
                ledger_hash: captured.hash,
                cursor: captured.cursor,
                anchor_seq: captured.anchor_seq,
                coverage_generation: captured.coverage_generation,
            },
        }])
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let context = crate::bucket_commit::BucketDecisionContext {
        verified_read: None,
        applied_configuration: configuration,
        decision_inputs_json,
        page_occurrences,
        observed_source_receipts: if provenance
            == pe_copy_signal_engine::TradeProvenance::ActivityWs
        {
            HashMap::from([(source_trade_id.clone(), observation.source_receipt)])
        } else {
            HashMap::new()
        },
        reconstruction_quality: ReconstructionQuality::new(100)
            .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?,

        read_commitment: Some(
            crate::bucket_commit::ActivityReadCommitmentReceipt::LegacyV1(read_commitment),
        ),
        signal_config: pe_copy_signal_engine::SignalConfig::default(),
        copy_eligible: true,
        bracket_commit: false,
        recorded_at_unix: source_epoch,
        observation_provenance: HashMap::from([(source_trade_id.clone(), provenance)]),
        no_copy_dispositions: HashMap::new(),
        identity_overrides: HashMap::new(),
        scope_tokens: HashMap::new(),
        identity_unresolved: HashSet::new(),
        restamp_twins: Default::default(),
        history_status: Some(pe_paper_state::WalletHistoryStatusRecord {
            wallet,
            complete: true,
            proof_json: serde_json::json!({"fixture": "complete"}).to_string(),
            updated_at_unix: source_epoch,
        }),
    };
    let result = engine
        .commit(
            vec![aggregate],
            &context,
            crate::bucket_commit::FrozenDecisionBasis {
                win_rate_p: Probability::new(Decimal::ONE)
                    .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?,
                bankroll: Decimal::ONE,
            },
        )
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    if result.pending.as_slice() != [source_trade_id.clone()] {
        return Err(ProjectionReducerError::InvalidRiskEvidence);
    }
    let row = paper_state
        .decision_pending_for(&source_trade_id)
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?
        .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
    DecisionContinuationV3::from_durable(&row)
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)
}

#[cfg(test)]
fn produced_observation_index(
    admission: &pe_execution_core::LiveAdmissionEvaluationAudit,
    source_envelopes: &[EventEnvelope],
) -> Result<LiveObservationPageIndex, ProjectionReducerError> {
    let observation = admission
        .economic
        .observation
        .as_ref()
        .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
    let projection = admission
        .identity
        .fill_projection
        .as_deref()
        .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
    let source_trade_id = SourceTradeId(
        projection
            .source_trade_id
            .clone()
            .ok_or(ProjectionReducerError::InvalidRiskEvidence)?,
    );
    let bound = source_envelopes
        .iter()
        .find(|source| {
            source.seq == observation.complete_bound_receipt.sequence
                && source.this_hash == observation.complete_bound_receipt.this_hash
        })
        .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
    let wallet = WalletAddress::from_hex(&projection.leader_wallet)
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let context = pe_source_polymarket_public::ActivityParseContext {
        source_id: bound.source_id.clone(),
        observed_at: bound.observed_at.clone(),
        received_at: bound.received_at.clone(),
        transport: pe_source_polymarket_public::ActivityTransport::Replay,
    };
    let (generation, acceptance) = crate::bucket_commit::activity_page_generation(
        &bound.source_id.0,
        bound.schema_version,
        bound.parser_version,
        &bound.content_type,
    )
    .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let window = crate::bucket_commit::parse_recorded_activity_page(
        bound.schema_version,
        &bound.payload,
        wallet,
        &context,
        acceptance,
    )
    .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
    let raw_hash = bound.raw_payload_hash.to_hex().to_string();
    let mut page = if crate::bucket_commit::is_v2_activity_page(bound.schema_version) {
        let timestamps = window
            .rows
            .iter()
            .map(|row| row.source_time.0.unix_timestamp())
            .chain(
                window
                    .anomalies
                    .iter()
                    .map(|row| row.source_time.0.unix_timestamp()),
            )
            .collect::<Vec<_>>();
        let start = timestamps
            .iter()
            .min()
            .ok_or(ProjectionReducerError::InvalidRiskEvidence)?
            .saturating_sub(1);
        let end = *timestamps
            .iter()
            .max()
            .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
        let request = pe_source_polymarket_public::V2ActivityRequest::position_changes(
            wallet,
            Some(start),
            end,
            acceptance,
        );
        let request_url = request
            .url("https://data-api.polymarket.com", None)
            .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
        pe_source_polymarket_public::parse_activity_page_v2(
            &bound.payload,
            &request_url,
            &request,
            &context,
        )
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?
        .evidence
    } else {
        let raw_rows = serde_json::from_slice::<Vec<serde_json::Value>>(&bound.payload)
            .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
        let source_epoch = raw_rows
            .iter()
            .filter_map(|row| {
                row.get("timestamp").and_then(|timestamp| {
                    timestamp
                        .as_i64()
                        .or_else(|| timestamp.as_str().and_then(|value| value.parse().ok()))
                })
            })
            .max()
            .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
        let request_url =
            pe_source_polymarket_public::PolymarketEndpoint::UserPositionActivityPage {
                user: wallet.to_string(),
                end: source_epoch,
                start: Some(source_epoch),
                offset: 0,
            }
            .url("https://data-api.polymarket.com");
        pe_source_polymarket_public::ReconciliationPageEvidence {
            has_more: None,
            next_cursor: None,
            anomalies: Vec::new(),
            request_url,
            bounds: Some(pe_source_polymarket_public::ActivityRequestBounds {
                start: Some(source_epoch.saturating_sub(1)),
                end: source_epoch,
            }),
            partition: None,
            offset: 0,
            row_count: u32::try_from(raw_rows.len())
                .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?,
            canonical_page_hash: pe_source_polymarket_public::canonical_page_hash(&bound.payload)
                .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?,
            raw_page_hash: raw_hash.clone(),
            received_at: bound.received_at.clone(),
            schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
            parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
        }
    };
    page.anomalies = window.anomalies.clone();
    let aggregate = window
        .aggregates()
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?
        .into_iter()
        .find(|aggregate| aggregate.group_id.key() == &source_trade_id)
        .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
    let continuation = produced_decision_continuation(
        &admission.identity,
        observation,
        aggregate,
        vec![(
            PageOccurrence {
                request_url: page.request_url.clone(),
                raw_hash,
                receipt: observation.complete_bound_receipt,
            },
            page,
        )],
    );
    let continuation = continuation?;
    // This legacy log harness retains historical schema-2 page envelopes.
    let continuation = if generation == crate::bucket_commit::PageGeneration::Historical {
        DecisionContinuationV3::new(
            continuation.facts,
            continuation.observed_source_receipt,
            continuation.page_occurrences,
            None,
        )
    } else {
        continuation
    };
    Ok(HashMap::from([(source_trade_id, (continuation, None))]))
}

#[cfg(test)]
fn verify_replayed_live_risk(
    account_id: &AccountId,
    preceding_events: &[LiveJournalEvent],
    admission: &pe_execution_core::LiveAdmissionEvaluationAudit,
    source_envelopes: &[EventEnvelope],
    paper_frames: &[Arc<ScannedPaperFrame>],
) -> Result<(), ProjectionReducerError> {
    let observation_pages = produced_observation_index(admission, source_envelopes)?;
    verify_replayed_live_risk_with_index(
        account_id,
        preceding_events,
        admission,
        LiveReplayEvidence {
            source_envelopes,
            source_receipts: None,
            paper_frames,
            observation_pages: &observation_pages,
        },
    )
}

#[cfg(test)]
fn verify_replayed_live_risks(
    account_id: &AccountId,
    events: &[LiveJournalEvent],
    source_envelopes: &[EventEnvelope],
    source_receipts: Option<&SourceReceiptIndex>,
    paper_frames: &[Arc<ScannedPaperFrame>],
    observation_pages: &LiveObservationPageIndex,
) -> Result<(), ProjectionReducerError> {
    let mut timeline = CopyTimeline::default();
    for (event_index, event) in events.iter().enumerate() {
        if let LiveJournalPayload::AdmissionEvaluated(admission) = &event.payload {
            let evidence = LiveReplayEvidence {
                source_envelopes,
                source_receipts,
                paper_frames,
                observation_pages,
            };
            verify_replayed_live_risk_with_index(
                account_id,
                &events[..event_index],
                admission,
                evidence,
            )?;
            timeline.admit(account_id, admission, evidence)?;
        }
        timeline.check(event)?;
    }
    Ok(())
}

/// Wire-two admissions' copy deadlines and the dispatches that expired against them.
#[derive(Default)]
struct CopyTimeline {
    wire_two_admissions: HashMap<String, (LiveOrderIdentity, Option<OffsetDateTime>)>,
    expired_dispatches: HashSet<String>,
}

impl CopyTimeline {
    /// Record a wire-two admission's verified copy deadline; other versions carry none.
    fn admit(
        &mut self,
        account_id: &AccountId,
        admission: &pe_execution_core::LiveAdmissionEvaluationAudit,
        evidence: LiveReplayEvidence<'_>,
    ) -> Result<(), ProjectionReducerError> {
        if admission.economic.version
            != pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION
        {
            return Ok(());
        }
        let projection = admission
            .identity
            .fill_projection
            .as_deref()
            .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
        let source_trade_id = SourceTradeId(
            projection
                .source_trade_id
                .clone()
                .ok_or(ProjectionReducerError::InvalidRiskEvidence)?,
        );
        let (continuation, _) = evidence
            .observation_pages
            .get(&source_trade_id)
            .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
        let deadline = verified_copy_deadline_for_continuation(
            continuation,
            account_id.as_str(),
            &admission.identity,
            &mut |receipt| {
                let envelope = match evidence.source_receipts {
                    Some(index) => index
                        .source_envelope(receipt)
                        .map_err(|error| error.to_string())?,
                    None => evidence
                        .source_envelopes
                        .iter()
                        .find(|envelope| {
                            envelope.seq == receipt.sequence
                                && envelope.this_hash == receipt.this_hash
                        })
                        .cloned()
                        .ok_or_else(|| "source receipt is absent".to_owned())?,
                };
                Ok::<_, String>(CompleteActivityPage::from(envelope))
            },
        )
        .map_err(|_| ProjectionReducerError::InvalidRiskEvidence)?;
        self.wire_two_admissions.insert(
            admission.identity.dispatch_id.clone(),
            (admission.identity.clone(), deadline),
        );
        Ok(())
    }

    fn check(&mut self, event: &LiveJournalEvent) -> Result<(), ProjectionReducerError> {
        verify_copy_timeline_event(
            event,
            &self.wire_two_admissions,
            &mut self.expired_dispatches,
        )
    }
}

fn verify_copy_timeline_event(
    event: &LiveJournalEvent,
    wire_two_admissions: &HashMap<String, (LiveOrderIdentity, Option<OffsetDateTime>)>,
    expired_dispatches: &mut HashSet<String>,
) -> Result<(), ProjectionReducerError> {
    match &event.payload {
        LiveJournalPayload::OrderPreparationFailed(failed)
            if failed.failure
                == pe_execution_core::LiveOrderPreparationFailure::PrePostCopyExpired =>
        {
            let (identity, deadline) = wire_two_admissions
                .get(&failed.identity.dispatch_id)
                .ok_or(ProjectionReducerError::InvalidRiskEvidence)?;
            if identity != &failed.identity
                || !copy_expiry_after_deadline(event.timestamp, *deadline)
                || !expired_dispatches.insert(failed.identity.dispatch_id.clone())
            {
                return Err(ProjectionReducerError::InvalidRiskEvidence);
            }
        }
        LiveJournalPayload::OrderPosted(posted) => {
            if expired_dispatches.contains(&posted.identity.dispatch_id) {
                return Err(ProjectionReducerError::IdentityConflict);
            }
            if let Some((identity, deadline)) =
                wire_two_admissions.get(&posted.identity.dispatch_id)
            {
                let observed_at = match &posted.evidence {
                    RawHttpAttempt::Response(response) => response.observed_at,
                    RawHttpAttempt::TransportFailure(failure) => failure.observed_at,
                };
                if identity != &posted.identity
                    || !copy_post_at_or_before_deadline(event.timestamp, observed_at, *deadline)
                {
                    return Err(ProjectionReducerError::InvalidRiskEvidence);
                }
            }
        }
        _ => {}
    }
    Ok(())
}

fn copy_expiry_after_deadline(failed_at: OffsetDateTime, deadline: Option<OffsetDateTime>) -> bool {
    deadline.is_some_and(|deadline| failed_at > deadline)
}

fn copy_post_at_or_before_deadline(
    event_at: OffsetDateTime,
    observed_at: OffsetDateTime,
    deadline: Option<OffsetDateTime>,
) -> bool {
    event_at == observed_at && deadline.is_none_or(|deadline| observed_at <= deadline)
}

fn build_order_identity(
    seed: &DispatchSeedRow,
    target: &DispatchTargetRow,
    signal: &LeaderSignal,
    admission: &pe_execution_core::LiveAdmissionArtifact,
    plan: &pe_venue_polymarket::LadderPlan,
    book_receipt: AppendReceipt,
    strategy: &pe_strategy_winner_follow::WinnerFollowConfig,
) -> Result<LiveOrderIdentity, FanoutError> {
    validate_live_market_identity(
        &signal.market_id.to_string(),
        &admission.market.condition_id,
    )?;
    let asks = plan
        .used_asks
        .iter()
        .map(|ask| (ask.price, ask.shares))
        .collect::<Vec<_>>();
    let quote_id = hash_json(&(
        "prediction-edge/live-quote/v1",
        &asks,
        plan.best_ask,
        plan.limit_price,
        plan.shares,
        plan.expected_shares()
            .map_err(|error| FanoutError::Signal(error.to_string()))?,
        plan.expected_spend()
            .map_err(|error| FanoutError::Signal(error.to_string()))?,
        plan.vwap(),
        plan.worst_case_debit,
        book_receipt,
    ))?;
    let config_hash = hash_json(&("prediction-edge/live-config/v1", strategy))?;
    let evidence_hashes = vec![
        admission.receipts.gamma.this_hash.to_hex().to_string(),
        admission.receipts.clob_long.this_hash.to_hex().to_string(),
        admission
            .receipts
            .clob_compact
            .this_hash
            .to_hex()
            .to_string(),
        book_receipt.this_hash.to_hex().to_string(),
        quote_id.clone(),
    ];
    let decision_hash = hash_json(&(
        "prediction-edge/live-decision/v1",
        signal,
        &target.account_id,
        &config_hash,
        &quote_id,
        &evidence_hashes,
    ))?;
    Ok(LiveOrderIdentity {
        dispatch_id: seed.dispatch_id.clone(),
        idempotency_key: LiveOrderIdentity::idempotency_key_for(
            &seed.dispatch_id,
            &AccountId::new(&target.account_id)
                .map_err(|error| FanoutError::Signal(error.to_string()))?,
        ),
        quote_id,
        config_hash,
        decision_hash,
        evidence_hashes,
        fill_projection: Some(Box::new(LiveFillProjectionIdentity {
            leader_wallet: signal.leader.to_string(),
            source_trade_id: Some(seed.source_trade_id.clone()),
            market_id: signal.market_id.to_string(),
            outcome_id: i64::from(signal.outcome_id.0),
            side: "buy".to_owned(),
        })),
        schema_version: 1,
        parser_version: 1,
    })
}

fn validate_live_market_identity(
    market_id: &str,
    condition_id: &PolymarketConditionId,
) -> Result<(), FanoutError> {
    if market_id == condition_id.0 {
        Ok(())
    } else {
        Err(FanoutError::Signal(
            "live market ID disagrees with admitted condition ID".to_owned(),
        ))
    }
}

fn hash_json<T: serde::Serialize + ?Sized>(value: &T) -> Result<String, FanoutError> {
    serde_json::to_vec(value)
        .map(|bytes| blake3::hash(&bytes).to_hex().to_string())
        .map_err(|error| FanoutError::Signal(error.to_string()))
}

struct TargetTransition {
    state: &'static str,
    reason: Option<&'static str>,
    freeze: bool,
}

fn outcome_transition(outcome: &LiveOrderOutcome) -> TargetTransition {
    TargetTransition {
        state: outcome.dispatch_state(),
        reason: outcome.terminal_reason(),
        freeze: matches!(outcome, LiveOrderOutcome::Ambiguous { .. }),
    }
}

fn persist_outcome(
    state: &FanoutState,
    target: &DispatchTargetRow,
    outcome: &LiveOrderOutcome,
    now: OffsetDateTime,
) -> Result<(), FanoutError> {
    let transition = outcome_transition(outcome);
    state.config.paper_state.set_dispatch_target_state(
        &target.dispatch_id,
        &target.account_id,
        transition.state,
        transition.reason,
        now.unix_timestamp(),
    )?;
    Ok(())
}

fn terminalize(
    state: &FanoutState,
    target: &DispatchTargetRow,
    reason: &str,
    now: OffsetDateTime,
) -> Result<(), FanoutError> {
    state.config.paper_state.set_dispatch_target_state(
        &target.dispatch_id,
        &target.account_id,
        "terminal",
        Some(reason),
        now.unix_timestamp(),
    )?;
    Ok(())
}

fn refusal_is_transient(outcome: &LiveOrderOutcome) -> bool {
    matches!(
        outcome,
        LiveOrderOutcome::Refused {
            reason: LiveAdmissionRefusal::AccountStateUnavailable(_)
        }
    )
}

fn admission_error_is_transient(error: &LiveVenueAdapterError) -> bool {
    matches!(
        error,
        LiveVenueAdapterError::MarketTransport(_)
            | LiveVenueAdapterError::MarketStatus(429 | 500..=599)
            | LiveVenueAdapterError::SourceLogClosed
    )
}

fn admission_terminal_reason(error: &LiveVenueAdapterError) -> &'static str {
    match error {
        LiveVenueAdapterError::Outcome => "outcome_not_binary",
        LiveVenueAdapterError::MarketStatus(_) => "market_evidence_http_rejected",
        LiveVenueAdapterError::MarketValidation(_) => "market_evidence_invalid",
        LiveVenueAdapterError::Client(_)
        | LiveVenueAdapterError::MarketTransport(_)
        | LiveVenueAdapterError::Redemption(_)
        | LiveVenueAdapterError::SourceLogClosed => "market_evidence_invalid",
    }
}

fn ladder_terminal_reason(error: &LadderError) -> &'static str {
    match error {
        LadderError::NothingAffordable => "nothing_affordable",
        LadderError::BelowBandAsk => "below_live_price_band",
        LadderError::InsufficientDepth => "insufficient_live_depth",
        LadderError::BelowMinimum => "below_minimum_order",
        LadderError::CapExceeded => "cap_exceeded",
        LadderError::NoEdge => "no_edge",
        LadderError::KellySizing => "kelly_sizing_invalid",
        LadderError::Fee(_) => "fee_schedule_invalid",
        LadderError::Amount => "ladder_amount_invalid",
    }
}

fn winner_follow_terminal_reason(error: &WinnerFollowError) -> &'static str {
    match error {
        WinnerFollowError::ShadowMode => "shadow_mode",
        WinnerFollowError::FlipNotApproved => "flip_not_approved",
        WinnerFollowError::NoEdge => "no_edge",
        WinnerFollowError::Blocked(_) => "risk_blocked",
        WinnerFollowError::RiskInputsUnavailable => "risk_inputs_unavailable",
        WinnerFollowError::KellySizing(_) => "kelly_sizing_invalid",
    }
}

#[derive(Default)]
pub(crate) struct ProjectionDerivation {
    pub(crate) fills: Vec<LiveFillRow>,
    pub(crate) positions: Vec<LivePositionRow>,
    pub(crate) custody_positions: Vec<CanonicalPositionAudit>,
    pub(crate) reserved: Decimal,
    pub(crate) economic_cash: Option<Decimal>,
    pub(crate) receivable: Decimal,
    pub(crate) latest_free_collateral: Option<Decimal>,
    pub(crate) latest_reconciled_at: Option<String>,
    pub(crate) baseline_equity: Option<CollateralAmount>,
    pub(crate) baseline_cutoff_unix: Option<i64>,
    pub(crate) baseline_sequence: Option<u64>,
    pub(crate) account_binding: Option<LiveAccountBindingAudit>,
    pub(crate) daily_marks: BTreeMap<i64, CollateralAmount>,
    pub(crate) realized_closes: Vec<(i64, Decimal)>,
    pub(crate) validated_prepared_sequences: BTreeSet<u64>,
    pub(crate) pending_approved_admission_keys: BTreeSet<String>,
    open_exposures: Vec<LiveOpenExposure>,
    receivable_by_condition: BTreeMap<String, CollateralAmount>,
}

#[derive(Debug, Clone)]
struct LiveOpenExposure {
    leader_wallet: String,
    market_id: String,
    debit: CollateralAmount,
}

#[derive(Debug, Clone, thiserror::Error)]
pub(crate) enum ProjectionReducerError {
    #[error("a second Baseline mark exists in the same account era")]
    DuplicateBaseline,
    #[error("Baseline must bind empty venue inventory and exact zero-position equity")]
    InvalidBaseline,
    #[error("retained authenticated-account evidence is missing, malformed, or inconsistent")]
    InvalidAccountEvidence,
    #[error(
        "recorded risk decision disagrees with deterministic risk evaluation or is not approved"
    )]
    InvalidRiskDecision,
    #[error(
        "recorded risk snapshot, financial prefix, price receipts, or decision disagrees with reconstructed evidence"
    )]
    InvalidRiskEvidence,
    #[error("retained Gamma receipt or admitted BUY route is invalid")]
    InvalidBuyRoute,
    #[error("OrderPrepared has no single matching replay-approved admission")]
    MissingApprovedAdmission,
    #[error("retained complete-position evidence is missing, malformed, or inconsistent")]
    InvalidPositionEvidence,
    #[error("retained historical-price evidence is missing, malformed, or inconsistent")]
    InvalidPriceEvidence,
    #[error("duplicate prepared/finalized identity conflicts with prior journal content")]
    IdentityConflict,
    #[error("OrderFillFinalized has no matching prepared record")]
    MissingPrepared,
    #[error("OrderFillFinalized prepared sequence is wrong")]
    PreparedSequenceMismatch,
    #[error("OrderFillFinalized violates its prepared order economics or identity")]
    InvalidFinalizedFill,
    #[error("OrderFillFinalized retained Polygon evidence is invalid")]
    InvalidFinalityEvidence,
    #[error("Polygon finality evidence conflicts with an earlier immutable observation")]
    FinalityObservationConflict,
    #[error("OrderFillFinalized appeared after a terminal Polygon finality conflict")]
    FinalityConflictFrozen,
    #[error("OrderFillFinalized appeared after its condition was finalized")]
    FillAfterResolution,
    #[error("a ResolutionFinalized condition still has a nonterminal prepared order")]
    ResolutionWithPendingOrder,
    #[error("canonical payout vector is invalid")]
    InvalidPayout,
    #[error("ResolutionFinalized source evidence or admission mapping is invalid")]
    InvalidResolutionEvidence,
    #[error("verified fills for a condition disagree on route, outcome IDs, or wallet")]
    ConflictingHeldCondition,
    #[error("Router redemption journal evidence or transition is invalid")]
    InvalidRouterRedemption,
    #[error("a Router redemption record is stamped before its predecessor")]
    RouterPredecessorAfterStamp,
    #[error("finalized financial arithmetic overflowed")]
    Arithmetic,
    #[error("finalized fill is missing its journal-owned projection identity")]
    MissingProjectionIdentity,
    #[error("finalized principal/quantity does not form a valid fill price")]
    InvalidFillPrice,
    #[error("custody venue inventory disagrees with journal-derived inventory")]
    CustodyInventoryMismatch,
    #[error("authenticated collateral disagrees with economic cash and receivable")]
    CashMismatch,
    #[error("custody reconciliation has no matching confirmed redemption attempt")]
    CustodyWithoutConfirmedRedemption,
    #[error("portfolio mark prices are missing, duplicated, or inconsistent")]
    InvalidMarkPrices,
    #[error("portfolio mark equity disagrees with finalized economics")]
    InvalidMarkEquity,
    #[error("a Daily portfolio mark repeats a cutoff in the same account era")]
    DuplicateDailyMark,
    #[error("a Daily portfolio mark is not a causal UTC-midnight observation")]
    InvalidDailyMark,
    #[error("a source-citing record is stamped before its evidence was received")]
    EvidenceAfterStamp,
    #[error(
        "a collateral credit is not the surplus over journal cash with nothing reserved or receivable"
    )]
    InvalidCollateralCredit,
}

#[cfg(test)]
pub(crate) fn derive_projection_rows(
    account_id: &AccountId,
    events: &[LiveJournalEvent],
) -> Result<ProjectionDerivation, ProjectionReducerError> {
    derive_projection_rows_with_sources(account_id, events, &[])
}

/// The financial projection reducer, advanced one journal record at a time. A record that fails
/// leaves the reducer unusable; callers discard it.
/// History-sized maps share structure: the copy made once per crossed midnight shares them, and
/// the next write copies only the nodes it touches. The copy still duplicates `realized_closes`
/// (one entry per resolved condition) and the small per-order state.
#[derive(Clone)]
struct ProjectionReducer {
    account_id: AccountId,
    baseline_seen: bool,
    economic_cash: Option<Decimal>,
    fills: FinalizedFills,
    prepared_orders: PreparedOrders,
    evaluated_admissions: imbl::OrdSet<String>,
    approved_admissions: BTreeMap<
        String,
        (
            Box<pe_execution_core::LiveAdmissionEvaluationAudit>,
            PolymarketBuyRoute,
        ),
    >,
    reservations: BTreeMap<String, Decimal>,
    resolutions: imbl::OrdMap<String, Arc<pe_execution_core::ResolutionFinalizedAudit>>,
    receivable_by_condition: BTreeMap<String, CollateralAmount>,
    latest_free_collateral: Option<Decimal>,
    latest_reconciled_at: Option<String>,
    daily_marks: BTreeMap<i64, CollateralAmount>,
    baseline_equity: Option<CollateralAmount>,
    baseline_cutoff_unix: Option<i64>,
    baseline_sequence: Option<u64>,
    realized_closes: Vec<(i64, Decimal)>,
    custody_facts: imbl::HashMap<
        RedemptionAttemptIdentity,
        Arc<pe_execution_core::RedemptionCustodyReconciledAudit>,
    >,
    polygon_finality: imbl::OrdMap<String, PolygonFinalityAuditState>,
    terminal_reconciliations: imbl::OrdMap<String, Arc<LiveOrderReconciliationAudit>>,
    matched_transaction_hashes: imbl::OrdMap<String, BTreeSet<String>>,
    current_account_binding: Option<LiveAccountBindingAudit>,
    /// Token identities of every `OrderPrepared` applied so far, Baseline or not; `None` once two
    /// of them conflict.
    prior_prepared_tokens: Option<Arc<ActivityAssetMapping>>,
    /// Token identities of the accepted post-Baseline `OrderPrepared` records; `None` once two of
    /// them conflict.
    prepared_tokens: Option<Arc<ActivityAssetMapping>>,
    redemption_attempts: pe_execution_core::RedemptionAttempts,
    router_redemptions: imbl::OrdMap<String, RouterFamily>,
    /// Finalized fill keys by their prepared order's condition.
    fills_by_condition: imbl::OrdMap<String, BTreeSet<String>>,
    /// Conditions holding a finalized fill and no resolution yet.
    unresolved_fill_conditions: BTreeSet<String>,
}

impl ProjectionReducer {
    fn new(account_id: AccountId) -> Self {
        Self {
            account_id,
            baseline_seen: false,
            economic_cash: None,
            fills: imbl::OrdMap::new(),
            prepared_orders: imbl::OrdMap::new(),
            evaluated_admissions: imbl::OrdSet::new(),
            approved_admissions: BTreeMap::new(),
            reservations: BTreeMap::new(),
            resolutions: imbl::OrdMap::new(),
            receivable_by_condition: BTreeMap::new(),
            latest_free_collateral: None,
            latest_reconciled_at: None,
            daily_marks: BTreeMap::new(),
            baseline_equity: None,
            baseline_cutoff_unix: None,
            baseline_sequence: None,
            realized_closes: Vec::new(),
            custody_facts: imbl::HashMap::new(),
            polygon_finality: imbl::OrdMap::new(),
            terminal_reconciliations: imbl::OrdMap::new(),
            matched_transaction_hashes: imbl::OrdMap::new(),
            current_account_binding: None,
            prior_prepared_tokens: Some(Arc::new(ActivityAssetMapping::from_rows(&[]))),
            prepared_tokens: Some(Arc::new(ActivityAssetMapping::from_rows(&[]))),
            redemption_attempts: pe_execution_core::RedemptionAttempts::default(),
            router_redemptions: imbl::OrdMap::new(),
            fills_by_condition: imbl::OrdMap::new(),
            unresolved_fill_conditions: BTreeSet::new(),
        }
    }

    /// Apply the next record of this account's journal. A Daily mark is checked against
    /// `cutoff`, the financial view of its cutoff supplied by [`ProjectionFold`].
    fn apply(
        &mut self,
        event: &LiveJournalEvent,
        source_envelopes: &[EventEnvelope],
        cutoff: Option<&Result<ProjectionDerivation, ProjectionReducerError>>,
    ) -> Result<(), ProjectionReducerError> {
        self.apply_router_redemption(event)?;
        self.apply_record(event, source_envelopes, cutoff)?;
        if let LiveJournalPayload::OrderPrepared(prepared) = &event.payload {
            insert_prepared_tokens(&mut self.prior_prepared_tokens, prepared);
        }
        self.redemption_attempts.apply(event);
        Ok(())
    }

    fn apply_record(
        &mut self,
        event: &LiveJournalEvent,
        source_envelopes: &[EventEnvelope],
        cutoff: Option<&Result<ProjectionDerivation, ProjectionReducerError>>,
    ) -> Result<(), ProjectionReducerError> {
        if event.account_id != self.account_id {
            return Err(ProjectionReducerError::IdentityConflict);
        }
        let baseline_mark = matches!(
            &event.payload,
            LiveJournalPayload::AccountPortfolioMarked(mark) if mark.kind == MarkKind::Baseline
        );
        if baseline_mark || self.baseline_seen {
            require_evidence_before_stamp(event, source_envelopes)?;
        }
        let Self {
            account_id,
            baseline_seen,
            economic_cash,
            fills,
            prepared_orders,
            evaluated_admissions,
            approved_admissions,
            reservations,
            resolutions,
            receivable_by_condition,
            latest_free_collateral,
            latest_reconciled_at,
            daily_marks,
            baseline_equity,
            baseline_cutoff_unix,
            baseline_sequence,
            realized_closes,
            custody_facts,
            polygon_finality,
            terminal_reconciliations,
            matched_transaction_hashes,
            current_account_binding,
            prior_prepared_tokens,
            prepared_tokens,
            redemption_attempts,
            router_redemptions: _,
            fills_by_condition,
            unresolved_fill_conditions,
        } = self;
        let account_id = &*account_id;
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &event.payload
            && mark.kind == MarkKind::Baseline
        {
            if *baseline_seen {
                return Err(ProjectionReducerError::DuplicateBaseline);
            }
            verify_account_binding(&mark.account_binding, account_id)?;
            verify_account_state(&mark.account_state, &mark.account_binding)?;
            let raw_positions = replay_position_evidence(
                &mark.venue_position_evidence,
                source_envelopes,
                &mark.account_binding,
                prior_prepared_tokens.as_deref(),
            )?;
            if mark.venue_position_evidence.requested_wallet != mark.account_binding.custody_wallet
            {
                return Err(ProjectionReducerError::InvalidPositionEvidence);
            }
            if canonical_positions(&mark.venue_positions)? != canonical_positions(&raw_positions)?
                || !mark.venue_positions.is_empty()
                || !raw_positions.is_empty()
                || !mark.marked_positions.is_empty()
                || !mark.prices.is_empty()
                || mark.equity == CollateralAmount::ZERO
                || mark.equity != mark.account_state.collateral_balance
            {
                return Err(ProjectionReducerError::InvalidBaseline);
            }
            *baseline_seen = true;
            *baseline_equity = Some(mark.equity);
            *baseline_cutoff_unix = Some(mark.cutoff_unix);
            *baseline_sequence = Some(event.seq);
            *economic_cash = Some(mark.equity.to_decimal());
            *current_account_binding = Some(mark.account_binding.clone());
            *latest_free_collateral = Some(mark.account_state.collateral_balance.to_decimal());
            *latest_reconciled_at = format_observed_at(mark.account_state.observed_at);
            return Ok(());
        }
        if !*baseline_seen {
            // Everything before the first synchronized Baseline is retained audit only.
            return Ok(());
        }
        match &event.payload {
            LiveJournalPayload::OrderPrepared(order) => {
                let key = order.identity.dispatch_id.clone();
                let (admission, route) = approved_admissions
                    .remove(&key)
                    .ok_or(ProjectionReducerError::MissingApprovedAdmission)?;
                if admission.identity != order.identity
                    || admission.frozen_binding != order.frozen_binding
                    || admission.economic != order.economic
                    || admission.account_state.as_ref() != Some(&order.account_state)
                    || order.prepared.condition_id != order.economic.market.condition_id
                    || order.prepared.outcome_id.0 != u16::from(order.economic.market.outcome_index)
                    || order.prepared.token_id != order.economic.market.token_id
                    || order.prepared.verify_buy_route(route).is_err()
                {
                    return Err(ProjectionReducerError::IdentityConflict);
                }
                if let Some((existing_seq, existing, _)) = prepared_orders.get(&key) {
                    if *existing_seq != event.seq || existing.as_ref() != order.as_ref() {
                        return Err(ProjectionReducerError::IdentityConflict);
                    }
                } else {
                    reservations.insert(
                        key.clone(),
                        order.economic.balance.worst_case_debit.to_decimal(),
                    );
                    insert_prepared_tokens(prepared_tokens, order);
                    prepared_orders.insert(key, (event.seq, order.clone(), false));
                }
            }
            LiveJournalPayload::AdmissionEvaluated(admission) => {
                let key = admission.identity.dispatch_id.clone();
                if evaluated_admissions.insert(key.clone()).is_some() {
                    return Err(ProjectionReducerError::IdentityConflict);
                }
                let binding = current_account_binding
                    .as_ref()
                    .ok_or(ProjectionReducerError::InvalidAccountEvidence)?;
                let receipt = admission.economic.admission.receipts.gamma;
                let gamma = source_envelopes
                    .iter()
                    .find(|envelope| {
                        envelope.seq == receipt.sequence && envelope.this_hash == receipt.this_hash
                    })
                    .ok_or(ProjectionReducerError::InvalidBuyRoute)?;
                if gamma.received_at.0 > event.timestamp {
                    return Err(ProjectionReducerError::InvalidBuyRoute);
                }
                let route = route_from_gamma(&admission.economic, gamma)?;
                verify_live_admission_evaluation(
                    admission,
                    event.timestamp,
                    Some(binding),
                    Some(route),
                )
                .map_err(|error| match error {
                    LiveAdmissionEvaluationError::InvalidRiskDecision => {
                        ProjectionReducerError::InvalidRiskDecision
                    }
                    LiveAdmissionEvaluationError::InvalidAccountEvidence
                    | LiveAdmissionEvaluationError::Journal(_) => {
                        ProjectionReducerError::InvalidAccountEvidence
                    }
                })?;
                if admission.verdict == pe_execution_core::LiveAdmissionVerdict::Approved {
                    approved_admissions.insert(key, (admission.clone(), route));
                }
            }
            LiveJournalPayload::OrderPreparationFailed(failed) => {
                let key = &failed.identity.dispatch_id;
                if let Some((admission, _)) = approved_admissions.remove(key) {
                    if admission.identity != failed.identity {
                        return Err(ProjectionReducerError::IdentityConflict);
                    }
                } else {
                    let (_, prepared, terminal) = prepared_orders
                        .get_mut(key)
                        .ok_or(ProjectionReducerError::MissingApprovedAdmission)?;
                    if prepared.identity != failed.identity || *terminal {
                        return Err(ProjectionReducerError::IdentityConflict);
                    }
                    *terminal = true;
                    reservations.remove(key);
                }
            }
            LiveJournalPayload::OrderPosted(posted) => {
                let Some((prepared_seq, prepared, terminal)) =
                    prepared_orders.get(&posted.identity.dispatch_id)
                else {
                    return Err(ProjectionReducerError::MissingPrepared);
                };
                if *terminal
                    || !prepared_order_fact_matches(
                        *prepared_seq,
                        &prepared.identity,
                        &prepared.prepared.order_hash,
                        PreparedOrderFact::Posted(posted),
                    )
                {
                    return Err(ProjectionReducerError::IdentityConflict);
                }
            }
            LiveJournalPayload::OrderReconciled(reconciled) => {
                let key = reconciled.identity.dispatch_id.clone();
                let Some((prepared_seq, prepared, terminal)) = prepared_orders.get_mut(&key) else {
                    return Err(ProjectionReducerError::MissingPrepared);
                };
                if *terminal {
                    if terminal_reconciliations
                        .get(&key)
                        .is_some_and(|prior| prior.as_ref() == reconciled.as_ref())
                    {
                        return Ok(());
                    }
                    return Err(ProjectionReducerError::IdentityConflict);
                }
                if !prepared_order_fact_matches(
                    *prepared_seq,
                    &prepared.identity,
                    &prepared.prepared.order_hash,
                    PreparedOrderFact::Reconciled(reconciled),
                ) {
                    return Err(ProjectionReducerError::IdentityConflict);
                }
                if let LiveJournalOrderOutcome::Matched {
                    transaction_hashes, ..
                } = &reconciled.outcome
                {
                    matched_transaction_hashes
                        .entry(key.clone())
                        .or_default()
                        .extend(transaction_hashes.iter().cloned());
                }
                if reconciled.source == LiveReconciliationSource::PolygonFinality {
                    let transaction_hashes = matched_transaction_hashes
                        .get(&key)
                        .map(|hashes| hashes.iter().cloned().collect::<Vec<_>>())
                        .unwrap_or_default();
                    let state = polygon_finality.entry(key.clone()).or_default();
                    let immutable = verify_polygon_reconciliation(
                        prepared,
                        &transaction_hashes,
                        reconciled,
                        &state.immutable_receipts,
                    )
                    .map_err(|_| ProjectionReducerError::InvalidFinalityEvidence)?;
                    match &reconciled.outcome {
                        LiveJournalOrderOutcome::FinalityPending { .. } => {
                            if matches!(
                                state.phase,
                                PolygonFinalityPhase::Conflict | PolygonFinalityPhase::Finalized
                            ) {
                                return Err(ProjectionReducerError::FinalityObservationConflict);
                            }
                            state.phase = PolygonFinalityPhase::Pending;
                            state.immutable_receipts.extend(immutable);
                        }
                        LiveJournalOrderOutcome::FinalityConflict { .. } => {
                            if matches!(
                                state.phase,
                                PolygonFinalityPhase::Conflict | PolygonFinalityPhase::Finalized
                            ) {
                                return Err(ProjectionReducerError::FinalityObservationConflict);
                            }
                            state.phase = PolygonFinalityPhase::Conflict;
                            *terminal = true;
                            terminal_reconciliations.insert(key.clone(), reconciled.clone());
                        }
                        _ => return Err(ProjectionReducerError::InvalidFinalityEvidence),
                    }
                }
                if matches!(
                    reconciled.outcome,
                    LiveJournalOrderOutcome::Killed { .. }
                        | LiveJournalOrderOutcome::Rejected { .. }
                ) {
                    reservations.remove(&reconciled.identity.dispatch_id);
                    *terminal = true;
                    terminal_reconciliations.insert(key, reconciled.clone());
                }
            }
            LiveJournalPayload::OrderFillFinalized(finalized) => {
                let key = finalized.identity.dispatch_id.clone();
                let Some((prepared_seq, prepared_audit, terminal)) = prepared_orders.get_mut(&key)
                else {
                    return Err(ProjectionReducerError::MissingPrepared);
                };
                if !prepared_order_fact_matches(
                    *prepared_seq,
                    &prepared_audit.identity,
                    &prepared_audit.prepared.order_hash,
                    PreparedOrderFact::Finalized(finalized),
                ) {
                    return Err(ProjectionReducerError::PreparedSequenceMismatch);
                }
                if polygon_finality
                    .get(&key)
                    .is_some_and(|state| state.phase == PolygonFinalityPhase::Conflict)
                {
                    return Err(ProjectionReducerError::FinalityConflictFrozen);
                }
                if *terminal && !fills.contains_key(&key) {
                    return Err(ProjectionReducerError::InvalidFinalizedFill);
                }
                let finality_state = polygon_finality.entry(key.clone()).or_default();
                let authenticated_transaction_hashes = matched_transaction_hashes
                    .get(&key)
                    .cloned()
                    .unwrap_or_default();
                verify_polygon_finalized(
                    prepared_audit,
                    &authenticated_transaction_hashes,
                    finalized,
                    &finality_state.immutable_receipts,
                )
                .map_err(|_| ProjectionReducerError::InvalidFinalityEvidence)?;
                finality_state.phase = PolygonFinalityPhase::Finalized;
                if resolutions.contains_key(&prepared_audit.prepared.condition_id.0) {
                    return Err(ProjectionReducerError::FillAfterResolution);
                }
                let projection = finalized
                    .identity
                    .fill_projection
                    .as_deref()
                    .ok_or(ProjectionReducerError::MissingProjectionIdentity)?;
                let fill_price = finalized
                    .principal
                    .to_decimal()
                    .checked_div(finalized.quantity.to_decimal())
                    .and_then(|price| Price::new(price).ok())
                    .ok_or(ProjectionReducerError::InvalidFillPrice)?
                    .0;
                let event_seq =
                    i64::try_from(event.seq).map_err(|_| ProjectionReducerError::Arithmetic)?;
                let row = LiveFillRow {
                    account_id: account_id.as_str().to_owned(),
                    idempotency_key: finalized.identity.idempotency_key.clone(),
                    leader_wallet: projection.leader_wallet.clone(),
                    source_trade_id: projection.source_trade_id.clone(),
                    market_id: projection.market_id.clone(),
                    outcome_id: projection.outcome_id,
                    side: projection.side.clone(),
                    contracts: finalized.quantity.to_decimal(),
                    fill_price,
                    entry_unix: Some(event.timestamp.unix_timestamp()),
                    event_seq,
                };
                if let Some((existing, existing_row)) = fills.get(&key) {
                    if !same_finalized_fill(existing, finalized)
                        || existing_row.idempotency_key != row.idempotency_key
                    {
                        return Err(ProjectionReducerError::IdentityConflict);
                    }
                    return Ok(());
                }
                let debit = finalized
                    .principal
                    .to_decimal()
                    .checked_add(finalized.fee.to_decimal())
                    .ok_or(ProjectionReducerError::Arithmetic)?;
                *economic_cash = Some(
                    economic_cash
                        .ok_or(ProjectionReducerError::InvalidBaseline)?
                        .checked_sub(debit)
                        .ok_or(ProjectionReducerError::Arithmetic)?,
                );
                reservations.remove(&key);
                *terminal = true;
                let condition = prepared_audit.prepared.condition_id.0.clone();
                fills_by_condition
                    .entry(condition.clone())
                    .or_default()
                    .insert(key.clone());
                unresolved_fill_conditions.insert(condition);
                fills.insert(key, (Arc::clone(finalized), row));
            }
            LiveJournalPayload::ResolutionFinalized(resolution) => {
                let payout = BinaryPayoutVector::from_canonical_json(
                    &resolution.payout_by_outcome_index_json,
                )
                .map_err(|_| ProjectionReducerError::InvalidPayout)?;
                let condition = resolution.condition_id.0.clone();
                HeldCondition::from_fills(
                    &condition,
                    prepared_orders,
                    fills,
                    fills_by_condition.get(&condition),
                )?;
                verify_resolution_evidence(
                    resolution,
                    source_envelopes,
                    prepared_orders.values().map(|(_, order, _)| order.as_ref()),
                )?;
                if let Some(existing) = resolutions.get(&condition) {
                    if existing.as_ref() != resolution.as_ref() {
                        return Err(ProjectionReducerError::IdentityConflict);
                    }
                    return Ok(());
                }
                if prepared_orders.values().any(|(_, order, terminal)| {
                    order.prepared.condition_id.0 == condition && !*terminal
                }) {
                    return Err(ProjectionReducerError::ResolutionWithPendingOrder);
                }
                let condition_fills = fills_by_condition.get(&condition);
                let credit = resolution_credit(
                    &condition,
                    &payout,
                    prepared_orders,
                    fills,
                    condition_fills,
                )?;
                let closed_cost = condition_fills.into_iter().flatten().try_fold(
                    CollateralAmount::ZERO,
                    |total, key| {
                        let (Some((fill, _)), Some((_, order, _))) =
                            (fills.get(key), prepared_orders.get(key))
                        else {
                            return Err(ProjectionReducerError::MissingPrepared);
                        };
                        if order.prepared.condition_id.0 != condition {
                            return Ok(total);
                        }
                        let debit = fill
                            .principal
                            .checked_add(fill.fee)
                            .map_err(|_| ProjectionReducerError::Arithmetic)?;
                        total
                            .checked_add(debit)
                            .map_err(|_| ProjectionReducerError::Arithmetic)
                    },
                )?;
                let realized = credit
                    .to_decimal()
                    .checked_sub(closed_cost.to_decimal())
                    .ok_or(ProjectionReducerError::Arithmetic)?;
                realized_closes.push((event.timestamp.unix_timestamp(), realized));
                *economic_cash = Some(
                    economic_cash
                        .ok_or(ProjectionReducerError::InvalidBaseline)?
                        .checked_add(credit.to_decimal())
                        .ok_or(ProjectionReducerError::Arithmetic)?,
                );
                // Every resolved holding, a zero payout included, awaits custody of its tokens.
                receivable_by_condition.insert(condition.clone(), credit);
                unresolved_fill_conditions.remove(&condition);
                resolutions.insert(condition, Arc::clone(resolution));
            }
            LiveJournalPayload::RedemptionCustodyReconciled(custody) => {
                if let Some(existing) = custody_facts.get(&custody.identity) {
                    if existing.as_ref() != custody.as_ref() {
                        return Err(ProjectionReducerError::IdentityConflict);
                    }
                    return Ok(());
                }
                let attempts = &*redemption_attempts;
                if !matches!(
                    attempts
                        .get(&custody.identity)
                        .map(|attempt| &attempt.state),
                    Some(RedemptionAttemptState::ConfirmedAwaitingBalance { .. })
                ) {
                    return Err(ProjectionReducerError::CustodyWithoutConfirmedRedemption);
                }
                // Custody consumes the condition's outstanding receivable, a zero payout included.
                let condition = custody.identity.condition_id.0.clone();
                if !receivable_by_condition.contains_key(&condition) {
                    return Err(ProjectionReducerError::IdentityConflict);
                }
                let binding = current_account_binding
                    .as_ref()
                    .ok_or(ProjectionReducerError::InvalidAccountEvidence)?;
                verify_account_state(&custody.account_state, binding)?;
                let raw_positions = replay_position_receipts_legacy(
                    &custody.venue_position_receipts,
                    source_envelopes,
                    &custody.identity.custody_wallet,
                    binding,
                    prepared_tokens.as_deref(),
                )?;
                if canonical_positions(&custody.venue_positions)?
                    != canonical_positions(&raw_positions)?
                {
                    return Err(ProjectionReducerError::CustodyInventoryMismatch);
                }
                receivable_by_condition.remove(&condition);
                let expected = derive_custody_positions(
                    prepared_orders,
                    fills,
                    resolutions,
                    receivable_by_condition,
                    &custody_fill_keys(
                        fills_by_condition,
                        unresolved_fill_conditions,
                        receivable_by_condition,
                    ),
                )?;
                if without_redeemable(canonical_positions(&custody.venue_positions)?)
                    != without_redeemable(expected)
                {
                    return Err(ProjectionReducerError::CustodyInventoryMismatch);
                }
                // The payout moves from receivable to collateral; any credit that landed while it
                // was outstanding is the surplus and is recognized here.
                let accounted = custody
                    .account_state
                    .collateral_balance
                    .to_decimal()
                    .checked_add(sum_receivable(receivable_by_condition)?.to_decimal())
                    .ok_or(ProjectionReducerError::Arithmetic)?;
                if accounted < economic_cash.ok_or(ProjectionReducerError::InvalidBaseline)? {
                    return Err(ProjectionReducerError::CashMismatch);
                }
                *economic_cash = Some(accounted);
                *latest_free_collateral =
                    Some(custody.account_state.collateral_balance.to_decimal());
                *latest_reconciled_at = format_observed_at(custody.account_state.observed_at);
                custody_facts.insert(custody.identity.clone(), Arc::clone(custody));
            }
            LiveJournalPayload::AccountPortfolioMarked(mark) if mark.kind == MarkKind::Daily => {
                if daily_marks.contains_key(&mark.cutoff_unix) {
                    return Err(ProjectionReducerError::DuplicateDailyMark);
                }
                if mark.cutoff_unix.rem_euclid(86_400) != 0
                    || daily_marks
                        .last_key_value()
                        .is_some_and(|(prior, _)| *prior >= mark.cutoff_unix)
                {
                    return Err(ProjectionReducerError::InvalidDailyMark);
                }
                verify_account_binding(&mark.account_binding, account_id)?;
                if current_account_binding.as_ref() != Some(&mark.account_binding) {
                    return Err(ProjectionReducerError::InvalidAccountEvidence);
                }
                verify_account_state(&mark.account_state, &mark.account_binding)?;
                if mark.venue_position_evidence.requested_wallet
                    != mark.account_binding.custody_wallet
                {
                    return Err(ProjectionReducerError::InvalidPositionEvidence);
                }
                let raw_positions = replay_position_evidence(
                    &mark.venue_position_evidence,
                    source_envelopes,
                    &mark.account_binding,
                    prior_prepared_tokens.as_deref(),
                )?;
                if canonical_positions(&mark.venue_positions)?
                    != canonical_positions(&raw_positions)?
                {
                    return Err(ProjectionReducerError::CustodyInventoryMismatch);
                }
                let current_expected = derive_custody_positions(
                    prepared_orders,
                    fills,
                    resolutions,
                    receivable_by_condition,
                    &custody_fill_keys(
                        fills_by_condition,
                        unresolved_fill_conditions,
                        receivable_by_condition,
                    ),
                )?;
                if without_redeemable(canonical_positions(&mark.venue_positions)?)
                    != without_redeemable(current_expected)
                {
                    return Err(ProjectionReducerError::CustodyInventoryMismatch);
                }
                require_cash_reconciliation(
                    mark.account_state.collateral_balance,
                    economic_cash.ok_or(ProjectionReducerError::InvalidBaseline)?,
                    sum_receivable(receivable_by_condition)?,
                )?;
                let bounded = match cutoff {
                    Some(Ok(bounded)) => bounded,
                    Some(Err(error)) => return Err(error.clone()),
                    None => return Err(ProjectionReducerError::InvalidDailyMark),
                };
                let mut price_receipts = BTreeSet::new();
                for price in &mark.prices {
                    if !price_receipts.insert((
                        price.receipt.sequence,
                        price.receipt.this_hash.to_hex().to_string(),
                    )) {
                        return Err(ProjectionReducerError::InvalidPriceEvidence);
                    }
                    let mut matching = bounded.custody_positions.iter().filter(|position| {
                        !position.redeemable
                            && position.condition_id == price.condition_id
                            && position.outcome_index == price.outcome_index
                    });
                    let position = matching
                        .next()
                        .ok_or(ProjectionReducerError::InvalidPriceEvidence)?;
                    if matching.next().is_some() {
                        return Err(ProjectionReducerError::InvalidPriceEvidence);
                    }
                    verify_mark_price(
                        price,
                        &position.token_id.0,
                        mark.cutoff_unix,
                        source_envelopes,
                    )?;
                }
                daily_marks.insert(mark.cutoff_unix, mark.equity);
                let expected = canonical_positions(&bounded.custody_positions)?;
                if canonical_positions(&mark.marked_positions)? != expected {
                    return Err(ProjectionReducerError::CustodyInventoryMismatch);
                }
                require_mark_equity_for_positions(
                    mark,
                    bounded
                        .economic_cash
                        .ok_or(ProjectionReducerError::InvalidBaseline)?,
                    &bounded.custody_positions,
                )?;
            }
            LiveJournalPayload::CollateralCredited(credit) => {
                verify_account_binding(&credit.account_binding, account_id)?;
                if current_account_binding.as_ref() != Some(&credit.account_binding) {
                    return Err(ProjectionReducerError::InvalidAccountEvidence);
                }
                verify_account_state(&credit.account_state, &credit.account_binding)?;
                if credit.venue_position_evidence.requested_wallet
                    != credit.account_binding.custody_wallet
                {
                    return Err(ProjectionReducerError::InvalidPositionEvidence);
                }
                let raw_positions = replay_position_evidence(
                    &credit.venue_position_evidence,
                    source_envelopes,
                    &credit.account_binding,
                    prior_prepared_tokens.as_deref(),
                )?;
                if canonical_positions(&credit.venue_positions)?
                    != canonical_positions(&raw_positions)?
                {
                    return Err(ProjectionReducerError::CustodyInventoryMismatch);
                }
                let expected = derive_custody_positions(
                    prepared_orders,
                    fills,
                    resolutions,
                    receivable_by_condition,
                    &custody_fill_keys(
                        fills_by_condition,
                        unresolved_fill_conditions,
                        receivable_by_condition,
                    ),
                )?;
                if without_redeemable(canonical_positions(&credit.venue_positions)?)
                    != without_redeemable(expected)
                {
                    return Err(ProjectionReducerError::CustodyInventoryMismatch);
                }
                let reserved = reservations
                    .values()
                    .try_fold(Decimal::ZERO, |total, value| total.checked_add(*value))
                    .ok_or(ProjectionReducerError::Arithmetic)?;
                let collateral = credit.account_state.collateral_balance;
                if collateral_credit(
                    reserved,
                    sum_receivable(receivable_by_condition)?.to_decimal(),
                    economic_cash.ok_or(ProjectionReducerError::InvalidBaseline)?,
                    collateral,
                ) != Some(credit.credited)
                {
                    return Err(ProjectionReducerError::InvalidCollateralCredit);
                }
                *economic_cash = Some(collateral.to_decimal());
                *latest_free_collateral = Some(collateral.to_decimal());
                *latest_reconciled_at = format_observed_at(credit.account_state.observed_at);
            }
            LiveJournalPayload::AccountPortfolioMarked(_)
            | LiveJournalPayload::StagedDispatchControl(_)
            | LiveJournalPayload::PendingTargetControl(_)
            | LiveJournalPayload::ApprovedRecoveryControlPause(_)
            | LiveJournalPayload::RedemptionRequested(_)
            | LiveJournalPayload::RedemptionTransactionIdentified(_)
            | LiveJournalPayload::RedemptionReceiptTransition(_)
            | LiveJournalPayload::CredentialBindingMismatch { .. }
            | LiveJournalPayload::ModeTransitionApplied(_)
            | LiveJournalPayload::LegacyV1(_) => {}
        }
        Ok(())
    }

    /// The full derivation, including every historical fill row.
    fn derivation(&self) -> Result<ProjectionDerivation, ProjectionReducerError> {
        self.derive(true)
    }

    /// Conditions ready for resolution discovery: each holds a finalized fill and no resolution,
    /// and every order prepared for it is terminal. Each maps to the outcome tokens its orders
    /// were admitted for.
    fn resolvable_conditions(
        &self,
    ) -> Result<BTreeMap<String, [pe_core_types::PolymarketTokenId; 2]>, &'static str> {
        let mut pending = BTreeSet::new();
        let mut conditions = BTreeMap::new();
        for (_, order, terminal) in self.prepared_orders.values() {
            let condition = &order.prepared.condition_id.0;
            if !self.unresolved_fill_conditions.contains(condition) {
                continue;
            }
            if !terminal {
                pending.insert(condition);
            }
            let tokens = &order.economic.admission.market.ordered_outcome_token_ids;
            if conditions
                .entry(condition.clone())
                .or_insert_with(|| tokens.clone())
                != tokens
            {
                return Err("condition admission mapping conflicts");
            }
        }
        conditions.retain(|condition, _| !pending.contains(condition));
        for condition in conditions.keys() {
            self.held_condition(condition)
                .map_err(|_| "condition held route or ID mapping conflicts")?;
        }
        Ok(conditions)
    }

    /// The derivation for gates and checks: open and custody-pending state only, without the
    /// historical fill rows or the prepared-sequence set.
    fn summary(&self) -> Result<ProjectionDerivation, ProjectionReducerError> {
        self.derive(false)
    }

    fn derive(&self, history: bool) -> Result<ProjectionDerivation, ProjectionReducerError> {
        let Self {
            account_id,
            baseline_seen,
            economic_cash,
            fills,
            prepared_orders,
            evaluated_admissions,
            approved_admissions,
            reservations,
            resolutions,
            receivable_by_condition,
            latest_free_collateral,
            latest_reconciled_at,
            daily_marks,
            baseline_equity,
            baseline_cutoff_unix,
            baseline_sequence,
            realized_closes,
            custody_facts,
            polygon_finality,
            terminal_reconciliations,
            matched_transaction_hashes,
            current_account_binding,
            prior_prepared_tokens,
            prepared_tokens,
            redemption_attempts,
            router_redemptions: _,
            fills_by_condition,
            unresolved_fill_conditions,
        } = self;
        let _ = (
            baseline_seen,
            evaluated_admissions,
            custody_facts,
            polygon_finality,
        );
        let _ = (terminal_reconciliations, matched_transaction_hashes);
        let _ = (prior_prepared_tokens, prepared_tokens, redemption_attempts);
        let open_fill_keys = unresolved_fill_conditions
            .iter()
            .filter_map(|condition| fills_by_condition.get(condition))
            .flatten()
            .collect::<BTreeSet<_>>();
        let mut position_totals = BTreeMap::<(String, i64), (Decimal, Decimal)>::new();
        for key in &open_fill_keys {
            let (Some((finalized, row)), Some((_, order, _))) =
                (fills.get(*key), prepared_orders.get(*key))
            else {
                return Err(ProjectionReducerError::MissingPrepared);
            };
            if resolutions.contains_key(&order.prepared.condition_id.0) {
                continue;
            }
            let total = position_totals
                .entry((row.market_id.clone(), row.outcome_id))
                .or_insert((Decimal::ZERO, Decimal::ZERO));
            total.0 = total
                .0
                .checked_add(row.contracts)
                .ok_or(ProjectionReducerError::Arithmetic)?;
            total.1 = total
                .1
                .checked_add(finalized.principal.to_decimal())
                .and_then(|value| value.checked_add(finalized.fee.to_decimal()))
                .ok_or(ProjectionReducerError::Arithmetic)?;
        }

        let mut fill_rows = if history {
            fills
                .values()
                .map(|(_, row)| row.clone())
                .collect::<Vec<_>>()
        } else {
            Vec::new()
        };
        fill_rows.sort_by(|left, right| left.idempotency_key.cmp(&right.idempotency_key));
        let mut positions = position_totals
            .into_iter()
            .map(
                |((market_id, outcome_id), (long_contracts, cost_basis))| LivePositionRow {
                    account_id: account_id.as_str().to_owned(),
                    market_id,
                    outcome_id,
                    long_contracts,
                    short_contracts: Decimal::ZERO,
                    cost_basis,
                },
            )
            .collect::<Vec<_>>();
        positions.sort_by(|left, right| {
            (&left.market_id, left.outcome_id).cmp(&(&right.market_id, right.outcome_id))
        });
        let mut open_exposures = Vec::new();
        for key in &open_fill_keys {
            let (Some((finalized, _)), Some((_, order, _))) =
                (fills.get(*key), prepared_orders.get(*key))
            else {
                return Err(ProjectionReducerError::MissingPrepared);
            };
            if resolutions.contains_key(&order.prepared.condition_id.0) {
                continue;
            }
            let projection = order
                .identity
                .fill_projection
                .as_deref()
                .ok_or(ProjectionReducerError::MissingProjectionIdentity)?;
            open_exposures.push(LiveOpenExposure {
                leader_wallet: projection.leader_wallet.clone(),
                market_id: projection.market_id.clone(),
                debit: finalized
                    .principal
                    .checked_add(finalized.fee)
                    .map_err(|_| ProjectionReducerError::Arithmetic)?,
            });
        }

        let custody_positions = derive_custody_positions(
            prepared_orders,
            fills,
            resolutions,
            receivable_by_condition,
            &custody_fill_keys(
                fills_by_condition,
                unresolved_fill_conditions,
                receivable_by_condition,
            ),
        )?;
        let receivable = sum_receivable(receivable_by_condition)?.to_decimal();
        let reserved = reservations
            .values()
            .try_fold(Decimal::ZERO, |total, value| {
                total
                    .checked_add(*value)
                    .ok_or(ProjectionReducerError::Arithmetic)
            })?;
        Ok(ProjectionDerivation {
            fills: fill_rows,
            positions,
            custody_positions,
            reserved,
            economic_cash: *economic_cash,
            receivable,
            latest_free_collateral: *latest_free_collateral,
            latest_reconciled_at: latest_reconciled_at.clone(),
            baseline_equity: *baseline_equity,
            baseline_cutoff_unix: *baseline_cutoff_unix,
            baseline_sequence: *baseline_sequence,
            account_binding: current_account_binding.clone(),
            daily_marks: daily_marks.clone(),
            realized_closes: realized_closes.clone(),
            validated_prepared_sequences: if history {
                prepared_orders
                    .values()
                    .map(|(sequence, _, _)| *sequence)
                    .collect()
            } else {
                BTreeSet::new()
            },
            pending_approved_admission_keys: approved_admissions.keys().cloned().collect(),
            open_exposures,
            receivable_by_condition: receivable_by_condition.clone(),
        })
    }
}

/// The financial reducer plus, for each UTC midnight after the Baseline that a record has
/// crossed and no Daily mark has consumed yet, a copy holding only the records stamped before it.
/// A Daily mark's cutoff view is that copy, or the reducer itself while nothing at or after the
/// cutoff has been applied; with every source-citing record stamped after its evidence, either
/// equals the records stamped before the cutoff with sources received before it.
struct ProjectionFold {
    main: ProjectionReducer,
    /// The Baseline's stamp, in unix seconds.
    baseline_stamp: Option<i64>,
    /// The latest stamp applied since the Baseline, in unix seconds, or stamped on a record
    /// before it.
    latest_stamp: Option<i64>,
    /// A failed copy keeps its error until that cutoff's mark is built or applied.
    cutoffs: BTreeMap<i64, Result<Arc<ProjectionReducer>, ProjectionReducerError>>,
    /// Records before the Baseline, kept until it arrives: a cutoff after the Baseline that some
    /// of them are stamped at or after gets a copy holding only the earlier ones.
    pre_baseline: Vec<LiveJournalEvent>,
    /// How many times each (cutoff, record) pair was applied to a copy.
    #[cfg(test)]
    late_applied: BTreeMap<(i64, u64), usize>,
}

impl ProjectionFold {
    fn new(account_id: AccountId) -> Self {
        Self {
            main: ProjectionReducer::new(account_id),
            baseline_stamp: None,
            latest_stamp: None,
            cutoffs: BTreeMap::new(),
            pre_baseline: Vec::new(),
            #[cfg(test)]
            late_applied: BTreeMap::new(),
        }
    }

    /// Apply the next record of this account's journal; a failure leaves the fold unusable.
    fn apply(
        &mut self,
        event: &LiveJournalEvent,
        source_envelopes: &[EventEnvelope],
    ) -> Result<(), ProjectionReducerError> {
        let stamp = event.timestamp.unix_timestamp();
        let daily_cutoff = match &event.payload {
            LiveJournalPayload::AccountPortfolioMarked(mark) if mark.kind == MarkKind::Daily => {
                Some(mark.cutoff_unix)
            }
            _ => None,
        };
        let cutoff = daily_cutoff
            .filter(|_| self.main.baseline_seen)
            .map(|cutoff_unix| self.cutoff_summary(cutoff_unix));
        let first_crossed = self.latest_stamp.map(|latest| {
            latest
                .div_euclid(86_400)
                .saturating_add(1)
                .saturating_mul(86_400)
        });
        if let Some(mut midnight) = first_crossed.filter(|midnight| *midnight <= stamp) {
            // Copied only when a midnight is crossed: once per day, not per record.
            let last_mark = self
                .main
                .daily_marks
                .last_key_value()
                .map(|(cutoff, _)| *cutoff);
            let copy = Arc::new(self.main.clone());
            while midnight <= stamp {
                if last_mark.is_none_or(|last| midnight > last) {
                    self.cutoffs
                        .entry(midnight)
                        .or_insert_with(|| Ok(Arc::clone(&copy)));
                }
                midnight = midnight.saturating_add(86_400);
            }
        }
        self.main.apply(event, source_envelopes, cutoff.as_ref())?;
        for (cutoff_unix, copy) in self.cutoffs.range_mut(stamp.saturating_add(1)..) {
            let Ok(reducer) = copy else {
                continue;
            };
            #[cfg(test)]
            {
                *self
                    .late_applied
                    .entry((*cutoff_unix, event.seq))
                    .or_default() += 1;
            }
            let bounded_sources = source_envelopes
                .iter()
                .filter(|source| source.received_at.0.unix_timestamp() < *cutoff_unix)
                .cloned()
                .collect::<Vec<_>>();
            if let Err(error) =
                Arc::make_mut(reducer).apply(event, &bounded_sources, cutoff.as_ref())
            {
                *copy = Err(error);
            }
        }
        if !self.main.baseline_seen {
            self.pre_baseline.push(event.clone());
            return Ok(());
        }
        if self.baseline_stamp.is_none() {
            self.baseline_stamp = Some(stamp);
            self.copy_pre_baseline_cutoffs(event, source_envelopes, stamp);
        }
        self.latest_stamp = Some(self.latest_stamp.map_or(stamp, |latest| latest.max(stamp)));
        if let Some(marked) = daily_cutoff.filter(|_| cutoff.is_some()) {
            self.cutoffs.retain(|cutoff_unix, _| *cutoff_unix > marked);
        }
        Ok(())
    }

    /// At the Baseline, give each midnight after it that a record before it is stamped at or after
    /// a copy of the records stamped before that midnight, so the cutoff view excludes the later
    /// ones as for any other record.
    fn copy_pre_baseline_cutoffs(
        &mut self,
        baseline: &LiveJournalEvent,
        source_envelopes: &[EventEnvelope],
        baseline_stamp: i64,
    ) {
        let pre_baseline = std::mem::take(&mut self.pre_baseline);
        let Some(latest) = pre_baseline
            .iter()
            .map(|event| event.timestamp.unix_timestamp())
            .max()
        else {
            return;
        };
        let mut midnight = baseline_stamp
            .div_euclid(86_400)
            .saturating_add(1)
            .saturating_mul(86_400);
        while midnight <= latest {
            let bounded_sources = source_envelopes
                .iter()
                .filter(|source| source.received_at.0.unix_timestamp() < midnight)
                .cloned()
                .collect::<Vec<_>>();
            let mut copy = ProjectionReducer::new(self.main.account_id.clone());
            let built = pre_baseline
                .iter()
                .filter(|event| event.timestamp.unix_timestamp() < midnight)
                .chain(std::iter::once(baseline))
                .try_for_each(|event| copy.apply(event, &bounded_sources, None));
            self.cutoffs
                .insert(midnight, built.map(|()| Arc::new(copy)));
            midnight = midnight.saturating_add(86_400);
        }
        self.latest_stamp = Some(latest.max(baseline_stamp));
    }

    /// The financial view as of one UTC-midnight cutoff: the records stamped before it.
    fn cutoff_summary(
        &self,
        cutoff_unix: i64,
    ) -> Result<ProjectionDerivation, ProjectionReducerError> {
        if self
            .baseline_stamp
            .is_none_or(|baseline| cutoff_unix <= baseline)
        {
            return Ok(ProjectionDerivation::default());
        }
        match self.cutoffs.get(&cutoff_unix) {
            Some(Ok(copy)) => copy.summary(),
            Some(Err(error)) => Err(error.clone()),
            None if self.latest_stamp.is_some_and(|latest| latest < cutoff_unix) => {
                self.main.summary()
            }
            None => Err(ProjectionReducerError::InvalidDailyMark),
        }
    }

    fn derivation(&self) -> Result<ProjectionDerivation, ProjectionReducerError> {
        self.main.derivation()
    }

    fn summary(&self) -> Result<ProjectionDerivation, ProjectionReducerError> {
        self.main.summary()
    }
}

/// A source-citing record must be stamped no earlier than the receipt of the evidence it cites;
/// evidence absent from `source_envelopes` is left to the record's own checks.
fn require_evidence_before_stamp(
    event: &LiveJournalEvent,
    source_envelopes: &[EventEnvelope],
) -> Result<(), ProjectionReducerError> {
    let cited: Vec<&AppendReceipt> = match &event.payload {
        LiveJournalPayload::AccountPortfolioMarked(mark) => mark
            .venue_position_evidence
            .pages
            .iter()
            .map(|page| &page.receipt)
            .chain(mark.prices.iter().map(|price| &price.receipt))
            .collect(),
        LiveJournalPayload::ResolutionFinalized(resolution) => {
            vec![&resolution.source_append_receipt]
        }
        LiveJournalPayload::RedemptionCustodyReconciled(custody) => {
            custody.venue_position_receipts.iter().collect()
        }
        LiveJournalPayload::CollateralCredited(credit) => credit
            .venue_position_evidence
            .pages
            .iter()
            .map(|page| &page.receipt)
            .collect(),
        _ => return Ok(()),
    };
    let late = cited.into_iter().any(|receipt| {
        source_envelopes.iter().any(|envelope| {
            envelope.seq == receipt.sequence
                && envelope.this_hash == receipt.this_hash
                && envelope.received_at.0 > event.timestamp
        })
    });
    if late {
        return Err(ProjectionReducerError::EvidenceAfterStamp);
    }
    Ok(())
}

pub(crate) fn derive_projection_rows_with_sources(
    account_id: &AccountId,
    events: &[LiveJournalEvent],
    source_envelopes: &[EventEnvelope],
) -> Result<ProjectionDerivation, ProjectionReducerError> {
    if events.iter().any(|event| event.account_id != *account_id) {
        return Err(ProjectionReducerError::IdentityConflict);
    }
    let mut fold = ProjectionFold::new(account_id.clone());
    for event in events {
        fold.apply(event, source_envelopes)?;
    }
    fold.derivation()
}

type PreparedOrders =
    imbl::OrdMap<String, (u64, Arc<pe_execution_core::LiveOrderPreparedAudit>, bool)>;
type FinalizedFills = imbl::OrdMap<String, (Arc<OrderFillFinalizedAudit>, LiveFillRow)>;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
enum PolygonFinalityPhase {
    #[default]
    Unseen,
    Pending,
    Conflict,
    Finalized,
}

#[derive(Debug, Clone, Default)]
struct PolygonFinalityAuditState {
    phase: PolygonFinalityPhase,
    immutable_receipts: BTreeMap<String, MatchedReceipt>,
}

fn same_finalized_fill(left: &OrderFillFinalizedAudit, right: &OrderFillFinalizedAudit) -> bool {
    left == right
}

pub(crate) fn verify_account_state(
    account: &pe_execution_core::LiveAccountStateAudit,
    binding: &LiveAccountBindingAudit,
) -> Result<(), ProjectionReducerError> {
    let classified = classify_live_account_responses(
        &account.evidence,
        &account.selected_spender,
        &account.request_descriptor_hashes,
        Some(&account.evidence_hashes),
        binding,
    )
    .map_err(|_| ProjectionReducerError::InvalidAccountEvidence)?;
    let LiveAccountResponseClassification::State(state) = classified else {
        return Err(ProjectionReducerError::InvalidAccountEvidence);
    };
    let expected = state
        .audit()
        .map_err(|_| ProjectionReducerError::InvalidAccountEvidence)?;
    if *account != expected {
        return Err(ProjectionReducerError::InvalidAccountEvidence);
    }
    Ok(())
}

fn verify_account_binding(
    binding: &LiveAccountBindingAudit,
    account_id: &AccountId,
) -> Result<(), ProjectionReducerError> {
    if binding.is_valid_for(account_id) {
        Ok(())
    } else {
        Err(ProjectionReducerError::InvalidAccountEvidence)
    }
}

struct RetainedPositionPage {
    parser_version: u32,
    request_identity: String,
    body: Vec<u8>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RetainedPositionResponse {
    request: SanitizedHttpRequestDescriptor,
    body: Vec<u8>,
}

struct RetainedPositionFetcher {
    pages: Mutex<VecDeque<RetainedPositionPage>>,
}

impl ReconciliationFetcher for RetainedPositionFetcher {
    fn fetch<'a>(
        &'a self,
        url: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SourceError>> + Send + 'a>> {
        Box::pin(async move {
            let page = self
                .pages
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .pop_front()
                .ok_or_else(|| SourceError::Fatal {
                    message: "retained complete-position receipt is missing".to_owned(),
                })?;
            if position_request_identity(url).as_deref() != Some(&page.request_identity) {
                return Err(SourceError::Fatal {
                    message: "retained complete-position request identity disagrees".to_owned(),
                });
            }
            Ok(page.body)
        })
    }
}

fn position_request_identity(url: &str) -> Option<String> {
    let parsed = reqwest::Url::parse(url).ok().or_else(|| {
        reqwest::Url::parse("https://offline.invalid")
            .ok()?
            .join(url)
            .ok()
    })?;
    let mut identity = parsed.path().to_owned();
    if let Some(query) = parsed.query() {
        identity.push('?');
        identity.push_str(query);
    }
    Some(identity)
}

fn position_request_descriptor(
    binding: &LiveAccountBindingAudit,
    url: &str,
    parser_version: u32,
    page_index: u64,
) -> Option<SanitizedHttpRequestDescriptor> {
    let parsed = reqwest::Url::parse(url).ok().or_else(|| {
        reqwest::Url::parse("https://offline.invalid")
            .ok()?
            .join(url)
            .ok()
    })?;
    let ordered_query = parsed
        .query_pairs()
        .map(|(name, value)| (name.into_owned(), value.into_owned()))
        .collect::<Vec<_>>();
    let exactly_one = |name: &str| {
        let mut values = ordered_query
            .iter()
            .filter(|(candidate, _)| candidate == name)
            .map(|(_, value)| value.as_str());
        let value = values.next()?;
        values.next().is_none().then_some(value)
    };
    let (family, offset) = match parser_version {
        1 => {
            let redeemable = exactly_one("redeemable")?;
            if !matches!(redeemable, "true" | "false") {
                return None;
            }
            (
                format!("redeemable={redeemable}"),
                exactly_one("offset")?.parse::<u64>().ok()?,
            )
        }
        2 if exactly_one("status")? == "OPEN" => ("status=OPEN".to_owned(), page_index),
        _ => return None,
    };
    Some(binding.request_descriptor("GET", parsed.path(), family, offset, ordered_query))
}

fn position_descriptor_identity(
    descriptor: &SanitizedHttpRequestDescriptor,
    parser_version: u32,
) -> Option<String> {
    if parser_version == 2 {
        let wallet = WalletAddress::from_hex(&descriptor.custody_wallet).ok()?;
        let cursor = descriptor
            .ordered_query
            .iter()
            .find(|(name, _)| name == "cursor")
            .map(|(_, value)| value.as_str());
        return position_request_identity(&pe_source_polymarket_public::positions_v2_url(
            "https://offline.invalid",
            wallet,
            cursor,
        ));
    }
    let mut url = reqwest::Url::parse("https://offline.invalid").ok()?;
    url.set_path(&descriptor.path);
    {
        let mut query = url.query_pairs_mut();
        for (name, value) in &descriptor.ordered_query {
            query.append_pair(name, value);
        }
    }
    position_request_identity(url.as_str())
}

fn retained_position_response(
    receipt: &AppendReceipt,
    source_envelopes: &[EventEnvelope],
) -> Result<(u32, RetainedPositionResponse), ProjectionReducerError> {
    let parser_version = source_envelopes
        .iter()
        .find(|envelope| {
            envelope.seq == receipt.sequence && envelope.this_hash == receipt.this_hash
        })
        .map(|envelope| envelope.parser_version)
        .filter(|version| matches!(version, 1 | 2))
        .ok_or(ProjectionReducerError::InvalidPositionEvidence)?;
    let payload = retained_source_payload(
        receipt,
        source_envelopes,
        COMPLETE_POSITIONS_SOURCE_ID,
        COMPLETE_POSITIONS_SCHEMA_VERSION,
        parser_version,
        RetainedSourceKind::Position,
    )?;
    let response = serde_json::from_slice(payload)
        .map_err(|_| ProjectionReducerError::InvalidPositionEvidence)?;
    Ok((parser_version, response))
}

fn replay_retained_position_pages(
    pages: VecDeque<RetainedPositionPage>,
    requested_wallet: WalletAddress,
    mapping: &ActivityAssetMapping,
) -> Result<pe_source_polymarket_public::CompletePositionsRead, ProjectionReducerError> {
    let parser_version = pages
        .front()
        .ok_or(ProjectionReducerError::InvalidPositionEvidence)?
        .parser_version;
    if pages
        .iter()
        .any(|page| page.parser_version != parser_version)
    {
        return Err(ProjectionReducerError::InvalidPositionEvidence);
    }
    let page_count = pages.len();
    let fetcher = RetainedPositionFetcher {
        pages: Mutex::new(pages),
    };
    let complete = futures::executor::block_on(async {
        match parser_version {
            1 => {
                fetch_complete_positions(
                    &fetcher,
                    "https://offline.invalid",
                    requested_wallet,
                    mapping,
                )
                .await
            }
            2 => {
                fetch_complete_positions_v2(
                    &fetcher,
                    "https://offline.invalid",
                    requested_wallet,
                    mapping,
                )
                .await
            }
            _ => return Err(ProjectionReducerError::InvalidPositionEvidence),
        }
        .map_err(|_| ProjectionReducerError::InvalidPositionEvidence)
    })?;
    if complete.pages.len() != page_count
        || !fetcher
            .pages
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .is_empty()
    {
        return Err(ProjectionReducerError::InvalidPositionEvidence);
    }
    Ok(complete)
}

fn replay_position_evidence(
    evidence: &LivePositionEvidenceAudit,
    source_envelopes: &[EventEnvelope],
    binding: &LiveAccountBindingAudit,
    prepared_tokens: Option<&ActivityAssetMapping>,
) -> Result<Vec<CanonicalPositionAudit>, ProjectionReducerError> {
    if evidence.pages.is_empty()
        || evidence
            .pages
            .windows(2)
            .any(|pair| pair[0].receipt.sequence >= pair[1].receipt.sequence)
    {
        return Err(ProjectionReducerError::InvalidPositionEvidence);
    }
    let pages = evidence
        .pages
        .iter()
        .enumerate()
        .map(|(index, page)| {
            let (parser_version, retained) =
                retained_position_response(&page.receipt, source_envelopes)?;
            let expected = position_request_descriptor(
                binding,
                &page.request_identity,
                parser_version,
                u64::try_from(index)
                    .map_err(|_| ProjectionReducerError::InvalidPositionEvidence)?,
            )
            .ok_or(ProjectionReducerError::InvalidPositionEvidence)?;
            if retained.request != expected
                || retained.request.custody_wallet != evidence.requested_wallet
            {
                return Err(ProjectionReducerError::InvalidPositionEvidence);
            }
            Ok(RetainedPositionPage {
                parser_version,
                request_identity: page.request_identity.clone(),
                body: retained.body,
            })
        })
        .collect::<Result<VecDeque<_>, ProjectionReducerError>>()?;
    let requested_wallet = WalletAddress::from_hex(&evidence.requested_wallet)
        .map_err(|_| ProjectionReducerError::InvalidPositionEvidence)?;
    if requested_wallet.to_string() != evidence.requested_wallet {
        return Err(ProjectionReducerError::InvalidPositionEvidence);
    }
    let mapping = prepared_tokens.ok_or(ProjectionReducerError::InvalidPositionEvidence)?;
    let complete = replay_retained_position_pages(pages, requested_wallet, mapping)?;
    complete
        .positions
        .into_iter()
        .map(|position| {
            if position.classification != PositionClassification::Ordinary {
                return Err(ProjectionReducerError::InvalidPositionEvidence);
            }
            Ok(CanonicalPositionAudit {
                condition_id: position.condition_id,
                outcome_index: u8::try_from(position.outcome.0)
                    .map_err(|_| ProjectionReducerError::InvalidPositionEvidence)?,
                token_id: position.asset,
                size: position.size,
                redeemable: position.redeemable,
            })
        })
        .collect()
}

fn replay_position_receipts_legacy(
    receipts: &[AppendReceipt],
    source_envelopes: &[EventEnvelope],
    requested_wallet: &str,
    binding: &LiveAccountBindingAudit,
    prepared_tokens: Option<&ActivityAssetMapping>,
) -> Result<Vec<CanonicalPositionAudit>, ProjectionReducerError> {
    if receipts.is_empty()
        || receipts
            .windows(2)
            .any(|pair| pair[0].sequence >= pair[1].sequence)
    {
        return Err(ProjectionReducerError::InvalidPositionEvidence);
    }
    let pages = receipts
        .iter()
        .enumerate()
        .map(|(index, receipt)| {
            let (parser_version, retained) = retained_position_response(receipt, source_envelopes)?;
            let request_identity = position_descriptor_identity(&retained.request, parser_version)
                .ok_or(ProjectionReducerError::InvalidPositionEvidence)?;
            let expected = position_request_descriptor(
                binding,
                &request_identity,
                parser_version,
                u64::try_from(index)
                    .map_err(|_| ProjectionReducerError::InvalidPositionEvidence)?,
            )
            .ok_or(ProjectionReducerError::InvalidPositionEvidence)?;
            if retained.request != expected || retained.request.custody_wallet != requested_wallet {
                return Err(ProjectionReducerError::InvalidPositionEvidence);
            }
            Ok(RetainedPositionPage {
                parser_version,
                request_identity,
                body: retained.body,
            })
        })
        .collect::<Result<VecDeque<_>, _>>()?;
    let requested_wallet = WalletAddress::from_hex(requested_wallet)
        .map_err(|_| ProjectionReducerError::InvalidPositionEvidence)?;
    let mapping = prepared_tokens.ok_or(ProjectionReducerError::InvalidPositionEvidence)?;
    let complete = replay_retained_position_pages(pages, requested_wallet, mapping)?;
    complete
        .positions
        .into_iter()
        .map(canonical_position_from_replay)
        .collect()
}

fn canonical_position_from_replay(
    position: pe_source_polymarket_public::CanonicalPosition,
) -> Result<CanonicalPositionAudit, ProjectionReducerError> {
    if position.classification != PositionClassification::Ordinary {
        return Err(ProjectionReducerError::InvalidPositionEvidence);
    }
    Ok(CanonicalPositionAudit {
        condition_id: position.condition_id,
        outcome_index: u8::try_from(position.outcome.0)
            .map_err(|_| ProjectionReducerError::InvalidPositionEvidence)?,
        token_id: position.asset,
        size: position.size,
        redeemable: position.redeemable,
    })
}

fn verify_mark_price(
    price: &pe_execution_core::MarkPrice,
    token_id: &str,
    cutoff_unix: i64,
    source_envelopes: &[EventEnvelope],
) -> Result<(), ProjectionReducerError> {
    let payload = retained_source_payload(
        &price.receipt,
        source_envelopes,
        "pe-service.clob-prices-history",
        1,
        1,
        RetainedSourceKind::Price,
    )?;
    let start_unix = cutoff_unix
        .checked_sub(crate::risk_inputs::MAX_HISTORICAL_MARK_AGE_SECS)
        .ok_or(ProjectionReducerError::InvalidPriceEvidence)?;
    let base_url = "https://offline.invalid";
    let url = format!(
        "{base_url}/prices-history?market={token_id}&startTs={start_unix}&endTs={cutoff_unix}&fidelity=1"
    );
    let fetcher = FixtureFetcher::new(HashMap::from([(url, payload.to_vec())]));
    let client =
        ClobPricesHistoryClient::new(base_url.to_owned(), fetcher).with_fidelity_minutes(1);
    let classified = futures::executor::block_on(client.fetch_prices_history_classified(
        token_id,
        start_unix,
        cutoff_unix,
    ))
    .map_err(|_| ProjectionReducerError::InvalidPriceEvidence)?;
    if classified.body != payload {
        return Err(ProjectionReducerError::InvalidPriceEvidence);
    }
    let validated =
        crate::risk_inputs::historical_mark_price(&classified.outcome, cutoff_unix, price.receipt)
            .map_err(|_| ProjectionReducerError::InvalidPriceEvidence)?;
    if validated.price != price.price
        || validated.sample_unix != price.observed_unix
        || validated.receipt != price.receipt
    {
        return Err(ProjectionReducerError::InvalidPriceEvidence);
    }
    Ok(())
}

#[derive(Clone, Copy)]
enum RetainedSourceKind {
    Position,
    Price,
    Resolution,
}

impl RetainedSourceKind {
    fn error(self) -> ProjectionReducerError {
        match self {
            Self::Position => ProjectionReducerError::InvalidPositionEvidence,
            Self::Price => ProjectionReducerError::InvalidPriceEvidence,
            Self::Resolution => ProjectionReducerError::InvalidResolutionEvidence,
        }
    }
}

fn retained_source_payload<'a>(
    receipt: &AppendReceipt,
    source_envelopes: &'a [EventEnvelope],
    source_id: &str,
    schema_version: u32,
    parser_version: u32,
    kind: RetainedSourceKind,
) -> Result<&'a [u8], ProjectionReducerError> {
    let envelope = source_envelopes
        .iter()
        .find(|envelope| {
            envelope.seq == receipt.sequence && envelope.this_hash == receipt.this_hash
        })
        .ok_or_else(|| kind.error())?;
    if envelope.source_id.0 != source_id
        || envelope.schema_version != schema_version
        || envelope.parser_version != parser_version
        || envelope.content_type != ContentType::Json
        || envelope.raw_payload_hash != blake3::hash(&envelope.payload)
    {
        return Err(kind.error());
    }
    Ok(&envelope.payload)
}

fn verify_resolution_evidence<'a>(
    resolution: &pe_execution_core::ResolutionFinalizedAudit,
    source_envelopes: &[EventEnvelope],
    prepared_orders: impl Iterator<Item = &'a pe_execution_core::LiveOrderPreparedAudit>,
) -> Result<(), ProjectionReducerError> {
    let payload = retained_source_payload(
        &resolution.source_append_receipt,
        source_envelopes,
        "polymarket.clob.resolution",
        pe_source_polymarket_public::CLOB_RESOLUTION_SCHEMA_VERSION,
        pe_source_polymarket_public::CLOB_RESOLUTION_PARSER_VERSION,
        RetainedSourceKind::Resolution,
    )?;
    let market = parse_clob_market(payload)
        .map_err(|_| ProjectionReducerError::InvalidResolutionEvidence)?;
    if market.condition_id.as_deref() != Some(resolution.condition_id.0.as_str()) {
        return Err(ProjectionReducerError::InvalidResolutionEvidence);
    }
    let token_ids = market
        .tokens
        .iter()
        .map(|token| token.token_id.as_deref())
        .collect::<Vec<_>>();
    if token_ids.len() != 2 || token_ids.iter().any(|token| token.is_none()) {
        return Err(ProjectionReducerError::InvalidResolutionEvidence);
    }
    let mut mapped = false;
    for prepared in prepared_orders.filter(|prepared| {
        prepared.economic.admission.market.condition_id == resolution.condition_id
    }) {
        mapped = true;
        let expected = &prepared.economic.admission.market.ordered_outcome_token_ids;
        if token_ids[0] != Some(expected[0].0.as_str())
            || token_ids[1] != Some(expected[1].0.as_str())
        {
            return Err(ProjectionReducerError::InvalidResolutionEvidence);
        }
    }
    let payout = match market.resolution_evidence().payout {
        ClobPayoutResolution::Resolved(payout) => payout,
        ClobPayoutResolution::Unresolved(_) => {
            return Err(ProjectionReducerError::InvalidResolutionEvidence);
        }
    };
    if !mapped || payout.canonical_json() != resolution.payout_by_outcome_index_json {
        return Err(ProjectionReducerError::InvalidResolutionEvidence);
    }
    Ok(())
}

fn resolution_credit(
    condition: &str,
    payout: &BinaryPayoutVector,
    prepared: &PreparedOrders,
    fills: &FinalizedFills,
    condition_fills: Option<&BTreeSet<String>>,
) -> Result<CollateralAmount, ProjectionReducerError> {
    let mut positions = Vec::new();
    for key in condition_fills.into_iter().flatten() {
        let (Some((fill, _)), Some((_, order, _))) = (fills.get(key), prepared.get(key)) else {
            return Err(ProjectionReducerError::MissingPrepared);
        };
        if order.prepared.condition_id.0 != condition {
            continue;
        }
        positions.push((order.prepared.outcome_id.0, fill.quantity));
    }
    let decimals = payout.decimals();
    let payout = pe_risk_engine::BinaryPayout::new(decimals[0], decimals[1])
        .map_err(|_| ProjectionReducerError::InvalidPayout)?;
    pe_risk_engine::aggregate_resolution_credit(&positions, &payout)
        .map_err(|_| ProjectionReducerError::Arithmetic)
}

/// The external credit an account journals: the venue collateral's surplus over journal cash while
/// nothing is reserved or receivable. One rule for the runtime gate and the reducer.
fn collateral_credit(
    reserved: Decimal,
    receivable: Decimal,
    economic_cash: Decimal,
    collateral: CollateralAmount,
) -> Option<CollateralAmount> {
    if reserved != Decimal::ZERO || receivable != Decimal::ZERO {
        return None;
    }
    let surplus = collateral.to_decimal().checked_sub(economic_cash)?;
    if surplus <= Decimal::ZERO {
        return None;
    }
    CollateralAmount::from_decimal_exact(surplus).ok()
}

/// Journal-versus-venue inventory equality ignores the venue's redeemable flag, which the Data API
/// sets at on-chain resolution before the journal records it; the journal's own flag still values
/// positions and raw-page-versus-record checks stay exact.
fn without_redeemable(mut positions: Vec<CanonicalPositionAudit>) -> Vec<CanonicalPositionAudit> {
    for position in &mut positions {
        position.redeemable = false;
    }
    positions
}

/// Insert one prepared order's outcome tokens; a conflict leaves no mapping.
fn insert_prepared_tokens(
    tokens: &mut Option<Arc<ActivityAssetMapping>>,
    prepared: &pe_execution_core::LiveOrderPreparedAudit,
) {
    let Some(mapping) = tokens else {
        return;
    };
    let mapping = Arc::make_mut(mapping);
    let inserted = prepared
        .economic
        .admission
        .market
        .ordered_outcome_token_ids
        .iter()
        .enumerate()
        .try_for_each(|(outcome_index, token_id)| {
            let outcome = u16::try_from(outcome_index).map_err(|_| ())?;
            mapping
                .insert_verified_ordinary(
                    token_id.clone(),
                    prepared.economic.market.condition_id.clone(),
                    OutcomeId(outcome),
                )
                .map_err(|_| ())
        });
    if inserted.is_err() {
        *tokens = None;
    }
}

/// Finalized fills still held in custody: unresolved, or resolved with a receivable.
fn custody_fill_keys<'a>(
    fills_by_condition: &'a imbl::OrdMap<String, BTreeSet<String>>,
    unresolved_fill_conditions: &'a BTreeSet<String>,
    receivable: &'a BTreeMap<String, CollateralAmount>,
) -> BTreeSet<&'a String> {
    unresolved_fill_conditions
        .iter()
        .chain(receivable.keys())
        .filter_map(|condition| fills_by_condition.get(condition))
        .flatten()
        .collect()
}

fn derive_custody_positions(
    prepared: &PreparedOrders,
    fills: &FinalizedFills,
    resolutions: &imbl::OrdMap<String, Arc<pe_execution_core::ResolutionFinalizedAudit>>,
    receivable: &BTreeMap<String, CollateralAmount>,
    custody_fills: &BTreeSet<&String>,
) -> Result<Vec<CanonicalPositionAudit>, ProjectionReducerError> {
    let mut positions = BTreeMap::<String, CanonicalPositionAudit>::new();
    for key in custody_fills {
        let (Some((fill, _)), Some((_, order, _))) = (fills.get(*key), prepared.get(*key)) else {
            return Err(ProjectionReducerError::MissingPrepared);
        };
        let condition = &order.prepared.condition_id.0;
        let resolved = resolutions.contains_key(condition);
        if resolved && !receivable.contains_key(condition) {
            continue;
        }
        let token = order.prepared.token_id.0.clone();
        let position = positions.entry(token).or_insert(CanonicalPositionAudit {
            condition_id: order.prepared.condition_id.clone(),
            outcome_index: u8::try_from(order.prepared.outcome_id.0)
                .map_err(|_| ProjectionReducerError::IdentityConflict)?,
            token_id: order.prepared.token_id.clone(),
            size: ShareAmount::ZERO,
            redeemable: resolved,
        });
        if position.condition_id != order.prepared.condition_id
            || position.outcome_index
                != u8::try_from(order.prepared.outcome_id.0)
                    .map_err(|_| ProjectionReducerError::IdentityConflict)?
            || position.redeemable != resolved
        {
            return Err(ProjectionReducerError::IdentityConflict);
        }
        position.size = position
            .size
            .checked_add(fill.quantity)
            .map_err(|_| ProjectionReducerError::Arithmetic)?;
    }
    Ok(positions.into_values().collect())
}

fn canonical_positions(
    positions: &[CanonicalPositionAudit],
) -> Result<Vec<CanonicalPositionAudit>, ProjectionReducerError> {
    let mut canonical = positions.to_vec();
    if canonical
        .iter()
        .any(|position| position.size == ShareAmount::ZERO)
    {
        return Err(ProjectionReducerError::CustodyInventoryMismatch);
    }
    canonical.sort_by(|left, right| left.token_id.0.cmp(&right.token_id.0));
    if canonical
        .windows(2)
        .any(|pair| pair[0].token_id == pair[1].token_id)
    {
        return Err(ProjectionReducerError::CustodyInventoryMismatch);
    }
    Ok(canonical)
}

fn sum_receivable(
    receivable: &BTreeMap<String, CollateralAmount>,
) -> Result<CollateralAmount, ProjectionReducerError> {
    receivable
        .values()
        .try_fold(CollateralAmount::ZERO, |total, value| {
            total
                .checked_add(*value)
                .map_err(|_| ProjectionReducerError::Arithmetic)
        })
}

fn require_cash_reconciliation(
    authenticated: CollateralAmount,
    economic_cash: Decimal,
    receivable: CollateralAmount,
) -> Result<(), ProjectionReducerError> {
    let accounted = authenticated
        .to_decimal()
        .checked_add(receivable.to_decimal())
        .ok_or(ProjectionReducerError::Arithmetic)?;
    if accounted != economic_cash {
        return Err(ProjectionReducerError::CashMismatch);
    }
    Ok(())
}

fn require_mark_equity_for_positions(
    mark: &pe_execution_core::AccountPortfolioMarkedAudit,
    economic_cash: Decimal,
    positions: &[CanonicalPositionAudit],
) -> Result<(), ProjectionReducerError> {
    let mut prices = BTreeMap::new();
    for price in &mark.prices {
        if prices
            .insert(
                (price.condition_id.0.clone(), price.outcome_index),
                price.price,
            )
            .is_some()
        {
            return Err(ProjectionReducerError::InvalidMarkPrices);
        }
    }
    let open = positions
        .iter()
        .filter(|position| !position.redeemable)
        .collect::<Vec<_>>();
    if open.len() != prices.len()
        || open.iter().any(|position| {
            !prices.contains_key(&(position.condition_id.0.clone(), position.outcome_index))
        })
    {
        return Err(ProjectionReducerError::InvalidMarkPrices);
    }
    let equity = open
        .iter()
        .try_fold(economic_cash, |total, position| {
            let price = prices
                .get(&(position.condition_id.0.clone(), position.outcome_index))
                .ok_or(ProjectionReducerError::InvalidMarkPrices)?;
            position
                .size
                .to_decimal()
                .checked_mul(price.0)
                .and_then(|value| total.checked_add(value))
                .ok_or(ProjectionReducerError::Arithmetic)
        })?
        .round_dp_with_strategy(6, RoundingStrategy::ToNegativeInfinity);
    if CollateralAmount::from_decimal_exact(equity)
        .map_err(|_| ProjectionReducerError::Arithmetic)?
        != mark.equity
    {
        return Err(ProjectionReducerError::InvalidMarkEquity);
    }
    Ok(())
}

fn format_observed_at(observed_at: OffsetDateTime) -> Option<String> {
    observed_at
        .format(&time::format_description::well_known::Rfc3339)
        .ok()
}

async fn reconcile_account_projection(
    state: &mut FanoutState,
    account_id: &AccountId,
    _now: OffsetDateTime,
) {
    let derived = match sync_live(state).and_then(|live| live.derivation(account_id)) {
        Ok(derived) => derived,
        Err(error) => {
            error!(account_id = %account_id, error = %error, "live projection derivation failed");
            return;
        }
    };
    if let Err(error) = state.config.projection.upsert_fills(&derived.fills).await {
        warn!(account_id = %account_id, error = %error, "live fill projection reconcile failed");
    }
    if let Err(error) = state
        .config
        .projection
        .upsert_positions(&derived.positions)
        .await
    {
        warn!(account_id = %account_id, error = %error, "live position projection reconcile failed");
    }

    let closed_reason = state
        .closures
        .reason(account_id.as_str())
        .map(str::to_owned);
    let Some(row) = compose_account_state_row(account_id.as_str(), &derived, closed_reason) else {
        return;
    };
    if let Err(error) = state.config.projection.upsert_account_state(&row).await {
        warn!(account_id = %account_id, error = %error, "live account-state projection reconcile failed");
    }
}

fn compose_account_state_row(
    account_id: &str,
    derived: &ProjectionDerivation,
    admission_closed_reason: Option<String>,
) -> Option<LiveAccountStateRow> {
    let free_collateral = derived.latest_free_collateral;
    let last_reconciled_at = derived.latest_reconciled_at.clone();
    let unredeemed_value = derived.receivable;
    if free_collateral.is_none()
        && unredeemed_value == Decimal::ZERO
        && derived.reserved == Decimal::ZERO
        && admission_closed_reason.is_none()
    {
        return None;
    }
    Some(LiveAccountStateRow {
        account_id: account_id.to_owned(),
        free_collateral: free_collateral.unwrap_or(Decimal::ZERO),
        reserved: derived.reserved,
        unredeemed_value,
        last_reconciled_at,
        admission_closed_reason,
    })
}

async fn reconcile_projections(state: &mut FanoutState, now: OffsetDateTime) {
    let snapshot = state.config.live_accounts.snapshot();
    let mut accounts = sync_live(state)
        .map(|live| live.accounts.keys().cloned().collect::<BTreeSet<_>>())
        .unwrap_or_default();
    accounts.extend(
        snapshot
            .accounts
            .iter()
            .map(|account| account.account_id.clone()),
    );
    for account_id in accounts {
        reconcile_account_projection(state, &account_id, now).await;
    }
}

struct RecoveredPrepared {
    audit: Arc<pe_execution_core::LiveOrderPreparedAudit>,
    transaction_hashes: BTreeSet<String>,
    finalized: bool,
}

fn recovered_prepared(
    state: &FanoutState,
    target: &DispatchTargetRow,
) -> Result<Option<RecoveredPrepared>, FanoutError> {
    let account_id = AccountId::new(&target.account_id)
        .map_err(|error| FanoutError::Signal(error.to_string()))?;
    let live = sync_live(state)?;
    let Some(view) = live.view(&account_id)? else {
        return Ok(None);
    };
    // The folds already rejected any fact that precedes, duplicates, or contradicts its prepared
    // record; what remains is this target's frozen binding.
    let reducer = &view.financial.main;
    let Some((_, audit, _)) = reducer.prepared_orders.get(&target.dispatch_id) else {
        return Ok(None);
    };
    if audit.frozen_binding.version != target.credential_bundle_version
        || audit.frozen_binding.key_id != target.credential_key_id
    {
        return Err(FanoutError::Signal(
            "prepared order does not match the target account binding".to_owned(),
        ));
    }
    Ok(Some(RecoveredPrepared {
        audit: Arc::clone(audit),
        transaction_hashes: reducer
            .matched_transaction_hashes
            .get(&target.dispatch_id)
            .cloned()
            .unwrap_or_default(),
        finalized: reducer.fills.contains_key(&target.dispatch_id),
    }))
}

/// Reconcile one `submitted`/`ambiguous` target (#514 classify-first). Runs before — and
/// is never blocked or terminalized by — the freshness, arming, closure, and
/// credential-CAS gates. Credential rotation genuinely occurs mid-flight (the single-row
/// `account_credentials` upsert), so an unavailable/rotated frozen binding retains the
/// target's non-terminal state, keeps dispatch frozen, and surfaces loudly for operator
/// recovery. `context` is `Some` only when a fresh snapshot still carries the account;
/// `None` reconciles the order state only (no account-state capture or projection).
async fn recover_in_flight_target(
    state: &mut FanoutState,
    target: &DispatchTargetRow,
    context: Option<&AccountContext>,
    now: OffsetDateTime,
) -> Result<PassControl, FanoutError> {
    if recovered_prepared(state, target)?.is_some_and(|prepared| prepared.finalized) {
        terminalize(state, target, "filled", now)?;
        if let Some(account) = context {
            reconcile_account_projection(state, &account.account_id, now).await;
        }
        return Ok(PassControl::Continue);
    }
    let credentials = match credentials_for_target(state, target).await {
        CredentialLoad::Ready(credentials) => credentials,
        CredentialLoad::Changed => {
            error!(
                account_id = %target.account_id,
                dispatch_id = %target.dispatch_id,
                "in-flight live order's frozen credential binding was rotated away; the \
                 target is retained non-terminal and dispatch stays frozen until operator \
                 recovery"
            );
            return Ok(PassControl::FreezePass);
        }
        CredentialLoad::Transient(reason) => {
            warn!(account_id = %target.account_id, reason, "in-flight live credential load refused transiently; recovery retries");
            return Ok(PassControl::StopSeed);
        }
    };
    let venue = match PolymarketLiveVenue::from_credentials(
        &credentials,
        &state.config.clob_base_url,
    )
    .await
    {
        Ok(venue) => venue,
        Err(error) => {
            warn!(account_id = %target.account_id, error = %error, "live V2 client construction failed; recovery retries");
            return Ok(PassControl::StopSeed);
        }
    };
    let outcome = recover_target(state, target, &venue).await?;
    let transition = outcome_transition(&outcome);
    persist_outcome(state, target, &outcome, OffsetDateTime::now_utc())?;
    if let Some(account) = context
        && matches!(outcome, LiveOrderOutcome::Matched { .. })
    {
        reconcile_account_projection(state, &account.account_id, OffsetDateTime::now_utc()).await;
    }
    Ok(if transition.freeze {
        PassControl::FreezePass
    } else {
        PassControl::Continue
    })
}

async fn recover_target(
    state: &FanoutState,
    target: &DispatchTargetRow,
    venue: &PolymarketLiveVenue,
) -> Result<LiveOrderOutcome, FanoutError> {
    let Some(prepared) = recovered_prepared(state, target)? else {
        return Ok(LiveOrderOutcome::Ambiguous {
            order_hash: "missing-prepared-order-hash".to_owned(),
            kind: LiveOrderAmbiguityKind::ReconciliationUnavailable,
            reconcile_first: true,
        });
    };
    let identity = prepared.audit.identity.clone();
    let order_hash = prepared.audit.prepared.order_hash.clone();
    let account_id = AccountId::new(&target.account_id)
        .map_err(|error| FanoutError::Signal(error.to_string()))?;
    let reconciliation = venue.reconcile_and_cancel_by_order_hash(&order_hash).await;
    let (journal_outcome, outcome, evidence) = match reconciliation {
        Ok(reconciliation) => match reconciliation.outcome {
            LiveVenueReconciledOutcome::Matched {
                venue_order_id,
                transaction_hashes,
            } => {
                let transaction_hashes = prepared
                    .transaction_hashes
                    .iter()
                    .cloned()
                    .chain(transaction_hashes)
                    .collect::<BTreeSet<_>>()
                    .into_iter()
                    .collect::<Vec<_>>();
                (
                    LiveJournalOrderOutcome::Matched {
                        venue_order_id: venue_order_id.clone(),
                        transaction_hashes: transaction_hashes.clone(),
                        executed: None,
                    },
                    LiveOrderOutcome::Matched {
                        order_hash: order_hash.clone(),
                        venue_order_id,
                        transaction_hashes,
                        executed: None,
                    },
                    reconciliation.evidence,
                )
            }
            LiveVenueReconciledOutcome::Killed { venue_order_id } => (
                LiveJournalOrderOutcome::Killed {
                    venue_order_id: venue_order_id.clone(),
                },
                LiveOrderOutcome::Killed {
                    order_hash: order_hash.clone(),
                    venue_order_id,
                },
                reconciliation.evidence,
            ),
            LiveVenueReconciledOutcome::Rejected { venue_order_id } => (
                LiveJournalOrderOutcome::Rejected {
                    venue_order_id: venue_order_id.clone(),
                    kind: pe_execution_core::LiveOrderRejectKind::VenueRejected,
                },
                LiveOrderOutcome::Rejected {
                    order_hash: Some(order_hash.clone()),
                    venue_order_id,
                    kind: pe_execution_core::LiveOrderRejectKind::VenueRejected,
                    preparation: None,
                },
                reconciliation.evidence,
            ),
            LiveVenueReconciledOutcome::Ambiguous { kind } => (
                LiveJournalOrderOutcome::Ambiguous { kind },
                LiveOrderOutcome::Ambiguous {
                    order_hash: order_hash.clone(),
                    kind,
                    reconcile_first: true,
                },
                reconciliation.evidence,
            ),
        },
        Err(error) => (
            LiveJournalOrderOutcome::Ambiguous {
                kind: LiveOrderAmbiguityKind::ReconciliationUnavailable,
            },
            LiveOrderOutcome::Ambiguous {
                order_hash: order_hash.clone(),
                kind: LiveOrderAmbiguityKind::ReconciliationUnavailable,
                reconcile_first: true,
            },
            error.evidence,
        ),
    };
    let evidence_hashes = http_attempt_hashes(&evidence)?;
    let reconciled_at = OffsetDateTime::now_utc();
    state.config.journal.append(
        account_id,
        reconciled_at,
        LiveJournalPayload::OrderReconciled(Arc::new(LiveOrderReconciliationAudit {
            identity,
            order_hash,
            source: LiveReconciliationSource::OrderHashLookupAndCancel,
            outcome: journal_outcome,
            evidence,
            evidence_hashes,
        })),
    )?;
    Ok(outcome)
}

enum CredentialLoad {
    Ready(Box<LiveAccountCredentials>),
    Changed,
    Transient(&'static str),
}

#[derive(Deserialize)]
struct SealedCredentialRow {
    account_id: String,
    bundle_version: i64,
    key_id: String,
    sealed_bundle: String,
}

async fn credentials_for_target(state: &FanoutState, target: &DispatchTargetRow) -> CredentialLoad {
    let Some(identity) = state.config.identity.as_ref() else {
        return CredentialLoad::Transient("age identity unavailable");
    };
    let row = match fetch_sealed_credential(state, &target.account_id).await {
        Ok(row) => row,
        Err(_) => return CredentialLoad::Transient("credential row unavailable"),
    };
    if row.account_id != target.account_id
        || row.bundle_version != target.credential_bundle_version
        || row.key_id != target.credential_key_id
    {
        return CredentialLoad::Changed;
    }
    let expected = CredentialBinding {
        account_id: target.account_id.clone(),
        bundle_version: target.credential_bundle_version,
        key_id: target.credential_key_id.clone(),
    };
    match decrypt_bundle(&row.sealed_bundle, identity, &expected) {
        Ok(credentials) => CredentialLoad::Ready(Box::new(credentials)),
        Err(CredentialError::BindingMismatch(_)) => CredentialLoad::Changed,
        Err(_) => CredentialLoad::Transient("credential decrypt failed"),
    }
}

async fn fetch_sealed_credential(
    state: &FanoutState,
    account_id: &str,
) -> Result<SealedCredentialRow, &'static str> {
    let token = auth_token(
        &state.config.supabase_anon_key,
        &state.config.supabase_secret_key,
    );
    let url = format!(
        "{}/rest/v1/account_credentials?select=account_id,bundle_version,key_id,sealed_bundle&account_id=eq.{account_id}",
        state.config.supabase_url.trim_end_matches('/')
    );
    let response = state
        .config
        .http
        .get(url)
        .header("apikey", token)
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"))
        .send()
        .await
        .map_err(|_| "transport")?;
    if !response.status().is_success() {
        return Err("status");
    }
    let mut rows: Vec<SealedCredentialRow> = response.json().await.map_err(|_| "decode")?;
    if rows.len() != 1 {
        return Err("cardinality");
    }
    rows.pop().ok_or("cardinality")
}

#[derive(Clone, Deserialize)]
struct AccountSettingsRow {
    account_id: String,
    live_sizing_mode: Option<String>,
    live_sizing_dollar_usd: Option<String>,
    live_sizing_contracts: Option<i64>,
}

impl AccountSettingsRow {
    fn sizing_mode(&self, fallback: SizingMode) -> Result<SizingMode, &'static str> {
        match self.live_sizing_mode.as_deref() {
            None => Ok(fallback),
            Some("kelly") => Ok(SizingMode::Kelly),
            Some("dollar") => self
                .live_sizing_dollar_usd
                .as_deref()
                .and_then(|raw| Decimal::from_str(raw).ok())
                .filter(|value| *value > Decimal::ZERO)
                .map(|usd| SizingMode::Dollar { usd })
                .ok_or("live_sizing_dollar_invalid"),
            Some("contract") => self
                .live_sizing_contracts
                .and_then(|value| u64::try_from(value).ok())
                .filter(|value| *value > 0)
                .map(|contracts| SizingMode::Contract { contracts })
                .ok_or("live_sizing_contracts_invalid"),
            Some(_) => Err("live_sizing_mode_invalid"),
        }
    }
}

/// PostgREST read for one account's sizing posture. `live_sizing_dollar_usd` is `numeric`,
/// so PostgREST serializes it as a JSON number; the query-level `::text` cast makes it a
/// JSON string so the money value decodes exactly via [`Decimal::from_str`]. An uncast
/// number would traverse f64 (`serde_json` without `arbitrary_precision`), violating the
/// no-f64 money rule — and broke decoding entirely against the `Option<String>` DTO,
/// leaving order sizing unavailable (#514).
fn account_settings_url(base_url: &str, account_id: &str) -> String {
    format!(
        "{}/rest/v1/accounts?select=account_id,live_sizing_mode,live_sizing_dollar_usd::text,live_sizing_contracts&account_id=eq.{account_id}",
        base_url.trim_end_matches('/')
    )
}

async fn fetch_account_settings(
    state: &FanoutState,
    account_id: &str,
) -> Result<AccountSettingsRow, &'static str> {
    let token = auth_token(
        &state.config.supabase_anon_key,
        &state.config.supabase_secret_key,
    );
    fetch_account_settings_from(
        &state.config.http,
        &state.config.supabase_url,
        token,
        account_id,
    )
    .await
}

async fn fetch_account_settings_from(
    client: &reqwest::Client,
    base_url: &str,
    token: &str,
    account_id: &str,
) -> Result<AccountSettingsRow, &'static str> {
    let response = client
        .get(account_settings_url(base_url, account_id))
        .header("apikey", token)
        .header(reqwest::header::AUTHORIZATION, format!("Bearer {token}"))
        .send()
        .await
        .map_err(|_| "transport")?;
    if !response.status().is_success() {
        return Err("status");
    }
    let mut rows: Vec<AccountSettingsRow> = response.json().await.map_err(|_| "decode")?;
    if rows.len() != 1 {
        return Err("cardinality");
    }
    let row = rows.pop().ok_or("cardinality")?;
    if row.account_id != account_id {
        return Err("identity");
    }
    Ok(row)
}

fn baseline_owns_current_binding(
    derived: &ProjectionDerivation,
    current: &LiveAccountBindingAudit,
) -> bool {
    derived.baseline_equity.is_none() || derived.account_binding.as_ref() == Some(current)
}

async fn ensure_live_portfolio_marks(
    state: &mut FanoutState,
    account: &AccountContext,
    account_state: &pe_execution_core::LiveVenueAccountState,
    account_binding: &LiveAccountBindingAudit,
    custody_wallet: &str,
) -> CheckOutcome {
    ensure_live_portfolio_marks_at(
        state,
        account,
        account_state,
        account_binding,
        custody_wallet,
        (state.clock)(),
    )
    .await
}

async fn ensure_live_portfolio_marks_at(
    state: &mut FanoutState,
    account: &AccountContext,
    account_state: &pe_execution_core::LiveVenueAccountState,
    account_binding: &LiveAccountBindingAudit,
    custody_wallet: &str,
    now: OffsetDateTime,
) -> CheckOutcome {
    let read = sync_live(state).map(|live| {
        (
            live.summary(&account.account_id),
            live.prepared_tokens(&account.account_id),
        )
    });
    let Ok((summary, prepared_tokens)) = read else {
        return CheckOutcome::Transient("live journal unavailable");
    };
    let expected_credential = account
        .credential_binding
        .as_ref()
        .map(|(version, key_id)| CredentialBindingIdentity {
            version: *version,
            key_id: key_id.clone(),
        });
    if !account_binding.is_valid_for(&account.account_id)
        || expected_credential.as_ref() != Some(&account_binding.credential)
        || !WalletAddress::from_hex(custody_wallet)
            .is_ok_and(|wallet| wallet.to_string() == account_binding.custody_wallet)
    {
        return CheckOutcome::PersistentFail("live account binding invalid");
    }
    let (mut derived, prepared_tokens) = match (summary, prepared_tokens) {
        (Ok(derived), Ok(prepared_tokens)) => (derived, prepared_tokens),
        _ => return CheckOutcome::PersistentFail("live financial journal conflicts"),
    };
    if !baseline_owns_current_binding(&derived, account_binding) {
        return CheckOutcome::PersistentFail(
            "current live account binding differs from the financial-era Baseline",
        );
    }
    let inventory = match fetch_complete_venue_inventory(
        state,
        custody_wallet,
        account_binding,
        prepared_tokens.as_deref(),
    )
    .await
    {
        Ok(inventory) => inventory,
        Err(_) => return CheckOutcome::Transient("complete venue inventory unavailable"),
    };
    if derived.baseline_equity.is_none() {
        // The first Baseline is the account's era boundary. Older records remain readable audit
        // history and deliberately create no managed state; only current complete venue inventory
        // can disprove the required empty start.
        if !inventory.positions.is_empty() {
            return CheckOutcome::PersistentFail("nonempty inventory before live Baseline");
        }
        if account_state.collateral_balance == CollateralAmount::ZERO {
            return CheckOutcome::PersistentFail("live Baseline equity is nonpositive");
        }
        let audit = match account_state.audit() {
            Ok(audit) => audit,
            Err(_) => return CheckOutcome::PersistentFail("account audit invalid"),
        };
        let Ok(inventory_observed_at) = stamp_after_evidence(
            state,
            now,
            inventory.evidence.pages.iter().map(|page| &page.receipt),
        ) else {
            return CheckOutcome::Transient("venue inventory evidence unavailable");
        };
        if state
            .config
            .journal
            .append(
                account.account_id.clone(),
                inventory_observed_at,
                LiveJournalPayload::AccountPortfolioMarked(Box::new(
                    pe_execution_core::AccountPortfolioMarkedAudit {
                        kind: MarkKind::Baseline,
                        cutoff_unix: inventory_observed_at.unix_timestamp(),
                        account_binding: account_binding.clone(),
                        account_state: audit,
                        venue_positions: inventory.positions.clone(),
                        venue_position_evidence: inventory.evidence.clone(),
                        marked_positions: Vec::new(),
                        prices: Vec::new(),
                        equity: account_state.collateral_balance,
                    },
                )),
            )
            .is_err()
        {
            return CheckOutcome::Transient("live Baseline journal append failed");
        }
        derived = match live_summary(state, &account.account_id) {
            Ok(derived) => derived,
            Err(LiveStateError::Unavailable(_)) => {
                return CheckOutcome::Transient("live Baseline replay failed");
            }
            Err(LiveStateError::Rejected(_)) => {
                return CheckOutcome::PersistentFail("live Baseline conflicts");
            }
        };
    }

    let expected = match canonical_positions(&derived.custody_positions) {
        Ok(expected) => expected,
        Err(_) => return CheckOutcome::PersistentFail("managed inventory conflicts"),
    };
    let observed = match canonical_positions(&inventory.positions) {
        Ok(observed) => observed,
        Err(_) => return CheckOutcome::PersistentFail("venue inventory conflicts"),
    };
    if without_redeemable(expected) != without_redeemable(observed) {
        return CheckOutcome::PersistentFail("venue inventory drift");
    }
    let Some(economic_cash) = derived.economic_cash else {
        return CheckOutcome::Transient("live Baseline unavailable");
    };
    if let Some(credited) = collateral_credit(
        derived.reserved,
        derived.receivable,
        economic_cash,
        account_state.collateral_balance,
    ) {
        let audit = match account_state.audit() {
            Ok(audit) => audit,
            Err(_) => return CheckOutcome::PersistentFail("account audit invalid"),
        };
        let Ok(credited_at) = stamp_after_evidence(
            state,
            now,
            inventory.evidence.pages.iter().map(|page| &page.receipt),
        ) else {
            return CheckOutcome::Transient("venue inventory evidence unavailable");
        };
        if state
            .config
            .journal
            .append(
                account.account_id.clone(),
                credited_at,
                LiveJournalPayload::CollateralCredited(Box::new(
                    pe_execution_core::CollateralCreditedAudit {
                        account_binding: account_binding.clone(),
                        account_state: audit,
                        venue_positions: inventory.positions.clone(),
                        venue_position_evidence: inventory.evidence.clone(),
                        credited,
                    },
                )),
            )
            .is_err()
        {
            return CheckOutcome::Transient("collateral credit journal append failed");
        }
        derived = match live_summary(state, &account.account_id) {
            Ok(derived) => derived,
            Err(LiveStateError::Unavailable(_)) => {
                return CheckOutcome::Transient("live journal unavailable");
            }
            Err(LiveStateError::Rejected(_)) => {
                return CheckOutcome::PersistentFail("collateral credit conflicts");
            }
        };
    }
    let Some(economic_cash) = derived.economic_cash else {
        return CheckOutcome::Transient("live Baseline unavailable");
    };
    if account_state
        .collateral_balance
        .to_decimal()
        .checked_add(derived.receivable)
        != Some(economic_cash)
    {
        return CheckOutcome::PersistentFail("authenticated cash drift");
    }

    let Some(mut cutoff) = derived
        .baseline_cutoff_unix
        .and_then(|value| value.div_euclid(86_400).checked_add(1))
        .and_then(|day| day.checked_mul(86_400))
    else {
        return CheckOutcome::PersistentFail("live boundary arithmetic overflow");
    };
    let completed_cutoff = now.unix_timestamp().div_euclid(86_400) * 86_400;
    while cutoff <= completed_cutoff {
        let cutoff_is_missing = !derived.daily_marks.contains_key(&cutoff);
        if cutoff_is_missing {
            let cutoff_derived = match sync_live(state)
                .and_then(|live| live.cutoff_summary(&account.account_id, cutoff))
            {
                Ok(derived) => derived,
                Err(LiveStateError::Unavailable(_)) => {
                    return CheckOutcome::Transient("live journal unavailable");
                }
                Err(LiveStateError::Rejected(_)) => {
                    return CheckOutcome::PersistentFail("cutoff live journal conflicts");
                }
            };
            let mut prices = Vec::new();
            for position in cutoff_derived
                .custody_positions
                .iter()
                .filter(|position| !position.redeemable)
            {
                let price = match fetch_historical_live_mark(state, position, cutoff).await {
                    Ok(price) => price,
                    Err(_) => return CheckOutcome::Transient("daily mark price unavailable"),
                };
                prices.push(price);
            }
            let marked = prices
                .iter()
                .map(|price| {
                    let quantity = cutoff_derived
                        .custody_positions
                        .iter()
                        .find(|position| {
                            position.condition_id == price.condition_id
                                && position.outcome_index == price.outcome_index
                        })
                        .ok_or(())?;
                    Ok((quantity.size, price.price))
                })
                .collect::<Result<Vec<_>, ()>>();
            let Ok(marked) = marked else {
                return CheckOutcome::PersistentFail("daily mark identity conflict");
            };
            let equity = match pe_risk_engine::current_equity(&pe_risk_engine::EquityInputs {
                cash: match cutoff_derived.economic_cash {
                    Some(cash) => cash,
                    None => return CheckOutcome::Transient("cutoff Baseline unavailable"),
                },
                positions: &marked,
            })
            .ok()
            .map(|value| value.round_dp_with_strategy(6, RoundingStrategy::ToNegativeInfinity))
            .and_then(|value| CollateralAmount::from_decimal_exact(value).ok())
            {
                Some(equity) => equity,
                None => return CheckOutcome::PersistentFail("daily mark equity overflow"),
            };
            let audit = match account_state.audit() {
                Ok(audit) => audit,
                Err(_) => return CheckOutcome::PersistentFail("account audit invalid"),
            };
            let Ok(marked_at) = stamp_after_evidence(
                state,
                now,
                inventory
                    .evidence
                    .pages
                    .iter()
                    .map(|page| &page.receipt)
                    .chain(prices.iter().map(|price| &price.receipt)),
            ) else {
                return CheckOutcome::Transient("daily mark evidence unavailable");
            };
            if state
                .config
                .journal
                .append(
                    account.account_id.clone(),
                    marked_at,
                    LiveJournalPayload::AccountPortfolioMarked(Box::new(
                        pe_execution_core::AccountPortfolioMarkedAudit {
                            kind: MarkKind::Daily,
                            cutoff_unix: cutoff,
                            account_binding: account_binding.clone(),
                            account_state: audit,
                            venue_positions: inventory.positions.clone(),
                            venue_position_evidence: inventory.evidence.clone(),
                            marked_positions: cutoff_derived.custody_positions.clone(),
                            prices,
                            equity,
                        },
                    )),
                )
                .is_err()
            {
                return CheckOutcome::Transient("daily mark journal append failed");
            }
            derived.daily_marks.insert(cutoff, equity);
        }
        cutoff = match cutoff.checked_add(86_400) {
            Some(next) => next,
            None => return CheckOutcome::PersistentFail("live boundary arithmetic overflow"),
        };
    }
    CheckOutcome::Pass
}

async fn fetch_historical_live_mark(
    state: &FanoutState,
    position: &CanonicalPositionAudit,
    cutoff_unix: i64,
) -> Result<pe_execution_core::MarkPrice, RiskInputsUnavailable> {
    let mark = state
        .history_fetcher
        .fetch(&position.token_id.0, cutoff_unix)
        .await
        .map_err(|error| match error {
            crate::risk_inputs::BoundaryMarkError::Invalid(reason) => reason,
            crate::risk_inputs::BoundaryMarkError::Retryable(_) => {
                RiskInputsUnavailable::PriceMissing
            }
            crate::risk_inputs::BoundaryMarkError::SourceLogClosed
            | crate::risk_inputs::BoundaryMarkError::Classification(_) => {
                RiskInputsUnavailable::MarkInvalid
            }
        })?;
    Ok(pe_execution_core::MarkPrice {
        condition_id: position.condition_id.clone(),
        outcome_index: position.outcome_index,
        price: mark.price,
        receipt: mark.receipt,
        observed_unix: mark.sample_unix,
    })
}

fn live_financial_posture(
    state: &FanoutState,
    account: &AccountContext,
    authenticated_cash: CollateralAmount,
    require_empty_inventory: bool,
) -> CheckOutcome {
    let derived = match live_summary(state, &account.account_id) {
        Ok(derived) => derived,
        Err(LiveStateError::Unavailable(_)) => {
            return CheckOutcome::Transient("live journal unavailable");
        }
        Err(LiveStateError::Rejected(_)) => {
            return CheckOutcome::PersistentFail("live financial journal conflicts");
        }
    };
    let Some(economic_cash) = derived.economic_cash else {
        return CheckOutcome::Transient("portfolio Baseline unavailable");
    };
    if derived.reserved != Decimal::ZERO {
        return CheckOutcome::Transient("prior live order awaits terminal finality");
    }
    if require_empty_inventory && !derived.custody_positions.is_empty() {
        return CheckOutcome::PersistentFail(
            "managed inventory is nonempty before Baseline arming",
        );
    }
    let Some(accounted_cash) = authenticated_cash
        .to_decimal()
        .checked_add(derived.receivable)
    else {
        return CheckOutcome::PersistentFail("live cash accounting overflow");
    };
    if accounted_cash != economic_cash {
        return CheckOutcome::PersistentFail("authenticated cash drift");
    }
    CheckOutcome::Pass
}

#[derive(Clone, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RedeemablePositionRow {
    condition_id: String,
    size: Decimal,
    #[serde(rename = "negativeRisk")]
    neg_risk: bool,
}

#[derive(Clone)]
struct ResolutionDiscovery {
    token_ids: [pe_core_types::PolymarketTokenId; 2],
    payout: Option<BinaryPayoutVector>,
    receipt: AppendReceipt,
}

/// Journal a resolution for each condition the financial fold reports resolvable once CLOB
/// reports its payout. A condition whose lookup fails is retried next pass and holds back nothing
/// else: no other condition, no redemption work, and no admission.
async fn discover_live_resolutions(
    state: &FanoutState,
    account_id: &AccountId,
    conditions: BTreeMap<String, [pe_core_types::PolymarketTokenId; 2]>,
    discoveries: &mut BTreeMap<String, Result<ResolutionDiscovery, &'static str>>,
    now: OffsetDateTime,
) {
    for (condition, expected_tokens) in conditions {
        if let Err(reason) = discover_live_resolution(
            state,
            account_id,
            &condition,
            &expected_tokens,
            discoveries,
            now,
        )
        .await
        {
            warn!(account_id = %account_id, condition = %condition, reason, "resolution discovery failed; retried next pass");
        }
    }
}

async fn discover_live_resolution(
    state: &FanoutState,
    account_id: &AccountId,
    condition: &str,
    expected_tokens: &[pe_core_types::PolymarketTokenId; 2],
    discoveries: &mut BTreeMap<String, Result<ResolutionDiscovery, &'static str>>,
    now: OffsetDateTime,
) -> Result<(), &'static str> {
    let discovery = if let Some(discovery) = discoveries.get(condition) {
        discovery.clone()?
    } else {
        let fetched = async {
            let url = format!(
                "{}/markets/{condition}",
                state.config.clob_base_url.trim_end_matches('/')
            );
            let observed_at = (state.clock)();
            let response = state
                .config
                .http
                .get(&url)
                .send()
                .await
                .map_err(|_| "CLOB resolution transport")?;
            let status = response.status();
            let body = response
                .bytes()
                .await
                .map_err(|_| "CLOB resolution body")?
                .to_vec();
            let received_at = (state.clock)();
            let receipt = state
                .config
                .source_log
                .append(EnvelopeIn {
                    source_id: SourceId("polymarket.clob.resolution".to_owned()),
                    schema_version: pe_source_polymarket_public::CLOB_RESOLUTION_SCHEMA_VERSION,
                    parser_version: pe_source_polymarket_public::CLOB_RESOLUTION_PARSER_VERSION,
                    observed_at: SourceTimestamp(observed_at),
                    received_at: ReceivedAt(received_at),
                    content_type: ContentType::Json,
                    payload: body.clone(),
                })
                .await
                .map_err(|_| "resolution source append")?;
            if !status.is_success() {
                return Err("CLOB resolution status");
            }
            let market = parse_clob_market(&body).map_err(|_| "CLOB resolution parse")?;
            if market
                .condition_id
                .as_deref()
                .is_none_or(|value| !value.eq_ignore_ascii_case(condition))
            {
                return Err("CLOB resolution condition mismatch");
            }
            let token_ids: [pe_core_types::PolymarketTokenId; 2] = market
                .tokens
                .iter()
                .map(|token| {
                    token
                        .token_id
                        .as_ref()
                        .map(|token| pe_core_types::PolymarketTokenId(token.clone()))
                        .ok_or("CLOB resolution token mapping missing")
                })
                .collect::<Result<Vec<_>, _>>()?
                .try_into()
                .map_err(|_| "CLOB resolution token mapping cardinality")?;
            let payout = match market.resolution_evidence().payout {
                ClobPayoutResolution::Resolved(payout) => Some(payout),
                ClobPayoutResolution::Unresolved(_) => None,
            };
            Ok(ResolutionDiscovery {
                token_ids,
                payout,
                receipt,
            })
        }
        .await;
        discoveries.insert(condition.to_owned(), fetched.clone());
        fetched?
    };
    if &discovery.token_ids != expected_tokens {
        return Err("CLOB resolution token mapping mismatch");
    }
    let Some(payout) = discovery.payout else {
        return Ok(());
    };
    let resolved_at = stamp_after_evidence(state, now, [&discovery.receipt])
        .map_err(|_| "resolution evidence unavailable")?;
    state
        .config
        .journal
        .append(
            account_id.clone(),
            resolved_at,
            LiveJournalPayload::ResolutionFinalized(Arc::new(
                pe_execution_core::ResolutionFinalizedAudit {
                    condition_id: PolymarketConditionId(condition.to_owned()),
                    payout_by_outcome_index_json: payout.canonical_json(),
                    source_append_receipt: discovery.receipt,
                },
            )),
        )
        .map_err(|_| "resolution journal append")?;
    Ok(())
}

/// Redemption discovery and submission remain fail-closed for every custody kind except the
/// officially documented Deposit Wallet EIP-712 batch path.
async fn drive_redemptions(state: &mut FanoutState, now: OffsetDateTime) {
    let snapshot = state.config.live_accounts.snapshot();
    let mut account_ids = snapshot
        .accounts
        .iter()
        .map(|account| account.account_id.clone())
        .collect::<BTreeSet<_>>();
    if let Ok(live) = sync_live(state) {
        account_ids.extend(live.accounts.keys().cloned());
    }
    state
        .closures
        .redemption
        .retain(|account, _| account_ids.iter().any(|id| id.as_str() == account));
    let mut resolution_discoveries = BTreeMap::new();
    for account_id in account_ids {
        let read = sync_live(state).and_then(|live| {
            Ok(match live.view(&account_id)? {
                Some(view) => (
                    view.records.clone(),
                    view.financial.main.resolvable_conditions(),
                ),
                None => (Vec::new(), Ok(BTreeMap::new())),
            })
        });
        let (events, conditions) = match read {
            Ok(read) => read,
            Err(error) => {
                error!(account_id = %account_id, error = %error, "redemption journal replay failed; attempt frozen");
                state.closures.redemption.insert(
                    account_id.as_str().to_owned(),
                    "redemption journal unavailable; attempt frozen".to_owned(),
                );
                continue;
            }
        };
        let conditions = match conditions {
            Ok(conditions) => conditions,
            Err(reason) => {
                state.closures.redemption.insert(
                    account_id.as_str().to_owned(),
                    format!("resolution discovery unavailable: {reason}"),
                );
                continue;
            }
        };
        discover_live_resolutions(
            state,
            &account_id,
            conditions,
            &mut resolution_discoveries,
            now,
        )
        .await;
        let Some(account) = snapshot
            .accounts
            .iter()
            .find(|account| account.account_id == account_id)
            .cloned()
            .or_else(|| journal_recovery_account(&account_id, &events))
        else {
            state.closures.redemption.insert(
                account_id.as_str().to_owned(),
                "journal account has no recoverable credential binding".to_owned(),
            );
            continue;
        };
        let read = sync_live(state).and_then(|live| {
            let attempts = live
                .view(&account.account_id)?
                .map(|view| view.financial.main.redemption_attempts.as_map().clone())
                .unwrap_or_default();
            let derived = live.summary(&account.account_id)?;
            let mut held = BTreeMap::new();
            let mut router_families = imbl::OrdMap::new();
            if let Some(view) = live.view(&account.account_id)? {
                let reducer = &view.financial.main;
                router_families = reducer.router_redemptions.clone();
                for condition in derived.receivable_by_condition.keys() {
                    let position = reducer
                        .held_condition(condition)
                        .map_err(|error| LiveStateError::Rejected(error.to_string()))?;
                    if let Some(position) = position {
                        held.insert(condition.clone(), position);
                    }
                }
            }
            Ok((
                attempts,
                derived,
                live.prepared_tokens(&account.account_id)?,
                held,
                router_families,
            ))
        });
        let Ok((attempts, derived, prepared_tokens, held, router_families)) = read else {
            state.closures.redemption.insert(
                account.account_id.as_str().to_owned(),
                "resolution replay unavailable".to_owned(),
            );
            continue;
        };
        let router_family = router_families
            .values()
            .find(|family| family.closure.is_some());
        let router_action = router_family.and_then(|family| family.next_action(&attempts, now));
        if let Some(family) = router_family {
            set_router_closure(state, &account, family.closure.clone());
            if !matches!(
                router_action,
                Some(
                    pe_execution_core::RedemptionAction::ReconcileExisting { .. }
                        | pe_execution_core::RedemptionAction::ReconcileBalance
                )
            ) {
                continue;
            }
        }
        let incomplete_attempt = attempts
            .values()
            .any(|attempt| !matches!(attempt.state, RedemptionAttemptState::Complete { .. }));
        // Outstanding custody work is receivable-map membership: a zero payout counts too.
        let custody_work = derived.receivable_by_condition;
        if !account.is_armed() && !incomplete_attempt && custody_work.is_empty() {
            state
                .closures
                .redemption
                .remove(account.account_id.as_str());
            continue;
        }
        let target = DispatchTargetRow {
            dispatch_id: "redemption-probe".to_owned(),
            account_id: account.account_id.as_str().to_owned(),
            exec_rank: 0,
            credential_bundle_version: account
                .credential_binding
                .as_ref()
                .map(|binding| binding.0)
                .unwrap_or_default(),
            credential_key_id: account
                .credential_binding
                .as_ref()
                .map(|binding| binding.1.clone())
                .unwrap_or_default(),
            state: "pending".to_owned(),
            terminal_reason: None,
            updated_at_unix: now.unix_timestamp(),
        };
        let CredentialLoad::Ready(credentials) = credentials_for_target(state, &target).await
        else {
            state.closures.redemption.insert(
                account.account_id.as_str().to_owned(),
                "redemption credentials unavailable".to_owned(),
            );
            continue;
        };
        let venue =
            match PolymarketLiveVenue::from_credentials(&credentials, &state.config.clob_base_url)
                .await
            {
                Ok(venue) => venue,
                Err(error) => {
                    state.closures.redemption.insert(
                        account.account_id.as_str().to_owned(),
                        format!("redemption venue unavailable: {error}"),
                    );
                    continue;
                }
            };
        let inventory = match fetch_complete_venue_inventory(
            state,
            &venue.deposit_wallet(),
            venue.account_binding(),
            prepared_tokens.as_deref(),
        )
        .await
        {
            Ok(inventory) => inventory,
            Err(reason) => {
                state.closures.redemption.insert(
                    account.account_id.as_str().to_owned(),
                    format!("redemption inventory unavailable: {reason}"),
                );
                continue;
            }
        };
        let positions = inventory.redeemable.clone();
        match append_ready_redemption_custody(
            state,
            &account,
            &venue,
            &inventory,
            attempts.values(),
            now,
        )
        .await
        {
            Ok(true) => {
                state
                    .closures
                    .redemption
                    .remove(account.account_id.as_str());
                continue;
            }
            Ok(false) => {}
            Err(reason) => {
                state.closures.redemption.insert(
                    account.account_id.as_str().to_owned(),
                    format!("redemption custody unavailable: {reason}"),
                );
                continue;
            }
        }
        // At most one family is unresolved: it is finished before any other starts, and a new
        // family starts only for a condition the journal resolved and the wallet still lists.
        let unresolved = attempts
            .values()
            .filter(|attempt| !matches!(attempt.state, RedemptionAttemptState::Complete { .. }))
            .min_by(|left, right| {
                left.identity
                    .condition_id
                    .0
                    .cmp(&right.identity.condition_id.0)
            })
            .cloned();
        let next_position = positions
            .iter()
            .filter(|position| {
                custody_work.contains_key(&position.condition_id) && position.size > Decimal::ZERO
            })
            .min_by(|left, right| left.condition_id.cmp(&right.condition_id))
            .cloned();
        if unresolved.is_none() && next_position.is_none() {
            if held
                .values()
                .any(|holding| holding.route == PolymarketBuyRoute::ExchangeV3)
            {
                set_router_closure(state, &account, Some(RouterClosure::InventoryMissing));
                continue;
            }
            state
                .closures
                .redemption
                .remove(account.account_id.as_str());
            continue;
        }

        // Orders always sign as a deposit wallet, so an unset custody kind is one.
        let custody = match account.custody_wallet_kind.as_deref() {
            None | Some("deposit_wallet") => CustodyKind::DepositWallet,
            Some(kind) => {
                state.closures.redemption.insert(
                    account.account_id.as_str().to_owned(),
                    format!("redemption submission unsupported for {kind} custody"),
                );
                continue;
            }
        };
        let Some(api_key) = credentials.relayer_api_key.as_ref() else {
            state.closures.redemption.insert(
                account.account_id.as_str().to_owned(),
                "redemption Relayer API key is unavailable".to_owned(),
            );
            continue;
        };
        let owner_signer = venue.owner_signer();
        let relayer_credentials = RelayerApiKeyCredentials {
            api_key: api_key.clone(),
            address: owner_signer.clone(),
        };
        let policy = redemption_poll_policy();
        let adapter = match LiveRedemptionAdapter::new(
            relayer_credentials,
            &state.config.relayer_base_url,
            policy.clone(),
        ) {
            Ok(adapter) => adapter,
            Err(error) => {
                state.closures.redemption.insert(
                    account.account_id.as_str().to_owned(),
                    format!("redemption adapter unavailable: {error}"),
                );
                continue;
            }
        };
        let custody_wallet = account
            .custody_wallet_address
            .clone()
            .unwrap_or_else(|| venue.deposit_wallet());
        if !custody_wallet.eq_ignore_ascii_case(&venue.deposit_wallet()) {
            state.closures.redemption.insert(
                account.account_id.as_str().to_owned(),
                "redemption custody wallet does not match decrypted credentials".to_owned(),
            );
            continue;
        }

        if let Some(family) = router_family {
            if matches!(
                router_action,
                Some(pe_execution_core::RedemptionAction::ReconcileExisting { .. })
            ) {
                let result =
                    router_redemption::reconcile(state, &adapter, &policy, family.clone()).await;
                set_router_closure(
                    state,
                    &account,
                    Some(result.unwrap_or_else(|reason| reason)),
                );
            }
            continue;
        }

        if unresolved.is_none()
            && let Some(position) = next_position.as_ref()
            && let Some(holding) = held.get(&position.condition_id)
        {
            if holding.route == PolymarketBuyRoute::ExchangeV3 {
                set_router_closure(state, &account, Some(RouterClosure::Unidentified));
                let result = router_redemption::start(
                    state,
                    &adapter,
                    &policy,
                    &account.account_id,
                    &custody_wallet,
                    &credentials.private_key,
                    &owner_signer,
                    &position.condition_id,
                    holding.clone(),
                )
                .await;
                set_router_closure(
                    state,
                    &account,
                    Some(result.unwrap_or_else(|reason| reason)),
                );
                continue;
            }
            if holding.route != PolymarketBuyRoute::ctf(position.neg_risk) {
                set_redemption_closure(
                    state,
                    &account,
                    Some("redemption inventory route conflicts with verified holding".to_owned()),
                );
                continue;
            }
        }

        let reconcile_first = unresolved
            .as_ref()
            .filter(|attempt| !redemption_needs_fresh_submission(&attempt.state, now))
            .cloned();
        if let Some(attempt) = reconcile_first {
            let redeemable = redeemable_for_attempt(&positions, &attempt.identity);
            let result = run_redemption_pass(
                &adapter,
                &adapter,
                state.config.journal.as_ref(),
                RedemptionPassInput {
                    attempt,
                    now,
                    resolved_winner_redeemable: redeemable,
                    signed_request: None,
                    request_hash: None,
                    retry_not_before_on_failure: now
                        + time::Duration::seconds(REDEMPTION_RETRY_SECS),
                },
            )
            .await;
            let closure_reason = match result {
                Ok(result) => redemption_closure_reason(result.attempt),
                Err(error) => Some(format!("redemption driver failed: {error}")),
            };
            set_redemption_closure(state, &account, closure_reason);
            continue;
        }

        // An unresolved family is resubmitted from its own identity, at zero balance if the
        // wallet no longer lists it; otherwise the next listed condition starts a fresh family.
        let built = match &unresolved {
            Some(attempt) => redemption_call_for(&attempt.identity).map(|call| {
                (
                    call,
                    attempt.clone(),
                    redeemable_for_attempt(&positions, &attempt.identity),
                )
            }),
            None => next_position
                .as_ref()
                .ok_or_else(|| "redemption position missing".to_owned())
                .and_then(|position| {
                    let call = build_redemption_call(
                        PolymarketConditionId(position.condition_id.clone()),
                        position.neg_risk,
                    )
                    .map_err(|error| error.to_string())?;
                    let attempt = RedemptionAttempt {
                        identity: RedemptionAttemptIdentity {
                            account_id: account.account_id.clone(),
                            condition_id: call.condition_id.clone(),
                            adapter: call.to.clone(),
                            custody_wallet: custody_wallet.clone(),
                        },
                        state: RedemptionAttemptState::default(),
                    };
                    Ok((call, attempt, redeemable_amount(position.size)))
                }),
        };
        let (call, attempt, redeemable) = match built {
            Ok(built) => built,
            Err(error) => {
                state.closures.redemption.insert(
                    account.account_id.as_str().to_owned(),
                    format!("redemption call construction failed: {error}"),
                );
                continue;
            }
        };
        let nonce = match adapter.fetch_nonce(&owner_signer, custody).await {
            Ok(nonce) => nonce,
            Err(error) => {
                state.closures.redemption.insert(
                    account.account_id.as_str().to_owned(),
                    format!("redemption nonce unavailable: {error}"),
                );
                continue;
            }
        };
        let deadline_unix = match u64::try_from(now.unix_timestamp())
            .ok()
            .and_then(|timestamp| timestamp.checked_add(DEPOSIT_WALLET_REDEMPTION_DEADLINE_SECS))
        {
            Some(deadline) => deadline,
            None => {
                state.closures.redemption.insert(
                    account.account_id.as_str().to_owned(),
                    "redemption deadline overflow".to_owned(),
                );
                continue;
            }
        };
        let signed_request = match sign_deposit_wallet_redemption(
            &credentials.private_key,
            &call,
            &custody_wallet,
            &nonce.nonce,
            deadline_unix,
        ) {
            Ok(request) => request,
            Err(error) => {
                state.closures.redemption.insert(
                    account.account_id.as_str().to_owned(),
                    format!("redemption signing failed: {error}"),
                );
                continue;
            }
        };
        let request_hash = match adapter.submission_body_hash(&signed_request, now.unix_timestamp())
        {
            Ok(hash) => hash,
            Err(error) => {
                state.closures.redemption.insert(
                    account.account_id.as_str().to_owned(),
                    format!("redemption request validation failed: {error}"),
                );
                continue;
            }
        };
        let closure_reason = match run_redemption_pass(
            &adapter,
            &adapter,
            state.config.journal.as_ref(),
            RedemptionPassInput {
                attempt,
                now,
                resolved_winner_redeemable: redeemable,
                signed_request: Some(&signed_request),
                request_hash: Some(&request_hash),
                retry_not_before_on_failure: now + time::Duration::seconds(REDEMPTION_RETRY_SECS),
            },
        )
        .await
        {
            Ok(result) => redemption_closure_reason(result.attempt),
            Err(error) => Some(format!("redemption driver failed: {error}")),
        };
        set_redemption_closure(state, &account, closure_reason);
    }
}

fn journal_recovery_account(
    account_id: &AccountId,
    events: &[Arc<LiveJournalEvent>],
) -> Option<AccountContext> {
    let prepared = events.iter().rev().find_map(|event| match &event.payload {
        LiveJournalPayload::OrderPrepared(prepared) => Some(prepared.as_ref()),
        _ => None,
    })?;
    Some(AccountContext {
        account_id: account_id.clone(),
        is_primary: false,
        enabled: false,
        execution_order: i64::MAX,
        requested_live_mode: "off".to_owned(),
        effective_live_mode: "off".to_owned(),
        custody_wallet_address: Some(prepared.prepared.funder.clone()),
        custody_wallet_kind: Some("deposit_wallet".to_owned()),
        credential_binding: Some((
            prepared.frozen_binding.version,
            prepared.frozen_binding.key_id.clone(),
        )),
    })
}

fn redemption_needs_fresh_submission(state: &RedemptionAttemptState, now: OffsetDateTime) -> bool {
    match state {
        RedemptionAttemptState::Idle { .. } | RedemptionAttemptState::Complete { .. } => true,
        RedemptionAttemptState::Failed {
            retry_not_before, ..
        } => now >= *retry_not_before,
        RedemptionAttemptState::SubmissionReserved { .. } => state.submission_deadline_passed(now),
        RedemptionAttemptState::InFlight { .. }
        | RedemptionAttemptState::Ambiguous { .. }
        | RedemptionAttemptState::ConfirmedAwaitingBalance { .. } => false,
    }
}

/// Rebuild an attempt's call from its identity: the condition and the collateral adapter, which
/// fixes the market's negative-risk flag.
fn redemption_call_for(
    identity: &RedemptionAttemptIdentity,
) -> Result<pe_venue_polymarket::RedemptionCall, String> {
    for neg_risk in [false, true] {
        let call = build_redemption_call(identity.condition_id.clone(), neg_risk)
            .map_err(|error| error.to_string())?;
        if call.to.eq_ignore_ascii_case(&identity.adapter) {
            return Ok(call);
        }
    }
    Err("redemption adapter is not a collateral adapter".to_owned())
}

async fn append_ready_redemption_custody<'a>(
    state: &FanoutState,
    account: &AccountContext,
    venue: &PolymarketLiveVenue,
    inventory: &CompleteVenueInventory,
    attempts: impl Iterator<Item = &'a RedemptionAttempt>,
    now: OffsetDateTime,
) -> Result<bool, &'static str> {
    let Some(attempt) = attempts
        .filter(|attempt| {
            matches!(
                attempt.state,
                RedemptionAttemptState::ConfirmedAwaitingBalance { .. }
            )
        })
        .min_by(|left, right| {
            left.identity
                .condition_id
                .0
                .cmp(&right.identity.condition_id.0)
        })
    else {
        return Ok(false);
    };
    let derived = match live_summary(state, &account.account_id) {
        Ok(derived) => derived,
        Err(LiveStateError::Unavailable(_)) => return Err("journal replay"),
        Err(LiveStateError::Rejected(_)) => return Err("journal reducer"),
    };
    let credit = derived
        .receivable_by_condition
        .get(&attempt.identity.condition_id.0)
        .copied()
        .ok_or("condition receivable missing")?;
    let expected = derived
        .custody_positions
        .iter()
        .filter(|position| position.condition_id != attempt.identity.condition_id)
        .cloned()
        .collect::<Vec<_>>();
    if without_redeemable(canonical_positions(&expected).map_err(|_| "expected inventory")?)
        != without_redeemable(
            canonical_positions(&inventory.positions).map_err(|_| "venue inventory")?,
        )
    {
        return Err("remaining inventory mismatch");
    }
    let account_state = venue
        .read_balance_and_allowance(false)
        .await
        .map_err(|_| "account state")?;
    let remaining_receivable = derived
        .receivable
        .checked_sub(credit.to_decimal())
        .ok_or("receivable arithmetic")?;
    // A credit that landed while the payout was outstanding stays as surplus; a deficit fails.
    let accounted = account_state
        .collateral_balance
        .to_decimal()
        .checked_add(remaining_receivable)
        .ok_or("cash arithmetic")?;
    if derived
        .economic_cash
        .is_none_or(|economic_cash| accounted < economic_cash)
    {
        return Err("cash reconciliation mismatch");
    }
    let mut reconciled_at = stamp_after_evidence(
        state,
        now,
        inventory.evidence.pages.iter().map(|page| &page.receipt),
    )
    .map_err(|_| "custody evidence unavailable")?;
    let audit = account_state.audit().map_err(|_| "account audit")?;
    if pe_venue_polymarket::redemption::is_position_router(&attempt.identity.adapter)
        && let RedemptionAttemptState::ConfirmedAwaitingBalance { confirmed_at, .. } =
            &attempt.state
    {
        reconciled_at = router_redemption::stamp(
            (state.clock)().max(reconciled_at),
            *confirmed_at,
            &audit.evidence,
        );
    }
    state
        .config
        .journal
        .append(
            account.account_id.clone(),
            reconciled_at,
            LiveJournalPayload::RedemptionCustodyReconciled(Arc::new(
                pe_execution_core::RedemptionCustodyReconciledAudit {
                    identity: attempt.identity.clone(),
                    account_state: audit,
                    venue_positions: inventory.positions.clone(),
                    venue_position_receipts: inventory
                        .evidence
                        .pages
                        .iter()
                        .map(|page| page.receipt)
                        .collect(),
                },
            )),
        )
        .map_err(|_| "journal append")?;
    Ok(true)
}

fn redeemable_amount(size: Decimal) -> CollateralAmount {
    CollateralAmount::from_decimal_exact(
        size.max(Decimal::ZERO)
            .round_dp_with_strategy(6, rust_decimal::RoundingStrategy::ToZero),
    )
    .unwrap_or(CollateralAmount::ZERO)
}

fn redeemable_for_attempt(
    positions: &[RedeemablePositionRow],
    identity: &RedemptionAttemptIdentity,
) -> CollateralAmount {
    positions
        .iter()
        .find(|position| position.condition_id == identity.condition_id.0)
        .map_or(CollateralAmount::ZERO, |position| {
            redeemable_amount(position.size)
        })
}

fn redemption_closure_reason(attempt: RedemptionAttempt) -> Option<String> {
    let posture = redemption_posture(&attempt.state);
    if posture.surface_prominently {
        Some("redemption unresolved after repeated attempts".to_owned())
    } else if posture.closes_new_buy_admission {
        Some("redemption pending".to_owned())
    } else {
        None
    }
}

fn set_redemption_closure(
    state: &mut FanoutState,
    account: &AccountContext,
    reason: Option<String>,
) {
    if let Some(reason) = reason {
        state
            .closures
            .redemption
            .insert(account.account_id.as_str().to_owned(), reason);
    } else {
        state
            .closures
            .redemption
            .remove(account.account_id.as_str());
    }
}

fn set_router_closure(
    state: &mut FanoutState,
    account: &AccountContext,
    closure: Option<RouterClosure>,
) {
    if let Some(reason) = &closure {
        warn!(account_id = %account.account_id, reason = ?reason, "Router redemption closes live BUY admission");
    }
    set_redemption_closure(state, account, closure.map(|reason| reason.to_string()));
}

#[derive(Debug, Clone)]
struct RecordedPositionPage {
    request_url: String,
    raw_hash: String,
    receipt: AppendReceipt,
}

struct LivePositionFetcher {
    clock: FanoutClock,
    http: reqwest::Client,
    source_log: SourceLogHandle,
    account_binding: LiveAccountBindingAudit,
    pages: Mutex<Vec<RecordedPositionPage>>,
}

impl ReconciliationFetcher for LivePositionFetcher {
    fn fetch<'a>(
        &'a self,
        url: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SourceError>> + Send + 'a>> {
        Box::pin(async move {
            let page_index = u64::try_from(
                self.pages
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner)
                    .len(),
            )
            .map_err(|_| SourceError::Fatal {
                message: "complete-position page index overflow".to_owned(),
            })?;
            let request = position_request_descriptor(&self.account_binding, url, 2, page_index)
                .ok_or_else(|| SourceError::Fatal {
                    message: "complete-position request descriptor is invalid".to_owned(),
                })?;
            let observed_at = (self.clock)();
            let response =
                self.http
                    .get(url)
                    .send()
                    .await
                    .map_err(|error| SourceError::Transient {
                        message: error.to_string(),
                    })?;
            let status = response.status();
            let body = response
                .bytes()
                .await
                .map_err(|error| SourceError::Transient {
                    message: error.to_string(),
                })?
                .to_vec();
            let received_at = (self.clock)();
            let payload = serde_json::to_vec(&RetainedPositionResponse {
                request,
                body: body.clone(),
            })
            .map_err(|error| SourceError::Fatal {
                message: error.to_string(),
            })?;
            let receipt = self
                .source_log
                .append(EnvelopeIn {
                    source_id: SourceId(COMPLETE_POSITIONS_SOURCE_ID.to_owned()),
                    schema_version: COMPLETE_POSITIONS_SCHEMA_VERSION,
                    parser_version: 2,
                    observed_at: SourceTimestamp(observed_at),
                    received_at: ReceivedAt(received_at),
                    content_type: ContentType::Json,
                    payload,
                })
                .await
                .map_err(|error| SourceError::Fatal {
                    message: error.to_string(),
                })?;
            self.pages
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .push(RecordedPositionPage {
                    request_url: url.to_owned(),
                    raw_hash: blake3::hash(&body).to_hex().to_string(),
                    receipt,
                });
            if !status.is_success() {
                return Err(if status.as_u16() == 429 {
                    SourceError::RateLimited {
                        retry_after_secs: 0,
                    }
                } else {
                    SourceError::Transient {
                        message: format!("positions status {}", status.as_u16()),
                    }
                });
            }
            Ok(body)
        })
    }
}

struct CompleteVenueInventory {
    positions: Vec<CanonicalPositionAudit>,
    evidence: LivePositionEvidenceAudit,
    redeemable: Vec<RedeemablePositionRow>,
}

async fn fetch_complete_venue_inventory(
    state: &FanoutState,
    wallet: &str,
    account_binding: &LiveAccountBindingAudit,
    prepared_tokens: Option<&ActivityAssetMapping>,
) -> Result<CompleteVenueInventory, &'static str> {
    let wallet = WalletAddress::from_hex(wallet).map_err(|_| "invalid custody wallet")?;
    let requested_wallet = wallet.to_string();
    if requested_wallet != account_binding.custody_wallet {
        return Err("custody wallet does not match account request binding");
    }
    let mapping = prepared_tokens.ok_or("journal admission mapping conflict")?;
    let fetcher = LivePositionFetcher {
        clock: Arc::clone(&state.clock),
        http: state.config.http.clone(),
        source_log: state.config.source_log.clone(),
        account_binding: account_binding.clone(),
        pages: Mutex::new(Vec::new()),
    };
    let complete =
        fetch_complete_positions_v2(&fetcher, &state.config.data_base_url, wallet, mapping)
            .await
            .map_err(|_| "complete position read failed")?;
    let mut recorded = fetcher
        .pages
        .into_inner()
        .unwrap_or_else(std::sync::PoisonError::into_inner);
    let mut pages = Vec::with_capacity(complete.pages.len());
    for page in &complete.pages {
        let index = recorded
            .iter()
            .position(|candidate| {
                candidate.request_url == page.request_url
                    && candidate.raw_hash == page.raw_page_hash
            })
            .ok_or("position page receipt mismatch")?;
        let recorded_page = recorded.remove(index);
        pages.push(LivePositionPageAudit {
            request_identity: position_request_identity(&recorded_page.request_url)
                .ok_or("position page request identity invalid")?,
            receipt: recorded_page.receipt,
        });
    }
    if !recorded.is_empty() {
        return Err("unmatched position page receipt");
    }
    let positions = complete
        .positions
        .iter()
        .map(|position| {
            Ok::<CanonicalPositionAudit, &'static str>(CanonicalPositionAudit {
                condition_id: position.condition_id.clone(),
                outcome_index: u8::try_from(position.outcome.0).map_err(|_| "outcome overflow")?,
                token_id: position.asset.clone(),
                size: position.size,
                redeemable: position.redeemable,
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    let mut by_condition = BTreeMap::<String, (Decimal, bool)>::new();
    for position in complete
        .positions
        .iter()
        .filter(|position| position.redeemable)
    {
        let entry = by_condition
            .entry(position.condition_id.0.clone())
            .or_insert((Decimal::ZERO, position.neg_risk));
        if entry.1 != position.neg_risk {
            return Err("condition negativeRisk conflict");
        }
        entry.0 = entry
            .0
            .checked_add(position.size.to_decimal())
            .ok_or("redeemable size overflow")?;
    }
    let redeemable = by_condition
        .into_iter()
        .map(|(condition_id, (size, neg_risk))| RedeemablePositionRow {
            condition_id,
            size,
            neg_risk,
        })
        .collect();
    Ok(CompleteVenueInventory {
        positions,
        evidence: LivePositionEvidenceAudit {
            requested_wallet,
            pages,
        },
        redeemable,
    })
}

#[cfg(test)]
mod tests {
    #![allow(clippy::panic, clippy::unwrap_used)]

    use std::collections::HashSet;
    use std::future::Future;
    use std::pin::Pin;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicI64, AtomicUsize, Ordering};

    use axum::extract::{Query, State};
    use axum::http::StatusCode;
    use axum::routing::{get, post};
    use axum::{Json, Router};

    use pe_core_types::SourceTimestamp;
    use pe_core_types::{
        BasisPoints, EventSeq, LeaderAction, MarketId, OutcomeId, ProbabilityPpm,
        ReconstructionQuality, Side, SourceTradeId, TraderId, VenueId, VenueMarketId,
        WalletAddress,
    };
    use pe_execution_core::{
        BalanceAudit, ECONOMIC_PREPARED_VERSION, FeeAudit, LadderPlanAudit, LiveAccountReadFailure,
        LiveAdmissionArtifactAudit, LiveOrderRejectKind, LivePostClassification,
        LivePostParseError, LiveVenueAccountReadError, LiveVenueAccountState,
        LiveVenuePreparationError, LiveVenuePrepareRequest, LiveVenuePrepared,
        LiveVenueReconciliation, LiveVenueReconciliationError, MarketSelection, MatchedLogIdentity,
        SizingAudit,
    };
    use pe_paper_state::{DispatchSeedRecord, DispatchTargetSeed};
    use pe_trader_index::Watchlist;
    use pe_venue_polymarket::NEGRISK_COLLATERAL_ADAPTER;
    use rust_decimal_macros::dec;
    use tempfile::tempdir;

    use super::*;
    use crate::config::ServiceConfig;
    use crate::live_accounts::{AccountRow, CredentialMetaRow, LiveAccountsSnapshot};
    use crate::runtime_config::RuntimeConfig;

    #[test]
    fn economic_live_order_rejects_split_market_identity() {
        let condition = PolymarketConditionId("condition".to_owned());
        assert!(validate_live_market_identity("condition", &condition).is_ok());
        assert!(matches!(
            validate_live_market_identity("other-condition", &condition),
            Err(FanoutError::Signal(_))
        ));
    }

    #[test]
    fn outcome_to_target_state_mapping_and_freeze_rule() {
        let matched = LiveOrderOutcome::Matched {
            order_hash: "hash".to_owned(),
            venue_order_id: "id".to_owned(),
            transaction_hashes: Vec::new(),
            executed: None,
        };
        let killed = LiveOrderOutcome::Killed {
            order_hash: "hash".to_owned(),
            venue_order_id: None,
        };
        let rejected = LiveOrderOutcome::Rejected {
            order_hash: Some("hash".to_owned()),
            venue_order_id: None,
            kind: LiveOrderRejectKind::VenueRejected,
            preparation: None,
        };
        let ambiguous = LiveOrderOutcome::Ambiguous {
            order_hash: "hash".to_owned(),
            kind: LiveOrderAmbiguityKind::Timeout,
            reconcile_first: true,
        };
        let transition = outcome_transition(&matched);
        assert_eq!(transition.state, "submitted");
        assert_eq!(transition.reason, None);
        assert!(!transition.freeze);
        for (outcome, reason) in [(killed, "killed"), (rejected, "rejected")] {
            let transition = outcome_transition(&outcome);
            assert_eq!(transition.state, "terminal");
            assert_eq!(transition.reason, Some(reason));
            assert!(!transition.freeze);
        }
        let transition = outcome_transition(&ambiguous);
        assert_eq!(transition.state, "ambiguous");
        assert_eq!(transition.reason, None);
        assert!(transition.freeze);
    }

    #[test]
    fn due_is_deterministic_and_immediate_on_first_pass() {
        assert!(due(None, 1_000, 30));
        assert!(!due(Some(990), 1_000, 30));
        assert!(due(Some(970), 1_000, 30));
    }

    /// PASS: the pre-POST guard detects both a crossed UTC risk day and admission evidence whose
    /// sixty-second freshness boundary elapsed after preparation.
    #[test]
    fn pre_post_guard_detects_day_and_admission_freshness_boundaries() {
        let prepared = finality_prepared();
        let fresh = OffsetDateTime::from_unix_timestamp(30).unwrap();
        assert!(!prepared_risk_day_changed(&prepared, fresh));
        assert!(prepared_admission_is_approved_at(&prepared, fresh));

        let next_day = OffsetDateTime::from_unix_timestamp(86_400).unwrap();
        assert!(prepared_risk_day_changed(&prepared, next_day));
        let stale = OffsetDateTime::from_unix_timestamp(61).unwrap();
        assert!(!prepared_admission_is_approved_at(&prepared, stale));
    }

    /// PASS: the shared ladder-age classifier accepts ages 1,999 and 2,000 ms and rejects
    /// 2,001 ms, preserving the venue owner's strict-greater-than expiry contract.
    /// FAIL: either inclusive boundary is stale or the first over-age millisecond is fresh.
    #[test]
    fn ladder_age_classifier_preserves_millisecond_boundary() {
        let observed_unix_ms = 1_700_000_000_000;
        assert!(!ladder_observation_is_stale(
            observed_unix_ms + 1_999,
            observed_unix_ms
        ));
        assert!(!ladder_observation_is_stale(
            observed_unix_ms + 2_000,
            observed_unix_ms
        ));
        assert!(ladder_observation_is_stale(
            observed_unix_ms + 2_001,
            observed_unix_ms
        ));
    }

    #[test]
    fn redemption_reconcile_cadence_is_named_five_minutes() {
        assert_eq!(REDEMPTION_RECONCILE_CADENCE_SECS, 300);
    }

    /// PASS: live risk evidence is sequence-sorted, deduplicates one receipt shared by outcomes,
    /// and fails closed when one sequence claims two hashes.
    #[test]
    fn live_risk_price_receipts_are_canonical() {
        let receipt = |sequence, byte| AppendReceipt {
            sequence: pe_core_types::EventSeq(sequence),
            this_hash: blake3::Hash::from_bytes([byte; 32]),
        };
        let mut mids = BTreeMap::from([
            (
                ("market-b".to_owned(), 0),
                MidPriceObservation {
                    price: Price(Decimal::new(6, 1)),
                    receipt: receipt(9, 9),
                    observed_unix: 1,
                },
            ),
            (
                ("market-a".to_owned(), 0),
                MidPriceObservation {
                    price: Price(Decimal::new(4, 1)),
                    receipt: receipt(3, 3),
                    observed_unix: 1,
                },
            ),
            (
                ("market-a".to_owned(), 1),
                MidPriceObservation {
                    price: Price(Decimal::new(6, 1)),
                    receipt: receipt(3, 3),
                    observed_unix: 1,
                },
            ),
        ]);
        assert_eq!(
            sorted_price_receipts(&mids).unwrap(),
            vec![receipt(3, 3), receipt(9, 9)]
        );

        mids.insert(
            ("market-b".to_owned(), 1),
            MidPriceObservation {
                price: Price(Decimal::new(4, 1)),
                receipt: receipt(9, 8),
                observed_unix: 1,
            },
        );
        assert_eq!(
            sorted_price_receipts(&mids),
            Err(RiskInputsUnavailable::PriceConflict)
        );
    }

    /// PASS: receipt-scoped live source collection retains the three admission responses, exact
    /// `/book`, risk-price evidence, and both observation receipts referenced by an
    /// `AdmissionEvaluated` record.
    /// FAIL: any referenced economic receipt is absent from the scoped collection.
    #[test]
    fn live_source_scope_includes_all_economic_receipts() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("source.log");
        let mut writer = pe_event_log::Writer::open(&path).unwrap();
        let now = OffsetDateTime::from_unix_timestamp(20).unwrap();
        let mut receipts = Vec::new();
        for ordinal in 0..7 {
            receipts.push(
                writer
                    .append_synced(EnvelopeIn {
                        source_id: SourceId(format!("scope-{ordinal}")),
                        schema_version: 1,
                        parser_version: 1,
                        observed_at: SourceTimestamp(now),
                        received_at: ReceivedAt(now),
                        content_type: ContentType::Json,
                        payload: vec![u8::try_from(ordinal).unwrap()],
                    })
                    .unwrap(),
            );
        }
        drop(writer);
        let index = SourceReceiptIndex::replay(&path).unwrap();
        let mut prepared = finality_prepared();
        prepared.economic.admission.receipts = AdmissionReceipts {
            gamma: receipts[0],
            clob_long: receipts[1],
            clob_compact: receipts[2],
        };
        prepared.economic.book_receipt = receipts[3];
        prepared.economic.risk.price_receipts = vec![receipts[4]];
        prepared.economic.observation = Some(ObservationEvidence {
            source_receipt: receipts[5],
            complete_bound_receipt: receipts[6],
            observed_unix_ms: 20_000,
            provenance: "activity_ws".to_owned(),
        });
        let account_id = AccountId::new("source-scope").unwrap();
        let events = [approved_admission_event(&account_id, &prepared, 0, now)];

        let scoped = source_envelopes_for_live_events(&index, &events).unwrap();
        assert_eq!(
            scoped.iter().map(|source| source.seq).collect::<Vec<_>>(),
            receipts
                .iter()
                .map(|receipt| receipt.sequence)
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn projection_source_receipts_select_only_reducer_evidence_after_baseline() {
        let account_id = AccountId::new("source-scope").unwrap();
        let now = OffsetDateTime::UNIX_EPOCH;
        let baseline = baseline_event(&account_id, 1);
        let mut daily = baseline.clone();
        let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut daily.payload else {
            unreachable!();
        };
        mark.kind = MarkKind::Daily;
        mark.venue_position_evidence.pages[0].receipt = fixture_receipt(120);
        mark.venue_position_evidence.pages[1].receipt = fixture_receipt(121);
        let duplicate_page = mark.venue_position_evidence.pages[0].clone();
        mark.venue_position_evidence.pages.push(duplicate_page);
        let price = pe_execution_core::MarkPrice {
            condition_id: PolymarketConditionId("condition".to_owned()),
            outcome_index: 0,
            price: Price::new(dec!(0.5)).unwrap(),
            receipt: fixture_receipt(9),
            observed_unix: 0,
        };
        mark.prices = vec![price.clone(), price];
        let conflicting_receipt = AppendReceipt {
            sequence: EventSeq(120),
            this_hash: blake3::hash(b"conflicting hash stays for the reducer to reject"),
        };
        let custody = LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 4,
            timestamp: now,
            payload: LiveJournalPayload::RedemptionCustodyReconciled(Arc::new(
                pe_execution_core::RedemptionCustodyReconciledAudit {
                    identity: RedemptionAttemptIdentity {
                        account_id: account_id.clone(),
                        condition_id: PolymarketConditionId("condition".to_owned()),
                        adapter: "adapter".to_owned(),
                        custody_wallet: mark.account_binding.custody_wallet.clone(),
                    },
                    account_state: mark.account_state.clone(),
                    venue_positions: Vec::new(),
                    venue_position_receipts: vec![
                        fixture_receipt(110),
                        fixture_receipt(110),
                        conflicting_receipt,
                    ],
                },
            )),
        };
        let resolution = resolution_event(&account_id, 3);
        // Every receipt-bearing variant before the first Baseline is audit-only.
        let mut audit_mark = daily.clone();
        let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut audit_mark.payload else {
            unreachable!();
        };
        for page in &mut mark.venue_position_evidence.pages {
            page.receipt = fixture_receipt(200);
        }
        for price in &mut mark.prices {
            price.receipt = fixture_receipt(201);
        }
        let mut audit_resolution = resolution.clone();
        let LiveJournalPayload::ResolutionFinalized(resolution_audit) =
            &mut audit_resolution.payload
        else {
            unreachable!();
        };
        let resolution_audit = Arc::make_mut(resolution_audit);
        resolution_audit.source_append_receipt = fixture_receipt(202);
        let mut audit_custody = custody.clone();
        let LiveJournalPayload::RedemptionCustodyReconciled(custody_audit) =
            &mut audit_custody.payload
        else {
            unreachable!();
        };
        let custody_audit = Arc::make_mut(custody_audit);
        custody_audit.venue_position_receipts = vec![fixture_receipt(203)];
        let mut events = vec![audit_mark, audit_resolution, audit_custody];
        assert!(projection_source_receipts(&account_id, &events).is_empty());
        events.extend([
            baseline,
            approved_admission_event(&account_id, &finality_prepared(), 2, now),
            daily,
            resolution.clone(),
            resolution,
            custody,
        ]);
        let mut expected = [1, 2, 9, 100, 101, 110, 120, 121]
            .map(|sequence| {
                let receipt = fixture_receipt(sequence);
                (receipt.sequence, receipt.this_hash)
            })
            .into_iter()
            .collect::<HashSet<_>>();
        expected.insert((conflicting_receipt.sequence, conflicting_receipt.this_hash));
        assert_eq!(projection_source_receipts(&account_id, &events), expected);
    }

    fn gamma_risk_price_source(
        receipt: AppendReceipt,
        condition_id: &str,
        prices: [&str; 2],
        now: OffsetDateTime,
    ) -> EventEnvelope {
        let request_url = format!(
            "https://gamma-api.polymarket.com/markets?condition_ids={condition_id}&limit={}",
            pe_source_polymarket_public::GAMMA_BATCH_LIMIT_PARAM
        );
        let encoded_prices = serde_json::to_string(&prices).unwrap();
        let raw = serde_json::to_vec(&serde_json::json!([{
            "conditionId": condition_id,
            "outcomePrices": encoded_prices,
        }]))
        .unwrap();
        let canonical = serde_json::from_slice::<serde_json::Value>(&raw)
            .and_then(|value| serde_json::to_vec(&value))
            .unwrap();
        let payload = serde_json::to_vec(&GammaPriceAttemptRecord::Page {
            evidence: pe_source_polymarket_public::MetadataPageEvidence {
                request_url,
                raw_page_hash: blake3::hash(&raw).to_hex().to_string(),
                canonical_page_hash: blake3::hash(&canonical).to_hex().to_string(),
                received_at: ReceivedAt(now),
                source_id: SourceId(GAMMA_MARKETS_SOURCE_ID.to_owned()),
                schema_version: GAMMA_MARKETS_SCHEMA_VERSION,
                parser_version: GAMMA_MARKETS_PARSER_VERSION,
            },
            payload: raw,
            usable: true,
        })
        .unwrap();
        let mut envelope = source_envelope(receipt, GAMMA_MARKETS_SOURCE_ID, payload, now);
        envelope.schema_version = GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION;
        envelope.parser_version = GAMMA_PRICE_ATTEMPT_PARSER_VERSION;
        envelope
    }

    #[test]
    fn live_risk_replay_accepts_the_selected_closed_condition_request() {
        let (_dir, account_id, events, mut sources, paper_frames, admission) =
            reconstructed_live_risk_fixture();
        let receipt = admission.economic.risk.price_receipts[0];
        let source = sources
            .iter_mut()
            .find(|source| source.seq == receipt.sequence)
            .unwrap();
        let mut record: GammaPriceAttemptRecord = serde_json::from_slice(&source.payload).unwrap();
        let GammaPriceAttemptRecord::Page { evidence, .. } = &mut record else {
            unreachable!()
        };
        evidence.request_url = evidence
            .request_url
            .replace("&limit=", "&closed=true&limit=");
        source.payload = serde_json::to_vec(&record).unwrap();
        verify_replayed_live_risk(&account_id, &events, &admission, &sources, &paper_frames)
            .unwrap();
    }

    #[test]
    fn live_daily_mark_replay_keeps_the_london_empty_window_refusal() {
        let cutoff = 1_790_985_600;
        let token = "27556300168112004153063282106116891181228462668915873615116883805553394180154";
        let receipt = fixture_receipt(1);
        let price = pe_execution_core::MarkPrice {
            condition_id: PolymarketConditionId(
                "0x50365ef0731cfa26e35d89b66a91bca5ef1ee8090b02d1ced099acc738868e87".to_owned(),
            ),
            outcome_index: 0,
            price: Price::new(dec!(0.0005)).unwrap(),
            observed_unix: 1_790_985_077,
            receipt,
        };
        for payload in [
            include_bytes!("../tests/fixtures/london_closed_mark/prices_history_120s.json")
                .as_slice(),
            include_bytes!("../tests/fixtures/london_closed_mark/prices_history_13d.json")
                .as_slice(),
        ] {
            let source = source_envelope(
                receipt,
                "pe-service.clob-prices-history",
                payload.to_vec(),
                OffsetDateTime::from_unix_timestamp(cutoff).unwrap(),
            );
            assert!(matches!(
                verify_mark_price(&price, token, cutoff, &[source]),
                Err(ProjectionReducerError::InvalidPriceEvidence)
            ));
        }
    }

    async fn append_recovery_risk_price(
        state: &FanoutState,
        now: OffsetDateTime,
    ) -> (AppendReceipt, String) {
        let prepared = finality_prepared();
        let condition_id = prepared.economic.market.market_id.clone();
        let source =
            gamma_risk_price_source(fixture_receipt(0), &condition_id, ["0.9", "0.1"], now);
        let input = EnvelopeIn {
            source_id: source.source_id,
            schema_version: source.schema_version,
            parser_version: source.parser_version,
            observed_at: source.observed_at,
            received_at: source.received_at,
            content_type: source.content_type,
            payload: source.payload,
        };
        let receipt = state.config.source_log.append(input).await.unwrap();
        state
            .config
            .source_receipts
            .source_envelope(receipt)
            .unwrap();
        (receipt, condition_id)
    }

    #[allow(clippy::type_complexity)]
    fn reconstructed_live_risk_fixture() -> (
        tempfile::TempDir,
        AccountId,
        Vec<LiveJournalEvent>,
        Vec<EventEnvelope>,
        Vec<Arc<ScannedPaperFrame>>,
        Box<pe_execution_core::LiveAdmissionEvaluationAudit>,
    ) {
        let dir = tempdir().unwrap();
        let journal_path = dir.path().join("live.journal");
        drop(LiveJournal::open(&journal_path).unwrap());
        let paper_path = dir.path().join("paper.log");
        let now = OffsetDateTime::from_unix_timestamp(20).unwrap();
        let mut paper = pe_event_log::Writer::open(&paper_path).unwrap();
        paper
            .append_synced(EnvelopeIn {
                source_id: SourceId("pe-service.paper".to_owned()),
                schema_version: crate::paper_recovery::PAPER_LOG_SCHEMA_VERSION,
                parser_version: 1,
                observed_at: SourceTimestamp(now),
                received_at: ReceivedAt(now),
                content_type: ContentType::Json,
                payload: serde_json::to_vec(&PaperLogRecord::RiskHaltChanged {
                    owner: RiskHaltOwner::Paper,
                    cause: pe_risk_engine::RiskHaltCause::CopyLatency,
                    state: HaltState::Released,
                    evidence: serde_json::json!({"fixture": "risk-reconstruction"}),
                })
                .unwrap(),
            })
            .unwrap();
        drop(paper);
        let paper_frames = scan_paper_log(&paper_path).unwrap();

        let account_id = AccountId::new("account").unwrap();
        let mut prior = finality_prepared();
        prior.economic.admission.market.observed_at_unix = now.unix_timestamp();
        prior.economic.admission.settlement.observed_at_unix = now.unix_timestamp();
        let _ = bind_activity_observation(
            &mut prior,
            &account_id,
            fixture_receipt(5),
            fixture_receipt(6),
            now,
            now,
        );
        let events = vec![
            baseline_event(&account_id, 0),
            approved_admission_event(&account_id, &prior, 1, now),
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 2,
                timestamp: OffsetDateTime::UNIX_EPOCH,
                payload: LiveJournalPayload::OrderPrepared(prior.clone().into()),
            },
            finality_matched_event(&account_id, &prior, 3, OffsetDateTime::UNIX_EPOCH),
            finalized_fill_event(&account_id, &prior, 4, 2),
        ];
        let price_receipt = fixture_receipt(200);
        let mut sources = baseline_sources(&account_id);
        sources.extend(economic_source_envelopes(&prior, now));
        let derived = derive_projection_rows_with_sources(&account_id, &events, &sources).unwrap();
        let condition_id = derived.positions[0].market_id.clone();
        sources.push(gamma_risk_price_source(
            price_receipt,
            &condition_id,
            ["0.9", "0.1"],
            now,
        ));
        let mids = replay_live_risk_prices(
            &derived.positions,
            &[price_receipt],
            now.unix_timestamp().saturating_mul(1_000),
            &sources,
            None,
        )
        .unwrap();

        let mut candidate = finality_prepared();
        // Keep the candidate's Gamma receipt independent of the prior order's route evidence.
        candidate.economic.admission.receipts.gamma = fixture_receipt(204);
        candidate.economic.admission.market.observed_at_unix = now.unix_timestamp();
        candidate.economic.admission.settlement.observed_at_unix = now.unix_timestamp();
        candidate.identity = projection_identity("risk-candidate");
        let _ = bind_activity_observation(
            &mut candidate,
            &account_id,
            fixture_receipt(5),
            fixture_receipt(6),
            now,
            now,
        );
        sources.push(economic_source_envelopes(&candidate, now).remove(0));
        candidate.economic.balance.cash_before =
            CollateralAmount::from_decimal_exact(derived.economic_cash.unwrap()).unwrap();
        let projection = candidate.identity.fill_projection.as_ref().unwrap();
        candidate.economic.risk = compose_live_risk_audit(
            &derived,
            &paper_era_at_evaluation(&paper_frames, now.unix_timestamp().saturating_mul(1_000))
                .unwrap(),
            &mids,
            &[price_receipt],
            now,
            LiveRiskProposal {
                leader_wallet: Some(projection.leader_wallet.clone()),
                market_id: Some(projection.market_id.clone()),
                proposed_debit: candidate.economic.balance.worst_case_debit,
                per_trade_cap_bps: 10_000,
                drawdown_policy: pe_risk_engine::DrawdownPolicy::Stops,
            },
        )
        .unwrap();
        let admission = approved_admission(&candidate);
        (dir, account_id, events, sources, paper_frames, admission)
    }

    /// PASS: strict live replay independently rebuilds cash, position value, every exposure/PnL
    /// dimension, latency, proposal/cap state, paper prefix, receipt inventory, and decision; a
    /// producer-mutated self-consistent snapshot is rejected for every field.
    #[test]
    fn strict_live_risk_reconstructs_every_snapshot_dimension() {
        let (_dir, account_id, events, sources, paper_frames, admission) =
            reconstructed_live_risk_fixture();
        verify_replayed_live_risk(&account_id, &events, &admission, &sources, &paper_frames)
            .unwrap();
        assert_eq!(
            admission.economic.risk.snapshot.leader_exposure_bps,
            BasisPoints(2_501)
        );
        assert_eq!(
            admission.economic.risk.snapshot.market_exposure_bps,
            BasisPoints(2_501)
        );
        assert_eq!(
            admission.economic.risk.snapshot.family_exposure_bps,
            BasisPoints(2_501)
        );
        assert_eq!(
            admission.economic.risk.snapshot.total_copy_exposure_bps,
            BasisPoints(2_501)
        );
        assert_eq!(
            admission.economic.risk.snapshot.intraday_pnl_bps,
            BasisPoints(312)
        );
        assert_eq!(
            admission.economic.risk.snapshot.rolling_7d_pnl_bps,
            BasisPoints(0)
        );
        assert_eq!(
            admission.economic.risk.snapshot.absolute_pnl_bps,
            BasisPoints(312)
        );
        assert!(
            !admission
                .economic
                .risk
                .snapshot
                .copy_latency_kill_switch_active
        );
        assert_eq!(
            admission.economic.risk.snapshot.proposed_trade_bps,
            BasisPoints(2_501)
        );
        assert_eq!(admission.economic.risk.snapshot.per_trade_cap_bps, 10_000);
        assert_eq!(admission.economic.risk.snapshot.concentration_caps, None);
        assert_eq!(
            admission.economic.risk.decision,
            RiskDecisionAudit::Approved
        );

        for (index, dimension) in [
            "leader",
            "market",
            "family",
            "total",
            "intraday",
            "rolling",
            "absolute",
            "latency",
            "proposal",
            "cap",
            "concentration",
        ]
        .into_iter()
        .enumerate()
        {
            let mut changed = admission.clone();
            let snapshot = &mut changed.economic.risk.snapshot;
            match index {
                0 => snapshot.leader_exposure_bps.0 += 1,
                1 => snapshot.market_exposure_bps.0 += 1,
                2 => snapshot.family_exposure_bps.0 += 1,
                3 => snapshot.total_copy_exposure_bps.0 += 1,
                4 => snapshot.intraday_pnl_bps.0 += 1,
                5 => snapshot.rolling_7d_pnl_bps.0 += 1,
                6 => snapshot.absolute_pnl_bps.0 += 1,
                7 => snapshot.copy_latency_kill_switch_active = true,
                8 => snapshot.proposed_trade_bps.0 += 1,
                9 => snapshot.per_trade_cap_bps = 0,
                _ => {
                    snapshot.concentration_caps = Some(pe_risk_engine::ConcentrationCaps::CANONICAL)
                }
            }
            changed.economic.risk.decision = match pe_risk_engine::evaluate_risk(snapshot) {
                pe_risk_engine::RiskDecision::Approved => RiskDecisionAudit::Approved,
                pe_risk_engine::RiskDecision::Blocked(reason) => {
                    RiskDecisionAudit::Blocked { reason }
                }
            };
            assert!(
                matches!(
                    verify_replayed_live_risk(
                        &account_id,
                        &events,
                        &changed,
                        &sources,
                        &paper_frames,
                    ),
                    Err(ProjectionReducerError::InvalidRiskEvidence)
                ),
                "{dimension}"
            );
        }

        let mut wrong_prefix = admission.clone();
        wrong_prefix.economic.risk.financial_prefix = fixture_receipt(199);
        assert!(matches!(
            verify_replayed_live_risk(&account_id, &events, &wrong_prefix, &sources, &paper_frames,),
            Err(ProjectionReducerError::InvalidRiskEvidence)
        ));
    }

    /// PASS: strict live replay requires each exact Gamma, CLOB-long, CLOB-compact, and `/book`
    /// receipt; substituting an admission or book receipt with conflicting payload evidence fails
    /// before the admission can enter projection or recovery.
    /// FAIL: a missing or substituted admission/book receipt is accepted, or the admission
    /// reaches projection or recovery without all four exact receipts.
    #[test]
    fn strict_live_economic_requires_exact_admission_and_book_receipts() {
        let (_dir, account_id, events, sources, paper_frames, admission) =
            reconstructed_live_risk_fixture();
        let economic_receipts = [
            admission.economic.admission.receipts.gamma,
            admission.economic.admission.receipts.clob_long,
            admission.economic.admission.receipts.clob_compact,
            admission.economic.book_receipt,
        ];

        for missing_receipt in economic_receipts {
            let missing = sources
                .iter()
                .filter(|source| {
                    source.seq != missing_receipt.sequence
                        || source.this_hash != missing_receipt.this_hash
                })
                .cloned()
                .collect::<Vec<_>>();
            assert!(matches!(
                verify_replayed_live_risk(
                    &account_id,
                    &events,
                    &admission,
                    &missing,
                    &paper_frames,
                ),
                Err(ProjectionReducerError::InvalidRiskEvidence)
            ));
        }

        let substituted_gamma_receipt = fixture_receipt(210);
        let other_condition = format!("0x{}", "66".repeat(32));
        let mut substituted_gamma_sources = sources.clone();
        substituted_gamma_sources.push(source_envelope(
            substituted_gamma_receipt,
            GAMMA_MARKETS_SOURCE_ID,
            economic_source_payloads(&other_condition)[0].clone(),
            OffsetDateTime::from_unix_timestamp(20).unwrap(),
        ));
        let mut substituted_gamma = admission.clone();
        substituted_gamma.economic.admission.receipts.gamma = substituted_gamma_receipt;
        assert!(matches!(
            verify_replayed_live_risk(
                &account_id,
                &events,
                &substituted_gamma,
                &substituted_gamma_sources,
                &paper_frames,
            ),
            Err(ProjectionReducerError::InvalidRiskEvidence)
        ));

        let substituted_book_receipt = fixture_receipt(211);
        let mut substituted_book_sources = sources.clone();
        substituted_book_sources.push(source_envelope(
            substituted_book_receipt,
            CLOB_BOOK_SOURCE_ID,
            format!(
                r#"{{"market":"{}","asset_id":"123","asks":[{{"price":"0.81","size":"3.125"}}]}}"#,
                admission.economic.market.condition_id.0
            )
            .into_bytes(),
            OffsetDateTime::from_unix_timestamp(20).unwrap(),
        ));
        let mut substituted_book = admission.clone();
        substituted_book.economic.book_receipt = substituted_book_receipt;
        assert!(matches!(
            verify_replayed_live_risk(
                &account_id,
                &events,
                &substituted_book,
                &substituted_book_sources,
                &paper_frames,
            ),
            Err(ProjectionReducerError::InvalidRiskEvidence)
        ));
    }

    /// PASS: an otherwise byte-equivalent economic ladder carrying a different token identity is
    /// rejected before strict live replay can accept or project it.
    /// FAIL: changing only `asset_id` leaves the recorded admission replayable.
    #[test]
    fn strict_live_economic_rejects_book_asset_identity_substitution() {
        let (_dir, account_id, events, mut sources, paper_frames, admission) =
            reconstructed_live_risk_fixture();
        let book = sources
            .iter_mut()
            .find(|source| {
                source.seq == admission.economic.book_receipt.sequence
                    && source.this_hash == admission.economic.book_receipt.this_hash
            })
            .unwrap();
        book.payload = format!(
            r#"{{"market":"{}","asset_id":"substituted-token","asks":[{{"price":"0.80","size":"3.125"}}]}}"#,
            admission.economic.market.condition_id.0
        )
        .into_bytes();

        assert!(matches!(
            verify_replayed_live_risk(&account_id, &events, &admission, &sources, &paper_frames,),
            Err(ProjectionReducerError::InvalidRiskEvidence)
        ));
    }

    fn replay_economic_with_clocks(
        gamma_received_unix_ms: i64,
        clob_long_received_unix_ms: i64,
        recorded_market_unix: i64,
        recorded_settlement_unix: i64,
    ) -> Result<SourceBackedEconomicReplay, EconomicReplayError> {
        let mut economic = finality_prepared().economic.clone();
        economic.admission.market.observed_at_unix = recorded_market_unix;
        economic.admission.settlement.observed_at_unix = recorded_settlement_unix;
        economic.risk.snapshot.per_trade_cap_bps = 10_000;
        let payloads = economic_source_payloads(&economic.market.condition_id.0);
        let receipts = [
            economic.admission.receipts.gamma,
            economic.admission.receipts.clob_long,
            economic.admission.receipts.clob_compact,
            economic.book_receipt,
        ];
        let source_ids = [
            GAMMA_MARKETS_SOURCE_ID,
            CLOB_LONG_MARKET_SOURCE_ID,
            CLOB_COMPACT_MARKET_SOURCE_ID,
            CLOB_BOOK_SOURCE_ID,
        ];
        let received_unix_ms = [
            gamma_received_unix_ms,
            clob_long_received_unix_ms,
            clob_long_received_unix_ms,
            clob_long_received_unix_ms,
        ];
        let observations = receipts
            .into_iter()
            .zip(source_ids)
            .zip(payloads)
            .zip(received_unix_ms)
            .map(|(((receipt, source_id), payload), received_unix_ms)| {
                (
                    receipt,
                    RecordedEconomicSource {
                        payload,
                        observed_at: SourceTimestamp(
                            source_time_from_millis(received_unix_ms).unwrap(),
                        ),
                        received_at: ReceivedAt(source_time_from_millis(received_unix_ms).unwrap()),
                        source_id: source_id.to_owned(),
                        schema_version: 1,
                        parser_version: 1,
                        content_type: ContentType::Json,
                    },
                )
            })
            .collect::<Vec<_>>();
        replay_source_backed_economic(
            &economic,
            clob_long_received_unix_ms.saturating_add(10_000),
            CollateralAmount::from_atomic(10_000_000),
            None,
            |receipt| {
                observations
                    .iter()
                    .find(|(candidate, _)| *candidate == receipt)
                    .map(|(_, observation)| observation.clone())
                    .ok_or_else(|| EconomicReplayError("fixture receipt missing".to_owned()))
            },
        )
    }

    #[test]
    fn early_book_replay_accepts_book_receipt_before_admission_receipts() {
        let mut economic = finality_prepared().economic.clone();
        economic.admission.market.observed_at_unix = 20;
        economic.admission.settlement.observed_at_unix = 20;
        economic.risk.snapshot.per_trade_cap_bps = 10_000;
        economic.book_receipt.sequence = EventSeq(0);
        let payloads = economic_source_payloads(&economic.market.condition_id.0);
        let receipts = [
            economic.admission.receipts.gamma,
            economic.admission.receipts.clob_long,
            economic.admission.receipts.clob_compact,
            economic.book_receipt,
        ];
        assert!(
            receipts[..3]
                .iter()
                .all(|receipt| receipt.sequence > economic.book_receipt.sequence)
        );
        let sources = receipts
            .into_iter()
            .zip([
                GAMMA_MARKETS_SOURCE_ID,
                CLOB_LONG_MARKET_SOURCE_ID,
                CLOB_COMPACT_MARKET_SOURCE_ID,
                CLOB_BOOK_SOURCE_ID,
            ])
            .zip(payloads)
            .map(|((receipt, source_id), payload)| {
                (
                    receipt,
                    RecordedEconomicSource {
                        payload,
                        observed_at: SourceTimestamp(
                            source_time_from_millis(if source_id == CLOB_BOOK_SOURCE_ID {
                                20_100
                            } else {
                                20_900
                            })
                            .unwrap(),
                        ),
                        received_at: ReceivedAt(
                            source_time_from_millis(if source_id == CLOB_BOOK_SOURCE_ID {
                                20_100
                            } else {
                                20_900
                            })
                            .unwrap(),
                        ),
                        source_id: source_id.to_owned(),
                        schema_version: 1,
                        parser_version: 1,
                        content_type: ContentType::Json,
                    },
                )
            })
            .collect::<Vec<_>>();
        let replay = replay_source_backed_economic(
            &economic,
            21_000,
            CollateralAmount::from_atomic(10_000_000),
            None,
            |receipt| {
                sources
                    .iter()
                    .find(|(candidate, _)| *candidate == receipt)
                    .map(|(_, source)| source.clone())
                    .ok_or_else(|| EconomicReplayError("fixture receipt missing".to_owned()))
            },
        )
        .unwrap();
        assert_eq!(
            replay.admission.market.ordered_outcome_token_ids[0],
            economic.market.token_id
        );
        assert_eq!(replay.sized.ladder.shares, economic.ladder.minimum_shares);
        assert_eq!(
            replay.sized.ladder.worst_case_debit,
            economic.ladder.principal
        );
    }

    #[test]
    fn paper_source_replay_accepts_delayed_receipts_while_live_remains_strict() {
        for delay in [Some(2), None] {
            let mut economic = finality_prepared().economic.clone();
            economic.admission.market.observed_at_unix = 20;
            economic.admission.settlement.observed_at_unix = 20;
            economic.risk.snapshot.per_trade_cap_bps = 10_000;
            let mut payloads = economic_source_payloads(&economic.market.condition_id.0);
            let mut gamma: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
            let mut clob: serde_json::Value = serde_json::from_slice(&payloads[1]).unwrap();
            match delay {
                Some(seconds) => {
                    gamma[0]["secondsDelay"] = serde_json::json!(seconds);
                    clob["seconds_delay"] = serde_json::json!(seconds);
                }
                None => {
                    gamma[0].as_object_mut().unwrap().remove("secondsDelay");
                    clob.as_object_mut().unwrap().remove("seconds_delay");
                }
            }
            payloads[0] = serde_json::to_vec(&gamma).unwrap();
            payloads[1] = serde_json::to_vec(&clob).unwrap();
            economic.admission.settlement.raw_evidence_hash =
                blake3::hash(&payloads[1]).to_hex().to_string();
            let receipts = [
                economic.admission.receipts.gamma,
                economic.admission.receipts.clob_long,
                economic.admission.receipts.clob_compact,
                economic.book_receipt,
            ];
            let sources = receipts
                .into_iter()
                .zip([
                    GAMMA_MARKETS_SOURCE_ID,
                    CLOB_LONG_MARKET_SOURCE_ID,
                    CLOB_COMPACT_MARKET_SOURCE_ID,
                    CLOB_BOOK_SOURCE_ID,
                ])
                .zip(payloads)
                .map(|((receipt, source_id), payload)| {
                    (
                        receipt,
                        RecordedEconomicSource {
                            payload,
                            observed_at: SourceTimestamp(source_time_from_millis(20_100).unwrap()),
                            received_at: ReceivedAt(source_time_from_millis(20_100).unwrap()),
                            source_id: source_id.to_owned(),
                            schema_version: 1,
                            parser_version: 1,
                            content_type: ContentType::Json,
                        },
                    )
                })
                .collect::<Vec<_>>();
            let replay = |economic: &EconomicPrepared| {
                replay_source_backed_economic(
                    economic,
                    21_000,
                    CollateralAmount::from_atomic(10_000_000),
                    None,
                    |receipt| {
                        sources
                            .iter()
                            .find(|(candidate, _)| *candidate == receipt)
                            .map(|(_, source)| source.clone())
                            .ok_or_else(|| {
                                EconomicReplayError("fixture receipt missing".to_owned())
                            })
                    },
                )
            };
            assert!(replay(&economic).is_err());
            economic.version = pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION;
            economic.balance.chase_ceiling = Price::ONE;
            let replayed = replay(&economic).unwrap();
            let recomposed = replayed
                .recompose(
                    &economic,
                    economic.risk.clone(),
                    economic.applied_configuration_hash.clone(),
                )
                .unwrap();
            assert_eq!(recomposed.version, economic.version);
            assert_eq!(recomposed.balance.chase_ceiling, Price::ONE);
        }
    }

    /// PASS: source-backed replay derives the order tick from the recorded receipts (#881). A
    /// refined Gamma/compact `0.001` against long `0.01` replays on the walked book's tick for
    /// paper and live economics; a record whose tick differs from the derived one fails
    /// `recompose`; a contradictory book tick fails replay.
    #[test]
    fn source_replay_derives_the_order_tick_from_refined_receipts() {
        for (book_tick, order_tick) in [
            (Some("0.001"), dec!(0.001)),
            (Some("0.01"), dec!(0.01)),
            (None, dec!(0.01)),
        ] {
            for paper in [true, false] {
                let mut economic = finality_prepared().economic.clone();
                economic.admission.market.observed_at_unix = 20;
                economic.admission.settlement.observed_at_unix = 20;
                economic.risk.snapshot.per_trade_cap_bps = 10_000;
                if paper {
                    economic.version = pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION;
                    economic.balance.chase_ceiling = Price::ONE;
                }
                let mut payloads = economic_source_payloads(&economic.market.condition_id.0);
                let mut gamma: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
                gamma[0]["orderPriceMinTickSize"] = serde_json::json!("0.001");
                let mut compact: serde_json::Value = serde_json::from_slice(&payloads[2]).unwrap();
                compact["mts"] = serde_json::json!(0.001);
                let mut book: serde_json::Value = serde_json::from_slice(&payloads[3]).unwrap();
                if let Some(tick) = book_tick {
                    book["tick_size"] = serde_json::json!(tick);
                }
                payloads[0] = serde_json::to_vec(&gamma).unwrap();
                payloads[2] = serde_json::to_vec(&compact).unwrap();
                payloads[3] = serde_json::to_vec(&book).unwrap();
                let receipts = [
                    economic.admission.receipts.gamma,
                    economic.admission.receipts.clob_long,
                    economic.admission.receipts.clob_compact,
                    economic.book_receipt,
                ];
                let sources = receipts
                    .into_iter()
                    .zip([
                        GAMMA_MARKETS_SOURCE_ID,
                        CLOB_LONG_MARKET_SOURCE_ID,
                        CLOB_COMPACT_MARKET_SOURCE_ID,
                        CLOB_BOOK_SOURCE_ID,
                    ])
                    .zip(payloads.clone())
                    .map(|((receipt, source_id), payload)| {
                        (
                            receipt,
                            RecordedEconomicSource {
                                payload,
                                observed_at: SourceTimestamp(
                                    source_time_from_millis(20_100).unwrap(),
                                ),
                                received_at: ReceivedAt(source_time_from_millis(20_100).unwrap()),
                                source_id: source_id.to_owned(),
                                schema_version: 1,
                                parser_version: 1,
                                content_type: ContentType::Json,
                            },
                        )
                    })
                    .collect::<Vec<_>>();
                let replay = |economic: &EconomicPrepared| {
                    replay_source_backed_economic(
                        economic,
                        21_000,
                        CollateralAmount::from_atomic(10_000_000),
                        None,
                        |receipt| {
                            sources
                                .iter()
                                .find(|(candidate, _)| *candidate == receipt)
                                .map(|(_, source)| source.clone())
                                .ok_or_else(|| {
                                    EconomicReplayError("fixture receipt missing".to_owned())
                                })
                        },
                    )
                };
                let label = format!("book {book_tick:?}, paper {paper}");
                let replayed = replay(&economic).unwrap();
                assert_eq!(
                    replayed.admission.market.minimum_tick_size.0, order_tick,
                    "{label}"
                );
                let mut recorded = economic.clone();
                recorded.admission.market.minimum_tick_size = Price::new(order_tick).unwrap();
                replayed
                    .recompose(
                        &recorded,
                        recorded.risk.clone(),
                        recorded.applied_configuration_hash.clone(),
                    )
                    .unwrap_or_else(|error| panic!("{label}: {error:?}"));
                if order_tick != dec!(0.01) {
                    assert!(
                        replayed
                            .recompose(
                                &economic,
                                economic.risk.clone(),
                                economic.applied_configuration_hash.clone(),
                            )
                            .is_err(),
                        "{label}: a record on the admitted tick must not match the book's tick"
                    );
                }
            }
        }
        let economic = finality_prepared().economic.clone();
        let mut payloads = economic_source_payloads(&economic.market.condition_id.0);
        let mut book: serde_json::Value = serde_json::from_slice(&payloads[3]).unwrap();
        book["tick_size"] = serde_json::json!("0.1");
        payloads[3] = serde_json::to_vec(&book).unwrap();
        let sources = [
            economic.admission.receipts.gamma,
            economic.admission.receipts.clob_long,
            economic.admission.receipts.clob_compact,
            economic.book_receipt,
        ]
        .into_iter()
        .zip([
            GAMMA_MARKETS_SOURCE_ID,
            CLOB_LONG_MARKET_SOURCE_ID,
            CLOB_COMPACT_MARKET_SOURCE_ID,
            CLOB_BOOK_SOURCE_ID,
        ])
        .zip(payloads)
        .map(|((receipt, source_id), payload)| {
            (
                receipt,
                RecordedEconomicSource {
                    payload,
                    observed_at: SourceTimestamp(source_time_from_millis(20_100).unwrap()),
                    received_at: ReceivedAt(source_time_from_millis(20_100).unwrap()),
                    source_id: source_id.to_owned(),
                    schema_version: 1,
                    parser_version: 1,
                    content_type: ContentType::Json,
                },
            )
        })
        .collect::<Vec<_>>();
        let mut contradicted = economic;
        contradicted.admission.market.observed_at_unix = 20;
        contradicted.admission.settlement.observed_at_unix = 20;
        let error = replay_source_backed_economic(
            &contradicted,
            21_000,
            CollateralAmount::from_atomic(10_000_000),
            None,
            |receipt| {
                sources
                    .iter()
                    .find(|(candidate, _)| *candidate == receipt)
                    .map(|(_, source)| source.clone())
                    .ok_or_else(|| EconomicReplayError("fixture receipt missing".to_owned()))
            },
        )
        .err()
        .unwrap();
        assert!(
            error.0.contains("book tick contradicts admission"),
            "{error:?}"
        );
    }

    /// Source-backed replay of `finality_prepared` over unanimous admission ticks written with the
    /// given lexemes (`compact` is a JSON value; `book` `None` omits `tick_size`). Returns the
    /// BLAKE3 of the recomposed record's serialization and its core hash.
    fn unanimous_tick_replay(
        paper: bool,
        gamma: &str,
        long: &str,
        compact: &str,
        book: Option<&str>,
    ) -> (String, String) {
        let mut economic = finality_prepared().economic.clone();
        economic.admission.market.observed_at_unix = 20;
        economic.admission.settlement.observed_at_unix = 20;
        economic.risk.snapshot.per_trade_cap_bps = 10_000;
        economic.admission.market.minimum_tick_size =
            Price::new(Decimal::from_str(gamma).unwrap()).unwrap();
        if paper {
            economic.version = pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION;
            economic.balance.chase_ceiling = Price::ONE;
        }
        let mut payloads = economic_source_payloads(&economic.market.condition_id.0);
        let mut gamma_body: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
        gamma_body[0]["orderPriceMinTickSize"] = serde_json::json!(gamma);
        let mut long_body: serde_json::Value = serde_json::from_slice(&payloads[1]).unwrap();
        long_body["minimum_tick_size"] = serde_json::json!(long);
        let mut compact_body: serde_json::Value = serde_json::from_slice(&payloads[2]).unwrap();
        compact_body["mts"] = serde_json::from_str(compact).unwrap();
        let mut book_body: serde_json::Value = serde_json::from_slice(&payloads[3]).unwrap();
        if let Some(tick) = book {
            book_body["tick_size"] = serde_json::json!(tick);
        }
        for (payload, body) in
            payloads
                .iter_mut()
                .zip([gamma_body, long_body, compact_body, book_body])
        {
            *payload = serde_json::to_vec(&body).unwrap();
        }
        economic.admission.settlement.raw_evidence_hash =
            blake3::hash(&payloads[1]).to_hex().to_string();
        let sources = [
            economic.admission.receipts.gamma,
            economic.admission.receipts.clob_long,
            economic.admission.receipts.clob_compact,
            economic.book_receipt,
        ]
        .into_iter()
        .zip([
            GAMMA_MARKETS_SOURCE_ID,
            CLOB_LONG_MARKET_SOURCE_ID,
            CLOB_COMPACT_MARKET_SOURCE_ID,
            CLOB_BOOK_SOURCE_ID,
        ])
        .zip(payloads)
        .map(|((receipt, source_id), payload)| {
            (
                receipt,
                RecordedEconomicSource {
                    payload,
                    observed_at: SourceTimestamp(source_time_from_millis(20_100).unwrap()),
                    received_at: ReceivedAt(source_time_from_millis(20_100).unwrap()),
                    source_id: source_id.to_owned(),
                    schema_version: 1,
                    parser_version: 1,
                    content_type: ContentType::Json,
                },
            )
        })
        .collect::<Vec<_>>();
        let record = replay_source_backed_economic(
            &economic,
            21_000,
            CollateralAmount::from_atomic(10_000_000),
            None,
            |receipt| {
                sources
                    .iter()
                    .find(|(candidate, _)| *candidate == receipt)
                    .map(|(_, source)| source.clone())
                    .ok_or_else(|| EconomicReplayError("fixture receipt missing".to_owned()))
            },
        )
        .unwrap()
        .recompose(
            &economic,
            economic.risk.clone(),
            economic.applied_configuration_hash.clone(),
        )
        .unwrap();
        (
            blake3::hash(&serde_json::to_vec(&record).unwrap())
                .to_hex()
                .to_string(),
            record.core_hash().unwrap(),
        )
    }

    const UNANIMOUS_TICK_CASES: [(&str, &str, &str, Option<&str>); 4] = [
        ("0.01", "0.01", "0.01", Some("0.01")),
        ("0.010", "0.01", "0.01", Some("0.0100")),
        ("0.01", "0.010", "\"0.0100\"", None),
        ("0.001", "0.0010", "0.001", Some("0.001")),
    ];

    /// PASS (#881, AC4): receipt sets that `eccd105` accepted (unanimous ticks, including differing
    /// decimal scales, with an absent or equal book tick) replay to the record serialization and
    /// core hash that `eccd105` produced, keeping Gamma's tick representation.
    #[test]
    fn unanimous_tick_receipts_replay_byte_identical_to_eccd105() {
        // Printed by `unanimous_tick_replay` at eccd105: paper, then live, per case in order.
        let mut baselines = [
            (
                "fe86782e6bdb5c27cc7a6dca355da1a631fe3c3487a6e5f1d777d593edbedd93",
                "d0d5cdba00e6ac6cad1edc03d2d173c318ec8db4d6dd5bc8ab5fbfb5651e0d5e",
            ),
            (
                "c239aaa8c820c17ecb3d441ae8a4556e6b6d1afd9384c1c40d94a276d8b64dea",
                "3dc9d56f853d259c53984145b079817f62035ad6ab6b2cf93a94a44a95608b7e",
            ),
            (
                "ccba8a91c563e4266bb2a114c779b655dcf1212bd30f37e1c9bda6796d1fed1c",
                "22cdd9f5f6a47764e2bc2b626b3a19c11a9e4bf3057c711fc46066a8a236e3b8",
            ),
            (
                "abd4046c533e0f9607b9f03756200fa41b434fcf640b059f6198ab593a9e9895",
                "442cc3e898fe813ba300ac44a9f7d0b9d8e32d798e856070915c5b6915948101",
            ),
            (
                "3ae34a6f0de19efcd5f8e1f6a3b44a22d3391491d99693aa5fd409abcc4a1702",
                "b1e164ec25448ec8633feda2b8b45f1d00a708a9d391752d78558c51b353fed7",
            ),
            (
                "078c86d41b58194e8906f14d2a42d55d8bc5437d66cfa5b47fe6c5495b37e68b",
                "208229585e169227e65af22d1e0cf775b9628b103c1ec0523d5a16f8031f619a",
            ),
            (
                "a3cf0883089f993a580d8279bdd2832597d6bc48dafa0506cde54e279f0cf38f",
                "df094796419ca05f3b395193ea15a473ff31d233d16dc7e5ffbf44b81b5c4437",
            ),
            (
                "0a68a5c0f101701782841a8242cf748d6c461d5f3df878568fde9447cfa10d8e",
                "5ea7d88b5686466d982ac9104cc997d2ddaed5d31b4477e4b706674b0a97eceb",
            ),
        ]
        .into_iter();
        for (gamma, long, compact, book) in UNANIMOUS_TICK_CASES {
            for paper in [true, false] {
                let (serialization, core_hash) =
                    unanimous_tick_replay(paper, gamma, long, compact, book);
                assert_eq!(
                    (serialization.as_str(), core_hash.as_str()),
                    baselines.next().unwrap(),
                    "{gamma}/{long}/{compact}/{book:?}, paper {paper}"
                );
            }
        }
    }

    /// PASS: gate F reads Gamma `events` best-effort, so a 15-minute series, 200-deep nesting or
    /// an out-of-range number leaves source-backed replay and the recomposed record unchanged.
    #[test]
    fn gamma_events_never_change_economic_replay() {
        let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
        for events in [
            r#"[{"series":[{"recurrence":"15m"}]}]"#,
            r#"[{"series":[{"recurrence":"15m","slug":"polyv2-soak-xrp-up-or-down-15m"}]}]"#,
            r#"[{"volume":1e400}]"#,
            deep.as_str(),
        ] {
            let mut economic = finality_prepared().economic.clone();
            economic.admission.market.observed_at_unix = 20;
            economic.admission.settlement.observed_at_unix = 20;
            economic.risk.snapshot.per_trade_cap_bps = 10_000;
            economic.version = pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION;
            economic.balance.chase_ceiling = Price::ONE;
            let mut payloads = economic_source_payloads(&economic.market.condition_id.0);
            let mut gamma: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
            gamma[0]["events"] = serde_json::json!("EVENTS");
            payloads[0] = gamma.to_string().replace("\"EVENTS\"", events).into_bytes();
            let sources = [
                economic.admission.receipts.gamma,
                economic.admission.receipts.clob_long,
                economic.admission.receipts.clob_compact,
                economic.book_receipt,
            ]
            .into_iter()
            .zip([
                GAMMA_MARKETS_SOURCE_ID,
                CLOB_LONG_MARKET_SOURCE_ID,
                CLOB_COMPACT_MARKET_SOURCE_ID,
                CLOB_BOOK_SOURCE_ID,
            ])
            .zip(payloads)
            .map(|((receipt, source_id), payload)| {
                (
                    receipt,
                    RecordedEconomicSource {
                        payload,
                        observed_at: SourceTimestamp(source_time_from_millis(20_100).unwrap()),
                        received_at: ReceivedAt(source_time_from_millis(20_100).unwrap()),
                        source_id: source_id.to_owned(),
                        schema_version: 1,
                        parser_version: 1,
                        content_type: ContentType::Json,
                    },
                )
            })
            .collect::<Vec<_>>();
            let replayed = replay_source_backed_economic(
                &economic,
                21_000,
                CollateralAmount::from_atomic(10_000_000),
                None,
                |receipt| {
                    sources
                        .iter()
                        .find(|(candidate, _)| *candidate == receipt)
                        .map(|(_, source)| source.clone())
                        .ok_or_else(|| EconomicReplayError("fixture receipt missing".to_owned()))
                },
            )
            .unwrap();
            let recomposed = replayed
                .recompose(
                    &economic,
                    economic.risk.clone(),
                    economic.applied_configuration_hash.clone(),
                )
                .unwrap();
            assert_eq!(recomposed, economic);
            assert_eq!(
                recomposed.core_hash().unwrap(),
                economic.core_hash().unwrap()
            );
        }
    }

    #[test]
    fn paper_partial_policy_is_not_live_wire_two() {
        for frame_authority in [false, true] {
            let (mut prepared, account, mut sources, mut continuation) = if frame_authority {
                frame_observation_replay_fixture()
            } else {
                observation_replay_fixture_for(false)
            };
            if !frame_authority {
                let mut wire = serde_json::to_value(&continuation).unwrap();
                wire["version"] = serde_json::json!(7);
                wire["source_authority"] = serde_json::json!("complete_read");
                wire["paper_freshness_policy"] = serde_json::json!({"activity_ws_enabled": true, "copy_latency_budget_secs": 120});
                continuation = serde_json::from_value(wire).unwrap();
                record_read_commitment(&mut sources, &continuation);
                continuation
                    .reconstruct_complete_activity_read(&mut |receipt| {
                        Ok::<_, EconomicReplayError>(
                            sources
                                .iter()
                                .find(|(candidate, _)| *candidate == receipt)
                                .unwrap()
                                .1
                                .clone(),
                        )
                    })
                    .unwrap();
            }
            for usd in [
                dec!(25),
                pe_strategy_winner_follow::cash_fraction_budget(
                    dec!(0.00375),
                    dec!(1000),
                    dec!(1000),
                )
                .unwrap(),
            ] {
                let economic = &mut prepared.economic;
                economic.version = 2;
                economic.balance.chase_ceiling = Price::ONE;
                economic.sizing.mode = SizingModeAudit::Dollar { usd };
                let lookup = |receipt| {
                    sources
                        .iter()
                        .find(|(candidate, _)| *candidate == receipt)
                        .map(|(_, source)| source.clone())
                        .ok_or_else(|| EconomicReplayError("fixture receipt missing".to_owned()))
                };
                let cash = CollateralAmount::from_decimal_exact(dec!(1000)).unwrap();
                let partial = replay_source_backed_economic(
                    economic,
                    30_000,
                    cash,
                    Some(&continuation),
                    lookup,
                )
                .unwrap();
                assert_eq!(
                    partial.sized.ladder.worst_case_debit.to_decimal(),
                    dec!(2.5)
                );
                assert!(partial.sized.ladder.shares.to_decimal() >= dec!(1));
                let mut historical_wire = serde_json::to_value(&continuation).unwrap();
                // Historical authority keeps a REST proof; partial policy is selected by the
                // supplied continuation, independently of economic wire 2.
                if !frame_authority {
                    historical_wire["version"] = serde_json::json!(6);
                    historical_wire
                        .as_object_mut()
                        .unwrap()
                        .remove("source_authority");
                    let historical: DecisionContinuationV3 =
                        serde_json::from_value(historical_wire).unwrap();
                    assert!(
                        replay_source_backed_economic(
                            economic,
                            30_000,
                            cash,
                            Some(&historical),
                            lookup
                        )
                        .err()
                        .unwrap()
                        .0
                        .contains("cannot fill")
                    );
                }
                let recomposed = EconomicPrepared::compose_wire_two(EconomicInputs {
                    market: economic.market.clone(),
                    admission: &partial.admission,
                    plan: &partial.sized.ladder,
                    book_receipt: economic.book_receipt,
                    observation: economic.observation.clone(),
                    sizing_mode: economic.sizing.mode,
                    budget: partial.sized.budget,
                    slippage_rate: economic.sizing.slippage_rate,
                    risk: economic.risk.clone(),
                    cash_before: cash,
                    price_impact_cap_bps: economic.balance.price_impact_cap_bps,
                    chase_ceiling: Price::ONE,
                    band_floor: economic.balance.band_floor,
                    band_ceiling_exclusive: economic.balance.band_ceiling_exclusive,
                    applied_configuration_hash: economic.applied_configuration_hash.clone(),
                })
                .unwrap();
                replay_source_backed_economic(
                    &recomposed,
                    30_000,
                    cash,
                    Some(&continuation),
                    lookup,
                )
                .unwrap()
                .recompose(
                    &recomposed,
                    recomposed.risk.clone(),
                    recomposed.applied_configuration_hash.clone(),
                )
                .unwrap();
                assert!(
                    replay_source_backed_economic_with_live_binding(
                        economic,
                        30_000,
                        cash,
                        None,
                        Some(LiveObservationBinding {
                            account_id: &account,
                            identity: &prepared.identity,
                            continuation: &continuation,
                            correction: None
                        }),
                        lookup
                    )
                    .err()
                    .unwrap()
                    .0
                    .contains("cannot fill")
                );
            }
        }
    }

    #[test]
    fn live_wire_two_keeps_strict_market_delay_with_a_live_binding() {
        let (mut prepared, account_id, mut sources, continuation) = observation_replay_fixture();
        prepared.economic.version = pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION;
        prepared.economic.balance.chase_ceiling = Price::ONE;
        replay_observation_fixture(&prepared, &account_id, &sources, &continuation).unwrap();
        for (source_id, field) in [
            (GAMMA_MARKETS_SOURCE_ID, "secondsDelay"),
            (CLOB_LONG_MARKET_SOURCE_ID, "seconds_delay"),
        ] {
            let source = sources
                .iter_mut()
                .find(|(_, source)| source.source_id == source_id)
                .unwrap();
            let mut payload: serde_json::Value = serde_json::from_slice(&source.1.payload).unwrap();
            if source_id == GAMMA_MARKETS_SOURCE_ID {
                payload[0][field] = serde_json::json!(2);
            } else {
                payload[field] = serde_json::json!(2);
            }
            source.1.payload = serde_json::to_vec(&payload).unwrap();
        }
        assert!(
            replay_observation_fixture(&prepared, &account_id, &sources, &continuation).is_err()
        );
    }

    /// PASS: the source-backed owner used by live and qualification replay accepts receipt clocks
    /// within one UTC second and derives that second for both market and settlement evidence.
    #[test]
    fn strict_live_economic_clock_accepts_same_second_receipts() {
        replay_economic_with_clocks(20_100, 20_999, 20, 20).unwrap();
    }

    /// PASS: the source-backed owner used by live and qualification replay derives the market
    /// second from the later CLOB-long receipt when Gamma and CLOB straddle a second boundary.
    #[test]
    fn strict_live_economic_clock_accepts_second_straddling_receipts() {
        replay_economic_with_clocks(20_999, 21_001, 21, 21).unwrap();
    }

    /// PASS: strict replay rejects either recorded clock when it copies another receipt's second
    /// instead of equaling the independently derived market and settlement clocks.
    #[test]
    fn strict_live_economic_clock_rejects_copied_clock_tamper() {
        assert!(replay_economic_with_clocks(20_999, 21_001, 20, 21).is_err());
        assert!(replay_economic_with_clocks(20_999, 21_001, 21, 20).is_err());
    }

    /// PASS: the live composer preserves both `None` and receipt-bearing observations, and the
    /// observation changes the canonical economic core hash.
    /// FAIL: live composition drops the observation or produces the same hash for both inputs.
    #[test]
    fn live_composer_preserves_optional_observation() {
        let replayed = replay_economic_with_clocks(20_100, 20_999, 20, 20).unwrap();
        let template = finality_prepared().economic;
        let observation = ObservationEvidence {
            source_receipt: fixture_receipt(5),
            complete_bound_receipt: fixture_receipt(6),
            observed_unix_ms: 20_000,
            provenance: "activity_ws".to_owned(),
        };
        let compose = |observation| {
            EconomicPrepared::compose(EconomicInputs {
                market: template.market.clone(),
                admission: &replayed.admission,
                plan: &replayed.sized.ladder,
                book_receipt: template.book_receipt,
                observation,
                sizing_mode: template.sizing.mode,
                budget: replayed.sized.budget,
                slippage_rate: template.sizing.slippage_rate,
                risk: template.risk.clone(),
                cash_before: replayed.cash_before,
                price_impact_cap_bps: template.balance.price_impact_cap_bps,
                chase_ceiling: template.balance.chase_ceiling,
                band_floor: template.balance.band_floor,
                band_ceiling_exclusive: template.balance.band_ceiling_exclusive,
                applied_configuration_hash: template.applied_configuration_hash.clone(),
            })
            .unwrap()
        };

        let without = compose(None);
        let with = compose(Some(observation.clone()));
        assert_eq!(without.observation, None);
        assert_eq!(with.observation, Some(observation));
        assert_ne!(without.core_hash().unwrap(), with.core_hash().unwrap());
    }

    fn observation_replay_fixture() -> (
        Box<pe_execution_core::LiveOrderPreparedAudit>,
        AccountId,
        Vec<(AppendReceipt, RecordedEconomicSource)>,
        DecisionContinuationV3,
    ) {
        observation_replay_fixture_for(true)
    }

    #[test]
    fn live_copy_deadline_requires_verified_continuation_and_frozen_policy() {
        let (prepared, account_id, sources, mut continuation) = observation_replay_fixture();
        let identity = &prepared.identity;
        let lookup = |receipt| {
            let source = sources
                .iter()
                .find(|(known, _)| *known == receipt)
                .map(|(_, source)| source)
                .ok_or("missing source receipt")?;
            Ok::<_, &'static str>(source.clone())
        };
        assert!(
            verified_copy_deadline_for_continuation(
                &continuation,
                account_id.as_str(),
                identity,
                &mut lookup.clone(),
            )
            .is_err()
        );
        continuation.facts.paper_freshness_policy =
            Some(crate::bucket_commit::PaperFreshnessPolicy {
                activity_ws_enabled: true,
                copy_latency_budget_secs: 120,
            });
        let deadline = verified_copy_deadline_for_continuation(
            &continuation,
            account_id.as_str(),
            identity,
            &mut lookup.clone(),
        )
        .unwrap();
        assert_eq!(
            deadline,
            Some(OffsetDateTime::from_unix_timestamp(138).unwrap())
        );
        let mut wrong_identity = identity.clone();
        wrong_identity.decision_hash = "different-decision".to_owned();
        assert!(
            verified_copy_deadline_for_continuation(
                &continuation,
                account_id.as_str(),
                &wrong_identity,
                &mut lookup.clone(),
            )
            .is_err()
        );
        let mut wrong_revision = continuation.clone();
        wrong_revision.facts.semantic_revision = "different-revision".to_owned();
        assert!(
            verified_copy_deadline_for_continuation(
                &wrong_revision,
                account_id.as_str(),
                identity,
                &mut lookup.clone(),
            )
            .is_err()
        );
        let mut missing = |receipt| {
            if receipt
                == prepared
                    .economic
                    .observation
                    .as_ref()
                    .unwrap()
                    .complete_bound_receipt
            {
                return Err("missing source receipt");
            }
            lookup(receipt)
        };
        assert!(
            verified_copy_deadline_for_continuation(
                &continuation,
                account_id.as_str(),
                identity,
                &mut missing,
            )
            .is_err()
        );
        continuation.facts.paper_freshness_policy =
            Some(crate::bucket_commit::PaperFreshnessPolicy {
                activity_ws_enabled: false,
                copy_latency_budget_secs: 120,
            });
        assert_eq!(
            verified_copy_deadline_for_continuation(
                &continuation,
                account_id.as_str(),
                identity,
                &mut lookup.clone(),
            )
            .unwrap(),
            None
        );
    }

    #[test]
    fn live_wire_two_replay_time_checks_use_strict_expiry_and_attempt_clock() {
        let deadline = OffsetDateTime::from_unix_timestamp(138).unwrap();
        let later = deadline + time::Duration::nanoseconds(1);
        let identity = finality_prepared().identity.clone();
        let account_id = AccountId::new("account").unwrap();
        let post = |event_at, observed_at| LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 3,
            timestamp: event_at,
            payload: LiveJournalPayload::OrderPosted(Box::new(
                pe_execution_core::LiveOrderPostAudit {
                    identity: identity.clone(),
                    order_hash: "order-hash".to_owned(),
                    evidence: RawHttpAttempt::TransportFailure(
                        pe_core_types::RawTransportFailure {
                            source_id: "fixture".to_owned(),
                            endpoint_kind: "order-post".to_owned(),
                            method: "POST".to_owned(),
                            path: "/order".to_owned(),
                            ordered_query: Vec::new(),
                            attempt_ordinal: 1,
                            observed_at,
                            received_at: observed_at,
                            error_class: pe_core_types::TransportErrorClass::Other,
                            schema_version: 1,
                            parser_version: 1,
                            adapter_version: "fixture".to_owned(),
                        },
                    ),
                    evidence_hash: "fixture".to_owned(),
                },
            )),
        };
        let failure = |event_at| LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 3,
            timestamp: event_at,
            payload: LiveJournalPayload::OrderPreparationFailed(Box::new(
                pe_execution_core::LiveOrderPreparationFailedAudit {
                    identity: identity.clone(),
                    failure: pe_execution_core::LiveOrderPreparationFailure::PrePostCopyExpired,
                    control: None,
                },
            )),
        };
        let historical_wire_one = HashMap::new();
        let wire_two = HashMap::from([(
            identity.dispatch_id.clone(),
            (identity.clone(), Some(deadline)),
        )]);
        assert!(
            verify_copy_timeline_event(
                &post(later, later),
                &historical_wire_one,
                &mut HashSet::new()
            )
            .is_ok()
        );
        assert!(
            verify_copy_timeline_event(&post(deadline, deadline), &wire_two, &mut HashSet::new())
                .is_ok()
        );
        assert!(
            verify_copy_timeline_event(&post(later, later), &wire_two, &mut HashSet::new())
                .is_err()
        );
        assert!(
            verify_copy_timeline_event(&post(later, deadline), &wire_two, &mut HashSet::new())
                .is_err()
        );
        assert!(
            verify_copy_timeline_event(&failure(deadline), &wire_two, &mut HashSet::new()).is_err()
        );
        assert!(
            verify_copy_timeline_event(&failure(later), &historical_wire_one, &mut HashSet::new())
                .is_err()
        );
        let mut expired = HashSet::new();
        verify_copy_timeline_event(&failure(later), &wire_two, &mut expired).unwrap();
        assert!(verify_copy_timeline_event(&post(later, later), &wire_two, &mut expired).is_err());
    }

    fn observation_replay_fixture_for(
        websocket_assisted: bool,
    ) -> (
        Box<pe_execution_core::LiveOrderPreparedAudit>,
        AccountId,
        Vec<(AppendReceipt, RecordedEconomicSource)>,
        DecisionContinuationV3,
    ) {
        let mut prepared = finality_prepared();
        prepared.economic.admission.market.observed_at_unix = 20;
        prepared.economic.admission.settlement.observed_at_unix = 20;
        prepared.economic.risk.snapshot.per_trade_cap_bps = 10_000;
        prepared.economic.risk.evaluated_at_unix_ms = 30_000;
        let source_receipt = fixture_receipt(5);
        let complete_bound_receipt = fixture_receipt(6);
        let account_id = AccountId::new("account").unwrap();
        let source_time = OffsetDateTime::from_unix_timestamp(18).unwrap();
        let observed_at = OffsetDateTime::from_unix_timestamp(19).unwrap();
        let (websocket, rest) = bind_activity_observation(
            &mut prepared,
            &account_id,
            source_receipt,
            complete_bound_receipt,
            observed_at,
            source_time,
        );
        if !websocket_assisted {
            prepared.economic.observation = Some(ObservationEvidence {
                source_receipt: complete_bound_receipt,
                complete_bound_receipt,
                observed_unix_ms: 20_000,
                provenance: "rest_poll".to_owned(),
            });
        }
        let economic = &prepared.economic;
        let payloads = economic_source_payloads(&economic.market.condition_id.0);
        let receipts = [
            economic.admission.receipts.gamma,
            economic.admission.receipts.clob_long,
            economic.admission.receipts.clob_compact,
            economic.book_receipt,
        ];
        let source_ids = [
            GAMMA_MARKETS_SOURCE_ID,
            CLOB_LONG_MARKET_SOURCE_ID,
            CLOB_COMPACT_MARKET_SOURCE_ID,
            CLOB_BOOK_SOURCE_ID,
        ];
        let mut sources = receipts
            .into_iter()
            .zip(source_ids)
            .zip(payloads)
            .map(|((receipt, source_id), payload)| {
                (
                    receipt,
                    RecordedEconomicSource {
                        payload,
                        observed_at: SourceTimestamp(source_time_from_millis(20_000).unwrap()),
                        received_at: ReceivedAt(source_time_from_millis(20_000).unwrap()),
                        source_id: source_id.to_owned(),
                        schema_version: 1,
                        parser_version: 1,
                        content_type: ContentType::Json,
                    },
                )
            })
            .collect::<Vec<_>>();
        sources.extend([
            (
                source_receipt,
                RecordedEconomicSource {
                    payload: websocket,
                    observed_at: SourceTimestamp(source_time_from_millis(19_000).unwrap()),
                    received_at: ReceivedAt(source_time_from_millis(19_000).unwrap()),
                    source_id: crate::activity_ingest::ACTIVITY_WS_SOURCE_ID.to_owned(),
                    schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                    parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                    content_type: ContentType::Json,
                },
            ),
            (
                complete_bound_receipt,
                RecordedEconomicSource {
                    payload: rest.clone(),
                    observed_at: SourceTimestamp(source_time_from_millis(20_000).unwrap()),
                    received_at: ReceivedAt(source_time_from_millis(20_000).unwrap()),
                    source_id: crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned(),
                    schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                    parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                    content_type: ContentType::Json,
                },
            ),
        ]);
        let continuation = observation_continuation(
            &prepared,
            &[rest.as_slice()],
            vec![activity_page_fixture(
                complete_bound_receipt,
                &rest,
                Some(17),
                18,
                0,
                observed_at,
            )],
        );
        record_read_commitment(&mut sources, &continuation);
        (prepared, account_id, sources, continuation)
    }

    fn frame_observation_replay_fixture() -> (
        Box<pe_execution_core::LiveOrderPreparedAudit>,
        AccountId,
        Vec<(AppendReceipt, RecordedEconomicSource)>,
        DecisionContinuationV3,
    ) {
        use crate::frame_admission::{
            FeedHistoryFrontier, FeedLatchBasis, FrameAdmissionInputs, FrameDecisionProof,
        };
        let (mut prepared, account, mut sources, mut continuation) =
            observation_replay_fixture_for(true);
        let at = OffsetDateTime::from_unix_timestamp(18).unwrap();
        let received = at + time::Duration::milliseconds(300);
        let admitted = at + time::Duration::milliseconds(400);
        let frame_receipt = fixture_receipt(5);
        let page_receipt = fixture_receipt(6);
        let commitment = fixture_receipt(7);
        let admission_receipt = fixture_receipt(8);
        sources.retain(|(receipt, _)| receipt.sequence.0 <= 5);
        let source = &mut sources
            .iter_mut()
            .find(|(receipt, _)| *receipt == frame_receipt)
            .unwrap()
            .1;
        source.received_at = ReceivedAt(received);
        source.observed_at = SourceTimestamp(at);
        let (occurrence, page) = activity_page_fixture(page_receipt, b"[]", Some(0), 18, 0, at);
        let payload = crate::bucket_commit::activity_read_commitment_payload_v2(
            continuation.facts.wallet,
            18,
            std::slice::from_ref(&occurrence),
            std::slice::from_ref(&page),
            &[],
        )
        .unwrap();
        sources.push((
            page_receipt,
            RecordedEconomicSource {
                payload: b"[]".to_vec(),
                observed_at: SourceTimestamp(source_time_from_millis(18_000).unwrap()),
                received_at: ReceivedAt(source_time_from_millis(18_000).unwrap()),
                source_id: crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned(),
                schema_version: 3,
                parser_version: 2,
                content_type: ContentType::Json,
            },
        ));
        sources.push((
            commitment,
            RecordedEconomicSource {
                payload,
                observed_at: SourceTimestamp(source_time_from_millis(18_000).unwrap()),
                received_at: ReceivedAt(source_time_from_millis(18_000).unwrap()),
                source_id: crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID.to_owned(),
                schema_version: 2,
                parser_version: 1,
                content_type: ContentType::Json,
            },
        ));
        let inputs = FrameAdmissionInputs {
            version: 1,
            frame_receipt,
            admitted_at: admitted,
            received_at: received,
            source_time: at,
            ledger_capture: crate::orchestrator_control::AdmissionLedgerCapture {
                wallet: continuation.facts.wallet,
                hash: crate::position_seeder::wallet_ledger_hash(
                    &pe_position_ledger::PositionLedger::new(),
                    continuation.facts.wallet,
                )
                .unwrap(),
                cursor: None,
                anchor_seq: None,
                coverage_generation: 0,
            },
            ledger_group_boundary: None,
            anchor_balances: Vec::new(),
            ledger_groups: Vec::new(),
            market_consumed: false,
            earlier_frames: Vec::new(),
            copy_eligible: true,
            history_complete: true,
            fenced: false,
            coverage: pe_paper_state::WalletCoverage {
                activity_cutoff_unix: None,
                coverage_generation: 0,
                reanchor_required: false,
                anchor_seq: None,
                anchored_at_unix: None,
            },
            frontier: FeedHistoryFrontier {
                version: 1,
                wallet: continuation.facts.wallet,
                fixed_end: 18,
                commitment,
                page_occurrences: vec![occurrence],
                pages: vec![page],
            },
            poll_round_stale_secs: 90,
            latch: FeedLatchBasis::default(),
            paper_prefix: None,
            identity: None,
        };
        sources.push((
            admission_receipt,
            RecordedEconomicSource {
                payload: crate::bucket_commit::canonical_json(
                    &crate::frame_admission::FrameAdmissionArtifact::from_inputs(&inputs).unwrap(),
                )
                .unwrap(),
                observed_at: SourceTimestamp(source_time_from_millis(18_400).unwrap()),
                received_at: ReceivedAt(source_time_from_millis(18_400).unwrap()),
                source_id: crate::frame_admission::FRAME_ADMISSION_SOURCE_ID.to_owned(),
                schema_version: 1,
                parser_version: 1,
                content_type: ContentType::Json,
            },
        ));
        continuation.facts.semantic_revision =
            crate::frame_admission::frame_revision(&inputs).unwrap();
        continuation.facts.paper_freshness_policy =
            Some(crate::bucket_commit::PaperFreshnessPolicy {
                activity_ws_enabled: true,
                copy_latency_budget_secs: 120,
            });
        continuation.facts.decision_inputs = serde_json::to_value(FrameDecisionProof {
            admission_receipt,
            inputs,
        })
        .unwrap();
        let mut wire = serde_json::to_value(&continuation).unwrap();
        wire["version"] = serde_json::json!(7);
        wire["source_authority"] = serde_json::json!("activity_frame");
        wire["observed_source_receipt"] = serde_json::to_value(frame_receipt).unwrap();
        wire["page_occurrences"] = serde_json::json!([]);
        wire.as_object_mut().unwrap().remove("read_commitment");
        continuation = serde_json::from_value(wire).unwrap();
        let signal = LeaderSignal {
            leader: TraderId(continuation.facts.wallet),
            venue: VenueId::polymarket(),
            market_id: continuation.facts.market_id.clone(),
            outcome_id: continuation.facts.outcome_id,
            action: continuation.facts.pre_bucket_action,
            leader_side: continuation.facts.side,
            leader_price: continuation.facts.price,
            leader_size: continuation.facts.share_amount,
            observed_at: at,
            received_at: received,
            reconstruction_quality: continuation.facts.reconstruction_quality,
            source_trade_id: continuation.facts.source_trade_id.clone(),
            action_confidence_ppm: continuation.facts.action_confidence_ppm,
        };
        prepared.identity.decision_hash = hash_json(&(
            "prediction-edge/live-decision/v1",
            &signal,
            account.as_str(),
            &prepared.identity.config_hash,
            &prepared.identity.quote_id,
            &prepared.identity.evidence_hashes,
        ))
        .unwrap();
        prepared.economic.observation = Some(ObservationEvidence {
            source_receipt: frame_receipt,
            complete_bound_receipt: frame_receipt,
            observed_unix_ms: 18_300,
            provenance: "activity_ws".to_owned(),
        });
        (prepared, account, sources, continuation)
    }

    #[test]
    fn frame_live_hash_and_economic_replay_preserve_distinct_receive_clock() {
        let (prepared, account, sources, continuation) = frame_observation_replay_fixture();
        let deadline = verified_copy_deadline_for_continuation(
            &continuation,
            account.as_str(),
            &prepared.identity,
            &mut |receipt| {
                let source = sources
                    .iter()
                    .find(|(known, _)| *known == receipt)
                    .map(|(_, source)| source)
                    .ok_or("fixture receipt missing")?;
                let received = source_time_from_millis(source.received_unix_ms().unwrap())
                    .map_err(|_| "fixture clock invalid")?;
                let observed = if source.source_id == crate::activity_ingest::ACTIVITY_WS_SOURCE_ID
                {
                    parse_activity_trade_observation(&source.payload)
                        .map_err(|_| "fixture frame invalid")?
                        .source_time
                        .0
                } else {
                    received
                };
                Ok::<_, &'static str>(CompleteActivityPage {
                    payload: source.payload.clone(),
                    observed_at: SourceTimestamp(observed),
                    received_at: ReceivedAt(received),
                    source_id: source.source_id.clone(),
                    schema_version: source.schema_version,
                    parser_version: source.parser_version,
                    content_type: source.content_type.clone(),
                })
            },
        )
        .unwrap();
        assert_eq!(
            deadline,
            Some(OffsetDateTime::from_unix_timestamp(138).unwrap())
        );
        replay_observation_fixture(&prepared, &account, &sources, &continuation).unwrap();
        let trade = continuation.incoming_trade().unwrap();
        assert_eq!(
            trade.received_at - trade.observed_at,
            time::Duration::milliseconds(300)
        );
    }

    #[test]
    fn frame_economic_replay_rejects_submillisecond_capture_clock_substitution() {
        let (mut prepared, _, mut sources, mut continuation) = frame_observation_replay_fixture();
        let mut proof: crate::frame_admission::FrameDecisionProof =
            serde_json::from_value(continuation.facts.decision_inputs.clone()).unwrap();
        let received = proof.inputs.source_time + time::Duration::nanoseconds(123_900_000);
        sources
            .iter_mut()
            .find(|(receipt, _)| *receipt == proof.inputs.frame_receipt)
            .unwrap()
            .1
            .received_at = ReceivedAt(received);
        proof.inputs.received_at = received;
        let refresh = |continuation: &mut DecisionContinuationV3,
                       sources: &mut Vec<(AppendReceipt, RecordedEconomicSource)>,
                       proof: &crate::frame_admission::FrameDecisionProof| {
            continuation.facts.semantic_revision =
                crate::frame_admission::frame_revision(&proof.inputs).unwrap();
            continuation.facts.decision_inputs = serde_json::to_value(proof).unwrap();
            sources
                .iter_mut()
                .find(|(receipt, _)| *receipt == proof.admission_receipt)
                .unwrap()
                .1
                .payload = crate::bucket_commit::canonical_json(
                &crate::frame_admission::FrameAdmissionArtifact::from_inputs(&proof.inputs)
                    .unwrap(),
            )
            .unwrap();
        };
        refresh(&mut continuation, &mut sources, &proof);
        prepared
            .economic
            .observation
            .as_mut()
            .unwrap()
            .observed_unix_ms = 18_123;
        let replay = |continuation: &DecisionContinuationV3,
                      sources: &[(AppendReceipt, RecordedEconomicSource)]| {
            replay_source_backed_economic(
                &prepared.economic,
                21_000,
                CollateralAmount::from_atomic(10_000_000),
                Some(continuation),
                |receipt| {
                    sources
                        .iter()
                        .find(|(known, _)| *known == receipt)
                        .map(|(_, source)| source.clone())
                        .ok_or_else(|| EconomicReplayError("fixture receipt missing".to_owned()))
                },
            )
        };
        replay(&continuation, &sources).unwrap();
        proof.inputs.received_at =
            proof.inputs.source_time + time::Duration::nanoseconds(123_100_000);
        refresh(&mut continuation, &mut sources, &proof);
        let error = replay(&continuation, &sources).err().unwrap();
        assert!(
            error
                .0
                .contains("frame facts differ from authenticated envelope"),
            "{error}"
        );
        let error = continuation
            .verify_activity_frame(&mut |receipt| {
                sources
                    .iter()
                    .find(|(known, _)| *known == receipt)
                    .map(|(_, source)| source.clone())
                    .ok_or("fixture receipt missing")
            })
            .err()
            .unwrap();
        assert!(
            error
                .to_string()
                .contains("frame facts differ from authenticated envelope")
        );
    }

    #[test]
    fn frame_economic_replay_rejects_substituted_authenticated_observation() {
        let (mut prepared, account, mut sources, continuation) = frame_observation_replay_fixture();
        replay_observation_fixture(&prepared, &account, &sources, &continuation).unwrap();
        let original = sources
            .iter()
            .find(|(receipt, _)| receipt.sequence.0 == 5)
            .unwrap()
            .1
            .clone();
        let mut substitute = original.clone();
        let mut payload: serde_json::Value = serde_json::from_slice(&substitute.payload).unwrap();
        payload["transactionHash"] = serde_json::json!("0xanother-positive-buy");
        substitute.payload = serde_json::to_vec(&payload).unwrap();
        let receipt = AppendReceipt {
            sequence: pe_core_types::EventSeq(9),
            this_hash: blake3::hash(&substitute.payload),
        };
        sources.push((receipt, substitute));
        let observation = prepared.economic.observation.as_mut().unwrap();
        observation.source_receipt = receipt;
        observation.complete_bound_receipt = receipt;
        let _recomputed_economic_hash = prepared.economic.core_hash().unwrap();
        let error = replay_observation_fixture(&prepared, &account, &sources, &continuation)
            .err()
            .unwrap();
        assert!(
            error
                .0
                .contains("economic observation receipts differ from the frozen frame"),
            "{error}"
        );
    }

    fn observation_continuation(
        prepared: &pe_execution_core::LiveOrderPreparedAudit,
        aggregate_payloads: &[&[u8]],
        pages: Vec<(
            PageOccurrence,
            pe_source_polymarket_public::ReconciliationPageEvidence,
        )>,
    ) -> DecisionContinuationV3 {
        observation_continuation_for(
            &prepared.identity,
            &prepared.economic,
            aggregate_payloads,
            pages,
        )
    }

    fn observation_continuation_for(
        identity: &LiveOrderIdentity,
        economic: &EconomicPrepared,
        aggregate_payloads: &[&[u8]],
        pages: Vec<(
            PageOccurrence,
            pe_source_polymarket_public::ReconciliationPageEvidence,
        )>,
    ) -> DecisionContinuationV3 {
        let projection = identity.fill_projection.as_deref().unwrap();
        let observation = economic.observation.as_ref().unwrap();
        let wallet = WalletAddress::from_hex(&projection.leader_wallet).unwrap();
        let at = OffsetDateTime::from_unix_timestamp(20).unwrap();
        let context = pe_source_polymarket_public::ActivityParseContext {
            source_id: SourceId(crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
            observed_at: SourceTimestamp(at),
            received_at: ReceivedAt(at),
            transport: pe_source_polymarket_public::ActivityTransport::Replay,
        };
        let mut rows = Vec::new();
        for payload in aggregate_payloads {
            rows.extend(
                pe_source_polymarket_public::parse_activity_response(payload, wallet, &context)
                    .unwrap()
                    .rows,
            );
        }
        let source_trade_id = SourceTradeId(projection.source_trade_id.clone().unwrap());
        let aggregate = pe_source_polymarket_public::aggregate_activity_rows(&rows)
            .unwrap()
            .into_iter()
            .find(|aggregate| aggregate.group_id.key() == &source_trade_id)
            .unwrap();
        produced_decision_continuation(identity, observation, aggregate, pages).unwrap()
    }

    fn read_commitment_source(
        continuation: &DecisionContinuationV3,
    ) -> (AppendReceipt, RecordedEconomicSource) {
        let pages = serde_json::from_value::<
            Vec<pe_source_polymarket_public::ReconciliationPageEvidence>,
        >(continuation.facts.decision_inputs["pages"].clone())
        .unwrap();
        let encode = if matches!(continuation.version(), 5..=7) {
            crate::bucket_commit::activity_read_commitment_payload
        } else {
            crate::bucket_commit::activity_read_commitment_payload_v1
        };
        let payload = encode(
            continuation.facts.wallet,
            continuation.facts.decision_inputs["fixed_end"]
                .as_i64()
                .unwrap(),
            continuation.page_occurrences(),
            &pages,
        )
        .unwrap();
        (
            continuation.read_commitment.unwrap(),
            RecordedEconomicSource {
                payload,
                observed_at: SourceTimestamp(
                    source_time_from_millis(
                        pages
                            .iter()
                            .map(|page| {
                                i64::try_from(page.received_at.0.unix_timestamp_nanos() / 1_000_000)
                                    .unwrap()
                            })
                            .max()
                            .unwrap(),
                    )
                    .unwrap(),
                ),
                received_at: ReceivedAt(
                    source_time_from_millis(
                        pages
                            .iter()
                            .map(|page| {
                                i64::try_from(page.received_at.0.unix_timestamp_nanos() / 1_000_000)
                                    .unwrap()
                            })
                            .max()
                            .unwrap(),
                    )
                    .unwrap(),
                ),
                source_id: crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID.to_owned(),
                schema_version: continuation.commitment_contract().unwrap().0,
                parser_version: crate::bucket_commit::ACTIVITY_READ_COMMITMENT_PARSER_VERSION,
                content_type: ContentType::Json,
            },
        )
    }

    fn record_read_commitment(
        sources: &mut Vec<(AppendReceipt, RecordedEconomicSource)>,
        continuation: &DecisionContinuationV3,
    ) {
        sources.retain(|(_, source)| {
            source.source_id != crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID
        });
        for (receipt, source) in sources.iter_mut() {
            if continuation
                .page_occurrences()
                .iter()
                .any(|page| page.receipt == *receipt)
            {
                source.schema_version = crate::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION;
            }
        }
        sources.push(read_commitment_source(continuation));
    }

    fn record_read_commitment_envelope(
        sources: &mut Vec<EventEnvelope>,
        continuation: &DecisionContinuationV3,
    ) {
        sources.retain(|source| {
            source.source_id.0 != crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID
        });
        for source in sources.iter_mut() {
            if continuation.page_occurrences().iter().any(|page| {
                page.receipt.sequence == source.seq && page.receipt.this_hash == source.this_hash
            }) {
                source.schema_version = crate::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION;
            }
        }
        let (receipt, source) = read_commitment_source(continuation);
        let at = source_time_from_millis(source.received_unix_ms().unwrap()).unwrap();
        let mut envelope = source_envelope(receipt, &source.source_id, source.payload, at);
        envelope.schema_version = source.schema_version;
        envelope.parser_version = source.parser_version;
        sources.push(envelope);
    }

    fn replay_observation_fixture(
        prepared: &pe_execution_core::LiveOrderPreparedAudit,
        account_id: &AccountId,
        sources: &[(AppendReceipt, RecordedEconomicSource)],
        continuation: &DecisionContinuationV3,
    ) -> Result<SourceBackedEconomicReplay, EconomicReplayError> {
        let economic = &prepared.economic;
        replay_source_backed_economic_with_live_binding(
            economic,
            economic.risk.evaluated_at_unix_ms,
            CollateralAmount::from_atomic(10_000_000),
            None,
            Some(LiveObservationBinding {
                account_id,
                identity: &prepared.identity,
                continuation,
                correction: None,
            }),
            |receipt| {
                sources
                    .iter()
                    .find(|(candidate, _)| *candidate == receipt)
                    .map(|(_, source)| source.clone())
                    .ok_or_else(|| EconomicReplayError("fixture receipt missing".to_owned()))
            },
        )
    }

    fn activity_page_fragment(
        template: &serde_json::Value,
        size: &str,
        price: &str,
        usdc_size: &str,
    ) -> Vec<u8> {
        let mut row = template.clone();
        let object = row.as_object_mut().unwrap();
        object.insert("size".to_owned(), serde_json::json!(size));
        object.insert("price".to_owned(), serde_json::json!(price));
        object.insert("usdcSize".to_owned(), serde_json::json!(usdc_size));
        serde_json::to_vec(&vec![row]).unwrap()
    }

    fn full_activity_page_with_fragment(
        template: &serde_json::Value,
        size: &str,
        price: &str,
        usdc_size: &str,
    ) -> Vec<u8> {
        let mut rows = serde_json::from_slice::<Vec<serde_json::Value>>(&activity_page_fragment(
            template, size, price, usdc_size,
        ))
        .unwrap();
        for index in 0..(pe_source_polymarket_public::RECONCILIATION_PAGE_LIMIT - 1) {
            let mut filler = template.clone();
            let object = filler.as_object_mut().unwrap();
            object.insert(
                "transactionHash".to_owned(),
                serde_json::json!(format!("0x{index:064x}")),
            );
            object.insert(
                "asset".to_owned(),
                serde_json::json!(format!("filler-{index}")),
            );
            object.insert("size".to_owned(), serde_json::json!("1.000000"));
            object.insert("price".to_owned(), serde_json::json!("0.50"));
            object.insert("usdcSize".to_owned(), serde_json::json!("0.500000"));
            rows.push(filler);
        }
        serde_json::to_vec(&rows).unwrap()
    }

    fn activity_page_fixture(
        receipt: AppendReceipt,
        payload: &[u8],
        start: Option<i64>,
        end: i64,
        offset: u32,
        received_at: OffsetDateTime,
    ) -> (
        PageOccurrence,
        pe_source_polymarket_public::ReconciliationPageEvidence,
    ) {
        let request_url =
            pe_source_polymarket_public::PolymarketEndpoint::UserPositionActivityPage {
                user: WalletAddress([0xaa; 20]).to_string(),
                end,
                start: start.map(|start| start.saturating_add(1)),
                offset,
            }
            .url("https://data-api.polymarket.com");
        let raw_hash = blake3::hash(payload).to_hex().to_string();
        let row_count = serde_json::from_slice::<Vec<serde_json::Value>>(payload)
            .unwrap()
            .len();
        (
            PageOccurrence {
                request_url: request_url.clone(),
                raw_hash: raw_hash.clone(),
                receipt,
            },
            pe_source_polymarket_public::ReconciliationPageEvidence {
                has_more: None,
                next_cursor: None,
                anomalies: Vec::new(),
                request_url,
                bounds: Some(pe_source_polymarket_public::ActivityRequestBounds { start, end }),
                partition: None,
                offset,
                row_count: u32::try_from(row_count).unwrap(),
                canonical_page_hash: pe_source_polymarket_public::canonical_page_hash(payload)
                    .unwrap(),
                raw_page_hash: raw_hash,
                received_at: ReceivedAt(received_at),
                schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
            },
        )
    }

    struct SaturatedActivityGraphFixture {
        pages: Vec<(
            PageOccurrence,
            pe_source_polymarket_public::ReconciliationPageEvidence,
        )>,
        payloads: Vec<(AppendReceipt, Vec<u8>)>,
        websocket_payload: Vec<u8>,
        selected_payload: Vec<u8>,
        complete_bound_receipt: AppendReceipt,
        selected_source_time: OffsetDateTime,
    }

    fn saturated_activity_graph_fixture(
        template: &serde_json::Value,
        first_sequence: u64,
        received_at: OffsetDateTime,
        selected_on_old_leaf: bool,
    ) -> SaturatedActivityGraphFixture {
        let row = |timestamp: i64,
                   transaction_hash: String,
                   asset: String,
                   size: &str,
                   price: &str,
                   usdc_size: &str| {
            let mut row = template.clone();
            let object = row.as_object_mut().unwrap();
            object.insert("timestamp".to_owned(), serde_json::json!(timestamp));
            object.insert(
                "transactionHash".to_owned(),
                serde_json::json!(transaction_hash),
            );
            object.insert("asset".to_owned(), serde_json::json!(asset));
            object.insert("size".to_owned(), serde_json::json!(size));
            object.insert("price".to_owned(), serde_json::json!(price));
            object.insert("usdcSize".to_owned(), serde_json::json!(usdc_size));
            row
        };
        let selected_transaction = template["transactionHash"].as_str().unwrap().to_owned();
        let selected_asset = template["asset"].as_str().unwrap().to_owned();
        let selected_source_time = if selected_on_old_leaf { 10 } else { 51 };
        let selected_rows = if selected_on_old_leaf {
            vec![row(
                10,
                selected_transaction.clone(),
                selected_asset.clone(),
                "10.000000",
                "0.52",
                "5.200000",
            )]
        } else {
            vec![
                row(
                    51,
                    selected_transaction.clone(),
                    selected_asset.clone(),
                    "4.000000",
                    "0.40",
                    "1.600000",
                ),
                row(
                    51,
                    selected_transaction.clone(),
                    selected_asset.clone(),
                    "6.000000",
                    "0.60",
                    "3.600000",
                ),
            ]
        };
        let selected_payload = serde_json::to_vec(&selected_rows).unwrap();
        let upper_rows = if selected_on_old_leaf {
            (0..2_u32)
                .map(|index| {
                    row(
                        51,
                        format!("0xupper{index:058}"),
                        format!("upper-{index}"),
                        "1.000000",
                        "0.50",
                        "0.500000",
                    )
                })
                .collect::<Vec<_>>()
        } else {
            selected_rows.clone()
        };
        let boundary_rows = (0..5_499_u32)
            .map(|index| {
                row(
                    50,
                    format!("0x{index:064x}"),
                    format!("boundary-{index}"),
                    "1.000000",
                    "0.50",
                    "0.500000",
                )
            })
            .collect::<Vec<_>>();
        let old_rows = if selected_on_old_leaf {
            selected_rows
        } else {
            vec![row(
                10,
                format!("0x{}", "77".repeat(32)),
                "old".to_owned(),
                "1.000000",
                "0.50",
                "0.500000",
            )]
        };
        let parent_rows = upper_rows
            .iter()
            .chain(boundary_rows.iter().take(5_498))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(parent_rows.len(), 5_500);

        let mut pages = Vec::new();
        let mut payloads = Vec::new();
        let mut sequence = first_sequence;
        let mut append_segment = |start: Option<i64>, end: i64, rows: &[serde_json::Value]| {
            for (page_index, chunk) in rows
                .chunks(
                    usize::try_from(pe_source_polymarket_public::RECONCILIATION_PAGE_LIMIT)
                        .unwrap(),
                )
                .enumerate()
            {
                let offset = u32::try_from(page_index).unwrap()
                    * pe_source_polymarket_public::RECONCILIATION_PAGE_LIMIT;
                let payload = serde_json::to_vec(chunk).unwrap();
                let receipt = fixture_receipt(sequence);
                sequence += 1;
                pages.push(activity_page_fixture(
                    receipt,
                    &payload,
                    start,
                    end,
                    offset,
                    received_at,
                ));
                payloads.push((receipt, payload));
            }
        };
        append_segment(None, 100, &parent_rows);
        append_segment(None, 49, &old_rows);
        append_segment(Some(49), 50, &boundary_rows);
        append_segment(Some(50), 100, &upper_rows);
        let complete_bound_receipt = pages.last().unwrap().0.receipt;

        let mut websocket = if selected_on_old_leaf {
            old_rows[0].clone()
        } else {
            upper_rows[0].clone()
        };
        let websocket_object = websocket.as_object_mut().unwrap();
        websocket_object.remove("type");
        websocket_object.remove("usdcSize");
        websocket_object.remove("isCombo");
        SaturatedActivityGraphFixture {
            pages,
            payloads,
            websocket_payload: serde_json::to_vec(&websocket).unwrap(),
            selected_payload,
            complete_bound_receipt,
            selected_source_time: OffsetDateTime::from_unix_timestamp(selected_source_time)
                .unwrap(),
        }
    }

    fn saturated_observation_replay_fixture(
        websocket_assisted: bool,
        selected_on_old_leaf: bool,
    ) -> (
        Box<pe_execution_core::LiveOrderPreparedAudit>,
        AccountId,
        Vec<(AppendReceipt, RecordedEconomicSource)>,
        DecisionContinuationV3,
    ) {
        let (mut prepared, account_id, mut sources, _) = observation_replay_fixture();
        let old_observation = prepared.economic.observation.as_ref().unwrap().clone();
        let original_rest = sources
            .iter()
            .find(|(receipt, _)| *receipt == old_observation.complete_bound_receipt)
            .map(|(_, source)| source.payload.clone())
            .unwrap();
        let template = serde_json::from_slice::<Vec<serde_json::Value>>(&original_rest)
            .unwrap()
            .remove(0);
        sources.retain(|(receipt, _)| {
            *receipt != old_observation.source_receipt
                && *receipt != old_observation.complete_bound_receipt
        });
        let graph = saturated_activity_graph_fixture(
            &template,
            220,
            OffsetDateTime::from_unix_timestamp(20).unwrap(),
            selected_on_old_leaf,
        );
        let websocket_receipt = fixture_receipt(219);
        if websocket_assisted {
            sources.push((
                websocket_receipt,
                RecordedEconomicSource {
                    payload: graph.websocket_payload.clone(),
                    observed_at: SourceTimestamp(source_time_from_millis(19_000).unwrap()),
                    received_at: ReceivedAt(source_time_from_millis(19_000).unwrap()),
                    source_id: crate::activity_ingest::ACTIVITY_WS_SOURCE_ID.to_owned(),
                    schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                    parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                    content_type: ContentType::Json,
                },
            ));
        }
        sources.extend(graph.payloads.iter().map(|(receipt, payload)| {
            (
                *receipt,
                RecordedEconomicSource {
                    payload: payload.clone(),
                    observed_at: SourceTimestamp(source_time_from_millis(20_000).unwrap()),
                    received_at: ReceivedAt(source_time_from_millis(20_000).unwrap()),
                    source_id: crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned(),
                    schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                    parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                    content_type: ContentType::Json,
                },
            )
        }));
        prepared.economic.observation = Some(ObservationEvidence {
            source_receipt: if websocket_assisted {
                websocket_receipt
            } else {
                graph.complete_bound_receipt
            },
            complete_bound_receipt: graph.complete_bound_receipt,
            observed_unix_ms: if websocket_assisted { 19_000 } else { 20_000 },
            provenance: if websocket_assisted {
                "activity_ws".to_owned()
            } else {
                "rest_poll".to_owned()
            },
        });
        bind_reconciled_activity_decision(
            &mut prepared,
            &account_id,
            graph.selected_source_time,
            Price(dec!(0.52)),
            ShareAmount::from_whole(10).unwrap(),
        );
        let continuation =
            observation_continuation(&prepared, &[graph.selected_payload.as_slice()], graph.pages);
        record_read_commitment(&mut sources, &continuation);
        (prepared, account_id, sources, continuation)
    }

    fn bind_reconciled_activity_decision(
        prepared: &mut pe_execution_core::LiveOrderPreparedAudit,
        account_id: &AccountId,
        source_time: OffsetDateTime,
        price: Price,
        shares: ShareAmount,
    ) {
        prepared.identity.decision_hash = reconciled_activity_decision_hash(
            &prepared.identity,
            account_id,
            source_time,
            price,
            shares,
        );
    }

    fn reconciled_activity_decision_hash(
        identity: &LiveOrderIdentity,
        account_id: &AccountId,
        source_time: OffsetDateTime,
        price: Price,
        shares: ShareAmount,
    ) -> String {
        let projection = identity.fill_projection.as_deref().unwrap();
        let source_trade_id = SourceTradeId(projection.source_trade_id.clone().unwrap());
        let signal = LeaderSignal {
            leader: TraderId(WalletAddress::from_hex(&projection.leader_wallet).unwrap()),
            venue: VenueId::polymarket(),
            market_id: MarketId(VenueMarketId(projection.market_id.clone())),
            outcome_id: OutcomeId(u16::try_from(projection.outcome_id).unwrap()),
            action: LeaderAction::Entry,
            leader_side: Side::Buy,
            leader_price: price,
            leader_size: shares,
            observed_at: source_time,
            received_at: source_time,
            reconstruction_quality: ReconstructionQuality::new(100).unwrap(),
            source_trade_id,
            action_confidence_ppm: ProbabilityPpm(1_000_000),
        };
        hash_json(&(
            "prediction-edge/live-decision/v1",
            &signal,
            account_id.as_str(),
            &identity.config_hash,
            &identity.quote_id,
            &identity.evidence_hashes,
        ))
        .unwrap()
    }

    fn multipage_observation_replay_fixture(
        websocket_assisted: bool,
        split_group: bool,
    ) -> (
        Box<pe_execution_core::LiveOrderPreparedAudit>,
        AccountId,
        Vec<(AppendReceipt, RecordedEconomicSource)>,
        DecisionContinuationV3,
    ) {
        let (mut prepared, account_id, mut sources, _) = observation_replay_fixture();
        let original_bound = prepared
            .economic
            .observation
            .as_ref()
            .unwrap()
            .complete_bound_receipt;
        let original_page = sources
            .iter()
            .find(|(receipt, _)| *receipt == original_bound)
            .map(|(_, source)| source.payload.clone())
            .unwrap();
        let template = serde_json::from_slice::<Vec<serde_json::Value>>(&original_page)
            .unwrap()
            .remove(0);
        sources.retain(|(receipt, _)| *receipt != original_bound);

        let (first_payload, final_payload) = if split_group {
            (
                full_activity_page_with_fragment(&template, "4.000000", "0.40", "1.600000"),
                activity_page_fragment(&template, "6.000000", "0.60", "3.600000"),
            )
        } else {
            (
                full_activity_page_with_fragment(&template, "10.000000", "0.52", "5.200000"),
                serde_json::to_vec(&Vec::<serde_json::Value>::new()).unwrap(),
            )
        };
        let first_receipt = original_bound;
        let final_receipt = fixture_receipt(original_bound.sequence.0 + 1);
        let page_source = |payload, received_unix_ms| RecordedEconomicSource {
            payload,
            observed_at: SourceTimestamp(source_time_from_millis(received_unix_ms).unwrap()),
            received_at: ReceivedAt(source_time_from_millis(received_unix_ms).unwrap()),
            source_id: crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned(),
            schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
            parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
            content_type: ContentType::Json,
        };
        sources.extend([
            (first_receipt, page_source(first_payload.clone(), 20_000)),
            (final_receipt, page_source(final_payload.clone(), 21_000)),
        ]);

        let source_time = OffsetDateTime::from_unix_timestamp(18).unwrap();
        bind_reconciled_activity_decision(
            &mut prepared,
            &account_id,
            source_time,
            Price(dec!(0.52)),
            ShareAmount::from_whole(10).unwrap(),
        );
        let selected_receipt = if websocket_assisted {
            prepared
                .economic
                .observation
                .as_ref()
                .unwrap()
                .source_receipt
        } else {
            final_receipt
        };
        prepared.economic.observation = Some(ObservationEvidence {
            source_receipt: selected_receipt,
            complete_bound_receipt: final_receipt,
            observed_unix_ms: if websocket_assisted { 19_000 } else { 21_000 },
            provenance: if websocket_assisted {
                "activity_ws".to_owned()
            } else {
                "rest_poll".to_owned()
            },
        });
        let continuation = observation_continuation(
            &prepared,
            &[first_payload.as_slice(), final_payload.as_slice()],
            vec![
                activity_page_fixture(
                    first_receipt,
                    &first_payload,
                    Some(17),
                    18,
                    0,
                    OffsetDateTime::from_unix_timestamp(20).unwrap(),
                ),
                activity_page_fixture(
                    final_receipt,
                    &final_payload,
                    Some(17),
                    18,
                    pe_source_polymarket_public::RECONCILIATION_PAGE_LIMIT,
                    OffsetDateTime::from_unix_timestamp(21).unwrap(),
                ),
            ],
        );
        record_read_commitment(&mut sources, &continuation);
        (prepared, account_id, sources, continuation)
    }

    /// PASS: authentic terminal-child collapse and coherent origin substitution fail against the unchanged V4 commitment with a live binding; the original read passes.
    /// FAIL: strict live replay accepts a mutable continuation that redefines its committed read.
    #[test]
    fn strict_live_economic_rejects_read_commitment_substitution() {
        for version in [4, 5, 6, 7] {
            let (prepared, account_id, mut sources, mut continuation) =
                saturated_observation_replay_fixture(false, false);
            let old_sources = sources.clone();
            if version >= 5 {
                let mut facts = continuation.facts.clone();
                facts.paper_freshness_policy = Some(crate::bucket_commit::PaperFreshnessPolicy {
                    activity_ws_enabled: false,
                    copy_latency_budget_secs: 2,
                });
                continuation = DecisionContinuationV3::new(
                    facts,
                    continuation.observed_source_receipt,
                    continuation.page_occurrences.clone(),
                    continuation
                        .read_commitment
                        .map(crate::bucket_commit::ActivityReadCommitmentReceipt::BindingsV2),
                );
                if version == 6 {
                    let mut encoded = serde_json::to_value(&continuation).unwrap();
                    encoded["version"] = serde_json::json!(6);
                    continuation = serde_json::from_value(encoded).unwrap();
                } else if version == 7 {
                    continuation = continuation.current_paper();
                }
                let replacement = read_commitment_source(&continuation);
                *sources
                    .iter_mut()
                    .find(|(receipt, _)| Some(*receipt) == continuation.read_commitment)
                    .unwrap() = replacement;
                assert!(
                    replay_observation_fixture(&prepared, &account_id, &old_sources, &continuation)
                        .is_err()
                );
            }
            replay_observation_fixture(&prepared, &account_id, &sources, &continuation).unwrap();
            let mut collapsed = continuation.clone();
            let leaf = collapsed.page_occurrences.last().unwrap().clone();
            let evidence = collapsed.facts.decision_inputs["pages"]
                .as_array()
                .unwrap()
                .iter()
                .find(|page| page["request_url"] == leaf.request_url)
                .unwrap()
                .clone();
            collapsed.page_occurrences = vec![leaf];
            collapsed.facts.decision_inputs["pages"] = serde_json::json!([evidence]);
            let mut substituted = continuation.clone();
            for occurrence in &mut substituted.page_occurrences {
                occurrence.request_url = occurrence
                    .request_url
                    .replace("https://data-api.polymarket.com", "https://other.example");
            }
            for evidence in substituted.facts.decision_inputs["pages"]
                .as_array_mut()
                .unwrap()
            {
                evidence["request_url"] = serde_json::json!(
                    evidence["request_url"]
                        .as_str()
                        .unwrap()
                        .replace("https://data-api.polymarket.com", "https://other.example")
                );
            }
            for changed in [collapsed, substituted] {
                let error = replay_observation_fixture(&prepared, &account_id, &sources, &changed)
                    .err()
                    .unwrap();
                assert!(error.to_string().contains("commitment differs"), "{error}");
            }
        }
    }

    /// PASS: only a verified v5 observation binding explains a changed stream source second;
    /// missing bindings and legacy commitments preserve exact time equality.
    #[test]
    fn strict_live_economic_verifies_current_stream_time_binding() {
        use crate::bucket_commit::{
            ActivityReadCommitmentReceipt, ObservationBinding, PaperFreshnessPolicy,
        };
        let (prepared, account_id, mut sources, legacy) = observation_replay_fixture();
        let receipt = legacy.observed_source_receipt.unwrap();
        let stream = sources
            .iter_mut()
            .find(|(candidate, _)| *candidate == receipt)
            .unwrap();
        let mut payload: serde_json::Value = serde_json::from_slice(&stream.1.payload).unwrap();
        payload["timestamp"] = serde_json::json!(17);
        stream.1.payload = serde_json::to_vec(&payload).unwrap();
        assert!(replay_observation_fixture(&prepared, &account_id, &sources, &legacy).is_err());
        let mut facts = legacy.facts.clone();
        facts.paper_freshness_policy = Some(PaperFreshnessPolicy {
            activity_ws_enabled: true,
            copy_latency_budget_secs: 2,
        });
        let current = DecisionContinuationV3::new(
            facts,
            Some(receipt),
            legacy.page_occurrences.clone(),
            legacy
                .read_commitment
                .map(ActivityReadCommitmentReceipt::BindingsV2),
        );
        let replacement = read_commitment_source(&current);
        *sources
            .iter_mut()
            .find(|(receipt, _)| Some(*receipt) == current.read_commitment)
            .unwrap() = replacement;
        assert!(replay_observation_fixture(&prepared, &account_id, &sources, &current).is_err());
        let pages = serde_json::from_value::<
            Vec<pe_source_polymarket_public::ReconciliationPageEvidence>,
        >(current.facts.decision_inputs["pages"].clone())
        .unwrap();
        let binding = ObservationBinding {
            counterpart_basis_receipt: None,
            frame_admission_receipt: None,
            stream_group_id: current.facts.source_trade_id.clone(),
            stream_receipt: receipt,
            history_group_id: current.facts.source_trade_id.clone(),
            semantic_revision: current.facts.semantic_revision.clone(),
            page_raw_hash: current.page_occurrences[0].raw_hash.clone(),
            page_occurrence_index: 0,
            identity_provenance: None,
            identity_receipt: None,
        };
        let payload = crate::bucket_commit::activity_read_commitment_payload_v2(
            current.facts.wallet,
            current.facts.decision_inputs["fixed_end"].as_i64().unwrap(),
            &current.page_occurrences,
            &pages,
            &[binding],
        )
        .unwrap();
        sources
            .iter_mut()
            .find(|(receipt, _)| Some(*receipt) == current.read_commitment)
            .unwrap()
            .1
            .payload = payload;
        replay_observation_fixture(&prepared, &account_id, &sources, &current).unwrap();
        let current_seven = current.current_paper();
        assert_eq!(current_seven.version(), 7);
        let bound_clock = current_seven
            .verify_stream_binding(
                &current_seven.facts.source_trade_id,
                receipt,
                &mut |candidate| {
                    let source = sources
                        .iter()
                        .find(|(known, _)| *known == candidate)
                        .map(|(_, source)| source)
                        .ok_or("missing source receipt")?;
                    let received_at = source_time_from_millis(source.received_unix_ms().unwrap())
                        .map_err(|_| "invalid receipt clock")?;
                    Ok::<_, &'static str>(crate::bucket_commit::CompleteActivityPage {
                        payload: source.payload.clone(),
                        observed_at: SourceTimestamp(received_at),
                        received_at: ReceivedAt(received_at),
                        source_id: source.source_id.clone(),
                        schema_version: source.schema_version,
                        parser_version: source.parser_version,
                        content_type: source.content_type.clone(),
                    })
                },
            )
            .unwrap();
        assert_eq!(bound_clock.0.unix_timestamp(), 17);
        let dir = tempdir().unwrap();
        let journal_path = dir.path().join("version-six-live.journal");
        let journal = LiveJournal::open(&journal_path).unwrap();
        let journal_at = OffsetDateTime::from_unix_timestamp(20).unwrap();
        append_approved_admission(&journal, &account_id, &prepared, journal_at);
        journal
            .append(
                account_id.clone(),
                journal_at,
                LiveJournalPayload::OrderPrepared(prepared.into()),
            )
            .unwrap();
        let events = replay_account(&journal_path, &account_id).unwrap();
        let LiveJournalPayload::OrderPrepared(replayed) = &events[1].payload else {
            panic!("version-six fixture lost its live Prepared record");
        };
        replay_observation_fixture(replayed, &account_id, &sources, &current_seven)
            .unwrap()
            .recompose(
                &replayed.economic,
                replayed.economic.risk.clone(),
                replayed.identity.config_hash.clone(),
            )
            .unwrap();
    }

    /// PASS: actual synchronized replacement receipts and rehashed binding preimages reach the
    /// economic replay owner; every semantic mutation fails and the authentic control recomposes.
    #[test]
    fn strict_live_economic_rejects_each_binding_mutation() {
        use crate::bucket_commit::{
            ActivityReadCommitmentReceipt, ObservationBinding, PaperFreshnessPolicy,
        };
        for (change, expected) in [
            ("valid", ""),
            (
                "bindings",
                "websocket correction has no verified observation binding",
            ),
            ("revision", "binding target revision differs"),
            ("group", "binding stream group differs from its receipt"),
            (
                "stream_receipt",
                "binding stream has the wrong source contract",
            ),
            ("occurrence", "binding target page occurrence differs"),
            ("metadata", "binding metadata provenance differs"),
            ("digest", "commitment differs from its frozen proof"),
            ("schema", "economic commitment source contract differs"),
            ("parser", "economic commitment source contract differs"),
            ("version", "commitment differs from its frozen proof"),
            ("read_proof", "binding commitment read proof is absent"),
        ] {
            let (mut prepared, account_id, mut sources, legacy) = observation_replay_fixture();
            let old_stream = legacy.observed_source_receipt.unwrap();
            let stream = sources
                .iter_mut()
                .find(|(receipt, _)| *receipt == old_stream)
                .unwrap();
            let mut payload: serde_json::Value = serde_json::from_slice(&stream.1.payload).unwrap();
            payload["timestamp"] = serde_json::json!(17);
            stream.1.payload = serde_json::to_vec(&payload).unwrap();
            sources.retain(|(receipt, _)| Some(*receipt) != legacy.read_commitment);
            sources.sort_by_key(|(receipt, _)| receipt.sequence);
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("economic-bindings.log");
            let mut writer = pe_event_log::Writer::open(&path).unwrap();
            let mut mapped = HashMap::new();
            for (old, source) in &mut sources {
                let at = source_time_from_millis(source.received_unix_ms().unwrap()).unwrap();
                let receipt = writer
                    .append_synced(pe_event_log::EnvelopeIn {
                        source_id: SourceId(source.source_id.clone()),
                        schema_version: source.schema_version,
                        parser_version: source.parser_version,
                        observed_at: SourceTimestamp(at),
                        received_at: ReceivedAt(at),
                        content_type: source.content_type.clone(),
                        payload: source.payload.clone(),
                    })
                    .unwrap();
                mapped.insert(old.sequence, receipt);
                *old = receipt;
            }
            let remap = |receipt: AppendReceipt| mapped[&receipt.sequence];
            let economic = &mut prepared.economic;
            economic.admission.receipts.gamma = remap(economic.admission.receipts.gamma);
            economic.admission.receipts.clob_long = remap(economic.admission.receipts.clob_long);
            economic.admission.receipts.clob_compact =
                remap(economic.admission.receipts.clob_compact);
            economic.book_receipt = remap(economic.book_receipt);
            let observation = economic.observation.as_mut().unwrap();
            observation.source_receipt = remap(observation.source_receipt);
            observation.complete_bound_receipt = remap(observation.complete_bound_receipt);
            let stream_receipt = remap(old_stream);
            let mut facts = legacy.facts.clone();
            facts.paper_freshness_policy = Some(PaperFreshnessPolicy {
                activity_ws_enabled: true,
                copy_latency_budget_secs: 2,
            });
            let mut occurrences = legacy.page_occurrences.clone();
            for page in &mut occurrences {
                page.receipt = remap(page.receipt);
            }
            let pages = serde_json::from_value::<
                Vec<pe_source_polymarket_public::ReconciliationPageEvidence>,
            >(facts.decision_inputs["pages"].clone())
            .unwrap();
            let gamma = sources
                .iter()
                .find(|(receipt, _)| *receipt == economic.admission.receipts.gamma)
                .unwrap();
            let metadata_receipt = gamma.0;
            let mut bindings = vec![ObservationBinding {
                counterpart_basis_receipt: None,
                frame_admission_receipt: None,
                stream_group_id: facts.source_trade_id.clone(),
                stream_receipt,
                history_group_id: facts.source_trade_id.clone(),
                semantic_revision: facts.semantic_revision.clone(),
                page_raw_hash: occurrences[0].raw_hash.clone(),
                page_occurrence_index: 0,
                identity_provenance: Some(crate::asset_identity::IdentityProvenance {
                    asset: economic.market.token_id.clone(),
                    source_log_sequence: metadata_receipt.sequence.0,
                    canonical_page_hash: pe_source_polymarket_public::canonical_page_hash(
                        &gamma.1.payload,
                    )
                    .unwrap(),
                }),
                identity_receipt: Some(metadata_receipt),
            }];
            match change {
                "bindings" => bindings.clear(),
                "revision" => bindings[0].semantic_revision = "changed".to_owned(),
                "group" => bindings[0].stream_group_id = SourceTradeId("g2:changed".to_owned()),
                "stream_receipt" => bindings[0].stream_receipt = occurrences[0].receipt,
                "occurrence" => bindings[0].page_occurrence_index = 99,
                "metadata" => {
                    bindings[0]
                        .identity_provenance
                        .as_mut()
                        .unwrap()
                        .source_log_sequence = 99
                }
                _ => {}
            }
            let mut value: serde_json::Value = serde_json::from_slice(
                &crate::bucket_commit::activity_read_commitment_payload_v2(
                    facts.wallet,
                    facts.decision_inputs["fixed_end"].as_i64().unwrap(),
                    &occurrences,
                    &pages,
                    &bindings,
                )
                .unwrap(),
            )
            .unwrap();
            match change {
                "digest" => value["digest"] = serde_json::json!("00".repeat(32)),
                "version" => value["version"] = serde_json::json!(1),
                "read_proof" => {
                    value.as_object_mut().unwrap().remove("read_proof");
                }
                _ => {}
            }
            let at = source_time_from_millis(20_000).unwrap();
            let commitment = writer
                .append_synced(pe_event_log::EnvelopeIn {
                    source_id: SourceId(
                        crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID.to_owned(),
                    ),
                    schema_version: if change == "schema" { 1 } else { 2 },
                    parser_version: if change == "parser" { 2 } else { 1 },
                    observed_at: SourceTimestamp(at),
                    received_at: ReceivedAt(at),
                    content_type: ContentType::Json,
                    payload: serde_json::to_vec(&value).unwrap(),
                })
                .unwrap();
            drop(writer);
            let continuation = DecisionContinuationV3::new(
                facts,
                Some(stream_receipt),
                occurrences,
                Some(ActivityReadCommitmentReceipt::BindingsV2(commitment)),
            );
            let index = crate::risk_inputs::SourceReceiptIndex::replay(&path).unwrap();
            let source = index.source_envelope(commitment).unwrap();
            sources.push((
                commitment,
                RecordedEconomicSource {
                    payload: source.payload,
                    source_id: source.source_id.0,
                    schema_version: source.schema_version,
                    parser_version: source.parser_version,
                    content_type: source.content_type.clone(),
                    observed_at: source.observed_at,
                    received_at: source.received_at,
                },
            ));
            for (receipt, source) in &sources {
                assert_eq!(
                    index.source_envelope(*receipt).unwrap().payload,
                    source.payload
                );
            }
            let current = continuation.clone().current_paper();
            for continuation in [&continuation, &current] {
                let result =
                    replay_observation_fixture(&prepared, &account_id, &sources, continuation);
                if change == "valid" {
                    result
                        .unwrap()
                        .recompose(
                            &prepared.economic,
                            prepared.economic.risk.clone(),
                            prepared.identity.config_hash.clone(),
                        )
                        .unwrap();
                } else {
                    let error = result.err().unwrap().to_string();
                    assert!(
                        error.contains(expected),
                        "version {} {change}: {error}",
                        continuation.version()
                    );
                }
            }
        }
    }

    /// PASS: strict live replay loads an engine-recorded A/0-to-B/1 correction from paper state
    /// and accepts B/1; the uncorrected A/0 control passes. Changed frozen, stamped, or verified
    /// identities and uncorrected B/1 all fail.
    /// FAIL: a valid correction/control fails, or any mismatched identity replays successfully.
    #[test]
    fn strict_live_economic_honors_recorded_identity_correction() {
        use crate::bucket_commit::{BucketCommitEngine, BucketDecisionContext, IdentityOverride};
        use pe_core_types::MarketOutcomeId;
        use pe_position_ledger::{AppliedEffect, LedgerEffect, LedgerMutation, PositionLedger};

        for case in [
            "corrected",
            "frozen stamped",
            "wrong stamped",
            "wrong verified",
            "uncorrected",
            "uncorrected verified",
        ] {
            let (mut prepared, account_id, mut sources, raw) = observation_replay_fixture();
            let corrected = !case.starts_with("uncorrected");
            let stamped = MarketOutcomeId::new(raw.facts.market_id.clone(), OutcomeId(0));
            assert_eq!(raw.facts.outcome_id, stamped.outcome());
            let verified = MarketOutcomeId::new(
                MarketId(VenueMarketId(format!("0x{}", "88".repeat(32)))),
                OutcomeId(1),
            );
            let other = MarketOutcomeId::new(
                MarketId(VenueMarketId(format!("0x{}", "99".repeat(32)))),
                OutcomeId(0),
            );
            let source_trade_id = raw.facts.source_trade_id.clone();
            let wallet = raw.facts.wallet;
            let source_epoch = raw.facts.source_epoch;
            let rest = &sources
                .iter()
                .find(|(receipt, _)| Some(*receipt) == raw.complete_bound())
                .unwrap()
                .1;
            assert_eq!(
                rest.schema_version,
                crate::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION
            );
            let at = source_time_from_millis(rest.received_unix_ms().unwrap()).unwrap();
            let aggregate = pe_source_polymarket_public::parse_activity_response(
                &rest.payload,
                wallet,
                &pe_source_polymarket_public::ActivityParseContext {
                    source_id: SourceId(rest.source_id.clone()),
                    observed_at: SourceTimestamp(at),
                    received_at: ReceivedAt(at),
                    transport: pe_source_polymarket_public::ActivityTransport::Replay,
                },
            )
            .unwrap()
            .aggregates()
            .unwrap()
            .remove(0);
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("paper.db");
            let state = Arc::new(PaperStateDb::open(&path).unwrap());
            let cutoff = source_epoch - 1;
            state.set_cursor(&wallet, cutoff).unwrap();
            state
                .install_anchors(&[pe_paper_state::AnchorInstallRecord {
                    repaired_history: Vec::new(),
                    expected_fence: None,
                    history_status: None,
                    wallet,
                    balances: Vec::new(),
                    activity_cutoff_unix: cutoff,
                    anchored_at_unix: cutoff,
                    ledger_hash_after: "empty".to_owned(),
                    positions_proof_hash: "empty".to_owned(),
                    activity_bounds_json: "[]".to_owned(),
                    source_log_generation: "identity-correction-fixture".to_owned(),
                    proof_json: "{}".to_owned(),
                    recorded_at_unix: cutoff,
                }])
                .unwrap();
            let context = BucketDecisionContext {
                verified_read: None,
                applied_configuration: raw.facts.applied_configuration.clone(),
                decision_inputs_json: raw.facts.decision_inputs.to_string(),
                page_occurrences: raw.page_occurrences().to_vec(),
                observed_source_receipts: HashMap::from([(
                    source_trade_id.clone(),
                    raw.observed_source_receipt.unwrap(),
                )]),
                read_commitment: raw
                    .read_commitment
                    .map(crate::bucket_commit::ActivityReadCommitmentReceipt::LegacyV1),
                reconstruction_quality: raw.facts.reconstruction_quality,
                signal_config: pe_copy_signal_engine::SignalConfig::default(),
                copy_eligible: true,
                bracket_commit: false,
                recorded_at_unix: source_epoch,
                observation_provenance: HashMap::from([(
                    source_trade_id.clone(),
                    raw.facts.provenance,
                )]),
                no_copy_dispositions: HashMap::new(),
                scope_tokens: HashMap::new(),
                identity_overrides: if corrected {
                    HashMap::from([(
                        source_trade_id.clone(),
                        IdentityOverride {
                            verified: verified.clone(),
                            evidence_hash: "metadata-proof".to_owned(),
                        },
                    )])
                } else {
                    HashMap::new()
                },
                identity_unresolved: HashSet::new(),
                restamp_twins: Default::default(),
                history_status: Some(pe_paper_state::WalletHistoryStatusRecord {
                    wallet,
                    complete: true,
                    proof_json: serde_json::json!({"fixture": "complete"}).to_string(),
                    updated_at_unix: source_epoch,
                }),
            };
            let result = BucketCommitEngine::load(Arc::clone(&state), PositionLedger::new())
                .unwrap()
                .commit(vec![aggregate.clone()], &context, raw.facts.frozen_basis)
                .unwrap();
            assert_eq!(result.pending, vec![source_trade_id.clone()], "{case}");
            let referenced = HashSet::from([source_trade_id.clone()]);
            let produced = live_observation_page_index(&state, &referenced).unwrap();
            let (continuation, correction) = &produced[&source_trade_id];
            assert_eq!(continuation.version(), 4);
            assert_eq!(continuation.read_commitment, raw.read_commitment);
            assert_eq!(
                correction.as_ref(),
                corrected.then_some(&pe_position_ledger::IdentityCorrection {
                    stamped: stamped.clone(),
                    verified: verified.clone(),
                    evidence_hash: "metadata-proof".to_owned(),
                })
            );
            let mut continuation = continuation.clone();
            match case {
                "frozen stamped" => {
                    continuation.facts.market_id = stamped.market().clone();
                    continuation.facts.outcome_id = stamped.outcome();
                }
                "uncorrected verified" => {
                    continuation.facts.market_id = verified.market().clone();
                    continuation.facts.outcome_id = verified.outcome();
                }
                _ => {}
            }
            let mut applied = AppliedEffect::from_document(
                &state
                    .activity_group_state(&source_trade_id)
                    .unwrap()
                    .unwrap()
                    .proof_json,
            )
            .unwrap();
            match case {
                "wrong stamped" => {
                    let LedgerEffect::Corrected { correction, .. } = &mut applied.effect else {
                        panic!("producer must record the identity correction");
                    };
                    correction.stamped = other;
                }
                "wrong verified" => {
                    applied.effect = LedgerMutation::from_activity(&aggregate)
                        .unwrap()
                        .with_verified_identity(other, "metadata-proof".to_owned())
                        .effect;
                }
                _ => {}
            }
            // Mutations remain valid documents; the consumer must reject the broken binding.
            let proof_json = applied.to_document().unwrap();
            assert_eq!(AppliedEffect::from_document(&proof_json).unwrap(), applied);
            let connection = rusqlite::Connection::open(&path).unwrap();
            assert_eq!(
                connection
                    .execute(
                        "UPDATE activity_groups SET proof_json = ?1 WHERE source_trade_id = ?2",
                        rusqlite::params![proof_json, source_trade_id.0],
                    )
                    .unwrap(),
                1
            );
            assert_eq!(connection.execute(
                "UPDATE decision_pending SET frozen_inputs_json = ?1 WHERE source_trade_id = ?2",
                rusqlite::params![serde_json::to_string(&continuation).unwrap(), source_trade_id.0],
            ).unwrap(), 1);

            if corrected || case == "uncorrected verified" {
                let condition = PolymarketConditionId(verified.market().to_string());
                let economic = &mut prepared.economic;
                economic.market.market_id = condition.0.clone();
                economic.market.condition_id = condition.clone();
                economic.market.outcome_index = 1;
                economic.admission.market.condition_id = condition.clone();
                economic
                    .admission
                    .market
                    .ordered_outcome_token_ids
                    .swap(0, 1);
                economic.admission.settlement.condition_id = condition.clone();
                let projection = prepared.identity.fill_projection.as_deref_mut().unwrap();
                projection.market_id = condition.0.clone();
                projection.outcome_id = 1;

                // The raw asset remains token 123, now verified as outcome 1 of market B.
                let [gamma, long, compact, book] = economic_source_payloads(&condition.0);
                let mut gamma: serde_json::Value = serde_json::from_slice(&gamma).unwrap();
                gamma[0]["clobTokenIds"] = serde_json::json!("[\"124\",\"123\"]");
                let mut long: serde_json::Value = serde_json::from_slice(&long).unwrap();
                long["tokens"][0]["token_id"] = serde_json::json!("124");
                long["tokens"][1]["token_id"] = serde_json::json!("123");
                let mut compact: serde_json::Value = serde_json::from_slice(&compact).unwrap();
                compact["t"][0]["t"] = serde_json::json!("124");
                compact["t"][1]["t"] = serde_json::json!("123");
                let long = serde_json::to_vec(&long).unwrap();
                economic.admission.settlement.raw_evidence_hash =
                    blake3::hash(&long).to_hex().to_string();
                for (receipt, payload) in [
                    (
                        economic.admission.receipts.gamma,
                        serde_json::to_vec(&gamma).unwrap(),
                    ),
                    (economic.admission.receipts.clob_long, long),
                    (
                        economic.admission.receipts.clob_compact,
                        serde_json::to_vec(&compact).unwrap(),
                    ),
                    (economic.book_receipt, book),
                ] {
                    sources
                        .iter_mut()
                        .find(|(candidate, _)| *candidate == receipt)
                        .unwrap()
                        .1
                        .payload = payload;
                }
                bind_reconciled_activity_decision(
                    &mut prepared,
                    &account_id,
                    aggregate.source_time.0,
                    raw.facts.price,
                    raw.facts.share_amount,
                );
            }
            let index = live_observation_page_index(&state, &referenced).unwrap();
            let (continuation, correction) = &index[&source_trade_id];
            let economic = &prepared.economic;
            let replay = replay_source_backed_economic_with_live_binding(
                economic,
                economic.risk.evaluated_at_unix_ms,
                CollateralAmount::from_atomic(10_000_000),
                None,
                Some(LiveObservationBinding {
                    account_id: &account_id,
                    identity: &prepared.identity,
                    continuation,
                    correction: correction.as_ref(),
                }),
                |receipt| {
                    sources
                        .iter()
                        .find(|(candidate, _)| *candidate == receipt)
                        .map(|(_, source)| source.clone())
                        .ok_or_else(|| EconomicReplayError("fixture receipt missing".to_owned()))
                },
            );
            if matches!(case, "corrected" | "uncorrected") {
                replay
                    .unwrap()
                    .recompose(
                        economic,
                        economic.risk.clone(),
                        prepared.identity.config_hash.clone(),
                    )
                    .unwrap();
            } else {
                let error = replay.err().unwrap();
                let expected = if case == "frozen stamped" {
                    "economic observation trade identity differs from the live admission"
                } else {
                    "decision continuation differs from its raw activity aggregate"
                };
                assert!(error.to_string().contains(expected), "{case}: {error}");
            }
        }
    }

    /// PASS: strict economic replay resolves both observation receipts, their ordered receive
    /// clocks, source contracts, and websocket provenance before accepting the economic record.
    /// FAIL: either the websocket or REST observation provenance cannot replay from valid inputs.
    #[test]
    fn strict_live_economic_validates_observation_receipts() {
        let (prepared, account_id, sources, continuation) = observation_replay_fixture();
        replay_observation_fixture(&prepared, &account_id, &sources, &continuation).unwrap();

        let (rest_poll, rest_account_id, rest_sources, rest_continuation) =
            observation_replay_fixture_for(false);
        assert_eq!(rest_account_id, account_id);
        replay_observation_fixture(&rest_poll, &account_id, &rest_sources, &rest_continuation)
            .unwrap();
    }

    /// PASS: post-Baseline strict live replay reconstructs both REST-only and websocket-assisted
    /// decisions from all offset-0/offset-500 pages, whether the group is split across them or is
    /// present only on the non-final page; each reconstruction matches the recorded decision hash.
    /// FAIL: replay uses only the complete-bound page or requires that page to contain the trade.
    #[test]
    fn strict_live_economic_reconstructs_complete_multipage_activity_reads() {
        for websocket_assisted in [false, true] {
            for split_group in [false, true] {
                let (prepared, account_id, sources, continuation) =
                    multipage_observation_replay_fixture(websocket_assisted, split_group);
                replay_observation_fixture(&prepared, &account_id, &sources, &continuation)
                    .unwrap();
            }
        }
    }

    /// PASS: REST-only and websocket-assisted strict replay parse the retained saturated parent
    /// pages as evidence but aggregate only its complete child leaves, reconstructing the selected
    /// second-51 legs as exactly 10 shares at 0.52 and matching the recorded decision hash.
    /// FAIL: parent and child rows are concatenated into 20 shares or either provenance is rejected.
    #[test]
    fn strict_live_economic_excludes_saturated_parent_rows() {
        for websocket_assisted in [false, true] {
            let (prepared, account_id, sources, continuation) =
                saturated_observation_replay_fixture(websocket_assisted, false);
            replay_observation_fixture(&prepared, &account_id, &sources, &continuation).unwrap();
        }
    }

    /// PASS: strict replay finds and hashes a selected group that exists only in the old, non-final
    /// leaf of a saturated split graph rather than requiring the greatest-receipt leaf to contain it.
    /// FAIL: replay validates only the final leaf or includes saturated-parent production rows.
    #[test]
    fn strict_live_economic_reconstructs_selected_group_from_non_final_leaf() {
        let (prepared, account_id, sources, continuation) =
            saturated_observation_replay_fixture(false, true);
        replay_observation_fixture(&prepared, &account_id, &sources, &continuation).unwrap();
    }

    /// PASS: the post-Baseline live-risk verifier accepts both REST-only and websocket-assisted
    /// admissions after rebuilding a split offset-0/offset-500 group from its durable V3 page
    /// occurrences and matching the resulting decision hash.
    /// FAIL: the production strict-recovery path still validates only the final activity page.
    #[test]
    fn strict_live_economic_reconstructs_post_baseline_multipage_admissions() {
        for websocket_assisted in [false, true] {
            for split_group in [false, true] {
                let (_dir, account_id, events, mut sources, paper_frames, mut admission) =
                    reconstructed_live_risk_fixture();
                let observation = admission.economic.observation.as_ref().unwrap().clone();
                let first_receipt = observation.complete_bound_receipt;
                let original_page = sources
                    .iter()
                    .find(|source| {
                        source.seq == first_receipt.sequence
                            && source.this_hash == first_receipt.this_hash
                    })
                    .map(|source| source.payload.clone())
                    .unwrap();
                let template = serde_json::from_slice::<Vec<serde_json::Value>>(&original_page)
                    .unwrap()
                    .remove(0);
                let (first_payload, final_payload) = if split_group {
                    (
                        full_activity_page_with_fragment(&template, "4.000000", "0.40", "1.600000"),
                        activity_page_fragment(&template, "6.000000", "0.60", "3.600000"),
                    )
                } else {
                    (
                        full_activity_page_with_fragment(
                            &template,
                            "10.000000",
                            "0.52",
                            "5.200000",
                        ),
                        serde_json::to_vec(&Vec::<serde_json::Value>::new()).unwrap(),
                    )
                };
                let first = sources
                    .iter_mut()
                    .find(|source| {
                        source.seq == first_receipt.sequence
                            && source.this_hash == first_receipt.this_hash
                    })
                    .unwrap();
                first.payload = first_payload.clone();
                first.raw_payload_hash = blake3::hash(&first_payload);

                let final_receipt = fixture_receipt(first_receipt.sequence.0 + 1);
                let received_at = OffsetDateTime::from_unix_timestamp(20).unwrap();
                let mut final_page = source_envelope(
                    final_receipt,
                    crate::trade_poller::ACTIVITY_POLL_SOURCE_ID,
                    final_payload.clone(),
                    received_at,
                );
                final_page.schema_version = pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION;
                final_page.parser_version = pe_source_polymarket_public::ACTIVITY_PARSER_VERSION;
                sources.push(final_page);
                if !websocket_assisted {
                    sources.retain(|source| {
                        source.source_id.0 != crate::activity_ingest::ACTIVITY_WS_SOURCE_ID
                    });
                }

                let selected_receipt = if websocket_assisted {
                    observation.source_receipt
                } else {
                    final_receipt
                };
                admission.economic.observation = Some(ObservationEvidence {
                    source_receipt: selected_receipt,
                    complete_bound_receipt: final_receipt,
                    observed_unix_ms: 20_000,
                    provenance: if websocket_assisted {
                        "activity_ws".to_owned()
                    } else {
                        "rest_poll".to_owned()
                    },
                });
                admission.identity.decision_hash = reconciled_activity_decision_hash(
                    &admission.identity,
                    &account_id,
                    received_at,
                    Price(dec!(0.52)),
                    ShareAmount::from_whole(10).unwrap(),
                );
                let continuation = observation_continuation_for(
                    &admission.identity,
                    &admission.economic,
                    &[first_payload.as_slice(), final_payload.as_slice()],
                    vec![
                        activity_page_fixture(
                            first_receipt,
                            &first_payload,
                            Some(19),
                            20,
                            0,
                            received_at,
                        ),
                        activity_page_fixture(
                            final_receipt,
                            &final_payload,
                            Some(19),
                            20,
                            pe_source_polymarket_public::RECONCILIATION_PAGE_LIMIT,
                            received_at,
                        ),
                    ],
                );
                record_read_commitment_envelope(&mut sources, &continuation);
                let source_trade_id = continuation.facts.source_trade_id.clone();
                let observation_pages = HashMap::from([(source_trade_id, (continuation, None))]);

                verify_replayed_live_risk_with_index(
                    &account_id,
                    &events,
                    &admission,
                    LiveReplayEvidence {
                        source_envelopes: &sources,
                        source_receipts: None,
                        paper_frames: &paper_frames,
                        observation_pages: &observation_pages,
                    },
                )
                .unwrap();
            }
        }
    }

    /// PASS: the post-Baseline strict recovery verifier accepts REST-only and websocket-assisted
    /// admissions whose V3 evidence is an inclusive-API saturated parent plus complete children;
    /// the selected 4@0.40 and 6@0.60 legs reconstruct as 10@0.52 and match the recorded hash.
    /// FAIL: strict recovery concatenates the saturated parent or cannot replay either provenance.
    #[test]
    fn strict_live_economic_reconstructs_post_baseline_saturated_admissions() {
        for websocket_assisted in [false, true] {
            let (_dir, account_id, events, mut sources, paper_frames, mut admission) =
                reconstructed_live_risk_fixture();
            let old_observation = admission.economic.observation.as_ref().unwrap().clone();
            let original_page = sources
                .iter()
                .find(|source| {
                    source.seq == old_observation.complete_bound_receipt.sequence
                        && source.this_hash == old_observation.complete_bound_receipt.this_hash
                })
                .map(|source| source.payload.clone())
                .unwrap();
            let template = serde_json::from_slice::<Vec<serde_json::Value>>(&original_page)
                .unwrap()
                .remove(0);
            sources.retain(|source| {
                source.seq != old_observation.source_receipt.sequence
                    && source.seq != old_observation.complete_bound_receipt.sequence
            });
            let received_at = OffsetDateTime::from_unix_timestamp(20).unwrap();
            let graph = saturated_activity_graph_fixture(&template, 220, received_at, false);
            let websocket_receipt = fixture_receipt(219);
            if websocket_assisted {
                let mut source = source_envelope(
                    websocket_receipt,
                    crate::activity_ingest::ACTIVITY_WS_SOURCE_ID,
                    graph.websocket_payload.clone(),
                    received_at,
                );
                source.schema_version = pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION;
                source.parser_version = pe_source_polymarket_public::ACTIVITY_PARSER_VERSION;
                sources.push(source);
            }
            for (receipt, payload) in &graph.payloads {
                let mut source = source_envelope(
                    *receipt,
                    crate::trade_poller::ACTIVITY_POLL_SOURCE_ID,
                    payload.clone(),
                    received_at,
                );
                source.schema_version = pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION;
                source.parser_version = pe_source_polymarket_public::ACTIVITY_PARSER_VERSION;
                sources.push(source);
            }
            admission.economic.observation = Some(ObservationEvidence {
                source_receipt: if websocket_assisted {
                    websocket_receipt
                } else {
                    graph.complete_bound_receipt
                },
                complete_bound_receipt: graph.complete_bound_receipt,
                observed_unix_ms: 20_000,
                provenance: if websocket_assisted {
                    "activity_ws".to_owned()
                } else {
                    "rest_poll".to_owned()
                },
            });
            admission.identity.decision_hash = reconciled_activity_decision_hash(
                &admission.identity,
                &account_id,
                graph.selected_source_time,
                Price(dec!(0.52)),
                ShareAmount::from_whole(10).unwrap(),
            );
            let continuation = observation_continuation_for(
                &admission.identity,
                &admission.economic,
                &[graph.selected_payload.as_slice()],
                graph.pages,
            );
            record_read_commitment_envelope(&mut sources, &continuation);
            let source_trade_id = continuation.facts.source_trade_id.clone();
            let observation_pages = HashMap::from([(source_trade_id, (continuation, None))]);

            verify_replayed_live_risk_with_index(
                &account_id,
                &events,
                &admission,
                LiveReplayEvidence {
                    source_envelopes: &sources,
                    source_receipts: None,
                    paper_frames: &paper_frames,
                    observation_pages: &observation_pages,
                },
            )
            .unwrap();
        }
    }

    /// PASS: two byte-identical retained page occurrences both contribute to strict replay, so the
    /// reconstructed quantity and decision hash preserve occurrence multiplicity.
    /// FAIL: replay deduplicates identical page bytes and reconstructs only half the trade.
    #[test]
    fn strict_live_economic_preserves_repeated_page_multiplicity() {
        let (mut prepared, account_id, mut sources, continuation) =
            multipage_observation_replay_fixture(true, false);
        let first_receipt = continuation.page_occurrences()[0].receipt;
        let second_receipt = continuation.page_occurrences()[1].receipt;
        let template = sources
            .iter()
            .find(|(receipt, _)| *receipt == first_receipt)
            .map(|(_, source)| {
                serde_json::from_slice::<Vec<serde_json::Value>>(&source.payload)
                    .unwrap()
                    .remove(0)
            })
            .unwrap();
        let repeated = full_activity_page_with_fragment(&template, "5.000000", "0.52", "2.600000");
        for receipt in [first_receipt, second_receipt] {
            sources
                .iter_mut()
                .find(|(candidate, _)| *candidate == receipt)
                .unwrap()
                .1
                .payload = repeated.clone();
        }
        let terminal_receipt = fixture_receipt(second_receipt.sequence.0 + 1);
        let terminal_payload = serde_json::to_vec(&Vec::<serde_json::Value>::new()).unwrap();
        sources.push((
            terminal_receipt,
            RecordedEconomicSource {
                payload: terminal_payload.clone(),
                observed_at: SourceTimestamp(source_time_from_millis(22_000).unwrap()),
                received_at: ReceivedAt(source_time_from_millis(22_000).unwrap()),
                source_id: crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned(),
                schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                content_type: ContentType::Json,
            },
        ));
        prepared
            .economic
            .observation
            .as_mut()
            .unwrap()
            .complete_bound_receipt = terminal_receipt;
        bind_reconciled_activity_decision(
            &mut prepared,
            &account_id,
            OffsetDateTime::from_unix_timestamp(18).unwrap(),
            Price(dec!(0.52)),
            ShareAmount::from_whole(10).unwrap(),
        );
        let continuation = observation_continuation(
            &prepared,
            &[
                repeated.as_slice(),
                repeated.as_slice(),
                terminal_payload.as_slice(),
            ],
            vec![
                activity_page_fixture(
                    first_receipt,
                    &repeated,
                    Some(17),
                    18,
                    0,
                    OffsetDateTime::from_unix_timestamp(20).unwrap(),
                ),
                activity_page_fixture(
                    second_receipt,
                    &repeated,
                    Some(17),
                    18,
                    pe_source_polymarket_public::RECONCILIATION_PAGE_LIMIT,
                    OffsetDateTime::from_unix_timestamp(21).unwrap(),
                ),
                activity_page_fixture(
                    terminal_receipt,
                    &terminal_payload,
                    Some(17),
                    18,
                    pe_source_polymarket_public::RECONCILIATION_PAGE_LIMIT * 2,
                    OffsetDateTime::from_unix_timestamp(22).unwrap(),
                ),
            ],
        );

        record_read_commitment(&mut sources, &continuation);
        replay_observation_fixture(&prepared, &account_id, &sources, &continuation).unwrap();
    }

    /// PASS: strict replay fails closed when any retained page is absent or substituted, when only
    /// a page-local partial group is offered, and when the declared completeness bound is not the
    /// greatest retained page receipt.
    /// FAIL: incomplete or differently bound page evidence reproduces an authentic admission.
    #[test]
    fn strict_live_economic_rejects_incomplete_or_substituted_multipage_reads() {
        let (prepared, account_id, sources, continuation) =
            multipage_observation_replay_fixture(true, true);
        let first_receipt = continuation.page_occurrences()[0].receipt;

        let missing = sources
            .iter()
            .filter(|(receipt, _)| *receipt != first_receipt)
            .cloned()
            .collect::<Vec<_>>();
        assert!(
            replay_observation_fixture(&prepared, &account_id, &missing, &continuation).is_err()
        );

        let mut substituted = sources.clone();
        substituted
            .iter_mut()
            .find(|(receipt, _)| *receipt == first_receipt)
            .unwrap()
            .1
            .payload = serde_json::to_vec(&Vec::<serde_json::Value>::new()).unwrap();
        assert!(
            replay_observation_fixture(&prepared, &account_id, &substituted, &continuation,)
                .is_err()
        );

        let mut page_local = continuation.clone();
        page_local.page_occurrences.remove(0);
        assert!(replay_observation_fixture(&prepared, &account_id, &sources, &page_local).is_err());

        let mut wrong_bound_prepared = prepared.clone();
        wrong_bound_prepared
            .economic
            .observation
            .as_mut()
            .unwrap()
            .complete_bound_receipt = first_receipt;
        let wrong_bound = continuation.clone();
        assert!(
            replay_observation_fixture(&wrong_bound_prepared, &account_id, &sources, &wrong_bound,)
                .is_err()
        );
    }

    /// PASS: removing either observation receipt, changing its source contract or provenance,
    /// or changing the copied observation clock causes strict replay to fail closed.
    /// FAIL: any missing, future, or tampered observation evidence remains replayable.
    #[test]
    fn strict_live_economic_rejects_absent_or_tampered_observation_receipts() {
        let (prepared, account_id, sources, continuation) = observation_replay_fixture();
        let observation = prepared.economic.observation.as_ref().unwrap();
        for missing_receipt in [
            observation.source_receipt,
            observation.complete_bound_receipt,
        ] {
            let missing = sources
                .iter()
                .filter(|(receipt, _)| *receipt != missing_receipt)
                .cloned()
                .collect::<Vec<_>>();
            assert!(
                replay_observation_fixture(&prepared, &account_id, &missing, &continuation)
                    .is_err()
            );
        }

        let mut wrong_contract = sources.clone();
        wrong_contract
            .iter_mut()
            .find(|(receipt, _)| *receipt == observation.complete_bound_receipt)
            .unwrap()
            .1
            .source_id = crate::activity_ingest::ACTIVITY_WS_SOURCE_ID.to_owned();
        assert!(
            replay_observation_fixture(&prepared, &account_id, &wrong_contract, &continuation)
                .is_err()
        );

        let mut wrong_provenance = prepared.clone();
        wrong_provenance
            .economic
            .observation
            .as_mut()
            .unwrap()
            .provenance = "rest_poll".to_owned();
        assert!(
            replay_observation_fixture(&wrong_provenance, &account_id, &sources, &continuation)
                .is_err()
        );

        let mut wrong_clock = prepared.clone();
        wrong_clock
            .economic
            .observation
            .as_mut()
            .unwrap()
            .observed_unix_ms += 1;
        assert!(
            replay_observation_fixture(&wrong_clock, &account_id, &sources, &continuation).is_err()
        );

        for future_receipt in [
            observation.source_receipt,
            observation.complete_bound_receipt,
        ] {
            let mut future_source = sources.clone();
            future_source
                .iter_mut()
                .find(|(receipt, _)| *receipt == future_receipt)
                .unwrap()
                .1
                .received_at = ReceivedAt(
                source_time_from_millis(prepared.economic.risk.evaluated_at_unix_ms + 1).unwrap(),
            );
            assert!(
                replay_observation_fixture(&prepared, &account_id, &future_source, &continuation,)
                    .is_err()
            );
        }

        let mut missing = prepared.clone();
        missing.economic.observation = None;
        assert!(
            replay_observation_fixture(&missing, &account_id, &sources, &continuation).is_err()
        );
    }

    /// PASS: current live replay rejects malformed websocket evidence and websocket payloads that
    /// identify a different wallet or trade, even when the referenced receipt metadata is valid.
    /// FAIL: any selected payload that cannot reproduce the recorded trade remains replayable.
    #[test]
    fn strict_live_economic_rejects_malformed_or_different_selected_trade() {
        let (prepared, account_id, sources, continuation) = observation_replay_fixture();
        let selected = prepared
            .economic
            .observation
            .as_ref()
            .unwrap()
            .source_receipt;
        for payload in [
            br#"{"malformed":true}"#.to_vec(),
            serde_json::to_vec(&serde_json::json!({
                "proxyWallet": "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "timestamp": 18,
                "conditionId": prepared.economic.market.condition_id.0,
                "asset": prepared.economic.market.token_id.0,
                "side": "BUY",
                "size": "10.000000",
                "price": "0.80",
                "transactionHash": format!("0x{}", "55".repeat(32)),
                "outcomeIndex": 0,
                "outcome": "Yes"
            }))
            .unwrap(),
            activity_payload_pair(
                &prepared.economic,
                OffsetDateTime::from_unix_timestamp(18).unwrap(),
                WalletAddress([0xaa; 20]),
                &format!("0x{}", "66".repeat(32)),
            )
            .0,
        ] {
            let mut changed = sources.clone();
            changed
                .iter_mut()
                .find(|(receipt, _)| *receipt == selected)
                .unwrap()
                .1
                .payload = payload;
            assert!(
                replay_observation_fixture(&prepared, &account_id, &changed, &continuation)
                    .is_err()
            );
        }
    }

    /// PASS: current live replay rejects a syntactically valid complete REST page that is
    /// unrelated to the selected websocket trade.
    /// FAIL: receipt metadata alone allows an unrelated REST page to satisfy the binding.
    #[test]
    fn strict_live_economic_rejects_unrelated_rest_page() {
        let (prepared, account_id, mut sources, continuation) = observation_replay_fixture();
        let bound = prepared
            .economic
            .observation
            .as_ref()
            .unwrap()
            .complete_bound_receipt;
        let unrelated = activity_payload_pair(
            &prepared.economic,
            OffsetDateTime::from_unix_timestamp(18).unwrap(),
            WalletAddress([0xaa; 20]),
            &format!("0x{}", "66".repeat(32)),
        )
        .1;
        sources
            .iter_mut()
            .find(|(receipt, _)| *receipt == bound)
            .unwrap()
            .1
            .payload = unrelated;
        assert!(
            replay_observation_fixture(&prepared, &account_id, &sources, &continuation).is_err()
        );
    }

    /// PASS: changing only the REST trade's exact quantity, price, or source clock leaves its
    /// group identity intact but breaks the recorded live decision binding.
    /// FAIL: strict replay accepts different economic signal inputs under the same trade id.
    #[test]
    fn strict_live_economic_binds_trade_quantity_price_and_source_clock() {
        let (prepared, account_id, sources, continuation) = observation_replay_fixture();
        let bound = prepared
            .economic
            .observation
            .as_ref()
            .unwrap()
            .complete_bound_receipt;
        for (field, value) in [
            ("size", serde_json::json!("9.000000")),
            ("price", serde_json::json!("0.70")),
            ("timestamp", serde_json::json!(17)),
        ] {
            let mut changed = sources.clone();
            let source = &mut changed
                .iter_mut()
                .find(|(receipt, _)| *receipt == bound)
                .unwrap()
                .1;
            let mut payload: serde_json::Value = serde_json::from_slice(&source.payload).unwrap();
            payload.as_array_mut().unwrap()[0]
                .as_object_mut()
                .unwrap()
                .insert(field.to_owned(), value);
            source.payload = serde_json::to_vec(&payload).unwrap();
            assert!(
                replay_observation_fixture(&prepared, &account_id, &changed, &continuation)
                    .is_err(),
                "{field}"
            );
        }
    }

    /// PASS: an untampered producer-owned continuation verifies, while changing its frozen
    /// quality/confidence, price, quantity, epoch, transaction hash, semantic revision fails closed. The quality case retains a decision hash produced at quality 100,
    /// proving that a different hash-compatible quality cannot authorize the tampered facts.
    /// FAIL: strict replay searches alternative qualities or trusts raw aggregate facts in place
    /// of the immutable continuation.
    #[test]
    fn strict_live_economic_binds_every_frozen_decision_fact() {
        let (prepared, account_id, sources, continuation) = observation_replay_fixture();
        replay_observation_fixture(&prepared, &account_id, &sources, &continuation).unwrap();

        let rejects = |label: &str, changed: &DecisionContinuationV3| {
            assert!(
                replay_observation_fixture(&prepared, &account_id, &sources, changed).is_err(),
                "{label}"
            );
        };

        let mut changed = continuation.clone();
        changed.facts.reconstruction_quality = ReconstructionQuality::new(99).unwrap();
        changed.facts.action_confidence_ppm = ProbabilityPpm(990_000);
        rejects("quality and confidence", &changed);

        let mut changed = continuation.clone();
        changed.facts.action_confidence_ppm = ProbabilityPpm(999_999);
        rejects("confidence", &changed);

        let mut changed = continuation.clone();
        changed.facts.price = Price(dec!(0.79));
        rejects("price", &changed);

        let mut changed = continuation.clone();
        changed.facts.share_amount = ShareAmount::from_whole(9).unwrap();
        rejects("quantity", &changed);

        let mut changed = continuation.clone();
        changed.facts.source_epoch -= 1;
        rejects("source epoch", &changed);

        let mut changed = continuation.clone();
        changed.facts.transaction_hash = format!("0x{}", "66".repeat(32));
        rejects("transaction hash", &changed);

        let mut changed = continuation.clone();
        changed.facts.semantic_revision = "0".repeat(64);
        rejects("semantic revision", &changed);
    }

    /// PASS: payloads that conflict with the copied admission or ladder fail even when presented
    /// under the journal's referenced receipt identity.
    /// FAIL: a conflicting payload under the referenced receipt identity is accepted.
    #[test]
    fn strict_live_economic_rejects_payload_conflicts() {
        let (_dir, account_id, events, sources, paper_frames, admission) =
            reconstructed_live_risk_fixture();
        for receipt in [
            admission.economic.admission.receipts.gamma,
            admission.economic.admission.receipts.clob_long,
            admission.economic.admission.receipts.clob_compact,
            admission.economic.book_receipt,
        ] {
            let mut conflicting = sources.clone();
            let envelope = conflicting
                .iter_mut()
                .find(|source| {
                    source.seq == receipt.sequence && source.this_hash == receipt.this_hash
                })
                .unwrap();
            envelope.payload = br#"{"conflicting":true}"#.to_vec();
            assert!(matches!(
                verify_replayed_live_risk(
                    &account_id,
                    &events,
                    &admission,
                    &conflicting,
                    &paper_frames,
                ),
                Err(ProjectionReducerError::InvalidRiskEvidence)
            ));
        }
    }

    /// PASS: a journal that copies internally consistent zero-fee fields from a nonzero compact
    /// fee source is rejected by source-derived reserve, debit, risk, and canonical recomposition.
    /// FAIL: the zero-fee copy is accepted, or the source-derived reserve/debit/risk agrees with
    /// it.
    #[test]
    fn strict_live_economic_rejects_zero_copied_fee_for_nonzero_source_fee() {
        let (_dir, account_id, events, sources, paper_frames, mut admission) =
            reconstructed_live_risk_fixture();
        admission.economic.admission.fee_schedule = pe_venue_polymarket::CompactFeeSchedule::Zero;
        admission.economic.fee = FeeAudit {
            schedule: pe_venue_polymarket::CompactFeeSchedule::Zero,
            expected_fee: CollateralAmount::ZERO,
            reserve: CollateralAmount::ZERO,
        };
        admission.economic.sizing.all_in_price = Price(dec!(0.8));
        admission.economic.balance.worst_case_debit = admission.economic.sizing.principal;
        admission.economic.risk.snapshot.proposed_trade_bps = BasisPoints(2_500);
        admission.economic.risk.decision =
            match pe_risk_engine::evaluate_risk(&admission.economic.risk.snapshot) {
                pe_risk_engine::RiskDecision::Approved => RiskDecisionAudit::Approved,
                pe_risk_engine::RiskDecision::Blocked(reason) => {
                    RiskDecisionAudit::Blocked { reason }
                }
            };

        assert!(matches!(
            verify_replayed_live_risk(&account_id, &events, &admission, &sources, &paper_frames,),
            Err(ProjectionReducerError::InvalidRiskEvidence)
        ));
    }

    /// PASS: strict replay treats each recorded in-domain per-trade cap as an input, reconstructs
    /// its derived decision, and fails closed before reconstruction for an out-of-domain cap.
    #[test]
    fn strict_live_risk_replays_recorded_cap_domain() {
        let (_dir, account_id, events, sources, paper_frames, admission) =
            reconstructed_live_risk_fixture();

        for cap in [
            pe_strategy_winner_follow::PerTradeCap::Bps(5_000).resolve_bps(TradingMode::LiveTiny),
            pe_strategy_winner_follow::PerTradeCap::Unlimited.resolve_bps(TradingMode::LiveTiny),
        ] {
            let mut recorded = admission.clone();
            recorded.economic.risk.snapshot.per_trade_cap_bps = cap;
            recorded.economic.risk.decision =
                match pe_risk_engine::evaluate_risk(&recorded.economic.risk.snapshot) {
                    pe_risk_engine::RiskDecision::Approved => RiskDecisionAudit::Approved,
                    pe_risk_engine::RiskDecision::Blocked(reason) => {
                        RiskDecisionAudit::Blocked { reason }
                    }
                };
            verify_replayed_live_risk(&account_id, &events, &recorded, &sources, &paper_frames)
                .unwrap();
        }

        for cap in [0, 10_001] {
            let mut invalid = admission.clone();
            invalid.economic.risk.snapshot.per_trade_cap_bps = cap;
            invalid.economic.risk.decision =
                match pe_risk_engine::evaluate_risk(&invalid.economic.risk.snapshot) {
                    pe_risk_engine::RiskDecision::Approved => RiskDecisionAudit::Approved,
                    pe_risk_engine::RiskDecision::Blocked(reason) => {
                        RiskDecisionAudit::Blocked { reason }
                    }
                };
            assert!(matches!(
                verify_replayed_live_risk(&account_id, &events, &invalid, &sources, &paper_frames,),
                Err(ProjectionReducerError::InvalidRiskEvidence)
            ));
        }
    }

    #[test]
    fn strict_live_risk_rebuilds_recorded_kill_only_policy() {
        let (_dir, account, events, sources, frames, mut admission) =
            reconstructed_live_risk_fixture();
        admission.economic.risk.snapshot.drawdown_policy = pe_risk_engine::DrawdownPolicy::KillOnly;
        admission.economic.risk.decision =
            match pe_risk_engine::evaluate_risk(&admission.economic.risk.snapshot) {
                pe_risk_engine::RiskDecision::Approved => RiskDecisionAudit::Approved,
                pe_risk_engine::RiskDecision::Blocked(reason) => {
                    RiskDecisionAudit::Blocked { reason }
                }
            };
        verify_replayed_live_risk(&account, &events, &admission, &sources, &frames).unwrap();
        admission.economic.risk.snapshot.absolute_pnl_bps.0 -= 1;
        assert!(matches!(
            verify_replayed_live_risk(&account, &events, &admission, &sources, &frames),
            Err(ProjectionReducerError::InvalidRiskEvidence)
        ));
    }

    /// PASS: a frame made durable after runtime captured its paper prefix cannot enter replay only
    /// because its earlier receive timestamp predates evaluation; absent or tampered prefixes fail.
    #[test]
    fn strict_live_risk_replays_the_recorded_paper_prefix() {
        let (dir, account_id, events, sources, _, admission) = reconstructed_live_risk_fixture();
        let paper_path = dir.path().join("paper.log");
        let late_received = OffsetDateTime::from_unix_timestamp(19).unwrap();
        let mut writer = pe_event_log::Writer::open(&paper_path).unwrap();
        let later_durable_receipt = writer
            .append_synced(EnvelopeIn {
                source_id: SourceId("pe-service.paper".to_owned()),
                schema_version: crate::paper_recovery::PAPER_LOG_SCHEMA_VERSION,
                parser_version: 1,
                observed_at: SourceTimestamp(late_received),
                received_at: ReceivedAt(late_received),
                content_type: ContentType::Json,
                payload: serde_json::to_vec(&PaperLogRecord::RiskHaltChanged {
                    owner: RiskHaltOwner::Paper,
                    cause: pe_risk_engine::RiskHaltCause::CopyLatency,
                    state: HaltState::Engaged,
                    evidence: serde_json::json!({"fixture": "late-durable-earlier-received"}),
                })
                .unwrap(),
            })
            .unwrap();
        drop(writer);
        let complete_later_log = scan_paper_log(&paper_path).unwrap();

        verify_replayed_live_risk(
            &account_id,
            &events,
            &admission,
            &sources,
            &complete_later_log,
        )
        .unwrap();

        let mut tampered = admission.clone();
        tampered.economic.risk.financial_prefix = AppendReceipt {
            sequence: later_durable_receipt.sequence,
            this_hash: blake3::hash(b"tampered-financial-prefix"),
        };
        assert!(matches!(
            verify_replayed_live_risk(
                &account_id,
                &events,
                &tampered,
                &sources,
                &complete_later_log,
            ),
            Err(ProjectionReducerError::InvalidRiskEvidence)
        ));
    }

    /// PASS: strict live reconstruction ignores latency-only history, while each other durable
    /// cause alone blocks. The recorded risk flag must remain false.
    #[test]
    fn strict_live_risk_applies_the_paper_global_halt_prefix() {
        for cause in [
            pe_risk_engine::RiskHaltCause::CopyLatency,
            pe_risk_engine::RiskHaltCause::AbsoluteLoss,
            pe_risk_engine::RiskHaltCause::IntradayDrawdown,
            pe_risk_engine::RiskHaltCause::Rolling7dDrawdown,
        ] {
            let (dir, account_id, events, sources, _, mut admission) =
                reconstructed_live_risk_fixture();
            let now = OffsetDateTime::from_unix_timestamp(20).unwrap();
            let paper_path = dir.path().join("paper.log");
            let mut writer = pe_event_log::Writer::open(&paper_path).unwrap();
            let financial_prefix = writer
                .append_synced(EnvelopeIn {
                    source_id: SourceId("pe-service.paper".to_owned()),
                    schema_version: crate::paper_recovery::PAPER_LOG_SCHEMA_VERSION,
                    parser_version: 1,
                    observed_at: SourceTimestamp(now),
                    received_at: ReceivedAt(now),
                    content_type: ContentType::Json,
                    payload: serde_json::to_vec(&PaperLogRecord::RiskHaltChanged {
                        owner: RiskHaltOwner::Paper,
                        cause,
                        state: HaltState::Engaged,
                        evidence: serde_json::json!({"fixture": "global-halt"}),
                    })
                    .unwrap(),
                })
                .unwrap();
            drop(writer);
            let paper_frames = scan_paper_log(&paper_path).unwrap();
            admission.economic.risk.financial_prefix = financial_prefix;
            apply_global_risk_halts(
                &HashSet::from([(RiskHaltOwner::Paper, cause)]),
                &mut admission.economic.risk.snapshot,
                false,
            );
            admission.economic.risk.decision =
                match pe_risk_engine::evaluate_risk(&admission.economic.risk.snapshot) {
                    pe_risk_engine::RiskDecision::Approved => RiskDecisionAudit::Approved,
                    pe_risk_engine::RiskDecision::Blocked(reason) => {
                        RiskDecisionAudit::Blocked { reason }
                    }
                };
            assert!(
                !admission
                    .economic
                    .risk
                    .snapshot
                    .copy_latency_kill_switch_active
            );
            assert_eq!(
                matches!(
                    admission.economic.risk.decision,
                    RiskDecisionAudit::Approved
                ),
                cause == pe_risk_engine::RiskHaltCause::CopyLatency,
            );
            verify_replayed_live_risk(&account_id, &events, &admission, &sources, &paper_frames)
                .unwrap();
            if cause == pe_risk_engine::RiskHaltCause::CopyLatency {
                admission
                    .economic
                    .risk
                    .snapshot
                    .copy_latency_kill_switch_active = true;
                assert!(matches!(
                    verify_replayed_live_risk(
                        &account_id,
                        &events,
                        &admission,
                        &sources,
                        &paper_frames,
                    ),
                    Err(ProjectionReducerError::InvalidRiskEvidence)
                ));
            }
        }
    }

    /// An active latency-only record remains in the journal without causing a live transition
    /// or a global halt. New decisions gate only the durable absolute-loss latch.
    #[tokio::test]
    async fn live_halt_sync_ignores_retired_latency_cause() {
        for cause in [
            pe_risk_engine::RiskHaltCause::CopyLatency,
            pe_risk_engine::RiskHaltCause::AbsoluteLoss,
            pe_risk_engine::RiskHaltCause::IntradayDrawdown,
            pe_risk_engine::RiskHaltCause::Rolling7dDrawdown,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let paper = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let snapshot = armed_snapshot("halt-test");
            let account = snapshot.accounts[0].clone();
            let state = fanout_state(&dir, paper, snapshot, "http://127.0.0.1:9", None);
            let now = OffsetDateTime::from_unix_timestamp(20).unwrap();
            let record = PaperLogRecord::RiskHaltChanged {
                owner: RiskHaltOwner::LiveAccount(account.account_id.clone()),
                cause,
                state: HaltState::Engaged,
                evidence: serde_json::json!({"fixture": "retired-latency"}),
            };
            let writer = state.config.paper_log.clone();
            writer
                .append_synced(EnvelopeIn {
                    source_id: SourceId("pe-service.paper".to_owned()),
                    schema_version: crate::paper_recovery::PAPER_LOG_SCHEMA_VERSION,
                    parser_version: 1,
                    observed_at: SourceTimestamp(now),
                    received_at: ReceivedAt(now),
                    content_type: ContentType::Json,
                    payload: serde_json::to_vec(&record).unwrap(),
                })
                .unwrap();
            drop(writer);
            let mut risk = finality_prepared().economic.risk;
            risk.snapshot.copy_latency_kill_switch_active = false;
            match cause {
                pe_risk_engine::RiskHaltCause::IntradayDrawdown => {
                    risk.snapshot.intraday_pnl_bps.0 = pe_risk_engine::INTRADAY_STOP_BPS
                }
                pe_risk_engine::RiskHaltCause::Rolling7dDrawdown => {
                    risk.snapshot.rolling_7d_pnl_bps.0 = pe_risk_engine::ROLLING_7D_STOP_BPS
                }
                pe_risk_engine::RiskHaltCause::AbsoluteLoss => {
                    risk.snapshot.absolute_pnl_bps.0 = pe_risk_engine::KILL_SWITCH_DRAWDOWN_BPS
                }
                pe_risk_engine::RiskHaltCause::CopyLatency => {}
            }
            assert_eq!(
                global_risk_halt_active(&state, pe_risk_engine::DrawdownPolicy::KillOnly).unwrap(),
                cause == pe_risk_engine::RiskHaltCause::AbsoluteLoss
            );
            assert_eq!(
                global_risk_halt_active(&state, pe_risk_engine::DrawdownPolicy::Stops).unwrap(),
                cause != pe_risk_engine::RiskHaltCause::CopyLatency
            );
            assert_eq!(
                sync_live_risk_halts(&state, &account, &risk).await.unwrap(),
                cause != pe_risk_engine::RiskHaltCause::CopyLatency
            );
            assert_eq!(state.config.paper_log.snapshot().unwrap().len(), 1);
        }
    }

    #[tokio::test]
    async fn kill_only_live_sync_releases_legacy_stops_and_latches_absolute_loss() {
        let dir = tempfile::tempdir().unwrap();
        let paper = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let accounts = armed_snapshot("kill-only");
        let account = accounts.accounts[0].clone();
        let mut state = fanout_state(&dir, paper, accounts, "http://127.0.0.1:9", None);
        let now = OffsetDateTime::from_unix_timestamp(20).unwrap();
        let append = |record: &PaperLogRecord| {
            state
                .config
                .paper_log
                .append_synced(EnvelopeIn {
                    source_id: SourceId("pe-service.paper".to_owned()),
                    schema_version: crate::paper_recovery::PAPER_LOG_SCHEMA_VERSION,
                    parser_version: 1,
                    observed_at: SourceTimestamp(now),
                    received_at: ReceivedAt(now),
                    content_type: ContentType::Json,
                    payload: serde_json::to_vec(record).unwrap(),
                })
                .unwrap()
        };
        for cause in [
            pe_risk_engine::RiskHaltCause::IntradayDrawdown,
            pe_risk_engine::RiskHaltCause::Rolling7dDrawdown,
        ] {
            append(&PaperLogRecord::RiskHaltChanged {
                owner: RiskHaltOwner::LiveAccount(account.account_id.clone()),
                cause,
                state: HaltState::Engaged,
                evidence: serde_json::json!({}),
            });
        }
        assert!(
            !global_risk_halt_active(&state, pe_risk_engine::DrawdownPolicy::KillOnly).unwrap()
        );
        let (control, mut receiver) = tokio::sync::mpsc::channel(4);
        state.config.orchestrator_control = control.downgrade();
        let mut risk = finality_prepared().economic.risk;
        risk.snapshot.drawdown_policy = pe_risk_engine::DrawdownPolicy::KillOnly;
        risk.snapshot.intraday_pnl_bps.0 = -200;
        risk.snapshot.rolling_7d_pnl_bps.0 = -600;
        risk.snapshot.absolute_pnl_bps.0 = -2999;
        let owner = async {
            for _ in 0..2 {
                let OrchestratorControl::RiskHaltChange {
                    owner,
                    cause,
                    state: transition,
                    evidence,
                    acknowledged,
                } = receiver.recv().await.unwrap()
                else {
                    panic!("expected halt control")
                };
                assert_eq!(transition, HaltState::Released);
                let receipt = state
                    .config
                    .paper_log
                    .append_synced(EnvelopeIn {
                        source_id: SourceId("pe-service.paper".to_owned()),
                        schema_version: crate::paper_recovery::PAPER_LOG_SCHEMA_VERSION,
                        parser_version: 1,
                        observed_at: SourceTimestamp(now),
                        received_at: ReceivedAt(now),
                        content_type: ContentType::Json,
                        payload: serde_json::to_vec(&PaperLogRecord::RiskHaltChanged {
                            owner,
                            cause,
                            state: transition,
                            evidence,
                        })
                        .unwrap(),
                    })
                    .unwrap();
                acknowledged.send(Ok(receipt)).unwrap();
            }
        };
        let (result, ()) = tokio::join!(sync_live_risk_halts(&state, &account, &risk), owner);
        assert!(!result.unwrap());
        risk.snapshot.absolute_pnl_bps.0 = -3000;
        let owner = async {
            let OrchestratorControl::RiskHaltChange {
                owner,
                cause,
                state: transition,
                evidence,
                acknowledged,
            } = receiver.recv().await.unwrap()
            else {
                panic!("expected halt control")
            };
            assert_eq!(cause, pe_risk_engine::RiskHaltCause::AbsoluteLoss);
            assert_eq!(transition, HaltState::Engaged);
            let receipt = state
                .config
                .paper_log
                .append_synced(EnvelopeIn {
                    source_id: SourceId("pe-service.paper".to_owned()),
                    schema_version: crate::paper_recovery::PAPER_LOG_SCHEMA_VERSION,
                    parser_version: 1,
                    observed_at: SourceTimestamp(now),
                    received_at: ReceivedAt(now),
                    content_type: ContentType::Json,
                    payload: serde_json::to_vec(&PaperLogRecord::RiskHaltChanged {
                        owner,
                        cause,
                        state: transition,
                        evidence,
                    })
                    .unwrap(),
                })
                .unwrap();
            acknowledged.send(Ok(receipt)).unwrap();
        };
        let (result, ()) = tokio::join!(sync_live_risk_halts(&state, &account, &risk), owner);
        assert!(result.unwrap());
        risk.snapshot.absolute_pnl_bps.0 = 0;
        assert!(sync_live_risk_halts(&state, &account, &risk).await.unwrap());
        assert!(receiver.try_recv().is_err());
        assert_eq!(state.config.paper_log.snapshot().unwrap().len(), 5);
    }

    #[cfg(feature = "scenario")]
    #[tokio::test]
    async fn live_risk_projection_recovery_and_halts_use_shared_paper_frames_without_scans() {
        let dir = tempfile::tempdir().unwrap();
        let paper = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let snapshot = armed_snapshot("cached-risk");
        let account = snapshot.accounts[0].clone();
        let mut state = fanout_state(&dir, paper, snapshot, "http://127.0.0.1:9", None);
        let now = OffsetDateTime::from_unix_timestamp(20).unwrap();
        state.config.mid_price_cache = state
            .config
            .mid_price_cache
            .clone()
            .with_clock(Arc::new(move || now));
        let mut prepared = finality_prepared();
        bind_empty_live_risk_to_paper_prefix(&state, &mut prepared, now);
        append_recovery_baseline(
            &state,
            &account.account_id,
            now,
            CollateralAmount::from_atomic(10_000_000),
        )
        .await;
        let path = dir.path().join("paper.log");
        let paper_walks = pe_event_log::scan_metrics::count(&path).unwrap();
        let events = replay_live_account(&state, &account.account_id).unwrap();
        let projection =
            derive_projection_rows_for_state(&state, &account.account_id, &events).unwrap();
        assert_eq!(projection.economic_cash, Some(dec!(10)));
        assert!(
            verified_recovery_inventory(&state)
                .unwrap()
                .approved_admissions
                .is_empty()
        );
        let risk = live_risk_audit(&state, &account, None, CollateralAmount::ZERO, 10_000)
            .await
            .unwrap();
        assert_eq!(risk.decision, RiskDecisionAudit::Approved);
        assert_eq!(
            risk.snapshot.drawdown_policy,
            pe_risk_engine::DrawdownPolicy::KillOnly
        );
        assert_eq!(
            risk.financial_prefix,
            prepared.economic.risk.financial_prefix
        );
        assert!(!sync_live_risk_halts(&state, &account, &risk).await.unwrap());
        assert!(
            !global_risk_halt_active(&state, pe_risk_engine::DrawdownPolicy::KillOnly).unwrap()
        );
        assert_eq!(
            pe_event_log::scan_metrics::count(&path).unwrap(),
            paper_walks
        );
    }

    #[test]
    fn cached_live_risk_checks_the_physical_clock_prefix_before_dropping_pre_start_frames() {
        use crate::paper_recovery::{
            PAPER_LOG_SCHEMA_VERSION, PaperLog, QualificationStarted, TailBinding,
        };

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paper.log");
        let log = PaperLog::open(&path).unwrap();
        let tail = TailBinding::from(&log.verified_tail().unwrap());
        let append = |record: PaperLogRecord, unix| {
            let at = OffsetDateTime::from_unix_timestamp(unix).unwrap();
            log.append_synced(EnvelopeIn {
                source_id: SourceId("paper-clock".to_owned()),
                schema_version: PAPER_LOG_SCHEMA_VERSION,
                parser_version: 1,
                observed_at: SourceTimestamp(at),
                received_at: ReceivedAt(at),
                content_type: ContentType::Json,
                payload: serde_json::to_vec(&record).unwrap(),
            })
            .unwrap()
        };
        append(
            PaperLogRecord::RiskHaltChanged {
                owner: RiskHaltOwner::Paper,
                cause: pe_risk_engine::RiskHaltCause::CopyLatency,
                state: HaltState::Released,
                evidence: serde_json::json!({}),
            },
            30,
        );
        let start = append(
            PaperLogRecord::QualificationStarted(Arc::new(QualificationStarted {
                starting_bankroll: CollateralAmount::from_atomic(10_000_000),
                paper_prefix: tail.clone(),
                source_prefix: tail.clone(),
                live_prefix: tail,
                artifact_blake3: "artifact".to_owned(),
                static_config_hash: "static".to_owned(),
                hot_config_hash: "hot".to_owned(),
                generation: "generation".to_owned(),
                activation_id: "clock".to_owned(),
                ranking_batch_id: 1,
                membership: Vec::new(),
                membership_proofs_hash: "proofs".to_owned(),
                schema_version: 1,
                parser_version: 1,
                financial_semantic_version: 2,
            })),
            10,
        );
        let snapshot = log.snapshot().unwrap();
        let reference = scan_paper_log(&path).unwrap();
        let paper_walks = pe_event_log::scan_metrics::count(&path).unwrap();
        for frames in [&snapshot, &reference] {
            assert!(matches!(
                paper_era_at_evaluation(frames, 20_000),
                Err(RiskInputsUnavailable::SnapshotSequenceMismatch)
            ));
            let complete = paper_era_at_evaluation(frames, 30_000).unwrap();
            assert_eq!(complete.frames.len(), 1);
            assert_eq!(complete.start.as_ref().unwrap().0, start);
            assert!(Arc::ptr_eq(&complete.frames[0], &frames[1]));
        }
        let later = append(
            PaperLogRecord::RiskHaltChanged {
                owner: RiskHaltOwner::Paper,
                cause: pe_risk_engine::RiskHaltCause::AbsoluteLoss,
                state: HaltState::Engaged,
                evidence: serde_json::json!({}),
            },
            40,
        );
        let current = log.snapshot().unwrap();
        let preceding = paper_era_at_evaluation(&current, 30_000).unwrap();
        assert_eq!(preceding.frames.len(), 1);
        assert!(active_risk_halts(&preceding).is_empty());
        assert_eq!(
            paper_era_at_evaluation(&current, 40_000)
                .unwrap()
                .frames
                .last()
                .unwrap()
                .receipt,
            later
        );
        assert_eq!(
            pe_event_log::scan_metrics::count(&path).unwrap(),
            paper_walks
        );
    }

    /// PASS: an open live position requires its exact source-backed price inventory; a missing,
    /// unrelated-market, or substituted-price receipt cannot validate a copied snapshot.
    #[test]
    fn strict_live_risk_rejects_missing_unrelated_and_substituted_price_receipts() {
        let (_dir, account_id, events, mut sources, paper_frames, admission) =
            reconstructed_live_risk_fixture();

        let mut missing = admission.clone();
        missing.economic.risk.price_receipts.clear();
        assert!(matches!(
            verify_replayed_live_risk(&account_id, &events, &missing, &sources, &paper_frames,),
            Err(ProjectionReducerError::InvalidRiskEvidence)
        ));

        let now = OffsetDateTime::from_unix_timestamp(20).unwrap();
        let unrelated_receipt = fixture_receipt(201);
        sources.push(gamma_risk_price_source(
            unrelated_receipt,
            &format!("0x{}", "88".repeat(32)),
            ["0.9", "0.1"],
            now,
        ));
        let mut unrelated = admission.clone();
        unrelated.economic.risk.price_receipts = vec![unrelated_receipt];
        assert!(matches!(
            verify_replayed_live_risk(&account_id, &events, &unrelated, &sources, &paper_frames,),
            Err(ProjectionReducerError::InvalidRiskEvidence)
        ));

        let substituted_receipt = fixture_receipt(202);
        let condition_id = admission
            .identity
            .fill_projection
            .as_ref()
            .unwrap()
            .market_id
            .clone();
        sources.push(gamma_risk_price_source(
            substituted_receipt,
            &condition_id,
            ["0.8", "0.2"],
            now,
        ));
        let mut substituted = admission;
        substituted.economic.risk.price_receipts = vec![substituted_receipt];
        assert!(matches!(
            verify_replayed_live_risk(&account_id, &events, &substituted, &sources, &paper_frames,),
            Err(ProjectionReducerError::InvalidRiskEvidence)
        ));
    }

    /// PASS: live risk price expiry uses millisecond units through the receipt index: observations
    /// aged 1 ms and 59,999 ms remain fresh, while the strict 60,000 ms boundary is expired.
    #[tokio::test]
    async fn risk_price_expiry_uses_millisecond_ttl_boundaries() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let state = fanout_state(
            &dir,
            db,
            LiveAccountsSnapshot::default(),
            "http://127.0.0.1:9",
            None,
        );
        let observed_at = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let receipt = state
            .config
            .source_log
            .append(EnvelopeIn {
                source_id: SourceId("risk-price-boundary".to_owned()),
                schema_version: 1,
                parser_version: 1,
                observed_at: SourceTimestamp(observed_at),
                received_at: ReceivedAt(observed_at),
                content_type: ContentType::Json,
                payload: br#"{"price":"0.50"}"#.to_vec(),
            })
            .await
            .unwrap();
        let mut risk = finality_prepared().economic.risk;
        risk.price_receipts = vec![receipt];

        assert!(
            !risk_price_expired(&state, &risk, observed_at + time::Duration::milliseconds(1))
                .unwrap()
        );
        assert!(
            !risk_price_expired(
                &state,
                &risk,
                observed_at + time::Duration::milliseconds(59_999),
            )
            .unwrap()
        );
        assert!(
            risk_price_expired(
                &state,
                &risk,
                observed_at + time::Duration::milliseconds(60_000),
            )
            .unwrap()
        );
    }

    /// PASS: a dispatch boundary that resumes after an awaited operation re-resolves the book
    /// receipt and rejects the ladder once the sampled action time is 2,001 ms after receipt.
    /// FAIL: the pre-await freshness result is reused after the modeled awaited delay.
    #[tokio::test]
    async fn dispatch_rechecks_ladder_after_awaited_boundary() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let state = fanout_state(
            &dir,
            db,
            LiveAccountsSnapshot::default(),
            "http://127.0.0.1:9",
            None,
        );
        let observed_at = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let book_receipt = state
            .config
            .source_log
            .append(EnvelopeIn {
                source_id: SourceId(CLOB_BOOK_SOURCE_ID.to_owned()),
                schema_version: CLOB_BOOK_SCHEMA_VERSION,
                parser_version: CLOB_BOOK_PARSER_VERSION,
                observed_at: SourceTimestamp(observed_at),
                received_at: ReceivedAt(observed_at),
                content_type: ContentType::Json,
                payload: br#"{"asks":[]}"#.to_vec(),
            })
            .await
            .unwrap();
        let mut economic = finality_prepared().economic;
        economic.book_receipt = book_receipt;
        let observed_unix_ms = unix_millis_i64(observed_at);
        let action_clock = AtomicI64::new(observed_unix_ms + 1_999);

        assert!(
            !economic_book_receipt_is_stale(
                &state,
                &economic,
                OffsetDateTime::from_unix_timestamp_nanos(
                    i128::from(action_clock.load(Ordering::SeqCst)) * 1_000_000,
                )
                .unwrap(),
            )
            .unwrap()
        );
        tokio::task::yield_now().await;
        action_clock.store(observed_unix_ms + 2_001, Ordering::SeqCst);
        assert!(
            economic_book_receipt_is_stale(
                &state,
                &economic,
                OffsetDateTime::from_unix_timestamp_nanos(
                    i128::from(action_clock.load(Ordering::SeqCst)) * 1_000_000,
                )
                .unwrap(),
            )
            .unwrap()
        );
    }

    fn settings(
        mode: Option<&str>,
        dollar: Option<&str>,
        contracts: Option<i64>,
    ) -> AccountSettingsRow {
        AccountSettingsRow {
            account_id: "account".to_owned(),
            live_sizing_mode: mode.map(str::to_owned),
            live_sizing_dollar_usd: dollar.map(str::to_owned),
            live_sizing_contracts: contracts,
        }
    }

    #[test]
    fn sizing_mode_parses_exact_dollars_and_fails_closed() {
        let fallback = SizingMode::Kelly;
        // Cast text decodes to the exact Decimal, whole or fractional.
        assert_eq!(
            settings(Some("dollar"), Some("1"), None).sizing_mode(fallback),
            Ok(SizingMode::Dollar { usd: dec!(1) })
        );
        assert_eq!(
            settings(Some("dollar"), Some("1.25"), None).sizing_mode(fallback),
            Ok(SizingMode::Dollar { usd: dec!(1.25) })
        );
        // `dollar` with an absent/null/non-positive/malformed cell fails closed.
        for dollar in [None, Some("0"), Some("-1"), Some("not-a-number")] {
            assert_eq!(
                settings(Some("dollar"), dollar, None).sizing_mode(fallback),
                Err("live_sizing_dollar_invalid"),
                "dollar cell {dollar:?}"
            );
        }
        // A NULL mode is the runtime fallback; kelly/contract ignore the dollar cell.
        assert_eq!(
            settings(None, None, None).sizing_mode(fallback),
            Ok(fallback)
        );
        assert_eq!(
            settings(Some("kelly"), Some("not-a-number"), None).sizing_mode(fallback),
            Ok(SizingMode::Kelly)
        );
        assert_eq!(
            settings(Some("contract"), Some("not-a-number"), Some(3)).sizing_mode(fallback),
            Ok(SizingMode::Contract { contracts: 3 })
        );
        assert_eq!(
            settings(Some("bogus"), Some("1"), None).sizing_mode(fallback),
            Err("live_sizing_mode_invalid")
        );
    }

    #[test]
    fn cash_fraction_live_null_inherits_and_explicit_modes_override() {
        let fallback = SizingMode::CashFraction {
            fraction: dec!(0.00375),
        };
        assert_eq!(
            settings(None, None, None).sizing_mode(fallback),
            Ok(fallback)
        );
        assert_eq!(
            settings(Some("dollar"), Some("1"), None).sizing_mode(fallback),
            Ok(SizingMode::Dollar { usd: dec!(1) })
        );
        assert_eq!(
            settings(Some("contract"), None, Some(5)).sizing_mode(fallback),
            Ok(SizingMode::Contract { contracts: 5 })
        );
        assert_eq!(
            settings(Some("kelly"), None, None).sizing_mode(fallback),
            Ok(SizingMode::Kelly)
        );
        assert!(
            settings(Some("cash_fraction:0.00375"), None, None)
                .sizing_mode(fallback)
                .is_err()
        );
    }

    async fn account_settings_page(
        Query(query): Query<HashMap<String, String>>,
    ) -> Json<Vec<serde_json::Value>> {
        // The wire contract under test (#514): the money column is requested with the
        // exact-text cast, and the response carries it as a JSON string.
        assert_eq!(
            query.get("select").map(String::as_str),
            Some("account_id,live_sizing_mode,live_sizing_dollar_usd::text,live_sizing_contracts")
        );
        assert_eq!(query.get("account_id").map(String::as_str), Some("eq.acct"));
        Json(vec![serde_json::json!({
            "account_id": "acct",
            "live_sizing_mode": "dollar",
            "live_sizing_dollar_usd": "1.25",
            "live_sizing_contracts": null
        })])
    }

    #[tokio::test]
    async fn account_settings_fetch_casts_the_money_column_and_sizes() {
        let app = Router::new().route("/rest/v1/accounts", get(account_settings_page));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(20))
            .build()
            .unwrap();
        let row =
            fetch_account_settings_from(&client, &format!("http://{address}"), "token", "acct")
                .await
                .unwrap();
        assert_eq!(
            row.sizing_mode(SizingMode::Kelly),
            Ok(SizingMode::Dollar { usd: dec!(1.25) })
        );
    }

    struct FakeVenue {
        calls: Mutex<Vec<String>>,
        outcomes: Mutex<Vec<LiveVenueReconciledOutcome>>,
        post_deadlines: Mutex<Vec<Option<OffsetDateTime>>>,
    }

    impl FakeVenue {
        fn new(outcomes: Vec<LiveVenueReconciledOutcome>) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                outcomes: Mutex::new(outcomes.into_iter().rev().collect()),
                post_deadlines: Mutex::new(Vec::new()),
            }
        }

        fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl LiveOrderVenue for FakeVenue {
        type Submission = ();

        fn prepare<'a>(
            &'a self,
            _request: LiveVenuePrepareRequest,
        ) -> Pin<
            Box<
                dyn Future<
                        Output = Result<
                            LiveVenuePrepared<Self::Submission>,
                            LiveVenuePreparationError,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            Box::pin(async { Err(LiveVenuePreparationError::Venue) })
        }

        fn post_once<'a>(
            &'a self,
            _submission: Self::Submission,
            wall_clock_deadline: Option<OffsetDateTime>,
        ) -> Pin<
            Box<
                dyn Future<
                        Output = Result<
                            pe_core_types::RawPostAttempt,
                            pe_core_types::RawTransportFailure,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                self.post_deadlines
                    .lock()
                    .unwrap()
                    .push(wall_clock_deadline);
                Err(pe_core_types::RawTransportFailure {
                    source_id: "fake".to_owned(),
                    endpoint_kind: "post".to_owned(),
                    method: "POST".to_owned(),
                    path: "/order".to_owned(),
                    ordered_query: Vec::new(),
                    attempt_ordinal: 1,
                    observed_at: OffsetDateTime::UNIX_EPOCH,
                    received_at: OffsetDateTime::UNIX_EPOCH,
                    error_class: pe_core_types::TransportErrorClass::Other,
                    schema_version: 1,
                    parser_version: 1,
                    adapter_version: "fake".to_owned(),
                })
            })
        }

        fn classify_post_response(
            &self,
            _response: &pe_core_types::RawHttpResponse,
        ) -> Result<LivePostClassification, LivePostParseError> {
            Err(LivePostParseError::InvalidResponse)
        }

        fn reconcile_and_cancel_by_order_hash<'a>(
            &'a self,
            order_hash: &'a str,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<LiveVenueReconciliation, LiveVenueReconciliationError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                self.calls.lock().unwrap().push(order_hash.to_owned());
                let outcome = self.outcomes.lock().unwrap().pop().unwrap_or(
                    LiveVenueReconciledOutcome::Ambiguous {
                        kind: LiveOrderAmbiguityKind::ReconciliationUnavailable,
                    },
                );
                Ok(LiveVenueReconciliation {
                    outcome,
                    evidence: Vec::new(),
                })
            })
        }

        fn read_balance_and_allowance<'a>(
            &'a self,
            _neg_risk: bool,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<LiveVenueAccountState, LiveVenueAccountReadError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async {
                Err(LiveVenueAccountReadError {
                    kind: LiveAccountReadFailure::Protocol,
                    evidence: Vec::new(),
                    request_descriptor_hashes: Vec::new(),
                })
            })
        }
    }

    struct RecoveryPostVenue {
        client: reqwest::Client,
        order_url: String,
        prepared: pe_venue_polymarket::PreparedPolymarketBuy,
        observed_at: OffsetDateTime,
        prepare_clock_millis: Option<Arc<AtomicI64>>,
        prepare_advance_millis: i64,
        post_attempts: Option<Arc<AtomicUsize>>,
        post_deadlines: Option<Arc<Mutex<Vec<Option<OffsetDateTime>>>>>,
        account_state: Option<pe_execution_core::LiveVenueAccountState>,
        prepare_barrier: Option<Arc<tokio::sync::Barrier>>,
        prepare_release: Option<Arc<tokio::sync::Notify>>,
    }

    impl LiveOrderVenue for RecoveryPostVenue {
        type Submission = ();

        fn prepare<'a>(
            &'a self,
            _request: LiveVenuePrepareRequest,
        ) -> Pin<
            Box<
                dyn Future<
                        Output = Result<
                            LiveVenuePrepared<Self::Submission>,
                            LiveVenuePreparationError,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                if let Some(barrier) = &self.prepare_barrier {
                    barrier.wait().await;
                }
                if let Some(release) = &self.prepare_release {
                    release.notified().await;
                }
                if let Some(clock_millis) = &self.prepare_clock_millis {
                    clock_millis.fetch_add(self.prepare_advance_millis, Ordering::SeqCst);
                }
                Ok(LiveVenuePrepared::new(self.prepared.clone(), ()))
            })
        }

        fn post_once<'a>(
            &'a self,
            _submission: Self::Submission,
            wall_clock_deadline: Option<OffsetDateTime>,
        ) -> Pin<
            Box<
                dyn Future<
                        Output = Result<
                            pe_core_types::RawPostAttempt,
                            pe_core_types::RawTransportFailure,
                        >,
                    > + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                if let Some(deadlines) = &self.post_deadlines {
                    deadlines.lock().unwrap().push(wall_clock_deadline);
                }
                if wall_clock_deadline.is_some_and(|deadline| self.observed_at > deadline) {
                    return Ok(pe_core_types::RawPostAttempt::NotAttempted(
                        pe_core_types::ExpiredAt {
                            checked_at: self.observed_at,
                        },
                    ));
                }
                if let Some(post_attempts) = &self.post_attempts {
                    post_attempts.fetch_add(1, Ordering::SeqCst);
                }
                if !self.order_url.is_empty() {
                    self.client.post(&self.order_url).send().await.unwrap();
                }
                Ok(pe_core_types::RawPostAttempt::Attempted(
                    pe_core_types::RawHttpResponse {
                        source_id: "recovery-loopback".to_owned(),
                        endpoint_kind: "order-post".to_owned(),
                        method: "POST".to_owned(),
                        path: "/order".to_owned(),
                        ordered_query: Vec::new(),
                        status: 400,
                        headers: Vec::new(),
                        body: Vec::new(),
                        attempt_ordinal: 1,
                        source_at: None,
                        observed_at: self.observed_at,
                        received_at: self.observed_at,
                        schema_version: 1,
                        parser_version: 1,
                        adapter_version: "recovery-loopback-v1".to_owned(),
                    },
                ))
            })
        }

        fn classify_post_response(
            &self,
            _response: &pe_core_types::RawHttpResponse,
        ) -> Result<LivePostClassification, LivePostParseError> {
            Ok(LivePostClassification::Rejected {
                venue_order_id: None,
            })
        }

        fn reconcile_and_cancel_by_order_hash<'a>(
            &'a self,
            _order_hash: &'a str,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<LiveVenueReconciliation, LiveVenueReconciliationError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async {
                Err(LiveVenueReconciliationError {
                    evidence: Vec::new(),
                })
            })
        }

        fn read_balance_and_allowance<'a>(
            &'a self,
            _neg_risk: bool,
        ) -> Pin<
            Box<
                dyn Future<Output = Result<LiveVenueAccountState, LiveVenueAccountReadError>>
                    + Send
                    + 'a,
            >,
        > {
            Box::pin(async move {
                self.account_state
                    .clone()
                    .ok_or_else(|| LiveVenueAccountReadError {
                        kind: LiveAccountReadFailure::Protocol,
                        evidence: Vec::new(),
                        request_descriptor_hashes: Vec::new(),
                    })
            })
        }
    }

    fn venue_account_state_from_audit(
        audit: &pe_execution_core::LiveAccountStateAudit,
    ) -> pe_execution_core::LiveVenueAccountState {
        pe_execution_core::LiveVenueAccountState {
            observed_at: audit.observed_at,
            closed_only: audit.closed_only,
            geoblocked: audit.geoblocked,
            selected_spender: audit.selected_spender.clone(),
            collateral_balance: audit.collateral_balance,
            allowance: audit.allowance,
            reconciled_free_collateral: audit.reconciled_free_collateral,
            schema_version: audit.schema_version,
            parser_version: audit.parser_version,
            evidence: audit.evidence.clone(),
            request_descriptor_hashes: audit.request_descriptor_hashes.clone(),
        }
    }

    fn db() -> (tempfile::TempDir, PaperStateDb) {
        let dir = tempdir().unwrap();
        let db = PaperStateDb::open(&dir.path().join("paper.db")).unwrap();
        (dir, db)
    }

    fn projection_signal() -> LeaderSignal {
        LeaderSignal {
            leader: TraderId(WalletAddress([0xaa; 20])),
            venue: VenueId::polymarket(),
            market_id: MarketId(VenueMarketId(
                "0x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f".to_owned(),
            )),
            outcome_id: OutcomeId(0),
            action: LeaderAction::Entry,
            leader_side: Side::Buy,
            leader_price: Price(dec!(0.50)),
            leader_size: pe_core_types::ShareAmount::from_whole(10).unwrap(),
            observed_at: OffsetDateTime::UNIX_EPOCH,
            received_at: OffsetDateTime::UNIX_EPOCH,
            reconstruction_quality: ReconstructionQuality::new(100).unwrap(),
            source_trade_id: SourceTradeId("source-projection".to_owned()),
            action_confidence_ppm: ProbabilityPpm(1_000_000),
        }
    }

    fn activity_payload_pair(
        economic: &EconomicPrepared,
        source_time: OffsetDateTime,
        wallet: WalletAddress,
        transaction_hash: &str,
    ) -> (Vec<u8>, Vec<u8>, SourceTradeId) {
        let common = serde_json::json!({
            "proxyWallet": wallet.to_string(),
            "timestamp": source_time.unix_timestamp(),
            "conditionId": economic.market.condition_id.0,
            "asset": economic.market.token_id.0,
            "side": "BUY",
            "size": "10.000000",
            "price": economic.balance.chase_ceiling.0.to_string(),
            "transactionHash": transaction_hash,
            "outcomeIndex": economic.market.outcome_index,
            "outcome": "Yes",
        });
        let websocket = serde_json::to_vec(&common).unwrap();
        let mut rest = common;
        let object = rest.as_object_mut().unwrap();
        object.insert("type".to_owned(), serde_json::json!("TRADE"));
        object.insert("usdcSize".to_owned(), serde_json::json!("8.000000"));
        object.insert("isCombo".to_owned(), serde_json::json!(false));
        let rest = serde_json::to_vec(&vec![rest]).unwrap();
        let source_trade_id = parse_activity_trade_observation(&websocket)
            .unwrap()
            .group_id
            .key()
            .clone();
        (websocket, rest, source_trade_id)
    }

    fn bind_activity_observation(
        prepared: &mut pe_execution_core::LiveOrderPreparedAudit,
        account_id: &AccountId,
        source_receipt: AppendReceipt,
        complete_bound_receipt: AppendReceipt,
        observed_at: OffsetDateTime,
        source_time: OffsetDateTime,
    ) -> (Vec<u8>, Vec<u8>) {
        bind_activity_observation_with_transaction(
            prepared,
            account_id,
            source_receipt,
            complete_bound_receipt,
            observed_at,
            source_time,
            &format!("0x{}", "55".repeat(32)),
        )
    }

    fn bind_activity_observation_with_transaction(
        prepared: &mut pe_execution_core::LiveOrderPreparedAudit,
        account_id: &AccountId,
        source_receipt: AppendReceipt,
        complete_bound_receipt: AppendReceipt,
        observed_at: OffsetDateTime,
        source_time: OffsetDateTime,
        transaction_hash: &str,
    ) -> (Vec<u8>, Vec<u8>) {
        let leader = WalletAddress([0xaa; 20]);
        // The activity payload carries the trade time in whole seconds; the recorded signal must
        // use the same instant so strict replay's reconstruction hashes to the recorded decision.
        let source_time =
            OffsetDateTime::from_unix_timestamp(source_time.unix_timestamp()).unwrap();
        let (websocket, rest, source_trade_id) =
            activity_payload_pair(&prepared.economic, source_time, leader, transaction_hash);
        let signal = LeaderSignal {
            leader: TraderId(leader),
            venue: VenueId::polymarket(),
            market_id: MarketId(VenueMarketId(prepared.economic.market.market_id.clone())),
            outcome_id: OutcomeId(u16::from(prepared.economic.market.outcome_index)),
            action: LeaderAction::Entry,
            leader_side: Side::Buy,
            leader_price: prepared.economic.balance.chase_ceiling,
            leader_size: ShareAmount::from_whole(10).unwrap(),
            observed_at: source_time,
            received_at: source_time,
            reconstruction_quality: ReconstructionQuality::new(100).unwrap(),
            source_trade_id: source_trade_id.clone(),
            action_confidence_ppm: ProbabilityPpm(1_000_000),
        };
        prepared.identity.fill_projection = Some(Box::new(LiveFillProjectionIdentity {
            leader_wallet: leader.to_string(),
            source_trade_id: Some(source_trade_id.0),
            market_id: prepared.economic.market.market_id.clone(),
            outcome_id: i64::from(prepared.economic.market.outcome_index),
            side: "buy".to_owned(),
        }));
        prepared.identity.decision_hash = hash_json(&(
            "prediction-edge/live-decision/v1",
            &signal,
            account_id.as_str(),
            &prepared.identity.config_hash,
            &prepared.identity.quote_id,
            &prepared.identity.evidence_hashes,
        ))
        .unwrap();
        prepared.economic.observation = Some(ObservationEvidence {
            source_receipt,
            complete_bound_receipt,
            observed_unix_ms: unix_millis_i64(observed_at),
            provenance: "activity_ws".to_owned(),
        });
        (websocket, rest)
    }

    fn activity_transaction_hash(identity: &LiveOrderIdentity) -> String {
        format!(
            "0x{}",
            blake3::hash(identity.dispatch_id.as_bytes()).to_hex()
        )
    }

    fn fixture_observation_evidence() -> ObservationEvidence {
        ObservationEvidence {
            source_receipt: fixture_receipt(5),
            complete_bound_receipt: fixture_receipt(6),
            observed_unix_ms: 0,
            provenance: "activity_ws".to_owned(),
        }
    }

    fn projection_identity(dispatch_id: &str) -> LiveOrderIdentity {
        let signal = projection_signal();
        let account_id = AccountId::new("account").unwrap();
        LiveOrderIdentity {
            dispatch_id: dispatch_id.to_owned(),
            idempotency_key: LiveOrderIdentity::idempotency_key_for(dispatch_id, &account_id),
            quote_id: "quote".to_owned(),
            config_hash: "config".to_owned(),
            decision_hash: "decision".to_owned(),
            evidence_hashes: vec!["evidence".to_owned()],
            fill_projection: Some(Box::new(LiveFillProjectionIdentity {
                leader_wallet: signal.leader.to_string(),
                source_trade_id: Some(signal.source_trade_id.0),
                market_id: signal.market_id.to_string(),
                outcome_id: i64::from(signal.outcome_id.0),
                side: "buy".to_owned(),
            })),
            schema_version: 1,
            parser_version: 1,
        }
    }

    fn matched_projection_event(
        account_id: &AccountId,
        dispatch_id: &str,
        seq: u64,
    ) -> LiveJournalEvent {
        LiveJournalEvent {
            account_id: account_id.clone(),
            seq,
            timestamp: OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap(),
            payload: LiveJournalPayload::OrderReconciled(Arc::new(LiveOrderReconciliationAudit {
                identity: projection_identity(dispatch_id),
                order_hash: "order-hash".to_owned(),
                source: LiveReconciliationSource::PostResponse,
                outcome: LiveJournalOrderOutcome::Matched {
                    venue_order_id: "venue-order".to_owned(),
                    transaction_hashes: Vec::new(),
                    executed: None,
                },
                evidence: Vec::new(),
                evidence_hashes: Vec::new(),
            })),
        }
    }

    #[test]
    fn real_shape_negative_risk_position_selects_negrisk_adapter() {
        let fixture = serde_json::json!({
            "proxyWallet": "0x1111111111111111111111111111111111111111",
            "asset": "123",
            "conditionId": "0x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            "size": 10,
            "avgPrice": 0.42,
            "redeemable": true,
            "negativeRisk": true
        });
        let position: RedeemablePositionRow = serde_json::from_value(fixture).unwrap();
        let call = build_redemption_call(
            PolymarketConditionId(position.condition_id),
            position.neg_risk,
        )
        .unwrap();
        assert!(call.neg_risk);
        assert_eq!(call.to, NEGRISK_COLLATERAL_ADAPTER);

        let missing = serde_json::json!({
            "conditionId": "0x000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f",
            "size": 10
        });
        assert!(serde_json::from_value::<RedeemablePositionRow>(missing).is_err());
    }

    /// PASS: records preceding Baseline remain audit-only and create no managed state.
    #[test]
    fn pre_baseline_records_are_audit_only() {
        let account_id = AccountId::new("account").unwrap();
        let dispatch_id = "dispatch-projection";
        let events = vec![
            matched_projection_event(&account_id, dispatch_id, 7),
            matched_projection_event(&account_id, dispatch_id, 8),
        ];
        let rows = derive_projection_rows(&account_id, &events).unwrap();
        assert!(rows.fills.is_empty());
        assert!(rows.positions.is_empty());
        assert!(rows.economic_cash.is_none());
    }

    /// PASS: admission, preparation, POST, and reconciliation facts before the first Baseline are
    /// audit-only in both strict projection reduction and execution-core recovery inventory.
    /// FAIL: either consumer reports recovery work or managed state from a pre-Baseline fact, or
    /// the two consumers disagree.
    #[test]
    fn recovery_and_reducer_share_the_pre_baseline_slice() {
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let at = OffsetDateTime::UNIX_EPOCH;
        let events = vec![
            approved_admission_event(&account_id, &prepared, 1, at),
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 2,
                timestamp: at,
                payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            },
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 3,
                timestamp: at,
                payload: LiveJournalPayload::OrderPosted(Box::new(
                    pe_execution_core::LiveOrderPostAudit {
                        identity: prepared.identity.clone(),
                        order_hash: prepared.prepared.order_hash.clone(),
                        evidence: RawHttpAttempt::TransportFailure(
                            pe_core_types::RawTransportFailure {
                                source_id: "fixture".to_owned(),
                                endpoint_kind: "post".to_owned(),
                                method: "POST".to_owned(),
                                path: "/order".to_owned(),
                                ordered_query: Vec::new(),
                                attempt_ordinal: 1,
                                observed_at: at,
                                received_at: at,
                                error_class: pe_core_types::TransportErrorClass::Other,
                                schema_version: 1,
                                parser_version: 1,
                                adapter_version: "fixture".to_owned(),
                            },
                        ),
                        evidence_hash: "ignored-before-baseline".to_owned(),
                    },
                )),
            },
            matched_projection_event(&account_id, "dispatch-finality", 4),
            baseline_event(&account_id, 5),
        ];
        let derived = derive_with_baseline_evidence(&account_id, &events, &[]).unwrap();
        assert_eq!(derived.baseline_sequence, Some(5));
        assert!(derived.fills.is_empty());
        assert!(derived.positions.is_empty());
        assert_eq!(derived.reserved, Decimal::ZERO);

        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        for event in events {
            journal
                .append(event.account_id, event.timestamp, event.payload)
                .unwrap();
        }
        drop(journal);
        let recovery = recovery_inventory(&path, None).unwrap();
        assert!(recovery.approved_admissions.is_empty());
        assert!(recovery.open_orders.is_empty());
        assert!(recovery.terminal_admissions.is_empty());
    }

    fn fixture_receipt(sequence: u64) -> AppendReceipt {
        AppendReceipt {
            sequence: EventSeq(sequence),
            this_hash: blake3::Hash::from_bytes([u8::try_from(sequence).unwrap(); 32]),
        }
    }

    fn account_state_fixture(
        cash: CollateralAmount,
        observed_at: OffsetDateTime,
    ) -> pe_execution_core::LiveAccountStateAudit {
        let account_id = AccountId::new("account").unwrap();
        let binding =
            account_binding_fixture(&account_id, "0x1111111111111111111111111111111111111111");
        account_state_fixture_for_binding(cash, observed_at, &binding)
    }

    fn account_state_fixture_for_binding(
        cash: CollateralAmount,
        observed_at: OffsetDateTime,
        binding: &LiveAccountBindingAudit,
    ) -> pe_execution_core::LiveAccountStateAudit {
        let spender = pe_venue_polymarket::CanaryV2Client::standard_spender().unwrap();
        let negrisk_spender = pe_venue_polymarket::CanaryV2Client::negrisk_spender().unwrap();
        let response = |endpoint_kind: &str,
                        path: &str,
                        ordered_query: Vec<(String, String)>,
                        body: Vec<u8>| {
            RawHttpAttempt::Response(pe_core_types::RawHttpResponse {
                source_id: "polymarket-clob-v2".to_owned(),
                endpoint_kind: endpoint_kind.to_owned(),
                method: "GET".to_owned(),
                path: path.to_owned(),
                ordered_query,
                status: 200,
                headers: Vec::new(),
                body,
                attempt_ordinal: 1,
                source_at: None,
                observed_at,
                received_at: observed_at,
                schema_version: 1,
                parser_version: 1,
                adapter_version: pe_venue_polymarket::SDK_VERSION.to_owned(),
            })
        };
        let evidence = vec![
            response(
                "geoblock",
                "/api/geoblock",
                Vec::new(),
                br#"{"blocked":false,"country":"US"}"#.to_vec(),
            ),
            response(
                "closed-only",
                "/auth/ban-status/closed-only",
                Vec::new(),
                br#"{"closed_only":false}"#.to_vec(),
            ),
            response(
                "balance-allowance",
                "/balance-allowance",
                vec![
                    ("asset_type".to_owned(), "COLLATERAL".to_owned()),
                    ("signature_type".to_owned(), "3".to_owned()),
                ],
                serde_json::to_vec(&serde_json::json!({
                    "balance": cash.atomic().to_string(),
                    "allowances": {
                        spender.clone(): cash.atomic().to_string(),
                        negrisk_spender: cash.atomic().to_string(),
                    },
                }))
                .unwrap(),
            ),
        ];
        let request_descriptor_hashes = account_request_descriptor_hashes(&evidence, binding);
        pe_execution_core::LiveAccountStateAudit {
            observed_at,
            closed_only: false,
            geoblocked: false,
            selected_spender: spender,
            collateral_balance: cash,
            allowance: cash,
            reconciled_free_collateral: cash,
            schema_version: 1,
            parser_version: 1,
            request_descriptor_hashes,
            evidence_hashes: http_attempt_hashes(&evidence).unwrap(),
            evidence,
        }
    }

    fn account_request_descriptor_hashes(
        evidence: &[RawHttpAttempt],
        binding: &LiveAccountBindingAudit,
    ) -> Vec<String> {
        evidence
            .iter()
            .map(|attempt| {
                pe_execution_core::live_journal::request_descriptor_hash(
                    &binding.request_descriptor_for_attempt(attempt),
                )
                .unwrap()
            })
            .collect()
    }

    /// PASS: every runtime-success classification produces an audit accepted by the reducer for
    /// every response ordering; an absent selected allowance is canonical zero and a uint256
    /// allowance above `u64::MAX` (polymarket.com's unlimited approval) reads as `u64::MAX`, while a
    /// malformed or out-of-range selected allowance or absent allowance map fails before an audit
    /// can be appended.
    #[test]
    fn runtime_account_success_always_round_trips_through_reducer() {
        #[derive(Clone, Copy)]
        enum AllowanceShape {
            Selected(&'static str),
            SelectedMissing,
            MapMissing,
        }

        let observed_at = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let spender = pe_venue_polymarket::CanaryV2Client::standard_spender().unwrap();
        let response_orders = [
            [0, 1, 2],
            [0, 2, 1],
            [1, 0, 2],
            [1, 2, 0],
            [2, 0, 1],
            [2, 1, 0],
        ];
        let saturated = Some(CollateralAmount::from_atomic(u64::MAX));
        let cases = [
            (
                AllowanceShape::Selected("500000"),
                Some(CollateralAmount::from_atomic(500_000)),
            ),
            (
                AllowanceShape::SelectedMissing,
                Some(CollateralAmount::ZERO),
            ),
            (AllowanceShape::Selected("not-an-integer"), None),
            (AllowanceShape::MapMissing, None),
            // polymarket.com's unlimited approval, 2^256 - 1, as the CLOB reports it.
            (
                AllowanceShape::Selected(
                    "115792089237316195423570985008687907853269984665640564039457584007913129639935",
                ),
                saturated,
            ),
            (AllowanceShape::Selected("18446744073709551615"), saturated),
            (AllowanceShape::Selected("18446744073709551616"), saturated),
            // Forms the u64 parse already accepted keep their value.
            (
                AllowanceShape::Selected("+500000"),
                Some(CollateralAmount::from_atomic(500_000)),
            ),
            (AllowanceShape::Selected(""), None),
            // 2^256 is not a uint256.
            (
                AllowanceShape::Selected(
                    "115792089237316195423570985008687907853269984665640564039457584007913129639936",
                ),
                None,
            ),
        ];

        for (shape, expected_allowance) in cases {
            for order in response_orders {
                let mut evidence =
                    account_state_fixture(CollateralAmount::from_atomic(1_000_000), observed_at)
                        .evidence;
                let balance = evidence
                    .iter_mut()
                    .find_map(|attempt| match attempt {
                        RawHttpAttempt::Response(response)
                            if response.endpoint_kind == "balance-allowance" =>
                        {
                            Some(response)
                        }
                        RawHttpAttempt::Response(_) | RawHttpAttempt::TransportFailure(_) => None,
                    })
                    .unwrap();
                let body = match shape {
                    AllowanceShape::Selected(allowance) => serde_json::json!({
                        "balance": "1000000",
                        "allowances": { spender.clone(): allowance },
                    }),
                    AllowanceShape::SelectedMissing => serde_json::json!({
                        "balance": "1000000",
                        "allowances": {},
                    }),
                    AllowanceShape::MapMissing => serde_json::json!({
                        "balance": "1000000",
                    }),
                };
                balance.body = serde_json::to_vec(&body).unwrap();
                let ordered_evidence = order
                    .into_iter()
                    .map(|index| evidence[index].clone())
                    .collect::<Vec<_>>();
                let account_id = AccountId::new("account").unwrap();
                let binding = account_binding_fixture(
                    &account_id,
                    "0x1111111111111111111111111111111111111111",
                );
                let request_descriptor_hashes =
                    account_request_descriptor_hashes(&ordered_evidence, &binding);
                let classified = classify_live_account_responses(
                    &ordered_evidence,
                    &spender,
                    &request_descriptor_hashes,
                    None,
                    &binding,
                )
                .unwrap();

                if let Some(expected_allowance) = expected_allowance {
                    assert!(matches!(
                        classified,
                        LiveAccountResponseClassification::State(_)
                    ));
                    let LiveAccountResponseClassification::State(state) = classified else {
                        return;
                    };
                    assert_eq!(state.allowance, expected_allowance);
                    let audit = state.audit().unwrap();
                    verify_account_state(&audit, &binding).unwrap();
                } else {
                    assert!(matches!(
                        classified,
                        LiveAccountResponseClassification::ReadFailure(
                            pe_execution_core::LiveVenueAccountReadError {
                                kind: pe_execution_core::LiveAccountReadFailure::Protocol,
                                ..
                            }
                        )
                    ));
                }
            }
        }
    }

    fn source_envelope(
        receipt: AppendReceipt,
        source_id: &str,
        payload: Vec<u8>,
        received_at: OffsetDateTime,
    ) -> EventEnvelope {
        EventEnvelope {
            seq: receipt.sequence,
            source_id: SourceId(source_id.to_owned()),
            schema_version: 1,
            parser_version: 1,
            observed_at: SourceTimestamp(received_at),
            received_at: ReceivedAt(received_at),
            content_type: ContentType::Json,
            raw_payload_hash: blake3::hash(&payload),
            prev_hash: blake3::Hash::from_bytes([0; 32]),
            this_hash: receipt.this_hash,
            payload,
        }
    }

    fn account_binding_fixture(
        account_id: &AccountId,
        custody_wallet: &str,
    ) -> LiveAccountBindingAudit {
        LiveAccountBindingAudit::new(
            account_id.clone(),
            CredentialBindingIdentity {
                version: 1,
                key_id: "key".to_owned(),
            },
            WalletAddress::from_hex(custody_wallet).unwrap(),
            blake3::hash(account_id.as_str().as_bytes())
                .to_hex()
                .to_string(),
        )
    }

    fn empty_position_evidence(
        first_sequence: u64,
        received_at: OffsetDateTime,
        binding: &LiveAccountBindingAudit,
    ) -> (LivePositionEvidenceAudit, Vec<EventEnvelope>) {
        position_evidence(
            first_sequence,
            received_at,
            binding,
            [b"[]".to_vec(), b"[]".to_vec()],
        )
    }

    fn position_evidence(
        first_sequence: u64,
        received_at: OffsetDateTime,
        binding: &LiveAccountBindingAudit,
        partition_bodies: [Vec<u8>; 2],
    ) -> (LivePositionEvidenceAudit, Vec<EventEnvelope>) {
        let requested_wallet = binding.custody_wallet.clone();
        let receipts = vec![
            fixture_receipt(first_sequence),
            fixture_receipt(first_sequence.checked_add(1).unwrap()),
        ];
        let pages = [false, true]
            .into_iter()
            .zip(receipts)
            .map(|(redeemable, receipt)| LivePositionPageAudit {
                request_identity: format!(
                    "/positions?user={requested_wallet}&sizeThreshold=0&includeArchived=true&limit=500&sortBy=TOKENS&sortDirection=ASC&redeemable={redeemable}&offset=0"
                ),
                receipt,
            })
            .collect::<Vec<_>>();
        let sources = pages
            .iter()
            .zip(partition_bodies)
            .map(|(page, body)| {
                let request =
                    position_request_descriptor(binding, &page.request_identity, 1, 0).unwrap();
                let payload =
                    serde_json::to_vec(&RetainedPositionResponse { request, body }).unwrap();
                let mut envelope = source_envelope(
                    page.receipt,
                    COMPLETE_POSITIONS_SOURCE_ID,
                    payload,
                    received_at,
                );
                envelope.schema_version = COMPLETE_POSITIONS_SCHEMA_VERSION;
                envelope
            })
            .collect();
        (
            LivePositionEvidenceAudit {
                requested_wallet,
                pages,
            },
            sources,
        )
    }

    fn baseline_sources(account_id: &AccountId) -> Vec<EventEnvelope> {
        let binding =
            account_binding_fixture(account_id, "0x1111111111111111111111111111111111111111");
        empty_position_evidence(100, OffsetDateTime::UNIX_EPOCH, &binding).1
    }

    fn fixture_gamma_sources(
        events: &[LiveJournalEvent],
        sources: &[EventEnvelope],
    ) -> Vec<EventEnvelope> {
        let mut rows = BTreeMap::<_, (OffsetDateTime, Vec<serde_json::Value>)>::new();
        for event in events {
            let LiveJournalPayload::AdmissionEvaluated(admission) = &event.payload else {
                continue;
            };
            let evidence = &admission.economic.admission;
            let receipt = evidence.receipts.gamma;
            if sources.iter().any(|source| {
                source.seq == receipt.sequence && source.this_hash == receipt.this_hash
            }) {
                continue;
            }
            let (stamp, markets) = rows
                .entry((receipt.sequence, *receipt.this_hash.as_bytes()))
                .or_insert_with(|| (event.timestamp, Vec::new()));
            *stamp = (*stamp).min(event.timestamp);
            let condition = &evidence.market.condition_id.0;
            if !markets.iter().any(|row| row["conditionId"] == *condition) {
                markets.push(serde_json::json!({
                    "conditionId": condition,
                    "version": "v1",
                    "negRisk": evidence.market.neg_risk,
                    "clobTokenIds": evidence.market.ordered_outcome_token_ids,
                }));
            }
        }
        rows.into_iter()
            .map(|((sequence, hash), (stamp, markets))| {
                source_envelope(
                    AppendReceipt {
                        sequence,
                        this_hash: blake3::Hash::from_bytes(hash),
                    },
                    GAMMA_MARKETS_SOURCE_ID,
                    serde_json::to_vec(&markets).unwrap(),
                    stamp,
                )
            })
            .collect()
    }

    fn derive_with_baseline_evidence(
        account_id: &AccountId,
        events: &[LiveJournalEvent],
        additional_sources: &[EventEnvelope],
    ) -> Result<ProjectionDerivation, ProjectionReducerError> {
        let mut sources = baseline_sources(account_id);
        sources.extend_from_slice(additional_sources);
        sources.extend(fixture_gamma_sources(events, &sources));
        derive_projection_rows_with_sources(account_id, events, &sources)
    }

    fn projection_snapshot(derived: &ProjectionDerivation) -> serde_json::Value {
        serde_json::json!({
            "fills": derived.fills,
            "positions": derived.positions,
            "custody_positions": derived.custody_positions,
            "reserved": derived.reserved,
            "economic_cash": derived.economic_cash,
            "receivable": derived.receivable,
            "latest_free_collateral": derived.latest_free_collateral,
            "latest_reconciled_at": derived.latest_reconciled_at,
            "baseline_equity": derived.baseline_equity,
            "baseline_cutoff_unix": derived.baseline_cutoff_unix,
            "baseline_sequence": derived.baseline_sequence,
            "account_binding": derived.account_binding,
            "daily_marks": derived.daily_marks,
            "realized_closes": derived.realized_closes,
            "validated_prepared_sequences": derived.validated_prepared_sequences,
            "pending_approved_admission_keys": derived.pending_approved_admission_keys,
            "open_exposures": derived.open_exposures.iter().map(|exposure| (
                &exposure.leader_wallet, &exposure.market_id, exposure.debit,
            )).collect::<Vec<_>>(),
            "receivable_by_condition": derived.receivable_by_condition,
        })
    }

    fn derive_with_filtered_source_equivalence(
        account_id: &AccountId,
        events: &[LiveJournalEvent],
        additional_sources: &[EventEnvelope],
        expected_sequences: &[u64],
    ) -> ProjectionDerivation {
        let mut full_sources = baseline_sources(account_id);
        full_sources.extend_from_slice(additional_sources);
        let gamma_sources = fixture_gamma_sources(events, &full_sources);
        let gamma_receipts = gamma_sources
            .iter()
            .map(|source| (source.seq, source.this_hash))
            .collect::<Vec<_>>();
        full_sources.extend(gamma_sources);
        full_sources.push(source_envelope(
            fixture_receipt(240),
            "unreferenced",
            vec![b' '; 16_384],
            OffsetDateTime::UNIX_EPOCH,
        ));
        full_sources.sort_by_key(|source| source.seq);
        let selected = projection_source_receipts(account_id, events);
        let expected = expected_sequences
            .iter()
            .map(|sequence| {
                let receipt = fixture_receipt(*sequence);
                (receipt.sequence, receipt.this_hash)
            })
            .chain(gamma_receipts)
            .collect::<HashSet<_>>();
        assert_eq!(selected, expected);
        let filtered = full_sources
            .iter()
            .filter(|source| selected.contains(&(source.seq, source.this_hash)))
            .cloned()
            .collect::<Vec<_>>();
        assert_eq!(filtered.len(), expected.len());
        assert!(filtered.len() < full_sources.len());
        assert!(filtered.windows(2).all(|pair| pair[0].seq < pair[1].seq));
        let full = derive_projection_rows_with_sources(account_id, events, &full_sources).unwrap();
        let reduced = derive_projection_rows_with_sources(account_id, events, &filtered).unwrap();
        assert_eq!(projection_snapshot(&reduced), projection_snapshot(&full));
        reduced
    }

    fn baseline_event(account_id: &AccountId, seq: u64) -> LiveJournalEvent {
        let cash = CollateralAmount::from_atomic(10_000_000);
        let account_binding =
            account_binding_fixture(account_id, "0x1111111111111111111111111111111111111111");
        let (venue_position_evidence, _) =
            empty_position_evidence(100, OffsetDateTime::UNIX_EPOCH, &account_binding);
        LiveJournalEvent {
            account_id: account_id.clone(),
            seq,
            timestamp: OffsetDateTime::UNIX_EPOCH,
            payload: LiveJournalPayload::AccountPortfolioMarked(Box::new(
                pe_execution_core::AccountPortfolioMarkedAudit {
                    kind: MarkKind::Baseline,
                    cutoff_unix: 0,
                    account_binding: account_binding.clone(),
                    account_state: account_state_fixture_for_binding(
                        cash,
                        OffsetDateTime::UNIX_EPOCH,
                        &account_binding,
                    ),
                    venue_positions: Vec::new(),
                    venue_position_evidence,
                    marked_positions: Vec::new(),
                    prices: Vec::new(),
                    equity: cash,
                },
            )),
        }
    }

    fn rotated_account_binding(account_id: &AccountId) -> LiveAccountBindingAudit {
        LiveAccountBindingAudit::new(
            account_id.clone(),
            CredentialBindingIdentity {
                version: 2,
                key_id: "key-2".to_owned(),
            },
            WalletAddress::from_hex("0x1111111111111111111111111111111111111111").unwrap(),
            blake3::hash(b"rotated-secret-material")
                .to_hex()
                .to_string(),
        )
    }

    /// PASS: a target frozen to a newly rotated credential cannot pass the existing financial-era
    /// Baseline; that order must wait for the next canonical Baseline transition.
    #[test]
    fn new_version_target_requires_a_new_baseline() {
        let account_id = AccountId::new("credential-rotation").unwrap();
        let derived =
            derive_with_baseline_evidence(&account_id, &[baseline_event(&account_id, 0)], &[])
                .unwrap();
        assert!(!baseline_owns_current_binding(
            &derived,
            &rotated_account_binding(&account_id)
        ));
    }

    /// PASS: a same-day credential rotation cannot replace the Baseline's full binding, including
    /// its secret-derived fingerprint, without a new financial era.
    #[test]
    fn same_day_credential_rotation_keeps_the_baseline_binding() {
        let account_id = AccountId::new("same-day-rotation").unwrap();
        let derived =
            derive_with_baseline_evidence(&account_id, &[baseline_event(&account_id, 0)], &[])
                .unwrap();
        let mut same_version_new_secret =
            account_binding_fixture(&account_id, "0x1111111111111111111111111111111111111111");
        same_version_new_secret.credential_fingerprint =
            blake3::hash(b"new-secret").to_hex().to_string();
        assert!(!baseline_owns_current_binding(
            &derived,
            &same_version_new_secret
        ));
    }

    /// PASS: a Daily mark preserves rather than transitions the Baseline binding, so a rotated
    /// target remains blocked across the UTC-day boundary.
    #[test]
    fn daily_boundary_does_not_transition_the_baseline_binding() {
        let account_id = AccountId::new("daily-rotation").unwrap();
        let mut daily = baseline_event(&account_id, 1);
        daily.timestamp = OffsetDateTime::from_unix_timestamp(86_401).unwrap();
        let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut daily.payload else {
            return;
        };
        mark.kind = MarkKind::Daily;
        mark.cutoff_unix = 86_400;
        let derived = derive_with_baseline_evidence(
            &account_id,
            &[baseline_event(&account_id, 0), daily],
            &[],
        )
        .unwrap();
        assert!(!baseline_owns_current_binding(
            &derived,
            &rotated_account_binding(&account_id)
        ));
    }

    fn economic_source_payloads_with_end(
        condition_id: &str,
        scheduled_end_unix: Option<i64>,
        group: Option<&str>,
    ) -> [Vec<u8>; 4] {
        let gamma = serde_json::to_vec(&serde_json::json!([{
            "conditionId": condition_id,
            "version": "v1",
            "active": true,
            "closed": false,
            "acceptingOrders": true,
            "enableOrderBook": true,
            "negRisk": false,
            "outcomes": "[\"Yes\",\"No\"]",
            "clobTokenIds": "[\"123\",\"124\"]",
            "orderPriceMinTickSize": "0.01",
            "orderMinSize": "1",
            "secondsDelay": 0
        }]))
        .unwrap();
        let mut clob_long = serde_json::json!({
            "condition_id": condition_id,
            "active": true,
            "closed": false,
            "accepting_orders": true,
            "enable_order_book": true,
            "minimum_order_size": "1",
            "minimum_tick_size": "0.01",
            "neg_risk": false,
            "seconds_delay": 0,
            "tokens": [
                {"token_id": "123", "outcome": "Yes"},
                {"token_id": "124", "outcome": "No"}
            ]
        });
        if let Some(scheduled_end_unix) = scheduled_end_unix {
            clob_long["end_date_iso"] = serde_json::Value::String(
                OffsetDateTime::from_unix_timestamp(scheduled_end_unix)
                    .unwrap()
                    .format(&time::format_description::well_known::Rfc3339)
                    .unwrap(),
            );
        }
        if let Some(group) = group {
            clob_long["neg_risk_market_id"] = serde_json::json!(group);
        }
        let clob_long = serde_json::to_vec(&clob_long).unwrap();
        let clob_compact = format!(
            r#"{{"c":"{condition_id}","t":[{{"t":"123","o":"Yes"}},{{"t":"124","o":"No"}}],"mts":0.01,"mos":1,"nr":false,"fd":{{"r":0.00024,"e":1,"to":true}}}}"#
        )
        .into_bytes();
        let book = format!(
            r#"{{"market":"{condition_id}","asset_id":"123","asks":[{{"price":"0.80","size":"3.125"}}]}}"#
        )
        .into_bytes();
        [gamma, clob_long, clob_compact, book]
    }

    fn economic_source_payloads(condition_id: &str) -> [Vec<u8>; 4] {
        economic_source_payloads_with_end(condition_id, None, None)
    }

    fn economic_source_envelopes(
        prepared: &pe_execution_core::LiveOrderPreparedAudit,
        received_at: OffsetDateTime,
    ) -> Vec<EventEnvelope> {
        let economic = &prepared.economic;
        let payloads = economic_source_payloads_with_end(
            &economic.market.condition_id.0,
            economic.admission.scheduled_end_unix,
            None,
        );
        let receipts = [
            economic.admission.receipts.gamma,
            economic.admission.receipts.clob_long,
            economic.admission.receipts.clob_compact,
            economic.book_receipt,
        ];
        let source_ids = [
            GAMMA_MARKETS_SOURCE_ID,
            CLOB_LONG_MARKET_SOURCE_ID,
            CLOB_COMPACT_MARKET_SOURCE_ID,
            CLOB_BOOK_SOURCE_ID,
        ];
        let mut sources = receipts
            .into_iter()
            .zip(source_ids)
            .zip(payloads)
            .map(|((receipt, source_id), payload)| {
                source_envelope(receipt, source_id, payload, received_at)
            })
            .collect::<Vec<_>>();
        let observation = economic.observation.as_ref().unwrap();
        let (websocket, rest, _) = activity_payload_pair(
            economic,
            received_at,
            WalletAddress([0xaa; 20]),
            &format!("0x{}", "55".repeat(32)),
        );
        for (receipt, source_id, payload) in [
            (
                observation.source_receipt,
                crate::activity_ingest::ACTIVITY_WS_SOURCE_ID,
                websocket,
            ),
            (
                observation.complete_bound_receipt,
                crate::trade_poller::ACTIVITY_POLL_SOURCE_ID,
                rest,
            ),
        ] {
            let mut envelope = source_envelope(receipt, source_id, payload, received_at);
            envelope.schema_version = pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION;
            envelope.parser_version = pe_source_polymarket_public::ACTIVITY_PARSER_VERSION;
            sources.push(envelope);
        }
        sources
    }

    async fn append_economic_sources(
        state: &FanoutState,
        prepared: &mut pe_execution_core::LiveOrderPreparedAudit,
        account_id: &AccountId,
        received_at: OffsetDateTime,
        copy_policy: Option<crate::bucket_commit::PaperFreshnessPolicy>,
        group: Option<&str>,
    ) {
        let transaction_hash = activity_transaction_hash(&prepared.identity);
        let economic = &mut prepared.economic;
        let mut payloads = economic_source_payloads_with_end(
            &economic.market.condition_id.0,
            economic.admission.scheduled_end_unix,
            group,
        );
        let mut book: serde_json::Value = serde_json::from_slice(&payloads[3]).unwrap();
        book["asset_id"] = serde_json::json!(economic.market.token_id.0);
        payloads[3] = serde_json::to_vec(&book).unwrap();
        let source_ids = [
            GAMMA_MARKETS_SOURCE_ID,
            CLOB_LONG_MARKET_SOURCE_ID,
            CLOB_COMPACT_MARKET_SOURCE_ID,
            CLOB_BOOK_SOURCE_ID,
        ];
        let mut receipts = Vec::new();
        for (source_id, payload) in source_ids.into_iter().zip(payloads.iter()) {
            receipts.push(
                state
                    .config
                    .source_log
                    .append(EnvelopeIn {
                        source_id: SourceId(source_id.to_owned()),
                        schema_version: 1,
                        parser_version: 1,
                        observed_at: SourceTimestamp(received_at),
                        received_at: ReceivedAt(received_at),
                        content_type: ContentType::Json,
                        payload: payload.clone(),
                    })
                    .await
                    .unwrap(),
            );
        }
        economic.admission.receipts = AdmissionReceipts {
            gamma: receipts[0],
            clob_long: receipts[1],
            clob_compact: receipts[2],
        };
        economic.book_receipt = receipts[3];
        economic.admission.market.observed_at_unix = received_at.unix_timestamp();
        economic.admission.settlement.observed_at_unix = received_at.unix_timestamp();
        economic.admission.settlement.raw_evidence_hash =
            blake3::hash(&payloads[1]).to_hex().to_string();
        let (websocket, rest, _) = activity_payload_pair(
            economic,
            received_at,
            WalletAddress([0xaa; 20]),
            &transaction_hash,
        );
        let mut observation_receipts = Vec::new();
        for (source_id, payload) in [
            (crate::activity_ingest::ACTIVITY_WS_SOURCE_ID, websocket),
            (crate::trade_poller::ACTIVITY_POLL_SOURCE_ID, rest),
        ] {
            let schema_version = if copy_policy.is_some()
                && source_id == crate::trade_poller::ACTIVITY_POLL_SOURCE_ID
            {
                crate::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION
            } else {
                pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION
            };
            observation_receipts.push(
                state
                    .config
                    .source_log
                    .append(EnvelopeIn {
                        source_id: SourceId(source_id.to_owned()),
                        schema_version,
                        parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                        observed_at: SourceTimestamp(received_at),
                        received_at: ReceivedAt(received_at),
                        content_type: ContentType::Json,
                        payload,
                    })
                    .await
                    .unwrap(),
            );
        }
        let _ = bind_activity_observation_with_transaction(
            prepared,
            account_id,
            observation_receipts[0],
            observation_receipts[1],
            received_at,
            received_at,
            &transaction_hash,
        );
        record_observation_continuation(state, prepared, received_at, copy_policy).await;
    }

    async fn record_observation_continuation(
        state: &FanoutState,
        prepared: &pe_execution_core::LiveOrderPreparedAudit,
        source_time: OffsetDateTime,
        copy_policy: Option<crate::bucket_commit::PaperFreshnessPolicy>,
    ) {
        let observation = prepared.economic.observation.as_ref().unwrap();
        let complete_bound = state
            .config
            .source_receipts
            .source_envelope(observation.complete_bound_receipt)
            .unwrap();
        let page = activity_page_fixture(
            observation.complete_bound_receipt,
            &complete_bound.payload,
            Some(source_time.unix_timestamp().saturating_sub(1)),
            source_time.unix_timestamp(),
            0,
            complete_bound.received_at.0,
        );
        let continuation =
            observation_continuation(prepared, &[complete_bound.payload.as_slice()], vec![page]);
        let continuation = if let Some(policy) = copy_policy {
            let mut facts = continuation.facts;
            facts.paper_freshness_policy = Some(policy);
            let pages = serde_json::from_value::<
                Vec<pe_source_polymarket_public::ReconciliationPageEvidence>,
            >(facts.decision_inputs["pages"].clone())
            .unwrap();
            let occurrence = &continuation.page_occurrences[0];
            let binding = crate::bucket_commit::ObservationBinding {
                counterpart_basis_receipt: None,
                frame_admission_receipt: None,
                stream_group_id: facts.source_trade_id.clone(),
                stream_receipt: observation.source_receipt,
                history_group_id: facts.source_trade_id.clone(),
                semantic_revision: facts.semantic_revision.clone(),
                page_raw_hash: occurrence.raw_hash.clone(),
                page_occurrence_index: 0,
                identity_provenance: None,
                identity_receipt: None,
            };
            let payload = crate::bucket_commit::activity_read_commitment_payload_v2(
                facts.wallet,
                facts.decision_inputs["fixed_end"].as_i64().unwrap(),
                &continuation.page_occurrences,
                &pages,
                &[binding],
            )
            .unwrap();
            let receipt = state
                .config
                .source_log
                .append(EnvelopeIn {
                    source_id: SourceId(
                        crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID.to_owned(),
                    ),
                    schema_version: crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SCHEMA_VERSION,
                    parser_version: crate::bucket_commit::ACTIVITY_READ_COMMITMENT_PARSER_VERSION,
                    observed_at: SourceTimestamp(source_time),
                    received_at: ReceivedAt(source_time),
                    content_type: ContentType::Json,
                    payload,
                })
                .await
                .unwrap();
            DecisionContinuationV3::new(
                facts,
                continuation.observed_source_receipt,
                continuation.page_occurrences,
                Some(crate::bucket_commit::ActivityReadCommitmentReceipt::BindingsV2(receipt)),
            )
            .current_paper()
        } else if complete_bound.schema_version
            == pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION
        {
            DecisionContinuationV3::new(
                continuation.facts,
                continuation.observed_source_receipt,
                continuation.page_occurrences,
                None,
            )
        } else {
            continuation
        };
        let frozen_inputs_json = serde_json::to_string(&continuation).unwrap();
        state
            .config
            .paper_state
            .commit_activity_bucket(&pe_paper_state::ActivityBucketCommit {
                scope_drops: Vec::new(),
                observation_retirements: Vec::new(),
                unfenced_revisions: Vec::new(),
                scope_drop_boundary_unix: None,
                wallet: continuation.facts.wallet,
                source_epoch: continuation.facts.source_epoch,
                dispositions: vec![pe_paper_state::ActivityDispositionRecord {
                    source_trade_id: continuation.facts.source_trade_id.clone(),
                    transaction_hash: continuation.facts.transaction_hash.clone(),
                    wallet: continuation.facts.wallet,
                    source_epoch: continuation.facts.source_epoch,
                    semantic_revision: continuation.facts.semantic_revision.clone(),
                    activity_type: "trade".to_owned(),
                    disposition: "decision_pending".to_owned(),
                    proof_json: pe_position_ledger::AppliedEffect {
                        effect: pe_position_ledger::LedgerEffect::Trade {
                            market_id: continuation.facts.market_id.clone(),
                            outcome_id: continuation.facts.outcome_id,
                            side: continuation.facts.side,
                            amount: continuation.facts.share_amount,
                            price: continuation.facts.price,
                        },
                        clamped_residual: None,
                    }
                    .to_document()
                    .unwrap(),
                    no_copy: None,
                }],
                leader_positions: Vec::new(),
                gate_results: Vec::new(),
                history_effects: Vec::new(),
                history_status: None,
                pending: vec![pe_paper_state::DecisionPendingRecord {
                    source_trade_id: continuation.facts.source_trade_id.clone(),
                    semantic_revision: continuation.facts.semantic_revision.clone(),
                    wallet: continuation.facts.wallet,
                    source_epoch: continuation.facts.source_epoch,
                    frozen_inputs_json,
                    updated_at_unix: source_time.unix_timestamp(),
                }],
                fence: None,
                reanchor: None,
                advance_cursor: false,
            })
            .unwrap();
    }

    fn finality_prepared() -> Box<pe_execution_core::LiveOrderPreparedAudit> {
        let identity = projection_identity("dispatch-finality");
        let condition_id = PolymarketConditionId(format!("0x{}", "77".repeat(32)));
        let token_id = pe_core_types::PolymarketTokenId("123".to_owned());
        let gamma_receipt = fixture_receipt(1);
        let clob_long_receipt = fixture_receipt(2);
        let clob_compact_receipt = fixture_receipt(3);
        let book_receipt = fixture_receipt(4);
        let clob_long_payload = economic_source_payloads(&condition_id.0)[1].clone();
        let market = pe_execution_core::LiveMarketEvidenceAudit {
            condition_id: condition_id.clone(),
            ordered_outcome_token_ids: [
                token_id.clone(),
                pe_core_types::PolymarketTokenId("124".to_owned()),
            ],
            neg_risk: false,
            minimum_tick_size: Price(dec!(0.01)),
            minimum_order_size: ShareAmount::from_atomic(1_000_000),
            observed_at_unix: 0,
            schema_version: 1,
            parser_version: 1,
            freshness_window_secs: 60,
        };
        let admission = LiveAdmissionArtifactAudit {
            market,
            settlement: pe_resolver_card::VenueSettlementRecord {
                schema_version: pe_resolver_card::VENUE_SETTLEMENT_SCHEMA_VERSION,
                condition_id: condition_id.clone(),
                status: pe_resolver_card::VenueResolutionStatus::Unresolved,
                raw_evidence_hash: blake3::hash(&clob_long_payload).to_hex().to_string(),
                source_timestamp_unix: None,
                observed_at_unix: 0,
                parser_version: 1,
                freshness_window_secs: 60,
            },
            fee_schedule: pe_venue_polymarket::CompactFeeSchedule::Taker {
                rate: dec!(0.00024),
            },
            scheduled_end_unix: None,
            receipts: pe_execution_core::AdmissionReceipts {
                gamma: gamma_receipt,
                clob_long: clob_long_receipt,
                clob_compact: clob_compact_receipt,
            },
        };
        let ladder = LadderPlanAudit {
            used_asks: vec![pe_execution_core::LadderAskAudit {
                price: Price(dec!(0.80)),
                shares: ShareAmount::from_atomic(3_125_000),
            }],
            best_ask: Price(dec!(0.80)),
            limit_price: Price(dec!(0.80)),
            minimum_shares: ShareAmount::from_atomic(3_125_000),
            principal: CollateralAmount::from_atomic(2_500_000),
        };
        let cash = CollateralAmount::from_atomic(10_000_000);
        let economic = EconomicPrepared {
            version: ECONOMIC_PREPARED_VERSION,
            market: MarketSelection {
                condition_id: condition_id.clone(),
                outcome_index: 0,
                token_id: token_id.clone(),
                side: Side::Buy,
                market_id: condition_id.0.clone(),
            },
            admission,
            ladder,
            book_receipt,
            observation: None,
            sizing: SizingAudit {
                mode: SizingModeAudit::Dollar {
                    usd: dec!(2.500121),
                },
                budget: CollateralAmount::from_atomic(2_500_121),
                principal: CollateralAmount::from_atomic(2_500_000),
                minimum_shares: ShareAmount::from_atomic(3_125_000),
                expected_shares: ShareAmount::from_atomic(3_125_000),
                expected_vwap: Price(dec!(0.8)),
                all_in_price: Price(dec!(0.8000384)),
                slippage_rate: Decimal::ZERO,
            },
            fee: FeeAudit {
                schedule: pe_venue_polymarket::CompactFeeSchedule::Taker {
                    rate: dec!(0.00024),
                },
                expected_fee: CollateralAmount::from_atomic(120),
                reserve: CollateralAmount::from_atomic(120),
            },
            risk: RiskAudit {
                financial_prefix: gamma_receipt,
                snapshot: RiskSnapshot {
                    leader_exposure_bps: BasisPoints(0),
                    market_exposure_bps: BasisPoints(0),
                    family_exposure_bps: BasisPoints(0),
                    total_copy_exposure_bps: BasisPoints(0),
                    intraday_pnl_bps: BasisPoints(0),
                    rolling_7d_pnl_bps: BasisPoints(0),
                    absolute_pnl_bps: BasisPoints(0),
                    copy_latency_kill_switch_active: false,
                    proposed_trade_bps: BasisPoints(0),
                    per_trade_cap_bps: 25,
                    drawdown_policy: pe_risk_engine::DrawdownPolicy::Stops,
                    concentration_caps: None,
                },
                decision: RiskDecisionAudit::Approved,
                price_receipts: Vec::new(),
                evaluated_at_unix_ms: 0,
            },
            balance: BalanceAudit {
                cash_before: cash,
                worst_case_debit: CollateralAmount::from_atomic(2_500_120),
                price_impact_cap_bps: 100,
                chase_ceiling: Price(dec!(0.80)),
                band_floor: Price(dec!(0.01)),
                band_ceiling_exclusive: Price(dec!(0.99)),
            },
            applied_configuration_hash: identity.config_hash.clone(),
        };
        let mut audit = Box::new(pe_execution_core::LiveOrderPreparedAudit {
            identity,
            frozen_binding: CredentialBindingIdentity {
                version: 1,
                key_id: "key".to_owned(),
            },
            economic,
            account_state: account_state_fixture(cash, OffsetDateTime::UNIX_EPOCH),
            prepared: pe_venue_polymarket::PreparedPolymarketBuy {
                condition_id,
                outcome_id: OutcomeId(0),
                token_id,
                maker: "0x1111111111111111111111111111111111111111".to_owned(),
                signer: "0x1111111111111111111111111111111111111111".to_owned(),
                funder: "0x1111111111111111111111111111111111111111".to_owned(),
                verifying_contract: pe_venue_polymarket::CTF_EXCHANGE_V2.to_string(),
                spender: pe_venue_polymarket::CTF_EXCHANGE_V2.to_string(),
                exchange_domain_version: 2,
                neg_risk: false,
                side: "BUY".to_owned(),
                salt: "1".to_owned(),
                timestamp_ms: 1,
                expiration: "0".to_owned(),
                maker_collateral: CollateralAmount::from_atomic(2_500_000),
                taker_shares: ShareAmount::from_atomic(3_125_000),
                limit_price: Price(dec!(0.80)),
                minimum_tick_size: Price(dec!(0.01)),
                signature_type: 3,
                order_type: "FOK".to_owned(),
                post_only: false,
                defer_exec: false,
                metadata: format!("0x{}", "00".repeat(32)),
                builder: format!("0x{}", "00".repeat(32)),
                order_hash: String::new(),
                post_body_hash: "post".to_owned(),
                sdk_version: "test".to_owned(),
                sdk_archive_sha256: "test".to_owned(),
                metadata_hashes: Vec::new(),
                worst_case_debit: CollateralAmount::from_atomic(2_500_120),
            },
        });
        audit.prepared.order_hash = audit
            .prepared
            .recompute_buy_hash(PolymarketBuyRoute::Ctf)
            .unwrap();
        audit
    }

    fn standard_order_receipt() -> Vec<u8> {
        let mut receipt: serde_json::Value = serde_json::from_slice(include_bytes!(
            "../../venue-polymarket/tests/fixtures/receipts/standard_v2.json"
        ))
        .unwrap();
        receipt["result"]["logs"][0]["topics"][1] =
            serde_json::json!(finality_prepared().prepared.order_hash);
        serde_json::to_vec(&receipt).unwrap()
    }

    fn approved_admission(
        prepared: &pe_execution_core::LiveOrderPreparedAudit,
    ) -> Box<pe_execution_core::LiveAdmissionEvaluationAudit> {
        Box::new(pe_execution_core::LiveAdmissionEvaluationAudit {
            identity: prepared.identity.clone(),
            frozen_binding: prepared.frozen_binding.clone(),
            current_binding: prepared.frozen_binding.clone(),
            requested_mode: LiveControlMode::LiveTiny,
            effective_mode: LiveControlMode::LiveTiny,
            economic: prepared.economic.clone(),
            account_state: Some(prepared.account_state.clone()),
            account_read_failure_evidence: Vec::new(),
            account_read_failure_request_descriptor_hashes: Vec::new(),
            account_read_failure_evidence_hashes: Vec::new(),
            verdict: pe_execution_core::LiveAdmissionVerdict::Approved,
        })
    }

    fn approved_admission_event(
        account_id: &AccountId,
        prepared: &pe_execution_core::LiveOrderPreparedAudit,
        seq: u64,
        timestamp: OffsetDateTime,
    ) -> LiveJournalEvent {
        let mut admission = approved_admission(prepared);
        admission.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for(&admission.identity.dispatch_id, account_id);
        LiveJournalEvent {
            account_id: account_id.clone(),
            seq,
            timestamp,
            payload: LiveJournalPayload::AdmissionEvaluated(admission),
        }
    }

    fn append_approved_admission(
        journal: &LiveJournal,
        account_id: &AccountId,
        prepared: &pe_execution_core::LiveOrderPreparedAudit,
        timestamp: OffsetDateTime,
    ) {
        let mut admission = approved_admission(prepared);
        admission.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for(&admission.identity.dispatch_id, account_id);
        journal
            .append(
                account_id.clone(),
                timestamp,
                LiveJournalPayload::AdmissionEvaluated(admission),
            )
            .unwrap();
    }

    async fn append_recovery_baseline(
        state: &FanoutState,
        account_id: &AccountId,
        now: OffsetDateTime,
        equity: CollateralAmount,
    ) -> pe_execution_core::LiveAccountStateAudit {
        let cash = CollateralAmount::from_atomic(10_000_000);
        let binding =
            account_binding_fixture(account_id, "0x1111111111111111111111111111111111111111");
        let (mut position_evidence, source_envelopes) = empty_position_evidence(0, now, &binding);
        for (page, envelope) in position_evidence.pages.iter_mut().zip(source_envelopes) {
            page.receipt = state
                .config
                .source_log
                .append(EnvelopeIn {
                    source_id: envelope.source_id,
                    schema_version: envelope.schema_version,
                    parser_version: envelope.parser_version,
                    observed_at: envelope.observed_at,
                    received_at: envelope.received_at,
                    content_type: envelope.content_type,
                    payload: envelope.payload,
                })
                .await
                .unwrap();
        }
        let account_state = account_state_fixture_for_binding(cash, now, &binding);
        state
            .config
            .journal
            .append(
                account_id.clone(),
                now,
                LiveJournalPayload::AccountPortfolioMarked(Box::new(
                    pe_execution_core::AccountPortfolioMarkedAudit {
                        kind: MarkKind::Baseline,
                        cutoff_unix: now.unix_timestamp(),
                        account_binding: binding,
                        account_state: account_state.clone(),
                        venue_positions: Vec::new(),
                        venue_position_evidence: position_evidence,
                        marked_positions: Vec::new(),
                        prices: Vec::new(),
                        equity,
                    },
                )),
            )
            .unwrap();
        account_state
    }

    async fn append_recovery_filled_position(
        state: &FanoutState,
        account_id: &AccountId,
        account_state: &pe_execution_core::LiveAccountStateAudit,
        now: OffsetDateTime,
    ) -> (Vec<LiveJournalEvent>, ProjectionDerivation) {
        let mut prior = finality_prepared();
        prior.identity = projection_identity("recovery-risk-prior");
        prior.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for(&prior.identity.dispatch_id, account_id);
        prior.account_state = account_state.clone();
        prior.economic.admission.market.observed_at_unix = now.unix_timestamp();
        prior.economic.admission.settlement.observed_at_unix = now.unix_timestamp();
        prior.economic.admission.scheduled_end_unix = now.unix_timestamp().checked_add(300);
        bind_empty_live_risk_to_paper_prefix(state, &mut prior, now);
        append_economic_sources(state, &mut prior, account_id, now, None, None).await;
        append_approved_admission(state.config.journal.as_ref(), account_id, &prior, now);
        let prepared = state
            .config
            .journal
            .append(
                account_id.clone(),
                now,
                LiveJournalPayload::OrderPrepared(prior.clone().into()),
            )
            .unwrap();
        let matched = finality_matched_event(account_id, &prior, 0, now);
        state
            .config
            .journal
            .append(account_id.clone(), now, matched.payload)
            .unwrap();
        let fill = finalized_fill_event(account_id, &prior, 0, prepared.seq);
        state
            .config
            .journal
            .append(account_id.clone(), now, fill.payload)
            .unwrap();

        let events = replay_live_account(state, account_id).unwrap();
        let sources =
            source_envelopes_for_live_events(&state.config.source_receipts, &events).unwrap();
        let derived = derive_projection_rows_with_sources(account_id, &events, &sources).unwrap();
        (events, derived)
    }

    async fn stage_recoverable_approved(
        state: &mut FanoutState,
        now: OffsetDateTime,
        risk_price_receipt: Option<AppendReceipt>,
    ) -> (
        pe_execution_core::live_journal::ApprovedAdmissionRecoveryEntry,
        pe_venue_polymarket::PreparedPolymarketBuy,
    ) {
        stage_recoverable_approved_with_copy_policy(
            state,
            now,
            risk_price_receipt,
            false,
            None,
            0,
            None,
        )
        .await
    }

    async fn stage_recoverable_approved_with_copy_policy(
        state: &mut FanoutState,
        now: OffsetDateTime,
        risk_price_receipt: Option<AppendReceipt>,
        wire_two: bool,
        copy_policy: Option<crate::bucket_commit::PaperFreshnessPolicy>,
        outcome: u8,
        group: Option<&str>,
    ) -> (
        pe_execution_core::live_journal::ApprovedAdmissionRecoveryEntry,
        pe_venue_polymarket::PreparedPolymarketBuy,
    ) {
        let account_id = AccountId::new("acct").unwrap();
        stage(
            state.config.paper_state.as_ref(),
            "dispatch-finality",
            now.unix_timestamp(),
            &["acct"],
        );
        let mut prepared = finality_prepared();
        prepared.economic.market.outcome_index = outcome;
        prepared.economic.market.token_id =
            prepared.economic.admission.market.ordered_outcome_token_ids[usize::from(outcome)]
                .clone();
        prepared
            .identity
            .fill_projection
            .as_mut()
            .unwrap()
            .outcome_id = i64::from(outcome);
        prepared.prepared.outcome_id = OutcomeId(u16::from(outcome));
        prepared.prepared.token_id = prepared.economic.market.token_id.clone();
        if wire_two {
            prepared.economic.version =
                pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION;
            prepared.economic.balance.chase_ceiling = Price::ONE;
        }
        prepared.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for("dispatch-finality", &account_id);
        prepared.account_state = append_recovery_baseline(
            state,
            &account_id,
            now,
            CollateralAmount::from_atomic(10_000_000),
        )
        .await;
        prepared.economic.admission.market.observed_at_unix = now.unix_timestamp();
        prepared.economic.admission.settlement.observed_at_unix = now.unix_timestamp();
        prepared.economic.admission.scheduled_end_unix = now.unix_timestamp().checked_add(300);
        prepared.economic.risk.evaluated_at_unix_ms = unix_millis_i64(now);
        prepared.economic.risk.price_receipts.clear();
        let _ = bind_activity_observation(
            &mut prepared,
            &account_id,
            fixture_receipt(5),
            fixture_receipt(6),
            now,
            now,
        );
        if let Some(price_receipt) = risk_price_receipt {
            let (events, derived) =
                append_recovery_filled_position(state, &account_id, &prepared.account_state, now)
                    .await;
            let cash =
                CollateralAmount::from_decimal_exact(derived.economic_cash.unwrap()).unwrap();
            prepared.economic.balance.cash_before = cash;
            let binding = derived.account_binding.as_ref().unwrap();
            prepared.account_state = account_state_fixture_for_binding(cash, now, binding);
            let mut sources =
                source_envelopes_for_live_events(&state.config.source_receipts, &events).unwrap();
            sources.push(
                state
                    .config
                    .source_receipts
                    .source_envelope(price_receipt)
                    .unwrap(),
            );
            sources.sort_by_key(|source| source.seq);
            let mids = replay_live_risk_prices(
                &derived.positions,
                &[price_receipt],
                unix_millis_i64(now),
                &sources,
                Some(&state.config.source_receipts),
            )
            .unwrap();
            let paper_frames = state.config.paper_log.snapshot().unwrap();
            let projection = prepared.identity.fill_projection.as_ref().unwrap();
            prepared.economic.risk = compose_live_risk_audit(
                &derived,
                &paper_era_at_evaluation(&paper_frames, unix_millis_i64(now)).unwrap(),
                &mids,
                &[price_receipt],
                now,
                LiveRiskProposal {
                    leader_wallet: Some(projection.leader_wallet.clone()),
                    market_id: Some(projection.market_id.clone()),
                    proposed_debit: prepared.economic.balance.worst_case_debit,
                    per_trade_cap_bps: 10_000,
                    drawdown_policy: pe_risk_engine::DrawdownPolicy::Stops,
                },
            )
            .unwrap();
        } else {
            bind_empty_live_risk_to_paper_prefix(state, &mut prepared, now);
        }
        append_economic_sources(state, &mut prepared, &account_id, now, copy_policy, group).await;
        // The fake venue returns this prepared order verbatim; the resume path requires it to
        // match the request derived from the admission (ladder debit and identity hashes).
        prepared.prepared.order_hash = prepared
            .prepared
            .recompute_buy_hash(PolymarketBuyRoute::Ctf)
            .unwrap();
        prepared.prepared.worst_case_debit = prepared.prepared.maker_collateral;
        prepared.prepared.metadata_hashes = prepared.identity.evidence_hashes.clone();
        append_approved_admission(state.config.journal.as_ref(), &account_id, &prepared, now);
        let mut inventory = verified_recovery_inventory(state).unwrap();
        let pending = inventory.approved_admissions.remove(0);
        (pending, prepared.prepared)
    }

    /// PASS: the receipt-bearing recovery fixture has one strictly verified Approved candidate
    /// and one open position on the market covered by its Gamma price receipt.
    /// FAIL: service-tier recovery verification or strict projection derivation rejects the
    /// staged journal, or the staged position and price market differ.
    #[tokio::test]
    async fn stage_recoverable_approved_with_price_is_strictly_replayable() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        let mut state = fanout_state(&dir, db, snapshot, "http://127.0.0.1:9", None);
        let (price_receipt, condition_id) = append_recovery_risk_price(&state, now).await;

        let _ = stage_recoverable_approved(&mut state, now, Some(price_receipt)).await;

        let inventory = verified_recovery_inventory(&state).unwrap();
        assert_eq!(inventory.approved_admissions.len(), 1);
        assert_eq!(
            inventory.approved_admissions[0]
                .admission
                .economic
                .risk
                .price_receipts,
            vec![price_receipt]
        );
        let account_id = AccountId::new("acct").unwrap();
        let events = replay_live_account(&state, &account_id).unwrap();
        let derived = derive_projection_rows_for_state(&state, &account_id, &events).unwrap();
        assert_eq!(derived.positions.len(), 1);
        assert_eq!(derived.positions[0].market_id, condition_id);
    }

    #[tokio::test]
    async fn approved_wire_one_recovery_stays_pending_without_a_replayable_deadline() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
        let policy = crate::bucket_commit::PaperFreshnessPolicy {
            activity_ws_enabled: true,
            copy_latency_budget_secs: 120,
        };
        let (pending, _) = stage_recoverable_approved_with_copy_policy(
            &mut state,
            now,
            None,
            false,
            Some(policy),
            0,
            None,
        )
        .await;
        assert_eq!(
            pending.admission.economic.version,
            pe_execution_core::economic::ECONOMIC_PREPARED_VERSION
        );
        assert!(approved_recovery_copy_deadline(&state, &pending).is_err());

        run_recovery_pass(&mut state, || now, true).await.unwrap();

        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
        assert_eq!(target.state, "pending");
        let events = replay_live_account(&state, &pending.account_id).unwrap();
        assert!(!events.iter().any(|event| matches!(
            event.payload,
            LiveJournalPayload::OrderPrepared(_) | LiveJournalPayload::OrderPosted(_)
        )));
    }

    #[tokio::test]
    async fn approved_wire_two_recovery_passes_deadline_and_replays_expiry() {
        for expired in [false, true] {
            let posts = Arc::new(AtomicUsize::new(0));
            let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let mut snapshot = armed_snapshot("acct");
            snapshot.fetched_at_unix = Some(now.unix_timestamp());
            let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
            let policy = crate::bucket_commit::PaperFreshnessPolicy {
                activity_ws_enabled: true,
                copy_latency_budget_secs: 120,
            };
            let (pending, prepared) = stage_recoverable_approved_with_copy_policy(
                &mut state,
                now,
                None,
                true,
                Some(policy),
                0,
                None,
            )
            .await;
            let deadline = approved_recovery_copy_deadline(&state, &pending).unwrap();
            assert_eq!(deadline, Some(now + time::Duration::seconds(120)));
            let app = Router::new()
                .route("/order", post(count_order_post))
                .route("/v2/positions", get(empty_positions))
                .with_state(posts.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let account_state =
                venue_account_state_from_audit(pending.admission.account_state.as_ref().unwrap());
            let binding = account_binding_fixture(
                &pending.account_id,
                "0x1111111111111111111111111111111111111111",
            );
            state.config.data_base_url = format!("http://{address}");
            let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
            let post_deadlines = Arc::new(Mutex::new(Vec::new()));
            let venue = RecoveryPostVenue {
                client: reqwest::Client::new(),
                order_url: format!("http://{address}/order"),
                prepared,
                observed_at: if expired {
                    now + time::Duration::seconds(120) + time::Duration::nanoseconds(1)
                } else {
                    now
                },
                prepare_clock_millis: None,
                prepare_advance_millis: 0,
                post_attempts: None,
                post_deadlines: Some(post_deadlines.clone()),
                account_state: Some(account_state.clone()),
                prepare_barrier: None,
                prepare_release: None,
            };
            let context = RecoveryVenueContext {
                venue: &venue,
                account_binding: &binding,
                custody_wallet: "0x1111111111111111111111111111111111111111",
            };
            assert!(
                !resume_approved_with_venue(
                    &mut state,
                    &target,
                    pending,
                    RecoveryExecutionState {
                        mode: LiveModeSnapshot {
                            requested: LiveControlMode::LiveTiny,
                            effective: LiveControlMode::LiveTiny,
                        },
                        account_state,
                        binding: CredentialBindingIdentity {
                            version: 1,
                            key_id: "key".to_owned(),
                        },
                    },
                    deadline,
                    &context,
                    || now,
                )
                .await
                .unwrap()
            );
            assert_eq!(*post_deadlines.lock().unwrap(), vec![deadline]);
            assert_eq!(posts.load(Ordering::SeqCst), usize::from(!expired));
            let events = replay_live_account(&state, &AccountId::new("acct").unwrap()).unwrap();
            assert_eq!(
                events
                    .iter()
                    .filter(|event| matches!(event.payload, LiveJournalPayload::OrderPosted(_)))
                    .count(),
                usize::from(!expired)
            );
            assert_eq!(events.iter().filter(|event| matches!(
            &event.payload,
            LiveJournalPayload::OrderPreparationFailed(failed)
                if failed.failure == pe_execution_core::LiveOrderPreparationFailure::PrePostCopyExpired
        )).count(), usize::from(expired));
            assert!(
                derive_projection_rows_for_state(&state, &AccountId::new("acct").unwrap(), &events)
                    .is_ok()
            );
        }
    }

    /// PASS: a post-Baseline Approved admission with legacy `None` observation fails strict
    /// recovery inventory before preparation and leaves the journal with zero order POST facts.
    /// FAIL: current-era recovery treats the readable legacy shape as executable work.
    #[tokio::test]
    async fn current_recovery_rejects_missing_observation_before_post() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let mut state = fanout_state(
            &dir,
            db.clone(),
            armed_snapshot("acct"),
            "http://127.0.0.1:9",
            None,
        );
        let account_id = AccountId::new("acct").unwrap();
        stage(
            state.config.paper_state.as_ref(),
            "dispatch-finality",
            now.unix_timestamp(),
            &["acct"],
        );
        let mut prepared = finality_prepared();
        prepared.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for(&prepared.identity.dispatch_id, &account_id);
        prepared.account_state = append_recovery_baseline(
            &state,
            &account_id,
            now,
            CollateralAmount::from_atomic(10_000_000),
        )
        .await;
        prepared.economic.admission.scheduled_end_unix = now.unix_timestamp().checked_add(300);
        prepared.economic.risk.evaluated_at_unix_ms = unix_millis_i64(now);
        bind_empty_live_risk_to_paper_prefix(&state, &mut prepared, now);
        append_economic_sources(&state, &mut prepared, &account_id, now, None, None).await;
        prepared.economic.observation = None;
        append_approved_admission(state.config.journal.as_ref(), &account_id, &prepared, now);

        assert!(verified_recovery_inventory(&state).is_err());
        assert!(run_recovery_pass(&mut state, || now, true).await.is_err());
        let events = replay_live_account(&state, &account_id).unwrap();
        assert!(!events.iter().any(|event| matches!(
            event.payload,
            LiveJournalPayload::OrderPrepared(_) | LiveJournalPayload::OrderPosted(_)
        )));
        assert_eq!(
            db.dispatch_targets("dispatch-finality").unwrap()[0].state,
            "pending"
        );
    }

    /// PASS: two Approved facts for one account/dispatch conflict before any recovery
    /// preparation, even when the second carries a different nonempty idempotency key.
    /// FAIL: recovery prepares or posts for either duplicate, or accepts the second key as a
    /// distinct dispatch.
    #[tokio::test]
    async fn duplicate_dispatch_admissions_stop_recovery_before_preparation() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        let mut state = fanout_state(&dir, db, snapshot, "http://127.0.0.1:9", None);
        let (pending, _) = stage_recoverable_approved(&mut state, now, None).await;
        let mut duplicate = pending.admission;
        duplicate.identity.idempotency_key = "different-nonempty-key".to_owned();
        state
            .config
            .journal
            .append(
                pending.account_id.clone(),
                now,
                LiveJournalPayload::AdmissionEvaluated(duplicate),
            )
            .unwrap();

        assert!(matches!(
            verified_recovery_inventory(&state),
            Err(FanoutError::LiveState(LiveStateError::Rejected(_)))
        ));
        assert!(
            replay_live_account(&state, &pending.account_id)
                .unwrap()
                .iter()
                .all(|event| !matches!(event.payload, LiveJournalPayload::OrderPrepared(_)))
        );
    }

    fn finality_matched(
        prepared: &pe_execution_core::LiveOrderPreparedAudit,
        transaction_hash: String,
    ) -> LiveOrderReconciliationAudit {
        LiveOrderReconciliationAudit {
            identity: prepared.identity.clone(),
            order_hash: prepared.prepared.order_hash.clone(),
            source: LiveReconciliationSource::PostResponse,
            outcome: LiveJournalOrderOutcome::Matched {
                venue_order_id: "venue-order".to_owned(),
                transaction_hashes: vec![transaction_hash],
                executed: None,
            },
            evidence: Vec::new(),
            evidence_hashes: Vec::new(),
        }
    }

    fn finality_matched_event(
        account_id: &AccountId,
        prepared: &pe_execution_core::LiveOrderPreparedAudit,
        seq: u64,
        timestamp: OffsetDateTime,
    ) -> LiveJournalEvent {
        LiveJournalEvent {
            account_id: account_id.clone(),
            seq,
            timestamp,
            payload: LiveJournalPayload::OrderReconciled(Arc::new(finality_matched(
                prepared,
                format!("0x{}", "11".repeat(32)),
            ))),
        }
    }

    /// PASS: a terminal reconciliation cannot release a reservation unless every Prepared
    /// identity field, order hash, account envelope, and source/outcome pairing match.
    #[test]
    fn terminal_reconciliation_requires_the_exact_prepared_fact() {
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let mut wrong_identity = prepared.identity.clone();
        wrong_identity.quote_id = "different-quote".to_owned();
        let events = vec![
            baseline_event(&account_id, 1),
            approved_admission_event(&account_id, &prepared, 2, OffsetDateTime::UNIX_EPOCH),
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 3,
                timestamp: OffsetDateTime::UNIX_EPOCH,
                payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            },
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 4,
                timestamp: OffsetDateTime::UNIX_EPOCH,
                payload: LiveJournalPayload::OrderReconciled(Arc::new(
                    LiveOrderReconciliationAudit {
                        identity: wrong_identity,
                        order_hash: prepared.prepared.order_hash.clone(),
                        source: LiveReconciliationSource::PostResponse,
                        outcome: LiveJournalOrderOutcome::Killed {
                            venue_order_id: None,
                        },
                        evidence: Vec::new(),
                        evidence_hashes: Vec::new(),
                    },
                )),
            },
        ];
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &events, &[]),
            Err(ProjectionReducerError::IdentityConflict)
        ));

        let mut wrong_pair = events;
        if let LiveJournalPayload::OrderReconciled(reconciled) = &mut wrong_pair[3].payload {
            let reconciled = Arc::make_mut(reconciled);
            reconciled.identity = prepared.identity.clone();
            reconciled.source = LiveReconciliationSource::PolygonFinality;
        }
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &wrong_pair, &[]),
            Err(ProjectionReducerError::IdentityConflict)
        ));
    }

    /// PASS: an exact terminal reconciliation retry is idempotent, while any later changed fact
    /// (including Matched) makes the strict reducer reject the journal.
    #[test]
    fn terminal_reconciliation_retries_are_complete_fact_exact() {
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let terminal = LiveOrderReconciliationAudit {
            identity: prepared.identity.clone(),
            order_hash: prepared.prepared.order_hash.clone(),
            source: LiveReconciliationSource::OrderHashLookupAndCancel,
            outcome: LiveJournalOrderOutcome::Killed {
                venue_order_id: Some("venue-order".to_owned()),
            },
            evidence: Vec::new(),
            evidence_hashes: Vec::new(),
        };
        let event = |seq, audit: LiveOrderReconciliationAudit| LiveJournalEvent {
            account_id: account_id.clone(),
            seq,
            timestamp: OffsetDateTime::from_unix_timestamp(i64::try_from(seq).unwrap()).unwrap(),
            payload: LiveJournalPayload::OrderReconciled(Arc::new(audit)),
        };
        let prefix = vec![
            baseline_event(&account_id, 1),
            approved_admission_event(
                &account_id,
                &prepared,
                2,
                OffsetDateTime::from_unix_timestamp(2).unwrap(),
            ),
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 3,
                timestamp: OffsetDateTime::from_unix_timestamp(3).unwrap(),
                payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            },
            event(4, terminal.clone()),
        ];
        let mut duplicate = prefix.clone();
        duplicate.push(event(5, terminal.clone()));
        let replayed = derive_with_baseline_evidence(&account_id, &duplicate, &[]).unwrap();
        assert_eq!(replayed.reserved, Decimal::ZERO);

        let mut changed = terminal;
        changed.source = LiveReconciliationSource::PostResponse;
        changed.outcome = LiveJournalOrderOutcome::Matched {
            venue_order_id: "venue-order".to_owned(),
            transaction_hashes: vec![format!("0x{}", "11".repeat(32))],
            executed: None,
        };
        let mut contradictory = prefix;
        contradictory.push(event(5, changed));
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &contradictory, &[]),
            Err(ProjectionReducerError::IdentityConflict)
        ));
    }

    struct FakePolygonRpc {
        calls: Mutex<Vec<(String, Option<u64>)>>,
        chain_id_body: Vec<u8>,
        finalized_head: u64,
        finalized_body: Option<Vec<u8>>,
        receipt: Vec<u8>,
        receipts_by_hash: BTreeMap<String, Vec<u8>>,
        canonical_hash_byte: &'static str,
        canonical_body: Option<Vec<u8>>,
    }

    impl FakePolygonRpc {
        fn new(finalized_head: u64) -> Self {
            Self {
                calls: Mutex::new(Vec::new()),
                chain_id_body: br#"{"jsonrpc":"2.0","id":1,"result":"0x89"}"#.to_vec(),
                finalized_head,
                finalized_body: None,
                receipt: standard_order_receipt(),
                receipts_by_hash: BTreeMap::new(),
                canonical_hash_byte: "aa",
                canonical_body: None,
            }
        }

        fn with_chain_id_body(mut self, body: Vec<u8>) -> Self {
            self.chain_id_body = body;
            self
        }

        fn with_finalized_body(mut self, body: Vec<u8>) -> Self {
            self.finalized_body = Some(body);
            self
        }

        fn with_receipt(mut self, receipt: Vec<u8>) -> Self {
            self.receipt = receipt;
            self
        }

        fn with_canonical_body(mut self, body: Vec<u8>) -> Self {
            self.canonical_body = Some(body);
            self
        }

        fn with_canonical_hash(mut self, byte: &'static str) -> Self {
            self.canonical_hash_byte = byte;
            self
        }

        fn with_transaction_receipts(
            mut self,
            receipts: impl IntoIterator<Item = (String, Vec<u8>)>,
        ) -> Self {
            self.receipts_by_hash.extend(receipts);
            self
        }

        fn response(
            endpoint_kind: &str,
            rpc_method: &str,
            rpc_params: serde_json::Value,
            body: Vec<u8>,
        ) -> RawHttpAttempt {
            RawHttpAttempt::Response(pe_core_types::RawHttpResponse {
                source_id: "polygon-receipt-rpc".to_owned(),
                endpoint_kind: endpoint_kind.to_owned(),
                method: "POST".to_owned(),
                path: "fixture://polygon".to_owned(),
                ordered_query: vec![
                    ("rpc_method".to_owned(), rpc_method.to_owned()),
                    ("rpc_params".to_owned(), rpc_params.to_string()),
                ],
                status: 200,
                headers: Vec::new(),
                body,
                attempt_ordinal: 1,
                source_at: None,
                observed_at: OffsetDateTime::UNIX_EPOCH,
                received_at: OffsetDateTime::UNIX_EPOCH,
                schema_version: 1,
                parser_version: 1,
                adapter_version: "fixture".to_owned(),
            })
        }

        fn call_count(&self, method: &str) -> usize {
            self.calls
                .lock()
                .unwrap()
                .iter()
                .filter(|(candidate, _)| candidate == method)
                .count()
        }
    }

    impl PolygonReceiptReader for FakePolygonRpc {
        fn chain_id(&self) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>> {
            self.calls
                .lock()
                .unwrap()
                .push(("eth_chainId".to_owned(), None));
            let body = self.chain_id_body.clone();
            Box::pin(async move {
                Self::response(
                    "polygon-chain-id",
                    "eth_chainId",
                    serde_json::json!([]),
                    body,
                )
            })
        }

        fn transaction_receipt<'a>(
            &'a self,
            transaction_hash: &'a str,
        ) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + 'a>> {
            self.calls
                .lock()
                .unwrap()
                .push(("eth_getTransactionReceipt".to_owned(), None));
            let receipt = self
                .receipts_by_hash
                .get(transaction_hash)
                .cloned()
                .unwrap_or_else(|| self.receipt.clone());
            let transaction_hash = transaction_hash.to_owned();
            Box::pin(async move {
                Self::response(
                    "polygon-transaction-receipt",
                    "eth_getTransactionReceipt",
                    serde_json::json!([transaction_hash]),
                    receipt,
                )
            })
        }

        fn finalized_block(&self) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>> {
            self.calls
                .lock()
                .unwrap()
                .push(("eth_getBlockByNumber.finalized".to_owned(), None));
            let number = self.finalized_head;
            let body = self.finalized_body.clone();
            Box::pin(async move {
                let hash = if number == 100 { "aa" } else { "bb" };
                Self::response(
                    "polygon-finalized-block",
                    "eth_getBlockByNumber",
                    serde_json::json!(["finalized", false]),
                    body.unwrap_or_else(|| {
                        serde_json::to_vec(&serde_json::json!({
                            "jsonrpc":"2.0","id":1,"result":{
                                "number":format!("0x{number:x}"),
                                "hash":format!("0x{}", hash.repeat(32))
                            }
                        }))
                        .unwrap()
                    }),
                )
            })
        }

        fn block_by_number(
            &self,
            number: u64,
        ) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>> {
            self.calls
                .lock()
                .unwrap()
                .push(("eth_getBlockByNumber.canonical".to_owned(), Some(number)));
            let hash = self.canonical_hash_byte;
            let body = self.canonical_body.clone();
            Box::pin(async move {
                Self::response(
                    "polygon-canonical-block",
                    "eth_getBlockByNumber",
                    serde_json::json!([format!("0x{number:x}"), false]),
                    body.unwrap_or_else(|| {
                        serde_json::to_vec(&serde_json::json!({
                            "jsonrpc":"2.0","id":1,"result":{
                                "number":format!("0x{number:x}"),
                                "hash":format!("0x{}", hash.repeat(32))
                            }
                        }))
                        .unwrap()
                    }),
                )
            })
        }
    }

    /// PASS: one pass reads each distinct receipt and lower block once, without a range query.
    #[tokio::test]
    async fn finality_batch_deduplicates_receipts_and_block_reads() {
        let rpc = FakePolygonRpc::new(101);
        let reserve = finality_prepared().economic.fee.reserve;
        let order = PendingOrderFinality {
            prepared_journal_seq: 9,
            prepared: finality_prepared().into(),
            transaction_hashes: vec![format!("0x{}", "11".repeat(32))],
            immutable_receipts: BTreeMap::new(),
        };
        let results = collect_order_finality(&rpc, vec![order.clone(), order]).await;
        assert_eq!(results.len(), 2);
        let finalized = results
            .iter()
            .filter_map(|result| match &result.disposition {
                OrderFinalityDisposition::Finalized(finalized) => Some(finalized),
                OrderFinalityDisposition::Pending { .. }
                | OrderFinalityDisposition::Conflict { .. } => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            finalized.len(),
            2,
            "finality results were not complete: {results:?}"
        );
        for finalized in finalized {
            assert_eq!(
                finalized.principal,
                CollateralAmount::from_atomic(2_500_000)
            );
            assert_eq!(finalized.quantity, ShareAmount::from_atomic(3_125_000));
            assert_eq!(finalized.fee, CollateralAmount::from_atomic(120));
            assert_eq!(
                finalized.fee, reserve,
                "the reserve equality edge finalizes"
            );
        }
        assert_eq!(rpc.call_count("eth_chainId"), 1);
        assert_eq!(rpc.call_count("eth_getTransactionReceipt"), 1);
        assert_eq!(rpc.call_count("eth_getBlockByNumber.finalized"), 1);
        assert_eq!(rpc.call_count("eth_getBlockByNumber.canonical"), 1);
        assert_eq!(rpc.call_count("eth_getLogs"), 0);
    }

    /// PASS: each malformed HTTP 200 Polygon body retains its exact raw attempt, appends the
    /// runtime-produced Pending fact, and is accepted with the same reason by recovery and strict
    /// projection replay.
    #[tokio::test]
    async fn malformed_runtime_finality_results_round_trip_through_both_reducers() {
        let malformed = b"not-json".to_vec();
        let cases = [
            (
                "polygon-chain-id",
                FakePolygonRpc::new(101).with_chain_id_body(malformed.clone()),
                "polygon chain identity unavailable or not 137",
            ),
            (
                "polygon-transaction-receipt",
                FakePolygonRpc::new(101).with_receipt(malformed.clone()),
                "transaction receipt unavailable: malformed JSON-RPC response",
            ),
            (
                "polygon-finalized-block",
                FakePolygonRpc::new(101).with_finalized_body(malformed.clone()),
                "polygon finalized head unavailable",
            ),
            (
                "polygon-canonical-block",
                FakePolygonRpc::new(101).with_canonical_body(malformed.clone()),
                "canonical block unavailable: malformed JSON-RPC response",
            ),
        ];

        for (endpoint_kind, rpc, expected_reason) in cases {
            let dir = tempdir().unwrap();
            let path = dir.path().join("live.log");
            let journal = LiveJournal::open(&path).unwrap();
            let account_id = AccountId::new("account").unwrap();
            let baseline = baseline_event(&account_id, 0);
            journal
                .append(account_id.clone(), baseline.timestamp, baseline.payload)
                .unwrap();
            let prepared = finality_prepared();
            append_approved_admission(&journal, &account_id, &prepared, OffsetDateTime::UNIX_EPOCH);
            let prepared_event = journal
                .append(
                    account_id.clone(),
                    OffsetDateTime::UNIX_EPOCH,
                    LiveJournalPayload::OrderPrepared(prepared.clone().into()),
                )
                .unwrap();
            let transaction_hash = format!("0x{}", "11".repeat(32));
            journal
                .append(
                    account_id.clone(),
                    OffsetDateTime::UNIX_EPOCH,
                    LiveJournalPayload::OrderReconciled(Arc::new(finality_matched(
                        &prepared,
                        transaction_hash.clone(),
                    ))),
                )
                .unwrap();

            let result = collect_order_finality(
                &rpc,
                vec![PendingOrderFinality {
                    prepared_journal_seq: prepared_event.seq,
                    prepared: prepared.clone().into(),
                    transaction_hashes: vec![transaction_hash.clone()],
                    immutable_receipts: BTreeMap::new(),
                }],
            )
            .await
            .pop()
            .unwrap();
            assert!(
                matches!(
                    &result.disposition,
                    OrderFinalityDisposition::Pending { .. }
                ),
                "{endpoint_kind} should be runtime Pending, got {:?}",
                result.disposition
            );
            let OrderFinalityDisposition::Pending { reason, evidence } = &result.disposition else {
                continue;
            };
            let runtime_reason = reason.clone();
            let runtime_evidence = evidence.clone();
            assert_eq!(runtime_reason, expected_reason, "{endpoint_kind}");
            assert!(runtime_evidence.iter().any(|attempt| matches!(
                attempt,
                RawHttpAttempt::Response(response)
                    if response.endpoint_kind == endpoint_kind && response.body == malformed
            )));
            assert_eq!(
                append_order_finality_result(
                    &journal,
                    account_id.clone(),
                    OffsetDateTime::UNIX_EPOCH,
                    result,
                )
                .unwrap(),
                FinalityJournalEffect::Pending
            );

            let inventory = recovery_inventory(&path, None).unwrap();
            assert_eq!(inventory.open_orders.len(), 1, "{endpoint_kind}");
            assert_eq!(
                inventory.open_orders[0].transaction_hashes,
                vec![transaction_hash]
            );
            let events = replay_account(&path, &account_id).unwrap();
            assert!(matches!(
                &events.last().unwrap().payload,
                LiveJournalPayload::OrderReconciled(_)
            ));
            let LiveJournalPayload::OrderReconciled(replayed) = &events.last().unwrap().payload
            else {
                continue;
            };
            assert_eq!(replayed.evidence, runtime_evidence, "{endpoint_kind}");
            assert_eq!(
                replayed.outcome,
                LiveJournalOrderOutcome::FinalityPending {
                    reason: runtime_reason
                },
                "{endpoint_kind}"
            );
            let projection = derive_with_baseline_evidence(&account_id, &events, &[]).unwrap();
            assert_eq!(projection.reserved, dec!(2.500120), "{endpoint_kind}");
        }
    }

    fn receipt_for_transaction(
        transaction_hash: &str,
        log_index: u64,
        principal: u64,
        quantity: u64,
        fee: u64,
    ) -> Vec<u8> {
        let mut receipt: serde_json::Value =
            serde_json::from_slice(&standard_order_receipt()).unwrap();
        receipt["result"]["transactionHash"] = serde_json::json!(transaction_hash);
        receipt["result"]["logs"][0]["transactionHash"] = serde_json::json!(transaction_hash);
        receipt["result"]["logs"][0]["logIndex"] = serde_json::json!(format!("0x{log_index:x}"));
        let data = receipt["result"]["logs"][0]["data"]
            .as_str()
            .unwrap()
            .strip_prefix("0x")
            .unwrap();
        let mut words = data
            .as_bytes()
            .chunks_exact(64)
            .map(|word| std::str::from_utf8(word).unwrap().to_owned())
            .collect::<Vec<_>>();
        for (index, value) in [(2, principal), (3, quantity), (4, fee)] {
            *words.get_mut(index).unwrap() = format!("{value:064x}");
        }
        receipt["result"]["logs"][0]["data"] = serde_json::json!(format!("0x{}", words.concat()));
        serde_json::to_vec(&receipt).unwrap()
    }

    /// PASS: distinct authenticated transactions aggregate exactly and each receipt is read once.
    #[tokio::test]
    async fn finality_aggregates_multiple_transactions() {
        let first = format!("0x{}", "11".repeat(32));
        let second = format!("0x{}", "22".repeat(32));
        let rpc = FakePolygonRpc::new(101).with_transaction_receipts([
            (
                first.clone(),
                receipt_for_transaction(&first, 7, 1_000_000, 1_250_000, 50),
            ),
            (
                second.clone(),
                receipt_for_transaction(&second, 8, 1_500_000, 1_875_000, 70),
            ),
        ]);
        let mut results = collect_order_finality(
            &rpc,
            vec![PendingOrderFinality {
                prepared_journal_seq: 9,
                prepared: finality_prepared().into(),
                transaction_hashes: vec![second.clone(), first, second],
                immutable_receipts: BTreeMap::new(),
            }],
        )
        .await;
        let result = results.pop().unwrap();
        let finalized = match result.disposition {
            OrderFinalityDisposition::Finalized(finalized) => Some(finalized),
            OrderFinalityDisposition::Pending { .. }
            | OrderFinalityDisposition::Conflict { .. } => None,
        };
        assert!(finalized.is_some_and(|finalized| {
            finalized.principal == CollateralAmount::from_atomic(2_500_000)
                && finalized.quantity == ShareAmount::from_atomic(3_125_000)
                && finalized.fee == CollateralAmount::from_atomic(120)
                && finalized.matched_logs.len() == 2
        }));
        assert_eq!(rpc.call_count("eth_getTransactionReceipt"), 2);
        assert_eq!(rpc.call_count("eth_getBlockByNumber.canonical"), 1);
    }

    /// PASS: one multi-level collateral plan retains its improved paper quantity, its distinct
    /// signed minimum, and the exact finalized live quantity without a prefix rewalk.
    #[tokio::test]
    async fn multilevel_plan_signed_minimum_and_finalized_quantity_share_one_audit() {
        let ladder = vec![
            pe_venue_polymarket::AskLevel {
                price: Price(dec!(0.70)),
                shares: ShareAmount::from_decimal_exact(dec!(1)).unwrap(),
            },
            pe_venue_polymarket::AskLevel {
                price: Price(dec!(0.80)),
                shares: ShareAmount::from_decimal_exact(dec!(10)).unwrap(),
            },
        ];
        let sized = plan_sized_buy(
            &ladder,
            pe_venue_polymarket::CompactFeeSchedule::Zero,
            BuySizing::Dollar {
                budget: CollateralAmount::from_decimal_exact(dec!(2.5)).unwrap(),
            },
            &[CollateralAmount::from_decimal_exact(dec!(2.5)).unwrap()],
            ShareAmount::from_decimal_exact(dec!(1)).unwrap(),
            Price(dec!(0.01)),
            Price(dec!(0.15)),
            Price(dec!(0.85)),
            Price(dec!(0.80)),
            Price(dec!(0.80)),
        )
        .unwrap();
        assert_eq!(sized.ladder.shares.to_decimal(), dec!(3.125));
        assert_eq!(
            sized.ladder.expected_shares().unwrap().to_decimal(),
            dec!(3.25)
        );

        let mut prepared = finality_prepared();
        prepared.economic.ladder = LadderPlanAudit::new(&sized.ladder);
        prepared.economic.sizing.principal = sized.ladder.worst_case_debit;
        prepared.economic.sizing.minimum_shares = sized.ladder.shares;
        prepared.economic.sizing.expected_shares = sized.ladder.expected_shares().unwrap();
        prepared.economic.sizing.expected_vwap = sized.ladder.vwap().unwrap();
        prepared.prepared.maker_collateral = sized.ladder.worst_case_debit;
        prepared.prepared.taker_shares = sized.ladder.shares;
        prepared.prepared.limit_price = sized.ladder.limit_price;
        assert_eq!(prepared.prepared.taker_shares.to_decimal(), dec!(3.125));
        assert_eq!(
            prepared.economic.sizing.expected_shares.to_decimal(),
            dec!(3.25)
        );
        let mut results = collect_order_finality(
            &FakePolygonRpc::new(101).with_receipt(receipt_with_word(3, 3_250_000)),
            vec![PendingOrderFinality {
                prepared_journal_seq: 9,
                prepared: prepared.into(),
                transaction_hashes: vec![format!("0x{}", "11".repeat(32))],
                immutable_receipts: BTreeMap::new(),
            }],
        )
        .await;
        let disposition = results.pop().unwrap().disposition;
        assert!(
            matches!(disposition, OrderFinalityDisposition::Finalized(_)),
            "expected exact multi-level finality, got {disposition:?}"
        );
        let OrderFinalityDisposition::Finalized(exact) = disposition else {
            return;
        };
        assert_eq!(exact.quantity.to_decimal(), dec!(3.25));
        assert_eq!(exact.principal.to_decimal(), dec!(2.5));
    }

    /// PASS: a receipt at the head reuses that head; an above-head receipt stays pending.
    #[tokio::test]
    async fn finality_equal_and_above_head_issue_no_canonical_block_read() {
        let order = PendingOrderFinality {
            prepared_journal_seq: 9,
            prepared: finality_prepared().into(),
            transaction_hashes: vec![format!("0x{}", "11".repeat(32))],
            immutable_receipts: BTreeMap::new(),
        };
        let equal = FakePolygonRpc::new(100);
        let equal_result = collect_order_finality(&equal, vec![order.clone()]).await;
        assert!(
            matches!(
                equal_result.first().map(|result| &result.disposition),
                Some(OrderFinalityDisposition::Finalized(_))
            ),
            "{equal_result:?}"
        );
        assert_eq!(equal.call_count("eth_getBlockByNumber.canonical"), 0);

        let above = FakePolygonRpc::new(99);
        let above_result = collect_order_finality(&above, vec![order]).await;
        assert!(matches!(
            above_result.first().map(|result| &result.disposition),
            Some(OrderFinalityDisposition::Pending { .. })
        ));
        assert_eq!(above.call_count("eth_getBlockByNumber.canonical"), 0);
    }

    /// PASS: recovery inventory and strict projection both accept a verified conflict and its
    /// exact duplicate, and both reject a later changed PostResponse/Matched reconciliation.
    #[tokio::test]
    async fn finality_conflict_terminal_retry_parity_between_both_reducers() {
        enum Followup {
            None,
            ExactDuplicate,
            LaterMatched,
        }

        for (case, followup, expected_acceptance) in [
            ("baseline", Followup::None, true),
            ("exact_duplicate", Followup::ExactDuplicate, true),
            ("later_matched", Followup::LaterMatched, false),
        ] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("live.log");
            let journal = LiveJournal::open(&path).unwrap();
            let account_id = AccountId::new("account").unwrap();
            let baseline = baseline_event(&account_id, 0);
            journal
                .append(account_id.clone(), baseline.timestamp, baseline.payload)
                .unwrap();
            let prepared = finality_prepared();
            append_approved_admission(&journal, &account_id, &prepared, OffsetDateTime::UNIX_EPOCH);
            let prepared_event = journal
                .append(
                    account_id.clone(),
                    OffsetDateTime::UNIX_EPOCH,
                    LiveJournalPayload::OrderPrepared(prepared.clone().into()),
                )
                .unwrap();
            let first_hash = format!("0x{}", "11".repeat(32));
            journal
                .append(
                    account_id.clone(),
                    OffsetDateTime::UNIX_EPOCH,
                    LiveJournalPayload::OrderReconciled(Arc::new(finality_matched(
                        &prepared,
                        first_hash.clone(),
                    ))),
                )
                .unwrap();
            let conflict = collect_order_finality(
                &FakePolygonRpc::new(101).with_receipt(receipt_with_word(2, 2_500_001)),
                vec![PendingOrderFinality {
                    prepared_journal_seq: prepared_event.seq,
                    prepared: prepared.clone().into(),
                    transaction_hashes: vec![first_hash],
                    immutable_receipts: BTreeMap::new(),
                }],
            )
            .await
            .pop()
            .unwrap();
            assert!(matches!(
                &conflict.disposition,
                OrderFinalityDisposition::Conflict { .. }
            ));
            assert_eq!(
                append_order_finality_result(
                    &journal,
                    account_id.clone(),
                    OffsetDateTime::UNIX_EPOCH,
                    conflict,
                )
                .unwrap(),
                FinalityJournalEffect::Conflict
            );
            let conflict_payload = replay_account(&path, &account_id)
                .unwrap()
                .last()
                .unwrap()
                .payload
                .clone();
            match followup {
                Followup::None => {}
                Followup::ExactDuplicate => {
                    journal
                        .append(
                            account_id.clone(),
                            OffsetDateTime::UNIX_EPOCH,
                            conflict_payload,
                        )
                        .unwrap();
                }
                Followup::LaterMatched => {
                    journal
                        .append(
                            account_id.clone(),
                            OffsetDateTime::UNIX_EPOCH,
                            LiveJournalPayload::OrderReconciled(Arc::new(finality_matched(
                                &prepared,
                                format!("0x{}", "22".repeat(32)),
                            ))),
                        )
                        .unwrap();
                }
            }

            let recovery = recovery_inventory(&path, None);
            let events = replay_account(&path, &account_id).unwrap();
            let projection = derive_with_baseline_evidence(&account_id, &events, &[]);
            assert_eq!(recovery.is_ok(), expected_acceptance, "recovery: {case}");
            assert_eq!(
                projection.is_ok(),
                expected_acceptance,
                "projection: {case}"
            );
            if expected_acceptance {
                assert!(recovery.unwrap().open_orders.is_empty(), "{case}");
                assert_eq!(projection.unwrap().reserved, dec!(2.500120), "{case}");
            }
        }
    }

    /// PASS: Pending may advance to a conflict, but that conflict removes the order from automated
    /// recovery, preserves its reservation in the strict reducer, and rejects a later clean Final.
    #[tokio::test]
    async fn finality_conflict_freezes_recovery_and_rejects_clean_retry() {
        let account_id = AccountId::new("account").unwrap();
        let order = PendingOrderFinality {
            prepared_journal_seq: 2,
            prepared: finality_prepared().into(),
            transaction_hashes: vec![format!("0x{}", "11".repeat(32))],
            immutable_receipts: BTreeMap::new(),
        };
        let mut pending =
            collect_order_finality(&FakePolygonRpc::new(99), vec![order.clone()]).await;
        let mut conflict = collect_order_finality(
            &FakePolygonRpc::new(101).with_receipt(receipt_with_word(2, 2_500_001)),
            vec![order.clone()],
        )
        .await;
        let mut finalized = collect_order_finality(&FakePolygonRpc::new(101), vec![order]).await;
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let prepared = finality_prepared();
        let baseline = baseline_event(&account_id, 0);
        journal
            .append(account_id.clone(), baseline.timestamp, baseline.payload)
            .unwrap();
        append_approved_admission(&journal, &account_id, &prepared, OffsetDateTime::UNIX_EPOCH);
        journal
            .append(
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            )
            .unwrap();
        let matched_prepared = prepared.clone();
        let matched = LiveOrderReconciliationAudit {
            identity: matched_prepared.identity.clone(),
            order_hash: matched_prepared.prepared.order_hash.clone(),
            source: LiveReconciliationSource::PostResponse,
            outcome: LiveJournalOrderOutcome::Matched {
                venue_order_id: "venue-order".to_owned(),
                transaction_hashes: vec![format!("0x{}", "11".repeat(32))],
                executed: None,
            },
            evidence: Vec::new(),
            evidence_hashes: Vec::new(),
        };
        journal
            .append(
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                LiveJournalPayload::OrderReconciled(Arc::new(matched.clone())),
            )
            .unwrap();
        assert_eq!(
            append_order_finality_result(
                &journal,
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                pending.pop().unwrap(),
            )
            .unwrap(),
            FinalityJournalEffect::Pending
        );
        assert_eq!(
            append_order_finality_result(
                &journal,
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                conflict.pop().unwrap(),
            )
            .unwrap(),
            FinalityJournalEffect::Conflict
        );
        let frozen = recovery_inventory(&path, None).unwrap();
        assert!(frozen.open_orders.is_empty());
        let retained = replay_account(&path, &account_id).unwrap();
        let pending_payload = retained[4].payload.clone();
        let conflict_payload = retained[5].payload.clone();
        assert_eq!(
            append_order_finality_result(
                &journal,
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                finalized.pop().unwrap(),
            )
            .unwrap(),
            FinalityJournalEffect::Finalized
        );
        assert!(matches!(
            recovery_inventory(&path, None),
            Err(pe_execution_core::LiveJournalError::OrderFactConflict)
        ));

        let reducer_events = vec![
            baseline_event(&account_id, 1),
            approved_admission_event(
                &account_id,
                &prepared,
                2,
                OffsetDateTime::from_unix_timestamp(5).unwrap(),
            ),
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 3,
                timestamp: OffsetDateTime::from_unix_timestamp(5).unwrap(),
                payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            },
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 4,
                timestamp: OffsetDateTime::from_unix_timestamp(6).unwrap(),
                payload: LiveJournalPayload::OrderReconciled(Arc::new(matched)),
            },
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 5,
                timestamp: OffsetDateTime::from_unix_timestamp(8).unwrap(),
                payload: pending_payload,
            },
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 6,
                timestamp: OffsetDateTime::from_unix_timestamp(9).unwrap(),
                payload: conflict_payload,
            },
            finalized_fill_event(&account_id, &prepared, 7, 3),
        ];
        let frozen_projection =
            derive_with_baseline_evidence(&account_id, &reducer_events[..5], &[]).unwrap();
        assert_eq!(frozen_projection.reserved, dec!(2.500120));

        let mut evidence_free = reducer_events[..3].to_vec();
        evidence_free.push(LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 4,
            timestamp: OffsetDateTime::from_unix_timestamp(9).unwrap(),
            payload: LiveJournalPayload::OrderReconciled(Arc::new(LiveOrderReconciliationAudit {
                identity: prepared.identity.clone(),
                order_hash: prepared.prepared.order_hash.clone(),
                source: LiveReconciliationSource::PolygonFinality,
                outcome: LiveJournalOrderOutcome::FinalityConflict {
                    reason: "finalized principal exceeds the signed principal".to_owned(),
                },
                evidence: Vec::new(),
                evidence_hashes: Vec::new(),
            })),
        });
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &evidence_free, &[]),
            Err(ProjectionReducerError::InvalidFinalityEvidence)
        ));

        for endpoint_kind in ["polygon-transaction-receipt", "polygon-finalized-block"] {
            let mut malformed = reducer_events[..5].to_vec();
            if let LiveJournalPayload::OrderReconciled(conflict) = &mut malformed[4].payload {
                let conflict = Arc::make_mut(conflict);
                let response = conflict
                    .evidence
                    .iter_mut()
                    .find_map(|attempt| match attempt {
                        RawHttpAttempt::Response(response)
                            if response.endpoint_kind == endpoint_kind =>
                        {
                            Some(response)
                        }
                        RawHttpAttempt::Response(_) | RawHttpAttempt::TransportFailure(_) => None,
                    })
                    .unwrap();
                response.body = b"not-json".to_vec();
                conflict.evidence_hashes = http_attempt_hashes(&conflict.evidence).unwrap();
            }
            assert!(matches!(
                derive_with_baseline_evidence(&account_id, &malformed, &[]),
                Err(ProjectionReducerError::InvalidFinalityEvidence)
            ));
        }
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &reducer_events, &[]),
            Err(ProjectionReducerError::FinalityConflictFrozen)
        ));
    }

    /// PASS: a 2,499,999-principal Pending is recovered into the next real collection pass; the
    /// same hash/log rewritten to 2,500,000 appends a durable Conflict accepted by both consumers.
    #[tokio::test]
    async fn finality_pending_rewrite_appends_conflict_through_both_consumers() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let transaction_hash = format!("0x{}", "11".repeat(32));
        let baseline = baseline_event(&account_id, 0);
        journal
            .append(account_id.clone(), baseline.timestamp, baseline.payload)
            .unwrap();
        append_approved_admission(&journal, &account_id, &prepared, OffsetDateTime::UNIX_EPOCH);
        let prepared_event = journal
            .append(
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            )
            .unwrap();
        journal
            .append(
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                LiveJournalPayload::OrderReconciled(Arc::new(finality_matched(
                    &prepared,
                    transaction_hash.clone(),
                ))),
            )
            .unwrap();

        let pending_result = collect_order_finality(
            &FakePolygonRpc::new(101).with_receipt(receipt_with_word(2, 2_499_999)),
            vec![PendingOrderFinality {
                prepared_journal_seq: prepared_event.seq,
                prepared: prepared.clone().into(),
                transaction_hashes: vec![transaction_hash.clone()],
                immutable_receipts: BTreeMap::new(),
            }],
        )
        .await
        .pop()
        .unwrap();
        assert_eq!(
            append_order_finality_result(
                &journal,
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                pending_result,
            )
            .unwrap(),
            FinalityJournalEffect::Pending
        );

        let inventory = recovery_inventory(&path, None).unwrap();
        let recovered = inventory.open_orders.first().unwrap();
        assert_eq!(recovered.immutable_receipts.len(), 1);
        assert!(recovered.immutable_receipts.contains_key(&transaction_hash));
        let changed_result = collect_order_finality(
            &FakePolygonRpc::new(101),
            vec![PendingOrderFinality {
                prepared_journal_seq: recovered.inventory.prepared_journal_seq,
                prepared: recovered.prepared.clone().unwrap(),
                transaction_hashes: recovered.transaction_hashes.clone(),
                immutable_receipts: recovered.immutable_receipts.clone(),
            }],
        )
        .await
        .pop()
        .unwrap();
        assert!(matches!(
            &changed_result.disposition,
            OrderFinalityDisposition::Conflict { reason, .. }
                if reason == "transaction receipt changed after becoming an immutable observation"
        ));
        assert_eq!(
            append_order_finality_result(
                &journal,
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                changed_result,
            )
            .unwrap(),
            FinalityJournalEffect::Conflict
        );
        drop(journal);

        assert!(
            recovery_inventory(&path, None)
                .unwrap()
                .open_orders
                .is_empty()
        );
        let events = replay_account(&path, &account_id).unwrap();
        assert!(matches!(
            &events.last().unwrap().payload,
            LiveJournalPayload::OrderReconciled(reconciled)
                if matches!(reconciled.outcome, LiveJournalOrderOutcome::FinalityConflict { .. })
        ));
        let projection = derive_with_baseline_evidence(&account_id, &events, &[]).unwrap();
        assert_eq!(projection.reserved, dec!(2.500120));
    }

    fn receipt_with_word(index: usize, value: u64) -> Vec<u8> {
        let mut receipt: serde_json::Value =
            serde_json::from_slice(&standard_order_receipt()).unwrap();
        let data = receipt["result"]["logs"][0]["data"]
            .as_str()
            .unwrap()
            .strip_prefix("0x")
            .unwrap();
        let mut words = data
            .as_bytes()
            .chunks_exact(64)
            .map(|word| std::str::from_utf8(word).unwrap().to_owned())
            .collect::<Vec<_>>();
        *words.get_mut(index).unwrap() = format!("{value:064x}");
        receipt["result"]["logs"][0]["data"] = serde_json::json!(format!("0x{}", words.concat()));
        serde_json::to_vec(&receipt).unwrap()
    }

    /// PASS: malformed, economically rewritten, inventory-unbound, canonical-query-mismatched,
    /// and prior-Pending-contradicting Finals are rejected as invalid finality evidence by both
    /// recovery inventory and the strict financial reducer.
    #[tokio::test]
    async fn finalized_evidence_parity_matrix_rejects_invalid_finals() {
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let transaction_hash = format!("0x{}", "11".repeat(32));
        let prefix = || {
            vec![
                baseline_event(&account_id, 0),
                approved_admission_event(&account_id, &prepared, 1, OffsetDateTime::UNIX_EPOCH),
                LiveJournalEvent {
                    account_id: account_id.clone(),
                    seq: 2,
                    timestamp: OffsetDateTime::UNIX_EPOCH,
                    payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
                },
                LiveJournalEvent {
                    account_id: account_id.clone(),
                    seq: 3,
                    timestamp: OffsetDateTime::UNIX_EPOCH,
                    payload: LiveJournalPayload::OrderReconciled(Arc::new(finality_matched(
                        &prepared,
                        transaction_hash.clone(),
                    ))),
                },
            ]
        };

        let mut malformed = prefix();
        let mut malformed_final = finalized_fill_event(&account_id, &prepared, 4, 2);
        if let LiveJournalPayload::OrderFillFinalized(finalized) = &mut malformed_final.payload {
            let finalized = Arc::make_mut(finalized);
            finalized.receipts.clear();
            finalized.blocks.clear();
        }
        malformed.push(malformed_final);

        let mut economic = prefix();
        let mut economic_final = finalized_fill_event(&account_id, &prepared, 4, 2);
        if let LiveJournalPayload::OrderFillFinalized(finalized) = &mut economic_final.payload {
            let finalized = Arc::make_mut(finalized);
            finalized.principal = CollateralAmount::from_atomic(2_500_001);
            let RawHttpAttempt::Response(response) = finalized.receipts.get_mut(1).unwrap() else {
                unreachable!();
            };
            response.body = receipt_with_word(2, 2_500_001);
        }
        economic.push(economic_final);

        let second_transaction_hash = format!("0x{}", "22".repeat(32));
        let mut missing_authenticated_hash = prefix();
        if let LiveJournalPayload::OrderReconciled(reconciled) =
            &mut missing_authenticated_hash[3].payload
            && let LiveJournalOrderOutcome::Matched {
                transaction_hashes, ..
            } = &mut Arc::make_mut(reconciled).outcome
        {
            transaction_hashes.push(second_transaction_hash.clone());
        }
        missing_authenticated_hash.push(finalized_fill_event(&account_id, &prepared, 4, 2));

        let mut substituted_authenticated_hash = prefix();
        if let LiveJournalPayload::OrderReconciled(reconciled) =
            &mut substituted_authenticated_hash[3].payload
            && let LiveJournalOrderOutcome::Matched {
                transaction_hashes, ..
            } = &mut Arc::make_mut(reconciled).outcome
        {
            *transaction_hashes = vec![second_transaction_hash.clone()];
        }
        substituted_authenticated_hash.push(finalized_fill_event(&account_id, &prepared, 4, 2));

        let mut zero_authenticated_hashes = vec![
            baseline_event(&account_id, 0),
            approved_admission_event(&account_id, &prepared, 1, OffsetDateTime::UNIX_EPOCH),
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 2,
                timestamp: OffsetDateTime::UNIX_EPOCH,
                payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            },
        ];
        zero_authenticated_hashes.push(finalized_fill_event(&account_id, &prepared, 3, 2));

        let mut extra_receipt = prefix();
        let mut extra_receipt_final = finalized_fill_event(&account_id, &prepared, 4, 2);
        if let LiveJournalPayload::OrderFillFinalized(finalized) = &mut extra_receipt_final.payload
        {
            let finalized = Arc::make_mut(finalized);
            let mut receipt_body: serde_json::Value = serde_json::from_slice(
                &receipt_for_transaction(&second_transaction_hash, 8, 0, 0, 0),
            )
            .unwrap();
            receipt_body["result"]["logs"] = serde_json::json!([]);
            let RawHttpAttempt::Response(mut response) = finalized.receipts[1].clone() else {
                unreachable!();
            };
            response.ordered_query[1].1 = serde_json::json!([second_transaction_hash]).to_string();
            response.body = serde_json::to_vec(&receipt_body).unwrap();
            finalized.receipts.push(RawHttpAttempt::Response(response));
        }
        extra_receipt.push(extra_receipt_final);

        let mut canonical_key_mismatch = prefix();
        let mut canonical_key_mismatch_final = finalized_fill_event(&account_id, &prepared, 4, 2);
        if let LiveJournalPayload::OrderFillFinalized(finalized) =
            &mut canonical_key_mismatch_final.payload
        {
            let finalized = Arc::make_mut(finalized);
            let RawHttpAttempt::Response(mut response) = finalized.blocks[0].clone() else {
                unreachable!();
            };
            response.endpoint_kind = "polygon-canonical-block".to_owned();
            response.ordered_query[1].1 = serde_json::json!(["0x64", false]).to_string();
            finalized.blocks.push(RawHttpAttempt::Response(response));
        }
        canonical_key_mismatch.push(canonical_key_mismatch_final);

        let pending_result = collect_order_finality(
            &FakePolygonRpc::new(101).with_receipt(receipt_with_word(2, 2_499_999)),
            vec![PendingOrderFinality {
                prepared_journal_seq: 2,
                prepared: prepared.clone().into(),
                transaction_hashes: vec![transaction_hash.clone()],
                immutable_receipts: BTreeMap::new(),
            }],
        )
        .await
        .pop()
        .unwrap();
        let OrderFinalityDisposition::Pending { reason, evidence } = pending_result.disposition
        else {
            unreachable!();
        };
        let mut contradicts_pending = prefix();
        contradicts_pending.push(LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 4,
            timestamp: OffsetDateTime::UNIX_EPOCH,
            payload: LiveJournalPayload::OrderReconciled(Arc::new(LiveOrderReconciliationAudit {
                identity: prepared.identity.clone(),
                order_hash: prepared.prepared.order_hash.clone(),
                source: LiveReconciliationSource::PolygonFinality,
                outcome: LiveJournalOrderOutcome::FinalityPending { reason },
                evidence_hashes: http_attempt_hashes(&evidence).unwrap(),
                evidence,
            })),
        });
        contradicts_pending.push(finalized_fill_event(&account_id, &prepared, 5, 2));

        let mut failures = Vec::new();
        for (case, events) in [
            ("malformed", malformed),
            ("economic_change", economic),
            ("missing_authenticated_hash", missing_authenticated_hash),
            (
                "substituted_authenticated_hash",
                substituted_authenticated_hash,
            ),
            ("zero_authenticated_hashes", zero_authenticated_hashes),
            ("extra_receipt", extra_receipt),
            ("canonical_key_mismatch", canonical_key_mismatch),
            ("prior_pending_contradiction", contradicts_pending),
        ] {
            let dir = tempdir().unwrap();
            let path = dir.path().join("live.log");
            let journal = LiveJournal::open(&path).unwrap();
            for event in &events {
                journal
                    .append(
                        event.account_id.clone(),
                        event.timestamp,
                        event.payload.clone(),
                    )
                    .unwrap();
            }
            drop(journal);
            let recovery = recovery_inventory(&path, None);
            if !matches!(
                recovery,
                Err(pe_execution_core::LiveJournalError::InvalidFinalityEvidence)
            ) {
                failures.push(format!("recovery accepted {case}: {recovery:?}"));
            }
            let projection = derive_with_baseline_evidence(&account_id, &events, &[]);
            match projection {
                Err(ProjectionReducerError::InvalidFinalityEvidence) => {}
                Err(error) => {
                    failures.push(format!("strict reducer returned {error:?} for {case}"));
                }
                Ok(_) => failures.push(format!("strict reducer accepted {case}")),
            }
        }
        assert!(failures.is_empty(), "{}", failures.join("\n"));
    }

    async fn one_finality_disposition(rpc: &FakePolygonRpc) -> OrderFinalityDisposition {
        collect_order_finality(
            rpc,
            vec![PendingOrderFinality {
                prepared_journal_seq: 9,
                prepared: finality_prepared().into(),
                transaction_hashes: vec![format!("0x{}", "11".repeat(32))],
                immutable_receipts: BTreeMap::new(),
            }],
        )
        .await
        .pop()
        .unwrap()
        .disposition
    }

    /// PASS: principal/quantity/fee, duplicate-log, zero-match, and canonicality edges classify exactly.
    #[tokio::test]
    async fn finality_economic_and_identity_edges_fail_closed() {
        assert!(matches!(
            one_finality_disposition(&FakePolygonRpc::new(101).with_receipt(b"not-json".to_vec()))
                .await,
            OrderFinalityDisposition::Pending { .. }
        ));
        assert!(matches!(
            one_finality_disposition(
                &FakePolygonRpc::new(101).with_receipt(receipt_with_word(2, 2_499_999))
            )
            .await,
            OrderFinalityDisposition::Pending { .. }
        ));
        for (word, value) in [(2, 2_500_001), (3, 3_124_999), (4, 130)] {
            assert!(matches!(
                one_finality_disposition(
                    &FakePolygonRpc::new(101).with_receipt(receipt_with_word(word, value))
                )
                .await,
                OrderFinalityDisposition::Conflict { .. }
            ));
        }
        let first = format!("0x{}", "11".repeat(32));
        let second = format!("0x{}", "22".repeat(32));
        let overflow = FakePolygonRpc::new(101).with_transaction_receipts([
            (
                first.clone(),
                receipt_for_transaction(&first, 7, u64::MAX, 1, 0),
            ),
            (
                second.clone(),
                receipt_for_transaction(&second, 8, u64::MAX, 1, 0),
            ),
        ]);
        let overflow_result = collect_order_finality(
            &overflow,
            vec![PendingOrderFinality {
                prepared_journal_seq: 9,
                prepared: finality_prepared().into(),
                transaction_hashes: vec![first, second],
                immutable_receipts: BTreeMap::new(),
            }],
        )
        .await;
        assert!(matches!(
            overflow_result.first().map(|result| &result.disposition),
            Some(OrderFinalityDisposition::Conflict { .. })
        ));

        let mut duplicate: serde_json::Value =
            serde_json::from_slice(&standard_order_receipt()).unwrap();
        let log = duplicate["result"]["logs"][0].clone();
        duplicate["result"]["logs"]
            .as_array_mut()
            .unwrap()
            .push(log);
        assert!(matches!(
            one_finality_disposition(
                &FakePolygonRpc::new(101).with_receipt(serde_json::to_vec(&duplicate).unwrap())
            )
            .await,
            OrderFinalityDisposition::Finalized(_)
        ));

        let mut conflicting = duplicate;
        conflicting["result"]["logs"][1]["topics"][3] =
            serde_json::json!(format!("0x{}", "44".repeat(32)));
        assert!(matches!(
            one_finality_disposition(
                &FakePolygonRpc::new(101).with_receipt(serde_json::to_vec(&conflicting).unwrap())
            )
            .await,
            OrderFinalityDisposition::Conflict { .. }
        ));

        let mut unrelated: serde_json::Value =
            serde_json::from_slice(&standard_order_receipt()).unwrap();
        unrelated["result"]["logs"][0]["topics"][1] =
            serde_json::json!(format!("0x{}", "ff".repeat(32)));
        assert!(matches!(
            one_finality_disposition(
                &FakePolygonRpc::new(101).with_receipt(serde_json::to_vec(&unrelated).unwrap())
            )
            .await,
            OrderFinalityDisposition::Conflict { .. }
        ));
        assert!(matches!(
            one_finality_disposition(&FakePolygonRpc::new(101).with_canonical_hash("cc")).await,
            OrderFinalityDisposition::Conflict { .. }
        ));
    }

    /// PASS: Baseline fails closed without raw account attempts or complete-position receipts,
    /// while the same copied summary is accepted only with its retained preimages.
    #[test]
    fn baseline_requires_retained_account_and_position_evidence() {
        let account_id = AccountId::new("account").unwrap();
        let mut no_account = baseline_event(&account_id, 1);
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut no_account.payload {
            mark.account_state.evidence.clear();
            mark.account_state.evidence_hashes.clear();
            mark.venue_position_evidence.pages.clear();
        }
        assert!(matches!(
            derive_projection_rows_with_sources(
                &account_id,
                &[no_account],
                &baseline_sources(&account_id),
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut no_positions = baseline_event(&account_id, 1);
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut no_positions.payload {
            mark.venue_position_evidence.pages.clear();
        }
        assert!(matches!(
            derive_projection_rows_with_sources(
                &account_id,
                &[no_positions],
                &baseline_sources(&account_id),
            ),
            Err(ProjectionReducerError::InvalidPositionEvidence)
        ));

        let mut copied_cash = baseline_event(&account_id, 1);
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut copied_cash.payload {
            mark.account_state.collateral_balance = CollateralAmount::from_atomic(9_999_999);
        }
        assert!(matches!(
            derive_projection_rows_with_sources(
                &account_id,
                &[copied_cash],
                &baseline_sources(&account_id),
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut copied_hash = baseline_event(&account_id, 1);
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut copied_hash.payload {
            mark.account_state.evidence_hashes[0] = "rewritten".to_owned();
        }
        assert!(matches!(
            derive_projection_rows_with_sources(
                &account_id,
                &[copied_hash],
                &baseline_sources(&account_id),
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut copied_request_hash = baseline_event(&account_id, 1);
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut copied_request_hash.payload {
            mark.account_state.request_descriptor_hashes[0] = "rewritten".to_owned();
        }
        assert!(matches!(
            derive_projection_rows_with_sources(
                &account_id,
                &[copied_request_hash],
                &baseline_sources(&account_id),
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut corrupted_position_sources = baseline_sources(&account_id);
        corrupted_position_sources[0].raw_payload_hash = blake3::hash(b"rewritten");
        assert!(matches!(
            derive_projection_rows_with_sources(
                &account_id,
                &[baseline_event(&account_id, 1)],
                &corrupted_position_sources,
            ),
            Err(ProjectionReducerError::InvalidPositionEvidence)
        ));

        let accepted =
            derive_with_baseline_evidence(&account_id, &[baseline_event(&account_id, 1)], &[])
                .unwrap();
        assert_eq!(accepted.economic_cash, Some(dec!(10)));
        assert_eq!(accepted.baseline_sequence, Some(1));

        let mut negrisk = baseline_event(&account_id, 1);
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut negrisk.payload {
            mark.account_state.selected_spender =
                pe_venue_polymarket::CanaryV2Client::negrisk_spender().unwrap();
        }
        assert!(derive_with_baseline_evidence(&account_id, &[negrisk], &[]).is_ok());
    }

    /// PASS: approved admission and Prepared account reads are accepted only when their request
    /// descriptors bind the active Baseline account; failed reads retain the same binding check.
    #[test]
    fn admission_and_prepared_account_evidence_bind_the_active_baseline() {
        let account_a = AccountId::new("account").unwrap();
        let account_b = AccountId::new("account-b").unwrap();
        let wallet = "0x1111111111111111111111111111111111111111";
        let binding_b = account_binding_fixture(&account_b, wallet);
        let prepared = finality_prepared();
        let event = |seq, payload| LiveJournalEvent {
            account_id: account_a.clone(),
            seq,
            timestamp: OffsetDateTime::from_unix_timestamp(i64::try_from(seq).unwrap()).unwrap(),
            payload,
        };

        let valid_admission = approved_admission(&prepared);
        let valid = vec![
            baseline_event(&account_a, 1),
            event(2, LiveJournalPayload::AdmissionEvaluated(valid_admission)),
            event(
                3,
                LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            ),
        ];
        assert!(derive_with_baseline_evidence(&account_a, &valid, &[]).is_ok());

        let account_b_state = account_state_fixture_for_binding(
            CollateralAmount::from_atomic(10_000_000),
            OffsetDateTime::UNIX_EPOCH,
            &binding_b,
        );
        let mut substituted_prepared = prepared.clone();
        substituted_prepared.account_state = account_b_state.clone();
        let substituted_admission = approved_admission(&substituted_prepared);
        let substituted = vec![
            baseline_event(&account_a, 1),
            event(
                2,
                LiveJournalPayload::AdmissionEvaluated(substituted_admission),
            ),
            event(
                3,
                LiveJournalPayload::OrderPrepared(substituted_prepared.clone().into()),
            ),
        ];
        assert!(matches!(
            derive_with_baseline_evidence(&account_a, &substituted, &[]),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut prepared_only_substitution = valid.clone();
        if let LiveJournalPayload::OrderPrepared(order) = &mut prepared_only_substitution[2].payload
        {
            let order = Arc::make_mut(order);
            order.account_state = account_b_state.clone();
        }
        assert!(matches!(
            derive_with_baseline_evidence(&account_a, &prepared_only_substitution, &[]),
            Err(ProjectionReducerError::IdentityConflict)
        ));

        let mut credential_substitution = valid.clone();
        if let LiveJournalPayload::AdmissionEvaluated(admission) =
            &mut credential_substitution[1].payload
        {
            admission.frozen_binding.version = 2;
            admission.current_binding.version = 2;
        }
        assert!(matches!(
            derive_with_baseline_evidence(&account_a, &credential_substitution, &[]),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut descriptor_tamper = valid.clone();
        if let LiveJournalPayload::AdmissionEvaluated(admission) = &mut descriptor_tamper[1].payload
            && let Some(account_state) = &mut admission.account_state
        {
            account_state.request_descriptor_hashes[0] = "rewritten".to_owned();
        }
        assert!(matches!(
            derive_with_baseline_evidence(&account_a, &descriptor_tamper, &[]),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut refused = approved_admission(&prepared);
        let account_state = refused.account_state.take().unwrap();
        refused.account_read_failure_evidence = vec![account_state.evidence[0].clone()];
        refused.account_read_failure_request_descriptor_hashes =
            vec![account_state.request_descriptor_hashes[0].clone()];
        refused.account_read_failure_evidence_hashes =
            http_attempt_hashes(&refused.account_read_failure_evidence).unwrap();
        refused.verdict = pe_execution_core::LiveAdmissionVerdict::Refused(
            LiveAdmissionRefusal::AccountStateUnavailable(
                pe_execution_core::LiveAccountReadFailure::Authentication,
            ),
        );
        let refused_events = vec![
            baseline_event(&account_a, 1),
            event(2, LiveJournalPayload::AdmissionEvaluated(refused.clone())),
        ];
        assert!(matches!(
            derive_with_baseline_evidence(&account_a, &refused_events, &[]),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut refused_substitution = refused.clone();
        refused_substitution.account_read_failure_evidence =
            vec![account_b_state.evidence[0].clone()];
        refused_substitution.account_read_failure_request_descriptor_hashes =
            vec![account_b_state.request_descriptor_hashes[0].clone()];
        refused_substitution.account_read_failure_evidence_hashes =
            http_attempt_hashes(&refused_substitution.account_read_failure_evidence).unwrap();
        let refused_substituted_events = vec![
            baseline_event(&account_a, 1),
            event(
                2,
                LiveJournalPayload::AdmissionEvaluated(refused_substitution),
            ),
        ];
        assert!(matches!(
            derive_with_baseline_evidence(&account_a, &refused_substituted_events, &[]),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        refused.account_read_failure_request_descriptor_hashes[0] = "rewritten".to_owned();
        let refused_tamper = vec![
            baseline_event(&account_a, 1),
            event(2, LiveJournalPayload::AdmissionEvaluated(refused)),
        ];
        assert!(matches!(
            derive_with_baseline_evidence(&account_a, &refused_tamper, &[]),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));
    }

    /// PASS: strict reduction recomputes the pure risk decision and rejects a producer-recorded
    /// Approved decision whose snapshot deterministically trips the absolute-loss kill switch.
    #[test]
    fn strict_reducer_rejects_approved_admission_with_blocked_risk_snapshot() {
        let account_id = AccountId::new("risk-recheck").unwrap();
        let prepared = finality_prepared();
        let mut admission = approved_admission(&prepared);
        admission.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for(&admission.identity.dispatch_id, &account_id);
        admission.economic.risk.snapshot.absolute_pnl_bps = pe_core_types::BasisPoints(-1_000);
        admission.economic.risk.decision = RiskDecisionAudit::Approved;
        let events = vec![
            baseline_event(&account_id, 1),
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 2,
                timestamp: OffsetDateTime::from_unix_timestamp(2).unwrap(),
                payload: LiveJournalPayload::AdmissionEvaluated(admission),
            },
        ];

        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &events, &[]),
            Err(ProjectionReducerError::InvalidRiskDecision)
        ));
    }

    /// PASS: every crash seam after Approved and before Prepared reduces to one pending recovery
    /// key; resuming with Prepared or terminalizing with a typed failure consumes it exactly once.
    #[test]
    fn strict_reducer_converges_unmatched_approved_admission() {
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let event = |seq, payload| LiveJournalEvent {
            account_id: account_id.clone(),
            seq,
            timestamp: OffsetDateTime::from_unix_timestamp(i64::try_from(seq).unwrap()).unwrap(),
            payload,
        };
        for _seam in [
            "after_admission_append",
            "during_venue_preparation",
            "before_prepared_append",
        ] {
            let prefix = vec![
                baseline_event(&account_id, 1),
                event(
                    2,
                    LiveJournalPayload::AdmissionEvaluated(approved_admission(&prepared)),
                ),
            ];
            let pending = derive_with_baseline_evidence(&account_id, &prefix, &[]).unwrap();
            assert_eq!(
                pending.pending_approved_admission_keys,
                BTreeSet::from([prepared.identity.dispatch_id.clone()])
            );

            let mut resumed = prefix.clone();
            resumed.push(event(
                3,
                LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            ));
            let resumed = derive_with_baseline_evidence(&account_id, &resumed, &[]).unwrap();
            assert!(resumed.pending_approved_admission_keys.is_empty());
            assert!(resumed.validated_prepared_sequences.contains(&3));

            let mut terminalized = prefix;
            terminalized.push(event(
                3,
                LiveJournalPayload::OrderPreparationFailed(Box::new(
                    pe_execution_core::LiveOrderPreparationFailedAudit {
                        identity: prepared.identity.clone(),
                        failure: pe_execution_core::LiveOrderPreparationFailure::Venue,
                        control: None,
                    },
                )),
            ));
            let terminalized =
                derive_with_baseline_evidence(&account_id, &terminalized, &[]).unwrap();
            assert!(terminalized.pending_approved_admission_keys.is_empty());
            assert!(terminalized.validated_prepared_sequences.is_empty());
        }
    }

    /// PASS: the fan-out recovery inventory excludes an Approved admission at or before the
    /// verified QualificationStarted live prefix.
    /// FAIL: recovery lists, prepares, or posts an admission recorded at or before that prefix.
    #[tokio::test]
    async fn approved_recovery_excludes_pre_start_live_prefix() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let mut state = fanout_state(
            &dir,
            db,
            LiveAccountsSnapshot::default(),
            "http://127.0.0.1:9",
            None,
        );
        let account_id = AccountId::new("acct").unwrap();
        let mut prepared = finality_prepared();
        prepared.account_state = append_recovery_baseline(
            &state,
            &account_id,
            OffsetDateTime::UNIX_EPOCH,
            CollateralAmount::from_atomic(10_000_000),
        )
        .await;
        let _ = bind_activity_observation(
            &mut prepared,
            &account_id,
            fixture_receipt(5),
            fixture_receipt(6),
            OffsetDateTime::UNIX_EPOCH,
            OffsetDateTime::UNIX_EPOCH,
        );
        prepared.economic.risk.price_receipts.clear();
        bind_empty_live_risk_to_paper_prefix(&state, &mut prepared, OffsetDateTime::UNIX_EPOCH);
        append_economic_sources(
            &state,
            &mut prepared,
            &account_id,
            OffsetDateTime::UNIX_EPOCH,
            None,
            None,
        )
        .await;
        append_approved_admission(
            state.config.journal.as_ref(),
            &account_id,
            &prepared,
            OffsetDateTime::UNIX_EPOCH,
        );
        assert!(recovery_is_pending(&state).unwrap());

        let prefix = LiveJournal::verified_tail(&state.config.journal_path).unwrap();
        // The era prefix is fixed at boot, so the restarted live state starts after it.
        state.config.era_live_prefix = Some(prefix);
        state.live = std::sync::Mutex::new(LiveState::default());
        assert!(!recovery_is_pending(&state).unwrap());
    }

    /// PASS: a tampered Approved admission is rejected once, when the live state applies it, and
    /// both the idle hint and consuming recovery then read the account as closed.
    /// FAIL: either read reports no pending work or exposes the admission for recovery.
    #[tokio::test]
    async fn tampered_admission_closes_the_account_for_both_recovery_reads() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let state = fanout_state(
            &dir,
            db,
            LiveAccountsSnapshot::default(),
            "http://127.0.0.1:9",
            None,
        );
        let account_id = AccountId::new("idle-hint").unwrap();
        let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
        let mut prepared = finality_prepared();
        prepared.account_state = append_recovery_baseline(
            &state,
            &account_id,
            now,
            CollateralAmount::from_atomic(10_000_000),
        )
        .await;
        prepared.economic.admission.market.observed_at_unix = now.unix_timestamp();
        prepared.economic.admission.settlement.observed_at_unix = now.unix_timestamp();
        prepared.economic.admission.settlement.source_timestamp_unix = Some(now.unix_timestamp());
        prepared.economic.admission.scheduled_end_unix = now.unix_timestamp().checked_add(300);
        prepared.economic.risk.evaluated_at_unix_ms = unix_millis_i64(now);
        prepared.economic.risk.price_receipts.clear();
        let _ = bind_activity_observation(
            &mut prepared,
            &account_id,
            fixture_receipt(5),
            fixture_receipt(6),
            now,
            now,
        );
        bind_empty_live_risk_to_paper_prefix(&state, &mut prepared, now);
        append_economic_sources(&state, &mut prepared, &account_id, now, None, None).await;
        let mut admission = approved_admission(&prepared);
        admission.economic.risk.snapshot.absolute_pnl_bps = BasisPoints(-1_000);
        admission.economic.risk.decision = RiskDecisionAudit::Approved;
        state
            .config
            .journal
            .append(
                account_id,
                now,
                LiveJournalPayload::AdmissionEvaluated(admission),
            )
            .unwrap();

        assert!(matches!(
            recovery_is_pending(&state),
            Err(FanoutError::LiveState(LiveStateError::Rejected(_)))
        ));
        assert!(matches!(
            verified_recovery_inventory(&state),
            Err(FanoutError::LiveState(LiveStateError::Rejected(_)))
        ));
    }

    /// PASS: recovery exposes no admission when the same strict reducer rejects a zero-equity or
    /// duplicate same-era Baseline, even though the journal-only inventory can parse both logs.
    #[tokio::test]
    async fn recovery_requires_the_strict_source_backed_baseline_rule() {
        for duplicate in [false, true] {
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let state = fanout_state(
                &dir,
                db,
                LiveAccountsSnapshot::default(),
                "http://127.0.0.1:9",
                None,
            );
            let account_id = AccountId::new("acct").unwrap();
            let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
            let equity = if duplicate {
                CollateralAmount::from_atomic(10_000_000)
            } else {
                CollateralAmount::ZERO
            };
            let account_state = append_recovery_baseline(&state, &account_id, now, equity).await;
            if duplicate {
                let baseline = replay_live_account(&state, &account_id).unwrap()[0]
                    .payload
                    .clone();
                state
                    .config
                    .journal
                    .append(account_id.clone(), now, baseline)
                    .unwrap();
            }
            let mut prepared = finality_prepared();
            prepared.identity.idempotency_key =
                LiveOrderIdentity::idempotency_key_for(&prepared.identity.dispatch_id, &account_id);
            prepared.account_state = account_state;
            prepared.economic.admission.market.observed_at_unix = now.unix_timestamp();
            prepared.economic.admission.settlement.observed_at_unix = now.unix_timestamp();
            prepared.economic.admission.scheduled_end_unix = now.unix_timestamp().checked_add(300);
            prepared.economic.risk.evaluated_at_unix_ms =
                now.unix_timestamp().saturating_mul(1_000);
            prepared.economic.risk.price_receipts.clear();
            bind_empty_live_risk_to_paper_prefix(&state, &mut prepared, now);
            append_approved_admission(state.config.journal.as_ref(), &account_id, &prepared, now);

            if duplicate {
                assert!(matches!(
                    recovery_inventory(&state.config.journal_path, None),
                    Err(pe_execution_core::LiveJournalError::RequestBinding)
                ));
            } else {
                assert_eq!(
                    recovery_inventory(&state.config.journal_path, None)
                        .unwrap()
                        .approved_admissions
                        .len(),
                    1
                );
            }
            assert!(matches!(
                verified_recovery_inventory(&state),
                Err(FanoutError::LiveState(LiveStateError::Rejected(_)))
            ));
        }
    }

    /// PASS: crashes after a durable Refused admission or preparation failure leave a pending
    /// SQLite target that recovery deterministically terminalizes without appending another fact.
    /// FAIL: ordinary target processing owns terminal crash reconciliation or the terminal reason
    /// differs from the durable recovery outcome.
    #[tokio::test]
    async fn terminal_admission_crash_seams_reconcile_the_dispatch_projection() {
        for preparation_failed in [false, true] {
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let mut state = fanout_state(
                &dir,
                db.clone(),
                LiveAccountsSnapshot::default(),
                "http://127.0.0.1:9",
                None,
            );
            let now = OffsetDateTime::from_unix_timestamp(1_800_000_000).unwrap();
            stage(
                db.as_ref(),
                "dispatch-finality",
                now.unix_timestamp(),
                &["acct"],
            );
            let account_id = AccountId::new("acct").unwrap();
            let account_state = append_recovery_baseline(
                &state,
                &account_id,
                now,
                CollateralAmount::from_atomic(10_000_000),
            )
            .await;
            let mut prepared = finality_prepared();
            prepared.identity.idempotency_key =
                LiveOrderIdentity::idempotency_key_for(&prepared.identity.dispatch_id, &account_id);
            prepared.account_state = account_state;
            prepared.economic.admission.market.observed_at_unix = now.unix_timestamp();
            prepared.economic.admission.settlement.observed_at_unix = now.unix_timestamp();
            prepared.economic.admission.scheduled_end_unix = now.unix_timestamp().checked_add(300);
            prepared.economic.risk.evaluated_at_unix_ms =
                now.unix_timestamp().saturating_mul(1_000);
            prepared.economic.risk.price_receipts.clear();
            bind_empty_live_risk_to_paper_prefix(&state, &mut prepared, now);
            append_economic_sources(&state, &mut prepared, &account_id, now, None, None).await;
            if preparation_failed {
                append_approved_admission(
                    state.config.journal.as_ref(),
                    &account_id,
                    &prepared,
                    now,
                );
                state
                    .config
                    .journal
                    .append(
                        account_id,
                        now,
                        LiveJournalPayload::OrderPreparationFailed(Box::new(
                            pe_execution_core::LiveOrderPreparationFailedAudit {
                                identity: prepared.identity.clone(),
                                failure: pe_execution_core::LiveOrderPreparationFailure::Venue,
                                control: None,
                            },
                        )),
                    )
                    .unwrap();
            } else {
                let mut refused = approved_admission(&prepared);
                refused.requested_mode = LiveControlMode::Off;
                refused.effective_mode = LiveControlMode::Off;
                refused.account_state = None;
                refused.verdict = pe_execution_core::LiveAdmissionVerdict::Refused(
                    LiveAdmissionRefusal::ModeNotArmed,
                );
                state
                    .config
                    .journal
                    .append(
                        account_id,
                        now,
                        LiveJournalPayload::AdmissionEvaluated(refused),
                    )
                    .unwrap();
            }

            assert_eq!(
                db.dispatch_targets("dispatch-finality").unwrap()[0].state,
                "pending"
            );
            let inventory = verified_recovery_inventory(&state).unwrap();
            assert_eq!(inventory.terminal_admissions.len(), 1);
            assert!(recovery_is_pending(&state).unwrap());
            let journal_len = replay_live_account(&state, &AccountId::new("acct").unwrap())
                .unwrap()
                .len();
            run_recovery_pass(&mut state, || now, true).await.unwrap();
            let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
            assert_eq!(target.state, "terminal");
            assert_eq!(
                target.terminal_reason.as_deref(),
                Some(if preparation_failed {
                    "rejected"
                } else {
                    "admission_refused"
                })
            );
            assert!(db.unfinalized_ready_dispatch_seeds().unwrap().is_empty());
            assert_eq!(
                replay_live_account(&state, &AccountId::new("acct").unwrap())
                    .unwrap()
                    .len(),
                journal_len,
                "ordinary dispatch must not append a second admission"
            );
            assert!(!recovery_is_pending(&state).unwrap());
        }
    }

    /// PASS: a failed account request consumes exactly one descriptor bound to the active
    /// Baseline; an otherwise identical account-B descriptor and a tampered descriptor fail.
    #[test]
    fn transport_failure_descriptor_rejects_cross_account_substitution_and_tamper() {
        let account_a = AccountId::new("account").unwrap();
        let account_b = AccountId::new("account-b").unwrap();
        let wallet = "0x1111111111111111111111111111111111111111";
        let binding_a = account_binding_fixture(&account_a, wallet);
        let binding_b = account_binding_fixture(&account_b, wallet);
        let prepared = finality_prepared();
        let failure = pe_core_types::RawTransportFailure {
            source_id: "polymarket-clob-v2".to_owned(),
            endpoint_kind: "closed-only".to_owned(),
            method: "GET".to_owned(),
            path: "/auth/ban-status/closed-only".to_owned(),
            ordered_query: Vec::new(),
            attempt_ordinal: 1,
            observed_at: OffsetDateTime::UNIX_EPOCH,
            received_at: OffsetDateTime::UNIX_EPOCH,
            error_class: pe_core_types::TransportErrorClass::Connect,
            schema_version: 1,
            parser_version: 1,
            adapter_version: pe_venue_polymarket::SDK_VERSION.to_owned(),
        };
        let attempt = RawHttpAttempt::TransportFailure(failure);
        let mut refusal = approved_admission(&prepared);
        refusal.account_state = None;
        refusal.account_read_failure_evidence = vec![attempt.clone()];
        refusal.account_read_failure_evidence_hashes =
            http_attempt_hashes(&refusal.account_read_failure_evidence).unwrap();
        refusal.verdict = pe_execution_core::LiveAdmissionVerdict::Refused(
            LiveAdmissionRefusal::AccountStateUnavailable(
                pe_execution_core::LiveAccountReadFailure::Transport,
            ),
        );
        let event = |audit| LiveJournalEvent {
            account_id: account_a.clone(),
            seq: 2,
            timestamp: OffsetDateTime::from_unix_timestamp(2).unwrap(),
            payload: LiveJournalPayload::AdmissionEvaluated(audit),
        };

        refusal.account_read_failure_request_descriptor_hashes = vec![
            pe_execution_core::live_journal::request_descriptor_hash(
                &binding_a.request_descriptor_for_attempt(&attempt),
            )
            .unwrap(),
        ];
        assert!(
            derive_with_baseline_evidence(
                &account_a,
                &[baseline_event(&account_a, 1), event(refusal.clone())],
                &[],
            )
            .is_ok()
        );

        let mut substituted = refusal.clone();
        substituted.account_read_failure_request_descriptor_hashes = vec![
            pe_execution_core::live_journal::request_descriptor_hash(
                &binding_b.request_descriptor_for_attempt(&attempt),
            )
            .unwrap(),
        ];
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_a,
                &[baseline_event(&account_a, 1), event(substituted)],
                &[],
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        refusal.account_read_failure_request_descriptor_hashes[0] = "rewritten".to_owned();
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_a,
                &[baseline_event(&account_a, 1), event(refusal)],
                &[],
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));
    }

    /// PASS: strict reduction derives the ordered admission verdict and consumes one matching
    /// approval before Prepared; authentic underfunding, relabeling, reason/bound tampering, and
    /// a missing admission all fail closed while the unchanged fixture passes.
    #[test]
    fn strict_reducer_replays_ordered_admission_before_prepared() {
        let account_id = AccountId::new("account").unwrap();
        let binding =
            account_binding_fixture(&account_id, "0x1111111111111111111111111111111111111111");
        let prepared = finality_prepared();
        let event = |seq, payload| LiveJournalEvent {
            account_id: account_id.clone(),
            seq,
            timestamp: OffsetDateTime::from_unix_timestamp(i64::try_from(seq).unwrap()).unwrap(),
            payload,
        };
        let stream = |admission, prepared: Box<pe_execution_core::LiveOrderPreparedAudit>| {
            vec![
                baseline_event(&account_id, 1),
                event(2, LiveJournalPayload::AdmissionEvaluated(admission)),
                event(3, LiveJournalPayload::OrderPrepared(prepared.into())),
            ]
        };
        assert!(
            derive_with_baseline_evidence(
                &account_id,
                &stream(approved_admission(&prepared), prepared.clone()),
                &[],
            )
            .is_ok()
        );

        let underfunded_state = account_state_fixture_for_binding(
            CollateralAmount::from_atomic(1),
            OffsetDateTime::UNIX_EPOCH,
            &binding,
        );
        let mut underfunded_prepared = prepared.clone();
        underfunded_prepared.account_state = underfunded_state;
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &stream(
                    approved_admission(&underfunded_prepared),
                    underfunded_prepared.clone(),
                ),
                &[],
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut relabeled = approved_admission(&prepared);
        let account_state = relabeled.account_state.take().unwrap();
        relabeled.account_read_failure_evidence = account_state.evidence;
        relabeled.account_read_failure_request_descriptor_hashes =
            account_state.request_descriptor_hashes;
        relabeled.account_read_failure_evidence_hashes =
            http_attempt_hashes(&relabeled.account_read_failure_evidence).unwrap();
        relabeled.verdict = pe_execution_core::LiveAdmissionVerdict::Refused(
            LiveAdmissionRefusal::AccountStateUnavailable(
                pe_execution_core::LiveAccountReadFailure::Authentication,
            ),
        );
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &[
                    baseline_event(&account_id, 1),
                    event(2, LiveJournalPayload::AdmissionEvaluated(relabeled))
                ],
                &[],
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut valid_authentication_failure = approved_admission(&prepared);
        let mut failed_account = valid_authentication_failure.account_state.take().unwrap();
        let response = failed_account
            .evidence
            .iter_mut()
            .find_map(|attempt| match attempt {
                RawHttpAttempt::Response(response) if response.endpoint_kind == "geoblock" => {
                    Some(response)
                }
                RawHttpAttempt::Response(_) | RawHttpAttempt::TransportFailure(_) => None,
            })
            .unwrap();
        response.status = 401;
        valid_authentication_failure.account_read_failure_evidence = failed_account.evidence;
        valid_authentication_failure.account_read_failure_request_descriptor_hashes =
            failed_account.request_descriptor_hashes;
        valid_authentication_failure.account_read_failure_evidence_hashes =
            http_attempt_hashes(&valid_authentication_failure.account_read_failure_evidence)
                .unwrap();
        valid_authentication_failure.verdict = pe_execution_core::LiveAdmissionVerdict::Refused(
            LiveAdmissionRefusal::AccountStateUnavailable(
                pe_execution_core::LiveAccountReadFailure::Authentication,
            ),
        );
        assert!(
            derive_with_baseline_evidence(
                &account_id,
                &[
                    baseline_event(&account_id, 1),
                    event(
                        2,
                        LiveJournalPayload::AdmissionEvaluated(valid_authentication_failure),
                    ),
                ],
                &[],
            )
            .is_ok()
        );

        let mut wrong_reason = approved_admission(&underfunded_prepared);
        wrong_reason.verdict = pe_execution_core::LiveAdmissionVerdict::Refused(
            LiveAdmissionRefusal::InsufficientBalance {
                required: CollateralAmount::from_atomic(1),
                available: CollateralAmount::from_atomic(1),
            },
        );
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &[
                    baseline_event(&account_id, 1),
                    event(2, LiveJournalPayload::AdmissionEvaluated(wrong_reason))
                ],
                &[],
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut wrong_bound_prepared = prepared.clone();
        wrong_bound_prepared.economic.balance.worst_case_debit = CollateralAmount::from_atomic(1);
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &stream(
                    approved_admission(&wrong_bound_prepared),
                    wrong_bound_prepared,
                ),
                &[],
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &[
                    baseline_event(&account_id, 1),
                    event(2, LiveJournalPayload::OrderPrepared(prepared.into())),
                ],
                &[],
            ),
            Err(ProjectionReducerError::MissingApprovedAdmission)
        ));
    }

    /// PASS: valid account-B responses and empty position pages cannot establish account A's
    /// Baseline or Daily mark after the copied account/request labels are changed to A.
    #[test]
    fn baseline_rejects_cross_account_evidence_even_when_positions_are_empty() {
        let account_a = AccountId::new("account-a").unwrap();
        let account_b = AccountId::new("account-b").unwrap();
        let wallet = "0x1111111111111111111111111111111111111111";
        let binding_a = account_binding_fixture(&account_a, wallet);
        let binding_b = account_binding_fixture(&account_b, wallet);
        let (account_b_positions, account_b_sources) =
            empty_position_evidence(120, OffsetDateTime::UNIX_EPOCH, &binding_b);
        let mut copied_account = baseline_event(&account_a, 1);
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut copied_account.payload {
            mark.account_state = account_state_fixture_for_binding(
                CollateralAmount::from_whole(10).unwrap(),
                OffsetDateTime::UNIX_EPOCH,
                &binding_b,
            );
            mark.account_binding = binding_a.clone();
            mark.venue_position_evidence = account_b_positions.clone();
        }
        assert!(matches!(
            derive_projection_rows_with_sources(&account_a, &[copied_account], &account_b_sources,),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut copied_positions = baseline_event(&account_a, 1);
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut copied_positions.payload {
            mark.venue_position_evidence = account_b_positions.clone();
        }
        assert!(matches!(
            derive_projection_rows_with_sources(
                &account_a,
                &[copied_positions],
                &account_b_sources,
            ),
            Err(ProjectionReducerError::InvalidPositionEvidence)
        ));

        let daily_at = OffsetDateTime::from_unix_timestamp(86_401).unwrap();
        let mut copied_daily = baseline_event(&account_a, 2);
        copied_daily.timestamp = daily_at;
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut copied_daily.payload {
            mark.kind = MarkKind::Daily;
            mark.cutoff_unix = 86_400;
            mark.account_state = account_state_fixture_for_binding(
                CollateralAmount::from_whole(10).unwrap(),
                daily_at,
                &binding_b,
            );
            mark.venue_position_evidence = account_b_positions.clone();
        }
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_a,
                &[baseline_event(&account_a, 1), copied_daily],
                &account_b_sources,
            ),
            Err(ProjectionReducerError::InvalidAccountEvidence)
        ));

        let mut copied_daily_positions = baseline_event(&account_a, 2);
        copied_daily_positions.timestamp = OffsetDateTime::from_unix_timestamp(86_401).unwrap();
        if let LiveJournalPayload::AccountPortfolioMarked(mark) =
            &mut copied_daily_positions.payload
        {
            mark.kind = MarkKind::Daily;
            mark.cutoff_unix = 86_400;
            mark.venue_position_evidence = account_b_positions;
        }
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_a,
                &[baseline_event(&account_a, 1), copied_daily_positions],
                &account_b_sources,
            ),
            Err(ProjectionReducerError::InvalidPositionEvidence)
        ));
    }

    /// PASS: a second Baseline in one account era is a typed reducer conflict.
    #[test]
    fn second_baseline_in_the_same_era_conflicts() {
        let account_id = AccountId::new("account").unwrap();
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &[
                    baseline_event(&account_id, 0),
                    baseline_event(&account_id, 1)
                ],
                &[],
            ),
            Err(ProjectionReducerError::DuplicateBaseline)
        ));
    }

    /// PASS: a repeated Daily cutoff in one account era is a typed reducer conflict.
    #[test]
    fn duplicate_daily_cutoff_conflicts() {
        let account_id = AccountId::new("account").unwrap();
        let mut daily = baseline_event(&account_id, 2);
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut daily.payload {
            mark.kind = MarkKind::Daily;
            mark.cutoff_unix = 86_400;
        }
        let mut repeated = daily.clone();
        repeated.seq = 3;
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &[baseline_event(&account_id, 1), daily, repeated],
                &[],
            ),
            Err(ProjectionReducerError::DuplicateDailyMark)
        ));
    }

    /// PASS: Daily replay rejects non-monotonic UTC-midnight cutoffs.
    #[test]
    fn daily_marks_require_causal_midnight_evidence() {
        let account_id = AccountId::new("account").unwrap();
        let mut first = baseline_event(&account_id, 2);
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut first.payload {
            mark.kind = MarkKind::Daily;
            mark.cutoff_unix = 86_400;
        }
        let mut earlier = first.clone();
        earlier.seq = 3;
        if let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut earlier.payload {
            mark.cutoff_unix = 0;
        }
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &[baseline_event(&account_id, 1), first.clone(), earlier],
                &[],
            ),
            Err(ProjectionReducerError::InvalidDailyMark)
        ));
    }

    /// PASS: unexplained authenticated cash movement blocks the strict live posture.
    #[test]
    fn cash_drift_is_rejected_at_one_atomic_unit() {
        assert!(
            require_cash_reconciliation(
                CollateralAmount::from_atomic(7_000_000),
                dec!(10),
                CollateralAmount::from_atomic(3_000_000),
            )
            .is_ok()
        );
        assert!(matches!(
            require_cash_reconciliation(
                CollateralAmount::from_atomic(7_000_001),
                dec!(10),
                CollateralAmount::from_atomic(3_000_000),
            ),
            Err(ProjectionReducerError::CashMismatch)
        ));
    }

    fn finalized_fill_event(
        account_id: &AccountId,
        prepared: &pe_execution_core::LiveOrderPreparedAudit,
        seq: u64,
        prepared_seq: u64,
    ) -> LiveJournalEvent {
        let polygon_response = |endpoint_kind: &str,
                                rpc_method: &str,
                                rpc_params: serde_json::Value,
                                body: Vec<u8>| {
            RawHttpAttempt::Response(pe_core_types::RawHttpResponse {
                source_id: "polygon-receipt-rpc".to_owned(),
                endpoint_kind: endpoint_kind.to_owned(),
                method: "POST".to_owned(),
                path: "fixture://polygon".to_owned(),
                ordered_query: vec![
                    ("rpc_method".to_owned(), rpc_method.to_owned()),
                    ("rpc_params".to_owned(), rpc_params.to_string()),
                ],
                status: 200,
                headers: Vec::new(),
                body,
                attempt_ordinal: 1,
                source_at: None,
                observed_at: OffsetDateTime::UNIX_EPOCH,
                received_at: OffsetDateTime::UNIX_EPOCH,
                schema_version: 1,
                parser_version: 1,
                adapter_version: "fixture".to_owned(),
            })
        };
        let transaction_hash = format!("0x{}", "11".repeat(32));
        let mut receipt: serde_json::Value =
            serde_json::from_slice(&standard_order_receipt()).unwrap();
        receipt["result"]["logs"][0]["topics"][1] = serde_json::json!(prepared.prepared.order_hash);
        LiveJournalEvent {
            account_id: account_id.clone(),
            seq,
            timestamp: OffsetDateTime::from_unix_timestamp(10).unwrap(),
            payload: LiveJournalPayload::OrderFillFinalized(Arc::new(OrderFillFinalizedAudit {
                identity: prepared.identity.clone(),
                prepared_journal_seq: prepared_seq,
                principal: CollateralAmount::from_atomic(2_500_000),
                quantity: ShareAmount::from_atomic(3_125_000),
                fee: CollateralAmount::from_atomic(120),
                matched_logs: vec![MatchedLogIdentity {
                    transaction_hash: transaction_hash.clone(),
                    log_index: 7,
                }],
                chain_id: 137,
                finalized_head: 100,
                receipts: vec![
                    polygon_response(
                        "polygon-chain-id",
                        "eth_chainId",
                        serde_json::json!([]),
                        br#"{"jsonrpc":"2.0","id":1,"result":"0x89"}"#.to_vec(),
                    ),
                    polygon_response(
                        "polygon-transaction-receipt",
                        "eth_getTransactionReceipt",
                        serde_json::json!([transaction_hash]),
                        serde_json::to_vec(&receipt).unwrap(),
                    ),
                ],
                blocks: vec![polygon_response(
                    "polygon-finalized-block",
                    "eth_getBlockByNumber",
                    serde_json::json!(["finalized", false]),
                    serde_json::to_vec(&serde_json::json!({
                        "jsonrpc": "2.0",
                        "id": 1,
                        "result": {
                            "number": "0x64",
                            "hash": format!("0x{}", "aa".repeat(32)),
                        }
                    }))
                    .unwrap(),
                )],
            })),
        }
    }

    fn resolution_event(account_id: &AccountId, seq: u64) -> LiveJournalEvent {
        LiveJournalEvent {
            account_id: account_id.clone(),
            seq,
            timestamp: OffsetDateTime::from_unix_timestamp(20).unwrap(),
            payload: LiveJournalPayload::ResolutionFinalized(Arc::new(
                pe_execution_core::ResolutionFinalizedAudit {
                    condition_id: PolymarketConditionId(format!("0x{}", "77".repeat(32))),
                    payout_by_outcome_index_json: BinaryPayoutVector::winner(0)
                        .unwrap()
                        .canonical_json(),
                    source_append_receipt: AppendReceipt {
                        sequence: EventSeq(2),
                        this_hash: blake3::Hash::from_bytes([2; 32]),
                    },
                },
            )),
        }
    }

    fn resolution_source_envelope(event: &LiveJournalEvent) -> EventEnvelope {
        let LiveJournalPayload::ResolutionFinalized(resolution) = &event.payload else {
            unreachable!();
        };
        let payout =
            BinaryPayoutVector::from_canonical_json(&resolution.payout_by_outcome_index_json)
                .unwrap();
        let [first, second] = *payout.decimals();
        let is_half = first == dec!(0.5) && second == dec!(0.5);
        let payload = serde_json::to_vec(&serde_json::json!({
            "active": false,
            "closed": true,
            "condition_id": resolution.condition_id.0,
            "end_date_iso": "2024-09-10T00:00:00Z",
            "is_50_50_outcome": is_half,
            "tokens": [
                {"token_id":"123", "outcome":"Yes", "price":first, "winner":first == Decimal::ONE},
                {"token_id":"124", "outcome":"No", "price":second, "winner":second == Decimal::ONE}
            ]
        }))
        .unwrap();
        EventEnvelope {
            seq: resolution.source_append_receipt.sequence,
            source_id: SourceId("polymarket.clob.resolution".to_owned()),
            schema_version: pe_source_polymarket_public::CLOB_RESOLUTION_SCHEMA_VERSION,
            parser_version: pe_source_polymarket_public::CLOB_RESOLUTION_PARSER_VERSION,
            observed_at: SourceTimestamp(OffsetDateTime::UNIX_EPOCH),
            received_at: ReceivedAt(OffsetDateTime::UNIX_EPOCH),
            content_type: ContentType::Json,
            raw_payload_hash: blake3::hash(&payload),
            prev_hash: blake3::Hash::from_bytes([1; 32]),
            this_hash: resolution.source_append_receipt.this_hash,
            payload,
        }
    }

    /// PASS: a finalized fill entirely before the account's first Baseline causes no resolution
    /// GET and appends no current-era `ResolutionFinalized` fact, even when the loopback endpoint
    /// would report the market resolved.
    /// FAIL: resolution discovery observes the pre-Baseline fill, reaches the loopback server, or
    /// grows the journal.
    #[tokio::test]
    async fn redemption_recovery_ignores_pre_baseline_fills() {
        async fn resolved_market(State(hits): State<Arc<AtomicUsize>>) -> Json<serde_json::Value> {
            hits.fetch_add(1, Ordering::SeqCst);
            Json(serde_json::json!({
                "active": false,
                "closed": true,
                "condition_id": format!("0x{}", "77".repeat(32)),
                "tokens": [
                    {"token_id":"123", "outcome":"Yes", "price":"1", "winner":true},
                    {"token_id":"124", "outcome":"No", "price":"0", "winner":false}
                ]
            }))
        }

        let hits = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .fallback(get(resolved_market))
            .with_state(Arc::clone(&hits));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });

        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let snapshot = LiveAccountsSnapshot::from_rows(Vec::new(), &[]);
        let mut state = fanout_state(&dir, db, snapshot, "http://127.0.0.1:9", None);
        state.config.clob_base_url = format!("http://{address}");
        let account_id = AccountId::new("pre-baseline-redemption").unwrap();
        let prepared = finality_prepared();
        let prepared_event = state
            .config
            .journal
            .append(
                account_id.clone(),
                OffsetDateTime::from_unix_timestamp(1).unwrap(),
                LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            )
            .unwrap();
        let finalized = finalized_fill_event(
            &account_id,
            &prepared,
            prepared_event.seq.saturating_add(1),
            prepared_event.seq,
        );
        state
            .config
            .journal
            .append(
                account_id.clone(),
                OffsetDateTime::from_unix_timestamp(2).unwrap(),
                finalized.payload,
            )
            .unwrap();
        append_recovery_baseline(
            &state,
            &account_id,
            OffsetDateTime::from_unix_timestamp(3).unwrap(),
            CollateralAmount::from_atomic(10_000_000),
        )
        .await;
        let before = replay_account(&state.config.journal_path, &account_id)
            .unwrap()
            .len();
        let events = replay_live_account(&state, &account_id).unwrap();
        assert_eq!(events.len(), 1);
        assert!(matches!(
            events[0].payload,
            LiveJournalPayload::AccountPortfolioMarked(_)
        ));

        let conditions = sync_live(&state)
            .unwrap()
            .view(&account_id)
            .unwrap()
            .unwrap()
            .financial
            .main
            .resolvable_conditions()
            .unwrap();
        assert!(conditions.is_empty());
        discover_live_resolutions(
            &state,
            &account_id,
            conditions,
            &mut BTreeMap::new(),
            OffsetDateTime::from_unix_timestamp(4).unwrap(),
        )
        .await;

        assert_eq!(hits.load(Ordering::SeqCst), 0);
        assert_eq!(
            replay_account(&state.config.journal_path, &account_id)
                .unwrap()
                .len(),
            before
        );
        server.abort();
    }

    /// PASS: live resolution floors an aggregate half payout once and credits a losing outcome zero.
    #[test]
    fn live_resolution_half_payout_and_loser_are_exact() {
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let mut half_fill = finalized_fill_event(&account_id, &prepared, 5, 3);
        if let LiveJournalPayload::OrderFillFinalized(fill) = &mut half_fill.payload {
            let fill = Arc::make_mut(fill);
            fill.quantity = ShareAmount::from_atomic(3_125_001);
            if let Some(RawHttpAttempt::Response(response)) = fill.receipts.get_mut(1) {
                response.body = receipt_with_word(3, 3_125_001);
            }
        }
        let mut half_resolution = resolution_event(&account_id, 5);
        if let LiveJournalPayload::ResolutionFinalized(resolution) = &mut half_resolution.payload {
            let resolution = Arc::make_mut(resolution);
            resolution.payout_by_outcome_index_json =
                BinaryPayoutVector::fifty_fifty().canonical_json();
        }
        let half_source = resolution_source_envelope(&half_resolution);
        let half = derive_with_baseline_evidence(
            &account_id,
            &[
                baseline_event(&account_id, 1),
                approved_admission_event(
                    &account_id,
                    &prepared,
                    2,
                    OffsetDateTime::from_unix_timestamp(5).unwrap(),
                ),
                LiveJournalEvent {
                    account_id: account_id.clone(),
                    seq: 3,
                    timestamp: OffsetDateTime::from_unix_timestamp(5).unwrap(),
                    payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
                },
                finality_matched_event(
                    &account_id,
                    &prepared,
                    3,
                    OffsetDateTime::from_unix_timestamp(6).unwrap(),
                ),
                half_fill,
                half_resolution,
            ],
            &[half_source],
        )
        .unwrap();
        assert_eq!(half.receivable, dec!(1.562500));
        assert_eq!(half.economic_cash, Some(dec!(9.062380)));

        let mut losing_resolution = resolution_event(&account_id, 5);
        if let LiveJournalPayload::ResolutionFinalized(resolution) = &mut losing_resolution.payload
        {
            let resolution = Arc::make_mut(resolution);
            resolution.payout_by_outcome_index_json =
                BinaryPayoutVector::winner(1).unwrap().canonical_json();
        }
        let losing_source = resolution_source_envelope(&losing_resolution);
        let losing = derive_with_baseline_evidence(
            &account_id,
            &[
                baseline_event(&account_id, 1),
                approved_admission_event(
                    &account_id,
                    &prepared,
                    2,
                    OffsetDateTime::from_unix_timestamp(5).unwrap(),
                ),
                LiveJournalEvent {
                    account_id: account_id.clone(),
                    seq: 3,
                    timestamp: OffsetDateTime::from_unix_timestamp(5).unwrap(),
                    payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
                },
                finality_matched_event(
                    &account_id,
                    &prepared,
                    4,
                    OffsetDateTime::from_unix_timestamp(6).unwrap(),
                ),
                finalized_fill_event(&account_id, &prepared, 5, 3),
                losing_resolution,
            ],
            &[losing_source],
        )
        .unwrap();
        assert_eq!(losing.receivable, Decimal::ZERO);
        assert_eq!(losing.economic_cash, Some(dec!(7.499880)));
    }

    /// PASS: a post-cutoff fill remains part of the Daily event's current custody state, so an
    /// otherwise valid empty response cannot hide it behind the cutoff-bounded projection.
    #[test]
    fn daily_rejects_empty_current_inventory_that_hides_a_post_cutoff_fill() {
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let binding =
            account_binding_fixture(&account_id, "0x1111111111111111111111111111111111111111");
        let daily_at = OffsetDateTime::from_unix_timestamp(86_402).unwrap();
        let (position_evidence, position_sources) =
            empty_position_evidence(120, daily_at, &binding);
        let mut fill = finalized_fill_event(&account_id, &prepared, 5, 3);
        fill.timestamp = OffsetDateTime::from_unix_timestamp(86_401).unwrap();
        let daily = LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 5,
            timestamp: daily_at,
            payload: LiveJournalPayload::AccountPortfolioMarked(Box::new(
                pe_execution_core::AccountPortfolioMarkedAudit {
                    kind: MarkKind::Daily,
                    cutoff_unix: 86_400,
                    account_binding: binding.clone(),
                    account_state: account_state_fixture_for_binding(
                        CollateralAmount::from_decimal_exact(dec!(7.499880)).unwrap(),
                        daily_at,
                        &binding,
                    ),
                    venue_positions: Vec::new(),
                    venue_position_evidence: position_evidence,
                    marked_positions: Vec::new(),
                    prices: Vec::new(),
                    equity: CollateralAmount::from_whole(10).unwrap(),
                },
            )),
        };
        let events = vec![
            baseline_event(&account_id, 1),
            approved_admission_event(
                &account_id,
                &prepared,
                2,
                OffsetDateTime::from_unix_timestamp(5).unwrap(),
            ),
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 3,
                timestamp: OffsetDateTime::from_unix_timestamp(86_401).unwrap(),
                payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            },
            finality_matched_event(
                &account_id,
                &prepared,
                3,
                OffsetDateTime::from_unix_timestamp(86_401).unwrap(),
            ),
            fill,
            daily,
        ];
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &events, &position_sources),
            Err(ProjectionReducerError::CustodyInventoryMismatch)
        ));
    }

    /// PASS: a catch-up Daily mark rejects an absent price preimage, then accepts the real
    /// classified response while ignoring a resolution received after its cutoff.
    #[test]
    fn daily_mark_replays_the_cutoff_bounded_financial_view() {
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let mut resolution = resolution_event(&account_id, 5);
        resolution.timestamp = OffsetDateTime::from_unix_timestamp(86_401).unwrap();
        let source = resolution_source_envelope(&resolution);
        let account_binding =
            account_binding_fixture(&account_id, "0x1111111111111111111111111111111111111111");
        let current_position = CanonicalPositionAudit {
            condition_id: prepared.prepared.condition_id.clone(),
            outcome_index: 0,
            token_id: prepared.prepared.token_id.clone(),
            size: ShareAmount::from_atomic(3_125_000),
            redeemable: true,
        };
        let redeemable_body = serde_json::to_vec(&serde_json::json!([{
            "proxyWallet": account_binding.custody_wallet,
            "asset": prepared.prepared.token_id.0,
            "conditionId": prepared.prepared.condition_id.0,
            "outcomeIndex": 0,
            "size": "3.125",
            "negativeRisk": false,
        }]))
        .unwrap();
        let (daily_position_evidence, daily_position_sources) = position_evidence(
            120,
            OffsetDateTime::from_unix_timestamp(86_402).unwrap(),
            &account_binding,
            [b"[]".to_vec(), redeemable_body],
        );
        let cash = CollateralAmount::from_decimal_exact(dec!(7.499880)).unwrap();
        let daily = LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 6,
            timestamp: OffsetDateTime::from_unix_timestamp(86_402).unwrap(),
            payload: LiveJournalPayload::AccountPortfolioMarked(Box::new(
                pe_execution_core::AccountPortfolioMarkedAudit {
                    kind: MarkKind::Daily,
                    cutoff_unix: 86_400,
                    account_binding: account_binding.clone(),
                    account_state: account_state_fixture_for_binding(
                        cash,
                        OffsetDateTime::from_unix_timestamp(86_402).unwrap(),
                        &account_binding,
                    ),
                    venue_positions: vec![current_position],
                    venue_position_evidence: daily_position_evidence,
                    marked_positions: vec![CanonicalPositionAudit {
                        condition_id: prepared.prepared.condition_id.clone(),
                        outcome_index: 0,
                        token_id: prepared.prepared.token_id.clone(),
                        size: ShareAmount::from_atomic(3_125_000),
                        redeemable: false,
                    }],
                    prices: vec![pe_execution_core::MarkPrice {
                        condition_id: prepared.prepared.condition_id.clone(),
                        outcome_index: 0,
                        price: Price::new(dec!(0.5)).unwrap(),
                        receipt: fixture_receipt(9),
                        observed_unix: 86_400,
                    }],
                    equity: CollateralAmount::from_decimal_exact(dec!(9.062380)).unwrap(),
                },
            )),
        };
        let events = vec![
            baseline_event(&account_id, 1),
            approved_admission_event(
                &account_id,
                &prepared,
                2,
                OffsetDateTime::from_unix_timestamp(5).unwrap(),
            ),
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 3,
                timestamp: OffsetDateTime::from_unix_timestamp(5).unwrap(),
                payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            },
            finality_matched_event(
                &account_id,
                &prepared,
                4,
                OffsetDateTime::from_unix_timestamp(6).unwrap(),
            ),
            finalized_fill_event(&account_id, &prepared, 5, 3),
            resolution,
            daily,
        ];
        let mut retained_sources = vec![source.clone()];
        retained_sources.extend(daily_position_sources.clone());
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &events, &retained_sources),
            Err(ProjectionReducerError::InvalidPriceEvidence)
        ));
        let price_source = source_envelope(
            fixture_receipt(9),
            "pe-service.clob-prices-history",
            br#"{"history":[{"t":86400,"p":"0.5"}]}"#.to_vec(),
            OffsetDateTime::from_unix_timestamp(86_402).unwrap(),
        );
        let mut copied_price_events = events.clone();
        if let Some(LiveJournalEvent {
            payload: LiveJournalPayload::AccountPortfolioMarked(mark),
            ..
        }) = copied_price_events.last_mut()
            && let Some(price) = mark.prices.first_mut()
        {
            price.price = Price::new(dec!(0.6)).unwrap();
        }
        let mut copied_sources = vec![source.clone(), price_source.clone()];
        copied_sources.extend(daily_position_sources.clone());
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &copied_price_events, &copied_sources),
            Err(ProjectionReducerError::InvalidPriceEvidence)
        ));
        let mut invalid_hash_source = price_source.clone();
        invalid_hash_source.raw_payload_hash = blake3::hash(b"different");
        let mut invalid_hash_sources = vec![source.clone(), invalid_hash_source];
        invalid_hash_sources.extend(daily_position_sources.clone());
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &events, &invalid_hash_sources),
            Err(ProjectionReducerError::InvalidPriceEvidence)
        ));
        let mut copied_historical_inventory = events.clone();
        if let Some(LiveJournalEvent {
            payload: LiveJournalPayload::AccountPortfolioMarked(mark),
            ..
        }) = copied_historical_inventory.last_mut()
        {
            mark.venue_positions = mark.marked_positions.clone();
        }
        let mut copied_inventory_sources = vec![source.clone(), price_source.clone()];
        copied_inventory_sources.extend(daily_position_sources.clone());
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &copied_historical_inventory,
                &copied_inventory_sources,
            ),
            Err(ProjectionReducerError::CustodyInventoryMismatch)
        ));
        let mut accepted_sources = vec![source, price_source];
        accepted_sources.extend(daily_position_sources);
        let derived = derive_with_filtered_source_equivalence(
            &account_id,
            &events,
            &accepted_sources,
            &[2, 9, 100, 101, 120, 121],
        );
        assert_eq!(
            derived.daily_marks.get(&86_400),
            Some(&CollateralAmount::from_decimal_exact(dec!(9.062380)).unwrap())
        );
        assert_eq!(derived.economic_cash, Some(dec!(10.624880)));
    }

    /// PASS: removing an account from configuration retains its journal-frozen recovery binding.
    #[test]
    fn journal_account_recovery_does_not_require_the_account_projection() {
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let recovered = journal_recovery_account(
            &account_id,
            &[Arc::new(LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 1,
                timestamp: OffsetDateTime::UNIX_EPOCH,
                payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            })],
        )
        .unwrap();
        assert_eq!(recovered.account_id, account_id);
        assert_eq!(
            recovered.credential_binding,
            Some((
                prepared.frozen_binding.version,
                prepared.frozen_binding.key_id.clone()
            ))
        );
        assert_eq!(
            recovered.custody_wallet_address.as_deref(),
            Some(prepared.prepared.funder.as_str())
        );
        assert!(!recovered.is_armed());
    }

    /// PASS: resolution changes economics once; custody reconciliation changes no equity.
    #[test]
    fn finalized_resolution_and_custody_replay_converge_once() {
        let account_id = AccountId::new("account").unwrap();
        let prepared = finality_prepared();
        let repeated_fill = finalized_fill_event(&account_id, &prepared, 6, 3);
        let mut events = vec![
            baseline_event(&account_id, 1),
            approved_admission_event(
                &account_id,
                &prepared,
                2,
                OffsetDateTime::from_unix_timestamp(5).unwrap(),
            ),
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 3,
                timestamp: OffsetDateTime::from_unix_timestamp(5).unwrap(),
                payload: LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            },
            finality_matched_event(
                &account_id,
                &prepared,
                4,
                OffsetDateTime::from_unix_timestamp(6).unwrap(),
            ),
            finalized_fill_event(&account_id, &prepared, 5, 3),
        ];
        let filled = derive_with_baseline_evidence(&account_id, &events, &[]).unwrap();
        assert_eq!(filled.positions.len(), 1);
        assert!(filled.positions.first().is_some_and(|position| {
            position.long_contracts == dec!(3.125000)
                && position.short_contracts == Decimal::ZERO
                && position.cost_basis == dec!(2.500120)
        }));
        let mut conflicting_fill = repeated_fill.clone();
        if let LiveJournalPayload::OrderFillFinalized(finalized) = &mut conflicting_fill.payload {
            let finalized = Arc::make_mut(finalized);
            finalized.finalized_head = 101;
        }
        let mut conflicting_events = events.clone();
        conflicting_events.push(conflicting_fill);
        assert!(derive_with_baseline_evidence(&account_id, &conflicting_events, &[]).is_err());

        let mut invented_fill = finalized_fill_event(&account_id, &prepared, 6, 3);
        if let LiveJournalPayload::OrderFillFinalized(finalized) = &mut invented_fill.payload {
            let finalized = Arc::make_mut(finalized);
            finalized.receipts.clear();
            finalized.blocks.clear();
        }
        let mut invented_events = events.clone();
        invented_events.push(invented_fill);
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &invented_events, &[]),
            Err(ProjectionReducerError::InvalidFinalityEvidence)
        ));

        let first_resolution = resolution_event(&account_id, 6);
        let resolution_source = resolution_source_envelope(&first_resolution);
        events.extend([
            repeated_fill,
            first_resolution,
            resolution_event(&account_id, 7),
        ]);
        let resolved = derive_with_baseline_evidence(
            &account_id,
            &events,
            std::slice::from_ref(&resolution_source),
        )
        .unwrap();
        assert_eq!(resolved.economic_cash, Some(dec!(10.624880)));
        assert_eq!(resolved.receivable, dec!(3.125000));
        assert!(resolved.positions.is_empty());
        assert_eq!(resolved.custody_positions.len(), 1);
        assert!(
            resolved
                .custody_positions
                .first()
                .is_some_and(|position| position.redeemable)
        );

        let reconciled_cash = CollateralAmount::from_decimal_exact(dec!(10.624880)).unwrap();
        let redemption_identity = RedemptionAttemptIdentity {
            account_id: account_id.clone(),
            condition_id: PolymarketConditionId(format!("0x{}", "77".repeat(32))),
            adapter: "adapter".to_owned(),
            custody_wallet: prepared.prepared.funder.clone(),
        };
        let custody_binding = account_binding_fixture(&account_id, &prepared.prepared.funder);
        let (custody_position_evidence, custody_sources) = empty_position_evidence(
            110,
            OffsetDateTime::from_unix_timestamp(30).unwrap(),
            &custody_binding,
        );
        let custody_audit = pe_execution_core::RedemptionCustodyReconciledAudit {
            identity: redemption_identity.clone(),
            account_state: account_state_fixture_for_binding(
                reconciled_cash,
                OffsetDateTime::from_unix_timestamp(30).unwrap(),
                &custody_binding,
            ),
            venue_positions: Vec::new(),
            venue_position_receipts: custody_position_evidence
                .pages
                .iter()
                .map(|page| page.receipt)
                .collect(),
        };
        events.push(LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 8,
            timestamp: OffsetDateTime::from_unix_timestamp(30).unwrap(),
            payload: LiveJournalPayload::RedemptionCustodyReconciled(Arc::new(
                custody_audit.clone(),
            )),
        });
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &events,
                std::slice::from_ref(&resolution_source)
            ),
            Err(ProjectionReducerError::CustodyWithoutConfirmedRedemption)
        ));
        events.pop();
        events.extend([
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 8,
                timestamp: OffsetDateTime::from_unix_timestamp(28).unwrap(),
                payload: LiveJournalPayload::RedemptionTransactionIdentified(Box::new(
                    pe_execution_core::RedemptionTransactionAudit {
                        identity: redemption_identity.clone(),
                        attempt_count: 1,
                        transaction_id: "tx-1".to_owned(),
                        submit_body_hash: "body".to_owned(),
                        evidence: Vec::new(),
                        evidence_hashes: Vec::new(),
                    },
                )),
            },
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 9,
                timestamp: OffsetDateTime::from_unix_timestamp(29).unwrap(),
                payload: LiveJournalPayload::RedemptionReceiptTransition(Box::new(
                    pe_execution_core::RedemptionReceiptAudit {
                        identity: redemption_identity,
                        attempt_count: 1,
                        transaction_id: "tx-1".to_owned(),
                        transaction_hash: Some(format!("0x{}", "99".repeat(32))),
                        status: pe_execution_core::RedemptionReceiptStatusAudit::Confirmed,
                        evidence: Vec::new(),
                        evidence_hashes: Vec::new(),
                    },
                )),
            },
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 10,
                timestamp: OffsetDateTime::from_unix_timestamp(30).unwrap(),
                payload: LiveJournalPayload::RedemptionCustodyReconciled(Arc::new(
                    custody_audit.clone(),
                )),
            },
            LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 11,
                timestamp: OffsetDateTime::from_unix_timestamp(30).unwrap(),
                payload: LiveJournalPayload::RedemptionCustodyReconciled(Arc::new(custody_audit)),
            },
        ]);
        let account_b = AccountId::new("account-b").unwrap();
        let binding_b = account_binding_fixture(&account_b, &prepared.prepared.funder);
        let (_, account_b_custody_sources) = empty_position_evidence(
            110,
            OffsetDateTime::from_unix_timestamp(30).unwrap(),
            &binding_b,
        );
        let mut substituted_custody_sources = vec![resolution_source.clone()];
        substituted_custody_sources.extend(account_b_custody_sources);
        assert!(matches!(
            derive_with_baseline_evidence(&account_id, &events, &substituted_custody_sources),
            Err(ProjectionReducerError::InvalidPositionEvidence)
        ));
        let mut custody_and_resolution_sources = vec![resolution_source];
        custody_and_resolution_sources.extend(custody_sources);
        let mut copied_position_events = events.clone();
        for event in &mut copied_position_events {
            if let LiveJournalPayload::RedemptionCustodyReconciled(custody) = &mut event.payload {
                let custody = Arc::make_mut(custody);
                custody.venue_positions.push(CanonicalPositionAudit {
                    condition_id: prepared.prepared.condition_id.clone(),
                    outcome_index: 0,
                    token_id: prepared.prepared.token_id.clone(),
                    size: ShareAmount::from_atomic(1),
                    redeemable: false,
                });
            }
        }
        assert!(matches!(
            derive_with_baseline_evidence(
                &account_id,
                &copied_position_events,
                &custody_and_resolution_sources
            ),
            Err(ProjectionReducerError::CustodyInventoryMismatch)
        ));
        let custody = derive_with_filtered_source_equivalence(
            &account_id,
            &events,
            &custody_and_resolution_sources,
            &[2, 100, 101, 110, 111],
        );
        assert_eq!(custody.economic_cash, resolved.economic_cash);
        assert_eq!(custody.receivable, Decimal::ZERO);
        assert!(custody.custody_positions.is_empty());
    }

    /// PASS: account-state projection is composed only from strict reducer outputs.
    #[test]
    fn single_account_state_writer_uses_only_reducer_inputs() {
        let derived = ProjectionDerivation {
            reserved: dec!(2.50),
            receivable: dec!(3),
            latest_free_collateral: Some(dec!(12.50)),
            latest_reconciled_at: Some("2026-08-11T12:00:00Z".to_owned()),
            ..ProjectionDerivation::default()
        };
        let row =
            compose_account_state_row("account", &derived, Some("redemption pending".to_owned()))
                .unwrap();
        assert_eq!(row.free_collateral, dec!(12.50));
        assert_eq!(row.reserved, dec!(2.50));
        assert_eq!(row.unredeemed_value, dec!(3));
        assert_eq!(
            row.admission_closed_reason.as_deref(),
            Some("redemption pending")
        );
    }

    #[test]
    fn reconstructed_ambiguous_attempt_reconciles_before_nonce_path() {
        let state = RedemptionAttemptState::Ambiguous {
            attempt_count: 1,
            transaction_id: Some("tx-existing".to_owned()),
            submit_body_hash: "body".to_owned(),
        };
        assert!(!redemption_needs_fresh_submission(
            &state,
            OffsetDateTime::UNIX_EPOCH
        ));
    }

    #[test]
    fn target_classification_orders_recovery_before_every_gate() {
        // In-flight targets recover regardless of freshness, arming, or closures (#514):
        // the order may exist on the venue, so no gate may terminalize or bypass it.
        for state in ["submitted", "ambiguous"] {
            for fresh in [false, true] {
                for armed in [false, true] {
                    for closed in [false, true] {
                        assert_eq!(
                            classify_target(state, fresh, armed, closed),
                            TargetClass::RecoverInFlight,
                            "{state} fresh={fresh} armed={armed} closed={closed}"
                        );
                    }
                }
            }
        }
        // A pending target is paused while blind — staleness precedes the arming and
        // closure gates, so a dead poller can never terminalize or dispatch it.
        assert_eq!(
            classify_target("pending", false, true, false),
            TargetClass::PauseStale
        );
        assert_eq!(
            classify_target("pending", false, false, true),
            TargetClass::PauseStale
        );
        // Only a FRESH snapshot may terminalize a missing/unarmed pending target.
        assert_eq!(
            classify_target("pending", true, false, false),
            TargetClass::NotArmed
        );
        assert_eq!(
            classify_target("pending", true, true, true),
            TargetClass::PauseClosed
        );
        assert_eq!(
            classify_target("pending", true, true, false),
            TargetClass::Dispatch
        );
    }

    fn armed_account_row(id: &str) -> AccountRow {
        AccountRow {
            account_id: id.to_owned(),
            is_primary: true,
            enabled: true,
            execution_order: 0,
            requested_live_mode: "live_tiny".to_owned(),
            effective_live_mode: "live_tiny".to_owned(),
            custody_wallet_address: None,
            custody_wallet_kind: None,
        }
    }

    fn armed_snapshot(id: &str) -> LiveAccountsSnapshot {
        LiveAccountsSnapshot::from_rows(
            vec![armed_account_row(id)],
            &[CredentialMetaRow {
                account_id: id.to_owned(),
                bundle_version: 1,
                key_id: "key".to_owned(),
            }],
        )
    }

    /// Wait until a dropped fixture's source-log task has released its writer, so a fresh state
    /// can reopen the same files.
    async fn wait_for_source_writer(path: &std::path::Path) {
        for _ in 0..100 {
            match crate::source_event_sink::SourceEventSink::open(path) {
                Ok(_) => return,
                Err(pe_event_log::LogError::Locked { .. }) => tokio::task::yield_now().await,
                Err(error) => panic!("source fixture shutdown failed: {error}"),
            }
        }
        panic!("old fixture source writer did not stop");
    }

    fn fanout_state(
        dir: &tempfile::TempDir,
        paper_state: Arc<PaperStateDb>,
        snapshot: LiveAccountsSnapshot,
        supabase_url: &str,
        identity: Option<Identity>,
    ) -> FanoutState {
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let journal_path = dir.path().join("live.journal");
        let journal = Arc::new(LiveJournal::open(&journal_path).unwrap());
        let (source_log, source_rx) = SourceLogHandle::channel(8);
        let source_log_path = dir.path().join("live-source.log");
        let source_sink =
            crate::source_event_sink::SourceEventSink::open(&source_log_path).unwrap();
        let source_receipts = SourceReceiptIndex::replay(&source_log_path).unwrap();
        let paper_log_path = dir.path().join("paper.log");
        drop(pe_event_log::Writer::open(&paper_log_path).unwrap());
        let (trigger_tx, mut trigger_rx) = tokio::sync::mpsc::channel(1);
        tokio::spawn(async move { while trigger_rx.recv().await.is_some() {} });
        let (orchestrator_control, _orchestrator_control_rx) = tokio::sync::mpsc::channel(1);
        let orchestrator_control_weak = orchestrator_control.downgrade();
        // Keep the strong sender alive for the fixture's lifetime so an upgrade succeeds and a
        // send observes the dropped receiver exactly as before (#599).
        std::mem::forget(orchestrator_control);
        let source_health = crate::health::new_shared_health_with_ws(false, true, 90);
        tokio::spawn(
            crate::activity_ingest::ActivityIngest::poll_only(
                source_sink,
                source_rx,
                trigger_tx,
                source_health,
            )
            .with_source_receipt_index(source_receipts.clone())
            .run(),
        );
        let admission = LiveAdmissionBuilder::new(
            http.clone(),
            "http://127.0.0.1:9".to_owned(),
            "http://127.0.0.1:9".to_owned(),
            source_log.clone(),
        );
        FanoutState {
            config: LiveFanoutConfig {
                paper_state,
                dispatch_ready: Arc::new(tokio::sync::Notify::new()),
                live_accounts: LiveAccounts::new(snapshot),
                live_watchlist: LiveWatchlist::new(Watchlist {
                    entries: Vec::new(),
                    snapshot_at: SourceTimestamp(OffsetDateTime::UNIX_EPOCH),
                    active_count: 0,
                    incubator_count: 0,
                }),
                runtime_config: LiveRuntimeConfig::new(RuntimeConfig::from_service_config(
                    &ServiceConfig::default(),
                )),
                identity,
                journal,
                journal_path,
                era_live_prefix: None,
                projection: LiveProjectionWriter::new(http.clone(), supabase_url, "anon", ""),
                book_fetcher: Arc::new(ReqwestClobBookFetcher::new(http.clone())),
                mid_price_cache: MidPriceCache::new("http://127.0.0.1:9".to_owned()),
                source_log: source_log.clone(),
                source_receipts,
                paper_log: crate::paper_recovery::PaperLog::open(&paper_log_path).unwrap(),
                orchestrator_control: orchestrator_control_weak,
                http: http.clone(),
                polygon_receipt_rpc_url: "http://127.0.0.1:9".to_owned(),
                supabase_url: supabase_url.to_owned(),
                supabase_anon_key: "anon".to_owned(),
                supabase_secret_key: String::new(),
                gamma_base_url: "http://127.0.0.1:9".to_owned(),
                clob_base_url: "http://127.0.0.1:9".to_owned(),
                relayer_base_url: "http://127.0.0.1:9".to_owned(),
                data_base_url: "http://127.0.0.1:9".to_owned(),
                projection_reconcile_interval_secs: 3_600,
                shutdown: ShutdownController::new().0,
            },
            admission,
            polygon_receipt_rpc: PolygonReceiptRpc::new(http, "http://127.0.0.1:9"),
            history_fetcher: HistoricalMarkAdapter::new(
                reqwest::Client::new(),
                "http://127.0.0.1:9",
                source_log,
            ),
            closures: AdmissionClosures::default(),
            last_redemption_unix: None,
            last_projection_unix: None,
            last_prune_unix: None,
            live: std::sync::Mutex::new(LiveState::default()),
            clock: Arc::new(OffsetDateTime::now_utc),
        }
    }

    fn bind_empty_live_risk_to_paper_prefix(
        state: &FanoutState,
        prepared: &mut pe_execution_core::LiveOrderPreparedAudit,
        now: OffsetDateTime,
    ) {
        let writer = state.config.paper_log.clone();
        let financial_prefix = writer
            .append_synced(EnvelopeIn {
                source_id: SourceId("pe-service.paper".to_owned()),
                schema_version: crate::paper_recovery::PAPER_LOG_SCHEMA_VERSION,
                parser_version: 1,
                observed_at: SourceTimestamp(now),
                received_at: ReceivedAt(now),
                content_type: ContentType::Json,
                payload: serde_json::to_vec(&PaperLogRecord::RiskHaltChanged {
                    owner: RiskHaltOwner::Paper,
                    cause: pe_risk_engine::RiskHaltCause::CopyLatency,
                    state: HaltState::Released,
                    evidence: serde_json::json!({"fixture": "live-risk-prefix"}),
                })
                .unwrap(),
            })
            .unwrap();
        prepared.economic.risk = RiskAudit {
            financial_prefix,
            snapshot: RiskSnapshot {
                leader_exposure_bps: BasisPoints(0),
                market_exposure_bps: BasisPoints(0),
                family_exposure_bps: BasisPoints(0),
                total_copy_exposure_bps: BasisPoints(0),
                intraday_pnl_bps: BasisPoints(0),
                rolling_7d_pnl_bps: BasisPoints(0),
                absolute_pnl_bps: BasisPoints(0),
                copy_latency_kill_switch_active: false,
                proposed_trade_bps: BasisPoints(2_501),
                per_trade_cap_bps: 10_000,
                drawdown_policy: pe_risk_engine::DrawdownPolicy::Stops,
                concentration_caps: None,
            },
            decision: RiskDecisionAudit::Approved,
            price_receipts: Vec::new(),
            evaluated_at_unix_ms: unix_millis_i64(now),
        };
    }

    async fn counting_fallback(
        State(hits): State<Arc<Mutex<Vec<String>>>>,
        uri: axum::http::Uri,
    ) -> Json<serde_json::Value> {
        hits.lock().unwrap().push(uri.path().to_owned());
        Json(if uri.path() == "/v2/positions" {
            positions_v2_page(Vec::new())
        } else {
            serde_json::json!([])
        })
    }

    async fn count_order_post(State(posts): State<Arc<AtomicUsize>>) -> StatusCode {
        posts.fetch_add(1, Ordering::SeqCst);
        StatusCode::BAD_REQUEST
    }

    async fn empty_positions() -> Json<serde_json::Value> {
        Json(positions_v2_page(Vec::new()))
    }

    async fn recovery_open_position() -> Json<serde_json::Value> {
        Json(positions_v2_page(vec![serde_json::json!({
            "proxyWallet": "0x1111111111111111111111111111111111111111",
            "asset": "123",
            "conditionId": finality_prepared().economic.market.condition_id.0,
            "outcomeIndex": 0,
            "size": "3.125",
            "redeemable": false,
            "negativeRisk": false,
        })]))
    }

    async fn recovery_positions(State(include_unknown): State<bool>) -> Json<serde_json::Value> {
        let rows = if include_unknown {
            vec![serde_json::json!({
                "proxyWallet": "0x1111111111111111111111111111111111111111",
                "asset": "999",
                "conditionId": format!("0x{}", "99".repeat(32)),
                "outcomeIndex": 0,
                "size": "0.000001",
                "redeemable": false,
                "negativeRisk": false,
            })]
        } else {
            Vec::new()
        };
        Json(positions_v2_page(rows))
    }

    /// PASS: unknown venue inventory, one-atomic cash drift, insufficient allowance, and a
    /// transient authenticated read all stop Approved recovery before any POST.
    /// FAIL: any of the four drift/allowance/transient cases reaches a loopback POST, or the
    /// drift-free armed case posts other than exactly once.
    #[tokio::test]
    async fn recovery_fresh_portfolio_and_allowance_gate_zero_posts() {
        for case in ["unknown_position", "cash_drift", "allowance", "transient"] {
            let app = Router::new()
                .route("/v2/positions", get(recovery_positions))
                .with_state(case == "unknown_position");
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
            let mut snapshot = armed_snapshot("acct");
            snapshot.fetched_at_unix = Some(now.unix_timestamp());
            let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
            state.config.data_base_url = format!("http://{address}");
            let (pending, prepared) = stage_recoverable_approved(&mut state, now, None).await;
            let mut current_account_state =
                venue_account_state_from_audit(pending.admission.account_state.as_ref().unwrap());
            if case == "cash_drift" {
                current_account_state.collateral_balance = CollateralAmount::from_atomic(9_999_999);
                current_account_state.reconciled_free_collateral =
                    CollateralAmount::from_atomic(9_999_999);
            } else if case == "allowance" {
                current_account_state.allowance = CollateralAmount::from_atomic(2_500_119);
            }
            let account_binding = account_binding_fixture(
                &pending.account_id,
                "0x1111111111111111111111111111111111111111",
            );
            let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
            let posts = Arc::new(AtomicUsize::new(0));
            let venue = RecoveryPostVenue {
                client: reqwest::Client::new(),
                order_url: "http://127.0.0.1:9/order".to_owned(),
                prepared,
                observed_at: now,
                prepare_clock_millis: None,
                prepare_advance_millis: 0,
                post_attempts: Some(posts.clone()),
                post_deadlines: None,
                account_state: (case != "transient").then_some(current_account_state.clone()),
                prepare_barrier: None,
                prepare_release: None,
            };
            let venue_context = RecoveryVenueContext {
                venue: &venue,
                account_binding: &account_binding,
                custody_wallet: "0x1111111111111111111111111111111111111111",
            };
            let gate = fresh_recovery_venue_gate(
                &mut state,
                &pending.account_id,
                &pending.admission.frozen_binding,
                PolymarketBuyRoute::ctf(pending.admission.economic.admission.market.neg_risk),
                &venue_context,
                || now,
            )
            .await
            .unwrap();
            if case == "allowance" {
                let RecoveryVenueGate::Ready(execution) = gate else {
                    panic!("allowance case must reach the executor admission gate");
                };
                assert!(
                    !resume_approved_with_venue(
                        &mut state,
                        &target,
                        pending,
                        execution,
                        None,
                        &venue_context,
                        || now,
                    )
                    .await
                    .unwrap()
                );
            } else {
                assert!(matches!(gate, RecoveryVenueGate::MarkUnavailable), "{case}");
            }
            assert_eq!(posts.load(Ordering::SeqCst), 0, "{case}");
        }
    }

    /// PASS: fresh current off/missing evidence terminalizes Approved-only work, stale or closed
    /// evidence pauses it, and only the fresh armed case reaches exactly one loopback POST.
    /// FAIL: any non-armed, stale, closed, or missing account case reaches a loopback POST, or
    /// the armed case posts more than once.
    #[tokio::test]
    async fn recovery_approved_admission_requires_current_armed_account() {
        let posts = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/order", post(count_order_post))
            .route("/v2/positions", get(empty_positions))
            .with_state(posts.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();

        let armed_dir = tempdir().unwrap();
        let armed_db = Arc::new(PaperStateDb::open(&armed_dir.path().join("paper.db")).unwrap());
        let mut armed = armed_snapshot("acct");
        armed.fetched_at_unix = Some(now.unix_timestamp());
        let mut armed_state = fanout_state(
            &armed_dir,
            armed_db.clone(),
            armed,
            "http://127.0.0.1:9",
            None,
        );
        let (pending, prepared) = stage_recoverable_approved(&mut armed_state, now, None).await;
        let current_account_state =
            venue_account_state_from_audit(pending.admission.account_state.as_ref().unwrap());
        let account_binding = account_binding_fixture(
            &pending.account_id,
            "0x1111111111111111111111111111111111111111",
        );
        armed_state.config.data_base_url = format!("http://{address}");
        let target = armed_db
            .dispatch_targets("dispatch-finality")
            .unwrap()
            .remove(0);
        let venue = RecoveryPostVenue {
            client: reqwest::Client::new(),
            order_url: format!("http://{address}/order"),
            prepared,
            observed_at: now,
            prepare_clock_millis: None,
            prepare_advance_millis: 0,
            post_attempts: None,
            post_deadlines: None,
            account_state: Some(current_account_state.clone()),
            prepare_barrier: None,
            prepare_release: None,
        };
        let venue_context = RecoveryVenueContext {
            venue: &venue,
            account_binding: &account_binding,
            custody_wallet: "0x1111111111111111111111111111111111111111",
        };
        assert!(
            !resume_approved_with_venue(
                &mut armed_state,
                &target,
                pending,
                RecoveryExecutionState {
                    mode: LiveModeSnapshot {
                        requested: LiveControlMode::LiveTiny,
                        effective: LiveControlMode::LiveTiny,
                    },
                    account_state: current_account_state,
                    binding: CredentialBindingIdentity {
                        version: 1,
                        key_id: "key".to_owned(),
                    },
                },
                None,
                &venue_context,
                || now,
            )
            .await
            .unwrap()
        );
        assert_eq!(posts.load(Ordering::SeqCst), 1);

        for case in ["off", "missing", "stale", "closed"] {
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let mut snapshot = if case == "missing" {
                LiveAccountsSnapshot {
                    accounts: Vec::new(),
                    fetched_at_unix: Some(now.unix_timestamp()),
                    control_available: true,
                    generation: 1,
                    credential_metadata_available: true,
                }
            } else {
                armed_snapshot("acct")
            };
            snapshot.fetched_at_unix = Some(if case == "stale" {
                now.unix_timestamp() - crate::live_accounts::LIVE_ACCOUNTS_STALE_AFTER_SECS
            } else {
                now.unix_timestamp()
            });
            if case == "off" {
                snapshot.accounts[0].requested_live_mode = "off".to_owned();
                snapshot.accounts[0].effective_live_mode = "off".to_owned();
            }
            let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
            let _ = stage_recoverable_approved(&mut state, now, None).await;
            if case == "closed" {
                state
                    .closures
                    .redemption
                    .insert("acct".to_owned(), "current admission closed".to_owned());
            }
            run_recovery_pass(&mut state, || now, true).await.unwrap();
            let recovery = recovery_inventory(&state.config.journal_path, None).unwrap();
            let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
            if matches!(case, "off" | "missing") {
                assert!(recovery.approved_admissions.is_empty(), "{case}");
                assert_eq!(target.state, "terminal", "{case}");
                assert_eq!(
                    target.terminal_reason.as_deref(),
                    Some("recovery_account_not_armed"),
                    "{case}"
                );
            } else {
                assert_eq!(recovery.approved_admissions.len(), 1, "{case}");
                assert_eq!(target.state, "pending", "{case}");
            }
            assert_eq!(posts.load(Ordering::SeqCst), 1, "{case}");
        }
    }

    /// PASS: a price receipt aged 59,999 ms at recovery start expires when preparation advances
    /// the injected clock by 2 ms, terminalizing Prepared without reaching the loopback POST.
    /// FAIL: the Prepared order reaches a loopback POST, or its terminal fact is stamped before
    /// the post-preparation instant.
    #[tokio::test]
    async fn recovery_rechecks_price_expiry_after_preparation() {
        let posts = Arc::new(AtomicUsize::new(0));
        let app = Router::new().route("/v2/positions", get(recovery_open_position));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let observed_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let pass_started_at = observed_at + time::Duration::milliseconds(59_999);
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(pass_started_at.unix_timestamp());
        let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
        let (price_receipt, _) = append_recovery_risk_price(&state, observed_at).await;
        let (pending, prepared) =
            stage_recoverable_approved(&mut state, pass_started_at, Some(price_receipt)).await;
        let current_account_state =
            venue_account_state_from_audit(pending.admission.account_state.as_ref().unwrap());
        let account_binding = account_binding_fixture(
            &pending.account_id,
            "0x1111111111111111111111111111111111111111",
        );
        state.config.data_base_url = format!("http://{address}");

        let clock_millis = Arc::new(AtomicI64::new(
            i64::try_from(pass_started_at.unix_timestamp_nanos() / 1_000_000).unwrap(),
        ));
        let venue = RecoveryPostVenue {
            client: reqwest::Client::new(),
            order_url: "http://127.0.0.1:9/order".to_owned(),
            prepared,
            observed_at: pass_started_at,
            prepare_clock_millis: Some(clock_millis.clone()),
            prepare_advance_millis: 2,
            post_attempts: Some(posts.clone()),
            post_deadlines: None,
            account_state: Some(current_account_state.clone()),
            prepare_barrier: None,
            prepare_release: None,
        };
        let sampled_clock = clock_millis.clone();
        let clock = move || {
            OffsetDateTime::from_unix_timestamp_nanos(
                i128::from(sampled_clock.load(Ordering::SeqCst)) * 1_000_000,
            )
            .unwrap()
        };
        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
        let venue_context = RecoveryVenueContext {
            venue: &venue,
            account_binding: &account_binding,
            custody_wallet: "0x1111111111111111111111111111111111111111",
        };

        assert!(
            !resume_approved_with_venue(
                &mut state,
                &target,
                pending,
                RecoveryExecutionState {
                    mode: LiveModeSnapshot {
                        requested: LiveControlMode::LiveTiny,
                        effective: LiveControlMode::LiveTiny,
                    },
                    account_state: current_account_state,
                    binding: CredentialBindingIdentity {
                        version: 1,
                        key_id: "key".to_owned(),
                    },
                },
                None,
                &venue_context,
                &clock,
            )
            .await
            .unwrap()
        );
        assert_eq!(posts.load(Ordering::SeqCst), 0);
        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
        assert_eq!(target.state, "terminal");
        let after_preparation = pass_started_at + time::Duration::milliseconds(2);
        let events = replay_live_account(&state, &AccountId::new("acct").unwrap()).unwrap();
        assert!(events.iter().any(|event| {
            matches!(event.payload, LiveJournalPayload::OrderPrepared(_))
                && event.timestamp == after_preparation
        }));
        assert!(events.iter().any(|event| {
            matches!(
                &event.payload,
                LiveJournalPayload::OrderPreparationFailed(failed)
                    if failed.failure
                        == pe_execution_core::LiveOrderPreparationFailure::PrePostRiskPriceExpired
            ) && event.timestamp == after_preparation
        }));
    }

    /// PASS: a ladder aged 1,999 ms before venue preparation is rechecked after preparation
    /// advances the action clock by 2 ms, terminalizing Prepared with zero POST attempts.
    /// FAIL: recovery reuses the pre-prepare freshness result or reaches the POST boundary.
    #[tokio::test]
    async fn recovery_rechecks_ladder_after_slow_preparation() {
        let app = Router::new().route("/v2/positions", get(empty_positions));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let observed_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let pass_started_at = observed_at + time::Duration::milliseconds(1_999);
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(pass_started_at.unix_timestamp());
        let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
        state.config.data_base_url = format!("http://{address}");
        let (pending, prepared) = stage_recoverable_approved(&mut state, observed_at, None).await;
        let current_account_state =
            venue_account_state_from_audit(pending.admission.account_state.as_ref().unwrap());
        let account_binding = account_binding_fixture(
            &pending.account_id,
            "0x1111111111111111111111111111111111111111",
        );
        let clock_millis = Arc::new(AtomicI64::new(
            i64::try_from(pass_started_at.unix_timestamp_nanos() / 1_000_000).unwrap(),
        ));
        let posts = Arc::new(AtomicUsize::new(0));
        let venue = RecoveryPostVenue {
            client: reqwest::Client::new(),
            order_url: "http://127.0.0.1:9/order".to_owned(),
            prepared,
            observed_at: pass_started_at,
            prepare_clock_millis: Some(clock_millis.clone()),
            prepare_advance_millis: 2,
            post_attempts: Some(posts.clone()),
            post_deadlines: None,
            account_state: Some(current_account_state.clone()),
            prepare_barrier: None,
            prepare_release: None,
        };
        let sampled_clock = clock_millis.clone();
        let clock = move || {
            OffsetDateTime::from_unix_timestamp_nanos(
                i128::from(sampled_clock.load(Ordering::SeqCst)) * 1_000_000,
            )
            .unwrap()
        };
        let venue_context = RecoveryVenueContext {
            venue: &venue,
            account_binding: &account_binding,
            custody_wallet: "0x1111111111111111111111111111111111111111",
        };
        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);

        assert!(
            !resume_approved_with_venue(
                &mut state,
                &target,
                pending,
                RecoveryExecutionState {
                    mode: LiveModeSnapshot {
                        requested: LiveControlMode::LiveTiny,
                        effective: LiveControlMode::LiveTiny,
                    },
                    account_state: current_account_state,
                    binding: CredentialBindingIdentity {
                        version: 1,
                        key_id: "key".to_owned(),
                    },
                },
                None,
                &venue_context,
                &clock,
            )
            .await
            .unwrap()
        );
        assert_eq!(posts.load(Ordering::SeqCst), 0);
        let after_preparation = pass_started_at + time::Duration::milliseconds(2);
        let events = replay_live_account(&state, &AccountId::new("acct").unwrap()).unwrap();
        assert!(events.iter().any(|event| {
            matches!(event.payload, LiveJournalPayload::OrderPrepared(_))
                && event.timestamp == after_preparation
        }));
        assert!(events.iter().any(|event| {
            matches!(
                &event.payload,
                LiveJournalPayload::OrderPreparationFailed(failed)
                    if failed.failure
                        == pe_execution_core::LiveOrderPreparationFailure::PrePostLadderExpired
            ) && event.timestamp == after_preparation
        }));
    }

    /// PASS: crash recovery sampled three seconds after the recorded book receipt terminalizes
    /// the Approved admission before venue preparation and reaches zero POST attempts.
    /// FAIL: recovery prepares or posts from the expired ladder, or leaves the target pending.
    #[tokio::test]
    async fn recovery_rejects_three_second_old_ladder_before_preparation() {
        let observed_at = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let recovery_at = observed_at + time::Duration::seconds(3);
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(recovery_at.unix_timestamp());
        let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
        let (pending, prepared) = stage_recoverable_approved(&mut state, observed_at, None).await;
        let current_account_state =
            venue_account_state_from_audit(pending.admission.account_state.as_ref().unwrap());
        let account_binding = account_binding_fixture(
            &pending.account_id,
            "0x1111111111111111111111111111111111111111",
        );
        let posts = Arc::new(AtomicUsize::new(0));
        let venue = RecoveryPostVenue {
            client: reqwest::Client::new(),
            order_url: "http://127.0.0.1:9/order".to_owned(),
            prepared,
            observed_at: recovery_at,
            prepare_clock_millis: None,
            prepare_advance_millis: 0,
            post_attempts: Some(posts.clone()),
            post_deadlines: None,
            account_state: Some(current_account_state.clone()),
            prepare_barrier: None,
            prepare_release: None,
        };
        let venue_context = RecoveryVenueContext {
            venue: &venue,
            account_binding: &account_binding,
            custody_wallet: "0x1111111111111111111111111111111111111111",
        };
        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);

        assert!(
            !resume_approved_with_venue(
                &mut state,
                &target,
                pending,
                RecoveryExecutionState {
                    mode: LiveModeSnapshot {
                        requested: LiveControlMode::LiveTiny,
                        effective: LiveControlMode::LiveTiny,
                    },
                    account_state: current_account_state,
                    binding: CredentialBindingIdentity {
                        version: 1,
                        key_id: "key".to_owned(),
                    },
                },
                None,
                &venue_context,
                || recovery_at,
            )
            .await
            .unwrap()
        );
        assert_eq!(posts.load(Ordering::SeqCst), 0);
        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
        assert_eq!(target.state, "terminal");
        assert_eq!(
            target.terminal_reason.as_deref(),
            Some("recovery_ladder_expired")
        );
        let events = replay_live_account(&state, &AccountId::new("acct").unwrap()).unwrap();
        assert!(events.iter().any(|event| matches!(
            &event.payload,
            LiveJournalPayload::OrderPreparationFailed(failed)
                if failed.failure
                    == pe_execution_core::LiveOrderPreparationFailure::PrePostLadderExpired
        )));
    }

    #[tokio::test]
    async fn target_membership_falls_back_to_clob_and_defers_on_failure() {
        for status in [200, 503] {
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let mut state = fanout_state(
                &dir,
                db.clone(),
                LiveAccountsSnapshot::default(),
                "http://127.0.0.1:9",
                None,
            );
            let admission = finality_prepared().economic.admission;
            let condition = admission.market.condition_id.0.clone();
            let body = serde_json::json!({"condition_id": condition, "neg_risk_market_id": "0xee"});
            let app = Router::new().route(
                &format!("/markets/{condition}"),
                get(move || {
                    let body = body.clone();
                    async move { (StatusCode::from_u16(status).unwrap(), Json(body)) }
                }),
            );
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            state.config.clob_base_url = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            assert_eq!(
                ensure_target_membership(&state, &admission).await,
                status == 200
            );
            assert_eq!(
                db.market_membership(&condition).unwrap(),
                (status == 200)
                    .then(|| pe_paper_state::MarketMembership::Grouped("0xee".to_owned()))
            );
            server.abort();
        }
    }

    #[tokio::test]
    async fn fresh_scope_drop_during_process_target_preparation_converges_without_posts() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::now_utc();
        let identity = Identity::generate();
        let sealed = sealed_delayed_market_credentials(&identity);
        let mut template = finality_prepared();
        let condition = template.economic.market.condition_id.0.clone();
        let payloads = economic_source_payloads_with_end(
            &condition,
            Some(now.unix_timestamp() + 300),
            Some("0xee"),
        );
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let release = Arc::new(tokio::sync::Notify::new());
        let posts = Arc::new(AtomicUsize::new(0));
        let app = Router::new().fallback({
            let barrier = barrier.clone();
            let release = release.clone();
            let posts = posts.clone();
            move |method: axum::http::Method, uri: axum::http::Uri| {
                let barrier = barrier.clone();
                let release = release.clone();
                let posts = posts.clone();
                let sealed = sealed.clone();
                let payloads = payloads.clone();
                let condition = condition.clone();
                async move {
                    let body = match uri.path() {
                        "/rest/v1/account_credentials" => serde_json::json!([{
                            "account_id":"acct", "bundle_version":1, "key_id":"key", "sealed_bundle":sealed,
                        }]),
                        "/rest/v1/accounts" => serde_json::json!([{
                            "account_id":"acct", "live_sizing_mode":"contract", "live_sizing_contracts":1,
                        }]),
                        "/markets" => serde_json::from_slice(&payloads[0]).unwrap(),
                        path if path == format!("/markets/{condition}") => serde_json::from_slice(&payloads[1]).unwrap(),
                        path if path == format!("/clob-markets/{condition}") => serde_json::from_slice(&payloads[2]).unwrap(),
                        "/book" => {
                            barrier.wait().await;
                            release.notified().await;
                            serde_json::from_slice(&payloads[3]).unwrap()
                        }
                        "/api/geoblock" => serde_json::json!({"blocked":false,"country":"US"}),
                        "/auth/ban-status/closed-only" => serde_json::json!({"closed_only":false}),
                        "/balance-allowance" => serde_json::json!({"balance":"100000000","allowances":{
                            pe_venue_polymarket::CTF_EXCHANGE_V2.to_string():"100000000",
                        }}),
                        "/v2/positions" => positions_v2_page(Vec::new()),
                        "/version" => serde_json::json!({"version":2}),
                        "/order" if method == axum::http::Method::POST => {
                            posts.fetch_add(1, Ordering::SeqCst);
                            return (StatusCode::BAD_REQUEST, Json(serde_json::Value::Null));
                        }
                        _ => return (StatusCode::NOT_FOUND, Json(serde_json::Value::Null)),
                    };
                    (StatusCode::OK, Json(body))
                }
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        let mut state = fanout_state(&dir, db.clone(), snapshot, &base, Some(identity));
        state.clock = Arc::new(move || now);
        state.config.clob_base_url = base.clone();
        state.config.data_base_url = base.clone();
        state.admission = LiveAdmissionBuilder::new(
            state.config.http.clone(),
            &base,
            &base,
            state.config.source_log.clone(),
        )
        .with_clock(Arc::new(move || now));
        state.config.book_fetcher = Arc::new(
            ReqwestClobBookFetcher::new(state.config.http.clone())
                .with_base_url(base)
                .with_source_log(state.config.source_log.clone())
                .with_clock(Arc::new(move || now)),
        );
        state.config.mid_price_cache =
            MidPriceCache::new("http://127.0.0.1:9".to_owned()).with_clock(Arc::new(move || now));
        let mut runtime = state.config.runtime_config.snapshot().as_ref().clone();
        runtime.per_trade_cap = pe_strategy_winner_follow::PerTradeCap::Unlimited;
        runtime.min_fill_price = Decimal::ZERO;
        runtime.max_fill_price = dec!(0.99);
        state.config.runtime_config.store(runtime);
        let account = AccountId::new("acct").unwrap();
        bind_empty_live_risk_to_paper_prefix(&state, &mut template, now);
        append_economic_sources(
            &state,
            &mut template,
            &account,
            now,
            Some(crate::bucket_commit::PaperFreshnessPolicy {
                activity_ws_enabled: true,
                copy_latency_budget_secs: 120,
            }),
            Some("0xee"),
        )
        .await;
        let row = db.open_decision_pending().unwrap().remove(0);
        let continuation: DecisionContinuationV3 =
            serde_json::from_str(&row.frozen_inputs_json).unwrap();
        let mut signal = projection_signal();
        signal.source_trade_id = continuation.facts.source_trade_id;
        signal.market_id = continuation.facts.market_id;
        signal.leader_price = continuation.facts.price;
        signal.observed_at =
            OffsetDateTime::from_unix_timestamp(continuation.facts.source_epoch).unwrap();
        signal.received_at = signal.observed_at;
        let observation = template.economic.observation.unwrap();
        db.close_decision_pending(
            &signal.source_trade_id,
            "{}",
            "dispatch_staged",
            now.unix_timestamp(),
        )
        .unwrap();
        db.stage_dispatch_seed(&DispatchSeedRecord {
            dispatch_id: "fresh-scope-drop".to_owned(),
            signal_json: serde_json::to_string(
                &serde_json::json!({"schema_version":1,"signal":signal,"observation":observation}),
            )
            .unwrap(),
            source_trade_id: signal.source_trade_id.0.clone(),
            created_at_unix: now.unix_timestamp(),
            targets: vec![DispatchTargetSeed {
                account_id: "acct".to_owned(),
                credential_bundle_version: 1,
                credential_key_id: "key".to_owned(),
            }],
        })
        .unwrap();
        db.flip_dispatch_ready("fresh-scope-drop", "fill").unwrap();
        let seed = db.dispatch_seed("fresh-scope-drop").unwrap().unwrap();
        let target = db.dispatch_targets("fresh-scope-drop").unwrap().remove(0);
        let task = tokio::spawn(async move {
            let result =
                process_target(&mut state, &seed, &target, &signal, &observation, now).await;
            (state, result)
        });
        tokio::time::timeout(Duration::from_secs(15), barrier.wait())
            .await
            .unwrap();
        let path = dir.path().join("live.journal");
        assert!(
            replay_account(&path, &account)
                .unwrap()
                .iter()
                .all(|event| !matches!(event.payload, LiveJournalPayload::AdmissionEvaluated(_)))
        );
        db.import_scope_drops(
            1,
            &[(
                pe_paper_state::WalletScopeDrop {
                    wallet: WalletAddress([0xaa; 20]),
                    scope_kind: "event".to_owned(),
                    scope_id: "0xee".to_owned(),
                    cause: "conversion".to_owned(),
                    source_trade_id: None,
                    dropped_at_epoch: now.unix_timestamp(),
                    proof_json: "{}".to_owned(),
                    recorded_at_unix: now.unix_timestamp(),
                },
                fixture_receipt(1),
            )],
            &Default::default(),
        )
        .unwrap();
        release.notify_one();
        let (state, result) = task.await.unwrap();
        assert_eq!(posts.load(Ordering::SeqCst), 0);
        assert_eq!(result.unwrap(), PassControl::Continue);
        let target = db.dispatch_targets("fresh-scope-drop").unwrap().remove(0);
        assert_eq!(target.state, "terminal");
        assert_eq!(
            target.terminal_reason.as_deref(),
            Some("scope_dropped_before_post")
        );
        let events = replay_live_account(&state, &account).unwrap();
        assert_eq!(events.iter().filter(|event| matches!(&event.payload,
            LiveJournalPayload::OrderPreparationFailed(audit) if audit.failure == pe_execution_core::LiveOrderPreparationFailure::PrePostScopeDropped
        )).count(), 1);
        let inventory = verified_recovery_inventory(&state).unwrap();
        assert!(inventory.approved_admissions.is_empty());
        assert!(inventory.open_orders.is_empty());
        assert_eq!(inventory.terminal_admissions.len(), 1);
        server.abort();
    }

    /// PASS (#881): Gamma and compact report the refined `0.001` tick while long CLOB still reports
    /// `0.01`. Fresh admission admits `0.01`; a `0.001` book signs its `0.639` ask with
    /// fifth-decimal shares and a `0.01` book signs `0.64`, each through real preparation to one
    /// local POST carrying the journaled amounts, and reopening the journal accepts the admission
    /// but rejects it with the other tick. A contradictory book tick ends `book_tick_inconsistent`
    /// with no POST.
    #[tokio::test]
    async fn refined_tick_window_prepares_on_the_walked_book_tick_through_process_target() {
        for (book_tick, ask) in [("0.001", "0.639"), ("0.01", "0.64"), ("0.1", "0.6")] {
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
            let identity = Identity::generate();
            let sealed = sealed_delayed_market_credentials(&identity);
            let mut template = finality_prepared();
            let condition = template.economic.market.condition_id.0.clone();
            let mut payloads = economic_source_payloads_with_end(
                &condition,
                Some(now.unix_timestamp() + 300),
                Some("0xee"),
            );
            let mut gamma: serde_json::Value = serde_json::from_slice(&payloads[0]).unwrap();
            gamma[0]["orderPriceMinTickSize"] = serde_json::json!("0.001");
            payloads[0] = serde_json::to_vec(&gamma).unwrap();
            let mut compact: serde_json::Value = serde_json::from_slice(&payloads[2]).unwrap();
            compact["mts"] = serde_json::json!(0.001);
            payloads[2] = serde_json::to_vec(&compact).unwrap();
            let mut book: serde_json::Value = serde_json::from_slice(&payloads[3]).unwrap();
            book["tick_size"] = serde_json::json!(book_tick);
            book["asks"] = serde_json::json!([{"price": ask, "size": "100"}]);
            payloads[3] = serde_json::to_vec(&book).unwrap();
            let posts = Arc::new(Mutex::new(Vec::new()));
            let app = Router::new().fallback({
                let posts = posts.clone();
                move |method: axum::http::Method, uri: axum::http::Uri, body: axum::body::Bytes| {
                    let posts = posts.clone();
                    let sealed = sealed.clone();
                    let payloads = payloads.clone();
                    let condition = condition.clone();
                    async move {
                        let body = match uri.path() {
                            "/rest/v1/account_credentials" => serde_json::json!([{
                                "account_id":"acct", "bundle_version":1, "key_id":"key", "sealed_bundle":sealed,
                            }]),
                            "/rest/v1/accounts" => serde_json::json!([{
                                "account_id":"acct", "live_sizing_mode":"dollar", "live_sizing_dollar_usd":"2.5",
                            }]),
                            "/markets" => serde_json::from_slice(&payloads[0]).unwrap(),
                            path if path == format!("/markets/{condition}") => serde_json::from_slice(&payloads[1]).unwrap(),
                            path if path == format!("/clob-markets/{condition}") => serde_json::from_slice(&payloads[2]).unwrap(),
                            "/book" => serde_json::from_slice(&payloads[3]).unwrap(),
                            "/api/geoblock" => serde_json::json!({"blocked":false,"country":"US"}),
                            "/auth/ban-status/closed-only" => serde_json::json!({"closed_only":false}),
                            "/balance-allowance" => serde_json::json!({"balance":"100000000","allowances":{
                                pe_venue_polymarket::CTF_EXCHANGE_V2.to_string():"100000000",
                            }}),
                            "/v2/positions" => positions_v2_page(Vec::new()),
                            "/version" => serde_json::json!({"version":2}),
                            "/order" if method == axum::http::Method::POST => {
                                posts.lock().unwrap().push(body);
                                return (StatusCode::BAD_REQUEST, Json(serde_json::Value::Null));
                            }
                            _ => return (StatusCode::NOT_FOUND, Json(serde_json::Value::Null)),
                        };
                        (StatusCode::OK, Json(body))
                    }
                }
            });
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let mut snapshot = armed_snapshot("acct");
            snapshot.fetched_at_unix = Some(now.unix_timestamp());
            let mut state = fanout_state(&dir, db.clone(), snapshot, &base, Some(identity));
            state.clock = Arc::new(move || now);
            state.config.clob_base_url = base.clone();
            state.config.data_base_url = base.clone();
            state.admission = LiveAdmissionBuilder::new(
                state.config.http.clone(),
                &base,
                &base,
                state.config.source_log.clone(),
            )
            .with_clock(Arc::new(move || now));
            state.config.book_fetcher = Arc::new(
                ReqwestClobBookFetcher::new(state.config.http.clone())
                    .with_base_url(base)
                    .with_source_log(state.config.source_log.clone())
                    .with_clock(Arc::new(move || now)),
            );
            state.config.mid_price_cache = MidPriceCache::new("http://127.0.0.1:9".to_owned())
                .with_clock(Arc::new(move || now));
            let mut runtime = state.config.runtime_config.snapshot().as_ref().clone();
            runtime.per_trade_cap = pe_strategy_winner_follow::PerTradeCap::Unlimited;
            runtime.min_fill_price = Decimal::ZERO;
            runtime.max_fill_price = dec!(0.99);
            state.config.runtime_config.store(runtime);
            let account = AccountId::new("acct").unwrap();
            bind_empty_live_risk_to_paper_prefix(&state, &mut template, now);
            append_economic_sources(
                &state,
                &mut template,
                &account,
                now,
                // A frozen policy without the feed sets no send deadline (the venue checks one
                // against the wall clock); copy-deadline scenarios cover that check.
                Some(crate::bucket_commit::PaperFreshnessPolicy {
                    activity_ws_enabled: false,
                    copy_latency_budget_secs: 120,
                }),
                Some("0xee"),
            )
            .await;
            let row = db.open_decision_pending().unwrap().remove(0);
            let continuation: DecisionContinuationV3 =
                serde_json::from_str(&row.frozen_inputs_json).unwrap();
            let mut signal = projection_signal();
            signal.source_trade_id = continuation.facts.source_trade_id;
            signal.market_id = continuation.facts.market_id;
            signal.leader_price = continuation.facts.price;
            signal.observed_at =
                OffsetDateTime::from_unix_timestamp(continuation.facts.source_epoch).unwrap();
            signal.received_at = signal.observed_at;
            let observation = template.economic.observation.unwrap();
            db.close_decision_pending(
                &signal.source_trade_id,
                "{}",
                "dispatch_staged",
                now.unix_timestamp(),
            )
            .unwrap();
            db.stage_dispatch_seed(&DispatchSeedRecord {
                dispatch_id: "refined-tick".to_owned(),
                signal_json: serde_json::to_string(
                    &serde_json::json!({"schema_version":1,"signal":signal,"observation":observation}),
                )
                .unwrap(),
                source_trade_id: signal.source_trade_id.0.clone(),
                created_at_unix: now.unix_timestamp(),
                targets: vec![DispatchTargetSeed {
                    account_id: "acct".to_owned(),
                    credential_bundle_version: 1,
                    credential_key_id: "key".to_owned(),
                }],
            })
            .unwrap();
            db.flip_dispatch_ready("refined-tick", "fill").unwrap();
            let seed = db.dispatch_seed("refined-tick").unwrap().unwrap();
            let target = db.dispatch_targets("refined-tick").unwrap().remove(0);
            process_target(&mut state, &seed, &target, &signal, &observation, now)
                .await
                .unwrap();
            server.abort();
            let events = replay_live_account(&state, &account).unwrap();
            let admission = events.iter().find_map(|event| match &event.payload {
                LiveJournalPayload::AdmissionEvaluated(admission) => Some(admission.clone()),
                _ => None,
            });
            if book_tick == "0.1" {
                assert!(posts.lock().unwrap().is_empty());
                assert!(admission.is_none());
                let target = db.dispatch_targets("refined-tick").unwrap().remove(0);
                assert_eq!(target.state, "terminal");
                assert_eq!(
                    target.terminal_reason.as_deref(),
                    Some("book_tick_inconsistent")
                );
                continue;
            }
            let order_tick = Price(Decimal::from_str(book_tick).unwrap());
            let limit = Price(Decimal::from_str(ask).unwrap());
            let admission = admission.unwrap();
            assert_eq!(
                admission.economic.admission.market.minimum_tick_size,
                order_tick
            );
            assert_eq!(admission.economic.ladder.limit_price, limit);
            let prepared = events
                .iter()
                .find_map(|event| match &event.payload {
                    LiveJournalPayload::OrderPrepared(prepared) => Some(prepared.prepared.clone()),
                    _ => None,
                })
                .unwrap();
            assert_eq!(prepared.minimum_tick_size, order_tick);
            assert_eq!(prepared.limit_price, limit);
            assert_eq!(
                prepared.maker_collateral,
                admission.economic.ladder.principal
            );
            assert_eq!(
                prepared.taker_shares,
                admission.economic.ladder.minimum_shares
            );
            // A share quantity signed on tick `0.001` carries five decimals; on `0.01`, four.
            let shares = prepared.taker_shares.to_decimal();
            assert_eq!(
                shares.round_dp(4) != shares,
                book_tick == "0.001",
                "{shares}"
            );
            // $2.5 less the 0.024% taker-fee reserve buys 2.49978 at the ask, floored to the tick's
            // share decimals.
            let (maker, taker) = if book_tick == "0.001" {
                (2_499_780, 3_912_010)
            } else {
                (2_499_780, 3_905_900)
            };
            assert_eq!(
                (
                    prepared.maker_collateral.atomic(),
                    prepared.taker_shares.atomic()
                ),
                (maker, taker)
            );
            let posted = posts.lock().unwrap().clone();
            assert_eq!(posted.len(), 1);
            let body: serde_json::Value = serde_json::from_slice(&posted[0]).unwrap();
            assert_eq!(body["order"]["makerAmount"], maker.to_string());
            assert_eq!(body["order"]["takerAmount"], taker.to_string());
            // Reopening the journal applies the recorded admission; the same journal with the other
            // tick closes the account at that record.
            state.live = std::sync::Mutex::new(LiveState::default());
            assert!(live_records(&state, &account).is_ok());
            let tampered_path = dir.path().join("tampered.journal");
            let tampered = Arc::new(LiveJournal::open(&tampered_path).unwrap());
            for event in replay_account(&state.config.journal_path, &account).unwrap() {
                let mut payload = event.payload;
                let admitted =
                    if let LiveJournalPayload::AdmissionEvaluated(admission) = &mut payload {
                        admission.economic.admission.market.minimum_tick_size =
                            Price(if book_tick == "0.001" {
                                dec!(0.01)
                            } else {
                                dec!(0.001)
                            });
                        true
                    } else {
                        false
                    };
                tampered
                    .append(event.account_id, event.timestamp, payload)
                    .unwrap();
                if admitted {
                    break;
                }
            }
            state.config.journal = tampered;
            state.config.journal_path = tampered_path;
            state.live = std::sync::Mutex::new(LiveState::default());
            assert!(matches!(
                live_records(&state, &account),
                Err(LiveStateError::Rejected(_))
            ));
        }
    }

    #[tokio::test]
    async fn scope_drop_after_approved_or_during_preparation_converges_without_posts() {
        let app = Router::new().route("/v2/positions", get(empty_positions));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        for kind in ["market", "event"] {
            for during_prepare in [false, true] {
                for projection_crash in [false, true] {
                    let dir = tempdir().unwrap();
                    let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
                    let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
                    let mut snapshot = armed_snapshot("acct");
                    snapshot.fetched_at_unix = Some(now.unix_timestamp());
                    let mut state =
                        fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
                    state.config.data_base_url = format!("http://{address}");
                    state.clock = Arc::new(move || now);
                    let (pending, prepared) = stage_recoverable_approved_with_copy_policy(
                        &mut state,
                        now,
                        None,
                        true,
                        Some(crate::bucket_commit::PaperFreshnessPolicy {
                            activity_ws_enabled: true,
                            copy_latency_budget_secs: 120,
                        }),
                        1,
                        (kind == "event").then_some("0xee"),
                    )
                    .await;
                    if !during_prepare {
                        state.config.journal = Arc::new(
                            LiveJournal::open(dir.path().join("restart-scratch.journal")).unwrap(),
                        );
                        state.config.journal =
                            Arc::new(LiveJournal::open(&state.config.journal_path).unwrap());
                        state.live = std::sync::Mutex::new(LiveState::default());
                    }
                    let condition = pending.admission.economic.market.condition_id.0.clone();
                    assert_eq!(db.market_membership(&condition).unwrap(), None);
                    stage(&db, "unaffected", now.unix_timestamp(), &["other"]);
                    let evidence_receipt = pending.admission.economic.admission.receipts.clob_long;
                    let drop = pe_paper_state::WalletScopeDrop {
                        wallet: WalletAddress([0xaa; 20]),
                        scope_kind: kind.to_owned(),
                        scope_id: if kind == "event" {
                            "0xee".to_owned()
                        } else {
                            condition.clone()
                        },
                        cause: "underflow".to_owned(),
                        source_trade_id: None,
                        dropped_at_epoch: now.unix_timestamp(),
                        proof_json: "{}".to_owned(),
                        recorded_at_unix: now.unix_timestamp(),
                    };
                    if !during_prepare {
                        db.import_scope_drops(
                            589,
                            &[(drop.clone(), evidence_receipt)],
                            &Default::default(),
                        )
                        .unwrap();
                    }
                    let connection =
                        rusqlite::Connection::open(dir.path().join("paper.db")).unwrap();
                    if projection_crash {
                        connection.execute_batch("CREATE TRIGGER fail_terminal BEFORE UPDATE ON dispatch_targets WHEN NEW.state = 'terminal' BEGIN SELECT RAISE(ABORT, 'injected terminal projection failure'); END;").unwrap();
                    }
                    let current_account_state = venue_account_state_from_audit(
                        pending.admission.account_state.as_ref().unwrap(),
                    );
                    let account_binding = account_binding_fixture(
                        &pending.account_id,
                        "0x1111111111111111111111111111111111111111",
                    );
                    let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
                    let barrier = Arc::new(tokio::sync::Barrier::new(2));
                    let release = Arc::new(tokio::sync::Notify::new());
                    let posts = Arc::new(AtomicUsize::new(0));
                    let venue = RecoveryPostVenue {
                        client: reqwest::Client::new(),
                        order_url: String::new(),
                        prepared,
                        observed_at: now,
                        prepare_clock_millis: None,
                        prepare_advance_millis: 0,
                        post_attempts: Some(posts.clone()),
                        post_deadlines: None,
                        account_state: Some(current_account_state.clone()),
                        prepare_barrier: during_prepare.then(|| barrier.clone()),
                        prepare_release: during_prepare.then(|| release.clone()),
                    };
                    let task = tokio::spawn(async move {
                        let venue_context = RecoveryVenueContext {
                            venue: &venue,
                            account_binding: &account_binding,
                            custody_wallet: "0x1111111111111111111111111111111111111111",
                        };
                        let result = resume_approved_with_venue(
                            &mut state,
                            &target,
                            pending,
                            RecoveryExecutionState {
                                mode: LiveModeSnapshot {
                                    requested: LiveControlMode::LiveTiny,
                                    effective: LiveControlMode::LiveTiny,
                                },
                                account_state: current_account_state,
                                binding: CredentialBindingIdentity {
                                    version: 1,
                                    key_id: "key".to_owned(),
                                },
                            },
                            Some(now + time::Duration::seconds(120)),
                            &venue_context,
                            || now,
                        )
                        .await;
                        (state, result)
                    });
                    if during_prepare {
                        barrier.wait().await;
                        db.import_scope_drops(
                            589,
                            &[(drop, evidence_receipt)],
                            &Default::default(),
                        )
                        .unwrap();
                        release.notify_one();
                    }
                    let (mut state, result) = task.await.unwrap();
                    if projection_crash {
                        assert!(result.is_err());
                        assert_eq!(
                            db.dispatch_targets("dispatch-finality").unwrap()[0].state,
                            "pending"
                        );
                        connection
                            .execute_batch("DROP TRIGGER fail_terminal")
                            .unwrap();
                        state.config.journal = Arc::new(
                            LiveJournal::open(dir.path().join("restart-scratch.journal")).unwrap(),
                        );
                        state.config.journal =
                            Arc::new(LiveJournal::open(&state.config.journal_path).unwrap());
                        state.live = std::sync::Mutex::new(LiveState::default());
                        run_recovery_pass(&mut state, || now, false).await.unwrap();
                    } else {
                        assert!(!result.unwrap());
                    }
                    assert_eq!(posts.load(Ordering::SeqCst), 0);
                    let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
                    assert_eq!(target.state, "terminal");
                    assert_eq!(
                        target.terminal_reason.as_deref(),
                        Some("scope_dropped_before_post")
                    );
                    assert_eq!(
                        db.scope_drop_boundary_unix().unwrap(),
                        Some(now.unix_timestamp())
                    );
                    assert_eq!(
                        db.market_membership(&condition).unwrap(),
                        Some(if kind == "event" {
                            pe_paper_state::MarketMembership::Grouped("0xee".to_owned())
                        } else {
                            pe_paper_state::MarketMembership::Ungrouped
                        })
                    );
                    assert_eq!(
                        db.dispatch_targets("unaffected").unwrap()[0].state,
                        "pending"
                    );
                    let inventory = verified_recovery_inventory(&state).unwrap();
                    assert!(inventory.approved_admissions.is_empty());
                    assert!(inventory.open_orders.is_empty());
                    assert_eq!(inventory.terminal_admissions.len(), 1);
                    let events =
                        replay_live_account(&state, &AccountId::new("acct").unwrap()).unwrap();
                    assert_eq!(events.iter().filter(|event| matches!(&event.payload, LiveJournalPayload::OrderPreparationFailed(audit)
                        if audit.failure == pe_execution_core::LiveOrderPreparationFailure::PrePostScopeDropped)).count(), 1);
                }
            }
        }
        server.abort();
    }

    #[tokio::test]
    async fn local_activity_anomaly_drop_stops_approved_live_submission() {
        let app = Router::new().route("/v2/positions", get(empty_positions));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
        state.config.data_base_url = format!("http://{address}");
        state.clock = Arc::new(move || now);
        let (pending, prepared) = stage_recoverable_approved_with_copy_policy(
            &mut state,
            now,
            None,
            true,
            Some(crate::bucket_commit::PaperFreshnessPolicy {
                activity_ws_enabled: true,
                copy_latency_budget_secs: 120,
            }),
            1,
            None,
        )
        .await;
        let condition = pending.admission.economic.market.condition_id.0.clone();
        db.record_market_group(&condition, "").unwrap();
        let payload = serde_json::to_vec(&serde_json::json!([{
            "proxyWallet":WalletAddress([0xaa;20]), "timestamp":now.unix_timestamp(),
            "conditionId":condition, "type":"TRADE", "transactionHash":"local-anomaly",
            "size":"1", "usdcSize":"4.212e-7", "price":"0.5", "side":"BUY",
            "asset":"asset", "outcomeIndex":0, "outcome":"Yes", "isCombo":false,
        }]))
        .unwrap();
        let page = pe_source_polymarket_public::parse_activity_response_with_acceptance(
            &payload,
            WalletAddress([0xaa; 20]),
            &pe_source_polymarket_public::ActivityParseContext {
                source_id: SourceId(crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
                observed_at: SourceTimestamp(now),
                received_at: ReceivedAt(now),
                transport: pe_source_polymarket_public::ActivityTransport::Rest,
            },
            pe_source_polymarket_public::ActivityRowAcceptance::StrictWithAnomalies,
        )
        .unwrap();
        let evidence = pe_source_polymarket_public::ReconciliationPageEvidence {
            has_more: None,
            next_cursor: None,
            request_url: "fixture".to_owned(),
            bounds: Some(pe_source_polymarket_public::ActivityRequestBounds {
                start: None,
                end: now.unix_timestamp(),
            }),
            partition: None,
            offset: 0,
            row_count: 1,
            canonical_page_hash: pe_source_polymarket_public::canonical_page_hash(&payload)
                .unwrap(),
            raw_page_hash: blake3::hash(&payload).to_hex().to_string(),
            received_at: ReceivedAt(now),
            schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
            parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
            anomalies: page.anomalies.clone(),
        };
        let context = crate::bucket_commit::BucketDecisionContext {
            verified_read: None,
            applied_configuration: state.config.runtime_config.snapshot().as_ref().clone(),
            decision_inputs_json:
                serde_json::json!({"fixed_end":now.unix_timestamp(),"pages":[evidence]}).to_string(),
            page_occurrences: Vec::new(),
            observed_source_receipts: HashMap::new(),
            reconstruction_quality: pe_core_types::ReconstructionQuality::new(100).unwrap(),
            read_commitment: None,
            signal_config: pe_copy_signal_engine::SignalConfig::default(),
            copy_eligible: false,
            bracket_commit: true,
            recorded_at_unix: now.unix_timestamp(),
            observation_provenance: HashMap::new(),
            no_copy_dispositions: HashMap::new(),
            identity_overrides: HashMap::new(),
            scope_tokens: HashMap::new(),
            identity_unresolved: Default::default(),
            restamp_twins: Default::default(),
            history_status: None,
        };
        let mut engine = crate::bucket_commit::BucketCommitEngine::load(
            db.clone(),
            crate::paper_recovery::build_leader_ledger(&db).unwrap(),
        )
        .unwrap();
        engine
            .commit(
                crate::bucket_commit::ReconciliationBucket {
                    wallet: WalletAddress([0xaa; 20]),
                    source_epoch: now.unix_timestamp(),
                    aggregates: Vec::new(),
                    anomalies: page.anomalies,
                },
                &context,
                crate::bucket_commit::FrozenDecisionBasis {
                    win_rate_p: pe_core_types::Probability::ZERO,
                    bankroll: Decimal::ZERO,
                },
            )
            .unwrap();
        assert_eq!(
            db.wallet_scope_drops(&WalletAddress([0xaa; 20]), now.unix_timestamp())
                .unwrap()[0]
                .cause,
            "unrepresentable_activity_row"
        );
        let current_account_state =
            venue_account_state_from_audit(pending.admission.account_state.as_ref().unwrap());
        let account_binding = account_binding_fixture(
            &pending.account_id,
            "0x1111111111111111111111111111111111111111",
        );
        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
        let posts = Arc::new(AtomicUsize::new(0));
        let venue = RecoveryPostVenue {
            client: reqwest::Client::new(),
            order_url: String::new(),
            prepared,
            observed_at: now,
            prepare_clock_millis: None,
            prepare_advance_millis: 0,
            post_attempts: Some(posts.clone()),
            post_deadlines: None,
            account_state: Some(current_account_state.clone()),
            prepare_barrier: None,
            prepare_release: None,
        };
        let result = resume_approved_with_venue(
            &mut state,
            &target,
            pending,
            RecoveryExecutionState {
                mode: LiveModeSnapshot {
                    requested: LiveControlMode::LiveTiny,
                    effective: LiveControlMode::LiveTiny,
                },
                account_state: current_account_state,
                binding: CredentialBindingIdentity {
                    version: 1,
                    key_id: "key".to_owned(),
                },
            },
            Some(now + time::Duration::seconds(120)),
            &RecoveryVenueContext {
                venue: &venue,
                account_binding: &account_binding,
                custody_wallet: "0x1111111111111111111111111111111111111111",
            },
            || now,
        )
        .await
        .unwrap();
        assert!(!result);
        assert_eq!(posts.load(Ordering::SeqCst), 0);
        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
        assert_eq!(target.state, "terminal");
        assert_eq!(
            target.terminal_reason.as_deref(),
            Some("scope_dropped_before_post")
        );
        let events = replay_live_account(&state, &AccountId::new("acct").unwrap()).unwrap();
        assert_eq!(events.iter().filter(|event| matches!(&event.payload, LiveJournalPayload::OrderPreparationFailed(audit) if audit.failure == pe_execution_core::LiveOrderPreparationFailure::PrePostScopeDropped)).count(), 1);
        server.abort();
    }

    /// PASS: StopProducers reached while venue preparation is parked prevents the POST and
    /// terminalizes the now-durable Prepared capability before it can be consumed.
    /// FAIL: any loopback POST after StopProducers, or the durable Prepared capability is left
    /// consumable.
    #[tokio::test]
    async fn recovery_rechecks_shutdown_after_parked_preparation() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
        let shutdown = state.config.shutdown.clone();
        let journal_path = state.config.journal_path.clone();
        let (pending, prepared) = stage_recoverable_approved(&mut state, now, None).await;
        let current_account_state =
            venue_account_state_from_audit(pending.admission.account_state.as_ref().unwrap());
        let account_binding = account_binding_fixture(
            &pending.account_id,
            "0x1111111111111111111111111111111111111111",
        );
        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
        let barrier = Arc::new(tokio::sync::Barrier::new(2));
        let release = Arc::new(tokio::sync::Notify::new());
        let posts = Arc::new(AtomicUsize::new(0));
        let venue = RecoveryPostVenue {
            client: reqwest::Client::new(),
            order_url: "http://127.0.0.1:9/order".to_owned(),
            prepared,
            observed_at: now,
            prepare_clock_millis: None,
            prepare_advance_millis: 0,
            post_attempts: Some(posts.clone()),
            post_deadlines: None,
            account_state: Some(current_account_state.clone()),
            prepare_barrier: Some(barrier.clone()),
            prepare_release: Some(release.clone()),
        };
        let task = tokio::spawn(async move {
            let venue_context = RecoveryVenueContext {
                venue: &venue,
                account_binding: &account_binding,
                custody_wallet: "0x1111111111111111111111111111111111111111",
            };
            resume_approved_with_venue(
                &mut state,
                &target,
                pending,
                RecoveryExecutionState {
                    mode: LiveModeSnapshot {
                        requested: LiveControlMode::LiveTiny,
                        effective: LiveControlMode::LiveTiny,
                    },
                    account_state: current_account_state,
                    binding: CredentialBindingIdentity {
                        version: 1,
                        key_id: "key".to_owned(),
                    },
                },
                None,
                &venue_context,
                || now,
            )
            .await
        });
        barrier.wait().await;
        shutdown.advance(ShutdownPhase::StopProducers);
        release.notify_one();

        assert!(!task.await.unwrap().unwrap());
        assert_eq!(posts.load(Ordering::SeqCst), 0);
        let events = replay_account(&journal_path, &AccountId::new("acct").unwrap()).unwrap();
        assert!(events.iter().any(|event| matches!(
            &event.payload,
            LiveJournalPayload::OrderPreparationFailed(failed)
                if failed.failure
                    == pe_execution_core::LiveOrderPreparationFailure::PrePostAdmissionExpired
        )));
    }

    /// PASS: an off/off transition or rotated binding observed after parked preparation prevents
    /// every POST and records the corresponding terminal preparation failure.
    /// FAIL: any loopback POST after the off transition or binding rotation, or a missing
    /// terminal preparation failure.
    #[tokio::test]
    async fn recovery_rechecks_account_control_after_parked_preparation() {
        for case in ["off", "failed-read", "rotated"] {
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
            let mut snapshot = armed_snapshot("acct");
            snapshot.fetched_at_unix = Some(now.unix_timestamp());
            let mut state = fanout_state(&dir, db, snapshot, "http://127.0.0.1:9", None);
            let live_accounts = state.config.live_accounts.clone();
            let journal_path = state.config.journal_path.clone();
            let (pending, prepared) = stage_recoverable_approved(&mut state, now, None).await;
            let current_account_state =
                venue_account_state_from_audit(pending.admission.account_state.as_ref().unwrap());
            let account_binding = account_binding_fixture(
                &pending.account_id,
                "0x1111111111111111111111111111111111111111",
            );
            let target = state
                .config
                .paper_state
                .dispatch_targets("dispatch-finality")
                .unwrap()
                .remove(0);
            let barrier = Arc::new(tokio::sync::Barrier::new(2));
            let release = Arc::new(tokio::sync::Notify::new());
            let posts = Arc::new(AtomicUsize::new(0));
            let venue = RecoveryPostVenue {
                client: reqwest::Client::new(),
                order_url: "http://127.0.0.1:9/order".to_owned(),
                prepared,
                observed_at: now,
                prepare_clock_millis: None,
                prepare_advance_millis: 0,
                post_attempts: Some(posts.clone()),
                post_deadlines: None,
                account_state: Some(current_account_state.clone()),
                prepare_barrier: Some(barrier.clone()),
                prepare_release: Some(release.clone()),
            };
            let task = tokio::spawn(async move {
                let venue_context = RecoveryVenueContext {
                    venue: &venue,
                    account_binding: &account_binding,
                    custody_wallet: "0x1111111111111111111111111111111111111111",
                };
                resume_approved_with_venue(
                    &mut state,
                    &target,
                    pending,
                    RecoveryExecutionState {
                        mode: LiveModeSnapshot {
                            requested: LiveControlMode::LiveTiny,
                            effective: LiveControlMode::LiveTiny,
                        },
                        account_state: current_account_state,
                        binding: CredentialBindingIdentity {
                            version: 1,
                            key_id: "key".to_owned(),
                        },
                    },
                    None,
                    &venue_context,
                    || now,
                )
                .await
            });
            barrier.wait().await;
            let mut changed = armed_snapshot("acct");
            changed.fetched_at_unix = Some(now.unix_timestamp());
            if case == "off" {
                changed.accounts[0].requested_live_mode = "off".to_owned();
                changed.accounts[0].effective_live_mode = "off".to_owned();
            } else if case == "failed-read" {
                changed.control_available = false;
            } else {
                changed.accounts[0].credential_binding = Some((2, "key-2".to_owned()));
            }
            live_accounts.store(changed);
            release.notify_one();

            assert!(!task.await.unwrap().unwrap(), "{case}");
            assert_eq!(posts.load(Ordering::SeqCst), 0, "{case}");
            let expected = if case == "rotated" {
                pe_execution_core::LiveOrderPreparationFailure::RecoveryCredentialChanged
            } else if case == "failed-read" {
                pe_execution_core::LiveOrderPreparationFailure::PrePostControlUnavailable
            } else {
                pe_execution_core::LiveOrderPreparationFailure::PrePostNotArmed
            };
            let events = replay_account(&journal_path, &AccountId::new("acct").unwrap()).unwrap();
            assert!(
                events.iter().any(|event| matches!(
                    &event.payload,
                    LiveJournalPayload::OrderPreparationFailed(failed) if failed.failure == expected
                )),
                "{case}"
            );
            if case == "failed-read" {
                assert!(events.iter().any(|event| matches!(
                    &event.payload,
                    LiveJournalPayload::OrderPreparationFailed(failed)
                        if failed.failure == expected
                            && failed.control.as_ref().is_some_and(|control|
                                control.availability
                                    == pe_execution_core::live_journal::LiveControlAvailability::FailedRead
                                    && control.last_successful_read_unix == Some(now.unix_timestamp()))
                )));
            }
        }
    }

    /// Ready permits survive a competing tick; coalesced seeds drain without advancing time.
    #[tokio::test(start_paused = true)]
    async fn live_fanout_ready_wake_coalesces_and_periodic_work_keeps_progressing() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let state = fanout_state(&dir, db.clone(), LiveAccountsSnapshot::default(), "", None);
        let ready = state.config.dispatch_ready.clone();
        let (stop, shutdown) = tokio::sync::oneshot::channel();
        let owner = run_live_fanout_until(state.config, async {
            let _ = shutdown.await;
        });
        tokio::pin!(owner);
        assert!(futures::poll!(&mut owner).is_pending()); // immediate boot pass, no seeds
        let stage = |id: &str| {
            db.stage_dispatch_seed(&DispatchSeedRecord {
                dispatch_id: id.to_owned(),
                signal_json: serde_json::to_string(&serde_json::json!({
                    "schema_version": 1,
                    "signal": projection_signal(),
                    "observation": fixture_observation_evidence(),
                }))
                .unwrap(),
                source_trade_id: id.to_owned(),
                created_at_unix: 0,
                targets: Vec::new(),
            })
            .unwrap();
            db.flip_dispatch_ready(id, "fill").unwrap();
        };
        for id in ["first", "second"] {
            stage(id);
            ready.notify_one();
        }
        assert!(futures::poll!(&mut owner).is_pending());
        assert!(db.unfinalized_ready_dispatch_seeds().unwrap().is_empty());
        // Select cancels its registered notify future when the periodic tick wins.
        stage("tick-and-wake");
        ready.notify_one();
        tokio::time::advance(Duration::from_secs(FANOUT_INTERVAL_SECS)).await;
        assert!(futures::poll!(&mut owner).is_pending());
        assert!(db.unfinalized_ready_dispatch_seeds().unwrap().is_empty());
        // A readiness write without a wake (boot/recovery shape) retains periodic coverage.
        stage("periodic");
        assert!(futures::poll!(&mut owner).is_pending());
        assert_eq!(db.unfinalized_ready_dispatch_seeds().unwrap().len(), 1);
        tokio::time::advance(Duration::from_secs(FANOUT_INTERVAL_SECS)).await;
        assert!(futures::poll!(&mut owner).is_pending());
        assert!(db.unfinalized_ready_dispatch_seeds().unwrap().is_empty());
        // Shutdown wins over a ready permit and admits no new work.
        stage("shutdown");
        ready.notify_one();
        stop.send(()).unwrap();
        assert!(futures::poll!(&mut owner).is_ready());
        assert_eq!(db.unfinalized_ready_dispatch_seeds().unwrap().len(), 1);
    }

    /// PASS: resolving the owner shutdown future leaves an Approved-but-unprepared admission
    /// pending and reaches zero loopback order POSTs.
    /// FAIL: shutdown prepares, posts, or terminalizes the unprepared admission.
    #[tokio::test]
    async fn shutdown_does_not_submit_unprepared_admission() {
        let posts = Arc::new(AtomicUsize::new(0));
        let app = Router::new()
            .route("/order", post(count_order_post))
            .with_state(posts.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        let mut state = fanout_state(&dir, db, snapshot, &format!("http://{address}"), None);
        let _ = stage_recoverable_approved(&mut state, now, None).await;
        run_live_fanout_until(state.config, std::future::ready(()))
            .await
            .unwrap();
        assert_eq!(posts.load(Ordering::SeqCst), 0);
        assert_eq!(
            recovery_inventory(dir.path().join("live.journal"), None)
                .unwrap()
                .approved_admissions
                .len(),
            1
        );
    }

    #[tokio::test]
    async fn stale_pending_target_pauses_with_zero_network_calls() {
        let hits = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .fallback(counting_fallback)
            .with_state(hits.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        stage(&db, "seed-stale", 1, &["acct"]);
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix =
            Some(now.unix_timestamp() - crate::live_accounts::LIVE_ACCOUNTS_STALE_AFTER_SECS);
        let mut state = fanout_state(
            &dir,
            db.clone(),
            snapshot,
            &format!("http://{address}"),
            None,
        );
        let seed = db.unfinalized_ready_dispatch_seeds().unwrap().remove(0);
        let target = db.dispatch_targets(&seed.dispatch_id).unwrap().remove(0);
        let control = process_target(
            &mut state,
            &seed,
            &target,
            &projection_signal(),
            &fixture_observation_evidence(),
            now,
        )
        .await
        .unwrap();
        assert_eq!(control, PassControl::StopSeed);
        assert_eq!(
            db.dispatch_targets("seed-stale").unwrap()[0].state,
            "pending",
            "a stale pending target is paused, never terminalized"
        );
        assert!(
            hits.lock().unwrap().is_empty(),
            "no credential/book/order call is made while stale"
        );
    }

    async fn rotated_credential_row() -> Json<Vec<serde_json::Value>> {
        Json(vec![serde_json::json!({
            "account_id": "acct",
            "bundle_version": 2,
            "key_id": "key-2",
            "sealed_bundle": "unused"
        })])
    }

    #[tokio::test]
    async fn rotated_credentials_never_terminalize_an_in_flight_target() {
        let app = Router::new().route("/rest/v1/account_credentials", get(rotated_credential_row));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        stage(&db, "seed-inflight", 1, &["acct"]);
        db.set_dispatch_target_state("seed-inflight", "acct", "submitted", None, 5)
            .unwrap();
        // Recovery runs even when the account is MISSING from a never-successful snapshot
        // AND its admission is closed (classify-first), and credential rotation retains
        // the target non-terminally through all of it.
        let mut state = fanout_state(
            &dir,
            db.clone(),
            LiveAccountsSnapshot::default(),
            &format!("http://{address}"),
            Some(Identity::generate()),
        );
        state
            .closures
            .redemption
            .insert("acct".to_owned(), "closed".to_owned());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let seed = db.unfinalized_ready_dispatch_seeds().unwrap().remove(0);
        let target = db.dispatch_targets(&seed.dispatch_id).unwrap().remove(0);
        let control = process_target(
            &mut state,
            &seed,
            &target,
            &projection_signal(),
            &fixture_observation_evidence(),
            now,
        )
        .await
        .unwrap();
        assert_eq!(control, PassControl::FreezePass, "dispatch stays frozen");
        assert_eq!(
            db.dispatch_targets("seed-inflight").unwrap()[0].state,
            "submitted",
            "the in-flight order is retained non-terminally"
        );
    }

    /// PASS: a crash after the synchronized final fill terminalizes locally before credentials.
    #[tokio::test]
    async fn finalized_fill_recovery_terminalizes_without_external_reads() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        stage(&db, "dispatch-finality", 1, &["acct"]);
        db.set_dispatch_target_state("dispatch-finality", "acct", "submitted", None, 5)
            .unwrap();
        let mut state = fanout_state(
            &dir,
            db.clone(),
            LiveAccountsSnapshot::default(),
            "http://127.0.0.1:9",
            None,
        );
        let account_id = AccountId::new("acct").unwrap();
        let mut prepared = finality_prepared();
        prepared.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for(&prepared.identity.dispatch_id, &account_id);
        prepared.account_state = append_recovery_baseline(
            &state,
            &account_id,
            OffsetDateTime::UNIX_EPOCH,
            CollateralAmount::from_atomic(10_000_000),
        )
        .await;
        let _ = bind_activity_observation(
            &mut prepared,
            &account_id,
            fixture_receipt(5),
            fixture_receipt(6),
            OffsetDateTime::UNIX_EPOCH,
            OffsetDateTime::UNIX_EPOCH,
        );
        prepared.economic.risk.price_receipts.clear();
        bind_empty_live_risk_to_paper_prefix(&state, &mut prepared, OffsetDateTime::UNIX_EPOCH);
        append_economic_sources(
            &state,
            &mut prepared,
            &account_id,
            OffsetDateTime::UNIX_EPOCH,
            None,
            None,
        )
        .await;
        append_approved_admission(
            state.config.journal.as_ref(),
            &account_id,
            &prepared,
            OffsetDateTime::UNIX_EPOCH,
        );
        let prepared_event = state
            .config
            .journal
            .append(
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            )
            .unwrap();
        let matched_event = state
            .config
            .journal
            .append(
                account_id.clone(),
                OffsetDateTime::UNIX_EPOCH,
                LiveJournalPayload::OrderReconciled(Arc::new(finality_matched(
                    &prepared,
                    format!("0x{}", "11".repeat(32)),
                ))),
            )
            .unwrap();
        let fill = finalized_fill_event(
            &account_id,
            &prepared,
            matched_event.seq + 1,
            prepared_event.seq,
        );
        state
            .config
            .journal
            .append(account_id, fill.timestamp, fill.payload)
            .unwrap();
        db.record_market_group(&prepared.economic.market.condition_id.0, "0xee")
            .unwrap();
        db.import_scope_drops(
            589,
            &[(
                pe_paper_state::WalletScopeDrop {
                    wallet: WalletAddress([0xaa; 20]),
                    scope_kind: "event".to_owned(),
                    scope_id: "0xee".to_owned(),
                    cause: "underflow".to_owned(),
                    source_trade_id: None,
                    dropped_at_epoch: 0,
                    proof_json: "{}".to_owned(),
                    recorded_at_unix: 1,
                },
                prepared.economic.admission.receipts.clob_long,
            )],
            &Default::default(),
        )
        .unwrap();
        let seed = db.unfinalized_ready_dispatch_seeds().unwrap().remove(0);
        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
        let control = process_target(
            &mut state,
            &seed,
            &target,
            &projection_signal(),
            &fixture_observation_evidence(),
            OffsetDateTime::from_unix_timestamp(20).unwrap(),
        )
        .await
        .unwrap();
        assert_eq!(control, PassControl::Continue);
        let target = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
        assert_eq!(target.state, "terminal");
        assert_eq!(target.terminal_reason.as_deref(), Some("filled"));
    }

    fn stage(db: &PaperStateDb, id: &str, created: i64, accounts: &[&str]) {
        db.stage_dispatch_seed(&DispatchSeedRecord {
            dispatch_id: id.to_owned(),
            signal_json: "{}".to_owned(),
            source_trade_id: format!("source-{id}"),
            created_at_unix: created,
            targets: accounts
                .iter()
                .map(|account| DispatchTargetSeed {
                    account_id: (*account).to_owned(),
                    credential_bundle_version: 1,
                    credential_key_id: "key".to_owned(),
                })
                .collect(),
        })
        .unwrap();
        db.flip_dispatch_ready(id, "fill").unwrap();
    }

    #[tokio::test]
    async fn committed_seed_reference_matches_exact_frozen_targets() {
        use pe_execution_core::live_journal::{
            LiveStagedDispatchControlAudit, LiveStagedTargetControlAudit,
        };
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        stage(&db, "selected-targets", now.unix_timestamp(), &["acct"]);
        let seed = db.dispatch_seed("selected-targets").unwrap().unwrap();
        let targets = db.dispatch_targets("selected-targets").unwrap();
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        let state = fanout_state(&dir, db, snapshot.clone(), "http://127.0.0.1:9", None);
        let audit = LiveStagedDispatchControlAudit {
            dispatch_id: seed.dispatch_id.clone(),
            targets: vec![LiveStagedTargetControlAudit {
                account_id: AccountId::new("acct").unwrap(),
                exec_rank: 0,
                is_primary: true,
                execution_order: 0,
                control: snapshot
                    .control_observation(Some(&snapshot.accounts[0]), now.unix_timestamp()),
                observed_credential_key_id: "key".to_owned(),
                frozen_binding: CredentialBindingIdentity {
                    version: 1,
                    key_id: "key".to_owned(),
                },
            }],
        };
        let event = state
            .config
            .journal
            .append(
                AccountId::new("acct").unwrap(),
                now,
                LiveJournalPayload::StagedDispatchControl(Box::new(audit)),
            )
            .unwrap();
        verify_seed_control_reference(&state, &seed, &targets, Some(event.seq)).unwrap();
        assert!(
            verify_seed_control_reference(&state, &seed, &targets, Some(event.seq + 1)).is_err()
        );
        let mut changed = targets;
        changed[0].credential_key_id = "other-key".to_owned();
        assert!(verify_seed_control_reference(&state, &seed, &changed, Some(event.seq)).is_err());

        let mut off = snapshot;
        off.accounts[0].requested_live_mode = "off".to_owned();
        off.accounts[0].effective_live_mode = "off".to_owned();
        let target = state
            .config
            .paper_state
            .dispatch_targets("selected-targets")
            .unwrap()
            .remove(0);
        record_pending_control(
            &state,
            &target,
            off.control_observation(Some(&off.accounts[0]), now.unix_timestamp()),
            pe_execution_core::live_journal::LiveTargetControlOutcome::NotArmed,
            now,
        )
        .unwrap();
        state
            .config
            .paper_state
            .set_dispatch_target_state(
                "selected-targets",
                "acct",
                "terminal",
                Some("rejected"),
                now.unix_timestamp(),
            )
            .unwrap();
        let conflicting = state
            .config
            .paper_state
            .dispatch_targets("selected-targets")
            .unwrap();
        assert!(
            verify_seed_control_reference(&state, &seed, &conflicting, Some(event.seq)).is_err()
        );
        state
            .config
            .paper_state
            .finalize_dispatch_if_terminal("selected-targets", now.unix_timestamp())
            .unwrap();
        assert!(
            state
                .config
                .paper_state
                .unfinalized_ready_dispatch_seeds()
                .unwrap()
                .is_empty()
        );
        assert!(
            crate::orchestrator::verify_retained_terminal_decisions(
                &state.config.paper_state,
                Some(&state.config.journal_path),
            )
            .is_err()
        );
        state
            .config
            .paper_state
            .set_dispatch_target_state(
                "selected-targets",
                "acct",
                "terminal",
                Some("not_armed"),
                now.unix_timestamp(),
            )
            .unwrap();
        crate::orchestrator::verify_retained_terminal_decisions(
            &state.config.paper_state,
            Some(&state.config.journal_path),
        )
        .unwrap();
    }

    #[tokio::test]
    async fn recovery_projects_control_reason_and_rejects_mismatched_terminal_row() {
        use pe_execution_core::live_journal::{
            LiveControlAvailability, LiveControlObservation, TerminalAdmissionRecoveryEntry,
        };
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        stage(&db, "dispatch-finality", now.unix_timestamp(), &["acct"]);
        let state = fanout_state(
            &dir,
            db.clone(),
            LiveAccountsSnapshot::default(),
            "http://127.0.0.1:9",
            None,
        );
        let account_id = AccountId::new("acct").unwrap();
        let audit = pe_execution_core::LiveOrderPreparationFailedAudit {
            identity: finality_prepared().identity,
            failure: pe_execution_core::LiveOrderPreparationFailure::RecoveryAdmissionExpired,
            control: Some(LiveControlObservation {
                decided_at_unix: now.unix_timestamp(),
                last_successful_read_unix: Some(now.unix_timestamp()),
                stale_after_secs: 120,
                availability: LiveControlAvailability::Fresh,
                account_present: false,
                requested_mode: None,
                effective_mode: None,
                credential_version_available: false,
                bundle_version: None,
            }),
        };
        let inventory = LiveRecoveryInventory {
            account_ids: vec![account_id.clone()],
            approved_admissions: Vec::new(),
            terminal_admissions: vec![TerminalAdmissionRecoveryEntry {
                account_id,
                journal_seq: 0,
                identity: audit.identity.clone(),
                outcome: TerminalAdmissionRecoveryOutcome::PreparationFailed(Box::new(audit)),
            }],
            open_orders: Vec::new(),
        };
        reconcile_terminal_recovery_work(&state, &inventory, now).unwrap();
        assert_eq!(
            db.dispatch_targets("dispatch-finality").unwrap()[0]
                .terminal_reason
                .as_deref(),
            Some("recovery_account_not_armed")
        );
        reconcile_terminal_recovery_work(&state, &inventory, now).unwrap();
        db.set_dispatch_target_state(
            "dispatch-finality",
            "acct",
            "terminal",
            Some("wrong"),
            now.unix_timestamp(),
        )
        .unwrap();
        assert!(reconcile_terminal_recovery_work(&state, &inventory, now).is_err());
        let mut legacy = match &inventory.terminal_admissions[0].outcome {
            TerminalAdmissionRecoveryOutcome::PreparationFailed(audit) => audit.as_ref().clone(),
            TerminalAdmissionRecoveryOutcome::Refused(_) => unreachable!(),
        };
        legacy.control = None;
        assert_eq!(
            terminal_recovery_reason(&TerminalAdmissionRecoveryOutcome::PreparationFailed(
                Box::new(legacy)
            )),
            "recovery_admission_expired"
        );
    }

    #[tokio::test]
    async fn every_preparation_failure_projects_the_same_reason_directly_and_on_recovery() {
        use pe_execution_core::LiveOrderPreparationFailure as Failure;
        use pe_execution_core::live_journal::{
            LiveControlAvailability, LiveControlObservation, TerminalAdmissionRecoveryEntry,
        };

        let cases = [
            (Failure::Venue, false),
            (Failure::PreparedAuditMismatch, false),
            (Failure::RecoveryCredentialChanged, false),
            (Failure::RecoveryAdmissionExpired, false),
            (Failure::RecoveryAdmissionExpired, true),
            (Failure::PrePostRiskDayChanged, false),
            (Failure::PrePostRiskPriceExpired, false),
            (Failure::PrePostLadderExpired, false),
            (Failure::PrePostScopeDropped, false),
            (Failure::PrePostAdmissionExpired, false),
            (Failure::PrePostMarkUnavailable, false),
            (Failure::PrePostNotArmed, true),
            (Failure::PrePostControlUnavailable, true),
        ];
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        for (failure, has_control) in cases {
            let direct_dir = tempdir().unwrap();
            let direct_db =
                Arc::new(PaperStateDb::open(&direct_dir.path().join("paper.db")).unwrap());
            stage(
                &direct_db,
                "dispatch-finality",
                now.unix_timestamp(),
                &["acct"],
            );
            let direct_state = fanout_state(
                &direct_dir,
                direct_db.clone(),
                LiveAccountsSnapshot::default(),
                "http://127.0.0.1:9",
                None,
            );
            let direct_target = direct_db
                .dispatch_targets("dispatch-finality")
                .unwrap()
                .remove(0);
            let direct_outcome = LiveOrderOutcome::Rejected {
                order_hash: None,
                venue_order_id: None,
                kind: pe_execution_core::LiveOrderRejectKind::PreparationFailed,
                preparation: Some((failure, has_control)),
            };
            persist_outcome(&direct_state, &direct_target, &direct_outcome, now).unwrap();
            let direct_reason = direct_db.dispatch_targets("dispatch-finality").unwrap()[0]
                .terminal_reason
                .clone();

            let recovered_dir = tempdir().unwrap();
            let recovered_db =
                Arc::new(PaperStateDb::open(&recovered_dir.path().join("paper.db")).unwrap());
            stage(
                &recovered_db,
                "dispatch-finality",
                now.unix_timestamp(),
                &["acct"],
            );
            let recovered_state = fanout_state(
                &recovered_dir,
                recovered_db.clone(),
                LiveAccountsSnapshot::default(),
                "http://127.0.0.1:9",
                None,
            );
            let account_id = AccountId::new("acct").unwrap();
            let audit = pe_execution_core::LiveOrderPreparationFailedAudit {
                identity: finality_prepared().identity,
                failure,
                control: has_control.then_some(LiveControlObservation {
                    decided_at_unix: now.unix_timestamp(),
                    last_successful_read_unix: Some(now.unix_timestamp()),
                    stale_after_secs: 120,
                    availability: LiveControlAvailability::Fresh,
                    account_present: false,
                    requested_mode: None,
                    effective_mode: None,
                    credential_version_available: false,
                    bundle_version: None,
                }),
            };
            let inventory = LiveRecoveryInventory {
                account_ids: vec![account_id.clone()],
                approved_admissions: Vec::new(),
                terminal_admissions: vec![TerminalAdmissionRecoveryEntry {
                    account_id,
                    journal_seq: 0,
                    identity: audit.identity.clone(),
                    outcome: TerminalAdmissionRecoveryOutcome::PreparationFailed(Box::new(audit)),
                }],
                open_orders: Vec::new(),
            };
            reconcile_terminal_recovery_work(&recovered_state, &inventory, now).unwrap();
            let recovered_reason = recovered_db.dispatch_targets("dispatch-finality").unwrap()[0]
                .terminal_reason
                .clone();
            assert_eq!(direct_reason, recovered_reason, "{failure:?}");
            reconcile_terminal_recovery_work(&direct_state, &inventory, now).unwrap();
        }
    }

    #[tokio::test]
    async fn older_preparation_reasons_remain_verifiable_without_accepting_new_conflicts() {
        use pe_execution_core::LiveOrderPreparationFailure as Failure;
        use pe_execution_core::live_journal::TerminalAdmissionRecoveryEntry;
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        // Deployed recovery and the former prepared-order path persisted these
        // reasons. List every failure variant to make compatibility explicit.
        for (failure, legacy_reason, current_reason) in [
            (Failure::Venue, "rejected", "rejected"),
            (Failure::PreparedAuditMismatch, "rejected", "rejected"),
            (
                Failure::RecoveryCredentialChanged,
                "rejected",
                "recovery_credential_changed",
            ),
            (
                Failure::RecoveryAdmissionExpired,
                "rejected",
                "recovery_admission_expired",
            ),
            (
                Failure::RecoveryAdmissionExpired,
                "recovery_admission_expired",
                "recovery_admission_expired",
            ),
            (
                Failure::RecoveryAdmissionExpired,
                "recovery_account_not_armed",
                "recovery_admission_expired",
            ),
            (
                Failure::PrePostRiskDayChanged,
                "rejected",
                "recovery_risk_evidence_expired",
            ),
            (
                Failure::PrePostRiskPriceExpired,
                "rejected",
                "recovery_risk_evidence_expired",
            ),
            (
                Failure::PrePostLadderExpired,
                "rejected",
                "recovery_ladder_expired",
            ),
            (Failure::PrePostAdmissionExpired, "rejected", "rejected"),
            (Failure::PrePostMarkUnavailable, "rejected", "rejected"),
            (Failure::PrePostNotArmed, "not_armed", "not_armed"),
            (
                Failure::PrePostControlUnavailable,
                "control_unavailable",
                "control_unavailable",
            ),
        ] {
            let outcome = TerminalAdmissionRecoveryOutcome::PreparationFailed(Box::new(
                pe_execution_core::LiveOrderPreparationFailedAudit {
                    identity: finality_prepared().identity,
                    failure,
                    control: None,
                },
            ));
            assert_eq!(terminal_recovery_reason(&outcome), current_reason);
            assert!(
                current_reason == legacy_reason
                    || historical_terminal_reason_matches(&outcome, Some(legacy_reason)),
                "{failure:?} / {legacy_reason}"
            );
            assert!(!historical_terminal_reason_matches(&outcome, Some("wrong")));
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            stage(&db, "dispatch-finality", now.unix_timestamp(), &["acct"]);
            let state = fanout_state(
                &dir,
                db.clone(),
                LiveAccountsSnapshot::default(),
                "http://127.0.0.1:9",
                None,
            );
            db.set_dispatch_target_state(
                "dispatch-finality",
                "acct",
                "terminal",
                Some(legacy_reason),
                now.unix_timestamp(),
            )
            .unwrap();
            let account_id = AccountId::new("acct").unwrap();
            let inventory = LiveRecoveryInventory {
                account_ids: vec![account_id.clone()],
                approved_admissions: Vec::new(),
                terminal_admissions: vec![TerminalAdmissionRecoveryEntry {
                    account_id,
                    journal_seq: 0,
                    identity: finality_prepared().identity,
                    outcome,
                }],
                open_orders: Vec::new(),
            };
            reconcile_terminal_recovery_work(&state, &inventory, now).unwrap();
            db.set_dispatch_target_state(
                "dispatch-finality",
                "acct",
                "terminal",
                Some("wrong"),
                now.unix_timestamp(),
            )
            .unwrap();
            assert!(reconcile_terminal_recovery_work(&state, &inventory, now).is_err());
        }
    }

    #[tokio::test]
    async fn unprepared_control_audit_projects_after_append_without_a_post() {
        use pe_execution_core::live_journal::{LiveControlAvailability, LiveControlObservation};

        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
        let (approved, _) = stage_recoverable_approved(&mut state, now, None).await;
        let audit = pe_execution_core::LiveOrderPreparationFailedAudit {
            identity: approved.admission.identity.clone(),
            failure: pe_execution_core::LiveOrderPreparationFailure::RecoveryAdmissionExpired,
            control: Some(LiveControlObservation {
                decided_at_unix: now.unix_timestamp(),
                last_successful_read_unix: Some(now.unix_timestamp()),
                stale_after_secs: 120,
                availability: LiveControlAvailability::Fresh,
                account_present: false,
                requested_mode: None,
                effective_mode: None,
                credential_version_available: false,
                bundle_version: None,
            }),
        };
        state
            .config
            .journal
            .append(
                approved.account_id.clone(),
                now,
                LiveJournalPayload::OrderPreparationFailed(Box::new(audit)),
            )
            .unwrap();
        assert_eq!(
            db.dispatch_targets("dispatch-finality").unwrap()[0].state,
            "pending"
        );
        let inventory = verified_recovery_inventory(&state).unwrap();
        assert!(inventory.approved_admissions.is_empty());
        assert_eq!(inventory.terminal_admissions.len(), 1);
        reconcile_terminal_recovery_work(&state, &inventory, now).unwrap();
        let projected = db.dispatch_targets("dispatch-finality").unwrap().remove(0);
        assert_eq!(projected.state, "terminal");
        assert_eq!(
            projected.terminal_reason.as_deref(),
            Some("recovery_account_not_armed")
        );
    }

    #[tokio::test]
    async fn prepared_final_control_audit_projects_exact_reason_after_append() {
        for (availability, requested, effective, failure, expected_reason) in [
            (
                pe_execution_core::live_journal::LiveControlAvailability::Fresh,
                LiveControlMode::Off,
                LiveControlMode::Off,
                pe_execution_core::LiveOrderPreparationFailure::PrePostNotArmed,
                "not_armed",
            ),
            (
                pe_execution_core::live_journal::LiveControlAvailability::FailedRead,
                LiveControlMode::LiveTiny,
                LiveControlMode::LiveTiny,
                pe_execution_core::LiveOrderPreparationFailure::PrePostControlUnavailable,
                "control_unavailable",
            ),
        ] {
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
            let mut snapshot = armed_snapshot("acct");
            snapshot.fetched_at_unix = Some(now.unix_timestamp());
            let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
            let (approved, submission) = stage_recoverable_approved(&mut state, now, None).await;
            let prepared = pe_execution_core::LiveOrderPreparedAudit::new(
                approved.admission.identity.clone(),
                approved.admission.frozen_binding.clone(),
                approved.admission.economic.clone(),
                approved.admission.account_state.clone().unwrap(),
                submission,
            );
            state
                .config
                .journal
                .append(
                    approved.account_id.clone(),
                    now,
                    LiveJournalPayload::OrderPrepared(Arc::new(prepared)),
                )
                .unwrap();
            let before_final_audit = verified_recovery_inventory(&state).unwrap();
            assert_eq!(before_final_audit.open_orders.len(), 1);
            assert!(before_final_audit.terminal_admissions.is_empty());
            let control = pe_execution_core::live_journal::LiveControlObservation {
                decided_at_unix: now.unix_timestamp(),
                last_successful_read_unix: Some(now.unix_timestamp()),
                stale_after_secs: 120,
                availability,
                account_present: true,
                requested_mode: Some(requested),
                effective_mode: Some(effective),
                credential_version_available: false,
                bundle_version: None,
            };
            state
                .config
                .journal
                .append(
                    approved.account_id,
                    now,
                    LiveJournalPayload::OrderPreparationFailed(Box::new(
                        pe_execution_core::LiveOrderPreparationFailedAudit {
                            identity: approved.admission.identity,
                            failure,
                            control: Some(control),
                        },
                    )),
                )
                .unwrap();
            let inventory = verified_recovery_inventory(&state).unwrap();
            assert!(inventory.open_orders.is_empty());
            assert_eq!(
                db.dispatch_targets("dispatch-finality").unwrap()[0].state,
                "pending"
            );
            reconcile_terminal_recovery_work(&state, &inventory, now).unwrap();
            assert_eq!(
                db.dispatch_targets("dispatch-finality").unwrap()[0]
                    .terminal_reason
                    .as_deref(),
                Some(expected_reason)
            );
        }
    }

    #[tokio::test]
    async fn pending_control_pause_coalesces_and_not_armed_recovers_exact_target() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        stage(&db, "control-seed", now.unix_timestamp(), &["acct"]);
        let seed = db.unfinalized_ready_dispatch_seeds().unwrap().remove(0);
        let target = db.dispatch_targets("control-seed").unwrap().remove(0);
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        snapshot.control_available = false;
        snapshot.credential_metadata_available = false;
        let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
        for at in [now, now + time::Duration::seconds(2)] {
            assert_eq!(
                process_target(
                    &mut state,
                    &seed,
                    &target,
                    &projection_signal(),
                    &fixture_observation_evidence(),
                    at,
                )
                .await
                .unwrap(),
                PassControl::StopSeed
            );
        }
        let account_id = AccountId::new("acct").unwrap();
        let pauses = pending_control_history(&state, &target).unwrap();
        assert_eq!(pauses.len(), 1);
        assert_eq!(
            pauses[0].control.availability,
            pe_execution_core::live_journal::LiveControlAvailability::FailedRead
        );
        assert_eq!(pauses[0].control.bundle_version, None);
        assert!(!pauses[0].control.credential_version_available);

        let mut off = state.config.live_accounts.snapshot().as_ref().clone();
        off.control_available = true;
        off.accounts[0].requested_live_mode = "off".to_owned();
        off.accounts[0].effective_live_mode = "off".to_owned();
        state.config.live_accounts.store(off);
        assert_eq!(
            process_target(
                &mut state,
                &seed,
                &target,
                &projection_signal(),
                &fixture_observation_evidence(),
                now + time::Duration::seconds(4),
            )
            .await
            .unwrap(),
            PassControl::Continue
        );
        assert_eq!(
            db.dispatch_targets("control-seed").unwrap()[0]
                .terminal_reason
                .as_deref(),
            Some("not_armed")
        );
        let mut back_on = state.config.live_accounts.snapshot().as_ref().clone();
        back_on.accounts[0].requested_live_mode = "live_tiny".to_owned();
        back_on.accounts[0].effective_live_mode = "live_tiny".to_owned();
        state.config.live_accounts.store(back_on);
        let history = pending_control_history(&state, &target).unwrap();
        assert_eq!(history.len(), 2);
        assert_eq!(history[1].account_id, account_id);
        assert_eq!(history[1].exec_rank, 0);
        assert_eq!(
            history[1].outcome,
            pe_execution_core::live_journal::LiveTargetControlOutcome::NotArmed
        );
        assert_eq!(
            process_target(
                &mut state,
                &seed,
                &target,
                &projection_signal(),
                &fixture_observation_evidence(),
                now + time::Duration::seconds(6),
            )
            .await
            .unwrap(),
            PassControl::Continue
        );
        assert_eq!(pending_control_history(&state, &target).unwrap().len(), 2);
        assert_eq!(
            db.dispatch_targets("control-seed").unwrap()[0]
                .terminal_reason
                .as_deref(),
            Some("not_armed")
        );
    }

    #[tokio::test]
    async fn pending_not_armed_record_projects_before_live_resumes() {
        use pe_execution_core::live_journal::LiveTargetControlOutcome;

        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        stage(
            &db,
            "control-seed",
            now.unix_timestamp(),
            &["other", "acct"],
        );
        let seed = db.unfinalized_ready_dispatch_seeds().unwrap().remove(0);
        let target = db.dispatch_targets("control-seed").unwrap().remove(1);
        let mut off = armed_snapshot("acct");
        off.fetched_at_unix = Some(now.unix_timestamp());
        off.accounts[0].requested_live_mode = "off".to_owned();
        off.accounts[0].effective_live_mode = "off".to_owned();
        let mut state = fanout_state(&dir, db.clone(), off, "http://127.0.0.1:9", None);
        let control = state.config.live_accounts.snapshot().control_observation(
            Some(&state.config.live_accounts.snapshot().accounts[0]),
            now.unix_timestamp(),
        );
        record_pending_control(
            &state,
            &target,
            control,
            LiveTargetControlOutcome::NotArmed,
            now,
        )
        .unwrap();
        assert_eq!(
            db.dispatch_targets("control-seed").unwrap()[1].state,
            "pending"
        );
        let mut on = armed_snapshot("acct");
        on.fetched_at_unix = Some(now.unix_timestamp());
        state.config.live_accounts.store(on);
        assert_eq!(
            process_target(
                &mut state,
                &seed,
                &target,
                &projection_signal(),
                &fixture_observation_evidence(),
                now + time::Duration::seconds(2),
            )
            .await
            .unwrap(),
            PassControl::Continue
        );
        let projected = db.dispatch_targets("control-seed").unwrap().remove(1);
        assert_eq!(projected.state, "terminal");
        assert_eq!(projected.terminal_reason.as_deref(), Some("not_armed"));
        verify_seed_control_reference(&state, &seed, &[projected], None).unwrap();
        db.set_dispatch_target_state(
            "control-seed",
            "acct",
            "terminal",
            Some("rejected"),
            now.unix_timestamp(),
        )
        .unwrap();
        let conflicting = db.dispatch_targets("control-seed").unwrap().remove(1);
        assert!(verify_seed_control_reference(&state, &seed, &[conflicting], None).is_err());
        assert_eq!(pending_control_history(&state, &target).unwrap().len(), 1);
        assert!(
            replay_account(&state.config.journal_path, &AccountId::new("acct").unwrap(),).is_ok()
        );
    }

    #[test]
    fn approved_recovery_pause_coalesces_after_restart() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.journal");
        let target = DispatchTargetRow {
            dispatch_id: "approved-pause".to_owned(),
            account_id: "acct".to_owned(),
            exec_rank: 0,
            credential_bundle_version: 1,
            credential_key_id: "key".to_owned(),
            state: "pending".to_owned(),
            terminal_reason: None,
            updated_at_unix: 1_700_000_000,
        };
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix = Some(now.unix_timestamp());
        snapshot.control_available = false;
        snapshot.credential_metadata_available = false;
        let journal = LiveJournal::open(&path).unwrap();
        let control =
            snapshot.control_observation(Some(&snapshot.accounts[0]), now.unix_timestamp());
        record_approved_recovery_pause_in_journal(&journal, &target, control).unwrap();
        drop(journal);

        let restarted = LiveJournal::open(&path).unwrap();
        let unchanged =
            snapshot.control_observation(Some(&snapshot.accounts[0]), now.unix_timestamp() + 2);
        record_approved_recovery_pause_in_journal(&restarted, &target, unchanged).unwrap();
        let account_id = AccountId::new("acct").unwrap();
        let count = || {
            replay_account(&path, &account_id)
                .unwrap()
                .into_iter()
                .filter(|event| {
                    matches!(
                        event.payload,
                        LiveJournalPayload::ApprovedRecoveryControlPause(_)
                    )
                })
                .count()
        };
        assert_eq!(count(), 1);
        snapshot.fetched_at_unix = None;
        let stale =
            snapshot.control_observation(Some(&snapshot.accounts[0]), now.unix_timestamp() + 4);
        record_approved_recovery_pause_in_journal(&restarted, &target, stale).unwrap();
        assert_eq!(count(), 2);
    }

    #[tokio::test]
    async fn approved_recovery_pause_uses_stored_target_rank() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
        stage(
            &db,
            "dispatch-finality",
            now.unix_timestamp(),
            &["other", "acct"],
        );
        let mut snapshot = armed_snapshot("acct");
        snapshot.fetched_at_unix =
            Some(now.unix_timestamp() - crate::live_accounts::LIVE_ACCOUNTS_STALE_AFTER_SECS);
        let mut state = fanout_state(&dir, db.clone(), snapshot, "http://127.0.0.1:9", None);
        let _ = stage_recoverable_approved(&mut state, now, None).await;
        run_recovery_pass(&mut state, || now, true).await.unwrap();
        let events =
            replay_account(&state.config.journal_path, &AccountId::new("acct").unwrap()).unwrap();
        assert!(events.iter().any(|event| matches!(
            &event.payload,
            LiveJournalPayload::ApprovedRecoveryControlPause(audit)
                if audit.exec_rank == 1 && audit.dispatch_id == "dispatch-finality"
        )));
        assert_eq!(
            db.dispatch_targets("dispatch-finality").unwrap()[1].state,
            "pending"
        );
    }

    #[derive(Clone)]
    struct DelayedMarketServer {
        hits: Arc<Mutex<Vec<(String, String)>>>,
        sealed_bundle: String,
        condition_id: String,
        delay: u32,
    }

    async fn delayed_market_response(
        State(server): State<DelayedMarketServer>,
        method: axum::http::Method,
        uri: axum::http::Uri,
    ) -> (StatusCode, Json<serde_json::Value>) {
        let path = uri.path();
        server
            .hits
            .lock()
            .unwrap()
            .push((method.to_string(), path.to_owned()));
        let [gamma, clob_long, clob_compact, _] = economic_source_payloads(&server.condition_id);
        let payload = match path {
            "/rest/v1/account_credentials" => serde_json::json!([{
                "account_id": "acct",
                "bundle_version": 1,
                "key_id": "key",
                "sealed_bundle": server.sealed_bundle,
            }]),
            "/markets" => {
                let mut value: serde_json::Value = serde_json::from_slice(&gamma).unwrap();
                value[0]["secondsDelay"] = serde_json::json!(server.delay);
                value
            }
            path if path == format!("/markets/{}", server.condition_id) => {
                let mut value: serde_json::Value = serde_json::from_slice(&clob_long).unwrap();
                value["seconds_delay"] = serde_json::json!(server.delay);
                value
            }
            path if path == format!("/clob-markets/{}", server.condition_id) => {
                serde_json::from_slice(&clob_compact).unwrap()
            }
            _ => return (StatusCode::NOT_FOUND, Json(serde_json::Value::Null)),
        };
        (StatusCode::OK, Json(payload))
    }

    fn sealed_delayed_market_credentials(identity: &Identity) -> String {
        use std::io::Write as _;

        let recipient = identity.to_public();
        let encryptor =
            age::Encryptor::with_recipients(std::iter::once(&recipient as &dyn age::Recipient))
                .unwrap();
        let mut armored =
            age::armor::ArmoredWriter::wrap_output(Vec::new(), age::armor::Format::AsciiArmor)
                .unwrap();
        let mut writer = encryptor.wrap_output(&mut armored).unwrap();
        writer
            .write_all(
                serde_json::json!({
                    "account_id": "acct",
                    "bundle_version": 1,
                    "key_id": "key",
                    "private_key": format!("0x{}", "11".repeat(32)),
                    "deposit_wallet": "0x1111111111111111111111111111111111111111",
                    "api_key": "00000000-0000-0000-0000-000000000000",
                    "api_secret": "c2VjcmV0",
                    "api_passphrase": "passphrase",
                })
                .to_string()
                .as_bytes(),
            )
            .unwrap();
        writer.finish().unwrap();
        String::from_utf8(armored.finish().unwrap()).unwrap()
    }

    /// PASS: the armed target's actual admission rejects both delayed source contracts before
    /// any order request, while the same market without delay reaches outcome selection.
    #[tokio::test]
    async fn delayed_paper_target_gets_strict_live_terminal_disposition_without_post() {
        for (delay, expected_reason) in [(2, "market_evidence_invalid"), (0, "outcome_not_binary")]
        {
            let dir = tempdir().unwrap();
            let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
            let now = OffsetDateTime::now_utc();
            let dispatch_id = format!("delayed-paper-target-{delay}");
            stage(&db, &dispatch_id, now.unix_timestamp(), &["acct"]);
            let identity = Identity::generate();
            let mut signal = projection_signal();
            // Outcome selection follows market admission and avoids an unrelated venue read.
            signal.outcome_id = OutcomeId(2);
            let hits = Arc::new(Mutex::new(Vec::new()));
            let server = DelayedMarketServer {
                hits: hits.clone(),
                sealed_bundle: sealed_delayed_market_credentials(&identity),
                condition_id: signal.market_id.0.0.clone(),
                delay,
            };
            let app = Router::new()
                .fallback(delayed_market_response)
                .with_state(server);
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let address = listener.local_addr().unwrap();
            tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            let base_url = format!("http://{address}");
            let mut snapshot = armed_snapshot("acct");
            snapshot.fetched_at_unix = Some(now.unix_timestamp());
            let mut state = fanout_state(&dir, db.clone(), snapshot, &base_url, Some(identity));
            state.admission = LiveAdmissionBuilder::new(
                state.config.http.clone(),
                &base_url,
                &base_url,
                state.config.source_log.clone(),
            );
            let seed = db.unfinalized_ready_dispatch_seeds().unwrap().remove(0);
            let target = db.dispatch_targets(&seed.dispatch_id).unwrap().remove(0);
            let control = process_target(
                &mut state,
                &seed,
                &target,
                &signal,
                &fixture_observation_evidence(),
                now,
            )
            .await
            .unwrap();
            assert_eq!(control, PassControl::Continue);
            let terminal = db.dispatch_targets(&dispatch_id).unwrap().remove(0);
            assert_eq!(terminal.state, "terminal");
            assert_eq!(terminal.terminal_reason.as_deref(), Some(expected_reason));
            let hits = hits.lock().unwrap();
            assert!(hits.iter().any(|(_, path)| path == "/markets"));
            assert!(hits.iter().any(|(_, path)| path.starts_with("/markets/")));
            assert!(
                hits.iter()
                    .any(|(_, path)| path.starts_with("/clob-markets/"))
            );
            assert!(
                hits.iter().all(|(method, _)| method == "GET"),
                "no POST/order call"
            );
            assert!(
                replay_account(&state.config.journal_path, &AccountId::new("acct").unwrap())
                    .unwrap()
                    .iter()
                    .all(|event| !matches!(event.payload, LiveJournalPayload::OrderPosted(_)))
            );
        }
    }

    /// PASS: a schema-one pending seed without observation evidence fails before target dispatch;
    /// the target remains pending and the live journal records no attempted admission or POST.
    /// FAIL: activation silently upgrades an open legacy seed or reaches account/venue work.
    #[tokio::test]
    async fn current_dispatch_seed_requires_observation_before_network_work() {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        db.stage_dispatch_seed(&DispatchSeedRecord {
            dispatch_id: "missing-observation".to_owned(),
            signal_json: serde_json::to_string(&serde_json::json!({
                "schema_version": 1,
                "signal": projection_signal(),
            }))
            .unwrap(),
            source_trade_id: "source-missing-observation".to_owned(),
            created_at_unix: 1_700_000_000,
            targets: vec![DispatchTargetSeed {
                account_id: "acct".to_owned(),
                credential_bundle_version: 1,
                credential_key_id: "key".to_owned(),
            }],
        })
        .unwrap();
        db.flip_dispatch_ready("missing-observation", "fill")
            .unwrap();
        let mut state = fanout_state(
            &dir,
            db.clone(),
            armed_snapshot("acct"),
            "http://127.0.0.1:9",
            None,
        );

        assert!(matches!(
            run_dispatch_pass(&mut state).await,
            Err(FanoutError::Signal(reason))
                if reason.contains("activation requires no open live work")
        ));
        assert_eq!(
            db.dispatch_targets("missing-observation").unwrap()[0].state,
            "pending"
        );
        assert!(
            replay_account(&state.config.journal_path, &AccountId::new("acct").unwrap())
                .unwrap()
                .is_empty()
        );
    }

    async fn fixture_pass(db: &PaperStateDb, venue: &FakeVenue, armed: &HashSet<&str>) {
        for seed in db.unfinalized_ready_dispatch_seeds().unwrap() {
            for target in db.dispatch_targets(&seed.dispatch_id).unwrap() {
                if target.state == "terminal" {
                    continue;
                }
                if !armed.contains(target.account_id.as_str()) {
                    db.set_dispatch_target_state(
                        &seed.dispatch_id,
                        &target.account_id,
                        "terminal",
                        Some("not_armed"),
                        10,
                    )
                    .unwrap();
                    continue;
                }
                let reconciliation = venue
                    .reconcile_and_cancel_by_order_hash(&target.account_id)
                    .await
                    .unwrap();
                let outcome = match reconciliation.outcome {
                    LiveVenueReconciledOutcome::Matched {
                        venue_order_id,
                        transaction_hashes,
                    } => LiveOrderOutcome::Matched {
                        order_hash: target.account_id.clone(),
                        venue_order_id,
                        transaction_hashes,
                        executed: None,
                    },
                    LiveVenueReconciledOutcome::Killed { venue_order_id } => {
                        LiveOrderOutcome::Killed {
                            order_hash: target.account_id.clone(),
                            venue_order_id,
                        }
                    }
                    LiveVenueReconciledOutcome::Rejected { venue_order_id } => {
                        LiveOrderOutcome::Rejected {
                            order_hash: Some(target.account_id.clone()),
                            venue_order_id,
                            kind: LiveOrderRejectKind::VenueRejected,
                            preparation: None,
                        }
                    }
                    LiveVenueReconciledOutcome::Ambiguous { kind } => LiveOrderOutcome::Ambiguous {
                        order_hash: target.account_id.clone(),
                        kind,
                        reconcile_first: true,
                    },
                };
                let transition = outcome_transition(&outcome);
                db.set_dispatch_target_state(
                    &seed.dispatch_id,
                    &target.account_id,
                    transition.state,
                    transition.reason,
                    10,
                )
                .unwrap();
                if transition.freeze {
                    return;
                }
            }
            db.finalize_dispatch_if_terminal(&seed.dispatch_id, 10)
                .unwrap();
        }
    }

    #[tokio::test]
    async fn ordered_execution_is_primary_first_and_next_waits_for_terminal() {
        let (_dir, db) = db();
        stage(&db, "seed-a", 1, &["primary", "secondary"]);
        let venue = FakeVenue::new(vec![
            LiveVenueReconciledOutcome::Killed {
                venue_order_id: Some("primary-order".to_owned()),
            },
            LiveVenueReconciledOutcome::Killed {
                venue_order_id: Some("secondary-order".to_owned()),
            },
        ]);
        fixture_pass(&db, &venue, &HashSet::from(["primary", "secondary"])).await;
        assert_eq!(venue.calls(), vec!["primary", "secondary"]);
        let targets = db.dispatch_targets("seed-a").unwrap();
        assert!(targets.iter().all(|target| target.state == "terminal"));
        assert!(
            db.dispatch_seed("seed-a")
                .unwrap()
                .unwrap()
                .finalized_at_unix
                .is_some()
        );
    }

    #[tokio::test]
    async fn ambiguous_freezes_later_accounts_and_later_seeds() {
        let (_dir, db) = db();
        stage(&db, "seed-a", 1, &["primary", "secondary"]);
        stage(&db, "seed-b", 2, &["primary"]);
        let venue = FakeVenue::new(vec![LiveVenueReconciledOutcome::Ambiguous {
            kind: LiveOrderAmbiguityKind::ReconciliationPending,
        }]);
        fixture_pass(&db, &venue, &HashSet::from(["primary", "secondary"])).await;
        assert_eq!(venue.calls(), vec!["primary"]);
        let first = db.dispatch_targets("seed-a").unwrap();
        assert_eq!(first[0].state, "ambiguous");
        assert_eq!(first[1].state, "pending");
        assert_eq!(db.dispatch_targets("seed-b").unwrap()[0].state, "pending");
    }

    #[tokio::test]
    async fn not_armed_targets_are_terminal_skipped_before_next_account() {
        let (_dir, db) = db();
        stage(&db, "seed-a", 1, &["retired", "primary"]);
        let venue = FakeVenue::new(vec![LiveVenueReconciledOutcome::Killed {
            venue_order_id: None,
        }]);
        fixture_pass(&db, &venue, &HashSet::from(["primary"])).await;
        assert_eq!(venue.calls(), vec!["primary"]);
        let targets = db.dispatch_targets("seed-a").unwrap();
        assert_eq!(targets[0].terminal_reason.as_deref(), Some("not_armed"));
        assert_eq!(targets[1].terminal_reason.as_deref(), Some("killed"));
    }

    #[tokio::test]
    async fn dark_pass_with_no_staged_targets_touches_nothing() {
        let (_dir, db) = db();
        let venue = FakeVenue::new(Vec::new());
        fixture_pass(&db, &venue, &HashSet::new()).await;
        assert!(venue.calls().is_empty());
        assert!(db.unfinalized_ready_dispatch_seeds().unwrap().is_empty());
    }

    use self::inventory_v2::positions_v2_page;

    mod credit_and_custody;
    mod inventory_v2;
    mod live_state;
    mod release_bench;
    mod resolution_and_cutoffs;
    #[cfg(feature = "scenario")]
    mod unattended_scenario;

    #[cfg(feature = "scenario")]
    mod protocol_v2;
}
