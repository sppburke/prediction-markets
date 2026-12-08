//! Network-free financial-era preparation and sealed paper qualification (#545).
//!
//! This module deliberately owns no HTTP client. It consumes only verified framed logs and the
//! read-only paper-state projection, and emits canonical compact JSON with a trailing line feed.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use pe_copy_signal_engine::{LeaderSignal, PositionState, SignalConfig};
use pe_core_types::{
    AccountId, CollateralAmount, EventSeq, MarketId, MarketOutcomeId, OutcomeId, Price,
    ProbabilityPpm, ReceivedAt, ShareAmount, Side, SourceId, SourceTimestamp, SourceTradeId,
    TraderId, VenueId, VenueMarketId,
};
use pe_event_log::envelope::{HashInput, compute_hashes};
use pe_event_log::{
    AppendReceipt, ContentType, EnvelopeIn, EventEnvelope, LogTailBinding, Reader, Scanner, Writer,
};
use pe_execution_core::live_executor::{
    LiveAdmissionAccountEvidence, LiveAdmissionClassificationInput, LiveAdmissionNeedsAccountState,
    classify_live_admission,
};
use pe_execution_core::{
    EconomicPrepared, LiveAdmissionVerdict, ObservationEvidence, RiskAudit, RiskDecisionAudit,
    SizingModeAudit,
};
#[cfg(test)]
use pe_kelly_sizer::{KELLY_NORMAL, KELLY_PAPER_BACKTEST};
use pe_paper_pnl::ResolutionStore;
use pe_paper_state::{
    DecisionPendingRow, DecisionPendingState, FillRow, FinancialSnapshot, PaperPositionRow,
    PaperStateDb, SettledMarketRow,
};
use pe_position_ledger::{
    AppliedEffect, IdentityCorrection, LedgerMutation, PositionLedger, SecondVerdict,
    classify_complete_second,
};
#[cfg(test)]
use pe_risk_engine::RiskSnapshot;
use pe_risk_engine::{
    BinaryPayout, KILL_SWITCH_DRAWDOWN_BPS, RiskDecision, RiskHaltCause,
    aggregate_resolution_credit, evaluate_risk, nearest_rank_p95,
};
#[cfg(test)]
use pe_source_polymarket_public::{
    ACTIVITY_MAX_OFFSET, GAMMA_BATCH_LIMIT_PARAM, GAMMA_MARKETS_PARSER_VERSION,
    GAMMA_MARKETS_SCHEMA_VERSION, GAMMA_MARKETS_SOURCE_ID, LIVE_MARKET_PARSER_VERSION,
    LIVE_MARKET_SCHEMA_VERSION, RECONCILIATION_PAGE_LIMIT, ReconciliationPageEvidence,
    aggregate_activity_rows, parse_activity_response, validate_live_market,
};
use pe_source_polymarket_public::{
    ActivityParseContext, ActivityTransport, ActivityType, BinaryPayoutVector,
    CLOB_RESOLUTION_PARSER_VERSION, CLOB_RESOLUTION_SCHEMA_VERSION, ClobPayoutResolution,
    parse_activity_trade_observation, parse_clob_market,
};
use pe_trader_index::score::lcb_5pct_decimal;
use rust_decimal::{Decimal, MathematicalOps};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

#[cfg(test)]
use crate::bucket_commit::PageOccurrence;
use crate::bucket_commit::{
    CompleteActivityPage, DecisionContinuationFacts, DecisionContinuationV3,
    VerifiedObservationBindings,
};
use crate::config::ServiceConfig;
use crate::decision_replay::{
    WinnerFollowDecisionInputs, WinnerFollowRiskInputEvidence, replay_decision_pending,
};
use crate::live_fanout::{
    EconomicReplayError, RecordedEconomicSource, replay_source_backed_economic,
};
#[cfg(test)]
use crate::mid_price_cache::{
    GAMMA_PRICE_ATTEMPT_PARSER_VERSION, GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION,
    GammaPriceAttemptRecord, StrictPriceInput, classify_strict_prices,
};
use crate::mid_price_cache::{
    RecordedPriceAttempt, RiskPriceReplayError, replay_strict_risk_prices,
};
use crate::paper_recovery::{
    CapacityMembershipArtifact, FINANCIAL_SEMANTIC_VERSION, FinancialPayload, FinancialResult,
    KnockoutCausalArtifact, MembershipAdmissionArtifact, MembershipAdmissionReceipt,
    MembershipProofBinding, MembershipProofManifest, MembershipReason, PAPER_LOG_SCHEMA_VERSION,
    PaperLogFrame, PaperLogRecord, PortfolioMark, QualificationSealed, QualificationStarted,
    RankingMembershipArtifact, RiskHaltOwner, ScannedPaperFrame, SealReason,
    SealedMembershipEvidence, TailBinding, active_risk_halts, paper_era, scan_paper_log,
};
use crate::risk_inputs::{
    PaperExposureBase, RiskInputsUnavailable, SourceReceiptIndex, apply_global_risk_halts,
    build_paper_risk_base, build_paper_risk_snapshot_from_source_receipts,
    paper_prefix_at_financial_prefix, replay_paper_mark_price,
};
use crate::runtime_config::{
    ConfigEra, ConfigRow, RISK_HALT_RELEASE_HASH_KEY, RuntimeConfig, parse_config,
};
use crate::watchlist_admission::{
    CAPACITY_CONFIG_SOURCE_ID, KNOCKOUT_CAUSAL_SOURCE_ID, MEMBERSHIP_ADMISSION_SOURCE_ID,
    MEMBERSHIP_ARTIFACT_PARSER_VERSION, MEMBERSHIP_ARTIFACT_SCHEMA_VERSION,
    RANKING_MEMBERSHIP_SOURCE_ID,
};
use crate::watchlist_maintenance::{
    MaintenanceConfig, MembershipMode, knockout_decision, planned_admission_wallets,
    ranked_membership_change_wallets,
};

const QUALIFICATION_REPORT_VERSION: u16 = 1;
const FINANCIAL_ERA_KIND: &str = "financial-era-v1";
const QUALIFICATION_SOURCE_ID: &str = "pe-service.qualification";
const MINIMUM_COMPLETE_DAYS: usize = 30;
const MINIMUM_CLOSED_COPIES: usize = 90;
const MAX_P95_DELAY_MS: u64 = 2_000;
const QUALIFICATION_PASS_REASON: &str =
    "all sealed one-system gates passed; manual review remains required";

#[derive(Debug, thiserror::Error)]
pub enum QualificationError {
    #[error("paper log: {0}")]
    PaperLog(#[from] crate::paper_recovery::PaperLogScanError),
    #[error("event log: {0}")]
    EventLog(#[from] pe_event_log::LogError),
    #[error("paper state: {0}")]
    PaperState(#[from] pe_paper_state::PaperStateError),
    #[error("json: {0}")]
    Json(#[from] serde_json::Error),
    #[error("filesystem: {0}")]
    Io(#[from] std::io::Error),
    #[error("insufficient qualification evidence: {0}")]
    InsufficientEvidence(String),
}

#[derive(Debug, Clone)]
pub struct QualifyOptions {
    pub paper_log: PathBuf,
    pub source_log: PathBuf,
    pub live_journal: Option<PathBuf>,
    pub paper_state: PathBuf,
    pub seal_hash: String,
    pub output: PathBuf,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum QualificationVerdict {
    Pass,
    Fail,
    InsufficientEvidence,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QualificationThresholds {
    pub minimum_complete_days: usize,
    pub minimum_closed_copies: usize,
    pub maximum_p95_delay_ms: u64,
    pub maximum_drawdown_fraction_exclusive: Decimal,
    pub lcb_5pct_must_be_positive: bool,
}

impl QualificationThresholds {
    fn canonical() -> Self {
        Self {
            minimum_complete_days: MINIMUM_COMPLETE_DAYS,
            minimum_closed_copies: MINIMUM_CLOSED_COPIES,
            maximum_p95_delay_ms: MAX_P95_DELAY_MS,
            maximum_drawdown_fraction_exclusive: Decimal::from(KILL_SWITCH_DRAWDOWN_BPS).abs()
                / Decimal::from(10_000u64),
            lcb_5pct_must_be_positive: true,
        }
    }
}

/// Current evidence counts used by both automatic sealing and the offline verifier.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct QualificationCompletion {
    pub complete_days: usize,
    pub causal_closes: usize,
}

impl QualificationCompletion {
    #[must_use]
    pub fn complete_days_met(self) -> bool {
        self.complete_days >= MINIMUM_COMPLETE_DAYS
    }

    #[must_use]
    pub fn causal_closes_met(self) -> bool {
        self.causal_closes >= MINIMUM_CLOSED_COPIES
    }

    #[must_use]
    pub fn is_complete(self) -> bool {
        self.complete_days_met() && self.causal_closes_met()
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QualificationMarkReport {
    pub cutoff_unix: i64,
    pub cash: Decimal,
    pub equity: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QualificationReplayReport {
    pub exact: bool,
    pub financial_prepared: usize,
    pub financial_final: usize,
    pub decisions: usize,
    pub fills: usize,
    pub no_fills: usize,
    pub no_copies: usize,
    pub membership_changes: usize,
    pub final_membership_count: usize,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QualificationEvidenceReport {
    pub start_sequence: Option<u64>,
    pub start_hash: Option<String>,
    pub seal_sequence: Option<u64>,
    pub seal_hash: String,
    pub source_prefix_hash: Option<String>,
    pub financial_prefix_hash: Option<String>,
    pub decision_evidence_digest: Option<String>,
    pub artifact_blake3: Option<String>,
    pub static_config_hash: Option<String>,
    pub hot_config_hash: Option<String>,
    pub financial_semantic_version: Option<u32>,
    pub economic_core_hashes: Vec<String>,
    #[serde(default)]
    pub live_prefix_hash: Option<String>,
    #[serde(default)]
    pub live_journal_hash: Option<String>,
    #[serde(default)]
    pub live_wrapper_facts: Vec<QualificationLiveWrapperFact>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QualificationLiveWrapperFact {
    pub account_id: String,
    pub journal_sequence: u64,
    pub source_trade_id: String,
    pub economic_core_hash: String,
    pub paper_wrapper_hash: String,
    pub live_wrapper_hash: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct QualificationReport {
    pub version: u16,
    pub verdict: QualificationVerdict,
    pub reasons: Vec<String>,
    pub sealed_cutoff_unix: Option<i64>,
    pub first_valid_mark_unix: Option<i64>,
    pub promotion_anchor_mark_unix: Option<i64>,
    pub complete_days: usize,
    pub closed_copies: usize,
    pub paper_p95_delay_ms: Option<u64>,
    pub delay_samples_ms: Vec<u64>,
    pub complete_day_log_equity_growth: Vec<Decimal>,
    pub lcb_5pct_decimal: Option<Decimal>,
    pub promotion_max_drawdown_fraction: Option<Decimal>,
    pub start_to_seal_max_drawdown_fraction: Option<Decimal>,
    pub absolute_profit_loss: Option<Decimal>,
    pub demotions: usize,
    pub marks: Vec<QualificationMarkReport>,
    pub thresholds: QualificationThresholds,
    pub evidence: QualificationEvidenceReport,
    pub replay: QualificationReplayReport,
}

impl QualificationReport {
    fn insufficient(seal_hash: &str, reason: String) -> Self {
        Self {
            version: QUALIFICATION_REPORT_VERSION,
            verdict: QualificationVerdict::InsufficientEvidence,
            reasons: vec![reason],
            sealed_cutoff_unix: None,
            first_valid_mark_unix: None,
            promotion_anchor_mark_unix: None,
            complete_days: 0,
            closed_copies: 0,
            paper_p95_delay_ms: None,
            delay_samples_ms: Vec::new(),
            complete_day_log_equity_growth: Vec::new(),
            lcb_5pct_decimal: None,
            promotion_max_drawdown_fraction: None,
            start_to_seal_max_drawdown_fraction: None,
            absolute_profit_loss: None,
            demotions: 0,
            marks: Vec::new(),
            thresholds: QualificationThresholds::canonical(),
            evidence: QualificationEvidenceReport {
                start_sequence: None,
                start_hash: None,
                seal_sequence: None,
                seal_hash: seal_hash.to_owned(),
                source_prefix_hash: None,
                financial_prefix_hash: None,
                decision_evidence_digest: None,
                artifact_blake3: None,
                static_config_hash: None,
                hot_config_hash: None,
                financial_semantic_version: None,
                economic_core_hashes: Vec::new(),
                live_prefix_hash: None,
                live_journal_hash: None,
                live_wrapper_facts: Vec::new(),
            },
            replay: QualificationReplayReport {
                exact: false,
                financial_prepared: 0,
                financial_final: 0,
                decisions: 0,
                fills: 0,
                no_fills: 0,
                no_copies: 0,
                membership_changes: 0,
                final_membership_count: 0,
            },
        }
    }
}

/// Run the sealed verifier and atomically replace the requested report file.
///
/// Evidence failures produce an `InsufficientEvidence` report. A known older Start is rejected
/// before report replacement; encoding and write failures are also returned as errors.
pub async fn run_qualify(
    options: &QualifyOptions,
) -> Result<(QualificationVerdict, String), QualificationError> {
    run_qualify_with_verifier(options, verify_qualification(options)).await
}

async fn run_qualify_with_verifier(
    options: &QualifyOptions,
    verifier: impl std::future::Future<Output = Result<QualificationReport, QualificationError>>,
) -> Result<(QualificationVerdict, String), QualificationError> {
    require_complete_source_prefix(&options.source_log)?;
    // A former current-generation Start cannot publish another report after the paper cutover,
    // even when a later paper-log frame is unreadable.
    if first_start_semantic(&options.paper_log)
        .is_some_and(|semantic| semantic != FINANCIAL_SEMANTIC_VERSION)
    {
        return insufficient("QualificationStarted predates the current paper financial semantic");
    }
    let report = match verifier.await {
        Ok(report) => report,
        Err(error @ QualificationError::EventLog(pe_event_log::LogError::Retired { .. })) => {
            return Err(error);
        }
        Err(error) => QualificationReport::insufficient(&options.seal_hash, error.to_string()),
    };
    let mut bytes = serde_json::to_vec(&report)?;
    bytes.push(b'\n');
    let hash = blake3::hash(&bytes).to_hex().to_string();
    write_report(&options.output, &bytes)?;
    Ok((report.verdict, hash))
}

fn require_complete_source_prefix(path: &Path) -> Result<(), QualificationError> {
    let authority =
        pe_event_log::RetentionAuthority::load(path).map_err(pe_event_log::LogError::from)?;
    if let Some(authority) = authority {
        return Err(pe_event_log::LogError::Retired {
            physical_tail: 0,
            boundary_offset: authority.boundary.offset,
        }
        .into());
    }
    Ok(())
}

/// The financial semantic of the first `QualificationStarted` in the paper log's verified prefix,
/// so a torn tail after the Start cannot hide it. `None` when no Start is readable.
fn first_start_semantic(paper_log: &Path) -> Option<u32> {
    let verified = Scanner::inspect(paper_log).ok()?.verified_tail;
    let mut semantic = None;
    Scanner::walk_prefix(&verified, &mut |_, envelope: &EventEnvelope| {
        if semantic.is_none()
            && envelope.schema_version == PAPER_LOG_SCHEMA_VERSION
            && let Ok(PaperLogRecord::QualificationStarted(start)) =
                serde_json::from_slice(&envelope.payload)
        {
            semantic = Some(start.financial_semantic_version);
        }
    })
    .ok()?;
    semantic
}

pub(crate) fn write_report(path: &Path, bytes: &[u8]) -> Result<(), std::io::Error> {
    write_report_with_finalization(
        path,
        bytes,
        |from, to| fs::rename(from, to),
        |parent| fs::File::open(parent)?.sync_all(),
    )
}

pub(crate) fn write_report_with_finalization(
    path: &Path,
    bytes: &[u8],
    rename: impl FnOnce(&Path, &Path) -> std::io::Result<()>,
    sync_parent: impl FnOnce(&Path) -> std::io::Result<()>,
) -> std::io::Result<()> {
    let parent = path
        .parent()
        .filter(|candidate| !candidate.as_os_str().is_empty());
    if let Some(parent) = parent {
        fs::create_dir_all(parent)?;
    }
    let temporary = path.with_extension(format!("tmp.{}", std::process::id()));
    let mut file = fs::OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temporary)?;
    let result = (|| {
        use std::io::Write as _;
        file.write_all(bytes)?;
        file.sync_all()?;
        drop(file);
        rename(&temporary, path)?;
        if let Some(parent) = parent {
            sync_parent(parent)?;
        }
        Ok(())
    })();
    if result.is_err() {
        let _ = fs::remove_file(&temporary);
    }
    result
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SourceObservation {
    receipt: AppendReceipt,
    observed_at: SourceTimestamp,
    received_at: ReceivedAt,
    received_unix_ms: i64,
    source_id: String,
    schema_version: u32,
    parser_version: u32,
    content_type: ContentType,
    payload: Vec<u8>,
}

fn resolution_source_received_at_observation(
    source: &SourceObservation,
    condition: &pe_core_types::PolymarketConditionId,
    payout_json: &str,
) -> Result<i64, String> {
    let corrupt = |message: String| format!("corrupt supabase value: {message}");
    if source.source_id != "polymarket.clob.market" {
        return Err(corrupt(
            "resolution receipt does not reference CLOB market evidence".to_owned(),
        ));
    }
    if source.schema_version != CLOB_RESOLUTION_SCHEMA_VERSION
        || source.parser_version != CLOB_RESOLUTION_PARSER_VERSION
    {
        return Err(corrupt(
            "resolution receipt uses an unsupported CLOB schema or parser version".to_owned(),
        ));
    }
    let market = parse_clob_market(&source.payload).map_err(|error| {
        corrupt(format!(
            "parse referenced CLOB resolution evidence: {error}"
        ))
    })?;
    if market.condition_id.as_deref() != Some(condition.0.as_str()) {
        return Err(corrupt(
            "referenced CLOB resolution condition differs from Prepared".to_owned(),
        ));
    }
    let ClobPayoutResolution::Resolved(payout) = market.resolution_evidence().payout else {
        return Err(corrupt("referenced CLOB market is not resolved".to_owned()));
    };
    if payout.canonical_json() != payout_json {
        return Err(corrupt(
            "referenced CLOB payout differs from Prepared".to_owned(),
        ));
    }
    Ok(source.received_at.0.unix_timestamp())
}

fn decision_source_receipt(
    source: &BTreeMap<u64, SourceObservation>,
    receipt: AppendReceipt,
) -> Result<&SourceObservation, QualificationError> {
    let Some(observation) = source.get(&receipt.sequence.0) else {
        return insufficient(format!(
            "decision source receipt replay failed: source receipt sequence {} is absent",
            receipt.sequence.0
        ));
    };
    if observation.receipt != receipt {
        return insufficient(format!(
            "decision source receipt replay failed: source receipt sequence {} does not match its frozen evidence",
            receipt.sequence.0
        ));
    }
    Ok(observation)
}

fn source_observation_from_envelope(
    receipt: AppendReceipt,
    received_unix_ms: i64,
    envelope: EventEnvelope,
) -> SourceObservation {
    SourceObservation {
        receipt,
        observed_at: envelope.observed_at,
        received_at: envelope.received_at,
        received_unix_ms,
        source_id: envelope.source_id.0,
        schema_version: envelope.schema_version,
        parser_version: envelope.parser_version,
        content_type: envelope.content_type,
        payload: envelope.payload,
    }
}

/// Receipt-backed source adapters shared by sealed decision selection (#574).
#[derive(Clone, Copy)]
enum SealedSource<'a> {
    Map(&'a BTreeMap<u64, SourceObservation>),
    Index(&'a SourceReceiptIndex),
}

impl SealedSource<'_> {
    fn receipt(self, receipt: AppendReceipt) -> Result<(AppendReceipt, i64), QualificationError> {
        match self {
            Self::Map(source) => {
                let observation = decision_source_receipt(source, receipt)?;
                Ok((observation.receipt, observation.received_unix_ms))
            }
            Self::Index(index) => {
                let Some((known_receipt, received_unix_ms)) =
                    index.receipt_at(receipt.sequence).map_err(|error| {
                        QualificationError::InsufficientEvidence(format!(
                            "decision source receipt lookup failed: {error}"
                        ))
                    })?
                else {
                    return insufficient(format!(
                        "decision source receipt replay failed: source receipt sequence {} is absent",
                        receipt.sequence.0
                    ));
                };
                if known_receipt != receipt {
                    return insufficient(format!(
                        "decision source receipt replay failed: source receipt sequence {} does not match its frozen evidence",
                        receipt.sequence.0
                    ));
                }
                Ok((known_receipt, received_unix_ms))
            }
        }
    }

    fn observation(self, receipt: AppendReceipt) -> Result<SourceObservation, QualificationError> {
        match self {
            Self::Map(source) => Ok(decision_source_receipt(source, receipt)?.clone()),
            Self::Index(index) => {
                let (_, received_unix_ms) = self.receipt(receipt)?;
                let envelope = index.source_envelope(receipt).map_err(|error| {
                    QualificationError::InsufficientEvidence(format!(
                        "decision source observation {} could not be read: {error}",
                        receipt.sequence.0
                    ))
                })?;
                Ok(source_observation_from_envelope(
                    receipt,
                    received_unix_ms,
                    envelope,
                ))
            }
        }
    }
}

fn decision_observation_from_source(
    continuation: &DecisionContinuationV3,
    source: &BTreeMap<u64, SourceObservation>,
) -> Result<Option<pe_execution_core::ObservationEvidence>, QualificationError> {
    continuation
        .validate_authority()
        .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    if continuation.is_activity_frame() {
        continuation
            .verify_activity_frame(&mut |receipt| {
                let source = decision_source_receipt(source, receipt)?;
                Ok::<_, QualificationError>(CompleteActivityPage {
                    payload: source.payload.clone(),
                    observed_at: source.observed_at.clone(),
                    received_at: source.received_at.clone(),
                    source_id: source.source_id.clone(),
                    schema_version: source.schema_version,
                    parser_version: source.parser_version,
                    content_type: source.content_type.clone(),
                })
            })
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
        let receipt = continuation.observed_source_receipt.ok_or_else(|| {
            QualificationError::InsufficientEvidence("frame receipt missing".to_owned())
        })?;
        return Ok(Some(pe_execution_core::ObservationEvidence {
            source_receipt: receipt,
            complete_bound_receipt: receipt,
            observed_unix_ms: decision_source_receipt(source, receipt)?.received_unix_ms,
            provenance: "activity_ws".to_owned(),
        }));
    }
    let Some(selected_receipt) = continuation.observation_receipt() else {
        return Ok(None);
    };
    for page in continuation.page_occurrences() {
        let observation = decision_source_receipt(source, page.receipt)?;
        if !crate::bucket_commit::activity_page_generation(
            &observation.source_id,
            observation.schema_version,
            observation.parser_version,
            &observation.content_type,
        )
        .is_ok_and(|(generation, _)| generation.matches_continuation(continuation.version()))
            || blake3::hash(&observation.payload).to_hex().as_str() != page.raw_hash
        {
            return insufficient(format!(
                "decision source receipt replay failed: source receipt sequence {} does not match its frozen evidence",
                page.receipt.sequence.0
            ));
        }
    }
    if let Some(websocket_receipt) = continuation.observed_source_receipt {
        if !matches!(continuation.version(), 5..=7) {
            let observation = decision_source_receipt(source, websocket_receipt)?;
            let activity = parse_activity_trade_observation(&observation.payload).map_err(|_| {
            QualificationError::InsufficientEvidence(format!(
                "decision source receipt replay failed: source receipt sequence {} does not match its frozen evidence",
                websocket_receipt.sequence.0
            ))
        })?;
            if observation.source_id != crate::activity_ingest::ACTIVITY_WS_SOURCE_ID
                || observation.schema_version
                    != pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION
                || observation.parser_version
                    != pe_source_polymarket_public::ACTIVITY_PARSER_VERSION
                || activity.wallet != continuation.facts.wallet
                || activity.group_id.key() != &continuation.facts.source_trade_id
            {
                return insufficient(format!(
                    "decision source receipt replay failed: source receipt sequence {} does not match its frozen evidence",
                    websocket_receipt.sequence.0
                ));
            }
        } else {
            continuation
                .verify_stream_binding(
                    &continuation.facts.source_trade_id,
                    websocket_receipt,
                    &mut |receipt| {
                        let observation = decision_source_receipt(source, receipt)?;
                        Ok::<_, QualificationError>(CompleteActivityPage {
                            payload: observation.payload.clone(),
                            observed_at: observation.observed_at.clone(),
                            received_at: observation.received_at.clone(),
                            source_id: observation.source_id.clone(),
                            schema_version: observation.schema_version,
                            parser_version: observation.parser_version,
                            content_type: observation.content_type.clone(),
                        })
                    },
                )
                .map_err(|error| {
                    QualificationError::InsufficientEvidence(format!(
                        "decision source receipt replay failed: {error}"
                    ))
                })?;
        }
    }
    let selected = decision_source_receipt(source, selected_receipt)?;
    let complete_bound_receipt = continuation.complete_bound().ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "post-Start decision has no version-three source evidence".to_owned(),
        )
    })?;
    let provenance = if continuation.observed_source_receipt == Some(selected_receipt) {
        "activity_ws"
    } else {
        "rest_poll"
    };
    Ok(Some(pe_execution_core::ObservationEvidence {
        source_receipt: selected_receipt,
        complete_bound_receipt,
        observed_unix_ms: selected.received_unix_ms,
        provenance: provenance.to_owned(),
    }))
}

#[derive(Debug, Clone)]
struct CompletedFill {
    final_receipt: AppendReceipt,
    operation: crate::paper_recovery::PaperFillOperationIdentity,
    market_id: String,
    outcome_id: u16,
    side: Side,
    condition_id: String,
    delay_ms: u64,
    observation: pe_execution_core::ObservationEvidence,
    economic: EconomicPrepared,
}

#[derive(Debug, Clone)]
struct OpenPosition {
    condition_id: String,
    market_id: String,
    outcome_index: u8,
    shares_atomic: u64,
}

#[derive(Debug, Clone)]
struct CompletedFinancialFact {
    prepared_receipt: AppendReceipt,
    final_receipt: AppendReceipt,
    payload: FinancialPayload,
    result: FinancialResult,
}

struct FinancialFactState {
    cash: Decimal,
    positions: Vec<OpenPosition>,
    fills: Vec<FillRow>,
    settlements: Vec<SettledMarketRow>,
    last_completed: Option<EventSeq>,
}

impl FinancialFactState {
    fn new(starting_bankroll: Decimal) -> Self {
        Self {
            cash: starting_bankroll,
            positions: Vec::new(),
            fills: Vec::new(),
            settlements: Vec::new(),
            last_completed: None,
        }
    }
}

struct CausalFinancialState {
    token_by_position: HashMap<(String, u16), String>,
    cash: Decimal,
    positions: Vec<OpenPosition>,
    last_completed: Option<EventSeq>,
    completed_prepared: HashSet<EventSeq>,
    closed_fill_final_conditions: HashMap<u64, String>,
}

struct RiskReplayContext<'a> {
    cash: Decimal,
    positions: &'a [OpenPosition],
    fills: &'a [FillRow],
    settlements: &'a [SettledMarketRow],
    last_completed: Option<EventSeq>,
    start_receipt: AppendReceipt,
    paper_prefix: &'a [Arc<ScannedPaperFrame>],
    source: &'a BTreeMap<u64, SourceObservation>,
    prepared_received_unix_ms: i64,
    start_hot_config_hash: &'a str,
    financial_semantic_version: u32,
}

async fn verify_qualification(
    options: &QualifyOptions,
) -> Result<QualificationReport, QualificationError> {
    let live_journal = options.live_journal.as_deref().ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "live journal is required for exact qualification replay".to_owned(),
        )
    })?;
    let requested_hash = blake3::Hash::from_hex(&options.seal_hash).map_err(|error| {
        QualificationError::InsufficientEvidence(format!("invalid seal hash: {error}"))
    })?;
    let frames = scan_paper_log(&options.paper_log)?;
    let (seal_index, seal_receipt, seal) = find_seal(&frames, requested_hash)?;
    let (start_index, start_receipt, start) = find_start(&frames, seal_index, &seal)?;
    let financial_prefix_index = verify_seal_boundary(&frames, seal_index, &seal)?;
    verify_recorded_prefix(&options.source_log, &seal.source_prefix)?;
    verify_recorded_prefix(&options.paper_log, &seal.financial_prefix)?;
    verify_start_prefix(&frames[start_index], &start)?;
    verify_tail_extension(&start.live_prefix, &seal.live_prefix, "live journal")?;
    verify_recorded_prefix(live_journal, &start.live_prefix)?;
    verify_recorded_prefix(live_journal, &seal.live_prefix)?;
    if let SealReason::InsufficientEvidence(reason) = &seal.reason {
        return Ok(insufficient_seal_report(
            &start,
            start_receipt,
            &seal,
            seal_receipt,
            reason,
        ));
    }

    let source_observations = source_observations(&options.source_log, &seal.source_prefix)?;
    let membership_source =
        PublishedMembershipSource::scan_prefix(&options.source_log, &seal.source_prefix)?;
    let state = PaperStateDb::open_read_only(&options.paper_state)?;
    verify_initial_membership(&start)?;
    let decisions = decision_rows_from_source_observations(
        &state,
        &start.source_prefix,
        &seal.source_prefix,
        &source_observations,
    )?;
    if decisions
        .rows
        .iter()
        .any(|row| row.state != DecisionPendingState::Terminal)
    {
        return insufficient("open decision_pending row exists inside the sealed prefix");
    }
    let replayed_decisions = decisions
        .rows
        .iter()
        .map(replay_decision_pending)
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| {
            QualificationError::InsufficientEvidence(format!("decision replay mismatch: {error}"))
        })?;
    let historical_frames = replayed_decisions
        .iter()
        .filter(|decision| decision.continuation.is_activity_frame())
        .map(|decision| {
            serde_json::from_value::<crate::frame_admission::FrameDecisionProof>(
                decision.continuation.facts.decision_inputs.clone(),
            )
            .map(|proof| (proof.inputs.version, &decision.continuation))
        })
        .collect::<Result<Vec<_>, _>>()
        .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    let historical_frames = historical_frames
        .into_iter()
        .filter(|(version, _)| *version == 1)
        .map(|(_, continuation)| continuation)
        .collect::<Vec<_>>();
    if !historical_frames.is_empty() {
        let audit_era = paper_era(frames[..=financial_prefix_index].to_vec());
        crate::paper_recovery::feed_latch_basis(&audit_era)
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
        let audit_commitments = source_observations
            .values()
            .filter(|observation| {
                observation.source_id == crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID
            })
            .filter_map(|observation| {
                serde_json::from_slice::<crate::bucket_commit::ActivityReadCommitment>(
                    &observation.payload,
                )
                .ok()
                .filter(|commitment| commitment.version == 2 && commitment.read_proof.is_some())
                .map(|_| observation.receipt)
            })
            .collect::<Vec<_>>();
        let unresolved = crate::feed_audit::verify_recorded_audits(
            &state,
            &historical_frames,
            &audit_era,
            &audit_commitments,
            &mut |receipt| {
                let source = decision_source_receipt(&source_observations, receipt)?;
                Ok::<_, QualificationError>(CompleteActivityPage {
                    payload: source.payload.clone(),
                    observed_at: source.observed_at.clone(),
                    received_at: source.received_at.clone(),
                    source_id: source.source_id.clone(),
                    schema_version: source.schema_version,
                    parser_version: source.parser_version,
                    content_type: source.content_type.clone(),
                })
            },
        )
        .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
        if !unresolved.is_empty() {
            return insufficient(format!("unresolved frame audits: {unresolved:?}"));
        }
    }
    verify_decision_configurations(&replayed_decisions, &start)?;
    let mut decision_observations = HashMap::new();
    for decision in &replayed_decisions {
        let observation = verify_decision_source_inputs(&state, decision, &source_observations)?;
        verify_paper_prepared_freshness(decision, &source_observations)?;
        verify_decision_classification(&state, decision)?;
        if decision.continuation.is_activity_frame() {
            let proof: crate::frame_admission::FrameDecisionProof =
                serde_json::from_value(decision.continuation.facts.decision_inputs.clone())?;
            let prefix = match proof.inputs.paper_prefix {
                None => {
                    // A qualification-selected frame is post-Start. The verified sealed
                    // paper boundary contains that Start even if the wall clock moved back.
                    if !frames[..=financial_prefix_index].is_empty() {
                        return insufficient(
                            "empty frame paper prefix follows existing paper evidence",
                        );
                    }
                    &frames[..0]
                }
                Some(receipt) => {
                    let position = frames[..=financial_prefix_index]
                        .iter()
                        .position(|frame| frame.receipt == receipt)
                        .ok_or_else(|| {
                            QualificationError::InsufficientEvidence(
                                "frame paper prefix receipt is missing".to_owned(),
                            )
                        })?;
                    if frames[position].envelope.received_at.0 > proof.inputs.admitted_at {
                        return insufficient("frame paper prefix follows admission clock");
                    }
                    &frames[..=position]
                }
            };
            if proof.inputs.version == 1 {
                let basis = crate::paper_recovery::feed_latch_basis(&paper_era(prefix.to_vec()))
                    .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
                if basis != proof.inputs.latch {
                    return insufficient("frame incident basis differs from sealed paper prefix");
                }
            }
        }

        if decision_observations
            .insert(
                decision.continuation.facts.source_trade_id.clone(),
                observation,
            )
            .is_some()
        {
            return insufficient("sealed decision evidence repeats a source trade identity");
        }
    }
    let decision_keys = decisions
        .rows
        .iter()
        .map(|row| (row.source_trade_id.clone(), row.semantic_revision.clone()))
        .collect::<Vec<_>>();
    let decision_bytes = state.seal_decision_evidence_for_source_prefix(
        &decision_keys,
        &decisions.in_prefix,
        seal.source_prefix.last_sequence,
    )?;
    let decision_digest = blake3::hash(&decision_bytes).to_hex().to_string();
    if decision_digest != seal.decision_evidence_digest {
        return insufficient(format!(
            "decision evidence digest mismatch: sealed {}, replayed {decision_digest}",
            seal.decision_evidence_digest
        ));
    }

    let mut financial = FinancialFactState::new(start.starting_bankroll.to_decimal());
    // `scan_paper_log` is the sole Prepared/Final state-machine validator. This map retains only
    // the already-validated payloads needed for the accounting and identity re-execution below.
    let mut prepared = BTreeMap::<(u64, String), &FinancialPayload>::new();
    let mut completed_fills = Vec::new();
    let mut completed_financial_facts = Vec::<CompletedFinancialFact>::new();
    let mut economic_hashes = Vec::new();
    let mut financial_final_count = 0usize;
    let mut membership = start.membership.iter().copied().collect::<HashSet<_>>();
    if membership.len() != start.membership.len() {
        return insufficient("QualificationStarted membership contains duplicates");
    }
    let mut membership_changes = 0usize;
    let mut demotions = 0usize;
    let mut anchor_mark_sequence = None;
    let mut anchor_mark_cutoff = None;
    let mut waiting_for_anchor_mark = true;
    let mut valid_marks = Vec::<(u64, QualificationMarkReport)>::new();
    let mut latest_causal_financial = None;
    let mut previous_fill_financial_prefix = None;

    for (offset, frame) in frames[start_index + 1..=financial_prefix_index]
        .iter()
        .enumerate()
    {
        let frame_index = start_index + 1 + offset;
        crate::paper_recovery::repair_historical_membership(
            &start.activation_id,
            frame,
            &mut membership,
        )
        .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
        let PaperLogFrame::Record(record) = &frame.frame else {
            return insufficient("legacy paper fill exists after QualificationStarted");
        };
        match record {
            PaperLogRecord::FinancialPrepared { payload, .. } => {
                match payload {
                    FinancialPayload::Fill {
                        operation,
                        economic,
                    } => {
                        let paper_prefix = recorded_fill_paper_prefix(
                            &frames[start_index..frame_index],
                            economic.risk.financial_prefix,
                            economic.risk.evaluated_at_unix_ms,
                            &mut previous_fill_financial_prefix,
                        )?;
                        let financial_at_prefix = financial_state_at_prefix(
                            start.starting_bankroll.to_decimal(),
                            &completed_financial_facts,
                            economic.risk.financial_prefix,
                        )?;
                        let continuation = replayed_decisions
                            .iter()
                            .find(|decision| {
                                decision.continuation.facts.source_trade_id
                                    == operation.source_trade_id
                            })
                            .ok_or_else(|| {
                                QualificationError::InsufficientEvidence(
                                    "Fill has no frozen continuation".to_owned(),
                                )
                            })?;
                        verify_economic(
                            operation,
                            economic,
                            &RiskReplayContext {
                                cash: financial_at_prefix.cash,
                                positions: &financial_at_prefix.positions,
                                fills: &financial_at_prefix.fills,
                                settlements: &financial_at_prefix.settlements,
                                last_completed: financial_at_prefix.last_completed,
                                start_receipt,
                                paper_prefix,
                                source: &source_observations,
                                prepared_received_unix_ms: received_unix_ms(&frame.envelope)?,
                                start_hot_config_hash: &start.hot_config_hash,
                                financial_semantic_version: start.financial_semantic_version,
                            },
                            Some(&continuation.continuation),
                            true,
                        )
                        .await?;
                        economic_hashes.push(economic.core_hash().map_err(|error| {
                            QualificationError::InsufficientEvidence(format!(
                                "economic core hash failed: {error}"
                            ))
                        })?);
                    }
                    FinancialPayload::Resolution { .. } => {}
                }
                prepared.insert(receipt_key(frame.receipt), payload);
            }
            PaperLogRecord::FinancialFinal {
                prepared_receipt,
                result,
            } => {
                let key = receipt_key(*prepared_receipt);
                let prepared_payload = prepared.get(&key).copied().ok_or_else(|| {
                    QualificationError::InsufficientEvidence(
                        "FinancialFinal references an unknown Prepared receipt".to_owned(),
                    )
                })?;
                let cash_before = financial.cash;
                match (prepared_payload, result) {
                    (
                        FinancialPayload::Fill {
                            operation,
                            economic,
                        },
                        FinancialResult::Fill { canonical },
                    ) => {
                        if economic.risk.decision != RiskDecisionAudit::Approved {
                            return insufficient(
                                "executed Financial Fill was not risk-approved at preparation",
                            );
                        }
                        if canonical.applied_prepared_seq != prepared_receipt.sequence
                            || canonical.quantity != economic.sizing.expected_shares
                            || canonical.principal != economic.sizing.principal
                            || canonical.fee != economic.fee.expected_fee
                            || canonical.fill_price != economic.sizing.expected_vwap
                            || !matches!(canonical.outcome.as_str(), "applied" | "existing")
                        {
                            return insufficient(
                                "Financial Fill Final differs from Prepared economics",
                            );
                        }
                        let observation = economic.observation.as_ref().ok_or_else(|| {
                            QualificationError::InsufficientEvidence(
                                "Fill Prepared lacks source observation receipt".to_owned(),
                            )
                        })?;
                        let source = source_observations
                            .get(&observation.source_receipt.sequence.0)
                            .filter(|source| source.receipt == observation.source_receipt)
                            .ok_or_else(|| {
                                QualificationError::InsufficientEvidence(
                                    "Fill observation receipt is absent from sealed source prefix"
                                        .to_owned(),
                                )
                            })?;
                        let final_ms = received_unix_ms(&frame.envelope)?;
                        let delay =
                            final_ms
                                .checked_sub(source.received_unix_ms)
                                .ok_or_else(|| {
                                    QualificationError::InsufficientEvidence(
                                        "Fill Final precedes its source observation".to_owned(),
                                    )
                                })?;
                        completed_fills.push(CompletedFill {
                            final_receipt: frame.receipt,
                            operation: operation.clone(),
                            market_id: economic.market.market_id.clone(),
                            outcome_id: u16::from(economic.market.outcome_index),
                            side: economic.market.side,
                            condition_id: economic.market.condition_id.0.clone(),
                            delay_ms: u64::try_from(delay).map_err(|_| {
                                QualificationError::InsufficientEvidence(
                                    "paper delay conversion overflow".to_owned(),
                                )
                            })?,
                            observation: observation.clone(),
                            economic: economic.clone(),
                        });
                    }
                    (
                        FinancialPayload::Resolution {
                            condition_id,
                            payout_by_outcome_index_json,
                            resolution_source_receipt,
                        },
                        FinancialResult::Resolution { canonical },
                    ) => {
                        if canonical.applied_prepared_seq != prepared_receipt.sequence
                            || !matches!(canonical.outcome.as_str(), "applied" | "existing")
                        {
                            return insufficient("Resolution Final authority mismatch");
                        }
                        let resolution_source = source_observations
                            .get(&resolution_source_receipt.sequence.0)
                            .filter(|source| source.receipt == *resolution_source_receipt)
                            .ok_or_else(|| {
                                QualificationError::InsufficientEvidence(
                                    "resolution receipt is absent from the sealed source prefix"
                                        .to_owned(),
                                )
                            })?;
                        let settled_at_unix = resolution_source_received_at_observation(
                            resolution_source,
                            condition_id,
                            payout_by_outcome_index_json,
                        )
                        .map_err(|error| {
                            QualificationError::InsufficientEvidence(format!(
                                "resolution source evidence mismatch: {error}"
                            ))
                        })?;
                        if canonical.settled_at_unix != settled_at_unix {
                            return insufficient(
                                "Resolution Final settlement time differs from its source envelope",
                            );
                        }
                    }
                    _ => return insufficient("Financial Prepared/Final kinds disagree"),
                }
                let fact = CompletedFinancialFact {
                    prepared_receipt: *prepared_receipt,
                    final_receipt: frame.receipt,
                    payload: prepared_payload.clone(),
                    result: result.clone(),
                };
                financial = reduce_financial_facts(
                    financial,
                    std::slice::from_ref(&fact),
                    |_| true,
                    |_| Ok(true),
                )?;
                match result {
                    FinancialResult::Fill { canonical } => {
                        if canonical.bankroll != financial.cash {
                            return insufficient("Fill Final bankroll differs from exact replay");
                        }
                    }
                    FinancialResult::Resolution { canonical } => {
                        if cash_before.checked_add(canonical.credit.to_decimal())
                            != Some(financial.cash)
                        {
                            return insufficient(
                                "Resolution Final credit differs from exact replay",
                            );
                        }
                        if canonical.bankroll != financial.cash {
                            return insufficient(
                                "Resolution Final bankroll differs from exact replay",
                            );
                        }
                    }
                }
                completed_financial_facts.push(fact);
                financial_final_count = financial_final_count.saturating_add(1);
            }
            PaperLogRecord::MembershipChanged {
                reason,
                removed,
                added,
                capacity,
                ranking_batch_id,
                evidence,
            } => {
                if removed.iter().collect::<HashSet<_>>().len() != removed.len()
                    || added.iter().collect::<HashSet<_>>().len() != added.len()
                    || removed.iter().any(|wallet| added.contains(wallet))
                    || removed.iter().any(|wallet| !membership.contains(wallet))
                    || added.iter().any(|wallet| membership.contains(wallet))
                {
                    return insufficient("MembershipChanged structural evidence is invalid");
                }
                verify_membership_change_evidence(
                    *reason,
                    removed,
                    added,
                    *capacity,
                    *ranking_batch_id,
                    evidence,
                    &MembershipEvidenceContext {
                        source: &membership_source,
                        current_membership: &membership,
                    },
                )?;
                for wallet in removed {
                    membership.remove(wallet);
                }
                for wallet in added {
                    if !membership.insert(*wallet) {
                        return insufficient("MembershipChanged adds an existing wallet");
                    }
                }
                if membership.len() > *capacity {
                    return insufficient("MembershipChanged exceeds its recorded capacity");
                }
                membership_changes = membership_changes.saturating_add(1);
                if reason_moves_anchor(*reason) {
                    demotions = demotions.saturating_add(1);
                    waiting_for_anchor_mark = true;
                    anchor_mark_sequence = None;
                    anchor_mark_cutoff = None;
                }
            }
            PaperLogRecord::PortfolioMark(mark) => {
                if mark.cutoff_unix > seal.sealed_cutoff_unix {
                    return insufficient("PortfolioMark occurs after the sealed cutoff");
                }
                if prepared.len() != financial_final_count {
                    return insufficient("PortfolioMark occurs while a Prepared is unmatched");
                }
                let causal = causal_financial_state(
                    start.starting_bankroll.to_decimal(),
                    &completed_financial_facts,
                    mark,
                    &source_observations,
                )?;
                let report = verify_mark(mark, &causal, &source_observations).await?;
                valid_marks.push((frame.receipt.sequence.0, report.clone()));
                if waiting_for_anchor_mark {
                    anchor_mark_sequence = Some(frame.receipt.sequence.0);
                    anchor_mark_cutoff = Some(report.cutoff_unix);
                    waiting_for_anchor_mark = false;
                }
                latest_causal_financial = Some(causal);
            }
            PaperLogRecord::QualificationStarted(_) => {
                return insufficient("a second QualificationStarted occurs before the seal");
            }
            PaperLogRecord::QualificationSealed(_) => {
                return insufficient("QualificationSealed occurs inside its financial prefix");
            }
            PaperLogRecord::RiskHaltChanged { .. } | PaperLogRecord::FeedIncidentChanged { .. } => {
            }
        }
    }
    if prepared.len() != financial_final_count {
        return insufficient("sealed financial prefix contains unmatched Prepared records");
    }

    bind_final_receipts(
        &replayed_decisions,
        &completed_fills,
        &decision_observations,
        &start,
        &DeclineReplayContext {
            frames: &frames,
            start_index,
            source: &source_observations,
            completed_financial_facts: &completed_financial_facts,
            start_receipt,
        },
    )
    .await?;
    let live_evidence = verify_live_wrappers(
        live_journal,
        &options.source_log,
        &seal.source_prefix,
        &seal.live_prefix,
        &start,
        &frames[start_index + 1..=financial_prefix_index],
    )?;
    let anchor_sequence = anchor_mark_sequence.ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "no valid PortfolioMark exists after the latest demotion anchor".to_owned(),
        )
    })?;
    let anchor_cutoff = anchor_mark_cutoff.ok_or_else(|| {
        QualificationError::InsufficientEvidence("promotion anchor cutoff is absent".to_owned())
    })?;
    let promotion_marks = valid_marks
        .iter()
        .filter(|(sequence, _)| *sequence >= anchor_sequence)
        .map(|(_, mark)| mark.clone())
        .collect::<Vec<_>>();
    let growth = complete_day_growth(&promotion_marks)?;
    let promotion_equity = promotion_marks
        .iter()
        .map(|mark| mark.equity)
        .collect::<Vec<_>>();
    let all_equity = std::iter::once(start.starting_bankroll.to_decimal())
        .chain(valid_marks.iter().map(|(_, mark)| mark.equity))
        .collect::<Vec<_>>();
    let promotion_drawdown =
        pe_risk_engine::max_drawdown_fraction(&promotion_equity).map_err(|error| {
            QualificationError::InsufficientEvidence(format!("promotion drawdown: {error}"))
        })?;
    let era_drawdown = pe_risk_engine::max_drawdown_fraction(&all_equity).map_err(|error| {
        QualificationError::InsufficientEvidence(format!("era drawdown: {error}"))
    })?;
    let lcb = lcb_5pct_decimal(&growth);

    let causal_financial = latest_causal_financial.ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "no causal financial state exists at the sealed mark".to_owned(),
        )
    })?;
    let mut closed = completed_fills
        .iter()
        .filter(|fill| fill.final_receipt.sequence.0 > anchor_sequence)
        .filter(|fill| {
            causal_financial
                .closed_fill_final_conditions
                .get(&fill.final_receipt.sequence.0)
                == Some(&fill.condition_id)
        })
        .collect::<Vec<_>>();
    closed.sort_by_key(|fill| fill.final_receipt.sequence.0);
    let completion = qualification_completion_for_causal_facts(
        &paper_era(frames[..=financial_prefix_index].to_vec()),
        &causal_financial.completed_prepared,
    )
    .ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "qualification completion inputs are invalid".to_owned(),
        )
    })?;
    if completion.complete_days != growth.len() || completion.causal_closes != closed.len() {
        return insufficient("qualification completion differs from verified replay");
    }
    let delays = closed.iter().map(|fill| fill.delay_ms).collect::<Vec<_>>();
    let p95 = nearest_rank_p95(&delays);
    let absolute_pnl = valid_marks.last().and_then(|(_, mark)| {
        mark.equity
            .checked_sub(start.starting_bankroll.to_decimal())
    });

    let thresholds = QualificationThresholds::canonical();
    let mut failures = Vec::new();
    if !completion.complete_days_met() {
        failures.push(format!(
            "complete days {} < {}",
            completion.complete_days, thresholds.minimum_complete_days
        ));
    }
    if !completion.causal_closes_met() {
        failures.push(format!(
            "closed copies {} < {}",
            completion.causal_closes, thresholds.minimum_closed_copies
        ));
    }
    if lcb.is_none_or(|value| value <= Decimal::ZERO) {
        failures.push("LCB_5pct is not positive".to_owned());
    }
    if promotion_drawdown >= thresholds.maximum_drawdown_fraction_exclusive {
        failures.push("promotion drawdown meets or exceeds the absolute-loss magnitude".to_owned());
    }
    if p95.is_none_or(|value| value > thresholds.maximum_p95_delay_ms) {
        failures.push("paper p95 copy delay is absent or above budget".to_owned());
    }
    if !financial.positions.is_empty() {
        failures.push("paper positions remain open at the sealed financial prefix".to_owned());
    }

    let (verdict, mut reasons) = qualification_gate_verdict(failures);
    if verdict == QualificationVerdict::Pass {
        reasons.push(QUALIFICATION_PASS_REASON.to_owned());
    }

    let no_fills = replayed_decisions
        .iter()
        .filter(|decision| decision.post_boundary.body.terminal.disposition == "no_fill")
        .count();
    let no_copies = replayed_decisions
        .iter()
        .filter(|decision| {
            decision
                .post_boundary
                .body
                .terminal
                .disposition
                .starts_with("no_copy:")
        })
        .count();
    Ok(QualificationReport {
        version: QUALIFICATION_REPORT_VERSION,
        verdict,
        reasons,
        sealed_cutoff_unix: Some(seal.sealed_cutoff_unix),
        first_valid_mark_unix: valid_marks.first().map(|(_, mark)| mark.cutoff_unix),
        promotion_anchor_mark_unix: Some(anchor_cutoff),
        complete_days: completion.complete_days,
        closed_copies: completion.causal_closes,
        paper_p95_delay_ms: p95,
        delay_samples_ms: delays,
        complete_day_log_equity_growth: growth,
        lcb_5pct_decimal: lcb,
        promotion_max_drawdown_fraction: Some(promotion_drawdown),
        start_to_seal_max_drawdown_fraction: Some(era_drawdown),
        absolute_profit_loss: absolute_pnl,
        demotions,
        marks: valid_marks.into_iter().map(|(_, mark)| mark).collect(),
        thresholds,
        evidence: QualificationEvidenceReport {
            start_sequence: Some(start_receipt.sequence.0),
            start_hash: Some(start_receipt.this_hash.to_hex().to_string()),
            seal_sequence: Some(seal_receipt.sequence.0),
            seal_hash: seal_receipt.this_hash.to_hex().to_string(),
            source_prefix_hash: Some(seal.source_prefix.last_hash.clone()),
            financial_prefix_hash: Some(seal.financial_prefix.last_hash.clone()),
            decision_evidence_digest: Some(decision_digest),
            artifact_blake3: Some(start.artifact_blake3.clone()),
            static_config_hash: Some(start.static_config_hash.clone()),
            hot_config_hash: Some(start.hot_config_hash.clone()),
            financial_semantic_version: Some(start.financial_semantic_version),
            economic_core_hashes: economic_hashes,
            live_prefix_hash: live_evidence.prefix_hash,
            live_journal_hash: live_evidence.journal_hash,
            live_wrapper_facts: live_evidence.wrapper_facts,
        },
        replay: QualificationReplayReport {
            exact: true,
            financial_prepared: prepared.len(),
            financial_final: financial_final_count,
            decisions: replayed_decisions.len(),
            fills: completed_fills.len(),
            no_fills,
            no_copies,
            membership_changes,
            final_membership_count: membership.len(),
        },
    })
}

fn qualification_gate_verdict(failures: Vec<String>) -> (QualificationVerdict, Vec<String>) {
    if failures.is_empty() {
        (QualificationVerdict::Pass, failures)
    } else {
        (QualificationVerdict::Fail, failures)
    }
}

fn insufficient_seal_report(
    start: &QualificationStarted,
    start_receipt: AppendReceipt,
    seal: &QualificationSealed,
    seal_receipt: AppendReceipt,
    reason: &str,
) -> QualificationReport {
    QualificationReport {
        version: QUALIFICATION_REPORT_VERSION,
        verdict: QualificationVerdict::InsufficientEvidence,
        reasons: vec![format!("seal result: {reason}")],
        sealed_cutoff_unix: Some(seal.sealed_cutoff_unix),
        first_valid_mark_unix: None,
        promotion_anchor_mark_unix: None,
        complete_days: 0,
        closed_copies: 0,
        paper_p95_delay_ms: None,
        delay_samples_ms: Vec::new(),
        complete_day_log_equity_growth: Vec::new(),
        lcb_5pct_decimal: None,
        promotion_max_drawdown_fraction: None,
        start_to_seal_max_drawdown_fraction: None,
        absolute_profit_loss: None,
        demotions: 0,
        marks: Vec::new(),
        thresholds: QualificationThresholds::canonical(),
        evidence: QualificationEvidenceReport {
            start_sequence: Some(start_receipt.sequence.0),
            start_hash: Some(start_receipt.this_hash.to_hex().to_string()),
            seal_sequence: Some(seal_receipt.sequence.0),
            seal_hash: seal_receipt.this_hash.to_hex().to_string(),
            source_prefix_hash: Some(seal.source_prefix.last_hash.clone()),
            financial_prefix_hash: Some(seal.financial_prefix.last_hash.clone()),
            decision_evidence_digest: Some(seal.decision_evidence_digest.clone()),
            artifact_blake3: Some(start.artifact_blake3.clone()),
            static_config_hash: Some(start.static_config_hash.clone()),
            hot_config_hash: Some(start.hot_config_hash.clone()),
            financial_semantic_version: Some(start.financial_semantic_version),
            economic_core_hashes: Vec::new(),
            live_prefix_hash: Some(start.live_prefix.last_hash.clone()),
            live_journal_hash: Some(seal.live_prefix.last_hash.clone()),
            live_wrapper_facts: Vec::new(),
        },
        replay: QualificationReplayReport {
            exact: false,
            financial_prepared: 0,
            financial_final: 0,
            decisions: 0,
            fills: 0,
            no_fills: 0,
            no_copies: 0,
            membership_changes: 0,
            final_membership_count: start.membership.len(),
        },
    }
}

fn insufficient<T>(reason: impl Into<String>) -> Result<T, QualificationError> {
    Err(QualificationError::InsufficientEvidence(reason.into()))
}

// ── Live-wrapper verification ────────────────────────────────────────────────

struct VerifiedLiveEvidence {
    prefix_hash: Option<String>,
    journal_hash: Option<String>,
    wrapper_facts: Vec<QualificationLiveWrapperFact>,
}

#[derive(Clone)]
struct PaperLiveWrapperBasis {
    operation: crate::paper_recovery::PaperFillOperationIdentity,
    economic: EconomicPrepared,
    economic_core_hash: String,
    wrapper_hash: String,
}

fn sealed_source_envelopes(
    path: &Path,
    prefix: &TailBinding,
) -> Result<Vec<EventEnvelope>, QualificationError> {
    require_complete_source_prefix(path)?;
    let Some(last_sequence) = prefix.last_sequence else {
        return Ok(Vec::new());
    };
    let expected_hash = tail_hash(prefix)?;
    let mut envelopes = Vec::new();
    for item in Reader::replay(path)? {
        let (sequence, envelope) = item?;
        if sequence > last_sequence {
            break;
        }
        envelopes.push(envelope);
    }
    require_complete_source_prefix(path)?;
    if envelopes
        .last()
        .is_none_or(|envelope| envelope.seq != last_sequence || envelope.this_hash != expected_hash)
    {
        return insufficient("sealed source envelopes do not reach their sequence/hash prefix");
    }
    Ok(envelopes)
}

fn paper_live_wrapper_bases(
    frames: &[Arc<ScannedPaperFrame>],
) -> Result<HashMap<String, PaperLiveWrapperBasis>, QualificationError> {
    let mut bases = HashMap::new();
    for frame in frames {
        let PaperLogFrame::Record(record) = &frame.frame else {
            continue;
        };
        let PaperLogRecord::FinancialPrepared {
            payload:
                FinancialPayload::Fill {
                    operation,
                    economic,
                },
            ..
        } = record
        else {
            continue;
        };
        let economic_core_hash = economic.core_hash().map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "paper economic core hash failed during live-wrapper verification: {error}"
            ))
        })?;
        let wrapper_hash = blake3::hash(&serde_json::to_vec(record)?)
            .to_hex()
            .to_string();
        let source_trade_id = operation.source_trade_id.0.clone();
        if bases
            .insert(
                source_trade_id.clone(),
                PaperLiveWrapperBasis {
                    operation: operation.clone(),
                    economic: economic.clone(),
                    economic_core_hash,
                    wrapper_hash,
                },
            )
            .is_some()
        {
            return insufficient(format!(
                "paper decision {source_trade_id} has multiple Prepared economic wrappers"
            ));
        }
    }
    Ok(bases)
}

fn verify_live_wrappers(
    live_journal: &Path,
    source_log: &Path,
    source_prefix: &TailBinding,
    live_prefix: &TailBinding,
    start: &QualificationStarted,
    paper_frames: &[Arc<ScannedPaperFrame>],
) -> Result<VerifiedLiveEvidence, QualificationError> {
    let wrapper_events = replay_live_prefix(live_journal, &start.live_prefix, live_prefix)?;
    let source_envelopes = sealed_source_envelopes(source_log, source_prefix)?;
    let paper_bases = paper_live_wrapper_bases(paper_frames)?;
    let mut wrapper_facts = Vec::new();

    let account_ids = wrapper_events
        .iter()
        .map(|event| event.account_id.clone())
        .collect::<BTreeSet<_>>();
    for account_id in account_ids {
        // QualificationStarted is the financial-era boundary. Pre-Start live facts remain bound
        // by `start.live_prefix` but cannot authorize a wrapper or seed ordinary account state;
        // a post-Start Baseline is the reducer's sole Baseline for this era.
        let events = wrapper_events
            .iter()
            .filter(|event| event.account_id == account_id)
            .cloned()
            .collect::<Vec<_>>();
        let derived = crate::live_fanout::derive_projection_rows_with_sources(
            &account_id,
            &events,
            &source_envelopes,
        )
        .map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "live journal strict reduction failed for {account_id}: {error}"
            ))
        })?;
        if let Some(missing) = derived.pending_approved_admission_keys.first() {
            return insufficient(format!(
                "live wrapper preimage is absent for account {account_id} decision {missing}"
            ));
        }

        for event in wrapper_events
            .iter()
            .filter(|event| event.account_id == account_id)
        {
            if let pe_execution_core::LiveJournalPayload::OrderPrepared(wrapper) = &event.payload {
                let key = &wrapper.identity.idempotency_key;
                if derived
                    .baseline_sequence
                    .is_some_and(|baseline_sequence| event.seq >= baseline_sequence)
                    && !derived.validated_prepared_sequences.contains(&event.seq)
                {
                    return insufficient(format!(
                        "live wrapper was not admitted by strict reduction for account {account_id} decision {key}"
                    ));
                }
                if derived
                    .baseline_sequence
                    .is_none_or(|baseline_sequence| event.seq < baseline_sequence)
                {
                    verify_paper_wrapper_admission(&account_id, &events, event, wrapper)?;
                }
                let projection = wrapper.identity.fill_projection.as_deref().ok_or_else(|| {
                        QualificationError::InsufficientEvidence(format!(
                            "live wrapper lacks paper-decision identity for account {account_id} decision {key}"
                        ))
                    })?;
                let source_trade_id = projection.source_trade_id.as_deref().ok_or_else(|| {
                        QualificationError::InsufficientEvidence(format!(
                            "live wrapper lacks source-trade identity for account {account_id} decision {key}"
                        ))
                    })?;
                let paper = paper_bases.get(source_trade_id).ok_or_else(|| {
                    QualificationError::InsufficientEvidence(format!(
                        "live wrapper references no paper Prepared decision {source_trade_id}"
                    ))
                })?;
                let expected_side = match paper.economic.market.side {
                    Side::Buy => "buy",
                    Side::Sell => "sell",
                };
                let paper_decision_id =
                    pe_strategy_winner_follow::evaluate::build_idempotency_key_parts(
                        &TraderId(paper.operation.leader_wallet).to_string(),
                        &paper.operation.source_trade_id.0,
                        &paper.economic.market.market_id,
                        u16::from(paper.economic.market.outcome_index),
                        paper.economic.market.side,
                        paper.operation.observed_at_bucket,
                    );
                if wrapper.identity.dispatch_id != paper_decision_id
                    || wrapper.identity.idempotency_key
                        != pe_execution_core::LiveOrderIdentity::idempotency_key_for(
                            &paper_decision_id,
                            &account_id,
                        )
                    || projection.leader_wallet != paper.operation.leader_wallet.to_string()
                    || projection.market_id != paper.economic.market.market_id
                    || projection.outcome_id
                        != i64::from(u16::from(paper.economic.market.outcome_index))
                    || projection.side != expected_side
                {
                    return insufficient(format!(
                        "live wrapper identity differs from paper Prepared decision {source_trade_id}"
                    ));
                }
                let economic_core_hash = wrapper.economic.core_hash().map_err(|error| {
                    QualificationError::InsufficientEvidence(format!(
                        "live economic core hash failed for decision {source_trade_id}: {error}"
                    ))
                })?;
                let mut expected_live_economic = paper.economic.clone();
                if wrapper.economic.version
                    == pe_execution_core::economic::ECONOMIC_PREPARED_VERSION
                    && expected_live_economic.version
                        == pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION
                {
                    expected_live_economic.version =
                        pe_execution_core::economic::ECONOMIC_PREPARED_VERSION;
                }
                let expected_live_core_hash =
                    expected_live_economic.core_hash().map_err(|error| {
                        QualificationError::InsufficientEvidence(format!(
                            "expected live economic core hash failed for decision {source_trade_id}: {error}"
                        ))
                    })?;
                if wrapper.economic != expected_live_economic
                    || economic_core_hash != expected_live_core_hash
                    || (wrapper.economic.version
                        == pe_execution_core::economic::ECONOMIC_PREPARED_VERSION
                        && paper.economic.version
                            == pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION
                        && economic_core_hash == paper.economic_core_hash)
                {
                    return insufficient(format!(
                        "live wrapper economic core differs from paper Prepared decision {source_trade_id}"
                    ));
                }
                let live_wrapper_hash = blake3::hash(&serde_json::to_vec(wrapper.as_ref())?)
                    .to_hex()
                    .to_string();
                if live_wrapper_hash == paper.wrapper_hash {
                    return insufficient(format!(
                        "live and paper wrapper hashes collide for decision {source_trade_id}"
                    ));
                }
                wrapper_facts.push(QualificationLiveWrapperFact {
                    account_id: account_id.as_str().to_owned(),
                    journal_sequence: event.seq,
                    source_trade_id: source_trade_id.to_owned(),
                    economic_core_hash,
                    paper_wrapper_hash: paper.wrapper_hash.clone(),
                    live_wrapper_hash,
                });
            }
        }
    }

    Ok(VerifiedLiveEvidence {
        prefix_hash: Some(start.live_prefix.last_hash.clone()),
        journal_hash: Some(live_prefix.last_hash.clone()),
        wrapper_facts,
    })
}

fn verify_paper_wrapper_admission(
    account_id: &AccountId,
    events: &[pe_execution_core::LiveJournalEvent],
    prepared_event: &pe_execution_core::LiveJournalEvent,
    wrapper: &pe_execution_core::LiveOrderPreparedAudit,
) -> Result<(), QualificationError> {
    let key = &wrapper.identity.idempotency_key;
    let admissions = events
        .iter()
        .filter_map(|event| match &event.payload {
            pe_execution_core::LiveJournalPayload::AdmissionEvaluated(admission)
                if admission.identity.idempotency_key == *key =>
            {
                Some((event, admission.as_ref()))
            }
            _ => None,
        })
        .collect::<Vec<_>>();
    let (admission_event, admission) = match admissions.as_slice() {
        [] => {
            return insufficient(format!(
                "paper-mode live wrapper has no AdmissionEvaluated preimage for account {account_id} decision {key}"
            ));
        }
        [admission] => *admission,
        _ => {
            return insufficient(format!(
                "paper-mode live wrapper has multiple AdmissionEvaluated preimages for account {account_id} decision {key}"
            ));
        }
    };
    if admission_event.seq >= prepared_event.seq {
        return insufficient(format!(
            "paper-mode AdmissionEvaluated does not precede Prepared for account {account_id} decision {key}"
        ));
    }
    if admission.identity != wrapper.identity {
        return insufficient(format!(
            "paper-mode AdmissionEvaluated identity differs from Prepared for account {account_id} decision {key}"
        ));
    }
    if admission.frozen_binding != wrapper.frozen_binding {
        return insufficient(format!(
            "paper-mode AdmissionEvaluated frozen binding differs from Prepared for account {account_id} decision {key}"
        ));
    }
    if admission.economic != wrapper.economic {
        return insufficient(format!(
            "paper-mode AdmissionEvaluated economic inputs differ from Prepared for account {account_id} decision {key}"
        ));
    }
    if admission.verdict != LiveAdmissionVerdict::Approved {
        return insufficient(format!(
            "paper-mode AdmissionEvaluated verdict is not Approved for account {account_id} decision {key}"
        ));
    }

    let reproduced = classify_live_admission(LiveAdmissionClassificationInput {
        evaluated_at: admission_event.timestamp,
        requested_mode: admission.requested_mode,
        effective_mode: admission.effective_mode,
        frozen_binding: &admission.frozen_binding,
        current_binding: &admission.current_binding,
        identity: &wrapper.identity,
        condition_id: &wrapper.economic.market.condition_id,
        outcome_id: OutcomeId(u16::from(wrapper.economic.market.outcome_index)),
        token_id: &wrapper.economic.market.token_id,
        admission: &wrapper.economic.admission,
        ladder: &wrapper.economic.ladder,
        economic: &wrapper.economic,
        account: LiveAdmissionAccountEvidence::NotRead,
    });
    match reproduced {
        Err(LiveAdmissionNeedsAccountState) => {}
        Ok(verdict) => {
            return insufficient(format!(
                "paper-mode pre-account admission replay did not require account state for account {account_id} decision {key}: {verdict:?}"
            ));
        }
    }
    Ok(())
}

fn replay_live_prefix(
    live_journal: &Path,
    start_prefix: &TailBinding,
    sealed_prefix: &TailBinding,
) -> Result<Vec<pe_execution_core::LiveJournalEvent>, QualificationError> {
    let Some(sealed_sequence) = sealed_prefix.last_sequence else {
        return Ok(Vec::new());
    };
    let events = pe_execution_core::LiveJournal::replay_prefix(live_journal, sealed_sequence)
        .map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "live journal canonical replay failed: {error}"
            ))
        })?;
    let events = events
        .into_iter()
        .filter(|event| {
            start_prefix
                .last_sequence
                .is_none_or(|start_sequence| event.seq > start_sequence.0)
        })
        .collect::<Vec<_>>();
    if events
        .last()
        .map(|event| EventSeq(event.seq))
        .or(start_prefix.last_sequence)
        != Some(sealed_sequence)
    {
        return insufficient("live journal replay does not reach its sealed prefix");
    }
    Ok(events)
}

fn receipt_key(receipt: AppendReceipt) -> (u64, String) {
    (receipt.sequence.0, receipt.this_hash.to_hex().to_string())
}

fn find_seal(
    frames: &[Arc<ScannedPaperFrame>],
    requested_hash: blake3::Hash,
) -> Result<(usize, AppendReceipt, QualificationSealed), QualificationError> {
    frames
        .iter()
        .enumerate()
        .find_map(|(index, frame)| {
            if frame.receipt.this_hash != requested_hash {
                return None;
            }
            match &frame.frame {
                PaperLogFrame::Record(PaperLogRecord::QualificationSealed(seal)) => {
                    Some((index, frame.receipt, seal.as_ref().clone()))
                }
                _ => None,
            }
        })
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "requested seal hash does not identify QualificationSealed".to_owned(),
            )
        })
}

fn find_start(
    frames: &[Arc<ScannedPaperFrame>],
    seal_index: usize,
    seal: &QualificationSealed,
) -> Result<(usize, AppendReceipt, QualificationStarted), QualificationError> {
    frames[..seal_index]
        .iter()
        .enumerate()
        .find_map(|(index, frame)| {
            if frame.receipt != seal.start_receipt {
                return None;
            }
            match &frame.frame {
                PaperLogFrame::Record(PaperLogRecord::QualificationStarted(start)) => {
                    Some((index, frame.receipt, start.as_ref().clone()))
                }
                _ => None,
            }
        })
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "seal start receipt does not identify QualificationStarted".to_owned(),
            )
        })
}

fn verify_seal_boundary(
    frames: &[Arc<ScannedPaperFrame>],
    seal_index: usize,
    seal: &QualificationSealed,
) -> Result<usize, QualificationError> {
    let bound_sequence = seal.financial_prefix.last_sequence.ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "QualificationSealed has an empty financial prefix".to_owned(),
        )
    })?;
    let bound_hash = tail_hash(&seal.financial_prefix)?;
    let bound_index = frames
        .iter()
        .position(|frame| frame.receipt.sequence == bound_sequence)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "QualificationSealed financial prefix is absent from the paper log".to_owned(),
            )
        })?;
    let seal_frame = frames.get(seal_index).ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "QualificationSealed frame index is invalid".to_owned(),
        )
    })?;
    if bound_index.checked_add(1) != Some(seal_index)
        || frames[bound_index].receipt.this_hash != bound_hash
        || seal_frame.envelope.prev_hash != bound_hash
        || bound_sequence.0.checked_add(1) != Some(seal_frame.receipt.sequence.0)
    {
        return insufficient(
            "QualificationSealed does not immediately follow its exact financial prefix",
        );
    }
    let seal_received_unix = seal_frame.envelope.received_at.0.unix_timestamp();
    let start_received_unix = frames
        .iter()
        .find(|frame| frame.receipt == seal.start_receipt)
        .map(|frame| frame.envelope.received_at.0.unix_timestamp())
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "QualificationSealed Start receipt is absent".to_owned(),
            )
        })?;
    if seal.sealed_cutoff_unix < start_received_unix || seal.sealed_cutoff_unix > seal_received_unix
    {
        return insufficient("QualificationSealed cutoff is outside its causal envelope interval");
    }
    Ok(bound_index)
}

fn tail_hash(binding: &TailBinding) -> Result<blake3::Hash, QualificationError> {
    blake3::Hash::from_hex(&binding.last_hash).map_err(|error| {
        QualificationError::InsufficientEvidence(format!("invalid recorded tail hash: {error}"))
    })
}

fn verify_recorded_prefix(path: &Path, recorded: &TailBinding) -> Result<(), QualificationError> {
    verify_recorded_prefix_with_capture(path, recorded, |path| Scanner::verify(path))
}

fn verify_recorded_prefix_with_capture(
    path: &Path,
    recorded: &TailBinding,
    capture: impl FnOnce(&Path) -> Result<LogTailBinding, pe_event_log::LogError>,
) -> Result<(), QualificationError> {
    require_complete_source_prefix(path)?;
    let current = capture(path)?;
    require_complete_source_prefix(path)?;
    let expected = LogTailBinding {
        path: current.path,
        physical_tail: recorded.physical_tail,
        last_sequence: recorded.last_sequence,
        last_hash: tail_hash(recorded)?,
    };
    Scanner::verify_prefix(&expected)?;
    require_complete_source_prefix(path)?;
    Ok(())
}

fn verify_tail_extension(
    start: &TailBinding,
    sealed: &TailBinding,
    label: &str,
) -> Result<(), QualificationError> {
    tail_hash(start)?;
    tail_hash(sealed)?;
    let sequence_extends = match (start.last_sequence, sealed.last_sequence) {
        (None, _) => true,
        (Some(_), None) => false,
        (Some(start), Some(sealed)) => sealed >= start,
    };
    if sealed.physical_tail < start.physical_tail || !sequence_extends {
        return insufficient(format!(
            "QualificationSealed {label} prefix precedes its Start prefix"
        ));
    }
    if start.last_sequence == sealed.last_sequence && start != sealed {
        return insufficient(format!(
            "QualificationSealed {label} prefix changes its Start boundary"
        ));
    }
    Ok(())
}

fn verify_start_prefix(
    start_frame: &ScannedPaperFrame,
    start: &QualificationStarted,
) -> Result<(), QualificationError> {
    if !crate::paper_recovery::start_extends_prefix(start_frame, start) {
        return insufficient("QualificationStarted does not extend its paper prefix");
    }
    Ok(())
}

fn source_observations(
    path: &Path,
    prefix: &TailBinding,
) -> Result<BTreeMap<u64, SourceObservation>, QualificationError> {
    require_complete_source_prefix(path)?;
    let Some(last_sequence) = prefix.last_sequence else {
        return Ok(BTreeMap::new());
    };
    let mut observations = BTreeMap::new();
    for item in Reader::replay(path)? {
        let (sequence, envelope) = item?;
        if sequence > last_sequence {
            break;
        }
        let received_unix_ms = received_unix_ms(&envelope)?;
        let receipt = AppendReceipt {
            sequence,
            this_hash: envelope.this_hash,
        };
        observations.insert(
            sequence.0,
            source_observation_from_envelope(receipt, received_unix_ms, envelope),
        );
    }
    let expected_hash = tail_hash(prefix)?;
    if observations
        .get(&last_sequence.0)
        .is_none_or(|observation| observation.receipt.this_hash != expected_hash)
    {
        return insufficient("source observations do not reach the sealed sequence/hash prefix");
    }
    Ok(observations)
}

/// Source-selected rows plus every receipt-bearing history row inside the sealed prefix.
#[derive(Debug, Default)]
pub(crate) struct SelectedDecisionRows {
    pub rows: Vec<DecisionPendingRow>,
    pub in_prefix: Vec<(pe_core_types::SourceTradeId, String)>,
}

/// Select post-Start decisions by their earliest verified source observation and classify all
/// in-prefix rows for the transactional sealer. SQLite timestamps never determine membership.
#[cfg(test)]
pub(crate) fn decision_rows_for_source_prefix(
    state: &PaperStateDb,
    source_log_path: &Path,
    start_prefix: &TailBinding,
    sealed_prefix: &TailBinding,
) -> Result<SelectedDecisionRows, QualificationError> {
    let observations = source_observations(source_log_path, sealed_prefix)?;
    decision_rows_from_source_observations(state, start_prefix, sealed_prefix, &observations)
}

/// Select sealed decisions from the process-wide receipt index without retaining source payloads
/// while walking the source prefix (GitHub issue #574).
#[cfg(test)]
pub(crate) fn decision_rows_for_indexed_source_prefix(
    state: &PaperStateDb,
    index: &SourceReceiptIndex,
    candidate: &LogTailBinding,
    start_prefix: &TailBinding,
) -> Result<(SelectedDecisionRows, TailBinding), QualificationError> {
    let (sealed_prefix, selected) =
        indexed_source_prefix_selection(state, index, candidate, start_prefix)?;
    Ok((selected?, sealed_prefix))
}

/// The walked, verified source prefix and, separately, its decision selection, so an
/// insufficient-evidence seal can still close the prefix its walk verified (#588).
pub(crate) fn indexed_source_prefix_selection(
    state: &PaperStateDb,
    index: &SourceReceiptIndex,
    candidate: &LogTailBinding,
    start_prefix: &TailBinding,
) -> Result<
    (
        TailBinding,
        Result<SelectedDecisionRows, QualificationError>,
    ),
    QualificationError,
> {
    require_complete_source_prefix(&candidate.path)?;
    let candidate_sequence = candidate.last_sequence.unwrap_or(EventSeq(0));
    let mut source_universe = HashMap::new();
    let mut binding_commitments = Vec::new();
    let mut universe_error = None;
    let binding = Scanner::walk_prefix(candidate, &mut |_, envelope| {
        if universe_error.is_some() {
            return;
        }
        if let Err(error) = fold_source_trade_universe(
            &mut source_universe,
            &mut binding_commitments,
            candidate_sequence,
            envelope.into(),
        ) {
            universe_error = Some(error);
        }
    })?
    .ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "source observations do not reach the sealed sequence/hash prefix".to_owned(),
        )
    })?;
    let sealed_prefix = TailBinding::from(&binding);
    let universe = universe_error.map_or_else(|| Ok((source_universe, binding_commitments)), Err);
    let selected = decision_rows_from_sealed_source(
        state,
        start_prefix,
        &sealed_prefix,
        SealedSource::Index(index),
        universe,
    );
    Ok((sealed_prefix, selected))
}

fn decision_rows_from_source_observations(
    state: &PaperStateDb,
    start_prefix: &TailBinding,
    sealed_prefix: &TailBinding,
    observations: &BTreeMap<u64, SourceObservation>,
) -> Result<SelectedDecisionRows, QualificationError> {
    let source_universe = sealed_prefix.last_sequence.map_or_else(
        || Ok((HashMap::new(), Vec::new())),
        |sealed_sequence| source_trade_universe_with_commitments(sealed_sequence, observations),
    );
    decision_rows_from_sealed_source(
        state,
        start_prefix,
        sealed_prefix,
        SealedSource::Map(observations),
        source_universe,
    )
}

fn decision_rows_from_sealed_source(
    state: &PaperStateDb,
    start_prefix: &TailBinding,
    sealed_prefix: &TailBinding,
    source: SealedSource<'_>,
    source_universe: Result<
        (
            HashMap<pe_core_types::SourceTradeId, u64>,
            BindingCommitments,
        ),
        QualificationError,
    >,
) -> Result<SelectedDecisionRows, QualificationError> {
    let start_sequence = start_prefix.last_sequence;
    let Some(sealed_sequence) = sealed_prefix.last_sequence else {
        return Ok(SelectedDecisionRows::default());
    };
    let history = state.decision_pending_history()?;
    let (mut source_universe, binding_commitments) = source_universe?;
    let mut lookup = |receipt: AppendReceipt| {
        if receipt.sequence > sealed_sequence {
            return insufficient("binding receipt exceeds the sealed source prefix");
        }
        source
            .observation(receipt)
            .map(|observation| CompleteActivityPage {
                payload: observation.payload,
                observed_at: observation.observed_at,
                received_at: observation.received_at,
                source_id: observation.source_id,
                schema_version: observation.schema_version,
                parser_version: observation.parser_version,
                content_type: observation.content_type,
            })
    };
    // One observation binds one trade, whether its binding is exact or corrected; a restamp
    // pair proven by either read is one trade. A history identity may carry several differently
    // stamped observations, as the commit path's verifier accepts. A commitment with a corrected
    // binding is authenticated up front; an exact-only commitment only when it can change the
    // selection. A commitment without an authentic complete read counts for nothing.
    let mut verified = HashMap::new();
    let mut targets = HashMap::<_, (pe_core_types::SourceTradeId, Vec<AppendReceipt>)>::new();
    let mut aliases = HashMap::<_, HashSet<_>>::new();
    let mut exact = HashMap::<_, Vec<AppendReceipt>>::new();
    for (receipt, recorded) in &binding_commitments {
        let bindings = if recorded
            .iter()
            .any(|binding| binding.history_group_id != binding.stream_group_id)
        {
            match verified_commitment(&mut verified, *receipt, &mut lookup) {
                Some(commitment) => commitment.bindings.clone(),
                None => continue,
            }
        } else {
            recorded.clone()
        };
        for binding in bindings {
            match targets.get_mut(&binding.stream_group_id) {
                None => {
                    targets.insert(
                        binding.stream_group_id.clone(),
                        (binding.history_group_id.clone(), vec![*receipt]),
                    );
                }
                Some((previous, receipts)) if *previous == binding.history_group_id => {
                    receipts.push(*receipt);
                }
                Some((previous, receipts)) => {
                    // A conflict is decided on authentic evidence only: this binding and every
                    // recorded receipt of the earlier target.
                    let (previous, earlier) = (previous.clone(), receipts.clone());
                    if verified_commitment(&mut verified, *receipt, &mut lookup).is_none() {
                        continue;
                    }
                    let mut authentic = Vec::new();
                    for earlier in earlier {
                        if verified_commitment(&mut verified, earlier, &mut lookup).is_some() {
                            authentic.push(earlier);
                        }
                    }
                    if authentic.is_empty() {
                        targets.insert(
                            binding.stream_group_id.clone(),
                            (binding.history_group_id.clone(), vec![*receipt]),
                        );
                    } else {
                        let same_trade = authentic.iter().chain([receipt]).any(|receipt| {
                            verified
                                .get(&receipt.sequence)
                                .and_then(Option::as_ref)
                                .is_some_and(|commitment: &AuthenticatedBindings| {
                                    commitment.restamp_pairs.get(&previous)
                                        == Some(&binding.history_group_id)
                                        || commitment.restamp_pairs.get(&binding.history_group_id)
                                            == Some(&previous)
                                })
                        });
                        if !same_trade {
                            return insufficient(
                                "complete reads disagree about an observation binding target",
                            );
                        }
                    }
                }
            }
            if binding.history_group_id == binding.stream_group_id {
                exact
                    .entry(binding.history_group_id)
                    .or_default()
                    .push(*receipt);
            } else {
                aliases
                    .entry(binding.history_group_id)
                    .or_default()
                    .insert(binding.stream_group_id);
            }
        }
    }
    let terminal_rows = history
        .iter()
        .filter(|row| row.state == DecisionPendingState::Terminal)
        .map(|row| {
            (
                (row.source_trade_id.clone(), row.semantic_revision.clone()),
                row,
            )
        })
        .collect::<HashMap<_, _>>();
    // V5 stream aliases are evidence in the authenticated complete read. Map their earliest
    // receipts to the durable history identity before requiring group dispositions.
    let current_reads = if history.iter().any(|row| {
        DecisionContinuationV3::from_durable(row)
            .is_ok_and(|continuation| matches!(continuation.version(), 5..=7))
    }) {
        let reads = complete_activity_read_scopes(&history, sealed_sequence, source)?;
        for read in &reads {
            if !matches!(read.continuation.version(), 5..=7) {
                continue;
            }
            let receipt = read.continuation.read_commitment.ok_or_else(|| {
                QualificationError::InsufficientEvidence("binding commitment missing".to_owned())
            })?;
            let observation = source.observation(receipt)?;
            let commitment: crate::bucket_commit::ActivityReadCommitment =
                serde_json::from_slice(&observation.payload)?;
            // Every binding's target consistency was checked above, over all commitments.
            for binding in commitment.bindings.into_iter().flatten() {
                if binding.stream_group_id != binding.history_group_id
                    && let Some(sequence) = source_universe.remove(&binding.stream_group_id)
                {
                    source_universe
                        .entry(binding.history_group_id)
                        .and_modify(|first| *first = (*first).min(sequence))
                        .or_insert(sequence);
                }
            }
        }
        Some(reads)
    } else {
        None
    };
    let mut frame_required = Vec::new();
    let mut frame_ids = HashSet::new();
    for row in &history {
        // Preserve the complete-read selector's established validation order and errors.
        if !serde_json::from_str::<serde_json::Value>(&row.frozen_inputs_json)
            .is_ok_and(|wire| wire["source_authority"] == "activity_frame")
        {
            continue;
        }
        let continuation = DecisionContinuationV3::from_durable(row)
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
        if !continuation.is_activity_frame() {
            continue;
        }
        let receipts = continuation
            .authority_receipts()
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
        if receipts
            .iter()
            .any(|receipt| receipt.sequence > sealed_sequence)
        {
            continue;
        }
        continuation
            .verify_activity_frame(&mut lookup)
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
        frame_ids.insert(row.source_trade_id.clone());
        let proof: crate::frame_admission::FrameDecisionProof =
            serde_json::from_value(continuation.facts.decision_inputs.clone())?;
        // A synchronized pre-Start frame can be delivered and admitted after activation.
        // Admission owns decision selection; the original frame still owns its source facts.
        let admission = proof.admission_receipt;
        if start_sequence.is_none_or(|start| admission.sequence > start) {
            frame_required.push((
                admission.sequence.0,
                row.source_trade_id.clone(),
                row.semantic_revision.clone(),
            ));
        }
    }
    let mut pending_groups = Vec::new();
    for (source_trade_id, first_sequence) in &source_universe {
        if frame_ids.contains(source_trade_id) {
            continue;
        }
        if start_sequence.is_some_and(|start| *first_sequence <= start.0) {
            continue;
        }
        let group = match state.activity_group_state(source_trade_id)? {
            Some(group) => group,
            None => {
                // An absent history identity is accounted for only by its corrected bindings:
                // every differently stamped observation bound to it must be durable and disposed
                // without a decision, and no authentic exact observation of it may exist, since
                // that observation's own group is the absent one.
                let mut disposed = aliases.contains_key(source_trade_id);
                if disposed {
                    for receipt in exact.get(source_trade_id).into_iter().flatten() {
                        disposed &=
                            verified_commitment(&mut verified, *receipt, &mut lookup).is_none();
                    }
                }
                for stream_id in aliases.get(source_trade_id).into_iter().flatten() {
                    disposed &= state
                        .activity_group_state(stream_id)?
                        .is_some_and(|group| group.disposition != "decision_pending");
                }
                if disposed {
                    continue;
                }
                return insufficient(format!(
                    "source-log trade {source_trade_id} has no durable activity group"
                ));
            }
        };
        if group.disposition == "decision_pending" {
            let row =
                terminal_rows.get(&(source_trade_id.clone(), group.semantic_revision.clone()));
            let receipt_bearing = row
                .and_then(|row| DecisionContinuationV3::from_durable(row).ok())
                .is_some_and(|continuation| matches!(continuation.version(), 3..=7));
            if !receipt_bearing {
                return insufficient(format!(
                    "source-log trade {source_trade_id} has no reconstructable receipt-bearing decision"
                ));
            }
            pending_groups.push((source_trade_id, group.semantic_revision));
        }
    }
    let complete_reads = match current_reads {
        Some(reads) => reads,
        None => complete_activity_read_scopes(&history, sealed_sequence, source)?,
    };
    for (source_trade_id, revision) in pending_groups {
        if !complete_reads.iter().any(|read| {
            read.decisions.contains_key(source_trade_id)
                && read.aggregates.iter().any(|aggregate| {
                    aggregate.group_id.key() == source_trade_id
                        && aggregate.semantic_revision.as_str() == revision
                })
        }) {
            return insufficient(format!(
                "source-log trade {source_trade_id} has no reconstructable receipt-bearing decision"
            ));
        }
    }
    let mut required = decision_keys_from_source_observations(
        state,
        start_sequence,
        source,
        &source_universe,
        &complete_reads,
    )?;
    required.extend(frame_required);
    required.sort_by_key(|(sequence, id, _)| (*sequence, id.0.clone()));
    let required_by_trade = required
        .iter()
        .map(|(_, source_trade_id, semantic_revision)| {
            (source_trade_id.clone(), semantic_revision.clone())
        })
        .collect::<HashMap<_, _>>();
    let mut selected_by_trade = HashMap::new();
    let mut in_prefix = Vec::new();
    for row in history {
        let continuation = DecisionContinuationV3::from_durable(&row).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "decision source receipt link is invalid: {error}"
            ))
        })?;
        let receipts = continuation
            .authority_receipts()
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
        if receipts.is_empty()
            || receipts
                .iter()
                .any(|receipt| receipt.sequence > sealed_sequence)
        {
            continue;
        }
        for receipt in receipts {
            if source.receipt(receipt).is_err() {
                return insufficient(
                    "decision source receipt does not match the sealed source prefix",
                );
            }
        }
        in_prefix.push((row.source_trade_id.clone(), row.semantic_revision.clone()));
        let Some(required_revision) = required_by_trade.get(&row.source_trade_id) else {
            // Complete reads may straddle Start, and their continuations therefore retain
            // pre-Start page receipts. Membership is determined from this trade's first raw
            // observation, not from the oldest unrelated page in its complete read.
            continue;
        };
        if required_revision != &row.semantic_revision {
            return insufficient(format!(
                "decision_pending row {}/{} is additional to the parsed source prefix",
                row.source_trade_id, row.semantic_revision
            ));
        }
        if selected_by_trade
            .insert(row.source_trade_id.clone(), row)
            .is_some()
        {
            return insufficient("sealed decision evidence repeats a source trade identity");
        }
    }
    let rows = required
        .into_iter()
        .map(|(_, source_trade_id, semantic_revision)| {
            selected_by_trade.remove(&source_trade_id).ok_or_else(|| {
                QualificationError::InsufficientEvidence(format!(
                    "parsed source trade {source_trade_id}/{semantic_revision} has no decision_pending row"
                ))
            })
        })
        .collect::<Result<Vec<_>, _>>()?;
    Ok(SelectedDecisionRows { rows, in_prefix })
}

#[derive(Debug, Clone)]
struct CompleteActivityReadScope {
    continuation: DecisionContinuationV3,
    aggregates: Vec<pe_source_polymarket_public::ActivityAggregate>,
    bindings: VerifiedObservationBindings,
    decisions: HashMap<pe_core_types::SourceTradeId, Option<AppendReceipt>>,
}

fn complete_activity_read_scopes(
    rows: &[DecisionPendingRow],
    sealed_sequence: EventSeq,
    source: SealedSource<'_>,
) -> Result<Vec<CompleteActivityReadScope>, QualificationError> {
    let mut reads = Vec::<CompleteActivityReadScope>::new();
    for row in rows {
        let continuation = DecisionContinuationV3::from_durable(row).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "decision source receipt link is invalid: {error}"
            ))
        })?;
        continuation
            .validate_authority()
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
        if continuation.is_activity_frame() {
            continue;
        }
        if continuation.page_occurrences().is_empty() {
            continue;
        }
        let receipts = continuation
            .page_occurrences()
            .iter()
            .map(|page| page.receipt)
            .chain(continuation.observed_source_receipt)
            .chain(continuation.read_commitment)
            .collect::<Vec<_>>();
        if receipts
            .iter()
            .any(|receipt| receipt.sequence > sealed_sequence)
        {
            continue;
        }
        for receipt in receipts {
            if source.receipt(receipt).is_err() {
                return insufficient(
                    "decision source receipt does not match the sealed source prefix",
                );
            }
        }
        let invalid_read = |error| {
            QualificationError::InsufficientEvidence(format!(
                "source-log trade {} has no reconstructable receipt-bearing decision: {error}",
                row.source_trade_id
            ))
        };
        if let Some(existing) = reads
            .iter_mut()
            .find(|read| read.continuation.page_occurrences() == continuation.page_occurrences())
        {
            if !existing.continuation.same_complete_read(&continuation) {
                return insufficient(
                    "decision continuations disagree about one complete activity read",
                );
            }
            existing
                .bindings
                .verify_facts(&continuation.facts)
                .map_err(invalid_read)?;
            if existing
                .decisions
                .insert(
                    row.source_trade_id.clone(),
                    continuation.observed_source_receipt,
                )
                .is_some()
            {
                return insufficient("complete activity read repeats a decision identity");
            }
            continue;
        }
        if reads.iter().any(|read| {
            read.continuation.page_occurrences().iter().any(|existing| {
                continuation
                    .page_occurrences()
                    .iter()
                    .any(|candidate| candidate.receipt.sequence == existing.receipt.sequence)
            })
        }) {
            return insufficient("complete activity reads overlap source page receipts");
        }
        let mut lookup = |receipt| -> Result<_, QualificationError> {
            let observation = source.observation(receipt)?;
            Ok(CompleteActivityPage {
                payload: observation.payload,
                observed_at: observation.observed_at,
                received_at: observation.received_at,
                source_id: observation.source_id,
                schema_version: observation.schema_version,
                parser_version: observation.parser_version,
                content_type: observation.content_type,
            })
        };
        let (aggregates, bindings) = continuation
            .reconstruct_complete_activity_read_with_bindings(&mut lookup)
            .map_err(invalid_read)?;
        let observed_source_receipt = continuation.observed_source_receipt;
        reads.push(CompleteActivityReadScope {
            continuation,
            aggregates,
            bindings,
            decisions: HashMap::from([(row.source_trade_id.clone(), observed_source_receipt)]),
        });
    }
    reads.sort_by_key(|read| {
        read.continuation
            .page_occurrences()
            .last()
            .map_or(0, |page| page.receipt.sequence.0)
    });
    Ok(reads)
}

/// Source-only, fail-closed trade membership from every raw REST activity page in the prefix.
/// Event envelopes retain payloads and receipts but not request URLs or bounds, so exact page
/// grouping remains validated from V3 continuations after this projection-independent check.
#[cfg(test)]
fn source_trade_universe(
    sealed_sequence: EventSeq,
    observations: &BTreeMap<u64, SourceObservation>,
) -> Result<HashMap<pe_core_types::SourceTradeId, u64>, QualificationError> {
    source_trade_universe_with_commitments(sealed_sequence, observations).map(|(first, _)| first)
}

/// Commitments that record observation bindings, with their bindings as recorded.
type BindingCommitments = Vec<(AppendReceipt, Vec<crate::bucket_commit::ObservationBinding>)>;

/// Retain only selection evidence; a reconstructed wallet history dies after authentication.
struct AuthenticatedBindings {
    bindings: Vec<crate::bucket_commit::ObservationBinding>,
    restamp_pairs: HashMap<pe_core_types::SourceTradeId, pe_core_types::SourceTradeId>,
}

/// Authenticate one binding commitment once per selection; an inauthentic one yields `None`.
fn verified_commitment<'a, L, E>(
    verified: &'a mut HashMap<EventSeq, Option<AuthenticatedBindings>>,
    receipt: AppendReceipt,
    lookup: &mut L,
) -> Option<&'a AuthenticatedBindings>
where
    L: FnMut(AppendReceipt) -> Result<CompleteActivityPage, E>,
    E: std::fmt::Display,
{
    verified
        .entry(receipt.sequence)
        .or_insert_with(|| {
            crate::bucket_commit::verified_commitment_bindings_with_lookup(receipt, lookup)
                .ok()
                .map(|read| AuthenticatedBindings {
                    bindings: read.bindings,
                    restamp_pairs: read.restamp_pairs,
                })
        })
        .as_ref()
}

fn source_trade_universe_with_commitments(
    sealed_sequence: EventSeq,
    observations: &BTreeMap<u64, SourceObservation>,
) -> Result<
    (
        HashMap<pe_core_types::SourceTradeId, u64>,
        BindingCommitments,
    ),
    QualificationError,
> {
    let mut first = HashMap::new();
    let mut binding_commitments = Vec::new();
    for observation in observations.values() {
        fold_source_trade_universe(
            &mut first,
            &mut binding_commitments,
            sealed_sequence,
            observation.into(),
        )?;
    }
    Ok((first, binding_commitments))
}

/// One source frame as the universe fold sees it, borrowed from either a replayed
/// `SourceObservation` (offline map path) or a walked `EventEnvelope` (runtime path) (#574).
struct SourcePageRef<'a> {
    receipt: AppendReceipt,
    source_id: &'a str,
    schema_version: u32,
    parser_version: u32,
    content_type: &'a ContentType,
    observed_at: &'a SourceTimestamp,
    received_at: &'a ReceivedAt,
    payload: &'a [u8],
}

impl<'a> From<&'a SourceObservation> for SourcePageRef<'a> {
    fn from(observation: &'a SourceObservation) -> Self {
        Self {
            receipt: observation.receipt,
            source_id: &observation.source_id,
            schema_version: observation.schema_version,
            parser_version: observation.parser_version,
            content_type: &observation.content_type,
            observed_at: &observation.observed_at,
            received_at: &observation.received_at,
            payload: &observation.payload,
        }
    }
}

impl<'a> From<&'a pe_event_log::EventEnvelope> for SourcePageRef<'a> {
    fn from(envelope: &'a pe_event_log::EventEnvelope) -> Self {
        Self {
            receipt: AppendReceipt {
                sequence: envelope.seq,
                this_hash: envelope.this_hash,
            },
            source_id: &envelope.source_id.0,
            schema_version: envelope.schema_version,
            parser_version: envelope.parser_version,
            content_type: &envelope.content_type,
            observed_at: &envelope.observed_at,
            received_at: &envelope.received_at,
            payload: &envelope.payload,
        }
    }
}

/// A JSON object with neither an activity `type` key nor its `activity_type` alias: a
/// `/positions` row. A present key, even `null`, is an activity row the parser must judge.
fn is_untyped_object(raw: &str) -> bool {
    serde_json::from_str::<serde_json::Map<String, serde_json::Value>>(raw)
        .is_ok_and(|row| !row.contains_key("type") && !row.contains_key("activity_type"))
}

/// The raw rows of one recorded reconciliation page, read in the format its schema selects (a v2
/// envelope, pagination included, is validated), or `None` for a recorded positions page. The
/// position bracket's recording fetcher writes its `/positions` pages under the activity envelope
/// identity (position_seeder.rs `fetch`). Positions rows are objects without `type` and carry no
/// trade; any other row shape, including a page mixing typed and untyped rows, is returned for the
/// activity parser, which fails it closed.
fn activity_page_rows(
    schema_version: u32,
    payload: &[u8],
) -> Result<Option<Vec<&serde_json::value::RawValue>>, QualificationError> {
    let json_failed = |error: String| {
        QualificationError::InsufficientEvidence(format!(
            "activity observation JSON failed: {error}"
        ))
    };
    let raw_rows: Vec<&serde_json::value::RawValue> =
        if crate::bucket_commit::is_v2_activity_page(schema_version) {
            pe_source_polymarket_public::decode_v2_page(payload)
                .map_err(|error| json_failed(error.to_string()))?
                .data
        } else {
            serde_json::from_slice(payload).map_err(|error| json_failed(error.to_string()))?
        };
    let positions = !raw_rows.is_empty() && raw_rows.iter().all(|raw| is_untyped_object(raw.get()));
    Ok((!positions).then_some(raw_rows))
}

fn fold_source_trade_universe(
    first: &mut HashMap<pe_core_types::SourceTradeId, u64>,
    binding_commitments: &mut BindingCommitments,
    sealed_sequence: EventSeq,
    page: SourcePageRef<'_>,
) -> Result<(), QualificationError> {
    let SourcePageRef {
        receipt,
        source_id,
        schema_version,
        parser_version,
        content_type,
        observed_at,
        received_at,
        payload,
    } = page;
    let sequence = receipt.sequence;
    if sequence > sealed_sequence {
        return Ok(());
    }
    if source_id == crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID {
        // Every recorded binding is kept with its commitment; selection authenticates the
        // commitments whose bindings can change its result.
        if payload
            .windows(b"\"stream_group_id\"".len())
            .any(|bytes| bytes == b"\"stream_group_id\"")
            && let Ok(commitment) =
                serde_json::from_slice::<crate::bucket_commit::ActivityReadCommitment>(payload)
            && let Some(bindings) = commitment.bindings
            && !bindings.is_empty()
        {
            binding_commitments.push((receipt, bindings));
        }
        return Ok(());
    }
    if source_id != crate::trade_poller::ACTIVITY_POLL_SOURCE_ID {
        return Ok(());
    }
    let (_, acceptance) = crate::bucket_commit::activity_page_generation(
        source_id,
        schema_version,
        parser_version,
        content_type,
    )
    .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    // A recorded positions page adds nothing to the universe.
    let Some(raw_rows) = activity_page_rows(schema_version, payload)? else {
        return Ok(());
    };
    let context = ActivityParseContext {
        source_id: SourceId(source_id.to_owned()),
        observed_at: observed_at.clone(),
        received_at: received_at.clone(),
        transport: ActivityTransport::Replay,
    };
    for raw in raw_rows {
        let parsed = pe_source_polymarket_public::parse_activity_row_with_acceptance(
            raw.get().as_bytes(),
            None,
            &context,
            acceptance,
        )
        .map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "activity observation parse failed: {error}"
            ))
        })?;
        let pe_source_polymarket_public::ParsedActivityRow::Row(row) = parsed else {
            continue;
        };
        let group_id = row.group_id().map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "activity observation identity failed: {error}"
            ))
        })?;
        if group_id.components().activity_type == ActivityType::Trade {
            first
                .entry(group_id.key().clone())
                .and_modify(|first_sequence: &mut u64| {
                    *first_sequence = (*first_sequence).min(sequence.0);
                })
                .or_insert(sequence.0);
        }
    }
    Ok(())
}

/// Reconstruct each immutable fixed-end activity read before deriving composite decision keys.
/// Page occurrences retain multiplicity, saturated parent segments contribute no production rows,
/// and a group's earliest raw receipt decides whether its production aggregate predates Start.
fn decision_keys_from_source_observations(
    state: &PaperStateDb,
    start_sequence: Option<EventSeq>,
    source: SealedSource<'_>,
    source_universe: &HashMap<pe_core_types::SourceTradeId, u64>,
    complete_reads: &[CompleteActivityReadScope],
) -> Result<Vec<(u64, pe_core_types::SourceTradeId, String)>, QualificationError> {
    // `complete_activity_read_scopes` already excluded every read with a receipt beyond the
    // sealed prefix (pages, websocket, commitment); no further prefix filter applies here.
    let candidates = complete_reads
        .iter()
        .flat_map(|read| read.decisions.keys().cloned())
        .collect::<HashSet<_>>();
    let mut first_observations = source_universe.clone();
    for read in complete_reads {
        for (source_trade_id, receipt) in &read.decisions {
            let Some(receipt) = *receipt else {
                continue;
            };
            if !matches!(read.continuation.version(), 5..=7) {
                let observation = source.observation(receipt)?;
                let activity =
                    parse_activity_trade_observation(&observation.payload).map_err(|_| {
                        QualificationError::InsufficientEvidence(format!(
                            "decision websocket observation {} is invalid",
                            receipt.sequence.0
                        ))
                    })?;
                if observation.source_id != crate::activity_ingest::ACTIVITY_WS_SOURCE_ID
                    || observation.schema_version
                        != pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION
                    || observation.parser_version
                        != pe_source_polymarket_public::ACTIVITY_PARSER_VERSION
                    || activity.wallet != read.continuation.facts.wallet
                    || activity.group_id.key() != source_trade_id
                {
                    return insufficient(
                        "decision websocket observation has the wrong source contract",
                    );
                }
            } else {
                read.continuation
                    .verify_stream_binding(source_trade_id, receipt, &mut |receipt| {
                        let observation = source.observation(receipt)?;
                        Ok::<_, QualificationError>(CompleteActivityPage {
                            payload: observation.payload,
                            observed_at: observation.observed_at,
                            received_at: observation.received_at,
                            source_id: observation.source_id,
                            schema_version: observation.schema_version,
                            parser_version: observation.parser_version,
                            content_type: observation.content_type,
                        })
                    })
                    .map_err(|error| {
                        QualificationError::InsufficientEvidence(format!(
                            "decision websocket observation has the wrong source contract: {error}"
                        ))
                    })?;
            }
            first_observations
                .entry(source_trade_id.clone())
                .and_modify(|sequence| *sequence = (*sequence).min(receipt.sequence.0))
                .or_insert(receipt.sequence.0);
        }
    }

    let mut revisions = HashMap::<pe_core_types::SourceTradeId, String>::new();
    for read in complete_reads {
        for id in read.decisions.keys() {
            let Some(aggregate) = read
                .aggregates
                .iter()
                .find(|aggregate| aggregate.group_id.key() == id)
            else {
                return insufficient(format!(
                    "decision source trade {id} is absent from its complete activity read"
                ));
            };
            let revision = aggregate.semantic_revision.as_str();
            if let Some(previous) = revisions.insert(id.clone(), revision.to_owned())
                && previous != revision
            {
                return insufficient(format!(
                    "source trade {id} has conflicting decision revisions"
                ));
            }
        }
    }
    let mut observed = HashMap::<pe_core_types::SourceTradeId, String>::new();
    for read in complete_reads {
        for aggregate in &read.aggregates {
            let id = aggregate.group_id.key();
            if aggregate.group_id.components().activity_type != ActivityType::Trade
                || !candidates.contains(id)
            {
                continue;
            }
            let revision = aggregate.semantic_revision.as_str();
            match observed.entry(id.clone()) {
                std::collections::hash_map::Entry::Vacant(entry) => {
                    entry.insert(revision.to_owned());
                }
                std::collections::hash_map::Entry::Occupied(entry) if entry.get() != revision => {
                    let decided = revisions.get(id);
                    for other in [entry.get().as_str(), revision] {
                        if decided.is_none_or(|decided| decided != other)
                            && !state.activity_revision_retained_without_fence(id, other)?
                        {
                            return insufficient(format!(
                                "source trade {id} has multiple semantic revisions in the sealed prefix"
                            ));
                        }
                    }
                }
                std::collections::hash_map::Entry::Occupied(_) => {}
            }
        }
    }
    for source_trade_id in &candidates {
        if !revisions.contains_key(source_trade_id) {
            return insufficient(format!(
                "decision source trade {source_trade_id} is absent from its complete activity read"
            ));
        }
    }
    let mut ordered = revisions
        .into_iter()
        .filter_map(|(source_trade_id, semantic_revision)| {
            let receipt_sequence = first_observations.get(&source_trade_id).copied()?;
            (start_sequence.is_none_or(|start| receipt_sequence > start.0)).then_some((
                receipt_sequence,
                source_trade_id,
                semantic_revision,
            ))
        })
        .collect::<Vec<_>>();
    ordered
        .sort_by(|left, right| (left.0, &left.1.0, &left.2).cmp(&(right.0, &right.1.0, &right.2)));
    Ok(ordered)
}

fn verify_initial_membership(start: &QualificationStarted) -> Result<(), QualificationError> {
    if start.financial_semantic_version != FINANCIAL_SEMANTIC_VERSION {
        return insufficient(format!(
            "QualificationStarted financial semantic version {} differs from verifier version {FINANCIAL_SEMANTIC_VERSION}",
            start.financial_semantic_version
        ));
    }
    MembershipProofBinding::decode_and_verify(&start.membership_proofs_hash, &start.membership)
        .map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "QualificationStarted immutable membership proof is invalid: {error}"
            ))
        })?;
    Ok(())
}

fn verify_decision_configurations(
    decisions: &[crate::decision_replay::ReplayedDecision],
    start: &QualificationStarted,
) -> Result<(), QualificationError> {
    for decision in decisions {
        if decision.continuation.facts.applied_configuration_hash != start.hot_config_hash
            || decision.post_boundary.financial_semantic_version != start.financial_semantic_version
        {
            return insufficient(format!(
                "decision {} configuration or financial semantics differ from QualificationStarted",
                decision.continuation.facts.source_trade_id
            ));
        }
    }
    Ok(())
}

struct MembershipEvidenceContext<'a> {
    source: &'a PublishedMembershipSource,
    current_membership: &'a HashSet<pe_core_types::WalletAddress>,
}

fn verify_membership_change_evidence(
    reason: MembershipReason,
    removed: &[pe_core_types::WalletAddress],
    added: &[pe_core_types::WalletAddress],
    capacity: usize,
    ranking_batch_id: Option<i64>,
    evidence: &serde_json::Value,
    context: &MembershipEvidenceContext<'_>,
) -> Result<Vec<pe_trader_index::WatchlistEntry>, QualificationError> {
    let MembershipEvidenceContext {
        source,
        current_membership,
    } = context;
    let evidence: SealedMembershipEvidence =
        serde_json::from_value(evidence.clone()).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "MembershipChanged evidence schema is invalid: {error}"
            ))
        })?;
    let replacements = match (&evidence, reason) {
        (
            SealedMembershipEvidence::FullRerank {
                ranking_receipt,
                admission_receipts,
            },
            MembershipReason::FullRerank,
        ) => {
            let Some(ranking_batch_id) = ranking_batch_id else {
                return insufficient("ranking membership change lacks a ranking batch identity");
            };
            let artifact: RankingMembershipArtifact =
                membership_artifact(source, *ranking_receipt, RANKING_MEMBERSHIP_SOURCE_ID)?;
            if artifact.batch_id != Some(ranking_batch_id) {
                return insufficient(
                    "MembershipChanged ranking receipt names a different published batch",
                );
            }
            verify_ranked_change(
                current_membership,
                removed,
                added,
                capacity,
                &artifact.entries,
            )?;
            verify_admission_receipts(added, admission_receipts, source)?;
            artifact.entries
        }
        (
            SealedMembershipEvidence::KnockoutBackfill {
                evictions,
                ranking_receipt,
                admission_receipts,
            },
            MembershipReason::KnockoutInactivity
            | MembershipReason::KnockoutInactivityHardCap
            | MembershipReason::KnockoutUnderperformance,
        ) => {
            let mut proved = HashSet::new();
            for eviction in evictions {
                if !removed.contains(&eviction.wallet) || !proved.insert(eviction.wallet) {
                    return insufficient(
                        "MembershipChanged knockout evidence does not prove its removed wallets",
                    );
                }
                let artifact: KnockoutCausalArtifact = membership_artifact(
                    source,
                    eviction.causal_receipt,
                    KNOCKOUT_CAUSAL_SOURCE_ID,
                )?;
                if artifact.wallet != eviction.wallet {
                    return insufficient(
                        "MembershipChanged knockout receipt names a different wallet",
                    );
                }
                let fills = artifact
                    .fills
                    .iter()
                    .map(crate::paper_recovery::KnockoutFillArtifact::to_row)
                    .collect::<Vec<_>>();
                let settlements = artifact
                    .settlements
                    .iter()
                    .map(crate::paper_recovery::KnockoutSettlementArtifact::to_row)
                    .collect::<Result<Vec<_>, _>>()
                    .map_err(|error| {
                        QualificationError::InsufficientEvidence(format!(
                            "MembershipChanged knockout settlement encoding is invalid: {error}"
                        ))
                    })?;
                verify_knockout_causal_inputs(eviction.wallet, &fills, &settlements)?;
                let resolutions = replay_membership_resolutions(&settlements)?;
                let stats = crate::demotion_stat::wallet_edge_stats(
                    &fills,
                    &resolutions,
                    artifact.demotion_cb_alpha,
                    artifact.evaluated_at_unix,
                    artifact.demotion_pnl_window_secs,
                );
                let config = MaintenanceConfig {
                    interval_secs: 0,
                    inactivity_threshold_secs: artifact.inactivity_threshold_secs,
                    inactivity_hard_cap_secs: artifact.inactivity_hard_cap_secs,
                    demotion_min_trades: artifact.demotion_min_trades,
                    demotion_cb_alpha: artifact.demotion_cb_alpha,
                    demotion_pnl_window_secs: artifact.demotion_pnl_window_secs,
                    membership_mode: MembershipMode::Knockout,
                };
                let rederived = knockout_decision(
                    artifact.last_trade_unix,
                    stats.get(&eviction.wallet.to_string()),
                    &config,
                    artifact.evaluated_at_unix,
                )
                .map(MembershipReason::from);
                if rederived != Some(eviction.reason) {
                    return insufficient(
                        "MembershipChanged knockout semantic owner rejects its causal inputs",
                    );
                }
            }
            if proved.len() != removed.len() {
                return insufficient(
                    "MembershipChanged knockout evidence omits a removed wallet statistic",
                );
            }
            if !evictions.is_empty() && knockout_record_reason(evictions) != Some(reason) {
                return insufficient(
                    "MembershipChanged knockout reason differs from its proved evictions",
                );
            }
            let candidates = match ranking_receipt {
                Some(receipt) => {
                    let artifact: RankingMembershipArtifact =
                        membership_artifact(source, *receipt, RANKING_MEMBERSHIP_SOURCE_ID)?;
                    if artifact.batch_id != ranking_batch_id {
                        return insufficient(
                            "MembershipChanged knockout ranking receipt names a different batch",
                        );
                    }
                    artifact.entries
                }
                None => Vec::new(),
            };
            let removed_set = removed.iter().copied().collect::<HashSet<_>>();
            let expected =
                planned_admission_wallets(current_membership, &removed_set, &candidates, capacity)
                    .into_iter()
                    .collect::<HashSet<_>>();
            if expected != added.iter().copied().collect() {
                return insufficient(
                    "MembershipChanged knockout candidate receipt disagrees with its additions",
                );
            }
            verify_admission_receipts(added, admission_receipts, source)?;
            candidates
        }
        (
            SealedMembershipEvidence::CapacityChange {
                generation,
                config_receipt,
                admission_receipts,
            },
            MembershipReason::CapacityChange,
        ) => {
            let artifact: CapacityMembershipArtifact =
                membership_artifact(source, *config_receipt, CAPACITY_CONFIG_SOURCE_ID)?;
            if *generation == 0
                || artifact.generation != *generation
                || usize::try_from(artifact.target) != Ok(capacity)
            {
                return insufficient(
                    "MembershipChanged capacity receipt differs from generation or target",
                );
            }
            if ranking_batch_id.is_some() {
                return insufficient(
                    "MembershipChanged capacity change unexpectedly names a batch",
                );
            }
            verify_ranked_change(
                current_membership,
                removed,
                added,
                capacity,
                &artifact.published_entries,
            )?;
            verify_admission_receipts(added, admission_receipts, source)?;
            artifact.published_entries
        }
        _ => return insufficient("MembershipChanged evidence kind does not match its reason"),
    };
    Ok(replacements)
}

fn membership_artifact<T: serde::de::DeserializeOwned>(
    source: &PublishedMembershipSource,
    receipt: AppendReceipt,
    expected_source_id: &str,
) -> Result<T, QualificationError> {
    let observation = source
        .get(receipt.sequence.0)?
        .filter(|observation| observation.receipt == receipt)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "MembershipChanged artifact receipt is absent from the sealed source prefix"
                    .to_owned(),
            )
        })?;
    if observation.source_id != expected_source_id
        || observation.schema_version != MEMBERSHIP_ARTIFACT_SCHEMA_VERSION
        || observation.parser_version != MEMBERSHIP_ARTIFACT_PARSER_VERSION
        || observation.content_type != ContentType::Json
    {
        return insufficient("MembershipChanged artifact receipt has the wrong envelope identity");
    }
    decode_membership_artifact(&observation.payload)
}

fn decode_membership_artifact<T: serde::de::DeserializeOwned>(
    payload: &[u8],
) -> Result<T, QualificationError> {
    serde_json::from_slice(payload).map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "MembershipChanged artifact payload is invalid: {error}"
        ))
    })
}

/// Offline audit decoding (docs/29 AC-B): decode one membership payload exactly as this verifier
/// does and return its canonical JSON. `kind` is `membership_changed` for a paper record, whose
/// sealed evidence is decoded too, or a membership artifact source ID; an admission artifact's
/// proof manifest is verified for its wallet. Receipt presence and identity, and the checks that
/// need replayed membership, stay with the caller.
pub fn canonical_membership_json(
    kind: &str,
    payload: &[u8],
) -> Result<serde_json::Value, QualificationError> {
    Ok(match kind {
        "membership_changed" => {
            let PaperLogRecord::MembershipChanged {
                reason,
                removed,
                added,
                capacity,
                ranking_batch_id,
                evidence,
            } = serde_json::from_slice(payload).map_err(|error| {
                QualificationError::InsufficientEvidence(format!(
                    "MembershipChanged record is invalid: {error}"
                ))
            })?
            else {
                return insufficient("paper record is not MembershipChanged");
            };
            let evidence: SealedMembershipEvidence =
                serde_json::from_value(evidence).map_err(|error| {
                    QualificationError::InsufficientEvidence(format!(
                        "MembershipChanged evidence schema is invalid: {error}"
                    ))
                })?;
            serde_json::to_value(PaperLogRecord::MembershipChanged {
                reason,
                removed,
                added,
                capacity,
                ranking_batch_id,
                evidence: serde_json::to_value(evidence)?,
            })?
        }
        RANKING_MEMBERSHIP_SOURCE_ID => serde_json::to_value(decode_membership_artifact::<
            RankingMembershipArtifact,
        >(payload)?)?,
        CAPACITY_CONFIG_SOURCE_ID => serde_json::to_value(decode_membership_artifact::<
            CapacityMembershipArtifact,
        >(payload)?)?,
        MEMBERSHIP_ADMISSION_SOURCE_ID => {
            let artifact: MembershipAdmissionArtifact = decode_membership_artifact(payload)?;
            artifact.proof.verify(&[artifact.wallet]).map_err(|error| {
                QualificationError::InsufficientEvidence(format!(
                    "MembershipChanged admission proof is invalid: {error}"
                ))
            })?;
            serde_json::to_value(artifact)?
        }
        KNOCKOUT_CAUSAL_SOURCE_ID => serde_json::to_value(decode_membership_artifact::<
            KnockoutCausalArtifact,
        >(payload)?)?,
        other => return insufficient(format!("unknown membership payload kind {other}")),
    })
}

/// Offline inspection (docs/29): classify one captured reconciliation page envelope with the production
/// parser, in the format its recorded schema selects, and name the rows held as non-executable anomalies
/// (#822). Full source-log chain verification stays with the caller.
pub fn classify_activity_page_json(
    payload: &[u8],
) -> Result<serde_json::Value, QualificationError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct CapturedPage {
        source: EventEnvelope,
        wallet: pe_core_types::WalletAddress,
    }
    let captured: CapturedPage = serde_json::from_slice(payload)?;
    let source = captured.source;
    if blake3::hash(&source.payload) != source.raw_payload_hash {
        return insufficient("activity page raw payload hash differs");
    }
    let (_, acceptance) = crate::bucket_commit::activity_page_generation(
        &source.source_id.0,
        source.schema_version,
        source.parser_version,
        &source.content_type,
    )
    .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    // A recorded positions page holds no trade and so no anomaly row; its envelope is still
    // validated, as the source universe reads it.
    if activity_page_rows(source.schema_version, &source.payload)?.is_none() {
        return Ok(serde_json::json!({"anomaly_rows": []}));
    }
    let window = crate::bucket_commit::parse_recorded_activity_page(
        source.schema_version,
        &source.payload,
        captured.wallet,
        &ActivityParseContext {
            source_id: source.source_id.clone(),
            observed_at: source.observed_at.clone(),
            received_at: source.received_at.clone(),
            transport: ActivityTransport::Replay,
        },
        acceptance,
    )
    .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    Ok(serde_json::json!({
        "anomaly_rows": window.anomalies.iter().map(|anomaly| anomaly.row_index).collect::<Vec<_>>(),
    }))
}

/// Offline inspection (docs/29): authenticate one frozen identity against its captured Gamma
/// envelope through the shared verifier. Full source-log chain verification stays with the caller.
pub fn verify_frame_identity_json(payload: &[u8]) -> Result<serde_json::Value, QualificationError> {
    #[derive(Deserialize)]
    #[serde(deny_unknown_fields)]
    struct CapturedIdentity {
        identity: crate::frame_admission::FrameIdentityProof,
        source: EventEnvelope,
    }
    let captured: CapturedIdentity = serde_json::from_slice(payload)?;
    let identity = captured.identity;
    let source = captured.source;
    if source.seq != identity.receipt.sequence
        || source.this_hash != identity.receipt.this_hash
        || source.seq.0 != identity.provenance.source_log_sequence
        || blake3::hash(&source.payload) != source.raw_payload_hash
    {
        return insufficient("frame identity receipt or raw payload hash differs");
    }
    let verified =
        crate::bucket_commit::verify_binding_identity(&source.into(), &identity.provenance)
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    Ok(serde_json::json!({
        "condition_id": verified.condition_id,
        "outcome": verified.outcome,
        "evidence_hash": verified.evidence_hash,
    }))
}

fn verify_ranked_change(
    current: &HashSet<pe_core_types::WalletAddress>,
    removed: &[pe_core_types::WalletAddress],
    added: &[pe_core_types::WalletAddress],
    capacity: usize,
    entries: &[pe_trader_index::WatchlistEntry],
) -> Result<(), QualificationError> {
    let entry_wallets = entries
        .iter()
        .map(|entry| entry.wallet)
        .collect::<HashSet<_>>();
    if entry_wallets.len() != entries.len() || entries.len() > capacity {
        return insufficient("MembershipChanged ranked artifact is duplicate or over-capacity");
    }
    let current_ordered: Vec<pe_core_types::WalletAddress> = current.iter().copied().collect();
    let (expected_removed, expected_added) =
        ranked_membership_change_wallets(&current_ordered, entries, capacity);
    let expected_removed: HashSet<pe_core_types::WalletAddress> =
        expected_removed.into_iter().collect();
    let expected_added: HashSet<pe_core_types::WalletAddress> =
        expected_added.into_iter().collect();
    if expected_removed != removed.iter().copied().collect::<HashSet<_>>()
        || expected_added != added.iter().copied().collect::<HashSet<_>>()
    {
        return insufficient(
            "MembershipChanged ranked artifact disagrees with its exact wallet mutation",
        );
    }
    Ok(())
}

fn verify_admission_receipts(
    added: &[pe_core_types::WalletAddress],
    receipts: &[MembershipAdmissionReceipt],
    source: &PublishedMembershipSource,
) -> Result<(), QualificationError> {
    let mut proved = HashSet::new();
    for proof_receipt in receipts {
        if !added.contains(&proof_receipt.wallet) || !proved.insert(proof_receipt.wallet) {
            return insufficient(
                "MembershipChanged admission receipts repeat or name an unadded wallet",
            );
        }
        let artifact: MembershipAdmissionArtifact = membership_artifact(
            source,
            proof_receipt.receipt,
            MEMBERSHIP_ADMISSION_SOURCE_ID,
        )?;
        if artifact.wallet != proof_receipt.wallet {
            return insufficient("MembershipChanged admission receipt names a different wallet");
        }
        artifact
            .proof
            .verify(&[proof_receipt.wallet])
            .map_err(|error| {
                QualificationError::InsufficientEvidence(format!(
                    "MembershipChanged admission proof is invalid: {error}"
                ))
            })?;
    }
    if proved != added.iter().copied().collect() {
        return insufficient("MembershipChanged omits an added wallet admission receipt");
    }
    Ok(())
}

fn replay_membership_resolutions(
    settlements: &[SettledMarketRow],
) -> Result<ResolutionStore, QualificationError> {
    let state = std::sync::Arc::new(PaperStateDb::open(Path::new(":memory:"))?);
    for settlement in settlements {
        state.record_settled_market(
            &settlement.market_id,
            &settlement.outcome_prices_json,
            settlement.credit_applied,
            settlement.settled_at_unix,
        )?;
    }
    ResolutionStore::load(state).map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "MembershipChanged settlement replay failed: {error}"
        ))
    })
}

fn knockout_record_reason(
    evidence: &[crate::paper_recovery::SealedKnockoutEvidence],
) -> Option<MembershipReason> {
    evidence
        .iter()
        .map(|eviction| eviction.reason)
        .find(|reason| *reason == MembershipReason::KnockoutUnderperformance)
        .or_else(|| {
            evidence
                .iter()
                .map(|eviction| eviction.reason)
                .find(|reason| *reason == MembershipReason::KnockoutInactivityHardCap)
        })
        .or_else(|| evidence.first().map(|eviction| eviction.reason))
}

#[derive(Clone, Copy)]
enum MembershipSourceBoundary {
    CompleteIndex,
    SealedPrefix(Option<EventSeq>),
}

/// Immutable source-log view shared by every membership record during one boot replay (#572).
pub(crate) struct PublishedMembershipSource {
    index: SourceReceiptIndex,
    boundary: MembershipSourceBoundary,
}

impl PublishedMembershipSource {
    pub(crate) fn from_index(index: SourceReceiptIndex) -> Self {
        Self {
            index,
            boundary: MembershipSourceBoundary::CompleteIndex,
        }
    }

    pub(crate) fn get(
        &self,
        sequence: u64,
    ) -> Result<Option<SourceObservation>, QualificationError> {
        match self.boundary {
            MembershipSourceBoundary::SealedPrefix(None) => return Ok(None),
            MembershipSourceBoundary::SealedPrefix(Some(last_sequence))
                if sequence > last_sequence.0 =>
            {
                return Ok(None);
            }
            MembershipSourceBoundary::CompleteIndex
            | MembershipSourceBoundary::SealedPrefix(Some(_)) => {}
        }
        let Some((receipt, received_unix_ms)) =
            self.index.receipt_at(EventSeq(sequence)).map_err(|error| {
                QualificationError::InsufficientEvidence(format!(
                    "MembershipChanged source receipt lookup failed: {error}"
                ))
            })?
        else {
            return Ok(None);
        };
        let envelope = self.index.source_envelope(receipt).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "MembershipChanged source receipt could not be read: {error}"
            ))
        })?;
        Ok(Some(source_observation_from_envelope(
            receipt,
            received_unix_ms,
            envelope,
        )))
    }

    pub(crate) fn scan(source_log: &Path) -> Result<Self, QualificationError> {
        let index = SourceReceiptIndex::replay(source_log).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "MembershipChanged source index replay failed: {error}"
            ))
        })?;
        Ok(Self::from_index(index))
    }

    fn scan_prefix(source_log: &Path, prefix: &TailBinding) -> Result<Self, QualificationError> {
        Self::scan(source_log)?.through_prefix(prefix)
    }

    fn through_prefix(mut self, prefix: &TailBinding) -> Result<Self, QualificationError> {
        if let Some(last_sequence) = prefix.last_sequence {
            let expected_hash = tail_hash(prefix)?;
            if self
                .index
                .receipt_at(last_sequence)
                .map_err(|error| {
                    QualificationError::InsufficientEvidence(format!(
                        "MembershipChanged source receipt lookup failed: {error}"
                    ))
                })?
                .is_none_or(|(receipt, _)| receipt.this_hash != expected_hash)
            {
                return insufficient(
                    "source observations do not reach the sealed sequence/hash prefix",
                );
            }
        }
        self.boundary = MembershipSourceBoundary::SealedPrefix(prefix.last_sequence);
        Ok(self)
    }
}

/// Verify one synchronized production membership record against one immutable, verified
/// source-log view and return the exact replacement vector retained by its receipt-bound artifact.
pub(crate) fn replay_published_membership_change(
    record: &PaperLogRecord,
    source: &PublishedMembershipSource,
    current_membership: &HashSet<pe_core_types::WalletAddress>,
) -> Result<Vec<pe_trader_index::WatchlistEntry>, QualificationError> {
    let PaperLogRecord::MembershipChanged {
        reason,
        removed,
        added,
        capacity,
        ranking_batch_id,
        evidence,
        ..
    } = record
    else {
        return insufficient("published record is not MembershipChanged");
    };
    verify_membership_change_evidence(
        *reason,
        removed,
        added,
        *capacity,
        *ranking_batch_id,
        evidence,
        &MembershipEvidenceContext {
            source,
            current_membership,
        },
    )
}

#[cfg(test)]
pub(crate) fn verify_published_membership_change(
    record: &PaperLogRecord,
    source_log: &Path,
    current_membership: &HashSet<pe_core_types::WalletAddress>,
) -> Result<(), QualificationError> {
    let source = PublishedMembershipSource::scan(source_log)?;
    replay_published_membership_change(record, &source, current_membership).map(drop)
}

fn verify_knockout_causal_inputs(
    wallet: pe_core_types::WalletAddress,
    fills: &[FillRow],
    settlements: &[SettledMarketRow],
) -> Result<(), QualificationError> {
    let wallet_hex = wallet.to_string();
    let mut fill_keys = HashSet::new();
    let mut settlement_markets = HashSet::new();
    for settlement in settlements {
        if !settlement_markets.insert(settlement.market_id.clone()) {
            return insufficient("MembershipChanged knockout settlements repeat a market");
        }
    }
    for fill in fills {
        if !fill_keys.insert(fill.idempotency_key.clone())
            || crate::paper_api::ParsedKey::from_key(&fill.idempotency_key)
                .leader
                .as_deref()
                != Some(&wallet_hex)
            || !settlement_markets.contains(&fill.market_id)
        {
            return insufficient(
                "MembershipChanged knockout causal fills are duplicated, foreign, or unsettled",
            );
        }
    }
    if settlements.iter().any(|settlement| {
        !fills
            .iter()
            .any(|fill| fill.market_id == settlement.market_id)
    }) {
        return insufficient("MembershipChanged knockout includes an unused settlement");
    }
    Ok(())
}

/// Require one production aggregate and its selected transport to reproduce every immutable
/// activity fact frozen at the decision boundary.
pub(crate) fn verify_decision_continuation_facts(
    aggregate: &pe_source_polymarket_public::ActivityAggregate,
    frozen: &DecisionContinuationFacts,
    correction: Option<&IdentityCorrection>,
) -> Result<(), QualificationError> {
    let components = aggregate.group_id.components();
    let raw_identity = components
        .condition_id
        .as_ref()
        .zip(components.outcome)
        .map(|(condition, outcome)| {
            MarketOutcomeId::new(MarketId(VenueMarketId(condition.0.clone())), outcome)
        });
    let frozen_identity = MarketOutcomeId::new(frozen.market_id.clone(), frozen.outcome_id);
    let identity_matches = match correction {
        Some(correction) => {
            raw_identity.as_ref() == Some(&correction.stamped)
                && correction.verified == frozen_identity
        }
        None => raw_identity.as_ref() == Some(&frozen_identity),
    };
    if components.activity_type != ActivityType::Trade
        || components.wallet != frozen.wallet
        || components.transaction_hash != frozen.transaction_hash
        || !identity_matches
        || components.side != Some(frozen.side)
        || aggregate.share_sum != frozen.share_amount
        || aggregate.volume_weighted_price().map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "decision aggregate price replay failed: {error}"
            ))
        })? != frozen.price
        || aggregate.source_time.0.unix_timestamp() != frozen.source_epoch
        || aggregate.semantic_revision.as_str() != frozen.semantic_revision
    {
        return insufficient("decision continuation differs from its raw activity aggregate");
    }
    Ok(())
}

fn verify_decision_source_inputs(
    state: &PaperStateDb,
    decision: &crate::decision_replay::ReplayedDecision,
    source: &BTreeMap<u64, SourceObservation>,
) -> Result<pe_execution_core::ObservationEvidence, QualificationError> {
    let continuation = &decision.continuation;
    let frozen = &continuation.facts;
    let observation = decision_observation_from_source(continuation, source)?.ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "post-Start decision has no version-three source evidence".to_owned(),
        )
    })?;
    for receipt in [
        observation.source_receipt,
        observation.complete_bound_receipt,
    ] {
        if source
            .get(&receipt.sequence.0)
            .is_none_or(|source| source.receipt != receipt)
        {
            return insufficient("decision receipt is outside the sealed source prefix");
        }
    }

    let mut lookup = |receipt| -> Result<_, QualificationError> {
        let source = decision_source_receipt(source, receipt)?;
        Ok(CompleteActivityPage {
            payload: source.payload.clone(),
            observed_at: source.observed_at.clone(),
            received_at: source.received_at.clone(),
            source_id: source.source_id.clone(),
            schema_version: source.schema_version,
            parser_version: source.parser_version,
            content_type: source.content_type.clone(),
        })
    };
    if continuation.is_activity_frame() {
        return Ok(observation);
    }
    let aggregates = continuation
        .reconstruct_complete_activity_read(&mut lookup)
        .map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "decision complete activity read reconstruction failed: {error}"
            ))
        })?;
    let mut matching = aggregates
        .iter()
        .filter(|aggregate| aggregate.group_id.key() == &frozen.source_trade_id);
    let aggregate = matching.next().ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "decision activity aggregate is absent from its raw pages".to_owned(),
        )
    })?;
    if matching.next().is_some() {
        return insufficient("decision raw pages reconstruct duplicate aggregate identities");
    }
    let applied = frozen
        .durable_group_effect(state)
        .map_err(QualificationError::InsufficientEvidence)?;
    verify_decision_continuation_facts(aggregate, frozen, applied.effect.correction())?;
    Ok(observation)
}

/// Rebuild the exact pre-second leader ledger from its latest causal position anchor and the
/// append-only applied activity effects, then invoke the same complete-second classifier as the
/// runtime bucket owner. The entry-history arguments cannot affect `TradeDecision::action`; the
/// durable continuation exists only for a gate-admitted entry, so this verifier compares the
/// classifier-owned action and immutable trade facts rather than trusting that recorded label.
fn verify_decision_classification(
    state: &PaperStateDb,
    decision: &crate::decision_replay::ReplayedDecision,
) -> Result<(), QualificationError> {
    if decision.continuation.is_activity_frame() {
        let proof: crate::frame_admission::FrameDecisionProof =
            serde_json::from_value(decision.continuation.facts.decision_inputs.clone())?;
        proof
            .inputs
            .verify_durable(state, &decision.continuation.facts)
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
        return decision
            .continuation
            .validate_authority()
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()));
    }
    let frozen = &decision.continuation.facts;
    let anchors = state.position_anchors(&frozen.wallet)?;
    let anchor = anchors
        .iter()
        .rev()
        .find(|anchor| anchor.activity_cutoff_unix < frozen.source_epoch)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(format!(
                "decision {} has no causal position anchor",
                frozen.source_trade_id
            ))
        })?;
    let balances: Vec<(String, u16, ShareAmount)> = serde_json::from_str(&anchor.balances_json)
        .map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "decision {} position anchor is malformed: {error}",
                frozen.source_trade_id
            ))
        })?;
    let mut positions = HashMap::new();
    for (market_id, outcome_id, long_contracts) in balances {
        if positions
            .insert(
                MarketOutcomeId::new(MarketId(VenueMarketId(market_id)), OutcomeId(outcome_id)),
                PositionState {
                    long_contracts,
                    short_contracts: ShareAmount::ZERO,
                },
            )
            .is_some()
        {
            return insufficient(format!(
                "decision {} position anchor repeats a market outcome",
                frozen.source_trade_id
            ));
        }
    }
    let mut ledger = PositionLedger::new();
    ledger.replace_wallet_snapshot(frozen.wallet, positions);
    let capture =
        crate::position_seeder::ledger_capture(&ledger, state, frozen.wallet).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "decision {} position anchor hash failed: {error}",
                frozen.source_trade_id
            ))
        })?;
    if capture.hash != anchor.ledger_hash_after {
        return insufficient(format!(
            "decision {} position anchor hash differs from its balances",
            frozen.source_trade_id
        ));
    }

    let groups = state.activity_groups_after(&frozen.wallet, anchor.activity_cutoff_unix)?;
    let mut bucket_start = 0usize;
    while let Some(first) = groups.get(bucket_start) {
        if first.source_epoch > frozen.source_epoch {
            break;
        }
        let mut bucket_end = bucket_start.saturating_add(1);
        while groups
            .get(bucket_end)
            .is_some_and(|group| group.source_epoch == first.source_epoch)
        {
            bucket_end = bucket_end.saturating_add(1);
        }
        let (mutations, expected) = recorded_applied_bucket(
            frozen.wallet,
            first.source_epoch,
            &groups[bucket_start..bucket_end],
        )?;
        if first.source_epoch < frozen.source_epoch {
            let actual = ledger.apply_all_or_none(&mutations).map_err(|error| {
                QualificationError::InsufficientEvidence(format!(
                    "decision {} causal ledger replay failed: {error}",
                    frozen.source_trade_id
                ))
            })?;
            if actual != expected {
                return insufficient(format!(
                    "decision {} causal ledger effects differ from the durable history",
                    frozen.source_trade_id
                ));
            }
        } else {
            return verify_complete_second_action(
                &ledger,
                &decision.continuation,
                &mutations,
                &expected,
            );
        }
        bucket_start = bucket_end;
    }
    insufficient(format!(
        "decision {} is absent from its causal activity second",
        frozen.source_trade_id
    ))
}

fn recorded_applied_bucket(
    wallet: pe_core_types::WalletAddress,
    source_epoch: i64,
    groups: &[pe_paper_state::ActivityGroupRow],
) -> Result<(Vec<LedgerMutation>, Vec<AppliedEffect>), QualificationError> {
    let source_time = OffsetDateTime::from_unix_timestamp(source_epoch).map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "causal activity bucket has invalid source epoch: {error}"
        ))
    })?;
    let mut mutations = Vec::new();
    let mut expected = Vec::new();
    for group in groups {
        if !recorded_group_was_applied(&group.source_trade_id, &group.disposition)? {
            continue;
        }
        let applied = AppliedEffect::from_document(&group.proof_json).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "causal activity group {} effect document is invalid: {error}",
                group.source_trade_id
            ))
        })?;
        mutations.push(LedgerMutation {
            source_trade_id: group.source_trade_id.clone(),
            // The classifier does not consume transaction hashes. The durable semantic effect is
            // the replay owner, matching the service's restart reconstruction.
            transaction_hash: group.source_trade_id.0.clone(),
            wallet,
            source_time: SourceTimestamp(source_time),
            effect: applied.effect.clone(),
        });
        expected.push(applied);
    }
    Ok((mutations, expected))
}

fn recorded_group_was_applied(
    source_trade_id: &pe_core_types::SourceTradeId,
    disposition: &str,
) -> Result<bool, QualificationError> {
    crate::paper_recovery::applied_disposition(source_trade_id, disposition).map_err(|_| {
        QualificationError::InsufficientEvidence(format!(
            "causal activity group {source_trade_id} has unknown disposition {disposition}"
        ))
    })
}

fn verify_complete_second_action(
    ledger: &PositionLedger,
    continuation: &DecisionContinuationV3,
    mutations: &[LedgerMutation],
    expected: &[AppliedEffect],
) -> Result<(), QualificationError> {
    let frozen = &continuation.facts;
    let classify = |ledger, wallet, mutations, quality, config, history_complete, has_market| {
        if matches!(continuation.version(), 5..=7) {
            classify_complete_second(
                crate::bucket_commit::complete_read_entry_policy(continuation.version()),
                ledger,
                wallet,
                mutations,
                quality,
                config,
                history_complete,
                has_market,
            )
        } else {
            pe_position_ledger::classify_complete_second_legacy(
                ledger,
                wallet,
                mutations,
                quality,
                config,
                history_complete,
                has_market,
            )
        }
    };
    let verdict = classify(
        ledger,
        frozen.wallet,
        mutations,
        frozen.reconstruction_quality,
        &SignalConfig::default(),
        true,
        &|_| false,
    )
    .map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "decision {} complete-second classification failed: {error}",
            frozen.source_trade_id
        ))
    })?;
    let SecondVerdict::OrderIndependent {
        applied, decisions, ..
    } = verdict
    else {
        return insufficient(format!(
            "decision {} complete second is order-dependent",
            frozen.source_trade_id
        ));
    };
    if applied != expected {
        return insufficient(format!(
            "decision {} complete-second effects differ from durable history",
            frozen.source_trade_id
        ));
    }
    let mut matching = decisions
        .iter()
        .filter(|candidate| candidate.source_trade_id == frozen.source_trade_id);
    let classified = matching.next().ok_or_else(|| {
        QualificationError::InsufficientEvidence(format!(
            "decision {} is absent from complete-second classification",
            frozen.source_trade_id
        ))
    })?;
    let expected_confidence =
        ProbabilityPpm(u32::from(frozen.reconstruction_quality.get()).saturating_mul(10_000));
    if matching.next().is_some()
        || classified.market_id != frozen.market_id
        || classified.outcome_id != frozen.outcome_id
        || classified.side != frozen.side
        || classified.amount != frozen.share_amount
        || classified.price != frozen.price
        || classified.action != frozen.pre_bucket_action
        || classified.action_order_dependent
        || (continuation.version() == 7
            && classified.entry != pe_position_ledger::EntryClassification::Admitted)
        || frozen.action_confidence_ppm != expected_confidence
    {
        return insufficient(format!(
            "decision {} classification differs from complete-second replay",
            frozen.source_trade_id
        ));
    }
    Ok(())
}

fn received_unix_ms(envelope: &pe_event_log::EventEnvelope) -> Result<i64, QualificationError> {
    let millis = envelope.received_at.0.unix_timestamp_nanos() / 1_000_000;
    i64::try_from(millis).map_err(|_| {
        QualificationError::InsufficientEvidence("event timestamp milliseconds overflow".to_owned())
    })
}

fn replayed_financial_snapshot(
    context: &RiskReplayContext<'_>,
    evaluated_at_unix: i64,
) -> Result<FinancialSnapshot, QualificationError> {
    const SEVEN_DAYS_SECS: i64 = 7 * 24 * 60 * 60;
    let lower = evaluated_at_unix
        .checked_sub(SEVEN_DAYS_SECS)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "risk snapshot seven-day window underflow".to_owned(),
            )
        })?;
    let positions = context
        .positions
        .iter()
        .map(|position| PaperPositionRow {
            market_id: MarketId(VenueMarketId(position.market_id.clone())),
            outcome_id: OutcomeId(u16::from(position.outcome_index)),
            long: ShareAmount::from_atomic(position.shares_atomic),
            short: ShareAmount::ZERO,
        })
        .collect::<Vec<_>>();
    let settlements_7d = context
        .settlements
        .iter()
        .filter(|row| row.settled_at_unix > lower && row.settled_at_unix <= evaluated_at_unix)
        .cloned()
        .collect::<Vec<_>>();
    let open_markets = positions
        .iter()
        .map(|position| position.market_id.clone())
        .collect::<HashSet<_>>();
    let settled_markets = settlements_7d
        .iter()
        .map(|settlement| settlement.market_id.clone())
        .collect::<HashSet<_>>();
    let fills_for_open_and_7d = context
        .fills
        .iter()
        .filter(|fill| {
            open_markets.contains(&fill.market_id) || settled_markets.contains(&fill.market_id)
        })
        .cloned()
        .collect();
    Ok(FinancialSnapshot {
        cash: context.cash,
        positions,
        settlements_7d,
        fills_for_open_and_7d,
        last_prepared_seq: context.last_completed,
        start: Some((
            context.start_receipt.sequence,
            context.start_receipt.this_hash,
        )),
    })
}

impl From<RiskPriceReplayError> for QualificationError {
    fn from(error: RiskPriceReplayError) -> Self {
        match error {
            RiskPriceReplayError::Unavailable(cause) => {
                Self::InsufficientEvidence(format!("risk price reconstruction failed: {cause}"))
            }
            RiskPriceReplayError::Insufficient(reason) => Self::InsufficientEvidence(reason),
        }
    }
}

async fn replayed_risk_prices(
    price_receipts: &[AppendReceipt],
    evaluated_at_unix_ms: i64,
    positions: &[PaperPositionRow],
    source: &BTreeMap<u64, SourceObservation>,
) -> Result<HashMap<(MarketId, OutcomeId), Price>, RiskPriceReplayError> {
    let ids = positions
        .iter()
        .map(|position| MarketOutcomeId::new(position.market_id.clone(), position.outcome_id))
        .collect::<Vec<_>>();
    replay_strict_risk_prices(&ids, price_receipts, evaluated_at_unix_ms, |receipt| {
        let observation = source
            .get(&receipt.sequence.0)
            .filter(|observation| observation.receipt == receipt)
            .ok_or_else(|| {
                RiskPriceReplayError::Insufficient(
                    "risk price receipt is absent from the sealed source prefix".to_owned(),
                )
            })?;
        Ok(RecordedPriceAttempt {
            payload: observation.payload.clone(),
            received_unix_ms: observation.received_unix_ms,
            source_id: observation.source_id.clone(),
            schema_version: observation.schema_version,
            parser_version: observation.parser_version,
            content_type: observation.content_type.clone(),
        })
    })
    .await
    .map(|prices| {
        prices
            .into_iter()
            .map(|((market, outcome), observation)| {
                (
                    (MarketId(VenueMarketId(market)), OutcomeId(outcome)),
                    observation.price,
                )
            })
            .collect()
    })
}

fn replayed_risk_base(
    leader_wallet: pe_core_types::WalletAddress,
    market_id: &str,
    proposed_debit: CollateralAmount,
    per_trade_cap_bps: i32,
    era: &crate::paper_recovery::PaperEra,
) -> Result<PaperExposureBase, QualificationError> {
    build_paper_risk_base(
        era,
        leader_wallet,
        market_id,
        proposed_debit,
        per_trade_cap_bps,
    )
    .map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "risk base reconstruction failed: {error}"
        ))
    })
}

fn verify_economic_configuration(
    economic: &EconomicPrepared,
    start_hot_config_hash: &str,
    financial_semantic_version: u32,
) -> Result<(), QualificationError> {
    if economic.applied_configuration_hash != start_hot_config_hash {
        return insufficient("EconomicPrepared configuration differs from QualificationStarted");
    }
    if u32::from(economic.version)
        != if matches!(financial_semantic_version, 2 | 3) {
            2
        } else {
            financial_semantic_version
        }
    {
        return insufficient(
            "EconomicPrepared version differs from QualificationStarted financial semantics",
        );
    }
    Ok(())
}

async fn verify_economic(
    operation: &crate::paper_recovery::PaperFillOperationIdentity,
    economic: &EconomicPrepared,
    context: &RiskReplayContext<'_>,
    continuation: Option<&DecisionContinuationV3>,
    require_risk_approval: bool,
) -> Result<EconomicPrepared, QualificationError> {
    verify_economic_configuration(
        economic,
        context.start_hot_config_hash,
        context.financial_semantic_version,
    )?;
    let financial_prefix = context
        .paper_prefix
        .last()
        .map(|frame| frame.receipt)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "EconomicPrepared risk prefix has no causal paper frame".to_owned(),
            )
        })?;
    if financial_prefix != economic.risk.financial_prefix {
        return insufficient("EconomicPrepared risk prefix differs from causal replay");
    }
    let cash_before = CollateralAmount::from_decimal_exact(context.cash).map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "replayed cash cannot be represented exactly: {error}"
        ))
    })?;
    let observation = economic.observation.as_ref().ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "Financial Fill lacks receipt-bearing source observation".to_owned(),
        )
    })?;
    let observed_source = context
        .source
        .get(&observation.source_receipt.sequence.0)
        .filter(|source| source.receipt == observation.source_receipt)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "Fill observation receipt is absent from the sealed source prefix".to_owned(),
            )
        })?;
    let complete_bound = context
        .source
        .get(&observation.complete_bound_receipt.sequence.0)
        .filter(|source| source.receipt == observation.complete_bound_receipt)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "Fill complete-bound receipt is absent from the sealed source prefix".to_owned(),
            )
        })?;
    if observation.source_receipt.sequence > observation.complete_bound_receipt.sequence
        || observed_source.received_unix_ms > economic.risk.evaluated_at_unix_ms
        || complete_bound.received_unix_ms > economic.risk.evaluated_at_unix_ms
    {
        return insufficient("Fill source observation receipts are noncausal");
    }
    if economic.risk.evaluated_at_unix_ms < 0
        || economic.risk.evaluated_at_unix_ms > context.prepared_received_unix_ms
        || context
            .paper_prefix
            .last()
            .map(|frame| received_unix_ms(&frame.envelope))
            .transpose()?
            .is_none_or(|prefix_ms| economic.risk.evaluated_at_unix_ms < prefix_ms)
    {
        return insufficient("risk evaluation clock is outside its causal paper interval");
    }
    let source_backed_economic = replay_source_backed_economic(
        economic,
        economic.risk.evaluated_at_unix_ms,
        cash_before,
        continuation,
        |receipt| {
            let observation = context
                .source
                .get(&receipt.sequence.0)
                .filter(|observation| observation.receipt == receipt)
                .ok_or_else(|| {
                    EconomicReplayError(
                        "economic receipt is absent from the sealed source prefix".to_owned(),
                    )
                })?;
            Ok(RecordedEconomicSource {
                payload: observation.payload.clone(),
                observed_at: observation.observed_at.clone(),
                received_at: observation.received_at.clone(),
                source_id: observation.source_id.clone(),
                schema_version: observation.schema_version,
                parser_version: observation.parser_version,
                content_type: observation.content_type.clone(),
            })
        },
    )
    .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    let evaluated_at_unix = economic.risk.evaluated_at_unix_ms.div_euclid(1_000);
    let snapshot = replayed_financial_snapshot(context, evaluated_at_unix)?;
    let current_prices = replayed_risk_prices(
        &economic.risk.price_receipts,
        economic.risk.evaluated_at_unix_ms,
        &snapshot.positions,
        context.source,
    )
    .await?;
    let era = paper_era(context.paper_prefix.to_vec());
    let mut active_halts = active_risk_halts(&era);
    let latency_was_active =
        active_halts.contains(&(RiskHaltOwner::Paper, RiskHaltCause::CopyLatency));
    let proposed_debit = source_backed_economic
        .proposed_debit()
        .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    let base = replayed_risk_base(
        operation.leader_wallet,
        &economic.market.market_id,
        proposed_debit,
        economic.risk.snapshot.per_trade_cap_bps,
        &era,
    )?;
    let mut reconstructed = build_paper_risk_snapshot_from_source_receipts(
        &base,
        &snapshot,
        &era,
        &current_prices,
        |receipt| {
            let Some(source) = context.source.get(&receipt.sequence.0) else {
                return Err(RiskInputsUnavailable::PriceMissing);
            };
            if source.receipt != receipt {
                return Err(RiskInputsUnavailable::PriceConflict);
            }
            Ok(source.received_unix_ms)
        },
        evaluated_at_unix,
        latency_was_active,
        u32::from(economic.version),
    )
    .map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "risk snapshot reconstruction failed: {error}"
        ))
    })?;
    reconstructed.drawdown_policy = economic.risk.snapshot.drawdown_policy;
    // The paper owner appends the transitions this same pre-overlay snapshot implies before it
    // applies the overlay (`Orchestrator::synchronize_paper_risk_halts`), so a mechanically
    // released paper cause carries no overlay and an engaged one is already at or beyond its
    // stop, where the overlay is the identity. Only foreign-owner causes and the paper
    // absolute-loss latch, which waits for its audited manual release, still clamp the replay.
    active_halts.retain(|(owner, cause)| {
        *owner != RiskHaltOwner::Paper || *cause == RiskHaltCause::AbsoluteLoss
    });
    apply_global_risk_halts(&active_halts, &mut reconstructed, economic.version < 2);
    if reconstructed != economic.risk.snapshot {
        return insufficient("EconomicPrepared risk snapshot differs from causal replay");
    }

    let expected_risk = match evaluate_risk(&reconstructed) {
        RiskDecision::Approved => RiskDecisionAudit::Approved,
        RiskDecision::Blocked(reason) => RiskDecisionAudit::Blocked { reason },
    };
    if expected_risk != economic.risk.decision {
        return insufficient("EconomicPrepared risk decision differs from shared risk owner");
    }
    if require_risk_approval && expected_risk != RiskDecisionAudit::Approved {
        return insufficient("Financial Fill risk decision is not an approval");
    }

    let risk = RiskAudit {
        financial_prefix,
        snapshot: reconstructed,
        decision: expected_risk,
        price_receipts: economic.risk.price_receipts.clone(),
        evaluated_at_unix_ms: economic.risk.evaluated_at_unix_ms,
    };
    source_backed_economic
        .recompose(economic, risk, context.start_hot_config_hash.to_owned())
        .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))
}

fn apply_fill_position(
    positions: &mut Vec<OpenPosition>,
    economic: &EconomicPrepared,
    quantity: ShareAmount,
) -> Result<(), QualificationError> {
    let existing = positions.iter_mut().find(|position| {
        position.condition_id == economic.market.condition_id.0
            && position.outcome_index == economic.market.outcome_index
    });
    match (economic.market.side, existing) {
        (Side::Buy, Some(position)) => {
            position.shares_atomic = position
                .shares_atomic
                .checked_add(quantity.atomic())
                .ok_or_else(|| {
                    QualificationError::InsufficientEvidence(
                        "paper position quantity overflow".to_owned(),
                    )
                })?;
        }
        (Side::Buy, None) => positions.push(OpenPosition {
            condition_id: economic.market.condition_id.0.clone(),
            market_id: economic.market.market_id.clone(),
            outcome_index: economic.market.outcome_index,
            shares_atomic: quantity.atomic(),
        }),
        (Side::Sell, Some(position)) => {
            position.shares_atomic = position
                .shares_atomic
                .checked_sub(quantity.atomic())
                .ok_or_else(|| {
                    QualificationError::InsufficientEvidence(
                        "paper SELL exceeds replayed inventory".to_owned(),
                    )
                })?;
        }
        (Side::Sell, None) => return insufficient("paper SELL has no replayed inventory"),
    }
    positions.retain(|position| position.shares_atomic != 0);
    Ok(())
}

fn reduce_financial_facts(
    mut state: FinancialFactState,
    facts: &[CompletedFinancialFact],
    in_prefix: impl Fn(&CompletedFinancialFact) -> bool,
    is_causal: impl Fn(&CompletedFinancialFact) -> Result<bool, QualificationError>,
) -> Result<FinancialFactState, QualificationError> {
    for fact in facts {
        if !in_prefix(fact) || !is_causal(fact)? {
            continue;
        }
        match (&fact.payload, &fact.result) {
            (
                FinancialPayload::Fill {
                    operation,
                    economic,
                },
                FinancialResult::Fill { canonical },
            ) => {
                state.cash = state
                    .cash
                    .checked_sub(canonical.principal.to_decimal())
                    .and_then(|cash| cash.checked_sub(canonical.fee.to_decimal()))
                    .ok_or_else(|| {
                        QualificationError::InsufficientEvidence(
                            "paper cash underflow while replaying Fill Final".to_owned(),
                        )
                    })?;
                apply_fill_position(&mut state.positions, economic, canonical.quantity)?;
                state.fills.push(FillRow {
                    idempotency_key:
                        pe_strategy_winner_follow::evaluate::build_idempotency_key_parts(
                            &TraderId(operation.leader_wallet).to_string(),
                            &operation.source_trade_id.0,
                            &economic.market.market_id,
                            u16::from(economic.market.outcome_index),
                            economic.market.side,
                            operation.observed_at_bucket,
                        ),
                    market_id: MarketId(VenueMarketId(economic.market.market_id.clone())),
                    outcome_id: OutcomeId(u16::from(economic.market.outcome_index)),
                    side: economic.market.side,
                    quantity: canonical.quantity,
                    fill_price: canonical.fill_price,
                    principal: canonical.principal,
                    fee: canonical.fee,
                    event_seq: fact.prepared_receipt.sequence,
                    prepared_seq: fact.prepared_receipt.sequence,
                    source_receipt_seq: economic
                        .observation
                        .as_ref()
                        .map(|observation| observation.source_receipt.sequence),
                });
            }
            (
                FinancialPayload::Resolution {
                    condition_id,
                    payout_by_outcome_index_json,
                    resolution_source_receipt,
                },
                FinancialResult::Resolution { canonical },
            ) => {
                let payouts = BinaryPayoutVector::from_canonical_json(payout_by_outcome_index_json)
                    .map_err(|error| {
                        QualificationError::InsufficientEvidence(format!(
                            "resolution payout decode: {error}"
                        ))
                    })?;
                let decimals = payouts.decimals();
                let payout = BinaryPayout::new(decimals[0], decimals[1]).map_err(|error| {
                    QualificationError::InsufficientEvidence(format!(
                        "resolution payout vector: {error}"
                    ))
                })?;
                let mut by_outcome = BTreeMap::<u16, ShareAmount>::new();
                for position in state
                    .positions
                    .iter()
                    .filter(|position| position.condition_id == condition_id.0)
                {
                    let entry = by_outcome
                        .entry(u16::from(position.outcome_index))
                        .or_insert(ShareAmount::ZERO);
                    *entry = entry
                        .checked_add(ShareAmount::from_atomic(position.shares_atomic))
                        .map_err(|_| {
                            QualificationError::InsufficientEvidence(
                                "resolution quantity overflow".to_owned(),
                            )
                        })?;
                }
                let credit = aggregate_resolution_credit(
                    &by_outcome.into_iter().collect::<Vec<_>>(),
                    &payout,
                )
                .map_err(|error| {
                    QualificationError::InsufficientEvidence(format!(
                        "resolution credit arithmetic: {error}"
                    ))
                })?;
                state.cash = state.cash.checked_add(credit.to_decimal()).ok_or_else(|| {
                    QualificationError::InsufficientEvidence(
                        "paper cash overflow while replaying Resolution Final".to_owned(),
                    )
                })?;
                state.settlements.push(SettledMarketRow {
                    market_id: MarketId(VenueMarketId(condition_id.0.clone())),
                    outcome_prices_json: payout_by_outcome_index_json.clone(),
                    credit_applied: credit.to_decimal(),
                    settled_at_unix: canonical.settled_at_unix,
                    prepared_seq: Some(fact.prepared_receipt.sequence),
                    source_receipt_seq: Some(resolution_source_receipt.sequence),
                });
                state
                    .positions
                    .retain(|position| position.condition_id != condition_id.0);
            }
            _ => return insufficient("Financial Prepared/Final kinds disagree"),
        }
        state.last_completed = Some(fact.prepared_receipt.sequence);
    }
    Ok(state)
}

fn causal_financial_state(
    starting_bankroll: Decimal,
    facts: &[CompletedFinancialFact],
    mark: &PortfolioMark,
    source: &BTreeMap<u64, SourceObservation>,
) -> Result<CausalFinancialState, QualificationError> {
    let cutoff_ms = mark.cutoff_unix.checked_mul(1_000).ok_or_else(|| {
        QualificationError::InsufficientEvidence("PortfolioMark cutoff overflow".to_owned())
    })?;
    let receipt_is_causal = |receipt: AppendReceipt| -> Result<bool, QualificationError> {
        let observation = source
            .get(&receipt.sequence.0)
            .filter(|observation| observation.receipt == receipt)
            .ok_or_else(|| {
                QualificationError::InsufficientEvidence(
                    "financial fact source receipt is absent from the sealed prefix".to_owned(),
                )
            })?;
        Ok(receipt.sequence <= mark.boundary_receipt.sequence
            && observation.received_unix_ms < cutoff_ms)
    };
    let mut completed_prepared = HashSet::new();
    for fact in facts {
        let causal = match &fact.payload {
            FinancialPayload::Fill { economic, .. } => {
                let observation = economic.observation.as_ref().ok_or_else(|| {
                    QualificationError::InsufficientEvidence(
                        "Financial Fill has no causal observation".to_owned(),
                    )
                })?;
                receipt_is_causal(observation.source_receipt)?
            }
            FinancialPayload::Resolution {
                resolution_source_receipt,
                ..
            } => receipt_is_causal(*resolution_source_receipt)?,
        };
        if causal {
            completed_prepared.insert(fact.prepared_receipt.sequence);
        }
    }
    let financial = reduce_financial_facts(
        FinancialFactState::new(starting_bankroll),
        facts,
        |_| true,
        |fact| Ok(completed_prepared.contains(&fact.prepared_receipt.sequence)),
    )?;
    let mut closed_fill_final_conditions = HashMap::new();
    let mut open_fill_finals = Vec::new();
    for fact in facts
        .iter()
        .filter(|fact| completed_prepared.contains(&fact.prepared_receipt.sequence))
    {
        match (&fact.payload, &fact.result) {
            (FinancialPayload::Fill { economic, .. }, FinancialResult::Fill { .. }) => {
                open_fill_finals.push((
                    fact.final_receipt.sequence.0,
                    economic.market.condition_id.0.clone(),
                ));
            }
            (
                FinancialPayload::Resolution { condition_id, .. },
                FinancialResult::Resolution { .. },
            ) => {
                for (fill_sequence, fill_condition) in &open_fill_finals {
                    if fill_condition == &condition_id.0 {
                        closed_fill_final_conditions.insert(*fill_sequence, fill_condition.clone());
                    }
                }
                open_fill_finals.retain(|(_, fill_condition)| fill_condition != &condition_id.0);
            }
            _ => return insufficient("causal mark Prepared/Final kinds disagree"),
        }
    }
    let token_by_position = facts
        .iter()
        .filter_map(|fact| match &fact.payload {
            FinancialPayload::Fill { economic, .. }
                if completed_prepared.contains(&fact.prepared_receipt.sequence) =>
            {
                Some((
                    (
                        economic.market.market_id.clone(),
                        u16::from(economic.market.outcome_index),
                    ),
                    economic.market.token_id.0.clone(),
                ))
            }
            _ => None,
        })
        .collect();
    Ok(CausalFinancialState {
        token_by_position,
        cash: financial.cash,
        positions: financial.positions,
        last_completed: financial.last_completed,
        completed_prepared,
        closed_fill_final_conditions,
    })
}

async fn verify_mark(
    mark: &PortfolioMark,
    financial: &CausalFinancialState,
    source: &BTreeMap<u64, SourceObservation>,
) -> Result<QualificationMarkReport, QualificationError> {
    if mark.invalid.is_some()
        || mark.equity <= Decimal::ZERO
        || mark.cash != financial.cash
        || mark.cutoff_unix.rem_euclid(86_400) != 0
        || mark.financial_prefix_seq != financial.last_completed
    {
        return insufficient("PortfolioMark is invalid or its cash differs from replay");
    }
    let boundary = source
        .get(&mark.boundary_receipt.sequence.0)
        .filter(|observation| observation.receipt == mark.boundary_receipt)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "PortfolioMark boundary receipt is absent from the sealed source prefix".to_owned(),
            )
        })?;
    let boundary_payload: serde_json::Value =
        serde_json::from_slice(&boundary.payload).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "PortfolioMark boundary payload is invalid: {error}"
            ))
        })?;
    if boundary.source_id != "pe-service.boundary"
        || boundary.schema_version != 1
        || boundary.parser_version != 1
        || boundary_payload
            .get("kind")
            .and_then(|value| value.as_str())
            != Some("daily_boundary")
        || boundary_payload
            .get("cutoff_unix")
            .and_then(serde_json::Value::as_i64)
            != Some(mark.cutoff_unix)
    {
        return insufficient("PortfolioMark boundary evidence is not canonical");
    }
    let source_tail_sequence = mark.source_tail.last_sequence.ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "PortfolioMark source tail is empty after its boundary".to_owned(),
        )
    })?;
    let expected_source_tail_hash = tail_hash(&mark.source_tail)?;
    if source_tail_sequence < mark.boundary_receipt.sequence
        || source
            .get(&source_tail_sequence.0)
            .is_none_or(|observation| observation.receipt.this_hash != expected_source_tail_hash)
    {
        return insufficient("PortfolioMark source tail does not bind its causal evidence");
    }

    let mut prices = HashMap::new();
    let mut price_receipts = HashSet::new();
    for price in &mark.prices {
        if price.invalid.is_some() {
            return insufficient("PortfolioMark contains invalid price evidence");
        }
        let value = price.price.ok_or_else(|| {
            QualificationError::InsufficientEvidence("PortfolioMark price is missing".to_owned())
        })?;
        let receipt = price.receipt.ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "PortfolioMark source receipt is missing".to_owned(),
            )
        })?;
        if source
            .get(&receipt.sequence.0)
            .is_none_or(|observation| observation.receipt != receipt)
        {
            return insufficient("PortfolioMark receipt is absent from sealed source prefix");
        }
        if receipt.sequence <= mark.boundary_receipt.sequence
            || receipt.sequence > source_tail_sequence
            || !price_receipts.insert(receipt_key(receipt))
        {
            return insufficient(
                "PortfolioMark price receipt is duplicated or outside its causal source interval",
            );
        }
        let observation = source.get(&receipt.sequence.0).ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "PortfolioMark price observation disappeared during replay".to_owned(),
            )
        })?;
        if observation.source_id != "pe-service.clob-prices-history"
            || observation.schema_version != 1
            || observation.parser_version != 1
        {
            return insufficient("PortfolioMark price receipt has the wrong source contract");
        }
        let closure_payload = if let Some(receipt) = price.closure_receipt {
            let closure = source
                .get(&receipt.sequence.0)
                .filter(|observation| observation.receipt == receipt)
                .ok_or_else(|| {
                    QualificationError::InsufficientEvidence(
                        "PortfolioMark closure receipt is absent from sealed source prefix"
                            .to_owned(),
                    )
                })?;
            if receipt.sequence <= mark.boundary_receipt.sequence
                || receipt.sequence > source_tail_sequence
                || !price_receipts.insert(receipt_key(receipt))
                || closure.source_id != pe_source_polymarket_public::GAMMA_MARKETS_SOURCE_ID
                || closure.schema_version
                    != pe_source_polymarket_public::GAMMA_MARKETS_SCHEMA_VERSION
                || closure.parser_version
                    != pe_source_polymarket_public::GAMMA_MARKETS_PARSER_VERSION
            {
                return insufficient(
                    "PortfolioMark closure receipt has invalid causal source evidence",
                );
            }
            Some(closure.payload.as_slice())
        } else {
            None
        };
        let token_id = financial
            .token_by_position
            .get(&(price.market_id.clone(), price.outcome_id))
            .ok_or_else(|| {
                QualificationError::InsufficientEvidence(
                    "PortfolioMark position has no causal Prepared token mapping".to_owned(),
                )
            })?;
        let selected = replay_paper_mark_price(
            price,
            token_id,
            mark.cutoff_unix,
            &observation.payload,
            closure_payload,
        )
        .await
        .map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "PortfolioMark historical selection failed: {error}",
            ))
        })?;
        if selected.price != value
            || Some(selected.sample_unix) != price.sample_unix
            || selected.receipt != receipt
        {
            return insufficient("PortfolioMark price differs from its causal historical response");
        }
        if prices
            .insert((price.market_id.clone(), price.outcome_id), value)
            .is_some()
        {
            return insufficient("PortfolioMark contains duplicate position prices");
        }
    }
    let mut equity = financial.cash;
    for position in &financial.positions {
        let outcome_id = u16::from(position.outcome_index);
        let price = prices
            .get(&(position.market_id.clone(), outcome_id))
            .ok_or_else(|| {
                QualificationError::InsufficientEvidence(format!(
                    "PortfolioMark omits {}/{outcome_id}",
                    position.market_id
                ))
            })?;
        let value = ShareAmount::from_atomic(position.shares_atomic)
            .to_decimal()
            .checked_mul(price.0)
            .ok_or_else(|| {
                QualificationError::InsufficientEvidence("mark equity overflow".to_owned())
            })?;
        equity = equity.checked_add(value).ok_or_else(|| {
            QualificationError::InsufficientEvidence("mark equity overflow".to_owned())
        })?;
    }
    if equity != mark.equity {
        return insufficient("PortfolioMark equity differs from exact replay");
    }
    Ok(QualificationMarkReport {
        cutoff_unix: mark.cutoff_unix,
        cash: mark.cash,
        equity: mark.equity,
    })
}

fn complete_day_growth(
    marks: &[QualificationMarkReport],
) -> Result<Vec<Decimal>, QualificationError> {
    let mut growth = Vec::new();
    for pair in marks.windows(2) {
        if pair[1].cutoff_unix.checked_sub(pair[0].cutoff_unix) != Some(86_400) {
            return insufficient("PortfolioMark sequence omits or duplicates a complete UTC day");
        }
        let ratio = pair[1]
            .equity
            .checked_div(pair[0].equity)
            .and_then(|value| value.checked_ln())
            .ok_or_else(|| {
                QualificationError::InsufficientEvidence(
                    "complete-day log-equity growth is invalid".to_owned(),
                )
            })?;
        growth.push(ratio);
    }
    Ok(growth)
}

/// Scenario helper for fixtures whose entire financial era is already causal.
#[cfg(feature = "scenario")]
#[must_use]
pub fn qualification_completion(
    era: &crate::paper_recovery::PaperEra,
) -> Option<QualificationCompletion> {
    qualification_completion_inner(era, None)
}

/// Derive completion using the exact causal facts selected for the boundary's financial state.
/// Invalid or non-daily marks cannot trigger an automatic seal.
pub(crate) fn qualification_completion_for_causal_facts(
    era: &crate::paper_recovery::PaperEra,
    completed_prepared: &HashSet<EventSeq>,
) -> Option<QualificationCompletion> {
    qualification_completion_inner(era, Some(completed_prepared))
}

fn qualification_completion_inner(
    era: &crate::paper_recovery::PaperEra,
    completed_prepared: Option<&HashSet<EventSeq>>,
) -> Option<QualificationCompletion> {
    let (_, started) = era.start.as_ref()?;
    if started.financial_semantic_version != FINANCIAL_SEMANTIC_VERSION
        || era.frames.iter().any(|frame| {
            matches!(
                &frame.frame,
                PaperLogFrame::Record(PaperLogRecord::QualificationSealed(_))
            )
        })
    {
        return None;
    }

    let mut waiting_for_anchor_mark = true;
    let mut anchor_sequence = None;
    let mut promotion_marks = Vec::new();
    let mut fill_prepared = HashMap::<(u64, String), String>::new();
    let mut resolution_prepared = HashMap::<(u64, String), String>::new();
    let mut fill_finals = Vec::<(u64, String)>::new();
    let mut resolution_finals = HashMap::<String, Vec<u64>>::new();

    for frame in &era.frames {
        let PaperLogFrame::Record(record) = &frame.frame else {
            return None;
        };
        match record {
            PaperLogRecord::MembershipChanged { reason, .. } if reason_moves_anchor(*reason) => {
                waiting_for_anchor_mark = true;
                anchor_sequence = None;
                promotion_marks.clear();
            }
            PaperLogRecord::PortfolioMark(mark) => {
                if mark.invalid.is_some() || mark.equity <= Decimal::ZERO {
                    return None;
                }
                if waiting_for_anchor_mark {
                    anchor_sequence = Some(frame.receipt.sequence.0);
                    waiting_for_anchor_mark = false;
                }
                promotion_marks.push(QualificationMarkReport {
                    cutoff_unix: mark.cutoff_unix,
                    cash: mark.cash,
                    equity: mark.equity,
                });
            }
            PaperLogRecord::FinancialPrepared { payload, .. } => match payload {
                FinancialPayload::Fill { economic, .. } => {
                    fill_prepared.insert(
                        receipt_key(frame.receipt),
                        economic.market.condition_id.0.clone(),
                    );
                }
                FinancialPayload::Resolution { condition_id, .. } => {
                    resolution_prepared.insert(receipt_key(frame.receipt), condition_id.0.clone());
                }
            },
            PaperLogRecord::FinancialFinal {
                prepared_receipt,
                result,
            } if completed_prepared
                .is_none_or(|completed| completed.contains(&prepared_receipt.sequence)) =>
            {
                match result {
                    FinancialResult::Fill { .. } => {
                        let condition = fill_prepared.get(&receipt_key(*prepared_receipt))?;
                        fill_finals.push((frame.receipt.sequence.0, condition.clone()));
                    }
                    FinancialResult::Resolution { .. } => {
                        let condition = resolution_prepared.get(&receipt_key(*prepared_receipt))?;
                        resolution_finals
                            .entry(condition.clone())
                            .or_default()
                            .push(frame.receipt.sequence.0);
                    }
                }
            }
            PaperLogRecord::QualificationStarted(_)
            | PaperLogRecord::QualificationSealed(_)
            | PaperLogRecord::RiskHaltChanged { .. }
            | PaperLogRecord::FeedIncidentChanged { .. }
            | PaperLogRecord::MembershipChanged { .. }
            | PaperLogRecord::FinancialFinal { .. } => {}
        }
    }

    let anchor_sequence = anchor_sequence?;
    let complete_days = complete_day_growth(&promotion_marks).ok()?.len();
    let causal_closes = fill_finals
        .iter()
        .filter(|(fill_sequence, condition)| {
            *fill_sequence > anchor_sequence
                && resolution_finals.get(condition).is_some_and(|resolutions| {
                    resolutions
                        .iter()
                        .any(|resolution_sequence| resolution_sequence > fill_sequence)
                })
        })
        .count();
    Some(QualificationCompletion {
        complete_days,
        causal_closes,
    })
}

fn reason_moves_anchor(reason: MembershipReason) -> bool {
    matches!(
        reason,
        MembershipReason::KnockoutInactivity
            | MembershipReason::KnockoutInactivityHardCap
            | MembershipReason::KnockoutUnderperformance
    )
}

struct DeclineReplayContext<'a> {
    frames: &'a [Arc<ScannedPaperFrame>],
    start_index: usize,
    source: &'a BTreeMap<u64, SourceObservation>,
    completed_financial_facts: &'a [CompletedFinancialFact],
    start_receipt: AppendReceipt,
}

fn financial_state_at_prefix(
    starting_bankroll: Decimal,
    facts: &[CompletedFinancialFact],
    financial_prefix: AppendReceipt,
) -> Result<FinancialFactState, QualificationError> {
    reduce_financial_facts(
        FinancialFactState::new(starting_bankroll),
        facts,
        |fact| fact.final_receipt.sequence <= financial_prefix.sequence,
        |_| Ok(true),
    )
}

fn recorded_fill_paper_prefix<'a>(
    frames_before_prepared: &'a [Arc<ScannedPaperFrame>],
    financial_prefix: AppendReceipt,
    evaluated_at_unix_ms: i64,
    previous_fill_financial_prefix: &mut Option<AppendReceipt>,
) -> Result<&'a [Arc<ScannedPaperFrame>], QualificationError> {
    let prefix = paper_prefix_at_financial_prefix(
        frames_before_prepared,
        financial_prefix,
        evaluated_at_unix_ms,
    )
    .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    if previous_fill_financial_prefix
        .is_some_and(|previous| financial_prefix.sequence < previous.sequence)
    {
        return insufficient("fill financial prefix regresses from the previous fill");
    }
    *previous_fill_financial_prefix = Some(financial_prefix);
    Ok(prefix)
}

async fn bind_final_receipts(
    decisions: &[crate::decision_replay::ReplayedDecision],
    fills: &[CompletedFill],
    decision_observations: &HashMap<
        pe_core_types::SourceTradeId,
        pe_execution_core::ObservationEvidence,
    >,
    started: &QualificationStarted,
    decline_context: &DeclineReplayContext<'_>,
) -> Result<(), QualificationError> {
    let mut matched_finals = HashSet::new();
    for decision in decisions {
        let terminal = &decision.post_boundary.body.terminal;
        if let Some(expected_decline) = terminal.decline.as_ref() {
            verify_winner_follow_decline_decision(
                &decision.continuation,
                &expected_decline.inputs,
                &expected_decline.outcome,
                decision_observations,
                started,
                decline_context,
            )
            .await?;
            continue;
        }
        if terminal.disposition != "fill" {
            continue;
        }
        let final_receipt = terminal.final_receipt.ok_or_else(|| {
            QualificationError::InsufficientEvidence(format!(
                "fill decision {} has no FinancialFinal receipt",
                decision.continuation.facts.source_trade_id
            ))
        })?;
        let mut candidates = fills
            .iter()
            .filter(|fill| fill.final_receipt == final_receipt);
        let fill = candidates.next().ok_or_else(|| {
            QualificationError::InsufficientEvidence(format!(
                "fill decision {} references no FinancialFinal",
                decision.continuation.facts.source_trade_id
            ))
        })?;
        if candidates.next().is_some() || !matched_finals.insert(receipt_key(final_receipt)) {
            return insufficient("multiple fill decisions bind the same FinancialFinal");
        }

        let continuation = &decision.continuation.facts;
        let decision_key = pe_strategy_winner_follow::evaluate::build_idempotency_key_parts(
            &TraderId(continuation.wallet).to_string(),
            &continuation.source_trade_id.0,
            &continuation.market_id.0.0,
            continuation.outcome_id.0,
            continuation.side,
            continuation.source_epoch,
        );
        let prepared_key = pe_strategy_winner_follow::evaluate::build_idempotency_key_parts(
            &TraderId(fill.operation.leader_wallet).to_string(),
            &fill.operation.source_trade_id.0,
            &fill.market_id,
            fill.outcome_id,
            fill.side,
            fill.operation.observed_at_bucket,
        );
        if decision_key != prepared_key
            || continuation.wallet != fill.operation.leader_wallet
            || continuation.source_trade_id != fill.operation.source_trade_id
            || continuation.source_epoch != fill.operation.observed_at_bucket
            || continuation.market_id.0.0 != fill.market_id
            || continuation.outcome_id.0 != fill.outcome_id
            || continuation.side != fill.side
            || decision_observations.get(&continuation.source_trade_id) != Some(&fill.observation)
            || continuation.applied_configuration_hash != fill.economic.applied_configuration_hash
            || continuation.applied_configuration_hash != started.hot_config_hash
            || fill.economic.version
                != if matches!(decision.continuation.financial_semantic(), 2 | 3) {
                    2
                } else {
                    1
                }
            || u32::from(fill.economic.version)
                != if matches!(started.financial_semantic_version, 2 | 3) {
                    2
                } else {
                    started.financial_semantic_version
                }
        {
            return insufficient(
                "fill decision, Prepared economics, and FinancialFinal identity/configuration disagree",
            );
        }
        verify_winner_follow_fill_decision(
            &decision.continuation,
            fill,
            started.starting_bankroll.to_decimal(),
        )?;
    }
    if matched_finals.len() != fills.len() {
        return insufficient("a FinancialFinal has no identical terminal fill decision");
    }
    Ok(())
}

fn verify_winner_follow_fill_decision(
    continuation: &DecisionContinuationV3,
    fill: &CompletedFill,
    starting_bankroll: Decimal,
) -> Result<(), QualificationError> {
    let frozen = &continuation.facts;
    let economic = &fill.economic;
    let configuration = &frozen.applied_configuration;
    if economic.applied_configuration_hash != frozen.applied_configuration_hash
        || economic.market.market_id != frozen.market_id.0.0
        || u16::from(economic.market.outcome_index) != frozen.outcome_id.0
        || economic.market.side != frozen.side
    {
        return insufficient(format!(
            "decision {} economic inputs differ from its frozen strategy basis",
            frozen.source_trade_id
        ));
    }

    let (signal, mode) =
        verify_winner_follow_economic_policy(continuation, economic, starting_bankroll)?;
    let mut intent =
        pe_strategy_winner_follow::WinnerFollowStrategy::new(configuration.winner_follow_config())
            .evaluate_at_price_with_limit(
                &signal,
                economic.sizing.all_in_price,
                if matches!(continuation.financial_semantic(), 2 | 3) {
                    economic.ladder.limit_price
                } else {
                    signal.leader_price
                },
                frozen.frozen_basis.win_rate_p,
                economic.risk.snapshot.clone(),
                frozen.frozen_basis.bankroll,
                mode,
            )
            .map_err(|error| {
                QualificationError::InsufficientEvidence(format!(
                    "decision {} recorded a fill but Winner-Follow replay declined: {:?}",
                    frozen.source_trade_id,
                    pe_strategy_winner_follow::WinnerFollowDeclineAudit::from(&error)
                ))
            })?;
    if continuation.version() == 7 && matches!(economic.sizing.mode, SizingModeAudit::Dollar { .. })
    {
        intent.contracts =
            pe_venue_polymarket::ladder::signed_share_contracts(economic.ladder.minimum_shares)
                .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    }
    verify_winner_follow_intent_plan(
        &intent,
        economic,
        continuation.version(),
        &frozen.source_trade_id,
    )?;
    if intent.market_id != frozen.market_id
        || intent.outcome_id != frozen.outcome_id
        || intent.side != frozen.side
        || intent.limit_price
            != if matches!(continuation.financial_semantic(), 2 | 3) {
                economic.ladder.limit_price
            } else {
                frozen.price
            }
        || intent.idempotency_key
            != pe_strategy_winner_follow::evaluate::build_idempotency_key_parts(
                &TraderId(frozen.wallet).to_string(),
                &frozen.source_trade_id.0,
                &frozen.market_id.0.0,
                frozen.outcome_id.0,
                frozen.side,
                frozen.source_epoch,
            )
    {
        return insufficient(format!(
            "decision {} Winner-Follow intent differs from durable fill economics",
            frozen.source_trade_id
        ));
    }
    Ok(())
}

fn verify_winner_follow_economic_policy(
    continuation: &DecisionContinuationV3,
    economic: &EconomicPrepared,
    starting_bankroll: Decimal,
) -> Result<(LeaderSignal, pe_strategy_winner_follow::ExecutionMode), QualificationError> {
    continuation
        .validate_authority()
        .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    let frozen = &continuation.facts;
    let configuration = &frozen.applied_configuration;
    let (signal, mode) = reconstruct_winner_follow_signal(continuation)?;
    let strategy =
        pe_strategy_winner_follow::WinnerFollowStrategy::new(configuration.winner_follow_config());
    let expected_sizing = match strategy.config().sizing_mode {
        pe_strategy_winner_follow::SizingMode::CashFraction { fraction } => {
            SizingModeAudit::Dollar {
                usd: pe_strategy_winner_follow::cash_fraction_budget(
                    fraction,
                    economic.balance.cash_before.to_decimal(),
                    starting_bankroll,
                )
                .ok_or_else(|| {
                    QualificationError::InsufficientEvidence(
                        "cash-fraction budget arithmetic failed".to_owned(),
                    )
                })?,
            }
        }
        pe_strategy_winner_follow::SizingMode::Kelly => SizingModeAudit::Kelly {
            fraction: strategy.effective_kelly_fraction(mode),
            probability: frozen.frozen_basis.win_rate_p,
        },
        pe_strategy_winner_follow::SizingMode::Dollar { usd } => SizingModeAudit::Dollar { usd },
        pe_strategy_winner_follow::SizingMode::Contract { contracts } => {
            SizingModeAudit::Contract { contracts }
        }
    };
    let band_floor =
        Price::new(configuration.min_fill_price.max(Decimal::ZERO)).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "decision {} frozen minimum fill price is invalid: {error}",
                frozen.source_trade_id
            ))
        })?;
    let band_ceiling_exclusive = Price::new(if configuration.max_fill_price > Decimal::ZERO {
        configuration.max_fill_price
    } else {
        Decimal::ONE
    })
    .map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "decision {} frozen maximum fill price is invalid: {error}",
            frozen.source_trade_id
        ))
    })?;
    if economic.sizing.mode != expected_sizing
        || economic.sizing.slippage_rate != strategy.config().slippage_rate
        || economic.balance.price_impact_cap_bps != configuration.price_impact_cap_bps
        || economic.balance.band_floor != band_floor
        || economic.balance.band_ceiling_exclusive != band_ceiling_exclusive
        || economic.balance.chase_ceiling
            != if matches!(continuation.financial_semantic(), 2 | 3) {
                Price::ONE
            } else {
                signal.leader_price
            }
        || economic.version
            != if matches!(continuation.financial_semantic(), 2 | 3) {
                2
            } else {
                1
            }
    {
        return insufficient(format!(
            "decision {} EconomicPrepared execution policy differs from its frozen configuration and signal",
            frozen.source_trade_id
        ));
    }
    Ok((signal, mode))
}

fn verify_winner_follow_intent_plan(
    intent: &pe_venue_core::OrderIntent,
    economic: &EconomicPrepared,
    continuation_version: u16,
    source_trade_id: &SourceTradeId,
) -> Result<(), QualificationError> {
    let allocation_matches = match economic.sizing.mode {
        SizingModeAudit::Kelly { .. } => ShareAmount::from_whole(intent.contracts.0)
            .is_ok_and(|shares| shares == economic.ladder.minimum_shares),
        SizingModeAudit::Contract { contracts } => {
            intent.contracts.0 == contracts
                && ShareAmount::from_whole(intent.contracts.0)
                    .is_ok_and(|shares| shares == economic.ladder.minimum_shares)
        }
        SizingModeAudit::Dollar { .. } if continuation_version == 7 => {
            pe_venue_polymarket::ladder::signed_share_contracts(economic.ladder.minimum_shares)
                .is_ok_and(|contracts| contracts == intent.contracts)
        }
        SizingModeAudit::Dollar { usd } => {
            usd.checked_div(economic.sizing.all_in_price.0)
                .map(|contracts| contracts.floor())
                == Some(Decimal::from(intent.contracts.0))
        }
    };
    if !allocation_matches
        || economic.sizing.minimum_shares != economic.ladder.minimum_shares
        || if economic.version == 2 {
            intent.limit_price != economic.ladder.limit_price
        } else {
            intent.limit_price != economic.balance.chase_ceiling
                || economic.ladder.limit_price > intent.limit_price
        }
    {
        return insufficient(format!(
            "decision {source_trade_id} Winner-Follow allocation or limit differs from its sized economic plan"
        ));
    }
    Ok(())
}

async fn replay_unavailable_risk_inputs(
    continuation: &DecisionContinuationV3,
    evidence: &WinnerFollowRiskInputEvidence,
    started: &QualificationStarted,
    context: &DeclineReplayContext<'_>,
) -> Result<Option<RiskInputsUnavailable>, QualificationError> {
    let Some(financial_prefix) = evidence.financial_prefix else {
        return Ok(Some(RiskInputsUnavailable::SnapshotSequenceMismatch));
    };
    let paper_prefix = paper_prefix_at_financial_prefix(
        &context.frames[context.start_index..],
        financial_prefix,
        evidence.evaluated_at_unix_ms,
    )
    .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    let financial = financial_state_at_prefix(
        started.starting_bankroll.to_decimal(),
        context.completed_financial_facts,
        financial_prefix,
    )?;
    let replay = RiskReplayContext {
        cash: financial.cash,
        positions: &financial.positions,
        fills: &financial.fills,
        settlements: &financial.settlements,
        last_completed: financial.last_completed,
        start_receipt: context.start_receipt,
        paper_prefix,
        source: context.source,
        prepared_received_unix_ms: evidence.evaluated_at_unix_ms,
        start_hot_config_hash: &started.hot_config_hash,
        financial_semantic_version: started.financial_semantic_version,
    };
    let evaluated_at_unix = evidence.evaluated_at_unix_ms.div_euclid(1_000);
    let snapshot = replayed_financial_snapshot(&replay, evaluated_at_unix)?;
    let current_prices = match replayed_risk_prices(
        &evidence.price_receipts,
        evidence.evaluated_at_unix_ms,
        &snapshot.positions,
        context.source,
    )
    .await
    {
        Ok(prices) => prices,
        Err(RiskPriceReplayError::Unavailable(RiskInputsUnavailable::PriceMissing)) => {
            return Ok(Some(RiskInputsUnavailable::PriceMissing));
        }
        Err(RiskPriceReplayError::Unavailable(cause)) => return Ok(Some(cause)),
        Err(RiskPriceReplayError::Insufficient(reason)) => return insufficient(reason),
    };
    let era = paper_era(paper_prefix.to_vec());
    let base = match build_paper_risk_base(
        &era,
        continuation.facts.wallet,
        &continuation.facts.market_id.0.0,
        evidence.proposed_debit,
        evidence.per_trade_cap_bps,
    ) {
        Ok(base) => base,
        Err(cause) => return Ok(Some(cause)),
    };
    let active_halts = active_risk_halts(&era);
    let latency_was_active =
        active_halts.contains(&(RiskHaltOwner::Paper, RiskHaltCause::CopyLatency));
    match build_paper_risk_snapshot_from_source_receipts(
        &base,
        &snapshot,
        &era,
        &current_prices,
        |receipt| {
            let Some(source) = context.source.get(&receipt.sequence.0) else {
                return Err(RiskInputsUnavailable::PriceMissing);
            };
            if source.receipt != receipt {
                return Err(RiskInputsUnavailable::PriceConflict);
            }
            Ok(source.received_unix_ms)
        },
        evaluated_at_unix,
        latency_was_active,
        continuation.financial_semantic(),
    ) {
        Ok(_) => Ok(None),
        Err(cause) => Ok(Some(cause)),
    }
}

async fn verify_winner_follow_decline_decision(
    continuation: &DecisionContinuationV3,
    inputs: &WinnerFollowDecisionInputs,
    expected: &pe_strategy_winner_follow::WinnerFollowDeclineAudit,
    decision_observations: &HashMap<SourceTradeId, ObservationEvidence>,
    started: &QualificationStarted,
    context: &DeclineReplayContext<'_>,
) -> Result<(), QualificationError> {
    let frozen = &continuation.facts;
    let actual = match inputs {
        WinnerFollowDecisionInputs::RiskInputsUnavailable { cause, evidence } => {
            let replayed =
                replay_unavailable_risk_inputs(continuation, evidence, started, context).await?;
            if replayed != Some(*cause) {
                return insufficient(format!(
                    "decision {} recorded unavailable risk input {cause} but causal replay produced {replayed:?}",
                    frozen.source_trade_id
                ));
            }
            pe_strategy_winner_follow::WinnerFollowDeclineAudit::RiskInputsUnavailable
        }
        WinnerFollowDecisionInputs::Evaluated { economic } => {
            if economic.applied_configuration_hash != frozen.applied_configuration_hash
                || economic.market.market_id != frozen.market_id.0.0
                || u16::from(economic.market.outcome_index) != frozen.outcome_id.0
                || economic.market.side != frozen.side
                || economic.observation.as_ref()
                    != decision_observations.get(&frozen.source_trade_id)
            {
                return insufficient(format!(
                    "decision {} decline economics differ from its frozen strategy basis",
                    frozen.source_trade_id
                ));
            }
            let (signal, mode) = verify_winner_follow_economic_policy(
                continuation,
                economic,
                started.starting_bankroll.to_decimal(),
            )?;
            let paper_prefix = paper_prefix_at_financial_prefix(
                &context.frames[context.start_index..],
                economic.risk.financial_prefix,
                economic.risk.evaluated_at_unix_ms,
            )
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
            let financial = financial_state_at_prefix(
                started.starting_bankroll.to_decimal(),
                context.completed_financial_facts,
                economic.risk.financial_prefix,
            )?;
            let replay = RiskReplayContext {
                cash: financial.cash,
                positions: &financial.positions,
                fills: &financial.fills,
                settlements: &financial.settlements,
                last_completed: financial.last_completed,
                start_receipt: context.start_receipt,
                paper_prefix,
                source: context.source,
                prepared_received_unix_ms: economic.risk.evaluated_at_unix_ms,
                start_hot_config_hash: &started.hot_config_hash,
                financial_semantic_version: started.financial_semantic_version,
            };
            let operation = crate::paper_recovery::PaperFillOperationIdentity {
                leader_wallet: frozen.wallet,
                source_trade_id: frozen.source_trade_id.clone(),
                observed_at_bucket: frozen.source_epoch,
            };
            let reconstructed =
                verify_economic(&operation, economic, &replay, Some(continuation), false).await?;
            match pe_strategy_winner_follow::WinnerFollowStrategy::new(
                frozen.applied_configuration.winner_follow_config(),
            )
            .evaluate_at_price_with_limit(
                &signal,
                reconstructed.sizing.all_in_price,
                if matches!(continuation.financial_semantic(), 2 | 3) {
                    reconstructed.ladder.limit_price
                } else {
                    signal.leader_price
                },
                frozen.frozen_basis.win_rate_p,
                reconstructed.risk.snapshot,
                frozen.frozen_basis.bankroll,
                mode,
            ) {
                Ok(intent) => {
                    return insufficient(format!(
                        "decision {} recorded decline {expected:?} but Winner-Follow replay emitted intent {intent:?}",
                        frozen.source_trade_id
                    ));
                }
                Err(error) => pe_strategy_winner_follow::WinnerFollowDeclineAudit::from(&error),
            }
        }
    };
    if &actual != expected {
        return insufficient(format!(
            "decision {} Winner-Follow decline differs: recorded {expected:?}, replayed {actual:?}",
            frozen.source_trade_id
        ));
    }
    Ok(())
}

fn reconstruct_winner_follow_signal(
    continuation: &DecisionContinuationV3,
) -> Result<(LeaderSignal, pe_strategy_winner_follow::ExecutionMode), QualificationError> {
    let frozen = &continuation.facts;
    let mode = crate::runtime_config::parse_execution_mode(&frozen.applied_configuration.mode)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(format!(
                "decision {} has an invalid frozen execution mode",
                frozen.source_trade_id
            ))
        })?;
    let incoming = continuation.incoming_trade().map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "decision {} cannot reconstruct its strategy signal: {error}",
            frozen.source_trade_id
        ))
    })?;
    Ok((
        LeaderSignal {
            leader: TraderId(incoming.wallet),
            venue: VenueId::polymarket(),
            market_id: incoming.market_id,
            outcome_id: incoming.outcome_id,
            action: frozen.pre_bucket_action,
            leader_side: incoming.side,
            leader_price: incoming.price,
            leader_size: incoming.contracts,
            observed_at: incoming.observed_at,
            received_at: incoming.received_at,
            reconstruction_quality: frozen.reconstruction_quality,
            source_trade_id: incoming.source_trade_id,
            action_confidence_ppm: frozen.action_confidence_ppm,
        },
        mode,
    ))
}

/// Return the fail-closed seal result required before applying a changed semantic hash.
/// An unchanged hash (including an unrelated artifact rebuild) does not seal.
#[must_use]
pub fn seal_if_semantic_drift(
    started: &QualificationStarted,
    proposed_hash: &str,
) -> Option<SealReason> {
    (started.hot_config_hash != proposed_hash).then(|| {
        SealReason::InsufficientEvidence(format!(
            "economic configuration changed from {} to {proposed_hash}",
            started.hot_config_hash
        ))
    })
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinancialEraPaths {
    pub paper_log: PathBuf,
    pub source_log: PathBuf,
    pub live_journal: PathBuf,
    pub paper_state: PathBuf,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
// The shell driver owns additive, fsynced transition receipts at the manifest top level. Rust owns
// and validates the semantic Start inputs below, but must remain able to inspect the manifest after
// any driver boundary has appended its receipt.
pub struct FinancialEraManifest {
    pub kind: String,
    pub state: String,
    pub activation_id: String,
    #[serde(default)]
    pub predecessor_start: Option<AppendReceipt>,
    pub generation: String,
    pub fresh_bankroll: CollateralAmount,
    pub target_revision: String,
    pub artifact_blake3: String,
    pub static_config_hash: String,
    pub ranking_batch_id: i64,
    pub membership: Vec<pe_core_types::WalletAddress>,
    pub schema_version: u32,
    pub parser_version: u32,
    pub financial_semantic_version: u32,
    pub start_unix: i64,
    pub paths: FinancialEraPaths,
    pub old_artifact_sha256: String,
    pub target_artifact_sha256: String,
    pub old_config_sha256: String,
    pub target_config_sha256: String,
    pub old_environment_sha256: String,
    pub target_environment_sha256: String,
    pub preparation: Option<FinancialEraPreparation>,
    #[serde(default)]
    pub stop_invoked: bool,
    #[serde(default)]
    pub service_was_active: Option<bool>,
    #[serde(default)]
    pub backup: Option<FinancialEraFileIdentity>,
    #[serde(default)]
    pub remote_census: Option<FinancialEraRemoteCensus>,
    #[serde(default)]
    pub guarded_logs: Option<BTreeMap<String, FinancialEraLogIdentity>>,
    #[serde(default)]
    pub start_receipt: Option<AppendReceipt>,
    #[serde(default)]
    pub started_unix: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinancialEraFileIdentity {
    pub path: PathBuf,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinancialEraLogIdentity {
    pub path: PathBuf,
    pub sha256: String,
    pub bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinancialEraRemoteCensus {
    pub paper_fills: u64,
    pub settled_markets: u64,
    pub paper_positions: u64,
    pub paper_bankroll: u64,
    pub fill_market_snapshots: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FinancialEraPreparation {
    pub start: QualificationStarted,
    pub expected_receipt: AppendReceipt,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FinancialEraCommand {
    Prepare,
    Start,
    RollbackCheck,
    /// The gates that are meaningful while the service is still *running* (#618). The activation
    /// driver runs this immediately before the stop, so a refusal costs no downtime, and again the
    /// moment the service is inert, so a refusal the shutdown itself caused is found in seconds
    /// rather than after the backup and integrity check.
    Preflight,
}

pub fn run_financial_era(
    command: FinancialEraCommand,
    manifest_path: &Path,
    config: &ServiceConfig,
    financial_config_rows_path: Option<&Path>,
) -> Result<String, QualificationError> {
    let bytes = fs::read(manifest_path)?;
    let manifest: FinancialEraManifest = serde_json::from_slice(&bytes)?;
    if manifest.predecessor_start.is_none() && !matches!(command, FinancialEraCommand::Preflight) {
        require_complete_source_prefix(&manifest.paths.source_log)?;
    }
    validate_financial_manifest(&manifest, config)?;
    match command {
        FinancialEraCommand::Prepare => {
            if manifest.state != "prepared" {
                return insufficient("financial-era prepare requires manifest state prepared");
            }
            validate_financial_target_config(config)?;
            let config_rows = read_financial_config_rows(financial_config_rows_path)?;
            let preparation = prepare_financial_era(&manifest, config, &config_rows)?;
            Ok(serde_json::to_string(&preparation)?)
        }
        FinancialEraCommand::Start => {
            validate_financial_target_config(config)?;
            let config_rows = read_financial_config_rows(financial_config_rows_path)?;
            start_financial_era(&manifest, config, &config_rows)
        }
        FinancialEraCommand::RollbackCheck => rollback_check_financial_era(&manifest, config),
        FinancialEraCommand::Preflight => {
            if manifest.predecessor_start.is_some() {
                // The same short answer as the first-era preflight below: local files and the small
                // paper log only. The source-log rebuild belongs to `prepare` and Start.
                validate_financial_target_config(config)?;
                let rows = read_financial_config_rows(financial_config_rows_path)?;
                let hot_config_hash = derive_successor_hot_config_hash(&rows, config)?;
                let accounts = verify_live_status_posture(&config.status_path)?;
                let frames = scan_paper_log(&manifest.paths.paper_log)?;
                let state =
                    PaperStateDb::open_read_only_allowing_unmigrated(&manifest.paths.paper_state)?;
                verify_successor_guards(&manifest, config, &frames, &state)?;
                return Ok(serde_json::to_string(&serde_json::json!({
                    "gates": [
                        "financial_manifest", "financial_target_config", "financial15_config_rows",
                        "live_status_posture", "successor_guards",
                    ],
                    "hot_config_hash": hot_config_hash,
                    "live_accounts": accounts.len(),
                }))?);
            }
            // Five gate groups: the manifest (already validated above), the staged target
            // configuration, the exported Financial15 rows, `status.json`, and the membership
            // proof. Four read a local file; the fifth reads the paper state. No log scan, so this
            // stays a short answer even when it runs with the service already stopped.
            validate_financial_target_config(config)?;
            let config_rows = read_financial_config_rows(financial_config_rows_path)?;
            let hot_config_hash = derive_hot_config_hash(&config_rows, config)?;
            let accounts = verify_live_status_posture(&config.status_path)?;
            // #624: this is the gate that cost 100 minutes of downtime. `prepare` evaluates the
            // membership proof roughly 95 minutes AFTER the stop, so a single member missing its
            // `position_validations` row was discovered with production already down and the
            // window unrecoverable. It is a local read, so it belongs here with the others.
            //
            // The opener is the one `prepare` itself uses: read-only, `query_only`, a 5s busy
            // timeout, and it admits an unmigrated schema. That matters because the PRE-stop
            // preflight runs while the live service still holds the database; WAL allows the
            // concurrent reader.
            //
            // This shrinks the exposure rather than removing it: a stopped service commits no
            // activity, so validations freeze at the stop, and the residual race between a passing
            // preflight and `prepare` collapses from ~100 minutes to the seconds in between.
            let state =
                PaperStateDb::open_read_only_allowing_unmigrated(&manifest.paths.paper_state)?;
            derive_membership_proofs_hash(&state, &manifest.membership)?;
            // Name what was proven. The driver records this, so a later reader can tell which gates
            // this observation covered and which ones only the post-stop preparation runs.
            Ok(serde_json::to_string(&serde_json::json!({
                "gates": [
                    "financial_manifest",
                    "financial_target_config",
                    "financial15_config_rows",
                    "live_status_posture",
                    "membership_proof",
                ],
                "hot_config_hash": hot_config_hash,
                "live_accounts": accounts.len(),
            }))?)
        }
    }
}

fn validate_financial_target_config(config: &ServiceConfig) -> Result<(), QualificationError> {
    if !config.supabase_authoritative
        || config.supabase_url.trim().is_empty()
        || config.supabase_secret_key.trim().is_empty()
    {
        return insufficient(
            "financial-era target requires authoritative mode, Supabase URL, and service-role credential",
        );
    }
    Ok(())
}

fn configured_live_journal_path(config: &ServiceConfig) -> PathBuf {
    config
        .event_log_path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."))
        .join("live_journal.log")
}

fn validate_financial_manifest(
    manifest: &FinancialEraManifest,
    config: &ServiceConfig,
) -> Result<(), QualificationError> {
    let configured_live_journal = configured_live_journal_path(config);
    if manifest.kind != FINANCIAL_ERA_KIND
        || manifest.paths.paper_log != config.event_log_path
        || manifest.paths.source_log != config.source_event_log_path
        || manifest.paths.live_journal != configured_live_journal
        || manifest.paths.paper_state != config.paper_state_db_path
    {
        return insufficient("financial-era manifest kind or configured paths differ");
    }
    Ok(())
}

fn read_financial_config_rows(path: Option<&Path>) -> Result<Vec<ConfigRow>, QualificationError> {
    let path = path.ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "financial-era prepare/start requires the exported Financial15 rows".to_owned(),
        )
    })?;
    Ok(serde_json::from_slice(&fs::read(path)?)?)
}

fn derive_hot_config_hash(
    rows: &[ConfigRow],
    config: &ServiceConfig,
) -> Result<String, QualificationError> {
    if rows.iter().any(|row| row.key == RISK_HALT_RELEASE_HASH_KEY) {
        return insufficient(
            "exported Financial15 rows must exclude the incident-only risk halt release",
        );
    }
    parse_config(
        rows,
        &RuntimeConfig::from_service_config(config),
        false,
        ConfigEra::Financial15,
    )
    .map(|runtime| runtime.canonical_hash())
    .map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "exported Financial15 rows are invalid: {error}"
        ))
    })
}

fn derive_successor_hot_config_hash(
    rows: &[ConfigRow],
    config: &ServiceConfig,
) -> Result<String, QualificationError> {
    let partitioned = crate::config_poller::partition_risk_halt_release_hash(rows);
    if let Some(warning) = partitioned.warning {
        tracing::warn!(?warning, "financial-era risk halt release row ignored");
    }
    derive_hot_config_hash(&partitioned.economic_rows, config)
}

impl PaperLogRecord {
    /// Parser identity of the financial Start writer.
    pub(crate) const START_PARSER_VERSION: u32 = 1;
}

fn verify_successor_guards(
    manifest: &FinancialEraManifest,
    config: &ServiceConfig,
    frames: &[Arc<ScannedPaperFrame>],
    state: &PaperStateDb,
) -> Result<LogTailBinding, QualificationError> {
    if i64::from(manifest.schema_version) != pe_paper_state::SCHEMA_VERSION
        || manifest.financial_semantic_version != FINANCIAL_SEMANTIC_VERSION
        || manifest.parser_version != PaperLogRecord::START_PARSER_VERSION
    {
        return insufficient("financial-era successor versions differ from compiled owners");
    }
    let bankroll = config.bankroll_usd.parse::<Decimal>().map_err(|error| {
        QualificationError::InsufficientEvidence(format!("invalid configured bankroll: {error}"))
    })?;
    if manifest.fresh_bankroll.to_decimal() != bankroll {
        return insufficient("financial-era successor bankroll differs from target configuration");
    }
    let era = paper_era(frames.to_vec());
    let Some((receipt, predecessor)) = &era.start else {
        return insufficient("financial-era successor has no predecessor Start");
    };
    if Some(*receipt) != manifest.predecessor_start {
        return insufficient("financial-era successor predecessor is not the latest Start");
    }
    if !crate::paper_recovery::generation_qualification_sealed(frames) {
        return insufficient("financial-era successor requires the generation qualification seal");
    }
    if !manifest.membership.is_empty()
        || manifest.ranking_batch_id != predecessor.ranking_batch_id
        || manifest.generation != predecessor.generation
    {
        return insufficient("financial-era successor membership, batch or generation differs");
    }
    if frames.iter().any(|frame| {
        matches!(&frame.frame, PaperLogFrame::Record(PaperLogRecord::QualificationStarted(start))
            if start.activation_id == manifest.activation_id)
    }) {
        return insufficient("financial-era successor activation id was already used");
    }
    let before = pe_execution_core::LiveJournal::verified_tail(&manifest.paths.live_journal)
        .map_err(|error| {
            QualificationError::InsufficientEvidence(format!("live journal: {error}"))
        })?;
    crate::paper_recovery::validate_successor_guards(
        frames,
        state,
        usize::from(before.last_sequence.is_some()),
    )
    .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    Ok(before)
}

fn rebuild_financial_source(path: &Path) -> Result<SourceReceiptIndex, QualificationError> {
    SourceReceiptIndex::replay(path).map_err(|error| {
        QualificationError::InsufficientEvidence(format!("financial-era source rebuild: {error}"))
    })
}

fn derive_membership_proofs_hash(
    state: &PaperStateDb,
    membership: &[pe_core_types::WalletAddress],
) -> Result<String, QualificationError> {
    let manifest = MembershipProofManifest::capture(state, membership).map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "financial-era membership proof capture failed: {error}"
        ))
    })?;
    MembershipProofBinding::encode(manifest).map_err(|error| {
        QualificationError::InsufficientEvidence(format!(
            "financial-era membership proof binding failed: {error}"
        ))
    })
}

fn retain_live_preparation_sources(
    prefix: &LogTailBinding,
    receipts: &HashSet<(EventSeq, blake3::Hash)>,
) -> Result<Vec<EventEnvelope>, QualificationError> {
    let mut source_envelopes = Vec::new();
    // The scanner visits each sequence once, in order. The prefix observer retains at most one
    // envelope per selected tuple, cloning only after membership succeeds; outer retained bytes
    // scale with selected payload bytes. Existing journal and recursive-reducer allocations are
    // outside this bound.
    if Scanner::walk_prefix(prefix, &mut |_, envelope| {
        if receipts.contains(&(envelope.seq, envelope.this_hash)) {
            source_envelopes.push(envelope.clone());
        }
    })?
    .is_none()
    {
        return insufficient("source prefix did not match its verified binding");
    }
    Ok(source_envelopes)
}

/// The `status.json` half of [`verify_live_preparation_posture`] (#618): the part of the posture
/// that is *only* meaningful against a running service — the account snapshot is not stale, no
/// dispatch work is pending or ready, and every account the status names is uniquely `off` and
/// unarmed. Returns those account ids, which the caller unions with the live journal's.
///
/// Split out so the activation driver can ask this question **before** it stops the service, and
/// again the moment the service is inert, instead of only after an hour of backup and integrity
/// work has already been spent (#545 attempt 15). Behaviour is unchanged: same predicates, same
/// order, same messages, same error variants.
fn verify_live_status_posture(
    status_path: &Path,
) -> Result<HashSet<AccountId>, QualificationError> {
    let status: serde_json::Value =
        serde_json::from_slice(&fs::read(status_path)?).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "financial-era live status is invalid: {error}"
            ))
        })?;
    let live = status
        .get("live")
        .and_then(serde_json::Value::as_object)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "financial-era live status block is absent".to_owned(),
            )
        })?;
    if live.get("stale").and_then(serde_json::Value::as_bool) != Some(false)
        || live
            .get("pending_dispatch_seeds")
            .and_then(serde_json::Value::as_u64)
            != Some(0)
        || live
            .get("ready_dispatch_seeds")
            .and_then(serde_json::Value::as_u64)
            != Some(0)
    {
        return insufficient("financial-era live status is stale or has pending dispatch work");
    }
    let status_accounts = live
        .get("accounts")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "financial-era live account status is absent".to_owned(),
            )
        })?;
    let mut account_ids = HashSet::new();
    for account in status_accounts {
        let account_id = account
            .get("account_id")
            .and_then(serde_json::Value::as_str)
            .ok_or_else(|| {
                QualificationError::InsufficientEvidence(
                    "financial-era live account identity is absent".to_owned(),
                )
            })?;
        let account_id = AccountId::new(account_id).map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "financial-era live account identity is invalid: {error}"
            ))
        })?;
        if account
            .get("requested_live_mode")
            .and_then(serde_json::Value::as_str)
            != Some("off")
            || account
                .get("effective_live_mode")
                .and_then(serde_json::Value::as_str)
                != Some("off")
            || account.get("armed").and_then(serde_json::Value::as_bool) != Some(false)
            || !account_ids.insert(account_id)
        {
            return insufficient(
                "financial-era prepare requires every live account to be uniquely off and unarmed",
            );
        }
    }
    Ok(account_ids)
}

pub(crate) fn verify_live_preparation_posture(
    live_path: &Path,
    source_log_path: &Path,
    status_path: &Path,
) -> Result<LogTailBinding, QualificationError> {
    let before = pe_execution_core::LiveJournal::verified_tail(live_path).map_err(|error| {
        QualificationError::InsufficientEvidence(format!("live journal: {error}"))
    })?;
    let recovery =
        pe_execution_core::live_journal::recovery_inventory(live_path, None).map_err(|error| {
            QualificationError::InsufficientEvidence(format!("live recovery inventory: {error}"))
        })?;
    if !recovery.open_orders.is_empty() {
        return insufficient("financial-era prepare found a nonterminal live order");
    }
    if !recovery.approved_admissions.is_empty() {
        return insufficient("financial-era prepare found an unmatched Approved admission");
    }

    let mut account_ids = verify_live_status_posture(status_path)?;

    #[derive(Deserialize)]
    struct LiveAccountEnvelope {
        account_id: AccountId,
    }
    for item in Reader::replay(live_path)? {
        let (_, envelope) = item?;
        let event: LiveAccountEnvelope =
            serde_json::from_slice(&envelope.payload).map_err(|error| {
                QualificationError::InsufficientEvidence(format!(
                    "live journal account envelope is invalid: {error}"
                ))
            })?;
        account_ids.insert(event.account_id);
    }
    let mut account_events = Vec::new();
    let mut receipts = HashSet::new();
    for account_id in account_ids {
        let events = pe_execution_core::live_journal::replay_account(live_path, &account_id)
            .map_err(|error| {
                QualificationError::InsufficientEvidence(format!(
                    "live journal account replay failed for {account_id}: {error}"
                ))
            })?;
        receipts.extend(crate::live_fanout::projection_source_receipts(
            &account_id,
            &events,
        ));
        account_events.push((account_id, events));
    }
    let scan = Scanner::inspect(source_log_path)?;
    let source_envelopes = retain_live_preparation_sources(&scan.verified_tail, &receipts)?;
    for (account_id, events) in account_events {
        let derived = crate::live_fanout::derive_projection_rows_with_sources(
            &account_id,
            &events,
            &source_envelopes,
        )
        .map_err(|error| {
            QualificationError::InsufficientEvidence(format!(
                "live journal strict reduction failed for {account_id}: {error}"
            ))
        })?;
        if !derived.pending_approved_admission_keys.is_empty() {
            return insufficient(format!(
                "financial-era prepare found an unmatched Approved admission for {account_id}"
            ));
        }
        if pe_execution_core::reconstruct_redemption_attempts(&events)
            .values()
            .any(|attempt| {
                pe_execution_core::redemption_posture(&attempt.state).closes_new_buy_admission
            })
        {
            return insufficient(format!(
                "financial-era prepare found unresolved live custody for {account_id}"
            ));
        }
    }

    let after = pe_execution_core::LiveJournal::verified_tail(live_path).map_err(|error| {
        QualificationError::InsufficientEvidence(format!("live journal: {error}"))
    })?;
    if after != before {
        return insufficient("live journal changed during financial-era preparation");
    }
    Ok(after)
}

fn prepare_financial_era(
    manifest: &FinancialEraManifest,
    config: &ServiceConfig,
    financial_config_rows: &[ConfigRow],
) -> Result<FinancialEraPreparation, QualificationError> {
    let successor = manifest.predecessor_start.is_some();
    if !successor {
        require_complete_source_prefix(&manifest.paths.source_log)?;
    }
    let paper_prefix = Scanner::verify(&manifest.paths.paper_log)?;
    let state = PaperStateDb::open_read_only_allowing_unmigrated(&manifest.paths.paper_state)?;
    let paper_frames = scan_paper_log(&manifest.paths.paper_log)?;
    let (source_prefix, live_prefix, hot_config_hash) = if successor {
        let live_prefix = verify_successor_guards(manifest, config, &paper_frames, &state)?;
        verify_live_status_posture(&config.status_path)?;
        let hot_config_hash = derive_successor_hot_config_hash(financial_config_rows, config)?;
        let index = rebuild_financial_source(&manifest.paths.source_log)?;
        let source_prefix = index.current_tail_binding().map_err(|error| {
            QualificationError::InsufficientEvidence(format!("financial-era source tail: {error}"))
        })?;
        let live_after =
            pe_execution_core::LiveJournal::verified_tail(&manifest.paths.live_journal).map_err(
                |error| QualificationError::InsufficientEvidence(format!("live journal: {error}")),
            )?;
        if live_after != live_prefix {
            return insufficient("live journal changed during financial-era preparation");
        }
        (source_prefix, live_prefix, hot_config_hash)
    } else {
        let source_prefix = Scanner::verify(&manifest.paths.source_log)?;
        let live_prefix = verify_live_preparation_posture(
            &configured_live_journal_path(config),
            &manifest.paths.source_log,
            &config.status_path,
        )?;
        if !state.open_decision_pending()?.is_empty() {
            return insufficient("financial-era prepare found an open decision");
        }
        if paper_frames.iter().any(|frame| {
            matches!(
                frame.frame,
                PaperLogFrame::Record(PaperLogRecord::QualificationStarted(_))
            )
        }) {
            return insufficient("financial era is already started");
        }
        let mut unmatched_prepared = HashSet::new();
        for frame in &paper_frames {
            match &frame.frame {
                PaperLogFrame::Record(PaperLogRecord::FinancialPrepared { .. })
                    if !unmatched_prepared.insert(receipt_key(frame.receipt)) =>
                {
                    return insufficient(
                        "financial-era prepare found a duplicate Prepared receipt",
                    );
                }
                PaperLogFrame::Record(PaperLogRecord::FinancialFinal {
                    prepared_receipt, ..
                }) if !unmatched_prepared.remove(&receipt_key(*prepared_receipt)) => {
                    return insufficient("financial-era prepare found an unmatched Final");
                }
                _ => {}
            }
        }
        if !unmatched_prepared.is_empty() {
            return insufficient("financial-era prepare found an unmatched Prepared");
        }
        (
            source_prefix,
            live_prefix,
            derive_hot_config_hash(financial_config_rows, config)?,
        )
    };
    let membership_proofs_hash = derive_membership_proofs_hash(&state, &manifest.membership)?;
    let start = QualificationStarted {
        starting_bankroll: manifest.fresh_bankroll,
        paper_prefix: TailBinding::from(&paper_prefix),
        source_prefix: TailBinding::from(&source_prefix),
        live_prefix: TailBinding::from(&live_prefix),
        artifact_blake3: manifest.artifact_blake3.clone(),
        static_config_hash: manifest.static_config_hash.clone(),
        hot_config_hash,
        generation: manifest.generation.clone(),
        activation_id: manifest.activation_id.clone(),
        ranking_batch_id: manifest.ranking_batch_id,
        membership: manifest.membership.clone(),
        membership_proofs_hash,
        schema_version: manifest.schema_version,
        parser_version: manifest.parser_version,
        financial_semantic_version: manifest.financial_semantic_version,
    };
    let envelope = financial_start_envelope(manifest, &start)?;
    let next_sequence = paper_prefix
        .last_sequence
        .map_or(Some(0), |sequence| sequence.0.checked_add(1))
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence("Start sequence overflow".to_owned())
        })?;
    let (_, _, this_hash) = compute_hashes(HashInput {
        seq: EventSeq(next_sequence),
        source_id: &envelope.source_id,
        schema_version: envelope.schema_version,
        parser_version: envelope.parser_version,
        observed_at: &envelope.observed_at,
        received_at: &envelope.received_at,
        content_type: &envelope.content_type,
        prev_hash: &paper_prefix.last_hash,
        payload: &envelope.payload,
    })?;
    Ok(FinancialEraPreparation {
        start,
        expected_receipt: AppendReceipt {
            sequence: EventSeq(next_sequence),
            this_hash,
        },
    })
}

fn start_financial_era(
    manifest: &FinancialEraManifest,
    config: &ServiceConfig,
    financial_config_rows: &[ConfigRow],
) -> Result<String, QualificationError> {
    if manifest.predecessor_start.is_none() {
        require_complete_source_prefix(&manifest.paths.source_log)?;
    }
    if manifest.state != "guarded" && manifest.state != "started" {
        return insufficient("financial-era start requires guarded or started state");
    }
    let preparation = manifest.preparation.as_ref().ok_or_else(|| {
        QualificationError::InsufficientEvidence(
            "financial-era manifest has no verified preparation".to_owned(),
        )
    })?;
    let frames = scan_paper_log(&manifest.paths.paper_log)?;
    let latest = if manifest.predecessor_start.is_some() {
        paper_era(frames)
    } else {
        crate::paper_recovery::paper_generation(frames)
    };
    if latest.start.as_ref().map(|(receipt, _)| *receipt) != manifest.predecessor_start {
        if let Some((receipt, start)) = latest.start
            && receipt == preparation.expected_receipt
            && start.as_ref() == &preparation.start
        {
            return Ok(serde_json::to_string(&receipt)?);
        }
        return insufficient("paper log contains a different QualificationStarted suffix");
    }
    let current = Scanner::verify(&manifest.paths.paper_log)?;
    if TailBinding::from(&current) != preparation.start.paper_prefix {
        return insufficient("paper tail changed after financial-era preparation");
    }
    let recomputed = prepare_financial_era(manifest, config, financial_config_rows)?;
    if &recomputed != preparation {
        return insufficient("financial-era preparation differs from the verified manifest inputs");
    }
    let state = PaperStateDb::open(&manifest.paths.paper_state)?;
    if manifest.predecessor_start.is_none() && !state.open_decision_pending()?.is_empty() {
        return insufficient("financial-era start found an open decision");
    }
    state.reset_financial_era(
        preparation.expected_receipt,
        manifest.fresh_bankroll,
        manifest.predecessor_start,
    )?;
    let expected = LogTailBinding {
        path: current.path,
        physical_tail: current.physical_tail,
        last_sequence: current.last_sequence,
        last_hash: current.last_hash,
    };
    let mut writer = Writer::open_with_expected_tail(&manifest.paths.paper_log, &expected)?;
    let receipt = writer.append_synced(financial_start_envelope(manifest, &preparation.start)?)?;
    if receipt != preparation.expected_receipt {
        return insufficient("synchronized QualificationStarted receipt differs from preparation");
    }
    Ok(serde_json::to_string(&receipt)?)
}

fn rollback_check_financial_era(
    manifest: &FinancialEraManifest,
    config: &ServiceConfig,
) -> Result<String, QualificationError> {
    let successor = manifest.predecessor_start.is_some();
    if !successor {
        require_complete_source_prefix(&manifest.paths.source_log)?;
    }
    validate_financial_manifest(manifest, config)?;
    let scan = Scanner::inspect(&manifest.paths.paper_log)?;
    let frames = scan_verified_paper_prefix(
        &manifest.paths.paper_log,
        scan.verified_tail.physical_tail,
        scan.incomplete_tail.is_none(),
    )?;
    let latest = if manifest.predecessor_start.is_some() {
        paper_era(frames)
    } else {
        crate::paper_recovery::paper_generation(frames)
    };
    // The preparation recorded at `guarded` holds the authenticated source anchor.
    let continuity = if successor {
        manifest
            .preparation
            .as_ref()
            .map(|preparation| {
                verify_financial_source_continuity(
                    &manifest.paths.source_log,
                    &preparation.start.source_prefix,
                )
            })
            .transpose()?
    } else {
        None
    };
    if latest.start.as_ref().map(|(receipt, _)| *receipt) != manifest.predecessor_start {
        let preparation = manifest.preparation.as_ref().ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "complete Start exists without a prepared manifest identity".to_owned(),
            )
        })?;
        let Some((receipt, start)) = latest.start else {
            return insufficient("financial-era predecessor Start is absent");
        };
        if receipt != preparation.expected_receipt || start.as_ref() != &preparation.start {
            return insufficient("complete Start differs from the financial-era manifest");
        }
        let mut result = serde_json::json!({"complete_start": true, "receipt": receipt});
        if successor {
            result["start_state"] = serde_json::json!("complete");
            if let Some(continuity) = continuity {
                result["source_continuity"] = continuity;
            }
        }
        return Ok(serde_json::to_string(&result)?);
    }
    if successor {
        // A refused, stopped attempt must remain recoverable even after its status sample expires.
        let live = pe_execution_core::LiveJournal::verified_tail(&manifest.paths.live_journal)
            .map_err(|error| {
                QualificationError::InsufficientEvidence(format!("live journal: {error}"))
            })?;
        if live.last_sequence.is_some() {
            return insufficient("financial-era rollback found live-journal records");
        }
    } else {
        verify_live_preparation_posture(
            &configured_live_journal_path(config),
            &config.source_event_log_path,
            &config.status_path,
        )?;
    }
    let mut repaired = false;
    if scan.incomplete_tail.is_some() {
        let preparation = manifest.preparation.as_ref().ok_or_else(|| {
            QualificationError::InsufficientEvidence(
                "rollback-check has no trusted prepared paper tail".to_owned(),
            )
        })?;
        let expected = LogTailBinding {
            path: scan.verified_tail.path.clone(),
            physical_tail: preparation.start.paper_prefix.physical_tail,
            last_sequence: preparation.start.paper_prefix.last_sequence,
            last_hash: tail_hash(&preparation.start.paper_prefix)?,
        };
        Writer::open_with_expected_tail(&manifest.paths.paper_log, &expected)?;
        repaired = true;
    }
    let mut result = serde_json::json!({"complete_start": false, "repaired": repaired});
    if successor {
        result["start_state"] = serde_json::json!(if repaired { "partial" } else { "absent" });
        if let Some(continuity) = continuity {
            result["source_continuity"] = continuity;
        }
    }
    Ok(serde_json::to_string(&result)?)
}

fn verify_financial_source_continuity(
    path: &Path,
    anchor: &TailBinding,
) -> Result<serde_json::Value, QualificationError> {
    let index = rebuild_financial_source(path)?;
    let tail = index.current_tail_binding().map_err(|error| {
        QualificationError::InsufficientEvidence(format!("financial-era source tail: {error}"))
    })?;
    let authenticated_end = if let Some(sequence) = anchor.last_sequence {
        let receipt = index.receipt_at(sequence).map_err(|error| {
            QualificationError::InsufficientEvidence(format!("guarded source receipt: {error}"))
        })?;
        let hash = tail_hash(anchor)?;
        if receipt.is_none_or(|(receipt, _)| receipt.this_hash != hash) {
            return insufficient("guarded source receipt differs from the authenticated index");
        }
        if tail.last_sequence == Some(sequence) {
            tail.physical_tail
        } else {
            let next = sequence.0.checked_add(1).ok_or_else(|| {
                QualificationError::InsufficientEvidence(
                    "guarded source sequence overflow".to_owned(),
                )
            })?;
            let (next_receipt, _) = index
                .receipt_at(EventSeq(next))
                .map_err(|error| {
                    QualificationError::InsufficientEvidence(format!(
                        "guarded source successor: {error}"
                    ))
                })?
                .ok_or_else(|| {
                    QualificationError::InsufficientEvidence(
                        "guarded source successor is absent".to_owned(),
                    )
                })?;
            let binding = LogTailBinding {
                last_sequence: Some(next_receipt.sequence),
                last_hash: next_receipt.this_hash,
                ..tail
            };
            let start = usize::try_from(next).map_err(|error| {
                QualificationError::InsufficientEvidence(format!(
                    "guarded source sequence: {error}"
                ))
            })?;
            let count = start.checked_add(1).ok_or_else(|| {
                QualificationError::InsufficientEvidence("guarded source index overflow".to_owned())
            })?;
            index
                .checkpoint_suffix(start, count, &binding)
                .map_err(|error| {
                    QualificationError::InsufficientEvidence(format!("guarded source end: {error}"))
                })?
                .first()
                .and_then(|metadata| metadata.byte_offset)
                .ok_or_else(|| {
                    QualificationError::InsufficientEvidence(
                        "guarded source end is absent".to_owned(),
                    )
                })?
        }
    } else {
        if tail_hash(anchor)? != blake3::Hash::from_bytes([0; 32]) {
            return insufficient("empty guarded source anchor has a nonempty hash");
        }
        pe_event_log::HEADER_LEN
    };
    if authenticated_end != anchor.physical_tail {
        return insufficient("guarded source end offset differs from the authenticated index");
    }
    Ok(serde_json::json!({
        "authenticated": true,
        "anchor": {"sequence": anchor.last_sequence, "hash": anchor.last_hash,
                   "end_offset": anchor.physical_tail},
    }))
}

static ROLLBACK_PREFIX_COPY_SEQUENCE: std::sync::atomic::AtomicU64 =
    std::sync::atomic::AtomicU64::new(0);

fn scan_verified_paper_prefix(
    path: &Path,
    verified_tail: u64,
    complete_file: bool,
) -> Result<Vec<Arc<ScannedPaperFrame>>, QualificationError> {
    if complete_file {
        return Ok(scan_paper_log(path)?);
    }

    let ordinal = ROLLBACK_PREFIX_COPY_SEQUENCE.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let temporary_path = std::env::temp_dir().join(format!(
        ".pe-financial-era-prefix-{}-{ordinal}.log",
        std::process::id()
    ));
    let mut options = fs::OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt as _;
        options.mode(0o600);
    }
    let mut target = options.open(&temporary_path)?;
    let result = (|| -> Result<Vec<Arc<ScannedPaperFrame>>, QualificationError> {
        use std::io::Read as _;

        let source = fs::File::open(path)?;
        let copied = std::io::copy(&mut source.take(verified_tail), &mut target)?;
        if copied != verified_tail {
            return insufficient(
                "rollback-check could not copy the complete verified paper prefix",
            );
        }
        target.sync_all()?;
        drop(target);
        Ok(scan_paper_log(&temporary_path)?)
    })();
    let cleanup = fs::remove_file(&temporary_path);
    let frames = result?;
    cleanup?;
    Ok(frames)
}

fn start_envelope(
    start: &QualificationStarted,
    start_unix: i64,
) -> Result<EnvelopeIn, QualificationError> {
    let timestamp = OffsetDateTime::from_unix_timestamp(start_unix).map_err(|error| {
        QualificationError::InsufficientEvidence(format!("invalid Start timestamp: {error}"))
    })?;
    Ok(EnvelopeIn {
        source_id: SourceId(QUALIFICATION_SOURCE_ID.to_owned()),
        schema_version: PAPER_LOG_SCHEMA_VERSION,
        parser_version: start.parser_version,
        observed_at: SourceTimestamp(timestamp),
        received_at: ReceivedAt(timestamp),
        content_type: ContentType::Json,
        payload: serde_json::to_vec(&PaperLogRecord::QualificationStarted(Arc::new(
            start.clone(),
        )))?,
    })
}

fn financial_start_envelope(
    manifest: &FinancialEraManifest,
    start: &QualificationStarted,
) -> Result<EnvelopeIn, QualificationError> {
    let mut envelope = start_envelope(start, manifest.start_unix)?;
    if manifest.predecessor_start.is_some() {
        envelope.parser_version = PaperLogRecord::START_PARSER_VERSION;
    }
    Ok(envelope)
}

fn verify_paper_prepared_freshness(
    decision: &crate::decision_replay::ReplayedDecision,
    source: &BTreeMap<u64, SourceObservation>,
) -> Result<(), QualificationError> {
    if !matches!(decision.continuation.version(), 5..=7) {
        return Ok(());
    }
    if decision.post_boundary.body.terminal.reason == "paper_stale_before_prepared"
        && decision.post_boundary.body.authority
            != crate::decision_replay::AuthorityEvidence::not_read("terminal_before_fill_authority")
    {
        return insufficient("paper Prepared expiry contradicts the terminal authority");
    }
    let Some(now) =
        crate::decision_replay::paper_prepared_gate_clock(&decision.post_boundary.body.clocks)
            .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?
    else {
        return Ok(());
    };
    let policy = decision
        .continuation
        .facts
        .paper_freshness_policy
        .ok_or_else(|| {
            QualificationError::InsufficientEvidence("paper freshness policy is missing".to_owned())
        })?;
    let (source_time, _) = decision
        .continuation
        .verified_source_time(&mut |receipt| {
            let source = decision_source_receipt(source, receipt)?;
            Ok::<_, QualificationError>(CompleteActivityPage {
                payload: source.payload.clone(),
                observed_at: source.observed_at.clone(),
                received_at: source.received_at.clone(),
                source_id: source.source_id.clone(),
                schema_version: source.schema_version,
                parser_version: source.parser_version,
                content_type: source.content_type.clone(),
            })
        })
        .map_err(|error| QualificationError::InsufficientEvidence(error.to_string()))?;
    let terminal = &decision.post_boundary.body.terminal;
    let expired = policy.expired(source_time, now);
    if expired != (terminal.reason == "paper_stale_before_prepared")
        || (!expired && terminal.disposition != "fill")
    {
        return insufficient(
            "paper Prepared freshness predicate contradicts the terminal disposition",
        );
    }
    Ok(())
}

/// Capture the production Start membership binding for deterministic financial scenarios.
#[cfg(feature = "scenario")]
pub fn scenario_membership_proofs_hash(
    state: &PaperStateDb,
    membership: &[pe_core_types::WalletAddress],
) -> Result<String, QualificationError> {
    derive_membership_proofs_hash(state, membership)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
#[path = "."]
mod tests {
    #[path = "qualification/selection_oracle.rs"]
    mod selection_oracle;

    use pe_core_types::{
        BasisPoints, KellyFraction, LeaderAction, PolymarketConditionId, PolymarketTokenId,
        Probability, ProbabilityPpm, RawHttpAttempt, RawHttpResponse, SourceTradeId, WalletAddress,
    };
    use pe_event_log::EventEnvelope;
    use pe_execution_core::live_journal::{LivePositionEvidenceAudit, LivePositionPageAudit};
    use pe_execution_core::{
        AdmissionReceipts, EconomicInputs, LiveAdmissionArtifact, SizingModeAudit,
    };
    use pe_execution_core::{
        BalanceAudit, ECONOMIC_PREPARED_VERSION, FeeAudit, LadderAskAudit, LadderPlanAudit,
        LiveAccountStateAudit, LiveAdmissionArtifactAudit, LiveAdmissionEvaluationAudit,
        LiveControlMode, LiveFillProjectionIdentity, LiveJournal, LiveJournalPayload,
        LiveMarketEvidenceAudit, LiveOrderIdentity, LiveOrderPreparedAudit, MarketSelection,
        ObservationEvidence, SizingAudit,
    };
    use pe_resolver_card::{
        VENUE_SETTLEMENT_SCHEMA_VERSION, VenueResolutionStatus, VenueSettlementRecord,
    };
    use pe_venue_polymarket::{
        BuySizing, CanaryV2Client, CompactFeeSchedule, PreparedPolymarketBuy, SDK_VERSION,
        parse_compact_market, plan_sized_buy,
    };
    use rust_decimal_macros::dec;

    use super::*;
    use crate::paper_recovery::PaperEra;

    fn financial_config_rows() -> Vec<ConfigRow> {
        [
            ("active_watchlist_size", "100", "integer"),
            ("mode", "paper", "text"),
            ("max_fill_price", "0.85", "decimal"),
            ("min_fill_price", "0.15", "decimal"),
            ("min_resolution_horizon_secs", "60", "integer"),
            ("max_resolution_horizon_secs", "172800", "integer"),
            ("price_impact_cap_bps", "100", "integer"),
            ("flip_human_approved", "false", "bool"),
            (
                "kelly_fraction_above_default_human_approved",
                "false",
                "bool",
            ),
            ("per_trade_cap", "unlimited", "text"),
            ("slippage_rate", "0.01", "decimal"),
            ("sizing_mode", "dollar", "text"),
            ("sizing_dollar_usd", "25", "decimal"),
            ("sizing_contracts", "1", "integer"),
        ]
        .into_iter()
        .map(|(key, value, value_type)| ConfigRow {
            key: key.to_owned(),
            value: value.to_owned(),
            value_type: value_type.to_owned(),
        })
        .collect()
    }

    fn started(hash: &str) -> QualificationStarted {
        QualificationStarted {
            starting_bankroll: CollateralAmount::from_decimal_exact(dec!(100)).unwrap(),
            paper_prefix: TailBinding {
                physical_tail: 5,
                last_sequence: None,
                last_hash: "00".repeat(32),
            },
            source_prefix: TailBinding {
                physical_tail: 5,
                last_sequence: None,
                last_hash: "00".repeat(32),
            },
            live_prefix: TailBinding {
                physical_tail: 5,
                last_sequence: None,
                last_hash: "00".repeat(32),
            },
            artifact_blake3: "artifact".to_owned(),
            static_config_hash: "static".to_owned(),
            hot_config_hash: hash.to_owned(),
            generation: "g557".to_owned(),
            activation_id: "act-557".to_owned(),
            ranking_batch_id: 7,
            membership: vec![WalletAddress::from_hex(&format!("0x{}", "1".repeat(40))).unwrap()],
            membership_proofs_hash: "membership".to_owned(),
            schema_version: 3,
            parser_version: 1,
            financial_semantic_version: 1,
        }
    }

    /// PASS: a sealed live tail may extend the Start tail, while regression and a changed binding
    /// at the same sequence both fail closed before live-wrapper replay.
    #[test]
    fn sealed_live_tail_must_extend_the_exact_start_boundary() {
        let start = TailBinding {
            physical_tail: 100,
            last_sequence: Some(EventSeq(4)),
            last_hash: blake3::hash(b"start").to_hex().to_string(),
        };
        let extension = TailBinding {
            physical_tail: 140,
            last_sequence: Some(EventSeq(5)),
            last_hash: blake3::hash(b"seal").to_hex().to_string(),
        };
        verify_tail_extension(&start, &extension, "live journal").unwrap();

        let preceding = TailBinding {
            physical_tail: 90,
            last_sequence: Some(EventSeq(3)),
            last_hash: blake3::hash(b"preceding").to_hex().to_string(),
        };
        assert!(matches!(
            verify_tail_extension(&start, &preceding, "live journal"),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("precedes its Start prefix")
        ));

        let changed_boundary = TailBinding {
            physical_tail: start.physical_tail,
            last_sequence: start.last_sequence,
            last_hash: blake3::hash(b"changed").to_hex().to_string(),
        };
        assert!(matches!(
            verify_tail_extension(&start, &changed_boundary, "live journal"),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("changes its Start boundary")
        ));
    }

    #[tokio::test]
    async fn qualification_retired_inside_verifier_keeps_existing_report() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.log");
        let mut writer = Writer::open(&source).unwrap();
        for _ in 0..2 {
            writer
                .append_synced(start_envelope(&started("fixture"), 100).unwrap())
                .unwrap();
        }
        let tail = writer.verified_tail().unwrap();
        drop(writer);
        let frames = Reader::replay_with_offsets(&source)
            .unwrap()
            .map(Result::unwrap)
            .collect::<Vec<_>>();
        let options = QualifyOptions {
            paper_log: dir.path().join("paper.log"),
            source_log: source.clone(),
            live_journal: None,
            paper_state: dir.path().join("paper.db"),
            seal_hash: "fixture".to_owned(),
            output: dir.path().join("report.json"),
        };
        fs::write(&options.output, b"existing report\n").unwrap();
        let error = run_qualify_with_verifier(&options, async {
            verify_recorded_prefix_with_capture(&source, &TailBinding::from(&tail), |_| {
                pe_event_log::RetentionAuthority {
                    format_version: 1,
                    epoch: 1,
                    advanced_at: 100,
                    boundary: pe_event_log::RetentionBoundary {
                        sequence: frames[1].1,
                        offset: frames[1].0,
                    },
                    chain_head: frames[0].2.this_hash,
                    pins: Vec::new(),
                    retained_tail: (&tail).into(),
                    feed: Vec::new(),
                }
                .write(&source)
                .unwrap();
                Ok(tail.clone())
            })?;
            unreachable!()
        })
        .await
        .unwrap_err();
        assert!(matches!(
            error,
            QualificationError::EventLog(pe_event_log::LogError::Retired { .. })
        ));
        assert_eq!(fs::read(&options.output).unwrap(), b"existing report\n");
    }

    /// PASS: a diagnostic invocation without the live journal emits typed insufficient evidence
    /// and cannot claim exact replay.
    #[tokio::test]
    async fn omitted_live_journal_is_not_pass_or_exact() {
        let temp = tempfile::tempdir().unwrap();
        let output = temp.path().join("qualification.json");
        let options = QualifyOptions {
            paper_log: temp.path().join("missing-paper.log"),
            source_log: temp.path().join("missing-source.log"),
            live_journal: None,
            paper_state: temp.path().join("missing-paper.db"),
            seal_hash: "not-a-seal".to_owned(),
            output: output.clone(),
        };

        let (verdict, _) = run_qualify(&options).await.unwrap();
        let report: QualificationReport =
            serde_json::from_slice(&fs::read(output).unwrap()).unwrap();
        assert_eq!(verdict, QualificationVerdict::InsufficientEvidence);
        assert_eq!(report.verdict, QualificationVerdict::InsufficientEvidence);
        assert!(!report.replay.exact);
        assert!(
            report
                .reasons
                .iter()
                .any(|reason| reason.contains("live journal is required"))
        );
    }

    #[tokio::test]
    async fn semantic_one_start_refuses_qualify_before_replacing_report() {
        let temp = tempfile::tempdir().unwrap();
        let paper_log = temp.path().join("paper.log");
        let mut writer = Writer::open(&paper_log).unwrap();
        writer
            .append_synced(start_envelope(&started("old"), 100).unwrap())
            .unwrap();
        drop(writer);
        let output = temp.path().join("report.json");
        fs::write(&output, b"existing report\n").unwrap();
        let options = QualifyOptions {
            paper_log,
            source_log: temp.path().join("missing-source.log"),
            live_journal: None,
            paper_state: temp.path().join("missing-paper.db"),
            seal_hash: "old-seal".to_owned(),
            output: output.clone(),
        };
        assert!(matches!(
            run_qualify(&options).await,
            Err(QualificationError::InsufficientEvidence(_))
        ));
        assert_eq!(fs::read(output).unwrap(), b"existing report\n");
    }

    #[tokio::test]
    async fn semantic_one_start_before_unreadable_frame_keeps_existing_report() {
        let temp = tempfile::tempdir().unwrap();
        let paper_log = temp.path().join("paper.log");
        let mut writer = Writer::open(&paper_log).unwrap();
        writer
            .append_synced(start_envelope(&started("old"), 100).unwrap())
            .unwrap();
        writer
            .append_synced(start_envelope(&started("torn"), 101).unwrap())
            .unwrap();
        drop(writer);
        // A torn write: the second frame loses its last bytes.
        let torn_len = fs::metadata(&paper_log).unwrap().len() - 3;
        fs::OpenOptions::new()
            .write(true)
            .open(&paper_log)
            .unwrap()
            .set_len(torn_len)
            .unwrap();
        let output = temp.path().join("report.json");
        fs::write(&output, b"existing report\n").unwrap();
        let options = QualifyOptions {
            paper_log,
            source_log: temp.path().join("missing-source.log"),
            live_journal: None,
            paper_state: temp.path().join("missing-paper.db"),
            seal_hash: "old-seal".to_owned(),
            output: output.clone(),
        };
        assert!(matches!(
            run_qualify(&options).await,
            Err(QualificationError::InsufficientEvidence(_))
        ));
        assert_eq!(fs::read(output).unwrap(), b"existing report\n");
    }

    /// PASS: qualification delegates source-id, schema-version, and parser-version rejection to
    /// the canonical prefix reader for hash-valid current-event envelopes.
    #[test]
    fn live_prefix_rejects_every_unsupported_canonical_envelope_contract() {
        let contracts = [
            ("wrong-source", 2_u32, 1_u32, "source"),
            ("ordinary-live-execution", 99, 1, "schema"),
            ("ordinary-live-execution", 2, 99, "parser"),
        ];
        for (source_id, schema_version, parser_version, label) in contracts {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join(format!("wrong-{label}.log"));
            let mut writer = Writer::open(&path).unwrap();
            let start = TailBinding::from(&Scanner::verify(&path).unwrap());
            let timestamp = OffsetDateTime::from_unix_timestamp(1_700_000_100).unwrap();
            let event = pe_execution_core::LiveJournalEvent {
                account_id: AccountId::new("qualification-test").unwrap(),
                seq: 0,
                timestamp,
                payload: pe_execution_core::LiveJournalPayload::ModeTransitionApplied(
                    pe_execution_core::LiveModeTransitionAudit {
                        requested: pe_execution_core::LiveControlMode::LiveTiny,
                        previous_effective: pe_execution_core::LiveControlMode::Off,
                        new_effective: pe_execution_core::LiveControlMode::LiveTiny,
                        reason: pe_execution_core::LiveModeTransitionReason::Armed,
                    },
                ),
            };
            let receipt = writer
                .append_synced(EnvelopeIn {
                    source_id: SourceId(source_id.to_owned()),
                    schema_version,
                    parser_version,
                    observed_at: SourceTimestamp(timestamp),
                    received_at: ReceivedAt(timestamp),
                    content_type: ContentType::Json,
                    payload: serde_json::to_vec(&event).unwrap(),
                })
                .unwrap();
            drop(writer);
            let sealed = TailBinding::from(&Scanner::verify(&path).unwrap());

            assert!(matches!(
                pe_execution_core::LiveJournal::replay_prefix(&path, receipt.sequence),
                Err(pe_execution_core::LiveJournalError::UnexpectedEnvelope)
            ));
            assert!(matches!(
                replay_live_prefix(&path, &start, &sealed),
                Err(QualificationError::InsufficientEvidence(reason))
                    if reason.contains("unsupported envelope")
            ));
        }
    }

    #[test]
    fn source_universe_skips_bracket_positions_pages_and_rejects_mixed_pages() {
        // A recorded `/positions` page shares the activity envelope identity (production
        // source log, seq 414 onward); its rows carry no `type` and no trade.
        let positions = br#"[{"proxyWallet":"0x1111111111111111111111111111111111111111","asset":"123","conditionId":"0xc","outcomeIndex":0,"size":5,"negativeRisk":false,"curPrice":0,"currentValue":0},{"proxyWallet":"0x1111111111111111111111111111111111111111","asset":"456","conditionId":"0xd","outcomeIndex":1,"size":2,"negativeRisk":false,"curPrice":0.5,"currentValue":1}]"#;
        let observations = BTreeMap::from([(1, activity_observation(1, positions))]);
        assert!(
            source_trade_universe(EventSeq(1), &observations)
                .unwrap()
                .is_empty()
        );

        let fails_closed = |payload: Vec<u8>| {
            let observations = BTreeMap::from([(1, activity_observation(1, &payload))]);
            matches!(
                source_trade_universe(EventSeq(1), &observations),
                Err(QualificationError::InsufficientEvidence(message))
                    if message.contains("activity observation parse failed")
            )
        };
        let trade = activity_row("0xc", "123", "5", "2.5", "0xabc", 1_700_000_000);
        let position = serde_json::json!({"asset": "123", "curPrice": 0, "currentValue": 0});
        assert!(fails_closed(activity_payload(vec![trade, position])));
        assert!(fails_closed(br#"[{"type":null}]"#.to_vec()));
        assert!(fails_closed(br#"[{"activity_type":null}]"#.to_vec()));

        let not_objects = br#"[1,2]"#;
        let observations = BTreeMap::from([(1, activity_observation(1, not_objects))]);
        assert!(source_trade_universe(EventSeq(1), &observations).is_err());
    }

    #[test]
    fn source_universe_accepts_empty_v2_pages() {
        for schema_version in [6, 7] {
            let observations =
                BTreeMap::from([(1, v2_activity_observation(schema_version, Vec::new()))]);
            assert!(
                source_trade_universe(EventSeq(1), &observations)
                    .unwrap()
                    .is_empty(),
                "schema {schema_version}"
            );
        }
    }

    #[test]
    fn source_universe_skips_v2_positions_pages() {
        for schema_version in [6, 7] {
            let position = serde_json::json!({
                "proxy_wallet": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "token_id": "123", "condition_id": "0xc", "outcome_index": 0,
                "current_size": "5", "total_size": "10", "negative_risk": false,
                "redeemable": false, "status": "OPEN"
            });
            let observations =
                BTreeMap::from([(1, v2_activity_observation(schema_version, vec![position]))]);
            assert!(
                source_trade_universe(EventSeq(1), &observations)
                    .unwrap()
                    .is_empty(),
                "schema {schema_version}"
            );
        }
    }

    #[test]
    fn source_universe_skips_v2_anomaly_only_pages() {
        for schema_version in [6, 7] {
            let mut anomaly = v2_activity_row();
            anomaly["price"] = serde_json::json!("2");
            let observations =
                BTreeMap::from([(1, v2_activity_observation(schema_version, vec![anomaly]))]);
            assert!(
                source_trade_universe(EventSeq(1), &observations)
                    .unwrap()
                    .is_empty(),
                "schema {schema_version}"
            );
        }
    }

    #[test]
    fn classify_activity_page_json_names_anomaly_rows_with_the_production_parser() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.log");
        let mut writer = Writer::open(&path).unwrap();
        let at = OffsetDateTime::from_unix_timestamp(1_700_000_100).unwrap();
        let healthy = v2_activity_row();
        let mut anomaly = healthy.clone();
        anomaly["price"] = serde_json::json!("2");
        anomaly["transaction_hash"] = serde_json::json!("0xanomaly");
        let mut sentinel = healthy.clone();
        sentinel["type"] = serde_json::json!("REDEEM");
        sentinel["outcome_index"] = serde_json::json!(999);
        sentinel["transaction_hash"] = serde_json::json!("0xredeem");
        let v2_page = serde_json::to_vec(&serde_json::json!({
            "data": [healthy.clone(), anomaly, sentinel],
            "pagination": {"limit": 1000, "offset": 0, "has_more": false, "next_cursor": null}
        }))
        .unwrap();
        let v1_page = serde_json::to_vec(&serde_json::json!([healthy])).unwrap();
        // Migration boot records its positions pages under the activity identity.
        let position = serde_json::json!({
            "proxy_wallet": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "token_id": "123",
            "condition_id": "0xc", "outcome_index": 0, "current_size": "5", "status": "OPEN"
        });
        let positions_page = |data: serde_json::Value, has_more: bool| {
            serde_json::to_vec(&serde_json::json!({"data": data, "pagination":
                {"limit": 1000, "offset": 0, "has_more": has_more, "next_cursor": null}}))
            .unwrap()
        };
        let historical = crate::trade_poller::ACTIVITY_HISTORICAL_V2_PAGE_SCHEMA_VERSION;
        for (schema_version, payload) in [
            (
                crate::trade_poller::ACTIVITY_POLL_V2_PAGE_SCHEMA_VERSION,
                v2_page,
            ),
            (
                crate::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION,
                v1_page,
            ),
            (
                historical,
                positions_page(serde_json::json!([position]), false),
            ),
            (
                historical,
                positions_page(serde_json::json!([position]), true),
            ),
            (
                historical,
                positions_page(serde_json::json!([healthy, position]), false),
            ),
        ] {
            writer
                .append_synced(EnvelopeIn {
                    source_id: SourceId(crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
                    schema_version,
                    parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                    observed_at: SourceTimestamp(at),
                    received_at: ReceivedAt(at),
                    content_type: ContentType::Json,
                    payload,
                })
                .unwrap();
        }
        drop(writer);
        let envelopes = Reader::replay(&path)
            .unwrap()
            .map(|frame| frame.unwrap().1)
            .collect::<Vec<_>>();
        let classify = |source: &EventEnvelope| {
            classify_activity_page_json(
                &serde_json::to_vec(&serde_json::json!({
                    "source": source,
                    "wallet": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                }))
                .unwrap(),
            )
        };
        // The anomalous trade is held; the sentinel redemption is an accepted row, as in production.
        assert_eq!(
            classify(&envelopes[0]).unwrap(),
            serde_json::json!({"anomaly_rows": [1]})
        );
        assert_eq!(
            classify(&envelopes[1]).unwrap(),
            serde_json::json!({"anomaly_rows": []})
        );
        // A positions page holds no anomaly row once its envelope validates; contradictory
        // pagination, or a page mixing typed and untyped rows, still fails closed.
        assert_eq!(
            classify(&envelopes[2]).unwrap(),
            serde_json::json!({"anomaly_rows": []})
        );
        let contradictory = classify(&envelopes[3]).unwrap_err().to_string();
        assert!(
            contradictory.contains("contradictory v2 pagination"),
            "{contradictory}"
        );
        let mixed = classify(&envelopes[4]).unwrap_err().to_string();
        assert!(mixed.contains("omitted type"), "{mixed}");
        let mut tampered = envelopes[0].clone();
        tampered.payload.push(b' ');
        assert!(classify(&tampered).is_err());
    }

    #[test]
    fn source_universe_keeps_only_healthy_v2_trade_identities() {
        for schema_version in [6, 7] {
            let healthy = v2_activity_row();
            let mut anomaly = healthy.clone();
            anomaly["price"] = serde_json::json!("2");
            anomaly["transaction_hash"] = serde_json::json!("0xanomaly");
            let observation =
                v2_activity_observation(schema_version, vec![healthy.clone(), anomaly]);
            let healthy_id = pe_source_polymarket_public::parse_activity_row(
                &serde_json::to_vec(&healthy).unwrap(),
                None,
                &ActivityParseContext {
                    source_id: SourceId(observation.source_id.clone()),
                    observed_at: observation.observed_at.clone(),
                    received_at: observation.received_at.clone(),
                    transport: ActivityTransport::Replay,
                },
            )
            .unwrap()
            .group_id()
            .unwrap()
            .key()
            .clone();
            let observations = BTreeMap::from([(1, observation)]);
            assert_eq!(
                source_trade_universe(EventSeq(1), &observations).unwrap(),
                HashMap::from([(healthy_id, 1)]),
                "schema {schema_version}"
            );
        }
    }

    #[test]
    fn source_universe_rejects_v2_mixed_typed_and_untyped_pages() {
        for schema_version in [6, 7] {
            let position = serde_json::json!({"token_id": "123", "current_size": "5"});
            let observations = BTreeMap::from([(
                1,
                v2_activity_observation(schema_version, vec![v2_activity_row(), position]),
            )]);
            assert!(
                matches!(
                    source_trade_universe(EventSeq(1), &observations),
                    Err(QualificationError::InsufficientEvidence(message))
                        if message.contains("activity observation parse failed")
                ),
                "schema {schema_version}"
            );
        }
    }

    fn v2_activity_observation(
        schema_version: u32,
        rows: Vec<serde_json::Value>,
    ) -> SourceObservation {
        let payload = serde_json::to_vec(&serde_json::json!({
            "data": rows,
            "pagination": {"limit": 1000, "offset": 0, "has_more": false, "next_cursor": null}
        }))
        .unwrap();
        let mut observation = activity_observation(1, &payload);
        observation.schema_version = schema_version;
        observation
    }

    fn v2_activity_row() -> serde_json::Value {
        serde_json::json!({
            "proxy_wallet": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "type": "TRADE", "condition_id": "0xc", "token_id": "123", "side": "BUY",
            "size": "5", "usdc_size": "2.5", "price": "0.5", "timestamp": 1_700_000_000,
            "transaction_hash": "0xhealthy", "outcome_index": 0
        })
    }

    fn activity_observation(sequence: u64, payload: &[u8]) -> SourceObservation {
        let at = OffsetDateTime::from_unix_timestamp(1_700_000_100).unwrap();
        SourceObservation {
            receipt: AppendReceipt {
                sequence: EventSeq(sequence),
                this_hash: blake3::hash(payload),
            },
            observed_at: SourceTimestamp(at),
            received_at: ReceivedAt(at),
            received_unix_ms: 1_700_000_100_000,
            source_id: crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned(),
            schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
            parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
            content_type: ContentType::Json,
            payload: payload.to_vec(),
        }
    }

    fn activity_row(
        condition: &str,
        asset: &str,
        size: &str,
        usdc_size: &str,
        transaction_hash: &str,
        timestamp: i64,
    ) -> serde_json::Value {
        serde_json::json!({
            "proxyWallet": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "type": "TRADE",
            "conditionId": condition,
            "asset": asset,
            "side": "BUY",
            "size": size,
            "usdcSize": usdc_size,
            "price": "0.5",
            "timestamp": timestamp.to_string(),
            "transactionHash": transaction_hash,
            "outcomeIndex": "0"
        })
    }

    fn activity_payload(rows: Vec<serde_json::Value>) -> Vec<u8> {
        serde_json::to_vec(&rows).unwrap()
    }

    fn full_page_with_target(target: serde_json::Value, timestamp: i64) -> Vec<u8> {
        let mut rows = vec![target];
        for index in 0..(RECONCILIATION_PAGE_LIMIT - 1) {
            rows.push(activity_row(
                &format!("0xfiller-condition-{index}"),
                &format!("filler-asset-{index}"),
                "1",
                "0.5",
                &format!("0xfiller-transaction-{index}"),
                timestamp,
            ));
        }
        activity_payload(rows)
    }

    fn page_evidence(
        url: &str,
        payload: &[u8],
        start: Option<i64>,
        end: i64,
        offset: u32,
    ) -> ReconciliationPageEvidence {
        let row_count = serde_json::from_slice::<Vec<serde_json::Value>>(payload)
            .unwrap()
            .len();
        ReconciliationPageEvidence {
            has_more: None,
            next_cursor: None,
            anomalies: Vec::new(),
            request_url: url.to_owned(),
            bounds: Some(pe_source_polymarket_public::ActivityRequestBounds { start, end }),
            partition: None,
            offset,
            row_count: u32::try_from(row_count).unwrap(),
            canonical_page_hash: pe_source_polymarket_public::canonical_page_hash(payload).unwrap(),
            raw_page_hash: blake3::hash(payload).to_hex().to_string(),
            received_at: ReceivedAt(OffsetDateTime::UNIX_EPOCH),
            schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
            parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
        }
    }

    fn activity_request_url(start: Option<i64>, end: i64, offset: u32) -> String {
        pe_source_polymarket_public::PolymarketEndpoint::UserPositionActivityPage {
            user: "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned(),
            end,
            start: start.map(|start| start.saturating_add(1)),
            offset,
        }
        .url("https://data-api.polymarket.com")
    }

    fn activity_page_pair(
        observation: &SourceObservation,
        payload: &[u8],
        start: Option<i64>,
        end: i64,
        offset: u32,
    ) -> (PageOccurrence, ReconciliationPageEvidence) {
        let url = activity_request_url(start, end, offset);
        (
            page_occurrence(observation, &url, payload),
            page_evidence(&url, payload, start, end, offset),
        )
    }

    fn producer_page_evidence(
        pages: &[(PageOccurrence, ReconciliationPageEvidence)],
    ) -> Vec<ReconciliationPageEvidence> {
        let mut evidence = pages
            .iter()
            .map(|(_, evidence)| evidence.clone())
            .collect::<Vec<_>>();
        evidence.sort_by_key(|page| {
            let bounds = page
                .bounds
                .expect("activity fixture always has request bounds");
            (bounds.end, bounds.start, page.offset)
        });
        evidence
    }

    fn page_occurrence(
        observation: &SourceObservation,
        url: &str,
        payload: &[u8],
    ) -> PageOccurrence {
        PageOccurrence {
            request_url: url.to_owned(),
            raw_hash: blake3::hash(payload).to_hex().to_string(),
            receipt: observation.receipt,
        }
    }

    fn read_scope(
        fixed_end: i64,
        pages: Vec<(PageOccurrence, ReconciliationPageEvidence)>,
        decisions: impl IntoIterator<Item = SourceTradeId>,
        observations: &BTreeMap<u64, SourceObservation>,
    ) -> CompleteActivityReadScope {
        let mut continuation = classification_fixture().0;
        continuation.facts.wallet =
            WalletAddress::from_hex("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
        let evidence = producer_page_evidence(&pages);
        continuation.facts.decision_inputs = serde_json::json!({
            "fixed_end": fixed_end,
            "pages": evidence,
        });
        continuation.page_occurrences = pages
            .into_iter()
            .map(|(occurrence, _)| occurrence)
            .collect();
        let (aggregates, bindings) = continuation
            .reconstruct_complete_activity_read_with_bindings(&mut |receipt| -> Result<
                _,
                QualificationError,
            > {
                let source = decision_source_receipt(observations, receipt)?;
                Ok(CompleteActivityPage {
                    payload: source.payload.clone(),
                    observed_at: source.observed_at.clone(),
                    received_at: source.received_at.clone(),
                    source_id: source.source_id.clone(),
                    schema_version: source.schema_version,
                    parser_version: source.parser_version,
                    content_type: source.content_type.clone(),
                })
            })
            .unwrap();
        CompleteActivityReadScope {
            continuation,
            aggregates,
            bindings,
            decisions: decisions.into_iter().map(|id| (id, None)).collect(),
        }
    }

    fn parsed_aggregates(
        payloads: &[&[u8]],
    ) -> Vec<pe_source_polymarket_public::ActivityAggregate> {
        let wallet = WalletAddress::from_hex("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
        let mut rows = Vec::new();
        for payload in payloads {
            let observation = activity_observation(0, payload);
            rows.extend(
                parse_activity_response(
                    payload,
                    wallet,
                    &ActivityParseContext {
                        source_id: SourceId(observation.source_id),
                        observed_at: observation.observed_at,
                        received_at: observation.received_at,
                        transport: ActivityTransport::Replay,
                    },
                )
                .unwrap()
                .rows,
            );
        }
        aggregate_activity_rows(&rows).unwrap()
    }

    fn replayed_no_copy_decision(
        continuation: &DecisionContinuationV3,
    ) -> crate::decision_replay::ReplayedDecision {
        let terminal = crate::decision_replay::TerminalDispositionEvidence::no_copy("fixture");
        let terminal_disposition = terminal.disposition.clone();
        let post_commit_inputs_json =
            crate::decision_replay::DecisionEvidenceAccumulator::historical(&continuation.facts)
                .render(
                    crate::decision_replay::AuthorityEvidence::not_read("fixture"),
                    terminal,
                )
                .unwrap();
        replay_decision_pending(&DecisionPendingRow {
            source_trade_id: continuation.facts.source_trade_id.clone(),
            semantic_revision: continuation.facts.semantic_revision.clone(),
            wallet: continuation.facts.wallet,
            source_epoch: continuation.facts.source_epoch,
            frozen_inputs_json: serde_json::to_string(continuation).unwrap(),
            post_commit_inputs_json,
            state: DecisionPendingState::Terminal,
            terminal_disposition: Some(terminal_disposition),
            updated_at_unix: continuation.facts.source_epoch,
        })
        .unwrap()
    }

    fn append_paper_record_at(
        writer: &mut Writer,
        record: &PaperLogRecord,
        unix: i64,
    ) -> AppendReceipt {
        let timestamp = OffsetDateTime::from_unix_timestamp(unix).unwrap();
        writer
            .append_synced(EnvelopeIn {
                source_id: SourceId("pe-service.paper".to_owned()),
                schema_version: PAPER_LOG_SCHEMA_VERSION,
                parser_version: 1,
                observed_at: SourceTimestamp(timestamp),
                received_at: ReceivedAt(timestamp),
                content_type: ContentType::Json,
                payload: serde_json::to_vec(record).unwrap(),
            })
            .unwrap()
    }

    fn risk_economic(market_id: &str, principal: CollateralAmount) -> EconomicPrepared {
        let price = Price::new(dec!(0.5)).unwrap();
        let shares = ShareAmount::from_whole(2).unwrap();
        let receipt = |sequence| AppendReceipt {
            sequence: EventSeq(sequence),
            this_hash: blake3::hash(&sequence.to_be_bytes()),
        };
        EconomicPrepared {
            version: ECONOMIC_PREPARED_VERSION,
            market: MarketSelection {
                condition_id: PolymarketConditionId(market_id.to_owned()),
                outcome_index: 0,
                token_id: PolymarketTokenId(format!("token-{market_id}")),
                side: Side::Buy,
                market_id: market_id.to_owned(),
            },
            admission: LiveAdmissionArtifactAudit {
                market: LiveMarketEvidenceAudit {
                    condition_id: PolymarketConditionId(market_id.to_owned()),
                    ordered_outcome_token_ids: [
                        PolymarketTokenId(format!("token-{market_id}")),
                        PolymarketTokenId(format!("other-{market_id}")),
                    ],
                    neg_risk: false,
                    minimum_tick_size: Price::new(dec!(0.01)).unwrap(),
                    minimum_order_size: shares,
                    observed_at_unix: 1,
                    schema_version: 1,
                    parser_version: 1,
                    freshness_window_secs: 60,
                },
                settlement: VenueSettlementRecord {
                    schema_version: VENUE_SETTLEMENT_SCHEMA_VERSION,
                    condition_id: PolymarketConditionId(market_id.to_owned()),
                    status: VenueResolutionStatus::Unresolved,
                    raw_evidence_hash: "settlement".to_owned(),
                    source_timestamp_unix: Some(1),
                    observed_at_unix: 1,
                    parser_version: 1,
                    freshness_window_secs: 60,
                },
                fee_schedule: CompactFeeSchedule::Zero,
                scheduled_end_unix: Some(100),
                receipts: AdmissionReceipts {
                    gamma: receipt(10),
                    clob_long: receipt(11),
                    clob_compact: receipt(12),
                },
            },
            ladder: LadderPlanAudit {
                used_asks: vec![LadderAskAudit { price, shares }],
                best_ask: price,
                limit_price: price,
                minimum_shares: shares,
                principal,
            },
            book_receipt: receipt(13),
            observation: None,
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
                financial_prefix: receipt(1),
                snapshot: RiskSnapshot {
                    leader_exposure_bps: pe_core_types::BasisPoints::ZERO,
                    market_exposure_bps: pe_core_types::BasisPoints::ZERO,
                    family_exposure_bps: pe_core_types::BasisPoints::ZERO,
                    total_copy_exposure_bps: pe_core_types::BasisPoints::ZERO,
                    intraday_pnl_bps: pe_core_types::BasisPoints::ZERO,
                    rolling_7d_pnl_bps: pe_core_types::BasisPoints::ZERO,
                    absolute_pnl_bps: pe_core_types::BasisPoints::ZERO,
                    copy_latency_kill_switch_active: false,
                    proposed_trade_bps: pe_core_types::BasisPoints::ZERO,
                    per_trade_cap_bps: 10_000,
                    drawdown_policy: pe_risk_engine::DrawdownPolicy::Stops,
                    concentration_caps: None,
                },
                decision: RiskDecisionAudit::Approved,
                price_receipts: Vec::new(),
                evaluated_at_unix_ms: 1,
            },
            balance: BalanceAudit {
                cash_before: CollateralAmount::from_decimal_exact(dec!(100)).unwrap(),
                worst_case_debit: principal,
                price_impact_cap_bps: 100,
                chase_ceiling: price,
                band_floor: Price::ZERO,
                band_ceiling_exclusive: Price::ONE,
            },
            applied_configuration_hash: "config".to_owned(),
        }
    }

    fn risk_frame(sequence: u64, record: PaperLogRecord) -> Arc<ScannedPaperFrame> {
        let receipt = AppendReceipt {
            sequence: EventSeq(sequence),
            this_hash: blake3::hash(&sequence.to_be_bytes()),
        };
        let timestamp =
            OffsetDateTime::from_unix_timestamp(i64::try_from(sequence).unwrap()).unwrap();
        Arc::new(ScannedPaperFrame {
            envelope: pe_event_log::EventEnvelope {
                seq: receipt.sequence,
                source_id: SourceId("paper-test".to_owned()),
                schema_version: PAPER_LOG_SCHEMA_VERSION,
                parser_version: 1,
                observed_at: SourceTimestamp(timestamp),
                received_at: ReceivedAt(timestamp),
                content_type: ContentType::Json,
                raw_payload_hash: blake3::hash(b"payload"),
                prev_hash: blake3::hash(b"previous"),
                this_hash: receipt.this_hash,
                payload: Vec::new(),
            },
            receipt,
            frame: PaperLogFrame::Record(record),
            legacy_fill: None,
        })
    }

    fn test_receipt(sequence: u64) -> AppendReceipt {
        AppendReceipt {
            sequence: EventSeq(sequence),
            this_hash: blake3::hash(&sequence.to_be_bytes()),
        }
    }

    fn test_frame(sequence: u64, unix: i64, record: PaperLogRecord) -> Arc<ScannedPaperFrame> {
        let receipt = test_receipt(sequence);
        let timestamp = OffsetDateTime::from_unix_timestamp(unix).unwrap();
        Arc::new(ScannedPaperFrame {
            envelope: EventEnvelope {
                seq: receipt.sequence,
                source_id: SourceId("paper-test".to_owned()),
                schema_version: PAPER_LOG_SCHEMA_VERSION,
                parser_version: 1,
                observed_at: SourceTimestamp(timestamp),
                received_at: ReceivedAt(timestamp),
                content_type: ContentType::Json,
                raw_payload_hash: blake3::hash(b"payload"),
                prev_hash: blake3::hash(b"prev"),
                this_hash: receipt.this_hash,
                payload: Vec::new(),
            },
            receipt,
            frame: PaperLogFrame::Record(record),
            legacy_fill: None,
        })
    }

    fn classification_fixture() -> (DecisionContinuationV3, LedgerMutation) {
        let wallet = WalletAddress::from_hex(&format!("0x{}", "a".repeat(40))).unwrap();
        let source_trade_id = SourceTradeId("g2:classification-fixture".to_owned());
        let market_id = MarketId(VenueMarketId("classification-market".to_owned()));
        let source_epoch = 1_700_000_000;
        let mut configuration =
            crate::runtime_config::RuntimeConfig::from_service_config(&ServiceConfig {
                max_resolution_horizon_secs: 172_800,
                max_fill_price: "0.85".to_owned(),
                ..ServiceConfig::default()
            });
        configuration.active_watchlist_size = 100;
        let continuation = DecisionContinuationV3::new(
            crate::bucket_commit::DecisionContinuationFacts {
                paper_freshness_policy: None,
                source_trade_id: source_trade_id.clone(),
                semantic_revision: "semantic-v3".to_owned(),
                transaction_hash: "0xclassification".to_owned(),
                wallet,
                source_epoch,
                market_id: market_id.clone(),
                outcome_id: OutcomeId(0),
                side: Side::Buy,
                price: Price::new(dec!(0.5)).unwrap(),
                share_amount: ShareAmount::from_whole(1).unwrap(),
                provenance: pe_copy_signal_engine::TradeProvenance::RestPoll,
                pre_bucket_action: LeaderAction::Entry,
                reconstruction_quality: pe_core_types::ReconstructionQuality::new(100).unwrap(),
                action_confidence_ppm: ProbabilityPpm(1_000_000),
                gate_result: "admitted".to_owned(),
                applied_configuration_hash: configuration.canonical_hash(),
                applied_configuration: configuration,
                frozen_basis: crate::bucket_commit::FrozenDecisionBasis {
                    win_rate_p: Probability::new(dec!(0.6)).unwrap(),
                    bankroll: dec!(100),
                },
                decision_inputs: serde_json::json!({"fixture": "classification"}),
            },
            None,
            Vec::new(),
            None,
        );
        let mutation = LedgerMutation {
            source_trade_id,
            transaction_hash: "0xclassification".to_owned(),
            wallet,
            source_time: SourceTimestamp(
                OffsetDateTime::from_unix_timestamp(source_epoch).unwrap(),
            ),
            effect: pe_position_ledger::LedgerEffect::Trade {
                market_id,
                outcome_id: OutcomeId(0),
                side: Side::Buy,
                amount: ShareAmount::from_whole(1).unwrap(),
                price: Price::new(dec!(0.5)).unwrap(),
            },
        };
        (continuation, mutation)
    }

    fn source_observation(
        sequence: u64,
        received_unix_ms: i64,
        source_id: &str,
        schema_version: u32,
        parser_version: u32,
        payload: &[u8],
    ) -> SourceObservation {
        let at =
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(received_unix_ms) * 1_000_000)
                .unwrap();
        SourceObservation {
            receipt: test_receipt(sequence),
            observed_at: SourceTimestamp(at),
            received_at: ReceivedAt(at),
            received_unix_ms,
            source_id: source_id.to_owned(),
            schema_version,
            parser_version,
            content_type: ContentType::Json,
            payload: payload.to_vec(),
        }
    }

    fn gamma_price_page_record(
        request_url: &str,
        received_unix_ms: i64,
        raw: &[u8],
        usable: bool,
    ) -> Vec<u8> {
        let received_at = ReceivedAt(
            OffsetDateTime::from_unix_timestamp_nanos(i128::from(received_unix_ms) * 1_000_000)
                .unwrap(),
        );
        let canonical = serde_json::from_slice::<serde_json::Value>(raw)
            .and_then(|value| serde_json::to_vec(&value))
            .unwrap_or_else(|_| raw.to_vec());
        serde_json::to_vec(&GammaPriceAttemptRecord::Page {
            evidence: pe_source_polymarket_public::MetadataPageEvidence {
                request_url: request_url.to_owned(),
                raw_page_hash: blake3::hash(raw).to_hex().to_string(),
                canonical_page_hash: blake3::hash(&canonical).to_hex().to_string(),
                received_at,
                source_id: SourceId(GAMMA_MARKETS_SOURCE_ID.to_owned()),
                schema_version: GAMMA_MARKETS_SCHEMA_VERSION,
                parser_version: GAMMA_MARKETS_PARSER_VERSION,
            },
            payload: raw.to_vec(),
            usable,
        })
        .unwrap()
    }

    fn gamma_price_failure_record(request_url: &str, error: &str) -> Vec<u8> {
        serde_json::to_vec(&GammaPriceAttemptRecord::Failure {
            request_url: request_url.to_owned(),
            error: error.to_owned(),
        })
        .unwrap()
    }

    struct DeclineFixture {
        decision: crate::decision_replay::ReplayedDecision,
        start: QualificationStarted,
        frames: Vec<Arc<ScannedPaperFrame>>,
        source: BTreeMap<u64, SourceObservation>,
        facts: Vec<CompletedFinancialFact>,
        observations: HashMap<SourceTradeId, ObservationEvidence>,
    }

    impl DeclineFixture {
        fn context(&self) -> DeclineReplayContext<'_> {
            DeclineReplayContext {
                frames: &self.frames,
                start_index: 0,
                source: &self.source,
                completed_financial_facts: &self.facts,
                start_receipt: self.frames[0].receipt,
            }
        }
    }

    async fn receipt_backed_decline_fixture() -> DeclineFixture {
        const CONDITION: &str =
            "0x4c27acaae6b9528e6121c226f0c7e253073c0ecdee87eed1bca5b2fe4028e6ee";
        const OPEN_CONDITION: &str =
            "0x5c27acaae6b9528e6121c226f0c7e253073c0ecdee87eed1bca5b2fe4028e6ef";
        const EVALUATED_MS: i64 = 1_800_000_010_000;
        let (mut continuation, _) = classification_fixture();
        continuation.facts.market_id = MarketId(VenueMarketId(CONDITION.to_owned()));
        continuation.facts.price = Price::new(dec!(0.50)).unwrap();
        continuation.facts.applied_configuration.sizing_mode =
            pe_strategy_winner_follow::SizingMode::Contract { contracts: 5 };
        continuation.facts.applied_configuration.sizing_contracts = 5;
        continuation.facts.applied_configuration.per_trade_cap =
            pe_strategy_winner_follow::PerTradeCap::Unlimited;
        continuation.facts.applied_configuration.slippage_rate = Decimal::ZERO;
        continuation.facts.applied_configuration_hash =
            continuation.facts.applied_configuration.canonical_hash();
        let mut start = started(&continuation.facts.applied_configuration_hash);
        start.membership = vec![continuation.facts.wallet];

        let gamma = include_bytes!("../tests/fixtures/golden_stream_v1/gamma_long.json");
        let clob_long = include_bytes!("../tests/fixtures/golden_stream_v1/clob_long.json");
        let clob_compact = include_bytes!("../tests/fixtures/golden_stream_v1/clob_compact.json");
        let book = format!(
            r#"{{"market":"{CONDITION}","asset_id":"11","timestamp":"1800000000100","min_order_size":"5","tick_size":"0.01","neg_risk":false,"bids":[{{"price":"0.48","size":"10"}}],"asks":[{{"price":"0.50","size":"10"}},{{"price":"0.49","size":"10"}}]}}"#
        )
        .into_bytes();
        let risk_prices = serde_json::to_vec(&serde_json::json!([{
            "conditionId": OPEN_CONDITION,
            "active": true,
            "closed": false,
            "outcomePrices": "[\"0.45\",\"0.55\"]"
        }]))
        .unwrap();
        let risk_price_url = format!(
            "https://offline.invalid/markets?condition_ids={OPEN_CONDITION}&limit={GAMMA_BATCH_LIMIT_PARAM}"
        );
        let risk_price_record =
            gamma_price_page_record(&risk_price_url, EVALUATED_MS - 3_000, &risk_prices, true);
        let source = BTreeMap::from([
            (
                1001,
                source_observation(
                    1001,
                    EVALUATED_MS - 9_000,
                    GAMMA_MARKETS_SOURCE_ID,
                    GAMMA_MARKETS_SCHEMA_VERSION,
                    GAMMA_MARKETS_PARSER_VERSION,
                    gamma,
                ),
            ),
            (
                1002,
                source_observation(
                    1002,
                    EVALUATED_MS - 8_000,
                    "polymarket.clob.markets",
                    LIVE_MARKET_SCHEMA_VERSION,
                    LIVE_MARKET_PARSER_VERSION,
                    clob_long,
                ),
            ),
            (
                1003,
                source_observation(
                    1003,
                    EVALUATED_MS - 7_000,
                    "polymarket.clob.compact-market",
                    LIVE_MARKET_SCHEMA_VERSION,
                    LIVE_MARKET_PARSER_VERSION,
                    clob_compact,
                ),
            ),
            (
                1004,
                source_observation(
                    1004,
                    EVALUATED_MS - 6_000,
                    "polymarket.clob.book",
                    1,
                    1,
                    &book,
                ),
            ),
            (
                1005,
                source_observation(
                    1005,
                    EVALUATED_MS - 5_000,
                    crate::trade_poller::ACTIVITY_POLL_SOURCE_ID,
                    crate::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION,
                    pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                    b"[]",
                ),
            ),
            (
                1006,
                source_observation(
                    1006,
                    EVALUATED_MS - 4_000,
                    crate::trade_poller::ACTIVITY_POLL_SOURCE_ID,
                    pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                    pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                    b"[]",
                ),
            ),
            (
                1007,
                source_observation(
                    1007,
                    EVALUATED_MS - 3_000,
                    GAMMA_MARKETS_SOURCE_ID,
                    GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION,
                    GAMMA_PRICE_ATTEMPT_PARSER_VERSION,
                    &risk_price_record,
                ),
            ),
            (
                1008,
                source_observation(
                    1008,
                    EVALUATED_MS - 60_000,
                    crate::trade_poller::ACTIVITY_POLL_SOURCE_ID,
                    pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                    pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                    b"[]",
                ),
            ),
        ]);
        let fixed_end = continuation.facts.source_epoch + 10;
        let (page, page_evidence) =
            activity_page_pair(source.get(&1005).unwrap(), b"[]", None, fixed_end, 0);
        continuation.facts.decision_inputs =
            serde_json::json!({"fixed_end": fixed_end, "pages": [page_evidence]});
        continuation = DecisionContinuationV3::new(continuation.facts, None, vec![page], None);
        let admission_market = validate_live_market(
            gamma,
            clob_long,
            &PolymarketConditionId(CONDITION.to_owned()),
            // The recorded market clock is receipt-derived: max(Gamma, CLOB-long) receive time.
            (EVALUATED_MS - 8_000).div_euclid(1_000),
            60,
        )
        .unwrap();
        let compact = parse_compact_market(
            clob_compact,
            &PolymarketConditionId(CONDITION.to_owned()),
            &admission_market.ordered_outcome_token_ids,
        )
        .unwrap();
        let admission = LiveAdmissionArtifact {
            settlement: VenueSettlementRecord {
                schema_version: VENUE_SETTLEMENT_SCHEMA_VERSION,
                condition_id: PolymarketConditionId(CONDITION.to_owned()),
                status: VenueResolutionStatus::Unresolved,
                raw_evidence_hash: blake3::hash(clob_long).to_hex().to_string(),
                source_timestamp_unix: None,
                observed_at_unix: admission_market.observed_at_unix,
                parser_version: 1,
                freshness_window_secs: 60,
            },
            market: admission_market,
            fee_schedule: compact.fee_schedule,
            receipts: AdmissionReceipts {
                gamma: test_receipt(1001),
                clob_long: test_receipt(1002),
                clob_compact: test_receipt(1003),
            },
        };
        let order_book = crate::clob_book::OrderBook::from_book_json(&book).unwrap();
        let asks = order_book.ladder().unwrap();
        let cash_before = CollateralAmount::from_decimal_exact(dec!(80)).unwrap();
        let sized = plan_sized_buy(
            &asks,
            admission.fee_schedule,
            BuySizing::Contract { contracts: 5 },
            &[cash_before],
            admission.market.minimum_order_size,
            admission.market.minimum_tick_size,
            Price::new(dec!(0.15)).unwrap(),
            Price::new(dec!(0.85)).unwrap(),
            Price::new(dec!(0.50)).unwrap(),
            Price::new(dec!(0.4949)).unwrap(),
        )
        .unwrap();

        let start_frame = test_frame(
            1,
            EVALUATED_MS.div_euclid(1_000) - 100,
            PaperLogRecord::QualificationStarted(Arc::new(start.clone())),
        );
        let mut prior = risk_economic(
            OPEN_CONDITION,
            CollateralAmount::from_decimal_exact(dec!(20)).unwrap(),
        );
        prior.sizing.principal = CollateralAmount::from_decimal_exact(dec!(20)).unwrap();
        prior.fee.expected_fee = CollateralAmount::ZERO;
        prior.observation = Some(ObservationEvidence {
            source_receipt: test_receipt(1008),
            complete_bound_receipt: test_receipt(1008),
            observed_unix_ms: EVALUATED_MS - 60_000,
            provenance: "rest_poll".to_owned(),
        });
        prior.applied_configuration_hash = start.hot_config_hash.clone();
        let prior_operation = crate::paper_recovery::PaperFillOperationIdentity {
            leader_wallet: continuation.facts.wallet,
            source_trade_id: SourceTradeId(format!("g2:{}", "b".repeat(64))),
            observed_at_bucket: continuation.facts.source_epoch - 1,
        };
        let prior_payload = FinancialPayload::Fill {
            operation: prior_operation.clone(),
            economic: prior.clone(),
        };
        let prepared = PaperLogRecord::FinancialPrepared {
            expected_authority: crate::paper_recovery::ExpectedAuthority {
                qualification_start_receipt: start_frame.receipt,
                prior_completed_prepared_sequence: None,
            },
            payload: prior_payload.clone(),
        };
        let prepared_frame = test_frame(2, EVALUATED_MS.div_euclid(1_000) - 50, prepared.clone());
        let result = FinancialResult::Fill {
            canonical: crate::paper_recovery::CanonicalFillResult {
                outcome: "applied".to_owned(),
                bankroll: dec!(80),
                applied_prepared_seq: prepared_frame.receipt.sequence,
                quantity: ShareAmount::from_whole(40).unwrap(),
                principal: CollateralAmount::from_decimal_exact(dec!(20)).unwrap(),
                fee: CollateralAmount::ZERO,
                fill_price: Price::new(dec!(0.50)).unwrap(),
            },
        };
        let final_frame = test_frame(
            3,
            EVALUATED_MS.div_euclid(1_000) - 40,
            PaperLogRecord::FinancialFinal {
                prepared_receipt: prepared_frame.receipt,
                result: result.clone(),
            },
        );
        let facts = vec![CompletedFinancialFact {
            prepared_receipt: prepared_frame.receipt,
            final_receipt: final_frame.receipt,
            payload: prior_payload,
            result,
        }];
        let frames = vec![start_frame, prepared_frame, final_frame];
        let financial = financial_state_at_prefix(
            start.starting_bankroll.to_decimal(),
            &facts,
            frames[2].receipt,
        )
        .unwrap();
        let paper_prefix = &frames[..];
        let risk_context = RiskReplayContext {
            cash: financial.cash,
            positions: &financial.positions,
            fills: &financial.fills,
            settlements: &financial.settlements,
            last_completed: financial.last_completed,
            start_receipt: frames[0].receipt,
            paper_prefix,
            source: &source,
            prepared_received_unix_ms: EVALUATED_MS,
            start_hot_config_hash: &start.hot_config_hash,
            financial_semantic_version: start.financial_semantic_version,
        };
        let snapshot =
            replayed_financial_snapshot(&risk_context, EVALUATED_MS.div_euclid(1_000)).unwrap();
        let prices = replayed_risk_prices(
            &[test_receipt(1007)],
            EVALUATED_MS,
            &snapshot.positions,
            &source,
        )
        .await
        .unwrap();
        let era = paper_era(frames.clone());
        let proposed_debit = sized.worst_case_all_in_debit().unwrap();
        let base = build_paper_risk_base(
            &era,
            continuation.facts.wallet,
            CONDITION,
            proposed_debit,
            10_000,
        )
        .unwrap();
        let snapshot = build_paper_risk_snapshot_from_source_receipts(
            &base,
            &snapshot,
            &era,
            &prices,
            |receipt| Ok(source.get(&receipt.sequence.0).unwrap().received_unix_ms),
            EVALUATED_MS.div_euclid(1_000),
            false,
            start.financial_semantic_version,
        )
        .unwrap();
        let risk = RiskAudit {
            financial_prefix: frames[2].receipt,
            decision: match evaluate_risk(&snapshot) {
                RiskDecision::Approved => RiskDecisionAudit::Approved,
                RiskDecision::Blocked(reason) => RiskDecisionAudit::Blocked { reason },
            },
            snapshot,
            price_receipts: vec![test_receipt(1007)],
            evaluated_at_unix_ms: EVALUATED_MS,
        };
        // A REST-polled observation IS its own complete-read bound (bucket_commit's producer).
        let observation = ObservationEvidence {
            source_receipt: test_receipt(1005),
            complete_bound_receipt: test_receipt(1005),
            observed_unix_ms: EVALUATED_MS - 5_000,
            provenance: "rest_poll".to_owned(),
        };
        let economic = EconomicPrepared::compose(EconomicInputs {
            market: MarketSelection {
                condition_id: PolymarketConditionId(CONDITION.to_owned()),
                outcome_index: 0,
                token_id: admission.market.ordered_outcome_token_ids[0].clone(),
                side: Side::Buy,
                market_id: CONDITION.to_owned(),
            },
            admission: &admission,
            plan: &sized.ladder,
            book_receipt: test_receipt(1004),
            observation: Some(observation.clone()),
            sizing_mode: SizingModeAudit::Contract { contracts: 5 },
            budget: sized.budget,
            slippage_rate: Decimal::ZERO,
            risk,
            cash_before,
            price_impact_cap_bps: 100,
            chase_ceiling: Price::new(dec!(0.50)).unwrap(),
            band_floor: Price::new(dec!(0.15)).unwrap(),
            band_ceiling_exclusive: Price::new(dec!(0.85)).unwrap(),
            applied_configuration_hash: start.hot_config_hash.clone(),
        })
        .unwrap();
        let (signal, mode) = reconstruct_winner_follow_signal(&continuation).unwrap();
        let error = pe_strategy_winner_follow::WinnerFollowStrategy::new(
            continuation
                .facts
                .applied_configuration
                .winner_follow_config(),
        )
        .evaluate_at_price(
            &signal,
            economic.sizing.all_in_price,
            continuation.facts.frozen_basis.win_rate_p,
            economic.risk.snapshot.clone(),
            continuation.facts.frozen_basis.bankroll,
            mode,
        )
        .expect_err("the replayed financial loss must decline");
        let terminal = crate::decision_replay::TerminalDispositionEvidence::declined(
            &error,
            WinnerFollowDecisionInputs::Evaluated {
                economic: Box::new(economic),
            },
        );
        let terminal_disposition = terminal.disposition.clone();
        let post_commit_inputs_json =
            crate::decision_replay::DecisionEvidenceAccumulator::historical(&continuation.facts)
                .render(
                    crate::decision_replay::AuthorityEvidence::not_read("strategy_declined"),
                    terminal,
                )
                .unwrap();
        let frozen_inputs_json = serde_json::to_string(&continuation).unwrap();
        let decision = replay_decision_pending(&DecisionPendingRow {
            source_trade_id: continuation.facts.source_trade_id.clone(),
            semantic_revision: continuation.facts.semantic_revision.clone(),
            wallet: continuation.facts.wallet,
            source_epoch: continuation.facts.source_epoch,
            frozen_inputs_json,
            post_commit_inputs_json,
            state: DecisionPendingState::Terminal,
            terminal_disposition: Some(terminal_disposition),
            updated_at_unix: 1_700_000_001,
        })
        .unwrap();
        DeclineFixture {
            decision,
            start,
            frames,
            source,
            facts,
            observations: HashMap::from([(
                continuation.facts.source_trade_id.clone(),
                observation,
            )]),
        }
    }

    fn evaluated_economic(
        decision: &crate::decision_replay::ReplayedDecision,
    ) -> &EconomicPrepared {
        decision
            .post_boundary
            .body
            .terminal
            .decline
            .as_ref()
            .and_then(|decline| match &decline.inputs {
                WinnerFollowDecisionInputs::Evaluated { economic } => Some(economic.as_ref()),
                WinnerFollowDecisionInputs::RiskInputsUnavailable { .. } => None,
            })
            .expect("fixture must contain evaluated economics")
    }

    fn winner_follow_policy_fixture() -> (DecisionContinuationV3, EconomicPrepared) {
        let (mut continuation, _) = classification_fixture();
        continuation.facts.applied_configuration.sizing_mode =
            pe_strategy_winner_follow::SizingMode::Contract { contracts: 5 };
        continuation.facts.applied_configuration.sizing_contracts = 5;
        continuation.facts.applied_configuration.slippage_rate = Decimal::ZERO;
        continuation.facts.applied_configuration.max_fill_price = dec!(0.85);
        continuation.facts.applied_configuration_hash =
            continuation.facts.applied_configuration.canonical_hash();

        let frozen = &continuation.facts;
        let mut economic = risk_economic(
            &frozen.market_id.0.0,
            CollateralAmount::from_decimal_exact(dec!(2.5)).unwrap(),
        );
        let shares = ShareAmount::from_whole(5).unwrap();
        economic.applied_configuration_hash = frozen.applied_configuration_hash.clone();
        economic.sizing.mode = SizingModeAudit::Contract { contracts: 5 };
        economic.sizing.minimum_shares = shares;
        economic.sizing.expected_shares = shares;
        economic.sizing.slippage_rate = Decimal::ZERO;
        economic.ladder.minimum_shares = shares;
        economic
            .ladder
            .used_asks
            .first_mut()
            .expect("fixture must contain one ask")
            .shares = shares;
        economic.balance.price_impact_cap_bps = 100;
        economic.balance.chase_ceiling = frozen.price;
        economic.balance.band_floor = Price::new(dec!(0.15)).unwrap();
        economic.balance.band_ceiling_exclusive = Price::new(dec!(0.85)).unwrap();
        (continuation, economic)
    }

    fn winner_follow_kelly_policy_fixture() -> (DecisionContinuationV3, EconomicPrepared) {
        let (mut continuation, mut economic) = winner_follow_policy_fixture();
        continuation.facts.applied_configuration.sizing_mode =
            pe_strategy_winner_follow::SizingMode::Kelly;
        continuation.facts.applied_configuration.sizing_contracts = 0;
        continuation.facts.applied_configuration_hash =
            continuation.facts.applied_configuration.canonical_hash();
        economic.applied_configuration_hash = continuation.facts.applied_configuration_hash.clone();
        economic.sizing.mode = SizingModeAudit::Kelly {
            fraction: KELLY_PAPER_BACKTEST,
            probability: continuation.facts.frozen_basis.win_rate_p,
        };
        (continuation, economic)
    }

    /// PASS: the REST observation (its own complete-read bound), Gamma, CLOB-long, compact-CLOB,
    /// and book receipts at the recorded risk clock are causal for a zero-position first trade.
    /// FAIL: moving any one receipt one millisecond after risk remains before Prepared but fails.
    #[tokio::test]
    async fn economic_receipts_are_bounded_by_the_recorded_risk_clock() {
        const RECEIPTS: [u64; 5] = [1005, 1001, 1002, 1003, 1004];
        let fixture = receipt_backed_decline_fixture().await;
        let continuation = fixture.decision.continuation.clone();
        let mut economic = evaluated_economic(&fixture.decision).clone();
        let frames = vec![fixture.frames[0].clone()];
        let empty_positions = Vec::<OpenPosition>::new();
        let empty_fills = Vec::<FillRow>::new();
        let empty_settlements = Vec::<SettledMarketRow>::new();
        let evaluated_at_unix_ms = economic.risk.evaluated_at_unix_ms;
        let prepared_received_unix_ms = evaluated_at_unix_ms + 1_000;
        let mut source = fixture.source.clone();
        for sequence in RECEIPTS {
            let observation = source.get_mut(&sequence).unwrap();
            observation.received_unix_ms = evaluated_at_unix_ms;
            observation.received_at = ReceivedAt(
                OffsetDateTime::from_unix_timestamp_nanos(
                    i128::from(evaluated_at_unix_ms) * 1_000_000,
                )
                .unwrap(),
            );
        }
        // The observation's recorded clock must agree with its (moved) selected receipt, and the
        // recorded market/settlement clocks must equal the receipt-derived seconds.
        if let Some(observation) = economic.observation.as_mut() {
            observation.observed_unix_ms = evaluated_at_unix_ms;
        }
        economic.admission.market.observed_at_unix = evaluated_at_unix_ms.div_euclid(1_000);
        economic.admission.settlement.observed_at_unix = evaluated_at_unix_ms.div_euclid(1_000);
        economic.risk.financial_prefix = frames[0].receipt;
        economic.risk.price_receipts.clear();
        economic.balance.cash_before = fixture.start.starting_bankroll;
        economic.sizing.budget = fixture.start.starting_bankroll;

        let initial_context = RiskReplayContext {
            cash: fixture.start.starting_bankroll.to_decimal(),
            positions: &empty_positions,
            fills: &empty_fills,
            settlements: &empty_settlements,
            last_completed: None,
            start_receipt: frames[0].receipt,
            paper_prefix: &frames,
            source: &source,
            prepared_received_unix_ms,
            start_hot_config_hash: &fixture.start.hot_config_hash,
            financial_semantic_version: fixture.start.financial_semantic_version,
        };
        let snapshot =
            replayed_financial_snapshot(&initial_context, evaluated_at_unix_ms.div_euclid(1_000))
                .unwrap();
        assert!(snapshot.positions.is_empty());
        assert!(economic.risk.price_receipts.is_empty());
        let era = paper_era(frames.clone());
        let base = build_paper_risk_base(
            &era,
            continuation.facts.wallet,
            &economic.market.market_id,
            economic.balance.worst_case_debit,
            economic.risk.snapshot.per_trade_cap_bps,
        )
        .unwrap();
        economic.risk.snapshot = build_paper_risk_snapshot_from_source_receipts(
            &base,
            &snapshot,
            &era,
            &HashMap::new(),
            |receipt| Ok(source.get(&receipt.sequence.0).unwrap().received_unix_ms),
            evaluated_at_unix_ms.div_euclid(1_000),
            false,
            fixture.start.financial_semantic_version,
        )
        .unwrap();
        economic.risk.decision = match evaluate_risk(&economic.risk.snapshot) {
            RiskDecision::Approved => RiskDecisionAudit::Approved,
            RiskDecision::Blocked(reason) => RiskDecisionAudit::Blocked { reason },
        };
        let operation = crate::paper_recovery::PaperFillOperationIdentity {
            leader_wallet: continuation.facts.wallet,
            source_trade_id: continuation.facts.source_trade_id,
            observed_at_bucket: continuation.facts.source_epoch,
        };
        let context = RiskReplayContext {
            source: &source,
            ..initial_context
        };
        verify_economic(&operation, &economic, &context, None, false)
            .await
            .unwrap();

        for sequence in RECEIPTS {
            let mut late_source = source.clone();
            let observation = late_source.get_mut(&sequence).unwrap();
            observation.received_unix_ms = evaluated_at_unix_ms + 1;
            observation.received_at = ReceivedAt(
                OffsetDateTime::from_unix_timestamp_nanos(
                    i128::from(evaluated_at_unix_ms + 1) * 1_000_000,
                )
                .unwrap(),
            );
            let late_context = RiskReplayContext {
                source: &late_source,
                ..context
            };
            let expected = if sequence == 1005 {
                "Fill source observation receipts are noncausal"
            } else {
                "receipt has the wrong source contract or is noncausal"
            };
            assert_qualification_refusal(
                verify_economic(&operation, &economic, &late_context, None, false).await,
                expected,
            );
        }
    }

    /// PASS: an EconomicPrepared whose copied policy equals the frozen continuation is accepted.
    /// FAIL: the untampered fixture is rejected by qualification policy comparison.
    #[tokio::test]
    async fn winner_follow_policy_accepts_untampered_frozen_configuration() {
        let fixture = receipt_backed_decline_fixture().await;
        verify_winner_follow_economic_policy(
            &fixture.decision.continuation,
            evaluated_economic(&fixture.decision),
            dec!(100),
        )
        .unwrap();
    }

    fn assert_qualification_refusal<T: std::fmt::Debug>(
        result: Result<T, QualificationError>,
        expected: &str,
    ) {
        assert!(
            matches!(&result, Err(QualificationError::InsufficientEvidence(reason))
            if reason.ends_with(expected)),
            "expected {expected:?}, got {result:?}"
        );
    }

    /// PASS: changing only Contract sizing from five to ten fails closed.
    #[tokio::test]
    async fn winner_follow_policy_rejects_tampered_contract_quantity() {
        let fixture = receipt_backed_decline_fixture().await;
        let mut economic = evaluated_economic(&fixture.decision).clone();
        economic.sizing.mode = SizingModeAudit::Contract { contracts: 10 };
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(
                &fixture.decision.continuation,
                &economic,
                dec!(100),
            ),
            "EconomicPrepared execution policy differs from its frozen configuration and signal",
        );
    }

    /// PASS: changing only the copied slippage rate fails closed.
    #[tokio::test]
    async fn winner_follow_policy_rejects_tampered_slippage_rate() {
        let fixture = receipt_backed_decline_fixture().await;
        let mut economic = evaluated_economic(&fixture.decision).clone();
        economic.sizing.slippage_rate = dec!(0.01);
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(
                &fixture.decision.continuation,
                &economic,
                dec!(100),
            ),
            "EconomicPrepared execution policy differs from its frozen configuration and signal",
        );
    }

    /// PASS: changing only the copied price-impact cap fails closed.
    #[tokio::test]
    async fn winner_follow_policy_rejects_tampered_price_impact_cap() {
        let fixture = receipt_backed_decline_fixture().await;
        let mut economic = evaluated_economic(&fixture.decision).clone();
        economic.balance.price_impact_cap_bps = 10_000;
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(
                &fixture.decision.continuation,
                &economic,
                dec!(100),
            ),
            "EconomicPrepared execution policy differs from its frozen configuration and signal",
        );
    }

    /// PASS: changing only the copied price-band floor fails closed.
    #[tokio::test]
    async fn winner_follow_policy_rejects_tampered_price_band_floor() {
        let fixture = receipt_backed_decline_fixture().await;
        let mut economic = evaluated_economic(&fixture.decision).clone();
        economic.balance.band_floor = Price::ZERO;
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(
                &fixture.decision.continuation,
                &economic,
                dec!(100),
            ),
            "EconomicPrepared execution policy differs from its frozen configuration and signal",
        );
    }

    /// PASS: changing only the copied exclusive price-band ceiling fails closed.
    #[tokio::test]
    async fn winner_follow_policy_rejects_tampered_price_band_ceiling() {
        let fixture = receipt_backed_decline_fixture().await;
        let mut economic = evaluated_economic(&fixture.decision).clone();
        economic.balance.band_ceiling_exclusive = Price::ONE;
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(
                &fixture.decision.continuation,
                &economic,
                dec!(100),
            ),
            "EconomicPrepared execution policy differs from its frozen configuration and signal",
        );
    }

    /// PASS: changing only the copied no-chase ceiling from 0.50 to 0.90 fails closed.
    #[tokio::test]
    async fn winner_follow_policy_rejects_tampered_chase_ceiling() {
        let fixture = receipt_backed_decline_fixture().await;
        let mut economic = evaluated_economic(&fixture.decision).clone();
        economic.balance.chase_ceiling = Price::new(dec!(0.90)).unwrap();
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(
                &fixture.decision.continuation,
                &economic,
                dec!(100),
            ),
            "EconomicPrepared execution policy differs from its frozen configuration and signal",
        );
    }

    /// PASS: changing only the copied Kelly fraction fails closed.
    #[test]
    fn winner_follow_policy_rejects_tampered_kelly_fraction() {
        let (continuation, mut economic) = winner_follow_kelly_policy_fixture();
        assert!(matches!(
            economic.sizing.mode,
            SizingModeAudit::Kelly { .. }
        ));
        if let SizingModeAudit::Kelly { fraction, .. } = &mut economic.sizing.mode {
            *fraction = KELLY_NORMAL;
        }
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(&continuation, &economic, dec!(100)),
            "EconomicPrepared execution policy differs from its frozen configuration and signal",
        );
    }

    /// PASS: changing only the copied Kelly probability fails closed.
    #[test]
    fn winner_follow_policy_rejects_tampered_probability() {
        let (continuation, mut economic) = winner_follow_kelly_policy_fixture();
        assert!(matches!(
            economic.sizing.mode,
            SizingModeAudit::Kelly { .. }
        ));
        if let SizingModeAudit::Kelly { probability, .. } = &mut economic.sizing.mode {
            *probability = Probability::new(dec!(0.70)).unwrap();
        }
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(&continuation, &economic, dec!(100)),
            "EconomicPrepared execution policy differs from its frozen configuration and signal",
        );
    }

    /// PASS: the strategy's five-contract allocation equals the signed economic plan.
    /// FAIL: changing only the plan quantity to ten contracts fails closed.
    #[test]
    fn winner_follow_intent_allocation_must_equal_the_sized_plan() {
        let (continuation, mut economic) = winner_follow_policy_fixture();
        let (signal, mode) =
            verify_winner_follow_economic_policy(&continuation, &economic, dec!(100)).unwrap();
        let intent = pe_strategy_winner_follow::WinnerFollowStrategy::new(
            continuation
                .facts
                .applied_configuration
                .winner_follow_config(),
        )
        .evaluate_at_price(
            &signal,
            economic.sizing.all_in_price,
            continuation.facts.frozen_basis.win_rate_p,
            economic.risk.snapshot.clone(),
            continuation.facts.frozen_basis.bankroll,
            mode,
        )
        .unwrap();
        verify_winner_follow_intent_plan(
            &intent,
            &economic,
            6,
            &continuation.facts.source_trade_id,
        )
        .unwrap();

        economic.sizing.minimum_shares = ShareAmount::from_whole(10).unwrap();
        assert_qualification_refusal(
            verify_winner_follow_intent_plan(
                &intent,
                &economic,
                6,
                &continuation.facts.source_trade_id,
            ),
            "Winner-Follow allocation or limit differs from its sized economic plan",
        );
    }

    #[test]
    fn semantic_three_dollar_intent_requires_signed_plan_conversion() {
        let (continuation, mut economic) = winner_follow_policy_fixture();
        economic.version = 2;
        economic.balance.chase_ceiling = Price::ONE;
        economic.sizing.mode = SizingModeAudit::Dollar { usd: dec!(25) };
        economic.ladder.minimum_shares = ShareAmount::from_decimal_exact(dec!(7.123456)).unwrap();
        economic.sizing.minimum_shares = economic.ladder.minimum_shares;
        let (signal, mode) = reconstruct_winner_follow_signal(&continuation).unwrap();
        let mut intent = pe_strategy_winner_follow::WinnerFollowStrategy::new(
            continuation
                .facts
                .applied_configuration
                .winner_follow_config(),
        )
        .evaluate_at_price_with_limit(
            &signal,
            economic.sizing.all_in_price,
            economic.ladder.limit_price,
            continuation.facts.frozen_basis.win_rate_p,
            economic.risk.snapshot.clone(),
            continuation.facts.frozen_basis.bankroll,
            mode,
        )
        .unwrap();
        intent.contracts =
            pe_venue_polymarket::ladder::signed_share_contracts(economic.ladder.minimum_shares)
                .unwrap();
        verify_winner_follow_intent_plan(
            &intent,
            &economic,
            7,
            &continuation.facts.source_trade_id,
        )
        .unwrap();
        intent.contracts = pe_core_types::ContractQty(6);
        assert!(Decimal::from(intent.contracts.0) * economic.sizing.all_in_price.0 < dec!(25));
        assert_qualification_refusal(
            verify_winner_follow_intent_plan(
                &intent,
                &economic,
                7,
                &continuation.facts.source_trade_id,
            ),
            "Winner-Follow allocation or limit differs from its sized economic plan",
        );
    }

    #[test]
    fn cash_fraction_qualification_uses_recorded_cash_and_rejects_wrong_start() {
        let (mut continuation, mut economic) = winner_follow_policy_fixture();
        continuation.facts.applied_configuration.sizing_mode =
            pe_strategy_winner_follow::SizingMode::CashFraction {
                fraction: dec!(0.00375),
            };
        let cash = economic.balance.cash_before.to_decimal();
        let start = (cash - dec!(0.1)) / dec!(0.7);
        economic.sizing.mode = SizingModeAudit::Dollar {
            usd: pe_strategy_winner_follow::cash_fraction_budget(dec!(0.00375), cash, start)
                .unwrap(),
        };
        verify_winner_follow_economic_policy(&continuation, &economic, start).unwrap();
        assert!(
            verify_winner_follow_economic_policy(&continuation, &economic, start + dec!(1))
                .is_err()
        );
        economic.balance.cash_before =
            CollateralAmount::from_decimal_exact(cash + dec!(1)).unwrap();
        assert!(verify_winner_follow_economic_policy(&continuation, &economic, start).is_err());
    }

    #[tokio::test]
    async fn economic_risk_replay_rebuilds_recorded_kill_only_policy() {
        let fixture = receipt_backed_decline_fixture().await;
        let continuation = fixture.decision.continuation.clone();
        let mut economic = evaluated_economic(&fixture.decision).clone();
        economic.risk.snapshot.drawdown_policy = pe_risk_engine::DrawdownPolicy::KillOnly;
        economic.risk.decision = match evaluate_risk(&economic.risk.snapshot) {
            RiskDecision::Approved => RiskDecisionAudit::Approved,
            RiskDecision::Blocked(reason) => RiskDecisionAudit::Blocked { reason },
        };
        assert_eq!(economic.risk.decision, RiskDecisionAudit::Approved);
        let financial = financial_state_at_prefix(
            fixture.start.starting_bankroll.to_decimal(),
            &fixture.facts,
            economic.risk.financial_prefix,
        )
        .unwrap();
        let context = RiskReplayContext {
            cash: financial.cash,
            positions: &financial.positions,
            fills: &financial.fills,
            settlements: &financial.settlements,
            last_completed: financial.last_completed,
            start_receipt: fixture.frames[0].receipt,
            paper_prefix: &fixture.frames,
            source: &fixture.source,
            prepared_received_unix_ms: economic.risk.evaluated_at_unix_ms,
            start_hot_config_hash: &fixture.start.hot_config_hash,
            financial_semantic_version: fixture.start.financial_semantic_version,
        };
        let operation = crate::paper_recovery::PaperFillOperationIdentity {
            leader_wallet: continuation.facts.wallet,
            source_trade_id: continuation.facts.source_trade_id,
            observed_at_bucket: continuation.facts.source_epoch,
        };
        assert_eq!(
            verify_economic(&operation, &economic, &context, None, true)
                .await
                .unwrap(),
            economic
        );
    }

    #[test]
    fn semantic_two_replay_requires_neutral_chase_and_exact_signed_limit() {
        let (mut continuation, mut economic) = winner_follow_policy_fixture();
        let mut encoded = serde_json::to_value(&continuation).unwrap();
        encoded["version"] = serde_json::json!(6);
        continuation = serde_json::from_value(encoded).unwrap();
        continuation.facts.price = Price::new(dec!(0.49)).unwrap();
        economic.version = 2;
        economic.balance.chase_ceiling = Price::ONE;
        let (signal, mode) =
            verify_winner_follow_economic_policy(&continuation, &economic, dec!(100)).unwrap();
        let strategy = pe_strategy_winner_follow::WinnerFollowStrategy::new(
            continuation
                .facts
                .applied_configuration
                .winner_follow_config(),
        );
        let intent = strategy
            .evaluate_at_price_with_limit(
                &signal,
                economic.sizing.all_in_price,
                economic.ladder.limit_price,
                continuation.facts.frozen_basis.win_rate_p,
                economic.risk.snapshot.clone(),
                continuation.facts.frozen_basis.bankroll,
                mode,
            )
            .unwrap();
        assert_ne!(intent.limit_price, signal.leader_price);
        verify_winner_follow_intent_plan(
            &intent,
            &economic,
            6,
            &continuation.facts.source_trade_id,
        )
        .unwrap();
        economic.balance.chase_ceiling = signal.leader_price;
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(&continuation, &economic, dec!(100)),
            "EconomicPrepared execution policy differs from its frozen configuration and signal",
        );
        economic.balance.chase_ceiling = Price::ONE;
        economic.ladder.limit_price = Price::new(dec!(0.51)).unwrap();
        assert_qualification_refusal(
            verify_winner_follow_intent_plan(
                &intent,
                &economic,
                6,
                &continuation.facts.source_trade_id,
            ),
            "Winner-Follow allocation or limit differs from its sized economic plan",
        );
    }

    #[test]
    fn semantic_three_uses_economic_wire_two_and_complete_read_policy() {
        let (continuation, mut economic) = winner_follow_policy_fixture();
        let mut wire = serde_json::to_value(&continuation).unwrap();
        wire["version"] = serde_json::json!(7);
        wire["source_authority"] = serde_json::json!("complete_read");
        let current: DecisionContinuationV3 = serde_json::from_value(wire).unwrap();
        assert_eq!(current.financial_semantic(), 3);
        economic.version = 2;
        economic.balance.chase_ceiling = Price::ONE;
        verify_winner_follow_economic_policy(&current, &economic, dec!(100)).unwrap();
        for semantic in [2, 3] {
            verify_economic_configuration(
                &economic,
                &economic.applied_configuration_hash,
                semantic,
            )
            .unwrap();
        }
        economic.version = 3;
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(&current, &economic, dec!(100)),
            "EconomicPrepared execution policy differs from its frozen configuration and signal",
        );
        assert_qualification_refusal(
            verify_economic_configuration(&economic, &economic.applied_configuration_hash, 3),
            "EconomicPrepared version differs from QualificationStarted financial semantics",
        );
        let mut frame = current;
        frame.source_authority = Some(crate::bucket_commit::SourceAuthority::ActivityFrame);
        economic.version = 2;
        assert_qualification_refusal(
            verify_winner_follow_economic_policy(&frame, &economic, dec!(100)),
            "frozen continuation does not match durable row",
        );
        assert_qualification_refusal(
            decision_observation_from_source(&frame, &BTreeMap::new()),
            "frozen continuation does not match durable row",
        );
    }

    /// PASS: the strategy limit bounds the exact economic ladder limit.
    /// FAIL: moving only the ladder limit above the strategy limit fails closed.
    #[test]
    fn winner_follow_intent_limit_must_bound_the_sized_plan() {
        let (continuation, mut economic) = winner_follow_policy_fixture();
        let (signal, mode) =
            verify_winner_follow_economic_policy(&continuation, &economic, dec!(100)).unwrap();
        let intent = pe_strategy_winner_follow::WinnerFollowStrategy::new(
            continuation
                .facts
                .applied_configuration
                .winner_follow_config(),
        )
        .evaluate_at_price(
            &signal,
            economic.sizing.all_in_price,
            continuation.facts.frozen_basis.win_rate_p,
            economic.risk.snapshot.clone(),
            continuation.facts.frozen_basis.bankroll,
            mode,
        )
        .unwrap();
        verify_winner_follow_intent_plan(
            &intent,
            &economic,
            6,
            &continuation.facts.source_trade_id,
        )
        .unwrap();

        economic.ladder.limit_price = Price::new(dec!(0.51)).unwrap();
        assert_qualification_refusal(
            verify_winner_follow_intent_plan(
                &intent,
                &economic,
                6,
                &continuation.facts.source_trade_id,
            ),
            "Winner-Follow allocation or limit differs from its sized economic plan",
        );
    }

    /// PASS: a fill whose market resolves after its recorded risk prefix replays against the open
    /// position at that prefix, while an absent or regressing receipt is insufficient evidence.
    /// FAIL: replay uses the post-resolution state, or either falsifier reaches economic replay.
    #[tokio::test]
    async fn fill_risk_replay_is_bounded_by_its_recorded_financial_prefix() {
        const EVALUATED_MS: i64 = 1_800_000_010_000;
        let mut fixture = receipt_backed_decline_fixture().await;
        let continuation = fixture.decision.continuation.clone();
        let economic = fixture
            .decision
            .post_boundary
            .body
            .terminal
            .decline
            .as_ref()
            .and_then(|decline| match &decline.inputs {
                WinnerFollowDecisionInputs::Evaluated { economic, .. } => {
                    Some(economic.as_ref().clone())
                }
                WinnerFollowDecisionInputs::RiskInputsUnavailable { .. } => None,
            })
            .expect("receipt-backed fixture must contain evaluated inputs");
        let recorded_prefix = fixture.frames[2].receipt;
        assert_eq!(economic.risk.financial_prefix, recorded_prefix);

        let open_condition = fixture
            .facts
            .first()
            .and_then(|fact| match &fact.payload {
                FinancialPayload::Fill { economic, .. } => {
                    Some(economic.market.condition_id.clone())
                }
                FinancialPayload::Resolution { .. } => None,
            })
            .expect("fixture must begin with a fill");
        let resolution_payload = FinancialPayload::Resolution {
            condition_id: open_condition,
            payout_by_outcome_index_json: "[\"1\",\"0\"]".to_owned(),
            resolution_source_receipt: test_receipt(2_000),
        };
        let resolution_prepared = test_frame(
            4,
            EVALUATED_MS.div_euclid(1_000) + 1,
            PaperLogRecord::FinancialPrepared {
                expected_authority: crate::paper_recovery::ExpectedAuthority {
                    qualification_start_receipt: fixture.frames[0].receipt,
                    prior_completed_prepared_sequence: Some(EventSeq(2)),
                },
                payload: resolution_payload.clone(),
            },
        );
        let resolution_result = FinancialResult::Resolution {
            canonical: crate::paper_recovery::CanonicalResolutionResult {
                outcome: "applied".to_owned(),
                bankroll: dec!(120),
                applied_prepared_seq: resolution_prepared.receipt.sequence,
                credit: CollateralAmount::from_decimal_exact(dec!(40)).unwrap(),
                settled_at_unix: EVALUATED_MS.div_euclid(1_000) + 1,
            },
        };
        let resolution_final = test_frame(
            5,
            EVALUATED_MS.div_euclid(1_000) + 2,
            PaperLogRecord::FinancialFinal {
                prepared_receipt: resolution_prepared.receipt,
                result: resolution_result.clone(),
            },
        );
        fixture.facts.push(CompletedFinancialFact {
            prepared_receipt: resolution_prepared.receipt,
            final_receipt: resolution_final.receipt,
            payload: resolution_payload,
            result: resolution_result,
        });
        fixture.frames.push(resolution_prepared);
        fixture.frames.push(resolution_final);

        let operation = crate::paper_recovery::PaperFillOperationIdentity {
            leader_wallet: continuation.facts.wallet,
            source_trade_id: continuation.facts.source_trade_id.clone(),
            observed_at_bucket: continuation.facts.source_epoch,
        };
        fixture.frames.push(test_frame(
            6,
            EVALUATED_MS.div_euclid(1_000) + 3,
            PaperLogRecord::FinancialPrepared {
                expected_authority: crate::paper_recovery::ExpectedAuthority {
                    qualification_start_receipt: fixture.frames[0].receipt,
                    prior_completed_prepared_sequence: Some(EventSeq(4)),
                },
                payload: FinancialPayload::Fill {
                    operation: operation.clone(),
                    economic: economic.clone(),
                },
            },
        ));
        let prepared_index = fixture.frames.len() - 1;
        let mut previous_fill_prefix = None;
        let paper_prefix = recorded_fill_paper_prefix(
            &fixture.frames[..prepared_index],
            economic.risk.financial_prefix,
            economic.risk.evaluated_at_unix_ms,
            &mut previous_fill_prefix,
        )
        .unwrap();
        assert_eq!(paper_prefix.last().unwrap().receipt, recorded_prefix);

        let financial_at_prefix = financial_state_at_prefix(
            fixture.start.starting_bankroll.to_decimal(),
            &fixture.facts,
            recorded_prefix,
        )
        .unwrap();
        let post_resolution = financial_state_at_prefix(
            fixture.start.starting_bankroll.to_decimal(),
            &fixture.facts,
            fixture.frames[4].receipt,
        )
        .unwrap();
        assert_eq!(financial_at_prefix.positions.len(), 1);
        assert!(post_resolution.positions.is_empty());

        let replay = RiskReplayContext {
            cash: financial_at_prefix.cash,
            positions: &financial_at_prefix.positions,
            fills: &financial_at_prefix.fills,
            settlements: &financial_at_prefix.settlements,
            last_completed: financial_at_prefix.last_completed,
            start_receipt: fixture.frames[0].receipt,
            paper_prefix,
            source: &fixture.source,
            prepared_received_unix_ms: received_unix_ms(&fixture.frames[prepared_index].envelope)
                .unwrap(),
            start_hot_config_hash: &fixture.start.hot_config_hash,
            financial_semantic_version: fixture.start.financial_semantic_version,
        };
        assert_eq!(
            verify_economic(&operation, &economic, &replay, None, false)
                .await
                .unwrap(),
            economic
        );
        assert!(matches!(
            verify_economic(&operation, &economic, &replay, None, true).await,
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("risk decision is not an approval")
        ));

        assert!(matches!(
            recorded_fill_paper_prefix(
                &fixture.frames[..prepared_index],
                test_receipt(999),
                economic.risk.evaluated_at_unix_ms,
                &mut previous_fill_prefix,
            ),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("absent")
        ));
        assert!(matches!(
            recorded_fill_paper_prefix(
                &fixture.frames[..prepared_index],
                fixture.frames[0].receipt,
                economic.risk.evaluated_at_unix_ms,
                &mut previous_fill_prefix,
            ),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("regresses")
        ));
    }

    /// PASS: qualification replays every foreign-owner halt cause through the shared global
    /// overlay, and a recovered raw absolute-loss value remains blocked by its paper-owned latch.
    /// FAIL: any recorded globally clamped snapshot differs from causal qualification replay.
    #[tokio::test]
    async fn economic_risk_replay_applies_complete_global_halt_overlay() {
        let cases = [
            (
                RiskHaltOwner::LiveAccount(AccountId::new("live-absolute").unwrap()),
                RiskHaltCause::AbsoluteLoss,
            ),
            (
                RiskHaltOwner::LiveAccount(AccountId::new("live-intraday").unwrap()),
                RiskHaltCause::IntradayDrawdown,
            ),
            (
                RiskHaltOwner::LiveAccount(AccountId::new("live-rolling").unwrap()),
                RiskHaltCause::Rolling7dDrawdown,
            ),
            (
                RiskHaltOwner::LiveAccount(AccountId::new("live-latency").unwrap()),
                RiskHaltCause::CopyLatency,
            ),
            (RiskHaltOwner::Paper, RiskHaltCause::AbsoluteLoss),
        ];

        for (owner, cause) in cases {
            let fixture = receipt_backed_decline_fixture().await;
            let continuation = fixture.decision.continuation.clone();
            let mut economic = fixture
                .decision
                .post_boundary
                .body
                .terminal
                .decline
                .as_ref()
                .and_then(|decline| match &decline.inputs {
                    WinnerFollowDecisionInputs::Evaluated { economic, .. } => {
                        Some(economic.as_ref().clone())
                    }
                    WinnerFollowDecisionInputs::RiskInputsUnavailable { .. } => None,
                })
                .expect("receipt-backed fixture must contain evaluated inputs");
            if owner == RiskHaltOwner::Paper {
                assert!(
                    economic.risk.snapshot.absolute_pnl_bps.0 > KILL_SWITCH_DRAWDOWN_BPS,
                    "the manual-latch case requires recovered raw absolute PnL"
                );
            }
            let halt = test_frame(
                4,
                economic.risk.evaluated_at_unix_ms.div_euclid(1_000) - 20,
                PaperLogRecord::RiskHaltChanged {
                    owner: owner.clone(),
                    cause,
                    state: crate::paper_recovery::HaltState::Engaged,
                    evidence: serde_json::json!({}),
                },
            );
            economic.risk.financial_prefix = halt.receipt;
            apply_global_risk_halts(
                &HashSet::from([(owner, cause)]),
                &mut economic.risk.snapshot,
                fixture.start.financial_semantic_version < 2,
            );
            economic.risk.decision = match evaluate_risk(&economic.risk.snapshot) {
                RiskDecision::Approved => RiskDecisionAudit::Approved,
                RiskDecision::Blocked(reason) => RiskDecisionAudit::Blocked { reason },
            };
            let mut frames = fixture.frames.clone();
            frames.push(halt);
            let financial = financial_state_at_prefix(
                fixture.start.starting_bankroll.to_decimal(),
                &fixture.facts,
                economic.risk.financial_prefix,
            )
            .unwrap();
            let operation = crate::paper_recovery::PaperFillOperationIdentity {
                leader_wallet: continuation.facts.wallet,
                source_trade_id: continuation.facts.source_trade_id,
                observed_at_bucket: continuation.facts.source_epoch,
            };
            let replay = RiskReplayContext {
                cash: financial.cash,
                positions: &financial.positions,
                fills: &financial.fills,
                settlements: &financial.settlements,
                last_completed: financial.last_completed,
                start_receipt: frames[0].receipt,
                paper_prefix: &frames,
                source: &fixture.source,
                prepared_received_unix_ms: economic.risk.evaluated_at_unix_ms,
                start_hot_config_hash: &fixture.start.hot_config_hash,
                financial_semantic_version: fixture.start.financial_semantic_version,
            };

            assert_eq!(
                verify_economic(&operation, &economic, &replay, None, false)
                    .await
                    .unwrap(),
                economic
            );
        }
    }

    /// A semantic-1 decision keeps its historical latency audit, while a later semantic-2
    /// continuation in the same generation reconstructs false from the same active halt prefix.
    /// Qualification checks only pre-seal decisions under its Start semantic, so this test checks
    /// each reconstruction directly.
    #[tokio::test]
    async fn mixed_era_evaluated_risk_replays_recorded_latency_semantics() {
        let fixture = receipt_backed_decline_fixture().await;
        for semantic in [1_u32, 2] {
            let continuation = if semantic == 2 {
                let mut encoded = serde_json::to_value(&fixture.decision.continuation).unwrap();
                encoded["version"] = serde_json::json!(6);
                serde_json::from_value(encoded).unwrap()
            } else {
                fixture.decision.continuation.clone()
            };
            assert_eq!(continuation.version() == 6, semantic == 2);
            let mut economic = evaluated_economic(&fixture.decision).clone();
            economic.version = u16::try_from(semantic).unwrap();
            if semantic == 2 {
                // Wire 2 always carries the neutral current-book chase ceiling.
                economic.balance.chase_ceiling = Price::ONE;
            }
            let halt = test_frame(
                4,
                economic.risk.evaluated_at_unix_ms.div_euclid(1_000) - 20,
                PaperLogRecord::RiskHaltChanged {
                    owner: RiskHaltOwner::Paper,
                    cause: RiskHaltCause::CopyLatency,
                    state: crate::paper_recovery::HaltState::Engaged,
                    evidence: serde_json::json!({"fixture": "mixed-era"}),
                },
            );
            economic.risk.financial_prefix = halt.receipt;
            economic.risk.snapshot.copy_latency_kill_switch_active = semantic == 1;
            economic.risk.decision = match evaluate_risk(&economic.risk.snapshot) {
                RiskDecision::Approved => RiskDecisionAudit::Approved,
                RiskDecision::Blocked(reason) => RiskDecisionAudit::Blocked { reason },
            };
            let mut frames = fixture.frames.clone();
            frames.push(halt);
            let financial = financial_state_at_prefix(
                fixture.start.starting_bankroll.to_decimal(),
                &fixture.facts,
                economic.risk.financial_prefix,
            )
            .unwrap();
            let operation = crate::paper_recovery::PaperFillOperationIdentity {
                leader_wallet: continuation.facts.wallet,
                source_trade_id: continuation.facts.source_trade_id.clone(),
                observed_at_bucket: continuation.facts.source_epoch,
            };
            let replay = RiskReplayContext {
                cash: financial.cash,
                positions: &financial.positions,
                fills: &financial.fills,
                settlements: &financial.settlements,
                last_completed: financial.last_completed,
                start_receipt: frames[0].receipt,
                paper_prefix: &frames,
                source: &fixture.source,
                prepared_received_unix_ms: economic.risk.evaluated_at_unix_ms,
                start_hot_config_hash: &fixture.start.hot_config_hash,
                financial_semantic_version: if continuation.version() == 6 { 2 } else { 1 },
            };
            let verified = verify_economic(&operation, &economic, &replay, None, false)
                .await
                .unwrap();
            assert_eq!(verified.risk, economic.risk);
            assert_eq!(
                serde_json::to_vec(&verified.risk).unwrap(),
                serde_json::to_vec(&economic.risk).unwrap()
            );
            assert_eq!(
                verified.risk.snapshot.copy_latency_kill_switch_active,
                semantic == 1
            );
        }
    }

    /// The unavailable-input replay selects its latency rule from the continuation, so a
    /// missing historical latency receipt is a typed semantic-1 cause but not semantic-2 input.
    #[tokio::test]
    async fn mixed_era_unavailable_risk_replays_recorded_semantic() {
        let mut fixture = receipt_backed_decline_fixture().await;
        let economic = evaluated_economic(&fixture.decision);
        let evidence = WinnerFollowRiskInputEvidence {
            financial_prefix: Some(economic.risk.financial_prefix),
            price_receipts: economic.risk.price_receipts.clone(),
            evaluated_at_unix_ms: economic.risk.evaluated_at_unix_ms,
            proposed_debit: economic.balance.worst_case_debit,
            per_trade_cap_bps: economic.risk.snapshot.per_trade_cap_bps,
        };
        fixture.source.remove(&1008);
        let legacy = fixture.decision.continuation.clone();
        assert_eq!(
            replay_unavailable_risk_inputs(&legacy, &evidence, &fixture.start, &fixture.context())
                .await
                .unwrap(),
            Some(RiskInputsUnavailable::PriceMissing)
        );
        let recorded = WinnerFollowDecisionInputs::RiskInputsUnavailable {
            cause: RiskInputsUnavailable::PriceMissing,
            evidence: evidence.clone(),
        };
        let expected = pe_strategy_winner_follow::WinnerFollowDeclineAudit::RiskInputsUnavailable;
        verify_winner_follow_decline_decision(
            &legacy,
            &recorded,
            &expected,
            &fixture.observations,
            &fixture.start,
            &fixture.context(),
        )
        .await
        .unwrap();
        let mut encoded = serde_json::to_value(&legacy).unwrap();
        encoded["version"] = serde_json::json!(6);
        let current: DecisionContinuationV3 = serde_json::from_value(encoded).unwrap();
        assert_eq!(current.version(), 6);
        assert_eq!(
            replay_unavailable_risk_inputs(&current, &evidence, &fixture.start, &fixture.context())
                .await
                .unwrap(),
            None
        );
        assert!(matches!(
            verify_winner_follow_decline_decision(
                &current,
                &recorded,
                &expected,
                &fixture.observations,
                &fixture.start,
                &fixture.context(),
            )
            .await,
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("recorded unavailable risk input")
        ));
        let encoded = serde_json::to_vec(&evidence).unwrap();
        assert_eq!(
            serde_json::from_slice::<WinnerFollowRiskInputEvidence>(&encoded).unwrap(),
            evidence
        );
    }

    /// PASS: with a paper drawdown halt engaged at the prefix whose stop the evaluation's own
    /// reconstructed value clears, the unclamped recorded snapshot verifies (the runtime released
    /// the cause before applying the overlay) and the clone clamped by the stale prefix set is
    /// rejected with the exact snapshot-mismatch reason. FAIL: either expectation is violated.
    #[tokio::test]
    async fn economic_risk_replay_releases_paper_halt_cleared_by_its_evaluation() {
        // The receipt-backed fixture is already inside its intraday stop, so the rolling window
        // is the cause whose recovered raw value clears its stop.
        let cause = RiskHaltCause::Rolling7dDrawdown;
        let stop = pe_risk_engine::ROLLING_7D_STOP_BPS;
        let fixture = receipt_backed_decline_fixture().await;
        let continuation = fixture.decision.continuation.clone();
        let mut released = evaluated_economic(&fixture.decision).clone();
        let raw = released.risk.snapshot.rolling_7d_pnl_bps.0;
        assert!(
            raw > stop,
            "the release case requires a recovered raw value above the stop"
        );
        let halt = test_frame(
            4,
            released.risk.evaluated_at_unix_ms.div_euclid(1_000) - 20,
            PaperLogRecord::RiskHaltChanged {
                owner: RiskHaltOwner::Paper,
                cause,
                state: crate::paper_recovery::HaltState::Engaged,
                evidence: serde_json::json!({}),
            },
        );
        released.risk.financial_prefix = halt.receipt;
        let mut frames = fixture.frames.clone();
        frames.push(halt);
        let financial = financial_state_at_prefix(
            fixture.start.starting_bankroll.to_decimal(),
            &fixture.facts,
            released.risk.financial_prefix,
        )
        .unwrap();
        let operation = crate::paper_recovery::PaperFillOperationIdentity {
            leader_wallet: continuation.facts.wallet,
            source_trade_id: continuation.facts.source_trade_id,
            observed_at_bucket: continuation.facts.source_epoch,
        };
        let replay = RiskReplayContext {
            cash: financial.cash,
            positions: &financial.positions,
            fills: &financial.fills,
            settlements: &financial.settlements,
            last_completed: financial.last_completed,
            start_receipt: frames[0].receipt,
            paper_prefix: &frames,
            source: &fixture.source,
            prepared_received_unix_ms: released.risk.evaluated_at_unix_ms,
            start_hot_config_hash: &fixture.start.hot_config_hash,
            financial_semantic_version: fixture.start.financial_semantic_version,
        };

        assert_eq!(
            verify_economic(&operation, &released, &replay, None, false)
                .await
                .unwrap(),
            released,
            "the released evaluation must verify unclamped"
        );

        let mut clamped = released.clone();
        apply_global_risk_halts(
            &HashSet::from([(RiskHaltOwner::Paper, cause)]),
            &mut clamped.risk.snapshot,
            true,
        );
        clamped.risk.decision = match evaluate_risk(&clamped.risk.snapshot) {
            RiskDecision::Approved => RiskDecisionAudit::Approved,
            RiskDecision::Blocked(reason) => RiskDecisionAudit::Blocked { reason },
        };
        assert_ne!(clamped.risk.snapshot, released.risk.snapshot);
        assert!(matches!(
            verify_economic(&operation, &clamped, &replay, None, false).await,
            Err(QualificationError::InsufficientEvidence(reason))
                if reason == "EconomicPrepared risk snapshot differs from causal replay"
        ));
    }

    /// PASS: the verifier accepts a recorded Entry only when the shared complete-second
    /// classifier independently derives Entry from the causal ledger.
    #[test]
    fn complete_second_replay_accepts_matching_entry_classification() {
        let (continuation, mutation) = classification_fixture();
        let ledger = PositionLedger::new();
        let (_, expected) = ledger
            .simulate_all_or_none(std::slice::from_ref(&mutation))
            .unwrap();

        verify_complete_second_action(&ledger, &continuation, &[mutation], &expected).unwrap();
    }

    #[test]
    fn same_second_piece_replay_selects_the_recorded_continuation() {
        let (mut continuation, mutation) = classification_fixture();
        let ledger = PositionLedger::new();
        let mut second = mutation.clone();
        second.source_trade_id = SourceTradeId(format!("{}z", mutation.source_trade_id.0));
        let mut mutations = vec![second, mutation];
        let (_, expected) = ledger.simulate_all_or_none(&mutations).unwrap();
        let mut wire = serde_json::to_value(&continuation).unwrap();
        wire["version"] = serde_json::json!(7);
        wire["source_authority"] = serde_json::json!("complete_read");
        continuation = serde_json::from_value(wire.clone()).unwrap();
        verify_complete_second_action(&ledger, &continuation, &mutations, &expected).unwrap();
        let mut wrong_representative = continuation.clone();
        wrong_representative.facts.source_trade_id = mutations[0].source_trade_id.clone();
        assert_qualification_refusal(
            verify_complete_second_action(&ledger, &wrong_representative, &mutations, &expected),
            "classification differs from complete-second replay",
        );
        wire["version"] = serde_json::json!(6);
        wire.as_object_mut().unwrap().remove("source_authority");
        let historical = serde_json::from_value(wire).unwrap();
        assert_qualification_refusal(
            verify_complete_second_action(&ledger, &historical, &mutations, &expected),
            "classification differs from complete-second replay",
        );
        if let pe_position_ledger::LedgerEffect::Trade { outcome_id, .. } = &mut mutations[0].effect
        {
            *outcome_id = OutcomeId(1);
        }
        let (_, expected) = ledger.simulate_all_or_none(&mutations).unwrap();
        assert_qualification_refusal(
            verify_complete_second_action(&ledger, &continuation, &mutations, &expected),
            "classification differs from complete-second replay",
        );
    }

    #[test]
    fn raw_only_trade_and_redeem_combos_do_not_change_qualification_entry_classification() {
        let (continuation, mutation) = classification_fixture();
        let wallet = mutation.wallet;
        let epoch = mutation.source_time.0.unix_timestamp();
        let ledger = PositionLedger::new();
        let (_, expected) = ledger
            .simulate_all_or_none(std::slice::from_ref(&mutation))
            .unwrap();
        for kind in ["TRADE", "REDEEM"] {
            let mut row = activity_row("combo", "combo-asset", "1", "1", "combo-tx", epoch);
            row["type"] = serde_json::json!(kind);
            row["isCombo"] = serde_json::json!(true);
            row["outcomeIndex"] = serde_json::json!(999);
            row["outcome"] = serde_json::json!("");
            let aggregates = pe_source_polymarket_public::parse_activity_response(
                &activity_payload(vec![row]),
                wallet,
                &pe_source_polymarket_public::ActivityParseContext {
                    source_id: SourceId("fixture".to_owned()),
                    observed_at: SourceTimestamp(mutation.source_time.0),
                    received_at: ReceivedAt(mutation.source_time.0),
                    transport: pe_source_polymarket_public::ActivityTransport::Rest,
                },
            )
            .unwrap()
            .aggregates()
            .unwrap();
            let combo = LedgerMutation::from_activity(&aggregates[0]).unwrap();
            assert_eq!(combo.effect, pe_position_ledger::LedgerEffect::RawOnly);
            let groups = vec![
                pe_paper_state::ActivityGroupRow {
                    source_trade_id: combo.source_trade_id,
                    source_epoch: epoch,
                    semantic_revision: aggregates[0].semantic_revision.as_str().to_owned(),
                    disposition: "raw_only".to_owned(),
                    proof_json: combo.effect.to_document().unwrap(),
                },
                pe_paper_state::ActivityGroupRow {
                    source_trade_id: mutation.source_trade_id.clone(),
                    source_epoch: epoch,
                    semantic_revision: "entry".to_owned(),
                    disposition: "decision_pending".to_owned(),
                    proof_json: expected[0].to_document().unwrap(),
                },
            ];
            let (applied, expected) = recorded_applied_bucket(wallet, epoch, &groups).unwrap();
            assert_eq!(applied.len(), 1);
            verify_complete_second_action(&ledger, &continuation, &applied, &expected).unwrap();
        }
        for disposition in ["raw_only", "reanchor_required_redemption"] {
            assert!(!recorded_group_was_applied(&mutation.source_trade_id, disposition).unwrap());
        }
    }

    /// PASS: the independent first entry verifies only under generation five's repaired proof;
    /// the authentic legacy read retains the larger-component refusal.
    #[test]
    fn complete_second_replay_dispatches_by_continuation_generation() {
        let mut rows = (0..5)
            .map(|index| {
                activity_row(
                    "market-a",
                    "asset-a",
                    "1",
                    "0.5",
                    &format!("tx-{index}"),
                    100,
                )
            })
            .collect::<Vec<_>>();
        rows.push(activity_row(
            "market-b", "asset-b", "1", "0.5", "entry-b", 100,
        ));
        let payload = activity_payload(rows);
        let aggregates = parsed_aggregates(&[&payload]);
        let target = aggregates
            .iter()
            .find(|aggregate| aggregate.group_id.components().transaction_hash == "entry-b")
            .unwrap();
        let observation = activity_observation(2, &payload);
        let (page, evidence) = activity_page_pair(&observation, &payload, None, 100, 0);
        let (template, _) = single_read_fixture(2, "market-b", "BUY", false);
        let mut frozen = template.facts;
        frozen.source_trade_id = target.group_id.key().clone();
        frozen.semantic_revision = target.semantic_revision.as_str().to_owned();
        frozen.transaction_hash = "entry-b".to_owned();
        frozen.decision_inputs = serde_json::json!({"fixed_end":100,"pages":[evidence]});
        let original = DecisionContinuationV3::new(frozen, None, vec![page], None);
        let mutations = aggregates
            .iter()
            .map(|aggregate| LedgerMutation::from_activity(aggregate).unwrap())
            .collect::<Vec<_>>();
        let ledger = PositionLedger::new();
        let (_, expected) = ledger.simulate_all_or_none(&mutations).unwrap();
        for version in [4, 5] {
            let mut continuation = original.clone();
            let mut observations = BTreeMap::from([(2, observation.clone())]);
            if version == 5 {
                commit_read_fixture_v2(&mut continuation, &mut observations);
            } else {
                commit_read_fixture(&mut continuation, &mut observations);
            }
            continuation
                .reconstruct_complete_activity_read(&mut |receipt| {
                    let source = decision_source_receipt(&observations, receipt)?;
                    Ok::<_, QualificationError>(CompleteActivityPage {
                        payload: source.payload.clone(),
                        observed_at: source.observed_at.clone(),
                        received_at: source.received_at.clone(),
                        source_id: source.source_id.clone(),
                        schema_version: source.schema_version,
                        parser_version: source.parser_version,
                        content_type: source.content_type.clone(),
                    })
                })
                .unwrap();
            assert_eq!(
                verify_complete_second_action(&ledger, &continuation, &mutations, &expected)
                    .is_ok(),
                version == 5
            );
        }
    }

    /// PASS: a continuation that records Entry is insufficient evidence when the causal ledger
    /// makes the same BUY an Add.
    #[test]
    fn complete_second_replay_rejects_wrong_recorded_entry_classification() {
        let (continuation, mutation) = classification_fixture();
        let frozen = &continuation.facts;
        let mut ledger = PositionLedger::new();
        ledger.replace_wallet_snapshot(
            frozen.wallet,
            HashMap::from([(
                MarketOutcomeId::new(frozen.market_id.clone(), frozen.outcome_id),
                PositionState {
                    long_contracts: ShareAmount::from_whole(1).unwrap(),
                    short_contracts: ShareAmount::ZERO,
                },
            )]),
        );
        let (_, expected) = ledger
            .simulate_all_or_none(std::slice::from_ref(&mutation))
            .unwrap();

        assert!(matches!(
            verify_complete_second_action(&ledger, &continuation, &[mutation], &expected),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("classification differs")
        ));
    }

    /// PASS: the frozen configuration, probability, bankroll, all-in price, and risk snapshot
    /// reproduce the successful Winner-Follow outcome used by the golden stream.
    #[test]
    fn winner_follow_replay_accepts_golden_compatible_positive_outcome() {
        let (continuation, economic) = winner_follow_policy_fixture();
        let frozen = &continuation.facts;
        // A REST-polled observation IS its own complete-read bound (bucket_commit's producer).
        let observation = ObservationEvidence {
            source_receipt: test_receipt(20),
            complete_bound_receipt: test_receipt(20),
            observed_unix_ms: frozen.source_epoch * 1_000,
            provenance: "rest_poll".to_owned(),
        };
        let fill = CompletedFill {
            final_receipt: test_receipt(22),
            operation: crate::paper_recovery::PaperFillOperationIdentity {
                leader_wallet: frozen.wallet,
                source_trade_id: frozen.source_trade_id.clone(),
                observed_at_bucket: frozen.source_epoch,
            },
            market_id: frozen.market_id.0.0.clone(),
            outcome_id: frozen.outcome_id.0,
            side: frozen.side,
            condition_id: frozen.market_id.0.0.clone(),
            delay_ms: 0,
            observation,
            economic,
        };

        verify_winner_follow_fill_decision(&continuation, &fill, dec!(100)).unwrap();
    }

    /// PASS: a paper Entry whose receipt-backed financial loss blocks risk is sealed as a typed
    /// decline, and qualification accepts it only after reconstructing and re-executing the inputs.
    #[tokio::test]
    async fn winner_follow_replay_accepts_receipt_backed_decline() {
        let fixture = receipt_backed_decline_fixture().await;
        bind_final_receipts(
            std::slice::from_ref(&fixture.decision),
            &[],
            &fixture.observations,
            &fixture.start,
            &fixture.context(),
        )
        .await
        .unwrap();
    }

    /// PASS: evaluated inputs have no wrapper financial-prefix field, and changing the economic
    /// owner's prefix makes the decline insufficient even after recomputing its document hash.
    /// FAIL: an evaluated wrapper prefix deserializes, or the tampered economic core is certified.
    #[tokio::test]
    async fn winner_follow_replay_rejects_tampered_economic_financial_prefix() {
        let fixture = receipt_backed_decline_fixture().await;
        let decision = fixture.decision.clone();
        let mut body = decision.post_boundary.body;
        let decline = body.terminal.decline.as_mut().unwrap();
        let economic = match &mut decline.inputs {
            WinnerFollowDecisionInputs::Evaluated { economic } => Some(economic),
            WinnerFollowDecisionInputs::RiskInputsUnavailable { .. } => None,
        }
        .expect("receipt-backed fixture must contain evaluated inputs");
        economic.risk.financial_prefix = fixture.frames[0].receipt;
        let mut duplicate = serde_json::to_value(&decline.inputs).unwrap();
        duplicate.as_object_mut().unwrap().insert(
            "financial_prefix".to_owned(),
            serde_json::to_value(fixture.frames[2].receipt).unwrap(),
        );
        assert!(serde_json::from_value::<WinnerFollowDecisionInputs>(duplicate).is_err());
        let post_commit_inputs_json = serde_json::to_string(
            &crate::decision_replay::DecisionPostBoundaryEvidence::from_body_with_semantic(body, 1)
                .unwrap(),
        )
        .unwrap();
        let frozen_inputs_json = serde_json::to_string(&decision.continuation).unwrap();
        let recomputed = replay_decision_pending(&DecisionPendingRow {
            source_trade_id: decision.continuation.facts.source_trade_id.clone(),
            semantic_revision: decision.continuation.facts.semantic_revision.clone(),
            wallet: decision.continuation.facts.wallet,
            source_epoch: decision.continuation.facts.source_epoch,
            frozen_inputs_json,
            post_commit_inputs_json,
            state: DecisionPendingState::Terminal,
            terminal_disposition: Some("no_fill".to_owned()),
            updated_at_unix: 1_700_000_001,
        })
        .unwrap();

        assert!(matches!(
            bind_final_receipts(
                &[recomputed],
                &[],
                &fixture.observations,
                &fixture.start,
                &fixture.context(),
            )
            .await,
            Err(QualificationError::InsufficientEvidence(_))
        ));
    }

    /// PASS: a decline whose recorded risk decision differs from evaluating its recorded snapshot
    /// is insufficient even when its other receipt-backed inputs remain unchanged.
    #[tokio::test]
    async fn winner_follow_replay_rejects_mismatched_decline_risk_decision() {
        let fixture = receipt_backed_decline_fixture().await;
        let mut decision = fixture.decision.clone();
        let economic = decision
            .post_boundary
            .body
            .terminal
            .decline
            .as_mut()
            .and_then(|decline| match &mut decline.inputs {
                WinnerFollowDecisionInputs::Evaluated { economic, .. } => Some(economic),
                WinnerFollowDecisionInputs::RiskInputsUnavailable { .. } => None,
            })
            .expect("receipt-backed fixture must contain evaluated inputs");
        economic.risk.decision = RiskDecisionAudit::Approved;

        assert!(matches!(
            bind_final_receipts(
                &[decision],
                &[],
                &fixture.observations,
                &fixture.start,
                &fixture.context(),
            )
            .await,
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("risk decision differs from shared risk owner")
        ));
    }

    /// PASS: recomputing the terminal document hash after replacing `NoEdge` with another typed
    /// decline remains insufficient because qualification re-executes the shared decision.
    #[tokio::test]
    async fn winner_follow_replay_rejects_fabricated_snapshot_with_recomputed_hash() {
        let fixture = receipt_backed_decline_fixture().await;
        let decision = fixture.decision.clone();
        let mut row = DecisionPendingRow {
            source_trade_id: decision.continuation.facts.source_trade_id.clone(),
            semantic_revision: decision.continuation.facts.semantic_revision.clone(),
            wallet: decision.continuation.facts.wallet,
            source_epoch: decision.continuation.facts.source_epoch,
            frozen_inputs_json: serde_json::to_string(&decision.continuation).unwrap(),
            post_commit_inputs_json: String::new(),
            state: DecisionPendingState::Terminal,
            terminal_disposition: Some("no_fill".to_owned()),
            updated_at_unix: 1_700_000_001,
        };
        let mut body = decision.post_boundary.body;
        let decline = body.terminal.decline.as_mut().unwrap();
        decline.outcome = pe_strategy_winner_follow::WinnerFollowDeclineAudit::NoEdge;
        let economic = match &mut decline.inputs {
            WinnerFollowDecisionInputs::Evaluated { economic, .. } => Some(economic),
            WinnerFollowDecisionInputs::RiskInputsUnavailable { .. } => None,
        }
        .expect("receipt-backed fixture must contain evaluated inputs");
        economic.risk.snapshot.leader_exposure_bps = BasisPoints::ZERO;
        row.post_commit_inputs_json = serde_json::to_string(
            &crate::decision_replay::DecisionPostBoundaryEvidence::from_body_with_semantic(body, 1)
                .unwrap(),
        )
        .unwrap();
        let recomputed = replay_decision_pending(&row).unwrap();

        assert!(matches!(
            bind_final_receipts(
                &[recomputed],
                &[],
                &fixture.observations,
                &fixture.start,
                &fixture.context(),
            )
            .await,
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("risk snapshot differs from causal replay")
        ));
    }

    /// PASS: dropping the valid page that supplied an open-position price leaves that market with
    /// no consulted request and is insufficient evidence, even after recomputing the document hash.
    #[tokio::test]
    async fn winner_follow_replay_rejects_unavailable_inputs_when_reconstruction_succeeds() {
        let fixture = receipt_backed_decline_fixture().await;
        let decision = fixture.decision.clone();
        let mut row = DecisionPendingRow {
            source_trade_id: decision.continuation.facts.source_trade_id.clone(),
            semantic_revision: decision.continuation.facts.semantic_revision.clone(),
            wallet: decision.continuation.facts.wallet,
            source_epoch: decision.continuation.facts.source_epoch,
            frozen_inputs_json: serde_json::to_string(&decision.continuation).unwrap(),
            post_commit_inputs_json: String::new(),
            state: DecisionPendingState::Terminal,
            terminal_disposition: Some("no_fill".to_owned()),
            updated_at_unix: 1_800_000_011,
        };
        let mut body = decision.post_boundary.body;
        let decline = body.terminal.decline.as_mut().unwrap();
        let economic = match &decline.inputs {
            WinnerFollowDecisionInputs::Evaluated { economic } => Some(economic),
            WinnerFollowDecisionInputs::RiskInputsUnavailable { .. } => None,
        }
        .expect("receipt-backed fixture must contain evaluated inputs");
        let financial_prefix = economic.risk.financial_prefix;
        decline.outcome =
            pe_strategy_winner_follow::WinnerFollowDeclineAudit::RiskInputsUnavailable;
        decline.inputs = WinnerFollowDecisionInputs::RiskInputsUnavailable {
            cause: RiskInputsUnavailable::PriceMissing,
            evidence: WinnerFollowRiskInputEvidence {
                financial_prefix: Some(financial_prefix),
                price_receipts: Vec::new(),
                evaluated_at_unix_ms: economic.risk.evaluated_at_unix_ms,
                proposed_debit: economic.balance.worst_case_debit,
                per_trade_cap_bps: economic.risk.snapshot.per_trade_cap_bps,
            },
        };
        row.post_commit_inputs_json = serde_json::to_string(
            &crate::decision_replay::DecisionPostBoundaryEvidence::from_body_with_semantic(body, 1)
                .unwrap(),
        )
        .unwrap();
        let recomputed = replay_decision_pending(&row).unwrap();

        assert!(matches!(
            bind_final_receipts(
                &[recomputed],
                &[],
                &fixture.observations,
                &fixture.start,
                &fixture.context(),
            )
            .await,
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("no consulted page for an open position")
        ));
    }

    /// PASS: after a restart, an earlier fresh price is not inferred into the empty cache; the
    /// current request-bound transport failure proves the runtime's PriceMissing decline.
    #[tokio::test]
    async fn winner_follow_replay_accepts_post_restart_failed_price_attempt() {
        const OPEN_CONDITION: &str =
            "0x5c27acaae6b9528e6121c226f0c7e253073c0ecdee87eed1bca5b2fe4028e6ef";
        const EVALUATED_MS: i64 = 1_800_000_010_000;
        let mut fixture = receipt_backed_decline_fixture().await;
        let failed_receipt = test_receipt(1009);
        let request_url = format!(
            "https://offline.invalid/markets?condition_ids={OPEN_CONDITION}&limit={GAMMA_BATCH_LIMIT_PARAM}"
        );
        fixture.source.insert(
            failed_receipt.sequence.0,
            source_observation(
                failed_receipt.sequence.0,
                EVALUATED_MS,
                GAMMA_MARKETS_SOURCE_ID,
                GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION,
                GAMMA_PRICE_ATTEMPT_PARSER_VERSION,
                &gamma_price_failure_record(&request_url, "transport unavailable"),
            ),
        );
        let decision = fixture.decision.clone();
        let mut row = DecisionPendingRow {
            source_trade_id: decision.continuation.facts.source_trade_id.clone(),
            semantic_revision: decision.continuation.facts.semantic_revision.clone(),
            wallet: decision.continuation.facts.wallet,
            source_epoch: decision.continuation.facts.source_epoch,
            frozen_inputs_json: serde_json::to_string(&decision.continuation).unwrap(),
            post_commit_inputs_json: String::new(),
            state: DecisionPendingState::Terminal,
            terminal_disposition: Some("no_fill".to_owned()),
            updated_at_unix: 1_800_000_011,
        };
        let mut body = decision.post_boundary.body;
        let decline = body.terminal.decline.as_mut().unwrap();
        let economic = match &decline.inputs {
            WinnerFollowDecisionInputs::Evaluated { economic } => Some(economic),
            WinnerFollowDecisionInputs::RiskInputsUnavailable { .. } => None,
        }
        .expect("receipt-backed fixture must contain evaluated inputs");
        let financial_prefix = economic.risk.financial_prefix;
        decline.outcome =
            pe_strategy_winner_follow::WinnerFollowDeclineAudit::RiskInputsUnavailable;
        decline.inputs = WinnerFollowDecisionInputs::RiskInputsUnavailable {
            cause: RiskInputsUnavailable::PriceMissing,
            evidence: WinnerFollowRiskInputEvidence {
                financial_prefix: Some(financial_prefix),
                price_receipts: vec![failed_receipt],
                evaluated_at_unix_ms: economic.risk.evaluated_at_unix_ms,
                proposed_debit: economic.balance.worst_case_debit,
                per_trade_cap_bps: economic.risk.snapshot.per_trade_cap_bps,
            },
        };
        row.post_commit_inputs_json = serde_json::to_string(
            &crate::decision_replay::DecisionPostBoundaryEvidence::from_body_with_semantic(body, 1)
                .unwrap(),
        )
        .unwrap();
        let replayed = replay_decision_pending(&row).unwrap();

        bind_final_receipts(
            &[replayed],
            &[],
            &fixture.observations,
            &fixture.start,
            &fixture.context(),
        )
        .await
        .unwrap();
    }

    /// PASS: a malformed strict price records its request-bound Gamma receipt and replays as the
    /// same typed PriceMissing decline.
    #[tokio::test]
    async fn winner_follow_replay_accepts_receipt_backed_missing_price_decline() {
        const OPEN_CONDITION: &str =
            "0x5c27acaae6b9528e6121c226f0c7e253073c0ecdee87eed1bca5b2fe4028e6ef";
        let mut fixture = receipt_backed_decline_fixture().await;
        let raw = serde_json::to_vec(&serde_json::json!([{
            "conditionId": OPEN_CONDITION,
            "active": true,
            "closed": false,
            "outcomePrices": "[\"1.1\",\"-0.1\"]"
        }]))
        .unwrap();
        fixture.source.get_mut(&1007).unwrap().payload = gamma_price_page_record(
            &format!(
                "https://offline.invalid/markets?condition_ids={OPEN_CONDITION}&limit={GAMMA_BATCH_LIMIT_PARAM}"
            ),
            1_800_000_007_000,
            &raw,
            true,
        );
        let decision = fixture.decision.clone();
        let mut row = DecisionPendingRow {
            source_trade_id: decision.continuation.facts.source_trade_id.clone(),
            semantic_revision: decision.continuation.facts.semantic_revision.clone(),
            wallet: decision.continuation.facts.wallet,
            source_epoch: decision.continuation.facts.source_epoch,
            frozen_inputs_json: serde_json::to_string(&decision.continuation).unwrap(),
            post_commit_inputs_json: String::new(),
            state: DecisionPendingState::Terminal,
            terminal_disposition: Some("no_fill".to_owned()),
            updated_at_unix: 1_800_000_011,
        };
        let mut body = decision.post_boundary.body;
        let decline = body.terminal.decline.as_mut().unwrap();
        let economic = match &decline.inputs {
            WinnerFollowDecisionInputs::Evaluated { economic } => Some(economic),
            WinnerFollowDecisionInputs::RiskInputsUnavailable { .. } => None,
        }
        .expect("receipt-backed fixture must contain evaluated inputs");
        let financial_prefix = economic.risk.financial_prefix;
        let price_receipt = economic.risk.price_receipts[0];
        decline.outcome =
            pe_strategy_winner_follow::WinnerFollowDeclineAudit::RiskInputsUnavailable;
        decline.inputs = WinnerFollowDecisionInputs::RiskInputsUnavailable {
            cause: RiskInputsUnavailable::PriceMissing,
            evidence: WinnerFollowRiskInputEvidence {
                financial_prefix: Some(financial_prefix),
                price_receipts: vec![price_receipt],
                evaluated_at_unix_ms: economic.risk.evaluated_at_unix_ms,
                proposed_debit: economic.balance.worst_case_debit,
                per_trade_cap_bps: economic.risk.snapshot.per_trade_cap_bps,
            },
        };
        row.post_commit_inputs_json = serde_json::to_string(
            &crate::decision_replay::DecisionPostBoundaryEvidence::from_body_with_semantic(body, 1)
                .unwrap(),
        )
        .unwrap();
        let replayed = replay_decision_pending(&row).unwrap();

        bind_final_receipts(
            &[replayed],
            &[],
            &fixture.observations,
            &fixture.start,
            &fixture.context(),
        )
        .await
        .unwrap();
    }

    fn test_economic(
        condition: &str,
        source_receipt: AppendReceipt,
        complete_bound_receipt: AppendReceipt,
    ) -> EconomicPrepared {
        let price = Price::new(dec!(0.5)).unwrap();
        let shares = ShareAmount::from_whole(2).unwrap();
        let principal = CollateralAmount::from_decimal_exact(dec!(1)).unwrap();
        EconomicPrepared {
            version: ECONOMIC_PREPARED_VERSION,
            market: MarketSelection {
                condition_id: PolymarketConditionId(condition.to_owned()),
                outcome_index: 0,
                token_id: PolymarketTokenId(format!("{condition}-token")),
                side: Side::Buy,
                market_id: condition.to_owned(),
            },
            admission: LiveAdmissionArtifactAudit {
                market: LiveMarketEvidenceAudit {
                    condition_id: PolymarketConditionId(condition.to_owned()),
                    ordered_outcome_token_ids: [
                        PolymarketTokenId(format!("{condition}-token")),
                        PolymarketTokenId(format!("{condition}-other")),
                    ],
                    neg_risk: false,
                    minimum_tick_size: Price::new(dec!(0.01)).unwrap(),
                    minimum_order_size: shares,
                    observed_at_unix: 1,
                    schema_version: 1,
                    parser_version: 1,
                    freshness_window_secs: 60,
                },
                settlement: VenueSettlementRecord {
                    schema_version: VENUE_SETTLEMENT_SCHEMA_VERSION,
                    condition_id: PolymarketConditionId(condition.to_owned()),
                    status: VenueResolutionStatus::Unresolved,
                    raw_evidence_hash: "settlement".to_owned(),
                    source_timestamp_unix: Some(1),
                    observed_at_unix: 1,
                    parser_version: 1,
                    freshness_window_secs: 60,
                },
                fee_schedule: CompactFeeSchedule::Zero,
                scheduled_end_unix: Some(100),
                receipts: AdmissionReceipts {
                    gamma: test_receipt(1_001),
                    clob_long: test_receipt(1_002),
                    clob_compact: test_receipt(1_003),
                },
            },
            ladder: LadderPlanAudit {
                used_asks: vec![LadderAskAudit { price, shares }],
                best_ask: price,
                limit_price: price,
                minimum_shares: shares,
                principal,
            },
            book_receipt: test_receipt(1_004),
            observation: Some(ObservationEvidence {
                source_receipt,
                complete_bound_receipt,
                observed_unix_ms: 1_000,
                provenance: "activity_ws".to_owned(),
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
                financial_prefix: test_receipt(1),
                snapshot: RiskSnapshot {
                    leader_exposure_bps: BasisPoints::ZERO,
                    market_exposure_bps: BasisPoints::ZERO,
                    family_exposure_bps: BasisPoints::ZERO,
                    total_copy_exposure_bps: BasisPoints::ZERO,
                    intraday_pnl_bps: BasisPoints::ZERO,
                    rolling_7d_pnl_bps: BasisPoints::ZERO,
                    absolute_pnl_bps: BasisPoints::ZERO,
                    copy_latency_kill_switch_active: false,
                    proposed_trade_bps: BasisPoints(10),
                    per_trade_cap_bps: 25,
                    drawdown_policy: pe_risk_engine::DrawdownPolicy::Stops,
                    concentration_caps: None,
                },
                decision: RiskDecisionAudit::Approved,
                price_receipts: Vec::new(),
                evaluated_at_unix_ms: 1_000,
            },
            balance: BalanceAudit {
                cash_before: CollateralAmount::from_decimal_exact(dec!(100)).unwrap(),
                worst_case_debit: principal,
                price_impact_cap_bps: 100,
                chase_ceiling: price,
                band_floor: Price::ZERO,
                band_ceiling_exclusive: Price::ONE,
            },
            applied_configuration_hash: "config".to_owned(),
        }
    }

    #[derive(Clone, Copy)]
    enum PaperWrapperCase {
        Valid,
        MissingAdmission,
        DuplicateAdmission,
        RelabeledAdmission,
        RefusedAdmission,
        TamperedEconomic,
        PreStartAdmission,
        PreStartBaseline,
    }

    fn boundary_baseline(
        account_id: &AccountId,
        binding: &pe_execution_core::CredentialBindingIdentity,
        account_state: &LiveAccountStateAudit,
        cutoff_unix: i64,
    ) -> LiveJournalPayload {
        let account_binding = pe_execution_core::live_journal::LiveAccountBindingAudit::new(
            account_id.clone(),
            binding.clone(),
            WalletAddress([1; 20]),
            "11".repeat(32),
        );
        LiveJournalPayload::AccountPortfolioMarked(Box::new(
            pe_execution_core::AccountPortfolioMarkedAudit {
                kind: pe_execution_core::MarkKind::Baseline,
                cutoff_unix,
                account_binding: account_binding.clone(),
                account_state: account_state.clone(),
                venue_positions: Vec::new(),
                venue_position_evidence:
                    pe_execution_core::live_journal::LivePositionEvidenceAudit {
                        requested_wallet: account_binding.custody_wallet,
                        pages: Vec::new(),
                    },
                marked_positions: Vec::new(),
                prices: Vec::new(),
                equity: account_state.collateral_balance,
            },
        ))
    }

    fn authenticated_boundary_state(
        account_id: &AccountId,
        binding: &pe_execution_core::CredentialBindingIdentity,
        observed_at: OffsetDateTime,
    ) -> LiveAccountStateAudit {
        let account_binding = pe_execution_core::live_journal::LiveAccountBindingAudit::new(
            account_id.clone(),
            binding.clone(),
            WalletAddress([1; 20]),
            "11".repeat(32),
        );
        let spender = CanaryV2Client::standard_spender().unwrap();
        let collateral = CollateralAmount::from_atomic(10_000_000);
        let response = |endpoint_kind: &str,
                        path: &str,
                        ordered_query: Vec<(String, String)>,
                        body: Vec<u8>| {
            RawHttpAttempt::Response(RawHttpResponse {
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
                adapter_version: SDK_VERSION.to_owned(),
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
                    "balance": collateral.atomic().to_string(),
                    "allowances": { spender.clone(): collateral.atomic().to_string() },
                }))
                .unwrap(),
            ),
        ];
        let request_descriptor_hashes = evidence
            .iter()
            .map(|attempt| {
                pe_execution_core::live_journal::request_descriptor_hash(
                    &account_binding.request_descriptor_for_attempt(attempt),
                )
                .unwrap()
            })
            .collect();
        LiveAccountStateAudit {
            observed_at,
            closed_only: false,
            geoblocked: false,
            selected_spender: spender,
            collateral_balance: collateral,
            allowance: collateral,
            reconciled_free_collateral: collateral,
            schema_version: 1,
            parser_version: 1,
            evidence_hashes: pe_execution_core::http_attempt_hashes(&evidence).unwrap(),
            evidence,
            request_descriptor_hashes,
        }
    }

    fn append_empty_position_sources(
        writer: &mut Writer,
        binding: &pe_execution_core::live_journal::LiveAccountBindingAudit,
        observed_at: OffsetDateTime,
    ) -> LivePositionEvidenceAudit {
        let pages = [false, true]
            .into_iter()
            .map(|redeemable| {
                let ordered_query = vec![
                    ("user".to_owned(), binding.custody_wallet.clone()),
                    ("sizeThreshold".to_owned(), "0".to_owned()),
                    ("includeArchived".to_owned(), "true".to_owned()),
                    ("limit".to_owned(), "500".to_owned()),
                    ("sortBy".to_owned(), "TOKENS".to_owned()),
                    ("sortDirection".to_owned(), "ASC".to_owned()),
                    ("redeemable".to_owned(), redeemable.to_string()),
                    ("offset".to_owned(), "0".to_owned()),
                ];
                let request_identity = format!(
                    "/positions?user={}&sizeThreshold=0&includeArchived=true&limit=500&sortBy=TOKENS&sortDirection=ASC&redeemable={redeemable}&offset=0",
                    binding.custody_wallet
                );
                let request = binding.request_descriptor(
                    "GET",
                    "/positions",
                    format!("redeemable={redeemable}"),
                    0,
                    ordered_query,
                );
                let payload = serde_json::to_vec(&serde_json::json!({
                    "request": request,
                    "body": b"[]".to_vec(),
                }))
                .unwrap();
                let receipt = writer
                    .append_synced(EnvelopeIn {
                        source_id: SourceId("polymarket.data.complete-positions".to_owned()),
                        schema_version: 2,
                        parser_version: 1,
                        observed_at: SourceTimestamp(observed_at),
                        received_at: ReceivedAt(observed_at),
                        content_type: ContentType::Json,
                        payload,
                    })
                    .unwrap();
                LivePositionPageAudit {
                    request_identity,
                    receipt,
                }
            })
            .collect();
        LivePositionEvidenceAudit {
            requested_wallet: binding.custody_wallet.clone(),
            pages,
        }
    }

    fn verify_paper_wrapper_case(
        case: PaperWrapperCase,
    ) -> Result<VerifiedLiveEvidence, QualificationError> {
        verify_paper_wrapper_case_with_wires(case, false, false)
    }

    fn verify_paper_wrapper_case_with_wires(
        case: PaperWrapperCase,
        paper_wire_two: bool,
        live_wire_two: bool,
    ) -> Result<VerifiedLiveEvidence, QualificationError> {
        let temp = tempfile::tempdir().unwrap();
        let (start, paper_frames) =
            write_paper_wrapper_case(temp.path(), case, paper_wire_two, live_wire_two);
        replay_paper_wrapper_case(temp.path(), &start, &paper_frames)
    }

    fn write_paper_wrapper_case(
        root: &Path,
        case: PaperWrapperCase,
        paper_wire_two: bool,
        live_wire_two: bool,
    ) -> (QualificationStarted, Vec<Arc<ScannedPaperFrame>>) {
        let live_path = root.join("live.log");
        let source_path = root.join("source.log");
        let journal = LiveJournal::open(&live_path).unwrap();
        drop(Writer::open(&source_path).unwrap());
        let mut start = started("hot");

        let account_id = AccountId::new("paper-account").unwrap();
        let operation = crate::paper_recovery::PaperFillOperationIdentity {
            leader_wallet: start.membership[0],
            source_trade_id: SourceTradeId("g2:paper-wrapper".to_owned()),
            observed_at_bucket: 1,
        };
        let mut economic = test_economic("paper-condition", test_receipt(31), test_receipt(32));
        if matches!(case, PaperWrapperCase::TamperedEconomic) {
            economic.admission.market.schema_version = 0;
        }
        let dispatch_id = pe_strategy_winner_follow::evaluate::build_idempotency_key_parts(
            &TraderId(operation.leader_wallet).to_string(),
            &operation.source_trade_id.0,
            &economic.market.market_id,
            u16::from(economic.market.outcome_index),
            economic.market.side,
            operation.observed_at_bucket,
        );
        let identity = LiveOrderIdentity {
            dispatch_id: dispatch_id.clone(),
            idempotency_key: LiveOrderIdentity::idempotency_key_for(&dispatch_id, &account_id),
            quote_id: "paper-quote".to_owned(),
            config_hash: economic.applied_configuration_hash.clone(),
            decision_hash: "paper-decision".to_owned(),
            evidence_hashes: vec!["paper-evidence".to_owned()],
            fill_projection: Some(Box::new(LiveFillProjectionIdentity {
                leader_wallet: operation.leader_wallet.to_string(),
                source_trade_id: Some(operation.source_trade_id.0.clone()),
                market_id: economic.market.market_id.clone(),
                outcome_id: i64::from(u16::from(economic.market.outcome_index)),
                side: "buy".to_owned(),
            })),
            schema_version: 1,
            parser_version: 1,
        };
        let binding = pe_execution_core::CredentialBindingIdentity {
            version: 1,
            key_id: "paper-key".to_owned(),
        };
        let observed_at = OffsetDateTime::from_unix_timestamp(1).unwrap();
        let account_state = LiveAccountStateAudit {
            observed_at,
            closed_only: false,
            geoblocked: false,
            selected_spender: "paper-spender".to_owned(),
            collateral_balance: economic.balance.cash_before,
            allowance: economic.balance.cash_before,
            reconciled_free_collateral: economic.balance.cash_before,
            schema_version: 1,
            parser_version: 1,
            evidence: Vec::new(),
            request_descriptor_hashes: Vec::new(),
            evidence_hashes: Vec::new(),
        };
        let mut wrapper = LiveOrderPreparedAudit {
            identity: identity.clone(),
            frozen_binding: binding.clone(),
            economic: economic.clone(),
            account_state: account_state.clone(),
            prepared: PreparedPolymarketBuy {
                condition_id: economic.market.condition_id.clone(),
                outcome_id: OutcomeId(u16::from(economic.market.outcome_index)),
                token_id: economic.market.token_id.clone(),
                maker: "paper-maker".to_owned(),
                signer: "paper-signer".to_owned(),
                funder: "paper-funder".to_owned(),
                verifying_contract: "paper-spender".to_owned(),
                spender: "paper-spender".to_owned(),
                exchange_domain_version: 2,
                neg_risk: economic.admission.market.neg_risk,
                side: "BUY".to_owned(),
                salt: "1".to_owned(),
                timestamp_ms: 1_000,
                expiration: "0".to_owned(),
                maker_collateral: economic.balance.worst_case_debit,
                taker_shares: economic.sizing.expected_shares,
                limit_price: economic.ladder.limit_price,
                minimum_tick_size: economic.admission.market.minimum_tick_size,
                signature_type: 3,
                order_type: "FOK".to_owned(),
                post_only: false,
                defer_exec: false,
                metadata: "paper-metadata".to_owned(),
                builder: "paper-builder".to_owned(),
                order_hash: "paper-order-hash".to_owned(),
                post_body_hash: "paper-post-body-hash".to_owned(),
                sdk_version: "paper-sdk".to_owned(),
                sdk_archive_sha256: "paper-sdk-sha".to_owned(),
                metadata_hashes: identity.evidence_hashes.clone(),
                worst_case_debit: economic.balance.worst_case_debit,
            },
        };
        let mut admission = LiveAdmissionEvaluationAudit {
            identity,
            frozen_binding: binding.clone(),
            current_binding: binding.clone(),
            requested_mode: LiveControlMode::LiveTiny,
            effective_mode: LiveControlMode::LiveTiny,
            economic: economic.clone(),
            account_state: Some(account_state.clone()),
            account_read_failure_evidence: Vec::new(),
            account_read_failure_request_descriptor_hashes: Vec::new(),
            account_read_failure_evidence_hashes: Vec::new(),
            verdict: LiveAdmissionVerdict::Approved,
        };
        if paper_wire_two {
            economic.version = pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION;
            economic.balance.chase_ceiling = Price::ONE;
            wrapper.economic.balance.chase_ceiling = Price::ONE;
            admission.economic.balance.chase_ceiling = Price::ONE;
        }
        if live_wire_two {
            wrapper.economic.version = pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION;
            admission.economic.version =
                pe_execution_core::economic::PAPER_ECONOMIC_PREPARED_VERSION;
        }
        if matches!(case, PaperWrapperCase::RelabeledAdmission) {
            admission.identity.dispatch_id = "relabeled-dispatch".to_owned();
        }
        if matches!(case, PaperWrapperCase::RefusedAdmission) {
            admission.verdict = LiveAdmissionVerdict::Refused(
                pe_execution_core::LiveAdmissionRefusal::ModeNotArmed,
            );
        }
        if matches!(case, PaperWrapperCase::PreStartAdmission) {
            journal
                .append(
                    account_id.clone(),
                    observed_at,
                    LiveJournalPayload::AdmissionEvaluated(Box::new(admission.clone())),
                )
                .unwrap();
        }
        if matches!(case, PaperWrapperCase::PreStartBaseline) {
            journal
                .append(
                    account_id.clone(),
                    observed_at,
                    boundary_baseline(&account_id, &binding, &account_state, 1),
                )
                .unwrap();
        }
        start.live_prefix = TailBinding::from(&LiveJournal::verified_tail(&live_path).unwrap());
        if !matches!(
            case,
            PaperWrapperCase::MissingAdmission | PaperWrapperCase::PreStartAdmission
        ) {
            journal
                .append(
                    account_id.clone(),
                    observed_at,
                    LiveJournalPayload::AdmissionEvaluated(Box::new(admission.clone())),
                )
                .unwrap();
        }
        if matches!(case, PaperWrapperCase::DuplicateAdmission) {
            journal
                .append(
                    account_id.clone(),
                    observed_at,
                    LiveJournalPayload::AdmissionEvaluated(Box::new(admission)),
                )
                .unwrap();
        }
        journal
            .append(
                account_id,
                OffsetDateTime::from_unix_timestamp(2).unwrap(),
                LiveJournalPayload::OrderPrepared(std::sync::Arc::new(wrapper)),
            )
            .unwrap();
        drop(journal);
        let paper_frames = vec![test_frame(
            40,
            1,
            PaperLogRecord::FinancialPrepared {
                expected_authority: crate::paper_recovery::ExpectedAuthority {
                    qualification_start_receipt: test_receipt(30),
                    prior_completed_prepared_sequence: None,
                },
                payload: FinancialPayload::Fill {
                    operation,
                    economic,
                },
            },
        )];

        (start, paper_frames)
    }

    fn replay_paper_wrapper_case(
        root: &Path,
        start: &QualificationStarted,
        paper_frames: &[Arc<ScannedPaperFrame>],
    ) -> Result<VerifiedLiveEvidence, QualificationError> {
        let live_path = root.join("live.log");
        let source_path = root.join("source.log");
        let source_prefix = TailBinding::from(&Scanner::verify(&source_path).unwrap());
        let live_prefix = TailBinding::from(&LiveJournal::verified_tail(&live_path).unwrap());
        verify_live_wrappers(
            &live_path,
            &source_path,
            &source_prefix,
            &live_prefix,
            start,
            paper_frames,
        )
    }

    /// PASS: a paper-mode AdmissionEvaluated and Prepared pair with no Baseline qualifies through
    /// the shared admission classifier.
    #[test]
    fn qualification_accepts_paper_wrapper_without_baseline() {
        let verified = verify_paper_wrapper_case(PaperWrapperCase::Valid).unwrap();
        assert_eq!(verified.wrapper_facts.len(), 1);
        let retained_pre_start_baseline =
            verify_paper_wrapper_case(PaperWrapperCase::PreStartBaseline).unwrap();
        assert_eq!(retained_pre_start_baseline.wrapper_facts.len(), 1);
    }

    fn paper_wrapper_records(frames: &[Arc<ScannedPaperFrame>]) -> Vec<&PaperLogRecord> {
        frames
            .iter()
            .map(|frame| {
                let PaperLogFrame::Record(record) = &frame.frame else {
                    unreachable!()
                };
                record
            })
            .collect()
    }

    fn append_paper_wrapper_final(frames: &mut Vec<Arc<ScannedPaperFrame>>) {
        let [
            PaperLogRecord::FinancialPrepared {
                payload: FinancialPayload::Fill { economic, .. },
                ..
            },
        ] = paper_wrapper_records(frames).as_slice()
        else {
            unreachable!()
        };
        frames.push(test_frame(
            41,
            2,
            PaperLogRecord::FinancialFinal {
                prepared_receipt: frames[0].receipt,
                result: FinancialResult::Fill {
                    canonical: crate::paper_recovery::CanonicalFillResult {
                        outcome: "applied".to_owned(),
                        bankroll: dec!(100)
                            - economic.sizing.principal.to_decimal()
                            - economic.fee.expected_fee.to_decimal(),
                        applied_prepared_seq: frames[0].receipt.sequence,
                        quantity: economic.sizing.expected_shares,
                        principal: economic.sizing.principal,
                        fee: economic.fee.expected_fee,
                        fill_price: economic.sizing.expected_vwap,
                    },
                },
            },
        ));
    }

    fn paper_wrapper_snapshot(
        verified: &VerifiedLiveEvidence,
        frames: &[Arc<ScannedPaperFrame>],
    ) -> Vec<u8> {
        let [
            PaperLogRecord::FinancialPrepared { payload, .. },
            PaperLogRecord::FinancialFinal {
                prepared_receipt,
                result,
            },
        ] = paper_wrapper_records(frames).as_slice()
        else {
            unreachable!()
        };
        assert_eq!(*prepared_receipt, frames[0].receipt);
        let ledger = financial_state_at_prefix(
            dec!(100),
            &[CompletedFinancialFact {
                prepared_receipt: *prepared_receipt,
                final_receipt: frames[1].receipt,
                payload: payload.clone(),
                result: result.clone(),
            }],
            frames[1].receipt,
        )
        .unwrap();
        let positions = ledger
            .positions
            .iter()
            .map(|position| {
                (
                    &position.condition_id,
                    &position.market_id,
                    position.outcome_index,
                    position.shares_atomic,
                )
            })
            .collect::<Vec<_>>();
        let fills = ledger
            .fills
            .iter()
            .map(|fill| {
                (
                    &fill.idempotency_key,
                    &fill.market_id,
                    fill.outcome_id,
                    fill.side,
                    fill.quantity,
                    fill.fill_price,
                    fill.principal,
                    fill.fee,
                    fill.event_seq,
                    fill.prepared_seq,
                    fill.source_receipt_seq,
                )
            })
            .collect::<Vec<_>>();
        serde_json::to_vec(&(
            &verified.prefix_hash,
            &verified.journal_hash,
            &verified.wrapper_facts,
            ledger.cash,
            positions,
            fills,
            ledger.last_completed,
        ))
        .unwrap()
    }

    #[test]
    fn paper_admission_replay_bytes() {
        // Captured from origin/main at 5331a5d4e2d5f743c732d37dec1473c50e54510b.
        for (wire_two, paper, live, source, replay) in [
            (
                false,
                include_bytes!("../tests/fixtures/paper_admission/legacy.paper.json").as_slice(),
                include_bytes!("../tests/fixtures/paper_admission/legacy.live.bin").as_slice(),
                include_bytes!("../tests/fixtures/paper_admission/legacy.source.bin").as_slice(),
                include_bytes!("../tests/fixtures/paper_admission/legacy.replay.json").as_slice(),
            ),
            (
                true,
                include_bytes!("../tests/fixtures/paper_admission/current.paper.json").as_slice(),
                include_bytes!("../tests/fixtures/paper_admission/current.live.bin").as_slice(),
                include_bytes!("../tests/fixtures/paper_admission/current.source.bin").as_slice(),
                include_bytes!("../tests/fixtures/paper_admission/current.replay.json").as_slice(),
            ),
        ] {
            let written = tempfile::tempdir().unwrap();
            let (start, mut frames) = write_paper_wrapper_case(
                written.path(),
                PaperWrapperCase::Valid,
                wire_two,
                wire_two,
            );
            append_paper_wrapper_final(&mut frames);
            assert_eq!(
                serde_json::to_vec(&paper_wrapper_records(&frames)).unwrap(),
                paper
            );
            assert_eq!(
                std::fs::read(written.path().join("live.log")).unwrap(),
                live
            );
            assert_eq!(
                std::fs::read(written.path().join("source.log")).unwrap(),
                source
            );

            let retained = tempfile::tempdir().unwrap();
            std::fs::write(retained.path().join("live.log"), live).unwrap();
            std::fs::write(retained.path().join("source.log"), source).unwrap();
            let records: Vec<PaperLogRecord> = serde_json::from_slice(paper).unwrap();
            let frames = records
                .into_iter()
                .zip([(40, 1), (41, 2)])
                .map(|(record, (seq, unix))| test_frame(seq, unix, record))
                .collect::<Vec<_>>();
            let verified = replay_paper_wrapper_case(retained.path(), &start, &frames).unwrap();
            assert_eq!(paper_wrapper_snapshot(&verified, &frames), replay);
        }
    }

    #[test]
    fn qualification_compares_both_live_wires_against_paper_wire_two() {
        let historical =
            verify_paper_wrapper_case_with_wires(PaperWrapperCase::Valid, true, false).unwrap();
        let current =
            verify_paper_wrapper_case_with_wires(PaperWrapperCase::Valid, true, true).unwrap();
        assert_eq!(historical.wrapper_facts.len(), 1);
        assert_eq!(current.wrapper_facts.len(), 1);
        assert_ne!(
            historical.wrapper_facts[0].economic_core_hash,
            current.wrapper_facts[0].economic_core_hash
        );
        assert_ne!(
            current.wrapper_facts[0].paper_wrapper_hash,
            current.wrapper_facts[0].live_wrapper_hash
        );
    }

    /// PASS: a retained pre-Start Baseline is excluded while a later post-Start Baseline remains
    /// available as the sole ordinary-account era boundary.
    #[test]
    fn qualification_live_slice_retains_only_post_start_baseline() {
        let temp = tempfile::tempdir().unwrap();
        let live_path = temp.path().join("live.log");
        let journal = LiveJournal::open(&live_path).unwrap();
        let account_id = AccountId::new("baseline-boundary").unwrap();
        let binding = pe_execution_core::CredentialBindingIdentity {
            version: 1,
            key_id: "key".to_owned(),
        };
        let account_state = authenticated_boundary_state(
            &account_id,
            &binding,
            OffsetDateTime::from_unix_timestamp(1).unwrap(),
        );
        let account_binding = pe_execution_core::live_journal::LiveAccountBindingAudit::new(
            account_id.clone(),
            binding.clone(),
            WalletAddress([1; 20]),
            "11".repeat(32),
        );
        let source_path = temp.path().join("source.log");
        let mut source_writer = Writer::open(&source_path).unwrap();
        let position_evidence = append_empty_position_sources(
            &mut source_writer,
            &account_binding,
            OffsetDateTime::from_unix_timestamp(1).unwrap(),
        );
        journal
            .append(
                account_id.clone(),
                OffsetDateTime::from_unix_timestamp(1).unwrap(),
                boundary_baseline(&account_id, &binding, &account_state, 1),
            )
            .unwrap();
        let start_prefix = TailBinding::from(&LiveJournal::verified_tail(&live_path).unwrap());
        let mut post_start_baseline = boundary_baseline(
            &AccountId::new("baseline-boundary").unwrap(),
            &binding,
            &account_state,
            2,
        );
        let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut post_start_baseline else {
            unreachable!();
        };
        mark.venue_position_evidence = position_evidence;
        journal
            .append(
                account_id,
                OffsetDateTime::from_unix_timestamp(2).unwrap(),
                post_start_baseline,
            )
            .unwrap();
        drop(journal);
        drop(source_writer);
        let sealed_prefix = TailBinding::from(&LiveJournal::verified_tail(&live_path).unwrap());

        let events = replay_live_prefix(&live_path, &start_prefix, &sealed_prefix).unwrap();
        assert_eq!(events.len(), 1);
        let LiveJournalPayload::AccountPortfolioMarked(mark) = &events[0].payload else {
            unreachable!();
        };
        assert_eq!(mark.kind, pe_execution_core::MarkKind::Baseline);
        assert_eq!(mark.cutoff_unix, 2);

        let source_prefix = TailBinding::from(&Scanner::verify(&source_path).unwrap());
        let mut start = started("hot");
        start.live_prefix = start_prefix;
        let verified = verify_live_wrappers(
            &live_path,
            &source_path,
            &source_prefix,
            &sealed_prefix,
            &start,
            &[],
        )
        .unwrap();
        assert!(verified.wrapper_facts.is_empty());
    }

    /// PASS: missing, duplicate, relabeled, refused, and economically tampered paper admissions
    /// each fail qualification as insufficient evidence.
    #[test]
    fn qualification_rejects_invalid_paper_wrapper_admissions() {
        let cases = [
            (PaperWrapperCase::MissingAdmission, "no AdmissionEvaluated"),
            (
                PaperWrapperCase::DuplicateAdmission,
                "multiple AdmissionEvaluated",
            ),
            (PaperWrapperCase::RelabeledAdmission, "identity differs"),
            (PaperWrapperCase::PreStartAdmission, "no AdmissionEvaluated"),
            (
                PaperWrapperCase::RefusedAdmission,
                "verdict is not Approved",
            ),
            (
                PaperWrapperCase::TamperedEconomic,
                "pre-account admission replay did not require account state",
            ),
        ];
        for (case, expected_reason) in cases {
            let error = verify_paper_wrapper_case(case).err().unwrap();
            assert!(matches!(
                error,
                QualificationError::InsufficientEvidence(reason)
                    if reason.contains(expected_reason)
            ));
        }
    }

    #[test]
    fn quiet_days_are_samples_and_initial_partial_day_is_excluded() {
        let marks = vec![
            QualificationMarkReport {
                cutoff_unix: 86_400,
                cash: dec!(100),
                equity: dec!(100),
            },
            QualificationMarkReport {
                cutoff_unix: 172_800,
                cash: dec!(100),
                equity: dec!(100),
            },
            QualificationMarkReport {
                cutoff_unix: 259_200,
                cash: dec!(101),
                equity: dec!(101),
            },
        ];
        let samples = complete_day_growth(&marks).unwrap();
        assert_eq!(samples.len(), 2);
        assert_eq!(samples[0], Decimal::ZERO);
        assert!(samples[1] > Decimal::ZERO);
    }

    #[test]
    fn missing_daily_boundary_is_insufficient() {
        let marks = vec![
            QualificationMarkReport {
                cutoff_unix: 86_400,
                cash: dec!(100),
                equity: dec!(100),
            },
            QualificationMarkReport {
                cutoff_unix: 259_200,
                cash: dec!(100),
                equity: dec!(100),
            },
        ];
        assert!(matches!(
            complete_day_growth(&marks),
            Err(QualificationError::InsufficientEvidence(_))
        ));
    }

    #[test]
    fn delay_nearest_rank_edges_are_deterministic() {
        assert_eq!(nearest_rank_p95(&[]), None);
        assert_eq!(nearest_rank_p95(&[2_000]), Some(2_000));
        let samples = (1..=20).collect::<Vec<_>>();
        assert_eq!(nearest_rank_p95(&samples), Some(19));
    }

    #[test]
    fn only_semantic_hash_drift_seals_insufficient() {
        let start = started("same");
        assert_eq!(seal_if_semantic_drift(&start, "same"), None);
        assert!(matches!(
            seal_if_semantic_drift(&start, "different"),
            Some(SealReason::InsufficientEvidence(_))
        ));
    }

    /// PASS: rows for one trade split across two pages produce the one semantic revision of the
    /// complete multiset, not two contradictory page-local revisions.
    #[test]
    fn decision_keys_aggregate_a_split_group_across_the_complete_read() {
        let first_target = activity_row("0xtarget", "target", "2", "1", "0xtx", 100);
        let second_target = activity_row("0xtarget", "target", "3", "1.5", "0xtx", 100);
        let first_payload = full_page_with_target(first_target, 100);
        let second_payload = activity_payload(vec![second_target]);
        let first = activity_observation(1, &first_payload);
        let second = activity_observation(2, &second_payload);
        let observations = BTreeMap::from([(1, first.clone()), (2, second.clone())]);
        let expected = parsed_aggregates(&[&first_payload, &second_payload])
            .into_iter()
            .find(|aggregate| {
                aggregate
                    .group_id
                    .components()
                    .condition_id
                    .as_ref()
                    .is_some_and(|condition| condition.0 == "0xtarget")
            })
            .unwrap();
        let target_id = expected.group_id.key().clone();
        let read = read_scope(
            100,
            vec![
                activity_page_pair(&first, &first_payload, Some(99), 100, 0),
                activity_page_pair(
                    &second,
                    &second_payload,
                    Some(99),
                    100,
                    RECONCILIATION_PAGE_LIMIT,
                ),
            ],
            [target_id.clone()],
            &observations,
        );

        let source_universe = source_trade_universe(EventSeq(2), &observations).unwrap();
        let keys = decision_keys_from_source_observations(
            &PaperStateDb::open(&tempfile::tempdir().unwrap().path().join("paper.db")).unwrap(),
            None,
            SealedSource::Map(&observations),
            &source_universe,
            &[read],
        )
        .unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].1, target_id);
        assert_eq!(keys[0].2, expected.semantic_revision.as_str());
    }

    /// PASS: byte-identical pages at distinct durable occurrences contribute their full
    /// multiplicity to the complete-read semantic revision.
    #[test]
    fn decision_keys_preserve_repeated_page_multiplicity() {
        let target = activity_row("0xtarget", "target", "2", "1", "0xtx", 100);
        let repeated_payload = full_page_with_target(target, 100);
        let terminal_payload = activity_payload(Vec::new());
        let first = activity_observation(1, &repeated_payload);
        let second = activity_observation(2, &repeated_payload);
        let terminal = activity_observation(3, &terminal_payload);
        let observations = BTreeMap::from([
            (1, first.clone()),
            (2, second.clone()),
            (3, terminal.clone()),
        ]);
        let expected = parsed_aggregates(&[&repeated_payload, &repeated_payload])
            .into_iter()
            .find(|aggregate| {
                aggregate
                    .group_id
                    .components()
                    .condition_id
                    .as_ref()
                    .is_some_and(|condition| condition.0 == "0xtarget")
            })
            .unwrap();
        let target_id = expected.group_id.key().clone();
        let read = read_scope(
            100,
            vec![
                activity_page_pair(&first, &repeated_payload, Some(99), 100, 0),
                activity_page_pair(
                    &second,
                    &repeated_payload,
                    Some(99),
                    100,
                    RECONCILIATION_PAGE_LIMIT,
                ),
                activity_page_pair(
                    &terminal,
                    &terminal_payload,
                    Some(99),
                    100,
                    RECONCILIATION_PAGE_LIMIT * 2,
                ),
            ],
            [target_id],
            &observations,
        );

        let source_universe = source_trade_universe(EventSeq(3), &observations).unwrap();
        let keys = decision_keys_from_source_observations(
            &PaperStateDb::open(&tempfile::tempdir().unwrap().path().join("paper.db")).unwrap(),
            None,
            SealedSource::Map(&observations),
            &source_universe,
            &[read],
        )
        .unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].2, expected.semantic_revision.as_str());
        assert_eq!(expected.row_count, 2);
    }

    /// PASS: a saturated parent segment remains receipt evidence but only its recursively fetched
    /// complete child contributes rows to the production-equivalent aggregate.
    #[test]
    fn decision_keys_exclude_saturated_parent_rows() {
        let parent_target = activity_row("0xtarget", "target", "2", "1", "0xtx", 100);
        let child_target = activity_row("0xtarget", "target", "3", "1.5", "0xtx", 100);
        let parent_payload = full_page_with_target(parent_target, 100);
        let child_payload = activity_payload(vec![child_target]);
        let mut observations = BTreeMap::new();
        let mut pages = Vec::new();
        for index in 0..=ACTIVITY_MAX_OFFSET / RECONCILIATION_PAGE_LIMIT {
            let sequence = u64::from(index) + 1;
            let offset = index * RECONCILIATION_PAGE_LIMIT;
            let observation = activity_observation(sequence, &parent_payload);
            pages.push(activity_page_pair(
                &observation,
                &parent_payload,
                None,
                100,
                offset,
            ));
            observations.insert(sequence, observation);
        }
        let older_sequence = u64::from(ACTIVITY_MAX_OFFSET / RECONCILIATION_PAGE_LIMIT) + 2;
        let older_payload = activity_payload(Vec::new());
        let older = activity_observation(older_sequence, &older_payload);
        pages.push(activity_page_pair(&older, &older_payload, None, 99, 0));
        observations.insert(older_sequence, older);
        let child_sequence = older_sequence + 1;
        let child = activity_observation(child_sequence, &child_payload);
        pages.push(activity_page_pair(&child, &child_payload, Some(99), 100, 0));
        observations.insert(child_sequence, child);
        let expected = parsed_aggregates(&[&child_payload]).remove(0);
        let target_id = expected.group_id.key().clone();
        let read = read_scope(100, pages, [target_id], &observations);

        let source_universe =
            source_trade_universe(EventSeq(child_sequence), &observations).unwrap();
        let keys = decision_keys_from_source_observations(
            &PaperStateDb::open(&tempfile::tempdir().unwrap().path().join("paper.db")).unwrap(),
            None,
            SealedSource::Map(&observations),
            &source_universe,
            &[read],
        )
        .unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].2, expected.semantic_revision.as_str());
        assert_eq!(expected.share_sum.to_decimal(), dec!(3));
    }

    #[test]
    fn retained_revision_in_later_read_keeps_decided_revision_across_restart() {
        let first_payload =
            activity_payload(vec![activity_row("0xca", "a", "1", "0.5", "0xa", 100)]);
        let second_payload = activity_payload(vec![
            activity_row("0xca", "a", "2", "1", "0xa", 100),
            activity_row("0xcb", "b", "1", "0.5", "0xb", 101),
        ]);
        let first = activity_observation(1, &first_payload);
        let second = activity_observation(2, &second_payload);
        let observations = BTreeMap::from([(1, first.clone()), (2, second.clone())]);
        let original = parsed_aggregates(&[&first_payload]).remove(0);
        let revised = parsed_aggregates(&[&second_payload])
            .into_iter()
            .find(|aggregate| aggregate.group_id.key() == original.group_id.key())
            .unwrap();
        let b = parsed_aggregates(&[&second_payload])
            .into_iter()
            .find(|aggregate| aggregate.group_id.key() != original.group_id.key())
            .unwrap();
        let reads = vec![
            read_scope(
                100,
                vec![activity_page_pair(&first, &first_payload, None, 100, 0)],
                [original.group_id.key().clone()],
                &observations,
            ),
            read_scope(
                101,
                vec![activity_page_pair(&second, &second_payload, None, 101, 0)],
                [b.group_id.key().clone()],
                &observations,
            ),
        ];
        for disposition in ["scope_dropped", "raw_only"] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("paper.db");
            let state = PaperStateDb::open(&path).unwrap();
            let mut bucket = pe_paper_state::ActivityBucketCommit {
                wallet: original.group_id.components().wallet,
                source_epoch: 100,
                dispositions: vec![pe_paper_state::ActivityDispositionRecord {
                    source_trade_id: original.group_id.key().clone(),
                    transaction_hash: original.group_id.components().transaction_hash.clone(),
                    wallet: original.group_id.components().wallet,
                    source_epoch: 100,
                    semantic_revision: original.semantic_revision.as_str().to_owned(),
                    activity_type: "TRADE".to_owned(),
                    disposition: "applied".to_owned(),
                    proof_json: pe_position_ledger::LedgerEffect::RawOnly
                        .to_document()
                        .unwrap(),
                    no_copy: None,
                }],
                scope_drops: Vec::new(),
                observation_retirements: Vec::new(),
                unfenced_revisions: Vec::new(),
                scope_drop_boundary_unix: None,
                leader_positions: Vec::new(),
                gate_results: Vec::new(),
                history_effects: Vec::new(),
                history_status: None,
                pending: Vec::new(),
                fence: None,
                reanchor: None,
                advance_cursor: true,
            };
            state.commit_activity_bucket(&bucket).unwrap();
            let universe = source_trade_universe(EventSeq(2), &observations).unwrap();
            assert!(
                decision_keys_from_source_observations(
                    &state,
                    None,
                    SealedSource::Map(&observations),
                    &universe,
                    &reads
                )
                .is_err()
            );
            bucket.dispositions[0].semantic_revision =
                revised.semantic_revision.as_str().to_owned();
            bucket.dispositions[0].disposition = disposition.to_owned();
            bucket.unfenced_revisions.push((
                original.group_id.key().clone(),
                revised.semantic_revision.as_str().to_owned(),
            ));
            bucket.scope_drop_boundary_unix = Some(140);
            state.commit_activity_bucket(&bucket).unwrap();
            drop(state);
            let state = PaperStateDb::open(&path).unwrap();
            let keys = decision_keys_from_source_observations(
                &state,
                None,
                SealedSource::Map(&observations),
                &universe,
                &reads,
            )
            .unwrap();
            assert_eq!(keys.len(), 2);
            assert!(
                keys.iter()
                    .any(|(_, id, revision)| id == original.group_id.key()
                        && revision == original.semantic_revision.as_str())
            );
            assert!(
                !keys
                    .iter()
                    .any(|(_, _, revision)| revision == revised.semantic_revision.as_str())
            );
        }
    }

    fn split_source_fixture() -> (DecisionContinuationV3, BTreeMap<u64, SourceObservation>) {
        let mut first_leg = activity_row("0xtarget", "target", "4", "1.6", "0xtx", 51);
        first_leg["price"] = serde_json::json!("0.40");
        let mut second_leg = activity_row("0xtarget", "target", "6", "3.6", "0xtx", 51);
        second_leg["price"] = serde_json::json!("0.60");

        let mut root_rows = vec![first_leg.clone(), second_leg.clone()];
        for index in 0..(RECONCILIATION_PAGE_LIMIT - 2) {
            root_rows.push(activity_row(
                &format!("0xroot-filler-condition-{index}"),
                &format!("root-filler-asset-{index}"),
                "1",
                "0.5",
                &format!("0xroot-filler-transaction-{index}"),
                50,
            ));
        }
        let first_root_payload = activity_payload(root_rows);
        let other_root_payload = full_page_with_target(
            activity_row("0xother-root", "other-root", "1", "0.5", "0xother-root", 50),
            50,
        );
        let selected_payload = activity_payload(vec![first_leg, second_leg]);
        let boundary_payload = activity_payload(vec![activity_row(
            "0xboundary",
            "boundary",
            "1",
            "0.5",
            "0xboundary",
            50,
        )]);
        let older_payload = activity_payload(Vec::new());

        let mut observations = BTreeMap::new();
        let mut pages = Vec::new();
        for index in 0..=ACTIVITY_MAX_OFFSET / RECONCILIATION_PAGE_LIMIT {
            let sequence = u64::from(index) + 1;
            let offset = index * RECONCILIATION_PAGE_LIMIT;
            let payload = if index == 0 {
                &first_root_payload
            } else {
                &other_root_payload
            };
            let observation = activity_observation(sequence, payload);
            pages.push(activity_page_pair(&observation, payload, None, 100, offset));
            observations.insert(sequence, observation);
        }
        let first_child_sequence = u64::from(ACTIVITY_MAX_OFFSET / RECONCILIATION_PAGE_LIMIT) + 2;
        for (sequence, (payload, start, end)) in (first_child_sequence..).zip([
            (&older_payload, None, 49),
            (&boundary_payload, Some(49), 50),
            (&selected_payload, Some(50), 100),
        ]) {
            let observation = activity_observation(sequence, payload);
            pages.push(activity_page_pair(&observation, payload, start, end, 0));
            observations.insert(sequence, observation);
        }

        let expected = parsed_aggregates(&[&selected_payload]).remove(0);
        assert_eq!(expected.share_sum.to_decimal(), dec!(10));
        assert_eq!(expected.volume_weighted_price().unwrap().0, dec!(0.52));
        let components = expected.group_id.components();
        let (mut continuation, _) = classification_fixture();
        continuation.facts.source_trade_id = expected.group_id.key().clone();
        continuation.facts.semantic_revision = expected.semantic_revision.as_str().to_owned();
        continuation.facts.transaction_hash = components.transaction_hash.clone();
        continuation.facts.wallet = components.wallet;
        continuation.facts.source_epoch = 51;
        continuation.facts.market_id = MarketId(VenueMarketId("0xtarget".to_owned()));
        continuation.facts.outcome_id = OutcomeId(0);
        continuation.facts.side = Side::Buy;
        continuation.facts.price = Price::new(dec!(0.52)).unwrap();
        continuation.facts.share_amount = ShareAmount::from_whole(10).unwrap();
        continuation.facts.decision_inputs = serde_json::json!({
            "fixed_end": 100,
            "pages": producer_page_evidence(&pages),
        });
        continuation.page_occurrences = pages
            .into_iter()
            .map(|(occurrence, _)| occurrence)
            .collect();

        (continuation, observations)
    }

    /// PASS: mandatory decision-source verification parses a saturated root through offset 5,000
    /// but aggregates only its complete child leaves, reproducing the selected second-51 group as
    /// 10 shares at 0.52.
    /// FAIL: qualification concatenates the duplicated root and child rows or cannot reconstruct
    /// the complete split graph from the sealed source lookup.
    #[test]
    fn qualification_source_verifier_excludes_saturated_parent_rows() {
        let (continuation, observations) = split_source_fixture();
        let complete_bound_receipt = continuation.complete_bound().unwrap();
        let temp = tempfile::tempdir().unwrap();
        let state = PaperStateDb::open(&temp.path().join("state.db")).unwrap();
        store_read_decision(&state, &continuation, "decision_pending", true);
        let decision = replayed_no_copy_decision(&continuation);

        let observation = verify_decision_source_inputs(&state, &decision, &observations).unwrap();
        assert_eq!(observation.source_receipt, complete_bound_receipt);
        assert_eq!(observation.complete_bound_receipt, complete_bound_receipt);
    }

    /// PASS: qualification cannot decode a current V3 continuation whose producer-owned logical
    /// page proof was replaced with an unrelated object.
    /// FAIL: a valid page occurrence alone makes the durable decision replayable.
    #[test]
    fn qualification_decode_rejects_current_v3_without_logical_read_proof() {
        let mut target = activity_row("0xtarget", "target", "10", "5.2", "0xtx", 51);
        target["price"] = serde_json::json!("0.52");
        let payload = activity_payload(vec![target]);
        let source = activity_observation(1, &payload);
        let expected = parsed_aggregates(&[&payload]).remove(0);
        let components = expected.group_id.components();
        let (mut continuation, _) = classification_fixture();
        continuation.facts.source_trade_id = expected.group_id.key().clone();
        continuation.facts.semantic_revision = expected.semantic_revision.as_str().to_owned();
        continuation.facts.transaction_hash = components.transaction_hash.clone();
        continuation.facts.wallet = components.wallet;
        continuation.facts.source_epoch = 51;
        continuation.facts.market_id = MarketId(VenueMarketId("0xtarget".to_owned()));
        continuation.facts.price = Price::new(dec!(0.52)).unwrap();
        continuation.facts.share_amount = ShareAmount::from_whole(10).unwrap();
        continuation.facts.decision_inputs = serde_json::json!({"unrelated": true});
        continuation.page_occurrences = vec![page_occurrence(&source, "page", &payload)];
        let row = DecisionPendingRow {
            source_trade_id: continuation.facts.source_trade_id.clone(),
            semantic_revision: continuation.facts.semantic_revision.clone(),
            wallet: continuation.facts.wallet,
            source_epoch: continuation.facts.source_epoch,
            frozen_inputs_json: serde_json::to_string(&continuation).unwrap(),
            post_commit_inputs_json: String::new(),
            state: DecisionPendingState::Open,
            terminal_disposition: None,
            updated_at_unix: continuation.facts.source_epoch,
        };
        assert!(DecisionContinuationV3::from_durable(&row).is_err());
    }

    /// PASS: cursor overlap may repeat a pre-Start trade in the first post-Start complete read,
    /// but only the trade whose first raw observation is post-Start becomes a required key.
    #[test]
    fn decision_keys_exclude_pre_start_trade_repeated_after_start() {
        let old = activity_row("0xold", "old", "2", "1", "0xoldtx", 100);
        let new = activity_row("0xnew", "new", "4", "2", "0xnewtx", 101);
        let pre_start_payload = activity_payload(vec![old.clone()]);
        let post_start_payload = activity_payload(vec![old, new]);
        let pre_start = activity_observation(1, &pre_start_payload);
        let post_start = activity_observation(2, &post_start_payload);
        let observations = BTreeMap::from([(1, pre_start.clone()), (2, post_start.clone())]);
        let old_id = parsed_aggregates(&[&pre_start_payload])
            .remove(0)
            .group_id
            .key()
            .clone();
        let new_id = parsed_aggregates(&[&post_start_payload])
            .into_iter()
            .find(|aggregate| {
                aggregate
                    .group_id
                    .components()
                    .condition_id
                    .as_ref()
                    .is_some_and(|condition| condition.0 == "0xnew")
            })
            .unwrap()
            .group_id
            .key()
            .clone();
        let pre_read = read_scope(
            100,
            vec![activity_page_pair(
                &pre_start,
                &pre_start_payload,
                Some(99),
                100,
                0,
            )],
            [old_id],
            &observations,
        );
        let post_read = read_scope(
            101,
            vec![activity_page_pair(
                &post_start,
                &post_start_payload,
                Some(99),
                101,
                0,
            )],
            [new_id.clone()],
            &observations,
        );

        let source_universe = source_trade_universe(EventSeq(2), &observations).unwrap();
        let keys = decision_keys_from_source_observations(
            &PaperStateDb::open(&tempfile::tempdir().unwrap().path().join("paper.db")).unwrap(),
            Some(EventSeq(1)),
            SealedSource::Map(&observations),
            &source_universe,
            &[pre_read, post_read],
        )
        .unwrap();
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].1, new_id);
        assert_eq!(keys[0].0, 2);
    }

    /// PASS: an unrelated pre-Start page in a complete read does not hide the exact decision row
    /// for a trade whose first raw observation is on the read's post-Start terminal page.
    #[test]
    fn decision_rows_include_post_start_trade_from_a_straddling_complete_read() {
        let old = activity_row("0xold", "old", "2", "1", "0xoldtx", 100);
        let new = activity_row("0xnew", "new", "4", "2", "0xnewtx", 100);
        let first_payload = full_page_with_target(old, 100);
        let second_payload = activity_payload(vec![new]);
        let first = activity_observation(1, &first_payload);
        let second = activity_observation(2, &second_payload);
        let observations = BTreeMap::from([(1, first.clone()), (2, second.clone())]);
        let expected = parsed_aggregates(&[&first_payload, &second_payload])
            .into_iter()
            .find(|aggregate| {
                aggregate
                    .group_id
                    .components()
                    .condition_id
                    .as_ref()
                    .is_some_and(|condition| condition.0 == "0xnew")
            })
            .unwrap();
        let page_pairs = [
            activity_page_pair(&first, &first_payload, Some(99), 100, 0),
            activity_page_pair(
                &second,
                &second_payload,
                Some(99),
                100,
                RECONCILIATION_PAGE_LIMIT,
            ),
        ];
        let (mut continuation, _) = classification_fixture();
        continuation.facts.source_trade_id = expected.group_id.key().clone();
        continuation.facts.semantic_revision = expected.semantic_revision.as_str().to_owned();
        continuation.facts.wallet =
            WalletAddress::from_hex("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap();
        continuation.facts.source_epoch = 100;
        continuation.facts.decision_inputs = serde_json::json!({
            "fixed_end": 100,
            "pages": page_pairs
                .iter()
                .map(|(_, evidence)| evidence)
                .collect::<Vec<_>>(),
        });
        continuation.page_occurrences = page_pairs
            .iter()
            .map(|(occurrence, _)| occurrence.clone())
            .collect();

        let temp = tempfile::tempdir().unwrap();
        let paper_state = temp.path().join("paper.db");
        let state = PaperStateDb::open(&paper_state).unwrap();
        let connection = rusqlite::Connection::open(&paper_state).unwrap();
        connection
            .execute(
                "INSERT INTO decision_pending
                    (source_trade_id, semantic_revision, wallet_hex, source_epoch,
                     frozen_inputs_json, post_commit_inputs_json, state, terminal_disposition,
                     updated_at_unix)
                 VALUES (?1, ?2, ?3, 100, ?4, '{}', 'terminal', 'no_fill', 101)",
                rusqlite::params![
                    continuation.facts.source_trade_id.0,
                    continuation.facts.semantic_revision,
                    continuation.facts.wallet.to_string(),
                    serde_json::to_string(&continuation).unwrap(),
                ],
            )
            .unwrap();
        let start = TailBinding {
            physical_tail: 1,
            last_sequence: Some(EventSeq(1)),
            last_hash: first.receipt.this_hash.to_hex().to_string(),
        };
        let sealed = TailBinding {
            physical_tail: 2,
            last_sequence: Some(EventSeq(2)),
            last_hash: second.receipt.this_hash.to_hex().to_string(),
        };

        store_read_decision(&state, &continuation, "decision_pending", false);
        let rows =
            decision_rows_from_source_observations(&state, &start, &sealed, &observations).unwrap();
        let rows = rows.rows;
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].source_trade_id, expected.group_id.key().clone());
        assert_eq!(
            rows[0].semantic_revision,
            expected.semantic_revision.as_str()
        );
    }

    /// PASS: the immutable source prefix independently requires its decision key after the
    /// terminal decision and every source-keyed companion projection are deleted.
    #[test]
    fn source_trade_cannot_disappear_with_every_projection_deleted() {
        let payload = br#"[{"proxyWallet":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","type":"TRADE","conditionId":"0xcondition","asset":"123","side":"BUY","size":"5","usdcSize":"2.5","price":"0.5","timestamp":"1700000100","transactionHash":"0xabc","outcomeIndex":"0"}]"#;
        let temp = tempfile::tempdir().unwrap();
        let source_path = temp.path().join("source.log");
        let mut source_writer = Writer::open(&source_path).unwrap();
        let start = TailBinding::from(&Scanner::verify(&source_path).unwrap());
        let at = OffsetDateTime::from_unix_timestamp(1_700_000_100).unwrap();
        let source_receipt = source_writer
            .append_synced(EnvelopeIn {
                source_id: SourceId(crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
                schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                observed_at: SourceTimestamp(at),
                received_at: ReceivedAt(at),
                content_type: ContentType::Json,
                payload: payload.to_vec(),
            })
            .unwrap();
        drop(source_writer);
        let sealed = TailBinding::from(&Scanner::verify(&source_path).unwrap());
        let observation = activity_observation(source_receipt.sequence.0, payload);
        let observation = SourceObservation {
            receipt: source_receipt,
            ..observation
        };
        let observations = BTreeMap::from([(0, observation.clone())]);
        let target_id = parsed_aggregates(&[payload])
            .remove(0)
            .group_id
            .key()
            .clone();
        let read = read_scope(
            1_700_000_100,
            vec![activity_page_pair(
                &observation,
                payload,
                Some(1_700_000_099),
                1_700_000_100,
                0,
            )],
            [target_id.clone()],
            &observations,
        );
        let source_universe = source_trade_universe(EventSeq(0), &observations)
            .expect("valid source universe derives from the activity row");
        let keys = decision_keys_from_source_observations(
            &PaperStateDb::open(&tempfile::tempdir().unwrap().path().join("paper.db")).unwrap(),
            None,
            SealedSource::Map(&observations),
            &source_universe,
            &[read],
        )
        .expect("valid complete activity read derives one decision key");
        assert_eq!(keys.len(), 1);
        assert_eq!(keys[0].1, target_id);

        let state = PaperStateDb::open(&temp.path().join("paper.db")).unwrap();
        let connection = rusqlite::Connection::open(temp.path().join("paper.db")).unwrap();
        let source_trade_id = keys[0].1.0.clone();
        connection
            .execute(
                "INSERT INTO activity_groups
                    (source_trade_id, transaction_hash, wallet_hex, source_epoch,
                     semantic_revision, activity_type, disposition, proof_json)
                 VALUES (?1, '0xabc', ?2, 1700000100, ?3, 'trade',
                         'decision_pending', '{}')",
                rusqlite::params![
                    source_trade_id,
                    "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                    keys[0].2,
                ],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO activity_group_revisions
                    (source_trade_id, semantic_revision, transaction_hash, disposition,
                     proof_json, recorded_at_unix)
                 VALUES (?1, ?2, '0xabc', 'decision_pending', '{}', 1700000101)",
                rusqlite::params![source_trade_id, keys[0].2],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO no_copy_dispositions
                    (source_trade_id, provenance, age_secs, reason, recorded_at_unix)
                 VALUES (?1, 'rest_poll', 0, 'no_edge', 1700000101)",
                rusqlite::params![source_trade_id],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO entry_gate_results
                    (source_trade_id, wallet_hex, market_id, source_epoch, result,
                     history_consumed)
                 VALUES (?1, ?2, '0xcondition', 1700000100, 'admitted', 1)",
                rusqlite::params![
                    source_trade_id,
                    "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                ],
            )
            .unwrap();
        connection
            .execute(
                "INSERT INTO decision_pending
                    (source_trade_id, semantic_revision, wallet_hex, source_epoch,
                     frozen_inputs_json, post_commit_inputs_json, state, terminal_disposition,
                     updated_at_unix)
                 VALUES (?1, ?2, ?3, 1700000100, '{}', '{\"decline\":\"no_edge\"}',
                         'terminal', 'no_fill', 1700000101)",
                rusqlite::params![
                    source_trade_id,
                    keys[0].2,
                    "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
                ],
            )
            .unwrap();
        for table in [
            "decision_pending",
            "no_copy_dispositions",
            "entry_gate_results",
            "activity_group_revisions",
            "activity_groups",
        ] {
            connection
                .execute(
                    &format!("DELETE FROM {table} WHERE source_trade_id = ?1"),
                    rusqlite::params![source_trade_id],
                )
                .unwrap();
        }
        assert!(matches!(
            decision_rows_for_source_prefix(&state, &source_path, &start, &sealed),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("has no durable activity group")
        ));
    }

    /// PASS: a self-consistent economic record made under H2 cannot qualify Start H1.
    #[test]
    fn economic_configuration_must_equal_start_configuration() {
        let economic = risk_economic(
            "market",
            CollateralAmount::from_decimal_exact(dec!(1)).unwrap(),
        );
        assert!(matches!(
            verify_economic_configuration(&economic, "different-start-hash", 1),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("configuration differs")
        ));
        assert!(matches!(
            verify_economic_configuration(&economic, "config", 2),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("financial semantics")
        ));
    }

    /// PASS: an arbitrary nonempty object is not typed membership evidence.
    #[test]
    fn arbitrary_membership_evidence_is_insufficient() {
        let source = PublishedMembershipSource::from_index(
            crate::risk_inputs::SourceReceiptIndex::default(),
        );
        assert!(matches!(
            verify_membership_change_evidence(
                MembershipReason::FullRerank,
                &[],
                &[],
                1,
                Some(7),
                &serde_json::json!({"x": 1}),
                &MembershipEvidenceContext {
                    source: &source,
                    current_membership: &HashSet::new(),
                },
            ),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("evidence schema is invalid")
        ));
    }

    /// PASS: knockout verification recomputes underperformance from receipt-bound fill and
    /// settlement inputs; removing those inputs cannot preserve the publisher's reason.
    #[test]
    fn knockout_replays_retained_demotion_inputs() {
        let wallet = WalletAddress([9; 20]);
        let evaluated_at_unix = 1_900_000_000;
        let quantity = ShareAmount::from_whole(100).unwrap();
        let principal = CollateralAmount::from_decimal_exact(dec!(50)).unwrap();
        let mut fills = Vec::new();
        let mut settlements = Vec::new();
        for index in 0..10u64 {
            let market_id = MarketId(VenueMarketId(format!("losing-market-{index}")));
            fills.push(crate::paper_recovery::KnockoutFillArtifact::from_row(
                &FillRow {
                    idempotency_key: format!(
                        "wf|{wallet}|g2:{}|{}|0|buy|{}",
                        "a".repeat(64),
                        market_id.0.0,
                        evaluated_at_unix - 10
                    ),
                    market_id: market_id.clone(),
                    outcome_id: OutcomeId(0),
                    side: Side::Buy,
                    quantity,
                    fill_price: Price::new(dec!(0.5)).unwrap(),
                    principal,
                    fee: CollateralAmount::ZERO,
                    event_seq: EventSeq(index + 1),
                    prepared_seq: EventSeq(index + 1),
                    source_receipt_seq: None,
                },
            ));
            settlements.push(crate::paper_recovery::KnockoutSettlementArtifact {
                market_id,
                outcome_prices: vec![Decimal::ZERO, Decimal::ONE],
                credit_applied: Decimal::ZERO,
                settled_at_unix: evaluated_at_unix - 1,
            });
        }
        let artifact = KnockoutCausalArtifact {
            wallet,
            evaluated_at_unix,
            last_trade_unix: Some(evaluated_at_unix - 1),
            inactivity_threshold_secs: 259_200,
            inactivity_hard_cap_secs: 604_800,
            demotion_min_trades: 10,
            demotion_cb_alpha: dec!(0.10),
            demotion_pnl_window_secs: 2_592_000,
            fills,
            settlements,
        };
        let temp = tempfile::tempdir().unwrap();
        let source_log = temp.path().join("membership-source.log");
        let mut writer = Writer::open(&source_log).unwrap();
        let at = OffsetDateTime::from_unix_timestamp(evaluated_at_unix).unwrap();
        let append_artifact = |writer: &mut Writer, artifact: &KnockoutCausalArtifact| {
            writer
                .append_synced(EnvelopeIn {
                    source_id: SourceId(KNOCKOUT_CAUSAL_SOURCE_ID.to_owned()),
                    schema_version: MEMBERSHIP_ARTIFACT_SCHEMA_VERSION,
                    parser_version: MEMBERSHIP_ARTIFACT_PARSER_VERSION,
                    observed_at: SourceTimestamp(at),
                    received_at: ReceivedAt(at),
                    content_type: ContentType::Json,
                    payload: serde_json::to_vec(artifact).unwrap(),
                })
                .unwrap()
        };
        let receipt = append_artifact(&mut writer, &artifact);
        let mut omitted = artifact.clone();
        omitted.fills.clear();
        omitted.settlements.clear();
        let omitted_receipt = append_artifact(&mut writer, &omitted);
        drop(writer);
        let source = PublishedMembershipSource::scan(&source_log).unwrap();
        let evidence = SealedMembershipEvidence::knockout_backfill(
            vec![crate::paper_recovery::SealedKnockoutEvidence {
                wallet,
                reason: MembershipReason::KnockoutUnderperformance,
                causal_receipt: receipt,
            }],
            None,
            Vec::new(),
        )
        .unwrap();
        verify_membership_change_evidence(
            MembershipReason::KnockoutUnderperformance,
            &[wallet],
            &[],
            1,
            None,
            &evidence,
            &MembershipEvidenceContext {
                source: &source,
                current_membership: &HashSet::from([wallet]),
            },
        )
        .unwrap();

        let evidence = SealedMembershipEvidence::knockout_backfill(
            vec![crate::paper_recovery::SealedKnockoutEvidence {
                wallet,
                reason: MembershipReason::KnockoutUnderperformance,
                causal_receipt: omitted_receipt,
            }],
            None,
            Vec::new(),
        )
        .unwrap();
        assert!(matches!(
            verify_membership_change_evidence(
                MembershipReason::KnockoutUnderperformance,
                &[wallet],
                &[],
                1,
                None,
                &evidence,
                &MembershipEvidenceContext {
                    source: &source,
                    current_membership: &HashSet::from([wallet]),
                },
            ),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("semantic owner rejects")
        ));
    }

    /// PASS: the verifier rederives even an empty initial-membership proof instead of trusting
    /// the caller-provided label.
    #[test]
    fn initial_membership_label_is_not_proof() {
        let mut start = started("config");
        start.financial_semantic_version = FINANCIAL_SEMANTIC_VERSION;
        start.membership.clear();
        start.membership_proofs_hash = "not-a-proof".to_owned();
        assert!(matches!(
            verify_initial_membership(&start),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("immutable membership proof is invalid")
        ));
    }

    /// PASS: Start retains the exact accepted membership preimages, so deleting the mutable
    /// current position-validation projection after Start cannot invalidate the era proof.
    #[test]
    fn initial_membership_proof_does_not_read_current_projection() {
        let temp = tempfile::tempdir().unwrap();
        let state_path = temp.path().join("paper.db");
        let state = PaperStateDb::open(&state_path).unwrap();
        let wallet = WalletAddress([42; 20]);
        let at = 1_700_000_100;
        state
            .record_reconciled_history_status(&pe_paper_state::WalletHistoryStatusRecord {
                wallet,
                complete: true,
                proof_json: "{\"complete\":true}".to_owned(),
                updated_at_unix: at,
            })
            .unwrap();
        state.seed_cursors_if_absent(&[(wallet, at)]).unwrap();
        state
            .install_anchors(&[pe_paper_state::AnchorInstallRecord {
                repaired_history: Vec::new(),
                expected_fence: None,
                history_status: None,
                wallet,
                balances: Vec::new(),
                activity_cutoff_unix: at,
                anchored_at_unix: at,
                ledger_hash_after: "ledger-at-start".to_owned(),
                positions_proof_hash: "positions-at-start".to_owned(),
                activity_bounds_json: "[]".to_owned(),
                source_log_generation: "source-at-start".to_owned(),
                proof_json: "{\"anchor\":1}".to_owned(),
                recorded_at_unix: at,
            }])
            .unwrap();
        let mut start = started("config");
        start.financial_semantic_version = FINANCIAL_SEMANTIC_VERSION;
        start.membership = vec![wallet];
        start.membership_proofs_hash = derive_membership_proofs_hash(&state, &[wallet]).unwrap();

        let connection = rusqlite::Connection::open(&state_path).unwrap();
        connection
            .execute(
                "DELETE FROM position_validations WHERE wallet_hex = ?1",
                rusqlite::params![wallet.to_string()],
            )
            .unwrap();
        assert!(!state.position_validation_current(&wallet).unwrap());
        connection.execute("INSERT INTO wallet_fences (wallet_hex, source_trade_id, cause, proof_json, fenced_at_unix) VALUES (?1, 'test', 'invalid_mapping', '{}', 1)", [wallet.to_string()]).unwrap();
        verify_initial_membership(&start).unwrap();
        let mut binding: serde_json::Value =
            serde_json::from_str(&start.membership_proofs_hash).unwrap();
        binding["manifest"]["proofs"][0]["history"]["proof_json"] =
            serde_json::json!("{\"tampered\":true}");
        start.membership_proofs_hash = serde_json::to_string(&binding).unwrap();
        assert!(verify_initial_membership(&start).is_err());
    }

    #[test]
    fn drawdown_equality_fails_the_strict_gate() {
        let threshold = QualificationThresholds::canonical().maximum_drawdown_fraction_exclusive;
        assert_eq!(threshold, dec!(0.1));
        let passes = |drawdown: Decimal| drawdown < threshold;
        assert!(!passes(threshold));
    }

    #[test]
    fn growth_drawdown_and_all_verdict_edges_are_exact() {
        let marks = vec![
            QualificationMarkReport {
                cutoff_unix: 86_400,
                cash: dec!(100),
                equity: dec!(100),
            },
            QualificationMarkReport {
                cutoff_unix: 172_800,
                cash: dec!(110),
                equity: dec!(110),
            },
            QualificationMarkReport {
                cutoff_unix: 259_200,
                cash: dec!(110),
                equity: dec!(110),
            },
            QualificationMarkReport {
                cutoff_unix: 345_600,
                cash: dec!(99),
                equity: dec!(99),
            },
        ];
        let growth = complete_day_growth(&marks).unwrap();
        assert!(growth[0] > Decimal::ZERO);
        assert_eq!(growth[1], Decimal::ZERO);
        assert!(growth[2] < Decimal::ZERO);
        assert!(
            complete_day_growth(&[
                marks[0].clone(),
                QualificationMarkReport {
                    cutoff_unix: 172_800,
                    cash: Decimal::ZERO,
                    equity: Decimal::ZERO,
                },
            ])
            .is_err()
        );

        assert_eq!(
            pe_risk_engine::max_drawdown_fraction(&[dec!(100), dec!(90.000001)]).unwrap(),
            dec!(0.09999999)
        );
        assert_eq!(
            pe_risk_engine::max_drawdown_fraction(&[dec!(100), dec!(90)]).unwrap(),
            dec!(0.1)
        );
        assert_eq!(
            pe_risk_engine::max_drawdown_fraction(&[dec!(100), dec!(89.999999)]).unwrap(),
            dec!(0.10000001)
        );

        assert_eq!(
            qualification_gate_verdict(Vec::new()).0,
            QualificationVerdict::Pass
        );
        assert_eq!(
            qualification_gate_verdict(vec!["threshold".to_owned()]).0,
            QualificationVerdict::Fail
        );
        assert_eq!(
            QualificationReport::insufficient("aa", "evidence".to_owned()).verdict,
            QualificationVerdict::InsufficientEvidence
        );
    }

    #[test]
    fn only_qualification_demotions_reset_the_anchor() {
        for reason in [
            MembershipReason::KnockoutInactivity,
            MembershipReason::KnockoutInactivityHardCap,
            MembershipReason::KnockoutUnderperformance,
        ] {
            assert!(reason_moves_anchor(reason));
        }
        for reason in [
            MembershipReason::FullRerank,
            MembershipReason::CapacityChange,
        ] {
            assert!(!reason_moves_anchor(reason));
        }
    }

    /// PASS: a pre-cutoff websocket fill remains causal when its complete page and Final arrive
    /// after the boundary, while a resolution first received after the cutoff leaves it open.
    #[test]
    fn causal_mark_uses_observation_membership_and_leaves_post_cutoff_resolution_open() {
        let cutoff = 172_800;
        let receipt_before = AppendReceipt {
            sequence: EventSeq(1),
            this_hash: blake3::hash(b"before"),
        };
        let late_complete = AppendReceipt {
            sequence: EventSeq(3),
            this_hash: blake3::hash(b"late-complete"),
        };
        let late_resolution = AppendReceipt {
            sequence: EventSeq(4),
            this_hash: blake3::hash(b"late-resolution"),
        };
        let timestamp = |unix| OffsetDateTime::from_unix_timestamp(unix).unwrap();
        let source = BTreeMap::from([
            (
                1,
                SourceObservation {
                    receipt: receipt_before,
                    observed_at: SourceTimestamp(timestamp(cutoff - 1)),
                    received_at: ReceivedAt(timestamp(cutoff - 1)),
                    received_unix_ms: (cutoff - 1) * 1_000,
                    source_id: "activity_ws".to_owned(),
                    schema_version: 1,
                    parser_version: 1,
                    content_type: ContentType::Json,
                    payload: Vec::new(),
                },
            ),
            (
                3,
                SourceObservation {
                    receipt: late_complete,
                    observed_at: SourceTimestamp(timestamp(cutoff + 1)),
                    received_at: ReceivedAt(timestamp(cutoff + 1)),
                    received_unix_ms: (cutoff + 1) * 1_000,
                    source_id: "activity_page".to_owned(),
                    schema_version: 1,
                    parser_version: 1,
                    content_type: ContentType::Json,
                    payload: Vec::new(),
                },
            ),
            (
                4,
                SourceObservation {
                    receipt: late_resolution,
                    observed_at: SourceTimestamp(timestamp(cutoff + 1)),
                    received_at: ReceivedAt(timestamp(cutoff + 1)),
                    received_unix_ms: (cutoff + 1) * 1_000,
                    source_id: "resolution".to_owned(),
                    schema_version: 1,
                    parser_version: 1,
                    content_type: ContentType::Json,
                    payload: Vec::new(),
                },
            ),
        ]);
        let condition = "condition-open";
        let fill = CompletedFinancialFact {
            prepared_receipt: test_receipt(10),
            final_receipt: test_receipt(11),
            payload: FinancialPayload::Fill {
                operation: crate::paper_recovery::PaperFillOperationIdentity {
                    leader_wallet: started("hot").membership[0],
                    source_trade_id: SourceTradeId(format!("g2:{}", "a".repeat(64))),
                    observed_at_bucket: cutoff - 1,
                },
                economic: test_economic(condition, receipt_before, late_complete),
            },
            result: FinancialResult::Fill {
                canonical: crate::paper_recovery::CanonicalFillResult {
                    outcome: "applied".to_owned(),
                    bankroll: dec!(99),
                    applied_prepared_seq: EventSeq(10),
                    quantity: ShareAmount::from_whole(2).unwrap(),
                    principal: CollateralAmount::from_decimal_exact(dec!(1)).unwrap(),
                    fee: CollateralAmount::ZERO,
                    fill_price: Price::new(dec!(0.5)).unwrap(),
                },
            },
        };
        let resolution = CompletedFinancialFact {
            prepared_receipt: test_receipt(12),
            final_receipt: test_receipt(13),
            payload: FinancialPayload::Resolution {
                condition_id: PolymarketConditionId(condition.to_owned()),
                payout_by_outcome_index_json: "[\"1\",\"0\"]".to_owned(),
                resolution_source_receipt: late_resolution,
            },
            result: FinancialResult::Resolution {
                canonical: crate::paper_recovery::CanonicalResolutionResult {
                    outcome: "applied".to_owned(),
                    bankroll: dec!(101),
                    applied_prepared_seq: EventSeq(12),
                    credit: CollateralAmount::from_decimal_exact(dec!(2)).unwrap(),
                    settled_at_unix: cutoff + 1,
                },
            },
        };
        let mark = PortfolioMark {
            boundary_receipt: AppendReceipt {
                sequence: EventSeq(2),
                this_hash: blake3::hash(b"boundary"),
            },
            cutoff_unix: cutoff,
            source_tail: TailBinding {
                physical_tail: 0,
                last_sequence: Some(EventSeq(3)),
                last_hash: "0".repeat(64),
            },
            financial_prefix_seq: Some(EventSeq(10)),
            prices: Vec::new(),
            cash: dec!(99),
            equity: dec!(100),
            invalid: None,
        };
        let replayed =
            causal_financial_state(dec!(100), &[fill, resolution], &mark, &source).unwrap();
        assert_eq!(replayed.last_completed, Some(EventSeq(10)));
        assert_eq!(replayed.cash, dec!(99));
        assert_eq!(replayed.positions.len(), 1);
        assert_eq!(replayed.positions[0].condition_id, condition);
        assert_eq!(replayed.completed_prepared, HashSet::from([EventSeq(10)]));
        assert!(replayed.closed_fill_final_conditions.is_empty());
    }

    #[test]
    fn streamed_eviction_free_knockout_moves_anchor_past_the_intervening_mark() {
        let mut start = started("hot");
        start.financial_semantic_version = FINANCIAL_SEMANTIC_VERSION;
        let mut frames = vec![test_frame(
            1,
            1,
            PaperLogRecord::QualificationStarted(Arc::new(start)),
        )];
        let knockout = |removed, added| PaperLogRecord::MembershipChanged {
            reason: MembershipReason::KnockoutInactivity,
            removed,
            added,
            capacity: 2,
            ranking_batch_id: Some(2),
            evidence: serde_json::json!({}),
        };
        let mark = |cutoff_unix| {
            PaperLogRecord::PortfolioMark(Box::new(PortfolioMark {
                boundary_receipt: test_receipt(10_000),
                cutoff_unix,
                source_tail: TailBinding {
                    physical_tail: 0,
                    last_sequence: Some(EventSeq(10_000)),
                    last_hash: "0".repeat(64),
                },
                financial_prefix_seq: None,
                prices: Vec::new(),
                cash: dec!(100),
                equity: dec!(100),
                invalid: None,
            }))
        };
        frames.push(test_frame(
            2,
            2,
            knockout(vec![WalletAddress([9; 20])], vec![WalletAddress([1; 20])]),
        ));
        frames.push(test_frame(3, 86_400, mark(86_400)));
        frames.push(test_frame(4, 172_800, mark(172_800)));
        assert_eq!(
            qualification_completion(&crate::paper_recovery::paper_era(frames.clone()))
                .unwrap()
                .complete_days,
            1
        );
        frames.push(test_frame(
            5,
            172_801,
            knockout(Vec::new(), vec![WalletAddress([2; 20])]),
        ));
        assert!(
            qualification_completion(&crate::paper_recovery::paper_era(frames.clone())).is_none()
        );
        frames.push(test_frame(6, 259_200, mark(259_200)));
        assert_eq!(
            qualification_completion(&crate::paper_recovery::paper_era(frames.clone()))
                .unwrap()
                .complete_days,
            0
        );
        frames.push(test_frame(7, 345_600, mark(345_600)));
        assert_eq!(
            qualification_completion(&crate::paper_recovery::paper_era(frames))
                .unwrap()
                .complete_days,
            1
        );
    }

    /// PASS: boundary C supplies day 30 but a ninetieth Resolution Final excluded from C's causal
    /// financial state does not complete the close threshold.
    #[test]
    fn post_cutoff_resolution_does_not_complete_qualification() {
        let mut start = started("hot");
        start.financial_semantic_version = FINANCIAL_SEMANTIC_VERSION;
        let start_receipt = test_receipt(1);
        let mut frames = vec![test_frame(
            1,
            1,
            PaperLogRecord::QualificationStarted(Arc::new(start.clone())),
        )];
        let mut sequence = 2u64;
        let push_mark =
            |frames: &mut Vec<Arc<ScannedPaperFrame>>, sequence: u64, cutoff_unix: i64| {
                frames.push(test_frame(
                    sequence,
                    cutoff_unix,
                    PaperLogRecord::PortfolioMark(Box::new(PortfolioMark {
                        boundary_receipt: test_receipt(10_000 + sequence),
                        cutoff_unix,
                        source_tail: TailBinding {
                            physical_tail: 0,
                            last_sequence: Some(EventSeq(10_000 + sequence)),
                            last_hash: test_receipt(10_000 + sequence)
                                .this_hash
                                .to_hex()
                                .to_string(),
                        },
                        financial_prefix_seq: None,
                        prices: Vec::new(),
                        cash: dec!(100),
                        equity: dec!(100),
                        invalid: None,
                    })),
                ));
            };
        push_mark(&mut frames, sequence, 86_400);
        sequence += 1;

        let mut causal_prepared = HashSet::new();
        for ordinal in 0..90u64 {
            let condition = format!("condition-{ordinal}");
            let source = test_receipt(20_000 + ordinal * 2);
            let complete = test_receipt(20_001 + ordinal * 2);
            let fill_prepared = test_receipt(sequence);
            frames.push(test_frame(
                sequence,
                100,
                PaperLogRecord::FinancialPrepared {
                    expected_authority: crate::paper_recovery::ExpectedAuthority {
                        qualification_start_receipt: start_receipt,
                        prior_completed_prepared_sequence: None,
                    },
                    payload: FinancialPayload::Fill {
                        operation: crate::paper_recovery::PaperFillOperationIdentity {
                            leader_wallet: start.membership[0],
                            source_trade_id: SourceTradeId(format!("g2:{:064x}", ordinal + 1)),
                            observed_at_bucket: 100,
                        },
                        economic: test_economic(&condition, source, complete),
                    },
                },
            ));
            causal_prepared.insert(fill_prepared.sequence);
            sequence += 1;
            frames.push(test_frame(
                sequence,
                100,
                PaperLogRecord::FinancialFinal {
                    prepared_receipt: fill_prepared,
                    result: FinancialResult::Fill {
                        canonical: crate::paper_recovery::CanonicalFillResult {
                            outcome: "applied".to_owned(),
                            bankroll: dec!(99),
                            applied_prepared_seq: fill_prepared.sequence,
                            quantity: ShareAmount::from_whole(2).unwrap(),
                            principal: CollateralAmount::from_decimal_exact(dec!(1)).unwrap(),
                            fee: CollateralAmount::ZERO,
                            fill_price: Price::new(dec!(0.5)).unwrap(),
                        },
                    },
                },
            ));
            sequence += 1;
            if ordinal < 89 {
                let resolution_prepared = test_receipt(sequence);
                frames.push(test_frame(
                    sequence,
                    101,
                    PaperLogRecord::FinancialPrepared {
                        expected_authority: crate::paper_recovery::ExpectedAuthority {
                            qualification_start_receipt: start_receipt,
                            prior_completed_prepared_sequence: Some(fill_prepared.sequence),
                        },
                        payload: FinancialPayload::Resolution {
                            condition_id: PolymarketConditionId(condition),
                            payout_by_outcome_index_json: "[\"1\",\"0\"]".to_owned(),
                            resolution_source_receipt: test_receipt(30_000 + ordinal),
                        },
                    },
                ));
                causal_prepared.insert(resolution_prepared.sequence);
                sequence += 1;
                frames.push(test_frame(
                    sequence,
                    101,
                    PaperLogRecord::FinancialFinal {
                        prepared_receipt: resolution_prepared,
                        result: FinancialResult::Resolution {
                            canonical: crate::paper_recovery::CanonicalResolutionResult {
                                outcome: "applied".to_owned(),
                                bankroll: dec!(101),
                                applied_prepared_seq: resolution_prepared.sequence,
                                credit: CollateralAmount::from_decimal_exact(dec!(2)).unwrap(),
                                settled_at_unix: 101,
                            },
                        },
                    },
                ));
                sequence += 1;
            }
        }

        for day in 2..=30i64 {
            push_mark(&mut frames, sequence, day * 86_400);
            sequence += 1;
        }
        let noncausal_resolution = test_receipt(sequence);
        frames.push(test_frame(
            sequence,
            31 * 86_400 + 1,
            PaperLogRecord::FinancialPrepared {
                expected_authority: crate::paper_recovery::ExpectedAuthority {
                    qualification_start_receipt: start_receipt,
                    prior_completed_prepared_sequence: None,
                },
                payload: FinancialPayload::Resolution {
                    condition_id: PolymarketConditionId("condition-89".to_owned()),
                    payout_by_outcome_index_json: "[\"1\",\"0\"]".to_owned(),
                    resolution_source_receipt: test_receipt(40_000),
                },
            },
        ));
        sequence += 1;
        frames.push(test_frame(
            sequence,
            31 * 86_400 + 1,
            PaperLogRecord::FinancialFinal {
                prepared_receipt: noncausal_resolution,
                result: FinancialResult::Resolution {
                    canonical: crate::paper_recovery::CanonicalResolutionResult {
                        outcome: "applied".to_owned(),
                        bankroll: dec!(101),
                        applied_prepared_seq: noncausal_resolution.sequence,
                        credit: CollateralAmount::from_decimal_exact(dec!(2)).unwrap(),
                        settled_at_unix: 31 * 86_400 + 1,
                    },
                },
            },
        ));
        sequence += 1;
        push_mark(&mut frames, sequence, 31 * 86_400);
        let era = PaperEra {
            start: Some((start_receipt, Arc::new(start))),
            frames,
        };

        let completion = qualification_completion_for_causal_facts(&era, &causal_prepared)
            .expect("causal completion");
        assert_eq!(completion.complete_days, 30);
        assert_eq!(completion.causal_closes, 89);
        assert!(!completion.is_complete());
    }

    #[test]
    fn financial_target_config_requires_offline_authority_inputs() {
        let mut config = ServiceConfig::default();
        assert!(validate_financial_target_config(&config).is_err());
        config.supabase_authoritative = true;
        config.supabase_url = "https://example.invalid".to_owned();
        config.supabase_secret_key = "service-role".to_owned();
        assert!(validate_financial_target_config(&config).is_ok());
    }

    #[test]
    fn report_bytes_are_compact_deterministic_and_newline_terminated() {
        let report = QualificationReport::insufficient("aa", "missing".to_owned());
        let mut first = serde_json::to_vec(&report).unwrap();
        first.push(b'\n');
        let mut second = serde_json::to_vec(&report).unwrap();
        second.push(b'\n');
        assert_eq!(first, second);
        assert_eq!(first.last(), Some(&b'\n'));
        assert!(!first.contains(&b'\r'));
    }

    #[test]
    fn published_membership_source_matches_payload_map_and_handles_absent_sequences() {
        let temp = tempfile::tempdir().unwrap();
        let source_log = temp.path().join("membership-source.log");
        let mut writer = Writer::open(&source_log).unwrap();
        for sequence in 0..3u64 {
            let observed_at = OffsetDateTime::from_unix_timestamp(
                1_700_000_000 + i64::try_from(sequence).unwrap(),
            )
            .unwrap();
            let received_at = observed_at + time::Duration::milliseconds(125);
            writer
                .append_synced(EnvelopeIn {
                    source_id: SourceId(format!("membership.source.{sequence}")),
                    schema_version: u32::try_from(sequence + 1).unwrap(),
                    parser_version: u32::try_from(sequence + 10).unwrap(),
                    observed_at: SourceTimestamp(observed_at),
                    received_at: ReceivedAt(received_at),
                    content_type: ContentType::Json,
                    payload: format!("{{\"sequence\":{sequence}}}").into_bytes(),
                })
                .unwrap();
        }
        drop(writer);

        let prefix = TailBinding::from(&Scanner::verify(&source_log).unwrap());
        let expected = source_observations(&source_log, &prefix).unwrap();
        let source = PublishedMembershipSource::scan(&source_log).unwrap();
        for (sequence, observation) in expected {
            assert_eq!(source.get(sequence).unwrap(), Some(observation));
        }
        assert_eq!(source.get(3).unwrap(), None);

        let absent = AppendReceipt {
            sequence: EventSeq(3),
            this_hash: blake3::hash(b"absent"),
        };
        assert!(matches!(
            membership_artifact::<serde_json::Value>(&source, absent, "membership.source.3"),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason == "MembershipChanged artifact receipt is absent from the sealed source prefix"
        ));
    }

    #[test]
    fn published_membership_source_refuses_an_unreached_sealed_prefix() {
        let temp = tempfile::tempdir().unwrap();
        let source_log = temp.path().join("membership-source.log");
        let mut writer = Writer::open(&source_log).unwrap();
        let receipt = writer
            .append_synced(EnvelopeIn {
                source_id: SourceId("membership.source".to_owned()),
                schema_version: 1,
                parser_version: 1,
                observed_at: SourceTimestamp(OffsetDateTime::UNIX_EPOCH),
                received_at: ReceivedAt(OffsetDateTime::UNIX_EPOCH),
                content_type: ContentType::Json,
                payload: br#"{"value":1}"#.to_vec(),
            })
            .unwrap();
        drop(writer);

        for prefix in [
            TailBinding {
                physical_tail: 0,
                last_sequence: Some(EventSeq(1)),
                last_hash: receipt.this_hash.to_hex().to_string(),
            },
            TailBinding {
                physical_tail: 0,
                last_sequence: Some(receipt.sequence),
                last_hash: blake3::hash(b"wrong").to_hex().to_string(),
            },
        ] {
            let index = crate::risk_inputs::SourceReceiptIndex::replay(&source_log).unwrap();
            assert!(matches!(
                PublishedMembershipSource::from_index(index).through_prefix(&prefix),
                Err(QualificationError::InsufficientEvidence(reason))
                    if reason == "source observations do not reach the sealed sequence/hash prefix"
            ));
        }
    }

    #[test]
    fn empty_source_prefix_exposes_no_later_frames() {
        let temp = tempfile::tempdir().unwrap();
        let source_log = temp.path().join("source.log");
        let mut writer = Writer::open(&source_log).unwrap();
        writer
            .append_synced(EnvelopeIn {
                source_id: SourceId("test.source".to_owned()),
                schema_version: 1,
                parser_version: 1,
                observed_at: SourceTimestamp(OffsetDateTime::UNIX_EPOCH),
                received_at: ReceivedAt(OffsetDateTime::UNIX_EPOCH),
                content_type: ContentType::Json,
                payload: br#"{"value":1}"#.to_vec(),
            })
            .unwrap();
        let prefix = TailBinding {
            physical_tail: 5,
            last_sequence: None,
            last_hash: "00".repeat(32),
        };

        assert!(
            source_observations(&source_log, &prefix)
                .unwrap()
                .is_empty()
        );
        let source = PublishedMembershipSource::scan_prefix(&source_log, &prefix).unwrap();
        assert_eq!(source.get(0).unwrap(), None);
    }

    /// PASS: runtime and qualification adapters produce byte-for-byte equal base snapshots from
    /// the same financial-era and proposal fixture because both call the shared reducer.
    #[test]
    fn runtime_and_qualification_risk_bases_are_equal() {
        let start = started("hot");
        let start_receipt = AppendReceipt {
            sequence: EventSeq(0),
            this_hash: blake3::hash(b"start"),
        };
        let leader = start.membership[0];
        let prepared_receipt = |sequence| AppendReceipt {
            sequence: EventSeq(sequence),
            this_hash: blake3::hash(&sequence.to_be_bytes()),
        };
        let expected = |prior| crate::paper_recovery::ExpectedAuthority {
            qualification_start_receipt: start_receipt,
            prior_completed_prepared_sequence: prior,
        };
        let fill =
            |source_trade_id: &str, market_id: &str, principal| PaperLogRecord::FinancialPrepared {
                expected_authority: expected(None),
                payload: FinancialPayload::Fill {
                    operation: crate::paper_recovery::PaperFillOperationIdentity {
                        leader_wallet: leader,
                        source_trade_id: SourceTradeId(source_trade_id.to_owned()),
                        observed_at_bucket: 1,
                    },
                    economic: risk_economic(market_id, principal),
                },
            };
        let fill_final = |sequence, principal| PaperLogRecord::FinancialFinal {
            prepared_receipt: prepared_receipt(sequence),
            result: FinancialResult::Fill {
                canonical: crate::paper_recovery::CanonicalFillResult {
                    outcome: "applied".to_owned(),
                    bankroll: dec!(99),
                    applied_prepared_seq: EventSeq(sequence),
                    quantity: ShareAmount::from_whole(2).unwrap(),
                    principal,
                    fee: CollateralAmount::ZERO,
                    fill_price: Price::new(dec!(0.5)).unwrap(),
                },
            },
        };
        let one = CollateralAmount::from_decimal_exact(dec!(1)).unwrap();
        let four = CollateralAmount::from_decimal_exact(dec!(4)).unwrap();
        let era = crate::paper_recovery::PaperEra {
            start: Some((start_receipt, Arc::new(start.clone()))),
            frames: vec![
                risk_frame(1, fill("unresolved", "market-a", one)),
                risk_frame(2, fill_final(1, one)),
                risk_frame(3, fill("resolved", "market-resolved", four)),
                risk_frame(4, fill_final(3, four)),
                risk_frame(
                    5,
                    PaperLogRecord::FinancialPrepared {
                        expected_authority: expected(Some(EventSeq(3))),
                        payload: FinancialPayload::Resolution {
                            condition_id: PolymarketConditionId("market-resolved".to_owned()),
                            payout_by_outcome_index_json: "[\"1\",\"0\"]".to_owned(),
                            resolution_source_receipt: prepared_receipt(20),
                        },
                    },
                ),
                risk_frame(
                    6,
                    PaperLogRecord::FinancialFinal {
                        prepared_receipt: prepared_receipt(5),
                        result: FinancialResult::Resolution {
                            canonical: crate::paper_recovery::CanonicalResolutionResult {
                                outcome: "applied".to_owned(),
                                bankroll: dec!(103),
                                applied_prepared_seq: EventSeq(5),
                                credit: CollateralAmount::from_decimal_exact(dec!(8)).unwrap(),
                                settled_at_unix: 6,
                            },
                        },
                    },
                ),
            ],
        };
        let proposed_debit = CollateralAmount::from_decimal_exact(dec!(1)).unwrap();

        let runtime =
            build_paper_risk_base(&era, leader, "market-a", proposed_debit, 10_000).unwrap();
        let qualification =
            replayed_risk_base(leader, "market-a", proposed_debit, 10_000, &era).unwrap();

        assert_eq!(runtime, qualification);
        assert_eq!(runtime.proposed_trade_bps, pe_core_types::BasisPoints(100));
        assert_eq!(runtime.leader_exposure_bps, pe_core_types::BasisPoints(100));
        assert_eq!(runtime.market_exposure_bps, pe_core_types::BasisPoints(100));
        assert_eq!(runtime.family_exposure_bps, pe_core_types::BasisPoints(100));
        assert_eq!(
            runtime.total_copy_exposure_bps,
            pe_core_types::BasisPoints(100)
        );
    }

    /// PASS: after sealing, a terminal row with an old source epoch but version-three receipts
    /// after the sealed source prefix leaves the verifier's complete report unchanged.
    /// FAIL: mutable SQLite time selection admits the late row or changes the sealed digest.
    #[tokio::test]
    async fn post_seal_decision_after_source_prefix_does_not_change_report() {
        let temp = tempfile::tempdir().unwrap();
        let paper_log = temp.path().join("paper.log");
        let source_log = temp.path().join("source.log");
        let live_journal = temp.path().join("live_journal.log");
        let paper_state = temp.path().join("paper.db");
        let output = temp.path().join("qualification.json");
        let mut paper_writer = Writer::open(&paper_log).unwrap();
        let mut source_writer = Writer::open(&source_log).unwrap();
        let empty_paper_prefix = Scanner::verify(&paper_log).unwrap();
        let empty_source_prefix = Scanner::verify(&source_log).unwrap();
        let cutoff_unix = 86_400;
        let start_unix = cutoff_unix - 100;
        let state = PaperStateDb::open(&paper_state).unwrap();
        drop(pe_execution_core::LiveJournal::open(&live_journal).unwrap());
        let mut start = started("hot");
        start.financial_semantic_version = FINANCIAL_SEMANTIC_VERSION;
        let decision_wallet = start.membership[0];
        start.membership.clear();
        start.membership_proofs_hash = derive_membership_proofs_hash(&state, &[]).unwrap();
        start.paper_prefix = TailBinding::from(&empty_paper_prefix);
        start.source_prefix = TailBinding::from(&empty_source_prefix);
        start.live_prefix = TailBinding::from(&empty_source_prefix);
        let start_receipt = paper_writer
            .append_synced(start_envelope(&start, start_unix).unwrap())
            .unwrap();

        let boundary_at = OffsetDateTime::from_unix_timestamp(cutoff_unix).unwrap();
        let boundary_receipt = source_writer
            .append_synced(EnvelopeIn {
                source_id: SourceId("pe-service.boundary".to_owned()),
                schema_version: 1,
                parser_version: 1,
                observed_at: SourceTimestamp(boundary_at),
                received_at: ReceivedAt(boundary_at),
                content_type: ContentType::Json,
                payload: serde_json::to_vec(&serde_json::json!({
                    "kind": "daily_boundary",
                    "cutoff_unix": cutoff_unix,
                }))
                .unwrap(),
            })
            .unwrap();
        let sealed_source_tail = Scanner::verify(&source_log).unwrap();
        append_paper_record_at(
            &mut paper_writer,
            &PaperLogRecord::PortfolioMark(Box::new(PortfolioMark {
                boundary_receipt,
                cutoff_unix,
                source_tail: TailBinding::from(&sealed_source_tail),
                financial_prefix_seq: None,
                prices: Vec::new(),
                cash: dec!(100),
                equity: dec!(100),
                invalid: None,
            })),
            cutoff_unix,
        );
        let sealed_financial_tail = Scanner::verify(&paper_log).unwrap();
        let decision_evidence = state.seal_decision_evidence(&[]).unwrap();
        let seal_receipt = append_paper_record_at(
            &mut paper_writer,
            &PaperLogRecord::QualificationSealed(Box::new(QualificationSealed {
                start_receipt,
                source_prefix: TailBinding::from(&sealed_source_tail),
                financial_prefix: TailBinding::from(&sealed_financial_tail),
                live_prefix: TailBinding::from(&empty_source_prefix),
                decision_evidence_digest: blake3::hash(&decision_evidence).to_hex().to_string(),
                sealed_cutoff_unix: cutoff_unix,
                reason: SealReason::Complete,
            })),
            cutoff_unix + 1,
        );
        let options = QualifyOptions {
            paper_log: paper_log.clone(),
            source_log: source_log.clone(),
            live_journal: Some(live_journal),
            paper_state: paper_state.clone(),
            seal_hash: seal_receipt.this_hash.to_hex().to_string(),
            output,
        };
        let before = verify_qualification(&options).await.unwrap();

        let late_payload = br#"[]"#.to_vec();
        let late_at = OffsetDateTime::from_unix_timestamp(cutoff_unix + 2).unwrap();
        let late_receipt = source_writer
            .append_synced(EnvelopeIn {
                source_id: SourceId(crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
                schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
                parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                observed_at: SourceTimestamp(late_at),
                received_at: ReceivedAt(late_at),
                content_type: ContentType::Json,
                payload: late_payload.clone(),
            })
            .unwrap();
        let applied_configuration =
            crate::runtime_config::RuntimeConfig::from_service_config(&ServiceConfig::default());
        let source_trade_id = pe_core_types::SourceTradeId("g2:post-seal".to_owned());
        let source_epoch = cutoff_unix - 1;
        let request_url =
            pe_source_polymarket_public::PolymarketEndpoint::UserPositionActivityPage {
                user: decision_wallet.to_string(),
                end: source_epoch,
                start: Some(source_epoch),
                offset: 0,
            }
            .url("https://data-api.polymarket.com");
        let raw_hash = blake3::hash(&late_payload).to_hex().to_string();
        let page_evidence = ReconciliationPageEvidence {
            has_more: None,
            next_cursor: None,
            anomalies: Vec::new(),
            request_url: request_url.clone(),
            bounds: Some(pe_source_polymarket_public::ActivityRequestBounds {
                start: Some(source_epoch - 1),
                end: source_epoch,
            }),
            partition: None,
            offset: 0,
            row_count: 0,
            canonical_page_hash: pe_source_polymarket_public::canonical_page_hash(&late_payload)
                .unwrap(),
            raw_page_hash: raw_hash.clone(),
            received_at: ReceivedAt(late_at),
            schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
            parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
        };
        let continuation = crate::bucket_commit::DecisionContinuationFacts {
            paper_freshness_policy: None,
            source_trade_id: source_trade_id.clone(),
            semantic_revision: "semantic-v3".to_owned(),
            transaction_hash: "0xpost-seal".to_owned(),
            wallet: decision_wallet,
            source_epoch,
            market_id: MarketId(VenueMarketId("market-post-seal".to_owned())),
            outcome_id: OutcomeId(0),
            side: Side::Buy,
            price: Price::new(dec!(0.5)).unwrap(),
            share_amount: ShareAmount::from_whole(1).unwrap(),
            provenance: pe_copy_signal_engine::TradeProvenance::RestPoll,
            pre_bucket_action: LeaderAction::Entry,
            reconstruction_quality: pe_core_types::ReconstructionQuality::new(100).unwrap(),
            action_confidence_ppm: ProbabilityPpm(1_000_000),
            gate_result: "admitted".to_owned(),
            applied_configuration_hash: applied_configuration.canonical_hash(),
            applied_configuration,
            frozen_basis: crate::bucket_commit::FrozenDecisionBasis {
                win_rate_p: Probability::new(dec!(0.6)).unwrap(),
                bankroll: dec!(100),
            },
            decision_inputs: serde_json::json!({
                "fixed_end": source_epoch,
                "pages": [page_evidence],
            }),
        };
        let terminal = crate::decision_replay::TerminalDispositionEvidence::no_copy("post_seal");
        let terminal_disposition = terminal.disposition.clone();
        let post_commit_inputs_json =
            crate::decision_replay::DecisionEvidenceAccumulator::historical(&continuation)
                .render(
                    crate::decision_replay::AuthorityEvidence::not_read("post_seal"),
                    terminal,
                )
                .unwrap();
        let frozen_inputs_json =
            serde_json::to_string(&crate::bucket_commit::DecisionContinuationV3::new(
                continuation,
                None,
                vec![crate::bucket_commit::PageOccurrence {
                    request_url,
                    raw_hash,
                    receipt: late_receipt,
                }],
                None,
            ))
            .unwrap();
        let connection = rusqlite::Connection::open(&paper_state).unwrap();
        connection
            .execute(
                "INSERT INTO decision_pending
                    (source_trade_id, semantic_revision, wallet_hex, source_epoch,
                     frozen_inputs_json, post_commit_inputs_json, state, terminal_disposition,
                     updated_at_unix)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6, 'terminal', ?7, ?8)",
                rusqlite::params![
                    source_trade_id.0,
                    "semantic-v3",
                    decision_wallet.to_string(),
                    cutoff_unix - 1,
                    frozen_inputs_json,
                    post_commit_inputs_json,
                    terminal_disposition,
                    cutoff_unix + 2,
                ],
            )
            .unwrap();

        let after = verify_qualification(&options).await.unwrap();
        assert_eq!(before, after);
        assert_eq!(after.replay.decisions, 0);
    }

    /// PASS: successful and failed attempts inside one millisecond, the final fresh millisecond,
    /// and the exact TTL boundary retain the runtime classifier's outcome after receipt-bound
    /// evidence is reconstructed by qualification.
    #[tokio::test]
    async fn strict_price_millisecond_outcomes_round_trip_through_qualification() {
        const OBSERVED_NS: i128 = 100_000_900_000;
        const SAME_MILLISECOND_EVALUATED_NS: i128 = 100_000_950_000;
        const LAST_FRESH_EVALUATED_NS: i128 = 159_999_950_000;
        const STALE_BOUNDARY_EVALUATED_NS: i128 = 160_000_000_000;

        let market = MarketId(VenueMarketId("condition-millisecond".to_owned()));
        let position = PaperPositionRow {
            market_id: market.clone(),
            outcome_id: OutcomeId(0),
            long: ShareAmount::from_atomic(1_000_000),
            short: ShareAmount::ZERO,
        };
        let request_url = format!(
            "https://offline.invalid/markets?condition_ids={market}&limit={GAMMA_BATCH_LIMIT_PARAM}"
        );
        let raw =
            br#"[{"conditionId":"condition-millisecond","outcomePrices":"[\"0.4\",\"0.6\"]"}]"#;
        let observed_ms = i64::try_from(OBSERVED_NS.div_euclid(1_000_000)).unwrap();

        for (label, page_succeeded, evaluated_ns, expected_error) in [
            (
                "successful_same_millisecond",
                true,
                SAME_MILLISECOND_EVALUATED_NS,
                None,
            ),
            (
                "failed_same_millisecond",
                false,
                SAME_MILLISECOND_EVALUATED_NS,
                Some(RiskInputsUnavailable::PriceMissing),
            ),
            (
                "last_fresh_millisecond",
                true,
                LAST_FRESH_EVALUATED_NS,
                None,
            ),
            (
                "exact_ttl_boundary",
                true,
                STALE_BOUNDARY_EVALUATED_NS,
                Some(RiskInputsUnavailable::PriceStale),
            ),
        ] {
            let receipt = test_receipt(2_000);
            let evaluated_ms = i64::try_from(evaluated_ns.div_euclid(1_000_000)).unwrap();
            let mut runtime_entries = HashMap::new();
            if page_succeeded {
                runtime_entries.insert(
                    market.clone(),
                    StrictPriceInput {
                        strict_mids: Some(vec![
                            Price::new(dec!(0.4)).unwrap(),
                            Price::new(dec!(0.6)).unwrap(),
                        ]),
                        observed_at_unix_ms: i128::from(observed_ms),
                        receipt,
                        conflicting: false,
                    },
                );
            }
            let runtime = classify_strict_prices(
                &[MarketOutcomeId::new(market.clone(), OutcomeId(0))],
                i128::from(evaluated_ms),
                &runtime_entries,
            );
            let payload = if page_succeeded {
                gamma_price_page_record(&request_url, observed_ms, raw, true)
            } else {
                gamma_price_failure_record(&request_url, "transport unavailable")
            };
            let durable = source_observation(
                receipt.sequence.0,
                observed_ms,
                GAMMA_MARKETS_SOURCE_ID,
                GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION,
                GAMMA_PRICE_ATTEMPT_PARSER_VERSION,
                &payload,
            );
            let source = BTreeMap::from([(receipt.sequence.0, durable)]);
            let replay = replayed_risk_prices(
                &[receipt],
                evaluated_ms,
                std::slice::from_ref(&position),
                &source,
            )
            .await;

            match expected_error {
                None => {
                    assert!(runtime.is_ok(), "{label}: {runtime:?}");
                    assert!(replay.is_ok(), "{label}: {replay:?}");
                    let runtime = runtime.unwrap();
                    let replay = replay.unwrap();
                    assert_eq!(
                        runtime.get(&(market.to_string(), 0)).map(|row| row.price),
                        replay.get(&(market.clone(), OutcomeId(0))).copied(),
                        "{label}"
                    );
                }
                Some(expected) => {
                    assert_eq!(runtime.unwrap_err(), expected, "{label}");
                    assert!(
                        matches!(replay, Err(RiskPriceReplayError::Unavailable(actual)) if actual == expected),
                        "{label}: {replay:?}"
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn risk_prices_require_exact_causal_gamma_receipts() {
        let receipt = AppendReceipt {
            sequence: EventSeq(3),
            this_hash: blake3::hash(b"gamma-risk-price"),
        };
        let market = MarketId(VenueMarketId("condition-a".to_owned()));
        let position = PaperPositionRow {
            market_id: market.clone(),
            outcome_id: OutcomeId(1),
            long: ShareAmount::from_atomic(1_000_000),
            short: ShareAmount::ZERO,
        };
        let raw = br#"[{"conditionId":"condition-a","outcomePrices":"[\"0.4\",\"0.6\"]"}]"#;
        let request_url = format!(
            "https://offline.invalid/markets?condition_ids=condition-a&limit={GAMMA_BATCH_LIMIT_PARAM}"
        );
        let observation = SourceObservation {
            receipt,
            observed_at: SourceTimestamp(
                OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap(),
            ),
            received_at: ReceivedAt(OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap()),
            received_unix_ms: 1_700_000_000_000,
            source_id: GAMMA_MARKETS_SOURCE_ID.to_owned(),
            schema_version: GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION,
            parser_version: GAMMA_PRICE_ATTEMPT_PARSER_VERSION,
            content_type: ContentType::Json,
            payload: gamma_price_page_record(&request_url, 1_700_000_000_000, raw, true),
        };
        let source = BTreeMap::from([(receipt.sequence.0, observation.clone())]);
        let prices = replayed_risk_prices(
            &[receipt],
            observation.received_unix_ms + 59_999,
            std::slice::from_ref(&position),
            &source,
        )
        .await
        .unwrap();
        assert_eq!(
            prices.get(&(market.clone(), OutcomeId(1))),
            Some(&Price::new(dec!(0.6)).unwrap())
        );

        let repeated_receipt = AppendReceipt {
            sequence: EventSeq(4),
            this_hash: blake3::hash(b"gamma-risk-price-repeat"),
        };
        let mut repeated_source = source.clone();
        repeated_source.insert(
            repeated_receipt.sequence.0,
            SourceObservation {
                receipt: repeated_receipt,
                ..observation.clone()
            },
        );
        let repeated_prices = replayed_risk_prices(
            &[receipt, repeated_receipt],
            observation.received_unix_ms + 59_999,
            std::slice::from_ref(&position),
            &repeated_source,
        )
        .await
        .unwrap();
        assert_eq!(
            repeated_prices.get(&(market.clone(), OutcomeId(1))),
            Some(&Price::new(dec!(0.6)).unwrap())
        );

        assert!(
            replayed_risk_prices(
                &[receipt],
                observation.received_unix_ms + 60_000,
                std::slice::from_ref(&position),
                &source,
            )
            .await
            .is_err()
        );

        let wrong_receipt = AppendReceipt {
            sequence: receipt.sequence,
            this_hash: blake3::hash(b"tampered"),
        };
        assert!(
            replayed_risk_prices(
                &[wrong_receipt],
                observation.received_unix_ms,
                &[position],
                &source,
            )
            .await
            .is_err()
        );
    }

    #[tokio::test]
    async fn qualification_replays_selected_closed_current_prices() {
        let market = MarketId(VenueMarketId("condition-closed".to_owned()));
        let position = PaperPositionRow {
            market_id: market.clone(),
            outcome_id: OutcomeId(0),
            long: ShareAmount::from_whole(1).unwrap(),
            short: ShareAmount::ZERO,
        };
        let url = format!(
            "https://offline.invalid/markets?condition_ids={market}&closed=true&limit={GAMMA_BATCH_LIMIT_PARAM}"
        );
        let payload = gamma_price_page_record(&url, 100_000, br#"[{"conditionId":"condition-closed","closed":true,"outcomePrices":"[\"0.0005\",\"0.9995\"]"}]"#, true);
        let observation = source_observation(
            2,
            100_000,
            GAMMA_MARKETS_SOURCE_ID,
            GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION,
            GAMMA_PRICE_ATTEMPT_PARSER_VERSION,
            &payload,
        );
        let receipt = observation.receipt;
        let prices = replayed_risk_prices(
            &[receipt],
            100_000,
            &[position],
            &BTreeMap::from([(2, observation)]),
        )
        .await
        .unwrap();
        assert_eq!(
            prices[&(market, OutcomeId(0))],
            Price::new(dec!(0.0005)).unwrap()
        );
    }

    /// PASS: two selected pages that both carry a market (an older open batch and a newer closed
    /// fallback) replay each market from its newest page, as acquisition selected it.
    #[tokio::test]
    async fn qualification_replays_each_market_from_its_newest_selected_page() {
        let position = |market: &str| PaperPositionRow {
            market_id: MarketId(VenueMarketId(market.to_owned())),
            outcome_id: OutcomeId(0),
            long: ShareAmount::from_whole(1).unwrap(),
            short: ShareAmount::ZERO,
        };
        let open_url = format!(
            "https://offline.invalid/markets?condition_ids=0xa&condition_ids=0xb&limit={GAMMA_BATCH_LIMIT_PARAM}"
        );
        let closed_url = format!(
            "https://offline.invalid/markets?condition_ids=0xb&closed=true&limit={GAMMA_BATCH_LIMIT_PARAM}"
        );
        let open = source_observation(
            2,
            100_000,
            GAMMA_MARKETS_SOURCE_ID,
            GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION,
            GAMMA_PRICE_ATTEMPT_PARSER_VERSION,
            &gamma_price_page_record(&open_url, 100_000, br#"[{"conditionId":"0xa","outcomePrices":"[\"0.4\",\"0.6\"]"},{"conditionId":"0xb","outcomePrices":"[\"0.5\",\"0.5\"]"}]"#, true),
        );
        let closed = source_observation(
            4,
            100_000,
            GAMMA_MARKETS_SOURCE_ID,
            GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION,
            GAMMA_PRICE_ATTEMPT_PARSER_VERSION,
            &gamma_price_page_record(
                &closed_url,
                100_000,
                br#"[{"conditionId":"0xb","closed":true,"outcomePrices":"[\"1\",\"0\"]"}]"#,
                true,
            ),
        );
        let receipts = [open.receipt, closed.receipt];
        let prices = replayed_risk_prices(
            &receipts,
            100_000,
            &[position("0xa"), position("0xb")],
            &BTreeMap::from([(2, open), (4, closed)]),
        )
        .await
        .unwrap();
        assert_eq!(
            prices[&(MarketId(VenueMarketId("0xa".to_owned())), OutcomeId(0))],
            Price::new(dec!(0.4)).unwrap()
        );
        assert_eq!(
            prices[&(MarketId(VenueMarketId("0xb".to_owned())), OutcomeId(0))],
            Price::new(dec!(1)).unwrap()
        );
    }

    /// PASS: a selected page's extra row for a market it did not request is not that market's
    /// price; the market replays from the page that requested it.
    #[tokio::test]
    async fn qualification_ignores_unrequested_rows_in_selected_pages() {
        let position = |market: &str| PaperPositionRow {
            market_id: MarketId(VenueMarketId(market.to_owned())),
            outcome_id: OutcomeId(0),
            long: ShareAmount::from_whole(1).unwrap(),
            short: ShareAmount::ZERO,
        };
        let b_url = format!(
            "https://offline.invalid/markets?condition_ids=0xb&limit={GAMMA_BATCH_LIMIT_PARAM}"
        );
        let a_url = format!(
            "https://offline.invalid/markets?condition_ids=0xa&limit={GAMMA_BATCH_LIMIT_PARAM}"
        );
        let b_page = source_observation(
            2,
            100_000,
            GAMMA_MARKETS_SOURCE_ID,
            GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION,
            GAMMA_PRICE_ATTEMPT_PARSER_VERSION,
            &gamma_price_page_record(
                &b_url,
                100_000,
                br#"[{"conditionId":"0xb","outcomePrices":"[\"0.5\",\"0.5\"]"}]"#,
                true,
            ),
        );
        let a_page = source_observation(
            4,
            100_000,
            GAMMA_MARKETS_SOURCE_ID,
            GAMMA_PRICE_ATTEMPT_SCHEMA_VERSION,
            GAMMA_PRICE_ATTEMPT_PARSER_VERSION,
            &gamma_price_page_record(&a_url, 100_000, br#"[{"conditionId":"0xa","outcomePrices":"[\"0.4\",\"0.6\"]"},{"conditionId":"0xb","outcomePrices":"[\"0.9\",\"0.1\"]"}]"#, true),
        );
        let receipts = [b_page.receipt, a_page.receipt];
        let prices = replayed_risk_prices(
            &receipts,
            100_000,
            &[position("0xa"), position("0xb")],
            &BTreeMap::from([(2, b_page), (4, a_page)]),
        )
        .await
        .unwrap();
        assert_eq!(
            prices[&(MarketId(VenueMarketId("0xb".to_owned())), OutcomeId(0))],
            Price::new(dec!(0.5)).unwrap()
        );
    }

    #[tokio::test]
    async fn qualification_mark_replays_both_rules_and_authenticates_closure() {
        let cutoff = 1_790_985_600;
        let condition = "0x50365ef0731cfa26e35d89b66a91bca5ef1ee8090b02d1ced099acc738868e87";
        let token = "27556300168112004153063282106116891181228462668915873615116883805553394180154";
        let financial = CausalFinancialState {
            token_by_position: HashMap::from([((condition.to_owned(), 0), token.to_owned())]),
            cash: dec!(99),
            positions: vec![OpenPosition {
                condition_id: condition.to_owned(),
                market_id: condition.to_owned(),
                outcome_index: 0,
                shares_atomic: 2_000_000,
            }],
            last_completed: Some(EventSeq(10)),
            completed_prepared: HashSet::from([EventSeq(10)]),
            closed_fill_final_conditions: HashMap::new(),
        };
        for closed in [false, true] {
            let value = if closed { dec!(0.0005) } else { dec!(0.4) };
            let history = if closed {
                include_bytes!("../tests/fixtures/london_closed_mark/prices_history_13d.json")
                    .to_vec()
            } else {
                format!(r#"{{"history":[{{"t":{},"p":0.4}}]}}"#, cutoff - 60).into_bytes()
            };
            let boundary = source_observation(
                1,
                cutoff * 1_000,
                "pe-service.boundary",
                1,
                1,
                &serde_json::to_vec(
                    &serde_json::json!({"kind":"daily_boundary","cutoff_unix":cutoff}),
                )
                .unwrap(),
            );
            let closure = source_observation(
                3,
                cutoff * 1_000 + 1_000,
                GAMMA_MARKETS_SOURCE_ID,
                GAMMA_MARKETS_SCHEMA_VERSION,
                GAMMA_MARKETS_PARSER_VERSION,
                include_bytes!("../tests/fixtures/london_closed_mark/gamma_closed.json"),
            );
            let history = source_observation(
                4,
                cutoff * 1_000 + 2_000,
                "pe-service.clob-prices-history",
                1,
                1,
                &history,
            );
            let mark = PortfolioMark {
                boundary_receipt: boundary.receipt,
                cutoff_unix: cutoff,
                source_tail: TailBinding {
                    physical_tail: 0,
                    last_sequence: Some(history.receipt.sequence),
                    last_hash: history.receipt.this_hash.to_hex().to_string(),
                },
                financial_prefix_seq: financial.last_completed,
                prices: vec![crate::paper_recovery::PaperMarkPrice {
                    market_id: condition.to_owned(),
                    outcome_id: 0,
                    price: Some(Price::new(value).unwrap()),
                    sample_unix: Some(if closed { 1_790_985_077 } else { cutoff - 60 }),
                    receipt: Some(history.receipt),
                    closure_receipt: closed.then_some(closure.receipt),
                    invalid: None,
                }],
                cash: financial.cash,
                equity: financial.cash + dec!(2) * value,
                invalid: None,
            };
            let mut source = BTreeMap::from([(1, boundary), (3, closure), (4, history)]);
            assert_eq!(
                verify_mark(&mark, &financial, &source)
                    .await
                    .unwrap()
                    .equity,
                mark.equity
            );
            if closed {
                let mut legacy = mark.clone();
                legacy.prices[0].closure_receipt = None;
                assert!(verify_mark(&legacy, &financial, &source).await.is_err());
                let mut invalid = mark.clone();
                invalid.prices[0].closure_receipt = Some(test_receipt(100));
                assert!(verify_mark(&invalid, &financial, &source).await.is_err());
                for mutation in ["open", "later", "unknown", "wrong_condition"] {
                    let mut row: serde_json::Value = serde_json::from_slice(include_bytes!(
                        "../tests/fixtures/london_closed_mark/gamma_closed.json"
                    ))
                    .unwrap();
                    match mutation {
                        "open" => row[0]["closed"] = serde_json::json!(false),
                        "later" => {
                            row[0]["closedTime"] = serde_json::json!("2026-10-03 00:00:01+00")
                        }
                        "unknown" => row[0]["closedTime"] = serde_json::Value::Null,
                        _ => row[0]["conditionId"] = serde_json::json!("other"),
                    }
                    source.get_mut(&3).unwrap().payload = serde_json::to_vec(&row).unwrap();
                    assert!(
                        verify_mark(&mark, &financial, &source).await.is_err(),
                        "{mutation}"
                    );
                }
            }
        }
    }

    fn financial_era_live_source_fixture(root: &Path) -> (FinancialEraManifest, ServiceConfig) {
        let paper_log = root.join("paper.log");
        let source_log = root.join("source.log");
        let live_journal = root.join("live_journal.log");
        let paper_state = root.join("paper.db");
        let status_path = root.join("status.json");
        drop(Writer::open(&paper_log).unwrap());
        drop(PaperStateDb::open(&paper_state).unwrap());
        let mut source_writer = Writer::open(&source_log).unwrap();
        let journal = LiveJournal::open(&live_journal).unwrap();
        let account_id = AccountId::new("live-a").unwrap();
        let binding = pe_execution_core::CredentialBindingIdentity {
            version: 1,
            key_id: "key".to_owned(),
        };
        let observed_at = OffsetDateTime::from_unix_timestamp(1).unwrap();
        let account_state = authenticated_boundary_state(&account_id, &binding, observed_at);
        let mut baseline = boundary_baseline(&account_id, &binding, &account_state, 1);
        let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut baseline else {
            unreachable!();
        };
        mark.venue_position_evidence =
            append_empty_position_sources(&mut source_writer, &mark.account_binding, observed_at);
        journal.append(account_id, observed_at, baseline).unwrap();
        drop(journal);
        drop(source_writer);
        fs::write(
            &status_path,
            br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[{"account_id":"live-a","requested_live_mode":"off","effective_live_mode":"off","armed":false}]}}"#,
        )
        .unwrap();
        let config = ServiceConfig {
            event_log_path: paper_log.clone(),
            source_event_log_path: source_log.clone(),
            paper_state_db_path: paper_state.clone(),
            status_path,
            ..ServiceConfig::default()
        };
        let manifest = FinancialEraManifest {
            kind: FINANCIAL_ERA_KIND.to_owned(),
            state: "prepared".to_owned(),
            activation_id: "act-545".to_owned(),
            predecessor_start: None,
            generation: "g557".to_owned(),
            fresh_bankroll: CollateralAmount::from_decimal_exact(dec!(100)).unwrap(),
            target_revision: "1".repeat(40),
            artifact_blake3: "a".repeat(64),
            static_config_hash: "b".repeat(64),
            ranking_batch_id: 545,
            membership: Vec::new(),
            schema_version: 3,
            parser_version: 1,
            financial_semantic_version: 1,
            start_unix: 1_700_000_000,
            paths: FinancialEraPaths {
                paper_log,
                source_log,
                live_journal,
                paper_state,
            },
            old_artifact_sha256: "d".repeat(64),
            target_artifact_sha256: "e".repeat(64),
            old_config_sha256: "f".repeat(64),
            target_config_sha256: "0".repeat(64),
            old_environment_sha256: "1".repeat(64),
            target_environment_sha256: "2".repeat(64),
            preparation: None,
            stop_invoked: false,
            service_was_active: None,
            backup: None,
            remote_census: None,
            guarded_logs: None,
            start_receipt: None,
            started_unix: None,
        };
        (manifest, config)
    }

    fn append_partial_source_frame(path: &Path) {
        use std::io::Write as _;

        let (offset, _, _) = Reader::replay_with_offsets(path)
            .unwrap()
            .last()
            .unwrap()
            .unwrap();
        let bytes = fs::read(path).unwrap();
        let last_frame = &bytes[usize::try_from(offset).unwrap()..];
        assert!(last_frame.len() > 8);
        let mut file = fs::OpenOptions::new().append(true).open(path).unwrap();
        file.write_all(&last_frame[..last_frame.len() / 2]).unwrap();
        file.sync_all().unwrap();
    }

    fn append_unreferenced_source_frames(path: &Path, count: usize) {
        let mut writer = Writer::open(path).unwrap();
        for _ in 0..count {
            writer
                .append(EnvelopeIn {
                    source_id: SourceId("unreferenced".to_owned()),
                    schema_version: 1,
                    parser_version: 1,
                    observed_at: SourceTimestamp(OffsetDateTime::UNIX_EPOCH),
                    received_at: ReceivedAt(OffsetDateTime::UNIX_EPOCH),
                    content_type: ContentType::Json,
                    payload: vec![b' '; 16_384],
                })
                .unwrap();
        }
        writer.sync().unwrap();
    }

    /// Give the fixture the offline authority inputs `validate_financial_target_config` requires,
    /// and write the exported Financial15 rows the preflight reads.
    fn preflight_fixture(root: &Path) -> (FinancialEraManifest, ServiceConfig, PathBuf) {
        let (mut manifest, mut config) = financial_era_live_source_fixture(root);
        // #628: one valid member, so the membership-proof gate has something to prove. Same rows
        // as `initial_membership_proof_does_not_read_current_projection`.
        let member = WalletAddress([42; 20]);
        let at = manifest.start_unix;
        let state = PaperStateDb::open(&manifest.paths.paper_state).unwrap();
        state
            .record_reconciled_history_status(&pe_paper_state::WalletHistoryStatusRecord {
                wallet: member,
                complete: true,
                proof_json: "{\"complete\":true}".to_owned(),
                updated_at_unix: at,
            })
            .unwrap();
        state.seed_cursors_if_absent(&[(member, at)]).unwrap();
        state
            .install_anchors(&[pe_paper_state::AnchorInstallRecord {
                repaired_history: Vec::new(),
                expected_fence: None,
                history_status: None,
                wallet: member,
                balances: Vec::new(),
                activity_cutoff_unix: at,
                anchored_at_unix: at,
                ledger_hash_after: "ledger".to_owned(),
                positions_proof_hash: "positions".to_owned(),
                activity_bounds_json: "[]".to_owned(),
                source_log_generation: "g557".to_owned(),
                proof_json: "{\"anchor\":1}".to_owned(),
                recorded_at_unix: at,
            }])
            .unwrap();
        drop(state);
        manifest.membership = vec![member];
        config.supabase_authoritative = true;
        config.supabase_url = "https://example.invalid".to_owned();
        config.supabase_secret_key = "service-role".to_owned();
        let manifest_path = root.join("manifest.json");
        fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        let rows_path = root.join("rows.json");
        fs::write(
            &rows_path,
            serde_json::to_vec(&financial_config_rows()).unwrap(),
        )
        .unwrap();
        (manifest, config, manifest_path)
    }

    fn run_preflight(root: &Path, config: &ServiceConfig) -> Result<String, QualificationError> {
        run_financial_era(
            FinancialEraCommand::Preflight,
            &root.join("manifest.json"),
            config,
            Some(&root.join("rows.json")),
        )
    }

    /// #618, #628. The preflight must cover exactly the five gate groups that are valid against a running
    /// service, and NOT the journal, source-log or paper-state gates — those assert on a tail that
    /// is still moving while the service runs.
    ///
    /// Proof by absence rather than by corruption: a corrupted source log would still be passed by
    /// an implementation that read the live journal but not the source log. Here every file the
    /// preflight is forbidden to touch is *deleted* while the manifest still names it.
    /// PASS: the preflight succeeds anyway.
    /// FAIL: it touched something outside its five groups.
    #[test]
    fn preflight_reads_the_paper_state_but_never_scans_a_log() {
        let temp = tempfile::tempdir().unwrap();
        let (manifest, config, _) = preflight_fixture(temp.path());
        // #628: the preflight gained a fifth gate -- the membership proof -- so it now reads the
        // paper state. What must STILL hold is that it scans no LOG: that is what keeps it a
        // seconds-long answer, and what lets it run before the stop instead of 95 minutes after.
        for forbidden in [
            &manifest.paths.paper_log,
            &manifest.paths.source_log,
            &manifest.paths.live_journal,
        ] {
            fs::remove_file(forbidden).unwrap();
            assert!(!forbidden.exists());
        }
        let report = run_preflight(temp.path(), &config).expect("preflight must not read the logs");
        let report: serde_json::Value = serde_json::from_str(&report).unwrap();
        assert_eq!(
            report["gates"],
            serde_json::json!([
                "financial_manifest",
                "financial_target_config",
                "financial15_config_rows",
                "live_status_posture",
                "membership_proof",
            ])
        );
        assert_eq!(report["live_accounts"], 1);

        // The gate must be load-bearing for the exact defect that cost attempt 16 its 100 minutes:
        // a member whose current position validation is gone. Everything else about the fixture
        // stays valid, so only the membership gate can refuse -- and it has to say so.
        let member = manifest.membership[0];
        let connection = rusqlite::Connection::open(&manifest.paths.paper_state).unwrap();
        connection
            .execute(
                "DELETE FROM position_validations WHERE wallet_hex = ?1",
                [member.to_string()],
            )
            .unwrap();
        let refusal = run_preflight(temp.path(), &config)
            .expect_err("a member without a validation row must refuse")
            .to_string();
        assert!(
            refusal.contains(&format!(
                "membership proof lacks a current position validation for {member}"
            )),
            "{refusal}"
        );
        // Restoring the row (the values the anchor install wrote) re-admits the fixture: the
        // refusal was that row and nothing else.
        connection
            .execute(
                "INSERT INTO position_validations VALUES (?1, 'ledger', 'positions', '[]', 'g557', \
                 '{\"anchor\":1}', ?2)",
                rusqlite::params![member.to_string(), manifest.start_unix],
            )
            .unwrap();
        drop(connection);
        run_preflight(temp.path(), &config).expect("the repaired row re-admits the fixture");

        // ...and prepare, which reads the logs too, refuses on the same fixture -- with the paper
        // state intact, so only the missing logs can be the cause. Without this the log deletions
        // above could pass simply because the files were never load-bearing.
        assert!(
            run_financial_era(
                FinancialEraCommand::Prepare,
                &temp.path().join("manifest.json"),
                &config,
                Some(&temp.path().join("rows.json")),
            )
            .is_err(),
            "prepare must still depend on the logs the preflight ignores"
        );
    }

    /// #618. Each promised gate must have its own refusal: a fixture that is valid everywhere else
    /// cannot detect an omitted gate.
    #[test]
    fn preflight_refuses_on_each_of_its_four_gate_groups() {
        // 1. manifest group — configured paths differ from the manifest's.
        let temp = tempfile::tempdir().unwrap();
        let (_, mut config, _) = preflight_fixture(temp.path());
        let moved = config.source_event_log_path.with_extension("moved");
        fs::rename(&config.source_event_log_path, &moved).unwrap();
        config.source_event_log_path = moved;
        assert!(
            run_preflight(temp.path(), &config).is_err(),
            "a manifest/config path mismatch must refuse"
        );

        // 2. target-config group — the offline authority inputs are the whole point of the gate.
        let temp = tempfile::tempdir().unwrap();
        let (_, mut config, _) = preflight_fixture(temp.path());
        config.supabase_secret_key = String::new();
        assert!(
            run_preflight(temp.path(), &config).is_err(),
            "a credential-less target config must refuse"
        );

        // 3. Financial15 rows group — syntactically valid JSON, semantically forbidden content.
        let temp = tempfile::tempdir().unwrap();
        let (_, config, _) = preflight_fixture(temp.path());
        let mut rows = financial_config_rows();
        rows.push(ConfigRow {
            key: RISK_HALT_RELEASE_HASH_KEY.to_owned(),
            value: "c".repeat(64),
            value_type: "text".to_owned(),
        });
        fs::write(
            temp.path().join("rows.json"),
            serde_json::to_vec(&rows).unwrap(),
        )
        .unwrap();
        assert!(
            run_preflight(temp.path(), &config).is_err(),
            "the incident-only risk halt release must refuse"
        );

        // 4. live-status group — the #618 gate itself.
        let temp = tempfile::tempdir().unwrap();
        let (_, config, _) = preflight_fixture(temp.path());
        fs::write(
            &config.status_path,
            br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":true,"accounts":[]}}"#,
        )
        .unwrap();
        assert!(
            run_preflight(temp.path(), &config).is_err(),
            "a stale live snapshot must refuse"
        );
    }

    /// #618. Every live-status refusal the post-stop preparation makes, the preflight makes too —
    /// that equivalence is what lets the driver trust an earlier observation.
    #[test]
    fn preflight_live_status_refusals_match_preparation() {
        let dirty = [
            (
                "stale",
                &br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":true,"accounts":[]}}"#[..],
            ),
            (
                "pending dispatch work",
                &br#"{"live":{"pending_dispatch_seeds":1,"ready_dispatch_seeds":0,"stale":false,"accounts":[]}}"#[..],
            ),
            (
                "ready dispatch work",
                &br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":2,"stale":false,"accounts":[]}}"#[..],
            ),
            ("absent live block", &br#"{}"#[..]),
            ("malformed json", &b"{not json"[..]),
            (
                "absent accounts array",
                &br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false}}"#[..],
            ),
            (
                "requested mode on",
                &br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[{"account_id":"live-a","requested_live_mode":"on","effective_live_mode":"off","armed":false}]}}"#[..],
            ),
            (
                "effective mode on",
                &br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[{"account_id":"live-a","requested_live_mode":"off","effective_live_mode":"on","armed":false}]}}"#[..],
            ),
            (
                "armed",
                &br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[{"account_id":"live-a","requested_live_mode":"off","effective_live_mode":"off","armed":true}]}}"#[..],
            ),
            (
                "duplicate account id",
                &br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[{"account_id":"live-a","requested_live_mode":"off","effective_live_mode":"off","armed":false},{"account_id":"live-a","requested_live_mode":"off","effective_live_mode":"off","armed":false}]}}"#[..],
            ),
            (
                "non-canonical account id",
                &br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[{"account_id":"LIVE A","requested_live_mode":"off","effective_live_mode":"off","armed":false}]}}"#[..],
            ),
        ];
        for (name, status) in dirty {
            let temp = tempfile::tempdir().unwrap();
            let (_, config, _) = preflight_fixture(temp.path());
            fs::write(&config.status_path, status).unwrap();
            let preflight = run_preflight(temp.path(), &config);
            assert!(preflight.is_err(), "{name}: preflight must refuse");
            let prepared = run_financial_era(
                FinancialEraCommand::Prepare,
                &temp.path().join("manifest.json"),
                &config,
                Some(&temp.path().join("rows.json")),
            );
            assert!(prepared.is_err(), "{name}: prepare must refuse too");
        }
    }

    /// #618. The preflight needs the exported rows exactly as prepare does; an absent or malformed
    /// export is evidence it cannot do without.
    #[test]
    fn preflight_requires_the_exported_financial15_rows() {
        let temp = tempfile::tempdir().unwrap();
        let (_, config, manifest_path) = preflight_fixture(temp.path());
        assert!(
            run_financial_era(
                FinancialEraCommand::Preflight,
                &manifest_path,
                &config,
                None
            )
            .is_err(),
            "an absent rows argument must refuse"
        );
        fs::write(temp.path().join("rows.json"), b"{not json").unwrap();
        assert!(
            run_preflight(temp.path(), &config).is_err(),
            "a malformed rows export must refuse"
        );
    }

    #[test]
    fn financial_live_posture_retains_only_selected_sources_across_accounts() {
        let temp = tempfile::tempdir().unwrap();
        let (manifest, config) = financial_era_live_source_fixture(temp.path());
        let paths = &manifest.paths;
        let account_a = AccountId::new("live-a").unwrap();
        let account_b = AccountId::new("live-b").unwrap();
        let binding = pe_execution_core::CredentialBindingIdentity {
            version: 1,
            key_id: "key-b".to_owned(),
        };
        let observed_at = OffsetDateTime::from_unix_timestamp(1).unwrap();
        let account_state = authenticated_boundary_state(&account_b, &binding, observed_at);
        let mut baseline = boundary_baseline(&account_b, &binding, &account_state, 1);
        let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut baseline else {
            unreachable!();
        };
        let mut writer = Writer::open(&paths.source_log).unwrap();
        mark.venue_position_evidence =
            append_empty_position_sources(&mut writer, &mark.account_binding, observed_at);
        drop(writer);
        let journal = LiveJournal::open(&paths.live_journal).unwrap();
        journal
            .append(account_b.clone(), observed_at, baseline)
            .unwrap();
        drop(journal);
        // Status names only A; B must be discovered from the journal.
        let live_binding = LiveJournal::verified_tail(&paths.live_journal).unwrap();
        let expected_sources = Reader::replay(&paths.source_log)
            .unwrap()
            .map(|item| item.unwrap().1)
            .collect::<Vec<_>>();
        assert_eq!(expected_sources.len(), 4);
        let expected_keys = expected_sources
            .iter()
            .map(|source| (source.seq, source.this_hash))
            .collect::<HashSet<_>>();
        let expected_bytes = expected_sources
            .iter()
            .map(|source| source.payload.len())
            .sum::<usize>();
        let mut receipts = HashSet::new();
        for account_id in [account_a, account_b] {
            let events =
                pe_execution_core::replay_account(&paths.live_journal, &account_id).unwrap();
            let selected = crate::live_fanout::projection_source_receipts(&account_id, &events);
            assert_eq!(selected.len(), 2);
            receipts.extend(selected);
        }
        assert_eq!(receipts, expected_keys);

        for unreferenced_frames in [0, 4, 64] {
            append_unreferenced_source_frames(&paths.source_log, unreferenced_frames);
            let prefix = Scanner::inspect(&paths.source_log).unwrap().verified_tail;
            let retained = retain_live_preparation_sources(&prefix, &receipts).unwrap();
            assert_eq!(retained, expected_sources);
            assert_eq!(
                retained
                    .iter()
                    .map(|source| source.payload.len())
                    .sum::<usize>(),
                expected_bytes
            );
            assert!(retained.windows(2).all(|pair| pair[0].seq < pair[1].seq));
            assert_eq!(
                verify_live_preparation_posture(
                    &paths.live_journal,
                    &paths.source_log,
                    &config.status_path
                )
                .unwrap(),
                live_binding
            );
        }
        // Neither a matching sequence alone nor a matching hash alone may retain a payload.
        let mismatched_receipts = HashSet::from([
            (EventSeq(0), blake3::hash(b"wrong hash")),
            (EventSeq(4), expected_sources[0].this_hash),
        ]);
        let prefix = Scanner::inspect(&paths.source_log).unwrap().verified_tail;
        assert!(
            retain_live_preparation_sources(&prefix, &mismatched_receipts)
                .unwrap()
                .is_empty()
        );
    }

    #[test]
    fn financial_live_posture_empty_receipts_still_verify_source_prefix() {
        let temp = tempfile::tempdir().unwrap();
        let source_log = temp.path().join("source.log");
        let live_path = temp.path().join("live.log");
        let status_path = temp.path().join("status.json");
        drop(Writer::open(&source_log).unwrap());
        drop(LiveJournal::open(&live_path).unwrap());
        fs::write(
            &status_path,
            br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[{"account_id":"live-a","requested_live_mode":"off","effective_live_mode":"off","armed":false}]}}"#,
        ).unwrap();
        let account_id = AccountId::new("live-a").unwrap();
        let events = pe_execution_core::replay_account(&live_path, &account_id).unwrap();
        assert!(events.is_empty());
        let receipts = crate::live_fanout::projection_source_receipts(&account_id, &events);
        assert!(receipts.is_empty());
        let live_binding = LiveJournal::verified_tail(&live_path).unwrap();
        for unreferenced_frames in [0, 4, 64] {
            append_unreferenced_source_frames(&source_log, unreferenced_frames);
            let prefix = Scanner::inspect(&source_log).unwrap().verified_tail;
            assert!(
                retain_live_preparation_sources(&prefix, &receipts)
                    .unwrap()
                    .is_empty()
            );
            assert_eq!(
                verify_live_preparation_posture(&live_path, &source_log, &status_path).unwrap(),
                live_binding
            );
            let mut mismatched = prefix;
            mismatched.last_hash = blake3::hash(b"mismatched binding");
            assert!(matches!(
                retain_live_preparation_sources(&mismatched, &receipts),
                Err(QualificationError::InsufficientEvidence(reason))
                    if reason == "source prefix did not match its verified binding"
            ));
        }
        let (second_offset, _, _) = Reader::replay_with_offsets(&source_log)
            .unwrap()
            .nth(1)
            .unwrap()
            .unwrap();
        append_partial_source_frame(&source_log);
        let scan = Scanner::inspect(&source_log).unwrap();
        assert!(scan.incomplete_tail.is_some());
        assert!(
            retain_live_preparation_sources(&scan.verified_tail, &receipts)
                .unwrap()
                .is_empty()
        );
        let partial_bytes = fs::read(&source_log).unwrap();
        assert_eq!(
            verify_live_preparation_posture(&live_path, &source_log, &status_path).unwrap(),
            live_binding
        );
        assert_eq!(fs::read(&source_log).unwrap(), partial_bytes);
        let mut bytes = fs::read(&source_log).unwrap();
        bytes[usize::try_from(second_offset).unwrap() - 1] ^= 0xff;
        fs::write(&source_log, &bytes).unwrap();
        assert!(matches!(
            verify_live_preparation_posture(&live_path, &source_log, &status_path),
            Err(QualificationError::EventLog(
                pe_event_log::LogError::CrcMismatch { .. }
            ))
        ));
        assert_eq!(fs::read(&source_log).unwrap(), bytes);
    }

    #[test]
    fn financial_live_posture_accepts_partial_source_tail_with_unchanged_live_binding() {
        let temp = tempfile::tempdir().unwrap();
        let (manifest, config) = financial_era_live_source_fixture(temp.path());
        let paths = &manifest.paths;
        let live_binding = LiveJournal::verified_tail(&paths.live_journal).unwrap();
        assert_eq!(
            verify_live_preparation_posture(
                &paths.live_journal,
                &paths.source_log,
                &config.status_path,
            )
            .unwrap(),
            live_binding
        );
        let source_binding = Scanner::verify(&paths.source_log).unwrap();
        append_partial_source_frame(&paths.source_log);
        let scan = Scanner::inspect(&paths.source_log).unwrap();
        assert_eq!(scan.verified_tail, source_binding);
        assert!(scan.incomplete_tail.is_some());
        assert_eq!(
            verify_live_preparation_posture(
                &paths.live_journal,
                &paths.source_log,
                &config.status_path,
            )
            .unwrap(),
            live_binding
        );
    }

    #[test]
    fn financial_rollback_check_accepts_partial_source_tail_without_mutation() {
        let temp = tempfile::tempdir().unwrap();
        let (manifest, config) = financial_era_live_source_fixture(temp.path());
        let complete = rollback_check_financial_era(&manifest, &config).unwrap();
        assert_eq!(complete, r#"{"complete_start":false,"repaired":false}"#);
        append_partial_source_frame(&manifest.paths.source_log);
        let before = fs::read(&manifest.paths.source_log).unwrap();

        assert_eq!(
            rollback_check_financial_era(&manifest, &config).unwrap(),
            complete
        );
        assert_eq!(fs::read(&manifest.paths.source_log).unwrap(), before);
    }

    #[test]
    fn financial_prepare_rejects_partial_source_tail() {
        let temp = tempfile::tempdir().unwrap();
        let (manifest, config) = financial_era_live_source_fixture(temp.path());
        let rows = financial_config_rows();
        prepare_financial_era(&manifest, &config, &rows).unwrap();
        let prefix = Scanner::verify(&manifest.paths.source_log).unwrap();
        append_partial_source_frame(&manifest.paths.source_log);
        let before = fs::read(&manifest.paths.source_log).unwrap();

        assert!(matches!(
            prepare_financial_era(&manifest, &config, &rows),
            Err(QualificationError::EventLog(pe_event_log::LogError::Truncated {
                byte_offset, ..
            })) if byte_offset == prefix.physical_tail
        ));
        assert_eq!(fs::read(&manifest.paths.source_log).unwrap(), before);
    }

    #[test]
    fn financial_rollback_check_rejects_receipt_missing_from_partial_source_prefix() {
        let temp = tempfile::tempdir().unwrap();
        let (manifest, config) = financial_era_live_source_fixture(temp.path());
        rollback_check_financial_era(&manifest, &config).unwrap();
        let live_binding = LiveJournal::verified_tail(&manifest.paths.live_journal).unwrap();
        assert_eq!(
            verify_live_preparation_posture(
                &manifest.paths.live_journal,
                &manifest.paths.source_log,
                &config.status_path
            )
            .unwrap(),
            live_binding
        );
        let journal_before = fs::read(&manifest.paths.live_journal).unwrap();
        let account_id = AccountId::new("live-a").unwrap();
        let events =
            pe_execution_core::replay_account(&manifest.paths.live_journal, &account_id).unwrap();
        let LiveJournalPayload::AccountPortfolioMarked(mark) = &events[0].payload else {
            unreachable!();
        };
        assert_eq!(mark.venue_position_evidence.pages.len(), 2);
        let required_receipt = mark.venue_position_evidence.pages[1].receipt;
        let path = &manifest.paths.source_log;
        let frames = Reader::replay_with_offsets(path)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(frames.len(), 2);
        let (offset, missing_sequence, missing_envelope) = &frames[1];
        assert_eq!(
            (*missing_sequence, missing_envelope.this_hash),
            (required_receipt.sequence, required_receipt.this_hash)
        );
        let bytes = fs::read(path).unwrap();
        let offset = usize::try_from(*offset).unwrap();
        fs::write(path, &bytes[..offset + (bytes.len() - offset) / 2]).unwrap();
        let scan = Scanner::inspect(path).unwrap();
        assert_eq!(scan.verified_tail.last_sequence, Some(EventSeq(0)));
        assert_eq!(
            scan.incomplete_tail.unwrap().next_sequence,
            *missing_sequence
        );
        let mut prefix_sequences = Vec::new();
        assert_eq!(
            Scanner::walk_prefix(&scan.verified_tail, &mut |_, envelope| prefix_sequences
                .push(envelope.seq))
            .unwrap(),
            Some(scan.verified_tail)
        );
        assert_eq!(
            prefix_sequences,
            vec![mark.venue_position_evidence.pages[0].receipt.sequence]
        );
        assert!(!prefix_sequences.contains(missing_sequence));
        let before = fs::read(path).unwrap();

        assert!(matches!(
            verify_live_preparation_posture(&manifest.paths.live_journal, path, &config.status_path),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("retained complete-position evidence is missing, malformed, or inconsistent")
        ));
        assert!(matches!(
            rollback_check_financial_era(&manifest, &config),
            Err(QualificationError::InsufficientEvidence(reason))
                if reason.contains("retained complete-position evidence is missing, malformed, or inconsistent")
        ));
        assert_eq!(fs::read(path).unwrap(), before);
        assert_eq!(
            fs::read(&manifest.paths.live_journal).unwrap(),
            journal_before
        );
    }

    #[test]
    fn financial_rollback_check_rejects_interior_length_corruption() {
        let temp = tempfile::tempdir().unwrap();
        let (manifest, config) = financial_era_live_source_fixture(temp.path());
        let paths = &manifest.paths;
        // Leave all required baseline evidence before the damaged, unreferenced interior frame:
        // accepting a shorter prefix would otherwise still satisfy the projection reducer.
        append_unreferenced_source_frames(&paths.source_log, 3);
        rollback_check_financial_era(&manifest, &config).unwrap();
        let (offset, sequence, _) = Reader::replay_with_offsets(&paths.source_log)
            .unwrap()
            .nth(2)
            .unwrap()
            .unwrap();
        assert_eq!(sequence, EventSeq(2));
        let bytes = fs::read(&paths.source_log).unwrap();
        let frame_start = usize::try_from(offset).unwrap();
        // The oversized LEN runs the body read short; the four (remaining - 4 - k) values read the
        // body completely and run short by k bytes on the CRC. Every one must classify as
        // corruption, never as a repairable partial tail, and must leave both logs untouched.
        let pristine = bytes.clone();
        let remaining = bytes.len() - frame_start - 4;
        let mut corrupt_lens = vec![67_108_864_u32];
        corrupt_lens.extend((0..4_usize).map(|k| u32::try_from(remaining - k).unwrap()));
        for corrupt_len in corrupt_lens {
            let mut bytes = pristine.clone();
            assert!(bytes.len() < 67_108_864);
            bytes[frame_start..frame_start + 4].copy_from_slice(&corrupt_len.to_le_bytes());
            fs::write(&paths.source_log, &bytes).unwrap();
            let journal_before = fs::read(&paths.live_journal).unwrap();

            assert!(matches!(
                verify_live_preparation_posture(
                    &paths.live_journal,
                    &paths.source_log,
                    &config.status_path,
                ),
                Err(QualificationError::EventLog(pe_event_log::LogError::CrcMismatch {
                    at_seq: EventSeq(2), byte_offset,
                })) if byte_offset == offset
            ));
            assert!(matches!(
                rollback_check_financial_era(&manifest, &config),
                Err(QualificationError::EventLog(pe_event_log::LogError::CrcMismatch {
                    at_seq: EventSeq(2), byte_offset,
                })) if byte_offset == offset
            ));
            assert_eq!(fs::read(&paths.source_log).unwrap(), bytes);
            assert_eq!(fs::read(&paths.live_journal).unwrap(), journal_before);
        }
    }

    #[test]
    fn financial_rollback_check_rejects_interior_crc_damage_with_partial_source_tail() {
        let temp = tempfile::tempdir().unwrap();
        let (manifest, config) = financial_era_live_source_fixture(temp.path());
        rollback_check_financial_era(&manifest, &config).unwrap();
        let path = &manifest.paths.source_log;
        let (second_offset, _, _) = Reader::replay_with_offsets(path)
            .unwrap()
            .nth(1)
            .unwrap()
            .unwrap();
        append_partial_source_frame(path);
        let mut bytes = fs::read(path).unwrap();
        bytes[usize::try_from(second_offset).unwrap() - 1] ^= 0xff;
        fs::write(path, &bytes).unwrap();

        assert!(matches!(
            rollback_check_financial_era(&manifest, &config),
            Err(QualificationError::EventLog(
                pe_event_log::LogError::CrcMismatch {
                    at_seq: EventSeq(0),
                    ..
                }
            ))
        ));
        assert_eq!(fs::read(path).unwrap(), bytes);
    }

    #[test]
    fn financial_prepare_rejects_unmatched_approved_admission() {
        let temp = tempfile::tempdir().unwrap();
        let source_log = temp.path().join("source.log");
        let live_journal = temp.path().join("live_journal.log");
        let status_path = temp.path().join("status.json");
        drop(Writer::open(&source_log).unwrap());
        let journal = LiveJournal::open(&live_journal).unwrap();
        let account_id = AccountId::new("live-a").unwrap();
        let binding = pe_execution_core::CredentialBindingIdentity {
            version: 1,
            key_id: "key".to_owned(),
        };
        let observed_at = OffsetDateTime::from_unix_timestamp(1).unwrap();
        let account_state = authenticated_boundary_state(&account_id, &binding, observed_at);
        journal
            .append(
                account_id.clone(),
                observed_at,
                boundary_baseline(&account_id, &binding, &account_state, 1),
            )
            .unwrap();
        let economic = test_economic("prepare-approved", test_receipt(41), test_receipt(42));
        let identity = LiveOrderIdentity {
            dispatch_id: "prepare-approved".to_owned(),
            idempotency_key: LiveOrderIdentity::idempotency_key_for(
                "prepare-approved",
                &AccountId::new("live-a").unwrap(),
            ),
            quote_id: "prepare-quote".to_owned(),
            config_hash: economic.applied_configuration_hash.clone(),
            decision_hash: "prepare-decision".to_owned(),
            evidence_hashes: vec!["prepare-evidence".to_owned()],
            fill_projection: None,
            schema_version: 1,
            parser_version: 1,
        };
        journal
            .append(
                account_id,
                observed_at,
                LiveJournalPayload::AdmissionEvaluated(Box::new(LiveAdmissionEvaluationAudit {
                    identity,
                    frozen_binding: binding.clone(),
                    current_binding: binding,
                    requested_mode: LiveControlMode::LiveTiny,
                    effective_mode: LiveControlMode::LiveTiny,
                    economic,
                    account_state: Some(account_state),
                    account_read_failure_evidence: Vec::new(),
                    account_read_failure_request_descriptor_hashes: Vec::new(),
                    account_read_failure_evidence_hashes: Vec::new(),
                    verdict: LiveAdmissionVerdict::Approved,
                })),
            )
            .unwrap();
        drop(journal);
        fs::write(
            &status_path,
            br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[{"account_id":"live-a","requested_live_mode":"off","effective_live_mode":"off","armed":false}]}}"#,
        )
        .unwrap();

        let error =
            verify_live_preparation_posture(&live_journal, &source_log, &status_path).unwrap_err();
        assert!(matches!(
            error,
            QualificationError::InsufficientEvidence(reason)
                if reason.contains("unmatched Approved admission")
        ));
    }

    /// PASS: prepare captures one complete membership proof from a schema-two paper state without
    /// changing that file, while Start performs the deferred schema-three writable migration.
    #[test]
    fn financial_era_schema_two_prepare_is_read_only_until_start() {
        let temp = tempfile::tempdir().unwrap();
        let paper_log = temp.path().join("paper.log");
        let source_log = temp.path().join("source.log");
        let live_journal = temp.path().join("live_journal.log");
        let paper_state = temp.path().join("paper.db");
        let status_path = temp.path().join("status.json");
        let manifest_path = temp.path().join("financial-era.json");
        let config_rows_path = temp.path().join("financial-config.json");
        drop(Writer::open(&paper_log).unwrap());
        drop(Writer::open(&source_log).unwrap());
        drop(pe_execution_core::LiveJournal::open(&live_journal).unwrap());

        let wallet = WalletAddress([42; 20]);
        let at = 1_700_000_000;
        let state = PaperStateDb::open(&paper_state).unwrap();
        state
            .record_reconciled_history_status(&pe_paper_state::WalletHistoryStatusRecord {
                wallet,
                complete: true,
                proof_json: "{\"complete\":true}".to_owned(),
                updated_at_unix: at,
            })
            .unwrap();
        state.set_cursor(&wallet, at).unwrap();
        state
            .install_anchors(&[pe_paper_state::AnchorInstallRecord {
                repaired_history: Vec::new(),
                expected_fence: None,
                history_status: None,
                wallet,
                balances: Vec::new(),
                activity_cutoff_unix: at,
                anchored_at_unix: at,
                ledger_hash_after: "financial-era-ledger".to_owned(),
                positions_proof_hash: "financial-era-positions".to_owned(),
                activity_bounds_json: "[]".to_owned(),
                source_log_generation: "financial-era-source".to_owned(),
                proof_json: "{\"anchor\":1}".to_owned(),
                recorded_at_unix: at,
            }])
            .unwrap();
        drop(state);

        let connection = rusqlite::Connection::open(&paper_state).unwrap();
        connection
            .pragma_update(
                None,
                "user_version",
                pe_paper_state::LEGACY_EXACT_MIGRATION_VERSION,
            )
            .unwrap();
        drop(connection);
        let before_bytes = fs::read(&paper_state).unwrap();
        let before_connection = rusqlite::Connection::open_with_flags(
            &paper_state,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let before_version: i64 = before_connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        drop(before_connection);
        assert_eq!(
            before_version,
            pe_paper_state::LEGACY_EXACT_MIGRATION_VERSION
        );

        fs::write(
            &status_path,
            br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[]}}"#,
        )
        .unwrap();
        let config_rows = financial_config_rows();
        fs::write(&config_rows_path, serde_json::to_vec(&config_rows).unwrap()).unwrap();
        let mut config = ServiceConfig {
            event_log_path: paper_log.clone(),
            source_event_log_path: source_log.clone(),
            ..ServiceConfig::default()
        };
        config.paper_state_db_path = paper_state.clone();
        config.status_path = status_path;
        config.supabase_authoritative = true;
        config.supabase_url = "https://unused.invalid".to_owned();
        config.supabase_secret_key = "test-service-role".to_owned();

        let mut manifest = FinancialEraManifest {
            kind: FINANCIAL_ERA_KIND.to_owned(),
            state: "prepared".to_owned(),
            activation_id: "act-545".to_owned(),
            predecessor_start: None,
            generation: "g557".to_owned(),
            fresh_bankroll: CollateralAmount::from_decimal_exact(dec!(100)).unwrap(),
            target_revision: "1".repeat(40),
            artifact_blake3: "a".repeat(64),
            static_config_hash: "b".repeat(64),
            ranking_batch_id: 545,
            membership: vec![wallet],
            schema_version: 3,
            parser_version: 1,
            financial_semantic_version: 1,
            start_unix: at,
            paths: FinancialEraPaths {
                paper_log: paper_log.clone(),
                source_log: source_log.clone(),
                live_journal: live_journal.clone(),
                paper_state: paper_state.clone(),
            },
            old_artifact_sha256: "d".repeat(64),
            target_artifact_sha256: "e".repeat(64),
            old_config_sha256: "f".repeat(64),
            target_config_sha256: "0".repeat(64),
            old_environment_sha256: "1".repeat(64),
            target_environment_sha256: "2".repeat(64),
            preparation: None,
            stop_invoked: false,
            service_was_active: None,
            backup: None,
            remote_census: None,
            guarded_logs: None,
            start_receipt: None,
            started_unix: None,
        };
        fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();

        let preparation: FinancialEraPreparation = serde_json::from_str(
            &run_financial_era(
                FinancialEraCommand::Prepare,
                &manifest_path,
                &config,
                Some(&config_rows_path),
            )
            .unwrap(),
        )
        .unwrap();
        assert!(!preparation.start.membership_proofs_hash.is_empty());
        let membership_manifest = MembershipProofBinding::decode_and_verify(
            &preparation.start.membership_proofs_hash,
            &[wallet],
        )
        .unwrap();
        assert_eq!(membership_manifest.membership, vec![wallet]);
        assert_eq!(membership_manifest.proofs.len(), 1);

        let after_prepare_bytes = fs::read(&paper_state).unwrap();
        let after_prepare_connection = rusqlite::Connection::open_with_flags(
            &paper_state,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let after_prepare_version: i64 = after_prepare_connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        drop(after_prepare_connection);
        assert_eq!(after_prepare_bytes, before_bytes);
        assert_eq!(after_prepare_version, before_version);

        manifest.state = "guarded".to_owned();
        manifest.preparation = Some(preparation.clone());
        fs::write(&manifest_path, serde_json::to_vec(&manifest).unwrap()).unwrap();
        let start_receipt: AppendReceipt = serde_json::from_str(
            &run_financial_era(
                FinancialEraCommand::Start,
                &manifest_path,
                &config,
                Some(&config_rows_path),
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(start_receipt, preparation.expected_receipt);
        let started_connection = rusqlite::Connection::open_with_flags(
            &paper_state,
            rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY,
        )
        .unwrap();
        let started_version: i64 = started_connection
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(started_version, pe_paper_state::SCHEMA_VERSION);
    }

    #[test]
    fn financial_prepare_is_read_only_and_start_is_receipt_idempotent() {
        let temp = tempfile::tempdir().unwrap();
        let paper_log = temp.path().join("paper.log");
        let source_log = temp.path().join("source.log");
        let live_journal = temp.path().join("live_journal.log");
        let paper_state = temp.path().join("paper.db");
        let status_path = temp.path().join("status.json");
        drop(Writer::open(&paper_log).unwrap());
        drop(Writer::open(&source_log).unwrap());
        drop(pe_execution_core::LiveJournal::open(&live_journal).unwrap());
        drop(PaperStateDb::open(&paper_state).unwrap());
        fs::write(
            &status_path,
            br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[]}}"#,
        )
        .unwrap();
        let mut config = ServiceConfig {
            event_log_path: paper_log.clone(),
            source_event_log_path: source_log.clone(),
            ..ServiceConfig::default()
        };
        config.paper_state_db_path = paper_state.clone();
        config.status_path = status_path;

        let paths = [&paper_log, &source_log, &live_journal, &paper_state];
        let before = paths
            .iter()
            .map(|path| fs::read(path).unwrap())
            .collect::<Vec<_>>();
        let mut manifest = FinancialEraManifest {
            kind: FINANCIAL_ERA_KIND.to_owned(),
            state: "prepared".to_owned(),
            activation_id: "act-545".to_owned(),
            predecessor_start: None,
            generation: "g557".to_owned(),
            fresh_bankroll: CollateralAmount::from_decimal_exact(dec!(100)).unwrap(),
            target_revision: "1".repeat(40),
            artifact_blake3: "a".repeat(64),
            static_config_hash: "b".repeat(64),
            ranking_batch_id: 545,
            membership: Vec::new(),
            schema_version: 3,
            parser_version: 1,
            financial_semantic_version: 1,
            start_unix: 1_700_000_000,
            paths: FinancialEraPaths {
                paper_log: paper_log.clone(),
                source_log: source_log.clone(),
                live_journal: live_journal.clone(),
                paper_state: paper_state.clone(),
            },
            old_artifact_sha256: "d".repeat(64),
            target_artifact_sha256: "e".repeat(64),
            old_config_sha256: "f".repeat(64),
            target_config_sha256: "0".repeat(64),
            old_environment_sha256: "1".repeat(64),
            target_environment_sha256: "2".repeat(64),
            preparation: None,
            stop_invoked: false,
            service_was_active: None,
            backup: None,
            remote_census: None,
            guarded_logs: None,
            start_receipt: None,
            started_unix: None,
        };
        let mut receipt_bearing_manifest = serde_json::to_value(&manifest).unwrap();
        receipt_bearing_manifest.as_object_mut().unwrap().insert(
            "remote_archive_completed".to_owned(),
            serde_json::Value::Bool(true),
        );
        assert!(
            serde_json::from_value::<FinancialEraManifest>(receipt_bearing_manifest).is_ok(),
            "driver-owned durable receipts must remain readable by offline commands"
        );
        let mut wrong_live_path = manifest.clone();
        wrong_live_path.paths.live_journal = temp.path().join("not-the-configured-journal.log");
        assert!(validate_financial_manifest(&wrong_live_path, &config).is_err());
        fs::write(
            &config.status_path,
            br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[{"account_id":"live-a","requested_live_mode":"off","effective_live_mode":"off","armed":true}]}}"#,
        )
        .unwrap();
        assert!(
            verify_live_preparation_posture(
                &live_journal,
                &config.source_event_log_path,
                &config.status_path
            )
            .is_err()
        );
        fs::write(
            &config.status_path,
            br#"{"live":{"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"stale":false,"accounts":[]}}"#,
        )
        .unwrap();
        let config_rows = financial_config_rows();
        let preparation = prepare_financial_era(&manifest, &config, &config_rows).unwrap();
        assert_eq!(
            preparation.start.hot_config_hash,
            derive_hot_config_hash(&config_rows, &config).unwrap()
        );
        let membership_manifest = MembershipProofBinding::decode_and_verify(
            &preparation.start.membership_proofs_hash,
            &[],
        )
        .unwrap();
        assert!(membership_manifest.membership.is_empty());
        assert!(membership_manifest.proofs.is_empty());
        let after = paths
            .iter()
            .map(|path| fs::read(path).unwrap())
            .collect::<Vec<_>>();
        assert_eq!(before, after);

        manifest.state = "guarded".to_owned();
        // #626: Start recomputes the preparation and requires equality with the manifest's stored
        // copy before emitting the event from it. That copy now reaches the manifest over stdin,
        // because a 21.7 MB binding cannot be a single argv element -- so the check the transport
        // relies on has to be shown to fire. It had no negative test. Assert it BEFORE the
        // successful Start below: once a Start exists, retries take the recorded-receipt path
        // instead of recomputing.
        let mut tampered = manifest.clone();
        let mut truncated = preparation.clone();
        truncated.start.membership_proofs_hash.pop();
        tampered.preparation = Some(truncated);
        let refusal = start_financial_era(&tampered, &config, &config_rows)
            .expect_err("Start must refuse a preparation that differs from its recomputed inputs");
        assert!(
            format!("{refusal}").contains("preparation differs from the verified manifest inputs"),
            "wrong refusal: {refusal}"
        );

        manifest.preparation = Some(preparation.clone());
        let first = start_financial_era(&manifest, &config, &config_rows).unwrap();
        let second = start_financial_era(&manifest, &config, &config_rows).unwrap();
        assert_eq!(first, second);
        assert_eq!(
            serde_json::from_str::<AppendReceipt>(&first).unwrap(),
            preparation.expected_receipt
        );
        assert_eq!(
            PaperStateDb::open(&paper_state)
                .unwrap()
                .bankroll()
                .unwrap(),
            Some(dec!(100))
        );
        assert_eq!(scan_paper_log(&paper_log).unwrap().len(), 1);
        fs::remove_file(&config.status_path).unwrap();
        let rollback_check = rollback_check_financial_era(&manifest, &config).unwrap();
        let rollback_check: serde_json::Value = serde_json::from_str(&rollback_check).unwrap();
        assert_eq!(
            rollback_check.get("complete_start"),
            Some(&serde_json::Value::Bool(true))
        );
        assert_eq!(
            rollback_check.get("receipt"),
            Some(&serde_json::to_value(preparation.expected_receipt).unwrap())
        );
        {
            use std::io::Write as _;

            fs::OpenOptions::new()
                .append(true)
                .open(&paper_log)
                .unwrap()
                .write_all(&[0])
                .unwrap();
        }
        let incomplete_len = fs::metadata(&paper_log).unwrap().len();
        let rollback_check = rollback_check_financial_era(&manifest, &config).unwrap();
        let rollback_check: serde_json::Value = serde_json::from_str(&rollback_check).unwrap();
        assert_eq!(
            rollback_check.get("complete_start"),
            Some(&serde_json::Value::Bool(true))
        );
        assert_eq!(fs::metadata(&paper_log).unwrap().len(), incomplete_len);
    }
    fn successor_fixture(root: &Path) -> (FinancialEraManifest, ServiceConfig) {
        let (mut manifest, mut config) = financial_era_live_source_fixture(root);
        fs::remove_file(&manifest.paths.live_journal).unwrap();
        drop(LiveJournal::open(&manifest.paths.live_journal).unwrap());
        fs::remove_file(&manifest.paths.source_log).unwrap();
        drop(Writer::open(&manifest.paths.source_log).unwrap());
        append_unreferenced_source_frames(&manifest.paths.source_log, 6);
        config.bankroll_usd = "100".to_owned();
        config.supabase_authoritative = true;
        config.supabase_url = "https://unused.invalid".to_owned();
        config.supabase_secret_key = "test-service-role".to_owned();
        manifest.schema_version = u32::try_from(pe_paper_state::SCHEMA_VERSION).unwrap();
        manifest.parser_version = PaperLogRecord::START_PARSER_VERSION;
        manifest.financial_semantic_version = FINANCIAL_SEMANTIC_VERSION;
        let first = prepare_financial_era(&manifest, &config, &financial_config_rows()).unwrap();
        let mut writer = Writer::open(&manifest.paths.paper_log).unwrap();
        let predecessor = writer
            .append_synced(start_envelope(&first.start, manifest.start_unix).unwrap())
            .unwrap();
        assert_eq!(predecessor, first.expected_receipt);
        let seal = QualificationSealed {
            start_receipt: predecessor,
            source_prefix: first.start.source_prefix.clone(),
            financial_prefix: TailBinding::from(&writer.verified_tail().unwrap()),
            live_prefix: first.start.live_prefix.clone(),
            decision_evidence_digest: "d".repeat(64),
            sealed_cutoff_unix: manifest.start_unix,
            reason: SealReason::InsufficientEvidence("generation sealed".to_owned()),
        };
        append_paper_record_at(
            &mut writer,
            &PaperLogRecord::QualificationSealed(Box::new(seal)),
            manifest.start_unix,
        );
        drop(writer);
        let state = PaperStateDb::open(&manifest.paths.paper_state).unwrap();
        state
            .reset_financial_era(predecessor, manifest.fresh_bankroll, None)
            .unwrap();
        state.set_cursor(&WalletAddress([42; 20]), 77).unwrap();
        drop(state);
        manifest.activation_id = "era-20261011T120000Z".to_owned();
        manifest.predecessor_start = Some(predecessor);
        (manifest, config)
    }

    fn guard_successor(manifest: &mut FinancialEraManifest, config: &ServiceConfig) {
        let preparation =
            prepare_financial_era(manifest, config, &financial_config_rows()).unwrap();
        manifest.preparation = Some(preparation);
        manifest.state = "guarded".to_owned();
    }

    fn retain_successor_sources(path: &Path, boundary: usize, epoch: u64) {
        use std::io::{Seek as _, Write as _};
        let index = SourceReceiptIndex::replay(path).unwrap();
        let tail = index.current_tail_binding().unwrap();
        let count = usize::try_from(tail.last_sequence.unwrap().0 + 1).unwrap();
        let frames = index.checkpoint_suffix(0, count, &tail).unwrap();
        let authority = pe_event_log::RetentionAuthority {
            format_version: 1,
            epoch,
            advanced_at: 1_700_000_000,
            boundary: pe_event_log::RetentionBoundary {
                sequence: EventSeq(u64::try_from(boundary).unwrap()),
                offset: frames[boundary].byte_offset.unwrap(),
            },
            chain_head: frames[boundary - 1].receipt.this_hash,
            pins: vec![pe_event_log::RetentionPin {
                sequence: frames[0].receipt.sequence,
                offset: frames[0].byte_offset.unwrap(),
                hash: frames[0].receipt.this_hash,
                predecessor_hash: blake3::Hash::from_bytes([0; 32]),
                reducer: false,
                wallet: None,
            }],
            retained_tail: (&tail).into(),
            feed: Vec::new(),
        };
        let mut receipts = fs::File::create(crate::source_checkpoint::receipts_path(path)).unwrap();
        for frame in &frames {
            receipts
                .write_all(
                    &pe_event_log::ReceiptRecord {
                        receipt: frame.receipt,
                        received_millis: frame.received_millis,
                        byte_offset: frame.byte_offset,
                    }
                    .encode(),
                )
                .unwrap();
        }
        receipts.sync_all().unwrap();
        authority.write(path).unwrap();
        let mut log = fs::OpenOptions::new().write(true).open(path).unwrap();
        for sequence in 1..boundary {
            let start = frames[sequence].byte_offset.unwrap();
            let end = frames[sequence + 1].byte_offset.unwrap();
            log.seek(std::io::SeekFrom::Start(start)).unwrap();
            log.write_all(&vec![0; usize::try_from(end - start).unwrap()])
                .unwrap();
        }
        log.sync_all().unwrap();
    }

    #[test]
    fn financial_successor_preflight_prepare_and_start_refuse_before_mutation() {
        let temp = tempfile::tempdir().unwrap();
        let (mut manifest, config) = successor_fixture(temp.path());
        guard_successor(&mut manifest, &config);
        PaperStateDb::open(&manifest.paths.paper_state)
            .unwrap()
            .stage_dispatch_seed(&pe_paper_state::DispatchSeedRecord {
                dispatch_id: "seed".to_owned(),
                signal_json: "{}".to_owned(),
                source_trade_id: "trade".to_owned(),
                created_at_unix: 0,
                targets: Vec::new(),
            })
            .unwrap();
        fs::write(
            temp.path().join("manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        fs::write(
            temp.path().join("rows.json"),
            serde_json::to_vec(&financial_config_rows()).unwrap(),
        )
        .unwrap();
        let paper_before = fs::read(&manifest.paths.paper_log).unwrap();
        let database_before = fs::read(&manifest.paths.paper_state).unwrap();
        for command in [
            FinancialEraCommand::Preflight,
            FinancialEraCommand::Prepare,
            FinancialEraCommand::Start,
        ] {
            let mut input = manifest.clone();
            if command == FinancialEraCommand::Prepare {
                input.state = "prepared".to_owned();
            }
            fs::write(
                temp.path().join("manifest.json"),
                serde_json::to_vec(&input).unwrap(),
            )
            .unwrap();
            let error = run_financial_era(
                command,
                &temp.path().join("manifest.json"),
                &config,
                Some(&temp.path().join("rows.json")),
            )
            .unwrap_err();
            assert!(
                error.to_string().contains("durable dispatch seeds"),
                "{command:?}: {error}"
            );
            assert_eq!(fs::read(&manifest.paths.paper_log).unwrap(), paper_before);
            assert_eq!(
                fs::read(&manifest.paths.paper_state).unwrap(),
                database_before
            );
            assert_eq!(
                PaperStateDb::open_read_only(&manifest.paths.paper_state)
                    .unwrap()
                    .financial_start()
                    .unwrap(),
                manifest.predecessor_start
            );
        }
    }

    #[test]
    fn financial_successor_guards_reject_versions_bankroll_and_stale_identity() {
        let temp = tempfile::tempdir().unwrap();
        let (manifest, config) = successor_fixture(temp.path());
        let frames = scan_paper_log(&manifest.paths.paper_log).unwrap();
        let state = PaperStateDb::open_read_only(&manifest.paths.paper_state).unwrap();
        verify_successor_guards(&manifest, &config, &frames, &state).unwrap();
        for field in [
            "schema",
            "parser",
            "semantic",
            "bankroll",
            "predecessor",
            "collision",
            "membership",
            "batch",
            "generation",
        ] {
            let mut changed = manifest.clone();
            match field {
                "schema" => changed.schema_version += 1,
                "parser" => changed.parser_version += 1,
                "semantic" => changed.financial_semantic_version += 1,
                "bankroll" => {
                    changed.fresh_bankroll =
                        CollateralAmount::from_decimal_exact(dec!(101)).unwrap()
                }
                "predecessor" => changed.predecessor_start = Some(test_receipt(99)),
                "collision" => changed.activation_id = "act-545".to_owned(),
                "membership" => changed.membership.push(WalletAddress([42; 20])),
                "batch" => changed.ranking_batch_id += 1,
                "generation" => changed.generation = "other".to_owned(),
                _ => unreachable!(),
            }
            assert!(
                verify_successor_guards(&changed, &config, &frames, &state).is_err(),
                "{field}"
            );
        }
        assert!(
            verify_successor_guards(&manifest, &config, &frames[..1], &state)
                .unwrap_err()
                .to_string()
                .contains("generation qualification seal")
        );
        let mut legacy = serde_json::to_value(&manifest).unwrap();
        legacy.as_object_mut().unwrap().remove("predecessor_start");
        let legacy: FinancialEraManifest = serde_json::from_value(legacy).unwrap();
        assert!(legacy.predecessor_start.is_none());
    }

    #[test]
    fn financial_successor_config_inventory_keeps_incident_control_out_of_economic_hash() {
        let config = ServiceConfig::default();
        let rows = financial_config_rows();
        assert!(!rows.iter().any(|row| row.key == "kelly_fraction_override"));
        let expected = derive_successor_hot_config_hash(&rows, &config).unwrap();
        let mut incident = rows.clone();
        incident.push(ConfigRow {
            key: RISK_HALT_RELEASE_HASH_KEY.to_owned(),
            value: "a".repeat(64),
            value_type: "text".to_owned(),
        });
        assert_eq!(
            derive_successor_hot_config_hash(&incident, &config).unwrap(),
            expected
        );
        assert!(derive_hot_config_hash(&incident, &config).is_err());
        for (value, value_type) in [("true", "bool"), ("malformed", "text")] {
            let mut ignored = rows.clone();
            ignored.push(ConfigRow {
                key: RISK_HALT_RELEASE_HASH_KEY.to_owned(),
                value: value.to_owned(),
                value_type: value_type.to_owned(),
            });
            assert_eq!(
                derive_successor_hot_config_hash(&ignored, &config).unwrap(),
                expected
            );
        }
        for (key, value, value_type) in [
            ("fill_mode", "clob", "text"),
            ("polymarket_fee_rate", "0.01", "decimal"),
            ("unknown", "true", "bool"),
        ] {
            let mut invalid = rows.clone();
            invalid.push(ConfigRow {
                key: key.to_owned(),
                value: value.to_owned(),
                value_type: value_type.to_owned(),
            });
            assert!(
                derive_successor_hot_config_hash(&invalid, &config).is_err(),
                "{key}"
            );
        }
        incident.push(incident.last().unwrap().clone());
        assert_eq!(
            derive_successor_hot_config_hash(&incident, &config).unwrap(),
            expected
        );
    }

    #[test]
    fn financial_successor_prepare_authenticates_punched_prefix_pins_and_receipts() {
        for damage in ["none", "pin", "receipt"] {
            let temp = tempfile::tempdir().unwrap();
            let (manifest, config) = successor_fixture(temp.path());
            retain_successor_sources(&manifest.paths.source_log, 3, 1);
            let mut path = manifest.paths.source_log.clone();
            let offset = if damage == "receipt" {
                path = crate::source_checkpoint::receipts_path(&path);
                0
            } else {
                usize::try_from(pe_event_log::HEADER_LEN + 12).unwrap()
            };
            if damage != "none" {
                let mut bytes = fs::read(&path).unwrap();
                bytes[offset] ^= 0xff;
                fs::write(path, bytes).unwrap();
            }
            let before = fs::read(&manifest.paths.paper_state).unwrap();
            let result = prepare_financial_era(&manifest, &config, &financial_config_rows());
            if damage == "none" {
                let preparation = result.unwrap();
                assert_eq!(
                    preparation.start.source_prefix,
                    TailBinding::from(&Scanner::verify(&manifest.paths.source_log).unwrap())
                );
                assert_eq!(preparation.start.activation_id, manifest.activation_id);
                assert!(preparation.start.membership.is_empty());
                MembershipProofBinding::decode_and_verify(
                    &preparation.start.membership_proofs_hash,
                    &[],
                )
                .unwrap();
                fs::write(
                    temp.path().join("manifest.json"),
                    serde_json::to_vec(&manifest).unwrap(),
                )
                .unwrap();
                fs::write(
                    temp.path().join("rows.json"),
                    serde_json::to_vec(&financial_config_rows()).unwrap(),
                )
                .unwrap();
                run_preflight(temp.path(), &config).unwrap();
            } else {
                assert!(result.is_err(), "{damage}");
            }
            assert_eq!(fs::read(&manifest.paths.paper_state).unwrap(), before);
        }
    }

    #[test]
    fn financial_successor_start_refuses_interior_source_damage_before_reset_or_append() {
        let temp = tempfile::tempdir().unwrap();
        let (mut manifest, config) = successor_fixture(temp.path());
        retain_successor_sources(&manifest.paths.source_log, 3, 1);
        guard_successor(&mut manifest, &config);
        let authority = pe_event_log::RetentionAuthority::load(&manifest.paths.source_log)
            .unwrap()
            .unwrap();
        let mut bytes = fs::read(&manifest.paths.source_log).unwrap();
        bytes[usize::try_from(authority.boundary.offset + 12).unwrap()] ^= 0xff;
        fs::write(&manifest.paths.source_log, bytes).unwrap();
        let before = fs::read(&manifest.paths.paper_state).unwrap();
        let paper_before = fs::read(&manifest.paths.paper_log).unwrap();
        assert!(
            start_financial_era(&manifest, &config, &financial_config_rows())
                .unwrap_err()
                .to_string()
                .contains("source rebuild")
        );
        assert_eq!(fs::read(&manifest.paths.paper_state).unwrap(), before);
        assert_eq!(fs::read(&manifest.paths.paper_log).unwrap(), paper_before);
    }

    #[test]
    fn financial_successor_start_retries_reset_before_locked_append() {
        let temp = tempfile::tempdir().unwrap();
        let (mut manifest, config) = successor_fixture(temp.path());
        guard_successor(&mut manifest, &config);
        let expected = manifest.preparation.as_ref().unwrap().expected_receipt;
        let paper_before = fs::read(&manifest.paths.paper_log).unwrap();
        let writer = Writer::open(&manifest.paths.paper_log).unwrap();
        assert!(matches!(
            start_financial_era(&manifest, &config, &financial_config_rows()),
            Err(QualificationError::EventLog(
                pe_event_log::LogError::Locked { .. }
            ))
        ));
        assert_eq!(fs::read(&manifest.paths.paper_log).unwrap(), paper_before);
        assert_eq!(
            PaperStateDb::open_read_only(&manifest.paths.paper_state)
                .unwrap()
                .financial_start()
                .unwrap(),
            Some(expected)
        );
        drop(writer);
        let receipt = start_financial_era(&manifest, &config, &financial_config_rows()).unwrap();
        assert_eq!(
            serde_json::from_str::<AppendReceipt>(&receipt).unwrap(),
            expected
        );
        assert_eq!(
            start_financial_era(&manifest, &config, &financial_config_rows()).unwrap(),
            receipt
        );
        let state = PaperStateDb::open_read_only(&manifest.paths.paper_state).unwrap();
        assert_eq!(state.cursor(&WalletAddress([42; 20])).unwrap(), Some(77));
        assert_eq!(scan_paper_log(&manifest.paths.paper_log).unwrap().len(), 3);
        for change in ["receipt", "payload"] {
            let mut conflicting = manifest.clone();
            let preparation = conflicting.preparation.as_mut().unwrap();
            if change == "receipt" {
                preparation.expected_receipt = test_receipt(99);
            } else {
                preparation.start.hot_config_hash = "f".repeat(64);
            }
            assert!(start_financial_era(&conflicting, &config, &financial_config_rows()).is_err());
        }
        // A first-era manifest retains its original receipt verdict after a successor exists.
        let frames = scan_paper_log(&manifest.paths.paper_log).unwrap();
        let (first_receipt, first_start) = crate::paper_recovery::paper_generation(frames)
            .start
            .unwrap();
        let mut original = manifest.clone();
        original.predecessor_start = None;
        original.preparation = Some(FinancialEraPreparation {
            start: first_start.as_ref().clone(),
            expected_receipt: first_receipt,
        });
        assert_eq!(
            serde_json::from_str::<AppendReceipt>(
                &start_financial_era(&original, &config, &financial_config_rows()).unwrap()
            )
            .unwrap(),
            first_receipt
        );
        let original: serde_json::Value =
            serde_json::from_str(&rollback_check_financial_era(&original, &config).unwrap())
                .unwrap();
        assert_eq!(
            original["receipt"],
            serde_json::to_value(first_receipt).unwrap()
        );
        assert!(original.get("source_continuity").is_none());
    }

    #[test]
    fn financial_successor_rollback_repairs_partial_start_despite_stale_status() {
        use std::io::Write as _;
        let temp = tempfile::tempdir().unwrap();
        let (mut manifest, config) = successor_fixture(temp.path());
        guard_successor(&mut manifest, &config);
        let prepared_len = fs::metadata(&manifest.paths.paper_log).unwrap().len();
        let expected = manifest.preparation.as_ref().unwrap().expected_receipt;
        PaperStateDb::open(&manifest.paths.paper_state)
            .unwrap()
            .reset_financial_era(
                expected,
                manifest.fresh_bankroll,
                manifest.predecessor_start,
            )
            .unwrap();
        fs::write(
            &config.status_path,
            br#"{"live":{"stale":true,"pending_dispatch_seeds":99,"ready_dispatch_seeds":99}}"#,
        )
        .unwrap();
        let absent: serde_json::Value =
            serde_json::from_str(&rollback_check_financial_era(&manifest, &config).unwrap())
                .unwrap();
        assert_eq!(absent["complete_start"], false);
        assert_eq!(absent["start_state"], "absent");
        assert_eq!(absent["source_continuity"]["authenticated"], true);
        let mut unguarded = manifest.clone();
        unguarded.preparation = None;
        let unguarded: serde_json::Value =
            serde_json::from_str(&rollback_check_financial_era(&unguarded, &config).unwrap())
                .unwrap();
        assert!(unguarded.get("source_continuity").is_none());

        // Make the exact successor suffix with the real writer, then tear its final byte.
        let preparation = manifest.preparation.as_ref().unwrap();
        Writer::open(&manifest.paths.paper_log)
            .unwrap()
            .append_synced(start_envelope(&preparation.start, manifest.start_unix).unwrap())
            .unwrap();
        let complete_len = fs::metadata(&manifest.paths.paper_log).unwrap().len();
        fs::OpenOptions::new()
            .write(true)
            .open(&manifest.paths.paper_log)
            .unwrap()
            .set_len(complete_len - 1)
            .unwrap();
        let partial: serde_json::Value =
            serde_json::from_str(&rollback_check_financial_era(&manifest, &config).unwrap())
                .unwrap();
        assert_eq!(partial["start_state"], "partial");
        assert_eq!(partial["repaired"], true);
        assert_eq!(
            fs::metadata(&manifest.paths.paper_log).unwrap().len(),
            prepared_len
        );
        fs::write(&config.status_path, br#"{"live":{"stale":false,"pending_dispatch_seeds":0,"ready_dispatch_seeds":0,"accounts":[]}}"#).unwrap();
        start_financial_era(&manifest, &config, &financial_config_rows()).unwrap();
        fs::remove_file(&config.status_path).unwrap();
        fs::OpenOptions::new()
            .append(true)
            .open(&manifest.paths.paper_log)
            .unwrap()
            .write_all(&[0])
            .unwrap();
        let torn_after_start = fs::metadata(&manifest.paths.paper_log).unwrap().len();
        let complete: serde_json::Value =
            serde_json::from_str(&rollback_check_financial_era(&manifest, &config).unwrap())
                .unwrap();
        assert_eq!(complete["complete_start"], true);
        assert_eq!(complete["start_state"], "complete");
        assert_eq!(complete["receipt"], serde_json::to_value(expected).unwrap());
        assert_eq!(
            fs::metadata(&manifest.paths.paper_log).unwrap().len(),
            torn_after_start
        );
    }

    #[test]
    fn financial_successor_source_continuity_survives_retention_advance_and_rejects_tamper() {
        for started in [false, true] {
            let temp = tempfile::tempdir().unwrap();
            let (mut manifest, config) = successor_fixture(temp.path());
            retain_successor_sources(&manifest.paths.source_log, 3, 1);
            guard_successor(&mut manifest, &config);
            let anchor = manifest
                .preparation
                .as_ref()
                .unwrap()
                .start
                .source_prefix
                .clone();
            if started {
                start_financial_era(&manifest, &config, &financial_config_rows()).unwrap();
            }
            // Append after guarding, then retire even the frame at the guarded tail.
            append_unreferenced_source_frames(&manifest.paths.source_log, 3);
            retain_successor_sources(&manifest.paths.source_log, 7, 2);
            let result: serde_json::Value =
                serde_json::from_str(&rollback_check_financial_era(&manifest, &config).unwrap())
                    .unwrap();
            assert_eq!(result["complete_start"], started);
            assert_eq!(
                result["source_continuity"]["anchor"]["sequence"],
                serde_json::to_value(anchor.last_sequence).unwrap()
            );
            assert_eq!(
                result["source_continuity"]["anchor"]["hash"],
                anchor.last_hash
            );
            assert_eq!(
                result["source_continuity"]["anchor"]["end_offset"],
                anchor.physical_tail
            );
            for change in ["hash", "offset", "sequence"] {
                let mut tampered = manifest.clone();
                let binding = &mut tampered.preparation.as_mut().unwrap().start.source_prefix;
                match change {
                    "hash" => binding.last_hash = "f".repeat(64),
                    "offset" => binding.physical_tail += 1,
                    "sequence" => binding.last_sequence = Some(EventSeq(99)),
                    _ => unreachable!(),
                }
                assert!(
                    rollback_check_financial_era(&tampered, &config).is_err(),
                    "{change}"
                );
            }
        }
    }

    fn store_read_decision(
        state: &PaperStateDb,
        continuation: &DecisionContinuationV3,
        disposition: &str,
        pending: bool,
    ) {
        let frozen = &continuation.facts;
        let proof_json = AppliedEffect {
            effect: pe_position_ledger::LedgerEffect::Trade {
                market_id: frozen.market_id.clone(),
                outcome_id: frozen.outcome_id,
                side: frozen.side,
                amount: frozen.share_amount,
                price: frozen.price,
            },
            clamped_residual: None,
        }
        .to_document()
        .unwrap();
        state
            .commit_activity_bucket(&pe_paper_state::ActivityBucketCommit {
                scope_drops: Vec::new(),
                observation_retirements: Vec::new(),
                unfenced_revisions: Vec::new(),
                scope_drop_boundary_unix: None,
                wallet: frozen.wallet,
                source_epoch: frozen.source_epoch,
                dispositions: vec![pe_paper_state::ActivityDispositionRecord {
                    source_trade_id: frozen.source_trade_id.clone(),
                    transaction_hash: frozen.transaction_hash.clone(),
                    wallet: frozen.wallet,
                    source_epoch: frozen.source_epoch,
                    semantic_revision: frozen.semantic_revision.clone(),
                    activity_type: "trade".to_owned(),
                    disposition: disposition.to_owned(),
                    proof_json,
                    no_copy: None,
                }],
                leader_positions: Vec::new(),
                gate_results: if pending {
                    vec![pe_paper_state::EntryGateResultRecord {
                        source_trade_id: frozen.source_trade_id.clone(),
                        wallet: frozen.wallet,
                        market_id: frozen.market_id.clone(),
                        source_epoch: frozen.source_epoch,
                        result: "admitted".to_owned(),
                        history_consumed: true,
                    }]
                } else {
                    Vec::new()
                },
                history_effects: Vec::new(),
                history_status: None,
                pending: if pending {
                    vec![pe_paper_state::DecisionPendingRecord {
                        source_trade_id: frozen.source_trade_id.clone(),
                        semantic_revision: frozen.semantic_revision.clone(),
                        wallet: frozen.wallet,
                        source_epoch: frozen.source_epoch,
                        frozen_inputs_json: serde_json::to_string(continuation).unwrap(),
                        updated_at_unix: frozen.source_epoch,
                    }]
                } else {
                    Vec::new()
                },
                fence: None,
                reanchor: None,
                advance_cursor: false,
            })
            .unwrap();
        if pending {
            state
                .close_decision_pending(
                    &frozen.source_trade_id,
                    "{}",
                    "no_fill",
                    frozen.source_epoch,
                )
                .unwrap();
        }
    }

    fn commit_read_fixture(
        continuation: &mut DecisionContinuationV3,
        observations: &mut BTreeMap<u64, SourceObservation>,
    ) {
        let fixed_end = continuation.facts.decision_inputs["fixed_end"]
            .as_i64()
            .unwrap();
        let pages = serde_json::from_value::<Vec<ReconciliationPageEvidence>>(
            continuation.facts.decision_inputs["pages"].clone(),
        )
        .unwrap();
        let payload = crate::bucket_commit::activity_read_commitment_payload_v1(
            continuation.facts.wallet,
            fixed_end,
            continuation.page_occurrences(),
            &pages,
        )
        .unwrap();
        let sequence = continuation.complete_bound().unwrap().sequence.0 + 1;
        let mut commitment = activity_observation(sequence, &payload);
        commitment.source_id = crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID.to_owned();
        commitment.schema_version =
            crate::bucket_commit::ACTIVITY_READ_COMMITMENT_V1_SCHEMA_VERSION;
        commitment.parser_version = crate::bucket_commit::ACTIVITY_READ_COMMITMENT_PARSER_VERSION;
        for page in continuation.page_occurrences() {
            observations
                .get_mut(&page.receipt.sequence.0)
                .unwrap()
                .schema_version = crate::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION;
        }
        *continuation = DecisionContinuationV3::new(
            continuation.facts.clone(),
            continuation.observed_source_receipt,
            continuation.page_occurrences.clone(),
            Some(crate::bucket_commit::ActivityReadCommitmentReceipt::LegacyV1(commitment.receipt)),
        );
        observations.insert(sequence, commitment);
    }

    fn commit_read_fixture_v2(
        continuation: &mut DecisionContinuationV3,
        observations: &mut BTreeMap<u64, SourceObservation>,
    ) {
        let fixed_end = continuation.facts.decision_inputs["fixed_end"]
            .as_i64()
            .unwrap();
        let pages = serde_json::from_value::<Vec<ReconciliationPageEvidence>>(
            continuation.facts.decision_inputs["pages"].clone(),
        )
        .unwrap();
        let payload = crate::bucket_commit::activity_read_commitment_payload(
            continuation.facts.wallet,
            fixed_end,
            continuation.page_occurrences(),
            &pages,
        )
        .unwrap();
        let sequence = continuation.complete_bound().unwrap().sequence.0 + 1;
        let mut commitment = activity_observation(sequence, &payload);
        commitment.source_id = crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID.to_owned();
        commitment.schema_version = crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SCHEMA_VERSION;
        commitment.parser_version = crate::bucket_commit::ACTIVITY_READ_COMMITMENT_PARSER_VERSION;
        for page in continuation.page_occurrences() {
            observations
                .get_mut(&page.receipt.sequence.0)
                .unwrap()
                .schema_version = crate::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION;
        }
        continuation.facts.paper_freshness_policy =
            Some(crate::bucket_commit::PaperFreshnessPolicy {
                activity_ws_enabled: false,
                copy_latency_budget_secs: 2,
            });
        *continuation = DecisionContinuationV3::new(
            continuation.facts.clone(),
            continuation.observed_source_receipt,
            continuation.page_occurrences.clone(),
            Some(
                crate::bucket_commit::ActivityReadCommitmentReceipt::BindingsV2(commitment.receipt),
            ),
        );
        observations.insert(sequence, commitment);
    }

    fn single_read_fixture(
        sequence: u64,
        condition: &str,
        side: &str,
        committed: bool,
    ) -> (DecisionContinuationV3, BTreeMap<u64, SourceObservation>) {
        let mut row = activity_row(condition, condition, "1", "0.5", condition, 100);
        row["side"] = serde_json::json!(side);
        let payload = activity_payload(vec![row]);
        let observation = activity_observation(sequence, &payload);
        let aggregate = parsed_aggregates(&[&payload]).remove(0);
        let components = aggregate.group_id.components();
        let mut frozen = classification_fixture().0.facts;
        frozen.source_trade_id = aggregate.group_id.key().clone();
        frozen.semantic_revision = aggregate.semantic_revision.as_str().to_owned();
        frozen.transaction_hash = components.transaction_hash.clone();
        frozen.wallet = components.wallet;
        frozen.source_epoch = 100;
        frozen.market_id = MarketId(VenueMarketId(condition.to_owned()));
        frozen.outcome_id = components.outcome.unwrap();
        frozen.side = components.side.unwrap();
        frozen.share_amount = aggregate.share_sum;
        frozen.price = aggregate.volume_weighted_price().unwrap();
        let (page, evidence) = activity_page_pair(&observation, &payload, None, 100, 0);
        frozen.decision_inputs = serde_json::json!({"fixed_end":100,"pages":[evidence]});
        let mut continuation = DecisionContinuationV3::new(frozen, None, vec![page], None);
        let mut observations = BTreeMap::from([(sequence, observation)]);
        if committed {
            commit_read_fixture(&mut continuation, &mut observations);
        }
        (continuation, observations)
    }

    fn prefix_at(sequence: Option<u64>) -> TailBinding {
        TailBinding {
            physical_tail: 0,
            last_sequence: sequence.map(EventSeq),
            last_hash: "00".repeat(32),
        }
    }

    #[test]
    fn mixed_schema_anomaly_read_preserves_healthy_selection_and_decision_keys() {
        let (first, first_observations) = single_read_fixture(1, "0xca", "BUY", false);
        let (second, second_observations) = single_read_fixture(2, "0xcb", "BUY", false);
        let first_row: Vec<serde_json::Value> =
            serde_json::from_slice(&first_observations[&1].payload).unwrap();
        let first_payload = activity_payload(vec![
            first_row[0].clone();
            usize::try_from(RECONCILIATION_PAGE_LIMIT)
                .unwrap()
        ]);
        let second_payload = second_observations[&2].payload.clone();
        let healthy = parsed_aggregates(&[&first_payload, &second_payload]);
        let expected = healthy
            .iter()
            .map(|aggregate| {
                (
                    aggregate.group_id.key().clone(),
                    aggregate.semantic_revision.as_str().to_owned(),
                )
            })
            .collect::<HashSet<_>>();
        let mut baseline_keys = None;
        for anomalous in [false, true] {
            let mut rows: Vec<serde_json::Value> = serde_json::from_slice(&second_payload).unwrap();
            if anomalous {
                let mut anomaly = rows[0].clone();
                anomaly["transactionHash"] = serde_json::json!("0xanomaly");
                anomaly["price"] = serde_json::json!("2");
                rows.push(anomaly);
            }
            let terminal_payload = activity_payload(rows);
            let mut observations = BTreeMap::from([
                (1, activity_observation(1, &first_payload)),
                (2, activity_observation(2, &terminal_payload)),
            ]);
            let pages = [
                activity_page_pair(&observations[&1], &first_payload, None, 100, 0),
                activity_page_pair(
                    &observations[&2],
                    &terminal_payload,
                    None,
                    100,
                    RECONCILIATION_PAGE_LIMIT,
                ),
            ];
            let mut evidence = producer_page_evidence(&pages);
            if anomalous {
                evidence[1].anomalies =
                    pe_source_polymarket_public::parse_activity_response_with_acceptance(
                        &terminal_payload,
                        first.facts.wallet,
                        &ActivityParseContext {
                            source_id: SourceId(observations[&2].source_id.clone()),
                            observed_at: observations[&2].observed_at.clone(),
                            received_at: observations[&2].received_at.clone(),
                            transport: ActivityTransport::Replay,
                        },
                        pe_source_polymarket_public::ActivityRowAcceptance::StrictWithAnomalies,
                    )
                    .unwrap()
                    .anomalies;
                assert_eq!(evidence[1].anomalies.len(), 1);
            }
            let dir = tempfile::tempdir().unwrap();
            let state = PaperStateDb::open(&dir.path().join("paper.db")).unwrap();
            for mut continuation in [first.clone(), second.clone()] {
                let aggregate = healthy
                    .iter()
                    .find(|aggregate| {
                        aggregate.group_id.key() == &continuation.facts.source_trade_id
                    })
                    .unwrap();
                continuation.facts.semantic_revision =
                    aggregate.semantic_revision.as_str().to_owned();
                continuation.facts.share_amount = aggregate.share_sum;
                continuation.facts.decision_inputs =
                    serde_json::json!({"fixed_end":100, "pages":evidence});
                continuation.page_occurrences =
                    pages.iter().map(|(page, _)| page.clone()).collect();
                commit_read_fixture_v2(&mut continuation, &mut observations);
                store_read_decision(&state, &continuation, "decision_pending", true);
            }
            if anomalous {
                observations.get_mut(&2).unwrap().schema_version =
                    crate::trade_poller::ACTIVITY_POLL_ANOMALY_PAGE_SCHEMA_VERSION;
            }
            let source = SealedSource::Map(&observations);
            let reads = complete_activity_read_scopes(
                &state.decision_pending_history().unwrap(),
                EventSeq(3),
                source,
            )
            .unwrap();
            assert_eq!(reads.len(), 1);
            assert_eq!(reads[0].aggregates, healthy);
            let universe = source_trade_universe(EventSeq(3), &observations).unwrap();
            assert_eq!(
                universe.keys().cloned().collect::<HashSet<_>>(),
                expected.iter().map(|(id, _)| id.clone()).collect()
            );
            let keys =
                decision_keys_from_source_observations(&state, None, source, &universe, &reads)
                    .unwrap();
            let selected = decision_rows_from_source_observations(
                &state,
                &prefix_at(None),
                &prefix_at(Some(3)),
                &observations,
            )
            .unwrap();
            assert_eq!(
                selected
                    .rows
                    .iter()
                    .map(|row| (row.source_trade_id.clone(), row.semantic_revision.clone()))
                    .collect::<HashSet<_>>(),
                expected
            );
            assert_eq!(
                selected.in_prefix.iter().cloned().collect::<HashSet<_>>(),
                expected
            );
            assert_eq!(
                keys.iter()
                    .map(|(_, id, revision)| (id.clone(), revision.clone()))
                    .collect::<HashSet<_>>(),
                expected
            );
            if let Some(baseline) = &baseline_keys {
                assert_eq!(&keys, baseline);
            } else {
                baseline_keys = Some(keys);
            }
        }
    }

    #[test]
    fn anomaly_counterpart_retirement_adds_no_qualification_decision_identity() {
        let (healthy, mut observations) = single_read_fixture(1, "0xca", "BUY", true);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("paper.db");
        let state = PaperStateDb::open(&path).unwrap();
        store_read_decision(&state, &healthy, "decision_pending", true);
        let before = decision_rows_from_source_observations(
            &state,
            &prefix_at(None),
            &prefix_at(Some(2)),
            &observations,
        )
        .unwrap();
        let mut row = activity_row(
            "0xcb",
            "asset-b",
            "1",
            "0.5",
            "0xanomalous-counterpart",
            100,
        );
        row["timestamp"] = serde_json::json!(100);
        row["outcomeIndex"] = serde_json::json!(0);
        let stream_payload = serde_json::to_vec(&row).unwrap();
        parse_activity_trade_observation(&stream_payload).unwrap();
        let mut stream = activity_observation(3, &stream_payload);
        stream.source_id = crate::activity_ingest::ACTIVITY_WS_SOURCE_ID.to_owned();
        let receipt = stream.receipt;
        observations.insert(3, stream);
        row["usdcSize"] = serde_json::json!("4.212e-7");
        row["conditionId"] = serde_json::json!("0xcc");
        let mut page = activity_observation(4, &activity_payload(vec![row]));
        page.schema_version = crate::trade_poller::ACTIVITY_POLL_ANOMALY_PAGE_SCHEMA_VERSION;
        observations.insert(4, page);
        state.retire_activity_observation(receipt, true).unwrap();
        drop(state);
        let state = PaperStateDb::open(&path).unwrap();
        assert!(state.activity_observation_unbound_retired(receipt).unwrap());
        let selected = decision_rows_from_source_observations(
            &state,
            &prefix_at(None),
            &prefix_at(Some(4)),
            &observations,
        )
        .unwrap();
        assert_eq!(selected.rows, before.rows);
        assert_eq!(selected.in_prefix, before.in_prefix);
        assert_eq!(
            source_trade_universe(EventSeq(4), &observations)
                .unwrap()
                .len(),
            1
        );
    }

    fn assert_selection_results_equal(
        map: Result<SelectedDecisionRows, QualificationError>,
        indexed: Result<(SelectedDecisionRows, TailBinding), QualificationError>,
        expected_binding: &TailBinding,
    ) {
        match (map, indexed) {
            (Ok(map), Ok((indexed, binding))) => {
                assert_eq!(map.rows, indexed.rows);
                assert_eq!(map.in_prefix, indexed.in_prefix);
                assert_eq!(binding.physical_tail, expected_binding.physical_tail);
                assert_eq!(binding.last_sequence, expected_binding.last_sequence);
                assert_eq!(binding.last_hash, expected_binding.last_hash);
            }
            (Err(map), Err(indexed)) => {
                assert_eq!(
                    selection_oracle::qualification_error_variant(&map),
                    selection_oracle::qualification_error_variant(&indexed)
                );
                assert_eq!(map.to_string().as_bytes(), indexed.to_string().as_bytes());
            }
            (map, indexed) => assert_eq!(
                format!("Map: {map:?}"),
                format!("Index: {indexed:?}"),
                "Map/Index selection result variants differ"
            ),
        }
    }

    /// The offline Map adapter and runtime Index adapter preserve the pre-#574 characterization.
    #[test]
    fn qualification_selection_matches_characterization_through_both_adapters() {
        let oracle = include_str!("../tests/fixtures/qualification_selection_oracle.txt");
        let mut map_characterization = selection_oracle::selection_oracle_header();
        for case in selection_oracle::selection_oracle_cases() {
            let fixture = selection_oracle::build_selection_oracle_fixture(case);
            let index = SourceReceiptIndex::replay(&fixture.source_path).unwrap();
            let candidate = fixture.candidate();
            let map = decision_rows_for_source_prefix(
                &fixture.state,
                &fixture.source_path,
                &fixture.start,
                &fixture.sealed,
            );
            let indexed = decision_rows_for_indexed_source_prefix(
                &fixture.state,
                &index,
                &candidate,
                &fixture.start,
            );
            let expected = selection_oracle::expected_selection_oracle_result(oracle, case);
            let map_rendering = selection_oracle::render_selection_oracle_result(map.as_ref());
            assert_eq!(
                map_rendering, expected,
                "Map selection differs for oracle case {case}"
            );
            assert_eq!(
                selection_oracle::render_selection_oracle_result(
                    indexed.as_ref().map(|(selected, _)| selected)
                ),
                expected,
                "Index selection differs for oracle case {case}"
            );
            assert_selection_results_equal(map, indexed, &fixture.sealed);
            map_characterization.push_str(&selection_oracle::selection_oracle_section(
                case,
                &map_rendering,
            ));
        }
        assert_eq!(
            map_characterization, oracle,
            "Map selection differs from the frozen pre-#574 characterization"
        );
    }

    /// A retained pre-#545 terminal row decodes during the full history walk but remains outside
    /// post-Start receipt selection (#584).
    #[test]
    fn selectors_decode_past_a_retained_pre_545_row_and_exclude_it() {
        let fixture = selection_oracle::build_selection_oracle_fixture("post_start_v3");
        let mut legacy = classification_fixture().0.facts;
        legacy.source_trade_id = SourceTradeId(format!("g2:{}", "9".repeat(64)));
        legacy.semantic_revision = "pre-545-semantic".to_owned();
        legacy.transaction_hash = "0xretained-pre-545".to_owned();
        legacy.source_epoch = 99;
        legacy.applied_configuration = crate::bucket_commit::synthetic_legacy17_runtime_config();
        legacy.applied_configuration_hash = legacy.applied_configuration.canonical_hash();
        let proof_json = AppliedEffect {
            effect: pe_position_ledger::LedgerEffect::Trade {
                market_id: legacy.market_id.clone(),
                outcome_id: legacy.outcome_id,
                side: legacy.side,
                amount: legacy.share_amount,
                price: legacy.price,
            },
            clamped_residual: None,
        }
        .to_document()
        .unwrap();
        fixture
            .state
            .commit_activity_bucket(&pe_paper_state::ActivityBucketCommit {
                scope_drops: Vec::new(),
                observation_retirements: Vec::new(),
                unfenced_revisions: Vec::new(),
                scope_drop_boundary_unix: None,
                wallet: legacy.wallet,
                source_epoch: legacy.source_epoch,
                dispositions: vec![pe_paper_state::ActivityDispositionRecord {
                    source_trade_id: legacy.source_trade_id.clone(),
                    transaction_hash: legacy.transaction_hash.clone(),
                    wallet: legacy.wallet,
                    source_epoch: legacy.source_epoch,
                    semantic_revision: legacy.semantic_revision.clone(),
                    activity_type: "trade".to_owned(),
                    disposition: "decision_pending".to_owned(),
                    proof_json,
                    no_copy: None,
                }],
                leader_positions: Vec::new(),
                gate_results: vec![pe_paper_state::EntryGateResultRecord {
                    source_trade_id: legacy.source_trade_id.clone(),
                    wallet: legacy.wallet,
                    market_id: legacy.market_id.clone(),
                    source_epoch: legacy.source_epoch,
                    result: "admitted".to_owned(),
                    history_consumed: true,
                }],
                history_effects: Vec::new(),
                history_status: None,
                pending: vec![pe_paper_state::DecisionPendingRecord {
                    source_trade_id: legacy.source_trade_id.clone(),
                    semantic_revision: legacy.semantic_revision.clone(),
                    wallet: legacy.wallet,
                    source_epoch: legacy.source_epoch,
                    frozen_inputs_json: crate::bucket_commit::pre_545_frozen_inputs(&legacy),
                    updated_at_unix: legacy.source_epoch,
                }],
                fence: None,
                reanchor: None,
                advance_cursor: false,
            })
            .unwrap();
        fixture
            .state
            .close_decision_pending(
                &legacy.source_trade_id,
                "{}",
                "no_fill",
                legacy.source_epoch,
            )
            .unwrap();

        let map = decision_rows_for_source_prefix(
            &fixture.state,
            &fixture.source_path,
            &fixture.start,
            &fixture.sealed,
        )
        .unwrap();
        let index = SourceReceiptIndex::replay(&fixture.source_path).unwrap();
        let (indexed, _) = decision_rows_for_indexed_source_prefix(
            &fixture.state,
            &index,
            &fixture.candidate(),
            &fixture.start,
        )
        .unwrap();
        assert_eq!(map.rows, indexed.rows);
        assert_eq!(map.in_prefix, indexed.in_prefix);
        assert_eq!(map.rows.len(), 1);
        assert!(
            map.rows
                .iter()
                .all(|row| row.source_trade_id != legacy.source_trade_id)
        );
        assert!(
            map.in_prefix
                .iter()
                .all(|(source_trade_id, _)| source_trade_id != &legacy.source_trade_id)
        );
    }

    /// Both #574 adapters return identical point evidence and exact receipt refusals.
    #[test]
    fn sealed_source_map_and_index_adapters_are_equivalent() {
        let fixture = selection_oracle::build_selection_oracle_fixture("post_start_v3");
        let observations = source_observations(&fixture.source_path, &fixture.sealed).unwrap();
        let index = SourceReceiptIndex::replay(&fixture.source_path).unwrap();
        let present = observations.first_key_value().unwrap().1.receipt;
        assert_eq!(
            SealedSource::Map(&observations).receipt(present).unwrap(),
            SealedSource::Index(&index).receipt(present).unwrap()
        );
        assert_eq!(
            SealedSource::Map(&observations)
                .observation(present)
                .unwrap(),
            SealedSource::Index(&index).observation(present).unwrap()
        );

        let absent = AppendReceipt {
            sequence: EventSeq(99),
            this_hash: blake3::hash(b"absent"),
        };
        let wrong_hash = AppendReceipt {
            this_hash: blake3::hash(b"wrong"),
            ..present
        };
        for receipt in [absent, wrong_hash] {
            let map_receipt = SealedSource::Map(&observations)
                .receipt(receipt)
                .unwrap_err();
            let indexed_receipt = SealedSource::Index(&index).receipt(receipt).unwrap_err();
            assert_eq!(
                selection_oracle::qualification_error_variant(&map_receipt),
                selection_oracle::qualification_error_variant(&indexed_receipt)
            );
            assert_eq!(
                map_receipt.to_string().as_bytes(),
                indexed_receipt.to_string().as_bytes()
            );
            let map = SealedSource::Map(&observations)
                .observation(receipt)
                .unwrap_err();
            let indexed = SealedSource::Index(&index)
                .observation(receipt)
                .unwrap_err();
            assert_eq!(
                selection_oracle::qualification_error_variant(&map),
                selection_oracle::qualification_error_variant(&indexed)
            );
            assert_eq!(map.to_string().as_bytes(), indexed.to_string().as_bytes());
        }
    }

    /// An indexed #574 point read maps the underlying risk-input failure without hiding its text.
    #[test]
    fn sealed_source_index_maps_point_read_failure() {
        let fixture = selection_oracle::build_selection_oracle_fixture("post_start_v3");
        let index = SourceReceiptIndex::replay(&fixture.source_path).unwrap();
        let present = index.receipt_at(EventSeq(0)).unwrap().unwrap().0;
        fs::OpenOptions::new()
            .write(true)
            .open(&fixture.source_path)
            .unwrap()
            .set_len(5)
            .unwrap();
        let error = SealedSource::Index(&index)
            .observation(present)
            .unwrap_err();
        assert!(matches!(
            error,
            QualificationError::InsufficientEvidence(ref message)
                if message == "decision source observation 0 could not be read: position price evidence conflicts"
        ));
    }

    /// An uncarried #574 candidate is evidence-insufficient; physical corruption remains EventLog.
    #[test]
    fn indexed_selection_distinguishes_unreached_prefix_from_corruption() {
        for mismatch_hash in [false, true] {
            let fixture = selection_oracle::build_selection_oracle_fixture("post_start_v3");
            let index = SourceReceiptIndex::replay(&fixture.source_path).unwrap();
            let mut candidate = Scanner::verify(&fixture.source_path).unwrap();
            if mismatch_hash {
                candidate.last_hash = blake3::hash(b"different");
            } else {
                fs::OpenOptions::new()
                    .write(true)
                    .open(&fixture.source_path)
                    .unwrap()
                    .set_len(5)
                    .unwrap();
            }
            let error = decision_rows_for_indexed_source_prefix(
                &fixture.state,
                &index,
                &candidate,
                &fixture.start,
            )
            .unwrap_err();
            assert!(matches!(
                error,
                QualificationError::InsufficientEvidence(ref message)
                    if message == "source observations do not reach the sealed sequence/hash prefix"
            ));
        }

        let fixture = selection_oracle::build_selection_oracle_fixture("post_start_v3");
        let index = SourceReceiptIndex::replay(&fixture.source_path).unwrap();
        let candidate = Scanner::verify(&fixture.source_path).unwrap();
        let mut bytes = fs::read(&fixture.source_path).unwrap();
        bytes[10] ^= 1;
        fs::write(&fixture.source_path, bytes).unwrap();
        let error = decision_rows_for_indexed_source_prefix(
            &fixture.state,
            &index,
            &candidate,
            &fixture.start,
        )
        .unwrap_err();
        assert!(matches!(error, QualificationError::EventLog(_)), "{error}");
    }

    /// A stale #574 index cannot reconstruct a page that the candidate file carries.
    #[test]
    fn indexed_selection_refuses_reconstructed_page_absent_from_index() {
        let fixture = selection_oracle::build_selection_oracle_fixture("post_start_v3");
        let candidate = Scanner::verify(&fixture.source_path).unwrap();
        assert!(
            decision_rows_for_source_prefix(
                &fixture.state,
                &fixture.source_path,
                &fixture.start,
                &fixture.sealed,
            )
            .is_ok()
        );
        let error = decision_rows_for_indexed_source_prefix(
            &fixture.state,
            &SourceReceiptIndex::default(),
            &candidate,
            &fixture.start,
        )
        .unwrap_err();
        assert_eq!(
            error.to_string(),
            "insufficient qualification evidence: decision source receipt does not match the sealed source prefix"
        );
    }

    /// PASS: authentic child collapse and coherent request-origin substitution fail against a real V4 commitment; original evidence passes.
    /// FAIL: mutable SQLite proof can redefine a committed complete read while retaining authentic receipts.
    #[test]
    fn read_commitment_rejects_authentic_child_collapse_and_origin_substitution() {
        let (mut continuation, mut observations) = split_source_fixture();
        commit_read_fixture(&mut continuation, &mut observations);
        let temp = tempfile::tempdir().unwrap();
        let state = PaperStateDb::open(&temp.path().join("state.db")).unwrap();
        store_read_decision(&state, &continuation, "decision_pending", true);
        verify_decision_source_inputs(
            &state,
            &replayed_no_copy_decision(&continuation),
            &observations,
        )
        .unwrap();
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
            let error = verify_decision_source_inputs(
                &state,
                &replayed_no_copy_decision(&changed),
                &observations,
            )
            .unwrap_err();
            assert!(error.to_string().contains("commitment differs"), "{error}");
        }
    }

    /// PASS: V3/V4, mixed reads, straddling receipts, and pre-Start websocket membership seal with the exact in-prefix classification; downgrades refuse.
    /// FAIL: service membership disagrees with atomic sealing or erased receipts establish a pre-Start exclusion.
    #[test]
    fn service_and_transactional_sealer_agree_across_read_generations() {
        for generation in [3, 4] {
            let fixture = crate::bucket_commit::continuation_v3_tests::binding_fixture(
                "shared_recorded_correction",
            );
            let state = crate::bucket_commit::continuation_v3_tests::binding_state(&fixture);
            let source_path = fixture.dir.path().join("binding.log");
            let mut observations = source_observations(
                &source_path,
                &TailBinding::from(&Scanner::verify(&source_path).unwrap()),
            )
            .unwrap();
            observations.retain(|_, source| {
                source.source_id == crate::trade_poller::ACTIVITY_POLL_SOURCE_ID
            });
            for source in observations.values_mut() {
                source.schema_version = pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION;
            }
            let connection =
                rusqlite::Connection::open(fixture.dir.path().join("paper.db")).unwrap();
            for row in state.open_decision_pending().unwrap() {
                let original = DecisionContinuationV3::from_durable(&row).unwrap();
                let mut facts = original.facts;
                facts.paper_freshness_policy = None;
                facts.provenance = pe_copy_signal_engine::TradeProvenance::RestPoll;
                let mut continuation =
                    DecisionContinuationV3::new(facts, None, original.page_occurrences, None);
                if generation == 4 {
                    commit_read_fixture(&mut continuation, &mut observations);
                }
                connection.execute(
                    "UPDATE decision_pending SET frozen_inputs_json = ?1 WHERE source_trade_id = ?2",
                    rusqlite::params![serde_json::to_string(&continuation).unwrap(), row.source_trade_id.0],
                ).unwrap();
                state
                    .close_decision_pending(&row.source_trade_id, "{}", "no_fill", 100)
                    .unwrap();
            }
            let sealed = prefix_at(observations.last_key_value().map(|(sequence, _)| *sequence));
            let reads = complete_activity_read_scopes(
                &state.decision_pending_history().unwrap(),
                sealed.last_sequence.unwrap(),
                SealedSource::Map(&observations),
            )
            .unwrap();
            assert_eq!(reads.len(), 1);
            assert_eq!(reads[0].decisions.len(), 2);
            assert_eq!(reads[0].continuation.version(), generation);
            let selected = decision_rows_from_source_observations(
                &state,
                &prefix_at(None),
                &sealed,
                &observations,
            )
            .unwrap();
            assert_eq!(selected.rows.len(), 2);
            assert_eq!(selected.in_prefix.len(), 2);
            state
                .seal_decision_evidence_for_source_prefix(
                    &selected.in_prefix,
                    &selected.in_prefix,
                    sealed.last_sequence,
                )
                .unwrap();
        }
        for generation in [3, 4, 5, 6, 7] {
            let committed = generation >= 4;
            for pre_start_ws in [false, true] {
                let (mut continuation, mut observations) =
                    single_read_fixture(2, "0xfirst", "BUY", committed);
                if generation >= 5 {
                    commit_read_fixture_v2(&mut continuation, &mut observations);
                    if generation == 6 {
                        let mut encoded = serde_json::to_value(&continuation).unwrap();
                        encoded["version"] = serde_json::json!(6);
                        continuation = serde_json::from_value(encoded).unwrap();
                    } else if generation == 7 {
                        continuation = continuation.current_paper();
                    }
                }
                if pre_start_ws {
                    let payload = serde_json::to_vec(&serde_json::json!({"topic":"activity","type":"trades","payload": {
                        "proxyWallet": continuation.facts.wallet.to_string(), "conditionId":"0xfirst", "asset":"0xfirst",
                        "side":"BUY", "size":1, "price":0.5, "timestamp":100, "transactionHash":"0xfirst", "outcomeIndex":0
                    }})).unwrap();
                    let payload = serde_json::to_vec(
                        &serde_json::from_slice::<serde_json::Value>(&payload).unwrap()["payload"],
                    )
                    .unwrap();
                    let mut websocket = activity_observation(1, &payload);
                    websocket.source_id = crate::activity_ingest::ACTIVITY_WS_SOURCE_ID.to_owned();
                    continuation.observed_source_receipt = Some(websocket.receipt);
                    continuation.facts.provenance =
                        pe_copy_signal_engine::TradeProvenance::ActivityWs;
                    observations.insert(1, websocket);
                }
                let temp = tempfile::tempdir().unwrap();
                let path = temp.path().join("state.db");
                let state = PaperStateDb::open(&path).unwrap();
                store_read_decision(&state, &continuation, "decision_pending", true);
                let sealed = prefix_at(Some(if committed { 3 } else { 2 }));
                let selected = decision_rows_from_source_observations(
                    &state,
                    &prefix_at(Some(1)),
                    &sealed,
                    &observations,
                )
                .unwrap();
                assert_eq!(selected.rows.len(), usize::from(!pre_start_ws));
                assert_eq!(selected.in_prefix.len(), 1);
                let keys = selected
                    .rows
                    .iter()
                    .map(|row| (row.source_trade_id.clone(), row.semantic_revision.clone()))
                    .collect::<Vec<_>>();
                state
                    .seal_decision_evidence_for_source_prefix(
                        &keys,
                        &selected.in_prefix,
                        sealed.last_sequence,
                    )
                    .unwrap();
                if committed {
                    for version in [2, 3] {
                        let mut erased = serde_json::to_value(&continuation).unwrap();
                        erased["version"] = serde_json::json!(version);
                        erased.as_object_mut().unwrap().remove("source_authority");
                        erased.as_object_mut().unwrap().remove("read_commitment");
                        erased
                            .as_object_mut()
                            .unwrap()
                            .remove("paper_freshness_policy");
                        if version == 2 {
                            let legacy = crate::bucket_commit::synthetic_legacy17_runtime_config();
                            erased["applied_configuration_hash"] =
                                serde_json::json!(legacy.canonical_hash());
                            erased["applied_configuration"] = serde_json::to_value(legacy).unwrap();
                            crate::bucket_commit::pre_545_applied_configuration(&mut erased);
                            erased.as_object_mut().unwrap().remove("page_occurrences");
                            erased
                                .as_object_mut()
                                .unwrap()
                                .remove("observed_source_receipt");
                        }
                        rusqlite::Connection::open(&path)
                            .unwrap()
                            .execute(
                                "UPDATE decision_pending SET frozen_inputs_json = ?1",
                                [erased.to_string()],
                            )
                            .unwrap();
                        assert!(
                            decision_rows_from_source_observations(
                                &state,
                                &prefix_at(Some(1)),
                                &sealed,
                                &observations
                            )
                            .is_err()
                        );
                        if version == 3 {
                            assert!(
                                state
                                    .seal_decision_evidence_for_source_prefix(
                                        &[],
                                        &[],
                                        sealed.last_sequence
                                    )
                                    .is_err()
                            );
                        }
                        if version == 2 {
                            assert!(
                                state
                                    .seal_decision_evidence_for_source_prefix(
                                        &keys,
                                        &selected.in_prefix,
                                        sealed.last_sequence
                                    )
                                    .is_err()
                            );
                        }
                    }
                }
            }
        }
        for generation in [3, 4, 5] {
            let committed = generation >= 4;
            let (mut continuation, mut observations) =
                single_read_fixture(2, "0xstraddling", "BUY", false);
            let first_payload = full_page_with_target(
                activity_row("0xearlier", "earlier", "1", "0.5", "0xearlier", 100),
                100,
            );
            let first = activity_observation(1, &first_payload);
            let second = observations[&2].clone();
            let pages = [
                activity_page_pair(&first, &first_payload, None, 100, 0),
                activity_page_pair(
                    &second,
                    &second.payload,
                    None,
                    100,
                    RECONCILIATION_PAGE_LIMIT,
                ),
            ];
            continuation.page_occurrences = pages.iter().map(|(page, _)| page.clone()).collect();
            continuation.facts.decision_inputs["pages"] =
                serde_json::to_value(producer_page_evidence(&pages)).unwrap();
            observations.insert(1, first);
            if committed {
                if generation == 5 {
                    commit_read_fixture_v2(&mut continuation, &mut observations);
                } else {
                    commit_read_fixture(&mut continuation, &mut observations);
                }
            }
            let temp = tempfile::tempdir().unwrap();
            let state = PaperStateDb::open(&temp.path().join("straddling.db")).unwrap();
            store_read_decision(&state, &continuation, "decision_pending", true);
            let sealed = prefix_at(Some(if committed { 3 } else { 2 }));
            let selected = decision_rows_from_source_observations(
                &state,
                &prefix_at(Some(1)),
                &sealed,
                &observations,
            )
            .unwrap();
            assert_eq!(selected.rows.len(), 1);
            assert_eq!(selected.in_prefix.len(), 1);
            state
                .seal_decision_evidence_for_source_prefix(
                    &selected.in_prefix,
                    &selected.in_prefix,
                    sealed.last_sequence,
                )
                .unwrap();
            if committed {
                observations.get_mut(&1).unwrap().schema_version =
                    pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION;
                let error = decision_rows_from_source_observations(
                    &state,
                    &prefix_at(Some(1)),
                    &sealed,
                    &observations,
                )
                .unwrap_err();
                assert!(error.to_string().contains("page generation differs"));
                assert!(
                    state
                        .seal_decision_evidence_for_source_prefix(&[], &[], sealed.last_sequence)
                        .is_err()
                );
            }
        }
        let (historical, mut observations) = single_read_fixture(1, "0xold", "BUY", false);
        let (committed, newer) = single_read_fixture(2, "0xnew", "BUY", true);
        observations.extend(newer);
        let temp = tempfile::tempdir().unwrap();
        let state = PaperStateDb::open(&temp.path().join("mixed.db")).unwrap();
        store_read_decision(&state, &historical, "decision_pending", true);
        store_read_decision(&state, &committed, "decision_pending", true);
        let selected = decision_rows_from_source_observations(
            &state,
            &prefix_at(None),
            &prefix_at(Some(3)),
            &observations,
        )
        .unwrap();
        assert_eq!(selected.rows.len(), 2);
        state
            .seal_decision_evidence_for_source_prefix(
                &selected.in_prefix,
                &selected.in_prefix,
                Some(EventSeq(3)),
            )
            .unwrap();
    }

    /// PASS: the source verifier refuses different generations claiming one read; the sealer
    /// still classifies both receipt-bearing rows and refuses an omitted row.
    #[test]
    fn shared_read_generation_disagreement_cannot_hide_a_row() {
        let (mut first, mut observations) = single_read_fixture(2, "first", "BUY", false);
        commit_read_fixture_v2(&mut first, &mut observations);
        let mut facts = first.facts.clone();
        facts.source_trade_id = SourceTradeId(format!("g2:{}", "b".repeat(64)));
        facts.paper_freshness_policy = None;
        let second = DecisionContinuationV3::new(
            facts,
            None,
            first.page_occurrences.clone(),
            first
                .read_commitment
                .map(crate::bucket_commit::ActivityReadCommitmentReceipt::LegacyV1),
        );
        let temp = tempfile::tempdir().unwrap();
        let state = PaperStateDb::open(&temp.path().join("shared.db")).unwrap();
        store_read_decision(&state, &first, "decision_pending", true);
        store_read_decision(&state, &second, "decision_pending", true);
        let rows = state.decision_pending_history().unwrap();
        assert!(
            complete_activity_read_scopes(&rows, EventSeq(3), SealedSource::Map(&observations))
                .is_err()
        );
        let first_key = (
            first.facts.source_trade_id.clone(),
            first.facts.semantic_revision.clone(),
        );
        let second_key = (
            second.facts.source_trade_id.clone(),
            second.facts.semantic_revision.clone(),
        );
        assert!(
            state
                .seal_decision_evidence_for_source_prefix(
                    &[],
                    std::slice::from_ref(&first_key),
                    Some(EventSeq(3))
                )
                .is_err()
        );
        state
            .seal_decision_evidence_for_source_prefix(
                &[],
                &[first_key, second_key],
                Some(EventSeq(3)),
            )
            .unwrap();
    }

    /// PASS: a durable post-Start SELL needs no decision, while decision_pending needs terminal receipt-bearing evidence.
    /// FAIL: non-admitted trades block selection or missing/open/V2 decisions satisfy completeness.
    #[test]
    fn post_start_non_admitted_trade_does_not_block_selection() {
        for disposition in ["not_buy", "decision_pending"] {
            let (continuation, observations) = single_read_fixture(2, "0xsell", "SELL", true);
            let temp = tempfile::tempdir().unwrap();
            let state = PaperStateDb::open(&temp.path().join("state.db")).unwrap();
            store_read_decision(&state, &continuation, disposition, false);
            let result = decision_rows_from_source_observations(
                &state,
                &prefix_at(Some(1)),
                &prefix_at(Some(3)),
                &observations,
            );
            if disposition == "not_buy" {
                assert!(result.unwrap().rows.is_empty());
            } else {
                assert!(
                    result
                        .unwrap_err()
                        .to_string()
                        .contains("has no reconstructable receipt-bearing decision")
                );
            }
        }
        for mutation in 0..4 {
            let (mut continuation, observations) = single_read_fixture(2, "0xpending", "BUY", true);
            if mutation == 1 {
                continuation.facts.applied_configuration =
                    crate::bucket_commit::synthetic_legacy17_runtime_config();
                continuation.facts.applied_configuration_hash =
                    continuation.facts.applied_configuration.canonical_hash();
            }
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("state.db");
            let state = PaperStateDb::open(&path).unwrap();
            store_read_decision(&state, &continuation, "decision_pending", true);
            let connection = rusqlite::Connection::open(path).unwrap();
            match mutation {
                0 => {
                    connection.execute("UPDATE decision_pending SET state = 'open', terminal_disposition = NULL", []).unwrap();
                }
                1 => {
                    let mut erased = serde_json::to_value(&continuation).unwrap();
                    erased["version"] = serde_json::json!(2);
                    crate::bucket_commit::pre_545_applied_configuration(&mut erased);
                    for key in [
                        "read_commitment",
                        "page_occurrences",
                        "observed_source_receipt",
                    ] {
                        erased.as_object_mut().unwrap().remove(key);
                    }
                    connection
                        .execute(
                            "UPDATE decision_pending SET frozen_inputs_json = ?1",
                            [erased.to_string()],
                        )
                        .unwrap();
                }
                2 => {
                    connection
                        .execute(
                            "UPDATE activity_groups SET semantic_revision = 'different'",
                            [],
                        )
                        .unwrap();
                }
                _ => {
                    let mut changed = continuation.clone();
                    changed.facts.decision_inputs["fixed_end"] = serde_json::json!(101);
                    connection
                        .execute(
                            "UPDATE decision_pending SET frozen_inputs_json = ?1",
                            [serde_json::to_string(&changed).unwrap()],
                        )
                        .unwrap();
                }
            }
            let error = decision_rows_from_source_observations(
                &state,
                &prefix_at(Some(1)),
                &prefix_at(Some(3)),
                &observations,
            )
            .unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("has no reconstructable receipt-bearing decision"),
                "{error}"
            );
        }
    }

    /// PASS: authentic 4/v1 and 5/v2 selection succeeds; missing, wrong, out-of-prefix,
    /// downgraded, and cross-paired commitments fail over successor pages.
    /// FAIL: erased or substituted commitment evidence enters a sealed selection.
    #[test]
    fn read_commitment_missing_wrong_out_of_prefix_or_downgraded_fails() {
        for version in [4, 5] {
            let (mut continuation, mut observations) =
                single_read_fixture(2, "0xtarget", "BUY", true);
            if version == 5 {
                commit_read_fixture_v2(&mut continuation, &mut observations);
            }
            for mutation in 0..6 {
                let temp = tempfile::tempdir().unwrap();
                let path = temp.path().join("state.db");
                let state = PaperStateDb::open(&path).unwrap();
                store_read_decision(&state, &continuation, "decision_pending", true);
                assert!(
                    decision_rows_from_source_observations(
                        &state,
                        &prefix_at(Some(1)),
                        &prefix_at(Some(3)),
                        &observations,
                    )
                    .is_ok(),
                    "authentic generation {version}",
                );
                let mut changed = serde_json::to_value(&continuation).unwrap();
                let mut source = observations.clone();
                match mutation {
                    0 => {
                        changed.as_object_mut().unwrap().remove("read_commitment");
                    }
                    1 => {
                        changed["read_commitment"]["this_hash"] =
                            serde_json::json!(blake3::hash(b"wrong").to_hex().to_string());
                    }
                    2 => {}
                    3 => {
                        changed["version"] = serde_json::json!(3);
                        changed.as_object_mut().unwrap().remove("read_commitment");
                        changed
                            .as_object_mut()
                            .unwrap()
                            .remove("paper_freshness_policy");
                    }
                    4 => {
                        source.get_mut(&3).unwrap().source_id =
                            crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned();
                    }
                    _ => {
                        changed["version"] = serde_json::json!(if version == 5 { 4 } else { 5 });
                        if version == 5 {
                            changed
                                .as_object_mut()
                                .unwrap()
                                .remove("paper_freshness_policy");
                        } else {
                            changed["paper_freshness_policy"] = serde_json::json!({
                                "activity_ws_enabled": false,
                                "copy_latency_budget_secs": 2,
                            });
                        }
                    }
                }
                rusqlite::Connection::open(&path)
                    .unwrap()
                    .execute(
                        "UPDATE decision_pending SET frozen_inputs_json = ?1",
                        [changed.to_string()],
                    )
                    .unwrap();
                let sealed = prefix_at(Some(if mutation == 2 { 2 } else { 3 }));
                assert!(
                    decision_rows_from_source_observations(
                        &state,
                        &prefix_at(Some(1)),
                        &sealed,
                        &source
                    )
                    .is_err(),
                    "generation {version}, mutation {mutation}",
                );
            }
        }
    }
    /// PASS: an authentic nonempty binding selects identically through map/index and transactional sealing,
    /// including a pre-Start stream with post-Start history and a recorded history identity correction.
    #[test]
    fn corrected_binding_selection_and_sealing_agree_through_both_adapters() {
        for case in [
            "valid",
            "recorded_correction",
            "shared_read",
            "shared_recorded_correction",
        ] {
            for pre_start_stream in [false, true] {
                let fixture = crate::bucket_commit::continuation_v3_tests::binding_fixture(case);
                let continuation = &fixture.continuation;
                let state = crate::bucket_commit::continuation_v3_tests::binding_state(&fixture);
                for row in state.open_decision_pending().unwrap() {
                    state
                        .close_decision_pending(&row.source_trade_id, "{}", "no_fill", 100)
                        .unwrap();
                }
                let source_path = fixture.dir.path().join("binding.log");
                let candidate = Scanner::verify(&source_path).unwrap();
                let sealed = TailBinding::from(&candidate);
                let start = prefix_at(pre_start_stream.then_some(0));
                let map =
                    decision_rows_for_source_prefix(&state, &source_path, &start, &sealed).unwrap();
                let (indexed, binding) = decision_rows_for_indexed_source_prefix(
                    &state,
                    &fixture.index,
                    &candidate,
                    &start,
                )
                .unwrap();
                assert_eq!(map.rows, indexed.rows);
                assert_eq!(map.in_prefix, indexed.in_prefix);
                assert_eq!(binding, sealed);
                let decisions = if case.starts_with("shared_") { 2 } else { 1 };
                assert_eq!(map.rows.len(), decisions - usize::from(pre_start_stream));
                assert_eq!(map.in_prefix.len(), decisions);
                let keys = map
                    .rows
                    .iter()
                    .map(|row| (row.source_trade_id.clone(), row.semantic_revision.clone()))
                    .collect::<Vec<_>>();
                state
                    .seal_decision_evidence_for_source_prefix(
                        &keys,
                        &map.in_prefix,
                        sealed.last_sequence,
                    )
                    .unwrap();
                let observations = source_observations(&source_path, &sealed).unwrap();
                verify_decision_source_inputs(
                    &state,
                    &replayed_no_copy_decision(continuation),
                    &observations,
                )
                .unwrap();
                // The same recorded correction cannot authorize an unrelated frozen target.
                let mut altered = continuation.clone();
                altered.facts.market_id = MarketId(VenueMarketId("unbound".to_owned()));
                assert!(
                    verify_decision_source_inputs(
                        &state,
                        &replayed_no_copy_decision(&altered),
                        &observations
                    )
                    .is_err()
                );
            }
        }
    }

    /// A commitment-only read can account for a REST history identity disposed under its
    /// authenticated websocket identity, even when no decision continuation was recorded.
    #[test]
    fn disposed_stream_binding_accounts_for_history_trade_without_a_decision() {
        for (case, pending, accepted) in [
            ("disposed_valid", false, true),
            ("disposed_no_binding", false, false),
            ("disposed_valid", true, false),
            ("disposed_invalid_occurrence", false, false),
        ] {
            let fixture = crate::bucket_commit::continuation_v3_tests::binding_fixture(case);
            let source_path = fixture.dir.path().join("binding.log");
            let stream_receipt = fixture.continuation.observed_source_receipt.unwrap();
            let stream = fixture.index.source_envelope(stream_receipt).unwrap();
            let stream = parse_activity_trade_observation(&stream.payload).unwrap();
            let mut disposed = fixture.continuation.clone();
            disposed.facts.source_trade_id = stream.group_id.key().clone();
            let state = PaperStateDb::open(&fixture.dir.path().join("disposed.db")).unwrap();
            store_read_decision(
                &state,
                &disposed,
                if pending {
                    "decision_pending"
                } else {
                    "stale_activity_ws_past_copy_budget"
                },
                pending,
            );
            let candidate = Scanner::verify(&source_path).unwrap();
            let sealed = TailBinding::from(&candidate);
            let start = prefix_at(Some(stream_receipt.sequence.0));
            let map = decision_rows_for_source_prefix(&state, &source_path, &start, &sealed);
            let indexed =
                decision_rows_for_indexed_source_prefix(&state, &fixture.index, &candidate, &start);
            if accepted {
                assert!(map.is_ok(), "case={case}: {map:?}");
                assert!(indexed.is_ok(), "case={case}: {indexed:?}");
            } else {
                assert!(
                    matches!(&map,
                    Err(QualificationError::InsufficientEvidence(message))
                        if message.contains("has no durable activity group")),
                    "case={case}, pending={pending}: {map:?}"
                );
            }
            assert_selection_results_equal(map, indexed, &sealed);
        }
    }

    /// PASS: both selectors authenticate a bound sibling before transactional sealing, even
    /// when its altered effective identity agrees with a tampered durable correction.
    /// FAIL: an authentic representative lets a sibling's unsupported condition/outcome seal.
    #[test]
    fn shared_read_sibling_identity_is_authenticated_before_selection_and_sealing() {
        for field in ["condition", "outcome"] {
            let mut fixture = crate::bucket_commit::continuation_v3_tests::binding_fixture(
                "shared_recorded_correction",
            );
            let source_path = fixture.dir.path().join("binding.log");
            let aggregate = fixture
                .continuation
                .reconstruct_complete_activity_read(&mut |receipt| {
                    fixture
                        .index
                        .source_envelope(receipt)
                        .map(CompleteActivityPage::from)
                })
                .unwrap()
                .into_iter()
                .find(|aggregate| {
                    aggregate.group_id.key() != &fixture.continuation.facts.source_trade_id
                })
                .unwrap();
            let mut commitment: crate::bucket_commit::ActivityReadCommitment =
                serde_json::from_slice(
                    &fixture
                        .index
                        .source_envelope(fixture.continuation.read_commitment.unwrap())
                        .unwrap()
                        .payload,
                )
                .unwrap();
            // Bind the second history leg too; the original fixture's bound leg sorts first.
            let stream_payload = serde_json::to_vec(&serde_json::json!({
                "proxyWallet": fixture.continuation.facts.wallet.to_string(),
                "conditionId": "0xa3", "asset": "456", "side": "BUY", "size": 1,
                "price": 0.5, "timestamp": 99, "transactionHash": "tx", "outcomeIndex": 0
            }))
            .unwrap();
            let stream = parse_activity_trade_observation(&stream_payload).unwrap();
            let metadata = br#"[{"conditionId":"0xa3","clobTokenIds":["456","789"]}]"#.to_vec();
            let metadata_hash =
                pe_source_polymarket_public::canonical_page_hash(&metadata).unwrap();
            let at = OffsetDateTime::from_unix_timestamp(100).unwrap();
            let mut writer = Writer::open(&source_path).unwrap();
            let mut append = |source: &str, schema, parser, payload| {
                writer
                    .append_synced(EnvelopeIn {
                        source_id: SourceId(source.to_owned()),
                        schema_version: schema,
                        parser_version: parser,
                        observed_at: SourceTimestamp(at),
                        received_at: ReceivedAt(at),
                        content_type: ContentType::Json,
                        payload,
                    })
                    .unwrap()
            };
            let stream_receipt = append(
                crate::activity_ingest::ACTIVITY_WS_SOURCE_ID,
                2,
                2,
                stream_payload,
            );
            let metadata_receipt = append(
                GAMMA_MARKETS_SOURCE_ID,
                GAMMA_MARKETS_SCHEMA_VERSION,
                GAMMA_MARKETS_PARSER_VERSION,
                metadata,
            );
            commitment
                .bindings
                .as_mut()
                .unwrap()
                .push(crate::bucket_commit::ObservationBinding {
                    counterpart_basis_receipt: None,
                    frame_admission_receipt: None,
                    stream_group_id: stream.group_id.key().clone(),
                    stream_receipt,
                    history_group_id: aggregate.group_id.key().clone(),
                    semantic_revision: aggregate.semantic_revision.as_str().to_owned(),
                    page_raw_hash: fixture.continuation.page_occurrences()[0].raw_hash.clone(),
                    page_occurrence_index: 0,
                    identity_provenance: Some(crate::asset_identity::IdentityProvenance {
                        asset: pe_core_types::PolymarketTokenId("456".to_owned()),
                        source_log_sequence: metadata_receipt.sequence.0,
                        canonical_page_hash: metadata_hash.clone(),
                    }),
                    identity_receipt: Some(metadata_receipt),
                });
            let payload = crate::bucket_commit::activity_read_commitment_payload_v2(
                fixture.continuation.facts.wallet,
                100,
                fixture.continuation.page_occurrences(),
                &serde_json::from_value::<Vec<ReconciliationPageEvidence>>(
                    fixture.continuation.facts.decision_inputs["pages"].clone(),
                )
                .unwrap(),
                commitment.bindings.as_ref().unwrap(),
            )
            .unwrap();
            fixture.continuation.read_commitment = Some(append(
                crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID,
                crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SCHEMA_VERSION,
                crate::bucket_commit::ACTIVITY_READ_COMMITMENT_PARSER_VERSION,
                payload,
            ));
            drop(writer);
            fixture.index = SourceReceiptIndex::replay(&source_path).unwrap();
            let state = crate::bucket_commit::continuation_v3_tests::binding_state(&fixture);
            for row in state.open_decision_pending().unwrap() {
                state
                    .close_decision_pending(&row.source_trade_id, "{}", "no_fill", 100)
                    .unwrap();
            }
            let rows = state.decision_pending_history().unwrap();
            assert_eq!(rows.len(), 2);
            let id = aggregate.group_id.key();
            assert_eq!(
                &rows[1].source_trade_id, id,
                "bound row must be the sibling"
            );
            let representative = rows[0].clone();
            let candidate = Scanner::verify(&source_path).unwrap();
            let sealed = TailBinding::from(&candidate);
            let start = prefix_at(None);
            let select = |indexed| {
                if indexed {
                    decision_rows_for_indexed_source_prefix(
                        &state,
                        &fixture.index,
                        &candidate,
                        &start,
                    )
                    .map(|(selected, binding)| {
                        assert_eq!(binding, sealed);
                        selected
                    })
                } else {
                    decision_rows_for_source_prefix(&state, &source_path, &start, &sealed)
                }
            };
            let seal = |selected: SelectedDecisionRows| -> Result<_, QualificationError> {
                assert_eq!(selected.rows.len(), 2);
                assert_eq!(selected.in_prefix.len(), 2);
                let keys = selected
                    .rows
                    .iter()
                    .map(|row| (row.source_trade_id.clone(), row.semantic_revision.clone()))
                    .collect::<Vec<_>>();
                Ok(state.seal_decision_evidence_for_source_prefix(
                    &keys,
                    &selected.in_prefix,
                    sealed.last_sequence,
                )?)
            };
            let authentic = select(false).and_then(seal).unwrap();
            assert_eq!(authentic, select(true).and_then(seal).unwrap());

            let mut continuation = DecisionContinuationV3::from_durable(&rows[1]).unwrap();
            if field == "condition" {
                continuation.facts.market_id = MarketId(VenueMarketId("unbound".to_owned()));
            } else {
                continuation.facts.outcome_id = OutcomeId(1);
            }
            let mutation = LedgerMutation::from_activity(&aggregate)
                .unwrap()
                .with_verified_identity(
                    MarketOutcomeId::new(
                        continuation.facts.market_id.clone(),
                        continuation.facts.outcome_id,
                    ),
                    metadata_hash,
                );
            verify_decision_continuation_facts(
                &aggregate,
                &continuation.facts,
                mutation.effect.correction(),
            )
            .unwrap();
            let proof = AppliedEffect {
                effect: mutation.effect,
                clamped_residual: None,
            }
            .to_document()
            .unwrap();
            let connection =
                rusqlite::Connection::open(fixture.dir.path().join("paper.db")).unwrap();
            assert_eq!(
                connection
                    .execute(
                        "UPDATE decision_pending SET frozen_inputs_json = ?1 WHERE source_trade_id = ?2",
                        rusqlite::params![serde_json::to_string(&continuation).unwrap(), id.0],
                    )
                    .unwrap(),
                1
            );
            assert_eq!(
                connection
                    .execute(
                        "UPDATE activity_groups SET proof_json = ?1 WHERE source_trade_id = ?2",
                        rusqlite::params![proof, id.0],
                    )
                    .unwrap(),
                1
            );
            assert_eq!(state.decision_pending_history().unwrap()[0], representative);
            for indexed in [false, true] {
                let result = select(indexed).and_then(seal);
                assert!(
                    result.is_err(),
                    "{field}, indexed={indexed}: tampered sibling reached transactional sealing"
                );
                let error = result.unwrap_err();
                assert!(
                    matches!(&error, QualificationError::InsufficientEvidence(message)
                        if message.contains("binding metadata differs from the effective target identity")),
                    "{field}, indexed={indexed}: {error}"
                );
            }
        }
    }

    /// PASS: two authentic reads cannot redirect the same stream group to conflicting history targets.
    #[test]
    fn corrected_binding_selection_rejects_conflicting_targets() {
        let dir = tempfile::tempdir().unwrap();
        let source_path = dir.path().join("source.log");
        let mut writer = Writer::open(&source_path).unwrap();
        let (first, _, _) =
            crate::bucket_commit::continuation_v3_tests::append_binding_read("valid", &mut writer);
        let (second, _, _) = crate::bucket_commit::continuation_v3_tests::append_binding_read(
            "other_target",
            &mut writer,
        );
        assert_ne!(first.facts.source_trade_id, second.facts.source_trade_id);
        drop(writer);
        let state = PaperStateDb::open(&dir.path().join("state.db")).unwrap();
        store_read_decision(&state, &first, "decision_pending", true);
        store_read_decision(&state, &second, "decision_pending", true);
        let index = SourceReceiptIndex::replay(&source_path).unwrap();
        for continuation in [&first, &second] {
            continuation.observation_from_receipt_index(&index).unwrap();
        }
        let candidate = Scanner::verify(&source_path).unwrap();
        let sealed = TailBinding::from(&candidate);
        let map = decision_rows_for_source_prefix(&state, &source_path, &prefix_at(None), &sealed)
            .unwrap_err();
        let indexed =
            decision_rows_for_indexed_source_prefix(&state, &index, &candidate, &prefix_at(None))
                .unwrap_err();
        assert!(
            map.to_string()
                .contains("disagree about an observation binding target"),
            "{map}"
        );
        assert_eq!(map.to_string(), indexed.to_string());
    }

    /// PASS: two authentic, differently stamped observations bound to one history identity in
    /// separate reads select in both selectors, as the commit path's verifier accepts them.
    #[test]
    fn corrected_binding_selection_accepts_two_observations_of_one_target() {
        let dir = tempfile::tempdir().unwrap();
        let source_path = dir.path().join("source.log");
        let mut writer = Writer::open(&source_path).unwrap();
        let (first, _, _) =
            crate::bucket_commit::continuation_v3_tests::append_binding_read("valid", &mut writer);
        let (alias, _, _) =
            crate::bucket_commit::continuation_v3_tests::append_binding_read("alias", &mut writer);
        assert_eq!(first.facts.source_trade_id, alias.facts.source_trade_id);
        drop(writer);
        let state = PaperStateDb::open(&dir.path().join("state.db")).unwrap();
        store_read_decision(&state, &first, "decision_pending", true);
        let index = SourceReceiptIndex::replay(&source_path).unwrap();
        let streams = [&first, &alias].map(|continuation| {
            let observation = continuation
                .observation_from_receipt_index(&index)
                .unwrap()
                .unwrap();
            let stream = index.source_envelope(observation.source_receipt).unwrap();
            parse_activity_trade_observation(&stream.payload)
                .unwrap()
                .group_id
                .key()
                .clone()
        });
        assert_ne!(
            streams[0], streams[1],
            "the two observations carry different stamps"
        );
        let candidate = Scanner::verify(&source_path).unwrap();
        let sealed = TailBinding::from(&candidate);
        let map = decision_rows_for_source_prefix(&state, &source_path, &prefix_at(None), &sealed);
        let indexed =
            decision_rows_for_indexed_source_prefix(&state, &index, &candidate, &prefix_at(None));
        assert!(map.is_ok(), "{map:?}");
        assert_selection_results_equal(map, indexed, &sealed);
    }

    /// The observation identity a binding read recorded.
    fn stream_key(
        index: &SourceReceiptIndex,
        continuation: &DecisionContinuationV3,
    ) -> pe_core_types::SourceTradeId {
        let stream = index
            .source_envelope(continuation.observed_source_receipt.unwrap())
            .unwrap();
        parse_activity_trade_observation(&stream.payload)
            .unwrap()
            .group_id
            .key()
            .clone()
    }

    /// Record a read's observation group, disposed before any decision or decision-pending.
    fn record_observation_group(
        state: &PaperStateDb,
        index: &SourceReceiptIndex,
        continuation: &DecisionContinuationV3,
        pending: bool,
    ) {
        let mut observation = continuation.clone();
        observation.facts.source_trade_id = stream_key(index, continuation);
        store_read_decision(
            state,
            &observation,
            if pending {
                "decision_pending"
            } else {
                "stale_activity_ws_past_copy_budget"
            },
            pending,
        );
    }

    /// Both selectors over the whole recorded prefix agree; an accepted selection then seals.
    fn select_both_and_seal(
        state: &PaperStateDb,
        source_path: &Path,
    ) -> Result<(), QualificationError> {
        let index = SourceReceiptIndex::replay(source_path).unwrap();
        let candidate = Scanner::verify(source_path).unwrap();
        let sealed = TailBinding::from(&candidate);
        let select =
            || decision_rows_for_source_prefix(state, source_path, &prefix_at(None), &sealed);
        assert_selection_results_equal(
            select(),
            decision_rows_for_indexed_source_prefix(state, &index, &candidate, &prefix_at(None)),
            &sealed,
        );
        let selected = select()?;
        let keys = selected
            .rows
            .iter()
            .map(|row| (row.source_trade_id.clone(), row.semantic_revision.clone()))
            .collect::<Vec<_>>();
        state.seal_decision_evidence_for_source_prefix(
            &keys,
            &selected.in_prefix,
            sealed.last_sequence,
        )?;
        Ok(())
    }

    /// PASS: an absent history identity with two corrected observations is accounted for, and
    /// seals, only when both observation groups are durable and disposed without a decision.
    #[test]
    fn absent_history_needs_every_bound_observation_disposed() {
        for (second, accepted) in [(Some(false), true), (None, false), (Some(true), false)] {
            let dir = tempfile::tempdir().unwrap();
            let source_path = dir.path().join("source.log");
            let mut writer = Writer::open(&source_path).unwrap();
            let (first, _, _) = crate::bucket_commit::continuation_v3_tests::append_binding_read(
                "disposed_valid",
                &mut writer,
            );
            let (alias, _, _) = crate::bucket_commit::continuation_v3_tests::append_binding_read(
                "disposed_alias",
                &mut writer,
            );
            drop(writer);
            let index = SourceReceiptIndex::replay(&source_path).unwrap();
            assert_eq!(first.facts.source_trade_id, alias.facts.source_trade_id);
            assert_ne!(stream_key(&index, &first), stream_key(&index, &alias));
            let state = PaperStateDb::open(&dir.path().join("state.db")).unwrap();
            record_observation_group(&state, &index, &first, false);
            if let Some(pending) = second {
                record_observation_group(&state, &index, &alias, pending);
            }
            let result = select_both_and_seal(&state, &source_path);
            if accepted {
                result.unwrap();
            } else {
                assert!(
                    matches!(&result, Err(QualificationError::InsufficientEvidence(message))
                        if message.contains("has no durable activity group")),
                    "second={second:?}: {result:?}"
                );
            }
        }
    }

    /// PASS: an authentic exact observation of an absent history identity keeps it unaccounted
    /// for beside a disposed corrected observation; without it, #719's exemption still applies.
    #[test]
    fn absent_history_with_an_exact_observation_is_not_excused() {
        for exact in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source_path = dir.path().join("source.log");
            let mut writer = Writer::open(&source_path).unwrap();
            let (corrected, _, _) =
                crate::bucket_commit::continuation_v3_tests::append_binding_read(
                    "valid",
                    &mut writer,
                );
            if exact {
                let (exact_read, _, _) =
                    crate::bucket_commit::continuation_v3_tests::append_binding_read(
                        "exact",
                        &mut writer,
                    );
                assert_eq!(
                    exact_read.facts.source_trade_id,
                    corrected.facts.source_trade_id
                );
            }
            drop(writer);
            let index = SourceReceiptIndex::replay(&source_path).unwrap();
            let state = PaperStateDb::open(&dir.path().join("state.db")).unwrap();
            record_observation_group(&state, &index, &corrected, false);
            let result = select_both_and_seal(&state, &source_path);
            if exact {
                assert!(
                    matches!(&result, Err(QualificationError::InsufficientEvidence(message))
                        if message.contains("has no durable activity group")),
                    "{result:?}"
                );
            } else {
                result.unwrap();
            }
        }
    }

    /// PASS: one observation bound exactly to its own history identity and, after a crash before
    /// that bucket committed, to a different corrected identity fails both selectors, also when an
    /// inauthentic exact commitment of the same observation was recorded first.
    #[test]
    fn exact_and_corrected_targets_of_one_observation_disagree() {
        for masked in [false, true] {
            exact_and_corrected_targets_disagree(masked);
        }
    }

    fn exact_and_corrected_targets_disagree(masked: bool) {
        let dir = tempfile::tempdir().unwrap();
        let source_path = dir.path().join("source.log");
        let mut writer = Writer::open(&source_path).unwrap();
        if masked {
            crate::bucket_commit::continuation_v3_tests::append_binding_read(
                "exact_digest",
                &mut writer,
            );
        }
        let (exact, _, _) =
            crate::bucket_commit::continuation_v3_tests::append_binding_read("exact", &mut writer);
        let (corrected, _, _) = crate::bucket_commit::continuation_v3_tests::append_binding_read(
            "exact_other_target",
            &mut writer,
        );
        drop(writer);
        let index = SourceReceiptIndex::replay(&source_path).unwrap();
        assert_eq!(stream_key(&index, &exact), exact.facts.source_trade_id);
        assert_eq!(stream_key(&index, &exact), stream_key(&index, &corrected));
        assert_ne!(exact.facts.source_trade_id, corrected.facts.source_trade_id);
        let state = PaperStateDb::open(&dir.path().join("state.db")).unwrap();
        store_read_decision(&state, &corrected, "decision_pending", true);
        let result = select_both_and_seal(&state, &source_path);
        assert!(
            matches!(&result, Err(QualificationError::InsufficientEvidence(message))
                if message.contains("disagree about an observation binding target")),
            "masked={masked}: {result:?}"
        );
    }

    /// PASS: one observation bound to an unattributed original and, after a crash and the venue's
    /// restamp, to the restamp is one trade: a pair proven by any read binding either target
    /// selects and seals, also when an earlier read listed only the original.
    #[test]
    fn restamp_pair_targets_of_one_observation_are_one_trade() {
        for original_only_first in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let source_path = dir.path().join("source.log");
            let mut writer = Writer::open(&source_path).unwrap();
            if original_only_first {
                crate::bucket_commit::continuation_v3_tests::append_binding_read(
                    "original_only",
                    &mut writer,
                );
            }
            let (original, _, _) = crate::bucket_commit::continuation_v3_tests::append_binding_read(
                "pair",
                &mut writer,
            );
            // The later read lists only the restamp.
            let (restamp, _, _) = crate::bucket_commit::continuation_v3_tests::append_binding_read(
                "valid",
                &mut writer,
            );
            drop(writer);
            let index = SourceReceiptIndex::replay(&source_path).unwrap();
            assert_eq!(stream_key(&index, &original), stream_key(&index, &restamp));
            assert_ne!(
                original.facts.source_trade_id,
                restamp.facts.source_trade_id
            );
            let state = PaperStateDb::open(&dir.path().join("state.db")).unwrap();
            store_read_decision(&state, &original, "decision_pending", true);
            store_read_decision(&state, &restamp, "raw_only", false);
            let result = select_both_and_seal(&state, &source_path);
            assert!(
                result.is_ok(),
                "original_only_first={original_only_first}: {result:?}"
            );
        }
    }

    /// PASS: malformed v5 policy and a valid policy substituted into authentic v2 bytes fail both selectors.
    #[test]
    fn bound_selection_rejects_malformed_freshness_policy() {
        for legacy in [false, true] {
            let fixture = crate::bucket_commit::continuation_v3_tests::binding_fixture("valid");
            let path = fixture.dir.path().join("selection.db");
            let state = PaperStateDb::open(&path).unwrap();
            store_read_decision(&state, &fixture.continuation, "decision_pending", true);
            let source_path = fixture.dir.path().join("binding.log");
            let candidate = Scanner::verify(&source_path).unwrap();
            let sealed = TailBinding::from(&candidate);
            let original = if legacy {
                let mut facts = fixture.continuation.facts.clone();
                facts.paper_freshness_policy = None;
                facts.applied_configuration =
                    crate::bucket_commit::synthetic_legacy17_runtime_config();
                facts.applied_configuration_hash = facts.applied_configuration.canonical_hash();
                crate::bucket_commit::pre_545_frozen_inputs(&facts)
            } else {
                serde_json::to_string(&fixture.continuation).unwrap()
            };
            let original: serde_json::Value = serde_json::from_str(&original).unwrap();
            for policy in [
                None,
                Some(serde_json::Value::Null),
                Some(serde_json::json!({})),
                Some(serde_json::json!({"activity_ws_enabled":true,"copy_latency_budget_secs":0})),
                Some(
                    serde_json::json!({"activity_ws_enabled":true,"copy_latency_budget_secs":3601}),
                ),
                Some(
                    serde_json::json!({"activity_ws_enabled":"true","copy_latency_budget_secs":2}),
                ),
                Some(
                    serde_json::json!({"activity_ws_enabled":true,"copy_latency_budget_secs":"2"}),
                ),
                Some(serde_json::json!({"activity_ws_enabled":true,"copy_latency_budget_secs":-1})),
                Some(
                    serde_json::json!({"activity_ws_enabled":true,"copy_latency_budget_secs":2,"extra":false}),
                ),
                Some(serde_json::json!({"activity_ws_enabled":true,"copy_latency_budget_secs":2})),
            ] {
                if (legacy && policy.is_none())
                    || (!legacy
                        && policy
                            == Some(
                                serde_json::json!({"activity_ws_enabled":true,"copy_latency_budget_secs":2}),
                            ))
                {
                    continue;
                }
                let mut value = original.clone();
                match policy {
                    Some(policy) => value["paper_freshness_policy"] = policy,
                    None => {
                        value
                            .as_object_mut()
                            .unwrap()
                            .remove("paper_freshness_policy");
                    }
                }
                rusqlite::Connection::open(&path)
                    .unwrap()
                    .execute(
                        "UPDATE decision_pending SET frozen_inputs_json = ?1",
                        [value.to_string()],
                    )
                    .unwrap();
                assert!(
                    decision_rows_for_source_prefix(
                        &state,
                        &source_path,
                        &prefix_at(None),
                        &sealed
                    )
                    .is_err()
                );
                assert!(
                    decision_rows_for_indexed_source_prefix(
                        &state,
                        &fixture.index,
                        &candidate,
                        &prefix_at(None)
                    )
                    .is_err()
                );
            }
        }
    }

    /// PASS: source verification loads the recorded A/0-to-B/1 correction and accepts B/1;
    /// without a correction it accepts A/0. All three identity mutations and uncorrected B/1
    /// return InsufficientEvidence.
    /// FAIL: a valid corrected/uncorrected read fails, or a mismatched identity is accepted.
    #[test]
    fn verify_decision_source_inputs_honors_recorded_identity_correction() {
        let (raw, observations) = single_read_fixture(2, "0xraw", "BUY", true);
        assert_eq!(raw.version(), 4);
        assert_eq!(
            observations[&2].schema_version,
            crate::trade_poller::ACTIVITY_POLL_PAGE_SCHEMA_VERSION
        );
        assert_eq!(
            observations[&raw.read_commitment.unwrap().sequence.0].source_id,
            crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID
        );
        let aggregate = parsed_aggregates(&[&observations[&2].payload]).remove(0);
        let stamped = MarketOutcomeId::new(raw.facts.market_id.clone(), OutcomeId(0));
        assert_eq!(raw.facts.outcome_id, stamped.outcome());
        let verified = MarketOutcomeId::new(
            MarketId(VenueMarketId("0xverified".to_owned())),
            OutcomeId(1),
        );
        let other =
            MarketOutcomeId::new(MarketId(VenueMarketId("0xother".to_owned())), OutcomeId(0));
        let mutation = LedgerMutation::from_activity(&aggregate).unwrap();
        let corrected = mutation
            .clone()
            .with_verified_identity(verified.clone(), "metadata-proof".to_owned());
        assert_eq!(
            corrected.effect.correction(),
            Some(&IdentityCorrection {
                stamped,
                verified: verified.clone(),
                evidence_hash: "metadata-proof".to_owned(),
            })
        );
        let wrong_stamped = pe_position_ledger::LedgerEffect::Corrected {
            effect: Box::new(corrected.effect.effective().clone()),
            correction: IdentityCorrection {
                stamped: other.clone(),
                ..corrected.effect.correction().unwrap().clone()
            },
        };
        let wrong_verified = mutation
            .clone()
            .with_verified_identity(other, "metadata-proof".to_owned());
        let mut effective = raw.clone();
        effective.facts.market_id = verified.market().clone();
        effective.facts.outcome_id = verified.outcome();

        for (case, continuation, effect, passes) in [
            ("corrected", &effective, &corrected.effect, true),
            ("frozen stamped", &raw, &corrected.effect, false),
            ("wrong stamped", &effective, &wrong_stamped, false),
            ("wrong verified", &effective, &wrong_verified.effect, false),
            ("uncorrected", &raw, &mutation.effect, true),
            ("uncorrected verified", &effective, &mutation.effect, false),
        ] {
            let temp = tempfile::tempdir().unwrap();
            let path = temp.path().join("state.db");
            let state = PaperStateDb::open(&path).unwrap();
            store_read_decision(&state, continuation, "decision_pending", true);
            let proof_json = AppliedEffect {
                effect: effect.clone(),
                clamped_residual: None,
            }
            .to_document()
            .unwrap();
            // Keep each document valid so rejection must come from binding it to the raw read.
            assert_eq!(
                AppliedEffect::from_document(&proof_json).unwrap().effect,
                *effect
            );
            let connection = rusqlite::Connection::open(&path).unwrap();
            assert_eq!(
                connection
                    .execute(
                        "UPDATE activity_groups SET proof_json = ?1 WHERE source_trade_id = ?2",
                        rusqlite::params![proof_json, continuation.facts.source_trade_id.0],
                    )
                    .unwrap(),
                1
            );
            let result = verify_decision_source_inputs(
                &state,
                &replayed_no_copy_decision(continuation),
                &observations,
            );
            if passes {
                assert!(result.is_ok(), "{case}: {result:?}");
            } else {
                let error = result.unwrap_err();
                assert!(
                    matches!(&error, QualificationError::InsufficientEvidence(message)
                        if message == "decision continuation differs from its raw activity aggregate"),
                    "{case}: {error}"
                );
            }
        }
    }

    /// PASS: raw identity requires equality without correction; a correction binds both stamped and verified identities and preserves every other fact check.
    /// FAIL: an unbound correction or changed amount can validate a frozen continuation.
    #[test]
    fn continuation_fact_correction_binds_both_identities() {
        let (continuation, observations) = single_read_fixture(2, "0xraw", "BUY", true);
        let aggregate = parsed_aggregates(&[&observations[&2].payload]).remove(0);
        let mut frozen = continuation.facts;
        verify_decision_continuation_facts(&aggregate, &frozen, None).unwrap();
        let stamped = MarketOutcomeId::new(frozen.market_id.clone(), frozen.outcome_id);
        frozen.market_id = MarketId(VenueMarketId("0xverified".to_owned()));
        frozen.outcome_id = OutcomeId(1);
        let correction = IdentityCorrection {
            stamped,
            verified: MarketOutcomeId::new(frozen.market_id.clone(), frozen.outcome_id),
            evidence_hash: "metadata-proof".to_owned(),
        };
        assert_qualification_refusal(
            verify_decision_continuation_facts(&aggregate, &frozen, None),
            "decision continuation differs from its raw activity aggregate",
        );
        verify_decision_continuation_facts(&aggregate, &frozen, Some(&correction)).unwrap();
        let mut wrong = correction.clone();
        wrong.stamped = wrong.verified.clone();
        assert_qualification_refusal(
            verify_decision_continuation_facts(&aggregate, &frozen, Some(&wrong)),
            "decision continuation differs from its raw activity aggregate",
        );
        wrong = correction.clone();
        wrong.verified = wrong.stamped.clone();
        assert_qualification_refusal(
            verify_decision_continuation_facts(&aggregate, &frozen, Some(&wrong)),
            "decision continuation differs from its raw activity aggregate",
        );
        frozen.share_amount = ShareAmount::from_whole(2).unwrap();
        assert_qualification_refusal(
            verify_decision_continuation_facts(&aggregate, &frozen, Some(&correction)),
            "decision continuation differs from its raw activity aggregate",
        );
    }
    #[test]
    fn history_only_bracket_disposition_replays_as_applied() {
        let id = pe_core_types::SourceTradeId("bracket".to_owned());
        for applied in [
            crate::bucket_commit::HISTORY_ONLY_BRACKET,
            "not_copy_eligible",
        ] {
            assert!(recorded_group_was_applied(&id, applied).unwrap());
        }
        for covered in ["anchor_covered", "anchor_covered_late"] {
            assert!(!recorded_group_was_applied(&id, covered).unwrap());
        }
        assert_qualification_refusal(
            recorded_group_was_applied(&id, "unknown_bracket_reason"),
            "has unknown disposition unknown_bracket_reason",
        );
    }
    #[test]
    fn membership_tampering_is_rejected() {
        use crate::paper_recovery::{
            HistoricalMembershipPin, PAPER_LOG_SCHEMA_VERSION, PaperLogRecord,
            RankingMembershipArtifact, SealedMembershipEvidence,
            repair_historical_membership_with_pin, scan_paper_log,
        };
        use crate::watchlist_admission::RANKING_MEMBERSHIP_SOURCE_ID;
        let wallet = WalletAddress([91; 20]);
        let other = WalletAddress([92; 20]);
        let entry = pe_trader_index::WatchlistEntry {
            wallet,
            tier: pe_trader_index::WatchlistTier::Active,
            leader_score_bps: BasisPoints(200),
            lcb_5pct_bps: BasisPoints(200),
            win_rate_bps: BasisPoints(6000),
            closed_trades_in_window: 90,
            reconstruction_quality: pe_core_types::ReconstructionQuality::new(100).unwrap(),
        };
        for mutation in [
            "none",
            "hash",
            "source",
            "schema",
            "parser",
            "batch",
            "wallet",
            "over_cap",
            "missing_admission",
        ] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("source.log");
            let mut writer = Writer::open(&path).unwrap();
            let mut entries = vec![entry.clone()];
            if mutation == "wallet" {
                entries[0].wallet = other;
            }
            if mutation == "over_cap" {
                let mut extra = entry.clone();
                extra.wallet = other;
                entries.push(extra);
            }
            let mut receipt = writer
                .append_synced(EnvelopeIn {
                    source_id: SourceId(
                        if mutation == "source" {
                            "wrong"
                        } else {
                            RANKING_MEMBERSHIP_SOURCE_ID
                        }
                        .to_owned(),
                    ),
                    schema_version: if mutation == "schema" { 2 } else { 1 },
                    parser_version: if mutation == "parser" { 2 } else { 1 },
                    observed_at: SourceTimestamp(OffsetDateTime::UNIX_EPOCH),
                    received_at: ReceivedAt(OffsetDateTime::UNIX_EPOCH),
                    content_type: ContentType::Json,
                    payload: serde_json::to_vec(&RankingMembershipArtifact {
                        batch_id: Some(if mutation == "batch" { 8 } else { 7 }),
                        entries,
                    })
                    .unwrap(),
                })
                .unwrap();
            drop(writer);
            if mutation == "hash" {
                receipt.this_hash = blake3::hash(b"wrong");
            }
            let source = PublishedMembershipSource::scan(&path).unwrap();
            let current = if mutation == "missing_admission" {
                HashSet::new()
            } else {
                HashSet::from([wallet, other])
            };
            let (removed, added) = if mutation == "missing_admission" {
                (vec![], vec![wallet])
            } else {
                (vec![other], vec![])
            };
            let result = verify_membership_change_evidence(
                MembershipReason::FullRerank,
                &removed,
                &added,
                1,
                Some(7),
                &SealedMembershipEvidence::full_rerank(receipt, Vec::new()).unwrap(),
                &MembershipEvidenceContext {
                    source: &source,
                    current_membership: &current,
                },
            );
            assert_eq!(result.is_ok(), mutation == "none", "{mutation}: {result:?}");
        }

        let dir = tempfile::tempdir().unwrap();
        let paper_path = dir.path().join("synthetic-paper.log");
        let hex: [String; 6] = std::array::from_fn(|index| {
            WalletAddress([u8::try_from(index + 1).unwrap(); 20]).to_string()
        });
        let repair_wallets = hex
            .iter()
            .map(|value| WalletAddress::from_hex(value).unwrap())
            .collect::<Vec<_>>();
        let retained = WalletAddress([7; 20]);
        let record = PaperLogRecord::MembershipChanged {
            reason: MembershipReason::FullRerank,
            removed: vec![retained],
            added: Vec::new(),
            capacity: 7,
            ranking_batch_id: Some(7),
            evidence: serde_json::json!({}),
        };
        let mut paper_writer = Writer::open(&paper_path).unwrap();
        paper_writer
            .append_synced(EnvelopeIn {
                source_id: SourceId("pe-service.paper".to_owned()),
                schema_version: PAPER_LOG_SCHEMA_VERSION,
                parser_version: 1,
                observed_at: SourceTimestamp(OffsetDateTime::UNIX_EPOCH),
                received_at: ReceivedAt(OffsetDateTime::UNIX_EPOCH),
                content_type: ContentType::Json,
                payload: serde_json::to_vec(&record).unwrap(),
            })
            .unwrap();
        drop(paper_writer);
        let frame = scan_paper_log(&paper_path).unwrap().remove(0);
        let frame_hash = frame.receipt.this_hash.to_hex().to_string();
        let payload_hash = frame.envelope.raw_payload_hash.to_hex().to_string();
        let pin = HistoricalMembershipPin {
            activation_id: "synthetic",
            sequence: frame.receipt.sequence.0,
            this_hash: &frame_hash,
            raw_payload_hash: &payload_hash,
            wallets: hex.each_ref().map(String::as_str),
        };
        let mut membership = repair_wallets.into_iter().chain([retained]).collect();
        assert!(
            repair_historical_membership_with_pin("synthetic", &frame, &mut membership, &pin,)
                .unwrap()
        );
        assert_eq!(membership, HashSet::from([retained]));
        let mut tampered = membership.clone();
        tampered.remove(&retained);
        assert!(
            repair_historical_membership_with_pin("synthetic", &frame, &mut tampered, &pin,)
                .is_err()
        );
    }

    /// PASS: row-only checks admit a structurally valid terminal, while source-backed replay
    /// rejects a contradictory age; the receive clock remains the copy-delay clock.
    #[test]
    fn qualification_replays_source_age_and_frozen_policy() {
        use crate::decision_replay::{
            AuthorityEvidence, DecisionClockEvidence, DecisionPostBoundaryEvidence,
            TerminalDispositionEvidence,
        };
        let (mut continuation, mut source) = single_read_fixture(2, "0xclock", "BUY", false);
        commit_read_fixture_v2(&mut continuation, &mut source);
        continuation
            .facts
            .paper_freshness_policy
            .as_mut()
            .unwrap()
            .activity_ws_enabled = true;
        let dir = tempfile::tempdir().unwrap();
        let state = PaperStateDb::open(&dir.path().join("state.db")).unwrap();
        store_read_decision(&state, &continuation, "decision_pending", true);
        for (nanos, expired, enabled, staged) in [
            (102_000_000_000, false, true, false),
            (102_000_000_001, true, true, false),
            (103_000_000_000, false, false, false),
            (102_000_000_000, false, true, true),
            (102_000_000_001, true, true, true),
            (103_000_000_000, false, false, true),
        ] {
            let mut current = continuation.clone();
            current
                .facts
                .paper_freshness_policy
                .as_mut()
                .unwrap()
                .activity_ws_enabled = enabled;
            let mut decision = replayed_no_copy_decision(&current);
            let body = &mut decision.post_boundary.body;
            body.clocks = vec![
                DecisionClockEvidence::precise("paper_prepared_staleness_gate", nanos).unwrap(),
            ];
            body.terminal = if expired {
                TerminalDispositionEvidence::no_fill("paper_stale_before_prepared")
            } else {
                TerminalDispositionEvidence::final_fill(test_receipt(99))
            };
            if staged {
                body.clocks.push(DecisionClockEvidence {
                    purpose: "dispatch_seed_created".to_owned(),
                    unix_millis: 101_000,
                    submillisecond_nanos: None,
                });
                let frozen = &current.facts;
                body.terminal.dispatch_id = Some(
                    pe_strategy_winner_follow::evaluate::build_idempotency_key_parts(
                        &pe_core_types::TraderId(frozen.wallet).to_string(),
                        &frozen.source_trade_id.0,
                        &frozen.market_id.0.0,
                        frozen.outcome_id.0,
                        frozen.side,
                        frozen.source_epoch,
                    ),
                );
            }
            body.version = if expired {
                crate::decision_replay::POST_BOUNDARY_EVIDENCE_VERSION
            } else {
                crate::decision_replay::TERMINAL_EVIDENCE_VERSION
            };
            body.authority = if expired {
                AuthorityEvidence::not_read("terminal_before_fill_authority")
            } else {
                AuthorityEvidence::commit_fill_v2("applied", dec!(99))
            };
            decision.post_boundary = DecisionPostBoundaryEvidence::from_body_with_semantic(
                decision.post_boundary.body,
                1,
            )
            .unwrap();
            let mut row = state
                .decision_pending_for(&current.facts.source_trade_id)
                .unwrap()
                .unwrap();
            row.frozen_inputs_json = serde_json::to_string(&current).unwrap();
            row.state = pe_paper_state::DecisionPendingState::Terminal;
            row.terminal_disposition =
                Some(decision.post_boundary.body.terminal.disposition.clone());
            row.post_commit_inputs_json = serde_json::to_string(&decision.post_boundary).unwrap();
            let mut decision = crate::decision_replay::replay_decision_pending(&row).unwrap();
            let observation = verify_decision_source_inputs(&state, &decision, &source).unwrap();
            assert_eq!(observation.observed_unix_ms, 1_700_000_100_000);
            verify_paper_prepared_freshness(&decision, &source).unwrap();
            if expired {
                for authority in [
                    AuthorityEvidence::commit_fill_v2("settled_refusal", dec!(99)),
                    AuthorityEvidence::local("settled_refusal"),
                    AuthorityEvidence::not_read("another_reason"),
                    AuthorityEvidence {
                        bankroll: Some("99".to_owned()),
                        ..AuthorityEvidence::not_read("terminal_before_fill_authority")
                    },
                ] {
                    let mut contradictory = decision.clone();
                    contradictory.post_boundary.body.authority = authority;
                    contradictory.post_boundary =
                        DecisionPostBoundaryEvidence::from_body_with_semantic(
                            contradictory.post_boundary.body,
                            1,
                        )
                        .unwrap();
                    let mut rehashed_row = row.clone();
                    rehashed_row.post_commit_inputs_json =
                        serde_json::to_string(&contradictory.post_boundary).unwrap();
                    assert!(matches!(
                        crate::decision_replay::replay_decision_pending(&rehashed_row),
                        Err(crate::decision_replay::ReplayDecisionError::AuthorityBinding)
                    ));
                    assert_qualification_refusal(
                        verify_paper_prepared_freshness(&contradictory, &source),
                        "paper Prepared expiry contradicts the terminal authority",
                    );
                }
            }
            if enabled {
                let clock = &mut decision.post_boundary.body.clocks[0];
                *clock = DecisionClockEvidence::precise(
                    "paper_prepared_staleness_gate",
                    if expired {
                        102_000_000_000
                    } else {
                        102_000_000_001
                    },
                )
                .unwrap();
                decision.post_boundary = DecisionPostBoundaryEvidence::from_body_with_semantic(
                    decision.post_boundary.body,
                    1,
                )
                .unwrap();
                assert_qualification_refusal(
                    verify_paper_prepared_freshness(&decision, &source),
                    "paper Prepared freshness predicate contradicts the terminal disposition",
                );
            } else {
                decision.post_boundary.body.clocks[0].submillisecond_nanos = Some(1);
                decision.post_boundary = DecisionPostBoundaryEvidence::from_body_with_semantic(
                    decision.post_boundary.body,
                    1,
                )
                .unwrap();
                verify_paper_prepared_freshness(&decision, &source).unwrap();
            }
        }
    }
    #[test]
    fn paper_service_rollout_checkpoint_publication_faults_preserve_complete_artifacts() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.log.boot-checkpoint");
        fs::write(&path, b"previous").unwrap();
        assert!(
            write_report_with_finalization(
                &path,
                b"new",
                |_, _| Err(std::io::Error::other("before rename")),
                |_| Ok(())
            )
            .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), b"previous");
        assert!(
            write_report_with_finalization(
                &path,
                b"new",
                |from, to| fs::rename(from, to),
                |_| Err(std::io::Error::other("after rename"))
            )
            .is_err()
        );
        assert_eq!(fs::read(&path).unwrap(), b"new");
        write_report(&path, b"complete retry").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"complete retry");
    }

    /// PASS: audit decoding is the verifier's own serde decoding, so representations serde accepts
    /// (receipt and entry extra fields, uppercase hex, a unit variant written as an object,
    /// duplicate keys inside an ignored field) decode to canonical JSON, while schema violations fail.
    #[test]
    fn canonical_membership_json_decodes_like_the_verifier() {
        let record = serde_json::json!({
            "record": "membership_changed", "reason": "capacity_change", "removed": [],
            "added": [], "capacity": 5, "ranking_batch_id": null,
            "evidence": {"kind": "capacity_change", "generation": 2,
                "config_receipt": {"sequence": 3, "this_hash": "AB".repeat(32), "audit_note": "x"},
                "admission_receipts": []}
        });
        let canonical = super::canonical_membership_json(
            "membership_changed",
            &serde_json::to_vec(&record).unwrap(),
        )
        .unwrap();
        assert_eq!(
            canonical["evidence"]["config_receipt"],
            serde_json::json!({"sequence": 3, "this_hash": "ab".repeat(32)})
        );
        let mut extended = record;
        extended["evidence"]["note"] = serde_json::json!(1);
        assert!(
            super::canonical_membership_json(
                "membership_changed",
                &serde_json::to_vec(&extended).unwrap()
            )
            .is_err()
        );
        let ranking = br#"{"batch_id":7,"entries":[{"wallet":"0x00000000000000000000000000000000000000AA","tier":{"Active":null},"leader_score_bps":1,"lcb_5pct_bps":1,"win_rate_bps":1,"closed_trades_in_window":1,"reconstruction_quality":100,"future_field":{"x":1,"x":2}}]}"#;
        let canonical =
            super::canonical_membership_json("pe-service.watchlist-ranking", ranking).unwrap();
        assert_eq!(
            canonical["entries"][0]["wallet"],
            "0x00000000000000000000000000000000000000aa"
        );
        assert_eq!(canonical["entries"][0]["tier"], "Active");
        assert!(canonical["entries"][0].get("future_field").is_none());
        for (kind, payload) in [
            (
                "pe-service.watchlist-capacity-config",
                &br#"{"generation":1,"target":2,"published_entries":null}"#[..],
            ),
            (
                "pe-service.watchlist-ranking",
                br#"{"batch_id":7,"entries":[],"extra":1}"#,
            ),
            ("pe-service.watchlist-unknown", br#"{}"#),
            ("membership_changed", br#"{"record":"risk_halt_changed"}"#),
        ] {
            assert!(
                super::canonical_membership_json(kind, payload).is_err(),
                "{kind}"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod anomaly_universe_tests {
    use super::*;

    #[test]
    fn schema_four_and_five_anomalies_have_no_trade_universe_identity() {
        let now = time::OffsetDateTime::from_unix_timestamp(101).unwrap();
        let healthy = serde_json::json!({
            "proxyWallet":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa", "timestamp":100,
            "type":"TRADE", "transactionHash":"0xhealthy", "conditionId":"0xca",
            "asset":"asset-a", "side":"BUY", "isCombo":false, "outcomeIndex":0,
            "outcome":"Yes", "price":"0.5", "size":"1", "usdcSize":"1"
        });
        let mut anomaly = healthy.clone();
        anomaly["price"] = serde_json::json!("2");
        anomaly["transactionHash"] = serde_json::json!("0xanomaly");
        let healthy_id = pe_source_polymarket_public::parse_activity_row(
            &serde_json::to_vec(&healthy).unwrap(),
            None,
            &ActivityParseContext {
                source_id: SourceId(crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
                observed_at: SourceTimestamp(now),
                received_at: ReceivedAt(now),
                transport: ActivityTransport::Replay,
            },
        )
        .unwrap()
        .group_id()
        .unwrap()
        .key()
        .clone();
        for schema_version in [2, 3, 4, 5] {
            for positions in [false, true] {
                let payload = serde_json::to_vec(&if positions {
                    vec![serde_json::json!({"asset":"asset-a", "size":"1"})]
                } else {
                    vec![healthy.clone(), anomaly.clone()]
                })
                .unwrap();
                let mut first = HashMap::new();
                let result = fold_source_trade_universe(
                    &mut first,
                    &mut Vec::new(),
                    EventSeq(10),
                    SourcePageRef {
                        receipt: AppendReceipt {
                            sequence: EventSeq(1),
                            this_hash: blake3::hash(&payload),
                        },
                        source_id: crate::trade_poller::ACTIVITY_POLL_SOURCE_ID,
                        schema_version,
                        parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
                        content_type: &pe_event_log::ContentType::Json,
                        observed_at: &SourceTimestamp(now),
                        received_at: &ReceivedAt(now),
                        payload: &payload,
                    },
                );
                if !positions && schema_version < 4 {
                    assert!(result.is_err());
                } else {
                    result.unwrap();
                    assert_eq!(
                        first.keys().cloned().collect::<HashSet<_>>(),
                        if positions {
                            HashSet::new()
                        } else {
                            HashSet::from([healthy_id.clone()])
                        }
                    );
                }
            }
        }
    }
}
