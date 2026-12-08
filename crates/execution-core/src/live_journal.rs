//! Account-tagged append-only journal for ordinary live execution.
//!
//! One service-owned instance serializes every account into one hash-chained stream. Per-account
//! ledgers are projections of that stream, preserving the global sequence assigned at append time.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fs;
use std::io;
use std::os::unix::fs::{OpenOptionsExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use pe_core_types::{
    AccountId, CollateralAmount, EventSeq, PolymarketConditionId, PolymarketTokenId, Price,
    RawHttpAttempt, ReceivedAt, ShareAmount, SourceId, SourceTimestamp, WalletAddress,
};
use pe_event_log::{
    AppendReceipt, ContentType, EnvelopeIn, EventEnvelope, LogTailBinding, PoisonReason, Reader,
    Scanner, Writer,
};
use pe_resolver_card::VenueSettlementRecord;
use pe_source_polymarket_public::LiveMarketEvidence;
use pe_venue_polymarket::{
    CompactFeeSchedule, DecodedOrderFill, LadderPlan, MatchedReceipt, PreparedPolymarketBuy,
    ReceiptError, canonical_block_matches, decode_order_fills, fee_within_reserve,
    parse_chain_id_response, parse_finalized_block_response, parse_receipt_response,
};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::live_executor::{LiveAdmissionEvaluationError, verify_live_admission_evaluation};

const LIVE_JOURNAL_SOURCE: &str = "ordinary-live-execution";
const LIVE_JOURNAL_SCHEMA_VERSION: u32 = 2;
const LIVE_JOURNAL_PARSER_VERSION: u32 = 1;

/// A frozen credential identity. It deliberately cannot carry decrypted credential material.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CredentialBindingIdentity {
    pub version: i64,
    pub key_id: String,
}

/// Canonical, secret-free identity of one account-scoped HTTP request.
///
/// The ordered query is retained exactly as sent. `partition` names the logical page family
/// (for example `redeemable=false`), while `offset` is kept separately so an empty page still
/// proves which slice of which custody account was requested.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SanitizedHttpRequestDescriptor {
    pub account_id: String,
    pub credential_fingerprint: String,
    pub custody_wallet: String,
    pub method: String,
    pub path: String,
    pub partition: String,
    pub offset: u64,
    pub ordered_query: Vec<(String, String)>,
}

/// Nonsecret identity of the credentialed account read that produced a financial fact.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveAccountBindingAudit {
    pub account_id: AccountId,
    pub credential: CredentialBindingIdentity,
    pub custody_wallet: String,
    pub credential_fingerprint: String,
}

impl LiveAccountBindingAudit {
    #[must_use]
    pub fn new(
        account_id: AccountId,
        credential: CredentialBindingIdentity,
        custody_wallet: WalletAddress,
        credential_fingerprint: String,
    ) -> Self {
        let custody_wallet = custody_wallet.to_string();
        Self {
            account_id,
            credential,
            custody_wallet,
            credential_fingerprint,
        }
    }

    #[must_use]
    pub fn is_valid_for(&self, account_id: &AccountId) -> bool {
        &self.account_id == account_id
            && WalletAddress::from_hex(&self.custody_wallet)
                .is_ok_and(|wallet| wallet.to_string() == self.custody_wallet)
            && self.credential_fingerprint.len() == blake3::OUT_LEN * 2
            && self
                .credential_fingerprint
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    }

    #[must_use]
    pub fn is_valid_for_frozen_credential(
        &self,
        account_id: &AccountId,
        frozen_credential: &CredentialBindingIdentity,
    ) -> bool {
        self.is_valid_for(account_id) && &self.credential == frozen_credential
    }

    #[must_use]
    pub fn request_descriptor(
        &self,
        method: impl Into<String>,
        path: impl Into<String>,
        partition: impl Into<String>,
        offset: u64,
        ordered_query: Vec<(String, String)>,
    ) -> SanitizedHttpRequestDescriptor {
        SanitizedHttpRequestDescriptor {
            account_id: self.account_id.as_str().to_owned(),
            credential_fingerprint: self.credential_fingerprint.clone(),
            custody_wallet: self.custody_wallet.clone(),
            method: method.into(),
            path: path.into(),
            partition: partition.into(),
            offset,
            ordered_query,
        }
    }

    /// Bind one retained response or transport failure to this account and credential.
    #[must_use]
    pub fn request_descriptor_for_attempt(
        &self,
        attempt: &RawHttpAttempt,
    ) -> SanitizedHttpRequestDescriptor {
        let (method, path, partition, ordered_query) = match attempt {
            RawHttpAttempt::Response(response) => (
                response.method.clone(),
                response.path.clone(),
                response.endpoint_kind.clone(),
                response.ordered_query.clone(),
            ),
            RawHttpAttempt::TransportFailure(failure) => (
                failure.method.clone(),
                failure.path.clone(),
                failure.endpoint_kind.clone(),
                failure.ordered_query.clone(),
            ),
        };
        self.request_descriptor(method, path, partition, 0, ordered_query)
    }
}

/// Immutable metadata needed to rebuild a matched fill projection from the journal alone.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveFillProjectionIdentity {
    pub leader_wallet: String,
    pub source_trade_id: Option<String>,
    pub market_id: String,
    pub outcome_id: i64,
    pub side: String,
}

/// Replay identity shared by admission, preparation, and all order transitions.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveOrderIdentity {
    pub dispatch_id: String,
    pub idempotency_key: String,
    pub quote_id: String,
    pub config_hash: String,
    pub decision_hash: String,
    pub evidence_hashes: Vec<String>,
    #[serde(default)]
    pub fill_projection: Option<Box<LiveFillProjectionIdentity>>,
    pub schema_version: u16,
    pub parser_version: u16,
}

impl LiveOrderIdentity {
    /// Derive the sole ordinary-live idempotency key for one dispatch/account pair.
    #[must_use]
    pub fn idempotency_key_for(dispatch_id: &str, account_id: &AccountId) -> String {
        format!("{dispatch_id}:{account_id}")
    }
}

/// Requested/effective account mode recorded without importing service-owned control types.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveControlMode {
    Off,
    LiveTiny,
}

/// Serializable, replay-complete projection of the source-owned market evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveMarketEvidenceAudit {
    pub condition_id: PolymarketConditionId,
    pub ordered_outcome_token_ids: [PolymarketTokenId; 2],
    pub neg_risk: bool,
    pub minimum_tick_size: Price,
    pub minimum_order_size: ShareAmount,
    pub observed_at_unix: i64,
    pub schema_version: u32,
    pub parser_version: u32,
    pub freshness_window_secs: u64,
}

impl From<&LiveMarketEvidence> for LiveMarketEvidenceAudit {
    fn from(value: &LiveMarketEvidence) -> Self {
        Self {
            condition_id: value.condition_id.clone(),
            ordered_outcome_token_ids: value.ordered_outcome_token_ids.clone(),
            neg_risk: value.neg_risk,
            minimum_tick_size: value.minimum_tick_size,
            minimum_order_size: value.minimum_order_size,
            observed_at_unix: value.observed_at_unix,
            schema_version: value.schema_version,
            parser_version: value.parser_version,
            freshness_window_secs: value.freshness_window_secs,
        }
    }
}

/// Durable receipts for the three source responses composing admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AdmissionReceipts {
    pub gamma: pe_event_log::AppendReceipt,
    pub clob_long: pe_event_log::AppendReceipt,
    pub clob_compact: pe_event_log::AppendReceipt,
}

/// Both halves of ordinary live admission and their synchronized source identities.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveAdmissionArtifactAudit {
    pub market: LiveMarketEvidenceAudit,
    pub settlement: VenueSettlementRecord,
    pub fee_schedule: CompactFeeSchedule,
    pub scheduled_end_unix: Option<i64>,
    pub receipts: AdmissionReceipts,
}

impl LiveAdmissionArtifactAudit {
    pub fn new(
        market: &LiveMarketEvidence,
        settlement: &VenueSettlementRecord,
        fee_schedule: CompactFeeSchedule,
        receipts: AdmissionReceipts,
    ) -> Self {
        Self {
            market: LiveMarketEvidenceAudit::from(market),
            settlement: settlement.clone(),
            fee_schedule,
            scheduled_end_unix: market.scheduled_end_unix,
            receipts,
        }
    }
}

/// Serializable projection of every used ask and exact financial field in a ladder plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LadderPlanAudit {
    pub used_asks: Vec<LadderAskAudit>,
    pub best_ask: Price,
    pub limit_price: Price,
    pub minimum_shares: ShareAmount,
    pub principal: CollateralAmount,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LadderAskAudit {
    pub price: Price,
    pub shares: ShareAmount,
}

impl LadderPlanAudit {
    #[must_use]
    pub fn new(plan: &LadderPlan) -> Self {
        let used_asks = plan
            .used_asks
            .iter()
            .map(|ask| LadderAskAudit {
                price: ask.price,
                shares: ask.shares,
            })
            .collect::<Vec<_>>();
        Self {
            used_asks,
            best_ask: plan.best_ask,
            limit_price: plan.limit_price,
            minimum_shares: plan.shares,
            principal: plan.worst_case_debit,
        }
    }

    pub fn expected_shares(&self) -> Result<ShareAmount, pe_core_types::Error> {
        self.used_asks
            .iter()
            .try_fold(ShareAmount::ZERO, |total, ask| {
                total.checked_add(ask.shares)
            })
    }

    pub fn expected_spend(&self) -> Result<CollateralAmount, pe_core_types::Error> {
        let spend = self
            .used_asks
            .iter()
            .try_fold(rust_decimal::Decimal::ZERO, |total, ask| {
                ask.shares
                    .to_decimal()
                    .checked_mul(ask.price.0)
                    .and_then(|value| total.checked_add(value))
                    .ok_or(pe_core_types::Error::OutOfRange {
                        field: "LadderPlanAudit.expected_spend",
                    })
            })?;
        CollateralAmount::from_decimal_exact(
            spend.round_dp_with_strategy(6, rust_decimal::RoundingStrategy::ToNegativeInfinity),
        )
    }

    #[must_use]
    pub fn expected_vwap(&self) -> Option<Price> {
        let shares = self.expected_shares().ok()?.to_decimal();
        if shares <= rust_decimal::Decimal::ZERO {
            return None;
        }
        Price::new(
            self.expected_spend()
                .ok()?
                .to_decimal()
                .checked_div(shares)?,
        )
        .ok()
    }
}

/// Typed account-read failure; free-form client errors cannot enter the journal.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveAccountReadFailure {
    Transport,
    Authentication,
    Protocol,
    Stale,
}

/// Full sanitized account observation used by admission.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveAccountStateAudit {
    pub observed_at: OffsetDateTime,
    pub closed_only: bool,
    pub geoblocked: bool,
    pub selected_spender: String,
    pub collateral_balance: CollateralAmount,
    pub allowance: CollateralAmount,
    pub reconciled_free_collateral: CollateralAmount,
    pub schema_version: u16,
    pub parser_version: u16,
    pub evidence: Vec<RawHttpAttempt>,
    /// Descriptor hashes in exact attempt order, including transport failures.
    pub request_descriptor_hashes: Vec<String>,
    pub evidence_hashes: Vec<String>,
}

/// Every ordinary live admission refusal is durable and machine-readable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, thiserror::Error)]
#[serde(rename_all = "snake_case", tag = "reason", content = "detail")]
pub enum LiveAdmissionRefusal {
    #[error("account live mode is not armed")]
    ModeNotArmed,
    #[error("frozen credential binding no longer matches")]
    CredentialVersionChanged,
    #[error("market evidence is stale")]
    MarketEvidenceStale,
    #[error("market evidence is invalid")]
    MarketEvidenceInvalid,
    #[error("venue-settlement evidence is stale or invalid")]
    SettlementEvidenceStale,
    #[error("venue reports the market already resolved")]
    MarketAlreadyResolved,
    #[error("venue settlement is ambiguous")]
    SettlementAmbiguous,
    #[error("the two admission halves, quote, or ladder disagree")]
    ArtifactIdentityMismatch,
    #[error("the frozen ladder plan is invalid")]
    LadderInvalid,
    #[error("authenticated account state is unavailable: {0:?}")]
    AccountStateUnavailable(LiveAccountReadFailure),
    #[error("authenticated account is closed-only")]
    AccountClosedOnly,
    #[error("same-egress venue check is geoblocked")]
    Geoblocked,
    #[error("collateral balance is below worst-case debit")]
    InsufficientBalance {
        required: CollateralAmount,
        available: CollateralAmount,
    },
    #[error("selected-spender allowance is below worst-case debit")]
    InsufficientAllowance {
        required: CollateralAmount,
        available: CollateralAmount,
    },
    #[error("reconciled free collateral is below worst-case debit")]
    WorstCaseDebitExceedsFreeCollateral {
        required: CollateralAmount,
        available: CollateralAmount,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "verdict", content = "detail")]
pub enum LiveAdmissionVerdict {
    Approved,
    Refused(LiveAdmissionRefusal),
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveAdmissionEvaluationAudit {
    pub identity: LiveOrderIdentity,
    pub frozen_binding: CredentialBindingIdentity,
    pub current_binding: CredentialBindingIdentity,
    pub requested_mode: LiveControlMode,
    pub effective_mode: LiveControlMode,
    pub economic: crate::economic::EconomicPrepared,
    pub account_state: Option<LiveAccountStateAudit>,
    pub account_read_failure_evidence: Vec<RawHttpAttempt>,
    /// Descriptor hashes in exact attempt order for retained failed account reads.
    pub account_read_failure_request_descriptor_hashes: Vec<String>,
    pub account_read_failure_evidence_hashes: Vec<String>,
    pub verdict: LiveAdmissionVerdict,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveOrderPreparationFailure {
    Venue,
    PreparedAuditMismatch,
    RecoveryCredentialChanged,
    RecoveryAdmissionExpired,
    PrePostRiskDayChanged,
    PrePostRiskPriceExpired,
    PrePostLadderExpired,
    PrePostCopyExpired,
    PrePostScopeDropped,
    PrePostAdmissionExpired,
    PrePostMarkUnavailable,
    PrePostNotArmed,
    PrePostControlUnavailable,
}

impl LiveOrderPreparationFailure {
    /// The one terminal projection for a recorded preparation failure. Historical
    /// records without control evidence retain their original recovery reason.
    #[must_use]
    pub const fn terminal_reason(self, has_control: bool) -> &'static str {
        match self {
            Self::RecoveryCredentialChanged => "recovery_credential_changed",
            Self::RecoveryAdmissionExpired if has_control => "recovery_account_not_armed",
            Self::RecoveryAdmissionExpired => "recovery_admission_expired",
            Self::PrePostRiskDayChanged | Self::PrePostRiskPriceExpired => {
                "recovery_risk_evidence_expired"
            }
            Self::PrePostLadderExpired => "recovery_ladder_expired",
            Self::PrePostCopyExpired => "copy_expired_before_post",
            Self::PrePostScopeDropped => "scope_dropped_before_post",
            Self::PrePostNotArmed => "not_armed",
            Self::PrePostControlUnavailable => "control_unavailable",
            Self::Venue
            | Self::PreparedAuditMismatch
            | Self::PrePostAdmissionExpired
            | Self::PrePostMarkUnavailable => "rejected",
        }
    }
}

/// Values observed for one control decision. No raw account or credential response is retained.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveControlAvailability {
    Fresh,
    FailedRead,
    Stale,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveControlObservation {
    pub decided_at_unix: i64,
    pub last_successful_read_unix: Option<i64>,
    pub stale_after_secs: i64,
    pub availability: LiveControlAvailability,
    pub account_present: bool,
    pub requested_mode: Option<LiveControlMode>,
    pub effective_mode: Option<LiveControlMode>,
    pub credential_version_available: bool,
    pub bundle_version: Option<i64>,
}

impl LiveControlObservation {
    #[must_use]
    pub fn valid_shape(&self) -> bool {
        if self.stale_after_secs <= 0
            || self.account_present != self.requested_mode.is_some()
            || self.account_present != self.effective_mode.is_some()
            || (!self.account_present
                && (self.bundle_version.is_some() || self.credential_version_available))
            || (!self.credential_version_available && self.bundle_version.is_some())
        {
            return false;
        }
        let fresh_time = self
            .last_successful_read_unix
            .and_then(|read| self.decided_at_unix.checked_sub(read))
            .is_some_and(|age| (0..self.stale_after_secs).contains(&age));
        match self.availability {
            LiveControlAvailability::Fresh => fresh_time,
            LiveControlAvailability::FailedRead => fresh_time,
            LiveControlAvailability::Stale => !fresh_time,
        }
    }

    #[must_use]
    pub fn permits_mode(&self) -> bool {
        self.valid_shape()
            && self.availability == LiveControlAvailability::Fresh
            && self.requested_mode == Some(LiveControlMode::LiveTiny)
            && self.effective_mode == Some(LiveControlMode::LiveTiny)
    }

    #[must_use]
    pub fn not_armed(&self) -> bool {
        self.valid_shape()
            && self.availability == LiveControlAvailability::Fresh
            && !self.permits_mode()
    }

    #[must_use]
    pub fn unavailable(&self) -> bool {
        self.valid_shape() && self.availability != LiveControlAvailability::Fresh
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveStagedTargetControlAudit {
    pub account_id: AccountId,
    pub exec_rank: u64,
    pub is_primary: bool,
    pub execution_order: i64,
    pub control: LiveControlObservation,
    pub observed_credential_key_id: String,
    pub frozen_binding: CredentialBindingIdentity,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveStagedDispatchControlAudit {
    pub dispatch_id: String,
    pub targets: Vec<LiveStagedTargetControlAudit>,
}

impl LiveStagedDispatchControlAudit {
    #[must_use]
    pub fn valid(&self) -> bool {
        !self.dispatch_id.is_empty()
            && !self.targets.is_empty()
            && self.targets.iter().enumerate().all(|(rank, target)| {
                u64::try_from(rank).ok() == Some(target.exec_rank)
                    && target.control.permits_mode()
                    && target.control.credential_version_available
                    && target.control.bundle_version == Some(target.frozen_binding.version)
                    && target.observed_credential_key_id == target.frozen_binding.key_id
            })
            && self.targets.windows(2).all(|pair| {
                let left = &pair[0];
                let right = &pair[1];
                (
                    !left.is_primary,
                    left.execution_order,
                    left.account_id.as_str(),
                ) < (
                    !right.is_primary,
                    right.execution_order,
                    right.account_id.as_str(),
                )
            })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveTargetControlOutcome {
    Pause,
    NotArmed,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveTargetControlAudit {
    pub dispatch_id: String,
    pub account_id: AccountId,
    pub exec_rank: u64,
    pub control: LiveControlObservation,
    pub outcome: LiveTargetControlOutcome,
}

impl LiveTargetControlAudit {
    #[must_use]
    pub fn valid(&self) -> bool {
        !self.dispatch_id.is_empty()
            && match self.outcome {
                LiveTargetControlOutcome::Pause => self.control.unavailable(),
                LiveTargetControlOutcome::NotArmed => self.control.not_armed(),
            }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveOrderPreparationFailedAudit {
    pub identity: LiveOrderIdentity,
    pub failure: LiveOrderPreparationFailure,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub control: Option<LiveControlObservation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveOrderPreparedAudit {
    pub identity: LiveOrderIdentity,
    pub frozen_binding: CredentialBindingIdentity,
    pub economic: crate::economic::EconomicPrepared,
    pub account_state: LiveAccountStateAudit,
    pub prepared: PreparedPolymarketBuy,
}

impl LiveOrderPreparedAudit {
    pub fn new(
        identity: LiveOrderIdentity,
        frozen_binding: CredentialBindingIdentity,
        economic: crate::economic::EconomicPrepared,
        account_state: LiveAccountStateAudit,
        prepared: PreparedPolymarketBuy,
    ) -> Self {
        Self {
            identity,
            frozen_binding,
            economic,
            account_state,
            prepared,
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveOrderPostAudit {
    pub identity: LiveOrderIdentity,
    pub order_hash: String,
    pub evidence: RawHttpAttempt,
    pub evidence_hash: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveOrderRejectKind {
    VenueRejected,
    InvalidResponse,
    PreparationFailed,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveOrderAmbiguityKind {
    Transport,
    Timeout,
    UnexpectedResponse,
    ReconciliationUnavailable,
    ReconciliationPending,
}

/// Venue-reported executed collateral and quantity from a successful order POST.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveExecutedAmounts {
    pub making_amount: rust_decimal::Decimal,
    pub taking_amount: rust_decimal::Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "outcome", content = "detail")]
pub enum LiveJournalOrderOutcome {
    Matched {
        venue_order_id: String,
        /// Every matching nonzero transaction hash retained by authenticated reconciliation.
        #[serde(default)]
        transaction_hashes: Vec<String>,
        /// Legacy authenticated/post amounts remain audit-only; finalized logs own economics.
        #[serde(default)]
        executed: Option<LiveExecutedAmounts>,
    },
    Killed {
        venue_order_id: Option<String>,
    },
    Rejected {
        venue_order_id: Option<String>,
        kind: LiveOrderRejectKind,
    },
    Ambiguous {
        kind: LiveOrderAmbiguityKind,
    },
    FinalityPending {
        reason: String,
    },
    FinalityConflict {
        reason: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveReconciliationSource {
    PostResponse,
    OrderHashLookupAndCancel,
    PolygonFinality,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveOrderReconciliationAudit {
    pub identity: LiveOrderIdentity,
    pub order_hash: String,
    pub source: LiveReconciliationSource,
    pub outcome: LiveJournalOrderOutcome,
    pub evidence: Vec<RawHttpAttempt>,
    pub evidence_hashes: Vec<String>,
}

/// Durable identity of one redemption attempt family.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedemptionAttemptIdentity {
    pub account_id: AccountId,
    pub condition_id: PolymarketConditionId,
    pub adapter: String,
    pub custody_wallet: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RedemptionCustodyAudit {
    DepositWallet,
    Proxy,
    Safe,
    Eoa,
}

/// Sanitized redemption request. Nonce, signature, and API credentials are unrepresentable.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedemptionRequestAudit {
    pub call_to: String,
    pub calldata: Vec<u8>,
    pub condition_id: PolymarketConditionId,
    pub neg_risk: bool,
    pub custody: RedemptionCustodyAudit,
    pub signer_address: String,
    pub custody_wallet: String,
    pub deadline_unix: Option<u64>,
    pub metadata_hash: String,
    pub request_hash: String,
    pub schema_version: u16,
    pub parser_version: u16,
    pub adapter_version: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RedemptionReceiptStatusAudit {
    Pending,
    Confirmed,
    TerminalFailure,
    Ambiguous,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedemptionRequestedAudit {
    pub identity: RedemptionAttemptIdentity,
    pub attempt_count: u32,
    pub redeemable_balance: CollateralAmount,
    pub request: RedemptionRequestAudit,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedemptionTransactionAudit {
    pub identity: RedemptionAttemptIdentity,
    pub attempt_count: u32,
    pub transaction_id: String,
    pub submit_body_hash: String,
    pub evidence: Vec<RawHttpAttempt>,
    pub evidence_hashes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedemptionReceiptAudit {
    pub identity: RedemptionAttemptIdentity,
    pub attempt_count: u32,
    pub transaction_id: String,
    pub transaction_hash: Option<String>,
    pub status: RedemptionReceiptStatusAudit,
    pub evidence: Vec<RawHttpAttempt>,
    pub evidence_hashes: Vec<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveModeTransitionReason {
    Armed,
    OperatorKill,
    CredentialInvalidated,
    PromotionInvalidated,
    AccountClosedOnly,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveModeTransitionAudit {
    pub requested: LiveControlMode,
    pub previous_effective: LiveControlMode,
    pub new_effective: LiveControlMode,
    pub reason: LiveModeTransitionReason,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MatchedLogIdentity {
    pub transaction_hash: String,
    pub log_index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct OrderFillFinalizedAudit {
    pub identity: LiveOrderIdentity,
    pub prepared_journal_seq: u64,
    pub principal: CollateralAmount,
    pub quantity: ShareAmount,
    pub fee: CollateralAmount,
    pub matched_logs: Vec<MatchedLogIdentity>,
    pub chain_id: u64,
    pub finalized_head: u64,
    pub receipts: Vec<RawHttpAttempt>,
    pub blocks: Vec<RawHttpAttempt>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResolutionFinalizedAudit {
    pub condition_id: PolymarketConditionId,
    pub payout_by_outcome_index_json: String,
    pub source_append_receipt: pe_event_log::AppendReceipt,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CanonicalPositionAudit {
    pub condition_id: PolymarketConditionId,
    pub outcome_index: u8,
    pub token_id: PolymarketTokenId,
    pub size: ShareAmount,
    pub redeemable: bool,
}

/// One retained complete-position page bound to the exact request that produced it.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LivePositionPageAudit {
    pub request_identity: String,
    pub receipt: pe_event_log::AppendReceipt,
}

/// Complete-position evidence for one explicitly requested custody wallet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LivePositionEvidenceAudit {
    pub requested_wallet: String,
    pub pages: Vec<LivePositionPageAudit>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RedemptionCustodyReconciledAudit {
    pub identity: RedemptionAttemptIdentity,
    pub account_state: LiveAccountStateAudit,
    pub venue_positions: Vec<CanonicalPositionAudit>,
    pub venue_position_receipts: Vec<pe_event_log::AppendReceipt>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum MarkKind {
    Baseline,
    Daily,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarkPrice {
    pub condition_id: PolymarketConditionId,
    pub outcome_index: u8,
    pub price: Price,
    pub receipt: pe_event_log::AppendReceipt,
    pub observed_unix: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AccountPortfolioMarkedAudit {
    pub kind: MarkKind,
    pub cutoff_unix: i64,
    pub account_binding: LiveAccountBindingAudit,
    pub account_state: LiveAccountStateAudit,
    /// Inventory observed by the current complete-position account pass.
    pub venue_positions: Vec<CanonicalPositionAudit>,
    pub venue_position_evidence: LivePositionEvidenceAudit,
    /// Journal-derived inventory at `cutoff_unix`; distinct from the current venue observation.
    pub marked_positions: Vec<CanonicalPositionAudit>,
    pub prices: Vec<MarkPrice>,
    pub equity: CollateralAmount,
}

/// An external pUSD credit (taker rebate, bonus, or any third-party transfer): the venue collateral's
/// surplus over journal cash while nothing is reserved or receivable, with the same account and
/// inventory evidence a Daily mark carries.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CollateralCreditedAudit {
    pub account_binding: LiveAccountBindingAudit,
    pub account_state: LiveAccountStateAudit,
    pub venue_positions: Vec<CanonicalPositionAudit>,
    pub venue_position_evidence: LivePositionEvidenceAudit,
    pub credited: CollateralAmount,
}

/// Opaque schema-one payload retained when the superseding schema cannot represent it losslessly.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct LegacyV1Payload(serde_json::Value);

/// Payload variants are sanitized by construction: there is no credential, secret, passphrase,
/// private key, nonce, or signature field anywhere in the journal schema.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", content = "payload")]
pub enum LiveJournalPayload {
    StagedDispatchControl(Box<LiveStagedDispatchControlAudit>),
    PendingTargetControl(Box<LiveTargetControlAudit>),
    ApprovedRecoveryControlPause(Box<LiveTargetControlAudit>),
    AdmissionEvaluated(Box<LiveAdmissionEvaluationAudit>),
    OrderPreparationFailed(Box<LiveOrderPreparationFailedAudit>),
    /// Shared with the live folds that keep it, so a kept order is not copied.
    OrderPrepared(Arc<LiveOrderPreparedAudit>),
    OrderPosted(Box<LiveOrderPostAudit>),
    /// Shared with the live folds that keep it, so a kept reconciliation is not copied.
    OrderReconciled(Arc<LiveOrderReconciliationAudit>),
    RedemptionRequested(Box<RedemptionRequestedAudit>),
    RedemptionTransactionIdentified(Box<RedemptionTransactionAudit>),
    RedemptionReceiptTransition(Box<RedemptionReceiptAudit>),
    /// Shared with the live folds that keep it, so a kept fill is not copied.
    OrderFillFinalized(Arc<OrderFillFinalizedAudit>),
    /// Shared with the live folds that keep it, so a kept resolution is not copied.
    ResolutionFinalized(Arc<ResolutionFinalizedAudit>),
    /// Shared with the live folds that keep it, so a kept custody fact is not copied.
    RedemptionCustodyReconciled(Arc<RedemptionCustodyReconciledAudit>),
    AccountPortfolioMarked(Box<AccountPortfolioMarkedAudit>),
    CollateralCredited(Box<CollateralCreditedAudit>),
    CredentialBindingMismatch {
        frozen: CredentialBindingIdentity,
        current: CredentialBindingIdentity,
    },
    ModeTransitionApplied(LiveModeTransitionAudit),
    LegacyV1(Box<LegacyV1Payload>),
}

/// One globally sequenced, account-tagged journal event.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct LiveJournalEvent {
    pub account_id: AccountId,
    pub seq: u64,
    pub timestamp: OffsetDateTime,
    pub payload: LiveJournalPayload,
}

/// Account-local tail and complete journal-prefix identity from one verified account replay.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LiveJournalTail {
    pub last_sequence: Option<EventSeq>,
    pub last_hash: blake3::Hash,
    pub scanned_prefix_last_sequence: Option<EventSeq>,
    pub scanned_prefix_last_hash: blake3::Hash,
}

/// One prepared ordinary-live order that has no matching terminal journal fact.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenOrderInventoryEntry {
    pub identity: LiveOrderIdentity,
    pub account_id: AccountId,
    pub prepared_journal_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// One nonterminal order plus the journal evidence required to recover it without a projection.
pub struct OpenOrderRecoveryEntry {
    pub inventory: OpenOrderInventoryEntry,
    pub prepared: Option<Arc<LiveOrderPreparedAudit>>,
    pub transaction_hashes: Vec<String>,
    pub immutable_receipts: BTreeMap<String, MatchedReceipt>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// One synchronized Approved admission whose venue preparation has no durable outcome yet.
pub struct ApprovedAdmissionRecoveryEntry {
    pub account_id: AccountId,
    pub admission_journal_seq: u64,
    pub admission: Box<LiveAdmissionEvaluationAudit>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// One durable terminal admission/preparation fact awaiting local dispatch projection.
pub struct TerminalAdmissionRecoveryEntry {
    pub account_id: AccountId,
    pub journal_seq: u64,
    pub identity: LiveOrderIdentity,
    pub outcome: TerminalAdmissionRecoveryOutcome,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum TerminalAdmissionRecoveryOutcome {
    Refused(LiveAdmissionRefusal),
    PreparationFailed(Box<LiveOrderPreparationFailedAudit>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Verified journal-owned accounts and durable execution/local-projection work for one recovery pass.
pub struct LiveRecoveryInventory {
    pub account_ids: Vec<AccountId>,
    pub approved_admissions: Vec<ApprovedAdmissionRecoveryEntry>,
    pub terminal_admissions: Vec<TerminalAdmissionRecoveryEntry>,
    pub open_orders: Vec<OpenOrderRecoveryEntry>,
}

#[derive(Debug, thiserror::Error)]
pub enum LiveJournalError {
    #[error("recorded live control outcome contradicts its observation")]
    InvalidControlEvidence,
    #[error("live journal path is a symlink or is not mode 0600")]
    InsecurePermissions,
    #[error("live journal file operation failed: {0}")]
    Io(#[from] io::Error),
    #[error("live journal event log failed: {0}")]
    EventLog(#[from] pe_event_log::LogError),
    #[error("live journal encoding failed: {0}")]
    Encoding(#[from] serde_json::Error),
    #[error("live journal contains an unsupported envelope")]
    UnexpectedEnvelope,
    #[error("live journal event sequence does not match its envelope")]
    SequenceMismatch,
    #[error("live journal order facts do not form a strict Prepared-to-terminal sequence")]
    OrderFactConflict,
    #[error("retained HTTP response is not bound to its canonical account request")]
    RequestBinding,
    #[error("retained Polygon reconciliation evidence is incomplete, malformed, or misclassified")]
    InvalidFinalityEvidence,
    #[error("live journal mutex is poisoned")]
    Poisoned,
    #[error("a durable live journal append was not published; a verified reopen is required")]
    Unpublished,
}

struct LiveJournalInner {
    writer: Writer,
    last_hash: blake3::Hash,
    /// Every decoded record in journal order; a record's sequence is its index.
    records: Vec<Arc<LiveJournalEvent>>,
    /// Sequences of pending-target control records by account and dispatch.
    pending_controls: HashMap<(AccountId, String), Vec<usize>>,
    /// Sequences of approved-recovery control pauses by account and dispatch.
    approved_pauses: HashMap<(AccountId, String), Vec<usize>>,
    /// Set from a durable append until its frame decodes and validates like a replayed one.
    unpublished: bool,
}

impl LiveJournalInner {
    fn publish(&mut self, record: Arc<LiveJournalEvent>) {
        let index = self.records.len();
        match &record.payload {
            LiveJournalPayload::PendingTargetControl(audit) => self
                .pending_controls
                .entry((record.account_id.clone(), audit.dispatch_id.clone()))
                .or_default()
                .push(index),
            LiveJournalPayload::ApprovedRecoveryControlPause(audit) => self
                .approved_pauses
                .entry((record.account_id.clone(), audit.dispatch_id.clone()))
                .or_default()
                .push(index),
            _ => {}
        }
        self.records.push(record);
    }

    fn control_audits(
        &self,
        index: Option<&Vec<usize>>,
    ) -> impl Iterator<Item = &LiveTargetControlAudit> {
        index
            .into_iter()
            .flatten()
            .filter_map(|index| match &self.records.get(*index)?.payload {
                LiveJournalPayload::PendingTargetControl(audit)
                | LiveJournalPayload::ApprovedRecoveryControlPause(audit) => Some(audit.as_ref()),
                _ => None,
            })
    }
}

/// Synchronized owner of the single ordinary-live journal stream.
pub struct LiveJournal {
    path: PathBuf,
    inner: Mutex<LiveJournalInner>,
}

impl LiveJournal {
    pub fn open(path: impl AsRef<Path>) -> Result<Self, LiveJournalError> {
        let path = path.as_ref();
        match fs::symlink_metadata(path) {
            Ok(metadata) => {
                if metadata.file_type().is_symlink()
                    || metadata.permissions().mode() & 0o777 != 0o600
                {
                    return Err(LiveJournalError::InsecurePermissions);
                }
            }
            Err(error) if error.kind() == io::ErrorKind::NotFound => {
                fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(path)?;
            }
            Err(error) => return Err(error.into()),
        }

        // One verified read decodes every record with the replay decoder.
        let mut records = Vec::new();
        let mut decode_error = None;
        let mut observer = |_: u64, envelope: &EventEnvelope| {
            if decode_error.is_none() {
                match decode_record(envelope, records.len()) {
                    Ok(event) => records.push(Arc::new(event)),
                    Err(error) => decode_error = Some(error),
                }
            }
        };
        let (writer, binding) = Writer::open_verified(path, None, &mut observer)?;
        if let Some(error) = decode_error {
            return Err(error);
        }
        let mut inner = LiveJournalInner {
            writer,
            last_hash: binding.last_hash,
            records: Vec::with_capacity(records.len()),
            pending_controls: HashMap::new(),
            approved_pauses: HashMap::new(),
            unpublished: false,
        };
        for record in records {
            inner.publish(record);
        }
        Ok(Self {
            path: path.to_path_buf(),
            inner: Mutex::new(inner),
        })
    }

    fn with_inner<T>(
        &self,
        f: impl FnOnce(&mut LiveJournalInner) -> Result<T, LiveJournalError>,
    ) -> Result<T, LiveJournalError> {
        pe_event_log::run_blocking(|| {
            let mut inner = self.inner.lock().map_err(|_| LiveJournalError::Poisoned)?;
            f(&mut inner)
        })
    }

    fn with_published<T>(
        &self,
        f: impl FnOnce(&mut LiveJournalInner) -> Result<T, LiveJournalError>,
    ) -> Result<T, LiveJournalError> {
        self.with_inner(|inner| {
            if let Some(reason) = inner.writer.poisoned() {
                return Err(pe_event_log::LogError::Poisoned { reason: *reason }.into());
            }
            if inner.unpublished {
                return Err(LiveJournalError::Unpublished);
            }
            f(inner)
        })
    }

    /// The published records from sequence `next` on, in journal order.
    pub fn records_from(&self, next: u64) -> Result<Vec<Arc<LiveJournalEvent>>, LiveJournalError> {
        self.with_published(|inner| {
            let start = usize::try_from(next)
                .map_err(|_| LiveJournalError::SequenceMismatch)?
                .min(inner.records.len());
            Ok(inner.records[start..].to_vec())
        })
    }

    /// The staged dispatch control at `seq` when it names `dispatch_id`. An append followed by a
    /// failed SQLite staging transaction remains an unreferenced attempt and is deliberately not
    /// returned for a different dispatch.
    pub fn staged_dispatch_control(
        &self,
        seq: u64,
        dispatch_id: &str,
    ) -> Result<Option<LiveStagedDispatchControlAudit>, LiveJournalError> {
        self.with_published(|inner| {
            let record = usize::try_from(seq)
                .ok()
                .and_then(|index| inner.records.get(index));
            Ok(record.and_then(|record| match &record.payload {
                LiveJournalPayload::StagedDispatchControl(audit)
                    if audit.dispatch_id == dispatch_id =>
                {
                    Some(audit.as_ref().clone())
                }
                _ => None,
            }))
        })
    }

    /// The account's pending-target control records for one dispatch, in journal order.
    pub fn pending_target_controls(
        &self,
        account_id: &AccountId,
        dispatch_id: &str,
    ) -> Result<Vec<LiveTargetControlAudit>, LiveJournalError> {
        self.with_published(|inner| {
            let index = inner
                .pending_controls
                .get(&(account_id.clone(), dispatch_id.to_owned()));
            Ok(inner.control_audits(index).cloned().collect())
        })
    }

    /// The account's latest approved-recovery control pause for one dispatch.
    pub fn last_approved_recovery_pause(
        &self,
        account_id: &AccountId,
        dispatch_id: &str,
    ) -> Result<Option<LiveTargetControlAudit>, LiveJournalError> {
        self.with_published(|inner| {
            let index = inner
                .approved_pauses
                .get(&(account_id.clone(), dispatch_id.to_owned()));
            Ok(inner.control_audits(index).last().cloned())
        })
    }

    #[cfg(feature = "scenario")]
    pub fn scenario_fail_next_sync(&self) -> Result<(), LiveJournalError> {
        self.with_published(|inner| {
            inner.writer.scenario_fail_next_sync();
            Ok(())
        })
    }

    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    /// Native payload replay plus the shared physical scanner's exact tail binding (#544).
    pub fn verified_tail(path: impl AsRef<Path>) -> Result<LogTailBinding, LiveJournalError> {
        let events = replay_all(path.as_ref())?;
        let binding = Reader::verified_tail(path.as_ref())?;
        let expected =
            u64::try_from(events.len()).map_err(|_| LiveJournalError::SequenceMismatch)?;
        let actual = match binding.last_sequence {
            None => 0,
            Some(sequence) => sequence
                .0
                .checked_add(1)
                .ok_or(LiveJournalError::SequenceMismatch)?,
        };
        if expected != actual {
            return Err(LiveJournalError::SequenceMismatch);
        }
        Ok(binding)
    }

    /// Replay and canonically decode the global journal through `last_sequence`, inclusive.
    ///
    /// Later suffix records are outside the requested prefix. The returned events still begin at
    /// sequence zero so schema dispatch and global event sequencing use the same checks as full
    /// journal replay.
    pub fn replay_prefix(
        path: impl AsRef<Path>,
        last_sequence: EventSeq,
    ) -> Result<Vec<LiveJournalEvent>, LiveJournalError> {
        replay_with_receipts(path, Some(last_sequence))
            .map(|events| events.into_iter().map(|(event, _receipt)| event).collect())
    }

    /// Typed writer poison state for service readiness and producer shutdown. A durable append
    /// that was not published is an error: nothing may proceed past it without a verified reopen.
    pub fn poisoned(&self) -> Result<Option<PoisonReason>, LiveJournalError> {
        self.with_inner(|inner| {
            if let Some(reason) = inner.writer.poisoned() {
                return Ok(Some(*reason));
            }
            if inner.unpublished {
                return Err(LiveJournalError::Unpublished);
            }
            Ok(None)
        })
    }

    /// Append and fsync one event, then publish it only after its written frame decodes and
    /// validates like a replayed one. The supplied timestamp is used for payload and envelope.
    pub fn append(
        &self,
        account_id: AccountId,
        timestamp: OffsetDateTime,
        payload: LiveJournalPayload,
    ) -> Result<LiveJournalEvent, LiveJournalError> {
        self.with_published(|inner| {
            let event = LiveJournalEvent {
                account_id,
                seq: u64::try_from(inner.records.len())
                    .map_err(|_| LiveJournalError::SequenceMismatch)?,
                timestamp,
                payload,
            };
            let payload = serde_json::to_vec(&event)?;
            let source_id = SourceId(LIVE_JOURNAL_SOURCE.to_owned());
            // Any writer failure or a frame that fails replay decoding leaves this set: every read
            // then fails until a verified reopen, so no decision passes the unpublished record.
            inner.unpublished = true;
            let receipt = inner.writer.append_synced(EnvelopeIn {
                source_id: source_id.clone(),
                schema_version: LIVE_JOURNAL_SCHEMA_VERSION,
                parser_version: LIVE_JOURNAL_PARSER_VERSION,
                observed_at: SourceTimestamp(timestamp),
                received_at: ReceivedAt(timestamp),
                content_type: ContentType::Json,
                payload: payload.clone(),
            })?;
            let written = EventEnvelope {
                seq: receipt.sequence,
                source_id,
                schema_version: LIVE_JOURNAL_SCHEMA_VERSION,
                parser_version: LIVE_JOURNAL_PARSER_VERSION,
                observed_at: SourceTimestamp(timestamp),
                received_at: ReceivedAt(timestamp),
                content_type: ContentType::Json,
                raw_payload_hash: blake3::hash(&payload),
                prev_hash: inner.last_hash,
                this_hash: receipt.this_hash,
                payload,
            };
            let decoded = decode_record(&written, inner.records.len())?;
            inner.last_hash = receipt.this_hash;
            inner.publish(Arc::new(decoded.clone()));
            inner.unpublished = false;
            Ok(decoded)
        })
    }
}

/// Replay only `account_id` while validating the complete global hash chain and sequence.
pub fn replay_account(
    path: impl AsRef<Path>,
    account_id: &AccountId,
) -> Result<Vec<LiveJournalEvent>, LiveJournalError> {
    replay_all(path).map(|events| {
        events
            .into_iter()
            .filter(|event| &event.account_id == account_id)
            .collect()
    })
}

/// Resolve a committed seed's sequence reference against the fully validated journal.
/// An append followed by a failed SQLite staging transaction remains an unreferenced
/// attempt and is deliberately not returned for a different dispatch.
pub fn staged_dispatch_control_at(
    path: impl AsRef<Path>,
    seq: u64,
    dispatch_id: &str,
) -> Result<Option<LiveStagedDispatchControlAudit>, LiveJournalError> {
    Ok(replay_all(path)?
        .into_iter()
        .find(|event| event.seq == seq)
        .and_then(|event| match event.payload {
            LiveJournalPayload::StagedDispatchControl(audit)
                if audit.dispatch_id == dispatch_id =>
            {
                Some(*audit)
            }
            _ => None,
        }))
}

/// Replay one account and bind that projection to its final event in the verified journal scan.
pub fn replay_account_with_tail(
    path: impl AsRef<Path>,
    account_id: &AccountId,
) -> Result<(Vec<LiveJournalEvent>, LiveJournalTail), LiveJournalError> {
    let replayed = replay_all_with_receipts(path)?;
    let scanned_prefix = replayed
        .last()
        .map_or((None, blake3::Hash::from_bytes([0; 32])), |(_, receipt)| {
            (Some(receipt.sequence), receipt.this_hash)
        });
    let mut tail = LiveJournalTail {
        last_sequence: None,
        last_hash: blake3::Hash::from_bytes([0; 32]),
        scanned_prefix_last_sequence: scanned_prefix.0,
        scanned_prefix_last_hash: scanned_prefix.1,
    };
    let events = replayed
        .into_iter()
        .filter_map(|(event, receipt)| {
            (&event.account_id == account_id).then(|| {
                tail = LiveJournalTail {
                    last_sequence: Some(receipt.sequence),
                    last_hash: receipt.this_hash,
                    ..tail
                };
                event
            })
        })
        .collect();
    Ok((events, tail))
}

/// Verify that an account-local tail is the final account event in the recorded journal prefix.
///
/// The current journal may contain a suffix appended after the checkpoint. The recorded global
/// prefix identity makes an account-local `None` independently verifiable even in that case.
pub fn verify_account_tail_checkpoint(
    path: impl AsRef<Path>,
    account_id: &AccountId,
    checkpoint: LiveJournalTail,
) -> Result<(), LiveJournalError> {
    let replayed = replay_all_with_receipts(path)?;
    let prefix_len = match checkpoint.scanned_prefix_last_sequence {
        None => {
            if checkpoint.scanned_prefix_last_hash != blake3::Hash::from_bytes([0; 32]) {
                return Err(LiveJournalError::SequenceMismatch);
            }
            0
        }
        Some(last_sequence) => {
            let prefix_len = last_sequence
                .0
                .checked_add(1)
                .and_then(|value| usize::try_from(value).ok())
                .ok_or(LiveJournalError::SequenceMismatch)?;
            let (_, receipt) = replayed
                .get(prefix_len - 1)
                .ok_or(LiveJournalError::SequenceMismatch)?;
            if receipt.sequence != last_sequence
                || receipt.this_hash != checkpoint.scanned_prefix_last_hash
            {
                return Err(LiveJournalError::SequenceMismatch);
            }
            prefix_len
        }
    };
    let scanned_prefix = replayed
        .get(..prefix_len)
        .ok_or(LiveJournalError::SequenceMismatch)?;
    let actual_account_tail = scanned_prefix
        .iter()
        .rev()
        .find(|(event, _)| &event.account_id == account_id)
        .map_or((None, blake3::Hash::from_bytes([0; 32])), |(_, receipt)| {
            (Some(receipt.sequence), receipt.this_hash)
        });
    if actual_account_tail != (checkpoint.last_sequence, checkpoint.last_hash) {
        return Err(LiveJournalError::SequenceMismatch);
    }
    Ok(())
}

/// A journal fact whose identity must match an earlier `OrderPrepared` exactly.
pub enum PreparedOrderFact<'a> {
    Posted(&'a LiveOrderPostAudit),
    Reconciled(&'a LiveOrderReconciliationAudit),
    Finalized(&'a OrderFillFinalizedAudit),
}

/// Exact shared binding between an `OrderPrepared` record and every later order fact. The account
/// envelope is checked by the caller before invoking this matcher.
#[must_use]
pub fn prepared_order_fact_matches(
    prepared_seq: u64,
    prepared_identity: &LiveOrderIdentity,
    prepared_order_hash: &str,
    fact: PreparedOrderFact<'_>,
) -> bool {
    match fact {
        PreparedOrderFact::Posted(posted) => {
            posted.identity == *prepared_identity && posted.order_hash == prepared_order_hash
        }
        PreparedOrderFact::Reconciled(reconciled) => {
            let source_matches_outcome = matches!(
                (&reconciled.source, &reconciled.outcome),
                (
                    LiveReconciliationSource::PostResponse
                        | LiveReconciliationSource::OrderHashLookupAndCancel,
                    LiveJournalOrderOutcome::Matched { .. }
                        | LiveJournalOrderOutcome::Killed { .. }
                        | LiveJournalOrderOutcome::Rejected { .. }
                        | LiveJournalOrderOutcome::Ambiguous { .. }
                ) | (
                    LiveReconciliationSource::PolygonFinality,
                    LiveJournalOrderOutcome::FinalityPending { .. }
                        | LiveJournalOrderOutcome::FinalityConflict { .. }
                )
            );
            reconciled.identity == *prepared_identity
                && reconciled.order_hash == prepared_order_hash
                && source_matches_outcome
        }
        PreparedOrderFact::Finalized(finalized) => {
            finalized.identity == *prepared_identity
                && finalized.prepared_journal_seq == prepared_seq
        }
    }
}

/// Pure classification shared by live Polygon collection and retained-evidence replay. A receipt
/// that disagrees with an earlier immutable observation is always a conflict.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PolygonFinalityClassification {
    Pending {
        reason: String,
    },
    Conflict {
        reason: String,
    },
    Finalized {
        principal: CollateralAmount,
        quantity: ShareAmount,
        fee: CollateralAmount,
        matched_logs: Vec<MatchedLogIdentity>,
        chain_id: u64,
        finalized_head: u64,
    },
}

fn unavailable_polygon_error(error: &ReceiptError) -> bool {
    matches!(
        error,
        ReceiptError::MalformedRpc
            | ReceiptError::RpcError
            | ReceiptError::MissingResult
            | ReceiptError::UnsupportedFinalizedTag
    )
}

pub fn verified_rpc_body<'a>(
    attempt: &'a RawHttpAttempt,
    endpoint_kind: &str,
    method: &str,
    params: &serde_json::Value,
) -> Result<Option<&'a [u8]>, LiveJournalError> {
    let valid_query = |ordered_query: &[(String, String)]| {
        ordered_query.len() == 2
            && ordered_query[0] == ("rpc_method".to_owned(), method.to_owned())
            && ordered_query[1].0 == "rpc_params"
            && serde_json::from_str::<serde_json::Value>(&ordered_query[1].1)
                .is_ok_and(|actual| actual == *params)
    };
    match attempt {
        RawHttpAttempt::Response(response) => {
            if response.source_id != "polygon-receipt-rpc"
                || response.endpoint_kind != endpoint_kind
                || response.method != "POST"
                || response.path.is_empty()
                || !valid_query(&response.ordered_query)
                || response.attempt_ordinal != 1
                || response.received_at < response.observed_at
                || response.schema_version != 1
                || response.parser_version != 1
                || response.adapter_version.is_empty()
            {
                return Err(LiveJournalError::InvalidFinalityEvidence);
            }
            Ok((200..300)
                .contains(&response.status)
                .then_some(response.body.as_slice()))
        }
        RawHttpAttempt::TransportFailure(failure) => {
            if failure.source_id != "polygon-receipt-rpc"
                || failure.endpoint_kind != endpoint_kind
                || failure.method != "POST"
                || failure.path.is_empty()
                || !valid_query(&failure.ordered_query)
                || failure.attempt_ordinal != 1
                || failure.received_at < failure.observed_at
                || failure.schema_version != 1
                || failure.parser_version != 1
                || failure.adapter_version.is_empty()
            {
                return Err(LiveJournalError::InvalidFinalityEvidence);
            }
            Ok(None)
        }
    }
}

#[must_use]
pub fn classify_polygon_finality(
    prepared: &LiveOrderPreparedAudit,
    transaction_hashes: &[String],
    chain_id: &Result<u64, ReceiptError>,
    head: &Result<pe_venue_polymarket::FinalizedBlock, ReceiptError>,
    receipts: &BTreeMap<String, Result<Option<MatchedReceipt>, ReceiptError>>,
    blocks: &BTreeMap<u64, Result<pe_venue_polymarket::FinalizedBlock, ReceiptError>>,
    immutable_receipts: &BTreeMap<String, MatchedReceipt>,
) -> PolygonFinalityClassification {
    let pending = |reason| PolygonFinalityClassification::Pending { reason };
    let conflict = |reason| PolygonFinalityClassification::Conflict { reason };
    let Ok(chain_id) = chain_id else {
        return pending("polygon chain identity unavailable or not 137".to_owned());
    };
    if *chain_id != pe_venue_polymarket::FINALIZED_CHAIN_ID {
        return pending("polygon chain identity unavailable or not 137".to_owned());
    }
    let Ok(head) = head else {
        return pending("polygon finalized head unavailable".to_owned());
    };
    if transaction_hashes.is_empty() {
        return pending("authenticated match has no nonzero transaction hash yet".to_owned());
    }

    let mut fills = BTreeMap::<(String, u64), DecodedOrderFill>::new();
    let mut has_unfinalized = false;
    for hash in transaction_hashes {
        let Some(observation) = receipts.get(hash) else {
            return conflict(format!(
                "receipt request missing for authenticated transaction {hash}"
            ));
        };
        let receipt = match observation {
            Ok(Some(receipt)) => receipt,
            Ok(None) => {
                has_unfinalized = true;
                continue;
            }
            Err(error) if unavailable_polygon_error(error) => {
                return pending(format!("transaction receipt unavailable: {error}"));
            }
            Err(error) => return conflict(format!("transaction receipt conflict: {error}")),
        };
        if immutable_receipts
            .get(hash)
            .is_some_and(|prior| prior != receipt)
        {
            return conflict(
                "transaction receipt changed after becoming an immutable observation".to_owned(),
            );
        }
        if receipt.block_number > head.number {
            has_unfinalized = true;
            continue;
        }
        if receipt.block_number == head.number {
            if receipt.block_hash != head.hash {
                return conflict("receipt block hash conflicts with finalized head".to_owned());
            }
        } else {
            let Some(block) = blocks.get(&receipt.block_number) else {
                return conflict("canonical lower block evidence is missing".to_owned());
            };
            match block {
                Ok(canonical) if canonical.hash == receipt.block_hash => {}
                Ok(_) => return conflict("receipt block hash is not canonical".to_owned()),
                Err(error) if unavailable_polygon_error(error) => {
                    return pending(format!("canonical block unavailable: {error}"));
                }
                Err(error) => return conflict(format!("canonical block conflict: {error}")),
            }
        }
        let decoded = match decode_order_fills(receipt, &prepared.prepared) {
            Ok(decoded) => decoded,
            Err(error) => return conflict(format!("OrderFilled conflict: {error}")),
        };
        for fill in decoded {
            let key = (fill.transaction_hash.clone(), fill.log_index);
            match fills.get(&key) {
                Some(existing) if existing == &fill => {}
                Some(_) => {
                    return conflict(
                        "OrderFilled log identity was reused with different content".to_owned(),
                    );
                }
                None => {
                    fills.insert(key, fill);
                }
            }
        }
    }
    if has_unfinalized {
        return pending("one or more authenticated transactions are not finalized".to_owned());
    }
    if fills.is_empty() {
        return conflict("finalized receipts contain zero matching OrderFilled logs".to_owned());
    }
    let aggregates = fills.values().try_fold(
        (
            CollateralAmount::ZERO,
            ShareAmount::ZERO,
            CollateralAmount::ZERO,
        ),
        |(principal, quantity, fee), fill| {
            Some((
                principal.checked_add(fill.principal).ok()?,
                quantity.checked_add(fill.quantity).ok()?,
                fee.checked_add(fill.fee).ok()?,
            ))
        },
    );
    let Some((principal, quantity, fee)) = aggregates else {
        return conflict("finalized fill aggregation overflow".to_owned());
    };
    if prepared.economic.sizing.principal != prepared.prepared.maker_collateral
        || prepared.economic.ladder.minimum_shares != prepared.prepared.taker_shares
    {
        return conflict("prepared economics disagree with the signed order".to_owned());
    }
    let expected_principal = prepared.prepared.maker_collateral;
    if principal < expected_principal {
        return pending("finalized principal remains below the signed principal".to_owned());
    }
    if principal > expected_principal {
        return conflict("finalized principal exceeds the signed principal".to_owned());
    }
    if quantity < prepared.economic.ladder.minimum_shares {
        return conflict(
            "full-principal finalized quantity is below the signed minimum".to_owned(),
        );
    }
    if !fee_within_reserve(fee, prepared.economic.fee.reserve) {
        return conflict("finalized fee exceeds the prepared reserve".to_owned());
    }
    PolygonFinalityClassification::Finalized {
        principal,
        quantity,
        fee,
        matched_logs: fills
            .into_keys()
            .map(|(transaction_hash, log_index)| MatchedLogIdentity {
                transaction_hash,
                log_index,
            })
            .collect(),
        chain_id: *chain_id,
        finalized_head: head.number,
    }
}

/// Strictly re-execute a retained Polygon Pending/Conflict fact from its complete raw evidence,
/// including comparison with prior immutable observations. The returned receipts are newly
/// observed immutable facts that a later reconciliation or Final must retain.
pub fn verify_polygon_reconciliation(
    prepared: &LiveOrderPreparedAudit,
    transaction_hashes: &[String],
    reconciled: &LiveOrderReconciliationAudit,
    immutable_receipts: &BTreeMap<String, MatchedReceipt>,
) -> Result<BTreeMap<String, MatchedReceipt>, LiveJournalError> {
    if reconciled.source != LiveReconciliationSource::PolygonFinality
        || http_attempt_hashes(&reconciled.evidence)? != reconciled.evidence_hashes
    {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    }
    let ordered_hashes = transaction_hashes.iter().cloned().collect::<BTreeSet<_>>();
    if ordered_hashes.len() != transaction_hashes.len() {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    }
    let ordered_hashes = ordered_hashes.into_iter().collect::<Vec<_>>();
    let mut attempts = reconciled.evidence.iter();
    let chain_attempt = attempts
        .next()
        .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
    let chain_body = verified_rpc_body(
        chain_attempt,
        "polygon-chain-id",
        "eth_chainId",
        &serde_json::json!([]),
    )?;
    let chain_id = match chain_body {
        Some(body) => parse_chain_id_response(body),
        None => Err(ReceiptError::MalformedRpc),
    };

    let mut receipts = BTreeMap::new();
    for hash in &ordered_hashes {
        let attempt = attempts
            .next()
            .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
        let body = verified_rpc_body(
            attempt,
            "polygon-transaction-receipt",
            "eth_getTransactionReceipt",
            &serde_json::json!([hash]),
        )?;
        let parsed = match body {
            Some(body) => parse_receipt_response(body, hash),
            None => Err(ReceiptError::MalformedRpc),
        };
        receipts.insert(hash.clone(), parsed);
    }

    let head_attempt = attempts
        .next()
        .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
    let head_body = verified_rpc_body(
        head_attempt,
        "polygon-finalized-block",
        "eth_getBlockByNumber",
        &serde_json::json!(["finalized", false]),
    )?;
    let head = match head_body {
        Some(body) => parse_finalized_block_response(body),
        None => Err(ReceiptError::MalformedRpc),
    };

    let lower_heights = match &head {
        Ok(head) => receipts
            .values()
            .filter_map(|receipt| match receipt {
                Ok(Some(receipt)) if receipt.block_number < head.number => {
                    Some(receipt.block_number)
                }
                Ok(Some(_)) | Ok(None) | Err(_) => None,
            })
            .collect::<BTreeSet<_>>(),
        Err(_) => BTreeSet::new(),
    };
    let mut blocks = BTreeMap::new();
    for height in lower_heights {
        let expected_hash = receipts.values().find_map(|receipt| match receipt {
            Ok(Some(receipt)) if receipt.block_number == height => {
                Some(receipt.block_hash.as_str())
            }
            Ok(Some(_)) | Ok(None) | Err(_) => None,
        });
        let expected_hash = expected_hash.ok_or(LiveJournalError::InvalidFinalityEvidence)?;
        let attempt = attempts
            .next()
            .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
        let body = verified_rpc_body(
            attempt,
            "polygon-canonical-block",
            "eth_getBlockByNumber",
            &serde_json::json!([format!("0x{height:x}"), false]),
        )?;
        let block = match body {
            Some(body) => canonical_block_matches(body, height, expected_hash),
            None => Err(ReceiptError::MalformedRpc),
        };
        blocks.insert(height, block);
    }
    if attempts.next().is_some() {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    }

    let derived = classify_polygon_finality(
        prepared,
        &ordered_hashes,
        &chain_id,
        &head,
        &receipts,
        &blocks,
        immutable_receipts,
    );
    let expected = match &reconciled.outcome {
        LiveJournalOrderOutcome::FinalityPending { reason } => {
            PolygonFinalityClassification::Pending {
                reason: reason.clone(),
            }
        }
        LiveJournalOrderOutcome::FinalityConflict { reason } => {
            PolygonFinalityClassification::Conflict {
                reason: reason.clone(),
            }
        }
        _ => return Err(LiveJournalError::InvalidFinalityEvidence),
    };
    if derived != expected {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    }

    let mut immutable = BTreeMap::new();
    if chain_id == Ok(pe_venue_polymarket::FINALIZED_CHAIN_ID)
        && let Ok(head) = &head
    {
        for (hash, receipt) in &receipts {
            let Ok(Some(receipt)) = receipt else {
                continue;
            };
            let canonical = if receipt.block_number > head.number {
                false
            } else if receipt.block_number == head.number {
                receipt.block_hash == head.hash
            } else {
                blocks.get(&receipt.block_number).is_some_and(|block| {
                    block
                        .as_ref()
                        .is_ok_and(|block| block.hash == receipt.block_hash)
                })
            };
            if canonical {
                immutable.insert(hash.clone(), receipt.clone());
            }
        }
    }
    Ok(immutable)
}

fn strict_rpc_params(attempt: &RawHttpAttempt) -> Result<serde_json::Value, LiveJournalError> {
    let RawHttpAttempt::Response(response) = attempt else {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    };
    if response.ordered_query.len() != 2
        || response.ordered_query[0].0 != "rpc_method"
        || response.ordered_query[1].0 != "rpc_params"
    {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    }
    serde_json::from_str(&response.ordered_query[1].1)
        .map_err(|_| LiveJournalError::InvalidFinalityEvidence)
}

/// Strictly re-execute a retained successful Polygon Final from its complete raw evidence and
/// require its receipt requests to equal the authenticated transaction inventory, its canonical
/// block requests to equal the distinct lower receipt heights, and every earlier immutable
/// observation to agree.
pub fn verify_polygon_finalized(
    prepared: &LiveOrderPreparedAudit,
    authenticated_transaction_hashes: &BTreeSet<String>,
    finalized: &OrderFillFinalizedAudit,
    immutable_receipts: &BTreeMap<String, MatchedReceipt>,
) -> Result<(), LiveJournalError> {
    let mut chain_id = None;
    let mut receipts = BTreeMap::new();
    for attempt in &finalized.receipts {
        let RawHttpAttempt::Response(response) = attempt else {
            return Err(LiveJournalError::InvalidFinalityEvidence);
        };
        match response.endpoint_kind.as_str() {
            "polygon-chain-id" => {
                let body = verified_rpc_body(
                    attempt,
                    "polygon-chain-id",
                    "eth_chainId",
                    &serde_json::json!([]),
                )?
                .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
                let parsed = parse_chain_id_response(body)
                    .map_err(|_| LiveJournalError::InvalidFinalityEvidence)?;
                if chain_id.replace(parsed).is_some() {
                    return Err(LiveJournalError::InvalidFinalityEvidence);
                }
            }
            "polygon-transaction-receipt" => {
                let params = strict_rpc_params(attempt)?;
                let hash = params
                    .as_array()
                    .filter(|items| items.len() == 1)
                    .and_then(|items| items.first())
                    .and_then(serde_json::Value::as_str)
                    .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
                let body = verified_rpc_body(
                    attempt,
                    "polygon-transaction-receipt",
                    "eth_getTransactionReceipt",
                    &serde_json::json!([hash]),
                )?
                .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
                let receipt = parse_receipt_response(body, hash)
                    .map_err(|_| LiveJournalError::InvalidFinalityEvidence)?
                    .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
                if receipts.insert(hash.to_owned(), receipt).is_some() {
                    return Err(LiveJournalError::InvalidFinalityEvidence);
                }
            }
            _ => return Err(LiveJournalError::InvalidFinalityEvidence),
        }
    }
    let chain_id = chain_id.ok_or(LiveJournalError::InvalidFinalityEvidence)?;
    if authenticated_transaction_hashes.is_empty()
        || receipts.len() != authenticated_transaction_hashes.len()
        || receipts
            .keys()
            .any(|hash| !authenticated_transaction_hashes.contains(hash))
    {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    }
    if immutable_receipts
        .keys()
        .any(|hash| !receipts.contains_key(hash))
    {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    }

    let mut head = None;
    let mut blocks = BTreeMap::new();
    for attempt in &finalized.blocks {
        let RawHttpAttempt::Response(response) = attempt else {
            return Err(LiveJournalError::InvalidFinalityEvidence);
        };
        match response.endpoint_kind.as_str() {
            "polygon-finalized-block" => {
                let body = verified_rpc_body(
                    attempt,
                    "polygon-finalized-block",
                    "eth_getBlockByNumber",
                    &serde_json::json!(["finalized", false]),
                )?
                .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
                let parsed = parse_finalized_block_response(body)
                    .map_err(|_| LiveJournalError::InvalidFinalityEvidence)?;
                if head.replace(parsed).is_some() {
                    return Err(LiveJournalError::InvalidFinalityEvidence);
                }
            }
            "polygon-canonical-block" => {
                let params = strict_rpc_params(attempt)?;
                let number = params
                    .as_array()
                    .filter(|items| {
                        items.len() == 2 && items.get(1) == Some(&serde_json::Value::Bool(false))
                    })
                    .and_then(|items| items.first())
                    .and_then(serde_json::Value::as_str)
                    .and_then(|raw| raw.strip_prefix("0x"))
                    .and_then(|raw| u64::from_str_radix(raw, 16).ok())
                    .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
                let expected_hash = receipts
                    .values()
                    .find(|receipt| receipt.block_number == number)
                    .map(|receipt| receipt.block_hash.as_str())
                    .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
                let body = verified_rpc_body(
                    attempt,
                    "polygon-canonical-block",
                    "eth_getBlockByNumber",
                    &serde_json::json!([format!("0x{number:x}"), false]),
                )?
                .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
                let block = canonical_block_matches(body, number, expected_hash)
                    .map_err(|_| LiveJournalError::InvalidFinalityEvidence)?;
                if blocks.insert(number, Ok(block)).is_some() {
                    return Err(LiveJournalError::InvalidFinalityEvidence);
                }
            }
            _ => return Err(LiveJournalError::InvalidFinalityEvidence),
        }
    }
    let head = head.ok_or(LiveJournalError::InvalidFinalityEvidence)?;
    let required_block_heights = receipts
        .values()
        .filter_map(|receipt| (receipt.block_number < head.number).then_some(receipt.block_number))
        .collect::<BTreeSet<_>>();
    if blocks.keys().copied().collect::<BTreeSet<_>>() != required_block_heights {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    }

    let transaction_hashes = authenticated_transaction_hashes
        .iter()
        .cloned()
        .collect::<Vec<_>>();
    let receipt_observations = receipts
        .iter()
        .map(|(hash, receipt)| (hash.clone(), Ok(Some(receipt.clone()))))
        .collect();
    let derived = classify_polygon_finality(
        prepared,
        &transaction_hashes,
        &Ok(chain_id),
        &Ok(head),
        &receipt_observations,
        &blocks,
        immutable_receipts,
    );
    let PolygonFinalityClassification::Finalized {
        principal,
        quantity,
        fee,
        matched_logs,
        chain_id,
        finalized_head,
    } = derived
    else {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    };
    if finalized.principal != principal
        || finalized.quantity != quantity
        || finalized.fee != fee
        || finalized.matched_logs != matched_logs
        || finalized.chain_id != chain_id
        || finalized.finalized_head != finalized_head
    {
        return Err(LiveJournalError::InvalidFinalityEvidence);
    }
    Ok(())
}

struct OpenOrderState {
    entry: OpenOrderInventoryEntry,
    order_hash: String,
    prepared: Option<Arc<LiveOrderPreparedAudit>>,
    transaction_hashes: BTreeSet<String>,
    immutable_receipts: BTreeMap<String, MatchedReceipt>,
    terminal: bool,
    finality_conflict: bool,
    terminal_reconciliation: Option<Arc<LiveOrderReconciliationAudit>>,
}

fn insert_open_order(
    orders: &mut BTreeMap<(AccountId, String), OpenOrderState>,
    account_id: AccountId,
    prepared_journal_seq: u64,
    identity: LiveOrderIdentity,
    order_hash: String,
    prepared: Option<Arc<LiveOrderPreparedAudit>>,
) -> Result<(), LiveJournalError> {
    let key = (account_id.clone(), identity.dispatch_id.clone());
    if orders.contains_key(&key) {
        return Err(LiveJournalError::OrderFactConflict);
    }
    orders.insert(
        key,
        OpenOrderState {
            entry: OpenOrderInventoryEntry {
                identity,
                account_id,
                prepared_journal_seq,
            },
            order_hash,
            prepared,
            transaction_hashes: BTreeSet::new(),
            immutable_receipts: BTreeMap::new(),
            terminal: false,
            finality_conflict: false,
            terminal_reconciliation: None,
        },
    );
    Ok(())
}

/// Locate the first account-era Baseline. Consumers must validate the returned Baseline and reject
/// any later duplicate; facts before it are audit-only and must not create recovery or projection
/// state.
#[must_use]
pub fn first_account_baseline_index(
    events: &[LiveJournalEvent],
    account_id: &AccountId,
) -> Option<usize> {
    events.iter().position(|event| {
        event.account_id == *account_id
            && matches!(
                &event.payload,
                LiveJournalPayload::AccountPortfolioMarked(mark) if mark.kind == MarkKind::Baseline
            )
    })
}

/// Recover the verified journal without a service-tier admission verifier.
///
/// This remains a consuming inventory: it re-evaluates every admission's retained risk and account
/// evidence before returning recovery work. Service consumers with preceding source and financial
/// evidence must use [`recovery_inventory_with_admission_verifier`].
pub fn recovery_inventory(
    path: impl AsRef<Path>,
    era_live_prefix: Option<&LogTailBinding>,
) -> Result<LiveRecoveryInventory, LiveJournalError> {
    build_recovery_inventory(path, era_live_prefix, true, |_, _| Ok(()))
}

/// Classify recovery work from the verified journal without evaluating admission evidence.
///
/// This inventory is an idle-work hint only. It must never drive recovery consumption; consuming
/// paths must use [`recovery_inventory`] or [`recovery_inventory_with_admission_verifier`].
pub fn structural_recovery_inventory(
    path: impl AsRef<Path>,
    era_live_prefix: Option<&LogTailBinding>,
) -> Result<LiveRecoveryInventory, LiveJournalError> {
    build_recovery_inventory(path, era_live_prefix, false, |_, _| Ok(()))
}

/// Recover the verified journal after an outer owner has reconstructed every admission from its
/// preceding financial and source evidence. Execution-core cannot own that service-tier evidence,
/// so the callback is invoked for each admission with its exact preceding live-journal prefix
/// before any admission can become recovery work.
pub fn recovery_inventory_with_admission_verifier<F>(
    path: impl AsRef<Path>,
    era_live_prefix: Option<&LogTailBinding>,
    verify_admission: F,
) -> Result<LiveRecoveryInventory, LiveJournalError>
where
    F: FnMut(&LiveJournalEvent, &[LiveJournalEvent]) -> Result<(), LiveJournalError>,
{
    build_recovery_inventory(path, era_live_prefix, true, verify_admission)
}

fn build_recovery_inventory<F>(
    path: impl AsRef<Path>,
    era_live_prefix: Option<&LogTailBinding>,
    verify_admissions: bool,
    mut verify_admission: F,
) -> Result<LiveRecoveryInventory, LiveJournalError>
where
    F: FnMut(&LiveJournalEvent, &[LiveJournalEvent]) -> Result<(), LiveJournalError>,
{
    let path = path.as_ref();
    let mut events = replay_all(path)?;
    if let Some(prefix) = era_live_prefix {
        let current = Scanner::verify_prefix(prefix)?;
        let requested_path = std::fs::canonicalize(path)?;
        if current.path != requested_path {
            return Err(LiveJournalError::EventLog(pe_event_log::LogError::Io(
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "live recovery prefix belongs to a different journal",
                ),
            )));
        }
        events.retain(|event| {
            prefix
                .last_sequence
                .is_none_or(|last_sequence| event.seq > last_sequence.0)
        });
    }
    let account_ids = events
        .iter()
        .map(|event| event.account_id.clone())
        .collect::<BTreeSet<_>>();
    let baseline_sequences = account_ids
        .iter()
        .filter_map(|account_id| {
            first_account_baseline_index(&events, account_id)
                .map(|index| (account_id.clone(), events[index].seq))
        })
        .collect::<BTreeMap<_, _>>();
    events.retain(|event| {
        baseline_sequences
            .get(&event.account_id)
            .is_some_and(|baseline_seq| event.seq >= *baseline_seq)
    });
    if verify_admissions {
        let mut admission_keys = BTreeSet::new();
        for (event_index, event) in events.iter().enumerate() {
            if let LiveJournalPayload::AdmissionEvaluated(admission) = &event.payload {
                if !admission_keys.insert((
                    event.account_id.clone(),
                    admission.identity.dispatch_id.clone(),
                )) {
                    return Err(LiveJournalError::OrderFactConflict);
                }
                verify_admission(event, &events[..event_index])?;
            }
        }
    }
    let mut fold = LiveRecoveryFold::default();
    for event in &events {
        fold.apply(event, verify_admissions)?;
    }
    Ok(fold.inventory())
}

/// The recovery builder's rules advanced one journal record at a time. Callers feed each
/// account's records from its first Baseline on, in journal order; a record that fails leaves the
/// fold unusable.
#[derive(Default)]
pub struct LiveRecoveryFold {
    orders: BTreeMap<(AccountId, String), OpenOrderState>,
    account_ids: BTreeSet<AccountId>,
    account_bindings: BTreeMap<AccountId, LiveAccountBindingAudit>,
    evaluated_admissions: BTreeSet<(AccountId, String)>,
    approved_admissions: BTreeMap<(AccountId, String), (u64, Box<LiveAdmissionEvaluationAudit>)>,
    terminal_admissions: Vec<TerminalAdmissionRecoveryEntry>,
    terminal_keys: BTreeSet<(AccountId, String)>,
}

impl LiveRecoveryFold {
    /// Whether an Approved admission or a nonterminal order awaits recovery.
    #[must_use]
    pub fn has_pending_work(&self) -> bool {
        !self.approved_admissions.is_empty() || self.orders.values().any(|order| !order.terminal)
    }

    /// Whether any admission ended without an order or with a failed preparation.
    #[must_use]
    pub fn has_terminal_admissions(&self) -> bool {
        !self.terminal_admissions.is_empty()
    }

    /// Whether `dispatch_id` ended for `account_id` without an order or with a failed preparation.
    #[must_use]
    pub fn is_terminal_admission(&self, account_id: &AccountId, dispatch_id: &str) -> bool {
        self.terminal_keys
            .contains(&(account_id.clone(), dispatch_id.to_owned()))
    }

    /// Apply the next record. With `verify_admissions`, an admission's own risk decision and
    /// account evidence are re-evaluated; its financial reconstruction belongs to the caller.
    pub fn apply(
        &mut self,
        event: &LiveJournalEvent,
        verify_admissions: bool,
    ) -> Result<(), LiveJournalError> {
        let Self {
            orders,
            account_ids,
            account_bindings,
            evaluated_admissions,
            approved_admissions,
            terminal_admissions,
            terminal_keys,
        } = self;
        account_ids.insert(event.account_id.clone());
        match &event.payload {
            LiveJournalPayload::OrderPrepared(prepared) => {
                let admission_key = (
                    event.account_id.clone(),
                    prepared.identity.dispatch_id.clone(),
                );
                let (_, admission) = approved_admissions
                    .remove(&admission_key)
                    .ok_or(LiveJournalError::OrderFactConflict)?;
                if admission.identity != prepared.identity
                    || admission.frozen_binding != prepared.frozen_binding
                    || admission.economic != prepared.economic
                    || admission.account_state.as_ref() != Some(&prepared.account_state)
                {
                    return Err(LiveJournalError::OrderFactConflict);
                }
                insert_open_order(
                    orders,
                    event.account_id.clone(),
                    event.seq,
                    prepared.identity.clone(),
                    prepared.prepared.order_hash.clone(),
                    Some(Arc::clone(prepared)),
                )?;
            }
            LiveJournalPayload::AdmissionEvaluated(admission) => {
                if verify_admissions {
                    verify_live_admission_evaluation(
                        admission,
                        event.timestamp,
                        account_bindings.get(&event.account_id),
                        None,
                    )
                    .map_err(|error| match error {
                        LiveAdmissionEvaluationError::Journal(error) => error,
                        LiveAdmissionEvaluationError::InvalidRiskDecision
                        | LiveAdmissionEvaluationError::InvalidAccountEvidence => {
                            LiveJournalError::OrderFactConflict
                        }
                    })?;
                }
                let key = (
                    event.account_id.clone(),
                    admission.identity.dispatch_id.clone(),
                );
                if !evaluated_admissions.insert(key.clone()) {
                    return Err(LiveJournalError::OrderFactConflict);
                }
                if admission.verdict == LiveAdmissionVerdict::Approved {
                    approved_admissions.insert(key, (event.seq, admission.clone()));
                } else if let LiveAdmissionVerdict::Refused(reason) = &admission.verdict {
                    terminal_keys.insert(key);
                    terminal_admissions.push(TerminalAdmissionRecoveryEntry {
                        account_id: event.account_id.clone(),
                        journal_seq: event.seq,
                        identity: admission.identity.clone(),
                        outcome: TerminalAdmissionRecoveryOutcome::Refused(reason.clone()),
                    });
                }
            }
            LiveJournalPayload::OrderPreparationFailed(failed) => {
                let key = (
                    event.account_id.clone(),
                    failed.identity.dispatch_id.clone(),
                );
                if let Some((_, admission)) = approved_admissions.remove(&key) {
                    if admission.identity != failed.identity {
                        return Err(LiveJournalError::OrderFactConflict);
                    }
                } else {
                    let order = orders
                        .get_mut(&key)
                        .ok_or(LiveJournalError::OrderFactConflict)?;
                    if order.entry.identity != failed.identity || order.terminal {
                        return Err(LiveJournalError::OrderFactConflict);
                    }
                    order.terminal = true;
                }
                terminal_keys.insert(key);
                terminal_admissions.push(TerminalAdmissionRecoveryEntry {
                    account_id: event.account_id.clone(),
                    journal_seq: event.seq,
                    identity: failed.identity.clone(),
                    outcome: TerminalAdmissionRecoveryOutcome::PreparationFailed(failed.clone()),
                });
            }
            LiveJournalPayload::AccountPortfolioMarked(mark) => {
                if mark.kind == MarkKind::Baseline {
                    if !mark.account_binding.is_valid_for(&event.account_id)
                        || account_bindings.contains_key(&event.account_id)
                    {
                        return Err(LiveJournalError::RequestBinding);
                    }
                    account_bindings.insert(event.account_id.clone(), mark.account_binding.clone());
                }
            }
            LiveJournalPayload::LegacyV1(raw) => {
                if let Some((identity, order_hash)) = legacy_v1::prepared_order(&raw.0)? {
                    insert_open_order(
                        orders,
                        event.account_id.clone(),
                        event.seq,
                        identity,
                        order_hash,
                        None,
                    )?;
                }
            }
            LiveJournalPayload::OrderPosted(posted) => {
                let key = (
                    event.account_id.clone(),
                    posted.identity.dispatch_id.clone(),
                );
                let order = orders
                    .get(&key)
                    .ok_or(LiveJournalError::OrderFactConflict)?;
                if order.terminal
                    || !prepared_order_fact_matches(
                        order.entry.prepared_journal_seq,
                        &order.entry.identity,
                        &order.order_hash,
                        PreparedOrderFact::Posted(posted),
                    )
                {
                    return Err(LiveJournalError::OrderFactConflict);
                }
            }
            LiveJournalPayload::OrderReconciled(reconciled) => {
                let key = (
                    event.account_id.clone(),
                    reconciled.identity.dispatch_id.clone(),
                );
                let order = orders
                    .get_mut(&key)
                    .ok_or(LiveJournalError::OrderFactConflict)?;
                if order.terminal {
                    if order.terminal_reconciliation.as_deref() == Some(reconciled.as_ref()) {
                        return Ok(());
                    }
                    return Err(LiveJournalError::OrderFactConflict);
                }
                if !prepared_order_fact_matches(
                    order.entry.prepared_journal_seq,
                    &order.entry.identity,
                    &order.order_hash,
                    PreparedOrderFact::Reconciled(reconciled),
                ) {
                    return Err(LiveJournalError::OrderFactConflict);
                }
                if reconciled.source == LiveReconciliationSource::PolygonFinality {
                    let prepared = order
                        .prepared
                        .as_deref()
                        .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
                    let transaction_hashes =
                        order.transaction_hashes.iter().cloned().collect::<Vec<_>>();
                    let immutable = verify_polygon_reconciliation(
                        prepared,
                        &transaction_hashes,
                        reconciled,
                        &order.immutable_receipts,
                    )?;
                    if matches!(
                        reconciled.outcome,
                        LiveJournalOrderOutcome::FinalityPending { .. }
                    ) {
                        order.immutable_receipts.extend(immutable);
                    }
                }
                if let LiveJournalOrderOutcome::Matched {
                    transaction_hashes, ..
                } = &reconciled.outcome
                {
                    order
                        .transaction_hashes
                        .extend(transaction_hashes.iter().cloned());
                }
                if matches!(
                    reconciled.outcome,
                    LiveJournalOrderOutcome::Killed { .. }
                        | LiveJournalOrderOutcome::Rejected { .. }
                ) {
                    order.terminal = true;
                    order.terminal_reconciliation = Some(reconciled.clone());
                }
                if matches!(
                    reconciled.outcome,
                    LiveJournalOrderOutcome::FinalityConflict { .. }
                ) {
                    order.terminal = true;
                    order.finality_conflict = true;
                    order.terminal_reconciliation = Some(reconciled.clone());
                }
            }
            LiveJournalPayload::OrderFillFinalized(finalized) => {
                let key = (
                    event.account_id.clone(),
                    finalized.identity.dispatch_id.clone(),
                );
                let order = orders
                    .get_mut(&key)
                    .ok_or(LiveJournalError::OrderFactConflict)?;
                if !prepared_order_fact_matches(
                    order.entry.prepared_journal_seq,
                    &order.entry.identity,
                    &order.order_hash,
                    PreparedOrderFact::Finalized(finalized),
                ) {
                    return Err(LiveJournalError::OrderFactConflict);
                }
                if order.terminal || order.finality_conflict {
                    return Err(LiveJournalError::OrderFactConflict);
                }
                let prepared = order
                    .prepared
                    .as_deref()
                    .ok_or(LiveJournalError::InvalidFinalityEvidence)?;
                verify_polygon_finalized(
                    prepared,
                    &order.transaction_hashes,
                    finalized,
                    &order.immutable_receipts,
                )?;
                order.terminal = true;
            }
            LiveJournalPayload::StagedDispatchControl(_)
            | LiveJournalPayload::PendingTargetControl(_)
            | LiveJournalPayload::ApprovedRecoveryControlPause(_)
            | LiveJournalPayload::RedemptionRequested(_)
            | LiveJournalPayload::RedemptionTransactionIdentified(_)
            | LiveJournalPayload::RedemptionReceiptTransition(_)
            | LiveJournalPayload::ResolutionFinalized(_)
            | LiveJournalPayload::RedemptionCustodyReconciled(_)
            | LiveJournalPayload::CollateralCredited(_)
            | LiveJournalPayload::CredentialBindingMismatch { .. }
            | LiveJournalPayload::ModeTransitionApplied(_) => {}
        }
        Ok(())
    }

    /// The recovery work implied by the records applied so far.
    #[must_use]
    pub fn inventory(&self) -> LiveRecoveryInventory {
        let mut open_orders = self
            .orders
            .values()
            .filter(|order| !order.terminal)
            .map(|order| OpenOrderRecoveryEntry {
                inventory: order.entry.clone(),
                prepared: order.prepared.clone(),
                transaction_hashes: order.transaction_hashes.iter().cloned().collect(),
                immutable_receipts: order.immutable_receipts.clone(),
            })
            .collect::<Vec<_>>();
        open_orders.sort_by_key(|order| order.inventory.prepared_journal_seq);
        let mut approved_admissions = self
            .approved_admissions
            .iter()
            .map(|((account_id, _), (admission_journal_seq, admission))| {
                ApprovedAdmissionRecoveryEntry {
                    account_id: account_id.clone(),
                    admission_journal_seq: *admission_journal_seq,
                    admission: admission.clone(),
                }
            })
            .collect::<Vec<_>>();
        approved_admissions.sort_by_key(|admission| admission.admission_journal_seq);
        let mut terminal_admissions = self.terminal_admissions.clone();
        terminal_admissions.sort_by_key(|admission| admission.journal_seq);
        LiveRecoveryInventory {
            account_ids: self.account_ids.iter().cloned().collect(),
            approved_admissions,
            terminal_admissions,
            open_orders,
        }
    }
}

mod legacy_v1 {
    use super::*;

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct LiveAccountStateAudit {
        pub observed_at: OffsetDateTime,
        pub closed_only: bool,
        pub geoblocked: bool,
        pub selected_spender: String,
        pub collateral_balance: CollateralAmount,
        pub allowance: CollateralAmount,
        pub reconciled_free_collateral: CollateralAmount,
        pub schema_version: u16,
        pub parser_version: u16,
        pub evidence: Vec<RawHttpAttempt>,
        pub evidence_hashes: Vec<String>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct LiveFeeEvidenceAudit {
        pub gamma_fees_enabled: Option<serde_json::Value>,
        pub gamma_fee_schedule: Option<serde_json::Value>,
        pub gamma_maker_base_fee_bps: Option<serde_json::Value>,
        pub gamma_taker_base_fee_bps: Option<serde_json::Value>,
        pub clob_maker_base_fee_bps: Option<serde_json::Value>,
        pub clob_taker_base_fee_bps: Option<serde_json::Value>,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct LiveMarketEvidenceAudit {
        pub condition_id: PolymarketConditionId,
        pub ordered_outcome_token_ids: [PolymarketTokenId; 2],
        pub neg_risk: bool,
        pub minimum_tick_size: Price,
        pub minimum_order_size: ShareAmount,
        pub fee_evidence: LiveFeeEvidenceAudit,
        pub raw_gamma_market_hash: String,
        pub raw_clob_market_hash: String,
        pub observed_at_unix: i64,
        pub schema_version: u32,
        pub parser_version: u32,
        pub freshness_window_secs: u64,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct LiveAdmissionArtifactAudit {
        pub market: LiveMarketEvidenceAudit,
        pub settlement: VenueSettlementRecord,
        pub artifact_bundle_hash: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct LadderPlanAudit {
        pub used_asks: Vec<LadderAskAudit>,
        pub best_ask: Price,
        pub limit_price: Price,
        pub shares: ShareAmount,
        pub estimated_ladder_spend: CollateralAmount,
        pub worst_case_debit: CollateralAmount,
        pub plan_hash: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct LiveAdmissionEvaluationAudit {
        pub identity: LiveOrderIdentity,
        pub frozen_binding: CredentialBindingIdentity,
        pub current_binding: CredentialBindingIdentity,
        pub requested_mode: LiveControlMode,
        pub effective_mode: LiveControlMode,
        pub artifact: LiveAdmissionArtifactAudit,
        pub ladder: LadderPlanAudit,
        pub account_state: Option<LiveAccountStateAudit>,
        pub account_read_failure_evidence: Vec<RawHttpAttempt>,
        pub account_read_failure_evidence_hashes: Vec<String>,
        pub verdict: LiveAdmissionVerdict,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct LiveOrderPreparedAudit {
        pub identity: LiveOrderIdentity,
        pub frozen_binding: CredentialBindingIdentity,
        pub admission: LiveAdmissionArtifactAudit,
        pub account_state: LiveAccountStateAudit,
        pub ladder: LadderPlanAudit,
        pub prepared: PreparedPolymarketBuy,
        pub prepared_audit_hash: String,
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(rename_all = "snake_case", tag = "kind", content = "payload")]
    pub(super) enum LiveJournalPayload {
        AdmissionEvaluated(Box<LiveAdmissionEvaluationAudit>),
        OrderPreparationFailed(Box<LiveOrderPreparationFailedAudit>),
        OrderPrepared(Box<LiveOrderPreparedAudit>),
        OrderPosted(Box<LiveOrderPostAudit>),
        OrderReconciled(Box<LiveOrderReconciliationAudit>),
        RedemptionRequested(Box<RedemptionRequestedAudit>),
        RedemptionTransactionIdentified(Box<RedemptionTransactionAudit>),
        RedemptionReceiptTransition(Box<RedemptionReceiptAudit>),
        CredentialBindingMismatch {
            frozen: CredentialBindingIdentity,
            current: CredentialBindingIdentity,
        },
        ModeTransitionApplied(LiveModeTransitionAudit),
    }

    #[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
    #[serde(deny_unknown_fields)]
    pub(super) struct LiveJournalEvent {
        pub account_id: AccountId,
        pub seq: u64,
        pub timestamp: OffsetDateTime,
        pub payload: LiveJournalPayload,
    }

    pub(super) fn prepared_order(
        raw_event: &serde_json::Value,
    ) -> Result<Option<(LiveOrderIdentity, String)>, serde_json::Error> {
        let event = serde_json::from_value::<LiveJournalEvent>(raw_event.clone())?;
        Ok(match event.payload {
            LiveJournalPayload::OrderPrepared(prepared) => {
                Some((prepared.identity, prepared.prepared.order_hash))
            }
            _ => None,
        })
    }

    pub(super) fn convert(
        event: LiveJournalEvent,
        raw_event: serde_json::Value,
    ) -> super::LiveJournalEvent {
        let payload = match event.payload {
            LiveJournalPayload::AdmissionEvaluated(_) | LiveJournalPayload::OrderPrepared(_) => {
                super::LiveJournalPayload::LegacyV1(Box::new(super::LegacyV1Payload(raw_event)))
            }
            LiveJournalPayload::OrderPreparationFailed(value) => {
                super::LiveJournalPayload::OrderPreparationFailed(value)
            }
            LiveJournalPayload::OrderPosted(value) => super::LiveJournalPayload::OrderPosted(value),
            LiveJournalPayload::OrderReconciled(value) => {
                super::LiveJournalPayload::OrderReconciled(value.into())
            }
            LiveJournalPayload::RedemptionRequested(value) => {
                super::LiveJournalPayload::RedemptionRequested(value)
            }
            LiveJournalPayload::RedemptionTransactionIdentified(value) => {
                super::LiveJournalPayload::RedemptionTransactionIdentified(value)
            }
            LiveJournalPayload::RedemptionReceiptTransition(value) => {
                super::LiveJournalPayload::RedemptionReceiptTransition(value)
            }
            LiveJournalPayload::CredentialBindingMismatch { frozen, current } => {
                super::LiveJournalPayload::CredentialBindingMismatch { frozen, current }
            }
            LiveJournalPayload::ModeTransitionApplied(value) => {
                super::LiveJournalPayload::ModeTransitionApplied(value)
            }
        };
        super::LiveJournalEvent {
            account_id: event.account_id,
            seq: event.seq,
            timestamp: event.timestamp,
            payload,
        }
    }
}

/// Replay and validate the complete account-tagged journal once for bulk reference checks.
pub fn replay_all(path: impl AsRef<Path>) -> Result<Vec<LiveJournalEvent>, LiveJournalError> {
    replay_all_with_receipts(path)
        .map(|events| events.into_iter().map(|(event, _receipt)| event).collect())
}

fn replay_all_with_receipts(
    path: impl AsRef<Path>,
) -> Result<Vec<(LiveJournalEvent, AppendReceipt)>, LiveJournalError> {
    replay_with_receipts(path, None)
}

fn replay_with_receipts(
    path: impl AsRef<Path>,
    last_sequence: Option<EventSeq>,
) -> Result<Vec<(LiveJournalEvent, AppendReceipt)>, LiveJournalError> {
    let mut events = Vec::new();
    for item in Reader::replay(path)? {
        let (seq, envelope) = item?;
        if last_sequence.is_some_and(|last_sequence| seq > last_sequence) {
            break;
        }
        if seq != envelope.seq {
            return Err(LiveJournalError::SequenceMismatch);
        }
        let event = decode_record(&envelope, events.len())?;
        events.push((
            event,
            AppendReceipt {
                sequence: seq,
                this_hash: envelope.this_hash,
            },
        ));
    }
    if last_sequence.is_some_and(|last_sequence| {
        events.last().map(|(_, receipt)| receipt.sequence) != Some(last_sequence)
    }) {
        return Err(LiveJournalError::SequenceMismatch);
    }
    Ok(events)
}

/// Decode one verified frame as the `expected`-th journal record: envelope identity, schema
/// dispatch, sequence and timestamp binding, and control-record validity.
fn decode_record(
    envelope: &EventEnvelope,
    expected: usize,
) -> Result<LiveJournalEvent, LiveJournalError> {
    if envelope.source_id != SourceId(LIVE_JOURNAL_SOURCE.to_owned())
        || !matches!(envelope.schema_version, 1 | LIVE_JOURNAL_SCHEMA_VERSION)
        || envelope.parser_version != LIVE_JOURNAL_PARSER_VERSION
        || envelope.content_type != ContentType::Json
    {
        return Err(LiveJournalError::UnexpectedEnvelope);
    }
    let event: LiveJournalEvent = if envelope.schema_version == 1 {
        let raw_event = serde_json::from_slice(&envelope.payload)?;
        let legacy = serde_json::from_slice(&envelope.payload)?;
        legacy_v1::convert(legacy, raw_event)
    } else {
        serde_json::from_slice(&envelope.payload)?
    };
    let expected = u64::try_from(expected).map_err(|_| LiveJournalError::SequenceMismatch)?;
    if envelope.seq.0 != expected
        || event.seq != expected
        || event.timestamp != envelope.observed_at.0
    {
        return Err(LiveJournalError::SequenceMismatch);
    }
    validate_control_event(&event)?;
    Ok(event)
}

fn validate_control_event(event: &LiveJournalEvent) -> Result<(), LiveJournalError> {
    let valid = match &event.payload {
        LiveJournalPayload::StagedDispatchControl(staged) => {
            staged.valid()
                && staged
                    .targets
                    .first()
                    .is_some_and(|first| first.account_id == event.account_id)
                && staged.targets.iter().all(|target| {
                    target.control.decided_at_unix == event.timestamp.unix_timestamp()
                })
        }
        LiveJournalPayload::PendingTargetControl(target) => {
            target.valid()
                && target.account_id == event.account_id
                && target.control.decided_at_unix == event.timestamp.unix_timestamp()
        }
        LiveJournalPayload::ApprovedRecoveryControlPause(target) => {
            target.valid()
                && target.outcome == LiveTargetControlOutcome::Pause
                && target.account_id == event.account_id
                && target.control.decided_at_unix == event.timestamp.unix_timestamp()
        }
        LiveJournalPayload::OrderPreparationFailed(failed) => {
            (match failed.failure {
                LiveOrderPreparationFailure::PrePostNotArmed => failed
                    .control
                    .as_ref()
                    .is_some_and(LiveControlObservation::not_armed),
                LiveOrderPreparationFailure::PrePostControlUnavailable => failed
                    .control
                    .as_ref()
                    .is_some_and(LiveControlObservation::unavailable),
                LiveOrderPreparationFailure::RecoveryAdmissionExpired
                    if failed.control.is_some() =>
                {
                    failed
                        .control
                        .as_ref()
                        .is_some_and(LiveControlObservation::not_armed)
                }
                _ => failed.control.is_none(),
            }) && failed
                .control
                .as_ref()
                .is_none_or(|control| control.decided_at_unix == event.timestamp.unix_timestamp())
        }
        _ => true,
    };
    if valid {
        Ok(())
    } else {
        Err(LiveJournalError::InvalidControlEvidence)
    }
}

pub(crate) fn hash_serializable<T: Serialize + ?Sized>(
    value: &T,
) -> Result<String, LiveJournalError> {
    serde_json::to_vec(value)
        .map(|bytes| blake3::hash(&bytes).to_hex().to_string())
        .map_err(Into::into)
}

/// Stable hash that binds an account/custody request descriptor into retained account evidence.
pub fn request_descriptor_hash(
    descriptor: &SanitizedHttpRequestDescriptor,
) -> Result<String, LiveJournalError> {
    hash_serializable(&(
        "prediction-edge/live-http-request-descriptor/v1",
        descriptor,
    ))
}

/// Verify an explicit retained descriptor hash before its attempt is classified.
pub fn verify_http_response_request(
    descriptor: &SanitizedHttpRequestDescriptor,
    retained_descriptor_hash: &str,
) -> Result<(), LiveJournalError> {
    if request_descriptor_hash(descriptor)? != retained_descriptor_hash {
        return Err(LiveJournalError::RequestBinding);
    }
    Ok(())
}

pub(crate) fn http_attempt_hash(attempt: &RawHttpAttempt) -> Result<String, LiveJournalError> {
    hash_serializable(&("prediction-edge/live-http-attempt/v1", attempt))
}

pub fn http_attempt_hashes(attempts: &[RawHttpAttempt]) -> Result<Vec<String>, LiveJournalError> {
    attempts.iter().map(http_attempt_hash).collect()
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use std::os::unix::fs::PermissionsExt as _;

    use pe_core_types::{BasisPoints, EventSeq, Side, WalletAddress};
    use pe_risk_engine::RiskSnapshot;
    use tempfile::tempdir;
    use time::macros::datetime;

    use super::*;

    #[test]
    fn blocking_live_journal_preserves_runtime_progress() {
        let dir = tempdir().unwrap();
        let journal = Arc::new(LiveJournal::open(dir.path().join("journal.log")).unwrap());
        let holder = Arc::clone(&journal);
        crate::runtime_progress::assert_progress(
            move |entered, release| {
                holder
                    .with_inner(|_| {
                        entered.send(()).unwrap();
                        release.recv().unwrap();
                        Ok(())
                    })
                    .unwrap();
            },
            move || {
                assert!(journal.records_from(0).unwrap().is_empty());
            },
        );
    }

    #[test]
    fn recorded_control_outcomes_validate_clock_mode_and_binding() {
        let observed = LiveControlObservation {
            decided_at_unix: 1_000,
            last_successful_read_unix: Some(999),
            stale_after_secs: 120,
            availability: LiveControlAvailability::Fresh,
            account_present: true,
            requested_mode: Some(LiveControlMode::LiveTiny),
            effective_mode: Some(LiveControlMode::LiveTiny),
            credential_version_available: true,
            bundle_version: Some(7),
        };
        let binding = CredentialBindingIdentity {
            version: 7,
            key_id: "key-a".to_owned(),
        };
        let first = LiveStagedTargetControlAudit {
            account_id: AccountId::new("primary").unwrap(),
            exec_rank: 0,
            is_primary: true,
            execution_order: 9,
            control: observed.clone(),
            observed_credential_key_id: "key-a".to_owned(),
            frozen_binding: binding.clone(),
        };
        let second = LiveStagedTargetControlAudit {
            account_id: AccountId::new("secondary").unwrap(),
            exec_rank: 1,
            is_primary: false,
            execution_order: 0,
            control: observed.clone(),
            observed_credential_key_id: "key-a".to_owned(),
            frozen_binding: binding,
        };
        let staged = LiveStagedDispatchControlAudit {
            dispatch_id: "dispatch".to_owned(),
            targets: vec![first, second],
        };
        assert!(staged.valid());
        let mut key_mismatch = staged.clone();
        key_mismatch.targets[1].frozen_binding.key_id = "key-b".to_owned();
        assert!(
            !key_mismatch.valid(),
            "same version with a different key must fail replay"
        );
        let mut bad_rank = staged.clone();
        bad_rank.targets[1].exec_rank = 2;
        assert!(!bad_rank.valid());
        let mut future = observed.clone();
        future.last_successful_read_unix = Some(1_001);
        assert!(!future.valid_shape());
        future.availability = LiveControlAvailability::Stale;
        assert!(future.unavailable());
        let mut failed_read = observed.clone();
        failed_read.availability = LiveControlAvailability::FailedRead;
        failed_read.credential_version_available = false;
        failed_read.bundle_version = None;
        assert!(
            failed_read.unavailable(),
            "failed read wins over a still-fresh last success"
        );
        failed_read.last_successful_read_unix = None;
        assert!(!failed_read.valid_shape(), "never-read snapshots are stale");
        let mut absent = observed;
        absent.account_present = false;
        absent.requested_mode = None;
        absent.effective_mode = None;
        absent.credential_version_available = false;
        absent.bundle_version = None;
        assert!(absent.not_armed());

        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let event = journal
            .append(
                AccountId::new("primary").unwrap(),
                OffsetDateTime::from_unix_timestamp(1_000).unwrap(),
                LiveJournalPayload::StagedDispatchControl(Box::new(staged.clone())),
            )
            .unwrap();
        assert_eq!(
            staged_dispatch_control_at(&path, event.seq, "dispatch").unwrap(),
            Some(staged)
        );
        assert!(
            staged_dispatch_control_at(&path, event.seq, "other")
                .unwrap()
                .is_none()
        );
        assert!(
            staged_dispatch_control_at(&path, event.seq + 1, "dispatch")
                .unwrap()
                .is_none()
        );
    }
    use crate::economic::{
        BalanceAudit, ECONOMIC_PREPARED_VERSION, EconomicPrepared, FeeAudit, MarketSelection,
        RiskAudit, RiskDecisionAudit, SizingAudit, SizingModeAudit,
    };

    fn identity(dispatch: &str) -> LiveOrderIdentity {
        let account_id = AccountId::new("account").unwrap();
        LiveOrderIdentity {
            dispatch_id: dispatch.to_owned(),
            idempotency_key: LiveOrderIdentity::idempotency_key_for(dispatch, &account_id),
            quote_id: "quote".to_owned(),
            config_hash: "config".to_owned(),
            decision_hash: "decision".to_owned(),
            evidence_hashes: vec!["evidence".to_owned()],
            fill_projection: None,
            schema_version: 1,
            parser_version: 1,
        }
    }

    fn prepared_with_empty_account_evidence(dispatch: &str) -> Box<LiveOrderPreparedAudit> {
        let identity = identity(dispatch);
        let condition_id = PolymarketConditionId("condition".to_owned());
        let token_id = PolymarketTokenId("yes".to_owned());
        let price = Price::new(rust_decimal::Decimal::new(5, 1)).unwrap();
        let shares = ShareAmount::from_whole(1).unwrap();
        let principal =
            CollateralAmount::from_decimal_exact(rust_decimal::Decimal::new(5, 1)).unwrap();
        let receipt = AppendReceipt {
            sequence: EventSeq(1),
            this_hash: blake3::Hash::from_bytes([1; 32]),
        };
        let observed_at = datetime!(2026-08-11 12:00 UTC);
        let account_state = LiveAccountStateAudit {
            observed_at,
            closed_only: false,
            geoblocked: false,
            selected_spender: "exchange".to_owned(),
            collateral_balance: CollateralAmount::from_whole(10).unwrap(),
            allowance: CollateralAmount::from_whole(10).unwrap(),
            reconciled_free_collateral: CollateralAmount::from_whole(10).unwrap(),
            schema_version: 1,
            parser_version: 1,
            evidence: Vec::new(),
            request_descriptor_hashes: Vec::new(),
            evidence_hashes: Vec::new(),
        };
        let prepared = PreparedPolymarketBuy {
            condition_id: condition_id.clone(),
            outcome_id: pe_core_types::OutcomeId(0),
            token_id: token_id.clone(),
            maker: "maker".to_owned(),
            signer: "signer".to_owned(),
            funder: "funder".to_owned(),
            verifying_contract: "exchange".to_owned(),
            spender: "exchange".to_owned(),
            exchange_domain_version: 2,
            neg_risk: false,
            side: "BUY".to_owned(),
            salt: "1".to_owned(),
            timestamp_ms: 1,
            expiration: "0".to_owned(),
            maker_collateral: principal,
            taker_shares: shares,
            limit_price: price,
            minimum_tick_size: Price::new(rust_decimal::Decimal::new(1, 2)).unwrap(),
            signature_type: 1,
            order_type: "FOK".to_owned(),
            post_only: false,
            defer_exec: false,
            metadata: "metadata".to_owned(),
            builder: "0".to_owned(),
            order_hash: format!("order-{dispatch}"),
            post_body_hash: "body".to_owned(),
            sdk_version: "fixture".to_owned(),
            sdk_archive_sha256: "fixture".to_owned(),
            metadata_hashes: Vec::new(),
            worst_case_debit: principal,
        };
        Box::new(LiveOrderPreparedAudit {
            identity: identity.clone(),
            frozen_binding: CredentialBindingIdentity {
                version: 1,
                key_id: "key".to_owned(),
            },
            economic: EconomicPrepared {
                version: ECONOMIC_PREPARED_VERSION,
                market: MarketSelection {
                    condition_id: condition_id.clone(),
                    outcome_index: 0,
                    token_id: token_id.clone(),
                    side: Side::Buy,
                    market_id: condition_id.0.clone(),
                },
                admission: LiveAdmissionArtifactAudit {
                    market: LiveMarketEvidenceAudit {
                        condition_id: condition_id.clone(),
                        ordered_outcome_token_ids: [
                            token_id.clone(),
                            PolymarketTokenId("no".to_owned()),
                        ],
                        neg_risk: false,
                        minimum_tick_size: prepared.minimum_tick_size,
                        minimum_order_size: shares,
                        observed_at_unix: observed_at.unix_timestamp(),
                        schema_version: 1,
                        parser_version: 1,
                        freshness_window_secs: 60,
                    },
                    settlement: VenueSettlementRecord {
                        schema_version: 1,
                        condition_id,
                        status: pe_resolver_card::VenueResolutionStatus::Unresolved,
                        raw_evidence_hash: "settlement".to_owned(),
                        source_timestamp_unix: None,
                        observed_at_unix: observed_at.unix_timestamp(),
                        parser_version: 1,
                        freshness_window_secs: 60,
                    },
                    fee_schedule: CompactFeeSchedule::Zero,
                    scheduled_end_unix: None,
                    receipts: AdmissionReceipts {
                        gamma: receipt,
                        clob_long: receipt,
                        clob_compact: receipt,
                    },
                },
                ladder: LadderPlanAudit {
                    used_asks: vec![LadderAskAudit { price, shares }],
                    best_ask: price,
                    limit_price: price,
                    minimum_shares: shares,
                    principal,
                },
                book_receipt: receipt,
                observation: None,
                sizing: SizingAudit {
                    mode: SizingModeAudit::Contract { contracts: 1 },
                    budget: CollateralAmount::from_whole(10).unwrap(),
                    principal,
                    minimum_shares: shares,
                    expected_shares: shares,
                    expected_vwap: price,
                    all_in_price: price,
                    slippage_rate: rust_decimal::Decimal::ZERO,
                },
                fee: FeeAudit {
                    schedule: CompactFeeSchedule::Zero,
                    expected_fee: CollateralAmount::ZERO,
                    reserve: CollateralAmount::ZERO,
                },
                risk: RiskAudit {
                    financial_prefix: receipt,
                    snapshot: RiskSnapshot {
                        leader_exposure_bps: BasisPoints::ZERO,
                        market_exposure_bps: BasisPoints::ZERO,
                        family_exposure_bps: BasisPoints::ZERO,
                        total_copy_exposure_bps: BasisPoints::ZERO,
                        intraday_pnl_bps: BasisPoints::ZERO,
                        rolling_7d_pnl_bps: BasisPoints::ZERO,
                        absolute_pnl_bps: BasisPoints::ZERO,
                        copy_latency_kill_switch_active: false,
                        proposed_trade_bps: BasisPoints::ZERO,
                        per_trade_cap_bps: 100,
                        drawdown_policy: pe_risk_engine::DrawdownPolicy::Stops,
                        concentration_caps: None,
                    },
                    decision: RiskDecisionAudit::Approved,
                    price_receipts: Vec::new(),
                    evaluated_at_unix_ms: 0,
                },
                balance: BalanceAudit {
                    cash_before: CollateralAmount::from_whole(10).unwrap(),
                    worst_case_debit: principal,
                    price_impact_cap_bps: 100,
                    chase_ceiling: price,
                    band_floor: Price::ZERO,
                    band_ceiling_exclusive: Price::ONE,
                },
                applied_configuration_hash: identity.config_hash.clone(),
            },
            account_state,
            prepared,
        })
    }

    fn account_binding_for(
        account_id: &AccountId,
        credential: &CredentialBindingIdentity,
    ) -> LiveAccountBindingAudit {
        let custody_wallet =
            WalletAddress::from_hex("0x1111111111111111111111111111111111111111").unwrap();
        LiveAccountBindingAudit::new(
            account_id.clone(),
            credential.clone(),
            custody_wallet,
            blake3::hash(account_id.as_str().as_bytes())
                .to_hex()
                .to_string(),
        )
    }

    fn authenticated_account_state(
        account_id: &AccountId,
        credential: &CredentialBindingIdentity,
        observed_at: OffsetDateTime,
    ) -> LiveAccountStateAudit {
        let binding = account_binding_for(account_id, credential);
        let spender = pe_venue_polymarket::CanaryV2Client::standard_spender().unwrap();
        let collateral = CollateralAmount::from_whole(10).unwrap();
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
                    "balance": collateral.atomic().to_string(),
                    "allowances": { spender.clone(): collateral.atomic().to_string() },
                }))
                .unwrap(),
            ),
        ];
        let request_descriptor_hashes = evidence
            .iter()
            .map(|attempt| {
                request_descriptor_hash(&binding.request_descriptor_for_attempt(attempt)).unwrap()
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
            evidence_hashes: http_attempt_hashes(&evidence).unwrap(),
            evidence,
            request_descriptor_hashes,
        }
    }

    fn current_prepared(account_id: &AccountId, dispatch: &str) -> Box<LiveOrderPreparedAudit> {
        let mut prepared = prepared_with_empty_account_evidence(dispatch);
        prepared.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for(dispatch, account_id);
        prepared.account_state = authenticated_account_state(
            account_id,
            &prepared.frozen_binding,
            prepared.account_state.observed_at,
        );
        prepared
    }

    fn baseline_for(
        account_id: &AccountId,
        prepared: &LiveOrderPreparedAudit,
    ) -> LiveJournalPayload {
        let binding = account_binding_for(account_id, &prepared.frozen_binding);
        LiveJournalPayload::AccountPortfolioMarked(Box::new(AccountPortfolioMarkedAudit {
            kind: MarkKind::Baseline,
            cutoff_unix: prepared.account_state.observed_at.unix_timestamp(),
            account_binding: binding.clone(),
            account_state: prepared.account_state.clone(),
            venue_positions: Vec::new(),
            venue_position_evidence: LivePositionEvidenceAudit {
                requested_wallet: binding.custody_wallet,
                pages: Vec::new(),
            },
            marked_positions: Vec::new(),
            prices: Vec::new(),
            equity: prepared.account_state.collateral_balance,
        }))
    }

    fn approved_admission_for(prepared: &LiveOrderPreparedAudit) -> LiveJournalPayload {
        LiveJournalPayload::AdmissionEvaluated(Box::new(LiveAdmissionEvaluationAudit {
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
            verdict: LiveAdmissionVerdict::Approved,
        }))
    }

    fn append_admitted_prepared(
        journal: &LiveJournal,
        account_id: &AccountId,
        prepared: &LiveOrderPreparedAudit,
        at: OffsetDateTime,
    ) -> u64 {
        journal
            .append(account_id.clone(), at, baseline_for(account_id, prepared))
            .unwrap();
        journal
            .append(account_id.clone(), at, approved_admission_for(prepared))
            .unwrap();
        journal
            .append(
                account_id.clone(),
                at,
                LiveJournalPayload::OrderPrepared(Arc::new(prepared.clone())),
            )
            .unwrap()
            .seq
    }

    #[test]
    fn recovery_inventory_is_cross_account_and_terminal_reconciliation_strict() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let open_account = AccountId::new("open").unwrap();
        let killed_account = AccountId::new("killed").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let open = current_prepared(&open_account, "open");
        let killed = current_prepared(&killed_account, "killed");

        let open_prepared = append_admitted_prepared(&journal, &open_account, &open, at);
        append_admitted_prepared(&journal, &killed_account, &killed, at);
        journal
            .append(
                killed_account,
                at,
                LiveJournalPayload::OrderReconciled(Arc::new(LiveOrderReconciliationAudit {
                    identity: killed.identity.clone(),
                    order_hash: killed.prepared.order_hash.clone(),
                    source: LiveReconciliationSource::OrderHashLookupAndCancel,
                    outcome: LiveJournalOrderOutcome::Killed {
                        venue_order_id: Some("venue-killed".to_owned()),
                    },
                    evidence: Vec::new(),
                    evidence_hashes: Vec::new(),
                })),
            )
            .unwrap();
        journal
            .append(
                open_account.clone(),
                at,
                LiveJournalPayload::OrderReconciled(Arc::new(LiveOrderReconciliationAudit {
                    identity: open.identity.clone(),
                    order_hash: open.prepared.order_hash.clone(),
                    source: LiveReconciliationSource::PostResponse,
                    outcome: LiveJournalOrderOutcome::Matched {
                        venue_order_id: "venue-open".to_owned(),
                        transaction_hashes: vec![format!("0x{}", "2".repeat(64))],
                        executed: None,
                    },
                    evidence: Vec::new(),
                    evidence_hashes: Vec::new(),
                })),
            )
            .unwrap();
        drop(journal);

        let recovery = recovery_inventory(&path, None).unwrap();
        assert_eq!(recovery.account_ids.len(), 2);
        assert_eq!(recovery.open_orders.len(), 1);
        assert_eq!(
            recovery.open_orders[0].inventory,
            OpenOrderInventoryEntry {
                identity: open.identity.clone(),
                account_id: open_account,
                prepared_journal_seq: open_prepared,
            }
        );
        assert_eq!(
            recovery.open_orders[0].prepared.as_deref(),
            Some(open.as_ref())
        );
        assert_eq!(
            recovery.open_orders[0].transaction_hashes,
            vec![format!("0x{}", "2".repeat(64))]
        );
    }

    /// PASS: recovery rejects an Approved account state with no raw attempts, matching strict
    /// reduction's fail-closed account-evidence requirement.
    #[test]
    fn recovery_rejects_empty_approved_account_evidence_like_strict_reduction() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("empty-evidence").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let mut prepared = prepared_with_empty_account_evidence("empty-evidence");
        prepared.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for("empty-evidence", &account_id);

        append_admitted_prepared(&journal, &account_id, &prepared, at);
        drop(journal);

        assert!(matches!(
            recovery_inventory(&path, None),
            Err(LiveJournalError::RequestBinding)
        ));
    }

    /// PASS: recovery derives an account-read result from retained bytes and rejects successful
    /// status-200 account responses relabeled as an authentication failure.
    #[test]
    fn recovery_rejects_producer_selected_account_failure_label() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("relabeled-failure").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "relabeled-failure");
        let mut admission_payload = approved_admission_for(&prepared);
        assert!(matches!(
            admission_payload,
            LiveJournalPayload::AdmissionEvaluated(_)
        ));
        let LiveJournalPayload::AdmissionEvaluated(admission) = &mut admission_payload else {
            return;
        };
        let account_state = admission.account_state.take().unwrap();
        admission.account_read_failure_evidence = account_state.evidence;
        admission.account_read_failure_request_descriptor_hashes =
            account_state.request_descriptor_hashes;
        admission.account_read_failure_evidence_hashes = account_state.evidence_hashes;
        admission.verdict = LiveAdmissionVerdict::Refused(
            LiveAdmissionRefusal::AccountStateUnavailable(LiveAccountReadFailure::Authentication),
        );

        journal
            .append(account_id.clone(), at, baseline_for(&account_id, &prepared))
            .unwrap();
        journal.append(account_id, at, admission_payload).unwrap();
        drop(journal);

        assert!(matches!(
            recovery_inventory(&path, None),
            Err(LiveJournalError::OrderFactConflict)
        ));
    }

    /// PASS: recovery tolerates only a complete exact retry of Killed/Rejected and rejects every
    /// changed reconciliation after that terminal fact.
    #[test]
    fn recovery_terminal_reconciliation_retries_are_complete_fact_exact() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("account").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "terminal-retry");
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
        append_admitted_prepared(&journal, &account_id, &prepared, at);
        for audit in [terminal.clone(), terminal.clone()] {
            journal
                .append(
                    account_id.clone(),
                    at,
                    LiveJournalPayload::OrderReconciled(Arc::new(audit)),
                )
                .unwrap();
        }
        assert!(
            recovery_inventory(&path, None)
                .unwrap()
                .open_orders
                .is_empty()
        );

        let mut changed = terminal;
        changed.source = LiveReconciliationSource::PostResponse;
        changed.outcome = LiveJournalOrderOutcome::Matched {
            venue_order_id: "venue-order".to_owned(),
            transaction_hashes: vec![format!("0x{}", "2".repeat(64))],
            executed: None,
        };
        journal
            .append(
                account_id,
                at,
                LiveJournalPayload::OrderReconciled(Arc::new(changed)),
            )
            .unwrap();
        drop(journal);
        assert!(matches!(
            recovery_inventory(&path, None),
            Err(LiveJournalError::OrderFactConflict)
        ));
    }

    /// PASS: current recovery inventory consumes the same replay-approved admission before a
    /// Prepared order; omission and an underfunded retained state labelled Approved are refused.
    #[test]
    fn recovery_requires_replayed_approved_admission_before_prepared() {
        let account_id = AccountId::new("account").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "admission");

        let missing_dir = tempdir().unwrap();
        let missing_path = missing_dir.path().join("live.log");
        let missing = LiveJournal::open(&missing_path).unwrap();
        missing
            .append(account_id.clone(), at, baseline_for(&account_id, &prepared))
            .unwrap();
        missing
            .append(
                account_id.clone(),
                at,
                LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            )
            .unwrap();
        drop(missing);
        assert!(matches!(
            recovery_inventory(&missing_path, None),
            Err(LiveJournalError::OrderFactConflict)
        ));

        let underfunded_dir = tempdir().unwrap();
        let underfunded_path = underfunded_dir.path().join("live.log");
        let underfunded_journal = LiveJournal::open(&underfunded_path).unwrap();
        let mut underfunded = prepared;
        underfunded.account_state.collateral_balance = CollateralAmount::from_atomic(1);
        underfunded.account_state.allowance = CollateralAmount::from_atomic(1);
        underfunded.account_state.reconciled_free_collateral = CollateralAmount::from_atomic(1);
        underfunded_journal
            .append(
                account_id.clone(),
                at,
                baseline_for(&account_id, &underfunded),
            )
            .unwrap();
        underfunded_journal
            .append(account_id.clone(), at, approved_admission_for(&underfunded))
            .unwrap();
        underfunded_journal
            .append(
                account_id,
                at,
                LiveJournalPayload::OrderPrepared(underfunded.into()),
            )
            .unwrap();
        drop(underfunded_journal);
        assert!(matches!(
            recovery_inventory(&underfunded_path, None),
            Err(LiveJournalError::OrderFactConflict)
        ));
    }

    /// PASS: a synchronized Approved admission without a preparation outcome is returned as
    /// recovery work, and its typed failure consumes that work without creating an open order.
    #[test]
    fn unmatched_approved_admission_is_recovery_work_until_terminalized() {
        for seam in [
            "after-admission-append",
            "during-venue-preparation",
            "before-prepared-append",
        ] {
            let dir = tempdir().unwrap();
            let path = dir.path().join(format!("{seam}.log"));
            let journal = LiveJournal::open(&path).unwrap();
            let account_id = AccountId::new("approved-recovery").unwrap();
            let at = datetime!(2026-08-11 12:00 UTC);
            let prepared = current_prepared(&account_id, "approved-recovery");
            journal
                .append(account_id.clone(), at, baseline_for(&account_id, &prepared))
                .unwrap();
            let admission_receipt = journal
                .append(account_id.clone(), at, approved_admission_for(&prepared))
                .unwrap();

            let recovery = recovery_inventory(&path, None).unwrap();
            assert!(recovery.open_orders.is_empty(), "{seam}");
            assert_eq!(recovery.approved_admissions.len(), 1, "{seam}");
            assert_eq!(
                recovery.approved_admissions[0].admission_journal_seq, admission_receipt.seq,
                "{seam}"
            );
            assert_eq!(
                recovery.approved_admissions[0].admission.identity, prepared.identity,
                "{seam}"
            );

            journal
                .append(
                    account_id,
                    at,
                    LiveJournalPayload::OrderPreparationFailed(Box::new(
                        LiveOrderPreparationFailedAudit {
                            identity: prepared.identity.clone(),
                            failure: LiveOrderPreparationFailure::RecoveryAdmissionExpired,
                            control: None,
                        },
                    )),
                )
                .unwrap();
            let recovered = recovery_inventory(&path, None).unwrap();
            assert!(recovered.approved_admissions.is_empty(), "{seam}");
            assert!(recovered.open_orders.is_empty(), "{seam}");
            assert_eq!(recovered.terminal_admissions.len(), 1, "{seam}");
            assert!(matches!(
                recovered.terminal_admissions[0].outcome,
                TerminalAdmissionRecoveryOutcome::PreparationFailed(ref audit)
                    if audit.failure == LiveOrderPreparationFailure::RecoveryAdmissionExpired
            ));
        }
    }

    #[test]
    fn scope_dropped_preparation_failure_round_trips_and_terminalizes_approved_recovery() {
        let failure = LiveOrderPreparationFailure::PrePostScopeDropped;
        assert_eq!(
            serde_json::to_string(&failure).unwrap(),
            "\"pre_post_scope_dropped\""
        );
        assert_eq!(
            serde_json::from_str::<LiveOrderPreparationFailure>("\"pre_post_scope_dropped\"")
                .unwrap(),
            failure
        );
        for has_control in [false, true] {
            assert_eq!(
                failure.terminal_reason(has_control),
                "scope_dropped_before_post"
            );
        }
        let dir = tempdir().unwrap();
        let path = dir.path().join("scope-dropped.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("scope-dropped").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "scope-dropped");
        journal
            .append(account_id.clone(), at, baseline_for(&account_id, &prepared))
            .unwrap();
        journal
            .append(account_id.clone(), at, approved_admission_for(&prepared))
            .unwrap();
        let audit = LiveOrderPreparationFailedAudit {
            identity: prepared.identity.clone(),
            failure,
            control: None,
        };
        assert_eq!(
            serde_json::from_slice::<LiveOrderPreparationFailedAudit>(
                &serde_json::to_vec(&audit).unwrap()
            )
            .unwrap(),
            audit,
        );
        journal
            .append(
                account_id,
                at,
                LiveJournalPayload::OrderPreparationFailed(Box::new(audit.clone())),
            )
            .unwrap();
        drop(journal);
        let recovered = recovery_inventory(&path, None).unwrap();
        assert!(recovered.approved_admissions.is_empty());
        assert!(recovered.open_orders.is_empty());
        assert_eq!(recovered.terminal_admissions.len(), 1);
        assert!(matches!(
            &recovered.terminal_admissions[0].outcome,
            TerminalAdmissionRecoveryOutcome::PreparationFailed(stored) if stored.as_ref() == &audit
        ));
    }

    /// PASS: a verified financial-era prefix excludes every earlier Approved admission, while a
    /// changed prefix identity is rejected instead of selecting an unverified suffix.
    #[test]
    fn recovery_inventory_enforces_and_slices_the_verified_era_prefix() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("era-recovery").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "era-recovery");
        journal
            .append(account_id.clone(), at, baseline_for(&account_id, &prepared))
            .unwrap();
        journal
            .append(account_id, at, approved_admission_for(&prepared))
            .unwrap();
        drop(journal);

        let prefix = LiveJournal::verified_tail(&path).unwrap();
        assert_eq!(
            recovery_inventory(&path, None)
                .unwrap()
                .approved_admissions
                .len(),
            1
        );
        let sliced = recovery_inventory(&path, Some(&prefix)).unwrap();
        assert!(sliced.account_ids.is_empty());
        assert!(sliced.approved_admissions.is_empty());
        assert!(sliced.open_orders.is_empty());

        let mut changed = prefix;
        changed.last_hash = blake3::hash(b"changed-era-prefix");
        assert!(matches!(
            recovery_inventory(&path, Some(&changed)),
            Err(LiveJournalError::EventLog(_))
        ));
    }

    /// PASS: structural recovery reports a producer-recorded Approved decision with a tampered
    /// risk snapshot as pending without evaluating it, while consuming recovery rejects it.
    /// FAIL: the hint evaluates the risk evidence or consuming recovery accepts the tamper.
    #[test]
    fn structural_recovery_does_not_verify_admission_evidence() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("risk-recheck").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "risk-recheck");
        let mut admission_payload = approved_admission_for(&prepared);
        let LiveJournalPayload::AdmissionEvaluated(admission) = &mut admission_payload else {
            return;
        };
        admission.economic.risk.snapshot.absolute_pnl_bps = pe_core_types::BasisPoints(-1_000);
        admission.economic.risk.decision = RiskDecisionAudit::Approved;
        journal
            .append(account_id.clone(), at, baseline_for(&account_id, &prepared))
            .unwrap();
        journal.append(account_id, at, admission_payload).unwrap();
        drop(journal);

        assert_eq!(
            structural_recovery_inventory(&path, None)
                .unwrap()
                .approved_admissions
                .len(),
            1
        );
        assert!(matches!(
            recovery_inventory(&path, None),
            Err(LiveJournalError::OrderFactConflict)
        ));
    }

    /// PASS: recovery invokes the service-tier deterministic admission verifier with the exact
    /// preceding journal prefix before returning an Approved admission as recovery work.
    #[test]
    fn recovery_consumes_admission_only_after_outer_reconstruction() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("risk-owner").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "risk-owner");
        journal
            .append(account_id.clone(), at, baseline_for(&account_id, &prepared))
            .unwrap();
        journal
            .append(account_id, at, approved_admission_for(&prepared))
            .unwrap();
        drop(journal);

        let mut calls = 0;
        assert!(matches!(
            recovery_inventory_with_admission_verifier(&path, None, |event, prefix| {
                calls += 1;
                assert!(matches!(
                    event.payload,
                    LiveJournalPayload::AdmissionEvaluated(_)
                ));
                assert_eq!(prefix.len(), 1);
                assert!(matches!(
                    prefix[0].payload,
                    LiveJournalPayload::AccountPortfolioMarked(_)
                ));
                Err(LiveJournalError::OrderFactConflict)
            }),
            Err(LiveJournalError::OrderFactConflict)
        ));
        assert_eq!(calls, 1);
    }

    /// PASS: within one recovery era the first Baseline permanently owns the complete account
    /// binding; a second Baseline cannot replace it even when both are individually well formed.
    #[test]
    fn recovery_rejects_a_second_same_era_baseline_binding() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("baseline-owner").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "baseline-owner");
        let baseline = baseline_for(&account_id, &prepared);
        journal
            .append(account_id.clone(), at, baseline.clone())
            .unwrap();
        journal.append(account_id, at, baseline).unwrap();
        drop(journal);

        assert!(matches!(
            recovery_inventory(&path, None),
            Err(LiveJournalError::RequestBinding)
        ));
    }

    /// PASS: recovery ignores every order/admission fact before the account's first Baseline.
    /// FAIL: any pre-Baseline fact yields recovery work, or a later Baseline is accepted.
    #[test]
    fn recovery_slices_all_pre_baseline_account_facts() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("baseline-slice").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "pre-baseline");
        journal
            .append(account_id.clone(), at, approved_admission_for(&prepared))
            .unwrap();
        journal
            .append(
                account_id.clone(),
                at,
                LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            )
            .unwrap();
        journal
            .append(
                account_id.clone(),
                at,
                LiveJournalPayload::OrderPosted(Box::new(LiveOrderPostAudit {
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
                })),
            )
            .unwrap();
        journal
            .append(
                account_id.clone(),
                at,
                LiveJournalPayload::OrderReconciled(Arc::new(LiveOrderReconciliationAudit {
                    identity: prepared.identity.clone(),
                    order_hash: prepared.prepared.order_hash.clone(),
                    source: LiveReconciliationSource::PostResponse,
                    outcome: LiveJournalOrderOutcome::Rejected {
                        venue_order_id: None,
                        kind: LiveOrderRejectKind::VenueRejected,
                    },
                    evidence: Vec::new(),
                    evidence_hashes: Vec::new(),
                })),
            )
            .unwrap();
        journal
            .append(account_id.clone(), at, baseline_for(&account_id, &prepared))
            .unwrap();
        drop(journal);

        let recovery = recovery_inventory(&path, None).unwrap();
        assert_eq!(recovery.account_ids, vec![account_id]);
        assert!(recovery.approved_admissions.is_empty());
        assert!(recovery.open_orders.is_empty());
        assert!(recovery.terminal_admissions.is_empty());
    }

    /// PASS: dispatch identity, not caller-provided idempotency text, deduplicates admissions.
    /// FAIL: a second Approved admission for the same account/dispatch is accepted under a
    /// different key.
    #[test]
    fn recovery_rejects_two_admissions_for_one_dispatch_with_different_keys() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("duplicate-dispatch").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "same-dispatch");
        journal
            .append(account_id.clone(), at, baseline_for(&account_id, &prepared))
            .unwrap();
        let first = approved_admission_for(&prepared);
        let mut second = first.clone();
        let LiveJournalPayload::AdmissionEvaluated(admission) = &mut second else {
            return;
        };
        admission.identity.idempotency_key = "different-nonempty-key".to_owned();
        journal.append(account_id.clone(), at, first).unwrap();
        assert_eq!(
            recovery_inventory(&path, None)
                .unwrap()
                .approved_admissions
                .len(),
            1
        );
        journal.append(account_id, at, second).unwrap();
        drop(journal);

        assert!(matches!(
            structural_recovery_inventory(&path, None),
            Err(LiveJournalError::OrderFactConflict)
        ));
        assert!(matches!(
            recovery_inventory(&path, None),
            Err(LiveJournalError::OrderFactConflict)
        ));
    }

    #[test]
    fn recovery_inventory_rejects_a_fact_for_another_prepared_identity() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account_id = AccountId::new("account").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let prepared = current_prepared(&account_id, "prepared");
        let wrong = current_prepared(&account_id, "wrong");
        journal
            .append(account_id.clone(), at, baseline_for(&account_id, &prepared))
            .unwrap();
        journal
            .append(
                account_id.clone(),
                at,
                LiveJournalPayload::OrderPrepared(prepared.into()),
            )
            .unwrap();
        journal
            .append(
                account_id,
                at,
                LiveJournalPayload::OrderPosted(Box::new(LiveOrderPostAudit {
                    identity: wrong.identity.clone(),
                    order_hash: wrong.prepared.order_hash.clone(),
                    evidence: RawHttpAttempt::TransportFailure(
                        pe_core_types::RawTransportFailure {
                            source_id: "polymarket-clob-v2".to_owned(),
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
                    evidence_hash: "evidence".to_owned(),
                })),
            )
            .unwrap();
        drop(journal);

        assert!(matches!(
            recovery_inventory(&path, None),
            Err(LiveJournalError::OrderFactConflict)
        ));
    }

    #[test]
    fn account_filter_preserves_exact_global_events() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let first = AccountId::new("first").unwrap();
        let second = AccountId::new("second").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let event0 = journal
            .append(
                first.clone(),
                at,
                LiveJournalPayload::OrderPreparationFailed(Box::new(
                    LiveOrderPreparationFailedAudit {
                        identity: identity("d0"),
                        failure: LiveOrderPreparationFailure::Venue,
                        control: None,
                    },
                )),
            )
            .unwrap();
        journal
            .append(
                second.clone(),
                at,
                LiveJournalPayload::OrderPreparationFailed(Box::new(
                    LiveOrderPreparationFailedAudit {
                        identity: identity("d1"),
                        failure: LiveOrderPreparationFailure::Venue,
                        control: None,
                    },
                )),
            )
            .unwrap();
        let event2 = journal
            .append(
                first.clone(),
                at,
                LiveJournalPayload::OrderPreparationFailed(Box::new(
                    LiveOrderPreparationFailedAudit {
                        identity: identity("d2"),
                        failure: LiveOrderPreparationFailure::PreparedAuditMismatch,
                        control: None,
                    },
                )),
            )
            .unwrap();
        journal
            .append(
                second,
                at,
                LiveJournalPayload::OrderPreparationFailed(Box::new(
                    LiveOrderPreparationFailedAudit {
                        identity: identity("d3"),
                        failure: LiveOrderPreparationFailure::Venue,
                        control: None,
                    },
                )),
            )
            .unwrap();
        drop(journal);

        assert_eq!(
            replay_account(&path, &first).unwrap(),
            vec![event0.clone(), event2.clone()]
        );
        let (_, account_tail_envelope) = Reader::replay(&path).unwrap().nth(2).unwrap().unwrap();
        let (_, scanned_prefix_envelope) = Reader::replay(&path).unwrap().nth(3).unwrap().unwrap();
        let (events, tail) = replay_account_with_tail(&path, &first).unwrap();
        assert_eq!(events, vec![event0, event2]);
        assert_eq!(tail.last_sequence, Some(EventSeq(2)));
        assert_eq!(tail.last_hash, account_tail_envelope.this_hash);
        assert_eq!(tail.scanned_prefix_last_sequence, Some(EventSeq(3)));
        assert_eq!(
            tail.scanned_prefix_last_hash,
            scanned_prefix_envelope.this_hash
        );
        verify_account_tail_checkpoint(&path, &first, tail).unwrap();
        assert_eq!(
            LiveJournal::verified_tail(&path).unwrap().last_sequence,
            Some(EventSeq(3))
        );
    }

    #[test]
    fn schema_one_changed_payload_replays_as_explicit_legacy_audit() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("legacy-live.log");
        let account_id = AccountId::new("legacy").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let legacy = legacy_v1::LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 0,
            timestamp: at,
            payload: legacy_v1::LiveJournalPayload::AdmissionEvaluated(Box::new(
                legacy_v1::LiveAdmissionEvaluationAudit {
                    identity: identity("legacy-dispatch"),
                    frozen_binding: CredentialBindingIdentity {
                        version: 1,
                        key_id: "key".to_owned(),
                    },
                    current_binding: CredentialBindingIdentity {
                        version: 1,
                        key_id: "key".to_owned(),
                    },
                    requested_mode: LiveControlMode::LiveTiny,
                    effective_mode: LiveControlMode::LiveTiny,
                    artifact: legacy_v1::LiveAdmissionArtifactAudit {
                        market: legacy_v1::LiveMarketEvidenceAudit {
                            condition_id: PolymarketConditionId("condition".to_owned()),
                            ordered_outcome_token_ids: [
                                PolymarketTokenId("yes".to_owned()),
                                PolymarketTokenId("no".to_owned()),
                            ],
                            neg_risk: false,
                            minimum_tick_size: Price::new(rust_decimal::Decimal::new(1, 2))
                                .unwrap(),
                            minimum_order_size: ShareAmount::from_whole(1).unwrap(),
                            fee_evidence: legacy_v1::LiveFeeEvidenceAudit {
                                gamma_fees_enabled: None,
                                gamma_fee_schedule: None,
                                gamma_maker_base_fee_bps: None,
                                gamma_taker_base_fee_bps: None,
                                clob_maker_base_fee_bps: None,
                                clob_taker_base_fee_bps: None,
                            },
                            raw_gamma_market_hash: "gamma".to_owned(),
                            raw_clob_market_hash: "clob".to_owned(),
                            observed_at_unix: at.unix_timestamp(),
                            schema_version: 1,
                            parser_version: 1,
                            freshness_window_secs: 60,
                        },
                        settlement: VenueSettlementRecord {
                            schema_version: 1,
                            condition_id: PolymarketConditionId("condition".to_owned()),
                            status: pe_resolver_card::VenueResolutionStatus::Unresolved,
                            raw_evidence_hash: "settlement".to_owned(),
                            source_timestamp_unix: Some(at.unix_timestamp()),
                            observed_at_unix: at.unix_timestamp(),
                            parser_version: 1,
                            freshness_window_secs: 60,
                        },
                        artifact_bundle_hash: "bundle".to_owned(),
                    },
                    ladder: legacy_v1::LadderPlanAudit {
                        used_asks: vec![LadderAskAudit {
                            price: Price::new(rust_decimal::Decimal::new(5, 1)).unwrap(),
                            shares: ShareAmount::from_whole(1).unwrap(),
                        }],
                        best_ask: Price::new(rust_decimal::Decimal::new(5, 1)).unwrap(),
                        limit_price: Price::new(rust_decimal::Decimal::new(5, 1)).unwrap(),
                        shares: ShareAmount::from_whole(1).unwrap(),
                        estimated_ladder_spend: CollateralAmount::from_decimal_exact(
                            rust_decimal::Decimal::new(5, 1),
                        )
                        .unwrap(),
                        worst_case_debit: CollateralAmount::from_decimal_exact(
                            rust_decimal::Decimal::new(5, 1),
                        )
                        .unwrap(),
                        plan_hash: "plan".to_owned(),
                    },
                    account_state: None,
                    account_read_failure_evidence: Vec::new(),
                    account_read_failure_evidence_hashes: Vec::new(),
                    verdict: LiveAdmissionVerdict::Approved,
                },
            )),
        };
        let mut writer = Writer::open(&path).unwrap();
        writer
            .append_synced(EnvelopeIn {
                source_id: SourceId(LIVE_JOURNAL_SOURCE.to_owned()),
                schema_version: 1,
                parser_version: LIVE_JOURNAL_PARSER_VERSION,
                observed_at: SourceTimestamp(at),
                received_at: ReceivedAt(at),
                content_type: ContentType::Json,
                payload: serde_json::to_vec(&legacy).unwrap(),
            })
            .unwrap();
        let (admission, ladder) = match &legacy.payload {
            legacy_v1::LiveJournalPayload::AdmissionEvaluated(audit) => {
                (audit.artifact.clone(), audit.ladder.clone())
            }
            _ => unreachable!(),
        };
        let amount =
            CollateralAmount::from_decimal_exact(rust_decimal::Decimal::new(5, 1)).unwrap();
        let shares = ShareAmount::from_whole(1).unwrap();
        let price = Price::new(rust_decimal::Decimal::new(5, 1)).unwrap();
        let prepared = legacy_v1::LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 1,
            timestamp: at,
            payload: legacy_v1::LiveJournalPayload::OrderPrepared(Box::new(
                legacy_v1::LiveOrderPreparedAudit {
                    identity: identity("legacy-prepared"),
                    frozen_binding: CredentialBindingIdentity {
                        version: 1,
                        key_id: "key".to_owned(),
                    },
                    admission,
                    account_state: legacy_v1::LiveAccountStateAudit {
                        observed_at: at,
                        closed_only: false,
                        geoblocked: false,
                        selected_spender: "spender".to_owned(),
                        collateral_balance: CollateralAmount::from_whole(10).unwrap(),
                        allowance: CollateralAmount::from_whole(10).unwrap(),
                        reconciled_free_collateral: CollateralAmount::from_whole(10).unwrap(),
                        schema_version: 1,
                        parser_version: 1,
                        evidence: Vec::new(),
                        evidence_hashes: Vec::new(),
                    },
                    ladder,
                    prepared: PreparedPolymarketBuy {
                        condition_id: PolymarketConditionId("condition".to_owned()),
                        outcome_id: pe_core_types::OutcomeId(0),
                        token_id: PolymarketTokenId("yes".to_owned()),
                        maker: "maker".to_owned(),
                        signer: "signer".to_owned(),
                        funder: "funder".to_owned(),
                        verifying_contract: "exchange".to_owned(),
                        spender: "exchange".to_owned(),
                        exchange_domain_version: 2,
                        neg_risk: false,
                        side: "BUY".to_owned(),
                        salt: "1".to_owned(),
                        timestamp_ms: 1,
                        expiration: "0".to_owned(),
                        maker_collateral: amount,
                        taker_shares: shares,
                        limit_price: price,
                        minimum_tick_size: Price::new(rust_decimal::Decimal::new(1, 2)).unwrap(),
                        signature_type: 1,
                        order_type: "FOK".to_owned(),
                        post_only: false,
                        defer_exec: false,
                        metadata: "metadata".to_owned(),
                        builder: "0".to_owned(),
                        order_hash: "order".to_owned(),
                        post_body_hash: "body".to_owned(),
                        sdk_version: "fixture".to_owned(),
                        sdk_archive_sha256: "fixture".to_owned(),
                        metadata_hashes: Vec::new(),
                        worst_case_debit: amount,
                    },
                    prepared_audit_hash: "legacy-prepared-audit".to_owned(),
                },
            )),
        };
        writer
            .append_synced(EnvelopeIn {
                source_id: SourceId(LIVE_JOURNAL_SOURCE.to_owned()),
                schema_version: 1,
                parser_version: LIVE_JOURNAL_PARSER_VERSION,
                observed_at: SourceTimestamp(at),
                received_at: ReceivedAt(at),
                content_type: ContentType::Json,
                payload: serde_json::to_vec(&prepared).unwrap(),
            })
            .unwrap();
        let reconciliation = legacy_v1::LiveJournalEvent {
            account_id: account_id.clone(),
            seq: 2,
            timestamp: at,
            payload: legacy_v1::LiveJournalPayload::OrderReconciled(Box::new(
                LiveOrderReconciliationAudit {
                    identity: identity("legacy-prepared"),
                    order_hash: "order".to_owned(),
                    source: LiveReconciliationSource::OrderHashLookupAndCancel,
                    outcome: LiveJournalOrderOutcome::Matched {
                        venue_order_id: "venue-order".to_owned(),
                        transaction_hashes: vec![format!("0x{}", "11".repeat(32))],
                        executed: None,
                    },
                    evidence: Vec::new(),
                    evidence_hashes: Vec::new(),
                },
            )),
        };
        let redemption_identity = RedemptionAttemptIdentity {
            account_id: account_id.clone(),
            condition_id: PolymarketConditionId("condition".to_owned()),
            adapter: "adapter".to_owned(),
            custody_wallet: "custody".to_owned(),
        };
        let legacy_redemption = [
            legacy_v1::LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 3,
                timestamp: at,
                payload: legacy_v1::LiveJournalPayload::RedemptionRequested(Box::new(
                    RedemptionRequestedAudit {
                        identity: redemption_identity.clone(),
                        attempt_count: 1,
                        redeemable_balance: amount,
                        request: RedemptionRequestAudit {
                            call_to: "adapter".to_owned(),
                            calldata: vec![1],
                            condition_id: PolymarketConditionId("condition".to_owned()),
                            neg_risk: false,
                            custody: RedemptionCustodyAudit::DepositWallet,
                            signer_address: "signer".to_owned(),
                            custody_wallet: "custody".to_owned(),
                            deadline_unix: Some(1),
                            metadata_hash: "metadata".to_owned(),
                            request_hash: "request".to_owned(),
                            schema_version: 1,
                            parser_version: 1,
                            adapter_version: "adapter-v1".to_owned(),
                        },
                    },
                )),
            },
            legacy_v1::LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 4,
                timestamp: at,
                payload: legacy_v1::LiveJournalPayload::RedemptionTransactionIdentified(Box::new(
                    RedemptionTransactionAudit {
                        identity: redemption_identity.clone(),
                        attempt_count: 1,
                        transaction_id: "transaction".to_owned(),
                        submit_body_hash: "body".to_owned(),
                        evidence: Vec::new(),
                        evidence_hashes: Vec::new(),
                    },
                )),
            },
            legacy_v1::LiveJournalEvent {
                account_id: account_id.clone(),
                seq: 5,
                timestamp: at,
                payload: legacy_v1::LiveJournalPayload::RedemptionReceiptTransition(Box::new(
                    RedemptionReceiptAudit {
                        identity: redemption_identity,
                        attempt_count: 1,
                        transaction_id: "transaction".to_owned(),
                        transaction_hash: Some(format!("0x{}", "22".repeat(32))),
                        status: RedemptionReceiptStatusAudit::Confirmed,
                        evidence: Vec::new(),
                        evidence_hashes: Vec::new(),
                    },
                )),
            },
        ];
        for event in std::iter::once(reconciliation).chain(legacy_redemption) {
            writer
                .append_synced(EnvelopeIn {
                    source_id: SourceId(LIVE_JOURNAL_SOURCE.to_owned()),
                    schema_version: 1,
                    parser_version: LIVE_JOURNAL_PARSER_VERSION,
                    observed_at: SourceTimestamp(at),
                    received_at: ReceivedAt(at),
                    content_type: ContentType::Json,
                    payload: serde_json::to_vec(&event).unwrap(),
                })
                .unwrap();
        }
        drop(writer);

        let replayed = replay_account(&path, &account_id).unwrap();
        assert_eq!(replayed.len(), 6);
        assert!(
            replayed[..2]
                .iter()
                .all(|event| matches!(event.payload, LiveJournalPayload::LegacyV1(_)))
        );
        assert!(matches!(
            &replayed[2].payload,
            LiveJournalPayload::OrderReconciled(audit)
                if matches!(audit.outcome, LiveJournalOrderOutcome::Matched { .. })
        ));
        assert!(matches!(
            replayed[3].payload,
            LiveJournalPayload::RedemptionRequested(_)
        ));
        assert!(matches!(
            replayed[4].payload,
            LiveJournalPayload::RedemptionTransactionIdentified(_)
        ));
        assert!(matches!(
            replayed[5].payload,
            LiveJournalPayload::RedemptionReceiptTransition(_)
        ));
        let recovery = recovery_inventory(&path, None).unwrap();
        assert!(recovery.open_orders.is_empty());
        assert!(recovery.approved_admissions.is_empty());
    }

    #[test]
    fn ladder_audit_derives_exact_totals_and_vwap() {
        let first_price = Price::new(rust_decimal::Decimal::new(4, 1)).unwrap();
        let second_price = Price::new(rust_decimal::Decimal::new(6, 1)).unwrap();
        let audit = LadderPlanAudit {
            used_asks: vec![
                LadderAskAudit {
                    price: first_price,
                    shares: ShareAmount::from_whole(1).unwrap(),
                },
                LadderAskAudit {
                    price: second_price,
                    shares: ShareAmount::from_whole(1).unwrap(),
                },
            ],
            best_ask: first_price,
            limit_price: second_price,
            minimum_shares: ShareAmount::from_whole(2).unwrap(),
            principal: CollateralAmount::from_decimal_exact(rust_decimal::Decimal::new(12, 1))
                .unwrap(),
        };
        assert_eq!(
            audit.expected_shares().unwrap(),
            ShareAmount::from_whole(2).unwrap()
        );
        assert_eq!(
            audit.expected_spend().unwrap(),
            CollateralAmount::from_whole(1).unwrap()
        );
        assert_eq!(
            audit.expected_vwap(),
            Some(Price::new(rust_decimal::Decimal::new(5, 1)).unwrap())
        );
    }

    #[test]
    fn new_journal_is_exactly_mode_0600() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        drop(journal);
        assert_eq!(
            fs::metadata(path).unwrap().permissions().mode() & 0o777,
            0o600
        );
    }

    #[test]
    fn native_verified_tail_reports_exact_physical_binding() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live_journal.log");
        let journal = LiveJournal::open(&path).unwrap();
        journal
            .append(
                AccountId::new("first").unwrap(),
                datetime!(2026-08-11 12:00 UTC),
                LiveJournalPayload::OrderPreparationFailed(Box::new(
                    LiveOrderPreparationFailedAudit {
                        identity: identity("d0"),
                        failure: LiveOrderPreparationFailure::Venue,
                        control: None,
                    },
                )),
            )
            .unwrap();
        drop(journal);

        let binding = LiveJournal::verified_tail(&path).unwrap();
        assert_eq!(binding.path, fs::canonicalize(&path).unwrap());
        assert_eq!(binding.physical_tail, fs::metadata(&path).unwrap().len());
        assert_eq!(binding.last_sequence.map(|sequence| sequence.0), Some(0));
    }

    #[test]
    fn native_live_record_rejects_every_truncation_and_open_repairs_only_frame_tail() {
        let dir = tempdir().unwrap();
        let canonical = dir.path().join("canonical-live.log");
        let journal = LiveJournal::open(&canonical).unwrap();
        journal
            .append(
                AccountId::new("first").unwrap(),
                datetime!(2026-08-11 12:00 UTC),
                LiveJournalPayload::OrderPreparationFailed(Box::new(
                    LiveOrderPreparationFailedAudit {
                        identity: identity("d0"),
                        failure: LiveOrderPreparationFailure::Venue,
                        control: None,
                    },
                )),
            )
            .unwrap();
        drop(journal);
        let bytes = fs::read(&canonical).unwrap();

        for cut in 1..bytes.len() {
            let path = dir.path().join(format!("live-cut-{cut}.log"));
            fs::write(&path, &bytes[..cut]).unwrap();
            fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
            if cut < 5 {
                assert!(LiveJournal::verified_tail(&path).is_err());
                assert!(LiveJournal::open(&path).is_err());
            } else if cut == 5 {
                assert!(LiveJournal::verified_tail(&path).is_ok());
                drop(LiveJournal::open(&path).unwrap());
            } else {
                assert!(LiveJournal::verified_tail(&path).is_err());
                drop(LiveJournal::open(&path).unwrap());
                assert_eq!(fs::read(&path).unwrap(), b"EDGE\x01");
            }
        }
    }

    fn cached_control(at: OffsetDateTime) -> LiveControlObservation {
        LiveControlObservation {
            decided_at_unix: at.unix_timestamp(),
            last_successful_read_unix: Some(at.unix_timestamp()),
            stale_after_secs: 120,
            availability: LiveControlAvailability::Fresh,
            account_present: true,
            requested_mode: Some(LiveControlMode::LiveTiny),
            effective_mode: Some(LiveControlMode::LiveTiny),
            credential_version_available: true,
            bundle_version: Some(1),
        }
    }

    fn cached_pause(
        account_id: &AccountId,
        dispatch: &str,
        at: OffsetDateTime,
    ) -> LiveTargetControlAudit {
        let mut control = cached_control(at);
        control.availability = LiveControlAvailability::FailedRead;
        LiveTargetControlAudit {
            dispatch_id: dispatch.to_owned(),
            account_id: account_id.clone(),
            exec_rank: 0,
            control,
            outcome: LiveTargetControlOutcome::Pause,
        }
    }

    /// PASS: cached records and suffixes equal file replay, share allocations on repeated
    /// reads, and survive a verified reopen with identical ordering and values.
    /// FAIL: a read loses, reorders, changes or re-decodes a published record.
    #[test]
    fn live_journal_cached_records_match_file_replay_and_reopen() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account = AccountId::new("account").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let mut expected = Vec::new();
        for dispatch in ["first", "second", "third"] {
            expected.push(
                journal
                    .append(
                        account.clone(),
                        at,
                        LiveJournalPayload::PendingTargetControl(Box::new(cached_pause(
                            &account, dispatch, at,
                        ))),
                    )
                    .unwrap(),
            );
        }
        assert_eq!(replay_all(&path).unwrap(), expected);
        let records = journal.records_from(0).unwrap();
        assert_eq!(
            records.iter().map(AsRef::as_ref).collect::<Vec<_>>(),
            expected.iter().collect::<Vec<_>>()
        );
        for next in 0..=4 {
            let suffix = journal.records_from(next).unwrap();
            let start = usize::try_from(next).unwrap().min(records.len());
            assert_eq!(suffix, records[start..]);
            for (cached, original) in suffix.iter().zip(&records[start..]) {
                assert!(Arc::ptr_eq(cached, original));
            }
        }
        assert!(journal.records_from(u64::MAX).unwrap().is_empty());
        drop(journal);
        let reopened = LiveJournal::open(&path).unwrap();
        assert_eq!(reopened.records_from(0).unwrap(), records);
        for (first, again) in reopened
            .records_from(0)
            .unwrap()
            .iter()
            .zip(reopened.records_from(0).unwrap())
        {
            assert!(Arc::ptr_eq(first, &again));
        }
    }

    /// PASS: control indexes equal scoped file scans before and after reopen, preserving
    /// pending-control order and the latest approved pause.
    /// FAIL: a lookup crosses account/dispatch boundaries or accepts an incorrect sequence.
    #[test]
    fn live_journal_control_indexes_match_file_scans() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account = AccountId::new("account").unwrap();
        let other = AccountId::new("other").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let staged = journal
            .append(
                account.clone(),
                at,
                LiveJournalPayload::StagedDispatchControl(Box::new(
                    LiveStagedDispatchControlAudit {
                        dispatch_id: "dispatch".to_owned(),
                        targets: vec![LiveStagedTargetControlAudit {
                            account_id: account.clone(),
                            exec_rank: 0,
                            is_primary: true,
                            execution_order: 0,
                            control: cached_control(at),
                            observed_credential_key_id: "key".to_owned(),
                            frozen_binding: CredentialBindingIdentity {
                                version: 1,
                                key_id: "key".to_owned(),
                            },
                        }],
                    },
                )),
            )
            .unwrap();
        for (index, (owner, dispatch)) in [
            (&account, "dispatch"),
            (&other, "dispatch"),
            (&account, "other"),
            (&account, "dispatch"),
        ]
        .into_iter()
        .enumerate()
        {
            let stamp = at + time::Duration::seconds(i64::try_from(index).unwrap());
            let audit = cached_pause(owner, dispatch, stamp);
            journal
                .append(
                    owner.clone(),
                    stamp,
                    LiveJournalPayload::PendingTargetControl(Box::new(audit.clone())),
                )
                .unwrap();
            journal
                .append(
                    owner.clone(),
                    stamp,
                    LiveJournalPayload::ApprovedRecoveryControlPause(Box::new(audit)),
                )
                .unwrap();
        }
        let events = replay_all(&path).unwrap();
        let check = |journal: &LiveJournal| {
            assert_eq!(
                journal
                    .staged_dispatch_control(staged.seq, "dispatch")
                    .unwrap(),
                staged_dispatch_control_at(&path, staged.seq, "dispatch").unwrap()
            );
            assert_eq!(
                journal
                    .staged_dispatch_control(staged.seq, "wrong")
                    .unwrap(),
                None
            );
            assert_eq!(
                journal
                    .staged_dispatch_control(staged.seq + 1, "dispatch")
                    .unwrap(),
                None
            );
            assert_eq!(
                journal.staged_dispatch_control(999, "dispatch").unwrap(),
                None
            );
            for owner in [&account, &other] {
                for dispatch in ["dispatch", "other", "missing"] {
                    let pending = events
                        .iter()
                        .filter_map(|event| match &event.payload {
                            LiveJournalPayload::PendingTargetControl(audit)
                                if &event.account_id == owner && audit.dispatch_id == dispatch =>
                            {
                                Some(audit.as_ref().clone())
                            }
                            _ => None,
                        })
                        .collect::<Vec<_>>();
                    let pause = events.iter().rev().find_map(|event| match &event.payload {
                        LiveJournalPayload::ApprovedRecoveryControlPause(audit)
                            if &event.account_id == owner && audit.dispatch_id == dispatch =>
                        {
                            Some(audit.as_ref().clone())
                        }
                        _ => None,
                    });
                    assert_eq!(
                        journal.pending_target_controls(owner, dispatch).unwrap(),
                        pending
                    );
                    assert_eq!(
                        journal
                            .last_approved_recovery_pause(owner, dispatch)
                            .unwrap(),
                        pause
                    );
                }
            }
        };
        check(&journal);
        drop(journal);
        check(&LiveJournal::open(&path).unwrap());
    }

    /// PASS: a durable invalid control leaves every cached read and append unpublished;
    /// reopening rejects the very same durable invalid frame.
    /// FAIL: a stale prefix is served, a later append succeeds, or reopen accepts the frame.
    #[test]
    fn live_journal_invalid_durable_append_closes_all_cached_reads() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account = AccountId::new("account").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let payload = LiveJournalPayload::PendingTargetControl(Box::new(cached_pause(
            &account, "dispatch", at,
        )));
        journal
            .append(account.clone(), at, payload.clone())
            .unwrap();
        assert!(matches!(
            journal.append(
                account.clone(),
                at + time::Duration::seconds(1),
                payload.clone()
            ),
            Err(LiveJournalError::InvalidControlEvidence)
        ));
        assert!(matches!(
            journal.append(account.clone(), at, payload),
            Err(LiveJournalError::Unpublished)
        ));
        assert!(matches!(
            journal.records_from(0),
            Err(LiveJournalError::Unpublished)
        ));
        assert!(matches!(
            journal.records_from(2),
            Err(LiveJournalError::Unpublished)
        ));
        assert!(matches!(
            journal.staged_dispatch_control(0, "dispatch"),
            Err(LiveJournalError::Unpublished)
        ));
        assert!(matches!(
            journal.pending_target_controls(&account, "dispatch"),
            Err(LiveJournalError::Unpublished)
        ));
        assert!(matches!(
            journal.last_approved_recovery_pause(&account, "dispatch"),
            Err(LiveJournalError::Unpublished)
        ));
        assert!(matches!(
            journal.poisoned(),
            Err(LiveJournalError::Unpublished)
        ));
        let frames = Reader::replay(&path)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(frames.len(), 2);
        assert!(matches!(
            decode_record(&frames[1].1, 1),
            Err(LiveJournalError::InvalidControlEvidence)
        ));
        drop(journal);
        assert!(matches!(
            LiveJournal::open(&path),
            Err(LiveJournalError::InvalidControlEvidence)
        ));
    }

    /// PASS: sync uncertainty blocks publication and later appends; reopening recovers
    /// the fully written frame and the preceding durable prefix.
    /// FAIL: cached state leaks through the failed sync or reopen loses the written frame.
    #[cfg(feature = "scenario")]
    #[test]
    fn live_journal_sync_failure_blocks_publication_until_reopen() {
        let dir = tempdir().unwrap();
        let path = dir.path().join("live.log");
        let journal = LiveJournal::open(&path).unwrap();
        let account = AccountId::new("account").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        let payload = LiveJournalPayload::PendingTargetControl(Box::new(cached_pause(
            &account, "dispatch", at,
        )));
        let prefix = journal
            .append(account.clone(), at, payload.clone())
            .unwrap();
        journal.scenario_fail_next_sync().unwrap();
        assert!(
            journal
                .append(account.clone(), at, payload.clone())
                .is_err()
        );
        let is_sync_poison = |result: Result<(), LiveJournalError>| {
            assert!(matches!(
                result,
                Err(LiveJournalError::EventLog(
                    pe_event_log::LogError::Poisoned {
                        reason: PoisonReason::Synchronize
                    }
                ))
            ))
        };
        is_sync_poison(journal.append(account.clone(), at, payload).map(|_| ()));
        is_sync_poison(journal.records_from(0).map(|_| ()));
        is_sync_poison(journal.staged_dispatch_control(0, "dispatch").map(|_| ()));
        is_sync_poison(
            journal
                .pending_target_controls(&account, "dispatch")
                .map(|_| ()),
        );
        is_sync_poison(
            journal
                .last_approved_recovery_pause(&account, "dispatch")
                .map(|_| ()),
        );
        drop(journal);
        let reopened = LiveJournal::open(&path).unwrap();
        let recovered = reopened.records_from(0).unwrap();
        assert_eq!(recovered.len(), 2);
        assert_eq!(recovered[0].as_ref(), &prefix);
        assert_eq!(recovered[1].seq, 1);
        assert_eq!(recovered[1].payload, prefix.payload);
        assert_eq!(reopened.poisoned().unwrap(), None);
    }

    /// PASS: the readiness poison query exposes the writer's synchronization poison reason.
    /// FAIL: the generic unpublished flag hides the typed writer poison reason.
    #[cfg(feature = "scenario")]
    #[test]
    fn live_journal_sync_failure_reports_writer_poison_reason() {
        let dir = tempdir().unwrap();
        let journal = LiveJournal::open(dir.path().join("live.log")).unwrap();
        let account = AccountId::new("account").unwrap();
        let at = datetime!(2026-08-11 12:00 UTC);
        journal.scenario_fail_next_sync().unwrap();
        assert!(
            journal
                .append(
                    account.clone(),
                    at,
                    LiveJournalPayload::PendingTargetControl(Box::new(cached_pause(
                        &account, "dispatch", at
                    )))
                )
                .is_err()
        );
        let poison = journal.poisoned();
        assert!(
            matches!(poison, Ok(Some(PoisonReason::Synchronize))),
            "writer poison reason: {poison:?}"
        );
    }
}
