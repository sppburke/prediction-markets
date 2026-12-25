//! `pe-execution-core` — auditable execution primitives for the prediction-edge system.
//!
//! The canary actor is isolated from ordinary live execution. The ordinary-live modules expose a separate
//! two-phase executor, account-tagged journal, and redemption state machine for service wiring.

#![forbid(unsafe_code)]

pub mod canary;
pub mod canary_actor;
pub mod economic;
pub mod live_executor;
pub mod live_journal;
pub mod redemption_machine;

pub use canary::{
    AttemptAttribution, AttemptOrigin, AttemptPhase, CampaignAttemptRecord, CampaignAuthorization,
    CampaignStage, CanaryAdmission, CanaryCampaignState, CanaryEvent, CanaryExposureAmounts,
    CanaryJournal, CanaryPosition, CanaryQuote, CanaryReconciliation, CanaryResolution,
    CanaryStateError, ClosureReason, CommandReceipt, OrganicStageAuthorization, PendingAttempt,
    ProbeAuthorization, artifact_evidence_hash, organic_evidence_bundle_hash, probe_authority_hash,
    raw_evidence_hash, response_evidence_hash,
};
pub use canary_actor::{
    CANARY_COMMAND_QUEUE_CAPACITY, CANARY_POST_TIMEOUT_SECS, CANARY_RECONCILIATION_TIMEOUT_SECS,
    CanaryActor, CanaryActorError, CanaryActorHandle, CanaryReconciler, CanarySubmitter,
    RawReconciliation,
};
pub use economic::{
    BalanceAudit, ECONOMIC_PREPARED_VERSION, EconomicError, EconomicInputs, EconomicPrepared,
    FeeAudit, MarketSelection, ObservationEvidence, RiskAudit, RiskDecisionAudit, SizingAudit,
    SizingModeAudit,
};
pub use live_executor::{
    FrozenLiveTarget, LiveAccountStateFuture, LiveAdmissionArtifact, LiveAdmissionEvaluationError,
    LiveExecutor, LiveExecutorError, LiveModeSnapshot, LiveOrderOutcome, LiveOrderRequest,
    LiveOrderVenue, LivePostClassification, LivePostFuture, LivePostParseError, LivePrepareResult,
    LiveReconciliationFuture, LiveVenueAccountReadError, LiveVenueAccountState,
    LiveVenuePreparationError, LiveVenuePrepareFuture, LiveVenuePrepareRequest, LiveVenuePrepared,
    LiveVenueReconciledOutcome, LiveVenueReconciliation, LiveVenueReconciliationError,
    PreparedLiveOrder, verify_live_admission_evaluation,
};
pub use live_journal::{
    AccountPortfolioMarkedAudit, AdmissionReceipts, CanonicalPositionAudit,
    CollateralCreditedAudit, CredentialBindingIdentity, LadderAskAudit, LadderPlanAudit,
    LegacyV1Payload, LiveAccountReadFailure, LiveAccountStateAudit, LiveAdmissionArtifactAudit,
    LiveAdmissionEvaluationAudit, LiveAdmissionRefusal, LiveAdmissionVerdict, LiveControlMode,
    LiveExecutedAmounts, LiveFillProjectionIdentity, LiveJournal, LiveJournalError,
    LiveJournalEvent, LiveJournalOrderOutcome, LiveJournalPayload, LiveMarketEvidenceAudit,
    LiveModeTransitionAudit, LiveModeTransitionReason, LiveOrderAmbiguityKind, LiveOrderIdentity,
    LiveOrderPostAudit, LiveOrderPreparationFailedAudit, LiveOrderPreparationFailure,
    LiveOrderPreparedAudit, LiveOrderReconciliationAudit, LiveOrderRejectKind,
    LiveReconciliationSource, LiveRecoveryInventory, MarkKind, MarkPrice, MatchedLogIdentity,
    OpenOrderInventoryEntry, OpenOrderRecoveryEntry, OrderFillFinalizedAudit, PreparedOrderFact,
    RedemptionAttemptIdentity, RedemptionCustodyAudit, RedemptionCustodyReconciledAudit,
    RedemptionReceiptAudit, RedemptionReceiptStatusAudit, RedemptionRequestAudit,
    RedemptionRequestedAudit, RedemptionTransactionAudit, ResolutionFinalizedAudit,
    TerminalAdmissionRecoveryEntry, TerminalAdmissionRecoveryOutcome, http_attempt_hashes,
    prepared_order_fact_matches, recovery_inventory, replay_account, structural_recovery_inventory,
};
pub use pe_core_types::{
    RawArtifactObservation, RawEvidence, RawHttpResponse, RawTransportFailure, TransportErrorClass,
};
pub use redemption_machine::{
    LIVE_REDEMPTION_SURFACE_AFTER_ATTEMPTS, RedemptionAction, RedemptionAttempt,
    RedemptionAttemptState, RedemptionAttempts, RedemptionDriverError, RedemptionEvent,
    RedemptionFailureKind, RedemptionPassInput, RedemptionPassResult, RedemptionPosture,
    RedemptionStatusObservation, RedemptionStatusReadError, RedemptionStatusReader, advance,
    reconstruct_redemption_attempts, redemption_posture, run_redemption_pass,
};

#[cfg(test)]
#[path = "../../../../../platform/event-log/tests/support/runtime_progress.rs"]
mod runtime_progress;
