use pe_execution_core::live_journal::{
    RedemptionCustodyAudit, RedemptionReceiptAudit, RedemptionReceiptStatusAudit,
    RedemptionRequestedAudit, RedemptionTransactionAudit, verified_rpc_body,
};
use pe_execution_core::redemption_machine::{
    redemption_receipt, redemption_reservation, redemption_transaction,
};
use pe_venue_polymarket::receipt::{
    FINALIZED_CHAIN_ID, RouterReceiptError, verify_router_block_window, verify_router_events,
};
use pe_venue_polymarket::redemption::{
    REDEMPTION_ADAPTER_VERSION, REDEMPTION_PARSER_VERSION, REDEMPTION_SCHEMA_VERSION,
    RedemptionCall, RouterRelayerError, RouterRelayerStatus, SignedRedemptionRequest,
    build_router_redemption, is_position_router, router_relayer_status, router_submit_identity,
    router_submit_state,
};

use super::*;

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct HeldCondition {
    pub(super) route: PolymarketBuyRoute,
    ids: [pe_core_types::PolymarketTokenId; 2],
    shares: [ShareAmount; 2],
    wallet: String,
}

impl HeldCondition {
    pub(super) fn from_fills(
        condition: &str,
        orders: &PreparedOrders,
        fills: &FinalizedFills,
        keys: Option<&BTreeSet<String>>,
    ) -> Result<Option<Self>, ProjectionReducerError> {
        let mut held: Option<Self> = None;
        for key in keys.into_iter().flatten() {
            let (_, order, _) = orders
                .get(key)
                .ok_or(ProjectionReducerError::MissingPrepared)?;
            let (fill, _) = fills
                .get(key)
                .ok_or(ProjectionReducerError::MissingPrepared)?;
            let prepared = &order.prepared;
            let route = if prepared.exchange_domain_version
                == PolymarketBuyRoute::ExchangeV3.domain_version()
            {
                PolymarketBuyRoute::ExchangeV3
            } else {
                PolymarketBuyRoute::ctf(prepared.neg_risk)
            };
            let ids = &order.economic.admission.market.ordered_outcome_token_ids;
            if prepared.condition_id.0 != condition
                || ids.get(usize::from(prepared.outcome_id.0)) != Some(&prepared.token_id)
            {
                return Err(ProjectionReducerError::ConflictingHeldCondition);
            }
            let held = held.get_or_insert_with(|| Self {
                route,
                ids: ids.clone(),
                shares: [ShareAmount::ZERO; 2],
                wallet: prepared.funder.clone(),
            });
            if held.route != route
                || held.ids != *ids
                || !held.wallet.eq_ignore_ascii_case(&prepared.funder)
            {
                return Err(ProjectionReducerError::ConflictingHeldCondition);
            }
            let quantity = &mut held.shares[usize::from(prepared.outcome_id.0)];
            *quantity = quantity
                .checked_add(fill.quantity)
                .map_err(|_| ProjectionReducerError::Arithmetic)?;
        }
        Ok(held)
    }

    pub(super) fn router_call(
        &self,
        condition: &str,
    ) -> Result<RedemptionCall, pe_venue_polymarket::RedemptionError> {
        build_router_redemption(PolymarketConditionId(condition.to_owned()), self.shares)
    }

    pub(super) fn redeemable_amount(&self) -> Result<CollateralAmount, ProjectionReducerError> {
        self.shares[0]
            .checked_add(self.shares[1])
            .map(|shares| CollateralAmount::from_atomic(shares.atomic()))
            .map_err(|_| ProjectionReducerError::Arithmetic)
    }
}

#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
pub(super) enum RouterClosure {
    #[error("Router redemption has no durable Relayer transaction ID")]
    Unidentified,
    #[error("Router redemption awaits proof for its Relayer transaction ID")]
    AwaitingProof,
    #[error(transparent)]
    Relayer(#[from] RouterRelayerError),
    #[error("Polygon Router proof is incomplete")]
    MissingProof,
    #[error("Polygon Router proof uses the wrong chain")]
    Chain,
    #[error("Polygon Router receipt is missing or invalid: {0}")]
    Receipt(ReceiptError),
    #[error("Polygon Router receipt is not finalized")]
    Nonfinal,
    #[error("Polygon Router proof request binding is invalid")]
    RequestBinding,
    #[error(transparent)]
    ReceiptProof(#[from] RouterReceiptError),
    #[error("Polygon Router proof must fit within the remaining redemption attempt budget")]
    ProofBudget,
    #[error("Router redemption awaits inventory and collateral reconciliation")]
    AwaitingCustody,
    #[error("Router redemption has no matching redeemable inventory")]
    InventoryMissing,
    #[error("Router redemption nonce read failed: {0}")]
    Nonce(String),
    #[error("Router redemption journal rejected the transition: {0}")]
    Journal(String),
}

#[derive(Debug, Clone)]
pub(super) struct RouterFamily {
    identity: RedemptionAttemptIdentity,
    held: HeldCondition,
    reservation: OffsetDateTime,
    deadline: u64,
    request_hash: String,
    owner_signer: String,
    last_stamp: OffsetDateTime,
    submit_result: Option<Result<(), RouterRelayerError>>,
    id: Option<String>,
    pub(super) closure: Option<RouterClosure>,
}

fn attempt_times(raw: &RawHttpAttempt) -> (OffsetDateTime, OffsetDateTime) {
    match raw {
        RawHttpAttempt::Response(raw) => (raw.observed_at, raw.received_at),
        RawHttpAttempt::TransportFailure(raw) => (raw.observed_at, raw.received_at),
    }
}

pub(super) fn stamp(
    now: OffsetDateTime,
    predecessor: OffsetDateTime,
    evidence: &[RawHttpAttempt],
) -> OffsetDateTime {
    evidence
        .iter()
        .map(|raw| attempt_times(raw).1)
        .max()
        .map_or(now.max(predecessor), |received| {
            now.max(predecessor).max(received)
        })
}

fn verify_stamp(
    at: OffsetDateTime,
    predecessor: OffsetDateTime,
    evidence: &[RawHttpAttempt],
) -> Result<(), ProjectionReducerError> {
    if at < predecessor {
        return Err(ProjectionReducerError::RouterPredecessorAfterStamp);
    }
    if evidence.iter().any(|raw| {
        let (observed, received) = attempt_times(raw);
        received < observed || at < received
    }) {
        return Err(ProjectionReducerError::EvidenceAfterStamp);
    }
    Ok(())
}

impl ProjectionReducer {
    pub(super) fn held_condition(
        &self,
        condition: &str,
    ) -> Result<Option<HeldCondition>, ProjectionReducerError> {
        HeldCondition::from_fills(
            condition,
            &self.prepared_orders,
            &self.fills,
            self.fills_by_condition.get(condition),
        )
    }

    pub(super) fn apply_router_redemption(
        &mut self,
        event: &LiveJournalEvent,
    ) -> Result<(), ProjectionReducerError> {
        use ProjectionReducerError::InvalidRouterRedemption;
        let identity = match &event.payload {
            LiveJournalPayload::RedemptionRequested(audit) => &audit.identity,
            LiveJournalPayload::RedemptionTransactionIdentified(audit) => &audit.identity,
            LiveJournalPayload::RedemptionReceiptTransition(audit) => &audit.identity,
            LiveJournalPayload::RedemptionCustodyReconciled(audit) => &audit.identity,
            _ => return Ok(()),
        };
        if !self.baseline_seen {
            return if is_position_router(&identity.adapter) {
                Err(InvalidRouterRedemption)
            } else {
                Ok(())
            };
        }
        let condition = &identity.condition_id.0;
        if !is_position_router(&identity.adapter) {
            if self
                .held_condition(condition)?
                .is_some_and(|held| held.route == PolymarketBuyRoute::ExchangeV3)
            {
                return Err(InvalidRouterRedemption);
            }
            return Ok(());
        }
        if identity.account_id != event.account_id || event.account_id != self.account_id {
            return Err(InvalidRouterRedemption);
        }
        if let LiveJournalPayload::RedemptionRequested(audit) = &event.payload {
            let held = self
                .held_condition(condition)?
                .ok_or(InvalidRouterRedemption)?;
            if !self.receivable_by_condition.contains_key(condition)
                || self.router_redemptions.contains_key(condition)
                || self
                    .redemption_attempts
                    .as_map()
                    .values()
                    .any(|attempt| redemption_posture(&attempt.state).closes_new_buy_admission)
                || self.current_account_binding.as_ref().is_none_or(|binding| {
                    !binding
                        .custody_wallet
                        .eq_ignore_ascii_case(&identity.custody_wallet)
                })
            {
                return Err(InvalidRouterRedemption);
            }
            let family = RouterFamily::reserve(audit, held, event.timestamp)?;
            self.router_redemptions.insert(condition.clone(), family);
            return Ok(());
        }
        let family = self
            .router_redemptions
            .get_mut(condition)
            .ok_or(InvalidRouterRedemption)?;
        if family.identity != *identity {
            return Err(InvalidRouterRedemption);
        }
        match &event.payload {
            LiveJournalPayload::RedemptionTransactionIdentified(audit) => {
                family.identify(audit, event.timestamp)
            }
            LiveJournalPayload::RedemptionReceiptTransition(audit) => {
                family.transition(audit, event.timestamp)
            }
            LiveJournalPayload::RedemptionCustodyReconciled(audit) => {
                if family.closure != Some(RouterClosure::AwaitingCustody) {
                    return Err(InvalidRouterRedemption);
                }
                verify_stamp(
                    event.timestamp,
                    family.last_stamp,
                    &audit.account_state.evidence,
                )?;
                family.last_stamp = event.timestamp;
                family.closure = None;
                Ok(())
            }
            _ => Err(InvalidRouterRedemption),
        }
    }
}

impl RouterFamily {
    pub(super) fn next_action(
        &self,
        attempts: &imbl::HashMap<RedemptionAttemptIdentity, RedemptionAttempt>,
        now: OffsetDateTime,
    ) -> Option<pe_execution_core::RedemptionAction> {
        let attempt = attempts.get(&self.identity)?;
        pe_execution_core::advance(
            self.held.route,
            attempt.state.clone(),
            pe_execution_core::RedemptionEvent::ResolvedWinnerBalanceObserved {
                now,
                redeemable_balance: CollateralAmount::ZERO,
                request_hash: String::new(),
            },
        )
        .1
        .into_iter()
        .next()
    }

    fn reserve(
        audit: &RedemptionRequestedAudit,
        held: HeldCondition,
        at: OffsetDateTime,
    ) -> Result<Self, ProjectionReducerError> {
        use ProjectionReducerError::InvalidRouterRedemption;
        let call = held
            .router_call(&audit.identity.condition_id.0)
            .map_err(|_| InvalidRouterRedemption)?;
        let deadline = router_deadline(at).ok_or(InvalidRouterRedemption)?;
        let request = &audit.request;
        if held.route != PolymarketBuyRoute::ExchangeV3
            || !held
                .wallet
                .eq_ignore_ascii_case(&audit.identity.custody_wallet)
            || !held.wallet.eq_ignore_ascii_case(&request.custody_wallet)
            || WalletAddress::from_hex(&request.signer_address).is_err()
            || !request.call_to.eq_ignore_ascii_case(&call.to)
            || request.condition_id != call.condition_id
            || request.calldata != call.calldata
            || request.neg_risk
            || request.custody != RedemptionCustodyAudit::DepositWallet
            || request.deadline_unix != Some(deadline)
            || request.schema_version != REDEMPTION_SCHEMA_VERSION
            || request.parser_version != REDEMPTION_PARSER_VERSION
            || request.adapter_version != REDEMPTION_ADAPTER_VERSION
            || !is_blake3(&request.request_hash)
            || request.metadata_hash != blake3::hash(b"Redeem positions").to_hex().as_str()
            || audit.attempt_count != 1
            || audit.redeemable_balance != held.redeemable_amount()?
        {
            return Err(InvalidRouterRedemption);
        }
        Ok(Self {
            identity: audit.identity.clone(),
            held,
            reservation: at,
            deadline,
            request_hash: request.request_hash.clone(),
            owner_signer: request.signer_address.clone(),
            last_stamp: at,
            submit_result: None,
            id: None,
            closure: Some(RouterClosure::Unidentified),
        })
    }

    fn identify(
        &mut self,
        audit: &RedemptionTransactionAudit,
        at: OffsetDateTime,
    ) -> Result<(), ProjectionReducerError> {
        use ProjectionReducerError::InvalidRouterRedemption;
        verify_stamp(at, self.last_stamp, &audit.evidence)?;
        let [RawHttpAttempt::Response(response)] = audit.evidence.as_slice() else {
            return Err(InvalidRouterRedemption);
        };
        if self.id.is_some()
            || audit.attempt_count != 1
            || audit.submit_body_hash != self.request_hash
            || response.observed_at < self.reservation
            || deadline_passed(self.deadline, response.observed_at)
            || router_submit_identity(response).as_ref() != Ok(&audit.transaction_id)
            || http_attempt_hashes(&audit.evidence).map_err(|_| InvalidRouterRedemption)?
                != audit.evidence_hashes
        {
            return Err(InvalidRouterRedemption);
        }
        self.submit_result = Some(router_submit_state(response));
        self.id = Some(audit.transaction_id.clone());
        self.last_stamp = at;
        self.closure = Some(RouterClosure::AwaitingProof);
        Ok(())
    }

    fn transition(
        &mut self,
        audit: &RedemptionReceiptAudit,
        at: OffsetDateTime,
    ) -> Result<(), ProjectionReducerError> {
        use ProjectionReducerError::InvalidRouterRedemption;
        verify_stamp(at, self.last_stamp, &audit.evidence)?;
        if self.closure != Some(RouterClosure::AwaitingProof)
            || self.id.as_ref() != Some(&audit.transaction_id)
            || audit.attempt_count != 1
            || http_attempt_hashes(&audit.evidence).map_err(|_| InvalidRouterRedemption)?
                != audit.evidence_hashes
        {
            return Err(InvalidRouterRedemption);
        }
        let (status, hash, closure) = self.classify(&audit.evidence, at)?;
        if audit.status != status || audit.transaction_hash != hash {
            return Err(InvalidRouterRedemption);
        }
        self.last_stamp = at;
        self.closure = Some(closure);
        Ok(())
    }

    fn classify(
        &self,
        evidence: &[RawHttpAttempt],
        at: OffsetDateTime,
    ) -> Result<(RedemptionReceiptStatusAudit, Option<String>, RouterClosure), ProjectionReducerError>
    {
        use ProjectionReducerError::InvalidRouterRedemption;
        let id = self.id.as_deref().ok_or(InvalidRouterRedemption)?;
        let relay = self.submit_result.ok_or(InvalidRouterRedemption)?;
        if relay.is_err() && !evidence.is_empty() {
            return Err(InvalidRouterRedemption);
        }
        let result = relay
            .map_err(RouterClosure::from)
            .and_then(|()| self.classify_status(id, evidence, at));
        Ok(match result {
            Ok(hash) => (
                RedemptionReceiptStatusAudit::Confirmed,
                Some(hash),
                RouterClosure::AwaitingCustody,
            ),
            Err(RouterClosure::RequestBinding) => return Err(InvalidRouterRedemption),
            Err(reason @ RouterClosure::Relayer(RouterRelayerError::Terminal(_))) => {
                (RedemptionReceiptStatusAudit::TerminalFailure, None, reason)
            }
            Err(reason) => (RedemptionReceiptStatusAudit::Ambiguous, None, reason),
        })
    }

    fn classify_status(
        &self,
        id: &str,
        evidence: &[RawHttpAttempt],
        at: OffsetDateTime,
    ) -> Result<String, RouterClosure> {
        for (index, raw) in evidence.iter().enumerate() {
            if index
                >= usize::try_from(REDEMPTION_MAXIMUM_POLLS)
                    .map_err(|_| RouterClosure::RequestBinding)?
                || attempt_times(raw).0 < self.reservation
            {
                return Err(RouterClosure::RequestBinding);
            }
            match router_relayer_status(raw, id) {
                Ok(RouterRelayerStatus::Pending) => {}
                Ok(RouterRelayerStatus::Confirmed(hash)) => {
                    let proof = &evidence[index + 1..];
                    verify_proof(self, &hash, proof, attempt_times(raw).1, at)?;
                    return Ok(hash);
                }
                Err(RouterRelayerError::InvalidRequest) => {
                    return Err(RouterClosure::RequestBinding);
                }
                Err(reason) if index + 1 == evidence.len() => return Err(reason.into()),
                Err(_) => return Err(RouterClosure::RequestBinding),
            }
        }
        if deadline_passed(self.deadline, at) {
            Err(RouterRelayerError::Expired.into())
        } else {
            Err(RouterRelayerError::Unconfirmed.into())
        }
    }
}

fn is_blake3(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub(super) fn router_deadline(now: OffsetDateTime) -> Option<u64> {
    u64::try_from(now.unix_timestamp())
        .ok()?
        .checked_add(DEPOSIT_WALLET_REDEMPTION_DEADLINE_SECS)
}

fn deadline_passed(deadline: u64, at: OffsetDateTime) -> bool {
    u64::try_from(at.unix_timestamp()).map_or(true, |now| now >= deadline)
}

fn proof_response<'a>(
    evidence: &'a [RawHttpAttempt],
    index: usize,
    kind: &str,
    method: &str,
    params: serde_json::Value,
) -> Result<&'a [u8], RouterClosure> {
    let raw = evidence.get(index).ok_or(RouterClosure::MissingProof)?;
    verified_rpc_body(raw, kind, method, &params)
        .map_err(|_| RouterClosure::RequestBinding)?
        .ok_or(RouterClosure::MissingProof)
}

fn verify_proof(
    family: &RouterFamily,
    hash: &str,
    proof: &[RawHttpAttempt],
    confirmed_at: OffsetDateTime,
    at: OffsetDateTime,
) -> Result<(), RouterClosure> {
    if proof.iter().any(|attempt| {
        let (observed, received) = attempt_times(attempt);
        observed < confirmed_at || deadline_passed(family.deadline, received)
    }) {
        return Err(RouterClosure::ProofBudget);
    }
    let result = verify_canonical_proof(family, hash, proof);
    if result == Err(RouterClosure::MissingProof) && deadline_passed(family.deadline, at) {
        return Err(RouterClosure::ProofBudget);
    }
    result
}

fn verify_canonical_proof(
    family: &RouterFamily,
    hash: &str,
    proof: &[RawHttpAttempt],
) -> Result<(), RouterClosure> {
    let chain = proof_response(
        proof,
        0,
        "polygon-chain-id",
        "eth_chainId",
        serde_json::json!([]),
    )?;
    if parse_chain_id_response(chain).map_err(RouterClosure::Receipt)? != FINALIZED_CHAIN_ID {
        return Err(RouterClosure::Chain);
    }
    let raw_receipt = proof_response(
        proof,
        1,
        "polygon-transaction-receipt",
        "eth_getTransactionReceipt",
        serde_json::json!([hash]),
    )?;
    let receipt = parse_receipt_response(raw_receipt, hash)
        .map_err(RouterClosure::Receipt)?
        .ok_or(RouterClosure::MissingProof)?;
    let head = proof_response(
        proof,
        2,
        "polygon-finalized-block",
        "eth_getBlockByNumber",
        serde_json::json!(["finalized", false]),
    )?;
    let finalized = parse_finalized_block_response(head).map_err(RouterClosure::Receipt)?;
    let block = match receipt.block_number.cmp(&finalized.number) {
        std::cmp::Ordering::Greater => return Err(RouterClosure::Nonfinal),
        std::cmp::Ordering::Equal if proof.len() == 3 => head,
        std::cmp::Ordering::Less if proof.len() <= 4 => proof_response(
            proof,
            3,
            "polygon-canonical-block",
            "eth_getBlockByNumber",
            serde_json::json!([format!("0x{:x}", receipt.block_number), false]),
        )?,
        _ => return Err(RouterClosure::RequestBinding),
    };
    canonical_block_matches(block, receipt.block_number, &receipt.block_hash)
        .map_err(RouterClosure::Receipt)?;
    verify_router_block_window(
        block,
        u64::try_from(family.reservation.unix_timestamp())
            .map_err(|_| RouterClosure::RequestBinding)?,
        family.deadline,
    )?;
    verify_router_events(
        &receipt,
        &family.identity.custody_wallet,
        &family.held.ids,
        family.held.shares,
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub(super) async fn start(
    state: &FanoutState,
    adapter: &LiveRedemptionAdapter,
    policy: &RelayerPollPolicy,
    account_id: &AccountId,
    wallet: &str,
    private_key: &str,
    owner: &str,
    condition: &str,
    held: HeldCondition,
) -> Result<RouterClosure, RouterClosure> {
    let call = held.router_call(condition).map_err(journal_error)?;
    let nonce = adapter
        .fetch_nonce(owner, CustodyKind::DepositWallet)
        .await
        .map_err(|error| RouterClosure::Nonce(error.to_string()))?;
    let reserved_at = (state.clock)();
    let deadline = router_deadline(reserved_at).ok_or(RouterRelayerError::Expired)?;
    let request =
        sign_deposit_wallet_redemption(private_key, &call, wallet, &nonce.nonce, deadline)
            .map_err(journal_error)?;
    if !request.signer_address.eq_ignore_ascii_case(&nonce.address) {
        return Err(RouterRelayerError::InvalidRequest.into());
    }
    let request_hash = adapter
        .submission_body_hash(&request, reserved_at.unix_timestamp())
        .map_err(journal_error)?;
    let identity = RedemptionAttemptIdentity {
        account_id: account_id.clone(),
        condition_id: call.condition_id,
        adapter: call.to,
        custody_wallet: wallet.to_owned(),
    };
    submit(
        state,
        adapter,
        policy,
        identity,
        held,
        &request,
        request_hash,
        reserved_at,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn submit(
    state: &FanoutState,
    adapter: &LiveRedemptionAdapter,
    policy: &RelayerPollPolicy,
    identity: RedemptionAttemptIdentity,
    held: HeldCondition,
    request: &SignedRedemptionRequest,
    request_hash: String,
    reserved_at: OffsetDateTime,
) -> Result<RouterClosure, RouterClosure> {
    let redeemable_balance = held.redeemable_amount().map_err(journal_error)?;
    let (attempt_state, actions) = pe_execution_core::advance(
        held.route,
        RedemptionAttemptState::default(),
        pe_execution_core::RedemptionEvent::ResolvedWinnerBalanceObserved {
            now: reserved_at,
            redeemable_balance,
            request_hash,
        },
    );
    let [pe_execution_core::RedemptionAction::SubmitOnce { request_hash }] = actions.as_slice()
    else {
        return Err(RouterClosure::InventoryMissing);
    };
    let attempt = RedemptionAttempt {
        identity,
        state: attempt_state,
    };
    let audit = redemption_reservation(&attempt, redeemable_balance, request, request_hash.clone())
        .map_err(journal_error)?;
    let mut family = RouterFamily::reserve(&audit, held, reserved_at).map_err(journal_error)?;
    let journal = &state.config.journal;
    journal
        .append_redemption_requested(reserved_at, audit)
        .map_err(journal_error)?;
    let end = attempt_end(policy, &family, (state.clock)(), Duration::ZERO)?;
    let response = adapter
        .relayer()
        .submit_router(request, state.clock.as_ref())
        .await?;
    let id = router_submit_identity(&response)?;
    let evidence = vec![RawHttpAttempt::Response(response)];
    let identified_at = stamp((state.clock)(), family.last_stamp, &evidence);
    let audit = redemption_transaction(&attempt, &id, &family.request_hash, evidence)
        .map_err(journal_error)?;
    family
        .identify(&audit, identified_at)
        .map_err(journal_error)?;
    journal
        .append_redemption_transaction(identified_at, audit)
        .map_err(journal_error)?;
    finish(state, adapter, policy, family, end, policy.maximum_polls).await
}

pub(super) async fn reconcile(
    state: &FanoutState,
    adapter: &LiveRedemptionAdapter,
    policy: &RelayerPollPolicy,
    family: RouterFamily,
) -> Result<RouterClosure, RouterClosure> {
    let now = (state.clock)();
    // After restart, the reservation is the only evidence of time already spent.
    let elapsed = Duration::try_from(now - family.reservation).unwrap_or(Duration::ZERO);
    let end =
        attempt_end(policy, &family, now, elapsed).unwrap_or_else(|_| tokio::time::Instant::now());
    finish(state, adapter, policy, family, end, 1).await
}

// One POST, up to five polls and four intervals share the existing budget. Proof uses the
// remainder, bounded again by the wall-clock deadline signed by the wallet.
pub(super) fn attempt_end(
    policy: &RelayerPollPolicy,
    family: &RouterFamily,
    now: OffsetDateTime,
    elapsed: Duration,
) -> Result<tokio::time::Instant, RouterClosure> {
    let deadline = i64::try_from(family.deadline)
        .ok()
        .and_then(|unix| OffsetDateTime::from_unix_timestamp(unix).ok())
        .ok_or(RouterRelayerError::Expired)?;
    let remaining = Duration::try_from(deadline - now).map_err(|_| RouterRelayerError::Expired)?;
    if remaining.is_zero() {
        return Err(RouterRelayerError::Expired.into());
    }
    let budget = policy
        .request_timeout
        .saturating_mul(policy.maximum_polls.saturating_add(1))
        .saturating_add(
            policy
                .poll_interval
                .saturating_mul(policy.maximum_polls.saturating_sub(1)),
        );
    Ok(tokio::time::Instant::now() + budget.saturating_sub(elapsed).min(remaining))
}

async fn finish(
    state: &FanoutState,
    adapter: &LiveRedemptionAdapter,
    policy: &RelayerPollPolicy,
    mut family: RouterFamily,
    end: tokio::time::Instant,
    polls: u32,
) -> Result<RouterClosure, RouterClosure> {
    let id = family.id.clone().ok_or(RouterClosure::Unidentified)?;
    let mut evidence = Vec::new();
    if family.submit_result == Some(Ok(())) {
        for ordinal in 0..polls {
            if tokio::time::Instant::now() >= end
                || deadline_passed(family.deadline, (state.clock)())
            {
                break;
            }
            // The client's own request timeout records pre-header and body-read failures.
            let raw = adapter
                .relayer()
                .router_status(&id, &family.owner_signer, state.clock.as_ref())
                .await?;
            let status = router_relayer_status(&raw, &id);
            evidence.push(raw);
            match status {
                Ok(RouterRelayerStatus::Pending) if ordinal + 1 < polls => {
                    if tokio::time::timeout_at(end, tokio::time::sleep(policy.poll_interval))
                        .await
                        .is_err()
                    {
                        break;
                    }
                }
                Ok(RouterRelayerStatus::Confirmed(hash)) => {
                    collect_proof(
                        &state.polygon_receipt_rpc.with_clock(state.clock.clone()),
                        &family,
                        &hash,
                        end,
                        &state.clock,
                        &mut evidence,
                    )
                    .await;
                    break;
                }
                _ => break,
            }
        }
    }
    let at = stamp((state.clock)(), family.last_stamp, &evidence);
    let (status, transaction_hash, closure) =
        family.classify(&evidence, at).map_err(journal_error)?;
    let attempt = RedemptionAttempt {
        identity: family.identity.clone(),
        state: RedemptionAttemptState::InFlight {
            attempt_count: 1,
            transaction_id: id.clone(),
            submit_body_hash: family.request_hash.clone(),
        },
    };
    let audit = redemption_receipt(&attempt, &id, transaction_hash, status, evidence)
        .map_err(journal_error)?;
    family.transition(&audit, at).map_err(journal_error)?;
    state
        .config
        .journal
        .append_redemption_receipt(at, audit)
        .map_err(journal_error)?;
    Ok(closure)
}

pub(super) async fn collect_proof(
    rpc: &dyn PolygonReceiptReader,
    family: &RouterFamily,
    hash: &str,
    end: tokio::time::Instant,
    clock: &FanoutClock,
    evidence: &mut Vec<RawHttpAttempt>,
) {
    let proof = async {
        let chain = rpc.chain_id().await;
        let right_chain = response_body(&chain)
            .ok()
            .and_then(|body| parse_chain_id_response(body).ok())
            == Some(FINALIZED_CHAIN_ID);
        evidence.push(chain);
        if !right_chain || deadline_passed(family.deadline, clock()) {
            return;
        }
        let raw = rpc.transaction_receipt(hash).await;
        let receipt = response_body(&raw)
            .ok()
            .and_then(|body| parse_receipt_response(body, hash).ok())
            .flatten();
        evidence.push(raw);
        let Some(receipt) = receipt else {
            return;
        };
        if deadline_passed(family.deadline, clock()) {
            return;
        }
        let raw = rpc.finalized_block().await;
        let head = response_body(&raw)
            .ok()
            .and_then(|body| parse_finalized_block_response(body).ok());
        evidence.push(raw);
        if head.is_some_and(|head| receipt.block_number < head.number)
            && !deadline_passed(family.deadline, clock())
        {
            evidence.push(rpc.block_by_number(receipt.block_number).await);
        }
    };
    if tokio::time::Instant::now() < end && !deadline_passed(family.deadline, clock()) {
        let _ = tokio::time::timeout_at(end, proof).await;
    }
}

fn journal_error(error: impl std::fmt::Display) -> RouterClosure {
    RouterClosure::Journal(error.to_string())
}
