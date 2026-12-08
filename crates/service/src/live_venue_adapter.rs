//! Ordinary-live bindings from the concrete Polymarket clients to execution-core.
//!
//! The V2 client intentionally exposes raw, observed reconciliation rather than separate
//! authenticated account/order methods. This adapter consumes that one composite seam for both
//! account admission and order-hash recovery, preserving every raw observation in the
//! execution-core audit types. Market admission records fresh Gamma-long, CLOB-long, and compact
//! CLOB responses before composing the shared artifact. The long observations use a 60-second
//! freshness window; the independently fetched executable ladder keeps its stricter two-second
//! venue-owned bound.

use std::collections::BTreeSet;
use std::future::Future;
use std::pin::Pin;
use std::time::Duration;

use pe_core_types::{
    AccountId, PolymarketBuyRoute, Price, RawEvidence, RawHttpAttempt, RawHttpResponse,
    RawTransportFailure, ReceivedAt, SourceId, SourceTimestamp, TransportErrorClass, WalletAddress,
};
use pe_event_log::{ContentType, EnvelopeIn};
use pe_execution_core::live_executor::{
    LiveAccountResponseClassification, classify_live_account_responses,
};
use pe_execution_core::live_journal::{LiveAccountBindingAudit, request_descriptor_hash};
use pe_execution_core::{
    AdmissionReceipts, LiveAccountReadFailure, LiveAccountStateFuture, LiveAdmissionArtifact,
    LiveExecutedAmounts, LiveOrderAmbiguityKind, LiveOrderVenue, LivePostClassification,
    LivePostFuture, LivePostParseError, LiveReconciliationFuture, LiveVenueAccountReadError,
    LiveVenueAccountState, LiveVenuePreparationError, LiveVenuePrepareFuture,
    LiveVenuePrepareRequest, LiveVenuePrepared, LiveVenueReconciledOutcome,
    LiveVenueReconciliation, LiveVenueReconciliationError, RedemptionStatusObservation,
    RedemptionStatusReadError, RedemptionStatusReader,
};
use pe_resolver_card::{
    VENUE_SETTLEMENT_SCHEMA_VERSION, VenueResolutionStatus, VenueSettlementRecord,
};
use pe_source_polymarket_public::{
    GAMMA_BATCH_LIMIT_PARAM, GAMMA_MARKETS_PARSER_VERSION, GAMMA_MARKETS_SCHEMA_VERSION,
    GAMMA_MARKETS_SOURCE_ID, LIVE_MARKET_PARSER_VERSION, LIVE_MARKET_SCHEMA_VERSION,
    LiveMarketEvidence, corroborate_clob_version, reconcile_tick, validate_live_market,
    validate_live_protocol_market, validate_paper_market,
};
use pe_venue_polymarket::{
    CanaryV2Client, CanaryV2Credentials, CompactMarketEvidence, CustodyKind, PreparedSubmission,
    REDEMPTION_ADAPTER_VERSION, REDEMPTION_PARSER_VERSION, REDEMPTION_SCHEMA_VERSION,
    RELAYER_DEPOSIT_WALLET_TRANSACTION_PATH_PREFIX, RedemptionTransport, RedemptionTransportError,
    RelayerApiKeyCredentials, RelayerCredentials, RelayerPollPolicy, RelayerTransportClient,
    SignedRedemptionRequest, UnsupportedCustody, V2BuyRequest, parse_compact_market,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;
use time::OffsetDateTime;

use crate::activity_ingest::{SourceLogHandle, SourceLogHandleError};
use crate::live_credentials::LiveAccountCredentials;

pub(crate) const LIVE_MARKET_FRESHNESS_SECS: u64 = 60;
const MARKET_REQUEST_TIMEOUT_SECS: u64 = 10;
const RECONCILIATION_TIMEOUT_SECS: u64 = 30;
pub const LIVE_ORDER_REQUEST_TIMEOUT_SECS: u64 = 10;
pub(crate) const CLOB_LONG_MARKET_SOURCE_ID: &str = "polymarket.clob.markets";
pub(crate) const CLOB_COMPACT_MARKET_SOURCE_ID: &str = "polymarket.clob.compact-market";
const POLYGON_RECEIPT_RPC_SCHEMA_VERSION: u16 = 1;
const POLYGON_RECEIPT_RPC_PARSER_VERSION: u16 = 1;

/// Single-attempt, key-free Polygon JSON-RPC transport using the service's bounded HTTP client.
#[derive(Clone)]
pub struct PolygonReceiptRpc {
    http: reqwest::Client,
    url: String,
    clock: std::sync::Arc<dyn Fn() -> OffsetDateTime + Send + Sync>,
}

/// Narrow read-only seam used by the existing recovery pass and deterministic receipt fixtures.
pub trait PolygonReceiptReader: Send + Sync {
    fn chain_id(&self) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>>;
    fn transaction_receipt<'a>(
        &'a self,
        transaction_hash: &'a str,
    ) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + 'a>>;
    fn finalized_block(&self) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>>;
    fn block_by_number(
        &self,
        number: u64,
    ) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>>;
}

impl PolygonReceiptRpc {
    #[must_use]
    pub fn new(http: reqwest::Client, url: impl Into<String>) -> Self {
        Self {
            http,
            url: url.into(),
            clock: std::sync::Arc::new(OffsetDateTime::now_utc),
        }
    }

    pub(crate) fn with_clock(
        &self,
        clock: std::sync::Arc<dyn Fn() -> OffsetDateTime + Send + Sync>,
    ) -> Self {
        Self {
            clock,
            ..self.clone()
        }
    }

    pub async fn chain_id(&self) -> RawHttpAttempt {
        self.call("polygon-chain-id", "eth_chainId", serde_json::json!([]))
            .await
    }

    pub async fn transaction_receipt(&self, transaction_hash: &str) -> RawHttpAttempt {
        self.call(
            "polygon-transaction-receipt",
            "eth_getTransactionReceipt",
            serde_json::json!([transaction_hash]),
        )
        .await
    }

    pub async fn finalized_block(&self) -> RawHttpAttempt {
        self.call(
            "polygon-finalized-block",
            "eth_getBlockByNumber",
            serde_json::json!(["finalized", false]),
        )
        .await
    }

    pub async fn block_by_number(&self, number: u64) -> RawHttpAttempt {
        self.call(
            "polygon-canonical-block",
            "eth_getBlockByNumber",
            serde_json::json!([format!("0x{number:x}"), false]),
        )
        .await
    }

    async fn call(&self, endpoint_kind: &str, method: &str, params: Value) -> RawHttpAttempt {
        let observed_at = (self.clock)();
        let ordered_query = vec![
            ("rpc_method".to_owned(), method.to_owned()),
            ("rpc_params".to_owned(), params.to_string()),
        ];
        let response = match self
            .http
            .post(&self.url)
            .json(&serde_json::json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": method,
                "params": params,
            }))
            .send()
            .await
        {
            Ok(response) => response,
            Err(error) => {
                return RawHttpAttempt::TransportFailure(RawTransportFailure {
                    source_id: "polygon-receipt-rpc".to_owned(),
                    endpoint_kind: endpoint_kind.to_owned(),
                    method: "POST".to_owned(),
                    path: self.url.clone(),
                    ordered_query,
                    attempt_ordinal: 1,
                    observed_at,
                    received_at: (self.clock)(),
                    error_class: classify_reqwest_error(&error),
                    schema_version: POLYGON_RECEIPT_RPC_SCHEMA_VERSION,
                    parser_version: POLYGON_RECEIPT_RPC_PARSER_VERSION,
                    adapter_version: env!("CARGO_PKG_VERSION").to_owned(),
                });
            }
        };
        let status = response.status().as_u16();
        let mut headers = response
            .headers()
            .iter()
            .filter_map(|(name, value)| {
                value
                    .to_str()
                    .ok()
                    .map(|value| (name.as_str().to_owned(), value.to_owned()))
            })
            .collect::<Vec<_>>();
        headers.sort();
        let body = match response.bytes().await {
            Ok(body) => body.to_vec(),
            Err(_) => {
                return RawHttpAttempt::TransportFailure(RawTransportFailure {
                    source_id: "polygon-receipt-rpc".to_owned(),
                    endpoint_kind: endpoint_kind.to_owned(),
                    method: "POST".to_owned(),
                    path: self.url.clone(),
                    ordered_query,
                    attempt_ordinal: 1,
                    observed_at,
                    received_at: (self.clock)(),
                    error_class: TransportErrorClass::BodyRead,
                    schema_version: POLYGON_RECEIPT_RPC_SCHEMA_VERSION,
                    parser_version: POLYGON_RECEIPT_RPC_PARSER_VERSION,
                    adapter_version: env!("CARGO_PKG_VERSION").to_owned(),
                });
            }
        };
        RawHttpAttempt::Response(RawHttpResponse {
            source_id: "polygon-receipt-rpc".to_owned(),
            endpoint_kind: endpoint_kind.to_owned(),
            method: "POST".to_owned(),
            path: self.url.clone(),
            ordered_query,
            status,
            headers,
            body,
            attempt_ordinal: 1,
            source_at: None,
            observed_at,
            received_at: (self.clock)(),
            schema_version: POLYGON_RECEIPT_RPC_SCHEMA_VERSION,
            parser_version: POLYGON_RECEIPT_RPC_PARSER_VERSION,
            adapter_version: env!("CARGO_PKG_VERSION").to_owned(),
        })
    }
}

impl PolygonReceiptReader for PolygonReceiptRpc {
    fn chain_id(&self) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>> {
        Box::pin(PolygonReceiptRpc::chain_id(self))
    }

    fn transaction_receipt<'a>(
        &'a self,
        transaction_hash: &'a str,
    ) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + 'a>> {
        Box::pin(PolygonReceiptRpc::transaction_receipt(
            self,
            transaction_hash,
        ))
    }

    fn finalized_block(&self) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>> {
        Box::pin(PolygonReceiptRpc::finalized_block(self))
    }

    fn block_by_number(
        &self,
        number: u64,
    ) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>> {
        Box::pin(PolygonReceiptRpc::block_by_number(self, number))
    }
}

fn classify_reqwest_error(error: &reqwest::Error) -> TransportErrorClass {
    if error.is_timeout() {
        TransportErrorClass::Timeout
    } else if error.is_connect() {
        TransportErrorClass::Connect
    } else if error.is_builder() {
        TransportErrorClass::RequestBuild
    } else {
        TransportErrorClass::Other
    }
}

#[derive(Debug, thiserror::Error)]
pub enum LiveVenueAdapterError {
    #[error("V2 client construction failed: {0}")]
    Client(String),
    #[error("live market request failed: {0}")]
    MarketTransport(String),
    #[error("live market source returned HTTP {0}")]
    MarketStatus(u16),
    #[error("live market validation failed: {0}")]
    MarketValidation(String),
    #[error("source-log coordinator closed while recording live admission")]
    SourceLogClosed,
    #[error("requested outcome is not binary")]
    Outcome,
    #[error("redemption transport configuration failed: {0}")]
    Redemption(String),
}

/// Concrete per-account V2 order venue. Constructed only after the account bundle decrypts.
pub struct PolymarketLiveVenue {
    client: CanaryV2Client,
    account_binding: LiveAccountBindingAudit,
    clock: std::sync::Arc<dyn Fn() -> OffsetDateTime + Send + Sync>,
}

impl PolymarketLiveVenue {
    pub async fn from_credentials(
        credentials: &LiveAccountCredentials,
        host: &str,
    ) -> Result<Self, LiveVenueAdapterError> {
        let clob_credentials = CanaryV2Credentials {
            private_key: credentials.private_key.clone(),
            api_key: credentials.api_key.clone(),
            api_secret: credentials.api_secret.clone(),
            api_passphrase: credentials.api_passphrase.clone(),
            deposit_wallet: credentials.deposit_wallet.clone(),
        };
        #[cfg(all(test, feature = "scenario"))]
        let client = if host.starts_with("http://127.0.0.1:") {
            CanaryV2Client::new_for_scenario(clob_credentials, host, || 42).await
        } else {
            CanaryV2Client::new(clob_credentials, host).await
        };
        #[cfg(not(all(test, feature = "scenario")))]
        let client = CanaryV2Client::new(clob_credentials, host).await;
        let client = client.map_err(|error| LiveVenueAdapterError::Client(error.to_string()))?;
        // Authentication/version observations belong to the first real read, not to a later
        // unrelated operation. The composite reconciliation call captures its own responses.
        let _ = client.take_observations();
        let account_id = AccountId::new(&credentials.account_id)
            .map_err(|error| LiveVenueAdapterError::Client(error.to_string()))?;
        let custody_wallet = WalletAddress::from_hex(&credentials.deposit_wallet)
            .map_err(|error| LiveVenueAdapterError::Client(error.to_string()))?;
        let account_binding = LiveAccountBindingAudit::new(
            account_id,
            pe_execution_core::CredentialBindingIdentity {
                version: credentials.bundle_version,
                key_id: credentials.key_id.clone(),
            },
            custody_wallet,
            live_account_credential_fingerprint(credentials),
        );
        Ok(Self {
            client,
            account_binding,
            clock: std::sync::Arc::new(OffsetDateTime::now_utc),
        })
    }

    pub(crate) fn with_order_clock(
        mut self,
        clock: std::sync::Arc<dyn Fn() -> OffsetDateTime + Send + Sync>,
    ) -> Self {
        self.clock = clock;
        self
    }

    #[must_use]
    pub fn deposit_wallet(&self) -> String {
        self.client.deposit_wallet()
    }

    #[must_use]
    pub fn owner_signer(&self) -> String {
        self.client.owner_signer()
    }

    #[must_use]
    pub(crate) fn account_binding(&self) -> &LiveAccountBindingAudit {
        &self.account_binding
    }

    async fn account_state(
        &self,
        route: PolymarketBuyRoute,
    ) -> Result<LiveVenueAccountState, LiveVenueAccountReadError> {
        let deadline =
            tokio::time::Instant::now() + Duration::from_secs(RECONCILIATION_TIMEOUT_SECS);
        let (evidence, _) = self.client.account_probe_raw(deadline).await;
        let request_descriptor_hashes =
            bind_account_read_attempts(&evidence, &self.account_binding).map_err(|()| {
                account_read_error(
                    LiveAccountReadFailure::Protocol,
                    evidence.clone(),
                    Vec::new(),
                )
            })?;
        parse_account_state(
            evidence,
            route,
            request_descriptor_hashes,
            &self.account_binding,
        )
    }
}

fn bind_account_read_attempts(
    evidence: &[RawEvidence],
    binding: &LiveAccountBindingAudit,
) -> Result<Vec<String>, ()> {
    evidence
        .iter()
        .filter_map(|item| match item {
            RawEvidence::HttpResponse(response) => Some(RawHttpAttempt::Response(response.clone())),
            RawEvidence::HttpTransportFailure(failure) => {
                Some(RawHttpAttempt::TransportFailure(failure.clone()))
            }
            RawEvidence::Artifact(_) => None,
        })
        .map(|attempt| {
            let descriptor = binding.request_descriptor_for_attempt(&attempt);
            request_descriptor_hash(&descriptor).map_err(|_| ())
        })
        .collect()
}

fn live_account_credential_fingerprint(credentials: &LiveAccountCredentials) -> String {
    let mut hasher = blake3::Hasher::new();
    for component in [
        b"ordinary-live-account-read-credential-v1".as_slice(),
        credentials.private_key.as_bytes(),
        credentials.api_key.as_bytes(),
        credentials.api_secret.as_bytes(),
        credentials.api_passphrase.as_bytes(),
    ] {
        hasher.update(blake3::hash(component).as_bytes());
    }
    hasher.finalize().to_hex().to_string()
}

impl LiveOrderVenue for PolymarketLiveVenue {
    type Submission = PreparedSubmission;

    fn prepare<'a>(
        &'a self,
        request: LiveVenuePrepareRequest,
    ) -> LiveVenuePrepareFuture<'a, Self::Submission> {
        Box::pin(async move {
            let order = V2BuyRequest {
                condition_id: request.condition_id,
                outcome_id: request.outcome_id,
                token_id: request.token_id,
                limit_price: request.limit_price,
                shares: request.shares,
                maximum_collateral: request.maximum_collateral,
                tick_size: request.tick_size,
                metadata_hashes: request.metadata_hashes,
            };
            let submission = tokio::time::timeout(
                Duration::from_secs(LIVE_ORDER_REQUEST_TIMEOUT_SECS),
                async {
                    match request.buy_route {
                        Some(route) => {
                            self.client
                                .prepare_buy_for_route(order, route, (self.clock)())
                                .await
                        }
                        None => {
                            self.client
                                .prepare_buy_for_market(order, request.neg_risk)
                                .await
                        }
                    }
                },
            )
            .await
            .map_err(|_| LiveVenuePreparationError::Venue)?
            .map_err(|_| LiveVenuePreparationError::Venue)?;
            Ok(LiveVenuePrepared::new(
                submission.prepared().clone(),
                submission,
            ))
        })
    }

    fn post_once<'a>(
        &'a self,
        submission: Self::Submission,
        wall_clock_deadline: Option<OffsetDateTime>,
    ) -> LivePostFuture<'a> {
        Box::pin(async move {
            let observed_at = OffsetDateTime::now_utc();
            match tokio::time::timeout(
                Duration::from_secs(LIVE_ORDER_REQUEST_TIMEOUT_SECS),
                self.client
                    .post_order_once_with_deadline(submission, wall_clock_deadline),
            )
            .await
            {
                Ok(result) => result,
                Err(_) => Err(RawTransportFailure {
                    source_id: "polymarket-clob-v2".to_owned(),
                    endpoint_kind: "order-post".to_owned(),
                    method: "POST".to_owned(),
                    path: "/order".to_owned(),
                    ordered_query: Vec::new(),
                    attempt_ordinal: 1,
                    observed_at,
                    received_at: OffsetDateTime::now_utc(),
                    error_class: TransportErrorClass::Timeout,
                    schema_version: 1,
                    parser_version: 1,
                    adapter_version: pe_venue_polymarket::SDK_VERSION.to_owned(),
                }),
            }
        })
    }

    fn classify_post_response(
        &self,
        response: &RawHttpResponse,
    ) -> Result<LivePostClassification, LivePostParseError> {
        classify_order_post_response(response)
    }

    fn reconcile_and_cancel_by_order_hash<'a>(
        &'a self,
        order_hash: &'a str,
    ) -> LiveReconciliationFuture<'a> {
        Box::pin(async move {
            let deadline =
                tokio::time::Instant::now() + Duration::from_secs(RECONCILIATION_TIMEOUT_SECS);
            let (raw, protocol_failure) = self
                .client
                .clob_reconciliation_raw(Some(order_hash), deadline)
                .await;
            if protocol_failure.is_some()
                || raw
                    .iter()
                    .any(|item| matches!(item, RawEvidence::HttpTransportFailure(_)))
            {
                return Err(LiveVenueReconciliationError {
                    evidence: raw.into_iter().filter_map(raw_attempt).collect(),
                });
            }
            let mut evidence = raw
                .iter()
                .cloned()
                .filter_map(raw_attempt)
                .collect::<Vec<_>>();
            let outcome = classify_reconciliation(&raw, order_hash).map_err(|_| {
                LiveVenueReconciliationError {
                    evidence: evidence.clone(),
                }
            })?;
            if let ReconciliationClassification::Cancel { order_id } = outcome {
                let observed_at = OffsetDateTime::now_utc();
                match tokio::time::timeout(
                    Duration::from_secs(LIVE_ORDER_REQUEST_TIMEOUT_SECS),
                    self.client.cancel_order_once(&order_id),
                )
                .await
                {
                    Ok(Ok(response)) if (200..300).contains(&response.status) => {
                        evidence.push(RawHttpAttempt::Response(response));
                        return Ok(LiveVenueReconciliation {
                            outcome: LiveVenueReconciledOutcome::Killed {
                                venue_order_id: Some(order_id),
                            },
                            evidence,
                        });
                    }
                    Ok(Ok(response)) => evidence.push(RawHttpAttempt::Response(response)),
                    Ok(Err(failure)) => evidence.push(RawHttpAttempt::TransportFailure(failure)),
                    Err(_) => {
                        evidence.push(RawHttpAttempt::TransportFailure(RawTransportFailure {
                            source_id: "polymarket-clob-v2".to_owned(),
                            endpoint_kind: "order-cancel".to_owned(),
                            method: "DELETE".to_owned(),
                            path: "/order".to_owned(),
                            ordered_query: Vec::new(),
                            attempt_ordinal: 1,
                            observed_at,
                            received_at: OffsetDateTime::now_utc(),
                            error_class: TransportErrorClass::Timeout,
                            schema_version: 1,
                            parser_version: 1,
                            adapter_version: pe_venue_polymarket::SDK_VERSION.to_owned(),
                        }))
                    }
                }
                return Ok(LiveVenueReconciliation {
                    outcome: LiveVenueReconciledOutcome::Ambiguous {
                        kind: LiveOrderAmbiguityKind::ReconciliationPending,
                    },
                    evidence,
                });
            }
            Ok(LiveVenueReconciliation {
                outcome: outcome.into_venue_outcome(),
                evidence,
            })
        })
    }

    fn read_balance_and_allowance<'a>(&'a self, neg_risk: bool) -> LiveAccountStateFuture<'a> {
        self.read_balance_and_allowance_for_route(PolymarketBuyRoute::ctf(neg_risk))
    }

    fn read_balance_and_allowance_for_route(
        &self,
        route: PolymarketBuyRoute,
    ) -> LiveAccountStateFuture<'_> {
        Box::pin(self.account_state(route))
    }
}

fn classify_order_post_response(
    response: &RawHttpResponse,
) -> Result<LivePostClassification, LivePostParseError> {
    let parsed = CanaryV2Client::parse_post_response(response)
        .map_err(|_| LivePostParseError::InvalidResponse)?;
    if parsed.success {
        if parsed.order_id.trim().is_empty()
            || parsed.making_amount <= Decimal::ZERO
            || parsed.taking_amount <= Decimal::ZERO
            || parsed
                .making_amount
                .checked_div(parsed.taking_amount)
                .and_then(|price| Price::new(price).ok())
                .is_none()
        {
            return Err(LivePostParseError::InvalidResponse);
        }
        return Ok(LivePostClassification::Matched {
            venue_order_id: parsed.order_id,
            executed: LiveExecutedAmounts {
                making_amount: parsed.making_amount,
                taking_amount: parsed.taking_amount,
            },
            transaction_hashes: post_transaction_hashes(response)?,
        });
    }
    if parsed.definitive && parsed.order_id.trim().is_empty() {
        return Ok(LivePostClassification::Rejected {
            venue_order_id: None,
        });
    }
    // A returned order identity must be looked up and, if still live, cancelled. A
    // contradictory/nonterminal FOK response is likewise ambiguous until that pass.
    Ok(LivePostClassification::Ambiguous {
        kind: LiveOrderAmbiguityKind::UnexpectedResponse,
    })
}

fn post_transaction_hashes(response: &RawHttpResponse) -> Result<Vec<String>, LivePostParseError> {
    let value: Value =
        serde_json::from_slice(&response.body).map_err(|_| LivePostParseError::InvalidResponse)?;
    let hashes = value.get("transactionHashes");
    let Some(hashes) = hashes else {
        return Ok(Vec::new());
    };
    let hashes = hashes
        .as_array()
        .ok_or(LivePostParseError::InvalidResponse)?;
    let mut canonical = BTreeSet::new();
    for value in hashes {
        let raw = value.as_str().ok_or(LivePostParseError::InvalidResponse)?;
        if raw.trim().is_empty()
            || raw
                .trim_start_matches("0x")
                .bytes()
                .all(|byte| byte == b'0')
        {
            continue;
        }
        let hash =
            canonical_nonzero_transaction_hash(raw).ok_or(LivePostParseError::InvalidResponse)?;
        canonical.insert(hash);
    }
    Ok(canonical.into_iter().collect())
}

enum ReconciliationClassification {
    Matched {
        venue_order_id: String,
        transaction_hashes: Vec<String>,
    },
    Killed(Option<String>),
    Rejected(Option<String>),
    Cancel {
        order_id: String,
    },
    Ambiguous,
}

impl ReconciliationClassification {
    fn into_venue_outcome(self) -> LiveVenueReconciledOutcome {
        match self {
            Self::Matched {
                venue_order_id,
                transaction_hashes,
            } => LiveVenueReconciledOutcome::Matched {
                venue_order_id,
                transaction_hashes,
            },
            Self::Killed(venue_order_id) => LiveVenueReconciledOutcome::Killed { venue_order_id },
            Self::Rejected(venue_order_id) => {
                LiveVenueReconciledOutcome::Rejected { venue_order_id }
            }
            Self::Cancel { .. } | Self::Ambiguous => LiveVenueReconciledOutcome::Ambiguous {
                kind: LiveOrderAmbiguityKind::ReconciliationPending,
            },
        }
    }
}

fn classify_reconciliation(
    evidence: &[RawEvidence],
    order_hash: &str,
) -> Result<ReconciliationClassification, ()> {
    let matching_trades = evidence
        .iter()
        .flat_map(|item| match item {
            RawEvidence::HttpResponse(response) if response.endpoint_kind == "trades-page" => {
                response_json(response)
                    .ok()
                    .and_then(|value| page_rows(&value).ok().map(|rows| rows.to_vec()))
                    .unwrap_or_default()
                    .into_iter()
                    .filter(|trade| trade_matches_order(trade, order_hash))
                    .collect::<Vec<_>>()
            }
            RawEvidence::HttpResponse(_)
            | RawEvidence::HttpTransportFailure(_)
            | RawEvidence::Artifact(_) => Vec::new(),
        })
        .collect::<Vec<_>>();
    if !matching_trades.is_empty() {
        let venue_order_id = matching_trades
            .iter()
            .find_map(|trade| {
                trade
                    .get("taker_order_id")
                    .or_else(|| trade.get("takerOrderId"))
                    .and_then(Value::as_str)
                    .filter(|value| !value.trim().is_empty())
            })
            .unwrap_or(order_hash)
            .to_owned();
        let mut transaction_hashes = BTreeSet::new();
        for trade in &matching_trades {
            let Some(raw) = trade.get("transaction_hash").and_then(Value::as_str) else {
                continue;
            };
            if raw.trim().is_empty()
                || raw
                    .trim_start_matches("0x")
                    .bytes()
                    .all(|byte| byte == b'0')
            {
                continue;
            }
            transaction_hashes.insert(canonical_nonzero_transaction_hash(raw).ok_or(())?);
        }
        return Ok(ReconciliationClassification::Matched {
            venue_order_id,
            transaction_hashes: transaction_hashes.into_iter().collect(),
        });
    }

    let exact = evidence.iter().find_map(|item| match item {
        RawEvidence::HttpResponse(response) if response.endpoint_kind == "exact-order" => {
            Some(response)
        }
        RawEvidence::HttpResponse(_)
        | RawEvidence::HttpTransportFailure(_)
        | RawEvidence::Artifact(_) => None,
    });
    let exact = exact.ok_or(())?;
    if exact.status == 404 {
        return Ok(ReconciliationClassification::Killed(None));
    }
    let value = response_json(exact)?;
    let order_id = value
        .get("id")
        .or_else(|| value.get("order_id"))
        .or_else(|| value.get("orderID"))
        .and_then(Value::as_str)
        .filter(|value| !value.trim().is_empty())
        .unwrap_or(order_hash)
        .to_owned();
    let status = value
        .get("status")
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_ascii_uppercase();
    if matches!(status.as_str(), "MATCHED" | "FILLED") {
        return Ok(ReconciliationClassification::Matched {
            venue_order_id: order_id,
            transaction_hashes: Vec::new(),
        });
    }
    if matches!(
        status.as_str(),
        "CANCELED" | "CANCELLED" | "EXPIRED" | "UNMATCHED"
    ) {
        return Ok(ReconciliationClassification::Killed(Some(order_id)));
    }
    if matches!(status.as_str(), "REJECTED" | "INVALID") {
        return Ok(ReconciliationClassification::Rejected(Some(order_id)));
    }
    if status.is_empty() || matches!(status.as_str(), "LIVE" | "OPEN" | "DELAYED") {
        return Ok(ReconciliationClassification::Cancel { order_id });
    }
    Ok(ReconciliationClassification::Ambiguous)
}

fn canonical_nonzero_transaction_hash(value: &str) -> Option<String> {
    let digits = value.strip_prefix("0x")?;
    if digits.len() != 64
        || !digits.bytes().all(|byte| byte.is_ascii_hexdigit())
        || digits.bytes().all(|byte| byte == b'0')
    {
        return None;
    }
    Some(format!("0x{}", digits.to_ascii_lowercase()))
}

fn parse_account_state(
    evidence: Vec<RawEvidence>,
    route: PolymarketBuyRoute,
    request_descriptor_hashes: Vec<String>,
    binding: &LiveAccountBindingAudit,
) -> Result<LiveVenueAccountState, LiveVenueAccountReadError> {
    let selected_spender = pe_venue_polymarket::buy_exchange(route).to_string();
    let attempts = evidence
        .iter()
        .cloned()
        .filter_map(raw_attempt)
        .collect::<Vec<_>>();
    match classify_live_account_responses(
        &attempts,
        &selected_spender,
        &request_descriptor_hashes,
        None,
        binding,
    ) {
        Ok(LiveAccountResponseClassification::State(state)) => Ok(state),
        Ok(LiveAccountResponseClassification::ReadFailure(error)) => Err(error),
        Err(_) => Err(LiveVenueAccountReadError {
            kind: LiveAccountReadFailure::Protocol,
            evidence: attempts,
            request_descriptor_hashes,
        }),
    }
}

fn account_read_error(
    kind: LiveAccountReadFailure,
    evidence: Vec<RawEvidence>,
    request_descriptor_hashes: Vec<String>,
) -> LiveVenueAccountReadError {
    LiveVenueAccountReadError {
        kind,
        evidence: evidence.into_iter().filter_map(raw_attempt).collect(),
        request_descriptor_hashes,
    }
}

fn raw_attempt(item: RawEvidence) -> Option<RawHttpAttempt> {
    match item {
        RawEvidence::HttpResponse(response) => Some(RawHttpAttempt::Response(response)),
        RawEvidence::HttpTransportFailure(failure) => {
            Some(RawHttpAttempt::TransportFailure(failure))
        }
        RawEvidence::Artifact(_) => None,
    }
}

fn response_json(response: &RawHttpResponse) -> Result<Value, ()> {
    if !(200..300).contains(&response.status) {
        return Err(());
    }
    serde_json::from_slice(&response.body).map_err(|_| ())
}

fn page_rows(value: &Value) -> Result<&[Value], ()> {
    value
        .get("data")
        .and_then(Value::as_array)
        .map(Vec::as_slice)
        .ok_or(())
}

fn trade_matches_order(trade: &Value, order_id: &str) -> bool {
    trade
        .get("taker_order_id")
        .or_else(|| trade.get("takerOrderId"))
        .and_then(Value::as_str)
        .is_some_and(|candidate| candidate.eq_ignore_ascii_case(order_id))
        || trade
            .get("maker_orders")
            .or_else(|| trade.get("makerOrders"))
            .and_then(Value::as_array)
            .is_some_and(|orders| {
                orders.iter().any(|order| {
                    order
                        .get("order_id")
                        .or_else(|| order.get("orderId"))
                        .and_then(Value::as_str)
                        .is_some_and(|candidate| candidate.eq_ignore_ascii_case(order_id))
                })
            })
}

/// Applies the compact CLOB market rules to validated long-market evidence: minimum order size and
/// neg-risk must agree, and the tick reconciles as in source admission (#881), with the admitted
/// tick written back. Admission and source-backed replay share it so both apply one rule.
pub(crate) fn reconcile_compact_rules(
    market: &mut LiveMarketEvidence,
    compact: &CompactMarketEvidence,
) -> bool {
    let Some(tick) = reconcile_tick(market.minimum_tick_size, compact.minimum_tick_size) else {
        return false;
    };
    if compact.minimum_order_size != market.minimum_order_size
        || compact.neg_risk != market.neg_risk
        || market
            .live_ordered_outcomes
            .as_ref()
            .is_some_and(|outcomes| outcomes != &compact.ordered_outcomes)
    {
        return false;
    }
    market.minimum_tick_size = tick;
    true
}

/// Fresh two-source market-admission builder for one condition.
#[derive(Clone)]
pub struct LiveAdmissionBuilder {
    client: reqwest::Client,
    gamma_base_url: String,
    clob_base_url: String,
    source_log: SourceLogHandle,
    #[cfg(any(test, feature = "scenario"))]
    clock: Option<std::sync::Arc<dyn Fn() -> OffsetDateTime + Send + Sync>>,
}

enum AdmissionMarketPolicy {
    HistoricalPaper,
    CurrentPaper,
    OrdinaryLive,
}

impl LiveAdmissionBuilder {
    pub fn new(
        client: reqwest::Client,
        gamma_base_url: impl Into<String>,
        clob_base_url: impl Into<String>,
        source_log: SourceLogHandle,
    ) -> Self {
        Self {
            client,
            gamma_base_url: gamma_base_url.into().trim_end_matches('/').to_owned(),
            clob_base_url: clob_base_url.into().trim_end_matches('/').to_owned(),
            source_log,
            #[cfg(any(test, feature = "scenario"))]
            clock: None,
        }
    }

    pub async fn build(
        &self,
        condition_id: &pe_core_types::PolymarketConditionId,
        now: OffsetDateTime,
    ) -> Result<LiveAdmissionArtifact, LiveVenueAdapterError> {
        self.build_with_policy(condition_id, now, AdmissionMarketPolicy::HistoricalPaper)
            .await
    }

    pub async fn build_paper(
        &self,
        condition_id: &pe_core_types::PolymarketConditionId,
        now: OffsetDateTime,
    ) -> Result<LiveAdmissionArtifact, LiveVenueAdapterError> {
        self.build_with_policy(condition_id, now, AdmissionMarketPolicy::CurrentPaper)
            .await
    }

    pub async fn build_for_live(
        &self,
        condition_id: &pe_core_types::PolymarketConditionId,
        now: OffsetDateTime,
    ) -> Result<LiveAdmissionArtifact, LiveVenueAdapterError> {
        self.build_with_policy(condition_id, now, AdmissionMarketPolicy::OrdinaryLive)
            .await
    }

    async fn build_with_policy(
        &self,
        condition_id: &pe_core_types::PolymarketConditionId,
        now: OffsetDateTime,
        policy: AdmissionMarketPolicy,
    ) -> Result<LiveAdmissionArtifact, LiveVenueAdapterError> {
        let gamma_url = format!(
            "{}/markets?condition_ids={}&limit={GAMMA_BATCH_LIMIT_PARAM}&include_tag=true",
            self.gamma_base_url, condition_id.0
        );
        let clob_url = format!("{}/markets/{}", self.clob_base_url, condition_id.0);
        let compact_url = format!("{}/clob-markets/{}", self.clob_base_url, condition_id.0);
        let (gamma, clob_long, clob_compact) = tokio::join!(
            self.fetch_and_record(
                &gamma_url,
                GAMMA_MARKETS_SOURCE_ID,
                GAMMA_MARKETS_SCHEMA_VERSION,
                GAMMA_MARKETS_PARSER_VERSION,
            ),
            self.fetch_and_record(
                &clob_url,
                CLOB_LONG_MARKET_SOURCE_ID,
                LIVE_MARKET_SCHEMA_VERSION,
                LIVE_MARKET_PARSER_VERSION,
            ),
            self.fetch_and_record(
                &compact_url,
                CLOB_COMPACT_MARKET_SOURCE_ID,
                LIVE_MARKET_SCHEMA_VERSION,
                LIVE_MARKET_PARSER_VERSION,
            ),
        );
        let (gamma_raw, gamma_receipt, gamma_received_at) = gamma?;
        let (clob_raw, clob_long_receipt, clob_long_received_at) = clob_long?;
        let validator = match policy {
            AdmissionMarketPolicy::HistoricalPaper => validate_live_market,
            AdmissionMarketPolicy::CurrentPaper => validate_paper_market,
            AdmissionMarketPolicy::OrdinaryLive => validate_live_protocol_market,
        };
        let mut market = validator(
            &gamma_raw,
            &clob_raw,
            condition_id,
            now.unix_timestamp(),
            LIVE_MARKET_FRESHNESS_SECS,
        )
        .map_err(|error| LiveVenueAdapterError::MarketValidation(error.to_string()))?;
        market.observed_at_unix = gamma_received_at
            .max(clob_long_received_at)
            .unix_timestamp();
        let (compact_raw, clob_compact_receipt, _compact_received_at) = clob_compact?;
        if let Some(route) = market.buy_route {
            corroborate_clob_version(&compact_raw, true, route)
                .map_err(|error| LiveVenueAdapterError::MarketValidation(error.to_string()))?;
        }
        let compact = parse_compact_market(
            &compact_raw,
            condition_id,
            &market.ordered_outcome_token_ids,
        )
        .map_err(|error| LiveVenueAdapterError::MarketValidation(error.to_string()))?;
        if !reconcile_compact_rules(&mut market, &compact) {
            return Err(LiveVenueAdapterError::MarketValidation(
                "compact and long CLOB market rules disagree".to_owned(),
            ));
        }
        // Both validators require active=true, closed=false evidence from both payloads, so
        // the entry settlement is unresolved; resolved/ambiguous evidence was rejected above.
        let settlement = VenueSettlementRecord {
            schema_version: VENUE_SETTLEMENT_SCHEMA_VERSION,
            condition_id: condition_id.clone(),
            status: VenueResolutionStatus::Unresolved,
            raw_evidence_hash: blake3::hash(&clob_raw).to_hex().to_string(),
            source_timestamp_unix: None,
            observed_at_unix: clob_long_received_at.unix_timestamp(),
            parser_version: 1,
            freshness_window_secs: LIVE_MARKET_FRESHNESS_SECS,
        };
        Ok(LiveAdmissionArtifact {
            market,
            settlement,
            fee_schedule: compact.fee_schedule,
            receipts: AdmissionReceipts {
                gamma: gamma_receipt,
                clob_long: clob_long_receipt,
                clob_compact: clob_compact_receipt,
            },
        })
    }

    async fn fetch_and_record(
        &self,
        url: &str,
        source_id: &str,
        schema_version: u32,
        parser_version: u32,
    ) -> Result<(Vec<u8>, pe_event_log::AppendReceipt, OffsetDateTime), LiveVenueAdapterError> {
        let response = self
            .client
            .get(url)
            .timeout(Duration::from_secs(MARKET_REQUEST_TIMEOUT_SECS))
            .send()
            .await
            .map_err(|error| LiveVenueAdapterError::MarketTransport(error.to_string()))?;
        let status = response.status();
        let body = response
            .bytes()
            .await
            .map(|bytes| bytes.to_vec())
            .map_err(|error| LiveVenueAdapterError::MarketTransport(error.to_string()))?;
        #[cfg(any(test, feature = "scenario"))]
        let received_at = self
            .clock
            .as_ref()
            .map_or_else(OffsetDateTime::now_utc, |clock| clock());
        #[cfg(not(any(test, feature = "scenario")))]
        let received_at = OffsetDateTime::now_utc();
        let receipt = self
            .source_log
            .append(EnvelopeIn {
                source_id: SourceId(source_id.to_owned()),
                schema_version,
                parser_version,
                observed_at: SourceTimestamp(received_at),
                received_at: ReceivedAt(received_at),
                content_type: ContentType::Json,
                payload: body.clone(),
            })
            .await
            .map_err(|SourceLogHandleError::Closed| LiveVenueAdapterError::SourceLogClosed)?;
        if !status.is_success() {
            return Err(LiveVenueAdapterError::MarketStatus(status.as_u16()));
        }
        Ok((body, receipt, received_at))
    }

    /// Fixed receipt clock for deterministic admission and financial replay scenarios.
    #[cfg(any(test, feature = "scenario"))]
    #[must_use]
    pub fn with_clock(
        mut self,
        clock: std::sync::Arc<dyn Fn() -> OffsetDateTime + Send + Sync>,
    ) -> Self {
        self.clock = Some(clock);
        self
    }
}

/// One per-account Relayer adapter. Submission delegates to the venue client; recovery polls the
/// exported transaction path because `RelayerTransportClient` has no public by-id query.
pub struct LiveRedemptionAdapter {
    transport: RelayerTransportClient,
    http: reqwest::Client,
    base_url: String,
    credentials: RelayerApiKeyCredentials,
}

impl LiveRedemptionAdapter {
    pub(crate) fn relayer(&self) -> &RelayerTransportClient {
        &self.transport
    }

    pub fn new(
        credentials: RelayerApiKeyCredentials,
        base_url: &str,
        policy: RelayerPollPolicy,
    ) -> Result<Self, LiveVenueAdapterError> {
        let transport = RelayerTransportClient::new(
            base_url,
            RelayerCredentials::RelayerApiKey(credentials.clone()),
            policy.clone(),
        )
        .map_err(|error| LiveVenueAdapterError::Redemption(error.to_string()))?;
        let http = reqwest::Client::builder()
            .timeout(policy.request_timeout)
            .build()
            .map_err(|error| LiveVenueAdapterError::Redemption(error.to_string()))?;
        Ok(Self {
            transport,
            http,
            base_url: base_url.trim_end_matches('/').to_owned(),
            credentials,
        })
    }

    pub fn submission_body_hash(
        &self,
        request: &SignedRedemptionRequest,
        request_timestamp_unix: i64,
    ) -> Result<String, LiveVenueAdapterError> {
        self.transport
            .build_submission_at(request, request_timestamp_unix)
            .map(|submission| submission.body_hash)
            .map_err(|error| LiveVenueAdapterError::Redemption(error.to_string()))
    }

    async fn status(
        &self,
        transaction_id: &str,
    ) -> Result<RedemptionStatusObservation, RedemptionStatusReadError> {
        if transaction_id.is_empty()
            || !transaction_id
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'-')
        {
            return Err(RedemptionStatusReadError {
                evidence: Vec::new(),
            });
        }
        let path = format!("{RELAYER_DEPOSIT_WALLET_TRANSACTION_PATH_PREFIX}{transaction_id}");
        let observed_at = OffsetDateTime::now_utc();
        let response = self
            .http
            .get(format!("{}{}", self.base_url, path))
            .header("RELAYER_API_KEY", &self.credentials.api_key)
            .header("RELAYER_API_KEY_ADDRESS", &self.credentials.address)
            .send()
            .await
            .map_err(|_| RedemptionStatusReadError {
                evidence: vec![RawHttpAttempt::TransportFailure(RawTransportFailure {
                    source_id: "polymarket-relayer-v2".to_owned(),
                    endpoint_kind: "redemption-status".to_owned(),
                    method: "GET".to_owned(),
                    path: path.clone(),
                    ordered_query: Vec::new(),
                    attempt_ordinal: 1,
                    observed_at,
                    received_at: OffsetDateTime::now_utc(),
                    error_class: TransportErrorClass::Connect,
                    schema_version: REDEMPTION_SCHEMA_VERSION,
                    parser_version: REDEMPTION_PARSER_VERSION,
                    adapter_version: REDEMPTION_ADAPTER_VERSION.to_owned(),
                })],
            })?;
        let status = response.status().as_u16();
        let body = response
            .bytes()
            .await
            .map_err(|_| RedemptionStatusReadError {
                evidence: Vec::new(),
            })?
            .to_vec();
        let raw = RawHttpResponse {
            source_id: "polymarket-relayer-v2".to_owned(),
            endpoint_kind: "redemption-status".to_owned(),
            method: "GET".to_owned(),
            path,
            ordered_query: Vec::new(),
            status,
            headers: Vec::new(),
            body: body.clone(),
            attempt_ordinal: 1,
            source_at: None,
            observed_at,
            received_at: OffsetDateTime::now_utc(),
            schema_version: REDEMPTION_SCHEMA_VERSION,
            parser_version: REDEMPTION_PARSER_VERSION,
            adapter_version: REDEMPTION_ADAPTER_VERSION.to_owned(),
        };
        let evidence = vec![RawHttpAttempt::Response(raw)];
        if !(200..300).contains(&status) {
            return Ok(RedemptionStatusObservation::Ambiguous { evidence });
        }
        let value: Value =
            serde_json::from_slice(&body).map_err(|_| RedemptionStatusReadError {
                evidence: evidence.clone(),
            })?;
        let value = match value {
            Value::Array(mut rows) if rows.len() == 1 => rows.remove(0),
            Value::Array(_) => {
                return Ok(RedemptionStatusObservation::Ambiguous { evidence });
            }
            value => value,
        };
        let parsed: RelayerStatusBody =
            serde_json::from_value(value).map_err(|_| RedemptionStatusReadError {
                evidence: evidence.clone(),
            })?;
        if !parsed.transaction_id.eq_ignore_ascii_case(transaction_id) {
            return Ok(RedemptionStatusObservation::Ambiguous { evidence });
        }
        match parsed.state.as_str() {
            "STATE_CONFIRMED" => parsed
                .transaction_hash
                .filter(|hash| !hash.trim().is_empty())
                .map(|transaction_hash| RedemptionStatusObservation::Confirmed {
                    transaction_hash,
                    evidence: evidence.clone(),
                })
                .ok_or(RedemptionStatusReadError { evidence }),
            "STATE_INVALID" | "STATE_FAILED" => {
                Ok(RedemptionStatusObservation::TerminalFailure { evidence })
            }
            "STATE_NEW" | "STATE_EXECUTED" | "STATE_MINED" => {
                Ok(RedemptionStatusObservation::Pending { evidence })
            }
            _ => Ok(RedemptionStatusObservation::Ambiguous { evidence }),
        }
    }
}

#[derive(Deserialize)]
struct RelayerStatusBody {
    #[serde(
        rename = "transactionID",
        alias = "transactionId",
        alias = "transaction_id"
    )]
    transaction_id: String,
    #[serde(default, rename = "transactionHash", alias = "transaction_hash")]
    transaction_hash: Option<String>,
    state: String,
}

impl RedemptionTransport for LiveRedemptionAdapter {
    fn fetch_nonce<'a>(
        &'a self,
        signer_address: &'a str,
        custody: CustodyKind,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<pe_venue_polymarket::RelayerNonce, RedemptionTransportError>>
                + Send
                + 'a,
        >,
    > {
        if custody != CustodyKind::DepositWallet {
            return Box::pin(async move { Err(UnsupportedCustody { custody }.into()) });
        }
        self.transport.fetch_nonce(signer_address, custody)
    }

    fn submit_and_confirm<'a>(
        &'a self,
        request: &'a SignedRedemptionRequest,
    ) -> Pin<
        Box<
            dyn Future<
                    Output = Result<
                        pe_venue_polymarket::ConfirmedRedemption,
                        RedemptionTransportError,
                    >,
                > + Send
                + 'a,
        >,
    > {
        if request.custody != CustodyKind::DepositWallet {
            return Box::pin(async move {
                Err(UnsupportedCustody {
                    custody: request.custody,
                }
                .into())
            });
        }
        self.transport.submit_and_confirm(request)
    }
}

impl RedemptionStatusReader for LiveRedemptionAdapter {
    fn reconcile_transaction<'a>(
        &'a self,
        transaction_id: &'a str,
    ) -> Pin<
        Box<
            dyn Future<Output = Result<RedemptionStatusObservation, RedemptionStatusReadError>>
                + Send
                + 'a,
        >,
    > {
        Box::pin(async move { self.status(transaction_id).await })
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use axum::Router;
    use axum::http::{StatusCode, Uri};
    use axum::response::{IntoResponse, Response};
    use axum::routing::get;
    use pe_core_types::CollateralAmount;
    use pe_event_log::Reader;
    use rust_decimal_macros::dec;
    use serde_json::json;

    use super::*;
    use crate::clob_book::ClobBookFetcher as _;

    const ADMISSION_CONDITION: &str =
        "0x4c27acaae6b9528e6121c226f0c7e253073c0ecdee87eed1bca5b2fe4028e6ee";

    fn keep_paused_clock_busy() -> tokio::task::JoinHandle<()> {
        // Keep loopback I/O from automatically advancing the paused clock to a request timeout.
        tokio::spawn(async {
            loop {
                tokio::task::yield_now().await;
            }
        })
    }

    fn relayer_credentials() -> RelayerApiKeyCredentials {
        RelayerApiKeyCredentials {
            api_key: "test-relayer-key".to_owned(),
            address: "0x1111111111111111111111111111111111111111".to_owned(),
        }
    }

    fn relayer_policy() -> RelayerPollPolicy {
        RelayerPollPolicy {
            request_timeout: Duration::from_secs(5),
            poll_interval: Duration::ZERO,
            maximum_polls: 1,
        }
    }

    async fn relayer_status_fixture(
        axum::extract::State((body, requests)): axum::extract::State<(
            Value,
            tokio::sync::mpsc::Sender<Uri>,
        )>,
        headers: axum::http::HeaderMap,
        uri: Uri,
    ) -> axum::Json<Value> {
        assert_eq!(headers["RELAYER_API_KEY"], "test-relayer-key");
        assert_eq!(
            headers["RELAYER_API_KEY_ADDRESS"],
            relayer_credentials().address
        );
        requests.send(uri).await.unwrap();
        axum::Json(body)
    }

    async fn start_relayer_status(
        body: Value,
    ) -> (
        String,
        tokio::sync::mpsc::Receiver<Uri>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (requests, receiver) = tokio::sync::mpsc::channel(8);
        let app = Router::new()
            .fallback(relayer_status_fixture)
            .with_state((body, requests));
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (base, receiver, server)
    }

    #[tokio::test(start_paused = true)]
    async fn relayer_status_body_accepts_camel_and_snake_case() {
        for body in [
            json!({"transactionID": "tx-1", "transactionHash": "0xhash", "state": "STATE_CONFIRMED"}),
            json!({"transactionId": "tx-1", "transactionHash": "0xhash", "state": "STATE_CONFIRMED"}),
            json!({"transaction_id": "tx-1", "transaction_hash": "0xhash", "state": "STATE_CONFIRMED"}),
        ] {
            let parsed: RelayerStatusBody = serde_json::from_value(body).unwrap();
            assert_eq!(parsed.transaction_id, "tx-1");
            assert_eq!(parsed.transaction_hash.as_deref(), Some("0xhash"));
            assert_eq!(parsed.state, "STATE_CONFIRMED");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn deposit_wallet_status_confirms_camel_and_snake_case() {
        let clock_guard = keep_paused_clock_busy();
        for body in [
            json!({"transactionID": "tx-1", "transactionHash": "0xhash", "state": "STATE_CONFIRMED"}),
            json!({"transaction_id": "tx-1", "transaction_hash": "0xhash", "state": "STATE_CONFIRMED"}),
        ] {
            let (base, mut requests, server) = start_relayer_status(body).await;
            let adapter = LiveRedemptionAdapter::new(
                relayer_credentials(),
                &format!("{base}/"),
                relayer_policy(),
            )
            .unwrap();
            let observation = adapter.reconcile_transaction("tx-1").await.unwrap();
            let RedemptionStatusObservation::Confirmed {
                transaction_hash,
                evidence,
            } = observation
            else {
                unreachable!("confirmed status expected");
            };
            assert_eq!(transaction_hash, "0xhash");
            let path = format!("{RELAYER_DEPOSIT_WALLET_TRANSACTION_PATH_PREFIX}tx-1");
            let uri = requests.recv().await.unwrap();
            assert_eq!(uri.path(), path);
            assert_eq!(uri.query(), None);
            assert!(matches!(
                evidence.as_slice(),
                [RawHttpAttempt::Response(response)]
                    if response.path == path && response.ordered_query.is_empty()
            ));
            server.abort();
        }
        clock_guard.abort();
    }

    #[tokio::test(start_paused = true)]
    async fn redemption_rejects_unsupported_custody_without_requests() {
        let (base, mut requests, server) = start_relayer_status(json!({})).await;
        let credentials = relayer_credentials();
        let adapter =
            LiveRedemptionAdapter::new(credentials.clone(), &base, relayer_policy()).unwrap();
        for custody in [CustodyKind::Proxy, CustodyKind::Safe, CustodyKind::Eoa] {
            assert!(matches!(
                adapter.fetch_nonce(&credentials.address, custody).await,
                Err(RedemptionTransportError::UnsupportedCustody(error)) if error.custody == custody
            ));
            let request = SignedRedemptionRequest {
                call: pe_venue_polymarket::build_redemption_call(
                    pe_core_types::PolymarketConditionId(ADMISSION_CONDITION.to_owned()),
                    false,
                )
                .unwrap(),
                custody,
                signer_address: credentials.address.clone(),
                custody_wallet: credentials.address.clone(),
                nonce: "1".to_owned(),
                signature: "0x01".to_owned(),
                deadline_unix: Some(2_000_000_000),
                signature_params: None,
                metadata: String::new(),
            };
            assert!(matches!(
                adapter.submit_and_confirm(&request).await,
                Err(RedemptionTransportError::UnsupportedCustody(error)) if error.custody == custody
            ));
        }
        assert!(matches!(
            requests.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        server.abort();
    }

    #[cfg(feature = "scenario")]
    mod order_timeouts {
        use std::sync::{Arc, Mutex};

        use axum::extract::State;
        use axum::http::Method;
        use pe_core_types::{OutcomeId, PolymarketConditionId, PolymarketTokenId, ShareAmount};

        use super::*;

        #[derive(Clone)]
        struct OrderServer {
            silent_method: Method,
            silent_path: &'static str,
            started: tokio::sync::mpsc::Sender<()>,
            requests: Arc<Mutex<Vec<(Method, String)>>>,
        }

        async fn order_response(
            State(state): State<OrderServer>,
            method: Method,
            uri: Uri,
        ) -> Response {
            state
                .requests
                .lock()
                .unwrap()
                .push((method.clone(), uri.path().to_owned()));
            if method == state.silent_method && uri.path() == state.silent_path {
                state.started.send(()).await.unwrap();
                return std::future::pending().await;
            }
            let body = match uri.path() {
                "/version" => json!({"version": 2}),
                "/api/geoblock" => json!({"blocked": false, "country": "US"}),
                "/auth/ban-status/closed-only" => json!({"closed_only": false}),
                "/balance-allowance" => json!({"balance": "400000000", "allowances": {}}),
                "/data/orders" | "/data/trades" => json!({"data": [], "next_cursor": "LTE="}),
                path if path.starts_with("/data/order/") => {
                    json!({"id": "venue-order", "status": "LIVE"})
                }
                _ => return StatusCode::NOT_FOUND.into_response(),
            };
            axum::Json(body).into_response()
        }

        async fn start_order_server(
            silent_method: Method,
            silent_path: &'static str,
        ) -> (
            PolymarketLiveVenue,
            OrderServer,
            tokio::sync::mpsc::Receiver<()>,
            tokio::task::JoinHandle<()>,
        ) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let (started, receiver) = tokio::sync::mpsc::channel(1);
            let state = OrderServer {
                silent_method,
                silent_path,
                started,
                requests: Arc::new(Mutex::new(Vec::new())),
            };
            let app = Router::new()
                .fallback(order_response)
                .with_state(state.clone());
            let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
            // Same synthetic credential values as the sealed fanout fixture.
            let credentials = LiveAccountCredentials {
                account_id: "acct".to_owned(),
                bundle_version: 1,
                key_id: "key".to_owned(),
                private_key: format!("0x{}", "11".repeat(32)),
                deposit_wallet: "0x1111111111111111111111111111111111111111".to_owned(),
                api_key: "00000000-0000-0000-0000-000000000000".to_owned(),
                api_secret: "c2VjcmV0".to_owned(),
                api_passphrase: "passphrase".to_owned(),
                relayer_api_key: None,
                relayer_secret: None,
                relayer_passphrase: None,
            };
            let venue = PolymarketLiveVenue::from_credentials(&credentials, &base)
                .await
                .unwrap();
            (venue, state, receiver, server)
        }

        fn prepare_request() -> LiveVenuePrepareRequest {
            LiveVenuePrepareRequest {
                condition_id: PolymarketConditionId(ADMISSION_CONDITION.to_owned()),
                outcome_id: OutcomeId(0),
                token_id: PolymarketTokenId("11".to_owned()),
                limit_price: Price::new(dec!(0.10)).unwrap(),
                shares: ShareAmount::from_atomic(5_000_000),
                maximum_collateral: CollateralAmount::from_atomic(500_000),
                tick_size: Price::new(dec!(0.01)).unwrap(),
                metadata_hashes: vec!["metadata-hash".to_owned()],
                neg_risk: false,
                buy_route: None,
            }
        }

        fn assert_timeout(failure: &RawTransportFailure, endpoint: &str, method: &str) {
            assert_eq!(failure.source_id, "polymarket-clob-v2");
            assert_eq!(failure.endpoint_kind, endpoint);
            assert_eq!(failure.method, method);
            assert_eq!(failure.path, "/order");
            assert!(failure.ordered_query.is_empty());
            assert_eq!(failure.attempt_ordinal, 1);
            assert_eq!(failure.error_class, TransportErrorClass::Timeout);
            assert!(failure.received_at >= failure.observed_at);
            assert_eq!(failure.schema_version, 1);
            assert_eq!(failure.parser_version, 1);
            assert_eq!(failure.adapter_version, pe_venue_polymarket::SDK_VERSION);
        }

        #[tokio::test(start_paused = true)]
        async fn prepare_timeout_fails_before_post() {
            let clock_guard = keep_paused_clock_busy();
            let (venue, state, mut started, server) =
                start_order_server(Method::GET, "/version").await;
            let operation = tokio::spawn(async move { venue.prepare(prepare_request()).await });
            started.recv().await.unwrap();
            assert!(!operation.is_finished());
            tokio::time::advance(Duration::from_secs(LIVE_ORDER_REQUEST_TIMEOUT_SECS + 1)).await;
            assert!(matches!(
                operation.await.unwrap(),
                Err(LiveVenuePreparationError::Venue)
            ));
            assert_eq!(
                *state.requests.lock().unwrap(),
                [(Method::GET, "/version".to_owned())]
            );
            server.abort();
            clock_guard.abort();
        }

        #[tokio::test(start_paused = true)]
        async fn post_timeout_retains_single_attempt_transport_evidence() {
            let clock_guard = keep_paused_clock_busy();
            let (venue, state, mut started, server) =
                start_order_server(Method::POST, "/order").await;
            let request = prepare_request();
            let submission = venue
                .client
                .prepare_buy(V2BuyRequest {
                    condition_id: request.condition_id,
                    outcome_id: request.outcome_id,
                    token_id: request.token_id,
                    limit_price: request.limit_price,
                    shares: request.shares,
                    maximum_collateral: request.maximum_collateral,
                    tick_size: request.tick_size,
                    metadata_hashes: request.metadata_hashes,
                })
                .await
                .unwrap();
            let operation = tokio::spawn(async move { venue.post_once(submission, None).await });
            started.recv().await.unwrap();
            assert!(!operation.is_finished());
            tokio::time::advance(Duration::from_secs(LIVE_ORDER_REQUEST_TIMEOUT_SECS + 1)).await;
            let failure = operation.await.unwrap().unwrap_err();
            assert_timeout(&failure, "order-post", "POST");
            assert_eq!(
                state
                    .requests
                    .lock()
                    .unwrap()
                    .iter()
                    .filter(|(method, _)| *method == Method::POST)
                    .count(),
                1
            );
            server.abort();
            clock_guard.abort();
        }

        #[tokio::test(start_paused = true)]
        async fn cancel_timeout_retains_evidence_and_reconciliation_pending() {
            let clock_guard = keep_paused_clock_busy();
            let (venue, state, mut started, server) =
                start_order_server(Method::DELETE, "/order").await;
            let operation = tokio::spawn(async move {
                venue.reconcile_and_cancel_by_order_hash("order-hash").await
            });
            started.recv().await.unwrap();
            assert!(!operation.is_finished());
            tokio::time::advance(Duration::from_secs(LIVE_ORDER_REQUEST_TIMEOUT_SECS + 1)).await;
            let reconciliation = operation.await.unwrap().unwrap();
            assert_eq!(
                reconciliation.outcome,
                LiveVenueReconciledOutcome::Ambiguous {
                    kind: LiveOrderAmbiguityKind::ReconciliationPending
                }
            );
            let Some(RawHttpAttempt::TransportFailure(failure)) = reconciliation.evidence.last()
            else {
                unreachable!("cancel timeout evidence expected");
            };
            assert_timeout(failure, "order-cancel", "DELETE");
            assert_eq!(reconciliation.evidence.len(), 7);
            let requests = state.requests.lock().unwrap();
            assert_eq!(
                requests
                    .iter()
                    .filter(|(method, _)| *method == Method::DELETE)
                    .count(),
                1
            );
            assert!(requests.contains(&(Method::GET, "/data/order/order-hash".to_owned())));
            server.abort();
            clock_guard.abort();
        }
    }

    /// Gamma, long CLOB, compact CLOB, and book bodies in the wire shape observed on 2026-09-15:
    /// Gamma omits `secondsDelay`; fee-bearing markets carry `mbf`/`tbf` = 1000 beside `fd`.
    async fn admission_and_book_fixture(uri: Uri) -> Response {
        let path = uri.path();
        let body = if path == "/markets" {
            json!([{
                "conditionId": ADMISSION_CONDITION,
                "active": true,
                "closed": false,
                "acceptingOrders": true,
                "enableOrderBook": true,
                "negRisk": false,
                "outcomes": "[\"Yes\",\"No\"]",
                "clobTokenIds": "[\"11\",\"22\"]",
                "orderPriceMinTickSize": "0.01",
                "orderMinSize": "5",
                "feesEnabled": true,
                "makerBaseFee": 1000,
                "takerBaseFee": 1000
            }])
        } else if path.strip_prefix("/markets/") == Some(ADMISSION_CONDITION) {
            json!({
                "condition_id": ADMISSION_CONDITION,
                "end_date_iso": "2026-09-06T12:00:00Z",
                "active": true,
                "closed": false,
                "accepting_orders": true,
                "enable_order_book": true,
                "minimum_order_size": "5",
                "minimum_tick_size": "0.01",
                "neg_risk": false,
                "seconds_delay": 0,
                "tokens": [
                    {"token_id": "11", "outcome": "Yes"},
                    {"token_id": "22", "outcome": "No"}
                ],
                "maker_base_fee": 1000,
                "taker_base_fee": 1000
            })
        } else if path.strip_prefix("/clob-markets/") == Some(ADMISSION_CONDITION) {
            // Live shape recorded 2026-09-15: legacy base fees of 1000 bps beside the fee curve.
            json!({
                "c": ADMISSION_CONDITION,
                "t": [{"t":"11","o":"Yes"},{"t":"22","o":"No"}],
                "mts": 0.01,
                "mos": 5,
                "nr": false,
                "mbf": 1000,
                "tbf": 1000,
                "ibce": true,
                "fd": {"r": 0.05, "e": 1, "to": true},
                "v": "v1"
            })
        } else if path == "/book" {
            json!({
                "market": ADMISSION_CONDITION,
                "asset_id": "11",
                "asks": [{"price":"0.50","size":"5"}],
                "bids": []
            })
        } else {
            return StatusCode::NOT_FOUND.into_response();
        };
        (StatusCode::OK, axum::Json(body)).into_response()
    }

    /// The admission fixture with Gamma, long and compact ticks replaced (#881).
    async fn tick_admission_fixture(
        axum::extract::State((gamma, long, compact)): axum::extract::State<(
            &'static str,
            &'static str,
            &'static str,
        )>,
        uri: Uri,
    ) -> Response {
        let path = uri.path().to_owned();
        let original = admission_and_book_fixture(uri).await;
        let bytes = axum::body::to_bytes(original.into_body(), 1_000_000)
            .await
            .unwrap();
        let mut body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        if path == "/markets" {
            body[0]["orderPriceMinTickSize"] = json!(gamma);
        } else if path.strip_prefix("/markets/") == Some(ADMISSION_CONDITION) {
            body["minimum_tick_size"] = json!(long);
        } else if path.strip_prefix("/clob-markets/") == Some(ADMISSION_CONDITION) {
            body["mts"] = serde_json::from_str(compact).unwrap();
        }
        (StatusCode::OK, axum::Json(body)).into_response()
    }

    /// PASS: every arrangement of Polymarket's `0.01`/`0.001` refinement across Gamma, long and
    /// compact admits `0.01` for paper and live (unanimous ticks keep their value), each build
    /// records exactly three responses, and every other disagreement refuses (#881).
    #[tokio::test]
    async fn tick_refinement_admits_the_coarse_tick_in_every_arrangement() {
        let cases = [
            ("0.01", "0.01", "0.01", Some("0.01")),
            ("0.001", "0.001", "0.001", Some("0.001")),
            ("0.001", "0.01", "0.01", Some("0.01")),
            ("0.01", "0.001", "0.01", Some("0.01")),
            ("0.01", "0.01", "0.001", Some("0.01")),
            ("0.001", "0.001", "0.01", Some("0.01")),
            ("0.001", "0.01", "0.001", Some("0.01")),
            ("0.01", "0.001", "0.001", Some("0.01")),
            ("0.1", "0.01", "0.001", None),
            ("0.1", "0.001", "0.01", None),
            ("0.01", "0.1", "0.001", None),
            ("0.01", "0.001", "0.1", None),
            ("0.001", "0.1", "0.01", None),
            ("0.001", "0.01", "0.1", None),
            ("0.01", "0.01", "0.005", None),
        ];
        for (gamma, long, compact, expected) in cases {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                axum::serve(
                    listener,
                    Router::new()
                        .fallback(get(tick_admission_fixture))
                        .with_state((gamma, long, compact)),
                )
                .await
                .unwrap();
            });
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("source.log");
            let sink = crate::source_event_sink::SourceEventSink::open(&path).unwrap();
            let (source_log, source_rx) = crate::activity_ingest::SourceLogHandle::channel(8);
            let (trigger_tx, _trigger_rx) = tokio::sync::mpsc::channel(1);
            let coordinator = tokio::spawn(
                crate::activity_ingest::ActivityIngest::poll_only(
                    sink,
                    source_rx,
                    trigger_tx,
                    crate::health::new_shared_health_with_ws(false, true, 90),
                )
                .run(),
            );
            let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
            let builder =
                LiveAdmissionBuilder::new(reqwest::Client::new(), base.clone(), base, source_log)
                    .with_clock(std::sync::Arc::new(move || now));
            let condition = pe_core_types::PolymarketConditionId(ADMISSION_CONDITION.to_owned());
            let live = builder.build(&condition, now).await;
            let paper = builder.build_paper(&condition, now).await;
            for result in [live, paper] {
                match expected {
                    Some(tick) => assert_eq!(
                        result
                            .map(|admission| admission.market.minimum_tick_size.0.to_string())
                            .ok()
                            .as_deref(),
                        Some(tick),
                        "{gamma}/{long}/{compact}"
                    ),
                    None => assert!(
                        matches!(result, Err(LiveVenueAdapterError::MarketValidation(_))),
                        "{gamma}/{long}/{compact}: {result:?}"
                    ),
                }
            }
            let frames = Reader::replay(&path)
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            assert_eq!(frames.len(), 6, "{gamma}/{long}/{compact}");
            coordinator.abort();
            server.abort();
        }
    }

    /// PASS: the shared compact step refuses a compact minimum-size or neg-risk disagreement even
    /// beside a reconcilable tick pair, and writes the admitted tick otherwise (#881).
    #[test]
    fn compact_rules_refuse_size_and_neg_risk_disagreements_beside_a_tick_pair() {
        let gamma = json!([{
            "conditionId": ADMISSION_CONDITION,
            "active": true,
            "closed": false,
            "acceptingOrders": true,
            "enableOrderBook": true,
            "negRisk": false,
            "outcomes": "[\"Yes\",\"No\"]",
            "clobTokenIds": "[\"11\",\"22\"]",
            "orderPriceMinTickSize": "0.01",
            "orderMinSize": "5",
            "secondsDelay": 0
        }]);
        let long = json!({
            "condition_id": ADMISSION_CONDITION,
            "end_date_iso": "2026-09-06T12:00:00Z",
            "active": true,
            "closed": false,
            "accepting_orders": true,
            "enable_order_book": true,
            "minimum_order_size": "5",
            "minimum_tick_size": "0.01",
            "neg_risk": false,
            "seconds_delay": 0,
            "tokens": [
                {"token_id": "11", "outcome": "Yes"},
                {"token_id": "22", "outcome": "No"}
            ]
        });
        let condition = pe_core_types::PolymarketConditionId(ADMISSION_CONDITION.to_owned());
        let market = pe_source_polymarket_public::validate_live_market(
            &serde_json::to_vec(&gamma).unwrap(),
            &serde_json::to_vec(&long).unwrap(),
            &condition,
            1_700_000_000,
            60,
        )
        .unwrap();
        let compact_body = json!({
            "c": ADMISSION_CONDITION,
            "t": [{"t":"11","o":"Yes"},{"t":"22","o":"No"}],
            "mts": 0.001,
            "mos": 5,
            "nr": false,
            "fd": {"r": 0.05, "e": 1, "to": true}
        });
        let compact = parse_compact_market(
            &serde_json::to_vec(&compact_body).unwrap(),
            &condition,
            &market.ordered_outcome_token_ids,
        )
        .unwrap();
        let mut admitted = market.clone();
        assert!(reconcile_compact_rules(&mut admitted, &compact));
        assert_eq!(admitted.minimum_tick_size.0, dec!(0.01));
        let mut sized = compact.clone();
        sized.minimum_order_size = pe_core_types::ShareAmount::from_whole(10).unwrap();
        assert!(!reconcile_compact_rules(&mut market.clone(), &sized));
        let mut grouped = compact.clone();
        grouped.neg_risk = true;
        assert!(!reconcile_compact_rules(&mut market.clone(), &grouped));
    }

    async fn delayed_admission_fixture(
        axum::extract::State(delay): axum::extract::State<Option<i64>>,
        uri: Uri,
    ) -> Response {
        let path = uri.path().to_owned();
        let original = admission_and_book_fixture(uri).await;
        let bytes = axum::body::to_bytes(original.into_body(), 1_000_000)
            .await
            .unwrap();
        let mut body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        if path.strip_prefix("/markets/") == Some(ADMISSION_CONDITION) {
            match delay {
                Some(seconds) => body["seconds_delay"] = json!(seconds),
                None => {
                    body.as_object_mut().unwrap().remove("seconds_delay");
                }
            }
        }
        (StatusCode::OK, axum::Json(body)).into_response()
    }

    #[tokio::test]
    async fn paper_builder_records_identical_receipts_for_delayed_live_refusal() {
        for delay in [Some(2), None] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let server = tokio::spawn(async move {
                axum::serve(
                    listener,
                    Router::new()
                        .fallback(get(delayed_admission_fixture))
                        .with_state(delay),
                )
                .await
                .unwrap();
            });
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("source.log");
            let sink = crate::source_event_sink::SourceEventSink::open(&path).unwrap();
            let (source_log, source_rx) = crate::activity_ingest::SourceLogHandle::channel(8);
            let (trigger_tx, _trigger_rx) = tokio::sync::mpsc::channel(1);
            let coordinator = tokio::spawn(
                crate::activity_ingest::ActivityIngest::poll_only(
                    sink,
                    source_rx,
                    trigger_tx,
                    crate::health::new_shared_health_with_ws(false, true, 90),
                )
                .run(),
            );
            let now = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
            let builder =
                LiveAdmissionBuilder::new(reqwest::Client::new(), base.clone(), base, source_log)
                    .with_clock(std::sync::Arc::new(move || now));
            let condition = pe_core_types::PolymarketConditionId(ADMISSION_CONDITION.to_owned());
            assert!(matches!(
                builder.build(&condition, now).await,
                Err(LiveVenueAdapterError::MarketValidation(_))
            ));
            let paper = builder.build_paper(&condition, now).await.unwrap();
            assert_eq!(paper.market.condition_id, condition);
            let frames = Reader::replay(&path)
                .unwrap()
                .map(Result::unwrap)
                .collect::<Vec<_>>();
            assert_eq!(frames.len(), 6);
            for source_id in [
                GAMMA_MARKETS_SOURCE_ID,
                CLOB_LONG_MARKET_SOURCE_ID,
                CLOB_COMPACT_MARKET_SOURCE_ID,
            ] {
                let matching = frames
                    .iter()
                    .filter(|frame| frame.1.source_id.0 == source_id)
                    .collect::<Vec<_>>();
                assert_eq!(matching.len(), 2);
                assert_eq!(matching[0].1.payload, matching[1].1.payload);
            }
            coordinator.abort();
            server.abort();
        }
    }

    /// PASS: Gamma-long, CLOB-long, compact, and the consumed book each append exactly once and
    /// return the receipt of the exact synchronized source frame.
    #[tokio::test]
    async fn admission_and_book_append_each_response_once() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            axum::serve(
                listener,
                Router::new().fallback(get(admission_and_book_fixture)),
            )
            .await
            .unwrap();
        });
        let dir = tempfile::tempdir().unwrap();
        let source_path = dir.path().join("source.log");
        let source_sink = crate::source_event_sink::SourceEventSink::open(&source_path).unwrap();
        let (source_log, source_rx) = crate::activity_ingest::SourceLogHandle::channel(8);
        let (trigger_tx, _trigger_rx) = tokio::sync::mpsc::channel(1);
        let coordinator = tokio::spawn(
            crate::activity_ingest::ActivityIngest::poll_only(
                source_sink,
                source_rx,
                trigger_tx,
                crate::health::new_shared_health_with_ws(false, true, 90),
            )
            .run(),
        );
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(5))
            .build()
            .unwrap();
        let admission = LiveAdmissionBuilder::new(
            client.clone(),
            base.clone(),
            base.clone(),
            source_log.clone(),
        )
        .build(
            &pe_core_types::PolymarketConditionId(ADMISSION_CONDITION.to_owned()),
            OffsetDateTime::now_utc(),
        )
        .await
        .unwrap();
        assert_eq!(
            admission.fee_schedule,
            pe_venue_polymarket::CompactFeeSchedule::Taker { rate: dec!(0.05) }
        );
        let book = crate::clob_book::ReqwestClobBookFetcher::new(client)
            .with_base_url(base)
            .with_source_log(source_log.clone())
            .fetch_book(ADMISSION_CONDITION, "11")
            .await
            .unwrap();

        let frames = Reader::replay(&source_path)
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(frames.len(), 4);
        for (receipt, source_id) in [
            (admission.receipts.gamma, GAMMA_MARKETS_SOURCE_ID),
            (admission.receipts.clob_long, CLOB_LONG_MARKET_SOURCE_ID),
            (
                admission.receipts.clob_compact,
                CLOB_COMPACT_MARKET_SOURCE_ID,
            ),
            (book.source_receipt.unwrap(), "polymarket.clob.book"),
        ] {
            let matching = frames
                .iter()
                .filter(|(_, frame)| frame.source_id.0 == source_id)
                .collect::<Vec<_>>();
            assert_eq!(matching.len(), 1);
            assert_eq!(receipt.sequence, matching[0].0);
            assert_eq!(receipt.this_hash, matching[0].1.this_hash);
        }

        drop(source_log);
        coordinator.abort();
        server.abort();
    }

    struct AdmissionGates {
        started: tokio::sync::mpsc::Sender<usize>,
        release: [tokio::sync::Semaphore; 3],
        statuses: [u16; 3],
        invalid: [bool; 3],
        transport_failure: Option<usize>,
    }

    async fn gated_admission_response(
        axum::extract::State(state): axum::extract::State<std::sync::Arc<AdmissionGates>>,
        uri: Uri,
    ) -> Response {
        let index = if uri.path() == "/markets" {
            0
        } else if uri.path().starts_with("/clob-markets/") {
            2
        } else {
            1
        };
        state.started.send(index).await.unwrap();
        state.release[index].acquire().await.unwrap().forget();
        if state.transport_failure == Some(index) {
            return Response::new(axum::body::Body::from_stream(futures::stream::once(
                async {
                    Err::<axum::body::Bytes, _>(std::io::Error::other(
                        "injected response body failure",
                    ))
                },
            )));
        }
        let mut response = if state.invalid[index] {
            axum::Json(json!({"invalid": true})).into_response()
        } else {
            admission_and_book_fixture(uri).await
        };
        *response.status_mut() = StatusCode::from_u16(state.statuses[index]).unwrap();
        response
    }

    async fn start_gated_admission(
        statuses: [u16; 3],
        invalid: [bool; 3],
        transport_failure: Option<usize>,
    ) -> (
        String,
        std::sync::Arc<AdmissionGates>,
        tokio::sync::mpsc::Receiver<usize>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let (started, receiver) = tokio::sync::mpsc::channel(3);
        let state = std::sync::Arc::new(AdmissionGates {
            started,
            release: std::array::from_fn(|_| tokio::sync::Semaphore::new(0)),
            statuses,
            invalid,
            transport_failure,
        });
        let router = Router::new()
            .fallback(get(gated_admission_response))
            .with_state(state.clone());
        let server = tokio::spawn(async move {
            axum::serve(listener, router).await.unwrap();
        });
        (base, state, receiver, server)
    }

    async fn all_admission_requests_started(receiver: &mut tokio::sync::mpsc::Receiver<usize>) {
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..3 {
            seen.insert(
                tokio::time::timeout(Duration::from_secs(5), receiver.recv())
                    .await
                    .unwrap()
                    .unwrap(),
            );
        }
        assert_eq!(seen, std::collections::BTreeSet::from([0, 1, 2]));
    }

    /// PASS: every GET starts before any release; reverse completions retain exact named receipts.
    #[tokio::test]
    async fn admission_gets_overlap_and_receipts_follow_identity() {
        let (base, gates, mut started, server) =
            start_gated_admission([200; 3], [false; 3], None).await;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("source.log");
        let sink = crate::source_event_sink::SourceEventSink::open(&path).unwrap();
        let index = crate::risk_inputs::SourceReceiptIndex::replay(&path).unwrap();
        let (source_log, receiver) = SourceLogHandle::channel(3);
        let (trigger, _trigger_receiver) = tokio::sync::mpsc::channel(1);
        let coordinator = tokio::spawn(
            crate::activity_ingest::ActivityIngest::poll_only(
                sink,
                receiver,
                trigger,
                crate::health::new_shared_health_with_ws(false, true, 90),
            )
            .with_source_receipt_index(index.clone())
            .run(),
        );
        let build = tokio::spawn(async move {
            LiveAdmissionBuilder::new(reqwest::Client::new(), base.clone(), base, source_log)
                .build(
                    &pe_core_types::PolymarketConditionId(ADMISSION_CONDITION.to_owned()),
                    OffsetDateTime::UNIX_EPOCH,
                )
                .await
        });
        all_admission_requests_started(&mut started).await;
        for (count, request) in [2, 1, 0].into_iter().enumerate() {
            gates.release[request].add_permits(1);
            tokio::time::timeout(Duration::from_secs(5), async {
                while index.snapshot().len() != count + 1 {
                    tokio::task::yield_now().await;
                }
            })
            .await
            .unwrap();
        }
        let admission = build.await.unwrap().unwrap();
        assert_eq!(admission.receipts.clob_compact.sequence.0, 0);
        assert_eq!(admission.receipts.clob_long.sequence.0, 1);
        assert_eq!(admission.receipts.gamma.sequence.0, 2);
        for (receipt, source, route) in [
            (
                admission.receipts.gamma,
                GAMMA_MARKETS_SOURCE_ID,
                "/markets".to_owned(),
            ),
            (
                admission.receipts.clob_long,
                CLOB_LONG_MARKET_SOURCE_ID,
                format!("/markets/{ADMISSION_CONDITION}"),
            ),
            (
                admission.receipts.clob_compact,
                CLOB_COMPACT_MARKET_SOURCE_ID,
                format!("/clob-markets/{ADMISSION_CONDITION}"),
            ),
        ] {
            let frame = index.source_envelope(receipt).unwrap();
            let expected = admission_and_book_fixture(route.parse().unwrap()).await;
            let expected = axum::body::to_bytes(expected.into_body(), 1_000_000)
                .await
                .unwrap();
            assert_eq!(frame.source_id.0, source);
            assert_eq!(frame.payload, expected);
        }
        assert_eq!(Reader::replay(&path).unwrap().count(), 3);
        coordinator.abort();
        server.abort();
    }

    /// PASS: all captures arrive before acknowledgement; success with named receipts waits for
    /// the last acknowledgement, and request failures retain their priority. Closed source logs fail.
    #[tokio::test]
    async fn admission_join_preserves_failure_precedence_and_acknowledgements() {
        use std::sync::atomic::{AtomicBool, Ordering};

        for (statuses, invalid, transport, expected) in [
            ([200; 3], [false; 3], None, "success"),
            ([500, 200, 200], [false; 3], None, "http:500"),
            ([200, 503, 200], [false; 3], None, "http:503"),
            ([200, 200, 502], [false; 3], None, "http:502"),
            ([500, 503, 502], [false; 3], None, "http:500"),
            ([200, 503, 502], [true, false, false], None, "http:503"),
            ([200, 200, 502], [true, false, false], None, "validation"),
            ([200, 200, 502], [false, true, false], None, "validation"),
            ([200; 3], [false, false, true], None, "validation"),
            ([200; 3], [false; 3], Some(0), "transport"),
            ([200; 3], [false; 3], Some(1), "transport"),
            ([200; 3], [false; 3], Some(2), "transport"),
        ] {
            let (base, gates, mut started, server) =
                start_gated_admission(statuses, invalid, transport).await;
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("source.log");
            let mut sink = crate::source_event_sink::SourceEventSink::open(&path).unwrap();
            let (source_log, mut receiver) = SourceLogHandle::channel(1);
            let completed = std::sync::Arc::new(AtomicBool::new(false));
            let build_completed = completed.clone();
            let build = tokio::spawn(async move {
                let result = LiveAdmissionBuilder::new(
                    reqwest::Client::new(),
                    base.clone(),
                    base,
                    source_log,
                )
                .with_clock(std::sync::Arc::new(|| OffsetDateTime::UNIX_EPOCH))
                .build(
                    &pe_core_types::PolymarketConditionId(ADMISSION_CONDITION.to_owned()),
                    OffsetDateTime::UNIX_EPOCH,
                )
                .await;
                build_completed.store(true, Ordering::SeqCst);
                result
            });
            all_admission_requests_started(&mut started).await;
            for gate in &gates.release {
                gate.add_permits(1);
            }
            let capture_count = if transport.is_some() { 2 } else { 3 };
            let mut receipts = std::collections::BTreeMap::new();
            let mut acknowledgements = Vec::new();
            for _ in 0..capture_count {
                let (envelope, appended) =
                    tokio::time::timeout(Duration::from_secs(5), receiver.recv_for_test())
                        .await
                        .unwrap()
                        .unwrap();
                let source_id = envelope.source_id.0.clone();
                let receipt = sink.append_durable(envelope).unwrap();
                assert!(receipts.insert(source_id, receipt).is_none());
                acknowledgements.push((receipt, appended));
            }
            // Every response has reached capture; only the held acknowledgements can block
            // successful admission now. Exercise the barrier again after each partial release.
            for (receipt, appended) in acknowledgements {
                for _ in 0..32 {
                    tokio::task::yield_now().await;
                    assert!(
                        !completed.load(Ordering::SeqCst),
                        "admission completed before the last source acknowledgement"
                    );
                }
                appended.send(receipt).unwrap();
            }
            if expected == "success" {
                // Every acknowledgement is released: completion is awaited, never polled.
                let admission = build.await.unwrap().unwrap();
                assert_eq!(
                    admission.receipts,
                    AdmissionReceipts {
                        gamma: receipts[GAMMA_MARKETS_SOURCE_ID],
                        clob_long: receipts[CLOB_LONG_MARKET_SOURCE_ID],
                        clob_compact: receipts[CLOB_COMPACT_MARKET_SOURCE_ID],
                    }
                );
            } else {
                let error = build.await.unwrap().unwrap_err();
                let actual = match error {
                    LiveVenueAdapterError::MarketStatus(status) => format!("http:{status}"),
                    LiveVenueAdapterError::MarketValidation(_) => "validation".to_owned(),
                    LiveVenueAdapterError::MarketTransport(_) => "transport".to_owned(),
                    other => format!("unexpected admission failure: {other}"),
                };
                assert_eq!(actual, expected);
            }
            assert_eq!(Reader::replay(&path).unwrap().count(), capture_count);
            server.abort();
        }
        let (base, gates, mut started, server) =
            start_gated_admission([200; 3], [false; 3], None).await;
        let (source_log, receiver) = SourceLogHandle::channel(1);
        let build = tokio::spawn(async move {
            LiveAdmissionBuilder::new(reqwest::Client::new(), base.clone(), base, source_log)
                .build(
                    &pe_core_types::PolymarketConditionId(ADMISSION_CONDITION.to_owned()),
                    OffsetDateTime::UNIX_EPOCH,
                )
                .await
        });
        all_admission_requests_started(&mut started).await;
        drop(receiver);
        for gate in &gates.release {
            gate.add_permits(1);
        }
        assert!(matches!(
            build.await.unwrap(),
            Err(LiveVenueAdapterError::SourceLogClosed)
        ));
        server.abort();
    }

    fn post_response(body: serde_json::Value) -> RawHttpResponse {
        RawHttpResponse {
            source_id: "test".to_owned(),
            endpoint_kind: "order-post".to_owned(),
            method: "POST".to_owned(),
            path: "/order".to_owned(),
            ordered_query: Vec::new(),
            status: 200,
            headers: Vec::new(),
            body: serde_json::to_vec(&body).unwrap(),
            attempt_ordinal: 1,
            source_at: None,
            observed_at: OffsetDateTime::UNIX_EPOCH,
            received_at: OffsetDateTime::UNIX_EPOCH,
            schema_version: 1,
            parser_version: 1,
            adapter_version: "test".to_owned(),
        }
    }

    /// PASS: an external account response carrying the former internal sentinel name remains
    /// literal response evidence and is classified with its separate request descriptor hash.
    #[test]
    fn account_response_accepts_literal_request_descriptor_named_header() {
        let account_id = AccountId::new("account").unwrap();
        let custody_wallet =
            WalletAddress::from_hex("0x1111111111111111111111111111111111111111").unwrap();
        let binding = LiveAccountBindingAudit::new(
            account_id,
            pe_execution_core::CredentialBindingIdentity {
                version: 1,
                key_id: "key".to_owned(),
            },
            custody_wallet,
            blake3::hash(b"credential").to_hex().to_string(),
        );
        let spender = CanaryV2Client::standard_spender().unwrap();
        let response = |endpoint_kind: &str,
                        path: &str,
                        ordered_query: Vec<(String, String)>,
                        headers: Vec<(String, String)>,
                        body: Vec<u8>| {
            RawEvidence::HttpResponse(RawHttpResponse {
                source_id: "polymarket-clob-v2".to_owned(),
                endpoint_kind: endpoint_kind.to_owned(),
                method: "GET".to_owned(),
                path: path.to_owned(),
                ordered_query,
                status: 200,
                headers,
                body,
                attempt_ordinal: 1,
                source_at: None,
                observed_at: OffsetDateTime::UNIX_EPOCH,
                received_at: OffsetDateTime::UNIX_EPOCH,
                schema_version: 1,
                parser_version: 1,
                adapter_version: pe_venue_polymarket::SDK_VERSION.to_owned(),
            })
        };
        let literal_header = (
            "x-pe-request-descriptor-blake3".to_owned(),
            "venue-value".to_owned(),
        );
        let evidence = vec![
            response(
                "geoblock",
                "/api/geoblock",
                Vec::new(),
                vec![literal_header.clone()],
                br#"{"blocked":false,"country":"US"}"#.to_vec(),
            ),
            response(
                "closed-only",
                "/auth/ban-status/closed-only",
                Vec::new(),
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
                Vec::new(),
                serde_json::to_vec(&json!({
                    "balance": "1000000",
                    "allowances": { spender.clone(): "1000000" },
                }))
                .unwrap(),
            ),
        ];

        let descriptor_hashes = bind_account_read_attempts(&evidence, &binding).unwrap();
        let headers = evidence
            .iter()
            .find_map(|item| match item {
                RawEvidence::HttpResponse(response) if response.endpoint_kind == "geoblock" => {
                    Some(&response.headers)
                }
                RawEvidence::HttpResponse(_)
                | RawEvidence::HttpTransportFailure(_)
                | RawEvidence::Artifact(_) => None,
            })
            .unwrap();
        assert_eq!(headers.as_slice(), &[literal_header]);
        let attempts = evidence
            .into_iter()
            .filter_map(raw_attempt)
            .collect::<Vec<_>>();
        let classified = classify_live_account_responses(
            &attempts,
            &spender,
            &descriptor_hashes,
            None,
            &binding,
        )
        .unwrap();
        assert!(matches!(
            classified,
            LiveAccountResponseClassification::State(_)
        ));
        let LiveAccountResponseClassification::State(state) = classified else {
            return;
        };
        assert_eq!(
            state.collateral_balance,
            CollateralAmount::from_atomic(1_000_000)
        );
    }

    /// PASS: descriptor generation binds every account attempt one-for-one, including a
    /// transport failure that has no HTTP response bytes.
    #[test]
    fn account_transport_failure_gets_account_bound_request_descriptor() {
        let account_id = AccountId::new("account").unwrap();
        let binding = LiveAccountBindingAudit::new(
            account_id,
            pe_execution_core::CredentialBindingIdentity {
                version: 1,
                key_id: "key".to_owned(),
            },
            WalletAddress::from_hex("0x1111111111111111111111111111111111111111").unwrap(),
            blake3::hash(b"credential").to_hex().to_string(),
        );
        let failure = RawTransportFailure {
            source_id: "polymarket-clob-v2".to_owned(),
            endpoint_kind: "closed-only".to_owned(),
            method: "GET".to_owned(),
            path: "/auth/ban-status/closed-only".to_owned(),
            ordered_query: Vec::new(),
            attempt_ordinal: 1,
            observed_at: OffsetDateTime::UNIX_EPOCH,
            received_at: OffsetDateTime::UNIX_EPOCH,
            error_class: TransportErrorClass::Connect,
            schema_version: 1,
            parser_version: 1,
            adapter_version: pe_venue_polymarket::SDK_VERSION.to_owned(),
        };
        let evidence = vec![RawEvidence::HttpTransportFailure(failure.clone())];
        let hashes = bind_account_read_attempts(&evidence, &binding).unwrap();
        let expected = request_descriptor_hash(
            &binding.request_descriptor_for_attempt(&RawHttpAttempt::TransportFailure(failure)),
        )
        .unwrap();

        assert_eq!(hashes, vec![expected]);
    }

    /// PASS: post evidence retains exact fractional improved quantity for audit-only use.
    #[test]
    fn matched_post_classification_retains_fractional_price_improvement_amounts() {
        let response = post_response(json!({
            "errorMsg": null,
            "makingAmount": "4.05",
            "takingAmount": "10.125",
            "orderID": "venue-order",
            "status": "MATCHED",
            "success": true,
            "transactionHashes": [],
            "tradeIds": ["trade-1"]
        }));
        assert_eq!(
            classify_order_post_response(&response).unwrap(),
            LivePostClassification::Matched {
                venue_order_id: "venue-order".to_owned(),
                executed: LiveExecutedAmounts {
                    making_amount: dec!(4.05),
                    taking_amount: dec!(10.125),
                },
                transaction_hashes: Vec::new(),
            }
        );
    }

    #[test]
    fn matched_post_with_missing_amounts_is_unparseable_for_reconcile_first() {
        let response = post_response(json!({
            "errorMsg": null,
            "makingAmount": "",
            "takingAmount": "",
            "orderID": "venue-order",
            "status": "MATCHED",
            "success": true,
            "transactionHashes": [],
            "tradeIds": ["trade-1"]
        }));
        assert_eq!(
            classify_order_post_response(&response),
            Err(LivePostParseError::InvalidResponse)
        );
    }

    /// PASS: authenticated reconciliation preserves every distinct matching nonzero hash.
    #[test]
    fn reconciliation_retains_every_matching_transaction_hash() {
        let order_hash = format!("0x{}", "aa".repeat(32));
        let first = format!("0x{}", "11".repeat(32));
        let second = format!("0x{}", "22".repeat(32));
        let response = RawHttpResponse {
            endpoint_kind: "trades-page".to_owned(),
            body: serde_json::to_vec(&json!({"data":[
                {"taker_order_id": order_hash, "transaction_hash": second},
                {"taker_order_id": order_hash, "transaction_hash": first},
                {"taker_order_id": order_hash, "transaction_hash": second},
                {"taker_order_id": order_hash, "transaction_hash": format!("0x{}", "00".repeat(32))},
                {"taker_order_id": "other", "transaction_hash": format!("0x{}", "33".repeat(32))}
            ]}))
            .unwrap(),
            ..post_response(json!({}))
        };
        let result = classify_reconciliation(
            &[RawEvidence::HttpResponse(response)],
            &format!("0x{}", "aa".repeat(32)),
        )
        .unwrap();
        let transaction_hashes = match result {
            ReconciliationClassification::Matched {
                transaction_hashes, ..
            } => Some(transaction_hashes),
            ReconciliationClassification::Killed(_)
            | ReconciliationClassification::Rejected(_)
            | ReconciliationClassification::Cancel { .. }
            | ReconciliationClassification::Ambiguous => None,
        };
        assert_eq!(
            transaction_hashes,
            Some(vec![
                format!("0x{}", "11".repeat(32)),
                format!("0x{}", "22".repeat(32))
            ])
        );
    }
}
