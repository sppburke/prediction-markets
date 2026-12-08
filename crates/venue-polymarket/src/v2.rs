//! Pinned Polymarket V2 preparation and exactly-one-POST seam.

use std::str::FromStr as _;
use std::sync::{Arc, Mutex};

use pe_core_types::{
    CollateralAmount, OutcomeId, PolymarketBuyRoute, PolymarketConditionId, PolymarketTokenId,
    Price, RawEvidence, RawHttpResponse, RawPostAttempt, RawTransportFailure, ShareAmount,
    TransportErrorClass,
};
use polymarket_client_sdk_v2::auth::state::Authenticated;
use polymarket_client_sdk_v2::auth::{Credentials, Normal, PrivateKeySigner, Signer as _, Uuid};
use polymarket_client_sdk_v2::clob::types::request::{
    BalanceAllowanceRequest, OrdersRequest, TradesRequest,
};
use polymarket_client_sdk_v2::clob::types::{
    Amount, OrderPayload, OrderStatusType, OrderType, OrderV2, Side, SignatureType, TickSize,
};
use polymarket_client_sdk_v2::clob::{Client, Config, V2OrderDomain};
use polymarket_client_sdk_v2::types::{Address, B256, U256};
use polymarket_client_sdk_v2::{
    POLYGON, RawOnceOutcome, ResponseObservation, ResponseObserver, TransportFailureClass,
    TransportFailureObservation, contract_config,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

use crate::fee::signed_price;
use crate::receipt::{CTF_EXCHANGE_V2, EXCHANGE_V3, NEG_RISK_CTF_EXCHANGE_V2};

pub const CLOB_V2_HOST: &str = "https://clob.polymarket.com";
pub const SDK_VERSION: &str = "0.7.0";
pub const SDK_ARCHIVE_SHA256: &str =
    "ba212e0641f178c274af266772de15962ac7e76da550a0f79f47b49349b1138a";

#[derive(Clone)]
pub struct CanaryV2Credentials {
    pub private_key: String,
    pub api_key: String,
    pub api_secret: String,
    pub api_passphrase: String,
    pub deposit_wallet: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct V2BuyRequest {
    pub condition_id: PolymarketConditionId,
    pub outcome_id: OutcomeId,
    pub token_id: PolymarketTokenId,
    pub limit_price: Price,
    pub shares: ShareAmount,
    pub maximum_collateral: CollateralAmount,
    pub tick_size: Price,
    pub metadata_hashes: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PreparedPolymarketBuy {
    pub condition_id: PolymarketConditionId,
    pub outcome_id: OutcomeId,
    pub token_id: PolymarketTokenId,
    pub maker: String,
    pub signer: String,
    pub funder: String,
    pub verifying_contract: String,
    pub spender: String,
    pub exchange_domain_version: u8,
    pub neg_risk: bool,
    pub side: String,
    pub salt: String,
    pub timestamp_ms: u64,
    pub expiration: String,
    pub maker_collateral: CollateralAmount,
    pub taker_shares: ShareAmount,
    pub limit_price: Price,
    pub minimum_tick_size: Price,
    pub signature_type: u8,
    pub order_type: String,
    pub post_only: bool,
    pub defer_exec: bool,
    pub metadata: String,
    pub builder: String,
    pub order_hash: String,
    pub post_body_hash: String,
    pub sdk_version: String,
    pub sdk_archive_sha256: String,
    pub metadata_hashes: Vec<String>,
    pub worst_case_debit: CollateralAmount,
}

/// Sensitive serialized bytes remain in memory and deliberately have no `Debug` implementation.
pub struct PreparedSubmission {
    prepared: PreparedPolymarketBuy,
    serialized_body: Vec<u8>,
}

impl PreparedSubmission {
    #[must_use]
    pub fn prepared(&self) -> &PreparedPolymarketBuy {
        &self.prepared
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PostOnceResult {
    pub success: bool,
    /// True only when the response proves acceptance or rejection. A gateway
    /// status or a contradictory payload remains ambiguous until reconciliation.
    pub definitive: bool,
    pub order_id: String,
    pub making_amount: Decimal,
    pub taking_amount: Decimal,
    pub error_message: Option<String>,
}

#[derive(Debug, thiserror::Error)]
pub enum CanaryV2Error {
    #[error("credential or SDK client validation failed: {0}")]
    Client(String),
    #[error("system clock is before the Unix epoch")]
    Clock,
    #[error("request is not a positive collateral-path BUY")]
    Request,
    #[error("SDK produced a non-V2 or mismatched order")]
    PreparedMismatch,
    #[error("serialized order validation failed: {0}")]
    Wire(String),
    #[error("exact amount overflow")]
    Amount,
    #[error("POST body changed after reservation")]
    BodyChanged,
    #[error("POST failed: {0}")]
    Post(String),
}

#[derive(Default)]
struct ObservationCollector(Mutex<Vec<ResponseObservation>>);

impl ResponseObserver for ObservationCollector {
    fn observe(&self, observation: ResponseObservation) {
        self.0
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .push(observation);
    }
}

pub struct CanaryV2Client {
    client: Client<Authenticated<Normal>>,
    signer: PrivateKeySigner,
    deposit_wallet: Address,
    observer: Arc<ObservationCollector>,
}

impl CanaryV2Client {
    pub async fn new(credentials: CanaryV2Credentials, host: &str) -> Result<Self, CanaryV2Error> {
        Self::new_with_salt(credentials, host, None).await
    }

    #[cfg(feature = "scenario")]
    pub async fn new_for_scenario(
        credentials: CanaryV2Credentials,
        host: &str,
        salt: fn() -> u64,
    ) -> Result<Self, CanaryV2Error> {
        Self::new_with_salt(credentials, host, Some(salt)).await
    }

    async fn new_with_salt(
        credentials: CanaryV2Credentials,
        host: &str,
        salt: Option<fn() -> u64>,
    ) -> Result<Self, CanaryV2Error> {
        if host != CLOB_V2_HOST && !cfg!(any(test, feature = "scenario")) {
            return Err(CanaryV2Error::Client(
                "canary requires the explicit production V2 host".to_owned(),
            ));
        }
        let signer = PrivateKeySigner::from_str(&credentials.private_key)
            .map_err(|e| CanaryV2Error::Client(e.to_string()))?
            .with_chain_id(Some(POLYGON));
        let deposit_wallet = Address::from_str(&credentials.deposit_wallet)
            .map_err(|e| CanaryV2Error::Client(e.to_string()))?;
        let api_key = Uuid::parse_str(&credentials.api_key)
            .map_err(|e| CanaryV2Error::Client(e.to_string()))?;
        let observer = Arc::new(ObservationCollector::default());
        let observer_trait: Arc<dyn ResponseObserver> = observer.clone();
        let config = if cfg!(any(test, feature = "scenario")) {
            Config::builder()
                .response_observer(observer_trait)
                .geoblock_host(host)
                .use_server_time(cfg!(test) && salt.is_some())
                .build()
        } else {
            Config::builder().response_observer(observer_trait).build()
        };
        let host = host.to_owned();
        let auth = tokio::task::spawn_blocking(move || Client::new(&host, config))
            .await
            .map_err(|e| CanaryV2Error::Client(e.to_string()))?
            .map_err(|e| CanaryV2Error::Client(e.to_string()))?
            .authentication_builder(&signer)
            .credentials(Credentials::new(
                api_key,
                credentials.api_secret,
                credentials.api_passphrase,
            ))
            .funder(deposit_wallet)
            .signature_type(SignatureType::Poly1271);
        let auth = if let Some(salt) = salt {
            auth.salt_generator(salt)
        } else {
            auth
        };
        let client = auth
            .authenticate()
            .await
            .map_err(|e| CanaryV2Error::Client(e.to_string()))?;
        Ok(Self {
            client,
            signer,
            deposit_wallet,
            observer,
        })
    }

    pub async fn prepare_buy(
        &self,
        request: V2BuyRequest,
    ) -> Result<PreparedSubmission, CanaryV2Error> {
        self.prepare_buy_for_market(request, false).await
    }

    /// Prepares the legacy CTF path used by the isolated canary.
    pub async fn prepare_buy_for_market(
        &self,
        request: V2BuyRequest,
        neg_risk: bool,
    ) -> Result<PreparedSubmission, CanaryV2Error> {
        self.prepare_buy_at(request, PolymarketBuyRoute::ctf(neg_risk), None)
            .await
    }

    /// Prepares the shared payload against the route admitted by ordinary live.
    pub async fn prepare_buy_for_route(
        &self,
        request: V2BuyRequest,
        route: PolymarketBuyRoute,
        now: OffsetDateTime,
    ) -> Result<PreparedSubmission, CanaryV2Error> {
        let timestamp_ms = u64::try_from(now.unix_timestamp_nanos().div_euclid(1_000_000))
            .map_err(|_| CanaryV2Error::Clock)?;
        self.prepare_buy_at(request, route, Some(timestamp_ms))
            .await
    }

    #[cfg(feature = "scenario")]
    pub async fn prepare_buy_for_scenario(
        &self,
        request: V2BuyRequest,
        route: PolymarketBuyRoute,
        timestamp_ms: u64,
    ) -> Result<PreparedSubmission, CanaryV2Error> {
        self.prepare_buy_at(request, route, Some(timestamp_ms))
            .await
    }

    async fn prepare_buy_at(
        &self,
        request: V2BuyRequest,
        route: PolymarketBuyRoute,
        timestamp_ms: Option<u64>,
    ) -> Result<PreparedSubmission, CanaryV2Error> {
        let neg_risk = route == PolymarketBuyRoute::NegRiskCtf;
        if request.shares == ShareAmount::ZERO
            || request.limit_price == Price::ZERO
            || request.maximum_collateral == CollateralAmount::ZERO
        {
            return Err(CanaryV2Error::Request);
        }
        let requested_signed_price = signed_price(request.maximum_collateral, request.shares)
            .map_err(|_| CanaryV2Error::Request)?;
        if requested_signed_price < request.limit_price {
            return Err(CanaryV2Error::Request);
        }
        let token_id = U256::from_str(&request.token_id.0)
            .map_err(|e| CanaryV2Error::Client(e.to_string()))?;
        let tick_size = TickSize::try_from(request.tick_size.0)
            .map_err(|e| CanaryV2Error::Client(e.to_string()))?;
        self.client.set_tick_size(token_id, tick_size);
        if timestamp_ms.is_none() {
            self.client.set_neg_risk(token_id, neg_risk);
        }

        let amount = Amount::usdc(request.maximum_collateral.to_decimal())
            .map_err(|error| CanaryV2Error::Client(error.to_string()))?;
        let mut builder = self
            .client
            .market_order()
            .token_id(token_id)
            .side(Side::Buy)
            .price(request.limit_price.0)
            .amount(amount)
            .order_type(OrderType::FOK)
            .post_only(false)
            .defer_exec(false)
            .metadata(B256::ZERO)
            .builder_code(B256::ZERO);
        if let Some(timestamp_ms) = timestamp_ms {
            builder = builder.v2_payload(timestamp_ms);
        }
        let signable = builder
            .build()
            .await
            .map_err(|e| CanaryV2Error::Client(e.to_string()))?;
        let domain = buy_domain(route);
        let signed = if timestamp_ms.is_some() {
            self.client
                .sign_v2_for_domain(&self.signer, signable, domain)
                .await
        } else {
            self.client.sign(&self.signer, signable).await
        }
        .map_err(|e| CanaryV2Error::Client(e.to_string()))?;
        let payload = match &signed.payload {
            OrderPayload::V2(payload) => payload,
            OrderPayload::V1(_) => return Err(CanaryV2Error::PreparedMismatch),
            _ => return Err(CanaryV2Error::PreparedMismatch),
        };
        let order = &payload.order;
        let maker = order.maker.to_string();
        let signer = order.signer.to_string();
        let wallet = self.deposit_wallet.to_string();
        let maker_collateral = amount_from_u256(&order.makerAmount)?;
        let taker_shares = share_from_u256(&order.takerAmount)?;
        let actual_signed_price = signed_price(maker_collateral, taker_shares)
            .map_err(|_| CanaryV2Error::PreparedMismatch)?;
        if maker != wallet
            || signer != wallet
            || order.tokenId != token_id
            || order.side != Side::Buy as u8
            || order.signatureType != SignatureType::Poly1271 as u8
            || maker_collateral != request.maximum_collateral
            || taker_shares != request.shares
            || actual_signed_price != requested_signed_price
            || actual_signed_price < request.limit_price
            || payload.expiration != U256::ZERO
            || order.metadata != B256::ZERO
            || !supported_builder_code(order.builder)
            || signed.order_type != OrderType::FOK
            || signed.post_only.is_some_and(|post_only| post_only)
            || signed.defer_exec != Some(false)
        {
            return Err(CanaryV2Error::PreparedMismatch);
        }

        let serialized_body =
            serde_json::to_vec(&signed).map_err(|e| CanaryV2Error::Wire(e.to_string()))?;
        validate_wire(&serialized_body)?;
        let order_hash = domain.order_hash(order).to_string();
        let post_body_hash = blake3::hash(&serialized_body);
        let exchange = buy_exchange(route);
        let prepared = PreparedPolymarketBuy {
            condition_id: request.condition_id,
            outcome_id: request.outcome_id,
            token_id: request.token_id,
            maker,
            signer,
            funder: wallet,
            verifying_contract: exchange.to_string(),
            spender: exchange.to_string(),
            exchange_domain_version: route.domain_version(),
            neg_risk,
            side: "BUY".to_owned(),
            salt: order.salt.to_string(),
            timestamp_ms: order
                .timestamp
                .to_string()
                .parse()
                .map_err(|_| CanaryV2Error::PreparedMismatch)?,
            expiration: payload.expiration.to_string(),
            maker_collateral,
            taker_shares,
            limit_price: request.limit_price,
            minimum_tick_size: request.tick_size,
            signature_type: order.signatureType,
            order_type: "FOK".to_owned(),
            post_only: false,
            defer_exec: false,
            metadata: order.metadata.to_string(),
            builder: order.builder.to_string(),
            order_hash,
            post_body_hash: post_body_hash.to_hex().to_string(),
            sdk_version: SDK_VERSION.to_owned(),
            sdk_archive_sha256: SDK_ARCHIVE_SHA256.to_owned(),
            metadata_hashes: request.metadata_hashes,
            worst_case_debit: maker_collateral,
        };
        Ok(PreparedSubmission {
            prepared,
            serialized_body,
        })
    }

    pub async fn post_order_once(
        &self,
        submission: PreparedSubmission,
    ) -> Result<RawHttpResponse, RawTransportFailure> {
        match self.post_order_once_with_deadline(submission, None).await? {
            RawPostAttempt::Attempted(response) => Ok(response),
            RawPostAttempt::NotAttempted(_) => Err(local_failure(
                "order-post",
                "POST",
                "/order",
                TransportErrorClass::RequestBuild,
                OffsetDateTime::now_utc(),
            )),
        }
    }

    pub async fn post_order_once_with_deadline(
        &self,
        submission: PreparedSubmission,
        wall_clock_deadline: Option<OffsetDateTime>,
    ) -> Result<RawPostAttempt, RawTransportFailure> {
        if blake3::hash(&submission.serialized_body).to_hex().as_str()
            != submission.prepared.post_body_hash
        {
            return Err(local_failure(
                "order-post",
                "POST",
                "/order",
                TransportErrorClass::RequestBuild,
                OffsetDateTime::now_utc(),
            ));
        }
        let _ = self.take_observations();
        let observed_at = OffsetDateTime::now_utc();
        self.client
            .post_order_once_raw(
                submission.serialized_body,
                wall_clock_deadline.map(Into::into),
            )
            .await
            .map(|observation| match observation {
                RawOnceOutcome::NotAttempted(expired) => {
                    RawPostAttempt::NotAttempted(pe_core_types::ExpiredAt {
                        checked_at: expired.checked_at.into(),
                    })
                }
                RawOnceOutcome::Attempted(observation) => {
                    let source_at = source_at(&observation.headers);
                    RawPostAttempt::Attempted(RawHttpResponse {
                        source_id: "polymarket-clob-v2".to_owned(),
                        endpoint_kind: "order-post".to_owned(),
                        method: observation.method,
                        path: observation.path,
                        ordered_query: observation.ordered_query,
                        status: observation.status,
                        headers: observation.headers,
                        body: observation.body,
                        attempt_ordinal: 1,
                        source_at,
                        observed_at: observation.observed_at.into(),
                        received_at: observation.received_at.into(),
                        schema_version: 1,
                        parser_version: 1,
                        adapter_version: SDK_VERSION.to_owned(),
                    })
                }
            })
            .map_err(|error| {
                raw_failure(&error, "order-post", 1).unwrap_or_else(|| {
                    local_failure(
                        "order-post",
                        "POST",
                        "/order",
                        TransportErrorClass::RequestBuild,
                        observed_at,
                    )
                })
            })
    }

    pub async fn cancel_order_once(
        &self,
        order_id: &str,
    ) -> Result<RawHttpResponse, RawTransportFailure> {
        if order_id.trim().is_empty() {
            return Err(local_failure(
                "order-cancel",
                "DELETE",
                "/order",
                TransportErrorClass::RequestBuild,
                OffsetDateTime::now_utc(),
            ));
        }
        let observed_at = OffsetDateTime::now_utc();
        self.client
            .cancel_order_once_raw(order_id)
            .await
            .map(|response| raw_response("order-cancel", response))
            .map_err(|error| {
                raw_failure(&error, "order-cancel", 1).unwrap_or_else(|| {
                    local_failure(
                        "order-cancel",
                        "DELETE",
                        "/order",
                        TransportErrorClass::RequestBuild,
                        observed_at,
                    )
                })
            })
    }

    pub fn parse_post_response(
        observation: &RawHttpResponse,
    ) -> Result<PostOnceResult, CanaryV2Error> {
        if !(200..300).contains(&observation.status) {
            return Ok(PostOnceResult {
                success: false,
                definitive: false,
                order_id: String::new(),
                making_amount: Decimal::ZERO,
                taking_amount: Decimal::ZERO,
                error_message: Some(format!("HTTP status {}", observation.status)),
            });
        }
        let response: polymarket_client_sdk_v2::clob::types::response::PostOrderResponse =
            serde_json::from_slice(&observation.body)
                .map_err(|error| CanaryV2Error::Post(format!("response decode: {error}")))?;
        let matched = response.status == OrderStatusType::Matched;
        let definitive = !response.success || matched;
        Ok(PostOnceResult {
            success: response.success && matched,
            definitive,
            order_id: response.order_id,
            making_amount: response.making_amount,
            taking_amount: response.taking_amount,
            error_message: if response.success && !matched {
                Some(format!("unexpected FOK status {}", response.status))
            } else {
                response.error_msg
            },
        })
    }

    /// Read only the three account-admission surfaces. The balance response carries the
    /// allowance map for both V2 exchange spenders, so no order/trade pagination is needed.
    pub async fn account_probe_raw(
        &self,
        deadline: tokio::time::Instant,
    ) -> (Vec<RawEvidence>, Option<String>) {
        let deadline = deadline.into_std();
        let mut evidence = Vec::new();
        macro_rules! capture {
            ($endpoint:literal, $future:expr) => {
                match $future.await {
                    Ok(observation) => evidence.push(RawEvidence::HttpResponse(raw_response(
                        $endpoint,
                        observation,
                    ))),
                    Err(error) => match raw_failure(&error, $endpoint, 1) {
                        Some(failure) => {
                            evidence.push(RawEvidence::HttpTransportFailure(failure));
                            return (evidence, None);
                        }
                        None => return (evidence, Some(error.to_string())),
                    },
                }
            };
        }
        capture!("geoblock", self.client.check_geoblock_raw(Some(deadline)));
        capture!(
            "closed-only",
            self.client.closed_only_mode_raw(Some(deadline))
        );
        capture!(
            "balance-allowance",
            self.client
                .balance_allowance_raw(BalanceAllowanceRequest::default(), Some(deadline))
        );
        (evidence, None)
    }

    pub async fn clob_reconciliation_raw(
        &self,
        pending_order_hash: Option<&str>,
        deadline: tokio::time::Instant,
    ) -> (Vec<RawEvidence>, Option<String>) {
        const PAGE_LIMIT: usize = 100;

        let (mut evidence, protocol_failure) = self.account_probe_raw(deadline).await;
        if protocol_failure.is_some()
            || evidence
                .iter()
                .any(|item| matches!(item, RawEvidence::HttpTransportFailure(_)))
        {
            return (evidence, protocol_failure);
        }
        let deadline = deadline.into_std();
        macro_rules! capture {
            ($endpoint:literal, $future:expr) => {
                match $future.await {
                    Ok(observation) => evidence.push(RawEvidence::HttpResponse(raw_response(
                        $endpoint,
                        observation,
                    ))),
                    Err(error) => match raw_failure(&error, $endpoint, 1) {
                        Some(failure) => {
                            evidence.push(RawEvidence::HttpTransportFailure(failure));
                            return (evidence, None);
                        }
                        None => return (evidence, Some(error.to_string())),
                    },
                }
            };
        }
        if let Some(order_hash) = pending_order_hash {
            capture!(
                "exact-order",
                self.client.order_raw(order_hash, Some(deadline))
            );
        }

        let mut cursor = None;
        for _ in 0..PAGE_LIMIT {
            let response = match self
                .client
                .orders_raw(&OrdersRequest::default(), cursor.clone(), Some(deadline))
                .await
            {
                Ok(observation) => raw_response("orders-page", observation),
                Err(error) => match raw_failure(&error, "orders-page", 1) {
                    Some(failure) => {
                        evidence.push(RawEvidence::HttpTransportFailure(failure));
                        return (evidence, None);
                    }
                    None => return (evidence, Some(error.to_string())),
                },
            };
            cursor = match capture_page_and_next_cursor(&mut evidence, response) {
                Ok(cursor) => cursor,
                Err(error) => return (evidence, Some(error)),
            };
            if cursor.is_none() {
                break;
            }
        }
        if cursor.is_some() {
            return (evidence, Some("orders pagination cap reached".to_owned()));
        }

        cursor = None;
        for _ in 0..PAGE_LIMIT {
            let response = match self
                .client
                .trades_raw(&TradesRequest::default(), cursor.clone(), Some(deadline))
                .await
            {
                Ok(observation) => raw_response("trades-page", observation),
                Err(error) => match raw_failure(&error, "trades-page", 1) {
                    Some(failure) => {
                        evidence.push(RawEvidence::HttpTransportFailure(failure));
                        return (evidence, None);
                    }
                    None => return (evidence, Some(error.to_string())),
                },
            };
            cursor = match capture_page_and_next_cursor(&mut evidence, response) {
                Ok(cursor) => cursor,
                Err(error) => return (evidence, Some(error)),
            };
            if cursor.is_none() {
                break;
            }
        }
        if cursor.is_some() {
            return (evidence, Some("trades pagination cap reached".to_owned()));
        }
        (evidence, None)
    }

    #[must_use]
    pub fn deposit_wallet(&self) -> String {
        self.deposit_wallet.to_string()
    }

    #[must_use]
    pub fn owner_signer(&self) -> String {
        self.signer.address().to_string()
    }

    pub fn standard_spender() -> Result<String, CanaryV2Error> {
        contract_config(POLYGON, false)
            .and_then(|config| config.exchange_v2)
            .map(|address| address.to_string())
            .ok_or_else(|| CanaryV2Error::Client("missing standard V2 contract".to_owned()))
    }

    pub fn negrisk_spender() -> Result<String, CanaryV2Error> {
        contract_config(POLYGON, true)
            .and_then(|config| config.exchange_v2)
            .map(|address| address.to_string())
            .ok_or_else(|| CanaryV2Error::Client("missing NegRisk V2 contract".to_owned()))
    }

    #[must_use]
    pub fn take_observations(&self) -> Vec<ResponseObservation> {
        std::mem::take(
            &mut *self
                .observer
                .0
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()),
        )
    }

    #[must_use]
    pub fn take_raw_observations(&self, endpoint_kind: &str) -> Vec<RawHttpResponse> {
        self.take_observations()
            .into_iter()
            .map(|observation| raw_response(endpoint_kind, observation))
            .collect()
    }
}

fn supported_builder_code(builder: B256) -> bool {
    builder == B256::ZERO
}

fn raw_response(endpoint_kind: &str, observation: ResponseObservation) -> RawHttpResponse {
    let source_at = source_at(&observation.headers);
    RawHttpResponse {
        source_id: "polymarket-clob-v2".to_owned(),
        endpoint_kind: endpoint_kind.to_owned(),
        method: observation.method,
        path: observation.path,
        ordered_query: observation.ordered_query,
        status: observation.status,
        headers: observation.headers,
        body: observation.body,
        attempt_ordinal: 1,
        source_at,
        observed_at: observation.observed_at.into(),
        received_at: observation.received_at.into(),
        schema_version: 1,
        parser_version: 1,
        adapter_version: SDK_VERSION.to_owned(),
    }
}

fn raw_failure(
    error: &polymarket_client_sdk_v2::error::Error,
    endpoint_kind: &str,
    attempt_ordinal: u32,
) -> Option<RawTransportFailure> {
    let failure = error.downcast_ref::<TransportFailureObservation>()?;
    Some(RawTransportFailure {
        source_id: "polymarket-clob-v2".to_owned(),
        endpoint_kind: endpoint_kind.to_owned(),
        method: failure.method.clone(),
        path: failure.path.clone(),
        ordered_query: failure.ordered_query.clone(),
        attempt_ordinal,
        observed_at: failure.observed_at.into(),
        received_at: failure.received_at.into(),
        error_class: match failure.error_class {
            TransportFailureClass::Timeout => TransportErrorClass::Timeout,
            TransportFailureClass::Connect => TransportErrorClass::Connect,
            TransportFailureClass::BodyRead => TransportErrorClass::BodyRead,
            TransportFailureClass::Other => TransportErrorClass::Other,
        },
        schema_version: 1,
        parser_version: 1,
        adapter_version: SDK_VERSION.to_owned(),
    })
}

fn local_failure(
    endpoint_kind: &str,
    method: &str,
    path: &str,
    error_class: TransportErrorClass,
    observed_at: OffsetDateTime,
) -> RawTransportFailure {
    RawTransportFailure {
        source_id: "polymarket-clob-v2".to_owned(),
        endpoint_kind: endpoint_kind.to_owned(),
        method: method.to_owned(),
        path: path.to_owned(),
        ordered_query: Vec::new(),
        attempt_ordinal: 1,
        observed_at,
        received_at: OffsetDateTime::now_utc(),
        error_class,
        schema_version: 1,
        parser_version: 1,
        adapter_version: SDK_VERSION.to_owned(),
    }
}

fn source_at(headers: &[(String, String)]) -> Option<OffsetDateTime> {
    headers
        .iter()
        .find(|(name, _)| name.eq_ignore_ascii_case("date"))
        .and_then(|(_, value)| {
            OffsetDateTime::parse(value, &time::format_description::well_known::Rfc2822).ok()
        })
}

fn next_cursor(response: &RawHttpResponse) -> Result<Option<String>, String> {
    if !(200..300).contains(&response.status) {
        return Err(format!(
            "reconciliation page returned HTTP {}",
            response.status
        ));
    }
    let value: serde_json::Value = serde_json::from_slice(&response.body)
        .map_err(|error| format!("reconciliation page is malformed JSON: {error}"))?;
    let cursor = value
        .as_object()
        .and_then(|object| object.get("next_cursor"))
        .and_then(serde_json::Value::as_str)
        .ok_or_else(|| "reconciliation page omitted string next_cursor".to_owned())?;
    if cursor == "LTE=" {
        Ok(None)
    } else if cursor.is_empty() {
        Err("reconciliation page returned an empty next_cursor".to_owned())
    } else {
        Ok(Some(cursor.to_owned()))
    }
}

fn capture_page_and_next_cursor(
    evidence: &mut Vec<RawEvidence>,
    response: RawHttpResponse,
) -> Result<Option<String>, String> {
    evidence.push(RawEvidence::HttpResponse(response));
    evidence
        .last()
        .ok_or_else(|| "reconciliation response capture failed".to_owned())
        .and_then(|observation| match observation {
            RawEvidence::HttpResponse(response) => next_cursor(response),
            RawEvidence::HttpTransportFailure(_) | RawEvidence::Artifact(_) => {
                Err("reconciliation response capture changed kind".to_owned())
            }
        })
}

fn amount_from_u256(value: &U256) -> Result<CollateralAmount, CanaryV2Error> {
    value
        .to_string()
        .parse::<u64>()
        .map(CollateralAmount::from_atomic)
        .map_err(|_| CanaryV2Error::Amount)
}

fn share_from_u256(value: &U256) -> Result<ShareAmount, CanaryV2Error> {
    value
        .to_string()
        .parse::<u64>()
        .map(ShareAmount::from_atomic)
        .map_err(|_| CanaryV2Error::Amount)
}

fn validate_wire(bytes: &[u8]) -> Result<(), CanaryV2Error> {
    let value: serde_json::Value =
        serde_json::from_slice(bytes).map_err(|e| CanaryV2Error::Wire(e.to_string()))?;
    if value.get("orderType").and_then(serde_json::Value::as_str) != Some("FOK")
        // The vendored SDK never serializes `postOnly` for a market order (its market build fixes
        // `post_only: None`); the collateral path must therefore carry no such field at all.
        || value.get("postOnly").is_some()
        || value.get("deferExec").and_then(serde_json::Value::as_bool) != Some(false)
        || value
            .pointer("/order/expiration")
            .and_then(serde_json::Value::as_str)
            != Some("0")
        || value
            .pointer("/order/signatureType")
            .and_then(serde_json::Value::as_u64)
            != Some(3)
    {
        return Err(CanaryV2Error::Wire(
            "required V2 FOK fields are absent or changed".to_owned(),
        ));
    }
    Ok(())
}

/// The EIP-712 verifying contract is also the BUY allowance spender and fill emitter.
#[must_use]
pub const fn buy_exchange(route: PolymarketBuyRoute) -> Address {
    match route {
        PolymarketBuyRoute::Ctf => CTF_EXCHANGE_V2,
        PolymarketBuyRoute::NegRiskCtf => NEG_RISK_CTF_EXCHANGE_V2,
        PolymarketBuyRoute::ExchangeV3 => EXCHANGE_V3,
    }
}

fn buy_domain(route: PolymarketBuyRoute) -> V2OrderDomain {
    let version = match route {
        PolymarketBuyRoute::Ctf | PolymarketBuyRoute::NegRiskCtf => "2",
        PolymarketBuyRoute::ExchangeV3 => "3",
    };
    V2OrderDomain::new(POLYGON, buy_exchange(route), version)
}

impl PreparedPolymarketBuy {
    /// Recompute the typed order hash and verify its route using the existing audit fields.
    pub fn verify_buy_route(&self, route: PolymarketBuyRoute) -> Result<(), CanaryV2Error> {
        let exchange = buy_exchange(route).to_string();
        if self.exchange_domain_version != route.domain_version()
            || self.verifying_contract != exchange
            || self.spender != exchange
            || self.neg_risk != (route == PolymarketBuyRoute::NegRiskCtf)
            || self.side != "BUY"
            || self.order_type != "FOK"
            || self.signature_type != SignatureType::Poly1271 as u8
            || self.maker != self.funder
            || self.signer != self.funder
            || self.expiration != "0"
            || self.post_only
            || self.defer_exec
        {
            return Err(CanaryV2Error::PreparedMismatch);
        }
        if self.order_hash != self.recompute_buy_hash(route)? {
            return Err(CanaryV2Error::PreparedMismatch);
        }
        Ok(())
    }

    /// Compute the SDK's typed-order digest from the retained order facts.
    pub fn recompute_buy_hash(&self, route: PolymarketBuyRoute) -> Result<String, CanaryV2Error> {
        let invalid = |_| CanaryV2Error::PreparedMismatch;
        let salt = U256::from_str_radix(&self.salt, 10).map_err(invalid)?;
        let mut order = OrderV2::default();
        order.salt = salt;
        order.maker = self
            .maker
            .parse()
            .map_err(|_| CanaryV2Error::PreparedMismatch)?;
        order.signer = self
            .signer
            .parse()
            .map_err(|_| CanaryV2Error::PreparedMismatch)?;
        order.tokenId = U256::from_str_radix(&self.token_id.0, 10).map_err(invalid)?;
        order.makerAmount = U256::from(self.maker_collateral.atomic());
        order.takerAmount = U256::from(self.taker_shares.atomic());
        order.side = Side::Buy as u8;
        order.signatureType = self.signature_type;
        order.timestamp = U256::from(self.timestamp_ms);
        order.metadata = self
            .metadata
            .parse()
            .map_err(|_| CanaryV2Error::PreparedMismatch)?;
        order.builder = self
            .builder
            .parse()
            .map_err(|_| CanaryV2Error::PreparedMismatch)?;
        if order.metadata != B256::ZERO || order.builder != B256::ZERO {
            return Err(CanaryV2Error::PreparedMismatch);
        }
        Ok(buy_domain(route).order_hash(&order).to_string())
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used)]

    use polymarket_client_sdk_v2::clob::standard_v2_order_hash;

    use std::sync::atomic::{AtomicU16, AtomicU32, AtomicU64, AtomicUsize, Ordering};
    use std::time::Duration;

    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::{Path as AxumPath, State};
    use axum::http::{HeaderMap, StatusCode, Uri};
    use axum::response::{IntoResponse, Response};
    use axum::routing::{get, post};
    use rust_decimal_macros::dec;
    use serde_json::json;

    use super::*;

    #[derive(Clone)]
    struct ServerState {
        posts: Arc<AtomicUsize>,
        body: Arc<Mutex<Vec<u8>>>,
        content_type: Arc<Mutex<Option<String>>>,
        post_headers: Arc<Mutex<HeaderMap>>,
        redirect_requests: Arc<AtomicUsize>,
        version: Arc<AtomicU32>,
        order_status: Arc<AtomicU16>,
        pause_order_response: Arc<Mutex<Option<tokio::sync::oneshot::Sender<()>>>>,
        geoblock_delay_ms: Arc<AtomicU64>,
        balance_delay_ms: Arc<AtomicU64>,
        orders_calls: Arc<AtomicUsize>,
        second_orders_delay_ms: Arc<AtomicU64>,
        exact_order_calls: Arc<AtomicUsize>,
        order_response: Arc<Mutex<serde_json::Value>>,
    }

    impl Default for ServerState {
        fn default() -> Self {
            Self {
                posts: Arc::new(AtomicUsize::new(0)),
                body: Arc::new(Mutex::new(Vec::new())),
                content_type: Arc::new(Mutex::new(None)),
                post_headers: Arc::new(Mutex::new(HeaderMap::new())),
                redirect_requests: Arc::new(AtomicUsize::new(0)),
                version: Arc::new(AtomicU32::new(2)),
                order_status: Arc::new(AtomicU16::new(200)),
                pause_order_response: Arc::new(Mutex::new(None)),
                geoblock_delay_ms: Arc::new(AtomicU64::new(0)),
                balance_delay_ms: Arc::new(AtomicU64::new(0)),
                orders_calls: Arc::new(AtomicUsize::new(0)),
                second_orders_delay_ms: Arc::new(AtomicU64::new(0)),
                exact_order_calls: Arc::new(AtomicUsize::new(0)),
                order_response: Arc::new(Mutex::new(matched_response())),
            }
        }
    }

    fn matched_response() -> serde_json::Value {
        json!({
            "errorMsg": null,
            "makingAmount": "0.5",
            "takingAmount": "5",
            "orderID": "0xorder",
            "status": "MATCHED",
            "success": true,
            "transactionHashes": [],
            "tradeIds": ["trade-1"]
        })
    }

    async fn version(State(state): State<ServerState>) -> axum::Json<serde_json::Value> {
        axum::Json(json!({"version": state.version.load(Ordering::SeqCst)}))
    }

    async fn order(State(state): State<ServerState>, headers: HeaderMap, body: Bytes) -> Response {
        state.posts.fetch_add(1, Ordering::SeqCst);
        *state.body.lock().unwrap() = body.to_vec();
        *state.content_type.lock().unwrap() = headers
            .get(axum::http::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        *state.post_headers.lock().unwrap() = headers;
        let pause = state.pause_order_response.lock().unwrap().take();
        if let Some(posted) = pause {
            let _ = posted.send(());
            std::future::pending::<()>().await;
        }
        let status = StatusCode::from_u16(state.order_status.load(Ordering::SeqCst)).unwrap();
        let response = state.order_response.lock().unwrap().clone();
        if status.is_redirection() {
            (
                status,
                [(axum::http::header::LOCATION, "/redirected")],
                axum::Json(response),
            )
                .into_response()
        } else {
            (status, axum::Json(response)).into_response()
        }
    }

    async fn geoblock(State(state): State<ServerState>) -> axum::Json<serde_json::Value> {
        let delay = state.geoblock_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        axum::Json(json!({"blocked": false}))
    }

    async fn closed_only() -> axum::Json<serde_json::Value> {
        axum::Json(json!({"closed_only": false}))
    }

    async fn balance(State(state): State<ServerState>) -> axum::Json<serde_json::Value> {
        let delay = state.balance_delay_ms.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        axum::Json(json!({"balance": "400000000", "allowances": {}}))
    }

    async fn orders(State(state): State<ServerState>, uri: Uri) -> axum::Json<serde_json::Value> {
        let call = state.orders_calls.fetch_add(1, Ordering::SeqCst);
        if call == 1 {
            tokio::time::sleep(Duration::from_millis(
                state.second_orders_delay_ms.load(Ordering::SeqCst),
            ))
            .await;
        }
        let has_cursor = uri
            .query()
            .is_some_and(|query| query.contains("next_cursor="));
        axum::Json(json!({
            "data": [],
            "next_cursor": if has_cursor { "LTE=" } else { "abc" }
        }))
    }

    async fn exact_order(
        State(state): State<ServerState>,
        AxumPath(order_id): AxumPath<String>,
    ) -> Response {
        state.exact_order_calls.fetch_add(1, Ordering::SeqCst);
        (StatusCode::NOT_FOUND, axum::Json(json!({"id": order_id}))).into_response()
    }

    async fn server(state: ServerState) -> String {
        let app = Router::new()
            .route("/version", get(version))
            .route("/api/geoblock", get(geoblock))
            .route("/auth/ban-status/closed-only", get(closed_only))
            .route("/balance-allowance", get(balance))
            .route("/data/orders", get(orders))
            .route("/data/order/{order_id}", get(exact_order))
            .route("/order", post(order))
            .with_state(state.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        format!("http://{address}")
    }

    fn synthetic_credentials() -> CanaryV2Credentials {
        CanaryV2Credentials {
            private_key: "0xac0974bec39a17e36ba4a6b4d238ff944bacb478cbed5efcae784d7bf4f2ff80"
                .to_owned(),
            api_key: Uuid::nil().to_string(),
            api_secret: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(),
            api_passphrase: "test-passphrase".to_owned(),
            deposit_wallet: "0x1111111111111111111111111111111111111111".to_owned(),
        }
    }

    async fn make_client(host: &str) -> Result<CanaryV2Client, CanaryV2Error> {
        CanaryV2Client::new(synthetic_credentials(), host).await
    }

    async fn client() -> (CanaryV2Client, ServerState) {
        let state = ServerState::default();
        let host = server(state.clone()).await;
        let client = make_client(&host).await.unwrap();
        (client, state)
    }

    fn buy_request() -> V2BuyRequest {
        V2BuyRequest {
            condition_id: PolymarketConditionId("0xcondition".to_owned()),
            outcome_id: OutcomeId(0),
            token_id: PolymarketTokenId("11".to_owned()),
            limit_price: Price::new(dec!(0.10)).unwrap(),
            shares: ShareAmount::from_atomic(5_000_000),
            maximum_collateral: CollateralAmount::from_atomic(500_000),
            tick_size: Price::new(dec!(0.01)).unwrap(),
            metadata_hashes: vec!["metadata-hash".to_owned()],
        }
    }

    async fn prechange_ordinary_live_signed_order()
    -> polymarket_client_sdk_v2::clob::types::SignedOrder {
        use polymarket_client_sdk_v2::clob::types::{OrderPayload, OrderV2, SignableOrder};

        // These fixed values are the variable salt and timestamp inputs to the unchanged V2
        // serializer. The captured fixture below was generated by this exact composer path.
        let mut order = OrderV2::default();
        order.salt = U256::from(705_u64);
        order.maker = Address::from_str("0x1111111111111111111111111111111111111111").unwrap();
        order.signer = order.maker;
        order.tokenId = U256::from(11_u64);
        order.makerAmount = U256::from(500_000_u64);
        order.takerAmount = U256::from(5_000_000_u64);
        order.side = Side::Buy as u8;
        order.signatureType = SignatureType::Poly1271 as u8;
        order.timestamp = U256::from(1_800_000_000_000_u64);
        order.metadata = B256::ZERO;
        order.builder = B256::ZERO;
        let signable = SignableOrder::builder()
            .payload(OrderPayload::new(order, U256::ZERO))
            .order_type(OrderType::FOK)
            .defer_exec(false)
            .build();
        let client = make_client("http://127.0.0.1:9").await.unwrap();
        client.client.set_neg_risk(U256::from(11_u64), false);
        client.client.sign(&client.signer, signable).await.unwrap()
    }

    /// PASS: the unchanged V2 signed-order serializer still produces the exact recorded
    /// ordinary-live POST body for identical salt, timestamp, amounts, identity and signature.
    #[tokio::test]
    async fn ordinary_live_post_body_bytes_match_prechange_fixture() {
        let signed = prechange_ordinary_live_signed_order().await;
        let body = serde_json::to_vec(&signed).unwrap();
        validate_wire(&body).unwrap();
        assert_eq!(
            body,
            include_bytes!("../tests/fixtures/ordinary_live_post_v2.json")
        );
    }

    /// PASS: the production V2 POST seam sends the pre-change fixture without reserialization.
    #[tokio::test]
    async fn ordinary_live_post_sends_recorded_bytes_unchanged() {
        let (client, state) = client().await;
        let mut submission = prepared(&client).await.unwrap();
        let fixture = include_bytes!("../tests/fixtures/ordinary_live_post_v2.json");
        let mut composed: serde_json::Value =
            serde_json::from_slice(&submission.serialized_body).unwrap();
        let mut recorded: serde_json::Value = serde_json::from_slice(fixture).unwrap();
        for body in [&mut composed, &mut recorded] {
            let order = body["order"].as_object_mut().unwrap();
            for variable in ["salt", "timestamp", "signature"] {
                order.remove(variable);
            }
        }
        assert_eq!(composed, recorded, "ordinary-live composer fields changed");
        submission.serialized_body = fixture.to_vec();
        submission.prepared.post_body_hash = blake3::hash(fixture).to_hex().to_string();
        client.post_order_once(submission).await.unwrap();
        assert_eq!(state.posts.load(Ordering::SeqCst), 1);
        assert_eq!(&*state.body.lock().unwrap(), fixture);
    }

    #[test]
    fn only_zero_builder_code_is_reachable() {
        assert!(supported_builder_code(B256::ZERO));
        assert!(!supported_builder_code(B256::repeat_byte(1)));
    }

    async fn prepared(client: &CanaryV2Client) -> Result<PreparedSubmission, CanaryV2Error> {
        client.prepare_buy(buy_request()).await
    }

    fn order_from_submission(
        submission: &PreparedSubmission,
    ) -> polymarket_client_sdk_v2::clob::types::OrderV2 {
        fn u256(value: &serde_json::Value) -> U256 {
            let encoded = value
                .as_str()
                .map(str::to_owned)
                .unwrap_or_else(|| value.to_string());
            U256::from_str(&encoded).unwrap()
        }

        let body: serde_json::Value = serde_json::from_slice(&submission.serialized_body).unwrap();
        let raw = &body["order"];
        let mut order = polymarket_client_sdk_v2::clob::types::OrderV2::default();
        order.salt = u256(&raw["salt"]);
        order.maker = Address::from_str(raw["maker"].as_str().unwrap()).unwrap();
        order.signer = Address::from_str(raw["signer"].as_str().unwrap()).unwrap();
        order.tokenId = u256(&raw["tokenId"]);
        order.makerAmount = u256(&raw["makerAmount"]);
        order.takerAmount = u256(&raw["takerAmount"]);
        assert_eq!(raw["side"].as_str(), Some("BUY"));
        order.side = Side::Buy as u8;
        order.signatureType = u8::try_from(raw["signatureType"].as_u64().unwrap()).unwrap();
        order.timestamp = u256(&raw["timestamp"]);
        order.metadata = B256::from_str(raw["metadata"].as_str().unwrap()).unwrap();
        order.builder = B256::from_str(raw["builder"].as_str().unwrap()).unwrap();
        order
    }

    #[tokio::test]
    async fn standard_market_preparation_binds_standard_exchange_and_hash() {
        let (client, _) = client().await;
        let submission = client
            .prepare_buy_for_market(buy_request(), false)
            .await
            .unwrap();
        let standard = contract_config(POLYGON, false)
            .and_then(|config| config.exchange_v2)
            .unwrap();
        let order = order_from_submission(&submission);

        assert!(!submission.prepared().neg_risk);
        assert_eq!(
            submission.prepared().verifying_contract,
            standard.to_string()
        );
        assert_eq!(submission.prepared().spender, standard.to_string());
        assert_eq!(
            CanaryV2Client::standard_spender().unwrap(),
            standard.to_string()
        );
        assert_eq!(
            submission.prepared().order_hash,
            standard_v2_order_hash(&order).unwrap().to_string()
        );
        assert_eq!(
            submission.prepared().order_hash,
            buy_domain(PolymarketBuyRoute::Ctf)
                .order_hash(&order)
                .to_string()
        );
    }

    #[tokio::test]
    async fn negrisk_market_preparation_binds_negrisk_exchange_and_hash() {
        let (client, _) = client().await;
        let submission = client
            .prepare_buy_for_market(buy_request(), true)
            .await
            .unwrap();
        let negrisk = contract_config(POLYGON, true)
            .and_then(|config| config.exchange_v2)
            .unwrap();
        let order = order_from_submission(&submission);
        let expected_hash = buy_domain(PolymarketBuyRoute::NegRiskCtf)
            .order_hash(&order)
            .to_string();
        let standard_hash = standard_v2_order_hash(&order).unwrap().to_string();

        assert!(submission.prepared().neg_risk);
        assert_eq!(
            submission.prepared().verifying_contract,
            negrisk.to_string()
        );
        assert_eq!(submission.prepared().spender, negrisk.to_string());
        assert_eq!(
            CanaryV2Client::negrisk_spender().unwrap(),
            negrisk.to_string()
        );
        assert_eq!(submission.prepared().order_hash, expected_hash);
        assert_ne!(submission.prepared().order_hash, standard_hash);
    }

    #[tokio::test]
    async fn live_protocol_signed_post() {
        use alloy_primitives::{Signature, hex, keccak256};
        use base64::{Engine as _, engine::general_purpose::URL_SAFE};
        use hmac::{Hmac, Mac as _};
        use sha2::Sha256;

        const FIXED_TIME: u64 = 1_800_000_000_000;
        const ORDER: &str = "Order(uint256 salt,address maker,address signer,uint256 tokenId,uint256 makerAmount,uint256 takerAmount,uint8 side,uint8 signatureType,uint256 timestamp,bytes32 metadata,bytes32 builder)";
        let result = |bytes: &[u8]| {
            serde_json::from_slice::<serde_json::Value>(bytes).unwrap()["result"]
                .as_str()
                .unwrap()
                .to_owned()
        };
        let pinned_domain = result(include_bytes!(
            "../tests/fixtures/protocol_v2/polygon-domain.json"
        ));
        let pinned_domain = hex::decode(pinned_domain.trim_start_matches("0x")).unwrap();
        assert_eq!(pinned_domain[127], 137);
        assert_eq!(&pinned_domain[140..160], EXCHANGE_V3.as_slice());
        let version_offset = usize::from(u16::from_be_bytes(
            pinned_domain[94..96].try_into().unwrap(),
        ));
        assert_eq!(
            &pinned_domain[version_offset + 32..version_offset + 33],
            b"3"
        );
        let mut vector = OrderV2::default();
        vector.salt = U256::from(1);
        vector.maker = Address::with_last_byte(1);
        vector.signer = vector.maker;
        vector.tokenId = U256::from_str(
            "628070999405952474425563474180663021464724362385586824777420498611726188544",
        )
        .unwrap();
        vector.makerAmount = U256::from(1_000_000);
        vector.takerAmount = U256::from(2_000_000);
        vector.signatureType = 3;
        vector.timestamp = U256::from(1_796_692_500_000_u64);
        assert_eq!(
            buy_domain(PolymarketBuyRoute::ExchangeV3)
                .order_hash(&vector)
                .to_string(),
            result(include_bytes!(
                "../tests/fixtures/protocol_v2/polygon-hash-order.json"
            ))
        );

        let prechange = include_bytes!("../tests/fixtures/ordinary_live_post_v2.json");
        for (route, expected_hash) in [
            (
                PolymarketBuyRoute::Ctf,
                Some("0xc255767867203b29820612baf23738cd7e2f6829507508d4e740ca2f1053fb0c"),
            ),
            (
                PolymarketBuyRoute::NegRiskCtf,
                Some("0xceb6d17bdec43277cbe37cc927266e38e7d152133ee5619c5e388de5364e8fd3"),
            ),
            (PolymarketBuyRoute::ExchangeV3, None),
        ] {
            for status in [200, 307, 308] {
                let state = ServerState::default();
                state.order_status.store(status, Ordering::SeqCst);
                let app = Router::new()
                    .route("/time", get(|| async { axum::Json(FIXED_TIME / 1_000) }))
                    .route("/order", post(order))
                    .route(
                        "/redirected",
                        post(|State(state): State<ServerState>| async move {
                            state.redirect_requests.fetch_add(1, Ordering::SeqCst);
                        }),
                    )
                    .route("/api/geoblock", get(geoblock))
                    .route("/auth/ban-status/closed-only", get(closed_only))
                    .route("/balance-allowance", get(balance))
                    .route("/data/order/{order_id}", get(exact_order))
                    .route("/data/orders", get(orders))
                    .route(
                        "/data/trades",
                        get(|| async { axum::Json(json!({"data": [], "next_cursor": "LTE="})) }),
                    )
                    .with_state(state.clone());
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let host = format!("http://{}", listener.local_addr().unwrap());
                let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
                let client =
                    CanaryV2Client::new_with_salt(synthetic_credentials(), &host, Some(|| 705))
                        .await
                        .unwrap();
                let mut request = buy_request();
                if route == PolymarketBuyRoute::ExchangeV3 {
                    request.token_id = PolymarketTokenId(vector.tokenId.to_string());
                }
                let submission = client
                    .prepare_buy_at(request, route, Some(FIXED_TIME))
                    .await
                    .unwrap();
                let audit = submission.prepared.clone();
                audit.verify_buy_route(route).unwrap();
                if let Some(expected) = expected_hash {
                    assert_eq!(audit.order_hash, expected);
                }
                let mut wrong = audit.clone();
                wrong.order_hash = format!("0x{}", "00".repeat(32));
                assert!(wrong.verify_buy_route(route).is_err());
                let body = submission.serialized_body.clone();
                if route == PolymarketBuyRoute::Ctf {
                    assert_eq!(body, prechange);
                }

                let payload: serde_json::Value = serde_json::from_slice(&body).unwrap();
                let wrapped = hex::decode(
                    payload["order"]["signature"]
                        .as_str()
                        .unwrap()
                        .trim_start_matches("0x"),
                )
                .unwrap();
                let length = u16::from_be_bytes(wrapped[wrapped.len() - 2..].try_into().unwrap());
                assert_eq!(usize::from(length), ORDER.len());
                assert_eq!(&wrapped[129..wrapped.len() - 2], ORDER.as_bytes());
                let domain_fields = [
                    keccak256(b"EIP712Domain(string name,string version,uint256 chainId,address verifyingContract)").0,
                    keccak256(b"Polymarket CTF Exchange").0,
                    keccak256(route.domain_version().to_string()).0,
                    U256::from(137).to_be_bytes(),
                    buy_exchange(route).into_word().0,
                ];
                let domain = keccak256(domain_fields.concat());
                assert_eq!(&wrapped[65..97], domain.as_slice());
                if route == PolymarketBuyRoute::ExchangeV3 {
                    assert_eq!(
                        domain.to_string(),
                        result(include_bytes!(
                            "../tests/fixtures/protocol_v2/polygon-domain-separator.json"
                        ))
                    );
                }
                let mut typed_order = vec![[0; 32]];
                typed_order[0] = keccak256(ORDER).0;
                let order = order_from_submission(&submission);
                typed_order.extend([
                    order.salt.to_be_bytes(),
                    order.maker.into_word().0,
                    order.signer.into_word().0,
                    order.tokenId.to_be_bytes(),
                    order.makerAmount.to_be_bytes(),
                    order.takerAmount.to_be_bytes(),
                    U256::from(order.side).to_be_bytes(),
                    U256::from(order.signatureType).to_be_bytes(),
                    order.timestamp.to_be_bytes(),
                    order.metadata.0,
                    order.builder.0,
                ]);
                let contents = keccak256(typed_order.concat());
                assert_eq!(&wrapped[97..129], contents.as_slice());
                let wrapper = keccak256([
                    keccak256(format!("TypedDataSign(Order contents,string name,string version,uint256 chainId,address verifyingContract,bytes32 salt){ORDER}")).0,
                    contents.0, keccak256(b"DepositWallet").0, keccak256(b"1").0,
                    U256::from(137).to_be_bytes(), order.signer.into_word().0, [0; 32],
                ].concat());
                let digest =
                    keccak256([&[0x19, 0x01][..], domain.as_slice(), wrapper.as_slice()].concat());
                assert_ne!(digest.to_string(), audit.order_hash);
                let recovered = Signature::try_from(&wrapped[..65])
                    .unwrap()
                    .recover_address_from_prehash(&digest)
                    .unwrap();
                assert_eq!(recovered, client.signer.address());

                let raw = client.post_order_once(submission).await.unwrap();
                assert_eq!(raw.status, status);
                assert_eq!(state.posts.load(Ordering::SeqCst), 1);
                assert_eq!(state.redirect_requests.load(Ordering::SeqCst), 0);
                assert_eq!(*state.body.lock().unwrap(), body);
                assert_eq!(blake3::hash(&body).to_hex().as_str(), audit.post_body_hash);
                {
                    let headers = state.post_headers.lock().unwrap();
                    assert_eq!(headers["content-type"], "application/json");
                    assert_eq!(headers["poly_address"], recovered.to_checksum(None));
                    assert_eq!(headers["poly_api_key"], Uuid::nil().to_string());
                    assert_eq!(headers["poly_passphrase"], "test-passphrase");
                    let timestamp = headers["poly_timestamp"].to_str().unwrap();
                    assert_eq!(timestamp, (FIXED_TIME / 1_000).to_string());
                    let mut mac = Hmac::<Sha256>::new_from_slice(&[0; 32]).unwrap();
                    mac.update(timestamp.as_bytes());
                    mac.update(b"POST/order");
                    mac.update(&body);
                    assert_eq!(
                        headers["poly_signature"],
                        URL_SAFE.encode(mac.finalize().into_bytes())
                    );
                }
                if status != 200 {
                    let parsed = CanaryV2Client::parse_post_response(&raw).unwrap();
                    assert!(!parsed.success && !parsed.definitive);
                    let (evidence, error) = client
                        .clob_reconciliation_raw(
                            Some(&audit.order_hash),
                            tokio::time::Instant::now() + Duration::from_secs(2),
                        )
                        .await;
                    assert!(error.is_none(), "{error:?}");
                    assert!(
                        evidence
                            .iter()
                            .any(|item| matches!(item, RawEvidence::HttpResponse(r)
                        if r.path == format!("/data/order/{}", audit.order_hash)))
                    );
                    assert_eq!(state.posts.load(Ordering::SeqCst), 1);
                    assert_eq!(state.redirect_requests.load(Ordering::SeqCst), 0);
                }
                server.abort();
            }
        }
    }

    #[tokio::test]
    async fn collateral_path_signs_fractional_minimum_shares_and_zero_builder() {
        let (client, _) = client().await;
        let mut request = buy_request();
        request.maximum_collateral = CollateralAmount::from_atomic(512_345);
        // Tick 0.01 gives the SDK's signed taker quantity four decimal places.
        request.shares = ShareAmount::from_atomic(5_123_400);
        let submission = client.prepare_buy_for_market(request, false).await.unwrap();
        let order = order_from_submission(&submission);

        assert_eq!(submission.prepared().maker_collateral.atomic(), 512_345);
        assert_eq!(submission.prepared().taker_shares.atomic(), 5_123_400);
        assert!(
            signed_price(
                submission.prepared().maker_collateral,
                submission.prepared().taker_shares,
            )
            .unwrap()
                > submission.prepared().limit_price
        );
        assert_eq!(order.makerAmount, U256::from(512_345u64));
        assert_eq!(order.takerAmount, U256::from(5_123_400u64));
        assert_eq!(order.builder, B256::ZERO);
    }

    #[tokio::test]
    async fn prepares_v2_fok_and_posts_exact_bytes_once() {
        let (client, state) = client().await;
        let submission = prepared(&client).await.unwrap();
        assert_eq!(submission.prepared().order_type, "FOK");
        assert!(!submission.prepared().post_only);
        assert!(!submission.prepared().defer_exec);
        assert_eq!(submission.prepared().worst_case_debit.atomic(), 500_000);
        let version_observations = client.take_observations();
        assert_eq!(version_observations.len(), 1);
        assert_eq!(version_observations[0].path, "/version");

        let raw = client.post_order_once(submission).await.unwrap();
        assert_eq!(raw.path, "/order");
        let result = CanaryV2Client::parse_post_response(&raw).unwrap();
        assert!(result.success);
        assert_eq!(result.order_id, "0xorder");
        assert_eq!(result.making_amount, dec!(0.5));
        assert_eq!(result.taking_amount, dec!(5));
        assert_eq!(state.posts.load(Ordering::SeqCst), 1);
        assert_eq!(
            state.content_type.lock().unwrap().as_deref(),
            Some("application/json")
        );
        let body: serde_json::Value = serde_json::from_slice(&state.body.lock().unwrap()).unwrap();
        assert_eq!(body["orderType"], "FOK");
        assert!(
            body.get("postOnly").is_none(),
            "market orders carry no postOnly field"
        );
        assert_eq!(body["deferExec"], false);
        assert_eq!(body["order"]["makerAmount"], "500000");
        assert_eq!(body["order"]["takerAmount"], "5000000");
    }

    #[tokio::test]
    async fn expired_order_deadline_after_authentication_sends_no_post() {
        let (client, state) = client().await;
        let submission = prepared(&client).await.unwrap();
        let deadline = OffsetDateTime::UNIX_EPOCH;
        let outcome = client
            .post_order_once_with_deadline(submission, Some(deadline))
            .await
            .unwrap();
        assert!(matches!(
            outcome,
            RawPostAttempt::NotAttempted(pe_core_types::ExpiredAt { checked_at })
                if checked_at > deadline
        ));
        assert_eq!(state.posts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn version_mismatch_fails_before_any_post() {
        let state = ServerState::default();
        state.version.store(1, Ordering::SeqCst);
        let host = server(state.clone()).await;
        let client = make_client(&host).await.unwrap();

        assert!(
            prepared(&client).await.is_err(),
            "a V1 venue response must fail V2 preparation closed"
        );
        assert_eq!(state.posts.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn venue_rejection_posts_once_and_fails_closed() {
        let (client, state) = client().await;
        *state.order_response.lock().unwrap() = json!({
            "errorMsg": "rejected",
            "makingAmount": "0",
            "takingAmount": "0",
            "orderID": "",
            "status": "MATCHED",
            "success": false,
            "transactionHashes": [],
            "tradeIds": []
        });

        let raw = client
            .post_order_once(prepared(&client).await.unwrap())
            .await
            .unwrap();
        let result = CanaryV2Client::parse_post_response(&raw).unwrap();
        assert!(!result.success);
        assert_eq!(result.error_message.as_deref(), Some("rejected"));
        assert_eq!(state.posts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn server_error_posts_once_and_fails_closed() {
        let (client, state) = client().await;
        state.order_status.store(500, Ordering::SeqCst);

        let raw = client
            .post_order_once(prepared(&client).await.unwrap())
            .await
            .unwrap();
        let result = CanaryV2Client::parse_post_response(&raw).unwrap();
        assert!(!result.success);
        assert_eq!(result.error_message.as_deref(), Some("HTTP status 500"));
        assert_eq!(state.posts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn caller_timeout_does_not_retry_the_post_seam() {
        let (client, state) = client().await;
        let (posted, received) = tokio::sync::oneshot::channel();
        *state.pause_order_response.lock().unwrap() = Some(posted);
        let post = client.post_order_once(prepared(&client).await.unwrap());
        tokio::pin!(post);
        let arrived = tokio::select! {
            _ = &mut post => false,
            received = tokio::time::timeout(Duration::from_secs(5), received) => {
                matches!(received, Ok(Ok(())))
            }
        };
        assert!(
            arrived,
            "the loopback server must receive the POST before timeout"
        );
        assert!(
            tokio::time::timeout(Duration::from_millis(10), post)
                .await
                .is_err()
        );
        assert_eq!(state.posts.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn authenticated_reconciliation_timeout_retains_exact_request_identity() {
        let (client, state) = client().await;
        state.geoblock_delay_ms.store(100, Ordering::SeqCst);

        let (evidence, protocol_failure) = client
            .clob_reconciliation_raw(
                None,
                tokio::time::Instant::now() + Duration::from_millis(10),
            )
            .await;

        assert!(protocol_failure.is_none());
        assert!(matches!(
            evidence.as_slice(),
            [RawEvidence::HttpTransportFailure(_)]
        ));
        let failure = evidence
            .iter()
            .find_map(|evidence| match evidence {
                RawEvidence::HttpTransportFailure(failure) => Some(failure),
                RawEvidence::HttpResponse(_) | RawEvidence::Artifact(_) => None,
            })
            .expect("transport failure was asserted above");
        assert_eq!(failure.source_id, "polymarket-clob-v2");
        assert_eq!(failure.endpoint_kind, "geoblock");
        assert_eq!(failure.method, "GET");
        assert_eq!(failure.path, "/api/geoblock");
        assert!(failure.ordered_query.is_empty());
        assert_eq!(failure.error_class, TransportErrorClass::Timeout);
    }

    #[tokio::test]
    async fn account_probe_reads_allowances_without_order_or_trade_pagination() {
        let (client, state) = client().await;
        let (evidence, protocol_failure) = client
            .account_probe_raw(tokio::time::Instant::now() + Duration::from_secs(1))
            .await;
        assert!(protocol_failure.is_none());
        let endpoint_kinds = evidence
            .iter()
            .filter_map(|item| match item {
                RawEvidence::HttpResponse(response) => Some(response.endpoint_kind.as_str()),
                RawEvidence::HttpTransportFailure(_) | RawEvidence::Artifact(_) => None,
            })
            .collect::<Vec<_>>();
        assert_eq!(
            endpoint_kinds,
            vec!["geoblock", "closed-only", "balance-allowance"]
        );
        assert_eq!(state.orders_calls.load(Ordering::SeqCst), 0);
        assert_eq!(state.exact_order_calls.load(Ordering::SeqCst), 0);
    }

    #[tokio::test]
    async fn balance_timeout_retains_complete_authenticated_query() {
        let (client, state) = client().await;
        state.balance_delay_ms.store(500, Ordering::SeqCst);

        let (evidence, protocol_failure) = client
            .clob_reconciliation_raw(
                None,
                tokio::time::Instant::now() + Duration::from_millis(100),
            )
            .await;

        assert!(protocol_failure.is_none());
        assert!(matches!(
            evidence.as_slice(),
            [
                RawEvidence::HttpResponse(_),
                RawEvidence::HttpResponse(_),
                RawEvidence::HttpTransportFailure(_)
            ]
        ));
        let failure = evidence
            .iter()
            .find_map(|evidence| match evidence {
                RawEvidence::HttpTransportFailure(failure) => Some(failure),
                RawEvidence::HttpResponse(_) | RawEvidence::Artifact(_) => None,
            })
            .expect("balance transport failure was asserted above");
        assert_eq!(failure.endpoint_kind, "balance-allowance");
        assert_eq!(failure.path, "/balance-allowance");
        assert_eq!(
            failure.ordered_query,
            [
                ("asset_type".to_owned(), "COLLATERAL".to_owned()),
                ("signature_type".to_owned(), "3".to_owned()),
            ]
        );
        assert_eq!(failure.error_class, TransportErrorClass::Timeout);
    }

    #[tokio::test]
    async fn cursor_timeout_retains_the_exact_next_cursor_query() {
        let (client, state) = client().await;
        state.second_orders_delay_ms.store(500, Ordering::SeqCst);

        let (evidence, protocol_failure) = client
            .clob_reconciliation_raw(
                None,
                tokio::time::Instant::now() + Duration::from_millis(100),
            )
            .await;

        assert!(protocol_failure.is_none());
        assert_eq!(evidence.len(), 5);
        let first_page = evidence
            .iter()
            .find_map(|evidence| match evidence {
                RawEvidence::HttpResponse(response) if response.endpoint_kind == "orders-page" => {
                    Some(response)
                }
                RawEvidence::HttpResponse(_)
                | RawEvidence::HttpTransportFailure(_)
                | RawEvidence::Artifact(_) => None,
            })
            .expect("first orders page must be captured");
        assert!(first_page.ordered_query.is_empty());
        let failure = evidence
            .iter()
            .find_map(|evidence| match evidence {
                RawEvidence::HttpTransportFailure(failure) => Some(failure),
                RawEvidence::HttpResponse(_) | RawEvidence::Artifact(_) => None,
            })
            .expect("second orders page must time out");
        assert_eq!(failure.endpoint_kind, "orders-page");
        assert_eq!(failure.path, "/data/orders");
        assert_eq!(
            failure.ordered_query,
            [("next_cursor".to_owned(), "abc".to_owned())]
        );
        assert_eq!(failure.error_class, TransportErrorClass::Timeout);
    }

    #[tokio::test]
    async fn pending_reconciliation_captures_exact_order_hash_lookup() {
        let (client, state) = client().await;
        let (evidence, _) = client
            .clob_reconciliation_raw(
                Some("0xexact-order-hash"),
                tokio::time::Instant::now() + Duration::from_secs(1),
            )
            .await;

        let exact = evidence
            .iter()
            .find_map(|evidence| match evidence {
                RawEvidence::HttpResponse(response) if response.endpoint_kind == "exact-order" => {
                    Some(response)
                }
                RawEvidence::HttpResponse(_)
                | RawEvidence::HttpTransportFailure(_)
                | RawEvidence::Artifact(_) => None,
            })
            .expect("exact order response must be captured");
        assert_eq!(exact.method, "GET");
        assert_eq!(exact.path, "/data/order/0xexact-order-hash");
        assert!(exact.ordered_query.is_empty());
        assert_eq!(exact.status, 404);
        assert_eq!(state.exact_order_calls.load(Ordering::SeqCst), 1);
    }

    #[test]
    fn successful_nonmatched_fok_response_is_not_accepted() {
        let raw = RawHttpResponse {
            source_id: "test".to_owned(),
            endpoint_kind: "order-post".to_owned(),
            method: "POST".to_owned(),
            path: "/order".to_owned(),
            ordered_query: Vec::new(),
            status: 200,
            headers: Vec::new(),
            body: serde_json::to_vec(&json!({
                "errorMsg": null,
                "makingAmount": "0.5",
                "takingAmount": "5",
                "orderID": "0xorder",
                "status": "LIVE",
                "success": true,
                "transactionHashes": [],
                "tradeIds": []
            }))
            .unwrap(),
            attempt_ordinal: 1,
            source_at: None,
            observed_at: OffsetDateTime::now_utc(),
            received_at: OffsetDateTime::now_utc(),
            schema_version: 1,
            parser_version: 1,
            adapter_version: SDK_VERSION.to_owned(),
        };
        let result = CanaryV2Client::parse_post_response(&raw).unwrap();
        assert!(!result.success);
        assert_eq!(result.order_id, "0xorder");
        assert!(
            result
                .error_message
                .unwrap()
                .contains("unexpected FOK status")
        );
    }

    #[test]
    fn malformed_orders_page_is_retained_before_protocol_failure() {
        let mut responses = Vec::new();
        let response = reconciliation_page("orders-page", 200, b"not-json".to_vec());
        assert!(capture_page_and_next_cursor(&mut responses, response).is_err());
        assert_eq!(responses.len(), 1);
        let response = responses
            .iter()
            .find_map(|evidence| match evidence {
                RawEvidence::HttpResponse(response) => Some(response),
                RawEvidence::HttpTransportFailure(_) | RawEvidence::Artifact(_) => None,
            })
            .expect("response evidence was just captured");
        assert_eq!(response.endpoint_kind, "orders-page");
        assert_eq!(response.body, b"not-json");
    }

    #[test]
    fn non_success_trades_page_is_retained_before_protocol_failure() {
        let mut responses = Vec::new();
        let response = reconciliation_page("trades-page", 503, b"unavailable".to_vec());
        assert!(capture_page_and_next_cursor(&mut responses, response).is_err());
        assert_eq!(responses.len(), 1);
        let response = responses
            .iter()
            .find_map(|evidence| match evidence {
                RawEvidence::HttpResponse(response) => Some(response),
                RawEvidence::HttpTransportFailure(_) | RawEvidence::Artifact(_) => None,
            })
            .expect("response evidence was just captured");
        assert_eq!(response.endpoint_kind, "trades-page");
        assert_eq!(response.status, 503);
    }

    fn reconciliation_page(endpoint_kind: &str, status: u16, body: Vec<u8>) -> RawHttpResponse {
        RawHttpResponse {
            source_id: "test".to_owned(),
            endpoint_kind: endpoint_kind.to_owned(),
            method: "GET".to_owned(),
            path: "/data/page".to_owned(),
            ordered_query: Vec::new(),
            status,
            headers: Vec::new(),
            body,
            attempt_ordinal: 1,
            source_at: None,
            observed_at: OffsetDateTime::now_utc(),
            received_at: OffsetDateTime::now_utc(),
            schema_version: 1,
            parser_version: 1,
            adapter_version: SDK_VERSION.to_owned(),
        }
    }
}
