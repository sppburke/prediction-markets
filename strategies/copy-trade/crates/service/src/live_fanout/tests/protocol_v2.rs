use super::*;
use axum::{Json, Router, extract::State, http::Uri, response::IntoResponse, routing::get};
use pe_venue_polymarket::{
    CanaryV2Client, CanaryV2Credentials, EXCHANGE_V3, PreparedPolymarketBuy, V2BuyRequest,
};
use serde_json::{Value, json};

const GAMMA: &[u8] = include_bytes!(
    "../../../../../../../venues/polymarket-intl/venue/tests/fixtures/protocol_v2/gamma-active-admission.json"
);
const LONG: &[u8] = include_bytes!(
    "../../../../../../../venues/polymarket-intl/venue/tests/fixtures/protocol_v2/clob-active-long.json"
);
const COMPACT: &[u8] = include_bytes!(
    "../../../../../../../venues/polymarket-intl/venue/tests/fixtures/protocol_v2/clob-active-compact.json"
);
const BOOK: &[u8] = include_bytes!(
    "../../../../../../../venues/polymarket-intl/venue/tests/fixtures/protocol_v2/clob-active-book.json"
);
const PUBLIC_FILL: &[u8] = include_bytes!(
    "../../../../../../../venues/polymarket-intl/venue/tests/fixtures/protocol_v2/polygon-fill-receipt.json"
);
const TX: &str = "0xa5ea1c26c6d72c13f0021f47327c46f785b25abedad206f4891fa734ae96a8c0";

fn now() -> OffsetDateTime {
    OffsetDateTime::from_unix_timestamp(1_796_693_466).unwrap()
}

fn protocol_payloads() -> [Value; 4] {
    [GAMMA, LONG, COMPACT, BOOK].map(|bytes| serde_json::from_slice(bytes).unwrap())
}

fn condition() -> PolymarketConditionId {
    PolymarketConditionId(
        protocol_payloads()[0][0]["conditionId"]
            .as_str()
            .unwrap()
            .to_owned(),
    )
}

fn position() -> pe_core_types::PolymarketTokenId {
    pe_core_types::PolymarketTokenId(
        protocol_payloads()[0][0]["positionIds"][0]
            .as_str()
            .unwrap()
            .to_owned(),
    )
}

fn economics(route: PolymarketBuyRoute) -> EconomicPrepared {
    let mut economic = finality_prepared().economic;
    economic.market.condition_id = synthetic_condition();
    economic.market.market_id = economic.market.condition_id.0.clone();
    economic.market.token_id = match route {
        PolymarketBuyRoute::ExchangeV3 => {
            pe_core_types::PolymarketTokenId(synthetic_ids()[0].clone())
        }
        _ => pe_core_types::PolymarketTokenId("123".to_owned()),
    };
    economic.admission.market.observed_at_unix = now().unix_timestamp();
    economic.admission.settlement.observed_at_unix = now().unix_timestamp();
    economic.balance.chase_ceiling = Price::ONE;
    economic.risk.snapshot.per_trade_cap_bps = 10_000;
    economic.sizing.mode = SizingModeAudit::Dollar { usd: dec!(5.2965) };
    economic
}

fn sources_for(economic: &EconomicPrepared, payloads: [&[u8]; 4]) -> Vec<EventEnvelope> {
    let receipts = economic.admission.receipts;
    [
        (receipts.gamma, GAMMA_MARKETS_SOURCE_ID),
        (receipts.clob_long, CLOB_LONG_MARKET_SOURCE_ID),
        (receipts.clob_compact, CLOB_COMPACT_MARKET_SOURCE_ID),
        (economic.book_receipt, CLOB_BOOK_SOURCE_ID),
    ]
    .into_iter()
    .zip(payloads)
    .map(|((receipt, id), payload)| {
        let mut envelope = source_envelope(receipt, id, payload.to_vec(), now());
        if id == GAMMA_MARKETS_SOURCE_ID {
            envelope.schema_version = GAMMA_MARKETS_SCHEMA_VERSION;
            envelope.parser_version = GAMMA_MARKETS_PARSER_VERSION;
        }
        envelope
    })
    .collect()
}

fn replay(
    economic: &EconomicPrepared,
    sources: &[EventEnvelope],
) -> Result<SourceBackedEconomicReplay, EconomicReplayError> {
    replay_economic_market_and_book(
        economic,
        unix_millis_i64(now()),
        CollateralAmount::from_atomic(10_000_000),
        None,
        true,
        |receipt| {
            let source = sources
                .iter()
                .find(|source| {
                    source.seq == receipt.sequence && source.this_hash == receipt.this_hash
                })
                .ok_or_else(|| economic_replay_error("missing exact fixture receipt"))?;
            Ok(RecordedEconomicSource {
                payload: source.payload.clone(),
                observed_at: source.observed_at.clone(),
                received_at: source.received_at.clone(),
                source_id: source.source_id.0.clone(),
                schema_version: source.schema_version,
                parser_version: source.parser_version,
                content_type: source.content_type.clone(),
            })
        },
    )
}

const SYNTHETIC_GROUP: &str = "0xee";

fn valid_wire(route: PolymarketBuyRoute) -> [Value; 4] {
    let condition = synthetic_condition();
    if route == PolymarketBuyRoute::ExchangeV3 {
        return wire_with_position_ids(&condition, &synthetic_ids());
    }
    let [mut gamma, mut long, mut compact, mut book] =
        economic_source_payloads_with_end(&condition.0, None, Some(SYNTHETIC_GROUP))
            .map(|body| serde_json::from_slice::<Value>(&body).unwrap());
    gamma[0]["version"] = json!("v1");
    long["version"] = json!("v1");
    compact["v"] = json!("v1");
    book["version"] = json!("v1");
    book["asks"] = json!([{"price":"0.80","size":"100"}]);
    [gamma, long, compact, book]
}

fn wire_with_position_ids(condition: &PolymarketConditionId, ids: &[String; 2]) -> [Value; 4] {
    let [mut gamma, mut long, mut compact, mut book] =
        economic_source_payloads_with_end(&condition.0, None, Some(SYNTHETIC_GROUP))
            .map(|body| serde_json::from_slice::<Value>(&body).unwrap());
    gamma[0]["version"] = json!("v2");
    gamma[0]["positionIds"] = json!(ids);
    long["version"] = json!("v2");
    compact["v"] = json!("v2");
    compact["fd"]["r"] = serde_json::from_str("0.07").unwrap();
    book["version"] = json!("v2");
    book["asks"] = json!([{"price":"0.499","size":"100"}]);
    book["tick_size"] = json!("0.001");
    for (index, id) in ids.iter().enumerate() {
        long["tokens"][index]["token_id"] = json!(id);
        compact["t"][index]["t"] = json!(id);
    }
    book["asset_id"] = json!(ids[0]);
    [gamma, long, compact, book]
}

async fn protocol_server(
    wire: Arc<Mutex<[Value; 4]>>,
    requests: Arc<Mutex<Vec<Uri>>>,
) -> (String, tokio::task::JoinHandle<()>) {
    type WireState = (Arc<Mutex<[Value; 4]>>, Arc<Mutex<Vec<Uri>>>);
    async fn market(
        State((wire, requests)): State<WireState>,
        uri: Uri,
    ) -> axum::response::Response {
        let path = uri.path();
        let index = if path == "/markets" {
            if !uri
                .query()
                .is_some_and(|query| query.starts_with("condition_ids="))
            {
                return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            0
        } else if path.starts_with("/markets/") {
            if requests
                .lock()
                .unwrap()
                .iter()
                .any(|request| request.path() == path)
            {
                return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            1
        } else if path.starts_with("/clob-markets/") {
            2
        } else if path == "/book" {
            3
        } else {
            return axum::http::StatusCode::NOT_FOUND.into_response();
        };
        requests.lock().unwrap().push(uri);
        Json(wire.lock().unwrap()[index].clone()).into_response()
    }
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let server = tokio::spawn(async move {
        axum::serve(
            listener,
            Router::new()
                .fallback(get(market))
                .with_state((wire, requests)),
        )
        .await
        .unwrap();
    });
    (format!("http://{address}"), server)
}

async fn sign(
    host: &str,
    replay: &SourceBackedEconomicReplay,
    route: PolymarketBuyRoute,
) -> PreparedPolymarketBuy {
    let client = CanaryV2Client::new_for_scenario(
        CanaryV2Credentials {
            private_key: format!("0x{:064x}", 1),
            api_key: "00000000-0000-0000-0000-000000000000".to_owned(),
            api_secret: "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=".to_owned(),
            api_passphrase: "fixture".to_owned(),
            deposit_wallet: format!("0x{}", "11".repeat(20)),
        },
        host,
        || 42,
    )
    .await
    .unwrap();
    let request = V2BuyRequest {
        condition_id: replay.admission.market.condition_id.clone(),
        outcome_id: OutcomeId(0),
        token_id: replay.admission.market.ordered_outcome_token_ids[0].clone(),
        limit_price: replay.sized.ladder.limit_price,
        shares: replay.sized.ladder.shares,
        maximum_collateral: replay.sized.ladder.worst_case_debit,
        tick_size: replay.admission.market.minimum_tick_size,
        metadata_hashes: Vec::new(),
    };
    client
        .prepare_buy_for_scenario(
            request,
            route,
            u64::try_from(unix_millis_i64(now())).unwrap(),
        )
        .await
        .unwrap()
        .prepared()
        .clone()
}

#[tokio::test]
async fn live_protocol_admission_matrix() {
    let checked = validate_live_protocol_market(
        GAMMA,
        LONG,
        &condition(),
        now().unix_timestamp(),
        LIVE_MARKET_FRESHNESS_SECS,
    )
    .unwrap();
    assert_eq!(checked.buy_route, Some(PolymarketBuyRoute::ExchangeV3));
    assert_eq!(
        checked.ordered_outcome_token_ids.clone().map(|id| id.0),
        layout_position_ids(&condition())
    );
    let [gamma, _, _, _] = protocol_payloads();
    assert_eq!(
        gamma[0]["positionIds"],
        json!(checked.ordered_outcome_token_ids.clone().map(|id| id.0))
    );
    parse_compact_market(COMPACT, &condition(), &checked.ordered_outcome_token_ids).unwrap();
    corroborate_clob_version(COMPACT, true, PolymarketBuyRoute::ExchangeV3).unwrap();
    corroborate_clob_version(BOOK, false, PolymarketBuyRoute::ExchangeV3).unwrap();
    let raw_book = crate::clob_book::OrderBook::from_book_json_with_identity(BOOK).unwrap();
    raw_book
        .validate_identity(&position().0, Some(&condition().0))
        .unwrap();

    let clock = Arc::new(now);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let condition = synthetic_condition();
    let ids = synthetic_ids();
    let wire = Arc::new(Mutex::new(valid_wire(PolymarketBuyRoute::Ctf)));
    let (host, server) = protocol_server(wire.clone(), requests.clone()).await;
    let source_dir = tempdir().unwrap();
    let source_db = Arc::new(PaperStateDb::open(&source_dir.path().join("paper.db")).unwrap());
    let source_owner = fanout_state(
        &source_dir,
        source_db,
        armed_snapshot("account"),
        &host,
        None,
    );
    let source_log = &source_owner.config.source_log;
    let source_index = &source_owner.config.source_receipts;
    let http = &source_owner.config.http;
    let builder = LiveAdmissionBuilder::new(http.clone(), &host, &host, source_log.clone())
        .with_clock(clock.clone());
    let book_fetcher = ReqwestClobBookFetcher::new(http.clone())
        .with_base_url(host.clone())
        .with_source_log(source_log.clone())
        .with_clock(clock);

    for route in [PolymarketBuyRoute::Ctf, PolymarketBuyRoute::ExchangeV3] {
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let mut state = fanout_state(&dir, db, armed_snapshot("account"), &host, None);
        state.config.source_log = source_log.clone();
        state.config.source_receipts = source_index.clone();
        let mut responses = valid_wire(route);
        for (index, field) in [(1, "version"), (2, "v"), (3, "version")] {
            responses[index].as_object_mut().unwrap().remove(field);
        }
        requests.lock().unwrap().clear();
        *wire.lock().unwrap() = responses.clone();
        let admission = builder.build_for_live(&condition, now()).await.unwrap();
        assert_eq!(admission.market.buy_route, Some(route));
        let token = &admission.market.ordered_outcome_token_ids[0];
        let mut actual = economics(route);
        assert_eq!(token, &actual.market.token_id);
        let book = book_fetcher
            .fetch_book_for_route(&condition.0, &token.0, Some(route))
            .await
            .unwrap();
        assert!(requests.lock().unwrap().iter().any(|uri| {
            uri.path() == "/book" && uri.query() == Some(&format!("token_id={token}"))
        }));
        actual.admission.receipts = admission.receipts;
        actual.book_receipt = book.source_receipt.unwrap();
        let sources = [
            admission.receipts.gamma,
            admission.receipts.clob_long,
            admission.receipts.clob_compact,
            actual.book_receipt,
        ]
        .map(|receipt| source_index.source_envelope(receipt).unwrap());
        let verified = replay(&actual, &sources).unwrap();
        let signed = sign(&host, &verified, route).await;
        assert_eq!(signed.token_id, *token);
        signed.verify_buy_route(route).unwrap();
        let audit = LiveAdmissionArtifactAudit::new(
            &admission.market,
            &admission.settlement,
            admission.fee_schedule,
            admission.receipts,
        );
        assert!(ensure_target_membership(&state, &audit).await);
        assert_eq!(
            state
                .config
                .paper_state
                .market_membership(&condition.0)
                .unwrap(),
            Some(pe_paper_state::MarketMembership::Grouped(
                SYNTHETIC_GROUP.to_owned()
            ))
        );
        assert_eq!(
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|uri| uri.path().starts_with("/markets/"))
                .count(),
            1
        );
    }

    for (field, range, bytes) in [
        ("padding", 64..66, "02"),
        ("module", 2..4, "02"),
        ("arity", 36..40, "0001"),
        ("condition index", 60..64, "0001"),
    ] {
        let route = PolymarketBuyRoute::ExchangeV3;
        let mut invalid = condition.clone();
        invalid.0.replace_range(range, bytes);
        let ids = layout_position_ids(&invalid);
        let responses = wire_with_position_ids(&invalid, &ids);
        requests.lock().unwrap().clear();
        *wire.lock().unwrap() = responses.clone();
        assert!(
            builder.build_for_live(&invalid, now()).await.is_err(),
            "{field}"
        );

        let mut economic = economics(route);
        economic.market.condition_id = invalid.clone();
        economic.market.market_id = invalid.0;
        economic.market.token_id = pe_core_types::PolymarketTokenId(ids[0].clone());
        let bodies = responses.map(|body| serde_json::to_vec(&body).unwrap());
        assert!(
            replay(
                &economic,
                &sources_for(&economic, bodies.each_ref().map(Vec::as_slice))
            )
            .is_err(),
            "{field}"
        );
    }

    for (index, field, value) in [
        (0, "version", Value::Null),
        (0, "version", json!("v9")),
        (0, "negRisk", Value::Null),
        (0, "negRisk", json!(true)),
        (0, "positionIds", Value::Null),
        (0, "positionIds", json!([ids[1], ids[0]])),
        (0, "positionIds", json!([ids[0], ids[0]])),
        (0, "positionIds", json!(["-1", ids[1]])),
        (0, "positionIds", json!(["0x10", ids[1]])),
        (0, "positionIds", json!(["9".repeat(80), ids[1]])),
        (1, "neg_risk", Value::Null),
        (1, "version", json!("v1")),
        (1, "version", Value::Null),
        (1, "condition_id", json!("wrong")),
        (2, "v", json!(2)),
        (2, "v", json!("v1")),
        (2, "c", json!(format!("0x{}", "44".repeat(32)))),
        (
            2,
            "t",
            json!([{"t":ids[0],"o":"No"},{"t":ids[1],"o":"Yes"}]),
        ),
        (3, "version", Value::Null),
        (3, "version", json!("v1")),
        (3, "asset_id", json!("11")),
    ] {
        let mut responses = valid_wire(PolymarketBuyRoute::ExchangeV3);
        if index == 0 {
            responses[0][0][field] = value;
        } else {
            responses[index][field] = value;
        }
        requests.lock().unwrap().clear();
        *wire.lock().unwrap() = responses.clone();
        let fresh = builder.build_for_live(&condition, now()).await;
        if index == 3 {
            let admission = fresh.unwrap();
            assert!(
                book_fetcher
                    .fetch_book_for_route(&condition.0, &ids[0], admission.market.buy_route,)
                    .await
                    .is_err(),
                "{field}"
            );
        } else {
            assert!(fresh.is_err(), "{field}");
        }
        let bodies = responses.map(|body| serde_json::to_vec(&body).unwrap());
        let economic = economics(PolymarketBuyRoute::ExchangeV3);
        assert!(
            replay(
                &economic,
                &sources_for(&economic, bodies.each_ref().map(Vec::as_slice))
            )
            .is_err(),
            "{field}"
        );
    }
    server.abort();
    use super::unattended_scenario::{OrderFrameCase, crash_after_order_post};
    for case in [OrderFrameCase::Matching, OrderFrameCase::MissingLiveAlias] {
        crash_after_order_post(PolymarketBuyRoute::ExchangeV3, case).await;
    }
}

fn account_with_allowance(
    binding: &LiveAccountBindingAudit,
    cash: u64,
    allowances: Value,
) -> pe_execution_core::LiveAccountStateAudit {
    let mut fixture =
        account_state_fixture_for_binding(CollateralAmount::from_atomic(cash), now(), binding);
    let RawHttpAttempt::Response(balance) = &mut fixture.evidence[2] else {
        unreachable!()
    };
    balance.body = serde_json::to_vec(&json!({
        "balance": cash.to_string(), "allowances": allowances,
    }))
    .unwrap();
    let classified = classify_live_account_responses(
        &fixture.evidence,
        &EXCHANGE_V3.to_string(),
        &fixture.request_descriptor_hashes,
        None,
        binding,
    )
    .unwrap();
    let LiveAccountResponseClassification::State(account) = classified else {
        panic!("valid fixture account responses");
    };
    account.audit().unwrap()
}

#[tokio::test]
async fn live_protocol_fill_and_reserve() {
    let route = PolymarketBuyRoute::ExchangeV3;
    let public: Value = serde_json::from_slice(PUBLIC_FILL).unwrap();
    let log = public["result"]["logs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|log| log["logIndex"].as_str() == Some("0x2bd"))
        .unwrap();
    let mut public_order = finality_prepared().prepared;
    public_order.verifying_contract = EXCHANGE_V3.to_string();
    public_order.spender = EXCHANGE_V3.to_string();
    public_order.exchange_domain_version = 3;
    public_order.order_hash = log["topics"][1].as_str().unwrap().to_owned();
    public_order.maker = format!("0x{}", &log["topics"][2].as_str().unwrap()[26..]);
    public_order.token_id = pe_core_types::PolymarketTokenId(
        "628070999405952474425563474180663021464724362385586824777420498611726188545".to_owned(),
    );
    let receipt = parse_receipt_response(PUBLIC_FILL, TX).unwrap().unwrap();
    let fills = pe_venue_polymarket::decode_order_fills(&receipt, &public_order).unwrap();
    assert_eq!(fills.len(), 1);
    assert_eq!(fills[0].log_index, 701);
    assert_eq!(fills[0].principal.atomic(), 99_999_900);
    assert_eq!(fills[0].quantity.atomic(), 100_100_000);
    assert_eq!(fills[0].fee.atomic(), 0);

    let condition = synthetic_condition();
    let ids = synthetic_ids();
    let base = economics(route);
    let bodies =
        wire_with_position_ids(&condition, &ids).map(|body| serde_json::to_vec(&body).unwrap());
    let sources = sources_for(&base, bodies.each_ref().map(Vec::as_slice));
    let verified = replay(&base, &sources).unwrap();
    assert_eq!(verified.sized.ladder.best_ask, Price(dec!(0.499)));
    assert_eq!(verified.sized.ladder.limit_price, Price(dec!(0.499)));
    assert_eq!(verified.sized.ladder.worst_case_debit.atomic(), 4_950_000);
    assert_eq!(verified.sized.reserve.atomic(), 346_500);
    let legacy_reserve = pe_venue_polymarket::fee_reserve(
        verified.admission.fee_schedule,
        verified.sized.ladder.worst_case_debit,
        verified.sized.ladder.best_ask,
        verified.sized.ladder.limit_price,
    )
    .unwrap();
    assert_eq!(legacy_reserve.atomic(), 173_600);
    let account_id = AccountId::new("account").unwrap();
    let binding =
        account_binding_fixture(&account_id, "0x1111111111111111111111111111111111111111");
    let mut prepared = finality_prepared();
    prepared.identity.config_hash = base.applied_configuration_hash.clone();
    prepared
        .identity
        .fill_projection
        .as_mut()
        .unwrap()
        .market_id = condition.0.clone();
    prepared.prepared = sign("http://127.0.0.1:9", &verified, route).await;
    prepared.economic = EconomicPrepared::compose(EconomicInputs {
        market: base.market.clone(),
        admission: &verified.admission,
        plan: &verified.sized.ladder,
        book_receipt: base.book_receipt,
        observation: None,
        sizing_mode: base.sizing.mode,
        budget: verified.sized.budget,
        slippage_rate: Decimal::ZERO,
        risk: base.risk.clone(),
        cash_before: CollateralAmount::from_atomic(10_000_000),
        price_impact_cap_bps: 100,
        chase_ceiling: base.balance.chase_ceiling,
        band_floor: base.balance.band_floor,
        band_ceiling_exclusive: base.balance.band_ceiling_exclusive,
        applied_configuration_hash: base.applied_configuration_hash.clone(),
    })
    .unwrap();
    verified
        .recompose(
            &prepared.economic,
            base.risk.clone(),
            base.applied_configuration_hash,
        )
        .unwrap();
    let required = prepared.economic.balance.worst_case_debit;
    assert_eq!(required.atomic(), 5_296_500);
    let spender = EXCHANGE_V3.to_string();
    for (cash, allowances, expectation) in [
        (
            required.atomic(),
            json!({spender.clone(): required.atomic().to_string()}),
            pe_execution_core::LiveAdmissionVerdict::Approved,
        ),
        (
            required.atomic(),
            json!({pe_venue_polymarket::CTF_EXCHANGE_V2.to_string(): required.atomic().to_string()}),
            pe_execution_core::LiveAdmissionVerdict::Refused(
                LiveAdmissionRefusal::InsufficientAllowance {
                    required,
                    available: CollateralAmount::ZERO,
                },
            ),
        ),
        (
            required.atomic(),
            json!({}),
            pe_execution_core::LiveAdmissionVerdict::Refused(
                LiveAdmissionRefusal::InsufficientAllowance {
                    required,
                    available: CollateralAmount::ZERO,
                },
            ),
        ),
        (
            required.atomic(),
            json!({spender.clone(): (required.atomic()-1).to_string()}),
            pe_execution_core::LiveAdmissionVerdict::Refused(
                LiveAdmissionRefusal::InsufficientAllowance {
                    required,
                    available: CollateralAmount::from_atomic(required.atomic() - 1),
                },
            ),
        ),
        (
            required.atomic() - 1,
            json!({spender.clone(): required.atomic().to_string()}),
            pe_execution_core::LiveAdmissionVerdict::Refused(
                LiveAdmissionRefusal::InsufficientBalance {
                    required,
                    available: CollateralAmount::from_atomic(required.atomic() - 1),
                },
            ),
        ),
    ] {
        let state = account_with_allowance(&binding, cash, allowances);
        let admission = approved_admission(&prepared);
        assert_eq!(
            classify_live_admission(LiveAdmissionClassificationInput {
                evaluated_at: now(),
                requested_mode: LiveControlMode::LiveTiny,
                effective_mode: LiveControlMode::LiveTiny,
                frozen_binding: &admission.frozen_binding,
                current_binding: &admission.current_binding,
                identity: &admission.identity,
                condition_id: &prepared.economic.market.condition_id,
                outcome_id: OutcomeId(0),
                token_id: &prepared.economic.market.token_id,
                admission: &prepared.economic.admission,
                ladder: &prepared.economic.ladder,
                economic: &prepared.economic,
                account: LiveAdmissionAccountEvidence::State(&state),
            })
            .unwrap(),
            expectation
        );
    }
    prepared.account_state = account_with_allowance(
        &binding,
        10_000_000,
        json!({spender: required.atomic().to_string()}),
    );

    let hash = format!("0x{}", "11".repeat(32));
    let synthetic = |emitter: String, order_hash: &str, no_logs: bool| {
        let mut receipt: Value = serde_json::from_slice(&receipt_for_transaction(
            &hash, 7, 4_950_000, 10_000_000, 174_980,
        ))
        .unwrap();
        if no_logs {
            receipt["result"]["logs"] = json!([]);
        } else {
            let log = &mut receipt["result"]["logs"][0];
            log["address"] = json!(emitter);
            log["topics"][1] = json!(order_hash);
            let mut data = log["data"].as_str().unwrap().to_owned();
            data.replace_range(66..130, condition.0.trim_start_matches("0x"));
            log["data"] = json!(data);
        }
        serde_json::to_vec(&receipt).unwrap()
    };
    let signed_hash = prepared.prepared.order_hash.clone();
    let exact = synthetic(EXCHANGE_V3.to_string(), &signed_hash, false);
    let collect = |prepared: Box<pe_execution_core::LiveOrderPreparedAudit>, head, body| {
        let hash = hash.clone();
        async move {
            collect_order_finality(
                &FakePolygonRpc::new(head).with_receipt(body),
                vec![PendingOrderFinality {
                    prepared_journal_seq: 3,
                    prepared: prepared.into(),
                    transaction_hashes: vec![hash],
                    immutable_receipts: BTreeMap::new(),
                }],
            )
            .await
            .pop()
            .unwrap()
            .disposition
        }
    };
    let mut too_low = prepared.clone();
    too_low.economic.fee.reserve = legacy_reserve;
    assert!(matches!(
        collect(too_low, 101, exact.clone()).await,
        OrderFinalityDisposition::Conflict { .. }
    ));
    for incorrect in [
        synthetic(
            pe_venue_polymarket::CTF_EXCHANGE_V2.to_string(),
            &signed_hash,
            false,
        ),
        synthetic(
            EXCHANGE_V3.to_string(),
            &format!("0x{}", "ff".repeat(32)),
            false,
        ),
        synthetic(EXCHANGE_V3.to_string(), &signed_hash, true),
    ] {
        assert!(matches!(
            collect(prepared.clone(), 101, incorrect).await,
            OrderFinalityDisposition::Conflict { .. }
        ));
    }
    assert!(matches!(
        collect(prepared.clone(), 99, exact.clone()).await,
        OrderFinalityDisposition::Pending { .. }
    ));
    let OrderFinalityDisposition::Finalized(fill) = collect(prepared.clone(), 101, exact).await
    else {
        panic!("full-principal V2 fill should finalize");
    };
    assert_eq!(fill.quantity.atomic(), 10_000_000);
    assert_eq!(fill.fee.atomic(), 174_980);

    let mut baseline = baseline_event(&account_id, 1);
    let LiveJournalPayload::AccountPortfolioMarked(mark) = &mut baseline.payload else {
        unreachable!()
    };
    mark.account_state = account_state_fixture_for_binding(
        CollateralAmount::from_atomic(10_000_000),
        OffsetDateTime::UNIX_EPOCH,
        &binding,
    );
    mark.equity = mark.account_state.collateral_balance;
    let event = |seq, payload| LiveJournalEvent {
        account_id: account_id.clone(),
        seq,
        timestamp: now(),
        payload,
    };
    let mut events = vec![
        baseline,
        approved_admission_event(&account_id, &prepared, 2, now()),
        event(
            3,
            LiveJournalPayload::OrderPrepared(prepared.clone().into()),
        ),
        finality_matched_event(&account_id, &prepared, 4, now()),
    ];
    let mut misbound = events.clone();
    if let LiveJournalPayload::OrderPrepared(order) = &mut misbound[2].payload {
        let order = Arc::make_mut(order);
        order.prepared.exchange_domain_version = 2;
        order.prepared.spender = pe_venue_polymarket::CTF_EXCHANGE_V2.to_string();
        order.prepared.verifying_contract = order.prepared.spender.clone();
        order.prepared.order_hash = order
            .prepared
            .recompute_buy_hash(PolymarketBuyRoute::Ctf)
            .unwrap();
    }
    assert!(matches!(
        derive_with_baseline_evidence(&account_id, &misbound, &sources),
        Err(ProjectionReducerError::IdentityConflict)
    ));
    let baseline_evidence = baseline_sources(&account_id);
    assert!(matches!(
        derive_projection_rows_with_sources(&account_id, &events, &baseline_evidence),
        Err(ProjectionReducerError::InvalidBuyRoute)
    ));
    let selected = projection_source_receipts(&account_id, &events);
    let retained = baseline_evidence
        .into_iter()
        .chain(sources)
        .filter(|source| selected.contains(&(source.seq, source.this_hash)))
        .collect::<Vec<_>>();
    assert_eq!(
        retained.len(),
        3,
        "baseline inventory and exact Gamma receipt"
    );
    let reserved = derive_projection_rows_with_sources(&account_id, &events, &retained).unwrap();
    assert_eq!(reserved.reserved, dec!(5.2965));
    events.push(event(
        5,
        LiveJournalPayload::OrderFillFinalized(fill.clone().into()),
    ));
    events.push(event(
        6,
        LiveJournalPayload::OrderFillFinalized(fill.into()),
    ));
    let derived = derive_projection_rows_with_sources(&account_id, &events, &retained).unwrap();
    assert_eq!(derived.reserved, Decimal::ZERO);
    assert_eq!(derived.fills.len(), 1);
    assert_eq!(derived.fills[0].contracts, dec!(10));
    assert_eq!(dec!(10) - derived.economic_cash.unwrap(), dec!(5.12498));
}

const CLOSED: &[u8] = include_bytes!(
    "../../../../../../../venues/polymarket-intl/venue/tests/fixtures/protocol_v2/clob-closed.json"
);

// Decode the fixture condition independently of the production layout validator.
fn layout_position_ids(condition: &PolymarketConditionId) -> [String; 2] {
    // The first ID uses the final condition byte as-is. This makes both equality checks
    // pass for the bad-padding fixture if the explicit padding check is removed.
    let padding = u8::from_str_radix(&condition.0[64..66], 16).unwrap();
    [padding, 1].map(|outcome| {
        let mut digits = vec![0_u8];
        for offset in (2..64).step_by(2) {
            let byte = u8::from_str_radix(&condition.0[offset..offset + 2], 16).unwrap();
            extend_decimal(&mut digits, byte);
        }
        extend_decimal(&mut digits, outcome);
        digits
            .into_iter()
            .rev()
            .map(|digit| char::from(b'0' + digit))
            .collect()
    })
}

fn extend_decimal(digits: &mut Vec<u8>, byte: u8) {
    let mut carry = u16::from(byte);
    for digit in digits.iter_mut() {
        let value = u16::from(*digit) * 256 + carry;
        *digit = u8::try_from(value % 10).unwrap();
        carry = value / 10;
    }
    while carry != 0 {
        digits.push(u8::try_from(carry % 10).unwrap());
        carry /= 10;
    }
}

pub(super) fn synthetic_condition() -> PolymarketConditionId {
    PolymarketConditionId(format!("0x01{}{}", "42".repeat(16), "00".repeat(15)))
}

pub(super) fn synthetic_ids() -> [String; 2] {
    layout_position_ids(&synthetic_condition())
}

fn synthetic_closed_market() -> Value {
    json!({
        "condition_id": synthetic_condition().0,
        "closed": true,
        "active": false,
        "neg_risk": false,
        "is_50_50_outcome": false,
        "tokens": synthetic_ids().into_iter().zip([("Up", "1", true), ("Down", "0", false)]).map(|(id, (outcome, price, winner))| json!({
            "token_id": id,
            "outcome": outcome,
            "price": price,
            "winner": winner,
        })).collect::<Vec<_>>(),
    })
}

fn v2_fill_stream(
    account: &AccountId,
    at: OffsetDateTime,
    outcomes: &[u8],
) -> (Vec<LiveJournalEvent>, Vec<EventEnvelope>) {
    let binding = account_binding_fixture(account, "0x1111111111111111111111111111111111111111");
    let mut events = vec![baseline_event(account, 1)];
    let mut sources = baseline_sources(account);
    for &outcome in outcomes {
        let tokens = synthetic_ids().map(pe_core_types::PolymarketTokenId);
        let token = tokens[usize::from(outcome)].clone();
        let mut order = finality_prepared();
        order.identity = projection_identity(&format!("v2-outcome-{outcome}"));
        order.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for(&order.identity.dispatch_id, account);
        let projection = order.identity.fill_projection.as_mut().unwrap();
        projection.market_id = synthetic_condition().0;
        projection.outcome_id = i64::from(outcome);
        order.economic.market.condition_id = synthetic_condition();
        order.economic.market.market_id = synthetic_condition().0;
        order.economic.market.outcome_index = outcome;
        order.economic.market.token_id = token.clone();
        order.economic.admission.market.condition_id = synthetic_condition();
        order.economic.admission.market.ordered_outcome_token_ids = tokens;
        order.economic.admission.market.observed_at_unix = at.unix_timestamp();
        order.economic.admission.settlement.condition_id = synthetic_condition();
        order.economic.admission.settlement.observed_at_unix = at.unix_timestamp();
        order.economic.applied_configuration_hash = order.identity.config_hash.clone();
        order.economic.fee.reserve = CollateralAmount::from_atomic(600);
        order.economic.balance.worst_case_debit = CollateralAmount::from_atomic(2_500_600);
        order.prepared.condition_id = synthetic_condition();
        order.prepared.outcome_id = OutcomeId(u16::from(outcome));
        order.prepared.token_id = token;
        order.prepared.exchange_domain_version = 3;
        order.prepared.spender = EXCHANGE_V3.to_string();
        order.prepared.verifying_contract = EXCHANGE_V3.to_string();
        order.prepared.worst_case_debit = order.economic.balance.worst_case_debit;
        order.prepared.order_hash = order
            .prepared
            .recompute_buy_hash(PolymarketBuyRoute::ExchangeV3)
            .unwrap();
        order.account_state = account_with_allowance(
            &binding,
            10_000_000,
            json!({EXCHANGE_V3.to_string(): "10000000"}),
        );
        if sources
            .iter()
            .all(|source| source.source_id.0 != GAMMA_MARKETS_SOURCE_ID)
        {
            let mut source = source_envelope(
                order.economic.admission.receipts.gamma,
                GAMMA_MARKETS_SOURCE_ID,
                serde_json::to_vec(&json!([{
                    "conditionId": synthetic_condition().0,
                    "version": "v2",
                    "negRisk": false,
                    "positionIds": synthetic_ids(),
                }]))
                .unwrap(),
                at,
            );
            source.schema_version = GAMMA_MARKETS_SCHEMA_VERSION;
            source.parser_version = GAMMA_MARKETS_PARSER_VERSION;
            sources.push(source);
        }
        let next = u64::try_from(events.len()).unwrap() + 1;
        let event = |seq, payload| LiveJournalEvent {
            account_id: account.clone(),
            seq,
            timestamp: at,
            payload,
        };
        events.push(approved_admission_event(account, &order, next, at));
        events.push(event(
            next + 1,
            LiveJournalPayload::OrderPrepared(order.clone().into()),
        ));
        let tx = format!("0x{}", format!("{:02x}", 0x51 + outcome).repeat(32));
        let mut matched = finality_matched_event(account, &order, next + 2, at);
        let LiveJournalPayload::OrderReconciled(matched_audit) = &mut matched.payload else {
            unreachable!()
        };
        let LiveJournalOrderOutcome::Matched {
            transaction_hashes, ..
        } = &mut Arc::make_mut(matched_audit).outcome
        else {
            unreachable!()
        };
        *transaction_hashes = vec![tx.clone()];
        events.push(matched);

        let mut finalized = finalized_fill_event(account, &order, next + 3, next + 1);
        finalized.timestamp = at;
        let LiveJournalPayload::OrderFillFinalized(audit) = &mut finalized.payload else {
            unreachable!()
        };
        let audit = Arc::make_mut(audit);
        audit.quantity = ShareAmount::from_atomic(3_125_001);
        audit.matched_logs[0].transaction_hash.clone_from(&tx);
        let RawHttpAttempt::Response(response) = &mut audit.receipts[1] else {
            unreachable!()
        };
        let mut receipt: Value = serde_json::from_slice(&receipt_for_transaction(
            &tx,
            7,
            2_500_000,
            audit.quantity.atomic(),
            120,
        ))
        .unwrap();
        let log = &mut receipt["result"]["logs"][0];
        log["address"] = json!(EXCHANGE_V3.to_string());
        log["topics"][1] = json!(order.prepared.order_hash);
        let mut data = log["data"].as_str().unwrap().to_owned();
        let mut packed = synthetic_condition().0;
        packed.replace_range(64.., &format!("{outcome:02x}"));
        data.replace_range(66..130, packed.trim_start_matches("0x"));
        log["data"] = json!(data);
        response.body = serde_json::to_vec(&receipt).unwrap();
        response.ordered_query[1].1 = json!([tx]).to_string();
        events.push(finalized);
    }
    (events, sources)
}

fn resolution_case(
    account: &AccountId,
    stamp: OffsetDateTime,
    payout: BinaryPayoutVector,
    body: Vec<u8>,
) -> (LiveJournalPayload, EventEnvelope) {
    let receipt = fixture_receipt(85);
    let mut source = source_envelope(receipt, "polymarket.clob.resolution", body, stamp);
    source.schema_version = pe_source_polymarket_public::CLOB_RESOLUTION_SCHEMA_VERSION;
    source.parser_version = pe_source_polymarket_public::CLOB_RESOLUTION_PARSER_VERSION;
    let payload = LiveJournalPayload::ResolutionFinalized(Arc::new(
        pe_execution_core::ResolutionFinalizedAudit {
            condition_id: synthetic_condition(),
            payout_by_outcome_index_json: payout.canonical_json(),
            source_append_receipt: receipt,
        },
    ));
    assert_eq!(account.as_str(), "account");
    (payload, source)
}

#[test]
fn protocol_v2_clob_resolution() {
    let account = AccountId::new("account").unwrap();
    let stamp = now();
    let (events, sources) = v2_fill_stream(&account, stamp, &[0, 1]);
    let payout_for_winner = BinaryPayoutVector::winner(0).unwrap();
    let half = BinaryPayoutVector::from_canonical_json(r#"["0.5","0.5"]"#).unwrap();
    let captured = pe_source_polymarket_public::parse_clob_market(CLOSED)
        .unwrap()
        .resolution_evidence();
    let ordered = layout_position_ids(&condition());
    assert_eq!(
        captured.condition_id.as_deref(),
        Some(condition().0.as_str())
    );
    assert_eq!(
        captured
            .tokens
            .iter()
            .map(|token| token.token_id.as_deref().unwrap())
            .collect::<Vec<_>>(),
        ordered
    );
    assert_eq!(
        captured.payout,
        ClobPayoutResolution::Resolved(payout_for_winner.clone())
    );
    let winner = synthetic_closed_market();
    let mut half_body = winner.clone();
    half_body["is_50_50_outcome"] = json!(true);
    for token in half_body["tokens"].as_array_mut().unwrap() {
        token["winner"] = json!(false);
        token["price"] = json!("0.5");
    }
    let mut reversed = winner.clone();
    reversed["tokens"].as_array_mut().unwrap().reverse();
    let mut unexpected = half_body.clone();
    unexpected["is_50_50_outcome"] = json!(false);
    unexpected["tokens"][0]["price"] = json!("0.25");
    unexpected["tokens"][1]["price"] = json!("0.75");
    for (body, payout, expected, pending) in [
        (
            serde_json::to_vec(&synthetic_closed_market()).unwrap(),
            payout_for_winner.clone(),
            Ok(3_125_001),
            false,
        ),
        (
            serde_json::to_vec(&half_body).unwrap(),
            half,
            Ok(3_125_000),
            false,
        ),
        (
            serde_json::to_vec(&reversed).unwrap(),
            payout_for_winner.clone(),
            Err("mapping"),
            false,
        ),
        (
            serde_json::to_vec(&unexpected).unwrap(),
            payout_for_winner.clone(),
            Err("payout"),
            false,
        ),
        (
            serde_json::to_vec(&synthetic_closed_market()).unwrap(),
            payout_for_winner,
            Err("pending"),
            true,
        ),
    ] {
        let mut history = events.clone();
        if pending {
            history.truncate(history.len() - 2);
        }
        let (payload, source) = resolution_case(&account, stamp, payout, body);
        let mut retained = sources.clone();
        retained.push(source);
        history.push(LiveJournalEvent {
            seq: u64::try_from(history.len()).unwrap() + 1,
            account_id: account.clone(),
            timestamp: stamp,
            payload,
        });
        let result = derive_projection_rows_with_sources(&account, &history, &retained);
        match expected {
            Ok(credit) => {
                let derived = result.unwrap();
                assert_eq!(
                    derived.receivable_by_condition[&synthetic_condition().0].atomic(),
                    credit
                );
                assert_eq!(derived.custody_positions.len(), 2);
                assert!(derived.positions.is_empty());
            }
            Err("pending") => assert!(matches!(
                result,
                Err(ProjectionReducerError::ResolutionWithPendingOrder)
            )),
            Err(_) => assert!(matches!(
                result,
                Err(ProjectionReducerError::InvalidResolutionEvidence)
            )),
        }
    }
}

const ROUTER_WALLET: &str = "0x1111111111111111111111111111111111111111";
const ROUTER_ID: &str = "router-id";
const ROUTER_ADDRESS: &str = "0x12121212006e4CD160D18e3f00711DA5c3372600";
const ROUTER_LOG: &str = "0x81b466b1b365aea7f5664f9a2d8b3a8591d3244acffb5134355ad4da7fe2366a";
const PUBLIC_ROUTER: &[u8] = include_bytes!(
    "../../../../../../../venues/polymarket-intl/venue/tests/fixtures/protocol_v2/polygon-router-receipt.json"
);

fn rpc_or_relayer(
    endpoint: &str,
    method: &str,
    path: &str,
    query: Vec<(String, String)>,
    value: Value,
    observed_at: OffsetDateTime,
    received_at: OffsetDateTime,
) -> RawHttpAttempt {
    let polygon = endpoint.starts_with("polygon-");
    RawHttpAttempt::Response(pe_core_types::RawHttpResponse {
        source_id: if polygon {
            "polygon-receipt-rpc"
        } else {
            "polymarket-relayer-v2"
        }
        .to_owned(),
        endpoint_kind: endpoint.to_owned(),
        method: method.to_owned(),
        path: path.to_owned(),
        ordered_query: query,
        status: 200,
        headers: Vec::new(),
        body: serde_json::to_vec(&value).unwrap(),
        attempt_ordinal: 1,
        source_at: None,
        observed_at,
        received_at,
        schema_version: 1,
        parser_version: 1,
        adapter_version: if polygon {
            "fixture"
        } else {
            pe_venue_polymarket::REDEMPTION_ADAPTER_VERSION
        }
        .to_owned(),
    })
}

fn router_evidence(
    reserved: OffsetDateTime,
    received: OffsetDateTime,
    hash: &str,
) -> Vec<RawHttpAttempt> {
    let mut receipt: Value = serde_json::from_slice(PUBLIC_ROUTER).unwrap();
    let result = &mut receipt["result"];
    let public_log = result["logs"]
        .as_array()
        .unwrap()
        .iter()
        .find(|log| {
            log["address"]
                .as_str()
                .unwrap()
                .eq_ignore_ascii_case(ROUTER_ADDRESS)
        })
        .unwrap()
        .clone();
    let mut logs = vec![];
    let mut canonical = synthetic_condition().0;
    for i in [0, 1] {
        let mut log = public_log.clone();
        canonical.replace_range(64.., &format!("{i:02x}"));
        log["topics"][1] = json!(format!("0x{:0>64}", ROUTER_WALLET.trim_start_matches("0x")));
        log["topics"][2] = json!(canonical);
        log["data"] = json!(format!("0x{:064x}", 3_125_001));
        log["transactionHash"] = json!(hash);
        log["logIndex"] = json!(format!("0x{i:x}"));
        logs.push(log);
    }
    let mut unrelated = logs[0].clone();
    unrelated["topics"][1] = json!(format!("0x{:0>64}", "22".repeat(20)));
    unrelated["logIndex"] = json!("0x10");
    logs.push(unrelated);
    let mut removed_sibling = logs[0].clone();
    removed_sibling["data"] = json!(format!("0x{:064x}", 3_125_002));
    removed_sibling["removed"] = json!(true);
    removed_sibling["logIndex"] = json!("0x20");
    logs.push(removed_sibling);
    result["logs"] = json!(logs);
    result["transactionHash"] = json!(hash);
    let block = json!({
        "number": result["blockNumber"],
        "hash": result["blockHash"],
        "timestamp": format!("0x{:x}", reserved.unix_timestamp())
    });
    let rpc = |endpoint, method: &str, params: Value, body| {
        rpc_or_relayer(
            endpoint,
            "POST",
            "http://127.0.0.1:9",
            vec![
                ("rpc_method".to_owned(), method.to_owned()),
                ("rpc_params".to_owned(), params.to_string()),
            ],
            body,
            received,
            received,
        )
    };
    vec![
        rpc_or_relayer(
            "redemption-status",
            "GET",
            &format!("/v1/account/transactions/{ROUTER_ID}"),
            vec![],
            json!({"transaction_id": ROUTER_ID, "transaction_hash": hash, "state": "STATE_CONFIRMED"}),
            reserved,
            received,
        ),
        rpc(
            "polygon-chain-id",
            "eth_chainId",
            json!([]),
            json!({"jsonrpc":"2.0","id":1,"result":"0x89"}),
        ),
        rpc(
            "polygon-transaction-receipt",
            "eth_getTransactionReceipt",
            json!([hash]),
            receipt,
        ),
        rpc(
            "polygon-finalized-block",
            "eth_getBlockByNumber",
            json!(["finalized", false]),
            json!({"jsonrpc":"2.0","id":1,"result":{"number":"0x5e16d75","hash":format!("0x{}", "aa".repeat(32))}}),
        ),
        rpc(
            "polygon-canonical-block",
            "eth_getBlockByNumber",
            json!([block["number"], false]),
            json!({"jsonrpc":"2.0","id":1,"result":block}),
        ),
    ]
}

fn v2_record(
    account: &AccountId,
    events: &mut Vec<LiveJournalEvent>,
    at: OffsetDateTime,
    payload: LiveJournalPayload,
) {
    events.push(LiveJournalEvent {
        account_id: account.clone(),
        seq: u64::try_from(events.len()).unwrap() + 1,
        timestamp: at,
        payload,
    });
}

fn router_reservation(
    account: &AccountId,
    events: &mut Vec<LiveJournalEvent>,
    at: OffsetDateTime,
) -> (RedemptionAttemptIdentity, String) {
    use pe_venue_polymarket::redemption::*;
    let call = build_router_redemption(
        synthetic_condition(),
        [ShareAmount::from_atomic(3_125_001); 2],
    )
    .unwrap();
    let identity = RedemptionAttemptIdentity {
        account_id: account.clone(),
        condition_id: synthetic_condition(),
        adapter: call.to.clone(),
        custody_wallet: ROUTER_WALLET.to_owned(),
    };
    let hash = blake3::hash(b"fixture signed body").to_hex().to_string();
    v2_record(
        account,
        events,
        at,
        LiveJournalPayload::RedemptionRequested(Box::new(
            pe_execution_core::RedemptionRequestedAudit {
                identity: identity.clone(),
                attempt_count: 1,
                redeemable_balance: CollateralAmount::from_atomic(6_250_002),
                request: pe_execution_core::RedemptionRequestAudit {
                    call_to: call.to,
                    condition_id: call.condition_id,
                    calldata: call.calldata,
                    neg_risk: false,
                    custody: pe_execution_core::RedemptionCustodyAudit::DepositWallet,
                    signer_address: "0x2222222222222222222222222222222222222222".to_owned(),
                    custody_wallet: ROUTER_WALLET.to_owned(),
                    deadline_unix: router_redemption::router_deadline(at),
                    metadata_hash: blake3::hash(b"Redeem positions").to_hex().to_string(),
                    request_hash: hash.clone(),
                    schema_version: REDEMPTION_SCHEMA_VERSION,
                    parser_version: REDEMPTION_PARSER_VERSION,
                    adapter_version: REDEMPTION_ADAPTER_VERSION.to_owned(),
                },
            },
        )),
    );
    (identity, hash)
}

fn router_identification(
    events: &mut Vec<LiveJournalEvent>,
    identity: &RedemptionAttemptIdentity,
    body_hash: String,
    reserved: OffsetDateTime,
    received: OffsetDateTime,
    state: &str,
) {
    let evidence = vec![rpc_or_relayer(
        "redemption-submit",
        "POST",
        "/submit",
        vec![],
        json!({"transactionID": ROUTER_ID, "state": state}),
        reserved,
        received,
    )];
    v2_record(
        &identity.account_id,
        events,
        received,
        LiveJournalPayload::RedemptionTransactionIdentified(Box::new(
            pe_execution_core::RedemptionTransactionAudit {
                identity: identity.clone(),
                attempt_count: 1,
                transaction_id: ROUTER_ID.to_owned(),
                submit_body_hash: body_hash,
                evidence_hashes: http_attempt_hashes(&evidence).unwrap(),
                evidence,
            },
        )),
    );
}

fn router_transition(
    events: &mut Vec<LiveJournalEvent>,
    identity: &RedemptionAttemptIdentity,
    at: OffsetDateTime,
    status: pe_execution_core::RedemptionReceiptStatusAudit,
    hash: Option<String>,
    evidence: Vec<RawHttpAttempt>,
) {
    v2_record(
        &identity.account_id,
        events,
        at,
        LiveJournalPayload::RedemptionReceiptTransition(Box::new(
            pe_execution_core::RedemptionReceiptAudit {
                identity: identity.clone(),
                attempt_count: 1,
                transaction_id: ROUTER_ID.to_owned(),
                transaction_hash: hash,
                status,
                evidence_hashes: http_attempt_hashes(&evidence).unwrap(),
                evidence,
            },
        )),
    );
}

fn router_resolved_history(
    stamp: OffsetDateTime,
) -> (AccountId, Vec<LiveJournalEvent>, Vec<EventEnvelope>) {
    let account = AccountId::new("account").unwrap();
    let (mut events, mut sources) = v2_fill_stream(&account, stamp, &[0, 1]);
    let (payload, source) = resolution_case(
        &account,
        stamp,
        BinaryPayoutVector::winner(0).unwrap(),
        serde_json::to_vec(&synthetic_closed_market()).unwrap(),
    );
    sources.push(source);
    v2_record(&account, &mut events, stamp, payload);
    (account, events, sources)
}

fn router_fold(
    account: &AccountId,
    events: &[LiveJournalEvent],
    sources: &[EventEnvelope],
) -> Result<ProjectionFold, ProjectionReducerError> {
    let mut fold = ProjectionFold::new(account.clone());
    for event in events {
        fold.apply(event, sources)?;
    }
    Ok(fold)
}

fn mutate_router_response(evidence: &mut [RawHttpAttempt], index: usize, path: &str, value: Value) {
    let RawHttpAttempt::Response(raw) = &mut evidence[index] else {
        unreachable!()
    };
    let mut body = serde_json::from_slice::<Value>(&raw.body).unwrap();
    *body.pointer_mut(path).unwrap() = value;
    raw.body = serde_json::to_vec(&body).unwrap();
}

#[tokio::test]
async fn protocol_v2_router_one_attempt() {
    use pe_execution_core::RedemptionReceiptStatusAudit::{Ambiguous, Confirmed};
    use pe_venue_polymarket::redemption::build_router_redemption;

    let midnight = time::macros::datetime!(2026-12-08 0:00 UTC);
    let reserved = midnight - time::Duration::seconds(5);
    let after = midnight + time::Duration::seconds(1);
    let tx = format!("0x{}", "93".repeat(32));
    let (account, mut events, mut sources) = router_resolved_history(reserved);
    let (identity, body_hash) = router_reservation(&account, &mut events, reserved);

    let call = build_router_redemption(
        synthetic_condition(),
        [ShareAmount::from_atomic(3_125_001); 2],
    )
    .unwrap();
    // Keccak-256 selector independently checked with libnettle.
    let selector = "d217a3cc";
    let expected = [0, 1]
        .map(|outcome| {
            format!(
                "{}{}{:064x}{:064x}",
                selector,
                synthetic_condition().0.trim_start_matches("0x"),
                outcome,
                3_125_001,
            )
        })
        .concat();
    let calldata: String = call
        .calldata
        .into_iter()
        .map(|byte| format!("{byte:02x}"))
        .collect();
    assert_eq!(calldata, expected);

    let mut late_id = events.clone();
    router_identification(
        &mut late_id,
        &identity,
        body_hash.clone(),
        reserved,
        after,
        "STATE_NEW",
    );
    let fold = router_fold(&account, &late_id, &sources).unwrap();
    assert!(matches!(
        fold.cutoffs[&midnight.unix_timestamp()]
            .as_ref()
            .unwrap()
            .redemption_attempts
            .get(&identity)
            .unwrap()
            .state,
        RedemptionAttemptState::SubmissionReserved { .. }
    ));
    late_id.last_mut().unwrap().timestamp = reserved;
    assert!(matches!(
        router_fold(&account, &late_id, &sources),
        Err(ProjectionReducerError::EvidenceAfterStamp)
    ));

    router_identification(
        &mut events,
        &identity,
        body_hash,
        reserved,
        reserved,
        "STATE_NEW",
    );
    let mut backdated = events.clone();
    backdated.last_mut().unwrap().timestamp = reserved + time::Duration::SECOND;
    router_transition(
        &mut backdated,
        &identity,
        reserved,
        Confirmed,
        Some(tx.clone()),
        router_evidence(reserved, reserved, &tx),
    );
    assert!(matches!(
        router_fold(&account, &backdated, &sources),
        Err(ProjectionReducerError::RouterPredecessorAfterStamp)
    ));
    let evidence = router_evidence(reserved, after, &tx);
    for (index, path, value) in [
        (1, "/result", json!(null)),
        (1, "/result", json!("0x88")),
        (2, "/result", json!(null)),
        (
            2,
            "/result/transactionHash",
            json!(format!("0x{}", "75".repeat(32))),
        ),
        (2, "/result/status", json!("0x0")),
        (2, "/result/status", json!(null)),
        (3, "/result/number", json!("0x1")),
        (3, "/result", json!(null)),
        (2, "/result/logs/0/address", json!(ROUTER_WALLET)),
        (2, "/result/logs/0/topics/1", json!(ROUTER_LOG)),
        (2, "/result/logs/0/topics/2", json!(ROUTER_LOG)),
        (2, "/result/logs/0/data", json!(ROUTER_LOG)),
        (2, "/result/logs/0/removed", json!(true)),
        (4, "/result/timestamp", json!(null)),
        (
            4,
            "/result/timestamp",
            json!(format!("0x{:x}", reserved.unix_timestamp() - 1)),
        ),
        (
            4,
            "/result/timestamp",
            json!(format!(
                "0x{:x}",
                router_redemption::router_deadline(reserved).unwrap() + 1
            )),
        ),
    ] {
        let mut wrong = evidence.clone();
        mutate_router_response(&mut wrong, index, path, value);
        let mut invalid = events.clone();
        router_transition(
            &mut invalid,
            &identity,
            after,
            Confirmed,
            Some(tx.clone()),
            wrong.clone(),
        );
        assert!(
            matches!(
                router_fold(&account, &invalid, &sources),
                Err(ProjectionReducerError::InvalidRouterRedemption)
            ),
            "{path}"
        );
        if index != 3 {
            // The recorded runtime decision leaves the receivable and reconstructs a typed reason.
            let mut unresolved = events.clone();
            router_transition(&mut unresolved, &identity, after, Ambiguous, None, wrong);
            if let Ok(fold) = router_fold(&account, &unresolved, &sources) {
                assert_ne!(
                    fold.main.router_redemptions[&synthetic_condition().0].closure,
                    Some(RouterClosure::AwaitingCustody)
                );
            }
        }
    }
    let late = reserved + time::Duration::seconds(69);
    let mut late_proof = router_evidence(reserved, late, &tx);
    late_proof[0] = evidence[0].clone();
    let mut late_history = events.clone();
    router_transition(
        &mut late_history,
        &identity,
        late,
        Confirmed,
        Some(tx.clone()),
        late_proof,
    );
    let late_fold = router_fold(&account, &late_history, &sources).unwrap();
    assert_eq!(
        late_fold.main.router_redemptions[&synthetic_condition().0].closure,
        Some(RouterClosure::AwaitingCustody)
    );

    let deadline = reserved
        + time::Duration::seconds(i64::try_from(DEPOSIT_WALLET_REDEMPTION_DEADLINE_SECS).unwrap());
    let mut expired = router_evidence(reserved, deadline, &tx);
    expired[0] = evidence[0].clone();
    let mut premature = evidence.clone();
    let RawHttpAttempt::Response(chain) = &mut premature[1] else {
        unreachable!()
    };
    chain.observed_at = reserved;
    chain.received_at = reserved;
    for (at, invalid) in [(deadline, expired), (after, premature)] {
        let mut history = events.clone();
        router_transition(
            &mut history,
            &identity,
            at,
            Confirmed,
            Some(tx.clone()),
            invalid.clone(),
        );
        assert!(matches!(
            router_fold(&account, &history, &sources),
            Err(ProjectionReducerError::InvalidRouterRedemption)
        ));
        history.pop();
        router_transition(&mut history, &identity, at, Ambiguous, None, invalid);
        let fold = router_fold(&account, &history, &sources).unwrap();
        assert_eq!(
            fold.main.router_redemptions[&synthetic_condition().0].closure,
            Some(RouterClosure::ProofBudget)
        );
    }
    for (at, reason) in [
        (late, RouterClosure::MissingProof),
        (deadline, RouterClosure::ProofBudget),
    ] {
        let mut history = events.clone();
        router_transition(
            &mut history,
            &identity,
            at,
            Ambiguous,
            None,
            vec![evidence[0].clone()],
        );
        let fold = router_fold(&account, &history, &sources).unwrap();
        assert_eq!(
            fold.main.router_redemptions[&synthetic_condition().0].closure,
            Some(reason)
        );
    }
    let mut proven = events.clone();
    router_transition(
        &mut proven,
        &identity,
        after,
        Confirmed,
        Some(tx.clone()),
        evidence.clone(),
    );
    let fold = router_fold(&account, &proven, &sources).unwrap();
    assert!(matches!(
        fold.cutoffs[&midnight.unix_timestamp()]
            .as_ref()
            .unwrap()
            .redemption_attempts
            .get(&identity)
            .unwrap()
            .state,
        RedemptionAttemptState::InFlight { .. }
    ));
    let stamp = proven.last_mut().unwrap();
    stamp.timestamp = reserved;
    assert!(matches!(
        router_fold(&account, &proven, &sources),
        Err(ProjectionReducerError::EvidenceAfterStamp)
    ));
    proven.last_mut().unwrap().timestamp = after;
    let cash = router_fold(&account, &proven, &sources)
        .unwrap()
        .main
        .summary()
        .unwrap()
        .economic_cash
        .unwrap();
    super::resolution_and_cutoffs::push_custody(
        &mut proven,
        &mut sources,
        identity.clone(),
        cash,
        &[],
        after,
        92,
    );
    let fold = router_fold(&account, &proven, &sources).unwrap();
    assert!(
        fold.main
            .summary()
            .unwrap()
            .receivable_by_condition
            .is_empty()
    );
    assert!(matches!(
        fold.main.redemption_attempts.get(&identity).unwrap().state,
        RedemptionAttemptState::Complete { .. }
    ));
    proven.last_mut().unwrap().timestamp = reserved;
    assert!(matches!(
        router_fold(&account, &proven, &sources),
        Err(ProjectionReducerError::RouterPredecessorAfterStamp)
    ));
    let mut earlier = events.clone();
    let early_proof = router_evidence(reserved, reserved, &tx);
    router_transition(
        &mut earlier,
        &identity,
        reserved,
        Confirmed,
        Some(tx),
        early_proof,
    );
    super::resolution_and_cutoffs::push_custody(
        &mut earlier,
        &mut sources,
        identity.clone(),
        cash,
        &[],
        after,
        94,
    );
    let LiveJournalPayload::RedemptionCustodyReconciled(custody) =
        &mut earlier.last_mut().unwrap().payload
    else {
        unreachable!()
    };
    // Simulate an inventory reply before midnight, while retaining the authenticated cash reply.
    for receipt in &custody.venue_position_receipts {
        sources
            .iter_mut()
            .find(|source| source.seq == receipt.sequence)
            .unwrap()
            .received_at = ReceivedAt(reserved);
    }
    let fold = router_fold(&account, &earlier, &sources).unwrap();
    assert!(
        fold.main
            .summary()
            .unwrap()
            .receivable_by_condition
            .is_empty()
    );
    assert!(
        !fold.cutoffs[&midnight.unix_timestamp()]
            .as_ref()
            .unwrap()
            .summary()
            .unwrap()
            .receivable_by_condition
            .is_empty()
    );
    earlier.last_mut().unwrap().timestamp = reserved;
    assert!(matches!(
        router_fold(&account, &earlier, &sources),
        Err(ProjectionReducerError::EvidenceAfterStamp)
    ));

    router_transport_checks(reserved, after, &events, &sources, &identity).await;
    super::unattended_scenario::successful_redemption_request_counts().await;
    for before_post in [false, true] {
        super::unattended_scenario::router_proof_across_wall_clock_step(before_post).await;
    }
    let family = router_fold(&account, &events, &sources)
        .unwrap()
        .main
        .router_redemptions[&synthetic_condition().0]
        .clone();
    router_budget_check(family, reserved).await;
}

async fn router_transport_checks(
    before: OffsetDateTime,
    after: OffsetDateTime,
    events: &[LiveJournalEvent],
    sources: &[EventEnvelope],
    identity: &RedemptionAttemptIdentity,
) {
    use pe_core_types::TransportErrorClass;
    use pe_execution_core::RedemptionReceiptStatusAudit::Ambiguous;
    use pe_venue_polymarket::redemption::*;
    use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};

    let key = format!("0x{:064x}", 1);
    let signed = sign_deposit_wallet_redemption(
        &key,
        &build_router_redemption(
            synthetic_condition(),
            [ShareAmount::from_atomic(3_125_001); 2],
        )
        .unwrap(),
        ROUTER_WALLET,
        "9",
        router_redemption::router_deadline(before).unwrap(),
    )
    .unwrap();
    let creds = RelayerCredentials::RelayerApiKey(RelayerApiKeyCredentials {
        api_key: "synthetic".to_owned(),
        address: signed.signer_address.clone(),
    });
    let policy = RelayerPollPolicy {
        request_timeout: Duration::from_millis(250),
        poll_interval: Duration::ZERO,
        maximum_polls: 1,
    };
    for (truncated, error_class) in [
        (false, TransportErrorClass::Timeout),
        (true, TransportErrorClass::BodyRead),
    ] {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let clock = Arc::new(AtomicI64::new(before.unix_timestamp()));
        let server_clock = clock.clone();
        let server = tokio::spawn(async move {
            let (mut socket, _) = listener.accept().await.unwrap();
            let mut bytes = vec![0; 4096];
            let length = socket.read(&mut bytes).await.unwrap();
            assert!(
                std::str::from_utf8(&bytes[..length])
                    .unwrap()
                    .starts_with("GET /v1/account/transactions/router-id ")
            );
            server_clock.store(after.unix_timestamp(), Ordering::SeqCst);
            if truncated {
                socket
                    .write_all(
                        b"HTTP/1.1 200 OK\r\nContent-Length: 64\r\nConnection: close\r\n\r\n{",
                    )
                    .await
                    .unwrap();
                socket.shutdown().await.unwrap();
            } else {
                tokio::time::sleep(Duration::from_secs(3)).await;
            }
        });
        let client = RelayerTransportClient::new(base, creds.clone(), policy.clone()).unwrap();
        let read_clock =
            move || OffsetDateTime::from_unix_timestamp(clock.load(Ordering::SeqCst)).unwrap();
        let raw = client
            .router_status(ROUTER_ID, &signed.signer_address, &read_clock)
            .await
            .unwrap();
        server.abort();
        let RawHttpAttempt::TransportFailure(failure) = &raw else {
            unreachable!()
        };
        assert_eq!(failure.error_class, error_class);
        assert_eq!(failure.received_at, after);
        let mut history = events.to_vec();
        router_transition(&mut history, identity, after, Ambiguous, None, vec![raw]);
        let fold = router_fold(&identity.account_id, &history, sources).unwrap();
        assert!(matches!(
            fold.cutoffs[&(after.unix_timestamp() - 1)]
                .as_ref()
                .unwrap()
                .redemption_attempts
                .get(identity)
                .unwrap()
                .state,
            RedemptionAttemptState::InFlight { .. }
        ));
        assert_eq!(
            fold.main.router_redemptions[&synthetic_condition().0].closure,
            Some(RouterClosure::Relayer(RouterRelayerError::StatusTransport(
                error_class
            )))
        );
        history.last_mut().unwrap().timestamp = before;
        assert!(matches!(
            router_fold(&identity.account_id, &history, sources),
            Err(ProjectionReducerError::EvidenceAfterStamp)
        ));
    }

    let legacy = sign_deposit_wallet_redemption(
        &key,
        &build_redemption_call(synthetic_condition(), false).unwrap(),
        ROUTER_WALLET,
        "9",
        router_redemption::router_deadline(before).unwrap(),
    )
    .unwrap();
    for code in [
        axum::http::StatusCode::TEMPORARY_REDIRECT,
        axum::http::StatusCode::PERMANENT_REDIRECT,
    ] {
        let paths = Arc::new(Mutex::new(Vec::<String>::new()));
        let server_paths = paths.clone();
        let app = Router::new().fallback(move |uri: Uri| {
            let paths = server_paths.clone();
            async move {
                paths.lock().unwrap().push(uri.path().to_owned());
                (
                    code,
                    [(axum::http::header::LOCATION, "/redirect-target")],
                    "redirect",
                )
            }
        });
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = RelayerTransportClient::new(base, creds.clone(), policy.clone()).unwrap();
        let deadline = OffsetDateTime::from_unix_timestamp(
            i64::try_from(signed.deadline_unix.unwrap()).unwrap(),
        )
        .unwrap();
        assert_eq!(
            client.submit_router(&signed, &|| deadline).await,
            Err(RouterRelayerError::Expired)
        );
        assert!(paths.lock().unwrap().is_empty());
        let response = client.submit_router(&signed, &|| before).await.unwrap();
        assert_eq!(
            router_submit_identity(&response),
            Err(RouterRelayerError::Rejected(code.as_u16()))
        );
        assert!(matches!(
            client.submit_and_confirm(&legacy).await,
            Err(RedemptionTransportError::Rejected { status, .. }) if status == code.as_u16()
        ));
        assert_eq!(*paths.lock().unwrap(), ["/submit", "/submit"]);
        server.abort();
    }
}

async fn router_budget_check(family: RouterFamily, reserved: OffsetDateTime) {
    struct SlowReceipt(RawHttpAttempt);
    impl PolygonReceiptReader for SlowReceipt {
        fn chain_id(&self) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>> {
            Box::pin(async { self.0.clone() })
        }

        fn transaction_receipt<'a>(
            &'a self,
            _hash: &'a str,
        ) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + 'a>> {
            Box::pin(async {
                tokio::time::sleep(Duration::from_secs(2)).await;
                unreachable!("receipt read outlasts the remaining budget")
            })
        }

        fn finalized_block(&self) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>> {
            unreachable!("the partial proof cannot read a finalized head");
        }

        fn block_by_number(
            &self,
            _: u64,
        ) -> Pin<Box<dyn Future<Output = RawHttpAttempt> + Send + '_>> {
            unreachable!("the partial proof cannot read a canonical block");
        }
    }

    tokio::time::pause();
    let clock_at = reserved + time::Duration::seconds(67);
    let clock: FanoutClock = Arc::new(move || clock_at);
    let policy = redemption_poll_policy();
    let started = tokio::time::Instant::now();
    let end = router_redemption::attempt_end(&policy, &family, clock_at, Duration::from_secs(67))
        .unwrap();
    assert_eq!(end.duration_since(started), Duration::from_secs(1));
    let hash = format!("0x{}", "93".repeat(32));
    let attempts = router_evidence(reserved, clock_at, &hash);
    let rpc = SlowReceipt(attempts[1].clone());
    let mut retained = Vec::new();
    router_redemption::collect_proof(&rpc, &family, &hash, end, &clock, &mut retained).await;
    // Tokio's timer wheel can round the scheduled instant up by one millisecond.
    let completed = tokio::time::Instant::now();
    assert!((end..=end + Duration::from_millis(1)).contains(&completed));
    assert_eq!(retained, [attempts[1].clone()]);
    tokio::time::resume();
}
