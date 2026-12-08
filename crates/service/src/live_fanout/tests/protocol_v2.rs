use super::*;
use axum::{Json, Router, extract::State, http::Uri, response::IntoResponse, routing::get};
use pe_venue_polymarket::{
    CanaryV2Client, CanaryV2Credentials, EXCHANGE_V3, PreparedPolymarketBuy, V2BuyRequest,
};
use serde_json::{Value, json};

const GAMMA: &[u8] = include_bytes!(
    "../../../../venue-polymarket/tests/fixtures/protocol_v2/gamma-active-admission.json"
);
const LONG: &[u8] =
    include_bytes!("../../../../venue-polymarket/tests/fixtures/protocol_v2/clob-active-long.json");
const COMPACT: &[u8] = include_bytes!(
    "../../../../venue-polymarket/tests/fixtures/protocol_v2/clob-active-compact.json"
);
const BOOK: &[u8] =
    include_bytes!("../../../../venue-polymarket/tests/fixtures/protocol_v2/clob-active-book.json");
const PUBLIC_FILL: &[u8] = include_bytes!(
    "../../../../venue-polymarket/tests/fixtures/protocol_v2/polygon-fill-receipt.json"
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
    economic.market.condition_id = condition();
    economic.market.market_id = condition().0;
    economic.market.token_id = match route {
        PolymarketBuyRoute::ExchangeV3 => position(),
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

fn valid_wire(route: PolymarketBuyRoute) -> [Value; 4] {
    if route == PolymarketBuyRoute::ExchangeV3 {
        let [gamma, long, mut compact, mut book] = protocol_payloads();
        compact["fd"]["r"] = serde_json::from_str("0.07").unwrap();
        book["asks"] = json!([{"price":"0.499","size":"100"}]);
        book["tick_size"] = json!("0.001");
        return [gamma, long, compact, book];
    }
    let [mut gamma, mut long, mut compact, mut book] = economic_source_payloads(&condition().0)
        .map(|body| serde_json::from_slice::<Value>(&body).unwrap());
    gamma[0]["version"] = json!("v1");
    long["version"] = json!("v1");
    compact["v"] = json!("v1");
    book["version"] = json!("v1");
    book["asks"] = json!([{"price":"0.80","size":"100"}]);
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
        condition_id: condition(),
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
    let [gamma, _, _, _] = protocol_payloads();
    let ids = gamma[0]["positionIds"].clone();
    let checked = validate_live_protocol_market(
        GAMMA,
        LONG,
        &condition(),
        now().unix_timestamp(),
        LIVE_MARKET_FRESHNESS_SECS,
    )
    .unwrap();
    assert_eq!(checked.ordered_outcome_token_ids[0], position());
    parse_compact_market(COMPACT, &condition(), &checked.ordered_outcome_token_ids).unwrap();
    let raw_book = crate::clob_book::OrderBook::from_book_json_with_identity(BOOK).unwrap();
    raw_book
        .validate_identity(&position().0, Some(&condition().0))
        .unwrap();

    let dir = tempdir().unwrap();
    let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
    let clock = Arc::new(now);
    let requests = Arc::new(Mutex::new(Vec::new()));
    let wire = Arc::new(Mutex::new(protocol_payloads()));
    let (host, server) = protocol_server(wire.clone(), requests.clone()).await;
    let state = fanout_state(&dir, db, armed_snapshot("account"), &host, None);
    let builder = LiveAdmissionBuilder::new(
        state.config.http.clone(),
        &host,
        &host,
        state.config.source_log.clone(),
    )
    .with_clock(clock.clone());
    let book_fetcher = ReqwestClobBookFetcher::new(state.config.http.clone())
        .with_base_url(host.clone())
        .with_source_log(state.config.source_log.clone())
        .with_clock(clock);

    for (case, (route, alias)) in [
        (PolymarketBuyRoute::Ctf, Some(json!("[\"123\",\"124\"]"))),
        (PolymarketBuyRoute::ExchangeV3, None),
        (
            PolymarketBuyRoute::ExchangeV3,
            Some(json!("[\"123\",\"124\"]")),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        stage(
            &state.config.paper_state,
            &format!("protocol-{case}"),
            now().unix_timestamp(),
            &["account"],
        );
        let mut responses = valid_wire(route);
        if let Some(alias) = alias {
            responses[0][0]["clobTokenIds"] = alias;
        } else {
            responses[0][0]
                .as_object_mut()
                .unwrap()
                .remove("clobTokenIds");
        }
        for (index, field) in [(1, "version"), (2, "v"), (3, "version")] {
            responses[index].as_object_mut().unwrap().remove(field);
        }
        requests.lock().unwrap().clear();
        *wire.lock().unwrap() = responses.clone();
        let admission = builder.build_for_live(&condition(), now()).await.unwrap();
        assert_eq!(admission.market.buy_route, Some(route));
        let token = &admission.market.ordered_outcome_token_ids[0];
        let mut actual = economics(route);
        assert_eq!(token, &actual.market.token_id);
        let book = book_fetcher
            .fetch_book_for_route(&condition().0, &token.0, Some(route))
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
        .map(|receipt| {
            state
                .config
                .source_receipts
                .source_envelope(receipt)
                .unwrap()
        });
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
            requests
                .lock()
                .unwrap()
                .iter()
                .filter(|uri| uri.path().starts_with("/markets/"))
                .count(),
            1
        );
    }

    let mut bad_condition = condition().0;
    bad_condition.replace_range(64..66, "01");
    let mut bad_module = condition().0;
    bad_module.replace_range(2..4, "02");
    let mut bad_arity = condition().0;
    bad_arity.replace_range(36..40, "0001");
    let mut bad_index = condition().0;
    bad_index.replace_range(60..64, "0001");
    for market_id in [bad_condition, bad_module, bad_arity, bad_index] {
        let route = PolymarketBuyRoute::ExchangeV3;
        let mut payloads = valid_wire(route);
        let condition = PolymarketConditionId(market_id);
        payloads[0][0]["conditionId"] = json!(condition.0);
        assert!(live_gamma_route(&serde_json::to_vec(&payloads[0]).unwrap(), &condition).is_err());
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
            json!([{"t":ids[0],"o":"Down"},{"t":ids[1],"o":"Up"}]),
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
        let fresh = builder.build_for_live(&condition(), now()).await;
        if index == 3 {
            let admission = fresh.unwrap();
            assert!(book_fetcher.fetch_book_for_route(
                &condition().0, &position().0, admission.market.buy_route,
            ).await.is_err(), "{field}");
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

    let base = economics(route);
    let bodies = valid_wire(route).map(|body| serde_json::to_vec(&body).unwrap());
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
        .market_id = condition().0;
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
            data.replace_range(66..130, condition().0.trim_start_matches("0x"));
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
