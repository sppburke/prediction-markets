use super::release_bench::{cold_restart, complete_snapshot};
use super::resolution_and_cutoffs::retain_source;
use super::*;

use std::collections::VecDeque;
use std::path::Path;

use axum::body::Bytes;
use axum::http::{HeaderMap, Method, Uri};
use axum::response::{IntoResponse, Response};
use pe_venue_polymarket::{
    RELAYER_DEPOSIT_WALLET_NONCE_PATH, RELAYER_DEPOSIT_WALLET_TRANSACTION_PATH_PREFIX,
    RELAYER_SUBMIT_PATH,
};
use serde_json::{Value, json};

const WALLET: &str = "0x1111111111111111111111111111111111111111";
const START: i64 = 2_000_000_000;
const FILL_DEBIT: Decimal = dec!(2.500120);
const ROUTER_TX: &str = "0x9b9eb52c4d7e8103e9ea9cfaeb2bc63731265acb57c020cc2757b52e9cb961d7";
/// `2^256 - 1`: the pUSD allowance a polymarket.com Deposit Wallet grants each exchange.
const UNLIMITED: &str =
    "115792089237316195423570985008687907853269984665640564039457584007913129639935";

#[derive(Clone)]
struct Market {
    condition: String,
    tokens: [String; 2],
    winner: u8,
    closed: bool,
    held: bool,
    redeemable: bool,
    /// CLOB answers this market's resolution lookup with 503.
    lookup_down: bool,
    router: bool,
}

impl Market {
    fn new(index: u8, winner: u8) -> Self {
        Self {
            condition: format!("0x{}", format!("{:02x}", 0x77 + index).repeat(32)),
            tokens: [
                (123 + u16::from(index) * 2).to_string(),
                (124 + u16::from(index) * 2).to_string(),
            ],
            winner,
            closed: false,
            held: false,
            redeemable: false,
            lookup_down: false,
            router: false,
        }
    }

    fn protocol_v2(winner: u8) -> Self {
        let mut market = Self::new(0, winner);
        market.condition = super::protocol_v2::synthetic_condition().0;
        market.tokens = super::protocol_v2::synthetic_ids();
        market.router = true;
        market
    }

    fn row(&self) -> Value {
        json!({
            "proxyWallet": WALLET, "asset": self.tokens[0], "conditionId": self.condition,
            "outcomeIndex": 0, "size": "3.125", "redeemable": self.redeemable,
            "curPrice": if self.closed { if self.winner == 0 { "1" } else { "0" } } else { "0.8" },
            "negativeRisk": false,
        })
    }
}

#[derive(Clone, Copy)]
enum Submission {
    Confirm,
    LostAfterExecution,
    KnownPending,
    Rejected,
    FailedWithId,
}

struct Script {
    sealed_bundle: String,
    markets: Vec<Market>,
    cash: Decimal,
    next: VecDeque<Submission>,
    submitted: Vec<String>,
    transactions: BTreeMap<String, (String, bool)>,
    requests: BTreeMap<(String, String), usize>,
    pending_first_poll: BTreeSet<String>,
    late_execution: Option<String>,
    custody_bonus: Decimal,
    router_requests: Vec<Value>,
    order_arrived: Option<Arc<tokio::sync::Notify>>,
    pause_reply: Option<(String, Arc<tokio::sync::Notify>)>,
    legacy_clob_ids: bool,
    omit_live_alias: bool,
    paper_ids: bool,
    clock_during_router_proof: Option<Arc<AtomicI64>>,
    clock_after_earlier_account: Option<Arc<AtomicI64>>,
}

impl Script {
    fn execute(&mut self, condition: &str) {
        let market = self
            .markets
            .iter_mut()
            .find(|m| m.condition == condition)
            .unwrap();
        if market.held {
            market.held = false;
            if market.winner == 0 {
                self.cash += dec!(3.125);
            }
            self.cash += self.custody_bonus;
            self.custody_bonus = Decimal::ZERO;
        }
    }
}

async fn response(
    State(script): State<Arc<Mutex<Script>>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let pause = script
        .lock()
        .unwrap()
        .pause_reply
        .as_ref()
        .filter(|(path, _)| path == uri.path())
        .map(|(_, notify)| notify.clone());
    let response = respond(script, method, uri, headers, body).await;
    if let Some(notify) = pause {
        notify.notify_one();
        return std::future::pending().await;
    }
    response
}

async fn respond(
    script: Arc<Mutex<Script>>,
    method: Method,
    uri: Uri,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if method == Method::POST && uri.path() == "/order" {
        let posted = {
            let mut script = script.lock().unwrap();
            *script
                .requests
                .entry(("POST".to_owned(), "/order".to_owned()))
                .or_default() += 1;
            script.order_arrived.clone().unwrap()
        };
        posted.notify_one();
        // Wait for the connection to close when the scenario drops the dispatch future.
        return std::future::pending().await;
    }
    let mut script = script.lock().unwrap();
    assert!(headers["host"].to_str().unwrap().starts_with("127.0.0.1:"));
    *script
        .requests
        .entry((method.to_string(), uri.path().to_owned()))
        .or_default() += 1;
    let path = uri.path();
    let payload = match path {
        "/rest/v1/account_credentials" => {
            if uri
                .query()
                .is_some_and(|query| query.ends_with("account_id=eq.a"))
                && let Some(clock) = script.clock_after_earlier_account.take()
            {
                clock.store(START + 241, Ordering::SeqCst);
                json!([])
            } else {
                json!([{
                    "account_id": "acct", "bundle_version": 1, "key_id": "key",
                    "sealed_bundle": script.sealed_bundle,
                }])
            }
        }
        "/rest/v1/accounts" => json!([{
            "account_id":"acct", "live_sizing_mode":"dollar", "live_sizing_dollar_usd":"2.5",
        }]),
        "/markets" => {
            let market = &script.markets[0];
            let mut gamma: Value =
                serde_json::from_slice(&economic_source_payloads(&market.condition)[0]).unwrap();
            gamma[0]["clobTokenIds"] = if market.router {
                json!("[\"123\",\"124\"]")
            } else {
                json!(serde_json::to_string(&market.tokens).unwrap())
            };
            gamma[0]["events"] = json!([{"series":[{"recurrence":"15m","slug":"synthetic-15m"}]}]);
            if market.router {
                gamma[0]["version"] = json!("v2");
                gamma[0]["positionIds"] = json!(market.tokens);
                if script.omit_live_alias && !script.paper_ids {
                    gamma[0].as_object_mut().unwrap().remove("clobTokenIds");
                }
            }
            gamma
        }
        "/book" => {
            let market = &script.markets[0];
            json!({"market":market.condition,"asset_id":if script.paper_ids { "123" } else { &market.tokens[0] },"tick_size":"0.01",
                "asks":[{"price":"0.8","size":"10"}]})
        }
        "/data/orders" | "/data/trades" => {
            json!({"data":[],"next_cursor":"LTE=","limit":100,"count":0})
        }
        path if path.starts_with("/data/order/") => return StatusCode::NOT_FOUND.into_response(),
        path if path.starts_with("/clob-markets/") => {
            let market = &script.markets[0];
            let mut compact: Value =
                serde_json::from_slice(&economic_source_payloads(&market.condition)[2]).unwrap();
            if !script.paper_ids {
                compact["t"][0]["t"] = json!(market.tokens[0]);
                compact["t"][1]["t"] = json!(market.tokens[1]);
            }
            compact
        }
        "/version" => json!({"version": 2}),
        "/api/geoblock" => json!({"blocked": false, "country": "US"}),
        "/auth/ban-status/closed-only" => json!({"closed_only": false}),
        "/balance-allowance" => json!({
            "balance": CollateralAmount::from_decimal_exact(script.cash).unwrap().atomic().to_string(),
            "allowances": {
                pe_venue_polymarket::CanaryV2Client::standard_spender().unwrap(): UNLIMITED,
                pe_venue_polymarket::CanaryV2Client::negrisk_spender().unwrap(): UNLIMITED,
                pe_venue_polymarket::EXCHANGE_V3.to_string(): UNLIMITED,
            },
        }),
        "/v2/positions" => {
            let rows = script
                .markets
                .iter()
                .filter(|m| {
                    m.held || script.late_execution.as_deref() == Some(m.condition.as_str())
                })
                .map(Market::row)
                .collect::<Vec<_>>();
            positions_v2_page(rows)
        }
        "/polygon" => {
            let rpc: Value = serde_json::from_slice(&body).unwrap();
            if rpc["method"] == "eth_chainId"
                && let Some(clock) = script.clock_during_router_proof.take()
            {
                clock.store(START + 69, Ordering::SeqCst);
            }
            let market = script.markets.iter().find(|market| market.router).unwrap();
            let request = script.router_requests.last().unwrap();
            let deadline: u64 = request["depositWalletParams"]["deadline"]
                .as_str()
                .unwrap()
                .parse()
                .unwrap();
            let receipt: Value = serde_json::from_slice(include_bytes!(
                "../../../../../../../venues/polymarket-intl/venue/tests/fixtures/protocol_v2/polygon-router-receipt.json"
            )).unwrap();
            let result = &receipt["result"];
            let block = json!({
                "number": result["blockNumber"],
                "hash": result["blockHash"],
                "timestamp": format!("0x{:x}", deadline - DEPOSIT_WALLET_REDEMPTION_DEADLINE_SECS),
            });
            let result = match rpc["method"].as_str().unwrap() {
                "eth_chainId" => json!("0x89"),
                "eth_getTransactionReceipt" => {
                    assert_eq!(rpc["params"], json!([ROUTER_TX]));
                    let mut retained = result.clone();
                    let mut log = retained["logs"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .find(|log| {
                            log["address"]
                                .as_str()
                                .is_some_and(pe_venue_polymarket::redemption::is_position_router)
                        })
                        .unwrap()
                        .clone();
                    log["topics"][1] = json!(format!("0x{:0>64}", WALLET.trim_start_matches("0x")));
                    log["topics"][2] = json!(market.condition);
                    log["data"] = json!(format!("0x{:064x}", 3_125_000));
                    retained["logs"] = json!([log]);
                    retained
                }
                "eth_getBlockByNumber" => {
                    assert_eq!(rpc["params"], json!(["finalized", false]));
                    block
                }
                method => panic!("unexpected loopback RPC: {method}"),
            };
            json!({"jsonrpc":"2.0","id":1,"result":result})
        }
        RELAYER_DEPOSIT_WALLET_NONCE_PATH => {
            assert_eq!(headers["RELAYER_API_KEY"], "scenario-key");
            let query = reqwest::Url::parse(&format!("http://127.0.0.1{uri}")).unwrap();
            let address = query
                .query_pairs()
                .find(|(key, _)| key == "address")
                .unwrap()
                .1
                .into_owned();
            json!({"address": address, "nonce": script.submitted.len().to_string()})
        }
        RELAYER_SUBMIT_PATH => {
            assert_eq!(method, Method::POST);
            assert_eq!(headers["RELAYER_API_KEY"], "scenario-key");
            let request: Value = serde_json::from_slice(&body).unwrap();
            assert_eq!(
                request["depositWalletParams"]["depositWallet"]
                    .as_str()
                    .unwrap()
                    .to_ascii_lowercase(),
                WALLET
            );
            let data = request["depositWalletParams"]["calls"][0]["data"]
                .as_str()
                .unwrap();
            let condition = script
                .markets
                .iter()
                .find(|m| data.contains(m.condition.trim_start_matches("0x")))
                .unwrap()
                .condition
                .clone();
            if request["depositWalletParams"]["calls"][0]["target"]
                .as_str()
                .is_some_and(pe_venue_polymarket::redemption::is_position_router)
            {
                script.router_requests.push(request);
            }
            script.submitted.push(condition.clone());
            let transaction = format!("tx-{}", script.submitted.len());
            match script.next.pop_front().unwrap_or(Submission::Confirm) {
                Submission::LostAfterExecution => {
                    script.execute(&condition);
                    return (
                        StatusCode::BAD_GATEWAY,
                        Json(json!({"error": "reply lost after execution"})),
                    )
                        .into_response();
                }
                Submission::Confirm => {
                    script.execute(&condition);
                    script
                        .transactions
                        .insert(transaction.clone(), (condition, true));
                }
                Submission::KnownPending => {
                    script.pending_first_poll.insert(transaction.clone());
                    script
                        .transactions
                        .insert(transaction.clone(), (condition, false));
                }
                Submission::Rejected => {
                    return (StatusCode::BAD_REQUEST, "rejected").into_response();
                }
                Submission::FailedWithId => {
                    return Json(json!({"transactionID": transaction, "state": "STATE_FAILED"}))
                        .into_response();
                }
            }
            json!({"transactionID": transaction, "state": "STATE_NEW"})
        }
        path if path.starts_with(RELAYER_DEPOSIT_WALLET_TRANSACTION_PATH_PREFIX) => {
            let transaction =
                path.trim_start_matches(RELAYER_DEPOSIT_WALLET_TRANSACTION_PATH_PREFIX);
            // End submit's bounded poll immediately; later passes use the real status reader.
            if script.pending_first_poll.remove(transaction) {
                return StatusCode::BAD_GATEWAY.into_response();
            }
            let (condition, confirmed) = script.transactions.get(transaction).unwrap();
            let is_router = script
                .markets
                .iter()
                .any(|m| &m.condition == condition && m.router);
            json!({"transaction_id": transaction, "transaction_hash": if *confirmed { Some(if is_router { ROUTER_TX } else { "0xconfirmed" }) } else { None }, "state": if *confirmed { "STATE_CONFIRMED" } else { "STATE_MINED" }})
        }
        path if path.starts_with("/markets/") => {
            let condition = path.trim_start_matches("/markets/");
            let market = script
                .markets
                .iter()
                .find(|m| m.condition == condition)
                .unwrap();
            if market.lookup_down {
                return StatusCode::SERVICE_UNAVAILABLE.into_response();
            }
            let mut payload: Value =
                serde_json::from_slice(&economic_source_payloads(condition)[1]).unwrap();
            payload["is_50_50_outcome"] = json!(false);
            payload["closed"] = json!(market.closed);
            payload["active"] = json!(!market.closed);
            payload["neg_risk_market_id"] = json!("0xee");
            if script.order_arrived.is_some() {
                payload["end_date_iso"] = json!(
                    OffsetDateTime::from_unix_timestamp(START + 300)
                        .unwrap()
                        .format(&time::format_description::well_known::Rfc3339)
                        .unwrap()
                );
            }
            payload["tokens"] = json!([
                {"token_id": market.tokens[0], "outcome": "Yes", "price": if market.winner == 0 { "1" } else { "0" }, "winner": market.closed && market.winner == 0},
                {"token_id": market.tokens[1], "outcome": "No", "price": if market.winner == 1 { "1" } else { "0" }, "winner": market.closed && market.winner == 1},
            ]);
            if script.legacy_clob_ids || script.paper_ids {
                payload["tokens"][0]["token_id"] = json!("123");
                payload["tokens"][1]["token_id"] = json!("124");
            }
            payload
        }
        _ => panic!("unexpected loopback request: {method} {uri}"),
    };
    Json(payload).into_response()
}

fn sealed_credentials(identity: &Identity) -> String {
    use std::io::Write as _;
    let recipient = identity.to_public();
    let encryptor =
        age::Encryptor::with_recipients(std::iter::once(&recipient as &dyn age::Recipient))
            .unwrap();
    let mut armored =
        age::armor::ArmoredWriter::wrap_output(Vec::new(), age::armor::Format::AsciiArmor).unwrap();
    let mut writer = encryptor.wrap_output(&mut armored).unwrap();
    writer
        .write_all(
            json!({
                "account_id": "acct", "bundle_version": 1, "key_id": "key",
                "private_key": format!("0x{}", "11".repeat(32)), "deposit_wallet": WALLET,
                "api_key": "00000000-0000-0000-0000-000000000000", "api_secret": "c2VjcmV0",
                "api_passphrase": "passphrase", "relayer_api_key": "scenario-key",
            })
            .to_string()
            .as_bytes(),
        )
        .unwrap();
    writer.finish().unwrap();
    String::from_utf8(armored.finish().unwrap()).unwrap()
}

struct LoopbackServer(tokio::task::JoinHandle<()>);

impl Drop for LoopbackServer {
    fn drop(&mut self) {
        self.0.abort();
    }
}

struct Harness {
    dir: tempfile::TempDir,
    state: FanoutState,
    script: Arc<Mutex<Script>>,
    server: LoopbackServer,
    clock: Arc<AtomicI64>,
    venue: PolymarketLiveVenue,
    account: AccountContext,
    now: OffsetDateTime,
}

/// Every request must reach the loopback fakes directly: an inherited proxy would route it elsewhere
/// before the fake server could see it.
fn assert_direct_loopback() {
    for name in [
        "HTTP_PROXY",
        "http_proxy",
        "HTTPS_PROXY",
        "https_proxy",
        "ALL_PROXY",
        "all_proxy",
    ] {
        assert!(
            std::env::var_os(name).is_none_or(|value| value.is_empty()),
            "unset {name}: the scenario requires direct loopback requests"
        );
    }
}

impl Harness {
    async fn new(kind: Option<&str>, winners: &[u8]) -> Self {
        assert_direct_loopback();
        let identity = Identity::generate();
        let script = Arc::new(Mutex::new(Script {
            sealed_bundle: sealed_credentials(&identity),
            markets: winners
                .iter()
                .enumerate()
                .map(|(i, winner)| Market::new(u8::try_from(i).unwrap(), *winner))
                .collect(),
            cash: dec!(100),
            next: VecDeque::new(),
            submitted: Vec::new(),
            transactions: BTreeMap::new(),
            requests: BTreeMap::new(),
            pending_first_poll: BTreeSet::new(),
            late_execution: None,
            custody_bonus: Decimal::ZERO,
            router_requests: Vec::new(),
            order_arrived: None,
            pause_reply: None,
            legacy_clob_ids: false,
            omit_live_alias: false,
            paper_ids: false,
            clock_during_router_proof: None,
            clock_after_earlier_account: None,
        }));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = Router::new().fallback(response).with_state(script.clone());
        let server = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let dir = tempdir().unwrap();
        let db = Arc::new(PaperStateDb::open(&dir.path().join("paper.db")).unwrap());
        let mut row = armed_account_row("acct");
        row.custody_wallet_kind = kind.map(str::to_owned);
        row.custody_wallet_address = Some(WALLET.to_owned());
        let snapshot = LiveAccountsSnapshot::from_rows(
            vec![row],
            &[CredentialMetaRow {
                account_id: "acct".to_owned(),
                bundle_version: 1,
                key_id: "key".to_owned(),
            }],
        );
        let mut state = fanout_state(&dir, db, snapshot, &base, Some(identity));
        state.config.clob_base_url = base.clone();
        state.config.data_base_url = base.clone();
        state.polygon_receipt_rpc =
            PolygonReceiptRpc::new(state.config.http.clone(), format!("{base}/polygon"));
        state.config.relayer_base_url = base;
        let clock = Arc::new(AtomicI64::new(START));
        let read_clock = clock.clone();
        state.clock = Arc::new(move || {
            OffsetDateTime::from_unix_timestamp(read_clock.load(Ordering::SeqCst)).unwrap()
        });
        let target = DispatchTargetRow {
            dispatch_id: "fixture".to_owned(),
            account_id: "acct".to_owned(),
            exec_rank: 0,
            credential_bundle_version: 1,
            credential_key_id: "key".to_owned(),
            state: "pending".to_owned(),
            terminal_reason: None,
            updated_at_unix: START,
        };
        let CredentialLoad::Ready(credentials) = credentials_for_target(&state, &target).await
        else {
            panic!("loopback credentials unavailable")
        };
        let venue =
            PolymarketLiveVenue::from_credentials(&credentials, &state.config.clob_base_url)
                .await
                .unwrap();
        let account = state.config.live_accounts.snapshot().accounts[0].clone();
        let mut harness = Self {
            dir,
            state,
            script,
            server: LoopbackServer(server),
            clock,
            venue,
            account,
            now: OffsetDateTime::from_unix_timestamp(START).unwrap(),
        };
        harness.gate().await;
        harness
    }

    fn at(&mut self, unix: i64) {
        self.now = OffsetDateTime::from_unix_timestamp(unix).unwrap();
        self.clock.store(unix, Ordering::SeqCst);
    }

    async fn pass(&mut self) {
        drive_redemptions(&mut self.state, self.now).await;
        self.assert_oracle();
    }

    fn cash(&self) -> CollateralAmount {
        CollateralAmount::from_decimal_exact(self.script.lock().unwrap().cash).unwrap()
    }

    async fn gate(&mut self) {
        let account_state = self.venue.read_balance_and_allowance(false).await.unwrap();
        let outcome = ensure_live_portfolio_marks_at(
            &mut self.state,
            &self.account,
            &account_state,
            self.venue.account_binding(),
            WALLET,
            self.now,
        )
        .await;
        assert!(
            matches!(outcome, CheckOutcome::Pass),
            "mark gate: {outcome:?}"
        );
        assert!(matches!(
            live_financial_posture(&self.state, &self.account, self.cash(), false),
            CheckOutcome::Pass
        ));
        self.assert_oracle();
    }

    fn summary(&self) -> ProjectionDerivation {
        live_summary(&self.state, &self.account.account_id).unwrap()
    }

    fn records(&self) -> Vec<LiveJournalEvent> {
        replay_live_account(&self.state, &self.account.account_id).unwrap()
    }

    fn assert_oracle(&self) {
        let events = self.records();
        let mut oracle =
            derive_projection_rows_for_state(&self.state, &self.account.account_id, &events)
                .unwrap();
        let full = sync_live(&self.state)
            .unwrap()
            .derivation(&self.account.account_id)
            .unwrap();
        assert_eq!(projection_snapshot(&full), projection_snapshot(&oracle));
        oracle.fills.clear();
        oracle.validated_prepared_sequences.clear();
        assert_summary(&self.summary(), &oracle);
        let live = sync_live(&self.state).unwrap();
        let view = live.view(&self.account.account_id).unwrap().unwrap();
        assert_eq!(view.applied.len(), events.len());
        assert!(view.applied.values().all(|count| *count == 1));
        assert!(
            view.financial
                .late_applied
                .values()
                .all(|count| *count == 1)
        );
    }

    fn attempts(&self) -> BTreeMap<String, RedemptionAttemptState> {
        let live = sync_live(&self.state).unwrap();
        live.view(&self.account.account_id)
            .unwrap()
            .unwrap()
            .financial
            .main
            .redemption_attempts
            .as_map()
            .values()
            .map(|a| (a.identity.condition_id.0.clone(), a.state.clone()))
            .collect()
    }

    fn condition(&self, index: usize) -> String {
        self.script.lock().unwrap().markets[index].condition.clone()
    }

    fn submissions(&self) -> Vec<String> {
        self.script.lock().unwrap().submitted.clone()
    }

    fn close(&self) {
        for market in &mut self.script.lock().unwrap().markets {
            market.closed = true;
            market.redeemable = true;
        }
    }

    /// Whether a fresh pending copy target of this account would be dispatched now.
    fn dispatches(&self) -> bool {
        let armed = self.state.config.live_accounts.snapshot().accounts[0].is_armed();
        classify_target(
            "pending",
            true,
            armed,
            self.state.closures.reason("acct").is_some(),
        ) == TargetClass::Dispatch
    }

    /// Admit, prepare and expire an order before POST, as the dispatcher does when its book
    /// ages out: the admission is consumed and nothing reaches the venue.
    fn expire_before_post(&self, prepared: &pe_execution_core::LiveOrderPreparedAudit) {
        append_approved_admission(
            &self.state.config.journal,
            &self.account.account_id,
            prepared,
            self.now,
        );
        for payload in [
            LiveJournalPayload::OrderPrepared(Arc::new(prepared.clone())),
            LiveJournalPayload::OrderPreparationFailed(Box::new(
                pe_execution_core::LiveOrderPreparationFailedAudit {
                    identity: prepared.identity.clone(),
                    failure: pe_execution_core::LiveOrderPreparationFailure::PrePostLadderExpired,
                    control: None,
                },
            )),
        ] {
            self.state
                .config
                .journal
                .append(self.account.account_id.clone(), self.now, payload)
                .unwrap();
        }
    }

    fn custody_count(&self, condition: &str) -> usize {
        self.records().iter().filter(|e| matches!(&e.payload, LiveJournalPayload::RedemptionCustodyReconciled(a) if a.identity.condition_id.0 == condition)).count()
    }

    fn deadline(&self) -> i64 {
        let RedemptionAttemptState::SubmissionReserved {
            deadline_unix: Some(deadline),
            ..
        } = self.attempts()[&self.condition(0)]
        else {
            panic!("expected reserved submission")
        };
        assert_eq!(
            deadline,
            u64::try_from(self.now.unix_timestamp()).unwrap()
                + DEPOSIT_WALLET_REDEMPTION_DEADLINE_SECS
        );
        i64::try_from(deadline).unwrap()
    }

    async fn candidate(
        &self,
        index: u8,
        dispatch: &str,
    ) -> Box<pe_execution_core::LiveOrderPreparedAudit> {
        let market = self.script.lock().unwrap().markets[usize::from(index)].clone();
        let mut prepared = finality_prepared();
        prepared.identity = projection_identity(dispatch);
        prepared.identity.idempotency_key =
            LiveOrderIdentity::idempotency_key_for(dispatch, &self.account.account_id);
        prepared
            .identity
            .fill_projection
            .as_mut()
            .unwrap()
            .market_id = market.condition.clone();
        prepared.economic.market.condition_id = PolymarketConditionId(market.condition.clone());
        prepared.economic.market.market_id = market.condition.clone();
        prepared.economic.market.token_id =
            pe_core_types::PolymarketTokenId(market.tokens[0].clone());
        prepared.economic.admission.market.condition_id =
            prepared.economic.market.condition_id.clone();
        prepared.economic.admission.market.ordered_outcome_token_ids =
            market.tokens.clone().map(pe_core_types::PolymarketTokenId);
        prepared.economic.admission.settlement.condition_id =
            prepared.economic.market.condition_id.clone();
        prepared.prepared.condition_id = prepared.economic.market.condition_id.clone();
        prepared.prepared.token_id = prepared.economic.market.token_id.clone();
        let route = if market.router {
            PolymarketBuyRoute::ExchangeV3
        } else {
            PolymarketBuyRoute::Ctf
        };
        if market.router {
            prepared.prepared.exchange_domain_version = route.domain_version();
            prepared.prepared.verifying_contract = pe_venue_polymarket::EXCHANGE_V3.to_string();
            prepared
                .prepared
                .spender
                .clone_from(&prepared.prepared.verifying_contract);
            prepared.economic.sizing.mode = SizingModeAudit::Dollar {
                usd: dec!(2.500601),
            };
            prepared.economic.sizing.budget = CollateralAmount::from_atomic(2_500_601);
            prepared.economic.fee.reserve = CollateralAmount::from_atomic(600);
            prepared.economic.balance.worst_case_debit = CollateralAmount::from_atomic(2_500_600);
            prepared.prepared.worst_case_debit = prepared.economic.balance.worst_case_debit;
        }
        prepared.prepared.order_hash = prepared.prepared.recompute_buy_hash(route).unwrap();
        prepared.economic.balance.cash_before = self.cash();
        prepared.account_state = unlimited_account_state_for_route(
            self.cash(),
            self.now,
            self.venue.account_binding(),
            route,
        );
        assert_eq!(
            prepared.account_state.allowance,
            CollateralAmount::from_atomic(u64::MAX)
        );
        bind_empty_live_risk_to_paper_prefix(&self.state, &mut prepared, self.now);
        append_economic_sources(
            &self.state,
            &mut prepared,
            &self.account.account_id,
            self.now,
            None,
            None,
        )
        .await;
        // Reuse the recorded market fixture, substituting this condition's token identities.
        let payloads = economic_source_payloads(&market.condition);
        let mut receipts = Vec::new();
        let mut payload_hash = String::new();
        for (source, payload) in [
            GAMMA_MARKETS_SOURCE_ID,
            CLOB_LONG_MARKET_SOURCE_ID,
            CLOB_COMPACT_MARKET_SOURCE_ID,
            CLOB_BOOK_SOURCE_ID,
        ]
        .into_iter()
        .zip(payloads)
        {
            let mut payload: Value = serde_json::from_slice(&payload).unwrap();
            match source {
                GAMMA_MARKETS_SOURCE_ID => {
                    payload[0]["clobTokenIds"] =
                        json!(serde_json::to_string(&market.tokens).unwrap());
                    if market.router {
                        payload[0]["positionIds"] = json!(market.tokens);
                        payload[0]["version"] = json!("v2");
                    }
                }
                CLOB_LONG_MARKET_SOURCE_ID => {
                    for i in [0, 1] {
                        payload["tokens"][i]["token_id"] = json!(market.tokens[i]);
                    }
                }
                CLOB_COMPACT_MARKET_SOURCE_ID => {
                    for i in [0, 1] {
                        payload["t"][i]["t"] = json!(market.tokens[i]);
                    }
                }
                _ => payload["asset_id"] = json!(market.tokens[0]),
            }
            let payload = serde_json::to_vec(&payload).unwrap();
            if source == CLOB_LONG_MARKET_SOURCE_ID {
                payload_hash = blake3::hash(&payload).to_hex().to_string();
            }
            receipts.push(
                self.state
                    .config
                    .source_log
                    .append(EnvelopeIn {
                        source_id: SourceId(source.to_owned()),
                        schema_version: 1,
                        parser_version: 1,
                        observed_at: SourceTimestamp(self.now),
                        received_at: ReceivedAt(self.now),
                        content_type: ContentType::Json,
                        payload,
                    })
                    .await
                    .unwrap(),
            );
        }
        prepared.economic.admission.receipts = AdmissionReceipts {
            gamma: receipts[0],
            clob_long: receipts[1],
            clob_compact: receipts[2],
        };
        prepared.economic.book_receipt = receipts[3];
        prepared.economic.admission.settlement.raw_evidence_hash = payload_hash;
        let derived = self.summary();
        let mut price_receipts = Vec::new();
        for position in &derived.positions {
            let source = gamma_risk_price_source(
                fixture_receipt(0),
                &position.market_id,
                ["0.8", "0.2"],
                self.now,
            );
            price_receipts.push(retain_source(&self.state, source).await);
        }
        let sources = price_receipts
            .iter()
            .map(|r| {
                self.state
                    .config
                    .source_receipts
                    .source_envelope(*r)
                    .unwrap()
            })
            .collect::<Vec<_>>();
        let mids = replay_live_risk_prices(
            &derived.positions,
            &price_receipts,
            unix_millis_i64(self.now),
            &sources,
            Some(&self.state.config.source_receipts),
        )
        .unwrap();
        let frames = self.state.config.paper_log.snapshot().unwrap();
        let projection = prepared.identity.fill_projection.as_ref().unwrap();
        prepared.economic.risk = compose_live_risk_audit(
            &derived,
            &paper_era_at_evaluation(&frames, unix_millis_i64(self.now)).unwrap(),
            &mids,
            &price_receipts,
            self.now,
            LiveRiskProposal {
                leader_wallet: Some(projection.leader_wallet.clone()),
                market_id: Some(projection.market_id.clone()),
                proposed_debit: prepared.economic.balance.worst_case_debit,
                per_trade_cap_bps: 10_000,
                drawdown_policy: pe_risk_engine::DrawdownPolicy::Stops,
            },
        )
        .unwrap();
        prepared
    }

    async fn fill(&mut self, index: u8) {
        let prepared = self
            .candidate(index, &format!("scenario-fill-{index}"))
            .await;
        append_approved_admission(
            &self.state.config.journal,
            &self.account.account_id,
            &prepared,
            self.now,
        );
        let event = self
            .state
            .config
            .journal
            .append(
                self.account.account_id.clone(),
                self.now,
                LiveJournalPayload::OrderPrepared(prepared.clone().into()),
            )
            .unwrap();
        let transaction = format!("0x{}", format!("{:02x}", 0x11 + index).repeat(32));
        let mut matched = finality_matched_event(&self.account.account_id, &prepared, 0, self.now);
        let LiveJournalPayload::OrderReconciled(audit) = &mut matched.payload else {
            unreachable!()
        };
        let LiveJournalOrderOutcome::Matched {
            transaction_hashes, ..
        } = &mut Arc::make_mut(audit).outcome
        else {
            unreachable!()
        };
        *transaction_hashes = vec![transaction.clone()];
        self.state
            .config
            .journal
            .append(self.account.account_id.clone(), self.now, matched.payload)
            .unwrap();
        let mut fill = finalized_fill_event(&self.account.account_id, &prepared, 0, event.seq);
        let LiveJournalPayload::OrderFillFinalized(audit) = &mut fill.payload else {
            unreachable!()
        };
        let audit = Arc::make_mut(audit);
        audit.matched_logs[0].transaction_hash = transaction.clone();
        let RawHttpAttempt::Response(receipt) = &mut audit.receipts[1] else {
            unreachable!()
        };
        receipt.ordered_query[1].1 = json!([transaction.clone()]).to_string();
        let token_word = if prepared.prepared.exchange_domain_version == 3 {
            prepared
                .prepared
                .condition_id
                .0
                .trim_start_matches("0x")
                .to_owned()
        } else {
            format!(
                "{:064x}",
                prepared.prepared.token_id.0.parse::<u64>().unwrap()
            )
        };
        let mut raw: Value = serde_json::from_slice(&receipt.body).unwrap();
        raw["result"]["transactionHash"] = json!(transaction);
        let log = &mut raw["result"]["logs"][0];
        log["transactionHash"] = json!(transaction);
        log["address"] = json!(prepared.prepared.verifying_contract);
        let mut data = log["data"].as_str().unwrap().to_owned();
        data.replace_range(66..130, &token_word);
        log["data"] = json!(data);
        receipt.body = serde_json::to_vec(&raw).unwrap();
        self.state
            .config
            .journal
            .append(self.account.account_id.clone(), self.now, fill.payload)
            .unwrap();
        {
            let mut script = self.script.lock().unwrap();
            script.markets[usize::from(index)].held = true;
            script.cash -= FILL_DEBIT;
        }
        self.assert_oracle();
    }
}

/// The account audit the production classifier derives from a Deposit Wallet's answer: the
/// fixture's evidence carrying the wallet's unlimited allowances.
fn unlimited_account_state_for_route(
    cash: CollateralAmount,
    observed_at: OffsetDateTime,
    binding: &LiveAccountBindingAudit,
    route: PolymarketBuyRoute,
) -> pe_execution_core::LiveAccountStateAudit {
    let mut evidence = account_state_fixture_for_binding(cash, observed_at, binding).evidence;
    for attempt in &mut evidence {
        if let RawHttpAttempt::Response(response) = attempt
            && response.endpoint_kind == "balance-allowance"
        {
            response.body = serde_json::to_vec(&json!({
                "balance": cash.atomic().to_string(),
                "allowances": {
                    pe_venue_polymarket::CanaryV2Client::standard_spender().unwrap(): UNLIMITED,
                    pe_venue_polymarket::CanaryV2Client::negrisk_spender().unwrap(): UNLIMITED,
                    pe_venue_polymarket::EXCHANGE_V3.to_string(): UNLIMITED,
                },
            }))
            .unwrap();
        }
    }
    let spender = pe_venue_polymarket::buy_exchange(route).to_string();
    let request_descriptor_hashes = account_request_descriptor_hashes(&evidence, binding);
    let LiveAccountResponseClassification::State(state) = classify_live_account_responses(
        &evidence,
        &spender,
        &request_descriptor_hashes,
        None,
        binding,
    )
    .unwrap() else {
        panic!("an unlimited allowance must classify as account state")
    };
    state.audit().unwrap()
}

fn assert_summary(actual: &ProjectionDerivation, expected: &ProjectionDerivation) {
    assert_eq!(projection_snapshot(actual), projection_snapshot(expected));
}

/// PASS: NULL and deposit-wallet custody submit; other kinds expose the exact closure without submission.
/// FAIL: supported custody cannot submit or unsupported custody sends a nonce/submit request.
#[tokio::test]
async fn redemption_driver_custody_guard() {
    for kind in [
        None,
        Some("deposit_wallet"),
        Some("proxy"),
        Some("safe"),
        Some("eoa"),
    ] {
        let mut h = Harness::new(kind, &[0]).await;
        h.fill(0).await;
        h.close();
        h.pass().await;
        if let Some(kind @ ("proxy" | "safe" | "eoa")) = kind {
            assert!(h.submissions().is_empty());
            assert_eq!(
                h.state.closures.reason("acct"),
                Some(format!("redemption submission unsupported for {kind} custody").as_str())
            );
            assert!(
                !h.script
                    .lock()
                    .unwrap()
                    .requests
                    .keys()
                    .any(|(_, path)| path == RELAYER_DEPOSIT_WALLET_NONCE_PATH
                        || path == RELAYER_SUBMIT_PATH)
            );
        } else {
            assert_eq!(h.submissions(), [h.condition(0)]);
        }
    }
}

/// PASS: a lost execution stays reserved through its deadline, retries the absent family, and credits custody once.
/// FAIL: an early/other-family submission, duplicate payout, or live/file replay disagreement occurs.
#[tokio::test]
async fn redemption_driver_lost_submission_retries_zero_balance_once() {
    let mut h = Harness::new(None, &[0]).await;
    h.fill(0).await;
    h.close();
    h.script
        .lock()
        .unwrap()
        .next
        .push_back(Submission::LostAfterExecution);
    h.pass().await;
    let deadline = h.deadline();
    assert_eq!(h.state.closures.reason("acct"), Some("redemption pending"));
    for now in [START + REDEMPTION_RETRY_SECS, deadline - 1, deadline] {
        h.at(now);
        h.pass().await;
        assert_eq!(h.submissions(), [h.condition(0)]);
        assert_eq!(h.state.closures.reason("acct"), Some("redemption pending"));
    }
    h.at(deadline + 1);
    h.pass().await;
    h.pass().await;
    assert_eq!(h.submissions(), [h.condition(0), h.condition(0)]);
    assert_eq!(h.custody_count(&h.condition(0)), 1);
    let requests = h
        .records()
        .into_iter()
        .filter_map(|e| {
            if let LiveJournalPayload::RedemptionRequested(a) = e.payload {
                Some(a)
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(requests[1].redeemable_balance, CollateralAmount::ZERO);
    assert_eq!(
        h.summary().economic_cash,
        Some(dec!(100) - FILL_DEBIT + dec!(3.125))
    );
    let late_condition = h.condition(0);
    h.script.lock().unwrap().late_execution = Some(late_condition);
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(0)), 1);
    assert_eq!(h.submissions(), [h.condition(0), h.condition(0)]);
}

/// PASS: a family whose submission is lost twice is retried after each journaled deadline, at zero
/// balance once the first one executed, until a submission is confirmed; custody completes once.
/// FAIL: a retry before its deadline, a stuck reservation, or a double-counted payout.
#[tokio::test]
async fn redemption_driver_retries_lost_submissions_until_confirmed() {
    let mut h = Harness::new(None, &[0]).await;
    h.fill(0).await;
    h.close();
    h.script.lock().unwrap().next.extend([
        Submission::LostAfterExecution,
        Submission::LostAfterExecution,
    ]);
    h.pass().await;
    for attempt in 2..=3 {
        let deadline = h.deadline();
        h.at(deadline);
        h.pass().await;
        assert_eq!(h.submissions().len(), attempt - 1);
        h.at(deadline + 1);
        h.pass().await;
        assert_eq!(h.submissions().len(), attempt);
    }
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(0)), 1);
    let balances = h
        .records()
        .into_iter()
        .filter_map(|e| match e.payload {
            LiveJournalPayload::RedemptionRequested(a) => Some(a.redeemable_balance),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert_eq!(
        balances[1..],
        [CollateralAmount::ZERO, CollateralAmount::ZERO]
    );
    assert_eq!(
        h.summary().economic_cash,
        Some(dec!(100) - FILL_DEBIT + dec!(3.125))
    );
}

/// PASS: a reserved A blocks B; a known pending A is polled until confirmation before B starts.
/// FAIL: B is submitted while A is unresolved, or polling starts a replacement submission.
#[tokio::test]
async fn redemption_driver_one_family_before_the_next() {
    for submission in [Submission::LostAfterExecution, Submission::KnownPending] {
        let mut h = Harness::new(None, &[0, 0]).await;
        h.fill(0).await;
        h.fill(1).await;
        h.close();
        h.script.lock().unwrap().next.push_back(submission);
        h.pass().await;
        for tick in 1..=2 {
            h.at(START + tick * REDEMPTION_RETRY_SECS);
            h.pass().await;
            assert_eq!(h.submissions(), [h.condition(0)]);
        }
        match submission {
            Submission::LostAfterExecution => {
                let RedemptionAttemptState::SubmissionReserved {
                    deadline_unix: Some(deadline),
                    ..
                } = h.attempts()[&h.condition(0)]
                else {
                    unreachable!()
                };
                h.at(i64::try_from(deadline).unwrap() + 1);
                h.pass().await;
            }
            Submission::KnownPending => {
                let condition = h.condition(0);
                {
                    let mut script = h.script.lock().unwrap();
                    assert!(
                        script.requests[&(
                            "GET".to_owned(),
                            format!("{RELAYER_DEPOSIT_WALLET_TRANSACTION_PATH_PREFIX}tx-1")
                        )] >= 3
                    );
                    script.transactions.get_mut("tx-1").unwrap().1 = true;
                    script.execute(&condition);
                }
                h.pass().await;
            }
            Submission::Confirm | Submission::Rejected | Submission::FailedWithId => unreachable!(),
        }
        h.pass().await;
        assert_eq!(h.custody_count(&h.condition(0)), 1);
        h.pass().await;
        assert_eq!(h.submissions().last(), Some(&h.condition(1)));
    }
}

/// PASS: a condition whose later order failed before POST still resolves, redeems and completes
/// custody.
/// FAIL: the terminal pre-POST failure keeps the condition out of resolution discovery.
#[tokio::test]
async fn redemption_driver_resolves_after_pre_post_failure() {
    let mut h = Harness::new(None, &[0]).await;
    h.fill(0).await;
    let failed = h.candidate(0, "pre-post-failed").await;
    h.expire_before_post(&failed);
    h.assert_oracle();
    h.close();
    h.pass().await;
    assert_eq!(h.submissions(), [h.condition(0)]);
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(0)), 1);
}

/// PASS: while one condition's resolution lookup keeps failing, another condition's confirmed
/// redemption reaches custody and admission stays open; the failing condition resolves once its
/// lookup recovers.
/// FAIL: the failed lookup holds back custody, closes admission, or is never retried.
#[tokio::test]
async fn redemption_driver_proceeds_while_a_resolution_lookup_fails() {
    let mut h = Harness::new(None, &[0, 0]).await;
    h.fill(0).await;
    h.fill(1).await;
    {
        let mut script = h.script.lock().unwrap();
        script.markets[0].closed = true;
        script.markets[0].redeemable = true;
    }
    h.pass().await;
    assert_eq!(h.submissions(), [h.condition(0)]);
    {
        let mut script = h.script.lock().unwrap();
        script.markets[1].closed = true;
        script.markets[1].redeemable = true;
        script.markets[1].lookup_down = true;
    }
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(0)), 1);
    assert!(h.dispatches());
    assert!(
        !h.records()
            .iter()
            .any(|e| matches!(&e.payload, LiveJournalPayload::ResolutionFinalized(r) if r.condition_id.0 == h.condition(1)))
    );
    h.script.lock().unwrap().markets[1].lookup_down = false;
    h.pass().await;
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(1)), 1);
    assert!(h.dispatches());
}

/// PASS: an account switched off before its losing position resolves still redeems it and
/// completes custody.
/// FAIL: a zero payout on an unarmed account is skipped, leaving its custody work forever.
#[tokio::test]
async fn redemption_driver_completes_losing_custody_for_an_unarmed_account() {
    let mut h = Harness::new(None, &[1]).await;
    h.fill(0).await;
    let mut off = h.state.config.live_accounts.snapshot().as_ref().clone();
    off.accounts[0].requested_live_mode = "off".to_owned();
    off.accounts[0].effective_live_mode = "off".to_owned();
    h.state.config.live_accounts.store(off);
    h.close();
    h.pass().await;
    assert_eq!(
        h.summary().receivable_by_condition[&h.condition(0)],
        CollateralAmount::ZERO
    );
    assert_eq!(h.submissions(), [h.condition(0)]);
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(0)), 1);
    assert!(h.summary().receivable_by_condition.is_empty());
}

/// PASS: redeemable Data API rows preserve financial gates but cannot trigger submission before journal resolution.
/// FAIL: a redeemable flag alone closes the gates or causes a Relayer POST.
#[tokio::test]
async fn redemption_driver_waits_for_journal_resolution() {
    let mut h = Harness::new(None, &[0]).await;
    h.fill(0).await;
    h.script.lock().unwrap().markets[0].redeemable = true;
    h.gate().await;
    h.pass().await;
    assert!(h.submissions().is_empty());
    assert!(
        !h.records()
            .iter()
            .any(|e| matches!(e.payload, LiveJournalPayload::ResolutionFinalized(_)))
    );
    h.close();
    h.pass().await;
    assert_eq!(h.submissions(), [h.condition(0)]);
    assert_eq!(
        h.records()
            .iter()
            .filter(|e| matches!(e.payload, LiveJournalPayload::ResolutionFinalized(_)))
            .count(),
        1
    );
}

/// PASS: journal custody work selects 30 seconds and the last reconciled custody restores 300 seconds.
/// FAIL: the cadence ignores outstanding custody or remains fast after completion.
#[tokio::test]
async fn redemption_driver_cadence_tracks_custody_work() {
    let mut h = Harness::new(None, &[0]).await;
    h.fill(0).await;
    h.close();
    h.pass().await;
    assert_eq!(redemption_cadence_secs(&h.state), 30);
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(0)), 1);
    assert_eq!(redemption_cadence_secs(&h.state), 300);
}

/// The end-to-end scenario's name, and the variable that makes a run of it the fresh process that
/// reopens a finished scenario's files.
const END_TO_END: &str =
    "live_fanout::tests::unattended_scenario::redemption_driver_unattended_end_to_end";
const REOPEN_SAVED: &str = "PE_UNATTENDED_SCENARIO_SAVED";

/// PASS: unattended winners/loser, lost reply, midnight, custody surplus, rebate, and a fresh
/// process reopening the files, replay exactly once.
/// FAIL: a due confirmation/custody needs more than two passes, submits early, double counts, or disagrees with replay.
#[tokio::test]
async fn redemption_driver_unattended_end_to_end() {
    if let Some(saved) = std::env::var_os(REOPEN_SAVED) {
        let saved: serde_json::Value =
            serde_json::from_slice(&std::fs::read(saved).unwrap()).unwrap();
        cold_restart(
            Path::new(saved["fixture"].as_str().unwrap()),
            &AccountId::new(saved["account"].as_str().unwrap()).unwrap(),
            OffsetDateTime::from_unix_timestamp(saved["now_unix"].as_i64().unwrap()).unwrap(),
            &saved["snapshot"],
            "scenario",
            END_TO_END,
        );
        return;
    }
    let mut h = Harness::new(None, &[0, 0, 1, 0]).await;
    for index in 0..3 {
        h.fill(index).await;
    }
    for market in &mut h.script.lock().unwrap().markets[..3] {
        market.redeemable = true;
    }
    h.gate().await;
    h.pass().await;
    assert!(h.submissions().is_empty());
    h.close();
    h.script
        .lock()
        .unwrap()
        .next
        .push_back(Submission::LostAfterExecution);
    h.pass().await;
    assert_eq!(
        h.summary().receivable_by_condition[&h.condition(2)],
        CollateralAmount::ZERO
    );
    let deadline = h.deadline();
    h.at(deadline);
    h.pass().await;
    assert_eq!(h.state.closures.reason("acct"), Some("redemption pending"));
    assert_eq!(h.submissions(), [h.condition(0)]);
    h.at(deadline + 1);
    h.pass().await;
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(0)), 1);
    assert_eq!(h.summary().receivable, dec!(3.125));
    // A's custody reopens admission while B's payout is outstanding and not yet submitted.
    assert!(h.dispatches());
    let before = h.summary();
    let candidate = h.candidate(3, "admitted-with-B-outstanding").await;
    assert_eq!(
        candidate.economic.balance.cash_before.to_decimal(),
        before.economic_cash.unwrap() - before.receivable
    );
    h.expire_before_post(&candidate);
    h.assert_oracle();
    let late_condition = h.condition(0);
    h.script.lock().unwrap().late_execution = Some(late_condition);
    h.script
        .lock()
        .unwrap()
        .next
        .push_back(Submission::KnownPending);
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(0)), 1);
    assert_eq!(
        h.submissions(),
        [h.condition(0), h.condition(0), h.condition(1)]
    );
    // B's pending transaction closes admission until its custody.
    assert_eq!(h.state.closures.reason("acct"), Some("redemption pending"));
    assert!(!h.dispatches());
    h.script.lock().unwrap().late_execution = None;
    let midnight = (START.div_euclid(86_400) + 1) * 86_400;
    h.at(midnight + 1);
    h.gate().await;
    assert_eq!(
        h.summary().daily_marks[&midnight].to_decimal(),
        before.economic_cash.unwrap()
    );
    {
        let condition = h.condition(1);
        let mut script = h.script.lock().unwrap();
        script.custody_bonus = dec!(10);
        script.execute(&condition);
        script.transactions.get_mut("tx-3").unwrap().1 = true;
    }
    h.pass().await;
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(1)), 1);
    assert!(h.dispatches());
    assert_eq!(h.summary().receivable, Decimal::ZERO);
    assert_eq!(
        redemption_cadence_secs(&h.state),
        30,
        "zero-payout custody remains work"
    );
    assert_eq!(
        h.summary().economic_cash,
        Some(before.economic_cash.unwrap() + dec!(10))
    );
    h.pass().await;
    h.pass().await;
    assert_eq!(h.custody_count(&h.condition(2)), 1);
    assert!(h.dispatches());
    assert!(h.summary().receivable_by_condition.is_empty());
    assert_eq!(redemption_cadence_secs(&h.state), 300);
    h.script.lock().unwrap().cash += dec!(3);
    h.gate().await;
    assert_eq!(
        h.summary().economic_cash,
        Some(before.economic_cash.unwrap() + dec!(13))
    );
    assert_eq!(h.summary().baseline_equity.unwrap().to_decimal(), dec!(100));
    let credits = h
        .records()
        .into_iter()
        .filter_map(|e| {
            if let LiveJournalPayload::CollateralCredited(a) = e.payload {
                Some(a.credited)
            } else {
                None
            }
        })
        .collect::<Vec<_>>();
    assert_eq!(
        credits,
        [CollateralAmount::from_decimal_exact(dec!(3)).unwrap()]
    );
    // Every recorded account read carries the wallets' unlimited allowance as u64::MAX: the
    // admissions and orders built from it, and the marks, custody and credit from the venue reads.
    let mut account_reads = BTreeMap::<&str, usize>::new();
    for event in h.records() {
        let (kind, allowance) = match &event.payload {
            LiveJournalPayload::AdmissionEvaluated(admission) => (
                "admission",
                admission.account_state.as_ref().unwrap().allowance,
            ),
            LiveJournalPayload::OrderPrepared(prepared) => {
                ("prepared", prepared.account_state.allowance)
            }
            LiveJournalPayload::AccountPortfolioMarked(mark) => {
                ("mark", mark.account_state.allowance)
            }
            LiveJournalPayload::RedemptionCustodyReconciled(custody) => {
                ("custody", custody.account_state.allowance)
            }
            LiveJournalPayload::CollateralCredited(credit) => {
                ("credit", credit.account_state.allowance)
            }
            _ => continue,
        };
        assert_eq!(allowance, CollateralAmount::from_atomic(u64::MAX), "{kind}");
        *account_reads.entry(kind).or_default() += 1;
    }
    assert_eq!(
        account_reads.keys().copied().collect::<Vec<_>>(),
        ["admission", "credit", "custody", "mark", "prepared"]
    );
    let saved = serde_json::json!({
        "fixture": h.dir.path(),
        "account": h.account.account_id.as_str(),
        "now_unix": h.now.unix_timestamp(),
        "snapshot": complete_snapshot(&h.state, &h.account.account_id),
    });
    let Harness {
        dir,
        state,
        server: _server,
        ..
    } = h;
    // The fresh process must acquire its own writers after this one's owners have stopped.
    drop(state);
    wait_for_source_writer(&dir.path().join("live-source.log")).await;
    let saved_path = dir.path().join("expected.json");
    std::fs::write(&saved_path, serde_json::to_vec(&saved).unwrap()).unwrap();
    let reopened = std::process::Command::new(std::env::current_exe().unwrap())
        .args([END_TO_END, "--exact", "--nocapture"])
        .env(REOPEN_SAVED, &saved_path)
        .output()
        .unwrap();
    let stdout = String::from_utf8_lossy(&reopened.stdout);
    assert!(
        reopened.status.success()
            && stdout.contains("RESTART process=scenario")
            && stdout.contains("1 passed"),
        "{stdout}\n{}",
        String::from_utf8_lossy(&reopened.stderr)
    );
}

fn next_actions(
    attempts: &imbl::HashMap<RedemptionAttemptIdentity, RedemptionAttempt>,
    now: OffsetDateTime,
) -> BTreeMap<String, Vec<pe_execution_core::RedemptionAction>> {
    attempts
        .values()
        .map(|attempt| {
            let route =
                if pe_venue_polymarket::redemption::is_position_router(&attempt.identity.adapter) {
                    PolymarketBuyRoute::ExchangeV3
                } else {
                    PolymarketBuyRoute::Ctf
                };
            let (_, actions) = pe_execution_core::advance(
                route,
                attempt.state.clone(),
                pe_execution_core::RedemptionEvent::ResolvedWinnerBalanceObserved {
                    now,
                    redeemable_balance: CollateralAmount::ZERO,
                    request_hash: "next-fixture-request".to_owned(),
                },
            );
            (attempt.identity.condition_id.0.clone(), actions)
        })
        .collect()
}

fn restart_redemption_harness(h: &mut Harness) {
    let records = h.records();
    let before = complete_snapshot(&h.state, &h.account.account_id);
    let after_deadlines = h.now + time::Duration::minutes(5);
    let before_actions = {
        let live = sync_live(&h.state).unwrap();
        let view = live.view(&h.account.account_id).unwrap().unwrap();
        next_actions(
            view.financial.main.redemption_attempts.as_map(),
            after_deadlines,
        )
    };
    h.state.live = Mutex::default();
    let spare = LiveJournal::open(h.dir.path().join("restart-spare.journal")).unwrap();
    drop(std::mem::replace(
        &mut h.state.config.journal,
        Arc::new(spare),
    ));
    h.state.config.journal = Arc::new(LiveJournal::open(&h.state.config.journal_path).unwrap());
    let rebuilt = SourceReceiptIndex::replay(&h.dir.path().join("live-source.log")).unwrap();
    let append_index = std::mem::replace(&mut h.state.config.source_receipts, rebuilt);
    h.state.closures = AdmissionClosures::default();
    assert_eq!(complete_snapshot(&h.state, &h.account.account_id), before);
    let attempts = pe_execution_core::reconstruct_redemption_attempts(&records);
    let live = sync_live(&h.state).unwrap();
    let view = live.view(&h.account.account_id).unwrap().unwrap();
    assert_eq!(
        view.financial.main.redemption_attempts.clone().into_inner(),
        attempts
    );
    let restarted_actions = next_actions(
        view.financial.main.redemption_attempts.as_map(),
        after_deadlines,
    );
    assert_eq!(restarted_actions, before_actions);
    for attempt in view.financial.main.redemption_attempts.as_map().values() {
        if matches!(
            attempt.state,
            RedemptionAttemptState::Failed { .. }
                | RedemptionAttemptState::SubmissionReserved { .. }
        ) {
            let actions = &restarted_actions[&attempt.identity.condition_id.0];
            if pe_venue_polymarket::redemption::is_position_router(&attempt.identity.adapter) {
                assert_eq!(actions, &[pe_execution_core::RedemptionAction::Closed]);
            } else {
                assert!(matches!(
                    actions.as_slice(),
                    [pe_execution_core::RedemptionAction::SubmitOnce { .. }]
                ));
            }
        }
    }
    assert_eq!(
        view.recovery.inventory().open_orders,
        recovery_inventory(h.state.config.journal.path(), None)
            .unwrap()
            .open_orders
    );
    assert_eq!(
        view.recovery.inventory().approved_admissions,
        recovery_inventory(h.state.config.journal.path(), None)
            .unwrap()
            .approved_admissions
    );
    drop(live);
    h.assert_oracle();
    // The retained prefix has been verified from disk. Restore the index the still-running
    // source writer extends, so the resumed fan-out can cite newly appended receipts.
    h.state.config.source_receipts = append_index;
}

#[tokio::test]
async fn mixed_protocol_live_restart() {
    for (route, case) in [
        (PolymarketBuyRoute::Ctf, OrderFrameCase::Matching),
        (PolymarketBuyRoute::ExchangeV3, OrderFrameCase::Matching),
        (
            PolymarketBuyRoute::ExchangeV3,
            OrderFrameCase::MismatchedClobIds,
        ),
    ] {
        crash_after_order_post(route, case).await;
    }
    for (path, identified) in [("/submit", false), ("/v1/account/transactions/tx-1", true)] {
        let mut h = Harness::new(None, &[1]).await;
        h.script.lock().unwrap().markets[0] = Market::protocol_v2(1);
        h.fill(0).await;
        h.close();
        let arrived = Arc::new(tokio::sync::Notify::new());
        h.script.lock().unwrap().pause_reply = Some((path.to_owned(), arrived.clone()));
        {
            let pass = drive_redemptions(&mut h.state, h.now);
            tokio::pin!(pass);
            tokio::select! {
                () = arrived.notified() => {}
                () = &mut pass => panic!("redemption returned before {path}"),
                () = tokio::time::sleep(Duration::from_secs(5)) => panic!("loopback did not reach {path}"),
            }
        }
        let condition = h.condition(0);
        if identified {
            assert!(matches!(
                h.attempts()[&condition],
                RedemptionAttemptState::InFlight { .. }
            ));
        } else {
            assert!(matches!(
                h.attempts()[&condition],
                RedemptionAttemptState::SubmissionReserved { .. }
            ));
        }
        h.script.lock().unwrap().pause_reply = None;
        restart_redemption_harness(&mut h);
        h.pass().await;
        h.pass().await;
        assert_eq!(h.submissions().as_slice(), std::slice::from_ref(&condition));
        assert_eq!(
            h.custody_count(&condition),
            usize::from(identified),
            "{path}: attempts {:?}, closure {:?}, requests {:?}",
            h.attempts(),
            h.state.closures.reason("acct"),
            h.script.lock().unwrap().requests
        );
        assert_eq!(h.dispatches(), identified);
        if identified {
            check_protocol_v2_preparation(&h);
        }
    }
    for (fault, immediate, restarted) in [
        (
            Submission::LostAfterExecution,
            "Router submission response was lost",
            "Router redemption has no durable Relayer transaction ID",
        ),
        (
            Submission::Rejected,
            "Relayer rejected Router submission with HTTP 400",
            "Router redemption has no durable Relayer transaction ID",
        ),
        (
            Submission::FailedWithId,
            "Relayer Router transaction terminated as Failed",
            "Relayer Router transaction terminated as Failed",
        ),
        (
            Submission::KnownPending,
            "Relayer returned an invalid Router transaction result",
            "Relayer returned an invalid Router transaction result",
        ),
    ] {
        let mut h = Harness::new(None, &[0, 1]).await;
        h.script.lock().unwrap().markets[1] = Market::protocol_v2(1);

        h.fill(0).await;
        h.close();
        h.script
            .lock()
            .unwrap()
            .next
            .push_back(Submission::LostAfterExecution);
        h.pass().await;
        let deadline = h.deadline();
        restart_redemption_harness(&mut h);
        h.at(deadline + 1);
        h.pass().await;
        h.pass().await;
        assert_eq!(h.submissions(), [h.condition(0), h.condition(0)]);
        assert_eq!(h.custody_count(&h.condition(0)), 1);

        {
            let mut script = h.script.lock().unwrap();
            script.markets[1].closed = false;
            script.markets[1].redeemable = false;
        }
        h.fill(1).await;
        h.close();
        h.script.lock().unwrap().next.push_back(fault);
        h.pass().await;
        assert_eq!(h.state.closures.reason("acct"), Some(immediate));
        assert!(!h.dispatches());

        restart_redemption_harness(&mut h);
        h.at(deadline + 500);
        h.pass().await;
        assert_eq!(h.state.closures.reason("acct"), Some(restarted));
        assert!(!h.dispatches());
        assert_eq!(
            h.submissions(),
            [h.condition(0), h.condition(0), h.condition(1)]
        );
        assert_eq!(h.custody_count(&h.condition(1)), 0);
        assert!(
            h.summary()
                .receivable_by_condition
                .contains_key(&h.condition(1))
        );
        assert_eq!(h.script.lock().unwrap().router_requests.len(), 1);
    }

    let mut h = Harness::new(None, &[1]).await;
    h.script.lock().unwrap().markets[0] = Market::protocol_v2(1);
    h.fill(0).await;
    h.close();
    let old_time = h.now;
    let mut snapshot = h.state.config.live_accounts.snapshot().as_ref().clone();
    let mut earlier = h.account.clone();
    earlier.account_id = AccountId::new("a").unwrap();
    snapshot.accounts.push(earlier);
    h.state.config.live_accounts.store(snapshot);
    h.script.lock().unwrap().clock_after_earlier_account = Some(h.clock.clone());
    drive_redemptions(&mut h.state, old_time).await;
    assert_eq!(h.clock.load(Ordering::SeqCst), START + 241);
    h.at(START + 241);
    h.assert_oracle();
    let reserved = h
        .records()
        .into_iter()
        .find(|event| matches!(event.payload, LiveJournalPayload::RedemptionRequested(_)))
        .unwrap();
    assert_eq!(reserved.timestamp, h.now);
    let LiveJournalPayload::RedemptionRequested(audit) = reserved.payload else {
        unreachable!()
    };
    assert_eq!(
        audit.request.deadline_unix,
        router_redemption::router_deadline(h.now)
    );
    assert!(matches!(
        h.attempts()[&h.condition(0)],
        RedemptionAttemptState::ConfirmedAwaitingBalance { .. }
    ));
    restart_redemption_harness(&mut h);
    h.pass().await;
    h.pass().await;
    assert_eq!(h.submissions(), [h.condition(0)]);
    assert_eq!(h.custody_count(&h.condition(0)), 1);
    assert!(h.dispatches());
    check_protocol_v2_preparation(&h);

    let mut legacy = Harness::new(None, &[1]).await;
    legacy.fill(0).await;
    legacy.close();
    legacy
        .script
        .lock()
        .unwrap()
        .next
        .push_back(Submission::FailedWithId);
    legacy.pass().await;
    assert!(matches!(
        legacy.attempts()[&legacy.condition(0)],
        RedemptionAttemptState::Failed { .. }
    ));
    restart_redemption_harness(&mut legacy);
    legacy.at(START + REDEMPTION_RETRY_SECS + 1);
    legacy.pass().await;
    legacy.pass().await;
    assert_eq!(
        legacy.submissions(),
        [legacy.condition(0), legacy.condition(0)]
    );
    assert_eq!(legacy.custody_count(&legacy.condition(0)), 1);
}

fn check_protocol_v2_preparation(h: &Harness) {
    use crate::qualification::verify_live_preparation_posture;
    use pe_event_log::Reader;

    let live = h.state.config.journal.path();
    let source = h.dir.path().join("live-source.log");
    let status = h.dir.path().join("status-fixture.json");
    std::fs::write(&status, json!({"live": {
        "stale":false, "pending_dispatch_seeds":0, "ready_dispatch_seeds":0,
        "accounts":[{"account_id":"acct", "requested_live_mode":"off", "effective_live_mode":"off", "armed":false}],
    }}).to_string()).unwrap();
    let tail = LiveJournal::verified_tail(live).unwrap();
    assert_eq!(
        verify_live_preparation_posture(live, &source, &status).unwrap(),
        tail
    );
    let events = h.records();
    let gamma = events
        .iter()
        .find_map(|event| match &event.payload {
            LiveJournalPayload::AdmissionEvaluated(audit) => {
                Some(audit.economic.admission.receipts.gamma)
            }
            _ => None,
        })
        .unwrap();
    let offset = Reader::replay_with_offsets(&source)
        .unwrap()
        .find_map(|item| {
            let (offset, sequence, envelope) = item.unwrap();
            (sequence == gamma.sequence && envelope.this_hash == gamma.this_hash)
                .then(|| usize::try_from(offset).unwrap())
        })
        .unwrap();
    let no_gamma = h.dir.path().join("missing-gamma-source.log");
    std::fs::write(&no_gamma, &std::fs::read(&source).unwrap()[..offset]).unwrap();
    assert!(
        verify_live_preparation_posture(live, &no_gamma, &status)
            .unwrap_err()
            .to_string()
            .contains("retained Gamma receipt")
    );

    for (file, expected) in [
        ("open-order.journal", "nonterminal live order"),
        ("awaiting-custody.journal", "unresolved live custody"),
        (
            "tampered-proof.journal",
            "Router redemption journal evidence or transition is invalid",
        ),
    ] {
        let journal = LiveJournal::open(h.dir.path().join(file)).unwrap();
        for event in &events {
            let mut payload = event.payload.clone();
            match &mut payload {
                LiveJournalPayload::RedemptionReceiptTransition(audit)
                    if file == "tampered-proof.journal" =>
                {
                    audit.evidence.pop();
                    audit.evidence_hashes = http_attempt_hashes(&audit.evidence).unwrap();
                }
                LiveJournalPayload::RedemptionCustodyReconciled(_)
                    if file == "awaiting-custody.journal" =>
                {
                    break;
                }
                _ => {}
            }
            journal
                .append(event.account_id.clone(), event.timestamp, payload)
                .unwrap();
            if file == "open-order.journal"
                && matches!(event.payload, LiveJournalPayload::OrderPrepared(_))
            {
                break;
            }
        }
        assert!(
            verify_live_preparation_posture(journal.path(), &source, &status)
                .unwrap_err()
                .to_string()
                .contains(expected),
            "{file}"
        );
    }
    assert!(matches!(
        crate::paper_recovery::validate_successor_guards(
            &h.state.config.paper_log.snapshot().unwrap(),
            &h.state.config.paper_state,
            usize::from(tail.last_sequence.is_some()),
        ),
        Err(crate::paper_recovery::SuccessorGuardError::LiveJournalRecords)
    ));
}

async fn stage_order_frame(h: &Harness, market: &Market) -> (DispatchSeedRow, AppendReceipt) {
    use crate::frame_admission::FeedHistoryFrontier;
    use crate::orchestrator::{
        Orchestrator, OrchestratorConfig, SCENARIO_TERMINAL_CLOCK, ScenarioHooks,
    };
    use crate::orchestrator_control::{OrchestratorControl, ReconciliationUpdate};
    use crate::paper_recovery::{QualificationStarted, TailBinding};
    use pe_strategy_winner_follow::{ExecutionMode, WinnerFollowStrategy};

    let state = &h.state;
    let db = &state.config.paper_state;
    let wallet = WalletAddress([0xaa; 20]);
    db.record_reconciled_history_status(&pe_paper_state::WalletHistoryStatusRecord {
        wallet,
        complete: true,
        proof_json: "{}".to_owned(),
        updated_at_unix: START - 1,
    })
    .unwrap();
    let runtime = state.config.runtime_config.snapshot();
    let paper_path = h.dir.path().join("paper.log");
    let source_path = h.dir.path().join("live-source.log");
    let start = state
        .config
        .paper_log
        .append_synced(EnvelopeIn {
            source_id: SourceId("pe-service.paper".to_owned()),
            schema_version: crate::paper_recovery::PAPER_LOG_SCHEMA_VERSION,
            parser_version: 1,
            observed_at: SourceTimestamp(h.now),
            received_at: ReceivedAt(h.now),
            content_type: ContentType::Json,
            payload: serde_json::to_vec(&PaperLogRecord::QualificationStarted(Arc::new(
                QualificationStarted {
                    starting_bankroll: CollateralAmount::from_atomic(10_000_000),
                    paper_prefix: TailBinding::from(
                        &pe_event_log::Scanner::verify(&paper_path).unwrap(),
                    ),
                    source_prefix: TailBinding::from(
                        &pe_event_log::Scanner::verify(&source_path).unwrap(),
                    ),
                    live_prefix: TailBinding::from(
                        &LiveJournal::verified_tail(state.config.journal.path()).unwrap(),
                    ),
                    artifact_blake3: "fixture".to_owned(),
                    static_config_hash: "fixture".to_owned(),
                    hot_config_hash: runtime.canonical_hash(),
                    generation: "protocol-frame".to_owned(),
                    activation_id: "protocol-frame".to_owned(),
                    ranking_batch_id: 1,
                    membership: vec![wallet],
                    membership_proofs_hash: "fixture".to_owned(),
                    schema_version: 3,
                    parser_version: 1,
                    financial_semantic_version: crate::paper_recovery::FINANCIAL_SEMANTIC_VERSION,
                },
            )))
            .unwrap(),
        })
        .unwrap();
    db.reset_financial_era(start, CollateralAmount::from_atomic(10_000_000), None)
        .unwrap();

    let health = crate::health::new_shared_health_with_ws(false, true, 90);
    let (control, receiver) = tokio::sync::mpsc::channel(4);
    let hooks = Arc::new(ScenarioHooks::default());
    hooks.financial_clock_unix.store(START, Ordering::SeqCst);
    hooks.age_clock.lock().unwrap().extend([h.now; 16]);
    let host = state.config.clob_base_url.clone();
    let source = &state.config.source_log;
    let mut owner = Orchestrator::new(
        LiveWatchlist::new(Watchlist {
            entries: vec![pe_trader_index::WatchlistEntry {
                wallet,
                tier: pe_trader_index::WatchlistTier::Active,
                leader_score_bps: BasisPoints(500),
                lcb_5pct_bps: BasisPoints(500),
                win_rate_bps: BasisPoints(9_000),
                closed_trades_in_window: 100,
                reconstruction_quality: ReconstructionQuality::new(100).unwrap(),
            }],
            snapshot_at: SourceTimestamp(h.now),
            active_count: 1,
            incubator_count: 0,
        }),
        OrchestratorConfig {
            bankroll: dec!(10),
            mode: ExecutionMode::Paper,
            signal_config: pe_copy_signal_engine::SignalConfig::default(),
            max_resolution_horizon_secs: 0,
            min_resolution_horizon_secs: 0,
            max_fill_price: dec!(0.99),
            min_fill_price: Decimal::ZERO,
            price_impact_cap_bps: runtime.price_impact_cap_bps,
            entry_gate_config: crate::entry_gate::CopyEntryGateConfig,
            runtime_config: Some(state.config.runtime_config.clone()),
            live_accounts: Some(state.config.live_accounts.clone()),
            live_journal: Some(crate::orchestrator::LiveJournalAccess::Writable(
                state.config.journal.clone(),
            )),
            activity_ws_enabled: true,
            copy_latency_budget_secs: 120,
            watchlist_writer_lock: None,
        },
        WinnerFollowStrategy::new(runtime.winner_follow_config()),
        state.config.paper_log.clone(),
        db.clone(),
        pe_position_ledger::PositionLedger::new(),
        health,
        MidPriceCache::new(host.clone()).with_clock(state.clock.clone()),
        receiver,
        None,
        None,
        None,
        state.config.book_fetcher.clone(),
    )
    .unwrap()
    .with_activity_frames(
        source.clone(),
        90,
        Arc::new(crate::asset_identity::AssetIdentityResolver::new_runtime(
            Arc::new(pe_source_polymarket_public::ReqwestFetcher::new(
                state.config.http.clone(),
            )),
            host.clone(),
            1,
            source.clone(),
        )),
    )
    .with_live_dispatch_ready(state.config.dispatch_ready.clone());
    owner
        .configure_financial_log_paths(
            paper_path,
            source_path,
            state.admission.clone(),
            Arc::new(HistoricalMarkAdapter::new(
                state.config.http.clone(),
                &host,
                source.clone(),
            )),
            state.config.source_receipts.clone(),
        )
        .unwrap();
    owner.set_scenario_hooks(hooks);

    let page = source
        .append(EnvelopeIn {
            source_id: SourceId(crate::trade_poller::ACTIVITY_POLL_SOURCE_ID.to_owned()),
            schema_version: 3,
            parser_version: 2,
            observed_at: SourceTimestamp(h.now),
            received_at: ReceivedAt(h.now),
            content_type: ContentType::Json,
            payload: b"[]".to_vec(),
        })
        .await
        .unwrap();
    let (occurrence, page) =
        activity_page_fixture(page, b"[]", Some(START - 2), START - 1, 0, h.now);
    let commitment = source
        .append(EnvelopeIn {
            source_id: SourceId(
                crate::bucket_commit::ACTIVITY_READ_COMMITMENT_SOURCE_ID.to_owned(),
            ),
            schema_version: 2,
            parser_version: 1,
            observed_at: SourceTimestamp(h.now),
            received_at: ReceivedAt(h.now),
            content_type: ContentType::Json,
            payload: crate::bucket_commit::activity_read_commitment_payload_v2(
                wallet,
                START - 1,
                std::slice::from_ref(&occurrence),
                std::slice::from_ref(&page),
                &[],
            )
            .unwrap(),
        })
        .await
        .unwrap();
    let (acknowledged, ack) = tokio::sync::oneshot::channel();
    control
        .send(OrchestratorControl::ReconciliationUpdate {
            update: ReconciliationUpdate::Frontier(
                FeedHistoryFrontier {
                    version: 1,
                    wallet,
                    fixed_end: START - 1,
                    commitment,
                    page_occurrences: vec![occurrence],
                    pages: vec![page],
                },
                None,
            ),
            acknowledged,
        })
        .await
        .unwrap();

    let mut task = tokio::spawn(SCENARIO_TERMINAL_CLOCK.scope(h.now, async move {
        owner.run_coordinated(std::future::pending::<()>()).await
    }));
    ack.await.unwrap().unwrap();
    let mut economic = finality_prepared().economic;
    economic.market.condition_id = PolymarketConditionId(market.condition.clone());
    economic.market.token_id = pe_core_types::PolymarketTokenId("123".to_owned());
    let (payload, _, trade) =
        activity_payload_pair(&economic, h.now, wallet, &format!("0x{}", "55".repeat(32)));
    let receipt = source
        .append(EnvelopeIn {
            source_id: SourceId(crate::activity_ingest::ACTIVITY_WS_SOURCE_ID.to_owned()),
            schema_version: pe_source_polymarket_public::ACTIVITY_SCHEMA_VERSION,
            parser_version: pe_source_polymarket_public::ACTIVITY_PARSER_VERSION,
            observed_at: SourceTimestamp(h.now),
            received_at: ReceivedAt(h.now),
            content_type: ContentType::Json,
            payload,
        })
        .await
        .unwrap();
    control
        .send(OrchestratorControl::ActivityFrameDecision { receipt })
        .await
        .unwrap();
    let (captured, barrier) = tokio::sync::oneshot::channel();
    control
        .send(OrchestratorControl::CaptureAdmissionLedger { wallet, captured })
        .await
        .unwrap();
    tokio::select! {
        result = barrier => { result.unwrap().unwrap(); }
        stopped = &mut task => panic!("frame owner stopped before staging: {stopped:?}"),
    }
    task.abort();
    let _ = task.await;
    let row = db.decision_pending_for(&trade).unwrap().unwrap();
    let replay = crate::decision_replay::replay_decision_pending_with_control(
        &row,
        state.config.journal.path(),
    )
    .unwrap();
    assert!(replay.continuation.is_activity_frame());
    let seeds = db.unfinalized_ready_dispatch_seeds().unwrap();
    assert_eq!(
        seeds.len(),
        1,
        "frame decision: {}",
        row.post_commit_inputs_json
    );
    let seed = seeds.into_iter().next().unwrap();
    assert_eq!(
        seed.paper_outcome.as_deref(),
        Some("no_fill:impact_absorbs_zero")
    );
    // This paper-only decline occurs before an order is prepared. The terminal book evidence
    // records the paper policy's selected trading ID from the source-backed admission.
    let paper_book = replay.post_boundary.body.book.as_ref().unwrap();
    assert_eq!(paper_book.request_token_id.as_deref(), Some("123"));
    if market.router {
        assert_ne!(
            paper_book.request_token_id.as_deref(),
            Some(market.tokens[0].as_str())
        );
    }
    let frozen = parse_frozen_signal(&seed).unwrap();
    assert_eq!(frozen.observation.source_receipt, receipt);
    assert_eq!(frozen.observation.complete_bound_receipt, receipt);
    assert!(frozen.control_journal_seq.is_some());
    let proof: crate::frame_admission::FrameDecisionProof =
        serde_json::from_value(replay.continuation.facts.decision_inputs).unwrap();
    (seed, proof.inputs.identity.unwrap().receipt)
}

#[derive(Clone, Copy)]
pub(super) enum OrderFrameCase {
    Matching,
    MissingLiveAlias,
    MismatchedClobIds,
}

pub(super) async fn crash_after_order_post(route: PolymarketBuyRoute, case: OrderFrameCase) {
    let mut h = Harness::new(None, &[0]).await;
    if route == PolymarketBuyRoute::ExchangeV3 {
        h.script.lock().unwrap().markets[0] = Market::protocol_v2(0);
    }
    let posted = Arc::new(tokio::sync::Notify::new());
    {
        let mut script = h.script.lock().unwrap();
        script.order_arrived = Some(posted.clone());
        script.legacy_clob_ids = matches!(case, OrderFrameCase::MismatchedClobIds);
    }
    let mut snapshot = h.state.config.live_accounts.snapshot().as_ref().clone();
    snapshot.fetched_at_unix = Some(h.now.unix_timestamp());
    h.state.config.live_accounts.store(snapshot);
    let host = h.state.config.clob_base_url.clone();
    h.state.admission = LiveAdmissionBuilder::new(
        h.state.config.http.clone(),
        &host,
        &host,
        h.state.config.source_log.clone(),
    )
    .with_clock(h.state.clock.clone());
    h.state.config.book_fetcher = Arc::new(
        ReqwestClobBookFetcher::new(h.state.config.http.clone())
            .with_base_url(host)
            .with_source_log(h.state.config.source_log.clone())
            .with_clock(h.state.clock.clone()),
    );
    h.state.config.mid_price_cache =
        MidPriceCache::new("http://127.0.0.1:9".to_owned()).with_clock(h.state.clock.clone());
    let mut runtime = h.state.config.runtime_config.snapshot().as_ref().clone();
    runtime.per_trade_cap = pe_strategy_winner_follow::PerTradeCap::Unlimited;
    runtime.min_fill_price = Decimal::ZERO;
    runtime.max_fill_price = dec!(0.99);
    runtime.min_resolution_horizon_secs = 0;
    runtime.max_resolution_horizon_secs = 0;
    // Stage normally, then take the paper-only below-minimum branch. The loopback account
    // supplies its own dollar sizing for ordinary live.
    runtime.sizing_mode = SizingMode::CashFraction {
        fraction: dec!(0.01),
    };
    h.state.config.runtime_config.store(runtime);
    let market = h.script.lock().unwrap().markets[0].clone();
    h.script.lock().unwrap().paper_ids = true;
    let (seed, frame_gamma) = stage_order_frame(&h, &market).await;
    if market.router && matches!(case, OrderFrameCase::Matching) {
        // Historical continuations use build(), while the staged frame uses build_paper().
        let historical = h
            .state
            .admission
            .build(&PolymarketConditionId(market.condition.clone()), h.now)
            .await
            .unwrap();
        let gamma = h
            .state
            .config
            .source_receipts
            .source_envelope(historical.receipts.gamma)
            .unwrap();
        let gamma: Value = serde_json::from_slice(&gamma.payload).unwrap();
        let alias: [String; 2] =
            serde_json::from_str(gamma[0]["clobTokenIds"].as_str().unwrap()).unwrap();
        let position_ids: [String; 2] =
            serde_json::from_value(gamma[0]["positionIds"].clone()).unwrap();
        let selected = historical
            .market
            .ordered_outcome_token_ids
            .map(|token| token.0);
        assert_eq!(selected, alias);
        assert_ne!(selected, position_ids);
    }
    {
        let mut script = h.script.lock().unwrap();
        script.paper_ids = false;
        script.omit_live_alias = matches!(case, OrderFrameCase::MissingLiveAlias);
    }
    if matches!(case, OrderFrameCase::MismatchedClobIds) {
        run_dispatch_pass(&mut h.state).await.unwrap();
        assert!(
            !h.script
                .lock()
                .unwrap()
                .requests
                .contains_key(&("POST".to_owned(), "/order".to_owned()))
        );
        assert!(
            h.records()
                .iter()
                .all(|event| !matches!(event.payload, LiveJournalPayload::OrderPrepared(_)))
        );
        return;
    }
    {
        let dispatch = run_dispatch_pass(&mut h.state);
        tokio::pin!(dispatch);
        tokio::select! {
            () = posted.notified() => {}
            result = &mut dispatch => panic!("dispatch did not reach the loopback POST: {result:?}"),
            () = tokio::time::sleep(Duration::from_secs(15)) => panic!("loopback POST did not arrive"),
        }
    }
    let records = h.records();
    assert!(
        records
            .iter()
            .all(|event| !matches!(event.payload, LiveJournalPayload::OrderPosted(_)))
    );
    let prepared = records
        .iter()
        .find_map(|event| match &event.payload {
            LiveJournalPayload::OrderPrepared(audit) => Some(audit),
            _ => None,
        })
        .unwrap();
    let hash = prepared.prepared.order_hash.clone();
    prepared.prepared.verify_buy_route(route).unwrap();
    assert_eq!(prepared.prepared.salt, "42");
    assert_eq!(prepared.identity.dispatch_id, seed.dispatch_id);
    assert_eq!(
        prepared.prepared.timestamp_ms,
        u64::try_from(unix_millis_i64(h.now)).unwrap()
    );
    assert_eq!(prepared.prepared.token_id.0, market.tokens[0]);
    assert_ne!(prepared.economic.admission.receipts.gamma, frame_gamma);
    if matches!(case, OrderFrameCase::MissingLiveAlias) {
        let retained_gamma = |receipt| {
            let envelope = h
                .state
                .config
                .source_receipts
                .source_envelope(receipt)
                .unwrap();
            serde_json::from_slice::<Value>(&envelope.payload).unwrap()
        };
        assert_eq!(
            retained_gamma(frame_gamma)[0]["clobTokenIds"],
            "[\"123\",\"124\"]"
        );
        assert!(
            retained_gamma(prepared.economic.admission.receipts.gamma)[0]
                .get("clobTokenIds")
                .is_none()
        );
    }
    if route == PolymarketBuyRoute::ExchangeV3 {
        assert_ne!(prepared.prepared.token_id.0, "123");
    }
    restart_redemption_harness(&mut h);
    fn fixed_order_time() -> OffsetDateTime {
        OffsetDateTime::from_unix_timestamp(START).unwrap()
    }
    run_recovery_pass(&mut h.state, fixed_order_time, true)
        .await
        .unwrap();
    {
        let script = h.script.lock().unwrap();
        assert_eq!(
            script.requests[&("POST".to_owned(), "/order".to_owned())],
            1
        );
        assert!(
            script
                .requests
                .contains_key(&("GET".to_owned(), format!("/data/order/{hash}")))
        );
    }
    h.assert_oracle();
    if route == PolymarketBuyRoute::ExchangeV3 {
        for approved_only in [false, true] {
            let tampered = h
                .dir
                .path()
                .join(format!("domain-2-approved-{approved_only}.journal"));
            let journal = LiveJournal::open(&tampered).unwrap();
            for event in &records {
                let mut payload = event.payload.clone();
                match &mut payload {
                    LiveJournalPayload::AdmissionEvaluated(audit) if approved_only => {
                        audit.account_state.as_mut().unwrap().selected_spender =
                            pe_venue_polymarket::CTF_EXCHANGE_V2.to_string();
                    }
                    LiveJournalPayload::OrderPrepared(_) if approved_only => break,
                    LiveJournalPayload::OrderPrepared(audit) => {
                        let audit = Arc::make_mut(audit);
                        audit.prepared.exchange_domain_version = 2;
                        audit.prepared.verifying_contract =
                            pe_venue_polymarket::CTF_EXCHANGE_V2.to_string();
                        audit
                            .prepared
                            .spender
                            .clone_from(&audit.prepared.verifying_contract);
                        audit.prepared.order_hash = audit
                            .prepared
                            .recompute_buy_hash(PolymarketBuyRoute::Ctf)
                            .unwrap();
                    }
                    _ => {}
                }
                journal
                    .append(event.account_id.clone(), event.timestamp, payload)
                    .unwrap();
            }
            h.state.config.journal = Arc::new(journal);
            h.state.config.journal_path = tampered;
            h.state.live = Mutex::default();
            let requests = h.script.lock().unwrap().requests.clone();
            assert!(
                run_recovery_pass(&mut h.state, fixed_order_time, true)
                    .await
                    .is_err()
            );
            assert_eq!(h.script.lock().unwrap().requests, requests);
        }
    }
}

pub(super) async fn successful_redemption_request_counts() {
    for router in [false, true] {
        let mut h = Harness::new(None, &[1]).await;
        if router {
            h.script.lock().unwrap().markets[0] = Market::protocol_v2(1);
        }
        h.fill(0).await;
        h.close();
        h.script.lock().unwrap().requests.clear();
        h.pass().await;
        h.pass().await;
        let script = h.script.lock().unwrap();
        let count = |method: &str, path: &str| {
            script
                .requests
                .get(&(method.to_owned(), path.to_owned()))
                .copied()
                .unwrap_or_default()
        };
        assert_eq!(count("GET", "/v2/positions"), 2);
        assert_eq!(count("GET", RELAYER_DEPOSIT_WALLET_NONCE_PATH), 1);
        assert_eq!(count("POST", RELAYER_SUBMIT_PATH), 1);
        assert_eq!(count("GET", "/v1/account/transactions/tx-1"), 1);
        assert_eq!(count("POST", "/polygon"), if router { 3 } else { 0 });
        if let Some(request) = script.router_requests.first() {
            let call = &request["depositWalletParams"]["calls"][0];
            assert_eq!(call["value"], "0");
            assert_eq!(
                call["data"],
                format!(
                    "0xd217a3cc{}{:064x}{:064x}",
                    script.markets[0].condition.trim_start_matches("0x"),
                    0,
                    3_125_000
                )
            );
        }
    }
}

pub(super) async fn router_proof_across_wall_clock_step(before_post: bool) {
    let mut h = Harness::new(None, &[1]).await;
    h.script.lock().unwrap().markets[0] = Market::protocol_v2(1);
    h.fill(0).await;
    h.close();
    if before_post {
        let journal = Arc::downgrade(&h.state.config.journal);
        let clock = h.clock.clone();
        h.state.clock = Arc::new(move || {
            // Move UTC on the first read after the reservation has been appended.
            if journal.upgrade().is_some_and(|journal| {
                journal
                    .records_from(0)
                    .unwrap()
                    .last()
                    .is_some_and(|event| {
                        matches!(event.payload, LiveJournalPayload::RedemptionRequested(_))
                    })
            }) {
                clock.store(START + 69, Ordering::SeqCst);
            }
            OffsetDateTime::from_unix_timestamp(clock.load(Ordering::SeqCst)).unwrap()
        });
    } else {
        h.script.lock().unwrap().clock_during_router_proof = Some(h.clock.clone());
    }

    tokio::time::pause();
    let started = tokio::time::Instant::now();
    tokio::select! {
        () = h.pass() => {}
        () = async { loop { tokio::task::yield_now().await; } } => unreachable!(),
    }
    // Keep paused time from auto-advancing while loopback I/O is pending.
    assert_eq!(started.elapsed(), Duration::ZERO);
    tokio::time::resume();

    assert_eq!(h.submissions(), [h.condition(0)]);
    assert_eq!(
        h.script.lock().unwrap().requests
            [&("GET".to_owned(), "/v1/account/transactions/tx-1".to_owned())],
        1
    );
    let records = h.records();
    let transition = records
        .iter()
        .find(|event| {
            matches!(
                event.payload,
                LiveJournalPayload::RedemptionReceiptTransition(_)
            )
        })
        .unwrap();
    let LiveJournalPayload::RedemptionReceiptTransition(audit) = &transition.payload else {
        unreachable!()
    };
    let signed_deadline = records
        .iter()
        .find_map(|event| match &event.payload {
            LiveJournalPayload::RedemptionRequested(reservation) => {
                assert_eq!(event.timestamp.unix_timestamp(), START);
                reservation.request.deadline_unix
            }
            _ => None,
        })
        .unwrap();
    assert_eq!(transition.timestamp.unix_timestamp(), START + 69);
    assert!(u64::try_from(transition.timestamp.unix_timestamp()).unwrap() < signed_deadline);
    assert_eq!(
        audit.status,
        pe_execution_core::RedemptionReceiptStatusAudit::Confirmed
    );
    {
        let live = sync_live(&h.state).unwrap();
        let view = live.view(&h.account.account_id).unwrap().unwrap();
        assert_eq!(
            view.financial.main.router_redemptions[&h.condition(0)].closure,
            Some(RouterClosure::AwaitingCustody)
        );
    }

    restart_redemption_harness(&mut h);
    let live = sync_live(&h.state).unwrap();
    let view = live.view(&h.account.account_id).unwrap().unwrap();
    assert_eq!(
        view.financial.main.router_redemptions[&h.condition(0)].closure,
        Some(RouterClosure::AwaitingCustody)
    );
}
