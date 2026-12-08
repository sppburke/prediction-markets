//! Fail-closed two-source market admission for ordinary live Polymarket copies.
//!
//! This generalizes the isolated canary checks without changing them. Unlike canary admission,
//! NegRisk markets are admitted and `neg_risk` is carried into order preparation. Gamma and CLOB
//! legacy fee flags/rates remain audit-only in their raw source envelopes. The scheduled end is
//! an explicit source-owned evidence field parsed from the shared CLOB long-market row.

use alloy_primitives::{B256, U256};
use pe_core_types::{
    PolymarketBuyRoute, PolymarketConditionId, PolymarketTokenId, Price, ShareAmount,
};
use rust_decimal::Decimal;
use serde::Deserialize;
use serde_json::Value;

use crate::clob_resolution::{ClobMarket, parse_clob_end_date, parse_clob_market};

pub const LIVE_MARKET_SCHEMA_VERSION: u32 = 1;
pub const LIVE_MARKET_PARSER_VERSION: u32 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveMarketEvidence {
    pub condition_id: PolymarketConditionId,
    pub ordered_outcome_token_ids: [PolymarketTokenId; 2],
    pub neg_risk: bool,
    pub buy_route: Option<PolymarketBuyRoute>,
    pub live_ordered_outcomes: Option<[String; 2]>,
    pub neg_risk_market_id: Option<String>,
    /// Gamma `events[0].series[0].recurrence` (for example `15m`); absent or malformed is `None`.
    pub series_recurrence: Option<String>,
    /// Gamma `events[0].series[0].slug`, the series identity gate F checks for test series; absent,
    /// malformed or blank is `None`.
    pub series_slug: Option<String>,
    pub minimum_tick_size: Price,
    pub minimum_order_size: ShareAmount,
    pub scheduled_end_unix: Option<i64>,
    pub observed_at_unix: i64,
    pub schema_version: u32,
    pub parser_version: u32,
    pub freshness_window_secs: u64,
}

impl LiveMarketEvidence {
    pub fn validate_fresh(&self, now_unix: i64) -> Result<(), LiveMarketError> {
        let age = now_unix
            .checked_sub(self.observed_at_unix)
            .ok_or(LiveMarketError::FutureObservation)?;
        let age = u64::try_from(age).map_err(|_| LiveMarketError::FutureObservation)?;
        if age > self.freshness_window_secs {
            return Err(LiveMarketError::Stale);
        }
        Ok(())
    }
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum LiveMarketError {
    #[error("{origin} market JSON is invalid: {message}")]
    Json {
        origin: &'static str,
        message: String,
    },
    #[error("requested Gamma market is missing or duplicated")]
    MarketCardinality,
    #[error("market is inactive")]
    Inactive,
    #[error("market is closed")]
    Closed,
    #[error("market is not accepting orders")]
    NotAcceptingOrders,
    #[error("market does not enable its order book")]
    OrderBookDisabled,
    #[error("condition/outcome/token mapping is missing or malformed")]
    MissingMapping,
    #[error("Gamma and CLOB market evidence disagree")]
    SourceDisagreement,
    #[error("tick size or minimum order size is missing or invalid")]
    MissingMarketRules,
    #[error("market has a nonzero matching delay")]
    NonzeroDelay,
    #[error("market matching delay is missing")]
    MissingDelay,
    #[error("market protocol version is absent, invalid, or inconsistent")]
    ProtocolVersion,
    #[error("Protocol V2 requires a non-negative-risk binary condition and ordered positions")]
    UnsupportedPositions,
    #[error("market observation is from the future")]
    FutureObservation,
    #[error("market observation is stale")]
    Stale,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct GammaMarket {
    condition_id: String,
    active: Option<bool>,
    closed: Option<bool>,
    accepting_orders: Option<bool>,
    enable_order_book: Option<bool>,
    neg_risk: Option<bool>,
    outcomes: Option<Value>,
    clob_token_ids: Option<Value>,
    order_price_min_tick_size: Option<Value>,
    order_min_size: Option<Value>,
    seconds_delay: Option<u64>,
}

pub fn validate_live_market(
    gamma_raw: &[u8],
    clob_raw: &[u8],
    expected_condition: &PolymarketConditionId,
    observed_at_unix: i64,
    freshness_window_secs: u64,
) -> Result<LiveMarketEvidence, LiveMarketError> {
    validate_market(
        gamma_raw,
        clob_raw,
        expected_condition,
        observed_at_unix,
        freshness_window_secs,
        true,
        false,
    )
}

/// Ordinary live selects the trading IDs from the retained Gamma market version.
pub fn validate_live_protocol_market(
    gamma_raw: &[u8],
    clob_raw: &[u8],
    expected_condition: &PolymarketConditionId,
    observed_at_unix: i64,
    freshness_window_secs: u64,
) -> Result<LiveMarketEvidence, LiveMarketError> {
    validate_market(
        gamma_raw,
        clob_raw,
        expected_condition,
        observed_at_unix,
        freshness_window_secs,
        true,
        true,
    )
}

/// Corroborate a route when the CLOB response supplies its optional protocol version.
pub fn corroborate_clob_version(
    raw: &[u8],
    compact: bool,
    route: PolymarketBuyRoute,
) -> Result<(), LiveMarketError> {
    #[derive(Deserialize)]
    struct VersionFields {
        #[serde(default, deserialize_with = "present_value")]
        version: Option<Value>,
        #[serde(default, deserialize_with = "present_value")]
        v: Option<Value>,
    }

    fn present_value<'de, D: serde::Deserializer<'de>>(
        deserializer: D,
    ) -> Result<Option<Value>, D::Error> {
        Value::deserialize(deserializer).map(Some)
    }

    let fields: VersionFields =
        serde_json::from_slice(raw).map_err(|_| LiveMarketError::ProtocolVersion)?;
    if (if compact { fields.v } else { fields.version })
        .is_some_and(|value| value.as_str() != Some(route.gamma_version()))
    {
        return Err(LiveMarketError::ProtocolVersion);
    }
    Ok(())
}

/// Recover the admitted route and ordered IDs from the exact Gamma body.
pub fn live_gamma_route(
    raw: &[u8],
    condition: &PolymarketConditionId,
) -> Result<(PolymarketBuyRoute, [PolymarketTokenId; 2]), LiveMarketError> {
    #[derive(Deserialize)]
    #[serde(rename_all = "camelCase")]
    struct RoutingFields {
        condition_id: String,
        version: Option<Value>,
        neg_risk: Option<bool>,
        clob_token_ids: Option<Value>,
        position_ids: Option<Value>,
    }

    let rows: Vec<RoutingFields> =
        serde_json::from_slice(raw).map_err(|error| LiveMarketError::Json {
            origin: "Gamma",
            message: error.to_string(),
        })?;
    let mut matching = rows
        .into_iter()
        .filter(|row| row.condition_id == condition.0);
    let gamma = matching.next().ok_or(LiveMarketError::MarketCardinality)?;
    if matching.next().is_some() {
        return Err(LiveMarketError::MarketCardinality);
    }
    let (route, ids) = match gamma.version.as_ref().and_then(Value::as_str) {
        Some("v1") => (
            PolymarketBuyRoute::ctf(gamma.neg_risk.ok_or(LiveMarketError::MissingMapping)?),
            gamma.clob_token_ids.as_ref(),
        ),
        Some("v2") if gamma.neg_risk == Some(false) => (
            PolymarketBuyRoute::ExchangeV3,
            gamma.position_ids.as_ref().filter(|ids| ids.is_array()),
        ),
        Some("v2") => return Err(LiveMarketError::UnsupportedPositions),
        _ => return Err(LiveMarketError::ProtocolVersion),
    };
    let ids: [String; 2] = string_array(ids)?
        .try_into()
        .map_err(|_| LiveMarketError::MissingMapping)?;
    let numbers = [
        unsigned_id(&ids[0]).ok_or(LiveMarketError::MissingMapping)?,
        unsigned_id(&ids[1]).ok_or(LiveMarketError::MissingMapping)?,
    ];
    if numbers[0] == numbers[1] {
        return Err(LiveMarketError::MissingMapping);
    }
    if route == PolymarketBuyRoute::ExchangeV3 && !ordered_binary_positions(condition, numbers) {
        return Err(LiveMarketError::UnsupportedPositions);
    }
    Ok((route, ids.map(PolymarketTokenId)))
}

fn unsigned_id(id: &str) -> Option<U256> {
    if id.is_empty() || !id.bytes().all(|byte| byte.is_ascii_digit()) {
        return None;
    }
    U256::from_str_radix(id, 10).ok()
}

fn ordered_binary_positions(condition: &PolymarketConditionId, ids: [U256; 2]) -> bool {
    let Ok(condition) = condition.0.parse::<B256>() else {
        return false;
    };
    let mut position = condition.0;
    // Module (1), binary arity, condition index, and bytes31 right-padding.
    if position[0] != 1 || position[17..19] != [0; 2] || position[29..] != [0; 3] {
        return false;
    }
    if ids[0] != U256::from_be_bytes(position) {
        return false;
    }
    position[31] = 1;
    ids[1] == U256::from_be_bytes(position)
}

/// Paper uses the same market evidence and rules while allowing delayed matching.
pub fn validate_paper_market(
    gamma_raw: &[u8],
    clob_raw: &[u8],
    expected_condition: &PolymarketConditionId,
    observed_at_unix: i64,
    freshness_window_secs: u64,
) -> Result<LiveMarketEvidence, LiveMarketError> {
    validate_market(
        gamma_raw,
        clob_raw,
        expected_condition,
        observed_at_unix,
        freshness_window_secs,
        false,
        false,
    )
}

/// The admitted tick of two reported minimum ticks (#881). Equal positive ticks keep `first`
/// unchanged. Polymarket refines a trading market's tick from `0.01` to `0.001`, and its sources
/// publish the change at different times, so that pair admits its `0.01` input. Zero or any other
/// pair is a disagreement.
pub fn reconcile_tick(first: Price, second: Price) -> Option<Price> {
    if first == Price::ZERO || second == Price::ZERO {
        return None;
    }
    if first == second {
        return Some(first);
    }
    let (coarse, fine) = (Decimal::new(1, 2), Decimal::new(1, 3));
    if first.0 == coarse && second.0 == fine {
        Some(first)
    } else if first.0 == fine && second.0 == coarse {
        Some(second)
    } else {
        None
    }
}

fn validate_market(
    gamma_raw: &[u8],
    clob_raw: &[u8],
    expected_condition: &PolymarketConditionId,
    observed_at_unix: i64,
    freshness_window_secs: u64,
    require_immediate_matching: bool,
    select_protocol: bool,
) -> Result<LiveMarketEvidence, LiveMarketError> {
    let gamma_markets: Vec<GammaMarket> =
        serde_json::from_slice(gamma_raw).map_err(|error| LiveMarketError::Json {
            origin: "Gamma",
            message: error.to_string(),
        })?;
    let mut matching = gamma_markets
        .into_iter()
        .filter(|market| market.condition_id == expected_condition.0);
    let gamma = matching.next().ok_or(LiveMarketError::MarketCardinality)?;
    if matching.next().is_some() {
        return Err(LiveMarketError::MarketCardinality);
    }
    let clob = parse_clob_market(clob_raw).map_err(|error| LiveMarketError::Json {
        origin: "CLOB",
        message: error.to_string(),
    })?;

    validate_state(&gamma, &clob, require_immediate_matching)?;
    if clob.condition_id.as_deref() != Some(expected_condition.0.as_str()) {
        return Err(LiveMarketError::SourceDisagreement);
    }

    let gamma_outcomes = string_array(gamma.outcomes.as_ref())?;
    let (buy_route, gamma_tokens) = if select_protocol {
        let (route, tokens) = live_gamma_route(gamma_raw, expected_condition)?;
        if route == PolymarketBuyRoute::ExchangeV3 && clob.neg_risk != Some(false) {
            return Err(LiveMarketError::UnsupportedPositions);
        }
        corroborate_clob_version(clob_raw, false, route)?;
        (Some(route), Vec::from(tokens.map(|token| token.0)))
    } else {
        (None, string_array(gamma.clob_token_ids.as_ref())?)
    };
    let clob_tokens = &clob.tokens;
    if gamma_outcomes.len() != 2
        || gamma_tokens.len() != 2
        || clob_tokens.len() != 2
        || gamma_outcomes
            .iter()
            .any(|outcome| outcome.trim().is_empty())
        || gamma_tokens.iter().any(|token| token.trim().is_empty())
        || clob_tokens.iter().any(|token| {
            token
                .outcome
                .as_deref()
                .is_none_or(|outcome| outcome.trim().is_empty())
                || token
                    .token_id
                    .as_deref()
                    .is_none_or(|token_id| token_id.trim().is_empty())
        })
        || gamma_outcomes[0] == gamma_outcomes[1]
        || gamma_tokens[0] == gamma_tokens[1]
        || clob_tokens[0].token_id == clob_tokens[1].token_id
    {
        return Err(LiveMarketError::MissingMapping);
    }
    if gamma_outcomes
        .iter()
        .zip(clob_tokens)
        .any(|(outcome, token)| token.outcome.as_ref() != Some(outcome))
        || gamma_tokens
            .iter()
            .zip(clob_tokens)
            .any(|(token_id, token)| token.token_id.as_ref() != Some(token_id))
    {
        return Err(LiveMarketError::SourceDisagreement);
    }

    let gamma_neg_risk = gamma.neg_risk.ok_or(LiveMarketError::MissingMapping)?;
    let clob_neg_risk = clob.neg_risk.ok_or(LiveMarketError::MissingMapping)?;
    if gamma_neg_risk != clob_neg_risk {
        return Err(LiveMarketError::SourceDisagreement);
    }

    let gamma_tick = price(gamma.order_price_min_tick_size.as_ref())?;
    let clob_tick = price(clob.minimum_tick_size.as_ref())?;
    let gamma_minimum = shares(gamma.order_min_size.as_ref())?;
    let clob_minimum = shares(clob.minimum_order_size.as_ref())?;
    let minimum_tick_size =
        reconcile_tick(gamma_tick, clob_tick).ok_or(LiveMarketError::SourceDisagreement)?;
    if gamma_minimum == ShareAmount::ZERO || gamma_minimum != clob_minimum {
        return Err(LiveMarketError::SourceDisagreement);
    }

    let ordered_outcome_token_ids: [PolymarketTokenId; 2] = gamma_tokens
        .into_iter()
        .map(PolymarketTokenId)
        .collect::<Vec<_>>()
        .try_into()
        .map_err(|_| LiveMarketError::MissingMapping)?;
    let scheduled_end_unix = clob.end_date_iso.as_deref().and_then(parse_clob_end_date);
    let (series_recurrence, series_slug) = first_series(gamma_raw, expected_condition);
    Ok(LiveMarketEvidence {
        condition_id: expected_condition.clone(),
        ordered_outcome_token_ids,
        neg_risk: gamma_neg_risk,
        buy_route,
        live_ordered_outcomes: buy_route.and_then(|_| gamma_outcomes.try_into().ok()),
        neg_risk_market_id: clob.neg_risk_market_id,
        series_recurrence,
        series_slug,
        minimum_tick_size,
        minimum_order_size: gamma_minimum,
        scheduled_end_unix,
        observed_at_unix,
        schema_version: LIVE_MARKET_SCHEMA_VERSION,
        parser_version: LIVE_MARKET_PARSER_VERSION,
        freshness_window_secs,
    })
}

/// The Gamma series recurrence copied by gate F (#782) and scored by the ranker (#784).
pub const FIFTEEN_MINUTE_RECURRENCE: &str = "15m";

/// Slug prefix of Polymarket's test series ("PolyV2 Soak …", "PolyV2 … Canary"), which gate F never
/// copies (#869).
pub const POLYMARKET_TEST_SERIES_SLUG_PREFIX: &str = "polyv2";

/// A Gamma event's recurrence: its first series' `recurrence` string, `None` for any other shape.
pub fn event_series_recurrence(event: &Value) -> Option<&str> {
    event
        .get("series")?
        .as_array()?
        .first()?
        .get("recurrence")?
        .as_str()
}

/// Best-effort second read of the market's first event's first series, as `(recurrence, slug)`:
/// replay re-runs the validators on every recorded reply, so any surprise here yields `None` (no
/// copy) and never a new admission or replay failure. A blank slug identifies nothing.
fn first_series(
    gamma_raw: &[u8],
    condition: &PolymarketConditionId,
) -> (Option<String>, Option<String>) {
    let Ok(rows) = serde_json::from_slice::<Vec<Value>>(gamma_raw) else {
        return (None, None);
    };
    let Some(event) = rows
        .iter()
        .find(|row| row.get("conditionId").and_then(Value::as_str) == Some(condition.0.as_str()))
        .and_then(|row| row.get("events")?.as_array()?.first())
    else {
        return (None, None);
    };
    let slug = event
        .get("series")
        .and_then(Value::as_array)
        .and_then(|series| series.first()?.get("slug")?.as_str())
        .filter(|slug| !slug.trim().is_empty())
        .map(str::to_owned);
    (event_series_recurrence(event).map(str::to_owned), slug)
}

fn validate_state(
    gamma: &GammaMarket,
    clob: &ClobMarket,
    require_immediate_matching: bool,
) -> Result<(), LiveMarketError> {
    if gamma.active != Some(true) || clob.active != Some(true) {
        return Err(LiveMarketError::Inactive);
    }
    if gamma.closed != Some(false) || clob.closed != Some(false) {
        return Err(LiveMarketError::Closed);
    }
    if gamma.accepting_orders != Some(true) || clob.accepting_orders != Some(true) {
        return Err(LiveMarketError::NotAcceptingOrders);
    }
    if gamma.enable_order_book != Some(true) || clob.enable_order_book != Some(true) {
        return Err(LiveMarketError::OrderBookDisabled);
    }
    if !require_immediate_matching {
        return Ok(());
    }
    // The long CLOB market is the delay authority. Gamma's `secondsDelay` is nullable and usually
    // absent (Gamma OpenAPI; docs/15-SOURCES.md 2026-09-15), so it may only corroborate: a
    // positive delay on either side, or no CLOB delay at all, fails closed.
    match (gamma.seconds_delay, clob.seconds_delay) {
        (None | Some(0), Some(0)) => Ok(()),
        (_, None) => Err(LiveMarketError::MissingDelay),
        _ => Err(LiveMarketError::NonzeroDelay),
    }
}

fn string_array(value: Option<&Value>) -> Result<Vec<String>, LiveMarketError> {
    let value = value.ok_or(LiveMarketError::MissingMapping)?;
    match value {
        Value::String(encoded) => {
            serde_json::from_str(encoded).map_err(|_| LiveMarketError::MissingMapping)
        }
        Value::Array(items) => items
            .iter()
            .map(|item| {
                item.as_str()
                    .map(str::to_owned)
                    .ok_or(LiveMarketError::MissingMapping)
            })
            .collect(),
        _ => Err(LiveMarketError::MissingMapping),
    }
}

fn decimal(value: Option<&Value>) -> Result<Decimal, LiveMarketError> {
    let value = value.ok_or(LiveMarketError::MissingMarketRules)?;
    let encoded = match value {
        Value::String(encoded) => encoded.clone(),
        Value::Number(number) => number.to_string(),
        _ => return Err(LiveMarketError::MissingMarketRules),
    };
    encoded
        .parse::<Decimal>()
        .map_err(|_| LiveMarketError::MissingMarketRules)
}

fn price(value: Option<&Value>) -> Result<Price, LiveMarketError> {
    Price::new(decimal(value)?).map_err(|_| LiveMarketError::MissingMarketRules)
}

fn shares(value: Option<&Value>) -> Result<ShareAmount, LiveMarketError> {
    ShareAmount::from_decimal_exact(decimal(value)?)
        .map_err(|_| LiveMarketError::MissingMarketRules)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use serde_json::json;

    use super::*;

    fn condition() -> PolymarketConditionId {
        PolymarketConditionId("0xc".to_owned())
    }

    fn gamma(neg_risk: bool) -> Value {
        json!([{
            "conditionId": "0xc",
            "active": true,
            "closed": false,
            "acceptingOrders": true,
            "enableOrderBook": true,
            "negRisk": neg_risk,
            "outcomes": "[\"Yes\",\"No\"]",
            "clobTokenIds": "[\"11\",\"22\"]",
            "orderPriceMinTickSize": "0.01",
            "orderMinSize": "5",
            "secondsDelay": 0,
            "feesEnabled": false,
            "feeSchedule": null,
            "makerBaseFee": 0,
            "takerBaseFee": 0
        }])
    }

    fn clob(neg_risk: bool) -> Value {
        json!({
            "condition_id": "0xc",
            "end_date_iso": "2026-08-11T12:00:00Z",
            "active": true,
            "closed": false,
            "accepting_orders": true,
            "enable_order_book": true,
            "minimum_order_size": "5",
            "minimum_tick_size": "0.01",
            "neg_risk": neg_risk,
            "seconds_delay": 0,
            "tokens": [
                {"token_id": "11", "outcome": "Yes"},
                {"token_id": "22", "outcome": "No"}
            ],
            "maker_base_fee": 0,
            "taker_base_fee": 0
        })
    }

    fn validate(gamma: &Value, clob: &Value) -> Result<LiveMarketEvidence, LiveMarketError> {
        validate_live_market(
            &serde_json::to_vec(gamma).unwrap(),
            &serde_json::to_vec(clob).unwrap(),
            &condition(),
            1_000,
            30,
        )
    }

    #[test]
    fn negrisk_market_is_admitted_and_carried() {
        let evidence = validate(&gamma(true), &clob(true)).unwrap();
        assert!(evidence.neg_risk);
        assert_eq!(evidence.neg_risk_market_id, None);
        assert_eq!(evidence.ordered_outcome_token_ids[0].0, "11");
        assert_eq!(evidence.ordered_outcome_token_ids[1].0, "22");
        assert_eq!(evidence.scheduled_end_unix, Some(1_786_449_600));
        let mut row = clob(true);
        row["neg_risk_market_id"] = json!("0xgroup");
        let evidence = validate(&gamma(true), &row).unwrap();
        assert_eq!(evidence.neg_risk_market_id.as_deref(), Some("0xgroup"));
    }

    #[test]
    fn series_recurrence_is_carried_and_never_refuses() {
        let evidence = validate(&gamma(false), &clob(false)).unwrap();
        assert_eq!(evidence.series_recurrence, None);
        assert_eq!(evidence.series_slug, None);
        let deep = format!("{}{}", "[".repeat(200), "]".repeat(200));
        let clob = serde_json::to_vec(&clob(false)).unwrap();
        let soak = Some("polyv2-soak-xrp-up-or-down-15m");
        for (events, recurrence, slug) in [
            (r#"[{"series":[{"recurrence":"15m"}]}]"#, Some("15m"), None),
            (r#"[{"series":[{"recurrence":"5m"}]}]"#, Some("5m"), None),
            (
                r#"[{"series":[{"recurrence":"15m","slug":"polyv2-soak-xrp-up-or-down-15m"}]}]"#,
                Some("15m"),
                soak,
            ),
            (
                r#"[{"series":[{"recurrence":"15m","slug":null}]}]"#,
                Some("15m"),
                None,
            ),
            (
                r#"[{"series":[{"recurrence":"15m","slug":15}]}]"#,
                Some("15m"),
                None,
            ),
            (
                r#"[{"series":[{"recurrence":"15m","slug":""}]}]"#,
                Some("15m"),
                None,
            ),
            (
                r#"[{"series":[{"recurrence":"15m","slug":"  "}]}]"#,
                Some("15m"),
                None,
            ),
            ("null", None, None),
            (r#"{"series":[]}"#, None, None),
            (r#"{"0":{"series":[{"recurrence":"15m"}]}}"#, None, None),
            (r#"[{"series":{"0":{"recurrence":"15m"}}}]"#, None, None),
            (r#"[{"series":null}]"#, None, None),
            (r#"[{"series":[{"recurrence":15}]}]"#, None, None),
            (
                r#"[{"series":[{"recurrence":"15m","slug":"btc-up-or-down-15m","volume":1e400}]}]"#,
                None,
                None,
            ),
            (deep.as_str(), None, None),
        ] {
            let mut gamma = gamma(false);
            gamma[0]["events"] = json!("EVENTS");
            let gamma = serde_json::to_string(&gamma)
                .unwrap()
                .replace("\"EVENTS\"", events);
            for validator in [validate_live_market, validate_paper_market] {
                let evidence = validator(gamma.as_bytes(), &clob, &condition(), 1_000, 30).unwrap();
                assert_eq!(
                    evidence.series_recurrence.as_deref(),
                    recurrence,
                    "{events}"
                );
                assert_eq!(evidence.series_slug.as_deref(), slug, "{events}");
            }
        }
    }

    #[test]
    fn long_row_fee_flags_are_audit_only_and_do_not_classify() {
        let mut gamma = gamma(false);
        gamma[0]["feesEnabled"] = json!(true);
        gamma[0]["feeSchedule"] = json!({"rate": 25, "takerOnly": true});
        gamma[0]["makerBaseFee"] = json!(7);
        gamma[0]["takerBaseFee"] = json!(9);
        let mut clob = clob(false);
        clob["maker_base_fee"] = json!("7");
        clob["taker_base_fee"] = json!("9");

        let evidence = validate(&gamma, &clob).unwrap();
        assert_eq!(evidence.condition_id, condition());
    }

    #[test]
    fn inactive_market_fails_closed() {
        let mut gamma = gamma(false);
        gamma[0]["active"] = json!(false);
        assert_eq!(
            validate(&gamma, &clob(false)),
            Err(LiveMarketError::Inactive)
        );
    }

    #[test]
    fn closed_market_fails_closed() {
        let mut clob = clob(false);
        clob["closed"] = json!(true);
        assert_eq!(validate(&gamma(false), &clob), Err(LiveMarketError::Closed));
    }

    #[test]
    fn non_accepting_market_fails_closed() {
        let mut gamma = gamma(false);
        gamma[0]["acceptingOrders"] = json!(false);
        assert_eq!(
            validate(&gamma, &clob(false)),
            Err(LiveMarketError::NotAcceptingOrders)
        );
    }

    #[test]
    fn missing_mapping_fails_closed() {
        let mut gamma = gamma(false);
        gamma[0].as_object_mut().unwrap().remove("clobTokenIds");
        assert_eq!(
            validate(&gamma, &clob(false)),
            Err(LiveMarketError::MissingMapping)
        );
    }

    #[test]
    fn nonzero_delay_fails_closed() {
        let mut clob = clob(false);
        clob["seconds_delay"] = json!(1);
        assert_eq!(
            validate(&gamma(false), &clob),
            Err(LiveMarketError::NonzeroDelay)
        );
    }

    #[test]
    fn clob_delay_is_the_authority_and_gamma_delay_is_optional() {
        for (gamma_delay, clob_delay, expected) in [
            (None, Some(0), Ok(())),
            (None, Some(1), Err(LiveMarketError::NonzeroDelay)),
            (Some(0), None, Err(LiveMarketError::MissingDelay)),
            (Some(1), Some(0), Err(LiveMarketError::NonzeroDelay)),
        ] {
            let mut gamma = gamma(false);
            let mut clob = clob(false);
            if let Some(delay) = gamma_delay {
                gamma[0]["secondsDelay"] = json!(delay);
            } else {
                gamma[0].as_object_mut().unwrap().remove("secondsDelay");
            }
            if let Some(delay) = clob_delay {
                clob["seconds_delay"] = json!(delay);
            } else {
                clob.as_object_mut().unwrap().remove("seconds_delay");
            }
            assert_eq!(
                validate(&gamma, &clob).map(|_| ()),
                expected,
                "gamma {gamma_delay:?} clob {clob_delay:?}"
            );
        }
    }

    #[test]
    fn paper_delay_policy_only_skips_delay_refusal() {
        for (gamma_delay, clob_delay, live_error) in [
            (Some(0), Some(1), LiveMarketError::NonzeroDelay),
            (None, None, LiveMarketError::MissingDelay),
            (Some(1), Some(0), LiveMarketError::NonzeroDelay),
        ] {
            let mut gamma = gamma(false);
            let mut clob = clob(false);
            match gamma_delay {
                Some(delay) => gamma[0]["secondsDelay"] = json!(delay),
                None => {
                    gamma[0].as_object_mut().unwrap().remove("secondsDelay");
                }
            }
            match clob_delay {
                Some(delay) => clob["seconds_delay"] = json!(delay),
                None => {
                    clob.as_object_mut().unwrap().remove("seconds_delay");
                }
            }
            let gamma_raw = serde_json::to_vec(&gamma).unwrap();
            let clob_raw = serde_json::to_vec(&clob).unwrap();
            assert_eq!(validate(&gamma, &clob), Err(live_error));
            assert!(validate_paper_market(&gamma_raw, &clob_raw, &condition(), 1_000, 30).is_ok());
            let mut inactive = gamma.clone();
            inactive[0]["active"] = json!(false);
            assert_eq!(
                validate_paper_market(
                    &serde_json::to_vec(&inactive).unwrap(),
                    &clob_raw,
                    &condition(),
                    1_000,
                    30
                ),
                Err(LiveMarketError::Inactive)
            );
            let mut closed = clob.clone();
            closed["closed"] = json!(true);
            assert_eq!(
                validate_paper_market(
                    &gamma_raw,
                    &serde_json::to_vec(&closed).unwrap(),
                    &condition(),
                    1_000,
                    30
                ),
                Err(LiveMarketError::Closed)
            );
            clob["minimum_tick_size"] = json!("0.02");
            assert_eq!(
                validate_paper_market(
                    &gamma_raw,
                    &serde_json::to_vec(&clob).unwrap(),
                    &condition(),
                    1_000,
                    30
                ),
                Err(LiveMarketError::SourceDisagreement)
            );
        }
    }

    #[test]
    fn source_disagreement_fails_closed() {
        assert_eq!(
            validate(&gamma(false), &clob(true)),
            Err(LiveMarketError::SourceDisagreement)
        );
    }

    fn tick(text: &str) -> Price {
        Price::new(text.parse().unwrap()).unwrap()
    }

    #[test]
    fn reconcile_tick_admits_only_the_observed_refinement() {
        assert_eq!(
            reconcile_tick(tick("0.01"), tick("0.001")),
            Some(tick("0.01"))
        );
        assert_eq!(
            reconcile_tick(tick("0.001"), tick("0.01")),
            Some(tick("0.01"))
        );
        assert_eq!(
            reconcile_tick(tick("0.001"), tick("0.001")),
            Some(tick("0.001"))
        );
        let kept = reconcile_tick(tick("0.010"), tick("0.01")).unwrap();
        assert_eq!(kept.0.to_string(), "0.010");
        for (first, second) in [
            ("0.1", "0.01"),
            ("0.001", "0.0001"),
            ("0.01", "0.005"),
            ("0.01", "0.02"),
            ("0", "0"),
            ("0", "0.01"),
        ] {
            assert_eq!(
                reconcile_tick(tick(first), tick(second)),
                None,
                "{first} vs {second}"
            );
        }
    }

    #[test]
    fn refined_gamma_and_long_ticks_admit_the_coarser_tick_for_paper_and_live() {
        for (gamma_tick, clob_tick) in [("0.001", "0.01"), ("0.01", "0.001")] {
            let mut gamma = gamma(false);
            gamma[0]["orderPriceMinTickSize"] = json!(gamma_tick);
            let mut clob = clob(false);
            clob["minimum_tick_size"] = json!(clob_tick);
            assert_eq!(
                validate(&gamma, &clob).unwrap().minimum_tick_size,
                tick("0.01")
            );
            let paper = validate_paper_market(
                &serde_json::to_vec(&gamma).unwrap(),
                &serde_json::to_vec(&clob).unwrap(),
                &condition(),
                1_000,
                30,
            )
            .unwrap();
            assert_eq!(paper.minimum_tick_size, tick("0.01"));
            let mut minimum = clob.clone();
            minimum["minimum_order_size"] = json!("10");
            assert_eq!(
                validate(&gamma, &minimum),
                Err(LiveMarketError::SourceDisagreement)
            );
        }
    }

    #[test]
    fn freshness_rejects_stale_and_future_evidence() {
        let evidence = validate(&gamma(false), &clob(false)).unwrap();
        assert_eq!(evidence.validate_fresh(1_030), Ok(()));
        assert_eq!(evidence.validate_fresh(1_031), Err(LiveMarketError::Stale));
        assert_eq!(
            evidence.validate_fresh(999),
            Err(LiveMarketError::FutureObservation)
        );
    }
}
