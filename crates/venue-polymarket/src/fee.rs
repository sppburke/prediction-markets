//! Exact compact-market fee economics (#545).

use pe_core_types::{CollateralAmount, Price, ShareAmount};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;

use std::collections::BTreeMap;

/// Compact `/clob-markets/{condition}` fee shape accepted for economics (#545): zero-fee or
/// taker-only exponent-one.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "kind", deny_unknown_fields)]
pub enum CompactFeeSchedule {
    Zero,
    Taker { rate: Decimal },
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum FeeScheduleError {
    #[error("maker fee is nonzero or ambiguous")]
    MakerFee,
    #[error("fee exponent is not one")]
    Exponent,
    #[error("fee rate is not exactly representable")]
    Unrepresentable,
    #[error("compact base fees are unknown or nonzero without a schedule")]
    UnknownBase,
    #[error("compact fee field is malformed")]
    Malformed,
}

/// Parse the compact wire's fee schedule: the `fd` fee curve when present, otherwise the
/// `mbf` / `tbf` base-fee lexemes.
///
/// This deliberately reads the raw JSON lexemes before the shared SDK DTO is deserialized by the
/// market parser. Financial decimals therefore never traverse `f64`, and absent fields remain
/// distinguishable from explicit `null`.
pub fn parse_compact_fee_schedule(bytes: &[u8]) -> Result<CompactFeeSchedule, FeeScheduleError> {
    let fields: BTreeMap<String, Box<RawValue>> =
        serde_json::from_slice(bytes).map_err(|_| FeeScheduleError::Malformed)?;
    let Some(details) = fields.get("fd") else {
        // Without a fee curve the base fees are the only fee evidence: absent or explicitly zero
        // on both sides proves a zero-fee market; anything else is unknown and fails closed.
        let maker_base = optional_base_fee(&fields, "mbf")?;
        if maker_base.is_some_and(|value| value != Decimal::ZERO) {
            return Err(FeeScheduleError::MakerFee);
        }
        let taker_base = optional_base_fee(&fields, "tbf")?;
        return if taker_base.is_none_or(|value| value == Decimal::ZERO) {
            Ok(CompactFeeSchedule::Zero)
        } else {
            Err(FeeScheduleError::UnknownBase)
        };
    };
    // `fd` is the venue's fee curve and the sole fee authority (docs/15-SOURCES.md 2026-09-15).
    // Fee-bearing markets report the legacy base fees as 1000 bps on both sides regardless of the
    // curve, so `mbf` / `tbf` carry no schedule information once `fd` is present.
    if details.get().trim() == "null" {
        return Err(FeeScheduleError::Malformed);
    }

    let detail_fields: BTreeMap<String, Box<RawValue>> =
        serde_json::from_str(details.get()).map_err(|_| FeeScheduleError::Malformed)?;
    if detail_fields.len() != 3
        || !detail_fields.contains_key("r")
        || !detail_fields.contains_key("e")
        || !detail_fields.contains_key("to")
    {
        return Err(FeeScheduleError::Malformed);
    }
    let rate = parse_decimal_lexeme(detail_fields.get("r").ok_or(FeeScheduleError::Malformed)?)?;
    let exponent: i64 = serde_json::from_str(
        detail_fields
            .get("e")
            .ok_or(FeeScheduleError::Malformed)?
            .get(),
    )
    .map_err(|_| FeeScheduleError::Malformed)?;
    let taker_only: bool = serde_json::from_str(
        detail_fields
            .get("to")
            .ok_or(FeeScheduleError::Malformed)?
            .get(),
    )
    .map_err(|_| FeeScheduleError::Malformed)?;
    if !taker_only {
        return Err(FeeScheduleError::MakerFee);
    }
    if exponent != 1 {
        return Err(FeeScheduleError::Exponent);
    }
    if rate < Decimal::ZERO || rate >= Decimal::ONE {
        return Err(FeeScheduleError::Unrepresentable);
    }
    Ok(CompactFeeSchedule::Taker { rate })
}

fn optional_base_fee(
    fields: &BTreeMap<String, Box<RawValue>>,
    key: &str,
) -> Result<Option<Decimal>, FeeScheduleError> {
    fields
        .get(key)
        .map(|raw| {
            if raw.get().trim() == "null" {
                Err(FeeScheduleError::UnknownBase)
            } else {
                parse_decimal_lexeme(raw).map_err(|_| FeeScheduleError::UnknownBase)
            }
        })
        .transpose()
}

pub(crate) fn parse_decimal_lexeme(raw: &RawValue) -> Result<Decimal, FeeScheduleError> {
    let lexeme = raw.get().trim();
    let owned;
    let unquoted = if lexeme.starts_with('"') {
        owned = serde_json::from_str::<String>(lexeme).map_err(|_| FeeScheduleError::Malformed)?;
        owned.as_str()
    } else {
        lexeme
    };
    Decimal::from_str_exact(unquoted)
        .or_else(|_| Decimal::from_scientific(unquoted))
        .map_err(|_| FeeScheduleError::Unrepresentable)
}

#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum FeeError {
    #[error("exact fee arithmetic failed")]
    Arithmetic,
    #[error("price band is empty or inverted")]
    Band,
}

/// Platform taker fee: `truncate_5(shares × rate × p × (1 − p))`.
pub fn taker_fee(
    schedule: CompactFeeSchedule,
    shares: ShareAmount,
    price: Price,
) -> Result<CollateralAmount, FeeError> {
    let Some(rate) = validated_rate(schedule)? else {
        return Ok(CollateralAmount::ZERO);
    };
    let fee = shares
        .to_decimal()
        .checked_mul(rate)
        .and_then(|value| value.checked_mul(price.0))
        .and_then(|value| value.checked_mul(Decimal::ONE.checked_sub(price.0)?))
        .ok_or(FeeError::Arithmetic)?
        .round_dp_with_strategy(5, RoundingStrategy::ToZero);
    CollateralAmount::from_decimal_exact(fee).map_err(|_| FeeError::Arithmetic)
}

/// Exact price encoded by a collateral-path BUY's signed maker and taker amounts.
///
/// A market BUY's walked limit is the lowest acceptable execution bound. The signed order price
/// can be slightly higher because the venue floors the taker quantity while retaining the exact
/// maker principal.
pub fn signed_price(
    maker_collateral: CollateralAmount,
    taker_shares: ShareAmount,
) -> Result<Price, FeeError> {
    if maker_collateral == CollateralAmount::ZERO || taker_shares == ShareAmount::ZERO {
        return Err(FeeError::Arithmetic);
    }
    let ratio = maker_collateral
        .to_decimal()
        .checked_div(taker_shares.to_decimal())
        .ok_or(FeeError::Arithmetic)?;
    Price::new(ratio).map_err(|_| FeeError::Arithmetic)
}

/// Greatest fee reachable for a principal-implied quantity over the inclusive walked-ask band.
///
/// The supported exponent-one curve reaches its maximum at one half, so only the interval
/// endpoints and `0.5` can be the maximizer. The result is rounded upward to the venue's
/// five-decimal fee quantum. Quantity is derived from the signed principal and worst walked ask
/// here; callers cannot supply an independent, inconsistent quantity. The actual signed ratio can
/// only move upward after share flooring, so this remains conservative without accepting shares as
/// a fifth input.
pub fn fee_reserve(
    schedule: CompactFeeSchedule,
    principal: CollateralAmount,
    best_ask: Price,
    limit_price: Price,
) -> Result<CollateralAmount, FeeError> {
    validate_band(best_ask, limit_price)?;
    let Some(rate) = validated_rate(schedule)? else {
        return Ok(CollateralAmount::ZERO);
    };
    if principal == CollateralAmount::ZERO {
        return Ok(CollateralAmount::ZERO);
    }
    let minimum_shares = principal_implied_shares(principal, limit_price)?;
    let curve_price = maximum_curve_price(best_ask, limit_price);
    let curve = curve_price
        .checked_mul(
            Decimal::ONE
                .checked_sub(curve_price)
                .ok_or(FeeError::Arithmetic)?,
        )
        .ok_or(FeeError::Arithmetic)?;
    let reserve = minimum_shares
        .checked_mul(rate)
        .and_then(|value| value.checked_mul(curve))
        .ok_or(FeeError::Arithmetic)?
        .round_dp_with_strategy(5, RoundingStrategy::ToPositiveInfinity);
    CollateralAmount::from_decimal_exact(reserve).map_err(|_| FeeError::Arithmetic)
}

/// Protocol V2 can execute below the walked ask. For each leg, the fee before truncation
/// is principal times rate times (1 - execution price). A zero floor bounds every leg.
pub fn buy_fee_reserve(
    route: Option<pe_core_types::PolymarketBuyRoute>,
    schedule: CompactFeeSchedule,
    principal: CollateralAmount,
    best_ask: Price,
    limit_price: Price,
) -> Result<CollateralAmount, FeeError> {
    if route == Some(pe_core_types::PolymarketBuyRoute::ExchangeV3) {
        principal_fee_bound(schedule, principal, Price::ZERO)
    } else {
        fee_reserve(schedule, principal, best_ask, limit_price)
    }
}

/// Exact share quantity implied by a collateral principal and worst walked ask.
///
/// The ladder owns tick-aware flooring of this quotient; fee reserve deliberately keeps the exact
/// value so it cannot under-reserve relative to the floored signed quantity.
pub(crate) fn principal_implied_shares(
    principal: CollateralAmount,
    limit_price: Price,
) -> Result<Decimal, FeeError> {
    if limit_price == Price::ZERO {
        return Err(FeeError::Arithmetic);
    }
    principal
        .to_decimal()
        .checked_div(limit_price.0)
        .ok_or(FeeError::Arithmetic)
}

/// Conservative principal whose principal plus fee reserve fits the monetary budget.
pub fn principal_for_budget(
    schedule: CompactFeeSchedule,
    budget: CollateralAmount,
    floor: Price,
    ceiling: Price,
) -> Result<CollateralAmount, FeeError> {
    validate_band(floor, ceiling)?;
    let Some(rate) = validated_rate(schedule)? else {
        return Ok(budget);
    };
    let fee_ratio = rate
        .checked_mul(
            Decimal::ONE
                .checked_sub(floor.0)
                .ok_or(FeeError::Arithmetic)?,
        )
        .ok_or(FeeError::Arithmetic)?;
    let divisor = Decimal::ONE
        .checked_add(fee_ratio)
        .ok_or(FeeError::Arithmetic)?;
    let raw = budget
        .to_decimal()
        .checked_div(divisor)
        .ok_or(FeeError::Arithmetic)?
        .round_dp_with_strategy(6, RoundingStrategy::ToNegativeInfinity);
    let mut principal =
        CollateralAmount::from_decimal_exact(raw).map_err(|_| FeeError::Arithmetic)?;
    let rechecked = all_in_reserve(schedule, principal, floor, ceiling)?;
    if rechecked > budget {
        let excess = rechecked
            .checked_sub(budget)
            .map_err(|_| FeeError::Arithmetic)?;
        principal = if excess >= principal {
            CollateralAmount::ZERO
        } else {
            principal
                .checked_sub(excess)
                .map_err(|_| FeeError::Arithmetic)?
        };
    }
    if all_in_reserve(schedule, principal, floor, ceiling)? > budget {
        return Err(FeeError::Arithmetic);
    }
    Ok(principal)
}

/// Live finality check: the charged fee fits its reserve and lies on the five-decimal quantum.
#[must_use]
pub fn fee_within_reserve(fee: CollateralAmount, reserve: CollateralAmount) -> bool {
    fee <= reserve && fee.atomic().is_multiple_of(10)
}

fn validate_band(floor: Price, ceiling: Price) -> Result<(), FeeError> {
    if floor > ceiling {
        return Err(FeeError::Band);
    }
    Ok(())
}

fn validated_rate(schedule: CompactFeeSchedule) -> Result<Option<Decimal>, FeeError> {
    match schedule {
        CompactFeeSchedule::Zero => Ok(None),
        CompactFeeSchedule::Taker { rate } if rate >= Decimal::ZERO && rate < Decimal::ONE => {
            Ok(Some(rate))
        }
        CompactFeeSchedule::Taker { .. } => Err(FeeError::Arithmetic),
    }
}

fn maximum_curve_price(floor: Price, ceiling: Price) -> Decimal {
    let half = Decimal::new(5, 1);
    if floor.0 <= half && ceiling.0 >= half {
        half
    } else if ceiling.0 < half {
        ceiling.0
    } else {
        floor.0
    }
}

fn all_in_reserve(
    schedule: CompactFeeSchedule,
    principal: CollateralAmount,
    floor: Price,
    _ceiling: Price,
) -> Result<CollateralAmount, FeeError> {
    principal
        .checked_add(principal_fee_bound(schedule, principal, floor)?)
        .map_err(|_| FeeError::Arithmetic)
}

fn principal_fee_bound(
    schedule: CompactFeeSchedule,
    principal: CollateralAmount,
    floor: Price,
) -> Result<CollateralAmount, FeeError> {
    let Some(rate) = validated_rate(schedule)? else {
        return Ok(CollateralAmount::ZERO);
    };
    let reserve = principal
        .to_decimal()
        .checked_mul(rate)
        .and_then(|value| value.checked_mul(Decimal::ONE.checked_sub(floor.0)?))
        .ok_or(FeeError::Arithmetic)?
        .round_dp_with_strategy(5, RoundingStrategy::ToPositiveInfinity);
    CollateralAmount::from_decimal_exact(reserve).map_err(|_| FeeError::Arithmetic)
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use rust_decimal_macros::dec;
    use serde_json::{Value, json};

    use super::*;

    fn compact(fields: Value) -> Vec<u8> {
        let mut base = json!({
            "c": "0x4c27acaae6b9528e6121c226f0c7e253073c0ecdee87eed1bca5b2fe4028e6ee",
            "mts": 0.001
        });
        let base_object = base.as_object_mut().unwrap();
        for (key, value) in fields.as_object().unwrap() {
            base_object.insert(key.clone(), value.clone());
        }
        serde_json::to_vec(&base).unwrap()
    }

    #[test]
    fn classifies_every_accepted_compact_shape() {
        for fields in [
            json!({}),
            json!({"mbf": 0}),
            json!({"tbf": 0}),
            json!({"mbf": 0, "tbf": 0}),
        ] {
            assert_eq!(
                parse_compact_fee_schedule(&compact(fields)).unwrap(),
                CompactFeeSchedule::Zero
            );
        }
        for (fields, expected_rate) in [
            (json!({"fd": {"r": 0, "e": 1, "to": true}}), Decimal::ZERO),
            (
                json!({"fd": {"r": 0.0025, "e": 1, "to": true}}),
                dec!(0.0025),
            ),
            (
                json!({"fd": {"r": 0.0025, "e": 1, "to": true}, "mbf": 0, "tbf": 0}),
                dec!(0.0025),
            ),
            // Live shape recorded 2026-09-15: legacy base fees of 1000 bps beside the curve.
            (
                json!({"fd": {"r": 0.05, "e": 1, "to": true}, "mbf": 1000, "tbf": 1000}),
                dec!(0.05),
            ),
        ] {
            assert_eq!(
                parse_compact_fee_schedule(&compact(fields)).unwrap(),
                CompactFeeSchedule::Taker {
                    rate: expected_rate
                }
            );
        }
        assert_eq!(
            parse_compact_fee_schedule(br#"{"fd":{"r":"0.0000001","e":1,"to":true}}"#,).unwrap(),
            CompactFeeSchedule::Taker {
                rate: dec!(0.0000001)
            }
        );
    }

    #[test]
    fn rejects_every_invalid_compact_fee_class() {
        let cases = [
            (json!({"mbf": null}), FeeScheduleError::UnknownBase),
            (json!({"tbf": null}), FeeScheduleError::UnknownBase),
            (json!({"fd": null}), FeeScheduleError::Malformed),
            (json!({"mbf": 1}), FeeScheduleError::MakerFee),
            (json!({"tbf": 1}), FeeScheduleError::UnknownBase),
            (
                json!({"fd": {"r": 0.0025, "e": 1, "to": false}}),
                FeeScheduleError::MakerFee,
            ),
            (
                json!({"fd": {"r": 0.0025, "e": 2, "to": true}}),
                FeeScheduleError::Exponent,
            ),
            (
                json!({"fd": {"r": 1, "e": 1, "to": true}}),
                FeeScheduleError::Unrepresentable,
            ),
            (
                json!({"fd": {"r": 0.0025, "rate": 0.003, "e": 1, "to": true}}),
                FeeScheduleError::Malformed,
            ),
            (
                json!({"fd": {"r": 0.0025, "rate": 0.0025, "e": 1, "to": true}}),
                FeeScheduleError::Malformed,
            ),
            (
                json!({"fd": {"rate": 0.0025, "exponent": 1, "taker_only": true}}),
                FeeScheduleError::Malformed,
            ),
            (
                json!({"fd": {"r": 0.0025, "e": 1, "takerOnly": true}}),
                FeeScheduleError::Malformed,
            ),
            (
                json!({"fd": {"r": 0.0025, "e": 1, "to": true, "unknown": 1}}),
                FeeScheduleError::Malformed,
            ),
            (
                json!({"fd": {"e": 1, "to": true}}),
                FeeScheduleError::Malformed,
            ),
            (
                json!({"fd": {"r": 0.0025, "to": true}}),
                FeeScheduleError::Malformed,
            ),
            (
                json!({"fd": {"r": 0.0025, "e": 1}}),
                FeeScheduleError::Malformed,
            ),
        ];
        for (fields, expected) in cases {
            assert_eq!(parse_compact_fee_schedule(&compact(fields)), Err(expected));
        }
        assert_eq!(
            parse_compact_fee_schedule(br#"{"fd":"bad"}"#),
            Err(FeeScheduleError::Malformed)
        );
    }

    #[test]
    fn directly_constructed_invalid_schedule_fails_economics() {
        assert_eq!(
            taker_fee(
                CompactFeeSchedule::Taker { rate: dec!(1) },
                ShareAmount::from_decimal_exact(dec!(1)).unwrap(),
                Price::new(dec!(0.5)).unwrap(),
            ),
            Err(FeeError::Arithmetic)
        );
    }

    #[test]
    fn taker_fee_truncates_at_five_decimals() {
        let schedule = CompactFeeSchedule::Taker { rate: dec!(0.0025) };
        assert_eq!(
            taker_fee(
                schedule,
                ShareAmount::from_decimal_exact(dec!(0.499)).unwrap(),
                Price::new(dec!(0.4)).unwrap()
            )
            .unwrap()
            .to_decimal(),
            dec!(0.00029)
        );
        assert_eq!(
            taker_fee(
                schedule,
                ShareAmount::from_decimal_exact(dec!(259.064)).unwrap(),
                Price::new(dec!(0.5)).unwrap()
            )
            .unwrap()
            .to_decimal(),
            dec!(0.16191)
        );
    }

    #[test]
    fn signed_price_drives_the_five_decimal_fee_boundary() {
        let principal = CollateralAmount::from_decimal_exact(dec!(1.000003)).unwrap();
        let shares = ShareAmount::from_decimal_exact(dec!(6.6666)).unwrap();
        let walked_ask = Price::new(dec!(0.15)).unwrap();
        let actual_signed_price = signed_price(principal, shares).unwrap();

        assert!(actual_signed_price > walked_ask);
        assert_eq!(
            taker_fee(
                CompactFeeSchedule::Taker { rate: dec!(0.04) },
                shares,
                walked_ask,
            )
            .unwrap()
            .to_decimal(),
            dec!(0.03399)
        );
        assert_eq!(
            taker_fee(
                CompactFeeSchedule::Taker { rate: dec!(0.04) },
                shares,
                actual_signed_price,
            )
            .unwrap()
            .to_decimal(),
            dec!(0.03400)
        );
    }

    #[test]
    fn reserve_rounds_up_and_budget_recheck_holds() {
        let schedule = CompactFeeSchedule::Taker { rate: dec!(0.0025) };
        let floor = Price::new(dec!(0.51)).unwrap();
        let ceiling = Price::new(dec!(0.75)).unwrap();
        assert_eq!(
            fee_reserve(
                schedule,
                CollateralAmount::from_decimal_exact(dec!(1)).unwrap(),
                floor,
                ceiling
            )
            .unwrap()
            .to_decimal(),
            dec!(0.00084)
        );

        let budget = CollateralAmount::from_decimal_exact(dec!(100)).unwrap();
        let principal = principal_for_budget(schedule, budget, floor, ceiling).unwrap();
        let shares = ShareAmount::from_decimal_exact(
            (principal.to_decimal() / ceiling.0)
                .round_dp_with_strategy(6, RoundingStrategy::ToZero),
        )
        .unwrap();
        let reserve = fee_reserve(schedule, principal, floor, ceiling).unwrap();
        assert!(principal.checked_add(reserve).unwrap() <= budget);
        for price in [floor, ceiling] {
            let fee = taker_fee(schedule, shares, price).unwrap();
            assert!(fee <= reserve);
            assert!(principal.checked_add(fee).unwrap() <= budget);
        }

        assert_eq!(
            principal_for_budget(schedule, CollateralAmount::from_atomic(2), floor, ceiling)
                .unwrap(),
            CollateralAmount::ZERO
        );
    }

    #[test]
    fn zero_paths_and_finality_quantum_are_exact() {
        let floor = Price::new(dec!(0.4)).unwrap();
        let ceiling = Price::new(dec!(0.5)).unwrap();
        let budget = CollateralAmount::from_decimal_exact(dec!(10)).unwrap();
        assert_eq!(
            taker_fee(CompactFeeSchedule::Zero, ShareAmount::ZERO, floor).unwrap(),
            CollateralAmount::ZERO
        );
        assert_eq!(
            fee_reserve(CompactFeeSchedule::Zero, budget, floor, ceiling).unwrap(),
            CollateralAmount::ZERO
        );
        assert_eq!(
            principal_for_budget(CompactFeeSchedule::Zero, budget, floor, ceiling).unwrap(),
            budget
        );
        assert!(fee_within_reserve(
            CollateralAmount::from_atomic(20),
            CollateralAmount::from_atomic(30)
        ));
        assert!(!fee_within_reserve(
            CollateralAmount::from_atomic(21),
            CollateralAmount::from_atomic(30)
        ));
        assert!(matches!(
            fee_reserve(CompactFeeSchedule::Zero, budget, ceiling, floor),
            Err(FeeError::Band)
        ));
    }

    #[test]
    fn reserve_quantity_cannot_be_understated_independently_of_principal() {
        let price = Price::new(dec!(0.4)).unwrap();
        let reserve = fee_reserve(
            CompactFeeSchedule::Taker { rate: dec!(0.0025) },
            CollateralAmount::from_decimal_exact(dec!(1)).unwrap(),
            price,
            price,
        )
        .unwrap();

        assert_eq!(reserve.to_decimal(), dec!(0.00150));
    }

    #[test]
    fn aggregate_fee_is_computed_once_not_per_level() {
        let schedule = CompactFeeSchedule::Taker { rate: dec!(0.04) };
        let price = Price::new(dec!(0.5)).unwrap();
        let aggregate = taker_fee(
            schedule,
            ShareAmount::from_decimal_exact(dec!(0.302)).unwrap(),
            price,
        )
        .unwrap();
        let per_level = taker_fee(
            schedule,
            ShareAmount::from_decimal_exact(dec!(0.1509)).unwrap(),
            price,
        )
        .unwrap()
        .checked_add(
            taker_fee(
                schedule,
                ShareAmount::from_decimal_exact(dec!(0.1511)).unwrap(),
                price,
            )
            .unwrap(),
        )
        .unwrap();
        assert_eq!(aggregate.atomic(), 3_020);
        assert_eq!(per_level.atomic(), 3_010);
    }

    #[test]
    fn signed_price_is_the_only_fee_price() {
        let schedule = CompactFeeSchedule::Taker { rate: dec!(0.0025) };
        let shares = ShareAmount::from_decimal_exact(dec!(0.32)).unwrap();
        assert_eq!(
            taker_fee(schedule, shares, Price::new(dec!(0.4)).unwrap())
                .unwrap()
                .atomic(),
            190
        );
        assert_eq!(
            taker_fee(schedule, shares, Price::new(dec!(0.5)).unwrap())
                .unwrap()
                .atomic(),
            200
        );
    }
}
