//! Canonical prepared-order economics shared by paper, live, and replay.

use pe_core_types::{
    CollateralAmount, KellyFraction, PolymarketConditionId, PolymarketTokenId, Price, Probability,
    ShareAmount, Side,
};
use pe_event_log::AppendReceipt;
use pe_risk_engine::{RiskBlock, RiskDecision, RiskSnapshot, evaluate_risk};
use pe_venue_polymarket::fee::signed_price;
use pe_venue_polymarket::{CompactFeeSchedule, FeeError, LadderPlan, buy_fee_reserve, taker_fee};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

use crate::LiveAdmissionArtifact;
use crate::live_journal::{
    LadderPlanAudit, LiveAdmissionArtifactAudit, LiveJournalError, hash_serializable,
};

pub const ECONOMIC_PREPARED_VERSION: u16 = 1;
pub const PAPER_ECONOMIC_PREPARED_VERSION: u16 = 2;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct MarketSelection {
    pub condition_id: PolymarketConditionId,
    pub outcome_index: u8,
    pub token_id: PolymarketTokenId,
    pub side: Side,
    pub market_id: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "mode", deny_unknown_fields)]
pub enum SizingModeAudit {
    Kelly {
        fraction: KellyFraction,
        probability: Probability,
    },
    Dollar {
        usd: Decimal,
    },
    Contract {
        contracts: u64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct SizingAudit {
    pub mode: SizingModeAudit,
    pub budget: CollateralAmount,
    pub principal: CollateralAmount,
    pub minimum_shares: ShareAmount,
    pub expected_shares: ShareAmount,
    pub expected_vwap: Price,
    pub all_in_price: Price,
    pub slippage_rate: Decimal,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FeeAudit {
    pub schedule: CompactFeeSchedule,
    pub expected_fee: CollateralAmount,
    pub reserve: CollateralAmount,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case", tag = "decision", deny_unknown_fields)]
pub enum RiskDecisionAudit {
    Approved,
    Blocked { reason: RiskBlock },
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct RiskAudit {
    /// Paper-log tail observed before the snapshot was built; the durable state this audit was
    /// evaluated on.
    pub financial_prefix: AppendReceipt,
    pub snapshot: RiskSnapshot,
    pub decision: RiskDecisionAudit,
    /// Source-log receipts of every current-price observation consumed by `snapshot`, sorted by
    /// sequence and deduplicated.
    pub price_receipts: Vec<AppendReceipt>,
    /// Clock used to evaluate the snapshot's PnL and latency windows.
    pub evaluated_at_unix_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct BalanceAudit {
    pub cash_before: CollateralAmount,
    pub worst_case_debit: CollateralAmount,
    pub price_impact_cap_bps: i32,
    pub chase_ceiling: Price,
    pub band_floor: Price,
    pub band_ceiling_exclusive: Price,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ObservationEvidence {
    pub source_receipt: AppendReceipt,
    pub complete_bound_receipt: AppendReceipt,
    pub observed_unix_ms: i64,
    pub provenance: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EconomicPrepared {
    pub version: u16,
    pub market: MarketSelection,
    pub admission: LiveAdmissionArtifactAudit,
    pub ladder: LadderPlanAudit,
    pub book_receipt: AppendReceipt,
    pub observation: Option<ObservationEvidence>,
    pub sizing: SizingAudit,
    pub fee: FeeAudit,
    pub risk: RiskAudit,
    pub balance: BalanceAudit,
    pub applied_configuration_hash: String,
}

/// Inputs to the economic composition shared by paper and live. Every field is
/// evidence the caller already holds; the composer adds no I/O and reads no clocks.
pub struct EconomicInputs<'a> {
    pub market: MarketSelection,
    /// Admission artifact returned by `LiveAdmissionBuilder`.
    pub admission: &'a LiveAdmissionArtifact,
    /// The exact collateral-path plan selected by the venue's sized-buy planner for this route.
    pub plan: &'a LadderPlan,
    /// Receipt of the exact `/book` body walked by `plan`.
    pub book_receipt: AppendReceipt,
    pub observation: Option<ObservationEvidence>,
    pub sizing_mode: SizingModeAudit,
    pub budget: CollateralAmount,
    pub slippage_rate: Decimal,
    pub risk: RiskAudit,
    pub cash_before: CollateralAmount,
    pub price_impact_cap_bps: i32,
    pub chase_ceiling: Price,
    pub band_floor: Price,
    pub band_ceiling_exclusive: Price,
    pub applied_configuration_hash: String,
}

#[derive(Debug, thiserror::Error)]
pub enum EconomicError {
    #[error("fee calculation failed: {0}")]
    Fee(#[from] FeeError),
    #[error("exact economic arithmetic failed: {0}")]
    Arithmetic(#[from] pe_core_types::Error),
    #[error("the ladder audit has no valid expected VWAP")]
    InvalidLadderAudit,
    #[error("selected market identity disagrees with admission evidence")]
    InvalidMarketIdentity,
    #[error("recorded risk decision disagrees with the deterministic risk evaluation")]
    InvalidRiskDecision,
    #[error("the book source receipt is unbound")]
    MissingBookReceipt,
    #[error("economic wire 2 requires a neutral current-book chase ceiling")]
    InvalidCurrentBookChase,
    #[error("current-book price-impact cap is invalid")]
    InvalidCurrentBookImpact,
}

/// Inclusive best-ask impact ceiling shared by semantic-2 paper, ordinary live, and replay.
pub fn current_book_impact_ceiling(best_ask: Price, cap_bps: i32) -> Result<Price, EconomicError> {
    let cap = u32::try_from(cap_bps)
        .ok()
        .filter(|cap| (1..=10_000).contains(cap))
        .ok_or(EconomicError::InvalidCurrentBookImpact)?;
    let numerator = 10_000u32
        .checked_add(cap)
        .ok_or(EconomicError::InvalidCurrentBookImpact)?;
    let multiplier = Decimal::from(numerator)
        .checked_div(Decimal::from(10_000u32))
        .ok_or(EconomicError::InvalidCurrentBookImpact)?;
    let raw = best_ask
        .0
        .checked_mul(multiplier)
        .ok_or(EconomicError::InvalidCurrentBookImpact)?;
    Ok(Price::new(raw.min(Decimal::ONE))?)
}

impl EconomicPrepared {
    /// Compose economic wire 2 for semantic-2 paper and ordinary live orders.
    pub fn compose_wire_two(inputs: EconomicInputs<'_>) -> Result<Self, EconomicError> {
        if inputs.chase_ceiling != Price::ONE {
            return Err(EconomicError::InvalidCurrentBookChase);
        }
        let mut prepared = Self::compose(inputs)?;
        prepared.version = PAPER_ECONOMIC_PREPARED_VERSION;
        Ok(prepared)
    }

    /// Compose the canonical economic record exactly once from already-acquired evidence.
    pub fn compose(inputs: EconomicInputs<'_>) -> Result<Self, EconomicError> {
        let evaluated_risk = match evaluate_risk(&inputs.risk.snapshot) {
            RiskDecision::Approved => RiskDecisionAudit::Approved,
            RiskDecision::Blocked(reason) => RiskDecisionAudit::Blocked { reason },
        };
        if inputs.risk.decision != evaluated_risk {
            return Err(EconomicError::InvalidRiskDecision);
        }
        if inputs.book_receipt.this_hash == blake3::Hash::from_bytes([0; 32]) {
            return Err(EconomicError::MissingBookReceipt);
        }
        let outcome_index = usize::from(inputs.market.outcome_index);
        if inputs.market.side != Side::Buy
            || inputs.market.condition_id != inputs.admission.market.condition_id
            || inputs.market.market_id != inputs.admission.market.condition_id.0
            || inputs
                .admission
                .market
                .ordered_outcome_token_ids
                .get(outcome_index)
                .is_none_or(|token| token != &inputs.market.token_id)
        {
            return Err(EconomicError::InvalidMarketIdentity);
        }

        let ladder = LadderPlanAudit::new(inputs.plan);
        let expected_shares = ladder.expected_shares()?;
        let expected_vwap = ladder
            .expected_vwap()
            .ok_or(EconomicError::InvalidLadderAudit)?;
        let expected_spend = ladder.expected_spend()?;
        let plan_expected_shares = inputs
            .plan
            .expected_shares()
            .map_err(|_| EconomicError::InvalidLadderAudit)?;
        let plan_expected_spend = inputs
            .plan
            .expected_spend()
            .map_err(|_| EconomicError::InvalidLadderAudit)?;
        let plan_vwap = inputs
            .plan
            .vwap()
            .ok_or(EconomicError::InvalidLadderAudit)?;
        let actual_signed_price = signed_price(inputs.plan.worst_case_debit, inputs.plan.shares)?;
        let endpoints_match = inputs.plan.used_asks.first().is_some_and(|ask| {
            ask.price == inputs.plan.best_ask && ask.shares != ShareAmount::ZERO
        }) && inputs.plan.used_asks.last().is_some_and(|ask| {
            ask.price == inputs.plan.limit_price && ask.shares != ShareAmount::ZERO
        });
        let asks_are_ordered = inputs.plan.used_asks.windows(2).all(|pair| {
            pair[0].price <= pair[1].price
                && pair[0].price != Price::ZERO
                && pair[1].price != Price::ZERO
                && pair[0].shares != ShareAmount::ZERO
                && pair[1].shares != ShareAmount::ZERO
        });
        if !endpoints_match
            || !asks_are_ordered
            || expected_shares != plan_expected_shares
            || expected_spend != plan_expected_spend
            || expected_vwap != plan_vwap
            || expected_shares < inputs.plan.shares
            || expected_spend > inputs.plan.worst_case_debit
            || actual_signed_price < inputs.plan.limit_price
        {
            return Err(EconomicError::InvalidLadderAudit);
        }

        let schedule = inputs.admission.fee_schedule;
        let expected_fee = taker_fee(schedule, inputs.plan.shares, actual_signed_price)?;
        let reserve = buy_fee_reserve(
            inputs.admission.market.buy_route,
            schedule,
            inputs.plan.worst_case_debit,
            inputs.plan.best_ask,
            inputs.plan.limit_price,
        )?;
        let expected_debit = inputs.plan.worst_case_debit.checked_add(expected_fee)?;
        let slippage_multiplier = Decimal::ONE.checked_add(inputs.slippage_rate).ok_or(
            pe_core_types::Error::OutOfRange {
                field: "EconomicInputs.slippage_rate",
            },
        )?;
        let all_in_price = Price::new(
            expected_debit
                .to_decimal()
                .checked_div(inputs.plan.shares.to_decimal())
                .and_then(|price| price.checked_mul(slippage_multiplier))
                .ok_or(pe_core_types::Error::OutOfRange {
                    field: "EconomicPrepared.all_in_price",
                })?,
        )?;
        let worst_case_debit = inputs.plan.worst_case_debit.checked_add(reserve)?;

        Ok(Self {
            version: ECONOMIC_PREPARED_VERSION,
            market: inputs.market,
            admission: LiveAdmissionArtifactAudit::new(
                &inputs.admission.market,
                &inputs.admission.settlement,
                schedule,
                inputs.admission.receipts,
            ),
            ladder,
            book_receipt: inputs.book_receipt,
            observation: inputs.observation,
            sizing: SizingAudit {
                mode: inputs.sizing_mode,
                budget: inputs.budget,
                principal: inputs.plan.worst_case_debit,
                minimum_shares: inputs.plan.shares,
                expected_shares,
                expected_vwap,
                all_in_price,
                slippage_rate: inputs.slippage_rate,
            },
            fee: FeeAudit {
                schedule,
                expected_fee,
                reserve,
            },
            risk: inputs.risk,
            balance: BalanceAudit {
                cash_before: inputs.cash_before,
                worst_case_debit,
                price_impact_cap_bps: inputs.price_impact_cap_bps,
                chase_ceiling: inputs.chase_ceiling,
                band_floor: inputs.band_floor,
                band_ceiling_exclusive: inputs.band_ceiling_exclusive,
            },
            applied_configuration_hash: inputs.applied_configuration_hash,
        })
    }

    /// Deterministic BLAKE3 over the domain, version, and canonical JSON record.
    pub fn core_hash(&self) -> Result<String, LiveJournalError> {
        hash_serializable(&("prediction-edge/economic-prepared", self.version, self))
    }

    pub fn all_in_debit(&self) -> Result<CollateralAmount, pe_core_types::Error> {
        self.sizing.principal.checked_add(self.fee.expected_fee)
    }

    pub fn worst_case_all_in_debit(&self) -> Result<CollateralAmount, pe_core_types::Error> {
        self.sizing.principal.checked_add(self.fee.reserve)
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use pe_core_types::{BasisPoints, EventSeq};
    use pe_resolver_card::{
        VENUE_SETTLEMENT_SCHEMA_VERSION, VenueResolutionStatus, VenueSettlementRecord,
    };
    use pe_risk_engine::RiskSnapshot;
    use pe_source_polymarket_public::{
        LIVE_MARKET_PARSER_VERSION, LIVE_MARKET_SCHEMA_VERSION, LiveMarketEvidence,
    };
    use pe_venue_polymarket::{AskLevel, BuySizing, LadderError, plan_sized_buy};
    use rust_decimal_macros::dec;

    use super::*;
    use crate::{AdmissionReceipts, LiveAdmissionArtifact};

    fn receipt(byte: u8) -> AppendReceipt {
        AppendReceipt {
            sequence: EventSeq(u64::from(byte)),
            this_hash: blake3::Hash::from_bytes([byte; 32]),
        }
    }

    fn admission() -> LiveAdmissionArtifact {
        let now = 1_800_000_000;
        LiveAdmissionArtifact {
            market: LiveMarketEvidence {
                condition_id: PolymarketConditionId("condition".to_owned()),
                ordered_outcome_token_ids: [
                    PolymarketTokenId("11".to_owned()),
                    PolymarketTokenId("22".to_owned()),
                ],
                neg_risk: false,
                buy_route: None,
                live_ordered_outcomes: None,
                neg_risk_market_id: None,
                series_recurrence: None,
                series_slug: None,
                minimum_tick_size: Price::new(dec!(0.01)).unwrap(),
                minimum_order_size: ShareAmount::from_atomic(1_000_000),
                scheduled_end_unix: Some(now + 3_600),
                observed_at_unix: now,
                schema_version: LIVE_MARKET_SCHEMA_VERSION,
                parser_version: LIVE_MARKET_PARSER_VERSION,
                freshness_window_secs: 60,
            },
            settlement: VenueSettlementRecord {
                schema_version: VENUE_SETTLEMENT_SCHEMA_VERSION,
                condition_id: PolymarketConditionId("condition".to_owned()),
                status: VenueResolutionStatus::Unresolved,
                raw_evidence_hash: blake3::hash(b"settlement").to_hex().to_string(),
                source_timestamp_unix: Some(now),
                observed_at_unix: now,
                parser_version: 1,
                freshness_window_secs: 60,
            },
            fee_schedule: CompactFeeSchedule::Taker { rate: dec!(0.04) },
            receipts: AdmissionReceipts {
                gamma: receipt(1),
                clob_long: receipt(2),
                clob_compact: receipt(3),
            },
        }
    }

    fn risk() -> RiskAudit {
        RiskAudit {
            financial_prefix: receipt(4),
            snapshot: RiskSnapshot {
                leader_exposure_bps: BasisPoints::ZERO,
                market_exposure_bps: BasisPoints::ZERO,
                family_exposure_bps: BasisPoints::ZERO,
                total_copy_exposure_bps: BasisPoints::ZERO,
                intraday_pnl_bps: BasisPoints::ZERO,
                rolling_7d_pnl_bps: BasisPoints::ZERO,
                absolute_pnl_bps: BasisPoints::ZERO,
                copy_latency_kill_switch_active: false,
                proposed_trade_bps: BasisPoints(50),
                per_trade_cap_bps: 100,
                drawdown_policy: pe_risk_engine::DrawdownPolicy::Stops,
                concentration_caps: None,
            },
            decision: RiskDecisionAudit::Approved,
            price_receipts: vec![receipt(5), receipt(6)],
            evaluated_at_unix_ms: 1_800_000_000_000,
        }
    }

    fn plan() -> LadderPlan {
        LadderPlan {
            used_asks: vec![
                AskLevel {
                    price: Price::new(dec!(0.49)).unwrap(),
                    shares: ShareAmount::from_decimal_exact(dec!(2)).unwrap(),
                },
                AskLevel {
                    price: Price::new(dec!(0.50)).unwrap(),
                    shares: ShareAmount::from_decimal_exact(dec!(3.02)).unwrap(),
                },
            ],
            best_ask: Price::new(dec!(0.49)).unwrap(),
            limit_price: Price::new(dec!(0.50)).unwrap(),
            shares: ShareAmount::from_decimal_exact(dec!(5)).unwrap(),
            worst_case_debit: CollateralAmount::from_decimal_exact(dec!(2.50)).unwrap(),
        }
    }

    fn inputs<'a>(
        admission: &'a LiveAdmissionArtifact,
        plan: &'a LadderPlan,
    ) -> EconomicInputs<'a> {
        EconomicInputs {
            market: MarketSelection {
                condition_id: admission.market.condition_id.clone(),
                outcome_index: 0,
                token_id: admission.market.ordered_outcome_token_ids[0].clone(),
                side: Side::Buy,
                market_id: "condition".to_owned(),
            },
            admission,
            plan,
            book_receipt: receipt(4),
            observation: None,
            sizing_mode: SizingModeAudit::Contract { contracts: 5 },
            budget: CollateralAmount::from_decimal_exact(dec!(3)).unwrap(),
            slippage_rate: dec!(0.01),
            risk: risk(),
            cash_before: CollateralAmount::from_decimal_exact(dec!(10)).unwrap(),
            price_impact_cap_bps: 100,
            chase_ceiling: Price::new(dec!(0.50)).unwrap(),
            band_floor: Price::new(dec!(0.15)).unwrap(),
            band_ceiling_exclusive: Price::new(dec!(0.85)).unwrap(),
            applied_configuration_hash: "config".to_owned(),
        }
    }

    #[test]
    fn composer_derives_improved_quantity_and_signed_price_fee_once() {
        let admission = admission();
        let plan = plan();
        let prepared = EconomicPrepared::compose(inputs(&admission, &plan)).unwrap();

        assert_eq!(prepared.sizing.minimum_shares.to_decimal(), dec!(5));
        assert_eq!(prepared.sizing.expected_shares.to_decimal(), dec!(5.02));
        assert_eq!(prepared.sizing.principal.to_decimal(), dec!(2.5));
        assert_eq!(prepared.fee.expected_fee.to_decimal(), dec!(0.05));
        assert_eq!(prepared.sizing.all_in_price.0, dec!(0.5151));
        assert_eq!(prepared.book_receipt, receipt(4));
        assert_eq!(prepared.admission.receipts.gamma, receipt(1));
        assert_eq!(prepared.risk.financial_prefix, receipt(4));
        assert_eq!(prepared.risk.price_receipts, vec![receipt(5), receipt(6)]);
        assert_eq!(prepared.risk.evaluated_at_unix_ms, 1_800_000_000_000);
        assert!(prepared.fee.reserve >= prepared.fee.expected_fee);
    }

    #[test]
    fn wire_two_is_shared_while_historical_live_wire_one_remains_distinct() {
        let admission = admission();
        let plan = plan();
        let live = EconomicPrepared::compose(inputs(&admission, &plan)).unwrap();
        let mut paper_inputs = inputs(&admission, &plan);
        paper_inputs.chase_ceiling = Price::ONE;
        let paper = EconomicPrepared::compose_wire_two(paper_inputs).unwrap();
        let mut live_inputs = inputs(&admission, &plan);
        live_inputs.chase_ceiling = Price::ONE;
        let ordinary_live = EconomicPrepared::compose_wire_two(live_inputs).unwrap();
        assert_eq!(live.version, ECONOMIC_PREPARED_VERSION);
        assert_eq!(paper.version, PAPER_ECONOMIC_PREPARED_VERSION);
        assert_eq!(paper.balance.chase_ceiling, Price::ONE);
        assert_eq!(live.sizing, paper.sizing);
        assert_eq!(live.fee, paper.fee);
        assert_ne!(live.core_hash().unwrap(), paper.core_hash().unwrap());
        assert_eq!(ordinary_live, paper);
        assert_eq!(
            ordinary_live.core_hash().unwrap(),
            paper.core_hash().unwrap()
        );
        assert!(matches!(
            EconomicPrepared::compose_wire_two(inputs(&admission, &plan)),
            Err(EconomicError::InvalidCurrentBookChase)
        ));
        assert_eq!(
            live,
            EconomicPrepared::compose(inputs(&admission, &plan)).unwrap()
        );
    }

    #[test]
    fn fixed_book_paper_live_wire_two_matches_limit_fee_and_size() {
        let mut admission = admission();
        admission.market.minimum_tick_size = Price::new(dec!(0.001)).unwrap();
        let asks = [
            AskLevel {
                price: Price::new(dec!(0.400)).unwrap(),
                shares: ShareAmount::from_whole(2).unwrap(),
            },
            AskLevel {
                price: Price::new(dec!(0.404)).unwrap(),
                shares: ShareAmount::from_whole(10).unwrap(),
            },
            AskLevel {
                price: Price::new(dec!(0.405)).unwrap(),
                shares: ShareAmount::from_whole(10).unwrap(),
            },
        ];
        let impact = current_book_impact_ceiling(asks[0].price, 100).unwrap();
        assert_eq!(impact.0, dec!(0.404));
        let budget = CollateralAmount::from_decimal_exact(dec!(2)).unwrap();
        let plan = |minimum_price, maximum_price, impact_ceiling| {
            plan_sized_buy(
                &asks,
                admission.fee_schedule,
                BuySizing::Dollar { budget },
                &[budget],
                admission.market.minimum_order_size,
                admission.market.minimum_tick_size,
                minimum_price,
                maximum_price,
                Price::ONE,
                impact_ceiling,
            )
        };
        let floor = Price::new(dec!(0.15)).unwrap();
        let band_ceiling = Price::new(dec!(0.85)).unwrap();
        let paper_plan = plan(floor, band_ceiling, impact).unwrap();
        assert_eq!(paper_plan.ladder.limit_price.0, dec!(0.404));
        assert_eq!(paper_plan.ladder.used_asks.len(), 2);
        let compose = |plan: &pe_venue_polymarket::SizedBuyPlan| {
            let mut fields = inputs(&admission, &plan.ladder);
            fields.budget = plan.budget;
            fields.chase_ceiling = Price::ONE;
            EconomicPrepared::compose_wire_two(fields).unwrap()
        };
        let paper = compose(&paper_plan);
        assert!(paper.fee.expected_fee > CollateralAmount::ZERO);
        assert!(paper.sizing.minimum_shares > ShareAmount::ZERO);
        assert!(current_book_impact_ceiling(asks[0].price, 0).is_err());
        assert!(matches!(
            plan(Price::new(dec!(0.401)).unwrap(), band_ceiling, impact),
            Err(LadderError::BelowBandAsk)
        ));
        assert!(matches!(
            plan(floor, Price::new(dec!(0.404)).unwrap(), impact),
            Err(LadderError::InsufficientDepth)
        ));
        assert!(matches!(
            plan(floor, band_ceiling, Price::new(dec!(0.403)).unwrap()),
            Err(LadderError::InsufficientDepth)
        ));
    }

    #[test]
    fn composer_accepts_non_divisible_dollar_principal_and_fees_the_signed_ratio() {
        let admission = admission();
        let plan = LadderPlan {
            used_asks: vec![AskLevel {
                price: Price::new(dec!(0.15)).unwrap(),
                shares: ShareAmount::from_decimal_exact(dec!(6.666686)).unwrap(),
            }],
            best_ask: Price::new(dec!(0.15)).unwrap(),
            limit_price: Price::new(dec!(0.15)).unwrap(),
            shares: ShareAmount::from_decimal_exact(dec!(6.6666)).unwrap(),
            worst_case_debit: CollateralAmount::from_decimal_exact(dec!(1.000003)).unwrap(),
        };
        let mut economic_inputs = inputs(&admission, &plan);
        economic_inputs.sizing_mode = SizingModeAudit::Dollar { usd: dec!(1.1) };
        let prepared = EconomicPrepared::compose(economic_inputs).unwrap();

        assert_eq!(prepared.fee.expected_fee.to_decimal(), dec!(0.03400));
        assert_eq!(prepared.sizing.principal.to_decimal(), dec!(1.000003));
        assert_eq!(prepared.sizing.minimum_shares.to_decimal(), dec!(6.6666));
    }

    #[test]
    fn composer_accepts_non_divisible_kelly_principal() {
        let admission = admission();
        let plan = LadderPlan {
            used_asks: vec![AskLevel {
                price: Price::new(dec!(0.33)).unwrap(),
                shares: ShareAmount::from_decimal_exact(dec!(3.030306)).unwrap(),
            }],
            best_ask: Price::new(dec!(0.33)).unwrap(),
            limit_price: Price::new(dec!(0.33)).unwrap(),
            shares: ShareAmount::from_decimal_exact(dec!(3.0303)).unwrap(),
            worst_case_debit: CollateralAmount::from_decimal_exact(dec!(1.000001)).unwrap(),
        };
        let mut economic_inputs = inputs(&admission, &plan);
        economic_inputs.sizing_mode = SizingModeAudit::Kelly {
            fraction: KellyFraction(dec!(0.1)),
            probability: Probability::new(dec!(0.6)).unwrap(),
        };

        assert!(EconomicPrepared::compose(economic_inputs).is_ok());
    }

    #[test]
    fn composer_rejects_an_unbound_book_receipt() {
        let admission = admission();
        let plan = plan();
        let mut inputs = inputs(&admission, &plan);
        inputs.book_receipt = AppendReceipt {
            sequence: EventSeq(0),
            this_hash: blake3::Hash::from_bytes([0; 32]),
        };
        assert!(matches!(
            EconomicPrepared::compose(inputs),
            Err(EconomicError::MissingBookReceipt)
        ));
    }

    /// PASS: composition rejects a recorded approval when the deterministic risk owner blocks
    /// the same snapshot, while preserving an exactly matching blocked decision for decline audit.
    #[test]
    fn composer_rederives_recorded_risk_decision() {
        let admission = admission();
        let plan = plan();
        let mut forged = inputs(&admission, &plan);
        forged.risk.snapshot.absolute_pnl_bps = BasisPoints(-1_000);
        assert!(matches!(
            EconomicPrepared::compose(forged),
            Err(EconomicError::InvalidRiskDecision)
        ));

        let mut declined = inputs(&admission, &plan);
        declined.risk.snapshot.absolute_pnl_bps = BasisPoints(-1_000);
        declined.risk.decision = RiskDecisionAudit::Blocked {
            reason: RiskBlock::KillSwitchDrawdown,
        };
        assert!(EconomicPrepared::compose(declined).is_ok());
    }

    #[test]
    fn composer_rejects_a_signed_price_below_the_walked_ask() {
        let admission = admission();
        let plan = plan();
        let mut below_walked_ask = plan.clone();
        below_walked_ask.shares = ShareAmount::from_decimal_exact(dec!(5.0001)).unwrap();
        assert!(matches!(
            EconomicPrepared::compose(inputs(&admission, &below_walked_ask)),
            Err(EconomicError::InvalidLadderAudit)
        ));

        let mut inconsistent_endpoint = plan;
        inconsistent_endpoint.best_ask = Price::new(dec!(0.39)).unwrap();
        assert!(matches!(
            EconomicPrepared::compose(inputs(&admission, &inconsistent_endpoint)),
            Err(EconomicError::InvalidLadderAudit)
        ));
    }

    fn assert_market_identity_rejected(mutate: impl FnOnce(&mut MarketSelection)) {
        let admission = admission();
        let plan = plan();
        let mut economic_inputs = inputs(&admission, &plan);
        mutate(&mut economic_inputs.market);
        assert!(matches!(
            EconomicPrepared::compose(economic_inputs),
            Err(EconomicError::InvalidMarketIdentity)
        ));
    }

    #[test]
    fn composer_rejects_condition_identity_independently() {
        assert_market_identity_rejected(|market| {
            market.condition_id = PolymarketConditionId("other-condition".to_owned());
        });
    }

    #[test]
    fn composer_rejects_token_identity_independently() {
        assert_market_identity_rejected(|market| {
            market.token_id = PolymarketTokenId("22".to_owned());
        });
    }

    #[test]
    fn composer_rejects_outcome_identity_independently() {
        assert_market_identity_rejected(|market| {
            market.outcome_index = 1;
        });
    }

    #[test]
    fn composer_rejects_side_identity_independently() {
        assert_market_identity_rejected(|market| {
            market.side = Side::Sell;
        });
    }

    #[test]
    fn composer_rejects_market_id_identity_independently() {
        assert_market_identity_rejected(|market| {
            market.market_id = "other-condition".to_owned();
        });
    }

    #[test]
    fn core_hash_binds_risk_replay_inputs() {
        let admission = admission();
        let plan = plan();
        let prepared = EconomicPrepared::compose(inputs(&admission, &plan)).unwrap();
        let original = prepared.core_hash().unwrap();

        let mut changed_financial_prefix = prepared.clone();
        changed_financial_prefix.risk.financial_prefix = receipt(3);
        assert_ne!(changed_financial_prefix.core_hash().unwrap(), original);

        let mut changed_receipt = prepared.clone();
        changed_receipt.risk.price_receipts[0] = receipt(7);
        assert_ne!(changed_receipt.core_hash().unwrap(), original);

        let mut changed_clock = prepared;
        changed_clock.risk.evaluated_at_unix_ms += 1;
        assert_ne!(changed_clock.core_hash().unwrap(), original);
    }
}
