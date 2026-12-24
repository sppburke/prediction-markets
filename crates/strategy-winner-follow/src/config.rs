//! Strategy-level configuration for Winner-Follow.
//!
//! The risk and sizing crates store their numeric thresholds. This config holds the
//! approval flags (admin-mutable at runtime via Supabase `service_config`), plus the
//! slippage input carried into the shared venue-owned economic preparation.

use pe_core_types::KellyFraction;
use pe_risk_engine::snapshot::TradingMode;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// Per-trade size cap configuration.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case", tag = "kind", content = "value")]
pub enum PerTradeCap {
    /// Use the mode-keyed defaults: 25 bps for LiveTiny, 100 bps for Promoted.
    #[default]
    ModeDefault,
    /// Explicit cap in basis points of bankroll.
    Bps(i32),
    /// No per-trade cap — effective cap is 10_000 bps (= full bankroll).
    Unlimited,
}

impl PerTradeCap {
    /// Resolve to a concrete cap in basis points.
    ///
    /// `ModeDefault` maps 25 / 100 by mode; `Unlimited` resolves to 10_000 bps (full bankroll).
    pub fn resolve_bps(self, mode: TradingMode) -> i32 {
        match self {
            PerTradeCap::ModeDefault => match mode {
                TradingMode::LiveTiny => 25,
                TradingMode::Promoted => 100,
            },
            PerTradeCap::Bps(n) => n,
            PerTradeCap::Unlimited => 10_000,
        }
    }
}

/// How each BUY copy is sized.
///
/// The KV layer stores three flat `service_config` keys (`sizing_mode`, `sizing_dollar_usd`
/// and `sizing_contracts`). `runtime_config::parse_config` reassembles them into this enum.
/// The `[strategy]` TOML boot default uses its `kind`/`value` serde form.
#[derive(Debug, Clone, Copy, PartialEq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case", tag = "kind", content = "value")]
pub enum SizingMode {
    /// Fractional-Kelly sizing (the full `c` / `p` / bankroll math). Default.
    #[default]
    Kelly,
    /// Fixed USD allocation: `floor(usd / all_in_price)` contracts. A zero result is rejected;
    /// the venue planner subsequently enforces the book, collateral, and monetary caps.
    Dollar { usd: Decimal },
    /// Fixed contract count passed through unchanged. The venue planner rejects, rather than
    /// shrinks, a request that exceeds any book, collateral, or monetary cap.
    Contract { contracts: u64 },
    /// Fraction of causal cash, clipped so a debit cannot cross the starting-bankroll floor.
    CashFraction { fraction: Decimal },
}

/// Configuration for the Winner-Follow strategy.
///
/// Approval flags default to `false` (deny). Admins can update them at runtime through
/// Supabase `service_config`, with `updated_by` and `updated_at` recording the change.
/// The service applies valid changes on its 30-second configuration poll.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct WinnerFollowConfig {
    /// Allow `LeaderAction::Flip` trades. Default: false.
    #[serde(default)]
    pub flip_human_approved: bool,
    /// Allow Kelly fractions above the applicable mode default, subject to the hard maximum. Defaults to false.
    #[serde(default)]
    pub kelly_fraction_above_default_human_approved: bool,
    /// When set, overrides all mode-based Kelly fractions in all contexts (including
    /// production). Defaults to `None` (mode-based selection applies).
    #[serde(default)]
    pub kelly_fraction_override: Option<KellyFraction>,
    /// Per-trade size cap. Default: `ModeDefault` (25 bps LiveTiny / 100 bps Promoted).
    #[serde(default)]
    pub per_trade_cap: PerTradeCap,
    /// Fractional BUY slippage rate, defaulting to 0.01 (100 bps). For Kelly sizing the planner
    /// multiplies fee-inclusive unit cost by `1 + slippage_rate`.
    #[serde(default = "default_slippage_rate")]
    pub slippage_rate: Decimal,
    /// BUY sizing supports `Kelly`, fixed `Dollar`, fixed `Contract` and `CashFraction`.
    /// The enum defaults to `Kelly`. The orchestrator refreshes the strategy configuration
    /// per event so runtime sizing changes take effect.
    #[serde(default)]
    pub sizing_mode: SizingMode,
}

fn default_slippage_rate() -> Decimal {
    Decimal::new(1, 2)
}

impl Default for WinnerFollowConfig {
    fn default() -> Self {
        Self {
            flip_human_approved: false,
            kelly_fraction_above_default_human_approved: false,
            kelly_fraction_override: None,
            per_trade_cap: PerTradeCap::default(),
            slippage_rate: default_slippage_rate(),
            sizing_mode: SizingMode::default(),
        }
    }
}

/// All-in cash-fraction budget, rounded down to collateral precision.
/// The caller validates `0 < fraction < 1`; arithmetic overflow fails closed.
pub fn cash_fraction_budget(fraction: Decimal, cash: Decimal, start: Decimal) -> Option<Decimal> {
    let floor_fraction = Decimal::ONE.checked_add(
        Decimal::from(pe_risk_engine::KILL_ONLY_DRAWDOWN_BPS).checked_div(Decimal::from(10_000))?,
    )?;
    let room = cash
        .checked_sub(floor_fraction.checked_mul(start)?)?
        .max(Decimal::ZERO);
    Some(
        fraction
            .checked_mul(cash)?
            .min(room)
            .round_dp_with_strategy(6, rust_decimal::RoundingStrategy::ToNegativeInfinity),
    )
}
