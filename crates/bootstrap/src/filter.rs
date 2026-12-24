//! Bootstrap post-filter: selects wallets with strong win-rate, recency, and
//! timing characteristics derived from the local `TraderLedger`.
//!
//! The four conditions apply a win-rate/recency/timing quality gate on local
//! ledger data, independent of how the wallet first entered the pile.
//!
//! Canonical thresholds in `docs/_GLOSSARY.md` "Bootstrap defaults" section.

use pe_trader_index::TraderLedger;
use rust_decimal::Decimal;

// Canonical defaults in `docs/_GLOSSARY.md` "Bootstrap defaults" section.
pub const DEFAULT_MIN_CLOSED_TRADES: usize = 15;
pub const DEFAULT_MIN_WIN_RATE_PCT: u8 = 95;
pub const DEFAULT_ACTIVE_WINDOW_DAYS: u32 = 30;
pub const DEFAULT_MAX_AVG_HOURS_TO_RESOLUTION: u32 = 72;

/// Configuration for the bootstrap post-filter.
///
/// All fields correspond to canonical defaults in `docs/_GLOSSARY.md`
/// "Bootstrap defaults" section.
pub struct FilterConfig {
    /// Minimum closed trades (exclusive: must have > this many).
    pub min_closed_trades: usize,
    /// Minimum win-rate percent (exclusive: must exceed this percentage).
    pub min_win_rate_pct: u8,
    /// At least one closed trade must have opened at or after the snapshot
    /// timestamp minus this many 86,400-second days.
    pub active_window_days: u32,
    /// Exclusive upper bound in hours on the mean hold duration of winning
    /// closed trades with positive duration. Longer holds fail the filter.
    pub max_avg_hours_to_resolution: u32,
}

impl Default for FilterConfig {
    fn default() -> Self {
        Self {
            min_closed_trades: DEFAULT_MIN_CLOSED_TRADES,
            min_win_rate_pct: DEFAULT_MIN_WIN_RATE_PCT,
            active_window_days: DEFAULT_ACTIVE_WINDOW_DAYS,
            max_avg_hours_to_resolution: DEFAULT_MAX_AVG_HOURS_TO_RESOLUTION,
        }
    }
}

/// Returns `true` when `ledger` passes all four bootstrap post-filter conditions.
///
/// Conditions:
/// 1. More than `min_closed_trades` entries in the closed-trade ledger.
/// 2. Win rate `> min_win_rate_pct` using integer arithmetic.
/// 3. At least one closed trade opened at or after `snapshot_at_unix` minus
///    `active_window_days` × 86,400 seconds.
/// 4. Mean winning hold duration is `< max_avg_hours_to_resolution` hours.
///    Only positive-duration winning trades contribute. If none qualify,
///    the duration check is skipped.
///
/// # Precondition
/// `min_win_rate_pct` must be in 0–100; values above 100 always return `false`.
/// `snapshot_at_unix` should be a recent Unix timestamp; stale values relax condition 3.
pub fn passes_filter(ledger: &TraderLedger, snapshot_at_unix: i64, config: &FilterConfig) -> bool {
    let total = ledger.closed_trades.len();

    if total <= config.min_closed_trades {
        return false;
    }

    let wins = ledger
        .closed_trades
        .iter()
        .filter(|t| t.realized_pnl_usd > Decimal::ZERO)
        .count();
    if wins.saturating_mul(100) <= total.saturating_mul(usize::from(config.min_win_rate_pct)) {
        return false;
    }

    let cutoff_unix = snapshot_at_unix
        .saturating_sub(i64::from(config.active_window_days).saturating_mul(86_400));
    if !ledger
        .closed_trades
        .iter()
        .any(|t| t.opened_at_unix >= cutoff_unix)
    {
        return false;
    }

    // Only count trades where closed_at_unix > opened_at_unix (guards against
    // data artifacts where settlement and entry share the same timestamp).
    let (winning_count, total_hold_secs) = ledger
        .closed_trades
        .iter()
        .filter(|t| t.realized_pnl_usd > Decimal::ZERO && t.closed_at_unix > t.opened_at_unix)
        .fold((0u64, 0u64), |(n, sum), t| {
            let hold = u64::try_from(t.closed_at_unix - t.opened_at_unix).unwrap_or(0);
            (n + 1, sum.saturating_add(hold))
        });
    if winning_count > 0 {
        let max_secs = u64::from(config.max_avg_hours_to_resolution)
            .saturating_mul(3_600)
            .saturating_mul(winning_count);
        if total_hold_secs >= max_secs {
            return false;
        }
    }

    true
}

/// Win rate expressed as basis points (0–10_000) for use as `leader_score_bps`.
///
/// # Precondition
/// Caller must guarantee `total > 0`; returns 0 if `total == 0`.
pub fn win_rate_bps(wins: usize, total: usize) -> i32 {
    if total == 0 {
        return 0;
    }
    let bps = wins.saturating_mul(10_000) / total;
    i32::try_from(bps.min(10_000)).unwrap_or(i32::MAX)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use pe_core_types::{
        ContractQty, MarketId, OutcomeId, Price, ReconstructionQuality, Side, SourceTradeId,
        VenueMarketId, WalletAddress,
    };
    use pe_trader_index::ledger::{ClosedTrade, TraderLedger};
    use rust_decimal_macros::dec;

    const BASE_TS: i64 = 1_700_000_000;
    const SNAP: i64 = BASE_TS + 86_400; // 1 day after BASE_TS

    fn make_trade(pnl: rust_decimal::Decimal, opened_at: i64, hold_secs: i64) -> ClosedTrade {
        ClosedTrade {
            market_id: MarketId(VenueMarketId("0xcond".to_owned())),
            outcome_id: OutcomeId(0),
            side: Side::Buy,
            entry_price: Price::new(dec!(0.40)).unwrap(),
            exit_price: Price::new(dec!(0.60)).unwrap(),
            contracts: ContractQty(10),
            hold_duration_seconds: u64::try_from(hold_secs).unwrap_or(0),
            realized_pnl_usd: pnl,
            opened_at_unix: opened_at,
            closed_at_unix: opened_at + hold_secs,
            source_trade_ids: vec![SourceTradeId("0xtx".to_owned())],
        }
    }

    fn make_ledger(trades: Vec<ClosedTrade>) -> TraderLedger {
        TraderLedger {
            wallet: WalletAddress::from_hex("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap(),
            reconstruction_quality: ReconstructionQuality::new(80).unwrap(),
            closed_trades: trades,
            open_positions: vec![],
            audit_window_days: 90,
        }
    }

    /// 16 wins with recent activity and short avg hold — passes all 4 conditions.
    #[test]
    fn passes_all_four_conditions() {
        let trades = (0..16)
            .map(|_| make_trade(dec!(2.00), BASE_TS, 7_200)) // 2h hold, within SNAP's 30-day window
            .collect();
        let ledger = make_ledger(trades);
        assert!(passes_filter(&ledger, SNAP, &FilterConfig::default()));
    }

    /// Exactly 15 trades — not strictly more than 15 → fails condition 1.
    #[test]
    fn fails_insufficient_trades() {
        let trades = (0..15)
            .map(|_| make_trade(dec!(2.00), BASE_TS, 7_200))
            .collect();
        let ledger = make_ledger(trades);
        assert!(!passes_filter(&ledger, SNAP, &FilterConfig::default()));
    }

    /// 16 trades, 14 wins = 87.5% < 95% → fails condition 2.
    #[test]
    fn fails_low_win_rate() {
        let mut trades: Vec<ClosedTrade> = (0..14)
            .map(|_| make_trade(dec!(2.00), BASE_TS, 7_200))
            .collect();
        trades.extend((0..2).map(|_| make_trade(dec!(-1.00), BASE_TS, 7_200)));
        let ledger = make_ledger(trades);
        assert!(!passes_filter(&ledger, SNAP, &FilterConfig::default()));
    }

    /// 16 wins but last trade was 31 days before snapshot → fails condition 3.
    #[test]
    fn fails_not_recently_active() {
        let stale = SNAP - 31 * 86_400;
        let trades = (0..16)
            .map(|_| make_trade(dec!(2.00), stale, 7_200))
            .collect();
        let ledger = make_ledger(trades);
        assert!(!passes_filter(&ledger, SNAP, &FilterConfig::default()));
    }

    /// 16 wins each with 73h hold → avg = 73h ≥ 72h limit → fails condition 4.
    #[test]
    fn fails_avg_hold_too_long() {
        let trades = (0..16)
            .map(|_| make_trade(dec!(2.00), BASE_TS, 73 * 3_600))
            .collect();
        let ledger = make_ledger(trades);
        assert!(!passes_filter(&ledger, SNAP, &FilterConfig::default()));
    }

    /// 71h59m59s avg hold — just under the 72h limit → passes condition 4.
    #[test]
    fn passes_exactly_at_avg_hold_boundary() {
        let trades = (0..16)
            .map(|_| make_trade(dec!(2.00), BASE_TS, 72 * 3_600 - 1))
            .collect();
        let ledger = make_ledger(trades);
        assert!(passes_filter(&ledger, SNAP, &FilterConfig::default()));
    }

    #[test]
    fn win_rate_bps_computation() {
        assert_eq!(win_rate_bps(9, 10), 9_000);
        assert_eq!(win_rate_bps(0, 10), 0);
        assert_eq!(win_rate_bps(10, 10), 10_000);
        assert_eq!(win_rate_bps(0, 0), 0);
    }
}
