//! Output types produced by the ledger reconstruction engine.

use pe_core_types::{
    ContractQty, MarketId, OutcomeId, Price, ReconstructionQuality, Side, SourceTradeId,
    WalletAddress,
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};

/// One matched FIFO lot from an opening fill and a closing fill, possibly partial.
///
/// `realized_pnl_usd = (exit_price − entry_price) × contracts` on a $1 face-value basis.
/// For shorts, the stored price fields represent the closing buy and opening sell respectively.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ClosedTrade {
    pub market_id: MarketId,
    pub outcome_id: OutcomeId,
    /// Side on which the position was opened (entry side).
    pub side: Side,
    pub entry_price: Price,
    pub exit_price: Price,
    pub contracts: ContractQty,
    pub hold_duration_seconds: u64,
    pub realized_pnl_usd: Decimal,
    /// Unix timestamp of the entry fill (seconds since epoch, UTC).
    pub opened_at_unix: i64,
    /// Unix timestamp of the closing fill (seconds since epoch, UTC).
    pub closed_at_unix: i64,
    /// Source trade IDs contributing to this closed trade (entry ids first, then exit ids).
    pub source_trade_ids: Vec<SourceTradeId>,
}

/// Remaining unmatched quantities aggregated by market, outcome and opening side.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct OpenPosition {
    pub market_id: MarketId,
    pub outcome_id: OutcomeId,
    /// Side on which the position was opened.
    pub side: Side,
    /// Entry price weighted by remaining contract quantity after FIFO matching.
    pub avg_entry_price: Price,
    pub contracts: ContractQty,
    pub source_trade_ids: Vec<SourceTradeId>,
}

/// Reconstructed trade history and open positions for a single wallet.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct TraderLedger {
    pub wallet: WalletAddress,
    /// 0–100: fraction of entry contracts that were matched to exit fills.
    /// The walk-forward ranker excludes wallets below `RankerConfig::min_reconstruction_quality`
    /// before evaluating either watchlist tier.
    pub reconstruction_quality: ReconstructionQuality,
    pub closed_trades: Vec<ClosedTrade>,
    pub open_positions: Vec<OpenPosition>,
    pub audit_window_days: u32,
}
