//! Input snapshot types consumed by [`classify_trade`].
//!
//! [`classify_trade`]: crate::classifier::classify_trade

use std::collections::HashMap;

use pe_core_types::{
    MarketId, MarketOutcomeId, OutcomeId, Price, ShareAmount, Side, SourceTradeId, WalletAddress,
};
use serde::{Deserialize, Serialize};
use time::OffsetDateTime;

/// Transport a trade observation arrived on. The copy-budget admission
/// rule and the split health surfaces key on this: in websocket-primary mode an
/// observation from either source older than the calibrated copy budget is
/// admitted for bookkeeping but stages no copy, and the disposition
/// records which transport carried it; websocket observations are the primary
/// low-latency path. Serde-defaulted to `RestPoll` so fixtures and recordings
/// from before the field existed replay unchanged.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TradeProvenance {
    /// Observed by the REST activity poller, including the `/v2/activity` fallback.
    #[default]
    RestPoll,
    /// Observed on the live-data activity websocket (primary push path).
    ActivityWs,
}

/// A freshly observed trade from a leader wallet to be classified.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IncomingTrade {
    pub wallet: WalletAddress,
    pub market_id: MarketId,
    pub outcome_id: OutcomeId,
    pub side: Side,
    pub price: Price,
    /// Exact six-decimal leader share amount, including fractional shares.
    /// The field name preserves wire compatibility with version-one frames.
    pub contracts: ShareAmount,
    #[serde(with = "time::serde::rfc3339")]
    pub observed_at: OffsetDateTime,
    #[serde(with = "time::serde::rfc3339")]
    pub received_at: OffsetDateTime,
    pub source_trade_id: SourceTradeId,
    /// Venue transaction hash retained separately from the v2 `g2:` identity.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transaction_hash: Option<String>,
    /// Which transport observed this trade. Defaults to `RestPoll` for older recordings.
    #[serde(default)]
    pub provenance: TradeProvenance,
}

/// Net contract exposure on each side for one `(market, outcome)` bucket.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PositionState {
    /// Exact unmatched Buy (long) shares.
    pub long_contracts: ShareAmount,
    /// Exact unmatched Sell (short) shares.
    pub short_contracts: ShareAmount,
}

/// Current open positions for a single wallet across all `(market, outcome)` buckets.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct PositionSnapshot {
    pub wallet: WalletAddress,
    pub positions: HashMap<MarketOutcomeId, PositionState>,
}
