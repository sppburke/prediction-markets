//! Watchlist types.

use pe_core_types::{BasisPoints, ReconstructionQuality, SourceTimestamp, WalletAddress};
use serde::{Deserialize, Serialize};

/// Tier assignment for a [`WatchlistEntry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum WatchlistTier {
    /// Passed active-tier eligibility gates; eligible for live copy.
    Active,
    /// Passed incubator-tier gates; under observation, not yet copy-eligible.
    Incubator,
}

/// A single ranked entry in the watchlist.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WatchlistEntry {
    /// Wallet address.
    pub wallet: WalletAddress,
    pub tier: WatchlistTier,
    /// Ranking signal in basis points: the scaled latency-shift t-statistic of the published
    /// ranking, or the win rate in a bootstrap watchlist.
    pub leader_score_bps: BasisPoints,
    /// Lower confidence bound of the daily return (basis points). Current producers write 0.
    pub lcb_5pct_bps: BasisPoints,
    /// Empirical win rate: wins / closed_trades within the eligibility window (basis points, 0–10 000).
    /// Used as Kelly input `p`. Honest zero sentinel when no trade data is available.
    pub win_rate_bps: BasisPoints,
    /// Number of closed trades observed within the eligibility window.
    pub closed_trades_in_window: u32,
    /// Minimum reconstruction quality across all ledgers contributing to this entry.
    pub reconstruction_quality: ReconstructionQuality,
}

/// Snapshot of the current ranked watchlist.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Watchlist {
    /// Entries sorted descending by `leader_score_bps`.
    /// Active entries appear before incubator entries within each score band.
    pub entries: Vec<WatchlistEntry>,
    /// Timestamp at which the source snapshot was taken.
    pub snapshot_at: SourceTimestamp,
    /// Count of entries with `tier == Active`.
    pub active_count: usize,
    /// Count of entries with `tier == Incubator`.
    pub incubator_count: usize,
}
