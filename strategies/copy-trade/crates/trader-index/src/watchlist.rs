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
    pub wallet: WalletAddress,
    pub tier: WatchlistTier,
    /// Ranking signal in basis points: the scaled latency-shift t-statistic of the published
    /// ranking, or the win rate in a bootstrap watchlist.
    pub leader_score_bps: BasisPoints,
    /// Lower confidence bound of the daily return (basis points). Current producers write 0.
    pub lcb_5pct_bps: BasisPoints,
    /// Kelly probability input in basis points (0–10,000): imported service rows use the
    /// repriced-position hit rate (defaulting to zero when unavailable), and bootstrap
    /// watchlists use the empirical win rate.
    pub win_rate_bps: BasisPoints,
    /// Number of closed trades observed within the eligibility window.
    pub closed_trades_in_window: u32,
    /// Minimum contributing ledger quality (imported service rows use 100).
    pub reconstruction_quality: ReconstructionQuality,
}

/// Snapshot of the current ranked watchlist.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Watchlist {
    /// Entries sorted descending by `leader_score_bps`, with active entries before
    /// incubator entries within each score band.
    pub entries: Vec<WatchlistEntry>,
    /// Timestamp at which the source snapshot was taken.
    pub snapshot_at: SourceTimestamp,
    /// Count of entries with `tier == Active`.
    pub active_count: usize,
    /// Count of entries with `tier == Incubator`.
    pub incubator_count: usize,
}
