//! Output types for the walk-forward ranker.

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
    /// Producer-defined ranking score. The walk-forward ranker uses the unadjusted LCB,
    /// while imported ranking rows use a scaled latency-shift statistic.
    pub leader_score_bps: BasisPoints,
    /// Lower confidence bound on mean daily return in basis points. Imported service rows use zero.
    pub lcb_5pct_bps: BasisPoints,
    /// Kelly probability input in basis points (0–10,000). The walk-forward ranker uses
    /// wins per closed trade. Imported service rows use the repriced-position hit rate,
    /// defaulting to zero when unavailable.
    pub win_rate_bps: BasisPoints,
    /// Number of closed trades observed within the eligibility window.
    pub closed_trades_in_window: u32,
    /// Minimum contributing ledger quality for walk-forward entries. Imported service rows use 100.
    pub reconstruction_quality: ReconstructionQuality,
}

/// Snapshot of the current ranked watchlist.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Watchlist {
    /// The walk-forward ranker places all active entries before incubator entries,
    /// with descending `leader_score_bps` within each tier.
    pub entries: Vec<WatchlistEntry>,
    /// Timestamp at which the source snapshot was taken.
    pub snapshot_at: SourceTimestamp,
    /// Count of entries with `tier == Active`.
    pub active_count: usize,
    /// Count of entries with `tier == Incubator`.
    pub incubator_count: usize,
}
