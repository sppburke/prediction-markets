//! Configuration for ledger reconstruction and walk-forward ranking.
//!
//! The walk-forward ranker has local defaults distinct from the service's watchlist policy.

/// Ledger quality and wallet-freshness thresholds for consumers of reconstructed histories.
#[derive(Debug, Clone)]
pub struct LedgerConfig {
    /// Research-only quality threshold, default 60. Watchlist eligibility is controlled
    /// separately by `RankerConfig::min_reconstruction_quality`.
    pub research_only_quality_threshold: u8,
    /// Maximum closed trades for a wallet to still be considered "fresh".
    /// The default inclusive maximum is two closed trades.
    pub fresh_wallet_max_closed_trades: u32,
}

impl Default for LedgerConfig {
    fn default() -> Self {
        Self {
            research_only_quality_threshold: 60,
            fresh_wallet_max_closed_trades: 2,
        }
    }
}

/// Configuration for [`build_watchlist`].
///
/// The eligibility windows and minimum counts follow `docs/_GLOSSARY.md`. Capacity is local to this ranker.
///
/// [`build_watchlist`]: crate::ranker::build_watchlist
#[derive(Debug, Clone)]
pub struct RankerConfig {
    /// Number of calendar days in the active-tier look-back window.
    /// Default: 180 (`active_window_days` in `_GLOSSARY.md`).
    pub active_window_days: u32,
    /// Minimum closed trades in window for active-tier eligibility.
    /// Default: 15 (`active_min_closed_trades` in `_GLOSSARY.md`).
    /// Active eligibility also requires a positive lower confidence bound.
    pub active_min_closed_trades: u32,
    /// Minimum distinct markets traded for active-tier eligibility.
    /// Default: 1 (`active_min_distinct_markets` in `_GLOSSARY.md`).
    /// A single-market specialist can qualify if the trade-count and confidence gates pass.
    pub active_min_distinct_markets: u32,
    /// Number of calendar days in the incubator-tier look-back window.
    /// Default: 90 (`incubator_window_days` in `_GLOSSARY.md`).
    pub incubator_window_days: u32,
    /// Minimum closed trades in window for incubator-tier eligibility.
    /// Default: 5 (`incubator_min_closed_trades` in `_GLOSSARY.md`).
    /// Reconstruction quality is checked separately before tier eligibility.
    pub incubator_min_closed_trades: u32,
    /// Minimum distinct markets traded for incubator-tier eligibility.
    /// Default: 1 (`incubator_min_distinct_markets` in `_GLOSSARY.md`).
    /// A single market can satisfy this gate at the default threshold.
    pub incubator_min_distinct_markets: u32,
    /// Maximum active wallets in the walk-forward watchlist, default 100.
    /// Zero truncates this tier to zero entries.
    pub active_watchlist_size: usize,
    /// Maximum incubator candidates in the watchlist.
    /// Default: 250 (`incubator_watchlist_size` in `_GLOSSARY.md`).
    pub incubator_watchlist_size: usize,
    /// Minimum `reconstruction_quality` (0–100) for any watchlist entry.
    /// Entries below this threshold are excluded even if they pass trade/market counts.
    /// The walk-forward ranker's default minimum quality is 60.
    pub min_reconstruction_quality: u8,
}

impl Default for RankerConfig {
    fn default() -> Self {
        Self {
            active_window_days: 180,
            active_min_closed_trades: 15,
            active_min_distinct_markets: 1,
            incubator_window_days: 90,
            incubator_min_closed_trades: 5,
            incubator_min_distinct_markets: 1,
            active_watchlist_size: 100,
            incubator_watchlist_size: 250,
            min_reconstruction_quality: 60,
        }
    }
}
