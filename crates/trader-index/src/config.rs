//! Configuration for ledger reconstruction.

/// Ledger quality and wallet-freshness thresholds for consumers of reconstructed histories.
#[derive(Debug, Clone)]
pub struct LedgerConfig {
    /// Research-only quality threshold, default 60.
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
