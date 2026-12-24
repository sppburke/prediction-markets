use serde::{Deserialize, Serialize};

/// Reasons a trade can be blocked by the risk engine.
///
/// Concentration is evaluated per wallet. `PerTradeSizeExceeded` covers the
/// applicable trade-size limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum RiskBlock {
    /// Proposed trade plus existing leader exposure exceeds the applicable leader cap.
    LeaderConcentrationExceeded,
    /// Proposed trade plus existing market exposure exceeds the applicable market cap.
    MarketConcentrationExceeded,
    /// Proposed trade plus existing family exposure exceeds the applicable family cap.
    FamilyConcentrationExceeded,
    /// The trade would exceed the applicable total copy exposure or canary open-exposure cap.
    TotalCopyExposureExceeded,
    /// Intraday PnL has hit or breached the -200 bps drawdown stop.
    IntradayDrawdownStop,
    /// Rolling 7-day PnL has hit or breached the -600 bps drawdown stop.
    Rolling7dDrawdownStop,
    /// Absolute PnL has reached or breached the recorded drawdown policy's kill-switch threshold.
    KillSwitchDrawdown,
    /// The service-owned copy-latency kill switch is active.
    CopyLatencyKillSwitch,
    /// The proposal exceeds the snapshot's resolved `per_trade_cap_bps` or a canary
    /// proportional or absolute debit limit. Production cap policy is defined in
    /// `docs/19-WINNER-FOLLOW-STRATEGY.md`.
    PerTradeSizeExceeded,
    /// Resolver evidence is absent, stale, ambiguous, deferred, or mismatched.
    ResolverNotTradable,
    /// Deposit-wallet balances, orders, trades, positions, or allowance are stale.
    AccountStateStale,
    /// Venue reconciliation has not completed successfully within its freshness budget.
    VenueReconciliationStale,
    /// Same-egress jurisdiction evidence is stale, blocked, or disagrees with the authority.
    JurisdictionBlocked,
    /// Authenticated CLOB account is in close-only mode or the observation is stale.
    ClosedOnly,
    /// A nonterminal reservation already owns the one allowed in-flight slot.
    PendingReservation,
    /// Allowance exceeds the campaign cap, falls below the proposed debit or names another spender.
    AllowanceExceeded,
    /// Canary bankroll is zero or the exact debit cannot be expressed safely.
    InvalidCanaryBankroll,
    /// Organic requests require leader exposure; probes must not fabricate it.
    OriginInputsInvalid,
}
