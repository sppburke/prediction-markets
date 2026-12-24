//! P&L ledger, resolution ingestion, and portfolio-view types for the paper copy-trader.
//!
//! - [`resolution`] — [`ResolutionStore`]: in-memory map backed by the `settled_markets` SQLite table.
//! - [`pnl`] — [`PnlLedger`] reads paper-state and derives a [`PortfolioSnapshot`] using resolutions.
//! - [`valuation`] — Pure [`value_portfolio`]: realized/unrealized split + per-trade marks.
//! - [`dashboard`] — [`PortfolioSnapshot`] and [`TradeView`] for portfolio reports and trade JSON.

pub mod dashboard;
pub mod pnl;
pub mod resolution;
pub mod valuation;

pub use dashboard::{PortfolioSnapshot, TradeView};
pub use pnl::{PnlError, PnlLedger};
pub use resolution::{ResolutionStore, ResolutionStoreError, SettlementInfo};
pub use valuation::{FillOutcome, TradeValuation, ValuationOutput, realized_edge, value_portfolio};
