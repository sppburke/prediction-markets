//! `pe-trader-index` — wallet-level ledger reconstruction and the watchlist types.
//!
//! Reconstructs trade histories from raw public event snapshots and produces
//! [`TraderLedger`] records.
//!
//! # Architecture constraints
//! - All modules are pure: NO I/O, NO network, NO async.
//! - `float_arithmetic = "deny"` — all numeric operations use [`rust_decimal::Decimal`]
//!   or integers.
//! - No `unwrap`/`expect`/`panic!` in production code.
//! - No raw `f64`.

pub mod config;
pub mod error;
pub mod ledger;
pub mod reconstruction;
pub mod score;
pub mod snapshot;
pub mod watchlist;

pub use config::LedgerConfig;
pub use error::TraderIndexError;
pub use ledger::{ClosedTrade, OpenPosition, TraderLedger};
pub use reconstruction::build_trader_ledgers;
pub use snapshot::{RawTrade, TradeSnapshot};
pub use watchlist::{Watchlist, WatchlistEntry, WatchlistTier};
