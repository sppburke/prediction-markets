//! Append-only framed event log with BLAKE3 hash chain and zstd compression.
//!
//! # Wire format
//!
//! File header (5 bytes, written once at offset 0):
//! ```text
//! MAGIC = b"EDGE"  (4 bytes)
//! VER   = 0x01     (1 byte)
//! ```
//!
//! Each frame:
//! ```text
//! LEN   (u32, little-endian) — byte count of the following zstd block
//! ZSTD  (LEN bytes)          — zstd-compressed JSON of EventEnvelope
//! CRC32 (u32, little-endian) — CRC32 of the zstd block bytes
//! ```
//!
//! CRC32 is checked before BLAKE3; it catches bit-flips cheaply.
//! Hashing operates on uncompressed bytes so the chain is independent of zstd version or level.
//!
//! # Hash chain
//!
//! For each envelope:
//! - `raw_payload_hash = blake3(payload)`
//! - `canonical_bytes  = JCS-style JSON of all envelope fields except `this_hash` and `payload`
//! - `this_hash        = blake3(prev_hash || canonical_bytes || payload)`
//! - First frame: `prev_hash = [0u8; 32]`
//!
//! # Durability
//!
//! `Writer::append` writes the frame but does not fsync per append (for throughput). Call
//! `Writer::sync()` at commit boundaries. `Drop` attempts `sync()` only on an unpoisoned writer.

pub mod envelope;
pub mod error;
pub mod feed;
mod frame;
pub use frame::HEADER_LEN;
pub mod reader;
pub mod receipt;
pub mod retention;
pub mod scanner;
pub mod writer;

pub use envelope::{ContentType, EnvelopeIn, EventEnvelope};
pub use error::{LogError, PoisonReason};
pub use feed::{FeedArchiveIter, FeedArchiveWriter, feed_directory, feed_path};
pub use reader::Reader;
pub use receipt::{RECEIPT_RECORD_LEN, ReceiptRecord};
pub use retention::{
    FeedEntry, RetentionAuthority, RetentionBoundary, RetentionError, RetentionPin,
    RetentionWriteError, StagedRetention, TailBinding, retention_path,
};
pub use scanner::{IncompleteTail, LogTailBinding, ScanOutcome, Scanner};
pub use writer::{AppendReceipt, CheckpointPrefix, CheckpointVerification, Writer};
#[cfg(feature = "scan-metrics")]
pub mod scan_metrics;

/// Run synchronous I/O and its lock waits outside multi-thread runtime workers.
pub fn run_blocking<T>(f: impl FnOnce() -> T) -> T {
    if tokio::runtime::Handle::try_current()
        .is_ok_and(|handle| handle.runtime_flavor() == tokio::runtime::RuntimeFlavor::MultiThread)
    {
        tokio::task::block_in_place(f)
    } else {
        f()
    }
}
