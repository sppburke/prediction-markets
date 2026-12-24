//! Durable source-log checkpoint artifacts and their cross-process publication authority.
//!
//! Source-log verification and candidate serialization precede the persistent checkpoint lock. A
//! serialized candidate keeps its authority and capture time through every publication retry.

pub(crate) mod retention;
mod runtime;
#[cfg(feature = "scenario")]
pub use retention::RetentionHooks;
pub use retention::{
    RetentionCommitOutcome, RetentionCommitRequest, RetentionContext, RetentionDatabaseInputs,
    SOURCE_RETENTION_ADVANCE_SECS, SOURCE_RETENTION_BUFFER_SECS,
};
pub use runtime::{
    CHECKPOINT_PUBLISH_SECS, CHECKPOINT_RETRY_SECS, CheckpointJobSlot, SourceCheckpointOwner,
};
#[cfg(feature = "scenario")]
pub use runtime::{CheckpointOwnerHooks, cli_owner_hooks};

use std::fs::{File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::time::{Instant, SystemTime, UNIX_EPOCH};

use pe_event_log::{LogTailBinding, RECEIPT_RECORD_LEN, ReceiptRecord, RetentionAuthority};
use serde::{Deserialize, Serialize, de::IgnoredAny};
use thiserror::Error;
use tracing::info;

use crate::risk_inputs::{SourceFrameMetadata, SourceReceiptIndex, SourceReceiptIndexStaging};
use crate::source_log_boot::ACTIVITY_REDUCER_VERSION;
use crate::trade_poller::{ActivityCandidates, DailyBoundaryCandidates};

pub(crate) const CHECKPOINT_HEADER_LEN: usize = 65;

#[derive(Serialize, Deserialize)]
pub(crate) struct CheckpointData {
    pub(crate) format_version: u32,
    pub(crate) scanner_version: u32,
    pub(crate) reducer_version: u32,
    pub(crate) financial_era: bool,
    pub(crate) activation: LogTailBinding,
    pub(crate) tail: LogTailBinding,
    pub(crate) prefix_blake3: String,
    #[serde(default)]
    pub(crate) generation: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) receipt_count: Option<usize>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(crate) receipts: Vec<SourceFrameMetadata>,
    pub(crate) activity: ActivityCandidates,
    pub(crate) daily_boundary: Option<DailyBoundaryCandidates>,
}

/// The checksum identifies the exact artifact checked by a preparation, even when reducer maps
/// serialize in different orders at the same tail.
pub(crate) struct LoadedCheckpoint {
    pub(crate) retention_epoch: u64,
    pub(crate) data: CheckpointData,
    pub(crate) checksum: [u8; 64],
    pub(crate) staging: SourceReceiptIndexStaging,
}

#[derive(Deserialize)]
struct HeaderView {
    format_version: u32,
    scanner_version: u32,
    reducer_version: u32,
    financial_era: bool,
    activation: LogTailBinding,
    tail: LogTailBinding,
    prefix_blake3: String,
    #[serde(default)]
    retention_epoch: u64,
    #[serde(default, rename = "generation")]
    _generation: u64,
    receipt_count: Option<usize>,
    receipts: Option<Vec<SourceFrameMetadata>>,
    // Publication must not allocate the reducer projections.
    #[serde(rename = "activity")]
    _activity: IgnoredAny,
    daily_boundary: Option<IgnoredAny>,
}

enum ArtifactCheck {
    Absent,
    Invalid,
    Inapplicable,
    InvalidReceipts,
    Valid(Box<HeaderView>),
}

/// The checkpoint uses the boot loader's `.boot-checkpoint` suffix for compatibility.
#[must_use]
pub fn checkpoint_path(source_log: &Path) -> PathBuf {
    suffixed(source_log, ".boot-checkpoint")
}

/// The receipt sidecar companion of the source-log checkpoint manifest.
#[must_use]
pub fn receipts_path(source_log: &Path) -> PathBuf {
    suffixed(&checkpoint_path(source_log), ".receipts")
}

fn receipt_position(count: usize) -> io::Result<u64> {
    u64::try_from(count)
        .ok()
        .and_then(|count| count.checked_mul(RECEIPT_RECORD_LEN))
        .ok_or_else(|| io::Error::other("checkpoint receipt position overflow"))
}

fn encode_record(frame: &SourceFrameMetadata) -> [u8; 80] {
    ReceiptRecord {
        receipt: frame.receipt,
        received_millis: frame.received_millis,
        byte_offset: frame.byte_offset,
    }
    .encode()
}

fn read_record(reader: &mut impl Read, sequence: usize) -> io::Result<SourceFrameMetadata> {
    let record = ReceiptRecord::read(
        reader,
        pe_core_types::EventSeq(u64::try_from(sequence).map_err(io::Error::other)?),
    )?;
    Ok(SourceFrameMetadata {
        receipt: record.receipt,
        received_millis: record.received_millis,
        byte_offset: record.byte_offset,
    })
}

/// Read-only audit summary of the receipt sidecar below `walk`: the walk record's hash and the newest receive
/// time among the records not in `kept`. Every record read is checksum-verified.
pub fn lacked_receipt_coverage(
    source_log: &Path,
    walk: usize,
    kept: &std::collections::BTreeSet<usize>,
) -> io::Result<(blake3::Hash, Option<i64>)> {
    let mut reader = BufReader::new(File::open(receipts_path(source_log))?);
    let mut newest = None;
    for sequence in 0..walk {
        let record = read_record(&mut reader, sequence)?;
        if !kept.contains(&sequence) {
            newest = newest.max(Some(record.received_millis));
        }
    }
    Ok((read_record(&mut reader, walk)?.receipt.this_hash, newest))
}

fn restore_receipts(
    path: &Path,
    count: usize,
    tail: &LogTailBinding,
) -> io::Result<SourceReceiptIndexStaging> {
    let file = File::open(receipts_path(path))?;
    if file.metadata()?.len() < receipt_position(count)? {
        return Err(io::Error::other("checkpoint receipt sidecar is truncated"));
    }
    let mut reader = BufReader::new(file);
    let mut staging = SourceReceiptIndex::staging(path).map_err(io::Error::other)?;
    for sequence in 0..count {
        staging
            .restore_record(read_record(&mut reader, sequence)?, tail)
            .map_err(io::Error::other)?;
    }
    staging
        .validate_checkpoint(tail)
        .map_err(io::Error::other)?;
    Ok(staging)
}

fn suffixed(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_owned();
    value.push(suffix);
    PathBuf::from(value)
}

fn record_path(source_log: &Path) -> PathBuf {
    suffixed(&checkpoint_path(source_log), ".invalidation")
}

/// Durable authority for all verification started under one generation.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct InvalidationRecord {
    pub generation: u64,
    pub active: bool,
    #[serde(default, skip_serializing_if = "is_false")]
    pub retention_fence: bool,
}

fn is_false(value: &bool) -> bool {
    !value
}

/// Undecodable records are quarantines, never an absent or inactive record.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Authority {
    Readable(InvalidationRecord),
    Unreadable,
}

impl Authority {
    #[must_use]
    pub fn generation(self) -> Option<u64> {
        match self {
            Self::Readable(record) => Some(record.generation),
            Self::Unreadable => None,
        }
    }

    #[must_use]
    pub fn permits_checkpoint(self) -> bool {
        matches!(
            self,
            Self::Readable(InvalidationRecord { active: false, .. })
        )
    }
}

/// Read before hashing or walking. A non-NotFound I/O error is never treated as generation zero.
pub fn read_authority(source_log: &Path) -> io::Result<Authority> {
    match std::fs::read(record_path(source_log)) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)
            .map(Authority::Readable)
            .unwrap_or(Authority::Unreadable)),
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            Ok(Authority::Readable(InvalidationRecord::default()))
        }
        Err(error) => Err(error),
    }
}

/// Install the old-reader fence at service boot, before any listener or producer starts.
/// Staged preparation deliberately never calls this function.
pub fn install_retention_fence(source_log: &Path) -> Result<(), InvalidationError> {
    let _lock = CheckpointLock::acquire(source_log).map_err(InvalidationError::QuarantineFailed)?;
    let Authority::Readable(mut record) =
        read_authority(source_log).map_err(InvalidationError::QuarantineFailed)?
    else {
        return Err(InvalidationError::QuarantineFailed(io::Error::other(
            "invalidation record unreadable; quiesced recovery required",
        )));
    };
    record.retention_fence = true;
    let bytes = record_bytes(record).map_err(InvalidationError::QuarantineFailed)?;
    DurableFinalization
        .record_write(&record_path(source_log), &bytes)
        .map_err(InvalidationError::QuarantineFailed)
}

pub(crate) fn retention_epoch(source_log: &Path) -> io::Result<u64> {
    Ok(RetentionAuthority::load(source_log)
        .map_err(io::Error::other)?
        .map_or(0, |authority| authority.epoch))
}

pub(crate) struct CheckpointLock {
    _file: File,
}

impl CheckpointLock {
    pub(crate) fn acquire(source_log: &Path) -> io::Result<Self> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .open(suffixed(&checkpoint_path(source_log), ".lock"))?;
        fs2::FileExt::lock_exclusive(&file)?;
        Ok(Self { _file: file })
    }
}

// The loader and publisher share checksum, header, and applicability checks. Only the
// loader decodes reducer bodies and checks for the current reducer or compatible version 2.
fn check_artifact(
    path: &Path,
    activation: &LogTailBinding,
    financial_era: bool,
) -> io::Result<(ArtifactCheck, Vec<u8>)> {
    let bytes = match std::fs::read(checkpoint_path(path)) {
        Ok(bytes) => bytes,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok((ArtifactCheck::Absent, Vec::new()));
        }
        Err(error) => return Err(error),
    };
    let Some(body) = bytes.get(CHECKPOINT_HEADER_LEN..) else {
        return Ok((ArtifactCheck::Invalid, bytes));
    };
    if bytes.get(..64) != Some(blake3::hash(body).to_hex().as_bytes()) || bytes[64] != b'\n' {
        return Ok((ArtifactCheck::Invalid, bytes));
    }
    let header: HeaderView = match serde_json::from_slice(body) {
        Ok(header) => header,
        Err(_) => return Ok((ArtifactCheck::Invalid, bytes)),
    };
    let file_len = std::fs::metadata(path)?.len();
    let receipts_valid = match header.format_version {
        1 => header.receipts.as_ref().is_some_and(|receipts| {
            SourceReceiptIndex::checkpoint_metadata_valid(path, receipts, &header.tail).is_ok()
        }),
        2 | 3 => {
            header.receipts.is_none()
                && header.receipt_count == tail_receipt_count(&header.tail).ok()
                && std::fs::canonicalize(path)? == header.tail.path
                && (header.receipt_count != Some(0)
                    || (header.tail.physical_tail == pe_event_log::HEADER_LEN
                        && header.tail.last_hash == blake3::Hash::from_bytes([0; 32])))
        }
        _ => false,
    };
    let epoch = retention_epoch(path)?;
    if header.retention_epoch != epoch
        || (header.format_version == 3) != (epoch > 0)
        || header.scanner_version != 1
        || header.financial_era != financial_era
        || header.activation != *activation
        || header.tail.path != activation.path
        || header.tail.physical_tail < activation.physical_tail
        || header.tail.physical_tail > file_len
        || header.tail.last_sequence < activation.last_sequence
        || (header.tail.physical_tail > activation.physical_tail
            && header.tail.last_sequence == activation.last_sequence)
        || header.daily_boundary.is_some() != financial_era
        || (header.tail.physical_tail == activation.physical_tail && header.tail != *activation)
    {
        return Ok((ArtifactCheck::Inapplicable, bytes));
    }
    if !receipts_valid {
        return Ok((
            if matches!(header.format_version, 2 | 3) {
                ArtifactCheck::InvalidReceipts
            } else {
                ArtifactCheck::Inapplicable
            },
            bytes,
        ));
    }
    Ok((ArtifactCheck::Valid(Box::new(header)), bytes))
}

pub(crate) fn load_checkpoint(
    path: &Path,
    activation: &LogTailBinding,
    financial_era: bool,
) -> Result<Option<LoadedCheckpoint>, InvalidationError> {
    load_with_finalization(path, activation, financial_era, &mut DurableFinalization)
}

fn load_with_finalization(
    path: &Path,
    activation: &LogTailBinding,
    financial_era: bool,
    finalization: &mut impl Finalization,
) -> Result<Option<LoadedCheckpoint>, InvalidationError> {
    let _lock = CheckpointLock::acquire(path)?;
    if !read_authority(path)?.permits_checkpoint() {
        return Ok(None);
    }
    let (check, bytes) = match check_artifact(path, activation, financial_era) {
        Ok(checked) => checked,
        Err(_) => return Ok(None),
    };
    let header = match check {
        ArtifactCheck::Valid(header) => header,
        ArtifactCheck::InvalidReceipts => {
            invalidate_locked(path, finalization)?;
            return Ok(None);
        }
        _ => return Ok(None),
    };
    // Reducer 2 (deployed format-1 artifacts) is accepted once so its recorded commitment
    // bindings can be hydrated into the current reducer representation.
    if header.reducer_version != 2 && header.reducer_version != ACTIVITY_REDUCER_VERSION {
        return Ok(None);
    }
    let retention_epoch = header.retention_epoch;
    drop(header);
    let mut data: CheckpointData = match serde_json::from_slice(&bytes[CHECKPOINT_HEADER_LEN..]) {
        Ok(data) => data,
        Err(_) => return Ok(None),
    };
    let mut checksum = bytes[..64].try_into().map_err(io::Error::other)?;
    let staging = if data.format_version == 1 {
        // Conversion is optional; after-rename failures keep the visible v2 receipt prefix.
        let frames = std::mem::take(&mut data.receipts);
        data.format_version = 2;
        data.generation = read_authority(path)?.generation().unwrap_or(0);
        data.receipt_count = Some(frames.len());
        let converted = serialize_manifest(&data, 0).map_err(io::Error::other)?;
        let conversion = write_receipts(path, 0, &frames, true, finalization)
            .and_then(|()| finalization.checkpoint_write(&checkpoint_path(path), &converted));
        if let Err(error) = conversion {
            tracing::warn!(%error, "source checkpoint v1 conversion deferred");
            if !read_authority(path)?.permits_checkpoint() {
                return Ok(None);
            }
            let installed = std::fs::read(checkpoint_path(path))?;
            if installed == bytes {
                data.format_version = 1;
                data.receipt_count = None;
            } else if installed == converted {
                // The next equal-candidate publication completes installation durability.
                checksum = converted[..64].try_into().map_err(io::Error::other)?;
            } else {
                return Ok(None);
            }
        } else {
            checksum = converted[..64].try_into().map_err(io::Error::other)?;
        }
        SourceReceiptIndex::restore_staging(path, frames, &data.tail).map_err(io::Error::other)?
    } else {
        match restore_receipts(path, data.receipt_count.unwrap_or(0), &data.tail) {
            Ok(staging) => staging,
            Err(error) => {
                tracing::warn!(%error, "source checkpoint receipts invalid; invalidating");
                invalidate_locked(path, finalization)?;
                return Ok(None);
            }
        }
    };
    Ok(Some(LoadedCheckpoint {
        retention_epoch,
        data,
        checksum,
        staging,
    }))
}

fn tail_receipt_count(tail: &LogTailBinding) -> io::Result<usize> {
    tail.last_sequence.map_or(Ok(0), |seq| {
        usize::try_from(seq.0)
            .ok()
            .and_then(|n| n.checked_add(1))
            .ok_or_else(|| io::Error::other("checkpoint receipt count overflow"))
    })
}

pub(crate) fn capture_start(
    activation: &LogTailBinding,
    financial_era: bool,
    count: usize,
) -> usize {
    match check_artifact(&activation.path, activation, financial_era) {
        Ok((ArtifactCheck::Valid(current), _)) if matches!(current.format_version, 2 | 3) => {
            current.receipt_count.unwrap_or(0).min(count)
        }
        _ => 0,
    }
}

/// A verified candidate serialized once; publication borrows it and never consumes its bytes.
/// Construct only from projections verified through `tail` under `authority_generation`.
pub struct SerializedCandidate {
    pub(crate) bytes: Vec<u8>,
    activation: LogTailBinding,
    financial_era: bool,
    tail: LogTailBinding,
    prefix_blake3: String,
    reducer_version: u32,
    authority_generation: u64,
    retention_epoch: u64,
    capture_unix_ms: u64,
    receipt_start: usize,
    receipt_count: usize,
    receipts: Vec<SourceFrameMetadata>,
}

pub(crate) fn serialize(
    mut data: CheckpointData,
    authority_generation: u64,
    capture_unix_ms: u64,
    retention_epoch: u64,
) -> Result<SerializedCandidate, serde_json::Error> {
    data.format_version = if retention_epoch == 0 {
        data.format_version
    } else {
        3
    };
    data.generation = authority_generation;
    let receipt_count = data.receipt_count.unwrap_or(data.receipts.len());
    let receipt_start = receipt_count.saturating_sub(data.receipts.len());
    let receipts = std::mem::take(&mut data.receipts);
    let encoded = serialize_manifest(&data, retention_epoch)?;
    Ok(SerializedCandidate {
        bytes: encoded,
        activation: data.activation,
        financial_era: data.financial_era,
        tail: data.tail,
        prefix_blake3: data.prefix_blake3,
        reducer_version: data.reducer_version,
        authority_generation,
        retention_epoch,
        capture_unix_ms,
        receipt_start,
        receipt_count,
        receipts,
    })
}

fn serialize_manifest(
    data: &CheckpointData,
    retention_epoch: u64,
) -> Result<Vec<u8>, serde_json::Error> {
    #[derive(Serialize)]
    struct Manifest<'a> {
        #[serde(flatten)]
        data: &'a CheckpointData,
        #[serde(skip_serializing_if = "is_zero")]
        retention_epoch: u64,
    }
    fn is_zero(value: &u64) -> bool {
        *value == 0
    }
    let mut encoded = vec![b'0'; CHECKPOINT_HEADER_LEN];
    encoded[64] = b'\n';
    serde_json::to_writer(
        &mut encoded,
        &Manifest {
            data,
            retention_epoch,
        },
    )?;
    let checksum = blake3::hash(&encoded[CHECKPOINT_HEADER_LEN..]).to_hex();
    encoded[..64].copy_from_slice(checksum.as_bytes());
    Ok(encoded)
}

/// Receipt of a durably installed checkpoint, including successful active-record clearance.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PublicationReceipt {
    pub tail: LogTailBinding,
    pub prefix_blake3: String,
    pub capture_unix_ms: u64,
    pub published_unix_ms: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum RefusalReason {
    #[error("unreadable invalidation record")]
    UnreadableRecord,
    #[error("current checkpoint has a newer reducer version")]
    NewerReducer,
    #[error("current checkpoint has a later tail")]
    LaterTail,
    #[error("checkpoint bindings conflict at the same offset")]
    ConflictingBinding,
    #[error("checkpoint prefix digests conflict at the same binding")]
    ConflictingPrefix,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum PublishOutcome {
    Published(PublicationReceipt),
    Refused(RefusalReason),
    GenerationChanged { candidate: u64, current: u64 },
    RetentionChanged { candidate: u64, current: u64 },
}

#[derive(Debug, Error)]
pub enum PublishError {
    #[error("source checkpoint publication I/O: {0}")]
    Io(#[from] io::Error),
}

#[derive(Debug, Error)]
pub enum InvalidationError {
    #[error("source checkpoint quarantine could not be made durable: {0}")]
    QuarantineFailed(#[source] io::Error),
    #[error("source checkpoint invalidation I/O: {0}")]
    Io(#[from] io::Error),
}

pub(crate) fn unix_ms() -> io::Result<u64> {
    let duration = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?;
    u64::try_from(duration.as_millis()).map_err(io::Error::other)
}

// Private finalization seam: ordinary builds always use the canonical writer; unit tests inject
// failures at protocol boundaries without adding a public testing API or another atomic writer.
trait Finalization {
    fn receipts_sync(&mut self, file: &File) -> io::Result<()> {
        file.sync_all()
    }
    fn receipts_remove(&mut self, path: &Path) -> io::Result<bool> {
        remove_if_present(path)
    }
    fn checkpoint_remove(&mut self, path: &Path) -> io::Result<bool> {
        remove_if_present(path)
    }
    fn receipts_trim(&mut self, file: &File, length: u64) -> io::Result<()> {
        file.set_len(length)
    }
    fn sync_directory(&mut self, target: &Path) -> io::Result<()> {
        sync_directory(target)
    }
    fn checkpoint_write(&mut self, target: &Path, bytes: &[u8]) -> io::Result<()> {
        crate::qualification::write_report(target, bytes)
    }
    fn record_write(&mut self, target: &Path, bytes: &[u8]) -> io::Result<()> {
        crate::qualification::write_report(target, bytes)
    }
}
struct DurableFinalization;
impl Finalization for DurableFinalization {}

fn write_receipts(
    path: &Path,
    start: usize,
    frames: &[SourceFrameMetadata],
    fresh: bool,
    finalization: &mut impl Finalization,
) -> io::Result<()> {
    let receipts = receipts_path(path);
    if fresh {
        remove_if_present(&receipts)?;
    }
    let mut file = OpenOptions::new()
        .write(true)
        .read(true)
        .create_new(fresh)
        .truncate(false)
        .open(receipts)?;
    let position = receipt_position(start)?;
    if file.metadata()?.len() < position {
        return Err(io::Error::other(
            "committed checkpoint receipts are missing",
        ));
    }
    file.seek(SeekFrom::Start(position))?;
    let mut writer = BufWriter::new(file);
    for (index, frame) in frames.iter().enumerate() {
        let sequence = start
            .checked_add(index)
            .ok_or_else(|| io::Error::other("checkpoint receipt sequence overflow"))?;
        if frame.receipt.sequence.0 != u64::try_from(sequence).map_err(io::Error::other)? {
            return Err(io::Error::other("checkpoint receipts are not dense"));
        }
        writer.write_all(&encode_record(frame))?;
    }
    writer.flush()?;
    finalization.receipts_sync(writer.get_ref())
}

fn installed_receipts_valid(path: &Path, current: &HeaderView) -> io::Result<bool> {
    let count = current.receipt_count.unwrap_or(0);
    let mut file = File::open(receipts_path(path))?;
    if file.metadata()?.len() < receipt_position(count)? {
        return Ok(false);
    }
    if count == 0 {
        return Ok(true);
    }
    file.seek(SeekFrom::Start(receipt_position(count - 1)?))?;
    let frame = read_record(&mut file, count - 1)?;
    Ok(Some(frame.receipt.sequence) == current.tail.last_sequence
        && frame.receipt.this_hash == current.tail.last_hash
        && frame.byte_offset.is_some_and(|offset| {
            offset >= pe_event_log::HEADER_LEN && offset < current.tail.physical_tail
        }))
}

fn sync_directory(target: &Path) -> io::Result<()> {
    let parent = target
        .parent()
        .filter(|path| !path.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    File::open(parent)?.sync_all()
}

fn remove_if_present(path: &Path) -> io::Result<bool> {
    match std::fs::remove_file(path) {
        Ok(()) => Ok(true),
        Err(error) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error),
    }
}

fn remove_own_temporaries(source_log: &Path) -> io::Result<()> {
    for target in [checkpoint_path(source_log), record_path(source_log)] {
        remove_if_present(&target.with_extension(format!("tmp.{}", std::process::id())))?;
    }
    Ok(())
}

/// Compare and atomically install these exact bytes. I/O failures are retryable with this same
/// candidate; generation changes are distinct from refusals that require a fresh candidate.
pub fn publish(
    candidate: &SerializedCandidate,
    attempt: u32,
) -> Result<PublishOutcome, PublishError> {
    publish_with_finalization(candidate, attempt, &mut DurableFinalization, unix_ms)
}

fn publish_with_finalization(
    candidate: &SerializedCandidate,
    attempt: u32,
    finalization: &mut impl Finalization,
    clock: impl FnOnce() -> io::Result<u64>,
) -> Result<PublishOutcome, PublishError> {
    let mut decision = "";
    let mut write_ms = 0;
    let result = (|| {
        let path = &candidate.tail.path;
        let _lock = CheckpointLock::acquire(path)?;
        remove_own_temporaries(path)?;
        let Authority::Readable(record) = read_authority(path)? else {
            return Ok(PublishOutcome::Refused(RefusalReason::UnreadableRecord));
        };
        if record.generation != candidate.authority_generation {
            return Ok(PublishOutcome::GenerationChanged {
                candidate: candidate.authority_generation,
                current: record.generation,
            });
        }
        let epoch = retention_epoch(path)?;
        if candidate.retention_epoch != epoch {
            return Ok(PublishOutcome::RetentionChanged {
                candidate: candidate.retention_epoch,
                current: epoch,
            });
        }
        let retention = RetentionAuthority::load(path).map_err(io::Error::other)?;
        if retention.is_some() {
            RetentionAuthority::sync_directory(path).map_err(io::Error::other)?;
        }
        let prefix_count = retained_receipt_count(retention.as_ref())?;
        if let Some(authority) = &retention {
            verify_receipts_prefix(path, authority)?;
        }
        let (check, bytes) = check_artifact(path, &candidate.activation, candidate.financial_era)?;
        drop(bytes);
        let mut installed_count = prefix_count;
        match check {
            ArtifactCheck::Absent => decision = "replace_absent",
            ArtifactCheck::Invalid => decision = "replace_invalid",
            ArtifactCheck::InvalidReceipts => decision = "replace_invalid_receipts",
            ArtifactCheck::Inapplicable => decision = "replace_inapplicable",
            ArtifactCheck::Valid(current) => {
                if current.retention_epoch > candidate.retention_epoch {
                    return Ok(PublishOutcome::RetentionChanged {
                        candidate: candidate.retention_epoch,
                        current: current.retention_epoch,
                    });
                }
                if current.retention_epoch < candidate.retention_epoch {
                    decision = "replace_older_epoch";
                } else if current.reducer_version > candidate.reducer_version {
                    return Ok(PublishOutcome::Refused(RefusalReason::NewerReducer));
                }
                if current.reducer_version < candidate.reducer_version {
                    decision = "replace_older_reducer";
                } else if current.tail.physical_tail > candidate.tail.physical_tail {
                    return Ok(PublishOutcome::Refused(RefusalReason::LaterTail));
                } else if current.tail.physical_tail == candidate.tail.physical_tail {
                    if current.tail != candidate.tail {
                        return Ok(PublishOutcome::Refused(RefusalReason::ConflictingBinding));
                    }
                    if current.prefix_blake3 != candidate.prefix_blake3 && !record.active {
                        return Ok(PublishOutcome::Refused(RefusalReason::ConflictingPrefix));
                    }
                    decision = if current.prefix_blake3 == candidate.prefix_blake3 {
                        "rewrite_equal"
                    } else {
                        "replace_active_prefix"
                    };
                } else {
                    decision = "replace_earlier_tail";
                }
                if matches!(current.format_version, 2 | 3) {
                    if !installed_receipts_valid(path, &current)? {
                        return Err(
                            io::Error::other("installed checkpoint receipts invalid").into()
                        );
                    }
                    installed_count = current.receipt_count.unwrap_or(0);
                } else {
                    let frames = current.receipts.as_deref().unwrap_or(&[]);
                    write_receipts(path, 0, frames, true, finalization)?;
                    installed_count = frames.len();
                }
            }
        }
        let write_started = Instant::now();
        let start = installed_count
            .min(candidate.receipt_count)
            .max(prefix_count);
        let frames = candidate
            .receipts
            .get(
                start.checked_sub(candidate.receipt_start).ok_or_else(|| {
                    io::Error::other("checkpoint capture omitted required receipts")
                })?..,
            )
            .ok_or_else(|| io::Error::other("checkpoint receipt capture is out of bounds"))?;
        write_receipts(path, start, frames, installed_count == 0, finalization)?;
        finalization.checkpoint_write(&checkpoint_path(path), &candidate.bytes)?;
        if record.active {
            let cleared = InvalidationRecord {
                active: false,
                ..record
            };
            finalization.record_write(&record_path(path), &record_bytes(cleared)?)?;
        }
        write_ms = u64::try_from(write_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        Ok(PublishOutcome::Published(PublicationReceipt {
            tail: candidate.tail.clone(),
            prefix_blake3: candidate.prefix_blake3.clone(),
            capture_unix_ms: candidate.capture_unix_ms,
            published_unix_ms: clock()?,
        }))
    })();
    match &result {
        Ok(PublishOutcome::Published(receipt)) => info!(
            offset = receipt.tail.physical_tail,
            sequence = %receipt.tail.last_sequence.map_or_else(|| "none".to_owned(), |seq| seq.0.to_string()),
            hash = %receipt.tail.last_hash.to_hex(),
            prefix_blake3 = %receipt.prefix_blake3,
            capture_unix_ms = receipt.capture_unix_ms,
            published_unix_ms = receipt.published_unix_ms,
            write_ms,
            bytes = candidate.bytes.len(), attempt, decision,
            "source checkpoint published"
        ),
        Ok(outcome) => info!(reason = ?outcome, capture_unix_ms = candidate.capture_unix_ms,
            "source checkpoint candidate refused"),
        // An I/O error leaves the candidate retryable; its caller reports the failed attempt.
        Err(_) => {}
    }
    result
}

fn record_bytes(record: InvalidationRecord) -> io::Result<Vec<u8>> {
    serde_json::to_vec(&record).map_err(io::Error::other)
}

/// Revoke old candidates before removing any checkpoint state. Every failure preserves the
/// fence and the retained receipts prefix; a visible active record remains a quarantine.
pub fn invalidate(source_log: &Path) -> Result<u64, InvalidationError> {
    let _lock = CheckpointLock::acquire(source_log).map_err(InvalidationError::QuarantineFailed)?;
    invalidate_locked(source_log, &mut DurableFinalization)
}

fn retained_receipt_count(authority: Option<&RetentionAuthority>) -> io::Result<usize> {
    authority.map_or(Ok(0), |authority| {
        usize::try_from(authority.boundary.sequence.0).map_err(io::Error::other)
    })
}

pub(crate) fn verify_receipts_prefix(
    path: &Path,
    authority: &RetentionAuthority,
) -> io::Result<()> {
    let count = retained_receipt_count(Some(authority))?;
    let mut reader = BufReader::new(File::open(receipts_path(path))?);
    if reader.get_ref().metadata()?.len() < receipt_position(count)? {
        return Err(io::Error::other("retained checkpoint receipts are missing"));
    }
    let mut previous_offset = None;
    let mut previous_hash = blake3::Hash::from_bytes([0; 32]);
    for sequence in 0..count {
        let frame = read_record(&mut reader, sequence)?;
        let offset = frame
            .byte_offset
            .ok_or_else(|| io::Error::other("retained receipt has no offset"))?;
        if offset < pe_event_log::HEADER_LEN
            || offset >= authority.boundary.offset
            || previous_offset.is_some_and(|previous| offset <= previous)
        {
            return Err(io::Error::other("retained receipt offsets differ"));
        }
        if let Some(pin) = authority.pin(frame.receipt.sequence)
            && (pin.offset != offset
                || pin.hash != frame.receipt.this_hash
                || pin.predecessor_hash != previous_hash)
        {
            return Err(io::Error::other("retained pin receipt differs"));
        }
        previous_offset = Some(offset);
        previous_hash = frame.receipt.this_hash;
    }
    if previous_hash != authority.chain_head {
        return Err(io::Error::other("retained receipt chain head differs"));
    }
    Ok(())
}

fn trim_checkpoint_state(
    path: &Path,
    finalization: &mut impl Finalization,
) -> io::Result<(bool, bool)> {
    let retention = RetentionAuthority::load(path).map_err(io::Error::other)?;
    let checkpoint_removed = finalization.checkpoint_remove(&checkpoint_path(path))?;
    finalization.sync_directory(&checkpoint_path(path))?;
    let receipts_removed = if let Some(authority) = &retention {
        verify_receipts_prefix(path, authority)?;
        let file = OpenOptions::new().write(true).open(receipts_path(path))?;
        finalization.receipts_trim(
            &file,
            receipt_position(retained_receipt_count(Some(authority))?)?,
        )?;
        finalization.receipts_sync(&file)?;
        false
    } else {
        finalization.receipts_remove(&receipts_path(path))?
    };
    finalization.sync_directory(&receipts_path(path))?;
    Ok((checkpoint_removed, receipts_removed))
}

fn invalidate_locked(
    path: &Path,
    finalization: &mut impl Finalization,
) -> Result<u64, InvalidationError> {
    let Authority::Readable(current) =
        read_authority(path).map_err(InvalidationError::QuarantineFailed)?
    else {
        return Err(InvalidationError::QuarantineFailed(io::Error::other(
            "invalidation record unreadable; quiesced recovery required",
        )));
    };
    let generation = current.generation.checked_add(1).ok_or_else(|| {
        InvalidationError::QuarantineFailed(io::Error::other("checkpoint generation exhausted"))
    })?;
    let record = InvalidationRecord {
        generation,
        active: true,
        ..current
    };
    remove_own_temporaries(path).map_err(InvalidationError::QuarantineFailed)?;
    let bytes = record_bytes(record).map_err(InvalidationError::QuarantineFailed)?;
    finalization
        .record_write(&record_path(path), &bytes)
        .map_err(InvalidationError::QuarantineFailed)?;
    // An interrupted rename is synced again by quiesced recovery before removal proceeds.
    finalization
        .sync_directory(&record_path(path))
        .map_err(InvalidationError::QuarantineFailed)?;
    trim_checkpoint_state(path, finalization).map_err(InvalidationError::QuarantineFailed)?;
    Ok(generation)
}

pub(crate) enum ConditionalInvalidation {
    Invalidated(u64),
    Changed,
}

/// A preparation may invalidate only the exact artifact, authority and retention epoch it hashed.
pub(crate) fn invalidate_if_current(
    source_log: &Path,
    generation: u64,
    epoch: u64,
    checksum: &[u8; 64],
) -> Result<ConditionalInvalidation, InvalidationError> {
    let _lock = CheckpointLock::acquire(source_log)?;
    if retention_epoch(source_log)? != epoch
        || read_authority(source_log)?.generation() != Some(generation)
    {
        return Ok(ConditionalInvalidation::Changed);
    }
    let mut file = match File::open(checkpoint_path(source_log)) {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            return Ok(ConditionalInvalidation::Changed);
        }
        Err(error) => return Err(error.into()),
    };
    let mut current = [0; 64];
    match file.read_exact(&mut current) {
        Ok(()) if &current == checksum => {}
        Ok(()) => return Ok(ConditionalInvalidation::Changed),
        Err(error) if error.kind() == io::ErrorKind::UnexpectedEof => {
            return Ok(ConditionalInvalidation::Changed);
        }
        Err(error) => return Err(error.into()),
    }
    drop(file);
    invalidate_locked(source_log, &mut DurableFinalization)
        .map(ConditionalInvalidation::Invalidated)
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecoveryReceipt {
    pub checkpoint: PathBuf,
    pub checkpoint_removed: bool,
    pub receipts: PathBuf,
    pub receipts_removed: bool,
    pub record: PathBuf,
    pub record_removed: bool,
}

/// The operator must stop and drain the service and finish or terminate every preparation first.
/// Install a fenced active generation before removing checkpoint state; retained receipts stay.
pub fn recover_quiesced(source_log: &Path) -> io::Result<RecoveryReceipt> {
    recover_with_finalization(source_log, &mut DurableFinalization)
}

fn recover_with_finalization(
    path: &Path,
    finalization: &mut impl Finalization,
) -> io::Result<RecoveryReceipt> {
    let _lock = CheckpointLock::acquire(path)?;
    let checkpoint = checkpoint_path(path);
    let receipts = receipts_path(path);
    let record = record_path(path);
    let mut current = match read_authority(path)? {
        Authority::Readable(current) => current,
        // Quiesced recovery is the sole way to replace unreadable authority. Fence conservatively.
        Authority::Unreadable => InvalidationRecord {
            retention_fence: true,
            ..Default::default()
        },
    };
    current.retention_fence |= RetentionAuthority::load(path)
        .map_err(io::Error::other)?
        .is_some();
    let generation = current
        .generation
        .checked_add(1)
        .ok_or_else(|| io::Error::other("checkpoint generation exhausted"))?;
    remove_own_temporaries(path)?;
    finalization.record_write(
        &record,
        &record_bytes(InvalidationRecord {
            generation,
            active: true,
            ..current
        })?,
    )?;
    finalization.sync_directory(&record)?;
    let (checkpoint_removed, receipts_removed) = trim_checkpoint_state(path, finalization)?;
    let record_removed = false;
    Ok(RecoveryReceipt {
        checkpoint,
        checkpoint_removed,
        receipts,
        receipts_removed,
        record,
        record_removed,
    })
}

pub(crate) fn installed_activation(paper_path: &Path) -> anyhow::Result<LogTailBinding> {
    use anyhow::{Context as _, ensure};
    use pe_paper_state::{MigrationMetadata, MigrationPhase};
    let record = MigrationMetadata::read_read_only(paper_path)?
        .context("checkpoint command requires installed migration metadata")?;
    ensure!(
        record.phase == MigrationPhase::Installed,
        "checkpoint command requires installed paper state"
    );
    Ok(record
        .activation_tails
        .context("installed migration omitted activation tails")?
        .source)
}

/// Stop the service and every preparation before invoking this installed-state recovery command.
/// The source-log path comes only from the installed migration record.
pub fn recover_installed(paper_path: &Path) -> anyhow::Result<RecoveryReceipt> {
    Ok(recover_quiesced(&installed_activation(paper_path)?.path)?)
}

/// Preparation pause hooks, absent from ordinary builds.
#[cfg(feature = "scenario")]
#[derive(Default)]
pub struct PreparationHooks {
    pub after_bound: Option<std::sync::Arc<dyn Fn() -> io::Result<()> + Send + Sync>>,
    pub before_cached_hash: Option<std::sync::Arc<dyn Fn() -> io::Result<()> + Send + Sync>>,
    pub after_cached_hash: Option<std::sync::Arc<dyn Fn() -> io::Result<()> + Send + Sync>>,
    pub after_walk: Option<std::sync::Arc<dyn Fn() -> io::Result<()> + Send + Sync>>,
}

/// Real-binary preparation rendezvous, present only in scenario builds. The ready/resume files
/// synchronize the fixture with the publisher after verification and before publication.
#[cfg(feature = "scenario")]
pub fn cli_preparation_hooks() -> io::Result<Option<PreparationHooks>> {
    let Some(path) = std::env::var_os("PE_SCENARIO_CHECKPOINT_PAUSE_AFTER_WALK") else {
        return Ok(None);
    };
    let path = PathBuf::from(path);
    Ok(Some(PreparationHooks {
        after_walk: Some(std::sync::Arc::new(move || {
            std::fs::write(suffixed(&path, ".ready"), b"ready")?;
            let deadline = Instant::now() + std::time::Duration::from_secs(30);
            while !suffixed(&path, ".resume").try_exists()? {
                if Instant::now() >= deadline {
                    return Err(io::Error::new(
                        io::ErrorKind::TimedOut,
                        "scenario preparation resume not received",
                    ));
                }
                std::thread::sleep(std::time::Duration::from_millis(10));
            }
            Ok(())
        })),
        ..PreparationHooks::default()
    }))
}

/// Scenario-only one-shot invalidation faults; production always uses durable finalization.
#[cfg(feature = "scenario")]
#[derive(Default)]
pub struct InvalidationHooks {
    pub fail_quarantine_rename: std::sync::atomic::AtomicBool,
    pub fail_quarantine_sync: std::sync::atomic::AtomicBool,
    pub fail_record_write: std::sync::atomic::AtomicBool,
}

#[cfg(feature = "scenario")]
pub fn invalidate_with_hooks(
    path: &Path,
    hooks: &InvalidationHooks,
) -> Result<u64, InvalidationError> {
    use std::sync::atomic::Ordering;
    struct ScenarioFinalization<'a>(&'a InvalidationHooks);
    impl Finalization for ScenarioFinalization<'_> {
        fn sync_directory(&mut self, path: &Path) -> io::Result<()> {
            if self.0.fail_quarantine_sync.swap(false, Ordering::SeqCst) {
                return Err(io::Error::other("scenario quarantine sync"));
            }
            sync_directory(path)
        }
        fn record_write(&mut self, target: &Path, bytes: &[u8]) -> io::Result<()> {
            if self.0.fail_quarantine_rename.swap(false, Ordering::SeqCst)
                || self.0.fail_record_write.swap(false, Ordering::SeqCst)
            {
                return Err(io::Error::other("scenario record write"));
            }
            crate::qualification::write_report(target, bytes)
        }
    }
    let _lock = CheckpointLock::acquire(path).map_err(InvalidationError::QuarantineFailed)?;
    invalidate_locked(path, &mut ScenarioFinalization(hooks))
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

    use super::*;
    use pe_core_types::{ReceivedAt, SourceId, SourceTimestamp};
    use pe_event_log::{ContentType, EnvelopeIn, Writer};
    use std::sync::mpsc;
    use time::OffsetDateTime;

    const CAPTURE: u64 = 1_700_000_000_000;
    const PUBLISHED: u64 = CAPTURE + 25;

    struct Fixture {
        _dir: tempfile::TempDir,
        path: PathBuf,
        activation: LogTailBinding,
        tails: Vec<LogTailBinding>,
    }

    impl Fixture {
        fn new() -> Self {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("source_events.log");
            let mut writer = Writer::open(&path).unwrap();
            let activation = writer.verified_tail().unwrap();
            let mut tails = Vec::new();
            for payload in [b"first".as_slice(), b"second", b"third"] {
                let clock = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
                writer
                    .append_synced(EnvelopeIn {
                        source_id: SourceId("checkpoint-fixture".into()),
                        schema_version: 1,
                        parser_version: 1,
                        observed_at: SourceTimestamp(clock),
                        received_at: ReceivedAt(clock),
                        content_type: ContentType::Raw,
                        payload: payload.to_vec(),
                    })
                    .unwrap();
                tails.push(writer.verified_tail().unwrap());
            }
            drop(writer);
            Self {
                _dir: dir,
                path,
                activation,
                tails,
            }
        }

        fn data(&self, tail: usize, reducer_version: u32) -> CheckpointData {
            let tail = self.tails[tail].clone();
            let index = SourceReceiptIndex::replay(&self.path).unwrap();
            CheckpointData {
                format_version: 2,
                generation: 0,
                receipt_count: Some(usize::try_from(tail.last_sequence.unwrap().0 + 1).unwrap()),
                scanner_version: 1,
                reducer_version,
                financial_era: false,
                activation: self.activation.clone(),
                prefix_blake3: pe_event_log::Scanner::hash_prefix(&self.path, tail.physical_tail)
                    .unwrap()
                    .finalize()
                    .to_hex()
                    .to_string(),
                receipts: index
                    .checkpoint_suffix(
                        0,
                        usize::try_from(tail.last_sequence.unwrap().0 + 1).unwrap(),
                        &tail,
                    )
                    .unwrap(),
                tail,
                activity: ActivityCandidates::default(),
                daily_boundary: None,
            }
        }

        fn candidate(&self, tail: usize, version: u32, generation: u64) -> SerializedCandidate {
            serialize(self.data(tail, version), generation, CAPTURE, 0).unwrap()
        }

        fn stage(&self, candidate: &SerializedCandidate) {
            write_receipts(
                &self.path,
                candidate.receipt_start,
                &candidate.receipts,
                candidate.receipt_start == 0,
                &mut DurableFinalization,
            )
            .unwrap();
            crate::qualification::write_report(&checkpoint_path(&self.path), &candidate.bytes)
                .unwrap();
        }

        fn record(&self, generation: u64, active: bool) {
            crate::qualification::write_report(
                &record_path(&self.path),
                &record_bytes(InvalidationRecord {
                    generation,
                    active,
                    retention_fence: false,
                })
                .unwrap(),
            )
            .unwrap();
        }
    }

    fn attempt(
        candidate: &SerializedCandidate,
        seam: &mut impl Finalization,
    ) -> Result<PublishOutcome, PublishError> {
        publish_with_finalization(candidate, 1, seam, || Ok(PUBLISHED))
    }

    fn receipt(outcome: PublishOutcome) -> PublicationReceipt {
        match outcome {
            PublishOutcome::Published(receipt) => receipt,
            other => panic!("expected publication, got {other:?}"),
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Fault {
        ReceiptsSync,
        ReceiptsRemove,
        QuarantineRename,
        QuarantineSync,
        RecordBeforeWrite,
        RecordAfterRename,
        CheckpointBeforeWrite,
        CheckpointAfterRename,
    }

    struct Failure {
        fault: Option<Fault>,
        checkpoint_writes: usize,
        record_writes: usize,
    }
    impl Failure {
        fn new(fault: Fault) -> Self {
            Self {
                fault: Some(fault),
                checkpoint_writes: 0,
                record_writes: 0,
            }
        }
        fn fails(&mut self, boundary: Fault) -> bool {
            if self.fault == Some(boundary) {
                self.fault = None;
                true
            } else {
                false
            }
        }
    }

    fn failed_sync(path: &Path, bytes: &[u8]) -> io::Result<()> {
        crate::qualification::write_report_with_finalization(
            path,
            bytes,
            |from, to| std::fs::rename(from, to),
            |_| Err(io::Error::other("injected directory sync failure")),
        )
    }

    impl Finalization for Failure {
        fn receipts_remove(&mut self, path: &Path) -> io::Result<bool> {
            if self.fails(Fault::ReceiptsRemove) {
                return Err(io::Error::other("injected receipts removal"));
            }
            remove_if_present(path)
        }
        fn receipts_sync(&mut self, file: &File) -> io::Result<()> {
            if self.fails(Fault::ReceiptsSync) {
                return Err(io::Error::other("injected receipts sync"));
            }
            file.sync_all()
        }
        fn checkpoint_remove(&mut self, path: &Path) -> io::Result<bool> {
            if self.fails(Fault::QuarantineRename) {
                return Err(io::Error::other("injected checkpoint removal"));
            }
            remove_if_present(path)
        }
        fn sync_directory(&mut self, target: &Path) -> io::Result<()> {
            if self.fails(Fault::QuarantineSync) {
                return Err(io::Error::other("injected quarantine directory sync"));
            }
            sync_directory(target)
        }
        fn checkpoint_write(&mut self, target: &Path, bytes: &[u8]) -> io::Result<()> {
            self.checkpoint_writes += 1;
            if self.fails(Fault::CheckpointBeforeWrite) {
                return Err(io::Error::other("injected checkpoint write"));
            }
            if self.fails(Fault::CheckpointAfterRename) {
                return failed_sync(target, bytes);
            }
            crate::qualification::write_report(target, bytes)
        }
        fn record_write(&mut self, target: &Path, bytes: &[u8]) -> io::Result<()> {
            self.record_writes += 1;
            if self.fails(Fault::RecordBeforeWrite) {
                return Err(io::Error::other("injected record write"));
            }
            if self.fails(Fault::RecordAfterRename) {
                return failed_sync(target, bytes);
            }
            crate::qualification::write_report(target, bytes)
        }
    }

    #[test]
    fn checkpoint_publication_appends_only_new_records() {
        let fixture = Fixture::new();
        let first = fixture.candidate(0, 2, 0);
        receipt(attempt(&first, &mut DurableFinalization).unwrap());
        let original = std::fs::read(receipts_path(&fixture.path)).unwrap();
        assert_eq!(original.len(), 80);
        let index = SourceReceiptIndex::replay(&fixture.path).unwrap();
        let tail = &fixture.tails[2];
        let count = tail_receipt_count(tail).unwrap();
        let start = capture_start(&fixture.activation, false, count);
        assert_eq!(start, 1);
        let mut data = fixture.data(2, 2);
        data.receipts = index.checkpoint_suffix(start, count, tail).unwrap();
        let candidate = serialize(data, 0, CAPTURE, 0).unwrap();
        assert_eq!(candidate.receipts.len(), 2);
        receipt(attempt(&candidate, &mut DurableFinalization).unwrap());
        let appended = std::fs::read(receipts_path(&fixture.path)).unwrap();
        assert_eq!(appended.len(), original.len() + 80 * 2);
        assert_eq!(&appended[..original.len()], original);
        let loaded = load_checkpoint(&fixture.path, &fixture.activation, false)
            .unwrap()
            .unwrap();
        let restored = loaded.staging.complete(&loaded.data.tail).unwrap();
        assert_eq!(restored.snapshot(), index.snapshot());
        let manifest: serde_json::Value = serde_json::from_slice(&candidate.bytes[65..]).unwrap();
        assert_eq!(manifest["format_version"], 2);
        assert_eq!(manifest["receipt_count"], 3);
        assert!(manifest.get("receipts").is_none());
        let empty = candidate_from_installed(&fixture, 2);
        assert!(empty.receipts.is_empty());
        receipt(attempt(&empty, &mut DurableFinalization).unwrap());
        assert_eq!(
            std::fs::read(receipts_path(&fixture.path)).unwrap(),
            appended
        );
    }

    fn candidate_from_installed(fixture: &Fixture, tail: usize) -> SerializedCandidate {
        let mut data = fixture.data(tail, 2);
        let count = tail_receipt_count(&data.tail).unwrap();
        let start = capture_start(&fixture.activation, false, count);
        data.receipts = SourceReceiptIndex::replay(&fixture.path)
            .unwrap()
            .checkpoint_suffix(start, count, &data.tail)
            .unwrap();
        serialize(data, 0, CAPTURE, 0).unwrap()
    }

    #[test]
    fn checkpoint_sidecar_sync_before_manifest_keeps_previous_checkpoint() {
        for fault in [Fault::ReceiptsSync, Fault::CheckpointBeforeWrite] {
            let fixture = Fixture::new();
            let first = fixture.candidate(0, 2, 0);
            receipt(attempt(&first, &mut DurableFinalization).unwrap());
            let candidate = candidate_from_installed(&fixture, 2);
            let mut seam = Failure::new(fault);
            assert!(attempt(&candidate, &mut seam).is_err());
            assert_eq!(
                std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                first.bytes
            );
            assert_eq!(
                std::fs::metadata(receipts_path(&fixture.path))
                    .unwrap()
                    .len(),
                3 * 80
            );
            let loaded = load_checkpoint(&fixture.path, &fixture.activation, false)
                .unwrap()
                .unwrap();
            assert_eq!(loaded.data.tail, first.tail);
            assert_eq!(
                loaded
                    .staging
                    .complete(&first.tail)
                    .unwrap()
                    .snapshot()
                    .len(),
                1
            );
            // Retry overwrites only uncommitted garbage, then names it atomically.
            receipt(attempt(&candidate, &mut seam).unwrap());
            assert_eq!(
                load_checkpoint(&fixture.path, &fixture.activation, false)
                    .unwrap()
                    .unwrap()
                    .data
                    .tail,
                candidate.tail
            );
        }
    }

    fn stage_v1(fixture: &Fixture) -> Vec<u8> {
        let mut data = fixture.data(2, 2);
        data.format_version = 1;
        data.receipt_count = None;
        let mut legacy = serde_json::to_value(data).unwrap();
        legacy.as_object_mut().unwrap().remove("generation");
        let body = serde_json::to_vec(&legacy).unwrap();
        let mut bytes = blake3::hash(&body).to_hex().as_bytes().to_vec();
        bytes.push(b'\n');
        bytes.extend_from_slice(&body);
        crate::qualification::write_report(&checkpoint_path(&fixture.path), &bytes).unwrap();
        bytes
    }

    #[test]
    fn checkpoint_v1_converts_once_and_v2_restores_same_index() {
        let fixture = Fixture::new();
        let original = stage_v1(&fixture);
        let original_body: serde_json::Value = serde_json::from_slice(&original[65..]).unwrap();
        let expected = SourceReceiptIndex::replay(&fixture.path).unwrap();
        let loaded = load_checkpoint(&fixture.path, &fixture.activation, false)
            .unwrap()
            .unwrap();
        assert_eq!(loaded.data.format_version, 2);
        assert_eq!(
            loaded
                .staging
                .complete(&loaded.data.tail)
                .unwrap()
                .snapshot(),
            expected.snapshot()
        );
        let manifest = std::fs::read(checkpoint_path(&fixture.path)).unwrap();
        let converted_body: serde_json::Value = serde_json::from_slice(&manifest[65..]).unwrap();
        for field in ["activity", "daily_boundary", "reducer_version"] {
            assert_eq!(converted_body[field], original_body[field], "{field}");
        }
        let records = std::fs::read(receipts_path(&fixture.path)).unwrap();
        let mut seam = Failure::new(Fault::CheckpointBeforeWrite);
        let restored = load_with_finalization(&fixture.path, &fixture.activation, false, &mut seam)
            .unwrap()
            .unwrap();
        let restored_index = restored.staging.complete(&restored.data.tail).unwrap();
        assert_eq!(restored_index.snapshot(), expected.snapshot());
        let count = tail_receipt_count(&restored.data.tail).unwrap();
        assert_eq!(
            serde_json::to_value(
                restored_index
                    .checkpoint_suffix(0, count, &restored.data.tail)
                    .unwrap()
            )
            .unwrap(),
            serde_json::to_value(
                expected
                    .checkpoint_suffix(0, count, &restored.data.tail)
                    .unwrap()
            )
            .unwrap()
        );
        assert_eq!(seam.checkpoint_writes, 0);
        assert_eq!(
            std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
            manifest
        );
        assert_eq!(
            std::fs::read(receipts_path(&fixture.path)).unwrap(),
            records
        );
    }

    #[test]
    fn checkpoint_conversion_failure_keeps_v1_and_boot_index() {
        for fault in [Fault::ReceiptsSync, Fault::CheckpointBeforeWrite] {
            let fixture = Fixture::new();
            let original = stage_v1(&fixture);
            let expected = SourceReceiptIndex::replay(&fixture.path).unwrap();
            let loaded = load_with_finalization(
                &fixture.path,
                &fixture.activation,
                false,
                &mut Failure::new(fault),
            )
            .unwrap()
            .unwrap();
            assert_eq!(loaded.data.format_version, 1);
            assert_eq!(loaded.checksum.as_slice(), &original[..64]);
            assert_eq!(
                std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                original
            );
            assert_eq!(
                loaded
                    .staging
                    .complete(&loaded.data.tail)
                    .unwrap()
                    .snapshot(),
                expected.snapshot()
            );
            assert!(read_authority(&fixture.path).unwrap().permits_checkpoint());
        }
    }

    #[test]
    fn checkpoint_conversion_after_rename_preserves_v2_and_equal_retry() {
        let fixture = Fixture::new();
        fixture.record(4, false);
        let original = stage_v1(&fixture);
        let expected = SourceReceiptIndex::replay(&fixture.path).unwrap();
        let mut seam = Failure::new(Fault::CheckpointAfterRename);
        let loaded = load_with_finalization(&fixture.path, &fixture.activation, false, &mut seam)
            .unwrap()
            .unwrap();
        assert_eq!(loaded.data.format_version, 2);
        assert_eq!(loaded.data.generation, 4);
        let manifest = std::fs::read(checkpoint_path(&fixture.path)).unwrap();
        assert_ne!(manifest, original);
        assert_eq!(loaded.checksum.as_slice(), &manifest[..64]);
        assert_eq!(seam.checkpoint_writes, 1);
        let records = std::fs::read(receipts_path(&fixture.path)).unwrap();
        assert_eq!(records.len(), 3 * 80);
        assert_eq!(
            loaded
                .staging
                .complete(&loaded.data.tail)
                .unwrap()
                .snapshot(),
            expected.snapshot()
        );

        // Reread the visible manifest and current authority under the lock, then use the
        // publisher's equal-candidate retry to complete the failed directory synchronization.
        let loaded = load_checkpoint(&fixture.path, &fixture.activation, false)
            .unwrap()
            .unwrap();
        let candidate = serialize(loaded.data, 4, CAPTURE, 0).unwrap();
        assert!(candidate.receipts.is_empty());
        fixture.record(5, false);
        assert!(matches!(
            attempt(&candidate, &mut seam).unwrap(),
            PublishOutcome::GenerationChanged {
                candidate: 4,
                current: 5
            }
        ));
        assert_eq!(seam.checkpoint_writes, 1);
        assert_eq!(
            std::fs::read(receipts_path(&fixture.path)).unwrap(),
            records
        );
        let loaded = load_checkpoint(&fixture.path, &fixture.activation, false)
            .unwrap()
            .unwrap();
        let current_candidate = serialize(loaded.data, 5, CAPTURE, 0).unwrap();
        receipt(attempt(&current_candidate, &mut seam).unwrap());
        assert_eq!(seam.checkpoint_writes, 2);
        assert_eq!(
            std::fs::read(receipts_path(&fixture.path)).unwrap(),
            records
        );
        let boot = load_checkpoint(&fixture.path, &fixture.activation, false)
            .unwrap()
            .unwrap();
        assert_eq!(boot.data.format_version, 2);
        assert_eq!(boot.data.generation, 5);
        assert_eq!(
            boot.staging.complete(&boot.data.tail).unwrap().snapshot(),
            expected.snapshot()
        );
    }

    #[test]
    fn checkpoint_receipt_wire_preserves_dense_sequence_and_absent_offset() {
        let frame = SourceFrameMetadata {
            receipt: pe_event_log::AppendReceipt {
                sequence: pe_core_types::EventSeq(7),
                this_hash: blake3::hash(b"receipt wire"),
            },
            received_millis: -123,
            byte_offset: None,
        };
        let bytes = encode_record(&frame);
        assert_eq!(&bytes[..32], frame.receipt.this_hash.as_bytes());
        assert_eq!(&bytes[32..40], &(-123_i64).to_le_bytes());
        assert_eq!(&bytes[40..48], &u64::MAX.to_le_bytes());
        assert_eq!(&bytes[48..], blake3::hash(&bytes[..48]).as_bytes());
        let decoded = read_record(&mut bytes.as_slice(), 7).unwrap();
        assert_eq!(decoded.receipt, frame.receipt);
        assert_eq!(decoded.received_millis, frame.received_millis);
        assert_eq!(decoded.byte_offset, None);
    }

    #[test]
    fn lacked_receipt_coverage_reads_checksummed_records_below_the_walk() {
        let dir = tempfile::tempdir().unwrap();
        let log = dir.path().join("source_events.log");
        let record = |sequence: u64, received_millis| {
            encode_record(&SourceFrameMetadata {
                receipt: pe_event_log::AppendReceipt {
                    sequence: pe_core_types::EventSeq(sequence),
                    this_hash: blake3::hash(&sequence.to_le_bytes()),
                },
                received_millis,
                byte_offset: Some(sequence * 100),
            })
        };
        let mut bytes = [record(0, 30), record(1, 50), record(2, 40), record(3, 60)].concat();
        std::fs::write(receipts_path(&log), &bytes).unwrap();
        // Record 1 is kept: the newest lacked receive time comes from records 0 and 2.
        let kept = std::collections::BTreeSet::from([1]);
        let (walk_hash, newest) = lacked_receipt_coverage(&log, 3, &kept).unwrap();
        assert_eq!(walk_hash, blake3::hash(&3_u64.to_le_bytes()));
        assert_eq!(newest, Some(40));
        assert_eq!(
            lacked_receipt_coverage(&log, 0, &kept).unwrap(),
            (blake3::hash(&0_u64.to_le_bytes()), None)
        );
        // A changed receive time fails its record's checksum instead of moving the bound.
        bytes[2 * 80 + 32] ^= 1;
        std::fs::write(receipts_path(&log), &bytes).unwrap();
        assert!(lacked_receipt_coverage(&log, 3, &kept).is_err());
    }

    #[test]
    fn checkpoint_empty_receipt_prefix_round_trips() {
        let fixture = Fixture::new();
        let mut data = fixture.data(0, 2);
        data.tail = fixture.activation.clone();
        data.receipt_count = Some(0);
        data.receipts.clear();
        OpenOptions::new()
            .write(true)
            .open(&fixture.path)
            .unwrap()
            .set_len(pe_event_log::HEADER_LEN)
            .unwrap();
        data.prefix_blake3 =
            pe_event_log::Scanner::hash_prefix(&fixture.path, data.tail.physical_tail)
                .unwrap()
                .finalize()
                .to_hex()
                .to_string();
        let candidate = serialize(data, 0, CAPTURE, 0).unwrap();
        receipt(attempt(&candidate, &mut DurableFinalization).unwrap());
        assert_eq!(
            std::fs::metadata(receipts_path(&fixture.path))
                .unwrap()
                .len(),
            0
        );
        let loaded = load_checkpoint(&fixture.path, &fixture.activation, false)
            .unwrap()
            .unwrap();
        assert!(
            loaded
                .staging
                .complete(&loaded.data.tail)
                .unwrap()
                .snapshot()
                .is_empty()
        );
    }

    #[test]
    fn publisher_protocol_comparison() {
        for (current_version, current_tail, candidate_version, candidate_tail, refused) in [
            (1, 1, 2, 1, None), // newer-version equal-tail staging replaces
            (3, 1, 2, 1, Some(RefusalReason::NewerReducer)),
            (2, 1, 1, 2, Some(RefusalReason::NewerReducer)),
            (2, 2, 2, 1, Some(RefusalReason::LaterTail)),
            (2, 1, 2, 1, None), // equal candidate is rewritten
            (2, 1, 2, 2, None),
            (1, 2, 2, 1, None), // version protection precedes tail comparison
        ] {
            let fixture = Fixture::new();
            let current = fixture.candidate(current_tail, current_version, 0);
            fixture.stage(&current);
            let candidate = fixture.candidate(candidate_tail, candidate_version, 0);
            let result = attempt(&candidate, &mut DurableFinalization).unwrap();
            if let Some(reason) = refused {
                assert_eq!(result, PublishOutcome::Refused(reason));
                assert_eq!(
                    std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                    current.bytes
                );
            } else {
                let published = receipt(result);
                assert_eq!(published.tail, candidate.tail);
                assert_eq!(published.capture_unix_ms, CAPTURE);
                assert_eq!(published.published_unix_ms, PUBLISHED);
                assert_eq!(
                    std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                    candidate.bytes
                );
            }
        }
    }

    #[test]
    fn publisher_protocol_conflicting_equal_offset_binding_refused() {
        for conflict in ["sequence", "hash", "prefix"] {
            let fixture = Fixture::new();
            let current = fixture.candidate(1, 2, 0);
            fixture.stage(&current);
            let mut data = fixture.data(1, 2);
            match conflict {
                "sequence" => data.tail.last_sequence = Some(pe_core_types::EventSeq(99)),
                "hash" => data.tail.last_hash = blake3::hash(b"different binding"),
                "prefix" => {
                    data.prefix_blake3 = blake3::hash(b"different prefix").to_hex().to_string()
                }
                _ => unreachable!(),
            }
            let candidate = serialize(data, 0, CAPTURE, 0).unwrap();
            assert_eq!(
                attempt(&candidate, &mut DurableFinalization).unwrap(),
                PublishOutcome::Refused(if conflict == "prefix" {
                    RefusalReason::ConflictingPrefix
                } else {
                    RefusalReason::ConflictingBinding
                })
            );
            assert_eq!(
                std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                current.bytes
            );
        }
    }

    #[test]
    fn absent_invalid_and_inapplicable_artifacts_replaced() {
        for fault in [
            "absent",
            "checksum",
            "decode",
            "format",
            "scanner",
            "mode",
            "activation",
            "path",
            "short_tail",
            "long_tail",
            "receipt",
            "boundary",
        ] {
            let fixture = Fixture::new();
            let mut data = fixture.data(1, 99); // an inapplicable newer reducer protects nothing
            match fault {
                "format" => data.format_version = 99,
                "scanner" => data.scanner_version = 99,
                "mode" => data.financial_era = true,
                "activation" => data.activation = fixture.tails[0].clone(),
                "path" => data.tail.path = fixture.path.with_extension("other"),
                "short_tail" => data.tail.physical_tail = 0,
                "long_tail" => {
                    data.tail.physical_tail = std::fs::metadata(&fixture.path).unwrap().len() + 1
                }
                "receipt" => data.receipt_count = Some(0),
                "boundary" => data.daily_boundary = Some(DailyBoundaryCandidates::default()),
                _ => {}
            }
            let mut current = serialize(data, 0, CAPTURE, 0).unwrap();
            if fault == "checksum" {
                current.bytes[0] ^= 1;
            }
            if fault == "decode" {
                current.bytes.truncate(CHECKPOINT_HEADER_LEN);
                current.bytes.extend_from_slice(b"invalid-json");
                let hash = blake3::hash(&current.bytes[CHECKPOINT_HEADER_LEN..]);
                current.bytes[..64].copy_from_slice(hash.to_hex().as_bytes());
            }
            if fault != "absent" {
                fixture.stage(&current);
            }
            let candidate = fixture.candidate(1, 2, 0);
            receipt(attempt(&candidate, &mut DurableFinalization).unwrap());
            assert_eq!(
                std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                candidate.bytes,
                "{fault}"
            );
            assert!(
                load_checkpoint(&fixture.path, &fixture.activation, false)
                    .unwrap()
                    .is_some()
            );
        }
    }

    #[test]
    fn publisher_protocol_two_publishers_racing_on_the_lock() {
        for newer_first in [false, true] {
            let fixture = Fixture::new();
            let early = fixture.candidate(0, 2, 0);
            let later = fixture.candidate(2, 2, 0);
            let (first, second) = if newer_first {
                (&later, &early)
            } else {
                (&early, &later)
            };
            let (held_tx, held_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel();
            struct PausedWrite {
                held: mpsc::Sender<()>,
                release: mpsc::Receiver<()>,
            }
            impl Finalization for PausedWrite {
                fn checkpoint_write(&mut self, path: &Path, bytes: &[u8]) -> io::Result<()> {
                    self.held.send(()).map_err(io::Error::other)?;
                    self.release.recv().map_err(io::Error::other)?;
                    crate::qualification::write_report(path, bytes)
                }
            }
            std::thread::scope(|scope| {
                let first_job = scope.spawn(move || {
                    attempt(
                        first,
                        &mut PausedWrite {
                            held: held_tx,
                            release: release_rx,
                        },
                    )
                });
                held_rx.recv().unwrap();
                let lock_file =
                    File::open(suffixed(&checkpoint_path(&fixture.path), ".lock")).unwrap();
                assert_eq!(
                    fs2::FileExt::try_lock_exclusive(&lock_file)
                        .unwrap_err()
                        .kind(),
                    io::ErrorKind::WouldBlock
                );
                let second_job = scope.spawn(|| attempt(second, &mut DurableFinalization));
                release_tx.send(()).unwrap();
                receipt(first_job.join().unwrap().unwrap());
                let result = second_job.join().unwrap().unwrap();
                if newer_first {
                    assert_eq!(result, PublishOutcome::Refused(RefusalReason::LaterTail));
                } else {
                    receipt(result);
                }
            });
            assert_eq!(
                std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                later.bytes
            );
            assert!(suffixed(&checkpoint_path(&fixture.path), ".lock").exists());
        }
    }

    #[test]
    fn equal_candidate_rewritten_despite_different_serialized_content() {
        let fixture = Fixture::new();
        let candidate = fixture.candidate(1, 2, 0);
        let mut current = fixture.candidate(1, 2, 0);
        current.bytes.push(b'\n');
        let checksum = blake3::hash(&current.bytes[CHECKPOINT_HEADER_LEN..]);
        current.bytes[..64].copy_from_slice(checksum.to_hex().as_bytes());
        assert_ne!(candidate.bytes, current.bytes);
        fixture.stage(&current);
        // This seam succeeds, and its counter proves the equal candidate took the writer path.
        let mut seam = Failure {
            fault: None,
            checkpoint_writes: 0,
            record_writes: 0,
        };
        receipt(attempt(&candidate, &mut seam).unwrap());
        assert_eq!(seam.checkpoint_writes, 1);
        assert_eq!(
            std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
            candidate.bytes
        );
    }

    #[test]
    fn pre_invalidation_publisher_refused_after_clearance() {
        let fixture = Fixture::new();
        let mut stale = fixture.candidate(1, 2, 0);
        // A valid, differently encoded body with the same semantic projections and raw prefix.
        stale.bytes.push(b'\n');
        let checksum = blake3::hash(&stale.bytes[CHECKPOINT_HEADER_LEN..]);
        stale.bytes[..64].copy_from_slice(checksum.to_hex().as_bytes());
        let before = fixture.candidate(1, 2, 0);
        fixture.stage(&before);
        let generation = invalidate(&fixture.path).unwrap();
        assert_eq!(generation, 1);
        let current = fixture.candidate(1, 2, generation);
        receipt(attempt(&current, &mut DurableFinalization).unwrap());
        assert_eq!(
            read_authority(&fixture.path).unwrap(),
            Authority::Readable(InvalidationRecord {
                generation,
                active: false,
                retention_fence: false
            })
        );
        assert_eq!(
            attempt(&stale, &mut DurableFinalization).unwrap(),
            PublishOutcome::GenerationChanged {
                candidate: 0,
                current: 1
            }
        );
        assert_eq!(
            std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
            current.bytes
        );
    }

    #[test]
    fn candidate_generation_predates_record_refused() {
        for active in [false, true] {
            let fixture = Fixture::new();
            fixture.record(3, active);
            let candidate = fixture.candidate(1, 2, 2);
            assert_eq!(
                attempt(&candidate, &mut DurableFinalization).unwrap(),
                PublishOutcome::GenerationChanged {
                    candidate: 2,
                    current: 3
                }
            );
            assert!(!checkpoint_path(&fixture.path).exists());
        }
    }

    #[test]
    fn interrupted_invalidation_at_each_durable_boundary() {
        for fault in [
            Fault::QuarantineRename,
            Fault::ReceiptsRemove,
            Fault::QuarantineSync,
            Fault::RecordBeforeWrite,
            Fault::RecordAfterRename,
        ] {
            let fixture = Fixture::new();
            let candidate = fixture.candidate(1, 2, 7);
            fixture.stage(&candidate);
            fixture.record(7, false);
            install_retention_fence(&fixture.path).unwrap();
            let old_record = std::fs::read(record_path(&fixture.path)).unwrap();
            let old_receipts = std::fs::read(receipts_path(&fixture.path)).unwrap();
            let result = invalidate_locked(&fixture.path, &mut Failure::new(fault));
            assert!(matches!(
                result,
                Err(InvalidationError::QuarantineFailed(_))
            ));
            if fault == Fault::RecordBeforeWrite {
                assert_eq!(
                    std::fs::read(record_path(&fixture.path)).unwrap(),
                    old_record
                );
                assert_eq!(
                    std::fs::read(receipts_path(&fixture.path)).unwrap(),
                    old_receipts
                );
                assert_eq!(
                    std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                    candidate.bytes
                );
            } else {
                assert_eq!(
                    attempt(&candidate, &mut DurableFinalization).unwrap(),
                    PublishOutcome::GenerationChanged {
                        candidate: 7,
                        current: 8
                    }
                );
                let Authority::Readable(record) = read_authority(&fixture.path).unwrap() else {
                    panic!("record unreadable");
                };
                assert!(record.active && record.retention_fence);
            }
        }
    }

    #[test]
    fn conditional_checkpoint_invalidation_handles_both_files() {
        let fixture = Fixture::new();
        let candidate = fixture.candidate(1, 2, 0);
        fixture.stage(&candidate);
        let checksum: &[u8; 64] = candidate.bytes[..64].try_into().unwrap();
        let records = std::fs::read(receipts_path(&fixture.path)).unwrap();
        let mut different = *checksum;
        different[0] ^= 1;
        for (generation, checksum) in [(1, checksum), (0, &different)] {
            assert!(matches!(
                invalidate_if_current(&fixture.path, generation, 0, checksum).unwrap(),
                ConditionalInvalidation::Changed
            ));
            assert_eq!(
                std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                candidate.bytes
            );
            assert_eq!(
                std::fs::read(receipts_path(&fixture.path)).unwrap(),
                records
            );
            assert_eq!(
                read_authority(&fixture.path).unwrap(),
                Authority::Readable(InvalidationRecord::default())
            );
        }
        assert!(matches!(
            invalidate_if_current(&fixture.path, 0, 0, checksum).unwrap(),
            ConditionalInvalidation::Invalidated(1)
        ));
        assert!(!checkpoint_path(&fixture.path).exists());
        assert!(!receipts_path(&fixture.path).exists());
        assert_eq!(
            read_authority(&fixture.path).unwrap(),
            Authority::Readable(InvalidationRecord {
                generation: 1,
                active: true,
                retention_fence: false
            })
        );
    }

    #[test]
    fn invalidation_lock_failure_cannot_establish_quarantine() {
        let fixture = Fixture::new();
        let candidate = fixture.candidate(1, 2, 0);
        fixture.stage(&candidate);
        std::fs::create_dir(suffixed(&checkpoint_path(&fixture.path), ".lock")).unwrap();
        assert!(matches!(
            invalidate(&fixture.path),
            Err(InvalidationError::QuarantineFailed(_))
        ));
        #[cfg(feature = "scenario")]
        assert!(matches!(
            invalidate_with_hooks(&fixture.path, &InvalidationHooks::default()),
            Err(InvalidationError::QuarantineFailed(_))
        ));
        assert_eq!(
            std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
            candidate.bytes
        );
        // The preparation CLI still reports its own precondition failures as ordinary I/O.
        assert!(matches!(
            invalidate_if_current(
                &fixture.path,
                0,
                0,
                candidate.bytes[..64].try_into().unwrap()
            ),
            Err(InvalidationError::Io(_))
        ));
    }

    #[test]
    fn orphan_temporary_file_does_not_block_publication() {
        let fixture = Fixture::new();
        fixture.record(4, true);
        let candidate = fixture.candidate(1, 2, 4);
        let other_pid = u64::from(std::process::id()) + 1;
        let mut kept = Vec::new();
        for target in [checkpoint_path(&fixture.path), record_path(&fixture.path)] {
            std::fs::write(
                target.with_extension(format!("tmp.{}", std::process::id())),
                b"orphan",
            )
            .unwrap();
            let other = target.with_extension(format!("tmp.{other_pid}"));
            std::fs::write(&other, b"other process").unwrap();
            kept.push(other);
        }
        assert_eq!(
            checkpoint_path(&fixture.path).with_extension(format!("tmp.{}", std::process::id())),
            fixture
                .path
                .with_extension(format!("log.tmp.{}", std::process::id()))
        );
        let published = receipt(attempt(&candidate, &mut DurableFinalization).unwrap());
        assert_eq!(published.capture_unix_ms, CAPTURE);
        assert_eq!(
            std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
            candidate.bytes
        );
        for path in kept {
            assert_eq!(std::fs::read(path).unwrap(), b"other process");
        }
        assert_eq!(
            read_authority(&fixture.path).unwrap(),
            Authority::Readable(InvalidationRecord {
                generation: 4,
                active: false,
                retention_fence: false
            })
        );
    }

    #[test]
    fn equal_candidate_rewrite_completes_durability() {
        for active in [false, true] {
            for fault in [
                Fault::CheckpointBeforeWrite,
                Fault::CheckpointAfterRename,
                Fault::RecordBeforeWrite,
                Fault::RecordAfterRename,
            ] {
                if !active && matches!(fault, Fault::RecordBeforeWrite | Fault::RecordAfterRename) {
                    continue;
                }
                let fixture = Fixture::new();
                fixture.record(2, active);
                let candidate = fixture.candidate(1, 2, 2);
                let bytes = candidate.bytes.clone();
                let mut seam = Failure::new(fault);
                assert!(matches!(
                    attempt(&candidate, &mut seam),
                    Err(PublishError::Io(_))
                ));
                assert_eq!(candidate.bytes, bytes); // neither failure consumes nor reserializes it
                let published = receipt(attempt(&candidate, &mut seam).unwrap());
                assert_eq!(seam.checkpoint_writes, 2); // equal visible artifact is rewritten
                assert_eq!(published.capture_unix_ms, CAPTURE);
                assert_eq!(published.published_unix_ms, PUBLISHED);
                assert_eq!(
                    std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                    bytes
                );
                assert_eq!(
                    read_authority(&fixture.path).unwrap(),
                    Authority::Readable(InvalidationRecord {
                        generation: 2,
                        active: false,
                        retention_fence: false
                    })
                );
            }
        }
    }

    #[test]
    fn active_equal_binding_replaces_wrong_prefix_and_clears() {
        let fixture = Fixture::new();
        let mut data = fixture.data(1, 2);
        data.prefix_blake3 = blake3::hash(b"wrong").to_hex().to_string();
        let wrong = serialize(data, 1, CAPTURE, 0).unwrap();
        fixture.stage(&wrong);
        fixture.record(1, true);
        let candidate = fixture.candidate(1, 2, 1);
        receipt(attempt(&candidate, &mut DurableFinalization).unwrap());
        assert_eq!(
            std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
            candidate.bytes
        );
        assert_eq!(
            read_authority(&fixture.path).unwrap(),
            Authority::Readable(InvalidationRecord {
                generation: 1,
                active: false,
                retention_fence: false
            })
        );
    }

    #[test]
    fn unreadable_invalidation_leaves_surviving_checkpoint_unchanged() {
        for present in [false, true] {
            let fixture = Fixture::new();
            let candidate = fixture.candidate(1, 2, 0);
            if present {
                fixture.stage(&candidate);
            }
            std::fs::write(record_path(&fixture.path), b"unreadable").unwrap();
            assert!(matches!(
                invalidate(&fixture.path),
                Err(InvalidationError::QuarantineFailed(_))
            ));
            assert_eq!(checkpoint_path(&fixture.path).exists(), present);
            assert_eq!(receipts_path(&fixture.path).exists(), present);
            assert_eq!(
                read_authority(&fixture.path).unwrap(),
                Authority::Unreadable
            );
            assert_eq!(
                attempt(&candidate, &mut DurableFinalization).unwrap(),
                PublishOutcome::Refused(RefusalReason::UnreadableRecord)
            );
        }
    }

    #[test]
    fn authority_read_errors_are_not_generation_zero() {
        let fixture = Fixture::new();
        let candidate = fixture.candidate(1, 2, 0);
        fixture.stage(&candidate);
        std::fs::create_dir(record_path(&fixture.path)).unwrap();
        assert!(read_authority(&fixture.path).is_err());
        assert!(matches!(
            attempt(&candidate, &mut DurableFinalization),
            Err(PublishError::Io(_))
        ));
        assert!(matches!(
            invalidate(&fixture.path),
            Err(InvalidationError::QuarantineFailed(_))
        ));
        #[cfg(feature = "scenario")]
        assert!(matches!(
            invalidate_with_hooks(&fixture.path, &InvalidationHooks::default()),
            Err(InvalidationError::QuarantineFailed(_))
        ));
        assert!(matches!(
            invalidate_if_current(
                &fixture.path,
                0,
                0,
                candidate.bytes[..64].try_into().unwrap()
            ),
            Err(InvalidationError::Io(_))
        ));
        assert_eq!(
            std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
            candidate.bytes
        );
    }

    fn retained_authority(fixture: &Fixture) -> RetentionAuthority {
        use pe_event_log::{RetentionBoundary, RetentionPin, TailBinding};
        let first = &fixture.tails[0];
        let first_frame = fixture.data(0, 3).receipts.remove(0);
        RetentionAuthority {
            format_version: 1,
            epoch: 1,
            advanced_at: 1_700_000_000,
            boundary: RetentionBoundary {
                sequence: pe_core_types::EventSeq(1),
                offset: first.physical_tail,
            },
            chain_head: first.last_hash,
            pins: vec![RetentionPin {
                sequence: pe_core_types::EventSeq(0),
                offset: first_frame.byte_offset.unwrap(),
                hash: first.last_hash,
                predecessor_hash: blake3::Hash::from_bytes([0; 32]),
                reducer: false,
                wallet: None,
            }],
            retained_tail: TailBinding::from(&fixture.tails[2]),
            feed: vec![],
        }
    }

    #[test]
    fn retention_epoch_replaces_same_tail_digest_and_refuses_old_candidates() {
        let fixture = Fixture::new();
        let old = fixture.candidate(2, 3, 0);
        fixture.stage(&old);
        let mut data = fixture.data(2, 3);
        let authority = retained_authority(&fixture);
        authority.write(&fixture.path).unwrap();
        data.activation = fixture.tails[0].clone();
        data.prefix_blake3 =
            pe_event_log::Scanner::hash_prefix(&fixture.path, data.tail.physical_tail)
                .unwrap()
                .finalize()
                .to_hex()
                .to_string();
        let next = serialize(data, 0, CAPTURE, 1).unwrap();
        let prefix = std::fs::read(receipts_path(&fixture.path)).unwrap()[..80].to_vec();
        assert_ne!(old.prefix_blake3, next.prefix_blake3);
        receipt(attempt(&next, &mut DurableFinalization).unwrap());
        let body: serde_json::Value = serde_json::from_slice(&next.bytes[65..]).unwrap();
        assert_eq!(body["format_version"], 3);
        assert_eq!(body["retention_epoch"], 1);
        assert_eq!(
            &std::fs::read(receipts_path(&fixture.path)).unwrap()[..80],
            prefix
        );
        for present in [true, false] {
            if !present {
                std::fs::remove_file(checkpoint_path(&fixture.path)).unwrap();
            }
            assert_eq!(
                attempt(&old, &mut DurableFinalization).unwrap(),
                PublishOutcome::RetentionChanged {
                    candidate: 0,
                    current: 1
                }
            );
            assert!(matches!(
                invalidate_if_current(&fixture.path, 0, 0, old.bytes[..64].try_into().unwrap())
                    .unwrap(),
                ConditionalInvalidation::Changed
            ));
        }
    }

    #[test]
    fn fenced_invalidation_and_quiesced_recovery_preserve_receipts_prefix_at_every_step() {
        for recovery in [false, true] {
            // Record before/after rename, checkpoint unlink, receipt trim/fsync and each directory sync.
            for step in 0..=7 {
                let fixture = Fixture::new();
                let old = fixture.candidate(2, 3, 0);
                fixture.stage(&old);
                install_retention_fence(&fixture.path).unwrap();
                retained_authority(&fixture).write(&fixture.path).unwrap();
                let prefix = std::fs::read(receipts_path(&fixture.path)).unwrap()[..80].to_vec();
                let old_record = std::fs::read(record_path(&fixture.path)).unwrap();
                struct BoundaryFailure {
                    next: usize,
                    fail: usize,
                }
                impl BoundaryFailure {
                    fn check(&mut self) -> io::Result<()> {
                        let step = self.next;
                        self.next += 1;
                        if step == self.fail {
                            Err(io::Error::other("injected finalization failure"))
                        } else {
                            Ok(())
                        }
                    }
                }
                impl Finalization for BoundaryFailure {
                    fn record_write(&mut self, path: &Path, bytes: &[u8]) -> io::Result<()> {
                        self.check()?;
                        crate::qualification::write_report(path, bytes)?;
                        self.check()
                    }
                    fn checkpoint_remove(&mut self, path: &Path) -> io::Result<bool> {
                        self.check()?;
                        remove_if_present(path)
                    }
                    fn receipts_trim(&mut self, file: &File, length: u64) -> io::Result<()> {
                        self.check()?;
                        file.set_len(length)
                    }
                    fn receipts_sync(&mut self, file: &File) -> io::Result<()> {
                        self.check()?;
                        file.sync_all()
                    }
                    fn sync_directory(&mut self, path: &Path) -> io::Result<()> {
                        self.check()?;
                        sync_directory(path)
                    }
                }
                let mut seam = BoundaryFailure {
                    next: 0,
                    fail: step,
                };
                if recovery {
                    assert!(recover_with_finalization(&fixture.path, &mut seam).is_err());
                } else {
                    assert!(matches!(
                        invalidate_locked(&fixture.path, &mut seam),
                        Err(InvalidationError::QuarantineFailed(_))
                    ));
                }
                assert_eq!(
                    &std::fs::read(receipts_path(&fixture.path)).unwrap()[..80],
                    prefix
                );
                let Authority::Readable(record) = read_authority(&fixture.path).unwrap() else {
                    panic!("fence lost");
                };
                assert!(record.retention_fence);
                if step == 0 {
                    assert_eq!(
                        std::fs::read(record_path(&fixture.path)).unwrap(),
                        old_record
                    );
                    assert_eq!(
                        std::fs::read(checkpoint_path(&fixture.path)).unwrap(),
                        old.bytes
                    );
                    assert_eq!(
                        std::fs::metadata(receipts_path(&fixture.path))
                            .unwrap()
                            .len(),
                        240
                    );
                } else {
                    assert!(record.active);
                    assert_eq!(
                        attempt(&old, &mut DurableFinalization).unwrap(),
                        PublishOutcome::GenerationChanged {
                            candidate: 0,
                            current: 1
                        }
                    );
                }
                recover_quiesced(&fixture.path).unwrap();
                assert_eq!(std::fs::read(receipts_path(&fixture.path)).unwrap(), prefix);
            }
        }
    }

    #[test]
    fn fence_refuses_old_record_codec_and_epoch_zero_preparation_keeps_old_format() {
        #[derive(Deserialize)]
        #[serde(deny_unknown_fields)]
        struct OldRecord {
            #[serde(rename = "generation")]
            _generation: u64,
            #[serde(rename = "active")]
            _active: bool,
        }
        let fixture = Fixture::new();
        let candidate = fixture.candidate(2, 3, 0);
        receipt(attempt(&candidate, &mut DurableFinalization).unwrap());
        assert!(!record_path(&fixture.path).exists());
        let body: serde_json::Value = serde_json::from_slice(&candidate.bytes[65..]).unwrap();
        assert_eq!(body["format_version"], 2);
        assert!(body.get("retention_epoch").is_none());
        install_retention_fence(&fixture.path).unwrap();
        let bytes = std::fs::read(record_path(&fixture.path)).unwrap();
        assert!(serde_json::from_slice::<OldRecord>(&bytes).is_err());
        invalidate(&fixture.path).unwrap();
        assert!(
            serde_json::from_slice::<OldRecord>(
                &std::fs::read(record_path(&fixture.path)).unwrap()
            )
            .is_err()
        );
    }

    #[test]
    fn quiesced_recovery_orders_active_record_before_removal() {
        for fail_at in 0..=3 {
            let fixture = Fixture::new();
            let candidate = fixture.candidate(1, 2, 0);
            fixture.stage(&candidate);
            install_retention_fence(&fixture.path).unwrap();
            struct OrderedRecovery {
                path: PathBuf,
                calls: usize,
                fail_at: usize,
            }
            impl Finalization for OrderedRecovery {
                fn sync_directory(&mut self, target: &Path) -> io::Result<()> {
                    self.calls += 1;
                    let Authority::Readable(record) = read_authority(&self.path)? else {
                        panic!("unreadable recovery record");
                    };
                    assert!(record.active && record.retention_fence);
                    if self.calls == 1 {
                        assert!(checkpoint_path(&self.path).exists());
                        assert!(receipts_path(&self.path).exists());
                    } else {
                        assert!(!checkpoint_path(&self.path).exists());
                    }
                    if self.calls == self.fail_at {
                        return Err(io::Error::other("recovery directory sync"));
                    }
                    sync_directory(target)
                }
            }
            let mut seam = OrderedRecovery {
                path: fixture.path.clone(),
                calls: 0,
                fail_at,
            };
            assert_eq!(
                recover_with_finalization(&fixture.path, &mut seam).is_ok(),
                fail_at == 0
            );
            assert_eq!(
                attempt(&candidate, &mut DurableFinalization).unwrap(),
                PublishOutcome::GenerationChanged {
                    candidate: 0,
                    current: 1
                }
            );
            let recovered = recover_quiesced(&fixture.path).unwrap();
            assert!(!recovered.record_removed);
            assert!(read_authority(&fixture.path).unwrap().generation().unwrap() >= 1);
            assert!(!read_authority(&fixture.path).unwrap().permits_checkpoint());
        }
    }

    #[test]
    fn quiesced_recovery_procedure() {
        let fixture = Fixture::new();
        let candidate = fixture.candidate(1, 2, 0);
        fixture.stage(&candidate);
        std::fs::write(record_path(&fixture.path), b"quarantine").unwrap();
        let recovered = recover_quiesced(&fixture.path).unwrap();
        assert!(recovered.checkpoint_removed && recovered.receipts_removed);
        assert!(!recovered.record_removed);
        assert!(!checkpoint_path(&fixture.path).exists());
        let Authority::Readable(record) = read_authority(&fixture.path).unwrap() else {
            panic!("unreadable recovery record");
        };
        assert!(record.active && record.retention_fence);
        receipt(
            attempt(
                &fixture.candidate(1, 2, record.generation),
                &mut DurableFinalization,
            )
            .unwrap(),
        );
        assert!(read_authority(&fixture.path).unwrap().permits_checkpoint());
        assert!(
            matches!(read_authority(&fixture.path).unwrap(), Authority::Readable(record) if record.retention_fence)
        );
    }
}
