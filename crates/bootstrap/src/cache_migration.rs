//! Resumable, generation-sealed wallet-cache migration and fixed-path cutover (#544, #545).
//!
//! Version one remains available only as `*_v1_sealed` audit tables. Version-two
//! consumers use the typed `activity_groups_v2` and CLOB payout APIs; no Rust API
//! unions the generations. This makes a cross-generation ranking/state read a
//! schema/API error instead of a filter callers can forget.

/// Settled read bound for fresh cache collection: the venue may still be
/// indexing the newest seconds (`activity_settle_lag_secs` in the glossary).
pub const ACTIVITY_SETTLE_LAG_SECS: i64 = 120;

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::future::Future;
use std::io::{Read as _, Write as _};
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::str::FromStr as _;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::sync_channel;
use std::sync::{Arc, OnceLock};
use std::thread;
use std::time::{Duration, Instant};

use futures::{StreamExt as _, stream};
#[cfg(feature = "scenario")]
use pe_core_types::Side;
use pe_core_types::{
    CollateralAmount, MarketId, MarketOutcomeId, OutcomeId, ReconstructionQuality, ShareAmount,
    SourceTimestamp, VenueMarketId, WalletAddress,
};
use pe_position_ledger::{
    EntryClassification, LedgerEffect, LedgerError, LedgerMutation, PositionLedger,
};
#[cfg(feature = "scenario")]
use pe_position_ledger::{SecondVerdict, classify_complete_historical_second};
use pe_source_core::SourceError;
use pe_source_polymarket_public::{
    ACTIVITY_PARSER_VERSION, ACTIVITY_SCHEMA_VERSION, ActivityAggregate, ActivitySemanticRevision,
    ActivityType, PriceWeightedShareAmount, ReconciliationPageEvidence,
    SourceActivityGroupComponents, SourceActivityGroupId,
};
use pe_source_polymarket_public::{
    ActivityParseError, ActivityReadError, ActivityRowAnomalyKind, ActivityWindowInvalidation,
    CLOB_RESOLUTION_PARSER_VERSION, CLOB_RESOLUTION_SCHEMA_VERSION, ClobCoverageManifest,
    ClobToken, ReconciliationFetcher, activity_window_end_with_acceptance, aggregate_activity_rows,
    fetch_activity_window_semantic_with_acceptance, fetch_complete_activity_semantic,
};
use rusqlite::{Connection, OpenFlags, OptionalExtension as _, params};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest as _, Sha256};
use time::OffsetDateTime;
use tokio::sync::{mpsc, oneshot};

mod aggregate_scan;
mod digests;
mod incremental;
#[cfg(feature = "scenario")]
pub use incremental::history_read_ahead::{
    HistoryReadAheadAction, HistoryReadAheadEvent, Point as HistoryReadAheadPoint,
    Resource as HistoryReadAheadResource, set_history_read_ahead_hook_for_test,
};
#[cfg(feature = "scenario")]
mod measurement;
mod projection_digest;
mod projection_v3;
mod seed;
pub use projection_v3::{ClassificationReport, ExportProjectionSummary, UnresolvedAnomaly};
pub use seed::{SeedPlan, SeededCacheReport, require_init_roles};
#[cfg(target_os = "linux")]
mod walk_prefetch;
use digests::{JsonArrayDigest, ReceiptSetDigest};
use incremental::{
    CollectionProof, HistoryProofCaller, HistoryProofCarry, HistoryReuseRefusal,
    commit_incremental_wallet, generation_identity, manifest_link, record_completed_manifest,
};

use crate::cache::{
    CACHE_SCHEMA_VERSION_BULK_ROOT, CACHE_SCHEMA_VERSION_V1, CACHE_SCHEMA_VERSION_V2,
    REQUIRED_TRADES_INDEXES, WalletCache, reject_bulk_root,
};
use crate::config::BootstrapConfig;
use crate::error::BootstrapError;
use crate::lock::{ForgeActivationLocks, ForgeLockHandoff};
use crate::reclamation_evidence::{
    ReclamationEvidenceReport, capture as capture_reclamation_evidence, eval_results_dir_for_cache,
};

const CACHE_BUILD_MANIFEST_VERSION: u32 = 1;
const FROZEN_PAYLOAD_REFERENCE_VERSION: u32 = 1;
const FINAL_STAGE_RECORD_VERSION: u32 = 2;
const RANKER_CLASSIFIER_VERSION: u32 = 7;
const FRESH_COLLECTION_VERSION: u32 = 1;
/// Wallet reads in flight during activity collection (`activity_collection_wallet_fetches`
/// in `docs/_GLOSSARY.md`). Each wallet pages serially, so this width sets throughput
/// until the fetcher's shared rate gate binds; it leaves the gate's budget unchanged.
const MAX_ACTIVITY_WALLET_FETCHES: usize = 32;
/// Shared proved walk rows held through wallet commit (`docs/_GLOSSARY.md`).
const ACTIVITY_WALK_HELD_ROWS: u64 = 2_000_000;
/// Wallets whose infra mark no cache still holds (#826); the binary carries the file it was built with.
const EVER_INFRA_SUPPLEMENT: &str = include_str!("../../../deploy/forge/ever-infra-wallets.txt");
/// Receipt reason of a wallet excluded because it ever carried an infra mark (#826).
const INFRA_EXCLUSION_REASON: &str = "infra exclusion (owner 2026-10-31)";

/// The supplement's wallets: one lowercase `0x` + 40 hex per line, `#` comment lines.
fn parse_ever_infra_supplement(text: &str) -> Result<BTreeSet<String>, BootstrapError> {
    let mut wallets = BTreeSet::new();
    for line in text.lines() {
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let canonical = line.strip_prefix("0x").is_some_and(|hex| {
            hex.len() == 40
                && hex
                    .bytes()
                    .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
        });
        if !canonical || !wallets.insert(line.to_owned()) {
            return invalid(format!(
                "ever-infra supplement line is not a new canonical wallet: {line}"
            ));
        }
    }
    Ok(wallets)
}

/// Every wallet that ever carried an infra mark (#826): the cache's infra tombstones and live
/// flags plus the supplement. Collection never reads, repairs or rescans one.
fn ever_infra_wallets(connection: &Connection) -> Result<BTreeSet<String>, BootstrapError> {
    let mut wallets = parse_ever_infra_supplement(EVER_INFRA_SUPPLEMENT)?;
    let mut statement = connection.prepare(
        "SELECT wallet_hex FROM purged_wallets WHERE reason = 'infra'
         UNION SELECT wallet_hex FROM wallets WHERE is_infra = 1",
    )?;
    for wallet in statement.query_map([], |row| row.get::<_, String>(0))? {
        wallets.insert(wallet?);
    }
    Ok(wallets)
}

struct ActivityCollectionLimits {
    wallet_budget: Option<Duration>,
    held_rows: Arc<AtomicU64>,
}

impl From<Option<Duration>> for ActivityCollectionLimits {
    fn from(wallet_budget: Option<Duration>) -> Self {
        Self {
            wallet_budget,
            held_rows: Arc::new(AtomicU64::new(0)),
        }
    }
}

struct HeldWalkRows {
    count: Arc<AtomicU64>,
    rows: u64,
}

impl HeldWalkRows {
    fn keep(&mut self, rows: usize) -> Result<(), BootstrapError> {
        let rows = u64::try_from(rows).map_err(|_| BootstrapError::Internal)?;
        self.rows = checked_activity_count(self.rows, rows)?;
        self.count.fetch_add(rows, Ordering::SeqCst);
        Ok(())
    }
}

impl Drop for HeldWalkRows {
    fn drop(&mut self) {
        self.count.fetch_sub(self.rows, Ordering::SeqCst);
    }
}

struct CompletionSendWait<'a> {
    started: Instant,
    elapsed: &'a AtomicU64,
    error: &'a OnceLock<BootstrapError>,
}

impl Drop for CompletionSendWait<'_> {
    fn drop(&mut self) {
        let Ok(millis) = u64::try_from(self.started.elapsed().as_millis()) else {
            let _ = self.error.set(BootstrapError::Internal);
            return;
        };
        if self
            .elapsed
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |elapsed| {
                elapsed.checked_add(millis)
            })
            .is_err()
        {
            let _ = self.error.set(BootstrapError::Internal);
        }
    }
}
/// Retained identity field (`activity_quiet_after_secs` in `docs/_GLOSSARY.md`); schedules no reads.
const QUIET_AFTER_SECS: i64 = 2_592_000;
/// Retained identity field (`activity_repoll_period_secs` in `docs/_GLOSSARY.md`); schedules no reads.
const REPOLL_PERIOD_SECS: i64 = 604_800;
const ACTIVITY_ID_INDEX_SQL: &str = "CREATE UNIQUE INDEX idx_activity_groups_v2_source_trade_id
    ON activity_groups_v2(source_trade_id COLLATE BINARY)";

const HISTORY_V3_SCHEMA: &str = "CREATE TABLE activity_wallet_history_v3 (
    wallet_hex TEXT PRIMARY KEY, generation INTEGER NOT NULL,
    newest_source_unix INTEGER NULL, newest_trade_unix INTEGER NULL,
    aggregate_count INTEGER NOT NULL, source_row_count INTEGER NOT NULL,
    ordered_digest TEXT NOT NULL, scope_drops_json TEXT NOT NULL)";
const HISTORY_GUARDED_TABLES: [&str; 5] = [
    "activity_groups_v2",
    "activity_wallet_coverage_staging_v2",
    "activity_coverage_manifests_v2",
    "activity_wallet_history_v3",
    "cache_v2_migration_state",
];

struct HistoryWriteAuthorization(Arc<AtomicBool>);

impl Drop for HistoryWriteAuthorization {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Relaxed);
    }
}

fn register_history_authorization(
    connection: &Connection,
    flag: Arc<AtomicBool>,
) -> Result<(), BootstrapError> {
    connection.create_scalar_function(
        "pe_history_write_authorized",
        0,
        rusqlite::functions::FunctionFlags::SQLITE_UTF8,
        move |_| Ok(flag.load(Ordering::Relaxed)),
    )?;
    Ok(())
}

// The flag is private to this connection and is reset even on rollback/error.
fn authorize_history_writes(
    transaction: &rusqlite::Transaction<'_>,
) -> Result<HistoryWriteAuthorization, BootstrapError> {
    let flag = Arc::new(AtomicBool::new(true));
    register_history_authorization(transaction, Arc::clone(&flag))?;
    Ok(HistoryWriteAuthorization(flag))
}

fn history_trigger_sql(table: &str, operation: &str) -> String {
    format!(
        "CREATE TRIGGER pe_history_{table}_{} BEFORE {operation} ON {table}
        BEGIN SELECT CASE WHEN pe_history_write_authorized() != 1
        THEN RAISE(ABORT, 'unauthorized history write') END; END",
        operation.to_ascii_lowercase()
    )
}

fn create_history_v3(connection: &Connection) -> Result<(), BootstrapError> {
    connection.execute_batch(HISTORY_V3_SCHEMA)?;
    for table in HISTORY_GUARDED_TABLES {
        for operation in ["INSERT", "UPDATE", "DELETE"] {
            connection.execute_batch(&history_trigger_sql(table, operation))?;
        }
    }
    verify_history_write_guards(connection)
}

fn verify_history_write_guards(connection: &Connection) -> Result<(), BootstrapError> {
    let carried = seed::has_seed_drops(connection)?.then_some(&seed::SEED_DROPS_TABLE);
    for table in HISTORY_GUARDED_TABLES.iter().chain(carried) {
        for operation in ["INSERT", "UPDATE", "DELETE"] {
            let stored: Option<String> = connection.query_row(
                "SELECT sql FROM sqlite_schema WHERE type = 'trigger' AND name = ?1 AND tbl_name = ?2",
                params![format!("pe_history_{table}_{}", operation.to_ascii_lowercase()), table],
                |row| row.get(0),
            ).optional()?;
            if stored.as_deref() != Some(history_trigger_sql(table, operation).as_str()) {
                return invalid(format!(
                    "history write-authorization trigger mismatch for {table}"
                ));
            }
        }
    }
    Ok(())
}

#[cfg(feature = "scenario")]
thread_local! {
    static HISTORY_ELIGIBILITY_ERROR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Make the next admission's optional eligibility query fail on this scenario thread.
#[cfg(feature = "scenario")]
pub fn fail_history_reuse_eligibility_for_test() {
    HISTORY_ELIGIBILITY_ERROR.with(|fail| fail.set(true));
}

fn history_reuse_eligibility(connection: &Connection) -> Option<HistoryReuseRefusal> {
    check_history_reuse_eligibility(connection)
        .unwrap_or(Some(HistoryReuseRefusal::EligibilityUnavailable))
}

fn check_history_reuse_eligibility(
    connection: &Connection,
) -> Result<Option<HistoryReuseRefusal>, BootstrapError> {
    #[cfg(feature = "scenario")]
    if HISTORY_ELIGIBILITY_ERROR.with(|fail| fail.replace(false)) {
        connection.prepare("SELECT FROM pe_injected_eligibility_error")?;
    }
    let carried = seed::has_seed_drops(connection)?.then_some(&seed::SEED_DROPS_TABLE);
    let mut expected = BTreeMap::new();
    for table in HISTORY_GUARDED_TABLES.iter().chain(carried) {
        for operation in ["INSERT", "UPDATE", "DELETE"] {
            expected.insert(
                format!("pe_history_{table}_{}", operation.to_ascii_lowercase()),
                history_trigger_sql(table, operation),
            );
        }
    }
    let actual = connection
        .prepare("SELECT name, sql FROM sqlite_schema WHERE type = 'trigger'")?
        .query_map([], |row| {
            Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
        })?
        .collect::<Result<BTreeMap<_, _>, _>>()?;
    let temp_triggers: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_temp_schema WHERE type = 'trigger')",
        [],
        |row| row.get(0),
    )?;
    if actual != expected || temp_triggers {
        return Ok(Some(HistoryReuseRefusal::UnexpectedTrigger));
    }
    let mut tables = connection.prepare(
        "SELECT name, 'main' FROM sqlite_schema WHERE type = 'table'
         UNION ALL SELECT name, 'temp' FROM sqlite_temp_schema WHERE type = 'table'",
    )?;
    let mut tables = tables.query([])?;
    let mut keys =
        connection.prepare("SELECT on_update, on_delete FROM pragma_foreign_key_list(?1, ?2)")?;
    while let Some(table) = tables.next()? {
        let name: String = table.get(0)?;
        let schema: String = table.get(1)?;
        let mut actions = keys.query(params![name, schema])?;
        while let Some(action) = actions.next()? {
            for column in [0, 1] {
                let action: String = action.get(column)?;
                if matches!(action.as_str(), "CASCADE" | "SET NULL" | "SET DEFAULT") {
                    return Ok(Some(HistoryReuseRefusal::ReferentialAction));
                }
            }
        }
    }
    Ok(None)
}

// Checked once per stable proof, using the phase's authoritative commitment.
fn verify_history_certificates(connection: &Connection) -> Result<(), BootstrapError> {
    let Some(identity) =
        fresh_collection_record(connection)?.filter(|record| record.history_format_three())
    else {
        return Ok(());
    };
    verify_history_write_guards(connection)?;
    let (phase, inputs): (String, Option<String>) = connection.query_row(
        "SELECT phase, ranker_projection_inputs_json FROM cache_v2_migration_state WHERE singleton = 1",
        [], |row| Ok((row.get(0)?, row.get(1)?)),
    )?;
    let finalized = inputs
        .map(|json| serde_json::from_str::<Value>(&json))
        .transpose()?;
    let expected = if phase == "finalized" {
        finalized
            .as_ref()
            .and_then(|value| value.get("certificate_digest"))
            .and_then(Value::as_str)
    } else {
        identity.certified_digest.as_deref()
    }
    .ok_or_else(|| BootstrapError::Invalid {
        message: "activity_wallet_history_v3 certificate commitment missing".to_owned(),
    })?;
    validate_hex_sha256(expected, "certificate digest")?;
    let observed = digests::certificate_digest(connection)?;
    if observed != expected {
        return invalid(format!(
            "activity_wallet_history_v3 certificate digest mismatch: expected {expected}, observed {observed}"
        ));
    }
    Ok(())
}

const V2_SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS sealed_generation_manifests (
    generation                 INTEGER PRIMARY KEY NOT NULL CHECK(generation = 1),
    input_manifest_sha256      TEXT    NOT NULL,
    source_bounds_json         TEXT    NOT NULL,
    cursors_json               TEXT    NOT NULL,
    hashes_json                TEXT    NOT NULL,
    legacy_trade_count         INTEGER NOT NULL,
    legacy_resolution_count    INTEGER NOT NULL,
    legacy_cursor_count        INTEGER NOT NULL,
    sealed_at_unix             INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS activity_coverage_manifests_v2 (
    generation          INTEGER PRIMARY KEY NOT NULL,
    reference_sha256    TEXT    NOT NULL,
    wallet_count        INTEGER NOT NULL,
    receipt_set_digest  TEXT    NOT NULL,
    aggregate_digest    TEXT    NOT NULL,
    source_row_count    INTEGER NOT NULL,
    source_bounds_json  TEXT    NOT NULL,
    cursors_json        TEXT    NOT NULL,
    page_hashes_json    TEXT    NOT NULL,
    group_count         INTEGER NOT NULL,
    schema_version      INTEGER NOT NULL CHECK(schema_version = 2),
    parser_version      INTEGER NOT NULL CHECK(parser_version = 2),
    completed_at_unix   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS activity_wallet_coverage_staging_v2 (
    generation                INTEGER NOT NULL,
    wallet_hex               TEXT    NOT NULL,
    reference_sha256         TEXT    NOT NULL,
    fixed_end_unix           INTEGER NOT NULL,
    page_evidence_json       TEXT    NOT NULL,
    ordered_aggregate_digest TEXT    NOT NULL,
    source_row_count         INTEGER NOT NULL,
    aggregate_count          INTEGER NOT NULL,
    schema_version           INTEGER NOT NULL CHECK(schema_version = 2),
    parser_version           INTEGER NOT NULL CHECK(parser_version = 2),
    completed_at_unix        INTEGER NOT NULL,
    -- Set when the venue's history for this wallet could not be read
    -- deterministically; the wallet is excluded from this generation (#588).
    exclusion_reason         TEXT    NULL,
    PRIMARY KEY (generation, wallet_hex)
);

CREATE TABLE IF NOT EXISTS activity_groups_v2 (
    source_trade_id                  TEXT    NOT NULL
        CHECK(substr(source_trade_id, 1, 3) = 'g2:'),
    coverage_generation             INTEGER NOT NULL,
    semantic_revision               TEXT    NOT NULL,
    components_json                 TEXT    NOT NULL,
    wallet_hex                      TEXT    NOT NULL,
    transaction_hash                TEXT    NOT NULL,
    activity_type                   TEXT    NOT NULL,
    condition_id                    TEXT    NULL,
    asset                           TEXT    NULL,
    outcome_id                      INTEGER NULL,
    side                            TEXT    NULL CHECK(side IN ('buy','sell')),
    row_count                       INTEGER NOT NULL CHECK(row_count > 0),
    share_amount_str                TEXT    NOT NULL,
    price_weighted_share_amount_str TEXT    NOT NULL,
    source_usdc_amount_str          TEXT    NOT NULL,
    source_time_unix                INTEGER NOT NULL,
    is_combo                        INTEGER NOT NULL CHECK(is_combo IN (0,1)),
    schema_version                  INTEGER NOT NULL CHECK(schema_version = 2),
    parser_version                  INTEGER NOT NULL CHECK(parser_version = 2)
);
-- Wallet/time/ID serves collection, resume and ordered wallet reads; the unique
-- ID index serves deduplication and projection joins. No production reader selects
-- activity by condition, so omit its index. On Forge, a 761-second undisturbed
-- collection sample from /proc/<pid>/io and staging receipts measured 1,535
-- committed rows/s, 25,188 physical write bytes per roughly 1.1 KB logical row,
-- 2,506 physical read bytes/row and 38.7 MB/s writes (222.6 GB candidate,
-- 15.9 GB host memory). The model assumes one randomly placed index leaf per row:
-- a WAL frame carries a whole 4,096-byte page plus a 24-byte frame header, then
-- checkpoint writes the page back, or about 8,216 bytes/row for the removed
-- condition index, about a third of the measured total. This saving is an
-- estimate, not a measurement, pending a before-and-after comparison of physical
-- write bytes per committed row on the same collection. Ordinary collection
-- retains immediate uniqueness; an explicitly admitted bulk root defers it.
CREATE INDEX IF NOT EXISTS idx_activity_groups_v2_wallet_time
    ON activity_groups_v2(wallet_hex, source_time_unix, source_trade_id);

CREATE TABLE IF NOT EXISTS ranker_entries_v2 (
    source_trade_id       TEXT PRIMARY KEY NOT NULL
        CHECK(substr(source_trade_id, 1, 3) = 'g2:'),
    activity_generation  INTEGER NOT NULL,
    classifier_version   INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS cache_frozen_payload_verifications (
    reference_sha256          TEXT PRIMARY KEY NOT NULL,
    active_wallets_json       TEXT    NOT NULL,
    freshness_json            TEXT    NOT NULL,
    legacy_trade_count        INTEGER NOT NULL,
    cross_generation_matches  INTEGER NOT NULL CHECK(cross_generation_matches = 0),
    activity_generation       INTEGER NULL,
    fixed_end_unix            INTEGER NULL,
    verified_at_unix          INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS cache_v2_migration_state (
    singleton              INTEGER PRIMARY KEY NOT NULL CHECK(singleton = 1),
    phase                  TEXT    NOT NULL CHECK(phase IN (
        'schema_sealed','frozen_payload_verified','finalized'
    )),
    input_manifest_sha256  TEXT    NOT NULL,
    ranker_projection_count INTEGER NULL,
    ranker_projection_digest TEXT NULL,
    ranker_classifier_version INTEGER NULL,
    ranker_projection_inputs_json TEXT NULL,
    fresh_collection_json  TEXT    NULL,
    updated_at_unix        INTEGER NOT NULL
);
";

/// Operator-captured identity of the verified online-backup input.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheV2BuildManifest {
    pub manifest_version: u32,
    pub backup_sha256: String,
    pub source_bounds: Value,
    pub cursors: Value,
    pub hashes: BTreeMap<String, String>,
    pub sealed_at_unix: i64,
}

/// Complete activity walk needed before a v2 side cache can be finalized.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ActivityCoverageManifestV2 {
    pub generation: u64,
    pub reference_sha256: String,
    pub wallet_count: u64,
    pub receipt_set_digest: String,
    pub aggregate_digest: String,
    pub source_row_count: u64,
    pub group_count: u64,
    pub source_bounds: Value,
    pub cursors: Value,
    pub page_hashes: Vec<String>,
    pub completed_at_unix: i64,
    pub schema_version: u32,
    pub parser_version: u32,
}

/// Exact cache evidence captured with the accepted publication payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenCacheFreshness {
    pub newest_trade_unix: i64,
    pub newest_resolution_fetch_unix: i64,
    pub clob_cursor: String,
    pub clob_cursor_updated_at: i64,
}

type FinalizedProjectionState = (String, Option<i64>, Option<String>, Option<i64>);

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct RankerProjectionInputs {
    activity_generation: u64,
    activity_reference_sha256: String,
    activity_aggregate_digest: String,
    activity_manifest_sha256: String,
    activity_identity_sha256: String,
    payout_generation: u64,
    payout_manifest_sha256: String,
    payout_evidence_digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    oracle_version: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    projection_spool: Option<projection_v3::SpoolCommitment>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    certificate_digest: Option<String>,
}

impl RankerProjectionInputs {
    fn read(
        connection: &Connection,
        manifest: &ActivityCoverageManifestV2,
        identity: &ActivityIdentity,
        payout_generation: i64,
    ) -> Result<Self, BootstrapError> {
        let payout_manifest: String = connection.query_row(
            "SELECT manifest_json FROM clob_payout_coverage_manifests_v2 WHERE generation = ?1",
            params![payout_generation],
            |row| row.get(0),
        )?;
        // Bind every payout input read by rebuild_ranker_projection and the
        // projection digest, including markets that are not currently eligible.
        // Like the rebuild, read the whole payout table without a generation
        // filter. No activity rows are needed for this commitment.
        let format_three = fresh_collection_record(connection)?
            .is_some_and(|identity| identity.history_format_three());
        let mut payout_evidence_digest = JsonArrayDigest::new();
        if format_three {
            let group_version: Option<i64> = connection.query_row(
                "SELECT group_version FROM clob_payout_coverage_manifests_v2 WHERE generation = ?1",
                [payout_generation],
                |row| row.get(0),
            )?;
            if group_version != Some(1) {
                return invalid(
                    "classifier 6 requires payout coverage group_version = 1".to_owned(),
                );
            }
            let mut statement = connection.prepare(
                "SELECT market_id, end_date_unix, payout_status,
                payout_vector_json, tokens_json, raw_page_sha256, neg_risk_market_id
                FROM clob_payout_evidence_v2 ORDER BY market_id",
            )?;
            let mut rows = statement.query([])?;
            while let Some(row) = rows.next()? {
                payout_evidence_digest.push(&(
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                    row.get::<_, String>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, Option<String>>(6)?,
                ))?;
            }
        } else {
            let mut statement = connection.prepare(
                "SELECT market_id, end_date_unix, payout_status, payout_vector_json
                 FROM clob_payout_evidence_v2 ORDER BY market_id",
            )?;
            let rows = statement.query_map([], |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, Option<i64>>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, Option<String>>(3)?,
                ))
            })?;
            for row in rows {
                payout_evidence_digest.push(&row?)?;
            }
        }
        Ok(Self {
            activity_generation: manifest.generation,
            activity_reference_sha256: manifest.reference_sha256.clone(),
            activity_aggregate_digest: manifest.aggregate_digest.clone(),
            activity_manifest_sha256: sha256_bytes(canonical_json(manifest)?.as_bytes()),
            activity_identity_sha256: sha256_bytes(
                canonical_json(&(
                    identity.generation,
                    &identity.reference_sha256,
                    identity.fixed_end_unix,
                    &identity.wallets,
                ))?
                .as_bytes(),
            ),
            payout_generation: to_u64(payout_generation, "payout generation")?,
            payout_manifest_sha256: sha256_bytes(payout_manifest.as_bytes()),
            payout_evidence_digest: payout_evidence_digest.finish(),
            oracle_version: format_three.then_some(6),
            projection_spool: None,
            certificate_digest: None,
        })
    }
}

/// Versioned identity of one fresh activity collection recorded in the
/// candidate's migration-state singleton (#588). `digest` binds the other
/// fields and is the `reference_sha256` of that generation's receipts and
/// activity manifest; projection rows bind it indirectly through their
/// activity generation.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct FreshCollectionIdentity {
    version: u32,
    generation: u64,
    fixed_end_unix: i64,
    wallets: Vec<String>,
    digest: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_generation: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    base_manifest_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    start_exclusive: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    full_read_wallets: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    deferred_wallets: Option<Vec<String>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    quiet_after_secs: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    repoll_period_secs: Option<i64>,
    #[serde(default)]
    repair_wallets: Option<Vec<String>>,
    #[serde(default)]
    certified_digest: Option<String>,
}

impl Serialize for FreshCollectionIdentity {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeMap as _;
        let mut map = serializer.serialize_map(None)?;
        map.serialize_entry("version", &self.version)?;
        map.serialize_entry("generation", &self.generation)?;
        map.serialize_entry("fixed_end_unix", &self.fixed_end_unix)?;
        map.serialize_entry("wallets", &self.wallets)?;
        map.serialize_entry("digest", &self.digest)?;
        if self.version >= 2 {
            map.serialize_entry("base_generation", &self.base_generation)?;
            map.serialize_entry("base_manifest_sha256", &self.base_manifest_sha256)?;
            map.serialize_entry("start_exclusive", &self.start_exclusive)?;
            map.serialize_entry("full_read_wallets", &self.full_read_wallets)?;
        }
        if self.version >= 3 {
            map.serialize_entry("deferred_wallets", &self.deferred_wallets)?;
            map.serialize_entry("quiet_after_secs", &self.quiet_after_secs)?;
            map.serialize_entry("repoll_period_secs", &self.repoll_period_secs)?;
        }
        if self.history_format_three() {
            map.serialize_entry("repair_wallets", &self.repair_wallets)?;
            map.serialize_entry("certified_digest", &self.certified_digest)?;
        }
        map.end()
    }
}

impl FreshCollectionIdentity {
    fn history_format_three(&self) -> bool {
        matches!(self.version, 4 | 5)
    }

    fn acquisition_version(&self) -> u32 {
        match self.version {
            5 => 4,
            4 => 3,
            _ => 2,
        }
    }

    fn classifier_version(&self) -> Result<u32, BootstrapError> {
        match self.version {
            4 => Ok(6),
            5 => Ok(RANKER_CLASSIFIER_VERSION),
            _ => invalid("classifier requires history format three".to_owned()),
        }
    }

    fn row_acceptance(&self) -> pe_source_polymarket_public::ActivityRowAcceptance {
        use pe_source_polymarket_public::ActivityRowAcceptance;
        match self.version {
            5 => ActivityRowAcceptance::Acquisition4,
            4 => ActivityRowAcceptance::Acquisition3,
            _ => ActivityRowAcceptance::Strict,
        }
    }

    #[expect(
        clippy::too_many_arguments,
        reason = "the frozen identity binds each explicit collection input"
    )]
    fn new(
        generation: u64,
        fixed_end_unix: i64,
        wallets: Vec<String>,
        base: Option<(&FreshCollectionIdentity, &ActivityCoverageManifestV2)>,
        full_read_wallets: Vec<String>,
        deferred_wallets: Vec<String>,
        repair_wallets: Vec<String>,
        certified_digest: String,
    ) -> Result<Self, BootstrapError> {
        let mut record = Self {
            version: 5,
            generation,
            fixed_end_unix,
            wallets,
            digest: String::new(),
            base_generation: base.map(|(record, _)| record.generation),
            base_manifest_sha256: base
                .map(|(record, manifest)| manifest_link(manifest, record))
                .transpose()?,
            start_exclusive: Some(base.map_or(0, |(record, _)| record.fixed_end_unix)),
            full_read_wallets: Some(full_read_wallets),
            deferred_wallets: Some(deferred_wallets),
            quiet_after_secs: Some(QUIET_AFTER_SECS),
            repoll_period_secs: Some(REPOLL_PERIOD_SECS),
            repair_wallets: Some(repair_wallets),
            certified_digest: Some(certified_digest),
        };
        let mut value = serde_json::to_value(&record)?;
        value
            .as_object_mut()
            .ok_or(BootstrapError::Internal)?
            .remove("digest");
        record.digest = sha256_bytes(canonical_json(&value)?.as_bytes());
        record.verified()
    }

    fn verified(self) -> Result<Self, BootstrapError> {
        if !matches!(self.version, 1..=5) {
            return invalid(format!(
                "fresh collection identity version {} is unsupported",
                self.version
            ));
        }
        if self.wallets.windows(2).any(|pair| pair[0] >= pair[1]) {
            return invalid("fresh collection wallet list is not sorted and unique".to_owned());
        }
        for wallet in &self.wallets {
            validate_wallet_hex(wallet)?;
        }
        if self.version < 3
            && (self.deferred_wallets.is_some()
                || self.quiet_after_secs.is_some()
                || self.repoll_period_secs.is_some())
        {
            return invalid("older identity contains deferral fields".to_owned());
        }
        if self.version < 4 && (self.repair_wallets.is_some() || self.certified_digest.is_some()) {
            return invalid("older identity contains history-format-three fields".to_owned());
        }
        if self.history_format_three() {
            let repairs = self
                .repair_wallets
                .as_ref()
                .ok_or_else(|| BootstrapError::Invalid {
                    message: "version-four identity omitted repair wallets".to_owned(),
                })?;
            if repairs.windows(2).any(|pair| pair[0] >= pair[1])
                || repairs.iter().any(|wallet| {
                    self.full_read_wallets
                        .as_ref()
                        .is_none_or(|full| full.binary_search(wallet).is_err())
                })
            {
                return invalid("invalid repair wallet subset".to_owned());
            }
            validate_hex_sha256(
                self.certified_digest
                    .as_deref()
                    .ok_or_else(|| BootstrapError::Invalid {
                        message: "version-four identity omitted certified digest".to_owned(),
                    })?,
                "certified history digest",
            )?;
        }
        let expected = if self.version == 1 {
            if self.base_generation.is_some()
                || self.base_manifest_sha256.is_some()
                || self.start_exclusive.is_some()
                || self.full_read_wallets.is_some()
            {
                return invalid("version-one identity contains incremental fields".to_owned());
            }
            fresh_collection_digest(self.generation, self.fixed_end_unix, &self.wallets)?
        } else {
            if self.generation == 0 {
                return invalid("fresh activity generation must be positive".to_owned());
            }
            to_i64(self.generation, "fresh activity generation")?;
            let start = self
                .start_exclusive
                .ok_or_else(|| BootstrapError::Invalid {
                    message: "incremental identity omitted start".to_owned(),
                })?;
            if start < 0 || start >= self.fixed_end_unix {
                return invalid("invalid incremental activity window".to_owned());
            }
            OffsetDateTime::from_unix_timestamp(self.fixed_end_unix).map_err(|error| {
                BootstrapError::Invalid {
                    message: format!("invalid activity end: {error}"),
                }
            })?;
            let full = self
                .full_read_wallets
                .as_ref()
                .ok_or_else(|| BootstrapError::Invalid {
                    message: "incremental identity omitted full-read wallets".to_owned(),
                })?;
            if full.windows(2).any(|pair| pair[0] >= pair[1])
                || full
                    .iter()
                    .any(|wallet| self.wallets.binary_search(wallet).is_err())
            {
                return invalid("invalid full-read wallet subset".to_owned());
            }
            match (self.base_generation, &self.base_manifest_sha256) {
                (Some(base), Some(hash)) if base < self.generation && start > 0 => {
                    to_i64(base, "base generation")?;
                    validate_hex_sha256(hash, "base manifest digest")?;
                }
                (None, None) if start == 0 && full == &self.wallets => {}
                _ => return invalid("invalid incremental predecessor binding".to_owned()),
            }
            if self.version >= 3 {
                let deferred =
                    self.deferred_wallets
                        .as_ref()
                        .ok_or_else(|| BootstrapError::Invalid {
                            message: "version-three identity omitted deferred wallets".to_owned(),
                        })?;
                if (self.version == 3 && self.base_generation.is_none())
                    || (self.base_generation.is_none() && !deferred.is_empty())
                    || deferred.windows(2).any(|pair| pair[0] >= pair[1])
                    || deferred.iter().any(|wallet| {
                        self.wallets.binary_search(wallet).is_err()
                            || full.binary_search(wallet).is_ok()
                    })
                    || self.quiet_after_secs.is_none_or(|value| value <= 0)
                    || self.repoll_period_secs.is_none_or(|value| value <= 0)
                    || (self.history_format_three()
                        && (self.quiet_after_secs != Some(QUIET_AFTER_SECS)
                            || self.repoll_period_secs != Some(REPOLL_PERIOD_SECS)))
                {
                    return invalid("invalid version-three deferral identity".to_owned());
                }
            }
            let mut value = serde_json::to_value(&self)?;
            value
                .as_object_mut()
                .ok_or(BootstrapError::Internal)?
                .remove("digest");
            sha256_bytes(canonical_json(&value)?.as_bytes())
        };
        if self.digest != expected {
            return invalid("fresh collection identity digest mismatch".to_owned());
        }
        Ok(self)
    }
}

fn decode_fresh_identity(json: &str) -> Result<FreshCollectionIdentity, BootstrapError> {
    let record: FreshCollectionIdentity = serde_json::from_str(json)?;
    let value: Value = serde_json::from_str(json)?;
    let keys = value.as_object().ok_or(BootstrapError::Internal)?;
    if (record.version == 1 && keys.len() != 5)
        || (record.version == 2
            && (keys.len() != 9
                || !keys.contains_key("base_generation")
                || !keys.contains_key("base_manifest_sha256")))
        || (record.version == 3
            && (keys.len() != 12
                || !keys.contains_key("base_generation")
                || !keys.contains_key("base_manifest_sha256")
                || !keys.contains_key("deferred_wallets")
                || !keys.contains_key("quiet_after_secs")
                || !keys.contains_key("repoll_period_secs")))
        || (record.history_format_three()
            && (keys.len() != 14
                || !keys.contains_key("base_generation")
                || !keys.contains_key("base_manifest_sha256")
                || !keys.contains_key("deferred_wallets")
                || !keys.contains_key("quiet_after_secs")
                || !keys.contains_key("repoll_period_secs")
                || !keys.contains_key("repair_wallets")
                || !keys.contains_key("certified_digest")))
    {
        return invalid("collection identity fields do not match its version".to_owned());
    }
    record.verified()
}

fn fresh_collection_digest(
    generation: u64,
    fixed_end_unix: i64,
    wallets: &[String],
) -> Result<String, BootstrapError> {
    Ok(sha256_bytes(
        canonical_json(&serde_json::json!({
            "version": FRESH_COLLECTION_VERSION,
            "generation": generation,
            "fixed_end_unix": fixed_end_unix,
            "wallets": wallets,
        }))?
        .as_bytes(),
    ))
}

/// The one activity identity a schema-two cache is bound to: a fresh
/// collection record when present, otherwise the legacy frozen-payload binding.
struct ActivityIdentity {
    generation: u64,
    reference_sha256: String,
    fixed_end_unix: i64,
    wallets: Vec<String>,
}

/// Exclusive lower bound that reaches a wallet's full history: it goes on the
/// wire as `start=1`, whereas an omitted `start` returns only the venue's
/// default recent window (docs/15, checked 2026-09-12).
const FULL_HISTORY_START_EXCLUSIVE: Option<i64> = Some(0);

/// Staging command output. `prior_sha256` is the recorded source hash for both
/// layouts; only a first stage reports `side_sha256`, before candidate mutation.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CacheStageReport {
    pub fixed_path: PathBuf,
    pub prior_path: PathBuf,
    pub side_path: PathBuf,
    pub prior_schema: i64,
    /// Differs from `prior_schema` only after the initial candidate was sealed.
    pub side_schema: i64,
    pub prior_sha256: Option<String>,
    pub side_sha256: Option<String>,
    pub resumed: bool,
}

/// Immutable baseline for the two-file layout. Written before candidate allocation.
/// Its path is derived from the candidate so it survives lost command output.
#[derive(Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct CacheStageEvidence {
    version: u32,
    fixed_path: PathBuf,
    prior_path: PathBuf,
    side_path: PathBuf,
    displaced_path: PathBuf,
    source_sha256: String,
    source_size: u64,
    source_schema: i64,
    activity_generation: u64,
    fresh_identity: Option<FreshCollectionIdentity>,
    payout_generation: u64,
    build_manifest: Option<CacheV2BuildManifest>,
}

pub fn cache_stage_evidence_path(side: &Path) -> PathBuf {
    side.with_extension("stage.json")
}

fn displaced_path_for(side: &Path) -> Result<PathBuf, BootstrapError> {
    let name = side
        .file_name()
        .and_then(|name| name.to_str())
        .ok_or_else(|| BootstrapError::Invalid {
            message: "candidate has no UTF-8 file name".to_owned(),
        })?;
    Ok(side.with_file_name(format!(
        "{}.displaced.db",
        name.strip_suffix(".side.db").unwrap_or(name)
    )))
}

fn read_stage_evidence(side: &Path) -> Result<CacheStageEvidence, BootstrapError> {
    let path = cache_stage_evidence_path(side);
    require_regular_file(&path, "cycle stage evidence")?;
    let evidence: CacheStageEvidence = serde_json::from_slice(&std::fs::read(&path)?)?;
    if evidence.version != 1 || evidence.side_path != canonical_intended_path(side)? {
        return invalid(
            "cycle stage evidence has unsupported version or candidate binding".to_owned(),
        );
    }
    validate_hex_sha256(&evidence.source_sha256, "staging baseline sha256")?;
    Ok(evidence)
}

/// Supplied frozen reference used to rerun the production active filter against
/// the sealed v1 tables. `ranked_wallets` is the pre-filter universe and
/// `active_wallets` is the accepted set, both canonical lowercase addresses.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct FrozenPayloadReference {
    pub version: u32,
    pub process_now_unix: i64,
    pub active_window_hours: u64,
    pub max_cache_staleness_hours: u64,
    pub ranked_wallets: Vec<String>,
    pub active_wallets: Vec<String>,
    pub freshness: FrozenCacheFreshness,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct CacheMigrationReport {
    pub cache_path: PathBuf,
    pub input_manifest_sha256: String,
    pub legacy_trade_count: u64,
    pub legacy_resolution_count: u64,
    pub legacy_cursor_count: u64,
    pub resumed: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct FrozenPayloadVerification {
    pub reference_sha256: String,
    pub active_wallets: Vec<String>,
    pub freshness: FrozenCacheFreshness,
    pub legacy_trade_count: u64,
    pub cross_generation_matches: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct CacheFinalStageRecord {
    pub version: u32,
    pub cache_path: PathBuf,
    pub cache_sha256: String,
    pub schema_version: i64,
    pub sealed_generation: u64,
    pub activity_coverage_generation: u64,
    pub payout_coverage_generation: u64,
    pub ranker_projection_count: u64,
    pub ranker_projection_digest: String,
    pub ranker_classifier_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_manifest_sha256: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub export_projection: Option<ExportProjectionSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub classification_report: Option<ClassificationReport>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CacheActivationRequest {
    pub fixed_path: PathBuf,
    pub side_path: PathBuf,
    pub prior_cache_backup_path: PathBuf,
    pub expected_side_sha256: String,
    pub stage_evidence_sha256: Option<String>,
}

#[derive(Debug, Serialize)]
pub struct CacheActivationReport {
    pub installed_path: PathBuf,
    pub installed_sha256: String,
    pub prior_cache_backup_path: PathBuf,
    pub prior_cache_sha256: String,
    pub prior_cache_schema: i64,
    pub activation_evidence: Option<ReclamationEvidenceReport>,
    pub resumed: bool,
}

/// Hash/schema binding recorded from activation for a pre-publication restore.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PriorCacheBinding {
    pub sha256: String,
    pub schema_version: i64,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DurablePublishRequest {
    version: u32,
    batch: Value,
    entries: Vec<Value>,
    keep_batches: u64,
    cache_activation: DurableCacheActivation,
    publish_key: String,
}

#[derive(Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct DurableCacheActivation {
    side_path: PathBuf,
    fixed_path: PathBuf,
    prior_cache_backup_path: PathBuf,
    expected_sha256: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    stage_evidence_sha256: Option<String>,
}

/// Authoritative lookup used to decide whether a hash-bound publication was
/// consumed. Failure to obtain an answer must be returned as an error.
pub trait PublicationConsumptionProbe {
    fn was_published<'a>(
        &'a self,
        publish_key: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, BootstrapError>> + Send + 'a>>;
}

/// Supabase `ranking_batches.publish_key` lookup for prior-cache recovery.
pub struct SupabasePublicationProbe {
    client: reqwest::Client,
    base_url: String,
    key: String,
}

impl SupabasePublicationProbe {
    pub fn new(base_url: String, key: String) -> Result<Self, BootstrapError> {
        if base_url.trim().is_empty() || key.trim().is_empty() {
            return invalid("publication authority credentials are unavailable".to_owned());
        }
        Ok(Self {
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(30))
                .build()
                .map_err(|error| BootstrapError::Invalid {
                    message: format!("publication authority client unavailable: {error}"),
                })?,
            base_url: base_url.trim_end_matches('/').to_owned(),
            key,
        })
    }
}

impl PublicationConsumptionProbe for SupabasePublicationProbe {
    fn was_published<'a>(
        &'a self,
        publish_key: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<bool, BootstrapError>> + Send + 'a>> {
        Box::pin(async move {
            let response = self
                .client
                .get(format!(
                    "{}/rest/v1/ranking_batches?select=batch_id&publish_key=eq.{}&limit=1",
                    self.base_url, publish_key
                ))
                .header("apikey", &self.key)
                .bearer_auth(&self.key)
                .send()
                .await
                .map_err(|error| BootstrapError::Invalid {
                    message: format!("publication authority unavailable: {error}"),
                })?;
            if !response.status().is_success() {
                return invalid(format!(
                    "publication authority returned HTTP {}",
                    response.status()
                ));
            }
            let rows =
                response
                    .json::<Vec<Value>>()
                    .await
                    .map_err(|error| BootstrapError::Invalid {
                        message: format!(
                            "publication authority returned malformed evidence: {error}"
                        ),
                    })?;
            Ok(!rows.is_empty())
        })
    }
}

/// Populate per-wallet v2 activity checkpoints for one verified frozen universe.
///
/// The frozen reference is revalidated before any source call. Up to thirty-two
/// wallet reads run concurrently through the caller's one shared fetcher; only
/// each wallet's aggregate-and-receipt SQLite transaction is serialized here.
pub async fn populate_activity_v2(
    config: &BootstrapConfig,
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    frozen_reference_path: &Path,
    fixed_end_unix: i64,
    generation: u64,
    completed_at_unix: i64,
) -> Result<ActivityCoverageManifestV2, BootstrapError> {
    let tuning = config.cache_tuning()?;
    let cache_path = config.cache_path.as_path();
    let schema_connection = open_existing_rw(cache_path)?;
    require_schema(&schema_connection, CACHE_SCHEMA_VERSION_V2)?;
    if fresh_collection_record(&schema_connection)?.is_some() {
        return invalid("frozen collection cannot mutate a fresh activity identity".to_owned());
    }
    ensure_lane_a_v2_schema(&schema_connection)?;
    schema_connection.close().map_err(|(_, error)| error)?;
    let verification =
        verify_frozen_payload_v1(cache_path, frozen_reference_path, completed_at_unix)?;
    let mut wallets = verification.active_wallets;
    wallets.sort();
    wallets.dedup();

    let connection = open_existing_rw(cache_path)?;
    WalletCache::apply_connection_tuning(&connection, &tuning)?;
    require_schema(&connection, CACHE_SCHEMA_VERSION_V2)?;
    bind_frozen_activity_identity(
        &connection,
        &verification.reference_sha256,
        generation,
        fixed_end_unix,
    )?;
    let identity = ActivityIdentity {
        generation,
        reference_sha256: verification.reference_sha256,
        fixed_end_unix,
        wallets,
    };
    // The legacy reference reads keep their authentic request shape so a
    // resumed legacy collection matches its recorded receipts.
    collect_activity_v2(
        connection,
        fetcher,
        base_url,
        &identity,
        None,
        completed_at_unix,
        None.into(),
        None,
    )
    .await
}

/// Collect complete activity for a fresh private generation without a frozen
/// payload reference (#588).
///
/// A generation that is not yet recorded is started atomically: its wallet
/// union and end are recorded in the migration-state singleton, finalization is
/// invalidated, and the superseded projection is cleared. Activity history is
/// carried by bounded re-stamping or replaced by an explicitly frozen full read;
/// receipts and completed manifest commitments are retained. Repeating a recorded generation keeps
/// its recorded end and wallet list and fetches only wallets without a valid
/// receipt; a completed generation returns its manifest without any source
/// call. `new_generation_end_unix` bounds only a newly started generation.
pub async fn populate_activity_fresh_v2(
    cache_path: &Path,
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    generation: u64,
    new_generation_end_unix: i64,
    completed_at_unix: i64,
) -> Result<ActivityCoverageManifestV2, BootstrapError> {
    let config = BootstrapConfig {
        cache_path: cache_path.to_owned(),
        ..BootstrapConfig::default()
    };
    populate_activity_fresh_v2_with_clock(
        &config,
        fetcher,
        base_url,
        generation,
        &[],
        || Ok(new_generation_end_unix),
        completed_at_unix,
        None,
    )
    .await
}

/// Freeze the settled end only after predecessor certification and union discovery.
/// A supplied clock also makes the acquisition boundary deterministic in fixtures.
#[expect(
    clippy::too_many_arguments,
    reason = "the collector's universe, clock and wallet budget are explicit call-site inputs"
)]
pub async fn populate_activity_fresh_v2_with_clock(
    config: &BootstrapConfig,
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    generation: u64,
    full_read_wallets: &[String],
    settled_end: impl FnOnce() -> Result<i64, BootstrapError>,
    completed_at_unix: i64,
    wallet_budget: Option<Duration>,
) -> Result<ActivityCoverageManifestV2, BootstrapError> {
    let tuning = config.cache_tuning()?;
    let mut connection = open_existing_rw(&config.cache_path)?;
    WalletCache::apply_connection_tuning(&connection, &tuning)?;
    require_schema(&connection, CACHE_SCHEMA_VERSION_V2)?;
    ensure_lane_a_v2_schema(&connection)?;
    let (record, carry) = begin_or_resume_fresh_collection(
        &mut connection,
        generation,
        full_read_wallets,
        false,
        settled_end,
        completed_at_unix,
    )?;
    let identity = ActivityIdentity {
        generation: record.generation,
        reference_sha256: record.digest.clone(),
        fixed_end_unix: record.fixed_end_unix,
        wallets: record.wallets.clone(),
    };
    collect_activity_v2(
        connection,
        fetcher,
        base_url,
        &identity,
        FULL_HISTORY_START_EXCLUSIVE,
        completed_at_unix,
        wallet_budget.into(),
        carry,
    )
    .await
}

/// Opt in to deferred uniqueness for a newly staged, private generation-one
/// root. Callers hold the candidate's CacheMutationLock throughout collection.
/// The fixed/prior roles must be distinct from the candidate, including inode
/// aliases. This is provisioning, never conversion of an existing collection.
#[expect(
    clippy::too_many_arguments,
    reason = "the collector's universe, clock and wallet budget are explicit call-site inputs"
)]
pub async fn populate_activity_bulk_root_v2_with_clock(
    config: &BootstrapConfig,
    fixed_path: &Path,
    prior_path: Option<&Path>,
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    settled_end: impl FnOnce() -> Result<i64, BootstrapError>,
    completed_at_unix: i64,
    wallet_budget: Option<Duration>,
) -> Result<ActivityCoverageManifestV2, BootstrapError> {
    let tuning = config.cache_tuning()?;
    let cache_path = config.cache_path.as_path();
    let mut roles = vec![
        ("private bulk-root candidate", cache_path),
        ("fixed cache", fixed_path),
    ];
    require_distinct_files(&roles)?;
    if cache_stage_evidence_path(cache_path).exists() {
        let evidence = read_stage_evidence(cache_path)?;
        if evidence.fixed_path != canonical_intended_path(fixed_path)?
            || evidence.activity_generation != 0
            || evidence.fresh_identity.is_some()
            || evidence.prior_path.exists()
        {
            return invalid("bulk root differs from its staging baseline".to_owned());
        }
    } else {
        let prior = prior_path.ok_or_else(|| BootstrapError::Invalid {
            message: "legacy bulk root requires --prior; new root requires staging evidence"
                .to_owned(),
        })?;
        roles.push(("immutable prior", prior));
    }
    for (_, path) in &roles {
        require_regular_file(path, "bulk-root cache role")?;
    }
    require_distinct_files(&roles)?;
    // Recheck on every invocation, including resumes: the process environment
    // may have changed since the last wallet receipt was committed.
    require_bulk_root_sqlite_temp_file()?;
    let mut connection = open_root_collector_rw(cache_path)?;
    WalletCache::apply_connection_tuning(&connection, &tuning)?;
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if version != CACHE_SCHEMA_VERSION_BULK_ROOT {
        require_schema(&connection, CACHE_SCHEMA_VERSION_V2)?;
        ensure_lane_a_v2_schema(&connection)?;
    }
    let already_sealed =
        version == CACHE_SCHEMA_VERSION_V2 && stored_activity_manifest(&connection, 1)?.is_some();
    let (record, _) = begin_or_resume_fresh_collection(
        &mut connection,
        1,
        &[],
        true,
        settled_end,
        completed_at_unix,
    )?;
    let identity = ActivityIdentity {
        generation: record.generation,
        reference_sha256: record.digest,
        fixed_end_unix: record.fixed_end_unix,
        wallets: record.wallets,
    };
    let manifest = collect_activity_v2(
        connection,
        fetcher,
        base_url,
        &identity,
        FULL_HISTORY_START_EXCLUSIVE,
        completed_at_unix,
        wallet_budget.into(),
        None,
    )
    .await?;
    if already_sealed {
        // A previous seal may have committed before its checkpoint was
        // interrupted. A successful bulk-root retry must finish that boundary.
        let connection = open_existing_rw(cache_path)?;
        checkpoint_truncate(&connection)?;
    }
    Ok(manifest)
}

fn require_bulk_root_sqlite_temp_file() -> Result<(), BootstrapError> {
    Connection::open_in_memory()
        .and_then(|connection| {
            // TEMP tables remain cached until they spill, even with temp_store=FILE.
            // 2,048 rows of 4 KiB payload (8 MiB) exceed this TEMP database's
            // 64 KiB page cache by 128x, forcing actual temporary-file creation
            // and writes. Only this disposable connection receives the pragmas;
            // SQLite itself chooses the directory, and closing removes its files.
            connection.execute_batch(
                "PRAGMA temp_store=FILE;
                 PRAGMA temp.page_size=4096;
                 PRAGMA temp.cache_size=-64;
                 PRAGMA cache_spill=ON;
                 CREATE TEMP TABLE bulk_root_temp_probe (payload BLOB NOT NULL);
                 WITH RECURSIVE rows(n) AS (
                     VALUES(1) UNION ALL SELECT n + 1 FROM rows WHERE n < 2048
                 )
                 INSERT INTO bulk_root_temp_probe SELECT zeroblob(4096) FROM rows;
                 DROP TABLE bulk_root_temp_probe;",
            )?;
            connection.close().map_err(|(_, error)| error)
        })
        .map_err(|error| BootstrapError::Invalid {
            message: format!(
                "bulk-root admission requires writable SQLite temporary storage; SQLite temporary-file probe failed: {error}. \
                 SQLite's documented Unix directory order is its temporary-directory override, then SQLITE_TMPDIR, TMPDIR, /var/tmp, /usr/tmp, /tmp, and the current directory. \
                 Set SQLITE_TMPDIR to large SSD-backed writable storage before starting or resuming; the sealing index build needs approximately 100 GB of sort scratch."
            ),
        })
}

fn require_bulk_root_state(
    connection: &Connection,
    identity: &FreshCollectionIdentity,
) -> Result<(), BootstrapError> {
    if !matches!(identity.version, 2 | 4 | 5)
        || identity.generation != 1
        || identity.base_generation.is_some()
    {
        return invalid(
            "bulk root requires a version-two, version-four or version-five generation-one identity with no predecessor"
                .to_owned(),
        );
    }
    let private: bool = connection.query_row(
        "SELECT phase = 'schema_sealed' AND ranker_projection_count IS NULL
            AND ranker_projection_digest IS NULL AND ranker_classifier_version IS NULL
            AND ranker_projection_inputs_json IS NULL
            AND NOT EXISTS(SELECT 1 FROM activity_coverage_manifests_v2)
            AND NOT EXISTS(SELECT 1 FROM cache_frozen_payload_verifications)
            AND NOT EXISTS(SELECT 1 FROM ranker_entries_v2)
         FROM cache_v2_migration_state WHERE singleton = 1",
        [],
        |row| row.get(0),
    )?;
    if !private {
        return invalid("bulk root requires an unfinalized private root without completed activity or frozen-reference evidence".to_owned());
    }
    Ok(())
}

/// Every distinct `wallet_hex` in `table`, as stored. Seeks the wallet-led
/// index from each key to its successor instead of walking every entry:
/// `SELECT DISTINCT` reads the whole index (about 62 GB of scattered pages
/// on Forge, an hour), while this touches one path per wallet.
fn distinct_wallets(
    connection: &Connection,
    table: &str,
) -> Result<BTreeSet<String>, BootstrapError> {
    let mut first = connection.prepare(&format!(
        "SELECT wallet_hex FROM {table} ORDER BY wallet_hex LIMIT 1"
    ))?;
    let mut next = connection.prepare(&format!(
        "SELECT wallet_hex FROM {table} WHERE wallet_hex > ?1 ORDER BY wallet_hex LIMIT 1"
    ))?;
    let mut wallets = BTreeSet::new();
    let mut cursor: Option<String> = first.query_row([], |row| row.get(0)).optional()?;
    while let Some(wallet) = cursor {
        cursor = next
            .query_row(params![&wallet], |row| row.get(0))
            .optional()?;
        wallets.insert(wallet);
    }
    Ok(wallets)
}

fn begin_or_resume_fresh_collection(
    connection: &mut Connection,
    generation: u64,
    selected_full_reads: &[String],
    bulk_root: bool,
    settled_end: impl FnOnce() -> Result<i64, BootstrapError>,
    started_at_unix: i64,
) -> Result<(FreshCollectionIdentity, Option<HistoryProofCarry>), BootstrapError> {
    let transaction =
        connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let _authorization = authorize_history_writes(&transaction)?;
    let recorded = fresh_collection_record(&transaction)?;
    let format_three = recorded
        .as_ref()
        .is_some_and(|record| record.history_format_three());
    let eligibility = if format_three && !bulk_root {
        history_reuse_eligibility(&transaction)
    } else {
        Some(HistoryReuseRefusal::NoCarry)
    };
    let collection_proof = if format_three {
        CollectionProof::load(
            &transaction,
            recorded
                .as_ref()
                .ok_or(BootstrapError::Internal)?
                .generation,
            HistoryProofCaller::ActivityAdmission,
            None,
        )?
    } else {
        None
    };
    let carry = collection_proof
        .as_ref()
        .filter(|_| !bulk_root)
        .and_then(|proof| proof.carry(eligibility));
    if bulk_root {
        let version: i64 =
            transaction.pragma_query_value(None, "user_version", |row| row.get(0))?;
        if version == CACHE_SCHEMA_VERSION_BULK_ROOT && recorded.is_none() {
            return invalid("unfinished bulk root omitted its collection identity".to_owned());
        }
        if let Some(record) = &recorded {
            if version == CACHE_SCHEMA_VERSION_BULK_ROOT {
                require_bulk_root_state(&transaction, record)?;
            } else if !matches!(record.version, 2 | 4 | 5)
                || record.generation != 1
                || record.base_generation.is_some()
                || stored_activity_manifest(&transaction, 1)?.is_none()
            {
                return invalid(
                    "bulk root cannot convert an existing collection; stage a fresh candidate"
                        .to_owned(),
                );
            }
        } else {
            // A fresh migration has a named constraint. Never rebuild an old
            // primary-key table or convert already collected rows/receipts.
            let empty: bool = transaction.query_row(
                "SELECT NOT EXISTS(SELECT 1 FROM activity_groups_v2)
                    AND NOT EXISTS(SELECT 1 FROM activity_wallet_coverage_staging_v2)
                    AND NOT EXISTS(SELECT 1 FROM pragma_table_info('activity_groups_v2') WHERE pk != 0)",
                [], |row| row.get(0),
            )?;
            if !empty {
                return invalid(
                    "bulk root requires a fresh empty candidate with a named identity index"
                        .to_owned(),
                );
            }
            verify_activity_identity_index(&transaction, true)?;
            transaction.execute_batch("DROP INDEX idx_activity_groups_v2_source_trade_id")?;
            transaction.pragma_update(None, "user_version", CACHE_SCHEMA_VERSION_BULK_ROOT)?;
        }
    }
    if let Some(record) = recorded.as_ref()
        && record.generation == generation
    {
        if !selected_full_reads.is_empty() {
            let selected = selected_full_reads.iter().collect::<BTreeSet<_>>();
            if record.full_read_wallets.as_ref().is_none_or(|full| {
                selected
                    .iter()
                    .any(|wallet| full.binary_search(wallet).is_err())
            }) {
                return invalid("resume cannot change the frozen full-read selection".to_owned());
            }
        }
        return Ok((record.clone(), carry));
    }
    let generation_i64 = to_i64(generation, "fresh activity generation")?;
    let mut known = recorded
        .as_ref()
        .map(|record| to_i64(record.generation, "fresh activity generation"))
        .transpose()?;
    let head: Option<i64> = transaction.query_row(
        "SELECT MAX(generation) FROM activity_coverage_manifests_v2",
        [],
        |row| row.get(0),
    )?;
    known = known.max(head);
    for sql in [
        "SELECT MAX(generation) FROM activity_wallet_coverage_staging_v2",
        "SELECT MAX(activity_generation) FROM cache_frozen_payload_verifications",
    ] {
        let value: Option<i64> = transaction.query_row(sql, [], |row| row.get(0))?;
        known = known.max(value);
    }
    // Count the predecessor being certified, not the requested successor.
    let certified_generation = recorded
        .as_ref()
        .map(|record| to_i64(record.generation, "activity generation"))
        .transpose()?
        .or(head);
    let mut retained_row_count = None;
    let generation_rows = if format_three {
        None
    } else if let Some(certified_generation) = certified_generation {
        let (maximum, count, total): (Option<i64>, i64, i64) = transaction.query_row(
            "SELECT MAX(coverage_generation),
                    COUNT(CASE WHEN coverage_generation = ?1 THEN 1 END), COUNT(*)
             FROM activity_groups_v2",
            params![certified_generation],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
        )?;
        known = known.max(maximum);
        retained_row_count = Some(to_u64(total, "retained rows")?);
        Some(to_u64(count, "generation rows")?)
    } else {
        let maximum: Option<i64> = transaction.query_row(
            "SELECT MAX(coverage_generation) FROM activity_groups_v2",
            [],
            |row| row.get(0),
        )?;
        known = known.max(maximum);
        None
    };
    if generation_i64 <= known.unwrap_or(0) {
        return invalid(format!(
            "fresh activity generation {generation} must exceed the recorded generation {}",
            known.unwrap_or(0)
        ));
    }
    let prior = if let Some(record) = recorded.as_ref() {
        let manifest = stored_activity_manifest(&transaction, record.generation)?.ok_or_else(|| BootstrapError::Invalid {
                message: format!("fresh activity generation {} is incomplete; resume it instead of starting {generation}", record.generation),
            })?;
        if head != Some(to_i64(record.generation, "activity generation")?) {
            return invalid("prior activity manifest generation mismatch".to_owned());
        }
        Some(manifest)
    } else if head.is_some() {
        let identity = activity_identity(&transaction)?;
        if head != Some(to_i64(identity.generation, "activity generation")?) {
            return invalid("prior activity manifest generation mismatch".to_owned());
        }
        stored_activity_manifest(&transaction, identity.generation)?
    } else {
        None
    };

    let mut prior_wallets = BTreeSet::new();
    let mut full = BTreeSet::new();
    let mut prior_exclusions = BTreeSet::new();
    let mut transition = Vec::new();
    let mut verified_chains = BTreeSet::new();
    if let Some(manifest) = &prior {
        let identity = activity_identity(&transaction)?;
        let prior_generation = to_i64(manifest.generation, "activity generation")?;
        aggregate_scan::scoped(|scan| {
            verify_activity_manifest_with(
                &transaction,
                manifest,
                &identity.reference_sha256,
                identity.fixed_end_unix,
                &identity.wallets,
                generation_rows,
                collection_proof.as_ref(),
                |validation, receipt| {
                    if format_three {
                        validation.record_fetched(receipt)?;
                    } else {
                        let mut newest = None;
                        let mut newest_trade = None;
                        validation.visit(
                            scan,
                            &transaction,
                            prior_generation,
                            receipt,
                            |aggregate| {
                                let time = aggregate.source_time.0.unix_timestamp();
                                newest = newest.max(Some(time));
                                if aggregate.group_id.components().activity_type
                                    == ActivityType::Trade
                                {
                                    newest_trade = newest_trade.max(Some(time));
                                }
                            },
                        )?;
                        if recorded.is_some() && !receipt.excluded() {
                            transition.push(incremental::HistoryCertificate {
                                wallet_hex: receipt.wallet_hex.clone(),
                                generation: manifest.generation,
                                newest_source_unix: newest,
                                newest_trade_unix: newest_trade,
                                aggregate_count: receipt.aggregate_count,
                                source_row_count: receipt.source_row_count,
                                ordered_digest: receipt.ordered_aggregate_digest.clone(),
                                scope_drops_json: "[]".to_owned(),
                            });
                        } else if recorded.is_some()
                            && let Some(certificate) = transition_excluded_wallet(
                                scan,
                                &transaction,
                                manifest.generation,
                                receipt,
                                &mut verified_chains,
                            )?
                        {
                            transition.push(certificate);
                        }
                    }
                    if receipt.excluded() {
                        prior_exclusions.insert(receipt.wallet_hex.clone());
                    }
                    if let Some((mode, _)) = receipt.continuation() {
                        if mode == ActivityReadMode::Full {
                            full.insert(receipt.wallet_hex.clone());
                        }
                    } else if receipt.excluded() {
                        full.insert(receipt.wallet_hex.clone());
                    }
                    Ok(())
                },
            )
        })?;
        prior_wallets.extend(identity.wallets);
    }
    let retained = if format_three {
        let mut retained = distinct_wallets(&transaction, "activity_wallet_history_v3")?;
        retained.extend(prior_wallets.iter().cloned());
        retained
    } else {
        distinct_wallets(
            &transaction,
            if prior.is_some() || head.is_some() {
                "activity_groups_v2"
            } else {
                "trades_v1_sealed"
            },
        )?
    };
    let active = transaction
        .prepare("SELECT wallet_hex FROM active_tradeable_wallets")?
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut wallets = BTreeSet::new();
    for wallet in active.iter().chain(&retained) {
        let wallet = wallet.to_ascii_lowercase();
        validate_wallet_hex(&wallet)?;
        wallets.insert(wallet);
    }
    wallets.extend(full.iter().cloned());
    wallets.extend(prior_exclusions);
    // Retained history without a receipt is corruption, never a new-wallet exception.
    if recorded.is_some() && !retained.is_subset(&prior_wallets) {
        return invalid("retained wallet has no predecessor proof".to_owned());
    }
    for wallet in selected_full_reads {
        validate_wallet_hex(wallet)?;
        if !wallets.contains(wallet) {
            return invalid("full-read wallet is outside the collection union".to_owned());
        }
        full.insert(wallet.clone());
    }
    if recorded.is_none() {
        full.extend(wallets.iter().cloned());
    } else {
        full.extend(wallets.difference(&prior_wallets).cloned());
    }
    // All predecessor and membership work is complete before this clock is read.
    let fixed_end_unix = settled_end()?;
    let base = recorded.as_ref().zip(prior.as_ref());
    if !format_three {
        let certified_rows = transition.iter().try_fold(0, |total, certificate| {
            checked_activity_count(total, certificate.aggregate_count)
        })?;
        if recorded.is_some() && retained_row_count.is_some_and(|total| total != certified_rows) {
            return invalid("retained rows have no usable predecessor proof".to_owned());
        }
        create_history_v3(&transaction)?;
        for certificate in transition {
            certificate.write(&transaction)?;
        }
    }
    // An infra wallet is never repaired: its retained history stays as certified (#826).
    let infra = ever_infra_wallets(&transaction)?;
    let mut repairs = selected_full_reads
        .iter()
        .filter(|wallet| !infra.contains(wallet.as_str()))
        .cloned()
        .collect::<Vec<_>>();
    repairs.sort();
    repairs.dedup();
    let record = FreshCollectionIdentity::new(
        generation,
        fixed_end_unix,
        wallets.into_iter().collect(),
        base,
        full.into_iter().collect(),
        Vec::new(),
        repairs,
        digests::certificate_digest(&transaction)?,
    )?;
    if bulk_root {
        require_bulk_root_state(&transaction, &record)?;
    }
    if let Some((identity, manifest)) = base {
        incremental::archive_identity(&transaction, manifest.generation, identity)?;
    }
    transaction.execute(
        "UPDATE cache_v2_migration_state
         SET fresh_collection_json = ?1, phase = 'schema_sealed',
             ranker_projection_count = NULL, ranker_projection_digest = NULL,
             ranker_classifier_version = NULL, ranker_projection_inputs_json = NULL,
             updated_at_unix = ?2
         WHERE singleton = 1",
        params![canonical_json(&record)?, started_at_unix],
    )?;
    transaction.execute("DELETE FROM ranker_entries_v2", [])?;
    drop(_authorization);
    transaction.commit()?;
    Ok((record, carry))
}

fn fresh_collection_record(
    connection: &Connection,
) -> Result<Option<FreshCollectionIdentity>, BootstrapError> {
    // Historical caches finalized before #588 lack the column and are read
    // without being upgraded; they carry only the legacy identity.
    let column_present: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM pragma_table_info('cache_v2_migration_state')
                       WHERE name = 'fresh_collection_json')",
        [],
        |row| row.get(0),
    )?;
    if !column_present {
        return Ok(None);
    }
    let stored: Option<String> = connection
        .query_row(
            "SELECT fresh_collection_json FROM cache_v2_migration_state WHERE singleton = 1",
            [],
            |row| row.get(0),
        )
        .optional()?
        .flatten();
    stored.map(|json| decode_fresh_identity(&json)).transpose()
}

/// `verified_chains` holds the generations whose record chains this admission
/// transaction already verified. The transaction holds those receipts and
/// manifests still, so a repeat could only repeat the answer: on Forge it cost
/// ~30 s per generation for each of 255 wallets excluded in all seven earlier
/// generations (#739).
fn transition_excluded_wallet(
    scan: &mut aggregate_scan::Scan,
    connection: &Connection,
    head: u64,
    excluded: &ActivityWalletReceiptProof,
    verified_chains: &mut BTreeSet<u64>,
) -> Result<Option<incremental::HistoryCertificate>, BootstrapError> {
    let generations = connection
        .prepare(
            "SELECT generation FROM activity_wallet_coverage_staging_v2
         WHERE wallet_hex = ?1 AND generation < ?2 ORDER BY generation DESC",
        )?
        .query_map(
            params![excluded.wallet_hex, to_i64(head, "transition generation")?],
            |row| row.get::<_, i64>(0),
        )?
        .collect::<Result<Vec<_>, _>>()?;
    for generation in generations {
        let generation = to_u64(generation, "earlier receipt generation")?;
        let identity = generation_identity(connection, generation)?.ok_or_else(|| {
            BootstrapError::Invalid {
                message: format!(
                    "earlier history identity missing for {}",
                    excluded.wallet_hex
                ),
            }
        })?;
        let manifest =
            stored_activity_manifest(connection, generation)?.ok_or(BootstrapError::Internal)?;
        if !verified_chains.contains(&generation) {
            let verified =
                incremental::verify_record_chain(connection, &identity, verified_chains)?;
            tracing::info!(generation, ?verified, "activity record chain verified");
            verified_chains.extend(verified);
        }
        let receipt = incremental::predecessor_receipt(
            connection,
            &manifest,
            &identity,
            &excluded.wallet_hex,
        )?;
        if receipt.excluded() {
            continue;
        }
        let mut generation_digest = JsonArrayDigest::new();
        let mut commitments = WalletCommitments::new(&receipt, &mut generation_digest);
        let held = scan.for_each_history(connection, &receipt.wallet_hex, |aggregate, json| {
            commitments.push(&aggregate, json);
            Ok(())
        })?;
        commitments.hold(held);
        commitments.finish()?;
        return Ok(Some(incremental::HistoryCertificate {
            wallet_hex: receipt.wallet_hex,
            generation,
            newest_source_unix: None,
            newest_trade_unix: None,
            aggregate_count: receipt.aggregate_count,
            source_row_count: receipt.source_row_count,
            ordered_digest: receipt.ordered_aggregate_digest,
            scope_drops_json: "[]".to_owned(),
        }));
    }
    let retained: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM activity_groups_v2 WHERE wallet_hex = ?1)",
        [&excluded.wallet_hex],
        |row| row.get(0),
    )?;
    if retained {
        return invalid(format!(
            "retained wallet has no usable predecessor proof: {}",
            excluded.wallet_hex
        ));
    }
    Ok(None)
}

#[derive(Default)]
struct CollectionWriteCounts {
    incremental_wallets: u64,
    differing_full_wallets: u64,
    unchanged_full_wallets: u64,
    excluded_wallets: u64,
    deferred_wallets: u64,
    rows_inserted: u64,
    rows_deleted: u64,
    rows_verified: u64,
}

impl CollectionWriteCounts {
    fn add(&mut self, other: Self) -> Result<(), BootstrapError> {
        self.incremental_wallets =
            checked_activity_count(self.incremental_wallets, other.incremental_wallets)?;
        self.differing_full_wallets =
            checked_activity_count(self.differing_full_wallets, other.differing_full_wallets)?;
        self.unchanged_full_wallets =
            checked_activity_count(self.unchanged_full_wallets, other.unchanged_full_wallets)?;
        self.excluded_wallets =
            checked_activity_count(self.excluded_wallets, other.excluded_wallets)?;
        self.deferred_wallets =
            checked_activity_count(self.deferred_wallets, other.deferred_wallets)?;
        self.rows_inserted = checked_activity_count(self.rows_inserted, other.rows_inserted)?;
        self.rows_deleted = checked_activity_count(self.rows_deleted, other.rows_deleted)?;
        self.rows_verified = checked_activity_count(self.rows_verified, other.rows_verified)?;
        Ok(())
    }
}

fn log_collection_run(
    generation: u64,
    run_started_at_unix: i64,
    fetch_completed: Duration,
    writer_completed: Duration,
    producer_blocked: Duration,
    counts: &CollectionWriteCounts,
) -> Result<(), BootstrapError> {
    let fetch_completed_ms =
        u64::try_from(fetch_completed.as_millis()).map_err(|_| BootstrapError::Internal)?;
    let writer_completed_ms =
        u64::try_from(writer_completed.as_millis()).map_err(|_| BootstrapError::Internal)?;
    tracing::info!(
        generation,
        run_started_at_unix,
        fetch_completed_ms,
        writer_completed_ms,
        producer_blocked_ms =
            u64::try_from(producer_blocked.as_millis()).map_err(|_| BootstrapError::Internal)?,
        final_drain_ms = writer_completed_ms.saturating_sub(fetch_completed_ms),
        incremental_wallets = counts.incremental_wallets,
        differing_full_wallets = counts.differing_full_wallets,
        unchanged_full_wallets = counts.unchanged_full_wallets,
        excluded_wallets = counts.excluded_wallets,
        deferred_wallets = counts.deferred_wallets,
        rows_inserted = counts.rows_inserted,
        rows_deleted = counts.rows_deleted,
        rows_verified = counts.rows_verified,
        "activity collection run completed"
    );
    Ok(())
}

enum WalkRead {
    Probe(pe_source_polymarket_public::CompleteActivityRead),
    Proved(
        pe_source_polymarket_public::CompleteActivityRead,
        Option<String>,
    ),
    NoProgress(String),
}

enum V2WindowRead {
    Kept(pe_source_polymarket_public::CompleteActivityRead),
    OverCapacity(i64),
}

struct ActivityWalk<'a> {
    fetcher: &'a dyn ReconciliationFetcher,
    base_url: &'a str,
    wallet: WalletAddress,
    wallet_hex: &'a str,
    start: i64,
    end: i64,
    deadline: Option<tokio::time::Instant>,
    held: HeldWalkRows,
    row_acceptance: pe_source_polymarket_public::ActivityRowAcceptance,
}

impl ActivityWalk<'_> {
    fn expired(&self) -> bool {
        self.deadline
            .is_some_and(|deadline| tokio::time::Instant::now() >= deadline)
    }

    async fn window_v2(&self, lo: i64, hi: i64) -> Result<V2WindowRead, ActivityReadError> {
        retry_activity_wallet_mismatch(
            self.wallet_hex,
            self.deadline,
            self.window_v2_once(lo, hi).await,
            async || self.window_v2_once(lo, hi).await,
        )
        .await
    }

    async fn window_v2_once(&self, lo: i64, hi: i64) -> Result<V2WindowRead, ActivityReadError> {
        use pe_source_polymarket_public::{
            ACTIVITY_MAX_OFFSET, ActivitySortDirection, RECONCILIATION_PAGE_LIMIT,
            V2ActivityRequest, V2AuthenticationError, fetch_activity_page_v2,
        };
        let mut request =
            V2ActivityRequest::position_changes(self.wallet, Some(lo), hi, self.row_acceptance);
        request.direction = ActivitySortDirection::Asc;
        request.retain_provenance = false;
        let mut read = pe_source_polymarket_public::CompleteActivityRead {
            anomalies: Vec::new(),
            requested_wallet: self.wallet,
            fixed_end: hi,
            rows: Vec::new(),
            pages: Vec::new(),
        };
        let mut cursor = None;
        let mut seen = HashSet::new();
        loop {
            let page =
                fetch_activity_page_v2(self.fetcher, self.base_url, &request, cursor.as_deref())
                    .await?;
            if page.has_more && page.row_count == 0 {
                return Err(V2AuthenticationError::EmptyContinuation {
                    index: read.pages.len(),
                }
                .into());
            }
            if let Some(next) = &page.next_cursor
                && !seen.insert(next.clone())
            {
                return Err(V2AuthenticationError::RepeatedCursor(next.clone()).into());
            }
            cursor = page.next_cursor;
            read.rows.extend(page.rows);
            read.anomalies.extend(page.anomalies);
            read.pages.push(page.evidence);
            if read.rows.len() + read.anomalies.len()
                > usize::try_from(ACTIVITY_MAX_OFFSET + RECONCILIATION_PAGE_LIMIT - 1)
                    .map_err(|_| ActivityReadError::RowCountOverflow)?
            {
                if hi == lo + 1 {
                    return Err(ActivityReadError::SaturatedTerminalSecond {
                        end: hi,
                        offset: ACTIVITY_MAX_OFFSET,
                    });
                }
                // Anomalies count toward capacity and the ASC sizing prefix too.
                let mut seconds = read
                    .rows
                    .iter()
                    .map(|row| row.source_time.0.unix_timestamp())
                    .chain(
                        read.anomalies
                            .iter()
                            .map(|row| row.source_time.0.unix_timestamp()),
                    )
                    .collect::<Vec<_>>();
                let target = usize::try_from(ACTIVITY_MAX_OFFSET - 1)
                    .map_err(|_| ActivityReadError::RowCountOverflow)?;
                let (_, second, _) = seconds.select_nth_unstable(target);
                return Ok(V2WindowRead::OverCapacity(*second));
            }
            if !page.has_more {
                // A complete window must not consist solely of another wallet's history.
                if read.rows.is_empty()
                    && read
                        .anomalies
                        .iter()
                        .all(|anomaly| anomaly.kind == ActivityRowAnomalyKind::ForeignWallet)
                    && let Some(first) = read.anomalies.first()
                {
                    return Err(ActivityReadError::Parse(
                        ActivityParseError::WindowInvalidated(
                            ActivityWindowInvalidation::WalletMismatch {
                                row_index: first.row_index,
                                requested_wallet: self.wallet,
                                payload_wallet: first.wallet,
                            },
                        ),
                    ));
                }
                return Ok(V2WindowRead::Kept(read));
            }
        }
    }

    async fn read_v2(&mut self, skip_probe: bool) -> Result<WalkRead, BootstrapError> {
        let mut top = self.end;
        let mut exact = false;
        if !skip_probe {
            match self.window_v2(self.start, self.end).await {
                Ok(V2WindowRead::Kept(read)) => return Ok(WalkRead::Probe(read)),
                Ok(V2WindowRead::OverCapacity(second)) => {
                    top = (second - 1).max(self.start + 1);
                    exact = true;
                }
                Err(error) if excludes_wallet(&error) => {
                    return Ok(WalkRead::NoProgress(error.to_string()));
                }
                Err(error) if recoverable_retry_wait(&error).is_some() => {}
                Err(error) => return Err(activity_read_failure(self.wallet_hex, error)),
            }
        }
        let mut read = pe_source_polymarket_public::CompleteActivityRead {
            anomalies: Vec::new(),
            requested_wallet: self.wallet,
            fixed_end: self.start,
            rows: Vec::new(),
            pages: Vec::new(),
        };
        let mut reason = None;
        loop {
            // As in v1, the first proved window is attempted even after an expired probe.
            if !read.pages.is_empty()
                && (self.expired()
                    || self.held.count.load(Ordering::SeqCst) >= ACTIVITY_WALK_HELD_ROWS)
            {
                reason = Some(
                    if self.expired() {
                        "acquisition budget exhausted"
                    } else {
                        "activity walk held-row limit reached"
                    }
                    .to_owned(),
                );
                break;
            }
            let lo = read.fixed_end;
            match self.window_v2(lo, top).await {
                Ok(V2WindowRead::Kept(window)) => {
                    let count = window.rows.len() + window.anomalies.len();
                    self.held.keep(count)?;
                    read.fixed_end = window.fixed_end;
                    read.rows.extend(window.rows);
                    read.anomalies.extend(window.anomalies);
                    read.pages.extend(window.pages);
                    if read.fixed_end == self.end {
                        break;
                    }
                    let width = top - lo;
                    top = top
                        .saturating_add(width.saturating_mul(if count < 2500 { 8 } else { 1 }))
                        .min(self.end);
                    exact = false;
                }
                Ok(V2WindowRead::OverCapacity(second)) => {
                    if exact {
                        reason = Some("activity window grew between reads".to_owned());
                        break;
                    }
                    top = (second - 1).max(lo + 1);
                    exact = true;
                }
                Err(error) if excludes_wallet(&error) => {
                    reason = Some(error.to_string());
                    break;
                }
                Err(error) => {
                    let Some((deadline, wait)) = self.deadline.zip(recoverable_retry_wait(&error))
                    else {
                        return Err(activity_read_failure(self.wallet_hex, error));
                    };
                    if self.expired()
                        || tokio::time::timeout_at(deadline, tokio::time::sleep(wait))
                            .await
                            .is_err()
                        || self.expired()
                    {
                        reason = Some(format!("acquisition budget exhausted: {error}"));
                        break;
                    }
                    tracing::warn!(wallet = self.wallet_hex, %error, "activity window failed; retrying within the wallet budget");
                }
            }
        }
        if read.pages.is_empty() {
            Ok(WalkRead::NoProgress(
                reason.ok_or(BootstrapError::Internal)?,
            ))
        } else {
            Ok(WalkRead::Proved(read, reason))
        }
    }

    async fn read(&mut self, skip_probe: bool) -> Result<WalkRead, BootstrapError> {
        if !skip_probe {
            let probe = async || {
                fetch_activity_window_semantic_with_acceptance(
                    self.fetcher,
                    self.base_url,
                    self.wallet,
                    self.start,
                    self.end,
                    self.row_acceptance,
                )
                .await
            };
            match retry_activity_wallet_mismatch(
                self.wallet_hex,
                self.deadline,
                probe().await,
                probe,
            )
            .await
            {
                Ok(Some(read)) => return Ok(WalkRead::Probe(read)),
                Ok(None) => {}
                Err(error) if excludes_wallet(&error) => {
                    return Ok(WalkRead::NoProgress(error.to_string()));
                }
                Err(error) if recoverable_retry_wait(&error).is_some() => {}
                Err(error) => return Err(activity_read_failure(self.wallet_hex, error)),
            }
        }
        let mut read = pe_source_polymarket_public::CompleteActivityRead {
            anomalies: Vec::new(),
            requested_wallet: self.wallet,
            fixed_end: self.start,
            rows: Vec::new(),
            pages: Vec::new(),
        };
        let mut reason = None;
        'windows: loop {
            // A walk always attempts its first window, including after an expired probe.
            if !read.pages.is_empty()
                && (self.expired()
                    || self.held.count.load(Ordering::SeqCst) >= ACTIVITY_WALK_HELD_ROWS)
            {
                reason = Some(
                    if self.expired() {
                        "acquisition budget exhausted"
                    } else {
                        "activity walk held-row limit reached"
                    }
                    .to_owned(),
                );
                break;
            }
            let lo = read.fixed_end;
            let mut top = None;
            let window = loop {
                let mut read_window = async || {
                    let end = match top {
                        Some(end) => end,
                        None => {
                            let end = activity_window_end_with_acceptance(
                                self.fetcher,
                                self.base_url,
                                self.wallet,
                                lo,
                                self.end,
                                self.row_acceptance,
                            )
                            .await?;
                            top = Some(end);
                            end
                        }
                    };
                    fetch_activity_window_semantic_with_acceptance(
                        self.fetcher,
                        self.base_url,
                        self.wallet,
                        lo,
                        end,
                        self.row_acceptance,
                    )
                    .await
                };
                let outcome = retry_activity_wallet_mismatch(
                    self.wallet_hex,
                    self.deadline,
                    read_window().await,
                    read_window,
                )
                .await;
                match outcome {
                    Ok(Some(window)) => break window,
                    Ok(None) => {
                        reason = Some("looked-up activity window remained full".to_owned());
                        break 'windows;
                    }
                    Err(error) if excludes_wallet(&error) => {
                        reason = Some(error.to_string());
                        break 'windows;
                    }
                    Err(error) => {
                        let Some((deadline, wait)) =
                            self.deadline.zip(recoverable_retry_wait(&error))
                        else {
                            return Err(activity_read_failure(self.wallet_hex, error));
                        };
                        if self.expired()
                            || tokio::time::timeout_at(deadline, tokio::time::sleep(wait))
                                .await
                                .is_err()
                            || self.expired()
                        {
                            reason = Some(format!("acquisition budget exhausted: {error}"));
                            break 'windows;
                        }
                        tracing::warn!(wallet = self.wallet_hex, %error, "activity window failed; retrying within the wallet budget");
                    }
                }
            };
            self.held.keep(window.rows.len() + window.anomalies.len())?;
            read.fixed_end = window.fixed_end;
            read.rows.extend(window.rows);
            read.anomalies.extend(window.anomalies);
            read.pages.extend(window.pages);
            if read.fixed_end == self.end {
                break;
            }
        }
        if read.pages.is_empty() {
            Ok(WalkRead::NoProgress(
                reason.ok_or(BootstrapError::Internal)?,
            ))
        } else {
            Ok(WalkRead::Proved(read, reason))
        }
    }
}

#[expect(
    clippy::too_many_arguments,
    reason = "the optional admission proof stays with the collector's connection"
)]
async fn collect_activity_v2(
    mut connection: Connection,
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    identity: &ActivityIdentity,
    history_start_exclusive: Option<i64>,
    completed_at_unix: i64,
    limits: ActivityCollectionLimits,
    carry: Option<HistoryProofCarry>,
) -> Result<ActivityCoverageManifestV2, BootstrapError> {
    let ActivityIdentity {
        generation,
        reference_sha256,
        fixed_end_unix,
        wallets,
    } = identity;
    let (generation, fixed_end_unix) = (*generation, *fixed_end_unix);
    let began = Instant::now();
    let run_started_at_unix = OffsetDateTime::now_utc().unix_timestamp();
    let proof = CollectionProof::load(
        &connection,
        generation,
        HistoryProofCaller::ActivityCollection,
        carry,
    )?;
    if let Some(manifest) = completed_activity_manifest(
        &connection,
        generation,
        reference_sha256,
        fixed_end_unix,
        wallets,
        proof.as_ref(),
    )? {
        if proof
            .as_ref()
            .is_some_and(|proof| proof.identity.history_format_three())
        {
            log_collection_run(
                generation,
                run_started_at_unix,
                Duration::ZERO,
                began.elapsed(),
                Duration::ZERO,
                &CollectionWriteCounts::default(),
            )?;
        }
        return Ok(manifest);
    }
    // Wallet writes are atomic. An intact receipt now skips its wallet even if
    // a group was later deleted: completion re-verifies every wallet's content.
    let completed = validate_activity_receipts(
        &connection,
        generation,
        reference_sha256,
        fixed_end_unix,
        wallets,
        proof.as_ref(),
    )?;
    let missing = wallets
        .iter()
        .filter(|wallet| !completed.contains(*wallet))
        .cloned()
        .collect::<Vec<_>>();

    if proof.as_ref().is_some_and(|proof| proof.bulk_root) {
        // The final sort is far larger than Forge's memory. SQLITE_TMPDIR is an
        // operator-selected disk directory; never force this workload into RAM.
        connection.pragma_update(None, "temp_store", "FILE")?;
    }
    let proof_ref = proof.as_ref();
    let wallet_budget = limits.wallet_budget;
    let held_rows = &limits.held_rows;
    let (sender, mut receiver) = mpsc::channel(MAX_ACTIVITY_WALLET_FETCHES);
    let first_error = Arc::new(OnceLock::new());
    let producer_blocked = AtomicU64::new(0);
    let fetch_completed = AtomicU64::new(0);
    let reads = stream::iter(missing.into_iter().map(|wallet_hex| async move {
        if proof_ref.is_some_and(|proof| proof.deferred(&wallet_hex)) {
            return Ok(excluded_completion(wallet_hex, "dormant_deferred".to_owned(), fixed_end_unix));
        }
        if proof_ref.is_some_and(|proof| proof.infra_excluded(&wallet_hex)) {
            return Ok(excluded_completion(wallet_hex, INFRA_EXCLUSION_REASON.to_owned(), fixed_end_unix));
        }
        let wallet =
            WalletAddress::from_hex(&wallet_hex).map_err(|error| BootstrapError::Invalid {
                message: format!("frozen universe contains invalid wallet {wallet_hex}: {error}"),
            })?;
        // Non-salvageable payload defects retain whole-page failure semantics.
        // Identity 5 salvages the supported representation failures as page
        // evidence; earlier identities retain their recorded acceptance.
        let start_exclusive =
            proof_ref.map_or(history_start_exclusive, |proof| Some(proof.start(&wallet_hex)));
        // One deadline starts when this wallet is first polled. Format 3
        // checks it between proved windows and before outer retries; legacy
        // reads retain their timed whole-history acquisition (#681, #747).
        let deadline = wallet_budget.map(|budget| tokio::time::Instant::now() + budget);
        let (complete, _held_walk_rows, stopped) = if let Some(proof) = proof_ref.filter(|proof| proof.identity.history_format_three()) {
            let mut walk = ActivityWalk {
                fetcher, base_url, wallet, wallet_hex: &wallet_hex,
                start: proof.start(&wallet_hex), end: fixed_end_unix, deadline,
                row_acceptance: proof.identity.row_acceptance(),
                held: HeldWalkRows { count: Arc::clone(held_rows), rows: 0 },
            };
            let outcome = if proof.identity.version == 5 {
                walk.read_v2(proof.skip_probe(&wallet_hex)).await?
            } else {
                walk.read(proof.skip_probe(&wallet_hex)).await?
            };
            match outcome {
                WalkRead::Proved(complete, reason) => (complete, Some(walk.held), reason),
                WalkRead::NoProgress(reason) => {
                    tracing::warn!(wallet = %wallet_hex, generation, %reason, "activity wallet acquisition stopped without progress");
                    return Ok(excluded_completion(wallet_hex, reason, fixed_end_unix));
                }
                WalkRead::Probe(complete) => (complete, None, None),
            }
        } else {
            let mut attempts = 0u32;
            let mut last_failure = None;
            let complete = loop {
                attempts += 1;
                let read = async || {
                    fetch_complete_activity_semantic(
                        fetcher,
                        base_url,
                        wallet,
                        start_exclusive,
                        fixed_end_unix,
                        pe_source_polymarket_public::activity::ActivityRowAcceptance::Strict,
                    ).await
                };
                let outcome = match deadline {
                    Some(deadline) => tokio::time::timeout_at(deadline, read()).await,
                    None => Ok(read().await),
                };
                let outcome = match outcome {
                    Ok(result) => Ok(retry_activity_wallet_mismatch(&wallet_hex, deadline, result, read).await),
                    Err(elapsed) => Err(elapsed),
                };
                match outcome {
                    Ok(Ok(complete)) => break complete,
                    Ok(Err(error)) if excludes_wallet(&error) => {
                        tracing::warn!(
                            wallet = %wallet_hex,
                            generation,
                            %error,
                            "activity wallet excluded from the generation: venue history cannot be read"
                        );
                        return Ok::<_, BootstrapError>(excluded_completion(wallet_hex, error.to_string(), fixed_end_unix));
                    }
                    Ok(Err(error)) => {
                        let Some((deadline, wait)) = deadline.zip(recoverable_retry_wait(&error)) else {
                            return Err(activity_read_failure(&wallet_hex, error));
                        };
                        tracing::warn!(
                            wallet = %wallet_hex,
                            generation,
                            attempts,
                            %error,
                            "activity read failed; retrying within the wallet budget"
                        );
                        last_failure = Some(error.to_string());
                        if tokio::time::timeout_at(deadline, tokio::time::sleep(wait))
                            .await
                            .is_ok()
                        {
                            continue;
                        }
                    }
                    Err(_elapsed) => {}
                }
                let reason = format!(
                    "acquisition budget of {} s exhausted after {attempts} attempt(s){}",
                    wallet_budget.map_or(0, |budget| budget.as_secs()),
                    last_failure
                        .as_deref()
                        .map_or_else(String::new, |failure| format!(": {failure}")),
                );
                tracing::warn!(
                    wallet = %wallet_hex,
                    generation,
                    %reason,
                    "activity wallet excluded from the generation: acquisition budget exhausted"
                );
                return Ok(excluded_completion(wallet_hex, reason, fixed_end_unix));
            };
            (complete, None, None)
        };
        if let Some(reason) = &stopped {
            tracing::warn!(wallet = %wallet_hex, generation, %reason, acquired_end = complete.fixed_end, "activity wallet acquisition stopped with proved windows");
        }
        let mut exclusion_reason = stopped;
        let fetched_source_row_count = u64::try_from(complete.rows.len() + complete.anomalies.len()).map_err(|_| BootstrapError::Internal)?;
        // The rows are needed only to aggregate: free them before the aggregate
        // sort, since a wallet can hold millions of rows (#588).
        let aggregated = aggregate_activity_rows(&complete.rows).map_err(ActivityReadError::from);
        let pages = complete.pages;
        drop(complete.rows);
        let (aggregates, source_row_count, aggregation_status) = match aggregated {
            Ok(mut aggregates) => {
                aggregates.sort_by(|left, right| {
                    left.source_time
                        .0
                        .unix_timestamp()
                        .cmp(&right.source_time.0.unix_timestamp())
                        .then_with(|| left.group_id.key().0.cmp(&right.group_id.key().0))
                });
                (aggregates, fetched_source_row_count, AggregationStatus::Complete)
            }
            // A history the aggregator cannot bucket deterministically (observed:
            // one fill reported as two rows with different venue timestamps)
            // excludes this wallet from the generation instead of failing the
            // cycle: its receipt keeps the fetched page evidence with zero
            // aggregates (`is_excluded_receipt`), so the ranker never sees the
            // wallet, the resume does not refetch it, every other wallet keeps
            // collecting, and the next generation reads the wallet again.
            Err(error) if excludes_wallet(&error) => {
                tracing::warn!(
                    wallet = %wallet_hex,
                    generation,
                    %error,
                    "activity wallet excluded from the generation: history cannot be aggregated deterministically"
                );
                exclusion_reason = Some(error.to_string());
                (Vec::new(), 0, AggregationStatus::Failed)
            }
            Err(error) => {
                return Err(BootstrapError::Polymarket {
                    wallet: wallet_hex,
                    message: error.to_string(),
                });
            }
        };
        Ok::<_, BootstrapError>(WalletActivityCompletion {
            wallet_hex,
            acquired_end: complete.fixed_end,
            _held_walk_rows,
            pages,
            aggregates,
            source_row_count,
            fetched_source_row_count,
            aggregation_status,
            exclusion_reason,
        })
    }))
    .map(|read| {
        let sender = &sender;
        let first_error = &first_error;
        let producer_blocked = &producer_blocked;
        let fetch_completed = &fetch_completed;
        async move {
            match read.await {
                Ok(completion) => {
                    let Ok(millis) = u64::try_from(began.elapsed().as_millis()) else {
                        let _ = first_error.set(BootstrapError::Internal);
                        return false;
                    };
                    fetch_completed.fetch_max(millis, Ordering::Relaxed);
                    let waiting = CompletionSendWait { started: Instant::now(), elapsed: producer_blocked, error: first_error };
                    let sent = sender.send(completion).await;
                    drop(waiting);
                    sent.is_ok()
                }
                Err(error) => { let _ = first_error.set(error); false }
            }
        }
    })
    .buffer_unordered(MAX_ACTIVITY_WALLET_FETCHES);
    let (finished_sender, mut finished_receiver) = oneshot::channel();
    // The first observed failure wins, including a writer failure while reads progress.
    let writer_error = Arc::clone(&first_error);
    let writer_reference = reference_sha256.clone();
    let writer_proof = proof.clone();
    incremental::log_writer_settings(&connection)?;
    let writer = std::thread::Builder::new()
        .name("activity-cache-writer".to_owned())
        .spawn(move || {
            let mut counts = CollectionWriteCounts::default();
            // One decode pool serves every carried wallet of this collection. A
            // commit failure is recorded where it happens, before the pool stops.
            let pool = aggregate_scan::scoped(|scan| {
                while let Some(completion) = receiver.blocking_recv() {
                    let (written, committed) = match writer_proof.as_ref() {
                        Some(proof) => commit_incremental_wallet(
                            scan,
                            &mut connection,
                            proof,
                            completed_at_unix,
                            &completion,
                        ),
                        None => (
                            CollectionWriteCounts::default(),
                            commit_activity_wallet_v2(
                                &mut connection,
                                generation,
                                &writer_reference,
                                fixed_end_unix,
                                completed_at_unix,
                                &completion,
                            ),
                        ),
                    };
                    if let Err(error) = committed.and(counts.add(written)) {
                        let _ = writer_error.set(error);
                        break;
                    }
                }
                Ok(())
            });
            if let Err(error) = pool {
                let _ = writer_error.set(error);
            }
            // Free any queued completions before signalling, so the collector's
            // synchronous join never waits on their destruction.
            drop(receiver);
            let writer_completed = began.elapsed();
            let _ = finished_sender.send(());
            (connection, counts, writer_completed)
        })?;
    let writer_finished = {
        let produce = async {
            futures::pin_mut!(reads);
            while let Some(sent) = reads.next().await {
                if !sent {
                    break;
                }
            }
        };
        tokio::select! {
            biased;
            _ = &mut finished_receiver => true,
            () = produce => false,
        }
    };
    let fetch_completed = Duration::from_millis(fetch_completed.load(Ordering::Relaxed));
    let producer_blocked = Duration::from_millis(producer_blocked.load(Ordering::Relaxed));
    // Stop reads, close the queue and drain accepted wallets after a read error.
    // Await termination before joining so SQLite cannot block the async runtime.
    // No return path after spawn may bypass this join: the caller holds the lock.
    drop(sender);
    if !writer_finished {
        let _ = finished_receiver.await;
    }
    let joined = writer.join().map_err(|_| BootstrapError::Cache {
        message: "activity cache writer thread panicked".to_owned(),
    })?;
    let (mut connection, counts, writer_completed) = joined;
    if proof
        .as_ref()
        .is_some_and(|proof| proof.identity.history_format_three())
    {
        log_collection_run(
            generation,
            run_started_at_unix,
            fetch_completed,
            writer_completed,
            producer_blocked,
            &counts,
        )?;
    }
    if let Some(error) = Arc::try_unwrap(first_error)
        .map_err(|_| BootstrapError::Internal)?
        .into_inner()
    {
        return Err(error);
    }

    // Validate and install against one snapshot. If an external WAL writer
    // commits after validation, SQLite refuses to promote this stale snapshot
    // to a write transaction instead of certifying changed rows.
    let transaction = connection.transaction()?;
    let _authorization = authorize_history_writes(&transaction)?;
    let bulk_root = proof.as_ref().is_some_and(|proof| proof.bulk_root);
    if bulk_root {
        require_bulk_root_state(
            &transaction,
            &proof.as_ref().ok_or(BootstrapError::Internal)?.identity,
        )?;
        tracing::info!(
            generation,
            "building bulk-root unique activity identity index"
        );
        // Never IF NOT EXISTS: successful construction is the global uniqueness
        // proof. Any failure rolls back only this seal, preserving wallet commits.
        transaction.execute_batch(ACTIVITY_ID_INDEX_SQL).map_err(|error| BootstrapError::Invalid {
            message: format!("bulk-root unique activity identity index build failed; rows and receipts retained, generation incomplete: {error}"),
        })?;
        verify_activity_identity_index(&transaction, true)?;
    }
    let staged = validate_activity_staging(
        &transaction,
        generation,
        reference_sha256,
        fixed_end_unix,
        wallets,
        proof.as_ref(),
    )?;
    let deferred = proof
        .as_ref()
        .and_then(|proof| proof.identity.deferred_wallets.as_ref())
        .map_or(0, Vec::len);
    let excluded = staged
        .excluded_count
        .checked_sub(u64::try_from(deferred).map_err(|_| BootstrapError::Internal)?)
        .ok_or(BootstrapError::Internal)?;
    if excluded > 0 {
        tracing::warn!(
            generation,
            excluded,
            "activity wallets excluded from the generation; see per-wallet exclusion reasons"
        );
    }
    tracing::info!(generation, deferred, "activity collection complete");
    let mut manifest = staged.into_manifest(
        generation,
        reference_sha256.clone(),
        fixed_end_unix,
        completed_at_unix,
    );
    if proof.is_some() {
        manifest.cursors = incremental::receipt_marker_v2();
    }
    record_completed_manifest(&transaction, &manifest)?;
    if bulk_root {
        transaction.pragma_update(None, "user_version", CACHE_SCHEMA_VERSION_V2)?;
    }
    drop(_authorization);
    transaction.commit()?;
    if bulk_root {
        checkpoint_truncate(&connection)?;
        tracing::info!(generation, "bulk-root activity sealed and checkpointed");
    }
    Ok(manifest)
}

/// Resume the collector on a scenario-owned connection, allowing SQL tracing
/// to schedule external commits at exact read/write boundaries without sleeps.
#[cfg(feature = "scenario")]
pub async fn populate_activity_fresh_v2_on_connection_for_test(
    mut connection: Connection,
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    generation: u64,
    full_read_wallets: &[String],
    fixed_end_unix: i64,
    completed_at_unix: i64,
) -> Result<ActivityCoverageManifestV2, BootstrapError> {
    require_schema(&connection, CACHE_SCHEMA_VERSION_V2)?;
    ensure_lane_a_v2_schema(&connection)?;
    let (record, carry) = begin_or_resume_fresh_collection(
        &mut connection,
        generation,
        full_read_wallets,
        false,
        || Ok(fixed_end_unix),
        completed_at_unix,
    )?;
    let identity = ActivityIdentity {
        generation: record.generation,
        reference_sha256: record.digest,
        fixed_end_unix: record.fixed_end_unix,
        wallets: record.wallets,
    };
    collect_activity_v2(
        connection,
        fetcher,
        base_url,
        &identity,
        FULL_HISTORY_START_EXCLUSIVE,
        completed_at_unix,
        None.into(),
        carry,
    )
    .await
}

/// Run a full walk on a scenario-owned connection.
#[cfg(feature = "scenario")]
pub fn load_history_proof_for_test(
    connection: &Connection,
    generation: u64,
) -> Result<(), BootstrapError> {
    let identity = generation_identity(connection, generation)?.ok_or(BootstrapError::Internal)?;
    incremental::HistoryProof::load(connection, &identity, HistoryProofCaller::Other)?;
    Ok(())
}

/// Compare every collection/history field after real admission with a fresh walk.
#[cfg(feature = "scenario")]
pub fn history_reuse_proof_matches_for_test(
    connection: &mut Connection,
    generation: u64,
    full_read_wallets: &[String],
    fixed_end_unix: i64,
) -> Result<bool, BootstrapError> {
    let (_, carry) = begin_or_resume_fresh_collection(
        connection,
        generation,
        full_read_wallets,
        false,
        || Ok(fixed_end_unix),
        fixed_end_unix,
    )?;
    let reused = CollectionProof::load(
        connection,
        generation,
        HistoryProofCaller::ActivityCollection,
        carry,
    )?;
    let fresh = CollectionProof::load(connection, generation, HistoryProofCaller::Other, None)?;
    Ok(reused == fresh)
}

/// Resume without admission or a carried history proof.
#[cfg(feature = "scenario")]
pub async fn collect_activity_v2_for_test(
    connection: Connection,
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    completed_at_unix: i64,
) -> Result<ActivityCoverageManifestV2, BootstrapError> {
    collect_activity_v2_with_limits_for_test(
        connection,
        fetcher,
        base_url,
        completed_at_unix,
        Arc::new(AtomicU64::new(0)),
        None,
    )
    .await
}

/// Collect with a scenario-owned shared row count and non-resetting wallet budget.
#[cfg(feature = "scenario")]
pub async fn collect_activity_v2_with_limits_for_test(
    connection: Connection,
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    completed_at_unix: i64,
    held_rows: Arc<AtomicU64>,
    wallet_budget: Option<Duration>,
) -> Result<ActivityCoverageManifestV2, BootstrapError> {
    let identity = activity_identity(&connection)?;
    collect_activity_v2(
        connection,
        fetcher,
        base_url,
        &identity,
        FULL_HISTORY_START_EXCLUSIVE,
        completed_at_unix,
        ActivityCollectionLimits {
            wallet_budget,
            held_rows,
        },
        None,
    )
    .await
}

/// Feed recorded acquisition evidence to the real wallet boundary, including
/// deliberately repeated aggregates normally coalesced by the source reader.
#[cfg(feature = "scenario")]
pub fn commit_activity_batch_for_test(
    connection: &mut Connection,
    wallet_hex: String,
    pages: Vec<ReconciliationPageEvidence>,
    aggregates: Vec<ActivityAggregate>,
) -> Result<(), BootstrapError> {
    let generation = activity_identity(connection)?.generation;
    let proof = CollectionProof::load(connection, generation, HistoryProofCaller::Other, None)?
        .ok_or(BootstrapError::Internal)?;
    let source_row_count = aggregates.iter().try_fold(0, |count, aggregate| {
        checked_activity_count(count, aggregate.row_count)
    })?;
    let source_row_count =
        if proof.identity.version == 5 && pages.iter().any(|page| !page.anomalies.is_empty()) {
            checked_activity_count(
                source_row_count,
                incremental::count_terminal_anomalies(
                    &wallet_hex,
                    &pages,
                    proof.start(&wallet_hex),
                    proof.identity.fixed_end_unix,
                )?,
            )?
        } else {
            source_row_count
        };
    let completion = WalletActivityCompletion {
        wallet_hex,
        acquired_end: proof.identity.fixed_end_unix,
        _held_walk_rows: None,
        pages,
        aggregates,
        source_row_count,
        fetched_source_row_count: source_row_count,
        aggregation_status: AggregationStatus::Complete,
        exclusion_reason: None,
    };
    aggregate_scan::scoped(|scan| {
        commit_incremental_wallet(scan, connection, &proof, 0, &completion).1
    })
}

// A source read that exhausted the fetcher's transient retries, or that the
// venue rate-limited, is the supervised temporary failure (exit 75), the same
// classification `clob.rs`/`events.rs` use; every completed wallet keeps its
// durable receipt, so the retry fetches only the remainder.
// A venue payload this collector cannot represent deterministically excludes
// one wallet; transport failures and locally generated requests do not (#588).
// An enabled wallet budget additionally excludes a wallet whose acquisition
// cannot complete in time, after retrying recoverable failures in place (#681).
fn excludes_wallet(error: &ActivityReadError) -> bool {
    matches!(
        error,
        ActivityReadError::V2Envelope(_)
            | ActivityReadError::V2Authentication(_)
            | ActivityReadError::Parse(_)
            | ActivityReadError::Aggregate(_)
            | ActivityReadError::Identity(_)
            | ActivityReadError::RowOutsideBounds { .. }
    )
}

/// The receipt of a wallet excluded from the generation: no page evidence, no
/// aggregates, an explicit failed acquisition carrying the reason.
fn excluded_completion(
    wallet_hex: String,
    reason: String,
    acquired_end: i64,
) -> WalletActivityCompletion {
    WalletActivityCompletion {
        wallet_hex,
        acquired_end,
        _held_walk_rows: None,
        pages: Vec::new(),
        aggregates: Vec::new(),
        source_row_count: 0,
        exclusion_reason: Some(reason),
        fetched_source_row_count: 0,
        aggregation_status: AggregationStatus::NotAttempted,
    }
}

/// Seconds between in-place retries of a recoverable read failure under a
/// wallet budget when the venue names no `Retry-After`, or names a shorter one
/// (`activity_recoverable_retry_secs` in `docs/_GLOSSARY.md`).
const ACTIVITY_RECOVERABLE_RETRY_SECS: u64 = 30;

/// Total attempts for a wrong-wallet activity window, including the initial read
/// (`activity_wallet_mismatch_max_attempts` in `docs/_GLOSSARY.md`).
const ACTIVITY_WALLET_MISMATCH_MAX_ATTEMPTS: u32 = 3;

/// Retry a venue response bound to the wrong wallet before applying the normal
/// exclusion rules. Restart the same acquisition unit; never keep its rejected
/// rows or pages. Initial reads retain the caller's existing deadline policy.
async fn retry_activity_wallet_mismatch<T>(
    wallet_hex: &str,
    deadline: Option<tokio::time::Instant>,
    mut outcome: Result<T, ActivityReadError>,
    mut read: impl AsyncFnMut() -> Result<T, ActivityReadError>,
) -> Result<T, ActivityReadError> {
    for attempt in 2..=ACTIVITY_WALLET_MISMATCH_MAX_ATTEMPTS {
        let error = match outcome {
            Err(
                error @ ActivityReadError::Parse(ActivityParseError::WindowInvalidated(
                    ActivityWindowInvalidation::WalletMismatch { .. },
                )),
            ) => error,
            other => return other,
        };
        let retry_at =
            tokio::time::Instant::now() + Duration::from_secs(ACTIVITY_RECOVERABLE_RETRY_SECS);
        if deadline.is_some_and(|deadline| retry_at >= deadline) {
            return Err(error);
        }
        tokio::time::sleep_until(retry_at).await;
        if deadline.is_some_and(|deadline| tokio::time::Instant::now() >= deadline) {
            return Err(error);
        }
        tracing::warn!(wallet = wallet_hex, attempt, %error, "activity wallet mismatch; retrying read");
        outcome = match deadline {
            Some(deadline) => tokio::select! {
                biased;
                () = tokio::time::sleep_until(deadline) => return Err(error),
                result = read() => {
                    if tokio::time::Instant::now() >= deadline {
                        return Err(error);
                    }
                    result
                }
            },
            None => read().await,
        };
    }
    outcome
}

/// How long to wait before retrying a failure the collector may retry within
/// a wallet budget — the same set `activity_read_failure` otherwise ends the
/// run with; `None` for every other failure.
fn recoverable_retry_wait(error: &ActivityReadError) -> Option<Duration> {
    let secs = match error {
        ActivityReadError::Fetch {
            source: SourceError::RateLimited { retry_after_secs },
            ..
        } => u64::from(*retry_after_secs).max(ACTIVITY_RECOVERABLE_RETRY_SECS),
        ActivityReadError::Fetch {
            source: SourceError::Transient { .. },
            ..
        } => ACTIVITY_RECOVERABLE_RETRY_SECS,
        _ => return None,
    };
    Some(Duration::from_secs(secs))
}

fn activity_read_failure(wallet_hex: &str, error: ActivityReadError) -> BootstrapError {
    match error {
        ActivityReadError::Fetch {
            source: SourceError::Transient { .. } | SourceError::RateLimited { .. },
            ..
        } => BootstrapError::TransientSource {
            source_name: "polymarket-activity",
            message: format!("{wallet_hex}: {error}"),
        },
        other => BootstrapError::Polymarket {
            wallet: wallet_hex.to_owned(),
            message: other.to_string(),
        },
    }
}

/// Seal a verified hash-qualified online backup as generation two.
///
/// `PRAGMA quick_check` runs before the first migration; a schema-two resume
/// validates its manifest without a structural scan. Activation checks the
/// resulting candidate, including any damage introduced during sealing.
/// A WAL backup is checkpointed
/// with `wal_checkpoint(TRUNCATE)` and must report `busy=0` and every frame
/// checkpointed; otherwise migration refuses rather than guessing whether the
/// main file contains the committed tail.
pub fn migrate_cache_v2(
    cache_path: &Path,
    manifest_path: &Path,
) -> Result<CacheMigrationReport, BootstrapError> {
    require_regular_file(cache_path, "cache online backup")?;
    require_regular_file(manifest_path, "cache build manifest")?;
    let manifest_bytes = std::fs::read(manifest_path)?;
    let manifest: CacheV2BuildManifest = serde_json::from_slice(&manifest_bytes)?;
    if manifest.manifest_version != CACHE_BUILD_MANIFEST_VERSION {
        return invalid(format!(
            "cache build manifest version {} is unsupported",
            manifest.manifest_version
        ));
    }
    validate_hex_sha256(&manifest.backup_sha256, "backup_sha256")?;
    // Refuse the private fence before hashing a potentially very large cache.
    let mut connection = open_existing_rw(cache_path)?;
    let before_hash = sha256_file(cache_path)?;
    let manifest_sha256 = sha256_bytes(&manifest_bytes);

    let found: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if found == CACHE_SCHEMA_VERSION_V2 {
        ensure_lane_a_v2_schema(&connection)?;
        checkpoint_truncate(&connection)?;
        let stored: Option<(String, i64, i64, i64)> = connection
            .query_row(
                "SELECT input_manifest_sha256, legacy_trade_count, legacy_resolution_count, \
                        legacy_cursor_count FROM sealed_generation_manifests WHERE generation = 1",
                [],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
            )
            .optional()?;
        let Some((stored_hash, trades, resolutions, cursors)) = stored else {
            return invalid("v2 cache omitted its sealed-generation manifest".to_owned());
        };
        if stored_hash != manifest_sha256 {
            return invalid("v2 cache was built from a different manifest".to_owned());
        }
        connection.close().map_err(|(_, error)| error)?;
        sync_file_and_parent(cache_path)?;
        return Ok(CacheMigrationReport {
            cache_path: std::fs::canonicalize(cache_path)?,
            input_manifest_sha256: manifest_sha256,
            legacy_trade_count: to_u64(trades, "legacy trade count")?,
            legacy_resolution_count: to_u64(resolutions, "legacy resolution count")?,
            legacy_cursor_count: to_u64(cursors, "legacy cursor count")?,
            resumed: true,
        });
    }
    if before_hash != manifest.backup_sha256 {
        return invalid(format!(
            "online-backup hash mismatch: manifest {}, file {before_hash}",
            manifest.backup_sha256
        ));
    }
    verify_manifest_wal_binding(cache_path, &manifest)?;
    quick_check(&connection, "migration_input", cache_path)?;
    checkpoint_truncate(&connection)?;
    require_reclamation_ready(&connection)?;
    if found != 0 && found != CACHE_SCHEMA_VERSION_V1 {
        return invalid(format!("cannot migrate cache schema version {found}"));
    }
    for table in ["trades", "market_resolutions", "source_cursor"] {
        require_table(&connection, table)?;
    }

    let legacy_trade_count = count_rows(&connection, "trades")?;
    let legacy_resolution_count = count_rows(&connection, "market_resolutions")?;
    let legacy_cursor_count = count_rows(&connection, "source_cursor")?;
    let source_bounds_json = canonical_json(&manifest.source_bounds)?;
    let cursors_json = canonical_json(&manifest.cursors)?;
    let hashes_json = canonical_json(&manifest.hashes)?;
    let transaction =
        connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    transaction.execute_batch(
        "ALTER TABLE trades RENAME TO trades_v1_sealed;
         ALTER TABLE market_resolutions RENAME TO market_resolutions_v1_sealed;
         ALTER TABLE source_cursor RENAME TO source_cursor_v1_sealed;",
    )?;
    ensure_lane_a_v2_schema(&transaction)?;
    transaction.execute(
        "INSERT INTO sealed_generation_manifests
             (generation, input_manifest_sha256, source_bounds_json, cursors_json, hashes_json,
              legacy_trade_count, legacy_resolution_count, legacy_cursor_count, sealed_at_unix)
         VALUES (1, ?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8)",
        params![
            manifest_sha256,
            source_bounds_json,
            cursors_json,
            hashes_json,
            legacy_trade_count,
            legacy_resolution_count,
            legacy_cursor_count,
            manifest.sealed_at_unix,
        ],
    )?;
    transaction.execute(
        "INSERT INTO cache_v2_migration_state
             (singleton, phase, input_manifest_sha256, updated_at_unix)
         VALUES (1, 'schema_sealed', ?1, ?2)",
        params![manifest_sha256, manifest.sealed_at_unix],
    )?;
    transaction.pragma_update(None, "user_version", CACHE_SCHEMA_VERSION_V2)?;
    transaction.commit()?;
    checkpoint_truncate(&connection)?;
    connection.close().map_err(|(_, error)| error)?;
    sync_file_and_parent(cache_path)?;

    Ok(CacheMigrationReport {
        cache_path: std::fs::canonicalize(cache_path)?,
        input_manifest_sha256: manifest_sha256,
        legacy_trade_count: to_u64(legacy_trade_count, "legacy trade count")?,
        legacy_resolution_count: to_u64(legacy_resolution_count, "legacy resolution count")?,
        legacy_cursor_count: to_u64(legacy_cursor_count, "legacy cursor count")?,
        resumed: false,
    })
}

struct WalletActivityCompletion {
    wallet_hex: String,
    pages: Vec<ReconciliationPageEvidence>,
    aggregates: Vec<ActivityAggregate>,
    /// Why this wallet is excluded from the generation, when it is. A read that
    /// failed while parsing has no page evidence to keep. This reason is also
    /// the exclusion marker for legacy receipts without acquisition proofs.
    exclusion_reason: Option<String>,
    /// Rows that entered `aggregates`, including a proved partial. The writer
    /// keeps fetched counts inside the acquisition on an excluded receipt.
    source_row_count: u64,
    fetched_source_row_count: u64,
    aggregation_status: AggregationStatus,
    acquired_end: i64,
    _held_walk_rows: Option<HeldWalkRows>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActivityWalletReceiptProof {
    wallet_hex: String,
    pages: Vec<ReconciliationPageEvidence>,
    ordered_aggregate_digest: String,
    source_row_count: u64,
    aggregate_count: u64,
    schema_version: u32,
    parser_version: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    acquisition: Option<ActivityAcquisition>,
    /// Omitted for ordinary receipts to preserve their authentic proof bytes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    exclusion_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ActivityReadMode {
    Full,
    Incremental,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum AggregationStatus {
    Complete,
    Failed,
    /// Acquisition failed before complete page evidence or aggregation existed.
    NotAttempted,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ActivityDisposition {
    Complete,
    Excluded,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ActivityExclusionReason {
    AcquisitionFailure,
    AggregationFailure,
    CrossBoundaryCollision,
    DormantDeferred,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActivityPredecessor {
    generation: u64,
    manifest_sha256: String,
    wallet_receipt_sha256: String,
    ordered_aggregate_digest: String,
    aggregate_count: u64,
    source_row_count: u64,
    carried: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
struct ActivityAcquisition {
    version: u32,
    mode: ActivityReadMode,
    start_exclusive: i64,
    fixed_end_unix: i64,
    aggregation_status: AggregationStatus,
    fetched_aggregate_digest: Option<String>,
    fetched_aggregate_count: Option<u64>,
    fetched_source_row_count: u64,
    read_sha256: String,
    predecessor: Option<ActivityPredecessor>,
    disposition: ActivityDisposition,
    exclusion_reason: Option<ActivityExclusionReason>,
}

impl ActivityWalletReceiptProof {
    /// An infra exclusion (#826) never replaces retained history, not even for a frozen repair.
    fn infra_excluded(&self) -> bool {
        self.exclusion_reason.as_deref() == Some(INFRA_EXCLUSION_REASON)
    }

    fn partial(&self) -> bool {
        self.acquisition.as_ref().is_some_and(|acquisition| {
            matches!(acquisition.version, 3 | 4)
                && acquisition.disposition == ActivityDisposition::Excluded
                && acquisition.exclusion_reason == Some(ActivityExclusionReason::AcquisitionFailure)
                && acquisition.aggregation_status == AggregationStatus::Complete
        })
    }

    fn continuation(&self) -> Option<(ActivityReadMode, i64)> {
        let acquisition = self.acquisition.as_ref()?;
        if !matches!(acquisition.version, 3 | 4)
            || acquisition.disposition != ActivityDisposition::Excluded
            || acquisition.exclusion_reason != Some(ActivityExclusionReason::AcquisitionFailure)
        {
            return None;
        }
        if self.partial() {
            Some((ActivityReadMode::Incremental, acquisition.fixed_end_unix))
        } else {
            Some((acquisition.mode.clone(), acquisition.start_exclusive))
        }
    }

    fn excluded(&self) -> bool {
        self.acquisition.as_ref().map_or_else(
            || {
                is_excluded_receipt(
                    self.aggregate_count,
                    &self.pages,
                    self.exclusion_reason.as_deref(),
                )
            },
            |proof| proof.disposition == ActivityDisposition::Excluded,
        )
    }
}

/// A wallet excluded from its generation by `collect_activity_v2`: its receipt
/// records the reason, or (for receipts written before that column existed)
/// carries page rows that produced no aggregates. A wallet with no history has
/// zero aggregates too, but no reason and no page rows.
fn is_excluded_receipt(
    aggregate_count: u64,
    pages: &[ReconciliationPageEvidence],
    exclusion_reason: Option<&str>,
) -> bool {
    exclusion_reason.is_some()
        || (aggregate_count == 0 && pages.iter().any(|page| page.row_count > 0))
}

fn retained_receipt_marker() -> Value {
    serde_json::json!({"receipt_storage": "activity_wallet_coverage_staging_v2", "version": 1})
}

// Arrays alone select authentic historical manifests. No unknown object can
// fall back to that reader, even when its retained rows are absent or damaged.
fn uses_retained_receipts(cursors: &Value) -> Result<bool, BootstrapError> {
    if cursors.is_array() {
        Ok(false)
    } else if cursors == &retained_receipt_marker() || cursors == &incremental::receipt_marker_v2()
    {
        Ok(true)
    } else {
        invalid("unknown activity receipt storage marker".to_owned())
    }
}

struct ValidatedActivityStaging {
    wallet_count: u64,
    excluded_count: u64,
    source_row_count: u64,
    group_count: u64,
    aggregate_digest: String,
    receipt_set_digest: String,
}

impl ValidatedActivityStaging {
    fn into_manifest(
        self,
        generation: u64,
        reference_sha256: String,
        fixed_end_unix: i64,
        completed_at_unix: i64,
    ) -> ActivityCoverageManifestV2 {
        ActivityCoverageManifestV2 {
            generation,
            reference_sha256,
            wallet_count: self.wallet_count,
            receipt_set_digest: self.receipt_set_digest,
            aggregate_digest: self.aggregate_digest,
            source_row_count: self.source_row_count,
            group_count: self.group_count,
            source_bounds: serde_json::json!({
                "start_exclusive": null,
                "end_inclusive": fixed_end_unix,
                "wallet_count": self.wallet_count,
            }),
            cursors: retained_receipt_marker(),
            page_hashes: Vec::new(),
            completed_at_unix,
            schema_version: ACTIVITY_SCHEMA_VERSION,
            parser_version: ACTIVITY_PARSER_VERSION,
        }
    }
}

// Both staging and completed representations validate wallet content through
// this owner. Only a wallet's typed aggregates and serialization are resident.
struct ActivityValidation {
    wallet_count: u64,
    excluded_count: u64,
    source_row_count: u64,
    group_count: u64,
    aggregates: JsonArrayDigest,
    receipts: ReceiptSetDigest,
}

impl ActivityValidation {
    fn new(generation: u64, reference: &str, end: i64) -> Result<Self, BootstrapError> {
        Ok(Self {
            wallet_count: 0,
            excluded_count: 0,
            source_row_count: 0,
            group_count: 0,
            aggregates: JsonArrayDigest::new(),
            receipts: ReceiptSetDigest::new(generation, reference, end)?,
        })
    }

    /// Reads the wallet's stored aggregates across the host's cores and hands
    /// each retained aggregate to `retain`; a caller that only certifies the
    /// generation keeps none of them.
    fn visit(
        &mut self,
        scan: &mut aggregate_scan::Scan,
        connection: &Connection,
        generation: i64,
        receipt: &ActivityWalletReceiptProof,
        mut retain: impl FnMut(ActivityAggregate),
    ) -> Result<(), BootstrapError> {
        if receipt
            .acquisition
            .as_ref()
            .is_some_and(|acquisition| matches!(acquisition.version, 3 | 4))
        {
            return self.record_fetched(receipt);
        }
        let mut wallet = WalletCommitments::new(receipt, &mut self.aggregates);
        // A receipt without aggregates (an exclusion or a deferred quiet wallet)
        // owns no row of this generation. Its retained history is older, and the
        // generation's row count, checked against the receipts' total, proves no
        // unreceipted row exists; walking that history would read it all to find none.
        if receipt.aggregate_count > 0 {
            let unserializable = scan.for_each(
                connection,
                generation,
                &receipt.wallet_hex,
                |aggregate, json| {
                    wallet.push(&aggregate, json);
                    retain(aggregate);
                    Ok(())
                },
            )?;
            wallet.hold(unserializable);
        }
        let source_rows = wallet.finish()?;
        self.record(receipt, source_rows)
    }

    fn record(
        &mut self,
        receipt: &ActivityWalletReceiptProof,
        source_rows: u64,
    ) -> Result<(), BootstrapError> {
        self.receipts.push(receipt)?;
        self.wallet_count = checked_activity_count(self.wallet_count, 1)?;
        self.excluded_count =
            checked_activity_count(self.excluded_count, u64::from(receipt.excluded()))?;
        self.source_row_count = checked_activity_count(self.source_row_count, source_rows)?;
        self.group_count = checked_activity_count(self.group_count, receipt.aggregate_count)?;
        Ok(())
    }

    fn record_fetched(
        &mut self,
        receipt: &ActivityWalletReceiptProof,
    ) -> Result<(), BootstrapError> {
        self.aggregates.push(&receipt.ordered_aggregate_digest)?;
        self.record(receipt, receipt.source_row_count)
    }

    fn finish(self) -> ValidatedActivityStaging {
        ValidatedActivityStaging {
            wallet_count: self.wallet_count,
            excluded_count: self.excluded_count,
            source_row_count: self.source_row_count,
            group_count: self.group_count,
            aggregate_digest: self.aggregates.finish(),
            receipt_set_digest: self.receipts.finish(),
        }
    }
}

/// One wallet's commitments, fed one aggregate at a time.
///
/// A single serialization feeds the wallet digest, the generation digest and
/// the acquisition partition, and no whole-wallet JSON is ever resident
/// (#588, #670). `finish` reports failures in the order a whole-slice pass
/// reported them.
struct WalletCommitments<'wallet> {
    receipt: &'wallet ActivityWalletReceiptProof,
    generation: &'wallet mut JsonArrayDigest,
    wallet: JsonArrayDigest,
    partition: incremental::AcquisitionPartition<'wallet>,
    count: u64,
    source_rows: u64,
    overflow: Option<BootstrapError>,
    unserializable: Option<BootstrapError>,
}

impl<'wallet> WalletCommitments<'wallet> {
    fn new(
        receipt: &'wallet ActivityWalletReceiptProof,
        generation: &'wallet mut JsonArrayDigest,
    ) -> Self {
        Self {
            receipt,
            generation,
            wallet: JsonArrayDigest::new(),
            partition: incremental::AcquisitionPartition::new(receipt),
            count: 0,
            source_rows: 0,
            overflow: None,
            unserializable: None,
        }
    }

    /// `json` is absent only for a row the scan could not serialize, and for
    /// the rows after it: the whole-wallet count still precedes that failure.
    fn push(&mut self, aggregate: &ActivityAggregate, json: Option<&[u8]>) {
        match (
            checked_activity_count(self.count, 1),
            checked_activity_count(self.source_rows, aggregate.row_count),
        ) {
            (Ok(count), Ok(source_rows)) => {
                self.count = count;
                self.source_rows = source_rows;
            }
            (Err(error), _) | (_, Err(error)) => {
                self.overflow = self.overflow.take().or(Some(error))
            }
        }
        if let Some(json) = json {
            self.wallet.push_json(json);
            self.generation.push_json(json);
            self.partition.push(aggregate, json);
        }
    }

    fn hold(&mut self, unserializable: Option<BootstrapError>) {
        self.unserializable = unserializable;
    }

    fn finish(self) -> Result<u64, BootstrapError> {
        let Self {
            receipt,
            wallet,
            partition,
            count,
            source_rows,
            overflow,
            unserializable,
            generation: _,
        } = self;
        // The order a whole-wallet pass reported in: it counted the wallet,
        // then serialized it, then compared its receipt.
        if let Some(overflow) = overflow {
            return Err(overflow);
        }
        if let Some(unserializable) = unserializable {
            return Err(unserializable);
        }
        if receipt.aggregate_count != count
            || receipt.source_row_count != source_rows
            || receipt.ordered_aggregate_digest != wallet.finish()
        {
            return invalid(format!(
                "activity receipt aggregate mismatch for {}",
                receipt.wallet_hex
            ));
        }
        partition.finish()?;
        Ok(source_rows)
    }
}

fn checked_activity_count(total: u64, count: u64) -> Result<u64, BootstrapError> {
    total
        .checked_add(count)
        .ok_or_else(|| BootstrapError::Invalid {
            message: "activity count overflow".to_owned(),
        })
}

fn bind_frozen_activity_identity(
    connection: &Connection,
    reference_sha256: &str,
    generation: u64,
    fixed_end_unix: i64,
) -> Result<(), BootstrapError> {
    let generation = to_i64(generation, "activity generation")?;
    let changed = connection.execute(
        "UPDATE cache_frozen_payload_verifications
         SET activity_generation = COALESCE(activity_generation, ?2),
             fixed_end_unix = COALESCE(fixed_end_unix, ?3)
         WHERE reference_sha256 = ?1
           AND (activity_generation IS NULL OR activity_generation = ?2)
           AND (fixed_end_unix IS NULL OR fixed_end_unix = ?3)",
        params![reference_sha256, generation, fixed_end_unix],
    )?;
    if changed == 1 {
        Ok(())
    } else {
        invalid("frozen payload was rebound to another activity generation or end".to_owned())
    }
}

fn commit_activity_wallet_v2(
    connection: &mut Connection,
    generation: u64,
    reference_sha256: &str,
    fixed_end_unix: i64,
    completed_at_unix: i64,
    completion: &WalletActivityCompletion,
) -> Result<(), BootstrapError> {
    let generation_i64 = to_i64(generation, "activity generation")?;
    let aggregate_count =
        u64::try_from(completion.aggregates.len()).map_err(|_| BootstrapError::Invalid {
            message: format!(
                "activity aggregate count overflow for {}",
                completion.wallet_hex
            ),
        })?;
    let digest = aggregate_digest(&completion.aggregates)?;
    let page_evidence_json = canonical_json(&completion.pages)?;
    let transaction = connection.transaction()?;
    transaction.execute(
        "DELETE FROM activity_groups_v2
         WHERE coverage_generation = ?1 AND wallet_hex = ?2",
        params![generation_i64, completion.wallet_hex],
    )?;
    for aggregate in &completion.aggregates {
        insert_activity_aggregate(
            &transaction,
            generation_i64,
            &completion.wallet_hex,
            aggregate,
        )?;
    }
    let changed = transaction.execute(
        "INSERT INTO activity_wallet_coverage_staging_v2
             (generation, wallet_hex, reference_sha256, fixed_end_unix,
              page_evidence_json, ordered_aggregate_digest, source_row_count,
              aggregate_count, schema_version, parser_version, completed_at_unix,
              exclusion_reason)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12)
         ON CONFLICT(generation, wallet_hex) DO UPDATE SET
             reference_sha256 = excluded.reference_sha256,
             fixed_end_unix = excluded.fixed_end_unix,
             page_evidence_json = excluded.page_evidence_json,
             ordered_aggregate_digest = excluded.ordered_aggregate_digest,
             source_row_count = excluded.source_row_count,
             aggregate_count = excluded.aggregate_count,
             schema_version = excluded.schema_version,
             parser_version = excluded.parser_version,
             completed_at_unix = excluded.completed_at_unix,
             exclusion_reason = excluded.exclusion_reason
         WHERE activity_wallet_coverage_staging_v2.reference_sha256 = excluded.reference_sha256
           AND activity_wallet_coverage_staging_v2.fixed_end_unix = excluded.fixed_end_unix
           AND activity_wallet_coverage_staging_v2.page_evidence_json = excluded.page_evidence_json
           AND activity_wallet_coverage_staging_v2.ordered_aggregate_digest = excluded.ordered_aggregate_digest
           AND activity_wallet_coverage_staging_v2.source_row_count = excluded.source_row_count
           AND activity_wallet_coverage_staging_v2.aggregate_count = excluded.aggregate_count
           AND activity_wallet_coverage_staging_v2.schema_version = excluded.schema_version
           AND activity_wallet_coverage_staging_v2.parser_version = excluded.parser_version
           AND COALESCE(activity_wallet_coverage_staging_v2.exclusion_reason, '')
               = COALESCE(excluded.exclusion_reason, '')",
        params![
            generation_i64,
            completion.wallet_hex,
            reference_sha256,
            fixed_end_unix,
            page_evidence_json,
            digest,
            to_i64(completion.source_row_count, "activity source-row count")?,
            to_i64(aggregate_count, "activity aggregate count")?,
            i64::from(ACTIVITY_SCHEMA_VERSION),
            i64::from(ACTIVITY_PARSER_VERSION),
            completed_at_unix,
            completion.exclusion_reason,
        ],
    )?;
    if changed != 1 {
        return invalid(format!(
            "activity wallet {} was replayed with different receipt evidence",
            completion.wallet_hex
        ));
    }
    transaction.commit()?;
    Ok(())
}

fn insert_activity_aggregate(
    transaction: &rusqlite::Transaction<'_>,
    generation: i64,
    expected_wallet: &str,
    aggregate: &ActivityAggregate,
) -> Result<(), BootstrapError> {
    insert_activity_aggregate_mode(transaction, generation, expected_wallet, aggregate, false)
}

fn insert_activity_aggregate_strict(
    transaction: &rusqlite::Transaction<'_>,
    generation: i64,
    expected_wallet: &str,
    aggregate: &ActivityAggregate,
) -> Result<(), BootstrapError> {
    insert_activity_aggregate_mode(transaction, generation, expected_wallet, aggregate, true)
}

fn insert_activity_aggregate_mode(
    transaction: &rusqlite::Transaction<'_>,
    generation: i64,
    expected_wallet: &str,
    aggregate: &ActivityAggregate,
    strict: bool,
) -> Result<(), BootstrapError> {
    let source_trade_id = aggregate.group_id.key();
    validate_g2_id(&source_trade_id.0)?;
    let components = aggregate.group_id.components();
    if components.wallet.to_string() != expected_wallet {
        return invalid(format!(
            "activity aggregate {} belongs to another wallet",
            source_trade_id.0
        ));
    }
    let side = components.side.map(|value| match value {
        pe_core_types::Side::Buy => "buy",
        pe_core_types::Side::Sell => "sell",
    });
    let sql = "INSERT INTO activity_groups_v2
             (source_trade_id, coverage_generation, semantic_revision, components_json,
              wallet_hex, transaction_hash, activity_type, condition_id, asset, outcome_id,
              side, row_count, share_amount_str, price_weighted_share_amount_str,
              source_usdc_amount_str, source_time_unix, is_combo, schema_version,
              parser_version)
         VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14,
                 ?15, ?16, ?17, ?18, ?19)
         ON CONFLICT(source_trade_id) DO UPDATE SET
             coverage_generation = excluded.coverage_generation,
             semantic_revision = excluded.semantic_revision,
             components_json = excluded.components_json,
             wallet_hex = excluded.wallet_hex,
             transaction_hash = excluded.transaction_hash,
             activity_type = excluded.activity_type,
             condition_id = excluded.condition_id,
             asset = excluded.asset,
             outcome_id = excluded.outcome_id,
             side = excluded.side,
             row_count = excluded.row_count,
             share_amount_str = excluded.share_amount_str,
             price_weighted_share_amount_str = excluded.price_weighted_share_amount_str,
             source_usdc_amount_str = excluded.source_usdc_amount_str,
             source_time_unix = excluded.source_time_unix,
             is_combo = excluded.is_combo,
             schema_version = excluded.schema_version,
             parser_version = excluded.parser_version
         WHERE activity_groups_v2.semantic_revision = excluded.semantic_revision";
    let sql = if strict {
        sql.split(" ON CONFLICT")
            .next()
            .ok_or(BootstrapError::Internal)?
    } else {
        sql
    };
    let mut statement = transaction.prepare_cached(sql)?;
    let changed = statement.execute(params![
        source_trade_id.0,
        generation,
        aggregate.semantic_revision.as_str(),
        canonical_json(components)?,
        expected_wallet,
        components.transaction_hash,
        components.activity_type.as_str(),
        components.condition_id.as_ref().map(ToString::to_string),
        components.asset.as_ref().map(ToString::to_string),
        components.outcome.map(|value| i64::from(value.0)),
        side,
        to_i64(aggregate.row_count, "activity row count")?,
        aggregate.share_sum.to_decimal().to_string(),
        aggregate.price_weighted_share_sum.0.to_string(),
        aggregate.source_usdc_sum.to_decimal().to_string(),
        aggregate.source_time.0.unix_timestamp(),
        i64::from(aggregate.is_combo),
        i64::from(ACTIVITY_SCHEMA_VERSION),
        i64::from(ACTIVITY_PARSER_VERSION),
    ])?;
    if changed == 1 {
        Ok(())
    } else {
        invalid(format!(
            "activity group {} was replayed with a different semantic revision",
            source_trade_id.0
        ))
    }
}

fn validate_activity_receipts(
    connection: &Connection,
    generation: u64,
    reference_sha256: &str,
    fixed_end_unix: i64,
    wallets: &[String],
    proof: Option<&CollectionProof>,
) -> Result<BTreeSet<String>, BootstrapError> {
    let mut completed = BTreeSet::new();
    visit_activity_receipts(
        connection,
        generation,
        reference_sha256,
        fixed_end_unix,
        wallets,
        proof,
        |receipt| {
            completed.insert(receipt.wallet_hex);
            Ok(())
        },
    )?;
    Ok(completed)
}

// Read-only verification also accepts authentic caches predating #649.
fn receipt_reason_column(connection: &Connection) -> Result<&'static str, BootstrapError> {
    Ok(
        if incremental::has_column(
            connection,
            "activity_wallet_coverage_staging_v2",
            "exclusion_reason",
        )? {
            "exclusion_reason"
        } else {
            "NULL"
        },
    )
}

// Stream one receipt at a time through the same identity/shape checks for both
// resume and full content validation. This owner never reads aggregate rows.
fn visit_activity_receipts(
    connection: &Connection,
    generation: u64,
    reference_sha256: &str,
    fixed_end_unix: i64,
    expected: &[String],
    proof: Option<&CollectionProof>,
    mut visit: impl FnMut(ActivityWalletReceiptProof) -> Result<(), BootstrapError>,
) -> Result<(), BootstrapError> {
    let generation_i64 = to_i64(generation, "activity generation")?;
    if let Some(proof) = proof {
        proof.verify_unchanged(connection)?;
    }
    let acquisition = if incremental::has_column(
        connection,
        "activity_wallet_coverage_staging_v2",
        "acquisition_json",
    )? {
        "acquisition_json"
    } else {
        "NULL"
    };
    let reason = receipt_reason_column(connection)?;
    let mut statement = connection.prepare(&format!(
        "SELECT wallet_hex, reference_sha256, fixed_end_unix, page_evidence_json,
                ordered_aggregate_digest, source_row_count, aggregate_count,
                schema_version, parser_version, {acquisition}, {reason}
         FROM activity_wallet_coverage_staging_v2 WHERE generation = ?1 ORDER BY wallet_hex"
    ))?;
    let mut rows = statement.query(params![generation_i64])?;
    while let Some(row) = rows.next()? {
        let receipt = incremental::decode_receipt(
            row,
            reference_sha256,
            fixed_end_unix,
            proof.map_or(1, |proof| proof.identity.version),
        )?;
        if expected.binary_search(&receipt.wallet_hex).is_err() {
            return invalid(format!(
                "activity receipt contains wallet outside frozen universe: {}",
                receipt.wallet_hex
            ));
        }
        if let Some(proof) = &proof {
            proof.validate_receipt(connection, &receipt)?;
        }
        visit(receipt)?;
    }
    Ok(())
}

fn validate_activity_staging(
    connection: &Connection,
    generation: u64,
    reference_sha256: &str,
    fixed_end_unix: i64,
    wallets: &[String],
    proof: Option<&CollectionProof>,
) -> Result<ValidatedActivityStaging, BootstrapError> {
    let generation_i64 = to_i64(generation, "activity generation")?;
    aggregate_scan::scoped(|scan| {
        validate_activity_staging_with(
            connection,
            generation,
            reference_sha256,
            fixed_end_unix,
            wallets,
            proof,
            None,
            |validation, receipt| {
                validation.visit(scan, connection, generation_i64, receipt, |_| {})
            },
        )
    })
}

#[allow(clippy::too_many_arguments)]
fn validate_activity_staging_with(
    connection: &Connection,
    generation: u64,
    reference_sha256: &str,
    fixed_end_unix: i64,
    wallets: &[String],
    proof: Option<&CollectionProof>,
    generation_rows: Option<u64>,
    mut visit: impl FnMut(
        &mut ActivityValidation,
        &ActivityWalletReceiptProof,
    ) -> Result<(), BootstrapError>,
) -> Result<ValidatedActivityStaging, BootstrapError> {
    let generation_i64 = to_i64(generation, "activity generation")?;
    let mut validation = ActivityValidation::new(generation, reference_sha256, fixed_end_unix)?;
    visit_activity_receipts(
        connection,
        generation,
        reference_sha256,
        fixed_end_unix,
        wallets,
        proof,
        |receipt| visit(&mut validation, &receipt),
    )?;
    // The table's primary key makes wallets unique, and the visitor rejects
    // every wallet outside the sorted identity. Equal counts prove completeness.
    if validation.wallet_count
        != u64::try_from(wallets.len()).map_err(|_| BootstrapError::Internal)?
    {
        return invalid("activity coverage is missing frozen wallets".to_owned());
    }
    if proof.is_none_or(|proof| !proof.identity.history_format_three()) {
        check_generation_rows(
            connection,
            generation_i64,
            generation_rows,
            validation.group_count,
        )?;
    }
    Ok(validation.finish())
}

/// Equal totals prove every row of the generation belongs to a receipt, which
/// is what lets `ActivityValidation::visit` skip receipts without aggregates.
fn check_generation_rows(
    connection: &Connection,
    generation: i64,
    generation_rows: Option<u64>,
    receipted: u64,
) -> Result<(), BootstrapError> {
    let actual = match generation_rows {
        Some(count) => count,
        None => {
            let count: i64 = connection.query_row(
                "SELECT COUNT(*) FROM activity_groups_v2 WHERE coverage_generation = ?1",
                params![generation],
                |row| row.get(0),
            )?;
            to_u64(count, "generation rows")?
        }
    };
    if actual != receipted {
        return invalid("activity generation contains unreceipted rows".to_owned());
    }
    Ok(())
}

type StoredActivityRow = (
    String,
    String,
    String,
    i64,
    String,
    String,
    String,
    i64,
    i64,
);

fn decode_activity_aggregate(
    row: StoredActivityRow,
    wallet_hex: &str,
) -> Result<ActivityAggregate, BootstrapError> {
    validate_g2_id(&row.0)?;
    let components: SourceActivityGroupComponents = serde_json::from_str(&row.2)?;
    if components.wallet.to_string() != wallet_hex {
        return invalid(format!("activity component wallet mismatch for {}", row.0));
    }
    let group_id =
        SourceActivityGroupId::derive(components).map_err(|error| BootstrapError::Invalid {
            message: format!("activity identity reconstruction failed: {error}"),
        })?;
    if group_id.key().0 != row.0 {
        return invalid(format!(
            "activity component identity mismatch for {}",
            row.0
        ));
    }
    let semantic_revision: ActivitySemanticRevision = serde_json::from_value(Value::String(row.1))?;
    let share_decimal =
        rust_decimal::Decimal::from_str(&row.4).map_err(|error| BootstrapError::Invalid {
            message: format!("invalid activity share amount for {}: {error}", row.0),
        })?;
    let source_usdc_decimal =
        rust_decimal::Decimal::from_str(&row.6).map_err(|error| BootstrapError::Invalid {
            message: format!("invalid activity collateral amount for {}: {error}", row.0),
        })?;
    let weighted =
        rust_decimal::Decimal::from_str(&row.5).map_err(|error| BootstrapError::Invalid {
            message: format!("invalid activity weighted amount for {}: {error}", row.0),
        })?;
    let source_time =
        OffsetDateTime::from_unix_timestamp(row.7).map_err(|error| BootstrapError::Invalid {
            message: format!("invalid activity timestamp for {}: {error}", row.0),
        })?;
    Ok(ActivityAggregate {
        group_id,
        row_count: to_u64(row.3, "activity aggregate row count")?,
        share_sum: ShareAmount::from_decimal_exact(share_decimal).map_err(|error| {
            BootstrapError::Invalid {
                message: format!("invalid exact activity shares for {}: {error}", row.0),
            }
        })?,
        price_weighted_share_sum: PriceWeightedShareAmount(weighted),
        source_usdc_sum: CollateralAmount::from_decimal_exact(source_usdc_decimal).map_err(
            |error| BootstrapError::Invalid {
                message: format!("invalid exact activity collateral for {}: {error}", row.0),
            },
        )?,
        source_time: SourceTimestamp(source_time),
        is_combo: match row.8 {
            0 => false,
            1 => true,
            value => return invalid(format!("invalid activity combo flag {value}")),
        },
        semantic_revision,
    })
}

fn aggregate_digest(aggregates: &[ActivityAggregate]) -> Result<String, BootstrapError> {
    let mut digest = JsonArrayDigest::new();
    for aggregate in aggregates {
        digest.push(aggregate)?;
    }
    Ok(digest.finish())
}

fn completed_activity_manifest(
    connection: &Connection,
    generation: u64,
    reference_sha256: &str,
    fixed_end_unix: i64,
    wallets: &[String],
    proof: Option<&CollectionProof>,
) -> Result<Option<ActivityCoverageManifestV2>, BootstrapError> {
    let Some(manifest) = stored_activity_manifest(connection, generation)? else {
        return Ok(None);
    };
    let generation_i64 = to_i64(generation, "activity generation")?;
    aggregate_scan::scoped(|scan| {
        verify_activity_manifest_with(
            connection,
            &manifest,
            reference_sha256,
            fixed_end_unix,
            wallets,
            None,
            proof,
            |validation, receipt| {
                validation.visit(scan, connection, generation_i64, receipt, |_| {})
            },
        )
    })?;
    Ok(Some(manifest))
}

fn stored_activity_manifest(
    connection: &Connection,
    generation: u64,
) -> Result<Option<ActivityCoverageManifestV2>, BootstrapError> {
    let stored = connection
        .query_row(
            "SELECT reference_sha256, wallet_count, receipt_set_digest, aggregate_digest,
                    source_row_count, source_bounds_json, cursors_json, page_hashes_json,
                    group_count, schema_version, parser_version, completed_at_unix
             FROM activity_coverage_manifests_v2 WHERE generation = ?1",
            params![to_i64(generation, "activity generation")?],
            |row| {
                Ok((
                    row.get::<_, String>(0)?,
                    row.get::<_, i64>(1)?,
                    row.get::<_, String>(2)?,
                    row.get::<_, String>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, String>(5)?,
                    row.get::<_, String>(6)?,
                    row.get::<_, String>(7)?,
                    row.get::<_, i64>(8)?,
                    row.get::<_, i64>(9)?,
                    row.get::<_, i64>(10)?,
                    row.get::<_, i64>(11)?,
                ))
            },
        )
        .optional()?;
    let Some(stored) = stored else {
        return Ok(None);
    };
    let manifest = ActivityCoverageManifestV2 {
        generation,
        reference_sha256: stored.0,
        wallet_count: to_u64(stored.1, "activity wallet count")?,
        receipt_set_digest: stored.2,
        aggregate_digest: stored.3,
        source_row_count: to_u64(stored.4, "activity source-row count")?,
        source_bounds: serde_json::from_str(&stored.5)?,
        cursors: serde_json::from_str(&stored.6)?,
        page_hashes: serde_json::from_str(&stored.7)?,
        group_count: to_u64(stored.8, "activity group count")?,
        schema_version: u32::try_from(stored.9).map_err(|_| BootstrapError::Invalid {
            message: "invalid activity schema version".to_owned(),
        })?,
        parser_version: u32::try_from(stored.10).map_err(|_| BootstrapError::Invalid {
            message: "invalid activity parser version".to_owned(),
        })?,
        completed_at_unix: stored.11,
    };
    Ok(Some(manifest))
}

#[allow(clippy::too_many_arguments)]
fn verify_activity_manifest_with(
    connection: &Connection,
    manifest: &ActivityCoverageManifestV2,
    reference_sha256: &str,
    fixed_end_unix: i64,
    wallets: &[String],
    generation_rows: Option<u64>,
    proof: Option<&CollectionProof>,
    mut visit: impl FnMut(
        &mut ActivityValidation,
        &ActivityWalletReceiptProof,
    ) -> Result<(), BootstrapError>,
) -> Result<(), BootstrapError> {
    validate_hex_sha256(&manifest.receipt_set_digest, "receipt set digest")?;
    validate_hex_sha256(&manifest.aggregate_digest, "activity aggregate digest")?;
    let wallet_count = u64::try_from(wallets.len()).map_err(|_| BootstrapError::Internal)?;
    let expected_bounds = serde_json::json!({
        "start_exclusive": null,
        "end_inclusive": fixed_end_unix,
        "wallet_count": wallet_count,
    });
    if manifest.reference_sha256 != reference_sha256
        || manifest.wallet_count != wallet_count
        || manifest.schema_version != ACTIVITY_SCHEMA_VERSION
        || manifest.parser_version != ACTIVITY_PARSER_VERSION
        || canonical_json(&manifest.source_bounds)? != canonical_json(&expected_bounds)?
    {
        return invalid("activity coverage manifest identity mismatch".to_owned());
    }
    let identity = generation_identity(connection, manifest.generation)?;
    if let Some(identity) = identity.as_ref() {
        if (identity.version >= 2) != (manifest.cursors == incremental::receipt_marker_v2()) {
            return invalid("activity identity and receipt marker versions disagree".to_owned());
        }
        if incremental::has_column(
            connection,
            "activity_coverage_manifests_v2",
            "collection_identity_json",
        )? {
            incremental::verify_archived_identity(
                connection,
                manifest.generation,
                identity,
                identity.version >= 2,
            )?;
        } else if identity.version >= 2 {
            return invalid(
                "completed version-two collection omitted archived identity".to_owned(),
            );
        }
    } else if manifest.cursors == incremental::receipt_marker_v2() {
        return invalid("version-two receipt marker requires version-two identity".to_owned());
    }
    let validated = if uses_retained_receipts(&manifest.cursors)? {
        if !manifest.page_hashes.is_empty() {
            return invalid("retained activity manifest has embedded page hashes".to_owned());
        }
        let loaded;
        let proof = if let Some(proof) = proof {
            Some(proof)
        } else {
            loaded = CollectionProof::load(
                connection,
                manifest.generation,
                HistoryProofCaller::ManifestVerification,
                None,
            )?;
            loaded.as_ref()
        };
        validate_activity_staging_with(
            connection,
            manifest.generation,
            reference_sha256,
            fixed_end_unix,
            wallets,
            proof,
            generation_rows,
            &mut visit,
        )?
    } else {
        let staged_count: i64 = connection.query_row(
            "SELECT COUNT(*) FROM activity_wallet_coverage_staging_v2 WHERE generation = ?1",
            params![to_i64(manifest.generation, "activity generation")?],
            |row| row.get(0),
        )?;
        if staged_count != 0 {
            return invalid("legacy activity manifest retained staging receipts".to_owned());
        }
        let receipts: Vec<ActivityWalletReceiptProof> =
            serde_json::from_value(manifest.cursors.clone())?;
        if receipts.iter().map(|r| &r.wallet_hex).ne(wallets.iter()) {
            return invalid("activity coverage manifest identity mismatch".to_owned());
        }
        let mut expected_page_hashes = receipts
            .iter()
            .flat_map(|receipt| {
                receipt
                    .pages
                    .iter()
                    .map(move |page| format!("{}:{}", receipt.wallet_hex, page.raw_page_hash))
            })
            .collect::<Vec<_>>();
        expected_page_hashes.sort();
        if manifest.page_hashes != expected_page_hashes {
            return invalid("activity coverage manifest identity mismatch".to_owned());
        }
        let mut validation =
            ActivityValidation::new(manifest.generation, reference_sha256, fixed_end_unix)?;
        for receipt in receipts {
            if receipt.acquisition.is_some()
                || receipt.schema_version != ACTIVITY_SCHEMA_VERSION
                || receipt.parser_version != ACTIVITY_PARSER_VERSION
                || receipt.pages.iter().any(|page| {
                    page.schema_version != ACTIVITY_SCHEMA_VERSION
                        || page.parser_version != ACTIVITY_PARSER_VERSION
                })
            {
                return invalid("activity manifest receipt version mismatch".to_owned());
            }
            visit(&mut validation, &receipt)?;
        }
        check_generation_rows(
            connection,
            to_i64(manifest.generation, "activity generation")?,
            generation_rows,
            validation.group_count,
        )?;
        validation.finish()
    };
    if manifest.receipt_set_digest != validated.receipt_set_digest {
        return invalid("activity coverage manifest identity mismatch".to_owned());
    }
    if manifest.group_count != validated.group_count
        || manifest.source_row_count != validated.source_row_count
        || manifest.aggregate_digest != validated.aggregate_digest
    {
        return invalid("activity coverage manifest aggregate digest mismatch".to_owned());
    }
    Ok(())
}

/// Re-run the exact active/freshness filter against the sealed v1 generation.
pub fn verify_frozen_payload_v1(
    cache_path: &Path,
    reference_path: &Path,
    verified_at_unix: i64,
) -> Result<FrozenPayloadVerification, BootstrapError> {
    let reference_bytes = std::fs::read(reference_path)?;
    let reference: FrozenPayloadReference = serde_json::from_slice(&reference_bytes)?;
    if reference.version != FROZEN_PAYLOAD_REFERENCE_VERSION {
        return invalid(format!(
            "frozen payload reference version {} is unsupported",
            reference.version
        ));
    }
    let reference_sha256 = sha256_bytes(&reference_bytes);
    let connection = open_existing_rw(cache_path)?;
    require_schema(&connection, CACHE_SCHEMA_VERSION_V2)?;
    if fresh_collection_record(&connection)?.is_some_and(|identity| identity.history_format_three())
    {
        return invalid("legacy frozen verification refuses history format three".to_owned());
    }
    let cutoff = reference
        .process_now_unix
        .checked_sub(hours_to_seconds(reference.active_window_hours)?)
        .ok_or_else(|| BootstrapError::Invalid {
            message: "active-filter cutoff overflow".to_owned(),
        })?;
    let staleness = hours_to_seconds(reference.max_cache_staleness_hours)?;

    let mut active = Vec::new();
    for wallet in &reference.ranked_wallets {
        validate_wallet_hex(wallet)?;
        let last: Option<i64> = connection.query_row(
            "SELECT MAX(timestamp_unix) FROM trades_v1_sealed WHERE wallet_hex = ?1",
            params![wallet],
            |row| row.get(0),
        )?;
        if last.is_some_and(|timestamp| timestamp >= cutoff) {
            active.push(wallet.clone());
        }
    }
    let mut expected = reference.active_wallets.clone();
    for wallet in &expected {
        validate_wallet_hex(wallet)?;
    }
    active.sort();
    active.dedup();
    expected.sort();
    expected.dedup();
    if active != expected {
        return invalid(format!(
            "sealed v1 active-filter mismatch: expected {expected:?}, got {active:?}"
        ));
    }

    let actual_freshness = frozen_freshness(&connection)?;
    if actual_freshness != reference.freshness {
        return invalid(format!(
            "sealed v1 freshness mismatch: expected {:?}, got {actual_freshness:?}",
            reference.freshness
        ));
    }
    for (label, timestamp) in [
        ("trade", actual_freshness.newest_trade_unix),
        ("resolution", actual_freshness.newest_resolution_fetch_unix),
        ("CLOB cursor", actual_freshness.clob_cursor_updated_at),
    ] {
        if reference.process_now_unix.saturating_sub(timestamp) > staleness {
            return invalid(format!(
                "sealed v1 {label} freshness exceeds the supplied bound"
            ));
        }
    }
    if !actual_freshness.clob_cursor.is_empty() {
        return invalid("sealed v1 CLOB cursor is not terminal".to_owned());
    }

    let legacy_trade_count = count_rows(&connection, "trades_v1_sealed")?;
    let cross_generation_matches: i64 = connection.query_row(
        "SELECT COUNT(*) FROM activity_groups_v2 v2
         JOIN trades_v1_sealed v1 ON v1.source_trade_id = v2.source_trade_id",
        [],
        |row| row.get(0),
    )?;
    if cross_generation_matches != 0 {
        return invalid("a sealed v1 trade identity entered activity_groups_v2".to_owned());
    }
    let active_json = canonical_json(&active)?;
    let freshness_json = canonical_json(&actual_freshness)?;
    connection.execute(
        "INSERT INTO cache_frozen_payload_verifications
             (reference_sha256, active_wallets_json, freshness_json, legacy_trade_count,
              cross_generation_matches, verified_at_unix)
         VALUES (?1, ?2, ?3, ?4, 0, ?5)
         ON CONFLICT(reference_sha256) DO UPDATE SET
             active_wallets_json = excluded.active_wallets_json,
             freshness_json = excluded.freshness_json,
             legacy_trade_count = excluded.legacy_trade_count,
             cross_generation_matches = 0",
        params![
            reference_sha256,
            active_json,
            freshness_json,
            legacy_trade_count,
            verified_at_unix,
        ],
    )?;
    connection.execute(
        "UPDATE cache_v2_migration_state
         SET phase = CASE WHEN phase = 'schema_sealed' THEN 'frozen_payload_verified' ELSE phase END,
             updated_at_unix = ?1 WHERE singleton = 1",
        params![verified_at_unix],
    )?;
    checkpoint_truncate(&connection)?;
    connection.close().map_err(|(_, error)| error)?;
    sync_file_and_parent(cache_path)?;
    Ok(FrozenPayloadVerification {
        reference_sha256,
        active_wallets: active,
        freshness: actual_freshness,
        legacy_trade_count: to_u64(legacy_trade_count, "legacy trade count")?,
        cross_generation_matches: to_u64(cross_generation_matches, "cross-generation match count")?,
    })
}

fn activity_identity(connection: &Connection) -> Result<ActivityIdentity, BootstrapError> {
    if let Some(record) = fresh_collection_record(connection)? {
        return Ok(ActivityIdentity {
            generation: record.generation,
            reference_sha256: record.digest,
            fixed_end_unix: record.fixed_end_unix,
            wallets: record.wallets,
        });
    }
    let rows = connection
        .prepare(
            "SELECT activity_generation, reference_sha256, fixed_end_unix, active_wallets_json
             FROM cache_frozen_payload_verifications
             WHERE activity_generation IS NOT NULL AND fixed_end_unix IS NOT NULL
             ORDER BY activity_generation DESC, reference_sha256",
        )?
        .query_map([], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, String>(1)?,
                row.get::<_, i64>(2)?,
                row.get::<_, String>(3)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    let Some(selected) = rows.first() else {
        return invalid("frozen activity identity is missing".to_owned());
    };
    if rows.iter().skip(1).any(|row| row.0 == selected.0) {
        return invalid("activity generation is bound to multiple frozen references".to_owned());
    }
    let mut wallets: Vec<String> = serde_json::from_str(&selected.3)?;
    wallets.sort();
    wallets.dedup();
    Ok(ActivityIdentity {
        generation: to_u64(selected.0, "activity generation")?,
        reference_sha256: selected.1.clone(),
        fixed_end_unix: selected.2,
        wallets,
    })
}

// Every payout market's token ids in payout-vector order, the venue page that
// lists them, and eligibility for admission. Identity rebinding uses all markets.
type PayoutTokens = BTreeMap<String, (Vec<String>, String, bool)>;

// Aggregates retain the loader's (source_time_unix, source_trade_id) order.
// Borrow contiguous seconds so classification uses the validated vector itself.
#[cfg(feature = "scenario")]
fn classify_loaded_wallet(
    wallet_hex: &str,
    aggregates: &[ActivityAggregate],
    payout_markets: &PayoutTokens,
    quality: ReconstructionQuality,
) -> Result<Vec<String>, BootstrapError> {
    let wallet = WalletAddress::from_hex(wallet_hex).map_err(|error| BootstrapError::Invalid {
        message: format!("frozen universe contains invalid wallet {wallet_hex}: {error}"),
    })?;
    // Classification and application read and write only the keys a second
    // touches, so each second runs against those balances alone; cloning the
    // wallet's whole map every second is quadratic in its history.
    let mut positions = HashMap::new();
    let mut history = HashSet::<String>::new();
    let mut admitted_ids = Vec::new();
    for aggregates in aggregates.chunk_by(|a, b| a.source_time == b.source_time) {
        let Ok(mutations) = aggregates
            .iter()
            .map(|aggregate| verified_mutation(aggregate, payout_markets))
            .collect::<Result<Vec<_>, _>>()
        else {
            break;
        };
        // Known-condition anchor effects are ledger no-ops, just as in live
        // bucket routing. Only an unknown condition makes live re-anchor.
        if aggregates
            .iter()
            .zip(&mutations)
            .any(|(aggregate, mutation)| {
                matches!(mutation.effect.effective(), LedgerEffect::RequiresAnchor)
                    && aggregate.group_id.components().condition_id.is_none()
            })
        {
            break;
        }
        let keys = mutations
            .iter()
            .flat_map(LedgerMutation::touched_keys)
            .collect::<HashSet<_>>();
        let mut ledger = PositionLedger::new();
        ledger.replace_wallet_snapshot(
            wallet,
            keys.iter()
                .filter_map(|key| positions.get(key).map(|state| (key.clone(), *state)))
                .collect(),
        );
        let decisions = match classify_complete_historical_second(
            &ledger,
            wallet,
            &mutations,
            quality,
            &|market: &MarketId| history.contains(&market.to_string()),
        ) {
            Ok(SecondVerdict::OrderIndependent { decisions, .. }) => decisions,
            Ok(SecondVerdict::OrderDependent { .. }) | Err(_) => break,
        };
        for decision in &decisions {
            // Live refuses an entry whose action depends on the order of its
            // second's mutations (bucket_commit.rs).
            if decision.entry != EntryClassification::Admitted
                || decision.action_order_dependent
                || decision.amount == ShareAmount::ZERO
                || !payout_markets
                    .get(&decision.market_id.to_string())
                    .is_some_and(|(_, _, eligible)| *eligible)
            {
                continue;
            }
            let complete_identifiers = aggregates.iter().any(|aggregate| {
                aggregate.group_id.key() == &decision.source_trade_id
                    && aggregate.group_id.components().condition_id.is_some()
                    && aggregate.group_id.components().asset.is_some()
                    && aggregate.group_id.components().outcome.is_some()
                    && aggregate.group_id.components().side.is_some()
            });
            if complete_identifiers {
                validate_g2_id(&decision.source_trade_id.0)?;
                admitted_ids.push(decision.source_trade_id.0.clone());
            }
        }
        if ledger.apply_all_or_none(&mutations).is_err() {
            break;
        }
        if let Some(snapshot) = ledger.position(&wallet) {
            positions.extend(
                snapshot
                    .positions
                    .iter()
                    .map(|(key, state)| (key.clone(), *state)),
            );
        }
        // Every live anchor, about hourly for a followed wallet, records each bought
        // market (bucket_commit.rs covered_history_effects); sells, splits, merges
        // and redemptions consume none (docs/_GLOSSARY.md).
        history.extend(
            decisions
                .iter()
                .filter(|decision| decision.side == Side::Buy)
                .map(|decision| decision.market_id.to_string()),
        );
    }
    Ok(admitted_ids)
}

// As live does with token metadata, rebind a trade or redemption to its asset's
// position in its market's payout tokens; an asset missing there is raw-only. A
// redemption needing an anchor carries no outcome and is never rebound.
fn verified_mutation(
    aggregate: &ActivityAggregate,
    payout_markets: &PayoutTokens,
) -> Result<LedgerMutation, LedgerError> {
    let mutation = LedgerMutation::from_activity(aggregate)?;
    let components = aggregate.group_id.components();
    let (Some(asset), Some(condition)) = (&components.asset, &components.condition_id) else {
        return Ok(mutation);
    };
    let Some((tokens, page, _)) = payout_markets.get(&condition.0) else {
        return Ok(mutation);
    };
    if !matches!(
        mutation.effect.effective(),
        LedgerEffect::Trade { .. } | LedgerEffect::Redeem { .. }
    ) {
        return Ok(mutation);
    }
    let outcome = tokens
        .iter()
        .position(|token| *token == asset.0)
        .and_then(|index| u16::try_from(index).ok());
    Ok(match outcome {
        Some(outcome) => mutation.with_verified_identity(
            MarketOutcomeId::new(
                MarketId(VenueMarketId(condition.0.clone())),
                OutcomeId(outcome),
            ),
            page.clone(),
        ),
        None => LedgerMutation {
            effect: LedgerEffect::RawOnly,
            ..mutation
        },
    })
}

// Keep the projection as the outer loop even with stale SQLite statistics.
// Reordering these joins could traverse all activity covered by payout evidence.
macro_rules! ranker_projection_digest_select {
    () => {
        "SELECT ranker.source_trade_id, ranker.activity_generation,
                ranker.classifier_version, groups_v2.wallet_hex,
                groups_v2.condition_id, groups_v2.asset, groups_v2.outcome_id,
                groups_v2.side, groups_v2.share_amount_str,
                groups_v2.price_weighted_share_amount_str,
                groups_v2.source_usdc_amount_str, groups_v2.source_time_unix,
                payout.payout_vector_json, payout.end_date_unix
         FROM ranker_entries_v2 ranker
         CROSS JOIN activity_groups_v2 groups_v2
           ON groups_v2.source_trade_id = ranker.source_trade_id
          AND groups_v2.coverage_generation = ranker.activity_generation
         CROSS JOIN clob_payout_evidence_v2 payout
           ON payout.market_id = groups_v2.condition_id
         WHERE ranker.activity_generation = ?1"
    };
}
const RANKER_PROJECTION_DIGEST_SQL: &str = concat!(
    ranker_projection_digest_select!(),
    "
         ORDER BY ranker.source_trade_id"
);
/// The same rows, joins and order, restricted to the key range `[?2, ?3)`, to
/// keys below `?2`, or to keys from `?2` on. The two open ends keep every key a
/// full read would see, including any that bypassed the table's check.
const RANKER_PROJECTION_RANGE_SQL: &str = concat!(
    ranker_projection_digest_select!(),
    "
           AND ranker.source_trade_id >= ?2 AND ranker.source_trade_id < ?3
         ORDER BY ranker.source_trade_id"
);
const RANKER_PROJECTION_BELOW_SQL: &str = concat!(
    ranker_projection_digest_select!(),
    "
           AND ranker.source_trade_id < ?2
         ORDER BY ranker.source_trade_id"
);
const RANKER_PROJECTION_FROM_SQL: &str = concat!(
    ranker_projection_digest_select!(),
    "
           AND ranker.source_trade_id >= ?2
         ORDER BY ranker.source_trade_id"
);

fn ranker_projection_digest(
    connection: &Connection,
    activity_generation: u64,
) -> Result<String, BootstrapError> {
    projection_digest::compute(connection, activity_generation)
}

fn verify_reusable_ranker_projection(
    connection: &Connection,
    cache_path: &Path,
    payout_generation: i64,
    projection_count: Option<i64>,
    projection_digest: Option<String>,
) -> Result<(u64, u64, String), BootstrapError> {
    let (Some(projection_count), Some(projection_digest)) = (projection_count, projection_digest)
    else {
        return invalid(
            "finalized cache omitted its recorded projection count or digest".to_owned(),
        );
    };
    let stored: Option<String> = connection.query_row(
        "SELECT ranker_projection_inputs_json FROM cache_v2_migration_state WHERE singleton = 1",
        [],
        |row| row.get(0),
    )?;
    let stored = stored.ok_or_else(|| BootstrapError::Invalid {
        message: "finalized ranker projection input binding is missing".to_owned(),
    })?;
    let recorded: RankerProjectionInputs =
        serde_json::from_str(&stored).map_err(|error| BootstrapError::Invalid {
            message: format!("finalized ranker projection input binding is invalid: {error}"),
        })?;
    let identity = activity_identity(connection)?;
    let manifest = stored_activity_manifest(connection, identity.generation)?.ok_or_else(|| {
        BootstrapError::Invalid {
            message: "finalized cache omitted its activity manifest".to_owned(),
        }
    })?;
    let current =
        RankerProjectionInputs::read(connection, &manifest, &identity, payout_generation)?;
    // The durable binding proves activity identity/manifest, payout coverage
    // and eligibility inputs unchanged; recheck only projected rows and their
    // joined content. Missing proof, changed inputs or count/digest mismatch
    // refuses reuse. The caller rebuilds instead when a recorded classifier
    // version differs from current.
    if current != recorded {
        return invalid("finalized ranker projection input binding changed (activity identity/manifest or payout coverage/evidence)".to_owned());
    }
    let actual_count = count_rows(connection, "ranker_entries_v2")?;
    if actual_count != projection_count {
        return invalid(format!(
            "finalized ranker projection count mismatch: recorded={projection_count}, actual={actual_count}"
        ));
    }
    // The caller holds the write lock and has written nothing, so the committed
    // projection other connections read is exactly this transaction's.
    let actual_digest = projection_digest::compute_committed(cache_path, manifest.generation)?;
    if actual_digest != projection_digest {
        return invalid("finalized ranker projection digest mismatch".to_owned());
    }
    Ok((
        manifest.generation,
        to_u64(actual_count, "ranker projection count")?,
        actual_digest,
    ))
}

#[cfg(feature = "scenario")]
pub use projection_v3::{
    finalize_cache_v2_with_projection_chunk_for_test,
    finalize_cache_v2_with_projection_shape_for_test,
};

/// Finalize a complete v2 side cache and optionally emit a hash-bound stage record.
/// Format three verifies available histories once and commits their projection spool.
/// Format two reuses only finalized historical classifiers; classifier six requires
/// an admitted format-three successor.
pub fn finalize_cache_v2(
    cache_path: &Path,
    stage_record_path: Option<&Path>,
    finalized_at_unix: i64,
) -> Result<Option<CacheFinalStageRecord>, BootstrapError> {
    finalize_cache_v2_with_export_manifest(
        cache_path,
        stage_record_path,
        None,
        None,
        finalized_at_unix,
    )
}

/// Bind a format-three re-finalization to its validated exported projection.
pub fn finalize_cache_v2_with_export_manifest(
    cache_path: &Path,
    stage_record_path: Option<&Path>,
    export_manifest: Option<&Path>,
    ready_file: Option<&Path>,
    finalized_at_unix: i64,
) -> Result<Option<CacheFinalStageRecord>, BootstrapError> {
    finalize_cache_v2_with_ready_hook(
        cache_path,
        stage_record_path,
        export_manifest,
        ready_file,
        finalized_at_unix,
        None,
    )
}

/// Observe the durable, closed-cache boundary before the final whole-file hash.
#[cfg(feature = "scenario")]
pub fn finalize_cache_v2_with_ready_hook_for_test(
    cache_path: &Path,
    stage_record_path: &Path,
    export_manifest: Option<&Path>,
    ready_file: &Path,
    finalized_at_unix: i64,
    hook: &mut dyn FnMut(),
) -> Result<Option<CacheFinalStageRecord>, BootstrapError> {
    finalize_cache_v2_with_ready_hook(
        cache_path,
        Some(stage_record_path),
        export_manifest,
        Some(ready_file),
        finalized_at_unix,
        Some(hook),
    )
}

fn finalize_cache_v2_with_ready_hook(
    cache_path: &Path,
    stage_record_path: Option<&Path>,
    export_manifest: Option<&Path>,
    ready_file: Option<&Path>,
    finalized_at_unix: i64,
    ready_hook: Option<&mut dyn FnMut()>,
) -> Result<Option<CacheFinalStageRecord>, BootstrapError> {
    if let Some(ready) = ready_file {
        let stage = stage_record_path.ok_or_else(|| BootstrapError::Invalid {
            message: "--ready-file requires --stage-record".to_owned(),
        })?;
        require_ready_file_roles(cache_path, ready, stage, export_manifest)?;
    }
    let (mut connection, sealed_generation, payout_generation) =
        projection_v3::open_finalize(cache_path)?;
    if fresh_collection_record(&connection)?.is_some_and(|identity| identity.history_format_three())
    {
        return projection_v3::finalize(
            connection,
            cache_path,
            stage_record_path,
            export_manifest,
            ready_file,
            finalized_at_unix,
            sealed_generation,
            payout_generation,
            ready_hook,
        );
    }
    // The write lock is held from the start: re-finalization verifies the
    // committed projection from other connections, which must see this state.
    let transaction =
        connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let _authorization = authorize_history_writes(&transaction)?;
    verify_history_certificates(&transaction)?;
    let state: FinalizedProjectionState = transaction
        .query_row(
            "SELECT phase, ranker_projection_count, ranker_projection_digest,
                ranker_classifier_version
         FROM cache_v2_migration_state WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?
        .ok_or_else(|| BootstrapError::Invalid {
            message: "cache omitted its migration state".to_owned(),
        })?;
    // Change 2: format two may only reuse an already-finalized historical
    // classifier. The current classifier requires an identity-four successor.
    if state.0 == "finalized" && state.3.is_none() {
        return invalid("finalized ranker projection classifier version is missing".to_owned());
    }
    let Some(classifier_version @ 1..=3) = state.3 else {
        return invalid("format-two head must admit its identity-four successor before classifier-6 finalization".to_owned());
    };
    if state.0 != "finalized" {
        return invalid("format-two head must admit its identity-four successor before classifier-6 finalization".to_owned());
    }
    let (activity_generation, ranker_projection_count, ranker_projection_digest) =
        verify_reusable_ranker_projection(
            &transaction,
            cache_path,
            payout_generation,
            state.1,
            state.2,
        )?;
    drop(_authorization);
    transaction.commit()?;
    checkpoint_truncate(&connection)?;
    connection.close().map_err(|(_, error)| error)?;
    reject_nonempty_sidecars(cache_path)?;
    sync_file_and_parent(cache_path)?;
    let Some(stage_record_path) = stage_record_path else {
        return Ok(None);
    };
    let canonical_cache_path = std::fs::canonicalize(cache_path)?;
    write_ready_file(
        ready_file,
        &canonical_cache_path,
        stage_record_path,
        ready_hook,
    )?;
    let record = CacheFinalStageRecord {
        version: FINAL_STAGE_RECORD_VERSION,
        cache_path: canonical_cache_path,
        cache_sha256: sha256_file(cache_path)?,
        schema_version: CACHE_SCHEMA_VERSION_V2,
        sealed_generation: to_u64(sealed_generation, "sealed generation")?,
        activity_coverage_generation: activity_generation,
        payout_coverage_generation: to_u64(payout_generation, "payout generation")?,
        ranker_projection_count,
        ranker_projection_digest,
        ranker_classifier_version: u32::try_from(classifier_version)
            .map_err(|_| BootstrapError::Internal)?,
        export_manifest_sha256: None,
        export_projection: None,
        classification_report: None,
    };
    atomic_write_json(stage_record_path, &record)?;
    Ok(Some(record))
}

/// Takes the write lock again after this connection's commit, refusing if any
/// other connection committed since `baseline`, which this connection read
/// while it still held the lock (its own commits never change the value).
#[cfg(test)]
fn relock_unchanged(
    connection: &mut Connection,
    baseline: i64,
) -> Result<rusqlite::Transaction<'_>, BootstrapError> {
    let transaction =
        connection.transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
    let current: i64 = transaction.pragma_query_value(None, "data_version", |row| row.get(0))?;
    if current != baseline {
        return invalid(
            "another connection wrote the cache between rebuilding and certifying its projection"
                .to_owned(),
        );
    }
    Ok(transaction)
}

/// Stage a single verified copy of the checkpointed fixed main. Existing
/// prior-backed cycles retain their legacy resume behavior. New cycles record
/// their immutable source binding before adopting the verified pending copy.
pub fn stage_cache_cycle_v2(
    fixed_path: &Path,
    prior_path: &Path,
    side_path: &Path,
    build_manifest_path: Option<&Path>,
    installed_request: Option<&Path>,
) -> Result<CacheStageReport, BootstrapError> {
    require_regular_file(fixed_path, "current fixed cache")?;
    require_same_device(fixed_path, prior_path, side_path)?;
    // The copies delete and rename their `.pending` names, so those must be
    // independent of every role as well.
    let prior_pending = pending_path_for(prior_path);
    let side_pending = pending_path_for(side_path);
    // SQLite creates, truncates or deletes the fixed cache's and the
    // candidate's write-ahead, shared-memory and rollback-journal sidecars
    // when staging opens them, so those names are roles as well.
    let sidecars: Vec<(&str, PathBuf)> = [
        ("current fixed cache sidecar", fixed_path),
        ("private candidate sidecar", side_path),
    ]
    .into_iter()
    .flat_map(|(label, path)| {
        ["-wal", "-shm", "-journal"].map(move |suffix| (label, sidecar_path(path, suffix)))
    })
    .collect();
    let mut roles = vec![
        ("current fixed cache", fixed_path),
        ("immutable prior cache", prior_path),
        ("private candidate cache", side_path),
        ("immutable prior staging file", prior_pending.as_path()),
        ("private candidate staging file", side_pending.as_path()),
    ];
    roles.extend(
        sidecars
            .iter()
            .map(|(label, path)| (*label, path.as_path())),
    );
    // Taking the cache lock creates and rewrites the lock file, so the roles
    // are validated before the lock is taken.
    let lock_target = lock_target_path(fixed_path)?;
    roles.push(("cache mutation lock", lock_target.as_path()));
    // The commands that follow staging take the candidate's own lock.
    let side_lock_target = lock_target_path(side_path)?;
    roles.push(("private candidate lock", side_lock_target.as_path()));
    // The manifest is checked and written under one spelling: its resolved
    // identity, whose parent directory exists. The writer's temporary file
    // beside it is a role too.
    let build_manifest_path = build_manifest_path
        .map(canonical_intended_path)
        .transpose()?;
    let build_manifest_temp = build_manifest_path.as_deref().map(atomic_write_temp_path);
    if let Some(path) = build_manifest_path.as_deref() {
        roles.push(("cache build manifest", path));
    }
    if let Some(path) = build_manifest_temp.as_deref() {
        roles.push(("cache build manifest staging file", path));
    }
    let evidence_path = cache_stage_evidence_path(side_path);
    let evidence_temp = atomic_write_temp_path(&evidence_path);
    let displaced = displaced_path_for(side_path)?;
    roles.extend([
        ("cycle stage evidence", evidence_path.as_path()),
        (
            "cycle stage evidence temporary file",
            evidence_temp.as_path(),
        ),
        ("displaced cache", displaced.as_path()),
    ]);
    require_distinct_files(&roles)?;
    let _lock = crate::lock::CacheMutationLock::acquire(fixed_path)?;
    if evidence_path.exists() || !prior_path.exists() {
        return stage_two_file_cycle(
            fixed_path,
            prior_path,
            side_path,
            build_manifest_path.as_deref(),
            installed_request,
        );
    }
    drop(open_existing_ro(fixed_path)?);
    if side_path.exists() {
        require_regular_file(side_path, "private candidate cache")?;
        if !prior_path.exists() {
            return invalid(format!(
                "private candidate {} exists without its immutable prior {}",
                side_path.display(),
                prior_path.display()
            ));
        }
        require_regular_file(prior_path, "immutable prior cache")?;
        let report = stage_report(
            fixed_path,
            prior_path,
            side_path,
            Some(sha256_file(prior_path)?),
            true,
        )?;
        // An unsealed initial candidate whose manifest went missing gets it
        // back from the immutable prior; a sealed candidate keeps its recorded
        // input hash in `sealed_generation_manifests` and needs no file.
        if let Some(path) = build_manifest_path.as_deref()
            && report.side_schema != CACHE_SCHEMA_VERSION_V2
            && !path.exists()
        {
            write_build_manifest(prior_path, &sha256_file(prior_path)?, path)?;
        }
        return Ok(report);
    }
    require_regular_file(prior_path, "immutable prior cache")?;
    let prior_sha256 = sha256_file(prior_path)?;
    // An initial schema-one candidate is sealed by `cache-migrate-v2` against
    // this authentic hash-bound build manifest; the candidate is a byte copy
    // of the verified prior, so the prior hash is the backup hash. Written
    // before the candidate is adopted so an interrupted cycle resumes with it.
    if let Some(path) = build_manifest_path.as_deref()
        && verified_user_version(prior_path)? != CACHE_SCHEMA_VERSION_V2
        && !path.exists()
    {
        write_build_manifest(prior_path, &prior_sha256, path)?;
    }
    copy_file_atomic_verified(prior_path, side_path, Some(&prior_sha256))?;
    stage_report(fixed_path, prior_path, side_path, Some(prior_sha256), false)
}

/// Whether an accepted publication request installed exactly these bytes at
/// `fixed`. Its activation ran the whole-cache check on them before moving the
/// candidate into place, so staging need not repeat it (#643). The request must be
/// its cycle's own (its candidate is `wallet_cache.<cycle>.side.db`), the wrapper
/// writes `accepted_cycle_manifest.json` beside it only after verified publication,
/// which follows a successful activation, and the candidate must have been moved.
fn installed_by(
    request: Option<&Path>,
    fixed: &Path,
    sha256: &str,
) -> Result<bool, BootstrapError> {
    #[derive(Deserialize)]
    struct Request {
        cache_activation: Option<Activation>,
    }
    #[derive(Deserialize)]
    struct Activation {
        fixed_path: PathBuf,
        side_path: PathBuf,
        expected_sha256: String,
    }
    let Some(path) = request else {
        return Ok(false);
    };
    let Request {
        cache_activation: Some(activation),
    } = serde_json::from_slice(&std::fs::read(path)?)?
    else {
        return Ok(false);
    };
    let cycle = path.parent().and_then(Path::file_name);
    let own_candidate = cycle.is_some_and(|cycle| {
        activation.side_path.file_name()
            == Some(format!("wallet_cache.{}.side.db", cycle.to_string_lossy()).as_ref())
    });
    Ok(own_candidate
        && !activation.side_path.exists()
        && path
            .with_file_name("accepted_cycle_manifest.json")
            .is_file()
        && activation.expected_sha256 == sha256
        && canonical_intended_path(&activation.fixed_path)? == canonical_intended_path(fixed)?)
}

fn stage_two_file_cycle(
    fixed: &Path,
    prior: &Path,
    side: &Path,
    manifest_path: Option<&Path>,
    installed_request: Option<&Path>,
) -> Result<CacheStageReport, BootstrapError> {
    let evidence_path = cache_stage_evidence_path(side);
    if prior.exists() {
        return invalid("cycle has both prior and two-file staging evidence".to_owned());
    }
    let resumed = side.exists();
    let recorded = if evidence_path.exists() {
        let evidence = read_stage_evidence(side)?;
        if evidence.fixed_path != canonical_intended_path(fixed)?
            || evidence.prior_path != canonical_intended_path(prior)?
        {
            return invalid("cycle staging paths changed".to_owned());
        }
        Some(evidence)
    } else {
        if resumed {
            return invalid(
                "private candidate exists without its immutable prior or staging evidence"
                    .to_owned(),
            );
        }
        None
    };
    if displaced_path_for(side)?.exists() || restore_marker_path(side).exists() {
        return invalid(
            "cycle has activation or restoration state; resume its prepared request".to_owned(),
        );
    }
    let pending = if resumed {
        None
    } else {
        refuse_retained_backups(fixed)?;
        let current = open_existing_rw(fixed)?;
        checkpoint_truncate(&current)?;
        current.close().map_err(|(_, error)| error)?;
        std::fs::File::open(fixed)?.sync_all()?;
        Some(copy_to_pending(fixed, side)?)
    };
    let evidence = if let Some(evidence) = recorded {
        if let Some((pending, source_sha256)) = &pending
            && source_sha256 != &evidence.source_sha256
        {
            std::fs::remove_file(pending)?;
            return invalid("fixed cache differs from recorded staging baseline".to_owned());
        }
        evidence
    } else {
        let source_sha256 = &pending.as_ref().ok_or(BootstrapError::Internal)?.1;
        if installed_by(installed_request, fixed, source_sha256)? {
            tracing::info!(
                path = %fixed.display(),
                sha256 = %source_sha256,
                "staging_fixed quick_check skipped: an accepted activation installed these bytes"
            );
        } else {
            let current = open_existing_rw(fixed)?;
            quick_check(&current, "staging_fixed", fixed)?;
            current.close().map_err(|(_, error)| error)?;
        }
        let source_schema = verified_user_version(fixed)?;
        let baseline = open_immutable(fixed)?;
        let activity_generation = if source_schema == CACHE_SCHEMA_VERSION_V2 {
            baseline.query_row(
                "SELECT COALESCE(MAX(generation), 0) FROM activity_coverage_manifests_v2",
                [],
                |row| row.get(0),
            )?
        } else {
            0
        };
        let fresh_identity = fresh_collection_record(&baseline)?;
        let active: Option<u64> = baseline
            .query_row(
                "SELECT generation FROM clob_payout_walk_state_v2 WHERE singleton = 1",
                [],
                |row| row.get(0),
            )
            .optional()?;
        let payout_generation = match active {
            Some(generation) => generation,
            None => baseline.query_row(
                "SELECT COALESCE(MAX(generation), 0) + 1 FROM clob_payout_coverage_manifests_v2",
                [],
                |row| row.get(0),
            )?,
        };
        baseline.close().map_err(|(_, error)| error)?;
        let evidence = CacheStageEvidence {
            version: 1,
            fixed_path: canonical_intended_path(fixed)?,
            prior_path: canonical_intended_path(prior)?,
            side_path: canonical_intended_path(side)?,
            displaced_path: canonical_intended_path(&displaced_path_for(side)?)?,
            source_sha256: source_sha256.clone(),
            source_size: std::fs::metadata(fixed)?.len(),
            source_schema,
            activity_generation,
            fresh_identity,
            payout_generation,
            build_manifest: if source_schema != CACHE_SCHEMA_VERSION_V2 {
                Some(build_manifest(fixed, source_sha256)?)
            } else {
                None
            },
        };
        atomic_write_json(&evidence_path, &evidence)?;
        evidence
    };
    let side_schema = if resumed {
        candidate_user_version(side)?
    } else {
        evidence.source_schema
    };
    if let Some(path) = manifest_path
        && side_schema != CACHE_SCHEMA_VERSION_V2
        && !path.exists()
        && let Some(manifest) = &evidence.build_manifest
    {
        atomic_write_json(path, manifest)?;
    }
    if let Some((pending, source_sha256)) = pending {
        adopt_pending(&pending, side, Some(&source_sha256))?;
    }
    Ok(CacheStageReport {
        fixed_path: evidence.fixed_path,
        prior_path: evidence.prior_path,
        side_path: evidence.side_path,
        prior_schema: evidence.source_schema,
        side_schema,
        side_sha256: if resumed {
            None
        } else {
            Some(evidence.source_sha256.clone())
        },
        prior_sha256: Some(evidence.source_sha256),
        resumed,
    })
}

fn refuse_retained_backups(fixed: &Path) -> Result<(), BootstrapError> {
    let parent = canonical_intended_path(fixed)?
        .parent()
        .ok_or_else(|| BootstrapError::Invalid {
            message: "fixed cache has no parent".to_owned(),
        })?
        .to_path_buf();
    for entry in std::fs::read_dir(parent)? {
        let entry = entry?;
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        let Some(rest) = name.strip_prefix("wallet_cache.cron-") else {
            continue;
        };
        let Some(cycle) = rest
            .strip_suffix(".prior.db")
            .or_else(|| rest.strip_suffix(".displaced.db"))
        else {
            continue;
        };
        let bytes = cycle.as_bytes();
        if bytes.len() == 16
            && bytes[8] == b'T'
            && bytes[15] == b'Z'
            && bytes[..8]
                .iter()
                .chain(&bytes[9..15])
                .all(u8::is_ascii_digit)
        {
            return invalid(format!(
                "previous cycle backup remains; retire after verified publication before staging: {}",
                entry.path().display()
            ));
        }
    }
    Ok(())
}

fn write_build_manifest(
    prior_path: &Path,
    prior_sha256: &str,
    path: &Path,
) -> Result<(), BootstrapError> {
    atomic_write_json(path, &build_manifest(prior_path, prior_sha256)?)
}

fn build_manifest(
    prior_path: &Path,
    prior_sha256: &str,
) -> Result<CacheV2BuildManifest, BootstrapError> {
    let prior = open_immutable(prior_path)?;
    let newest_trade: Option<i64> =
        prior.query_row("SELECT MAX(timestamp_unix) FROM trades", [], |row| {
            row.get(0)
        })?;
    let newest_resolution: Option<i64> = prior.query_row(
        "SELECT MAX(fetched_at_unix) FROM market_resolutions",
        [],
        |row| row.get(0),
    )?;
    let clob_cursor: Option<String> = prior
        .query_row(
            "SELECT value FROM source_cursor WHERE key = 'clob_closed'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    prior.close().map_err(|(_, error)| error)?;
    Ok(CacheV2BuildManifest {
        manifest_version: CACHE_BUILD_MANIFEST_VERSION,
        backup_sha256: prior_sha256.to_owned(),
        source_bounds: serde_json::json!({
            "newest_trade_unix": newest_trade,
            "newest_resolution_fetch_unix": newest_resolution,
        }),
        cursors: serde_json::json!({ "clob_closed": clob_cursor }),
        hashes: BTreeMap::new(),
        sealed_at_unix: OffsetDateTime::now_utc().unix_timestamp(),
    })
}

/// Open a checkpointed and closed main for reading exactly as its bytes are.
/// SQLite's immutable mode takes no locks, creates no write-ahead or
/// shared-memory sidecar beside the file and ignores any it finds, so the
/// immutable prior is inspected without being touched.
fn open_immutable(path: &Path) -> Result<Connection, BootstrapError> {
    // SQLite's URI rules want a canonical absolute path: repeated separators
    // (a leading `//` would read as a URI authority) and links resolved.
    let canonical = std::fs::canonicalize(path)?;
    let text = canonical.to_str().ok_or_else(|| BootstrapError::Invalid {
        message: format!("{} is not a UTF-8 path", path.display()),
    })?;
    let mut uri = String::from("file:");
    for character in text.chars() {
        match character {
            '%' => uri.push_str("%25"),
            '?' => uri.push_str("%3F"),
            '#' => uri.push_str("%23"),
            other => uri.push(other),
        }
    }
    uri.push_str("?immutable=1");
    let connection = Connection::open_with_flags(
        uri,
        OpenFlags::SQLITE_OPEN_READ_ONLY | OpenFlags::SQLITE_OPEN_URI,
    )?;
    reject_bulk_root(&connection)?;
    Ok(connection)
}

/// These immutable inspections deliberately ignore WAL frames and never create sidecars.
pub(crate) fn discovery_immutable_version(path: &Path) -> Result<i64, BootstrapError> {
    verified_user_version(path)
}

pub(crate) fn discovery_immutable_coverage(path: &Path) -> Result<Option<String>, BootstrapError> {
    let connection = open_immutable(path)?;
    let raw = crate::cache::raw_participant_discovery_coverage(&connection)?;
    connection.close().map_err(|(_, error)| error)?;
    Ok(raw)
}

/// Refuse every spool/cache alias before a collector request or candidate lock.
pub(crate) fn require_discovery_spool_roles(
    cache: &Path,
    spool: &Path,
) -> Result<(), BootstrapError> {
    let temp = atomic_write_temp_path(spool);
    let lock = lock_target_path(cache)?;
    let sidecars = ["-wal", "-shm", "-journal"].map(|suffix| sidecar_path(cache, suffix));
    let mut roles = vec![
        ("discovery cache", cache),
        ("discovery spool", spool),
        ("discovery spool temporary file", temp.as_path()),
        ("cache mutation lock", lock.as_path()),
    ];
    roles.extend(
        sidecars
            .iter()
            .map(|path| ("cache sidecar", path.as_path())),
    );
    require_distinct_files(&roles)
}

/// Refuse audit aliases and occupied targets before any discovery request.
pub(crate) fn require_participant_audit_roles(
    cache: &Path,
    spool: Option<&Path>,
    audit: &Path,
) -> Result<(), BootstrapError> {
    require_absent_participant_audit(audit)?;
    let temp = atomic_write_temp_path(audit);
    let lock = lock_target_path(cache)?;
    // SQLite sidecars follow the physical cache; cleanup also uses its spelling.
    let physical = std::fs::canonicalize(cache)?;
    let mut sidecars = Vec::new();
    for base in [cache, physical.as_path()] {
        for suffix in ["-wal", "-shm", "-journal"] {
            let path = sidecar_path(base, suffix);
            let intended = canonical_intended_path(&path)?;
            if sidecars.iter().all(|(seen, _)| *seen != intended) {
                sidecars.push((intended, path));
            }
        }
    }
    let mut roles = vec![
        ("discovery cache", cache),
        ("participant audit", audit),
        ("participant audit temporary file", temp.as_path()),
        ("cache mutation lock", lock.as_path()),
    ];
    roles.extend(
        sidecars
            .iter()
            .map(|(_, path)| ("cache sidecar", path.as_path())),
    );
    let spool_temp = spool.map(atomic_write_temp_path);
    if let (Some(spool), Some(spool_temp)) = (spool, spool_temp.as_deref()) {
        roles.push(("discovery spool", spool));
        roles.push(("discovery spool temporary file", spool_temp));
    }
    require_distinct_files(&roles)
}

pub(crate) fn require_absent_participant_audit(path: &Path) -> Result<(), BootstrapError> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => invalid(format!(
            "participant audit {} is already occupied",
            path.display()
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

/// Refuse marker aliases and occupied paths before the cache mutation lock or open.
pub fn require_ready_file_roles(
    cache: &Path,
    ready: &Path,
    stage_record: &Path,
    export_manifest: Option<&Path>,
) -> Result<(), BootstrapError> {
    let ready_temp = atomic_write_temp_path(ready);
    let stage_temp = atomic_write_temp_path(stage_record);
    let lock = lock_target_path(cache)?;
    let spool = sidecar_path(cache, ".projection-v3.jsonl");
    // SQLite opens the canonical cache, so its sidecars sit beside the physical
    // file; finalization also clears those beside the spelled path.
    let physical = std::fs::canonicalize(cache)?;
    let mut sidecars: Vec<(PathBuf, PathBuf)> = Vec::new();
    for base in [cache, physical.as_path()] {
        for suffix in ["-wal", "-shm", "-journal"] {
            let path = sidecar_path(base, suffix);
            let intended = canonical_intended_path(&path)?;
            if sidecars.iter().all(|(seen, _)| *seen != intended) {
                sidecars.push((intended, path));
            }
        }
    }
    let mut roles = vec![
        ("cache", cache),
        ("cache mutation lock", lock.as_path()),
        ("projection spool", spool.as_path()),
        ("stage record", stage_record),
        ("stage record temporary file", stage_temp.as_path()),
        ("ready file", ready),
        ("ready temporary file", ready_temp.as_path()),
    ];
    roles.extend(
        sidecars
            .iter()
            .map(|(_, path)| ("cache sidecar", path.as_path())),
    );
    if let Some(manifest) = export_manifest {
        roles.push(("export manifest", manifest));
    }
    require_distinct_files(&roles)?;
    match std::fs::symlink_metadata(ready) {
        Ok(_) => invalid(format!(
            "ready file {} is already occupied",
            ready.display()
        )),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error.into()),
    }
}

fn write_ready_file(
    ready_file: Option<&Path>,
    canonical_cache_path: &Path,
    stage_record: &Path,
    ready_hook: Option<&mut dyn FnMut()>,
) -> Result<(), BootstrapError> {
    if let Some(ready) = ready_file {
        atomic_write_json(
            ready,
            &serde_json::json!({
                "version": 1,
                "pid": std::process::id(),
                "cache_path": canonical_cache_path,
                "stage_record": stage_record,
            }),
        )?;
        if let Some(hook) = ready_hook {
            hook();
        }
    }
    Ok(())
}

/// The immutable prior's `user_version`, read without touching the file.
fn verified_user_version(path: &Path) -> Result<i64, BootstrapError> {
    let connection = open_immutable(path)?;
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    connection.close().map_err(|(_, error)| error)?;
    Ok(version)
}

/// Read the candidate's `user_version` through SQLite so a seal committed to
/// the write-ahead log but not yet checkpointed is honored. The read-write
/// connection only reads; SQLite removes the sidecars it created when this is
/// the last connection to close and leaves them to any connection still open.
fn candidate_user_version(path: &Path) -> Result<i64, BootstrapError> {
    let connection = open_existing_rw(path)?;
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    connection.close().map_err(|(_, error)| error)?;
    Ok(version)
}

/// The staged roles must be independent files: the same path, a hard link or a
/// symbolic link would let candidate writes reach the prior or the fixed cache.
fn require_distinct_files(roles: &[(&str, &Path)]) -> Result<(), BootstrapError> {
    let mut identities: Vec<(PathBuf, Option<(u64, u64)>)> = Vec::new();
    for (label, path) in roles {
        let canonical = canonical_intended_path(path).map_err(|error| match error {
            BootstrapError::Invalid { message } => BootstrapError::Invalid {
                message: format!("{label}: {message}"),
            },
            other => other,
        })?;
        let inode = file_identity(path)?;
        for (other_path, other_inode) in &identities {
            if *other_path == canonical || (inode.is_some() && inode == *other_inode) {
                return invalid(format!(
                    "{label} {} is not an independent file",
                    path.display()
                ));
            }
        }
        identities.push((canonical, inode));
    }
    Ok(())
}

/// The file the cache lock will create or rewrite: the lock name with links
/// followed, including a link whose target does not exist yet (the documented
/// alias layout links the physical lock name to the repository's lock file
/// before either exists).
fn lock_target_path(fixed_path: &Path) -> Result<PathBuf, BootstrapError> {
    link_target_path(crate::lock::lock_path_for(fixed_path))
}

/// A path with symbolic links followed one by one, including a final link
/// whose target does not exist yet: the file that creating or rewriting the
/// path would actually touch.
fn link_target_path(mut path: PathBuf) -> Result<PathBuf, BootstrapError> {
    let spelled = path.clone();
    for _ in 0..16 {
        match std::fs::symlink_metadata(&path) {
            Ok(metadata) if metadata.file_type().is_symlink() => {
                let target = std::fs::read_link(&path)?;
                path = match path.parent() {
                    Some(parent) if !target.is_absolute() => parent.join(target),
                    _ => target,
                };
            }
            Ok(_) => return Ok(path),
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(path),
            Err(error) => return Err(error.into()),
        }
    }
    invalid(format!(
        "{} resolves through too many links",
        spelled.display()
    ))
}

/// Identity of a staged path: its parent directory resolved through the file
/// system, joined with its file name, itself resolved when it already exists
/// so a linked alias of a role collides; a link without a target is refused.
/// The parent must already exist.
/// Staging never creates directories, so a spelling that would put a
/// directory or a file at a cache role is refused before anything is written.
fn canonical_intended_path(path: &Path) -> Result<PathBuf, BootstrapError> {
    let spelled = path.as_os_str().as_encoded_bytes();
    if spelled.ends_with(b"/") || spelled.ends_with(b"/.") {
        return invalid(format!("{} names a directory, not a file", path.display()));
    }
    let name = path.file_name().ok_or_else(|| BootstrapError::Invalid {
        message: format!("{} has no file name", path.display()),
    })?;
    let parent = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
        .unwrap_or_else(|| Path::new("."));
    let parent = std::fs::canonicalize(parent).map_err(|error| BootstrapError::Invalid {
        message: format!(
            "{}: parent directory is not available: {error}",
            path.display()
        ),
    })?;
    let intended = parent.join(name);
    match std::fs::canonicalize(&intended) {
        Ok(existing) => Ok(existing),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
            // A link without a target is not an absent file: a copy made
            // later could give it one and turn it into an alias.
            match std::fs::symlink_metadata(&intended) {
                Ok(_) => invalid(format!(
                    "{} is a symbolic link without a target",
                    path.display()
                )),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(intended),
                Err(error) => Err(error.into()),
            }
        }
        Err(error) => Err(error.into()),
    }
}

#[cfg(unix)]
/// Device and inode of the file a spelling opens, links followed.
fn file_identity(path: &Path) -> Result<Option<(u64, u64)>, BootstrapError> {
    use std::os::unix::fs::MetadataExt as _;
    match std::fs::metadata(path) {
        Ok(metadata) => Ok(Some((metadata.dev(), metadata.ino()))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

#[cfg(not(unix))]
fn file_identity(_path: &Path) -> Result<Option<(u64, u64)>, BootstrapError> {
    Ok(None)
}

fn stage_report(
    fixed_path: &Path,
    prior_path: &Path,
    side_path: &Path,
    prior_sha256: Option<String>,
    resumed: bool,
) -> Result<CacheStageReport, BootstrapError> {
    let prior_schema = verified_user_version(prior_path)?;
    let side_schema = candidate_user_version(side_path)?;
    Ok(CacheStageReport {
        fixed_path: std::fs::canonicalize(fixed_path)?,
        prior_path: std::fs::canonicalize(prior_path)?,
        side_path: std::fs::canonicalize(side_path)?,
        prior_schema,
        side_schema,
        side_sha256: if resumed { None } else { prior_sha256.clone() },
        prior_sha256,
        resumed,
    })
}

/// Install a finalized v2 main at the fixed Forge path under the reviewed
/// loop → one-shot run → cache lock order.
pub fn activate_cache_v2(
    request: &CacheActivationRequest,
) -> Result<CacheActivationReport, BootstrapError> {
    activate_cache_v2_with_handoff(request, None, None, None)
}

/// Install a finalized cache while accepting a verified shell lock handoff.
/// Direct callers use [`activate_cache_v2`] and retain the full Rust-owned
/// loop/run/cache lock stack. `final_stage_record` is the finalization record
/// that hashed the candidate; with it, the candidate's stored projection digest
/// is proven by that record instead of being recomputed (#682). An accepted
/// `installed_request` proves the outgoing cache's activity on its staged bytes.
pub fn activate_cache_v2_with_handoff(
    request: &CacheActivationRequest,
    handoff: Option<&ForgeLockHandoff>,
    final_stage_record: Option<&Path>,
    installed_request: Option<&Path>,
) -> Result<CacheActivationReport, BootstrapError> {
    let _locks = ForgeActivationLocks::acquire_with_handoff(&request.fixed_path, handoff)?;
    let _candidate_lock = request
        .side_path
        .exists()
        .then(|| crate::lock::CacheMutationLock::acquire(&request.side_path))
        .transpose()?;
    release_reader_sidecars(&request.side_path)?;
    release_reader_sidecars(&request.fixed_path)?;
    let proof = final_stage_proof(final_stage_record, request)?;
    let projection = proof
        .as_ref()
        .map_or(ProjectionDigest::Recompute, ProjectionDigest::Recorded);
    if request.stage_evidence_sha256.is_some()
        || cache_stage_evidence_path(&request.side_path).exists()
    {
        return activate_two_file_cycle(request, projection, installed_request);
    }
    require_regular_file(&request.fixed_path, "current fixed cache")?;
    validate_hex_sha256(&request.expected_side_sha256, "expected side sha256")?;
    if !request.side_path.exists() {
        let installed_hash = sha256_file(&request.fixed_path)?;
        if installed_hash != request.expected_side_sha256 {
            return invalid(
                "v2 side cache is missing and the fixed cache has another hash".to_owned(),
            );
        }
        require_regular_file(&request.prior_cache_backup_path, "prior cache backup")?;
        let prior_cache_sha256 = sha256_file(&request.prior_cache_backup_path)?;
        let prior_cache_schema = verified_cache_schema(&request.prior_cache_backup_path)?;
        let installed = open_existing_ro(&request.fixed_path)?;
        require_schema(&installed, CACHE_SCHEMA_VERSION_V2)?;
        quick_check(&installed, "activation_missing_side", &request.fixed_path)?;
        verify_finalized_v2_manifests(
            &installed,
            ClassifierGeneration::Current,
            projection,
            false,
        )?;
        installed.close().map_err(|(_, error)| error)?;
        reject_nonempty_sidecars(&request.fixed_path)?;
        return Ok(CacheActivationReport {
            installed_path: std::fs::canonicalize(&request.fixed_path)?,
            installed_sha256: installed_hash,
            prior_cache_backup_path: std::fs::canonicalize(&request.prior_cache_backup_path)?,
            prior_cache_sha256,
            prior_cache_schema,
            activation_evidence: None,
            resumed: true,
        });
    }
    require_regular_file(&request.side_path, "version-two side cache")?;
    // Refuse a private main without creating sidecars beside a finalized cache.
    // If a WAL is present, consult its schema only on the already-refused path
    // so a WAL-only bulk fence gets the same actionable error.
    drop(open_immutable(&request.side_path)?);
    if let Err(error) = reject_nonempty_activation_sidecars(&request.side_path) {
        drop(open_existing_ro(&request.side_path)?);
        return Err(error);
    }
    if sha256_file(&request.side_path)? != request.expected_side_sha256 {
        return invalid("version-two side-cache hash changed after finalization".to_owned());
    }
    require_same_device(
        &request.fixed_path,
        &request.side_path,
        &request.prior_cache_backup_path,
    )?;

    let current = open_existing_rw(&request.fixed_path)?;
    checkpoint_truncate(&current)?;
    let current_version: i64 =
        current.pragma_query_value(None, "user_version", |row| row.get(0))?;
    match current_version {
        0 | CACHE_SCHEMA_VERSION_V1 => require_reclamation_ready(&current)?,
        CACHE_SCHEMA_VERSION_V2 => verify_finalized_v2_manifests(
            &current,
            ClassifierGeneration::Historical,
            ProjectionDigest::Recompute,
            false,
        )?,
        other => return invalid(format!("unsupported prior cache schema {other}")),
    }
    current.close().map_err(|(_, error)| error)?;
    let prior_cache_sha256 = sha256_file(&request.fixed_path)?;
    let activation_evidence = if current_version == 0 || current_version == CACHE_SCHEMA_VERSION_V1
    {
        let evidence = capture_reclamation_evidence(
            &request.fixed_path,
            &eval_results_dir_for_cache(&request.fixed_path),
        )?;
        if !evidence.activation_ready {
            return invalid(
                "current cache failed the locked reclamation/index activation gate".to_owned(),
            );
        }
        Some(evidence)
    } else {
        None
    };

    if request.prior_cache_backup_path.exists() {
        if sha256_file(&request.prior_cache_backup_path)? != prior_cache_sha256 {
            return invalid(format!(
                "existing prior-cache backup differs from the fixed cache: {}",
                request.prior_cache_backup_path.display()
            ));
        }
    } else {
        preserve_main_and_sidecars(
            &request.fixed_path,
            &request.prior_cache_backup_path,
            &prior_cache_sha256,
        )?;
    }
    // Hash equality (or the hash-verified copy above) transfers the just-validated
    // fixed main's content proof. Read only the backup schema, without sidecars.
    if verified_user_version(&request.prior_cache_backup_path)? != current_version {
        return invalid("prior-cache backup schema changed during activation".to_owned());
    }

    // The side cache must remain the exact immutable artifact that was finalized. In particular,
    // never checkpoint an unmanifested WAL into its main file: all stale-evidence checks complete
    // against the side path before the authoritative fixed path is replaced.
    require_regular_file(&request.side_path, "version-two side cache")?;
    reject_nonempty_activation_sidecars(&request.side_path)?;
    let side = open_existing_ro(&request.side_path)?;
    require_schema(&side, CACHE_SCHEMA_VERSION_V2)?;
    quick_check(&side, "activation_candidate", &request.side_path)?;
    verify_finalized_v2_manifests(&side, ClassifierGeneration::Current, projection, false)?;
    side.close().map_err(|(_, error)| error)?;
    // The read-only validation of a WAL-mode main may itself allocate an SHM index. With the
    // pre-open sidecar rejection above complete, only nonempty WAL frames can add durable state;
    // reject those and remove validation-created empty WAL/SHM files.
    reject_nonempty_sidecars(&request.side_path)?;
    let installed_hash = sha256_file(&request.side_path)?;
    if installed_hash != request.expected_side_sha256 {
        return invalid("version-two side-cache hash changed after finalization".to_owned());
    }

    remove_sidecars(&request.fixed_path)?;
    std::fs::rename(&request.side_path, &request.fixed_path).map_err(map_rename_error)?;
    sync_parent(&request.fixed_path)?;
    Ok(CacheActivationReport {
        installed_path: std::fs::canonicalize(&request.fixed_path)?,
        installed_sha256: installed_hash,
        prior_cache_backup_path: std::fs::canonicalize(&request.prior_cache_backup_path)?,
        prior_cache_sha256,
        prior_cache_schema: current_version,
        activation_evidence,
        resumed: false,
    })
}

fn bound_stage_evidence(
    request: &CacheActivationRequest,
) -> Result<CacheStageEvidence, BootstrapError> {
    let expected =
        request
            .stage_evidence_sha256
            .as_deref()
            .ok_or_else(|| BootstrapError::Invalid {
                message: "two-file activation requires the prepared request's stage evidence hash"
                    .to_owned(),
            })?;
    validate_hex_sha256(expected, "stage evidence sha256")?;
    if sha256_file(&cache_stage_evidence_path(&request.side_path))? != expected {
        return invalid("stage evidence differs from prepared publication request".to_owned());
    }
    let evidence = read_stage_evidence(&request.side_path)?;
    if evidence.fixed_path != canonical_intended_path(&request.fixed_path)?
        || evidence.displaced_path != canonical_intended_path(&request.prior_cache_backup_path)?
        || evidence.prior_path.exists()
    {
        return invalid("prepared request differs from two-file staging paths".to_owned());
    }
    require_distinct_files(&[
        ("fixed cache", &request.fixed_path),
        ("candidate", &request.side_path),
        ("displaced cache", &request.prior_cache_backup_path),
    ])?;
    require_same_device(
        &request.fixed_path,
        &request.side_path,
        &request.prior_cache_backup_path,
    )?;
    Ok(evidence)
}

fn restore_marker_path(side: &Path) -> PathBuf {
    side.with_extension("restore.json")
}

/// The loop/run locks exclude every other orchestrator on this host. Check
/// vacancy under that ownership, then rename on the same filesystem; no copy fallback.
fn rename_vacant(source: &Path, target: &Path) -> Result<(), BootstrapError> {
    match std::fs::symlink_metadata(target) {
        Ok(_) => {
            return invalid(format!(
                "rename destination is occupied: {}",
                target.display()
            ));
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    std::fs::rename(source, target).map_err(map_rename_error)?;
    sync_parent(target)?;
    if source.parent() != target.parent() {
        sync_parent(source)?;
    }
    Ok(())
}

fn require_baseline(path: &Path, evidence: &CacheStageEvidence) -> Result<(), BootstrapError> {
    require_regular_file(path, "staging baseline cache")?;
    reject_nonempty_activation_sidecars(path)?;
    if std::fs::metadata(path)?.len() != evidence.source_size
        || sha256_file(path)? != evidence.source_sha256
    {
        return invalid("fixed cache differs from recorded staging baseline; activation refused before displacement".to_owned());
    }
    Ok(())
}

fn validate_installed_candidate(
    path: &Path,
    expected: &str,
    phase: &str,
    projection: ProjectionDigest<'_>,
) -> Result<(), BootstrapError> {
    require_regular_file(path, "version-two candidate cache")?;
    let connection = open_immutable(path)?;
    if let Err(error) = reject_nonempty_activation_sidecars(path) {
        drop(open_existing_ro(path)?);
        return Err(error);
    }
    if sha256_file(path)? != expected {
        return invalid("version-two side-cache hash changed after finalization".to_owned());
    }
    require_schema(&connection, CACHE_SCHEMA_VERSION_V2)?;
    quick_check(&connection, phase, path)?;
    verify_finalized_v2_manifests(
        &connection,
        ClassifierGeneration::Current,
        projection,
        false,
    )?;
    connection.close().map_err(|(_, error)| error)?;
    Ok(())
}

fn activate_two_file_cycle(
    request: &CacheActivationRequest,
    projection: ProjectionDigest<'_>,
    installed_request: Option<&Path>,
) -> Result<CacheActivationReport, BootstrapError> {
    let evidence = bound_stage_evidence(request)?;
    if restore_marker_path(&request.side_path).exists() {
        return invalid("cycle restoration was requested; activation is refused".to_owned());
    }
    validate_hex_sha256(&request.expected_side_sha256, "expected side sha256")?;
    let fixed = &request.fixed_path;
    let side = &request.side_path;
    let displaced = &request.prior_cache_backup_path;
    let resumed = !fixed.exists() || !side.exists();
    let mut activation_evidence = None;
    if !side.exists() {
        require_baseline(displaced, &evidence)?;
        validate_installed_candidate(
            fixed,
            &request.expected_side_sha256,
            "activation_missing_side",
            projection,
        )?;
        sync_parent(fixed)?;
    } else {
        // Validate both generations before the first move, and again on gap recovery.
        validate_installed_candidate(
            side,
            &request.expected_side_sha256,
            "activation_candidate",
            projection,
        )?;
        if fixed.exists() {
            if displaced.exists() {
                return invalid("displaced cache destination is occupied".to_owned());
            }
            let mut current = open_existing_rw(fixed)?;
            checkpoint_truncate(&current)?;
            // An accepted activation already verified the activity and the projection
            // digest at H0; the H0 comparison below binds that proof to these bytes (#692).
            let activity_proven = evidence.source_schema == CACHE_SCHEMA_VERSION_V2
                && installed_by(installed_request, fixed, &evidence.source_sha256)?;
            match evidence.source_schema {
                0 | CACHE_SCHEMA_VERSION_V1 => require_reclamation_ready(&current)?,
                CACHE_SCHEMA_VERSION_V2 => {
                    // Hold the write lock, writing nothing, so the digest's
                    // readers see exactly this committed state.
                    let hold = current
                        .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
                    verify_finalized_v2_manifests(
                        &hold,
                        ClassifierGeneration::Historical,
                        if activity_proven {
                            ProjectionDigest::Installed
                        } else {
                            ProjectionDigest::Committed(fixed)
                        },
                        activity_proven,
                    )?;
                    hold.rollback()?;
                }
                other => return invalid(format!("unsupported prior cache schema {other}")),
            }
            current.close().map_err(|(_, error)| error)?;
            // Checkpoint can fold post-stage WAL writes into the main. Compare
            // against the durable H0, never against a freshly captured baseline.
            if sha256_file(fixed)? != evidence.source_sha256 {
                return invalid("fixed cache differs from recorded staging baseline; activation refused before displacement".to_owned());
            }
            if activity_proven {
                tracing::info!(
                    path = %fixed.display(),
                    sha256 = %evidence.source_sha256,
                    "activation outgoing activity verification skipped: an accepted activation installed these bytes"
                );
            }
            if evidence.source_schema != CACHE_SCHEMA_VERSION_V2 {
                let report =
                    capture_reclamation_evidence(fixed, &eval_results_dir_for_cache(fixed))?;
                if !report.activation_ready {
                    return invalid(
                        "current cache failed the locked reclamation/index activation gate"
                            .to_owned(),
                    );
                }
                activation_evidence = Some(report);
            }
            reject_nonempty_sidecars(fixed)?;
            std::fs::File::open(fixed)?.sync_all()?;
            rename_vacant(fixed, displaced)?;
        } else {
            require_baseline(displaced, &evidence)?;
            reject_nonempty_activation_sidecars(fixed)?;
            sync_parent(displaced)?;
        }
        rename_vacant(side, fixed)?;
    }
    Ok(CacheActivationReport {
        installed_path: canonical_intended_path(fixed)?,
        installed_sha256: request.expected_side_sha256.clone(),
        prior_cache_backup_path: canonical_intended_path(displaced)?,
        prior_cache_sha256: evidence.source_sha256,
        prior_cache_schema: evidence.source_schema,
        activation_evidence,
        resumed,
    })
}

/// Restore the hash-bound prior cache only when the durable pending request is
/// intact and authoritative `ranking_batches.publish_key` evidence proves that
/// exact publication has never been consumed.
pub async fn restore_prior_cache(
    fixed_path: &Path,
    prior_cache_backup_path: &Path,
    displaced_cache_backup_path: &Path,
    binding: &PriorCacheBinding,
    publication_request_path: &Path,
    pending_pointer_path: &Path,
    publication_probe: &dyn PublicationConsumptionProbe,
) -> Result<(), BootstrapError> {
    restore_prior_cache_with_final_stage_record(
        fixed_path,
        prior_cache_backup_path,
        displaced_cache_backup_path,
        binding,
        publication_request_path,
        pending_pointer_path,
        publication_probe,
        None,
    )
    .await
}

/// Thread the finalized export proof through both interrupted-restore states.
#[expect(
    clippy::too_many_arguments,
    reason = "restore binds every durable role and its final-stage evidence"
)]
pub async fn restore_prior_cache_with_final_stage_record(
    fixed_path: &Path,
    prior_cache_backup_path: &Path,
    displaced_cache_backup_path: &Path,
    binding: &PriorCacheBinding,
    publication_request_path: &Path,
    pending_pointer_path: &Path,
    publication_probe: &dyn PublicationConsumptionProbe,
    final_stage_record: Option<&Path>,
) -> Result<(), BootstrapError> {
    // Taking the lock stack creates and rewrites three lock files, the
    // displaced copy and its sidecars are written through `.pending` names
    // and the fixed cache's sidecars are removed, so none of those names may
    // be another role; checked before any lock is taken.
    let displaced_pending = pending_path_for(displaced_cache_backup_path);
    let sidecars: Vec<(&str, PathBuf)> = [
        ("corrected fixed cache sidecar", fixed_path),
        (
            "displaced-cache backup sidecar",
            displaced_cache_backup_path,
        ),
    ]
    .into_iter()
    .flat_map(|(label, path)| {
        ["-wal", "-shm", "-journal"].map(move |suffix| (label, sidecar_path(path, suffix)))
    })
    .collect();
    let sidecar_pendings = ["-wal", "-shm"]
        .map(|suffix| pending_path_for(&sidecar_path(displaced_cache_backup_path, suffix)));
    let [loop_lock, run_lock] = crate::lock::forge_named_lock_paths(fixed_path);
    let lock_targets = [
        link_target_path(loop_lock)?,
        link_target_path(run_lock)?,
        lock_target_path(fixed_path)?,
    ];
    let mut roles = vec![
        ("corrected fixed cache", fixed_path),
        ("prior cache restore main", prior_cache_backup_path),
        ("displaced-cache backup", displaced_cache_backup_path),
        ("displaced-cache staging file", displaced_pending.as_path()),
        ("publication request", publication_request_path),
        ("pending publication pointer", pending_pointer_path),
    ];
    roles.extend(
        sidecars
            .iter()
            .map(|(label, path)| (*label, path.as_path())),
    );
    roles.extend(
        sidecar_pendings
            .iter()
            .map(|path| ("displaced-cache sidecar staging file", path.as_path())),
    );
    roles.extend(
        lock_targets
            .iter()
            .map(|path| ("Forge lock file", path.as_path())),
    );
    if let Some(path) = final_stage_record {
        roles.push(("final-stage record", path));
    }
    require_distinct_files(&roles)?;
    let _locks = ForgeActivationLocks::acquire(fixed_path)?;
    let request = verified_pending_publication(
        publication_request_path,
        pending_pointer_path,
        fixed_path,
        prior_cache_backup_path,
    )?;
    if publication_probe
        .was_published(&request.publish_key)
        .await?
    {
        return invalid(
            "prior-cache restore is retired after the bound ranking publication was consumed"
                .to_owned(),
        );
    }
    if request.cache_activation.stage_evidence_sha256.is_some() {
        return restore_two_file_cycle(
            &request,
            displaced_cache_backup_path,
            binding,
            final_stage_record,
        );
    }
    validate_hex_sha256(&binding.sha256, "prior cache sha256")?;
    require_regular_file(prior_cache_backup_path, "prior cache restore main")?;
    if sha256_file(prior_cache_backup_path)? != binding.sha256
        || verified_cache_schema(prior_cache_backup_path)? != binding.schema_version
    {
        return invalid("prior cache does not match its recorded schema/hash".to_owned());
    }
    // Check the immutable replacement before displacing anything. Post-rename
    // hash equality transfers this proof without scanning unchanged bytes again.
    let prior = open_immutable(prior_cache_backup_path)?;
    quick_check(&prior, "restore_prior", prior_cache_backup_path)?;
    prior.close().map_err(|(_, error)| error)?;
    require_same_device(
        fixed_path,
        prior_cache_backup_path,
        displaced_cache_backup_path,
    )?;
    if fixed_path.is_file() {
        let current = open_existing_rw(fixed_path)?;
        checkpoint_truncate(&current)?;
        current.close().map_err(|(_, error)| error)?;
        let displaced_sha256 = sha256_file(fixed_path)?;
        if displaced_cache_backup_path.exists() {
            if sha256_file(displaced_cache_backup_path)? != displaced_sha256 {
                return invalid(format!(
                    "existing displaced-cache backup differs from the fixed cache: {}",
                    displaced_cache_backup_path.display()
                ));
            }
        } else {
            preserve_main_and_sidecars(fixed_path, displaced_cache_backup_path, &displaced_sha256)?;
        }
    }
    remove_sidecars(fixed_path)?;
    std::fs::rename(prior_cache_backup_path, fixed_path).map_err(map_rename_error)?;
    sync_parent(fixed_path)?;
    reject_nonempty_sidecars(fixed_path)?;
    if sha256_file(fixed_path)? != binding.sha256
        || verified_cache_schema(fixed_path)? != binding.schema_version
    {
        return invalid("restored cache does not match its recorded schema/hash".to_owned());
    }
    Ok(())
}

fn restore_two_file_cycle(
    publication: &DurablePublishRequest,
    rejected_path: &Path,
    binding: &PriorCacheBinding,
    final_stage_record: Option<&Path>,
) -> Result<(), BootstrapError> {
    let activation = &publication.cache_activation;
    let request = CacheActivationRequest {
        fixed_path: activation.fixed_path.clone(),
        side_path: activation.side_path.clone(),
        prior_cache_backup_path: activation.prior_cache_backup_path.clone(),
        expected_side_sha256: activation.expected_sha256.clone(),
        stage_evidence_sha256: activation.stage_evidence_sha256.clone(),
    };
    let evidence = bound_stage_evidence(&request)?;
    if canonical_intended_path(rejected_path)? != evidence.side_path
        || binding.sha256 != evidence.source_sha256
        || binding.schema_version != evidence.source_schema
    {
        return invalid("two-file restore requires the staged baseline and the vacant candidate as rejected-cache destination".to_owned());
    }
    let fixed = &request.fixed_path;
    let old = &request.prior_cache_backup_path;
    let marker = restore_marker_path(rejected_path);
    let restoring = marker.exists();
    if restoring
        && serde_json::from_slice::<String>(&std::fs::read(&marker)?)? != publication.publish_key
    {
        return invalid("restoration marker belongs to another publication".to_owned());
    }
    if restoring && !old.exists() {
        require_baseline(fixed, &evidence)?;
        let proof = restore_final_stage_proof(rejected_path, &request, final_stage_record)?;
        validate_installed_candidate(
            rejected_path,
            &request.expected_side_sha256,
            "restore_rejected",
            proof
                .as_ref()
                .map_or(ProjectionDigest::Recompute, ProjectionDigest::Recorded),
        )?;
        sync_parent(fixed)?;
        return Ok(());
    }
    require_baseline(old, &evidence)?;
    let prior = open_immutable(old)?;
    quick_check(&prior, "restore_prior", old)?;
    prior.close().map_err(|(_, error)| error)?;
    if fixed.exists() {
        if rejected_path.exists() {
            return invalid("rejected-cache destination is occupied".to_owned());
        }
        let current = open_existing_rw(fixed)?;
        checkpoint_truncate(&current)?;
        current.close().map_err(|(_, error)| error)?;
        if sha256_file(fixed)? != request.expected_side_sha256 {
            return invalid("fixed cache no longer matches the bound corrected cache".to_owned());
        }
        reject_nonempty_sidecars(fixed)?;
        std::fs::File::open(fixed)?.sync_all()?;
        restore_final_stage_proof(fixed, &request, final_stage_record)?;
        atomic_write_json(&marker, &publication.publish_key)?;
        rename_vacant(fixed, rejected_path)?;
    } else {
        if !restoring {
            return invalid(
                "absent fixed cache without restoration intent; resume activation".to_owned(),
            );
        }
        let proof = restore_final_stage_proof(rejected_path, &request, final_stage_record)?;
        validate_installed_candidate(
            rejected_path,
            &request.expected_side_sha256,
            "restore_rejected",
            proof
                .as_ref()
                .map_or(ProjectionDigest::Recompute, ProjectionDigest::Recorded),
        )?;
        reject_nonempty_activation_sidecars(fixed)?;
        sync_parent(rejected_path)?;
    }
    rename_vacant(old, fixed)
}

fn restore_final_stage_proof(
    candidate_path: &Path,
    request: &CacheActivationRequest,
    final_stage_record: Option<&Path>,
) -> Result<Option<CacheFinalStageRecord>, BootstrapError> {
    let candidate = open_immutable(candidate_path)?;
    let format_three = fresh_collection_record(&candidate)?
        .is_some_and(|identity| identity.history_format_three());
    candidate.close().map_err(|(_, error)| error)?;
    if format_three {
        return final_stage_proof(final_stage_record, request)?
            .map(Some)
            .ok_or_else(|| BootstrapError::Invalid {
                message: "history-format-three restore requires --final-stage-record".to_owned(),
            });
    }
    Ok(None)
}

fn verified_pending_publication(
    request_path: &Path,
    pending_pointer_path: &Path,
    fixed_path: &Path,
    prior_cache_backup_path: &Path,
) -> Result<DurablePublishRequest, BootstrapError> {
    require_regular_file(request_path, "publication request")?;
    require_regular_file(pending_pointer_path, "pending publication pointer")?;
    let pending = std::fs::read_to_string(pending_pointer_path)?;
    let lines = pending.lines().collect::<Vec<_>>();
    if lines.len() != 1 || lines[0].is_empty() || Path::new(lines[0]).is_absolute() {
        return invalid(
            "pending publication pointer must contain one repository-relative request path"
                .to_owned(),
        );
    }
    if std::fs::canonicalize(lines[0])? != std::fs::canonicalize(request_path)? {
        return invalid("pending publication pointer names another request".to_owned());
    }

    let request: DurablePublishRequest = serde_json::from_slice(&std::fs::read(request_path)?)?;
    if request.cache_activation.stage_evidence_sha256.is_none() {
        require_regular_file(fixed_path, "corrected fixed cache")?;
        require_regular_file(prior_cache_backup_path, "prior cache restore main")?;
    }
    if request.version != 1 || request.entries.is_empty() {
        return invalid("publication request has an unsupported or empty shape".to_owned());
    }
    validate_hex_sha256(&request.publish_key, "publication request publish_key")?;
    validate_hex_sha256(
        &request.cache_activation.expected_sha256,
        "publication request cache activation hash",
    )?;
    let mut identity = BTreeMap::new();
    identity.insert("batch", request.batch.clone());
    identity.insert(
        "cache_activation",
        serde_json::to_value(&request.cache_activation)?,
    );
    identity.insert("entries", Value::Array(request.entries.clone()));
    let identity = serde_json::to_value(identity)?;
    if sha256_bytes(python_canonical_json(&identity)?.as_bytes()) != request.publish_key {
        return invalid("publication request content hash mismatch".to_owned());
    }
    if canonical_intended_path(&request.cache_activation.fixed_path)?
        != canonical_intended_path(fixed_path)?
        || canonical_intended_path(&request.cache_activation.prior_cache_backup_path)?
            != canonical_intended_path(prior_cache_backup_path)?
    {
        return invalid("publication request is bound to another cache activation".to_owned());
    }
    if request.cache_activation.stage_evidence_sha256.is_none()
        && sha256_file(fixed_path)? != request.cache_activation.expected_sha256
    {
        return invalid("fixed cache no longer matches the bound corrected cache".to_owned());
    }
    Ok(request)
}

fn frozen_freshness(connection: &Connection) -> Result<FrozenCacheFreshness, BootstrapError> {
    let newest_trade_unix: Option<i64> = connection.query_row(
        "SELECT MAX(timestamp_unix) FROM trades_v1_sealed",
        [],
        |row| row.get(0),
    )?;
    let newest_resolution_fetch_unix: Option<i64> = connection.query_row(
        "SELECT MAX(fetched_at_unix) FROM market_resolutions_v1_sealed",
        [],
        |row| row.get(0),
    )?;
    let cursor: Option<(String, i64)> = connection
        .query_row(
            "SELECT value, updated_at FROM source_cursor_v1_sealed WHERE key = 'clob_closed'",
            [],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let Some((clob_cursor, clob_cursor_updated_at)) = cursor else {
        return invalid("sealed v1 CLOB cursor is missing".to_owned());
    };
    Ok(FrozenCacheFreshness {
        newest_trade_unix: newest_trade_unix.ok_or_else(|| BootstrapError::Invalid {
            message: "sealed v1 trade watermark is missing".to_owned(),
        })?,
        newest_resolution_fetch_unix: newest_resolution_fetch_unix.ok_or_else(|| {
            BootstrapError::Invalid {
                message: "sealed v1 resolution watermark is missing".to_owned(),
            }
        })?,
        clob_cursor,
        clob_cursor_updated_at,
    })
}

fn require_reclamation_ready(connection: &Connection) -> Result<(), BootstrapError> {
    let pending: Option<String> = connection
        .query_row(
            "SELECT value FROM meta WHERE key = 'reclamation_pending'",
            [],
            |row| row.get(0),
        )
        .optional()?;
    if pending.is_some() {
        return invalid("cache reclamation_pending marker is present".to_owned());
    }
    let mut statement = connection
        .prepare("SELECT name FROM sqlite_schema WHERE type = 'index' AND tbl_name = 'trades'")?;
    let present = statement
        .query_map([], |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let missing = REQUIRED_TRADES_INDEXES
        .iter()
        .filter(|required| !present.iter().any(|actual| actual == **required))
        .copied()
        .collect::<Vec<_>>();
    if !missing.is_empty() {
        return invalid(format!("required trades indexes are missing: {missing:?}"));
    }
    Ok(())
}

fn verify_manifest_wal_binding(
    cache_path: &Path,
    manifest: &CacheV2BuildManifest,
) -> Result<(), BootstrapError> {
    let wal = sidecar_path(cache_path, "-wal");
    let wal_is_nonempty = wal.is_file() && std::fs::metadata(&wal)?.len() != 0;
    let expected = manifest.hashes.get("backup_wal_sha256");
    match (wal_is_nonempty, expected) {
        (true, Some(expected_hash)) => {
            validate_hex_sha256(expected_hash, "hashes.backup_wal_sha256")?;
            let actual = sha256_file(&wal)?;
            if &actual != expected_hash {
                return invalid(format!(
                    "online-backup WAL hash mismatch: manifest {expected_hash}, file {actual}"
                ));
            }
            Ok(())
        }
        (true, None) => invalid(
            "online backup has uncheckpointed WAL frames without hashes.backup_wal_sha256"
                .to_owned(),
        ),
        (false, Some(_)) => invalid(
            "cache build manifest binds a WAL but the online backup has no non-empty WAL"
                .to_owned(),
        ),
        (false, None) => Ok(()),
    }
}

/// SQLite's quick check: a linear-time structural verification (page
/// allocation and coverage, freelist, malformed records, overflow chains,
/// rowid ordering) that fails closed at each lifecycle point. It skips the
/// full `integrity_check`'s per-row index probes, so index-to-row content
/// agreement and UNIQUE validation are not verified here; on Forge's
/// production cache (150 GB, 275 million trades, four trade indexes) one full
/// check exceeded seven hours, which no per-cycle step can afford (#643).
fn quick_check(connection: &Connection, role: &str, path: &Path) -> Result<(), BootstrapError> {
    // Metadata is diagnostic only: a stat failure must not replace the pragma's error.
    let file_size_bytes = std::fs::metadata(path).ok().map(|metadata| metadata.len());
    let started = Instant::now();
    #[cfg(target_os = "linux")]
    let (result, prefetch) = if matches!(
        role,
        "activation_candidate" | "staging_fixed" | "activation_missing_side"
    ) {
        let (result, prefetch) = walk_prefetch::quick_check(connection, path);
        (result, Some(prefetch))
    } else {
        (
            connection.query_row("PRAGMA quick_check", [], |row| row.get::<_, String>(0)),
            None,
        )
    };
    #[cfg(not(target_os = "linux"))]
    let result = connection.query_row("PRAGMA quick_check", [], |row| row.get::<_, String>(0));
    let elapsed_ms = u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX);
    let result = match result {
        Ok(result) if result == "ok" => Ok(()),
        Ok(result) => invalid(format!("SQLite quick_check failed: {result}")),
        Err(error) => Err(error.into()),
    };
    #[cfg(target_os = "linux")]
    if let Some(prefetch) = prefetch {
        if let Some(error) = prefetch.error() {
            tracing::info!(
                role,
                path = %path.display(),
                file_size_bytes,
                elapsed_ms,
                success = result.is_ok(),
                prefetch = prefetch.status(),
                prefetch_error = error,
                "SQLite quick_check completed"
            );
        } else {
            tracing::info!(
                role,
                path = %path.display(),
                file_size_bytes,
                elapsed_ms,
                success = result.is_ok(),
                prefetch = prefetch.status(),
                "SQLite quick_check completed"
            );
        }
    } else {
        tracing::info!(
            role,
            path = %path.display(),
            file_size_bytes,
            elapsed_ms,
            success = result.is_ok(),
            "SQLite quick_check completed"
        );
    }
    #[cfg(not(target_os = "linux"))]
    tracing::info!(
        role,
        path = %path.display(),
        file_size_bytes,
        elapsed_ms,
        success = result.is_ok(),
        "SQLite quick_check completed"
    );
    result
}

fn ensure_lane_a_v2_schema(connection: &Connection) -> Result<(), BootstrapError> {
    let activity_exists: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE name = 'activity_groups_v2')",
        [],
        |row| row.get(0),
    )?;
    connection.execute_batch(V2_SCHEMA)?;
    if !activity_exists {
        connection.execute_batch(ACTIVITY_ID_INDEX_SQL)?;
    }
    // A candidate migrated before these columns existed still has to walk payouts.
    crate::cache::ensure_clob_payout_counts(connection)?;
    verify_activity_identity_index(connection, false)?;
    for (table, column, definition) in [
        (
            "activity_coverage_manifests_v2",
            "collection_identity_json",
            "TEXT NULL",
        ),
        (
            "activity_wallet_coverage_staging_v2",
            "acquisition_json",
            "TEXT NULL",
        ),
        (
            "activity_coverage_manifests_v2",
            "reference_sha256",
            "TEXT NULL",
        ),
        (
            "activity_coverage_manifests_v2",
            "wallet_count",
            "INTEGER NULL",
        ),
        (
            "activity_coverage_manifests_v2",
            "receipt_set_digest",
            "TEXT NULL",
        ),
        (
            "activity_coverage_manifests_v2",
            "aggregate_digest",
            "TEXT NULL",
        ),
        (
            "activity_coverage_manifests_v2",
            "source_row_count",
            "INTEGER NULL",
        ),
        (
            "cache_frozen_payload_verifications",
            "activity_generation",
            "INTEGER NULL",
        ),
        (
            "cache_frozen_payload_verifications",
            "fixed_end_unix",
            "INTEGER NULL",
        ),
        (
            "cache_v2_migration_state",
            "ranker_projection_count",
            "INTEGER NULL",
        ),
        (
            "cache_v2_migration_state",
            "ranker_projection_digest",
            "TEXT NULL",
        ),
        (
            "cache_v2_migration_state",
            "ranker_classifier_version",
            "INTEGER NULL",
        ),
        (
            "cache_v2_migration_state",
            "ranker_projection_inputs_json",
            "TEXT NULL",
        ),
        (
            "cache_v2_migration_state",
            "fresh_collection_json",
            "TEXT NULL",
        ),
        (
            "activity_wallet_coverage_staging_v2",
            "exclusion_reason",
            "TEXT NULL",
        ),
        ("clob_payout_evidence_v2", "end_date_unix", "INTEGER NULL"),
        (
            "clob_payout_evidence_staging_v2",
            "end_date_unix",
            "INTEGER NULL",
        ),
    ] {
        let exists: bool = connection.query_row(
            &format!("SELECT EXISTS(SELECT 1 FROM pragma_table_info('{table}') WHERE name = ?1)"),
            params![column],
            |row| row.get(0),
        )?;
        if !exists {
            connection.execute_batch(&format!(
                "ALTER TABLE {table} ADD COLUMN {column} {definition}"
            ))?;
        }
    }
    Ok(())
}

/// Accept the historical primary-key index too, but never mistake a same-name
/// nonunique, partial, composite, expression, or differently collated index for
/// the global identity constraint. Creation itself is the bulk content proof.
fn verify_activity_identity_index(
    connection: &Connection,
    named: bool,
) -> Result<(), BootstrapError> {
    let valid: bool = connection.query_row(
        "SELECT EXISTS(
            SELECT 1 FROM pragma_index_list('activity_groups_v2') i
            WHERE i.\"unique\" = 1 AND i.partial = 0
              AND (?1 = 0 OR i.name = 'idx_activity_groups_v2_source_trade_id')
              AND (SELECT COUNT(*) FROM pragma_index_xinfo(i.name) WHERE key = 1) = 1
              AND EXISTS(SELECT 1 FROM pragma_index_xinfo(i.name)
                  WHERE key = 1 AND cid >= 0 AND name = 'source_trade_id'
                    AND coll = 'BINARY' AND desc = 0))",
        [named],
        |row| row.get(0),
    )?;
    if !valid {
        return invalid(
            "activity identity requires a full single-column BINARY unique index".to_owned(),
        );
    }
    Ok(())
}

fn checkpoint_truncate(connection: &Connection) -> Result<(), BootstrapError> {
    let journal_mode: String =
        connection.pragma_query_value(None, "journal_mode", |row| row.get(0))?;
    if journal_mode.eq_ignore_ascii_case("wal") {
        let (busy, log, checkpointed): (i64, i64, i64) =
            connection.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| {
                Ok((row.get(0)?, row.get(1)?, row.get(2)?))
            })?;
        if busy != 0 || log != checkpointed {
            return invalid(format!(
                "SQLite checkpoint incomplete: busy={busy}, log={log}, checkpointed={checkpointed}"
            ));
        }
    }
    Ok(())
}

fn open_existing_rw(path: &Path) -> Result<Connection, BootstrapError> {
    let connection = open_root_collector_rw(path)?;
    reject_bulk_root(&connection)?;
    Ok(connection)
}

// Only the explicitly admitted root collector may open the private fence.
fn open_root_collector_rw(path: &Path) -> Result<Connection, BootstrapError> {
    // A canonical absolute path is never read as a SQLite URI (`file:` names).
    let connection = Connection::open_with_flags(
        std::fs::canonicalize(path)?,
        OpenFlags::SQLITE_OPEN_READ_WRITE,
    )?;
    connection.busy_timeout(Duration::from_secs(5))?;
    register_history_authorization(&connection, Arc::new(AtomicBool::new(false)))?;
    Ok(connection)
}

fn open_existing_ro(path: &Path) -> Result<Connection, BootstrapError> {
    let connection = Connection::open_with_flags(
        std::fs::canonicalize(path)?,
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )?;
    reject_bulk_root(&connection)?;
    Ok(connection)
}

fn require_schema(connection: &Connection, expected: i64) -> Result<(), BootstrapError> {
    let found: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    if found == expected {
        Ok(())
    } else {
        invalid(format!(
            "cache schema version is {found}, expected {expected}"
        ))
    }
}

/// Schema of a checkpointed, hash-bound main, read in immutable mode so the
/// validation creates no sidecar beside it. Schema/manifest validation does not
/// certify structural health; restore checks its input explicitly before rename.
fn verified_cache_schema(path: &Path) -> Result<i64, BootstrapError> {
    let connection = open_immutable(path)?;
    let version: i64 = connection.pragma_query_value(None, "user_version", |row| row.get(0))?;
    match version {
        0 | CACHE_SCHEMA_VERSION_V1 => {}
        CACHE_SCHEMA_VERSION_V2 => verify_finalized_v2_manifests(
            &connection,
            ClassifierGeneration::Historical,
            ProjectionDigest::Recompute,
            false,
        )?,
        other => return invalid(format!("prior cache has unsupported schema {other}")),
    }
    connection.close().map_err(|(_, error)| error)?;
    Ok(version)
}

fn require_table(connection: &Connection, table: &str) -> Result<(), BootstrapError> {
    let found: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM sqlite_schema WHERE type = 'table' AND name = ?1)",
        params![table],
        |row| row.get(0),
    )?;
    if found {
        Ok(())
    } else {
        invalid(format!("required cache table {table} is missing"))
    }
}

fn count_rows(connection: &Connection, table: &str) -> Result<i64, BootstrapError> {
    let sql = format!("SELECT COUNT(*) FROM {table}");
    connection
        .query_row(&sql, [], |row| row.get(0))
        .map_err(BootstrapError::from)
}

fn required_max(connection: &Connection, table: &str, column: &str) -> Result<i64, BootstrapError> {
    let sql = format!("SELECT MAX({column}) FROM {table}");
    let value: Option<i64> = connection.query_row(&sql, [], |row| row.get(0))?;
    value.ok_or_else(|| BootstrapError::Invalid {
        message: format!("required manifest table {table} is empty"),
    })
}

enum ClassifierGeneration {
    Current,
    Historical,
}

/// How a finalized cache's stored projection digest is proven.
#[derive(Clone, Copy)]
enum ProjectionDigest<'a> {
    /// Recompute the digest over every projected row and compare.
    Recompute,
    /// The finalization record that hashed exactly these bytes computed or
    /// verified the digest; only the stored summary is compared with it.
    Recorded(&'a CacheFinalStageRecord),
    /// Recompute it from readers on their own connections to this file; the
    /// caller holds the write lock and has written nothing.
    Committed(&'a Path),
    /// An accepted activation installed exactly these bytes after proving their
    /// digest; only the stored summary is checked.
    Installed,
}

/// The finalization record proving an activation candidate's projection digest.
/// Refused unless it is the current format, describes a schema-two cache at the
/// request's side path (also after that file was renamed onto the fixed path),
/// and hashed exactly the expected bytes.
fn final_stage_proof(
    path: Option<&Path>,
    request: &CacheActivationRequest,
) -> Result<Option<CacheFinalStageRecord>, BootstrapError> {
    let Some(path) = path else {
        return Ok(None);
    };
    let record: CacheFinalStageRecord = serde_json::from_slice(&std::fs::read(path)?)?;
    if record.version != FINAL_STAGE_RECORD_VERSION
        || record.schema_version != CACHE_SCHEMA_VERSION_V2
        || record.cache_path != canonical_intended_path(&request.side_path)?
        || record.cache_sha256 != request.expected_side_sha256
    {
        return invalid(format!(
            "final-stage record {} does not describe the activation candidate",
            path.display()
        ));
    }
    Ok(Some(record))
}

fn verify_finalized_v2_manifests(
    connection: &Connection,
    generation: ClassifierGeneration,
    projection: ProjectionDigest<'_>,
    activity_proven: bool,
) -> Result<(), BootstrapError> {
    if required_max(connection, "sealed_generation_manifests", "generation")? != 1 {
        return invalid("installed cache has an invalid sealed generation".to_owned());
    }
    if fresh_collection_record(connection)?.is_some_and(|identity| identity.history_format_three())
    {
        // Candidate bytes are export-bound; outgoing bytes are H0-bound by the caller.
        // Neither path needs the retired spool, backup, or history rows.
        let payout = required_max(
            connection,
            "clob_payout_coverage_manifests_v2",
            "generation",
        )?;
        verify_payout_coverage(connection, payout)?;
        return projection_v3::verify_recorded_state(connection, generation, projection);
    }
    // A legacy identity exists only through a frozen-payload verification row
    // carrying its activity binding; a fresh collection identity needs none.
    let ActivityIdentity {
        generation: activity_generation,
        reference_sha256,
        fixed_end_unix,
        wallets,
    } = activity_identity(connection)?;
    if activity_proven {
        stored_activity_manifest(connection, activity_generation)?
    } else {
        completed_activity_manifest(
            connection,
            activity_generation,
            &reference_sha256,
            fixed_end_unix,
            &wallets,
            None,
        )?
    }
    .ok_or_else(|| BootstrapError::Invalid {
        message: "installed cache has no matching activity manifest".to_owned(),
    })?;
    let payout_generation = required_max(
        connection,
        "clob_payout_coverage_manifests_v2",
        "generation",
    )?;
    verify_payout_coverage(connection, payout_generation)?;
    let state: Option<FinalizedProjectionState> = connection
        .query_row(
            "SELECT phase, ranker_projection_count, ranker_projection_digest,
                    ranker_classifier_version
             FROM cache_v2_migration_state WHERE singleton = 1",
            [],
            |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?)),
        )
        .optional()?;
    let Some((phase, projection_count, projection_digest, classifier_version)) = state else {
        return invalid("installed cache omitted its finalized migration state".to_owned());
    };
    let actual_projection_count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM ranker_entries_v2 WHERE activity_generation = ?1",
        params![to_i64(activity_generation, "activity generation")?],
        |row| row.get(0),
    )?;
    let digest_matches = match projection {
        ProjectionDigest::Recompute => {
            projection_digest.as_deref()
                == Some(ranker_projection_digest(connection, activity_generation)?.as_str())
        }
        ProjectionDigest::Committed(path) => {
            projection_digest.as_deref()
                == Some(projection_digest::compute_committed(path, activity_generation)?.as_str())
        }
        ProjectionDigest::Recorded(record) => {
            let stored = projection_digest
                .as_deref()
                .ok_or_else(|| BootstrapError::Invalid {
                    message: "installed cache omitted its ranker projection digest".to_owned(),
                })?;
            validate_hex_sha256(stored, "stored ranker projection digest")?;
            stored == record.ranker_projection_digest
                && u64::try_from(actual_projection_count).ok()
                    == Some(record.ranker_projection_count)
                && classifier_version == Some(i64::from(record.ranker_classifier_version))
        }
        ProjectionDigest::Installed => {
            let stored = projection_digest
                .as_deref()
                .ok_or_else(|| BootstrapError::Invalid {
                    message: "installed cache omitted its ranker projection digest".to_owned(),
                })?;
            validate_hex_sha256(stored, "stored ranker projection digest")?;
            true
        }
    };
    let classifier_matches = match generation {
        ClassifierGeneration::Current => {
            classifier_version == Some(i64::from(RANKER_CLASSIFIER_VERSION))
        }
        // Classifiers four and five were never published; format-two caches retain classifiers one through three.
        ClassifierGeneration::Historical => matches!(classifier_version, Some(1..=3)),
    };
    let mismatched_rows: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM ranker_entries_v2 WHERE classifier_version IS NOT ?1)",
        params![classifier_version],
        |row| row.get(0),
    )?;
    if phase != "finalized"
        || projection_count != Some(actual_projection_count)
        || !digest_matches
        || !classifier_matches
        || mismatched_rows
    {
        return invalid(
            "installed cache omitted or changed its frozen/activity/ranker proof".to_owned(),
        );
    }
    Ok(())
}

fn verify_payout_coverage(connection: &Connection, generation: i64) -> Result<(), BootstrapError> {
    let (manifest_json, market_count, schema_version, parser_version, committed_count): (
        String,
        i64,
        i64,
        i64,
        Option<i64>,
    ) = connection.query_row(
        "SELECT manifest_json, market_count, schema_version, parser_version, evidence_count
             FROM clob_payout_coverage_manifests_v2 WHERE generation = ?1",
        params![generation],
        |row| {
            Ok((
                row.get(0)?,
                row.get(1)?,
                row.get(2)?,
                row.get(3)?,
                row.get(4)?,
            ))
        },
    )?;
    let manifest: ClobCoverageManifest = serde_json::from_str(&manifest_json)?;
    let rebuilt = ClobCoverageManifest::complete(manifest.generation, manifest.pages.clone())
        .map_err(|error| BootstrapError::Invalid {
            message: format!("CLOB payout coverage manifest is incomplete: {error}"),
        })?;
    if rebuilt != manifest
        || to_i64(manifest.generation, "CLOB payout generation")? != generation
        || manifest.schema_version != CLOB_RESOLUTION_SCHEMA_VERSION
        || manifest.parser_version != CLOB_RESOLUTION_PARSER_VERSION
        || schema_version != i64::from(CLOB_RESOLUTION_SCHEMA_VERSION)
        || parser_version != i64::from(CLOB_RESOLUTION_PARSER_VERSION)
        || to_i64(manifest.counts.markets, "CLOB payout market count")? != market_count
    {
        return invalid(
            "CLOB payout coverage manifest does not match its stored generation".to_owned(),
        );
    }
    // A market the venue returns on two pages is summed twice by the manifest and
    // stored once by the evidence table, so coverage is proven against the rows the
    // commit actually wrote rather than against that sum (#672).
    let Some(committed_count) = committed_count else {
        return invalid(
            "CLOB payout coverage predates committed-evidence accounting; re-run the payout walk"
                .to_owned(),
        );
    };
    // Collapsing repeats can only lower the count, never raise it, and only a walk
    // that saw nothing may commit nothing.
    if committed_count < 0
        || committed_count > market_count
        || (committed_count == 0 && market_count > 0)
    {
        return invalid(format!(
            "CLOB payout coverage committed an impossible row count: committed={committed_count}, manifest={market_count}"
        ));
    }
    let evidence_count: i64 = connection.query_row(
        "SELECT COUNT(*) FROM clob_payout_evidence_v2 WHERE coverage_generation = ?1",
        params![generation],
        |row| row.get(0),
    )?;
    if evidence_count != committed_count {
        return invalid(format!(
            "CLOB payout coverage is incomplete: committed={committed_count}, evidence={evidence_count}"
        ));
    }
    Ok(())
}

fn require_regular_file(path: &Path, label: &str) -> Result<(), BootstrapError> {
    let metadata = std::fs::symlink_metadata(path)?;
    if metadata.file_type().is_file() && !metadata.file_type().is_symlink() {
        Ok(())
    } else {
        invalid(format!(
            "{label} is not a regular non-symlink file: {}",
            path.display()
        ))
    }
}

fn validate_wallet_hex(wallet: &str) -> Result<(), BootstrapError> {
    if wallet.len() == 42
        && wallet.starts_with("0x")
        && wallet[2..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(())
    } else {
        invalid(format!(
            "frozen payload has non-canonical wallet {wallet:?}"
        ))
    }
}

fn validate_hex_sha256(value: &str, field: &str) -> Result<(), BootstrapError> {
    if value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(())
    } else {
        invalid(format!(
            "{field} must be 64 lowercase hexadecimal characters"
        ))
    }
}

fn validate_g2_id(value: &str) -> Result<(), BootstrapError> {
    if value.len() == 67
        && value.starts_with("g2:")
        && value[3..]
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(())
    } else {
        invalid(format!(
            "non-canonical version-two activity identity {value:?}"
        ))
    }
}

fn canonical_json(value: &(impl Serialize + ?Sized)) -> Result<String, BootstrapError> {
    serde_json::to_string(value).map_err(BootstrapError::from)
}

// `publish_key` is owned by Python's `json.dumps(sort_keys=True, separators=(",", ":"))`.
// Serde and Python choose different display forms for otherwise-equal JSON floats around
// the scientific-notation thresholds. Reproduce Python's spelling from serde_json's exact
// decimal rendering instead of parsing financial values into Rust floating point.
fn python_canonical_json(value: &Value) -> Result<String, BootstrapError> {
    fn append(value: &Value, output: &mut String) -> Result<(), BootstrapError> {
        match value {
            Value::Null => output.push_str("null"),
            Value::Bool(value) => output.push_str(if *value { "true" } else { "false" }),
            Value::Number(value) => output.push_str(&python_json_number(value)?),
            Value::String(value) => output.push_str(&serde_json::to_string(value)?),
            Value::Array(values) => {
                output.push('[');
                for (index, value) in values.iter().enumerate() {
                    if index != 0 {
                        output.push(',');
                    }
                    append(value, output)?;
                }
                output.push(']');
            }
            Value::Object(values) => {
                let mut keys = values.keys().collect::<Vec<_>>();
                keys.sort_unstable();
                output.push('{');
                for (index, key) in keys.into_iter().enumerate() {
                    if index != 0 {
                        output.push(',');
                    }
                    output.push_str(&serde_json::to_string(key)?);
                    output.push(':');
                    append(&values[key], output)?;
                }
                output.push('}');
            }
        }
        Ok(())
    }

    let mut output = String::new();
    append(value, &mut output)?;
    Ok(output)
}

fn python_json_number(value: &serde_json::Number) -> Result<String, BootstrapError> {
    let rendered = value.to_string();
    if value.is_i64() || value.is_u64() {
        return Ok(rendered);
    }
    if let Some((mantissa, exponent)) = rendered.split_once('e') {
        let (sign, digits) = exponent.strip_prefix('-').map_or_else(
            || ('+', exponent.strip_prefix('+').unwrap_or(exponent)),
            |v| ('-', v),
        );
        let digits = digits.trim_start_matches('0');
        let digits = if digits.is_empty() { "0" } else { digits };
        return Ok(format!("{mantissa}e{sign}{digits:0>2}"));
    }

    let (sign, magnitude) = rendered
        .strip_prefix('-')
        .map_or(("", rendered.as_str()), |value| ("-", value));
    let Some(fraction) = magnitude.strip_prefix("0.") else {
        return Ok(rendered);
    };
    let Some(first_nonzero) = fraction.find(|character| character != '0') else {
        return Ok(rendered);
    };
    let exponent_magnitude =
        first_nonzero
            .checked_add(1)
            .ok_or_else(|| BootstrapError::Invalid {
                message: "publication request number exponent overflow".to_owned(),
            })?;
    if exponent_magnitude <= 4 {
        return Ok(rendered);
    }
    let digits = &fraction[first_nonzero..];
    let (first, remainder) = digits.split_at(1);
    let mantissa = if remainder.is_empty() {
        first.to_owned()
    } else {
        format!("{first}.{remainder}")
    };
    Ok(format!("{sign}{mantissa}e-{exponent_magnitude:0>2}"))
}

fn sha256_bytes(bytes: &[u8]) -> String {
    format!("{:x}", Sha256::digest(bytes))
}

pub fn sha256_file(path: &Path) -> Result<String, BootstrapError> {
    let mut file = File::open(path)?;
    let mut digest = Sha256::new();
    std::io::copy(&mut file, &mut digest)?;
    Ok(format!("{:x}", digest.finalize()))
}

fn hours_to_seconds(hours: u64) -> Result<i64, BootstrapError> {
    let seconds = hours
        .checked_mul(3_600)
        .ok_or_else(|| BootstrapError::Invalid {
            message: "hour bound overflow".to_owned(),
        })?;
    i64::try_from(seconds).map_err(|_| BootstrapError::Invalid {
        message: "hour bound exceeds i64".to_owned(),
    })
}

fn to_i64(value: u64, field: &str) -> Result<i64, BootstrapError> {
    i64::try_from(value).map_err(|_| BootstrapError::Invalid {
        message: format!("{field} exceeds SQLite integer range"),
    })
}

fn to_u64(value: i64, field: &str) -> Result<u64, BootstrapError> {
    u64::try_from(value).map_err(|_| BootstrapError::Invalid {
        message: format!("{field} is negative"),
    })
}

fn sync_file_and_parent(path: &Path) -> Result<(), BootstrapError> {
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(path)?
        .sync_all()?;
    sync_parent(path)
}

fn sync_parent(path: &Path) -> Result<(), BootstrapError> {
    let parent = path
        .parent()
        .filter(|value| !value.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    File::open(parent)?.sync_all()?;
    Ok(())
}

/// The temporary file [`atomic_write_json`] renames onto `path`.
fn atomic_write_temp_path(path: &Path) -> PathBuf {
    let parent = path
        .parent()
        .filter(|value| !value.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    parent.join(format!(
        ".{}.{}.tmp",
        path.file_name()
            .and_then(|name| name.to_str())
            .unwrap_or("stage"),
        std::process::id()
    ))
}

pub(crate) fn atomic_write_json(path: &Path, value: &impl Serialize) -> Result<(), BootstrapError> {
    let parent = path
        .parent()
        .filter(|value| !value.as_os_str().is_empty())
        .unwrap_or(Path::new("."));
    std::fs::create_dir_all(parent)?;
    let temp = atomic_write_temp_path(path);
    let rendered = serde_json::to_vec_pretty(value)?;
    let mut file = OpenOptions::new()
        .create_new(true)
        .write(true)
        .open(&temp)?;
    file.write_all(&rendered)?;
    file.write_all(b"\n")?;
    file.sync_all()?;
    std::fs::rename(&temp, path).map_err(map_rename_error)?;
    sync_parent(path)
}

fn pending_path_for(target: &Path) -> PathBuf {
    sidecar_path(target, ".pending")
}

fn sidecar_path(path: &Path, suffix: &str) -> PathBuf {
    let mut value = path.as_os_str().to_owned();
    value.push(suffix);
    PathBuf::from(value)
}

fn reject_nonempty_sidecars(path: &Path) -> Result<(), BootstrapError> {
    let wal = sidecar_path(path, "-wal");
    if wal.is_file() && std::fs::metadata(&wal)?.len() != 0 {
        return invalid(format!("non-empty SQLite WAL remains: {}", wal.display()));
    }
    if wal.exists() {
        std::fs::remove_file(wal)?;
    }
    // SQLite's shared-memory index has a fixed non-zero allocation even after
    // TRUNCATE checkpoints. Once every connection is closed and WAL is empty,
    // it contains no durable state and must be removed, not installed.
    let shared_memory = sidecar_path(path, "-shm");
    if shared_memory.exists() {
        std::fs::remove_file(shared_memory)?;
    }
    Ok(())
}

/// Read-only readers of a finalized cache (the ranking scripts) leave SQLite's
/// shared-memory index and an empty WAL, which only a last closing writer removes.
/// The caller holds `path`'s mutation lock, so no writer can add frames: with none,
/// a writer's open and close lets SQLite remove both. A WAL with frames, or a
/// reader still holding the file, leaves them for the strict checks to refuse.
fn release_reader_sidecars(path: &Path) -> Result<(), BootstrapError> {
    let wal = sidecar_path(path, "-wal");
    let frames = wal.is_file() && std::fs::metadata(&wal)?.len() != 0;
    if path.exists() && !frames && (wal.exists() || sidecar_path(path, "-shm").exists()) {
        drop(open_immutable(path)?);
        open_existing_rw(path)?
            .close()
            .map_err(|(_, error)| error)?;
    }
    Ok(())
}

fn reject_nonempty_activation_sidecars(path: &Path) -> Result<(), BootstrapError> {
    for suffix in ["-wal", "-shm"] {
        let sidecar = sidecar_path(path, suffix);
        if sidecar.exists() && std::fs::metadata(&sidecar)?.len() != 0 {
            return invalid(format!(
                "non-empty SQLite activation sidecar remains: {}",
                sidecar.display()
            ));
        }
    }
    Ok(())
}

fn remove_sidecars(path: &Path) -> Result<(), BootstrapError> {
    for suffix in ["-wal", "-shm"] {
        let sidecar = sidecar_path(path, suffix);
        match std::fs::remove_file(&sidecar) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn preserve_main_and_sidecars(
    source: &Path,
    target: &Path,
    expected_main_sha256: &str,
) -> Result<(), BootstrapError> {
    if target.exists() {
        return invalid(format!(
            "immutable backup target exists: {}",
            target.display()
        ));
    }
    copy_file_atomic_verified(source, target, Some(expected_main_sha256))?;
    for suffix in ["-wal", "-shm"] {
        let source_sidecar = sidecar_path(source, suffix);
        if source_sidecar.exists() {
            let target_sidecar = sidecar_path(target, suffix);
            copy_file_atomic(&source_sidecar, &target_sidecar)?;
        }
    }
    sync_parent(target)
}

fn copy_file_atomic(source: &Path, target: &Path) -> Result<(), BootstrapError> {
    copy_file_atomic_verified(source, target, None)
}

/// Copy through a private `.pending` file, synchronize it, optionally require
/// its bytes to hash to `expected_sha256` before it is renamed into place, then
/// synchronize the parent directory.
fn copy_file_atomic_verified(
    source: &Path,
    target: &Path,
    expected_sha256: Option<&str>,
) -> Result<(), BootstrapError> {
    let pending = clear_pending(source, target)?;
    std::fs::copy(source, &pending)?;
    OpenOptions::new()
        .read(true)
        .write(true)
        .open(&pending)?
        .sync_all()?;
    adopt_pending(&pending, target, expected_sha256)
}

/// The verified copy's first half for staging, which also needs the source
/// digest: one read both copies and hashes the source.
fn copy_to_pending(source: &Path, target: &Path) -> Result<(PathBuf, String), BootstrapError> {
    let pending = clear_pending(source, target)?;
    let mut input = File::open(source)?;
    let mut output = File::create(&pending)?;
    std::fs::set_permissions(&pending, std::fs::metadata(source)?.permissions())?;
    let mut digest = Sha256::new();
    let mut buffer = [0_u8; 65_536];
    loop {
        let read = input.read(&mut buffer)?;
        if read == 0 {
            break;
        }
        output.write_all(&buffer[..read])?;
        digest.update(&buffer[..read]);
    }
    output.sync_all()?;
    Ok((pending, format!("{:x}", digest.finalize())))
}

fn clear_pending(source: &Path, target: &Path) -> Result<PathBuf, BootstrapError> {
    let pending = pending_path_for(target);
    match std::fs::remove_file(&pending) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    tracing::info!(source = %source.display(), target = %target.display(), "cache whole-file copy");
    Ok(pending)
}

fn adopt_pending(
    pending: &Path,
    target: &Path,
    expected_sha256: Option<&str>,
) -> Result<(), BootstrapError> {
    if let Some(expected) = expected_sha256 {
        let actual = sha256_file(pending)?;
        if actual != expected {
            std::fs::remove_file(pending)?;
            return invalid(format!(
                "staged copy hash mismatch: {} is {actual}, source is {expected}",
                pending.display()
            ));
        }
    }
    std::fs::rename(pending, target).map_err(map_rename_error)?;
    sync_parent(target)
}

fn require_same_device(first: &Path, second: &Path, third: &Path) -> Result<(), BootstrapError> {
    let device = device_for_existing_or_parent(first)?;
    for path in [second, third] {
        let other = device_for_existing_or_parent(path)?;
        if other != device {
            return invalid(format!(
                "atomic rename refused across devices: {} is device {other}, expected {device}",
                path.display()
            ));
        }
    }
    Ok(())
}

#[cfg(unix)]
fn device_for_existing_or_parent(path: &Path) -> Result<u64, BootstrapError> {
    use std::os::unix::fs::MetadataExt as _;
    let metadata = if path.exists() {
        std::fs::metadata(path)?
    } else {
        let parent = path
            .parent()
            .filter(|value| !value.as_os_str().is_empty())
            .unwrap_or(Path::new("."));
        std::fs::metadata(parent)?
    };
    Ok(metadata.dev())
}

#[cfg(not(unix))]
fn device_for_existing_or_parent(_path: &Path) -> Result<u64, BootstrapError> {
    Ok(0)
}

fn map_rename_error(error: std::io::Error) -> BootstrapError {
    if error.raw_os_error() == Some(18) {
        BootstrapError::Invalid {
            message: "atomic rename refused across devices".to_owned(),
        }
    } else {
        BootstrapError::Io(error)
    }
}

fn invalid<T>(message: String) -> Result<T, BootstrapError> {
    Err(BootstrapError::Invalid { message })
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod publication_json_tests {
    use super::{
        RANKER_PROJECTION_BELOW_SQL, RANKER_PROJECTION_DIGEST_SQL, RANKER_PROJECTION_FROM_SQL,
        RANKER_PROJECTION_RANGE_SQL, ensure_lane_a_v2_schema, pending_path_for,
        preserve_main_and_sidecars, python_canonical_json,
    };

    #[test]
    fn projection_digest_looks_up_activity_by_projected_key_with_stale_statistics() {
        for with_condition_index in [false, true] {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join("cache.db");
            drop(crate::cache::WalletCache::open(&path).unwrap());
            let connection = rusqlite::Connection::open(&path).unwrap();
            ensure_lane_a_v2_schema(&connection).unwrap();
            if with_condition_index {
                connection
                    .execute_batch(
                        "CREATE INDEX idx_activity_groups_v2_condition
                         ON activity_groups_v2(condition_id, outcome_id, source_time_unix);",
                    )
                    .unwrap();
            }
            // Cardinalities can outlive the prior's projection after a fresh
            // collection. With ordinary inner joins these statistics let SQLite
            // walk payout markets and their activity before checking the projection,
            // especially when a legacy cache retains the condition index.
            connection
                .execute_batch(
                    "ANALYZE;
             DELETE FROM sqlite_stat1;
             INSERT INTO sqlite_stat1(tbl, idx, stat) VALUES
               ('ranker_entries_v2', 'sqlite_autoindex_ranker_entries_v2_1', '1000000 1'),
               ('activity_groups_v2', 'idx_activity_groups_v2_source_trade_id', '100 1'),
               ('clob_payout_evidence_v2', 'sqlite_autoindex_clob_payout_evidence_v2_1', '10 1');
             ANALYZE sqlite_schema;",
                )
                .unwrap();
            let plan = connection
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN {RANKER_PROJECTION_DIGEST_SQL}"
                ))
                .unwrap()
                .query_map([7], |row| row.get::<_, String>(3))
                .unwrap()
                .collect::<Result<Vec<_>, _>>()
                .unwrap();
            assert!(plan[0].starts_with("SCAN ranker"), "{plan:?}");
            assert!(
                plan.iter().any(|step| step.starts_with("SEARCH groups_v2")
                    && step.contains("(source_trade_id=?)")),
                "activity reads must be keyed by projection rows: {plan:?}"
            );
            assert!(
                !plan.iter().any(|step| step.starts_with("SCAN groups_v2")),
                "{plan:?}"
            );
            // A committed digest's key ranges are range searches of the
            // projection's key, with the same keyed activity reads.
            for (sql, bound) in [
                (
                    RANKER_PROJECTION_RANGE_SQL,
                    "(source_trade_id>? AND source_trade_id<?)",
                ),
                (RANKER_PROJECTION_BELOW_SQL, "(source_trade_id<?)"),
                (RANKER_PROJECTION_FROM_SQL, "(source_trade_id>?)"),
            ] {
                let mut statement = connection
                    .prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
                    .unwrap();
                let parameters: Vec<rusqlite::types::Value> = [
                    rusqlite::types::Value::Integer(7),
                    rusqlite::types::Value::Text("g2:001".to_owned()),
                    rusqlite::types::Value::Text("g2:002".to_owned()),
                ]
                .into_iter()
                .take(statement.parameter_count())
                .collect();
                let plan = statement
                    .query_map(rusqlite::params_from_iter(parameters), |row| {
                        row.get::<_, String>(3)
                    })
                    .unwrap()
                    .collect::<Result<Vec<_>, _>>()
                    .unwrap();
                assert!(
                    plan[0].starts_with("SEARCH ranker") && plan[0].contains(bound),
                    "{plan:?}"
                );
                assert!(
                    plan.iter().any(|step| step.starts_with("SEARCH groups_v2")
                        && step.contains("(source_trade_id=?)")),
                    "{plan:?}"
                );
                assert!(
                    !plan.iter().any(|step| step.contains("TEMP B-TREE")),
                    "{plan:?}"
                );
            }
        }
    }

    #[test]
    fn backup_hash_mismatch_never_adopts_target_or_retains_pending_copy() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.db");
        let target = dir.path().join("prior.db");
        std::fs::write(&source, b"source bytes").unwrap();
        std::fs::write(pending_path_for(&target), b"interrupted copy").unwrap();
        let error = preserve_main_and_sidecars(&source, &target, &"0".repeat(64)).unwrap_err();
        assert!(error.to_string().contains("staged copy hash mismatch"));
        assert!(!target.exists());
        assert!(!pending_path_for(&target).exists());
        assert_eq!(std::fs::read(&source).unwrap(), b"source bytes");
    }

    #[test]
    fn matches_python_json_float_spelling_at_scientific_thresholds() {
        let value = serde_json::json!({
            "integer": 1,
            "large": 1e16,
            "ordinary": 0.0001,
            "small": 1.23e-5,
            "whole_float": 1.0,
        });
        assert_eq!(
            python_canonical_json(&value).unwrap(),
            r#"{"integer":1,"large":1e+16,"ordinary":0.0001,"small":1.23e-05,"whole_float":1.0}"#
        );
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "a broken fixture must fail its test")]
mod activity_fixtures {
    use pe_core_types::{ReceivedAt, SourceId, SourceTimestamp, WalletAddress};
    use pe_source_polymarket_public::{
        ActivityParseContext, ActivityTransport, aggregate_activity_rows, parse_activity_response,
    };
    use rusqlite::Connection;
    use serde_json::json;
    use time::OffsetDateTime;

    use super::{
        ActivityAggregate, ActivityWalletReceiptProof, V2_SCHEMA, aggregate_digest,
        insert_activity_aggregate_mode,
    };

    pub(super) const GENERATION: i64 = 1;
    pub(super) const FIRST_SECOND: i64 = 1_788_000_000;

    pub(super) fn wallet_hex(index: u8) -> String {
        format!("0x{}", format!("{index:02x}").repeat(20))
    }

    fn built(wallet: &str, count: usize, second: impl Fn(usize) -> i64) -> Vec<ActivityAggregate> {
        if count == 0 {
            return Vec::new();
        }
        let rows = (0..count)
            .map(|index| {
                json!({
                    "proxyWallet": wallet,
                    "timestamp": second(index),
                    "conditionId": format!("0xcondition{index}"),
                    "type": "TRADE",
                    "size": format!("1.{:06}", index % 1_000_000),
                    "usdcSize": format!("0.{:06}", index % 1_000_000),
                    "transactionHash": format!("0xtransaction{index}"),
                    "price": "0.5",
                    "asset": "123",
                    "side": if index % 2 == 0 { "BUY" } else { "SELL" },
                    "outcomeIndex": 0,
                    "outcome": "Yes",
                })
            })
            .collect::<Vec<_>>();
        let parsed = parse_activity_response(
            &serde_json::to_vec(&rows).unwrap(),
            WalletAddress::from_hex(wallet).unwrap(),
            &ActivityParseContext {
                source_id: SourceId("polymarket-data-api".to_owned()),
                observed_at: SourceTimestamp(
                    OffsetDateTime::from_unix_timestamp(FIRST_SECOND + 10_000_000).unwrap(),
                ),
                received_at: ReceivedAt(
                    OffsetDateTime::from_unix_timestamp(FIRST_SECOND + 10_000_001).unwrap(),
                ),
                transport: ActivityTransport::Rest,
            },
        )
        .unwrap()
        .rows;
        aggregate_activity_rows(&parsed).unwrap()
    }

    pub(super) fn built_aggregates(wallet: &str, count: usize) -> Vec<ActivityAggregate> {
        built(wallet, count, |index| {
            FIRST_SECOND + i64::try_from(index).unwrap()
        })
    }

    /// Every row shares one second, so stored order falls to the identity and
    /// equal seconds necessarily straddle a batch boundary.
    pub(super) fn same_second_aggregates(wallet: &str, count: usize) -> Vec<ActivityAggregate> {
        built(wallet, count, |_| FIRST_SECOND)
    }

    pub(super) fn seed(
        connection: &mut Connection,
        wallet: &str,
        aggregates: &[ActivityAggregate],
    ) {
        let transaction = connection.transaction().unwrap();
        for aggregate in aggregates {
            insert_activity_aggregate_mode(&transaction, GENERATION, wallet, aggregate, true)
                .unwrap();
        }
        transaction.commit().unwrap();
    }

    pub(super) fn seeded(sizes: &[usize]) -> (Connection, Vec<String>) {
        let mut connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(V2_SCHEMA).unwrap();
        let wallets = (0..sizes.len())
            .map(|index| wallet_hex(u8::try_from(index).unwrap()))
            .collect::<Vec<_>>();
        for (wallet, size) in wallets.iter().zip(sizes) {
            seed(&mut connection, wallet, &built_aggregates(wallet, *size));
        }
        (connection, wallets)
    }

    /// A receipt that agrees with `aggregates` and certifies history through
    /// `fixed_end_unix`.
    pub(super) fn complete_receipt(
        wallet: &str,
        aggregates: &[ActivityAggregate],
        fixed_end_unix: i64,
    ) -> ActivityWalletReceiptProof {
        let digest = aggregate_digest(aggregates).unwrap();
        let source_rows: u64 = aggregates.iter().map(|aggregate| aggregate.row_count).sum();
        serde_json::from_value(json!({
            "wallet_hex": wallet,
            "pages": [],
            "ordered_aggregate_digest": digest,
            "source_row_count": source_rows,
            "aggregate_count": aggregates.len(),
            "schema_version": 2,
            "parser_version": 2,
            "acquisition": {
                "version": 2,
                "mode": "full",
                "start_exclusive": 0,
                "fixed_end_unix": fixed_end_unix,
                "aggregation_status": "complete",
                "fetched_aggregate_digest": digest,
                "fetched_aggregate_count": aggregates.len(),
                "fetched_source_row_count": source_rows,
                "read_sha256": "0".repeat(64),
                "predecessor": null,
                "disposition": "complete",
                "exclusion_reason": null
            }
        }))
        .unwrap()
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "a broken fixture must fail its test")]
mod wallet_commitment_tests {
    use super::activity_fixtures::{FIRST_SECOND, built_aggregates, complete_receipt, wallet_hex};
    use super::*;

    fn feed(
        receipt: &ActivityWalletReceiptProof,
        aggregates: &[ActivityAggregate],
    ) -> Result<u64, BootstrapError> {
        let mut generation = JsonArrayDigest::new();
        let mut commitments = WalletCommitments::new(receipt, &mut generation);
        for aggregate in aggregates {
            commitments.push(
                aggregate,
                Some(canonical_json(aggregate).unwrap().as_bytes()),
            );
        }
        commitments.finish()
    }

    #[test]
    fn a_receipt_that_disagrees_is_reported_before_a_row_outside_the_window() {
        let wallet = wallet_hex(0);
        let aggregates = built_aggregates(&wallet, 4);
        // The certified window excludes the last row, and the receipt disagrees;
        // the receipt comparison owns the failure, as a whole-slice pass does.
        let mut receipt = complete_receipt(&wallet, &aggregates, FIRST_SECOND + 2);
        receipt.ordered_aggregate_digest = "0".repeat(64);
        let error = feed(&receipt, &aggregates).unwrap_err().to_string();
        assert!(
            error.contains("activity receipt aggregate mismatch"),
            "reported {error}"
        );
    }

    #[test]
    fn a_row_outside_the_window_fails_a_receipt_that_agrees() {
        let wallet = wallet_hex(0);
        let aggregates = built_aggregates(&wallet, 4);
        let receipt = complete_receipt(&wallet, &aggregates, FIRST_SECOND + 2);
        let error = feed(&receipt, &aggregates).unwrap_err().to_string();
        assert!(
            error.contains("complete activity row outside certified history"),
            "reported {error}"
        );
    }

    #[test]
    fn an_unserializable_row_is_reported_before_the_receipt_comparison() {
        let wallet = wallet_hex(0);
        let aggregates = built_aggregates(&wallet, 4);
        // The receipt disagrees too; serialization came first in the phased read.
        let mut receipt = complete_receipt(&wallet, &aggregates, FIRST_SECOND + 100);
        receipt.ordered_aggregate_digest = "0".repeat(64);
        let mut generation = JsonArrayDigest::new();
        let mut commitments = WalletCommitments::new(&receipt, &mut generation);
        for aggregate in &aggregates {
            commitments.push(aggregate, None);
        }
        commitments.hold(Some(BootstrapError::Invalid {
            message: "row is not serializable".to_owned(),
        }));
        let error = commitments.finish().unwrap_err().to_string();
        assert!(
            error.contains("row is not serializable"),
            "reported {error}"
        );
    }

    #[test]
    fn a_count_overflow_is_reported_before_an_unserializable_row() {
        let wallet = wallet_hex(0);
        let mut aggregates = built_aggregates(&wallet, 3);
        let receipt = complete_receipt(&wallet, &aggregates, FIRST_SECOND + 100);
        aggregates[0].row_count = u64::MAX;
        aggregates[1].row_count = u64::MAX;
        let mut generation = JsonArrayDigest::new();
        let mut commitments = WalletCommitments::new(&receipt, &mut generation);
        for aggregate in &aggregates {
            commitments.push(aggregate, None);
        }
        commitments.hold(Some(BootstrapError::Invalid {
            message: "row is not serializable".to_owned(),
        }));
        let error = commitments.finish().unwrap_err().to_string();
        assert!(
            error.contains("activity count overflow"),
            "reported {error}"
        );
    }

    #[test]
    fn an_agreeing_wallet_reports_its_source_rows() {
        let wallet = wallet_hex(0);
        let aggregates = built_aggregates(&wallet, 4);
        let receipt = complete_receipt(&wallet, &aggregates, FIRST_SECOND + 100);
        let expected: u64 = aggregates.iter().map(|aggregate| aggregate.row_count).sum();
        assert_eq!(feed(&receipt, &aggregates).unwrap(), expected);
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "a broken fixture must fail its test")]
mod distinct_wallet_tests {
    use std::collections::BTreeSet;

    use rusqlite::Connection;
    use tempfile::TempDir;

    use super::{V2_SCHEMA, distinct_wallets};

    /// Both real tables with their wallet-led indexes: the schema-one opener
    /// creates `trades`, sealing renames it, the schema-two owner adds the
    /// activity table.
    fn both_tables() -> (TempDir, Connection) {
        let dir = TempDir::new().unwrap();
        let path = dir.path().join("cache.db");
        drop(crate::cache::WalletCache::open(&path).unwrap());
        let connection = Connection::open(&path).unwrap();
        connection.execute_batch(V2_SCHEMA).unwrap();
        connection
            .execute_batch("ALTER TABLE trades RENAME TO trades_v1_sealed")
            .unwrap();
        (dir, connection)
    }

    const TABLES: [(&str, &str); 2] = [
        (
            "activity_groups_v2",
            "INSERT INTO activity_groups_v2 (source_trade_id, coverage_generation,
                 semantic_revision, components_json, wallet_hex, transaction_hash,
                 activity_type, row_count, share_amount_str, price_weighted_share_amount_str,
                 source_usdc_amount_str, source_time_unix, is_combo, schema_version,
                 parser_version)
             VALUES ('g2:' || ?1, 1, 'r', '{}', ?2, 't', 'TRADE', 1, '1', '1', '1', ?1, 0, 2, 2)",
        ),
        (
            "trades_v1_sealed",
            "INSERT INTO trades_v1_sealed (source_trade_id, wallet_hex, market_id, outcome_id,
                 side, price_str, contracts, timestamp_unix)
             VALUES ('t' || ?1, ?2, 'm', 0, 'buy', '0.5', 1, ?1)",
        ),
    ];

    fn insert(connection: &Connection, sql: &str, wallet: &str, ordinal: usize) {
        connection
            .execute(sql, rusqlite::params![ordinal as i64, wallet])
            .unwrap();
    }

    #[test]
    fn seeking_matches_distinct_on_both_tables_for_every_key_shape() {
        // Duplicates, adjacent keys, both cases, the empty string and non-hex
        // text: each is a distinct stored value under the index's BINARY order.
        let keys = [
            "0xaaaa", "0xaaaa", "0xaaab", "0xAAAB", "", "zz", "0xaaaa0", "0x",
        ];
        for (table, sql) in TABLES {
            let (_dir, connection) = both_tables();
            assert!(distinct_wallets(&connection, table).unwrap().is_empty());
            insert(&connection, sql, "0xaaaa", 0);
            assert_eq!(
                distinct_wallets(&connection, table).unwrap(),
                BTreeSet::from(["0xaaaa".to_owned()])
            );
            for (ordinal, key) in keys.iter().enumerate() {
                insert(&connection, sql, key, ordinal + 1);
            }
            let expected: BTreeSet<String> = connection
                .prepare(&format!("SELECT DISTINCT wallet_hex FROM {table}"))
                .unwrap()
                .query_map([], |row| row.get(0))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert_eq!(expected.len(), 7, "{expected:?}");
            assert_eq!(distinct_wallets(&connection, table).unwrap(), expected);
            let plan: Vec<String> = connection
                .prepare(&format!(
                    "EXPLAIN QUERY PLAN SELECT wallet_hex FROM {table}
                     WHERE wallet_hex > 'x' ORDER BY wallet_hex LIMIT 1"
                ))
                .unwrap()
                .query_map([], |row| row.get(3))
                .unwrap()
                .collect::<Result<_, _>>()
                .unwrap();
            assert!(
                plan.iter()
                    .any(|step| step.starts_with("SEARCH") && step.contains("COVERING INDEX")),
                "{table}: {plan:?}"
            );
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod relock_tests {
    use super::{open_immutable, relock_unchanged, stage_cache_cycle_v2};
    use rusqlite::{Connection, TransactionBehavior};
    use sha2::{Digest, Sha256};

    #[test]
    fn another_connections_commit_is_refused_and_the_own_commit_is_not() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("cache.db");
        let mut own = Connection::open(&path).unwrap();
        own.execute_batch("PRAGMA journal_mode = WAL; CREATE TABLE t(x);")
            .unwrap();
        let other = Connection::open(&path).unwrap();
        for interleaved in [false, true] {
            let transaction = own
                .transaction_with_behavior(TransactionBehavior::Immediate)
                .unwrap();
            transaction.execute("INSERT INTO t VALUES (1)", []).unwrap();
            let baseline: i64 = transaction
                .pragma_query_value(None, "data_version", |row| row.get(0))
                .unwrap();
            transaction.commit().unwrap();
            if interleaved {
                other.execute("INSERT INTO t VALUES (2)", []).unwrap();
            }
            let relocked = relock_unchanged(&mut own, baseline);
            assert_eq!(relocked.is_err(), interleaved);
        }
    }
    #[test]
    fn discovery_spool_immutable_read_does_not_block_staging_checkpoint() {
        let dir = tempfile::tempdir().unwrap();
        let fixed = dir.path().join("fixed.db");
        let cache = crate::cache::WalletCache::open(&fixed).unwrap();
        cache.raw_conn_for_test().execute_batch("INSERT INTO meta VALUES ('participant_discovery_coverage','main file'); PRAGMA wal_checkpoint(TRUNCATE); PRAGMA wal_autocheckpoint=0; UPDATE meta SET value='WAL frame' WHERE key='participant_discovery_coverage';").unwrap();
        let immutable = open_immutable(&fixed).unwrap();
        let mut read = immutable.prepare("SELECT value FROM meta").unwrap();
        let mut rows = read.query([]).unwrap();
        assert_eq!(
            rows.next().unwrap().unwrap().get::<_, String>(0).unwrap(),
            "main file"
        );
        let report = stage_cache_cycle_v2(
            &fixed,
            &dir.path().join("prior.db"),
            &dir.path().join("side.db"),
            Some(&dir.path().join("build.json")),
            None,
        )
        .unwrap();
        let bytes = std::fs::read(&fixed).unwrap();
        assert_eq!(
            report.prior_sha256,
            Some(format!("{:x}", Sha256::digest(bytes)))
        );
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod quiet_identity_tests {
    use super::*;

    // PASS: versions 1–5 round-trip with authentic digests and invalid deferral
    // shapes are rejected; FAIL: an invalid list, constant or root is accepted.
    #[test]
    fn fresh_identity_versions_and_deferral_contract() {
        let wallet = format!("0x{}", "11".repeat(20));
        let other = format!("0x{}", "22".repeat(20));
        let wallets = vec![wallet.clone(), other.clone()];
        let v1 = serde_json::json!({"version":1,"generation":1,"fixed_end_unix":100,
            "wallets":wallets,"digest":fresh_collection_digest(1,100,&wallets).unwrap()});
        assert_eq!(decode_fresh_identity(&v1.to_string()).unwrap().version, 1);
        let root = FreshCollectionIdentity::new(
            1,
            100,
            wallets.clone(),
            None,
            wallets.clone(),
            Vec::new(),
            Vec::new(),
            aggregate_digest(&[]).unwrap(),
        )
        .unwrap();
        assert_eq!(
            decode_fresh_identity(&canonical_json(&root).unwrap()).unwrap(),
            root
        );
        let manifest = ActivityCoverageManifestV2 {
            generation: 1,
            reference_sha256: root.digest.clone(),
            wallet_count: 2,
            receipt_set_digest: "a".repeat(64),
            aggregate_digest: "b".repeat(64),
            source_row_count: 0,
            group_count: 0,
            source_bounds: Value::Null,
            cursors: incremental::receipt_marker_v2(),
            page_hashes: Vec::new(),
            completed_at_unix: 101,
            schema_version: 2,
            parser_version: 2,
        };
        let v5 = FreshCollectionIdentity::new(
            2,
            200,
            wallets.clone(),
            Some((&root, &manifest)),
            Vec::new(),
            wallets.clone(),
            Vec::new(),
            aggregate_digest(&[]).unwrap(),
        )
        .unwrap();
        assert_eq!(v5.version, 5);
        assert_eq!(v5.acquisition_version(), 4);
        assert_eq!(v5.classifier_version().unwrap(), 7);
        let mut v4 = v5.clone();
        v4.version = 4;
        let mut value = serde_json::to_value(&v4).unwrap();
        value.as_object_mut().unwrap().remove("digest");
        v4.digest = sha256_bytes(canonical_json(&value).unwrap().as_bytes());
        assert_eq!(
            decode_fresh_identity(&canonical_json(&v4).unwrap()).unwrap(),
            v4
        );
        assert_eq!(v4.acquisition_version(), 3);
        assert_eq!(v4.classifier_version().unwrap(), 6);
        let mut v3 = v4.clone();
        v3.version = 3;
        v3.repair_wallets = None;
        v3.certified_digest = None;
        let mut value = serde_json::to_value(&v3).unwrap();
        value.as_object_mut().unwrap().remove("digest");
        v3.digest = sha256_bytes(canonical_json(&value).unwrap().as_bytes());
        assert_eq!(
            decode_fresh_identity(&canonical_json(&v3).unwrap()).unwrap(),
            v3
        );
        let mut v2 = v3.clone();
        v2.version = 2;
        v2.deferred_wallets = None;
        v2.quiet_after_secs = None;
        v2.repoll_period_secs = None;
        let mut value = serde_json::to_value(&v2).unwrap();
        value.as_object_mut().unwrap().remove("digest");
        v2.digest = sha256_bytes(canonical_json(&value).unwrap().as_bytes());
        assert_eq!(
            decode_fresh_identity(&canonical_json(&v2).unwrap()).unwrap(),
            v2
        );
        for (key, value) in [
            ("deferred_wallets", serde_json::json!([wallet, wallet])),
            ("deferred_wallets", serde_json::json!([other, wallet])),
            (
                "deferred_wallets",
                serde_json::json!([format!("0x{}", "33".repeat(20))]),
            ),
            ("deferred_wallets", Value::Null),
            ("full_read_wallets", serde_json::json!([wallet])),
            ("quiet_after_secs", serde_json::json!(0)),
            ("repoll_period_secs", serde_json::json!(-1)),
            ("base_generation", Value::Null),
        ] {
            let mut invalid = serde_json::to_value(&v3).unwrap();
            invalid[key] = value;
            invalid.as_object_mut().unwrap().remove("digest");
            invalid["digest"] =
                Value::from(sha256_bytes(canonical_json(&invalid).unwrap().as_bytes()));
            assert!(
                decode_fresh_identity(&invalid.to_string()).is_err(),
                "{key}"
            );
        }
        let mut invalid = serde_json::to_value(&root).unwrap();
        invalid["deferred_wallets"] = serde_json::json!([wallet]);
        assert!(decode_fresh_identity(&invalid.to_string()).is_err());
        invalid["version"] = Value::from(3);
        invalid["quiet_after_secs"] = Value::from(QUIET_AFTER_SECS);
        invalid["repoll_period_secs"] = Value::from(REPOLL_PERIOD_SECS);
        invalid.as_object_mut().unwrap().remove("digest");
        invalid["digest"] = Value::from(sha256_bytes(canonical_json(&invalid).unwrap().as_bytes()));
        assert!(decode_fresh_identity(&invalid.to_string()).is_err());
        let mut invalid = serde_json::to_value(&v3).unwrap();
        invalid.as_object_mut().unwrap().remove("quiet_after_secs");
        assert!(decode_fresh_identity(&invalid.to_string()).is_err());
    }

    // PASS: the streamed source digest matches the file hash and damaged or
    // truncated pending copies are never adopted; FAIL: any mismatch is renamed.
    #[test]
    fn streamed_copy_digest_and_pending_corruption_refusal() {
        let dir = tempfile::tempdir().unwrap();
        let source = dir.path().join("source.db");
        let target = dir.path().join("side.db");
        let bytes = vec![42_u8; 200_000];
        std::fs::write(&source, &bytes).unwrap();
        for corrupt in [false, true] {
            std::fs::write(pending_path_for(&target), b"interrupted copy").unwrap();
            let (pending, digest) = copy_to_pending(&source, &target).unwrap();
            assert_eq!(digest, sha256_file(&source).unwrap());
            assert_eq!(sha256_file(&pending).unwrap(), digest);
            assert!(!target.exists());
            if corrupt {
                let mut damaged = bytes.clone();
                damaged[100_000] = 43;
                std::fs::write(&pending, damaged).unwrap();
            } else {
                File::options()
                    .write(true)
                    .open(&pending)
                    .unwrap()
                    .set_len(199_999)
                    .unwrap();
            }
            let error = adopt_pending(&pending, &target, Some(&digest)).unwrap_err();
            assert!(error.to_string().contains("staged copy hash mismatch"));
            assert!(!target.exists() && !pending.exists());
        }
        let (pending, digest) = copy_to_pending(&source, &target).unwrap();
        adopt_pending(&pending, &target, Some(&digest)).unwrap();
        assert_eq!(std::fs::read(&target).unwrap(), bytes);
    }
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "a broken fixture must fail its test")]
mod ever_infra_tests {
    use super::*;

    // PASS (#826): the embedded supplement parses; only `\n` and `\r\n` end a line (the Python
    // reader splits the same way); a malformed or repeated line refuses; and the set is the supplement
    // plus the cache's infra tombstones and live flags, nothing else.
    // FAIL: a malformed supplement is accepted, or the set gains or loses a wallet.
    #[test]
    fn supplement_parses_strictly_and_joins_the_cache_marks() {
        let embedded = parse_ever_infra_supplement(EVER_INFRA_SUPPLEMENT).unwrap();
        assert!(embedded.len() >= 78);
        let [a, b] = ["ab", "cd"].map(|byte| format!("0x{}", byte.repeat(20)));
        assert_eq!(
            parse_ever_infra_supplement(&format!("# note\r\n\r\n{a}\r\n")).unwrap(),
            BTreeSet::from([a.clone()])
        );
        assert_eq!(
            parse_ever_infra_supplement(&format!("# note\r{a}\n{b}\n")).unwrap(),
            BTreeSet::from([b.clone()])
        );
        for text in [
            format!("{a}\n{a}\n"),
            a.to_uppercase().replacen("0X", "0x", 1),
            a.trim_start_matches("0x").to_owned(),
            format!("{a}0"),
            format!(" {a}"),
            format!("{a}\u{c}"),
            format!("{a}\u{2028}"),
            format!("{a}\r"),
        ] {
            assert!(parse_ever_infra_supplement(&text).is_err(), "{text:?}");
        }
        let [tombstone, loser, flag, plain] =
            ["01", "02", "03", "04"].map(|byte| format!("0x{}", byte.repeat(20)));
        let connection = Connection::open_in_memory().unwrap();
        connection
            .execute_batch(&format!(
                "CREATE TABLE purged_wallets (wallet_hex TEXT, reason TEXT, purged_at_unix INTEGER);
                 CREATE TABLE wallets (wallet_hex TEXT, is_infra INTEGER);
                 INSERT INTO purged_wallets VALUES ('{tombstone}', 'infra', 1), ('{loser}', 'proven_loser', 1);
                 INSERT INTO wallets VALUES ('{flag}', 1), ('{plain}', 0);"
            ))
            .unwrap();
        let mut expected = embedded;
        expected.extend([tombstone, flag]);
        assert_eq!(ever_infra_wallets(&connection).unwrap(), expected);
    }
}

/// AC1's deterministic 1/256 sample through an ordinary read-only connection.
#[cfg(feature = "scenario")]
pub fn measure_classifier_v6_sample(cache_path: &Path) -> Result<Value, BootstrapError> {
    measurement::run(cache_path)
}

#[cfg(test)]
#[expect(clippy::unwrap_used, reason = "a broken fixture must fail its test")]
mod history_reuse_tests {
    use super::*;

    #[test]
    fn history_reuse_eligibility_requires_exact_guards_including_seed_drops() {
        let connection = Connection::open_in_memory().unwrap();
        connection.execute_batch(V2_SCHEMA).unwrap();
        create_history_v3(&connection).unwrap();
        assert!(history_reuse_eligibility(&connection).is_none());
        connection.execute_batch(
            "CREATE TABLE activity_seed_drops_v3 (wallet_hex TEXT PRIMARY KEY, scope_drops_json TEXT NOT NULL)",
        ).unwrap();
        assert!(matches!(
            history_reuse_eligibility(&connection),
            Some(HistoryReuseRefusal::UnexpectedTrigger)
        ));
        for operation in ["INSERT", "UPDATE", "DELETE"] {
            connection
                .execute_batch(&history_trigger_sql(seed::SEED_DROPS_TABLE, operation))
                .unwrap();
        }
        assert!(history_reuse_eligibility(&connection).is_none());
        connection
            .execute_batch(
                "DROP TRIGGER pe_history_activity_seed_drops_v3_update;
             CREATE TRIGGER pe_history_activity_seed_drops_v3_update
             BEFORE UPDATE ON activity_seed_drops_v3 BEGIN SELECT 1; END;",
            )
            .unwrap();
        assert!(matches!(
            history_reuse_eligibility(&connection),
            Some(HistoryReuseRefusal::UnexpectedTrigger)
        ));
    }
}
