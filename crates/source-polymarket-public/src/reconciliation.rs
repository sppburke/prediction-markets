//! Complete fixed-end activity and current-position reads.
//!
//! These readers prove one captured response generation complete. They do not
//! claim either public endpoint is final, so callers must use the causal
//! activity/positions bracket before accepting a leader position proof.

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;

use pe_core_types::{
    OutcomeId, PolymarketConditionId, PolymarketTokenId, ReceivedAt, ShareAmount, SourceId,
    SourceTimestamp, WalletAddress,
};
use pe_source_core::SourceError;
use rust_decimal::Decimal;
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::value::RawValue;

use crate::activity::{
    ACTIVITY_PARSER_VERSION, ACTIVITY_SCHEMA_VERSION, ActivityAggregate, ActivityParseContext,
    ActivityParseError, ActivityRowAcceptance, ActivityRowAnomaly, ActivityRowAnomalyKind,
    ActivityTransport, ActivityType, NormalizedActivity, aggregate_activity_rows,
    parse_activity_response_with_acceptance,
};
use crate::endpoint::{PolymarketEndpoint, PositionPartition};
use crate::fetcher::PageFetcher;
use crate::gamma_markets::VerifiedTokenIdentity;

mod v2;

pub use v2::*;

/// Fixed public-API page size for the legacy offset reconciliation readers.
pub const RECONCILIATION_PAGE_LIMIT: u32 = 500;
/// Greatest offset the Data API documents for `/activity`.
pub const ACTIVITY_MAX_OFFSET: u32 = 5_000;
/// Greatest offset the Data API documents for `/positions`.
pub const POSITIONS_MAX_OFFSET: u32 = 10_000;
/// Version of the current-position semantic proof.
pub const POSITION_PROOF_VERSION: u32 = 1;

/// Object-safe adapter over [`PageFetcher`] for service-owned admission actors.
pub trait ReconciliationFetcher: Send + Sync {
    fn fetch<'a>(
        &'a self,
        url: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SourceError>> + Send + 'a>>;
}

impl<T> ReconciliationFetcher for T
where
    T: PageFetcher + Send + Sync,
{
    fn fetch<'a>(
        &'a self,
        url: &'a str,
    ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SourceError>> + Send + 'a>> {
        Box::pin(self.fetch_page(url))
    }
}

/// Adapter that lets a service-owned recording fetcher drive a [`PageFetcher`] client.
pub struct ReconciliationPageFetcher(pub Arc<dyn ReconciliationFetcher>);

impl PageFetcher for ReconciliationPageFetcher {
    async fn fetch_page(&self, url: &str) -> Result<Vec<u8>, SourceError> {
        self.0.fetch(url).await
    }
}

/// One fixed request interval. `start` is exclusive and `end` is inclusive.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityRequestBounds {
    pub start: Option<i64>,
    pub end: i64,
}

/// Page-level evidence. None of these transport fields participates in the
/// current-position semantic equality proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReconciliationPageEvidence {
    pub request_url: String,
    pub bounds: Option<ActivityRequestBounds>,
    pub partition: Option<PositionPartition>,
    pub offset: u32,
    pub row_count: u32,
    pub canonical_page_hash: String,
    pub raw_page_hash: String,
    pub received_at: ReceivedAt,
    pub schema_version: u32,
    pub parser_version: u32,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub anomalies: Vec<ActivityRowAnomaly>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub has_more: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// Complete activity response, normalized into stable ascending order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompleteActivityRead {
    pub requested_wallet: WalletAddress,
    pub fixed_end: i64,
    pub rows: Vec<NormalizedActivity>,
    pub anomalies: Vec<ActivityRowAnomaly>,
    pub pages: Vec<ReconciliationPageEvidence>,
}

impl CompleteActivityRead {
    /// Complete per-second aggregates in ascending causal order.
    pub fn buckets(&self) -> Result<Vec<Vec<ActivityAggregate>>, ActivityReadError> {
        let aggregates = aggregate_activity_rows(&self.rows)?;
        let mut by_epoch: BTreeMap<i64, Vec<ActivityAggregate>> = BTreeMap::new();
        for aggregate in aggregates {
            by_epoch
                .entry(aggregate.source_time.0.unix_timestamp())
                .or_default()
                .push(aggregate);
        }
        Ok(by_epoch.into_values().collect())
    }

    /// Derive the complete asset mapping used by the positions parser.
    pub fn asset_mapping(&self) -> Result<ActivityAssetMapping, PositionReadError> {
        Ok(ActivityAssetMapping::from_rows_with_anomalies(
            &self.rows,
            &self.anomalies,
        ))
    }
}

#[derive(Debug, thiserror::Error)]
pub enum ActivityReadError {
    #[error("v2 activity envelope: {0}")]
    V2Envelope(#[from] V2PageError),
    #[error("v2 activity cursor proof: {0}")]
    V2Authentication(#[from] V2AuthenticationError),
    #[error("invalid v2 activity bounds ({start:?}, {end}]")]
    InvalidBounds { start: Option<i64>, end: i64 },
    #[error("activity fetch failed for {url}: {source}")]
    Fetch { url: String, source: SourceError },
    #[error("activity page parse failed: {0}")]
    Parse(#[from] ActivityParseError),
    #[error("activity aggregation failed: {0}")]
    Aggregate(#[from] crate::activity::ActivityAggregationError),
    #[error("activity identity failed: {0}")]
    Identity(#[from] crate::activity::ActivityIdentityError),
    #[error("activity page offset {offset} is not aligned to {limit}")]
    InvalidOffset { offset: u32, limit: u32 },
    #[error("activity row timestamp {timestamp} is outside ({start:?}, {end}]")]
    RowOutsideBounds {
        timestamp: i64,
        start: Option<i64>,
        end: i64,
    },
    #[error("activity window ({start:?}, {end}] cannot be split at {boundary}")]
    InvalidSplit {
        start: Option<i64>,
        end: i64,
        boundary: i64,
    },
    #[error("one-second activity window ending at {end} is still full at offset {offset}")]
    SaturatedTerminalSecond { end: i64, offset: u32 },
    #[error("activity page evidence could not encode a canonical page: {0}")]
    CanonicalPage(serde_json::Error),
    #[error("activity page row count exceeds u32")]
    RowCountOverflow,
    #[error("activity page returned {row_count} rows, above the requested limit {limit}")]
    PageTooLarge { row_count: u32, limit: u32 },
}

struct ActivitySegment {
    bounds: ActivityRequestBounds,
    rows: Vec<NormalizedActivity>,
    anomalies: Vec<ActivityRowAnomaly>,
    pages: Vec<ReconciliationPageEvidence>,
}

/// Fetch one complete position-changing activity history ending at `fixed_end`.
/// Saturated windows are split at an observed integer-second boundary; a
/// saturated one-second window is typed incomplete.
pub async fn fetch_complete_activity(
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    requested_wallet: WalletAddress,
    start: Option<i64>,
    fixed_end: i64,
) -> Result<CompleteActivityRead, ActivityReadError> {
    fetch_complete_activity_with_acceptance(
        fetcher,
        base_url,
        requested_wallet,
        start,
        fixed_end,
        ActivityRowAcceptance::Strict,
    )
    .await
}

/// Fetch complete activity with provenance and explicit row acceptance.
pub async fn fetch_complete_activity_with_acceptance(
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    requested_wallet: WalletAddress,
    start: Option<i64>,
    fixed_end: i64,
    row_acceptance: ActivityRowAcceptance,
) -> Result<CompleteActivityRead, ActivityReadError> {
    fetch_complete_activity_with(
        fetcher,
        base_url,
        requested_wallet,
        start,
        fixed_end,
        true,
        row_acceptance,
    )
    .await
}

/// [`fetch_complete_activity`] for a caller that uses only semantic row fields.
/// Each row's raw JSON, raw hash and source ID are released as its page parses,
/// so a multi-million-row history fits in memory. Page evidence, row
/// order and every semantic field are unchanged.
/// Row acceptance is explicit so acquisition 3 can retain missing mappings
/// without changing public reconciliation's strict contract.
pub async fn fetch_complete_activity_semantic(
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    requested_wallet: WalletAddress,
    start: Option<i64>,
    fixed_end: i64,
    row_acceptance: ActivityRowAcceptance,
) -> Result<CompleteActivityRead, ActivityReadError> {
    fetch_complete_activity_with(
        fetcher,
        base_url,
        requested_wallet,
        start,
        fixed_end,
        false,
        row_acceptance,
    )
    .await
}

/// Place a forward window using the 5,000th ascending row. Descending pages,
/// not this lookup, provide the committed coverage evidence.
pub async fn activity_window_end(
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    requested_wallet: WalletAddress,
    lo: i64,
    fixed_end: i64,
) -> Result<i64, ActivityReadError> {
    activity_window_end_with_acceptance(
        fetcher,
        base_url,
        requested_wallet,
        lo,
        fixed_end,
        ActivityRowAcceptance::Acquisition3,
    )
    .await
}

/// Place a forward window counting both accepted rows and anomalies.
pub async fn activity_window_end_with_acceptance(
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    requested_wallet: WalletAddress,
    lo: i64,
    fixed_end: i64,
    row_acceptance: ActivityRowAcceptance,
) -> Result<i64, ActivityReadError> {
    let start = lo.checked_add(1).ok_or(ActivityReadError::InvalidSplit {
        start: Some(lo),
        end: fixed_end,
        boundary: lo,
    })?;
    let url = PolymarketEndpoint::UserPositionActivityWindowEnd {
        user: requested_wallet.to_string(),
        start,
        end: fixed_end,
    }
    .url(base_url);
    let raw = fetcher
        .fetch(&url)
        .await
        .map_err(|source| ActivityReadError::Fetch { url, source })?;
    let received_at = ReceivedAt::now_utc();
    let page = parse_activity_response_with_acceptance(
        &raw,
        requested_wallet,
        &ActivityParseContext {
            source_id: SourceId("polymarket-public.activity-reconciliation".to_owned()),
            observed_at: SourceTimestamp(received_at.0),
            received_at,
            transport: ActivityTransport::Rest,
        },
        row_acceptance,
    )?;
    if page.rows.len() + page.anomalies.len() > 1 {
        return Err(ActivityReadError::PageTooLarge {
            row_count: u32::try_from(page.rows.len() + page.anomalies.len())
                .map_err(|_| ActivityReadError::RowCountOverflow)?,
            limit: 1,
        });
    }
    let Some(source_time) = page
        .rows
        .first()
        .map(|row| &row.source_time)
        .or_else(|| page.anomalies.first().map(|anomaly| &anomaly.source_time))
    else {
        return Ok(fixed_end);
    };
    let boundary = source_time.0.unix_timestamp();
    if boundary <= lo || boundary > fixed_end {
        return Err(ActivityReadError::RowOutsideBounds {
            timestamp: boundary,
            start: Some(lo),
            end: fixed_end,
        });
    }
    let before = boundary
        .checked_sub(1)
        .ok_or(ActivityReadError::InvalidSplit {
            start: Some(lo),
            end: fixed_end,
            boundary,
        })?;
    Ok(if before <= lo { boundary } else { before })
}

/// Read one unsplit semantic window. A full multi-second window returns `None`;
/// a full terminal second remains the existing fatal saturation error.
pub async fn fetch_activity_window_semantic(
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    requested_wallet: WalletAddress,
    start: i64,
    fixed_end: i64,
) -> Result<Option<CompleteActivityRead>, ActivityReadError> {
    fetch_activity_window_semantic_with_acceptance(
        fetcher,
        base_url,
        requested_wallet,
        start,
        fixed_end,
        ActivityRowAcceptance::Acquisition3,
    )
    .await
}

/// Read one unsplit semantic window with explicit row acceptance.
pub async fn fetch_activity_window_semantic_with_acceptance(
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    requested_wallet: WalletAddress,
    start: i64,
    fixed_end: i64,
    row_acceptance: ActivityRowAcceptance,
) -> Result<Option<CompleteActivityRead>, ActivityReadError> {
    match fetch_activity_segment(
        fetcher,
        base_url,
        requested_wallet,
        ActivityRequestBounds {
            start: Some(start),
            end: fixed_end,
        },
        false,
        row_acceptance,
    )
    .await?
    {
        SegmentResult::Complete(segment) => {
            assemble_activity(requested_wallet, fixed_end, vec![segment]).map(Some)
        }
        SegmentResult::Saturated { .. } if start.checked_add(1) == Some(fixed_end) => {
            Err(ActivityReadError::SaturatedTerminalSecond {
                end: fixed_end,
                offset: ACTIVITY_MAX_OFFSET,
            })
        }
        SegmentResult::Saturated { .. } => Ok(None),
    }
}

async fn fetch_complete_activity_with(
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    requested_wallet: WalletAddress,
    start: Option<i64>,
    fixed_end: i64,
    retain_provenance: bool,
    row_acceptance: ActivityRowAcceptance,
) -> Result<CompleteActivityRead, ActivityReadError> {
    let mut pending = vec![ActivityRequestBounds {
        start,
        end: fixed_end,
    }];
    let mut complete = Vec::new();

    while let Some(bounds) = pending.pop() {
        match fetch_activity_segment(
            fetcher,
            base_url,
            requested_wallet,
            bounds,
            retain_provenance,
            row_acceptance,
        )
        .await?
        {
            SegmentResult::Complete(segment) => complete.push(segment),
            SegmentResult::Saturated { boundary, pages } => {
                complete.push(ActivitySegment {
                    bounds,
                    rows: Vec::new(),
                    anomalies: Vec::new(),
                    pages,
                });
                let terminal_start =
                    boundary
                        .checked_sub(1)
                        .ok_or(ActivityReadError::InvalidSplit {
                            start: bounds.start,
                            end: bounds.end,
                            boundary,
                        })?;
                if bounds.start.is_some_and(|value| value >= terminal_start)
                    && bounds.end <= boundary
                {
                    return Err(ActivityReadError::SaturatedTerminalSecond {
                        end: boundary,
                        offset: ACTIVITY_MAX_OFFSET,
                    });
                }
                if boundary > bounds.end || bounds.start.is_some_and(|value| boundary <= value) {
                    return Err(ActivityReadError::InvalidSplit {
                        start: bounds.start,
                        end: bounds.end,
                        boundary,
                    });
                }

                // Stack is LIFO: push newest first so older windows are fetched first.
                if boundary < bounds.end {
                    pending.push(ActivityRequestBounds {
                        start: Some(boundary),
                        end: bounds.end,
                    });
                }
                pending.push(ActivityRequestBounds {
                    start: Some(terminal_start),
                    end: boundary,
                });
                if bounds.start.is_none_or(|value| value < terminal_start) {
                    pending.push(ActivityRequestBounds {
                        start: bounds.start,
                        end: terminal_start,
                    });
                }
            }
        }
    }

    assemble_activity(requested_wallet, fixed_end, complete)
}

fn assemble_activity(
    requested_wallet: WalletAddress,
    fixed_end: i64,
    mut complete: Vec<ActivitySegment>,
) -> Result<CompleteActivityRead, ActivityReadError> {
    complete.sort_by_key(|segment| (segment.bounds.end, segment.bounds.start));
    // Rows sit inside their segment's bounds and completed segments are
    // disjoint ascending intervals, so sorting each segment and concatenating
    // is the global order. Sort keys exist for one segment at a time.
    let mut rows = Vec::with_capacity(complete.iter().map(|segment| segment.rows.len()).sum());
    for segment in &mut complete {
        let mut keyed_rows = std::mem::take(&mut segment.rows)
            .into_iter()
            .map(|row| {
                Ok((
                    row.source_time.0.unix_timestamp(),
                    row.group_id()?.to_string(),
                    row.semantic_row_encoding()?,
                    row,
                ))
            })
            .collect::<Result<Vec<_>, ActivityReadError>>()?;
        keyed_rows.sort_by(|left, right| {
            left.0
                .cmp(&right.0)
                .then_with(|| left.1.cmp(&right.1))
                .then_with(|| left.2.cmp(&right.2))
        });
        rows.extend(keyed_rows.into_iter().map(|(_, _, _, row)| row));
    }
    let mut anomalies = complete
        .iter_mut()
        .flat_map(|segment| std::mem::take(&mut segment.anomalies))
        .collect::<Vec<_>>();
    anomalies.sort_by(|left, right| {
        left.source_time
            .0
            .cmp(&right.source_time.0)
            .then_with(|| left.raw_row_hash.cmp(&right.raw_row_hash))
            .then_with(|| left.row_index.cmp(&right.row_index))
    });
    let mut pages = complete
        .into_iter()
        .flat_map(|segment| segment.pages)
        .collect::<Vec<_>>();
    pages.sort_by_key(|page| {
        let bounds = page.bounds.unwrap_or(ActivityRequestBounds {
            start: None,
            end: i64::MIN,
        });
        (bounds.end, bounds.start, page.offset)
    });
    Ok(CompleteActivityRead {
        requested_wallet,
        fixed_end,
        rows,
        anomalies,
        pages,
    })
}

enum SegmentResult {
    Complete(ActivitySegment),
    Saturated {
        boundary: i64,
        pages: Vec<ReconciliationPageEvidence>,
    },
}

async fn fetch_activity_segment(
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    requested_wallet: WalletAddress,
    bounds: ActivityRequestBounds,
    retain_provenance: bool,
    row_acceptance: ActivityRowAcceptance,
) -> Result<SegmentResult, ActivityReadError> {
    let mut rows = Vec::new();
    let mut anomalies = Vec::new();
    let mut pages = Vec::new();
    let mut offset = 0_u32;
    loop {
        if !offset.is_multiple_of(RECONCILIATION_PAGE_LIMIT) {
            return Err(ActivityReadError::InvalidOffset {
                offset,
                limit: RECONCILIATION_PAGE_LIMIT,
            });
        }
        // The live API `start` parameter is inclusive (a row at exactly the
        // requested second is returned; verified live 2026-09-01, docs/15), so
        // the exclusive lower window bound goes on the wire as `start + 1`.
        let url = PolymarketEndpoint::UserPositionActivityPage {
            user: requested_wallet.to_string(),
            end: bounds.end,
            start: bounds.start.map(|start| start.saturating_add(1)),
            offset,
        }
        .url(base_url);
        let raw = fetcher
            .fetch(&url)
            .await
            .map_err(|source| ActivityReadError::Fetch {
                url: url.clone(),
                source,
            })?;
        let received_at = ReceivedAt::now_utc();
        let context = ActivityParseContext {
            source_id: SourceId("polymarket-public.activity-reconciliation".to_owned()),
            observed_at: SourceTimestamp(received_at.0),
            received_at: received_at.clone(),
            transport: ActivityTransport::Rest,
        };
        let page = parse_activity_response_with_acceptance(
            &raw,
            requested_wallet,
            &context,
            row_acceptance,
        )?;
        for source_time in page
            .rows
            .iter()
            .map(|row| &row.source_time)
            .chain(page.anomalies.iter().map(|anomaly| &anomaly.source_time))
        {
            let timestamp = source_time.0.unix_timestamp();
            if timestamp > bounds.end || bounds.start.is_some_and(|start| timestamp <= start) {
                return Err(ActivityReadError::RowOutsideBounds {
                    timestamp,
                    start: bounds.start,
                    end: bounds.end,
                });
            }
        }
        let row_count = u32::try_from(page.rows.len() + page.anomalies.len())
            .map_err(|_| ActivityReadError::RowCountOverflow)?;
        if row_count > RECONCILIATION_PAGE_LIMIT {
            return Err(ActivityReadError::PageTooLarge {
                row_count,
                limit: RECONCILIATION_PAGE_LIMIT,
            });
        }
        let mut evidence = page_evidence(
            &raw,
            PageEvidenceContext {
                request_url: &url,
                bounds: Some(bounds),
                partition: None,
                offset,
                row_count,
                received_at,
                schema_version: ACTIVITY_SCHEMA_VERSION,
                parser_version: ACTIVITY_PARSER_VERSION,
            },
        )
        .map_err(ActivityReadError::CanonicalPage)?;
        evidence.anomalies = page.anomalies.clone();
        pages.push(evidence);
        anomalies.extend(page.anomalies);
        let mut page_rows = page.rows;
        if !retain_provenance {
            for row in &mut page_rows {
                row.raw_row_json = String::new();
                row.raw_row_hash = String::new();
                row.source_id = SourceId(String::new());
            }
        }
        rows.extend(page_rows);
        if row_count < RECONCILIATION_PAGE_LIMIT {
            return Ok(SegmentResult::Complete(ActivitySegment {
                bounds,
                rows,
                anomalies,
                pages,
            }));
        }
        if offset == ACTIVITY_MAX_OFFSET {
            let boundary = rows
                .iter()
                .map(|row| row.source_time.0.unix_timestamp())
                .chain(
                    anomalies
                        .iter()
                        .map(|anomaly| anomaly.source_time.0.unix_timestamp()),
                )
                .min()
                .ok_or(ActivityReadError::SaturatedTerminalSecond {
                    end: bounds.end,
                    offset,
                })?;
            return Ok(SegmentResult::Saturated { boundary, pages });
        }
        offset = offset.checked_add(RECONCILIATION_PAGE_LIMIT).ok_or(
            ActivityReadError::InvalidOffset {
                offset,
                limit: RECONCILIATION_PAGE_LIMIT,
            },
        )?;
    }
}

/// Ordinary/combo classification from activity evidence or a journal-verified
/// ordinary market admission.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PositionClassification {
    Ordinary,
    Combo,
}

/// One mapped asset identity with its ordinary/combo classification, including
/// ordinary identities verified by journaled admission.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityAssetIdentity {
    pub condition_id: PolymarketConditionId,
    pub outcome: OutcomeId,
    pub classification: PositionClassification,
    /// `true` when venue metadata, rather than an activity stamp, established the identity.
    pub verified: bool,
}

/// Complete and unresolved activity mappings, replaceable by verified venue metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityAssetMapping {
    by_asset: HashMap<PolymarketTokenId, ActivityAssetIdentity>,
    unresolved: BTreeMap<PolymarketTokenId, Vec<ActivityAssetIdentity>>,
    classification_by_asset: HashMap<PolymarketTokenId, Option<PositionClassification>>,
    split_merge_conditions: HashMap<PolymarketConditionId, Option<PositionClassification>>,
    journal_verified_assets: HashSet<PolymarketTokenId>,
}

impl ActivityAssetMapping {
    #[must_use]
    pub fn from_rows(rows: &[NormalizedActivity]) -> Self {
        Self::from_rows_with_anomalies(rows, &[])
    }

    /// Include anomaly classifications and tokens without stamping an outcome identity.
    #[must_use]
    pub fn from_rows_with_anomalies(
        rows: &[NormalizedActivity],
        anomalies: &[ActivityRowAnomaly],
    ) -> Self {
        let mut candidates = BTreeMap::<PolymarketTokenId, Vec<ActivityAssetIdentity>>::new();
        let mut classification_by_asset =
            HashMap::<PolymarketTokenId, Option<PositionClassification>>::new();
        let mut split_merge_conditions = HashMap::new();
        for (activity_type, condition_id, asset, outcome, is_combo) in rows
            .iter()
            .map(|row| {
                (
                    &row.activity_type,
                    &row.condition_id,
                    &row.asset,
                    row.outcome,
                    row.is_combo,
                )
            })
            // Another wallet's row is evidence only; it never classifies this wallet's assets.
            .chain(
                anomalies
                    .iter()
                    .filter(|row| row.kind != ActivityRowAnomalyKind::ForeignWallet)
                    .map(|row| {
                        (
                            &row.activity_type,
                            &row.condition_id,
                            &row.asset,
                            None,
                            row.is_combo,
                        )
                    }),
            )
        {
            let classification = if is_combo {
                PositionClassification::Combo
            } else {
                PositionClassification::Ordinary
            };
            if matches!(activity_type, ActivityType::Split | ActivityType::Merge)
                && let Some(condition) = condition_id
            {
                split_merge_conditions
                    .entry(condition.clone())
                    .and_modify(|current: &mut Option<PositionClassification>| {
                        if current.is_some_and(|current| current != classification) {
                            *current = None;
                        }
                    })
                    .or_insert(Some(classification));
            }
            let Some(asset) = asset.clone() else {
                continue;
            };
            classification_by_asset
                .entry(asset.clone())
                .and_modify(|current| {
                    if current.is_some_and(|current| current != classification) {
                        *current = None;
                    }
                })
                .or_insert(Some(classification));
            let identities = candidates.entry(asset).or_default();
            let (Some(condition_id), Some(outcome)) = (condition_id.clone(), outcome) else {
                // SPLIT/MERGE rows may legitimately omit an outcome even when
                // another row supplies an asset. Such a row cannot establish a
                // token mapping; their condition can instead support metadata discovery.
                continue;
            };
            let identity = ActivityAssetIdentity {
                condition_id,
                outcome,
                classification,
                verified: false,
            };
            if !identities.contains(&identity) {
                identities.push(identity);
            }
        }
        for identities in candidates.values_mut() {
            identities.sort_by(|left, right| {
                left.condition_id
                    .0
                    .cmp(&right.condition_id.0)
                    .then_with(|| left.outcome.0.cmp(&right.outcome.0))
                    .then_with(|| {
                        let rank = |classification| match classification {
                            PositionClassification::Ordinary => 0_u8,
                            PositionClassification::Combo => 1_u8,
                        };
                        rank(left.classification).cmp(&rank(right.classification))
                    })
            });
        }

        let mut assets_by_outcome =
            HashMap::<(PolymarketConditionId, OutcomeId), BTreeSet<PolymarketTokenId>>::new();
        for (asset, identities) in &candidates {
            for identity in identities {
                assets_by_outcome
                    .entry((identity.condition_id.clone(), identity.outcome))
                    .or_default()
                    .insert(asset.clone());
            }
        }
        let outcome_conflicts = assets_by_outcome
            .into_values()
            .filter(|assets| assets.len() > 1)
            .flatten()
            .collect::<HashSet<_>>();

        let mut by_asset = HashMap::new();
        let mut unresolved = BTreeMap::new();
        for (asset, identities) in candidates {
            let classification_is_unanimous = classification_by_asset
                .get(&asset)
                .is_some_and(Option::is_some);
            if identities.len() == 1
                && classification_is_unanimous
                && !outcome_conflicts.contains(&asset)
            {
                if let Some(identity) = identities.into_iter().next() {
                    by_asset.insert(asset, identity);
                }
            } else {
                unresolved.insert(asset, identities);
            }
        }

        Self {
            by_asset,
            unresolved,
            classification_by_asset,
            split_merge_conditions,
            journal_verified_assets: HashSet::new(),
        }
    }

    #[must_use]
    pub fn identity(&self, asset: &PolymarketTokenId) -> Option<&ActivityAssetIdentity> {
        self.by_asset.get(asset)
    }

    /// Conditions with unanimous SPLIT/MERGE classification, in deterministic order.
    pub fn split_merge_conditions(&self) -> impl Iterator<Item = &PolymarketConditionId> {
        let mut conditions = self
            .split_merge_conditions
            .iter()
            .filter_map(|(condition, classification)| classification.map(|_| condition))
            .collect::<Vec<_>>();
        conditions.sort_unstable_by(|left, right| left.0.cmp(&right.0));
        conditions.into_iter()
    }

    /// Discover an outcome only under a condition established by wallet SPLIT/MERGE activity.
    /// Existing activity mappings are preserved; disagreements and reverse reuse fail closed.
    pub fn insert_verified_split_merge(
        &mut self,
        condition: &PolymarketConditionId,
        asset: PolymarketTokenId,
        verified: &VerifiedTokenIdentity,
    ) -> Result<(), PositionReadError> {
        if &verified.condition_id != condition {
            return Err(PositionReadError::ConflictingActivityMapping { asset: asset.0 });
        }
        let classification = match self.split_merge_conditions.get(condition) {
            Some(Some(classification)) => *classification,
            Some(None) => {
                return Err(PositionReadError::MixedActivityClassification { asset: asset.0 });
            }
            None => return Err(PositionReadError::MissingActivityMapping { asset: asset.0 }),
        };
        let outcome_is_reused = self.by_asset.iter().any(|(existing_asset, identity)| {
            existing_asset != &asset
                && identity.condition_id == *condition
                && identity.outcome == verified.outcome
        }) || self.unresolved.iter().any(|(existing_asset, identities)| {
            existing_asset != &asset
                && identities.iter().any(|identity| {
                    identity.condition_id == *condition && identity.outcome == verified.outcome
                })
        });
        if outcome_is_reused {
            return Err(PositionReadError::ConflictingOutcomeMapping {
                condition_id: condition.0.clone(),
                outcome: verified.outcome.0,
            });
        }
        if let Some(existing) = self.by_asset.get(&asset) {
            return if existing.condition_id == *condition
                && existing.outcome == verified.outcome
                && existing.classification == classification
            {
                Ok(())
            } else {
                Err(PositionReadError::ConflictingActivityMapping { asset: asset.0 })
            };
        }
        if self.classification_by_asset.contains_key(&asset) || self.unresolved.contains_key(&asset)
        {
            return Err(PositionReadError::ConflictingActivityMapping { asset: asset.0 });
        }
        self.classification_by_asset
            .insert(asset.clone(), Some(classification));
        self.journal_verified_assets.insert(asset.clone());
        self.by_asset.insert(
            asset,
            ActivityAssetIdentity {
                condition_id: condition.clone(),
                outcome: verified.outcome,
                classification,
                verified: true,
            },
        );
        Ok(())
    }

    /// Insert one ordinary identity already verified by a journaled live-admission response.
    ///
    /// This is deliberately narrower than [`Self::from_rows`]: it cannot manufacture combo
    /// classification and rejects both token reuse and condition/outcome reuse with different
    /// identities. Repeating the identical durable identity is idempotent.
    pub fn insert_verified_ordinary(
        &mut self,
        asset: PolymarketTokenId,
        condition_id: PolymarketConditionId,
        outcome: OutcomeId,
    ) -> Result<(), PositionReadError> {
        if let Some(existing) = self.by_asset.get(&asset) {
            let identical = existing.condition_id == condition_id
                && existing.outcome == outcome
                && existing.classification == PositionClassification::Ordinary
                && existing.verified;
            if identical {
                self.journal_verified_assets.insert(asset);
                return Ok(());
            }
            return Err(PositionReadError::ConflictingActivityMapping { asset: asset.0 });
        }
        let outcome_is_reused = self.by_asset.iter().any(|(existing_asset, identity)| {
            existing_asset != &asset
                && identity.condition_id == condition_id
                && identity.outcome == outcome
        }) || self.unresolved.iter().any(|(existing_asset, identities)| {
            existing_asset != &asset
                && identities.iter().any(|identity| {
                    identity.condition_id == condition_id && identity.outcome == outcome
                })
        });
        if outcome_is_reused {
            return Err(PositionReadError::ConflictingOutcomeMapping {
                condition_id: condition_id.0,
                outcome: outcome.0,
            });
        }
        self.classification_by_asset
            .insert(asset.clone(), Some(PositionClassification::Ordinary));
        self.unresolved.remove(&asset);
        self.journal_verified_assets.insert(asset.clone());
        self.by_asset.insert(
            asset,
            ActivityAssetIdentity {
                condition_id,
                outcome,
                classification: PositionClassification::Ordinary,
                verified: true,
            },
        );
        Ok(())
    }

    /// All mapped and unresolved tokens, including journal-verified ordinary assets.
    pub fn tokens(&self) -> impl Iterator<Item = &PolymarketTokenId> {
        let mut tokens = self
            .by_asset
            .keys()
            .chain(self.unresolved.keys())
            .collect::<Vec<_>>();
        tokens.sort_unstable();
        tokens.into_iter()
    }

    /// Assets whose activity rows did not establish one unambiguous identity and classification.
    #[must_use]
    pub fn unresolved(&self) -> &BTreeMap<PolymarketTokenId, Vec<ActivityAssetIdentity>> {
        &self.unresolved
    }

    /// Return the unambiguous activity classification or journal-verified ordinary classification.
    #[must_use]
    pub fn classification(&self, asset: &PolymarketTokenId) -> Option<PositionClassification> {
        self.classification_by_asset.get(asset).copied().flatten()
    }

    /// Replace an activity-stamped identity with one proven by venue metadata while preserving the
    /// activity-only ordinary/combo classification.
    pub fn apply_verified(
        &mut self,
        asset: &PolymarketTokenId,
        verified: &VerifiedTokenIdentity,
    ) -> Result<(), PositionReadError> {
        if self.journal_verified_assets.contains(asset) {
            return match self.by_asset.get(asset) {
                Some(existing)
                    if existing.condition_id == verified.condition_id
                        && existing.outcome == verified.outcome =>
                {
                    Ok(())
                }
                Some(_) | None => Err(PositionReadError::ConflictingActivityMapping {
                    asset: asset.0.clone(),
                }),
            };
        }
        let classification = match self.classification_by_asset.get(asset) {
            Some(Some(classification)) => *classification,
            Some(None) => {
                return Err(PositionReadError::MixedActivityClassification {
                    asset: asset.0.clone(),
                });
            }
            None => {
                return Err(PositionReadError::MissingActivityMapping {
                    asset: asset.0.clone(),
                });
            }
        };
        self.by_asset.insert(
            asset.clone(),
            ActivityAssetIdentity {
                condition_id: verified.condition_id.clone(),
                outcome: verified.outcome,
                classification,
                verified: true,
            },
        );
        self.unresolved.remove(asset);
        Ok(())
    }
}

/// One position member of the canonical semantic proof.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct CanonicalPosition {
    pub wallet: WalletAddress,
    pub asset: PolymarketTokenId,
    pub condition_id: PolymarketConditionId,
    pub outcome: OutcomeId,
    pub classification: PositionClassification,
    pub size: ShareAmount,
    /// Redemption state from the v1 partition or v2 position row.
    pub redeemable: bool,
    /// Venue redemption adapter selector retained from the same position row.
    pub neg_risk: bool,
}

/// One independently complete current-position read.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletePositionsRead {
    pub requested_wallet: WalletAddress,
    pub positions: Vec<CanonicalPosition>,
    pub pages: Vec<ReconciliationPageEvidence>,
    semantic_hash: String,
}

impl CompletePositionsRead {
    #[must_use]
    pub fn semantic_hash(&self) -> &str {
        &self.semantic_hash
    }

    #[must_use]
    pub fn semantically_equal(&self, other: &Self) -> bool {
        self.positions == other.positions
    }
}

#[derive(Debug, thiserror::Error)]
pub enum PositionReadError {
    #[error("v2 positions envelope: {0}")]
    V2Envelope(#[from] V2PageError),
    #[error("v2 positions cursor proof: {0}")]
    V2Authentication(#[from] V2AuthenticationError),
    #[error("positions fetch failed for {url}: {source}")]
    Fetch { url: String, source: SourceError },
    #[error("positions response json: {0}")]
    Json(serde_json::Error),
    #[error("positions row {row_index} omitted {field}")]
    MissingField {
        row_index: usize,
        field: &'static str,
    },
    #[error("positions row {row_index} has invalid wallet {value:?}")]
    InvalidWallet { row_index: usize, value: String },
    #[error(
        "positions row {row_index} wallet {payload_wallet} does not match requested wallet {requested_wallet}"
    )]
    WalletMismatch {
        row_index: usize,
        requested_wallet: WalletAddress,
        payload_wallet: WalletAddress,
    },
    #[error("positions row {row_index} has invalid exact size {value}: {reason}")]
    InvalidAmount {
        row_index: usize,
        value: Decimal,
        reason: String,
    },
    #[error("position asset {asset} has no complete activity mapping")]
    MissingActivityMapping { asset: String },
    #[error("activity asset {asset} has conflicting mappings")]
    ConflictingActivityMapping { asset: String },
    #[error("activity asset {asset} has mixed ordinary/combo classifications")]
    MixedActivityClassification { asset: String },
    #[error("position asset {asset} is unresolved by venue metadata: {reason}")]
    MetadataUnresolved { asset: String, reason: String },
    #[error("activity condition {condition_id} outcome {outcome} maps to multiple assets")]
    ConflictingOutcomeMapping { condition_id: String, outcome: u16 },
    #[error("duplicate or overlapping position asset {asset}")]
    DuplicateAsset { asset: String },
    #[error("positions partition {partition:?} is still full at terminal offset {offset}")]
    SaturatedTerminalPage {
        partition: PositionPartition,
        offset: u32,
    },
    #[error("positions page evidence could not encode a canonical page: {0}")]
    CanonicalPage(serde_json::Error),
    #[error("positions semantic proof component is too long")]
    ProofComponentTooLong,
    #[error("positions page row count exceeds u32")]
    RowCountOverflow,
    #[error("positions page returned {row_count} rows, above the requested limit {limit}")]
    PageTooLarge { row_count: u32, limit: u32 },
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawPosition<'a> {
    #[serde(borrow)]
    proxy_wallet: Option<&'a RawValue>,
    #[serde(borrow)]
    asset: Option<&'a RawValue>,
    #[serde(borrow)]
    condition_id: Option<&'a RawValue>,
    outcome_index: Option<u16>,
    size: ExactDecimal,
    #[serde(rename = "negativeRisk")]
    neg_risk: Option<bool>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExactDecimal(Decimal);

impl<'de> Deserialize<'de> for ExactDecimal {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw: Box<RawValue> = Box::deserialize(deserializer)?;
        let lexeme = raw.get().trim();
        let unquoted = lexeme
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
            .unwrap_or(lexeme);
        Decimal::from_str_exact(unquoted)
            .map(Self)
            .map_err(serde::de::Error::custom)
    }
}

/// Fetch and union independently complete `redeemable=false` and `true` partitions.
///
/// Every accepted row must carry a boolean `negativeRisk`; omission returns
/// [`PositionReadError::MissingField`] and produces no proof. Partition membership and
/// `negativeRisk` are semantic because redemption selection and submission consume them.
/// Page layout, response presentation, and page provenance are non-semantic; duplicate assets
/// across either walk reject the read.
pub async fn fetch_complete_positions(
    fetcher: &dyn ReconciliationFetcher,
    base_url: &str,
    requested_wallet: WalletAddress,
    mapping: &ActivityAssetMapping,
) -> Result<CompletePositionsRead, PositionReadError> {
    let mut positions = BTreeMap::<String, CanonicalPosition>::new();
    let mut pages = Vec::new();
    for partition in [
        PositionPartition::NotRedeemable,
        PositionPartition::Redeemable,
    ] {
        let mut offset = 0_u32;
        loop {
            let url = PolymarketEndpoint::CurrentPositionsReconciliationPage {
                user: requested_wallet.to_string(),
                partition,
                offset,
            }
            .url(base_url);
            let raw = fetcher
                .fetch(&url)
                .await
                .map_err(|source| PositionReadError::Fetch {
                    url: url.clone(),
                    source,
                })?;
            let received_at = ReceivedAt::now_utc();
            let raw_rows: Vec<Box<RawValue>> =
                serde_json::from_slice(&raw).map_err(PositionReadError::Json)?;
            let row_count =
                u32::try_from(raw_rows.len()).map_err(|_| PositionReadError::RowCountOverflow)?;
            if row_count > RECONCILIATION_PAGE_LIMIT {
                return Err(PositionReadError::PageTooLarge {
                    row_count,
                    limit: RECONCILIATION_PAGE_LIMIT,
                });
            }
            for (row_index, raw_row) in raw_rows.into_iter().enumerate() {
                let decoded: RawPosition<'_> =
                    serde_json::from_str(raw_row.get()).map_err(PositionReadError::Json)?;
                let position = normalize_position(
                    decoded,
                    requested_wallet,
                    mapping,
                    row_index,
                    partition == PositionPartition::Redeemable,
                )?;
                let asset_key = position.asset.0.clone();
                if positions.insert(asset_key.clone(), position).is_some() {
                    return Err(PositionReadError::DuplicateAsset { asset: asset_key });
                }
            }
            pages.push(
                page_evidence(
                    &raw,
                    PageEvidenceContext {
                        request_url: &url,
                        bounds: None,
                        partition: Some(partition),
                        offset,
                        row_count,
                        received_at,
                        schema_version: POSITION_PROOF_VERSION,
                        parser_version: POSITION_PROOF_VERSION,
                    },
                )
                .map_err(PositionReadError::CanonicalPage)?,
            );
            if row_count < RECONCILIATION_PAGE_LIMIT {
                break;
            }
            if offset == POSITIONS_MAX_OFFSET {
                return Err(PositionReadError::SaturatedTerminalPage { partition, offset });
            }
            offset = offset
                .checked_add(RECONCILIATION_PAGE_LIMIT)
                .ok_or(PositionReadError::SaturatedTerminalPage { partition, offset })?;
        }
    }
    let positions = positions.into_values().collect::<Vec<_>>();
    let semantic_hash = position_semantic_hash(&positions)?;
    Ok(CompletePositionsRead {
        requested_wallet,
        positions,
        pages,
        semantic_hash,
    })
}

fn normalize_position(
    decoded: RawPosition<'_>,
    requested_wallet: WalletAddress,
    mapping: &ActivityAssetMapping,
    row_index: usize,
    redeemable: bool,
) -> Result<CanonicalPosition, PositionReadError> {
    let wallet_text = required_raw_string(decoded.proxy_wallet, row_index, "proxyWallet")?;
    let payload_wallet =
        WalletAddress::from_hex(&wallet_text).map_err(|_| PositionReadError::InvalidWallet {
            row_index,
            value: wallet_text.clone(),
        })?;
    if payload_wallet != requested_wallet {
        return Err(PositionReadError::WalletMismatch {
            row_index,
            requested_wallet,
            payload_wallet,
        });
    }
    let asset = PolymarketTokenId(required_raw_string(decoded.asset, row_index, "asset")?);
    let position_condition_id = PolymarketConditionId(
        required_raw_string(decoded.condition_id, row_index, "conditionId")?.to_ascii_lowercase(),
    );
    let position_outcome = OutcomeId(decoded.outcome_index.ok_or(
        PositionReadError::MissingField {
            row_index,
            field: "outcomeIndex",
        },
    )?);
    let identity = match mapping.identity(&asset) {
        Some(identity) => identity,
        None if mapping.unresolved().contains_key(&asset) => {
            return Err(PositionReadError::MetadataUnresolved {
                asset: asset.0,
                reason: "position asset unverified by venue metadata".to_owned(),
            });
        }
        None => {
            return Err(PositionReadError::MissingActivityMapping { asset: asset.0 });
        }
    };
    if !identity.verified {
        return Err(PositionReadError::MetadataUnresolved {
            asset: asset.0,
            reason: "position asset unverified by venue metadata".to_owned(),
        });
    }
    if mapping.journal_verified_assets.contains(&asset)
        && (position_condition_id != identity.condition_id || position_outcome != identity.outcome)
    {
        return Err(PositionReadError::ConflictingActivityMapping { asset: asset.0 });
    }
    let condition_id = identity.condition_id.clone();
    let outcome = identity.outcome;
    let size = ShareAmount::from_decimal_exact(decoded.size.0).map_err(|error| {
        PositionReadError::InvalidAmount {
            row_index,
            value: decoded.size.0,
            reason: error.to_string(),
        }
    })?;
    Ok(CanonicalPosition {
        wallet: requested_wallet,
        asset,
        condition_id,
        outcome,
        classification: identity.classification,
        size,
        redeemable,
        neg_risk: decoded.neg_risk.ok_or(PositionReadError::MissingField {
            row_index,
            field: "negativeRisk",
        })?,
    })
}

fn required_raw_string(
    value: Option<&RawValue>,
    row_index: usize,
    field: &'static str,
) -> Result<String, PositionReadError> {
    let value = value.ok_or(PositionReadError::MissingField { row_index, field })?;
    serde_json::from_str::<String>(value.get())
        .map_err(PositionReadError::Json)
        .and_then(|value| {
            if value.trim().is_empty() {
                Err(PositionReadError::MissingField { row_index, field })
            } else {
                Ok(value)
            }
        })
}

fn position_semantic_hash(positions: &[CanonicalPosition]) -> Result<String, PositionReadError> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(b"prediction-edge/polymarket-position-proof/v1\0");
    proof_component(
        &mut hasher,
        &u64::try_from(positions.len())
            .map_err(|_| PositionReadError::ProofComponentTooLong)?
            .to_be_bytes(),
    )?;
    for position in positions {
        proof_component(&mut hasher, position.wallet.to_string().as_bytes())?;
        proof_component(&mut hasher, position.asset.0.as_bytes())?;
        proof_component(&mut hasher, position.condition_id.0.as_bytes())?;
        proof_component(&mut hasher, &position.outcome.0.to_be_bytes())?;
        proof_component(
            &mut hasher,
            match position.classification {
                PositionClassification::Ordinary => b"ordinary",
                PositionClassification::Combo => b"combo",
            },
        )?;
        proof_component(&mut hasher, &position.size.atomic().to_be_bytes())?;
        proof_component(&mut hasher, &[u8::from(position.redeemable)])?;
        proof_component(&mut hasher, &[u8::from(position.neg_risk)])?;
    }
    Ok(hasher.finalize().to_hex().to_string())
}

fn proof_component(hasher: &mut blake3::Hasher, value: &[u8]) -> Result<(), PositionReadError> {
    let len = u64::try_from(value.len()).map_err(|_| PositionReadError::ProofComponentTooLong)?;
    hasher.update(&len.to_be_bytes());
    hasher.update(value);
    Ok(())
}

struct PageEvidenceContext<'a> {
    request_url: &'a str,
    bounds: Option<ActivityRequestBounds>,
    partition: Option<PositionPartition>,
    offset: u32,
    row_count: u32,
    received_at: ReceivedAt,
    schema_version: u32,
    parser_version: u32,
}

fn page_evidence(
    raw: &[u8],
    context: PageEvidenceContext<'_>,
) -> Result<ReconciliationPageEvidence, serde_json::Error> {
    Ok(ReconciliationPageEvidence {
        request_url: context.request_url.to_owned(),
        bounds: context.bounds,
        partition: context.partition,
        offset: context.offset,
        row_count: context.row_count,
        canonical_page_hash: canonical_page_hash(raw)?,
        raw_page_hash: blake3::hash(raw).to_hex().to_string(),
        received_at: context.received_at,
        schema_version: context.schema_version,
        parser_version: context.parser_version,
        anomalies: Vec::new(),
        has_more: None,
        next_cursor: None,
    })
}

/// Hash one JSON page using the reconciliation producer's canonical representation.
pub fn canonical_page_hash(raw: &[u8]) -> Result<String, serde_json::Error> {
    let value: serde_json::Value = serde_json::from_slice(raw)?;
    let canonical = serde_json::to_vec(&value)?;
    Ok(blake3::hash(&canonical).to_hex().to_string())
}

#[cfg(test)]
mod tests {
    #![allow(clippy::unwrap_used)]

    use super::*;

    struct PositionFixture;

    fn split_merge_row(activity_type: ActivityType, is_combo: bool) -> NormalizedActivity {
        let timestamp = SourceTimestamp(time::OffsetDateTime::from_unix_timestamp(10).unwrap());
        NormalizedActivity {
            activity_type,
            source_id: SourceId("fixture".to_owned()),
            wallet: WalletAddress([1; 20]),
            transaction_hash: "tx".to_owned(),
            condition_id: Some(PolymarketConditionId("condition-1".to_owned())),
            asset: None,
            outcome: None,
            side: None,
            price: pe_core_types::Price::new(Decimal::ZERO).unwrap(),
            share_amount: ShareAmount::from_atomic(1_000_000),
            source_usdc_amount: pe_core_types::CollateralAmount::from_atomic(1_000_000),
            is_combo,
            source_time: timestamp.clone(),
            observed_at: timestamp.clone(),
            received_at: ReceivedAt(timestamp.0),
            raw_row_hash: "raw-hash".to_owned(),
            raw_row_json: "{}".to_owned(),
            parser_version: ACTIVITY_PARSER_VERSION,
            schema_version: ACTIVITY_SCHEMA_VERSION,
            transport: ActivityTransport::Rest,
        }
    }

    /// PASS: asset-less SPLIT/MERGE rows retain unanimous condition classification.
    /// FAIL: other activity or a missing condition authorizes discovery.
    #[test]
    fn split_merge_conditions_require_activity_and_unanimous_classification() {
        for combo in [false, true] {
            let mut ignored = split_merge_row(ActivityType::Split, combo);
            ignored.condition_id = None;
            let mapping = ActivityAssetMapping::from_rows(&[
                split_merge_row(ActivityType::Split, combo),
                split_merge_row(ActivityType::Merge, combo),
                ignored,
            ]);
            assert_eq!(mapping.split_merge_conditions().count(), 1);
            assert_eq!(mapping.tokens().count(), 0);
            let mut mapping = mapping;
            let asset = PolymarketTokenId("token".to_owned());
            let verified = VerifiedTokenIdentity {
                condition_id: PolymarketConditionId("condition-1".to_owned()),
                outcome: OutcomeId(0),
                evidence_hash: "gamma".to_owned(),
            };
            mapping
                .insert_verified_split_merge(&verified.condition_id, asset.clone(), &verified)
                .unwrap();
            assert_eq!(
                mapping.identity(&asset).unwrap().classification,
                if combo {
                    PositionClassification::Combo
                } else {
                    PositionClassification::Ordinary
                }
            );
        }
        let mut rows = vec![
            split_merge_row(ActivityType::Split, false),
            split_merge_row(ActivityType::Merge, true),
            split_merge_row(ActivityType::Split, false),
        ];
        let mut mapping = ActivityAssetMapping::from_rows(&rows);
        assert_eq!(mapping.split_merge_conditions().count(), 0);
        assert_eq!(mapping.split_merge_conditions.values().next(), Some(&None));
        let verified = VerifiedTokenIdentity {
            condition_id: PolymarketConditionId("condition-1".to_owned()),
            outcome: OutcomeId(0),
            evidence_hash: "gamma".to_owned(),
        };
        assert!(matches!(
            mapping.insert_verified_split_merge(
                &verified.condition_id,
                PolymarketTokenId("token".to_owned()),
                &verified
            ),
            Err(PositionReadError::MixedActivityClassification { .. })
        ));
        rows[0].activity_type = ActivityType::Redeem;
        assert_eq!(
            ActivityAssetMapping::from_rows(&rows[..1])
                .split_merge_conditions()
                .count(),
            0
        );
    }

    /// PASS: insertion is idempotent, requires its recorded condition, and rejects all reuse.
    /// FAIL: discovery replaces a stamped or unresolved activity mapping.
    #[test]
    fn split_merge_insertion_is_narrow_and_preserves_activity_mappings() {
        let condition = PolymarketConditionId("condition-1".to_owned());
        let asset = PolymarketTokenId("token".to_owned());
        let verified = VerifiedTokenIdentity {
            condition_id: condition.clone(),
            outcome: OutcomeId(0),
            evidence_hash: "gamma".to_owned(),
        };
        let mut mapping =
            ActivityAssetMapping::from_rows(&[split_merge_row(ActivityType::Split, false)]);
        mapping
            .insert_verified_split_merge(&condition, asset.clone(), &verified)
            .unwrap();
        let original = mapping.clone();
        mapping
            .insert_verified_split_merge(&condition, asset.clone(), &verified)
            .unwrap();
        assert_eq!(mapping, original);
        let mut conflict = verified.clone();
        conflict.outcome = OutcomeId(1);
        assert!(matches!(
            mapping.insert_verified_split_merge(&condition, asset.clone(), &conflict),
            Err(PositionReadError::ConflictingActivityMapping { .. })
        ));
        conflict.condition_id = PolymarketConditionId("other".to_owned());
        assert!(matches!(
            mapping.insert_verified_split_merge(&condition, asset.clone(), &conflict),
            Err(PositionReadError::ConflictingActivityMapping { .. })
        ));
        assert!(matches!(
            mapping.insert_verified_split_merge(
                &verified.condition_id,
                PolymarketTokenId("other-token".to_owned()),
                &verified
            ),
            Err(PositionReadError::ConflictingOutcomeMapping { .. })
        ));
        assert!(
            ActivityAssetMapping::from_rows(&[])
                .insert_verified_split_merge(&condition, asset.clone(), &verified)
                .is_err()
        );

        let mut stamped = split_merge_row(ActivityType::Trade, false);
        stamped.asset = Some(asset.clone());
        stamped.outcome = Some(OutcomeId(0));
        let split = split_merge_row(ActivityType::Split, false);
        let mut mapping = ActivityAssetMapping::from_rows(&[stamped.clone(), split.clone()]);
        let original = mapping.clone();
        mapping
            .insert_verified_split_merge(&condition, asset.clone(), &verified)
            .unwrap();
        assert_eq!(mapping, original);
        assert!(!mapping.identity(&asset).unwrap().verified);
        conflict = verified.clone();
        conflict.outcome = OutcomeId(1);
        assert!(
            mapping
                .insert_verified_split_merge(&condition, asset.clone(), &conflict)
                .is_err()
        );
        stamped.outcome = Some(OutcomeId(1));
        let mut mapping = ActivityAssetMapping::from_rows(&[stamped, split]);
        mapping.unresolved.insert(
            PolymarketTokenId("unresolved".to_owned()),
            vec![ActivityAssetIdentity {
                condition_id: condition.clone(),
                outcome: OutcomeId(0),
                classification: PositionClassification::Ordinary,
                verified: false,
            }],
        );
        assert!(matches!(
            mapping.insert_verified_split_merge(
                &condition,
                PolymarketTokenId("new".to_owned()),
                &verified
            ),
            Err(PositionReadError::ConflictingOutcomeMapping { .. })
        ));
        let original = mapping.clone();
        assert!(
            mapping
                .insert_verified_split_merge(
                    &condition,
                    PolymarketTokenId("unresolved".to_owned()),
                    &verified
                )
                .is_err()
        );
        assert_eq!(mapping, original);
        mapping.unresolved.insert(
            PolymarketTokenId("reverse-conflict".to_owned()),
            vec![ActivityAssetIdentity {
                condition_id: condition.clone(),
                outcome: OutcomeId(1),
                classification: PositionClassification::Ordinary,
                verified: false,
            }],
        );
        assert!(matches!(
            mapping.insert_verified_split_merge(&condition, asset, &conflict),
            Err(PositionReadError::ConflictingOutcomeMapping { .. })
        ));
    }

    impl ReconciliationFetcher for PositionFixture {
        fn fetch<'a>(
            &'a self,
            _url: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SourceError>> + Send + 'a>> {
            Box::pin(async move {
                Ok(serde_json::to_vec(&serde_json::json!([{
                    "proxyWallet": "0x1111111111111111111111111111111111111111",
                    "asset": "asset-1",
                    "conditionId": format!("0x{}", "88".repeat(32)),
                    "outcomeIndex": 0,
                    "size": "1.25",
                    "negativeRisk": false
                }]))
                .unwrap())
            })
        }
    }

    /// PASS: exact verified ordinary identities converge and every conflicting reuse is rejected.
    #[test]
    fn verified_ordinary_inserter_is_narrow_and_conflict_checked() {
        let asset = PolymarketTokenId("asset-1".to_owned());
        let condition = PolymarketConditionId("condition-1".to_owned());
        let mut mapping = ActivityAssetMapping::from_rows(&[]);
        mapping
            .insert_verified_ordinary(asset.clone(), condition.clone(), OutcomeId(0))
            .unwrap();
        mapping
            .insert_verified_ordinary(asset.clone(), condition.clone(), OutcomeId(0))
            .unwrap();
        assert!(mapping.identity(&asset).is_some_and(|identity| {
            identity.verified && identity.classification == PositionClassification::Ordinary
        }));
        assert!(matches!(
            mapping.insert_verified_ordinary(asset.clone(), condition.clone(), OutcomeId(1)),
            Err(PositionReadError::ConflictingActivityMapping { .. })
        ));
        assert!(matches!(
            mapping.insert_verified_ordinary(
                PolymarketTokenId("asset-2".to_owned()),
                condition,
                OutcomeId(0)
            ),
            Err(PositionReadError::ConflictingOutcomeMapping { .. })
        ));
        assert!(matches!(
            mapping.apply_verified(
                &asset,
                &VerifiedTokenIdentity {
                    condition_id: PolymarketConditionId("condition-other".to_owned()),
                    outcome: OutcomeId(0),
                    evidence_hash: "gamma".to_owned(),
                }
            ),
            Err(PositionReadError::ConflictingActivityMapping { .. })
        ));
    }

    /// PASS: verified insertion rejects condition/outcome reuse still held by unresolved assets.
    #[test]
    fn verified_ordinary_inserter_checks_unresolved_reverse_identity() {
        let condition = PolymarketConditionId("condition-1".to_owned());
        let unresolved_asset = PolymarketTokenId("asset-unresolved".to_owned());
        let mut mapping = ActivityAssetMapping {
            by_asset: HashMap::new(),
            unresolved: BTreeMap::from([(
                unresolved_asset,
                vec![ActivityAssetIdentity {
                    condition_id: condition.clone(),
                    outcome: OutcomeId(0),
                    classification: PositionClassification::Ordinary,
                    verified: false,
                }],
            )]),
            classification_by_asset: HashMap::new(),
            split_merge_conditions: HashMap::new(),
            journal_verified_assets: HashSet::new(),
        };

        assert!(matches!(
            mapping.insert_verified_ordinary(
                PolymarketTokenId("asset-new".to_owned()),
                condition,
                OutcomeId(0),
            ),
            Err(PositionReadError::ConflictingOutcomeMapping { .. })
        ));
    }

    /// PASS: a complete-position row cannot override a journal-verified condition/token mapping.
    #[tokio::test]
    async fn journal_verified_position_stamp_must_match_exactly() {
        let wallet = WalletAddress::from_hex("0x1111111111111111111111111111111111111111").unwrap();
        let mut mapping = ActivityAssetMapping::from_rows(&[]);
        mapping
            .insert_verified_ordinary(
                PolymarketTokenId("asset-1".to_owned()),
                PolymarketConditionId(format!("0x{}", "77".repeat(32))),
                OutcomeId(0),
            )
            .unwrap();
        assert!(matches!(
            fetch_complete_positions(&PositionFixture, "https://example.test", wallet, &mapping)
                .await,
            Err(PositionReadError::ConflictingActivityMapping { .. })
        ));
    }
    struct ActivityFixture {
        rows: usize,
        timestamp: i64,
    }

    impl ReconciliationFetcher for ActivityFixture {
        fn fetch<'a>(
            &'a self,
            url: &'a str,
        ) -> Pin<Box<dyn Future<Output = Result<Vec<u8>, SourceError>> + Send + 'a>> {
            Box::pin(async move {
                let url = reqwest::Url::parse(url).unwrap();
                let query = url.query_pairs().into_owned().collect::<BTreeMap<_, _>>();
                let offset = query["offset"].parse::<usize>().unwrap();
                let limit = query["limit"].parse::<usize>().unwrap();
                let row = serde_json::json!({
                    "proxyWallet":"0x1111111111111111111111111111111111111111",
                    "type":"TRADE", "conditionId":format!("0x{}", "88".repeat(32)),
                    "asset":"123", "outcome":"Yes", "side":"BUY", "size":"1",
                    "usdcSize":"0.5", "price":"0.5", "timestamp":self.timestamp,
                    "transactionHash":"fixture", "outcomeIndex":0,
                });
                Ok(
                    serde_json::to_vec(&vec![row; self.rows.saturating_sub(offset).min(limit)])
                        .unwrap(),
                )
            })
        }
    }

    #[tokio::test]
    async fn activity_window_end_empty_boundary_and_terminal_second() {
        let wallet = WalletAddress::from_hex("0x1111111111111111111111111111111111111111").unwrap();
        for (rows, timestamp, expected) in [(0, 20, 100), (5000, 20, 19), (5000, 11, 11)] {
            assert_eq!(
                activity_window_end(
                    &ActivityFixture { rows, timestamp },
                    "https://data.example",
                    wallet,
                    10,
                    100
                )
                .await
                .unwrap(),
                expected
            );
        }
    }

    #[tokio::test]
    async fn activity_window_semantic_complete_full_and_saturated_second() {
        let wallet = WalletAddress::from_hex("0x1111111111111111111111111111111111111111").unwrap();
        for rows in [0, 5000, 5499] {
            let read = fetch_activity_window_semantic(
                &ActivityFixture {
                    rows,
                    timestamp: 11,
                },
                "https://data.example",
                wallet,
                10,
                11,
            )
            .await
            .unwrap()
            .unwrap();
            assert_eq!(read.rows.len(), rows);
            assert_eq!(read.fixed_end, 11);
        }
        let fixture = ActivityFixture {
            rows: 5500,
            timestamp: 11,
        };
        assert!(
            fetch_activity_window_semantic(&fixture, "https://data.example", wallet, 10, 20)
                .await
                .unwrap()
                .is_none()
        );
        assert!(matches!(
            fetch_activity_window_semantic(&fixture, "https://data.example", wallet, 10, 11).await,
            Err(ActivityReadError::SaturatedTerminalSecond {
                end: 11,
                offset: 5000
            })
        ));
    }
}
