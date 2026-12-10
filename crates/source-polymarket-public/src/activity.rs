//! Exact Polymarket public-activity normalization and source identity (#544).
//!
//! One parser owns the Data API `/activity` row shape for REST, websocket
//! observations, bootstrap, restart, and replay. Complete fixed-end REST
//! responses may additionally be aggregated with [`aggregate_activity_rows`].

use std::collections::{BTreeMap, HashMap};
use std::fmt;

use pe_core_types::{
    CollateralAmount, ContractQty, OutcomeId, PolymarketConditionId, PolymarketTokenId, Price,
    ReceivedAt, ShareAmount, Side, SourceId, SourceTimestamp, SourceTradeId, WalletAddress,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive as _;
use serde::{Deserialize, Deserializer, Serialize, Serializer};
use serde_json::value::RawValue;

/// Version of the normalized public-activity schema introduced by #544.
pub const ACTIVITY_SCHEMA_VERSION: u32 = 2;
/// Version of the source-owned public-activity parser introduced by #544.
pub const ACTIVITY_PARSER_VERSION: u32 = 2;

const ACTIVITY_GROUP_DOMAIN: &[u8] =
    b"prediction-edge/source-polymarket-public/activity-group/v2\0";
const ACTIVITY_REVISION_DOMAIN: &[u8] =
    b"prediction-edge/source-polymarket-public/activity-semantic-revision/v2\0";

/// Every activity type documented by the Polymarket public Data API, plus a
/// typed unknown variant that must fence the affected wallet (#544).
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum ActivityType {
    Trade,
    Split,
    Merge,
    Redeem,
    Reward,
    Conversion,
    Deposit,
    Withdrawal,
    Yield,
    MakerRebate,
    TakerRebate,
    ReferralReward,
    Unknown(String),
}

impl ActivityType {
    #[must_use]
    pub fn as_str(&self) -> &str {
        match self {
            Self::Trade => "TRADE",
            Self::Split => "SPLIT",
            Self::Merge => "MERGE",
            Self::Redeem => "REDEEM",
            Self::Reward => "REWARD",
            Self::Conversion => "CONVERSION",
            Self::Deposit => "DEPOSIT",
            Self::Withdrawal => "WITHDRAWAL",
            Self::Yield => "YIELD",
            Self::MakerRebate => "MAKER_REBATE",
            Self::TakerRebate => "TAKER_REBATE",
            Self::ReferralReward => "REFERRAL_REWARD",
            Self::Unknown(value) => value,
        }
    }

    #[must_use]
    pub fn is_position_changing(&self) -> bool {
        matches!(
            self,
            Self::Trade | Self::Split | Self::Merge | Self::Redeem | Self::Conversion
        )
    }

    #[must_use]
    pub fn is_raw_only(&self) -> bool {
        matches!(
            self,
            Self::Reward
                | Self::Deposit
                | Self::Withdrawal
                | Self::Yield
                | Self::MakerRebate
                | Self::TakerRebate
                | Self::ReferralReward
        )
    }

    #[must_use]
    pub fn requires_wallet_fence(&self) -> bool {
        matches!(self, Self::Conversion | Self::Unknown(_))
    }
}

impl From<String> for ActivityType {
    fn from(value: String) -> Self {
        match value.as_str() {
            "TRADE" => Self::Trade,
            "SPLIT" => Self::Split,
            "MERGE" => Self::Merge,
            "REDEEM" => Self::Redeem,
            "REWARD" => Self::Reward,
            "CONVERSION" => Self::Conversion,
            "DEPOSIT" => Self::Deposit,
            "WITHDRAWAL" => Self::Withdrawal,
            "YIELD" => Self::Yield,
            "MAKER_REBATE" => Self::MakerRebate,
            "TAKER_REBATE" => Self::TakerRebate,
            "REFERRAL_REWARD" => Self::ReferralReward,
            _ => Self::Unknown(value),
        }
    }
}

impl Serialize for ActivityType {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        serializer.serialize_str(self.as_str())
    }
}

impl<'de> Deserialize<'de> for ActivityType {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        String::deserialize(deserializer).map(Self::from)
    }
}

/// Transport provenance retained beside normalized semantics and excluded from
/// the semantic revision hash (#544).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityTransport {
    Rest,
    ActivityWebsocket,
    Replay,
}

/// Envelope-owned metadata supplied to the pure activity parser.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityParseContext {
    pub source_id: SourceId,
    pub observed_at: SourceTimestamp,
    pub received_at: ReceivedAt,
    pub transport: ActivityTransport,
}

/// Canonical components stored beside every version-two group key (#544).
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SourceActivityGroupComponents {
    pub activity_type: ActivityType,
    pub wallet: WalletAddress,
    pub transaction_hash: String,
    pub condition_id: Option<PolymarketConditionId>,
    pub asset: Option<PolymarketTokenId>,
    pub outcome: Option<OutcomeId>,
    pub side: Option<Side>,
}

/// Persisted version-two activity identity. Deserialization rederives and
/// verifies `key`, so stored components cannot be altered independently.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
pub struct SourceActivityGroupId {
    key: SourceTradeId,
    components: SourceActivityGroupComponents,
}

impl SourceActivityGroupId {
    /// Derive `g2:` plus lowercase BLAKE3 from the canonical components.
    pub fn derive(
        components: SourceActivityGroupComponents,
    ) -> Result<Self, ActivityIdentityError> {
        let canonical = canonical_group_components(&components)?;
        let key = SourceTradeId(format!("g2:{}", blake3::hash(&canonical).to_hex()));
        Ok(Self { key, components })
    }

    #[must_use]
    pub fn key(&self) -> &SourceTradeId {
        &self.key
    }

    #[must_use]
    pub fn components(&self) -> &SourceActivityGroupComponents {
        &self.components
    }

    /// Rederive the key from the stored components and reject a mismatch.
    pub fn verify_components(&self) -> Result<(), ActivityIdentityError> {
        let derived = Self::derive(self.components.clone())?;
        if derived.key == self.key {
            return Ok(());
        }
        Err(ActivityIdentityError::ComponentMismatch {
            stored: self.key.0.clone(),
            derived: derived.key.0,
        })
    }
}

impl fmt::Display for SourceActivityGroupId {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.key, formatter)
    }
}

impl<'de> Deserialize<'de> for SourceActivityGroupId {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        struct StoredGroupId {
            key: SourceTradeId,
            components: SourceActivityGroupComponents,
        }

        let stored = StoredGroupId::deserialize(deserializer)?;
        let group_id = Self {
            key: stored.key,
            components: stored.components,
        };
        group_id
            .verify_components()
            .map_err(serde::de::Error::custom)?;
        Ok(group_id)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ActivityIdentityError {
    #[error("canonical activity component is too long")]
    ComponentTooLong,
    #[error("stored activity group key {stored} does not match components (derived {derived})")]
    ComponentMismatch { stored: String, derived: String },
}

/// One fully normalized source row. Local provenance remains linked here but
/// is deliberately excluded from semantic revision identity.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedActivity {
    pub activity_type: ActivityType,
    pub source_id: SourceId,
    pub wallet: WalletAddress,
    pub transaction_hash: String,
    pub condition_id: Option<PolymarketConditionId>,
    pub asset: Option<PolymarketTokenId>,
    pub outcome: Option<OutcomeId>,
    pub side: Option<Side>,
    pub price: Price,
    pub share_amount: ShareAmount,
    pub source_usdc_amount: CollateralAmount,
    pub is_combo: bool,
    pub source_time: SourceTimestamp,
    pub observed_at: SourceTimestamp,
    pub received_at: ReceivedAt,
    pub raw_row_hash: String,
    pub raw_row_json: String,
    pub parser_version: u32,
    pub schema_version: u32,
    pub transport: ActivityTransport,
}

/// Identity carried by one accepted `activity/trades` websocket observation.
///
/// Validated feed facts used for frame admission and later REST reconciliation.
/// A frame never mutates the confirmed leader ledger or supplies a REST aggregate.
/// The documented envelope fixes the type to `TRADE`; identity and exact decimal
/// facts remain authenticated by the synchronized raw source envelope.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActivityTradeObservation {
    pub wallet: WalletAddress,
    pub group_id: SourceActivityGroupId,
    pub source_time: SourceTimestamp,
    pub price: Price,
    pub share_amount: ShareAmount,
    pub is_combo: bool,
}

impl NormalizedActivity {
    pub fn group_id(&self) -> Result<SourceActivityGroupId, ActivityIdentityError> {
        SourceActivityGroupId::derive(SourceActivityGroupComponents {
            activity_type: self.activity_type.clone(),
            wallet: self.wallet,
            transaction_hash: self.transaction_hash.clone(),
            condition_id: self.condition_id.clone(),
            asset: self.asset.clone(),
            outcome: self.outcome,
            side: self.side,
        })
    }

    /// Return the canonical bytes used as this row's multiset member in a
    /// semantic revision hash (#544).
    pub fn semantic_row_encoding(&self) -> Result<Vec<u8>, ActivityIdentityError> {
        semantic_row_encoding(self)
    }

    #[must_use]
    pub fn requires_wallet_fence(&self) -> bool {
        // A zero-share CONVERSION has an arithmetically zero effect and does
        // not fence; an Unknown type fences regardless of size — its semantics
        // cannot be trusted to make "zero" meaningful (#544 activation fix 2).
        match &self.activity_type {
            ActivityType::Conversion => self.share_amount != ShareAmount::ZERO,
            other => other.requires_wallet_fence(),
        }
    }

    /// Ordinary lookup/ranking may see only non-combo, supported mutations
    /// with a nonzero effect — zero-share rows are venue artifacts retained as
    /// raw evidence only (#544 activation fix 2).
    #[must_use]
    pub fn is_ordinary_position_change(&self) -> bool {
        self.share_amount != ShareAmount::ZERO
            && self.activity_type.is_position_changing()
            && !self.activity_type.requires_wallet_fence()
            && !self.is_combo
    }
}

/// A complete response with normalized rows bound to the requested wallet.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NormalizedActivityWindow {
    pub requested_wallet: WalletAddress,
    pub rows: Vec<NormalizedActivity>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub anomalies: Vec<ActivityRowAnomaly>,
}

/// A non-executable row retained as evidence.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityRowAnomaly {
    pub row_index: usize,
    pub kind: ActivityRowAnomalyKind,
    pub field: String,
    pub wallet: WalletAddress,
    pub source_time: SourceTimestamp,
    pub activity_type: ActivityType,
    pub transaction_hash: String,
    pub condition_id: Option<PolymarketConditionId>,
    pub asset: Option<PolymarketTokenId>,
    pub side: Option<Side>,
    pub is_combo: bool,
    pub raw_row_hash: String,
}

/// The supported reasons for retaining a row as anomaly evidence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ActivityRowAnomalyKind {
    PriceOutOfRange,
    UnmappedOutcome,
    UnrepresentableDecimal,
    ForeignWallet,
}

/// One accepted row or non-executable anomaly.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParsedActivityRow {
    Row(NormalizedActivity),
    Anomaly(ActivityRowAnomaly),
}

impl NormalizedActivityWindow {
    pub fn aggregates(&self) -> Result<Vec<ActivityAggregate>, ActivityAggregationError> {
        aggregate_activity_rows(&self.rows)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ActivityWindowInvalidation {
    #[error("activity row {row_index} omitted proxyWallet")]
    MissingWallet { row_index: usize },
    #[error("activity row {row_index} has invalid proxyWallet {value:?}")]
    InvalidWallet { row_index: usize, value: String },
    #[error(
        "activity row {row_index} wallet {payload_wallet} does not match requested wallet {requested_wallet}"
    )]
    WalletMismatch {
        row_index: usize,
        requested_wallet: WalletAddress,
        payload_wallet: WalletAddress,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ActivityValidationError {
    #[error("activity/trades payload has invalid activity type {value:?}")]
    InvalidActivityType { value: String },
    #[error("activity/trades payload identity could not be derived")]
    Identity,
    #[error("activity row omitted {field}")]
    MissingField { field: &'static str },
    #[error("activity row has empty {field}")]
    EmptyField { field: &'static str },
    #[error("activity row has invalid side {value:?}")]
    InvalidSide { value: String },
    #[error("activity row has invalid price {value}: {reason}")]
    InvalidPrice { value: Decimal, reason: String },
    #[error("activity row has invalid share amount {value}: {reason}")]
    InvalidShareAmount { value: Decimal, reason: String },
    #[error("activity row has invalid collateral amount {value}: {reason}")]
    InvalidCollateralAmount { value: Decimal, reason: String },
    #[error("activity row has invalid condition/outcome mapping")]
    InvalidConditionOutcomeMapping,
    #[error("activity timestamp {0} is outside the supported range")]
    InvalidTimestamp(i64),
    #[error("activity timestamp {value:?} is not an epoch integer")]
    InvalidTimestampValue { value: String },
    #[error("legacy v1 whole-contract projection is out of range")]
    LegacyProjectionOutOfRange,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ActivityParseError {
    #[error("activity response json: {message}")]
    Json { message: String },
    #[error("activity window invalidated: {0}")]
    WindowInvalidated(ActivityWindowInvalidation),
    #[error("activity row {row_index}: {source}")]
    InvalidRow {
        row_index: usize,
        source: ActivityValidationError,
    },
}

/// Row acceptance selected by the bootstrap acquisition contract.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityRowAcceptance {
    Strict,
    /// Retain absent condition IDs and TRADE assets for scoped classification.
    Acquisition3,
    /// Strict mappings with non-executable anomaly evidence.
    StrictWithAnomalies,
    /// Relaxed acquisition mappings with non-executable anomaly evidence.
    Acquisition4,
}

impl ActivityRowAcceptance {
    /// Whether absent condition IDs and TRADE assets are retained.
    #[must_use]
    pub const fn mapping_relaxed(self) -> bool {
        matches!(self, Self::Acquisition3 | Self::Acquisition4)
    }

    /// Whether valid foreign wallets are retained as anomaly evidence.
    #[must_use]
    pub const fn foreign_wallet_enabled(self) -> bool {
        matches!(self, Self::Acquisition4)
    }

    /// Whether supported representation failures become anomalies.
    #[must_use]
    pub const fn salvage_enabled(self) -> bool {
        matches!(self, Self::StrictWithAnomalies | Self::Acquisition4)
    }
}

/// Parse one complete REST response. A missing, invalid, or mismatched payload
/// wallet invalidates the whole response and yields no partial window.
pub fn parse_activity_response(
    raw: &[u8],
    requested_wallet: WalletAddress,
    context: &ActivityParseContext,
) -> Result<NormalizedActivityWindow, ActivityParseError> {
    parse_activity_response_with_acceptance(
        raw,
        requested_wallet,
        context,
        ActivityRowAcceptance::Strict,
    )
}

/// Parse a REST page with explicit mapping and anomaly acceptance.
pub fn parse_activity_response_with_acceptance(
    raw: &[u8],
    requested_wallet: WalletAddress,
    context: &ActivityParseContext,
    row_acceptance: ActivityRowAcceptance,
) -> Result<NormalizedActivityWindow, ActivityParseError> {
    let raw_rows: Vec<Box<RawValue>> =
        serde_json::from_slice(raw).map_err(|error| ActivityParseError::Json {
            message: error.to_string(),
        })?;
    let mut rows = Vec::with_capacity(raw_rows.len());
    let mut anomalies = Vec::new();
    for (row_index, raw_row) in raw_rows.into_iter().enumerate() {
        match parse_row_with_acceptance(
            raw_row.get(),
            Some(requested_wallet),
            context,
            row_index,
            row_acceptance,
        )? {
            ParsedActivityRow::Row(row) => rows.push(row),
            ParsedActivityRow::Anomaly(anomaly) => anomalies.push(anomaly),
        }
    }
    Ok(NormalizedActivityWindow {
        requested_wallet,
        rows,
        anomalies,
    })
}

/// Parse one raw row. `requested_wallet = None` is for platform-wide websocket
/// observations; REST reconciliation must use [`parse_activity_response`].
pub fn parse_activity_row(
    raw: &[u8],
    requested_wallet: Option<WalletAddress>,
    context: &ActivityParseContext,
) -> Result<NormalizedActivity, ActivityParseError> {
    let raw_row: Box<RawValue> =
        serde_json::from_slice(raw).map_err(|error| ActivityParseError::Json {
            message: error.to_string(),
        })?;
    parse_row(
        raw_row.get(),
        requested_wallet,
        context,
        0,
        ActivityRowAcceptance::Strict,
    )
}

/// Parse one row with optional wallet binding and explicit acceptance.
pub fn parse_activity_row_with_acceptance(
    raw: &[u8],
    requested_wallet: Option<WalletAddress>,
    context: &ActivityParseContext,
    row_acceptance: ActivityRowAcceptance,
) -> Result<ParsedActivityRow, ActivityParseError> {
    let raw_row: Box<RawValue> =
        serde_json::from_slice(raw).map_err(|error| ActivityParseError::Json {
            message: error.to_string(),
        })?;
    parse_row_with_acceptance(raw_row.get(), requested_wallet, context, 0, row_acceptance)
}

/// Parse one payload accepted under the `activity/trades` websocket envelope.
///
/// Unlike a complete REST row, the push payload does not carry `type` or
/// `usdcSize`. Those fields are not invented: the envelope supplies only the
/// `TRADE` domain, and the observation remains raw evidence plus a group trigger.
/// Exact aggregate quantities and prices come exclusively from fixed-end REST
/// reconciliation.
pub fn parse_activity_trade_observation(
    raw: &[u8],
) -> Result<ActivityTradeObservation, ActivityParseError> {
    let raw_row: Box<RawValue> =
        serde_json::from_slice(raw).map_err(|error| ActivityParseError::Json {
            message: error.to_string(),
        })?;
    let mut raw: RawActivity =
        serde_json::from_str(raw_row.get()).map_err(|error| ActivityParseError::Json {
            message: format!("row 0: {error}"),
        })?;
    let wallet = parse_wallet(raw.proxy_wallet.take(), None, 0)?;
    let observation = normalize_trade_observation(raw, wallet).map_err(|source| {
        ActivityParseError::InvalidRow {
            row_index: 0,
            source,
        }
    })?;
    Ok(observation)
}

#[derive(Debug, Clone, Deserialize)]
#[serde(untagged)]
enum FlexibleI64 {
    Number(i64),
    String(String),
}

impl FlexibleI64 {
    fn parse(self) -> Result<i64, ActivityValidationError> {
        match self {
            Self::Number(value) => Ok(value),
            Self::String(value) => value.trim().parse::<i64>().map_err(|_| {
                ActivityValidationError::InvalidTimestampValue {
                    value: value.clone(),
                }
            }),
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum FlexibleU16 {
    Number(u16),
    String(String),
}

impl FlexibleU16 {
    fn parse(self) -> Result<u16, ActivityValidationError> {
        match self {
            Self::Number(value) => Ok(value),
            Self::String(value) => value
                .trim()
                .parse::<u16>()
                .map_err(|_| ActivityValidationError::InvalidConditionOutcomeMapping),
        }
    }
}

/// Exact-lexeme decimal capture (#544 review): plain serde routes fractional JSON
/// numbers through `f64`, silently rounding excess precision (for example
/// `10000000000000.000001` loses its final atomic share). Capturing the raw token
/// and parsing it with `Decimal::from_str_exact` preserves every digit; scientific
/// notation and unrepresentable magnitudes reject with a typed error instead of
/// rounding.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct ExactDecimal(Decimal);

impl<'de> Deserialize<'de> for ExactDecimal {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let raw: Box<serde_json::value::RawValue> = Box::deserialize(deserializer)?;
        let lexeme = raw.get().trim();
        let unquoted = lexeme
            .strip_prefix('"')
            .and_then(|rest| rest.strip_suffix('"'))
            .unwrap_or(lexeme);
        Decimal::from_str_exact(unquoted)
            .map(ExactDecimal)
            .map_err(|error| {
                serde::de::Error::custom(format_args!(
                    "numeric token {lexeme} is not an exactly representable decimal: {error}"
                ))
            })
    }
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
#[serde(bound(deserialize = "I: Deserialize<'de>, N: Deserialize<'de>"))]
struct RawActivity<I = FlexibleU16, N = ExactDecimal> {
    #[serde(default, alias = "proxy_wallet")]
    proxy_wallet: Option<String>,
    #[serde(default)]
    timestamp: Option<FlexibleI64>,
    #[serde(default, rename = "type", alias = "activity_type")]
    activity_type: Option<String>,
    #[serde(default, alias = "transaction_hash")]
    transaction_hash: Option<String>,
    #[serde(default, alias = "condition_id")]
    condition_id: Option<String>,
    #[serde(default, alias = "token_id")]
    asset: Option<String>,
    #[serde(default, alias = "outcome_index")]
    outcome_index: Option<I>,
    #[serde(default)]
    outcome: Option<String>,
    #[serde(default)]
    side: Option<String>,
    #[serde(default)]
    price: Option<N>,
    #[serde(default)]
    size: Option<N>,
    #[serde(default, alias = "usdc_size")]
    usdc_size: Option<N>,
    #[serde(default, alias = "is_combo")]
    is_combo: Option<bool>,
}

fn parse_row(
    raw_row: &str,
    requested_wallet: Option<WalletAddress>,
    context: &ActivityParseContext,
    row_index: usize,
    row_acceptance: ActivityRowAcceptance,
) -> Result<NormalizedActivity, ActivityParseError> {
    let mut raw: RawActivity =
        serde_json::from_str(raw_row).map_err(|error| ActivityParseError::Json {
            message: format!("row {row_index}: {error}"),
        })?;
    let wallet = parse_wallet(raw.proxy_wallet.take(), requested_wallet, row_index)?;
    let parsed = normalize_row(raw, wallet, context, raw_row, row_acceptance)
        .map_err(|source| ActivityParseError::InvalidRow { row_index, source })?;
    Ok(parsed)
}

pub(crate) fn parse_row_with_acceptance(
    raw_row: &str,
    requested_wallet: Option<WalletAddress>,
    context: &ActivityParseContext,
    row_index: usize,
    row_acceptance: ActivityRowAcceptance,
) -> Result<ParsedActivityRow, ActivityParseError> {
    if !row_acceptance.salvage_enabled() {
        return parse_row(
            raw_row,
            requested_wallet,
            context,
            row_index,
            row_acceptance,
        )
        .map(ParsedActivityRow::Row);
    }
    let json_error = |error: serde_json::Error| ActivityParseError::Json {
        message: format!("row {row_index}: {error}"),
    };
    let invalid = |source| ActivityParseError::InvalidRow { row_index, source };
    let mut raw: RawActivity<Box<RawValue>, Box<RawValue>> =
        serde_json::from_str(raw_row).map_err(json_error)?;
    let wallet = parse_wallet(
        raw.proxy_wallet.take(),
        if row_acceptance.foreign_wallet_enabled() {
            None
        } else {
            requested_wallet
        },
        row_index,
    )?;
    let activity_type =
        ActivityType::from(required_string(raw.activity_type.clone(), "type").map_err(invalid)?);
    let transaction_hash = required_string(raw.transaction_hash.clone(), "transactionHash")
        .map_err(invalid)?
        .to_ascii_lowercase();
    let source_epoch = raw
        .timestamp
        .clone()
        .ok_or(ActivityValidationError::MissingField { field: "timestamp" })
        .and_then(FlexibleI64::parse)
        .map(normalize_epoch_seconds)
        .map_err(invalid)?;
    let source_time = SourceTimestamp(
        time::OffsetDateTime::from_unix_timestamp(source_epoch)
            .map_err(|_| invalid(ActivityValidationError::InvalidTimestamp(source_epoch)))?,
    );
    // Page evidence re-reads JSON as Value. Reject its out-of-range numbers
    // here too, without using that lossy representation to interpret decimals.
    serde_json::from_str::<serde_json::Value>(raw_row).map_err(json_error)?;
    let condition_id = optional_nonempty(raw.condition_id.clone())
        .map(|value| PolymarketConditionId(value.to_ascii_lowercase()));
    let asset = optional_nonempty(raw.asset.clone()).map(PolymarketTokenId);
    let side = parse_side(raw.side.clone()).map_err(invalid)?;
    let is_combo = raw.is_combo.unwrap_or(false);
    let label_present = optional_nonempty(raw.outcome.clone()).is_some();
    let mut anomaly = None;
    let outcome_index = match raw.outcome_index.take() {
        Some(value) => match serde_json::from_str::<FlexibleU16>(value.get()) {
            Ok(value) => Some(value),
            Err(error) => {
                if !matches!(value.get().as_bytes().first(), Some(b'-' | b'0'..=b'9')) {
                    return Err(json_error(error));
                }
                anomaly = Some((ActivityRowAnomalyKind::UnmappedOutcome, "outcomeIndex"));
                None
            }
        },
        None => None,
    };
    let outcome_index = match outcome_index.map(FlexibleU16::parse).transpose() {
        Ok(value) => value,
        Err(_) => {
            anomaly = Some((ActivityRowAnomalyKind::UnmappedOutcome, "outcomeIndex"));
            None
        }
    };
    let outcome = match parse_outcome(outcome_index.map(FlexibleU16::Number), label_present) {
        Ok(value) => value,
        Err(_) => {
            anomaly = Some((ActivityRowAnomalyKind::UnmappedOutcome, "outcomeIndex"));
            None
        }
    };
    let mut decimal = |value: Option<Box<RawValue>>, field| {
        let value =
            value.ok_or_else(|| invalid(ActivityValidationError::MissingField { field }))?;
        match serde_json::from_str::<ExactDecimal>(value.get()) {
            Ok(value) => Ok(Some(value)),
            Err(_) => {
                anomaly.get_or_insert((ActivityRowAnomalyKind::UnrepresentableDecimal, field));
                Ok(None)
            }
        }
    };
    let price = decimal(raw.price.take(), "price")?;
    let size = decimal(raw.size.take(), "size")?;
    let usdc_size = decimal(raw.usdc_size.take(), "usdcSize")?;
    if let Some(value) = price
        && Price::new(value.0).is_err()
    {
        anomaly.get_or_insert((ActivityRowAnomalyKind::PriceOutOfRange, "price"));
    }
    let share_amount = size
        .map(|value| {
            ShareAmount::from_decimal_exact(value.0).map_err(|error| {
                invalid(ActivityValidationError::InvalidShareAmount {
                    value: value.0,
                    reason: error.to_string(),
                })
            })
        })
        .transpose()?;
    if let Some(value) = usdc_size {
        CollateralAmount::from_decimal_exact(value.0).map_err(|error| {
            invalid(ActivityValidationError::InvalidCollateralAmount {
                value: value.0,
                reason: error.to_string(),
            })
        })?;
    }
    // Representation failures must not mask missing effect fields. Only a
    // known zero-share amount or combo classification grants the exemptions.
    let share_amount = share_amount.unwrap_or(ShareAmount::from_atomic(1));
    validate_type_specific(
        &activity_type,
        condition_id.as_ref(),
        asset.as_ref(),
        Some(OutcomeId(0)),
        true,
        side,
        share_amount,
        is_combo,
        row_acceptance,
    )
    .map_err(invalid)?;
    if let Err(error) = validate_type_specific(
        &activity_type,
        condition_id.as_ref(),
        asset.as_ref(),
        outcome,
        label_present,
        side,
        share_amount,
        is_combo,
        row_acceptance,
    ) {
        match error {
            ActivityValidationError::InvalidConditionOutcomeMapping => {
                let field = if outcome.is_some() {
                    "outcome"
                } else {
                    "outcomeIndex"
                };
                anomaly.get_or_insert((ActivityRowAnomalyKind::UnmappedOutcome, field));
            }
            error => return Err(invalid(error)),
        }
    }
    // Foreign identity never excuses an otherwise fatal validation error and
    // takes precedence over any supported representation anomaly.
    if requested_wallet.is_some_and(|requested| requested != wallet) {
        anomaly = Some((ActivityRowAnomalyKind::ForeignWallet, "proxyWallet"));
    }
    if let Some((kind, field)) = anomaly {
        return Ok(ParsedActivityRow::Anomaly(ActivityRowAnomaly {
            row_index,
            kind,
            field: field.to_owned(),
            wallet,
            source_time,
            activity_type,
            transaction_hash,
            condition_id,
            asset,
            side,
            is_combo,
            raw_row_hash: blake3::hash(raw_row.as_bytes()).to_hex().to_string(),
        }));
    }
    normalize_row(
        RawActivity {
            proxy_wallet: None,
            timestamp: raw.timestamp,
            activity_type: raw.activity_type,
            transaction_hash: raw.transaction_hash,
            condition_id: raw.condition_id,
            asset: raw.asset,
            outcome_index: outcome_index.map(FlexibleU16::Number),
            outcome: raw.outcome,
            side: raw.side,
            price,
            size,
            usdc_size,
            is_combo: raw.is_combo,
        },
        wallet,
        context,
        raw_row,
        row_acceptance,
    )
    .map(ParsedActivityRow::Row)
    .map_err(invalid)
}

fn parse_wallet(
    raw_wallet: Option<String>,
    requested_wallet: Option<WalletAddress>,
    row_index: usize,
) -> Result<WalletAddress, ActivityParseError> {
    let value = raw_wallet.filter(|value| !value.trim().is_empty()).ok_or({
        ActivityParseError::WindowInvalidated(ActivityWindowInvalidation::MissingWallet {
            row_index,
        })
    })?;
    let wallet = WalletAddress::from_hex(value.trim()).map_err(|_| {
        ActivityParseError::WindowInvalidated(ActivityWindowInvalidation::InvalidWallet {
            row_index,
            value: value.clone(),
        })
    })?;
    if let Some(requested_wallet) = requested_wallet
        && wallet != requested_wallet
    {
        return Err(ActivityParseError::WindowInvalidated(
            ActivityWindowInvalidation::WalletMismatch {
                row_index,
                requested_wallet,
                payload_wallet: wallet,
            },
        ));
    }
    Ok(wallet)
}

fn normalize_row(
    raw: RawActivity,
    wallet: WalletAddress,
    context: &ActivityParseContext,
    raw_row: &str,
    row_acceptance: ActivityRowAcceptance,
) -> Result<NormalizedActivity, ActivityValidationError> {
    let activity_type = required_string(raw.activity_type, "type")?;
    let activity_type = ActivityType::from(activity_type);
    let transaction_hash =
        required_string(raw.transaction_hash, "transactionHash")?.to_ascii_lowercase();
    let condition_id = optional_nonempty(raw.condition_id)
        .map(|value| PolymarketConditionId(value.to_ascii_lowercase()));
    let asset = optional_nonempty(raw.asset).map(PolymarketTokenId);
    let side = parse_side(raw.side)?;
    let outcome_label_present = optional_nonempty(raw.outcome).is_some();
    let outcome = parse_outcome(raw.outcome_index, outcome_label_present)?;
    let price_decimal = raw
        .price
        .ok_or(ActivityValidationError::MissingField { field: "price" })?
        .0;
    let price =
        Price::new(price_decimal).map_err(|error| ActivityValidationError::InvalidPrice {
            value: price_decimal,
            reason: error.to_string(),
        })?;
    let share_decimal = raw
        .size
        .ok_or(ActivityValidationError::MissingField { field: "size" })?
        .0;
    let share_amount = ShareAmount::from_decimal_exact(share_decimal).map_err(|error| {
        ActivityValidationError::InvalidShareAmount {
            value: share_decimal,
            reason: error.to_string(),
        }
    })?;
    let collateral_decimal = raw
        .usdc_size
        .ok_or(ActivityValidationError::MissingField { field: "usdcSize" })?
        .0;
    let source_usdc_amount =
        CollateralAmount::from_decimal_exact(collateral_decimal).map_err(|error| {
            ActivityValidationError::InvalidCollateralAmount {
                value: collateral_decimal,
                reason: error.to_string(),
            }
        })?;
    let source_epoch = raw
        .timestamp
        .ok_or(ActivityValidationError::MissingField { field: "timestamp" })?
        .parse()?;
    let source_epoch = normalize_epoch_seconds(source_epoch);
    let source_time = SourceTimestamp(
        time::OffsetDateTime::from_unix_timestamp(source_epoch)
            .map_err(|_| ActivityValidationError::InvalidTimestamp(source_epoch))?,
    );

    validate_type_specific(
        &activity_type,
        condition_id.as_ref(),
        asset.as_ref(),
        outcome,
        outcome_label_present,
        side,
        share_amount,
        raw.is_combo.unwrap_or(false),
        row_acceptance,
    )?;

    Ok(NormalizedActivity {
        activity_type,
        source_id: context.source_id.clone(),
        wallet,
        transaction_hash,
        condition_id,
        asset,
        outcome,
        side,
        price,
        share_amount,
        source_usdc_amount,
        is_combo: raw.is_combo.unwrap_or(false),
        source_time,
        observed_at: context.observed_at.clone(),
        received_at: context.received_at.clone(),
        raw_row_hash: blake3::hash(raw_row.as_bytes()).to_hex().to_string(),
        raw_row_json: raw_row.to_owned(),
        parser_version: ACTIVITY_PARSER_VERSION,
        schema_version: ACTIVITY_SCHEMA_VERSION,
        transport: context.transport,
    })
}

fn normalize_trade_observation(
    raw: RawActivity,
    wallet: WalletAddress,
) -> Result<ActivityTradeObservation, ActivityValidationError> {
    if let Some(activity_type) = optional_nonempty(raw.activity_type)
        && !activity_type.eq_ignore_ascii_case("TRADE")
    {
        return Err(ActivityValidationError::InvalidActivityType {
            value: activity_type,
        });
    }
    let transaction_hash =
        required_string(raw.transaction_hash, "transactionHash")?.to_ascii_lowercase();
    let condition_id = optional_nonempty(raw.condition_id)
        .map(|value| PolymarketConditionId(value.to_ascii_lowercase()))
        .ok_or(ActivityValidationError::MissingField {
            field: "conditionId",
        })?;
    let asset = optional_nonempty(raw.asset)
        .map(PolymarketTokenId)
        .ok_or(ActivityValidationError::MissingField { field: "asset" })?;
    let side =
        parse_side(raw.side)?.ok_or(ActivityValidationError::MissingField { field: "side" })?;
    let outcome_label_present = optional_nonempty(raw.outcome).is_some();
    let outcome = parse_outcome(raw.outcome_index, outcome_label_present)?
        .ok_or(ActivityValidationError::InvalidConditionOutcomeMapping)?;
    let price_decimal = raw
        .price
        .ok_or(ActivityValidationError::MissingField { field: "price" })?
        .0;
    let price =
        Price::new(price_decimal).map_err(|error| ActivityValidationError::InvalidPrice {
            value: price_decimal,
            reason: error.to_string(),
        })?;
    let share_decimal = raw
        .size
        .ok_or(ActivityValidationError::MissingField { field: "size" })?
        .0;
    // Exactness is still validated; zero is allowed (raw-only, #544 fix 2).
    let share_amount = ShareAmount::from_decimal_exact(share_decimal).map_err(|error| {
        ActivityValidationError::InvalidShareAmount {
            value: share_decimal,
            reason: error.to_string(),
        }
    })?;
    let source_epoch = raw
        .timestamp
        .ok_or(ActivityValidationError::MissingField { field: "timestamp" })?
        .parse()?;
    let source_epoch = normalize_epoch_seconds(source_epoch);
    let source_time = SourceTimestamp(
        time::OffsetDateTime::from_unix_timestamp(source_epoch)
            .map_err(|_| ActivityValidationError::InvalidTimestamp(source_epoch))?,
    );
    let group_id = SourceActivityGroupId::derive(SourceActivityGroupComponents {
        activity_type: ActivityType::Trade,
        wallet,
        transaction_hash,
        condition_id: Some(condition_id),
        asset: Some(asset),
        outcome: Some(outcome),
        side: Some(side),
    })
    .map_err(|_| ActivityValidationError::Identity)?;
    Ok(ActivityTradeObservation {
        wallet,
        group_id,
        source_time,
        price,
        share_amount,
        is_combo: raw.is_combo.unwrap_or(false),
    })
}

fn required_string(
    value: Option<String>,
    field: &'static str,
) -> Result<String, ActivityValidationError> {
    let value = value.ok_or(ActivityValidationError::MissingField { field })?;
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Err(ActivityValidationError::EmptyField { field });
    }
    Ok(trimmed.to_owned())
}

fn optional_nonempty(value: Option<String>) -> Option<String> {
    value.and_then(|value| {
        let trimmed = value.trim();
        (!trimmed.is_empty()).then(|| trimmed.to_owned())
    })
}

fn parse_side(value: Option<String>) -> Result<Option<Side>, ActivityValidationError> {
    let Some(value) = optional_nonempty(value) else {
        return Ok(None);
    };
    match value.to_ascii_uppercase().as_str() {
        "BUY" => Ok(Some(Side::Buy)),
        "SELL" => Ok(Some(Side::Sell)),
        _ => Err(ActivityValidationError::InvalidSide { value }),
    }
}

fn parse_outcome(
    value: Option<FlexibleU16>,
    outcome_label_present: bool,
) -> Result<Option<OutcomeId>, ActivityValidationError> {
    let Some(value) = value else {
        if outcome_label_present {
            return Err(ActivityValidationError::InvalidConditionOutcomeMapping);
        }
        return Ok(None);
    };
    let value = value.parse()?;
    if value == 999 && !outcome_label_present {
        return Ok(None);
    }
    Ok(Some(OutcomeId(value)))
}

#[allow(clippy::too_many_arguments)]
fn validate_type_specific(
    activity_type: &ActivityType,
    condition_id: Option<&PolymarketConditionId>,
    asset: Option<&PolymarketTokenId>,
    outcome: Option<OutcomeId>,
    outcome_label_present: bool,
    side: Option<Side>,
    share_amount: ShareAmount,
    is_combo: bool,
    row_acceptance: ActivityRowAcceptance,
) -> Result<(), ActivityValidationError> {
    // A zero-share position-changing row has an arithmetically zero effect and
    // is retained raw-only (#544 fix 2): effect-field validation (mapping,
    // side, asset) applies only to rows that can mutate a position.
    if share_amount == ShareAmount::ZERO {
        return Ok(());
    }
    // A combo row cannot mutate the per-outcome ledger — aggregation keeps its
    // combo classification and effect derivation keeps it raw-only — so the
    // same rule applies. Live capture 2026-09-01 (#544 fix 5): combo REDEEMs
    // carry the 999 outcome sentinel with no label and no side.
    if is_combo {
        return Ok(());
    }
    match activity_type {
        ActivityType::Trade => {
            if condition_id.is_none() && !row_acceptance.mapping_relaxed() {
                return Err(ActivityValidationError::MissingField {
                    field: "conditionId",
                });
            }
            if asset.is_none() && !row_acceptance.mapping_relaxed() {
                return Err(ActivityValidationError::MissingField { field: "asset" });
            }
            if outcome.is_none() {
                return Err(ActivityValidationError::InvalidConditionOutcomeMapping);
            }
            if side.is_none() {
                return Err(ActivityValidationError::MissingField { field: "side" });
            }
        }
        ActivityType::Split | ActivityType::Merge => {
            if condition_id.is_none() && !row_acceptance.mapping_relaxed() {
                return Err(ActivityValidationError::MissingField {
                    field: "conditionId",
                });
            }
        }
        ActivityType::Redeem => {
            if condition_id.is_none() && !row_acceptance.mapping_relaxed() {
                return Err(ActivityValidationError::MissingField {
                    field: "conditionId",
                });
            }
            // The outcome may be absent: the live venue omits it on some
            // redemptions (`outcomeIndex` 999 sentinel with no label); the
            // ledger resolves the burn from funded balances or fails closed
            // (#544 fix 5). A stamped outcome still requires its label.
            if outcome.is_some() && !outcome_label_present {
                return Err(ActivityValidationError::InvalidConditionOutcomeMapping);
            }
        }
        ActivityType::Conversion
        | ActivityType::Reward
        | ActivityType::Deposit
        | ActivityType::Withdrawal
        | ActivityType::Yield
        | ActivityType::MakerRebate
        | ActivityType::TakerRebate
        | ActivityType::ReferralReward
        | ActivityType::Unknown(_) => {}
    }
    Ok(())
}

fn normalize_epoch_seconds(timestamp: i64) -> i64 {
    if timestamp > 9_999_999_999 {
        timestamp / 1_000
    } else {
        timestamp
    }
}

/// Checked-floor projection used only when a version-one frame still requires
/// legacy whole-contract `u64` quantity. Version-two paths retain atomics.
pub fn project_legacy_contract_qty_v1(
    amount: ShareAmount,
) -> Result<ContractQty, ActivityValidationError> {
    amount
        .to_decimal()
        .floor()
        .to_u64()
        .map(ContractQty)
        .ok_or(ActivityValidationError::LegacyProjectionOutOfRange)
}

/// Exact share-times-price sum retained by a reconciled aggregate.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(transparent)]
pub struct PriceWeightedShareAmount(pub Decimal);

/// Lowercase BLAKE3 semantic revision hash over one complete group multiset.
#[derive(Debug, Clone, PartialEq, Eq, Hash, Serialize)]
#[serde(transparent)]
pub struct ActivitySemanticRevision(String);

impl ActivitySemanticRevision {
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl<'de> Deserialize<'de> for ActivitySemanticRevision {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = String::deserialize(deserializer)?;
        let valid = value.len() == 64
            && value
                .bytes()
                .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte));
        if !valid {
            return Err(serde::de::Error::custom(
                "semantic revision must be 64 lowercase hexadecimal characters",
            ));
        }
        Ok(Self(value))
    }
}

/// Persistable aggregate of every same-identity row in one complete response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ActivityAggregate {
    pub group_id: SourceActivityGroupId,
    pub row_count: u64,
    pub share_sum: ShareAmount,
    pub price_weighted_share_sum: PriceWeightedShareAmount,
    pub source_usdc_sum: CollateralAmount,
    pub source_time: SourceTimestamp,
    /// Identical combo classification shared by every member row.
    pub is_combo: bool,
    pub semantic_revision: ActivitySemanticRevision,
}

impl ActivityAggregate {
    #[must_use]
    pub fn semantically_equal(&self, other: &Self) -> bool {
        self.group_id == other.group_id && self.semantic_revision == other.semantic_revision
    }

    #[must_use]
    pub fn compare_revision(&self, other: &Self) -> ActivityRevisionComparison {
        if self.group_id != other.group_id {
            ActivityRevisionComparison::DifferentGroup
        } else if self.semantic_revision == other.semantic_revision {
            ActivityRevisionComparison::Equal
        } else {
            ActivityRevisionComparison::Changed
        }
    }

    /// Exact volume-weighted trade price, derived from the complete aggregate.
    /// `usdcSize` is deliberately not consulted because it is audit evidence,
    /// not the ledger/classification price owner (#544).
    pub fn volume_weighted_price(&self) -> Result<Price, ActivityAggregationError> {
        if self.share_sum == ShareAmount::ZERO {
            return Err(ActivityAggregationError::ZeroShareSum {
                group_id: self.group_id.to_string(),
            });
        }
        let value = self
            .price_weighted_share_sum
            .0
            .checked_div(self.share_sum.to_decimal())
            .ok_or_else(|| ActivityAggregationError::PriceWeightedSumOverflow {
                group_id: self.group_id.to_string(),
            })?;
        Price::new(value).map_err(|_| ActivityAggregationError::InvalidWeightedPrice {
            group_id: self.group_id.to_string(),
            value,
        })
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ActivityRevisionComparison {
    Equal,
    Changed,
    DifferentGroup,
}

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ActivityAggregationError {
    #[error("activity identity: {0}")]
    Identity(#[from] ActivityIdentityError),
    #[error("activity group {group_id} has mixed source timestamps {expected} and {actual}")]
    CausalAmbiguity {
        group_id: String,
        expected: i64,
        actual: i64,
    },
    #[error("activity group {group_id} mixes ordinary and combo rows")]
    MixedComboState { group_id: String },
    #[error("activity group {group_id} has no members")]
    EmptyGroup { group_id: String },
    #[error("activity group {group_id} exact amount overflow")]
    AmountOverflow { group_id: String },
    #[error("activity group {group_id} exact price-weighted sum overflow")]
    PriceWeightedSumOverflow { group_id: String },
    #[error("activity group {group_id} has zero aggregate share amount")]
    ZeroShareSum { group_id: String },
    #[error("activity group {group_id} has invalid volume-weighted price {value}")]
    InvalidWeightedPrice { group_id: String, value: Decimal },
}

/// Group and aggregate one complete fixed-end response without deduplicating
/// member rows that share a time. Returned groups are sorted by version-two key
/// for persistence.
pub fn aggregate_activity_rows(
    rows: &[NormalizedActivity],
) -> Result<Vec<ActivityAggregate>, ActivityAggregationError> {
    let mut groups: HashMap<SourceActivityGroupId, Vec<&NormalizedActivity>> = HashMap::new();
    for row in rows {
        groups.entry(row.group_id()?).or_default().push(row);
    }

    let mut groups: Vec<_> = groups.into_iter().collect();
    groups.sort_by(|(left, _), (right, _)| left.key.0.cmp(&right.key.0));
    groups
        .into_iter()
        .map(|(group_id, members)| aggregate_group(group_id, &members))
        .collect()
}

fn aggregate_group(
    group_id: SourceActivityGroupId,
    members: &[&NormalizedActivity],
) -> Result<ActivityAggregate, ActivityAggregationError> {
    let Some(first) = members.first() else {
        return Err(ActivityAggregationError::EmptyGroup {
            group_id: group_id.to_string(),
        });
    };
    // Source-row accounting counts every listed row, repeated copies included.
    let row_count =
        u64::try_from(members.len()).map_err(|_| ActivityAggregationError::AmountOverflow {
            group_id: group_id.to_string(),
        })?;
    let listing;
    let members = if members
        .iter()
        .all(|member| member.source_time == first.source_time)
    {
        members
    } else {
        listing = earliest_listing(&group_id, members)?;
        listing.as_slice()
    };
    let first = members[0];
    let is_combo = first.is_combo;
    let mut share_sum = ShareAmount::ZERO;
    let mut source_usdc_sum = CollateralAmount::ZERO;
    let mut price_weighted_share_sum = Decimal::ZERO;
    for member in members {
        if member.is_combo != is_combo {
            return Err(ActivityAggregationError::MixedComboState {
                group_id: group_id.to_string(),
            });
        }
        share_sum = share_sum.checked_add(member.share_amount).map_err(|_| {
            ActivityAggregationError::AmountOverflow {
                group_id: group_id.to_string(),
            }
        })?;
        source_usdc_sum = source_usdc_sum
            .checked_add(member.source_usdc_amount)
            .map_err(|_| ActivityAggregationError::AmountOverflow {
                group_id: group_id.to_string(),
            })?;
        let weighted = member
            .share_amount
            .to_decimal()
            .checked_mul(member.price.0)
            .ok_or_else(|| ActivityAggregationError::PriceWeightedSumOverflow {
                group_id: group_id.to_string(),
            })?;
        price_weighted_share_sum =
            price_weighted_share_sum
                .checked_add(weighted)
                .ok_or_else(|| ActivityAggregationError::PriceWeightedSumOverflow {
                    group_id: group_id.to_string(),
                })?;
    }
    let semantic_revision = derive_semantic_revision(&group_id, members)?;
    Ok(ActivityAggregate {
        group_id,
        row_count,
        share_sum,
        price_weighted_share_sum: PriceWeightedShareAmount(price_weighted_share_sum),
        source_usdc_sum,
        source_time: first.source_time.clone(),
        is_combo,
        semantic_revision,
    })
}

/// The venue sometimes lists a transaction's fills a second time, every row
/// repeated 1-8 s later (docs/08, #747). When each later time repeats the
/// earliest time's rows exactly, the group is that earliest listing; any other
/// mix of times stays causally ambiguous (#544). Rows sharing a time are never
/// compared, so equal real fills in one transaction still sum.
fn earliest_listing<'a>(
    group_id: &SourceActivityGroupId,
    members: &[&'a NormalizedActivity],
) -> Result<Vec<&'a NormalizedActivity>, ActivityAggregationError> {
    let mut listings = BTreeMap::<i64, Vec<&'a NormalizedActivity>>::new();
    for member in members {
        listings
            .entry(member.source_time.0.unix_timestamp())
            .or_default()
            .push(member);
    }
    let content = |rows: &[&NormalizedActivity]| {
        let mut content = rows
            .iter()
            .map(|row| {
                (
                    row.share_amount.atomic(),
                    row.price,
                    row.source_usdc_amount.atomic(),
                    row.is_combo,
                )
            })
            .collect::<Vec<_>>();
        content.sort_unstable();
        content
    };
    let mut listings = listings.into_iter();
    let Some((expected, earliest)) = listings.next() else {
        return Err(ActivityAggregationError::EmptyGroup {
            group_id: group_id.to_string(),
        });
    };
    let earliest_content = content(&earliest);
    for (actual, rows) in listings {
        if content(&rows) != earliest_content {
            return Err(ActivityAggregationError::CausalAmbiguity {
                group_id: group_id.to_string(),
                expected,
                actual,
            });
        }
    }
    Ok(earliest)
}

fn derive_semantic_revision(
    group_id: &SourceActivityGroupId,
    members: &[&NormalizedActivity],
) -> Result<ActivitySemanticRevision, ActivityAggregationError> {
    let mut encodings = members
        .iter()
        .map(|member| semantic_row_encoding(member))
        .collect::<Result<Vec<_>, _>>()?;
    encodings.sort();

    let mut hasher = blake3::Hasher::new();
    hasher.update(ACTIVITY_REVISION_DOMAIN);
    hash_component(&mut hasher, group_id.key.0.as_bytes())?;
    hash_component(
        &mut hasher,
        &u64::try_from(members.len())
            .map_err(|_| ActivityIdentityError::ComponentTooLong)?
            .to_be_bytes(),
    )?;
    for encoding in encodings {
        hash_component(&mut hasher, &encoding)?;
    }
    Ok(ActivitySemanticRevision(
        hasher.finalize().to_hex().to_string(),
    ))
}

fn semantic_row_encoding(row: &NormalizedActivity) -> Result<Vec<u8>, ActivityIdentityError> {
    let mut encoder = CanonicalEncoder::default();
    encoder.present(&row.source_time.0.unix_timestamp().to_be_bytes())?;
    encoder.present(&row.share_amount.atomic().to_be_bytes())?;
    encoder.present(row.price.0.normalize().to_string().as_bytes())?;
    encoder.present(if row.is_combo { b"combo" } else { b"ordinary" })?;

    match row.activity_type {
        ActivityType::Trade => {
            encoder.present(b"trade")?;
            encode_effect_components(&mut encoder, row)?;
        }
        ActivityType::Split => {
            encoder.present(b"split")?;
            encode_effect_components(&mut encoder, row)?;
        }
        ActivityType::Merge => {
            encoder.present(b"merge")?;
            encode_effect_components(&mut encoder, row)?;
        }
        ActivityType::Redeem => {
            encoder.present(b"redeem")?;
            encode_effect_components(&mut encoder, row)?;
        }
        ActivityType::Conversion => {
            encoder.present(b"conversion")?;
            encode_effect_components(&mut encoder, row)?;
        }
        ActivityType::Reward
        | ActivityType::Deposit
        | ActivityType::Withdrawal
        | ActivityType::Yield
        | ActivityType::MakerRebate
        | ActivityType::TakerRebate
        | ActivityType::ReferralReward => {
            encoder.present(b"raw_only")?;
        }
        ActivityType::Unknown(_) => {
            encoder.present(b"unknown")?;
            encode_effect_components(&mut encoder, row)?;
        }
    }
    Ok(encoder.finish())
}

fn encode_effect_components(
    encoder: &mut CanonicalEncoder,
    row: &NormalizedActivity,
) -> Result<(), ActivityIdentityError> {
    encoder.optional(row.condition_id.as_ref().map(|value| value.0.as_bytes()))?;
    encoder.optional(row.asset.as_ref().map(|value| value.0.as_bytes()))?;
    let outcome = row.outcome.map(|value| value.0.to_be_bytes());
    encoder.optional(outcome.as_ref().map(<[u8; 2]>::as_slice))?;
    encoder.optional(row.side.map(side_bytes))?;
    Ok(())
}

fn canonical_group_components(
    components: &SourceActivityGroupComponents,
) -> Result<Vec<u8>, ActivityIdentityError> {
    let mut encoder = CanonicalEncoder::default();
    encoder.present(ACTIVITY_GROUP_DOMAIN)?;
    encoder.present(components.activity_type.as_str().as_bytes())?;
    encoder.present(components.wallet.to_string().as_bytes())?;
    encoder.present(components.transaction_hash.as_bytes())?;
    encoder.optional(
        components
            .condition_id
            .as_ref()
            .map(|value| value.0.as_bytes()),
    )?;
    encoder.optional(components.asset.as_ref().map(|value| value.0.as_bytes()))?;
    let outcome = components.outcome.map(|value| value.0.to_be_bytes());
    encoder.optional(outcome.as_ref().map(<[u8; 2]>::as_slice))?;
    encoder.optional(components.side.map(side_bytes))?;
    Ok(encoder.finish())
}

fn side_bytes(side: Side) -> &'static [u8] {
    match side {
        Side::Buy => b"BUY",
        Side::Sell => b"SELL",
    }
}

fn hash_component(hasher: &mut blake3::Hasher, bytes: &[u8]) -> Result<(), ActivityIdentityError> {
    let len = u64::try_from(bytes.len()).map_err(|_| ActivityIdentityError::ComponentTooLong)?;
    hasher.update(&len.to_be_bytes());
    hasher.update(bytes);
    Ok(())
}

#[derive(Default)]
struct CanonicalEncoder {
    bytes: Vec<u8>,
}

impl CanonicalEncoder {
    fn present(&mut self, value: &[u8]) -> Result<(), ActivityIdentityError> {
        self.bytes.push(1);
        self.length_prefixed(value)
    }

    fn optional(&mut self, value: Option<&[u8]>) -> Result<(), ActivityIdentityError> {
        match value {
            Some(value) => self.present(value),
            None => {
                self.bytes.push(0);
                self.bytes.extend_from_slice(&0_u64.to_be_bytes());
                Ok(())
            }
        }
    }

    fn length_prefixed(&mut self, value: &[u8]) -> Result<(), ActivityIdentityError> {
        let len =
            u64::try_from(value.len()).map_err(|_| ActivityIdentityError::ComponentTooLong)?;
        self.bytes.extend_from_slice(&len.to_be_bytes());
        self.bytes.extend_from_slice(value);
        Ok(())
    }

    fn finish(self) -> Vec<u8> {
        self.bytes
    }
}

#[cfg(test)]
mod tests {
    #![allow(clippy::expect_used, clippy::unwrap_used)]

    use super::*;

    fn wallet() -> WalletAddress {
        WalletAddress::from_hex("0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa").unwrap()
    }

    fn components() -> SourceActivityGroupComponents {
        SourceActivityGroupComponents {
            activity_type: ActivityType::Trade,
            wallet: wallet(),
            transaction_hash: "0xabc".to_owned(),
            condition_id: Some(PolymarketConditionId("0xcondition".to_owned())),
            asset: Some(PolymarketTokenId("123".to_owned())),
            outcome: Some(OutcomeId(0)),
            side: Some(Side::Buy),
        }
    }

    #[test]
    fn canonical_components_are_delimiter_safe() {
        let mut first = CanonicalEncoder::default();
        first.present(b"ab").unwrap();
        first.present(b"c").unwrap();
        let mut second = CanonicalEncoder::default();
        second.present(b"a").unwrap();
        second.present(b"bc").unwrap();
        assert_ne!(first.finish(), second.finish());

        let mut absent = CanonicalEncoder::default();
        absent.optional(None).unwrap();
        let mut empty = CanonicalEncoder::default();
        empty.optional(Some(b"")).unwrap();
        assert_ne!(absent.finish(), empty.finish());

        let mut left_components = components();
        left_components.transaction_hash = "0xab".to_owned();
        left_components.condition_id = Some(PolymarketConditionId("c".to_owned()));
        let mut right_components = components();
        right_components.transaction_hash = "0xa".to_owned();
        right_components.condition_id = Some(PolymarketConditionId("bc".to_owned()));
        assert_ne!(
            canonical_group_components(&left_components).unwrap(),
            canonical_group_components(&right_components).unwrap()
        );
    }

    #[test]
    fn stored_group_rejects_component_tampering() {
        let group = SourceActivityGroupId::derive(components()).unwrap();
        let mut stored = serde_json::to_value(group).unwrap();
        stored["components"]["transaction_hash"] = serde_json::json!("0xchanged");
        assert!(serde_json::from_value::<SourceActivityGroupId>(stored).is_err());
    }

    #[test]
    fn legacy_projection_is_checked_floor_for_v1_only() {
        assert_eq!(
            project_legacy_contract_qty_v1(ShareAmount::from_atomic(18_550_000)).unwrap(),
            ContractQty(18)
        );
        assert_eq!(
            project_legacy_contract_qty_v1(ShareAmount::from_atomic(1)).unwrap(),
            ContractQty(0)
        );
    }

    #[test]
    fn exact_decimal_preserves_excess_precision_number_token() {
        // Plain-serde f64 routing rounds this to 10000000000000 (loses one atomic
        // share); the raw-lexeme path must keep it exact (#544 review).
        let row = r#"{"size":10000000000000.000001}"#;
        #[derive(Deserialize)]
        struct Probe {
            size: ExactDecimal,
        }
        let probe: Probe = serde_json::from_str(row).unwrap();
        assert_eq!(
            probe.size.0,
            Decimal::from_str_exact("10000000000000.000001").unwrap()
        );
    }

    #[test]
    fn exact_decimal_rejects_scientific_and_overflow_tokens() {
        #[derive(Deserialize)]
        struct Probe {
            #[allow(dead_code)]
            size: ExactDecimal,
        }
        // Scientific notation hides excess precision behind rounding: reject.
        assert!(serde_json::from_str::<Probe>(r#"{"size":1.00000000000000000001e13}"#).is_err());
        // A quoted magnitude beyond Decimal must reject, not panic or saturate.
        assert!(
            serde_json::from_str::<Probe>(r#"{"size":"79228162514264337593543950335999"}"#)
                .is_err()
        );
    }

    #[test]
    fn share_amount_rejects_decimal_max_without_panicking() {
        // Decimal::MAX * ATOMIC_SCALE overflowed with a panicking multiply before
        // the checked_mul fix (#544 review).
        assert!(ShareAmount::from_decimal_exact(Decimal::MAX).is_err());
    }

    #[test]
    fn websocket_observation_derives_rest_group_without_inventing_missing_fields() {
        let raw = br#"{"proxyWallet":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","conditionId":"0xcondition","asset":"123","side":"BUY","size":"5","price":"0.5","timestamp":"1704067200","transactionHash":"0xABC","outcomeIndex":"0"}"#;
        let observation = parse_activity_trade_observation(raw).unwrap();
        assert_eq!(observation.wallet, wallet());
        assert_eq!(observation.source_time.0.unix_timestamp(), 1_704_067_200);
        assert_eq!(observation.group_id.components(), &components());
    }

    #[test]
    fn websocket_observation_rejects_non_trade_and_missing_asset() {
        let non_trade = br#"{"proxyWallet":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","type":"SPLIT","conditionId":"0xcondition","asset":"123","side":"BUY","size":"5","price":"0.5","timestamp":"1704067200","transactionHash":"0xabc","outcomeIndex":"0"}"#;
        assert!(parse_activity_trade_observation(non_trade).is_err());
        let missing_asset = br#"{"proxyWallet":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","conditionId":"0xcondition","side":"BUY","size":"5","price":"0.5","timestamp":"1704067200","transactionHash":"0xabc","outcomeIndex":"0"}"#;
        assert!(parse_activity_trade_observation(missing_asset).is_err());
    }

    fn listed_row(raw: &str) -> NormalizedActivity {
        let context = ActivityParseContext {
            source_id: SourceId("polymarket-activity-test".to_owned()),
            observed_at: SourceTimestamp(
                time::OffsetDateTime::from_unix_timestamp(1_731_582_900).unwrap(),
            ),
            received_at: ReceivedAt(
                time::OffsetDateTime::from_unix_timestamp(1_731_582_901).unwrap(),
            ),
            transport: ActivityTransport::Rest,
        };
        parse_activity_row(raw.as_bytes(), None, &context).unwrap()
    }

    fn fill(time: i64, size: &str, usdc: &str, combo: bool) -> NormalizedActivity {
        listed_row(&format!(
            r#"{{"proxyWallet":"0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","timestamp":{time},"conditionId":"0xcondition","type":"TRADE","size":{size},"usdcSize":{usdc},"transactionHash":"0xabc","price":0.5,"asset":"123","side":"BUY","outcomeIndex":0,"isCombo":{combo}}}"#
        ))
    }

    #[test]
    fn a_fill_listed_again_later_counts_once_at_the_earliest_time() {
        // Live capture 2026-10-07 (wallet 0x9f47f1…, tx 0x0493b71e…): the venue lists one
        // fill twice, the copy 2 s later; on-chain the shares moved once, in block
        // 64,272,719 at 1731582862 (#747).
        let original = r#"{"proxyWallet":"0x9f47f1fcb1701bf9eaf31236ad39875e5d60af93","timestamp":1731582862,"conditionId":"0x339ea91e747d04777adfb737a264debeddd1b90f527abe02ce2cbee395455169","type":"TRADE","size":48.93,"usdcSize":1.02753,"transactionHash":"0x0493b71ef43397afe8291d7353ad9aad6c2166e9c99eeebea65d64bb8e326836","price":0.021,"asset":"35255375360012657117305792246090443224690221462734865996427532233323562581158","side":"SELL","outcomeIndex":0,"outcome":"Yes"}"#;
        let rows = [
            listed_row(original),
            listed_row(&original.replace("1731582862", "1731582864")),
        ];
        let alone = aggregate_activity_rows(&rows[..1]).unwrap();
        let listed = aggregate_activity_rows(&rows).unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].row_count, 2);
        assert_eq!(
            ActivityAggregate {
                row_count: 1,
                ..listed[0].clone()
            },
            alone[0]
        );
        let reversed = [rows[1].clone(), rows[0].clone()];
        assert_eq!(aggregate_activity_rows(&reversed).unwrap(), listed);
    }

    #[test]
    fn only_exact_later_copies_of_the_earliest_listing_aggregate() {
        let earliest = [fill(10, "1", "0.5", false), fill(10, "2", "1", false)];
        let once = aggregate_activity_rows(&earliest).unwrap().remove(0);
        for times in [vec![12], vec![12, 15]] {
            let mut rows = earliest.to_vec();
            for time in &times {
                rows.extend([fill(*time, "2", "1", false), fill(*time, "1", "0.5", false)]);
            }
            let listed = aggregate_activity_rows(&rows).unwrap().remove(0);
            assert_eq!(listed.row_count, 2 * (1 + times.len() as u64));
            assert_eq!(
                ActivityAggregate {
                    row_count: 2,
                    ..listed
                },
                once
            );
        }
        let six = (0..6)
            .map(|_| fill(20, "1", "0.5", false))
            .collect::<Vec<_>>();
        let mut twelve = six.clone();
        twelve.extend((0..6).map(|_| fill(26, "1", "0.5", false)));
        assert_eq!(
            ActivityAggregate {
                row_count: 6,
                ..aggregate_activity_rows(&twelve).unwrap().remove(0)
            },
            aggregate_activity_rows(&six).unwrap().remove(0)
        );
        for later in [
            vec![fill(12, "1", "0.5", false), fill(12, "3", "1", false)],
            vec![fill(12, "1", "0.5", false), fill(12, "2", "1.5", false)],
            vec![fill(12, "1", "0.5", false), fill(12, "2", "1", true)],
            vec![fill(12, "1", "0.5", false), {
                let mut repriced = fill(12, "2", "1", false);
                repriced.price = Price(Decimal::new(6, 1));
                repriced
            }],
            vec![fill(12, "1", "0.5", false)],
            vec![
                fill(12, "1", "0.5", false),
                fill(12, "2", "1", false),
                fill(12, "2", "1", false),
            ],
        ] {
            let mut rows = earliest.to_vec();
            rows.extend(later);
            assert!(matches!(
                aggregate_activity_rows(&rows),
                Err(ActivityAggregationError::CausalAmbiguity {
                    expected: 10,
                    actual: 12,
                    ..
                })
            ));
        }
    }

    #[test]
    fn zero_share_position_changing_rows_are_raw_only_not_errors() {
        // Live capture 2026-09-01 (wallet 0xfd9b76…, 108 such rows): zero-burn
        // REDEEM legs for empty outcome sides. Zero effect ⇒ raw-only (#544).
        let row = r#"{"proxyWallet":"0xfd9b763674cb096cacec059fcfe60ae82aae09e8","timestamp":1783529873,"conditionId":"0x945561381b820840a1876a9bbacc5e702c50a91ac40936870988d00159d281d6","type":"REDEEM","size":0,"usdcSize":0,"transactionHash":"0x83e3a30760ec2c4cc7a59a44cd54c64f486e8da924427ee7c46c2eb240ac26af","price":0,"asset":"","side":"","outcomeIndex":0}"#;
        let context = ActivityParseContext {
            source_id: SourceId("polymarket-activity-test".to_owned()),
            observed_at: SourceTimestamp(
                time::OffsetDateTime::from_unix_timestamp(1_783_529_873).unwrap(),
            ),
            received_at: ReceivedAt(
                time::OffsetDateTime::from_unix_timestamp(1_783_529_874).unwrap(),
            ),
            transport: ActivityTransport::Rest,
        };
        let parsed = parse_activity_row(
            row.as_bytes(),
            Some(WalletAddress::from_hex("0xfd9b763674cb096cacec059fcfe60ae82aae09e8").unwrap()),
            &context,
        )
        .unwrap();
        assert_eq!(parsed.share_amount, ShareAmount::ZERO);
        assert!(!parsed.is_ordinary_position_change());
        assert!(!parsed.requires_wallet_fence());

        // Zero CONVERSION: no fence; zero-effect raw retention.
        let conv = row.replace("\"type\":\"REDEEM\"", "\"type\":\"CONVERSION\"");
        let parsed = parse_activity_row(
            conv.as_bytes(),
            Some(WalletAddress::from_hex("0xfd9b763674cb096cacec059fcfe60ae82aae09e8").unwrap()),
            &context,
        )
        .unwrap();
        assert!(!parsed.requires_wallet_fence());

        // Negative stays a hard error.
        let neg = row.replace("\"size\":0", "\"size\":-1");
        assert!(
            parse_activity_row(
                neg.as_bytes(),
                Some(
                    WalletAddress::from_hex("0xfd9b763674cb096cacec059fcfe60ae82aae09e8").unwrap()
                ),
                &context,
            )
            .is_err()
        );
    }

    #[test]
    fn combo_redeem_with_outcome_sentinel_is_raw_only_not_an_error() {
        // Live capture 2026-09-01 (wallet 0xc0f89d…, tx 0x26d6a353…): a combo
        // ("A AND B") redemption carries outcomeIndex 999 with an empty
        // outcome label, an empty side, and a zero-padded composite condition
        // id. A combo row cannot mutate the per-outcome ledger, so it is
        // retained raw-only instead of failing the page (#544 fix 5).
        let row = r#"{"proxyWallet":"0xc0f89d4e30b3ab40ab1f1979ebdcf8a02c39ae2e","timestamp":1788267565,"conditionId":"0x03b3a79f3835495dcd640b7b083a15aff70000000000000000000000000000","type":"REDEEM","size":61.365568,"usdcSize":61.365568,"transactionHash":"0x26d6a3534b70404ec37034669852f22ccbfea587a381cc745088011779e53ac1","price":0,"asset":"1674361054535973225327180188452138060703688165104420239139655208134273662976","side":"","outcomeIndex":999,"outcome":"","isCombo":true}"#;
        let context = ActivityParseContext {
            source_id: SourceId("polymarket-activity-test".to_owned()),
            observed_at: SourceTimestamp(
                time::OffsetDateTime::from_unix_timestamp(1_788_267_565).unwrap(),
            ),
            received_at: ReceivedAt(
                time::OffsetDateTime::from_unix_timestamp(1_788_267_566).unwrap(),
            ),
            transport: ActivityTransport::Rest,
        };
        let wallet = WalletAddress::from_hex("0xc0f89d4e30b3ab40ab1f1979ebdcf8a02c39ae2e").unwrap();
        let parsed = parse_activity_row(row.as_bytes(), Some(wallet), &context).unwrap();
        assert!(parsed.is_combo);
        assert_eq!(parsed.outcome, None);
        assert_ne!(parsed.share_amount, ShareAmount::ZERO);
        assert!(!parsed.is_ordinary_position_change());
        assert!(!parsed.requires_wallet_fence());

        // The same sentinel also appears on ordinary redemptions (191 of
        // 299,175 live rows, 17 of 79 watchlist wallets): they parse with no
        // outcome and the ledger resolves the burn from funded balances.
        let ordinary = row.replace("\"isCombo\":true", "\"isCombo\":false");
        let parsed = parse_activity_row(ordinary.as_bytes(), Some(wallet), &context).unwrap();
        assert!(!parsed.is_combo);
        assert_eq!(parsed.outcome, None);
    }

    #[test]
    fn ordinary_redeem_with_outcome_sentinel_parses_without_an_outcome() {
        // Live capture 2026-09-01 (wallet 0xe8ca3f…, tx 0xb66608c7…): an
        // ordinary binary-market redemption whose outcome the venue did not
        // stamp — outcomeIndex 999, empty label, empty side, empty asset,
        // winner-priced payout (usdcSize == size). 191 such rows across 17 of
        // 79 live watchlist wallets (#544 fix 5).
        let row = r#"{"proxyWallet":"0xe8ca3f758c93f44f3ec210542ab78afb7c0bcccb","timestamp":1784121881,"conditionId":"0x39e04bf6b09df29f9846fcf08aeb1cb364b498c0eaa2526e17cb8ca82fdc0a5b","type":"REDEEM","size":192.1,"usdcSize":192.1,"transactionHash":"0xb66608c7462c05cda63304cc28a36ade79618cd02038f325ef0736568607bf5c","price":0,"asset":"","side":"","outcomeIndex":999,"outcome":""}"#;
        let context = ActivityParseContext {
            source_id: SourceId("polymarket-activity-test".to_owned()),
            observed_at: SourceTimestamp(
                time::OffsetDateTime::from_unix_timestamp(1_784_121_881).unwrap(),
            ),
            received_at: ReceivedAt(
                time::OffsetDateTime::from_unix_timestamp(1_784_121_882).unwrap(),
            ),
            transport: ActivityTransport::Rest,
        };
        let wallet = WalletAddress::from_hex("0xe8ca3f758c93f44f3ec210542ab78afb7c0bcccb").unwrap();
        let parsed = parse_activity_row(row.as_bytes(), Some(wallet), &context).unwrap();
        assert_eq!(parsed.outcome, None);
        assert_ne!(parsed.share_amount, ShareAmount::ZERO);
        assert!(!parsed.requires_wallet_fence());

        // A stamped outcome with a missing label remains a hard error.
        let stamped = row.replace("\"outcomeIndex\":999", "\"outcomeIndex\":1");
        assert!(parse_activity_row(stamped.as_bytes(), Some(wallet), &context).is_err());
    }

    fn anomaly_context() -> ActivityParseContext {
        let timestamp = time::OffsetDateTime::from_unix_timestamp(100).unwrap();
        ActivityParseContext {
            source_id: SourceId("fixture".to_owned()),
            observed_at: SourceTimestamp(timestamp),
            received_at: ReceivedAt(timestamp),
            transport: ActivityTransport::Rest,
        }
    }

    fn anomaly_test_row() -> serde_json::Value {
        serde_json::json!({
            "proxyWallet": "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "timestamp": 50, "type": "TRADE", "transactionHash": "0xABC",
            "conditionId": "0xAAA", "asset": "123", "side": "BUY",
            "outcomeIndex": 0, "outcome": "Yes", "price": "0.5",
            "size": "1", "usdcSize": "0.5", "isCombo": false
        })
    }

    #[test]
    #[allow(clippy::panic)]
    fn anomaly_modes_salvage_only_representation_failures_and_preserve_valid_rows() {
        use ActivityRowAcceptance::{Acquisition3, Acquisition4, Strict, StrictWithAnomalies};
        use ActivityRowAnomalyKind::{PriceOutOfRange, UnmappedOutcome, UnrepresentableDecimal};
        let wallet = WalletAddress([0xaa; 20]);
        let context = anomaly_context();
        let valid = anomaly_test_row();
        let valid_raw = serde_json::to_vec(&vec![valid.clone()]).unwrap();
        let expected = parse_activity_response(&valid_raw, wallet, &context).unwrap();
        for mode in [Strict, Acquisition3, StrictWithAnomalies, Acquisition4] {
            assert_eq!(
                mode.mapping_relaxed(),
                matches!(mode, Acquisition3 | Acquisition4)
            );
            assert_eq!(mode.foreign_wallet_enabled(), mode == Acquisition4);
            assert_eq!(
                mode.salvage_enabled(),
                matches!(mode, StrictWithAnomalies | Acquisition4)
            );
            let parsed =
                parse_activity_response_with_acceptance(&valid_raw, wallet, &context, mode)
                    .unwrap();
            assert_eq!(parsed, expected);
            assert_eq!(
                serde_json::to_vec(&parsed).unwrap(),
                serde_json::to_vec(&expected).unwrap()
            );
            assert!(
                !serde_json::to_string(&parsed)
                    .unwrap()
                    .contains("anomalies")
            );
        }
        for (field, value, kind) in [
            ("price", serde_json::json!("1.1"), PriceOutOfRange),
            ("price", serde_json::json!("-0.1"), PriceOutOfRange),
            (
                "outcomeIndex",
                serde_json::json!("invalid"),
                UnmappedOutcome,
            ),
            ("outcomeIndex", serde_json::json!(65536), UnmappedOutcome),
            ("outcomeIndex", serde_json::json!(-1), UnmappedOutcome),
            ("outcomeIndex", serde_json::json!(null), UnmappedOutcome),
            (
                "price",
                serde_json::json!("4.212e-7"),
                UnrepresentableDecimal,
            ),
            (
                "size",
                serde_json::json!("1000000000000000000000000000000"),
                UnrepresentableDecimal,
            ),
            (
                "usdcSize",
                serde_json::json!("4.212e-7"),
                UnrepresentableDecimal,
            ),
        ] {
            let mut bad = valid.clone();
            bad[field] = value;
            let raw_row = serde_json::to_vec(&bad).unwrap();
            let raw = serde_json::to_vec(&vec![valid.clone(), bad, valid.clone()]).unwrap();
            let strict_error = parse_activity_response(&raw, wallet, &context).unwrap_err();
            for mode in [Strict, Acquisition3] {
                assert_eq!(
                    parse_activity_response_with_acceptance(&raw, wallet, &context, mode)
                        .unwrap_err(),
                    strict_error
                );
            }
            for mode in [StrictWithAnomalies, Acquisition4] {
                let parsed =
                    parse_activity_response_with_acceptance(&raw, wallet, &context, mode).unwrap();
                assert_eq!(parsed.rows, vec![expected.rows[0].clone(); 2]);
                assert_eq!(parsed.aggregates().unwrap().len(), 1);
                let anomaly = &parsed.anomalies[0];
                assert_eq!(parsed.anomalies.len(), 1);
                assert_eq!(
                    (anomaly.row_index, anomaly.kind, anomaly.field.as_str()),
                    (1, kind, field)
                );
                assert_eq!(
                    anomaly.raw_row_hash,
                    blake3::hash(&raw_row).to_hex().to_string()
                );
                assert_eq!(anomaly.transaction_hash, "0xabc");
                assert_eq!(
                    anomaly.condition_id,
                    Some(PolymarketConditionId("0xaaa".to_owned()))
                );
                let ParsedActivityRow::Anomaly(single) =
                    parse_activity_row_with_acceptance(&raw_row, None, &context, mode).unwrap()
                else {
                    panic!("expected anomaly");
                };
                assert_eq!(single.row_index, 0);
                assert_eq!(single.raw_row_hash, anomaly.raw_row_hash);
                let wire = serde_json::to_value(anomaly).unwrap();
                assert_eq!(wire.as_object().unwrap().len(), 12);
                assert_eq!(
                    serde_json::from_value::<ActivityRowAnomaly>(wire).unwrap(),
                    *anomaly
                );
                assert_eq!(
                    serde_json::from_slice::<NormalizedActivityWindow>(
                        &serde_json::to_vec(&parsed).unwrap()
                    )
                    .unwrap(),
                    parsed
                );
            }
        }
    }

    #[test]
    fn anomaly_outcomes_validate_before_zero_share_and_combo_exemptions() {
        for (zero, combo) in [(true, false), (false, true)] {
            for activity_type in ["TRADE", "REDEEM"] {
                for missing_index in [false, true] {
                    let mut row = anomaly_test_row();
                    row["type"] = serde_json::json!(activity_type);
                    row["size"] = serde_json::json!(if zero { "0" } else { "1" });
                    row["isCombo"] = serde_json::json!(combo);
                    row["outcomeIndex"] =
                        serde_json::json!(if missing_index { None } else { Some("invalid") });
                    let raw = serde_json::to_vec(&vec![row.clone()]).unwrap();
                    for mode in [
                        ActivityRowAcceptance::Strict,
                        ActivityRowAcceptance::Acquisition3,
                        ActivityRowAcceptance::StrictWithAnomalies,
                        ActivityRowAcceptance::Acquisition4,
                    ] {
                        let parsed = parse_activity_response_with_acceptance(
                            &raw,
                            WalletAddress([0xaa; 20]),
                            &anomaly_context(),
                            mode,
                        );
                        if mode.salvage_enabled() {
                            assert_eq!(
                                parsed.unwrap().anomalies[0].kind,
                                ActivityRowAnomalyKind::UnmappedOutcome
                            );
                        } else {
                            assert!(parsed.is_err());
                        }
                        let mut sentinel = row.clone();
                        sentinel["outcomeIndex"] = serde_json::json!(999);
                        sentinel.as_object_mut().unwrap().remove("outcome");
                        let parsed = parse_activity_response_with_acceptance(
                            &serde_json::to_vec(&vec![sentinel]).unwrap(),
                            WalletAddress([0xaa; 20]),
                            &anomaly_context(),
                            mode,
                        )
                        .unwrap();
                        assert_eq!(parsed.rows.len(), 1);
                        assert!(parsed.anomalies.is_empty());
                    }
                }
            }
        }
        for activity_type in ["TRADE", "REDEEM"] {
            let mut row = anomaly_test_row();
            row["type"] = serde_json::json!(activity_type);
            row.as_object_mut().unwrap().remove("outcome");
            if activity_type == "TRADE" {
                row.as_object_mut().unwrap().remove("outcomeIndex");
            }
            let raw = serde_json::to_vec(&vec![row]).unwrap();
            for mode in [
                ActivityRowAcceptance::Strict,
                ActivityRowAcceptance::Acquisition3,
                ActivityRowAcceptance::StrictWithAnomalies,
                ActivityRowAcceptance::Acquisition4,
            ] {
                let parsed = parse_activity_response_with_acceptance(
                    &raw,
                    WalletAddress([0xaa; 20]),
                    &anomaly_context(),
                    mode,
                );
                if !mode.salvage_enabled() {
                    assert!(parsed.is_err());
                    continue;
                }
                let parsed = parsed.unwrap();
                assert_eq!(
                    parsed.anomalies[0].kind,
                    ActivityRowAnomalyKind::UnmappedOutcome
                );
                assert_eq!(
                    parsed.anomalies[0].field,
                    if activity_type == "TRADE" {
                        "outcomeIndex"
                    } else {
                        "outcome"
                    }
                );
            }
        }
    }

    #[test]
    fn anomaly_modes_reject_unsupported_defects_even_beside_salvageable_ones() {
        for (field, value) in [
            ("proxyWallet", serde_json::json!(null)),
            ("proxyWallet", serde_json::json!("invalid")),
            (
                "proxyWallet",
                serde_json::json!("0x1111111111111111111111111111111111111111"),
            ),
            ("timestamp", serde_json::json!(null)),
            ("timestamp", serde_json::json!("invalid")),
            ("timestamp", serde_json::json!(i64::MIN)),
            ("type", serde_json::json!(null)),
            ("type", serde_json::json!("")),
            ("transactionHash", serde_json::json!(null)),
            ("transactionHash", serde_json::json!("")),
            ("side", serde_json::json!("invalid")),
            ("side", serde_json::json!(null)),
            ("isCombo", serde_json::json!("true")),
            ("price", serde_json::json!(null)),
            ("size", serde_json::json!(null)),
            ("usdcSize", serde_json::json!(null)),
            ("size", serde_json::json!("-1")),
            ("usdcSize", serde_json::json!("-1")),
            ("size", serde_json::json!("0.0000001")),
            ("usdcSize", serde_json::json!("0.0000001")),
            ("size", serde_json::json!("18446744073710")),
            ("usdcSize", serde_json::json!("18446744073710")),
            ("outcomeIndex", serde_json::json!(true)),
            ("outcomeIndex", serde_json::json!({})),
        ] {
            for defect in [
                None,
                Some(("price", "1.1")),
                Some(("outcomeIndex", "invalid")),
                Some(("usdcSize", "4.212e-7")),
            ] {
                if defect.is_some_and(|(salvaged_field, _)| salvaged_field == field) {
                    continue;
                }
                let mut bad = anomaly_test_row();
                bad[field] = value.clone();
                if let Some((field, value)) = defect {
                    bad[field] = serde_json::json!(value);
                }
                if field != "proxyWallet" {
                    let own = serde_json::to_vec(&[bad.clone()]).unwrap();
                    let mut foreign = bad.clone();
                    foreign["proxyWallet"] =
                        serde_json::json!("0x1111111111111111111111111111111111111111");
                    let foreign = serde_json::to_vec(&[foreign]).unwrap();
                    let parse = |raw: &[u8]| {
                        parse_activity_response_with_acceptance(
                            raw,
                            wallet(),
                            &anomaly_context(),
                            ActivityRowAcceptance::Acquisition4,
                        )
                    };
                    assert_eq!(parse(&foreign).unwrap_err(), parse(&own).unwrap_err());
                }
                let raw =
                    serde_json::to_vec(&vec![anomaly_test_row(), bad, anomaly_test_row()]).unwrap();
                for mode in [
                    ActivityRowAcceptance::Strict,
                    ActivityRowAcceptance::Acquisition3,
                    ActivityRowAcceptance::StrictWithAnomalies,
                    ActivityRowAcceptance::Acquisition4,
                ] {
                    let parsed = parse_activity_response_with_acceptance(
                        &raw,
                        WalletAddress([0xaa; 20]),
                        &anomaly_context(),
                        mode,
                    );
                    if mode == ActivityRowAcceptance::Acquisition4
                        && field == "proxyWallet"
                        && value == "0x1111111111111111111111111111111111111111"
                    {
                        let parsed = parsed.unwrap();
                        assert_eq!(parsed.rows.len(), 2);
                        assert_eq!(parsed.anomalies.len(), 1);
                        let anomaly = &parsed.anomalies[0];
                        assert_eq!(anomaly.kind, ActivityRowAnomalyKind::ForeignWallet);
                        assert_eq!(anomaly.wallet, WalletAddress([0x11; 20]));
                        assert_eq!(anomaly.field, "proxyWallet");
                        assert_eq!(anomaly.row_index, 1);
                    } else {
                        assert!(parsed.is_err(), "{field}, {defect:?}, {mode:?}");
                    }
                }
            }
        }
        for raw in [b"[".as_slice(), b"{}", b"[true]"] {
            for mode in [
                ActivityRowAcceptance::Strict,
                ActivityRowAcceptance::Acquisition3,
                ActivityRowAcceptance::StrictWithAnomalies,
                ActivityRowAcceptance::Acquisition4,
            ] {
                assert!(
                    parse_activity_response_with_acceptance(
                        raw,
                        WalletAddress([0xaa; 20]),
                        &anomaly_context(),
                        mode
                    )
                    .is_err()
                );
            }
        }
    }

    #[test]
    #[allow(clippy::panic)]
    fn anomaly_modes_preserve_decimal_lexemes_and_enforce_json_numeric_range() {
        let row = serde_json::to_string(&anomaly_test_row()).unwrap();
        for mode in [
            ActivityRowAcceptance::StrictWithAnomalies,
            ActivityRowAcceptance::Acquisition4,
        ] {
            let precise = row.replace("\"size\":\"1\"", "\"size\":10000000000000.000001");
            let parsed = parse_activity_row_with_acceptance(
                precise.as_bytes(),
                None,
                &anomaly_context(),
                mode,
            )
            .unwrap();
            let ParsedActivityRow::Row(parsed) = parsed else {
                panic!("expected exact row");
            };
            assert_eq!(parsed.share_amount.atomic(), 10_000_000_000_000_000_001);
            for token in ["4.212e-7", "\"1e400\""] {
                let scientific =
                    row.replace("\"usdcSize\":\"0.5\"", &format!("\"usdcSize\":{token}"));
                let ParsedActivityRow::Anomaly(anomaly) = parse_activity_row_with_acceptance(
                    scientific.as_bytes(),
                    None,
                    &anomaly_context(),
                    mode,
                )
                .unwrap() else {
                    panic!("expected anomaly");
                };
                assert_eq!(anomaly.kind, ActivityRowAnomalyKind::UnrepresentableDecimal);
            }
            for token in ["1e400", "-1e400"] {
                let overflow =
                    row.replace("\"usdcSize\":\"0.5\"", &format!("\"usdcSize\":{token}"));
                assert!(
                    parse_activity_row_with_acceptance(
                        overflow.as_bytes(),
                        None,
                        &anomaly_context(),
                        mode
                    )
                    .is_err()
                );
                assert!(
                    parse_activity_response_with_acceptance(
                        format!("[{overflow}]").as_bytes(),
                        WalletAddress([0xaa; 20]),
                        &anomaly_context(),
                        mode
                    )
                    .is_err()
                );
            }
        }
    }

    #[test]
    fn anomaly_acceptance_keeps_mapping_relaxation_independent() {
        for missing in ["conditionId", "asset"] {
            let mut row = anomaly_test_row();
            row.as_object_mut().unwrap().remove(missing);
            for price in ["0.5", "1.1"] {
                row["price"] = serde_json::json!(price);
                let raw = serde_json::to_vec(&vec![row.clone()]).unwrap();
                assert!(
                    parse_activity_response_with_acceptance(
                        &raw,
                        wallet(),
                        &anomaly_context(),
                        ActivityRowAcceptance::StrictWithAnomalies
                    )
                    .is_err()
                );
                let parsed = parse_activity_response_with_acceptance(
                    &raw,
                    wallet(),
                    &anomaly_context(),
                    ActivityRowAcceptance::Acquisition4,
                )
                .unwrap();
                assert_eq!(parsed.rows.len(), usize::from(price == "0.5"));
                assert_eq!(parsed.anomalies.len(), usize::from(price == "1.1"));
            }
        }
    }
}
