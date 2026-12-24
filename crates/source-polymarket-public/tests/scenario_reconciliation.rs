#![allow(clippy::expect_used, clippy::unwrap_used)]

use std::collections::{BTreeSet, HashMap};

use pe_core_types::{
    OutcomeId, PolymarketConditionId, PolymarketTokenId, ReceivedAt, ShareAmount, SourceId,
    SourceTimestamp, WalletAddress,
};
use pe_source_polymarket_public::activity::ActivityRowAcceptance;
use pe_source_polymarket_public::{
    ACTIVITY_MAX_OFFSET, ActivityAssetMapping, ActivityParseContext, ActivityReadError,
    ActivityRowAnomalyKind, ActivityTransport, FixtureFetcher, PolymarketEndpoint,
    PositionClassification, PositionPartition, PositionReadError, RECONCILIATION_PAGE_LIMIT,
    VerifiedTokenIdentity, aggregate_activity_rows, fetch_complete_activity,
    fetch_complete_activity_semantic, fetch_complete_positions, parse_activity_response,
};
use rust_decimal::Decimal;
use serde_json::{Value, json};
use time::OffsetDateTime;

const BASE: &str = "https://api.example.com";
const WALLET: &str = "0xfd9b763674cb096cacec059fcfe60ae82aae09e8";
const CONDITION: &str = "0x3f19d2f61d608fca86bbeab555dc434e41eb81d92d9e4a1c2c42c8cff35075ac";
const ASSET: &str = "82474696549130542383104061200782087590711637544881666586439653268073770672093";

fn wallet() -> WalletAddress {
    WalletAddress::from_hex(WALLET).unwrap()
}

fn activity_row(timestamp: i64, transaction: String, asset: String, outcome: u16) -> Value {
    json!({
        "proxyWallet": WALLET,
        "timestamp": timestamp,
        "conditionId": format!("0xcondition{outcome}"),
        "type": "TRADE",
        "size": "1.000000",
        "usdcSize": "0.500000",
        "transactionHash": transaction,
        "price": "0.500000",
        "asset": asset,
        "side": "BUY",
        "outcomeIndex": outcome,
        "outcome": format!("Outcome {outcome}"),
        "isCombo": false
    })
}

fn context() -> ActivityParseContext {
    let now = OffsetDateTime::from_unix_timestamp(200).unwrap();
    ActivityParseContext {
        source_id: SourceId("test".to_owned()),
        observed_at: SourceTimestamp(now),
        received_at: ReceivedAt(now),
        transport: ActivityTransport::Rest,
    }
}

fn activity_fixture(row: Value) -> FixtureFetcher {
    FixtureFetcher::new(HashMap::from([(
        activity_url(None, 100, 0),
        serde_json::to_vec(&vec![row]).unwrap(),
    )]))
}

#[tokio::test]
async fn acquisition_three_keeps_missing_mappings_but_strict_paths_refuse() {
    for (activity_type, missing) in [
        ("SPLIT", vec!["conditionId"]),
        ("MERGE", vec!["conditionId"]),
        ("REDEEM", vec!["conditionId"]),
        ("TRADE", vec!["conditionId"]),
        ("TRADE", vec!["asset"]),
        ("TRADE", vec!["conditionId", "asset"]),
    ] {
        let mut row = activity_row(50, "0xmissing".to_owned(), ASSET.to_owned(), 0);
        row["type"] = json!(activity_type);
        for field in &missing {
            row.as_object_mut().unwrap().remove(*field);
        }
        let raw = serde_json::to_vec(&vec![row.clone()]).unwrap();
        let strict_error = parse_activity_response(&raw, wallet(), &context()).unwrap_err();
        assert!(
            matches!(strict_error, pe_source_polymarket_public::ActivityParseError::InvalidRow {
            source: pe_source_polymarket_public::ActivityValidationError::MissingField { field }, ..
        } if field == missing[0])
        );
        assert_eq!(
            pe_source_polymarket_public::parse_activity_row(
                &serde_json::to_vec(&row).unwrap(),
                Some(wallet()),
                &context()
            )
            .unwrap_err(),
            strict_error
        );
        let api = activity_fixture(row);
        for error in [
            fetch_complete_activity(&api, BASE, wallet(), None, 100)
                .await
                .unwrap_err(),
            fetch_complete_activity_semantic(
                &api,
                BASE,
                wallet(),
                None,
                100,
                ActivityRowAcceptance::Strict,
            )
            .await
            .unwrap_err(),
        ] {
            assert!(matches!(error, ActivityReadError::Parse(error) if error == strict_error));
        }
        let accepted = fetch_complete_activity_semantic(
            &api,
            BASE,
            wallet(),
            None,
            100,
            ActivityRowAcceptance::Acquisition3,
        )
        .await
        .unwrap();
        assert_eq!(accepted.rows.len(), 1);
        let parsed = &accepted.rows[0];
        assert_eq!(
            parsed.condition_id.is_none(),
            missing.contains(&"conditionId")
        );
        assert_eq!(parsed.asset.is_none(), missing.contains(&"asset"));
        assert_eq!(parsed.parser_version, 2);
        assert_eq!(accepted.pages[0].parser_version, 2);
        let aggregates = aggregate_activity_rows(&accepted.rows).unwrap();
        assert_eq!(aggregates.len(), 1);
        let components = aggregates[0].group_id.components();
        assert_eq!(components.condition_id, parsed.condition_id);
        assert_eq!(components.asset, parsed.asset);
        aggregates[0].group_id.verify_components().unwrap();
    }
}

#[tokio::test]
async fn acquisition_three_keeps_unmapped_rows_beside_valid_activity() {
    let valid = activity_row(50, "0xvalid".to_owned(), ASSET.to_owned(), 0);
    let mut split = activity_row(49, "0xsplit".to_owned(), ASSET.to_owned(), 0);
    split["type"] = json!("SPLIT");
    split.as_object_mut().unwrap().remove("conditionId");
    let mut trade = activity_row(50, "0xtokenless".to_owned(), ASSET.to_owned(), 0);
    trade.as_object_mut().unwrap().remove("asset");
    let api = FixtureFetcher::new(HashMap::from([(
        activity_url(None, 100, 0),
        serde_json::to_vec(&vec![valid, split, trade]).unwrap(),
    )]));
    let read = fetch_complete_activity_semantic(
        &api,
        BASE,
        wallet(),
        None,
        100,
        ActivityRowAcceptance::Acquisition3,
    )
    .await
    .unwrap();
    let aggregates = aggregate_activity_rows(&read.rows).unwrap();
    assert_eq!(aggregates.len(), 3);
    assert_eq!(
        aggregates
            .iter()
            .filter(|aggregate| aggregate.group_id.components().condition_id.is_none())
            .count(),
        1
    );
    assert_eq!(
        aggregates
            .iter()
            .filter(|aggregate| aggregate.group_id.components().asset.is_none())
            .count(),
        1
    );
}

#[tokio::test]
async fn acquisition_three_preserves_other_row_validation() {
    for (field, value) in [
        ("proxyWallet", json!(null)),
        ("proxyWallet", json!("invalid")),
        (
            "proxyWallet",
            json!("0x1111111111111111111111111111111111111111"),
        ),
        ("timestamp", json!(null)),
        ("timestamp", json!("fractional.1")),
        ("timestamp", json!(i64::MAX)),
        ("transactionHash", json!(null)),
        ("transactionHash", json!("")),
        ("type", json!(null)),
        ("type", json!("")),
        ("price", json!(null)),
        ("price", json!("1.1")),
        ("price", json!("bad")),
        ("size", json!(null)),
        ("size", json!("-1")),
        ("size", json!("0.0000001")),
        ("size", json!("18446744073710")),
        ("usdcSize", json!(null)),
        ("usdcSize", json!("-1")),
        ("usdcSize", json!("0.0000001")),
        ("usdcSize", json!("18446744073710")),
        ("side", json!(null)),
        ("side", json!("invalid")),
        ("outcomeIndex", json!(null)),
        ("outcomeIndex", json!("invalid")),
        ("outcomeIndex", json!(65536)),
    ] {
        let mut row = activity_row(50, "0xinvalid".to_owned(), ASSET.to_owned(), 0);
        row[field] = value;
        let raw = serde_json::to_vec(&vec![row.clone()]).unwrap();
        let expected = parse_activity_response(&raw, wallet(), &context()).unwrap_err();
        for missing in ["conditionId", "asset"] {
            let mut unmapped = row.clone();
            unmapped.as_object_mut().unwrap().remove(missing);
            let api = activity_fixture(unmapped);
            let error = fetch_complete_activity_semantic(
                &api,
                BASE,
                wallet(),
                None,
                100,
                ActivityRowAcceptance::Acquisition3,
            )
            .await
            .unwrap_err();
            let error = match error {
                ActivityReadError::Parse(error) => Some(error),
                _ => None,
            }
            .expect("row validation must remain a parse error");
            match (&error, &expected) {
                (
                    pe_source_polymarket_public::ActivityParseError::Json { message },
                    pe_source_polymarket_public::ActivityParseError::Json { message: expected },
                ) => {
                    // Removing a field shifts serde's byte-column diagnostic.
                    assert_eq!(
                        message.split(" at line").next(),
                        expected.split(" at line").next()
                    );
                }
                _ => assert_eq!(error, expected, "{field} with absent {missing}"),
            }
        }
    }
    let mut redeem = activity_row(50, "0xredeem".to_owned(), ASSET.to_owned(), 0);
    redeem["type"] = json!("REDEEM");
    redeem.as_object_mut().unwrap().remove("outcome");
    redeem.as_object_mut().unwrap().remove("conditionId");
    let error = fetch_complete_activity_semantic(
        &activity_fixture(redeem),
        BASE,
        wallet(),
        None,
        100,
        ActivityRowAcceptance::Acquisition3,
    )
    .await
    .unwrap_err();
    assert!(matches!(error, ActivityReadError::Parse(pe_source_polymarket_public::ActivityParseError::InvalidRow {
        source: pe_source_polymarket_public::ActivityValidationError::InvalidConditionOutcomeMapping, ..
    })));
    let mut future = activity_row(101, "0xfuture".to_owned(), ASSET.to_owned(), 0);
    future.as_object_mut().unwrap().remove("conditionId");
    assert!(matches!(
        fetch_complete_activity_semantic(
            &activity_fixture(future),
            BASE,
            wallet(),
            None,
            100,
            ActivityRowAcceptance::Acquisition3,
        )
        .await,
        Err(ActivityReadError::RowOutsideBounds {
            timestamp: 101,
            start: None,
            end: 100
        })
    ));
    let mut boundary = activity_row(50, "0xboundary".to_owned(), ASSET.to_owned(), 0);
    boundary.as_object_mut().unwrap().remove("asset");
    let api = FixtureFetcher::new(HashMap::from([(
        activity_url(Some(50), 100, 0),
        serde_json::to_vec(&vec![boundary]).unwrap(),
    )]));
    assert!(matches!(
        fetch_complete_activity_semantic(
            &api,
            BASE,
            wallet(),
            Some(50),
            100,
            ActivityRowAcceptance::Acquisition3,
        )
        .await,
        Err(ActivityReadError::RowOutsideBounds {
            timestamp: 50,
            start: Some(50),
            end: 100
        })
    ));
}

fn mapping(rows: Vec<Value>) -> ActivityAssetMapping {
    let raw = serde_json::to_vec(&rows).unwrap();
    let parsed = parse_activity_response(&raw, wallet(), &context()).unwrap();
    ActivityAssetMapping::from_rows(&parsed.rows)
}

fn verified_mapping(rows: Vec<Value>) -> ActivityAssetMapping {
    let mut mapping = mapping(rows);
    let identities = mapping
        .tokens()
        .filter_map(|asset| {
            mapping
                .identity(asset)
                .cloned()
                .map(|identity| (asset.clone(), identity))
        })
        .collect::<Vec<_>>();
    for (asset, identity) in identities {
        mapping
            .apply_verified(
                &asset,
                &VerifiedTokenIdentity {
                    condition_id: identity.condition_id,
                    outcome: identity.outcome,
                    evidence_hash: "fixture-metadata-page".to_owned(),
                },
            )
            .unwrap();
    }
    mapping
}

fn position_url(partition: PositionPartition, offset: u32) -> String {
    PolymarketEndpoint::CurrentPositionsReconciliationPage {
        user: WALLET.to_owned(),
        partition,
        offset,
    }
    .url(BASE)
}

fn captured_assets(bytes: &[u8]) -> BTreeSet<String> {
    serde_json::from_slice::<Vec<Value>>(bytes)
        .unwrap()
        .into_iter()
        .map(|row| row["asset"].as_str().unwrap().to_owned())
        .collect()
}

#[test]
fn captured_explicit_partitions_are_disjoint_and_match_the_omitted_sample() {
    let not_redeemable = captured_assets(include_bytes!(
        "fixtures/positions_redeemable_false_w0_trimmed.json"
    ));
    let not_redeemable_archived = captured_assets(include_bytes!(
        "fixtures/positions_false_archived_w0_trimmed.json"
    ));
    let redeemable = captured_assets(include_bytes!(
        "fixtures/positions_partition_true_w0_trimmed.json"
    ));
    let omitted = captured_assets(include_bytes!("fixtures/positions_omitted_w0_trimmed.json"));
    let manifest: Vec<Value> = serde_json::from_slice(include_bytes!(
        "fixtures/positions_w0_manifest_trimmed.json"
    ))
    .unwrap();

    assert!(not_redeemable.is_disjoint(&redeemable));
    assert_eq!(not_redeemable, not_redeemable_archived);
    assert_eq!(
        not_redeemable
            .union(&redeemable)
            .cloned()
            .collect::<BTreeSet<_>>(),
        omitted
    );
    assert_eq!(manifest.len(), 4);
    assert!(manifest.iter().all(|entry| {
        entry["fetched_at_unix"].as_i64().is_some()
            && entry["sha256"]
                .as_str()
                .is_some_and(|hash| hash.len() == 64)
            && entry["url"].as_str().is_some()
    }));
}

fn activity_url(start: Option<i64>, end: i64, offset: u32) -> String {
    PolymarketEndpoint::UserPositionActivityPage {
        user: WALLET.to_owned(),
        end,
        // The live API `start` is inclusive; the fetcher puts the exclusive
        // window bound on the wire as `start + 1`.
        start: start.map(|value| value + 1),
        offset,
    }
    .url(BASE)
}

async fn one_position_read(
    activity_rows: Vec<Value>,
    position_rows: Vec<Value>,
    partition: PositionPartition,
) -> pe_source_polymarket_public::CompletePositionsRead {
    let activity = verified_mapping(activity_rows);
    let body = serde_json::to_vec(&position_rows).unwrap();
    let (not_redeemable, redeemable) = match partition {
        PositionPartition::NotRedeemable => (body, b"[]".to_vec()),
        PositionPartition::Redeemable => (b"[]".to_vec(), body),
    };
    let fetcher = FixtureFetcher::new(HashMap::from([
        (
            position_url(PositionPartition::NotRedeemable, 0),
            not_redeemable,
        ),
        (position_url(PositionPartition::Redeemable, 0), redeemable),
    ]));
    fetch_complete_positions(&fetcher, BASE, wallet(), &activity)
        .await
        .unwrap()
}

/// PASS: the captured redeemable row retains exact size, partition, and redemption adapter data.
#[tokio::test]
async fn captured_partition_row_uses_exact_size_and_activity_combo_identity() {
    let captured = include_bytes!("fixtures/positions_partition_true_w0_trimmed.json").to_vec();
    let activity = verified_mapping(vec![json!({
        "proxyWallet": WALLET,
        "timestamp": 100,
        "conditionId": CONDITION,
        "type": "TRADE",
        "size": "0.120000",
        "usdcSize": "0.060000",
        "transactionHash": "0xactivity",
        "price": "0.500000",
        "asset": ASSET,
        "side": "BUY",
        "outcomeIndex": 1,
        "outcome": "Down",
        "isCombo": false
    })]);
    let fetcher = FixtureFetcher::new(HashMap::from([
        (
            position_url(PositionPartition::NotRedeemable, 0),
            b"[]".to_vec(),
        ),
        (position_url(PositionPartition::Redeemable, 0), captured),
    ]));

    let read = fetch_complete_positions(&fetcher, BASE, wallet(), &activity)
        .await
        .unwrap();
    assert_eq!(read.positions.len(), 1);
    assert_eq!(
        read.positions[0].size,
        ShareAmount::from_decimal_exact(Decimal::new(12, 2)).unwrap()
    );
    assert_eq!(
        read.positions[0].classification,
        PositionClassification::Ordinary,
        "negativeRisk=true in the positions fixture must not define combo identity"
    );
    assert!(read.positions[0].redeemable);
    assert!(read.positions[0].neg_risk);
    assert_eq!(read.pages.len(), 2);
}

/// PASS: response presentation is non-semantic, while redemption partition membership is semantic.
#[tokio::test]
async fn presentation_does_not_change_semantic_proof_but_partition_does() {
    let activity = verified_mapping(vec![activity_row(
        100,
        "0xactivity".to_owned(),
        "asset-1".to_owned(),
        0,
    )]);
    let compact = serde_json::to_vec(&vec![json!({
        "proxyWallet": WALLET,
        "asset": "asset-1",
        "conditionId": "0xcondition0",
        "size": "1.250000",
        "outcomeIndex": 0,
        "negativeRisk": true,
        "cashPnl": 10
    })])
    .unwrap();
    let presented = br#"[
      {"title":"changed", "cashPnl":-999, "outcomeIndex":0,
       "size":"1.25", "conditionId":"0xcondition0", "asset":"asset-1",
       "proxyWallet":"0xfd9b763674cb096cacec059fcfe60ae82aae09e8",
       "negativeRisk":true}
    ]"#
    .to_vec();
    let first = FixtureFetcher::new(HashMap::from([
        (position_url(PositionPartition::NotRedeemable, 0), compact),
        (
            position_url(PositionPartition::Redeemable, 0),
            b"[]".to_vec(),
        ),
    ]));
    let second = FixtureFetcher::new(HashMap::from([
        (
            position_url(PositionPartition::NotRedeemable, 0),
            presented.clone(),
        ),
        (
            position_url(PositionPartition::Redeemable, 0),
            b"[]".to_vec(),
        ),
    ]));
    let left = fetch_complete_positions(&first, BASE, wallet(), &activity)
        .await
        .unwrap();
    let right = fetch_complete_positions(&second, BASE, wallet(), &activity)
        .await
        .unwrap();
    assert!(left.semantically_equal(&right));
    assert_eq!(left.semantic_hash(), right.semantic_hash());
    assert_ne!(left.pages, right.pages);

    let moved = FixtureFetcher::new(HashMap::from([
        (
            position_url(PositionPartition::NotRedeemable, 0),
            b"[]".to_vec(),
        ),
        (position_url(PositionPartition::Redeemable, 0), presented),
    ]));
    let moved = fetch_complete_positions(&moved, BASE, wallet(), &activity)
        .await
        .unwrap();
    assert!(!left.semantically_equal(&moved));
    assert_ne!(left.semantic_hash(), moved.semantic_hash());
}

/// PASS: changing any position field consumed by inventory or redemption changes its proof.
#[tokio::test]
async fn every_position_semantic_field_changes_the_proof() {
    let base_activity = activity_row(100, "0xbase".to_owned(), "asset-1".to_owned(), 0);
    let base_position = json!({
        "proxyWallet": WALLET,
        "asset": "asset-1",
        "conditionId": "0xcondition0",
        "size": "1.000000",
        "outcomeIndex": 0,
        "negativeRisk": false,
    });
    let baseline = one_position_read(
        vec![base_activity],
        vec![base_position.clone()],
        PositionPartition::NotRedeemable,
    )
    .await;

    let mut cases = Vec::new();
    cases.push((
        activity_row(100, "0xasset".to_owned(), "asset-2".to_owned(), 0),
        json!({
            "proxyWallet": WALLET,
            "asset": "asset-2",
            "conditionId": "0xcondition0",
            "size": "1.000000",
            "outcomeIndex": 0,
            "negativeRisk": false,
        }),
    ));
    let mut condition_activity =
        activity_row(100, "0xcondition".to_owned(), "asset-1".to_owned(), 0);
    condition_activity["conditionId"] = json!("0xchanged-condition");
    cases.push((
        condition_activity,
        json!({
            "proxyWallet": WALLET,
            "asset": "asset-1",
            "conditionId": "0xchanged-condition",
            "size": "1.000000",
            "outcomeIndex": 0,
            "negativeRisk": false,
        }),
    ));
    let mut outcome_activity = activity_row(100, "0xoutcome".to_owned(), "asset-1".to_owned(), 1);
    outcome_activity["conditionId"] = json!("0xcondition0");
    cases.push((
        outcome_activity,
        json!({
            "proxyWallet": WALLET,
            "asset": "asset-1",
            "conditionId": "0xcondition0",
            "size": "1.000000",
            "outcomeIndex": 1,
            "negativeRisk": false,
        }),
    ));
    let mut combo_activity = activity_row(100, "0xcombo".to_owned(), "asset-1".to_owned(), 0);
    combo_activity["isCombo"] = json!(true);
    cases.push((
        combo_activity,
        json!({
            "proxyWallet": WALLET,
            "asset": "asset-1",
            "conditionId": "0xcondition0",
            "size": "1.000000",
            "outcomeIndex": 0,
            "negativeRisk": false,
        }),
    ));
    cases.push((
        activity_row(100, "0xsize".to_owned(), "asset-1".to_owned(), 0),
        json!({
            "proxyWallet": WALLET,
            "asset": "asset-1",
            "conditionId": "0xcondition0",
            "size": "2.000000",
            "outcomeIndex": 0,
            "negativeRisk": false,
        }),
    ));
    cases.push((
        activity_row(100, "0xneg-risk".to_owned(), "asset-1".to_owned(), 0),
        json!({
            "proxyWallet": WALLET,
            "asset": "asset-1",
            "conditionId": "0xcondition0",
            "size": "1.000000",
            "outcomeIndex": 0,
            "negativeRisk": true,
        }),
    ));

    for (activity, position) in cases {
        let changed = one_position_read(
            vec![activity],
            vec![position],
            PositionPartition::NotRedeemable,
        )
        .await;
        assert!(!baseline.semantically_equal(&changed));
        assert_ne!(baseline.semantic_hash(), changed.semantic_hash());
    }

    let moved = one_position_read(
        vec![activity_row(
            100,
            "0xredeemable".to_owned(),
            "asset-1".to_owned(),
            0,
        )],
        vec![base_position],
        PositionPartition::Redeemable,
    )
    .await;
    assert!(!baseline.semantically_equal(&moved));
    assert_ne!(baseline.semantic_hash(), moved.semantic_hash());
}

/// PASS: the same asset in both complete partitions is rejected as overlapping inventory.
#[tokio::test]
async fn duplicate_asset_across_explicit_partitions_rejects() {
    let activity = verified_mapping(vec![activity_row(
        100,
        "0xactivity".to_owned(),
        "asset-1".to_owned(),
        0,
    )]);
    let body = serde_json::to_vec(&vec![json!({
        "proxyWallet": WALLET,
        "asset": "asset-1",
        "conditionId": "0xcondition0",
        "size": "1",
        "outcomeIndex": 0,
        "negativeRisk": false
    })])
    .unwrap();
    let fetcher = FixtureFetcher::new(HashMap::from([
        (
            position_url(PositionPartition::NotRedeemable, 0),
            body.clone(),
        ),
        (position_url(PositionPartition::Redeemable, 0), body),
    ]));
    let error = fetch_complete_positions(&fetcher, BASE, wallet(), &activity)
        .await
        .expect_err("overlapping partitions must fail");
    assert!(matches!(error, PositionReadError::DuplicateAsset { .. }));
}

/// PASS: an otherwise valid position without `negativeRisk` returns the typed missing-field error.
#[tokio::test]
async fn missing_negative_risk_rejects_the_complete_position_read() {
    let activity = verified_mapping(vec![activity_row(
        100,
        "0xactivity".to_owned(),
        "asset-1".to_owned(),
        0,
    )]);
    let body = serde_json::to_vec(&vec![json!({
        "proxyWallet": WALLET,
        "asset": "asset-1",
        "conditionId": "0xcondition0",
        "size": "1",
        "outcomeIndex": 0
    })])
    .unwrap();
    let fetcher = FixtureFetcher::new(HashMap::from([(
        position_url(PositionPartition::NotRedeemable, 0),
        body,
    )]));

    assert!(matches!(
        fetch_complete_positions(&fetcher, BASE, wallet(), &activity).await,
        Err(PositionReadError::MissingField {
            row_index: 0,
            field: "negativeRisk",
        })
    ));
}

#[tokio::test]
async fn missing_and_unverified_activity_mapping_rejects() {
    let activity = mapping(Vec::new());
    let body = serde_json::to_vec(&vec![json!({
        "proxyWallet": WALLET,
        "asset": "asset-1",
        "conditionId": "0xcondition0",
        "size": "1",
        "outcomeIndex": 0,
        "negativeRisk": false
    })])
    .unwrap();
    let fetcher = FixtureFetcher::new(HashMap::from([(
        position_url(PositionPartition::NotRedeemable, 0),
        body,
    )]));
    assert!(matches!(
        fetch_complete_positions(&fetcher, BASE, wallet(), &activity).await,
        Err(PositionReadError::MissingActivityMapping { .. })
    ));

    let unverified = mapping(vec![activity_row(
        100,
        "0xmatching".to_owned(),
        "asset-1".to_owned(),
        0,
    )]);
    let position = serde_json::to_vec(&vec![json!({
        "proxyWallet": WALLET,
        "asset": "asset-1",
        "conditionId": "0xcondition0",
        "size": "1",
        "outcomeIndex": 0,
        "negativeRisk": false
    })])
    .unwrap();
    let fetcher = FixtureFetcher::new(HashMap::from([(
        position_url(PositionPartition::NotRedeemable, 0),
        position,
    )]));
    assert!(matches!(
        fetch_complete_positions(&fetcher, BASE, wallet(), &unverified).await,
        Err(PositionReadError::MetadataUnresolved { asset, reason })
            if asset == "asset-1" && reason == "position asset unverified by venue metadata"
    ));

    let conflicting = vec![
        activity_row(100, "0xone".to_owned(), "asset-1".to_owned(), 0),
        activity_row(101, "0xtwo".to_owned(), "asset-1".to_owned(), 1),
    ];
    let raw = serde_json::to_vec(&conflicting).unwrap();
    let parsed = parse_activity_response(&raw, wallet(), &context()).unwrap();
    let conflicting = ActivityAssetMapping::from_rows(&parsed.rows);
    let token = PolymarketTokenId("asset-1".to_owned());
    assert_eq!(conflicting.unresolved()[&token].len(), 2);
    assert!(conflicting.identity(&token).is_none());

    let position = serde_json::to_vec(&vec![json!({
        "proxyWallet": WALLET,
        "asset": "asset-1",
        "conditionId": "0xcondition0",
        "size": "1",
        "outcomeIndex": 0,
        "negativeRisk": false
    })])
    .unwrap();
    let fetcher = FixtureFetcher::new(HashMap::from([(
        position_url(PositionPartition::NotRedeemable, 0),
        position,
    )]));
    assert!(matches!(
        fetch_complete_positions(&fetcher, BASE, wallet(), &conflicting).await,
        Err(PositionReadError::MetadataUnresolved { asset, reason })
            if asset == "asset-1" && reason == "position asset unverified by venue metadata"
    ));
}

#[test]
fn e4_conflict_collects_all_candidates_then_metadata_installs_identity() {
    let mut rows = (0..6)
        .map(|index| activity_row(100 + index, format!("0x{index}"), ASSET.to_owned(), 0))
        .collect::<Vec<_>>();
    rows.push(activity_row(
        106,
        "0xmistamped".to_owned(),
        ASSET.to_owned(),
        1,
    ));
    for row in &mut rows {
        row["conditionId"] = json!(CONDITION);
    }

    let mut mapping = mapping(rows);
    let asset = PolymarketTokenId(ASSET.to_owned());
    let candidates = &mapping.unresolved()[&asset];
    assert_eq!(candidates.len(), 2);
    assert_eq!(candidates[0].outcome, OutcomeId(0));
    assert_eq!(candidates[1].outcome, OutcomeId(1));
    assert_eq!(
        mapping.classification(&asset),
        Some(PositionClassification::Ordinary)
    );
    assert_eq!(mapping.tokens().filter(|token| *token == &asset).count(), 1);

    mapping
        .apply_verified(
            &asset,
            &VerifiedTokenIdentity {
                condition_id: PolymarketConditionId(CONDITION.to_owned()),
                outcome: OutcomeId(0),
                evidence_hash: "canonical-page-hash".to_owned(),
            },
        )
        .unwrap();
    assert!(!mapping.unresolved().contains_key(&asset));
    assert_eq!(
        mapping.identity(&asset),
        Some(&pe_source_polymarket_public::ActivityAssetIdentity {
            condition_id: PolymarketConditionId(CONDITION.to_owned()),
            outcome: OutcomeId(0),
            classification: PositionClassification::Ordinary,
            verified: true,
        })
    );
}

#[test]
fn mixed_activity_classification_stays_unresolved_and_cannot_apply_metadata() {
    let mut combo = activity_row(101, "0xcombo".to_owned(), "asset-1".to_owned(), 0);
    combo["isCombo"] = json!(true);
    let mut mapping = mapping(vec![
        activity_row(100, "0xordinary".to_owned(), "asset-1".to_owned(), 0),
        combo,
    ]);
    let asset = PolymarketTokenId("asset-1".to_owned());
    assert_eq!(mapping.classification(&asset), None);
    assert_eq!(mapping.unresolved()[&asset].len(), 2);
    assert!(matches!(
        mapping.apply_verified(
            &asset,
            &VerifiedTokenIdentity {
                condition_id: PolymarketConditionId("0xcondition0".to_owned()),
                outcome: OutcomeId(0),
                evidence_hash: "hash".to_owned(),
            }
        ),
        Err(PositionReadError::MixedActivityClassification { .. })
    ));

    let mut position_only = ActivityAssetMapping::from_rows(&[]);
    assert!(matches!(
        position_only.apply_verified(
            &PolymarketTokenId("position-only".to_owned()),
            &VerifiedTokenIdentity {
                condition_id: PolymarketConditionId("condition".to_owned()),
                outcome: OutcomeId(0),
                evidence_hash: "hash".to_owned(),
            }
        ),
        Err(PositionReadError::MissingActivityMapping { .. })
    ));
}

#[test]
fn duplicate_activity_outcome_marks_every_asset_unresolved() {
    let mapping = mapping(vec![
        activity_row(100, "0xone".to_owned(), "asset-1".to_owned(), 0),
        activity_row(101, "0xtwo".to_owned(), "asset-2".to_owned(), 0),
    ]);
    assert!(
        mapping
            .unresolved()
            .contains_key(&PolymarketTokenId("asset-1".to_owned()))
    );
    assert!(
        mapping
            .unresolved()
            .contains_key(&PolymarketTokenId("asset-2".to_owned()))
    );
}

#[test]
fn incomplete_split_identity_does_not_override_a_complete_activity_mapping() {
    let raw = serde_json::to_vec(&vec![json!({
        "proxyWallet": WALLET,
        "timestamp": 100,
        "conditionId": CONDITION,
        "type": "SPLIT",
        "size": "1.000000",
        "usdcSize": "1.000000",
        "transactionHash": "0xsplit",
        "price": "0.500000",
        "asset": ASSET,
        "isCombo": false
    })])
    .unwrap();
    let parsed = parse_activity_response(&raw, wallet(), &context()).unwrap();
    let incomplete = ActivityAssetMapping::from_rows(&parsed.rows);
    let asset = PolymarketTokenId(ASSET.to_owned());
    assert!(incomplete.identity(&asset).is_none());
    assert_eq!(incomplete.unresolved()[&asset], Vec::new());
    assert_eq!(
        incomplete.classification(&asset),
        Some(PositionClassification::Ordinary)
    );
}

/// PASS: metadata wins over an untrusted position stamp without losing row redemption metadata.
#[tokio::test]
async fn metadata_identity_overrides_disagreeing_position_stamp() {
    let mut activity = activity_row(100, "0xactivity".to_owned(), "asset-1".to_owned(), 1);
    activity["conditionId"] = json!("0xactivity-condition");
    let mut mapping = mapping(vec![activity]);
    let asset = PolymarketTokenId("asset-1".to_owned());
    let position = serde_json::to_vec(&vec![json!({
        "proxyWallet": WALLET,
        "asset": "asset-1",
        "conditionId": "0xposition-misstamp",
        "size": "1",
        "outcomeIndex": 1,
        "negativeRisk": false
    })])
    .unwrap();
    let fetcher = FixtureFetcher::new(HashMap::from([
        (position_url(PositionPartition::NotRedeemable, 0), position),
        (
            position_url(PositionPartition::Redeemable, 0),
            b"[]".to_vec(),
        ),
    ]));
    assert!(matches!(
        fetch_complete_positions(&fetcher, BASE, wallet(), &mapping).await,
        Err(PositionReadError::MetadataUnresolved { asset, reason })
            if asset == "asset-1" && reason == "position asset unverified by venue metadata"
    ));

    mapping
        .apply_verified(
            &asset,
            &VerifiedTokenIdentity {
                condition_id: PolymarketConditionId("0xverified-condition".to_owned()),
                outcome: OutcomeId(0),
                evidence_hash: "canonical-page-hash".to_owned(),
            },
        )
        .unwrap();

    let read = fetch_complete_positions(&fetcher, BASE, wallet(), &mapping)
        .await
        .unwrap();
    assert_eq!(
        read.positions[0].condition_id,
        PolymarketConditionId("0xverified-condition".to_owned())
    );
    assert_eq!(read.positions[0].outcome, OutcomeId(0));
}

/// PASS: invalid exact size and mismatched wallet evidence each fail closed before proof creation.
#[tokio::test]
async fn exact_position_precision_and_wallet_identity_fail_closed() {
    let activity = verified_mapping(vec![activity_row(
        100,
        "0xactivity".to_owned(),
        "asset-1".to_owned(),
        0,
    )]);
    for (wallet_value, size, expected_wallet_error) in [
        (WALLET, "0.0000001", false),
        (
            "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "1.000000",
            true,
        ),
    ] {
        let body = serde_json::to_vec(&vec![json!({
            "proxyWallet": wallet_value,
            "asset": "asset-1",
            "conditionId": "0xcondition0",
            "size": size,
            "outcomeIndex": 0,
            "negativeRisk": false
        })])
        .unwrap();
        let fetcher = FixtureFetcher::new(HashMap::from([(
            position_url(PositionPartition::NotRedeemable, 0),
            body,
        )]));
        let error = fetch_complete_positions(&fetcher, BASE, wallet(), &activity)
            .await
            .expect_err("invalid semantic field must fail");
        assert_eq!(
            matches!(error, PositionReadError::WalletMismatch { .. }),
            expected_wallet_error
        );
    }
}

/// PASS: a complete terminal positions page at the documented maximum offset is typed incomplete.
#[tokio::test]
async fn saturated_positions_terminal_offset_is_typed_incomplete() {
    let total = 10_500_u32;
    let activity_rows = (0..total)
        .map(|index| {
            let mut row = activity_row(100, format!("0x{index:064x}"), format!("asset-{index}"), 0);
            row["conditionId"] = json!(format!("0xcondition{index}"));
            row
        })
        .collect::<Vec<_>>();
    let activity = verified_mapping(activity_rows);
    let mut responses = HashMap::new();
    for offset in (0..=10_000_u32).step_by(500) {
        let rows = (offset..offset + RECONCILIATION_PAGE_LIMIT)
            .map(|index| {
                json!({
                    "proxyWallet": WALLET,
                    "asset": format!("asset-{index}"),
                    "conditionId": format!("0xcondition{index}"),
                    "size": "1.000000",
                    "outcomeIndex": 0,
                    "negativeRisk": false,
                })
            })
            .collect::<Vec<_>>();
        responses.insert(
            position_url(PositionPartition::NotRedeemable, offset),
            serde_json::to_vec(&rows).unwrap(),
        );
    }
    let fetcher = FixtureFetcher::new(responses);
    assert!(matches!(
        fetch_complete_positions(&fetcher, BASE, wallet(), &activity).await,
        Err(PositionReadError::SaturatedTerminalPage {
            partition: PositionPartition::NotRedeemable,
            offset: 10_000,
        })
    ));
}

#[tokio::test]
async fn oversized_activity_and_position_pages_are_typed_incomplete() {
    let activity_rows = (0..=RECONCILIATION_PAGE_LIMIT)
        .map(|index| {
            activity_row(
                100,
                format!("0xoversized{index}"),
                format!("asset-{index}"),
                0,
            )
        })
        .collect::<Vec<_>>();
    let activity_fetcher = FixtureFetcher::new(HashMap::from([(
        activity_url(Some(0), 100, 0),
        serde_json::to_vec(&activity_rows).unwrap(),
    )]));
    assert!(matches!(
        fetch_complete_activity(&activity_fetcher, BASE, wallet(), Some(0), 100).await,
        Err(ActivityReadError::PageTooLarge {
            row_count: 501,
            limit: RECONCILIATION_PAGE_LIMIT,
        })
    ));

    let position_rows = (0..=RECONCILIATION_PAGE_LIMIT)
        .map(|index| {
            json!({
                "proxyWallet": WALLET,
                "asset": format!("asset-{index}"),
                "conditionId": format!("0xcondition{index}"),
                "size": "1.000000",
                "outcomeIndex": 0,
                "negativeRisk": false,
            })
        })
        .collect::<Vec<_>>();
    let positions_fetcher = FixtureFetcher::new(HashMap::from([(
        position_url(PositionPartition::NotRedeemable, 0),
        serde_json::to_vec(&position_rows).unwrap(),
    )]));
    assert!(matches!(
        fetch_complete_positions(
            &positions_fetcher,
            BASE,
            wallet(),
            &ActivityAssetMapping::from_rows(&[]),
        )
        .await,
        Err(PositionReadError::PageTooLarge {
            row_count: 501,
            limit: RECONCILIATION_PAGE_LIMIT,
        })
    ));
}

#[tokio::test]
async fn activity_order_is_semantic_and_ignores_presentation_changes() {
    let mut one = activity_row(100, "0xone".to_owned(), "asset-one".to_owned(), 0);
    let two = activity_row(100, "0xtwo".to_owned(), "asset-two".to_owned(), 0);
    let first = FixtureFetcher::new(HashMap::from([(
        activity_url(None, 100, 0),
        serde_json::to_vec(&vec![one.clone(), two.clone()]).unwrap(),
    )]));
    one["title"] = json!("presentation changed");
    let second = FixtureFetcher::new(HashMap::from([(
        activity_url(None, 100, 0),
        serde_json::to_vec(&vec![two, one]).unwrap(),
    )]));
    let left = fetch_complete_activity(&first, BASE, wallet(), None, 100)
        .await
        .unwrap();
    let right = fetch_complete_activity(&second, BASE, wallet(), None, 100)
        .await
        .unwrap();
    let ids = |read: &pe_source_polymarket_public::CompleteActivityRead| {
        read.rows
            .iter()
            .map(|row| row.group_id().unwrap().to_string())
            .collect::<Vec<_>>()
    };
    assert_eq!(ids(&left), ids(&right));
    assert_ne!(
        left.rows
            .iter()
            .map(|row| &row.raw_row_hash)
            .collect::<Vec<_>>(),
        right
            .rows
            .iter()
            .map(|row| &row.raw_row_hash)
            .collect::<Vec<_>>()
    );
}

#[tokio::test]
async fn saturated_activity_window_splits_and_returns_stable_ascending_rows() {
    let saturated = (0..RECONCILIATION_PAGE_LIMIT)
        .map(|index| {
            activity_row(
                50,
                format!("0xsaturated{index}"),
                format!("asset-saturated-{index}"),
                0,
            )
        })
        .collect::<Vec<_>>();
    let mut responses = HashMap::new();
    for offset in (0..=ACTIVITY_MAX_OFFSET).step_by(500) {
        responses.insert(
            activity_url(Some(0), 100, offset),
            serde_json::to_vec(&saturated).unwrap(),
        );
    }
    responses.insert(
        activity_url(Some(0), 49, 0),
        serde_json::to_vec(&vec![activity_row(
            10,
            "0xold".to_owned(),
            "asset-old".to_owned(),
            0,
        )])
        .unwrap(),
    );
    responses.insert(
        activity_url(Some(49), 50, 0),
        serde_json::to_vec(&vec![activity_row(
            50,
            "0xboundary".to_owned(),
            "asset-boundary".to_owned(),
            0,
        )])
        .unwrap(),
    );
    responses.insert(
        activity_url(Some(50), 100, 0),
        serde_json::to_vec(&vec![activity_row(
            90,
            "0xnew".to_owned(),
            "asset-new".to_owned(),
            0,
        )])
        .unwrap(),
    );
    let read = fetch_complete_activity(
        &FixtureFetcher::new(responses),
        BASE,
        wallet(),
        Some(0),
        100,
    )
    .await
    .unwrap();
    assert_eq!(
        read.rows
            .iter()
            .map(|row| row.source_time.0.unix_timestamp())
            .collect::<Vec<_>>(),
        vec![10, 50, 90]
    );
    assert!(
        read.pages
            .iter()
            .any(|page| page.offset == ACTIVITY_MAX_OFFSET),
        "the saturated parent walk remains linked as provenance"
    );
    assert_eq!(read.pages.iter().filter(|page| page.offset == 0).count(), 4);
}

#[tokio::test]
async fn still_full_one_second_activity_window_is_typed_incomplete() {
    let page = (0..RECONCILIATION_PAGE_LIMIT)
        .map(|index| {
            activity_row(
                100,
                format!("0xterminal{index}"),
                format!("asset-terminal-{index}"),
                0,
            )
        })
        .collect::<Vec<_>>();
    let mut responses = HashMap::new();
    for offset in (0..=ACTIVITY_MAX_OFFSET).step_by(500) {
        responses.insert(
            activity_url(Some(99), 100, offset),
            serde_json::to_vec(&page).unwrap(),
        );
    }
    let error = fetch_complete_activity(
        &FixtureFetcher::new(responses),
        BASE,
        wallet(),
        Some(99),
        100,
    )
    .await
    .expect_err("a full terminal second cannot prove completeness");
    assert!(matches!(
        error,
        ActivityReadError::SaturatedTerminalSecond {
            end: 100,
            offset: ACTIVITY_MAX_OFFSET,
        }
    ));
}

/// Serves the live `/activity` contract from one row store: `start` and `end`
/// are both INCLUSIVE seconds, rows come back newest-first, and each page
/// holds at most 500 rows at the requested offset (2026-09-01 live evidence,
/// docs/15). The map-keyed fixtures above cannot express inclusivity; this
/// fake reproduces boundary-second duplication when a saturated window is
/// split without advancing the inclusive lower bound.
struct InclusiveActivityApi {
    rows: Vec<Value>,
}

impl InclusiveActivityApi {
    fn new(mut rows: Vec<Value>) -> Self {
        rows.sort_by(|left, right| {
            let ts = |row: &Value| row["timestamp"].as_i64().expect("timestamp");
            let tx = |row: &Value| row["transactionHash"].as_str().expect("tx").to_owned();
            ts(right)
                .cmp(&ts(left))
                .then_with(|| tx(left).cmp(&tx(right)))
        });
        Self { rows }
    }
}

impl pe_source_polymarket_public::PageFetcher for InclusiveActivityApi {
    async fn fetch_page(&self, url: &str) -> Result<Vec<u8>, pe_source_core::SourceError> {
        let query = url.split_once('?').map(|(_, q)| q).unwrap_or_default();
        let mut start = None;
        let mut end = None;
        let mut offset = 0_usize;
        for pair in query.split('&') {
            match pair.split_once('=') {
                Some(("start", value)) => start = Some(value.parse::<i64>().expect("start")),
                Some(("end", value)) => end = Some(value.parse::<i64>().expect("end")),
                Some(("offset", value)) => offset = value.parse::<usize>().expect("offset"),
                _ => {}
            }
        }
        let end = end.expect("end is always requested");
        let window = self
            .rows
            .iter()
            .filter(|row| {
                let ts = row["timestamp"].as_i64().expect("timestamp");
                ts <= end && start.is_none_or(|start| ts >= start)
            })
            .collect::<Vec<_>>();
        let page = window
            .into_iter()
            .skip(offset)
            .take(500)
            .collect::<Vec<_>>();
        serde_json::to_vec(&page).map_err(|error| pe_source_core::SourceError::Fatal {
            message: error.to_string(),
        })
    }
}

#[tokio::test]
async fn saturated_split_against_the_inclusive_live_api_returns_each_row_exactly_once() {
    // 5,499 rows share one second: enough to saturate the parent window at
    // the maximum offset, while the split-off one-second window still
    // completes. Reusing the boundary second as inclusive `start` would
    // duplicate those rows in the upper window and cause RowOutsideBounds.
    let mut rows = vec![activity_row(
        10,
        "0xold".to_owned(),
        "asset-old".to_owned(),
        0,
    )];
    for index in 0..5_499_u32 {
        rows.push(activity_row(
            50,
            format!("0xsat{index:04}"),
            format!("asset-sat-{index}"),
            0,
        ));
    }
    rows.push(activity_row(
        51,
        "0xafter0".to_owned(),
        "asset-after-0".to_owned(),
        0,
    ));
    rows.push(activity_row(
        51,
        "0xafter1".to_owned(),
        "asset-after-1".to_owned(),
        0,
    ));

    let read = fetch_complete_activity(&InclusiveActivityApi::new(rows), BASE, wallet(), None, 100)
        .await
        .expect("the split walk completes against the inclusive live contract");

    assert_eq!(read.rows.len(), 5_502);
    let identities = read
        .rows
        .iter()
        .map(|row| row.group_id().unwrap().to_string())
        .collect::<BTreeSet<_>>();
    assert_eq!(identities.len(), 5_502, "each row appears exactly once");
    let timestamps = read
        .rows
        .iter()
        .map(|row| row.source_time.0.unix_timestamp())
        .collect::<Vec<_>>();
    assert!(timestamps.is_sorted());
    assert_eq!(timestamps.iter().filter(|ts| **ts == 10).count(), 1);
    assert_eq!(timestamps.iter().filter(|ts| **ts == 50).count(), 5_499);
    assert_eq!(timestamps.iter().filter(|ts| **ts == 51).count(), 2);
}

#[tokio::test]
async fn semantic_read_matches_the_default_read_without_row_provenance() {
    // The bulk collector's saturated split produces several segments
    // and a discarded probe, read with and without per-row provenance.
    let mut rows = vec![activity_row(
        10,
        "0xold".to_owned(),
        "asset-old".to_owned(),
        0,
    )];
    for index in 0..5_499_u32 {
        rows.push(activity_row(
            50,
            format!("0xsat{index:04}"),
            format!("asset-sat-{index}"),
            0,
        ));
    }
    rows.push(activity_row(
        51,
        "0xafter".to_owned(),
        "asset-after".to_owned(),
        1,
    ));
    let api = InclusiveActivityApi::new(rows);
    let full = fetch_complete_activity(&api, BASE, wallet(), None, 100)
        .await
        .unwrap();
    let semantic = fetch_complete_activity_semantic(
        &api,
        BASE,
        wallet(),
        None,
        100,
        ActivityRowAcceptance::Strict,
    )
    .await
    .unwrap();

    // Receipt clocks are sampled per read; every other evidence field is equal.
    let evidence = |pages: &[pe_source_polymarket_public::ReconciliationPageEvidence]| {
        pages
            .iter()
            .map(|page| {
                (
                    page.request_url.clone(),
                    page.bounds,
                    page.offset,
                    page.row_count,
                    page.canonical_page_hash.clone(),
                    page.raw_page_hash.clone(),
                    page.schema_version,
                    page.parser_version,
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(evidence(&semantic.pages), evidence(&full.pages));
    let semantics = |read: &pe_source_polymarket_public::CompleteActivityRead| {
        read.rows
            .iter()
            .map(|row| {
                (
                    row.group_id().unwrap(),
                    row.semantic_row_encoding().unwrap(),
                    row.source_usdc_amount,
                )
            })
            .collect::<Vec<_>>()
    };
    assert_eq!(semantics(&semantic), semantics(&full));
    // Segment-local sorting still yields the global (second, group, encoding) order.
    let keys = semantic
        .rows
        .iter()
        .map(|row| {
            (
                row.source_time.0.unix_timestamp(),
                row.group_id().unwrap().to_string(),
                row.semantic_row_encoding().unwrap(),
            )
        })
        .collect::<Vec<_>>();
    assert!(keys.is_sorted());
    assert_eq!(semantic.buckets().unwrap(), full.buckets().unwrap());
    // The collector aggregates directly and sorts; `buckets()` only partitions.
    let order = |left: &pe_source_polymarket_public::ActivityAggregate,
                 right: &pe_source_polymarket_public::ActivityAggregate| {
        left.source_time
            .0
            .unix_timestamp()
            .cmp(&right.source_time.0.unix_timestamp())
            .then_with(|| left.group_id.key().0.cmp(&right.group_id.key().0))
    };
    let mut direct = aggregate_activity_rows(&semantic.rows).unwrap();
    direct.sort_by(order);
    let mut bucketed = full
        .buckets()
        .unwrap()
        .into_iter()
        .flatten()
        .collect::<Vec<_>>();
    bucketed.sort_by(order);
    assert_eq!(direct, bucketed);

    // One fill listed again two venue seconds later is one group at the
    // earlier second either way; a later row that is not an exact copy keeps the
    // exclusion text either way.
    let copied = InclusiveActivityApi::new(vec![
        activity_row(20, "0xsplit".to_owned(), "asset-split".to_owned(), 0),
        activity_row(22, "0xsplit".to_owned(), "asset-split".to_owned(), 0),
    ]);
    let read = fetch_complete_activity_semantic(
        &copied,
        BASE,
        wallet(),
        None,
        100,
        ActivityRowAcceptance::Strict,
    )
    .await
    .unwrap();
    let direct = aggregate_activity_rows(&read.rows).unwrap();
    assert_eq!(read.buckets().unwrap(), vec![direct.clone()]);
    assert_eq!(direct.len(), 1);
    assert_eq!(direct[0].source_time.0.unix_timestamp(), 20);
    let mut differing = activity_row(22, "0xsplit".to_owned(), "asset-split".to_owned(), 0);
    differing["size"] = json!("2.000000");
    let mixed = InclusiveActivityApi::new(vec![
        activity_row(20, "0xsplit".to_owned(), "asset-split".to_owned(), 0),
        differing,
    ]);
    let read = fetch_complete_activity_semantic(
        &mixed,
        BASE,
        wallet(),
        None,
        100,
        ActivityRowAcceptance::Strict,
    )
    .await
    .unwrap();
    let bucketed = read.buckets().unwrap_err().to_string();
    let direct = aggregate_activity_rows(&read.rows)
        .map_err(ActivityReadError::from)
        .unwrap_err()
        .to_string();
    assert_eq!(direct, bucketed);
    assert!(direct.contains("mixed source timestamps"), "{direct}");
    assert!(full.rows.iter().all(|row| {
        !row.raw_row_json.is_empty() && !row.raw_row_hash.is_empty() && !row.source_id.0.is_empty()
    }));
    assert!(semantic.rows.iter().all(|row| {
        row.raw_row_json.is_empty() && row.raw_row_hash.is_empty() && row.source_id.0.is_empty()
    }));
}

fn anomalous_row(timestamp: i64, transaction: &str) -> Value {
    let mut row = activity_row(timestamp, transaction.to_owned(), ASSET.to_owned(), 0);
    row["price"] = json!("1.1");
    row
}

#[tokio::test]
async fn anomaly_modes_count_mixed_pages_and_preserve_provenance() {
    use pe_source_polymarket_public::{
        ActivityRowAnomalyKind, fetch_complete_activity_with_acceptance,
        parse_activity_response_with_acceptance,
    };
    for (field, value, kind) in [
        (
            "price",
            json!("1.1"),
            ActivityRowAnomalyKind::PriceOutOfRange,
        ),
        (
            "outcomeIndex",
            json!(65536),
            ActivityRowAnomalyKind::UnmappedOutcome,
        ),
        (
            "usdcSize",
            json!("4.212e-7"),
            ActivityRowAnomalyKind::UnrepresentableDecimal,
        ),
    ] {
        let mut bad = activity_row(50, "0xanomaly".to_owned(), ASSET.to_owned(), 0);
        bad[field] = value;
        let mut first = (0..499)
            .map(|index| activity_row(60, format!("0xvalid{index}"), ASSET.to_owned(), 0))
            .collect::<Vec<_>>();
        first.push(bad.clone());
        let first_raw = serde_json::to_vec(&first).unwrap();
        let second = vec![activity_row(
            40,
            "0xother-page".to_owned(),
            ASSET.to_owned(),
            0,
        )];
        let api = FixtureFetcher::new(HashMap::from([
            (activity_url(None, 100, 0), first_raw.clone()),
            (
                activity_url(None, 100, 500),
                serde_json::to_vec(&second).unwrap(),
            ),
        ]));
        for mode in [
            ActivityRowAcceptance::Strict,
            ActivityRowAcceptance::Acquisition3,
        ] {
            let expected =
                parse_activity_response_with_acceptance(&first_raw, wallet(), &context(), mode)
                    .unwrap_err();
            assert!(
                matches!(fetch_complete_activity_with_acceptance(&api, BASE, wallet(), None, 100, mode).await, Err(ActivityReadError::Parse(error)) if error == expected)
            );
        }
        for mode in [
            ActivityRowAcceptance::StrictWithAnomalies,
            ActivityRowAcceptance::Acquisition4,
        ] {
            let read =
                fetch_complete_activity_with_acceptance(&api, BASE, wallet(), None, 100, mode)
                    .await
                    .unwrap();
            assert_eq!(read.rows.len(), 500);
            assert_eq!(read.anomalies.len(), 1);
            assert_eq!(read.anomalies[0].kind, kind);
            assert_eq!(
                read.pages
                    .iter()
                    .map(|page| page.row_count)
                    .collect::<Vec<_>>(),
                [500, 1]
            );
            assert_eq!(read.pages[0].anomalies, read.anomalies);
            assert_eq!(
                read.pages[0].raw_page_hash,
                blake3::hash(&first_raw).to_hex().to_string()
            );
            assert_eq!(
                read.pages[0].canonical_page_hash,
                pe_source_polymarket_public::canonical_page_hash(&first_raw).unwrap()
            );
            assert_eq!(
                read.buckets().unwrap().iter().map(Vec::len).sum::<usize>(),
                500
            );
            assert!(
                read.rows
                    .iter()
                    .all(|row| !row.raw_row_json.is_empty() && !row.raw_row_hash.is_empty())
            );
            let semantic = fetch_complete_activity_semantic(&api, BASE, wallet(), None, 100, mode)
                .await
                .unwrap();
            assert_eq!(semantic.anomalies, read.anomalies);
            assert!(semantic.rows.iter().all(|row| row.raw_row_hash.is_empty()));
            let wire = serde_json::to_vec(&read.pages[0]).unwrap();
            assert_eq!(
                serde_json::from_slice::<pe_source_polymarket_public::ReconciliationPageEvidence>(
                    &wire
                )
                .unwrap(),
                read.pages[0]
            );
            let legacy_wire = serde_json::to_value(&read.pages[1]).unwrap();
            assert!(legacy_wire.get("anomalies").is_none());
            assert!(
                serde_json::from_value::<pe_source_polymarket_public::ReconciliationPageEvidence>(
                    legacy_wire
                )
                .unwrap()
                .anomalies
                .is_empty()
            );
            first.push(bad.clone());
            let oversized = FixtureFetcher::new(HashMap::from([(
                activity_url(None, 100, 0),
                serde_json::to_vec(&first).unwrap(),
            )]));
            first.pop();
            assert!(matches!(
                fetch_complete_activity_with_acceptance(
                    &oversized,
                    BASE,
                    wallet(),
                    None,
                    100,
                    mode
                )
                .await,
                Err(ActivityReadError::PageTooLarge {
                    row_count: 501,
                    limit: 500
                })
            ));
        }
    }
}

#[tokio::test]
async fn anomaly_only_short_pages_and_ascending_lookups_obey_bounds() {
    use pe_source_polymarket_public::{
        activity_window_end_with_acceptance, fetch_activity_window_semantic_with_acceptance,
        fetch_complete_activity_with_acceptance,
    };
    let lookup_url = PolymarketEndpoint::UserPositionActivityWindowEnd {
        user: WALLET.to_owned(),
        start: 1,
        end: 100,
    }
    .url(BASE);
    for mode in [
        ActivityRowAcceptance::StrictWithAnomalies,
        ActivityRowAcceptance::Acquisition4,
    ] {
        let bad = anomalous_row(50, "0xanomaly");
        let raw = serde_json::to_vec(&vec![bad.clone()]).unwrap();
        let api = FixtureFetcher::new(HashMap::from([
            (activity_url(Some(0), 100, 0), raw.clone()),
            (lookup_url.clone(), raw),
        ]));
        let read =
            fetch_complete_activity_with_acceptance(&api, BASE, wallet(), Some(0), 100, mode)
                .await
                .unwrap();
        assert!(read.rows.is_empty());
        assert!(read.buckets().unwrap().is_empty());
        assert_eq!(read.anomalies.len(), 1);
        assert_eq!(read.pages[0].row_count, 1);
        assert_eq!(
            activity_window_end_with_acceptance(&api, BASE, wallet(), 0, 100, mode)
                .await
                .unwrap(),
            49
        );
        assert_eq!(
            fetch_activity_window_semantic_with_acceptance(&api, BASE, wallet(), 0, 100, mode)
                .await
                .unwrap()
                .unwrap()
                .anomalies,
            read.anomalies
        );
        let two = FixtureFetcher::new(HashMap::from([(
            lookup_url.clone(),
            serde_json::to_vec(&vec![bad.clone(), bad]).unwrap(),
        )]));
        assert!(matches!(
            activity_window_end_with_acceptance(&two, BASE, wallet(), 0, 100, mode).await,
            Err(ActivityReadError::PageTooLarge {
                row_count: 2,
                limit: 1
            })
        ));
        for second in [0, 101] {
            let raw = serde_json::to_vec(&vec![anomalous_row(second, "0xoutside")]).unwrap();
            let api = FixtureFetcher::new(HashMap::from([
                (lookup_url.clone(), raw.clone()),
                (activity_url(Some(0), 100, 0), raw),
            ]));
            assert!(
                matches!(activity_window_end_with_acceptance(&api, BASE, wallet(), 0, 100, mode).await, Err(ActivityReadError::RowOutsideBounds { timestamp, .. }) if timestamp == second)
            );
            assert!(
                matches!(fetch_complete_activity_with_acceptance(&api, BASE, wallet(), Some(0), 100, mode).await, Err(ActivityReadError::RowOutsideBounds { timestamp, .. }) if timestamp == second)
            );
        }
    }
}

#[tokio::test]
async fn anomaly_numeric_range_is_checked_by_every_reader() {
    use pe_source_polymarket_public::{
        activity_window_end_with_acceptance, fetch_complete_activity_with_acceptance,
    };
    let lookup_url = PolymarketEndpoint::UserPositionActivityWindowEnd {
        user: WALLET.to_owned(),
        start: 1,
        end: 100,
    }
    .url(BASE);
    for mode in [
        ActivityRowAcceptance::StrictWithAnomalies,
        ActivityRowAcceptance::Acquisition4,
    ] {
        for token in ["1e400", "\"1e400\""] {
            let row = serde_json::to_string(&anomalous_row(50, "0xrange"))
                .unwrap()
                .replace("\"price\":\"1.1\"", &format!("\"price\":{token}"));
            let raw = format!("[{row}]").into_bytes();
            let api = FixtureFetcher::new(HashMap::from([
                (lookup_url.clone(), raw.clone()),
                (activity_url(Some(0), 100, 0), raw),
            ]));
            let end = activity_window_end_with_acceptance(&api, BASE, wallet(), 0, 100, mode).await;
            let read =
                fetch_complete_activity_with_acceptance(&api, BASE, wallet(), Some(0), 100, mode)
                    .await;
            if token.starts_with('"') {
                assert_eq!(end.unwrap(), 49);
                assert_eq!(read.unwrap().anomalies.len(), 1);
            } else {
                assert!(matches!(end, Err(ActivityReadError::Parse(_))));
                assert!(matches!(read, Err(ActivityReadError::Parse(_))));
            }
        }
    }
}

#[tokio::test]
async fn anomaly_split_minimum_keeps_saturated_evidence_without_admitting_parent_rows() {
    use pe_source_polymarket_public::fetch_complete_activity_with_acceptance;
    let bad = anomalous_row(50, "0xanomaly");
    let valid = activity_row(70, "0xvalid".to_owned(), ASSET.to_owned(), 0);
    let mut parent = vec![valid.clone(); 499];
    parent.push(bad.clone());
    let mut responses = HashMap::new();
    for offset in (0..=ACTIVITY_MAX_OFFSET).step_by(500) {
        responses.insert(
            activity_url(Some(0), 100, offset),
            serde_json::to_vec(&parent).unwrap(),
        );
    }
    responses.insert(activity_url(Some(0), 49, 0), b"[]".to_vec());
    responses.insert(
        activity_url(Some(49), 50, 0),
        serde_json::to_vec(&vec![bad]).unwrap(),
    );
    responses.insert(
        activity_url(Some(50), 100, 0),
        serde_json::to_vec(&vec![valid]).unwrap(),
    );
    let api = FixtureFetcher::new(responses);
    for mode in [
        ActivityRowAcceptance::StrictWithAnomalies,
        ActivityRowAcceptance::Acquisition4,
    ] {
        let read =
            fetch_complete_activity_with_acceptance(&api, BASE, wallet(), Some(0), 100, mode)
                .await
                .unwrap();
        assert_eq!(read.rows.len(), 1);
        assert_eq!(read.anomalies.len(), 1);
        assert_eq!(read.anomalies[0].row_index, 0);
        assert_eq!(
            read.pages
                .iter()
                .map(|page| page.anomalies.len())
                .sum::<usize>(),
            12
        );
        assert_eq!(
            read.pages
                .iter()
                .filter(|page| page.row_count == 500)
                .count(),
            11
        );
        assert!(
            read.pages
                .iter()
                .filter(|page| page.row_count == 500)
                .all(|page| page.anomalies[0].row_index == 499)
        );
    }
}

#[tokio::test]
async fn anomaly_only_saturated_terminal_second_is_incomplete() {
    use pe_source_polymarket_public::{
        fetch_activity_window_semantic_with_acceptance, fetch_complete_activity_with_acceptance,
    };
    let api = InclusiveActivityApi::new(vec![anomalous_row(50, "0xanomaly"); 5500]);
    for mode in [
        ActivityRowAcceptance::StrictWithAnomalies,
        ActivityRowAcceptance::Acquisition4,
    ] {
        assert!(matches!(
            fetch_complete_activity_with_acceptance(&api, BASE, wallet(), Some(49), 50, mode).await,
            Err(ActivityReadError::SaturatedTerminalSecond {
                end: 50,
                offset: 5000
            })
        ));
        assert!(matches!(
            fetch_activity_window_semantic_with_acceptance(&api, BASE, wallet(), 49, 50, mode)
                .await,
            Err(ActivityReadError::SaturatedTerminalSecond {
                end: 50,
                offset: 5000
            })
        ));
        assert!(
            fetch_activity_window_semantic_with_acceptance(&api, BASE, wallet(), 0, 100, mode)
                .await
                .unwrap()
                .is_none()
        );
    }
}

#[tokio::test]
async fn anomaly_mapping_uses_classification_and_metadata_without_outcome_stamps() {
    use pe_source_polymarket_public::fetch_complete_activity_with_acceptance;
    for combo in [false, true] {
        let mut bad = anomalous_row(50, "0xanomaly");
        bad["isCombo"] = json!(combo);
        let read = fetch_complete_activity_with_acceptance(
            &activity_fixture(bad.clone()),
            BASE,
            wallet(),
            None,
            100,
            ActivityRowAcceptance::StrictWithAnomalies,
        )
        .await
        .unwrap();
        let mut mapping = ActivityAssetMapping::from_rows_with_anomalies(&[], &read.anomalies);
        assert_eq!(read.asset_mapping().unwrap(), mapping);
        let asset = PolymarketTokenId(ASSET.to_owned());
        assert_eq!(mapping.tokens().collect::<Vec<_>>(), [&asset]);
        assert!(mapping.identity(&asset).is_none());
        assert!(mapping.unresolved()[&asset].is_empty());
        let verified = VerifiedTokenIdentity {
            condition_id: PolymarketConditionId(CONDITION.to_owned()),
            outcome: OutcomeId(1),
            evidence_hash: "metadata".to_owned(),
        };
        mapping.apply_verified(&asset, &verified).unwrap();
        assert_eq!(
            mapping.identity(&asset).unwrap().classification,
            if combo {
                PositionClassification::Combo
            } else {
                PositionClassification::Ordinary
            }
        );
        let mut opposite = read.anomalies[0].clone();
        opposite.is_combo = !combo;
        let mut conflict_read = read.clone();
        conflict_read.anomalies.push(opposite);
        let constructor =
            ActivityAssetMapping::from_rows_with_anomalies(&[], &conflict_read.anomalies);
        assert_eq!(conflict_read.asset_mapping().unwrap(), constructor);
        let mut conflict = conflict_read.asset_mapping().unwrap();
        assert!(matches!(
            conflict.apply_verified(&asset, &verified),
            Err(PositionReadError::MixedActivityClassification { .. })
        ));
        // Foreign-wallet evidence for the same asset never classifies it.
        let mut foreign = read.anomalies[0].clone();
        foreign.is_combo = !combo;
        foreign.kind = ActivityRowAnomalyKind::ForeignWallet;
        let mut foreign_read = read.clone();
        foreign_read.anomalies.push(foreign);
        assert_eq!(
            foreign_read.asset_mapping().unwrap(),
            read.asset_mapping().unwrap()
        );
        for kind in ["SPLIT", "MERGE"] {
            bad["type"] = json!(kind);
            bad["conditionId"] = json!(CONDITION);
            bad.as_object_mut().unwrap().remove("asset");
            let read = fetch_complete_activity_with_acceptance(
                &activity_fixture(bad.clone()),
                BASE,
                wallet(),
                None,
                100,
                ActivityRowAcceptance::StrictWithAnomalies,
            )
            .await
            .unwrap();
            let mut mapping = read.asset_mapping().unwrap();
            assert_eq!(
                mapping,
                ActivityAssetMapping::from_rows_with_anomalies(&[], &read.anomalies)
            );
            assert_eq!(
                mapping.split_merge_conditions().collect::<Vec<_>>(),
                [&verified.condition_id]
            );
            mapping
                .insert_verified_split_merge(&verified.condition_id, asset.clone(), &verified)
                .unwrap();
            let positions = FixtureFetcher::new(HashMap::from([
                (position_url(PositionPartition::NotRedeemable, 0), serde_json::to_vec(&vec![json!({"proxyWallet": WALLET, "asset": ASSET, "conditionId": CONDITION, "outcomeIndex": 1, "size": "1", "negativeRisk": false})]).unwrap()),
                (position_url(PositionPartition::Redeemable, 0), b"[]".to_vec()),
            ]));
            let held = fetch_complete_positions(&positions, BASE, wallet(), &mapping)
                .await
                .unwrap();
            assert_eq!(held.positions.len(), 1);
            assert_eq!(
                held.positions[0].classification,
                if combo {
                    PositionClassification::Combo
                } else {
                    PositionClassification::Ordinary
                }
            );
        }
    }
}
