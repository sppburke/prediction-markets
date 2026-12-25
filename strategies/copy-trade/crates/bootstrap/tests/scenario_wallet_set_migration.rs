//! Scenarios for legacy wallet-set checkpoint compatibility.
//!
//! Checkpoints without `enumerated_topic_hashes` load with an empty list.
//! Saving populated topic hashes preserves existing wallets. Test-local predicates
//! model historical V1 completion and topic coverage.
//!
//! Determinism: pure in-process (no network, no clock).
//! Tests that write checkpoint files use a fresh `tempfile::TempDir`.

#![cfg(feature = "scenario")]
#![allow(clippy::unwrap_used, clippy::expect_used)]

use pe_bootstrap::chain::{
    ALL_EXCHANGE_CONTRACTS, ALL_ORDER_FILLED_TOPICS, TOPIC_ORDER_FILLED_V1, TOPIC_ORDER_FILLED_V2,
};
use pe_bootstrap::wallet_set::{self, WalletSetState};
use tempfile::TempDir;

fn contract_hex_set() -> Vec<String> {
    ALL_EXCHANGE_CONTRACTS
        .iter()
        .map(|c| format!("0x{c:x}"))
        .collect()
}

// ── Scenario A ───────────────────────────────────────────────────────────────
// PASS: a legacy JSON checkpoint without `enumerated_topic_hashes`
//       loads via `load_state` with `enumerated_topic_hashes.is_empty()`.
// FAIL: deserialization errors, OR the wallet list is lost.

#[tokio::test]
async fn pre_179_checkpoint_loads_with_empty_topics() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("wallet_set.json");

    // Legacy checkpoint shape with 4 contracts complete,
    // 3 wallets, no `enumerated_topic_hashes` field.
    let legacy = format!(
        r#"{{
            "completed_contracts": ["0x{c0:x}","0x{c1:x}","0x{c2:x}","0x{c3:x}"],
            "wallets": [
                "0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
                "0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "0xcccccccccccccccccccccccccccccccccccccccc"
            ]
        }}"#,
        c0 = ALL_EXCHANGE_CONTRACTS[0],
        c1 = ALL_EXCHANGE_CONTRACTS[1],
        c2 = ALL_EXCHANGE_CONTRACTS[2],
        c3 = ALL_EXCHANGE_CONTRACTS[3],
    );
    std::fs::write(&path, legacy).unwrap();

    let loaded = wallet_set::load_state(&path).unwrap().unwrap();
    assert_eq!(loaded.completed_contracts.len(), 4);
    assert_eq!(loaded.wallets.len(), 3);
    assert!(
        loaded.enumerated_topic_hashes.is_empty(),
        "pre-#179 checkpoint must load with empty enumerated_topic_hashes — \
         this is the sentinel that triggers the additive V2 sweep"
    );
}

// ── Scenario B ───────────────────────────────────────────────────────────────
// PASS: the test-local legacy predicate accepts a checkpoint with every exchange
//       contract complete and no enumerated topics.
// FAIL: a partial or empty checkpoint is classified as complete.

#[test]
fn legacy_v1_done_detector_matches_pre_179_state() {
    // A legacy checkpoint with every contract complete must match the detector.
    let pre_179 = WalletSetState {
        completed_contracts: contract_hex_set(),
        wallets: Vec::new(),
        enumerated_topic_hashes: Vec::new(),
    };
    assert!(
        legacy_v1_done(&pre_179),
        "all-contracts done = legacy V1-done"
    );

    // Three of four completed contracts must not satisfy the legacy completion predicate.
    let mut partial = pre_179.completed_contracts.clone();
    partial.pop();
    let partial_state = WalletSetState {
        completed_contracts: partial,
        wallets: Vec::new(),
        enumerated_topic_hashes: Vec::new(),
    };
    assert!(
        !legacy_v1_done(&partial_state),
        "3-of-4 contracts MUST NOT be treated as legacy-V1-done — \
         partial-legacy state needs a full additive sweep"
    );

    // Fresh install — empty checkpoint — must not match.
    let fresh = WalletSetState::default();
    assert!(
        !legacy_v1_done(&fresh),
        "empty checkpoint MUST NOT match legacy detector"
    );
}

// Test-local legacy predicate. Check membership so adding a contract to
// `ALL_EXCHANGE_CONTRACTS` cannot silently match an older four-entry list.
fn legacy_v1_done(state: &WalletSetState) -> bool {
    state.enumerated_topic_hashes.is_empty()
        && ALL_EXCHANGE_CONTRACTS
            .iter()
            .all(|c| state.completed_contracts.contains(&format!("0x{c:x}")))
}

// ── Scenario C ───────────────────────────────────────────────────────────────
// PASS: saving a state with `enumerated_topic_hashes` populated and re-loading
//       it round-trips without losing the field — even after migration from
//       a legacy checkpoint without the topic field on the same path.
// FAIL: the field is missing after save+load, OR wallets are lost.

#[test]
fn migration_round_trip_preserves_wallets_and_appends_topic_hashes() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("wallet_set.json");

    // The legacy checkpoint omits enumerated_topic_hashes.
    let legacy = format!(
        r#"{{"completed_contracts":["0x{c0:x}","0x{c1:x}","0x{c2:x}","0x{c3:x}"],"wallets":["0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa","0xbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"]}}"#,
        c0 = ALL_EXCHANGE_CONTRACTS[0],
        c1 = ALL_EXCHANGE_CONTRACTS[1],
        c2 = ALL_EXCHANGE_CONTRACTS[2],
        c3 = ALL_EXCHANGE_CONTRACTS[3],
    );
    std::fs::write(&path, legacy).unwrap();

    let mut state = wallet_set::load_state(&path).unwrap().unwrap();
    let pre_wallet_count = state.wallets.len();
    assert_eq!(pre_wallet_count, 2);
    assert!(state.enumerated_topic_hashes.is_empty());

    // Model a legacy checkpoint with the V1 topic recorded as complete.
    state
        .enumerated_topic_hashes
        .push(format!("{TOPIC_ORDER_FILLED_V1}"));
    // Model V2 completion with one additional wallet.
    state
        .wallets
        .push("0xcccccccccccccccccccccccccccccccccccccccc".to_owned());
    state
        .enumerated_topic_hashes
        .push(format!("{TOPIC_ORDER_FILLED_V2}"));

    wallet_set::save_state(&path, &state).unwrap();

    let reloaded = wallet_set::load_state(&path).unwrap().unwrap();
    assert_eq!(reloaded.wallets.len(), 3, "no wallet loss on round-trip");
    assert_eq!(reloaded.enumerated_topic_hashes.len(), 2);
    for topic in &ALL_ORDER_FILLED_TOPICS {
        assert!(
            reloaded
                .enumerated_topic_hashes
                .contains(&format!("{topic}")),
            "topic {topic} missing after round-trip"
        );
    }
    // Pre-existing contracts list is preserved verbatim (no destructive
    // rewrite per the "append-only / never destructive" requirement).
    assert_eq!(reloaded.completed_contracts.len(), 4);
}

// ── Scenario D ───────────────────────────────────────────────────────────────
// PASS: the test-local completion guard accepts all known topics and enough
//       completed contracts, then rejects the state when a topic is removed.
// FAIL: either completion check returns the wrong result.

#[test]
fn fully_migrated_checkpoint_triggers_skip_guard() {
    let migrated = WalletSetState {
        completed_contracts: contract_hex_set(),
        wallets: vec!["0xaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa".to_owned()],
        enumerated_topic_hashes: ALL_ORDER_FILLED_TOPICS
            .iter()
            .map(|h| format!("{h}"))
            .collect(),
    };
    assert!(
        skip_guard(&migrated),
        "fully migrated checkpoint must trigger the skip guard"
    );

    // Sanity: removing one topic from the migrated state must un-set the guard.
    let mut partial = migrated;
    partial.enumerated_topic_hashes.pop();
    assert!(
        !skip_guard(&partial),
        "skip guard MUST NOT fire when a topic is still missing"
    );
}

// Test-local legacy completion guard for contract count and topic membership.
fn skip_guard(state: &WalletSetState) -> bool {
    let all_topics_done = ALL_ORDER_FILLED_TOPICS
        .iter()
        .all(|h| state.enumerated_topic_hashes.contains(&format!("{h}")));
    state.completed_contracts.len() >= ALL_EXCHANGE_CONTRACTS.len() && all_topics_done
}
