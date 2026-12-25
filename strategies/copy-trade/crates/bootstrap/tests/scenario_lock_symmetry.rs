//! Scenario: persistent `CacheMutationLock` symmetry.
//!
//! Wallet-cache mutators must not run concurrently against the same cache; the
//! lock must be held before writable access. These tests acquire the lock
//! directly and verify that a competing acquisition fails promptly with
//! an operator-facing error.

#![cfg(feature = "scenario")]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use pe_bootstrap::error::BootstrapError;
use pe_bootstrap::lock::CacheMutationLock;
use tempfile::TempDir;

/// PASS: while a guard holds the cache lock, a second acquisition returns
/// `BootstrapError::Invalid` with the holder PID in the operator-facing message.
/// FAIL: concurrent acquisition succeeds or the error omits the holder PID.
///
/// All cache mutators must share this lock to prevent competing writes.
/// This test exercises lock contention independently of CLI dispatch.
#[test]
fn cache_lock_refuses_concurrent_acquire_from_any_caller() {
    let dir = TempDir::new().unwrap();
    let cache_path = dir.path().join("wallet_cache.db");

    let _first = CacheMutationLock::acquire(&cache_path).unwrap();
    let second = CacheMutationLock::acquire(&cache_path);
    match second {
        Err(BootstrapError::Invalid { message }) => {
            assert!(
                message.contains(&std::process::id().to_string()),
                "error must name the holder PID; got: {message}"
            );
        }
        other => panic!("expected Invalid, got: {other:?}"),
    }
}

/// PASS: after the holder drops the guard, a fresh acquire succeeds. This
///       is the normal post-sweep state: the persistent inode remains but the
///       next mutator can proceed without operator intervention.
/// FAIL: the kernel lock remains held after Drop.
#[test]
fn cache_lock_released_on_drop_allows_subsequent_acquire() {
    let dir = TempDir::new().unwrap();
    let cache_path = dir.path().join("wallet_cache.db");

    {
        let _first = CacheMutationLock::acquire(&cache_path).unwrap();
    }
    let _backfill = CacheMutationLock::acquire(&cache_path).unwrap();
}

/// PASS: the lock's PID-naming UX continues to point the operator at the
///       canonical remediation. Pins the message contract against future
///       drift; operator runbooks may grep for this exact wording.
/// FAIL: the message text changes silently, breaking runbooks.
#[test]
fn cache_lock_error_message_guides_operator_remediation() {
    let dir = TempDir::new().unwrap();
    let cache_path = dir.path().join("wallet_cache.db");

    let _first = CacheMutationLock::acquire(&cache_path).unwrap();
    match CacheMutationLock::acquire(&cache_path) {
        Err(BootstrapError::Invalid { message }) => {
            assert!(
                message.contains("Stop the running pe-bootstrap"),
                "operator-remediation phrase must be present; got: {message}"
            );
            assert!(
                message.contains("refusing to open the cache read-write"),
                "explanation of what's blocked must be present; got: {message}"
            );
        }
        other => panic!("expected Invalid, got: {other:?}"),
    }
}
