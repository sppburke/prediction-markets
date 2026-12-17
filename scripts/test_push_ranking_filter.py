#!/usr/bin/env python3
"""Behaviour + drift guard for the active-only upload filter in
`scripts/push_ranking_to_supabase.py` (issue #350 WS3).

Stdlib-only (`unittest` + `sqlite3` + `tempfile`); builds a throwaway cache and
asserts the trade/resolution/completed-sweep freshness gates and recency filter
behave as specified. Also pins the argparse defaults to the
`docs/_GLOSSARY.md` values so a silent drift fails CI.

This test runs in CI as part of `.github/workflows/ci.yml` (Python drift-guard step).

Run: `python3 scripts/test_push_ranking_filter.py`
  or: `pytest scripts/test_push_ranking_filter.py -v`
"""
import io
import itertools
import json
import hashlib
import os
import sqlite3
import sys
import tempfile
import unittest
from contextlib import chdir, redirect_stderr
from pathlib import Path
from unittest import mock

# Import the push script as a module (its work is guarded behind `if __name__`).
sys.path.insert(0, str(Path(__file__).resolve().parent))
import push_ranking_to_supabase as pr  # noqa: E402
import rank_cycle_manifest  # noqa: E402

HOUR = 3600
NOW = 1_700_000_000  # fixed clock — determinism (no time.time() in assertions)
# The 15-minute market scope every new publication's oracle manifest carries (#784).
SCOPED = {"oracle_version": 8,
          "market_scope": {"recurrence": "15m", "count": 1, "digest": "d" * 64,
                           "end_date_min_unix": 0, "completed_at_unix": 1},
          "inputs": {"market_scope_sha256": "e" * 64}}


def _make_cache(
    path: str,
    trades: list[tuple[str, int]],
    *,
    resolution_fetched_at: int | None = NOW - HOUR,
    cursor: tuple[str, int] | None = ("", NOW - HOUR),
) -> None:
    """Build the minimal production-shaped tables read by the publication gate."""
    con = sqlite3.connect(path)
    con.execute(
        "CREATE TABLE trades (source_trade_id TEXT, wallet_hex TEXT, market_id TEXT, "
        "outcome_id TEXT, side TEXT, price_str TEXT, contracts TEXT, timestamp_unix INTEGER)"
    )
    con.execute("CREATE INDEX idx_trades_wallet_ts ON trades(wallet_hex, timestamp_unix)")
    con.executemany("INSERT INTO trades (wallet_hex, timestamp_unix) VALUES (?, ?)", trades)
    con.execute("CREATE TABLE market_resolutions (fetched_at_unix INTEGER NOT NULL)")
    if resolution_fetched_at is not None:
        con.execute(
            "INSERT INTO market_resolutions (fetched_at_unix) VALUES (?)",
            (resolution_fetched_at,),
        )
    con.execute(
        "CREATE TABLE source_cursor (key TEXT PRIMARY KEY, value TEXT NOT NULL, "
        "updated_at INTEGER NOT NULL)"
    )
    if cursor is not None:
        con.execute(
            "INSERT INTO source_cursor (key, value, updated_at) VALUES ('clob_closed', ?, ?)",
            cursor,
        )
    con.commit()
    con.close()


def _make_v2_cache(path: str) -> None:
    """Build only the completed v2 surfaces read by the publication gate."""
    con = sqlite3.connect(path)
    con.executescript(
        f"""
        PRAGMA user_version = 2;
        CREATE TABLE trades_v1_sealed (wallet_hex TEXT, timestamp_unix INTEGER);
        CREATE TABLE market_resolutions_v1_sealed (fetched_at_unix INTEGER);
        CREATE TABLE source_cursor_v1_sealed (
            key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at INTEGER NOT NULL
        );
        CREATE TABLE activity_coverage_manifests_v2 (
            generation INTEGER PRIMARY KEY, completed_at_unix INTEGER,
            cursors_json TEXT NOT NULL DEFAULT '{{}}'
        );
        CREATE TABLE activity_groups_v2 (
            wallet_hex TEXT, source_time_unix INTEGER, activity_type TEXT,
            coverage_generation INTEGER
        );
        CREATE INDEX idx_activity_groups_v2_wallet_time
            ON activity_groups_v2(wallet_hex, source_time_unix);
        CREATE TABLE activity_wallet_coverage_staging_v2 (
            generation INTEGER, wallet_hex TEXT, aggregate_count INTEGER,
            PRIMARY KEY (generation, wallet_hex)
        );
        CREATE TABLE clob_payout_coverage_manifests_v2 (
            generation INTEGER PRIMARY KEY, terminal_kind TEXT, completed_at_unix INTEGER
        );
        INSERT INTO trades_v1_sealed VALUES ('0xsealed', {NOW});
        INSERT INTO market_resolutions_v1_sealed VALUES ({NOW});
        INSERT INTO source_cursor_v1_sealed VALUES ('clob_closed', '', {NOW});
        INSERT INTO activity_coverage_manifests_v2 (generation, completed_at_unix)
            VALUES (1, {NOW - HOUR});
        INSERT INTO activity_groups_v2 VALUES ('0xaaa', {NOW - HOUR}, 'TRADE', 1);
        INSERT INTO activity_groups_v2 VALUES ('0xbbb', {NOW}, 'REDEEM', 1);
        INSERT INTO activity_groups_v2 VALUES ('0xpartial', {NOW}, 'TRADE', 2);
        INSERT INTO activity_wallet_coverage_staging_v2 VALUES (1, '0xaaa', 1), (1, '0xbbb', 1);
        INSERT INTO clob_payout_coverage_manifests_v2
            VALUES (1, 'end_cursor', {NOW - HOUR});
        """
    )
    con.commit()
    con.close()


def _make_snapshot_cache(path: str) -> None:
    """A WAL cache (as production is) with a quarantine table and one fresh
    trade, so the staleness gate passes while `0xaaa` is still excludable.
    """
    con = sqlite3.connect(path)
    con.executescript(
        f"""
        PRAGMA journal_mode = WAL;
        CREATE TABLE trades (source_trade_id TEXT, wallet_hex TEXT, market_id TEXT,
            outcome_id TEXT, side TEXT, price_str TEXT, contracts TEXT,
            timestamp_unix INTEGER);
        CREATE INDEX idx_trades_wallet_ts ON trades(wallet_hex, timestamp_unix);
        CREATE TABLE wallets (wallet_hex TEXT PRIMARY KEY, backfill_partial INTEGER
            DEFAULT 0, is_active INTEGER DEFAULT 1, is_infra INTEGER DEFAULT 0);
        CREATE TABLE market_resolutions (fetched_at_unix INTEGER NOT NULL);
        CREATE TABLE source_cursor (key TEXT PRIMARY KEY, value TEXT NOT NULL,
            updated_at INTEGER NOT NULL);
        INSERT INTO trades (wallet_hex, timestamp_unix) VALUES ('0xfresh', {NOW});
        INSERT INTO wallets (wallet_hex) VALUES ('0xaaa');
        INSERT INTO market_resolutions VALUES ({NOW - HOUR});
        INSERT INTO source_cursor VALUES ('clob_closed', '', {NOW - HOUR});
        """
    )
    con.commit()
    con.close()


class QuarantineSnapshotTest(unittest.TestCase):
    """A backfill committing between the quarantine read and the history read
    must not leak partial history into a publication. Both reads have to observe
    one snapshot, as `rank_cycle_manifest.snapshot` already does.
    """

    def setUp(self) -> None:
        self.dir = tempfile.TemporaryDirectory()
        self.db = os.path.join(self.dir.name, "cache.db")
        _make_snapshot_cache(self.db)

    def tearDown(self) -> None:
        self.dir.cleanup()

    def test_concurrent_backfill_commit_cannot_leak_partial_history(self) -> None:
        real = pr.partial_backfill_wallets

        def commit_between(connection, *args, **kwargs):
            """Capture the quarantine set, then let a backfill land."""
            captured = real(connection, *args, **kwargs)
            writer = sqlite3.connect(self.db)
            writer.execute("UPDATE wallets SET backfill_partial = 1 WHERE wallet_hex = '0xaaa'")
            writer.execute(
                "INSERT INTO trades (wallet_hex, timestamp_unix) VALUES ('0xaaa', ?)", (NOW,)
            )
            writer.commit()
            writer.close()
            return captured

        with mock.patch.object(pr, "partial_backfill_wallets", commit_between):
            kept, dropped, _ = pr.filter_active_rows(
                [{"wallet": "0xaaa"}], self.db, 72, 24, NOW
            )
        self.assertEqual(kept, [], "published a wallet a concurrent backfill made partial")
        self.assertEqual(dropped, 1)


class ActiveFilterTest(unittest.TestCase):
    def setUp(self) -> None:
        self.tmp = tempfile.TemporaryDirectory()
        self.db = str(Path(self.tmp.name) / "cache.db")

    def tearDown(self) -> None:
        self.tmp.cleanup()

    def test_drops_inactive_keeps_active(self) -> None:
        _make_cache(self.db, [
            ("0xaaa", NOW - 1 * HOUR),     # fresh -> keep
            ("0xbbb", NOW - 100 * HOUR),   # idle 100h > 72h -> drop
        ])
        rows = [{"wallet": "0xaaa"}, {"wallet": "0xbbb"}]
        kept, dropped, last = pr.filter_active_rows(rows, self.db, 72, 24, NOW)
        self.assertEqual([r["wallet"] for r in kept], ["0xaaa"])
        self.assertEqual(dropped, 1)
        # both wallets have a cached trade, so both appear in the map (#357) — incl. the dropped one.
        self.assertEqual(last, {"0xaaa": NOW - 1 * HOUR, "0xbbb": NOW - 100 * HOUR})

    def test_case_insensitive_match(self) -> None:
        # DB stores lowercase; the ranked CSV may carry mixed/upper case.
        _make_cache(self.db, [("0xabc", NOW - 1 * HOUR)])
        rows = [{"wallet": "0xABC"}]
        kept, dropped, last = pr.filter_active_rows(rows, self.db, 72, 24, NOW)
        self.assertEqual(len(kept), 1)
        self.assertEqual(dropped, 0)
        self.assertEqual(last, {"0xabc": NOW - 1 * HOUR})  # map keyed by lowercase wallet

    def test_wallet_absent_from_cache_is_dropped(self) -> None:
        _make_cache(self.db, [("0xaaa", NOW - 1 * HOUR)])
        rows = [{"wallet": "0xaaa"}, {"wallet": "0xnotincache"}]
        kept, dropped, _ = pr.filter_active_rows(rows, self.db, 72, 24, NOW)
        self.assertEqual([r["wallet"] for r in kept], ["0xaaa"])
        self.assertEqual(dropped, 1)

    def test_window_boundary_is_inclusive(self) -> None:
        # A trade exactly at the cutoff (NOW - window) is kept (>=). The fresh anchor
        # wallet keeps the cache itself non-stale so the boundary case is reachable.
        _make_cache(self.db, [
            ("0xfresh", NOW - 1 * HOUR),
            ("0xaaa", NOW - 72 * HOUR),
        ])
        rows = [{"wallet": "0xaaa"}]
        kept, dropped, _ = pr.filter_active_rows(rows, self.db, 72, 24, NOW)
        self.assertEqual(len(kept), 1)
        self.assertEqual(dropped, 0)

    def test_stale_cache_aborts(self) -> None:
        # Newest trade is 48h old > 24h staleness bound -> abort, do not filter.
        _make_cache(self.db, [("0xaaa", NOW - 48 * HOUR)])
        rows = [{"wallet": "0xaaa"}]
        with self.assertRaises(pr.RankingUnavailableError):
            pr.filter_active_rows(rows, self.db, 72, 24, NOW)

    def test_empty_cache_aborts(self) -> None:
        _make_cache(self.db, [])
        rows = [{"wallet": "0xaaa"}]
        with self.assertRaises(pr.RankingUnavailableError):
            pr.filter_active_rows(rows, self.db, 72, 24, NOW)

    def test_missing_clob_cursor_aborts(self) -> None:
        _make_cache(self.db, [("0xaaa", NOW - HOUR)], cursor=None)
        with self.assertRaisesRegex(pr.CacheStaleError, "no completed CLOB sweep"):
            pr.filter_active_rows([{"wallet": "0xaaa"}], self.db, 72, 24, NOW)

    def test_stale_completed_clob_cursor_aborts(self) -> None:
        _make_cache(
            self.db,
            [("0xaaa", NOW - HOUR)],
            cursor=("", NOW - 48 * HOUR),
        )
        with self.assertRaisesRegex(pr.CacheStaleError, "completed CLOB sweep is 48.0h old"):
            pr.filter_active_rows([{"wallet": "0xaaa"}], self.db, 72, 24, NOW)

    def test_fresh_nonempty_clob_cursor_aborts(self) -> None:
        _make_cache(
            self.db,
            [("0xaaa", NOW - HOUR)],
            cursor=("PAGE2", NOW - HOUR),
        )
        with self.assertRaisesRegex(pr.CacheStaleError, "CLOB sweep is incomplete"):
            pr.filter_active_rows([{"wallet": "0xaaa"}], self.db, 72, 24, NOW)

    def test_fresh_completed_clob_cursor_probe(self) -> None:
        _make_cache(self.db, [("0xaaa", NOW - HOUR)])
        con = sqlite3.connect(self.db)
        try:
            self.assertEqual(pr._clob_sweep_completed_at(con), ("", NOW - HOUR))
        finally:
            con.close()

    def test_stale_resolution_max_aborts(self) -> None:
        _make_cache(
            self.db,
            [("0xaaa", NOW - HOUR)],
            resolution_fetched_at=NOW - 48 * HOUR,
        )
        with self.assertRaisesRegex(pr.CacheStaleError, "newest resolution fetch is 48.0h old"):
            pr.filter_active_rows([{"wallet": "0xaaa"}], self.db, 72, 24, NOW)

    def test_missing_resolution_max_aborts(self) -> None:
        _make_cache(
            self.db,
            [("0xaaa", NOW - HOUR)],
            resolution_fetched_at=None,
        )
        with self.assertRaisesRegex(pr.CacheStaleError, "newest resolution fetch is unknown"):
            pr.filter_active_rows([{"wallet": "0xaaa"}], self.db, 72, 24, NOW)

    def test_fresh_resolution_max_probe_and_everything_passes(self) -> None:
        _make_cache(self.db, [("0xaaa", NOW - HOUR)])
        con = sqlite3.connect(self.db)
        try:
            self.assertEqual(pr._newest_resolution_fetch(con), NOW - HOUR)
        finally:
            con.close()
        kept, dropped, _ = pr.filter_active_rows(
            [{"wallet": "0xaaa"}], self.db, 72, 24, NOW
        )
        self.assertEqual(kept, [{"wallet": "0xaaa"}])
        self.assertEqual(dropped, 0)

    def test_incremental_complete_history_and_retained_exclusions_preserve_freshness_boundary(self) -> None:
        _make_v2_cache(self.db)
        with sqlite3.connect(self.db) as con:
            con.execute("DELETE FROM activity_groups_v2 WHERE coverage_generation = 2")
            con.execute("UPDATE activity_groups_v2 SET coverage_generation = 7, source_time_unix = ? WHERE wallet_hex = '0xaaa'", (NOW - 24 * HOUR,))
            con.execute("INSERT INTO activity_groups_v2 VALUES ('0xexcluded', ?, 'TRADE', 1)", (NOW,))
            con.execute("INSERT INTO activity_coverage_manifests_v2 (generation, completed_at_unix) VALUES (7, ?)", (NOW,))
            con.execute("INSERT INTO activity_wallet_coverage_staging_v2 VALUES (7, '0xaaa', 1), (7, '0xexcluded', 0)")
        rows = [{"wallet": "0xaaa"}, {"wallet": "0xexcluded"}]
        kept, dropped, last = pr.filter_active_rows(rows, self.db, 72, 24, NOW)
        self.assertEqual((kept, dropped, last), ([rows[0]], 1, {"0xaaa": NOW - 24 * HOUR}))
        # Neither a recent historical excluded row nor a recent manifest clock
        # can make an old effective trade pass the unchanged source-time gate.
        with self.assertRaises(pr.CacheStaleError):
            pr.filter_active_rows(rows, self.db, 72, 24, NOW + 1)

    def test_newest_trade_reads_receipted_wallets_in_both_receipt_formats(self) -> None:
        # The index-end lookup must equal the generation-wide scan it replaced:
        # a newer non-trade row, a deferred wallet's newer older-generation trade
        # and an excluded wallet's row never count, for either receipt format.
        _make_v2_cache(self.db)
        receipts = [("0xaaa", 2), ("0xccc", 1), ("0xdeferred", 0)]
        with sqlite3.connect(self.db) as con:
            con.executemany(
                "INSERT INTO activity_groups_v2 VALUES (?, ?, ?, ?)",
                [("0xaaa", NOW - 3 * HOUR, "TRADE", 7), ("0xaaa", NOW - HOUR, "REDEEM", 7),
                 ("0xccc", NOW - 2 * HOUR, "TRADE", 7), ("0xdeferred", NOW, "TRADE", 1)],
            )
            con.execute("INSERT INTO activity_coverage_manifests_v2 (generation, completed_at_unix) VALUES (7, ?)", (NOW,))
            scan = "SELECT MAX(source_time_unix) FROM activity_groups_v2 WHERE activity_type = 'TRADE' AND coverage_generation = 7"
            expected = con.execute(scan).fetchone()[0]
            self.assertEqual(expected, NOW - 2 * HOUR)
            con.executemany("INSERT INTO activity_wallet_coverage_staging_v2 VALUES (7, ?, ?)", receipts)
            self.assertEqual(rank_cycle_manifest.newest_trade_unix(con), expected)
            con.execute("DELETE FROM activity_wallet_coverage_staging_v2 WHERE generation = 7")
            embedded = [{"wallet_hex": wallet, "aggregate_count": count} for wallet, count in receipts]
            con.execute("UPDATE activity_coverage_manifests_v2 SET cursors_json = ? WHERE generation = 7",
                        (json.dumps(embedded),))
            self.assertEqual(rank_cycle_manifest.newest_trade_unix(con), expected)

    def test_v2_filter_reads_only_latest_completed_trade_and_payout_generations(self) -> None:
        _make_v2_cache(self.db)
        rows = [
            {"wallet": "0xaaa"},
            {"wallet": "0xbbb"},
            {"wallet": "0xpartial"},
            {"wallet": "0xsealed"},
        ]

        kept, dropped, last = pr.filter_active_rows(rows, self.db, 72, 24, NOW)

        self.assertEqual(kept, [{"wallet": "0xaaa"}])
        self.assertEqual(dropped, 3)
        self.assertEqual(last, {"0xaaa": NOW - HOUR})
        with sqlite3.connect(self.db) as con:
            self.assertEqual(rank_cycle_manifest.newest_trade_unix(con), NOW - HOUR)
            self.assertEqual(pr._newest_resolution_fetch(con), NOW - HOUR)
            self.assertEqual(pr._clob_sweep_completed_at(con), ("", NOW - HOUR))


class DefaultsDriftTest(unittest.TestCase):
    """Pin argparse defaults to docs/_GLOSSARY.md. On an intentional change, co-update
    docs/_GLOSSARY.md AND these literals together."""

    def test_defaults_match_glossary(self) -> None:
        a = pr.build_parser().parse_args(["--ranked-csv", "x.csv"])
        self.assertEqual(a.active_window_hours, 72)       # upload_active_window_hours
        self.assertEqual(a.max_cache_staleness_hours, 24)  # upload_max_cache_staleness_hours
        self.assertEqual(a.keep_batches, 1080)            # ranking_batches_retention (#411; raised to 1080 at run28 cutover)
        self.assertIsNone(a.db)                            # filter off unless --db given
        self.assertEqual(pr.SUPABASE_MAX_RETRIES, 5)       # ranking_publish_max_retries
        self.assertEqual(pr.SUPABASE_RETRY_BASE_SECS, 1)   # ranking_publish_retry_base_secs
        self.assertEqual(pr.SUPABASE_RETRY_MAX_SECS, 30)   # ranking_publish_retry_max_secs
        self.assertEqual(pr.SUPABASE_PUBLISH_TIMEOUT_SECS, 150)  # ranking_publish_timeout_secs


class BuildEntriesTest(unittest.TestCase):
    """`build_entries` stamps each pushed row with the wallet's real last trade (#357)."""

    def test_entries_carry_last_trade_unix(self) -> None:
        top = [
            {"wallet": "0xAAA", "mean_net_ls": "0.1", "tstat_net_ls": "2.0",
             "fill_rate": "0.5", "n_filled": "10", "hit_rate": "0.6", "avg_price": "0.4"},
            {"wallet": "0xbbb"},  # missing numerics + absent from the map
        ]
        entries = pr.build_entries(top, last_trade_map={"0xaaa": NOW - 5 * HOUR})
        self.assertEqual(entries[0]["last_trade_unix"], NOW - 5 * HOUR)  # keyed by lowercase
        self.assertIsNone(entries[1]["last_trade_unix"])                 # absent -> NULL
        self.assertEqual(entries[0]["rank"], 1)
        self.assertEqual(entries[0]["wallet_hex"], "0xAAA")             # original case preserved
        self.assertNotIn("batch_id", entries[0])                         # RPC injects atomically
        self.assertIsNone(entries[1]["ls_edge"])                        # blank numeric -> NULL

    def test_entries_carry_the_ranker_verdict(self) -> None:
        # The producer writes a Python bool through csv.DictWriter, so the file literally holds
        # `True`/`False` (#518) — case normalisation is load-bearing, not cosmetic.
        top = [
            {"wallet": "0xaaa", "survives": "True"},
            {"wallet": "0xbbb", "survives": "False"},
            {"wallet": "0xccc"},  # key absent entirely -> SQL NULL, never admitted
        ]
        entries = pr.build_entries(top, last_trade_map={})
        self.assertIs(entries[0]["survives"], True)
        self.assertIs(entries[1]["survives"], False)
        self.assertIsNone(entries[2]["survives"])

    def test_unparseable_verdict_raises_instead_of_degrading_to_false(self) -> None:
        # Silently reading a malformed verdict as False would drop a genuine survivor out of the
        # live watchlist; fail closed at parse time instead.
        with self.assertRaises(ValueError):
            pr.build_entries([{"wallet": "0xaaa", "survives": "yes"}], last_trade_map={})


class PublishRequestTest(unittest.TestCase):
    def _request(self, keep_batches=0, verdicts=(True, False)):
        """Build a publish request. `verdicts=None` reproduces the LEGACY pre-#518 shape,
        where the key is absent from every entry — the durable-recovery case that must keep
        validating and replaying unchanged."""
        batch = {
            "classifier_version": 6,
            "git_sha": "abc123",
            "band_lo": 0.15,
            "band_hi": 0.85,
            "ttr_floor_secs": 30,
            "ttr_max_secs": 172800,
            "latency_shift_secs": 20,
            "universe_size": 2,
            "notes": "test",
        }
        entries = [
            {
                "rank": 1,
                "wallet_hex": "0xaaa",
                "ls_edge": 0.1,
                "ls_tstat": 2.5,
                "fill_rate": 0.8,
                "n_trades": 20,
                "hit_rate": 0.6,
                "avg_price": 0.4,
                "last_trade_unix": NOW,
            },
            {
                "rank": 2,
                "wallet_hex": "0xbbb",
                "ls_edge": None,
                "ls_tstat": None,
                "fill_rate": None,
                "n_trades": None,
                "hit_rate": None,
                "avg_price": None,
                "last_trade_unix": None,
            },
        ]
        for entry in entries:
            entry.update(history_through_unix=NOW, scope_drops=[])
        if verdicts is not None:
            for entry, verdict in zip(entries, verdicts):
                entry["survives"] = verdict
        return pr.build_publish_request(batch, entries, keep_batches)

    def test_request_round_trip_and_content_hash_tamper_detection(self):
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "request.json"
            request = self._request()
            pr.save_publish_request(str(path), request)
            self.assertEqual(pr.load_publish_request(str(path)), request)
            tampered = pr.load_publish_request(str(path))
            tampered["entries"][0]["wallet_hex"] = "0xchanged"
            with self.assertRaisesRegex(ValueError, "content hash mismatch"):
                pr.validate_publish_request(tampered)

    def test_atomic_write_fsyncs_file_then_rename_then_parent_directory(self):
        """PASS: the durable write orders file fsync before rename and directory fsync after it.
        FAIL: rename can become visible without the containing directory being synchronized."""
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "request.json"
            events = []
            directory_fds = set()

            def fsync_fn(fd):
                events.append("directory_fsync" if fd in directory_fds else "file_fsync")
                os.fsync(fd)

            def replace_fn(source, destination):
                events.append("replace")
                os.replace(source, destination)

            def directory_open_fn(directory, flags):
                fd = os.open(directory, flags)
                directory_fds.add(fd)
                events.append("directory_open")
                return fd

            def close_fn(fd):
                events.append("directory_close")
                directory_fds.discard(fd)
                os.close(fd)

            pr._atomic_write_text(
                path,
                "durable\n",
                replace_fn=replace_fn,
                fsync_fn=fsync_fn,
                directory_open_fn=directory_open_fn,
                close_fn=close_fn,
            )
            self.assertEqual(
                events,
                ["file_fsync", "replace", "directory_open", "directory_fsync",
                 "directory_close"],
            )
            self.assertEqual(path.read_text(), "durable\n")
        print("PASS: atomic request writes fsync the parent after rename")

    def test_cache_activation_is_bound_into_publish_key(self):
        """PASS: exact request recovery retains the side/fixed/prior/hash tuple;
        changing any activation field invalidates the publication key."""
        activation = {
            "side_path": "data/side.db",
            "fixed_path": "data/wallet_cache.db",
            "prior_cache_backup_path": "data/wallet_cache.prior.db",
            "expected_sha256": "a" * 64,
        }
        baseline = self._request()
        request = pr.build_publish_request(
            baseline["batch"], baseline["entries"], baseline["keep_batches"], activation
        )
        self.assertEqual(request["cache_activation"], activation)
        changed = json.loads(json.dumps(request))
        changed["cache_activation"]["expected_sha256"] = "b" * 64
        with self.assertRaisesRegex(ValueError, "content hash mismatch"):
            pr.validate_publish_request(changed)
        print("PASS: publication key binds the exact cache activation tuple")

    def test_two_file_request_binds_stage_evidence_while_fixed_is_absent(self):
        """Proves the new binding survives the rename gap and refuses changed H0 evidence."""
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            side, fixed, displaced = root / "cycle.side.db", root / "fixed.db", root / "cycle.displaced.db"
            evidence = side.with_suffix(".stage.json")
            evidence.write_text(json.dumps(dict(version=1, side_path=str(side), fixed_path=str(fixed),
                                                prior_path=str(root / "cycle.prior.db"), displaced_path=str(displaced),
                                                source_sha256="a" * 64)))
            activation = dict(side_path=str(side), fixed_path=str(fixed), prior_cache_backup_path=str(displaced),
                              expected_sha256="b" * 64, stage_evidence_sha256=hashlib.sha256(evidence.read_bytes()).hexdigest())
            baseline = self._request()
            request = pr.build_publish_request(baseline["batch"], baseline["entries"], baseline["keep_batches"], activation)
            pr.validate_publish_request(request)
            path = root / "request.json"
            pr.save_publish_request(str(path), request)
            with mock.patch.object(sys, "argv", ["push", "--validate-request", str(path)]), mock.patch("sys.stdout", new_callable=io.StringIO) as stdout:
                self.assertEqual(pr.main(), 0)
            self.assertEqual(stdout.getvalue().splitlines(), list(activation.values()))
            self.assertFalse(fixed.exists())
            evidence.write_text(evidence.read_text().replace("a" * 64, "c" * 64))
            with self.assertRaisesRegex(ValueError, "stage evidence differs"):
                pr.validate_publish_request(request)

    def test_validate_request_cli_returns_only_validated_activation_tuple(self):
        activation = {
            "side_path": "data/side.db",
            "fixed_path": "data/wallet_cache.db",
            "prior_cache_backup_path": "data/wallet_cache.prior.db",
            "expected_sha256": "a" * 64,
        }
        baseline = self._request()
        request = pr.build_publish_request(
            baseline["batch"], baseline["entries"], baseline["keep_batches"], activation
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "request.json"
            pr.save_publish_request(str(path), request)
            with (
                mock.patch.object(sys, "argv", ["push", "--validate-request", str(path)]),
                mock.patch("sys.stdout", new_callable=io.StringIO) as stdout,
            ):
                self.assertEqual(pr.main(), 0)
            self.assertEqual(stdout.getvalue().splitlines(), list(activation.values()))

            tampered = json.loads(path.read_text())
            tampered["cache_activation"]["side_path"] = "data/tampered.db"
            path.write_text(json.dumps(tampered))
            with (
                mock.patch.object(sys, "argv", ["push", "--validate-request", str(path)]),
                mock.patch("sys.stderr", new_callable=io.StringIO) as stderr,
            ):
                self.assertEqual(pr.main(), 1)
            self.assertIn("content hash mismatch", stderr.getvalue())
        print("PASS: validation emits the bound tuple and rejects tampering")

    def test_current_batch_snapshot_is_atomic_and_normalized(self):
        """PASS: cycle start freezes the active batch before any publication write."""
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "before.json"
            with (
                mock.patch.object(sys, "argv", ["push", "--snapshot-current", str(output)]),
                mock.patch.dict(
                    os.environ,
                    {"SUPABASE_URL": "https://x.supabase.co",
                     "SUPABASE_SECRET_KEY": "secret"},
                    clear=True,
                ),
                mock.patch.object(
                    pr, "_req",
                    side_effect=[(200, [{"batch_id": 42}]), (200, [{
                        "batch_id": 42, "rank": 1, "wallet_hex": "0xABC", "ls_tstat": 3.5,
                        "survives": True,
                    }])],
                ),
            ):
                self.assertEqual(pr.main(), 0)
            self.assertEqual(json.loads(output.read_text()), [{
                "rank": 1, "score": 3.5, "survives": True, "wallet": "0xabc",
            }])
        print("PASS: active published batch snapshot is deterministic")

    def test_pending_pointer_is_atomic_repository_relative(self):
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            request_path = Path("data/eval-results/cron-test/ranking_publish_request.json")
            request_path.parent.mkdir(parents=True)
            pr.save_publish_request(str(request_path), self._request())
            pending = Path("data/eval-results/rank_and_push.pending")
            pr.save_pending_pointer(str(pending), str(request_path))
            self.assertEqual(pending.read_text(), f"{request_path}\n")

    def test_prepare_only_seeds_exact_recovery_without_credentials_or_network(self):
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            csv_path = Path("data/eval-results/cron-test/latency_shift_ranked.csv")
            csv_path.parent.mkdir(parents=True)
            csv_path.write_text(
                "wallet,survives,tstat_net_ls\n0xaaa,true,2.5\n",
                encoding="utf-8",
            )
            manifest_path = csv_path.with_name("oracle_manifest.json")
            manifest_path.write_text(json.dumps({
                **SCOPED,
                "price_band": {"minimum_inclusive": 0.15, "maximum_exclusive": 0.85},
                "scheduled_horizon": {"minimum_secs": 10, "maximum_secs_exclusive": 172800},
                "latency_shift_secs": 2.0,
                "outputs": {"latency_shift_ranked_sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest()},
            }))
            request_path = csv_path.with_name("ranking_publish_request.json")
            pending_path = Path("data/eval-results/rank_and_push.pending")
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    [
                        "push",
                        "--ranked-csv",
                        str(csv_path),
                        "--request-file",
                        str(request_path),
                        "--pending-file",
                        str(pending_path),
                        "--manifest-file", str(manifest_path),
                        "--prepare-only",
                    ],
                ),
                mock.patch.dict("os.environ", {}, clear=True),
                mock.patch.object(pr, "_request_once") as network,
            ):
                self.assertEqual(pr.main(), 0)
            network.assert_not_called()
            request = pr.load_publish_request(str(request_path))
            self.assertEqual(request["entries"][0]["wallet_hex"], "0xaaa")
            self.assertEqual(pending_path.read_text(), f"{request_path}\n")

    def test_prepare_refuses_a_batch_that_cannot_state_eligibility(self):
        # #518 fail-closed at the cheapest point: a ranked file with no verdict column is
        # rejected during preparation, before anything durable or networked happens. Publishing
        # it would store NULLs, which the reader filter then refuses — a silently empty
        # watchlist instead of a loud, local failure.
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            csv_path = Path("data/eval-results/cron-test/latency_shift_ranked.csv")
            csv_path.parent.mkdir(parents=True)
            csv_path.write_text("wallet,tstat_net_ls\n0xaaa,2.5\n", encoding="utf-8")
            manifest_path = csv_path.with_name("oracle_manifest.json")
            manifest_path.write_text(json.dumps({
                **SCOPED,
                "price_band": {"minimum_inclusive": 0.15, "maximum_exclusive": 0.85},
                "scheduled_horizon": {"minimum_secs": 10, "maximum_secs_exclusive": 172800},
                "latency_shift_secs": 2.0,
                "outputs": {"latency_shift_ranked_sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest()},
            }))
            request_path = csv_path.with_name("ranking_publish_request.json")
            with (
                mock.patch.object(
                    sys, "argv",
                    ["push", "--ranked-csv", str(csv_path), "--request-file", str(request_path),
                     "--manifest-file", str(manifest_path), "--prepare-only"],
                ),
                mock.patch.dict("os.environ", {}, clear=True),
                mock.patch.object(pr, "_request_once") as network,
                redirect_stderr(io.StringIO()) as stderr,
            ):
                # Preparation failures are a clean permanent exit (1), never a traceback and
                # never the retryable 75 — a malformed ranked file will not fix itself.
                self.assertEqual(pr.main(), 1)
            self.assertIn("survives", stderr.getvalue())
            network.assert_not_called()
            self.assertFalse(request_path.exists(), "no durable request written")

    def test_prepare_accepts_the_producers_literal_boolean_spelling(self):
        # End-to-end through main(): the ranker's own `True`/`False` spelling must reach the
        # entry payload as real booleans.
        with tempfile.TemporaryDirectory() as tmp, chdir(tmp):
            csv_path = Path("data/eval-results/cron-test/latency_shift_ranked.csv")
            csv_path.parent.mkdir(parents=True)
            csv_path.write_text(
                "wallet,survives,tstat_net_ls\n0xaaa,True,2.5\n0xbbb,False,1.0\n",
                encoding="utf-8",
            )
            manifest_path = csv_path.with_name("oracle_manifest.json")
            manifest_path.write_text(json.dumps({
                **SCOPED,
                "price_band": {"minimum_inclusive": 0.15, "maximum_exclusive": 0.85},
                "scheduled_horizon": {"minimum_secs": 10, "maximum_secs_exclusive": 172800},
                "latency_shift_secs": 2.0,
                "outputs": {"latency_shift_ranked_sha256": hashlib.sha256(csv_path.read_bytes()).hexdigest()},
            }))
            request_path = csv_path.with_name("ranking_publish_request.json")
            with (
                mock.patch.object(
                    sys, "argv",
                    ["push", "--ranked-csv", str(csv_path), "--request-file", str(request_path),
                     "--manifest-file", str(manifest_path), "--prepare-only"],
                ),
                mock.patch.dict("os.environ", {}, clear=True),
                mock.patch.object(pr, "_request_once") as network,
            ):
                self.assertEqual(pr.main(), 0)
            network.assert_not_called()
            entries = pr.load_publish_request(str(request_path))["entries"]
            self.assertIs(entries[0]["survives"], True)
            self.assertIs(entries[1]["survives"], False)
            # Survivors sort ahead of failures, so rank 1 is the surviving wallet.
            self.assertEqual(entries[0]["wallet_hex"], "0xaaa")

    def test_rpc_publication_verifies_exact_returned_batch(self):
        request = self._request(keep_batches=0)
        latest = [
            {"batch_id": 42, "rank": 1, "survives": True},
            {"batch_id": 42, "rank": 2, "survives": False},
        ]
        with mock.patch.object(
            pr,
            "_req",
            side_effect=[(200, 42), (200, [{"batch_id": 42}]), (200, latest)],
        ) as request_mock:
            batch_id = pr.publish_request_to_supabase(
                request, "https://x.supabase.co", "secret"
            )
        self.assertEqual(batch_id, 42)
        self.assertEqual(request_mock.call_count, 3)
        self.assertIn("/latest_ranking?select=batch_id", request_mock.call_args_list[1].args[1])
        rpc = request_mock.call_args_list[0]
        self.assertEqual(rpc.args[0], "POST")
        self.assertTrue(rpc.args[1].endswith("/rest/v1/rpc/publish_ranking_batch_v2"))
        self.assertEqual(rpc.kwargs["body"]["p_publish_key"], request["publish_key"])
        self.assertNotIn("batch_id", rpc.kwargs["body"]["p_entries"][0])
        self.assertIs(rpc.kwargs["body"]["p_entries"][0]["survives"], True)
        # The post-publication read must ask for the verdict, or it cannot verify it (#518).
        self.assertIn("survives", request_mock.call_args_list[2].args[1])

    def test_only_the_publish_post_waits_past_the_rpc_limit(self) -> None:
        response = mock.MagicMock()
        response.__enter__.return_value.status = 200
        response.__enter__.return_value.read.return_value = b"[]"
        with mock.patch.object(pr.urllib.request, "urlopen", return_value=response) as urlopen:
            pr._request_once("POST", "https://x/rest/v1/rpc/publish_ranking_batch_v2", "k", body={})
            pr._request_once("GET", "https://x/rest/v1/latest_ranking?select=batch_id", "k")
            pr._request_once("DELETE", "https://x/rest/v1/ranking_batches?batch_id=lte.1", "k")
        self.assertEqual([call.kwargs["timeout"] for call in urlopen.call_args_list], [150, 30, 30])

    def test_rpc_publication_rejects_an_older_latest_batch(self):
        # Batch 42 committed but latest_ranking still exposes batch 41: the read-back must fail.
        request = self._request(keep_batches=0)

        def respond(method, url, key, body=None):
            if method == "POST":
                return 200, 42
            if "/latest_ranking?" in url:
                return 200, [{"batch_id": 41}]
            batch = int(url.split("batch_id=eq.")[1].split("&")[0])
            return 200, [{"batch_id": batch, "rank": 1, "survives": True},
                         {"batch_id": batch, "rank": 2, "survives": False}]

        with mock.patch.object(pr, "_req", side_effect=respond):
            with self.assertRaises(ValueError) as caught:
                pr.publish_request_to_supabase(request, "https://x.supabase.co", "secret")
        self.assertIn("latest_ranking did not expose exact batch 42", str(caught.exception))

    def test_rpc_publication_rejects_a_mismatched_stored_verdict(self):
        # The batch committed, but the stored verdict is not what this request sent — a real
        # defect in the publication path. Fail loudly rather than shipping a batch whose
        # eligibility column silently disagrees with the ranker.
        request = self._request(keep_batches=0)
        latest = [
            {"batch_id": 42, "rank": 1, "survives": False},   # submitted True
            {"batch_id": 42, "rank": 2, "survives": False},
        ]
        with mock.patch.object(pr, "_req", side_effect=[(200, 42), (200, [{"batch_id": 42}]), (200, latest)]):
            with self.assertRaises(ValueError) as caught:
                pr.publish_request_to_supabase(request, "https://x.supabase.co", "secret")
        self.assertIn("survives", str(caught.exception))

    def test_pre_release_request_loads_but_refuses_publication_before_rpc(self):
        request = self._request(keep_batches=0, verdicts=None)
        del request["batch"]["classifier_version"]
        request["publish_key"] = pr.publication_key(request["batch"], request["entries"])
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp) / "legacy.json"
            pr.save_publish_request(str(path), request)
            self.assertEqual(pr.load_publish_request(str(path)), request)
        with mock.patch.object(pr, "_req") as rpc:
            with self.assertRaisesRegex(ValueError, "pre-release requests"):
                pr.publish_request_to_supabase(request, "https://x.supabase.co", "secret")
        rpc.assert_not_called()

    def test_retry_transient_only_with_bounded_exponential_backoff(self):
        transient = pr.SupabaseRequestError("timeout", retryable=True)
        with mock.patch.object(
            pr,
            "_request_once",
            side_effect=[transient, transient, (200, {"ok": True})],
        ) as once:
            sleeps = []
            result = pr._req(
                "POST",
                "https://x",
                "secret",
                max_retries=5,
                sleep=sleeps.append,
            )
        self.assertEqual(result, (200, {"ok": True}))
        self.assertEqual(once.call_count, 3)
        self.assertEqual(sleeps, [1, 2])

    def test_retry_after_is_bounded_and_never_tight_loops(self):
        transient = pr.SupabaseRequestError(
            "HTTP 429", retryable=True, status=429, retry_after_secs=0
        )
        with mock.patch.object(
            pr,
            "_request_once",
            side_effect=[transient, (200, {"ok": True})],
        ):
            sleeps = []
            pr._req(
                "POST",
                "https://x",
                "secret",
                max_retries=1,
                sleep=sleeps.append,
            )
        self.assertEqual(sleeps, [1])

    def test_permanent_error_never_retries(self):
        permanent = pr.SupabaseRequestError(
            "HTTP 401", retryable=False, status=401
        )
        with mock.patch.object(pr, "_request_once", side_effect=permanent) as once:
            with self.assertRaises(pr.SupabaseRequestError):
                pr._req("POST", "https://x", "secret", sleep=lambda _: None)
        self.assertEqual(once.call_count, 1)

    def test_transient_exhaustion_raises_typed_error(self):
        transient = pr.SupabaseRequestError("timeout", retryable=True)
        with mock.patch.object(pr, "_request_once", side_effect=transient):
            sleeps = []
            with self.assertRaises(pr.TransientRetriesExhausted):
                pr._req(
                    "POST",
                    "https://x",
                    "secret",
                    max_retries=2,
                    sleep=sleeps.append,
                )
        self.assertEqual(sleeps, [1, 2])

    def test_main_maps_exhausted_transient_to_exit_75(self):
        with tempfile.TemporaryDirectory() as tmp:
            request_path = Path(tmp) / "request.json"
            pr.save_publish_request(str(request_path), self._request())
            with (
                mock.patch.object(
                    sys,
                    "argv",
                    ["push", "--resume-request", str(request_path)],
                ),
                mock.patch.dict(
                    "os.environ",
                    {"SUPABASE_URL": "https://x", "SUPABASE_SECRET_KEY": "secret"},
                    clear=True,
                ),
                mock.patch.object(
                    pr,
                    "publish_request_to_supabase",
                    side_effect=pr.TransientRetriesExhausted("timeout"),
                ),
            ):
                self.assertEqual(pr.main(), 75)


class PruneOldBatchesTest(unittest.TestCase):
    """`prune_old_batches` (#411): cutoff GET + `lte` DELETE shaping, the ≤N no-op, the
    disable switch, and the never-delete-latest guarantee. Mocks `_req` — no live network."""

    URL = "https://x.supabase.co"
    KEY = "secret"
    GET = (
        f"{URL}/rest/v1/ranking_batches"
        "?select=batch_id&order=batch_id.desc&offset=180&limit=1"
    )

    def test_prunes_when_over_keep(self) -> None:
        # GET yields the (keep+1)-th newest batch_id -> one DELETE lte that id, CASCADE drops entries.
        with mock.patch.object(pr, "_req", return_value=(200, [{"batch_id": 12345}])) as m:
            cutoff = pr.prune_old_batches(self.URL, self.KEY, 180)
        self.assertEqual(cutoff, 12345)
        self.assertEqual(m.call_count, 2)
        self.assertEqual(m.call_args_list[0].args[0], "GET")
        self.assertEqual(m.call_args_list[0].args[1], self.GET)
        self.assertEqual(m.call_args_list[1].args[0], "DELETE")
        self.assertEqual(
            m.call_args_list[1].args[1],
            f"{self.URL}/rest/v1/ranking_batches?batch_id=lte.12345",
        )
        self.assertEqual(m.call_args_list[1].kwargs.get("prefer"), "return=minimal")

    def test_noop_when_at_or_below_keep(self) -> None:
        # PostgREST returns [] (not null) past the end -> GET only, no DELETE.
        with mock.patch.object(pr, "_req", return_value=(200, [])) as m:
            cutoff = pr.prune_old_batches(self.URL, self.KEY, 180)
        self.assertIsNone(cutoff)
        self.assertEqual(m.call_count, 1)
        self.assertEqual(m.call_args_list[0].args[0], "GET")

    def test_disabled_when_keep_zero(self) -> None:
        with mock.patch.object(pr, "_req") as m:
            cutoff = pr.prune_old_batches(self.URL, self.KEY, 0)
        self.assertIsNone(cutoff)
        m.assert_not_called()  # no GET, no DELETE when disabled

    def test_malformed_response_raises_for_caller_to_swallow(self) -> None:
        # A row missing batch_id raises; main()'s best-effort except swallows it so a
        # succeeded push never fails on a prune hiccup (#411 — pins the contract).
        with mock.patch.object(pr, "_req", return_value=(200, [{}])):
            with self.assertRaises(KeyError):
                pr.prune_old_batches(self.URL, self.KEY, 180)

    def test_never_deletes_latest(self) -> None:
        # The cutoff is taken from offset=keep on a desc order, so the newest `keep` ids
        # (incl. max, what latest_ranking reads) are excluded by construction; the DELETE
        # only ever targets <= that cutoff. Assert the GET skips exactly `keep`, desc.
        with mock.patch.object(pr, "_req", return_value=(200, [{"batch_id": 999}])) as m:
            pr.prune_old_batches(self.URL, self.KEY, 25)
        get_url = m.call_args_list[0].args[1]
        self.assertIn("order=batch_id.desc", get_url)
        self.assertIn("offset=25", get_url)
        self.assertEqual(
            m.call_args_list[1].args[1],
            f"{self.URL}/rest/v1/ranking_batches?batch_id=lte.999",
        )


class ManifestBindingTest(unittest.TestCase):
    """#536: config_hash must bind the manifest to the ranking actually published."""

    def _prep(self, tamper: bool):
        import argparse
        import json as _json
        import tempfile
        from pathlib import Path

        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        root = Path(tmp.name)
        ranked = root / "latency_shift_ranked.csv"
        ranked.write_text(
            "wallet,n_total,n_filled,fill_rate,active_months,mean_net_ls,"
            "tstat_net_ls,n_eff,hit_rate,survives\n"
            "0x" + "a" * 40 + ",5,5,1.0,2,0.5,3.0,5.0,0.8,True\n"
        )
        import hashlib as _hashlib

        digest = _hashlib.sha256(ranked.read_bytes()).hexdigest()
        manifest = root / "oracle_manifest.json"
        manifest.write_text(_json.dumps({
            **SCOPED,
            "price_band": {"minimum_inclusive": 0.15, "maximum_exclusive": 0.85},
            "scheduled_horizon": {"minimum_secs": 10, "maximum_secs_exclusive": 172800},
            "latency_shift_secs": 2.0,
            "oracle": "first-entry-taker-print",
            "outputs": {"latency_shift_ranked_sha256": "0" * 64 if tamper else digest},
        }))
        return argparse.Namespace(
            ranked_csv=str(ranked), manifest_file=str(manifest), db=None,
            top_n=200, band_lo=0.15, band_hi=0.85, ttr_floor_secs=30,
            ttr_max_secs=172800, latency_shift_secs=2, universe_size=0,
            git_sha="test", notes="", keep_batches=0,
            active_window_hours=72, max_cache_staleness_hours=24,
        )

    def test_matching_manifest_produces_config_hash(self) -> None:
        req = pr.prepare_publish_request(self._prep(tamper=False), 1_700_000_000)
        self.assertIsNotNone(req["batch"]["config_hash"])
        print("PASS: matching manifest digest -> config_hash populated")

    def test_new_publication_requires_the_market_scope(self) -> None:
        def drop(key):
            return lambda value: value["market_scope"].pop(key)
        cases = {
            "version 7": lambda value: value.update(oracle_version=7),
            "no scope": lambda value: value.pop("market_scope"),
            "unknown recurrence": lambda value: value["market_scope"].update(recurrence="hourly"),
            "zero count": lambda value: value["market_scope"].update(count=0),
            "bad digest": lambda value: value["market_scope"].update(digest="x"),
            "no floor": drop("end_date_min_unix"),
            "no acquisition": drop("completed_at_unix"),
            "no file hash": lambda value: value["inputs"].pop("market_scope_sha256"),
        }
        for name, mutate in cases.items():
            with self.subTest(name):
                a = self._prep(tamper=False)
                value = json.loads(Path(a.manifest_file).read_text())
                mutate(value)
                Path(a.manifest_file).write_text(json.dumps(value))
                with self.assertRaisesRegex(ValueError, "lacks the market scope"):
                    pr.prepare_publish_request(a, NOW)
        # A request saved before the manifest changed resumes untouched: resumption never re-prepares.
        a = self._prep(tamper=False)
        request = pr.prepare_publish_request(a, NOW)
        saved = Path(a.manifest_file).with_name("ranking_publish_request.json")
        pr.save_publish_request(str(saved), request)
        Path(a.manifest_file).write_text("{}")
        self.assertEqual(pr.load_publish_request(str(saved)), request)

    def test_known_recurrence_lists_are_accepted(self) -> None:
        for recurrence in ("15m", "5m", "15m,5m"):
            with self.subTest(recurrence=recurrence):
                a = self._prep(tamper=False)
                value = json.loads(Path(a.manifest_file).read_text())
                value["market_scope"]["recurrence"] = recurrence
                Path(a.manifest_file).write_text(json.dumps(value))
                request = pr.prepare_publish_request(a, NOW)
                self.assertIsNotNone(request["batch"]["config_hash"])

    def test_invalid_recurrence_lists_are_refused(self) -> None:
        for recurrence in ("", ",", "15m,", ",5m", "15m,hourly", "15m,15m", None, []):
            with self.subTest(recurrence=recurrence):
                a = self._prep(tamper=False)
                value = json.loads(Path(a.manifest_file).read_text())
                value["market_scope"]["recurrence"] = recurrence
                Path(a.manifest_file).write_text(json.dumps(value))
                with self.assertRaisesRegex(ValueError, "lacks the market scope"):
                    pr.prepare_publish_request(a, NOW)

    def test_mismatched_manifest_refuses_to_publish(self) -> None:
        with self.assertRaises(ValueError) as ctx:
            pr.prepare_publish_request(self._prep(tamper=True), 1_700_000_000)
        self.assertIn("refusing to publish", str(ctx.exception))
        print("PASS: manifest/ranking digest mismatch refuses publication")

    def test_1001_survivors_all_publish_and_read_back_in_two_pages(self):
        a = self._prep(tamper=False)
        ranked = Path(a.ranked_csv)
        # An unsuccessful high scorer must still sort behind every survivor.
        ranked.write_text("wallet,survives,tstat_net_ls,mean_net_ls,n_filled,fill_rate,hit_rate\n"
                          "0xfail,False,100,1,20,1,1\n" + "".join(
                              f"0x{index:040x},True,3.5,0.1,20,0.8,0.6\n" for index in range(1001)))
        manifest = Path(a.manifest_file)
        value = json.loads(manifest.read_text())
        value["outputs"]["latency_shift_ranked_sha256"] = hashlib.sha256(ranked.read_bytes()).hexdigest()
        manifest.write_text(json.dumps(value))
        request = pr.prepare_publish_request(a, NOW)
        self.assertEqual(len(request["entries"]), 1001)
        self.assertTrue(all(row["survives"] for row in request["entries"]))
        request = pr.build_publish_request(
            {**request["batch"], "classifier_version": 6},
            [{**row, "history_through_unix": NOW, "scope_drops": []} for row in request["entries"]], 0,
        )
        latest = [dict(batch_id=42, rank=row["rank"], survives=row["survives"]) for row in request["entries"]]
        with mock.patch.object(pr, "_req", side_effect=[(200, 42), (200, [{"batch_id": 42}]), (200, latest[:1000]), (200, latest[1000:]), (200, [{"config_hash": request["batch"]["config_hash"]}])]) as rpc:
            self.assertEqual(pr.publish_request_to_supabase(request, "https://example.test", "test"), 42)
        for call, offset in zip(rpc.call_args_list[2:4], (0, 1000)):
            self.assertIn("/ranking_entries?", call.args[1])
            self.assertIn("batch_id=eq.42", call.args[1])
            self.assertIn(f"limit=1000&offset={offset}", call.args[1])

    def test_snapshot_1001_rows_pins_one_batch_and_writes_complete_array(self):
        rows = [dict(batch_id=42, rank=index + 1, wallet_hex=f"0x{index:040x}", ls_tstat=3.5, survives=True)
                for index in range(1001)]
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp) / "before.json"
            with mock.patch.object(sys, "argv", ["push", "--snapshot-current", str(output)]), \
                    mock.patch.dict(os.environ, {"SUPABASE_URL": "https://example.test", "SUPABASE_SECRET_KEY": "test"}), \
                    mock.patch.object(pr, "_req", side_effect=[(200, [{"batch_id": 42}]), (200, rows[:1000]), (200, rows[1000:])]) as rpc:
                self.assertEqual(pr.main(), 0)
            self.assertEqual([row["rank"] for row in json.loads(output.read_text())], list(range(1, 1002)))
            self.assertIn("latest_ranking?select=batch_id&limit=1", rpc.call_args_list[0].args[1])
            self.assertTrue(all("batch_id=eq.42" in call.args[1] for call in rpc.call_args_list[1:]))

    def test_pager_rejects_foreign_batch_and_failed_page_without_replacing_snapshot(self):
        rows = [dict(batch_id=42, rank=index + 1) for index in range(1000)]
        for later in ((200, [{"batch_id": 43, "rank": 1001}]), ValueError("page failed")):
            with self.subTest(later=later), tempfile.TemporaryDirectory() as tmp:
                output = Path(tmp) / "before.json"
                output.write_text("retained snapshot")
                with mock.patch.object(sys, "argv", ["push", "--snapshot-current", str(output)]), \
                        mock.patch.dict(os.environ, {"SUPABASE_URL": "https://example.test", "SUPABASE_SECRET_KEY": "test"}), \
                        mock.patch.object(pr, "_req", side_effect=[(200, [{"batch_id": 42}]), (200, rows), later]), \
                        redirect_stderr(io.StringIO()):
                    self.assertEqual(pr.main(), 1)
                self.assertEqual(output.read_text(), "retained snapshot")


class CertificateDigestCompatibilityTest(unittest.TestCase):
    """The Python twin of digests.rs's certificate_digest_keeps_its_pinned_bytes."""

    PINNED = "6b1e572a222ca687fc9cdf10454f2dc0554776fabf858dfda9ccd44f169755e9"

    def test_certificate_bytes_are_pinned(self):
        con = sqlite3.connect(":memory:")
        con.execute("CREATE TABLE activity_wallet_history_v3 (wallet_hex TEXT PRIMARY KEY, generation INTEGER NOT NULL, "
                    "newest_source_unix INTEGER NULL, newest_trade_unix INTEGER NULL, aggregate_count INTEGER NOT NULL, "
                    "source_row_count INTEGER NOT NULL, ordered_digest TEXT NOT NULL, scope_drops_json TEXT NOT NULL)")
        con.execute("INSERT INTO activity_wallet_history_v3 VALUES "
                    "('0x1111111111111111111111111111111111111111', 1, 1800000000, NULL, 3, 4, ?, '[]')", ("a" * 64,))
        self.assertEqual(rank_cycle_manifest.certificate_digest(rank_cycle_manifest.certificate_rows(con)), self.PINNED)

    def test_carried_drops_follow_the_certificates_as_rust_commits_them(self):
        """Twin of digests.rs's certificate_digest_commits_carried_drops."""
        con = sqlite3.connect(":memory:")
        con.execute("CREATE TABLE activity_wallet_history_v3 (wallet_hex TEXT PRIMARY KEY, generation INTEGER NOT NULL, "
                    "newest_source_unix INTEGER NULL, newest_trade_unix INTEGER NULL, aggregate_count INTEGER NOT NULL, "
                    "source_row_count INTEGER NOT NULL, ordered_digest TEXT NOT NULL, scope_drops_json TEXT NOT NULL)")
        con.execute("INSERT INTO activity_wallet_history_v3 VALUES "
                    "('0x1111111111111111111111111111111111111111', 1, 1800000000, NULL, 3, 4, ?, '[]')", ("a" * 64,))
        con.execute("CREATE TABLE activity_seed_drops_v3 (wallet_hex TEXT PRIMARY KEY, scope_drops_json TEXT NOT NULL)")

        def digest():
            return rank_cycle_manifest.certificate_digest(itertools.chain(
                rank_cycle_manifest.certificate_rows(con), rank_cycle_manifest.carried_drop_rows(con)))

        self.assertEqual(digest(), self.PINNED)
        con.execute("INSERT INTO activity_seed_drops_v3 VALUES ('0x2222222222222222222222222222222222222222', ?)",
                    ('[{"cause":"conversion","dropped_at_unix":7,"scope_id":"0xe","scope_kind":"market"}]',))
        self.assertEqual(digest(), "70db2b47614ff22f4bb229b227401a4ab438bfad821b4842b93d9e034c4f92ac")


class FormatThreePublicationTest(unittest.TestCase):
    def setUp(self):
        from test_ranker_duck_parity import build_format_three_cache, W
        self.tmp = tempfile.TemporaryDirectory()
        self.addCleanup(self.tmp.cleanup)
        self.root = Path(self.tmp.name)
        self.db = self.root / "candidate.db"
        _, self.entry, _ = build_format_three_cache(str(self.db))
        self.a, self.b, self.excluded = W("a"), W("b"), W("f")
        self.now = self.entry + 200
        self.ranked = self.root / "latency_shift_ranked.csv"
        self.ranked.write_text(f"wallet,survives,tstat_net_ls\n{self.a},True,3\n{self.excluded},True,4\n")
        self.manifest = self.root / "oracle_manifest.json"
        self.value = {**SCOPED, "price_band": {"minimum_inclusive": 0.15, "maximum_exclusive": 0.85},
                      "scheduled_horizon": {"minimum_secs": 10.0, "maximum_secs_exclusive": 172800.0},
                      "latency_shift_secs": 2.0,
                      "outputs": {"latency_shift_ranked_sha256": hashlib.sha256(self.ranked.read_bytes()).hexdigest()}}
        self.manifest.write_text(json.dumps(self.value))
        self.args = pr.build_parser().parse_args(["--ranked-csv", str(self.ranked), "--db", str(self.db),
                                                 "--manifest-file", str(self.manifest), "--keep-batches", "0"])

    def rebind_certificates(self, connection):
        rows = list(rank_cycle_manifest.certificate_rows(connection))
        inputs = json.loads(connection.execute("SELECT ranker_projection_inputs_json FROM cache_v2_migration_state").fetchone()[0])
        inputs["certificate_digest"] = hashlib.sha256(json.dumps(rows, sort_keys=True, separators=(",", ":"),
                                                                ensure_ascii=False).encode()).hexdigest()
        connection.execute("UPDATE cache_v2_migration_state SET ranker_projection_inputs_json=?", (json.dumps(inputs),))

    def test_zero_fetch_wallet_freshness_stamps_scopes_and_manifest_limits_reach_v2(self):
        with sqlite3.connect(self.db) as con:
            con.execute("UPDATE activity_wallet_coverage_staging_v2 SET aggregate_count=0 WHERE wallet_hex=?", (self.a,))
            # Neither mirror nor the venue's mislabeled outcome can change certificate recency.
            con.execute("UPDATE activity_groups_v2 SET activity_type='CONVERSION', coverage_generation=99, outcome_id=0")
        request = pr.prepare_publish_request(self.args, self.now)
        self.assertEqual(request["batch"]["classifier_version"], 6)
        self.assertEqual([entry["wallet_hex"] for entry in request["entries"]], [self.a])
        entry = request["entries"][0]
        self.assertEqual(entry["last_trade_unix"], self.entry)
        self.assertEqual(entry["history_through_unix"], self.entry + 10)
        self.assertEqual([drop["scope_kind"] for drop in entry["scope_drops"]], ["event", "market"])
        limits = request["batch"]
        self.assertEqual((limits["band_lo"], limits["band_hi"], limits["ttr_floor_secs"],
                          limits["ttr_max_secs"], limits["latency_shift_secs"]), (0.15, 0.85, 10, 172800, 2))
        self.assertTrue(all(type(limits[key]) is int for key in ("ttr_floor_secs", "ttr_max_secs", "latency_shift_secs")))
        latest = [{"batch_id": 42, "rank": 1, "survives": True}]
        with mock.patch.object(pr, "_req", side_effect=[(200, 42), (200, [{"batch_id": 42}]), (200, latest),
                                                       (200, [{"config_hash": limits["config_hash"]}])]) as rpc:
            self.assertEqual(pr.publish_request_to_supabase(request, "https://example.test", "test"), 42)
        body = rpc.call_args_list[0].kwargs["body"]
        self.assertEqual(body["p_batch"]["latency_shift_secs"], 2)
        self.assertEqual(body["p_scope_drops"], [{"wallet_hex": self.a, **drop} for drop in entry["scope_drops"]])
        self.assertTrue(rpc.call_args_list[0].args[1].endswith("/publish_ranking_batch_v2"))
        entry["scope_drops"][0]["scope_id"] = "0xc"
        with self.assertRaisesRegex(ValueError, "content hash mismatch"):
            pr.validate_publish_request(request)

    def test_request_carries_sorted_distinct_non_null_groups_from_all_evidence(self):
        with sqlite3.connect(self.db) as con:
            con.execute("UPDATE clob_payout_evidence_v2 SET neg_risk_market_id=NULL")
            con.executemany(
                "INSERT INTO clob_payout_evidence_v2 (market_id, neg_risk_market_id) VALUES (?, ?)",
                [("group-c-first", "0xc"), ("group-a", "0xa"), ("group-c-again", "0xc")],
            )
        request = pr.prepare_publish_request(self.args, self.now)
        self.assertEqual(request["batch"]["neg_risk_group_ids"], ["0xa", "0xc"])
        request["batch"]["neg_risk_group_ids"].append("0xd")
        with self.assertRaisesRegex(ValueError, "content hash mismatch"):
            pr.validate_publish_request(request)

    def test_classifier_seven_certificate_unrepresentable_drop_reaches_rpc_request(self):
        drop = {"cause": "unrepresentable", "dropped_at_unix": self.entry,
                "scope_id": "0xb", "scope_kind": "market"}
        with sqlite3.connect(self.db) as con:
            identity = json.loads(con.execute("SELECT fresh_collection_json FROM cache_v2_migration_state").fetchone()[0])
            identity["version"] = 5
            content = {key: value for key, value in identity.items() if key != "digest"}
            identity["digest"] = hashlib.sha256(json.dumps(content, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
            con.execute("UPDATE cache_v2_migration_state SET fresh_collection_json=?, ranker_classifier_version=7",
                        (json.dumps(identity),))
            con.execute("UPDATE activity_wallet_history_v3 SET scope_drops_json=? WHERE wallet_hex=?",
                        (json.dumps([drop], sort_keys=True, separators=(",", ":")), self.a))
            self.rebind_certificates(con)
        request = pr.prepare_publish_request(self.args, self.now)
        self.assertEqual(request["batch"]["classifier_version"], 7)
        self.assertEqual(request["entries"][0]["scope_drops"], [drop])
        saved = self.root / "ranking_publish_request.json"
        pr.save_publish_request(str(saved), request)
        request = pr.load_publish_request(str(saved))
        latest = [{"batch_id": 42, "rank": 1, "survives": True}]
        with mock.patch.object(pr, "_req", side_effect=[(200, 42), (200, [{"batch_id": 42}]), (200, latest),
                                                       (200, [{"config_hash": request["batch"]["config_hash"]}])]) as rpc:
            self.assertEqual(pr.publish_request_to_supabase(request, "https://example.test", "test"), 42)
        body = rpc.call_args_list[0].kwargs["body"]
        self.assertTrue(rpc.call_args_list[0].args[1].endswith("/publish_ranking_batch_v2"))
        self.assertEqual(body["p_batch"]["classifier_version"], 7)
        self.assertEqual(body["p_scope_drops"], [{"wallet_hex": self.a, **drop}])

    def test_group_read_shares_the_history_snapshot(self):
        with sqlite3.connect(self.db) as con:
            con.execute("PRAGMA journal_mode=WAL")
        real = pr.partial_backfill_wallets

        def change_groups_after_snapshot(connection):
            captured = real(connection)
            with sqlite3.connect(self.db) as writer:
                writer.execute("UPDATE clob_payout_evidence_v2 SET neg_risk_market_id='0xd'")
            return captured

        with mock.patch.object(pr, "partial_backfill_wallets", change_groups_after_snapshot):
            request = pr.prepare_publish_request(self.args, self.now)
        self.assertEqual(request["batch"]["neg_risk_group_ids"], ["0xa"])
        fresh = pr.prepare_publish_request(self.args, self.now)
        self.assertEqual(fresh["batch"]["neg_risk_group_ids"], ["0xd"])

    def test_resume_publishes_saved_groups_after_cache_changes(self):
        request = pr.prepare_publish_request(self.args, self.now)
        saved = self.root / "ranking_publish_request.json"
        pr.save_publish_request(str(saved), request)
        with sqlite3.connect(self.db) as con:
            con.execute("UPDATE clob_payout_evidence_v2 SET neg_risk_market_id='0xd'")
        fresh = pr.prepare_publish_request(self.args, self.now)
        self.assertEqual(fresh["batch"]["neg_risk_group_ids"], ["0xd"])
        self.assertNotEqual(fresh["publish_key"], request["publish_key"])
        latest = [{"batch_id": 42, "rank": 1, "survives": True}]
        with (
            mock.patch.object(sys, "argv", ["push", "--resume-request", str(saved)]),
            mock.patch.dict(os.environ, {"SUPABASE_URL": "https://example.test", "SUPABASE_SECRET_KEY": "test"}),
            mock.patch.object(pr, "prepare_publish_request", side_effect=AssertionError("resume rebuilt request")),
            mock.patch.object(pr, "_req", side_effect=[
                (200, 42), (200, [{"batch_id": 42}]), (200, latest),
                (200, [{"config_hash": request["batch"]["config_hash"]}]),
            ]) as rpc,
        ):
            self.assertEqual(pr.main(), 0)
        body = rpc.call_args_list[0].kwargs["body"]
        self.assertEqual(body["p_batch"]["neg_risk_group_ids"], ["0xa"])
        self.assertEqual(body["p_publish_key"], request["publish_key"])

    def test_empty_evidence_group_set_is_published_explicitly(self):
        with sqlite3.connect(self.db) as con:
            con.execute("UPDATE clob_payout_evidence_v2 SET neg_risk_market_id=NULL")
        request = pr.prepare_publish_request(self.args, self.now)
        self.assertEqual(request["batch"]["neg_risk_group_ids"], [])

    def test_limits_refuse_fractional_nonfinite_and_postgres_overflow(self):
        for location, key in (("scheduled_horizon", "minimum_secs"),
                              ("scheduled_horizon", "maximum_secs_exclusive"), (None, "latency_shift_secs")):
            for value in (2.5, float("inf"), float("nan"), 2**31, -(2**31) - 1, True, "2"):
                with self.subTest(key=key, value=value):
                    manifest = json.loads(json.dumps(self.value))
                    target = manifest if location is None else manifest[location]
                    target[key] = value
                    self.manifest.write_text(json.dumps(manifest))
                    with self.assertRaisesRegex(ValueError, "finite integral PostgreSQL integer"):
                        pr.prepare_publish_request(self.args, self.now)

    def test_older_certificate_supplies_no_freshness_eligibility_stamps_or_drops(self):
        rows = [{"wallet": self.a}, {"wallet": self.excluded}]
        metadata = {}
        kept, count, last = pr.filter_active_rows(rows, str(self.db), 72, 24, self.now, publication_history=metadata)
        self.assertEqual((kept, count, last), ([rows[0]], 1, {self.a: self.entry}))
        self.assertEqual(set(metadata["wallets"]), {self.a})
        with sqlite3.connect(self.db) as con:
            self.assertEqual(rank_cycle_manifest.newest_trade_unix(con), self.entry)
            con.execute("UPDATE activity_wallet_history_v3 SET newest_trade_unix=? WHERE generation=7", (self.now - 25 * HOUR,))
            con.execute("UPDATE activity_wallet_history_v3 SET newest_trade_unix=? WHERE generation=6", (self.now,))
            self.rebind_certificates(con)
        with self.assertRaisesRegex(pr.CacheStaleError, "newest trade is 25.0h old"):
            pr.filter_active_rows(rows, str(self.db), 72, 24, self.now)

    def test_certificate_damage_fails_closed_before_freshness_or_request(self):
        for column, value in (("newest_trade_unix", self.now), ("generation", 7), ("scope_drops_json", "[]")):
            with self.subTest(column=column):
                with sqlite3.connect(self.db) as con:
                    old = con.execute(f"SELECT {column} FROM activity_wallet_history_v3 WHERE wallet_hex=?", (self.excluded,)).fetchone()[0]
                    con.execute(f"UPDATE activity_wallet_history_v3 SET {column}=? WHERE wallet_hex=?", (value, self.excluded))
                with self.assertRaisesRegex(ValueError, "activity_wallet_history_v3 certificate digest mismatch"):
                    pr.prepare_publish_request(self.args, self.now)
                with sqlite3.connect(self.db) as con:
                    con.execute(f"UPDATE activity_wallet_history_v3 SET {column}=? WHERE wallet_hex=?", (old, self.excluded))


if __name__ == "__main__":
    unittest.main(verbosity=2)
