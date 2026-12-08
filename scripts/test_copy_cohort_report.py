#!/usr/bin/env python3
"""Offline acceptance for the V2 paper-copy rollout report."""

from http.client import HTTPResponse
from io import BytesIO
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from urllib.parse import parse_qs, urlsplit

sys.dont_write_bytecode = True
import copy_cohort_report as report


ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts/copy_cohort_report.py"
SCHEMA = (ROOT / "crates/paper-state/src/schema.rs").read_text().split(
    'const SCHEMA: &str = "', 1)[1].split('\n";', 1)[0]
READY = 1_700_000_000
DEADLINE = READY + report.COHORT_SECONDS
RETRY = READY + report.CLOCK_RETRY_SECONDS
INVOCATION = "a" * 32
WALLET = "0x" + "a" * 40
OTHER = "0x" + "b" * 40


def fills():
    return [
        {"source_trade_id": f"g2:{index}", "condition_id": "open" if index % 2 else "closed",
         "entry_unix": READY + index, "prepared_seq": index,
         "inserted_at_us": (READY + index + 1) * 1_000_000 + 125_000}
        for index in range(1, 31)
    ]


def candidates(rows, at_us):
    return {"rows": rows, "read_at_unix_us": at_us, "readiness_second": READY}


def classify(read):
    calls = []
    opened = [
        {"conditionId": "open", "version": "v2"},
        {"conditionId": "v1", "version": "v1"},
        {"conditionId": "unknown-suffix", "version": "v2"},
    ]
    closed = [{"conditionId": "closed", "version": "v2"},
              {"conditionId": "open", "version": "v1"}]

    def fetch(endpoint, params):
        assert endpoint == report.GAMMA
        calls.append(params)
        return closed if params.get("closed") == "true" else opened

    gamma = json.loads(json.dumps(report.lookup_gamma(read, fetch)))
    return report.select_cohort(read, gamma, INVOCATION), calls


def put_group(db, key, at, *, wallet=WALLET, disposition="decision_pending",
              side="Buy", transaction=None):
    db.execute("INSERT INTO activity_groups VALUES (?, ?, ?, ?, 'revision', 'TRADE', ?, ?)",
               (key, transaction or key, wallet, at, disposition,
                json.dumps({"version": 3, "effect": {"kind": "trade", "side": side}})))


def put_drop(db, key, at, recorded, *, cause="late_group_after_bucket_commit"):
    db.execute("""
        INSERT INTO wallet_scope_drops VALUES (?, 'market', ?, ?, ?, ?, '{}', ?)
    """, (WALLET, "scope-" + key, cause, key, at, recorded))


def put_decision(db, row, clock, *, terminal="fill"):
    clocks = [{"purpose": "terminal_transition", "unix_millis": clock}] if clock is not None else []
    state = "open" if terminal is None else "terminal"
    db.execute("""
        INSERT OR REPLACE INTO decision_pending VALUES (?, 'revision', ?, ?, '{}', ?, ?, ?, ?)
    """, (row["source_trade_id"], WALLET, row["entry_unix"], json.dumps({"clocks": clocks}),
          state, terminal, (clock or 0) // 1000))


def page(rows, cursor=None):
    return {"data": rows, "pagination": {"limit": 1000, "offset": 0,
                                          "has_more": cursor is not None, "next_cursor": cursor}}


def public_row(transaction, second):
    return {"proxy_wallet": WALLET, "transaction_hash": transaction, "type": "TRADE",
            "timestamp": second, "price": "excluded"}


def http_response(document, *, truncated=False):
    body = json.dumps(document).encode()
    wire = f"HTTP/1.1 200 OK\r\nContent-Length: {len(body)}\r\n\r\n".encode()
    stream = BytesIO(wire + (body[:-1] if truncated else body))

    class Socket:
        def makefile(self, mode):
            return stream

    response = HTTPResponse(Socket())
    response.begin()
    return response


class CopyCohortReportTest(unittest.TestCase):
    def setUp(self):
        directory = self.enterContext(tempfile.TemporaryDirectory())
        self.database = Path(directory) / "paper_state.db"
        self.db = sqlite3.connect(self.database)
        self.addCleanup(self.db.close)
        self.db.executescript(SCHEMA)

    def test_copy_cohort_report_boundaries(self):
        rows = fills()
        last_insert = rows[-1]["inserted_at_us"]
        full_read_at = last_insert + 90_000_000
        late_read_at = (DEADLINE + 90) * 1_000_000
        sql = report.candidate_sql(READY)
        self.assertEqual(sql.count(";"), 1)
        self.assertIn(f"WHERE entry_unix >= {READY}", sql)
        self.assertIn(f"AND inserted_at < to_timestamp({DEADLINE})", sql)

        with self.subTest("candidate bounds, exact version evidence and prepared order"):
            exact = dict(rows[-1], inserted_at_us=DEADLINE * 1_000_000)
            after = dict(exact, inserted_at_us=exact["inserted_at_us"] + 1)
            short, _ = classify(candidates(rows[:-1] + [exact, after], late_read_at))
            self.assertTrue(short["short"])
            self.assertEqual(short["fills"], rows[:-1])
            self.assertEqual(short["window"], [READY, DEADLINE])
            lost_time, _ = classify(candidates(rows[:-1], late_read_at - 1))
            self.assertEqual(lost_time["selection"], "open")

            too_early, _ = classify(candidates(rows[::-1], full_read_at - 1))
            self.assertEqual(too_early["selection"], "open")
            cohort, calls = classify(candidates(rows[::-1], full_read_at))
            self.assertEqual(cohort["fills"], rows)
            self.assertEqual(cohort["window"], [READY, last_insert // 1_000_000 + 1])
            self.assertEqual(cohort["clock_retry_deadline"], RETRY)
            self.assertEqual(calls, [
                {"condition_ids": ["closed", "open"], "limit": 500},
                {"condition_ids": ["closed"], "closed": "true", "limit": 500},
            ])
            unknown = dict(rows[0], condition_id="unknown")
            pending, _ = classify(candidates([unknown] + rows[1:], late_read_at))
            self.assertEqual(pending["selection"], "pending_version")
            self.assertEqual(pending["unresolved_conditions"], ["unknown"])
            after_cohort = dict(unknown, prepared_seq=31, source_trade_id="later")
            unaffected, _ = classify(candidates(rows + [after_cohort], full_read_at))
            self.assertEqual(unaffected, cohort)
            old_protocol = dict(after_cohort, prepared_seq=0, condition_id="v1")
            self.assertEqual(classify(candidates(rows + [old_protocol], full_read_at))[0], cohort)

        with self.subTest("a pre-deadline fill appears during the observation wait"):
            prior, _ = classify(candidates(rows[:-1], late_read_at - 1))
            self.assertEqual(prior["selection"], "open")
            late_visible = dict(rows[-1], inserted_at_us=DEADLINE * 1_000_000 - 1)
            complete, _ = classify(candidates(rows[:-1] + [late_visible], late_read_at))
            self.assertEqual(complete["fills"], rows[:-1] + [late_visible])
            self.assertFalse(complete["short"])
            self.assertEqual(complete["window"], [READY, DEADLINE])

        lo, hi = cohort["window"]
        cutoff = hi + 90
        # Include an unanchored, non-cohort wallet in the denominator.
        for index in range(78):
            put_group(self.db, f"candidate-{index}", lo, wallet=OTHER)
        put_group(self.db, "closing", hi - 1)
        put_group(self.db, "excluded-at-end", hi)
        put_group(self.db, "excluded-before-start", lo - 1)
        for index, cause in enumerate(sorted(report.LATE_CAUSES)):
            key = f"trigger-{index}"
            put_group(self.db, key, lo - 1, disposition="scope_dropped")
            put_drop(self.db, key, hi - 1, cutoff, cause=cause)
        for key, at, recorded, side in (
            ("future", lo, cutoff + 1, "Buy"),
            ("outside", hi, cutoff, "Buy"),
            ("sell", lo, cutoff, "Sell"),
        ):
            put_group(self.db, key, lo, side=side, disposition="scope_dropped")
            put_drop(self.db, key, at, recorded)
        self.db.executemany("INSERT INTO no_copy_dispositions VALUES (?, 'rest_poll', ?, ?, ?)", [
            ("last", 149, "stale_fallback_past_copy_budget", hi - 1),
            ("first", 137, "stale_fallback_past_copy_budget", lo),
            ("after", 150, "stale_fallback_past_copy_budget", hi),
            ("other", 5, "another_reason", lo),
        ])
        for row in rows:
            self.assertLess((row["inserted_at_us"] / 1_000_000 - row["entry_unix"]), 8)
            put_decision(self.db, row, row["entry_unix"] * 1000 + 13_000)
        self.db.commit()
        ids = report.frozen_ids(cohort)

        def snapshot():
            return report.capture(self.database, ids, [lo, hi], now=lambda: cutoff * 1000)

        def evaluate(read, supplements=(), now=cutoff):
            return report.gate_report(cohort, read, supplements, now * 1000)

        with self.subTest("closing second and strict late-drop ratio, terminal latency"):
            captured = snapshot()
            result = evaluate(captured)
            self.assertEqual(result["late_drops"]["candidate_count"], 79)
            self.assertEqual(len(result["late_drops"]["qualifying_drop_ids"]), 4)
            self.assertEqual({drop["source_trade_id"] for drop in captured["drops"]},
                             {"trigger-0", "trigger-1", "trigger-2", "trigger-3", "sell"})
            self.assertIn("closing", {group["source_trade_id"] for group in captured["groups"]})
            self.assertTrue(result["late_drops"]["return_to_30s"])
            self.assertEqual(result["latency"]["status"], "fail")
            self.assertEqual(result["latency"]["median_seconds"], 13.0)
            self.assertEqual(result["latency"]["p90_seconds"], 13.0)
            self.assertEqual([(r["source_trade_id"], r["age_secs"])
                              for r in result["stale_fallback_refusals"]],
                             [("first", 137), ("last", 149)])
            put_group(self.db, "ratio-equal", lo, wallet=OTHER)
            self.db.commit()
            self.assertFalse(evaluate(snapshot())["late_drops"]["return_to_30s"])

        with self.subTest("three qualifying drops exceed the ratio but miss the minimum"):
            pending_groups = [group for group in captured["groups"]
                              if group["disposition"] == "decision_pending"]
            smaller = dict(captured, groups=pending_groups[:50], drops=[
                drop for drop in captured["drops"] if drop["source_trade_id"] != "trigger-3"
            ])
            late_drops = evaluate(smaller)["late_drops"]
            self.assertEqual(late_drops["candidate_count"], 50)
            self.assertEqual(len(late_drops["qualifying_drop_ids"]), 3)
            self.assertFalse(late_drops["return_to_30s"])

        with self.subTest("inclusive terminal p90 passes at exactly twelve seconds"):
            for row, delay in zip(rows, [8] * 26 + [11] + [21] * 3, strict=True):
                put_decision(self.db, row, (row["entry_unix"] + delay) * 1000)
            self.db.commit()
            latency = evaluate(snapshot())["latency"]
            self.assertEqual(latency["status"], "pass")
            self.assertEqual(latency["p90_seconds"], 12.0)

        for row in rows[:-1]:
            put_decision(self.db, row, row["entry_unix"] * 1000 + 7000)
        last = rows[-1]
        put_decision(self.db, last, None, terminal=None)
        self.db.commit()
        saved = snapshot()
        unresolved = ids[-1:]

        def supplemental(second):
            return report.capture(self.database, unresolved, now=lambda: second * 1000)

        with self.subTest("pending clock recovers using only unresolved frozen IDs"):
            pending = evaluate(saved)
            self.assertEqual(pending["latency"]["status"], "pending")
            self.assertEqual(pending["latency"]["unresolved_source_trade_ids"], unresolved)
            put_decision(self.db, last, last["entry_unix"] * 1000 + 9000)
            put_drop(self.db, "new-after-snapshot", lo, cutoff)
            put_group(self.db, "new-after-snapshot", lo, disposition="scope_dropped")
            self.db.commit()
            supplement = supplemental(cutoff + 1)
            self.assertEqual(set(supplement), {"read_at_unix_ms", "clocks"})
            self.assertEqual(list(supplement["clocks"]), unresolved)
            resolved = evaluate(saved, [supplement], now=cutoff + 1)
            self.assertEqual(resolved["cohort_size"], len(rows))
            self.assertEqual(cohort["fills"], rows)
            self.assertEqual(resolved["late_drops"], pending["late_drops"])
            self.assertEqual(resolved["latency"]["status"], "pass")
            self.assertEqual(resolved["latency"]["median_seconds"], 7.0)
            self.assertEqual(resolved["latency"]["p90_seconds"], 7.0)

        with self.subTest("final clock retry exactly once at or after the deadline"):
            put_decision(self.db, last, None, terminal=None)
            self.db.commit()
            before = evaluate(saved, now=RETRY - 1)
            self.assertEqual(before["latency"]["clock_retry"], "after_recovery")
            self.assertFalse(before["return_to_30s"])
            for at in (RETRY, RETRY + 1):
                check = evaluate(saved, now=at)
                self.assertEqual(check["latency"]["clock_retry"], "final")
                final = supplemental(at)
                self.assertEqual(list(final["clocks"]), unresolved)
                unproven = evaluate(saved, [final], now=at)
                self.assertEqual(unproven["latency"]["status"], "unproven")
                self.assertTrue(unproven["latency"]["final_clock_read_saved"])
                self.assertTrue(unproven["return_to_30s"])
                self.assertEqual(evaluate(saved, [final], now=at + 1), unproven)
                with self.assertRaisesRegex(ValueError, "completed clock verification"):
                    evaluate(saved, [final, final], now=at)

        with self.subTest("millisecond deadline overrides otherwise passing quantiles"):
            for clock in (RETRY * 1000, RETRY * 1000 + 1):
                put_decision(self.db, last, clock)
                self.db.commit()
                resolved = evaluate(saved, [supplemental(RETRY + 1)], now=RETRY + 1)
                self.assertEqual(resolved["latency"]["median_seconds"], 7.0)
                self.assertEqual(resolved["latency"]["p90_seconds"], 7.0)
                on_time = clock == RETRY * 1000
                self.assertEqual(resolved["latency"]["status"], "pass" if on_time else "unproven")
                self.assertEqual(resolved["return_to_30s"], not on_time)

        with self.subTest("presence clips both sides and follows a verified terminal page"):
            for seq, second in enumerate((lo - 12, lo + 4, hi + 15, hi + 9000)):
                self.db.execute("INSERT INTO position_anchors VALUES (?, ?, ?, 0, '[]', '', '{}')",
                                (WALLET, seq, second))
            put_group(self.db, "wrong-bracket", lo + 4, transaction="tx-missing")
            put_group(self.db, "same-bracket", lo + 3, transaction="tx-matching")
            put_group(self.db, "outside-window", hi, transaction="tx-third")
            self.db.commit()
            presence_rows = snapshot()
            requests = []
            responses = iter([
                page([public_row("tx-matching", lo + 3)], "first/cursor"),
                page([public_row("tx-missing", lo)]),
                page([public_row("tx-third", hi - 1)]),
            ])

            def public_fetch(endpoint, params):
                self.assertEqual(endpoint, report.ACTIVITY)
                requests.append(params)
                return next(responses)

            evidence = report.presence_report(presence_rows, public_fetch)
            self.assertEqual(evidence["covered_wallets"][WALLET]["public_rows"], 3)
            self.assertEqual([walk["bounds"] for walk in evidence["walks"]],
                             [[lo, lo + 4], [lo + 4, hi]])
            self.assertEqual(evidence["walks"][0]["unmatched_public_transactions"], ["tx-missing"])
            self.assertEqual(evidence["walks"][1]["unmatched_public_transactions"], ["tx-third"])
            self.assertEqual([(r["start"], r["end"]) for r in requests],
                             [(lo, lo + 3), (lo, lo + 3), (lo + 4, hi - 1)])
            fixed = dict(requests[0])
            del fixed["limit"]
            self.assertEqual(requests[1], dict(fixed, cursor="first/cursor"))
            self.assertEqual(fixed["sort_direction"], "DESC")
            self.assertEqual(fixed["type"], "TRADE,SPLIT,MERGE,REDEEM,CONVERSION")
            self.assertNotIn("price", json.dumps(evidence))

    def test_gamma_evidence_keeps_request_and_exact_classification_fields(self):
        rows = [
            {"conditionId": "missing"},
            {"conditionId": "object", "version": {"value": "v2"}},
            {"conditionId": "array", "version": ["v2"]},
            {"conditionId": "null", "version": None},
            {"conditionId": "wrong-case", "version": "V2"},
            {"conditionId": ["closed"], "version": "v2"},
            {"version": "v1"},
            {"conditionId": "exact", "version": "v2"},
            {"conditionId": "exact", "version": False},
        ]
        closed = [{"conditionId": "closed", "version": "v1"}]
        conditions = sorted(["missing", "object", "array", "null", "wrong-case", "closed", "exact"])
        read = candidates([dict(row, condition_id=condition) for row, condition in
                           zip(fills()[:len(conditions)], conditions, strict=True)],
                          (DEADLINE + 90) * 1_000_000)
        responses = iter([rows, closed])

        def fetch(endpoint, params):
            return [dict(row, outcomePrices="excluded", outcomes="excluded")
                    for row in next(responses)]

        gamma = json.loads(json.dumps(report.lookup_gamma(read, fetch)))
        self.assertEqual(gamma["open"], [{"condition_ids": conditions, "limit": 500, "rows": rows}])
        self.assertEqual(gamma["closed"], [{"condition_ids": ["closed"], "closed": "true",
                                           "limit": 500, "rows": closed}])
        result = report.select_cohort(read, gamma, INVOCATION)
        self.assertEqual(result["selection"], "pending_version")
        self.assertEqual(result["unresolved_conditions"], [c for c in conditions if c != "closed"])

    @patch.object(report.time, "sleep")
    @patch.object(report, "urlopen")
    def test_truncated_http_bodies_preserve_gamma_and_presence_reports(self, urlopen, _sleep):
        rows = fills()
        read = candidates(rows, (DEADLINE + 90) * 1_000_000)
        opened = [{"conditionId": "open", "version": "v2"}]
        closed = [{"conditionId": "closed", "version": "v2"}]
        for truncated_open in (True, False):
            with self.subTest(truncated_open=truncated_open):
                urlopen.reset_mock()
                responses = [http_response(opened, truncated=truncated_open)]
                if not truncated_open:
                    responses.append(http_response(closed, truncated=True))
                urlopen.side_effect = responses
                gamma = report.lookup_gamma(read, report.public_json)
                failed = gamma["open" if truncated_open else "closed"][0]
                self.assertIsNone(failed["rows"])
                self.assertEqual(urlopen.call_count, 1 if truncated_open else 2)
                first_request = urlopen.call_args_list[0].args[0]
                self.assertEqual(parse_qs(urlsplit(first_request.full_url).query),
                                 {"condition_ids": ["closed", "open"], "limit": ["500"]})
                result = report.select_cohort(read, gamma, INVOCATION)
                self.assertEqual(result["selection"], "pending_version")
                self.assertEqual(result["unresolved_conditions"], failed["condition_ids"])

        lo, mid, hi = READY, READY + 10, READY + 20
        snapshot = {"window": [lo, hi], "read_at_unix_ms": hi * 1000, "groups": [], "anchors": [
            {"wallet_hex": WALLET, "anchor_seq": seq, "anchored_at_unix": second}
            for seq, second in enumerate((lo, mid, hi))
        ]}
        urlopen.reset_mock()
        urlopen.side_effect = [http_response(page([public_row("complete", lo)])),
                               http_response(page([public_row("first", mid)], "continue")),
                               http_response(page([public_row("truncated", mid)]), truncated=True)]
        evidence = report.presence_report(snapshot, report.public_json)
        complete, interrupted = evidence["walks"]
        self.assertEqual(evidence["covered_wallets"][WALLET], {"public_rows": 1, "recorded_rows": 0})
        self.assertEqual(complete["unmatched_public_transactions"], ["complete"])
        self.assertEqual(interrupted["incomplete"], "request_failed")
        self.assertEqual([row["transaction_hash"] for p in interrupted["pages"] for row in p["rows"]],
                         ["first"])
        request = urlopen.call_args.args[0]
        self.assertEqual(parse_qs(urlsplit(request.full_url).query)["cursor"], ["continue"])

    def test_streamed_snapshot_pins_one_indexed_read_view(self):
        lo, hi = READY, READY + 1
        put_group(self.db, "first", lo)
        self.db.commit()
        tick = iter([False, True])

        def now():
            if next(tick):
                put_group(self.db, "after-read-view", lo)
                self.db.commit()
            return (hi + 90) * 1000

        first = report.capture(self.database, [], [lo, hi], now=now)
        self.assertEqual([group["source_trade_id"] for group in first["groups"]], ["first"])
        plan = self.db.execute("EXPLAIN QUERY PLAN " + report.GROUPS_SQL, (lo, hi)).fetchall()
        self.assertTrue(any("wallet_hex=? AND source_epoch>? AND source_epoch<?" in row[3]
                            and "idx_activity_groups_wallet_epoch_trade" in row[3] for row in plan))

        process = subprocess.run(
            [sys.executable, "-", "snapshot", str(self.database), str(lo), str(hi)],
            input=SCRIPT.read_bytes(), capture_output=True, check=True,
        )
        self.assertEqual(process.stderr, b"")
        self.assertEqual({row["source_trade_id"] for row in json.loads(process.stdout)["groups"]},
                         {"first", "after-read-view"})

    def test_incomplete_walk_and_malformed_clocks(self):
        contradictory = page([])
        del contradictory["pagination"]["next_cursor"]
        for response, reason in [(contradictory, "invalid_page"), (page([], "repeat"), "repeated_cursor")]:
            _, actual = report.activity_walk(WALLET, READY, READY + 1,
                                             lambda *_: response)
            self.assertEqual(actual, reason)
        for clock in (True, "1700000008000", 1.5):
            self.assertIsNone(report.terminal_clock(json.dumps({"clocks": [
                {"purpose": "terminal_transition", "unix_millis": clock}
            ]})))

        row = fills()[0]
        for clock, disposition in ((row["entry_unix"] * 1000 - 1, "fill"),
                                   (row["entry_unix"] * 1000 + 1000, "no_fill")):
            put_decision(self.db, row, clock, terminal=disposition)
            self.db.commit()
            captured = report.capture(self.database, [row["source_trade_id"]],
                                      now=lambda: (READY + 100) * 1000)
            cohort = {"fills": [row], "clock_retry_deadline": RETRY}
            self.assertEqual(report.latency_gate(cohort, captured, [], (READY + 100) * 1000)["status"],
                             "pending")


if __name__ == "__main__":
    unittest.main(verbosity=2)
