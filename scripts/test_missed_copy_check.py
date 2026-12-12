"""Offline fixtures for the daily missed-copy checker; no network or live reads."""
from datetime import date, datetime, timezone
from contextlib import redirect_stderr, redirect_stdout
from functools import partial
import io
import json
import shlex
import subprocess
import sys
import tempfile
import urllib.error
import urllib.parse
from pathlib import Path
import unittest
from unittest.mock import Mock, patch

if __package__:
    from . import missed_copy_check as m
else:
    import missed_copy_check as m

W = "0x" + "a" * 40
X = "0x" + "b" * 40
Y = "0x" + "c" * 40
A = "0x" + "1" * 64
B = "0x" + "2" * 64
C = "0x" + "3" * 64
D = "0x" + "4" * 64
TX = ["0x" + str(i) * 64 for i in range(1, 9)]


def trade(market=A, ts=110, tx=TX[0], side="BUY", outcome="Up", wallet=W):
    return dict(type="TRADE", side=side, condition_id=market, timestamp=ts,
                transaction_hash=tx, price=0.4, size=20, slug="btc-15m", outcome=outcome,
                proxy_wallet=wallet)


def group(market=A, tx=TX[0], stid="g1", epoch=110, **kwargs):
    return dict(wallet=W, market=market, tx=tx, stid=stid, epoch=epoch,
                side="Buy", **kwargs)


def page(rows, more=False, cursor=None):
    return {"data": rows, "pagination": {"has_more": more, "next_cursor": cursor}}


class Days(unittest.TestCase):
    def test_ct_and_dst(self):
        for day, hours in [(date(2026, 12, 8), 24), (date(2026, 3, 8), 23), (date(2026, 11, 1), 25)]:
            with self.subTest(day=day):
                a, b = m.day_bounds(day)
                self.assertEqual(b-a, hours*3600)
                self.assertEqual(datetime.fromtimestamp(a, m.CT).hour, 0)
                self.assertEqual(datetime.fromtimestamp(b, m.CT).date().day, day.day+1)
        a, _ = m.day_bounds(date(2026, 12, 8))
        self.assertEqual(datetime.fromtimestamp(a, timezone.utc).hour, 6)
        self.assertEqual(m.audit_day(datetime(2026, 12, 10, 3, tzinfo=timezone.utc)), date(2026, 12, 8))

    def test_latest_elapsed_slot_including_catchup_and_dst(self):
        for local_day in (date(2026, 12, 11), date(2026, 3, 8), date(2026, 11, 1)):
            for hour, minute, second, days_ago in (
                    (0, 1, 0, 2), (8, 6, 59, 2), (8, 7, 0, 1), (9, 0, 0, 1)):
                with self.subTest(day=local_day, hour=hour, minute=minute, second=second):
                    now = datetime(local_day.year, local_day.month, local_day.day,
                                   hour, minute, second, tzinfo=m.CT).astimezone(timezone.utc)
                    self.assertEqual(m.audit_day(now), local_day - m.timedelta(days=days_ago))


class Membership(unittest.TestCase):
    def test_forward_intervals_and_reentry(self):
        changes = [
            m.Change(105, frozenset([X]), frozenset()),
            m.Change(120, frozenset(), frozenset([W])),
            m.Change(135, frozenset([W]), frozenset([X])),
            m.Change(210, frozenset([Y]), frozenset([W])),
        ]
        self.assertEqual(m.reconstruct((0, {W}), changes, 100, 200, {Y}),
                         {W: [(100, 120), (135, 200)], X: [(105, 135)]})

    def test_roll_forward_refuses_identity_mismatch_even_same_count(self):
        with self.assertRaisesRegex(m.AuditError, "roll-forward mismatch"):
            m.reconstruct((0, {W}), [], 100, 200, {X})

    def test_invalid_transition(self):
        with self.assertRaisesRegex(m.AuditError, "invalid membership transition"):
            m.reconstruct((0, {W}), [m.Change(105, frozenset(), frozenset([X]))], 100, 200, {W})

    def test_later_financial_start_not_membership_reset(self):
        records = [(1, 0, "", "", {"record": "qualification_started", "membership": [W], "activation_id": "fixture"}),
                   (3, 101, "", "", {"record": "qualification_started", "membership": [], "activation_id": "fixture2"}),
                   (4, 105, "", "", {"record": "membership_changed", "added": [X], "removed": [], "capacity": 2})]
        initial, changes = m.membership_events(records, "fixture")
        self.assertEqual(m.reconstruct(initial, changes, 100, 200, {W, X}), {W: [(100, 200)], X: [(105, 200)]})

    def test_start_must_precede_day(self):
        with self.assertRaisesRegex(m.AuditError, "predates"):
            m.reconstruct((101, {W}), [], 100, 200, {W})

    def test_pinned_generation_repair_is_identity_checked(self):
        records = [(1, 0, "", "", {"record": "qualification_started", "membership": [W, *m.PIN_WALLETS],
                                   "activation_id": m.PIN_ACTIVATION}),
                   (28, 10, m.PIN_HASH, m.PIN_PAYLOAD, {"record": "membership_changed", "added": [],
                                                         "removed": [], "capacity": 1, "reason": "full_rerank"})]
        initial, changes = m.membership_events(records, m.PIN_ACTIVATION)
        self.assertEqual(m.reconstruct(initial, changes, 100, 200, {W}), {W: [(100, 200)]})
        records[1] = (28, 10, "wrong", m.PIN_PAYLOAD, records[1][-1])
        with self.assertRaisesRegex(m.AuditError, "pin mismatch"):
            m.membership_events(records, m.PIN_ACTIVATION)

    def test_capacity_checked(self):
        with self.assertRaisesRegex(m.AuditError, "exceeds capacity"):
            m.reconstruct((0, {W}), [m.Change(105, frozenset([X]), frozenset(), capacity=1)],
                          100, 200, {W, X})

    def test_bad_paper_header_rejected(self):
        with self.assertRaisesRegex(m.AuditError, "header"):
            m.paper_records(b"not a paper log")


class FirstBuys(unittest.TestCase):
    def test_same_second_other_outcome_and_adds(self):
        rows = [trade(ts=111, tx=TX[2]), trade(tx=TX[0]),
                trade(tx=TX[1], outcome="Down"), trade(ts=109, side="SELL")]
        entries = m.first_buys({W: rows}, {W: [(100, 200)]}, 100, 200)
        self.assertEqual(set(entries), {(W, A)})
        self.assertEqual({r["transaction_hash"] for r in entries[W, A]}, {TX[0], TX[1]})

    def test_before_day_before_admission_and_after_removal_not_entries(self):
        rows = [trade(A, 99), trade(A, 110), trade(B, 103), trade(B, 110),
                trade(C, 121), trade(D, 120)]
        entries = m.first_buys({W: rows}, {W: [(105, 121)]}, 100, 200)
        self.assertEqual(set(entries), {(W, D)})

    def test_midnight_boundary(self):
        entries = m.first_buys({W: [trade(A, 100), trade(B, 200)]},
                               {W: [(100, 200)]}, 100, 200)
        self.assertEqual(set(entries), {(W, A)})


class Classification(unittest.TestCase):
    def test_copied_refused_missed_non_15m(self):
        first = {(W, A): [trade(A), trade(A, tx=TX[1])],
                 (W, B): [trade(B, tx=TX[2])], (W, C): [trade(C, tx=TX[3])],
                 (W, D): [trade(D, tx=TX[4])]}
        groups = [group(A, TX[1], "a", state="terminal", terminal="fill"),
                  group(B, TX[2], "b-raw", disposition="raw_only"),
                  group(B, TX[2], "b-twin", state="terminal", terminal="no_fill", reason="book out of band"),
                  group(C, TX[5], "later", epoch=111, gate="not_first_entry")]
        copies = [dict(wallet=W, market=A, stid="a")]
        outcomes, reasons, issues = m.classify(first, {A: "15m", B: "15m", C: "15m", D: "5m"}, groups, copies)
        self.assertEqual(outcomes[W, A], ("copied", "source trade / tx matched"))
        self.assertEqual(outcomes[W, B], ("refused, recorded", "book out of band"))
        self.assertEqual(outcomes[W, C][0], "missed")
        self.assertEqual(outcomes[W, D], ("non-15m", "5m"))
        self.assertEqual(reasons, {"book out of band": 1})
        self.assertEqual(issues, [])

    def test_recorded_gate_and_no_copy(self):
        first = {(W, A): [trade(A)], (W, B): [trade(B, tx=TX[1])]}
        rows = [group(A, gate="not_first_entry"), group(B, TX[1], "b", no_copy="late trade")]
        outcomes, reasons, issues = m.classify(first, {A: "15m", B: "15m"}, rows, [])
        self.assertEqual(reasons, {"not_first_entry": 1, "late trade": 1})
        self.assertFalse(issues)

    def test_open_or_raw_only_not_clean_or_miss(self):
        first = {(W, A): [trade(A)], (W, B): [trade(B, tx=TX[1])]}
        rows = [group(A, state="open"), group(B, TX[1], "b", disposition="raw_only")]
        outcomes, _, issues = m.classify(first, {A: "15m", B: "15m"}, rows, [])
        self.assertEqual({v[0] for v in outcomes.values()}, {"unresolved"})
        self.assertEqual(len(issues), 2)

    def test_unknown_recurrence_unverified(self):
        first = {(W, A): [trade()]}
        outcomes, reasons, issues = m.classify(first, {A: None}, [], [])
        output, code = m.render(date(2026, 12, 8), {}, "", first, outcomes, reasons, issues, 0, 1)
        self.assertIn("UNVERIFIED", output.splitlines()[0])
        self.assertIn("unknown recurrence: 1", output)
        self.assertNotEqual(code, 0)

    def test_complete_miss_exit_zero(self):
        first = {(W, A): [trade()]}
        outcomes, reasons, issues = m.classify(first, {A: "15m"}, [], [])
        output, code = m.render(date(2026, 12, 8), {}, "", first, outcomes, reasons, issues, 0, 1)
        self.assertIn("NOT CLEAN", output.splitlines()[0])
        self.assertIn(TX[0], output)
        self.assertEqual(code, 0)

    def test_complete_empty_clean(self):
        output, code = m.render(date(2026, 12, 8), {}, "", {}, {}, m.Counter(), [], 0, 0)
        self.assertIn("CLEAN: 0 missed", output.splitlines()[0])
        self.assertEqual(code, 0)


CONF = {"PE_SUPABASE_URL": "https://example.invalid", "PE_SUPABASE_ANON_KEY": "fixture-key"}
ACTIVATION = m.Activation("/fixture/gen/g999", "act-fixture", "era-fixture", 12345, 1796724000000000000)
READ_CONFIG = m.read_config
READ_ACTIVATION = m.read_activation


class AuditFixtures(unittest.TestCase):
    def setUp(self):
        self.enterContext(patch.object(m, "read_config", return_value=CONF))
        self.enterContext(patch.object(m, "read_activation", return_value=ACTIVATION))
        self.enterContext(patch.object(m, "command", side_effect=AssertionError("unexpected SSH")))
        self.enterContext(patch.object(m.urllib.request, "urlopen", side_effect=AssertionError("unexpected HTTP")))
        self.enterContext(patch.object(m.urllib.request, "build_opener", side_effect=AssertionError("unexpected REST")))


class ReviewRegressions(AuditFixtures):
    day = date(2026, 12, 8)
    start, end = m.day_bounds(day)

    def audit(self, rows, groups=(), copies=(), spans=None, gamma=None):
        spans = spans if spans is not None else [(self.start, self.end)]
        if gamma is None:
            gamma = lambda *_: [{"conditionId": A, "events": [{"series": [{"recurrence": "15m"}]}]},
                                {"conditionId": B, "events": [{"series": [{"recurrence": "15m"}]}]}]
        with patch.object(m, "membership", return_value=({W: spans}, "match")), \
             patch.object(m, "pull_wallet", return_value=(rows, 1)), \
             patch.object(m, "gamma_recurrence", side_effect=partial(m.gamma_recurrence, fetch=gamma)), \
             patch.object(m, "ledger", return_value=groups), \
             patch.object(m, "fills", return_value=copies):
            return m.run(self.day)

    def test_later_copy_does_not_hide_first_buy(self):
        sec = self.start + 110
        rows = [trade(ts=sec), trade(ts=sec+1, tx=TX[1], outcome="Down")]
        groups = [group(tx=TX[1], stid="later-id", epoch=sec+1)]
        copies = [dict(wallet=W, market=A, stid="later-id", epoch=sec+1)]
        output, status = self.audit(rows, groups, copies)
        self.assertEqual(status, 0)
        self.assertIn("NOT CLEAN: 1 missed", output.splitlines()[0])
        self.assertIn("a later buy was copied, not the first", output)
        self.assertIn(TX[0], output)
        self.assertIn(TX[1], output)
        self.assertIn("later-id", output)
        self.assertIn(f"unix {sec}", output)
        self.assertIn(f"unix {sec+1}", output)
        self.assertIn("BUY Down", output)

    def test_copy_without_source_id_keeps_wallet_market_match(self):
        sec = self.start + 110
        rows = [trade(ts=sec), trade(ts=sec+1, tx=TX[1])]
        groups = [group(tx=TX[1], stid="later-id", epoch=sec+1)]
        output, status = self.audit(rows, groups, [dict(wallet=W, market=A, stid=None, epoch=sec+1)])
        self.assertEqual(status, 0)
        self.assertIn("CLEAN: 0 missed", output.splitlines()[0])
        self.assertIn("Copied: 1 (0 with source trade / tx evidence)", output)

    def test_transaction_only_refusal_requires_market_and_buy(self):
        sec = self.start + 110
        rows = [trade(A, sec), trade(B, sec)]
        for market, side in [(None, None), (None, "Buy"), (A, None)]:
            with self.subTest(market=market, side=side):
                ambiguous = dict(group(market, epoch=sec, no_copy="book out of band"), side=side)
                valid = group(B, stid="b", epoch=sec, no_copy="book out of band")
                output, status = self.audit(rows, [ambiguous, valid])
                self.assertEqual(status, 1)
                self.assertIn("UNVERIFIED", output.splitlines()[0])
                self.assertIn(f"{W} {A}: transaction-only service record without market identity", output)
                self.assertIn("Refused, recorded: 1", output)
                self.assertIn("Missed: 0; unresolved 15-minute: 1", output)

    def test_same_second_refusal_cannot_hide_open_or_missing_fill(self):
        sec = self.start + 110
        rows = [trade(ts=sec), trade(ts=sec, tx=TX[1])]
        refusal = group(epoch=sec, no_copy="book out of band")
        for decision in (dict(state="open"), dict(state="terminal", terminal="fill")):
            with self.subTest(decision=decision):
                pending = group(tx=TX[1], stid="pending", epoch=sec, **decision)
                output, status = self.audit(rows, [refusal, pending])
                self.assertIn("UNVERIFIED", output.splitlines()[0])
                self.assertEqual(status, 1)
                self.assertIn(f"{W} {A}: open decision or missing paper fill", output)
                self.assertIn("Refused, recorded: 0", output)
                self.assertIn("Missed: 0; unresolved 15-minute: 1", output)

    def test_boundary_seconds_in_scope_but_unresolved_without_evidence(self):
        admission, removal = self.start + 110, self.start + 120
        rows = [trade(A, admission), trade(B, removal)]
        spans = [(admission + .25, removal + .75)]
        output, status = self.audit(rows, spans=spans)
        self.assertEqual(status, 1)
        self.assertIn("UNVERIFIED", output.splitlines()[0])
        self.assertIn("Public first buys while followed: 2", output)
        for cid in (A, B):
            self.assertIn(f"{W} {cid}: admission/removal second; order unknown", output)
        self.assertIn("Missed: 0; unresolved 15-minute: 2", output)

    def test_boundary_seconds_with_copy_or_refusal_are_resolved(self):
        admission, removal = self.start + 110, self.start + 120
        rows = [trade(A, admission), trade(B, removal, tx=TX[1])]
        groups = [group(A, epoch=admission), group(B, TX[1], "b", epoch=removal, gate="not_first_entry")]
        copies = [dict(wallet=W, market=A, stid="g1", epoch=admission)]
        output, status = self.audit(rows, groups, copies, [(admission + .25, removal + .75)])
        self.assertEqual(status, 0)
        self.assertIn("CLEAN: 0 missed", output.splitlines()[0])
        self.assertIn("Copied: 1 (1 with source trade / tx evidence)", output)
        self.assertIn("Refused, recorded: 1", output)

    def test_service_copy_without_public_first_buy_unverified(self):
        sec = self.start + 110
        spans = [(sec + .25, sec + 10.75)]
        copies = [dict(wallet=W, market=A, stid="a", epoch=sec),
                  dict(wallet=W, market=B, stid="b", epoch=sec+10),
                  dict(wallet=W, market=C, stid="c", epoch=sec-1),
                  dict(wallet=W, market=D, stid="d", epoch=self.end),
                  dict(wallet=X, market=A, stid="x", epoch=sec+1)]
        output, status = self.audit([], copies=copies, spans=spans)
        self.assertEqual(status, 1)
        self.assertIn("UNVERIFIED: 2 incomplete/unresolved input(s)", output.splitlines()[0])
        for cid, stamp in [(A, sec), (B, sec+10)]:
            self.assertIn(f"service copy with no public buy: {W} {cid} {m.ct(stamp)}", output)

    def test_gamma_missing_recurrence_consults_public_slug(self):
        sec = self.start + 110
        for slug in ("", "unrelated-slug"):
            with self.subTest(slug=slug):
                output, status = self.audit([trade(ts=sec)], gamma=lambda *_: [
                    {"conditionId": A, "slug": slug, "events": []}])
                self.assertEqual(status, 1)
                self.assertIn("UNVERIFIED", output.splitlines()[0])
                self.assertIn("unknown recurrence: 1", output)
        output, status = self.audit([dict(trade(ts=sec), slug="unrelated-slug")], gamma=lambda *_: [
            {"conditionId": A, "events": []}])
        self.assertEqual(status, 0)
        self.assertIn("non-15-minute: 1; unknown recurrence: 0", output)

    def test_malformed_gamma_nested_objects_unverified(self):
        for events in ([None], ["event"], [{"series": [None]}], [{"series": ["series"]}],
                       {"series": []}, [{"series": {}}]):
            with self.subTest(events=events):
                reply = [{"conditionId": A, "events": events}]
                with self.assertRaises(m.AuditError):
                    m.gamma_recurrence(A, lambda *_: reply)
                output, status = self.audit([trade(ts=self.start+110)], gamma=lambda *_: reply)
                self.assertEqual(status, 1)
                self.assertIn("UNVERIFIED", output.splitlines()[0])
                self.assertIn(f"Gamma {A}: malformed Gamma", output)

class Pagination(AuditFixtures):
    @patch.object(m.clock, "sleep")
    def test_keyset_completeness_and_same_filters(self, sleep):
        calls = []
        pages = iter([page([trade(ts=100)], True, "opaque1"),
                      page([trade(ts=100, tx=TX[1])], True, "opaque2"),
                      page([trade(ts=101, tx=TX[2])])])
        def fetch(base, params):
            calls.append(params)
            return next(pages)
        rows, count = m.pull_wallet(W, 100, 200, fetch)
        self.assertEqual(len(rows), 3)
        self.assertEqual(count, 3)
        self.assertEqual([p.get("cursor") for p in calls], [None, "opaque1", "opaque2"])
        self.assertTrue(all({k:v for k,v in p.items() if k != "cursor"} == calls[0] for p in calls))
        self.assertEqual(calls[0]["start"], 99)

    @patch.object(m.clock, "sleep")
    def test_missing_cursor_repeat_and_missing_has_more(self, sleep):
        cases = [[page([trade()], True)],
                 [page([trade()], True, "cursor1"), page([trade()], True, "cursor2")],
                 [page([trade()], True, "cursor1"), page([])],
                 [{"data": [], "pagination": {}}],
                 [page([], True, "cursor")]]
        for responses in cases:
            with self.subTest(responses=responses):
                it = iter(responses)
                with self.assertRaises(m.AuditError):
                    m.pull_wallet(W, 100, 200, lambda *_: next(it))

    @patch.object(m.clock, "sleep")
    def test_repeated_cursor_guard_with_distinct_pages(self, sleep):
        responses = iter([page([trade()], True, "same"),
                          page([trade(ts=111, tx=TX[1])], True, "same"),
                          page([trade(ts=112, tx=TX[2])])])
        with self.assertRaisesRegex(m.AuditError, "absent/repeated next_cursor"):
            m.pull_wallet(W, 100, 200, lambda *_: next(responses))

    def test_terminal_cursor_must_be_present(self):
        reply = {"data": [trade()], "pagination": {"has_more": False}}
        with self.assertRaisesRegex(m.AuditError, "terminal activity page"):
            m.pull_wallet(W, 100, 200, lambda *_: reply)

    def test_terminal_cursor_must_be_null(self):
        for cursor in ("unexpected", ""):
            with self.subTest(cursor=cursor):
                with self.assertRaisesRegex(m.AuditError, "terminal activity page"):
                    m.pull_wallet(W, 100, 200, lambda *_: page([trade()], False, cursor))

    def test_flagged_combo_trades_are_left_out(self):
        # The shape of real combo (parlay) rows: a 62-digit condition id and no slug.
        unflagged = dict(trade("0x03" + "a" * 60), slug="")
        combo = dict(unflagged, is_combo=True)
        rows, _ = m.pull_wallet(W, 100, 200, lambda *_: page([combo, dict(combo, side="SELL"), trade(ts=111)]))
        self.assertEqual(rows, [trade(ts=111)])
        for row, reason in [(unflagged, "invalid condition identity"),
                            (dict(combo, proxy_wallet=X), "invalid public trade wallet or side")]:
            with self.subTest(reason=reason), self.assertRaisesRegex(m.AuditError, reason):
                m.pull_wallet(W, 100, 200, lambda *_: page([row]))

    @patch.object(m, "membership", return_value=({W: [(0, 9999999999)]}, "match"))
    @patch.object(m, "pull_wallet", side_effect=m.AuditError("truncated activity pull"))
    @patch.object(m, "ledger", return_value=[])
    @patch.object(m, "fills", return_value=[])
    def test_failed_pull_unverified(self, *_):
        output, status = m.run(date(2026, 12, 8))
        self.assertIn("UNVERIFIED", output.splitlines()[0])
        self.assertIn("truncated activity pull", output)
        self.assertEqual(status, 1)

    def test_failed_wallet_pull_does_not_hide_complete_wallet_miss(self):
        day = date(2026, 12, 8)
        start, end = m.day_bounds(day)
        row = trade(ts=start + 110)

        def pull(wallet, *_):
            if wallet == X:
                raise m.AuditError("truncated activity pull")
            return [row], 1

        with patch.object(m, "membership", return_value=({W: [(start, end)], X: [(start, end)]}, "match")), \
             patch.object(m, "pull_wallet", side_effect=pull), \
             patch.object(m, "gamma_recurrence", return_value="15m"), \
             patch.object(m, "ledger", return_value=[]), \
             patch.object(m, "fills", return_value=[]):
            output, status = m.run(day)
        self.assertEqual(status, 1)
        alert = m.format_alert(day, Path("fixture.md"), output, [])
        for value in ("UNVERIFIED", "Partial findings", "truncated activity pull", X, W, A, TX[0],
                      m.ct(row["timestamp"]), row["slug"]):
            self.assertIn(value, alert)

    def test_overflowing_public_trade_numeric_preserves_other_wallet_miss(self):
        day = date(2026, 12, 8)
        start, end = m.day_bounds(day)
        row = trade(ts=start + 110)
        for field, value in (("price", 10**309), ("size", 10**400)):
            with self.subTest(field=field):
                malformed = dict(trade(B, start + 110, TX[1], wallet=X), **{field: value})

                def fetch(base, params):
                    return page([row if params["user"] == W else malformed])

                pull = partial(m.pull_wallet, fetch=fetch)
                with patch.object(m, "membership", return_value=({W: [(start, end)], X: [(start, end)]}, "match")), \
                     patch.object(m, "pull_wallet", side_effect=pull), \
                     patch.object(m, "gamma_recurrence", return_value="15m"), \
                     patch.object(m, "ledger", return_value=[]), \
                     patch.object(m, "fills", return_value=[]):
                    output, status = m.run(day)
                self.assertEqual(status, 1)
                alert = m.format_alert(day, Path("fixture.md"), output, [])
                self.assertIn("UNVERIFIED", alert)
                self.assertIn(f"activity pull {X}: invalid public trade price or size", alert)
                self.assertIn(f"Misses:\n- Wallet `{W}`, market `{A}`", alert)
                self.assertIn(TX[0], alert)

    @patch.object(m, "membership", side_effect=m.AuditError("roll-forward mismatch"))
    def test_failed_service_read_unverified(self, *_):
        output, status = m.run(date(2026, 12, 8))
        self.assertIn("UNVERIFIED", output.splitlines()[0])
        self.assertEqual(status, 1)

    def test_gamma_closed_first(self):
        seen = []
        def fetch(base, params):
            seen.append(params)
            return [{"conditionId": A, "events": [{"series": [{"recurrence": "15m"}]}]}]
        self.assertEqual(m.gamma_recurrence(A, fetch), "15m")
        self.assertEqual(seen, [{"condition_ids": A, "closed": "true"}])

    def test_gamma_returned_market_without_series_is_not_15m(self):
        # pe-service refuses any market whose recurrence is not exactly "15m" (orchestrator.rs:3903).
        for events in ([], [{}], [{"series": []}], [{"series": [{"recurrence": ""}]}]):
            reply = [{"conditionId": A, "slug": "government-shutdown-by-december-12", "events": events}]
            self.assertEqual(m.gamma_recurrence(A, lambda *_: reply), m.NO_SERIES)

    def test_gamma_missing_series_on_15m_slug_stays_unknown(self):
        reply = [{"conditionId": A, "slug": "btc-updown-15m-1765400000", "events": []}]
        self.assertIsNone(m.gamma_recurrence(A, lambda *_: reply))

    def test_gamma_market_not_returned_stays_unknown(self):
        self.assertIsNone(m.gamma_recurrence(A, lambda *_: []))

    def test_no_series_counts_as_non_15m_not_unverified(self):
        first = {(W, A): [trade()]}
        outcomes, reasons, issues = m.classify(first, {A: m.NO_SERIES}, [], [])
        self.assertEqual(outcomes[W, A], ("non-15m", m.NO_SERIES))
        self.assertEqual(issues, [])

    def test_copy_of_a_non_15m_market_is_flagged(self):
        first = {(W, A): [trade()]}
        copies = [dict(wallet=W, market=A, stid="a")]
        outcomes, _, issues = m.classify(first, {A: m.NO_SERIES}, [], copies)
        self.assertEqual(outcomes[W, A][0], "non-15m")
        self.assertEqual(len(issues), 1)


def fill_row(key="a", ts=110, wallet=W, market=A, stid=None):
    return dict(idempotency_key=key, entry_unix=ts, leader_wallet=wallet,
                market_id=market, source_trade_id=stid)


class REST(AuditFixtures):
    day = date(2026, 12, 8)
    start, end = m.day_bounds(day)

    def response_pages(self, replies):
        """Exercise real REST request construction and pagination with offline HTTP bodies."""
        opener = Mock()
        calls = []
        responses = iter(replies)

        def open_request(req, timeout):
            url = urllib.parse.urlsplit(req.full_url)
            calls.append((url.path, dict(urllib.parse.parse_qsl(url.query))))
            self.assertEqual((url.scheme, url.netloc), ("https", "example.invalid"))
            self.assertEqual(req.get_method(), "GET")
            self.assertEqual(req.get_header("Apikey"), CONF["PE_SUPABASE_ANON_KEY"])
            self.assertEqual(req.get_header("Authorization"), "Bearer " + CONF["PE_SUPABASE_ANON_KEY"])
            self.assertEqual(timeout, 10)
            item = next(responses)
            if isinstance(item, Exception):
                raise item
            response = io.BytesIO(item if isinstance(item, bytes) else json.dumps(item).encode())
            response.status = 200
            return response

        opener.open.side_effect = open_request
        self.enterContext(patch.object(m.urllib.request, "build_opener", return_value=opener))
        return calls

    def audit(self, public=()):
        with patch.object(m, "membership", return_value=({W: [(self.start, self.end)]}, "match")), \
             patch.object(m, "pull_wallet", return_value=(public, 1)) as pull, \
             patch.object(m, "gamma_recurrence", return_value="15m"), \
             patch.object(m, "ledger", return_value=[]) as ledger:
            result = m.run(self.day)
            pull.assert_called_once_with(W, self.start - 3600, self.end)
            ledger.assert_called_once_with({W: [(self.start, self.end)]}, self.start - 3600,
                                           self.end + 3600, ACTIVATION)
            return result

    def test_watchdog_configuration_only_and_safe_failure(self):
        source = Mock()
        source.read_text.return_value = "\n".join(f"{k}={v}" for k, v in CONF.items())
        self.assertEqual(m.CONF, Path.home() / ".config/pe-watchdog/watchdog.env")
        with patch.object(m, "CONF", source):
            self.assertEqual(READ_CONFIG(), CONF)
            source.read_text.side_effect = OSError("fixture-secret")
            with self.assertRaises(m.AuditError) as raised:
                READ_CONFIG()
            self.assertNotIn("fixture-secret", str(raised.exception))

    def test_fill_bounds_and_null_union_and_count_only_in_day(self):
        calls = self.response_pages([
            [fill_row("a", self.start - 3600)],
            [fill_row("b", self.start + 110), fill_row("c", self.end + 3599)],
            [],
        ])
        output, code = self.audit([trade(ts=self.start + 110)])
        self.assertEqual(code, 0)
        self.assertIn("CLEAN: 0 missed", output.splitlines()[0])
        self.assertIn("Supabase paper BUY rows by entry time during D: 1", output)
        self.assertIn("Copied: 1", output)
        self.assertEqual(calls, [
            ("/rest/v1/paper_fills", {
                "select": "leader_wallet,market_id,source_trade_id,entry_unix,idempotency_key",
                "side": "eq.buy",
                "or": f"(entry_unix.is.null,and(entry_unix.gte.{self.start-3600},entry_unix.lt.{self.end+3600}))",
                "order": "idempotency_key.asc", "limit": "1000", "offset": str(offset)
            }) for offset in (0, 1, 3)])

    def test_watchlist_server_cap_and_empty_terminal_page(self):
        calls = self.response_pages([[{"wallet_hex": W}], [{"wallet_hex": X}, {"wallet_hex": Y}], []])
        self.assertEqual(m.current_watchlist(CONF), {W, X, Y})
        self.assertEqual(calls, [
            ("/rest/v1/service_watchlist", {"select": "wallet_hex", "order": "wallet_hex.asc",
                                          "limit": "1000", "offset": str(offset)})
            for offset in (0, 1, 3)])

    def test_null_entry_time_makes_day_unverified(self):
        self.response_pages([[fill_row(ts=None)], []])
        output, status = self.audit()
        self.assertEqual(status, 1)
        self.assertIn("UNVERIFIED", output.splitlines()[0])
        self.assertIn("paper fill has unknown entry time", output)

    def test_failed_malformed_and_nonadvancing_rest_pages_make_day_unverified(self):
        row = fill_row(ts=self.start + 110)
        cases = [
            (urllib.error.HTTPError("https://example.invalid/fixture-secret", 503, "fixture-secret", {}, None),
             "REST HTTP 503"),
            (b"invalid-json fixture-secret", "REST read failed or malformed response"),
            ({"error": "fixture-secret"}, "malformed REST page"),
            ([None], "malformed REST row"),
            ([{k: v for k, v in row.items() if k != "source_trade_id"}], "malformed REST row"),
            ([dict(row, idempotency_key=None)], "malformed REST unique key"),
            ([row, dict(row, idempotency_key="b")], "REST pagination made no progress"),
            ([dict(row, idempotency_key="b", entry_unix=self.end + 3600)], "out-of-range paper fill"),
        ]
        for reply, reason in cases:
            with self.subTest(reason=reason):
                self.response_pages([[row], reply, []])
                output, status = self.audit()
                self.assertEqual(status, 1)
                self.assertIn("UNVERIFIED", output.splitlines()[0])
                self.assertIn(reason, output)
                self.assertNotIn("fixture-secret", output)

    def test_watchlist_overlapping_page_rejected(self):
        self.response_pages([[{"wallet_hex": W}, {"wallet_hex": X}],
                             [{"wallet_hex": X}, {"wallet_hex": Y}], []])
        with self.assertRaisesRegex(m.AuditError, "no progress"):
            m.current_watchlist(CONF)


class ActivationBinding(AuditFixtures):
    day = date(2026, 12, 8)
    start, end = m.day_bounds(day)

    def records(self, activation_id):
        return [(1, self.start-1, "", "", {"record": "qualification_started", "membership": [W],
                                           "activation_id": activation_id})], 1, self.start

    @staticmethod
    def manifest(generation=ACTIVATION.generation_dir, identity=ACTIVATION.activation_id, state="verified"):
        return dict(activation=dict(state=state, generation_dir=generation, activation_id=identity),
                    financial_era=dict(state="verified", activation_id=ACTIVATION.era_id,
                                       generation_activation_id=identity, st_ino=ACTIVATION.era_inode,
                                       st_ctime_ns=ACTIVATION.era_ctime_ns))

    def audit(self, before, after, first_start=ACTIVATION.activation_id, watchlists=({W}, {W}),
              public=(), fill_pages=([],)):
        # Run through the actual manifest reads, membership binding and ledger
        # command and fill pagination (only transport, log decode and unrelated inputs are fakes).
        calls = []
        manifests = iter([before, after])
        lists = iter(watchlists)
        pages = iter(fill_pages)

        def command(args, name, data=None, timeout=120):
            calls.append(name)
            self.assertEqual(args[:-1], [
                "ssh", "-o", "BatchMode=yes", "-o", "ConnectTimeout=10",
                "-o", "StrictHostKeyChecking=yes", "-i", str(Path.home()/".ssh/id_personal"), "sean@82.22.32.225"
            ])
            self.assertLessEqual(timeout, 120)
            if name == "activation and financial-era manifests":
                calls[-1] = "identity"
                self.assertEqual(shlex.split(args[-1]), ["python3", "-", "/home/sean/pe-activation.json",
                                                        "/home/sean/pe-financial-era.json"])
                self.assertEqual(data, m.REMOTE_ACTIVATION.encode())
                value = next(manifests)
                return value if isinstance(value, bytes) else json.dumps(value).encode()
            if name == "paper.log":
                self.assertEqual(shlex.split(args[-1]), ["python3", "-", before["activation"]["generation_dir"]+"/paper.log",
                                                        str(128*1024*1024)])
                self.assertEqual(data, m.REMOTE_LOG.encode())
                return b"fixture"
            if name == "service ledger":
                self.assertEqual(shlex.split(args[-1]), ["python3", "-", before["activation"]["generation_dir"]+"/paper_state.db",
                                                        str(self.start-3600), str(self.end+3600), W])
                self.assertEqual(data, m.REMOTE_LEDGER.encode())
                return json.dumps([W, []]).encode() + b"\n"
            self.fail(f"unexpected command {name}")

        def watchlist(conf):
            calls.append("watchlist")
            return next(lists)

        def rest_page(conf, table, params):
            self.assertEqual(table, "paper_fills")
            calls.append(f"paper_fills offset {params['offset']}")
            return next(pages)

        with patch.object(m, "read_activation", side_effect=READ_ACTIVATION), \
             patch.object(m, "command", side_effect=command), \
             patch.object(m, "current_watchlist", side_effect=watchlist), \
             patch.object(m, "paper_records", return_value=self.records(first_start)), \
             patch.object(m, "pull_wallet", return_value=(public, 1)), \
             patch.object(m, "gamma_recurrence", return_value="15m"), \
             patch.object(m, "rest_page", side_effect=rest_page):
            output, status = m.run(self.day)
        return output, status, calls

    def test_verified_generation_used_for_both_reads_between_manifest_reads(self):
        manifest = self.manifest("/fixture/gen/other generation")
        output, status, calls = self.audit(manifest, manifest)
        self.assertEqual(status, 0)
        self.assertIn("CLEAN", output.splitlines()[0])
        self.assertEqual(calls, ["identity", "watchlist", "paper.log",
                                "watchlist", "service ledger", "paper_fills offset 0", "identity"])

    def test_changed_activation_or_generation_directory_unverified(self):
        before = self.manifest()
        for after in (self.manifest(identity="new-id"), self.manifest(generation="/fixture/other")):
            with self.subTest(after=after):
                output, status, calls = self.audit(before, after)
                self.assertEqual(status, 1)
                self.assertIn("active generation changed during audit", output)
                self.assertEqual(calls[-2:], ["paper_fills offset 0", "identity"])

    def test_changed_financial_era_during_rest_paging_unverified(self):
        manifest = self.manifest()
        sec = self.start + 110
        public = [trade(ts=sec)]
        output, status, _ = self.audit(manifest, manifest, public=public, fill_pages=([fill_row(ts=sec)], []))
        self.assertIn("CLEAN: 0 missed", output.splitlines()[0])
        self.assertEqual(status, 0)

        # First page still contains the copy; the reset deletes remaining rows
        # before the second page returns empty, without changing the generation.
        fills = [fill_row(ts=sec), fill_row("b", ts=None)]

        def reset_pages():
            yield fills[:1]
            manifest["financial_era"]["activation_id"] = "era-reset"
            fills.clear()
            yield fills[1:]

        output, status, calls = self.audit(manifest, manifest, public=public, fill_pages=reset_pages())
        self.assertIn("UNVERIFIED", output.splitlines()[0])
        self.assertEqual(status, 1)
        self.assertIn("financial-era activation_id changed during audit", output)
        self.assertEqual(calls, ["identity", "watchlist", "paper.log", "watchlist",
                                "service ledger", "paper_fills offset 0", "paper_fills offset 1", "identity"])

    def test_reset_and_rollback_during_rest_paging_unverified(self):
        sec = self.start + 110
        for field in ("st_ino", "st_ctime_ns"):
            with self.subTest(field=field):
                manifest = self.manifest()
                predecessor = dict(manifest["financial_era"])
                fills = [fill_row(ts=sec), fill_row("b", ts=None)]

                def reset_and_rollback_pages():
                    yield fills[:1]
                    manifest["financial_era"]["activation_id"] = "era-reset"
                    fills.clear()
                    # Rollback reinstalls identical JSON in a new file before
                    # the audit re-reads identity, but paging lost a fill.
                    manifest["financial_era"] = dict(predecessor, **{field: predecessor[field] + 1})
                    yield fills[1:]

                output, status, calls = self.audit(manifest, manifest, public=[trade(ts=sec)],
                                                   fill_pages=reset_and_rollback_pages())
                self.assertIn("UNVERIFIED", output.splitlines()[0])
                self.assertEqual(status, 1)
                self.assertIn("financial-era manifest replaced or changed during audit", output)
                self.assertEqual(calls[-3:], ["paper_fills offset 0", "paper_fills offset 1", "identity"])

    def test_verified_first_era_without_generation_activation_id_proceeds(self):
        manifest = self.manifest()
        era = manifest["financial_era"]
        era["activation_id"] = ACTIVATION.activation_id
        del era["generation_activation_id"]
        output, status, calls = self.audit(manifest, manifest)
        self.assertIn("CLEAN: 0 missed", output.splitlines()[0])
        self.assertEqual(status, 0)
        self.assertEqual(calls, ["identity", "watchlist", "paper.log",
                                "watchlist", "service ledger", "paper_fills offset 0", "identity"])

    def test_first_era_with_explicit_invalid_generation_activation_id_unverified(self):
        good = self.manifest()
        good["financial_era"]["activation_id"] = ACTIVATION.activation_id
        del good["financial_era"]["generation_activation_id"]
        for value in ("", None, 0, False, [], "other-generation"):
            with self.subTest(value=value):
                bad = dict(good, financial_era=dict(good["financial_era"], generation_activation_id=value))
                for before, after in ((bad, good), (good, bad)):
                    output, status, calls = self.audit(before, after)
                    self.assertIn("UNVERIFIED", output.splitlines()[0])
                    self.assertEqual(status, 1)
                    self.assertIn("generation_activation_id does not match", output)
                    self.assertEqual(calls[-1], "identity")
                    if before == bad:
                        self.assertEqual(calls, ["identity"])

    def test_unverified_or_mismatched_financial_era_unverified(self):
        good = self.manifest()
        for field, value, reason in (
                ("state", "prepared", "financial-era manifest not verified"),
                ("generation_activation_id", "other-generation", "generation_activation_id does not match"),
                ("activation_id", "", "financial-era manifest missing valid activation_id")):
            with self.subTest(field=field):
                bad = dict(good, financial_era=dict(good["financial_era"], **{field: value}))
                for before, after in ((bad, good), (good, bad)):
                    output, status, calls = self.audit(before, after)
                    self.assertIn("UNVERIFIED", output.splitlines()[0])
                    self.assertEqual(status, 1)
                    self.assertIn(reason, output)
                    self.assertEqual(calls[-1], "identity")
                    if before == bad:
                        self.assertEqual(calls, ["identity"])

    def test_unverified_missing_or_malformed_manifest_unverified(self):
        good = self.manifest()
        for bad in (self.manifest(state="activating"), {"state": "verified"},
                    self.manifest(generation="relative"), self.manifest(identity=""), b"bad json"):
            with self.subTest(bad=bad):
                output, status, calls = self.audit(bad, good)
                self.assertEqual(status, 1)
                self.assertIn("activation manifest", output)
                self.assertEqual(calls, ["identity"])
                output, status, calls = self.audit(good, bad)
                self.assertEqual(status, 1)
                self.assertIn("activation manifest", output)
                self.assertEqual(calls[-1], "identity")

    def test_first_start_must_match_manifest_despite_same_terminal_wallets(self):
        manifest = self.manifest()
        output, status, calls = self.audit(manifest, manifest, first_start="obsolete-generation")
        self.assertEqual(status, 1)
        self.assertIn("first Start does not match active activation", output)
        self.assertNotIn("service ledger", calls)

    def test_changed_watchlist_across_log_snapshot_is_unverified(self):
        manifest = self.manifest()
        output, status, _ = self.audit(manifest, manifest, watchlists=({W}, {X}))
        self.assertEqual(status, 1)
        self.assertIn("watchlist changed during membership read", output)

    def test_remote_manifest_response_contains_only_identity_fields(self):
        with tempfile.TemporaryDirectory() as directory:
            paths = [str(Path(directory) / name) for name in ("pe-activation.json", "pe-financial-era.json")]
            for first_era in (False, True):
                with self.subTest(first_era=first_era):
                    manifest = self.manifest()
                    era = manifest["financial_era"]
                    del era["st_ino"], era["st_ctime_ns"]
                    if first_era:
                        era["activation_id"] = ACTIVATION.activation_id
                        del era["generation_activation_id"]
                    for path, fields in zip(paths, manifest.values()):
                        Path(path).write_text(json.dumps(dict(fields, extra="not for export")))
                    stat = Path(paths[1]).stat()
                    era.update(st_ino=stat.st_ino, st_ctime_ns=stat.st_ctime_ns)
                    with patch.object(sys, "argv", ["-", *paths]), patch("builtins.open", wraps=open) as opened, \
                         redirect_stdout(io.StringIO()) as stdout:
                        exec(m.REMOTE_ACTIVATION, {})
                    self.assertEqual([call.args for call in opened.call_args_list], [(p,) for p in paths])
                    self.assertEqual(json.loads(stdout.getvalue()), manifest)

    def test_remote_log_reads_only_requested_path_and_refuses_over_bound(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "paper.log"
            path.write_bytes(b"123456")
            stdout = Mock(buffer=io.BytesIO())
            with patch.object(sys, "stdout", stdout), \
                 patch.object(sys, "argv", ["-", str(path), "5"]):
                with self.assertRaisesRegex(RuntimeError, "paper log exceeds audit bound"):
                    exec(m.REMOTE_LOG, {})
            self.assertEqual(stdout.buffer.getvalue(), b"")
            with patch.object(sys, "stdout", stdout), \
                 patch.object(sys, "argv", ["-", str(path), "6"]):
                exec(m.REMOTE_LOG, {})
            self.assertEqual(stdout.buffer.getvalue(), b"123456")


class Watchdog(AuditFixtures):
    day = date(2026, 12, 14)

    def setUp(self):
        super().setUp()
        self.assertEqual(m.REPORT_DIR, Path.home() / ".local/state/pe-watchdog/missed-copies")
        self.folder = Path(self.enterContext(tempfile.TemporaryDirectory()))
        self.enterContext(patch.object(m, "REPORT_DIR", self.folder))
        self.enterContext(patch.object(m, "audit_day", return_value=self.day))
        (self.folder / "first-day").write_text(self.day.isoformat() + "\n")

    def report(self, n=0, issues=()):
        # Use real classify/render, distinct wallets/markets/trades.
        first = {(wallet := "0x" + f"{i+1:040x}", cid := "0x" + f"{i+1:064x}"):
                 [dict(trade(cid, 1797228000+i, "0x" + f"{i+100:064x}", wallet=wallet),
                       slug=f"btc-15m-{i}", outcome=f"Outcome-{i}", price=0.4+i/100, size=20+i)]
                 for i in range(n)}
        outcomes, reasons, uncertain = m.classify(first, {cid: "15m" for _, cid in first}, [], [])
        output, status = m.render(self.day, {}, "match", first, outcomes, reasons,
                                  list(issues) + uncertain, 0, 1)
        return output, status, first

    def invoke(self, n=0, issues=(), argv=()):
        output, status, first = self.report(n, issues)
        with patch.object(m, "run", return_value=(output, status)) as run, redirect_stdout(io.StringIO()) as stdout:
            exit_code = m.main(list(argv))
        run.assert_called_once_with(self.day)
        return exit_code, stdout.getvalue(), output, first

    def assert_miss_evidence(self, alert, first):
        for (wallet, cid), rows in first.items():
            r = rows[0]
            for value in (wallet, cid, r["slug"], m.ct(r["timestamp"]), r["transaction_hash"],
                          r["outcome"], f"price {r['price']}", f"size {r['size']}"):
                self.assertIn(value, alert)

    def test_clean_silent_and_full_report_published_atomically(self):
        dest = self.folder / f"{self.day}.md"
        dest.write_text("prior report")
        replace = m.os.replace

        def atomic_replace(src, target):
            self.assertEqual(target, dest)
            self.assertEqual(src.parent, dest.parent)
            self.assertNotEqual(src, dest)
            self.assertEqual(dest.read_text(), "prior report")
            self.assertEqual(src.read_text(), self.report()[0])
            replace(src, target)

        with patch.object(m.os, "replace", side_effect=atomic_replace) as move:
            status, alert, output, _ = self.invoke()
        move.assert_called_once()
        self.assertEqual(status, 0)
        self.assertEqual(alert, "")
        self.assertEqual(dest.read_text(), output)
        self.assertEqual(set(self.folder.iterdir()), {dest, self.folder / "first-day"})

    def test_clean_with_gap_lists_all_days_from_newest_earlier_report(self):
        (self.folder / "first-day").write_text("2026-12-01")
        for name in ("2026-12-02.md", "2026-12-11.md", "2026-12-14.md", "2026-12-15.md",
                     "2026-12-13.md.tmp", "not-a-date.md"):
            (self.folder / name).write_text("irrelevant")
        status, alert, output, _ = self.invoke()
        self.assertEqual(status, 0)
        self.assertIn("CLEAN: 0 missed", alert)
        self.assertIn("Unverified coverage gaps", alert)
        self.assertIn("- 2026-12-12\n- 2026-12-13", alert)
        self.assertNotIn("- 2026-12-11", alert)
        self.assertNotIn("- 2026-12-10", alert)
        self.assertEqual((self.folder / f"{self.day}.md").read_text(), output)

    def test_first_report_gap_uses_first_day_marker_and_canonical_default(self):
        (self.folder / "first-day").write_text("2026-12-12\n")
        status, alert, _, _ = self.invoke()
        self.assertEqual(status, 0)
        self.assertIn("- 2026-12-12\n- 2026-12-13", alert)
        self.assertNotIn("- 2026-12-10", alert)
        (self.folder / "first-day").unlink()
        self.assertEqual(m.coverage_gaps(self.folder, self.day),
                         [date(2026, 12, i) for i in range(10, 14)])

    def test_not_clean_alert_has_every_field_and_report_path(self):
        status, alert, output, first = self.invoke(1)
        self.assertEqual(status, 0)
        self.assertEqual(alert.count("NOT CLEAN"), 1)
        self.assertIn(str(self.day), alert)
        dest = self.folder / f"{self.day}.md"
        self.assertIn(str(dest), alert)
        self.assertEqual(dest.read_text(), output)
        self.assert_miss_evidence(alert, first)

    def test_unverified_alert_contains_miss_and_all_reasons(self):
        issues = ["activity pull incomplete", "unknown recurrence"]
        status, alert, output, first = self.invoke(1, issues)
        self.assertEqual(status, 0)
        self.assertEqual(alert.count("UNVERIFIED"), 1)
        self.assertIn("Partial findings", alert)
        for issue in issues:
            self.assertIn(issue, alert)
        self.assert_miss_evidence(alert, first)
        self.assertEqual((self.folder / f"{self.day}.md").read_text(), output)

    def test_twenty_miss_alert_not_truncated(self):
        status, alert, _, first = self.invoke(20)
        self.assertEqual(status, 0)
        self.assertEqual(alert.count("NOT CLEAN"), 1)
        self.assertGreater(len(alert), 4096)
        self.assertEqual(len(first), 20)
        self.assert_miss_evidence(alert, first)

    def test_report_mode_full_stdout_exit_status_and_no_file(self):
        for issues, expected in (([], 0), (["incomplete"], 1)):
            with self.subTest(issues=issues):
                status, stdout, output, _ = self.invoke(1, issues, ("--report", "--day", str(self.day)))
                self.assertEqual(status, expected)
                self.assertEqual(stdout, output)
                self.assertFalse((self.folder / f"{self.day}.md").exists())
        status, stdout, output, _ = self.invoke(argv=("--report",))
        self.assertEqual((status, stdout), (0, output))

    def test_explicit_report_day_overrides_elapsed_slot(self):
        day = date(2026, 12, 8)
        output = f"# {day} CT — CLEAN: 0 missed; all inputs complete\n"
        with patch.object(m, "run", return_value=(output, 0)) as run, redirect_stdout(io.StringIO()) as stdout:
            self.assertEqual(m.main(["--report", "--day", str(day)]), 0)
        run.assert_called_once_with(day)
        self.assertEqual(stdout.getvalue(), output)
        self.assertEqual(list(self.folder.glob("*.md")), [])

    def test_unexpected_exception_propagates_without_report_or_alert(self):
        with patch.object(m, "membership", side_effect=ValueError("unexpected bug")), \
             patch.object(m, "audit_day", return_value=date(2026, 12, 8)), \
             redirect_stdout(io.StringIO()) as stdout:
            with self.assertRaisesRegex(ValueError, "unexpected bug"):
                m.main([])
        self.assertEqual(stdout.getvalue(), "")
        self.assertEqual(list(self.folder.glob("*.md")), [])

    def test_crash_diagnostic_does_not_print_exception_secrets(self):
        with redirect_stderr(io.StringIO()) as stderr:
            m.safe_crash(ValueError, ValueError("fixture-secret"), None)
        self.assertIn("ValueError", stderr.getvalue())
        self.assertNotIn("fixture-secret", stderr.getvalue())

    def test_cli_unexpected_crash_is_nonzero_and_secret_safe(self):
        # Force an exception before any credential file can be read or SSH run.
        script = Path(__file__).with_name("missed_copy_check.py")
        code = """
import runpy, sys
from pathlib import Path
def fail(*args, **kwargs):
    raise RuntimeError("fixture-secret")
Path.read_text = fail
script = sys.argv[1]
sys.argv = [script, "--report", "--day", "2020-01-01"]
runpy.run_path(script, run_name="__main__")
"""
        result = subprocess.run([sys.executable, "-B", "-c", code, str(script)],
                                capture_output=True, text=True, timeout=10)
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, "")
        self.assertIn("RuntimeError", result.stderr)
        self.assertNotIn("fixture-secret", result.stderr)

    def test_failed_atomic_replace_preserves_prior_report_and_propagates(self):
        dest = self.folder / f"{self.day}.md"
        dest.write_text("prior report")
        with patch.object(m.os, "replace", side_effect=OSError("fixture failure")):
            with self.assertRaisesRegex(OSError, "fixture failure"):
                self.invoke()
        self.assertEqual(dest.read_text(), "prior report")
        self.assertEqual(set(self.folder.iterdir()), {dest, self.folder / "first-day"})


if __name__ == "__main__":
    unittest.main()
