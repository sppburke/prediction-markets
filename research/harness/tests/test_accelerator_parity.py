"""Mandatory host parity. Only synthetic inputs, including all positive receipt evidence."""
from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from contextlib import ExitStack
from dataclasses import asdict, replace
from datetime import date, timedelta
from decimal import Decimal as D
import hashlib
import json
import os
from pathlib import Path
import resource
import shutil
import statistics
import subprocess
import sys
from time import perf_counter_ns
import unittest
import unittest.mock

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from pm_harness import l2_stream as l2, preflight, replay, venue_physics as fees, weather as wx

if __package__:
    from . import test_staging_preflight as staging
else:
    import test_staging_preflight as staging

KALSHI, PM = "kalshi_eye", "pmdata_polymarket_us"
HRRR, NBM, MOS = "noaa_hrrr_3km", "nbm_probabilistic_v5", "iem_mos"
SECOND = 1_000_000_000
MINUTE, HOUR, DAY = 60 * SECOND, 3600 * SECOND, 86400 * SECOND
EPOCH = date(1970, 1, 1)
DAY0 = date(2026, 11, 15)
T = (DAY0 - EPOCH).days * DAY
BOUNDS = {KALSHI: (T - 34 * DAY, T + 16 * DAY), PM: (T - 4 * DAY, T + 16 * DAY)}
HORIZONS = {"100ms": SECOND // 10, "1s": SECOND, "5s": 5 * SECOND}
HERE = Path(__file__).resolve()


def book(t, side, price, qty, *, snapshot=True, seq=1, ticker="K"):
    return dict(ticker=ticker, ts_recv=t, ts_venue=None if snapshot else t, is_snapshot=snapshot,
                seq=seq, side=side, price=D(price) if price is not None else None,
                size=D(qty) if qty is not None else None)


def snapshot(t, bid=".40", no=".50", *, ticker="K"):
    return [book(t, "yes", bid, 2, ticker=ticker), book(t, "no", no, "1.50", ticker=ticker)]


def trade(t, qty=1, price=".40", *, taker="no", ticker="K"):
    return dict(ticker=ticker, ts_recv=t, ts_venue=t, trade_id=f"{t}-{taker}", taker_side=taker,
                yes_price=D(price), size=D(qty), is_block_trade=False)


def pm_book(t, **changes):
    row = dict(market_slug="P", local_timestamp=t, timestamp=t, event_type="marketData",
               state="MARKET_STATE_OPEN", bid_prices=[D(".42"), D(".40")], bid_sizes=[D("1.05"), D(2)],
               offer_prices=[D(".46"), D(".49")], offer_sizes=[D("2.01"), D("3.49")])
    return row | changes


def pm_trade(t, **changes):
    return dict(market_slug="P", local_timestamp=t, timestamp=t, event_type="trade",
                state="TRADE_STATE_NEW", trade_id=str(t), maker_side="ORDER_SIDE_BUY",
                taker_side="ORDER_SIDE_SELL", price=D(".42"), quantity=D("1.25")) | changes


def arrow(rows, source):
    table = pa.Table.from_pylist(rows)
    clocks = ("ts_recv", "ts_venue") if source == KALSHI else ("local_timestamp", "timestamp")
    for name in clocks:
        kind = pa.timestamp("ns", tz="UTC" if source == KALSHI else None)
        table = table.set_column(table.column_names.index(name), name, table[name].cast(kind))
    return table


def project(rows, *, source=KALSHI, trades=False, chunk=16):
    table = arrow(rows, source)
    return list(l2.project_events(table.to_batches(chunk), dataset=source, trades=trades,
                                  bounds_ns=BOUNDS[source], contracts={"K", "P", "F"}))


def request(*, entry=T+20, deadline=T+20, delay=10, **changes):
    order = l2.MakerRequest("id", "arm", KALSHI, "K", "yes", D(".41"), D(10), changes.pop("decision_ns", T+10),
                            entry, delay, deadline, include_entry=True, require_link=True)
    return replace(order, **changes)


def makers(events, orders, *, age=6*SECOND, cancel_on=lambda order, frame: False):
    cuts = sorted({cut for o in orders for cut in (o.decision_ns, o.effective_entry_ns, o.deadline_ns)})
    frames = list(l2.receipt_frames(events, cuts_ns=cuts))
    end = max(f.ts_recv_ns for f in frames if f.rows)
    return list(l2.replay_makers(frames, orders, cancel_on=cancel_on, max_book_age_ns=age, stream_end_ns=end))


def skew_book(receipt_ms, venue_ms):
    ms = SECOND // 1000
    return [
        *snapshot(T), book(T+30*ms, "yes", ".40", -1, snapshot=False),
        book(T+40*ms, "yes", ".42", 1, snapshot=False) | {"ts_venue": T+venue_ms*ms},
        book(T+70*ms, "yes", ".39", 1, snapshot=False) | {"ts_recv": T+receipt_ms*ms},
        book(T+30*ms+5*SECOND, "yes", ".39", 1, snapshot=False),
    ]


def market_inputs():
    rows = [
        *snapshot(T), book(T+1, None, None, None), book(T+2, "", 0, 0),
        book(T+3, None, None, None) | {"ts_venue": T+3},
        book(T+4, "yes", "1", 1), *snapshot(T+4), *snapshot(T+5),
        book(T+6, "yes", ".40", -3, snapshot=False),
        book(T+7, "yes", ".40", 1), *snapshot(T+8, no=".60"), *snapshot(T+9, no=".61"),
        *snapshot(T+10), book(T+12, "yes", ".40", "-2.5", snapshot=False, seq=3),
        book(T+12, "yes", ".40", 3, snapshot=False, seq=2),
        book(T+12, "yes", ".35", 3, snapshot=False, seq=4),
        book(T+12, "no", ".55", 2, snapshot=False, seq=5),
        book(T+12, "yes", ".39", ".75", snapshot=False, seq=6),
        book(T+15, "yes", ".40", -1, snapshot=False),
        book(T+16, "yes", ".40", 3, snapshot=False, seq=1),
        book(T+16, "yes", ".40", -1, snapshot=False, seq=2),
        book(T+16, "no", ".55", 3, snapshot=False, seq=3),
        book(T+16, "no", ".55", -3, snapshot=False, seq=4) | {"ts_venue": T+15},
        book(T+17, "yes", ".40", -1, snapshot=False),
        book(T+18, "yes", ".39", "-.75", snapshot=False),
        book(T+19, "yes", ".40", "-.50", snapshot=False),
        book(T+20, "yes", ".40", -1, snapshot=False),
    ]
    for h in HORIZONS.values():
        rows += [book(T+h+17, "yes", ".41", 2, snapshot=False),
                 book(T+h+19, "yes", ".41", -2, snapshot=False)]
    rows += [book(T, "yes", ".05", 1, ticker="F"), book(T, "no", ".90", 1, ticker="F"),
             book(T, "no", ".80", 1, ticker="F"), book(T, "no", ".70", 2, ticker="F")]
    trades = [
        trade(T+14),
        # Both venue clocks equal entry. Only the YES reduction is already in arrival depth.
        trade(T+15) | {"ts_recv": T+16},
        trade(T+15, 3, ".45", taker="yes") | {"ts_recv": T+16},
        trade(T+16), trade(T+17, price=".38") | {"trade_id": "unlinked"},
        trade(T+17), trade(T+17), trade(T+17, 1, ".38") |
        {"is_block_trade": True, "trade_id": "block"},
        trade(T+18, ".75", ".39"), trade(T+19, ".50"), trade(T+20), trade(T+21),
    ]
    orders = []
    for name, side, price, decision, entry, age, inclusive in [
        ("queue", "yes", ".40", 10, 15, 6*SECOND, True),
        ("gap", "yes", ".40", 10, 15, 10, True),
        ("filled-before-cancel", "yes", ".40", 10, 15, 6*SECOND, True),
        ("limited", "yes", ".40", 10, 15, 6*SECOND, True),
        ("through", "yes", ".40", 10, 16, 6*SECOND, False),
        ("no", "no", ".55", 10, 15, 6*SECOND, True),
        ("post", "yes", ".45", 10, 15, 6*SECOND, True),
        ("stale", "yes", ".40", 12, 14, 1, True),
        ("arrival", "yes", ".40", 5, 6, 6*SECOND, True),
        *[(f"refuse-{k}", "yes", ".40", k, 15, 6*SECOND, True) for k in (1, 2, 3, 4, 6, 7, 8, 9)],
    ]:
        orders.append(dict(order_id=name, ticker="K", side=side, price=D(price),
                           qty=D({"limited": "1.5", "filled-before-cancel": ".25"}.get(name, "3.25")),
                           decision_ns=T+decision, entry_ns=T+entry, deadline_ns=T+18, delay_ns=2,
                           age_ns=age, inclusive=inclusive))
    orders.append(orders[0] | dict(order_id="delayed", deadline_ns=T+15, delay_ns=1))
    pm_books = [pm_book(T), pm_book(T+1, state="MARKET_STATE_CLOSED"), pm_book(T+2, timestamp=T),
                pm_book(T+3, offer_prices=[D(".50"), D(".51")], offer_sizes=[D(120), D(3)]),
                pm_book(T+4, offer_prices=[D(".4601")], offer_sizes=[D("15.35")]),
                pm_book(T+5), pm_book(T+5, state="MARKET_STATE_CLOSED", timestamp=None)]
    pm_prints = [pm_trade(T), pm_trade(T), pm_trade(T+1, state="TRADE_STATE_CANCELED"),
                 pm_trade(T+2, maker_side="ORDER_SIDE_SELL", taker_side="ORDER_SIDE_BUY"),
                 pm_trade(T+3, maker_side="ORDER_SIDE_SELL")]
    return dict(book=[dict(ordinal=i, **row) for i, row in enumerate(rows)],
                trades=[dict(ordinal=i, **row) for i, row in enumerate(trades)], orders=orders,
                pm_books=[dict(ordinal=i, **row) for i, row in enumerate(pm_books)],
                pm_trades=[dict(ordinal=i, **row) for i, row in enumerate(pm_prints)],
                pm_orders=[dict(market_slug="P", local_timestamp=t, target=D(q))
                           for t, q in [(T, "2.75"), (T+3, "121.25"), (T+4, "15.35")]],
                walk=[dict(ticker="F", ts_recv=T, qty=2, payout_cents=100)])


def bulletin_inputs():
    requests, rows = [], []
    for i, (second_etag, skew) in enumerate([("a", 0), ("a", 1), ("b", 0), ("a", 0), ("a", 0)]):
        issue = T+i*HOUR
        cut = dict(runtime_utc=issue, stations=["KMDW", "KSEA"], leads=[12-i, 24-i],
                   decision_ns=T+6*HOUR, expiry_ns=T+2*DAY)
        requests.append(cut)
        for station, etag, offset in [("KMDW", "a", 0), ("KSEA", second_etag, skew)]:
            publication = issue+HOUR+offset
            for lead in cut["leads"]:
                rows.append(dict(station=station, runtime_utc=issue, valid_utc=issue+lead*HOUR,
                                 fhr=lead, is_high=lead+i == 24, climate_date=DAY0.isoformat(), txn_mean_f=52,
                                 published_utc=publication, received_ns=publication+SECOND, receipt_verified=True,
                                 etag=etag*32, is_multipart=False))
        # A partial revision can coexist with a complete bulletin only with publication proof.
        if i in (0, 3, 4):
            rows.append(rows[-1] | dict(etag="c"*32, published_utc=publication+SECOND,
                                        is_multipart={0: False, 3: None, 4: True}[i]))
    return dict(nbm_requests=requests, nbm_rows=rows)


def weather_inputs(*, decisions=5):
    cuts, forecasts, targets, observations, reports = [], [], [], [], []
    for src, model, var in [(HRRR, "HRRR", "temp_f"), (MOS, "LAV", "tmp"), (NBM, "NBM", "txn_mean_f")]:
        for lead in ([24, 12] if src == NBM else [20, 21]):
            targets.append(dict(source=src, model=model, variable=var, target_ns=T+lead*HOUR))
    for i in range(7):
        slot = T+(8+i)*HOUR
        if i < decisions:
            cuts.append(dict(station="ORD", decision_ns=slot+10*SECOND, observation_ns=slot,
                             climate_date=DAY0, report_date=DAY0-timedelta(days=1),
                             offset_minutes=-360, expiry_ns=T+DAY+HOUR))
        for j in range(5):
            obs = slot-j*MINUTE
            observations.append(dict(station="ORD", valid_ns=obs, temp_f=D("40.07")+i+j,
                                     received_ns=obs+SECOND, verified=True, revision=f"{i}-{j}"))
        reports.append(dict(station="ORD", climate_date=DAY0-timedelta(days=1), product_id=f"cli-{i}",
                            published_ns=slot, received_ns=slot+SECOND, verified=True, high_f=D(57+i)))
        for k, target in enumerate(targets):
            if target["target_ns"] < slot-HOUR:
                continue
            # Missing last lead of a new run must not cause a mixed-vintage selection.
            late = target["source"] == HRRR and k == 1 and i % 2
            pub = slot + (20 if late else 0)*SECOND
            revision = f"{i:032x}" if target["source"] == NBM else f"{i*10+k:032x}"
            forecasts.append(dict(**target, station="ORD", runtime_ns=slot-HOUR, revision=revision,
                                  forecast=D(40+i+k), published_ns=pub, received_ns=pub+1,
                                  publication_verified=True, receipt_verified=True,
                                  etag=revision if target["source"] == NBM else None, is_multipart=False))
    return dict(cuts=cuts, forecasts=forecasts, targets=targets, asos=observations, cli=reports, **bulletin_inputs())


def forecast(row):
    return wx.ForecastRow(row["source"], row["station"], row["model"], row["variable"],
                          row["runtime_ns"], row["target_ns"], row["target_ns"]-row["runtime_ns"],
                          row["revision"], row["forecast"], row["published_ns"], row["publication_verified"],
                          row["received_ns"], row["receipt_verified"], etag=row["etag"],
                          is_multipart=row["is_multipart"], climate_date=DAY0 if row["etag"] else None,
                          is_high=row["target_ns"] == T+DAY if row["etag"] else None)


def features(raw):
    rows = [forecast(r) for r in raw["forecasts"]]
    obs = [wx.AsosObservation(r["station"], r["valid_ns"], r["temp_f"], r["received_ns"],
                               r["verified"], r["revision"]) for r in raw["asos"]]
    cli = [wx.CliReport(r["station"], r["climate_date"], "high_f", r["high_f"], r["product_id"],
                        r["published_ns"], r["verified"], r["received_ns"], r["verified"]) for r in raw["cli"]]
    required = {}
    for r in raw["targets"]:
        required.setdefault((r["source"], r["model"], r["variable"]), []).append(r["target_ns"])
    calendar, averages, observations, vintages, reports, refusals = [], [], [], [], [], []
    for cut in raw["cuts"]:
        t, station = cut["decision_ns"], cut["station"]
        start, end = wx.climate_day_bounds(cut["climate_date"], standard_utc_offset_minutes=cut["offset_minutes"])
        calendar.append((t, station, start, end))
        window = wx.asos_window_5m(obs, station=station, climate_start_ns=start,
                                   observation_end_ns=cut["observation_ns"], decision_ns=t)
        if window is None:
            refusals.append((t, station, "iem_asos_1m"))
        else:
            averages.append((t, station, window.mean_f))
            observations.extend((t, r.station, r.valid_ns, r.revision, r.received_ns, r.temp_f)
                                for r in window.observations)
        report_start, _ = wx.climate_day_bounds(cut["report_date"], standard_utc_offset_minutes=cut["offset_minutes"])
        report = wx.cli_asof(cli, station=station, climate_date=cut["report_date"], climate_start_ns=report_start,
                             variable="high_f", decision_ns=t)
        reports.append((t, station, report.product_id, report.published_ns, report.received_ns, report.value))
        for (source, model, var), targets in required.items():
            vintage = wx.forecast_asof(rows, station=station, model=model, variable=var, decision_ns=t,
                                       targets_ns=targets, expiry_ns=cut["expiry_ns"])
            if vintage is None:
                refusals.append((t, station, source))
                continue
            for r in vintage.rows:
                vintages.append((t, r.source, r.station, r.model, r.variable, vintage.runtime_ns,
                                 r.target_ns, r.revision, r.published_ns, r.received_ns, r.value))
    return dict(calendar=calendar, averages=averages, observations=observations, vintages=vintages,
                reports=reports, weather_refusals=refusals)


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str).encode()


class OracleParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.market, cls.weather = market_inputs(), weather_inputs(decisions=6)
        first = cls.weather["asos"][0]
        cls.weather["asos"].append(first | {"temp_f": first["temp_f"] + 50})
        low = next(r for r in cls.weather["forecasts"] if r["source"] == NBM and r["target_ns"] == T+12*HOUR)
        low.update(etag="b"*32, revision="b"*32)
        cls.db = cls.oracle()

    @classmethod
    def oracle(cls, **overrides):
        db = duckdb.connect(config={"threads": 1})
        cls.addClassCleanup(db.close)
        for name, rows in (cls.market | cls.weather | overrides).items():
            db.register("raw_"+name, pa.Table.from_pylist(rows))
        db.execute((HERE.parent / "fixtures" / "accelerator_oracle.sql").read_text())
        return db

    def compare(self, name, rows):
        self.assertTrue(rows, name)
        self.db.register("actual", pa.table({f"c{i}": col for i, col in enumerate(zip(*rows, strict=True))}))
        for expected, actual in ((name, "actual"), ("actual", name)):
            diff = self.db.execute(f"SELECT * FROM {expected} EXCEPT ALL SELECT * FROM {actual}").fetchall()
            self.assertEqual(diff, [], f"{expected} minus {actual} for {name}: {diff[:3]}")

    def test_market(self):
        for chunk in (1, 3, 64):
            with self.subTest(chunk=chunk):
                rows = project(self.market["book"], chunk=chunk)
                trades = project(self.market["trades"], trades=True, chunk=chunk)
                tape = [r for r in rows if r.contract == "K"] + trades
                frames = list(l2.receipt_frames(tape))
                fee_frame, = l2.receipt_frames([r for r in rows if r.contract == "F"])
                books, levels = [], []
                for f in [*frames, fee_frame]:
                    if not f.rows:
                        continue
                    b = f.book
                    bid = max(b.yes_bids, default=None)
                    ask = 1-max(b.no_bids) if b.no_bids else None
                    spread = ask-bid if ask is not None and bid is not None else None
                    books.append((f.contract, f.ts_recv_ns, f.ts_venue_ns, f.generation,
                                  b.valid, bid, ask, spread, b.yes_mid()))
                    for side, ladder in (("yes", b.yes_bids), ("no", b.no_bids)):
                        levels.extend((f.contract, f.ts_recv_ns, f.generation, side, p, q) for p, q in ladder.items())
                self.compare("books", books)
                self.compare("levels", levels)
                self.compare("prints", [(p.contract, p.ts_recv_ns, p.ts_venue_ns, p.source_ordinal,
                                         p.trade_id, p.side, p.price, p.qty, p.reduction_ns)
                                        for f in frames for p in f.prints])
                decisions, fills, markouts = [], [], []
                for r in self.market["orders"]:
                    name = r["order_id"]
                    order = request(order_id=name, side=r["side"], price=r["price"], qty=r["qty"],
                                    decision_ns=r["decision_ns"], entry=r["entry_ns"], deadline=r["deadline_ns"],
                                    delay=r["delay_ns"], include_entry=r["inclusive"], require_link=True)
                    result, = makers(tape, [order], age=r["age_ns"])
                    if name == "delayed":
                        self.assertEqual((result.refusal, result.fills), (None, ()))
                    if name == "no":
                        self.assertEqual([(f.ts_recv_ns, f.qty) for f in result.fills], [(T+16, D(1))])
                    if name == "queue":
                        self.assertEqual((result.queue_ahead, result.remaining), (D("1.50"), D(".50")))
                    decisions.append((result.request.order_id, result.refusal, result.queue_ahead,
                                      result.cancel_request_ns, result.effective_cancel_ns, result.remaining))
                    for i, (tid, fill) in enumerate(zip(result.trade_ids, result.fills, strict=True), 1):
                        fills.append((name, i, tid, fill.ts_recv_ns, fill.price, fill.qty, fill.in_cancel_race))
                    if result.fills:
                        states = [f.mid_state for f in frames if f.rows]
                        marks = l2.maker_markouts(result.fills, states, side=order.side,
                                                  max_book_age_ns=r["age_ns"], stream_end_ns=states[-1].ts_recv_ns)
                        for label in HORIZONS:
                            markouts.append((name, label, marks.numerators[label], marks.observed_qty[label],
                                             *marks.coverage_counts[label]))
                self.compare("decisions", decisions)
                self.compare("fills", fills)
                self.compare("markouts", markouts)
                walk = fee_frame.book.walk_taker("yes", 2, order_fee_fn=fees.kalshi_multi_fill_fee)
                self.assertEqual(walk.fills, ((D(".10"), D(1)), (D(".20"), D(1))))
                wrong = fees.kalshi_multi_fill_fee([(q, p) for p, q in walk.fills], per_level_ceiling=True)
                self.assertEqual((walk.total_fee_usd, wrong), (D(".02"), D(".03")))
                net = walk.filled_qty - walk.gross_cost_usd - walk.total_fee_usd
                self.compare("costs", [(walk.total_fee_usd*100, wrong*100, net*100)])

    def test_future_venue_clock_at_markout_target(self):
        ms = SECOND // 1000
        rows = skew_book(70, venue_ms=600)
        fill = T+30*ms
        order = request(decision_ns=T+10*ms, entry=T+20*ms, deadline=T+40*ms, qty=D(1))
        raw = dict(order_id=order.order_id, ticker=order.contract, side=order.side, price=order.price,
                   qty=order.qty, decision_ns=order.decision_ns, entry_ns=order.effective_entry_ns,
                   deadline_ns=order.deadline_ns, delay_ns=order.cancel_delay_ns, age_ns=6*SECOND,
                   inclusive=order.include_entry)
        self.db = self.oracle(book=[dict(ordinal=i, **r) for i, r in enumerate(rows)],
                              trades=[dict(ordinal=0, **trade(fill))], orders=[raw])
        tape = project(rows) + project([trade(fill)], trades=True)
        result, = makers(tape, [order])
        states = [f.mid_state for f in l2.receipt_frames(tape) if f.rows]
        marks = l2.maker_markouts(result.fills, states, side=order.side, max_book_age_ns=raw["age_ns"],
                                  stream_end_ns=states[-1].ts_recv_ns)
        self.assertEqual(marks.coverage_counts, {"100ms": (0, 1), "1s": (1, 1), "5s": (1, 1)})
        self.compare("markouts", [(order.order_id, h, marks.numerators[h], marks.observed_qty[h],
                                   *marks.coverage_counts[h]) for h in HORIZONS])

    def test_four_decimal_walk(self):
        rows = [book(T, "yes", ".40", 1, ticker="F"), book(T, "no", ".4999", 100, ticker="F")]
        self.db = self.oracle(book=[dict(ordinal=i, **r) for i, r in enumerate(rows)],
                              walk=[dict(ticker="F", ts_recv=T, qty=100, payout_cents=100)])
        frame, = l2.receipt_frames(project(rows))
        walk = frame.book.walk_taker("yes", 100, order_fee_fn=fees.kalshi_multi_fill_fee)
        self.assertEqual(walk.fills, ((D(".5001"), D(100)),))
        net = (walk.filled_qty - walk.gross_cost_usd - walk.total_fee_usd)*100
        self.assertEqual(net, 4824)
        self.compare("costs", [(walk.total_fee_usd*100, walk.total_fee_usd*100, net)])

    def test_pm_conflicting_raw_identity(self):
        rows = [pm_trade(T), pm_trade(T, state="TRADE_STATE_CANCELED")]
        with self.assertRaisesRegex(ValueError, "conflicting trade identity") as conflict:
            project(rows, source=PM, trades=True, chunk=1)
        self.db = self.oracle(pm_trades=[dict(ordinal=i, **r) for i, r in enumerate(rows)])
        self.compare("pm_trade_conflicts", [("P", rows[0]["trade_id"], str(conflict.exception))])
        self.assertEqual(self.db.execute("SELECT * FROM pm_prints").fetchall(), [])

    def test_weather(self):
        actual = features(self.weather)
        first = self.weather["cuts"][0]["decision_ns"]
        self.assertCountEqual(actual["weather_refusals"], [(first, "ORD", "iem_asos_1m"), (first, "ORD", NBM)])
        for name, rows in actual.items():
            self.compare(name, rows)
        revisions = [r | {"revision": "new-" + r["revision"]} for r in self.weather["asos"]]
        revised = features(self.weather | {"asos": revisions})
        self.assertEqual(actual["averages"], revised["averages"])
        self.assertNotEqual(hashlib.sha256(canonical(actual)).digest(), hashlib.sha256(canonical(revised)).digest())

    def test_simultaneous_station_windows(self):
        raw = weather_inputs(decisions=3)
        raw["cuts"] = raw["cuts"][1:]
        for key in ("cuts", "asos", "cli", "forecasts"):
            raw[key] = [r | dict(station=station) for r in raw[key] for station in staging.STATIONS]
        for cut in raw["cuts"]:
            if cut["station"] == "KSEA":
                cut["offset_minutes"] = -480
        for row in raw["asos"]:
            row["temp_f"] = D("60.25") + (row["valid_ns"] // MINUTE) % 5
        duplicate = next(r for r in raw["asos"] if r["station"] == "KSEA" and r["valid_ns"] == T+10*HOUR)
        raw["asos"].append(duplicate | dict(temp_f=D(99)))
        self.db = self.oracle(**raw)
        actual = features(raw)
        first, last = raw["cuts"][0]["decision_ns"], raw["cuts"][-1]["decision_ns"]
        self.assertEqual(actual["averages"], [(first, "KMDW", D("62.25")), (first, "KSEA", D("62.25")),
                                              (last, "KMDW", D("62.25"))])
        self.assertEqual(actual["weather_refusals"], [(last, "KSEA", "iem_asos_1m")])
        for name, rows in actual.items():
            self.compare(name, rows)

    def test_nbm_shared_bulletin(self):
        checks = []
        for raw in self.weather["nbm_requests"]:
            issue = raw["runtime_utc"]
            req = wx.WeatherRequirement(NBM, "txn_mean_f", tuple(raw["stations"]), raw["decision_ns"], model="NBM",
                                        first_issue_ns=issue, last_issue_ns=issue, issue_step_ns=HOUR,
                                        required_leads_ns=tuple(h*HOUR for h in raw["leads"]), expiry_ns=raw["expiry_ns"])
            errors = wx.check_weather(self.weather["nbm_rows"], requirement=req, start_ns=T, end_ns=T+3*DAY)
            reason, = errors or (None,)
            checks.append((req.decision_ns, issue, reason))
        self.assertEqual([row[2] for row in checks], [None, "UNVERIFIED_PUBLICATION", "UNVERIFIED_AVAILABILITY",
                                                    "UNVERIFIED_PUBLICATION", "UNVERIFIED_PUBLICATION"])
        self.compare("nbm_checks", checks)

    def test_pm_snapshots_prints_fractional_walk_and_even_rounding(self):
        orders = {r["local_timestamp"]: r["target"] for r in self.market["pm_orders"]}
        for chunk in (1, 2, 64):
            events = project(self.market["pm_books"], source=PM, chunk=chunk)
            events += project(self.market["pm_trades"], source=PM, trades=True, chunk=chunk)
            states, levels, prints, walks = [], [], [], []
            for f in l2.receipt_frames(events):
                prints.extend((p.contract, p.ts_recv_ns, p.ts_venue_ns, p.source_ordinal,
                               p.trade_id, p.side, p.price, p.qty) for p in f.prints)
                if not f.rows:
                    continue
                states.append((f.contract, f.ts_recv_ns, f.ts_venue_ns, f.rows[-1].source_ordinal,
                               f.eligible(f.ts_recv_ns, 1)))
                for side, ladder in (("yes", f.book.yes_bids), ("no", f.book.no_bids)):
                    levels.extend((f.contract, f.ts_recv_ns, f.ts_venue_ns, f.rows[-1].source_ordinal,
                                   side, p, q) for p, q in ladder.items())
                if f.ts_recv_ns in orders:
                    walk = f.book.walk_taker("yes", orders[f.ts_recv_ns], fee_fn=fees.polymarket_us_fee)
                    self.assertTrue(walk.complete)
                    walks.extend((f.contract, f.ts_recv_ns, p*100, q*100, fees.polymarket_us_fee(q, p)*100)
                                 for p, q in walk.fills)
            self.assertEqual(states[-1][1:], (T+5, None, len(self.market["pm_books"])-1, False))
            self.compare("pm_states", states)
            self.compare("pm_levels", levels)
            self.compare("pm_prints", prints)
            self.assertIn(("P", T+4, D("46.01"), 1535, 27), walks)
            self.compare("pm_walk", walks)


class WeatherCausality(unittest.TestCase):
    def test_every_active_prefix_resists_future_information(self):
        raw = weather_inputs()
        baseline = features(raw)
        self.assertGreaterEqual(len({t for t, _, mean in baseline["averages"] if mean is not None}), 5)
        self.assertEqual(len(baseline["observations"]), 5*len(raw["cuts"]))
        self.assertEqual(len(baseline["vintages"]), 5*len(raw["targets"]))
        self.assertEqual(len(baseline["reports"]), 5)
        for i, cut in enumerate(raw["cuts"], 1):
            t = cut["decision_ns"]
            prefix = raw | {"cuts": raw["cuts"][:i]}
            expected = {k: [row for row in rows if row[0] <= t] for k, rows in baseline.items()}
            changes = [
                ("forecasts", lambda r: dict(forecast=r["forecast"]+20)),
                ("forecasts", lambda r: dict(published_ns=r["published_ns"]+1)),
                ("forecasts", lambda r: dict(revision="f"*32, etag="f"*32 if r["etag"] else None)),
                ("asos", lambda r: dict(temp_f=r["temp_f"]+50)),
                ("asos", lambda r: dict(revision="corrected-"+r["revision"])),
                ("cli", lambda r: dict(high_f=r["high_f"]+1, product_id="correction-"+r["product_id"])),
            ]
            truncated = {k: [r for r in raw[k] if r["received_ns"] <= t] for k in ("forecasts", "asos", "cli")}
            self.assertEqual(canonical(features(prefix | truncated)), canonical(expected))
            # Negative control uses the same feature code with an illicit future cutoff.
            future = raw | {"cuts": [cut | dict(decision_ns=T+14*HOUR+10*SECOND, observation_ns=T+14*HOUR)]}
            for name, mutate in changes:
                changed = [r | mutate(r) if r["received_ns"] > t else r for r in raw[name]]
                self.assertEqual(canonical(features(prefix | {name: changed})), canonical(expected))
                self.assertNotEqual(canonical(features(future)), canonical(features(future | {name: changed})))

    def test_physical_sources_need_receipts_and_publication(self):
        base = dict(station="ORD", runtime_utc=T, published_utc=T+HOUR, valid_utc=T+DAY)
        hrrr = base | dict(lead_hr=24, temp_f=52)
        nbm = base | dict(fhr=24, txn_mean_f=52, climate_date=DAY0.isoformat(),
                          is_high=True, etag="a"*32, is_multipart=False)
        mos = dict(station="ORD", model="LAV", tmp=52, runtime_utc="2026-11-15 00:00:00",
                   ftime_utc="2026-11-16 00:00:00")
        for src, var, raw in [(HRRR, "temp_f", hrrr), (NBM, "txn_mean_f", nbm), (MOS, "tmp", mos)]:
            row = wx.normalize_forecast(raw, source=src, variable=var)
            self.assertEqual(wx.availability_gap(row, decision_ns=T+2*HOUR),
                             "UNVERIFIED_PUBLICATION" if src == MOS else "UNVERIFIED_RECEIPT")
            self.assertIsNone(wx.forecast_asof([row], station="ORD", model=row.model, variable=var,
                                               targets_ns=[T+DAY], expiry_ns=T+2*DAY, decision_ns=T+2*HOUR))
        for part in (None, True):
            row = wx.normalize_forecast(nbm | {"is_multipart": part}, source=NBM, variable="txn_mean_f")
            self.assertEqual(wx.availability_gap(row, decision_ns=T+2*HOUR), "UNVERIFIED_PUBLICATION")
        for key, bad in [("etag", ""), ("etag", "b-1"), ("etag", "abc"), ("published_utc", None)]:
            row = wx.normalize_forecast(nbm | {key: bad}, source=NBM, variable="txn_mean_f")
            self.assertEqual(wx.availability_gap(row, decision_ns=T+2*HOUR), "UNVERIFIED_PUBLICATION")
        low = nbm | dict(valid_utc=T+12*HOUR, fhr=12, is_high=False)
        self.assertEqual(wx.normalize_forecast(low, source=NBM, variable="txn_mean_f").climate_date, DAY0)
        with self.assertRaises(ValueError):
            wx.normalize_forecast(nbm | {"climate_date": "2026-11-16"}, source=NBM, variable="txn_mean_f")
        cli = wx.normalize_cli(dict(station="ORD", valid_date="2026-11-15", high_f=52,
                                    product_id="official"), variable="high_f")
        self.assertIsNone(wx.cli_asof([cli], station="ORD", climate_date=DAY0, climate_start_ns=T+6*HOUR,
                                      variable="high_f", decision_ns=T+DAY))

    def test_cli_publication_begins_at_local_standard_midnight(self):
        fields = dict(source="iem_cli", variable="high_f", stations=("KMDW",),
                      climate_date=DAY0.isoformat(), decision_ns=T+2*HOUR)
        with self.assertRaises(ValueError):
            wx.WeatherRequirement(**fields)
        req = wx.WeatherRequirement(**fields, standard_utc_offset_minutes=-360)
        cli = dict(station="KMDW", valid_date=DAY0.isoformat(), product_id="official", high_f=52,
                   publication_verified=True, receipt_verified=True)
        midnight = T+6*HOUR
        for published, decision, errors in [
            (T+HOUR, req.decision_ns, ("UNVERIFIED_AVAILABILITY",)),
            (midnight-1, midnight, ("UNVERIFIED_AVAILABILITY",)),
            (midnight, midnight, ()),
        ]:
            row = cli | dict(published_ns=published, received_ns=decision)
            self.assertEqual(wx.check_weather([row], requirement=replace(req, decision_ns=decision),
                                              start_ns=T, end_ns=T+DAY), errors)

    def test_unavailable_target_and_conflicting_revision(self):
        a, b = map(forecast, weather_inputs()["forecasts"][:2])
        args = dict(station="ORD", model="HRRR", variable="temp_f", decision_ns=a.received_ns,
                    targets_ns=[a.target_ns, b.target_ns], expiry_ns=T+DAY)
        self.assertIsNotNone(wx.forecast_asof([a, b], **args))
        for bad in (replace(b, received_ns=b.received_ns+1),
                    replace(b, published_ns=b.received_ns+1, received_ns=b.received_ns+2),
                    replace(b, published_ns=b.runtime_ns-1), replace(b, receipt_verified=False),
                    replace(b, publication_verified=False), replace(b, station="MDW"),
                    replace(b, variable="temp_3x3_std_f"), replace(b, model="LAV")):
            self.assertIsNone(wx.forecast_asof([a, bad], **args))
        self.assertIsNone(wx.forecast_asof([a, b, replace(b, value=b.value+1)], **args))
        tie = replace(b, revision="tie", value=b.value+1)
        newer = replace(b, revision="new", published_ns=b.published_ns+10, received_ns=b.received_ns+10)
        for rows in ([a, newer, b, tie], [a, b, tie, newer]):
            self.assertIsNone(wx.forecast_asof(rows, **(args | {"decision_ns": newer.received_ns})))
        self.assertIsNone(wx.forecast_asof([a, b], **(args | {"expiry_ns": b.target_ns})))

    def test_nbm_targets_must_share_one_bulletin(self):
        high = forecast(next(r for r in weather_inputs()["forecasts"] if r["source"] == NBM))
        low = replace(high, target_ns=T+12*HOUR, lead_ns=T+12*HOUR-high.runtime_ns, is_high=False)
        args = dict(station="ORD", model="NBM", variable="txn_mean_f", decision_ns=high.received_ns,
                    targets_ns=[high.target_ns, low.target_ns], expiry_ns=T+DAY+HOUR)
        self.assertIsNotNone(wx.forecast_asof([high, low], **args))
        self.assertIsNone(wx.forecast_asof([high, replace(low, etag="b"*32, revision="b"*32)], **args))
        self.assertIsNone(wx.forecast_asof([high, replace(low, published_ns=high.published_ns-1)], **args))

    def test_nbm_bulletins_across_stations_and_split_leads(self):
        req = wx.WeatherRequirement(NBM, "txn_mean_f", ("KMDW", "KSEA"), T+2*HOUR, model="NBM",
                                    first_issue_ns=T, last_issue_ns=T, issue_step_ns=HOUR,
                                    required_leads_ns=(12*HOUR, DAY), expiry_ns=T+2*DAY)
        rows = [dict(station=station, runtime_utc=T, valid_utc=T+h*HOUR, fhr=h, is_high=h == 24,
                     climate_date=DAY0.isoformat(), txn_mean_f=52, etag="a"*32, is_multipart=False,
                     published_utc=T+HOUR, received_ns=T+HOUR+SECOND, receipt_verified=True)
                for station in req.stations for h in (12, 24)]

        def check(data, *requirements):
            bulletins = wx.NbmBulletins()
            return {reason for r in requirements for reason in wx.check_weather(
                data, requirement=r, start_ns=T, end_ns=T+2*DAY, bulletins=bulletins)}

        stations = [replace(req, stations=(s,)) for s in req.stations]
        leads = [replace(req, required_leads_ns=(lead,)) for lead in req.required_leads_ns]
        self.assertEqual(check(rows, req), set())
        self.assertEqual(check(rows, *stations, *leads), set())
        for change in (dict(published_utc=T+HOUR+SECOND), dict(is_multipart=True), dict(is_multipart=None)):
            bad = [row | change if row["station"] == "KSEA" else row for row in rows]
            for group in ([req], stations, stations[::-1]):
                self.assertEqual(check(bad, *group), {"UNVERIFIED_PUBLICATION"})
            # Publication describes the whole bulletin, even for an unrequested lead.
            other = rows[-1] | change
            self.assertEqual(check([*rows[:-1], other], leads[0]), {"UNVERIFIED_PUBLICATION"})
            future = other | dict(received_ns=req.decision_ns+1)
            self.assertEqual(check([*rows, future], req), set())
        distinct = [row | dict(etag="b"*32) if row["station"] == "KSEA" else row for row in rows]
        for group in ([req], stations, stations[::-1]):
            self.assertEqual(check(distinct, *group), {"UNVERIFIED_AVAILABILITY"})
        self.assertEqual(check(distinct, stations[0], replace(stations[1], decision_ns=T+3*HOUR)), set())
        changed = rows[0] | dict(etag="b"*32, published_utc=T+HOUR+SECOND)
        for group in ([req], leads, leads[::-1]):
            self.assertEqual(check([changed, *rows[1:]], *group), {"UNVERIFIED_AVAILABILITY"})
            self.assertEqual(check([changed, *rows], *group), set())

    def test_standard_time_and_five_unique_available_minutes(self):
        for day in (date(2026, 3, 8), date(2026, 11, 1)):
            start, end = wx.climate_day_bounds(day, standard_utc_offset_minutes=-360)
            self.assertEqual((start % DAY, end-start), (6*HOUR, DAY))
        with self.assertRaises(ValueError):
            wx.climate_day_bounds(DAY0, standard_utc_offset_minutes=None)
        raw = [wx.normalize_asos(dict(station="ORD", temp_f=D("40.007")+k,
                                       obs_utc=f"2026-11-15 06:0{k}")) for k in range(5)]
        start = T+6*HOUR
        args = dict(station="ORD", climate_start_ns=start, observation_end_ns=start+4*MINUTE,
                    decision_ns=start+5*MINUTE)
        self.assertIsNone(wx.trailing_asos_5m(raw, **args))
        obs = [replace(r, received_ns=r.valid_ns+1, receipt_verified=True, revision=str(k))
               for k, r in enumerate(raw)]
        self.assertEqual(wx.trailing_asos_5m(obs, **args), D("42.007"))
        self.assertEqual(wx.asos_window_5m([*reversed(obs), obs[0]], **args).observations, tuple(obs))
        for bad in [obs[:-1], obs[:-1]+obs[:1], [*obs, replace(obs[-1], temp_f=D(88))],
                    [*obs, replace(obs[-1], revision="conflicting")],
                    [*obs[:-1], replace(obs[-1], received_ns=args["decision_ns"]+1)],
                    [*obs[:-1], replace(obs[-1], temp_f=D("NaN"))]]:
            self.assertIsNone(wx.trailing_asos_5m(bad, **args))
        self.assertIsNone(wx.trailing_asos_5m(obs, **(args | {"climate_start_ns": start+MINUTE})))

    def test_frozen_station_issue_lead_grid(self):
        start = T-13*DAY
        schedule = wx.ForecastSchedule(MOS, "LAV", "tmp", ("ORD",), start, start+4*DAY, 6*HOUR, (HOUR, 2*HOUR))
        rows = [wx.ForecastRow(MOS, "ORD", "LAV", "tmp", issue, issue+lead, lead, str(issue), D(50))
                for issue in range(start, start+4*DAY+1, 6*HOUR) for lead in schedule.required_leads_ns]

        def gaps(data, **changes):
            return {g.code for g in wx.forecast_gaps(data, schedule=replace(schedule, **changes))}

        self.assertEqual(gaps(rows), set())
        self.assertIn("ISSUE_CADENCE_MISMATCH", gaps(rows, issue_step_ns=HOUR))
        self.assertIn("MISSING_ISSUE_SLOT", gaps(rows[:6] + rows[:2] + rows[8:]))
        self.assertIn("MISSING_TARGET_SLOT", gaps(rows[:4] + rows[5:]))
        early = [replace(r, model="NAM") for r in rows if r.runtime_ns < start+2*DAY]
        self.assertIn("MODEL_ENDS_EARLY", gaps(early, model="NAM"))
        self.assertIn("INSUFFICIENT_SECOND_HALF_SUPPORT",
                      gaps(rows + [replace(r, station="MDW") for r in rows[:6]], stations=("ORD", "MDW")))


class ExecutionBoundaries(unittest.TestCase):
    def test_parquet_nanoseconds_and_inclusive_entry_cancel(self):
        clocks = [T+i for i in (19, 20, 21, 29, 30, 31)]
        sink = pa.BufferOutputStream()
        pq.write_table(arrow([trade(t, price=".41") for t in clocks], KALSHI), sink, row_group_size=2)
        batches = list(pq.ParquetFile(pa.BufferReader(sink.getvalue())).iter_batches(batch_size=3))
        for name in ("ts_recv", "ts_venue"):
            self.assertTrue(all(b[name].type == pa.timestamp("ns", tz="UTC") for b in batches))
            self.assertEqual([v for b in batches for v in b[name].view(pa.int64()).to_pylist()], clocks)
        prints = list(l2.project_events(batches, dataset=KALSHI, trades=True,
                                        bounds_ns=BOUNDS[KALSHI], contracts={"K"}))
        self.assertEqual([(p.ts_recv_ns, p.ts_venue_ns) for p in prints], list(zip(clocks, clocks)))
        tape = project(snapshot(T) + snapshot(T+50)) + prints
        for entry, deadline, delay, expected in [
            (20, 20, 10, [(20, True), (21, True), (29, True), (30, True)]),
            (15, 20, 1, [(19, False), (20, True), (21, True)]),
            (15, 20, 0, [(19, False), (20, True)]),
        ]:
            fifo = replay.FifoMakerOrder(side="yes", price=".41", qty=10,
                                         effective_entry_ns=T+entry, queue_ahead=0)
            fifo.request_cancel(T+deadline, delay)
            for t in clocks:
                fifo.on_trade(ts_recv_ns=t, trade_price=".41", trade_qty="1", aggressor_hits_bid=True)
            # This fixture isolates FIFO's inclusive boundary without a linked depth update.
            result, = makers(tape, [request(entry=T+entry, deadline=T+deadline, delay=delay, require_link=False)])
            self.assertEqual(list(result.fills), fifo.fills)
            self.assertEqual([(f.ts_recv_ns-T, f.in_cancel_race) for f in result.fills], expected)
        strict, = makers(tape, [request(include_entry=False, require_link=False)])
        self.assertEqual([f.ts_recv_ns-T for f in strict.fills], [21, 29, 30])
        early, = makers(tape, [request(entry=T+15, deadline=T+30, delay=0, require_link=False)],
                        cancel_on=lambda o, f: f.ts_recv_ns >= T+20)
        self.assertEqual((early.cancel_request_ns, early.effective_cancel_ns), (T+20, T+20))

    def test_both_development_clocks_on_books_and_prints(self):
        for src, constructors, recv, venue in [
            (KALSHI, [lambda t: book(t, "yes", ".40", 1), trade], "ts_recv", "ts_venue"),
            (PM, [pm_book, pm_trade], "local_timestamp", "timestamp"),
        ]:
            lo, hi = BOUNDS[src]
            for i, make in enumerate(constructors):
                with self.subTest(src=src, trades=bool(i)):
                    pairs = [(lo, lo), (hi-1, hi-1), (T, None), (T, T-1)]
                    bad = [(lo-1, lo), (hi, hi-1), (lo, lo-1), (hi-1, hi)]
                    rows = [make(t) | {recv: t, venue: v} for t, v in bad+pairs]
                    if i:
                        for ordinal, row in enumerate(rows):
                            row["trade_id"] = str(ordinal)
                    rows.append(make(T) | {"ticker" if src == KALSHI else "market_slug": "outside"})
                    for chunk in (1, 3, 50):
                        projected = project(rows, source=src, trades=bool(i), chunk=chunk)
                        self.assertEqual([(e.ts_recv_ns, e.ts_venue_ns) for e in projected], pairs)
                        self.assertEqual([e.source_ordinal for e in projected], [4, 5, 6, 7])
                    table = arrow(rows, src)
                    for clock in (recv, venue):
                        wrong = table.set_column(table.column_names.index(clock), clock,
                                                 pa.array([0]*len(rows), type=pa.timestamp("us", tz="UTC")))
                        with self.assertRaises(ValueError):
                            l2.bounded_batch(wrong.to_batches()[0], dataset=src, bounds_ns=(lo, hi), contracts={"K", "P"})

    def test_window_preserves_reductions_across_snapshot(self):
        reset = snapshot(T+20)
        delayed = trade(T+21) | {"ts_venue": T+20}
        for chunk in (1, 3, 64):
            for receipt in (T+19, T+20):
                reduction = book(receipt, "yes", ".40", -1, snapshot=False, seq=0) | {"ts_venue": T+20}
                rows = [*snapshot(T), reduction, *reset, *snapshot(T+31)]
                tape = project(rows, chunk=chunk) + project([delayed], trades=True, chunk=chunk)
                selected = l2.window_events(tape, windows_ns=[(T+20, T+20)], tail_ns=10)
                self.assertIn(tape[2], selected)
                for mandatory in (True, False):
                    order = request(decision_ns=T+20, require_link=mandatory)
                    full, = makers(tape, [order])
                    self.assertIsNone(full.refusal)
                    self.assertFalse(full.fills)
                    self.assertEqual(makers(selected, [order]), [full])
                extra = book(T+21, "yes", ".40", -1, snapshot=False) | {"ts_venue": T+20}
                ambiguous = project([*rows, extra], chunk=chunk) + tape[-1:]
                for windowed in (False, True):
                    with self.assertRaisesRegex(ValueError, "ambiguous reduction linkage"):
                        events = (l2.window_events(ambiguous, windows_ns=[(T+20, T+20)], tail_ns=10)
                                  if windowed else ambiguous)
                        makers(events, [request(decision_ns=T+20)])

    def test_raw_trade_identity_precedes_eligibility(self):
        impossible = pm_trade(T, timestamp=T+1)
        self.assertEqual(project([impossible], source=PM, trades=True), [])
        for pair in ([pm_trade(T), impossible], [impossible, pm_trade(T)]):
            with self.assertRaisesRegex(ValueError, "conflicting trade identity"):
                project(pair, source=PM, trades=True, chunk=1)
        for source, original, conflicts in [
            (KALSHI, trade(T), dict(is_block_trade=True, taker_side="yes",
                                   ts_venue=T-1, yes_price=D(".41"), size=D(2))),
            (PM, pm_trade(T), dict(state="TRADE_STATE_CANCELED", event_type="correction",
                                   maker_side="ORDER_SIDE_SELL", taker_side="ORDER_SIDE_BUY",
                                   timestamp=T-1, price=D(".41"), quantity=D(2))),
        ]:
            for field, value in conflicts.items():
                pair = [original, original | {field: value}]
                for rows in (pair, pair[::-1]):
                    with self.subTest(source=source, field=field), self.assertRaisesRegex(
                            ValueError, "conflicting trade identity"):
                        project(rows, source=source, trades=True, chunk=1)

    def test_two_prints_straddling_one_reduction_are_ambiguous(self):
        update = book(T+23, "yes", ".40", -1, snapshot=False) | {"ts_venue": T+21}
        prints = [trade(t) | {"ts_venue": T+21} for t in (T+22, T+24)]
        for chunk in (1, 3, 64):
            tape = project([*snapshot(T), update, *snapshot(T+31)], chunk=chunk)
            tape += project(prints, trades=True, chunk=chunk)
            with self.assertRaisesRegex(ValueError, "ambiguous reduction linkage"):
                makers(tape, [request()])
            with self.assertRaisesRegex(ValueError, "ambiguous reduction linkage"):
                l2.window_events(tape, windows_ns=[(T+10, T+20)], tail_ns=10)

    def test_pm_same_receipt_close_preserves_arrival_order(self):
        closed = pm_book(T, state="MARKET_STATE_CLOSED", timestamp=None)
        for chunk in (1, 3, 64):
            rows = [pm_book(T), closed, pm_book(T, timestamp=T-1)]
            frame, = l2.receipt_frames(project(rows, source=PM, chunk=chunk))
            self.assertEqual([r.source_ordinal for r in frame.rows], [0, 1])
            self.assertFalse(frame.eligible(T, 1))

    def test_future_venue_depth_until_clock_catches_up_or_snapshot_resets(self):
        skew = SECOND // 4
        future = book(T-skew, "yes", ".43", "2.25", snapshot=False) | {"ts_venue": T+skew}
        later = book(T-1, "yes", ".40", 1, snapshot=False)
        order = request(decision_ns=T-SECOND, entry=T, deadline=T, price=D(".43"))
        for venue in (None, T-1):
            tape = project([*snapshot(T-SECOND), future, later | {"ts_venue": venue}, *snapshot(T+50)])
            result, = makers(tape, [order])
            self.assertEqual((result.refusal, result.queue_ahead), ("INVALID_ARRIVAL", None))
            _, _, before, reset = l2.receipt_frames(tape)
            self.assertFalse(before.eligible(T+skew-1, SECOND))
            self.assertTrue(before.eligible(T+skew, SECOND))
            self.assertTrue(reset.eligible(T+50, SECOND))

    def test_kalshi_double_residuals_and_four_decimal_grid(self):
        for size in (13.999999999999986, 14.00000000035, 14.0):
            rows = [*snapshot(T, bid=".0001"), book(T+1, "yes", ".0001", -14, snapshot=False)]
            rows = [row | dict(size=float(row["size"]), price=float(row["price"])) for row in rows]
            rows[0]["size"] = size
            initial, removed = l2.receipt_frames(project(rows))
            self.assertEqual(initial.book.yes_bids, {D(".0001"): D(14)})
            self.assertTrue(removed.book.valid)
            self.assertFalse(removed.book.yes_bids)
        self.assertEqual(project([trade(T, price=".5001")], trades=True)[0].price, D(".5001"))
        for value, scale in ((13.995, 100), (0.46015, 10_000), (14.0000000011, 100),
                             (D("13.999999999999986"), 100)):
            with self.assertRaisesRegex(ValueError, "off-grid"):
                l2._amount(value, scale)

    def test_pm_previous_day_overlap_and_horizon_tail(self):
        lo, hi = BOUNDS[PM]
        missing = project([pm_book(lo-1), pm_book(lo, timestamp=lo-1), pm_book(lo+5)], source=PM)
        with self.assertRaises(ValueError):
            list(l2.window_events(missing, windows_ns=[(lo, lo+2)], tail_ns=5))
        prior = project([pm_book(T-1), pm_book(T+1, bid_sizes=[D(2), D(1)]),
                         pm_book(T+2, timestamp=T-3), pm_book(T+3, timestamp=T+4),
                         pm_book(T+7), pm_book(T+9)], source=PM)
        tape = list(l2.window_events(prior, windows_ns=[(T, T+3), (T+2, T+5)], tail_ns=2))
        self.assertEqual([e.ts_recv_ns-T for e in tape], [-1, 1, 7])
        frames = list(l2.receipt_frames(tape, cuts_ns=[T, T+6]))
        self.assertEqual([f.ts_recv_ns-T for f in frames], [-1, 0, 1, 6, 7])
        self.assertEqual([f.book.yes_bids[D(".42")] for f in frames], [D("1.05"), D("1.05"), 2, 2, D("1.05")])
        with self.assertRaises(TypeError):
            frames[0].book.yes_bids[D(".42")] = D(9)
        # Correctly dated partition, but invalid clocks cannot extend coverage by even one ns.
        target = hi-1
        initial = target-5*SECOND
        tail = project([pm_book(initial), pm_book(target-1), pm_book(target, timestamp=hi),
                        pm_book(hi, timestamp=target)], source=PM)
        prints = project([pm_trade(target, timestamp=hi), pm_trade(hi, timestamp=target)], source=PM, trades=True)
        self.assertEqual(prints, [])
        states = [f.mid_state for f in l2.receipt_frames(tail)]
        self.assertEqual(states[-1].ts_recv_ns, target-1)
        order = request(source=PM, contract="P", decision_ns=initial, entry=initial,
                        deadline=target-1, delay=1)
        result, = makers(tail, [order])
        self.assertEqual(result.refusal, "STREAM_ENDED")
        marks = l2.maker_markouts([replay.MakerFillEvent(initial, D(".42"), D(1), False)], states,
                                  side="yes", stream_end_ns=states[-1].ts_recv_ns, max_book_age_ns=6*SECOND)
        self.assertEqual(marks.coverage_counts["5s"], (0, 1))

    def test_pm_array_validation_and_trade_direction(self):
        valid, = l2.receipt_frames(project([pm_book(T)], source=PM))
        self.assertEqual(valid.book.no_bids, {D(".54"): D("2.01"), D(".51"): D("3.49")})
        self.assertFalse(valid.eligible(T+2, 1))
        for bad in [dict(state="MARKET_STATE_CLOSED"), dict(bid_prices=[D(".40")]),
                    dict(offer_sizes=[D(0), D(1)]), dict(bid_prices=[D(".42")]*2),
                    dict(offer_prices=[D(".51"), D(".50")]), dict(bid_prices=[D("1"), D(".2")]),
                    dict(offer_prices=[D(".46001"), D(".49")]), dict(timestamp=None)]:
            frames = list(l2.receipt_frames(project([pm_book(T), pm_book(T+1, **bad), pm_book(T+2)], source=PM)))
            self.assertEqual([f.eligible(f.ts_recv_ns, 10) for f in frames], [True, False, True])
        rows = [pm_trade(T), pm_trade(T+1, maker_side="ORDER_SIDE_SELL", taker_side="ORDER_SIDE_BUY"),
                pm_trade(T+2, maker_side="ORDER_SIDE_SELL"), pm_trade(T+3, state="TRADE_STATE_CANCELED")]
        self.assertEqual([(p.side, p.price) for p in project(rows, source=PM, trades=True)],
                         [("yes", D(".42")), ("no", D(".58"))])

    def test_pm_delayed_print_and_first_book_beyond_tail(self):
        books = project([pm_book(T), pm_book(T+20), pm_book(T+40), pm_book(T+45)], source=PM)
        trades = project([pm_trade(T+21, timestamp=T+20), pm_trade(T+22), pm_trade(T+31), pm_trade(T+40)],
                         source=PM, trades=True)
        tape = l2.window_events(books+trades, windows_ns=[(T+10, T+20)], tail_ns=10)
        self.assertEqual([e.ts_recv_ns-T for e in tape], [0, 20, 21, 22, 40])
        result, = makers(tape, [request(source=PM, contract="P", price=D(".42"))])
        self.assertEqual(result.trade_ids, (str(T+22),))
        self.assertEqual(result.fills[0].qty, D(".20"))

    def test_linkage_identity_and_competing_orders(self):
        before = book(T+19, "yes", ".40", -1, snapshot=False)
        after = book(T+22, "yes", ".40", -1, snapshot=False)
        delayed = trade(T+21) | {"ts_venue": T+19}
        tape = project([*snapshot(T), before, after, *snapshot(T+25), *snapshot(T+50)])
        prints = project([delayed, trade(T+22), trade(T+22)], trades=True)
        order = request(require_link=True)
        arms = [order, replace(order, order_id="id2", scenario="alternate")]
        for result in makers(tape+prints, arms):
            self.assertEqual([f.ts_recv_ns for f in result.fills], [T+22])
        with self.assertRaises(ValueError):
            makers(tape+prints, [order, replace(order, order_id="competing", effective_entry_ns=T+30, deadline_ns=T+35)])
        with self.assertRaises(ValueError):
            list(l2.receipt_frames(tape + prints + [replace(prints[-1], qty=D(2))]))
        with self.assertRaises(ValueError):
            list(l2.receipt_frames(tape + prints + [replace(prints[-1], trade_id="ambiguous")]))
        with self.assertRaises(ValueError):
            list(l2.receipt_frames(tape + [tape[0]]))

    def test_variant_schedule_cannot_cancel_another_arm(self):
        base = request(entry=T+20, deadline=T+40, delay=0)
        other = request(order_id="other", scenario="other", decision_ns=T+25, entry=T+25,
                        deadline=T+40, delay=0)
        events = project([*snapshot(T), book(T+26, "yes", ".40", -1, snapshot=False), *snapshot(T+50)])
        events += project([trade(T+26)], trades=True)

        def first(orders, shared=()):
            frames = l2.receipt_frames(events, cuts_ns=shared)
            return list(l2.replay_makers(frames, orders, cancel_on=lambda o, f: f.ts_recv_ns >= T+25,
                                         max_book_age_ns=SECOND, stream_end_ns=T+50))[0]

        original = first([base])
        self.assertEqual((original.cancel_request_ns, len(original.fills)), (T+26, 1))
        self.assertEqual(first([base, other]), original)
        scheduled = first([base, other], [T+25])
        self.assertEqual((scheduled.cancel_request_ns, len(scheduled.fills)), (T+25, 0))

    def test_snapshot_conflict_and_wrong_contract_tail(self):
        rows = snapshot(T)+[book(T, "yes", ".40", 1)]
        with self.assertRaisesRegex(ValueError, "conflicting snapshot level"):
            list(l2.receipt_frames(project(rows, chunk=1)))
        initial, = l2.receipt_frames(project(snapshot(T)))
        other, = l2.receipt_frames(project(snapshot(T+5*SECOND, ticker="F")))
        with self.assertRaises(ValueError):
            list(l2.replay_makers([initial, other], [request()], cancel_on=lambda o, f: False,
                                  max_book_age_ns=SECOND, stream_end_ns=other.ts_recv_ns))
        with self.assertRaises(ValueError):
            l2.maker_markouts([replay.MakerFillEvent(T, D(".40"), D(1), False)],
                              [initial.mid_state, other.mid_state], side="yes",
                              stream_end_ns=other.ts_recv_ns, max_book_age_ns=6*SECOND)

    def test_markouts_ignore_deeper_receipt_before_venue_clock_catches_up(self):
        ms = SECOND // 1000
        fill = T+30*ms
        end = fill+5*SECOND
        order = request(decision_ns=T+10*ms, entry=T+20*ms, deadline=T+40*ms, qty=D(1))
        for receipt in (70, 100):
            rows = skew_book(receipt, venue_ms=100)
            for chunk in (1, 3, 64):
                tape = project(rows, chunk=chunk) + project([trade(fill)], trades=True, chunk=chunk)
                window = l2.window_events(tape, windows_ns=[(order.decision_ns, fill)], tail_ns=5*SECOND)
                for events in (tape, window):
                    with self.subTest(receipt=receipt, chunk=chunk, windowed=events is window):
                        result, = makers(events, [order])
                        self.assertEqual(result.fills, (replay.MakerFillEvent(fill, D(".41"), D(1), False),))
                        states = [f.mid_state for f in l2.receipt_frames(events) if f.rows]
                        marks = l2.maker_markouts(result.fills, states, side=order.side,
                                                  stream_end_ns=end, max_book_age_ns=6*SECOND)
                        self.assertEqual(marks.coverage_counts, {k: (1, 1) for k in HORIZONS})
                        self.assertEqual(marks.markouts_cents, {k: D(-5) for k in HORIZONS})
                        self.assertEqual(marks.check_ceilings(), (True, []))

    def test_markout_asof_continuity_symmetry_and_stream_end(self):
        fill = replay.MakerFillEvent(T, D(".40"), D("1.25"), False)

        def state(t, mid=".45", generation=1):
            return l2.MidState(KALSHI, "K", t, None, generation, D(mid) if mid else None)

        def marks(states, side="yes", age=6*SECOND):
            return l2.maker_markouts([fill], states, side=side, stream_end_ns=states[-1].ts_recv_ns,
                                      max_book_age_ns=age)

        for label, h in HORIZONS.items():
            target = T+h
            states = [state(T), state(target-1)]
            self.assertEqual(marks(states).coverage_counts[label], (0, 1))
            states.append(state(target, ".55"))
            self.assertEqual(marks(states).coverage_counts[label], (1, 1))
            states.append(state(target+1, ".50"))
            self.assertEqual(marks(states).markouts_cents[label], D("-15"))
            self.assertEqual(marks(states, "no").markouts_cents[label], D("-5"))
            for invalid in [[state(T), state(target, None)],
                            [state(T), state(target-1, None), state(target)],
                            [state(T), state(target-1, generation=2), state(target, generation=2)]]:
                self.assertEqual(marks(invalid).coverage_counts[label], (0, 1))
            self.assertEqual(marks([state(T), state(target+1)], age=h-1).coverage_counts[label], (0, 1))

    def test_coverage_all_fills_and_stricter_gates(self):
        end = T+6*SECOND
        states = [l2.MidState(KALSHI, "K", t, None, 1, D(".45")) for t in (T, end)]
        for observed, total, passes in [(0, 1, False), (3, 4, False), (4, 5, True)]:
            fills = [replay.MakerFillEvent(T+i if i < observed else end, D(".40"),
                                           D(1 if i < observed else 50), False) for i in range(total)]
            result = l2.maker_markouts(fills, states, side="yes", stream_end_ns=end, max_book_age_ns=6*SECOND)
            self.assertEqual(result.coverage_counts, {k: (observed, total) for k in HORIZONS})
            if not observed:
                self.assertFalse(result.markouts_usd)
            kwargs = dict(coverage_counts=result.coverage_counts)
            self.assertEqual(fees.check_markout_ceilings(result.markouts_usd, **kwargs)[0], passes)
            self.assertFalse(fees.check_markout_ceilings(result.markouts_usd, min_coverage_frac=.95, **kwargs)[0])
            self.assertLess(result.observed_qty["5s"], sum(f.qty for f in fills)*D(".80"))
            self.assertEqual(result.check_ceilings()[0], passes)
            self.assertFalse(result.check_ceilings(min_qty_fraction=D(".80"))[0])


CLIPS = (1, 2, 4, 8, 12, 16)
PM_ROWS_PER_DAY = 60
ASOS = "iem_asos_1m"


def benchmark_fixture(hub, source):
    def write(path, rows):
        path.parent.mkdir(parents=True, exist_ok=True)
        pq.write_table(arrow(rows, source), path)

    root = hub / source
    if source == PM:
        lo, hi = BOUNDS[PM]
        for day in range(20):
            start = lo + day * DAY + HOUR
            rows = [pm_book(
                start + i * SECOND,
                bid_prices=[float(D(".42") - D(".01") * k) for k in range(10)],
                offer_prices=[float(D(".4601") + D(".01") * k) for k in range(10)],
                bid_sizes=[float(D("1.05") + k) for k in range(10)],
                offer_sizes=[float(D("1.03") + k + D(".01") * i) for k in range(10)],
            ) for i in range(PM_ROWS_PER_DAY)]
            write(root / f"l2/date=2026-11-{day+11}/depth.parquet", rows)
        close = hi - 2 * HOUR
        market = dict(staging._market("P"), ts_recv=lo + SECOND, open_ts=lo, close_ts=close, is_combo=False)
        del market["fee_type"], market["fee_multiplier"]
        settlement = dict(staging._settlement("P"), close_ts=close, settlement_ts=hi-HOUR, ts_recv=hi-HOUR)
        for table, row in (("markets", market), ("settlements", settlement)):
            row["market_slug"] = row.pop("ticker")
            staging._parquet(root / table / f"{table}.parquet", [row])
        return dict(venue="polymarket_us", mode="taker", contracts=["P"], min_days=20, min_days_per_half=10,
                    windows=[dict(start_ns=lo + HOUR, end_ns=close)])

    weather = hub / "weather_free"
    staging._weather(weather)
    staging._parquet(weather / ASOS / "2026-11/minutes.parquet", [
        dict(station=station, obs_utc=f"2026-11-18 14:{minute:02}", temp_f=60.25 + minute,
             received_ns=staging.DECISION + minute * MINUTE + SECOND, receipt_verified=True,
             revision_id=f"{station}-{minute}")
        for station in staging.STATIONS for minute in range(9)
    ])
    cuts = [staging.DECISION + i * MINUTE for i in range(5, 10)]
    windows, needs = [], []
    for cut in cuts:
        windows.append(dict(start_ns=cut-2*MINUTE, end_ns=cut+2*MINUTE))
        needs.append(dict(staging.FORECAST, decision_ns=cut))
        for station, offset in zip(staging.STATIONS, (-360, -480), strict=True):
            needs.append(dict(source=ASOS, variable="temp_f", stations=[station], decision_ns=cut,
                              observation_end_ns=cut-MINUTE, climate_date="2026-11-18",
                              standard_utc_offset_minutes=offset))

    series = ["KXMDW", "KXSEA"]
    contracts = [f"{name}-26NOV18" for name in series]
    for table in ("book_l2", "trades"):
        staging._other_series(root, table)
    for name, contract in zip(series, contracts, strict=True):
        start = windows[0]["start_ns"]
        rows, prints = snapshot(start, ticker=contract), []
        for i in range(1, 960):
            t = start + i * SECOND // 2
            rows.append(book(t, "yes", ".40", 1 if i%2 else -1, snapshot=False, seq=i+1, ticker=contract))
            if i%4 == 0:
                prints.append(trade(t, ticker=contract))
        for table, records in (("book_l2", rows), ("trades", prints)):
            write(root / table / f"series={name}/date=2026-11-18/{contract}.parquet", records)
    staging._parquet(root / "markets/markets.parquet", [staging._market(c) for c in contracts])
    staging._parquet(root / "settlements/settlements.parquet", [staging._settlement(c) for c in contracts])
    return dict(venue="kalshi", mode="maker", contracts=contracts, series=series, windows=windows, weather=needs)


def resources(before):
    return dict({k: n-before[k] for k, n in staging._io_counts().items()},
                peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


def report_metrics(sample):
    return {k.replace("_ns", "_ms"): round(v / 1e6, 3) if k.endswith("_ns") else v for k, v in sample.items()}


def report_runs(runs):
    cold, warm = runs["cold"], runs["warm"]
    median = report_metrics({k: statistics.median(s[k] for s in warm) for k in cold})
    return dict(startup_ms=round(runs["startup_ns"]/1e6, 3),
                max_manifest_ms=round(max(s["manifest_ns"] for s in [cold, *warm])/1e6, 3),
                **{k: [v, median[k]] for k, v in report_metrics(cold).items()})


def publish_benchmark(config, batch, source):
    """Time the real publisher. Each dataset's coverage facts precede its manifest entry."""
    with unittest.mock.patch.object(sys, "path", [str(staging.PRODUCER.parent), *sys.path]):
        import hub_stage

    times = dict(metadata_ns=0, footer_ns=0, manifest_build_ns=0)
    last_entry = manifest_written = 0

    def timed(fn, key):
        def measure(*args, **kwargs):
            nonlocal last_entry, manifest_written
            begin = perf_counter_ns()
            result = fn(*args, **kwargs)
            end = perf_counter_ns()
            if key == "write":
                if args[0].name == "preflight_manifest.json":
                    times["manifest_build_ns"] += end - last_entry
                    manifest_written = end
            else:
                times[key] += end - begin
                if key == "manifest_build_ns":
                    last_entry = end
            return result
        return measure

    datasets = [source, "weather_free"] if source == KALSHI else [source]
    with ExitStack() as stack:
        for obj, name, key in ((hub_stage, "_filter_metadata_parquet", "metadata_ns"),
                               (hub_stage, "_parquet_footer_info", "footer_ns"),
                               (hub_stage, "_build_preflight_dataset_entry", "manifest_build_ns"),
                               (Path, "write_bytes", "write")):
            stack.enter_context(unittest.mock.patch.object(obj, name, timed(getattr(obj, name), key)))
        before = staging._io_counts()
        start = perf_counter_ns()
        hub_stage.build_batch(batch_id=batch.name, manifest_path=config, batches_root=batch.parent,
                              stages=["dev_train"], datasets_filter=datasets)
        end = perf_counter_ns()
    if not start < last_entry < manifest_written < end:
        raise AssertionError("Manifest construction was not measured")
    validation = perf_counter_ns()
    sha = json.loads((batch / "MANIFEST.json").read_bytes())["stages"]["dev_train"]["preflight_sha256"]
    raw = (batch / "dev_train/preflight_manifest.json").read_bytes()
    if hashlib.sha256(raw).hexdigest() != sha:
        raise AssertionError("Publisher receipt does not match the staged manifest")
    doc = preflight.load_preflight_manifest(batch, dataset_config=json.loads(config.read_bytes()))
    finish = perf_counter_ns()
    return dict(times, **resources(before), publication_ns=end-manifest_written, validation_ns=finish-validation,
                staging_ns=finish-start, preflight_sha256=sha,
                rows=sum(t["rows"] for d in doc["datasets"].values() for t in d["tables"].values()),
                temporary_bytes=sum(p.stat().st_size for p in batch.rglob("*") if p.is_file() and p.stat().st_nlink == 1))


def aligned_weather(ctx, req):
    with ctx.connect_duckdb() as con:
        def read(source):
            batches = ctx._batches(con, "weather_free", source, wx.weather_columns(source, "temp_f"),
                                   optional_columns=wx.optional_weather_columns(source))
            return preflight._project_rows(batches, "station", staging.STATIONS)

        forecasts = [wx.normalize_forecast(r, source=HRRR, variable="temp_f") for r in read(HRRR)]
        observations = list(map(wx.normalize_asos, read(ASOS)))
    aligned = []
    for need in req.weather:
        for station in need.stations:
            if need.source == HRRR:
                selected = wx.forecast_asof(
                    forecasts, station=station, model=need.model, variable=need.variable,
                    decision_ns=need.decision_ns, expiry_ns=need.expiry_ns,
                    targets_ns=[need.last_issue_ns + lead for lead in need.required_leads_ns],
                )
            else:
                start, _ = wx.climate_day_bounds(
                    date.fromisoformat(need.climate_date), standard_utc_offset_minutes=need.standard_utc_offset_minutes)
                selected = wx.asos_window_5m(observations, station=station, climate_start_ns=start,
                                             observation_end_ns=need.observation_end_ns, decision_ns=need.decision_ns)
            if selected is None:
                raise AssertionError((need, station))
            aligned.append((station, need.decision_ns, asdict(selected)))
    return aligned


def prepare(ctx, req):
    frames = {}
    for contract in req.contracts:
        tape = ctx.replay_events(requirements=req, contract=contract, tail_ns=0)
        frames[contract] = list(l2.receipt_frames(tape))
    return frames, aligned_weather(ctx, req) if req.weather else []


def screen(req, frames, clip):
    if req.dataset == PM:
        walks = []
        for f in frames["P"]:
            if f.eligible(f.ts_recv_ns, SECOND):
                result = f.book.walk_taker("yes", clip)
                if not result.complete:
                    raise AssertionError("Missing fractional depth")
                walks.append((f.contract, f.ts_recv_ns, f.ts_venue_ns, asdict(result)))
        return walks
    results = []
    for contract, tape in frames.items():
        orders = [l2.MakerRequest(str(t), str(clip), KALSHI, contract, "yes", D(".40"), D(clip),
                                  t, t + SECOND, SECOND // 10, t + 30*SECOND)
                  for t in (w.decision_ns for w in req.weather if w.source == HRRR)]
        results.extend(l2.replay_makers(tape, orders, cancel_on=lambda *_: False,
                                       max_book_age_ns=SECOND, stream_end_ns=tape[-1].ts_recv_ns))
    if any(r.refusal or not r.fills for r in results):
        raise AssertionError("Missing linked maker fills")
    return [asdict(result) for result in results]


def benchmark_process(shared):
    batch = Path(os.environ["PM_MARKET_DATA_BATCH"])
    read_batches = preflight.BatchContext._batches
    rows = 0

    def counted(*args, **kwargs):
        nonlocal rows
        for block in read_batches(*args, **kwargs):
            rows += len(block)
            yield block

    print("ready", flush=True)
    for line in sys.stdin:
        before = staging._io_counts()
        start = perf_counter_ns()
        req = preflight.AssignmentRequirements.from_dict(json.loads(line))
        identity = dict(approved_batch_id=req.batch_id, expected_preflight_sha256=req.preflight_sha256)
        begin = perf_counter_ns()
        checks = [preflight.check_preflight(
            batch, dataset=req.dataset, tables=["book_l2", "trades"] if req.weather else ["l2"],
            series=req.series, min_days=req.min_days, require_markets=True,
            require_official_settlement=True, require_maker_replay=req.mode == "maker",
        )]
        if req.weather:
            checks.append(preflight.check_preflight(batch, dataset="weather_free", tables=[ASOS, HRRR]))
        manifest = perf_counter_ns()-begin
        for result in checks:
            if not result.passed:
                raise AssertionError(result.reasons)
        with unittest.mock.patch.object(preflight.BatchContext, "_batches", counted):
            rows = 0
            output, screen_ns = [], 0
            begin = perf_counter_ns()
            ctx = preflight.BatchContext(batch, **identity)
            prep_ns = perf_counter_ns()-begin
            for clip in CLIPS:
                if not shared or clip == CLIPS[0]:
                    begin = perf_counter_ns()
                    frames, aligned = prepare(ctx, req)
                    prep_ns += perf_counter_ns()-begin
                begin = perf_counter_ns()
                active = screen(req, frames, clip)
                output.append((clip, active, aligned))
                if len(active) != (10 if req.weather else 20*PM_ROWS_PER_DAY):
                    raise AssertionError("Incomplete screen")
                screen_ns += perf_counter_ns()-begin
            checked_prep_ns = perf_counter_ns()-start-screen_ns
            digest = hashlib.sha256(canonical(output)).hexdigest()
            worker_ns = perf_counter_ns()-start
            # Measure assignment rows separately. The host already timed the real sandbox check.
            replay_rows, rows = rows, 0
            begin = perf_counter_ns()
            assignment = preflight.check_assignment(batch, **identity, requirements=req)
            assignment_ns = perf_counter_ns()-begin
            if not assignment.passed:
                raise AssertionError(assignment.reasons)
        print(json.dumps(dict(
            manifest_ns=manifest, assignment_ns=assignment_ns, prep_ns=prep_ns, screen_ns=screen_ns,
            worker_ns=worker_ns, checked_prep_ns=checked_prep_ns, output_sha256=digest,
            assignment_sha256=req.assignment_sha256,
            assignment_rows=rows, replay_rows=replay_rows, **resources(before),
        )), flush=True)


class Performance(staging._SyntheticHarness):
    def test_cold_and_five_warm_repetitions(self):
        # Load the copied harness so the host and its sandbox read the same synthetic config.
        with unittest.mock.patch.object(sys, "path", [str(self.harness), *sys.path]):
            from src.pm_harness import preflight as host

        script = shutil.copy2(HERE, self.sandbox.parent)
        workloads = {}
        for source in (KALSHI, PM):
            with self.subTest(source=source):
                batch = self.hub / "batches" / f"benchmark-{source}"
                start = perf_counter_ns()
                inputs = benchmark_fixture(self.hub, source)
                fixture = hashlib.sha256(canonical((inputs, CLIPS)))
                for name in ([source, "weather_free"] if source == KALSHI else [source]):
                    for path in sorted((self.hub / name).rglob("*.parquet")):
                        fixture.update(canonical(str(path.relative_to(self.hub))))
                        fixture.update(hashlib.sha256(path.read_bytes()).digest())
                fixture_ns = perf_counter_ns()-start
                stage = publish_benchmark(self.config, batch, source)
                req = dict(inputs, dataset=source, batch_id=batch.name, preflight_sha256=stage["preflight_sha256"],
                           trial_id="synthetic", pack_id="benchmark", screen_stage="full_pack")
                assignment = self.root / f"{source}.json"
                assignment.write_bytes(canonical(req))
                workloads[source] = batch, fixture, fixture_ns, stage, req, assignment

        def measure(source):
            with ExitStack() as stack:
                batch, fixture, fixture_ns, stage, req, assignment = workloads[source]
                identity = {k: req[k] for k in ("trial_id", "pack_id", "venue", "screen_stage")}
                workers, results, digests = {}, {}, set()
                for mode in ("repeated", "shared"):
                    start = perf_counter_ns()
                    worker = stack.enter_context(subprocess.Popen(
                        ["bash", self.sandbox, "--mode=build", "--stage=dev_train", "--batch", batch.name,
                         "--", "python", "-B", script, mode], env=self.env, text=True,
                        stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                    ))
                    self.assertEqual(worker.stdout.readline().strip(), "ready")
                    workers[mode] = worker
                    results[mode] = dict(startup_ns=perf_counter_ns()-start, cold=None, warm=[])

                for i in range(6):
                    for mode in (reversed(workers) if i%2 else workers):
                        start = perf_counter_ns()
                        verified = host.verify_assignment(batch, assignment, **identity)
                        verify_ns = perf_counter_ns()-start
                        self.assertTrue(verified.passed, verified.reasons)
                        self.assertEqual(verified.assignment_sha256, staging._digest(req))
                        worker = workers[mode]
                        print(json.dumps(req), file=worker.stdin, flush=True)
                        sample = json.loads(worker.stdout.readline())
                        self.assertEqual(sample.pop("assignment_sha256"), verified.assignment_sha256)
                        digests.add(sample.pop("output_sha256"))
                        # Charge the immutable publication and a fresh verification to each arm.
                        sample["verify_assignment_ns"] = verify_ns
                        base = stage["staging_ns"] + verify_ns + (0 if i else results[mode]["startup_ns"])
                        sample["staging_prep_ns"] = base + sample.pop("checked_prep_ns")
                        sample["total_ns"] = base + sample["worker_ns"]
                        if mode == "repeated":
                            for phase in ("staging_prep", "total"):
                                sample[f"{phase}_ex_assignment_ns"] = sample[f"{phase}_ns"] - verify_ns
                        if i:
                            results[mode]["warm"].append(sample)
                        else:
                            results[mode]["cold"] = sample
                for worker in workers.values():
                    worker.stdin.close()
                    self.assertEqual(worker.wait(), 0)
                self.assertEqual(len(digests), 1)
                print(json.dumps(dict(
                    synthetic=source, clips=CLIPS, input_sha256=fixture.hexdigest(), fixture_ms=round(fixture_ns/1e6, 3),
                    assignment_sha256=staging._digest(req), output_sha256=digests.pop(), publication=report_metrics(stage),
                    cache="OS caches untouched", pairs=["cold", "median of 5 warm"],
                    repeated=report_runs(results["repeated"]), shared=report_runs(results["shared"]),
                ), separators=(",", ":")), flush=True)
                self.assertLess(stage["manifest_build_ns"] + stage["validation_ns"], 5*SECOND)
                shared = results["shared"]["cold"]
                self.assertGreater(min(shared["assignment_rows"], shared["replay_rows"]), 0)
                for mode, runs in results.items():
                    passes = 1 if mode == "shared" else len(CLIPS)
                    for sample in [runs["cold"], *runs["warm"]]:
                        self.assertEqual(sample["assignment_rows"], shared["assignment_rows"])
                        self.assertEqual(sample["replay_rows"], passes * shared["replay_rows"])
                        self.assertLess(sample["manifest_ns"], SECOND//10)
                # Give repeated preparation the stronger baseline without assignment overhead.
                for phase in ("prep", "staging_prep", "total"):
                    key = "prep_ns" if phase == "prep" else f"{phase}_ex_assignment_ns"
                    candidate = statistics.median(s[f"{phase}_ns"] for s in results["shared"]["warm"])
                    baseline = statistics.median(s[key] for s in results["repeated"]["warm"])
                    self.assertLess(candidate, baseline, phase)

        # Alternate the two arms within a venue. The two synthetic batches are independent.
        with ThreadPoolExecutor(max_workers=2) as pool:
            list(pool.map(measure, workloads))


if __name__ == "__main__":
    if sys.argv[1:] in (["shared"], ["repeated"]):
        benchmark_process(sys.argv[1] == "shared")
    else:
        unittest.main()
