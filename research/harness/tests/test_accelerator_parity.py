"""Mandatory host parity. Only synthetic inputs, including all positive receipt evidence."""
from __future__ import annotations

from contextlib import ExitStack
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal as D
import hashlib
import json
from pathlib import Path
import resource
import statistics
import subprocess
import sys
from time import perf_counter_ns
import unittest

import duckdb
import pyarrow as pa
import pyarrow.parquet as pq

from pm_harness import l2_stream as l2, replay, venue_physics as fees, weather as wx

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
                            entry, delay, deadline, include_entry=True, require_link=False)
    return replace(order, **changes)


def makers(events, orders, *, age=6*SECOND, cancel_on=lambda order, frame: False):
    cuts = sorted({cut for o in orders for cut in (o.decision_ns, o.effective_entry_ns, o.deadline_ns)})
    frames = list(l2.receipt_frames(events, cuts_ns=cuts))
    end = max(f.ts_recv_ns for f in frames if f.rows)
    return list(l2.replay_makers(frames, orders, cancel_on=cancel_on, max_book_age_ns=age, stream_end_ns=end))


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
    ]
    for h in HORIZONS.values():
        rows += [book(T+h+17, "yes", ".41", 2, snapshot=False),
                 book(T+h+19, "yes", ".41", -2, snapshot=False)]
    rows += [book(T, "yes", ".05", 1, ticker="F"), book(T, "no", ".90", 1, ticker="F"),
             book(T, "no", ".80", 1, ticker="F"), book(T, "no", ".70", 2, ticker="F")]
    trades = [
        trade(T+14), trade(T+15), trade(T+16), trade(T+16, 3, ".45", taker="yes"),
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
        ("through", "yes", ".40", 10, 15, 6*SECOND, False),
        ("no", "no", ".55", 10, 15, 6*SECOND, True),
        ("post", "yes", ".45", 10, 15, 6*SECOND, True),
        ("stale", "yes", ".40", 12, 15, 2, True),
        ("arrival", "yes", ".40", 5, 6, 6*SECOND, True),
        *[(f"refuse-{k}", "yes", ".40", k, 15, 6*SECOND, True) for k in (1, 2, 3, 4, 6, 7, 8, 9)],
    ]:
        orders.append(dict(order_id=name, ticker="K", side=side, price=D(price),
                           qty=D({"limited": "1.5", "filled-before-cancel": ".25"}.get(name, "3.25")),
                           decision_ns=T+decision, entry_ns=T+entry, deadline_ns=T+18, delay_ns=2,
                           age_ns=age, inclusive=inclusive))
    pm_books = [pm_book(T), pm_book(T+1, state="MARKET_STATE_CLOSED"), pm_book(T+2, timestamp=T),
                pm_book(T+3, offer_prices=[D(".50"), D(".51")], offer_sizes=[D(120), D(3)])]
    pm_prints = [pm_trade(T), pm_trade(T), pm_trade(T+1, state="TRADE_STATE_CANCELED"),
                 pm_trade(T+2, maker_side="ORDER_SIDE_SELL", taker_side="ORDER_SIDE_BUY"),
                 pm_trade(T+3, maker_side="ORDER_SIDE_SELL")]
    return dict(book=[dict(ordinal=i, **row) for i, row in enumerate(rows)],
                trades=[dict(ordinal=i, **row) for i, row in enumerate(trades)], orders=orders,
                pm_books=[dict(ordinal=i, **row) for i, row in enumerate(pm_books)],
                pm_trades=[dict(ordinal=i, **row) for i, row in enumerate(pm_prints)],
                pm_orders=[dict(market_slug="P", local_timestamp=t, target=D(q))
                           for t, q in [(T, "2.75"), (T+3, "121.25")]],
                walk=[dict(ticker="F", ts_recv=T, qty=2, payout_cents=100)])


def weather_inputs():
    cuts, forecasts, targets, observations, reports = [], [], [], [], []
    for src, model, var in [(HRRR, "HRRR", "temp_f"), (MOS, "LAV", "tmp"), (NBM, "NBM", "txn_mean_f")]:
        for lead in ([24] if src == NBM else [20, 21]):
            targets.append(dict(source=src, model=model, variable=var, target_ns=T+lead*HOUR))
    for i in range(7):
        slot = T+(8+i)*HOUR
        if i < 5:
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
            # Missing last lead of a new run must not cause a mixed-vintage selection.
            late = target["source"] == HRRR and k == 1 and i % 2
            pub = slot + (20 if late else 0)*SECOND
            revision = f"{i*10+k:032x}"
            forecasts.append(dict(**target, station="ORD", runtime_ns=slot-HOUR, revision=revision,
                                  forecast=D(40+i+k), published_ns=pub, received_ns=pub+1,
                                  publication_verified=True, receipt_verified=True,
                                  etag=revision if target["source"] == NBM else None, is_multipart=False))
    return dict(cuts=cuts, forecasts=forecasts, targets=targets, asos=observations, cli=reports)


def forecast(row):
    return wx.ForecastRow(row["source"], row["station"], row["model"], row["variable"],
                          row["runtime_ns"], row["target_ns"], row["target_ns"]-row["runtime_ns"],
                          row["revision"], row["forecast"], row["published_ns"], row["publication_verified"],
                          row["received_ns"], row["receipt_verified"], etag=row["etag"],
                          is_multipart=row["is_multipart"], climate_date=DAY0 if row["etag"] else None,
                          is_high=True if row["etag"] else None)


def features(raw):
    rows = [forecast(r) for r in raw["forecasts"]]
    obs = [wx.AsosObservation(r["station"], r["valid_ns"], r["temp_f"], r["received_ns"],
                               r["verified"], r["revision"]) for r in raw["asos"]]
    cli = [wx.CliReport(r["station"], r["climate_date"], "high_f", r["high_f"], r["product_id"],
                        r["published_ns"], r["verified"], r["received_ns"], r["verified"]) for r in raw["cli"]]
    calendar, averages, vintages, reports = [], [], [], []
    for cut in raw["cuts"]:
        t, station = cut["decision_ns"], cut["station"]
        start, end = wx.climate_day_bounds(cut["climate_date"], standard_utc_offset_minutes=cut["offset_minutes"])
        calendar.append((t, start, end))
        mean = wx.trailing_asos_5m(obs, station=station, climate_start_ns=start,
                                   observation_end_ns=cut["observation_ns"], decision_ns=t)
        averages.append((t, mean))
        report = wx.cli_asof(cli, station=station, climate_date=cut["report_date"], variable="high_f", decision_ns=t)
        reports.append((t, report.product_id, report.published_ns, report.received_ns, report.value))
        for model, var in sorted({(r["model"], r["variable"]) for r in raw["targets"]}):
            targets = [r["target_ns"] for r in raw["targets"] if r["model"] == model]
            vintage = wx.forecast_asof(rows, station=station, model=model, variable=var, decision_ns=t,
                                       targets_ns=targets, expiry_ns=cut["expiry_ns"])
            for r in vintage.rows:
                vintages.append((t, r.source, r.station, r.model, r.variable, vintage.runtime_ns,
                                 r.target_ns, r.revision, r.published_ns, r.received_ns, r.value))
    return dict(calendar=calendar, averages=averages, vintages=vintages, reports=reports)


def canonical(obj):
    return json.dumps(obj, sort_keys=True, separators=(",", ":"), default=str).encode()


class OracleParity(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.market, cls.weather = market_inputs(), weather_inputs()
        cls.db = duckdb.connect(config={"threads": 1})
        cls.addClassCleanup(cls.db.close)
        for name, rows in (cls.market | cls.weather).items():
            cls.db.register("raw_"+name, pa.Table.from_pylist(rows))
        cls.db.execute((HERE.parent / "fixtures" / "accelerator_oracle.sql").read_text())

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
                                         p.trade_id, p.side, p.price, p.qty) for f in frames for p in f.prints])
                decisions, fills, markouts = [], [], []
                for r in self.market["orders"]:
                    name = r["order_id"]
                    order = request(order_id=name, side=r["side"], price=r["price"], qty=r["qty"],
                                    decision_ns=r["decision_ns"], entry=r["entry_ns"], deadline=r["deadline_ns"],
                                    delay=r["delay_ns"], include_entry=r["inclusive"])
                    result, = makers(tape, [order], age=r["age_ns"])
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

    def test_weather(self):
        for name, rows in features(self.weather).items():
            self.compare(name, rows)

    def test_pm_snapshots_prints_fractional_walk_and_even_rounding(self):
        orders = {r["local_timestamp"]: r["target"] for r in self.market["pm_orders"]}
        for chunk in (1, 2, 64):
            events = project(self.market["pm_books"], source=PM, chunk=chunk)
            events += project(self.market["pm_trades"], source=PM, trades=True, chunk=chunk)
            levels, prints, walks = [], [], []
            for f in l2.receipt_frames(events):
                prints.extend((p.contract, p.ts_recv_ns, p.ts_venue_ns, p.source_ordinal,
                               p.trade_id, p.side, p.price, p.qty) for p in f.prints)
                if not f.rows:
                    continue
                for side, ladder in (("yes", f.book.yes_bids), ("no", f.book.no_bids)):
                    levels.extend((f.contract, f.ts_recv_ns, f.ts_venue_ns, f.rows[-1].source_ordinal,
                                   side, p, q) for p, q in ladder.items())
                if f.ts_recv_ns in orders:
                    walk = f.book.walk_taker("yes", orders[f.ts_recv_ns], fee_fn=fees.polymarket_us_fee)
                    self.assertTrue(walk.complete)
                    walks.extend((f.contract, f.ts_recv_ns, p*100, q*100, fees.polymarket_us_fee(q, p)*100)
                                 for p, q in walk.fills)
            self.compare("pm_levels", levels)
            self.compare("pm_prints", prints)
            self.compare("pm_walk", walks)


class WeatherCausality(unittest.TestCase):
    def test_every_active_prefix_resists_future_information(self):
        raw = weather_inputs()
        baseline = features(raw)
        self.assertGreaterEqual(len({t for t, mean in baseline["averages"] if mean is not None}), 5)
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
        self.assertIsNone(wx.cli_asof([cli], station="ORD", climate_date=DAY0, variable="high_f", decision_ns=T+DAY))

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
        for bad in [obs[:-1], obs[:-1]+obs[:1], [*obs, replace(obs[-1], temp_f=D(88))],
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
            result, = makers(tape, [request(entry=T+entry, deadline=T+deadline, delay=delay)])
            self.assertEqual(list(result.fills), fifo.fills)
            self.assertEqual([(f.ts_recv_ns-T, f.in_cancel_race) for f in result.fills], expected)
        strict, = makers(tape, [request(include_entry=False)])
        self.assertEqual([f.ts_recv_ns-T for f in strict.fills], [21, 29, 30])
        early, = makers(tape, [request(entry=T+15, deadline=T+30, delay=0)],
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
        events = project(snapshot(T)+snapshot(T+50))+project([trade(T+26, price=".41")], trades=True)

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


def benchmark_fixture(source):
    """Freeze one in-memory Parquet fixture. No hub inputs or filesystem cache flushing."""
    weather, partitions = [], []
    if source == KALSHI:
        for station in ("ORD", "MDW"):
            inputs = weather_inputs()
            for group in ("forecasts", "asos", "cli", "cuts"):
                for row in inputs[group]:
                    row["station"] = station
            weather.append(inputs)
            cuts = [c["decision_ns"] for c in inputs["cuts"]]
            rows, prints, windows = [], [], []
            for cut in cuts:
                start = cut-120*SECOND
                rows.extend(snapshot(start, ticker=station))
                for i in range(1, 241):
                    t = start+i*SECOND
                    rows.append(book(t, "yes", ".40", ".01" if i%2 else "-.01",
                                     snapshot=False, seq=i+1, ticker=station))
                    if i%10 == 0:
                        prints.append(trade(t, ticker=station))
                windows.extend([(start, cut+SECOND), (cut, cut+120*SECOND)])
            partitions.append((station, windows, cuts, rows, prints))
    else:
        rows, windows, cuts = [], [], []
        for day in range(20):
            start = BOUNDS[PM][0]+day*DAY+HOUR
            windows.append((start, start+39*SECOND))
            for i in range(40):
                t = start+i*SECOND
                cuts.append(t)
                rows.append(pm_book(t, bid_prices=[D(".42")-D(".01")*k for k in range(10)],
                                    offer_prices=[D(".46")+D(".01")*k for k in range(10)],
                                    bid_sizes=[D("1.05")+k for k in range(10)],
                                    offer_sizes=[D("1.03")+k+D(".01")*i for k in range(10)]))
        partitions.append(("P", windows, cuts, rows, []))

    assignment = hashlib.sha256(canonical((source, CLIPS, weather)))
    frozen = []
    row_count, byte_count = 0, len(canonical(weather)) if weather else 0
    for contract, windows, cuts, rows, prints in partitions:
        assignment.update(canonical((contract, windows, cuts)))
        buffers = []
        for records in (rows, prints):
            if records:
                sink = pa.BufferOutputStream()
                pq.write_table(arrow(records, source), sink)
                data = sink.getvalue()
                assignment.update(data)
                buffers.append(data)
                row_count += len(records)
                byte_count += len(data)
        frozen.append((contract, windows, cuts, buffers))
    row_count += sum(len(inputs[k]) for inputs in weather for k in ("forecasts", "cli", "asos"))
    return frozen, weather, dict(input_sha256=assignment.hexdigest(), rows=row_count, bytes=byte_count)


def prepare(source, frozen, weather):
    selected = []
    for contract, windows, cuts, buffers in frozen:
        events = []
        for i, data in enumerate(buffers):
            batches = pq.ParquetFile(pa.BufferReader(data)).iter_batches(use_threads=False)
            events.extend(l2.project_events(batches, dataset=source, trades=bool(i),
                                             bounds_ns=BOUNDS[source], contracts={contract}))
        tape = l2.window_events(events, windows_ns=windows, tail_ns=0)
        cut_set = set(cuts)
        for frame in l2.receipt_frames(tape, cuts_ns=cuts):
            if frame.ts_recv_ns in cut_set and frame.eligible(frame.ts_recv_ns, SECOND):
                selected.append(frame)
    return selected, [features(inputs) for inputs in weather]


def benchmark_process(source, shared):
    print("ready", flush=True)
    frozen, weather, info = benchmark_fixture(source)
    print(json.dumps(info), flush=True)
    for _ in sys.stdin:
        start = perf_counter_ns()
        output, prep, screen = [], 0, 0
        for clip in CLIPS:
            if not shared or clip == CLIPS[0]:
                begin = perf_counter_ns()
                frames, aligned = prepare(source, frozen, weather)
                prep += perf_counter_ns()-begin
            begin = perf_counter_ns()
            walks = [(f.contract, f.ts_recv_ns, tuple(p.trade_id for p in f.prints),
                      f.book.walk_taker("yes", clip).fills) for f in frames]
            output.append((clip, walks, aligned))
            screen += perf_counter_ns()-begin
        digest = hashlib.sha256(canonical(output)).hexdigest()
        print(json.dumps(dict(prep_ns=prep, screen_ns=screen, total_ns=perf_counter_ns()-start,
                              output_sha256=digest, active=len(frames),
                              peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)), flush=True)


class Performance(unittest.TestCase):
    def test_cold_and_five_warm_repetitions(self):
        for source in (KALSHI, PM):
            with self.subTest(source=source), ExitStack() as stack:
                workers, inputs, results = {}, [], {}
                for mode in ("repeated", "shared"):
                    start = perf_counter_ns()
                    worker = stack.enter_context(subprocess.Popen(
                        ["bash", str(HERE.parents[1] / "scripts" / "sandbox.sh"), "--mode=build",
                         "--stage=dev_train", "--", "python", "-B", str(HERE), source, mode],
                        text=True, stdin=subprocess.PIPE, stdout=subprocess.PIPE,
                    ))
                    self.assertEqual(worker.stdout.readline().strip(), "ready")
                    ready = perf_counter_ns()
                    info = json.loads(worker.stdout.readline())
                    inputs.append(info)
                    passes = 1 if mode == "shared" else len(CLIPS)
                    workers[mode] = worker
                    results[mode] = dict(startup_ns=ready-start, fixture_ns=perf_counter_ns()-ready,
                                         rows_processed=info["rows"]*passes, logical_input_bytes=info["bytes"]*passes,
                                         cold=None, warm=[])
                self.assertEqual(inputs[0], inputs[1])
                digests = set()
                for i in range(6):
                    for mode in (reversed(workers) if i%2 else workers):
                        worker = workers[mode]
                        print("run", file=worker.stdin, flush=True)
                        sample = json.loads(worker.stdout.readline())
                        self.assertEqual(sample.pop("active"), 10 if source == KALSHI else 800)
                        digests.add(sample.pop("output_sha256"))
                        if i:
                            results[mode]["warm"].append(sample)
                        else:
                            results[mode]["cold"] = sample
                for worker in workers.values():
                    worker.stdin.close()
                    self.assertEqual(worker.wait(), 0)
                self.assertEqual(len(digests), 1)
                print(json.dumps(dict(synthetic=source, clips=CLIPS, input=inputs[0], output_sha256=digests.pop(),
                                      cache="memory, OS caches untouched", temporary_data_bytes=0, results=results)))
                for phase in ("prep_ns", "total_ns"):
                    shared, repeated = (statistics.median(r[phase] for r in results[m]["warm"])
                                        for m in ("shared", "repeated"))
                    self.assertLess(shared, repeated)


if __name__ == "__main__":
    if len(sys.argv) == 3 and sys.argv[1] in BOUNDS:
        benchmark_process(sys.argv[1], sys.argv[2] == "shared")
    else:
        unittest.main()
