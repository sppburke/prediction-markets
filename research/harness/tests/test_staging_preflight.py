"""Required local integration with the hub publisher and the unmodified research sandbox."""
from __future__ import annotations

import calendar
from contextlib import contextmanager
from hashlib import sha256
import json
import os
from pathlib import Path
import resource
import shutil
import subprocess
import sys
import tempfile
from time import perf_counter_ns
import unittest

import pyarrow as pa
import pyarrow.parquet as pq

from pm_harness import ledger, preflight, registration

HARNESS = Path(__file__).resolve().parents[1]
HUB = Path("/mnt/data/market-data")
PYTHON = HUB / ".venv/bin/python"
PRODUCER = HUB / "scripts/hub_stage.py"
BATCH = "pm-2026-12-25"
TICKER = "KXTEST-26NOV18"
PM = "pmdata_polymarket_us"
HOUR = 3_600_000_000_000
DAY = calendar.timegm((2026, 11, 18, 0, 0, 0)) * 10**9
DECISION = DAY + 14 * HOUR
CLOSE = DAY + 20 * HOUR
LOW = calendar.timegm((2026, 10, 12, 0, 0, 0)) * 10**9
HIGH = calendar.timegm((2026, 12, 1, 0, 0, 0)) * 10**9
STATIONS = ["KMDW", "KSEA"]
FORECAST = {
    "source": "noaa_hrrr_3km", "model": "HRRR", "variable": "temp_f", "stations": STATIONS,
    "first_issue_ns": DAY + 12 * HOUR, "last_issue_ns": DAY + 13 * HOUR, "issue_step_ns": HOUR,
    "required_leads_ns": [3 * HOUR, 4 * HOUR], "decision_ns": DECISION, "expiry_ns": CLOSE,
}


def _digest(obj):
    return sha256(json.dumps(obj, sort_keys=True, separators=(",", ":")).encode()).hexdigest()


def _parquet(path, rows):
    path.parent.mkdir(parents=True, exist_ok=True)
    pq.write_table(pa.Table.from_pylist(rows), path)


def _tick(ticker, *, trade=False, recv=DECISION + 21, venue=DECISION + 19):
    utc = pa.timestamp("ns", tz="UTC")
    row = dict(ticker=ticker, ts_recv=pa.scalar(recv, utc), ts_venue=pa.scalar(venue, utc), size=1.0)
    if trade:
        return dict(row, trade_id=ticker, taker_side="no", yes_price=0.48, is_block_trade=False)
    return dict(row, is_snapshot=True, side="yes", price=0.48, seq=1)


def _market(ticker):
    return dict(ticker=ticker, ts_recv=DAY + HOUR, open_ts=DAY, close_ts=CLOSE, strike_type="greater",
                floor_strike=60, rules_primary="Official maximum above sixty degrees.",
                fee_type="quadratic", fee_multiplier=1.0)


def _settlement(ticker):
    return dict(ticker=ticker, ts_recv=CLOSE + HOUR, settlement_ts=CLOSE + HOUR, result="yes",
                settlement_value=1)


def _weather(root):
    # Only this synthetic forecast includes independently recorded receipt evidence.
    def clock(ns):
        return pa.scalar(ns // 1000, pa.timestamp("us", tz="UTC"))

    _parquet(root / "noaa_hrrr_3km/date=2026-11-18/hrrr_3km.parquet", [
        dict(station=station, runtime_utc=clock(issue), valid_utc=clock(issue + lead * HOUR), lead_hr=lead,
             published_utc=clock(issue + HOUR // 2), temp_f=65.0, temp_3x3_mean_f=63.0, temp_3x3_std_f=1.0,
             received_ns=issue + HOUR // 2 + 1, receipt_verified=True, revision_id=f"{issue}-{lead}")
        for issue in (DAY + 12 * HOUR, DAY + 13 * HOUR) for station in STATIONS for lead in (3, 4)
    ])
    _parquet(root / "iem_asos_1m/2026-11/iem_asos_1m_212724_306953_00000.parquet", [
        dict(station="KMDW", obs_utc=f"2026-11-18 13:{minute}", temp_f=65.0) for minute in range(55, 60)
    ])
    _parquet(root / "iem_cli/2026/iem_cli_212614_305679_00000.parquet", [
        dict(station="KMDW", valid_date="2026-11-18", high_f=69.0, low_f=42.0,
             precip_in=0.0, snow_in=0.0, product_id="CLIMDW")
    ])
    _parquet(root / "iem_mos/date=2026-11-18/iem_mos.parquet", [
        dict(station="KMDW", model="NAM", runtime_utc="2026-11-18 12:00:00", ftime_utc="2026-11-18 15:00:00",
             tmp=65.0, dpt=40.0, n_x=65.0, wdr=27.0, wsp=5.0, sky=1.0, p06=5.0, p12=10.0, q06=0.0, q12=0.0)
    ])
    _parquet(root / "nbm_probabilistic_v5/date=2026-11-18/nbm_probabilistic_v5.parquet", [
        dict(station="KMDW", runtime_utc=clock(DAY), valid_utc=clock(DAY + 24 * HOUR),
             climate_date="2026-11-18", is_high=True, fhr=24, published_utc=clock(DAY + HOUR),
             etag="ab" * 16, is_multipart=False, txn_mean_f=65, txn_sd_f=3,
             txn_p10_f=60, txn_p25_f=62, txn_p50_f=65, txn_p75_f=68, txn_p90_f=70)
    ])


def _base_sources(root):
    for table, extra in (("book_l2", "KXBOOKONLY"), ("trades", "KXTRADEONLY")):
        _parquet(root / table / f"series=KXTEST/date=2026-11-18/{TICKER}.parquet",
                 [_tick(TICKER, trade=True) if table == "trades"
                  else _tick(TICKER, recv=DECISION, venue=DECISION - 1)])
        _parquet(root / table / f"series={extra}/date=2026-11-19/{extra}-26NOV19.parquet",
                 [_tick(f"{extra}-26NOV19", trade=table == "trades", recv=DAY + 24 * HOUR, venue=None)])
    _parquet(root / "markets/markets.parquet", [_market(TICKER)])
    _parquet(root / "settlements/settlements.parquet", [_settlement(TICKER)])


def _pm_sources(root):
    def stamp(ns):
        return pa.scalar(ns, pa.timestamp("ns"))

    start = calendar.timegm((2026, 11, 11, 0, 0, 0)) * 10**9
    times = {"valid": (DECISION, DECISION - 1), "null": (DECISION, None),
             "recv-early": (start - 1, None), "recv-late": (HIGH, None),
             "venue-early": (DECISION, start - 1), "venue-late": (DECISION, HIGH)}
    _parquet(root / "l2/date=2026-11-18/markets_l2.parquet", [
        dict(market_slug=name, local_timestamp=stamp(r), timestamp=stamp(v), event_type="marketData",
             state="MARKET_STATE_OPEN", bid_prices=[0.48], bid_sizes=[1.25], offer_prices=[0.52], offer_sizes=[2.0])
        for name, (r, v) in times.items()
    ])
    _parquet(root / "trades/date=2026-11-18/prints.parquet", [
        dict(market_slug="valid", local_timestamp=stamp(DECISION + 1), timestamp=stamp(DECISION),
             event_type="trade", state="TRADE_STATE_NEW", trade_id="one", maker_side="ORDER_SIDE_BUY",
             taker_side="ORDER_SIDE_SELL", price=0.48, quantity=1.25)
    ])
    for table, build in (("markets", _market), ("settlements", _settlement)):
        rows = []
        for name in times:
            row = build(name)
            row["market_slug"] = row.pop("ticker")
            if table == "markets":
                del row["fee_type"], row["fee_multiplier"]
                row["is_combo"] = False
            rows.append(row)
        _parquet(root / table / f"{table}.parquet", rows)


def _matrix_sources(root):
    changes = {
        "RULES": {"rules_primary": None}, "LATE": {"ts_recv": DECISION + 1},
        "FEE": {"fee_multiplier": None}, "STRIKE": {"floor_strike": None},
        "CONFLICT": {}, "UNSETTLED": {}, "DISPUTED": {}, "MISMATCH": {}, "NULL": {},
        "CHANGED": {}, "GAP": {}, "BOTH": {},
    }
    clocks = {f"{table}-{field}-{edge}": (table, {field: stamp})
              for table in ("book_l2", "trades") for field in ("venue", "recv")
              for edge, stamp in (("EARLY", LOW - 1), ("LATE", HIGH))}
    names = [*changes, *clocks]
    for table in ("book_l2", "trades"):
        # Representative Kalshi series count. Only the assigned partition should be projected.
        for i in range(232):
            _parquet(root / table / f"series=KXB{i}/date=2026-11-18/part.parquet",
                     [_tick(f"KXB{i}-26NOV18", trade=table == "trades")])
        rows = []
        for name in names:
            ticker = f"KXCASE-{name}"
            if name == "MISMATCH" and table == "trades":
                ticker += "-OTHER"
            side, override = clocks.get(name, (table, {"venue": None} if name == "NULL" else {}))
            rows.append(_tick(ticker, trade=table == "trades", **(override if table == side else {})))
            if name in ("CHANGED", "BOTH") or (name == "GAP" and table == "book_l2"):
                tick = _tick(ticker, trade=table == "trades", recv=DECISION + 2 * HOUR, venue=None)
                if table == "trades":
                    tick["trade_id"] += "-SECOND"
                rows.append(tick)
        _parquet(root / table / "series=KXCASE/date=2026-11-18/cases.parquet", rows)
        date = "2026-11-18" if table == "book_l2" else "2026-11-19"
        _parquet(root / table / f"series=KXDISJOINT/date={date}/parts.parquet",
                 [_tick("KXDISJOINT-X", trade=table == "trades")])
    _parquet(root / "markets/cases.parquet", [
        *[dict(_market(f"KXCASE-{name}"), **changes.get(name, {})) for name in names],
        dict(_market("KXCASE-CONFLICT"), floor_strike=70),
        dict(_market("KXCASE-CHANGED"), floor_strike=70, ts_recv=DECISION + HOUR),
    ])
    _parquet(root / "settlements/cases.parquet", [
        *[_settlement(f"KXCASE-{name}") for name in names if name != "UNSETTLED"],
        dict(_settlement("KXCASE-DISPUTED"), result="no", settlement_value=0),
    ])
    # A contract spanning both halves needs separate row evidence on each day.
    for day, offset in (("2026-11-18", 0), ("2026-11-19", 24 * HOUR)):
        for table in ("book_l2", "trades"):
            _parquet(root / table / f"series=KXTWO/date={day}/data.parquet", [
                _tick(ticker, trade=table == "trades", recv=DECISION + offset, venue=None)
                for ticker in ("KXTWO-A", "KXTWO-B")
                if not (table == "trades" and ticker == "KXTWO-B" and offset)
            ])
    close = CLOSE + 24 * HOUR
    _parquet(root / "markets/two.parquet", [
        dict(_market(t), close_ts=close) for t in ("KXTWO-A", "KXTWO-B")
    ])
    _parquet(root / "settlements/two.parquet", [
        dict(_settlement(t), ts_recv=close, settlement_ts=close) for t in ("KXTWO-A", "KXTWO-B")
    ])
    return tuple(clocks)


def _assignment(batch, stage="full_pack"):
    receipt = json.loads((batch / "MANIFEST.json").read_bytes())
    return {
        "batch_id": batch.name, "preflight_sha256": receipt["stages"]["dev_train"]["preflight_sha256"],
        "trial_id": f"t_{stage}", "pack_id": "weather_pack", "venue": "kalshi", "screen_stage": stage,
        "dataset": "kalshi_eye", "mode": "maker", "contracts": [TICKER], "series": ["KXTEST"],
        "windows": [{"start_ns": DECISION, "end_ns": DECISION + HOUR}], "weather": [FORECAST],
    }


def _measure_checks(assignment, started):
    def io_counts():
        return {k.rstrip(":"): int(v) for k, v in (line.split() for line in Path("/proc/self/io").read_text().splitlines())}

    batch = Path(os.environ["PM_MARKET_DATA_BATCH"])
    requirements = preflight.AssignmentRequirements.from_dict(assignment)
    startup = perf_counter_ns() - started
    results = set()
    times = {"manifest_ms": [], "assignment_ms": []}
    reads = []
    for i in range(6):
        before = io_counts()
        for key in reversed(times) if i % 2 else times:
            start = perf_counter_ns()
            if key == "manifest_ms":
                result = preflight.check_preflight(
                    batch, dataset="kalshi_eye", tables=["book_l2", "trades"], series=["KXTEST"],
                    require_maker_replay=True, require_markets=True, require_official_settlement=True,
                )
            else:
                result = preflight.check_assignment(
                    batch, approved_batch_id=assignment["batch_id"],
                    expected_preflight_sha256=assignment["preflight_sha256"], requirements=requirements,
                )
            times[key].append(round((perf_counter_ns() - start) / 1e6, 3))
            if not result.passed:
                raise AssertionError(result.reasons)
            if key == "assignment_ms":
                results.add(_digest(result.to_dict()))
        after = io_counts()
        reads.append({k: after[k] - before[k] for k in ("rchar", "read_bytes", "write_bytes")})
    if len(results) != 1:
        raise AssertionError("Assignment results differ across runs")
    ctx = preflight.BatchContext(approved_batch_id=batch.name, expected_preflight_sha256=assignment["preflight_sha256"])
    events = ctx.replay_events(requirements=requirements, contract=TICKER, tail_ns=0, batch_size=1)
    clocks = [(e.ts_recv_ns, e.ts_venue_ns) for e in events]
    rows = sum(t["rows"] for ds in ctx.manifest["datasets"].values() for t in ds["tables"].values())
    return dict(times, sandbox_startup_ms=round(startup / 1e6, 3), clocks=clocks, staged_rows=rows,
                result_sha256=results.pop(), assignment_sha256=requirements.assignment_sha256,
                io=reads, peak_kib=resource.getrusage(resource.RUSAGE_SELF).ru_maxrss)


class StagingPreflightTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        tmp = tempfile.TemporaryDirectory(dir="/tmp")
        cls.addClassCleanup(tmp.cleanup)
        cls.root = Path(tmp.name)
        cls.hub = cls.root / "local"
        cls.harness = cls.root / "repo/research/harness"
        cls.config = cls.harness / "configs/datasets.json"
        cls.sandbox = cls.harness / "scripts/sandbox.sh"
        for folder in ("src", "configs"):
            shutil.copytree(HARNESS / folder, cls.harness / folder, ignore=shutil.ignore_patterns("__pycache__"))
        cls.sandbox.parent.mkdir()
        shutil.copy2(HARNESS / "scripts/sandbox.sh", cls.sandbox)
        shutil.copy2(__file__, cls.sandbox.parent)
        cls.env = dict(os.environ, PYTHONPATH=str(cls.harness / "src"), TZ="UTC", TMPDIR="/tmp",
                       PM_MARKET_DATA_HUB=str(cls.hub), PM_MARKET_DATA_VENV=str(HUB / ".venv"))
        config = json.loads(cls.config.read_bytes())
        sources = {name: dict(config["datasets"][name], path=str(cls.hub / name))
                   for name in ("kalshi_eye", "weather_free", PM)}
        cls.config.write_text(json.dumps(dict(config, local_hub_root=str(cls.hub), datasets=sources)))
        _base_sources(cls.hub / "kalshi_eye")
        _pm_sources(cls.hub / PM)
        _weather(cls.hub / "weather_free")
        cls.batch = cls._publish(BATCH)
        cls.clock_cases = _matrix_sources(cls.hub / "kalshi_eye")
        cls.matrix = cls._publish(BATCH + "-matrix")

    @classmethod
    def _publish(cls, name):
        start = perf_counter_ns()
        proc = subprocess.run(
            [PYTHON, "-B", PRODUCER, "build", "--stage", "dev_train", "--batch", name,
             "--manifest", cls.config, "--batches-root", cls.hub / "batches",
             "--datasets", f"kalshi_eye,weather_free,{PM}"], env=cls.env, capture_output=True, text=True,
        )
        if proc.returncode or name not in proc.stdout:
            raise AssertionError((proc.returncode, proc.stdout, proc.stderr))
        batch = cls.hub / "batches" / name
        print(f"{name} synthetic publish {(perf_counter_ns() - start) / 1e6:.3f} ms")
        return batch

    def setUp(self):
        self.work = Path(tempfile.mkdtemp(dir=self.root))
        self.ledger_file = self.work / "trials.jsonl"
        self.campaign = ledger.CampaignLedger(self.ledger_file)
        self.pack = self.work / "weather_pack"
        self.pack.mkdir()
        (self.pack / "HYPOTHESIS.md").write_text(registration.MECHANISM_GATE_HEADER + "\n" + "".join(
            f"{section}\nSynthetic weather trades test station level forecast alignment against distinct settlement terms.\n"
            for section in registration.REQUIRED_MECHANISM_SUBSECTIONS
        ))
        (self.pack / "strategy.py").write_text(
            "from pathlib import Path\nPARAM_GRID = [{'x': 1}]\nPath(__file__).with_name('launched').touch()\n"
        )

    def _cli(self, *args, **env):
        return subprocess.run([PYTHON, "-B", "-m", "pm_harness", *args], env=dict(self.env, **env),
                              cwd=self.work, text=True, capture_output=True)

    def _reserve(self, assignment, reason=None, *, batch=None, stage="full_pack", venue="kalshi", **env):
        path = self.work / "assignment.json"
        path.write_text(json.dumps(assignment, indent=2))
        before = self.campaign.ledger.read_all()
        proc = self._cli(
            "reserve", "--ledger", self.ledger_file, "--batch-dir", batch or self.batch, "--assignment", path,
            "--trial-id", f"t_{stage}", "--pack-id", self.pack.name, "--pack-dir", self.pack,
            "--mechanism-key", f"station_{stage}", "--family", "weather_emos", "--venue", venue,
            "--asset-class", "weather", "--hypothesis", "Station forecast alignment", "--params-json", '{"x":1}',
            *(["--screen-stage", stage] if stage != "full_pack" else []), **env,
        )
        records = self.campaign.ledger.read_all()
        self.assertEqual(len(records), len(before) + 1, (proc.stdout, proc.stderr))
        self.assertEqual(records, [*before, json.loads(proc.stdout)])
        self.assertTrue(self.campaign.ledger.verify_chain()[0])
        self.assertFalse((self.pack / "launched").exists())
        record = records[-1]
        payload = record["payload"]
        if reason:
            self.assertNotEqual(proc.returncode, 0)
            self.assertEqual(record["event"], "PREFLIGHT_BLOCKED", proc.stdout)
            self.assertEqual(payload["kill_reason"], reason, proc.stderr)
            verdict = "BLOCKED_INFRA" if reason == "PREFLIGHT_INFRA_FAILURE" else "BLOCKED_DATA"
            self.assertEqual(payload["verdict"], verdict)
            self.assertEqual(payload["failure_tags"], [verdict.lower()])
            self.assertNotIn("assigned_study_index_s", payload)
            old, new = self.campaign.reduce_history(before), self.campaign.reduce_history(records)
            for key in ("by_id", "fam_streak", "fam_cooled", "completed_scientific_count", "max_assigned_study_index_s"):
                self.assertEqual(old[key], new[key])
            return proc.returncode
        self.assertEqual(proc.returncode, 0, proc.stdout)
        self.assertEqual(record["event"], "PRE_REGISTERED")
        self.assertEqual(payload["screen_stage"], stage)
        self.assertEqual(payload["params"], {"x": 1})
        self.assertEqual(payload["batch_id"], assignment["batch_id"])
        self.assertEqual(payload["preflight_sha256"], assignment["preflight_sha256"])
        self.assertEqual(payload["assignment_sha256"], _digest(assignment))
        self.assertIs(type(payload["assigned_study_index_s"]), int)
        return payload["assigned_study_index_s"]

    def _sandbox(self, batch, *command, assignment=None):
        proc = subprocess.run(
            [self.sandbox, "--mode=quick", "--stage=dev_train", "--batch", batch.name, "--",
             PYTHON, "-B", *command], input=json.dumps(assignment), cwd=self.work,
            capture_output=True, text=True, env=self.env,
        )
        self.assertEqual(proc.returncode, 0, proc.stderr)
        return json.loads(proc.stdout)

    def test_live_hub_stage_producer_to_preflight_and_sandbox_rag(self):
        self.assertIn("ACADEMIC_PAPERS_DB", self.sandbox.read_text())
        receipt = json.loads((self.batch / "MANIFEST.json").read_bytes())
        manifest = (self.batch / "dev_train/preflight_manifest.json").read_bytes()
        self.assertEqual(receipt["schema"], "market-data-batch/v2")
        self.assertEqual(receipt["batch_id"], BATCH)
        self.assertEqual(receipt["stages"]["dev_train"]["preflight_sha256"], sha256(manifest).hexdigest())
        self.assertEqual(receipt["source_manifest_sha256"], sha256(self.config.read_bytes()).hexdigest())
        self.assertEqual(set(json.loads(manifest)["datasets"]["weather_free"]["tables"]),
                         {"noaa_hrrr_3km", "nbm_probabilistic_v5", "iem_mos", "iem_asos_1m", "iem_cli"})
        maker = preflight.check_preflight(
            self.batch, dataset="kalshi_eye", tables=["book_l2", "trades"], series=["KXTEST"],
            require_maker_replay=True, require_markets=True, require_official_settlement=True,
        )
        self.assertTrue(maker.passed, maker.reasons)
        nonmaker = preflight.check_preflight(
            self.batch, dataset="kalshi_eye", tables=["book_l2", "markets", "settlements"], series=["KXTEST"],
        )
        self.assertTrue(nonmaker.passed, nonmaker.reasons)
        # The second date has books and trades in unrelated series.
        self.assertFalse(preflight.check_preflight(
            self.batch, dataset="kalshi_eye", min_days=2, require_maker_replay=True,
        ).passed)
        catalog = self._sandbox(self.batch, "-c", """
import json
from pm_harness.preflight import BatchContext
ctx = BatchContext()
with ctx.connect_duckdb() as con:
    counts = con.execute("SELECT (SELECT count(*) FROM kalshi_eye__book_l2), "
                         "(SELECT count(*) FROM weather_free__iem_asos_1m)").fetchone()
    print(json.dumps([ctx.manifest["views"], counts, con.execute("SELECT current_setting('access_mode')").fetchone()[0]]))
""")
        self.assertIn("kalshi_eye__book_l2", catalog[0])
        self.assertEqual(catalog[1], [2, 5])
        self.assertEqual(catalog[2], "read_only")

    def test_repeated_block_retry_and_dispatch_for_both_stages(self):
        assignment = _assignment(self.batch, "tier0_prescreen")
        path = self.work / "assignment.json"
        path.write_text(json.dumps(assignment))
        proc = self._cli("preflight", "--batch-dir", self.batch, "--assignment", path)
        self.assertEqual(proc.returncode, 0, (proc.stdout, proc.stderr))
        self.assertEqual(json.loads(proc.stdout)["assignment_sha256"], _digest(assignment))
        self.assertFalse(self.ledger_file.exists())
        manifest = self.batch / "dev_train/preflight_manifest.json"
        with _missing(manifest):
            for _ in range(2):
                self._reserve(assignment, "MISSING_MANIFEST", stage="tier0_prescreen")
        self.assertEqual(self._reserve(assignment, stage="tier0_prescreen"), 1)
        self.assertEqual(self._reserve(_assignment(self.batch)), 2)
        self.assertEqual([r["event"] for r in self.campaign.ledger.read_all()],
                         ["PREFLIGHT_BLOCKED"] * 2 + ["PRE_REGISTERED"] * 2)

    def test_invalid_publication_and_assignment_block_before_dispatch(self):
        assignment = _assignment(self.batch)
        receipt = self.batch / "MANIFEST.json"
        manifest = self.batch / "dev_train/preflight_manifest.json"
        catalog = self.batch / "dev_train.duckdb"
        for path in (receipt, catalog):
            with self.subTest(path=path.name), _missing(path):
                self._reserve(assignment, "BATCH_INCOMPLETE")
        marker = self.batch / ".HUB_STAGE_BUILDING"
        marker.touch()
        try:
            self._reserve(assignment, "BATCH_INCOMPLETE")
        finally:
            marker.unlink()
        wrong_schema = dict(json.loads(receipt.read_bytes()), schema="wrong")
        with _replace_bytes(receipt, json.dumps(wrong_schema).encode()):
            self._reserve(assignment, "BATCH_INCOMPLETE")
        for path in (receipt, manifest):
            with self.subTest(path=path.name), _replace_bytes(path, b"{"):
                self._reserve(assignment, "INVALID_EVIDENCE")
        for key, value in (("duckdb_catalog", str(self.work / catalog.name)), ("preflight_sha256", "0" * 64)):
            doc = json.loads(receipt.read_bytes())
            doc["stages"]["dev_train"][key] = value
            with self.subTest(key=key), _replace_bytes(receipt, json.dumps(doc).encode()):
                self._reserve(assignment, "BATCH_MISMATCH")
        with _replace_bytes(manifest, manifest.read_bytes() + b"\n"):
            self._reserve(assignment, "BATCH_MISMATCH")
        with _missing(catalog) as moved:
            catalog.symlink_to(moved)
            self._reserve(assignment, "STAGE_REJECTED")
        with _missing(catalog):
            shutil.copyfile(self.matrix / catalog.name, catalog)
            self._reserve(assignment, "BATCH_MISMATCH")
        nested = self.batch / "dev_train/kalshi_eye/book_l2/series=KXTEST"
        with _missing(nested) as moved:
            nested.symlink_to(moved)
            self._reserve(assignment, "STAGE_REJECTED")
        for field, value in (("batch_id", "other"), ("trial_id", "other"), ("pack_id", "other"),
                             ("venue", "polymarket_us"), ("screen_stage", "tier0_prescreen")):
            with self.subTest(field=field):
                self._reserve(dict(assignment, **{field: value}), "BATCH_MISMATCH")
        self._reserve(dict(assignment, contracts=[]), "INVALID_EVIDENCE")
        self._reserve(dict(assignment, dataset="unknown"), "STAGE_REJECTED")
        self.assertEqual(self._reserve(assignment), 1)

    def test_additional_registered_coverage_cannot_be_omitted(self):
        req = _assignment(self.batch)
        coverage = dict(dataset=PM, tables=["l2", "trades"])
        for missing, reason in (
            (dict(coverage, dataset="unknown"), "STAGE_REJECTED"),
            (dict(coverage, sports=["missing"]), "INSUFFICIENT_COVERAGE"),
            (dict(coverage, min_days=2), "INSUFFICIENT_COVERAGE"),
        ):
            self._reserve(dict(req, coverage=[missing]), reason)
        self.assertEqual(self._reserve(dict(req, coverage=[coverage])), 1)

    def test_resource_guards_preserve_exit_status_and_block_once(self):
        for guard, code in (("PM_HARNESS_MIN_DISK_GIB", 42), ("PM_HARNESS_MIN_MEM_GIB", 46)):
            with self.subTest(guard=guard):
                actual = self._reserve(_assignment(self.batch), "PREFLIGHT_INFRA_FAILURE", **{guard: "9999999"})
                self.assertEqual(actual, code)

    def test_manifest_evidence_is_mandatory_even_when_contracts_match(self):
        manifest = self.batch / "dev_train/preflight_manifest.json"
        receipt = self.batch / "MANIFEST.json"
        for case, value, reason in (
            ("overlap", None, "INSUFFICIENT_COVERAGE"), ("overlap", {}, "INSUFFICIENT_COVERAGE"),
            ("overlap", {"KXTEST": 0}, "INSUFFICIENT_COVERAGE"),
            ("overlap", {"OTHER": 1}, "INSUFFICIENT_COVERAGE"),
            ("series_dates", ["2026-11-19", "2026-11-19"], "INSUFFICIENT_COVERAGE"),
            ("batch_id", None, "BATCH_MISMATCH"), ("schema", "wrong", "INVALID_EVIDENCE"),
            ("observed_dates", ["2026-11-19", "2026-11-18"], "INVALID_EVIDENCE"),
        ):
            doc = json.loads(manifest.read_bytes())
            dataset = doc["datasets"]["kalshi_eye"]
            if case == "overlap":
                del dataset["capabilities"]["book_trade_overlap_days"]
                if value is not None:
                    dataset["capabilities"]["book_trade_overlap_days"] = value
            elif case == "series_dates":
                dataset["tables"]["trades"]["series"]["KXTEST"]["observed_dates"] = value
            elif case == "observed_dates":
                dataset[case] = value
            elif value is None:
                del doc[case]
            else:
                doc[case] = value
            # Keep all outer hashes consistent so only the inner evidence can fail.
            raw = json.dumps(doc).encode()
            outer = json.loads(receipt.read_bytes())
            outer["stages"]["dev_train"]["preflight_sha256"] = sha256(raw).hexdigest()
            with self.subTest(case=case, value=value), _replace_bytes(manifest, raw), \
                    _replace_bytes(receipt, json.dumps(outer).encode()):
                self._reserve(_assignment(self.batch), reason)

    def test_contract_day_clocks_terms_and_outcomes(self):
        assignment = dict(_assignment(self.matrix), series=["KXCASE"])
        for name, reason in (
            *((case, "NO_CONTRACT_DAY_OVERLAP") for case in (*self.clock_cases, "MISMATCH")),
            *((case, "INVALID_CONTRACT_TERMS") for case in ("RULES", "LATE", "FEE", "STRIKE", "CONFLICT")),
            ("UNSETTLED", "MISSING_SETTLEMENT"), ("DISPUTED", "MISSING_SETTLEMENT"),
        ):
            with self.subTest(contract=name):
                self._reserve(dict(assignment, contracts=[f"KXCASE-{name}"]), reason, batch=self.matrix)
        self._reserve(dict(assignment, series=["KXDISJOINT"], contracts=["KXDISJOINT-X"]),
                      "INSUFFICIENT_COVERAGE", batch=self.matrix)
        self.assertEqual(self._reserve(dict(assignment, contracts=["KXCASE-NULL"]), batch=self.matrix), 1)

    def test_distinct_same_day_windows_require_matching_trades_and_stable_terms(self):
        assignment = dict(_assignment(self.matrix), series=["KXCASE"])
        assignment["windows"].append({"start_ns": DECISION + 2 * HOUR, "end_ns": DECISION + 3 * HOUR})
        self._reserve(dict(assignment, contracts=["KXCASE-GAP"]), "NO_CONTRACT_DAY_OVERLAP", batch=self.matrix)
        self._reserve(dict(assignment, contracts=["KXCASE-CHANGED"]), "INVALID_CONTRACT_TERMS", batch=self.matrix)
        self.assertEqual(self._reserve(dict(assignment, contracts=["KXCASE-BOTH"]), batch=self.matrix), 1)

    def test_minimum_days_and_both_chronological_halves_are_contract_specific(self):
        first = dict(start_ns=DECISION, end_ns=DECISION + HOUR)
        second = dict(start_ns=DECISION + 24 * HOUR, end_ns=DECISION + 25 * HOUR)
        req = dict(_assignment(self.matrix), contracts=["KXTWO-A", "KXTWO-B"], series=["KXTWO"],
                   windows=[first, second], min_days_per_half=1)
        self._reserve(dict(req, windows=[first, dict(second, contracts=["KXTWO-A"])]),
                      "INSUFFICIENT_SECOND_HALF_SUPPORT", batch=self.matrix)
        self._reserve(req, "NO_CONTRACT_DAY_OVERLAP", batch=self.matrix)
        self.assertEqual(self._reserve(dict(req, contracts=["KXTWO-A"], min_days=2), batch=self.matrix), 1)

    def test_weather_evidence_requires_both_schedule_and_availability(self):
        assignment = _assignment(self.batch)
        for weather, reason in (
            (dict(FORECAST, expiry_ns=CLOSE + 1), "INVALID_CONTRACT_TERMS"),
            (dict(FORECAST, first_issue_ns=DAY + 13 * HOUR, required_leads_ns=[5 * HOUR]),
             "MISSING_TARGET_SLOT"),
            (dict(FORECAST, last_issue_ns=DECISION), "MODEL_ENDS_EARLY"),
            (dict(FORECAST, source="iem_mos", model="NAM", variable="tmp", stations=["KMDW"],
                  last_issue_ns=DAY + 12 * HOUR, required_leads_ns=[3 * HOUR]), "UNVERIFIED_PUBLICATION"),
            (dict(source="iem_asos_1m", variable="temp_f", stations=["KMDW"], decision_ns=DECISION,
                  climate_date="2026-11-18", standard_utc_offset_minutes=-360,
                  observation_end_ns=DECISION - HOUR // 60), "UNVERIFIED_AVAILABILITY"),
        ):
            with self.subTest(source=weather["source"]):
                self._reserve(dict(assignment, weather=[weather]), reason)
        self.assertEqual(self._reserve(assignment), 1)

    def test_pmus_unpartitioned_maker_cannot_override_v1_and_taker_checks_both_clocks(self):
        assignment = dict(_assignment(self.batch), dataset=PM, venue="polymarket_us", contracts=["valid"], series=[])
        result = preflight.check_preflight(self.batch, dataset=PM, require_maker_replay=True)
        self.assertFalse(result.passed)
        self.assertEqual(result.coverage["capabilities"]["book_trade_overlap_days_total"], 1)
        self._reserve(assignment, "INSUFFICIENT_COVERAGE", venue="polymarket_us")
        for contract in ("recv-early", "recv-late", "venue-early", "venue-late"):
            with self.subTest(contract=contract):
                self._reserve(dict(assignment, mode="taker", contracts=[contract]),
                              "INSUFFICIENT_COVERAGE", venue="polymarket_us")
        self.assertEqual(self._reserve(dict(assignment, mode="taker", contracts=["valid", "null"]),
                                       venue="polymarket_us"), 1)

    def test_cold_and_warm_projection_times(self):
        assignment = _assignment(self.matrix)
        times = self._sandbox(self.matrix, self.sandbox.parent / Path(__file__).name, "--measure", str(perf_counter_ns()),
                              assignment=assignment)
        self.assertEqual(times["assignment_sha256"], _digest(assignment))
        self.assertEqual(times["clocks"], [[DECISION, DECISION - 1], [DECISION + 21, DECISION + 19]])
        self.assertLess(max(times["manifest_ms"]), 100)
        print("Synthetic checks (cold process then warm, shared filesystem cache)", json.dumps(times))


@contextmanager
def _missing(path):
    moved = path.with_suffix(".absent")
    path.rename(moved)
    try:
        yield moved
    finally:
        if path.is_symlink():
            path.unlink()
        moved.replace(path)


@contextmanager
def _replace_bytes(path, replacement):
    old = path.read_bytes()
    try:
        path.write_bytes(replacement)
        yield
    finally:
        path.write_bytes(old)


if __name__ == "__main__":
    if sys.argv[1:2] == ["--measure"]:
        print(json.dumps(_measure_checks(json.load(sys.stdin), int(sys.argv[2]))))
    else:
        unittest.main()
