"""Fast (<100 ms) zero-scan batch preflight validator and read-only DuckDB context helper."""
from __future__ import annotations

from dataclasses import asdict, dataclass, field
import datetime as dt
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess
import sys
from typing import Any, Iterator, Sequence, TYPE_CHECKING

from . import firewall, venue_physics
from .evidence import canonical_json_bytes

if TYPE_CHECKING:
    from .weather import WeatherRequirement

EXPECTED_PREFLIGHT_SCHEMA = "market-data-preflight/v1"


@dataclass(frozen=True)
class PreflightResult:
    passed: bool
    status: str  # "READY" | "BLOCKED_DATA"
    batch_id: str
    stage: str
    reasons: tuple[str, ...]
    coverage: dict[str, Any]

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "status": self.status,
            "batch_id": self.batch_id,
            "stage": self.stage,
            "reasons": list(self.reasons),
            "coverage": self.coverage,
        }


def _check_span_within_stage_bounds(
    ds_name: str,
    span: Any,
    norm_stage: str,
    meta: dict[str, Any],
    context: str,
) -> None:
    if not span:
        return
    if not isinstance(span, list) or len(span) != 2:
        raise ValueError(f"Malformed observed_dates span for {ds_name} ({context}): {span!r}")
    lo_s, hi_s = span
    if lo_s is None and hi_s is None:
        return
    lo = dt.date.fromisoformat(str(lo_s)) if lo_s else None
    hi = dt.date.fromisoformat(str(hi_s)) if hi_s else None

    if norm_stage == "dev_train":
        bounds = meta.get("dev_train")
        if bounds is None:
            raise PermissionError(f"Sealed dataset {ds_name!r} present in dev_train preflight ({context})")
        b_lo, b_hi = dt.date.fromisoformat(bounds[0]), dt.date.fromisoformat(bounds[1])
        if (lo and lo < b_lo) or (hi and hi > b_hi):
            raise PermissionError(
                f"Preflight coverage {span} for {ds_name!r} ({context}) crosses dev_train [{b_lo}, {b_hi}]"
            )
    elif norm_stage == "private_exam":
        bounds = meta.get("private_exam")
        if bounds is None:
            raise PermissionError(f"Sealed dataset {ds_name!r} present in private_exam preflight ({context})")
        b_lo, b_hi = dt.date.fromisoformat(bounds[0]), dt.date.fromisoformat(bounds[1])
        h_raw = meta.get("sealed_holdout_from")
        h_d = dt.date.fromisoformat(h_raw) if h_raw else None
        if (lo and lo < b_lo) or (hi and hi > b_hi) or (h_d and hi and hi >= h_d):
            raise PermissionError(
                f"Preflight coverage {span} for {ds_name!r} ({context}) crosses private_exam [{b_lo}, {b_hi}]"
            )
    elif norm_stage == "holdout":
        h_raw = meta.get("sealed_holdout_from")
        if h_raw and lo and lo < dt.date.fromisoformat(h_raw):
            raise PermissionError(
                f"Preflight coverage {span} for {ds_name!r} ({context}) precedes sealed_holdout_from {h_raw}"
            )


def load_preflight_manifest(
    batch_dir: str | Path,
    stage: str = "dev_train",
    *,
    dataset_config: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Load and structurally firewall-verify `<batch_dir>/<stage>/preflight_manifest.json`.

    Validates structured stage identity and every dataset/table/series observed date span against
    `configs/datasets.json` stage bounds while keeping administrative metadata (`batch_id`,
    `created_utc`) distinct from observation dates.
    """
    norm_stage = firewall.normalize_stage(stage)
    stage_folder = "sealed_holdout" if norm_stage == "holdout" else norm_stage
    root = Path(batch_dir)
    pf_path = root / stage_folder / "preflight_manifest.json"
    if pf_path.is_symlink() or not pf_path.is_file():
        raise FileNotFoundError(f"Missing stage preflight manifest: {pf_path}")
    return _validate_manifest(json.loads(pf_path.read_bytes()), norm_stage, stage_folder, dataset_config)


def _validate_manifest(doc, norm_stage, stage_folder, dataset_config):
    if not isinstance(doc, dict):
        raise ValueError("Preflight manifest must be a JSON object")
    if doc.get("schema") != EXPECTED_PREFLIGHT_SCHEMA:
        raise ValueError(f"Unexpected preflight schema: {doc.get('schema')!r}")
    if doc.get("stage") != stage_folder:
        raise ValueError(f"Preflight stage mismatch: expected {stage_folder!r}, got {doc.get('stage')!r}")

    cfg = dataset_config or firewall.load_dataset_config()
    reg_datasets = cfg.get("datasets", {})
    for ds_name, ds_info in doc.get("datasets", {}).items():
        if ds_name not in reg_datasets:
            if norm_stage in ("dev_train", "private_exam"):
                raise PermissionError(f"Unregistered dataset {ds_name!r} in {stage_folder} preflight manifest")
            continue
        meta = reg_datasets[ds_name]
        _check_span_within_stage_bounds(ds_name, ds_info.get("observed_dates"), norm_stage, meta, "dataset")
        for tname, t_info in ds_info.get("tables", {}).items():
            _check_span_within_stage_bounds(ds_name, t_info.get("observed_dates"), norm_stage, meta, f"table:{tname}")
            for ser, s_info in t_info.get("series", {}).items():
                _check_span_within_stage_bounds(ds_name, s_info.get("observed_dates"), norm_stage, meta, f"{tname}:{ser}")
            for sp, sp_info in t_info.get("sports", {}).items():
                _check_span_within_stage_bounds(ds_name, sp_info.get("observed_dates"), norm_stage, meta, f"{tname}:{sp}")
    return doc


def check_preflight(
    batch_dir: str | Path,
    *,
    stage: str = "dev_train",
    dataset: str,
    tables: Sequence[str] = (),
    series: Sequence[str] = (),
    sports: Sequence[str] = (),
    min_days: int = 1,
    require_maker_replay: bool = False,
    require_official_settlement: bool = False,
    require_markets: bool = False,
    dataset_config: dict[str, Any] | None = None,
) -> PreflightResult:
    """Validate dataset, positive row coverage, fee metadata, and matched book/trade day overlap."""
    doc = load_preflight_manifest(batch_dir, stage=stage, dataset_config=dataset_config)
    return _coverage(doc, Path(batch_dir).name, dataset, tables, series, sports, min_days,
                     require_maker_replay, require_official_settlement, require_markets)


def _coverage(doc, fallback_id, dataset, tables, series, sports, min_days,
              require_maker_replay, require_official_settlement, require_markets) -> PreflightResult:
    batch_id = str(doc.get("batch_id", fallback_id))
    ds_map = doc.get("datasets", {})
    reasons: list[str] = []

    if dataset not in ds_map:
        return PreflightResult(
            passed=False,
            status="BLOCKED_DATA",
            batch_id=batch_id,
            stage=str(doc["stage"]),
            reasons=(f"MISSING_DATASET:{dataset}",),
            coverage={},
        )

    ds = ds_map[dataset]
    if ds.get("status") != "present":
        reasons.append(f"DATASET_NOT_PRESENT:{dataset}:{ds.get('status')}")

    ds_tables = ds.get("tables", {})
    caps = ds.get("capabilities", {})

    for t in tables:
        t_info = ds_tables.get(t)
        if not t_info or t_info.get("status") != "present" or int(t_info.get("files", 0)) <= 0:
            reasons.append(f"MISSING_TABLE:{dataset}.{t}")
        else:
            fmt = str(t_info.get("format", "parquet"))
            if fmt == "parquet" and int(t_info.get("rows", 0)) <= 0:
                reasons.append(f"EMPTY_TABLE_ZERO_ROWS:{dataset}.{t}")
            if int(t_info.get("covered_days", 0)) < min_days:
                reasons.append(
                    f"INSUFFICIENT_DAYS:{dataset}.{t}:{t_info.get('covered_days', 0)}<{min_days}"
                )

    if require_markets:
        mkt_info = ds_tables.get("markets", {})
        if not caps.get("has_markets", False) or int(mkt_info.get("rows", 0)) <= 0:
            reasons.append(f"MISSING_MARKETS:{dataset}")
        elif dataset == "kalshi_eye":
            mkt_cols = set(mkt_info.get("schema_columns", {}).keys())
            has_fee_meta = bool(caps.get("has_fee_metadata", False)) or ({"fee_type", "fee_multiplier"} <= mkt_cols)
            if not has_fee_meta:
                reasons.append(f"MISSING_FEE_METADATA:{dataset}.markets")

    if require_official_settlement:
        stl_info = ds_tables.get("settlements", {})
        if not caps.get("has_settlements", False) or int(stl_info.get("rows", 0)) <= 0:
            reasons.append(f"MISSING_SETTLEMENTS:{dataset}")

    book_trade = set(caps.get("book_trade_series", []))
    book_no_trade = set(caps.get("book_without_trade_series", []))
    overlap_map: dict[str, int] = {
        str(k): int(v) for k, v in (caps.get("book_trade_overlap_days") or {}).items()
    }
    book_table_name = "book_l2" if "book_l2" in ds_tables else ("l2" if "l2" in ds_tables else None)

    if require_maker_replay and not series:
        # Must verify positive matched book + trades overlap even when no specific series filter is passed!
        has_book = book_table_name is not None and int(ds_tables[book_table_name].get("rows", 0)) > 0
        has_trades = "trades" in ds_tables and int(ds_tables["trades"].get("rows", 0)) > 0
        if not (has_book and has_trades):
            reasons.append(f"MISSING_MAKER_BOOK_OR_TRADES:{dataset}")
        else:
            # For series-partitioned datasets (any series present in book/trades or overlap_map declared),
            # require genuine matched series-day overlap (never allow BTC books + ETH trades!).
            book_series_dict = ds_tables[book_table_name].get("series") or {}
            trade_series_dict = ds_tables["trades"].get("series") or {}
            series_partitioned = bool(book_series_dict or trade_series_dict or "book_trade_overlap_days" in caps)
            if series_partitioned:
                ov_matched = max(overlap_map.values(), default=0)
                if ov_matched < min_days:
                    reasons.append(f"INSUFFICIENT_BOOK_TRADE_OVERLAP:{dataset}:{ov_matched}<{min_days}")
            else:
                ov_total = caps.get("book_trade_overlap_days_total")
                if ov_total is None or int(ov_total) < min_days:
                    reasons.append(f"INSUFFICIENT_BOOK_TRADE_OVERLAP:{dataset}:{ov_total or 0}<{min_days}")

    global_meta_tables = {"markets", "settlements", "polymarket_markets", "limitless_markets"}
    if require_maker_replay:
        # The overlap check covers the book and trades, but no other requested series data.
        req_tables = [t for t in tables if t not in global_meta_tables and t not in (book_table_name, "trades")]
    else:
        raw_tables = tables or ds_tables.keys()
        req_tables = [t for t in raw_tables if t not in global_meta_tables] or raw_tables
    for ser in series:
        if require_maker_replay:
            if ser not in book_trade:
                code = "NO_MATCHING_TRADE_SERIES" if ser in book_no_trade else "NO_BOOK_TRADE_OVERLAP"
                reasons.append(f"{code}:{dataset}:{ser}")
            else:
                if ser in overlap_map:
                    ov_days = overlap_map[ser]
                else:
                    b_days = int(ds_tables.get(book_table_name or "", {}).get("series", {}).get(ser, {}).get("covered_days", 0))
                    t_days = int(ds_tables.get("trades", {}).get("series", {}).get(ser, {}).get("covered_days", 0))
                    ov_days = min(b_days, t_days)
                if ov_days < min_days:
                    reasons.append(f"INSUFFICIENT_MAKER_OVERLAP_DAYS:{dataset}:{ser}:{ov_days}<{min_days}")
        if req_tables or not require_maker_replay:
            per_table_days: list[int] = []
            for t_name in req_tables:
                t_info = ds_tables.get(t_name, {})
                s_info = t_info.get("series", {}).get(ser)
                if s_info and (str(t_info.get("format", "parquet")) != "parquet" or int(s_info.get("rows", 0)) > 0):
                    per_table_days.append(int(s_info.get("covered_days", 0)))
                elif tables:
                    per_table_days.append(0)
            found_days = min(per_table_days) if (tables and per_table_days) else max(per_table_days, default=0)
            if found_days < min_days:
                reasons.append(f"MISSING_OR_THIN_SERIES:{dataset}:{ser}:{found_days}<{min_days}")

    for sp in sports:
        sp_days = 0
        for t_info in ds_tables.values():
            sp_info = t_info.get("sports", {}).get(sp)
            if sp_info and (str(t_info.get("format", "parquet")) != "parquet" or int(sp_info.get("rows", 0)) > 0):
                sp_days = max(sp_days, int(sp_info.get("covered_days", 0)))
        if sp_days < min_days:
            reasons.append(f"MISSING_OR_THIN_SPORT:{dataset}:{sp}:{sp_days}<{min_days}")

    summary_cov = {
        "allowed_dates": ds.get("allowed_dates"),
        "observed_dates": ds.get("observed_dates"),
        "tables": {
            k: {
                "files": v.get("files", 0),
                "rows": v.get("rows", 0),
                "covered_days": v.get("covered_days", 0),
                "view": v.get("view"),
            }
            for k, v in ds_tables.items()
        },
        "capabilities": caps,
    }
    return PreflightResult(
        passed=len(reasons) == 0,
        status="READY" if not reasons else "BLOCKED_DATA",
        batch_id=batch_id,
        stage=str(doc["stage"]),
        reasons=tuple(reasons),
        coverage=summary_cov,
    )


class BatchContext:
    """Ergonomic worker-side entry point bound to `PM_MARKET_DATA_BATCH` + `PM_HARNESS_STAGE`."""

    def __init__(self, batch_dir: str | Path | None = None, *, stage: str | None = None,
                 approved_batch_id: str | None = None, expected_preflight_sha256: str | None = None) -> None:
        raw_batch = batch_dir or os.environ.get("PM_MARKET_DATA_BATCH")
        if not raw_batch:
            raise ValueError("Batch directory not provided and PM_MARKET_DATA_BATCH is unset")
        self.batch_dir = Path(raw_batch)
        self.stage = firewall.normalize_stage(stage or os.environ.get("PM_HARNESS_STAGE", "dev_train"))
        self.stage_folder = "sealed_holdout" if self.stage == "holdout" else self.stage
        self.config = firewall.load_dataset_config()
        self.approved_batch_id = approved_batch_id
        self.preflight_sha256 = expected_preflight_sha256
        if approved_batch_id is None and expected_preflight_sha256 is None:
            self.manifest = load_preflight_manifest(self.batch_dir, stage=self.stage, dataset_config=self.config)
            return
        _require(self.stage == "dev_train" and approved_batch_id == self.batch_dir.name
                 and os.environ.get("PM_HARNESS_STAGE") == self.stage
                 and os.environ.get("PM_MARKET_DATA_BATCH") == str(self.batch_dir), "STAGE_REJECTED")
        path, _ = _batch_paths(self.batch_dir, approved_batch_id, self.config)
        raw = path.read_bytes()
        _require(hashlib.sha256(raw).hexdigest() == expected_preflight_sha256, "BATCH_MISMATCH")
        self.manifest = _validate_manifest(_parse(raw), self.stage, self.stage_folder, self.config)
        _require(self.manifest.get("batch_id") == approved_batch_id
                 and self.manifest.get("duckdb_catalog") == "dev_train.duckdb"
                 and self.manifest.get("source_manifest_sha256") == hashlib.sha256(
                     firewall.CONFIG_PATH.read_bytes()).hexdigest(), "BATCH_MISMATCH")
        _validate_spans(self.manifest, self.config)

    def require(self, *, dataset: str, **kwargs: Any) -> PreflightResult:
        res = check_preflight(self.batch_dir, stage=self.stage, dataset=dataset, **kwargs)
        if not res.passed:
            raise RuntimeError(f"BLOCKED_DATA ({res.batch_id}/{res.stage}): {', '.join(res.reasons)}")
        return res

    def connect_duckdb(self, *, memory_limit: str = "2GB", threads: int = 1, temp_dir: str = "/tmp/duckdb_pm") -> Any:
        import duckdb

        db_path = self.batch_dir / f"{self.stage_folder}.duckdb"
        if self.stage == "dev_train":
            _batch_paths(self.batch_dir, self.approved_batch_id or self.batch_dir.name, self.config)
        if not db_path.is_file():
            raise FileNotFoundError(f"Missing read-only DuckDB catalog: {db_path}")
        con = duckdb.connect(str(db_path), read_only=True)
        con.execute("SET TimeZone = 'UTC'")
        con.execute(f"SET temp_directory = '{temp_dir}'")
        con.execute(f"SET memory_limit = '{memory_limit}'")
        con.execute(f"SET threads = {max(1, int(threads))}")
        return con

    def bounds_ns(self, dataset: str) -> tuple[int, int]:
        bounds = self.config["datasets"][dataset]["dev_train"]
        _require(bounds, "STAGE_REJECTED")
        lo, hi = (dt.date.fromisoformat(d) for d in bounds)
        return (lo - _EPOCH).days * _DAY, ((hi - _EPOCH).days + 1) * _DAY

    def _files(self, con, dataset: str, table: str, *, series: tuple[str, ...] = ()) -> Iterator[Path]:
        """Read the publisher's concrete list without executing arbitrary SQL stored in a view."""
        view = f"{dataset}__{table}"
        source = self.manifest["datasets"][dataset]
        meta = source["tables"].get(table)
        _require(source["status"] == "present" and meta and meta["status"] == "present"
                 and meta["format"] == "parquet" and meta["files"] and meta["rows"] > 0, "INSUFFICIENT_COVERAGE")
        _require(meta["view"] == view and view in self.manifest["views"], "BATCH_MISMATCH")
        rows = con.execute(
            "SELECT sql FROM duckdb_views() WHERE schema_name='main' AND NOT internal AND view_name=?", [view]
        ).fetchall()
        _require(len(rows) == 1, "BATCH_MISMATCH")
        sql = rows[0][0]
        prefix = f"CREATE VIEW {view} AS SELECT * FROM read_parquet(main.list_value("
        suffix = "), (union_by_name = CAST('t' AS BOOLEAN)));"
        _require(sql.startswith(prefix) and sql.endswith(suffix), "BATCH_MISMATCH")
        literals = sql[len(prefix):-len(suffix)]
        paths = re.findall(r"'(?:[^']|'')*'", literals)
        _require(", ".join(paths) == literals and len(set(paths)) == len(paths) == meta["files"], "BATCH_MISMATCH")
        base = self.batch_dir / "dev_train" / dataset
        missing = set(series)
        for literal in paths:
            path = Path(literal[1:-1].replace("''", "'"))
            if not path.is_relative_to(base) or path.suffix != ".parquet":
                raise PermissionError
            rel = path.relative_to(base)
            parts = rel.parts
            _require(parts[0] == table or parts[:2] == ("data", table) or rel.stem == table or
                     rel.stem.startswith((table + "-", table + "_")), "BATCH_MISMATCH")
            if table == "noaa_hrrr_3km":
                _require(not any(p.startswith("noaa_hrrr_3km_f00_f18") for p in parts), "BATCH_MISMATCH")
            if series:
                tokens = [p[7:] for p in (*parts[:-1], *rel.stem.split("__")) if p.startswith("series=")]
                if not tokens:
                    match = re.match(r"(?:book_l2|trades|ticker|bbo_1m)-([A-Za-z0-9_]+)-20\d\d-", path.name)
                    tokens = [match[1]] if match else []
                if not tokens or any(t not in series for t in tokens):
                    continue
                missing.difference_update(tokens)
            yield path
        _require(not missing, "INSUFFICIENT_COVERAGE")

    def _validate_file(self, path: Path) -> None:
        _concrete(path)
        firewall.validate_path_for_stage(path, "dev_train", config=self.config, approved_batch_id=self.approved_batch_id)
        _require(path.is_file(), "INSUFFICIENT_COVERAGE")

    def _batches(self, con, dataset: str, table: str, columns: Sequence[str], *,
                 optional_columns: Sequence[str] = (),
                 days: set[int] | None = None, series: tuple[str, ...] = (), batch_size: int = 65_536):
        import pyarrow as pa
        import pyarrow.parquet as pq

        _require(self.approved_batch_id and self.stage == "dev_train", "STAGE_REJECTED")
        for path in self._files(con, dataset, table, series=series):
            rel = path.relative_to(self.batch_dir / "dev_train" / dataset)
            if days:
                dates = firewall._extract_dates_strict(str(rel))
                if dates:
                    start, end = (min(dates) - _EPOCH).days, (max(dates) - _EPOCH).days
                    if not any(start <= d <= end for d in days):
                        continue
            self._validate_file(path)
            with pq.ParquetFile(path) as parquet:
                names = set(parquet.schema_arrow.names)
                _require(names.issuperset(columns))
                selected = [*columns, *(c for c in optional_columns if c in names)]
                daily = dataset == "kalshi_eye" and table == "markets" and "ts_recv" not in names
                if daily:
                    day = _listing_day(rel)
                for batch in parquet.iter_batches(batch_size=batch_size, columns=selected, use_threads=False):
                    if daily:
                        batch = batch.append_column("listing_day", pa.repeat(day, len(batch)))
                    yield batch

    def replay_events(self, *, requirements: AssignmentRequirements, contract: str,
                      tail_ns: int, batch_size: int = 65_536):
        """Read only this contract's windows, preceding initialization day and requested tails."""
        from itertools import chain
        from . import l2_stream

        req = requirements
        _require(contract in req.contracts and self.approved_batch_id == req.batch_id
                 and self.preflight_sha256 == req.preflight_sha256 and type(tail_ns) is int and tail_ns >= 0)
        windows = [(w.start_ns, w.end_ns - 1) for w in req.windows if contract in (w.contracts or req.contracts)]
        lo, hi = self.bounds_ns(req.dataset)
        _require(all(lo <= start <= end < hi for start, end in windows), "STAGE_REJECTED")
        days = {day for start, end in windows
                for day in range(max(lo // _DAY, start // _DAY - 1), min(hi // _DAY, (end + tail_ns) // _DAY + 2))}
        with self.connect_duckdb() as con:
            def events(trades):
                name = "trades" if trades else _book(req)
                columns = l2_stream.L2_COLUMNS[req.dataset, trades]
                optional = ("is_block_trade",) if trades and req.dataset == l2_stream.KALSHI else ()
                batches = self._batches(con, req.dataset, name, [c for c in columns if c not in optional],
                                        optional_columns=optional, days=days, series=req.series, batch_size=batch_size)
                return l2_stream.project_events(batches, dataset=req.dataset, trades=trades,
                                                contracts=(contract,), bounds_ns=(lo, hi))

            tape = chain(events(False), events(True) if req.mode == "maker" else ())
            return l2_stream.window_events(tape, windows_ns=windows, tail_ns=tail_ns)


_DAY = 86_400_000_000_000
_EPOCH = dt.date(1970, 1, 1)
_INFRA = "PREFLIGHT_INFRA_FAILURE"
_CODES = frozenset({
    "MISSING_MANIFEST", "BATCH_INCOMPLETE", "BATCH_MISMATCH", "INVALID_EVIDENCE",
    "STAGE_REJECTED", "INSUFFICIENT_COVERAGE", "NO_CONTRACT_DAY_OVERLAP",
    "INVALID_CONTRACT_TERMS", "MISSING_SETTLEMENT", "UNVERIFIED_AVAILABILITY",
    "MODEL_ENDS_EARLY", "ISSUE_CADENCE_MISMATCH", "MISSING_ISSUE_SLOT",
    "MISSING_TARGET_SLOT", "UNVERIFIED_PUBLICATION", "UNVERIFIED_RECEIPT",
    "INSUFFICIENT_SECOND_HALF_SUPPORT", _INFRA,
})


class AssignmentBlocked(ValueError):
    """The operational block has already been appended. Never retry the append."""

    def __init__(self, record: dict[str, Any], exit_code: int):
        super().__init__(record["payload"]["kill_reason"])
        self.record = record
        self.exit_code = exit_code


@dataclass(frozen=True)
class AssignmentResult:
    batch_id: str = ""
    preflight_sha256: str = ""
    assignment_sha256: str = ""
    reasons: tuple[str, ...] = ()
    exit_code: int = 0

    def __post_init__(self):
        if not set(self.reasons) <= _CODES or bool(self.reasons) != bool(self.exit_code):
            raise ValueError("Invalid assignment response")
        if not self.reasons and not (self.batch_id and _digest(self.preflight_sha256)
                                     and _digest(self.assignment_sha256)):
            raise ValueError("Missing verified identity")

    @property
    def passed(self) -> bool:
        return not self.reasons

    def to_dict(self) -> dict[str, Any]:
        return dict(asdict(self), passed=self.passed)


class _Rejected(ValueError):
    pass


def _require(condition: Any, code: str = "INVALID_EVIDENCE") -> None:
    if not condition:
        raise _Rejected(code)


def _digest(value: str) -> bool:
    return isinstance(value, str) and bool(re.fullmatch("[0-9a-f]{64}", value))


def _unique_object(pairs):
    obj = dict(pairs)
    _require(len(obj) == len(pairs))
    return obj


def _parse(data: bytes) -> dict[str, Any]:
    obj = json.loads(data, object_pairs_hook=_unique_object)
    _require(isinstance(obj, dict))
    return obj


@dataclass(frozen=True)
class DecisionWindow:
    start_ns: int
    end_ns: int
    contracts: tuple[str, ...] = ()

    def __post_init__(self):
        _require(type(self.start_ns) is int and type(self.end_ns) is int and self.start_ns < self.end_ns)
        _names(self.contracts)


def _names(values):
    _require(isinstance(values, tuple) and all(isinstance(v, str) and v.strip() for v in values))
    _require(len(values) == len(set(values)))


@dataclass(frozen=True)
class DatasetCoverage:
    dataset: str
    tables: tuple[str, ...]
    series: tuple[str, ...] = ()
    sports: tuple[str, ...] = ()
    min_days: int = 1

    def __post_init__(self):
        _require(isinstance(self.dataset, str) and self.dataset.strip() and self.tables)
        _require(type(self.min_days) is int and self.min_days > 0)
        for values in (self.tables, self.series, self.sports):
            _names(values)


def _arrays(raw, *keys):
    _require(isinstance(raw, dict))
    doc = dict(raw)
    for key in keys:
        if key in doc:
            _require(isinstance(doc[key], list))
            doc[key] = tuple(doc[key])
    return doc


@dataclass(frozen=True)
class AssignmentRequirements:
    batch_id: str
    preflight_sha256: str
    trial_id: str
    pack_id: str
    venue: str
    screen_stage: str
    dataset: str
    mode: str
    contracts: tuple[str, ...]
    windows: tuple[DecisionWindow, ...]
    series: tuple[str, ...] = ()
    tables: tuple[str, ...] = ()
    sports: tuple[str, ...] = ()
    min_days: int = 1
    min_days_per_half: int = 0
    require_official_settlement: bool = True
    weather: tuple[WeatherRequirement, ...] = ()
    coverage: tuple[DatasetCoverage, ...] = ()
    _canonical: bytes = field(default=b"", init=False, repr=False, compare=False)

    def __post_init__(self):
        _require(re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._-]{0,63}", self.batch_id))
        _require(_digest(self.preflight_sha256))
        _require(all(isinstance(s, str) and s.strip() for s in (self.trial_id, self.pack_id, self.venue)))
        _require(self.screen_stage in ("full_pack", "tier0_prescreen") and self.mode in ("maker", "taker"))
        _require(self.dataset in ("kalshi_eye", "pmdata_polymarket_us"), "STAGE_REJECTED")
        _require(type(self.min_days) is int and self.min_days > 0)
        _require(type(self.min_days_per_half) is int and self.min_days_per_half >= 0)
        _require(type(self.require_official_settlement) is bool)
        for values in (self.contracts, self.tables, self.series, self.sports):
            _names(values)
        _require(self.contracts and self.windows and isinstance(self.windows, tuple))
        _require(all(isinstance(w, DecisionWindow) for w in self.windows))
        _require({c for w in self.windows for c in w.contracts or self.contracts} == set(self.contracts))
        _require(isinstance(self.coverage, tuple) and all(isinstance(c, DatasetCoverage) for c in self.coverage))
        _require(isinstance(self.weather, tuple))
        if self.weather:
            from .weather import WeatherRequirement
            for item in self.weather:
                _require(isinstance(item, WeatherRequirement))
                _require(any(w.start_ns <= item.decision_ns < w.end_ns for w in self.windows))

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> AssignmentRequirements:
        doc = _arrays(raw, "contracts", "series", "tables", "sports", "windows", "weather", "coverage")
        doc["windows"] = tuple(DecisionWindow(**_arrays(w, "contracts")) for w in doc["windows"])
        doc["coverage"] = tuple(DatasetCoverage(**_arrays(c, "tables", "series", "sports"))
                                for c in doc.get("coverage", ()))
        if doc.get("weather"):
            from .weather import WeatherRequirement
            doc["weather"] = tuple(WeatherRequirement.from_dict(w) for w in doc["weather"])
        obj = cls(**doc)
        # Bind the approved document, including which optional requirements were explicit.
        object.__setattr__(obj, "_canonical", canonical_json_bytes(raw))
        return obj

    @property
    def assignment_sha256(self) -> str:
        if self._canonical:
            return hashlib.sha256(self._canonical).hexdigest()
        doc = asdict(self)
        del doc["_canonical"]
        return hashlib.sha256(canonical_json_bytes(doc)).hexdigest()


def _concrete(path: Path) -> None:
    if not path.is_absolute() or ".." in path.parts or any(c in str(path) for c in "*?[]"):
        raise PermissionError
    if any(p.is_symlink() for p in (*reversed(path.parents), path)):
        raise PermissionError


def _batch_paths(root: Path, batch_id: str, cfg: dict[str, Any]) -> tuple[Path, Path]:
    _require(root == Path(cfg["local_hub_root"]) / "batches" / batch_id, "BATCH_MISMATCH")
    manifest = root / "dev_train" / "preflight_manifest.json"
    catalog = root / "dev_train.duckdb"
    for path in (manifest, catalog):
        _concrete(path)
        firewall.validate_path_for_stage(path, "dev_train", config=cfg, approved_batch_id=batch_id)
    _require(manifest.is_file(), "MISSING_MANIFEST")
    _require(catalog.is_file(), "BATCH_INCOMPLETE")
    return manifest, catalog


def _publication(root: Path, req: AssignmentRequirements) -> None:
    cfg = firewall.load_dataset_config()
    manifest, catalog = _batch_paths(root, req.batch_id, cfg)
    path = root / "MANIFEST.json"
    _concrete(path)
    _require(path.is_file() and not (root / ".HUB_STAGE_BUILDING").exists(), "BATCH_INCOMPLETE")
    receipt = _parse(path.read_bytes())
    _require(receipt.get("schema") == "market-data-batch/v2", "BATCH_INCOMPLETE")
    stage = receipt.get("stages", {}).get("dev_train")
    _require(isinstance(stage, dict) and stage.get("views"), "BATCH_INCOMPLETE")
    _require(receipt.get("batch_id") == req.batch_id
             and receipt.get("source_manifest_sha256") == hashlib.sha256(firewall.CONFIG_PATH.read_bytes()).hexdigest()
             and stage.get("preflight_manifest") == str(manifest)
             and stage.get("duckdb_catalog") == str(catalog)
             and stage.get("preflight_sha256") == req.preflight_sha256, "BATCH_MISMATCH")
    _require(_parse(manifest.read_bytes()).get("views") == stage["views"], "BATCH_MISMATCH")


def _failure(code: str, exit_code: int = 1) -> AssignmentResult:
    return AssignmentResult(reasons=(code,), exit_code=exit_code)


def verify_assignment(batch_dir: str | Path, assignment: str | Path, **identity: str) -> AssignmentResult:
    """Host-only publication check. Pass the frozen assignment on stdin, never the receipt or ledger."""
    try:
        path = Path(assignment).absolute()
        _concrete(path)
        _require(path.is_file())
        req = AssignmentRequirements.from_dict(_parse(path.read_bytes()))
        _require(all(getattr(req, field_name) == value for field_name, value in identity.items()), "BATCH_MISMATCH")
        root = Path(batch_dir)
        _publication(root, req)
    except _Rejected as exc:
        return _failure(exc.args[0])
    except PermissionError:
        return _failure("STAGE_REJECTED")
    except (OSError, ValueError, KeyError, AttributeError, TypeError, OverflowError, RecursionError):
        return _failure("INVALID_EVIDENCE")

    script = Path(__file__).resolve().parents[2] / "scripts" / "sandbox.sh"
    try:
        proc = subprocess.run(
            [str(script), "--mode=build", "--stage=dev_train", "--batch", req.batch_id, "--",
             "python", "-B", "-P", "-c", "from pm_harness.preflight import _sandbox_check; _sandbox_check()"],
            input=req._canonical, capture_output=True,
            env=dict(os.environ, PM_MARKET_DATA_HUB=str(root.parent.parent)),
        )
        if proc.returncode:
            return _failure(_INFRA, proc.returncode if proc.returncode in (42, 46) else 1)
        doc = _parse(proc.stdout)
        result = AssignmentResult(**dict(doc, reasons=tuple(doc["reasons"])))
        if result.passed and (result.batch_id, result.preflight_sha256, result.assignment_sha256) != (
            req.batch_id, req.preflight_sha256, req.assignment_sha256,
        ):
            return _failure("BATCH_MISMATCH")
        return result
    except (OSError, ValueError, KeyError, TypeError):
        return _failure(_INFRA)


def _sandbox_check() -> None:
    req = AssignmentRequirements.from_dict(_parse(sys.stdin.buffer.read()))
    result = check_assignment(
        Path(os.environ["PM_MARKET_DATA_BATCH"]), approved_batch_id=req.batch_id,
        expected_preflight_sha256=req.preflight_sha256, requirements=req,
    )
    print(json.dumps(asdict(result)))


def _validate_spans(doc, cfg):
    def validate(entry, parent):
        span = entry.get("observed_dates")
        days = entry["covered_days"]
        _require(type(days) is int and days >= 0 and type(entry["rows"]) is int and entry["rows"] >= 0)
        if entry["rows"] or days:
            _require(span and parent and parent[0] <= span[0] <= span[1] <= parent[1])
            width = (dt.date.fromisoformat(span[1]) - dt.date.fromisoformat(span[0])).days + 1
            _require(1 <= days <= width and (days == 1) == (width == 1))

    for name, ds in doc["datasets"].items():
        _require(ds["allowed_dates"] == cfg["datasets"][name]["dev_train"], "STAGE_REJECTED")
        for table in ds["tables"].values():
            validate(table, ds["observed_dates"])
            for field_name in ("series", "sports"):
                for entry in table[field_name].values():
                    validate(entry, table["observed_dates"])


def _book(req: AssignmentRequirements) -> str:
    return "book_l2" if req.dataset == "kalshi_eye" else "l2"


def _required_days(ctx, req):
    lo, hi = ctx.bounds_ns(req.dataset)
    days = {c: set() for c in req.contracts}
    for w in req.windows:
        _require(lo <= w.start_ns < w.end_ns <= hi, "STAGE_REJECTED")
        for contract in w.contracts or req.contracts:
            days[contract].update(range(w.start_ns // _DAY, (w.end_ns - 1) // _DAY + 1))
    all_days = set.union(*days.values())
    midpoint = (min(all_days) + max(all_days) + 1) // 2
    for required in days.values():
        _require(len(required) >= req.min_days, "INSUFFICIENT_COVERAGE")
        first = sum(d < midpoint for d in required)
        _require(first >= req.min_days_per_half, "INSUFFICIENT_COVERAGE")
        _require(len(required) - first >= req.min_days_per_half, "INSUFFICIENT_SECOND_HALF_SUPPORT")
    return {(i, c, d) for i, w in enumerate(req.windows) for c in w.contracts or req.contracts
            for d in range(w.start_ns // _DAY, (w.end_ns - 1) // _DAY + 1)}


def _manifest_coverage(ctx, req):
    for need in req.coverage:
        _require(ctx.config["datasets"].get(need.dataset, {}).get("dev_train"), "STAGE_REJECTED")
        result = _coverage(ctx.manifest, req.batch_id, need.dataset, need.tables, need.series, need.sports,
                           need.min_days, False, False, False)
        _require(result.passed, "INSUFFICIENT_COVERAGE")
    maker = req.mode == "maker"
    tables = set(req.tables) | {_book(req)}
    if maker:
        tables.add("trades")
    result = _coverage(ctx.manifest, req.batch_id, req.dataset, sorted(tables), req.series, req.sports,
                       req.min_days, maker, req.require_official_settlement, True)
    for reason in result.reasons:
        if reason.startswith(("MISSING_MARKETS:", "MISSING_FEE_METADATA:")):
            raise _Rejected("INVALID_CONTRACT_TERMS")
        if reason.startswith("MISSING_SETTLEMENTS:"):
            raise _Rejected("MISSING_SETTLEMENT")
        raise _Rejected("INSUFFICIENT_COVERAGE")
    if not maker:
        return
    ds = ctx.manifest["datasets"][req.dataset]
    caps = ds["capabilities"]
    overlap = caps.get("book_trade_overlap_days")
    _require(isinstance(overlap, dict) and overlap and set(overlap) == set(caps["book_trade_series"])
             and not set(overlap).intersection(caps["book_without_trade_series"]), "INSUFFICIENT_COVERAGE")

    def check_overlap(count, book, trades):
        _require(type(count) is int and count > 0 and book and trades, "INSUFFICIENT_COVERAGE")
        for entry in (book, trades):
            _require(entry["rows"] and count <= entry["covered_days"], "INSUFFICIENT_COVERAGE")
        start, end = zip(book["observed_dates"], trades["observed_dates"])
        width = (dt.date.fromisoformat(min(end)) - dt.date.fromisoformat(max(start))).days + 1
        _require(count <= width, "INSUFFICIENT_COVERAGE")

    book, trades = ds["tables"][_book(req)], ds["tables"]["trades"]
    total = caps["book_trade_overlap_days_total"]
    check_overlap(total, book, trades)
    for series, count in overlap.items():
        check_overlap(count, book["series"].get(series), trades["series"].get(series))
        _require(count <= total, "INSUFFICIENT_COVERAGE")
    for series in req.series:
        _require(overlap.get(series, 0) >= req.min_days, "INSUFFICIENT_COVERAGE")


def _contract_days(ctx, con, req, table, required):
    import pyarrow as pa
    import pyarrow.compute as pc
    from .l2_stream import CLOCK_COLUMNS, bounded_batch

    columns = CLOCK_COLUMNS[req.dataset]
    contract, receipt, _ = columns
    keys = set()
    days = {day for _, _, day in required}
    bounds = ctx.bounds_ns(req.dataset)
    series = req.series
    if req.mode == "maker" and not series:
        series = tuple(ctx.manifest["datasets"][req.dataset]["capabilities"]["book_trade_series"])
    for raw in ctx._batches(con, req.dataset, table, columns, days=days, series=series):
        batch = bounded_batch(raw, dataset=req.dataset, bounds_ns=bounds, contracts=req.contracts)
        if not len(batch):
            continue
        clock = batch[receipt]
        # Collapse to distinct keys in Arrow, before materializing anything as Python objects.
        for i, w in enumerate(req.windows):
            mask = pc.and_(pc.greater_equal(clock, w.start_ns), pc.less(clock, w.end_ns))
            if w.contracts:
                mask = pc.and_(mask, pc.is_in(batch[contract], value_set=pa.array(w.contracts)))
            subset = batch.filter(mask)
            if len(subset):
                pairs = pa.table({"contract": subset[contract], "day": pc.divide(subset[receipt], _DAY)})
                distinct = pairs.group_by(["contract", "day"], use_threads=False).aggregate([])
                keys.update((i, c, d) for c, d in zip(distinct["contract"].to_pylist(), distinct["day"].to_pylist()))
    return keys


def _project_rows(batches, key, values, *, table=None):
    import pyarrow as pa
    import pyarrow.compute as pc

    # Only metadata is rewritten by the publisher. Execution uses bounded_batch.
    units = {"ns": 1, "us": 1_000}
    if key == "market_slug" and table == "markets":
        units["ms"] = 1_000_000
    for batch in batches:
        batch = batch.filter(pc.is_in(batch[key], value_set=pa.array(values)))
        for i, column in enumerate(batch.schema):
            if key == "station" and column.name in ("received_ns", "published_ns"):
                _require(column.type == pa.int64())
            if key == "station" and "published_utc" in batch.schema.names and column.name in (
                "runtime_utc", "valid_utc", "published_utc",
            ):
                _require(column.type == pa.timestamp("us", tz="UTC"))
            if pa.types.is_timestamp(column.type):
                _require(column.type.tz == "UTC" and column.type.unit in units)
                clock = batch[i].view(pa.int64())
                scale = units[column.type.unit]
                batch = batch.set_column(i, column.name, pc.multiply_checked(clock, scale) if scale > 1 else clock)
        yield from batch.to_pylist()


_STRIKES = ("strike_type", "floor_strike", "cap_strike")
_TERMS = ("open_ts", "close_ts", *_STRIKES, "rules_primary", "rules_secondary")
_PM_TIMES = ("market_start", "market_end", "record_start", "record_end")


def _listing_day(path: Path) -> int | None:
    dates = {part[5:] for part in path.parts[:-1] if part.startswith("date=")}
    if match := re.fullmatch(r"markets-(\d{4}-\d{2}-\d{2})", path.stem):
        dates.add(match[1])
    if len(dates) == 1:
        return (dt.date.fromisoformat(dates.pop()) - _EPOCH).days
    return None


def _check_strike(row):
    strike = row["strike_type"]
    above = ("greater", "greater_or_equal", "between")
    below = ("less", "less_or_equal", "between")
    _require(strike in (*above, *below, "structured", "custom"))
    for name, required in (("floor_strike", above), ("cap_strike", below)):
        if strike in required or row.get(name) is not None:
            value = Decimal(str(row[name]))
            _require(value.is_finite())
            row[name] = value
    if strike == "between":
        _require(row["floor_strike"] <= row["cap_strike"])


def _pm_terms(row, lo, hi, start, end, mode):
    if any(key in row for key in _PM_TIMES):
        opened, closed, first, last = (row[key] for key in _PM_TIMES)
        _require(all(type(row[k]) is int for k in _PM_TIMES) and lo <= first <= start < end <= last < hi)
        _require(row.setdefault("open_ts", opened) == opened and row.setdefault("close_ts", closed) == closed)
        for field in ("question", "title"):
            _require(isinstance(row[field], str) and row[field].strip())
        if "strike_type" in row:
            _check_strike(row)
    else:
        _require(isinstance(row["rules_primary"], str) and row["rules_primary"].strip())
        _check_strike(row)

    if "yes_outcome" in row or "no_outcome" in row:
        yes, no = row["yes_outcome"], row["no_outcome"]
        _require(isinstance(yes, str) and isinstance(no, str) and yes.strip() and no.strip()
                 and yes.strip().casefold() != no.strip().casefold())

    # Binary outcomes alone say nothing about the straight versus combo fee schedule.
    kind = row.get("market_type")
    if kind is not None:
        _require(isinstance(kind, str))
        kind = kind.strip().casefold()
    if kind in ("moneyline", "spreads", "totals", "straight"):
        _require(row.setdefault("is_combo", False) is False)
    elif kind in ("combo", "parlay"):
        _require(row.get("is_combo") is True)
    _require(type(row.get("is_combo")) is bool)
    venue_physics.polymarket_us_fee(1, "0.50", role=mode, is_combo=row["is_combo"])


def _check_terms(ctx, con, req):
    from .l2_stream import CLOCK_COLUMNS, KALSHI

    key = CLOCK_COLUMNS[req.dataset][0]
    kalshi = req.dataset == KALSHI
    lo, hi = ctx.bounds_ns(req.dataset)
    terms = {}
    available = set()
    windows = {c: [w for w in req.windows if c in (w.contracts or req.contracts)] for c in req.contracts}
    spans = {c: (min(w.start_ns for w in ws), max(w.end_ns for w in ws)) for c, ws in windows.items()}
    if kalshi:
        columns = (key, *_TERMS, "fee_type", "fee_multiplier")
        optional = ("ts_recv",)
    else:
        columns = (key,)
        optional = ("ts_recv", *_TERMS, "is_combo", *_PM_TIMES, "question", "title",
                    "market_type", "yes_outcome", "no_outcome", "exchange", "event_slug")
    try:
        batches = ctx._batches(con, req.dataset, "markets", columns, optional_columns=optional)
        for row in _project_rows(batches, key, req.contracts, table="markets"):
            contract = row[key]
            start, end = spans[contract]
            if "ts_recv" in row:
                received = row.pop("ts_recv")
                _require(type(received) is int and lo <= received < hi)
                if received > end:
                    continue
                if received <= start:
                    available.add(contract)
            elif kalshi:
                day = row.pop("listing_day")
                _require(type(day) is int and lo <= day * _DAY < hi)
                if day > end // _DAY:
                    continue
                if day <= start // _DAY:
                    available.add(contract)
            else:
                _require("record_start" in row)
                available.add(contract)

            if kalshi:
                _require(isinstance(row["rules_primary"], str) and row["rules_primary"].strip())
                _check_strike(row)
                mult = Decimal(str(row["fee_multiplier"]))
                _require(mult.is_finite())
                venue_physics.resolve_kalshi_event_fee(
                    1, "0.50", role=req.mode, fee_type=row["fee_type"], fee_multiplier=mult,
                )
            else:
                _pm_terms(row, lo, hi, start, end, req.mode)

            opened, close = row["open_ts"], row["close_ts"]
            _require(type(opened) is int and type(close) is int and lo <= opened <= start < end <= close < hi)
            for source in req.weather:
                if any(w.start_ns <= source.decision_ns < w.end_ns for w in windows[contract]):
                    _require(source.expiry_ns is None or source.expiry_ns <= close)
            _require(terms.setdefault(contract, row) == row)
        _require(available == set(req.contracts))
    except (KeyError, TypeError, AttributeError, ValueError, InvalidOperation) as exc:
        if isinstance(exc, _Rejected) and exc.args[0] != "INVALID_EVIDENCE":
            raise
        raise _Rejected("INVALID_CONTRACT_TERMS") from exc

    if not req.require_official_settlement:
        return
    outcomes = {}
    columns = (key, "settlement_ts", "ts_recv", "result", "settlement_value")
    if kalshi:
        columns += ("close_ts", "strike_type")
    try:
        batches = ctx._batches(con, req.dataset, "settlements", columns,
                               optional_columns=("floor_strike", "cap_strike") if kalshi else ())
        for row in _project_rows(batches, key, req.contracts, table="settlements"):
            contract, result = row[key], row["result"]
            settled, received = row["settlement_ts"], row["ts_recv"]
            market = terms[contract]
            if kalshi:
                _check_strike(row)
                _require(type(row["close_ts"]) is int and row["close_ts"] == market["close_ts"]
                         and all(row.get(k) == market[k] for k in _STRIKES))
            _require(type(settled) is int and type(received) is int and market["close_ts"] <= settled <= received < hi)
            _require(result in ("yes", "no") and Decimal(str(row["settlement_value"])) == int(result == "yes"))
            _require(outcomes.setdefault(contract, result) == result)
        _require(set(outcomes) == set(req.contracts))
    except (KeyError, ValueError, TypeError, InvalidOperation) as exc:
        if isinstance(exc, _Rejected) and exc.args[0] != "INVALID_EVIDENCE":
            raise
        raise _Rejected("MISSING_SETTLEMENT") from exc


def _weather_checks(ctx, con, requirements):
    from . import weather

    if not requirements:
        return ()
    offsets = {}
    for req in requirements:
        offset = req.standard_utc_offset_minutes
        if offset is not None:
            for station in req.stations:
                _require(offsets.setdefault(station, offset) == offset)
    _require("weather_free" in ctx.manifest["datasets"], "INSUFFICIENT_COVERAGE")
    lo, hi = ctx.bounds_ns("weather_free")
    reasons = set()
    bulletins = weather.NbmBulletins()
    for req in requirements:
        columns = weather.weather_columns(req.source, req.variable)
        if req.source in ("iem_asos_1m", "iem_cli"):
            day = (dt.date.fromisoformat(req.climate_date) - _EPOCH).days
            days = {day, day + 1, day - 1}
        else:
            _require(lo <= req.first_issue_ns <= req.last_issue_ns < hi, "STAGE_REJECTED")
            days = set(range(req.first_issue_ns // _DAY, req.last_issue_ns // _DAY + 1))
        batches = ctx._batches(con, "weather_free", req.source, columns, days=days,
                               optional_columns=weather.optional_weather_columns(req.source))
        rows = _project_rows(batches, "station", req.stations)
        reasons.update(weather.check_weather(rows, requirement=req, start_ns=lo, end_ns=hi,
                                             bulletins=bulletins))
    return tuple(sorted(reasons))


def check_assignment(
    batch_dir: Path,
    *,
    approved_batch_id: str,
    expected_preflight_sha256: str,
    requirements: AssignmentRequirements,
) -> AssignmentResult:
    """Check one approved assignment inside the positive-allowlist development sandbox."""
    req = requirements
    try:
        _require(approved_batch_id == req.batch_id and expected_preflight_sha256 == req.preflight_sha256,
                 "BATCH_MISMATCH")
        ctx = BatchContext(batch_dir, stage="dev_train", approved_batch_id=approved_batch_id,
                           expected_preflight_sha256=expected_preflight_sha256)
        _require(ctx.config["datasets"][req.dataset]["venue"] == req.venue, "BATCH_MISMATCH")
        required = _required_days(ctx, req)
        _manifest_coverage(ctx, req)
        with ctx.connect_duckdb() as con:
            views = con.execute("SELECT view_name FROM duckdb_views() WHERE schema_name='main' AND NOT internal").fetchall()
            _require(sorted(v for v, in views) == ctx.manifest["views"], "BATCH_MISMATCH")
            # Primary projections prune by series and day, so cannot verify supplemental coverage.
            projected = {_book(req), "markets"}
            if req.mode == "maker":
                projected.add("trades")
            if req.require_official_settlement:
                projected.add("settlements")
            for need in (req, *req.coverage):
                for table in need.tables:
                    meta = ctx.manifest["datasets"][need.dataset]["tables"][table]
                    if need is req and (table in projected or meta["format"] != "parquet"):
                        continue
                    series = need.series if need is not req and meta["series"] else ()
                    for path in ctx._files(con, need.dataset, table, series=series):
                        ctx._validate_file(path)
            book = _contract_days(ctx, con, req, _book(req), required)
            if req.mode == "maker":
                trades = _contract_days(ctx, con, req, "trades", required)
                _require(required <= book & trades, "NO_CONTRACT_DAY_OVERLAP")
            else:
                _require(required <= book, "INSUFFICIENT_COVERAGE")
            _check_terms(ctx, con, req)
            reasons = _weather_checks(ctx, con, req.weather)
            if reasons:
                return AssignmentResult(reasons=reasons, exit_code=1)
        return AssignmentResult(approved_batch_id, expected_preflight_sha256, req.assignment_sha256)
    except _Rejected as exc:
        return _failure(exc.args[0])
    except PermissionError:
        return _failure("STAGE_REJECTED")
    except FileNotFoundError:
        return _failure("MISSING_MANIFEST")
    except (ValueError, TypeError, AttributeError, IndexError, KeyError, OverflowError, InvalidOperation):
        return _failure("INVALID_EVIDENCE")
    except (ImportError, OSError):
        return _failure(_INFRA)
