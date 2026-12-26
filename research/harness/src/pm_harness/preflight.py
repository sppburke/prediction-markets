"""Fast (<100 ms) zero-scan batch preflight validator and read-only DuckDB context helper."""
from __future__ import annotations

from dataclasses import dataclass
import datetime as dt
import json
import os
from pathlib import Path
from typing import Any, Sequence

from . import firewall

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
    doc = json.loads(pf_path.read_text(encoding="utf-8"))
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
    batch_id = str(doc.get("batch_id", Path(batch_dir).name))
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
        else:
            raw_tables = tuple(tables) if tables else tuple(ds_tables.keys())
            # Global metadata tables (`markets`, `settlements`) are not partitioned by series; check
            # per-series coverage strictly on series-bearing data tables.
            req_tables = tuple(t for t in raw_tables if t not in global_meta_tables)
            if not req_tables:
                req_tables = raw_tables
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

    def __init__(self, batch_dir: str | Path | None = None, *, stage: str | None = None) -> None:
        raw_batch = batch_dir or os.environ.get("PM_MARKET_DATA_BATCH")
        if not raw_batch:
            raise ValueError("Batch directory not provided and PM_MARKET_DATA_BATCH is unset")
        self.batch_dir = Path(raw_batch)
        self.stage = firewall.normalize_stage(stage or os.environ.get("PM_HARNESS_STAGE", "dev_train"))
        self.stage_folder = "sealed_holdout" if self.stage == "holdout" else self.stage
        self.manifest = load_preflight_manifest(self.batch_dir, stage=self.stage)

    def require(self, *, dataset: str, **kwargs: Any) -> PreflightResult:
        res = check_preflight(self.batch_dir, stage=self.stage, dataset=dataset, **kwargs)
        if not res.passed:
            raise RuntimeError(f"BLOCKED_DATA ({res.batch_id}/{res.stage}): {', '.join(res.reasons)}")
        return res

    def connect_duckdb(self, *, memory_limit: str = "2GB", threads: int = 1, temp_dir: str = "/tmp/duckdb_pm") -> Any:
        import duckdb

        db_path = self.batch_dir / f"{self.stage_folder}.duckdb"
        if not db_path.is_file():
            raise FileNotFoundError(f"Missing read-only DuckDB catalog: {db_path}")
        con = duckdb.connect(str(db_path), read_only=True)
        con.execute("SET TimeZone = 'UTC'")
        con.execute(f"SET temp_directory = '{temp_dir}'")
        con.execute(f"SET memory_limit = '{memory_limit}'")
        con.execute(f"SET threads = {max(1, int(threads))}")
        return con
