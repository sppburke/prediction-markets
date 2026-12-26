"""Fast (<100 ms) zero-scan batch preflight validator and read-only DuckDB context helper."""
from __future__ import annotations

from dataclasses import dataclass
import json
import os
from pathlib import Path
from typing import Any, Sequence

from . import firewall, registration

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


def load_preflight_manifest(batch_dir: str | Path, stage: str = "dev_train") -> dict[str, Any]:
    """Load and firewall-verify `<batch_dir>/<stage>/preflight_manifest.json` without scanning market data."""
    norm_stage = firewall.normalize_stage(stage)
    stage_folder = "sealed_holdout" if norm_stage == "holdout" else norm_stage
    root = Path(batch_dir)
    pf_path = root / stage_folder / "preflight_manifest.json"
    if pf_path.is_symlink() or not pf_path.is_file():
        raise FileNotFoundError(f"Missing stage preflight manifest: {pf_path}")
    raw = pf_path.read_text(encoding="utf-8")
    if norm_stage == "dev_train":
        leaks = registration.find_oos_leaks(raw)
        if leaks:
            raise PermissionError(f"OOS/holdout leak inside dev_train preflight manifest: {', '.join(leaks)}")
    doc = json.loads(raw)
    if doc.get("schema") != EXPECTED_PREFLIGHT_SCHEMA:
        raise ValueError(f"Unexpected preflight schema: {doc.get('schema')!r}")
    if doc.get("stage") != stage_folder:
        raise ValueError(f"Preflight stage mismatch: expected {stage_folder!r}, got {doc.get('stage')!r}")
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
) -> PreflightResult:
    """Validate dataset, table, series/sport, and capability readiness before strategy implementation."""
    doc = load_preflight_manifest(batch_dir, stage=stage)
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
        elif int(t_info.get("covered_days", 0)) < min_days:
            reasons.append(
                f"INSUFFICIENT_DAYS:{dataset}.{t}:{t_info.get('covered_days', 0)}<{min_days}"
            )

    if require_markets and not caps.get("has_markets", False):
        reasons.append(f"MISSING_MARKETS:{dataset}")
    if require_official_settlement and not caps.get("has_settlements", False):
        reasons.append(f"MISSING_SETTLEMENTS:{dataset}")

    book_trade = set(caps.get("book_trade_series", []))
    book_no_trade = set(caps.get("book_without_trade_series", []))

    for ser in series:
        found_days = 0
        for t_name in (tables or tuple(ds_tables.keys())):
            t_info = ds_tables.get(t_name, {})
            ser_map = t_info.get("series", {})
            if ser in ser_map:
                found_days = max(found_days, int(ser_map[ser].get("covered_days", 0)))
        if found_days < min_days:
            reasons.append(f"MISSING_OR_THIN_SERIES:{dataset}:{ser}:{found_days}<{min_days}")
        if require_maker_replay and ser not in book_trade:
            code = "NO_MATCHING_TRADE_SERIES" if ser in book_no_trade else "NO_BOOK_TRADE_OVERLAP"
            reasons.append(f"{code}:{dataset}:{ser}")

    for sp in sports:
        sp_days = 0
        for t_info in ds_tables.values():
            sp_map = t_info.get("sports", {})
            if sp in sp_map:
                sp_days = max(sp_days, int(sp_map[sp].get("covered_days", 0)))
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
