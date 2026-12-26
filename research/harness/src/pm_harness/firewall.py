"""Fail-closed 3-way split firewall and strict outcome-blind execution_physics.v1 contract validator."""
from __future__ import annotations

import calendar
import datetime as dt
import json
from pathlib import Path
import re
from typing import Any

CONFIG_PATH = Path(__file__).resolve().parents[2] / "configs" / "datasets.json"
VALID_STAGES = frozenset({"dev_train", "private_exam", "holdout", "sealed_holdout"})
DATE_RE = re.compile(r"(?<!\d)(20\d{2})[-_/]?(\d{2})[-_/]?(\d{2})(?!\d)")
SLASH_DATE_RE = re.compile(r"(?<!\d)(20\d{2})/(\d{2})/(\d{2})(?!\d)")
MONTH_PART_RE = re.compile(r"^(?:date=)?(20\d{2})-(0[1-9]|1[0-2])$")
BI5_TICK_RE = re.compile(r"(?:^|/)(20\d{2})/(\d{2})/(\d{2})_ticks\.bi5$")
BI5_CANDLE_RE = re.compile(r"(?:^|/)(20\d{2})/(\d{2})_candles_[^/]+\.bi5$")
BI5_DAILY_CANDLE_RE = re.compile(r"(?:^|/)(20\d{2})/(\d{2})/(\d{2})/(?:BID|ASK)_candles_[^/]+\.bi5$")

APPROVED_EXECUTION_VENUES = frozenset({"kalshi", "polymarket_us", "kalshi_perp", "cryptocom_spot"})

# Closed 7-key outcome-blind mechanical execution profile (zero timestamps, counts, slippage, or free text).
EXECUTION_PHYSICS_ALLOWED_KEYS = frozenset({
    "schema",
    "venue",
    "spread_ticks_p95",
    "entry_effective_ms_p50",
    "entry_effective_ms_p95",
    "cancel_effective_ms_p50",
    "cancel_effective_ms_p95",
})

FORBIDDEN_OUTCOME_SUBSTRINGS = (
    "pnl", "profit", "loss", "win_rate", "winrate", "equity",
    "sharpe", "return", "roi", "side_outcome", "trade_outcome",
    "balance", "drawdown", "kelly_posterior", "shelved", "cusum",
    "markout", "slippage",
)


def normalize_stage(stage: str) -> str:
    if stage not in VALID_STAGES:
        raise ValueError(f"Unknown stage {stage!r}; expected one of {sorted(VALID_STAGES)}")
    return "holdout" if stage == "sealed_holdout" else stage


def load_dataset_config(config_path: Path = CONFIG_PATH) -> dict[str, Any]:
    return json.loads(config_path.read_text(encoding="utf-8"))


def _extract_dates_strict(rel_subpath: str) -> list[dt.date]:
    """Extract all calendar dates from a dataset-relative path, failing closed on invalid dates.

    Supports:
      - Dukascopy 0-based BI5 ticks (`YYYY/MM/DD_ticks.bi5`), daily BID/ASK candles
        (`YYYY/MM/DD/{BID,ASK}_candles_*.bi5`), and monthly candles (`YYYY/MM_candles_*.bi5`).
      - Hierarchical slash dates (`YYYY/MM/DD`), standard daily dates (`date=YYYY-MM-DD`, `YYYY-MM-DD`,
        `YYYYMMDD`), and monthly partitions (`YYYY-MM`, expanded to `[first_day, last_day]`).
    """
    posix = rel_subpath.replace("\\", "/")
    if posix.lower().endswith(".bi5"):
        m_tick = BI5_TICK_RE.search(posix)
        if m_tick:
            y, m0, d = int(m_tick.group(1)), int(m_tick.group(2)), int(m_tick.group(3))
            if not 0 <= m0 <= 11:
                raise PermissionError(f"Invalid zero-based BI5 month {m0:02d} in path: {rel_subpath}")
            try:
                return [dt.date(y, m0 + 1, d)]
            except ValueError as exc:
                raise PermissionError(f"Invalid BI5 calendar date in path {rel_subpath}: {exc}") from exc

        m_daily = BI5_DAILY_CANDLE_RE.search(posix)
        if m_daily:
            y, m0, d = int(m_daily.group(1)), int(m_daily.group(2)), int(m_daily.group(3))
            if not 0 <= m0 <= 11:
                raise PermissionError(f"Invalid zero-based BI5 month {m0:02d} in path: {rel_subpath}")
            try:
                return [dt.date(y, m0 + 1, d)]
            except ValueError as exc:
                raise PermissionError(f"Invalid BI5 daily candle date in path {rel_subpath}: {exc}") from exc

        m_candle = BI5_CANDLE_RE.search(posix)
        if m_candle:
            y, m0 = int(m_candle.group(1)), int(m_candle.group(2))
            if not 0 <= m0 <= 11:
                raise PermissionError(f"Invalid zero-based BI5 month {m0:02d} in path: {rel_subpath}")
            month = m0 + 1
            last_day = calendar.monthrange(y, month)[1]
            return [dt.date(y, month, 1), dt.date(y, month, last_day)]

        raise PermissionError(f"Unsupported Dukascopy BI5 layout in path: {rel_subpath}")

    found: list[dt.date] = []
    # 1. Hierarchical slash dates across adjacent path components (e.g. `2026/11/30/file.parquet`)
    for y, m, d in SLASH_DATE_RE.findall(posix):
        try:
            found.append(dt.date(int(y), int(m), int(d)))
        except ValueError as exc:
            raise PermissionError(f"Invalid hierarchical date {y}/{m}/{d} in path {rel_subpath}: {exc}") from exc

    # 2. Per-component daily dates AND explicit monthly partitions (`2026-12` -> [2026-12-01, 2026-12-31])
    for part in Path(posix).parts:
        m_mon = MONTH_PART_RE.match(part)
        if m_mon:
            yr, mo = int(m_mon.group(1)), int(m_mon.group(2))
            last_day = calendar.monthrange(yr, mo)[1]
            found.append(dt.date(yr, mo, 1))
            found.append(dt.date(yr, mo, last_day))
            continue
        for y, m, d in DATE_RE.findall(part):
            try:
                found.append(dt.date(int(y), int(m), int(d)))
            except ValueError as exc:
                raise PermissionError(f"Invalid calendar date {y}-{m}-{d} in path {rel_subpath}: {exc}") from exc

    # Deduplicate preserving order
    return list(dict.fromkeys(found))


def _match_registered_dataset(norm: str, cfg: dict[str, Any]) -> tuple[str, dict[str, Any], str, str] | None:
    """Resolve Layer-3 local/batches/, Layer-2 local/clean/, or Layer-1 raw path to (ds_name, meta, rel, layer)."""
    datasets = cfg.get("datasets", {})
    hub_raw = cfg.get("local_hub_root")
    hub = str(Path(hub_raw).resolve(strict=False)) if hub_raw else None

    if hub:
        batch_prefix = hub + "/batches/"
        if norm.startswith(batch_prefix):
            parts = norm[len(batch_prefix) :].split("/", 3)
            if len(parts) >= 3 and parts[1] in {"dev_train", "private_exam", "sealed_holdout"}:
                if parts[2] == "preflight_manifest.json" and len(parts) == 3:
                    return None
                if parts[2] in datasets:
                    return parts[2], datasets[parts[2]], parts[3] if len(parts) > 3 else "", "batch"
            return None

        clean_prefix = hub + "/clean/"
        if norm.startswith(clean_prefix):
            rel_clean = norm[len(clean_prefix) :]
            unclean = hub + "/" + rel_clean
            if (rel_clean == "prediction-markets/native" or rel_clean.startswith("prediction-markets/native-")) and "native_live" in datasets:
                parts = rel_clean.split("/", 2)
                return "native_live", datasets["native_live"], parts[2] if len(parts) > 2 else "", "clean"
            if rel_clean.startswith("prediction-markets/tickfoundry-") and "tickfoundry_kalshi" in datasets:
                parts = rel_clean.split("/", 2)
                return "tickfoundry_kalshi", datasets["tickfoundry_kalshi"], parts[2] if len(parts) > 2 else "", "clean"
            for ds_name, meta in datasets.items():
                root = str(Path(meta["path"]).resolve(strict=False))
                if unclean == root:
                    return ds_name, meta, "", "clean"
                if unclean.startswith(root + "/"):
                    return ds_name, meta, unclean[len(root) + 1 :], "clean"
                if unclean.startswith(root + "-"):
                    rest = unclean[len(root) :]
                    sub = rest.split("/", 1)[1] if "/" in rest else ""
                    return ds_name, meta, sub, "clean"

    for ds_name, meta in datasets.items():
        root = str(Path(meta["path"]).resolve(strict=False))
        if norm == root:
            return ds_name, meta, "", "raw"
        if norm.startswith(root + "/"):
            return ds_name, meta, norm[len(root) + 1 :], "raw"
    return None


def _validate_batch_stage(
    norm: str,
    stage: str,
    cfg: dict[str, Any],
    *,
    approved_batch_id: str | None = None,
) -> bool:
    """Fail-closed stage guard on Layer-3 /mnt/data/market-data/local/batches/<batch_id>/ paths."""
    hub_raw = cfg.get("local_hub_root")
    if not hub_raw:
        return False
    hub = str(Path(hub_raw).resolve(strict=False))
    batch_prefix = hub + "/batches/"
    if not norm.startswith(batch_prefix):
        return False
    parts = norm[len(batch_prefix) :].split("/")
    if len(parts) < 2 or not parts[0]:
        raise PermissionError(f"Bare batches directory access blocked in stage={stage}: {norm}")
    batch_id = parts[0]
    if approved_batch_id is not None and batch_id != approved_batch_id:
        raise PermissionError(
            f"Batch {batch_id!r} blocked in stage={stage}; only approved batch {approved_batch_id!r} is permitted"
        )
    entry = parts[1].lower()
    if entry == "manifest.json":
        raise PermissionError(f"Aggregate host MANIFEST.json is concealed in stage={stage}: {norm}")

    if stage == "dev_train":
        allowed = {"dev_train", "dev_train.duckdb", "pmticks_dev_train"}
        if entry not in allowed:
            raise PermissionError(f"Batch artifact {entry!r} blocked in dev_train: {norm}")
    elif stage == "private_exam":
        allowed = {"private_exam", "private_exam.duckdb", "pmticks_private_exam"}
        if entry not in allowed:
            raise PermissionError(f"Batch artifact {entry!r} blocked in private_exam: {norm}")
    elif stage == "holdout":
        allowed = {"sealed_holdout", "sealed_holdout.duckdb", "pmticks_sealed_holdout"}
        if entry not in allowed:
            raise PermissionError(f"Batch artifact {entry!r} blocked in holdout: {norm}")

    if entry.endswith(".duckdb") or entry.startswith("pmticks_"):
        return True
    if len(parts) == 3 and parts[2] == "preflight_manifest.json":
        return True
    if len(parts) >= 3:
        datasets = cfg.get("datasets", {})
        if parts[2] not in datasets:
            raise PermissionError(f"Unregistered batch dataset {parts[2]!r} blocked in stage={stage}: {norm}")
    return False


def validate_path_for_stage(
    path: str | Path,
    stage: str,
    *,
    config: dict[str, Any] | None = None,
    approved_batch_id: str | None = None,
) -> None:
    """Fail-closed path validation against dev_train / private_exam / holdout boundaries."""
    norm_stage = normalize_stage(stage)
    cfg = config or load_dataset_config()
    norm = str(Path(path).resolve(strict=False))
    low = norm.lower()

    for secret_marker in ("/.env", ".ssh/", "rclone.conf", "credentials"):
        if secret_marker in low:
            raise PermissionError(f"Secret/credential path blocked in stage={norm_stage}: {norm}")

    if norm_stage == "dev_train":
        for bad in cfg.get("forbidden_in_dev_train_substrings", []):
            if bad.lower() in low:
                raise PermissionError(f"Path blocked in dev_train (matched {bad!r}): {norm}")

    if _validate_batch_stage(norm, norm_stage, cfg, approved_batch_id=approved_batch_id):
        if any(ch in norm for ch in "*?["):
            raise PermissionError(f"Wildcard glob path blocked in stage={norm_stage}: {norm}")
        return

    matched = _match_registered_dataset(norm, cfg)
    if matched is None:
        hub_raw = cfg.get("local_hub_root")
        if hub_raw:
            hub = str(Path(hub_raw).resolve(strict=False))
            if norm == hub or norm.startswith(hub + "/"):
                raise PermissionError(f"Unregistered market-data hub path blocked in stage={norm_stage}: {norm}")
        return

    ds_name, meta, rel_subpath, layer = matched
    if norm_stage in ("dev_train", "private_exam") and any(ch in norm for ch in "*?["):
        raise PermissionError(
            f"Wildcard glob path blocked in stage={norm_stage} for {ds_name!r} "
            f"(use concrete dated paths or staged batch views): {norm}"
        )
    dates = _extract_dates_strict(rel_subpath)
    if layer == "clean" and norm_stage in ("dev_train", "private_exam") and not dates:
        raise PermissionError(
            f"Undated Layer-2 clean/ path blocked in stage={norm_stage} for {ds_name!r} "
            f"(must specify date=YYYY-MM-DD partition): {norm}"
        )
    holdout_from = meta.get("sealed_holdout_from")
    dev_bounds = meta.get("dev_train")
    exam_bounds = meta.get("private_exam")

    if norm_stage == "dev_train":
        if dev_bounds is None:
            raise PermissionError(f"Dataset {ds_name!r} is sealed from dev_train: {norm}")
        min_dev = dt.date.fromisoformat(dev_bounds[0])
        max_dev = dt.date.fromisoformat(dev_bounds[1])
        for d in dates:
            if d < min_dev or d > max_dev:
                raise PermissionError(
                    f"Date {d.isoformat()} in {ds_name!r} outside dev_train "
                    f"[{min_dev.isoformat()}, {max_dev.isoformat()}]: {norm}"
                )
    elif norm_stage == "private_exam":
        if exam_bounds is None:
            raise PermissionError(f"Dataset {ds_name!r} is sealed from private_exam: {norm}")
        min_exam = dt.date.fromisoformat(exam_bounds[0])
        max_exam = dt.date.fromisoformat(exam_bounds[1])
        h_date = dt.date.fromisoformat(holdout_from) if holdout_from else None
        for d in dates:
            if h_date and d >= h_date:
                raise PermissionError(
                    f"Date {d.isoformat()} in {ds_name!r} crosses sealed_holdout {h_date.isoformat()}: {norm}"
                )
            if d < min_exam or d > max_exam:
                raise PermissionError(
                    f"Date {d.isoformat()} in {ds_name!r} outside private_exam "
                    f"[{min_exam.isoformat()}, {max_exam.isoformat()}]: {norm}"
                )
    elif norm_stage == "holdout":
        if holdout_from:
            h_date = dt.date.fromisoformat(holdout_from)
            for d in dates:
                if d < h_date:
                    raise PermissionError(
                        f"Date {d.isoformat()} in {ds_name!r} precedes sealed_holdout {h_date.isoformat()}: {norm}"
                    )


def _is_strict_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


def validate_execution_physics(doc: dict[str, Any]) -> None:
    """Enforce strict closed-7-key, outcome-blind mechanical execution_physics.v1 contract."""
    if not isinstance(doc, dict):
        raise ValueError("execution_physics document must be a JSON object")
    if doc.get("schema") != "execution_physics.v1":
        raise ValueError(f"Invalid schema: {doc.get('schema')!r}")
    extra = set(doc.keys()) - EXECUTION_PHYSICS_ALLOWED_KEYS
    if extra:
        raise ValueError(f"Unknown keys rejected by closed execution_physics.v1 schema: {sorted(extra)}")
    missing = EXECUTION_PHYSICS_ALLOWED_KEYS - set(doc.keys())
    if missing:
        raise ValueError(f"Missing required execution_physics.v1 keys: {sorted(missing)}")

    venue = doc["venue"]
    if not isinstance(venue, str) or venue not in APPROVED_EXECUTION_VENUES:
        raise ValueError(f"Unsupported venue {venue!r}; expected one of {sorted(APPROVED_EXECUTION_VENUES)}")

    spread = doc["spread_ticks_p95"]
    if not _is_strict_int(spread) or not (1 <= spread <= 99):
        raise ValueError(f"spread_ticks_p95 must be an integer in [1, 99], got {spread!r}")

    for prefix in ("entry_effective_ms", "cancel_effective_ms"):
        p50 = doc[f"{prefix}_p50"]
        p95 = doc[f"{prefix}_p95"]
        if (p50 is None) != (p95 is None):
            raise ValueError(f"{prefix} p50/p95 must be both integer or both null")
        if p50 is not None:
            if not (_is_strict_int(p50) and _is_strict_int(p95)):
                raise ValueError(f"{prefix} quantiles must be strict integers (never bool/float/str)")
            if p50 < 0 or p95 < p50 or p95 > 60_000:
                raise ValueError(f"{prefix} invalid quantiles: p50={p50}, p95={p95}")

    for k, v in doc.items():
        if isinstance(v, (dict, list)):
            raise ValueError(f"Nested containers forbidden in execution_physics.v1 key {k!r}")
    blob = json.dumps(doc, sort_keys=True).lower()
    for bad in FORBIDDEN_OUTCOME_SUBSTRINGS:
        if bad in blob:
            raise ValueError(f"Outcome-blind firewall tripped on forbidden token {bad!r}")
