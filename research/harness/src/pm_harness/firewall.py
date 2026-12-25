"""Fail-closed 3-way split firewall and outcome-blind execution_physics.v1 contract validator."""
from __future__ import annotations

import datetime as dt
import json
from pathlib import Path
import re
from typing import Any

CONFIG_PATH = Path(__file__).resolve().parents[2] / "configs" / "datasets.json"
VALID_STAGES = frozenset({"dev_train", "private_exam", "holdout"})
DATE_RE = re.compile(r"(20\d{2})[-_/]?(\d{2})[-_/]?(\d{2})")

EXECUTION_PHYSICS_ALLOWED_KEYS = frozenset({
    "schema",
    "generated_utc",
    "venue",
    "sample_signals",
    "fee_schedule_verified",
    "dispatch_latency_ms_p50",
    "dispatch_latency_ms_p95",
    "fill_latency_ms_p50",
    "fill_latency_ms_p95",
    "pooled_entry_slippage_cents",
    "pooled_exit_slippage_cents",
    "clock_skew_ms_max",
    "venue_rule_notes",
})

FORBIDDEN_OUTCOME_SUBSTRINGS = (
    "pnl", "profit", "loss", "win_rate", "winrate", "equity",
    "sharpe", "return", "roi", "side_outcome", "trade_outcome",
    "balance", "drawdown", "kelly_posterior", "shelved",
)


def load_dataset_config(config_path: Path = CONFIG_PATH) -> dict[str, Any]:
    return json.loads(config_path.read_text(encoding="utf-8"))


def _extract_dates(path_str: str) -> list[dt.date]:
    found: list[dt.date] = []
    for y, m, d in DATE_RE.findall(path_str):
        try:
            found.append(dt.date(int(y), int(m), int(d)))
        except ValueError:
            continue
    return found


def _match_registered_dataset(norm: str, cfg: dict[str, Any]) -> tuple[str, dict[str, Any], str, str] | None:
    """Resolve Layer-1 raw, Layer-2 local/clean/, or Layer-3 local/batches/ path to (ds_name, meta, rel_subpath, layer)."""
    datasets = cfg.get("datasets", {})
    # 1. Layer-1 raw dataset root match
    for ds_name, meta in datasets.items():
        root = str(Path(meta["path"]).resolve(strict=False))
        if norm == root:
            return ds_name, meta, "", "raw"
        if norm.startswith(root + "/"):
            return ds_name, meta, norm[len(root) + 1 :], "raw"

    hub_raw = cfg.get("local_hub_root")
    if not hub_raw:
        return None
    hub = str(Path(hub_raw).resolve(strict=False))

    # 2. Layer-2 local/clean/<domain>/<provider>[-<table>]/... match
    clean_prefix = hub + "/clean/"
    if norm.startswith(clean_prefix):
        rel_clean = norm[len(clean_prefix) :]
        unclean = hub + "/" + rel_clean
        # Compacted native live tables use clean/prediction-markets/native-<venue>-<table>/ (per LOCAL_HUB.md).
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

    # 3. Layer-3 local/batches/<batch_id>/<stage>/<ds_name>/... match
    batch_prefix = hub + "/batches/"
    if norm.startswith(batch_prefix):
        parts = norm[len(batch_prefix) :].split("/", 3)
        if len(parts) >= 3 and parts[2] in datasets:
            return parts[2], datasets[parts[2]], parts[3] if len(parts) > 3 else "", "batch"
    return None


def _validate_batch_stage(norm: str, stage: str, cfg: dict[str, Any]) -> None:
    """Fail-closed stage guard on Layer-3 /mnt/data/market-data/local/batches/<batch_id>/ paths."""
    hub_raw = cfg.get("local_hub_root")
    if not hub_raw:
        return
    hub = str(Path(hub_raw).resolve(strict=False))
    batch_prefix = hub + "/batches/"
    if not norm.startswith(batch_prefix):
        return
    parts = norm[len(batch_prefix):].split("/")
    if len(parts) < 2:
        return
    entry = parts[1].lower()
    if stage == "dev_train":
        allowed = {"dev_train", "dev_train.duckdb", "pmticks_dev_train", "manifest.json"}
        if entry not in allowed:
            raise PermissionError(f"Batch artifact {entry!r} blocked in dev_train: {norm}")
    elif stage == "private_exam":
        if "holdout" in entry:
            raise PermissionError(f"Holdout batch artifact {entry!r} blocked in private_exam: {norm}")
    if entry in {"dev_train", "private_exam", "sealed_holdout"} and len(parts) >= 3:
        datasets = cfg.get("datasets", {})
        if parts[2] not in datasets:
            raise PermissionError(f"Unregistered batch dataset {parts[2]!r} blocked in stage={stage}: {norm}")


def validate_path_for_stage(path: str | Path, stage: str, *, config: dict[str, Any] | None = None) -> None:
    """Fail-closed path validation against dev_train / private_exam / holdout boundaries."""
    if stage not in VALID_STAGES:
        raise ValueError(f"Unknown stage {stage!r}; expected one of {sorted(VALID_STAGES)}")
    cfg = config or load_dataset_config()
    norm = str(Path(path).resolve(strict=False))
    low = norm.lower()

    # Never allow secret or live operational files in any offline stage.
    for secret_marker in ("/.env", ".ssh/", "rclone.conf", "credentials"):
        if secret_marker in low:
            raise PermissionError(f"Secret/credential path blocked in stage={stage}: {norm}")

    if stage == "dev_train":
        for bad in cfg.get("forbidden_in_dev_train_substrings", []):
            if bad.lower() in low:
                raise PermissionError(f"Path blocked in dev_train (matched {bad!r}): {norm}")

    _validate_batch_stage(norm, stage, cfg)

    # Match against registered Layer-1, Layer-2 clean/, or Layer-3 batches/ dataset roots.
    matched = _match_registered_dataset(norm, cfg)
    if matched is None:
        return
    ds_name, meta, rel_subpath, layer = matched
    if stage in ("dev_train", "private_exam") and any(ch in rel_subpath for ch in "*?["):
        raise PermissionError(
            f"Wildcard glob path blocked in stage={stage} for {ds_name!r} (use concrete dated paths or staged batch views): {norm}"
        )
    dates = _extract_dates(rel_subpath)
    if layer == "clean" and stage in ("dev_train", "private_exam") and not dates:
        raise PermissionError(
            f"Undated Layer-2 clean/ path blocked in stage={stage} for {ds_name!r} (must specify date=YYYY-MM-DD partition): {norm}"
        )
    holdout_from = meta.get("sealed_holdout_from")
    dev_bounds = meta.get("dev_train")
    exam_bounds = meta.get("private_exam")

    if stage == "dev_train":
        if dev_bounds is None:
            raise PermissionError(f"Dataset {ds_name!r} is sealed from dev_train: {norm}")
        max_dev = dt.date.fromisoformat(dev_bounds[1])
        for d in dates:
            if d > max_dev:
                raise PermissionError(
                    f"Date {d.isoformat()} in {ds_name!r} exceeds dev_train cutoff {max_dev.isoformat()}: {norm}"
                )
    elif stage == "private_exam":
        if exam_bounds is None:
            raise PermissionError(f"Dataset {ds_name!r} is sealed from private_exam: {norm}")
        if holdout_from:
            h_date = dt.date.fromisoformat(holdout_from)
            for d in dates:
                if d >= h_date:
                    raise PermissionError(
                        f"Date {d.isoformat()} in {ds_name!r} crosses sealed_holdout {h_date.isoformat()}: {norm}"
                    )
    # stage == "holdout" is permitted only when explicitly authorized by host unlock receipt.


def validate_execution_physics(doc: dict[str, Any]) -> None:
    """Enforce closed-key, outcome-blind execution_physics.v1 contract."""
    if not isinstance(doc, dict):
        raise ValueError("execution_physics document must be a JSON object")
    if doc.get("schema") != "execution_physics.v1":
        raise ValueError(f"Invalid schema: {doc.get('schema')!r}")
    extra = set(doc.keys()) - EXECUTION_PHYSICS_ALLOWED_KEYS
    if extra:
        raise ValueError(f"Unknown keys rejected by closed execution_physics.v1 schema: {sorted(extra)}")
    missing = {"schema", "generated_utc", "venue", "sample_signals"} - set(doc.keys())
    if missing:
        raise ValueError(f"Missing required execution_physics.v1 keys: {sorted(missing)}")
    n_sig = int(doc["sample_signals"])
    if n_sig < 30 or n_sig % 30 != 0:
        raise ValueError(f"sample_signals must be a positive multiple of 30 (got {n_sig})")
    # Reject any accidental outcome leak embedded inside keys or string values.
    blob = json.dumps(doc, sort_keys=True).lower()
    for bad in FORBIDDEN_OUTCOME_SUBSTRINGS:
        if bad in blob:
            raise ValueError(f"Outcome-blind firewall tripped on forbidden token {bad!r}")
