"""Outcome-blind, zero-lookahead execution_physics.v1 telemetry sanitizer, publisher, and verifier."""
from __future__ import annotations

from dataclasses import dataclass
import hashlib
import math
import os
from pathlib import Path
import tempfile
from typing import Any, Sequence

from . import evidence, firewall, registration

CADENCE_STEP = 30
VALID_EXECUTION_MODES = frozenset({"tape_dev", "shadow", "live"})


def _nearest_rank_quantile(sorted_vals: Sequence[int], q: float) -> int:
    if not sorted_vals:
        raise ValueError("Cannot compute quantile of empty sequence")
    idx = max(0, min(len(sorted_vals) - 1, math.ceil(q * len(sorted_vals)) - 1))
    return int(sorted_vals[idx])


def _strict_int(val: Any, name: str) -> int:
    if not isinstance(val, int) or isinstance(val, bool):
        raise ValueError(f"{name} must be a strict integer, got {val!r}")
    return val


@dataclass(frozen=True)
class TelemetryPublication:
    profile: dict[str, Any]
    artifact_sha256: str
    qualified_count: int
    published_cadence_n: int
    receipt: dict[str, Any]


def build_execution_physics(
    observations: Sequence[dict[str, Any]],
    *,
    venue: str,
    execution_mode: str,
    cutoff_ns: int,
    cadence_step: int = CADENCE_STEP,
) -> TelemetryPublication:
    """Build a strictly outcome-blind, causally eligible `execution_physics.v1` profile.

    Invariants enforced:
      - Single execution mode (`tape_dev`, `shadow`, or `live`) — never mixed.
      - Strict temporal eligibility: max(ts_event_ns, ts_recv_ns, ts_avail_ns, ts_horizon_end_ns) <= cutoff_ns.
      - Deduplication by `obs_id` with fail-closed rejection of contradictory duplicates.
      - Fixed deterministic cadence (`N // cadence_step * cadence_step >= cadence_step`): partial batches
        never alter output bytes.
      - Per-metric minimum support (`>= cadence_step` observations for entry/cancel latency; else null pair).
      - Strictly invariant to any private outcome, PnL, markout, direction, or shelving fields (ignored/rejected).
    """
    if venue not in firewall.APPROVED_EXECUTION_VENUES:
        raise ValueError(f"Unsupported venue {venue!r}")
    if execution_mode not in VALID_EXECUTION_MODES:
        raise ValueError(f"Unsupported execution_mode {execution_mode!r}")
    if cadence_step < 30 or cadence_step % 30 != 0:
        raise ValueError("cadence_step must be a positive multiple of 30")

    seen: dict[str, tuple[int, int | None, int | None, int]] = {}
    ordered_ids: list[str] = []
    max_obs_ns = 0

    for raw in observations:
        if raw.get("venue") != venue:
            raise ValueError(f"Mismatched venue {raw.get('venue')!r} in observation; expected {venue!r}")
        if raw.get("execution_mode") != execution_mode:
            raise ValueError(
                f"Mixed execution_mode {raw.get('execution_mode')!r}; expected strictly {execution_mode!r}"
            )
        obs_id = raw.get("obs_id")
        if not isinstance(obs_id, str) or not obs_id.strip():
            raise ValueError("Every telemetry observation must supply a non-empty string obs_id")

        ts_event = _strict_int(raw.get("ts_event_ns"), "ts_event_ns")
        ts_recv = _strict_int(raw.get("ts_recv_ns"), "ts_recv_ns")
        ts_avail = _strict_int(raw.get("ts_avail_ns"), "ts_avail_ns")
        ts_end = _strict_int(raw.get("ts_horizon_end_ns"), "ts_horizon_end_ns")
        obs_max = max(ts_event, ts_recv, ts_avail, ts_end)
        if min(ts_event, ts_recv, ts_avail, ts_end) < 0 or ts_end < ts_event:
            raise ValueError(f"Invalid observation timestamps for {obs_id!r}")
        if obs_max > cutoff_ns:
            raise PermissionError(
                f"Temporal lookahead rejected: observation {obs_id!r} matures at {obs_max} > cutoff_ns {cutoff_ns}"
            )

        spread = _strict_int(raw.get("spread_ticks"), "spread_ticks")
        if not (1 <= spread <= 99):
            raise ValueError(f"spread_ticks out of bounds for {obs_id!r}: {spread}")

        entry_ms = raw.get("entry_effective_ms")
        if entry_ms is not None:
            entry_ms = _strict_int(entry_ms, "entry_effective_ms")
            if entry_ms < 0 or entry_ms > 60_000:
                raise ValueError(f"entry_effective_ms out of bounds for {obs_id!r}: {entry_ms}")

        cancel_ms = raw.get("cancel_effective_ms")
        if cancel_ms is not None:
            cancel_ms = _strict_int(cancel_ms, "cancel_effective_ms")
            if cancel_ms < 0 or cancel_ms > 60_000:
                raise ValueError(f"cancel_effective_ms out of bounds for {obs_id!r}: {cancel_ms}")

        proj = (spread, entry_ms, cancel_ms, obs_max)
        if obs_id in seen:
            if seen[obs_id] != proj:
                raise ValueError(f"Contradictory duplicate telemetry observation for obs_id={obs_id!r}")
            continue
        seen[obs_id] = proj
        ordered_ids.append(obs_id)

    qualified_n = len(ordered_ids)
    published_n = (qualified_n // cadence_step) * cadence_step
    if published_n < cadence_step:
        raise ValueError(
            f"UNCALIBRATED: only {qualified_n} qualified observations (< cadence_step {cadence_step})"
        )

    # Sort deterministically by (obs_max_ns, obs_id) and freeze strictly the first `published_n` entries
    # so trailing incomplete-batch observations (e.g. obs 31..59) leave output bytes 100% unchanged!
    frozen_ids = sorted(ordered_ids, key=lambda oid: (seen[oid][3], oid))[:published_n]
    spreads = sorted(seen[oid][0] for oid in frozen_ids)
    entries = sorted(seen[oid][1] for oid in frozen_ids if seen[oid][1] is not None)
    cancels = sorted(seen[oid][2] for oid in frozen_ids if seen[oid][2] is not None)
    max_obs_ns = max(seen[oid][3] for oid in frozen_ids)

    if len(entries) >= cadence_step:
        e_p50: int | None = _nearest_rank_quantile(entries, 0.50)
        e_p95: int | None = _nearest_rank_quantile(entries, 0.95)
    else:
        e_p50 = None
        e_p95 = None

    if len(cancels) >= cadence_step:
        c_p50: int | None = _nearest_rank_quantile(cancels, 0.50)
        c_p95: int | None = _nearest_rank_quantile(cancels, 0.95)
    else:
        c_p50 = None
        c_p95 = None

    profile = {
        "schema": "execution_physics.v1",
        "venue": venue,
        "spread_ticks_p95": _nearest_rank_quantile(spreads, 0.95),
        "entry_effective_ms_p50": e_p50,
        "entry_effective_ms_p95": e_p95,
        "cancel_effective_ms_p50": c_p50,
        "cancel_effective_ms_p95": c_p95,
    }
    firewall.validate_execution_physics(profile)
    raw_bytes = evidence.canonical_json_bytes(profile)
    leaks = registration.find_oos_leaks(raw_bytes.decode("utf-8"))
    if leaks:
        raise PermissionError(f"Forbidden OOS token in execution_physics.v1: {', '.join(leaks)}")
    digest = hashlib.sha256(raw_bytes).hexdigest()

    receipt = {
        "schema": "pm-telemetry-receipt/v1",
        "venue": venue,
        "execution_mode": execution_mode,
        "cutoff_ns": cutoff_ns,
        "max_observation_ns": max_obs_ns,
        "qualified_observations": qualified_n,
        "published_cadence_n": published_n,
        "entry_latency_support": len(entries),
        "cancel_latency_support": len(cancels),
        "artifact_sha256": digest,
    }
    return TelemetryPublication(
        profile=profile,
        artifact_sha256=digest,
        qualified_count=qualified_n,
        published_cadence_n=published_n,
        receipt=receipt,
    )


def publish_execution_physics(
    publication: TelemetryPublication,
    *,
    public_out: str | Path,
    private_receipt_out: str | Path | None = None,
) -> dict[str, Any]:
    """Atomically write the canonical worker-visible profile and optional lead-only receipt."""
    out = Path(public_out)
    if out.is_symlink():
        raise ValueError(f"Refusing to overwrite symlink: {out}")
    out.parent.mkdir(parents=True, exist_ok=True)
    raw = evidence.canonical_json_bytes(publication.profile) + b"\n"

    tmp_name: str | None = None
    try:
        with tempfile.NamedTemporaryFile(dir=out.parent, prefix=f".{out.name}.", suffix=".tmp", delete=False) as tf:
            tf.write(raw)
            tmp_name = tf.name
        os.replace(tmp_name, out)
        tmp_name = None
    finally:
        if tmp_name and os.path.exists(tmp_name):
            os.unlink(tmp_name)

    if private_receipt_out is not None:
        rp = Path(private_receipt_out)
        if rp.is_symlink():
            raise ValueError(f"Refusing to overwrite symlink receipt: {rp}")
        rp.parent.mkdir(parents=True, exist_ok=True)
        r_bytes = evidence.canonical_json_bytes(publication.receipt) + b"\n"
        rtmp: str | None = None
        try:
            with tempfile.NamedTemporaryFile(dir=rp.parent, prefix=f".{rp.name}.", suffix=".tmp", delete=False) as tf:
                tf.write(r_bytes)
                rtmp = tf.name
            os.replace(rtmp, rp)
            rtmp = None
        finally:
            if rtmp and os.path.exists(rtmp):
                os.unlink(rtmp)

    return {"public_path": str(out), "artifact_sha256": publication.artifact_sha256}


def verify_execution_physics(
    profile_path: str | Path,
    *,
    expected_sha256: str | None = None,
) -> tuple[dict[str, Any], str]:
    """Load, firewall-validate, and digest-verify a worker-visible execution_physics.v1 JSON file."""
    p = Path(profile_path)
    if p.is_symlink() or not p.is_file():
        raise ValueError(f"Invalid or symlinked execution_physics file: {p}")
    text = p.read_text(encoding="utf-8")
    leaks = registration.find_oos_leaks(text)
    if leaks:
        raise PermissionError(f"OOS/holdout leak in execution_physics file: {', '.join(leaks)}")
    import json

    doc = json.loads(text)
    firewall.validate_execution_physics(doc)
    actual_sha = hashlib.sha256(evidence.canonical_json_bytes(doc)).hexdigest()
    if expected_sha256 is not None and actual_sha != expected_sha256.lower():
        raise ValueError(
            f"Execution physics digest mismatch for {p}: expected {expected_sha256}, got {actual_sha}"
        )
    return doc, actual_sha
