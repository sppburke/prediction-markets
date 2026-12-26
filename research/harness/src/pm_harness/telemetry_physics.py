"""Outcome-blind, zero-lookahead execution_physics.v1 telemetry sanitizer, adapter, publisher, and verifier."""
from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal
import hashlib
import json
import math
import os
from pathlib import Path
import tempfile
from typing import Any, Sequence

from . import evidence, firewall, registration, replay

CADENCE_STEP = 30
VALID_EXECUTION_MODES = frozenset({"tape_dev", "shadow", "live"})
_MICROS = Decimal("1000000")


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


def kalshi_book_rows_to_observations(
    book_rows: Sequence[dict[str, Any]],
    *,
    execution_mode: str = "tape_dev",
    cutoff_ns: int | None = None,
) -> list[dict[str, Any]]:
    """Offline mechanical adapter converting recorded `kalshi_ws.py` book_l2 rows into telemetry observations.

    Runs strictly outside the asynchronous capture loop. Applies every multi-row snapshot atomically
    (grouping consecutive snapshot rows sharing `(ticker, ts_recv_ns, seq)`) before emitting at most
    ONE outcome-blind observation per completed frame with a valid two-sided uncrossed book.
    Preserves original `ts_event_ns` (`ts_venue_ms * 1_000_000` when present) and enforces
    `max(ts_event_ns, ts_recv_ns) <= cutoff_ns` BEFORE mutating replay state.
    """
    if execution_mode not in VALID_EXECUTION_MODES:
        raise ValueError(f"Unsupported execution_mode {execution_mode!r}")
    books: dict[str, replay.L2Book] = {}
    out: list[dict[str, Any]] = []
    n_rows = len(book_rows)
    i = 0
    frame_idx = 0

    while i < n_rows:
        row0 = book_rows[i]
        ticker = str(row0.get("ticker") or "")
        is_snap = bool(row0.get("is_snapshot", False))
        ts_recv_ns = _strict_int(row0["ts_recv_ns"], "ts_recv_ns")
        seq_raw = row0.get("seq")
        seq = int(seq_raw) if seq_raw is not None else None

        # Group all consecutive rows belonging to the same atomic snapshot frame.
        j = i + 1
        if is_snap:
            while j < n_rows:
                rj = book_rows[j]
                if (
                    bool(rj.get("is_snapshot", False))
                    and str(rj.get("ticker") or "") == ticker
                    and _strict_int(rj["ts_recv_ns"], "ts_recv_ns") == ts_recv_ns
                    and (int(rj["seq"]) if rj.get("seq") is not None else None) == seq
                ):
                    j += 1
                else:
                    break

        frame_rows = book_rows[i:j]
        i = j
        if not ticker:
            continue

        # Compute original frame event timestamp & check temporal eligibility BEFORE mutating book state.
        frame_event_ns = ts_recv_ns
        has_venue_ts = False
        for r in frame_rows:
            tvm = r.get("ts_venue_ms")
            if tvm is not None and int(tvm) > 0:
                has_venue_ts = True
                ev_ns = int(tvm) * 1_000_000
                if not has_venue_ts or ev_ns > frame_event_ns:
                    frame_event_ns = ev_ns
        if has_venue_ts:
            venue_vals = [int(r["ts_venue_ms"]) * 1_000_000 for r in frame_rows if r.get("ts_venue_ms") is not None and int(r["ts_venue_ms"]) > 0]
            frame_event_ns = max(venue_vals)

        frame_max_ns = max(frame_event_ns, ts_recv_ns)
        if cutoff_ns is not None and frame_max_ns > cutoff_ns:
            continue

        book = books.setdefault(ticker, replay.L2Book())
        for r in frame_rows:
            tvm = r.get("ts_venue_ms")
            row_venue_ns = (int(tvm) * 1_000_000) if (tvm is not None and int(tvm) > 0) else None
            if "price_micros" in r and "size_micros" in r:
                p_dec = Decimal(int(r["price_micros"])) / _MICROS
                s_dec = Decimal(int(r["size_micros"])) / _MICROS
            else:
                p_dec = Decimal(str(r["price"])) if r.get("price") is not None else Decimal("0")
                s_dec = Decimal(str(r["size"])) if r.get("size") is not None else Decimal("0")
            book.apply(
                ts_recv_ns=ts_recv_ns,
                side=r.get("side"),
                price=p_dec,
                size=s_dec,
                is_snapshot=is_snap,
                seq=seq,
                ts_venue_ns=row_venue_ns,
            )

        frame_idx += 1
        if not book.is_two_sided_uncrossed():
            continue
        yb = book.best_yes_bid()
        ya = book.best_yes_ask()
        assert yb is not None and ya is not None
        spread_ticks = int(((ya[0] - yb[0]) * Decimal("100")).to_integral_value())
        if not (1 <= spread_ticks <= 99):
            continue
        out.append({
            "obs_id": f"{ticker}:{ts_recv_ns}:{seq if seq is not None else frame_idx}",
            "venue": "kalshi",
            "execution_mode": execution_mode,
            "ts_event_ns": frame_event_ns,
            "ts_recv_ns": ts_recv_ns,
            "ts_avail_ns": ts_recv_ns,
            "ts_horizon_end_ns": frame_max_ns,
            "spread_ticks": spread_ticks,
            "entry_effective_ms": None,
            "cancel_effective_ms": None,
        })
    return out


def build_execution_physics(
    observations: Sequence[dict[str, Any]],
    *,
    venue: str,
    execution_mode: str,
    cutoff_ns: int,
    cadence_step: int = CADENCE_STEP,
    prior_published_ids: Sequence[str] | None = None,
) -> TelemetryPublication:
    """Build a strictly outcome-blind, causally eligible `execution_physics.v1` profile.

    Invariants enforced:
      - Single execution mode (`tape_dev`, `shadow`, or `live`) — never mixed.
      - Strict temporal eligibility: max(ts_event_ns, ts_recv_ns, ts_avail_ns, ts_horizon_end_ns) <= cutoff_ns.
      - Deduplication by `obs_id` checking the FULL tuple (spread, latencies, all 4 timestamps).
      - Fixed deterministic cadence (`N // cadence_step * cadence_step >= cadence_step`): preserves
        arrival stability on timestamp ties and pins any `prior_published_ids` cohort so partial batches
        (and late-arriving observations) NEVER mutate already-published bytes.
      - Per-metric minimum support (`>= cadence_step` observations for entry/cancel latency; else null pair).
      - `artifact_sha256` hashes exact published file bytes (`canonical_json_bytes(profile) + b"\\n"`),
        matching independent `sha256sum` checks.
    """
    if venue not in firewall.APPROVED_EXECUTION_VENUES:
        raise ValueError(f"Unsupported venue {venue!r}")
    if execution_mode not in VALID_EXECUTION_MODES:
        raise ValueError(f"Unsupported execution_mode {execution_mode!r}")
    if cadence_step < 30 or cadence_step % 30 != 0:
        raise ValueError("cadence_step must be a positive multiple of 30")

    # obs_id -> (spread, entry_ms, cancel_ms, ts_event, ts_recv, ts_avail, ts_end, obs_max)
    seen: dict[str, tuple[int, int | None, int | None, int, int, int, int, int]] = {}
    ordered_ids: list[str] = []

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

        proj = (spread, entry_ms, cancel_ms, ts_event, ts_recv, ts_avail, ts_end, obs_max)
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

    # Freeze previously published cohort when provided, and extend purely by stable arrival order on obs_max
    # (Timsort never reorders tied timestamps by obs_id, so trailing tied observations never mutate a batch!).
    pinned: list[str] = []
    pinned_set: set[str] = set()
    if prior_published_ids:
        for pid in prior_published_ids:
            if pid not in seen:
                raise ValueError(f"Previously published obs_id {pid!r} missing from observations")
            if pid not in pinned_set:
                pinned.append(pid)
                pinned_set.add(pid)
        if len(pinned) > published_n:
            raise ValueError(f"Prior published cohort ({len(pinned)}) exceeds current published_n ({published_n})")

    remaining_ids = [oid for oid in ordered_ids if oid not in pinned_set]
    # Stable sort by obs_max ONLY (preserving exact append order within ties).
    remaining_sorted = sorted(remaining_ids, key=lambda oid: seen[oid][7])
    frozen_ids = (pinned + remaining_sorted)[:published_n]

    spreads = sorted(seen[oid][0] for oid in frozen_ids)
    entries = sorted(seen[oid][1] for oid in frozen_ids if seen[oid][1] is not None)
    cancels = sorted(seen[oid][2] for oid in frozen_ids if seen[oid][2] is not None)
    max_obs_ns = max(seen[oid][7] for oid in frozen_ids)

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
    # Standardize digest on exact published file bytes (canonical JSON + trailing newline) so sha256sum matches!
    file_bytes = evidence.canonical_json_bytes(profile) + b"\n"
    leaks = registration.find_oos_leaks(file_bytes.decode("utf-8"))
    if leaks:
        raise PermissionError(f"Forbidden OOS token in execution_physics.v1: {', '.join(leaks)}")
    digest = hashlib.sha256(file_bytes).hexdigest()

    receipt = {
        "schema": "pm-telemetry-receipt/v1",
        "venue": venue,
        "execution_mode": execution_mode,
        "cutoff_ns": cutoff_ns,
        "max_observation_ns": max_obs_ns,
        "qualified_observations": qualified_n,
        "published_cadence_n": published_n,
        "published_obs_ids": frozen_ids,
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
    require_expected_sha256: bool = True,
) -> tuple[dict[str, Any], str]:
    """Load, firewall-validate, and byte-exact SHA-256 verify a worker-visible execution_physics.v1 file."""
    p = Path(profile_path)
    if p.is_symlink() or not p.is_file():
        raise ValueError(f"Invalid or symlinked execution_physics file: {p}")
    raw_bytes = p.read_bytes()
    text = raw_bytes.decode("utf-8")
    leaks = registration.find_oos_leaks(text)
    if leaks:
        raise PermissionError(f"OOS/holdout leak in execution_physics file: {', '.join(leaks)}")

    doc = json.loads(text)
    firewall.validate_execution_physics(doc)
    expected_canonical = evidence.canonical_json_bytes(doc) + b"\n"
    if raw_bytes != expected_canonical:
        raise ValueError(f"Execution physics file {p} is not in canonical byte format")
    actual_sha = hashlib.sha256(raw_bytes).hexdigest()
    if require_expected_sha256 and not expected_sha256:
        raise ValueError("expected_sha256 is required to verify execution_physics against frozen reservation")
    if expected_sha256 is not None and actual_sha != expected_sha256.lower():
        raise ValueError(
            f"Execution physics digest mismatch for {p}: expected {expected_sha256}, got {actual_sha}"
        )
    return doc, actual_sha
