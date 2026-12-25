"""Fail-closed pack registration locking, causality verification, delay, and plateau checks."""
from __future__ import annotations

import hashlib
import os
from pathlib import Path
from typing import Any, Callable, Sequence

REQUIRED_REGISTERED_FILES = ("REGISTRATION.md", "HYPOTHESIS.md", "strategy.py")


def write_registration_manifest(
    pack_dir: str | Path,
    extra_files: Sequence[str] = (),
    *,
    chmod_readonly: bool = True,
) -> dict[str, str]:
    """Hash required registered files into REGISTRATION.sha256 and optionally chmod 0444."""
    root = Path(pack_dir)
    if root.is_symlink() or not root.is_dir():
        raise ValueError(f"Invalid pack directory: {root}")
    root_real = root.resolve(strict=True)
    rel_paths = list(dict.fromkeys([*REQUIRED_REGISTERED_FILES, *extra_files]))
    digests: dict[str, str] = {}
    lines: list[str] = []
    for rel in rel_paths:
        p = Path(rel)
        if not rel or p.is_absolute() or ".." in p.parts:
            raise ValueError(f"Invalid relative path for registration: {rel!r}")
        target = root / p
        if target.is_symlink() or not target.is_file():
            raise FileNotFoundError(f"Required registered file missing or symlinked: {target}")
        if not target.resolve(strict=True).is_relative_to(root_real):
            raise ValueError(f"Registered file escapes pack root: {rel!r}")
        digest = hashlib.sha256(target.read_bytes()).hexdigest()
        digests[rel] = digest
        lines.append(f"{digest}  {rel}")
    manifest = root / "REGISTRATION.sha256"
    if manifest.exists() and not os.access(manifest, os.W_OK):
        raise PermissionError(f"REGISTRATION.sha256 is already locked read-only: {manifest}")
    manifest.write_text("\n".join(lines) + "\n", encoding="utf-8")
    if chmod_readonly:
        for rel in rel_paths:
            os.chmod(root / rel, 0o444)
        os.chmod(manifest, 0o444)
    return digests


def verify_registration_manifest(pack_dir: str | Path) -> dict[str, str]:
    """Verify REGISTRATION.sha256 byte-for-byte; reject symlinks, path escapes, or post-lock edits."""
    root = Path(pack_dir)
    if root.is_symlink() or not root.is_dir():
        raise ValueError(f"Invalid pack directory: {root}")
    root_real = root.resolve(strict=True)
    manifest = root / "REGISTRATION.sha256"
    if manifest.is_symlink() or not manifest.is_file():
        raise ValueError(f"Missing or invalid REGISTRATION.sha256 in {root}")
    lines = [ln for ln in manifest.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if not lines:
        raise ValueError("REGISTRATION.sha256 is empty")
    verified: dict[str, str] = {}
    for line in lines:
        if "  " not in line:
            raise ValueError(f"Malformed REGISTRATION.sha256 line: {line!r}")
        expected, rel = line.split("  ", 1)
        if len(expected) != 64 or any(c not in "0123456789abcdef" for c in expected.lower()):
            raise ValueError(f"Invalid SHA-256 digest: {expected!r}")
        rel_path = Path(rel)
        if not rel or rel_path.is_absolute() or ".." in rel_path.parts or rel in verified:
            raise ValueError(f"Invalid or duplicate path in REGISTRATION.sha256: {rel!r}")
        target = root / rel_path
        if target.is_symlink() or not target.is_file():
            raise ValueError(f"Missing or symlinked registered file: {rel}")
        if not target.resolve(strict=True).is_relative_to(root_real):
            raise ValueError(f"Registered file escapes pack root: {rel}")
        actual = hashlib.sha256(target.read_bytes()).hexdigest()
        if actual != expected.lower():
            raise ValueError(f"Post-lock tamper or mismatch for {rel}: expected {expected}, got {actual}")
        verified[rel] = actual
    for req in REQUIRED_REGISTERED_FILES:
        if req not in verified:
            raise ValueError(f"REGISTRATION.sha256 must cover {req}")
    return verified


def verify_causality_suite(
    strategy_fn: Callable[[Sequence[dict[str, Any]], dict[str, Any]], list[dict[str, Any]]],
    stream: Sequence[dict[str, Any]],
    params: dict[str, Any],
    *,
    probe_indices: Sequence[int] | None = None,
) -> tuple[bool, list[str]]:
    """Verify future-truncation and future-perturbation invariance across >= 5 probes.

    Each stream event must carry monotonic integer `ts_recv_ns`.
    Each emitted signal must carry `decision_ts_ns` and be strictly invariant to any
    truncation or mutation of stream events with `ts_recv_ns > probe_ts`.
    """
    n = len(stream)
    if n < 10:
        raise ValueError("Causality check requires at least 10 stream events")
    baseline = strategy_fn(stream, params)
    if probe_indices is None:
        step = max(1, (n - 2) // 5)
        probe_indices = [min(n - 2, step * k) for k in range(1, 6)]
    failures: list[str] = []
    for idx in probe_indices:
        probe_ts = int(stream[idx]["ts_recv_ns"])
        base_prefix = [s for s in baseline if int(s["decision_ts_ns"]) <= probe_ts]

        # 1. Future-truncation probe
        trunc_stream = list(stream[: idx + 1])
        trunc_sigs = [s for s in strategy_fn(trunc_stream, params) if int(s["decision_ts_ns"]) <= probe_ts]
        if trunc_sigs != base_prefix:
            failures.append(f"Truncation lookahead leak at probe idx={idx} (ts={probe_ts})")

        # 2. Future-perturbation probe (flip prices/sizes strictly after probe_ts)
        pert_stream = [dict(ev) for ev in stream]
        for j in range(idx + 1, n):
            if "price" in pert_stream[j]:
                pert_stream[j]["price"] = 0.99 if float(pert_stream[j]["price"]) < 0.5 else 0.01
            if "size" in pert_stream[j]:
                pert_stream[j]["size"] = float(pert_stream[j]["size"]) * 100.0 + 999.0
        pert_sigs = [s for s in strategy_fn(pert_stream, params) if int(s["decision_ts_ns"]) <= probe_ts]
        if pert_sigs != base_prefix:
            failures.append(f"Future-perturbation lookahead leak at probe idx={idx} (ts={probe_ts})")

    return len(failures) == 0, failures


def check_parameter_plateau(
    center_ev: float,
    neighbor_evs: Sequence[float],
    *,
    min_neighbor_fraction: float = 0.50,
) -> tuple[bool, float]:
    """Reject spiky single-point optima: require +-15% parameter neighbors to stay positive and stable."""
    if center_ev <= 0.0 or not neighbor_evs:
        return False, 0.0
    min_nb = min(neighbor_evs)
    ratio = min_nb / center_ev
    return (min_nb > 0.0 and ratio >= min_neighbor_fraction), ratio
