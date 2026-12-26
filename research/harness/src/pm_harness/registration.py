"""Fail-closed pack registration locking, causality verification, delay, and plateau checks."""
from __future__ import annotations

import ast
from decimal import Decimal
import hashlib
import os
import re
from pathlib import Path
from typing import Any, Callable, Sequence

REQUIRED_REGISTERED_FILES = ("REGISTRATION.md", "HYPOTHESIS.md", "strategy.py")

MECHANISM_GATE_HEADER = "## Explain the Mechanism First"
REQUIRED_MECHANISM_SUBSECTIONS = (
    "### 1. Interaction with Live Alpha",
    "### 2. Economic Mechanism and Counterparty",
    "### 3. Regime-Shift Survival",
    "### 4. Non-Overlap with Closed Dead Ends",
)
_OOS_LEAK_PATTERNS = (
    (re.compile(r"(?<!\d)2026-12-(?:0[1-9]|[12][0-9]|3[01])(?!\d)"), "unseen Dec-2026 private_exam/holdout date"),
    (re.compile(r"(?<!\d)2027-\d{2}-\d{2}(?!\d)"), "future post-dev_train date"),
    (
        re.compile(r"\b(?:EXAM_START|EXAM_PASS|EXAM_FAIL|EXAM_FAILED|EXAM_COMPLETE|HOLDOUT_PASS|HOLDOUT_VETO)\b", re.I),
        "exam/holdout verdict marker",
    ),
    (re.compile(r"\b(?:tickfoundry-kalshi|native-live)\b", re.I), "sealed holdout dataset path"),
)
_PLACEHOLDER_RE = re.compile(
    r"<fill in:[^>]{1,400}>|(?<![A-Za-z0-9_])<(?!https?://)[a-z][^<>]{2,400}>|\b(?:TODO|TBD)\b",
    re.I,
)


def find_oos_leaks(text: str) -> list[str]:
    """Detect forbidden private_exam or sealed_holdout leakage inside design-only artifacts."""
    hits: list[str] = []
    for pat, label in _OOS_LEAK_PATTERNS:
        m = pat.search(text)
        if m:
            hits.append(f"{label} ({m.group(0)!r})")
    return hits


def _extract_h2_section(text: str, heading: str) -> str | None:
    lines = text.splitlines()
    start = None
    for idx, line in enumerate(lines):
        if line.strip() == heading:
            start = idx + 1
            break
    if start is None:
        return None
    body: list[str] = []
    for line in lines[start:]:
        if line.strip().startswith("## "):
            break
        body.append(line)
    return "\n".join(body)


def _extract_section_body(section_text: str, heading: str) -> str | None:
    lines = section_text.splitlines()
    start = None
    for idx, line in enumerate(lines):
        if line.strip().startswith(heading):
            start = idx + 1
            break
    if start is None:
        return None
    body: list[str] = []
    for line in lines[start:]:
        stripped = line.strip()
        if stripped.startswith("## ") or stripped.startswith("### "):
            break
        body.append(line)
    return "\n".join(body).strip()


def _root_name(node: ast.AST) -> str | None:
    while isinstance(node, (ast.Subscript, ast.Attribute)):
        node = node.value
    return node.id if isinstance(node, ast.Name) else None


def _inspect_param_grid(strategy_path: Path, *, max_free_params: int, max_arms: int) -> list[str]:
    errors: list[str] = []
    try:
        tree = ast.parse(strategy_path.read_text(encoding="utf-8"), filename=str(strategy_path))
    except SyntaxError as exc:
        return [f"strategy.py syntax error: {exc}"]
    top_grid_nodes: list[ast.AST] = []
    all_grid_assigns = 0
    for node in tree.body:
        if isinstance(node, ast.Assign):
            for tgt in node.targets:
                if isinstance(tgt, ast.Name) and tgt.id == "PARAM_GRID":
                    top_grid_nodes.append(node.value)
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name) and node.target.id == "PARAM_GRID":
            if node.value is not None:
                top_grid_nodes.append(node.value)
    for node in ast.walk(tree):
        if isinstance(node, ast.Assign):
            for tgt in node.targets:
                if isinstance(tgt, ast.Name) and tgt.id == "PARAM_GRID":
                    all_grid_assigns += 1
                elif _root_name(tgt) == "PARAM_GRID":
                    errors.append("strategy.py must not mutate PARAM_GRID via subscript/attribute assignment")
        elif isinstance(node, ast.AnnAssign):
            if isinstance(node.target, ast.Name) and node.target.id == "PARAM_GRID":
                all_grid_assigns += 1
            elif _root_name(node.target) == "PARAM_GRID":
                errors.append("strategy.py must not mutate PARAM_GRID via annotated assignment")
        elif isinstance(node, ast.AugAssign) and _root_name(node.target) == "PARAM_GRID":
            errors.append("strategy.py must not mutate PARAM_GRID via augmented assignment")
        elif isinstance(node, ast.Delete) and any(_root_name(t) == "PARAM_GRID" for t in node.targets):
            errors.append("strategy.py must not mutate PARAM_GRID via del")
        elif (
            isinstance(node, ast.Call)
            and isinstance(node.func, ast.Attribute)
            and _root_name(node.func.value) == "PARAM_GRID"
            and node.func.attr in {"append", "extend", "insert", "pop", "clear", "remove", "sort", "reverse", "update", "setdefault"}
        ):
            errors.append(f"strategy.py must not mutate PARAM_GRID via .{node.func.attr}()")
    if len(top_grid_nodes) != 1 or all_grid_assigns != 1:
        return errors + ["strategy.py must define exactly one static top-level PARAM_GRID assignment"]
    grid_node = top_grid_nodes[0]
    try:
        grid = ast.literal_eval(grid_node)
    except (ValueError, SyntaxError):
        return ["strategy.py PARAM_GRID must be a static literal list/tuple of parameter dicts"]
    if not isinstance(grid, (list, tuple)) or not grid:
        return ["strategy.py PARAM_GRID must be a non-empty list/tuple"]
    if len(grid) > max_arms:
        errors.append(f"strategy.py PARAM_GRID has {len(grid)} arms (max {max_arms})")
    all_keys: set[str] = set()
    for i, arm in enumerate(grid):
        if not isinstance(arm, dict):
            errors.append(f"strategy.py PARAM_GRID[{i}] must be a dict")
        else:
            all_keys.update(str(k) for k in arm.keys())
            if len(arm) > max_free_params:
                errors.append(
                    f"strategy.py PARAM_GRID[{i}] has {len(arm)} free parameters (max {max_free_params})"
                )
    if len(all_keys) > max_free_params:
        errors.append(
            f"strategy.py PARAM_GRID spans {len(all_keys)} distinct free parameters across arms (max {max_free_params}: {sorted(all_keys)})"
        )
    return errors


def validate_mechanism_first(
    pack_dir: str | Path,
    *,
    max_free_params: int = 2,
    max_arms: int = 6,
    min_section_chars: int = 40,
) -> list[str]:
    """Validate mandatory pre-code 'Explain the Mechanism First' gate for a strategy pack."""
    root = Path(pack_dir)
    if root.is_symlink() or not root.is_dir():
        return [f"Invalid pack directory: {root}"]
    root_real = root.resolve(strict=True)
    hyp = root / "HYPOTHESIS.md"
    if hyp.is_symlink() or not hyp.is_file():
        return [f"Missing or symlinked HYPOTHESIS.md in {root}"]
    if not hyp.resolve(strict=True).is_relative_to(root_real):
        return ["HYPOTHESIS.md escapes pack root"]

    text = hyp.read_text(encoding="utf-8")
    errors: list[str] = []
    mech_section = _extract_h2_section(text, MECHANISM_GATE_HEADER)
    if mech_section is None:
        errors.append(f"HYPOTHESIS.md missing required header {MECHANISM_GATE_HEADER!r}")
    else:
        for sub in REQUIRED_MECHANISM_SUBSECTIONS:
            body = _extract_section_body(mech_section, sub)
            if body is None:
                errors.append(f"HYPOTHESIS.md missing required subsection {sub!r} inside {MECHANISM_GATE_HEADER!r}")
                continue
            cleaned = re.sub(r"[^A-Za-z0-9]+", "", body)
            if len(cleaned) < min_section_chars:
                errors.append(
                    f"HYPOTHESIS.md subsection {sub!r} is too brief ({len(cleaned)} < {min_section_chars} alphanumeric chars)"
                )
            ph = _PLACEHOLDER_RE.search(body)
            if ph:
                errors.append(f"HYPOTHESIS.md subsection {sub!r} still contains template placeholder {ph.group(0)!r}")

    for leak in find_oos_leaks(text):
        errors.append(f"HYPOTHESIS.md contains forbidden OOS/holdout leak: {leak}")

    for extra_name in ("REGISTRATION.md", "strategy.py"):
        extra_path = root / extra_name
        if not extra_path.exists() and not extra_path.is_symlink():
            continue
        if extra_path.is_symlink() or not extra_path.is_file():
            errors.append(f"{extra_name} must be a regular file inside pack root")
            continue
        if not extra_path.resolve(strict=True).is_relative_to(root_real):
            errors.append(f"{extra_name} escapes pack root")
            continue
        extra_text = extra_path.read_text(encoding="utf-8")
        for leak in find_oos_leaks(extra_text):
            errors.append(f"{extra_name} contains forbidden OOS/holdout leak: {leak}")
        if extra_name == "strategy.py":
            errors.extend(_inspect_param_grid(extra_path, max_free_params=max_free_params, max_arms=max_arms))
    return errors


def assert_mechanism_first(
    pack_dir: str | Path,
    *,
    max_free_params: int = 2,
    max_arms: int = 6,
) -> None:
    """Fail-closed enforcement of the pre-code Explain-the-Mechanism-First gate."""
    errors = validate_mechanism_first(pack_dir, max_free_params=max_free_params, max_arms=max_arms)
    if errors:
        raise ValueError("Explain-the-Mechanism-First gate failed:\n- " + "\n- ".join(errors))


def write_registration_manifest(
    pack_dir: str | Path,
    extra_files: Sequence[str] = (),
    *,
    chmod_readonly: bool = True,
    check_mechanism: bool = True,
) -> dict[str, str]:
    """Hash required registered files into REGISTRATION.sha256 and optionally chmod 0444."""
    root = Path(pack_dir)
    if root.is_symlink() or not root.is_dir():
        raise ValueError(f"Invalid pack directory: {root}")
    if check_mechanism:
        assert_mechanism_first(root)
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


def verify_registration_manifest(pack_dir: str | Path, *, check_mechanism: bool = True) -> dict[str, str]:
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
    if check_mechanism:
        assert_mechanism_first(root)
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

        # 2. Future-perturbation probes (perturb market quotes/price/size and fair_prob separately,
        # preserving numeric representations, integer/cent scales, and valid uncrossed bid < ask pairs).
        def _is_int_like(val: Any) -> bool:
            return (isinstance(val, int) and not isinstance(val, bool)) or (
                isinstance(val, str) and val.strip().lstrip("+-").isdigit()
            )

        def _cast_frac(orig: Any, val_str: str) -> Any:
            if isinstance(orig, str):
                return val_str
            if isinstance(orig, Decimal):
                return Decimal(val_str)
            return float(val_str)

        def _flip_scalar(orig: Any, lo_frac: str = "0.01", hi_frac: str = "0.99") -> Any:
            if _is_int_like(orig):
                iv = int(orig)
                nv = (1 if iv == 0 else 0) if 0 <= iv <= 1 else (iv + 25 if iv < 50 else max(1, iv - 25))
                return str(nv) if isinstance(orig, str) else nv
            return _cast_frac(orig, hi_frac if float(orig) < 0.5 else lo_frac)

        def _scale_size(orig: Any) -> Any:
            if isinstance(orig, Decimal):
                return orig * Decimal("100") + Decimal("999")
            if isinstance(orig, int) and not isinstance(orig, bool):
                return orig * 100 + 999
            if isinstance(orig, str):
                d = Decimal(orig)
                scaled = d * Decimal("100") + Decimal("999")
                return str(int(scaled)) if "." not in orig else str(scaled)
            return float(orig) * 100.0 + 999.0

        # 2a. Market price / bid-ask / size perturbation (fair_prob left intact)
        pert_mkt = [dict(ev) for ev in stream]
        for j in range(idx + 1, n):
            ev = pert_mkt[j]
            if ev.get("price") is not None:
                ev["price"] = _flip_scalar(ev["price"])
            bid = ev.get("best_bid")
            ask = ev.get("best_ask")
            if bid is not None and ask is not None:
                if _is_int_like(bid) and _is_int_like(ask):
                    ib, ia = int(bid), int(ask)
                    if max(ib, ia) <= 100:
                        nb, na = (93, 98) if (ib + ia) < 100 else (2, 7)
                        if (na - nb) == (ia - ib):
                            na = min(99, na + 1)
                    else:
                        step = max(1, (ia - ib) + 1)
                        nb = max(1, ib // 2) if ib >= 500_000 else ib + step * 2
                        na = nb + step
                    ev["best_bid"] = str(nb) if isinstance(bid, str) else nb
                    ev["best_ask"] = str(na) if isinstance(ask, str) else na
                else:
                    mid = (float(bid) + float(ask)) / 2.0
                    new_bid, new_ask = ("0.95", "0.98") if mid < 0.5 else ("0.02", "0.05")
                    ev["best_bid"] = _cast_frac(bid, new_bid)
                    ev["best_ask"] = _cast_frac(ask, new_ask)
            elif bid is not None:
                ev["best_bid"] = _flip_scalar(bid, "0.02", "0.95")
            elif ask is not None:
                ev["best_ask"] = _flip_scalar(ask, "0.05", "0.98")
            if ev.get("size") is not None:
                ev["size"] = _scale_size(ev["size"])
        pert_mkt_sigs = [s for s in strategy_fn(pert_mkt, params) if int(s["decision_ts_ns"]) <= probe_ts]
        if pert_mkt_sigs != base_prefix:
            failures.append(f"Future-perturbation (market) lookahead leak at probe idx={idx} (ts={probe_ts})")

        # 2b. Fair-probability perturbation (market quotes left intact)
        if any(stream[j].get("fair_prob") is not None for j in range(idx + 1, n)):
            pert_fp = [dict(ev) for ev in stream]
            for j in range(idx + 1, n):
                fp = pert_fp[j].get("fair_prob")
                if fp is not None:
                    pert_fp[j]["fair_prob"] = _flip_scalar(fp)
            pert_fp_sigs = [s for s in strategy_fn(pert_fp, params) if int(s["decision_ts_ns"]) <= probe_ts]
            if pert_fp_sigs != base_prefix:
                failures.append(f"Future-perturbation (fair_prob) lookahead leak at probe idx={idx} (ts={probe_ts})")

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


def _strict_json_equal(a: Any, b: Any) -> bool:
    """Strict recursive JSON equality preserving bool vs int and exact Decimal numeric values."""
    if isinstance(a, bool) or isinstance(b, bool):
        return type(a) is type(b) and a == b
    if isinstance(a, (int, Decimal)) and isinstance(b, (int, Decimal)):
        return Decimal(a) == Decimal(b)
    if type(a) is not type(b):
        return False
    if isinstance(a, dict):
        if a.keys() != b.keys():
            return False
        return all(_strict_json_equal(a[k], b[k]) for k in a)
    if isinstance(a, list):
        return len(a) == len(b) and all(_strict_json_equal(x, y) for x, y in zip(a, b))
    return a == b


def compare_golden_traces(
    expected_jsonl: str | Path,
    actual_jsonl: str | Path,
    *,
    required_fields: Sequence[str] = (),
) -> tuple[bool, list[str]]:
    """Compare golden_inputs/golden_intents/golden_execution JSONL traces record-by-record.

    Enforces non-empty decision coverage, exact Decimal numeric parsing (zero float rounding),
    strict JSON type equality (`False != 0`), and optional required record keys across Python
    research, zero-shared-code lead audits, and Rust production replay.
    """
    import json

    exp_p = Path(expected_jsonl)
    act_p = Path(actual_jsonl)
    if not exp_p.is_file():
        return False, [f"Missing expected golden trace: {exp_p}"]
    if not act_p.is_file():
        return False, [f"Missing actual trace: {act_p}"]

    exp_lines = [ln for ln in exp_p.read_text(encoding="utf-8").splitlines() if ln.strip()]
    act_lines = [ln for ln in act_p.read_text(encoding="utf-8").splitlines() if ln.strip()]
    if not exp_lines:
        return False, ["Expected golden trace is empty (must contain at least one decision record)"]
    if not act_lines:
        return False, ["Actual trace is empty (must contain at least one decision record)"]

    diffs: list[str] = []
    if len(exp_lines) != len(act_lines):
        diffs.append(f"Trace record count mismatch: expected {len(exp_lines)}, actual {len(act_lines)}")

    req_set = set(required_fields)
    for idx, (el, al) in enumerate(zip(exp_lines, act_lines)):
        try:
            e_obj = json.loads(el, parse_float=Decimal)
            a_obj = json.loads(al, parse_float=Decimal)
        except json.JSONDecodeError as exc:
            diffs.append(f"Malformed JSON at line {idx + 1}: {exc}")
            continue
        if not isinstance(e_obj, dict) or not e_obj:
            diffs.append(f"Line {idx + 1} expected record must be a non-empty JSON object")
            continue
        if not isinstance(a_obj, dict) or not a_obj:
            diffs.append(f"Line {idx + 1} actual record must be a non-empty JSON object")
            continue
        missing_e = sorted(req_set - set(e_obj.keys()))
        missing_a = sorted(req_set - set(a_obj.keys()))
        if missing_e or missing_a:
            diffs.append(f"Line {idx + 1} missing required fields: expected_missing={missing_e} actual_missing={missing_a}")
            continue
        if not _strict_json_equal(e_obj, a_obj):
            keys = sorted(set(e_obj.keys()) | set(a_obj.keys()))
            changed = [k for k in keys if k not in e_obj or k not in a_obj or not _strict_json_equal(e_obj[k], a_obj[k])]
            diffs.append(f"Line {idx + 1} mismatch on fields {changed}: expected={e_obj!r} actual={a_obj!r}")
            if len(diffs) >= 20:
                break
    return len(diffs) == 0, diffs
