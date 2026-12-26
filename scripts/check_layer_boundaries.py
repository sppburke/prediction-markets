#!/usr/bin/env python3
"""Enforce workspace layer boundaries from `cargo metadata`:

- Every workspace crate lives under `platform/`, `venues/<venue>/`, or `strategies/<strategy>/`.
- `platform/` never depends on `venues/` or `strategies/`.
- `venues/<venue>/` never depends on `strategies/` or another venue; `source-*` never depends on `venue-*`.
- `strategies/<strategy>/` never depends on another strategy.
- Nothing in the workspace lives under or depends on `research/` (or any non-workspace local path outside `third_party/`).
"""

from __future__ import annotations

import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def classify(rel_path: str) -> tuple[str, str]:
    parts = Path(rel_path).parts
    if len(parts) >= 2 and parts[0] == "platform":
        return ("platform", "")
    if len(parts) >= 3 and parts[0] == "venues":
        return ("venue", parts[1])
    if len(parts) >= 3 and parts[0] == "strategies":
        return ("strategy", parts[1])
    return ("invalid", rel_path)


def check_graph(packages: list[dict], root: Path) -> list[str]:
    by_name: dict[str, tuple[str, str, str]] = {}
    workspace_dirs: set[Path] = set()
    errors: list[str] = []
    for pkg in packages:
        manifest = Path(pkg["manifest_path"]).resolve()
        if not manifest.is_relative_to(root):
            continue
        rel = manifest.parent.relative_to(root).as_posix()
        layer, scope = classify(rel)
        if layer == "invalid":
            errors.append(f"{pkg['name']} at {rel}: must live under platform/, venues/<venue>/, or strategies/<strategy>/")
            continue
        by_name[pkg["name"]] = (layer, scope, rel)
        workspace_dirs.add(manifest.parent)

    for pkg in packages:
        name = pkg["name"]
        if name not in by_name:
            continue
        src_layer, src_scope, src_rel = by_name[name]
        for dep in pkg.get("dependencies", []):
            dep_name = dep["name"]
            if dep.get("path"):
                dep_path = Path(dep["path"]).resolve()
                if not dep_path.is_relative_to(root):
                    errors.append(f"{name} ({src_rel}) must not depend on external local path {dep_name} ({dep_path})")
                    continue
                dst_rel = dep_path.relative_to(root).as_posix()
                if Path(dst_rel).parts[:1] == ("third_party",):
                    continue
                if dep_path not in workspace_dirs:
                    errors.append(f"{name} ({src_rel}) must not depend on non-workspace local path {dep_name} ({dst_rel})")
                    continue
                dst_layer, dst_scope = classify(dst_rel)
                if dst_layer == "invalid":
                    errors.append(f"{name} ({src_rel}) must not depend on non-layer local path {dep_name} ({dst_rel})")
                    continue
            elif dep_name in by_name:
                dst_layer, dst_scope, dst_rel = by_name[dep_name]
            else:
                continue

            if src_layer == "platform" and dst_layer != "platform":
                errors.append(f"{name} ({src_rel}) must not depend on {dep_name} ({dst_rel})")
            elif src_layer == "venue":
                if dst_layer == "strategy":
                    errors.append(f"{name} ({src_rel}) must not depend on strategy crate {dep_name} ({dst_rel})")
                elif dst_layer == "venue" and dst_scope != src_scope:
                    errors.append(f"{name} ({src_rel}) must not depend on another venue {dep_name} ({dst_rel})")
            elif src_layer == "strategy" and dst_layer == "strategy" and dst_scope != src_scope:
                errors.append(f"{name} ({src_rel}) must not depend on another strategy {dep_name} ({dst_rel})")
            if name.startswith("pe-source-") and dep_name.startswith("pe-venue-"):
                errors.append(f"{name} ({src_rel}) must not depend on venue crate {dep_name} ({dst_rel})")
    return errors


def self_test() -> None:
    fake_root = Path("/repo")
    bad = [
        {"name": "pe-core-types", "manifest_path": "/repo/platform/core-types/Cargo.toml",
         "dependencies": [
             {"name": "pe-venue-kalshi"},
             {"name": "pe-research-exp", "path": "/repo/research/exp"},
         ]},
        {"name": "pe-venue-kalshi", "manifest_path": "/repo/venues/kalshi/venue/Cargo.toml",
         "dependencies": [
             {"name": "pe-strategy-a"},
             {"name": "vendored-sdk", "path": "/repo/third_party/sdk"},
             {"name": "unlisted-helper", "path": "/repo/venues/kalshi/helper"},
             {"name": "external-local", "path": "/tmp/outside-crate"},
         ]},
        {"name": "pe-source-kalshi", "manifest_path": "/repo/venues/kalshi/source/Cargo.toml",
         "dependencies": [{"name": "pe-venue-kalshi"}]},
        {"name": "pe-strategy-a", "manifest_path": "/repo/strategies/a/crates/a/Cargo.toml",
         "dependencies": [{"name": "pe-strategy-b"}]},
        {"name": "pe-strategy-b", "manifest_path": "/repo/strategies/b/crates/b/Cargo.toml",
         "dependencies": [
             {"name": "pe-core-types", "path": "/repo/research/core-types"},
         ]},
        {"name": "pe-exp", "manifest_path": "/repo/research/exp/Cargo.toml", "dependencies": []},
    ]
    found = check_graph(bad, fake_root)
    if len(found) != 9:
        raise RuntimeError(f"self-test expected 9 violations, got {len(found)}: {found!r}")


def main() -> int:
    self_test()
    meta = json.loads(subprocess.check_output(
        ["cargo", "metadata", "--no-deps", "--locked", "--format-version", "1"],
        cwd=ROOT, text=True,
    ))
    errors = check_graph(meta["packages"], ROOT.resolve())
    if errors:
        print("\n".join(errors), file=sys.stderr)
        return 1
    print(f"OK: {len(meta['packages'])} workspace crates obey platform/venues/strategies layer boundaries")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
