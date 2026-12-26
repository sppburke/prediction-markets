#!/usr/bin/env python3
"""The checks CI runs and the rules that select them.

    run_ci_suites.py scope BASE          which suites the change since BASE needs, as GitHub job outputs
    run_ci_suites.py contracts | lint | drift | postgres
                                         one group; each is a CI job
    run_ci_suites.py harness [MODULE]    portable tests or one mandatory host integration
    run_ci_suites.py local [--jobs N]    every suite CI would run for this commit against main

Suites run as isolated processes, bounded by --jobs. Their mutable fixtures are temporary or in-memory;
repository paths are read-only inputs. Add future Python suites to DRIFT_SUITES. A suite listed in
DRIFT_SHARDS runs as that many processes, each given SHARD=i/n (the suite keeps every n-th test); they
start first because they are the longest.
"""

from __future__ import annotations

import argparse
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack
import json
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
import time


ROOT = Path(__file__).resolve().parent.parent
DRIFT_SUITES = (
    "scripts/check_sql_unfiltered_dml.py",
    "scripts/test_run_ci_suites.py",
    "strategies/copy-trade/ranking/test_push_ranking_filter.py",
    "strategies/copy-trade/ranking/test_ranker_decay.py",
    "strategies/copy-trade/ranking/test_rank_72hr_consolidated.py",
    "strategies/copy-trade/tools/test_clob_reconciliation.py",
    "strategies/copy-trade/ranking/test_rank_cycle_manifest.py",
    "strategies/copy-trade/ranking/test_rank_and_push_loop.py",
    "strategies/copy-trade/monitoring/test_pe_watchdog.py",
    "strategies/copy-trade/monitoring/test_missed_copy_check.py",
    "strategies/copy-trade/ranking/test_ranker_duck_parity.py",
    "strategies/copy-trade/ranking/test_latency_shift_ref_oracle.py",
    "strategies/copy-trade/tools/test_probe_gamma_ua.py",
)
DRIFT_SHARDS = {"strategies/copy-trade/ranking/test_rank_and_push.py": 4}
HUB_PYTHON = "/mnt/data/market-data/.venv/bin/python"
HARNESS_INTEGRATIONS = {
    "staging preflight": "test_staging_preflight.py",
    "accelerator parity": "test_accelerator_parity.py",
}
CONTRACTS = {
    "skill projections": "bash scripts/check_skill_parity.sh && bash scripts/check_skill_parity.sh --sync"
                         " && git diff --exit-code -- .claude CLAUDE.md",
    "documents": "python3 scripts/check_documents.py",
    "research harness": "PYTHONPATH=research/harness/src python3 -B scripts/run_ci_suites.py harness",
    "research recorders": "PYTHONPATH=research/recorders:research/harness/src python3 -B -m unittest discover"
                          " -s research/recorders/tests",
    # `bash -n a.sh b.sh` checks only the first file, so each script gets its own call.
    "shell syntax": "for script in scripts/*.sh strategies/copy-trade/ranking/*.sh"
                    " strategies/copy-trade/deploy/*.sh strategies/copy-trade/db/*.sh"
                    " strategies/copy-trade/db/paper_reset/*.sh site/deploy/*.sh"
                    " research/harness/scripts/*.sh;"
                    " do bash -n \"$script\" || exit 1; done",
}
LINT = {
    "toolchain": "rustc --version | grep -F 1.95.0",
    "format": "cargo fmt --all --check",
    "clippy": "cargo clippy --workspace --all-targets --all-features -- -D warnings",
    "dependency policy": "cargo deny check",
    "advisories": "cargo audit",
    "lockfile": "cargo metadata --locked --format-version 1 > /dev/null",
    "research engine": "cargo test --locked --manifest-path research/engine/Cargo.toml",
    "layer boundaries": "python3 scripts/check_layer_boundaries.py",
    "vendored SDK": "bash scripts/check_polymarket_sdk_vendor.sh",
}
NEXTEST = {"nextest": "cargo nextest run --workspace --all-features"}
SITE = {"site": "cd site && npm ci && npm run lint && npm run test && npm run build"}
SITE_FILES = r"site/|\.github/workflows/site\.yml$"
ACTIVATION = {
    "generation": "strategies/copy-trade/deploy/test_activate_generation.sh",
    "financial": "strategies/copy-trade/db/paper_reset/test_activate_financial_era.sh",
}
SHARDS = {name: [f"{index}/{total}" for index in range(1, total + 1)]
          for name, total in {"nextest": 4, "generation": 3, "financial": 8}.items()}

# A suite is skipped only when every changed file is one it cannot read, so a new kind of file runs it.
NO_SUITE_READS = SITE_FILES + r"|\.agents/|\.claude/|docs/.*\.md$|strategies/[^/]+/docs/.*\.md$|research/(?!engine/).*|[^/]+\.md$"
CANNOT_READ = {
    "rust": NO_SUITE_READS + r"|strategies/copy-trade/deploy/systemd/"
            r"|strategies/copy-trade/monitoring/(test_)?(pe_watchdog|missed_copy_check)\.py$",
    "drift": NO_SUITE_READS + r"|research/engine/.*",
}
# The activation suites read only these files. The workflow is listed because it defines their jobs.
READS = {
    "generation": r"strategies/copy-trade/(deploy/(?!systemd/|vps_grant_pe_service_sudo\.sh$)|db/paper_reset/)|\.github/workflows/ci\.yml$",
    "financial": r"strategies/copy-trade/(deploy/(?!systemd/|vps_grant_pe_service_sudo\.sh$)|db/paper_reset/)"
                 r"|strategies/copy-trade/db/(supabase_\w+|migrate_service_config_545)\.sql$"
                 r"|strategies/copy-trade/crates/service/src/disk_monitor\.rs$|\.github/workflows/ci\.yml$",
}


def output(*command):
    return subprocess.run(command, cwd=ROOT, check=True, stdout=subprocess.PIPE, text=True).stdout.strip()


def uncommitted():
    return output("git", "status", "--porcelain", "--untracked-files=normal")


def changed_files(base):
    """Files HEAD changes since it left `base`. A missing base is an error, not an empty change."""
    fork = output("git", "merge-base", base, "HEAD")
    # Git quotes a path with a non-ASCII character by default, and a quoted path matches no list.
    return output("git", "-c", "core.quotePath=false", "diff", "--no-renames", "--name-only", fork,
                  "HEAD").splitlines()


def select(changed):
    def affects(suite):
        return any(not re.match(CANNOT_READ[suite], path) for path in changed)

    def reads(suite):
        return any(re.match(READS[suite], path) for path in changed)

    rust = affects("rust")
    return {
        "rust": rust,
        "nextest": SHARDS["nextest"] if rust else [],
        "drift": affects("drift"),
        "generation": SHARDS["generation"] if reads("generation") else [],
        "financial": SHARDS["financial"] if reads("financial") else [],
    }


def already_passed(before):
    """Whether CI passed on a pull request with exactly this content.

    GitHub tests a pull request merged into main. When the tested head already contained the previous
    main, that merge is the head itself, so an equal tree means the same content.
    """
    tree = output("git", "rev-parse", "HEAD^{tree}")
    runs = output("gh", "api", f"repos/{os.environ['GITHUB_REPOSITORY']}/actions/workflows/ci.yml/runs"
                  "?event=pull_request&status=success&per_page=100",
                  "--jq", ".workflow_runs[] | .head_commit.tree_id + \" \" + .head_sha")
    for tested, _, head in (line.partition(" ") for line in runs.splitlines()):
        if tested == tree:
            output("git", "fetch", "--quiet", "origin", head)
            return subprocess.run(["git", "merge-base", "--is-ancestor", before, head], cwd=ROOT).returncode == 0
    return False


def scope(base):
    selected = select(changed_files(base))
    if os.environ["GITHUB_EVENT_NAME"] == "push":
        try:
            passed = already_passed(base)
        except subprocess.CalledProcessError as error:
            print(f"cannot look up earlier runs, running everything: {error}", file=sys.stderr)
            passed = False
        if passed:
            # Only main can save the build cache pull requests start from; its first nextest shard does.
            selected = {**select([]), "nextest": selected["nextest"][:1]}
        else:
            selected = select([".github/workflows/ci.yml"])
    for name, value in selected.items():
        line = f"{name}={json.dumps(value)}"
        print(line)
        print(line, file=sys.stderr)


def commands(group):
    return [(name, ["bash", "-c", command], {}, ROOT) for name, command in group.items()]


def run_harness(module):
    """Exclude host dependencies before importing any tests on hosted CI."""
    import unittest

    tests = ROOT / "research/harness/tests"
    if module and module not in HARNESS_INTEGRATIONS.values():
        sys.exit(f"unknown harness integration: {module}")
    patterns = [module] if module else [
        path.name for path in sorted(tests.glob("test*.py")) if path.name not in HARNESS_INTEGRATIONS.values()
    ]
    loader = unittest.TestLoader()
    suite = unittest.TestSuite(loader.discover(str(tests), pattern) for pattern in patterns)
    result = unittest.TextTestRunner().run(suite)
    if not result.testsRun or (module and result.skipped):
        sys.exit(f"{module or 'portable harness'}: ran {result.testsRun}, skipped {len(result.skipped)}")
    return int(not result.wasSuccessful())


def drift_suites():
    return ([(f"{Path(path).name} {index}/{total}", [sys.executable, str(ROOT / path)],
              {"SHARD": f"{index}/{total}"}, None)
             for path, total in DRIFT_SHARDS.items() for index in range(1, total + 1)]
            + [(Path(path).name, [sys.executable, str(ROOT / path)], {}, None) for path in DRIFT_SUITES])


def psql(url, *arguments):
    return output("psql", url, "-X", "-q", "-v", "ON_ERROR_STOP=1", *arguments)


def postgres_suites(stack):
    """Start a throwaway server, load the schemas once, and give each suite its own copy."""
    container = output("docker", "run", "--detach", "--rm", "--env", "POSTGRES_PASSWORD=postgres",
                       "--publish", "127.0.0.1::5432", "postgres:16")
    stack.callback(output, "docker", "rm", "--force", "--volumes", container)
    server = f"postgres://postgres:postgres@{output('docker', 'port', container, '5432')}"
    admin, template = f"{server}/postgres", f"{server}/pe_ci_template"
    deadline = time.monotonic() + 60
    while subprocess.run(["psql", admin, "-Xqc", "select 1"], capture_output=True).returncode:
        if time.monotonic() > deadline:
            raise RuntimeError("postgres:16 did not accept connections within 60 s")
        time.sleep(0.5)

    # The Supabase roles the grants refer to.
    psql(admin, "-c", "create role anon nologin nobypassrls", "-c", "create role authenticated nologin nobypassrls",
         "-c", "create role service_role nologin bypassrls", "-c", "create database pe_ci_template")
    # The multi-account schema loads twice to prove it can be applied again.
    for schema in ("schema", "paper_state_schema", "wallet_live_stats_mv", "multi_account_live_schema",
                   "multi_account_live_schema"):
        psql(template, "-f", f"strategies/copy-trade/db/supabase_{schema}.sql")
    urls = {name: f"{server}/pe_ci_{name}" for name in ("multi_account", "ranking", "wallet_live_stats")}
    for name in urls:
        psql(admin, "-c", f"create database pe_ci_{name} template pe_ci_template")
    return [
        ("legacy-to-financial", ["bash", str(ROOT / "strategies/copy-trade/deploy/test_legacy_to_financial_pg.sh")],
         {"PG_ADMIN_URL": admin, "PG_LEGACY_URL": f"{server}/pe_legacy_545"}, None),
        ("multi-account", ["bash", str(ROOT / "strategies/copy-trade/db/test_multi_account_schema.sh"), urls["multi_account"]],
         {"PE_MULTI_ACCOUNT_TEST_DISPOSABLE": "1"}, None),
        ("pg_parity", ["cargo", "nextest", "run", "-p", "pe-service", "--features", "scenario", "--test", "pg_parity",
                       "--test-threads", "8"], {"PE_TEST_PG_URL": template}, ROOT),
        ("ranking-publication", [sys.executable, str(ROOT / "strategies/copy-trade/ranking/test_ranking_publish_rpc.py")],
         {"PE_TEST_PG_URL": urls["ranking"]}, None),
        ("wallet-live-stats", ["bash", str(ROOT / "strategies/copy-trade/db/test_wallet_live_stats_pg.sh"), urls["wallet_live_stats"]],
         {"PE_WALLET_STATS_TEST_DISPOSABLE": "1"}, None),
    ]


def activation_suites(selected):
    return [(f"{name} activation {shard}", ["bash", str(ROOT / script)], {"SHARD": shard}, None)
            for name, script in ACTIVATION.items() for shard in selected[name]]


def local_suites(stack):
    # Against an outdated main a revert looks like no change at all.
    output("git", "fetch", "--quiet", "origin", "main")
    changed = changed_files("FETCH_HEAD")
    selected = select(changed)
    suites = []
    if selected["rust"]:
        suites += commands(NEXTEST) + commands(LINT) + postgres_suites(stack)
    suites += activation_suites(selected)
    if selected["drift"]:
        suites += drift_suites()
    if any(re.match(SITE_FILES, path) for path in changed):
        suites += commands(SITE)
    if any(re.match(r"research/harness/|scripts/(test_)?run_ci_suites\.py$", path) for path in changed):
        suites += [(name, [HUB_PYTHON, "-B", "scripts/run_ci_suites.py", "harness", module],
                    {"PYTHONPATH": "research/harness/src"}, ROOT)
                   for name, module in HARNESS_INTEGRATIONS.items()]
    return suites + commands(CONTRACTS)


def run_suite(command, overrides, cwd):
    started = time.monotonic()
    with tempfile.TemporaryDirectory(prefix="pe-ci-suite-") as directory:
        work = Path(directory)
        tmp = work / "tmp"
        tmp.mkdir()
        env = dict(os.environ, TMPDIR=str(tmp), RUNNER_TEMP=str(tmp), PYTHONDONTWRITEBYTECODE="1",
                   PATH=f"{Path(sys.executable).parent}{os.pathsep}{os.environ['PATH']}")
        # One thread per suite: the pool already uses every core.
        for name in ("OPENBLAS_NUM_THREADS", "OMP_NUM_THREADS", "MKL_NUM_THREADS",
                     "NUMEXPR_NUM_THREADS"):
            env[name] = "1"
        env.pop("PE_TEST_PG_URL", None)  # as in CI, only the Postgres suites get a server
        env.update(overrides)
        with tempfile.TemporaryFile() as log:
            try:
                result = subprocess.run(command, cwd=cwd or work, env=env,
                                        stdout=log, stderr=subprocess.STDOUT)
                status = result.returncode
            except OSError as error:
                log.write(str(error).encode())
                status = 1
            log.seek(0)
            text = log.read().decode("utf-8", errors="replace")
    return status, time.monotonic() - started, text


def run_suites(suites, workers):
    started = time.monotonic()
    print(f"Running {len(suites)} suites with at most {workers} workers", flush=True)
    failures = 0
    with ThreadPoolExecutor(max_workers=workers) as pool:
        pending = {pool.submit(run_suite, command, env, cwd): name
                   for name, command, env, cwd in suites}
        for future in as_completed(pending):
            status, elapsed, text = future.result()
            name = pending[future]
            print(f"{'FAIL' if status else 'PASS'}: {name} (exit {status}, {elapsed:.2f}s)",
                  flush=True)
            if status:
                failures += 1
                print(text, end="" if text.endswith("\n") else "\n", flush=True)
            elif text.strip():
                print(text.strip().splitlines()[-1], flush=True)
    print(f"Suites: {len(suites) - failures} passed, {failures} failed; "
          f"wall time {time.monotonic() - started:.2f}s", flush=True)
    return 1 if failures else 0


def main():
    cores = int(subprocess.check_output(["nproc"], text=True).strip())
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("action", choices=("scope", "contracts", "harness", "lint", "drift", "postgres", "local"))
    parser.add_argument("base", nargs="?", help="scope: comparison commit. harness: integration module filename")
    parser.add_argument("--jobs", type=int, help="most processes at once (default: nproc; for local, half of it)")
    args = parser.parse_args()
    if args.action == "harness":
        return run_harness(args.base)
    if args.action == "scope":
        scope(args.base)
        return 0
    with ExitStack() as stack:
        if args.action == "local":
            commit = output("git", "rev-parse", "HEAD")
            if uncommitted():
                sys.exit("Uncommitted changes: commit first, so the result belongs to the commit you push.")
            jobs = args.jobs or max(1, cores // 2)
            # Cargo and nextest run beside the pool, so they get the same bound.
            os.environ.update(CARGO_BUILD_JOBS=str(jobs), NEXTEST_TEST_THREADS=str(jobs), RUSTFLAGS="-D warnings")
            status = run_suites(local_suites(stack), jobs)
            if uncommitted() or output("git", "rev-parse", "HEAD") != commit:
                sys.exit("The checkout changed while the suites ran: run them again.")
            print(f"{'FAILED' if status else 'PASSED'}: {commit}")
            return status
        suites = {"contracts": lambda: commands(CONTRACTS), "lint": lambda: commands(LINT), "drift": drift_suites,
                  "postgres": lambda: postgres_suites(stack)}[args.action]()
        return run_suites(suites, args.jobs or cores)


if __name__ == "__main__":
    raise SystemExit(main())
