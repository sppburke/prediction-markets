#!/usr/bin/env python3
"""Use-case and regression guard for the cron-ready `strategies/copy-trade/ranking/rank_and_push.sh` wrapper.

The wrapper orchestrates a long-running pipeline over a large cache and live APIs, so it
cannot be run for real in CI. This test instead stands up a fully *stubbed* repo root —
a fake `target/release/pe-bootstrap` plus fake pass-1/pass-2/push Python scripts — and
drives the real wrapper against it. No network, no real data, deterministic.

What it locks (the things that would silently break cron if wired wrong):
  - default universe source is `--universe-from-trades`, never `--universe ""` (the ranker
    hard-errors on neither/both);
  - schema-one refresh refuses before discovery or backfill; schema-two uses its candidate lane;
  - both refresh stages skipped remains a no-op for publication recovery and pure re-push;
  - a stage exiting 1 (fatal) DOES abort, before ranking;
  - the persistent kernel lock blocks a real concurrent holder and never removes its inode;
  - the skip flags bypass Step 0 / ranking for a pure re-push;
  - zero-arg invocation auto-creates a timestamped out-dir;
  - a clean cron/nohup PATH still selects the repository Python environment;
  - PE_PYTHON overrides repository environments and accepts executable paths with spaces;
  - a missing interpreter or dependency fails before the lock, output dir, or data refresh;
  - the production half-life default is threaded to both passes.
  - a durable logical-cycle pointer exists before activation and a zero-argument retry
    reuses its exact run directory / activation batch instead of admitting another cohort;
  - successful publication performs no automatic purge, reclamation, index rebuild, or
    WAL checkpoint, including through the pure re-push path.

Run: `python3 strategies/copy-trade/ranking/test_rank_and_push.py`
  or: `pytest strategies/copy-trade/ranking/test_rank_and_push.py -v`
"""
import csv
import os
import hashlib
import json
import shutil
import shlex
import signal
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

WRAPPER = Path(__file__).resolve().parent / "rank_and_push.sh"

# Production half-life default baked into the wrapper. Pinned here so an intentional change
# updates the wrapper literal and this constant together.
EXPECTED_DEFAULT_HALF_LIFE = "30"
CYCLE_SETTINGS = {
    "market_recurrences": "PE_BOOTSTRAP_MARKET_RECURRENCES",
    "rank_market_recurrences": "PE_RANK_MARKET_RECURRENCES",
    "research_link_dir": "PE_RANK_RESEARCH_LINK_DIR",
}


def _write_exec(path: Path, body: str) -> None:
    path.write_text(body)
    path.chmod(path.stat().st_mode | stat.S_IEXEC | stat.S_IXGRP | stat.S_IXOTH)


class RankAndPushScenario(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        (self.root / "strategies" / "copy-trade" / "ranking").mkdir(parents=True)
        (self.root / "target" / "release").mkdir(parents=True)
        (self.root / "data" / "eval-results").mkdir(parents=True)
        supplement = self.root / "strategies" / "copy-trade" / "ranking" / "ever-infra-wallets.txt"
        shutil.copy(WRAPPER.parent / "ever-infra-wallets.txt", supplement)

        # The wrapper must own interpreter selection. The sandbox's canonical repo environment
        # logs every invocation, then delegates to the interpreter running this test (CI installs
        # scripts/requirements.txt into it). Tests can replace this shim to exercise failures.
        self.python_log = self.root / "python_invocations.log"
        self.repo_python = self.root / ".venv-analysis" / "bin" / "python3"
        self._write_python_shim(self.repo_python, self.python_log)

        # The wrapper passes this cache path to refresh and rank stubs.
        with sqlite3.connect(self.root / "data" / "wallet_cache.db") as connection:
            connection.executescript(
                """
                PRAGMA user_version = 1;
                CREATE TABLE trades (wallet_hex TEXT, timestamp_unix INTEGER);
                CREATE TABLE market_resolutions (fetched_at_unix INTEGER);
                CREATE TABLE source_cursor (key TEXT PRIMARY KEY, value TEXT, updated_at INTEGER);
                CREATE TABLE wallets (
                    wallet_hex TEXT PRIMARY KEY, is_active INTEGER NOT NULL, is_infra INTEGER NOT NULL
                );
                CREATE VIEW active_tradeable_wallets AS
                    SELECT * FROM wallets WHERE is_active = 1 AND is_infra = 0;
                INSERT INTO trades VALUES ('0xabc', 1788192000);
                INSERT INTO market_resolutions VALUES (1788192000);
                INSERT INTO source_cursor VALUES ('clob_closed', '', 1788192000);
                INSERT INTO wallets VALUES ('0xabc', 1, 0);
                """
            )

        # Copy the wrapper-under-test into the sandbox so its `cd "$(dirname "$0")/.."`
        # lands in <tmp>, where the stubs / .env / target/release live.
        self.wrapper = self.root / "strategies/copy-trade/ranking" / "rank_and_push.sh"
        shutil.copy(WRAPPER, self.wrapper)
        shutil.copy(WRAPPER.parent / "rank_cycle_manifest.py", self.root / "strategies/copy-trade/ranking")
        shutil.copy(WRAPPER.parent / "partial_backfill_wallets.py", self.root / "strategies/copy-trade/ranking")
        shutil.copy(WRAPPER.parent / "ever_infra_wallets.py", self.root / "strategies/copy-trade/ranking")
        shutil.copy(WRAPPER.parent / "ranker_decay.py", self.root / "strategies/copy-trade/ranking")
        shutil.copy(WRAPPER.parent / "capacity_sampler.py", self.root / "strategies/copy-trade/ranking")

        # The fake publisher below does not contact this syntactically valid endpoint.
        (self.root / ".env").write_text(
            "SUPABASE_URL=http://127.0.0.1:9\nSUPABASE_SECRET_KEY=test-secret\n"
        )

        # The bootstrap stub records argv and PE_BOOTSTRAP_FETCH_RESOLUTIONS in separate
        # logs under the sandbox root. Concurrent children can interleave their writes,
        # so line numbers cannot reliably pair the logs. STUB_EXIT_<sub_with_underscores>
        # controls each subcommand's exit status and defaults to zero.
        _write_exec(
            self.root / "target" / "release" / "pe-bootstrap",
            '#!/usr/bin/env bash\n'
            'if [[ "$1" == "pipeline-versions" ]]; then\n'
            '  echo pipeline-versions >> pipeline_versions.log\n'
            '  printf \'%s\\n\' \'{"source":"polymarket-public-activity","activity_schema":2,"activity_parser":2,"clob_resolution_schema":2,"clob_resolution_parser":2,"cache_schema":2,"configuration":1}\'\n'
            '  exit 0\n'
            'fi\n'
            'echo "$*" >> pe_bootstrap.log\n'
            'if [[ -n "${STUB_RECORD_SAMPLED:-}" && ! -e sampled.log ]]; then\n'
            '  found=no; for f in data/eval-results/cron-*/capacity_samples.jsonl; do [[ -s "$f" ]] && found=yes; done\n'
            '  echo "$found" > sampled.log\n'
            'fi\n'
            'echo "${PE_BOOTSTRAP_FETCH_RESOLUTIONS:-}" >> pe_bootstrap_env.log\n'
            'echo "${PE_BOOTSTRAP_PURGE_DECISION_CSV:-}" >> pe_bootstrap_purge_csv.log\n'
            'if [[ -f data/eval-results/rank_and_push.cycle ]]; then\n'
            '  cycle="$(tr -d "\\n" < data/eval-results/rank_and_push.cycle)"\n'
            'else\n'
            '  cycle=missing\n'
            'fi\n'
            # Fresh-lane children run concurrently: append each observation in one write.
            'printf "%s\\n" "$cycle" >> pe_bootstrap_cycle.log\n'
            'if [[ -n "${STUB_WAIT_SAMPLE:-}" && "$1" == "$STUB_WAIT_SAMPLE" ]]; then\n'
            '  for _ in $(seq 300); do\n'
            '    for f in data/eval-results/cron-*/capacity_samples.jsonl; do [[ -s "$f" ]] && break 2; done\n'
            '    sleep 0.1\n'
            '  done\n'
            'fi\n'
            'sub="$1"\n'
            'key="STUB_EXIT_${sub//-/_}"\n'
            'code="${!key:-0}"\n'
            'if [[ "$sub" == cache-finalize-v2 && " $* " == *" --ready-file "* && "$code" == 0 ]]; then\n'
            f'  exec {shlex.quote(sys.executable)} strategies/copy-trade/ranking/_stub_stage2_ready.py "$@"\n'
            'fi\n'
            'exit "$code"\n',
        )

        _write_exec(self.root / "strategies/copy-trade/ranking/_stub_stage2_ready.py", """#!/usr/bin/env python3
import hashlib, json, os, signal, sys
from pathlib import Path
a = sys.argv[1:]
def opt(name): return a[a.index(name) + 1]
ready, db, record = (Path(opt(name)) for name in ('--ready-file', '--db', '--stage-record'))
assert (ready.parent / 'candidate_cycle_manifest.json').is_file()
if Path('capture_started').exists():
    assert Path('capture_done').is_file()
    try: os.kill(int(Path('capture_started').read_text()), 0)
    except ProcessLookupError: pass
    else: raise AssertionError('capture was not joined')
Path('stage2_started').write_text(str(os.getpid()))
Path('stage2_marker_path').write_text(str(ready))
mode = os.environ.get('STUB_STAGE2_MODE', 'normal')
def stopped(_signal, _frame):
    Path('stage2_reaped').write_text('yes')
    raise SystemExit(143)
signal.signal(signal.SIGTERM, stopped)
if mode == 'fail-before': raise SystemExit(43)
if mode == 'no-marker': raise SystemExit(0)
if mode == 'temp-fail':
    record.with_name(f'.{record.name}.{os.getpid()}.tmp').write_text('unfinished')
    raise SystemExit(46)
if ready.exists() or ready.is_symlink(): raise SystemExit(1)
marker = dict(version=1, pid=os.getpid(), cache_path=str(db.resolve()), stage_record=str(record))
if mode in ('foreign', 'invalid'): marker['pid'] += 1
if mode == 'malformed': ready.write_text('{')
elif mode == 'symlink': ready.symlink_to('missing')
else: ready.write_text(json.dumps(marker))
if mode in ('block', 'fail-after', 'interrupt'):
    with open('stage2-release.pipe') as release: release.read()
if mode == 'fail-after': raise SystemExit(44)
if Path('strategies/copy-trade/ranking/_stub_cache_ops.py').exists():
    record.write_text(json.dumps(dict(cache_path=str(db.resolve()), cache_sha256=hashlib.sha256(db.read_bytes()).hexdigest(),
                                      attempt=str(ready))))
if mode == 'renamed-fail': raise SystemExit(45)
Path('stage2_done').write_text('yes')
""")

        # The export stub supplies the schema-two manifest before the pass-one stub writes its CSVs.
        _write_exec(
            self.root / "strategies/copy-trade/ranking" / "export_trades_parquet.py",
            "#!/usr/bin/env python3\n"
            "import os, sys\n"
            'open("export.log", "a").write(" ".join(sys.argv[1:]) + "\\n")\n'
            'import json\n'
            'a = sys.argv[1:]; out = a[a.index("--out-dir") + 1]\n'
            'os.makedirs(out, exist_ok=True)\n'
            'json.dump({"version": int(os.environ.get("STUB_EXPORT_VERSION", "2"))}, open(os.path.join(out, "schema_v2_export_manifest.json"), "w"))\n'
            'transient = os.environ.get("STUB_TRANSIENT")\n'
            'if transient:\n'
            '    import glob, time\n'
            '    open(transient, "wb").write(b"x" * 1_000_000)\n'
            '    name = os.path.basename(transient); deadline = time.time() + 30\n'
            '    while time.time() < deadline and not any(name in line for path in glob.glob("data/eval-results/cron-*/capacity_samples.jsonl") for line in open(path)):\n'
            '        time.sleep(0.05)\n'
            '    os.unlink(transient)\n'
            'raise SystemExit(int(os.environ.get("STUB_EXIT_export", "0")))\n',
        )
        _write_exec(
            self.root / "strategies/copy-trade/ranking" / "rank_72hr_buyandhold.py",
            "#!/usr/bin/env python3\n"
            "import os, sys\n"
            "a = sys.argv[1:]\n"
            'open("rank.log", "a").write(" ".join(a) + "\\n")\n'
            'rc = int(os.environ.get("STUB_EXIT_rank", "0"))\n'
            "if rc:\n"
            "    sys.exit(rc)\n"
            'out = a[a.index("--out-dir") + 1] if "--out-dir" in a else "."\n'
            "os.makedirs(out, exist_ok=True)\n"
            'open(os.path.join(out, "ranked_72hr_buyandhold.csv"), "w").write("wallet\\n0xabc\\n")\n'
            'open(os.path.join(out, "qualifying_positions_72hr.csv"), "w").write("wallet,outcome_id\\n0xabc,1\\n")\n',
        )
        # Fake pass-2 rerank: log argv, emit latency_shift_ranked.csv (non-empty).
        # The single pass-two invocation writes ranking and manifest.
        _write_exec(
            self.root / "strategies/copy-trade/ranking" / "latency_shift_rerank.py",
            "#!/usr/bin/env python3\n"
            "import os, sys\n"
            "ORACLE_VERSION = 1\n"
            "def main():\n"
            "    a = sys.argv[1:]\n"
            '    open("rerank.log", "a").write(" ".join(a) + "\\n")\n'
            '    out = a[a.index("--out-dir") + 1] if "--out-dir" in a else "."\n'
            "    os.makedirs(out, exist_ok=True)\n"
            '    rc = int(os.environ.get("STUB_EXIT_rerank", "0"))\n'
            "    if rc:\n"
            "        return rc\n"
            '    open(os.path.join(out, "latency_shift_ranked.csv"), "w").write("wallet\\n0xabc\\n")\n'
            '    if not os.environ.get("STUB_NO_MANIFEST"):\n'
            '        import hashlib, json\n'
            '        ranked = open(os.path.join(out, "latency_shift_ranked.csv"), "rb").read()\n'
            '        open(os.path.join(out, "oracle_manifest.json"), "w").write(json.dumps(\n'
            '            {"oracle": "first-entry-taker-print",\n'
            '             "price_band": {"minimum_inclusive": float(a[a.index("--price-min") + 1]), "maximum_exclusive": float(a[a.index("--price-max") + 1])},\n'
            '             "scheduled_horizon": {"minimum_secs": int(a[a.index("--min-ttr-secs") + 1]), "maximum_secs_exclusive": int(a[a.index("--ttr-max-secs") + 1])},\n'
            '             "latency_shift_secs": float(a[a.index("--latency-shift-secs") + 1]),\n'
            '             "oracle_version": 8, "inputs": {"market_scope_sha256": "e" * 64},\n'
            '             "market_scope": {"recurrence": "15m", "count": 1, "digest": "d" * 64, "end_date_min_unix": 0, "completed_at_unix": 1},\n'
            '             "outputs": {"latency_shift_ranked_sha256": hashlib.sha256(ranked).hexdigest()}}))\n'
            "    return 0\n"
            'if __name__ == "__main__":\n'
            "    raise SystemExit(main())\n",
        )
        # Fake push: log argv, emulate durable request/pending writes, and optionally
        # return the requested status (including EX_TEMPFAIL=75).
        _write_exec(
            self.root / "strategies/copy-trade/ranking" / "push_ranking_to_supabase.py",
            "#!/usr/bin/env python3\n"
            "import os, sys\n"
            "from pathlib import Path\n"
            "import hashlib, json\n"
            "a = sys.argv[1:]\n"
            'open("push.log", "a").write(" ".join(a) + "\\n")\n'
            'if "--validate-request" in a:\n'
            '    payload = json.load(open(a[a.index("--validate-request") + 1]))\n'
            '    identity = {"batch": payload["batch"], "entries": payload["entries"]}\n'
            '    activation = payload.get("cache_activation")\n'
            '    if activation is not None: identity["cache_activation"] = activation\n'
            '    expected = hashlib.sha256(json.dumps(identity, allow_nan=False, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode()).hexdigest()\n'
            '    if payload.get("publish_key") != expected: raise SystemExit(1)\n'
            '    if activation is not None:\n'
            '        for key in ("side_path", "fixed_path", "prior_cache_backup_path", "expected_sha256"): print(activation[key])\n'
            '        if "stage_evidence_sha256" in activation: print(activation["stage_evidence_sha256"])\n'
            '    raise SystemExit(0)\n'
            'if "--request-file" in a:\n'
            '    request = Path(a[a.index("--request-file") + 1])\n'
            '    request.parent.mkdir(parents=True, exist_ok=True)\n'
            '    payload = {"version": 1, "batch": {}, "entries": [{"rank": 1, "wallet_hex": "0xabc"}], "keep_batches": 1080}\n'
            '    if "--manifest-file" in a:\n'
            '        manifest = json.load(open(a[a.index("--manifest-file") + 1]))\n'
            '        payload["batch"].update(ttr_floor_secs=manifest["scheduled_horizon"]["minimum_secs"])\n'
            '    if "--cache-side-db" in a:\n'
            '        stage = json.load(open(a[a.index("--cache-stage-record") + 1]))\n'
            '        payload["cache_activation"] = {\n'
            '            "side_path": a[a.index("--cache-side-db") + 1],\n'
            '            "fixed_path": a[a.index("--cache-fixed-db") + 1],\n'
            '            "prior_cache_backup_path": a[a.index("--prior-cache-backup") + 1],\n'
            '            "expected_sha256": stage["cache_sha256"],\n'
            '        }\n'
            '    identity = {"batch": payload["batch"], "entries": payload["entries"]}\n'
            '    if "cache_activation" in payload:\n'
            '        evidence = Path(payload["cache_activation"]["side_path"]).with_suffix(".stage.json")\n'
            '        if evidence.exists(): payload["cache_activation"]["stage_evidence_sha256"] = hashlib.sha256(evidence.read_bytes()).hexdigest()\n'
            '    if "cache_activation" in payload: identity["cache_activation"] = payload["cache_activation"]\n'
            '    payload["publish_key"] = hashlib.sha256(json.dumps(identity, allow_nan=False, ensure_ascii=False, separators=(",", ":"), sort_keys=True).encode()).hexdigest()\n'
            '    request.write_text(json.dumps(payload) + "\\n")\n'
            'if "--pending-file" in a:\n'
            '    pending = Path(a[a.index("--pending-file") + 1])\n'
            '    pending.parent.mkdir(parents=True, exist_ok=True)\n'
            '    pending.write_text(str(request) + "\\n")\n'
            'if os.environ.get("STUB_REPLACE_CYCLE"):\n'
            '    replacement = Path("data/eval-results/cron-20990101T000000Z")\n'
            '    replacement.mkdir(parents=True, exist_ok=True)\n'
            '    Path("data/eval-results/rank_and_push.cycle").write_text(str(replacement) + "\\n")\n'
            'raise SystemExit(int(os.environ.get("STUB_PUSH_EXIT", "0")))\n',
        )

        # Keep importable publisher contract owners real while stubbing network/CLI work.
        shutil.copy(WRAPPER.parent / "push_ranking_to_supabase.py", self.root / "strategies/copy-trade/ranking" / "publisher_contract.py")
        publisher = self.root / "strategies/copy-trade/ranking" / "push_ranking_to_supabase.py"
        body = publisher.read_text()
        publisher.write_text("from publisher_contract import build_parser, save_pending_pointer, load_publish_request\n"
                             + "if __name__ == '__main__':\n"
                             + "".join("    " + line + "\n" for line in body.splitlines()))

    def tearDown(self):
        self._tmp.cleanup()

    # ── helpers ──────────────────────────────────────────────────────────────────────
    def _write_python_shim(self, path, log):
        path.parent.mkdir(parents=True, exist_ok=True)
        _write_exec(
            path,
            "#!/usr/bin/env bash\n"
            f"printf '%s\\n' \"$*\" >> {shlex.quote(str(log))}\n"
            f"exec {shlex.quote(sys.executable)} \"$@\"\n",
        )

    def _run_env(self, exit_env=None):
        env = dict(os.environ)
        env.pop("PE_PYTHON", None)
        for variable in CYCLE_SETTINGS.values():
            env.pop(variable, None)
        env.update(exit_env or {})
        clock = self.root / "clock"
        if clock.is_dir():
            env["PATH"] = f"{clock}:{env['PATH']}"
        return env

    def _wrapper_command(self, args, fd9=None):
        command = ["bash", str(self.wrapper), *args]
        if fd9 is not None:
            # As under the loop supervisor, the wrapper inherits a lock on descriptor 9.
            command = ["bash", "-c", 'exec 9<>"$1"; flock -n 9 || exit 99; shift; exec "$@"', "bash", str(fd9), *command]
        return command

    def _run(self, *args, exit_env=None, fd9=None):
        env = RankAndPushScenario._run_env(self, exit_env)
        command = RankAndPushScenario._wrapper_command(self, args, fd9)
        # Its own session: a hang's timeout ends everything the wrapper started, and the cleanup
        # ends what a failing scenario left behind after the test's own assertions ran.
        process = subprocess.Popen(command, cwd=self.root, env=env, stdout=subprocess.PIPE,
                                   stderr=subprocess.PIPE, text=True, start_new_session=True)
        self.addCleanup(RankAndPushScenario._end_run_group, process.pid, str(self.root))
        try:
            stdout, stderr = process.communicate(timeout=60)
        except subprocess.TimeoutExpired:
            os.killpg(process.pid, signal.SIGKILL)
            process.communicate()
            raise
        return subprocess.CompletedProcess(command, process.returncode, stdout, stderr)

    @staticmethod
    def _end_run_group(group, root):
        """Kill the run's process group if a member under its root is still alive: a group id
        stays reserved while any member lives, so it cannot name an unrelated process."""
        for name in os.listdir("/proc"):
            if not name.isdigit():
                continue
            try:
                if os.getpgid(int(name)) == group and os.readlink(f"/proc/{name}/cwd").startswith(root):
                    os.killpg(group, signal.SIGKILL)
                    return
            except (OSError, ValueError):
                continue

    def _shift_clock(self, ago):
        """Run the wrapper's `date` this far behind real time (first on PATH in `_run`)."""
        (self.root / "clock").mkdir(exist_ok=True)
        _write_exec(self.root / "clock" / "date",
                    f'#!/usr/bin/env bash\nexec {shutil.which("date")} -d {shlex.quote(ago)} "$@"\n')

    def _log(self, name):
        p = self.root / name
        return p.read_text() if p.exists() else None

    def _assert_lane_record(self, path):
        record = json.loads(path.read_text())
        self.assertEqual(record, {
            "version": 1,
            "configuration": json.loads((path.parent / "cycle_configuration.json").read_text()),
        })
        self.assertEqual(record["configuration"]["cache_lane"], "fresh_v2")
        return record

    def _fresh_fixture(self):
        self._install_candidate_layout(schema=2)
        self._install_candidate_stub()

    # ── scenarios ────────────────────────────────────────────────────────────────────
    def test_legacy_refresh_refuses_before_any_refresh_stage(self):
        for args in ((), ("--skip-discovery",), ("--skip-backfill",),
                     ("--out-dir", "directory with spaces/shared name")):
            with self.subTest(args=args):
                result = self._run(*args)
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                self.assertIn("FATAL: legacy schema-one refresh retired with Data API v1 (#842)", result.stderr)
                self.assertIsNone(self._log("pe_bootstrap.log"))
                self.assertIsNone(self._log("rank.log"))
                self.assertIsNone(self._log("push.log"))

    def test_zero_arg_clean_path_uses_repository_python(self):
        self._fresh_fixture()
        poison_dir = self.root / "poison-bin"
        poison_dir.mkdir()
        poison_log = self.root / "poison_python.log"
        _write_exec(
            poison_dir / "python3",
            "#!/usr/bin/env bash\n"
            f"echo ambient-python-used >> {shlex.quote(str(poison_log))}\n"
            "exit 99\n",
        )
        r = self._run(exit_env={"PATH": f"{poison_dir}:/usr/bin:/bin"})
        self.assertEqual(r.returncode, 0, f"stdout={r.stdout}\nstderr={r.stderr}")
        self.assertTrue(self.python_log.exists(), "repository interpreter was never invoked")
        self.assertFalse(poison_log.exists(), "wrapper used ambient python3 from PATH")
        self.assertIn(str(self.repo_python), r.stdout)
        print("PASS: zero-arg clean-PATH run uses the repository Python, never ambient python3")


    def test_pe_python_override_with_spaces_wins(self):
        self._fresh_fixture()
        custom_log = self.root / "custom_python.log"
        custom_python = self.root / "custom python" / "bin" / "python3"
        self._write_python_shim(custom_python, custom_log)
        r = self._run(exit_env={"PE_PYTHON": str(custom_python)})
        self.assertEqual(r.returncode, 0, f"stdout={r.stdout}\nstderr={r.stderr}")
        self.assertTrue(custom_log.exists(), "PE_PYTHON interpreter was never invoked")
        self.assertFalse(self.python_log.exists(), "repository interpreter won over PE_PYTHON")
        self.assertIn(str(custom_python), r.stdout)
        print("PASS: PE_PYTHON executable path with spaces overrides repository environments")


    def test_venv_fallback_when_analysis_environment_absent(self):
        self._fresh_fixture()
        shutil.rmtree(self.root / ".venv-analysis")
        fallback_log = self.root / "venv_python.log"
        fallback_python = self.root / ".venv" / "bin" / "python3"
        self._write_python_shim(fallback_python, fallback_log)
        r = self._run()
        self.assertEqual(r.returncode, 0, f"stdout={r.stdout}\nstderr={r.stderr}")
        self.assertTrue(fallback_log.exists(), ".venv fallback was never invoked")
        self.assertIn(str(fallback_python), r.stdout)
        print("PASS: .venv/bin/python3 is the automatic fallback when .venv-analysis is absent")


    def test_missing_repository_python_fails_before_mutation(self):
        shutil.rmtree(self.root / ".venv-analysis")
        r = self._run()
        self.assertEqual(r.returncode, 2, f"missing repo Python should exit 2\nstderr={r.stderr}")
        self.assertIn("no repository Python found", r.stderr)
        self._assert_preflight_left_no_pipeline_state()
        print("PASS: absent repository Python fails before lock, output directory, or refresh")

    def test_dependency_failure_fails_before_mutation(self):
        _write_exec(
            self.repo_python,
            "#!/usr/bin/env bash\n"
            "echo 'simulated missing numpy' >&2\n"
            "exit 1\n",
        )
        r = self._run()
        self.assertEqual(r.returncode, 2, f"dependency failure should exit 2\nstderr={r.stderr}")
        self.assertIn("dependency preflight failed", r.stderr)
        self.assertIn("pip install -r scripts/requirements.txt", r.stderr)
        self._assert_preflight_left_no_pipeline_state()
        print("PASS: missing dependency fails before lock, output directory, or refresh")

    def test_invalid_pe_python_fails_closed(self):
        missing = self.root / "does not exist" / "python3"
        r = self._run(exit_env={"PE_PYTHON": str(missing)})
        self.assertEqual(r.returncode, 2, f"invalid PE_PYTHON should exit 2\nstderr={r.stderr}")
        self.assertIn("PE_PYTHON is not executable", r.stderr)
        self.assertFalse(self.python_log.exists(), "invalid override silently fell back to repo Python")
        self._assert_preflight_left_no_pipeline_state()
        print("PASS: invalid PE_PYTHON fails closed instead of silently falling back")

    def test_forced_duck_missing_dependency_fails_before_mutation(self):
        _write_exec(
            self.repo_python,
            "#!/usr/bin/env bash\n"
            "if [[ \"$1\" == '-c' && \"${2:-}\" == 'import duckdb' ]]; then exit 1; fi\n"
            f"exec {shlex.quote(sys.executable)} \"$@\"\n",
        )
        r = self._run("--engine", "duck", "--skip-export")
        self.assertEqual(r.returncode, 2, f"forced duck without duckdb should exit 2\nstderr={r.stderr}")
        self.assertIn("--engine duck requires duckdb", r.stderr)
        self._assert_preflight_left_no_pipeline_state()
        print("PASS: forced DuckDB fails before mutation even when Parquet export is skipped")

    def test_auto_engine_missing_duckdb_warns_and_falls_back(self):
        _write_exec(
            self.repo_python,
            "#!/usr/bin/env bash\n"
            "if [[ \"$1\" == '-c' && \"${2:-}\" == 'import duckdb' ]]; then exit 1; fi\n"
            f"exec {shlex.quote(sys.executable)} \"$@\"\n",
        )
        r = self._run("--skip-discovery", "--skip-backfill")
        self.assertEqual(r.returncode, 0, f"auto DuckDB fallback failed\nstdout={r.stdout}\nstderr={r.stderr}")
        self.assertIn("engine=auto will fall back to SQLite", r.stderr)
        self.assertIsNotNone(self._log("rank.log"), "ranking did not run through SQLite fallback")
        print("PASS: auto engine preserves the reviewed SQLite fallback when duckdb is absent")


    def _assert_preflight_left_no_pipeline_state(self):
        self.assertIsNone(self._log("pe_bootstrap.log"), "refresh ran despite failed preflight")
        self.assertFalse(
            (self.root / "data" / "eval-results" / ".rank_and_push.lock").exists(),
            "failed preflight created the pipeline lock",
        )
        self.assertEqual(
            list((self.root / "data" / "eval-results").glob("cron-*")),
            [],
            "failed preflight created a run output directory",
        )

    def test_market_scope_failure_stops_before_export_and_ranking(self):
        self._fresh_fixture()
        for code in ("75", "1"):
            with self.subTest(code=code):
                self.tearDown(); self.setUp(); self._fresh_fixture()
                result = self._run(exit_env={"STUB_EXIT_market_scope": code})
                self.assertEqual(result.returncode, int(code), result.stdout + result.stderr)
                self.assertEqual(self._bootstrap_ops().count("market-scope"), 1)
                for log in ("export.log", "rank.log", "rerank.log", "push.log"):
                    self.assertIsNone(self._log(log), log)


    def test_ranking_recurrences_are_independent_of_discovery(self):
        self._fresh_fixture()
        for ranking in (None, "15m,5m"):
            with self.subTest(ranking=ranking):
                self.tearDown(); self.setUp(); self._fresh_fixture()
                env = {"PE_BOOTSTRAP_MARKET_RECURRENCES": '["5m"]',
                       "PE_RANK_MARKET_RECURRENCES": ranking or ""}
                result = self._run(exit_env=env)
                self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
                scope = shlex.split(self._bootstrap_lines("market-scope")[0])
                self.assertEqual(scope[scope.index("--recurrences") + 1], ranking or "15m")


    def test_refresh_crossing_utc_midnight_keeps_cycle_day_and_parameterized_today(self):
        sys.path.insert(0, str(WRAPPER.parent))
        from ranker_decay import window_bounds
        real_date = shutil.which("date")
        for production in (True, False):
            for win_end, as_of in ((None, None), ("2026-02-28", None), (None, "2026-02-27")):
                with self.subTest(production=production, win_end=win_end, as_of=as_of):
                    self.tearDown(); self.setUp()
                    if production:
                        self._fresh_fixture()
                        boot = self.root / "target/release/pe-bootstrap"
                        boot.write_text(boot.read_text().replace(
                            'sub="$1"',
                            'if [[ "$1" == "winner-discovery" ]]; then touch crossed; fi\nsub="$1"', 1))
                    else:
                        rank = self.root / "strategies/copy-trade/ranking/rank_72hr_buyandhold.py"
                        rank.write_text(rank.read_text().replace(
                            "a = sys.argv[1:]\n",
                            'a = sys.argv[1:]\nopen("crossed", "a").close()\n', 1))
                    # _fresh_fixture installs its own date shim; replace it after setup.
                    clock = self.root / "clock"; clock.mkdir(exist_ok=True)
                    _write_exec(clock / "date", "#!/usr/bin/env bash\nday=2026-03-01\n"
                                "[[ -f crossed ]] && day=2026-03-02\n"
                                f'exec {real_date} -d "$day 23:59:00 UTC" "$@"\n')
                    args = () if production else (
                        "--out-dir", str(self.root / "parameterized"),
                        "--skip-discovery", "--skip-backfill",
                    )
                    with (self.root / ".env").open("a") as handle:
                        if win_end:
                            handle.write(f"WIN_END={win_end}\n")
                        if as_of:
                            handle.write(f"AS_OF={as_of}\n")
                    for attempt in range(2):
                        before = len((self._log("pe_bootstrap.log") or "").splitlines())
                        result = self._run(*args, exit_env={"STUB_EXIT_rank": "75" if attempt == 0 else "0"})
                        self.assertEqual(result.returncode, 75 if attempt == 0 else 0,
                                         result.stdout + result.stderr)
                        self.assertTrue((self.root / "crossed").is_file(), "clock never crossed midnight")
                        expected = win_end or ("2026-03-01" if production or attempt == 0 else "2026-03-02")
                        rank = shlex.split(self._log("rank.log").splitlines()[-1])
                        self.assertEqual(rank[rank.index("--win-end") + 1], expected)
                        self.assertEqual(rank[rank.index("--as-of") + 1], as_of or expected)
                        calls = [shlex.split(line) for line in self._log("pe_bootstrap.log").splitlines()[before:]]
                        if production:
                            for operation in ("winner-discovery", "market-scope"):
                                self.assertTrue(any(call[0] == operation for call in calls), operation)
                        else:
                            # Both skips bypass refresh; ranking still acquires its market scope.
                            self.assertEqual([call[0] for call in calls], ["market-scope"])
                        for call in calls:
                            if call[0] in ("winner-discovery", "market-scope"):
                                self.assertEqual(call[call.index("--end-date-min") + 1],
                                                 str(window_bounds(None, expected)[0] - 86_400))
                    rerank = shlex.split(self._log("rerank.log"))
                    self.assertEqual(rerank[rerank.index("--as-of") + 1], as_of or expected)


    def test_fresh_lane_default_universe_window_scope_and_cycle_bindings(self):
        self._fresh_fixture()
        result = self._run()
        self.assertEqual(result.returncode, 0, result.stdout + result.stderr)

        discovery = self._bootstrap_lines("winner-discovery")
        self.assertTrue(discovery, "fresh lane never invoked winner discovery")
        for call in discovery:
            self.assertIn("--defer-activation", shlex.split(call))
        activation = self._bootstrap_lines("activate-next")
        self.assertEqual(len(activation), 1)
        self.assertIn("--batch-id", shlex.split(activation[0]))
        self.assertIn("--audit-csv", shlex.split(activation[0]))

        rank = self._log("rank.log")
        self.assertIn("--universe-from-trades", rank)
        self.assertNotIn("--universe ", rank)
        rank_args = shlex.split(rank)
        rerank_args = shlex.split(self._log("rerank.log"))
        win_end = rank_args[rank_args.index("--win-end") + 1]
        self.assertEqual(rank_args[rank_args.index("--as-of") + 1], win_end)
        self.assertNotIn("--win-start", rank_args)

        crons = list((self.root / "data" / "eval-results").glob("cron-*"))
        self.assertEqual(len(crons), 1, f"expected one auto out-dir, got {crons}")
        run_dir = str(crons[0].relative_to(self.root))
        self.assertIn(f"RANK_AND_PUSH_RUN_DIR={run_dir}", result.stdout)
        scope_file = str(Path(run_dir) / "market_scope.json")
        sys.path.insert(0, str(WRAPPER.parent))
        from ranker_decay import window_bounds
        # Schema two binds the scope to the series certified in candidate coverage.
        self.assertEqual(
            [shlex.split(line) for line in self._bootstrap_lines("market-scope")],
            [["market-scope", "--out", scope_file,
              "--end-date-min", str(window_bounds(None, win_end)[0] - 86_400),
              "--recurrences", "15m", "--series", "7:seven"]],
        )
        for args in (rank_args, rerank_args):
            self.assertEqual(args[args.index("--market-scope") + 1], scope_file)

        cycle_observations = (self._log("pe_bootstrap_cycle.log") or "").splitlines()
        self.assertTrue(cycle_observations)
        self.assertNotIn("missing", cycle_observations)
        self.assertEqual(len(cycle_observations), len(self._log("pe_bootstrap.log").splitlines()))
        self.assertTrue(
            all(observation == run_dir for observation in cycle_observations),
            f"cache mutation ran without the exact logical-cycle pointer: {cycle_observations}",
        )
        self.assertFalse(
            (self.root / "data" / "eval-results" / "rank_and_push.cycle").exists(),
            "successful cycle did not clear its logical-cycle pointer",
        )


    def _df_stub(self, avail):
        """A `df` first on PATH that reports AVAIL free bytes for any path (the gate's only free-space source)."""
        stub = self.root / "stub-bin"
        stub.mkdir(exist_ok=True)
        _write_exec(stub / "df", f'#!/usr/bin/env bash\nprintf "Avail\\n%s\\n" "{avail}"\n')
        return {"PATH": f"{stub}:{os.environ['PATH']}"}

    def test_capacity_gate_refuses_a_copy_without_room_and_never_gates_a_staged_resume(self):
        self._fresh_fixture()
        cycle = self.root / "data/eval-results/rank_and_push.cycle"
        installed = os.stat(os.path.realpath(self.root / "data" / "wallet_cache.db")).st_size
        need = installed + 1_000_000_000  # PE_RANK_MIN_FREE_GB=1
        # One byte short, though far more than the margin alone: the installed cache's size counts.
        short = self._run(exit_env={"PE_RANK_MIN_FREE_GB": "1", **self._df_stub(need - 1)})
        self.assertEqual(short.returncode, 2, short.stdout + short.stderr)
        self.assertIn(f"FATAL: capacity: free_bytes={need - 1} need_bytes={need} ", short.stderr)
        self.assertFalse(cycle.exists())
        self.assertIsNone(self._log("rank.log"))
        self.assertIsNone(self._log("pe_bootstrap.log"))  # nothing staged: no bootstrap stage ran
        for bad in ("ten", "020", "1000000"):  # not a number, octal to Bash, past the overflow-safe six digits
            r = self._run(exit_env={"PE_RANK_MIN_FREE_GB": bad})
            self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
            self.assertIn("PE_RANK_MIN_FREE_GB must be a whole number of GB", r.stderr)
        self.assertFalse(cycle.exists())
        retained = self._run(exit_env={"STUB_EXIT_cache_stage_v2": "75"})
        self.assertEqual(retained.returncode, 75, retained.stdout + retained.stderr)
        self.assertTrue(cycle.exists())
        (run_dir,) = self.root.glob("data/eval-results/cron-*")
        # Retained before its candidate copy existed: the resume makes the copy, so it is gated.
        stages_before = self._log("pe_bootstrap.log")
        unstaged = self._run(exit_env={"PE_RANK_MIN_FREE_GB": "1", **self._df_stub(need - 1)})
        self.assertEqual(unstaged.returncode, 2, unstaged.stdout + unstaged.stderr)
        self.assertIn("FATAL: capacity", unstaged.stderr)
        self.assertTrue(cycle.exists())
        self.assertEqual(self._log("pe_bootstrap.log"), stages_before)  # refused before any stage
        side = Path(os.path.realpath(self.root / "data" / "wallet_cache.db")).parent / f"wallet_cache.{run_dir.name}.side.db"
        shutil.copyfile(os.path.realpath(self.root / "data/wallet_cache.db"), side)
        shutil.copyfile(os.path.realpath(self.root / "data/wallet_cache.db"), str(side).replace(".side.db", ".prior.db"))
        staged = self._run(exit_env={"PE_RANK_MIN_FREE_GB": "1", **self._df_stub(0)})
        self.assertEqual(staged.returncode, 0, staged.stdout + staged.stderr)
        self.assertNotIn("FATAL: capacity", staged.stderr)
        exact = self._run(exit_env={"PE_RANK_MIN_FREE_GB": "1", **self._df_stub(need)})
        self.assertEqual(exact.returncode, 0, exact.stdout + exact.stderr)
        print("PASS: capacity gate refuses a copy one byte short; staged resumes and exact room proceed")


    def test_capacity_gate_counts_a_retained_cycles_interrupted_copy_as_free(self):
        self._fresh_fixture()
        installed = os.stat(os.path.realpath(self.root / "data" / "wallet_cache.db")).st_size
        need = installed + 1_000_000_000  # PE_RANK_MIN_FREE_GB=1
        retained = self._run(exit_env={"STUB_EXIT_cache_stage_v2": "75"})
        self.assertEqual(retained.returncode, 75, retained.stdout + retained.stderr)
        (run_dir,) = self.root.glob("data/eval-results/cron-*")
        side = Path(os.path.realpath(self.root / "data" / "wallet_cache.db")).parent / f"wallet_cache.{run_dir.name}.side.db"
        Path(f"{side}.pending").write_bytes(b"xx")  # an interrupted copy, which staging removes before copying again
        short = self._run(exit_env={"PE_RANK_MIN_FREE_GB": "1", **self._df_stub(need - 3)})
        self.assertEqual(short.returncode, 2, short.stdout + short.stderr)
        self.assertIn(f"FATAL: capacity: free_bytes={need - 3} need_bytes={need} ", short.stderr)
        self.assertIn("interrupted copy 2 reclaimable", short.stderr)
        fits = self._run(exit_env={"PE_RANK_MIN_FREE_GB": "1", **self._df_stub(need - 2)})
        self.assertEqual(fits.returncode, 0, fits.stdout + fits.stderr)
        print("PASS: capacity gate counts a retained cycle's interrupted copy as free space")


    def test_capacity_sampler_is_off_unless_configured(self):
        self._fresh_fixture()
        r = self._run()
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual(list(self.root.glob("data/eval-results/cron-*/capacity_*")), [])
        self.assertNotIn("capacity_sampler.py", self.python_log.read_text())
        for bad in ("0", "010", "1000000"):
            r = self._run(exit_env={"PE_RANK_CAPACITY_SAMPLE_SECS": bad})
            self.assertEqual(r.returncode, 2, r.stdout + r.stderr)
            self.assertIn("PE_RANK_CAPACITY_SAMPLE_SECS must be a whole number", r.stderr)
        print("PASS: no capacity samples unless PE_RANK_CAPACITY_SAMPLE_SECS is set")


    def test_capacity_sampler_keeps_a_transient_peak_and_ends_with_the_run(self):
        self._fresh_fixture()
        transient = Path(os.path.realpath(self.root / "data/wallet_cache.db")).parent / "wallet_cache.transient.db"
        sampler = self.root / "strategies/copy-trade/ranking" / "capacity_sampler.py"
        # The failing stage waits for the sampler's first line, so the run never ends before a sample exists.
        retained = self._run(exit_env={"PE_RANK_CAPACITY_SAMPLE_SECS": "1", "STUB_EXIT_cache_populate_payout_v2": "75",
                                       "STUB_WAIT_SAMPLE": "cache-populate-payout-v2"})
        self.assertEqual(retained.returncode, 75, retained.stdout + retained.stderr)
        (run_dir,) = self.root.glob("data/eval-results/cron-*")
        samples = run_dir / "capacity_samples.jsonl"
        first = len(samples.read_text().splitlines())
        self.assertGreaterEqual(first, 1)
        with open(samples, "a", encoding="utf-8") as handle:
            handle.write('{"t": 1')  # a line a crash left unfinished
        resumed = self._run(exit_env={"PE_RANK_CAPACITY_SAMPLE_SECS": "1", "STUB_TRANSIENT": str(transient)})
        self.assertEqual(resumed.returncode, 0, resumed.stdout + resumed.stderr)
        self.assertFalse(transient.exists())
        lines = [json.loads(line) for line in samples.read_text().splitlines()]  # every line complete again
        self.assertGreater(len(lines), first)
        for line in lines:
            self.assertEqual(sorted(set(line) - {"mark"}), ["dirs", "files", "free_bytes", "interval", "t"])
            self.assertGreater(line["free_bytes"], 0)
        folded = subprocess.run(["python3", str(sampler), "summarize", str(samples)],
                                capture_output=True, text=True, check=True)
        summary = json.loads(folded.stdout)
        self.assertEqual(summary["peak_bytes"]["wallet_cache.transient.db"], 1_000_000)
        self.assertEqual(summary["min_free_bytes"], min(line["free_bytes"] for line in lines))
        self.assertEqual((summary["first_free_bytes"], summary["first_files"]), (lines[0]["free_bytes"], lines[0]["files"]))
        self.assertEqual((summary["attempts"], summary["unterminated_attempts"]), (2, 0))
        self.assertEqual([line.get("mark") for line in lines if "mark" in line], ["start", "end", "start", "end"])
        self.assertEqual(summary["samples"], len(lines))
        self.assertEqual((summary["first_t"], summary["last_t"]), (lines[0]["t"], lines[-1]["t"]))
        self.assertGreaterEqual(summary["largest_gap_s"], 0)
        for proc in Path("/proc").iterdir():
            try:
                cmdline = (proc / "cmdline").read_bytes().replace(b"\0", b" ").decode()
            except (OSError, ValueError):
                continue
            roots = {str(self.root), os.path.realpath(self.root)}
            self.assertFalse("capacity_sampler.py" in cmdline and any(root in cmdline for root in roots),
                             f"the sampler outlived its run: {cmdline}")
        print("PASS: capacity samples keep a transient peak, survive a torn line, append on resume, end with the run")


    def test_capacity_sampler_ends_at_once_when_its_parent_is_gone(self):
        out = self.root / "orphan.jsonl"
        ended = subprocess.run(
            ["python3", str(self.root / "strategies/copy-trade/ranking" / "capacity_sampler.py"), "sample", "--parent", str(2**22 + 1),
             "--cache-dir", str(self.root / "data"), "--out", str(out), "--interval", "1"],
            capture_output=True, text=True, timeout=10)
        self.assertEqual(ended.returncode, 0, ended.stderr)
        self.assertFalse(out.exists() and out.read_text(), "an orphaned sampler recorded samples")
        print("PASS: a sampler whose named parent is not its parent ends before sampling")

    def test_capacity_sampler_first_sample_precedes_every_stage(self):
        # The background sampler starts only once the first stage has recorded what it saw, so the margin's F0 and S0
        # exist at that stage only if the wrapper sampled before running it.
        self._fresh_fixture()
        scripts = self.root / "strategies/copy-trade/ranking"
        shutil.move(scripts / "capacity_sampler.py", scripts / "capacity_sampler_real.py")
        _write_exec(
            scripts / "capacity_sampler.py",
            "#!/usr/bin/env python3\n"
            "import os, sys, time\n"
            'deadline = time.time() + 30\n'
            'while "--once" not in sys.argv and not os.path.exists("sampled.log") and time.time() < deadline:\n'
            "    time.sleep(0.05)\n"
            'if "--once" not in sys.argv and not os.path.exists("sampled.log"):\n'
            "    raise SystemExit(0)  # never sample before the first stage recorded what it saw\n"
            'real = os.path.join(os.path.dirname(os.path.abspath(__file__)), "capacity_sampler_real.py")\n'
            "os.execv(sys.executable, [sys.executable, real, *sys.argv[1:]])\n",
        )
        r = self._run(exit_env={"PE_RANK_CAPACITY_SAMPLE_SECS": "1", "STUB_RECORD_SAMPLED": "1"})
        self.assertEqual(r.returncode, 0, r.stdout + r.stderr)
        self.assertEqual((self.root / "sampled.log").read_text().strip(), "yes")
        (run_dir,) = self.root.glob("data/eval-results/cron-*")
        self.assertGreaterEqual(len((run_dir / "capacity_samples.jsonl").read_text().splitlines()), 1)
        print("PASS: the first capacity sample is written before any stage runs, even with a late sampler")


    def test_print_rerank_manifest_reaches_push_without_fetch_stages(self):
        self._fresh_fixture()
        r = self._run()
        self.assertEqual(r.returncode, 0, r.stderr + r.stdout)
        rerank = (self._log("rerank.log") or "").splitlines()
        self.assertEqual(len(rerank), 1)
        self.assertNotIn("--emit-targets", rerank[0])
        self.assertIn("--git-sha", rerank[0])
        self.assertIn("--manifest-file", self._log("push.log") or "")


    def test_forced_export_failure_stops_before_rank_and_publish(self):
        self._fresh_fixture()
        r = self._run(exit_env={"STUB_EXIT_export": "1"})
        self.assertEqual(r.returncode, 1, r.stderr)
        self.assertIsNone(self._log("rank.log"))
        self.assertIsNone(self._log("push.log"))


    def test_pass1_failure_stops_before_rerank_and_publish(self):
        self._fresh_fixture()
        r = self._run(exit_env={"STUB_EXIT_rank": "1"})
        self.assertEqual(r.returncode, 1, r.stderr)
        self.assertIsNone(self._log("rerank.log"))
        self.assertIsNone(self._log("push.log"))
        self.assertTrue(
            (self.root / "data/eval-results/rank_and_push.cycle").is_file()
        )


    def test_fresh_run_without_manifest_fails_closed_before_push(self):
        # A fresh rerank always writes the manifest before success, so exit 0
        # with no manifest is corruption -- never a silent config_hash = null publish.
        self._fresh_fixture()
        r = self._run(exit_env={"STUB_NO_MANIFEST": "1"})
        self.assertEqual(r.returncode, 1, f"stderr={r.stderr}")
        self.assertIn("refusing provenance-less publish", r.stderr)
        self.assertIsNone(self._log("push.log"))
        self.assertFalse(list(self.root.glob("data/eval-results/cron-*/ranking_publish_request.json")))
        print("PASS: fresh run with missing manifest fails closed before publication")


    def test_concurrent_run_blocked_by_live_lock(self):
        self._fresh_fixture()
        lock = self.root / "data" / "eval-results" / ".rank_and_push.lock"
        holder = subprocess.Popen(
            [
                "bash",
                "-c",
                'exec 9<>"$1"; flock -n 9; printf "%s\\n" "$$" > "$1"; '
                "echo ready; read -r _",
                "holder",
                str(lock),
            ],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        try:
            self.assertEqual(holder.stdout.readline().strip(), "ready")
            inode = lock.stat().st_ino
            live_pid = lock.read_text()
            r = self._run()
            self.assertEqual(
                r.returncode,
                3,
                f"a live kernel lock must block with exit 3\nstderr={r.stderr}",
            )
            self.assertIsNone(self._log("pe_bootstrap.log"), "ran Step 0 despite a held lock")
            self.assertEqual(lock.read_text(), live_pid, "clobbered the holder's PID")
            self.assertEqual(lock.stat().st_ino, inode, "replaced the persistent lock inode")
        finally:
            holder.kill()
            holder.wait(timeout=5)
            holder.stdin.close()
            holder.stdout.close()

        released = self._run()
        self.assertEqual(released.returncode, 0, released.stderr)
        self.assertTrue(lock.is_file(), "completed run removed the persistent lock inode")
        self.assertEqual(lock.stat().st_ino, inode, "post-kill acquisition replaced the inode")
        print("PASS: real holder blocks; kill releases kernel lock without stale-file reclamation")


    def test_pure_repush_skips_step0_and_ranking(self):
        out = self.root / "data" / "eval-results" / "prior"
        out.mkdir()
        (out / "latency_shift_ranked.csv").write_text("wallet\n0xabc\n")
        r = self._run("--skip-discovery", "--skip-backfill", "--skip-rank", "--out-dir", str(out))
        self.assertEqual(r.returncode, 0, f"stderr={r.stderr}")
        self.assertIsNone(self._log("pe_bootstrap.log"), "Step 0 ran during a pure re-push")
        self.assertIsNone(self._log("rank.log"), "ranking ran during a pure re-push")
        push = self._log("push.log") or ""
        self.assertTrue(push, "re-push did not push")
        self.assertNotIn("--manifest-file", push,
                         "legacy pre-cutover re-push must publish config_hash = null")
        print("PASS: --skip-discovery --skip-backfill --skip-rank → re-push only")

    def test_unique_notes_repush_publishes_exactly_once_without_purge(self):
        out = self.root / "data" / "eval-results" / "prior"
        out.mkdir()
        (out / "latency_shift_ranked.csv").write_text("wallet\n0xabc\n")
        result = self._run(
            "--skip-discovery",
            "--skip-backfill",
            "--skip-rank",
            "--out-dir",
            str(out),
            "--notes",
            "forge-544-unique-proof",
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        pushes = (self._log("push.log") or "").splitlines()
        self.assertEqual(len(pushes), 1)
        self.assertIn("--notes forge-544-unique-proof", pushes[0])
        self.assertIsNone(self._log("pe_bootstrap.log"))
        self.assertNotIn("purge", result.stdout + result.stderr)
        print("PASS: unique-notes re-push publishes exactly once with no purge path")

    def test_transient_push_retains_request_and_resume_runs_only_tail(self):
        self._fresh_fixture()
        first = self._run(exit_env={"STUB_PUSH_EXIT": "75"})
        self.assertEqual(first.returncode, 75, first.stderr)
        pending = self.root / "data" / "eval-results" / "rank_and_push.pending"
        self.assertTrue(pending.is_file(), "transient push did not retain pending pointer")
        request = self.root / pending.read_text().strip()
        self.assertTrue(request.is_file(), "pending pointer target was not persisted first")

        boot_before = (self._log("pe_bootstrap.log") or "").splitlines()
        self.assertEqual(sum(line.startswith("activate-next") for line in boot_before), 1)
        self.assertFalse(
            any(line.startswith("purge ") or line == "purge" for line in boot_before),
            "post-publish purge ran after a failed push",
        )

        resumed = self._run("--resume-pending")
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        boot_after = (self._log("pe_bootstrap.log") or "").splitlines()
        self.assertEqual(
            sum(line.startswith("activate-next") for line in boot_after),
            1,
            "resume activated a second wallet cohort",
        )
        self.assertEqual(
            sum(line.startswith("cache-populate-activity-v2") for line in boot_after),
            1,
            "resume reran the expensive refresh",
        )
        self.assertEqual(
            [line for line in boot_after if not line.startswith("cache-activate")],
            boot_before,
            "publication resume invoked a cache-mutating maintenance stage",
        )
        self.assertEqual(len((self._log("rank.log") or "").splitlines()), 1)
        self.assertIn("--resume-request", (self._log("push.log") or "").splitlines()[-1])
        self.assertFalse(pending.exists(), "completed tail did not clear its pending pointer")
        self.assertFalse(
            (self.root / "data" / "eval-results" / "rank_and_push.cycle").exists(),
            "completed publication tail did not clear the logical-cycle pointer",
        )
        print("PASS: transient push resume replays only the exact publication request")


    def test_new_publication_records_ranking_floor_and_resume_keeps_old_floor(self):
        self._fresh_fixture()
        with (self.root / ".env").open("a") as env_file:
            env_file.write("MIN_TTR_SECS=99\n")
        first = self._run(exit_env={"STUB_PUSH_EXIT": "75", "MIN_TTR_SECS": "88"})
        self.assertEqual(first.returncode, 75, first.stderr)
        pending = self.root / "data/eval-results/rank_and_push.pending"
        request = self.root / pending.read_text().strip()
        fresh_args = shlex.split((self._log("push.log") or "").splitlines()[0])
        for removed in ("--band-lo", "--band-hi", "--ttr-floor-secs", "--ttr-max-secs", "--latency-shift-secs"):
            self.assertNotIn(removed, fresh_args)
        calls = [shlex.split(line) for line in self._log("rerank.log").splitlines()]
        self.assertEqual([call[call.index("--min-ttr-secs") + 1] for call in calls], ["60"])
        self.assertEqual(json.loads(request.read_text())["batch"]["ttr_floor_secs"], 60)
        # Emulate a request prepared by the prior checkout; its recorded floor is immutable.
        payload = json.loads(request.read_text())
        payload["batch"]["ttr_floor_secs"] = 30
        identity = {"batch": payload["batch"], "entries": payload["entries"]}
        if payload.get("cache_activation") is not None:
            identity["cache_activation"] = payload["cache_activation"]
        import hashlib
        payload["publish_key"] = hashlib.sha256(json.dumps(
            identity, allow_nan=False, ensure_ascii=False, separators=(",", ":"), sort_keys=True,
        ).encode()).hexdigest()
        request.write_text(json.dumps(payload) + "\n")
        before = request.read_bytes()
        resumed = self._run("--resume-pending")
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertEqual(request.read_bytes(), before)
        resume_args = shlex.split((self._log("push.log") or "").splitlines()[-1])
        self.assertEqual(resume_args, ["--resume-request", str(request)])
        self.assertEqual(json.loads(before)["batch"]["ttr_floor_secs"], 30)


    def test_zero_arg_transient_cycle_reuses_run_directory_and_activation_batch(self):
        self._fresh_fixture()
        first = self._run(exit_env={"STUB_EXIT_cache_populate_payout_v2": "75"})
        self.assertEqual(first.returncode, 75, first.stderr)
        cycle = self.root / "data" / "eval-results" / "rank_and_push.cycle"
        self.assertTrue(cycle.is_file(), "temporary events failure lost logical-cycle identity")
        first_out = cycle.read_text().strip()

        first_boot = (self._log("pe_bootstrap.log") or "").splitlines()
        first_activation = next(line for line in first_boot if line.startswith("activate-next"))
        first_args = first_activation.split()
        first_batch = first_args[first_args.index("--batch-id") + 1]

        resumed = self._run()
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertIn(f"RANK_AND_PUSH_CYCLE_RESUME={first_out}", resumed.stdout)
        self.assertIn(f"RANK_AND_PUSH_RUN_DIR={first_out}", resumed.stdout)

        activations = [
            line
            for line in (self._log("pe_bootstrap.log") or "").splitlines()
            if line.startswith("activate-next")
        ]
        self.assertEqual(len(activations), 2)
        second_args = activations[1].split()
        second_batch = second_args[second_args.index("--batch-id") + 1]
        self.assertEqual(first_batch, second_batch, "cycle retry selected another activation batch")
        self.assertEqual(
            len(list((self.root / "data" / "eval-results").glob("cron-*"))),
            1,
            "cycle retry created another production run directory",
        )
        self.assertFalse(cycle.exists(), "completed retried cycle did not clear its pointer")


    def _install_cycle_probe(self):
        probe = self.root / "strategies/copy-trade/ranking" / "_cycle_probe.py"
        probe.write_text(
            "import json, os, sys\n"
            "from pathlib import Path\n"
            'if "--validate-request" in sys.argv: raise SystemExit(0)\n'
            f"variables = {[*CYCLE_SETTINGS.values(), 'PE_MARKET_RECURRENCES']!r}\n"
            'settings = {key: os.environ[key] for key in variables if key in os.environ}\n'
            'with open("cycle_probe.log", "a") as handle:\n'
            '    handle.write(json.dumps({"stage": sys.argv[1], "settings": settings}) + "\\n")\n'
            'if "STUB_REQUIRE_RESEARCH_LINK" in os.environ:\n'
            '    cycle = Path(Path("data/eval-results/rank_and_push.cycle").read_text().strip())\n'
            '    link = Path(os.environ["STUB_REQUIRE_RESEARCH_LINK"]) / cycle.name\n'
            '    assert link.is_symlink(), f"missing research link before {sys.argv[1]}"\n'
            '    assert os.readlink(link) == str(cycle.resolve())\n'
        )
        bootstrap = self.root / "target" / "release" / "pe-bootstrap"
        body = bootstrap.read_text()
        bootstrap.write_text(body.replace(
            'echo "$*" >> pe_bootstrap.log\n',
            f'{shlex.quote(sys.executable)} strategies/copy-trade/ranking/_cycle_probe.py "$@" || exit $?\n'
            'echo "$*" >> pe_bootstrap.log\n',
        ))
        publisher = self.root / "strategies/copy-trade/ranking" / "push_ranking_to_supabase.py"
        body = publisher.read_text()
        publisher.write_text(body.replace(
            '    a = sys.argv[1:]\n',
            '    a = sys.argv[1:]\n'
            '    import subprocess\n'
            '    subprocess.run([sys.executable, "strategies/copy-trade/ranking/_cycle_probe.py", "publish", *a], check=True)\n',
        ))

    def test_research_link_precedes_staging_and_publication_on_every_entry(self):
        for entry in ("new", "cycle", "pending", "recovered", "recovered-explicit"):
            with self.subTest(entry=entry):
                self.tearDown(); self.setUp()
                self._install_candidate_layout(schema=2)
                self._install_candidate_stub()
                self._install_cycle_probe()
                research = self.root / "research links"
                with (self.root / ".env").open("a") as handle:
                    handle.write(f"PE_RANK_RESEARCH_LINK_DIR={shlex.quote(str(research))}\n")
                probe_env = {"STUB_REQUIRE_RESEARCH_LINK": str(research)}
                failure = {} if entry == "new" else (
                    {"STUB_EXIT_cache_populate_activity_v2": "75"} if entry == "cycle"
                    else {"STUB_PUSH_EXIT": "75"}
                )
                first = self._run(exit_env={**probe_env, **failure})
                self.assertEqual(first.returncode, 0 if entry == "new" else 75,
                                 first.stderr + first.stdout)
                cycle_dir = next((self.root / "data/eval-results").glob("cron-*"))
                link = research / cycle_dir.name
                self.assertEqual(os.readlink(link), str(cycle_dir.resolve()))
                if entry != "new":
                    link.unlink()
                    if entry.startswith("recovered"):
                        (self.root / "data/eval-results/rank_and_push.pending").unlink()
                    args = ("--resume-pending",) if entry in ("pending", "recovered-explicit") else ()
                    resumed = self._run(*args, exit_env=probe_env)
                    self.assertEqual(resumed.returncode, 0, resumed.stderr + resumed.stdout)
                    self.assertEqual(os.readlink(link), str(cycle_dir.resolve()))
                self.assertEqual(list(research.glob("*.tmp.*")), [])
                probes = [json.loads(line) for line in self._log("cycle_probe.log").splitlines()]
                self.assertIn("cache-stage-v2", [probe["stage"] for probe in probes])
                self.assertIn("publish", [probe["stage"] for probe in probes])

    def test_research_link_collisions_stop_before_pipeline_stages(self):
        research = self.root / "research"
        research.mkdir()
        out = self.root / "data/eval-results/research-cycle"
        link = research / out.name
        for collision in ("file", "directory", "wrong-link", "dangling-link"):
            with self.subTest(collision=collision):
                if collision == "file":
                    link.write_text("keep me\n")
                elif collision == "directory":
                    link.mkdir()
                else:
                    link.symlink_to(self.root if collision == "wrong-link" else self.root / "missing")
                inode = link.lstat().st_ino
                result = self._run("--out-dir", str(out), exit_env={
                    "PE_RANK_RESEARCH_LINK_DIR": str(research),
                })
                self.assertEqual(result.returncode, 2, result.stderr + result.stdout)
                self.assertIn("FATAL: research link collision", result.stderr)
                self.assertEqual(link.lstat().st_ino, inode, "collision was replaced")
                if collision == "file":
                    self.assertEqual(link.read_text(), "keep me\n")
                elif collision.endswith("link"):
                    self.assertEqual(os.readlink(link), str(
                        self.root if collision == "wrong-link" else self.root / "missing"
                    ))
                for log in ("pipeline_versions.log", "pe_bootstrap.log", "export.log",
                            "rank.log", "rerank.log", "push.log"):
                    self.assertIsNone(self._log(log), f"{log} ran despite the collision")
                if collision == "directory":
                    link.rmdir()
                else:
                    link.unlink()

    def test_existing_correct_research_link_is_accepted(self):
        out = self.root / "data/eval-results/research-cycle"
        out.mkdir()
        research = self.root / "research"
        research.mkdir()
        link = research / out.name
        link.symlink_to(out)
        inode = link.lstat().st_ino
        result = self._run("--skip-discovery", "--skip-backfill", "--out-dir", str(out), exit_env={
            "PE_RANK_RESEARCH_LINK_DIR": str(research),
        })
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        self.assertEqual(link.lstat().st_ino, inode)
        self.assertIsNotNone(self._log("push.log"))


    def test_research_link_collision_stops_resumed_candidate_before_staging(self):
        self._install_candidate_layout(schema=2)
        self._install_candidate_stub()
        research = self.root / "research"
        with (self.root / ".env").open("a") as handle:
            handle.write(f"PE_RANK_RESEARCH_LINK_DIR={shlex.quote(str(research))}\n")
        first = self._run(exit_env={"STUB_EXIT_cache_populate_activity_v2": "75"})
        self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
        cycle = self.root / (self.root / "data/eval-results/rank_and_push.cycle").read_text().strip()
        link = research / cycle.name
        link.unlink()
        link.write_text("keep me\n")
        before = self._log("pe_bootstrap.log")
        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stderr + resumed.stdout)
        self.assertIn("FATAL: research link collision", resumed.stderr)
        self.assertEqual(self._log("pe_bootstrap.log"), before)
        self.assertIsNone(self._log("push.log"))
        self.assertEqual(link.read_text(), "keep me\n")

    def test_cycle_settings_override_changed_env_and_unset_absent_keys_on_every_resume(self):
        self._fresh_fixture()
        for entry in ("cycle", "pending", "recovered", "recovered-explicit"):
            for recorded in (True, False):
                with self.subTest(entry=entry, recorded=recorded):
                    self.tearDown(); self.setUp(); self._fresh_fixture()
                    self._install_cycle_probe()
                    settings = dict(zip(CYCLE_SETTINGS.values(), (
                        "15m,5m", "",
                        str(self.root / "research 'links $(literal)"),
                    ), strict=True)) if recorded else {}
                    with (self.root / ".env").open("a") as handle:
                        for variable, value in settings.items():
                            handle.write(f"{variable}={shlex.quote(value)}\n")
                    first = self._run(exit_env={
                        "STUB_EXIT_cache_populate_payout_v2" if entry == "cycle" else "STUB_PUSH_EXIT": "75",
                    })
                    self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
                    cycle = self.root / "data/eval-results/rank_and_push.cycle"
                    out = self.root / cycle.read_text().strip()
                    configuration = out / "cycle_configuration.json"
                    before = configuration.read_bytes()
                    value = json.loads(before)
                    self.assertEqual({variable: value[key] for key, variable in CYCLE_SETTINGS.items()
                                      if key in value}, settings)
                    changed = {variable: str(self.root / "changed research") if key == "research_link_dir"
                               else "changed" for key, variable in CYCLE_SETTINGS.items()}
                    with (self.root / ".env").open("a") as handle:
                        for variable, value in changed.items():
                            handle.write(f"{variable}={shlex.quote(value)}\n")
                    if entry.startswith("recovered"):
                        (self.root / "data/eval-results/rank_and_push.pending").unlink()
                    (self.root / "cycle_probe.log").unlink()
                    args = ("--resume-pending",) if entry in ("pending", "recovered-explicit") else ()
                    resumed = self._run(*args, exit_env=changed)
                    self.assertEqual(resumed.returncode, 0, resumed.stderr + resumed.stdout)
                    probes = [json.loads(line) for line in self._log("cycle_probe.log").splitlines()]
                    self.assertTrue(probes)
                    self.assertTrue(all(probe["settings"] == settings for probe in probes), probes)
                    self.assertEqual(configuration.read_bytes(), before)
                    self.assertFalse((self.root / "changed research").exists())


    def test_cycle_settings_record_the_discovery_alias_and_clear_it_when_absent(self):
        # The bootstrap configuration also reads PE_MARKET_RECURRENCES (config.rs `load`): a cycle records the value
        # discovery used, and a resume restores it through the canonical variable or clears both spellings.
        self._fresh_fixture()
        for recorded in ('["15m","5m"]', None):
            with self.subTest(recorded=recorded):
                self.tearDown(); self.setUp(); self._fresh_fixture()
                self._install_cycle_probe()
                if recorded:
                    with (self.root / ".env").open("a") as handle:
                        handle.write(f"PE_MARKET_RECURRENCES={shlex.quote(recorded)}\n")
                first = self._run(exit_env={"STUB_EXIT_cache_populate_payout_v2": "75"})
                self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
                out = self.root / (self.root / "data/eval-results/rank_and_push.cycle").read_text().strip()
                self.assertEqual(json.loads((out / "cycle_configuration.json").read_text()).get("market_recurrences"),
                                 recorded)
                with (self.root / ".env").open("a") as handle:
                    handle.write("PE_MARKET_RECURRENCES='[\"5m\"]'\n")
                (self.root / "cycle_probe.log").unlink()
                resumed = self._run(exit_env={"PE_MARKET_RECURRENCES": '["5m"]'})
                self.assertEqual(resumed.returncode, 0, resumed.stderr + resumed.stdout)
                probes = [json.loads(line)["settings"] for line in self._log("cycle_probe.log").splitlines()]
                want = {"PE_BOOTSTRAP_MARKET_RECURRENCES": recorded} if recorded else {}
                self.assertTrue(probes and all(probe == want for probe in probes), probes)


    def test_unset_cycle_settings_preserve_configuration_bytes(self):
        self._fresh_fixture()
        result = self._run()
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        configuration = next((self.root / "data/eval-results").glob("cron-*/cycle_configuration.json"))
        self.assertEqual(configuration.read_bytes(), (
            b'{"cache_lane": "fresh_v2", "fill_window_secs": "120", "floor_tstat": "3.0", "half_life_days": "30", '
            b'"latency_shift_secs": "2", "min_active_months": "0", "min_avg_per_month": "0", '
            b'"min_trl": "20", "price_max": "0.65", "price_min": "0.15", "top_n": "200", '
            b'"ttr_hours": "24"}\n'
        ))


    def test_research_service_matches_default_unit(self):
        # Only the checkout differs: each loop's own stop flag keeps the stopped one stopped.
        units = WRAPPER.parent.parent / "deploy/systemd"
        expected = (units / "pe-rank-loop.service").read_text().replace(
            "%h/prediction-markets/", "%h/prediction-markets-15m5m/",
        )
        self.assertEqual((units / "pe-rank-loop-15m5m.service").read_text(), expected)

    def test_direct_zero_arg_prefers_pending_publication_over_cycle_replay(self):
        self._fresh_fixture()
        first = self._run(exit_env={"STUB_PUSH_EXIT": "75"})
        self.assertEqual(first.returncode, 75, first.stderr)
        boot_before = (self._log("pe_bootstrap.log") or "").splitlines()

        resumed = self._run()
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertIn("RANK_AND_PUSH_AUTO_RESUME_PENDING=", resumed.stdout)
        self.assertEqual(
            [line for line in (self._log("pe_bootstrap.log") or "").splitlines() if not line.startswith("cache-activate")],
            boot_before,
            "direct zero-argument recovery reran pre-publication stages",
        )
        self.assertIn("--resume-request", (self._log("push.log") or "").splitlines()[-1])


    def test_successful_zero_arg_cycle_clears_its_pending_pointer(self):
        self._fresh_fixture()
        result = self._run()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertFalse(
            (self.root / "data" / "eval-results" / "rank_and_push.pending").exists()
        )
        self.assertIn("[recovery] cleared completed pending", result.stdout)
        self.assertFalse(
            (self.root / "data" / "eval-results" / "rank_and_push.cycle").exists()
        )


    def test_v2_cycle_manifest_uses_only_completed_generations_and_stamps_versions(self):
        db = self.root / "data" / "wallet_cache.db"
        db.unlink()
        with sqlite3.connect(db) as connection:
            connection.executescript(
                """
                PRAGMA user_version = 2;
                CREATE TABLE wallets (
                    wallet_hex TEXT PRIMARY KEY, is_active INTEGER NOT NULL,
                    is_infra INTEGER NOT NULL
                );
                CREATE VIEW active_tradeable_wallets AS
                    SELECT * FROM wallets WHERE is_active = 1 AND is_infra = 0;
                CREATE TABLE activity_coverage_manifests_v2 (
                    generation INTEGER PRIMARY KEY, cursors_json TEXT,
                    completed_at_unix INTEGER, reference_sha256 TEXT,
                    wallet_count INTEGER, receipt_set_digest TEXT,
                    aggregate_digest TEXT, source_row_count INTEGER, group_count INTEGER
                );
                CREATE TABLE activity_wallet_coverage_staging_v2 (
                    generation INTEGER, wallet_hex TEXT, aggregate_count INTEGER
                );
                CREATE TABLE activity_groups_v2 (
                    wallet_hex TEXT, source_time_unix INTEGER, activity_type TEXT,
                    coverage_generation INTEGER
                );
                CREATE TABLE clob_payout_coverage_manifests_v2 (
                    generation INTEGER PRIMARY KEY, terminal_kind TEXT,
                    completed_at_unix INTEGER, manifest_json TEXT,
                    terminal_page_sha256 TEXT
                );
                CREATE TABLE clob_payout_evidence_v2 (
                    coverage_generation INTEGER, fetched_at_unix INTEGER
                );
                CREATE TABLE cache_v2_migration_state (
                    singleton INTEGER PRIMARY KEY, ranker_projection_count INTEGER,
                    ranker_projection_digest TEXT, ranker_classifier_version INTEGER,
                    phase TEXT, fresh_collection_json TEXT
                );
                INSERT INTO wallets VALUES ('0xabc', 1, 0);
                INSERT INTO activity_coverage_manifests_v2 (generation, cursors_json, completed_at_unix, reference_sha256, wallet_count, receipt_set_digest, aggregate_digest, source_row_count, group_count) VALUES
                    (1, '{"0xabc":10}', 20, 'aa', 1, 'bb', 'cc', 2, 2);
                INSERT INTO activity_wallet_coverage_staging_v2 VALUES (1, '0xabc', 2);
                INSERT INTO activity_groups_v2 VALUES ('0xabc', 10, 'TRADE', 1);
                INSERT INTO activity_groups_v2 VALUES ('0xignored', 99, 'TRADE', 2);
                INSERT INTO activity_groups_v2 VALUES ('0xabc', 98, 'REDEEM', 1);
                INSERT INTO clob_payout_coverage_manifests_v2 VALUES
                    (3, 'end_cursor', 30, '{}', 'dd');
                INSERT INTO clob_payout_evidence_v2 VALUES (3, 29);
                INSERT INTO clob_payout_evidence_v2 VALUES (2, 97);
                INSERT INTO cache_v2_migration_state VALUES (1, 1, 'ee', 1, 'finalized', '{"generation":1}');
                """
            )

        # Direct test of the snapshot owner: an installed schema-two cache now runs
        # the candidate lane in the wrapper, so the decoy rows are checked here.
        sys.path.insert(0, str(self.root / "strategies/copy-trade/ranking"))
        try:
            import importlib
            rank_cycle_manifest = importlib.import_module("rank_cycle_manifest")
            importlib.import_module("latency_shift_rerank")  # the stub `snapshot` imports
        finally:
            sys.path.pop(0)
        manifest = rank_cycle_manifest.snapshot(
            db, "2026-09-15",
            {"activity_schema": 2, "activity_parser": 2, "clob_resolution_schema": 2,
             "clob_resolution_parser": 2, "cache_schema": 2, "configuration": 1},
            {"top_n": "200"},
        )
        self.assertEqual(manifest["universe"]["backfill_partial_wallets"], [])
        self.assertEqual(manifest["source_watermark"]["activity"]["generation"], 1)
        self.assertEqual(manifest["source_watermark"]["activity"]["count"], 2)
        self.assertEqual(manifest["source_watermark"]["activity"]["newest_source_unix"], 10)
        self.assertEqual(manifest["source_watermark"]["activity"]["receipt_set_digest"], "bb")
        self.assertEqual(
            manifest["source_watermark"]["activity"]["ranker_projection"]["digest"], "ee"
        )
        self.assertEqual(manifest["source_watermark"]["resolution"]["generation"], 3)
        self.assertEqual(manifest["source_watermark"]["resolution"]["count"], 1)
        self.assertEqual(manifest["source_watermark"]["resolution"]["newest_fetch_unix"], 29)
        # Only a finalized fresh identity of the latest generation reuses the
        # manifest's count. A successor's identity, an unfinalized phase or no fresh
        # identity at all counts the rows, whose carry may have moved them.
        with sqlite3.connect(db) as connection:
            connection.execute("UPDATE activity_coverage_manifests_v2 SET group_count = 5")
        reused = rank_cycle_manifest.snapshot(db, "2026-09-15", {}, {"top_n": "200"})
        self.assertEqual(reused["source_watermark"]["activity"]["count"], 5)
        for phase, identity in (("finalized", '{"generation":2}'), ("schema_sealed", '{"generation":1}'),
                                ("finalized", None)):
            with self.subTest(phase=phase, identity=identity):
                with sqlite3.connect(db) as connection:
                    connection.execute("UPDATE cache_v2_migration_state SET phase = ?, fresh_collection_json = ?",
                                       (phase, identity))
                counted = rank_cycle_manifest.snapshot(db, "2026-09-15", {}, {"top_n": "200"})
                self.assertEqual(counted["source_watermark"]["activity"]["count"], 2)
        # A finalized legacy cache without the identity column must still count rows.
        with sqlite3.connect(db) as connection:
            connection.execute("UPDATE cache_v2_migration_state SET phase = 'finalized'")
            connection.execute("ALTER TABLE cache_v2_migration_state DROP COLUMN fresh_collection_json")
        historical = rank_cycle_manifest.snapshot(db, "2026-09-15", {}, {"top_n": "200"})
        self.assertEqual(historical["source_watermark"]["activity"]["count"], 2)
        self.assertEqual(
            manifest["source_watermark"]["resolution"]["terminal_page_sha256"], "dd"
        )
        self.assertEqual(manifest["versions"]["activity_parser"], 2)
        self.assertEqual(manifest["versions"]["clob_resolution_schema"], 2)
        self.assertEqual(manifest["versions"]["ranker"], 1)

    def test_recovered_schema_two_prior_displaces_the_schema_one_installed_cache(self):
        """PASS: a legacy cycle whose immutable prior is a recovered schema-two
        candidate beside the schema-one installed cache collects the prior's
        next generation, binds the displaced path as the installed cache's
        backup, and activation preserves the installed bytes there. FAIL: the
        prior named as the backup, which activation refuses because its bytes
        are not the installed cache's."""
        fixed = self._install_candidate_layout(schema=1)
        self._install_candidate_stub()
        (self.root / ".env").write_text(
            "SUPABASE_URL=http://127.0.0.1:9\nSUPABASE_SECRET_KEY=test-secret\n"
            "PE_RANK_SCHEMA_TWO_CUTOVER=1\n"
        )
        result = self._run(exit_env={"STUB_PRIOR_SCHEMA": "2"})
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        out = next((self.root / "data/eval-results").glob("cron-*"))
        prior = self.root / "phys" / f"wallet_cache.{out.name}.prior.db"
        displaced = self.root / "phys" / f"wallet_cache.{out.name}.displaced.db"
        self.assertEqual(
            self._foreground_ops(),
            ["cache-stage-v2", "winner-discovery", "activate-next", "cache-populate-activity-v2",
             "cache-populate-payout-v2", "cache-finalize-v2", "cache-finalize-v2",
             "cache-activate"],
            "a schema-two prior is not sealed again",
        )
        self.assertEqual(self._bootstrap_ops().count("market-scope"), 1)
        self.assertIn("--fresh-generation 2", self._bootstrap_lines("cache-populate-activity-v2")[0])
        self.assertIn(f"--backup {displaced}", self._bootstrap_lines("cache-activate")[0])
        request = json.loads((out / "ranking_publish_request.json").read_text())
        self.assertEqual(request["cache_activation"]["prior_cache_backup_path"], str(displaced))
        self.assertEqual(request["cache_activation"]["fixed_path"], str(fixed))
        with sqlite3.connect(fixed) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 2)
        self._assert_lane_record(out / "accepted_cycle_manifest.json")
        self.assertFalse(prior.exists(), "retirement removes the recovered prior")
        self.assertFalse(displaced.exists(), "retirement removes the displaced installed cache")

    def test_installed_schema_two_cache_runs_the_candidate_lane_without_preflight_capture(self):
        """An installed schema-two cache records its lane without a preflight or
        accepted scan; the candidate capture still records completed generations."""
        self._install_candidate_layout(schema=2)
        self._install_candidate_stub()

        result = self._run()

        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        out = next((self.root / "data/eval-results").glob("cron-*"))
        self._assert_lane_record(out / "cycle_manifest.json")
        self._assert_lane_record(out / "accepted_cycle_manifest.json")
        self.assertNotIn("strategies/copy-trade/ranking/rank_cycle_manifest.py capture --db data/wallet_cache.db",
                         self._log("python_invocations.log"))
        candidate = json.loads((out / "candidate_cycle_manifest.json").read_text())
        self.assertEqual(candidate["source_watermark"]["activity"]["generation"], 2)
        self.assertEqual(candidate["versions"]["activity_parser"], 2)
        self.assertEqual(self._log("pipeline_versions.log").splitlines(), ["pipeline-versions"])

        time.sleep(1.05 - time.time() % 1)
        second = self._run()
        self.assertEqual(second.returncode, 0, second.stderr + second.stdout)
        cycles = sorted((self.root / "data/eval-results").glob("cron-*"))
        if len({cycle.name[len("cron-"):len("cron-YYYYMMDD")] for cycle in cycles}) != 1:
            self.skipTest("the runs straddled UTC midnight, so same-day behavior is unproven")
        self.assertIn("RANK_AND_PUSH_CYCLE_CREATED=", second.stdout)
        self.assertNotIn("RANK_AND_PUSH_UNCHANGED_DAILY_WATERMARK=1", second.stdout)
        self.assertNotIn("strategies/copy-trade/ranking/rank_cycle_manifest.py unchanged", self._log("python_invocations.log"))
        self.assertEqual(len(cycles), 2)
        self._assert_lane_record(cycles[-1] / "cycle_manifest.json")
        self._assert_lane_record(cycles[-1] / "accepted_cycle_manifest.json")
        self.assertEqual(self._log("pipeline_versions.log").splitlines(),
                         ["pipeline-versions", "pipeline-versions"])
        captures = [line for line in self._log("python_invocations.log").splitlines()
                    if "strategies/copy-trade/ranking/rank_cycle_manifest.py capture" in line]
        self.assertEqual(len(captures), 2, "only the candidate is fully captured per cycle")

    def test_next_cycle_staging_receives_the_accepted_request(self):
        """PASS: the first candidate cycle stages without a request; once it is
        published, the next cycle's staging gets that accepted cycle's request, so
        it can skip re-checking the fixed cache its activation installed.
        FAIL: a request before any acceptance, or none afterwards."""
        self._install_candidate_layout(schema=2)
        self._install_candidate_stub()
        first = self._run()
        self.assertEqual(first.returncode, 0, first.stderr + first.stdout)
        out = next((self.root / "data/eval-results").glob("cron-*"))
        self.assertNotIn("--installed-request", self._bootstrap_lines("cache-stage-v2")[0])
        value = self._assert_lane_record(out / "accepted_cycle_manifest.json")
        # A newer accepted cycle outside the candidate lane never wins selection.
        other = self.root / "data/eval-results/cron-29990101T000000Z"
        other.mkdir()
        (other / "ranking_publish_request.json").write_text("{}")
        (other / "accepted_cycle_manifest.json").write_text(
            json.dumps({**value, "configuration": {**value["configuration"], "cache_lane": "legacy"}})
        )
        # Cycle directories are named to the second; start the next one in a new second.
        time.sleep(1.05 - time.time() % 1)
        second = self._run()
        self.assertEqual(second.returncode, 0, second.stderr + second.stdout)
        self.assertIn(
            f"--installed-request data/eval-results/{out.name}/ranking_publish_request.json",
            self._bootstrap_lines("cache-stage-v2")[1],
        )
        self.assertIn(
            f"--installed-request data/eval-results/{out.name}/ranking_publish_request.json",
            self._bootstrap_lines("cache-activate")[1],
        )

    def test_old_capture_and_lane_record_select_the_newest_accepted_request(self):
        self._fresh_fixture()
        root = self.root / "data/eval-results"
        older = root / "cron-20000101T000000Z"
        newer = root / "cron-20000102T000000Z"
        for path in (older, newer):
            path.mkdir()
            (path / "ranking_publish_request.json").write_text("{}")
        full = {"version": 1, "day_utc": "2000-01-01",
                "configuration": {"cache_lane": "fresh_v2"}, "fingerprint_sha256": "a"}
        lane = {"version": 1, "configuration": {"cache_lane": "fresh_v2"}}
        for oldest, newest in ((full, lane), (lane, full)):
            (older / "accepted_cycle_manifest.json").write_text(json.dumps(oldest))
            (newer / "accepted_cycle_manifest.json").write_text(json.dumps(newest))
            result = subprocess.run(
                [sys.executable, "strategies/copy-trade/ranking/rank_cycle_manifest.py", "installed-request",
                 "--root", "data/eval-results"],
                cwd=self.root, capture_output=True, text=True,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(result.stdout.strip(),
                             f"data/eval-results/{newer.name}/ranking_publish_request.json")


    def test_schema_two_prepares_then_activates_then_resumes_exact_request(self):
        """The corrected batch request is durable before cache activation and the
        same request is resumed only after the idempotent activation command."""
        side = self.root / "data" / "wallet_cache.side.db"
        with sqlite3.connect(side) as connection:
            connection.executescript(
                """
                PRAGMA user_version = 2;
                CREATE TABLE wallets (wallet_hex TEXT PRIMARY KEY, is_active INTEGER, is_infra INTEGER);
                CREATE VIEW active_tradeable_wallets AS
                    SELECT * FROM wallets WHERE is_active = 1 AND is_infra = 0;
                CREATE TABLE activity_coverage_manifests_v2 (
                    generation INTEGER PRIMARY KEY, cursors_json TEXT, completed_at_unix INTEGER,
                    reference_sha256 TEXT, wallet_count INTEGER, receipt_set_digest TEXT,
                    aggregate_digest TEXT, source_row_count INTEGER, collection_identity_json TEXT,
                    group_count INTEGER);
                CREATE TABLE activity_wallet_coverage_staging_v2 (
                    generation INTEGER, wallet_hex TEXT, aggregate_count INTEGER);
                CREATE TABLE activity_groups_v2 (
                    wallet_hex TEXT, source_time_unix INTEGER, activity_type TEXT,
                    coverage_generation INTEGER);
                CREATE TABLE clob_payout_coverage_manifests_v2 (
                    generation INTEGER PRIMARY KEY, terminal_kind TEXT, completed_at_unix INTEGER,
                    manifest_json TEXT, terminal_page_sha256 TEXT);
                CREATE TABLE clob_payout_evidence_v2 (
                    coverage_generation INTEGER, fetched_at_unix INTEGER);
                CREATE TABLE cache_v2_migration_state (
                    singleton INTEGER PRIMARY KEY, ranker_projection_count INTEGER,
                    ranker_projection_digest TEXT, ranker_classifier_version INTEGER,
                    phase TEXT, fresh_collection_json TEXT);
                CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                INSERT INTO meta VALUES ('participant_discovery_coverage',
                    '{"version":1,"scope":{"recurrences":["15m"],"series":[{"id":"7","slug":"seven"}]},"market_floor_unix":0,"covered_from_unix":0,"covered_through_unix":253402300799}');
                INSERT INTO wallets VALUES ('0xabc', 1, 0);
                INSERT INTO activity_coverage_manifests_v2 (generation, cursors_json, completed_at_unix, reference_sha256, wallet_count, receipt_set_digest, aggregate_digest, source_row_count, group_count) VALUES
                    (1, '[]', 20, 'aa', 1, 'bb', 'cc', 1, 1);
                INSERT INTO activity_wallet_coverage_staging_v2 VALUES (1, '0xabc', 1);
                INSERT INTO activity_groups_v2 VALUES ('0xabc', 10, 'TRADE', 1);
                INSERT INTO clob_payout_coverage_manifests_v2 VALUES
                    (1, 'end_cursor', 30, '{}', 'dd');
                INSERT INTO clob_payout_evidence_v2 VALUES (1, 29);
                INSERT INTO cache_v2_migration_state VALUES (1, 1, 'ee', 1, 'finalized', '{"generation":1}');
                """
            )
        stage = self.root / "data" / "cache-stage.json"
        stage.write_text(json.dumps({
            "cache_path": str(side.resolve()), "cache_sha256": "a" * 64,
        }))
        out = "data/eval-results/cron-20260905T000000Z"
        result = self._run(
            "--db", str(side), "--out-dir", out,
            "--cache-stage-record", str(stage),
            "--fixed-db", "data/wallet_cache.db",
            "--prior-cache-backup", "data/wallet_cache.prior.db",
            "--skip-discovery", "--skip-backfill", "--keep-intermediates",
        )
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        push_lines = (self._log("push.log") or "").splitlines()
        self.assertEqual(len(push_lines), 3, push_lines)
        self.assertIn("--prepare-only", push_lines[0])
        self.assertIn("--cache-stage-record", push_lines[0])
        self.assertIn("--validate-request", push_lines[1])
        self.assertIn("--resume-request", push_lines[2])
        bootstrap = (self._log("pe_bootstrap.log") or "").splitlines()
        operations = [line.split()[0] for line in bootstrap]
        self.assertEqual(
            operations,
            ["market-scope", "cache-finalize-v2", "cache-activate"],
        )
        scope = shlex.split(bootstrap[0])
        self.assertEqual(scope[scope.index("--series") + 1], "7:seven")
        print("PASS: schema-two request preparation precedes activation and exact resume")

    def test_operator_stage_record_missing_or_symlink_fails_before_step_zero(self):
        missing = self.root / "missing-stage.json"
        regular = self.root / "stage.json"
        regular.write_text("{}\n")
        linked = self.root / "linked-stage.json"
        linked.symlink_to(regular)
        for stage in (missing, linked):
            with self.subTest(stage=stage.name):
                result = self._run("--cache-stage-record", str(stage))
                self.assertEqual(result.returncode, 2, result.stderr + result.stdout)
                self.assertIn("FATAL: --cache-stage-record must be a regular file", result.stderr)
                self.assertNotIn("Step 0", result.stdout)
                for log in ("pe_bootstrap.log", "export.log", "rank.log", "rerank.log", "push.log"):
                    self.assertIsNone(self._log(log), f"{log} ran before refusing the record")
        self.assertFalse(missing.exists())
        self.assertTrue(linked.is_symlink())
        self.assertEqual(regular.read_text(), "{}\n")

    def test_parameterized_research_run_never_owns_production_pending_pointer(self):
        result = self._run("--skip-discovery", "--skip-backfill", "--skip-purge")
        self.assertEqual(result.returncode, 0, result.stderr)
        push = self._log("push.log") or ""
        self.assertIn("--request-file", push)
        self.assertNotIn("--pending-file", push)
        self.assertFalse(
            (self.root / "data" / "eval-results" / "rank_and_push.pending").exists()
        )
        self.assertFalse(
            (self.root / "data" / "eval-results" / "rank_and_push.cycle").exists()
        )


    def test_parameterized_run_ignores_existing_production_cycle_pointer(self):
        cycle_dir = self.root / "data" / "eval-results" / "cron-20260728T092155Z"
        cycle_dir.mkdir()
        cycle = self.root / "data" / "eval-results" / "rank_and_push.cycle"
        cycle.write_text(f"{cycle_dir.relative_to(self.root)}\n")
        research_out = self.root / "research-output"

        result = self._run("--skip-discovery", "--skip-backfill", "--skip-purge", "--out-dir", str(research_out))

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(cycle.read_text().strip(), str(cycle_dir.relative_to(self.root)))
        self.assertIn(str(research_out), self._log("rank.log") or "")


    def test_cycle_pointer_validation_fails_closed_before_cache_mutation(self):
        cycle = self.root / "data" / "eval-results" / "rank_and_push.cycle"
        invalid_values = (
            "/tmp/cron-20260728T092155Z\n",
            "data/eval-results/not-cron\n",
            "data/eval-results/cron-20260728T092155Z\nextra\n",
            "data/eval-results/cron-20260728T092155Z\n",
        )
        for value in invalid_values:
            with self.subTest(value=value):
                if (self.root / "pe_bootstrap.log").exists():
                    (self.root / "pe_bootstrap.log").unlink()
                cycle.write_text(value)
                result = self._run()
                self.assertEqual(result.returncode, 2)
                self.assertIsNone(self._log("pe_bootstrap.log"))

    def test_cycle_pointer_symlink_fails_closed_before_cache_mutation(self):
        target_dir = self.root / "data" / "eval-results" / "cron-20260728T092155Z"
        target_dir.mkdir()
        target = self.root / "cycle-pointer-target"
        target.write_text(f"{target_dir.relative_to(self.root)}\n")
        cycle = self.root / "data" / "eval-results" / "rank_and_push.cycle"
        cycle.symlink_to(target)

        result = self._run()

        self.assertEqual(result.returncode, 2)
        self.assertIn("missing or not a regular file", result.stderr)
        self.assertIsNone(self._log("pe_bootstrap.log"))

    def test_success_compare_clear_preserves_changed_cycle_pointer(self):
        self._fresh_fixture()
        result = self._run(exit_env={"STUB_REPLACE_CYCLE": "1"})
        cycle = self.root / "data" / "eval-results" / "rank_and_push.cycle"

        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(
            cycle.read_text().strip(),
            "data/eval-results/cron-20990101T000000Z",
        )
        self.assertIn("cycle pointer changed; leaving it intact", result.stderr)


    def test_permanent_failure_preserves_cycle_pointer(self):
        self._fresh_fixture()
        result = self._run(exit_env={"STUB_EXIT_cache_populate_payout_v2": "1"})
        self.assertEqual(result.returncode, 1)
        cycle = self.root / "data" / "eval-results" / "rank_and_push.cycle"
        self.assertTrue(cycle.is_file())
        self.assertIn("cron-", cycle.read_text())


    def test_resume_rejects_pointer_outside_production_cron_directory(self):
        request = self.root / "outside.json"
        request.write_text("{}\n")
        pending = self.root / "data" / "eval-results" / "rank_and_push.pending"
        pending.write_text("outside.json\n")
        result = self._run("--resume-pending")
        self.assertEqual(result.returncode, 2)
        self.assertIn("escaped the production cron directory", result.stderr)
        self.assertIsNone(self._log("pe_bootstrap.log"))
        self.assertFalse(
            (self.root / "data" / "eval-results" / ".rank_and_push.lock").exists()
        )

    def test_resume_rejects_tampered_request_before_cache_activation(self):
        """PASS: the publisher validates publish_key before the wrapper invokes activation.
        FAIL: a modified activation tuple reaches pe-bootstrap."""
        self._fresh_fixture()
        request_dir = self.root / "data" / "eval-results" / "cron-tampered"
        request_dir.mkdir()
        request = request_dir / "ranking_publish_request.json"
        activation = {
            "side_path": "data/side.db",
            "fixed_path": "data/wallet_cache.db",
            "prior_cache_backup_path": "data/prior.db",
            "expected_sha256": "a" * 64,
        }
        identity = {
            "batch": {},
            "entries": [{"rank": 1, "wallet_hex": "0xabc"}],
            "cache_activation": activation,
        }
        payload = {
            "version": 1,
            "batch": identity["batch"],
            "entries": identity["entries"],
            "keep_batches": 1080,
            "cache_activation": activation,
            "publish_key": __import__("hashlib").sha256(
                json.dumps(identity, separators=(",", ":"), sort_keys=True).encode()
            ).hexdigest(),
        }
        payload["cache_activation"]["side_path"] = "data/tampered.db"
        request.write_text(json.dumps(payload) + "\n")
        pending = self.root / "data" / "eval-results" / "rank_and_push.pending"
        pending.write_text(
            "data/eval-results/cron-tampered/ranking_publish_request.json\n"
        )

        result = self._run("--resume-pending")
        self.assertEqual(result.returncode, 1, result.stderr + result.stdout)
        self.assertIsNone(self._log("pe_bootstrap.log"))
        self.assertTrue(pending.is_file())
        print("PASS: tampered pending request is rejected before activation")


    def test_default_half_life_threaded_to_both_passes(self):
        self._fresh_fixture()
        r = self._run()
        self.assertEqual(r.returncode, 0, f"stderr={r.stderr}")
        flag = f"--half-life-days {EXPECTED_DEFAULT_HALF_LIFE}"
        self.assertIn(flag, self._log("rank.log"), "pass-1 missing the default half-life")
        self.assertIn(flag, self._log("rerank.log"), "pass-2 missing the default half-life")
        print(f"PASS: production default half-life ({EXPECTED_DEFAULT_HALF_LIFE}) threaded to both passes")


    def test_copy_pipeline_defaults_reach_both_passes_and_manifest(self):
        self._fresh_fixture()
        r = self._run()
        self.assertEqual(r.returncode, 0, r.stderr)
        for logname in ("rank.log", "rerank.log"):
            log = self._log(logname)
            for flag in ("--min-trl 20", "--price-max 0.65", "--floor-tstat 3.0"):
                self.assertIn(flag, log)
        self.assertIn("--min-avg-per-month 0", self._log("rank.log"))
        self.assertIn("--min-active-months 0", self._log("rank.log"))
        self.assertNotIn("--min-avg-per-month", self._log("rerank.log"))
        self.assertNotIn("--min-active-months", self._log("rerank.log"))
        self.assertIn("--ttr-hours 24", self._log("rank.log"))
        self.assertIn("--min-ttr-secs 60", self._log("rerank.log"))
        self.assertIn("--ttr-max-secs 86400", self._log("rerank.log"))
        path = next((self.root / "data/eval-results").glob("cron-*/oracle_manifest.json"))
        manifest = json.loads(path.read_text())
        self.assertEqual(manifest["scheduled_horizon"]["maximum_secs_exclusive"], 86400)
        self.assertEqual(manifest["price_band"]["maximum_exclusive"], .65)
        self.assertIn("--manifest-file", self._log("push.log"))


    def test_missing_bootstrap_binary_is_fatal(self):
        (self.root / "target" / "release" / "pe-bootstrap").unlink()
        r = self._run()
        self.assertNotEqual(r.returncode, 0, "missing pe-bootstrap should be fatal")
        self.assertIn("pe-bootstrap", r.stderr)
        self.assertFalse(
            (self.root / "data" / "eval-results" / "rank_and_push.cycle").exists(),
            "dependency preflight must fail before publishing a logical cycle",
        )
        self.assertEqual(
            list((self.root / "data" / "eval-results").glob("cron-*")),
            [],
            "dependency preflight must fail before creating the run directory",
        )
        print("PASS: missing pe-bootstrap binary → fatal before any stage")

    def test_automatic_physical_maintenance_is_absent(self):
        # Even failure-injected direct-command stubs must be unreachable from a
        # production publication. The static assertions catch hidden branches.
        self._fresh_fixture()
        r = self._run(
            exit_env={"STUB_EXIT_purge": "91", "STUB_EXIT_purge_infra": "92"}
        )
        self.assertEqual(r.returncode, 0, f"stdout={r.stdout}\nstderr={r.stderr}")
        subs = [
            ln.split()[0]
            for ln in (self._log("pe_bootstrap.log") or "").splitlines()
            if ln.strip()
        ]
        self.assertNotIn("purge", subs)
        self.assertNotIn("purge-infra", subs)
        source = WRAPPER.read_text()
        self.assertNotIn('"$PE_BOOTSTRAP_BIN" purge', source)
        self.assertNotIn("wal_checkpoint", source)
        self.assertNotIn("incremental_vacuum", source)
        self.assertNotIn("VACUUM", source)
        self.assertIsNotNone(self._log("push.log"), "purge-free path did not publish")
        print("PASS: production publication performs no purge, reclamation, index rebuild, or checkpoint")


    def test_wrapper_never_opts_into_first_install_cache_creation(self):
        self._fresh_fixture()
        r = self._run()
        self.assertEqual(r.returncode, 0, f"stdout={r.stdout}\nstderr={r.stderr}")
        bootstrap_log = self._log("pe_bootstrap.log")
        self.assertIsNotNone(bootstrap_log)
        self.assertNotIn("--create-cache", bootstrap_log)
        # As with the physical-maintenance guard above, inspect all branches,
        # including the supervisor's resume paths, beyond the executed cycle.
        for script in (WRAPPER, WRAPPER.with_name("rank_and_push_loop.sh")):
            self.assertNotIn("--create-cache", script.read_text(), str(script))
        print("PASS: wrapper and supervisor never opt into first-install cache creation")


    def test_skip_purge_remains_a_backward_compatible_noop(self):
        r = self._run("--skip-discovery", "--skip-backfill", "--skip-purge")
        self.assertEqual(r.returncode, 0, f"stdout={r.stdout}\nstderr={r.stderr}")
        subs = [
            ln.split()[0]
            for ln in (self._log("pe_bootstrap.log") or "").splitlines()
            if ln.strip()
        ]
        self.assertNotIn("purge", subs)
        self.assertNotIn("purge-infra", subs)
        self.assertIsNotNone(self._log("push.log"), "legacy flag prevented publication")
        print("PASS: --skip-purge remains accepted while automatic purge stays retired")


    def test_auto_prune_removes_positions_csv(self):
        # After pass-2 consumes it, the multi-GB qualifying_positions_72hr.csv is pruned; the ranked
        # (purge decision/audit) and latency (push input) CSVs are kept.
        self._fresh_fixture()
        r = self._run()
        self.assertEqual(r.returncode, 0, f"stdout={r.stdout}\nstderr={r.stderr}")
        crons = list((self.root / "data" / "eval-results").glob("cron-*"))
        self.assertEqual(len(crons), 1, f"expected one auto out-dir, got {crons}")
        out = crons[0]
        self.assertFalse((out / "qualifying_positions_72hr.csv").exists(),
                         "pass-1 positions intermediate was not auto-pruned")
        self.assertTrue((out / "ranked_72hr_buyandhold.csv").exists(),
                        "ranked CSV (purge decision/audit) must be kept")
        self.assertTrue((out / "latency_shift_ranked.csv").exists(),
                        "latency CSV (push input) must be kept")
        self.assertIn("Pruned pass-1 intermediate", r.stdout)
        print("PASS: auto-prune removes qualifying_positions_72hr.csv, keeps ranked + latency CSVs")


    def test_keep_intermediates_retains_positions(self):
        r = self._run("--skip-discovery", "--skip-backfill", "--keep-intermediates")
        self.assertEqual(r.returncode, 0, f"stdout={r.stdout}\nstderr={r.stderr}")
        out = list((self.root / "data" / "eval-results").glob("cron-*"))[0]
        self.assertTrue((out / "qualifying_positions_72hr.csv").exists(),
                        "--keep-intermediates must retain the positions intermediate")
        self.assertNotIn("Pruned pass-1 intermediate", r.stdout)
        print("PASS: --keep-intermediates retains qualifying_positions_72hr.csv")


    def test_skip_rank_does_not_prune_positions(self):
        # A pure re-push didn't generate the positions file this run, so it must not be pruned.
        out = self.root / "data" / "eval-results" / "prior"
        out.mkdir()
        (out / "latency_shift_ranked.csv").write_text("wallet\n0xabc\n")
        (out / "qualifying_positions_72hr.csv").write_text("wallet,outcome_id\n0xabc,1\n")
        r = self._run("--skip-discovery", "--skip-backfill", "--skip-rank", "--out-dir", str(out))
        self.assertEqual(r.returncode, 0, f"stderr={r.stderr}")
        self.assertTrue((out / "qualifying_positions_72hr.csv").exists(),
                        "--skip-rank must not prune a positions file it did not generate")
        print("PASS: --skip-rank leaves a reused positions file untouched")

    # ── Publication requires no ionice dependency ──────────────────────
    def _install_ionice_stub(self):
        """PATH-prepended ionice stub: logs argv to ./ionice.log, then either exits with
        STUB_IONICE_EXIT_<subcommand> (subcommand = first arg after the pe-bootstrap
        path, dashes as underscores) or execs the wrapped command unchanged — so every
        downstream stub log stays byte-identical to an un-prefixed invocation."""
        bindir = self.root / "ionice-bin"
        bindir.mkdir(exist_ok=True)
        _write_exec(
            bindir / "ionice",
            "#!/usr/bin/env bash\n"
            'echo "$*" >> ionice.log\n'
            'if [[ "${1:-}" != "-c3" ]]; then echo "ionice-stub: expected -c3, got: $*" >&2; exit 64; fi\n'
            "shift\n"
            'sub="${2:-}"\n'
            'key="STUB_IONICE_EXIT_${sub//-/_}"\n'
            'code="${!key:-}"\n'
            'if [[ -n "$code" ]]; then exit "$code"; fi\n'
            'exec "$@"\n',
        )
        return {"PATH": f"{bindir}:{os.environ['PATH']}"}

    def _path_without_ionice(self):
        """A PATH mirroring every tool on the ambient PATH except ionice, so `command -v
        ionice` genuinely fails while everything else the wrapper needs still resolves."""
        bindir = self.root / "no-ionice-bin"
        bindir.mkdir(exist_ok=True)
        seen = set()
        for entry in os.environ.get("PATH", "").split(os.pathsep):
            directory = Path(entry)
            if not directory.is_dir():
                continue
            for tool in directory.iterdir():
                if tool.name in seen or tool.name == "ionice":
                    continue
                seen.add(tool.name)
                try:
                    (bindir / tool.name).symlink_to(tool)
                except OSError:
                    continue
        return {"PATH": str(bindir)}

    def test_publication_never_invokes_ionice(self):
        self._fresh_fixture()
        r = self._run(exit_env=self._install_ionice_stub())
        self.assertEqual(r.returncode, 0, f"stdout={r.stdout}\nstderr={r.stderr}")
        self.assertEqual(
            (self._log("ionice.log") or "").splitlines(),
            [],
            "purge-free publication unexpectedly invoked ionice",
        )
        boot = (self._log("pe_bootstrap.log") or "").splitlines()
        self.assertNotIn("purge-infra", boot)
        self.assertNotIn("purge", boot)
        print("PASS: purge-free publication never invokes ionice")


    def test_missing_ionice_allows_normal_publication(self):
        self._fresh_fixture()
        r = self._run(exit_env=self._path_without_ionice())
        self.assertEqual(r.returncode, 0, f"missing ionice blocked publication\nstderr={r.stderr}")
        self.assertIsNotNone(self._log("push.log"))
        print("PASS: ionice is no longer a publication dependency")


    def test_missing_ionice_ok_for_pure_repush(self):
        out = self.root / "data" / "eval-results" / "prior"
        out.mkdir()
        (out / "latency_shift_ranked.csv").write_text("wallet\n0xabc\n")
        r = self._run(
            "--skip-discovery", "--skip-backfill", "--skip-rank", "--out-dir", str(out),
            exit_env=self._path_without_ionice(),
        )
        self.assertEqual(r.returncode, 0, f"stdout={r.stdout}\nstderr={r.stderr}")
        self.assertIsNone(self._log("ionice.log"), "re-push invoked ionice")
        self.assertIsNotNone(self._log("push.log"), "re-push did not push")
        self.assertNotIn("market-scope", self._bootstrap_ops(), "re-push fetched a market scope")
        print("PASS: absent ionice allows a purge-free re-push")

    def test_ionice_failure_injection_cannot_reach_retired_infra_purge(self):
        self._fresh_fixture()
        env = self._install_ionice_stub()
        env["STUB_IONICE_EXIT_purge_infra"] = "9"
        r = self._run(exit_env=env)
        self.assertEqual(r.returncode, 0, f"retired infra purge was reached\nstderr={r.stderr}")
        boot = (self._log("pe_bootstrap.log") or "").splitlines()
        self.assertNotIn("purge-infra", boot, "infra purge ran directly despite ionice failure")
        self.assertIsNotNone(self._log("rank.log"))
        self.assertIsNotNone(self._log("push.log"))
        print("PASS: retired infra-purge injection cannot affect publication")


    def test_infra_purge_exit_injection_is_unreachable(self):
        self._fresh_fixture()
        env = self._install_ionice_stub()
        env["STUB_EXIT_purge_infra"] = "2"
        r = self._run(exit_env=env)
        self.assertEqual(r.returncode, 0, f"partial infra purge must not abort\nstderr={r.stderr}")
        self.assertNotIn("[purge-infra]", r.stderr)
        self.assertIsNotNone(self._log("rank.log"))
        self.assertIsNotNone(self._log("push.log"))
        print("PASS: direct purge-infra exit injection is unreachable from publication")


    def test_ordinary_purge_ionice_failure_injection_is_unreachable(self):
        self._fresh_fixture()
        env = self._install_ionice_stub()
        env["STUB_IONICE_EXIT_purge"] = "9"
        r = self._run(exit_env=env)
        self.assertEqual(r.returncode, 0, f"ordinary ionice failure must stay nonfatal\nstderr={r.stderr}")
        self.assertNotIn("[purge]", r.stderr)
        self.assertIsNotNone(self._log("push.log"), "publish did not complete")
        boot = (self._log("pe_bootstrap.log") or "").splitlines()
        self.assertNotIn("purge-infra", boot)
        self.assertNotIn("purge", boot)
        print("PASS: direct purge exit injection is unreachable from publication")


    def test_resume_pending_has_no_ionice_maintenance_tail(self):
        self._fresh_fixture()
        env = self._install_ionice_stub()
        first = self._run(exit_env={**env, "STUB_PUSH_EXIT": "75"})
        self.assertEqual(first.returncode, 75, first.stderr)
        self.assertEqual(
            (self._log("ionice.log") or "").splitlines(),
            [],
            "failed-push run invoked retired physical maintenance",
        )
        resumed = self._run("--resume-pending", exit_env=env)
        self.assertEqual(resumed.returncode, 0, resumed.stderr)
        self.assertEqual(
            (self._log("ionice.log") or "").splitlines(),
            [],
            "resume invoked a retired physical-maintenance tail",
        )
        print("PASS: publication resume has no purge/ionice maintenance tail")


    def test_wrapper_passes_bash_syntax_check(self):
        r = subprocess.run(["bash", "-n", str(WRAPPER)], capture_output=True, text=True)
        self.assertEqual(r.returncode, 0, f"bash -n failed: {r.stderr}")
        print("PASS: bash -n syntax check")


    # ── schema-two private-candidate lane ───────────────────────────────────────
    V2_TABLES_SQL = """
        CREATE TABLE IF NOT EXISTS activity_coverage_manifests_v2 (
            generation INTEGER PRIMARY KEY, cursors_json TEXT, completed_at_unix INTEGER,
            reference_sha256 TEXT, wallet_count INTEGER, receipt_set_digest TEXT,
            aggregate_digest TEXT, source_row_count INTEGER, collection_identity_json TEXT,
            group_count INTEGER);
        CREATE TABLE IF NOT EXISTS activity_groups_v2 (
            wallet_hex TEXT, source_time_unix INTEGER, activity_type TEXT,
            coverage_generation INTEGER, source_trade_id TEXT);
        CREATE TABLE IF NOT EXISTS clob_payout_walk_state_v2 (
            singleton INTEGER PRIMARY KEY, generation INTEGER);
        CREATE TABLE IF NOT EXISTS clob_payout_coverage_manifests_v2 (
            generation INTEGER PRIMARY KEY, terminal_kind TEXT, completed_at_unix INTEGER,
            manifest_json TEXT, terminal_page_sha256 TEXT);
        CREATE TABLE IF NOT EXISTS clob_payout_evidence_v2 (
            coverage_generation INTEGER, fetched_at_unix INTEGER);
        CREATE TABLE IF NOT EXISTS cache_v2_migration_state (
            singleton INTEGER PRIMARY KEY, ranker_projection_count INTEGER,
            ranker_projection_digest TEXT, ranker_classifier_version INTEGER,
            fresh_collection_json TEXT, phase TEXT DEFAULT 'schema_sealed',
            ranker_projection_inputs_json TEXT);
        CREATE UNIQUE INDEX IF NOT EXISTS idx_activity_groups_v2_source_trade_id
            ON activity_groups_v2(source_trade_id);
        CREATE TABLE IF NOT EXISTS activity_wallet_coverage_staging_v2 (
            generation INTEGER, wallet_hex TEXT, aggregate_count INTEGER,
            acquisition_json TEXT, exclusion_reason TEXT, page_evidence_json TEXT DEFAULT '[]');
        CREATE TABLE IF NOT EXISTS cache_frozen_payload_verifications (activity_generation INTEGER);
        CREATE TABLE IF NOT EXISTS ranker_entries_v2 (source_trade_id TEXT);
        CREATE TABLE IF NOT EXISTS wallets (
            wallet_hex TEXT PRIMARY KEY, is_active INTEGER, is_infra INTEGER, source_bits INTEGER DEFAULT 0);
        CREATE VIEW IF NOT EXISTS active_tradeable_wallets AS
            SELECT * FROM wallets WHERE is_active = 1 AND is_infra = 0;
        CREATE TABLE IF NOT EXISTS purged_wallets (wallet_hex TEXT PRIMARY KEY, reason TEXT);
        CREATE TABLE IF NOT EXISTS meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
    """

    def _install_candidate_layout(self, *, schema):
        """Physical fixed file with the two repository aliases from the ranking runbook private-candidate layout."""
        phys = self.root / "phys"
        phys.mkdir()
        repo_db = self.root / "data" / "wallet_cache.db"
        fixed = phys / "wallet_cache.db"
        repo_db.rename(fixed)
        repo_db.symlink_to(fixed)
        (phys / "eval-results").symlink_to(self.root / "data" / "eval-results")
        (phys / "wallet_cache.db.lock").symlink_to(self.root / "data" / "wallet_cache.db.lock")
        with sqlite3.connect(fixed) as connection:
            connection.executescript(self.V2_TABLES_SQL)
            connection.execute("ALTER TABLE wallets ADD COLUMN source_bits INTEGER DEFAULT 0")
            connection.execute("UPDATE wallets SET wallet_hex=?", ("0x" + "a" * 40,))
            connection.execute("INSERT INTO meta VALUES ('participant_discovery_coverage', ?)",
                               (json.dumps(dict(version=1, scope=dict(recurrences=["15m"], series=[dict(id="7", slug="seven")]),
                                                market_floor_unix=0, covered_from_unix=0,
                                                covered_through_unix=253402300799)),))
            if schema == 2:
                connection.executescript(
                    """
                    PRAGMA user_version = 2;
                    DROP TABLE trades; DROP TABLE market_resolutions; DROP TABLE source_cursor;
                    INSERT INTO activity_coverage_manifests_v2 (generation, cursors_json, completed_at_unix, reference_sha256, wallet_count, receipt_set_digest, aggregate_digest, source_row_count, group_count) VALUES
                        (1, '[]', 20, 'fresh-1', 1, 'bb', 'cc', 1, 1);
                    INSERT INTO activity_wallet_coverage_staging_v2 (generation, wallet_hex, aggregate_count) VALUES (1, '0xabc', 1);
                    INSERT INTO activity_groups_v2 (wallet_hex, source_time_unix, activity_type, coverage_generation) VALUES ('0xabc', 10, 'TRADE', 1);
                    INSERT INTO clob_payout_coverage_manifests_v2 VALUES
                        (1, 'end_cursor', 30, '{}', 'dd');
                    INSERT INTO clob_payout_evidence_v2 VALUES (1, 29);
                    INSERT INTO cache_v2_migration_state (singleton, ranker_projection_count, ranker_projection_digest, ranker_classifier_version, fresh_collection_json) VALUES (1, 1, 'ee', 2, NULL);
                    """
                )
        return fixed

    def _install_candidate_stub(self, *, two_file=False):
        """Replace the logging bootstrap stub with one that emulates the cache
        owners' durable effects on the fixture files (copy, seal, collect,
        payout, finalize, activate) so the wrapper's orchestration is exercised
        against real files; exit injection keeps the STUB_EXIT_<sub> contract."""
        stub = self.root / "target" / "release" / "pe-bootstrap"
        body = stub.read_text()
        marker = 'sub="$1"\n'
        assert marker in body
        # A head must reach two minutes past the cycle day's midnight, and a default
        # stub head ends 120 s before now. A cycle clock ten minutes behind real time
        # keeps every default head past that print tail at any time of day.
        self._shift_clock("10 minutes ago")
        emulate = (
            'case "$1" in cache-stage-v2|cache-migrate-v2|cache-populate-activity-v2'
            '|cache-populate-payout-v2|cache-finalize-v2|cache-activate|activate-next|winner-discovery)\n'
            f'  {shlex.quote(sys.executable)} strategies/copy-trade/ranking/_stub_cache_ops.py "$@" || exit $?\n'
            'esac\n'
        )
        # Injected exits fire before any durable effect, like a refused owner.
        body = body.replace(marker, 'sub="$1"\nkey="STUB_EXIT_${sub//-/_}"\ncode="${!key:-0}"\n'
                            '[[ "$code" == 0 ]] || exit "$code"\n' + emulate)
        _write_exec(stub, body)
        _write_exec(
            self.root / "strategies/copy-trade/ranking" / "_stub_cache_ops.py",
            "#!/usr/bin/env python3\n"
            "import hashlib, json, os, re, shutil, sqlite3, sys, time\n"
            "from pathlib import Path\n"
            f"TWO_FILE = {two_file!r}\n"
            "a = sys.argv[1:]\n"
            "def opt(name):\n"
            "    return a[a.index(name) + 1] if name in a else None\n"
            "def sha(path):\n"
            "    return hashlib.sha256(open(path, 'rb').read()).hexdigest()\n"
            "def schema(path):\n"
            "    with sqlite3.connect(path) as c: return int(c.execute('PRAGMA user_version').fetchone()[0])\n"
            "now = int(time.time())\n"
            "sub, db = a[0], opt('--db')\n"
            "if sub == 'winner-discovery':\n"
            "    if '--apply-from' in a:\n"
            "        assert '--participant-audit' not in a, 'apply must not collect an audit'\n"
            "    else:\n"
            "        assert opt('--participant-audit'), 'collecting invocation needs an audit path'\n"
            "        if not opt('--collect-to') and os.environ.get('STUB_DISCOVERY_AUDIT_FAIL') == '1': raise SystemExit(1)\n"
            "        with Path(opt('--participant-audit')).open('x') as audit: json.dump({'version': 1, 'attempt': a}, audit)\n"
            "        if not opt('--collect-to') and os.environ.get('STUB_DISCOVERY_ORDINARY_EXIT'): raise SystemExit(int(os.environ['STUB_DISCOVERY_ORDINARY_EXIT']))\n"
            "    if opt('--collect-to'):\n"
            "        Path(opt('--collect-to')).write_text(json.dumps({'collector': os.getpid()}))\n"
            "        raise SystemExit(int(os.environ.get('STUB_DISCOVERY_COLLECT_EXIT', '0')))\n"
            "    if opt('--apply-from'):\n"
            "        assert Path(opt('--apply-from')).is_file(), 'missing attempt spool'\n"
            "        code = int(os.environ.get('STUB_DISCOVERY_APPLY_EXIT', '0'))\n"
            "        if code: raise SystemExit(code)\n"
            "    from rank_cycle_manifest import _participant_scope\n"
            "    scope = _participant_scope(opt('--recurrences').split(','), [dict(id='7', slug='seven')])\n"
            "    # Through the end of today's UTC day: any same-day cycle's print tail is covered whatever the clock reads.\n"
            "    coverage = dict(version=1, scope=scope, market_floor_unix=int(opt('--end-date-min')), covered_from_unix=0, covered_through_unix=(now // 86400 + 1) * 86400)\n"
            "    if os.environ.get('STUB_COVERAGE'): coverage = json.loads(os.environ['STUB_COVERAGE'])\n"
            "    with sqlite3.connect(os.environ['PE_BOOTSTRAP_CACHE_PATH']) as c:\n"
            "        c.execute('INSERT OR REPLACE INTO meta VALUES (?, ?)', ('participant_discovery_coverage', json.dumps(coverage)))\n"
            "    raise SystemExit(0)\n"
            "if sub == 'cache-stage-v2' and TWO_FILE:\n"
            "    prior, side, manifest = opt('--prior'), opt('--side'), opt('--manifest')\n"
            "    evidence_path = Path(side).with_suffix('.stage.json')\n"
            '    resumed = os.path.exists(side)\n'
            '    if evidence_path.exists():\n'
            '        evidence = json.loads(evidence_path.read_text())\n'
            '    else:\n'
            '        assert not resumed\n'
            "        with sqlite3.connect('file:' + db + '?mode=ro', uri=True) as c:\n"
            "            previous = c.execute('SELECT COALESCE(MAX(generation), 0) FROM activity_coverage_manifests_v2').fetchone()[0]\n"
            "            row = c.execute('SELECT fresh_collection_json FROM cache_v2_migration_state').fetchone()\n"
            '            identity = json.loads(row[0]) if row and row[0] else None\n'
            "            active = c.execute('SELECT generation FROM clob_payout_walk_state_v2').fetchone()\n"
            "            payout = active[0] if active else c.execute('SELECT COALESCE(MAX(generation), 0) + 1 FROM clob_payout_coverage_manifests_v2').fetchone()[0]\n"
            "        evidence = dict(version=1, fixed_path=db, prior_path=prior, side_path=side, displaced_path=side.replace('.side.db', '.displaced.db'), source_sha256=sha(db), source_size=os.path.getsize(db), source_schema=schema(db), activity_generation=previous, fresh_identity=identity, payout_generation=payout)\n"
            '        evidence_path.write_text(json.dumps(evidence))\n'
            '    if not resumed:\n'
            '        for p in Path(db).parent.iterdir():\n'
            "            assert not re.fullmatch(r'wallet_cache\\.cron-[0-9]{8}T[0-9]{6}Z\\.(prior|displaced)\\.db', p.name), 'previous cycle backup remains'\n"
            '        shutil.copyfile(db, side)\n'
            "    if evidence['source_schema'] != 2 and manifest and not os.path.exists(manifest):\n"
            "        json.dump({'manifest_version': 1, 'backup_sha256': evidence['source_sha256'], 'source_bounds': {}, 'cursors': {}, 'hashes': {}, 'sealed_at_unix': now}, open(manifest, 'w'))\n"
            "    print(json.dumps({'prior_path': prior, 'side_path': side, 'prior_schema': evidence['source_schema'], 'side_schema': schema(side), 'prior_sha256': evidence['source_sha256'], 'side_sha256': None if resumed else sha(side), 'resumed': resumed}))\n"
            "elif sub == 'cache-stage-v2':\n"
            "    prior, side, manifest = opt('--prior'), opt('--side'), opt('--manifest')\n"
            "    if os.path.exists(side):\n"
            "        assert os.path.exists(prior), 'candidate without prior'\n"
            "        assert schema(side) != -2, 'unfinished bulk root must bypass staging'\n"
            "        print(json.dumps({'prior_path': prior, 'side_path': side, 'prior_schema': schema(prior), 'side_schema': schema(side), 'prior_sha256': None, 'side_sha256': None, 'resumed': True}))\n"
            "        raise SystemExit(0)\n"
            "    if not os.path.exists(prior):\n"
            "        shutil.copyfile(db, prior)\n"
            "        if os.environ.get('STUB_PRIOR_SCHEMA') == '2':\n"
            "            with sqlite3.connect(prior) as c:\n"
            "                c.executescript('PRAGMA user_version = 2; DROP TABLE trades; DROP TABLE market_resolutions; DROP TABLE source_cursor;')\n"
            "                recorded = {'version': 4, 'generation': 1, 'fixed_end_unix': now - int(os.environ.get('STUB_PRIOR_AGE', '100000')), 'wallets': ['0x'+'a'*40], 'base_generation': None, 'base_manifest_sha256': None, 'start_exclusive': 0, 'full_read_wallets': ['0x'+'a'*40]}\n"
            "                recorded.update(deferred_wallets=[], repair_wallets=[], quiet_after_secs=2592000, repoll_period_secs=604800, certified_digest=hashlib.sha256(b'[]').hexdigest())\n"
            "                recorded['digest'] = hashlib.sha256(json.dumps(recorded, sort_keys=True, separators=(',', ':')).encode()).hexdigest()\n"
            "                c.execute('INSERT INTO activity_groups_v2 (wallet_hex, source_time_unix, activity_type, coverage_generation) VALUES (?, ?, ?, ?)', ('0xabc', recorded['fixed_end_unix'], 'TRADE', 1))\n"
            "                c.execute('INSERT INTO activity_coverage_manifests_v2 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)', (1, '{}', now, recorded['digest'], 1, 'bb', 'cc', 1, json.dumps(recorded), 1))\n"
            "                c.execute('INSERT INTO activity_wallet_coverage_staging_v2 (generation, wallet_hex, aggregate_count) VALUES (1, ?, 1)', ('0xabc',))\n"
            "                c.execute('INSERT OR IGNORE INTO cache_v2_migration_state (singleton, ranker_projection_count, ranker_projection_digest, ranker_classifier_version, fresh_collection_json) VALUES (1, NULL, NULL, NULL, NULL)')\n"
            "                c.execute('UPDATE cache_v2_migration_state SET fresh_collection_json = ?', (json.dumps(recorded),))\n"
            "    shutil.copyfile(prior, side)\n"
            "    if schema(prior) != 2 and manifest and not os.path.exists(manifest):\n"
            "        json.dump({'manifest_version': 1, 'backup_sha256': sha(prior), 'source_bounds': {}, 'cursors': {}, 'hashes': {}, 'sealed_at_unix': now}, open(manifest, 'w'))\n"
            "    print(json.dumps({'prior_path': prior, 'side_path': side, 'prior_schema': schema(prior), 'side_schema': schema(side), 'prior_sha256': sha(prior), 'side_sha256': sha(side), 'resumed': False}))\n"
            "elif sub == 'cache-migrate-v2':\n"
            "    assert schema(db) != -2, 'unfinished bulk root must bypass migration'\n"
            "    manifest = json.load(open(opt('--manifest')))\n"
            "    if schema(db) != 2:\n"
            "        assert manifest['backup_sha256'] == sha(db), 'build manifest is not bound to the candidate bytes'\n"
            "        with sqlite3.connect(db) as c:\n"
            "            c.executescript('PRAGMA user_version = 2; DROP TABLE trades; DROP TABLE market_resolutions; DROP TABLE source_cursor;')\n"
            "            c.execute('INSERT OR IGNORE INTO cache_v2_migration_state (singleton, ranker_projection_count, ranker_projection_digest, ranker_classifier_version, fresh_collection_json) VALUES (1, NULL, NULL, NULL, NULL)')\n"
            "    print(json.dumps({'resumed': True}))\n"
            "elif sub == 'cache-populate-activity-v2':\n"
            "    generation = int(opt('--fresh-generation'))\n"
            "    if os.environ.get('STUB_FAIL_BEFORE_ACTIVITY_GENERATION') == str(generation): raise SystemExit(75)\n"
            "    with sqlite3.connect(db) as c:\n"
            "        row = c.execute('SELECT fresh_collection_json FROM cache_v2_migration_state').fetchone()\n"
            "        recorded = json.loads(row[0]) if row and row[0] else None\n"
            "        if recorded is None or recorded['generation'] != generation:\n"
            "            base = recorded['generation'] if recorded else None\n"
            "            end = now - int(os.environ.get('STUB_ACTIVITY_AGE_' + str(generation), '120'))\n"
            "            if base: end = max(end, recorded['fixed_end_unix'] + 1)\n"
            "            recorded = {'version': int(os.environ.get('STUB_IDENTITY_VERSION_' + str(generation), '5')), 'generation': generation, 'fixed_end_unix': end, 'wallets': ['0x'+'a'*40], 'base_generation': base, 'base_manifest_sha256': 'a'*64 if base else None, 'start_exclusive': recorded['fixed_end_unix'] if base else 0, 'full_read_wallets': [] if base else ['0x'+'a'*40]}\n"
            "            recorded.update(deferred_wallets=[], repair_wallets=[], quiet_after_secs=2592000, repoll_period_secs=604800, certified_digest=hashlib.sha256(b'[]').hexdigest())\n"
            "            recorded['digest'] = hashlib.sha256(json.dumps(recorded, sort_keys=True, separators=(',', ':')).encode()).hexdigest()\n"
            "            c.execute('UPDATE cache_v2_migration_state SET fresh_collection_json = ?, ranker_projection_count = NULL, ranker_projection_digest = NULL, ranker_classifier_version = NULL', (json.dumps(recorded),))\n"
            "        if '--bulk-root' in a:\n"
            "            assert generation == 1 and recorded['base_generation'] is None\n"
            "            assert opt('--fixed-db') and (opt('--prior') or Path(db).with_suffix('.stage.json').exists())\n"
            "            c.execute('DROP INDEX IF EXISTS idx_activity_groups_v2_source_trade_id')\n"
            "            c.execute('PRAGMA user_version = -2')\n"
            "        else: assert schema(db) != -2, 'fenced resume needs --bulk-root'\n"
            "        if os.environ.get('STUB_FAIL_ACTIVITY_GENERATION') == str(generation): c.commit(); raise SystemExit(75)\n"
            "        if not c.execute('SELECT 1 FROM activity_coverage_manifests_v2 WHERE generation = ?', (generation,)).fetchone():\n"
            "            c.execute('UPDATE activity_groups_v2 SET coverage_generation = ?', (generation,))\n"
            "            c.execute('INSERT INTO activity_groups_v2 (wallet_hex, source_time_unix, activity_type, coverage_generation) VALUES (?, ?, ?, ?)', ('0xabc', recorded['fixed_end_unix'], 'TRADE', generation))\n"
            "            rows = c.execute('SELECT COUNT(*) FROM activity_groups_v2 WHERE coverage_generation = ?', (generation,)).fetchone()[0]\n"
            "            c.execute('INSERT INTO activity_coverage_manifests_v2 VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)', (generation, '{}', now, recorded['digest'], 1, 'bb', 'cc', 1, json.dumps(recorded), rows))\n"
            "            c.execute('INSERT INTO activity_wallet_coverage_staging_v2 (generation, wallet_hex, aggregate_count) VALUES (?, ?, ?)', (generation, '0xabc', rows))\n"
            "            exclusions = json.loads(os.environ.get('STUB_EXCLUSIONS_' + str(generation), '[]'))\n"
            "            for wallet, reason, proof in exclusions:\n"
            "                c.execute('INSERT INTO activity_wallet_coverage_staging_v2 (generation, wallet_hex, aggregate_count, acquisition_json, exclusion_reason) VALUES (?, ?, 0, ?, ?)', (generation, wallet, json.dumps(proof), reason))\n"
            "        if '--bulk-root' in a:\n"
            "            c.execute('CREATE UNIQUE INDEX idx_activity_groups_v2_source_trade_id ON activity_groups_v2(source_trade_id)')\n"
            "            c.execute('PRAGMA user_version = 2')\n"
            "    print(json.dumps({'generation': generation}))\n"
            "elif sub == 'cache-populate-payout-v2':\n"
            "    with sqlite3.connect(db) as c:\n"
            "        active = c.execute('SELECT generation FROM clob_payout_walk_state_v2 WHERE singleton = 1').fetchone()\n"
            "        generation = int(active[0]) if active else int(c.execute('SELECT COALESCE(MAX(generation), 0) + 1 FROM clob_payout_coverage_manifests_v2').fetchone()[0])\n"
            "        c.execute('DELETE FROM clob_payout_walk_state_v2')\n"
            "        c.execute('INSERT INTO clob_payout_coverage_manifests_v2 VALUES (?, ?, ?, ?, ?)', (generation, 'end_cursor', now, '{}', 'dd'))\n"
            "        c.execute('DELETE FROM clob_payout_evidence_v2'); c.execute('INSERT INTO clob_payout_evidence_v2 VALUES (?, ?)', (generation, now))\n"
            "    print(json.dumps({'generation': generation}))\n"
            "elif sub == 'cache-finalize-v2':\n"
            "    with sqlite3.connect(db) as c:\n"
            "        identity = json.loads(c.execute('SELECT fresh_collection_json FROM cache_v2_migration_state').fetchone()[0])\n"
            "        generation = identity['generation']\n"
            "        rows = c.execute('SELECT COUNT(*) FROM activity_groups_v2 WHERE coverage_generation = ?', (generation,)).fetchone()[0]\n"
            "        if c.execute('INSERT OR IGNORE INTO activity_coverage_manifests_v2 (generation, cursors_json, completed_at_unix, reference_sha256, wallet_count, receipt_set_digest, aggregate_digest, source_row_count, group_count) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)', (generation, '[]', now, f'fresh-{generation}', 1, 'bb', 'cc', 1, rows)).rowcount:\n"
            "            c.execute('INSERT INTO activity_wallet_coverage_staging_v2 (generation, wallet_hex, aggregate_count) VALUES (?, ?, ?)', (generation, '0xabc', rows))\n"
            "        c.execute('CREATE TABLE IF NOT EXISTS activity_wallet_history_v3 (wallet_hex TEXT PRIMARY KEY, generation INTEGER, newest_source_unix INTEGER, newest_trade_unix INTEGER, aggregate_count INTEGER, source_row_count INTEGER, ordered_digest TEXT, scope_drops_json TEXT)')\n"
            "        for wallet, count in c.execute('SELECT wallet_hex, aggregate_count FROM activity_wallet_coverage_staging_v2 WHERE generation=?', (generation,)).fetchall():\n"
            "            newest = c.execute('SELECT MAX(source_time_unix) FROM activity_groups_v2 WHERE wallet_hex=? AND coverage_generation=?', (wallet,generation)).fetchone()[0]\n"
            "            c.execute('INSERT OR REPLACE INTO activity_wallet_history_v3 VALUES (?,?,?,?,?,?,?,?)', (wallet,generation,newest,newest,count,count,'a'*64,'[]'))\n"
            "        columns = ['wallet_hex','generation','newest_source_unix','newest_trade_unix','aggregate_count','source_row_count','ordered_digest','scope_drops_json']\n"
            "        certs = [dict(zip(columns,row)) for row in c.execute('SELECT * FROM activity_wallet_history_v3 ORDER BY wallet_hex')]\n"
            "        inputs = dict(activity_generation=generation, oracle_version=6, certificate_digest=hashlib.sha256(json.dumps(certs,sort_keys=True,separators=(',',':'),ensure_ascii=False).encode()).hexdigest())\n"
            "        c.execute('UPDATE cache_v2_migration_state SET phase=?, ranker_projection_count = 1, ranker_projection_digest = ?, ranker_classifier_version = ?, ranker_projection_inputs_json=?', ('finalized',f'digest-{generation}',7 if identity['version'] == 5 else 6,json.dumps(inputs)))\n"
            "    if opt('--stage-record') and not opt('--ready-file'): json.dump({'cache_path': os.path.abspath(db), 'cache_sha256': sha(db)}, open(opt('--stage-record'), 'w'))\n"
            "elif sub == 'activate-next':\n"
            "    # Opt-in: commit the batch row as activate-next does (#788).\n"
            "    if os.environ.get('STUB_RECORD_ACTIVATION') == '1':\n"
            "        with sqlite3.connect(os.environ['PE_BOOTSTRAP_CACHE_PATH']) as c:\n"
            "            c.execute('CREATE TABLE IF NOT EXISTS wallet_activation_batches (batch_id TEXT PRIMARY KEY NOT NULL, activated_at_unix INTEGER NOT NULL, requested_count INTEGER NOT NULL, activated_count INTEGER NOT NULL)')\n"
            "            c.execute('INSERT OR IGNORE INTO wallet_activation_batches VALUES (?, ?, 0, 0)', (opt('--batch-id'), now))\n"
            "elif sub == 'cache-activate':\n"
            "    fixed, backup = opt('--fixed-db'), opt('--backup')\n"
            "    evidence_path = Path(db).with_suffix('.stage.json')\n"
            "    record = opt('--final-stage-record')\n"
            "    if record: assert json.load(open(record))['cache_sha256'] == opt('--expected-sha256'), 'final-stage record describes other bytes'\n"
            '    if os.path.exists(db):\n'
            "        assert sha(db) == opt('--expected-sha256'), 'side hash changed after finalization'\n"
            '        if evidence_path.exists():\n'
            "            assert sha(evidence_path) == opt('--stage-evidence-sha256')\n"
            '            evidence = json.loads(evidence_path.read_text())\n'
            '            if os.path.exists(fixed):\n'
            '                assert not os.path.exists(backup)\n'
            "                assert sha(fixed) == evidence['source_sha256']\n"
            '                os.rename(fixed, backup)\n'
            '            else:\n'
            "                assert sha(backup) == evidence['source_sha256']\n"
            '            os.rename(db, fixed)\n'
            '        else:\n'
            '            if os.path.exists(backup): assert sha(backup) == sha(fixed), "existing prior-cache backup differs from the fixed cache"\n'
            '            else: shutil.copyfile(fixed, backup)\n'
            '            os.replace(db, fixed)\n'
            "    print(json.dumps({'installed': fixed}))\n",
        )

    def test_two_file_pending_resume_finishes_activation_gap_before_cache_openers(self):
        """Proves both loop resume entries reach activation with F absent and preserve exact request bytes."""
        for args in [(), ("--resume-pending",)]:
            with self.subTest(args=args):
                self.tearDown(); self.setUp()
                fixed = self._prepare_incremental_fixture(two_file=True)
                prepared = self._run()
                self.assertEqual(prepared.returncode, 2, prepared.stderr)
                pending = self.root / "data/eval-results/rank_and_push.pending"
                request_path = self.root / pending.read_text().strip()
                request_bytes = request_path.read_bytes()
                binding = json.loads(request_bytes)["cache_activation"]
                side, displaced = Path(binding["side_path"]), Path(binding["prior_cache_backup_path"])
                old_bytes = fixed.read_bytes()
                fixed.rename(displaced)
                self.assertFalse(fixed.exists())
                self.assertEqual(len(list(fixed.parent.glob("*.db"))), 2)
                before = self._bootstrap_ops()
                with (self.root / ".env").open("a") as handle:
                    handle.write("PE_RANK_SCHEMA_TWO_CUTOVER=1\n")
                record = request_path.parent / "cache_stage_record.json"
                self.assertTrue(record.is_file())
                if args:
                    record.unlink()  # a resume without the record recomputes the digest
                resumed = self._run(*args, exit_env={"STUB_PUSH_EXIT": "75"})
                self.assertEqual(resumed.returncode, 75, resumed.stderr + resumed.stdout)
                self.assertEqual(self._bootstrap_ops()[len(before):], ["cache-activate"])
                self.assertFalse(side.exists())
                self.assertEqual(displaced.read_bytes(), old_bytes)
                self.assertEqual(request_path.read_bytes(), request_bytes)
                self.assertIn("--stage-evidence-sha256", self._bootstrap_lines("cache-activate")[-1])
                self.assertEqual(
                    "--final-stage-record" in self._bootstrap_lines("cache-activate")[-1], not args
                )
                self.assertEqual(len(list(fixed.parent.glob("*.db"))), 2)
                activations = len(self._bootstrap_lines("cache-activate"))
                completed = self._run("--resume-pending")
                self.assertEqual(completed.returncode, 0, completed.stderr + completed.stdout)
                final = self._bootstrap_lines("cache-activate")
                self.assertGreater(len(final), activations)
                self.assertEqual("--final-stage-record" in final[-1], not args)
                self.assertFalse(displaced.exists())
                self.assertFalse(pending.exists())
                self.assertEqual(len(list(fixed.parent.glob("*.db"))), 1)

    def test_schema_two_export_failure_stops_before_ranking(self):
        """Proves a failed schema-two export never ranks whatever older export remains."""
        self._prepare_incremental_fixture(two_file=True)
        failed = self._run(exit_env={"STUB_EXIT_export": "1"})
        self.assertNotEqual(failed.returncode, 0)
        self.assertIn("FATAL: the Parquet export failed", failed.stderr)
        self.assertTrue(self._log("export.log"))
        self.assertFalse(self._log("rank.log"))
        before = len(self._bootstrap_lines("cache-populate-activity-v2"))
        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stderr)
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout)
        self.assertEqual(len(self._bootstrap_lines("cache-populate-activity-v2")), before)

    def test_two_file_staging_refuses_previous_backup_before_candidate_allocation(self):
        """Proves skipped retirement blocks another full candidate allocation without deleting evidence."""
        fixed = self._prepare_incremental_fixture(two_file=True)
        old = fixed.parent / "wallet_cache.cron-20000101T000000Z.displaced.db"
        old.write_bytes(b"retained rollback cache")
        original = fixed.read_bytes()
        refused = self._run()
        self.assertNotEqual(refused.returncode, 0)
        self.assertIn("previous cycle backup remains", refused.stderr)
        self.assertEqual(old.read_bytes(), b"retained rollback cache")
        self.assertEqual(fixed.read_bytes(), original)
        self.assertEqual(list(fixed.parent.glob("*.side.db")), [])

    def _bootstrap_ops(self):
        return [line.split()[0] for line in (self._log("pe_bootstrap.log") or "").splitlines()
                if "--collect-to" not in shlex.split(line)]

    def _bootstrap_lines(self, op):
        return [line for line in (self._log("pe_bootstrap.log") or "").splitlines()
                if line.startswith(op + " ") and "--collect-to" not in shlex.split(line)]

    def _foreground_ops(self, start=0):
        """Bootstrap operations from `start` without the fresh lane's scope sweep, which runs
        beside collection, so its log line has no fixed place among the foreground stages."""
        return [op for op in self._bootstrap_ops()[start:] if op != "market-scope"]

    def _prepare_incremental_fixture(self, *, two_file=False):
        fixed = self._install_candidate_layout(schema=1)
        self._install_candidate_stub(two_file=two_file)
        with (self.root / ".env").open("a") as handle:
            handle.write("PE_RANK_SCHEMA_TWO_CUTOVER=prepare\n")
        return fixed

    def test_retained_series_setting_is_inert_and_scope_comes_from_side_coverage(self):
        fixed = self._prepare_incremental_fixture(two_file=True)
        first = self._run(exit_env={"STUB_RECORD_ACTIVATION": "1", "STUB_EXIT_cache_populate_activity_v2": "75",
                                    "PE_RANK_MARKET_SERIES": "99:ignored"})
        self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
        out = self.root / (self.root / "data/eval-results/rank_and_push.cycle").read_text().strip()
        configuration = out / "cycle_configuration.json"
        recorded = json.loads(configuration.read_text())
        self.assertNotIn("rank_market_series", recorded)
        recorded["rank_market_series"] = "99:recorded-old-pin"
        configuration.write_text(json.dumps(recorded))
        before = configuration.read_bytes()
        side = next(fixed.parent.glob("*.side.db"))
        with sqlite3.connect(side) as c:
            coverage = json.loads(c.execute("SELECT value FROM meta WHERE key='participant_discovery_coverage'").fetchone()[0])
            coverage["scope"]["series"] = [dict(id="10", slug="ten"), dict(id="7", slug="seven")]
            c.execute("UPDATE meta SET value=? WHERE key='participant_discovery_coverage'", (json.dumps(coverage),))
        resumed = self._run(exit_env={"PE_RANK_MARKET_SERIES": "98:changed-env"})
        self.assertEqual(resumed.returncode, 2, resumed.stderr + resumed.stdout)
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout)
        self.assertIn("[winner-discovery] skipped", resumed.stdout)
        scope = shlex.split(self._bootstrap_lines("market-scope")[-1])
        self.assertEqual(scope[scope.index("--series") + 1], "10:ten,7:seven")
        for call in self._bootstrap_lines("winner-discovery"):
            self.assertNotIn("--series", shlex.split(call))
        self.assertEqual(configuration.read_bytes(), before)

    def test_participant_series_failure_stops_before_scope_or_collection(self):
        self._prepare_incremental_fixture(two_file=True)
        helper = self.root / "strategies/copy-trade/ranking/rank_cycle_manifest.py"
        body = helper.read_text().replace('    if args.command == "participant-series":',
                                        '    if args.command == "participant-series":\n        raise SystemExit(47)')
        helper.write_text(body)
        result = self._run()
        self.assertEqual(result.returncode, 47, result.stdout + result.stderr)
        self.assertNotIn("market-scope", self._bootstrap_ops())
        self.assertNotIn("cache-populate-activity-v2", self._bootstrap_ops())
        self.assertIsNone(self._log("rank.log"))

    def test_fresh_cycles_never_clear_an_infra_mark(self):
        # Infra marks are permanent. Legacy reviewed-clear lists cannot override them.
        for schema in (1, 2):
            with self.subTest(schema=schema):
                self.tearDown(); self.setUp()
                fixed = self._install_candidate_layout(schema=schema)
                self._install_candidate_stub(two_file=True)
                with (self.root / ".env").open("a") as handle:
                    handle.write("PE_RANK_SCHEMA_TWO_CUTOVER=prepare\n")
                (self.root / "deploy/forge").mkdir(parents=True, exist_ok=True)
                (self.root / "deploy/forge/reviewed-infra-clears.txt").write_text(
                    "0x29de3c62b7b49a2d2a062f93b6e659980a4bd9e6 1784530028\n")
                result = self._run()
                self.assertEqual(result.returncode, 2, result.stderr + result.stdout)
                prefix = ["cache-stage-v2"] + (["cache-migrate-v2"] if schema == 1 else [])
                self.assertEqual(self._bootstrap_ops()[:len(prefix) + 2],
                                 prefix + ["winner-discovery", "activate-next"])
                self.assertNotIn("clear-infra-exclusion", self._bootstrap_ops())

    def _assert_stage2_resume(self, stopped, record_present):
        self.assertEqual(stopped.returncode, 75, stopped.stderr + stopped.stdout)
        out = self.root / (self.root / "data/eval-results/rank_and_push.cycle").read_text().strip()
        stage = out / "cache_stage_record.json"
        self.assertEqual(stage.exists(), record_present)
        previous = stage.read_text() if record_present else None
        self.assertFalse((out / "ranking_publish_request.json").exists())
        before = len(self._bootstrap_ops())
        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stderr + resumed.stdout)
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout)
        self.assertEqual(self._foreground_ops(before),
                         ["cache-stage-v2", "winner-discovery", "activate-next",
                          "cache-finalize-v2", "cache-finalize-v2"])
        finalizes = [shlex.split(line) for line in self._bootstrap_lines("cache-finalize-v2")]
        self.assertEqual(len(finalizes), 4)
        self.assertTrue(all("--stage-record" not in finalizes[i] for i in (0, 2)))
        self.assertTrue(all("--ready-file" in finalizes[i] for i in (1, 3)))
        self.assertNotEqual(finalizes[1][finalizes[1].index("--ready-file") + 1],
                            finalizes[3][finalizes[3].index("--ready-file") + 1])
        self.assertEqual(len(self._log("rank.log").splitlines()), 2)
        # The resumed attempt rewrote the record, for the resumed cache's bytes.
        self.assertNotEqual(stage.read_text(), previous)
        record = json.loads(stage.read_text())
        self.assertEqual(record["attempt"], finalizes[3][finalizes[3].index("--ready-file") + 1])
        self.assertEqual(record["cache_sha256"],
                         hashlib.sha256(Path(record["cache_path"]).read_bytes()).hexdigest())
        request = json.loads((out / "ranking_publish_request.json").read_text())
        self.assertEqual(request["cache_activation"]["expected_sha256"], record["cache_sha256"])
        self.assertEqual(request["cache_activation"]["side_path"], record["cache_path"])

    def test_stage2_ready_resume_pass_one_failed_during_hash(self):
        self._prepare_incremental_fixture(two_file=True)
        os.mkfifo(self.root / "stage2-release.pipe")
        stopped = self._run(exit_env={"STUB_EXIT_rank": "75", "STUB_STAGE2_MODE": "block"})
        self.assertTrue((self.root / "stage2_reaped").is_file())
        self._assert_stage2_resume(stopped, False)

    def test_stage2_ready_resume_pass_one_failed_after_record(self):
        self._prepare_incremental_fixture(two_file=True)
        # Reap before pass one deterministically, including on a very slow host.
        body = self.wrapper.read_text().replace('      while true; do', '      wait "$STAGE2_PID"\n      while true; do', 1)
        self.wrapper.write_text(body)
        stopped = self._run(exit_env={"STUB_EXIT_rank": "75"})
        self._assert_stage2_resume(stopped, True)

    def _install_stage2_overlap_probe(self, *, release=True):
        os.mkfifo(self.root / "stage2-release.pipe")
        first = self.root / "strategies/copy-trade/ranking/rank_72hr_buyandhold.py"
        probe = """import json
from pathlib import Path
print('pass-one-start', flush=True)
ready = Path(Path('stage2_marker_path').read_text())
assert json.loads(ready.read_text())['pid'] == int(Path('stage2_started').read_text())
"""
        if release:
            probe += "with open('stage2-release.pipe', 'w') as release: release.write('pass one started')\n"
        first.write_text(first.read_text().replace("a = sys.argv[1:]", probe + "a = sys.argv[1:]", 1))
        rerank = self.root / "strategies/copy-trade/ranking/latency_shift_rerank.py"
        rerank.write_text(rerank.read_text().replace("def main():\n", "def main():\n    assert os.path.isfile('stage2_done')\n", 1))

    def _assert_stage2_logs(self, result):
        lines = result.stdout.splitlines()
        ready = [i for i, line in enumerate(lines) if '[stage-2] ready pid=' in line]
        self.assertEqual(len(ready), 1, result.stdout)
        self.assertLess(next(i for i, line in enumerate(lines) if '[stage-2] running:' in line), ready[0])
        if 'pass-one-start' in lines:
            self.assertLess(ready[0], lines.index('pass-one-start'))
        self.assertLess(ready[0], next(i for i, line in enumerate(lines) if '[stage-2] exited ' in line))

    def test_stage2_ready_hash_overlaps_pass_one_and_join_precedes_pass_two(self):
        self._prepare_incremental_fixture(two_file=True)
        self._install_candidate_capture_probe()
        self._install_stage2_overlap_probe()
        result = self._run(exit_env={"STUB_STAGE2_MODE": "block"})
        self.assertEqual(result.returncode, 2, result.stderr + result.stdout)
        self._assert_stage2_logs(result)
        self.assertIn('[stage-2] exited 0', result.stdout)
        ready = self.root / (self.root / 'stage2_marker_path').read_text()
        self.assertFalse(ready.exists())
        self.assertTrue(self._log('rerank.log'))
        # The stub refuses Stage 2 if the joined capture's output is absent.
        self.assertTrue((ready.parent / 'candidate_cycle_manifest.json').is_file())

    def test_stage2_ready_failure_precedence_and_protocol(self):
        cases = [('fail-before', 0, 43), ('fail-before', 76, 1),
                 ('no-marker', 0, 1), ('invalid', 0, 1), ('invalid', 75, 75)]
        for mode, pass_one, expected in cases:
            with self.subTest(mode=mode, pass_one=pass_one):
                self.tearDown(); self.setUp()
                self._prepare_incremental_fixture(two_file=True)
                result = self._run(exit_env={'STUB_STAGE2_MODE': mode, 'STUB_EXIT_rank': str(pass_one)})
                self.assertEqual(result.returncode, expected, result.stderr + result.stdout)
                self.assertTrue(self._log('rank.log'))
                self.assertIsNone(self._log('rerank.log'))
                if pass_one == 76:
                    self.assertIn('exit 76 → 1', result.stderr)

    def test_stage2_ready_failure_after_readiness(self):
        self._prepare_incremental_fixture(two_file=True)
        self._install_stage2_overlap_probe()
        result = self._run(exit_env={'STUB_STAGE2_MODE': 'fail-after'})
        self.assertEqual(result.returncode, 44, result.stderr + result.stdout)
        self._assert_stage2_logs(result)
        self.assertIn('[stage-2] exited 44', result.stdout)
        self.assertIsNone(self._log('rerank.log'))
        self.assertFalse((self.root / (self.root / 'stage2_marker_path').read_text()).exists())

    def test_stage2_ready_pass_one_failure_terms_and_reaps_hash(self):
        self._prepare_incremental_fixture(two_file=True)
        self._install_stage2_overlap_probe(release=False)
        result = self._run(exit_env={'STUB_STAGE2_MODE': 'block', 'STUB_EXIT_rank': '76'})
        self.assertEqual(result.returncode, 1, result.stderr + result.stdout)
        self.assertTrue((self.root / 'stage2_reaped').exists())
        with self.assertRaises(ProcessLookupError):
            os.kill(int((self.root / 'stage2_started').read_text()), 0)
        self.assertIsNone(self._log('rerank.log'))
        self.assertFalse((self.root / (self.root / 'stage2_marker_path').read_text()).exists())

    def test_stage2_ready_completed_before_poll_and_between_probe_and_jobs(self):
        for when in ('before-poll', 'before-jobs'):
            with self.subTest(when=when):
                self.tearDown(); self.setUp()
                self._prepare_incremental_fixture(two_file=True)
                body = self.wrapper.read_text()
                if when == 'before-poll':
                    body = body.replace('      while true; do', '      wait "$STAGE2_PID"\n      while true; do', 1)
                else:
                    # Force the first probe to see no marker, then let the real child
                    # finish before jobs runs. The final readiness probe must observe the marker.
                    os.mkfifo(self.root / 'stage2-start.pipe')
                    stub = self.root / 'strategies/copy-trade/ranking/_stub_stage2_ready.py'
                    stub.write_text(stub.read_text().replace("if ready.exists()", "with open('stage2-start.pipe') as start: start.read()\nif ready.exists()", 1))
                    body = body.replace('        if [[ "$ready_status" -eq 2 ]]; then',
                        '        if [[ "$ready_status" -eq 2 ]]; then\n'
                        '          printf start > stage2-start.pipe\n'
                        '          wait "$STAGE2_PID"', 1)
                self.wrapper.write_text(body)
                first = self.root / 'strategies/copy-trade/ranking/rank_72hr_buyandhold.py'
                first.write_text(first.read_text().replace('a = sys.argv[1:]', "print('pass-one-start', flush=True)\na = sys.argv[1:]", 1))
                result = self._run()
                self.assertEqual(result.returncode, 2, result.stderr + result.stdout)
                self._assert_stage2_logs(result)
                self.assertTrue(self._log('rerank.log'))

    def test_stage2_ready_preserves_unowned_markers(self):
        for mode in ('foreign', 'malformed', 'symlink', 'occupied'):
            with self.subTest(mode=mode):
                self.tearDown(); self.setUp()
                self._prepare_incremental_fixture(two_file=True)
                if mode == 'occupied':
                    body = self.wrapper.read_text().replace('      STAGE2_CMD=(', '      printf occupied > "$STAGE2_READY"\n      STAGE2_CMD=(', 1)
                    self.wrapper.write_text(body)
                result = self._run(exit_env={'STUB_STAGE2_MODE': mode})
                self.assertEqual(result.returncode, 1, result.stderr + result.stdout)
                command = shlex.split(next(line.split('[stage-2] running: ', 1)[1] for line in result.stdout.splitlines() if '[stage-2] running: ' in line))
                marker = self.root / command[command.index('--ready-file') + 1]
                if mode == 'symlink': self.assertEqual(os.readlink(marker), 'missing')
                elif mode == 'malformed': self.assertEqual(marker.read_text(), '{')
                elif mode == 'occupied': self.assertEqual(marker.read_text(), 'occupied')
                else: self.assertNotEqual(json.loads(marker.read_text())['pid'], int((self.root / 'stage2_started').read_text()))
                self.assertTrue(self._log('rank.log'))
                self.assertIsNone(self._log('rerank.log'))

    def test_stage2_ready_cleanup_warning_preserves_status(self):
        for pass_one, expected in ((0, 2), (75, 75)):
            with self.subTest(pass_one=pass_one):
                self.tearDown(); self.setUp()
                self._prepare_incremental_fixture(two_file=True)
                clock = self.root / 'clock'; clock.mkdir(exist_ok=True)
                _write_exec(clock / 'rm', '#!/bin/bash\nif [[ "$*" == *stage2_ready.* ]]; then exit 42; fi\nexec /bin/rm "$@"\n')
                result = self._run(exit_env={'STUB_EXIT_rank': str(pass_one)})
                self.assertEqual(result.returncode, expected, result.stderr + result.stdout)
                self.assertIn('WARN: could not remove owned Stage 2 marker', result.stderr)
                self.assertTrue((self.root / (self.root / 'stage2_marker_path').read_text()).exists())

    def test_stage2_ready_capture_failure_keeps_pass_one_precedence(self):
        for pass_one, expected in ((0, 47), (75, 75), (76, 1)):
            with self.subTest(pass_one=pass_one):
                self.tearDown(); self.setUp()
                self._prepare_incremental_fixture(two_file=True)
                self._install_candidate_capture_probe()
                result = self._run(exit_env={'STUB_CAPTURE_MODE': 'fail', 'STUB_EXIT_rank': str(pass_one)})
                self.assertEqual(result.returncode, expected, result.stderr + result.stdout)
                self.assertTrue(self._log('rank.log'))
                self.assertFalse((self.root / 'stage2_started').exists())
                self.assertIsNone(self._log('rerank.log'))

    def test_stage2_ready_orphan_late_marker_cannot_supply_new_attempt(self):
        self._prepare_incremental_fixture(two_file=True)
        stopped = self._run(exit_env={'STUB_EXIT_rank': '75'})
        self.assertEqual(stopped.returncode, 75, stopped.stderr + stopped.stdout)
        old = self.root / (self.root / 'stage2_marker_path').read_text()
        call = shlex.split(self._bootstrap_lines('cache-finalize-v2')[-1])
        cache = call[call.index('--db') + 1]
        record = call[call.index('--stage-record') + 1]
        # A valid marker from the stopped attempt is present before the retry.
        old.write_text(json.dumps(dict(version=1, pid=int((self.root / 'stage2_started').read_text()),
                                       cache_path=str(Path(cache).resolve()), stage_record=record)))
        os.mkfifo(self.root / 'orphan-release.pipe')
        os.mkfifo(self.root / 'orphan-done.pipe')
        orphan_code = """import json, os, sys
from pathlib import Path
with open('orphan-release.pipe') as release: release.read()
Path(sys.argv[1]).write_text(json.dumps(dict(version=1, pid=os.getpid(), cache_path=sys.argv[2], stage_record=sys.argv[3])))
with open('orphan-done.pipe', 'w') as done: done.write('late marker installed')
"""
        orphan = subprocess.Popen([sys.executable, '-c', orphan_code, str(old), str(Path(cache).resolve()), record], cwd=self.root)
        self.addCleanup(lambda: (orphan.kill(), orphan.wait()) if orphan.poll() is None else None)
        stub = self.root / 'strategies/copy-trade/ranking/_stub_stage2_ready.py'
        stub.write_text(stub.read_text().replace("if mode == 'no-marker': raise SystemExit(0)",
            "if mode == 'no-marker':\n"
            "    with open('orphan-release.pipe', 'w') as release: release.write('new attempt started')\n"
            "    with open('orphan-done.pipe') as done: done.read()\n"
            "    raise SystemExit(0)", 1))
        result = self._run(exit_env={'STUB_STAGE2_MODE': 'no-marker'})
        orphan.wait(timeout=10)
        self.assertEqual(result.returncode, 1, result.stderr + result.stdout)
        self.assertNotEqual(old, self.root / (self.root / 'stage2_marker_path').read_text())
        self.assertEqual(json.loads(old.read_text())['pid'], orphan.pid)
        self.assertNotIn('[stage-2] ready pid=', result.stdout)
        self.assertIsNone(self._log('rerank.log'))

    def test_stage2_ready_interrupt_reaps_child_and_resumes(self):
        self._prepare_incremental_fixture(two_file=True)
        self._install_candidate_capture_probe()
        os.mkfifo(self.root / 'stage2-release.pipe')
        os.mkfifo(self.root / 'pass-one-release.pipe')
        # Bash receives TERM while waiting for this foreground child. Release it
        # after TERM so EXIT can reap Stage 2, without relying on sleep for order.
        first = self.root / 'strategies/copy-trade/ranking/rank_72hr_buyandhold.py'
        first.write_text(first.read_text().replace('a = sys.argv[1:]',
            "from pathlib import Path\nPath('pass-one-started').write_text('yes')\nwith open('pass-one-release.pipe') as release: release.read()\na = sys.argv[1:]", 1))
        output = self.root / 'interrupt.stdout'
        with output.open('w') as out:
            process = subprocess.Popen(self._wrapper_command([]), cwd=self.root,
                env=self._run_env({'STUB_STAGE2_MODE': 'block'}), stdout=out, stderr=out, start_new_session=True)
        self.addCleanup(self._end_run_group, process.pid, str(self.root))
        self._wait_file('pass-one-started')
        process.send_signal(signal.SIGTERM)
        with (self.root / 'pass-one-release.pipe').open('w') as release: release.write('release')
        process.wait(timeout=10)
        self.assertEqual(process.returncode, -signal.SIGTERM)
        with self.assertRaises(ProcessLookupError): os.kill(int((self.root / 'capture_started').read_text()), 0)
        self.assertTrue((self.root / 'stage2_reaped').exists())
        with self.assertRaises(ProcessLookupError): os.kill(int((self.root / 'stage2_started').read_text()), 0)
        first.write_text(first.read_text().replace("with open('pass-one-release.pipe') as release: release.read()\n", ''))
        manifest = self.root / 'strategies/copy-trade/ranking/rank_cycle_manifest.py'
        shutil.copy(self.root / 'strategies/copy-trade/ranking/_rank_cycle_manifest_real.py', manifest)
        export = self.root / 'strategies/copy-trade/ranking/export_trades_parquet.py'
        export.write_text(export.read_text().replace("with open('capture-started.pipe') as ready:\n    ready.read()\n", '').replace("if os.environ.get('STUB_CAPTURE_MODE', 'normal') == 'normal':\n    with open('export-complete.pipe', 'w') as complete: complete.write('exported')\n", ''))
        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stderr + resumed.stdout)
        self.assertIn('RANK_AND_PUSH_PREPARED_ONLY=', resumed.stdout)

    def _wait_file(self, name):
        deadline = time.monotonic() + 30
        while not (self.root / name).exists():
            self.assertLess(time.monotonic(), deadline, name)
            time.sleep(0.01)

    def test_stage2_ready_resume_recovery_states(self):
        for state in ('commit-before-checkpoint', 'renamed-record', 'record-temp', 'old-record'):
            with self.subTest(state=state):
                self.tearDown(); self.setUp()
                self._prepare_incremental_fixture(two_file=True)
                mode = {'renamed-record': 'renamed-fail', 'record-temp': 'temp-fail',
                        'old-record': 'fail-before'}.get(state, 'normal')
                original = self.wrapper.read_text()
                if state == 'old-record':
                    self.wrapper.write_text(original.replace('      STAGE2_CMD=(',
                        '      printf \'{"previous":true}\' > "$CACHE_STAGE_RECORD"\n      STAGE2_CMD=(', 1))
                stopped = self._run(exit_env={'STUB_EXIT_rank': '75', 'STUB_STAGE2_MODE': mode})
                self.wrapper.write_text(original)
                self.assertEqual(stopped.returncode, 75, stopped.stderr + stopped.stdout)
                out = self.root / (self.root / 'data/eval-results/rank_and_push.cycle').read_text().strip()
                stage = out / 'cache_stage_record.json'
                if state == 'commit-before-checkpoint':
                    side = json.loads(stage.read_text())['cache_path']
                    code = "import os, sqlite3, sys; c=sqlite3.connect(sys.argv[1]); c.execute('PRAGMA journal_mode=WAL'); c.execute('PRAGMA application_id=77'); c.commit(); os._exit(0)"
                    subprocess.run([sys.executable, '-c', code, side], check=True)
                    self.assertGreater(Path(side + '-wal').stat().st_size, 0)
                elif state == 'record-temp': self.assertTrue(list(out.glob('.cache_stage_record.json.*.tmp')))
                elif state == 'old-record': self.assertEqual(stage.read_text(), '{"previous":true}')
                elif state == 'renamed-record': self.assertIn('[stage-2] exited 45', stopped.stdout)
                self._assert_stage2_resume(stopped, state != 'record-temp')

    def _install_candidate_capture_probe(self):
        os.mkfifo(self.root / "capture-started.pipe")
        os.mkfifo(self.root / "export-complete.pipe")
        manifest = self.root / "strategies/copy-trade/ranking/rank_cycle_manifest.py"
        manifest.rename(self.root / "strategies/copy-trade/ranking/_rank_cycle_manifest_real.py")
        _write_exec(manifest, """#!/usr/bin/env python3
import os, signal, subprocess, sys
from pathlib import Path
from _rank_cycle_manifest_real import *
a = sys.argv[1:]
if a and a[0] == 'capture' and '--output' in a and 'candidate_cycle_manifest' in a[a.index('--output') + 1]:
    Path('capture_started').write_text(str(os.getpid()))
    output = Path(a[a.index('--output') + 1])
    if 'cache-finalize-v2' not in Path('pe_bootstrap.log').read_text() or not (output.parent / 'cycle_configuration.json').is_file():
        raise SystemExit(97)
    mode = os.environ.get('STUB_CAPTURE_MODE', 'normal')
    if mode == 'block':
        def stopped(_signal, _frame):
            Path('capture_reaped').write_text('yes')
            raise SystemExit(0)
        signal.signal(signal.SIGTERM, stopped)
    with open('capture-started.pipe', 'w') as ready:
        ready.write('started')
    if mode == 'fail':
        raise SystemExit(47)
    if mode == 'block':
        while True: signal.pause()
    with open('export-complete.pipe') as complete:
        complete.read()
    result = subprocess.run([sys.executable, 'strategies/copy-trade/ranking/_rank_cycle_manifest_real.py', *a])
    if result.returncode == 0: Path('capture_done').write_text('yes')
    raise SystemExit(result.returncode)
raise SystemExit(subprocess.run([sys.executable, 'strategies/copy-trade/ranking/_rank_cycle_manifest_real.py', *a]).returncode)
""")
        export = self.root / "strategies/copy-trade/ranking/export_trades_parquet.py"
        body = export.read_text()
        body = body.replace(
            "import os, sys\n",
            "import os, sys\n"
            "with open('capture-started.pipe') as ready:\n"
            "    ready.read()\n",
            1,
        )
        _write_exec(export, body)
        _write_exec(export, export.read_text().replace(
            "raise SystemExit(int(os.environ.get(\"STUB_EXIT_export\", \"0\")))",
            "if os.environ.get('STUB_CAPTURE_MODE', 'normal') == 'normal':\n"
            "    with open('export-complete.pipe', 'w') as complete: complete.write('exported')\n"
            "raise SystemExit(int(os.environ.get(\"STUB_EXIT_export\", \"0\")))"))
        rerank = self.root / "strategies/copy-trade/ranking/latency_shift_rerank.py"
        body = rerank.read_text().replace("def main():\n", "def main():\n    assert os.path.isfile('capture_done')\n", 1)
        _write_exec(rerank, body)

    def test_format_three_refinalize_receives_nondefault_export_manifest(self):
        self._prepare_incremental_fixture(two_file=True)
        result = self._run(exit_env={"STUB_EXPORT_VERSION": "3", "PE_RANKER_PARQUET_DIR": "data/custom-parquet"})
        self.assertEqual(result.returncode, 2, result.stderr + result.stdout)
        calls = [shlex.split(line) for line in self._log("pe_bootstrap.log").splitlines()
                 if line.startswith("cache-finalize-v2") and "--stage-record" in line]
        self.assertEqual(len(calls), 1)
        manifest = calls[0][calls[0].index("--export-manifest") + 1]
        self.assertEqual(manifest, "data/custom-parquet/schema_v2_export_manifest.json")
        self.assertIn("--ready-file", calls[0])

    def test_candidate_capture_overlaps_export_then_finishes_before_stage2(self):
        self._prepare_incremental_fixture(two_file=True)
        self._install_candidate_capture_probe()
        result = self._run()
        self.assertEqual(result.returncode, 2, result.stderr + result.stdout)
        self.assertTrue((self.root / "capture_started").is_file())
        self.assertTrue(self._log("export.log"))
        self.assertTrue(self._log("rank.log"))
        self.assertTrue((self.root / "capture_done").is_file())
        self.assertTrue(self._log("rerank.log"))

    def test_candidate_capture_failure_stops_before_pass_two(self):
        self._prepare_incremental_fixture(two_file=True)
        self._install_candidate_capture_probe()
        result = self._run(exit_env={"STUB_CAPTURE_MODE": "fail"})
        self.assertEqual(result.returncode, 47, result.stderr + result.stdout)
        self.assertTrue((self.root / "capture_started").is_file())
        self.assertIsNone(self._log("rerank.log"))

    def test_export_failure_reaps_background_candidate_capture(self):
        self._prepare_incremental_fixture(two_file=True)
        self._install_candidate_capture_probe()
        result = self._run(exit_env={"STUB_CAPTURE_MODE": "block", "STUB_EXIT_export": "1"})
        self.assertEqual(result.returncode, 1, result.stderr + result.stdout)
        self.assertTrue((self.root / "capture_reaped").is_file())
        pid = int((self.root / "capture_started").read_text())
        with self.assertRaises(ProcessLookupError):
            os.kill(pid, 0)


    def _discovery_calls(self):
        return [shlex.split(line) for line in (self._log("pe_bootstrap.log") or "").splitlines()
                if line.startswith("winner-discovery ")]

    def _install_discovery_probe(self):
        os.mkfifo(self.root / "discovery-overlap.pipe")
        stub = self.root / "target/release/pe-bootstrap"
        body = stub.read_text()
        marker = 'case "$1" in cache-stage-v2'
        assert marker in body
        body = body.replace('sub="$1"\n', 'sub="$1"\n' + r'''
if [[ "$1" == winner-discovery && " $* " == *" --collect-to "* ]]; then
  exec python3 strategies/copy-trade/ranking/_discovery_probe.py "$@"
fi
if [[ "$1" == cache-stage-v2 && ! -e discovery-handshake ]]; then
  printf staging > discovery-overlap.pipe
  : > discovery-handshake
fi
if [[ "$1" == activate-next ]]; then
  [[ -f discovery_applied || -f discovery_stopped || "${STUB_DISCOVERY_COLLECT_EXIT:-0}" != 0 ]] || exit 99
fi
if [[ "$1" == winner-discovery && " $* " == *" --apply-from "* ]]; then
  : > discovery_applied
fi
''', 1)
        _write_exec(stub, body)
        _write_exec(self.root / "strategies/copy-trade/ranking/_discovery_probe.py", """#!/usr/bin/env python3
import json, os, signal, sys, time
from pathlib import Path
a = sys.argv[1:]
out = Path(a[a.index('--collect-to') + 1])
mode = os.environ.get('STUB_DISCOVERY_MODE', 'overlap')
def stopped(_signal, _frame):
    time.sleep(1)
    Path('discovery_stopped').write_text('yes')
    raise SystemExit(0)
signal.signal(signal.SIGTERM, stopped)
Path('discovery_started').write_text(str(os.getpid()))
Path('discovery_fds').write_text('\\n'.join(os.path.realpath('/proc/self/fd/' + fd) for fd in os.listdir('/proc/self/fd')))
if not Path('discovery-handshake').exists():
    with open('discovery-overlap.pipe') as pipe:
        pipe.read()
if mode == 'block':
    while True: signal.pause()
if mode == 'orphan':
    with open('discovery-release.pipe') as pipe: pipe.read()
code = int(os.environ.get('STUB_DISCOVERY_COLLECT_EXIT', '0'))
with Path(a[a.index('--participant-audit') + 1]).open('x') as audit: json.dump({'version': 1, 'attempt': a}, audit)
if not code: out.write_text(json.dumps({'collector': os.getpid()}))
Path('discovery_finished').write_text(str(os.getpid()))
raise SystemExit(code)
""")

    def _assert_discovery_audits(self, calls):
        paths = []
        for call in calls:
            if "--apply-from" in call:
                self.assertNotIn("--participant-audit", call)
                continue
            self.assertEqual(call.count("--participant-audit"), 1)
            path = self.root / call[call.index("--participant-audit") + 1]
            self.assertTrue(path.name.startswith("participant_audit."), path)
            self.assertTrue(path.is_file(), path)
            self.assertEqual(json.loads(path.read_text())["version"], 1)
            paths.append(path)
        self.assertEqual(len(set(paths)), len(paths), "every collecting attempt has a fresh audit")
        return paths

    def test_discovery_spool_overlaps_staging_and_applies_after_probe_before_activation(self):
        self._prepare_incremental_fixture(two_file=True)
        self._install_discovery_probe()
        helper = self.root / "strategies/copy-trade/ranking/rank_cycle_manifest.py"
        helper.write_text(helper.read_text().replace('    if args.command == "activation-batch":',
                          '    if args.command == "activation-batch":\n        Path("discovery_probe_checked").touch()'))
        stub = self.root / "strategies/copy-trade/ranking/_stub_cache_ops.py"
        stub.write_text(stub.read_text().replace("    if opt('--apply-from'):",
                        "    if opt('--apply-from'):\n        assert Path('discovery_probe_checked').exists()"))
        result = self._run(fd9=self.root / "loop.lock")
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        self.assertTrue((self.root / "discovery-handshake").exists())
        lines = result.stdout.splitlines()
        def at(text): return next(i for i, line in enumerate(lines) if text in line)
        self.assertLess(at("collecting beside cache-stage"), at("[cache-stage] running:"))
        self.assertLess(at("[cache-stage] ok"), at("joining the collector"))
        self.assertLess(at("collector exited 0"), at("--apply-from"))
        self.assertLess(at("--apply-from"), at("[activate-next] running:"))
        calls = self._discovery_calls()
        self.assertEqual(len(calls), 2)
        self._assert_discovery_audits(calls)
        spool = calls[0][calls[0].index("--collect-to") + 1]
        self.assertEqual(calls[1][calls[1].index("--apply-from") + 1], spool)
        for lock in ("loop.lock", "data/eval-results/.rank_and_push.lock"):
            self.assertNotIn(str((self.root / lock).resolve()), (self.root / "discovery_fds").read_text().splitlines())

    def test_discovery_spool_fallback_and_fatal_status_mapping(self):
        for collect_code, apply_code, expected, ordinary in [(0,77,2,True),(1,0,2,True),(75,0,2,True),(0,75,75,False),(0,1,1,False)]:
            with self.subTest(collector=collect_code, apply=apply_code):
                self.tearDown(); self.setUp()
                self._prepare_incremental_fixture(two_file=True)
                result = self._run(exit_env={"STUB_DISCOVERY_COLLECT_EXIT":str(collect_code),"STUB_DISCOVERY_APPLY_EXIT":str(apply_code)})
                self.assertEqual(result.returncode,expected,result.stdout + result.stderr)
                calls=self._discovery_calls()
                self._assert_discovery_audits(calls)
                self.assertEqual(sum("--collect-to" not in call and "--apply-from" not in call for call in calls),int(ordinary))
                self.assertIn(f"collector exited {collect_code}",result.stdout)
                if apply_code==77 and not collect_code: self.assertIn("apply exited 77",result.stdout)
                if expected in (75,1): self.assertNotIn("activate-next",self._bootstrap_ops())

    def test_discovery_spool_staging_failure_and_recorded_batch_reap_collector(self):
        for stage_failure in (True,False):
            with self.subTest(stage_failure=stage_failure):
                self.tearDown();self.setUp()
                self._prepare_incremental_fixture(two_file=True)
                self._install_discovery_probe()
                if not stage_failure:
                    helper=self.root / "strategies/copy-trade/ranking/rank_cycle_manifest.py"
                    helper.write_text(helper.read_text().replace('    if args.command == "activation-batch":',
                                      '    if args.command == "activation-batch":\n        print("1"); return'))
                result=self._run(exit_env={"STUB_DISCOVERY_MODE":"block",**({"STUB_EXIT_cache_stage_v2":"75"} if stage_failure else {})})
                self.assertEqual(result.returncode,75 if stage_failure else 2,result.stdout+result.stderr)
                self.assertTrue((self.root / "discovery_stopped").exists())
                pid=int((self.root / "discovery_started").read_text())
                with self.assertRaises(ProcessLookupError):os.kill(pid,0)
                self.assertFalse(any("--apply-from" in call for call in self._discovery_calls()))
                if stage_failure:self.assertIn("[cache-stage] TEMPFAIL",result.stderr)
                else:self.assertIn("[winner-discovery] skipped",result.stdout)


    def test_discovery_spool_checkpoint_repaired_main_coverage_falls_back(self):
        fixed=self._install_candidate_layout(schema=2)
        self._install_candidate_stub(two_file=True)
        with (self.root / ".env").open("a") as handle:
            handle.write("PE_RANK_SCHEMA_TWO_CUTOVER=prepare\n")
        with sqlite3.connect(fixed) as c:
            c.execute("UPDATE meta SET value='malformed' WHERE key='participant_discovery_coverage'")
        stub=self.root / "strategies/copy-trade/ranking/_stub_cache_ops.py"
        body=stub.read_text()
        body=body.replace("Path(opt('--collect-to')).write_text(json.dumps({'collector': os.getpid()}))",
                          "with sqlite3.connect('file:' + opt('--coverage-from') + '?immutable=1', uri=True) as c:\n"
                          "            raw = c.execute(\"SELECT value FROM meta WHERE key='participant_discovery_coverage'\").fetchone()[0]\n"
                          "        assert raw == 'malformed'\n"
                          "        Path(opt('--collect-to')).write_text(json.dumps({'raw': raw}))")
        body=body.replace("    if opt('--apply-from'):",
                          "    if opt('--apply-from'):\n"
                          "        with sqlite3.connect(os.environ['PE_BOOTSTRAP_CACHE_PATH']) as c:\n"
                          "            candidate = c.execute(\"SELECT value FROM meta WHERE key='participant_discovery_coverage'\").fetchone()[0]\n"
                          "        assert candidate != json.loads(Path(opt('--apply-from')).read_text())['raw']\n"
                          "        raise SystemExit(77)")
        body=body.replace("    if not resumed:\n        for p in Path(db).parent.iterdir():",
                          "    if not resumed:\n"
                          "        while not list(Path('data/eval-results').glob('cron-*/discovery_spool.*.json')): time.sleep(0.01)\n"
                          "        # Emulate staging's checkpoint exposing a valid WAL-only value.\n"
                          "        with sqlite3.connect(db) as c:\n"
                          "            repaired = dict(version=1, scope=dict(recurrences=['15m'], series=[dict(id='7',slug='seven')]), market_floor_unix=0, covered_from_unix=0, covered_through_unix=253402300799)\n"
                          "            c.execute(\"UPDATE meta SET value=? WHERE key='participant_discovery_coverage'\", (json.dumps(repaired),))\n"
                          "        evidence['source_sha256'] = sha(db)\n"
                          "        evidence_path.write_text(json.dumps(evidence))\n"
                          "        for p in Path(db).parent.iterdir():")
        stub.write_text(body)
        result=self._run()
        self.assertEqual(result.returncode,2,result.stdout+result.stderr)
        calls=self._discovery_calls()
        self.assertEqual(len(calls),3)
        self.assertIn('--collect-to',calls[0]);self.assertIn('--apply-from',calls[1])
        self.assertNotIn('--collect-to',calls[2]);self.assertNotIn('--apply-from',calls[2])
        self.assertIn('apply exited 77',result.stdout)
        self._assert_discovery_audits(calls)

    def test_discovery_spool_retry_existing_candidate_is_serial(self):
        self._prepare_incremental_fixture(two_file=True)
        stopped=self._run(exit_env={"STUB_EXIT_cache_populate_activity_v2":"75"})
        self.assertEqual(stopped.returncode,75,stopped.stdout+stopped.stderr)
        before=len(self._discovery_calls())
        resumed=self._run()
        self.assertEqual(resumed.returncode,2,resumed.stdout+resumed.stderr)
        calls=self._discovery_calls()[before:]
        self.assertEqual(len(calls),1)
        self.assertNotIn("--collect-to",calls[0]);self.assertNotIn("--apply-from",calls[0])

    def test_discovery_audit_serial_retry_preserves_earlier_attempts(self):
        self._prepare_incremental_fixture(two_file=True)
        stopped = self._run(exit_env={"STUB_DISCOVERY_COLLECT_EXIT": "1", "STUB_DISCOVERY_ORDINARY_EXIT": "75"})
        self.assertEqual(stopped.returncode, 75, stopped.stdout + stopped.stderr)
        self.assertNotIn("activate-next", self._bootstrap_ops())
        earlier = {path: path.read_bytes() for path in self._assert_discovery_audits(self._discovery_calls())}
        self.assertEqual(len(earlier), 2, "collector and ordinary fallback each retain evidence")
        before = len(self._discovery_calls())
        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stdout + resumed.stderr)
        calls = self._discovery_calls()
        self.assertEqual(len(calls[before:]), 1)
        self.assertNotIn("--collect-to", calls[-1])
        self._assert_discovery_audits(calls)
        for path, data in earlier.items(): self.assertEqual(path.read_bytes(), data)

    def test_discovery_audit_ordinary_failure_stops_before_activation(self):
        self._prepare_incremental_fixture(two_file=True)
        result = self._run(exit_env={"STUB_DISCOVERY_COLLECT_EXIT": "1", "STUB_DISCOVERY_AUDIT_FAIL": "1"})
        self.assertEqual(result.returncode, 1, result.stdout + result.stderr)
        calls = self._discovery_calls()
        self.assertEqual(len(calls), 2)
        self.assertIn("--collect-to", calls[0])
        self.assertNotIn("--collect-to", calls[1])
        self.assertNotIn("--apply-from", calls[1])
        old = self._assert_discovery_audits(calls[:1])[0]
        attempted = self.root / calls[1][calls[1].index("--participant-audit") + 1]
        self.assertNotEqual(old, attempted)
        self.assertFalse(attempted.exists())
        self.assertNotIn("activate-next", self._bootstrap_ops())

    def test_discovery_spool_orphan_finishing_last_cannot_supply_new_attempt(self):
        import fcntl
        self._prepare_incremental_fixture(two_file=True)
        self._install_discovery_probe()
        os.mkfifo(self.root / "discovery-release.pipe")
        stdout=self.root / "wrapper.stdout"
        loop_lock=self.root / "loop.lock"
        with stdout.open("w") as out:
            process=subprocess.Popen(RankAndPushScenario._wrapper_command(self,[],loop_lock),cwd=self.root,
                env=RankAndPushScenario._run_env(self,{"STUB_DISCOVERY_MODE":"orphan"}),stdout=out,stderr=subprocess.DEVNULL,start_new_session=True)
        self.addCleanup(RankAndPushScenario._end_run_group,process.pid,str(self.root))
        deadline=time.time()+30
        while "joining the collector" not in stdout.read_text():
            self.assertLess(time.time(),deadline,stdout.read_text());self.assertIsNone(process.poll());time.sleep(0.05)
        old=self._discovery_calls()[0];old_spool=self.root / old[old.index("--collect-to")+1]
        orphan=int((self.root / "discovery_started").read_text())
        os.kill(process.pid,signal.SIGKILL);process.wait(timeout=10);os.kill(orphan,0)
        for lock in (loop_lock,self.root / "data/eval-results/.rank_and_push.lock"):
            with lock.open("a") as handle:fcntl.flock(handle,fcntl.LOCK_EX|fcntl.LOCK_NB)
        # A retained attempt with an incomplete copy is eligible again.
        for side in (self.root / "phys").glob("*.side.db"):side.unlink()
        # The fixture's handshake only gates the first process.
        result=self._run(exit_env={"STUB_DISCOVERY_MODE":"overlap"})
        self.assertEqual(result.returncode,2,result.stdout+result.stderr)
        calls=self._discovery_calls();new_collect=[call for call in calls[1:] if "--collect-to" in call][0]
        new_spool=self.root / new_collect[new_collect.index("--collect-to")+1]
        self.assertNotEqual(old_spool,new_spool)
        saved=new_spool.read_bytes()
        with open(self.root / "discovery-release.pipe","w") as pipe:pipe.write("release")
        deadline=time.time()+10
        while not old_spool.exists():self.assertLess(time.time(),deadline);time.sleep(0.05)
        self.assertEqual(new_spool.read_bytes(),saved)
        self.assertTrue(all(call[call.index("--apply-from")+1] != str(old_spool.relative_to(self.root)) for call in calls if "--apply-from" in call))

    def _install_scope_probe(self, *, release=False):
        """Replace the fresh lane's scope sweep with a probe. Unless STUB_SCOPE_MODE=plain, it reads
        a FIFO the activity stage writes before anything else (collection cannot proceed until the
        sweep runs, with its SIGTERM handler armed); block then waits for termination. With
        `release`, it ends only after the first finalize writes a second FIFO, plus 2 s. Every
        mode refuses a scope file left from an earlier attempt and records its descriptors."""
        os.mkfifo(self.root / "scope-overlap.pipe")
        if release:
            os.mkfifo(self.root / "scope-release.pipe")
        stub = self.root / "target" / "release" / "pe-bootstrap"
        body = stub.read_text()
        first, marker = 'sub="$1"\n', 'case "$1" in cache-stage-v2'
        assert body.count(first) == 1 and body.count(marker) == 1
        body = body.replace(first, first +
                            'if [[ "$1" == "cache-populate-activity-v2" && -p scope-overlap.pipe && ! -e scope-handshake'
                            ' && "${STUB_SCOPE_MODE:-overlap}" != plain ]]; then\n'
                            '  printf collecting > scope-overlap.pipe; : > scope-handshake\n'
                            '  if [[ -n "${STUB_WAIT_SCOPE_EXIT:-}" ]]; then\n'
                            '    for _ in $(seq 100); do [[ -e scope_exited ]] && break; sleep 0.1; done\n'
                            '    pid=$(cut -d" " -f1 scope_identity)\n'
                            '    for _ in $(seq 100); do\n'
                            '      [[ -e /proc/$pid && "$(cut -d" " -f3 /proc/$pid/stat 2>/dev/null)" != Z ]] || break; sleep 0.1\n'
                            '    done\n'
                            '  fi\n'
                            'fi\n'
                            'if [[ "$1" == "cache-populate-activity-v2" && -n "${STUB_FAIL_TOP_UP:-}"'
                            ' && " $* " == *" --fresh-generation 2 "* ]]; then\n'
                            '  exit "$STUB_FAIL_TOP_UP"\n'
                            'fi\n', 1)
        body = body.replace(marker,
                            'if [[ "$1" == "market-scope" ]]; then\n'
                            f'  exec {shlex.quote(sys.executable)} strategies/copy-trade/ranking/_scope_probe.py "$@"\n'
                            'fi\n'
                            'if [[ "$1" == "cache-finalize-v2" && -p scope-release.pipe && ! -e scope-released ]]; then\n'
                            '  printf finalize > scope-release.pipe; : > scope-released\n'
                            'fi\n' + marker, 1)
        _write_exec(stub, body)
        _write_exec(self.root / "strategies/copy-trade/ranking" / "_scope_probe.py", """#!/usr/bin/env python3
import os, signal, sys, time
from pathlib import Path
a = sys.argv[1:]
out = Path(a[a.index('--out') + 1])
mode = os.environ.get('STUB_SCOPE_MODE', 'overlap')
if mode == 'block':
    # Without the wrapper's output pipes, the test sees the wrapper end before this probe does
    # unless the wrapper waits for it; the handler's delay makes a missing wait visible.
    devnull = os.open(os.devnull, os.O_WRONLY)
    os.dup2(devnull, 1)
    os.dup2(devnull, 2)
    def stopped(_signal, _frame):
        time.sleep(3)
        Path('scope_reaped').write_text('yes')
        raise SystemExit(0)
    signal.signal(signal.SIGTERM, stopped)
born = open('/proc/self/stat').read().rsplit(')', 1)[1].split()[19]
Path('scope_identity').write_text(f'{os.getpid()} {born}')
Path('scope_started').write_text(str(os.getpid()))
Path('scope_fds').write_text('\\n'.join(os.path.realpath(f'/proc/self/fd/{fd}') for fd in os.listdir('/proc/self/fd')))
if out.exists():
    raise SystemExit(98)
if mode != 'plain':
    with open('scope-overlap.pipe') as pipe:
        pipe.read()
if mode == 'block':
    while True:
        signal.pause()
if mode == 'fail75':
    Path('scope_exited').write_text('75')
    raise SystemExit(75)
if os.path.exists('scope-release.pipe'):
    with open('scope-release.pipe') as pipe:
        pipe.read()
    time.sleep(2)
out.write_text('{"probe": "scope"}')
Path('scope_done').write_text('yes')
""")
        export = self.root / "strategies/copy-trade/ranking/export_trades_parquet.py"
        _write_exec(export, export.read_text().replace(
            "import os, sys\n",
            "import os, sys\n"
            "assert os.path.isfile('scope_done'), 'export before the scope join'\n"
            "pid, born = open('scope_identity').read().split()\n"
            "try:\n"
            "    fields = open(f'/proc/{pid}/stat').read().rsplit(')', 1)[1].split()\n"
            "except OSError:\n"
            "    fields = None\n"
            "if fields and fields[19] == born and fields[0] != 'Z':\n"
            "    raise SystemExit('export while the scope sweep is still alive')\n", 1))

    def test_fresh_lane_market_scope_runs_beside_collection_and_joins_before_export(self):
        """PASS: the sweep starts after the targets and before activity, overlaps collection (the
        FIFO opens only with both running), is released by the first finalize and still holds
        export until it exits; it holds neither run lock, and both passes read its exact file.
        FAIL: a hang (sweep and collection never meet) or export's scope_done assertion."""
        self._prepare_incremental_fixture(two_file=True)
        self._install_scope_probe(release=True)
        rank = self.root / "strategies/copy-trade/ranking/rank_72hr_buyandhold.py"
        _write_exec(rank, rank.read_text().replace(
            'open("rank.log", "a")',
            'open("rank_scope_seen", "w").write(open(a[a.index("--market-scope") + 1]).read())\n'
            'open("rank.log", "a")', 1))
        rerank = self.root / "strategies/copy-trade/ranking/latency_shift_rerank.py"
        _write_exec(rerank, rerank.read_text().replace(
            '    open("rerank.log", "a")',
            '    open("rerank_scope_seen", "w").write(open(a[a.index("--market-scope") + 1]).read())\n'
            '    open("rerank.log", "a")', 1))
        result = self._run(fd9=self.root / "loop.lock")
        self.assertEqual(result.returncode, 2, result.stderr + result.stdout)
        for marker in ("scope-handshake", "scope-released", "scope_done"):
            self.assertTrue((self.root / marker).is_file(), marker)
        out = self.root / (self.root / "data/eval-results/rank_and_push.cycle").read_text().strip()
        scope_file = str((out / "market_scope.json").relative_to(self.root))
        self.assertEqual((out / "market_scope.json").read_text(), '{"probe": "scope"}')
        for seen in ("rank_scope_seen", "rerank_scope_seen"):
            self.assertEqual((self.root / seen).read_text(), '{"probe": "scope"}', seen)
        for log in ("rank.log", "rerank.log"):
            args = shlex.split(self._log(log).splitlines()[-1])
            self.assertEqual(args[args.index("--market-scope") + 1], scope_file, log)
        lines = result.stdout.splitlines()
        def at(text):
            return next(i for i, line in enumerate(lines) if text in line)
        self.assertLess(at("[targets]"), at("── Market scope:"))
        self.assertLess(at("── Market scope:"), at("[market-scope] running:"))
        self.assertLess(at("[market-scope] running:"), at("[activity] running:"))
        self.assertLess(at("[cache-finalize] ok"), at("[market-scope] joining the sweep started beside collection"))
        self.assertLess(at("[market-scope] joining the sweep started beside collection"), at("[market-scope] ok"))
        self.assertLess(at("[market-scope] ok"), at("── Step 0a"))
        self.assertEqual(sum("── Market scope:" in line for line in lines), 1)
        self.assertEqual(self._bootstrap_ops().count("market-scope"), 1)
        scope = shlex.split(self._bootstrap_lines("market-scope")[0])
        self.assertEqual(scope[scope.index("--out") + 1], scope_file)
        self.assertEqual(scope[scope.index("--recurrences") + 1], "15m")
        self.assertEqual(scope[scope.index("--series") + 1], "7:seven")
        descriptors = (self.root / "scope_fds").read_text().splitlines()
        for lock in ("data/eval-results/.rank_and_push.lock", "loop.lock"):
            self.assertNotIn(str((self.root / lock).resolve()), descriptors, lock)

    def test_fresh_lane_market_scope_status_maps_at_the_join(self):
        for code in ("75", "1", "2"):
            with self.subTest(code=code):
                self.tearDown(); self.setUp()
                self._prepare_incremental_fixture(two_file=True)
                result = self._run(exit_env={"STUB_EXIT_market_scope": code})
                lines = result.stdout.splitlines()
                started = next(i for i, line in enumerate(lines) if "[market-scope] running:" in line)
                self.assertLess(started, next(i for i, line in enumerate(lines) if "[activity] running:" in line))
                ops = self._bootstrap_ops()
                for stage in ("cache-populate-activity-v2", "cache-populate-payout-v2", "cache-finalize-v2"):
                    self.assertIn(stage, ops, "collection stopped before the join")
                if code == "2":
                    self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                    self.assertIn("[market-scope] WARN exit 2", result.stderr)
                    self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", result.stdout)
                    self.assertTrue(self._log("export.log"))
                    continue
                self.assertEqual(result.returncode, int(code), result.stdout + result.stderr)
                self.assertIn("[market-scope] TEMPFAIL" if code == "75" else "[market-scope] FATAL", result.stderr)
                for log in ("export.log", "rank.log", "rerank.log", "push.log"):
                    self.assertIsNone(self._log(log), log)

    def test_fresh_lane_refresh_failure_reaps_the_market_scope_child(self):
        """PASS: a failing refresh stage ends the run only after the trap has stopped and waited
        for the sweep (it drops the run's output pipes and takes 1 s to exit after SIGTERM)."""
        stages = {"activity": {"STUB_EXIT_cache_populate_activity_v2": "1"},
                  "activity-top-up": {"STUB_ACTIVITY_AGE_1": "90000", "STUB_FAIL_TOP_UP": "1"},
                  "payout": {"STUB_EXIT_cache_populate_payout_v2": "1"},
                  "cache-finalize": {"STUB_EXIT_cache_finalize_v2": "1"}}
        for label, env in stages.items():
            with self.subTest(stage=label):
                self.tearDown(); self.setUp()
                self._prepare_incremental_fixture(two_file=label != "activity-top-up")
                self._install_scope_probe()
                result = self._run(exit_env={"STUB_SCOPE_MODE": "block", **env})
                self.assertEqual(result.returncode, 1, result.stderr + result.stdout)
                self.assertIn(f"[{label}] FATAL exit 1", result.stderr)
                self.assertTrue((self.root / "scope-handshake").is_file())
                self.assertTrue((self.root / "scope_reaped").is_file())
                pid = int((self.root / "scope_started").read_text())
                with self.assertRaises(ProcessLookupError):
                    os.kill(pid, 0)
                self.assertIsNone(self._log("export.log"))

    def test_fresh_lane_refresh_failure_status_wins_over_a_failed_scope(self):
        self._prepare_incremental_fixture(two_file=True)
        self._install_scope_probe()
        result = self._run(exit_env={"STUB_SCOPE_MODE": "fail75", "STUB_WAIT_SCOPE_EXIT": "1",
                                     "STUB_EXIT_cache_populate_payout_v2": "1"})
        self.assertEqual(result.returncode, 1, result.stderr + result.stdout)
        self.assertEqual((self.root / "scope_exited").read_text(), "75")
        self.assertIn("[payout] FATAL exit 1", result.stderr)
        self.assertNotIn("[market-scope] TEMPFAIL", result.stderr)

    def test_fresh_lane_scope_sweep_holds_neither_run_lock(self):
        """PASS: once the wrapper waits at the join, kill it without its trap; the still-running
        sweep (its only child) holds neither the run lock nor the supervisor's descriptor-9 lock,
        so both can be taken at once. FAIL: either flock is refused."""
        import fcntl
        self._prepare_incremental_fixture(two_file=True)
        self._install_scope_probe()
        loop_lock = self.root / "loop.lock"
        stdout = self.root / "wrapper.stdout"
        with stdout.open("w") as out:
            process = subprocess.Popen(
                RankAndPushScenario._wrapper_command(self, [], loop_lock), cwd=self.root,
                env=RankAndPushScenario._run_env(self, {"STUB_SCOPE_MODE": "block"}),
                stdout=out, stderr=subprocess.DEVNULL, start_new_session=True)
        self.addCleanup(RankAndPushScenario._end_run_group, process.pid, str(self.root))
        deadline = time.time() + 30
        while "[market-scope] joining the sweep started beside collection" not in stdout.read_text():
            self.assertLess(time.time(), deadline, stdout.read_text())
            self.assertIsNone(process.poll(), stdout.read_text())
            time.sleep(0.05)
        os.kill(process.pid, signal.SIGKILL)
        process.wait(timeout=10)
        os.kill(int((self.root / "scope_started").read_text()), 0)
        for lock in (self.root / "data/eval-results/.rank_and_push.lock", loop_lock):
            with lock.open("a") as handle:
                fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def test_fresh_lane_retry_acquires_a_new_scope_without_reading_the_old_one(self):
        self._prepare_incremental_fixture(two_file=True)
        stopped = self._run(exit_env={"STUB_EXIT_cache_populate_payout_v2": "75"})
        self.assertEqual(stopped.returncode, 75, stopped.stderr + stopped.stdout)
        out = self.root / (self.root / "data/eval-results/rank_and_push.cycle").read_text().strip()
        (out / "market_scope.json").write_text('{"stale": true}')
        self._install_scope_probe()
        before = len(self._bootstrap_ops())
        resumed = self._run(exit_env={"STUB_SCOPE_MODE": "plain"})
        self.assertEqual(resumed.returncode, 2, resumed.stderr + resumed.stdout)
        self.assertEqual((out / "market_scope.json").read_text(), '{"probe": "scope"}')
        self.assertEqual(self._bootstrap_ops()[before:].count("market-scope"), 1)

    @staticmethod
    def _excluded_receipt(reason, **changes):
        # The fake's default identity 5 collects acquisition 4; legacy identity-4 cases pass version=3.
        proof = dict(version=4, disposition="excluded", exclusion_reason="acquisition_failure",
                     aggregation_status="not_attempted", start_exclusive=0, fixed_end_unix=100)
        proof.update(changes)
        return ["0x" + "a" * 40, reason, proof]

    def _assert_candidate_held(self, result, reason):
        self.assertNotIn(result.returncode, (0, 75), result.stdout + result.stderr)
        self.assertIn(reason, result.stderr)
        self.assertNotIn("cache-populate-payout-v2", self._bootstrap_ops())
        self.assertIsNone(self._log("rank.log"))
        self.assertFalse((self.root / "data/eval-results/rank_and_push.pending").exists())
        self.assertEqual(list((self.root / "data/eval-results").glob("cron-*/ranking_publish_request.json")), [])

    def test_three_linked_generations_resume_before_and_after_successor_creation(self):
        partial = self._excluded_receipt("held-row limit reached", aggregation_status="complete")
        for failure in ("STUB_FAIL_BEFORE_ACTIVITY_GENERATION", "STUB_FAIL_ACTIVITY_GENERATION"):
            with self.subTest(failure=failure):
                self.tearDown(); self.setUp()
                fixed = self._prepare_incremental_fixture(two_file=True)
                before = fixed.read_bytes()
                env = {"STUB_EXCLUSIONS_1": json.dumps([partial]), "STUB_EXCLUSIONS_2": json.dumps([partial])}
                first = self._run(exit_env=dict(env, **{failure: "3"}))
                self.assertEqual(first.returncode, 75, first.stdout + first.stderr)
                self.assertNotIn("cache-populate-payout-v2", self._bootstrap_ops())
                side = next(fixed.parent.glob("*.side.db"))
                with sqlite3.connect(side) as c:
                    head = json.loads(c.execute("SELECT fresh_collection_json FROM cache_v2_migration_state").fetchone()[0])
                self.assertEqual(head["generation"], 2 if "BEFORE" in failure else 3)
                resumed = self._run(exit_env=env)
                self.assertEqual(resumed.returncode, 2, resumed.stdout + resumed.stderr)
                self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout)
                self.assertEqual(fixed.read_bytes(), before)
                with sqlite3.connect(side) as c:
                    self.assertEqual(c.execute("SELECT MAX(generation) FROM activity_coverage_manifests_v2").fetchone()[0], 3)
                lines = self._bootstrap_lines("cache-populate-activity-v2")
                self.assertEqual(len(lines), 4)
                self.assertIn("--fresh-generation 3", lines[-1])

    def test_candidate_participant_and_coverage_holds_precede_collection(self):
        for kind in ("inactive", "tombstoned", "coverage"):
            with self.subTest(kind=kind):
                self.tearDown(); self.setUp()
                fixed = self._prepare_incremental_fixture(two_file=True)
                env = {}
                with sqlite3.connect(fixed) as c:
                    c.execute("UPDATE wallets SET source_bits=256")
                    if kind == "inactive":
                        c.execute("UPDATE wallets SET is_active=0")
                    elif kind == "tombstoned":
                        c.execute("INSERT INTO purged_wallets VALUES (?, 'proven_loser')", ("0x" + "a" * 40,))
                    else:
                        env["STUB_COVERAGE"] = json.dumps(dict(version=1, scope=dict(recurrences=["15m"], series=[dict(id="7", slug="seven")]),
                                                               market_floor_unix=0, covered_from_unix=0, covered_through_unix=1))
                result = self._run(exit_env=env)
                self._assert_candidate_held(result, "print tail" if kind == "coverage" else kind + " participant")
                self.assertNotIn("cache-populate-activity-v2", self._bootstrap_ops())
        # A flagged participant is excluded and named, never held.
        self.tearDown(); self.setUp()
        fixed = self._prepare_incremental_fixture(two_file=True)
        with sqlite3.connect(fixed) as c:
            c.execute("UPDATE wallets SET source_bits=256, is_infra=1")
        result = self._run()
        self.assertIn("[infra-excluded] 0x" + "a" * 40 + ": participant", result.stderr)
        self.assertNotIn("candidate HOLD", result.stderr)
        self.assertIn("cache-populate-activity-v2", self._bootstrap_ops())

    def test_candidate_parse_no_progress_and_collision_holds_persist_then_operator_recovers(self):
        for reason, kind in (("activity response json: expected an array", "acquisition_failure"),
                             ("acquisition budget exhausted", "acquisition_failure"),
                             ("cross-boundary collision", "cross_boundary_collision")):
            with self.subTest(reason=reason):
                self.tearDown(); self.setUp()
                fixed = self._prepare_incremental_fixture(two_file=True)
                env = {"STUB_EXCLUSIONS_1": json.dumps([self._excluded_receipt(reason, exclusion_reason=kind)]),
                       "STUB_RECORD_ACTIVATION": "1"}
                for _ in range(2):
                    held = self._run(exit_env=env)
                    self._assert_candidate_held(held, "0x" + "a" * 40 + ": " + reason)
                self.assertEqual(len(self._bootstrap_lines("cache-populate-activity-v2")), 1)
                side = next(fixed.parent.glob("*.side.db"))
                manual = subprocess.run([str(self.root / "target/release/pe-bootstrap"), "cache-populate-activity-v2",
                                         "--db", str(side), "--fresh-generation", "2"],
                                        cwd=self.root, capture_output=True, text=True)
                self.assertEqual(manual.returncode, 0, manual.stderr)
                resumed = self._run()
                self.assertEqual(resumed.returncode, 2, resumed.stdout + resumed.stderr)
                self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout)

    def test_foreign_wallet_mismatch_hold_adopts_completed_successor(self):
        fixed = self._prepare_incremental_fixture(two_file=True)
        wallet = "0x" + "a" * 40
        foreign = "0x" + "b" * 40
        reason = (f"activity page parse failed: activity window invalidated: activity row 0 wallet "
                  f"{foreign} does not match requested wallet {wallet}")
        held = self._run(exit_env={"STUB_EXCLUSIONS_1": json.dumps([self._excluded_receipt(reason)]),
                                   "STUB_RECORD_ACTIVATION": "1"})
        self._assert_candidate_held(held, wallet + ": " + reason)
        self.assertEqual(len(self._bootstrap_lines("cache-populate-activity-v2")), 1)
        side = next(fixed.parent.glob("*.side.db"))
        # The real Rust scenario proves the full acquisition and authenticates
        # its receipts; this wrapper fixture exercises adoption without a hold.
        manual = subprocess.run([str(self.root / "target/release/pe-bootstrap"), "cache-populate-activity-v2",
                                 "--db", str(side), "--fresh-generation", "2"],
                                cwd=self.root, capture_output=True, text=True)
        self.assertEqual(manual.returncode, 0, manual.stderr)
        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stdout + resumed.stderr)
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout)
        self.assertNotIn("candidate HOLD", resumed.stderr)
        lines = self._bootstrap_lines("cache-populate-activity-v2")
        self.assertEqual(len(lines), 2)
        self.assertIn("--fresh-generation 2", lines[-1])
        with sqlite3.connect(side) as c:
            head = json.loads(c.execute("SELECT fresh_collection_json FROM cache_v2_migration_state").fetchone()[0])
            self.assertEqual(head["generation"], 2)
            self.assertEqual(head["version"], 5)
            self.assertEqual(c.execute("SELECT exclusion_reason FROM activity_wallet_coverage_staging_v2 "
                                       "WHERE generation=1 AND wallet_hex=?", (wallet,)).fetchone()[0], reason)
            self.assertEqual(c.execute("SELECT COUNT(*) FROM activity_wallet_coverage_staging_v2 "
                                       "WHERE generation=2 AND exclusion_reason IS NOT NULL").fetchone()[0], 0)

    def test_unrepresentable_exclusions_are_listed_under_identity_four_and_held_under_identity_five(self):
        from rank_cycle_manifest import (UNREPRESENTABLE_PRICE, UNREPRESENTABLE_MAPPING,
                                         UNREPRESENTABLE_DECIMAL, ACTIVITY_RESPONSE_JSON)
        reasons = (UNREPRESENTABLE_PRICE + " 3.2: out of range", UNREPRESENTABLE_MAPPING,
                   ACTIVITY_RESPONSE_JSON + " row 1: 4.212e-7 " + UNREPRESENTABLE_DECIMAL)
        for proved in (False, True):
            for reason in reasons:
                status = "complete" if proved else "not_attempted"
                with self.subTest(proved=proved, reason=reason, identity=4):
                    # An identity-4 (acquisition-3) exclusion is named and then re-read under identity 5.
                    self.tearDown(); self.setUp()
                    self._prepare_incremental_fixture(two_file=True)
                    receipt = self._excluded_receipt(reason, version=3, aggregation_status=status)
                    result = self._run(exit_env={"STUB_IDENTITY_VERSION_1": "4", "STUB_EXCLUSIONS_1": json.dumps([receipt])})
                    self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                    self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", result.stdout)
                    lines = self._bootstrap_lines("cache-populate-activity-v2")
                    self.assertEqual(len(lines), 2)
                    self.assertIn("--fresh-generation 2", lines[1])
                    self.assertIn("[unrepresentable-row] 0x" + "a" * 40 + ": " + reason, result.stderr)
                with self.subTest(proved=proved, reason=reason, identity=5):
                    # Acquisition 4 keeps such rows as anomalies, so a remaining exclusion holds.
                    self.tearDown(); self.setUp()
                    self._prepare_incremental_fixture(two_file=True)
                    receipt = self._excluded_receipt(reason, aggregation_status=status)
                    result = self._run(exit_env={"STUB_EXCLUSIONS_1": json.dumps([receipt])})
                    self._assert_candidate_held(result, "0x" + "a" * 40 + ": " + reason)
                    self.assertNotIn("[unrepresentable-row]", result.stderr)

    def test_stale_initial_head_gets_one_top_up_then_prepares(self):
        fixed = self._prepare_incremental_fixture()
        before = fixed.read_bytes()
        result = self._run(exit_env={"STUB_ACTIVITY_AGE_1": "90000"})
        self.assertEqual(result.returncode, 2, result.stderr)
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", result.stdout)
        lines = self._bootstrap_lines("cache-populate-activity-v2")
        self.assertEqual(len(lines), 2)
        self.assertIn("--fresh-generation 1", lines[0])
        self.assertIn("--fresh-generation 2", lines[1])
        self.assertEqual(self._bootstrap_ops().count("market-scope"), 1, "a successor restarted the scope sweep")
        self.assertIn("--bulk-root", lines[0])
        self.assertIn(f"--fixed-db {fixed}", lines[0])
        self.assertIn("--prior", lines[0])
        self.assertNotIn("--bulk-root", lines[1])
        self.assertEqual(fixed.read_bytes(), before)
        self.assertTrue((self.root / "data/eval-results/rank_and_push.pending").is_file())

    def test_identity_four_head_admits_exactly_one_identity_five_successor(self):
        # A fresh identity-4 head, initial or top-up, gets one identity-5 successor and stops.
        for versions, generations in (({"STUB_IDENTITY_VERSION_1": "4"}, 2),
                                      ({"STUB_IDENTITY_VERSION_1": "4", "STUB_IDENTITY_VERSION_2": "4"}, 3)):
            with self.subTest(versions=versions):
                self.tearDown(); self.setUp()
                fixed = self._prepare_incremental_fixture()
                result = self._run(exit_env=versions)
                self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
                self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", result.stdout)
                lines = self._bootstrap_lines("cache-populate-activity-v2")
                self.assertEqual(len(lines), generations)
                for generation, line in enumerate(lines, 1):
                    self.assertIn(f"--fresh-generation {generation}", line)
                side = next(fixed.parent.glob("*.side.db"))
                with sqlite3.connect(side) as c:
                    raw, classifier = c.execute("SELECT fresh_collection_json, ranker_classifier_version "
                                                "FROM cache_v2_migration_state").fetchone()
                head = json.loads(raw)
                self.assertEqual((head["generation"], head["version"], classifier), (generations, 5, 7))

    def test_interrupted_top_up_resumes_recorded_head_and_stale_top_up_never_gets_third(self):
        self._prepare_incremental_fixture()
        first = self._run(exit_env={"STUB_ACTIVITY_AGE_1": "180000", "STUB_FAIL_ACTIVITY_GENERATION": "2"})
        self.assertEqual(first.returncode, 75, first.stderr)
        before = len(self._bootstrap_lines("cache-populate-activity-v2"))
        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stderr)
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout)
        self.assertEqual(len(self._bootstrap_lines("cache-populate-activity-v2")), before + 1)
        self.assertIn("--fresh-generation 2", self._bootstrap_lines("cache-populate-activity-v2")[-1])
        self.assertNotIn("--bulk-root", self._bootstrap_lines("cache-populate-activity-v2")[-1])

    def test_bulk_root_transient_exit_resumes_without_repeating_setup(self):
        fixed = self._prepare_incremental_fixture()
        before = fixed.read_bytes()
        first = self._run(exit_env={"STUB_FAIL_ACTIVITY_GENERATION": "1"})
        self.assertEqual(first.returncode, 75, first.stderr)
        side = next(fixed.parent.glob("*.side.db"))
        with sqlite3.connect(side) as c:
            self.assertEqual(c.execute("PRAGMA user_version").fetchone()[0], -2)
        pointer = self.root / "data/eval-results/rank_and_push.cycle"
        cycle = pointer.read_bytes()
        operations = self._bootstrap_ops()
        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stderr)
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout)
        self.assertEqual(pointer.read_bytes(), cycle)
        self.assertEqual(fixed.read_bytes(), before)
        self.assertEqual(self._foreground_ops(len(operations)), [
            "cache-populate-activity-v2", "cache-populate-payout-v2", "cache-finalize-v2",
            "cache-finalize-v2",
        ])
        self.assertEqual(self._bootstrap_ops()[len(operations):].count("market-scope"), 1)
        for line in self._bootstrap_lines("cache-populate-activity-v2"):
            self.assertIn("--bulk-root", line)
            self.assertIn("--fresh-generation 1", line)

    def test_interrupted_ordinary_root_with_rows_resumes_without_bulk_flag(self):
        fixed = self._prepare_incremental_fixture()
        first = self._run(exit_env={"STUB_FAIL_ACTIVITY_GENERATION": "1"})
        self.assertEqual(first.returncode, 75, first.stderr)
        side = next(fixed.parent.glob("*.side.db"))
        # Represent a pre-existing ordinary indexed root, with its frozen identity.
        with sqlite3.connect(side) as c:
            c.executescript("""PRAGMA user_version=2;
                CREATE UNIQUE INDEX idx_activity_groups_v2_source_trade_id ON activity_groups_v2(source_trade_id);
                INSERT INTO activity_groups_v2(source_trade_id, coverage_generation) VALUES ('ordinary', 1);""")
        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stderr)
        self.assertNotIn("--bulk-root", self._bootstrap_lines("cache-populate-activity-v2")[-1])

    def test_cutover_distinguishes_bulk_recovery_from_schema_mismatch(self):
        fixed = self._prepare_incremental_fixture()
        prepared = self._run()
        self.assertEqual(prepared.returncode, 2, prepared.stderr)
        out = self.root / (self.root / "data/eval-results/rank_and_push.cycle").read_text().strip()
        side = next(fixed.parent.glob("*.side.db"))
        prior = next(fixed.parent.glob("*.prior.db"))
        (self.root / "data/eval-results/rank_and_push.pending").unlink()
        for version, message in ((-2, "resume cache-populate-activity-v2 --bulk-root before cutover"),
                                 (1, "has schema 1, expected PRAGMA user_version=2")):
            with self.subTest(version=version):
                with sqlite3.connect(side) as c:
                    c.execute(f"PRAGMA user_version={version}")
                result = self._run("--db", str(side), "--out-dir", str(out),
                    "--skip-discovery", "--skip-backfill", "--skip-rank", "--skip-export",
                    "--cache-stage-record", str(out / "cache_stage_record.json"),
                    "--fixed-db", str(fixed), "--prior-cache-backup", str(prior))
                self.assertNotEqual(result.returncode, 0)
                self.assertIn(message, result.stderr)

    def test_activity_top_up_refreshes_an_older_payout_and_reuses_it_on_resume(self):
        """PASS: a top-up refreshes a payout older than its activity head, then
        plain resume reuses the newer walk and passes real publication freshness.
        FAIL: stale payout reuse, repeated collection or payout, changed fixed
        bytes, or missing retained cycle and prepared-request pointers."""
        import hashlib

        fixed = self._prepare_incremental_fixture(two_file=True)
        fixed_bytes = fixed.read_bytes()
        first = self._run(exit_env={"STUB_ACTIVITY_AGE_1": "120", "STUB_EXIT_cache_finalize_v2": "75"})
        self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
        self.assertEqual(len(self._bootstrap_lines("cache-populate-activity-v2")), 1)
        self.assertEqual(len(self._bootstrap_lines("cache-populate-payout-v2")), 1)
        pointer = self.root / "data/eval-results/rank_and_push.cycle"
        cycle_bytes = pointer.read_bytes()
        cycle = self.root / pointer.read_text().strip()
        request_path = cycle / "ranking_publish_request.json"
        pending = self.root / "data/eval-results/rank_and_push.pending"
        self.assertFalse(request_path.exists())
        self.assertFalse(pending.exists())
        side = next(fixed.parent.glob("*.side.db"))
        target = json.loads(side.with_suffix(".stage.json").read_text())["payout_generation"]
        with sqlite3.connect(side) as c:
            head = json.loads(c.execute("SELECT fresh_collection_json FROM cache_v2_migration_state").fetchone()[0])
            head["fixed_end_unix"] -= 90000
            content = {key: value for key, value in head.items() if key != "digest"}
            head["digest"] = hashlib.sha256(json.dumps(content, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode()).hexdigest()
            raw = json.dumps(head)
            c.execute("UPDATE cache_v2_migration_state SET fresh_collection_json=?", (raw,))
            c.execute("UPDATE activity_coverage_manifests_v2 SET reference_sha256=?, collection_identity_json=? WHERE generation=?",
                      (head["digest"], raw, head["generation"]))
            c.execute("UPDATE activity_groups_v2 SET source_time_unix=? WHERE coverage_generation=? AND activity_type='TRADE'",
                      (head["fixed_end_unix"], head["generation"]))
            c.execute("UPDATE clob_payout_coverage_manifests_v2 SET completed_at_unix=? WHERE generation=?",
                      (head["fixed_end_unix"] + 1, target))

        second = self._run(exit_env={"STUB_ACTIVITY_AGE_2": "0", "STUB_EXIT_cache_finalize_v2": "75"})
        self.assertEqual(second.returncode, 75, second.stderr + second.stdout)
        activity = self._bootstrap_lines("cache-populate-activity-v2")
        self.assertEqual(len(activity), 2)
        self.assertIn("--fresh-generation 2", activity[-1])
        self.assertEqual(len(self._bootstrap_lines("cache-populate-payout-v2")), 2,
                         "activity top-up reused the stale payout walk")
        self.assertFalse(request_path.exists())
        self.assertFalse(pending.exists())
        with sqlite3.connect(side) as c:
            top_up = json.loads(c.execute("SELECT fresh_collection_json FROM cache_v2_migration_state").fetchone()[0])
            payout = c.execute("SELECT generation, completed_at_unix FROM clob_payout_coverage_manifests_v2 ORDER BY generation DESC LIMIT 1").fetchone()
        self.assertEqual(top_up["generation"], 2)
        self.assertGreater(payout[0], target)
        self.assertGreaterEqual(payout[1], top_up["fixed_end_unix"])

        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stderr + resumed.stdout)
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout)
        self.assertEqual(len(self._bootstrap_lines("cache-populate-activity-v2")), 2)
        self.assertEqual(len(self._bootstrap_lines("cache-populate-payout-v2")), 2)
        self.assertIn("   [payout] completed walk at or after the activity head; reused", resumed.stdout)
        self.assertEqual(fixed.read_bytes(), fixed_bytes)
        self.assertEqual(pointer.read_bytes(), cycle_bytes)
        self.assertTrue(request_path.is_file())
        self.assertEqual(self.root / pending.read_text().strip(), request_path)
        self.assertNotIn("cache-activate", self._bootstrap_ops())
        # Keep the real publisher isolated from this suite's importable stubs.
        check = subprocess.run([sys.executable, "-c", """
import sys
sys.path.insert(0, sys.argv[1])
from push_ranking_to_supabase import filter_active_rows
side, end = sys.argv[2], int(sys.argv[3])
rows = [{"wallet": "0xabc"}]
assert filter_active_rows(rows, side, 72, 24, end + 60) == (rows, 0, {"0xabc": end})
""", str(WRAPPER.parent), str(side), str(top_up["fixed_end_unix"])], capture_output=True, text=True)
        self.assertEqual(check.returncode, 0, check.stderr)
        print("PASS: activity top-up refreshes an older payout, plain resume reuses it, and real publication freshness passes")

    def test_manually_completed_top_up_is_adopted_and_uses_exact_freshness_boundary(self):
        self._prepare_incremental_fixture()
        first = self._run(exit_env={"STUB_ACTIVITY_AGE_1": "180000", "STUB_FAIL_ACTIVITY_GENERATION": "2"})
        self.assertEqual(first.returncode, 75, first.stderr)
        cycle = self.root / (self.root / "data/eval-results/rank_and_push.cycle").read_text().strip()
        stage = json.loads((cycle / "cache_stage.json").read_text())
        side = Path(stage["side_path"])
        prior = Path(stage["prior_path"])
        manual = subprocess.run([str(self.root / "target/release/pe-bootstrap"), "cache-populate-activity-v2", "--db", str(side), "--fresh-generation", "2"], cwd=self.root, capture_output=True, text=True)
        self.assertEqual(manual.returncode, 0, manual.stderr)
        # Keep the real owner isolated from this suite's importable stub modules.
        check = subprocess.run([sys.executable, "-c", """
import hashlib, json, sqlite3, sys
from pathlib import Path
sys.path.insert(0, sys.argv[1])
from rank_cycle_manifest import candidate_targets
prior, side = map(Path, sys.argv[2:])
with sqlite3.connect(side) as connection:
    raw = connection.execute("SELECT fresh_collection_json FROM cache_v2_migration_state").fetchone()[0]
identity = json.loads(raw)
end = identity["fixed_end_unix"]
assert candidate_targets(prior, side, after_collection=True, now=end + 24 * 3600, max_staleness_hours=24)[0] == 2
try:
    candidate_targets(prior, side, after_collection=True, now=end + 24 * 3600 + 1, max_staleness_hours=24)
except ValueError as error:
    assert "top-up is stale" in str(error)
else:
    raise AssertionError("stale top-up accepted")
try:
    identity.update(generation=3, base_generation=2)
    identity.pop("digest")
    identity["digest"] = hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(",", ":")).encode()).hexdigest()
    with sqlite3.connect(side) as connection:
        connection.execute("UPDATE cache_v2_migration_state SET fresh_collection_json = ?", (json.dumps(identity),))
        connection.execute("UPDATE activity_coverage_manifests_v2 SET collection_identity_json = NULL WHERE generation = 2")
    try:
        candidate_targets(prior, side)
    except ValueError as error:
        assert "predecessor" in str(error)
    else:
        raise AssertionError("unrelated third head accepted")
finally:
    with sqlite3.connect(side) as connection:
        connection.execute("UPDATE cache_v2_migration_state SET fresh_collection_json = ?", (raw,))
        connection.execute("UPDATE activity_coverage_manifests_v2 SET collection_identity_json = ? WHERE generation = 2", (raw,))
""", str(WRAPPER.parent), str(prior), str(side)], capture_output=True, text=True)
        self.assertEqual(check.returncode, 0, check.stderr)
        before = len(self._bootstrap_lines("cache-populate-activity-v2"))
        resumed = self._run()
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout, resumed.stderr)
        self.assertEqual(len(self._bootstrap_lines("cache-populate-activity-v2")), before)

    def test_manually_completed_three_generation_chain_is_adopted(self):
        fixed = self._prepare_incremental_fixture(two_file=True)
        first = self._run(exit_env={"STUB_EXIT_cache_finalize_v2": "75"})
        self.assertEqual(first.returncode, 75, first.stderr)
        side = next(fixed.parent.glob("*.side.db"))
        for generation in (2, 3):
            manual = subprocess.run([str(self.root / "target/release/pe-bootstrap"), "cache-populate-activity-v2",
                                     "--db", str(side), "--fresh-generation", str(generation)],
                                    cwd=self.root, capture_output=True, text=True)
            self.assertEqual(manual.returncode, 0, manual.stderr)
        before = self._bootstrap_lines("cache-populate-activity-v2")
        resumed = self._run()
        self.assertEqual(resumed.returncode, 2, resumed.stdout + resumed.stderr)
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", resumed.stdout)
        self.assertEqual(self._bootstrap_lines("cache-populate-activity-v2"), before)

    def test_stale_completed_top_up_stops_before_ranking_on_every_restart(self):
        self._prepare_incremental_fixture()
        # Keep the print tail behind both old heads so this isolates the
        # unchanged maximum-age refusal, after completion obligations are clear.
        self._shift_clock("3 days ago")
        env = {"STUB_ACTIVITY_AGE_1": "180000", "STUB_ACTIVITY_AGE_2": "90000"}
        for _ in range(2):
            result = self._run(exit_env=env)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn("RANK_AND_PUSH_PREPARED_ONLY=", result.stdout)
            self.assertIn("top-up is stale", result.stderr)
        self.assertEqual(len(self._bootstrap_lines("cache-populate-activity-v2")), 2)
        self.assertFalse(any("--fresh-generation 3" in line for line in self._bootstrap_lines("cache-populate-activity-v2")))
        self.assertIsNone(self._log("rank.log"))
        self.assertFalse((self.root / "data/eval-results/rank_and_push.pending").exists())

    def test_durable_request_without_pointer_recovers_before_discovery_for_both_entries(self):
        fixed = self._prepare_incremental_fixture()
        prepared = self._run()
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", prepared.stdout, prepared.stderr)
        before = self._bootstrap_ops()
        fixed_bytes = fixed.read_bytes()
        pending = self.root / "data/eval-results/rank_and_push.pending"
        request = pending.read_text()
        for args in [(), ("--resume-pending",)]:
            pending.unlink()
            result = self._run(*args)
            self.assertEqual(result.returncode, 2, result.stderr)
            self.assertIn("RANK_AND_PUSH_RECOVERED_REQUEST=", result.stdout)
            self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", result.stdout)
            self.assertEqual(pending.read_text(), request)
            self.assertEqual(self._bootstrap_ops(), before)
            self.assertEqual(fixed.read_bytes(), fixed_bytes)

    def test_missing_pointer_recovery_publishes_and_runs_retention_for_both_entries(self):
        for args in [(), ("--resume-pending",)]:
            with self.subTest(args=args):
                self.tearDown(); self.setUp()
                fixed = self._prepare_incremental_fixture()
                older = self._seed_old_cache_copies(fixed.parent)
                prepared = self._run()
                self.assertEqual(prepared.returncode, 2, prepared.stderr)
                self._assert_cache_copies(older)
                pending = self.root / "data/eval-results/rank_and_push.pending"
                cycle = self.root / Path(pending.read_text().strip()).parent
                before = self._bootstrap_ops()
                pending.unlink()
                with (self.root / ".env").open("a") as handle:
                    handle.write("PE_RANK_SCHEMA_TWO_CUTOVER=1\n")
                result = self._run(*args)
                self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
                self.assertIn("RANK_AND_PUSH_RECOVERED_REQUEST=", result.stdout)
                self.assertEqual(self._bootstrap_ops()[len(before):], ["cache-activate"])
                self._assert_lane_record(cycle / "accepted_cycle_manifest.json")
                self.assertFalse(pending.exists())
                self.assertFalse((self.root / "data/eval-results/rank_and_push.cycle").exists())
                self.assertTrue(all(not path.exists() for path in older))
                self.assertIn("[cache-retention] deleted", result.stdout)
                self.assertFalse((fixed.parent / f"wallet_cache.{cycle.name}.prior.db").exists())

    def _seed_old_cache_copies(self, physical):
        copies = {}
        for role in ("prior", "side", "displaced"):
            for suffix in ("", "-wal", "-shm"):
                path = physical / f"wallet_cache.cron-20000101T000000Z.{role}.db{suffix}"
                copies[path] = f"old {role}{suffix}".encode()
                path.write_bytes(copies[path])
        spool = physical / "wallet_cache.cron-20000101T000000Z.side.db.projection-v3.jsonl"
        copies[spool] = b"committed projection\n"
        spool.write_bytes(copies[spool])
        return copies

    def _assert_cache_copies(self, copies):
        for path, content in copies.items():
            self.assertEqual(path.read_bytes(), content, str(path))

    def test_completed_cycle_retention_is_exact_and_repeatable(self):
        fixed = self._install_candidate_layout(schema=2)
        self._install_candidate_stub()
        older = self._seed_old_cache_copies(fixed.parent)
        kept = {}
        for name in ("wallet_cache.db.bak", "wallet_cache.cron-old.prior.db",
                     "wallet_cache.cron-20000101T000000Z.prior.db.pending",
                     "wallet_cache.cron-20000101T000000Z.prior.db-journal",
                     "wallet_cache.cron-20000101T000000Z.side.db.lock",
                     "wallet_cache..prior.db"):
            path = fixed.parent / name
            kept[path] = b"unrelated"
            path.write_bytes(kept[path])
        outside = self.root / "outside.db"
        outside.write_bytes(b"outside target")
        link = fixed.parent / "wallet_cache.cron-20000102T000000Z.prior.db"
        link.symlink_to(outside)
        alias = fixed.parent / "wallet_cache.cron-20000102T000000Z.side.db"
        # Link the installed inode after activation below: it must never be deleted.
        directory = fixed.parent / "wallet_cache.cron-20000102T000000Z.displaced.db"
        directory.mkdir()
        (directory / "keep").write_bytes(b"directory")

        first = self._run(exit_env={"STUB_PUSH_EXIT": "75"})
        self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
        self._assert_cache_copies(older)
        pending = self.root / "data/eval-results/rank_and_push.pending"
        pointer_bytes = pending.read_bytes()
        out = self.root / Path(pointer_bytes.decode().strip()).parent
        for role in ("prior", "side", "displaced"):
            for suffix in ("", "-wal", "-shm"):
                if role == "side" and not suffix:
                    continue  # Activation consumes the candidate main before retention.
                path = fixed.parent / f"wallet_cache.{out.name}.{role}.db{suffix}"
                if not path.exists():
                    path.write_bytes(b"current cycle")
                older[path] = path.read_bytes()
        spool = fixed.parent / f"wallet_cache.{out.name}.side.db.projection-v3.jsonl"
        spool.write_bytes(b"retained request projection\n")
        older[spool] = spool.read_bytes()
        self.assertTrue(spool.exists())
        resumed = self._run("--resume-pending")
        self.assertEqual(resumed.returncode, 0, resumed.stderr + resumed.stdout)
        self.assertTrue(all(not path.exists() for path in older))
        for path, content in older.items():
            self.assertIn(f"deleted {path} freed_size_bytes={len(content)}", resumed.stdout)
        self._assert_cache_copies(kept)
        self.assertTrue(link.is_symlink())
        self.assertEqual(outside.read_bytes(), b"outside target")
        self.assertEqual((directory / "keep").read_bytes(), b"directory")
        self.assertTrue(fixed.is_file())

        os.link(fixed, alias)
        # Replay the exact completed publication to exercise the cleanup tail twice.
        pending.write_bytes(pointer_bytes)
        repeated = self._run("--resume-pending")
        self.assertEqual(repeated.returncode, 0, repeated.stderr + repeated.stdout)
        self.assertIn("[cache-retention] nothing deleted", repeated.stdout)
        self.assertNotIn("[cache-retention] deleted", repeated.stdout)
        self.assertTrue(alias.samefile(fixed))
        self._assert_cache_copies(kept)
        self.assertEqual(outside.read_bytes(), b"outside target")

    def test_retention_holds_all_files_when_recovery_or_pause_records_remain(self):
        for guard in ("cycle", "pending", "pause", "pause_symlink"):
            with self.subTest(guard=guard):
                self.tearDown(); self.setUp()
                fixed = self._install_candidate_layout(schema=2)
                self._install_candidate_stub()
                older = self._seed_old_cache_copies(fixed.parent)
                env = {}
                if guard == "cycle":
                    env["STUB_REPLACE_CYCLE"] = "1"
                elif guard == "pending":
                    # Keep the injected exit under __main__: candidate-targets
                    # imports this module for the real publisher defaults.
                    # Simulate a newer pointer arriving during successful publication.
                    publisher = self.root / "strategies/copy-trade/ranking/push_ranking_to_supabase.py"
                    body = publisher.read_text().replace(
                        'raise SystemExit(int(os.environ.get("STUB_PUSH_EXIT", "0")))',
                        'Path("data/eval-results/rank_and_push.pending").write_text("changed\\n")\n'
                        '    raise SystemExit(0)',
                    )
                    publisher.write_text(body)
                else:
                    pause = self.root / "data/eval-results/.forge_pause.json"
                    if guard == "pause_symlink":
                        pause.symlink_to(self.root / "missing-pause-record")
                    else:
                        pause.write_text("malformed records hold retention too")
                result = self._run(exit_env=env)
                self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
                self.assertIn("[cache-retention] nothing deleted: recovery pointer or Forge pause record remains", result.stdout)
                self._assert_cache_copies(older)

    def test_paused_publication_retirement_resumes_before_next_cycle(self):
        for two_file, args in ((True, ()), (True, ("--resume-pending",)), (False, ())):
            with self.subTest(two_file=two_file, args=args):
                self.tearDown(); self.setUp()
                fixed = self._install_candidate_layout(schema=2)
                self._install_candidate_stub(two_file=two_file)
                pause = self.root / "data/eval-results/.forge_pause.json"
                pause.write_text("presence holds cleanup, including malformed records")
                published = self._run()
                self.assertEqual(published.returncode, 0, published.stderr + published.stdout)
                out = next((self.root / "data/eval-results").glob("cron-*"))
                request = json.loads((out / "ranking_publish_request.json").read_text())
                backup = Path(request["cache_activation"]["prior_cache_backup_path"])
                old_bytes = backup.read_bytes()
                installed = fixed.read_bytes()
                evidence = {path: path.read_bytes() for path in (
                    out / "ranking_publish_request.json", out / "accepted_cycle_manifest.json")}
                if two_file:
                    stage = fixed.parent / f"wallet_cache.{out.name}.side.stage.json"
                    evidence[stage] = stage.read_bytes()
                ops = self._bootstrap_ops()
                pushes = self._log("push.log")
                for name in ("rank_and_push.pending", "rank_and_push.cycle"):
                    self.assertFalse((out.parent / name).exists())

                held = self._run(*args)
                self.assertEqual(held.returncode, 0, held.stderr + held.stdout)
                self.assertIn("Forge pause record remains", held.stdout)
                self.assertEqual(backup.read_bytes(), old_bytes)
                self.assertEqual(self._bootstrap_ops(), ops)
                self.assertEqual(self._log("push.log"), pushes)
                pause.unlink()
                resumed = self._run(*args)
                self.assertEqual(resumed.returncode, 0, resumed.stderr + resumed.stdout)
                self.assertFalse(backup.exists())
                self._assert_cache_copies(evidence)
                if not args:
                    self.assertLess(resumed.stdout.index("[cache-retention] deleted"),
                                    resumed.stdout.index("RANK_AND_PUSH_CYCLE_CREATED="))
                    self.assertNotIn("RANK_AND_PUSH_UNCHANGED_DAILY_WATERMARK=1", resumed.stdout)
                    self.assertEqual(self._bootstrap_ops()[len(ops)], "cache-stage-v2")
                    self.assertEqual(len(list(out.parent.glob("cron-*"))), 2)
                    successor = next(path for path in out.parent.glob("cron-*") if path != out)
                    successor_request = json.loads((successor / "ranking_publish_request.json").read_text())
                    self.assertNotEqual(successor_request["publish_key"], request["publish_key"])
                    new_pushes = (self._log("push.log") or "")[len(pushes or ""):].splitlines()
                    self.assertTrue(new_pushes)
                    self.assertTrue(all(str((out / "ranking_publish_request.json").relative_to(self.root))
                                        not in line for line in new_pushes))
                else:
                    self.assertEqual(fixed.read_bytes(), installed)
                    self.assertEqual(self._bootstrap_ops(), ops)
                    self.assertEqual(self._log("push.log"), pushes, "cleanup republished the request")
                    self.assertEqual(len(list(out.parent.glob("cron-*"))), 1)

    def test_retirement_interruption_resumes_before_during_and_after_unlink(self):
        for seam in ("before_unlink", "during_unlinks", "before_sync", "after_sync"):
            for args in ((), ("--resume-pending",)):
                with self.subTest(seam=seam, args=args):
                    self.tearDown(); self.setUp()
                    fixed = self._install_candidate_layout(schema=2)
                    self._install_candidate_stub(two_file=True)
                    pause = self.root / "data/eval-results/.forge_pause.json"
                    pause.write_text("paused")
                    published = self._run()
                    self.assertEqual(published.returncode, 0, published.stderr + published.stdout)
                    out = next((self.root / "data/eval-results").glob("cron-*"))
                    backup = fixed.parent / f"wallet_cache.{out.name}.displaced.db"
                    sidecar = Path(str(backup) + "-wal")
                    sidecar.write_bytes(b"retained sidecar")
                    installed = fixed.read_bytes()
                    evidence = {path: path.read_bytes() for path in (
                        out / "ranking_publish_request.json", out / "accepted_cycle_manifest.json",
                        fixed.parent / f"wallet_cache.{out.name}.side.stage.json")}
                    pause.unlink()
                    manifest_script = self.root / "strategies/copy-trade/ranking/rank_cycle_manifest.py"
                    original = manifest_script.read_text()
                    sync_start = "    directory = os.open(fixed.parent, os.O_RDONLY | os.O_DIRECTORY)\n"
                    sync_end = "    if not deleted:\n"
                    if seam == "before_unlink":
                        broken = original.replace("        path.unlink()\n", "        raise SystemExit(75)\n        path.unlink()\n")
                    elif seam == "during_unlinks":
                        broken = original.replace("        path.unlink()\n", "        path.unlink()\n        raise SystemExit(75)\n")
                    elif seam == "before_sync":
                        broken = original.replace(sync_start, "    raise SystemExit(75)\n" + sync_start)
                    else:
                        broken = original.replace(sync_end, "    raise SystemExit(75)\n" + sync_end)
                    self.assertNotEqual(broken, original)
                    manifest_script.write_text(broken)
                    ops = self._bootstrap_ops()
                    pushes = self._log("push.log")
                    interrupted = self._run(*args)
                    self.assertEqual(interrupted.returncode, 75, interrupted.stderr + interrupted.stdout)
                    self.assertEqual(backup.exists(), seam == "before_unlink")
                    self.assertEqual(sidecar.exists(), seam in ("before_unlink", "during_unlinks"))
                    self._assert_cache_copies(evidence)

                    # Observe the real directory fsync on retry, including when
                    # the previous attempt unlinked every eligible file already.
                    manifest_script.write_text(original.replace(sync_end,
                        '    Path("retention_synced").write_text(str(fixed.parent))\n' + sync_end))
                    if not args:
                        time.sleep(1.05 - time.time() % 1)
                    resumed = self._run(*args)
                    self.assertEqual(resumed.returncode, 0, resumed.stderr + resumed.stdout)
                    self.assertEqual((self.root / "retention_synced").read_text(), str(fixed.parent))
                    self.assertFalse(backup.exists())
                    self.assertFalse(sidecar.exists())
                    self._assert_cache_copies(evidence)
                    if not args:
                        self.assertLess(resumed.stdout.index("[cache-retention]"),
                                        resumed.stdout.index("RANK_AND_PUSH_CYCLE_CREATED="))
                        self.assertEqual(self._bootstrap_ops()[len(ops)], "cache-stage-v2")
                        self.assertEqual(len(list(out.parent.glob("cron-*"))), 2)
                        successor = next(path for path in out.parent.glob("cron-*") if path != out)
                        retired_request = json.loads((out / "ranking_publish_request.json").read_text())
                        successor_request = json.loads((successor / "ranking_publish_request.json").read_text())
                        self.assertNotEqual(successor_request["publish_key"], retired_request["publish_key"])
                        new_pushes = (self._log("push.log") or "")[len(pushes or ""):].splitlines()
                        self.assertTrue(new_pushes)
                        self.assertTrue(all(str((out / "ranking_publish_request.json").relative_to(self.root))
                                            not in line for line in new_pushes))
                    else:
                        self.assertEqual(fixed.read_bytes(), installed)
                        self.assertEqual(self._bootstrap_ops(), ops)
                        self.assertEqual(self._log("push.log"), pushes)

    def test_pointerless_retirement_refuses_changed_request_or_staging_evidence(self):
        for artifact in ("request", "stage"):
            with self.subTest(artifact=artifact):
                self.tearDown(); self.setUp()
                fixed = self._install_candidate_layout(schema=2)
                self._install_candidate_stub(two_file=True)
                pause = self.root / "data/eval-results/.forge_pause.json"
                pause.write_text("paused")
                published = self._run()
                self.assertEqual(published.returncode, 0, published.stderr + published.stdout)
                out = next((self.root / "data/eval-results").glob("cron-*"))
                backup = fixed.parent / f"wallet_cache.{out.name}.displaced.db"
                preserved = {path: path.read_bytes() for path in (fixed, backup)}
                if artifact == "request":
                    path = out / "ranking_publish_request.json"
                    value = json.loads(path.read_text())
                    value["publish_key"] = "0" * 64
                else:
                    path = fixed.parent / f"wallet_cache.{out.name}.side.stage.json"
                    value = json.loads(path.read_text())
                    value["source_sha256"] = "0" * 64
                path.write_text(json.dumps(value))
                pause.unlink()
                ops = self._bootstrap_ops()
                refused = self._run()
                self.assertNotEqual(refused.returncode, 0)
                self._assert_cache_copies(preserved)
                self.assertEqual(self._bootstrap_ops(), ops)

    def test_initial_cutover_lane_stages_seals_collects_and_publishes_from_schema_one(self):
        """PASS: with the opt-in, a zero-argument schema-one cycle stages one candidate without a prior beside the physical file, seals the candidate once, collects
        generation 1 for the union, walks payout, finalizes twice, publishes and
        activates, then accepts a lane record. The next run starts generation 2.
        FAIL: any legacy refresh stage or a skipped second cycle."""
        fixed = self._install_candidate_layout(schema=1)
        self._install_candidate_stub(two_file=True)
        (self.root / ".env").write_text(
            "SUPABASE_URL=http://127.0.0.1:9\nSUPABASE_SECRET_KEY=test-secret\n"
            "PE_RANK_SCHEMA_TWO_CUTOVER=1\n"
        )
        result = self._run()
        self.assertEqual(result.returncode, 0, result.stderr + result.stdout)
        out = next((self.root / "data/eval-results").glob("cron-*"))
        cycle = out.name
        self.assertIn(f"RANK_AND_PUSH_CACHE_SIDE={self.root}/phys/wallet_cache.{cycle}.side.db", result.stdout)
        self.assertEqual(
            self._foreground_ops(),
            ["cache-stage-v2", "cache-migrate-v2", "winner-discovery", "activate-next",
             "cache-populate-activity-v2", "cache-populate-payout-v2", "cache-finalize-v2",
             "cache-finalize-v2", "cache-activate"],
        )
        self.assertEqual(self._bootstrap_ops().count("market-scope"), 1)
        self.assertNotIn("backfill", result.stdout)
        side = f"{self.root}/phys/wallet_cache.{cycle}.side.db"
        prior = self.root / "phys" / f"wallet_cache.{cycle}.prior.db"
        self.assertIn(f"--db {side} --fresh-generation 1", self._bootstrap_lines("cache-populate-activity-v2")[0])
        self.assertIn(
            f"--final-stage-record data/eval-results/{cycle}/cache_stage_record.json",
            self._bootstrap_lines("cache-activate")[0],
        )
        self.assertIn(f"--db {self.root}/phys/wallet_cache.db --prior {prior} --side {side}", self._bootstrap_lines("cache-stage-v2")[0])
        build = json.loads((out / "cache_build_manifest.json").read_text())
        self.assertEqual(build["backup_sha256"], json.loads(Path(side).with_suffix(".stage.json").read_text())["source_sha256"])
        self.assertFalse(Path(side).exists(), "activation must move the candidate onto the fixed path")
        self.assertFalse(prior.exists())
        self.assertFalse(Path(side.replace(".side.db", ".displaced.db")).exists())
        with sqlite3.connect(fixed) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 2)
        self._assert_lane_record(out / "accepted_cycle_manifest.json")
        self.assertTrue((out / "candidate_cycle_manifest.json").is_file())
        self.assertEqual(json.loads((out / "cycle_manifest.json").read_text())["cache_schema"], 1)
        self.assertIn("strategies/copy-trade/ranking/rank_cycle_manifest.py unchanged", self._log("python_invocations.log"),
                      "the one-time cutover keeps the unchanged-day gate")
        self.assertIn(f"--cycle-manifest-file data/eval-results/{cycle}/candidate_cycle_manifest.json", self._log("rerank.log"))
        self.assertFalse((self.root / "data/eval-results/rank_and_push.pending").exists())
        self.assertFalse((self.root / "data/eval-results/rank_and_push.cycle").exists())

        ops_before = self._bootstrap_ops()
        (self.root / ".env").write_text(
            "SUPABASE_URL=http://127.0.0.1:9\nSUPABASE_SECRET_KEY=test-secret\n"
        )
        time.sleep(1.05 - time.time() % 1)
        second = self._run()
        self.assertEqual(second.returncode, 0, second.stderr + second.stdout)
        self.assertNotIn("RANK_AND_PUSH_UNCHANGED_DAILY_WATERMARK=1", second.stdout)
        later_ops = self._bootstrap_ops()[len(ops_before):]
        self.assertEqual(
            self._foreground_ops(len(ops_before)),
            ["cache-stage-v2", "winner-discovery", "activate-next", "cache-populate-activity-v2",
             "cache-populate-payout-v2", "cache-finalize-v2", "cache-finalize-v2", "cache-activate"],
        )
        self.assertEqual(later_ops.count("market-scope"), 1)
        self.assertIn("--fresh-generation 2", self._bootstrap_lines("cache-populate-activity-v2")[-1])
        cycles = sorted((self.root / "data/eval-results").glob("cron-*"))
        self.assertEqual(len(cycles), 2)
        self.assertEqual(len(list((self.root / "phys").glob("wallet_cache.*.prior.db"))), 0)
        self.assertFalse(prior.exists(), "completed successor must retire the older rollback copy")
        self.assertEqual(list((self.root / "phys").glob("wallet_cache.*.side.db")), [])
        self._assert_lane_record(cycles[-1] / "cycle_manifest.json")
        self._assert_lane_record(cycles[-1] / "accepted_cycle_manifest.json")
        self.assertEqual(len((self._log("push.log") or "").splitlines()), 6)
        print("PASS: initial schema-one cutover retains its capture, then runs a second full cycle")

    def test_explicit_resume_pending_in_the_candidate_lane_writes_lane_record(self):
        """The request binds the physical fixed path; explicit recovery activates
        it and writes a scan-free accepted record. The next run starts a cycle."""
        fixed = self._install_candidate_layout(schema=2)
        self._install_candidate_stub()
        older = self._seed_old_cache_copies(fixed.parent)
        first = self._run(exit_env={"STUB_PUSH_EXIT": "75"})
        self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
        pending = self.root / "data/eval-results/rank_and_push.pending"
        self.assertTrue(pending.is_file())
        self._assert_cache_copies(older)
        self.assertNotIn("[cache-retention] deleted", first.stdout)
        out = Path(pending.read_text().strip()).parent
        request_bytes = (self.root / out / "ranking_publish_request.json").read_bytes()
        request = json.loads(request_bytes)
        self.assertEqual(request["cache_activation"]["fixed_path"], str(fixed))
        ops_before = self._bootstrap_ops()
        resumed = self._run("--resume-pending")
        self.assertEqual(resumed.returncode, 0, resumed.stderr + resumed.stdout)
        self.assertEqual(self._bootstrap_ops(), ops_before + ["cache-activate"])
        self.assertNotIn(f"capture --db {fixed}", self._log("python_invocations.log"))
        self._assert_lane_record(self.root / out / "accepted_cycle_manifest.json")
        self.assertFalse(pending.exists())
        self.assertTrue(all(not path.exists() for path in older))
        self.assertEqual((self.root / out / "ranking_publish_request.json").read_bytes(), request_bytes)
        time.sleep(1.05 - time.time() % 1)
        successor = self._run()
        self.assertEqual(successor.returncode, 0, successor.stderr + successor.stdout)
        self.assertIn("RANK_AND_PUSH_CYCLE_CREATED=", successor.stdout)
        self.assertNotIn("RANK_AND_PUSH_UNCHANGED_DAILY_WATERMARK=1", successor.stdout)
        print("PASS: explicit candidate-lane recovery writes a lane record")

    def test_recurring_lane_advances_generation_and_reuses_a_completed_payout_walk(self):
        """PASS: an installed schema-two cache selects the lane without the opt-in,
        requests generation prior+1, and after a transient finalization the retry
        reuses the same names, skips completed activity and the completed
        payout walk and publishes. FAIL: a migration, a new payout walk, another
        candidate, or a changed generation on retry."""
        fixed = self._install_candidate_layout(schema=2)
        self._install_candidate_stub()
        # The installed cache carries an interrupted payout walk: the prior fixes
        # the cycle's payout target to that generation, not to newest+1.
        with sqlite3.connect(fixed) as connection:
            connection.execute("INSERT INTO clob_payout_walk_state_v2 VALUES (1, 4)")
        first = self._run(exit_env={"STUB_EXIT_cache_finalize_v2": "75"})
        self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
        self.assertIn("[targets] activity generation 2; payout generation 4 (complete=0)", first.stdout)
        cycle = self.root / "data/eval-results/rank_and_push.cycle"
        self.assertTrue(cycle.is_file())
        out = Path(cycle.read_text().strip()).name
        self.assertEqual(
            self._foreground_ops(),
            ["cache-stage-v2", "winner-discovery", "activate-next",
             "cache-populate-activity-v2", "cache-populate-payout-v2", "cache-finalize-v2"],
        )
        self.assertIn("--fresh-generation 2", self._bootstrap_lines("cache-populate-activity-v2")[0])
        side = self.root / "phys" / f"wallet_cache.{out}.side.db"
        self.assertTrue(side.is_file())

        second = self._run()
        self.assertEqual(second.returncode, 0, second.stderr + second.stdout)
        self.assertIn("[cache-retention] deleted", second.stdout)
        self.assertIn(f"RANK_AND_PUSH_CYCLE_RESUME=data/eval-results/{out}", second.stdout)
        ops = self._bootstrap_ops()
        self.assertEqual(ops.count("cache-stage-v2"), 2)
        self.assertEqual(ops.count("cache-populate-payout-v2"), 1, "completed payout walk was restarted")
        self.assertEqual(ops.count("cache-populate-activity-v2"), 1, "completed activity was recollected")
        self.assertNotIn("cache-migrate-v2", ops)
        self.assertEqual({line.split()[4] for line in self._bootstrap_lines("cache-populate-activity-v2")}, {"2"})
        self.assertEqual(len(list((self.root / "phys").glob("wallet_cache.*.side.db"))), 0)
        self.assertEqual(len(list((self.root / "phys").glob("wallet_cache.*.prior.db"))), 0)
        self._assert_lane_record(self.root / "data/eval-results" / out / "accepted_cycle_manifest.json")
        self.assertIn("   [payout] completed walk at or after the activity head; reused", second.stdout)
        print("PASS: recurring lane resumes its own candidate and reuses the completed payout walk")

    def test_payout_retry_skips_discovery_once_the_activation_batch_is_recorded(self):
        """PASS: after a payout tempfail in the schema-two candidate lane, the retry
        reuses the run directory and activation batch, skips winner-discovery
        because the candidate records the batch, and still runs activate-next.
        FAIL: discovery runs again, activation is skipped, or the directory or
        batch changes."""
        self._install_candidate_layout(schema=2)
        self._install_candidate_stub()
        env = {"STUB_RECORD_ACTIVATION": "1", "STUB_EXIT_cache_populate_payout_v2": "75"}
        first = self._run(exit_env=env)
        self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
        pointer = self.root / "data/eval-results/rank_and_push.cycle"
        cycle = pointer.read_text()
        second = self._run(exit_env=env)
        self.assertEqual(second.returncode, 75, second.stderr + second.stdout)
        self.assertEqual(pointer.read_text(), cycle)
        ops = self._bootstrap_ops()
        self.assertEqual(ops.count("winner-discovery"), 1, "discovery reran for a recorded batch")
        self.assertEqual(ops.count("cache-populate-payout-v2"), 2)
        activations = self._bootstrap_lines("activate-next")
        self.assertEqual(len(activations), 2, "activate-next must still validate the cohort")
        batch = activations[0].split()[2]
        self.assertEqual(activations[1].split()[2], batch)
        self.assertIn(f"   [winner-discovery] skipped: activation batch {batch} already recorded",
                      second.stdout)
        print("PASS: a payout retry skips finished discovery and still validates the activation batch")

    def test_payout_retry_runs_discovery_without_a_recorded_batch_and_fails_closed_on_a_probe_error(self):
        """PASS: a retry whose candidate records no batch runs discovery again, and
        a batch probe that cannot read the candidate stops the cycle with exit 2
        before discovery or activation. FAIL: a silent skip, or the cycle
        continues past an unreadable probe."""
        fixed = self._install_candidate_layout(schema=2)
        self._install_candidate_stub()
        env = {"STUB_EXIT_cache_populate_payout_v2": "75"}
        first = self._run(exit_env=env)
        self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
        second = self._run(exit_env=env)
        self.assertEqual(second.returncode, 75, second.stderr + second.stdout)
        self.assertEqual(self._bootstrap_ops().count("winner-discovery"), 2)
        self.assertNotIn("[winner-discovery] skipped", second.stdout)
        side = next(fixed.parent.glob("wallet_cache.*.side.db"))
        with sqlite3.connect(side) as connection:
            connection.execute("CREATE TABLE wallet_activation_batches (unexpected TEXT)")
        connection.close()
        third = self._run(exit_env=env)
        self.assertEqual(third.returncode, 2, third.stderr + third.stdout)
        self.assertIn("FATAL: could not read activation batch", third.stderr)
        ops = self._bootstrap_ops()
        self.assertEqual(ops.count("winner-discovery"), 2)
        self.assertEqual(ops.count("activate-next"), 2)
        print("PASS: an unrecorded batch reruns discovery; an unreadable probe fails closed")

    def test_lane_is_frozen_with_the_cycle_across_opt_in_changes(self):
        """PASS: a cycle keeps the lane it was created with when the opt-in flips
        between attempts, in both directions. FAIL: an interrupted fresh cycle
        resumes as legacy refresh, or a retained legacy cycle switches lanes."""
        self._install_candidate_layout(schema=1)
        self._install_candidate_stub()
        env_path = self.root / ".env"
        base = "SUPABASE_URL=http://127.0.0.1:9\nSUPABASE_SECRET_KEY=test-secret\n"
        env_path.write_text(base + "PE_RANK_SCHEMA_TWO_CUTOVER=1\n")
        first = self._run(exit_env={"STUB_EXIT_cache_populate_activity_v2": "75"})
        self.assertEqual(first.returncode, 75, first.stderr + first.stdout)
        env_path.write_text(base)
        resumed = self._run()
        self.assertEqual(resumed.returncode, 0, resumed.stderr + resumed.stdout)
        ops = self._bootstrap_ops()
        self.assertNotIn("backfill", ops)
        self.assertEqual(ops.count("cache-populate-activity-v2"), 2)
        self.assertEqual(ops[-1], "cache-activate")

        # A retained schema-one cycle must keep its lane and refuse its retired refresh,
        # even after the operator enables the cutover opt-in.
        self.tearDown(); self.setUp()
        (self.root / ".env").write_text(base)
        legacy = self._run()
        self.assertEqual(legacy.returncode, 2, legacy.stderr)
        self.assertIn("legacy schema-one refresh retired", legacy.stderr)
        (self.root / ".env").write_text(base + "PE_RANK_SCHEMA_TWO_CUTOVER=1\n")
        finished = self._run()
        self.assertEqual(finished.returncode, 2, finished.stderr + finished.stdout)
        self.assertIn("legacy schema-one refresh retired", finished.stderr)
        self.assertIsNone(self._log("pe_bootstrap.log"))
        configuration = next(self.root.glob("data/eval-results/cron-*/cycle_configuration.json"))
        self.assertNotIn("cache_lane", configuration.read_text())
        print("PASS: the lane is a frozen cycle property")

    def _install_oracle_fixture(self, *, with_prints=False, conflicting_fee=False):
        from test_ranker_duck_parity import build_format_three_cache, fee_evidence, write_market_scope

        fixed = self._prepare_incremental_fixture()
        cycle = "20300317T174640Z" if with_prints else "20260206T000500Z"
        self._shift_clock("2030-03-17 17:46:40 UTC" if with_prints else "2026-02-06 00:05 UTC")
        installed = fixed.read_bytes()
        fixture = self.root / f"wallet_cache.cron-{cycle}.side.db"
        rows, entry, _ = build_format_three_cache(str(fixture), with_prints=with_prints)
        now = 1_900_000_000 if with_prints else entry + 12 * 3600 + 300
        if with_prints:
            ops = self.root / "strategies/copy-trade/ranking/_stub_cache_ops.py"
            ops.write_text(ops.read_text().replace("now = int(time.time())", f"now = {now}"))
            cycle_manifest = self.root / "strategies/copy-trade/ranking/rank_cycle_manifest.py"
            cycle_manifest.write_text(cycle_manifest.read_text().replace(
                "max_staleness_hours=args.max_staleness_hours,",
                f"now={now}, max_staleness_hours=args.max_staleness_hours,"))
        with sqlite3.connect(fixture) as con:
            con.execute("ATTACH DATABASE ? AS installed", (str(fixed),))
            con.execute("CREATE TABLE meta AS SELECT * FROM installed.meta")
            con.execute("UPDATE clob_payout_evidence_v2 SET fetched_at_unix=?", (now,))
            con.execute("UPDATE clob_payout_coverage_manifests_v2 SET completed_at_unix=?", (now,))
        conditions = sorted({row["condition_id"] for row in rows})
        fees = {condition: (fee_evidence(.05, "crypto_btc_5m_15m_fees") if index % 2 else fee_evidence())
                for index, condition in enumerate(conditions)} if with_prints else None
        if conflicting_fee:
            fees[conditions[0]] = None
        scope = write_market_scope(self.root / "scope.json", conditions, completed_at=now, fees=fees)

        # The bootstrap fake supplies the finalized candidate and scope. Both ranking
        # passes, the export checks and publication preparation use production Python.
        boot = self.root / "target/release/pe-bootstrap"
        # The finalized projection fixture has an independent collection generation.
        # Preserve the stub's real staged chain for the retry's candidate-target checks.
        restore_collection = save_collection = ""
        if conflicting_fee:
            restore_collection = (
                'if [[ "$1" == "cache-stage-v2" && -f oracle-collected.db ]]; then\n'
                '  cp oracle-collected.db "$7" || exit $?\n'
                'fi\n'
            )
            save_collection = '  cp "$3" oracle-collected.db || exit $?\n'
        boot.write_text(boot.read_text().replace(
            'case "$1" in cache-stage-v2',
            restore_collection +
            f'if [[ "$1" == "market-scope" ]]; then cp {shlex.quote(scope)} "$3"; exit $?; fi\n'
            'if [[ "$1" == "cache-finalize-v2" ]]; then\n'
            '  if [[ " $* " == *" --ready-file "* ]]; then\n'
            f'    exec {shlex.quote(sys.executable)} strategies/copy-trade/ranking/_stub_stage2_ready.py "$@"\n'
            '  fi\n' + save_collection +
            f'  cp {shlex.quote(str(fixture))} "$3" || exit $?\n'
            f'  exec cp {shlex.quote(str(fixture) + ".projection-v3.jsonl")} "$3.projection-v3.jsonl"\n'
            'fi\n'
            'case "$1" in cache-stage-v2',
        ))
        scripts = self.root / "strategies/copy-trade/ranking"
        for name in ("export_trades_parquet.py", "rank_72hr_buyandhold.py",
                     "ranker_duck.py", "latency_shift_rerank.py"):
            shutil.copy(WRAPPER.parent / name, scripts / name)
        rerank = scripts / "latency_shift_rerank.py"
        rerank.rename(scripts / "real_rerank.py")
        rerank.write_text("""
import os
from pathlib import Path
from real_rerank import ORACLE_VERSION, main
if __name__ == "__main__":
    if os.environ.get("STUB_DAMAGE_EXPORT"):
        with (Path(os.environ["PE_RANKER_PARQUET_DIR"]) / "projection.parquet").open("ab") as export:
            export.write(b"changed after pass one")
    raise SystemExit(main())
""")
        (scripts / "push_ranking_to_supabase.py").write_text(f"""
import json
import os
import sys
from pathlib import Path
import publisher_contract as pub

published = Path("published.json")

def fake_request(method, url, key, **kwargs):
    with open("transport.log", "a") as log:
        log.write(f"{{method}} {{url}}\\n")
    if method == "POST" and "/rpc/publish_ranking_batch_v2" in url:
        published.write_text(json.dumps(kwargs["body"]))
        return 200, 9
    if method == "GET" and "/latest_ranking?" in url:
        return 200, [{{"batch_id": 9}}]
    if method == "GET" and "/ranking_entries?" in url and "batch_id=eq.9" in url:
        return 200, [dict(batch_id=9, **row) for row in json.loads(published.read_text())["p_entries"]]
    if method == "GET" and "ranking_batches?select=config_hash&batch_id=eq.9" in url:
        return 200, [{{"config_hash": json.loads(published.read_text())["p_batch"]["config_hash"]}}]
    if method == "GET" and "ranking_batches?select=batch_id" in url:
        return 200, []
    raise AssertionError(f"unexpected request {{method}} {{url}}")

build_parser = pub.build_parser
load_publish_request = pub.load_publish_request
save_pending_pointer = pub.save_pending_pointer
if __name__ == "__main__":
    if os.environ.get("STUB_SWAP_SCOPE") and "--prepare-only" in sys.argv:
        path = Path(sys.argv[sys.argv.index("--market-scope") + 1])
        value = json.loads(path.read_text())
        value["fee_schedules_by_condition"][{conditions[0]!r}] = {fee_evidence(.05, "crypto_btc_5m_15m_fees")!r}
        path.write_text(json.dumps(value))
    pub.time.time = lambda: {now}
    pub._request_once = fake_request
    raise SystemExit(pub.main())
""")
        return fixed, installed

    def _prepare_oracle_request(self, fixed, installed):
        result = self._run()
        self.assertEqual(result.returncode, 2, result.stdout + result.stderr)
        pending = self.root / "data/eval-results/rank_and_push.pending"
        self.assertTrue(pending.is_file(), result.stdout + result.stderr)
        request_path = pending.read_text().strip()
        self.assertIn(f"RANK_AND_PUSH_PREPARED_ONLY={request_path}", result.stdout.splitlines())
        request = json.loads((self.root / request_path).read_bytes())
        self.assertTrue(request["entries"])
        out = (self.root / request_path).parent
        manifest_bytes = (out / "oracle_manifest.json").read_bytes().rstrip(b"\n")
        manifest = json.loads(manifest_bytes)
        self.assertEqual(manifest["oracle_version"], 10)
        self.assertEqual(manifest["versions"]["ranker"], 10)
        self.assertEqual(request["batch"]["config_hash"], hashlib.sha256(manifest_bytes).hexdigest())
        self.assertIsNone(self._log("transport.log"))
        self.assertFalse((out / "before_ranking.json").exists())
        self.assertFalse((out / "before_after_diff.json").exists())
        self.assertNotIn("before_ranking_sha256", manifest["inputs"])
        self.assertNotIn("before_after_diff_sha256", manifest["outputs"])
        self.assertEqual(fixed.read_bytes(), installed)
        return out, request, manifest, result

    def test_forge_wrapper_omits_automatic_comparison(self):
        self._prepare_oracle_request(*self._install_oracle_fixture())
        print("PASS: forge_wrapper_omits_automatic_comparison")

    def test_oracle_v10_fee_refusal_retries_the_same_cycle(self):
        fixed, installed = self._install_oracle_fixture(with_prints=True, conflicting_fee=True)
        (self.root / ".env").write_text(
            "SUPABASE_URL=http://127.0.0.1:9\nSUPABASE_SECRET_KEY=test-secret\n"
            "PE_RANK_SCHEMA_TWO_CUTOVER=1\n"
        )
        installed_hash = hashlib.sha256(installed).hexdigest()
        published = self.root / "published.json"
        pinned = WRAPPER.parent.parent / "crates/service/tests/fixtures/oracle_v9_pinned_batch.json"
        accepted = pinned.read_bytes()
        published.write_bytes(accepted)
        results = self.root / "data/eval-results"
        cycle_pointer = results / "rank_and_push.cycle"
        attempts = []
        for transition in ("CREATED", "RESUME"):
            result = self._run()
            log = result.stdout + result.stderr
            self.assertEqual(result.returncode, 1, log)
            cycle = cycle_pointer.read_text().strip()
            out = self.root / cycle
            scope_sha = hashlib.sha256((out / "market_scope.json").read_bytes()).hexdigest()
            self.assertIn(f"RANK_AND_PUSH_RUN_DIR={cycle}", result.stdout)
            self.assertIn(f"RANK_AND_PUSH_CYCLE_{transition}={cycle}", result.stdout.splitlines())
            if transition == "RESUME":
                self.assertNotIn("RANK_AND_PUSH_CYCLE_CREATED", result.stdout)
            lines = log.splitlines()
            censuses = [line for line in lines if "fee coverage: " in line]
            refusals = [line for line in lines if "fee coverage refused: " in line]
            self.assertEqual(len(censuses), 1, log)
            self.assertEqual(len(refusals), 1, log)
            census, refusal = censuses[0], refusals[0]
            self.assertIn(f"fee coverage: cycle={out.name} ", census)
            self.assertIn(f"scope_sha256={scope_sha} required=20 resolved=19 missing=0 conflicting=1 unsupported=0",
                          census)
            self.assertIn(f"fee coverage refused: cycle={out.name} ", refusal)
            self.assertIn("reason=conflicting: fee observations disagree", refusal)
            self.assertLess(lines.index(census), lines.index(refusal))
            attempts.append((cycle, scope_sha, refusal.split("fee coverage refused: ", 1)[1]))
            for filename in ("latency_shift_ranked.csv", "latency_shift_basket.txt", "oracle_outcomes.csv",
                             "oracle_manifest.json", "before_after_diff.json", "ranking_publish_request.json",
                             "accepted_cycle_manifest.json"):
                self.assertFalse((out / filename).exists(), filename)
            self.assertFalse((results / "rank_and_push.pending").exists())
            self.assertNotIn("cache-activate", self._bootstrap_ops())
            self.assertIsNone(self._log("transport.log"))
            self.assertEqual(hashlib.sha256(fixed.read_bytes()).hexdigest(), installed_hash)
            self.assertEqual(published.read_bytes(), accepted)
        self.assertEqual(attempts[0], attempts[1])
        self.assertEqual(len(self._bootstrap_lines("market-scope")), 2)

    def test_oracle_v9_export_to_publish_request(self):
        for mode, reason in (("STUB_DAMAGE_EXPORT", "Parquet hash mismatch"),
                             ("STUB_SWAP_SCOPE", "market scope SHA-256 differs")):
            with self.subTest(mode=mode):
                fixed, installed = self._install_oracle_fixture(with_prints=True)
                refused = self._run(exit_env={mode: "1"})
                self.assertEqual(refused.returncode, 1, refused.stdout + refused.stderr)
                self.assertIn(reason, refused.stderr + refused.stdout)
                self.assertFalse(list(self.root.glob("data/eval-results/cron-*/ranking_publish_request.json")))
                self.assertFalse((self.root / "data/eval-results/rank_and_push.pending").exists())
                self.assertIsNone(self._log("transport.log"))
                self.assertEqual(fixed.read_bytes(), installed)
            self.tearDown()
            self.setUp()

        out, request, manifest, prepared = self._prepare_oracle_request(*self._install_oracle_fixture(with_prints=True))
        scope = out / "market_scope.json"
        scope_sha = hashlib.sha256(scope.read_bytes()).hexdigest()
        self.assertEqual(manifest["inputs"]["market_scope_sha256"], scope_sha)
        self.assertEqual(manifest["floor_tstat"], 3.0)
        self.assertEqual(manifest["fee_rate_counts"], {"0.010": 10, "0.050": 10})
        census, = [line for line in prepared.stdout.splitlines() if "fee coverage: " in line]
        self.assertIn(f"scope_sha256={scope_sha} required=20 resolved=20 missing=0 conflicting=0 unsupported=0",
                      census)
        with (out / "latency_shift_ranked.csv").open(newline="") as file:
            survivor = next(row for row in csv.DictReader(file) if row["wallet"] == "0x" + "a" * 40)
        self.assertEqual(survivor["maker_share"], "0.0")
        dispositions = (out / "oracle_outcomes.csv").read_text().splitlines()[1:]
        self.assertEqual(sum(manifest["fee_rate_counts"].values()),
                         sum(row.endswith(",repriced") for row in dispositions))
        saved = out / "ranking_publish_request.json"
        before = saved.read_bytes()
        for path in (scope, out / "oracle_manifest.json", out / "latency_shift_ranked.csv"):
            path.unlink()
        with (self.root / ".env").open("a") as env:
            env.write("PE_RANK_SCHEMA_TWO_CUTOVER=1\n")
        resumed = self._run("--resume-pending")
        self.assertEqual(resumed.returncode, 0, resumed.stdout + resumed.stderr)
        self.assertIn("config_hash round-trip verified", resumed.stdout)
        self.assertEqual(saved.read_bytes(), before)
        published = json.loads((self.root / "published.json").read_text())
        self.assertEqual(published["p_batch"], request["batch"])
        self.assertEqual(published["p_entries"], request["entries"])
        self.assertEqual(published["p_publish_key"], request["publish_key"])
        service_fixture = WRAPPER.parent.parent / "crates/service/tests/fixtures/oracle_v9_pinned_batch.json"
        self.assertEqual(json.loads(service_fixture.read_text()),
                         {"batch_id": 9, "entries": [dict(batch_id=9, **row) for row in published["p_entries"]]})

    def test_prepare_boundary_stops_before_activation_and_recovery_publishes_the_exact_request(self):
        """PASS: with PE_RANK_SCHEMA_TWO_CUTOVER=prepare the lane stops after
        exact request preparation with the pending pointer retained and the
        installed cache untouched; the next zero-argument run resumes that
        request (activate, publish), writes an accepted lane record, clears the
        pointers, and a further zero-argument run starts a successor cycle.
        FAIL: activation before the boundary, recollection on recovery, or a
        missing successor cycle after recovery."""
        fixed = self._install_candidate_layout(schema=1)
        self._install_candidate_stub()
        older = self._seed_old_cache_copies(fixed.parent)
        (self.root / ".env").write_text(
            "SUPABASE_URL=http://127.0.0.1:9\nSUPABASE_SECRET_KEY=test-secret\n"
            "PE_RANK_SCHEMA_TWO_CUTOVER=prepare\n"
        )
        first = self._run()
        self.assertEqual(first.returncode, 2, first.stderr + first.stdout)
        self.assertIn("RANK_AND_PUSH_PREPARED_ONLY=", first.stdout)
        pending = self.root / "data/eval-results/rank_and_push.pending"
        self.assertTrue(pending.is_file())
        self._assert_cache_copies(older)
        self.assertNotIn("[cache-retention] deleted", first.stdout)
        self.assertNotIn("cache-activate", self._bootstrap_ops())
        with sqlite3.connect(fixed) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 1)
        out = Path(pending.read_text().strip()).parent
        self.assertFalse((self.root / out / "accepted_cycle_manifest.json").exists())
        request_bytes = (self.root / out / "ranking_publish_request.json").read_bytes()
        ops_before = self._bootstrap_ops()

        # While the value stays `prepare`, neither recovery entry may activate.
        for args in ((), ("--resume-pending",)):
            held = self._run(*args)
            self.assertEqual(held.returncode, 2, held.stderr + held.stdout)
            self.assertIn("holds the prepared request", held.stderr)
            self.assertEqual(self._bootstrap_ops(), ops_before)
            self.assertTrue(pending.is_file())
            self._assert_cache_copies(older)
            self.assertEqual((self.root / out / "ranking_publish_request.json").read_bytes(), request_bytes)
        with sqlite3.connect(fixed) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 1)

        (self.root / ".env").write_text(
            "SUPABASE_URL=http://127.0.0.1:9\nSUPABASE_SECRET_KEY=test-secret\n"
            "PE_RANK_SCHEMA_TWO_CUTOVER=1\n"
        )
        recovered = self._run()
        self.assertEqual(recovered.returncode, 0, recovered.stderr + recovered.stdout)
        self.assertIn("RANK_AND_PUSH_AUTO_RESUME_PENDING=", recovered.stdout)
        self.assertEqual(self._bootstrap_ops(), ops_before + ["cache-activate"])
        self.assertIn("--resume-request", (self._log("push.log") or "").splitlines()[-1])
        with sqlite3.connect(fixed) as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 2)
        self._assert_lane_record(self.root / out / "accepted_cycle_manifest.json")
        self.assertFalse(pending.exists())
        self.assertTrue(all(not path.exists() for path in older))
        self.assertEqual((self.root / out / "ranking_publish_request.json").read_bytes(), request_bytes)
        self.assertFalse((self.root / "data/eval-results/rank_and_push.cycle").exists())

        time.sleep(1.05 - time.time() % 1)
        third = self._run()
        self.assertEqual(third.returncode, 0, third.stderr + third.stdout)
        self.assertIn("RANK_AND_PUSH_CYCLE_CREATED=", third.stdout)
        self.assertNotIn("RANK_AND_PUSH_UNCHANGED_DAILY_WATERMARK=1", third.stdout)
        print("PASS: prepare boundary, exact recovery, accepted record and successor cycle")

    def test_explicit_resume_pending_captures_accepted_lane_before_the_next_cycle(self):
        """The fresh lane's explicit --resume-pending entry also records the
        accepted watermark so the next same-day run does not repeat the whole
        refresh."""
        self._fresh_fixture()
        first = self._run(exit_env={"STUB_PUSH_EXIT": "75"})
        self.assertEqual(first.returncode, 75, first.stderr)
        out = next((self.root / "data/eval-results").glob("cron-*"))
        self.assertFalse((out / "accepted_cycle_manifest.json").exists())
        resumed = self._run("--resume-pending")
        self.assertEqual(resumed.returncode, 0, resumed.stderr + resumed.stdout)
        self.assertTrue((out / "accepted_cycle_manifest.json").is_file())
        ops_before = self._bootstrap_ops()
        third = self._run()
        self.assertEqual(third.returncode, 0, third.stderr + third.stdout)
        self.assertIn("RANK_AND_PUSH_CYCLE_CREATED=", third.stdout)
        self.assertGreater(len(self._bootstrap_ops()), len(ops_before))
        print("PASS: explicit pending recovery captures the accepted cycle")


    def test_lane_preflight_refuses_missing_physical_aliases_before_staging(self):
        self._install_candidate_layout(schema=2)
        self._install_candidate_stub()
        (self.root / "phys" / "eval-results").unlink()
        result = self._run()
        self.assertEqual(result.returncode, 2, result.stderr + result.stdout)
        self.assertIn("must resolve to data/eval-results", result.stderr)
        self.assertIsNone(self._log("pe_bootstrap.log"))
        self.assertEqual(list((self.root / "phys").glob("wallet_cache.*.db")), [])


class QuarantineEntryPointsTest(unittest.TestCase):
    """Exercise production ranking or publication entry points behind the wrapper and supervisor.

    Each case selects its real entry point and stubs the other stages, transport and clock.
    The wrapper owns the disposition, pointers and current-state queries.
    """
    setUp = RankAndPushScenario.setUp
    tearDown = RankAndPushScenario.tearDown
    _run = RankAndPushScenario._run
    _log = RankAndPushScenario._log
    _write_python_shim = RankAndPushScenario._write_python_shim
    NOW = 1_775_001_600

    def prepare(self, case, *, marked=True, active=True, transition=None):
        from test_rank_72hr_consolidated import build_core_cache, WA, WB
        self.wa, self.wb = WA, WB
        scripts = self.root / "strategies/copy-trade/ranking"
        for name in ("ranker_decay.py", "ranker_duck.py", "partial_backfill_wallets.py"):
            shutil.copy(WRAPPER.parent / name, scripts / name)
        db = self.root / "data/wallet_cache.db"
        db.unlink()
        build_core_cache(str(db))
        with sqlite3.connect(db) as con:
            con.executescript("PRAGMA user_version=1;"
                "ALTER TABLE market_resolutions ADD COLUMN fetched_at_unix INTEGER;"
                "CREATE TABLE source_cursor(key TEXT, value TEXT, updated_at INTEGER);"
                "CREATE TABLE wallets(wallet_hex TEXT PRIMARY KEY, is_active INTEGER, is_infra INTEGER, backfill_partial INTEGER, last_polymarket_fetch_at INTEGER);"
                "CREATE VIEW active_tradeable_wallets AS SELECT * FROM wallets WHERE is_active=1 AND is_infra=0;")
            con.execute("UPDATE market_resolutions SET fetched_at_unix=?", (self.NOW,))
            con.execute("INSERT INTO source_cursor VALUES ('clob_closed','',?)", (self.NOW,))
            con.executemany("INSERT INTO wallets VALUES (?,?,0,?,?)",
                            [(WA, int(active), int(marked), self.NOW), (WB, 1, int(case == "all"), self.NOW)])
            if case == "all" and not marked:
                con.execute("UPDATE wallets SET backfill_partial=0")
                con.execute("DELETE FROM trades")
            if case in ("publish_empty", "publish_stale", "publish_partial", "integrity"):
                con.execute("UPDATE trades SET timestamp_unix=? WHERE wallet_hex=?", (self.NOW-4*86400, WB))
                con.execute("UPDATE trades SET timestamp_unix=? WHERE wallet_hex=?", (self.NOW-3600, WA))
                if case == "publish_empty" and not marked:
                    con.execute("UPDATE trades SET timestamp_unix=?", (self.NOW-4*86400,))
                    con.execute("INSERT INTO trades VALUES (?,?,?,?,?,?,?,?)",
                                ("0x"+"f"*40,"buy","fresh",0,"0.5",1,self.NOW,"fresh"))
                if case == "publish_stale":
                    con.execute("UPDATE trades SET timestamp_unix=? WHERE wallet_hex=?",(self.NOW-30*3600,WA))
                    con.execute("UPDATE trades SET timestamp_unix=? WHERE wallet_hex=?",(self.NOW-25*3600,WB))
                if case in ("publish_partial", "integrity"):
                    con.execute("UPDATE trades SET timestamp_unix=? WHERE wallet_hex=?", (self.NOW-3600,WB))
        # The refresh fake logs the same active/non-infra due predicate and changes
        # state AFTER capture, proving the guard never consults the frozen set.
        refresh = scripts / "fixture_refresh.py"
        refresh.write_text(f'''
import json, sqlite3
from pathlib import Path
con=sqlite3.connect("data/wallet_cache.db")
transition={transition!r}
if transition == "partial":
    con.execute("UPDATE wallets SET backfill_partial=1")
elif transition == "recovered_empty":
    con.execute("UPDATE wallets SET backfill_partial=0")
    con.execute("DELETE FROM trades")
con.commit()
due=[r[0] for r in con.execute("SELECT wallet_hex FROM active_tradeable_wallets WHERE backfill_partial=1 OR last_polymarket_fetch_at IS NULL OR last_polymarket_fetch_at < ?", ({self.NOW}-86400,))]
with open("due.log","a") as f: f.write(json.dumps(due)+"\\n")
count=len(Path("due.log").read_text().splitlines())
if Path("stop_after_two").exists() and count >= 2:
    Path("data/eval-results/rank_and_push.loop").write_text("stop\\n")
''')
        boot = self.root / "target/release/pe-bootstrap"
        from test_ranker_duck_parity import all_markets_scope
        scope = all_markets_scope(str(db), self.root / "fixture_scope.json")
        boot.write_text(boot.read_text().replace('sub="$1"',
            f'if [[ "$1" == "backfill" ]]; then {shlex.quote(sys.executable)} strategies/copy-trade/ranking/fixture_refresh.py; fi\n'
            f'if [[ "$1" == "market-scope" ]]; then cp {shlex.quote(scope)} "$3"; fi\nsub="$1"'))
        if case.startswith("publish") or case == "integrity":
            # Keep the upstream ranking fakes; publication preparation below is real.
            publisher = scripts / "push_ranking_to_supabase.py"
            shutil.copy(WRAPPER.parent / "push_ranking_to_supabase.py", scripts / "real_publisher.py")
            # Input fixture is installed before the real prepare function runs.
            publisher.write_text(f'''
import csv, json, hashlib, sys
import os
from pathlib import Path
import real_publisher as pub
pub.time.time=lambda: {self.NOW}
args=sys.argv[1:]
if "--ranked-csv" in args:
    path=Path(args[args.index("--ranked-csv")+1])
    path.write_text("wallet,survives,tstat_net_ls,hit_rate,n_filled\\n{WA},True,4,0.8,40\\n{WB},True,3,0.8,40\\n")
    if "--manifest-file" in args:
        manifest=Path(args[args.index("--manifest-file")+1])
        manifest.write_text(json.dumps({{"oracle_version":8,"market_scope":{{"recurrence":"15m","count":1,"digest":"d"*64,"end_date_min_unix":0,"completed_at_unix":1}},"inputs":{{"market_scope_sha256":"e"*64}},"price_band":{{"minimum_inclusive":0.15,"maximum_exclusive":0.85}},"scheduled_horizon":{{"minimum_secs":10,"maximum_secs_exclusive":172800}},"latency_shift_secs":2.0,"outputs":{{"latency_shift_ranked_sha256":hashlib.sha256(path.read_bytes()).hexdigest()}}}}))
        if os.environ.get("STUB_REPUSH_ORACLE9"):
            value=json.loads(manifest.read_text())
            scope=Path(args[args.index("--market-scope")+1])
            assert scope.resolve()==(path.parent/"market_scope.json").resolve()
            value["oracle_version"]=9
            value["inputs"]["market_scope_sha256"]=os.environ["STUB_REPUSH_ORACLE9"]
            manifest.write_text(json.dumps(value))
entries=[]
config_hash=None
def transport(method,url,key,body=None,**kwargs):
    global entries,config_hash
    with open("transport.log","a") as f: f.write(method+" "+url+"\\n")
    if method=="POST":
        entries=body["p_entries"];config_hash=body["p_batch"]["config_hash"]
        return 200,1
    if "ranking_entries" in url or "latest_ranking" in url:
        return 200,[dict(batch_id=1,rank=r["rank"],survives=r["survives"]) for r in entries]
    if "select=config_hash" in url:
        return 200,[{{"config_hash":"wrong" if {case!r}=="integrity" else config_hash}}]
    return 200,[]
pub._req=transport
real_filter=pub.filter_active_rows
def with_finalized_context(*a,**kw):
    result=real_filter(*a,**kw)
    history=kw.get("publication_history")
    if history is not None:
        history.update(classifier_version=6,neg_risk_group_ids=[],wallets={{wallet:{{"history_through_unix":{self.NOW},"scope_drops":[]}} for wallet in result[2]}})
    return result
pub.filter_active_rows=with_finalized_context
raise SystemExit(pub.main())
''')
        elif case == "pass2":
            shutil.copy(WRAPPER.parent / "latency_shift_rerank.py", scripts / "latency_shift_rerank.py")
            # The ranked CSV contains one ineligible wallet, leaving pass two with no candidates.
            ranker = scripts / "rank_72hr_buyandhold.py"
            ranker.write_text(ranker.read_text().replace('wallet\\n0xabc\\n', 'wallet,eligible,tstat_net,mean_net\\n'+WB+',False,0,-1\\n'))
        else:
            shutil.copy(WRAPPER.parent / "rank_72hr_buyandhold.py", scripts / "real_ranker.py")
            floor = "999" if case == "floor" else "0.1"
            min_trl = "99" if case == "eligible" else "0"
            (scripts / "rank_72hr_buyandhold.py").write_text(f'''
import sys
import real_ranker
sys.argv += ["--win-start","2026-01-01","--win-end","2026-04-01","--as-of","2026-04-01","--min-trl",{min_trl!r},"--floor-tstat",{floor!r},"--min-avg-per-month","0","--min-active-months","0"]
raise SystemExit(real_ranker.main())
''')
        return db

    def assert_unprepared(self):
        self.assertFalse(list((self.root / "data/eval-results").glob("cron-*/ranking_publish_request.json")))
        self.assertFalse((self.root / "data/eval-results/rank_and_push.pending").exists())
        self.assertFalse((self.root / "transport.log").exists())
        self.assertTrue((self.root / "data/eval-results/rank_and_push.cycle").exists())


    def test_real_pure_repush_excludes_before_limit_and_resume_is_immutable_without_analytics(self):
        from test_ranker_duck_parity import fee_evidence, write_market_scope

        db=self.prepare("publish_partial",active=False)
        out=self.root/"data/eval-results/cron-retained";out.mkdir()
        (out/"latency_shift_ranked.csv").write_text("wallet\nplaceholder\n")
        (out/"oracle_manifest.json").write_text("{}")
        # Pure re-push and its guard must import no analytics, including transitively.
        blocker=self.root/"blocked";blocker.mkdir()
        (blocker/"sitecustomize.py").write_text('import sys\nclass Block:\n def find_spec(self,name,*args):\n  if name.split(".")[0] in ("numpy","pandas"): raise ImportError("analytics forbidden")\nsys.meta_path.insert(0,Block())\n')
        # The real reranker imports NumPy when loaded; the stub does too, so a transitive
        # import of it from the pure path is caught.
        stub=self.root/"strategies/copy-trade/ranking"/"latency_shift_rerank.py";shebang,body=stub.read_text().split("\n",1)
        stub.write_text(shebang+"\nimport numpy\n"+body)
        args=("--skip-rank","--skip-discovery","--skip-backfill","--out-dir",str(out),"--top-n","1")
        result=self._run(*args,exit_env={"PYTHONPATH":str(blocker)})
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        request=out/"ranking_publish_request.json"
        self.assertEqual(json.loads(request.read_bytes())["entries"][0]["wallet_hex"],self.wb)
        request.unlink()

        scope = Path(write_market_scope(out / "market_scope.json", ["fixture"],
                                        fees={"fixture": fee_evidence()}))
        scope_bytes = scope.read_bytes()
        env = {"PYTHONPATH": str(blocker), "STUB_REPUSH_ORACLE9": hashlib.sha256(scope_bytes).hexdigest()}
        scope.unlink()
        refused = self._run(*args,exit_env=env)
        self.assertNotEqual(refused.returncode, 0, refused.stdout + refused.stderr)
        self.assertIn("market_scope.json", refused.stderr)
        self.assertFalse(request.exists())
        scope.write_bytes(scope_bytes)
        result = self._run(*args,exit_env=env)
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertNotIn("market-scope", self._log("pe_bootstrap.log") or "")
        self.assertEqual(scope.read_bytes(), scope_bytes)
        before=request.read_bytes()
        self.assertEqual(json.loads(before)["entries"][0]["wallet_hex"],self.wb)
        self.assertEqual(json.loads(before)["batch"]["ttr_floor_secs"], 10)
        with sqlite3.connect(db) as con: con.execute("UPDATE wallets SET backfill_partial=1")
        unavailable=self._run(*args,exit_env=env)
        self.assertEqual(unavailable.returncode,75,unavailable.stdout+unavailable.stderr)
        self.assertEqual(request.read_bytes(),before)
        scope.unlink()
        (self.root/"data/eval-results/rank_and_push.pending").write_text(str(request.relative_to(self.root))+"\n")
        result=self._run("--resume-pending",exit_env={"PYTHONPATH":str(blocker)})
        self.assertEqual(result.returncode,0,result.stdout+result.stderr)
        self.assertEqual(request.read_bytes(),before)

    def run_real_loop(self, case):
        self.prepare(case)
        loop=self.root/"strategies/copy-trade/ranking/rank_and_push_loop.sh"
        loop.write_text((WRAPPER.parent/"rank_and_push_loop.sh").read_text().replace("TRANSIENT_RETRY_DELAY_SECS=60","TRANSIENT_RETRY_DELAY_SECS=1"))
        (self.root/"data/eval-results/rank_and_push.loop").write_text("run\n")
        (self.root/"stop_after_two").touch()
        result=subprocess.run(["bash",str(loop)],cwd=self.root,capture_output=True,text=True,timeout=60)
        return result


class CapacitySamplerUnitTest(unittest.TestCase):
    """capacity_sampler.py's summary arithmetic and sampling cadence, with no real sleeps."""

    def setUp(self):
        sys.path.insert(0, str(WRAPPER.parent))
        self.addCleanup(sys.path.remove, str(WRAPPER.parent))
        import capacity_sampler
        self.sampler = capacity_sampler
        self.tmp = Path(tempfile.mkdtemp())
        self.addCleanup(shutil.rmtree, self.tmp)

    def test_summary_folds_first_lowest_peaks_and_largest_gap(self):
        samples = self.tmp / "s.jsonl"
        records = [
            {"t": 100.0, "free_bytes": 900, "files": {"wallet_cache.db": 50}, "dirs": {"parquet": 1}},
            {"t": 110.0, "free_bytes": 700, "files": {"wallet_cache.db": 50, "c.db": 200}, "dirs": {"parquet": 5}},
            {"t": 135.5, "free_bytes": 800, "files": {"wallet_cache.db": 60}, "dirs": {"parquet": 2}},
        ]
        samples.write_text("".join(json.dumps(record) + "\n" for record in records) + '{"t": 1')  # torn last line
        self.assertEqual(self.sampler.summarize(samples), {
            "attempts": 1, "unterminated_attempts": 1,
            "first_free_bytes": 900, "first_files": {"wallet_cache.db": 50},
            "min_free_bytes": 700, "min_free_at": 110.0,
            "peak_bytes": {"wallet_cache.db": 60, "c.db": 200, "parquet": 5},
            "samples": 3, "first_t": 100.0, "last_t": 135.5, "largest_gap_s": 25.5, "qualified": False,
        })

    def test_summary_counts_gaps_within_attempts_and_flags_an_unended_one(self):
        samples = self.tmp / "attempts.jsonl"
        def record(t, mark=None):
            return {"t": t, "free_bytes": 500, "files": {}, "dirs": {}, **({"mark": mark} if mark else {})}
        first = [record(0.0, "start"), record(10.0), record(12.0, "end")]
        second = [record(200.0, "start"), record(209.0), record(215.0)]  # no end: the run did not end through its trap
        samples.write_text("".join(json.dumps(line) + "\n" for line in first + second))
        summary = self.sampler.summarize(samples)
        self.assertEqual((summary["attempts"], summary["unterminated_attempts"], summary["largest_gap_s"]), (2, 1, 10.0))

    def test_summary_qualifies_only_ended_attempts_sampled_within_three_intervals(self):
        def summary(*attempts):
            samples = self.tmp / "q.jsonl"
            lines = []
            for attempt in attempts:
                for i, (t, interval) in enumerate(attempt):
                    mark = {0: "start", len(attempt) - 1: "end"}.get(i)
                    record = {"t": t, "free_bytes": 500, "files": {}, "dirs": {}, "interval": interval}
                    lines.append({**record, **({"mark": mark} if mark else {})})
            samples.write_text("".join(json.dumps(line) + "\n" for line in lines))
            return self.sampler.summarize(samples)["qualified"]
        ended = [(0.0, 10.0), (10.0, 10.0), (40.0, 10.0)]  # a 30-s gap: exactly three intervals
        self.assertTrue(summary(ended, [(500.0, 5.0), (515.0, 5.0)]))  # the gap between attempts does not count
        self.assertFalse(summary(ended, [(500.0, 5.0), (515.1, 5.0)]))  # one gap over three of its intervals
        self.assertFalse(summary([(0.0, 10.0), (10.0, None), (20.0, 10.0)]))  # a sample without its interval
        unended = self.tmp / "unended.jsonl"
        unended.write_text(json.dumps({"t": 0.0, "free_bytes": 1, "files": {}, "dirs": {}, "interval": 10.0, "mark": "start"}) + "\n")
        self.assertFalse(self.sampler.summarize(unended)["qualified"])  # an attempt without its end sample

    def _main(self, out, parents, *extra):
        sleeps = []
        argv = ["capacity_sampler.py", "sample", "--parent", "4242", "--cache-dir", str(self.tmp),
                "--out", str(out), "--interval", "7", *extra]
        with mock.patch.object(self.sampler.os, "getppid", lambda: next(parents)), \
                mock.patch.object(self.sampler.time, "sleep", sleeps.append), \
                mock.patch.object(sys, "argv", argv):
            self.assertEqual(self.sampler.main(), 0)
        return len(out.read_text().splitlines()), sleeps

    def test_sampler_writes_once_per_interval_until_its_parent_changes(self):
        self.assertEqual(self._main(self.tmp / "loop.jsonl", iter([4242, 4242, 4242, 1])), (3, [7.0, 7.0, 7.0]))
        self.assertEqual(self._main(self.tmp / "once.jsonl", iter([4242]), "--once"), (1, []))


def load_tests(loader, tests, pattern):
    """CI runs this suite in parallel processes: `SHARD=i/n` (default 1/1) keeps every n-th test by id."""
    index, _, total = (os.environ.get("SHARD") or "1/1").partition("/")
    if not (index.isdigit() and total.isdigit() and 1 <= int(index) <= int(total)):
        raise SystemExit(f"invalid SHARD: {os.environ['SHARD']}")

    def flatten(suite):
        for item in suite:
            yield from flatten(item) if isinstance(item, unittest.TestSuite) else (item,)

    ordered = sorted(flatten(tests), key=lambda test: test.id())
    return unittest.TestSuite(test for position, test in enumerate(ordered) if position % int(total) == int(index) - 1)


if __name__ == "__main__":
    unittest.main(verbosity=2)
