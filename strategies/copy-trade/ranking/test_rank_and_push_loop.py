#!/usr/bin/env python3
"""Deterministic process-lifecycle tests for rank_and_push_loop.sh."""

import os
import shutil
import signal
import sqlite3
import subprocess
import tempfile
import time
import unittest
from pathlib import Path


LOOP = Path(__file__).resolve().parent / "rank_and_push_loop.sh"


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True


def _wait_dead(pid: int, timeout: float = 5.0) -> bool:
    deadline = time.time() + timeout
    while time.time() < deadline:
        if not _alive(pid):
            return True
        time.sleep(0.05)
    return not _alive(pid)


class RankAndPushLoopScenario(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.root = Path(self._tmp.name)
        ranking_dir = self.root / "strategies" / "copy-trade" / "ranking"
        ranking_dir.mkdir(parents=True)
        (self.root / "data" / "eval-results").mkdir(parents=True)
        loop_copy = ranking_dir / "rank_and_push_loop.sh"
        shutil.copy(LOOP, loop_copy)
        loop_copy.write_text(
            loop_copy.read_text()
            .replace("TERM_GRACE_SECS=30", "TERM_GRACE_SECS=1")
            .replace("TRANSIENT_RETRY_DELAY_SECS=60", "TRANSIENT_RETRY_DELAY_SECS=1")
            .replace("SUCCESS_WAIT_SECS=60", "SUCCESS_WAIT_SECS=3")
        )
        loop_copy.chmod(0o755)
        (ranking_dir / "rank_and_push.sh").write_text(
            "#!/usr/bin/env bash\n"
            "set -euo pipefail\n"
            "printf '%s\\n' \"$#\" >> child_argc\n"
            "printf '%s\\n' \"$*\" >> child_args\n"
            "printf '%s\\n' \"$$\" > child.pid\n"
            "echo RANK_AND_PUSH_RUN_DIR=data/eval-results/cron-test\n"
            "case \"${STUB_MODE:-once}\" in\n"
            "  once) printf 'stop\\n' > data/eval-results/rank_and_push.loop ;;\n"
            "  fail) exit 7 ;;\n"
            "  transient)\n"
            "    if [[ \"$#\" -eq 0 ]]; then\n"
            "      mkdir -p data/eval-results/cron-test\n"
            "      printf 'data/eval-results/cron-test\\n' "
            "> data/eval-results/rank_and_push.cycle\n"
            "      printf 'data/eval-results/cron-test/ranking_publish_request.json\\n' "
            "> data/eval-results/rank_and_push.pending\n"
            "      exit 75\n"
            "    fi\n"
            "    rm -f data/eval-results/rank_and_push.pending\n"
            "    rm -f data/eval-results/rank_and_push.cycle\n"
            "    printf 'stop\\n' > data/eval-results/rank_and_push.loop\n"
            "    ;;\n"
            "  transient_cycle)\n"
            "    if [[ ! -e cycle_attempted ]]; then\n"
            "      : > cycle_attempted\n"
            "      mkdir -p data/eval-results/cron-test\n"
            "      printf 'data/eval-results/cron-test\\n' "
            "> data/eval-results/rank_and_push.cycle\n"
            "      exit 75\n"
            "    fi\n"
            "    rm -f data/eval-results/rank_and_push.cycle\n"
            "    printf 'stop\\n' > data/eval-results/rank_and_push.loop\n"
            "    ;;\n"
            "  transient_cycle_stop)\n"
            "    mkdir -p data/eval-results/cron-test\n"
            "    printf 'data/eval-results/cron-test\\n' "
            "> data/eval-results/rank_and_push.cycle\n"
            "    printf 'stop\\n' > data/eval-results/rank_and_push.loop\n"
            "    exit 75\n"
            "    ;;\n"
            "  transient_stop)\n"
            "    printf 'data/eval-results/cron-test/ranking_publish_request.json\\n' "
            "> data/eval-results/rank_and_push.pending\n"
            "    printf 'stop\\n' > data/eval-results/rank_and_push.loop\n"
            "    exit 75\n"
            "    ;;\n"
            "  stop_during_success_wait)\n"
            "    (sleep 1; printf 'stop\\n' > data/eval-results/.rank_and_push.loop.tmp\n"
            "      mv data/eval-results/.rank_and_push.loop.tmp data/eval-results/rank_and_push.loop) &\n"
            "    ;;\n"
            "  success_pointer)\n"
            "    if [[ ! -e success_pointer_attempted ]]; then\n"
            "      : > success_pointer_attempted\n"
            "      mkdir -p data/eval-results/cron-test\n"
            "      printf 'data/eval-results/cron-test\\n' "
            "> data/eval-results/rank_and_push.cycle\n"
            "    else\n"
            "      rm -f data/eval-results/rank_and_push.cycle\n"
            "      printf 'stop\\n' > data/eval-results/rank_and_push.loop\n"
            "    fi\n"
            "    ;;\n"
            "  hold) sleep 300 & printf '%s\\n' \"$!\" > descendant.pid; wait ;;\n"
            "  resist) sh -c 'trap \"\" TERM; printf \"%s\\n\" \"$$\" > descendant.pid; "
            "while :; do sleep 1; done' & wait ;;\n"
            "esac\n"
        )
        (ranking_dir / "rank_and_push.sh").chmod(0o755)
        sqlite3.connect(self.root / "data" / "wallet_cache.db").close()

    def tearDown(self):
        self._tmp.cleanup()

    @property
    def flag(self):
        return self.root / "data" / "eval-results" / "rank_and_push.loop"

    def _run(self, *, mode="once", timeout=10):
        env = os.environ.copy()
        env["STUB_MODE"] = mode
        return subprocess.run(
            ["bash", "strategies/copy-trade/ranking/rank_and_push_loop.sh"],
            cwd=self.root,
            env=env,
            text=True,
            capture_output=True,
            timeout=timeout,
        )

    def test_missing_stop_invalid_and_zero_argument_cycle(self):
        missing = self._run()
        self.assertEqual(missing.returncode, 0)
        self.assertIn("reason=flag_missing", missing.stdout)

        self.flag.write_text("invalid\n")
        invalid = self._run()
        self.assertEqual(invalid.returncode, 2)
        self.assertFalse((self.root / "child_argc").exists())

        self.flag.write_text("run\n\n")
        multiline = self._run()
        self.assertEqual(multiline.returncode, 2)
        self.assertFalse((self.root / "child_argc").exists())

        self.flag.write_text("stop\n")
        stopped = self._run()
        self.assertEqual(stopped.returncode, 0)
        self.assertIn("reason=flag_stop", stopped.stdout)

        self.flag.write_text("run\n")
        ran = self._run()
        self.assertEqual(ran.returncode, 0, ran.stderr)
        self.assertEqual((self.root / "child_argc").read_text().strip(), "0")
        self.assertIn("RANK_AND_PUSH_RUN_DIR=data/eval-results/cron-test", ran.stdout)
        self.assertIn("LOOP_CYCLE_END cycle=1", ran.stdout)
        self.assertIn("LOOP_SUCCESS kind=cycle retry_in=3s", ran.stdout)
        self.assertIn("reason=flag_stop_during_success", ran.stdout)

    def test_stop_during_success_wait_prevents_another_child(self):
        self.flag.write_text("run\n")
        stopped = self._run(mode="stop_during_success_wait")
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertEqual((self.root / "child_argc").read_text().splitlines(), ["0"])
        self.assertIn("LOOP_SUCCESS kind=cycle retry_in=3s", stopped.stdout)
        self.assertIn("reason=flag_stop_during_success", stopped.stdout)

    def test_success_with_recovery_pointer_bypasses_only_success_wait(self):
        self.flag.write_text("run\n")
        recovered = self._run(mode="success_pointer")
        self.assertEqual(recovered.returncode, 0, recovered.stderr)
        self.assertEqual((self.root / "child_argc").read_text().splitlines(), ["0", "0"])
        self.assertIn("LOOP_RECOVERY_READY kind=cycle wait_bypassed=true", recovered.stdout)
        self.assertIn("LOOP_RESUME_START kind=cycle", recovered.stdout)
        self.assertNotIn("LOOP_SUCCESS kind=cycle retry_in=3s", recovered.stdout)

    def test_child_failure_stops_without_retry(self):
        self.flag.write_text("run\n")
        failed = self._run(mode="fail")
        self.assertEqual(failed.returncode, 7)
        self.assertEqual(failed.stdout.count("LOOP_CYCLE_START"), 1)

    def test_permanent_cycle_failure_stops_and_preserves_pointer(self):
        cycle_dir = self.root / "data" / "eval-results" / "cron-test"
        cycle_dir.mkdir()
        cycle = self.root / "data" / "eval-results" / "rank_and_push.cycle"
        cycle.write_text(f"{cycle_dir.relative_to(self.root)}\n")
        self.flag.write_text("run\n")

        failed = self._run(mode="fail")

        self.assertEqual(failed.returncode, 7)
        self.assertIn("rank-and-push cycle-resume exited 7", failed.stderr)
        self.assertEqual(cycle.read_text().strip(), str(cycle_dir.relative_to(self.root)))

    def test_transient_failure_resumes_pending_without_second_full_cycle(self):
        self.flag.write_text("run\n")
        recovered = self._run(mode="transient")
        self.assertEqual(recovered.returncode, 0, recovered.stderr)
        self.assertEqual((self.root / "child_argc").read_text().splitlines(), ["0", "1"])
        self.assertEqual(
            (self.root / "child_args").read_text().splitlines(),
            ["", "--resume-pending"],
        )
        self.assertEqual(recovered.stdout.count("LOOP_CYCLE_START"), 1)
        self.assertIn("LOOP_TEMPFAIL kind=cycle status=75", recovered.stdout)
        self.assertIn("LOOP_RESUME_START kind=publication", recovered.stdout)
        self.assertIn("LOOP_RESUME_END kind=publication-resume", recovered.stdout)

    def test_transient_cycle_failure_retries_same_cycle_with_zero_arguments(self):
        self.flag.write_text("run\n")
        recovered = self._run(mode="transient_cycle")
        self.assertEqual(recovered.returncode, 0, recovered.stderr)
        self.assertEqual((self.root / "child_argc").read_text().splitlines(), ["0", "0"])
        self.assertEqual((self.root / "child_args").read_text().splitlines(), ["", ""])
        self.assertEqual(recovered.stdout.count("LOOP_CYCLE_START"), 1)
        self.assertIn("LOOP_TEMPFAIL kind=cycle status=75", recovered.stdout)
        self.assertIn("LOOP_RESUME_START kind=cycle", recovered.stdout)
        self.assertIn("LOOP_RESUME_END kind=cycle-resume", recovered.stdout)

    def test_stop_flag_during_transient_delay_prevents_resume(self):
        self.flag.write_text("run\n")
        stopped = self._run(mode="transient_stop")
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertEqual((self.root / "child_argc").read_text().splitlines(), ["0"])
        self.assertIn("reason=flag_stop_during_retry", stopped.stdout)
        self.assertTrue(
            (self.root / "data" / "eval-results" / "rank_and_push.pending").exists(),
            "operator stop must preserve the resumable request",
        )

    def test_stop_flag_during_cycle_retry_preserves_cycle_pointer(self):
        self.flag.write_text("run\n")
        stopped = self._run(mode="transient_cycle_stop")
        self.assertEqual(stopped.returncode, 0, stopped.stderr)
        self.assertEqual((self.root / "child_argc").read_text().splitlines(), ["0"])
        self.assertIn("reason=flag_stop_during_retry", stopped.stdout)
        self.assertTrue(
            (self.root / "data" / "eval-results" / "rank_and_push.cycle").exists(),
            "operator stop must preserve the logical-cycle pointer",
        )

    def test_singleton_preserves_pid_and_term_kills_resistant_child_group(self):
        self.flag.write_text("run\n")
        env = os.environ.copy()
        env["STUB_MODE"] = "resist"
        first = subprocess.Popen(
            ["bash", "strategies/copy-trade/ranking/rank_and_push_loop.sh"],
            cwd=self.root,
            env=env,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
        )
        deadline = time.time() + 10
        while time.time() < deadline:
            if (self.root / "descendant.pid").exists():
                break
            time.sleep(0.05)
        self.assertTrue((self.root / "descendant.pid").exists(), "child never started")

        second = self._run(mode="once")
        self.assertEqual(second.returncode, 3)
        lock = self.root / "data" / "eval-results" / ".rank_and_push_loop.lock"
        self.assertEqual(
            lock.read_text().strip(),
            str(first.pid),
            "rejected second launch erased or replaced the live supervisor PID",
        )

        child_pid = int((self.root / "child.pid").read_text())
        descendant_pid = int((self.root / "descendant.pid").read_text())
        first.send_signal(signal.SIGTERM)
        first.communicate(timeout=10)
        self.assertEqual(first.returncode, 143)
        self.assertTrue(_wait_dead(child_pid), "one-shot shell survived shutdown")
        self.assertTrue(
            _wait_dead(descendant_pid),
            "TERM-resistant descendant survived process-group KILL escalation",
        )
        self.assertTrue(
            (self.root / "data" / "eval-results" / ".rank_and_push_loop.lock").is_file()
        )
        with sqlite3.connect(self.root / "data" / "wallet_cache.db") as connection:
            self.assertEqual(connection.execute("PRAGMA integrity_check").fetchone()[0], "ok")

    def test_missing_flock_fails_before_lock_or_child(self):
        bin_dir = self.root / "preflight-bin"
        bin_dir.mkdir()
        for name in ("dirname", "setsid"):
            source = shutil.which(name)
            self.assertIsNotNone(source)
            (bin_dir / name).symlink_to(source)
        env = os.environ.copy()
        env["PATH"] = str(bin_dir)
        result = subprocess.run(
            ["/bin/bash", "strategies/copy-trade/ranking/rank_and_push_loop.sh"],
            cwd=self.root,
            env=env,
            text=True,
            capture_output=True,
        )
        self.assertEqual(result.returncode, 2)
        self.assertIn("required command is unavailable: flock", result.stderr)
        self.assertFalse((self.root / "child_argc").exists())
        self.assertFalse(
            (self.root / "data" / "eval-results" / ".rank_and_push_loop.lock").exists()
        )


if __name__ == "__main__":
    unittest.main(verbosity=2)
