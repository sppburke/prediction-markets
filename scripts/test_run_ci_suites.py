#!/usr/bin/env python3
"""Which suites CI runs for a change (scripts/run_ci_suites.py)."""

import contextlib
import io
import json
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
import tempfile
import unittest
from unittest import mock

import run_ci_suites as runner

EVERYTHING = {"rust": True, "nextest": ["1/4", "2/4", "3/4", "4/4"], "drift": True,
              "generation": ["1/3", "2/3", "3/3"],
              "financial": ["1/8", "2/8", "3/8", "4/8", "5/8", "6/8", "7/8", "8/8"]}
NOTHING = {"rust": False, "nextest": [], "drift": False, "generation": [], "financial": []}


def outputs(*groups):
    """The exact outputs when these groups run."""
    return {name: EVERYTHING[name] if name in groups or (name == "nextest" and "rust" in groups) else none
            for name, none in NOTHING.items()}


class Selection(unittest.TestCase):
    def test_each_kind_of_file_runs_the_suites_that_read_it(self):
        every = ("rust", "drift", "generation", "financial")
        for path, groups in {
            "README.md": (),
            "strategies/copy-trade/docs/strategy.md": (),
            "research/README.md": (),
            "research/kalshi/notes.py": (),
            "research/engine/src/main.rs": ("rust",),
            "site/app/page.tsx": (),
            ".github/workflows/site.yml": (),
            ".agents/skills/dev-cycle/SKILL.md": (),
            ".claude/settings.json": (),
            "strategies/copy-trade/docs/service-runbook.md": (),
            "docs/.gitattributes": ("rust", "drift"),
            "strategies/copy-trade/deploy/systemd/pe-service.service": ("drift",),
            "strategies/copy-trade/deploy/vps_grant_pe_service_sudo.sh": ("rust", "drift"),
            "strategies/copy-trade/ranking/ever-infra-wallets.txt": ("rust", "drift"),
            "strategies/copy-trade/monitoring/pe_watchdog.py": ("drift",),
            "strategies/copy-trade/monitoring/test_missed_copy_check.py": ("drift",),
            "strategies/copy-trade/ranking/rank_and_push.sh": ("rust", "drift"),
            "strategies/copy-trade/db/supabase_schema.sql": ("rust", "drift", "financial"),
            "strategies/copy-trade/db/supabase_wallet_live_stats_mv.sql": ("rust", "drift", "financial"),
            "strategies/copy-trade/db/migrate_service_config_545.sql": ("rust", "drift", "financial"),
            "strategies/copy-trade/deploy/activate_generation.sh": every,
            "strategies/copy-trade/db/paper_reset/seed_v1_empty.sh": every,
            "platform/core-types/src/lib.rs": ("rust", "drift"),
            "venues/polymarket-intl/venue/src/lib.rs": ("rust", "drift"),
            "strategies/copy-trade/crates/service/src/main.rs": ("rust", "drift"),
            "strategies/copy-trade/crates/service/src/disk_monitor.rs": ("rust", "drift", "financial"),
            "Cargo.lock": ("rust", "drift"),
            "a-new-kind-of-file": ("rust", "drift"),
            ".github/workflows/ci.yml": every,
        }.items():
            with self.subTest(path=path):
                self.assertEqual(runner.select([path]), outputs(*groups))

    def test_one_file_that_matters_is_enough(self):
        self.assertEqual(runner.select(["README.md", "strategies/copy-trade/monitoring/pe_watchdog.py"]), outputs("drift"))
        self.assertEqual(runner.select([]), NOTHING)

    def test_local_runs_what_ci_runs(self):
        rust = [*runner.NEXTEST, *runner.LINT, "postgres"]
        drift = [name for name, *_ in runner.drift_suites()]
        integrations = ["staging preflight", "accelerator parity"]
        activation = [*(f"generation activation {shard}" for shard in EVERYTHING["generation"]),
                      *(f"financial activation {shard}" for shard in EVERYTHING["financial"])]
        for path, suites in {
            "README.md": [],
            "site/app/page.tsx": ["site"],
            ".github/workflows/site.yml": ["site"],
            "docs/glossary.md": [],
            "research/kalshi/study.py": [],
            "research/harness/src/pm_harness/ledger.py": integrations,
            "research/harness/scripts/sandbox.sh": integrations,
            "research/harness/configs/datasets.json": integrations,
            "research/harness/tests/fixtures/accelerator_oracle.sql": integrations,
            "scripts/run_ci_suites.py": rust + drift + integrations,
            "scripts/test_run_ci_suites.py": rust + drift + integrations,
            "strategies/copy-trade/crates/service/src/main.rs": rust + drift,
            ".github/workflows/ci.yml": rust + activation + drift,
        }.items():
            with self.subTest(path=path), mock.patch.object(runner, "changed_files", return_value=[path]) as changed, \
                    mock.patch.object(runner, "postgres_suites", return_value=[("postgres", [], {}, None)]), \
                    mock.patch.object(runner, "output") as output:
                self.assertEqual([name for name, *_ in runner.local_suites(None)], [*suites, *runner.CONTRACTS])
                output.assert_called_once_with("git", "fetch", "--quiet", "origin", "main")
                changed.assert_called_once_with("FETCH_HEAD")

    def test_only_local_integration_suites_require_the_hub_interpreter(self):
        with mock.patch.object(runner, "changed_files", return_value=["README.md", "research/harness/tests/a.py"]), \
                mock.patch.object(runner, "output"):
            suites = runner.local_suites(None)
        self.assertEqual(
            suites[:2],
            [(name, ["/mnt/data/market-data/.venv/bin/python", "-B", "scripts/run_ci_suites.py", "harness", module],
              {"PYTHONPATH": "research/harness/src"}, runner.ROOT)
             for name, module in [("staging preflight", "test_staging_preflight.py"),
                                  ("accelerator parity", "test_accelerator_parity.py")]],
        )
        self.assertNotIn("/mnt/data", runner.CONTRACTS["research harness"])

    def test_the_workflow_hands_each_output_on_under_its_own_name(self):
        workflow = (runner.ROOT / ".github/workflows/ci.yml").read_text()
        handed_on = re.findall(r"^      (\w+): \$\{\{ steps\.scope\.outputs\.(\w+) \}\}$", workflow, re.MULTILINE)
        self.assertEqual(handed_on, [(name, name) for name in NOTHING])


class Scope(unittest.TestCase):
    """The scope command in a repository whose main has just received a squash merge of `head`."""

    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repo, self.bin = Path(directory.name) / "repo", Path(directory.name) / "bin"
        (self.repo / "scripts").mkdir(parents=True)
        self.bin.mkdir()
        shutil.copy(runner.__file__, self.repo / "scripts")
        self.git("init", "-q", "-b", "main")
        self.commit("start")

    def git(self, *arguments):
        return subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", "-C", str(self.repo), *arguments],
                              check=True, capture_output=True, text=True).stdout.strip()

    def commit(self, message):
        self.git("add", "-A")
        self.git("commit", "-q", "--allow-empty", "-m", message)
        return self.git("rev-parse", "HEAD")

    def merge(self, path, main_moved=False):
        """Change `path` on a branch and squash it into main; returns main before the merge and the branch head."""
        self.git("switch", "-q", "-c", "change")
        (self.repo / path).parent.mkdir(parents=True, exist_ok=True)
        (self.repo / path).write_text("changed\n")
        head = self.commit("change")
        self.git("switch", "-q", "main")
        before = self.commit("main moved") if main_moved else self.git("rev-parse", "HEAD")
        self.git("checkout", "-q", "change", "--", ".")
        self.commit("squash merge")
        # As on GitHub after the branch is deleted: only the pull request's own ref still has the head.
        self.git("update-ref", "refs/pull/1/head", head)
        self.git("branch", "-q", "-D", "change")
        return before, head

    def scope(self, base, event="push", gh="exit 1"):
        stub = self.bin / "gh"
        # Answers only a request for successful pull-request runs of this workflow.
        stub.write_text("#!/bin/sh\ncase $1:$2 in api:repos/owner/repo/actions/workflows/ci.yml/runs\\?"
                        f"event=pull_request\\&status=success\\&*) {gh};; *) exit 1;; esac\n")
        stub.chmod(0o755)
        env = dict(os.environ, PATH=f"{self.bin}{os.pathsep}{os.environ['PATH']}", GITHUB_EVENT_NAME=event,
                   GITHUB_REPOSITORY="owner/repo")
        with tempfile.TemporaryDirectory() as checkout:
            subprocess.run(["git", "clone", "-q", f"file://{self.repo}", checkout], check=True)
            result = subprocess.run([sys.executable, "scripts/run_ci_suites.py", "scope", base], cwd=checkout,
                                    env=env, check=True, capture_output=True, text=True)
        return {name: json.loads(value) for name, value in
                (line.split("=", 1) for line in result.stdout.splitlines())}

    def green(self, head):
        return f"echo unrelated-tree {head}; echo {self.git('rev-parse', head + '^{tree}')} {head}"

    def test_main_runs_one_rust_shard_when_the_same_content_already_passed(self):
        before, head = self.merge("platform/core-types/src/lib.rs")
        self.assertEqual(self.scope(before, gh=self.green(head)), {**NOTHING, "nextest": ["1/4"]})

    def test_main_runs_nothing_for_tested_content_without_rust_inputs(self):
        before, head = self.merge("docs/notes.md")
        self.assertEqual(self.scope(before, gh=self.green(head)), NOTHING)

    def test_main_runs_everything_when_the_tested_head_lacked_the_previous_main(self):
        before, head = self.merge("docs/notes.md", main_moved=True)
        self.assertEqual(self.scope(before, gh=self.green(head)), EVERYTHING)

    def test_main_runs_everything_without_a_matching_run_or_an_answer(self):
        before, head = self.merge("docs/notes.md")
        self.assertEqual(self.scope(before, gh=f"echo unrelated-tree {head}"), EVERYTHING)
        self.assertEqual(self.scope(before, gh="exit 1"), EVERYTHING)

    def test_a_pull_request_runs_what_its_change_needs(self):
        before, _ = self.merge("strategies/copy-trade/monitoring/pe_watchdog.py")
        self.assertEqual(self.scope(before, event="pull_request"), {**NOTHING, "drift": True})

    def test_a_non_ascii_name_is_recognised(self):
        before, _ = self.merge("site/pnl–chart.ts")
        self.assertEqual(self.scope(before, event="pull_request"), NOTHING)

    def test_a_missing_base_fails_instead_of_skipping_everything(self):
        self.merge("platform/core-types/src/lib.rs")
        with self.assertRaises(subprocess.CalledProcessError):
            self.scope("", event="pull_request")

    def test_local_refuses_uncommitted_changes(self):
        (self.repo / "new-file").write_text("not committed\n")
        result = subprocess.run([sys.executable, "scripts/run_ci_suites.py", "local"], cwd=self.repo,
                                capture_output=True, text=True)
        self.assertEqual((result.returncode, result.stdout), (1, ""))
        self.assertIn("commit first", result.stderr)

    def test_local_refuses_a_checkout_that_changed_meanwhile(self):
        def someone_commits(*_):
            self.commit("meanwhile")
            return 0
        with mock.patch.object(runner, "ROOT", self.repo), mock.patch.object(runner, "local_suites"), \
                mock.patch.object(runner, "run_suites", someone_commits), mock.patch.object(sys, "argv", ["", "local"]), \
                mock.patch.dict(os.environ), self.assertRaisesRegex(SystemExit, "changed while the suites ran"):
            runner.main()


class Run(unittest.TestCase):
    def test_portable_discovery_excludes_integrations_and_mandatory_tests_cannot_be_missing_or_skipped(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            tests = root / "research/harness/tests"
            tests.mkdir(parents=True)
            script = root / "scripts/run_ci_suites.py"
            script.parent.mkdir()
            shutil.copy(runner.__file__, script)

            def harness(*args):
                return subprocess.run([sys.executable, "-B", str(script), "harness", *args],
                                      capture_output=True, text=True)

            passing = "import unittest\nclass Case(unittest.TestCase):\n    def test_pass(self): pass\n"
            (tests / "test_portable.py").write_text(passing)
            staging = tests / "test_staging_preflight.py"
            parity = tests / "test_accelerator_parity.py"
            staging.write_text("raise ImportError('host dependency')\n")
            parity.write_text(passing.replace("pass\n", "self.skipTest('required')\n"))
            self.assertEqual(harness().returncode, 0)
            self.assertNotEqual(harness(staging.name).returncode, 0)
            self.assertNotEqual(harness(parity.name).returncode, 0)
            parity.write_text("")
            self.assertNotEqual(harness(parity.name).returncode, 0)
            parity.unlink()
            self.assertNotEqual(harness(parity.name).returncode, 0)
            parity.write_text(passing)
            self.assertEqual(harness(parity.name).returncode, 0)

    def test_only_a_suite_given_a_database_sees_one(self):
        with mock.patch.dict(os.environ, PE_TEST_PG_URL="from the shell"):
            self.assertEqual(runner.run_suite(["sh", "-c", 'echo "$PE_TEST_PG_URL"'], {}, None)[2], "\n")

    def test_one_failing_suite_fails_the_run(self):
        with contextlib.redirect_stdout(io.StringIO()):
            self.assertEqual(runner.run_suites([("good", ["true"], {}, None)], 1), 0)
            self.assertEqual(runner.run_suites([("good", ["true"], {}, None), ("bad", ["false"], {}, None)], 2), 1)


if __name__ == "__main__":
    unittest.main()
