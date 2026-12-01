from __future__ import annotations

import contextlib
import datetime as dt
import io
import json
import os
import stat
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import observatory
from tests.test_observatory import claude_rows, fixture_config, loop_snapshot, write_lines
from tools import consumer_profile


REPOSITORY = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc
NOW = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
PRIVATE_SESSION = "session-private-profile-1"


def fixture_project_root(root: Path) -> Path:
    """A project root of fixture data files only; never the repository's own data or prices."""
    project = root / "project"
    (project / "data").mkdir(parents=True)
    (project / "prices.json").write_text(json.dumps({"schema_version": 1, "verified_at": "2026-08-01", "models": {
        "claude-opus-5": {"vendor": "anthropic", "input": 5.0, "output": 25.0, "cache_read": 0.5, "cache_write": 6.25, "cache_write_1h": 10.0}}}), encoding="utf-8")
    (project / "projects.json").write_text(json.dumps({"schema_version": 1, "projects": []}), encoding="utf-8")
    (project / "data" / "telemetry.js").write_text('window.TELEMETRY = {"generated_at": "2026-08-20T02:45:00Z"};\n', encoding="utf-8")
    return project


def fixture_store(root: Path, project: Path) -> Path:
    config = fixture_config(root)
    sources = {row["root_id"]: Path(str(row["path"])) for row in config["observatory"]["roots"]}
    write_lines(sources["wsl_claude"] / "project" / "one.jsonl", claude_rows(PRIVATE_SESSION, "msg-1", "/fixture/private-checkout"))
    observatory.collect_observatory(config, project, loop_snapshot(), NOW)
    state = Path(str(config["cache_root"]))
    observatory.finish_run(state, None, "success", "ok")
    (state / "publish-status.json").write_text(json.dumps({"status": "success", "last_success_at": "2026-08-20T02:50:00Z"}), encoding="utf-8")
    return state


class ConsumerProfileTests(unittest.TestCase):
    def test_statement_text_carries_no_values(self) -> None:
        sql = "SELECT * FROM sessions WHERE vendor='anthropic' AND session_id='it''s private' AND n=12 AND x=X'ab'\n  LIMIT 3"
        self.assertEqual(consumer_profile.normalize_sql(sql), "SELECT * FROM sessions WHERE vendor=? AND session_id=? AND n=? AND x=? LIMIT ?")
        self.assertEqual(consumer_profile.normalize_sql("SELECT a FROM observations_day1"), "SELECT a FROM observations_day1")

    def test_a_parity_failure_names_no_dynamic_key_on_stderr_or_in_the_receipt(self) -> None:
        private = "acct_private_owner"  # lowercase, so it looks like an ordinary field name
        left = {"accounting": {"groups": [{"by_owner": {private: {"tokens": 1}}}]}, "status": "current"}
        right = {"accounting": {"groups": [{"by_owner": {private: {"tokens": 2}}}]}, "status": "current"}
        with tempfile.TemporaryDirectory() as temporary:
            first, second = Path(temporary) / "base.json", Path(temporary) / "candidate.json"
            first.write_text(json.dumps(left, sort_keys=True), encoding="ascii")
            second.write_text(json.dumps(right, sort_keys=True), encoding="ascii")
            before = (first.read_bytes(), second.read_bytes())
            error = io.StringIO()
            with contextlib.redirect_stderr(error):
                result = consumer_profile.parity(first, second)
            self.assertEqual((first.read_bytes(), second.read_bytes()), before)
        expected = "$.accounting.<key>[0].<key>.<key>.<key>"
        self.assertEqual(result, {"equal": False, "bytes": [len(before[0]), len(before[1])], "first_difference": expected})
        self.assertEqual(error.getvalue(), f"parity: first differing key path {expected}\n")
        for text in (error.getvalue(), json.dumps(result)):
            for name in (private, "by_owner", "tokens"):
                self.assertNotIn(name, text)
        self.assertEqual(consumer_profile.safe_path(("acct_private_owner",)), "$.<key>")
        self.assertEqual(consumer_profile.safe_path(()), "$")

    def test_profile_on_a_private_copy_records_blocks_parity_and_no_private_value(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            project = fixture_project_root(root)
            state = fixture_store(root, project)
            live = state / observatory.STORE_NAME
            before = (live.read_bytes(), live.stat().st_mtime_ns)
            full = {"days": 7, "sessions": [["anthropic", PRIVATE_SESSION]], "weekly_account": True}
            receipt = consumer_profile.profile(state_root=state, project_root=project, base_root=REPOSITORY, base_commit="0" * 40,
                                               candidate_root=REPOSITORY, candidate_commit="1" * 40, full_scope=full, clock=NOW)
            self.assertEqual((live.read_bytes(), live.stat().st_mtime_ns), before)
            self.assertTrue(receipt["copies_removed"])
            self.assertEqual([path.name for path in (state / consumer_profile.PROFILE_DIR).iterdir()], [])
            text = json.dumps(receipt)
            for private in (temporary, PRIVATE_SESSION, "private-checkout", "UNIQUE_PRIVATE"):
                self.assertNotIn(private, text)

        self.assertEqual(receipt["contract"], consumer_profile.RECEIPT_CONTRACT)
        self.assertEqual(receipt["store"]["user_version"], observatory.STORE_SCHEMA_VERSION)
        self.assertEqual(receipt["store"]["newest_run_status"], "success")
        self.assertEqual(receipt["store"]["rows"]["sessions"], 1)
        self.assertEqual(receipt["data_files"], ["data/telemetry.js", "prices.json", "projects.json"])
        self.assertIn("publish-status.json", receipt["state_files"])
        self.assertEqual(receipt["migration"]["to_version"], observatory.STORE_SCHEMA_VERSION)
        self.assertEqual(set(receipt["scopes"]), {"minimal", "full"})
        self.assertEqual(receipt["scopes"]["full"]["keys"], ["days", "sessions", "weekly_account"])
        for name in ("minimal", "full"):
            scope = receipt["scopes"][name]
            self.assertTrue(scope["parity"]["equal"])
            for version in ("base", "candidate"):
                run = scope[version]
                self.assertGreater(run["total"]["cpu_seconds"], 0)
                self.assertGreater(run["total"]["rchar"], 0)
                self.assertTrue(run["traced"]["self_consistent"])
                blocks = {block["block"]: block for block in run["traced"]["blocks"]}
                self.assertIn("consumer.projects_view", blocks)
                self.assertEqual(blocks["consumer.generation"]["calls"], 1)
                generation_sql = [item["sql"] for item in blocks["consumer.generation"]["statements"]]
                self.assertEqual(len(generation_sql), 1)
                self.assertIn("status=?", generation_sql[0])
                self.assertTrue(all(item["plan"] for item in blocks["consumer.generation"]["statements"]))
        sessions = {block["block"]: block for block in receipt["scopes"]["full"]["base"]["traced"]["blocks"]}["consumer.sessions_view"]
        self.assertEqual(sessions["calls"], 1)
        for version in ("base", "candidate"):
            probe = receipt["probe"][version]
            self.assertIn(probe["exit_status"], (0, 2))
            if probe["exit_status"] == 2:
                self.assertEqual(probe["stdout_bytes"], 0)
            else:
                self.assertTrue(probe["generation_equal"])

    def test_refuses_on_low_disk_and_leaves_no_copy(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            project = fixture_project_root(root)
            state = fixture_store(root, project)
            with mock.patch.object(consumer_profile.shutil, "disk_usage", return_value=mock.Mock(free=1)):
                with self.assertRaisesRegex(consumer_profile.ProfileError, "insufficient_disk"):
                    consumer_profile.profile(state_root=state, project_root=project, base_root=REPOSITORY, base_commit="0" * 40, clock=NOW)
            self.assertEqual(list((state / consumer_profile.PROFILE_DIR).iterdir()), [])
            with mock.patch("sys.stdout"):
                self.assertEqual(consumer_profile.main(["run", "--state-root", str(root / "absent"), "--project-root", str(project), "--base", "HEAD"]), 4)
            self.assertFalse((root / "absent").exists())

    @unittest.skipUnless((REPOSITORY / ".git").exists(), "needs the Git checkout")
    def test_export_holds_the_commit_code_and_no_generated_data(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            target = Path(temporary) / "code"
            full = consumer_profile.export_commit(REPOSITORY, "HEAD", target)
            self.assertRegex(full, r"^[0-9a-f]{40}$")
            for name in ("consumer.py", "outcome_quality.py", "tools/attention.py", "data/schema/forecasting.schema.json"):
                self.assertTrue((target / name).is_file(), name)
            self.assertFalse((target / "data" / "telemetry.js").exists())
            self.assertFalse((target / "data" / "machine").exists())

    def test_watch_captures_the_first_consumer_child_scope_privately(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            script = root / "bin" / "consumer.py"
            script.parent.mkdir()
            script.write_text("import time\nsum(range(200000))\ntime.sleep(0.8)\n", encoding="utf-8")
            scope = json.dumps({"days": 30, "sessions": [["anthropic", PRIVATE_SESSION]]})
            launcher = "import subprocess, sys, time\ntime.sleep(0.3)\nsubprocess.run([sys.executable, sys.argv[1], '--json', '--scope', sys.argv[2]])\n"
            parent = subprocess.Popen([sys.executable, "-c", launcher, str(script), scope])
            try:
                result = consumer_profile.watch(parent.pid, root / "state" / "full-scope.json", limit_seconds=15, interval=0.05)
            finally:
                parent.wait(timeout=15)
            captured = root / "state" / "full-scope.json"
            self.assertEqual(json.loads(captured.read_text(encoding="utf-8")), json.loads(scope))
            self.assertEqual(stat.S_IMODE(captured.stat().st_mode), 0o600)
        self.assertEqual(result["status"], "observed")
        self.assertTrue(result["full_scope_captured"])
        self.assertEqual(result["scope_keys"], ["days", "sessions"])
        self.assertGreaterEqual(result["measurement"]["rchar"], 0)
        self.assertNotIn(PRIVATE_SESSION, json.dumps(result))

    def test_watch_reports_not_observed_without_a_consumer_child(self) -> None:
        sleeper = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(2)"])
        try:
            with tempfile.TemporaryDirectory() as temporary:
                result = consumer_profile.watch(sleeper.pid, Path(temporary) / "scope.json", limit_seconds=0.3, interval=0.05)
                self.assertFalse((Path(temporary) / "scope.json").exists())
        finally:
            sleeper.kill()
            sleeper.wait()
        self.assertEqual(result, {"status": "not-observed", "full_scope_captured": False})


if __name__ == "__main__":
    unittest.main()
