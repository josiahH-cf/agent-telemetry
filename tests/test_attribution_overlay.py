"""ST-58 U3/U4: where a session's work ran, and OA's recorded Project as a restricted overlay.

Fixture values are synthetic. Neither overlay may change the folder-based
attribution that the public tier is derived from.
"""

from __future__ import annotations

import tempfile
import unittest
from pathlib import Path

import consumer
import observatory
from tests.test_portfolio import NOW, PROJECT_ROOT, collect, config_for, root_path, state_of, write_lines
from tests.test_workspace_accounting import S1, S2, S3, claude_session, receipt, turn

MIRRORED = "55555555-5555-4555-8555-555555555555"
WINDOWS = "66666666-6666-4666-8666-666666666666"


class AttributionOverlayTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        base = Path(self.temporary.name)
        self.config = config_for(base, "personal", producer="producer-personal-sentinel", environment="personal", account="acct-personal-sentinel", host=None)
        windows_root = base / "personal" / "windows_claude"
        windows_root.mkdir(parents=True, exist_ok=True)
        self.config["observatory"]["roots"].append({  # type: ignore[index, union-attr]
            "root_id": "windows_claude", "vendor": "anthropic", "host_os": "windows", "path": str(windows_root),
            "backfill_timeout_seconds": 30, "incremental_timeout_seconds": 30})
        self.receipts = base / "receipts"
        self.config["observatory"]["receipt_roots"] = [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(self.receipts)}]  # type: ignore[index]
        self.config["economics"] = {"project_links": {"project_linked": "obsidian-agent"}}

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def write(self, root_id: str, session: str, cwd: str) -> None:
        write_lines(root_path(self.config, root_id) / "p" / f"{session}.jsonl", claude_session(session, cwd, [("2026-09-15T10:00:00Z", 60)]))

    def test_execution_env_names_where_work_ran_whichever_folder_kept_the_mirror(self) -> None:
        slash = chr(92)
        self.write("wsl_claude", MIRRORED, "/fixture/repo")
        self.write("windows_claude", MIRRORED, "/fixture/repo")  # the desktop app mirrors a WSL session
        self.write("windows_claude", WINDOWS, "C:" + slash + slash.join(("fixture", "repo")))
        collect(self.config)
        view = consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {"sessions": [["anthropic", MIRRORED], ["anthropic", WINDOWS]]}, now=NOW)
        rows = {row["session_id"]: row for row in view["sessions"]}
        self.assertEqual(rows[MIRRORED]["execution_env"], "wsl")
        self.assertIn(rows[MIRRORED]["host_os"], {"wsl", "windows"})  # folder choice is unchanged and not relied on
        self.assertEqual((rows[WINDOWS]["host_os"], rows[WINDOWS]["execution_env"]), ("windows", "windows"))
        counts = view["coverage"]["execution_env"]["sessions_by_folder_and_execution"]
        self.assertEqual(sum(counts.values()), 2)
        self.assertEqual(counts.get("windows:windows"), 1)
        self.assertIn("transcript folder", view["coverage"]["execution_env"]["basis"])

    def test_oa_project_overlay_maps_explicit_links_and_never_guesses(self) -> None:
        for session in (S1, S2, S3):
            self.write("wsl_claude", session, "/fixture/oa-task-workspace")  # unregistered folder: ad-hoc
        write_lines(self.receipts / "a.jsonl", [
            receipt(1, "outcome.started", "run-linked", "project_linked", session=S1), turn(2, "run-linked", "project_linked", 30, session=S1),
            receipt(3, "outcome.started", "run-unlinked", "project_unlinked", session=S2), turn(4, "run-unlinked", "project_unlinked", 20, session=S2),
            receipt(5, "outcome.started", "run-none", None, session=S3), turn(6, "run-none", None, 10, session=S3),  # type: ignore[arg-type]
            receipt(7, "outcome.started", "run-orphan", "project_linked", session="77777777-7777-4777-8777-777777777777"),
        ])
        collect(self.config)
        view = consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {"sessions": [["anthropic", S1], ["anthropic", S2], ["anthropic", S3]]}, now=NOW)
        rows = {row["session_id"]: row for row in view["sessions"]}
        linked = rows[S1]
        self.assertEqual(linked["project_id"], "ad-hoc")  # folder attribution stays
        self.assertEqual((linked["oa_attribution"]["status"], linked["oa_attribution"]["project_id"], linked["oa_attribution"]["basis"]),
                         ("mapped", "obsidian-agent", "oa_receipt"))
        self.assertEqual((rows[S2]["oa_attribution"]["status"], rows[S2]["oa_attribution"]["project_id"], rows[S2]["oa_attribution"]["unmapped_projects"]),
                         ("unmapped", None, 1))
        self.assertEqual(rows[S3]["oa_attribution"]["status"], "no_project")
        overlay = view["oa_attribution"]
        self.assertEqual((overlay["sessions"], overlay["receipt_only_sessions"]), (3, 1))
        self.assertEqual(overlay["by_status"], {"mapped": 1, "no_project": 1, "unmapped": 1})
        self.assertEqual([(p["project_id"], p["sessions"], p["folder_projects"]) for p in overlay["projects"]], [("obsidian-agent", 1, {"ad-hoc": 1})])
        connection = consumer.open_read_only(state_of(self.config) / observatory.STORE_NAME)
        try:
            stored = {row[0] for row in connection.execute("SELECT project_id FROM sessions")}
        finally:
            connection.close()
        self.assertEqual(stored, {"ad-hoc"})  # the store and therefore the public tier are not re-attributed

    def test_a_store_without_receipts_reports_the_overlay_as_not_observed(self) -> None:
        self.write("wsl_claude", S1, "/fixture/oa-task-workspace")
        collect(self.config)
        view = consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {"sessions": [["anthropic", S1]]}, now=NOW)
        self.assertEqual(view["oa_attribution"]["status"], "not-observed")
        self.assertNotIn("oa_attribution", view["sessions"][0])


if __name__ == "__main__":
    unittest.main()
