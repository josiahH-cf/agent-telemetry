"""ST-58 U3/U4: where a session's work ran, and OA's recorded Project as a restricted overlay.

Fixture values are synthetic. Neither overlay may change the folder-based
attribution that the public tier is derived from.
"""

from __future__ import annotations

import contextlib
import io
import json
import tempfile
import unittest
from pathlib import Path

import consumer
import observatory
import outcomes
from tests.test_portfolio import NOW, PROJECT_ROOT, claude_event, codex_session, collect, config_for, root_path, state_of, write_lines
from tests.test_workspace_accounting import CODEX, S1, S2, S3, claude_session, receipt, turn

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


# AT03 workflow comparison fixture. Every value is synthetic; PRIVATE_PROSE marks free text that must never cross.
FEEDBACK = {"version": 1, "start": "2026-09-14", "end": "2026-09-16", "timezone": "UTC"}
FREE_TEXT_KIND = "Fix the login bug PRIVATE_PROSE"
OVERSIZED_KIND = "workflow." + "x" * 80
PRIVATE_VALUES = ("implementation-oa", "workflow.research", "workflow.brand-new", "workflow.batch", "def-impl", "wf-legacy",
                  "PRIVATE_PROSE", "x" * 80, "intent-impl", "project_linked", "project_other")


def workflow_receipts() -> list[dict[str, object]]:
    """Seven original requests: new, legacy and mixed receipts in one file, with a retry and a delegated child."""
    r = receipt
    return [
        # Implementation through Claude Code: one retry and a delegated research child never add a request.
        r(1, "outcome.started", "run-impl", "project_linked", session=S1, parent_intent_id="intent-impl", workflow_kind="implementation-oa",
          workflow_identity="def-impl", model="claude-opus-5", effort="high", attempt_id="a1", request_origin="automation"),
        r(2, "session.bound", "run-impl", "project_linked", session=S1, attempt_id="a1"),
        r(3, "session.bound", "run-impl", "project_linked", session=S1, attempt_id="a2"),
        r(4, "outcome.started", "run-impl-child", "project_linked", session=S1, parent_outcome_id="run-impl", child_kind="delegated",
          workflow_kind="workflow.research"),
        # Research through Codex with explicit Voice evidence.
        r(5, "outcome.started", "run-research", "project_linked", session=CODEX, vendor="openai", parent_intent_id="intent-research",
          workflow_kind="workflow.research", channel="voice", model="gpt-5.6-sol"),
        # A legacy receipt (no workflow_kind), a model switch, an unmapped folder and an unlinked OA Project.
        r(6, "outcome.started", "run-legacy", "project_unlinked", session=S2, parent_intent_id="intent-legacy", workflow_identity="wf-legacy",
          model="claude-opus-5"),
        # A valid kind outside the mapping, disagreeing Projects and a mirrored session.
        r(7, "outcome.started", "run-new-kind", "project_linked", session=MIRRORED, parent_intent_id="intent-new-kind", workflow_kind="workflow.brand-new"),
        r(8, "phase.changed", "run-new-kind", "project_other", session=MIRRORED, phase="working"),
        # Free text in workflow_kind and a channel the producer declared unknown.
        r(9, "outcome.started", "run-free-text", "project_linked", session=None, parent_intent_id="intent-free", workflow_kind=FREE_TEXT_KIND,
          channel="unknown"),
        # A known kind outside the five families; the provider ran on WSL while the session's work ran in a Windows folder.
        r(10, "outcome.started", "run-batch", "project_linked", session=WINDOWS, parent_intent_id="intent-batch", workflow_kind="workflow.batch"),
        # An oversized kind.
        r(11, "outcome.started", "run-oversized", "project_linked", session=None, parent_intent_id="intent-oversized", workflow_kind=OVERSIZED_KIND),
    ]


def build_workflow_store(base: Path) -> dict[str, object]:
    slash = chr(92)
    config = config_for(base, "personal", producer="producer-personal-sentinel", environment="personal", account="acct-personal-sentinel", host=None)
    config["observatory"]["registry_paths"] = [{"path": "/fixture/repo-a", "project_id": "fixture-repo-a"}]  # type: ignore[index]
    windows_root = base / "personal" / "windows_claude"
    windows_root.mkdir(parents=True, exist_ok=True)
    config["observatory"]["roots"].append({  # type: ignore[index, union-attr]
        "root_id": "windows_claude", "vendor": "anthropic", "host_os": "windows", "path": str(windows_root),
        "backfill_timeout_seconds": 30, "incremental_timeout_seconds": 30})
    receipts = base / "receipts"
    config["observatory"]["receipt_roots"] = [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(receipts)}]  # type: ignore[index]
    config["economics"] = {"project_links": {"project_linked": "obsidian-agent", "project_other": "fixture-other"}}
    write_lines(root_path(config, "wsl_claude") / "p" / f"{S1}.jsonl", claude_session(S1, "/fixture/repo-a", [("2026-09-15T10:00:00Z", 60)]))
    switched = [claude_event(S2, f"{S2}-m0", "2026-09-15T10:00:00Z", model="claude-opus-5", input_tokens=40, output_tokens=10),
                claude_event(S2, f"{S2}-m1", "2026-09-15T10:05:00Z", model="claude-sonnet-5", input_tokens=40, output_tokens=10)]
    write_lines(root_path(config, "wsl_claude") / "p" / f"{S2}.jsonl", [{**event, "cwd": "/fixture/unregistered"} for event in switched])
    for root_id in ("wsl_claude", "windows_claude"):  # the desktop app mirrors one WSL session into the Windows folder
        write_lines(root_path(config, root_id) / "p" / f"{MIRRORED}.jsonl", claude_session(MIRRORED, "/fixture/repo-a", [("2026-09-15T10:00:00Z", 30)]))
    write_lines(root_path(config, "windows_claude") / "p" / f"{WINDOWS}.jsonl",
                claude_session(WINDOWS, "C:" + slash + slash.join(("fixture", "repo")), [("2026-09-15T10:00:00Z", 20)]))
    write_lines(root_path(config, "wsl_codex") / "2026" / f"{CODEX}.jsonl",
                codex_session(CODEX, [("2026-09-15T10:00:00Z", {"input_tokens": 90, "output_tokens": 10})]))
    write_lines(receipts / "a.jsonl", workflow_receipts())
    collect(config)
    return config


def feedback(config: dict[str, object], scope: dict[str, object] | None = None) -> dict[str, object]:
    return consumer.consumer_view(PROJECT_ROOT, state_of(config), {"feedback": {**FEEDBACK, **(scope or {})}}, now=NOW)["feedback"]  # type: ignore[return-value]


class WorkflowComparisonTests(unittest.TestCase):
    """AT03: workflow, client, execution environment and project evidence stay separate, with named gaps."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        cls.config = build_workflow_store(Path(cls.temporary.name))
        cls.view = feedback(cls.config)
        cls.comparison = cls.view["workflow_comparison"]

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    def dimension(self, name: str) -> dict[str, object]:
        return self.comparison["dimensions"][name]  # type: ignore[index, return-value]

    def test_grouping_keeps_the_request_population_and_generation(self) -> None:
        lineage = self.view["request_lineage"]
        self.assertEqual((lineage["eligible"], self.comparison["requests"], self.comparison["population"]), (7, 7, 7))
        self.assertEqual(self.comparison["requests_digest"], lineage["requests_digest"])
        self.assertEqual(lineage["identities"]["retries"], 1)  # the retry and the child are visible but add no request
        for name, dimension in self.comparison["dimensions"].items():
            with self.subTest(dimension=name):
                self.assertEqual(sum(dimension["groups"].values()), 7)
                self.assertEqual(dimension["classified"] + dimension["unknown"], 7)
        self.assertEqual(sum(group["requests"] for group in self.comparison["groups"]), 7)
        self.assertTrue(all(type(group[key]) is int for group in self.comparison["groups"]
                            for key in ("requests", "outcomes", "attempts", "retries", "requests_with_verified_delivery")))
        again = feedback(self.config)
        self.assertEqual(again["generation"], self.view["generation"])
        self.assertEqual(again["workflow_comparison"], self.comparison)

    def test_families_keep_unknown_and_other_known_distinct_with_reasons(self) -> None:
        family = self.dimension("workflow_family")
        self.assertEqual(family["groups"], {"research": 1, "implementation": 1, "writing": 0, "planning": 0, "administration": 0,
                                            "other_known": 1, "unknown": 4, "multiple": 0})
        self.assertEqual(family["unknown_by_reason"], {"declared_invalid": 2, "not_declared": 1, "unmapped_kind": 1})
        self.assertEqual(self.comparison["mapping"]["version"], outcomes.WORKFLOW_FAMILY_MAPPING_VERSION)
        self.assertEqual(self.comparison["definition_id"]["by_state"], {"declared": 2, "multiple": 0, "declared_invalid": 0, "not_declared": 5})
        self.assertEqual(self.comparison["producer_support"]["workflow_kind"]["status"], "observed")

    def test_implementation_and_research_compare_across_codex_and_claude_code(self) -> None:
        rows = {(g["workflow_family"], g["provider"], g["client"]): g for g in self.comparison["groups"]}
        self.assertEqual(rows[("implementation", "anthropic", "Claude Code")]["requests"], 1)
        self.assertEqual(rows[("implementation", "anthropic", "Claude Code")]["retries"], 1)
        self.assertEqual(rows[("research", "openai", "Codex")]["requests"], 1)
        self.assertEqual(self.dimension("provider")["groups"], {"anthropic": 4, "openai": 1, "unknown": 2})
        self.assertEqual(self.dimension("originating_system")["groups"], {"obsidian-agent": 7})

    def test_channel_needs_explicit_evidence(self) -> None:
        channel = self.dimension("channel")
        self.assertEqual(channel["groups"], {"voice": 1, "unknown": 6})
        self.assertEqual(channel["unknown_by_reason"], {"declared_unknown": 1, "no_source_evidence": 5})
        self.assertEqual(channel["observation"], "declared")

    def test_requested_and_observed_models_stay_distinct_across_a_model_switch(self) -> None:
        requested, observed = self.dimension("requested_model"), self.dimension("observed_model")
        self.assertEqual(requested["groups"].get("claude-opus-5"), 2)  # the legacy request asked for one model
        self.assertEqual(observed["multiple"], 1)                      # its transcript switched models
        self.assertEqual(self.comparison["model_switch_requests"], 1)
        self.assertEqual((requested["observation"], observed["observation"]), ("declared", "observed"))

    def test_host_execution_folder_and_projects_are_separate_facts(self) -> None:
        self.assertEqual(self.dimension("host")["groups"], {"wsl": 7})
        execution = self.dimension("execution_environment")
        self.assertEqual(execution["groups"], {"windows": 1, "wsl": 4, "unknown": 2})  # the mirrored session counts once
        self.assertEqual(execution["unknown_by_reason"], {"no_bound_session": 2})
        folder = self.dimension("folder_project")["groups"]
        self.assertEqual(folder.get("fixture-repo-a"), 2)
        self.assertEqual(folder.get("ad-hoc"), 3)  # unmapped folders stay a measured bucket, not a guessed project
        oa = self.dimension("oa_project")
        self.assertEqual(oa["groups"], {"obsidian-agent": 5, "multiple": 1, "unknown": 1})  # disagreeing Projects are never resolved
        self.assertEqual(oa["unknown_by_reason"], {"unmapped_project": 1})
        self.assertIn("multiple", self.dimension("folder_project")["basis"] + self.comparison["basis"])

    def test_private_values_never_reach_the_public_tier_or_logs(self) -> None:
        import collect
        from contextlib import closing
        from tests.test_observatory import loop_snapshot

        state = state_of(self.config)
        out = Path(self.temporary.name) / "public"
        (out / "data" / "history").mkdir(parents=True)
        import shutil
        shutil.copytree(PROJECT_ROOT / "data" / "schema", out / "data" / "schema")
        errors = io.StringIO()
        with contextlib.redirect_stderr(errors), closing(observatory.connect_store(state / observatory.STORE_NAME)) as connection:
            summary = observatory.public_summary(connection)
            public, _local = outcomes.public_rows(connection)
            detail = str(connection.execute("SELECT group_concat(coalesce(detail_code,''), ';') FROM receipt_roots").fetchone()[0])
        snapshot = loop_snapshot()
        snapshot.update({"generated_at": NOW.isoformat(), "collection": {"date": NOW.date().isoformat()}, "_observatory_state_root": str(state)})
        snapshot["metrics"]["observatory"] = summary
        with contextlib.redirect_stderr(errors):
            collect.write_outputs(snapshot, out)
        published = "\n".join(path.read_text(encoding="utf-8") for path in sorted((out / "data").rglob("*")) if path.is_file() and path.suffix in {".js", ".json", ".jsonl"}
                              and "schema" not in path.parts)
        self.assertIn("outc-", json.dumps(public))  # the outcomes were published as counts and enums
        for value in PRIVATE_VALUES + (FREE_TEXT_KIND,):
            with self.subTest(value=value[:24]):
                self.assertNotIn(value, json.dumps(public))
                self.assertNotIn(value, published)
                self.assertNotIn(value, detail)
                self.assertNotIn(value, errors.getvalue())
        self.assertNotIn("workflow_kind", json.dumps(public))

    def test_non_text_settings_read_as_invalid_without_failing_the_read(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            config = build_workflow_store(Path(temporary))
            receipts = Path(temporary) / "receipts"
            write_lines(receipts / "b.jsonl", [receipt(20, "outcome.started", "run-odd", "project_linked", session=None, parent_intent_id="intent-odd",
                                                       client=7, model=5.5, effort=3, workflow_identity=9, note="PRIVATE_PROSE")])
            collect(config)
            view = feedback(config)
        comparison = view["workflow_comparison"]
        self.assertEqual(comparison["requests"], 8)
        self.assertEqual(comparison["dimensions"]["client"]["unknown_by_reason"], {"declared_invalid": 1})
        self.assertEqual(comparison["dimensions"]["requested_model"]["unknown_by_reason"].get("declared_invalid"), 1)
        self.assertEqual(comparison["dimensions"]["requested_effort"]["unknown_by_reason"].get("declared_invalid"), 1)
        self.assertEqual(comparison["definition_id"]["by_state"]["declared_invalid"], 1)
        self.assertNotIn("PRIVATE_PROSE", json.dumps(view))

    def test_default_read_has_no_comparison_and_no_store_is_null(self) -> None:
        default = consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {}, now=NOW)
        self.assertNotIn("feedback", default)
        self.assertNotIn("workflow_comparison", json.dumps(default))
        empty = consumer.consumer_view(PROJECT_ROOT, Path(self.temporary.name) / "no-store", {"feedback": {"version": 1}}, now=NOW)
        self.assertIsNone(empty["feedback"]["workflow_comparison"])


if __name__ == "__main__":
    unittest.main()
