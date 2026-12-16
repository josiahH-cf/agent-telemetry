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

    def test_a_producer_that_emits_no_upstream_reference_is_a_named_coverage_gap(self) -> None:
        """AT06 on legacy receipts: no link is invented from shared sessions, folders or Projects; the missing fields are named."""
        downstream = self.view["downstream_use"]
        # Until the producer emits the reference fields its links are not observed (null), never an observed zero.
        self.assertIsNone(downstream["totals"]["links"])
        self.assertEqual(downstream["links_by_state"], {"verified": None, "possible": None, "rejected": None})
        support = downstream["coverage"]["producer_support"]["obsidian-agent"]
        self.assertEqual(support["status"], "not_emitted")
        self.assertEqual(support["fields_needed"], ["upstream_outcome_id", "upstream_result_version", "use_id"])
        gap = next(row for row in downstream["coverage"]["gaps"] if row["reason"] == "reference_fields_not_emitted")
        self.assertEqual((gap["field"], gap["owner"]), ("upstream_outcome_id", "obsidian-agent"))
        self.assertEqual(downstream["requests_digest"], self.view["request_lineage"]["requests_digest"])


# AT06 cross-project enablement. Every value is synthetic; receipts go through the real restricted receipt path.
from tests.test_workspace_accounting import (  # noqa: E402
    AT06_FEEDBACK, T, at06_feedback, at06_store, duplicate_link_rows, implementation_rows, owner_timing, research_rows,
    second_receiver_rows, use_reference)


def receiver(seq: int, outcome: str, project: str, intent: str, *, upstream: str | None = "run-up", version: str | None = "uv1",
             use_id: str | None = None, state: str | None = "verified", reference_at: str = "09:05:00Z", **extra: object) -> list[dict[str, object]]:
    """A receiving outcome that started at 09:00, referenced an upstream result and was (optionally) delivered by 10:00."""
    rows = [receipt(seq, "outcome.started", outcome, project, session=None, at=T + "09:00:00Z", parent_intent_id=intent)]
    reference_time = reference_at if "T" in reference_at else T + reference_at
    rows.append(use_reference(seq + 1, outcome, project, upstream, version, use_id if use_id is not None else f"use-{outcome}",
                              session=None, at=reference_time, **extra))
    if state:
        rows.append(owner_timing(seq + 2, outcome, T + "09:00:00Z", T + "10:00:00Z", state))
    return rows


def rejection_rows() -> list[dict[str, object]]:
    """One valid upstream result (run-up, uv1, project_research) and one receiving request per acceptance case."""
    r = receipt
    produced = lambda seq, outcome, project, at, version: r(seq, "result.produced", outcome, project, session=None, at=T + at,
                                                            status="succeeded", result_version=version)
    started = lambda seq, outcome, project, at, intent: r(seq, "outcome.started", outcome, project, session=None, at=T + at, parent_intent_id=intent)
    rows = [started(1, "run-up", "project_research", "08:00:00Z", "intent-up"), produced(2, "run-up", "project_research", "08:30:00Z", "uv1")]
    rows += receiver(10, "run-ok", "project_impl", "intent-ok")
    # A self-link: the outcome names its own result.
    rows += [produced(20, "run-self", "project_impl", "09:01:00Z", "sv1")] + receiver(21, "run-self", "project_impl", "intent-self", upstream="run-self", version="sv1")
    # A cycle: each of two projects claims the other's result enabled it.
    rows += [produced(30, "run-cyc-a", "project_impl", "09:00:00Z", "ca1"), produced(31, "run-cyc-b", "project_second", "09:00:00Z", "cb1")]
    rows += receiver(32, "run-cyc-a", "project_impl", "intent-cyc-a", upstream="run-cyc-b", version="cb1", reference_at="09:10:00Z")
    rows += receiver(35, "run-cyc-b", "project_second", "intent-cyc-b", upstream="run-cyc-a", version="ca1", reference_at="09:10:00Z")
    # Correlation only: another project's verified work at the same time, with no structured reference.
    rows += [started(40, "run-corr", "project_second", "09:00:00Z", "intent-corr"), owner_timing(41, "run-corr", T + "09:00:00Z", T + "10:00:00Z")]
    # Reversed order: the use predates the upstream version it names.
    rows += [started(50, "run-late-up", "project_research", "08:00:00Z", "intent-late-up"), produced(51, "run-late-up", "project_research", "09:30:00Z", "lv1")]
    rows += receiver(52, "run-rev", "project_impl", "intent-rev", upstream="run-late-up", version="lv1")
    # A stale version: tv1 was superseded by tv2 before the use.
    rows += [started(60, "run-two-ver", "project_research", "07:00:00Z", "intent-two-ver"), produced(61, "run-two-ver", "project_research", "08:00:00Z", "tv1"),
             produced(62, "run-two-ver", "project_research", "08:30:00Z", "tv2")]
    rows += receiver(63, "run-stale", "project_impl", "intent-stale", upstream="run-two-ver", version="tv1")
    rows += receiver(70, "run-unattr", "project_unlinked", "intent-unattr")      # the receiving Project is not mapped
    rows += receiver(80, "run-same", "project_research", "intent-same")          # the same project as the upstream
    rows += receiver(90, "run-fail", "project_impl", "intent-fail", state="failed")
    rows += receiver(100, "run-future", "project_impl", "intent-future", reference_at="2026-09-16T13:00:00Z")  # after the read
    rows += receiver(110, "run-unverified", "project_impl", "intent-unverified", state=None)
    rows += receiver(120, "run-nover", "project_impl", "intent-nover", version=None)
    rows += [r(130, "outcome.started", "run-nouse", "project_impl", session=None, at=T + "09:00:00Z", parent_intent_id="intent-nouse"),
             r(131, "phase.changed", "run-nouse", "project_impl", session=None, at=T + "09:05:00Z", upstream_outcome_id="run-up",
               upstream_result_version="uv1"), owner_timing(132, "run-nouse", T + "09:00:00Z", T + "10:00:00Z")]
    rows += receiver(140, "run-ghost", "project_impl", "intent-ghost", upstream="run-missing", version="mv1")
    rows += receiver(150, "run-free", "project_impl", "intent-free", upstream="the research report PRIVATE_PROSE")  # free text never joins
    rows += receiver(160, "run-notused", "project_impl", "intent-notused", observed_use="not-used")
    return rows


class CrossProjectEnablementTests(unittest.TestCase):
    """AT06: directed links come only from structured producer references to a verified result in a distinct, resolved project."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        base = Path(cls.temporary.name)
        cls.config = at06_store(base / "many", research_rows() + implementation_rows() + duplicate_link_rows() + second_receiver_rows())
        cls.feedback = at06_feedback(cls.config)
        cls.view = cls.feedback["downstream_use"]
        cls.rejections = at06_store(base / "rejections", rejection_rows(), {})
        cls.rejected = at06_feedback(cls.rejections)["downstream_use"]

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    @staticmethod
    def link(view: dict[str, object], request_id: str) -> dict[str, object]:
        return next(row for row in view["detail"] if row["receiving_request_id"] == request_id)  # type: ignore[index, union-attr]

    def test_research_enables_two_projects_as_two_verified_links_and_two_receiving_results(self) -> None:
        view = self.view
        self.assertEqual(view["status"], "observed")
        totals = view["totals"]
        self.assertEqual((totals["links"], totals["receiving_results"], totals["upstream_results"], totals["upstream_outcomes"]), (2, 2, 1, 1))
        self.assertEqual((totals["link_identities"], totals["reference_receipts"]), (2, 3))  # the duplicate link is one link
        self.assertEqual((totals["upstream_projects"], totals["receiving_projects"]), (1, 2))
        self.assertEqual(view["links_by_state"], {"verified": 2, "possible": 0, "rejected": 0})
        self.assertEqual(view["enablement"]["direct"], 2)
        self.assertEqual(view["enablement"]["attested_benefit"], 1)  # only run-impl's use carries an authenticated benefit
        self.assertEqual(view["enablement"]["possible"], 0)
        self.assertFalse(view["transitive_value_inferred"])
        impl, second = self.link(view, "intent-impl"), self.link(view, "intent-second")
        for row in (impl, second):
            self.assertEqual((row["state"], row["reason"], row["upstream_outcome_id"], row["upstream_result_version"]),
                             ("verified", None, "run-research", "rv1"))
            self.assertEqual((row["upstream_project"], row["upstream_attribution"]), ("proj-f2d91d0e", "exact"))
            self.assertEqual(row["receiving_delivery"], "verified")
        self.assertEqual((impl["receiving_project"], second["receiving_project"]), ("obsidian-agent", "obsidian-system"))
        self.assertEqual((impl["use_ids"], impl["reference_receipts"], impl["benefit"]), (["use-impl"], 2, "attested"))
        self.assertEqual(second["benefit"], "unknown")
        self.assertEqual(impl["used_at"], T + "09:05:00Z")
        self.assertEqual(impl["upstream_produced_at"], T + "08:30:00Z")
        # The view uses the same request population as every other feedback section.
        lineage = self.feedback["request_lineage"]
        self.assertEqual((view["eligible"], view["requests_digest"]), (lineage["eligible"], lineage["requests_digest"]))

    def test_repeated_import_and_re_read_change_nothing(self) -> None:
        collect(self.config)
        again = at06_feedback(self.config)["downstream_use"]
        self.assertEqual(again["totals"], self.view["totals"])
        self.assertEqual(again["detail"], self.view["detail"])
        self.assertEqual(again["acquisition"]["upstream"], self.view["acquisition"]["upstream"])

    def test_each_unsupported_claim_is_rejected_or_left_unverified_with_one_reason(self) -> None:
        view = self.rejected
        states = {row["receiving_request_id"]: (row["state"], row["reason"]) for row in view["detail"]}
        expected = {
            "intent-ok": ("verified", None),
            "intent-self": ("rejected", "self_link"),
            "intent-cyc-a": ("rejected", "cyclic_link"), "intent-cyc-b": ("rejected", "cyclic_link"),
            "intent-rev": ("rejected", "reversed_order"),
            "intent-stale": ("rejected", "stale_version"),
            "intent-unattr": ("rejected", "unsupported_attribution"),
            "intent-same": ("rejected", "same_project"),
            "intent-fail": ("rejected", "downstream_failed"),
            "intent-notused": ("rejected", "declared_not_used"),
            "intent-unverified": ("possible", "receiving_not_verified"),
            "intent-nover": ("possible", "missing_upstream_version"),
            "intent-nouse": ("possible", "missing_use_id"),
            "intent-ghost": ("possible", "unresolved_upstream"),
        }
        self.assertEqual(states, expected)
        self.assertNotIn("intent-corr", states)   # correlation alone never forms a link
        self.assertNotIn("intent-future", states)  # the reference is timed after the read's cutoff
        self.assertNotIn("intent-free", states)    # a free-text upstream was dropped at ingestion and joins nothing
        self.assertEqual(view["links_by_state"], {"verified": 1, "possible": 4, "rejected": 9})
        self.assertEqual(sum(view["rejected_by_reason"].values()), 9)
        self.assertEqual(sum(view["possible_by_reason"].values()), 4)
        self.assertEqual(view["totals"]["links"], 1)
        self.assertEqual(view["enablement"], {**view["enablement"], "direct": 1, "possible": 4, "attested_benefit": 0})
        coverage = view["coverage"]
        self.assertEqual(coverage["references_after_cutoff"], 1)
        gaps = {(gap["field"], gap["reason"]): gap["count"] for gap in coverage["gaps"]}
        self.assertEqual(gaps, {("upstream_outcome_id", "reference_without_upstream_outcome"): 1,
                                ("upstream_result_version", "reference_without_version"): 1,
                                ("use_id", "reference_without_use_id"): 1})
        self.assertTrue(all(gap["owner"] == "obsidian-agent" for gap in coverage["gaps"]))
        self.assertEqual(coverage["producer_support"]["obsidian-agent"]["status"], "observed")
        self.assertNotIn("PRIVATE_PROSE", json.dumps(view))

    def test_removing_the_explicit_use_link_leaves_no_verified_downstream_benefit(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            config = at06_store(Path(temporary), research_rows() + implementation_rows(reference=False))
            feedback = at06_feedback(config)
        view = feedback["downstream_use"]
        # No reference was ever emitted, so links and enablement are not observed (null); the stated benefit is still counted.
        self.assertEqual((view["totals"]["links"], view["enablement"]["direct"], view["enablement"]["attested_benefit"]), (None, None, None))
        self.assertEqual(view["benefit"]["without_use_link"], 1)
        self.assertEqual(view["acquisition"]["status"], "no_verified_links")
        # The receiving request's own stated benefit stays an AT05 fact; it never becomes cross-project benefit.
        result = next(row for row in feedback["result_evidence"]["detail"] if row["request_id"] == "intent-impl")
        self.assertEqual(result["benefit"]["state"], "stated")

    def test_future_evidence_never_joins_an_earlier_cutoff(self) -> None:
        early = at06_feedback(self.config, {"as_of": T + "09:02:00Z"})["downstream_use"]
        self.assertIsNone(early["totals"]["links"])  # no reference is visible yet at 09:02: links are not observed, not zero
        self.assertEqual(early["coverage"]["references_after_cutoff"], 3)
        middle = at06_feedback(self.config, {"as_of": T + "10:30:00Z"})["downstream_use"]
        # By 10:30 both uses are visible, but only run-second's delivery (10:00) has arrived.
        states = {row["receiving_request_id"]: (row["state"], row["reason"]) for row in middle["detail"]}
        self.assertEqual(states, {"intent-second": ("verified", None), "intent-impl": ("possible", "receiving_not_verified")})
        self.assertEqual(middle["benefit"]["attested"], 0)

    def test_default_reads_carry_no_downstream_section(self) -> None:
        default = consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {}, now=NOW)
        self.assertNotIn("feedback", default)
        self.assertNotIn("downstream_use", json.dumps(default))
        self.assertNotIn("upstream_result_version", json.dumps(default))
        empty = consumer.consumer_view(PROJECT_ROOT, Path(self.temporary.name) / "no-store", {"feedback": {"version": 1}}, now=NOW)
        self.assertIsNone(empty["feedback"]["downstream_use"])


if __name__ == "__main__":
    unittest.main()
