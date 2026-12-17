"""TQ read path: the consumer's usage read stays byte-identical while reading far less (TQ-R02..R05, R07, R08).

Parity of every recorded scope is in ``test_store_rollup.py``; these checks pin the read-path
changes on the same test-built store. No repository data file is read.
"""

from __future__ import annotations

import ast
import contextlib
import io
import json
import re
import shutil
import sqlite3
import sys
import unittest
from pathlib import Path
from unittest import mock

import consumer
import economics
import observatory
import outcome_quality
from tests import consumer_fixture as fixture
from tests.consumer_fixture import EXPECTED, FixtureStore, printed
from tools.consumer_profile import normalize_sql

SESSION_PLAN = "SEARCH sessions USING INDEX sqlite_autoindex_sessions_1 (session_key=?)"
# Inside a consumer read every caller shares this one statement: each session's whole row, once.
READ_LOOKUP = "SELECT * FROM sessions WHERE session_key=? AND vendor=? AND session_id=?"
LOOKUP = re.compile(r"SELECT (.+) FROM sessions WHERE session_key=\? AND vendor=\? AND session_id=\?")
ROOT = Path(__file__).resolve().parents[1]

# Every caller of ``observatory.session_row``, each called alone (outside a consumer read) on the fixture
# store; the phase union also reaches the managed-session lookup and outcome_fields the outcome items' lookup.
LONE_CALLERS = {
    "consumer.oa_attribution_view": consumer.oa_attribution_view,
    "consumer.sessions_view": lambda connection: consumer.sessions_view(connection, [("anthropic", fixture.S1), ("anthropic", fixture.S4), ("openai", fixture.C1)]),
    "consumer.top_sessions_view": lambda connection: consumer.top_sessions_view(connection, {"day": "2026-09-15"}),
    "outcome_quality.quality_view": outcome_quality.quality_view,
    "outcome_quality.phase_usage_union": lambda connection: outcome_quality.phase_usage_union(connection, ["run-four"]),
    "outcome_quality.feature_history_view": lambda connection: outcome_quality.feature_history_view(connection, {"feature_ids": ["feat-a"], "milestone_outcome_ids": ["ms-1"]}),
    "economics.outcome_fields": economics.outcome_fields,
}


def lookup_sites() -> set[tuple[str, int]]:
    """Each (module, line) of the product code that calls ``observatory.session_row``."""
    sites: set[tuple[str, int]] = set()
    for path in sorted([*ROOT.glob("*.py"), *ROOT.glob("tools/*.py")]):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if (isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute) and node.func.attr == "session_row"
                    and isinstance(node.func.value, ast.Name) and node.func.value.id == "observatory"):
                sites.add((path.relative_to(ROOT).as_posix(), node.lineno))
    return sites


def session_reads(connection: sqlite3.Connection, statements: list[str]) -> list[tuple[str, list[str]]]:
    """Each traced statement whose query plan reads the sessions table, with that plan."""
    found = []
    for sql in statements:
        if sql.split(" ", 1)[0].upper() not in ("SELECT", "WITH"):
            continue
        plan = [str(row[3]) for row in connection.execute(f"EXPLAIN QUERY PLAN {sql}")]
        if any(re.match(r"(?:SEARCH|SCAN) sessions\b", line) for line in plan):
            found.append((sql, plan))
    return found


class KeyedLookupTests(FixtureStore):
    def reads(self) -> list[list[str]]:
        """Each recorded scope's statements, one list per consumer read."""
        reads: list[list[str]] = []
        connect = sqlite3.connect

        def traced(*args: object, **kwargs: object) -> sqlite3.Connection:
            connection = connect(*args, **kwargs)  # type: ignore[arg-type]
            connection.set_trace_callback(lambda sql: reads[-1].append(" ".join(sql.split())))
            return connection

        with mock.patch.object(sqlite3, "connect", traced):
            for scope in fixture.SCOPES.values():
                reads.append([])
                printed(self.project, self.state, scope)
        return reads

    def test_inside_a_read_each_session_lookup_is_the_one_keyed_statement_once_per_session(self) -> None:
        reads = self.reads()
        plans = sqlite3.connect(f"file:{self.store}?mode=ro", uri=True)
        try:
            for name, read in zip(fixture.SCOPES, reads):
                full, lookups = 0, []
                for sql, plan in session_reads(plans, read):
                    # The read's one unfiltered pass over the table; every other statement on it is a lookup.
                    if plan == ["SCAN sessions"] and " WHERE " not in normalize_sql(sql).upper():
                        full += 1
                        continue
                    self.assertEqual((normalize_sql(sql), plan), (READ_LOOKUP, [SESSION_PLAN]), name)
                    lookups.append(sql)
                self.assertLessEqual(full, 1, name)
                # The traced text carries each lookup's key, so a repeated text is one session fetched twice.
                self.assertGreater(len(set(lookups)), 1, f"{name}: too few sessions looked up to compare")
                self.assertEqual(len(lookups), len(set(lookups)), f"{name}: a session row was fetched twice in one read")
        finally:
            plans.close()

    def test_outside_a_read_each_caller_reads_its_own_columns_on_the_keyed_plan(self) -> None:
        helper = observatory.session_row
        calls: list[tuple[tuple[str, int], str, bool]] = []

        def recorded(connection: sqlite3.Connection, vendor: object, session_id: object, columns: str = "*") -> sqlite3.Row | None:
            caller = sys._getframe(1)
            site = (Path(caller.f_code.co_filename).resolve().relative_to(ROOT).as_posix(), caller.f_lineno)
            calls.append((site, " ".join(columns.split()), observatory.in_read_scope(connection)))
            return helper(connection, vendor, session_id, columns)

        exercised: set[tuple[str, int]] = set()
        plans = sqlite3.connect(f"file:{self.store}?mode=ro", uri=True)
        try:
            with mock.patch.object(observatory, "session_row", recorded):
                for name, call in LONE_CALLERS.items():
                    calls.clear()
                    statements: list[str] = []
                    connection = consumer.open_read_only(self.store)
                    connection.set_trace_callback(lambda sql: statements.append(" ".join(sql.split())))
                    try:
                        call(connection)
                    finally:
                        connection.close()
                    self.assertTrue(calls, f"{name} looked up no session")
                    self.assertEqual([scoped for _site, _columns, scoped in calls if scoped], [], f"{name} looked up inside a read")
                    read = set()
                    for sql, plan in session_reads(plans, statements):
                        match = LOOKUP.fullmatch(normalize_sql(sql))
                        self.assertIsNotNone(match, f"{name}: {normalize_sql(sql)} is not a keyed lookup")
                        self.assertEqual(plan, [SESSION_PLAN], f"{name}: {normalize_sql(sql)}")
                        read.add(match.group(1))  # type: ignore[union-attr]
                    # Alone, every statement the caller runs on the table is a keyed lookup of the columns it asked for.
                    self.assertEqual(read, {columns for _site, columns, _scoped in calls}, name)
                    exercised.update(site for site, _columns, _scoped in calls)
        finally:
            plans.close()
        self.assertEqual(exercised, lookup_sites(), "every session lookup site is exercised outside a read")

    def test_a_lone_caller_still_reads_only_its_columns(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            row = observatory.session_row(connection, "anthropic", fixture.S1, "project_code")
            self.assertEqual(row.keys(), ["project_code"])
            with observatory.read_scope(connection):
                first = observatory.session_row(connection, "anthropic", fixture.S1, "project_code")
                self.assertIs(observatory.session_row(connection, "anthropic", fixture.S1), first)
                self.assertEqual(first["project_code"], row["project_code"])
        finally:
            connection.close()

    def test_the_helper_answers_exactly_the_old_lookup(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            for vendor, session in (("anthropic", fixture.S1), ("openai", fixture.C1), ("anthropic", fixture.S5), ("openai", fixture.S1)):
                old = connection.execute("SELECT * FROM sessions WHERE vendor=? AND session_id=?", (vendor, session)).fetchone()
                new = observatory.session_row(connection, vendor, session)
                self.assertEqual(None if old is None else tuple(old), None if new is None else tuple(new))
            self.assertIsNone(observatory.session_row(connection, "anthropic", None))
        finally:
            connection.close()


class ReadPassTests(FixtureStore):
    """TQ-R04: the passes the reference profile named run once, sort nothing, or not at all in a consumer read."""

    def traced(self, scope: dict[str, object]) -> list[str]:
        seen: list[str] = []
        connect = sqlite3.connect

        def traced(*args: object, **kwargs: object) -> sqlite3.Connection:
            connection = connect(*args, **kwargs)  # type: ignore[arg-type]
            connection.set_trace_callback(lambda sql: seen.append(normalize_sql(sql)))
            return connection

        with mock.patch.object(sqlite3, "connect", traced):
            text, _ = printed(self.project, self.state, scope)
        self.assertGreater(len(text), 0)
        return seen

    def test_each_named_pass_runs_at_most_once_and_the_unread_summary_parts_not_at_all(self) -> None:
        receipt = normalize_sql(outcome_quality.RECEIPT_QUERY)
        for name, scope in fixture.SCOPES.items():
            with self.subTest(scope=name):
                statements = self.traced(scope)
                self.assertEqual([sql for sql in statements if "quick_check" in sql or "strftime(" in sql], [])
                self.assertEqual([sql for sql in statements if sql.startswith("SELECT event_id,evidence_digest,record_json FROM outcome_events")], [])
                self.assertLessEqual(statements.count(receipt), 1)
                self.assertLessEqual(sum("FROM outcome_events WHERE native_session_id IS NOT NULL" in sql for sql in statements), 1)
                self.assertEqual([sql for sql in statements if "FROM usage_observations WHERE vendor=? AND session_id=?" in sql], [])

    def test_the_ordered_receipt_pass_walks_its_index_without_sorting(self) -> None:
        connection = sqlite3.connect(f"file:{self.store}?mode=ro", uri=True)
        try:
            plan = [row[3] for row in connection.execute(f"EXPLAIN QUERY PLAN {outcome_quality.RECEIPT_QUERY}")]
        finally:
            connection.close()
        self.assertEqual(plan, ["SCAN outcome_events USING INDEX outcome_events_order"])

    def test_the_economics_subset_equals_the_public_summary_fields(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            full, subset = observatory.public_summary(connection), observatory.economics_summary(connection)
        finally:
            connection.close()
        self.assertEqual(subset["source_roots"], full["source_roots"])
        self.assertEqual(subset["projects"], [{key: row[key] for key in ("project_id", "project_code", "public_label", "category")} for row in full["projects"]])

    def test_the_memo_lives_only_inside_one_read(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            with outcome_quality.read_scope(connection):
                self.assertIs(outcome_quality._outcome_records(connection), outcome_quality._outcome_records(connection))
            self.assertIsNot(outcome_quality._outcome_records(connection), outcome_quality._outcome_records(connection))
            self.assertEqual(outcome_quality._READS, {})
        finally:
            connection.close()


class OneMapPerReadTests(FixtureStore):
    def test_reporting_and_forecasts_build_the_managed_map_once(self) -> None:
        calls = []
        original = outcome_quality._managed_sessions

        def counted(*args: object, **kwargs: object) -> object:
            calls.append(1)
            return original(*args, **kwargs)

        with mock.patch.object(outcome_quality, "_managed_sessions", counted):
            text, _ = printed(self.project, self.state, fixture.SCOPES["forecast_comparisons"])
        self.assertEqual(len(calls), 1)
        self.assertParity("forecast_comparisons", text)
        view = json.loads(text)
        self.assertEqual(view["forecasting"]["coverage"]["observations"], 1)
        self.assertEqual(view["economics"]["workspace"]["status"], "current")

    def test_each_reader_still_works_alone(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            alone = outcome_quality.accounting_view(connection, reporting=fixture.REPORTING, days=30, now=fixture.NOW)
            shared = outcome_quality.accounting_view(connection, reporting=fixture.REPORTING, days=30, now=fixture.NOW,
                                                     managed=outcome_quality.ManagedSessions(connection))
        finally:
            connection.close()
        self.assertEqual(alone, shared)


class ReaderRollupTests(FixtureStore):
    def test_the_readers_agree_whether_usage_comes_from_the_rollup_or_rows(self) -> None:
        # One more S1 row whose day is missing altogether, then a derived refresh.
        self.write(observatory.OBSERVATION_INSERT, ("eadb9c834b0cfec9", "f" * 64, fixture.S1, "anthropic", "wsl", None, None, "claude-opus-5", 4, 0, 1, 0, 2, 0, 3, 0, None))
        connection = sqlite3.connect(self.store)
        connection.row_factory = sqlite3.Row
        try:
            with connection:
                observatory.refresh_managed_rollup(connection)
        finally:
            connection.close()
        connection = consumer.open_read_only(self.store)
        try:
            from_rollup = outcome_quality._managed_sessions(connection)
            with mock.patch.object(outcome_quality, "_rollup_usage", return_value={}):
                from_rows = outcome_quality._managed_sessions(connection)
        finally:
            connection.close()
        self.assertEqual(from_rollup.row_reads, 0)
        self.assertEqual(from_rows.row_reads, 4)
        for key, session in from_rows.items():
            if session["status"] != "observed":
                continue
            other = from_rollup[key]
            for bounds in ((None, "2026-09-16"), ("2026-09-15", "2026-09-16"), ("2026-09-14", "2026-09-14"), ("2026-08-01", "2026-09-13"), (None, "unknown")):
                self.assertEqual(outcome_quality._in_range(other, *bounds), outcome_quality._in_range(session, *bounds), (key, bounds))
            self.assertEqual(outcome_quality._session_classes(other), outcome_quality._session_classes(session))
            self.assertEqual(outcome_quality._session_latest(other), outcome_quality._session_latest(session))


class StaleOrMissingRollupTests(FixtureStore):
    def refreshed_copy(self) -> Path:
        copy = self.base / "refreshed"
        shutil.copytree(self.state, copy)
        connection = sqlite3.connect(copy / observatory.STORE_NAME)
        connection.row_factory = sqlite3.Row
        try:
            with connection:
                observatory.refresh_managed_rollup(connection)
        finally:
            connection.close()
        return copy

    def test_a_store_at_the_earlier_version_answers_the_same(self) -> None:
        connection = sqlite3.connect(self.store)
        try:
            with connection:
                for (name, kind) in connection.execute("SELECT name, type FROM sqlite_master WHERE name LIKE 'managed_usage%'").fetchall():
                    connection.execute(f"DROP {kind.upper()} {name}")
                connection.execute(f"PRAGMA user_version={observatory.STORE_SCHEMA_VERSION - 1}")
        finally:
            connection.close()
        for name in ("reporting", "forecast_comparisons"):
            text, error = printed(self.project, self.state, fixture.SCOPES[name])
            self.assertParity(name, text)
            self.assertEqual(len(error.splitlines()), 1)
            self.assertIn("4 managed sessions", error)

    def test_a_scan_committed_without_its_rebuild_answers_like_a_current_rollup(self) -> None:
        self.write(observatory.OBSERVATION_INSERT, ("062cabcacfaa6f07", "e" * 64, fixture.S2, "anthropic", "wsl", "2026-09-16", "2026-09-16T09:00:00Z", "claude-opus-5", 9, 0, 0, 0, 0, 0, 1, 0, None))
        current = self.refreshed_copy()
        for name in ("reporting", "forecast_comparisons"):
            stale, error = printed(self.project, self.state, fixture.SCOPES[name])
            fresh, quiet = printed(self.project, current, fixture.SCOPES[name])
            self.assertEqual(stale, fresh)
            self.assertIn("1 managed sessions", error)
            self.assertEqual(quiet, "")

    def test_a_marked_session_answers_the_same(self) -> None:
        self.write("UPDATE managed_usage_sessions SET stale=1 WHERE session_id=?", (fixture.S1,))
        text, error = printed(self.project, self.state, fixture.SCOPES["reporting"])
        self.assertParity("reporting", text)
        self.assertEqual(len(error.splitlines()), 1)
        self.assertIn("1 managed sessions", error)


class GenerationProbeTests(FixtureStore):
    def probe(self, state: Path) -> tuple[int, str, list[str]]:
        statements: list[str] = []
        connect = sqlite3.connect

        def traced(*args: object, **kwargs: object) -> sqlite3.Connection:
            connection = connect(*args, **kwargs)  # type: ignore[arg-type]
            connection.set_trace_callback(statements.append)
            return connection

        output = io.StringIO()
        with mock.patch.object(sqlite3, "connect", traced), contextlib.redirect_stdout(output):
            status = consumer.main(["--json", "--generation", "--project-root", str(self.project), "--state-root", str(state)])
        return status, output.getvalue(), statements

    def test_probe_prints_the_views_generation_with_one_statement(self) -> None:
        status, text, statements = self.probe(self.state)
        self.assertEqual(status, 0)
        value = json.loads(text)
        self.assertEqual(value, {"contract": consumer.CONTRACT, "probe": "generation", "generation": json.loads(EXPECTED["scopes"]["default"])["generation"]})
        self.assertEqual(text, json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n")
        self.assertEqual(len(statements), 1, statements)

    def test_a_missing_store_prints_the_no_store_generation(self) -> None:
        status, text, statements = self.probe(self.base / "absent")
        self.assertEqual(status, 0)
        self.assertEqual(json.loads(text), {"contract": consumer.CONTRACT, "probe": "generation", "generation": {"status": "no-store"}})
        self.assertEqual(statements, [])
        self.assertFalse((self.base / "absent").exists())

    def test_an_unreadable_store_prints_the_error_object_and_exits_non_zero(self) -> None:
        broken = self.base / "broken"
        broken.mkdir()
        (broken / observatory.STORE_NAME).write_bytes(b"not a database" * 100)
        status, text, _ = self.probe(broken)
        self.assertNotEqual(status, 0)
        value = json.loads(text)
        self.assertEqual((value["contract"], value["status"]), (consumer.CONTRACT, "error"))



# AT01: the opt-in feedback scope. The fixture store is fixed (September 2026), so these requests name their dates.
FEEDBACK = {"version": 1, "start": "2026-09-14", "end": "2026-09-16", "timezone": "America/Chicago"}


class FeedbackScopeTests(FixtureStore):
    def view(self, scope: dict[str, object], state: Path | None = None) -> dict[str, object]:
        with contextlib.redirect_stderr(io.StringIO()):
            return consumer.consumer_view(self.project, state or self.state, scope, now=fixture.NOW)

    def test_without_the_scope_every_recorded_view_keeps_its_bytes_and_has_no_feedback(self) -> None:
        for name, scope in fixture.SCOPES.items():
            with self.subTest(scope=name):
                text, _ = printed(self.project, self.state, scope)
                self.assertParity(name, text)
                self.assertNotIn("feedback", json.loads(text))

    def test_the_scope_adds_one_slice_and_leaves_every_other_key_identical(self) -> None:
        for name in ("default", "sessions", "reporting"):
            with self.subTest(scope=name):
                plain = self.view(fixture.SCOPES[name])
                added = self.view({**fixture.SCOPES[name], "feedback": FEEDBACK})
                feedback = added.pop("feedback")
                self.assertEqual(added.pop("scope"), {**plain.pop("scope"), "feedback": FEEDBACK})
                self.assertEqual(json.dumps(added, sort_keys=True), json.dumps(plain, sort_keys=True))
                self.assertEqual(feedback["contract"], "telemetry-feedback-v1")
                self.assertEqual(feedback["generation"]["run_id"], plain["generation"]["run_id"])

    def test_the_fixture_baseline_reads_its_receipts_with_their_gaps(self) -> None:
        feedback = self.view({"feedback": FEEDBACK})["feedback"]
        self.assertEqual(feedback["status"], "current", feedback["status_reasons"])
        first = feedback["first_seen_outcomes"]
        # run-one..run-five, all first seen 2026-09-15 local; none carries an owner delivery link.
        self.assertEqual((first["population"], first["eligible"], first["observed"]), (5, 5, 0))
        self.assertEqual(first["missing_by_reason"], {"missing_delivery_link": 5})
        self.assertEqual(feedback["supported_starts"]["eligible"], 5)
        self.assertEqual(feedback["truncation"], {"total": 5, "shown": 5, "omitted": 0, "limit": 100, "order": "first_seen_at descending, then outcome_id ascending"})

    def test_a_bad_request_fails_only_the_feedback_slice(self) -> None:
        plain = self.view({"days": 30})
        bad = self.view({"days": 30, "feedback": {**FEEDBACK, "version": 2}})
        self.assertEqual((bad["feedback"]["status"], bad["feedback"]["error"]), ("error", "feedback.version must be 1"))
        for key in ("projects", "quality", "accounting", "coverage", "generation", "economics"):
            self.assertEqual(bad[key], plain[key], key)

    def test_the_no_store_path_is_unchanged_and_reports_feedback_as_unavailable(self) -> None:
        empty = self.base / "no-store"
        empty.mkdir()
        plain = self.view({}, empty)
        self.assertNotIn("feedback", plain)
        self.assertEqual((plain["status"], plain["generation"]), ("not-configured", {"status": "no-store"}))
        added = self.view({"feedback": FEEDBACK}, empty)
        feedback = added.pop("feedback")
        added.pop("scope"), plain.pop("scope")
        self.assertEqual(added, plain)
        self.assertEqual((feedback["status"], feedback["status_reasons"], feedback["first_seen_outcomes"]), ("unavailable", ["no-store"], None))
        self.assertFalse((empty / observatory.STORE_NAME).exists())

    def test_the_command_line_prints_the_slice(self) -> None:
        output = io.StringIO()
        with contextlib.redirect_stdout(output), contextlib.redirect_stderr(io.StringIO()), \
                mock.patch.object(consumer, "utc_now", return_value=fixture.NOW):
            status = consumer.main(["--json", "--project-root", str(self.project), "--state-root", str(self.state), "--scope", json.dumps({"feedback": FEEDBACK})])
        self.assertEqual(status, 0)
        self.assertEqual(json.loads(output.getvalue())["feedback"]["first_seen_outcomes"]["eligible"], 5)


# --- AT14: the interaction read on synthetic sessions in two projects over two ISO weeks -----------------------

import datetime as dt  # noqa: E402
import tempfile  # noqa: E402

import signals  # noqa: E402
from tests.test_workspace_accounting import owner_timing, receipt  # noqa: E402

I_NOW = dt.datetime(2026, 12, 17, 12, 0, tzinfo=dt.timezone.utc)  # Thursday of ISO week 2026-W51
I_SENTINEL = "UNIQUE_INTERACTION_SENTINEL_BODY"
SA, SA2 = "a0000000-0000-4000-8000-000000000001", "a0000000-0000-4000-8000-000000000002"   # the person's Claude sessions, repo-a
OA1, OA2 = "a0000000-0000-4000-8000-000000000003", "a0000000-0000-4000-8000-000000000004"  # OA-run Claude sessions, repo-a
OB2, OB3 = "b0000000-0000-4000-8000-000000000005", "b0000000-0000-4000-8000-000000000006"  # OA-run Claude sessions, repo-b
UNSEEN = "c0000000-0000-4000-8000-000000000007"                                            # bound, never transcribed
CB = "b0000000-0000-4000-8000-0000000000c1"                                                # the person's Codex Desktop thread, repo-b
REPO_A, REPO_B = "/fixture/repo-a", "/fixture/repo-b"


def _c_prompt(session: str, uuid: str, ts: str, cwd: str, *, sdk: bool = False, sidechain: bool = False) -> dict[str, object]:
    row: dict[str, object] = {"type": "user", "uuid": uuid, "promptId": "p-" + uuid, "timestamp": ts, "sessionId": session, "cwd": cwd,
                              "isSidechain": sidechain, "entrypoint": "sdk-cli" if sdk else "claude-desktop", "version": "2.1.40",
                              "message": {"role": "user", "content": I_SENTINEL}}
    if not sidechain:
        row["promptSource"] = "sdk" if sdk else "typed"
    else:
        row["agentId"] = "agent-1"
    return row


def _c_answer(session: str, message: str, ts: str, cwd: str, tokens: int, *, tool: str | None = None, sidechain: bool = False) -> dict[str, object]:
    content: list[dict[str, object]] = [{"type": "text", "text": I_SENTINEL}]
    if tool:
        content.append({"type": "tool_use", "id": "tool-" + message, "name": tool, "input": {"text": I_SENTINEL}})
    row: dict[str, object] = {"type": "assistant", "uuid": "r-" + message, "timestamp": ts, "sessionId": session, "cwd": cwd, "isSidechain": sidechain,
                              "entrypoint": "claude-desktop", "requestId": "req-" + message,
                              "message": {"id": message, "model": "claude-opus-5", "role": "assistant", "content": content,
                                          "usage": {"input_tokens": tokens - 10, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0, "output_tokens": 10}}}
    if sidechain:
        row["agentId"] = "agent-1"
    return row


def _c_stop(session: str, uuid: str, ts: str, cwd: str, *, cancel: bool = False, sidechain: bool = False) -> dict[str, object]:
    marker = "[Request interrupted by user for tool use]" if sidechain else "[Request interrupted by user]"
    row: dict[str, object] = {"type": "user", "uuid": uuid, "timestamp": ts, "sessionId": session, "cwd": cwd, "isSidechain": sidechain,
                              "entrypoint": "claude-desktop", "message": {"role": "user", "content": I_SENTINEL if cancel else [{"type": "text", "text": marker}]}}
    if cancel:
        row["interruptedByCancel"] = True
    if sidechain:
        row["agentId"] = "agent-1"
    return row


def _x_rollout(session: str, cwd: str, turns: list[tuple[str, str, str, str | None, str | None, bool, int]]) -> list[dict[str, object]]:
    """A Codex Desktop rollout: (turn, start, trigger, parent turn, question tool, stopped, input tokens) per turn."""
    at = lambda value, seconds=0: (dt.datetime.fromisoformat(value.replace("Z", "+00:00")) + dt.timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")  # noqa: E731
    rows: list[dict[str, object]] = [{"timestamp": at(turns[0][1], -60), "type": "session_meta",
                                      "payload": {"id": session, "cwd": cwd, "originator": "Codex Desktop", "cli_version": "0.171.0", "source": "vscode"}}]
    total = {"input_tokens": 0, "cached_input_tokens": 0, "output_tokens": 0, "reasoning_output_tokens": 0}
    for turn, start, trigger, parent, question, stopped, tokens in turns:
        attribution: dict[str, object] = {"turn_trigger": trigger}
        if parent:
            attribution["parent_turn_id"] = parent
        rows.append({"timestamp": start, "type": "event_msg", "payload": {"type": "task_started", "turn_id": turn, "started_at": start, "turn_attribution": attribution}})
        rows.append({"timestamp": at(start, 1), "type": "turn_context", "payload": {"turn_id": turn, "model": "gpt-5.6-sol", "effort": "high"}})
        last = {"input_tokens": tokens, "cached_input_tokens": 0, "output_tokens": 10, "reasoning_output_tokens": 0}
        for key in total:
            total[key] += last[key]
        rows.append({"timestamp": at(start, 5), "type": "event_msg", "payload": {"type": "token_count", "info": {
            "total_token_usage": {**total, "total_tokens": total["input_tokens"] + total["output_tokens"]}, "last_token_usage": last}}})
        if question:
            rows.append({"timestamp": at(start, 6), "type": "response_item", "payload": {"type": "function_call", "name": question, "call_id": "ask-" + turn, "arguments": I_SENTINEL}})
        end = {"type": "turn_aborted", "turn_id": turn, "reason": "interrupted"} if stopped else {"type": "task_complete", "turn_id": turn, "duration_ms": 30000}
        rows.append({"timestamp": at(start, 30), "type": "event_msg", "payload": end})
    return rows


def interaction_store(base: Path) -> tuple[Path, Path]:
    """Collect the synthetic sessions and OA receipts through the real restricted paths; returns (project root, state root)."""
    project = fixture.project_root(base)
    state = base / "state"
    state.mkdir(parents=True, mode=0o700)
    (state / observatory.SALT_NAME).write_text(fixture.SALT + "\n", encoding="ascii")
    roots = []
    for root_id, vendor in (("wsl_claude", "anthropic"), ("wsl_codex", "openai")):
        path = base / "sources" / root_id
        path.mkdir(parents=True)
        roots.append({"root_id": root_id, "vendor": vendor, "host_os": "wsl", "path": str(path), "backfill_timeout_seconds": 30, "incremental_timeout_seconds": 30})
    config = {"schema_version": 2, "cache_root": str(state), "observatory": {
        "enabled": True, "producer_id": "producer-fixture", "roots": roots,
        "registry_paths": [{"path": REPO_A, "project_id": "fixture-repo-a"}, {"path": REPO_B, "project_id": "fixture-repo-b"}],
        "receipt_roots": [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(base / "receipts")}]}}
    claude = base / "sources" / "wsl_claude" / "p"
    write = fixture._write
    write(claude / f"{SA}.jsonl", [
        _c_prompt(SA, "a1", "2026-12-08T09:00:00Z", REPO_A), _c_answer(SA, "sa-m1", "2026-12-08T09:00:05Z", REPO_A, 110, tool="AskUserQuestion"),
        _c_stop(SA, "x1", "2026-12-08T09:01:00Z", REPO_A),
        _c_prompt(SA, "a2", "2026-12-08T10:00:00Z", REPO_A), _c_answer(SA, "sa-m2", "2026-12-08T10:00:05Z", REPO_A, 210),
        _c_prompt(SA, "a3", "2026-12-15T09:00:00Z", REPO_A), _c_answer(SA, "sa-m3", "2026-12-15T09:00:05Z", REPO_A, 310, tool="ExitPlanMode"),
        _c_stop(SA, "x2", "2026-12-15T09:01:00Z", REPO_A, cancel=True),
        _c_prompt(SA, "as", "2026-12-15T09:02:00Z", REPO_A, sidechain=True), _c_answer(SA, "sa-m4", "2026-12-15T09:02:05Z", REPO_A, 60, sidechain=True),
        _c_stop(SA, "x3", "2026-12-15T09:03:00Z", REPO_A, sidechain=True),
    ])
    write(claude / f"{SA2}.jsonl", [_c_prompt(SA2, "a4", "2026-12-15T10:00:00Z", REPO_A), _c_answer(SA2, "sa2-m1", "2026-12-15T10:00:05Z", REPO_A, 410)])
    for session, cwd, day, message, tokens in ((OA1, REPO_A, "2026-12-10", "oa1-m1", 1010), (OA2, REPO_A, "2026-12-09", "oa2-m1", 2010),
                                               (OB2, REPO_B, "2026-12-16", "ob2-m1", 3010), (OB3, REPO_B, "2026-12-11", "ob3-m1", 4010)):
        write(claude / f"{session}.jsonl", [_c_prompt(session, "u-" + message, f"{day}T08:00:00Z", cwd, sdk=True),
                                            _c_answer(session, message, f"{day}T08:00:05Z", cwd, tokens)])
    write(base / "sources" / "wsl_codex" / "2026" / "12" / f"rollout-{CB}.jsonl", _x_rollout(CB, REPO_B, [
        ("b1", "2026-12-09T09:00:00Z", "composer", None, "request_user_input_async", False, 100),
        ("b2", "2026-12-09T10:00:00Z", "queue", None, None, True, 200),
        ("b3", "2026-12-16T09:00:00Z", "remote_ios", None, None, False, 300),
        ("b4", "2026-12-16T09:10:00Z", "composer", "b3", None, False, 400),
        ("b5", "2026-12-16T09:20:00Z", "app_tool_send_message", None, None, True, 500),
    ]))
    rows = [
        receipt(1, "outcome.started", "run-a1", "project_alpha", session=OA1, at="2026-12-10T07:59:00Z", parent_intent_id="intent-a1"),
        receipt(2, "session.bound", "run-a1", "project_alpha", session=OA1, at="2026-12-10T07:59:00Z"),
        owner_timing(3, "run-a1", "2026-12-10T07:59:00Z", "2026-12-10T09:00:00Z"),
        receipt(4, "outcome.started", "run-a2", "project_alpha", session=OA2, at="2026-12-09T07:59:00Z", parent_intent_id="intent-a2"),
        receipt(5, "session.bound", "run-a2", "project_alpha", session=OA2, at="2026-12-09T07:59:00Z"),
        receipt(6, "question.opened", "run-a2", "project_alpha", session=OA2, at="2026-12-09T08:30:00Z", question_id="q-a2"),
        owner_timing(7, "run-a2", "2026-12-09T07:59:00Z", "2026-12-11T09:00:00Z"),
        receipt(8, "outcome.started", "run-a3", "project_alpha", session=SA2, at="2026-12-14T12:00:00Z", parent_intent_id="intent-a3"),
        receipt(9, "session.bound", "run-a3", "project_alpha", session=SA2, at="2026-12-14T12:00:00Z"),
        owner_timing(10, "run-a3", "2026-12-14T12:00:00Z", "2026-12-16T09:00:00Z"),
        receipt(11, "outcome.started", "run-b2", "project_beta", session=OB2, at="2026-12-16T07:59:00Z", workflow_kind="source-promotion"),
        receipt(12, "session.bound", "run-b2", "project_beta", session=OB2, at="2026-12-16T07:59:00Z"),
        owner_timing(13, "run-b2", "2026-12-16T07:59:00Z", "2026-12-16T09:00:00Z"),
        receipt(14, "outcome.started", "run-b3", "project_beta", session=OB3, at="2026-12-11T07:59:00Z", parent_intent_id="intent-b3"),
        receipt(15, "session.bound", "run-b3", "project_beta", session=OB3, at="2026-12-11T07:59:00Z"),
        receipt(16, "check.result", "run-b3", "project_beta", session=OB3, at="2026-12-11T08:30:00Z", status="failed"),
        owner_timing(17, "run-b3", "2026-12-11T07:59:00Z", "2026-12-12T09:00:00Z"),
        receipt(18, "outcome.started", "run-u", "project_gamma", session=UNSEEN, at="2026-12-15T07:00:00Z", parent_intent_id="intent-u"),
        receipt(19, "session.bound", "run-u", "project_gamma", session=UNSEEN, at="2026-12-15T07:00:00Z"),
        owner_timing(20, "run-u", "2026-12-15T07:00:00Z", "2026-12-15T09:00:00Z"),
    ]
    write(base / "receipts" / "events.jsonl", rows)
    with mock.patch.object(observatory, "utc_now", return_value=I_NOW):
        observatory.collect_observatory(config, project, {}, I_NOW)
        observatory.finish_run(state, None, "success", "ok")
    return project, state


def claude_cost(*tokens: int) -> float:
    """claude-opus-5 in the fixture price card: $5 input and $25 output per million; each message has 10 output tokens."""
    return sum((t - 10) * 5 + 10 * 25 for t in tokens) / 1e6


def codex_cost(*tokens: int) -> float:
    """gpt-5.6-sol in the fixture price card: $1.25 input and $10 output per million; each turn has 10 output tokens."""
    return sum(t * 1.25 + 10 * 10 for t in tokens) / 1e6


def week(started=None, stopped=0, other_stops=None, client=None, oa_questions=0, runs=None, tokens=0, cost=0.0, verified=0, failed_checks=0):
    """One project-week as counted by hand; omitted values are observed zeros."""
    started = started or {}
    client = client or {}
    runs = {"requested_delivered": 0, "without_jo": 0, "with_jo": 0, "without_jo_no_bound_session": 0, "unknown": {},
            "without_request": {"total": 0, "by_workflow_kind": {}}, **(runs or {})}
    return {"turns_started": {"total": sum(started.values()), "by_vendor_trigger": started, "turns_unknown_origin": 0},
            "turns_stopped": {"by_person": stopped, "other_stops": other_stops or {}, "turns_without_stop_signal": 0},
            "agent_questions": {"client_tools": {"total": sum(client.values()), "by_vendor": client, "turns_without_question_signal": 0},
                                "oa_receipts": oa_questions},
            "oa_runs": runs, "tokens": tokens, "cost": round(cost, 6), "verified_delivered": verified, "failed_checks": failed_checks}


def counted(cell: dict[str, object]) -> dict[str, object]:
    beside = cell["beside"]  # type: ignore[index]
    return {"turns_started": cell["turns_started"], "turns_stopped": cell["turns_stopped"], "agent_questions": cell["agent_questions"],
            "oa_runs": cell["oa_runs"], "tokens": beside["tokens"], "cost": round(beside["api_equivalent_cost_usd"], 6),  # type: ignore[index]
            "verified_delivered": beside["verified_delivered"], "failed_checks": beside["failed_checks"]}  # type: ignore[index]


class InteractionScopeTests(unittest.TestCase):
    """AT14: the opt-in interaction read, each count equal to a hand count over two projects and two ISO weeks."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        cls.project, cls.state = interaction_store(Path(cls.temporary.name))

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    def view(self, scope: dict[str, object]) -> dict[str, object]:
        with contextlib.redirect_stderr(io.StringIO()):
            return consumer.consumer_view(self.project, self.state, scope, now=I_NOW)

    def codes(self) -> tuple[str, str]:
        rows = self.view({"sessions": [["anthropic", SA], ["openai", CB]]})["sessions"]
        return rows[0]["project_id"], rows[1]["project_id"]  # type: ignore[index]

    def test_each_count_equals_a_hand_count_per_project_and_iso_week(self) -> None:
        view = self.view({"interaction": {"weeks": 1}})["interaction"]
        a, b = self.codes()
        self.assertEqual(view["status"], "ok")
        self.assertEqual([(s["week"], s["from"], s["to"], s["partial"]) for s in view["spans"]],
                         [("2026-W50", "2026-12-07", "2026-12-13", False), ("2026-W51", "2026-12-14", "2026-12-20", True)])
        found = {row["project_id"]: {cell["week"]: counted(cell) for cell in row["weeks"]} for row in view["projects"]}
        expected = {
            a: {"2026-W50": week({"anthropic:none": 2}, 1, client={"anthropic": 1}, oa_questions=1,
                                 runs={"requested_delivered": 2, "without_jo": 1, "with_jo": 1},
                                 tokens=110 + 210 + 1010 + 2010, cost=claude_cost(110, 210, 1010, 2010), verified=2),
                "2026-W51": week({"anthropic:none": 2}, 1, {"subagent": 1}, client={"anthropic": 1},
                                 runs={"requested_delivered": 1, "with_jo": 1},
                                 tokens=310 + 60 + 410, cost=claude_cost(310, 60, 410), verified=1)},
            b: {"2026-W50": week({"openai:composer": 1, "openai:queue": 1}, 1, client={"openai": 1},
                                 runs={"requested_delivered": 1, "without_jo": 1},
                                 tokens=4010 + 110 + 210, cost=claude_cost(4010) + codex_cost(100, 200), verified=1, failed_checks=1),
                # The app-tool turn the person stops in his interactive client is his stop, whatever started it.
                "2026-W51": week({"openai:remote_ios": 1}, 1,
                                 runs={"without_request": {"total": 1, "by_workflow_kind": {"source-promotion": 1}}},
                                 tokens=3010 + 310 + 410 + 510, cost=claude_cost(3010) + codex_cost(300, 400, 500), verified=1)},
            None: {"2026-W50": week(),
                   "2026-W51": week(runs={"requested_delivered": 1, "unknown": {"session_turns_unobserved": 1}}, verified=1)},
        }
        self.assertEqual(found, expected)
        unfiled = next(row for row in view["projects"] if row["project_code"] is None)
        self.assertEqual(unfiled["filing"], "unfiled")
        coverage = view["coverage"]
        self.assertEqual((coverage["turns"]["turns"], coverage["turns"]["by_parser_version"], coverage["turns"]["restated_before_turn_trigger"]),
                         (14, {"4": 14}, 0))
        self.assertEqual((coverage["oa_receipts"]["status"], coverage["oa_receipts"]["outcomes"], coverage["unknown"]), ("observed", 6, []))
        self.assertEqual(view["metric_ids"], {"turns_started": "interaction_turns_started", "turns_stopped": "interaction_turns_stopped",
                                              "agent_questions": "interaction_agent_questions", "oa_runs": "interaction_requested_oa_runs"})
        # Commits read null without a code root, never zero.
        self.assertTrue(all(cell["beside"]["commits"] is None for row in view["projects"] for cell in row["weeks"]))
        text = json.dumps(view)
        for private in (I_SENTINEL, SA, CB, OA1, UNSEEN, REPO_A, "Request interrupted", "intent-a1", "project_alpha", "run-a1"):
            self.assertNotIn(private, text)

    def test_the_scope_is_opt_in_and_leaves_every_other_key_unchanged(self) -> None:
        plain = self.view({})
        added = self.view({"interaction": {}})
        self.assertNotIn("interaction", plain)
        self.assertEqual(added.pop("interaction")["spans"][0]["week"], "2026-W47")  # four closed weeks by default, then the current one
        added.pop("scope"), plain.pop("scope")
        self.assertEqual(added, plain)

    def test_an_invalid_request_names_the_argument_and_fails_only_its_slice(self) -> None:
        for request, message in (({"weeks": 27}, "interaction.weeks must be an integer from 0 to 26"),
                                 ({"weeks": True}, "interaction.weeks must be an integer from 0 to 26"),
                                 ({"days": 3}, "interaction accepts only weeks"),
                                 ([4], 'interaction must be an object such as {"weeks": 4}')):
            with self.subTest(request=request):
                view = self.view({"interaction": request})
                self.assertEqual(view["interaction"], {"status": "error", "error": message})
                self.assertIn("projects", view)

    def test_the_read_makes_one_pass_over_turns_and_one_over_receipts(self) -> None:
        seen: list[str] = []
        connect = sqlite3.connect

        def traced(*args: object, **kwargs: object) -> sqlite3.Connection:
            connection = connect(*args, **kwargs)  # type: ignore[arg-type]
            connection.set_trace_callback(lambda sql: seen.append(normalize_sql(" ".join(sql.split()))))
            return connection

        with mock.patch.object(sqlite3, "connect", traced):
            view = self.view({"interaction": {"weeks": 1}})["interaction"]
        self.assertEqual(sum("FROM signal_turns" in sql for sql in seen), 1)
        self.assertEqual(seen.count(normalize_sql(outcome_quality.RECEIPT_QUERY)), 1)
        self.assertEqual(sum("FROM sqlite_master" in sql for sql in seen), 1)
        cost = view["cost"]
        self.assertEqual((cost["turn_rows_scanned"], cost["outcomes_read"]), (14, 6))
        self.assertGreater(cost["receipt_rows_scanned"], 0)
        self.assertGreaterEqual(cost["seconds"], 0)

    def test_without_turn_signals_the_turn_counts_are_unknown_not_zero(self) -> None:
        copy = Path(self.temporary.name) / "no-signals"
        shutil.copytree(self.state, copy)
        connection = sqlite3.connect(copy / observatory.STORE_NAME)
        with connection:
            for table in ("signal_turns", "signal_files", "signal_sessions", "signal_timing_turns"):
                connection.execute(f"DROP TABLE {table}")
        connection.close()
        with contextlib.redirect_stderr(io.StringIO()):
            view = consumer.consumer_view(self.project, copy, {"interaction": {"weeks": 1}}, now=I_NOW)["interaction"]
        cells = [cell for row in view["projects"] for cell in row["weeks"]]
        self.assertTrue(all(cell["turns_started"]["total"] is None and cell["turns_stopped"]["by_person"] is None for cell in cells))
        self.assertEqual(view["coverage"]["turns"]["status"], "not_collected")
        self.assertIn("turns_started", view["coverage"]["unknown"])
        # Bound sessions whose turns were never read cannot show the requested runs went without the person.
        totals = [cell["oa_runs"] for cell in cells]
        self.assertEqual(sum(run["without_jo"] for run in totals), 0)
        self.assertEqual(sum(run["with_jo"] for run in totals), 1)  # the question receipt still shows the person



def bare_interaction_store(base: Path) -> tuple[Path, Path, dict[str, object]]:
    """An empty store layout with the interaction fixture's roots and registry; callers write sources and receipts."""
    project = fixture.project_root(base)
    state = base / "state"
    state.mkdir(parents=True, mode=0o700)
    (state / observatory.SALT_NAME).write_text(fixture.SALT + "\n", encoding="ascii")
    roots = []
    for root_id, vendor in (("wsl_claude", "anthropic"), ("wsl_codex", "openai")):
        path = base / "sources" / root_id
        path.mkdir(parents=True)
        roots.append({"root_id": root_id, "vendor": vendor, "host_os": "wsl", "path": str(path), "backfill_timeout_seconds": 30, "incremental_timeout_seconds": 30})
    (base / "receipts").mkdir()
    config = {"schema_version": 2, "cache_root": str(state), "observatory": {
        "enabled": True, "producer_id": "producer-fixture", "roots": roots,
        "registry_paths": [{"path": REPO_A, "project_id": "fixture-repo-a"}, {"path": REPO_B, "project_id": "fixture-repo-b"}],
        "receipt_roots": [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(base / "receipts")}]}}
    return project, state, config


def collect_interaction(config: dict[str, object], project: Path, state: Path, now: dt.datetime) -> None:
    with mock.patch.object(observatory, "utc_now", return_value=now), contextlib.redirect_stderr(io.StringIO()):
        observatory.collect_observatory(config, project, {}, now)
        observatory.finish_run(state, None, "success", "ok")


def read_interaction(project: Path, state: Path, scope: dict[str, object], now: dt.datetime) -> dict[str, object]:
    with contextlib.redirect_stderr(io.StringIO()):
        return consumer.consumer_view(project, state, scope, now=now)


class InteractionFollowUpTests(unittest.TestCase):
    """AT14 follow-up on b5dbc447c7: an unknown is never a zero, and a closed span never changes after delivery."""

    def test_turns_read_before_parser_4_leave_their_counts_unknown_and_their_runs_unknown(self) -> None:
        from tests.test_signals import _codex_origin_v3

        old_now, now = dt.datetime(2026, 12, 12, 12, tzinfo=dt.timezone.utc), dt.datetime(2026, 12, 17, 12, tzinfo=dt.timezone.utc)
        sa, cb = "a0000000-0000-4000-8000-0000000000a9", "b0000000-0000-4000-8000-0000000000b9"
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            project, state, config = bare_interaction_store(base)
            claude = base / "sources" / "wsl_claude" / "p" / f"{sa}.jsonl"
            codex = base / "sources" / "wsl_codex" / "2026" / "12" / f"rollout-{cb}.jsonl"
            fixture._write(claude, [
                _c_prompt(sa, "a1", "2026-12-10T09:00:00Z", REPO_A), _c_answer(sa, "sa9-m1", "2026-12-10T09:00:05Z", REPO_A, 110, tool="AskUserQuestion"),
                _c_stop(sa, "x1", "2026-12-10T09:01:00Z", REPO_A),
                _c_prompt(sa, "a2", "2026-12-10T10:00:00Z", REPO_A), _c_answer(sa, "sa9-m2", "2026-12-10T10:00:05Z", REPO_A, 210)])
            fixture._write(codex, _x_rollout(cb, REPO_B, [("b1", "2026-12-11T09:00:00Z", "composer", None, "request_user_input_async", True, 100),
                                                          ("b2", "2026-12-11T10:00:00Z", "composer", None, None, False, 200)]))
            fixture._write(base / "receipts" / "events.jsonl", [
                receipt(1, "outcome.started", "run-x", "project_beta", session=cb, vendor="openai", at="2026-12-10T08:00:00Z", parent_intent_id="intent-x"),
                receipt(2, "session.bound", "run-x", "project_beta", session=cb, vendor="openai", at="2026-12-10T08:00:00Z"),
                owner_timing(3, "run-x", "2026-12-10T08:00:00Z", "2026-12-11T09:00:00Z")])
            # Parser 3 as shipped: no trigger rule, stop records open turns, no question count and neither new column.
            with mock.patch.object(signals, "PARSER_VERSION", 3), mock.patch.object(signals, "_codex_origin", _codex_origin_v3), \
                    mock.patch.object(signals, "_claude_is_stop", lambda record: False), mock.patch.object(signals, "QUESTION_TOOLS", frozenset()):
                collect_interaction(config, project, state, old_now)
            connection = sqlite3.connect(state / observatory.STORE_NAME)
            with connection:
                connection.execute("ALTER TABLE signal_turns DROP COLUMN client_trigger")
                connection.execute("ALTER TABLE signal_turns DROP COLUMN agent_questions")
            connection.close()
            claude.unlink()  # the provider deleted both transcripts: their rows keep the values parser 3 recorded
            codex.unlink()
            collect_interaction(config, project, state, now)
            view = read_interaction(project, state, {"interaction": {"weeks": 1}, "weekly_account": True,
                                                     "sessions": [["anthropic", sa], ["openai", cb]]}, now)
        a, b = (row["project_id"] for row in view["sessions"])
        cells = {row["project_id"]: next(cell for cell in row["weeks"] if cell["week"] == "2026-W50") for row in view["interaction"]["projects"]}
        account = {row["project_id"]: row for row in view["economics"]["weekly_account"]["interaction"]["projects"]}
        for source, rows in (("interaction", cells), ("weekly account", account)):
            with self.subTest(read=source):
                # Red on b5dbc447c7: each read 0, an observed zero, though no turn here could carry its signal.
                self.assertEqual(rows[a]["agent_questions"]["client_tools"]["total"], None)
                self.assertEqual(rows[a]["agent_questions"]["client_tools"]["turns_without_question_signal"], 3)
                self.assertEqual((rows[a]["turns_stopped"]["by_person"], rows[a]["turns_stopped"]["turns_without_stop_signal"]), (None, 3))
                self.assertEqual((rows[b]["turns_started"]["total"], rows[b]["turns_started"]["turns_unknown_origin"]), (None, 2))
                # The bound thread was read only by parser 3: never without the person, unknown with its reason.
                self.assertEqual({k: rows[b]["oa_runs"][k] for k in ("requested_delivered", "without_jo", "with_jo", "unknown")},
                                 {"requested_delivered": 1, "without_jo": 0, "with_jo": 0, "unknown": {"session_not_read_in_full": 1}})

    def test_the_persons_stop_in_his_own_session_that_a_run_names_is_his(self) -> None:
        sj, xj = "a0000000-0000-4000-8000-0000000000d9", "b0000000-0000-4000-8000-0000000000d9"
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            project, state, config = bare_interaction_store(base)
            fixture._write(base / "sources" / "wsl_claude" / "p" / f"{sj}.jsonl", [
                _c_prompt(sj, "j1", "2026-12-15T09:00:00Z", REPO_A), _c_answer(sj, "sj9-m1", "2026-12-15T09:00:05Z", REPO_A, 110),
                _c_stop(sj, "jx", "2026-12-15T09:01:00Z", REPO_A)])
            fixture._write(base / "sources" / "wsl_codex" / "2026" / "12" / f"rollout-{xj}.jsonl",
                           _x_rollout(xj, REPO_B, [("k1", "2026-12-15T10:00:00Z", "composer", None, None, True, 100)]))
            rows = []
            for seq, (run, session, vendor, project_id) in enumerate((("run-j", sj, "anthropic", "project_alpha"), ("run-k", xj, "openai", "project_beta"))):
                rows += [receipt(3 * seq + 1, "outcome.started", run, project_id, session=session, vendor=vendor, at="2026-12-15T08:00:00Z",
                                 parent_intent_id="intent-" + run),
                         receipt(3 * seq + 2, "session.bound", run, project_id, session=session, vendor=vendor, at="2026-12-15T08:00:00Z"),
                         owner_timing(3 * seq + 3, run, "2026-12-15T08:00:00Z", "2026-12-15T12:00:00Z")]
            fixture._write(base / "receipts" / "events.jsonl", rows)
            collect_interaction(config, project, state, I_NOW)
            view = read_interaction(project, state, {"interaction": {"weeks": 0}, "sessions": [["anthropic", sj], ["openai", xj]]}, I_NOW)
        cells = {row["project_id"]: row["weeks"][0] for row in view["interaction"]["projects"]}
        for client, row in zip(("claude", "codex"), view["sessions"]):
            cell = cells[row["project_id"]]
            with self.subTest(client=client):
                self.assertEqual((cell["turns_started"]["total"], cell["oa_runs"]["with_jo"]), (1, 1))
                # Red on b5dbc447c7: oa_run, because an OA receipt names the session.
                self.assertEqual((cell["turns_stopped"]["by_person"], cell["turns_stopped"]["other_stops"]), (1, {}))

    def test_a_closed_week_run_does_not_change_after_its_delivery(self) -> None:
        sj = "a0000000-0000-4000-8000-0000000000f9"
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            project, state, config = bare_interaction_store(base)
            path = base / "sources" / "wsl_claude" / "p" / f"{sj}.jsonl"
            fixture._write(path, [_c_prompt(sj, "j0", "2026-12-10T07:00:00Z", REPO_A), _c_answer(sj, "sj9-m0", "2026-12-10T07:00:05Z", REPO_A, 110)])
            fixture._write(base / "receipts" / "events.jsonl", [
                receipt(1, "outcome.started", "run-j", "project_alpha", session=sj, at="2026-12-10T08:00:00Z", parent_intent_id="intent-j"),
                receipt(2, "session.bound", "run-j", "project_alpha", session=sj, at="2026-12-10T08:00:00Z"),
                receipt(3, "question.opened", "run-j", "project_alpha", session=sj, at="2026-12-12T08:00:00Z", question_id="q-late"),
                owner_timing(4, "run-j", "2026-12-10T08:00:00Z", "2026-12-10T09:00:00Z")])
            first = dt.datetime(2026, 12, 15, 12, tzinfo=dt.timezone.utc)
            collect_interaction(config, project, state, first)
            runs = lambda view: next(cell["oa_runs"] for row in view["interaction"]["projects"] for cell in row["weeks"]  # noqa: E731
                                     if cell["week"] == "2026-W50" and cell["oa_runs"]["requested_delivered"])
            before = runs(read_interaction(project, state, {"interaction": {"weeks": 1}}, first))
            with path.open("a", encoding="utf-8") as handle:  # the person keeps using his session after the delivery
                for row in (_c_prompt(sj, "j1", "2026-12-16T10:00:00Z", REPO_A), _c_answer(sj, "sj9-m1", "2026-12-16T10:00:05Z", REPO_A, 120)):
                    handle.write(json.dumps(row) + "\n")
            later = dt.datetime(2026, 12, 17, 12, tzinfo=dt.timezone.utc)
            collect_interaction(config, project, state, later)
            after = runs(read_interaction(project, state, {"interaction": {"weeks": 1}}, later))
        # A question opened after delivery never made it with_jo; red on b5dbc447c7: with_jo from the start.
        self.assertEqual({k: before[k] for k in ("requested_delivered", "without_jo", "with_jo")}, {"requested_delivered": 1, "without_jo": 1, "with_jo": 0})
        self.assertEqual(after, before)

    def test_rows_scanned_counts_every_row_the_turn_statement_visits(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            project, state = interaction_store(Path(temporary))
            view = read_interaction(project, state, {"interaction": {"weeks": 0}}, I_NOW)["interaction"]
            connection = sqlite3.connect(state / observatory.STORE_NAME)
            total = connection.execute("SELECT count(*) FROM signal_turns").fetchone()[0]
            connection.close()
        # Red on b5dbc447c7: only the rows after the window filter, while the window function numbers every stored turn.
        self.assertEqual(view["cost"]["turn_rows_scanned"], total)

    def test_a_bound_session_waiting_in_the_signal_backlog_is_not_read_in_full(self) -> None:
        sj = "a0000000-0000-4000-8000-0000000000b9"
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            project, state, config = bare_interaction_store(base)
            path = base / "sources" / "wsl_claude" / "p" / f"{sj}.jsonl"
            fixture._write(path, [_c_prompt(sj, "j0", "2026-12-15T07:00:00Z", REPO_A), _c_answer(sj, "sj9-b0", "2026-12-15T07:00:05Z", REPO_A, 110)])
            fixture._write(base / "receipts" / "events.jsonl", [
                receipt(1, "outcome.started", "run-j", "project_alpha", session=sj, at="2026-12-15T08:00:00Z", parent_intent_id="intent-j"),
                receipt(2, "session.bound", "run-j", "project_alpha", session=sj, at="2026-12-15T08:00:00Z"),
                owner_timing(3, "run-j", "2026-12-15T08:00:00Z", "2026-12-15T11:00:00Z")])
            collect_interaction(config, project, state, dt.datetime(2026, 12, 15, 8, 30, tzinfo=dt.timezone.utc))  # read in full
            with path.open("a", encoding="utf-8") as handle:  # the person's prompt inside the run, in a tail not yet read
                for row in (_c_prompt(sj, "j1", "2026-12-15T09:00:00Z", REPO_A), _c_answer(sj, "sj9-b1", "2026-12-15T09:00:05Z", REPO_A, 120)):
                    handle.write(json.dumps(row) + "\n")
            config["observatory"]["signals"] = {"budget_seconds": 1e-9}  # type: ignore[index]  # the signal pass defers every file
            now = dt.datetime(2026, 12, 15, 12, tzinfo=dt.timezone.utc)
            collect_interaction(config, project, state, now)
            view = read_interaction(project, state, {"interaction": {"weeks": 0}}, now)["interaction"]
        runs = [cell["oa_runs"] for row in view["projects"] for cell in row["weeks"] if cell["oa_runs"]["requested_delivered"]]
        # Red on 8b844c8231: the grown file still read as read in full, so the run read without_jo.
        self.assertEqual([{k: run[k] for k in ("without_jo", "with_jo", "unknown")} for run in runs],
                         [{"without_jo": 0, "with_jo": 0, "unknown": {"session_not_read_in_full": 1}}])

if __name__ == "__main__":
    unittest.main()
