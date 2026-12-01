"""TQ read path: the consumer's usage read stays byte-identical while reading far less (TQ-R02..R05, R07, R08).

Parity of every recorded scope is in ``test_store_rollup.py``; these checks pin the read-path
changes on the same test-built store. No repository data file is read.
"""

from __future__ import annotations

import contextlib
import io
import json
import re
import shutil
import sqlite3
import unittest
from pathlib import Path
from unittest import mock

import consumer
import observatory
import outcome_quality
from tests import consumer_fixture as fixture
from tests.consumer_fixture import EXPECTED, FixtureStore, printed
from tools.consumer_profile import normalize_sql

SESSION_PLAN = "SEARCH sessions USING INDEX sqlite_autoindex_sessions_1 (session_key=?)"


# The column lists the lookup sites pass the helper (consumer.oa_attribution_view, outcome_quality's
# outcome items, phase union and feature history, economics.outcome_fields; the rest read every column).
SITE_COLUMNS = ("*", "project_code, public_label, tokens_json, cost_usd", "vendor,tokens_json,cost_usd,unpriced_tokens",
                "first_ts,last_ts,models_json", "project_code")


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

    def test_every_session_lookup_is_a_keyed_search_made_once_per_session(self) -> None:
        reads = self.reads()
        statements = {sql for read in reads for sql in read}
        self.assertEqual([sql for sql in statements if re.search(r"FROM sessions WHERE vendor=\S+ AND session_id=", sql)], [], "a lookup still filters columns without the key")
        pattern = re.compile(r"(SELECT .+ FROM sessions) WHERE session_key=\? AND vendor=\? AND session_id=\?$")
        # Inside a read every site shares one helper, which fetches each session's whole row once.
        self.assertEqual(sorted({match.group(1) for match in (pattern.match(normalize_sql(sql)) for sql in statements) if match}), ["SELECT * FROM sessions"])
        for read in reads:
            keyed = [sql for sql in read if pattern.match(normalize_sql(sql))]
            self.assertGreater(len(keyed), 0)
            self.assertEqual(len(keyed), len(set(keyed)), "a session row was fetched twice in one read")
        connection = sqlite3.connect(f"file:{self.store}?mode=ro", uri=True)
        try:
            for columns in SITE_COLUMNS:
                select = f"SELECT {columns} FROM sessions"
                plan = [row[3] for row in connection.execute(f"EXPLAIN QUERY PLAN {select} WHERE session_key=? AND vendor=? AND session_id=?", (None, None, None))]
                self.assertEqual(plan, [SESSION_PLAN], select)
        finally:
            connection.close()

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


if __name__ == "__main__":
    unittest.main()
