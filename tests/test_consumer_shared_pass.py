"""TQ CPU repair: one consumer read passes over outcome events once and shares what it parsed.

The ordering store adds receipts whose printed fields depend on event order (one stored time with
ledger order opposite to event-id order, fractional raw times that normalise to one stored second,
a receipt that names no outcome). Its expected bytes in ``consumer_parity_expected.json`` were
printed by the start commit's own modules (e56643f21857dc103a95a6140d27b10bf934bb57), for the
consumer view and for the collector's public outcome rows. Every store here is test-built.
"""

from __future__ import annotations

import gc
import json
import re
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import code_evidence
import consumer
import observatory
import outcome_quality
import outcomes
import portfolio
from tests import consumer_fixture as fixture
from tests.consumer_fixture import EXPECTED, first_difference, printed
from tools.consumer_profile import normalize_sql


class OrderingStore(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)
        self.project, self.state = fixture.build(self.base, ordering=True)
        self.store = self.state / fixture.STORE_NAME

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def assertBytes(self, expected: str, text: str, name: str) -> None:
        text = fixture.compatibility_bytes(expected, text)
        if text != expected:
            self.fail(f"{name}: first differing key path {first_difference(json.loads(expected), json.loads(text))}")

    def traced(self, scope: dict[str, object]) -> list[str]:
        """The statements one consumer read runs, values included."""
        seen: list[str] = []
        connect = sqlite3.connect

        def traced(*args: object, **kwargs: object) -> sqlite3.Connection:
            connection = connect(*args, **kwargs)  # type: ignore[arg-type]
            connection.set_trace_callback(lambda sql: seen.append(" ".join(sql.split())))
            return connection

        with mock.patch.object(sqlite3, "connect", traced):
            text, _ = printed(self.project, self.state, scope)
        self.assertGreater(len(text), 0)
        return seen

    def plan(self, sql: str) -> list[str]:
        connection = sqlite3.connect(f"file:{self.store}?mode=ro", uri=True)
        try:
            return [str(row[3]) for row in connection.execute(f"EXPLAIN QUERY PLAN {sql}", [None] * sql.count("?"))]
        finally:
            connection.close()


class OrderingParityTests(OrderingStore):
    def test_each_recorded_scope_prints_the_start_commits_bytes(self) -> None:
        recorded = EXPECTED["ordering"]
        self.assertEqual(recorded["recorded_from"], "e56643f21857dc103a95a6140d27b10bf934bb57")
        self.assertEqual(set(recorded["scopes"]), set(fixture.ORDERING_SCOPES))
        for name, scope in fixture.ORDERING_SCOPES.items():
            with self.subTest(scope=name):
                text, error = printed(self.project, self.state, scope)
                self.assertBytes(recorded["scopes"][name], text, name)
                self.assertEqual(error, "")

    def test_the_collectors_public_outcome_rows_are_the_start_commits(self) -> None:
        self.assertBytes(EXPECTED["ordering"]["public_rows"], fixture.public_outcome_rows(self.state), "public_rows")
        # The same rows inside a consumer read, whose memo the call shares and leaves in place.
        connection = consumer.open_read_only(self.store)
        try:
            with observatory.read_scope(connection):
                outcome_quality._outcome_records(connection)
                inside = json.dumps(outcomes.public_rows(connection), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
                self.assertIn(id(connection), observatory._READS)
        finally:
            connection.close()
        self.assertBytes(EXPECTED["ordering"]["public_rows"], inside, "public_rows in a read")
        self.assertEqual(observatory._READS, {})

    def test_the_order_dependent_fields_differ_between_the_two_stored_orders(self) -> None:
        # Guards the fixture itself: receipt order and stored-row order disagree on these outcomes.
        local = {row["internal_outcome_id"]: row for row in json.loads(EXPECTED["ordering"]["public_rows"])[1]}
        self.assertEqual((local["run-order"]["disposition"], local["run-order"]["publication_status"]), ("waiting", "published"))
        connection = consumer.open_read_only(self.store)
        try:
            records = outcome_quality._receipts(connection)[0]["run-order"]
        finally:
            connection.close()
        self.assertEqual([r.get("disposition") for r in records if r["kind"] == "outcome.disposition"][-1], "satisfied")
        self.assertEqual([r.get("status") for r in records if r["kind"] == "publication.result"][-1], "failed")


class OnePassTests(OrderingStore):
    def test_one_read_passes_over_outcome_events_once_and_otherwise_only_searches_by_key(self) -> None:
        receipt = normalize_sql(outcome_quality.RECEIPT_QUERY)
        for name, scope in fixture.SCOPES.items():
            with self.subTest(scope=name):
                statements = [normalize_sql(sql) for sql in self.traced(scope)]
                self.assertEqual(statements.count(receipt), 1)
                for sql in {sql for sql in statements if "FROM outcome_events" in sql and sql != receipt}:
                    self.assertFalse([line for line in self.plan(sql) if line.startswith("SCAN")], sql)
                self.assertEqual(sum("FROM sqlite_master" in sql for sql in statements), 1)
                self.assertEqual([sql for sql in statements if "FROM sessions WHERE project_id=" in sql], [])
                self.assertLessEqual(sum("FROM sessions WHERE last_ts>=" in sql for sql in statements), 1)
                self.assertEqual([sql for sql in statements if "FROM code_observations WHERE native_revision=" in sql], [])
                scans = [sql for sql in statements if sql.startswith(("SELECT", "WITH")) and any(line == "SCAN sessions" for line in self.plan(sql))]
                self.assertLessEqual(len(scans), 2, scans)

    def test_no_table_is_read_in_full_more_than_once_per_read(self) -> None:
        # A full read is any SCAN of a table (or of the alias SQLite prints): of its rows, through an
        # index, or through a covering index. SEARCH plans read a keyed range and are not counted.
        full_read = re.compile(r"SCAN (\w+)(?: AS \w+)?(?: USING (?:COVERING )?INDEX .+)?")
        composite = {**fixture.SCOPES["reporting"], "history": {"days": 30}, "weekly_account": True, "sessions": fixture.SCOPES["sessions"]["sessions"]}
        for name, scope in {**fixture.SCOPES, "composite": composite}.items():
            with self.subTest(scope=name):
                scans: dict[str, int] = {}
                for sql in self.traced(scope):
                    sql = normalize_sql(sql)
                    if not re.match(r"(?i)\s*(select|with)\b", sql):
                        continue
                    for line in self.plan(sql):
                        match = full_read.fullmatch(line)
                        if match:
                            scans[match.group(1)] = scans.get(match.group(1), 0) + 1
                self.assertEqual({table: count for table, count in scans.items() if count > 1}, {})
                # The counter sees plain scans (sessions), index scans (the ordered outcome-event pass,
                # source_roots by root_id) and covering-index scans alike.
                self.assertTrue({"sessions", "outcome_events", "source_roots"} <= set(scans), sorted(scans))

    def test_the_shared_root_code_and_conflict_reads_answer_like_the_statements_they_replace(self) -> None:
        listed = portfolio.MAX_LISTED
        connection = sqlite3.connect(self.store)
        try:
            with connection:
                connection.executemany("INSERT INTO import_roots(import_id, environment, status, detail_code, last_checked_at, last_success_at) VALUES(?,?,?,?,?,?)",
                                       [(f"import-{index}", "work", "available", None, "2026-09-16T11:00:00Z", "2026-09-16T11:00:00Z") for index in (3, 1, 2)])
                connection.executemany("INSERT INTO import_conflicts(conflict_key, kind, source_key, detail_code, first_seen_at, last_seen_at, occurrences) VALUES(?,?,?,?,?,?,?)",
                                       [(f"conflict-{index:03d}", "event_identity", f"import:{index % 3}", "differs", "2026-09-01T00:00:00Z",
                                         f"2026-09-{1 + index % 9:02d}T00:00:00Z", index) for index in range(listed + 7)])
                connection.executemany("INSERT INTO code_observations(change_id, project_id, native_revision, at, files_changed, insertions, deletions) VALUES(?,?,?,?,?,?,?)",
                                       [(f"change-{index}", f"proj-{index % 2}", f"{index:040x}", f"2026-09-1{index}T00:00:00Z", 1, 2, 3) for index in range(4)])
        finally:
            connection.close()
        for conflicts in ("many", "none"):
            connection = consumer.open_read_only(self.store)
            try:
                total = connection.execute("SELECT COUNT(*) FROM import_conflicts").fetchone()[0]
                items = [dict(row) for row in connection.execute("SELECT kind, source_key, detail_code, occurrences, first_seen_at, last_seen_at FROM import_conflicts ORDER BY last_seen_at DESC, conflict_key LIMIT ?", (listed,))]
                source_roots = [tuple(row) for row in connection.execute("SELECT * FROM source_roots ORDER BY root_id")]
                import_roots = [tuple(row) for row in connection.execute("SELECT * FROM import_roots ORDER BY import_id")]
                code_projects = {row[0] for row in connection.execute("SELECT DISTINCT project_id FROM code_observations")}
                with observatory.read_scope(connection):
                    self.assertEqual(portfolio.conflicts_view(connection), {"total": int(total), "items": items})
                    self.assertEqual([tuple(row) for row in observatory.source_root_rows(connection)], source_roots)
                    self.assertEqual([tuple(row) for row in portfolio.import_root_rows(connection)], import_roots)
                    self.assertEqual({row["project_id"] for row in code_evidence.observation_rows(connection)}, code_projects)
                self.assertEqual(portfolio.conflicts_view(connection), {"total": int(total), "items": items})
            finally:
                connection.close()
            self.assertEqual((total, len(items)), (listed + 7, listed) if conflicts == "many" else (0, 0))
            self.assertEqual(len(import_roots), 3)
            self.assertEqual(len(code_projects), 2)
            connection = sqlite3.connect(self.store)
            try:
                with connection:
                    connection.execute("DELETE FROM import_conflicts")
            finally:
                connection.close()

    def test_the_shared_run_walk_answers_like_each_run_statement(self) -> None:
        connection = sqlite3.connect(self.store)
        try:
            with connection:
                connection.execute("INSERT INTO runs(started_at, finished_at, mode, status, detail_code) VALUES('2026-09-16T11:55:00Z', '2026-09-16T11:56:00Z', 'incremental', 'failure', 'scan_partial')")
                connection.execute("INSERT INTO runs(started_at, finished_at, mode, status) VALUES('2026-09-16T11:58:00Z', NULL, 'incremental', 'collected')")
        finally:
            connection.close()
        for histories in ("newest collected", "newest failure", "no success at all"):
            if histories == "no success at all":
                connection = sqlite3.connect(self.store)
                try:
                    with connection:
                        connection.execute("UPDATE runs SET status='failure' WHERE status='success'")
                finally:
                    connection.close()
            connection = consumer.open_read_only(self.store)
            try:
                alone = (consumer.generation(connection), consumer.collection_view(connection),
                         tuple(connection.execute("SELECT status FROM runs ORDER BY run_id DESC LIMIT 1").fetchone()))
                with observatory.read_scope(connection):
                    newest = observatory.newest_runs(connection)
                    shared = (consumer.generation(connection), consumer.collection_view(connection), (newest["any"]["status"],))
            finally:
                connection.close()
            self.assertEqual(shared, alone, histories)
            self.assertEqual(alone[1]["status"], "failure")
            self.assertEqual(alone[0]["status"], "never-collected" if histories == "no success at all" else "ok")
            connection = sqlite3.connect(self.store)
            try:
                with connection:
                    connection.execute("DELETE FROM runs WHERE status='collected'")
            finally:
                connection.close()

    def test_the_project_orders_equal_the_statements_they_replace(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            by_cost = [tuple(row) for row in connection.execute("SELECT * FROM projects ORDER BY cost_usd DESC, project_id")]
            in_table_order = [tuple(row) for row in connection.execute("SELECT * FROM projects")]
            with observatory.read_scope(connection):
                self.assertEqual([tuple(row) for row in observatory.projects_by_cost(connection)], by_cost)
                self.assertEqual([tuple(row) for row in observatory.project_rows(connection)], in_table_order)
        finally:
            connection.close()
        self.assertGreater(len(by_cost), 1)

    def test_the_outcome_items_are_built_once_per_read(self) -> None:
        calls = []
        original = outcome_quality._outcome_items

        def counted(*args: object, **kwargs: object) -> object:
            calls.append(1)
            return original(*args, **kwargs)

        with mock.patch.object(outcome_quality, "_outcome_items", counted):
            text, _ = printed(self.project, self.state, fixture.ORDERING_SCOPES["reporting"])
        self.assertEqual(len(calls), 1)
        self.assertBytes(EXPECTED["ordering"]["scopes"]["reporting"], text, "reporting")

    def test_the_overlay_reads_the_same_receipt_sessions_inside_and_outside_a_read(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            alone = consumer._read_oa_session_projects(connection)
            with observatory.read_scope(connection):
                shared = consumer._read_oa_session_projects(connection)
        finally:
            connection.close()
        self.assertEqual(shared, alone)
        self.assertIn(("anthropic", fixture.S4), alone)  # named only by a receipt without an outcome

    def test_project_windows_equal_the_per_project_statements(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            for days in (1, 7, 30, 90):
                since = consumer._iso(fixture.NOW - consumer.dt.timedelta(days=days))
                windows = consumer._project_windows(connection, since)
                for project in connection.execute("SELECT project_id FROM projects"):
                    old = connection.execute(
                        "SELECT COUNT(DISTINCT vendor||':'||session_id) AS sessions, SUM(cost_usd) AS cost, SUM(unpriced_tokens) AS unpriced FROM sessions WHERE project_id=? AND last_ts>=?",
                        (project[0], since)).fetchone()
                    tokens = sum(consumer._tokens(str(s["vendor"]), str(s["tokens_json"])) for s in connection.execute(
                        "SELECT vendor, tokens_json FROM sessions WHERE project_id=? AND last_ts>=?", (project[0], since)))
                    window = windows.get(project[0]) or {"sessions": set(), "cost": [], "unpriced": 0, "tokens": 0}
                    self.assertEqual((len(window["sessions"]), round(float(sum(window["cost"]) if window["cost"] else 0.0), 6), window["unpriced"], window["tokens"]),
                                     (int(old["sessions"] or 0), round(float(old["cost"] or 0.0), 6), int(old["unpriced"] or 0), tokens), (days, project[0]))
        finally:
            connection.close()


class ParseAndCollectorTests(unittest.TestCase):
    def test_batched_decoding_equals_one_by_one_and_falls_back_on_any_surprise(self) -> None:
        texts = [json.dumps({"n": index, "s": "x" * (index % 7), "nested": {"a": [index, None, True]}}) for index in range(9000)]
        self.assertEqual(outcome_quality._parse_records(texts), [json.loads(text) for text in texts])
        for odd in (['{"a":1}', '1,2', '{"b":2}'], ['{"a":1}', '"x"'], ['{"a":1}', '{"b":'], [' {"a":1}\n', '\t{"b":2} '],
                    ['\x0c{"a":1}', '{"b":2}'], ['{"a":1}', b'{"b":2}'], ['{"a":1}', None], ['{"a":[' * 5 + ']' * 5 + '}']):
            with self.subTest(odd=odd):
                try:
                    expected = [json.loads(text) for text in odd]
                except (TypeError, ValueError) as error:
                    with self.assertRaises(type(error)) as raised:
                        outcome_quality._parse_records(odd)
                    self.assertEqual(str(raised.exception), str(error))
                else:
                    self.assertEqual(outcome_quality._parse_records(odd), expected)

    def test_a_batch_never_accepts_records_that_one_by_one_decoding_rejects(self) -> None:
        for odd in (
            # The review's example: two texts that join into two objects though neither is one object.
            ['{"a":1},{"b":"', '"}'],
            # Brace-delimited texts whose string would run across the join into a third text's extra object.
            ['{"a":"}', '{"}', '{"c":1},{"d":2}'],
            # An array left open in one text and closed in the next, while a third text holds two objects:
            # the batch would hold one object per text without each text being one object.
            ['{"a":[{}', '{}]}', '{"c":1},{"d":2}'],
            # A text that copies the separator's shape around a guessed marker.
            ['{"a":[{}', '{}]},"' + "0" * 32 + '",{"x":1}'],
        ):
            with self.subTest(odd=odd):
                with self.assertRaises(json.JSONDecodeError) as start:
                    [json.loads(text) for text in odd]  # the start commit decodes each stored record alone
                with self.assertRaises(json.JSONDecodeError) as batched:
                    outcome_quality._parse_records(odd)
                self.assertEqual(str(batched.exception), str(start.exception))

    def test_the_cycle_collector_is_paused_only_for_the_read(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            project, state = fixture.build(Path(temporary))
            states = []
            original = outcome_quality.quality_view

            def observed(*args: object, **kwargs: object) -> object:
                states.append(gc.isenabled())
                return original(*args, **kwargs)

            self.assertTrue(gc.isenabled())
            with mock.patch.object(outcome_quality, "quality_view", observed):
                printed(project, state, {})
            self.assertEqual(states, [False])
            self.assertTrue(gc.isenabled())
            gc.disable()
            try:
                printed(project, state, {})
                self.assertFalse(gc.isenabled())
            finally:
                gc.enable()

    def test_an_overlapping_read_that_finds_the_collector_off_never_leaves_it_off(self) -> None:
        # Read A turns the collector off; read B finds it off; A ends and turns it back on; then B goes on.
        self.assertTrue(gc.isenabled())
        first, second = consumer._collector_paused(), consumer._collector_paused()
        isenabled = gc.isenabled

        def found_then_first_read_ends() -> bool:
            found = isenabled()
            first.__exit__(None, None, None)
            return found

        try:
            first.__enter__()
            self.assertFalse(gc.isenabled())
            with mock.patch.object(gc, "isenabled", found_then_first_read_ends):
                second.__enter__()
            self.assertTrue(gc.isenabled(), "a read that found the cycle collector off turned it off")
            second.__exit__(None, None, None)
            self.assertTrue(gc.isenabled(), "an overlapping read left the cycle collector off")
        finally:
            gc.enable()

    def test_a_table_probe_inside_a_read_reads_the_catalog_once(self) -> None:
        connection = sqlite3.connect(":memory:")
        statements: list[str] = []
        connection.set_trace_callback(statements.append)
        try:
            connection.execute("CREATE TABLE present (x)")
            statements.clear()
            self.assertTrue(observatory.has_table(connection, "present"))
            self.assertFalse(observatory.has_table(connection, "absent"))
            self.assertEqual(len(statements), 2)
            statements.clear()
            with observatory.read_scope(connection):
                self.assertEqual([observatory.has_table(connection, name) for name in ("present", "absent", "present")], [True, False, True])
            self.assertEqual(len([sql for sql in statements if re.search("sqlite_master", sql)]), 1)
        finally:
            connection.close()



class FeedbackPassTests(OrderingStore):
    FEEDBACK = {"version": 1, "start": "2026-09-14", "end": "2026-09-17", "timezone": "America/Chicago"}

    def scans(self, scope: dict[str, object]) -> tuple[dict[str, int], list[str]]:
        full_read = re.compile(r"SCAN (\w+)(?: AS \w+)?(?: USING (?:COVERING )?INDEX .+)?")
        counted: dict[str, int] = {}
        statements = [normalize_sql(sql) for sql in self.traced(scope)]
        for sql in statements:
            if not re.match(r"(?i)\s*(select|with)\b", sql):
                continue
            for line in self.plan(sql):
                match = full_read.fullmatch(line)
                if match:
                    counted[match.group(1)] = counted.get(match.group(1), 0) + 1
        return counted, statements

    def test_the_feedback_read_shares_the_one_receipt_pass_and_adds_no_large_scan(self) -> None:
        for name in ("default", "reporting"):
            with self.subTest(scope=name):
                before, plain = self.scans(fixture.SCOPES[name])
                after, statements = self.scans({**fixture.SCOPES[name], "feedback": self.FEEDBACK})
                self.assertEqual(statements.count(normalize_sql(outcome_quality.RECEIPT_QUERY)), 1)
                for table in ("outcome_events", "sessions", "usage_observations", "execution_timing_receipts"):
                    self.assertEqual(after.get(table, 0), before.get(table, 0), table)
                # Only the small receipt-root table is read once more, for per-source coverage.
                self.assertEqual({t: c - before.get(t, 0) for t, c in after.items() if c != before.get(t, 0)}, {"receipt_roots": 1})
                self.assertLessEqual(len(statements) - len(plain), 3)

    def test_the_ordering_receipts_partition_exactly(self) -> None:
        text, error = printed(self.project, self.state, {"feedback": self.FEEDBACK})
        self.assertEqual(error, "")
        first = json.loads(text)["feedback"]["first_seen_outcomes"]
        self.assertEqual(first["eligible"], 7)  # run-one..run-five, run-order, run-late
        self.assertEqual(sum(first["by_status"].values()), first["eligible"])
        self.assertEqual(first["observed"] + first["missing"], first["eligible"])
        self.assertEqual(sum(day["eligible"] for day in first["by_local_date"]), first["eligible"])


if __name__ == "__main__":
    unittest.main()
