"""TQ-R06: store version 6 and its private managed-session usage rollup (the migration commit).

The expected bytes in ``consumer_parity_expected.json`` were printed by the start commit's own
modules (e56643f21857dc103a95a6140d27b10bf934bb57) on the store ``tests/consumer_fixture.py``
builds, at its fixed clock. Whatever readers are installed, a version 6 store must print them.
Every store here is test-built; no repository data file is read.
"""

from __future__ import annotations

import sqlite3
import tempfile
import unittest
from pathlib import Path

import observatory
import stability
from tests import consumer_fixture as fixture
from tests.consumer_fixture import EXPECTED, FixtureStore, printed


class ParityTests(FixtureStore):
    def test_each_recorded_scope_prints_the_start_commits_bytes(self) -> None:
        self.assertEqual(EXPECTED["recorded_from"], "e56643f21857dc103a95a6140d27b10bf934bb57")
        self.assertEqual(set(EXPECTED["scopes"]), set(fixture.SCOPES))
        for name, scope in fixture.SCOPES.items():
            with self.subTest(scope=name):
                text, error = printed(self.project, self.state, scope)
                self.assertParity(name, text)
                self.assertEqual(error, "")


class RollupTests(FixtureStore):
    def row_days(self, connection: sqlite3.Connection, vendor: str, session: str) -> dict[str, dict[str, object]]:
        """The consumer's rule of today, applied by hand: first row per event_id in (event_id, file_id) order."""
        seen, days = set(), {}
        for row in connection.execute("SELECT * FROM usage_observations WHERE vendor=? AND session_id=? ORDER BY event_id, file_id", (vendor, session)):
            if row["event_id"] in seen:
                continue
            seen.add(row["event_id"])
            day = days.setdefault(row["day_utc"] or "", {"events": 0, "latest": "", **{key: 0 for key in observatory.TOKEN_COLUMNS}})
            day["events"] += 1
            day["latest"] = max(day["latest"], row["timestamp_utc"] or "")
            for key in observatory.TOKEN_COLUMNS:
                day[key] += row[key]
        return days

    def rollup_days(self, connection: sqlite3.Connection, vendor: str, session: str) -> dict[str, dict[str, object]]:
        return {row["day_utc"]: {"events": row["events"], "latest": row["latest_timestamp_utc"], **{key: row[key] for key in observatory.TOKEN_COLUMNS}}
                for row in connection.execute("SELECT * FROM managed_usage_days WHERE vendor=? AND session_id=?", (vendor, session))}

    def test_rollup_equals_row_reads_for_duplicates_shared_events_missing_days_and_spans(self) -> None:
        # One more S1 row whose day is missing altogether, added the way a scan adds rows, then rebuilt.
        self.write(observatory.OBSERVATION_INSERT, ("eadb9c834b0cfec9", "f" * 64, fixture.S1, "anthropic", "wsl", None, None, "claude-opus-5", 4, 0, 1, 0, 2, 0, 3, 0, None))
        connection = sqlite3.connect(self.store)
        connection.row_factory = sqlite3.Row
        try:
            self.assertEqual(connection.execute("SELECT stale FROM managed_usage_sessions WHERE vendor='anthropic' AND session_id=?", (fixture.S1,)).fetchone()[0], 1)
            with connection:
                observatory.refresh_managed_rollup(connection)
            managed = {("anthropic", fixture.S1), ("anthropic", fixture.S2), ("anthropic", fixture.S3), ("anthropic", fixture.S5), ("openai", fixture.C1)}
            self.assertEqual({tuple(row) for row in connection.execute("SELECT vendor, session_id FROM managed_usage_sessions WHERE stale=0")}, managed)
            for vendor, session in sorted(managed):
                with self.subTest(session=session):
                    self.assertEqual(self.rollup_days(connection, vendor, session), self.row_days(connection, vendor, session))
            s1 = self.rollup_days(connection, "anthropic", fixture.S1)
            self.assertEqual(sorted(s1), ["", "2026-09-14", "2026-09-15", "unknown"])
            self.assertEqual(s1["2026-09-14"]["events"], 1)  # the event copied into a second file counts once
            self.assertEqual(self.rollup_days(connection, "anthropic", fixture.S5), {})  # bound, never observed, still known
            shared = "2026-09-15"
            self.assertEqual(self.rollup_days(connection, "anthropic", fixture.S2)[shared]["events"], 2)
            self.assertEqual(self.rollup_days(connection, "anthropic", fixture.S3)[shared]["events"], 1)  # the shared event counts under both
            self.assertNotIn(("anthropic", fixture.S4), {tuple(row) for row in connection.execute("SELECT vendor, session_id FROM managed_usage_days")})
        finally:
            connection.close()

    def test_a_derived_rebuild_clears_marks_and_the_digest_ignores_the_rollup(self) -> None:
        connection = sqlite3.connect(self.store)
        connection.row_factory = sqlite3.Row
        try:
            before = observatory.semantic_digest(connection)
            with connection:
                connection.execute("UPDATE managed_usage_sessions SET stale=1")
                connection.execute("DELETE FROM managed_usage_days")
            self.assertEqual(observatory.semantic_digest(connection), before)
            with connection:
                observatory.refresh_managed_rollup(connection)
            self.assertEqual(connection.execute("SELECT COUNT(*) FROM managed_usage_sessions WHERE stale=1").fetchone()[0], 0)
            self.assertEqual(observatory.semantic_digest(connection), before)
        finally:
            connection.close()

    def test_triggers_mark_inserts_updates_and_cascaded_deletes(self) -> None:
        for sql, params in (
            ("UPDATE usage_observations SET output_tokens=output_tokens+1 WHERE session_id=?", (fixture.S2,)),
            ("DELETE FROM usage_observations WHERE session_id=?", (fixture.C1,)),
            ("DELETE FROM source_files WHERE session_id=?", (fixture.S3,)),
        ):
            self.write(sql, params)
        connection = sqlite3.connect(self.store)
        try:
            marked = {row[0] for row in connection.execute("SELECT session_id FROM managed_usage_sessions WHERE stale=1")}
        finally:
            connection.close()
        self.assertEqual(marked, {fixture.S2, fixture.C1, fixture.S3})


class DoctorTests(FixtureStore):
    def test_doctor_store_check_passes_and_names_the_rollup_state(self) -> None:
        settings = fixture.config(self.base)
        (store_status, detail), _ = stability._observatory_status(settings, self.state)
        self.assertEqual(store_status, "ok", detail)
        self.assertTrue(detail.endswith("_rollup_built_5_marked_0_unbuilt_0"), detail)
        self.write("UPDATE managed_usage_sessions SET stale=1 WHERE session_id=?", (fixture.S1,))
        self.write("DELETE FROM managed_usage_sessions WHERE session_id=?", (fixture.S2,))
        (store_status, detail), _ = stability._observatory_status(settings, self.state)
        self.assertEqual(store_status, "ok", detail)
        self.assertTrue(detail.endswith("_rollup_built_3_marked_1_unbuilt_1"), detail)


class VersionTests(unittest.TestCase):
    def test_store_version_constants_move_together(self) -> None:
        self.assertEqual(observatory.STORE_SCHEMA_VERSION, 6)
        self.assertEqual(stability.OBSERVATORY_STORE_SCHEMA_VERSION, observatory.STORE_SCHEMA_VERSION)

    def test_migration_from_the_earlier_version_builds_the_rollup_on_the_next_rebuild(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            project, state = fixture.build(Path(temporary))
            store = state / observatory.STORE_NAME
            connection = sqlite3.connect(store)
            try:
                with connection:
                    for (name, kind) in connection.execute("SELECT name, type FROM sqlite_master WHERE name LIKE 'managed_usage%'").fetchall():
                        connection.execute(f"DROP {kind.upper()} {name}")
                    connection.execute("PRAGMA user_version=5")
            finally:
                connection.close()
            migrated = observatory.connect_store(store)
            try:
                self.assertEqual(migrated.execute("PRAGMA user_version").fetchone()[0], 6)
                self.assertEqual(migrated.execute("SELECT COUNT(*) FROM managed_usage_sessions").fetchone()[0], 0)
                with migrated:
                    observatory.refresh_managed_rollup(migrated)
                self.assertEqual(migrated.execute("SELECT COUNT(*) FROM managed_usage_sessions WHERE stale=0").fetchone()[0], 5)
                self.assertEqual(observatory.public_summary(migrated)["store_schema_version"], 6)
            finally:
                migrated.close()
            text, error = printed(project, state, fixture.SCOPES["reporting"])
            expected = EXPECTED["scopes"]["reporting"]
            self.assertEqual(fixture.compatibility_bytes(expected, text), expected)
            self.assertEqual(error, "")


if __name__ == "__main__":
    unittest.main()
