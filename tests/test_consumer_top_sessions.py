"""MC-R09 consumer half: the additive ``top_sessions`` scope, one UTC day's heaviest sessions.

Every store here is test-built from synthetic transcripts: the TQ fixture (an event in two files,
one event id under two sessions, a row without a day, sessions that cross midnight) and, for the
busy-day tests, the same fixture plus thirteen sessions on one day. No repository data file is read.
"""

from __future__ import annotations

import json
import math
import re
import sqlite3
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import consumer
import metric_catalog
import observatory
import usage
from tests import consumer_fixture as fixture
from tests.consumer_fixture import EXPECTED, FixtureStore, printed
from tools import consumer_profile
from tools.consumer_profile import normalize_sql

REPOSITORY = Path(__file__).resolve().parents[1]
BUSY_DAY = "2026-09-12"
MIDNIGHT = "c0000000-0000-4000-8000-000000000001"  # 23:30 on the busy day and 00:30 on the next
UNDATED = 11  # the busy session whose transcript also holds a message without a timestamp
COPIED = 5  # the busy session whose message was copied into a second root
DAY_PLAN = ["SEARCH o USING INDEX observations_day (day_utc=?)", "CORRELATED SCALAR SUBQUERY 1",
            "SEARCH d USING INDEX observations_event (event_id=?)"]
SESSION_PLAN = "SEARCH sessions USING INDEX sqlite_autoindex_sessions_1 (session_key=?)"
# A full read is any SCAN of a table, through an index or not (the TQ tests' rule); SEARCH reads a keyed range.
FULL_READ = re.compile(r"SCAN (\w+)(?: AS \w+)?(?: USING (?:COVERING )?INDEX .+)?")
# The row keys Obsidian Agent's published adapter reads (see OAAdapterInterfaceTests), plus rank.
ROW_KEYS = {"rank", "vendor", "session_ref", "project", "tokens", "api_equivalent_cost_usd", "unpriced_tokens", "reason"}
REASONS = {None, "session-spans-days", "session-total-differs"}


def busy(k: int) -> str:
    return f"b0000000-0000-4000-8000-{k:012d}"


def size(k: int) -> int:
    """A busy session's tokens that day: a fixture message counts its size plus 10."""
    return 1000 + 100 * k + 10


def write_busy_day(base: Path) -> None:
    """Twelve one-message sessions of distinct sizes inside the busy day, and the midnight session."""
    sources = base / "sources"
    for k in range(1, 13):
        rows = [fixture._claude(busy(k), "/fixture/repo-a" if k % 2 else "/fixture/repo-b", f"busy-{k}", f"{BUSY_DAY}T{k:02d}:00:00Z", 1000 + 100 * k)]
        if k == UNDATED:
            rows.append(fixture._claude(busy(k), "/fixture/repo-a", f"busy-{k}-undated", None, 50))
        fixture._write(sources / "wsl_claude" / "busy" / f"{busy(k)}.jsonl", rows)
    fixture._write(sources / "windows_claude" / "busy" / f"{busy(COPIED)}.jsonl",
                   [fixture._claude(busy(COPIED), "/fixture/repo-a", f"busy-{COPIED}", f"{BUSY_DAY}T{COPIED:02d}:00:00Z", 1000 + 100 * COPIED)])
    fixture._write(sources / "wsl_claude" / "busy" / f"{MIDNIGHT}.jsonl", [
        fixture._claude(MIDNIGHT, "/fixture/repo-b", "midnight-1", f"{BUSY_DAY}T23:30:00Z", 5000),
        fixture._claude(MIDNIGHT, "/fixture/repo-b", "midnight-2", "2026-09-13T00:30:00Z", 200),
    ])


def public_id(vendor: str, session: str) -> str:
    return observatory.public_session_id(vendor, session)


def block(project: Path, state: Path, request: object) -> dict:
    """The block as a consumer prints it (standard error is kept apart)."""
    text, _error = printed(project, state, {"top_sessions": request})
    return json.loads(text)["top_sessions"]


def by_session(rows: list[dict]) -> dict[str, dict]:
    return {row["session_ref"]: row for row in rows}


class BusyDayStore(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)
        write_busy_day(self.base)
        self.project, self.state = fixture.build(self.base)
        self.store = self.state / fixture.STORE_NAME

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def view(self, request: object) -> dict:
        return block(self.project, self.state, request)

    def write(self, sql: str, params: tuple[object, ...] = ()) -> None:
        connection = sqlite3.connect(self.store)
        try:
            with connection:
                connection.execute("PRAGMA foreign_keys=ON")
                connection.execute(sql, params)
        finally:
            connection.close()

    def day_rows(self, day: str) -> list[sqlite3.Row]:
        """The day's rows under the collector's own duplicate rule: its full DEDUP_QUERY, read here as the oracle."""
        connection = consumer.open_read_only(self.store)
        try:
            return [row for row in connection.execute(observatory.DEDUP_QUERY) if row["day_utc"] == day]
        finally:
            connection.close()


class BusyDayTests(BusyDayStore):
    def test_sessions_are_ranked_by_their_tokens_that_day_highest_first(self) -> None:
        totals: dict[tuple[str, str], dict[str, int]] = {}
        for row in self.day_rows(BUSY_DAY):
            observatory.add_classes(totals.setdefault((row["vendor"], row["session_id"]), observatory.zero_classes()), row)
        expected = sorted(((usage.token_total(vendor, observatory.vendor_classes(vendor, classes)), vendor, public_id(vendor, session))
                           for (vendor, session), classes in totals.items()), key=lambda item: (-item[0], item[1], item[2]))
        result = self.view({"day": BUSY_DAY, "limit": 10})
        self.assertEqual(set(result), {"contract", "metric_id", "status", "day", "limit", "sessions_on_day", "sessions", "basis"})
        self.assertEqual((result["contract"], result["status"], result["day"], result["limit"]), ("telemetry-top-sessions-v1", "current", BUSY_DAY, 10))
        catalog = {row["metric_id"]: row for row in metric_catalog.catalog_rows()}
        self.assertEqual((catalog[result["metric_id"]]["surface"], catalog[result["metric_id"]]["unit"]), ("machine-only", "tokens"))
        self.assertEqual(result["sessions_on_day"], len(expected))
        self.assertEqual(result["sessions_on_day"], 13)
        self.assertEqual([(row["rank"], row["vendor"], row["session_ref"], row["tokens"]) for row in result["sessions"]],
                         [(rank, vendor, public, tokens) for rank, (tokens, vendor, public) in enumerate(expected[:10], 1)])
        # The midnight session counts only its 23:30 message that day, and still leads; then the busy sessions by size.
        self.assertEqual([(row["session_ref"], row["tokens"]) for row in result["sessions"]],
                         [(public_id("anthropic", MIDNIGHT), 5010)] + [(public_id("anthropic", busy(k)), size(k)) for k in range(12, 3, -1)])

    def test_a_whole_day_session_carries_the_dollars_of_its_rows_that_day(self) -> None:
        rows = self.day_rows(BUSY_DAY)
        prices = usage.load_prices(self.project / "prices.json")
        whole = [row for row in self.view({"day": BUSY_DAY, "limit": 10})["sessions"] if row["reason"] is None]
        self.assertEqual(sorted(row["session_ref"] for row in whole), sorted(public_id("anthropic", busy(k)) for k in (12, 10, 9, 8, 7, 6, 5, 4)))
        for row in whole:
            with self.subTest(session=row["session_ref"]):
                mine = [item for item in rows if public_id(item["vendor"], item["session_id"]) == row["session_ref"]]
                cost, unpriced, _classes, _models = observatory.price_observations("anthropic", mine, prices)
                self.assertGreater(row["api_equivalent_cost_usd"], 0)
                self.assertAlmostEqual(row["api_equivalent_cost_usd"], cost, places=9)
                self.assertEqual(row["unpriced_tokens"], unpriced)

    def test_limit_defaults_to_three_allows_ten_and_names_an_out_of_range_value(self) -> None:
        ten = self.view({"day": BUSY_DAY, "limit": 10})
        self.assertEqual((len(ten["sessions"]), ten["sessions_on_day"]), (10, 13))
        self.assertEqual([row["rank"] for row in ten["sessions"]], list(range(1, 11)))
        default = self.view({"day": BUSY_DAY})
        self.assertEqual((default["limit"], default["sessions"]), (3, ten["sessions"][:3]))
        self.assertEqual(self.view({"day": BUSY_DAY, "limit": 1})["sessions"], ten["sessions"][:1])
        message = "top_sessions.limit must be an integer from 1 to 10"
        for limit in (0, 11, -1, 100, True, False, "3", 3.0, None, [3]):
            with self.subTest(limit=limit):
                self.assertEqual(self.view({"day": BUSY_DAY, "limit": limit}), {"status": "error", "error": message})

    def test_day_must_be_a_utc_calendar_date(self) -> None:
        message = "top_sessions.day must be a UTC date (YYYY-MM-DD)"
        for request in ({}, {"limit": 3}, {"day": None}, {"day": 20260912}, {"day": "2026-9-12"}, {"day": "2026-02-30"},
                        {"day": "2026-09-12T00:00:00Z"}, {"day": "20260912"}, {"day": " 2026-09-12"}, "2026-09-12", None, ["2026-09-12"]):
            with self.subTest(request=request):
                self.assertEqual(self.view(request), {"status": "error", "error": message})
        empty = self.view({"day": "2026-09-01"})
        self.assertEqual((empty["status"], empty["sessions_on_day"], empty["sessions"]), ("current", 0, []))

    def test_an_invalid_request_leaves_the_rest_of_the_view_unchanged(self) -> None:
        bad = consumer.consumer_view(self.project, self.state, {"days": 30, "top_sessions": {"day": BUSY_DAY, "limit": 11}}, now=fixture.NOW)
        good = consumer.consumer_view(self.project, self.state, {"days": 30, "top_sessions": {"day": BUSY_DAY, "limit": 10}}, now=fixture.NOW)
        self.assertEqual(bad["top_sessions"]["status"], "error")
        self.assertEqual(good["top_sessions"]["status"], "current")
        for view in (bad, good):
            del view["top_sessions"], view["scope"]["top_sessions"]
        self.assertEqual(bad, good)

    def test_an_event_copied_into_a_second_root_counts_once(self) -> None:
        self.assertEqual(sum(row["session_id"] == busy(COPIED) for row in self.day_rows(BUSY_DAY)), 1)
        copied = by_session(self.view({"day": BUSY_DAY, "limit": 10})["sessions"])[public_id("anthropic", busy(COPIED))]
        self.assertEqual((copied["tokens"], copied["reason"]), (size(COPIED), None))

    def test_undated_usage_in_a_session_inside_the_day_reads_session_total_differs(self) -> None:
        row = by_session(self.view({"day": BUSY_DAY})["sessions"])[public_id("anthropic", busy(UNDATED))]
        self.assertEqual((row["rank"], row["tokens"]), (3, size(UNDATED)))
        self.assertEqual((row["api_equivalent_cost_usd"], row["unpriced_tokens"], row["reason"]), (None, None, "session-total-differs"))


class FixtureDayTests(FixtureStore):
    def view(self, day: str) -> dict:
        return block(self.project, self.state, {"day": day, "limit": 10})

    def test_an_event_in_two_files_counts_once(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            copies = connection.execute("SELECT COUNT(*) FROM usage_observations WHERE session_id=? AND day_utc='2026-09-14'", (fixture.S1,)).fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(copies, 2)
        rows = self.view("2026-09-14")["sessions"]
        self.assertEqual([(row["session_ref"], row["tokens"]) for row in rows],
                         [(public_id("anthropic", fixture.S1), 70), (public_id("openai", fixture.C1), 55)])

    def test_an_event_id_under_two_sessions_counts_once_under_the_lowest_file(self) -> None:
        # The shared message sits in S2's file and in S3's file; S2's file id is the lower, so the day holds it under S2.
        result = self.view("2026-09-15")
        self.assertEqual(result["sessions_on_day"], 2)
        self.assertEqual([(row["session_ref"], row["tokens"]) for row in result["sessions"]],
                         [(public_id("anthropic", fixture.S2), 70), (public_id("anthropic", fixture.S1), 50)])
        self.assertNotIn(public_id("anthropic", fixture.S3), json.dumps(result))

    def test_a_session_crossing_midnight_has_null_dollars_with_session_spans_days(self) -> None:
        for day, vendor, session in (("2026-09-14", "anthropic", fixture.S1), ("2026-09-15", "anthropic", fixture.S1),
                                     ("2026-09-13", "openai", fixture.C1), ("2026-09-14", "openai", fixture.C1)):
            with self.subTest(day=day, session=session):
                row = by_session(self.view(day)["sessions"])[public_id(vendor, session)]
                self.assertGreater(row["tokens"], 0)
                self.assertEqual((row["api_equivalent_cost_usd"], row["unpriced_tokens"], row["reason"]), (None, None, "session-spans-days"))

    def test_a_session_inside_the_day_carries_its_recorded_dollars(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            recorded = {row["session_id"]: (row["cost_usd"], row["unpriced_tokens"]) for row in connection.execute("SELECT * FROM sessions")}
        finally:
            connection.close()
        for day, session in (("2026-09-15", fixture.S2), ("2026-09-16", fixture.S4)):
            with self.subTest(day=day):
                row = by_session(self.view(day)["sessions"])[public_id("anthropic", session)]
                self.assertGreater(row["api_equivalent_cost_usd"], 0)
                self.assertEqual((row["api_equivalent_cost_usd"], row["unpriced_tokens"], row["reason"]), (*recorded[session], None))

    def test_rows_newer_than_the_session_record_read_session_total_differs(self) -> None:
        # A scan committed before its derived rebuild: one more S2 row that day, and a session with no record yet.
        unrecorded = "77777777-7777-4777-8777-777777777777"
        self.write(observatory.OBSERVATION_INSERT, ("062cabcacfaa6f07", "e" * 64, fixture.S2, "anthropic", "wsl", "2026-09-15", "2026-09-15T11:30:00Z",
                                                    "claude-opus-5", 9, 0, 0, 0, 0, 0, 1, 0, None))
        self.write(observatory.OBSERVATION_INSERT, ("062cabcacfaa6f07", "d" * 64, unrecorded, "anthropic", "wsl", "2026-09-15", "2026-09-15T11:40:00Z",
                                                    "claude-opus-5", 500, 0, 0, 0, 0, 0, 10, 0, None))
        rows = self.view("2026-09-15")["sessions"]
        self.assertEqual(rows[0], {"rank": 1, "vendor": "anthropic", "session_ref": public_id("anthropic", unrecorded), "project": None,
                                   "tokens": 510, "api_equivalent_cost_usd": None, "unpriced_tokens": None, "reason": "session-total-differs"})
        s2 = by_session(rows)[public_id("anthropic", fixture.S2)]
        self.assertEqual((s2["tokens"], s2["api_equivalent_cost_usd"], s2["unpriced_tokens"], s2["reason"]), (80, None, None, "session-total-differs"))

    def test_rows_name_the_public_session_ref_and_project_and_no_private_value(self) -> None:
        connection = consumer.open_read_only(self.store)
        try:
            public, _local = observatory.machine_datasets(connection)
            private = [value for row in connection.execute("SELECT session_id, raw_cwd FROM sessions") for value in row if value]
        finally:
            connection.close()
        published = {(row["vendor"], row["session_id"]): row["project_id"] for row in public["sessions"]}
        text = ""
        for day in ("2026-09-13", "2026-09-14", "2026-09-15", "2026-09-16"):
            rows = self.view(day)["sessions"]
            text += json.dumps(rows)
            for row in rows:
                with self.subTest(day=day, session=row["session_ref"]):
                    self.assertEqual(set(row), ROW_KEYS)
                    # session_ref is the public sessions dataset's session_id; project is that dataset's public project_id.
                    self.assertEqual(row["project"], published[(row["vendor"], row["session_ref"])])
        self.assertTrue(private)
        for value in private:
            self.assertNotIn(value, text)
        self.assertNotIn("UNIQUE_PRIVATE_MESSAGE_BODY", text)

    def test_existing_scopes_print_the_same_bytes_with_or_without_top_sessions(self) -> None:
        self.assertEqual(set(EXPECTED["scopes"]), set(fixture.SCOPES))
        for name, scope in fixture.SCOPES.items():
            with self.subTest(scope=name):
                text, error = printed(self.project, self.state, scope)
                self.assertParity(name, text)
                self.assertEqual(error, "")
                text, error = printed(self.project, self.state, {**scope, "top_sessions": {"day": "2026-09-15", "limit": 10}})
                view = json.loads(text)
                self.assertEqual((view["top_sessions"]["status"], len(view["top_sessions"]["sessions"])), ("current", 2))
                del view["top_sessions"], view["scope"]["top_sessions"]
                self.assertParity(name, json.dumps(view, sort_keys=True, separators=(",", ":"), ensure_ascii=True))
                self.assertEqual(error, "")

    def test_a_read_without_a_store_has_no_block(self) -> None:
        view = consumer.consumer_view(self.project, self.base / "absent", {"top_sessions": {"day": "2026-09-15"}}, now=fixture.NOW)
        self.assertEqual(view["status"], "not-configured")
        self.assertNotIn("top_sessions", view)


class ReadPathTests(BusyDayStore):
    def plan(self, sql: str, params: tuple[object, ...] | None = None) -> list[str]:
        connection = sqlite3.connect(f"file:{self.store}?mode=ro", uri=True)
        try:
            return [str(row[3]) for row in connection.execute(f"EXPLAIN QUERY PLAN {sql}", params if params is not None else [None] * sql.count("?"))]
        finally:
            connection.close()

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

    def full_reads(self, statements: list[str]) -> tuple[dict[str, int], int]:
        """Full table reads per table, and plans that sort with a temporary tree, over the given statements."""
        scans: dict[str, int] = {}
        sorts = 0
        for sql in statements:
            if not re.match(r"(?i)\s*(select|with)\b", sql):
                continue
            for line in self.plan(sql):
                match = FULL_READ.fullmatch(line)
                if match:
                    scans[match.group(1)] = scans.get(match.group(1), 0) + 1
                sorts += line.startswith("USE TEMP B-TREE")
        return scans, sorts

    def test_the_day_rows_come_through_the_day_index_and_each_duplicate_check_is_a_keyed_event_search(self) -> None:
        self.assertEqual(self.plan(consumer.TOP_SESSIONS_QUERY, (BUSY_DAY,)), DAY_PLAN)

    def test_the_block_alone_runs_one_day_read_and_one_keyed_lookup_per_listed_session(self) -> None:
        statements: list[str] = []
        connection = consumer.open_read_only(self.store)
        connection.set_trace_callback(lambda sql: statements.append(normalize_sql(sql)))
        try:
            result = consumer.top_sessions_view(connection, {"day": BUSY_DAY, "limit": 10})
        finally:
            connection.close()
        day_read = normalize_sql(consumer.TOP_SESSIONS_QUERY)
        self.assertEqual(len(result["sessions"]), 10)
        self.assertEqual(statements.count(day_read), 1)
        lookups = [sql for sql in statements if sql != day_read]
        self.assertEqual(len(lookups), 10)
        self.assertEqual(self.plan(day_read), DAY_PLAN)
        for sql in set(lookups):
            self.assertRegex(sql, r"^SELECT .+ FROM sessions WHERE session_key=\? AND vendor=\? AND session_id=\?$")
            self.assertEqual(self.plan(sql), [SESSION_PLAN])
        self.assertEqual(self.full_reads(statements), ({}, 0))

    def test_adding_the_scope_to_a_read_adds_no_full_table_read_and_no_temporary_sort(self) -> None:
        for name, scope in fixture.SCOPES.items():
            with self.subTest(scope=name):
                without = self.traced(scope)
                with_scope = self.traced({**scope, "top_sessions": {"day": BUSY_DAY, "limit": 10}})
                added = [sql for sql in with_scope if sql not in without]
                self.assertIn(normalize_sql(consumer.TOP_SESSIONS_QUERY), added)
                self.assertEqual(self.full_reads(added), ({}, 0))
                self.assertEqual(self.full_reads(with_scope)[0], self.full_reads(without)[0])


def oa_adapter_row(row: dict) -> dict:
    """One session row as Obsidian Agent's published adapter keeps it, reproduced here to pin the interface.

    OA main 197f8981, src/obsidian_agent/console_sources/usage.py ``_top_sessions``: a string of at most 160
    characters for vendor, session_ref and project; a non-negative int for tokens and unpriced_tokens; a finite
    non-negative number for api_equivalent_cost_usd. Anything else becomes null there, unknown keys are ignored,
    and reason "session-spans-days" is kept with null dollars.
    """
    item = {key: row[key] if isinstance(row.get(key), str) and len(row[key]) <= 160 else None for key in ("vendor", "session_ref", "project")}
    for key in ("tokens", "unpriced_tokens"):
        item[key] = row[key] if type(row.get(key)) is int and row[key] >= 0 else None
    amount = row.get("api_equivalent_cost_usd")
    item["api_equivalent_cost_usd"] = amount if type(amount) in (int, float) and math.isfinite(amount) and amount >= 0 else None
    if row.get("reason") == "session-spans-days":
        item.update(reason="session-spans-days", api_equivalent_cost_usd=None, unpriced_tokens=None)
    return item


class OAAdapterInterfaceTests(BusyDayStore):
    """Pins the row interface of Obsidian Agent's published top_sessions adapter.

    OA's Usage & cost source (OA main 197f8981, src/obsidian_agent/console_sources/usage.py ``_top_sessions``, pinned
    there by tests/unified_usage/test_direct_call_usage.py and test_direct_call_browser.py) reads each row's vendor,
    session_ref, project, tokens, api_equivalent_cost_usd, unpriced_tokens and reason, and ignores other keys, so a
    renamed key would silently show no session, project or reason there.
    """

    def test_rows_carry_exactly_the_keys_and_types_the_oa_adapter_accepts(self) -> None:
        unrecorded = "77777777-7777-4777-8777-777777777777"
        self.write(observatory.OBSERVATION_INSERT, ("062cabcacfaa6f07", "d" * 64, unrecorded, "anthropic", "wsl", BUSY_DAY, f"{BUSY_DAY}T12:30:00Z",
                                                    "claude-opus-5", 3000, 0, 0, 0, 0, 0, 10, 0, None))
        rows = [row for day in (BUSY_DAY, "2026-09-13", "2026-09-14", "2026-09-15", "2026-09-16") for row in self.view({"day": day, "limit": 10})["sessions"]]
        self.assertEqual({row["reason"] for row in rows}, REASONS)  # whole-day, crossing midnight, undated usage and no record
        self.assertIn(None, {row["project"] for row in rows})
        for row in rows:
            with self.subTest(session=row["session_ref"]):
                self.assertEqual(set(row), ROW_KEYS)
                self.assertIs(type(row["rank"]), int)
                self.assertGreaterEqual(row["rank"], 1)
                for key in ("vendor", "session_ref"):
                    self.assertIs(type(row[key]), str)
                    self.assertLessEqual(len(row[key]), 160)
                self.assertRegex(row["session_ref"], r"^sess-[0-9a-f]{16}$")
                if row["project"] is None:  # only a session the store has not recorded yet
                    self.assertEqual(row["reason"], "session-total-differs")
                else:
                    self.assertIs(type(row["project"]), str)
                    self.assertLessEqual(len(row["project"]), 160)
                self.assertIs(type(row["tokens"]), int)
                self.assertGreaterEqual(row["tokens"], 0)
                self.assertIn(row["reason"], REASONS)
                if row["reason"] is None:
                    self.assertIs(type(row["unpriced_tokens"]), int)
                    self.assertGreaterEqual(row["unpriced_tokens"], 0)
                    self.assertIs(type(row["api_equivalent_cost_usd"]), float)
                    self.assertTrue(math.isfinite(row["api_equivalent_cost_usd"]) and row["api_equivalent_cost_usd"] >= 0)
                else:
                    self.assertEqual((row["api_equivalent_cost_usd"], row["unpriced_tokens"]), (None, None))
                # The adapter keeps every value it reads unchanged; only reason session-total-differs has no text there.
                kept = oa_adapter_row(row)
                self.assertEqual({key: kept[key] for key in ROW_KEYS - {"rank", "reason"}}, {key: row[key] for key in ROW_KEYS - {"rank", "reason"}})
                self.assertEqual(kept.get("reason"), row["reason"] if row["reason"] == "session-spans-days" else None)


class ProfileTests(BusyDayStore):
    def test_one_cost_only_profile_with_the_scope_attributes_the_block_and_reads_no_table_in_full(self) -> None:
        full = {"days": 30, "top_sessions": {"day": BUSY_DAY, "limit": 10}}
        receipt = consumer_profile.profile(state_root=self.state, project_root=self.project, base_root=REPOSITORY, base_commit="0" * 40,
                                           full_scope=full, clock=fixture.NOW)
        self.assertTrue(receipt["copies_removed"])
        self.assertEqual(receipt["scopes"]["full"]["keys"], ["days", "top_sessions"])
        run = receipt["scopes"]["full"]["base"]
        self.assertTrue(run["traced"]["self_consistent"])
        blocks = {item["block"]: item for item in run["traced"]["blocks"]}
        self.assertEqual(blocks["consumer.top_sessions_view"]["calls"], 1)
        plans = [line for statement in blocks["consumer.top_sessions_view"]["statements"] for line in statement["plan"] or []]
        self.assertIn(DAY_PLAN[0], plans)
        self.assertEqual([line for line in plans if FULL_READ.fullmatch(line) or line.startswith("USE TEMP B-TREE")], [])
        minimal = {item["block"] for item in receipt["scopes"]["minimal"]["base"]["traced"]["blocks"]}
        self.assertNotIn("consumer.top_sessions_view", minimal)
        self.assertEqual(consumer_profile.safe_path(("top_sessions", "sessions", 0, "tokens")), "$.top_sessions.<key>[0].<key>")
        text = json.dumps(receipt)
        for private in (MIDNIGHT, busy(12), str(self.base)):
            self.assertNotIn(private, text)


if __name__ == "__main__":
    unittest.main()
