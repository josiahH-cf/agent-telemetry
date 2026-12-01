"""MC-CHECK13: the cheaper top_sessions read answers exactly as the start commit's statement and per-row sum did.

The day read now drops each row's own event-index entry by rowid before any table read, and the day's rows are summed
per session in runs. These tests keep the start commit's (7e69a12e6) statement and loop as the reference and check,
on randomly built stores, that the rows, the counted events and the printed block are unchanged. The collector's own
duplicate rule (``observatory.DEDUP_QUERY``) is the oracle: an event counts once, in its lowest file id, over every
file and every day, so a copy in a lower file on another day moves the event to that day. Every store is test-built.
"""

from __future__ import annotations

import hashlib
import itertools
import math
import random
import sqlite3
import tempfile
import unittest
from pathlib import Path

import consumer
import observatory
import usage
from tests import consumer_fixture as fixture

# The start commit's day read and its per-row sum, verbatim.
START_QUERY = ("SELECT o.vendor, o.session_id, " + ", ".join(f"o.{column}" for column in observatory.TOKEN_COLUMNS)
               + " FROM usage_observations AS o WHERE o.day_utc=? AND NOT EXISTS"
               " (SELECT 1 FROM usage_observations AS d WHERE d.event_id=o.event_id AND d.file_id<o.file_id)")
REGISTRY = {"public": {}, "mappings": [], "tail_rules": []}
DAYS = ("2026-09-10", "2026-09-11", "2026-09-12", "2026-09-13")
ROOTS = (("wsl_claude", "anthropic", "wsl"), ("windows_claude", "anthropic", "windows"), ("wsl_codex", "openai", "wsl"))
# Stored values a token column can hold besides a count: SQLite keeps REAL, TEXT and BLOB values in an INTEGER column.
ODD_VALUES = (2.5, -7, "n/a", b"9", -0.5, 2**40)


def start_used(connection: sqlite3.Connection, day: str) -> dict[tuple[str, str], dict[str, int]]:
    cursor = connection.cursor()
    cursor.row_factory = None
    used: dict[tuple[str, str], dict[str, int]] = {}
    for vendor, session_id, *values in cursor.execute(START_QUERY, (day,)):
        classes = used.setdefault((str(vendor), str(session_id)), observatory.zero_classes())
        for key, value in zip(observatory.TOKEN_COLUMNS, values):
            classes[key] += usage.safe_int(value)
    return used


def start_view(connection: sqlite3.Connection, request: dict[str, object]) -> dict[str, object]:
    """The start commit's ``top_sessions_view``, with its statement and loop."""
    day, limit = consumer._top_sessions_request(request)
    used = start_used(connection, day)
    ranked = sorted(((usage.token_total(vendor, observatory.vendor_classes(vendor, classes)), vendor, observatory.public_session_id(vendor, session_id), session_id, classes)
                     for (vendor, session_id), classes in used.items()), key=lambda item: (-item[0], item[1], item[2]))
    sessions = []
    for rank, (tokens, vendor, public_id, session_id, classes) in enumerate(ranked[:limit], 1):
        row = observatory.session_row(connection, vendor, session_id, consumer.TOP_SESSION_COLUMNS)
        reason = consumer._whole_day_reason(row, day, classes)
        sessions.append({"rank": rank, "vendor": vendor, "session_ref": public_id, "project": None if row is None else row["public_label"] or row["project_code"],
                         "tokens": tokens, "api_equivalent_cost_usd": None if reason else float(row["cost_usd"]),
                         "unpriced_tokens": None if reason else int(row["unpriced_tokens"]), "reason": reason})
    return {"contract": consumer.TOP_SESSIONS_CONTRACT, "metric_id": consumer.TOP_SESSIONS_METRIC, "status": "current", "day": day, "limit": limit,
            "sessions_on_day": len(used), "sessions": sessions, "basis": consumer.TOP_SESSIONS_BASIS}


def oracle_used(connection: sqlite3.Connection, day: str) -> dict[tuple[str, str], dict[str, int]]:
    """Each session's tokens that day from the collector's full duplicate pass, the rows it keeps over all days."""
    used: dict[tuple[str, str], dict[str, int]] = {}
    for row in connection.execute(observatory.DEDUP_QUERY):
        if row["day_utc"] == day:
            classes = used.setdefault((str(row["vendor"]), str(row["session_id"])), observatory.zero_classes())
            for key in observatory.TOKEN_COLUMNS:
                classes[key] += usage.safe_int(row[key])
    return used


class StoreBuilder:
    """A migrated store of synthetic usage rows, with the collector's derived session rows."""

    def __init__(self, base: Path) -> None:
        self.base = base
        self.store = base / "state" / observatory.STORE_NAME
        self.connection = observatory.connect_store(self.store)
        self.connection.executemany("INSERT INTO source_roots(root_id,vendor,host_os,root_path,status) VALUES(?,?,?,?,?)",
                                    [(root, vendor, host, f"/fixture/{root}", "ok") for root, vendor, host in ROOTS])
        self.files: dict[str, tuple[str, str, str]] = {}

    def file(self, name: str, root: str, session: str) -> str:
        """A source file whose id is a hash, so the lowest file id of an event is no file's creation order."""
        file_id = hashlib.sha256(name.encode()).hexdigest()[:16]
        if file_id not in self.files:
            vendor, host = next((v, h) for r, v, h in ROOTS if r == root)
            self.connection.execute("INSERT INTO source_files(file_id,root_id,relative_path,vendor,host_os,session_id,raw_cwd,observed_model,first_ts,last_ts,"
                                    "size_bytes,mtime_ns,cursor_offset,parser_state_json,last_scan_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                                    (file_id, root, f"p/{name}.jsonl", vendor, host, session, "/fixture/repo-a", "claude-opus-5", None, None, 1, 1, 1, "{}", "2026-09-16T00:00:00+00:00"))
            self.files[file_id] = (root, vendor, session)
        return file_id

    def row(self, file_id: str, event: str, session: str, day: str | None, tokens: tuple[object, ...]) -> None:
        _root, vendor, _session = self.files[file_id]
        model = "claude-opus-5" if vendor == "anthropic" else "gpt-5.6-sol"
        stamp = None if day is None else f"{day}T{10 + len(event) % 9:02d}:00:00Z"
        self.connection.execute(observatory.OBSERVATION_INSERT, (file_id, event, session, vendor, "wsl", day, stamp, model, *tokens, None))

    def finish(self) -> sqlite3.Connection:
        self.connection.commit()
        project = fixture.project_root(self.base)
        observatory.regenerate_derived(self.connection, REGISTRY, fixture.SALT, usage.load_prices(project / "prices.json"), fixture.NOW)
        self.connection.close()
        return consumer.open_read_only(self.store)


def random_store(base: Path, seed: int) -> sqlite3.Connection:
    """Sessions with copies of their events in other files: on another day, without a day, under another session."""
    rng = random.Random(seed)
    builder = StoreBuilder(base)
    sessions = [(f"{seed:04d}{k:04d}-0000-4000-8000-000000000000", rng.choice(ROOTS)) for k in range(14)]
    for k, (session, (root, _vendor, _host)) in enumerate(sessions):
        builder.file(f"{seed}-{k}-main", root, session)
    events = 0
    for k, (session, (root, vendor, _host)) in enumerate(sessions):
        main = builder.file(f"{seed}-{k}-main", root, session)
        for _ in range(rng.randrange(1, 9)):
            events += 1
            event = hashlib.sha256(f"{seed}:{events}".encode()).hexdigest()
            day = rng.choice(DAYS + (None,) if rng.random() < 0.08 else DAYS)
            tokens = tuple(rng.choice(ODD_VALUES) if rng.random() < 0.03 else rng.randrange(0, 500) for _ in observatory.TOKEN_COLUMNS)
            builder.row(main, event, session, day, tokens)
            for copy in range(rng.choice((0, 0, 0, 1, 1, 2))):
                # A copy in another file of the same vendor: its id may sort below or above the first file's.
                other_root = rng.choice([r for r, v, _h in ROOTS if v == vendor])
                other_session = session if rng.random() < 0.8 else rng.choice([s for s, (_r, v, _h) in sessions if v == vendor])
                target = builder.file(f"{seed}-{k}-copy{copy}-{rng.randrange(3)}", other_root, other_session)
                copy_day = day if rng.random() < 0.5 else rng.choice(DAYS + (None,))
                copy_tokens = tokens if rng.random() < 0.7 else tuple(rng.randrange(0, 500) for _ in observatory.TOKEN_COLUMNS)
                try:
                    builder.row(target, event, other_session, copy_day, copy_tokens)
                except sqlite3.IntegrityError:
                    pass  # the same file already holds this event
    return builder.finish()


SEEDS = range(12)


class RandomStoreTests(unittest.TestCase):
    """Twelve random stores, built once for the class and only read by its tests."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        cls.connections = {}
        for seed in SEEDS:
            base = Path(cls.temporary.name) / f"seed-{seed}"
            base.mkdir()
            cls.connections[seed] = random_store(base, seed)

    @classmethod
    def tearDownClass(cls) -> None:
        for connection in cls.connections.values():
            connection.close()
        cls.temporary.cleanup()

    def test_the_day_read_returns_the_start_statements_rows(self) -> None:
        for seed, connection in self.connections.items():
            for day in DAYS + ("2026-09-01",):
                with self.subTest(seed=seed, day=day):
                    new = connection.execute(consumer.TOP_SESSIONS_QUERY, (day,)).fetchall()
                    start = connection.execute(START_QUERY, (day,)).fetchall()
                    self.assertEqual(sorted(map(repr, map(tuple, new))), sorted(map(repr, map(tuple, start))))

    def test_each_day_counts_each_event_once_under_the_global_lowest_file_rule(self) -> None:
        for seed, connection in self.connections.items():
            for day in DAYS:
                with self.subTest(seed=seed, day=day):
                    oracle = oracle_used(connection, day)
                    self.assertEqual(start_used(connection, day), oracle)
                    view = consumer.top_sessions_view(connection, {"day": day, "limit": 10})
                    self.assertEqual(view["sessions_on_day"], len(oracle))
                    ranked = sorted(((usage.token_total(v, observatory.vendor_classes(v, c)), v, observatory.public_session_id(v, s)) for (v, s), c in oracle.items()),
                                    key=lambda item: (-item[0], item[1], item[2]))[:10]
                    self.assertEqual([(row["tokens"], row["vendor"], row["session_ref"]) for row in view["sessions"]], ranked)

    def test_the_block_equals_the_start_commits_block(self) -> None:
        for seed, connection in self.connections.items():
            with consumer.outcome_quality.read_scope(connection):
                for day in DAYS + ("2026-09-01",):
                    for limit in (1, 3, 10):
                        with self.subTest(seed=seed, day=day, limit=limit):
                            request = {"day": day, "limit": limit}
                            self.assertEqual(consumer.top_sessions_view(connection, request), start_view(connection, request))

    def test_the_stores_hold_every_case_the_rule_separates(self) -> None:
        # Guards the generator: copies below and above the first file, on another day, without a day, under another session.
        found = set()
        for connection in self.connections.values():
            for event, rows in itertools.groupby(connection.execute("SELECT event_id, file_id, day_utc, session_id FROM usage_observations ORDER BY event_id, file_id"),
                                                 key=lambda row: row[0]):
                rows = list(rows)
                if len(rows) > 1:
                    lowest, rest = rows[0], rows[1:]
                    found |= {"another-day" for row in rest if row[2] is not None and lowest[2] is not None and row[2] != lowest[2]}
                    found |= {"lowest-undated" for _row in rest if lowest[2] is None}
                    found |= {"another-session" for row in rest if row[3] != lowest[3]}
                    found.add("copied")
            found |= {"odd-value" for _row in connection.execute("SELECT 1 FROM usage_observations WHERE typeof(input_tokens)<>'integer' OR input_tokens<0 LIMIT 1")}
        self.assertEqual(found, {"another-day", "lowest-undated", "another-session", "copied", "odd-value"})


class TopSessionsRuleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def store(self, name: str) -> Path:
        path = self.base / name
        path.mkdir()
        return path

    def test_a_copy_in_a_lower_file_on_another_day_moves_the_event_to_that_day(self) -> None:
        builder = StoreBuilder(self.store("moved"))
        session, other = "aaaaaaaa-0000-4000-8000-000000000001", "bbbbbbbb-0000-4000-8000-000000000002"
        files = sorted(builder.file(f"moved-{k}", "wsl_claude" if k % 2 else "windows_claude", session) for k in range(4))
        low, mid, high, top = files
        ten = tuple([10] + [0] * (len(observatory.TOKEN_COLUMNS) - 1))
        twenty = tuple([20] + [0] * (len(observatory.TOKEN_COLUMNS) - 1))
        moved, kept, undated, crossed = (hashlib.sha256(name.encode()).hexdigest() for name in ("moved", "kept", "undated", "crossed"))
        builder.row(high, moved, session, "2026-09-12", ten)     # the event's row on the 12th...
        builder.row(low, moved, session, "2026-09-11", twenty)   # ...and its copy in a lower file on the 11th: the event is the 11th's
        builder.row(mid, kept, session, "2026-09-12", ten)       # a copy in a higher file on another day leaves the event on its own day
        builder.row(top, kept, session, "2026-09-13", twenty)
        builder.row(high, undated, session, "2026-09-12", ten)   # a copy without a day in a lower file: the event is on no day
        builder.row(low, undated, session, None, twenty)
        builder.row(top, crossed, session, "2026-09-12", ten)    # one event id under two sessions: the lowest file's session has it
        builder.file("moved-other", "wsl_claude", other)
        builder.row(mid, crossed, other, "2026-09-12", twenty)
        connection = builder.finish()
        try:
            tokens = {day: {row["session_ref"]: row["tokens"] for row in consumer.top_sessions_view(connection, {"day": day, "limit": 10})["sessions"]}
                      for day in ("2026-09-11", "2026-09-12", "2026-09-13")}
            mine, theirs = observatory.public_session_id("anthropic", session), observatory.public_session_id("anthropic", other)
            self.assertEqual(tokens, {"2026-09-11": {mine: 20}, "2026-09-12": {mine: 10, theirs: 20}, "2026-09-13": {}})
            for day in ("2026-09-11", "2026-09-12", "2026-09-13"):
                self.assertEqual(start_used(connection, day), oracle_used(connection, day), day)
                self.assertEqual(consumer.top_sessions_view(connection, {"day": day, "limit": 10}), start_view(connection, {"day": day, "limit": 10}), day)
        finally:
            connection.close()

    def test_a_session_sum_equals_the_safe_int_sum_for_any_stored_value(self) -> None:
        cases = [[0], [3, 4], [10**20, 5], [-7, 3], [2.5, 1], [-0.5, 1], ["n/a", 4], [b"9", 1], [None], [1e300, 2], [math.nan, 1], [math.inf],
                 ["12"], [True, 2], [False], [], [0.0], [-1], [3, 4.0]]
        for values in cases:
            with self.subTest(values=values):
                expected = sum(map(usage.safe_int, values))
                got = consumer._token_sum(list(values))
                self.assertEqual((type(got), got), (type(expected), expected))


if __name__ == "__main__":
    unittest.main()
