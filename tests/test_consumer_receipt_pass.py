"""MC-CHECK13: the shared ordered receipt pass, fetched and decoded a batch at a time, answers as the start commit's did.

The pass now fetches one decoding batch of rows at a time, checks a batch's braces in bulk, copies a batch's texts once
to join them, and the receipt-session overlay files each distinct (vendor, session, project) once when every value is
text or null. The start commit's (7e69a12e6) functions are kept here verbatim as the reference. Every store is
test-built from synthetic receipts.
"""

from __future__ import annotations

import datetime
import hashlib
import json
import random
import sqlite3
import tempfile
import unittest
from operator import itemgetter
from pathlib import Path

import consumer
import observatory
import outcome_quality
import outcomes
import usage

ROOT = {"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal"}
KINDS = ("outcome.started", "session.bound", "tool.observed", "usage.observed", "check.result", "outcome.disposition", "review.recorded")


def start_parse_records(texts: list[object]) -> list[object]:
    records = []
    for start in range(0, len(texts), outcome_quality._RECORD_BATCH):
        chunk = texts[start:start + outcome_quality._RECORD_BATCH]
        parsed = None
        if all(type(text) is str and outcome_quality._brace_delimited(text) for text in chunk):
            try:
                parsed = json.loads('[' + outcome_quality._RECORD_SEPARATOR.join(chunk) + ']')  # type: ignore[arg-type]
            except (ValueError, RecursionError):
                parsed = None
        if (parsed is None or len(parsed) != 2 * len(chunk) - 1 or parsed[1::2] != [outcome_quality._RECORD_MARKER] * (len(chunk) - 1)
                or not all(type(record) is dict for record in parsed[0::2])):
            records.extend([json.loads(text) for text in chunk])  # type: ignore[arg-type]
        else:
            records.extend(parsed[0::2])
    return records


def start_read_outcome_records(connection: sqlite3.Connection) -> list[tuple[object, object]]:
    cursor = connection.cursor()
    cursor.row_factory = None
    rows = cursor.execute(outcome_quality.RECEIPT_QUERY).fetchall()
    records = start_parse_records(list(map(itemgetter(-1), rows)))
    return list(zip(map(itemgetter(slice(None, -1)), rows), records))


def start_read_oa_session_projects(connection: sqlite3.Connection) -> dict[tuple[str, str], set[str | None]]:
    found: dict[tuple[str, str], set[str | None]] = {}
    native, project = (outcome_quality.COLUMN[name] for name in ("native_session_id", "project_id"))
    rows = [(record["vendor"], row[native], row[project]) for row, record in start_read_outcome_records(connection)
            if row[native] is not None and record.get("vendor") is not None]
    rows += connection.execute("SELECT DISTINCT vendor, native_session_id, project_id FROM outcome_events WHERE outcome_id IS NULL AND native_session_id IS NOT NULL AND vendor IS NOT NULL").fetchall()
    for row in rows:
        found.setdefault((str(row[0]), str(row[1])), set()).add(str(row[2]) if row[2] else None)
    return found


def receipt_store(base: Path, count: int, seed: int) -> Path:
    """``count`` validated receipts over a few hundred outcomes and sessions, inserted as the collector inserts them."""
    rng = random.Random(seed)
    store = base / observatory.STORE_NAME
    connection = observatory.connect_store(store)
    sessions = [f"{seed:04d}{k:04d}-0000-4000-8000-000000000000" for k in range(60)]
    rows = []
    for seq in range(1, count + 1):
        session = rng.choice(sessions) if rng.random() < 0.8 else None
        raw = {"interface": "outcome-receipts-v1", "producer": "obsidian-agent", "event_id": hashlib.sha256(f"{seed}:{seq}".encode()).hexdigest(),
               "ledger_seq": seq, "kind": rng.choice(KINDS), "at": f"2026-09-{1 + seq % 28:02d}T{seq % 24:02d}:{seq % 60:02d}:00Z",
               "outcome_id": f"run-{rng.randrange(300)}", "project_id": rng.choice(("project_alpha", "project_beta", None)),
               "evidence_digest": hashlib.sha256(f"e{seed}:{seq}".encode()).hexdigest(), "linkage": "exact" if session else "unattributed",
               "vendor": rng.choice(("anthropic", "openai")) if session else None, "native_session_id": session, "model": "claude-opus-5"}
        record, problem = outcomes._validate(raw, ROOT)
        assert record is not None, problem
        rows.append((record["event_id"], "oa_outcomes", "obsidian-agent", record["kind"], record.get("outcome_id"), record.get("project_id"), record.get("outcome_kind"),
                     usage.iso(usage.parse_timestamp(record.get("at"))), seq, record["linkage"], record.get("vendor"), None, None, "personal",
                     record.get("native_session_id"), None, record.get("status"), record["evidence_digest"], None,
                     json.dumps({**record, "environment": raw.get("environment")}, sort_keys=True, separators=(",", ":")), "2026-09-16T00:00:00Z"))
    with connection:
        connection.executemany("INSERT INTO outcome_events VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", rows)
        # Receipts that name no outcome: the overlay reads them by a keyed search.
        connection.execute("INSERT INTO outcome_events VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                           ("f" * 64, "oa_outcomes", "obsidian-agent", "session.bound", None, "project_gamma", None, "2026-09-16T08:30:00+00:00", None, "exact",
                            "anthropic", None, None, "personal", sessions[0], None, None, "e" * 64, None, "{}", "2026-09-16T00:00:00Z"))
    connection.close()
    return store


class ReceiptPassTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def store(self, count: int, seed: int) -> Path:
        base = self.base / f"store-{count}-{seed}"
        base.mkdir()
        return receipt_store(base, count, seed)

    def test_the_batched_fetch_returns_the_start_pass_over_several_batches(self) -> None:
        batch = outcome_quality._RECORD_BATCH
        for count in (0, 1, batch - 1, batch, batch + 1, 2 * batch + 37):
            with self.subTest(count=count):
                store = self.store(count, count)
                connection = consumer.open_read_only(store)
                try:
                    self.assertEqual(outcome_quality._read_outcome_records(connection), start_read_outcome_records(connection))
                    self.assertEqual(len(outcome_quality._read_outcome_records(connection)), count)
                finally:
                    connection.close()

    def test_a_record_that_does_not_decode_raises_as_the_start_pass_did(self) -> None:
        store = self.store(outcome_quality._RECORD_BATCH + 50, 7)
        connection = sqlite3.connect(store)
        try:
            with connection:
                connection.execute("UPDATE outcome_events SET record_json='{\"a\":' WHERE ledger_seq=?", (outcome_quality._RECORD_BATCH + 9,))
        finally:
            connection.close()
        connection = consumer.open_read_only(store)
        try:
            with self.assertRaises(json.JSONDecodeError) as start:
                start_read_outcome_records(connection)
            with self.assertRaises(json.JSONDecodeError) as batched:
                outcome_quality._read_outcome_records(connection)
        finally:
            connection.close()
        self.assertEqual(str(batched.exception), str(start.exception))

    def test_the_bulk_brace_check_and_the_joined_batch_equal_the_text_by_text_forms(self) -> None:
        class Text(str):
            pass

        chunks = [['{"a":1}'], ['{"a":1}', '{"b":2}', '{}'], [' {"a":1}\n', '{"b":2}'], ['{"a":1}', ''], ['{"a":1}', Text('{"b":2}')],
                  ['{"a":1}', b'{"b":2}'], ['{"a":1}', None], ['\t{"a":1}'], ['{"a":1} '], ['{"a"', '1}'], ['{'], ['}'], ['{}']]
        for chunk in chunks:
            with self.subTest(chunk=chunk):
                expected = all(type(text) is str and outcome_quality._brace_delimited(text) for text in chunk)
                self.assertIs(outcome_quality._all_brace_delimited(chunk), expected)
                if all(type(text) is str for text in chunk):
                    self.assertEqual(outcome_quality._batch_text(chunk), '[' + outcome_quality._RECORD_SEPARATOR.join(chunk) + ']')
                    self.assertEqual(chunk, list(chunk))  # the chunk itself is left as it was
        texts = [json.dumps({"n": index, "s": "x" * (index % 5)}) for index in range(outcome_quality._RECORD_BATCH * 2 + 3)]
        texts[5] = " " + texts[5]
        self.assertEqual(outcome_quality._parse_records(texts), start_parse_records(texts))
        self.assertEqual(outcome_quality._parse_records(texts), [json.loads(text) for text in texts])

    def test_the_receipt_session_overlay_equals_the_start_overlay(self) -> None:
        for seed in range(3):
            with self.subTest(seed=seed):
                connection = consumer.open_read_only(self.store(3000, 100 + seed))
                try:
                    with observatory.read_scope(connection):
                        shared = consumer._read_oa_session_projects(connection)
                    alone = consumer._read_oa_session_projects(connection)
                    start = start_read_oa_session_projects(connection)
                finally:
                    connection.close()
                self.assertEqual(shared, start)
                self.assertEqual(alone, start)
                self.assertEqual(list(shared), list(start))  # first-seen order too
                self.assertGreater(len(start), 50)

    def test_an_unhashable_stored_vendor_is_mapped_as_before(self) -> None:
        store = self.store(500, 3)
        connection = sqlite3.connect(store)
        try:
            with connection:
                row = connection.execute("SELECT event_id, record_json FROM outcome_events WHERE native_session_id IS NOT NULL AND outcome_id IS NOT NULL LIMIT 1").fetchone()
                record = json.loads(row[1])
                record["vendor"] = ["anthropic"]
                connection.execute("UPDATE outcome_events SET record_json=? WHERE event_id=?", (json.dumps(record, sort_keys=True, separators=(",", ":")), row[0]))
        finally:
            connection.close()
        connection = consumer.open_read_only(store)
        try:
            with observatory.read_scope(connection):
                shared = consumer._read_oa_session_projects(connection)
            start = start_read_oa_session_projects(connection)
        finally:
            connection.close()
        self.assertEqual(shared, start)
        self.assertIn("['anthropic']", {vendor for vendor, _session in shared})

    def test_stored_vendors_that_compare_equal_but_print_differently_are_mapped_as_before(self) -> None:
        # true, 1 and 1.0 are equal keys, as are false, 0, 0.0 and -0.0, yet each prints differently.
        odd = (True, 1, 1.0, False, 0, 0.0, -0.0, "anthropic")
        store = self.store(3000, 5)
        connection = sqlite3.connect(store)
        try:
            with connection:
                native, project = connection.execute(
                    "SELECT native_session_id, project_id FROM outcome_events WHERE native_session_id IS NOT NULL AND outcome_id IS NOT NULL"
                    " GROUP BY native_session_id, project_id ORDER BY COUNT(*) DESC, native_session_id LIMIT 1").fetchone()
                rows = connection.execute("SELECT event_id, record_json FROM outcome_events WHERE native_session_id=? AND project_id IS ? AND outcome_id IS NOT NULL"
                                          " ORDER BY ledger_seq", (native, project)).fetchall()
                self.assertGreaterEqual(len(rows), len(odd))
                for (event_id, text), vendor in zip(rows, odd):
                    record = json.loads(text)
                    record["vendor"] = vendor
                    connection.execute("UPDATE outcome_events SET record_json=? WHERE event_id=?", (json.dumps(record, sort_keys=True, separators=(",", ":")), event_id))
        finally:
            connection.close()
        connection = consumer.open_read_only(store)
        try:
            with observatory.read_scope(connection):
                shared = consumer._read_oa_session_projects(connection)
            start = start_read_oa_session_projects(connection)
        finally:
            connection.close()
        self.assertEqual(shared, start)
        self.assertEqual(list(shared), list(start))
        self.assertLessEqual({(str(vendor), native) for vendor in odd}, set(shared))


class RequestLineageReaderTests(unittest.TestCase):
    """AT02 through actual ingestion and the private consumer reader, with the default read checked separately."""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)
        self.state = self.base / "state"
        self.receipts = self.base / "receipts"
        self.now = datetime.datetime.now(datetime.timezone.utc).replace(microsecond=0)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def build(self) -> None:
        at = self.now - datetime.timedelta(days=3)
        stamp = lambda minutes: (at + datetime.timedelta(minutes=minutes)).isoformat(timespec="seconds").replace("+00:00", "Z")
        row = lambda seq, kind, outcome, **extra: {"interface": "outcome-receipts-v1", "producer": "obsidian-agent", "event_id": hashlib.sha256(f"r{seq}".encode()).hexdigest(),
                                                   "ledger_seq": seq, "kind": kind, "at": stamp(seq), "outcome_id": outcome, "linkage": "exact",
                                                   "evidence_digest": hashlib.sha256(f"e{seq}".encode()).hexdigest(), **extra}
        rows = [row(1, "outcome.started", "run-a", parent_intent_id="intent-a", attempt_id="a1"),
                row(2, "outcome.started", "run-a-child", parent_outcome_id="run-a", child_kind="delegated"),
                row(3, "publication.result", "run-a", status="succeeded", effect_id="effect-1"),
                row(4, "publication.result", "run-a", status="succeeded", effect_id="effect-1"),
                row(5, "outcome.started", "run-orphan", parent_outcome_id="run-missing")]
        self.receipts.mkdir()
        (self.receipts / "a.jsonl").write_text("".join(json.dumps(r) + "\n" for r in rows), encoding="utf-8")
        connection = observatory.connect_store(self.state / observatory.STORE_NAME)
        try:
            config = {"observatory": {"receipt_roots": [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(self.receipts)}]}}
            outcomes.ingest_receipt_roots(connection, config, self.now)
            finished = (self.now - datetime.timedelta(minutes=5)).isoformat(timespec="seconds").replace("+00:00", "Z")
            connection.execute("INSERT INTO runs(started_at, finished_at, mode, status, semantic_digest) VALUES(?,?,?,?,?)",
                               (finished, finished, "incremental", "success", "d" * 64))
            connection.commit()
        finally:
            connection.close()

    def test_the_private_reader_returns_the_request_lineage_only_under_the_feedback_scope(self) -> None:
        project = Path(__file__).resolve().parents[1]
        self.build()
        plain = consumer.consumer_view(project, self.state, {}, now=self.now)
        self.assertNotIn("feedback", plain)
        self.assertNotIn("request_lineage", json.dumps(plain))
        view = consumer.consumer_view(project, self.state, {"feedback": {"version": 1}}, now=self.now)
        lineage = view["feedback"]["request_lineage"]
        self.assertEqual((lineage["identities"]["requests"], lineage["identities"]["child_outcomes"], lineage["identities"]["attempts"]), (1, 1, 1))
        self.assertEqual((lineage["effects"]["effects"], lineage["effects"]["proven"], lineage["effects"]["repeated_acknowledgments"]), (1, 1, 1))
        self.assertEqual(lineage["outcomes_without_request"]["by_reason"], {"unresolved_link": 1})
        # Everything else the feedback scope added leaves the rest of the view unchanged.
        for key in ("projects", "sessions", "quality", "accounting", "coverage"):
            self.assertEqual(view[key], plain[key], key)
        empty = consumer.consumer_view(project, self.base / "no-state", {"feedback": {"version": 1}}, now=self.now)
        self.assertIsNone(empty["feedback"]["request_lineage"])


if __name__ == "__main__":
    unittest.main()
