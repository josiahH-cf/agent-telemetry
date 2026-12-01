"""MC-CHECK13: a consumer read releases its shared passes before the cycle collector resumes.

A read pauses Python's cycle collector and memoizes its store passes until the read ends. While the collector is
paused, every container the read allocates stays in the young generation, and the collector's first collection
after the read walks every young container alive then. The read's memo, which holds each receipt row of the shared
pass, is released first, so that walk covers only what the read returns. Every store here is test-built.
"""

from __future__ import annotations

import contextlib
import gc
import tempfile
import unittest
from pathlib import Path
from typing import Any, Iterator
from unittest import mock

import consumer
import observatory
import outcome_quality
from tests import consumer_fixture as fixture
from tests.test_consumer_receipt_pass import receipt_store


def young() -> tuple[int, int]:
    """The young generation's containers, and how many of them are receipt rows of the shared pass."""
    containers = gc.get_objects(generation=0)
    rows = sum(1 for item in containers if type(item) is tuple and len(item) == 2 and type(item[1]) is dict and "evidence_digest" in item[1])
    return len(containers), rows


class CollectorResumeTests(unittest.TestCase):
    def events(self, project: Path, state: Path, scope: dict[str, object]) -> list[tuple[str, bool, tuple[int, int]]]:
        """(event, memo held, young containers and receipt rows) when the read's memo is released and when the collector resumes."""
        seen: list[tuple[str, bool, tuple[int, int]]] = []
        paused, scoped = consumer._collector_paused, outcome_quality.read_scope

        @contextlib.contextmanager
        def observed_pause() -> Iterator[None]:
            with paused():
                yield
                seen.append(("resume", bool(observatory._READS), young()))

        @contextlib.contextmanager
        def observed_scope(connection: Any) -> Iterator[None]:
            with scoped(connection):
                yield
                seen.append(("release", bool(observatory._READS), young()))

        with mock.patch.object(consumer, "_collector_paused", observed_pause), mock.patch.object(outcome_quality, "read_scope", observed_scope):
            fixture.printed(project, state, scope)
        self.assertTrue(gc.isenabled())
        self.assertFalse(observatory._READS)
        return seen

    def test_the_fixture_read_releases_its_memo_before_the_collector_resumes(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            project, state = fixture.build(Path(temporary))
            for scope in ({}, {"days": 30, "history": {"days": 7}, "feature_history": {}, "top_sessions": {"day": "2026-09-16"}}):
                with self.subTest(scope=scope):
                    events = self.events(project, state, scope)
                    self.assertEqual([(event, held) for event, held, _young in events], [("release", True), ("resume", False)])

    def test_the_first_walk_after_a_read_leaves_out_the_receipt_rows(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            receipt_store(base, 6000, 11)
            connection = consumer.open_read_only(base / observatory.STORE_NAME)
            try:
                rows = len(outcome_quality._read_outcome_records(connection))
            finally:
                connection.close()
            [(first, _held, (before, rows_before)), (second, held, (after, rows_after))] = self.events(base, base, {})
        self.assertEqual(rows, 6000)
        self.assertEqual((first, second, held), ("release", "resume", False))
        # The memo holds each receipt row of the shared pass as a young (row, record) pair until the release;
        # none is left when the collector resumes, so its first walk is shorter by at least one container per receipt.
        self.assertGreaterEqual(rows_before, rows)
        self.assertEqual(rows_after, 0)
        self.assertGreaterEqual(before - after, rows)


if __name__ == "__main__":
    unittest.main()
