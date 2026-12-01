"""MC-CHECK13: the managed-session map and the receipt token counts answer as the start commit's did.

The managed-session map files a session's receipts without building fresh default containers for every receipt,
and a receipt's usage counters are read once each. The start commit's (7e69a12e6) functions are kept here verbatim
as the reference, and random receipt ledgers (every kind, absent, null and falsy values, a vendor without a native
session and the reverse, repeated times, unobserved sessions) are collected into test-built stores by the collector.
"""

from __future__ import annotations

import contextlib
import hashlib
import io
import json
import random
import tempfile
import unittest
from collections import defaultdict
from pathlib import Path
from typing import Any
from unittest import mock

import consumer
import observatory
import outcome_quality
import outcomes
import usage
from tests import consumer_fixture as fixture

# ------------------------------------------------------------------------- the start commit's functions, verbatim


def start_receipt_tokens(vendor, value):
    if not isinstance(value, dict):
        return None
    number = lambda key: value.get(key) if isinstance(value.get(key), int) and not isinstance(value.get(key), bool) and value.get(key) >= 0 else None
    if number('input_tokens') is None or number('output_tokens') is None:
        return None
    keys = ('input_tokens', 'cache_creation_input_tokens', 'cache_read_input_tokens', 'output_tokens') if vendor == 'anthropic' else ('input_tokens', 'output_tokens')
    return sum(number(key) or 0 for key in keys)


def start_portions(vendor, record):
    rows = record['usage']
    if not rows:
        return None
    scopes = {r.get('usage_scope') for r in rows}
    if len(scopes) != 1 or not scopes <= {'turn', 'cumulative'}:
        return {'status': 'unknown', 'by_outcome': {}, 'dated': [], 'basis': None}
    scope = scopes.pop()
    status, by_outcome, dated, previous = 'exact', defaultdict(int), [], None
    first_bound = record['bound'][0] if record['bound'] else None
    for r in rows:
        total = start_receipt_tokens(vendor, r.get('usage'))
        if total is None:
            status = 'partial'
            continue
        if scope == 'turn':
            portion = total
        elif previous is None:
            previous = total
            if not (first_bound and first_bound[1] is False and first_bound[0] <= r['at']):
                status = 'partial'
                continue
            portion = total
        elif total >= previous:
            portion, previous = total - previous, total
        else:
            status, previous = 'partial', total
            continue
        stamp = usage.parse_timestamp(r['at'])
        by_outcome[r['outcome_id']] += portion
        dated.append((stamp.date().isoformat() if stamp else None, r['outcome_id'], portion))
    return {'status': status, 'by_outcome': dict(by_outcome), 'dated': dated, 'basis': 'exact-turn' if scope == 'turn' else 'exact-interval'}


def start_managed_sessions(connection):
    sessions = {}
    for _row, r in outcome_quality._bound_records(connection):
        s = sessions.setdefault((r['vendor'], r['native_session_id']), {'outcomes': {}, 'usage': [], 'bound': []})
        if r.get('project_id') or r['outcome_id'] not in s['outcomes']:
            s['outcomes'][r['outcome_id']] = r.get('project_id') or s['outcomes'].get(r['outcome_id'])
        if r['kind'] == 'usage.observed':
            s['usage'].append(r)
        elif r['kind'] == 'session.bound':
            s['bound'].append((r['at'], r.get('adopted')))
    out = outcome_quality.ManagedMap()
    rollup = outcome_quality._rollup_usage(connection) if sessions else {}
    for (vendor, sid), s in sessions.items():
        stored = observatory.session_row(connection, vendor, sid)
        item = {'vendor': vendor, 'session_id': sid, 'outcomes': s['outcomes'], 'status': 'observed' if stored else 'not-observed', 'repository': None, 'registry_id': None,
                'tokens': None, 'api_equivalent_cost_usd': None, 'unpriced_tokens': None, 'allocation': 'unknown', 'portions': [], 'shared_tokens': None, 'unallocated_tokens': None, '_usage_days': []}
        if stored:
            days = rollup.get((vendor, sid))
            if days is None:
                days = observatory.managed_usage_days(connection.execute(observatory.MANAGED_ROWS_QUERY, (vendor, sid)))
                out.row_reads += 1
            item['_usage_days'] = days
            item.update(repository=stored['public_label'] or stored['project_code'], registry_id=stored['project_id'], api_equivalent_cost_usd=float(stored['cost_usd']), unpriced_tokens=int(stored['unpriced_tokens']),
                        tokens=usage.token_total(vendor, observatory.vendor_classes(vendor, json.loads(stored['tokens_json']))))
        split = start_portions(vendor, s)
        item['_split'] = split
        if split is None:
            item['allocation'] = 'exclusive-session' if len(s['outcomes']) == 1 else 'unknown'
        elif split['status'] != 'unknown' and stored and sum(split['by_outcome'].values()) <= item['tokens']:
            item['allocation'] = 'partitioned' if split['status'] == 'exact' else 'partial'
            item['portions'] = [{'outcome_id': oid, 'project_id': s['outcomes'].get(oid), 'tokens': tokens, 'basis': split['basis']} for oid, tokens in split['by_outcome'].items()]
            remainder = item['tokens'] - sum(split['by_outcome'].values())
            item['shared_tokens' if split['status'] == 'exact' else 'unallocated_tokens'] = remainder
        if not stored:
            item['allocation'] = 'unknown'
            item['portions'] = []
        out[(vendor, sid)] = item
    return out


# ------------------------------------------------------------------------- random ledgers, collected by the collector

KINDS = sorted(outcomes.KINDS - {"forecast.admitted", "forecast.observed"})
SESSIONS = [("anthropic", fixture.S1), ("anthropic", fixture.S2), ("anthropic", fixture.S3), ("openai", fixture.C1), ("anthropic", fixture.S5),
            ("anthropic", "99999999-9999-4999-8999-999999999999")]


def random_receipts(seed: int, count: int = 900) -> list[dict[str, Any]]:
    rng = random.Random(seed)
    maybe = lambda *values: rng.choice(values)
    rows = []
    for seq in range(1, count + 1):
        kind = rng.choice(KINDS)
        session = rng.choice(SESSIONS + [None, None])
        record: dict[str, Any] = {
            "interface": "outcome-receipts-v1", "producer": "obsidian-agent", "event_id": hashlib.sha256(f"walk:{seed}:{seq}".encode()).hexdigest()[:maybe(32, 64)],
            "ledger_seq": seq, "kind": kind, "at": f"2026-09-{rng.randrange(1, 16):02d}T{rng.randrange(24):02d}:{maybe(0, 30)}:00Z".replace(":0:", ":00:"),
            "outcome_id": f"run-{seed}-{rng.randrange(40)}", "project_id": maybe("project_alpha", "project_beta", "", None),
            "outcome_kind": maybe("direct", "feature", None), "evidence_digest": hashlib.sha256(f"e:{seed}:{seq}".encode()).hexdigest(),
            "linkage": maybe("exact", "correlated", "unattributed"),
        }
        if session:
            record.update(vendor=session[0], native_session_id=session[1])
            if rng.random() < 0.1:  # a vendor without a native session, or a native session without a vendor
                record.update(rng.choice(({"native_session_id": maybe("", None)}, {"vendor": None})))
        for key, values in (("environment", ("personal", "work", None)), ("policy_revision", ("p1", "p2", "", None)), ("model", ("claude-opus-5", "gpt-5.6-sol", None)),
                            ("effort", ("high", "low", None)), ("workflow_identity", ("wf-a", "wf-b", "", None)), ("measurement_version", (2, 1, None, "2")),
                            ("repair_of", ("run-x", "run-y", "", None)), ("attempt_id", ("att-1", "att-2", None)), ("actor_origin", ("human-authenticated", "watcher", "unknown", None)),
                            ("tool_call_digest", ("a" * 64, "b" * 64, None)), ("tool_status", ("started", "succeeded", "failed", "unknown", None)),
                            ("disposition", ("satisfied", "waiting", "active", None)), ("feedback_id", ("fb-1", "", None)), ("command_id", ("cmd-1", "cmd-2", "", None)),
                            ("question_id", ("q-1", "q-2", None)), ("parent_intent_id", ("intent-1", None)), ("verdict", ("accepted", "needs-changes", None)),
                            ("acceptance_basis", ("human", "review-recorded", None)), ("status", ("passed", "red", "applied", "parked", "published", "failed", "", None)),
                            ("commit", ("c" * 40, "abc1234", None)), ("adopted", (True, False, None)), ("usage_scope", ("turn", "cumulative", None)),
                            ("feature_id", ("feat-a", "feat-b", None)), ("milestone_outcome_id", ("ms-1", None))):
            if rng.random() < 0.6:
                record[key] = rng.choice(values)
        if kind == "usage.observed" and rng.random() < 0.8:
            record["usage"] = {"input_tokens": maybe(10, 0, 5000), "output_tokens": maybe(1, 20), **({"cache_read_input_tokens": 7} if rng.random() < 0.5 else {})}
        rows.append(record)
    return rows


def build(base: Path, seed: int) -> tuple[Path, Path]:
    project = fixture.project_root(base)
    settings = fixture.config(base)
    state = Path(str(settings["cache_root"]))
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    (state / observatory.SALT_NAME).write_text(fixture.SALT + "\n", encoding="ascii")
    fixture.write_sources(base)
    fixture.write_receipts(base)
    fixture.write_ordering_receipts(base)
    with (base / "receipts" / "events.jsonl").open("ab") as handle:
        handle.write(b"".join((json.dumps(row, separators=(",", ":")) + "\n").encode() for row in random_receipts(seed)))
    with mock.patch.object(observatory, "utc_now", return_value=fixture.NOW), contextlib.redirect_stdout(io.StringIO()):
        observatory.collect_observatory(settings, project, {}, fixture.NOW)
        observatory.finish_run(state, None, "success", "ok")
    return project, state


class ManagedWalkTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory()
        cls.stores = {}
        for seed in range(4):
            base = Path(cls.temporary.name) / f"seed-{seed}"
            base.mkdir()
            cls.stores[seed] = build(base, seed)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    def connections(self):
        for seed, (_project, state) in self.stores.items():
            connection = consumer.open_read_only(state / observatory.STORE_NAME)
            try:
                with self.subTest(seed=seed), observatory.read_scope(connection):
                    yield connection
            finally:
                connection.close()

    def test_the_stores_hold_the_receipts_the_map_separates(self) -> None:
        for connection in self.connections():
            records = [record for _row, record in outcome_quality._outcome_records(connection)]
            self.assertEqual({record["kind"] for record in records}, set(KINDS))
            self.assertGreater(len(records), 500)
            halves = {(bool(record.get("vendor")), bool(record.get("native_session_id"))) for record in records}
            self.assertEqual(halves, {(True, True), (True, False), (False, True), (False, False)})

    def test_the_managed_session_map_equals_the_start_map(self) -> None:
        for connection in self.connections():
            self.assertEqual(outcome_quality._managed_sessions(connection), start_managed_sessions(connection))

    def test_receipt_token_counts_equal_the_start_counts(self) -> None:
        values = [None, [], "x", {}, {"input_tokens": 3}, {"input_tokens": 3, "output_tokens": 4}, {"input_tokens": True, "output_tokens": 4},
                  {"input_tokens": -1, "output_tokens": 4}, {"input_tokens": 2.0, "output_tokens": 4}, {"input_tokens": 0, "output_tokens": 0},
                  {"input_tokens": 3, "output_tokens": 4, "cache_creation_input_tokens": 5, "cache_read_input_tokens": 6},
                  {"input_tokens": 3, "output_tokens": 4, "cache_creation_input_tokens": False, "cache_read_input_tokens": -6},
                  {"input_tokens": 3, "output_tokens": 4, "cache_creation_input_tokens": "5", "cache_read_input_tokens": 2**70},
                  {"input_tokens": 10**30, "output_tokens": "4"}]
        for value in values:
            for vendor in ("anthropic", "openai", "cursor"):
                with self.subTest(value=value, vendor=vendor):
                    expected = start_receipt_tokens(vendor, value)
                    got = outcome_quality._receipt_tokens(vendor, value)
                    self.assertEqual((type(got), got), (type(expected), expected))

    def test_the_consumer_views_equal_the_start_views(self) -> None:
        scope = {"days": 30, "reporting": fixture.REPORTING, "accounting_outcomes": [f"run-{seed}-{k}" for seed in range(4) for k in range(40)],
                 "accounting_detail": {"limit": 100}, "weekly_account": True, "history": {"days": 30},
                 "feature_history": {"feature_ids": ["feat-a", "feat-b"], "milestone_outcome_ids": ["ms-1"]}}
        for seed, (project, state) in self.stores.items():
            with self.subTest(seed=seed):
                new = fixture.printed(project, state, scope)
                with mock.patch.object(outcome_quality, "_managed_sessions", start_managed_sessions), \
                        mock.patch.object(outcome_quality, "_receipt_tokens", start_receipt_tokens):
                    start = fixture.printed(project, state, scope)
                self.assertEqual(new, start)


if __name__ == "__main__":
    unittest.main()
