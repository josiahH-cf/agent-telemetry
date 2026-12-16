"""A verified OA implementation is observable independently of review or task timing."""
import datetime as dt
import json
import tempfile
import unittest
from pathlib import Path

import execution_timing
import observatory
import outcome_quality
import outcomes
from test_outcomes import receipt, write

NOW = dt.datetime.now(dt.timezone.utc).replace(microsecond=0)
START = NOW - dt.timedelta(hours=2)
ATTEMPT = 'a' * 32
REVISION = 'b' * 40


def delivery():
    def event(minute, kind, **values):
        fields = dict(at=(START + dt.timedelta(minutes=minute)).isoformat(),
                      outcome_kind='implementation', measurement_version=2,
                      attempt_id=ATTEMPT, source_version='c' * 40)
        return receipt(minute, kind, **{**fields, **values})

    return [
        event(0, 'outcome.started', attempt_id=None, linkage='unattributed', native_session_id=None),
        event(1, 'session.bound', linkage='correlated', native_session_id=None),
        event(2, 'result.produced', status='succeeded', commit=REVISION),
        event(3, 'publication.result', status='succeeded', commit=REVISION),
        event(4, 'check.result', status='succeeded', commit=REVISION),
        event(5, 'outcome.disposition', disposition='satisfied'),
    ]


class ImplementationProof(unittest.TestCase):
    def classified(self, events):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            receipts = root / 'feeds'
            write(receipts / 'sample.jsonl', events)
            config = {'observatory': {'receipt_roots': [{'root_id': 'oa', 'producer': 'obsidian-agent',
                                                       'environment': 'personal', 'path': str(receipts)}]}}
            store = observatory.connect_store(root / 'state' / 'observatory.sqlite3')
            try:
                outcomes.ingest_receipt_roots(store, config, NOW)
                facts = outcome_quality.performance_rows(store, NOW)['oc-1']
                public = execution_timing.public_rows(execution_timing.read_observations(store, NOW))
                self.assertNotIn(ATTEMPT, json.dumps([facts, public]))
                self.assertNotIn(REVISION, json.dumps([facts, public]))
                return facts, public
            finally:
                store.close()

    def test_single_admission_same_attempt_checked_result_and_terminal(self):
        for publish, verdict in ((True, None), (True, 'needs-changes'), (False, 'accepted')):
            with self.subTest(publish=publish, review=verdict):
                events = delivery()
                if not publish:
                    events.pop(3)
                if verdict:
                    events.append(dict(events[-1], event_id='e' * 32, kind='review.recorded',
                                       ledger_seq=7, at=NOW.isoformat(), verdict=verdict))
                facts, rows = self.classified(events + events)
                self.assertEqual((facts['status'], facts['attempts']), ('delivered', 1))
                self.assertEqual([(r['metric_id'], r['duration_us']) for r in rows],
                                 [('timing_runner', 300_000_000)])

    def test_the_exact_run_proof_is_named_and_owner_timing_overrides_it(self):
        with tempfile.TemporaryDirectory() as d:
            root = Path(d)
            write(root / 'feeds' / 'sample.jsonl', delivery())
            config = {'observatory': {'receipt_roots': [{'root_id': 'oa', 'producer': 'obsidian-agent',
                                                       'environment': 'personal', 'path': str(root / 'feeds')}]}}
            store = observatory.connect_store(root / 'state' / 'observatory.sqlite3')
            try:
                outcomes.ingest_receipt_roots(store, config, NOW)
                owner = execution_timing.owner_outcomes(store, NOW)[('obsidian-agent', 'oc-1')]
                self.assertEqual((owner['basis'], owner['state'], owner['attempts']), ('oa_run_proof', 'verified', 1))
                facts = outcome_quality.performance_rows(store, NOW)['oc-1']
                self.assertNotIn('basis', facts)
            finally:
                store.close()

    def test_no_credit_for_weaker_or_superseded_evidence(self):
        for idx, patch in ((0, {'outcome_kind': 'direct'}), (1, {'attempt_id': None}),
                           (2, {'status': 'pending'}), (3, {'commit': 'e' * 40}),
                           (4, {'commit': None}), (4, {'attempt_id': 'f' * 32}),
                           (4, {'status': 'failed'}), (4, {'linkage': 'correlated'}),
                           (5, {'disposition': 'active'}), (5, {'linkage': 'correlated'}),
                           (5, {'at': (START - dt.timedelta(seconds=1)).isoformat()})):
            with self.subTest(row=idx, patch=patch):
                events = delivery()
                events[idx].update(patch)
                facts, rows = self.classified(events)
                self.assertNotIn(facts['status'], ('delivered', 'repaired'))
                self.assertFalse(any(r['status'] == 'complete' for r in rows))
        events = delivery()
        events.append(dict(events[-1], event_id='d' * 32, ledger_seq=8, at=NOW.isoformat(), disposition='active'))
        facts, rows = self.classified(events)
        self.assertNotEqual(facts['status'], 'delivered')
        self.assertFalse(any(r['status'] == 'complete' for r in rows))

    def test_attempt_conflicts_are_excluded_and_a_stop_is_separate(self):
        events = delivery()
        stopped = dict(events[-1], disposition='stopped')
        facts, samples = self.classified(events[:2] + [stopped])
        self.assertEqual(facts['status'], 'incomplete')
        self.assertEqual([r['metric_id'] for r in samples], ['timing_runner_failure'])
        duplicate = [dict(r, outcome_id='oc-2', event_id=f"{i+1:032x}") for i, r in enumerate(events)]
        facts, samples = self.classified(events + duplicate)
        self.assertNotEqual(facts['status'], 'delivered')
        self.assertEqual(samples, [])

    def test_newer_owner_timing_has_priority(self):
        events = delivery()
        base = dict(events[-1], kind='timing.interval', task_id='task-id', start_at=START.isoformat(),
                    end_at=(START + dt.timedelta(minutes=6)).isoformat(), at=NOW.isoformat())
        events += [dict(base, event_id='e' * 32, timing_type='task', terminal_state='failed'),
                   dict(base, event_id='f' * 32, timing_type='run', terminal_state='failed')]
        facts, rows = self.classified(events)
        self.assertEqual(facts['status'], 'failed')
        self.assertEqual(len(rows), 2)
        self.assertFalse(any(r['metric_id'] == 'timing_runner' for r in rows))
