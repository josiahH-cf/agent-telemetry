"""AE-01: attribution unions, privacy, dated interpretation and unknown states."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import subprocess
import tempfile
import unittest
from pathlib import Path

import code_evidence
import consumer
import economics
import metric_catalog
import observatory
import outcomes
from tools import attention
from tests.test_portfolio import NOW, PROJECT_ROOT, config_for, root_path, state_of, write_lines
from tests.test_workspace_accounting import S1, S2, claude_session, receipt

UTC = dt.timezone.utc


def snapshot(projects=20):
    codes = [f'proj-{i:08d}' for i in range(projects)]
    daily = [{'date': f'2026-09-{day:02d}', 'project_id': pid, 'cost_usd': 1.0, 'unpriced_tokens': 0,
              'tokens': 10, 'sessions': 1, 'vendor': 'openai', 'host_os': 'wsl'}
             for day in range(17, 31) for pid in codes]
    daily += [{'date': '2026-09-30', 'project_id': 'ad-hoc', 'cost_usd': 5, 'unpriced_tokens': 9,
               'tokens': 9, 'sessions': 1, 'vendor': 'openai', 'host_os': 'wsl'}]
    timed = [{'date': day, 'project_id': codes[-1], 'attention_seconds': seconds,
              'mode_seconds': {m: seconds if m == mode else 0 for m in attention.MODES},
              'interval_segments': 1, 'transitions_in': 0, 'source': 'operator_timer'}
             for day, seconds, mode in [('2026-09-17', 3600, 'guide'), ('2026-09-30', 7200, 'plan')]]
    facts = [{'outcome_id': f'outc-{i:016x}', 'project_id': pid, 'project_attribution': 'correlated',
              'first_at': '2026-09-17T00:00:00Z', 'last_at': '2026-09-30T10:00:00Z',
              'delivered': True, 'review_verdict': 'accepted' if i % 2 else None,
              'acceptance_basis': 'human' if i % 2 else None,
              'checks_passed': 1, 'checks_failed': 0, 'verification_observed': True,
              'attempts': 2, 'repairs': 1, 'human_interventions': 0,
              'measurement_since': '2026-09-17T00:00:00Z', 'measurement_complete': True,
              'api_equivalent_cost_usd': 99999} for i, pid in enumerate(codes)]
    facts += [{**facts[0], 'outcome_id': 'outc-ffffffffffffffff', 'project_id': None, 'project_attribution': 'shared'}]
    for row in facts:
        row['performance'] = {'status': 'delivered', 'reason': None, 'date': '2026-09-30',
                              'attempts': 2, 'failed_attempts': 1, 'repair_gap': False,
                              'project_id': row['project_id'], 'project_attribution': row['project_attribution']}
    return {'generated_at': '2026-10-01T12:00:00Z', 'collection': {'date': '2026-10-01'},
            'metrics': {'observatory': {'projects': [{'project_id': c, 'project_code': c} for c in codes], 'daily': daily},
                        'attention': {'days': timed, 'status': 'available', 'publication_enabled': True,
                                      'coverage': {'from': '2026-09-17', 'to': '2026-09-30'}},
                        'economics': {'outcomes': facts, 'outcome_status': 'observed', 'code_changes': [],
                                      'code_coverage': {'status': 'not-configured'}}}}


class ReportTests(unittest.TestCase):
    def test_union_tail_shared_and_trend_reconcile_without_adding_outcome_cost(self):
        report = economics.report(snapshot(), '7')
        self.assertEqual(report['period'], {'from': '2026-09-24', 'to': '2026-09-30', 'closed_utc': True})
        self.assertEqual(report['previous_period']['to'], '2026-09-23')
        rows = report['projects'] + [report['shared']]
        self.assertEqual(len(report['projects']), 7)
        self.assertEqual(report['projects'][-1]['other_count'], 14)
        self.assertEqual(sum(r['api_equivalent_cost_usd'] or 0 for r in rows), 145)
        self.assertEqual(report['totals']['api_equivalent_cost_usd'], 145)
        self.assertEqual(sum(r['recorded_attention_seconds'] or 0 for r in rows), 7200)
        self.assertEqual(sum(r['results']['delivered'] for r in rows), 21)
        self.assertEqual(sum(r['results']['performance']['verified_delivered'] for r in rows), 21)
        self.assertEqual(report['projects'][-1]['results']['performance']['verified_delivered'], 14)
        self.assertEqual(sum(b['verified_delivered'] for b in report['trend']), 21)
        self.assertEqual(report['shared']['attribution'], {'shared': 1})
        self.assertEqual(sum(b['api_equivalent_cost_usd'] or 0 for b in report['trend']), 145)
        self.assertEqual(sum(b['delivered'] or 0 for b in report['trend']), 21)
        self.assertEqual(report['change']['values']['api_equivalent_cost_usd'], 5)
        self.assertEqual(report['change']['values']['recorded_attention_hours'], 1)
        self.assertIsNone(report['worth']['assessment'])

    def test_missing_and_observed_zero_are_distinct(self):
        value = snapshot()
        report = economics.report(value, '7')
        self.assertEqual(report['totals']['mode_seconds']['rework'], 0)
        self.assertIsNone(report['totals']['code']['revisions'])
        value['metrics']['attention']['days'] = []
        value['metrics']['attention']['coverage'] = {'from': None, 'to': None}
        report = economics.report(value, '7')
        self.assertIsNone(report['totals']['recorded_attention_seconds'])
        self.assertIsNone(report['totals']['mode_seconds']['rework'])
        self.assertIsNone(report['change']['values']['recorded_attention_hours'])
        self.assertIsNone(report['actual_cash']['amount_usd'])
        self.assertEqual(report['totals']['results']['human_interventions'], 0)

    def test_before_outcome_coverage_and_partial_code_cannot_compare(self):
        report = economics.report(snapshot(), '30')
        self.assertIsNone(report['previous']['results']['delivered'])
        self.assertIsNone(report['change']['values']['delivered'])
        self.assertEqual(report['change']['reasons']['delivered'], 'incomplete_or_missing_coverage')
        self.assertIsNone(economics.report(snapshot(), 'all')['previous'])

    def test_project_without_outcome_or_code_capture_stays_unknown(self):
        value = snapshot(2)
        facts = value['metrics']['economics']
        facts['outcomes'] = [r for r in facts['outcomes'] if r.get('project_id') != 'proj-00000001']
        facts['code_coverage'] = {'status': 'current', 'from': '2026-01-01', 'to': '2026-10-01',
                                 'by_project': {'proj-00000000': {'status': 'current', 'from': '2026-01-01'}}}
        report = economics.report(value, '7')
        observed, unknown = sorted(report['projects'], key=lambda r: r['project_code'])
        self.assertEqual(observed['code']['revisions'], 0)
        self.assertIsNone(unknown['code']['revisions'])
        self.assertIsNone(unknown['results']['delivered'])
        self.assertIsNone(unknown['change']['values']['delivered'])

    def test_partial_capture_has_separate_qualified_observed_difference(self):
        value = snapshot()
        value['metrics']['observatory']['source_roots'] = [{'status': 'partial'}]
        change = economics.report(value, '7')['change']
        self.assertIsNone(change['values']['api_equivalent_cost_usd'])
        self.assertEqual(change['observed_values']['api_equivalent_cost_usd'], 5)
        self.assertEqual(change['reasons']['api_equivalent_cost_usd'], 'incomplete_or_missing_coverage')

    def test_high_cardinality_payload_stays_bounded_and_contains_no_operator_prose(self):
        page = metric_catalog.build_page_envelope(snapshot(1000))
        for window in page['windows'].values():
            report = window['investment_results']
            self.assertLessEqual(len(report['projects']), 7)
            self.assertLessEqual(len(report['trend']), 48)
        self.assertLess(len(metric_catalog.page_payload_text(page).encode()), metric_catalog.PAGE_TARGET_BYTES)
        self.assertNotIn('native_session_id', json.dumps(page))


class ContextTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.project = self.root / 'project'
        self.project.mkdir()
        (self.project / 'projects.json').write_text(json.dumps({'projects': [{'project_id': 'proj-00000019', 'public_label': None}]}))
        self.state = self.root / 'state'
        self.now = dt.datetime(2026, 10, 1, 12, tzinfo=UTC)

    def tearDown(self):
        self.temp.cleanup()

    def context(self, revision=1, **extra):
        return {'kind': 'context', 'entry_id': 'goal-one', 'revision': revision, 'project_id': 'proj-00000019',
                'effective_at': '2026-09-30T01:00:00Z', 'provenance': 'operator supplied', 'status': 'active',
                'goal': 'PRIVATE_GOAL_SENTINEL', 'context': 'PRIVATE_CONTEXT_SENTINEL',
                'goal_metric': 'delivered', 'goal_target': 1, **extra}

    def test_context_revisions_as_of_effective_dates_and_explicit_goal(self):
        record = self.context(effective_at='2026-09-29T23:00:00-02:00')
        economics.append_record(self.project, self.state, record, self.now)
        economics.append_record(self.project, self.state, self.context(2, status='completed'), self.now+dt.timedelta(hours=1))
        report = economics.report(snapshot(), '7')
        rows, _ = economics._aggregate(snapshot(), report['period'], report['coverage'])
        first = economics.local_context(self.state, report['period'], '2026-10-01T12:30:00Z', rows)
        context = first['contexts']['proj-00000019']
        self.assertEqual(context['revision'], 1)
        self.assertEqual(context['effective_at'], '2026-09-30T01:00:00Z')
        self.assertTrue(context['goal_assessment']['met'])
        latest = economics.local_context(self.state, report['period'], '2026-10-01T14:00:00Z', rows)
        self.assertEqual(latest['contexts']['proj-00000019']['revision'], 2)
        past = economics.local_context(self.state, {'from': '2026-09-01', 'to': '2026-09-29'}, '2026-10-01T14:00:00Z', rows)
        self.assertEqual(past['contexts'], {})
        self.assertNotIn('PRIVATE_GOAL_SENTINEL', json.dumps(report))

    def test_cash_zero_dedup_revisions_and_api_separation(self):
        cash = {'kind': 'cash', 'entry_id': 'payment-one', 'revision': 1, 'project_id': None,
                'effective_at': '2026-09-30T00:00:00Z', 'date': '2026-09-30', 'provenance': 'operator invoice entry',
                'amount_cents': 0, 'category': 'subscription'}
        self.assertEqual(economics.append_record(self.project, self.state, cash, self.now), 'recorded')
        self.assertEqual(economics.append_record(self.project, self.state, cash, self.now), 'already-recorded')
        report = economics.report(snapshot(), '7')
        local = economics.local_context(self.state, report['period'], '2026-10-01T13:00:00Z', [])
        self.assertEqual(local['actual_cash']['amount_usd'], 0)
        economics.append_record(self.project, self.state, {**cash, 'revision': 2, 'amount_cents': 1234}, self.now)
        local = economics.local_context(self.state, report['period'], '2026-10-01T13:00:00Z', [])
        self.assertEqual(local['actual_cash']['amount_usd'], 12.34)
        self.assertEqual(local['actual_cash']['entries'], 1)
        self.assertEqual(report['totals']['api_equivalent_cost_usd'], 145)
        with self.assertRaises(ValueError):
            economics.append_record(self.project, self.state, {**cash, 'amount_cents': 10}, self.now)
        self.assertEqual((self.state/economics.LEDGER).stat().st_mode & 0o777, 0o600)

    def test_verified_delivery_goal_preserves_unknown_outcomes(self):
        economics.append_record(self.project, self.state, self.context(goal_metric='owner_verified_delivery'), self.now)
        value = snapshot()
        code = 'proj-00000019'
        result = next(r for r in value['metrics']['economics']['outcomes'] if r['project_id'] == code)
        for status, reason, expected in [('delivered', None, (1, True)), ('unknown', 'missing_delivery_link', (0, None))]:
            with self.subTest(status=status):
                result['performance'].update(status=status, reason=reason)
                report = economics.report(value, '7')
                rows, _ = economics._aggregate(value, report['period'], report['coverage'])
                context = economics.local_context(self.state, report['period'], '2026-10-01T13:00:00Z', rows)
                goal = context['contexts'][code]['goal_assessment']
                self.assertEqual((goal['observed'], goal['met']), expected)

    def test_report_archive_is_immutable_after_context_change(self):
        value = snapshot()
        economics.append_record(self.project, self.state, self.context(), self.now)
        economics.archive_reports(self.project, self.state, value)
        path = self.state/'economics-reports/2026-09-30.json'
        before = path.read_bytes()
        economics.append_record(self.project, self.state, self.context(2, status='completed'), self.now)
        economics.archive_reports(self.project, self.state, {**value, 'generated_at': '2026-10-01T14:00:00Z'})
        self.assertEqual(path.read_bytes(), before)
        self.assertNotEqual((path.parent/'latest.json').read_bytes(), before)
        private_html = path.parent/'latest.html'
        self.assertEqual(private_html.stat().st_mode & 0o777, 0o600)
        self.assertIn('PRIVATE_GOAL_SENTINEL', private_html.read_text())
        self.assertNotIn('PRIVATE_GOAL_SENTINEL', json.dumps(economics.report(value, '7')))

    def test_context_html_is_escaped_and_has_no_external_requests(self):
        economics.append_record(self.project, self.state, self.context(context='<script>PRIVATE_CONTEXT_SENTINEL</script>'), self.now)
        economics.archive_reports(self.project, self.state, snapshot())
        private_html = (self.state/'economics-reports/latest.html').read_text()
        self.assertIn('&lt;script&gt;PRIVATE_CONTEXT_SENTINEL&lt;/script&gt;', private_html)
        self.assertNotIn('<script', private_html)
        self.assertNotIn('src=', private_html)

    def test_undated_subscription_is_not_historical_cash_and_dates_prorate(self):
        path = self.project/'subscriptions.local.json'
        path.write_text(json.dumps({'monthly_usd': {'openai': 300}}))
        bounds = {'from': '2026-09-24', 'to': '2026-09-30'}
        undated = economics.subscription_view(self.project, bounds)
        self.assertEqual(undated['current_monthly_usd'], 300)
        self.assertIsNone(undated['estimate_usd'])
        path.write_text(json.dumps({'monthly_usd': {'openai': 300}, 'periods': [
            {'from': '2026-09-01', 'to': None, 'monthly_usd': {'openai': 300}}]}))
        self.assertEqual(economics.subscription_view(self.project, bounds)['estimate_usd'], 70)
        path.write_text(json.dumps({'periods': [{'from': '2026-09-25', 'monthly_usd': {'openai': 300}}]}))
        partial = economics.subscription_view(self.project, bounds)
        self.assertIsNone(partial['estimate_usd'])
        self.assertEqual(partial['covered_estimate_usd'], 60)
        self.assertEqual(partial['missing_vendor_days'], 1)

    def test_unregistered_context_and_extra_fields_are_rejected(self):
        for record in (self.context(project_id='private-name'), self.context(prompt='CONTENT_SENTINEL'), self.context(goal_metric='tokens')):
            with self.assertRaises(ValueError):
                economics.append_record(self.project, self.state, record, self.now)
        self.assertFalse((self.state/economics.LEDGER).exists())


class GitEvidenceTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.repo = self.root/'repo'
        self.repo.mkdir()
        self.git('init', '-q')
        self.git('config', 'user.email', '@'.join(('fixture', 'users.noreply.github.com')))
        self.git('config', 'user.name', 'fixture')
        for index in range(5):
            (self.repo/'PRIVATE_FILENAME_SENTINEL').write_text('PRIVATE_CODE_SENTINEL\n'*(index+1))
            self.git('add', '.')
            self.git('commit', '-qm', 'PRIVATE_MESSAGE_SENTINEL')
        self.con = observatory.connect_store(self.root/'store.sqlite3')
        self.registry = {'public': {'fixture-project': {'public_label': 'fixture-project'}}, 'tail_rules': [],
                         'mappings': [{'canonical_path': str(self.repo), 'project_id': 'fixture-project', 'public_label': 'fixture-project', 'category': 'project', 'match': 'exact'}]}
        self.config = {'observatory': {'code_roots': [{'root_id': 'fixture_code', 'project_id': 'fixture-project', 'path': str(self.repo), 'max_commits': 2}]}}

    def tearDown(self):
        self.con.close()
        self.temp.cleanup()

    def git(self, *args):
        return subprocess.run(['git', '-C', str(self.repo), *args], check=True, capture_output=True, text=True).stdout.strip()

    def test_bounded_backfill_idempotent_private_metadata_and_missing_source(self):
        before = self.git('status', '--porcelain')
        self.assertEqual(code_evidence.collect(self.con, self.config, self.registry, '', NOW)[0]['status'], 'partial')
        self.assertEqual(len(code_evidence.public_rows(self.con)), 2)
        code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        self.assertEqual(len(code_evidence.public_rows(self.con)), 4)
        self.assertEqual(code_evidence.collect(self.con, self.config, self.registry, '', NOW)[0]['status'], 'current')
        code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        rows = code_evidence.public_rows(self.con)
        self.assertEqual(len(rows), 5)
        self.assertEqual(sum(r['insertions'] for r in rows), 5)
        payload = json.dumps(rows)
        for sentinel in ('PRIVATE_FILENAME_SENTINEL', 'PRIVATE_CODE_SENTINEL', 'PRIVATE_MESSAGE_SENTINEL', str(self.repo), 'native_revision'):
            self.assertNotIn(sentinel, payload)
        self.assertEqual(self.git('status', '--porcelain'), before)
        self.repo.rename(self.root/'offline')
        result = code_evidence.collect(self.con, self.config, self.registry, '', NOW)[0]
        self.assertEqual(result['status'], 'retained-last-good')
        self.assertEqual(code_evidence.public_rows(self.con), rows)

    def test_registered_repository_without_a_configured_root_counts_under_a_private_derived_root(self):
        # AT13: red on the base, a registered repository without a configured root had no commit count.
        self.config['observatory']['code_roots'] = []
        code_evidence.collect(self.con, self.config, self.registry, 'a' * 64, NOW)
        self.assertEqual(code_evidence.public_rows(self.con), [])
        self.assertEqual(code_evidence.coverage(self.con)['status'], 'not-configured')
        roots = code_evidence.derived_roots(self.con)['fixture-project']
        self.assertEqual(len(roots), 1)
        self.assertRegex(roots[0]['root_id'], r'^drv-[0-9a-f]{16}$')
        self.assertEqual((roots[0]['status'], roots[0]['commits']), ('current', 5))
        self.assertEqual(roots[0]['activity'], 'inactive')  # no session in the window
        payload = json.dumps(roots)
        for sentinel in (str(self.repo), 'PRIVATE_FILENAME_SENTINEL', 'PRIVATE_MESSAGE_SENTINEL', 'native_revision'):
            self.assertNotIn(sentinel, payload)
        stable = roots[0]['root_id']
        self.repo.rename(self.root/'offline')
        code_evidence.collect(self.con, self.config, self.registry, 'a' * 64, NOW)
        root = code_evidence.derived_roots(self.con)['fixture-project'][0]
        self.assertEqual((root['root_id'], root['status'], root['detail_code'], root['commits']),
                         (stable, 'retained-last-good', 'code_root_unavailable', 5))

    def test_a_repository_and_its_clones_count_each_commit_once(self):
        # AT13 review: red on 9973290ded, a registered repository plus a same-origin clone counted 5 commits twice,
        # and an automatic repository plus its clone did the same.
        from tests.test_observatory import FIXTURE_ORIGIN, FILING_NOW, claude_session, fixture_config, loop_snapshot, make_repository

        base = self.root / 'filing'
        config = fixture_config(base)
        claude = Path(str(config['observatory']['roots'][0]['path']))
        self.git('remote', 'add', 'origin', FIXTURE_ORIGIN)
        clone = base / 'copy'
        subprocess.run(['git', 'clone', '-q', str(self.repo), str(clone)], check=True, capture_output=True)
        subprocess.run(['git', '-C', str(clone), 'remote', 'set-url', 'origin', FIXTURE_ORIGIN], check=True, capture_output=True)
        other = make_repository(base / 'other', 'https://' + 'git.example.test/Owner/Other.git', commits=4)
        other_clone = base / 'other-copy'
        subprocess.run(['git', 'clone', '-q', str(other), str(other_clone)], check=True, capture_output=True)
        subprocess.run(['git', '-C', str(other_clone), 'remote', 'set-url', 'origin', 'https://' + 'git.example.test/Owner/Other.git'],
                       check=True, capture_output=True)
        config['observatory']['registry_paths'] = [{'path': str(self.repo), 'project_id': 'fixture-project'}]
        for name, folder in (('main', self.repo), ('clone', clone), ('other', other), ('otherclone', other_clone)):
            claude_session(claude, f'p/{name}.jsonl', name, str(folder))
        observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), FILING_NOW)
        connection = observatory.connect_store(Path(str(config['cache_root'])) / observatory.STORE_NAME)
        try:
            roots = code_evidence.derived_roots(connection)
            automatic = connection.execute('SELECT project_code FROM automatic_projects').fetchone()[0]
        finally:
            connection.close()
        self.assertEqual([(r['status'], r['commits']) for r in roots['fixture-project']], [('current', 5)])
        self.assertEqual([(r['status'], r['commits']) for r in roots[automatic]], [('current', 4)])

    def test_a_configured_root_keeps_its_public_rows_and_suppresses_the_derived_root(self):
        code_evidence.collect(self.con, self.config, self.registry, 'a' * 64, NOW)
        self.assertEqual(len(code_evidence.public_rows(self.con)), 2)
        self.assertEqual(code_evidence.derived_roots(self.con), {})

    def test_new_commit_once_and_identity_conflict_retains_evidence(self):
        for _ in range(3):
            code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        (self.repo/'PRIVATE_FILENAME_SENTINEL').write_text('PRIVATE_CODE_SENTINEL\n'*6)
        self.git('commit', '-qam', 'PRIVATE_MESSAGE_SENTINEL')
        code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        self.assertEqual(len(code_evidence.public_rows(self.con)), 6)
        self.config['observatory']['code_roots'][0]['project_id'] = 'unknown'
        self.assertEqual(code_evidence.collect(self.con, self.config, self.registry, '', NOW)[0]['detail_code'], 'code_project_unregistered')
        self.assertEqual(len(code_evidence.public_rows(self.con)), 6)

    def test_rebuild_retains_metadata_when_source_is_offline(self):
        for _ in range(3):
            code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        rebuilt = observatory.connect_store(self.root/'rebuilt.sqlite3')
        try:
            code_evidence.preserve_rebuild_history(self.root/'store.sqlite3', rebuilt)
            self.repo.rename(self.root/'offline')
            self.assertEqual(code_evidence.collect(rebuilt, self.config, self.registry, '', NOW)[0]['status'], 'retained-last-good')
            self.assertEqual(code_evidence.public_rows(rebuilt), code_evidence.public_rows(self.con))
        finally:
            rebuilt.close()

    def test_code_only_project_preserves_join_without_inventing_provider_history(self):
        code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        economics.ensure_evidence_projects(self.con, self.registry, {})
        public, _ = observatory.machine_datasets(self.con)
        project = public['projects'][0]
        self.assertEqual(project['sessions'], 0)
        self.assertIsNone(project['first_seen_at'])
        self.assertTrue(all(r['project_id'] == project['project_code'] for r in public['code_changes']))

    def test_duplicate_checkouts_and_rewritten_history_do_not_erase_evidence(self):
        clone = self.root/'copy'
        subprocess.run(['git', 'clone', '-q', str(self.repo), str(clone)], check=True, capture_output=True)
        self.registry['mappings'].append({**self.registry['mappings'][0], 'canonical_path': str(clone)})
        self.config['observatory']['code_roots'].append({'root_id': 'fixture_copy', 'project_id': 'fixture-project', 'path': str(clone), 'max_commits': 2})
        for _ in range(3):
            code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        self.assertEqual(len(code_evidence.public_rows(self.con)), 5)
        before = code_evidence.public_rows(self.con)
        self.git('checkout', '--orphan', 'replacement')
        self.git('commit', '-qm', 'PRIVATE_MESSAGE_SENTINEL')
        # Unrelated history has no common ancestor: the source restarts its bounded backfill and keeps every row.
        results = code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        self.assertEqual((results[0]['status'], results[0]['detail_code']), ('partial', 'code_history_rewritten'))
        self.assertEqual(results[1]['status'], 'current')
        rows = code_evidence.public_rows(self.con)
        self.assertEqual(len(rows), 6)
        self.assertTrue(all(row in rows for row in before))
        self.assertEqual(code_evidence.collect(self.con, self.config, self.registry, '', NOW)[0]['status'], 'current')
        self.assertEqual(len(code_evidence.public_rows(self.con)), 6)

    def test_amended_tip_resumes_from_common_ancestor_without_erasing_or_repeating(self):
        for _ in range(3):
            code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        before = code_evidence.public_rows(self.con)
        self.assertEqual(len(before), 5)
        (self.repo/'PRIVATE_FILENAME_SENTINEL').write_text('PRIVATE_CODE_SENTINEL\n'*9)
        self.git('commit', '-qa', '--amend', '-m', 'PRIVATE_MESSAGE_SENTINEL')
        result = code_evidence.collect(self.con, self.config, self.registry, '', NOW)[0]
        self.assertEqual((result['status'], result['detail_code']), ('partial', 'code_history_rewritten'))
        rows = code_evidence.public_rows(self.con)
        # The replaced revision stays recorded beside its replacement; nothing else is read twice.
        self.assertEqual(len(rows), 6)
        self.assertTrue(all(row in rows for row in before))
        coverage = code_evidence.coverage(self.con)
        self.assertEqual(coverage['rewrites_resumed'], 1)
        self.assertEqual(coverage['reasons'], ['code_history_rewritten'])
        self.assertEqual(code_evidence.collect(self.con, self.config, self.registry, '', NOW)[0]['status'], 'current')
        coverage = code_evidence.coverage(self.con)
        self.assertEqual((coverage['status'], coverage['states']['current'], coverage['rewrites_resumed']), ('current', 1, 1))
        payload = json.dumps(coverage)
        for sentinel in ('PRIVATE_MESSAGE_SENTINEL', str(self.repo), self.git('rev-parse', 'HEAD')):
            self.assertNotIn(sentinel, payload)
        (self.repo/'PRIVATE_FILENAME_SENTINEL').write_text('PRIVATE_CODE_SENTINEL\n'*10)
        self.git('commit', '-qam', 'PRIVATE_MESSAGE_SENTINEL')
        self.assertEqual(code_evidence.collect(self.con, self.config, self.registry, '', NOW)[0]['status'], 'current')
        self.assertEqual(len(code_evidence.public_rows(self.con)), 7)

    def test_rewrite_during_pending_backfill_restarts_without_duplicate_rows(self):
        self.assertEqual(code_evidence.collect(self.con, self.config, self.registry, '', NOW)[0]['status'], 'partial')
        self.assertEqual(len(code_evidence.public_rows(self.con)), 2)
        (self.repo/'PRIVATE_FILENAME_SENTINEL').write_text('PRIVATE_CODE_SENTINEL\n'*9)
        self.git('commit', '-qa', '--amend', '-m', 'PRIVATE_MESSAGE_SENTINEL')
        result = code_evidence.collect(self.con, self.config, self.registry, '', NOW)[0]
        self.assertEqual(result['detail_code'], 'code_history_rewritten')
        for _ in range(4):
            code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        rows = code_evidence.public_rows(self.con)
        # Four surviving revisions, the replacement and the one replaced revision; no revision twice.
        self.assertEqual(len(rows), 6)
        self.assertEqual(len({row['change_id'] for row in rows}), 6)
        self.assertEqual(code_evidence.coverage(self.con)['status'], 'current')

    def test_old_store_and_unavailable_root_do_not_claim_observed_zero(self):
        self.con.execute('DROP TABLE code_observations')
        self.con.execute('DROP TABLE code_roots')
        self.assertEqual(code_evidence.public_rows(self.con), [])
        self.assertEqual(code_evidence.coverage(self.con)['status'], 'not-configured')

    def test_rejected_private_project_identity_never_enters_public_coverage(self):
        self.config['observatory']['code_roots'][0]['project_id'] = 'PRIVATE_PROJECT_SENTINEL'
        code_evidence.collect(self.con, self.config, self.registry, '', NOW)
        coverage = code_evidence.coverage(self.con)
        self.assertNotIn('PRIVATE_PROJECT_SENTINEL', json.dumps(coverage))
        self.assertEqual(coverage['states']['unavailable'], 1)
        self.assertEqual(coverage['by_project'], {})


class NativeAccountingTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.base = Path(self.temp.name)
        self.config = config_for(self.base, 'personal', producer='fixture-personal', environment='personal', account=None, host=None)
        self.config['observatory']['registry_paths'] = [
            {'path': '/fixture/repo-a', 'project_id': 'obsidian-agent'}, {'path': '/fixture/repo-b', 'project_id': 'obsidian-system'}]
        self.receipts = self.base/'receipts'
        self.config['observatory']['receipt_roots'] = [{'root_id': 'fixture_outcomes', 'producer': 'obsidian-agent', 'environment': 'personal', 'path': str(self.receipts)}]
        write_lines(root_path(self.config, 'wsl_claude')/f'a/{S1}.jsonl', claude_session(S1, '/fixture/repo-a', [('2026-09-15T10:00:00Z', 100)]))
        write_lines(root_path(self.config, 'wsl_claude')/f'b/{S2}.jsonl', claude_session(S2, '/fixture/repo-b', [('2026-09-15T10:00:00Z', 50)]))

    def tearDown(self):
        self.temp.cleanup()

    def test_shared_outcomes_never_duplicate_session_cost_and_cross_project_stays_shared(self):
        write_lines(self.receipts/'a.jsonl', [receipt(1, 'outcome.started', 'a', 'private-project', session=S1),
            receipt(2, 'session.bound', 'a', 'private-project', session=S1), receipt(3, 'outcome.started', 'b', 'private-project', session=S1),
            receipt(4, 'session.bound', 'b', 'private-project', session=S1),
            receipt(5, 'session.bound', 'cross', 'private-project', session=S1), receipt(6, 'session.bound', 'cross', 'private-project', session=S2)])
        observatory.collect_observatory(self.config, PROJECT_ROOT, {}, NOW)
        con = observatory.connect_store(state_of(self.config)/observatory.STORE_NAME)
        public = outcomes.public_rows(con)[0]
        self.assertEqual(sum(r['project_attribution'] == 'shared' for r in public), 1)
        self.assertEqual(sum(r['project_attribution'] == 'correlated' for r in public), 2)
        self.assertTrue(all(r['api_equivalent_cost_usd'] is None for r in public))
        self.assertNotIn('private-project', json.dumps(public))
        self.assertNotIn(S1, json.dumps(public))
        con.close()

    def test_workspace_periods_attention_remainder_and_consumer_are_read_only(self):
        write_lines(self.receipts/'a.jsonl', [receipt(1, 'outcome.started', 'a', 'console-project'),
            receipt(2, 'outcome.disposition', 'a', 'console-project', disposition='satisfied')])
        observatory.collect_observatory(self.config, PROJECT_ROOT, {}, NOW)
        state = state_of(self.config)
        raw = {'schema_version': 1, 'event_id': str(__import__('uuid').uuid4()), 'project_id': 'obsidian-agent', 'mode': 'plan',
               'started_at': '2026-09-08T23:30:00Z', 'ended_at': '2026-09-09T00:30:00Z', 'status': 'completed'}
        write_lines(state/attention.LEDGER_FILE, [raw])
        os.chmod(state/attention.LEDGER_FILE, 0o600)
        reporting = {'interface': 'workspace-reporting-v1', 'repositories': [
            {'key': 'repo', 'groups': ['workspace'], 'checkouts': ['/fixture/repo-a']}],
            'projects': {'console-project': 'workspace'}, 'unclaimed': 'own-group'}
        path = state/observatory.STORE_NAME
        before = hashlib.sha256(path.read_bytes()).hexdigest()
        view = consumer.consumer_view(PROJECT_ROOT, state, {'days': 7, 'reporting': reporting}, now=NOW)
        workspace = view['economics']['workspace']
        group = next(r for r in workspace['groups'] if r['key'] == 'workspace')
        # AT15: the restricted read retires timer attention; the shared computation under it is unchanged.
        self.assertIsNone(group['attention'])
        self.assertIsNone(workspace['totals']['attention'])
        self.assertIn('attention', {entry['field'] for entry in workspace['retired']})
        computed = consumer._consumer_view(PROJECT_ROOT, state, {'days': 7, 'reporting': reporting}, now=NOW)['economics']['workspace']
        self.assertEqual(next(r for r in computed['groups'] if r['key'] == 'workspace')['attention']['recorded_seconds'], 1800)
        self.assertEqual(computed['totals']['attention']['period']['recorded_seconds'], 1800)
        self.assertEqual(group['outcomes_period']['delivered'], 1)
        self.assertEqual(sum(r['period']['tokens'] for r in workspace['groups'])+workspace['shared']['period']['tokens'], workspace['totals']['period']['tokens'])
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), before)
        self.assertEqual(view['economics']['contract'], economics.CONTRACT)
        self.assertIsNone(view['economics']['report']['actual_cash']['amount_usd'])

    def test_full_revision_join_is_exact_and_conflicting_native_project_is_shared(self):
        revision = 'f'*40
        write_lines(self.receipts/'a.jsonl', [receipt(1, 'outcome.started', 'revision-exact', 'private-project', commit=revision),
            receipt(2, 'outcome.started', 'revision-conflict', 'private-project', commit=revision, session=S2)])
        observatory.collect_observatory(self.config, PROJECT_ROOT, {}, NOW)
        con = observatory.connect_store(state_of(self.config)/observatory.STORE_NAME)
        try:
            con.execute('INSERT INTO code_observations VALUES(?,?,?,?,?,?,?)', ('chg-fixture', 'obsidian-agent', revision, '2026-09-09T00:00:00Z', 1, 1, 0))
            con.commit()
            fields = economics.outcome_fields(con)
            self.assertEqual(fields['revision-exact']['project_id'], 'obsidian-agent')
            self.assertEqual(fields['revision-exact']['project_attribution'], 'exact')
            self.assertIsNone(fields['revision-conflict']['project_id'])
            self.assertEqual(fields['revision-conflict']['project_attribution'], 'shared')
            self.assertNotIn(revision, json.dumps(outcomes.public_rows(con)[0]))
        finally:
            con.close()

    def test_project_link_and_result_check_revisions_join_and_a_conflicting_session_stays_shared(self):
        checked, candidate = 'c'*40, 'd'*64
        self.config['economics'] = {'project_links': {'linked-project': 'obsidian-agent', 'unknown-target': 'not-registered'}}
        write_lines(self.receipts/'a.jsonl', [receipt(1, 'outcome.started', 'linked', 'linked-project', session=None),
            receipt(2, 'outcome.started', 'linked-conflict', 'linked-project', session=S2),
            receipt(3, 'check.result', 'checked', 'unlinked-project', session=None, status='succeeded', commit=checked),
            receipt(4, 'check.result', 'abbreviated', 'unlinked-project', session=None, status='succeeded', commit=checked[:7]),
            receipt(5, 'result.produced', 'candidate', 'unlinked-project', session=None, status='succeeded', commit=candidate),
            receipt(6, 'outcome.started', 'unknown-target', 'unknown-target', session=None)])
        observatory.collect_observatory(self.config, PROJECT_ROOT, {}, NOW)
        con = observatory.connect_store(state_of(self.config)/observatory.STORE_NAME)
        try:
            con.execute('INSERT INTO code_observations VALUES(?,?,?,?,?,?,?)', ('chg-fixture', 'obsidian-system', checked, '2026-09-09T00:00:00Z', 1, 1, 0))
            con.commit()
            association = {k: (v['project_id'], v['project_attribution']) for k, v in economics.outcome_fields(con).items()}
            self.assertEqual(association['linked'], ('obsidian-agent', 'exact'))  # an explicit private link
            self.assertEqual(association['linked-conflict'], (None, 'shared'))  # its own session ran elsewhere; the link never hides that
            self.assertEqual(association['checked'], ('obsidian-system', 'exact'))  # a check receipt's full revision in configured Git evidence
            self.assertEqual(association['abbreviated'], (None, 'unattributed'))  # an abbreviated revision joins nothing
            self.assertEqual(association['candidate'], (None, 'unattributed'))  # nor does one outside configured evidence
            self.assertEqual(association['unknown-target'], (None, 'unattributed'))  # a link to an unregistered code is dropped
            public = json.dumps(outcomes.public_rows(con)[0])
            for private in ('linked-project', 'unlinked-project', checked, candidate):
                self.assertNotIn(private, public)
        finally:
            con.close()

    def test_bulk_bucket_sessions_never_supply_project_association(self):
        from tests.test_workspace_accounting import S3
        # A remote-source transcript resolves to the explicit remote bucket, not a project.
        write_lines(root_path(self.config, 'wsl_claude')/f'ssh-fixture-host/{S3}.jsonl', claude_session(S3, '/remote/checkout', [('2026-09-15T11:00:00Z', 70)]))
        write_lines(self.receipts/'a.jsonl', [receipt(1, 'outcome.started', 'remote-only', None, session=S3),
            receipt(2, 'outcome.started', 'registered-and-remote', None, session=S1), receipt(3, 'session.bound', 'registered-and-remote', None, session=S3),
            receipt(4, 'outcome.started', 'registered-only', None, session=S2)])
        observatory.collect_observatory(self.config, PROJECT_ROOT, {}, NOW)
        con = observatory.connect_store(state_of(self.config)/observatory.STORE_NAME)
        try:
            self.assertEqual(con.execute("SELECT project_id, registered FROM projects WHERE project_id='remote'").fetchone()[:], ('remote', 1))
            fields = economics.outcome_fields(con)
            self.assertEqual((fields['remote-only']['project_id'], fields['remote-only']['project_attribution']), (None, 'unattributed'))
            # Unknown bucket ownership is not a second project, so the association is unattributed, not shared.
            self.assertEqual((fields['registered-and-remote']['project_id'], fields['registered-and-remote']['project_attribution']), (None, 'unattributed'))
            self.assertEqual((fields['registered-only']['project_id'], fields['registered-only']['project_attribution']), ('obsidian-system', 'correlated'))
            public = {row['project_attribution'] for row in outcomes.public_rows(con)[0]}
            self.assertNotIn('remote', {row['project_id'] for row in outcomes.public_rows(con)[0]})
            self.assertEqual(public, {'unattributed', 'correlated'})
            session = consumer.sessions_view(con, [('anthropic', S3)])[0]
            # The session contract is unchanged: an observed requested session is an exact native match.
            self.assertEqual((session['attribution'], session['linkage'], session['project_id']), ('exact', 'unattributed', 'remote'))
        finally:
            con.close()
        view = consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {'days': 7}, now=NOW)
        attribution = {row['project_id']: row['attribution'] for row in view['projects']}
        self.assertEqual(attribution['remote'], 'unattributed')
        self.assertEqual(attribution['obsidian-agent'], 'correlated')

    def test_read_only_consumer_accepts_previous_store_schema(self):
        observatory.collect_observatory(self.config, PROJECT_ROOT, {}, NOW)
        state = state_of(self.config)
        path = state/observatory.STORE_NAME
        con = observatory.connect_store(path)
        con.execute('DROP TABLE code_roots')
        con.execute('DROP TABLE code_observations')
        con.execute('PRAGMA user_version=4')
        con.commit()
        con.close()
        before = hashlib.sha256(path.read_bytes()).hexdigest()
        view = consumer.consumer_view(PROJECT_ROOT, state, {'days': 7}, now=NOW)
        self.assertEqual(view['economics']['report']['coverage']['code']['status'], 'not-configured')
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), before)


    def test_request_attention_bindings_leave_existing_attention_aggregates_unchanged(self):
        """AT04: an attested request interval is read privately; economics, accounting and public attention keep their values."""
        interval = str(__import__('uuid').uuid4())
        bound = [receipt(1, 'outcome.started', 'a', 'console-project', parent_intent_id='intent-a', actor_origin='coordinator'),
                 receipt(2, 'outcome.disposition', 'a', 'console-project', disposition='satisfied', at='2026-09-15T10:30:00Z',
                         stopped_interval_id=interval, parent_intent_id='intent-a', actor_origin='coordinator')]
        unbound = [{k: v for k, v in row.items() if k != 'stopped_interval_id'} for row in bound]
        raw = {'schema_version': 1, 'event_id': interval, 'project_id': 'obsidian-agent', 'mode': 'rework',
               'started_at': '2026-09-15T09:00:00Z', 'ended_at': '2026-09-15T09:10:00Z', 'status': 'completed'}
        feedback = {'version': 1, 'start': '2026-09-01', 'end': '2026-09-16'}

        def read(rows, scope):
            write_lines(self.receipts/'a.jsonl', rows)
            observatory.collect_observatory(self.config, PROJECT_ROOT, {}, NOW)
            state = state_of(self.config)
            # collect.py records the successful run that qualifies the feedback read; collect_observatory alone does not.
            con = observatory.connect_store(state/observatory.STORE_NAME)
            con.execute('INSERT INTO runs(started_at, finished_at, mode, status, semantic_digest) VALUES(?,?,?,?,?)',
                        ('2026-09-16T11:50:00Z', '2026-09-16T11:55:00Z', 'incremental', 'success', 'd' * 64))
            con.commit()
            con.close()
            write_lines(state/attention.LEDGER_FILE, [raw])
            os.chmod(state/attention.LEDGER_FILE, 0o600)
            return consumer.consumer_view(PROJECT_ROOT, state, scope, now=NOW)

        baseline = read(unbound, {'days': 7})
        view = read(bound, {'days': 7, 'feedback': feedback})
        for key in ('attention',):
            self.assertEqual(view[key], baseline[key])
        self.assertEqual(view['economics']['report'], baseline['economics']['report'])
        self.assertEqual(view['accounting']['totals'], baseline['accounting']['totals'])
        # AT15: the restricted read retires confirmed attention; the AT04 computation under it is unchanged.
        self.assertIsNone(view['feedback']['involvement']['attention'])
        computed = consumer._consumer_view(PROJECT_ROOT, state_of(self.config), {'days': 7, 'feedback': feedback}, now=NOW)
        attention_block = computed['feedback']['involvement']['attention']
        self.assertEqual(attention_block['confirmed'], {'seconds': 600, 'intervals': 1, 'requests': 1})
        self.assertEqual(attention_block['project_scope']['intervals'], 0)
        con = observatory.connect_store(state_of(self.config)/observatory.STORE_NAME)
        public = outcomes.public_rows(con)[0]
        con.close()
        self.assertNotIn(interval, json.dumps(public))


class CrossProjectPrivacyTests(unittest.TestCase):
    """AT06: links are a restricted read; default reads, economics, accounting and the public tier are unchanged by them."""

    PRIVATE = ('run-research', 'run-impl', 'run-second', 'rv1', 'iv1', 'use-impl', 'use-second', 'intent-impl', 'intent-second',
               'project_research', 'project_impl', 'project_second', 'fb-impl')

    @classmethod
    def setUpClass(cls):
        from tests.test_workspace_accounting import (at06_store, duplicate_link_rows, implementation_rows, research_rows,
                                                     second_receiver_rows)
        cls.temp = tempfile.TemporaryDirectory()
        base = Path(cls.temp.name)
        rows = research_rows() + implementation_rows() + duplicate_link_rows() + second_receiver_rows()
        cls.linked = at06_store(base/'linked', rows)
        # The same work with every structured upstream reference removed.
        stripped = [{k: v for k, v in row.items() if k not in ('upstream_outcome_id', 'upstream_result_version')} for row in rows]
        cls.unlinked = at06_store(base/'unlinked', stripped)

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def public(self, config):
        import collect
        import shutil
        from contextlib import closing, redirect_stderr
        import io
        from tests.test_observatory import loop_snapshot
        state = state_of(config)
        out = Path(str(config['cache_root'])).parent/'public'
        shutil.rmtree(out, ignore_errors=True)
        (out/'data'/'history').mkdir(parents=True)
        shutil.copytree(PROJECT_ROOT/'data'/'schema', out/'data'/'schema')
        errors = io.StringIO()
        with redirect_stderr(errors), closing(observatory.connect_store(state/observatory.STORE_NAME)) as connection:
            summary = observatory.public_summary(connection)
            rows = outcomes.public_rows(connection)[0]
        snapshot = loop_snapshot()
        snapshot.update({'generated_at': NOW.isoformat(), 'collection': {'date': NOW.date().isoformat()}, '_observatory_state_root': str(state)})
        snapshot['metrics']['observatory'] = summary
        with redirect_stderr(errors):
            collect.write_outputs(snapshot, out)
        files = [path for path in sorted((out/'data').rglob('*'))
                 if path.is_file() and path.suffix in {'.js', '.json', '.jsonl'} and 'schema' not in path.parts]
        published = '\n'.join(path.read_text(encoding='utf-8') for path in files)
        # Data rows only: the public metric catalog may name receipt fields in its sanitized definitions.
        dataset = '\n'.join(path.read_text(encoding='utf-8') for path in files if path.name != 'metrics.jsonl' and path.suffix == '.jsonl')
        return rows, published, dataset, errors.getvalue()

    def test_public_outputs_carry_no_relationship_or_private_key(self):
        rows, published, dataset, errors = self.public(self.linked)
        baseline = self.public(self.unlinked)[0]
        self.assertEqual(len(rows), 3)  # the three outcomes are published as counts and enums
        self.assertEqual(rows, baseline)  # a structured link adds nothing to any public row
        self.assertIn('outc-', dataset)
        for value in self.PRIVATE:
            with self.subTest(value=value):
                self.assertNotIn(value, json.dumps(rows))
                self.assertNotIn(value, published)
                self.assertNotIn(value, errors)
        for key in ('upstream_outcome_id', 'upstream_result_version', 'use_id', 'receiving_request_id', 'receiving_project'):
            with self.subTest(key=key):
                self.assertNotIn(key, json.dumps(rows))
                self.assertNotIn(key, dataset)
        for key in ('downstream_use', 'receiving_request_id', 'attested_benefit'):
            self.assertNotIn(key, published)

    def test_default_read_mapping_accounting_and_economics_are_unchanged_by_links(self):
        def read(config, scope):
            return consumer.consumer_view(PROJECT_ROOT, state_of(config), scope, now=NOW)

        linked, unlinked = read(self.linked, {'days': 7}), read(self.unlinked, {'days': 7})
        self.assertNotIn('feedback', linked)
        for key in ('accounting', 'oa_attribution', 'projects', 'period'):
            self.assertEqual(linked[key], unlinked[key], key)
        self.assertEqual(linked['economics']['report'], unlinked['economics']['report'])
        self.assertEqual(linked['quality']['performance'], unlinked['quality']['performance'])
        path = state_of(self.linked)/observatory.STORE_NAME
        before = hashlib.sha256(path.read_bytes()).hexdigest()
        with_links = read(self.linked, {'days': 7, 'feedback': {'version': 1, 'start': '2026-09-15', 'end': '2026-09-16', 'timezone': 'UTC'}})
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), before)  # the read never writes
        self.assertEqual(with_links['feedback']['downstream_use']['totals']['links'], 2)
        self.assertEqual(with_links['accounting'], linked['accounting'])  # a link never moves cost between projects
        downstream = read(self.unlinked, {'feedback': {'version': 1, 'start': '2026-09-15', 'end': '2026-09-16', 'timezone': 'UTC'}})
        # The unlinked store never emitted a reference: its links are not observed (null), not an observed zero.
        self.assertIsNone(downstream['feedback']['downstream_use']['totals']['links'])

    def test_the_feedback_read_with_links_keeps_the_one_receipt_pass(self):
        import sqlite3
        from unittest import mock
        import outcome_quality

        def traced(scope):
            seen = []
            connect = sqlite3.connect

            def tracing(*args, **kwargs):
                connection = connect(*args, **kwargs)
                connection.set_trace_callback(lambda sql: seen.append(' '.join(sql.split())))
                return connection

            with mock.patch.object(sqlite3, 'connect', tracing):
                consumer.consumer_view(PROJECT_ROOT, state_of(self.linked), scope, now=NOW)
            return seen

        plain = traced({})
        feedback = traced({'feedback': {'version': 1, 'start': '2026-09-15', 'end': '2026-09-16', 'timezone': 'UTC'}})
        receipt_pass = ' '.join(outcome_quality.RECEIPT_QUERY.split())
        self.assertEqual(feedback.count(receipt_pass), 1)
        extra = list(feedback)
        for sql in plain:
            if sql in extra:
                extra.remove(sql)
        # Link evidence comes from the shared receipt pass: no further statement reads the receipt table.
        self.assertEqual([sql for sql in extra if 'outcome_events' in sql], [])
        # The acquisition unions add only bounded per-session lookups for the two endpoint sessions.
        self.assertLessEqual(len(extra), 3 + 4 * 2, extra)


class MatchedComparisonPrivacyTests(unittest.TestCase):
    """AT07: the matched comparison is an opt-in, read-only, restricted consumer section."""

    PRIVATE = ('intent-before', 'intent-after', 'run-before', 'run-after', 'def-old', 'def-new', 'project_impl')

    @classmethod
    def setUpClass(cls):
        from tests.test_workspace_accounting import (AT06_FEEDBACK, AT06_SESSIONS, AT07_COMPARISON, AT07_SESSIONS, at06_store, at07_rows,
                                                     implementation_rows, research_rows)
        cls.temp = tempfile.TemporaryDirectory()
        cls.config = at06_store(Path(cls.temp.name)/'store', research_rows() + implementation_rows() + at07_rows(),
                                sessions={**AT06_SESSIONS, **AT07_SESSIONS})
        cls.feedback = {**AT06_FEEDBACK, 'comparison': AT07_COMPARISON}

    @classmethod
    def tearDownClass(cls):
        cls.temp.cleanup()

    def read(self, scope):
        return consumer.consumer_view(PROJECT_ROOT, state_of(self.config), scope, now=NOW)

    def test_the_comparison_stays_out_of_every_public_output(self):
        view = self.read({'feedback': self.feedback})['feedback']['matched_comparison']
        self.assertIn('intent-before', json.dumps(view))  # the restricted response carries its private detail
        rows, published, dataset, errors = CrossProjectPrivacyTests.public(self, self.config)
        for value in self.PRIVATE:
            with self.subTest(value=value):
                self.assertNotIn(value, json.dumps(rows))
                self.assertNotIn(value, published)
                self.assertNotIn(value, errors)
        self.assertNotIn(view['comparison_key'], published)
        for key in ('matched_comparison', 'comparison_key', 'tokens_per_verified_result', 'stratum'):
            with self.subTest(key=key):
                self.assertNotIn(key, dataset)

    def test_the_comparison_never_writes_and_leaves_the_default_read_unchanged(self):
        path = state_of(self.config)/observatory.STORE_NAME
        before = hashlib.sha256(path.read_bytes()).hexdigest()
        plain = self.read({'days': 7})
        feedback = self.read({'days': 7, 'feedback': {k: v for k, v in self.feedback.items() if k != 'comparison'}})
        compared = self.read({'days': 7, 'feedback': self.feedback})
        self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), before)  # the read never writes
        self.assertNotIn('feedback', plain)
        self.assertEqual({k: v for k, v in compared.items() if k not in ('feedback', 'scope')},
                         {k: v for k, v in plain.items() if k != 'scope'})
        self.assertEqual({k: v for k, v in compared['feedback'].items() if k != 'matched_comparison'},
                         {k: v for k, v in feedback['feedback'].items() if k != 'matched_comparison'})
        self.assertEqual(feedback['feedback']['matched_comparison']['status'], 'not_requested')
        self.assertEqual(compared['feedback']['matched_comparison']['counts']['before']['matched'], 1)

    def test_the_comparison_keeps_the_one_receipt_pass(self):
        import sqlite3
        from unittest import mock
        import outcome_quality

        def traced(scope):
            seen = []
            connect = sqlite3.connect

            def tracing(*args, **kwargs):
                connection = connect(*args, **kwargs)
                connection.set_trace_callback(lambda sql: seen.append(' '.join(sql.split())))
                return connection

            with mock.patch.object(sqlite3, 'connect', tracing):
                self.read(scope)
            return seen

        plain = traced({'feedback': {k: v for k, v in self.feedback.items() if k != 'comparison'}})
        compared = traced({'feedback': self.feedback})
        receipt_pass = ' '.join(outcome_quality.RECEIPT_QUERY.split())
        self.assertEqual(compared.count(receipt_pass), 1)
        extra = list(compared)
        for sql in plain:
            if sql in extra:
                extra.remove(sql)
        self.assertEqual([sql for sql in extra if 'outcome_events' in sql], [])
        self.assertTrue(all(sql.lstrip().upper().startswith(('SELECT', 'WITH', 'PRAGMA')) for sql in extra), extra)
        # The receipt-root coverage row and bounded per-session lookups for the two pooled sessions.
        self.assertLessEqual(len(extra), 1 + 2 * 2, extra)



class WeeklyInteractionTests(unittest.TestCase):
    """AT14: the weekly account carries the interaction read for its closed UTC days (2026-12-10 to 2026-12-16)."""

    def test_the_weekly_account_interaction_section_equals_a_hand_count(self):
        import contextlib
        import io
        from tests.test_consumer_query import CB, I_NOW, I_SENTINEL, REPO_A, SA, interaction_store
        with tempfile.TemporaryDirectory() as temporary:
            project, state = interaction_store(Path(temporary))
            with contextlib.redirect_stderr(io.StringIO()):
                view = consumer.consumer_view(project, state, {'weekly_account': True, 'sessions': [['anthropic', SA], ['openai', CB]]}, now=I_NOW)
        account = view['economics']['weekly_account']
        self.assertEqual(account['contract'], economics.WEEKLY_CONTRACT)
        section = account['interaction']
        self.assertEqual(section['period'], {'from': '2026-12-10', 'to': '2026-12-16'})
        a, b = (row['project_id'] for row in view['sessions'])
        found = {row['project_id']: {key: row[key] for key in ('filing', 'turns_started', 'turns_stopped', 'agent_questions', 'oa_runs')}
                 for row in section['projects']}
        none = {'without_jo': 0, 'with_jo': 0, 'without_jo_no_bound_session': 0, 'unknown': {}, 'without_request': {'total': 0, 'by_workflow_kind': {}}}
        self.assertEqual(found, {
            # Two typed prompts on 12-15 (one stopped by the person, one subagent stop apart), ExitPlanMode once;
            # run-a1 delivered 12-10 without the person, run-a2 (OA question 12-09) and run-a3 (typed turn after it) with.
            a: {'filing': 'filed', 'turns_started': {'total': 2, 'by_vendor_trigger': {'anthropic:none': 2}, 'turns_unknown_origin': 0},
                'turns_stopped': {'by_person': 1, 'other_stops': {'subagent': 1}, 'turns_without_stop_signal': 0},
                'agent_questions': {'client_tools': {'total': 1, 'by_vendor': {'anthropic': 1}, 'turns_without_question_signal': 0},
                                    'oa_receipts': 0},
                'oa_runs': {**none, 'requested_delivered': 3, 'without_jo': 1, 'with_jo': 2}},
            # remote_ios on 12-16 starts one turn; the child turn is not a root; the app-tool turn the person stops in his
            # interactive client is his stop, whatever started it (AT14 follow-up).
            b: {'filing': 'filed', 'turns_started': {'total': 1, 'by_vendor_trigger': {'openai:remote_ios': 1}, 'turns_unknown_origin': 0},
                'turns_stopped': {'by_person': 1, 'other_stops': {}, 'turns_without_stop_signal': 0},
                'agent_questions': {'client_tools': {'total': 0, 'by_vendor': {}, 'turns_without_question_signal': 0}, 'oa_receipts': 0},
                'oa_runs': {**none, 'requested_delivered': 1, 'without_jo': 1,
                            'without_request': {'total': 1, 'by_workflow_kind': {'source-promotion': 1}}}},
            None: {'filing': 'unfiled', 'turns_started': {'total': 0, 'by_vendor_trigger': {}, 'turns_unknown_origin': 0},
                   'turns_stopped': {'by_person': 0, 'other_stops': {}, 'turns_without_stop_signal': 0},
                   'agent_questions': {'client_tools': {'total': 0, 'by_vendor': {}, 'turns_without_question_signal': 0}, 'oa_receipts': 0},
                   'oa_runs': {**none, 'requested_delivered': 1, 'unknown': {'session_turns_unobserved': 1}}},
        })
        self.assertEqual(next(row for row in section['projects'] if row['project_id'] == b)['beside']['failed_checks'], 1)
        self.assertNotIn('seconds', section['cost'])  # repeat reads stay byte-identical
        # The rows the turn statement visits: its window function numbers every stored turn, whatever the window (AT14 follow-up).
        self.assertEqual(section['cost']['turn_rows_scanned'], 14)
        text = json.dumps(section)
        for private in (I_SENTINEL, SA, CB, REPO_A, 'project_alpha', 'run-a1'):
            self.assertNotIn(private, text)


if __name__ == '__main__':
    unittest.main()
