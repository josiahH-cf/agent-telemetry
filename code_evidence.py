"""Bounded read-only first-parent Git metadata; no code, filenames or prose."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import os
import re
import subprocess
import sqlite3
from pathlib import Path

MIGRATION_5 = """
CREATE TABLE IF NOT EXISTS code_roots (
 root_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, root_path TEXT NOT NULL,
 status TEXT NOT NULL, detail_code TEXT, last_scan_at TEXT, cursor_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS code_observations (
 change_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, native_revision TEXT NOT NULL,
 at TEXT NOT NULL, files_changed INTEGER, insertions INTEGER, deletions INTEGER,
 UNIQUE(project_id,native_revision)
);
"""
HEX = re.compile(r"[0-9a-f]{40,64}\Z")
HEADER = re.compile(r"([0-9a-f]{40,64}) ([0-9]+)(?: ([0-9a-f ]+))?\Z")
STAT = re.compile(r"\s*(\d+) files? changed(?:, (\d+) insertions?\(\+\))?(?:, (\d+) deletions?\(-\))?\s*\Z")


class CodeError(ValueError):
    pass


def _git(path, *args, failure_reason='git_read_failed'):
    # Disable optional helpers. The only output formats requested
    # below contain hashes, timestamps, parent hashes and numeric shortstat.
    try:
        result = subprocess.run(
            # Repository-local settings must not change what is read: automatically found repositories
            # are not vetted, so signatures, colour and external diff or text conversion stay off.
            ["git", "--no-optional-locks", "-c", "core.fsmonitor=false", "-c", "log.showSignature=false",
             "-c", "color.ui=false", "-c", "diff.external=", "-c", "log.mailmap=false",
             "-C", str(path), *args], capture_output=True, timeout=20, check=False,
            env={**os.environ, "GIT_TERMINAL_PROMPT": "0"})
    except (OSError, subprocess.TimeoutExpired) as error:
        raise CodeError("git_unavailable_or_timeout") from error
    if result.returncode or len(result.stdout) > 1_000_000:
        raise CodeError(failure_reason)
    try:
        return result.stdout.decode('ascii')
    except UnicodeDecodeError as error:
        raise CodeError("git_metadata_invalid") from error


def _contains(path, prior, head):
    """True when ``head`` still contains ``prior``; an unknown or pruned revision is not contained."""
    try:
        _git(path, 'merge-base', '--is-ancestor', prior, head, failure_reason='code_history_rewritten')
    except CodeError as error:
        if str(error) != 'code_history_rewritten':
            raise
        return False
    return True


def _resume_after_rewrite(path, cursor, head, since):
    """Follow the rewritten history from its common ancestor, or from ``since`` when none exists.

    Recorded revisions are never erased, so a revision the rewrite replaced stays counted
    beside its replacement; ``rewrites_resumed`` keeps that disclosure in source coverage.
    """
    base = None
    if cursor.get('head'):
        try:
            base = _git(path, 'merge-base', cursor['head'], head, failure_reason='code_history_unrelated').strip() or None
        except CodeError as error:
            if str(error) != 'code_history_unrelated':
                raise
    if base is not None and not HEX.fullmatch(base):
        raise CodeError('git_metadata_invalid')
    resumed = {'since': cursor.get('since', since), 'rewrites_resumed': int(cursor.get('rewrites_resumed', 0)) + 1}
    if base:
        resumed['head'] = base
    return resumed


def _parse(payload):
    records = []
    for line in payload.splitlines():
        if not line.strip():
            continue
        header = HEADER.fullmatch(line.strip())
        if header:
            revision, epoch, parents = header.groups()
            parents = (parents or '').split()
            at = dt.datetime.fromtimestamp(int(epoch), dt.timezone.utc).isoformat().replace('+00:00', 'Z')
            # Git omits shortstat for some merges. Missing is not zero.
            records.append({'revision': revision, 'at': at, 'parent': parents[0] if parents else None,
                            'files_changed': None if len(parents) > 1 else 0,
                            'insertions': None if len(parents) > 1 else 0,
                            'deletions': None if len(parents) > 1 else 0})
        elif records and (stat := STAT.fullmatch(line)):
            for key, value in zip(('files_changed', 'insertions', 'deletions'), stat.groups()):
                records[-1][key] = int(value or 0)
        else:
            raise CodeError('git_metadata_invalid')
    return records


def _advance(connection, path, cursor, head, limit, since, insert):
    """Advance one root's bounded first-parent cursor to ``head``; ``insert`` maps a commit to its SQL row."""
    status, reason = 'current', None
    rewritten = any(prior and not _contains(path, prior, head) for prior in (cursor.get('head'), cursor.get('pending_head')))
    if rewritten:
        cursor = _resume_after_rewrite(path, cursor, head, since)
    cursor.setdefault('since', since)
    if not cursor.get('pending_head') and head != cursor.get('head'):
        cursor.update(pending_head=head, pending_ref=head)
    if cursor.get('pending_head'):
        revs = [cursor['pending_ref']]
        if cursor.get('head'):
            revs.append('^' + cursor['head'])
        rows = _parse(_git(path, 'log', '--first-parent', '--no-renames', '--no-ext-diff', '--no-textconv',
                           '--format=%H %ct %P', '--shortstat', f'--max-count={limit+1}', f'--since={since}T00:00:00Z', *revs, '--'))
        chosen = rows[:limit]
        with connection:
            for row in chosen:
                connection.execute(*insert(row))
            if len(rows) > limit:
                cursor['pending_ref'] = chosen[-1]['parent']
                status, reason = 'partial', 'bounded_backfill_pending'
            else:
                cursor['head'] = cursor.pop('pending_head')
                cursor.pop('pending_ref', None)
                cursor['since'] = since
    if rewritten:
        # The run that resumes names the rewrite; the next caught-up run is current again.
        status, reason = 'partial', 'code_history_rewritten'
    return cursor, status, reason


def collect(connection, config, registry, salt, now):
    """Advance one bounded reconstructable cursor per explicitly configured root."""
    import observatory
    entries = (config.get('observatory') or {}).get('code_roots') or []
    results = []
    active_ids = set()
    rejections = []
    for entry in entries:
        if not isinstance(entry, dict):
            continue
        rid, pid = entry.get('root_id'), entry.get('project_id')
        if not isinstance(rid, str) or not re.fullmatch(r'[a-z][a-z0-9_]{1,39}', rid):
            rejections.append('code_root_identity_invalid')
            continue
        if rid in active_ids:
            rejections.append('code_root_identity_duplicate')
            continue
        active_ids.add(rid)
        path = Path(str(entry.get('path') or '')).expanduser()
        old = connection.execute('SELECT * FROM code_roots WHERE root_id=?', (rid,)).fetchone()
        stored = json.loads(old['cursor_json']) if old else {}
        cursor = dict(stored)
        status, reason = 'current', None
        stamp = now.astimezone(dt.timezone.utc).isoformat().replace('+00:00', 'Z')
        try:
            if pid not in registry['public'] or pid in observatory.BUCKET_IDS:
                raise CodeError('code_project_unregistered')
            if not entry.get('path') or not path.is_absolute():
                raise CodeError('code_root_not_explicit')
            resolved = observatory.resolve_project(str(path), '', registry, salt)
            if not resolved['registered'] or resolved['project_code'] != pid:
                raise CodeError('code_project_mapping_conflict')
            if old and (old['project_id'] != pid or old['root_path'] != str(path)):
                raise CodeError('code_source_identity_changed')
            if not path.is_dir():
                raise CodeError('code_root_unavailable')
            head = _git(path, 'rev-parse', '--verify', 'HEAD').strip()
            if not HEX.fullmatch(head):
                raise CodeError('git_metadata_invalid')
            raw_limit = entry.get('max_commits', 200)
            limit = min(1000, max(1, raw_limit)) if type(raw_limit) is int else 200
            since = entry.get('since', '1970-01-01')
            dt.date.fromisoformat(since)
            if cursor.get('since') and cursor['since'] != since:
                raise CodeError('code_coverage_configuration_changed')
            cursor, status, reason = _advance(connection, path, cursor, head, limit, since, lambda row: (
                'INSERT OR IGNORE INTO code_observations VALUES(?,?,?,?,?,?,?)',
                ('chg-' + hashlib.sha256(f"{pid}\0{row['revision']}".encode()).hexdigest()[:24], pid, row['revision'],
                 row['at'], row['files_changed'], row['insertions'], row['deletions'])))
            with connection:
                connection.execute('INSERT INTO code_roots VALUES(?,?,?,?,?,?,?) ON CONFLICT(root_id) DO UPDATE SET status=excluded.status,detail_code=excluded.detail_code,last_scan_at=excluded.last_scan_at,cursor_json=excluded.cursor_json',
                                   (rid, pid, str(path), status, reason, stamp, json.dumps(cursor, sort_keys=True)))
        except (CodeError, ValueError, OverflowError) as error:
            reason = str(error) if isinstance(error, CodeError) else 'code_configuration_invalid'
            status = 'retained-last-good' if old and (stored.get('head') or old['status'] == 'partial') else 'unavailable'
            with connection:
                connection.execute('INSERT INTO code_roots VALUES(?,?,?,?,?,?,?) ON CONFLICT(root_id) DO UPDATE SET status=excluded.status,detail_code=excluded.detail_code,last_scan_at=excluded.last_scan_at',
                                   (rid, pid or '', str(path), status, reason, stamp, json.dumps(stored, sort_keys=True)))
        results.append({'root_id': rid, 'status': status, 'detail_code': reason})
    with connection:
        for row in connection.execute('SELECT root_id FROM code_roots').fetchall():
            if row['root_id'] not in active_ids:
                connection.execute("UPDATE code_roots SET status='disabled',detail_code='source_disabled' WHERE root_id=?", (row['root_id'],))
        connection.execute('INSERT OR REPLACE INTO meta VALUES(?,?)', ('code_adapter_rejections', json.dumps(sorted(set(rejections)))))
        observatory.record_root_activity(connection, 'code_root', [(r['root_id'], r['project_id']) for r in connection.execute(
            "SELECT root_id, project_id FROM code_roots WHERE status<>'disabled' ORDER BY root_id")], now)
    collect_derived(connection, config, registry, salt, now)
    return results


DERIVED_SCHEMA = """
CREATE TABLE IF NOT EXISTS derived_code_roots (
 root_id TEXT PRIMARY KEY, project_id TEXT NOT NULL, root_path TEXT NOT NULL,
 status TEXT NOT NULL, detail_code TEXT, last_scan_at TEXT, cursor_json TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS derived_code_observations (
 change_id TEXT PRIMARY KEY, root_id TEXT NOT NULL, project_id TEXT NOT NULL, native_revision TEXT NOT NULL,
 at TEXT NOT NULL, files_changed INTEGER, insertions INTEGER, deletions INTEGER,
 UNIQUE(root_id,native_revision)
);
"""
DERIVED_LIMIT = 200
DERIVED_SINCE = '1970-01-01'


def derived_root_id(repository_path, salt):
    """A stable derived-root id that names no path."""
    import observatory

    return 'drv-' + observatory.salted_digest('derived-root\x00' + repository_path.casefold(), salt, 16)


def derived_candidates(connection, config, registry, salt):
    """(project, repository path) for each repository identity of a registered or automatic project.

    A repository's identity is its salted origin digest, else its main repository path, so a repository and
    its clones or checkouts share one derived root per project. An identity a configured root of the same
    project already reads (same folder or same origin) gets none.
    """
    import observatory

    filing = observatory.filing_registry(connection, registry)
    links = filing['links']
    probed = {}

    def origin_of(path):
        link = links.get(path.casefold())
        if link and str(link['repository_path']).casefold() == path.casefold():
            return link.get('origin_digest')
        if path not in probed:
            found, _issue = observatory.probe_repository(path, salt)
            probed[path] = found.get('origin_digest') if found and str(found['repository_path']).casefold() == path.casefold() else None
        return probed[path]

    covered = set()
    for entry in (config.get('observatory') or {}).get('code_roots') or []:
        if isinstance(entry, dict) and entry.get('path') and isinstance(entry.get('project_id'), str):
            canonical = observatory.canonicalize_path(str(Path(str(entry['path'])).expanduser()))
            if canonical:
                covered.add((entry['project_id'], 'path:' + canonical.casefold()))
                if origin := origin_of(canonical):
                    covered.add((entry['project_id'], origin))
    ordered = []
    for mapping in registry.get('mappings', []):
        if mapping['project_id'] not in observatory.BUCKET_IDS:
            ordered.append((mapping['project_id'], mapping['canonical_path'], origin_of(mapping['canonical_path'])))
    if observatory.has_table(connection, 'automatic_projects'):
        for row in connection.execute('SELECT project_code, repository_path, origin_digest FROM automatic_projects ORDER BY project_code'):
            ordered.append((str(row[0]), str(row[1]), row[2]))
    repositories = {str(link['repository_path']): link for link in links.values()}
    for repository, link in sorted(repositories.items()):
        filed = observatory.repository_project(link, filing)
        if filed and filed['project_id'] not in observatory.BUCKET_IDS:
            ordered.append((filed['project_id'], repository, link.get('origin_digest')))
    chosen = {}
    for pid, path, origin in ordered:
        identity = origin or 'path:' + path.casefold()
        if (pid, identity) in covered or (pid, 'path:' + path.casefold()) in covered:
            continue
        chosen.setdefault((pid, identity), path)
    return sorted((pid, path) for (pid, _identity), path in chosen.items())


def collect_derived(connection, config, registry, salt, now):
    """Restricted commit counts under derived roots; they never enter public code_changes rows."""
    import observatory

    observatory.ensure_schema_statements(connection, DERIVED_SCHEMA)
    stamp = now.astimezone(dt.timezone.utc).isoformat().replace('+00:00', 'Z')
    active = []
    for pid, repository in derived_candidates(connection, config, registry, salt):
        path = Path(repository)
        rid = derived_root_id(repository, salt)
        old = connection.execute('SELECT * FROM derived_code_roots WHERE root_id=?', (rid,)).fetchone()
        # Only a local checkout is counted: a path never seen as a repository is skipped, one that was reads unavailable.
        try:
            checkout = (path / '.git').exists()
        except OSError:
            checkout = False
        if old is None and not checkout:
            continue
        active.append((rid, pid))
        stored = json.loads(old['cursor_json']) if old else {}
        try:
            if not path.is_dir():
                raise CodeError('code_root_unavailable')
            head = _git(path, 'rev-parse', '--verify', 'HEAD').strip()
            if not HEX.fullmatch(head):
                raise CodeError('git_metadata_invalid')
            cursor, status, reason = _advance(connection, path, dict(stored), head, DERIVED_LIMIT, DERIVED_SINCE, lambda row: (
                'INSERT OR IGNORE INTO derived_code_observations VALUES(?,?,?,?,?,?,?,?)',
                ('dchg-' + hashlib.sha256(f"{rid}\0{row['revision']}".encode()).hexdigest()[:24], rid, pid, row['revision'],
                 row['at'], row['files_changed'], row['insertions'], row['deletions'])))
            with connection:
                connection.execute('INSERT INTO derived_code_roots VALUES(?,?,?,?,?,?,?) ON CONFLICT(root_id) DO UPDATE SET project_id=excluded.project_id,status=excluded.status,detail_code=excluded.detail_code,last_scan_at=excluded.last_scan_at,cursor_json=excluded.cursor_json',
                                   (rid, pid, repository, status, reason, stamp, json.dumps(cursor, sort_keys=True)))
        except (CodeError, ValueError, OverflowError, OSError) as error:
            reason = str(error) if isinstance(error, CodeError) else 'code_root_unavailable' if isinstance(error, OSError) else 'code_configuration_invalid'
            status = 'retained-last-good' if old and (stored.get('head') or old['status'] == 'partial') else 'unavailable'
            with connection:
                connection.execute('INSERT INTO derived_code_roots VALUES(?,?,?,?,?,?,?) ON CONFLICT(root_id) DO UPDATE SET status=excluded.status,detail_code=excluded.detail_code,last_scan_at=excluded.last_scan_at',
                                   (rid, pid, repository, status, reason, stamp, json.dumps(stored, sort_keys=True)))
    with connection:
        ids = {rid for rid, _pid in active}
        for row in connection.execute('SELECT root_id FROM derived_code_roots').fetchall():
            if row['root_id'] not in ids:
                connection.execute("UPDATE derived_code_roots SET status='disabled',detail_code='source_disabled' WHERE root_id=?", (row['root_id'],))
        observatory.record_root_activity(connection, 'derived_root', sorted(active), now)
    return active


def derived_roots(connection, activity=None):
    """Restricted: each project's derived roots by id, status, commit count and activity; no path.

    ``activity`` maps a derived root id to (activity, last session date), as the filing read already holds it.
    """
    import observatory

    if not observatory.has_table(connection, 'derived_code_roots'):
        return {}
    counts = {str(r[0]): int(r[1]) for r in connection.execute('SELECT root_id, count(*) FROM derived_code_observations GROUP BY root_id')}
    if activity is None:
        activity = {}
        if observatory.has_table(connection, 'filing_activity'):
            activity = {str(r[0]).split(':', 1)[1]: (r[1], r[2]) for r in connection.execute(
                "SELECT subject, activity, last_session_at FROM filing_activity WHERE kind='derived_root'")}
    out = {}
    for r in connection.execute('SELECT root_id, project_id, status, detail_code, last_scan_at FROM derived_code_roots ORDER BY root_id'):
        state, last = activity.get(str(r['root_id']), (None, None))
        out.setdefault(str(r['project_id']), []).append({
            'root_id': r['root_id'], 'status': r['status'], 'detail_code': r['detail_code'], 'commits': counts.get(str(r['root_id']), 0),
            'last_scan_at': r['last_scan_at'], 'activity': state, 'last_session_at': last})
    return out


def public_rows(connection):
    import observatory

    if not observatory.has_table(connection, 'code_observations'):
        return []
    return [{'change_id': r['change_id'], 'project_id': r['project_id'], 'at': r['at'],
             'date': r['at'][:10], 'files_changed': r['files_changed'], 'insertions': r['insertions'],
             'deletions': r['deletions'], 'source': 'read_only_git_first_parent'}
            for r in observation_rows(connection)]


def observation_rows(connection):
    """Every code observation in (at, change_id) order; a consumer read reads the table once."""
    import observatory

    return observatory.read_memo(connection, 'code_observations', lambda: connection.execute('SELECT * FROM code_observations ORDER BY at,change_id').fetchall())


def coverage(connection):
    """Only safe counts/status enums enter the page; root identities stay private."""
    import observatory

    if not observatory.has_table(connection, 'code_roots'):
        return {'status': 'not-configured', 'sources': 0, 'states': {}, 'from': None, 'to': None, 'by_project': {}, 'reasons': []}
    rows = list(connection.execute('SELECT project_id,status,detail_code,cursor_json,last_scan_at FROM code_roots'))
    counts = {state: sum(r['status'] == state for r in rows) for state in ('current', 'partial', 'retained-last-good', 'unavailable', 'disabled')}
    rejection_row = connection.execute("SELECT value FROM meta WHERE key='code_adapter_rejections'").fetchone()
    rejections = json.loads(rejection_row[0]) if rejection_row else []
    project_row = connection.execute("SELECT value FROM meta WHERE key='economics_projects'").fetchone()
    approved = set(json.loads(project_row[0])) if project_row else set()
    approved |= {r['project_code'] for r in observatory.project_rows(connection) if r['registered'] == 1}
    approved |= {r['project_id'] for r in observation_rows(connection)}
    by_project = {}
    for pid in {r['project_id'] for r in rows} & approved:
        sources = [r for r in rows if r['project_id'] == pid]
        complete = all(r['status'] == 'current' for r in sources)
        by_project[pid] = {'status': 'current' if complete else 'partial',
                          'from': max((json.loads(r['cursor_json']).get('since', '9999-12-31') for r in sources), default=None) if complete else None}
    return {'status': 'partial' if rejections else 'not-configured' if not rows else 'current' if counts['current'] == len(rows) else 'partial',
            'sources': len(rows), 'states': counts,
            'from': max((json.loads(r['cursor_json']).get('since', '9999-12-31') for r in rows), default=None) if rows and counts['current'] == len(rows) else None,
            'to': min((r['last_scan_at'][:10] for r in rows if r['last_scan_at']), default=None) if rows and counts['current'] == len(rows) else None,
            'by_project': by_project,
            'reasons': sorted({r['detail_code'] for r in rows if r['detail_code']} | set(rejections)),
            # Additive: resumed rewrites mean revisions recorded before them stay counted beside replacements.
            'rewrites_resumed': sum(int(json.loads(r['cursor_json']).get('rewrites_resumed', 0)) for r in rows)}


def preserve_rebuild_history(canonical, target):
    """Copy project-owned last-good metadata/cursors before bounded reconstruction."""
    if not canonical.is_file():
        return
    source = sqlite3.connect(f'file:{canonical}?mode=ro', uri=True)
    try:
        if source.execute("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='code_observations'").fetchone()[0]:
            with target:
                target.executemany('INSERT OR IGNORE INTO code_observations VALUES(?,?,?,?,?,?,?)', source.execute('SELECT * FROM code_observations'))
                target.executemany('INSERT OR IGNORE INTO code_roots VALUES(?,?,?,?,?,?,?)', source.execute('SELECT * FROM code_roots'))
        if source.execute("SELECT count(*) FROM sqlite_master WHERE type='table' AND name='derived_code_observations'").fetchone()[0]:
            import observatory

            observatory.ensure_schema_statements(target, DERIVED_SCHEMA)
            with target:
                target.executemany('INSERT OR IGNORE INTO derived_code_observations VALUES(?,?,?,?,?,?,?,?)', source.execute('SELECT * FROM derived_code_observations'))
                target.executemany('INSERT OR IGNORE INTO derived_code_roots VALUES(?,?,?,?,?,?,?)', source.execute('SELECT * FROM derived_code_roots'))
    finally:
        source.close()
