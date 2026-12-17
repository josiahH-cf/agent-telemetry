"""Read-only comparable outcome measurements over the private canonical store.

Task-owner timing receipts establish verified outcomes. Operational receipts
retain reviews and interventions. Provider tables own usage.
An exact session join is insufficient to divide a shared session's lifetime cost.
"""
from __future__ import annotations

import json
import math
import re
import hashlib
import secrets
import sqlite3
from collections import Counter, defaultdict
import datetime as dt
from itertools import repeat
from operator import itemgetter

import usage
import observatory
import outcomes
import execution_timing


def _seconds(start, end):
    a, b = usage.parse_timestamp(start), usage.parse_timestamp(end)
    return max(0, (b-a).total_seconds()) if a and b and b >= a else None


def _waiting(rows):
    opened, intervals = {}, []
    for r in rows:
        key = r.get('question_id') if r['kind'].startswith('question.') else 'trigger'
        if r['kind']=='question.opened' or (r['kind']=='outcome.disposition' and r.get('disposition')=='waiting'):
            opened.setdefault(key, r['at'])
        elif r['kind']=='question.answered' or (r['kind']=='outcome.disposition' and r.get('disposition')=='active'):
            if key in opened:
                a,b=usage.parse_timestamp(opened.pop(key)),usage.parse_timestamp(r['at'])
                if a and b and b >= a:
                    intervals.append((a,b))
    merged=[]
    for a,b in sorted(intervals):
        if merged and a<=merged[-1][1]:
            merged[-1]=(merged[-1][0],max(b,merged[-1][1]))
        else:
            merged.append((a,b))
    return (sum((b-a).total_seconds() for a,b in merged) if intervals else None),len(opened)


def _intervention_origins(rows):
    """Distinct intervention commands by trusted producer origin, and genuine human parent intents.

    Only an explicit ``actor_origin`` of ``human-authenticated`` is human. A command without origin
    evidence is ``unknown``; it is never promoted to human because it is not a watcher. Retries and
    replays share a command ID, and a parent intent fanned out to automated child admission, Stop,
    Resume or retries shares one ``parent_intent_id``, so each counts once.
    """
    by_command={}
    observed=False
    for r in rows:
        if r.get('actor_origin') is not None:
            observed=True
        if r['kind']!='human.intervention':
            continue
        command=r.get('command_id') or r['event_id']
        origin=r.get('actor_origin') or 'unknown'
        prior=by_command.get(command)
        # A command seen with conflicting origins stays unknown rather than choosing a winner.
        by_command[command]=(origin if prior is None or prior[0]==origin else 'unknown', r.get('parent_intent_id') or prior and prior[1] or command)
    by_origin={}
    for origin,_intent in by_command.values():
        by_origin[origin]=by_origin.get(origin,0)+1
    intents=sorted({intent for origin,intent in by_command.values() if origin=='human-authenticated'})
    return {'by_origin':by_origin,'intents':intents,'observed':observed}


# The one ordered pass over outcome events a consumer read makes. Its parsed records serve every receipt
# reader. It also reads the columns whose stored value can differ from the receipt's own field (the
# normalised time, the derived status, text-affinity copies); event_id, kind, linkage and vendor are
# validated receipt fields the collector stores verbatim in both places, so they come from the record.
OUTCOME_COLUMNS = ('native_session_id', 'outcome_id', 'at', 'status', 'project_id')
COLUMN = {name: index for index, name in enumerate(OUTCOME_COLUMNS)}
RECEIPT_QUERY = f"SELECT {', '.join(OUTCOME_COLUMNS)}, record_json FROM outcome_events WHERE outcome_id IS NOT NULL ORDER BY at,ledger_seq,event_id"
_READS = observatory._READS
read_scope = observatory.read_scope
read_memo = observatory.read_memo
_RECORD_BATCH = 4096


def _brace_delimited(text):
    stripped = text.strip()
    return stripped[:1] == '{' and stripped[-1:] == '}'


# A string drawn at random once per process: no stored record can hold it, by any spelling.
_RECORD_MARKER = secrets.token_hex(16)
_RECORD_SEPARATOR = f',\n"{_RECORD_MARKER}",\n'


def _all_brace_delimited(chunk):
    """``all(type(text) is str and _brace_delimited(text) for text in chunk)``.

    A text that already starts with ``{`` and ends with ``}`` is brace-delimited, since stripping removes
    neither brace, so a chunk of such strings is checked in bulk and any other chunk text by text.
    """
    if set(map(type, chunk)) == {str} and all(map(str.startswith, chunk, repeat('{'))) and all(map(str.endswith, chunk, repeat('}'))):
        return True
    return all(type(text) is str and _brace_delimited(text) for text in chunk)


def _batch_text(chunk):
    """``'[' + _RECORD_SEPARATOR.join(chunk) + ']'``, copying the chunk's texts once instead of three times."""
    parts = list(chunk)
    parts[0] = '[' + parts[0]
    parts[-1] = parts[-1] + ']'
    return _RECORD_SEPARATOR.join(parts)


def _parse_records(texts):
    """``json.loads`` of each stored record, decoded a batch at a time where that cannot differ.

    A batch decodes as one JSON array only when every record text is a string that, stripped, starts
    with ``{`` and ends with ``}``. Between two records the array holds the process's random marker,
    and it must decode to exactly object, marker, object, ..., object. No record can produce the marker,
    so every marker the array holds at its top level is one of the separators: each separator then lies
    outside every record and outside any string, and each record text is exactly one object that
    decodes alone to the same value. Anything else decodes one record at a time, raising as
    ``json.loads`` does.
    """
    records = []
    for start in range(0, len(texts), _RECORD_BATCH):
        chunk = texts[start:start + _RECORD_BATCH]
        parsed = None
        if _all_brace_delimited(chunk):
            try:
                parsed = json.loads(_batch_text(chunk))
            except (ValueError, RecursionError):
                parsed = None
        if (parsed is None or len(parsed) != 2 * len(chunk) - 1 or parsed[1::2] != [_RECORD_MARKER] * (len(chunk) - 1)
                or set(map(type, parsed[0::2])) != {dict}):
            records.extend([json.loads(text) for text in chunk])
        else:
            records.extend(parsed[0::2])
    return records


def _read_outcome_records(connection):
    """The ordered pass, fetched and decoded a batch at a time so the stored texts of one batch are freed before the next.

    Each fetched batch is exactly one decoding batch of ``_parse_records``: the same rows, decoded the same way.
    """
    cursor = connection.cursor()
    cursor.row_factory = None
    cursor.execute(RECEIPT_QUERY)
    records = []
    while rows := cursor.fetchmany(_RECORD_BATCH):
        records.extend(zip(map(itemgetter(slice(None, -1)), rows), _parse_records(list(map(itemgetter(-1), rows)))))
    return records


def _outcome_records(connection):
    """(OUTCOME_COLUMNS values, parsed record) for each receipt with an outcome, in ledger order."""
    return read_memo(connection, 'outcome_records', lambda: _read_outcome_records(connection))


def _bound_records(connection):
    """The receipts whose stored vendor and native session columns are both set, in ledger order."""
    native = COLUMN['native_session_id']
    return read_memo(connection, 'bound_records', lambda: [(row, r) for row, r in _outcome_records(connection)
                                                           if row[native] is not None and r.get('vendor') is not None])


def _receipts(connection):
    return read_memo(connection, 'receipts', lambda: _read_receipts(connection))


def _read_receipts(connection):
    by_outcome=defaultdict(list)
    native_owners=defaultdict(set)
    for _row, r in _outcome_records(connection):
        oid=r['outcome_id']
        by_outcome[oid].append(r)
        if r.get('native_session_id') and r.get('vendor'):
            native_owners[(r['vendor'],r['native_session_id'])].add(oid)
    return by_outcome, native_owners


def performance_rows(connection, as_of=None):
    """One sanitized classification per existing outcome, traceable to the task owner."""
    as_of = as_of or dt.datetime.now(dt.timezone.utc)
    return read_memo(connection, ('outcome_performance', as_of),
                     lambda: _performance_rows(connection, as_of))


def owner_evidence(connection, as_of):
    """The read's owner task and OA Run delivery evidence at as_of, memoized: shared by the AT05 projection and AT14."""
    return read_memo(connection, ('owner_outcomes', as_of), lambda: execution_timing.owner_outcomes(connection, as_of))


def _performance_rows(connection, as_of):
    evidence = owner_evidence(connection, as_of)
    by_outcome = _receipts(connection)[0]
    measured = {}
    for oid, rows in by_outcome.items():
        fact = _performance_fact(oid, rows, lambda key: evidence.get(key, {}), by_outcome, as_of)
        if fact is not None:
            measured[oid] = fact
    return measured


def _performance_fact(oid, rows, evidence, by_outcome, as_of):
    """One outcome's classification from its receipts and owner ``evidence(key)``, both as they stood at ``as_of``."""
    observed = [(at, r) for r in rows if (at := _performance_receipt_at(r, as_of)) is not None]
    if not observed:
        return None
    producers = {r['producer'] for _, r in observed}
    owner = next(iter(producers)) if len(producers) == 1 else None
    task = evidence((owner, oid))
    start, end = task.get('start'), task.get('end')
    reason = task.get('issue')
    status = 'unknown'
    if not task:
        reason = 'missing_delivery_link' if owner else 'conflicting_delivery_link'
    elif reason is None:
        if start is None or end is None:
            status, reason = 'incomplete', 'missing_boundary'
        elif task['state'] == 'stopped':
            status, reason = 'incomplete', 'stopped'
        else:
            status = 'delivered' if task['state'] == 'verified' else 'failed'
    repairs = {r['repair_of'] for _, r in observed if r.get('repair_of') and r.get('linkage') == 'exact'}
    repair_gap = False
    if status == 'delivered' and repairs:
        for target in repairs - {oid}:
            prior = evidence((owner, target))
            if (prior.get('state') == 'failed' and not prior['issue']
                    and prior['start'] is not None and prior['end'] <= start
                    and {r['producer'] for r in by_outcome.get(target, ()) if _performance_receipt_at(r, as_of)} == {owner}):
                status = 'repaired'
                break
        repair_gap = status != 'repaired'
    anchor = (end or start) if status != 'unknown' else None
    return {
        'status': status, 'reason': reason, 'date': (anchor or max(at for at, _ in observed)).date().isoformat(),
        'attempts': task.get('attempts'), 'failed_attempts': task.get('failed_attempts'), 'repair_gap': repair_gap,
    }


def _performance_receipt_at(row, as_of):
    if row['kind'] == 'review.recorded':
        return None
    at = usage.parse_timestamp(row['at'])
    return at if at is not None and at <= as_of else None


def _performance_project(rows, as_of):
    projects = {r['project_id'] for r in rows if r.get('project_id') and _performance_receipt_at(r, as_of)}
    return next(iter(projects)) if len(projects) == 1 else None


def performance_summary(rows):
    """Aggregate machine classifications. Repaired delivery is part of verified delivery."""
    rows = [row for row in rows if row is not None]
    states = Counter(row['status'] for row in rows)
    attempts = [row['attempts'] for row in rows if row['attempts'] is not None]
    failures = [row['failed_attempts'] for row in rows if row['failed_attempts'] is not None]
    return {
        'status': 'observed' if rows else 'not-observed', 'outcomes': len(rows),
        'verified_delivered': states['delivered'] + states['repaired'],
        'incomplete': states['incomplete'], 'failed': states['failed'], 'repaired': states['repaired'],
        'unknown': states['unknown'], 'attempts': sum(attempts) if attempts else None,
        'attempts_observed': len(attempts), 'failed_attempts': sum(failures) if failures else None,
        'failed_attempts_observed': len(failures),
        'gaps': dict(sorted(Counter(row['reason'] for row in rows if row['reason']).items())),
        'unverified_repairs': sum(row['repair_gap'] for row in rows),
    }


def quality_view(connection, *, project_id=None, days=None, now=None):
    """One receipt-backed row per outcome, plus compact comparable-class totals.

No scan, provider call, prompt body or source path is returned. The receipt
range bounds elapsed/wait evidence; it is not a human-attention measurement.
"""
    now = now or dt.datetime.now(dt.timezone.utc)
    legacy = _quality(_selected_items(_all_outcome_items(connection), project_id=project_id, days=days, now=now),
                      split=_request_split(connection, now))
    facts = performance_rows(connection, now)
    from_day = (now.astimezone(dt.timezone.utc).date() - dt.timedelta(days=days - 1)).isoformat() if days else None
    active = []
    for oid, rows in _receipts(connection)[0].items():
        fact = facts.get(oid)
        if fact is None or (from_day is not None and fact['date'] < from_day):
            continue
        if not project_id or _performance_project(rows, now) == project_id:
            active.append({'outcome_id': oid, **fact})
    for row in legacy['outcomes']:
        row['performance'] = facts.get(row['outcome_id'])
    active.sort(key=lambda row: (row['date'], row['outcome_id']), reverse=True)
    return {**legacy, 'performance': performance_summary(active), 'performance_outcomes': active[:100]}


def _all_outcome_items(connection):
    """Every outcome's item, built once per read; readers that add fields copy an item first."""
    return _outcome_walk(connection)[0]


def _run_facts(connection):
    """Each outcome's (attempt ids, session bindings, repaired outcome, sorted bound native sessions)."""
    return _outcome_walk(connection)[1]


def _outcome_walk(connection):
    return read_memo(connection, 'outcome_walk', lambda: _read_outcome_walk(connection))


def _read_outcome_walk(connection):
    facts = {}
    return _outcome_items(connection, *_receipts(connection), facts=facts), facts


def _selected_items(items, *, project_id=None, days=None, now=None):
    """The items ``_outcome_items`` keeps for a project and days filter; the filter reads only the receipts."""
    if not project_id and not days:
        return items
    import datetime as dt
    selected = []
    for item in items:
        if project_id and project_id!=item['project_id']:
            continue
        if days:
            last=usage.parse_timestamp(item['last_at'])
            if last and last < (now or dt.datetime.now(dt.timezone.utc))-dt.timedelta(days=int(days)):
                continue
        selected.append(item)
    return selected


def _outcome_items(connection, by_outcome, native_owners, *, project_id=None, days=None, now=None, facts=None):
    items=[]
    for oid, rows in by_outcome.items():
        project=next((r.get('project_id') for r in rows if r.get('project_id')),None)
        if project_id and project_id!=project:
            continue
        # A days filter selects whole outcomes by last observation, just as the
        # existing consumer selects whole provider sessions by last observation.
        if days:
            import datetime as dt
            last=usage.parse_timestamp(rows[-1]['at'])
            if last and last < (now or dt.datetime.now(dt.timezone.utc))-dt.timedelta(days=int(days)):
                continue
        # One walk over the outcome's receipts gathers what each field below reads, in receipt order.
        environments, policies, models, efforts = set(), set(), set(), set()
        workflow=None
        review={}
        tool={}
        pairs=set()
        measurement=None
        delivered=False
        feedback, repairs, commands = set(), set(), set()
        wait_rows, intervention_rows, origin_observed = [], [], False
        attempt_ids, bindings, repair_of = set(), set(), None
        for r in rows:
            get=r.get
            kind=r['kind']
            if get('environment') is not None:
                environments.add(r['environment'])
            if get('policy_revision') is not None:
                policies.add(r['policy_revision'])
            if get('model') is not None:
                models.add(r['model'])
            if get('effort') is not None:
                efforts.add(r['effort'])
            if get('workflow_identity') is not None:
                workflow=r['workflow_identity']
            if get('vendor') and get('native_session_id'):
                pairs.add((r['vendor'],r['native_session_id']))
            if measurement is None and (get('measurement_version') == 2 or kind in ('review.recorded','feedback.recorded','human.intervention','tool.observed')):
                measurement=r
            if get('repair_of'):
                repairs.add(r['repair_of'])
                if repair_of is None:
                    repair_of=r['repair_of']
            if get('attempt_id'):
                attempt_ids.add(r['attempt_id'])
            if get('actor_origin') is not None:
                origin_observed=True
            if kind=='tool.observed':
                if get('tool_call_digest'):
                    tool[r['tool_call_digest']]=get('tool_status')
            elif kind=='review.recorded':
                review=r
            elif kind=='outcome.disposition':
                delivered=delivered or get('disposition')=='satisfied'
                wait_rows.append(r)
            elif kind=='feedback.recorded':
                feedback.add(get('feedback_id') or r['event_id'])
            elif kind=='human.intervention':
                commands.add(get('command_id') or r['event_id'])
                intervention_rows.append(r)
            elif kind in ('question.opened','question.answered'):
                wait_rows.append(r)
            elif kind=='session.bound':
                bindings.add(r['event_id'])
        if facts is not None:
            facts[oid]=(len(attempt_ids), len(bindings), repair_of, sorted(pairs))
        comparable=lambda values: next(iter(values)) if len(values) == 1 else 'mixed' if values else None
        shared=any(len(native_owners[p])>1 for p in pairs)
        sessions=[]
        if not shared:
            for vendor,sid in pairs:
                s=observatory.session_row(connection,vendor,sid,'vendor,tokens_json,cost_usd,unpriced_tokens')
                if s:
                    sessions.append(s)
        complete=bool(pairs) and not shared and len(sessions)==len(pairs)
        # Only question and disposition receipts open or close a wait; only interventions name a command.
        waiting,open_waits=_waiting(wait_rows)
        origins={**_intervention_origins(intervention_rows), 'observed': origin_observed}
        item={'measurement_since':measurement['at'] if measurement else None, 'measurement_complete':bool(measurement and measurement['kind']=='outcome.started'), 'outcome_id':oid,'project_id':project,'outcome_kind':rows[0].get('outcome_kind'),
            'environment':comparable(environments), 'workflow_identity':workflow,'policy_revision':comparable(policies),
            'model':comparable(models),'effort':comparable(efforts),'first_at':rows[0]['at'],'last_at':rows[-1]['at'],
            'delivered':delivered,
            'verdict':review.get('verdict'),'acceptance_basis':review.get('acceptance_basis'),
            'feedback_count':len(feedback) if measurement else None,
            'repairs':len(repairs) if measurement else None,
            'human_interventions':len(commands) if measurement else None,
            'interventions_by_origin':origins['by_origin'] if measurement else None,
            'authenticated_human_intents':len(origins['intents']) if measurement and origins['observed'] else None,
            '_human_intents':origins['intents'],
            'tool_calls':len(tool) if tool else None,'tool_failures':sum(s=='failed' for s in tool.values()) if tool and all(s in ('failed','succeeded') for s in tool.values()) else None,
            'elapsed_seconds':_seconds(rows[0]['at'],rows[-1]['at']),'closed_waiting_seconds':waiting,'open_waits':open_waits,
            'usage_attribution':'shared-session' if shared else 'exact-exclusive-session' if complete else 'incomplete',
            'usage_sessions_observed':len(sessions),'usage_sessions_bound':len(pairs),
            'tokens':sum(usage.token_total(s['vendor'], observatory.vendor_classes(s['vendor'], json.loads(s['tokens_json']))) for s in sessions) if complete else None,
            'api_equivalent_cost_usd':round(sum(s['cost_usd'] for s in sessions),6) if complete else None,
            'unpriced_tokens':sum(s['unpriced_tokens'] for s in sessions) if complete else None}
        items.append(item)
    return items


def _quality(items, split=None):
    grouped={}
    members=defaultdict(list)
    for i in items:
        key=(i['outcome_kind'],i['workflow_identity'],i['model'],i['policy_revision'],i['environment'])
        members[key].append(i)
        g=grouped.setdefault(key,{'outcome_kind':key[0],'workflow_identity':key[1],'model':key[2],'policy_revision':key[3], 'environment':key[4],
            'outcomes':0,'delivered':0,'human_accepted':0,'needs_changes':0,'unclassified_reviews':0,'feedback':None,'repairs':None,'human_interventions':None,'measurement_outcomes_observed':0,
            'tokens':None,'api_equivalent_cost_usd':None,'usage_outcomes_observed':0,'unpriced_tokens':None,'tool_calls':None,'tool_failures':None,'tool_outcomes_observed':0,'elapsed_seconds':0,'closed_waiting_seconds':None,'open_waits':0})
        g['outcomes']+=1;g['delivered']+=int(i['delivered'])
        g['human_accepted']+=int(i['delivered'] and i['verdict']=='accepted' and i['acceptance_basis']=='human')
        g['needs_changes']+=int(i['verdict']=='needs-changes')
        g['unclassified_reviews']+=int(i['acceptance_basis']=='review-recorded' and i['verdict'] is None)
        for target,source in [('elapsed_seconds','elapsed_seconds'),('open_waits','open_waits')]:
            g[target]+=i[source] or 0
        for target, source in [('feedback','feedback_count'),('repairs','repairs')]:
            if i[source] is not None:
                g[target]=(g[target] or 0)+i[source]
        for key2 in ('tokens','api_equivalent_cost_usd','unpriced_tokens','tool_calls','tool_failures','closed_waiting_seconds'):
            if i[key2] is not None:
                g[key2]=(g[key2] or 0)+i[key2]
        if i['human_interventions'] is not None:
            g['human_interventions']=(g['human_interventions'] or 0)+i['human_interventions']
            g['measurement_outcomes_observed']+=1
        if i.get('interventions_by_origin'):
            for origin,count in i['interventions_by_origin'].items():
                g.setdefault('interventions_by_origin',{})[origin]=g.setdefault('interventions_by_origin',{}).get(origin,0)+count
        if i.get('authenticated_human_intents') is not None:
            g.setdefault('_human_intents',set()).update(i['_human_intents'])
            g['origin_outcomes_observed']=g.get('origin_outcomes_observed',0)+1
        g['usage_outcomes_observed']+=int(i['api_equivalent_cost_usd'] is not None)
        g['tool_outcomes_observed']+=int(i['tool_calls'] is not None)
    for key, g in grouped.items():
        # One parent intent fanned out across several outcomes of a group is still one human intent.
        intents=g.pop('_human_intents',None)
        g['authenticated_human_intents']=len(intents) if intents is not None else None
        g.setdefault('interventions_by_origin',None)
        g.setdefault('origin_outcomes_observed',0)
        if split is not None:
            g['requests']=_request_counts(members[key], split)
    view={'status':'current' if items else 'not-observed','groups':list(grouped.values()),'outcomes':[{k:v for k,v in i.items() if not k.startswith('_')} for i in items[-100:]],'outcomes_total':len(items),
        'basis':'Whole outcomes by last receipt; groups match work kind, workflow, actual model and policy revision. Cost includes only exclusive fully observed session joins; missing/shared attribution is unknown. Waiting counts closed recorded intervals only. Receipt span is elapsed time, not human attention.'}
    if split is not None:
        view['request_split_basis']=REQUEST_SPLIT_BASIS
    return view


# AT15: OA outcomes split by recorded request (AT02 lineage), with the workflow kind OA declared. Never inferred.
REQUEST_SPLIT_BASIS = ('requests: each outcome by AT02 request lineage at the read\'s as_of. with_request: it belongs to a recorded '
                       'original request; without_request: AT02 reports no_request_link or linked_outcome_without_request. '
                       'by_workflow_kind is the workflow_kind OA declared on the outcome\'s receipts (one value), multiple, or not_declared. '
                       'unresolved: AT02 reports contradictory_request, unresolved_link or cyclic_link, the outcome id is held by more '
                       'than one producer, or no receipt exists at as_of.')


def _request_split(connection, as_of):
    """AT15: outcome id -> (with_request or without_request, declared workflow kind) from this read's AT02 lineage at ``as_of``.

    Memoized per cutoff over the shared receipt pass, so it adds no store query.
    Missing associations caused by a lineage gap or overlapping producers count as unresolved.
    """
    def build():
        found, decided = lineage(connection, as_of)
        owners = defaultdict(list)
        for key in found:
            owners[key[1]].append(key)
        split = {}
        for oid, keys in owners.items():
            if len(keys) != 1:
                continue
            request, reason = decided[keys[0]]
            if request is None and reason not in ('no_request_link', 'linked_outcome_without_request'):
                continue
            kinds = found[keys[0]]['workflow_kinds']
            kind = next(iter(kinds)) if len(kinds) == 1 else WORKFLOW_MULTIPLE if kinds else 'not_declared'
            split[oid] = ('with_request' if request is not None else 'without_request', kind)
        return split
    return read_memo(connection, ('request_split', as_of), build)


def _request_counts(items, split):
    """The AT15 request split of ``items``: totals and declared workflow kinds with and without a recorded request."""
    counts = {'with_request': Counter(), 'without_request': Counter()}
    unresolved = 0
    for item in items:
        entry = split.get(item['outcome_id'])
        if entry is None:
            unresolved += 1
        else:
            counts[entry[0]][entry[1]] += 1
    return {**{bucket: {'total': sum(counter.values()), 'by_workflow_kind': dict(sorted(counter.items()))}
               for bucket, counter in counts.items()}, 'unresolved': unresolved}


def _origin_sum(items):
    """The items' existing interventions_by_origin summed: operator commands by sender. Null when no item measured commands."""
    measured = [i['interventions_by_origin'] for i in items if i.get('interventions_by_origin') is not None]
    if not measured:
        return None
    total = Counter()
    for by_origin in measured:
        total.update(by_origin)
    return dict(sorted(total.items()))


# --------------------------------------------------------------------------- OA-USAGE-002
# One accounting path for workspace, project, repository, task and run usage. The
# first-party consumer owns the reporting map (which canonical Project and which
# declared repository belong to which workspace); every quantity is measured here.

REPORTING_INTERFACE = 'workspace-reporting-v1'
DETAIL_LIMIT = 100
BUCKET_BASIS = {'ad-hoc': 'unregistered-directories', 'remote': 'remote-sources', 'unattributed': 'imported-without-repository'}
SHARE_DENOMINATORS = {
    'token_share': 'measured tokens in the selected period, Shared/Unassigned included',
    'dollar_share': 'priced API-equivalent dollars in the selected period; unpriced tokens and dollars not split at this scope are excluded',
}
ACCOUNTING_METRICS = {'tokens': 'workspace_accounting_tokens', 'allocation': 'run_usage_allocation', 'token_share': 'contribution_share', 'dollar_share': 'contribution_share',
                      'performance': 'outcome_verified_delivery',
                      'acceptance_rate': 'review_acceptance_rate', 'tokens_per_delivered': 'cohort_tokens_per_delivered_outcome', 'human_accepted': 'successor_human_acceptance',
                      'repairs': 'successor_effort_and_repairs', 'run_wait_seconds': 'successor_effort_and_repairs'}
ACCOUNTING_BASIS = ('A workspace total is the union of its attributed measurements: exact run portions and whole exclusive sessions follow the run\'s '
    'recorded Project; other repository usage follows the repository\'s single workspace. Usage whose owners disagree or are unknown stays in '
    'Shared/Unassigned, so groups plus Shared/Unassigned equal the measured total. Repository and task rows overlap the workspace total and are '
    'never added to it. Unobserved activity is a coverage gap, not an amount. Dollars are never split by token share.')


def _reporting(value):
    if not isinstance(value, dict) or value.get('interface') != REPORTING_INTERFACE:
        return None
    text = lambda v: isinstance(v, str) and bool(v.strip())
    repositories = []
    for entry in value.get('repositories') or []:
        if isinstance(entry, dict) and text(entry.get('key')):
            repositories.append({'key': entry['key'], 'groups': sorted({g for g in entry.get('groups') or [] if text(g)}),
                                 'checkouts': [c for c in entry.get('checkouts') or [] if text(c)]})
    projects = {k: v for k, v in (value.get('projects') or {}).items() if text(k) and text(v)} if isinstance(value.get('projects'), dict) else {}
    return {'repositories': repositories, 'projects': projects, 'unclaimed': value.get('unclaimed') == 'own-group'}


def _receipt_count(value):
    """A receipt usage counter: a non-negative int that is not a bool; anything else is None."""
    return value if isinstance(value, int) and not isinstance(value, bool) and value >= 0 else None


def _receipt_tokens(vendor, value):
    if not isinstance(value, dict):
        return None
    get = value.get
    inputs, outputs = _receipt_count(get('input_tokens')), _receipt_count(get('output_tokens'))
    if inputs is None or outputs is None:
        return None
    if vendor != 'anthropic':
        return inputs + outputs
    return inputs + (_receipt_count(get('cache_creation_input_tokens')) or 0) + (_receipt_count(get('cache_read_input_tokens')) or 0) + outputs


def _portions(vendor, record):
    """Exact per-run usage inside one native session, from explicit receipt boundaries only."""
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
        total = _receipt_tokens(vendor, r.get('usage'))
        if total is None:
            status = 'partial'
            continue
        if scope == 'turn':
            portion = total
        elif previous is None:
            previous = total
            # Only a session this runtime started has a known zero baseline.
            if not (first_bound and first_bound[1] is False and first_bound[0] <= r['at']):
                status = 'partial'
                continue
            portion = total
        elif total >= previous:
            portion, previous = total - previous, total
        else:
            status, previous = 'partial', total  # counter reset: the interval is unknown, never zero
            continue
        stamp = usage.parse_timestamp(r['at'])
        by_outcome[r['outcome_id']] += portion
        dated.append((stamp.date().isoformat() if stamp else None, r['outcome_id'], portion))
    return {'status': status, 'by_outcome': dict(by_outcome), 'dated': dated, 'basis': 'exact-turn' if scope == 'turn' else 'exact-interval'}


class ManagedMap(dict):
    """Managed sessions keyed by (vendor, session_id); ``row_reads`` counts sessions read from raw rows.

    ``classes`` keeps each observed session's vendor token classes from the same stored row, apart from the
    items, so readers that need classes (AT07) never look a session up again and the items stay unchanged.
    """
    row_reads = 0

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.classes = {}


class ManagedSessions:
    """The managed-session map built at most once per read and shared by every reader of that read."""

    def __init__(self, connection):
        self.connection = connection
        self.value = None

    def get(self):
        if self.value is None:
            self.value = _managed_sessions(self.connection)
        return self.value

    @property
    def row_reads(self):
        return 0 if self.value is None else self.value.row_reads


def _rollup_usage(connection):
    """Per-day usage of each managed session whose collector rollup is built and not marked stale."""
    if not observatory.has_managed_rollup(connection):
        return {}
    usable = {(row[0], row[1]): [] for row in connection.execute('SELECT vendor, session_id FROM managed_usage_sessions WHERE stale=0')}
    cursor = connection.cursor()
    cursor.row_factory = None
    keys = ('day', 'events', 'latest', *observatory.TOKEN_COLUMNS)
    for row in cursor.execute(f"SELECT vendor, session_id, day_utc, events, latest_timestamp_utc, {', '.join(observatory.TOKEN_COLUMNS)} FROM managed_usage_days"):
        days = usable.get((row[0], row[1]))
        if days is not None:
            days.append(dict(zip(keys, row[2:])))
    return usable


def _session_classes(session):
    total = {key: 0 for key in observatory.TOKEN_COLUMNS}
    for day in session['_usage_days']:
        observatory.add_classes(total, day)
    return observatory.vendor_classes(session['vendor'], total)


def _session_latest(session):
    return str(max((day['latest'] for day in session['_usage_days']), default=''))


def _managed_sessions(connection):
    sessions = {}
    for _row, r in _bound_records(connection):
        key = (r['vendor'], r['native_session_id'])
        s = sessions.get(key)
        if s is None:
            s = sessions[key] = {'outcomes': {}, 'usage': [], 'bound': []}
        if r.get('project_id') or r['outcome_id'] not in s['outcomes']:
            s['outcomes'][r['outcome_id']] = r.get('project_id') or s['outcomes'].get(r['outcome_id'])
        if r['kind'] == 'usage.observed':
            s['usage'].append(r)
        elif r['kind'] == 'session.bound':
            s['bound'].append((r['at'], r.get('adopted')))
    out = ManagedMap()
    rollup = _rollup_usage(connection) if sessions else {}
    for (vendor, sid), s in sessions.items():
        stored = observatory.session_row(connection, vendor, sid)
        item = {'vendor': vendor, 'session_id': sid, 'outcomes': s['outcomes'], 'status': 'observed' if stored else 'not-observed', 'repository': None, 'registry_id': None,
                'tokens': None, 'api_equivalent_cost_usd': None, 'unpriced_tokens': None, 'allocation': 'unknown', 'portions': [], 'shared_tokens': None, 'unallocated_tokens': None, '_usage_days': []}
        if stored:
            # The collector's per-day rollup when current; otherwise the session's own rows, as before.
            days = rollup.get((vendor, sid))
            if days is None:
                days = observatory.managed_usage_days(connection.execute(observatory.MANAGED_ROWS_QUERY, (vendor, sid)))
                out.row_reads += 1
            item['_usage_days'] = days
            classes = observatory.vendor_classes(vendor, json.loads(stored['tokens_json']))
            out.classes[(vendor, sid)] = classes
            item.update(repository=stored['public_label'] or stored['project_code'], registry_id=stored['project_id'], api_equivalent_cost_usd=float(stored['cost_usd']), unpriced_tokens=int(stored['unpriced_tokens']),
                        tokens=usage.token_total(vendor, classes))
        split = _portions(vendor, s)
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


def _union_portions(vendor, records, selected, started_at=None, finished_at=None):
    """Union explicit usage units, including parent/child copies of one native turn.

    This stricter phase helper leaves the existing workspace accounting unchanged.
    A conflicting unit, counter reset or shared ownership stays qualified partial.
    """
    rows = [r for r in records if r['kind'] == 'usage.observed']
    scopes = {r.get('usage_scope') for r in rows}
    if len(scopes) != 1 or not scopes <= {'turn', 'cumulative'}:
        return None
    scope = scopes.pop()
    units, partial = {}, False
    for r in rows:
        key = r.get('native_turn_id') or r['event_id']
        total = _receipt_tokens(vendor, r.get('usage'))
        unit = units.setdefault(key, {'row': r, 'owners': set(), 'total': total, 'conflict': False})
        unit['owners'].add(r['outcome_id'])
        if unit['total'] != total or unit['row'].get('model') != r.get('model'):
            unit['conflict'] = True
        if r.get('linkage') != 'exact':
            unit['conflict'] = True
    bound = next((r for r in records if r['kind'] == 'session.bound'), None)
    zero_baseline = bool(bound and bound.get('adopted') is False)
    previous, previous_at, count, found = None, None, 0, False
    start, end = usage.parse_timestamp(started_at), usage.parse_timestamp(finished_at)
    used, models, efforts = set(), set(), set()
    for key, unit in sorted(units.items(), key=lambda pair: (pair[1]['row']['at'], pair[0])):
        r, total = unit['row'], unit['total']
        stamp = usage.parse_timestamp(r['at'])
        ours = bool(unit['owners'] & selected) and (start is None or stamp >= start) and (end is None or stamp <= end)
        if total is None or unit['conflict']:
            partial = True
            if scope == 'cumulative':
                previous = None
                previous_at = None
                zero_baseline = False
            continue
        if scope == 'turn':
            portion = total
        elif previous is None:
            portion = total if zero_baseline and bound['at'] <= r['at'] and (start is None or usage.parse_timestamp(bound['at']) >= start) else None
            previous = total
            previous_at = stamp
            if portion is None:
                partial = True
                continue
        elif total >= previous:
            portion, previous = total - previous, total
            if ours and start is not None and previous_at < start:
                partial = True
                previous_at = stamp
                continue
            previous_at = stamp
        else:
            partial, previous = True, total
            previous_at = stamp
            continue
        if not ours:
            continue
        if not unit['owners'] <= selected:
            partial = True
            continue
        found = True
        count += portion
        used.add(hashlib.sha256(f"{vendor}:{r['native_session_id']}:{scope}:{key}".encode()).hexdigest())
        models.add(r.get('model'))
        if r.get('effort') is not None:
            efforts.add(usage.safe_identifier(r.get('effort'), 'unknown'))
    return {'tokens': count if found else None, 'partial': partial, 'units': used, 'models': models, 'efforts': efforts}


def _session_identities(connection, vendor, sid):
    """The (account, environment) identities of one session's usage sources: one statement per session within a read."""
    return read_memo(connection, ('session_identities', vendor, sid), lambda: {(r['account_id'], r['environment']) for r in connection.execute(
        "SELECT DISTINCT i.account_id,i.environment FROM usage_observations u JOIN source_files f ON f.file_id=u.file_id LEFT JOIN source_identities i ON i.source_key='local:'||f.root_id WHERE u.vendor=? AND u.session_id=?", (vendor, sid))})


def _receipts_at(connection, as_of):
    """The read's (by_outcome, native_owners) keeping only receipts timed at or before ``as_of``; memoized per cutoff.

    A receipt timed after the cutoff, however early it is ingested, never adds an owner, a session or usage at that cutoff.
    """
    def build():
        by_outcome, native_owners = {}, defaultdict(set)
        for oid, rows in _receipts(connection)[0].items():
            kept = [r for r in rows if (at := usage.parse_timestamp(r.get('at'))) is not None and at <= as_of]
            if not kept:
                continue
            by_outcome[oid] = kept
            for r in kept:
                if r.get('native_session_id') and r.get('vendor'):
                    native_owners[(r['vendor'], r['native_session_id'])].add(oid)
        return by_outcome, native_owners
    return read_memo(connection, ('receipts_at', as_of), build)


def _sessions_at(connection, sessions, receipts, as_of):
    """``sessions`` whose owner sets keep only outcomes bound by receipts visible at ``as_of`` (``receipts`` is ``_receipts_at``)."""
    def build():
        owners = receipts[1]
        out = ManagedMap()
        out.classes = getattr(sessions, 'classes', {})
        out.source = sessions  # keeps the keyed object alive for the read, so its id cannot be reused
        for key, s in sessions.items():
            bound = owners.get(key, set())
            out[key] = {**s, 'outcomes': {oid: project for oid, project in s['outcomes'].items() if oid in bound}}
        return out
    memo = read_memo(connection, ('sessions_at', as_of, id(sessions)), build)
    return memo if memo.source is sessions else build()


def phase_usage_union(connection, outcome_ids, *, started_at=None, finished_at=None, managed=None, receipts=None, bounds=None):
    """Private union of attributed phase consumption; never sum run/session totals.

    Exact whole sessions retain their existing price and token semantics. Explicit
    portions retain tokens only. Unknown amounts, accounts and unallocated remainders
    stay separate. Bounds prevent lifetime session usage from absorbing earlier work.
    ``bounds`` ({outcome_id: (start, end)} instants) further limits a whole session to the
    span its selected owners cover, so one request's later usage never joins its pool.
    """
    selected = set(outcome_ids)
    by_outcome, _ = receipts if receipts is not None else _receipts(connection)
    sessions = managed if managed is not None else _managed_sessions(connection)
    observed = selected & set(by_outcome)
    reasons = set()
    if observed != selected:
        reasons.add('outcomes_not_observed')
    pairs = {(r['vendor'], r['native_session_id']) for oid in observed for r in by_outcome[oid]
             if r.get('vendor') in ('anthropic', 'openai') and r.get('native_session_id')}
    unbound = [oid for oid in observed if not any(r.get('native_session_id') and r.get('vendor') in ('anthropic', 'openai') for r in by_outcome[oid])]
    if unbound or not pairs:
        reasons.add('usage_not_bound')
    all_rows = {}
    for rows in by_outcome.values():
        for r in rows:
            if r.get('native_session_id') and r.get('vendor'):
                all_rows.setdefault((r['vendor'], r['native_session_id']), []).append(r)
    identity_table = observatory.has_table(connection, 'source_identities')
    components = {}
    for vendor, sid in sorted(pairs):
        s = sessions.get((vendor, sid)) or {}
        identities = _session_identities(connection, vendor, sid) if identity_table else set()
        account, environment = next(iter(identities)) if len(identities) == 1 else (None, None)
        key = vendor, account, environment
        c = components.setdefault(key, {'vendor': vendor, 'account_id': account, 'environment': environment,
            'tokens': None, 'api_equivalent_cost_usd': 0.0, 'unpriced_tokens': 0,
            'models': set(), 'efforts': set(), 'evidence_units': set(), 'sessions_bound': 0, 'sessions_observed': 0,
            'evidence_sessions': {},
            'shared_session_tokens': 0, 'unallocated_session_tokens': 0, 'status': 'exact', 'pricing': 'whole-session'})
        c['sessions_bound'] += 1
        if len(identities) > 1:
            reasons.add('account_identity_conflict')
            c['status'] = 'partial'
        if s.get('status') != 'observed':
            reasons.add('sessions_not_observed')
            c['status'], c['pricing'] = 'partial', 'unknown'
            c['api_equivalent_cost_usd'], c['unpriced_tokens'] = None, None
            continue
        c['sessions_observed'] += 1
        records = sorted(all_rows.get((vendor, sid), []), key=lambda r: (r['at'], r.get('ledger_seq') or 0, r['event_id']))
        split = _union_portions(vendor, records, selected, started_at, finished_at) if any(r['kind'] == 'usage.observed' for r in records) else None
        exact_links = all(r.get('linkage') == 'exact' for r in records if r['outcome_id'] in selected and r.get('native_session_id'))
        if split is not None:
            amount = split['tokens']
            if amount is not None and amount > s['tokens']:
                amount = None
                split['partial'] = True
                reasons.add('portions_exceed_session')
            if split['partial'] or amount is None or not exact_links:
                c['status'] = 'partial'
                reasons.add('partial_usage')
            if amount is not None:
                c['tokens'] = (c['tokens'] or 0) + amount
                c['unallocated_session_tokens' if split['partial'] else 'shared_session_tokens'] += s['tokens'] - amount
            c['models'].update(split['models'])
            c['efforts'].update(split['efforts'])
            c['evidence_units'].update(split['units'])
            c['evidence_sessions'][hashlib.sha256(f'{vendor}:{sid}'.encode()).hexdigest()] = sorted(split['units'])
            c['pricing'] = 'not-split'
            c['api_equivalent_cost_usd'], c['unpriced_tokens'] = None, None
            continue
        # No trustworthy explicit split: only a fully contained whole session whose
        # complete set of owners is selected can contribute a whole-session amount.
        stored = observatory.session_row(connection, vendor, sid, 'first_ts,last_ts,models_json')
        lo, hi = usage.parse_timestamp(stored['first_ts']), usage.parse_timestamp(stored['last_ts'])
        start, end = usage.parse_timestamp(started_at), usage.parse_timestamp(finished_at)
        bounded = (started_at is None or (lo is not None and start is not None and lo >= start)) and (finished_at is None or (hi is not None and end is not None and hi <= end))
        if bounds is not None:
            spans = [bounds[oid] for oid in s['outcomes'] if oid in bounds]
            bounded = bounded and bool(spans) and lo is not None and hi is not None and \
                lo >= min(low for low, _high in spans) and hi <= max(high for _low, high in spans)
        if not any(r['kind'] == 'usage.observed' for r in records) and set(s['outcomes']) <= selected and exact_links and bounded:
            c['tokens'] = (c['tokens'] or 0) + s['tokens']
            if c['api_equivalent_cost_usd'] is not None:
                c['api_equivalent_cost_usd'] += s['api_equivalent_cost_usd']
                c['unpriced_tokens'] += s['unpriced_tokens']
            c['models'].update(json.loads(stored['models_json']))
            c['efforts'].update(usage.safe_identifier(r.get('effort'), 'unknown') for r in records if r['outcome_id'] in selected and r.get('effort') is not None)
            c['evidence_units'].add(hashlib.sha256(f'{vendor}:{sid}:whole'.encode()).hexdigest())
            c['evidence_sessions'][hashlib.sha256(f'{vendor}:{sid}'.encode()).hexdigest()] = 'whole'
        else:
            reasons.add('shared_or_unbounded_session')
            c['status'], c['pricing'] = 'partial', 'unknown'
            c['unallocated_session_tokens'] += s['tokens']
            c['api_equivalent_cost_usd'], c['unpriced_tokens'] = None, None
    output = []
    for key in sorted(components, key=lambda key: tuple(str(x or '') for x in key)):
        c = components[key]
        c['models'] = sorted(c['models'], key=lambda x: str(x or ''))
        c['efforts'] = sorted(c['efforts'], key=lambda x: str(x or ''))
        c['evidence_units'] = sorted(c['evidence_units'])
        if c['api_equivalent_cost_usd'] is not None:
            c['api_equivalent_cost_usd'] = round(c['api_equivalent_cost_usd'], 6)
        output.append(c)
    return {'status': 'exact' if output and not reasons and all(c['status'] == 'exact' for c in output) else 'partial' if output else 'unavailable',
        'components': output, 'outcomes_requested': len(selected), 'outcomes_observed': len(observed), 'reasons': sorted(reasons)}


def _in_range(session, from_day, to_day):
    """Tokens (and the producer-priced dollars when the whole session lies inside) for one date range."""
    classes = {key: 0 for key in observatory.TOKEN_COLUMNS}
    inside = 0
    events = 0
    for row in session['_usage_days']:
        day = row['day']
        events += row['events']
        if day and (from_day is None or day >= from_day) and day <= to_day:
            inside += row['events']
            observatory.add_classes(classes, row)
    tokens = usage.token_total(session['vendor'], observatory.vendor_classes(session['vendor'], classes))
    whole = inside == events
    return tokens, (session['api_equivalent_cost_usd'] if whole else None), (session['unpriced_tokens'] if whole else None)


def _owner(candidates, shared_basis):
    groups = {c[1] for c in candidates if c[0] == 'group'}
    specials = sorted({c for c in candidates if c[0] != 'group'})
    if len(groups) == 1 and not specials:
        return ('group', groups.pop())
    if not groups and len(specials) == 1:
        return specials[0]
    return ('shared', shared_basis)


def _cells(connection, days, now, sessions, repo_candidates, project_candidate):
    import portfolio
    bounds = portfolio.period_bounds(days, now)
    _, from_day, to_day = bounds
    periods = portfolio.project_periods(connection, days, now)
    by_repo = defaultdict(list)
    for s in sessions.values():
        if s['status'] == 'observed':
            by_repo[s['registry_id']].append(s)
    cells = []

    def cell(tokens, cost, unpriced, candidates, basis):
        if tokens or (cost is not None and abs(cost) > 1e-9):
            owner = _owner(candidates, basis)
            cells.append({'owner': owner, 'tokens': tokens, 'cost': cost, 'unpriced': unpriced, 'basis': basis})

    for registry_id in sorted(set(periods) | set(by_repo)):
        metrics = periods.get(registry_id) or {}
        repo_tokens, repo_cost, repo_unpriced = metrics.get('tokens') or 0, metrics.get('api_equivalent_cost_usd') or 0.0, metrics.get('unpriced_tokens') or 0
        repository = repo_candidates(registry_id)
        managed_tokens, managed_cost, managed_unpriced, unsplit_owners = 0, 0.0, 0, []
        for s in by_repo.get(registry_id, []):
            tokens, cost, unpriced = _in_range(s, from_day, to_day)
            if not tokens and not cost:
                continue
            owners = [project_candidate(pid) for pid in s['outcomes'].values()]
            managed_tokens += tokens
            if cost is None:
                unsplit_owners += repository + owners
            else:
                managed_cost += cost
                managed_unpriced += unpriced
            if _owner(repository + owners, 'x')[0] == 'group' or s['allocation'] == 'exclusive-session':
                whole = repository + owners if s['allocation'] != 'exclusive-session' else owners
                cell(tokens, cost, unpriced, whole, 'managed-session')
                continue
            split = s['_split']
            dated = defaultdict(int)
            for day, oid, portion in (split or {}).get('dated', []):
                if day and (from_day is None or day >= from_day) and day <= to_day:
                    dated[oid] += portion
            if s['allocation'] not in ('partitioned', 'partial') or sum(dated.values()) > tokens:
                cell(tokens, cost, unpriced, owners, 'shared-session-unknown-allocation')
                continue
            for oid, portion in dated.items():
                cell(portion, None, None, [project_candidate(s['outcomes'].get(oid))], 'run-portion')
            cell(tokens - sum(dated.values()), None, None, repository + owners, 'session-remainder' if s['allocation'] == 'partitioned' else 'session-unallocated')
            if cost is not None:
                cell(0, cost, unpriced, repository + owners, 'session-dollars-not-split')
        base_tokens = repo_tokens - managed_tokens
        if not unsplit_owners:
            cell(base_tokens, round(repo_cost - managed_cost, 6), repo_unpriced - managed_unpriced, repository, 'repository-usage')
        else:
            cell(base_tokens, None, None, repository, 'repository-usage')
            cell(0, round(repo_cost - managed_cost, 6), repo_unpriced - managed_unpriced, repository + unsplit_owners, 'repository-dollars-with-unsplit-sessions')
    return cells, {'days': bounds[0], 'from_day': from_day, 'to_day': to_day}


def _metrics(cells, totals=None):
    priced = [c for c in cells if c['cost'] is not None]
    tokens = sum(c['tokens'] for c in cells)
    without = sum(c['tokens'] for c in cells if c['cost'] is None)
    cost = round(sum(c['cost'] for c in priced), 6) if priced else (None if without else 0.0)
    value = {'tokens': tokens, 'api_equivalent_cost_usd': cost, 'unpriced_tokens': sum(c['unpriced'] or 0 for c in priced), 'tokens_without_dollars': without,
             # Observed usage outside managed runs stays distinguishable from managed work.
             'outside_managed_run_tokens': sum(c['tokens'] for c in cells if c['basis'] == 'repository-usage'),
             'managed_run_tokens': sum(c['tokens'] for c in cells if c['basis'] != 'repository-usage')}
    if totals is not None:
        value['token_share'] = round(tokens / totals['tokens'], 4) if totals['tokens'] else None
        value['dollar_share'] = round(cost / totals['api_equivalent_cost_usd'], 4) if cost is not None and totals['api_equivalent_cost_usd'] else None
    return value


def _measures(items, active_items=None, split=None):
    known = lambda key: [i[key] for i in items if i.get(key) is not None]
    total = lambda key: sum(known(key)) if known(key) else None
    delivered = sum(bool(i['delivered']) for i in items)
    reviewed = sum(i['verdict'] in ('accepted', 'needs-changes') for i in items)
    accepted = sum(i['verdict'] == 'accepted' for i in items)
    attributed = [i for i in items if i['allocation'] == 'exact']
    complete = bool(items) and len(attributed) == len(items) and delivered > 0
    contexts = {(i['outcome_kind'], i['workflow_identity'], i['model'], i['policy_revision']) for i in items}
    tokens = sum(i['attributed_tokens'] for i in attributed)
    return {
        'performance': performance_summary(i['performance'] for i in (items if active_items is None else active_items)),
        'outcomes': len(items), 'delivered': delivered,
        'human_accepted': sum(bool(i['delivered']) and i['verdict'] == 'accepted' and i['acceptance_basis'] == 'human' for i in items),
        'needs_changes': sum(i['verdict'] == 'needs-changes' for i in items), 'reviewed': reviewed,
        'delivered_unreviewed': sum(bool(i['delivered']) and i['verdict'] is None for i in items),
        'acceptance_rate': round(accepted / reviewed, 4) if reviewed else None,
        'acceptance_denominator': 'outcomes with an explicit review verdict',
        'attempts': total('attempts'), 'repairs': total('repairs'), 'human_interventions': total('human_interventions'),
        'interventions_by_origin': _origin_sum(items),
        'measurement_outcomes_observed': sum(i['human_interventions'] is not None for i in items),
        **({'requests': _request_counts(items, split)} if split is not None else {}),
        'run_wait_seconds': total('closed_waiting_seconds'), 'open_waits': sum(i['open_waits'] or 0 for i in items),
        'cost_cohort': {'outcomes': len(items), 'attributed': len(attributed), 'tokens': tokens if attributed else None,
                        'tokens_per_delivered': round(tokens / delivered, 1) if complete else None,
                        'status': 'complete' if complete else 'insufficient-evidence', 'comparable': len(contexts) <= 1,
                        'reason': f'Usage is exactly attributed for {len(attributed)} of {len(items)} outcomes' + ('' if delivered else '; none delivered')
                                  + ('' if len(contexts) <= 1 else '; mixed work kinds, workflows, models or policies, so this is descriptive only and not an efficiency comparison')},
    }


MAX_RUN_USAGE = 200


def _run_usage(items, sessions, requested):
    """Run-scoped figures for the requested outcomes: a whole-session total never reads as a run's."""
    wanted = {str(x) for x in list(requested or [])[:MAX_RUN_USAGE] if isinstance(x, str)}
    out = {}
    for item in items:
        if item['outcome_id'] not in wanted or not item['sessions']:
            continue
        bound = [sessions.get((s['vendor'], s['session_id'])) or {} for s in item['sessions']]
        observed = all(s.get('status') == 'observed' for s in bound)
        entry = {k: item.get(k) for k in ('outcome_id', 'project_id', 'group', 'allocation', 'attempts', 'repair_of', 'delivered', 'verdict', 'acceptance_basis', 'feedback_count', 'repairs', 'human_interventions', 'interventions_by_origin', 'authenticated_human_intents', 'last_at')}
        entry.update(performance=item['performance'],
                     tokens=item['attributed_tokens'] if item['allocation'] in ('exact', 'partial') else None,
                     session_tokens=sum(s['tokens'] for s in bound) if observed else None, sessions=item['sessions'],
                     api_equivalent_cost_usd=None, unpriced_tokens=None, token_classes=None, pricing='unknown')
        if item['allocation'] == 'exact' and observed and all(s.get('allocation') == 'exclusive-session' for s in bound):
            classes = defaultdict(int)
            for s in bound:
                for key, value in _session_classes(s).items():
                    classes[key] += value
            unpriced = sum(s['unpriced_tokens'] for s in bound)
            entry.update(api_equivalent_cost_usd=round(sum(s['api_equivalent_cost_usd'] for s in bound), 6), unpriced_tokens=unpriced, token_classes=dict(classes),
                         pricing='unpriced' if entry['tokens'] and unpriced >= entry['tokens'] else 'partly-priced' if unpriced else 'priced')
        elif item['allocation'] in ('exact', 'partial'):
            entry['pricing'] = 'not-split'
        out[item['outcome_id']] = entry
    return out


def accounting_view(connection, *, reporting=None, days=None, now=None, registry=None, attention=(), coverage=None,
                    detail=None, run_outcomes=None, managed=None, performance_as_of=None):
    import datetime as dt
    import portfolio
    now = now or dt.datetime.now(dt.timezone.utc)
    base = {'status': 'unavailable', 'run_usage': {}, 'previous_period': None, 'metrics': dict(ACCOUNTING_METRICS), 'groups': [], 'shared': None, 'totals': None, 'repositories': [], 'sessions': [], 'sessions_total': 0, 'outcomes': [], 'outcomes_total': 0,
            'share_denominators': dict(SHARE_DENOMINATORS), 'basis': ACCOUNTING_BASIS, 'coverage_gaps': [], 'request_split_basis': REQUEST_SPLIT_BASIS}
    if not portfolio._table_exists(connection, 'portfolio_daily') or portfolio.period_bounds(days, now) is None:
        return {**base, 'detail_code': 'store_schema_before_portfolio' if portfolio.period_bounds(days, now) else 'unsupported_window'}
    reporting = _reporting(reporting)
    projects_rows = {row['project_id']: row for row in observatory.project_rows(connection)}
    public = lambda registry_id: (projects_rows[registry_id]['public_label'] or projects_rows[registry_id]['project_code']) if registry_id in projects_rows else registry_id
    keys_by_measured, resolutions = defaultdict(set), defaultdict(list)
    groups_by_key = {entry['key']: entry['groups'] for entry in (reporting or {}).get('repositories', [])}
    # Inside a read: the registry plus the store's recorded folder links and automatic registrations; never git.
    filing = observatory.filing_registry(connection, registry or {'public': {}, 'mappings': [], 'tail_rules': []}) if reporting else None
    for entry in (reporting or {}).get('repositories', []):
        for path in entry['checkouts']:
            resolved = observatory.resolve_project(path, '', filing, '')
            if resolved['registered'] and resolved['project_id'] not in observatory.BUCKET_IDS:
                keys_by_measured[resolved['project_id']].add(entry['key'])
                resolutions[resolved['project_id']].append({'checkout': path, 'resolution': resolved['resolution']})

    def repo_candidates(registry_id):
        if registry_id in BUCKET_BASIS:
            return [('unassigned', BUCKET_BASIS[registry_id])]
        keys = sorted(keys_by_measured.get(registry_id, ()))
        if len(keys) > 1:
            return [('shared', 'repository-identity-conflict')]
        if keys:
            groups = groups_by_key.get(keys[0]) or []
            return [('group', groups[0])] if len(groups) == 1 else [('shared', 'repository-in-several-workspaces')] if groups else [('unassigned', 'repository-without-workspace')]
        return [('group', 'repository:' + public(registry_id))] if reporting and reporting['unclaimed'] else [('unassigned', 'repository-without-workspace')]

    def project_candidate(project_id):
        group = (reporting or {}).get('projects', {}).get(project_id)
        return ('group', group) if group else ('unassigned', 'run-without-workspace')

    sessions = managed.get() if managed is not None else _managed_sessions(connection)
    period_cells, bounds = _cells(connection, days, now, sessions, repo_candidates, project_candidate)
    lifetime_cells = period_cells if bounds['from_day'] is None else _cells(connection, 'all', now, sessions, repo_candidates, project_candidate)[0]
    # The preceding equal-length window, for change statements over the same definitions.
    previous_cells, previous_bounds = (None, None) if bounds['from_day'] is None else _cells(connection, days, now - dt.timedelta(days=bounds['days']), sessions, repo_candidates, project_candidate)
    # Fresh copies: this view adds fields to each item, and the read shares the items themselves.
    performance_as_of = performance_as_of or now
    active_facts = performance_rows(connection, performance_as_of)
    split = _request_split(connection, performance_as_of)
    receipt_rows = _receipts(connection)[0]
    items = [dict(item, performance=active_facts.get(item['outcome_id'])) for item in _all_outcome_items(connection)]
    facts = _run_facts(connection)
    for item in items:
        attempt_ids, bindings, item['repair_of'], pairs = facts[item['outcome_id']]
        item['attempts'] = attempt_ids if attempt_ids else (bindings or None)
        attributed, allocation = 0, 'exact' if pairs else 'not-bound'
        for pair in pairs:
            s = sessions.get(pair)
            if s is None or s['allocation'] == 'unknown':
                attributed, allocation = None, 'unknown'
                break
            if s['allocation'] == 'exclusive-session':
                attributed += s['tokens']
            else:
                attributed += next((p['tokens'] for p in s['portions'] if p['outcome_id'] == item['outcome_id']), 0)
                allocation = 'partial' if s['allocation'] == 'partial' else allocation
        item['attributed_tokens'] = attributed if pairs else None
        item['allocation'] = allocation
        def measured_share(pair):
            s = sessions.get(pair) or {}
            if s.get('allocation') == 'exclusive-session':
                return s.get('tokens')
            if s.get('allocation') in ('partitioned', 'partial'):
                return next((p['tokens'] for p in s['portions'] if p['outcome_id'] == item['outcome_id']), 0)
            return None
        item['sessions'] = [{'vendor': v, 'session_id': sid, 'allocation': (sessions.get((v, sid)) or {}).get('allocation', 'unknown'), 'tokens': measured_share((v, sid)), 'session_tokens': (sessions.get((v, sid)) or {}).get('tokens')} for v, sid in pairs]
        owner = project_candidate(item['project_id'])
        item['group'] = owner[1] if owner[0] == 'group' else None
        active_project = _performance_project(receipt_rows[item['outcome_id']], performance_as_of)
        active_owner = project_candidate(active_project)
        item['_performance_group'] = active_owner[1] if active_owner[0] == 'group' else None

    group_keys = set((reporting or {}).get('projects', {}).values()) | {g for entry in (reporting or {}).get('repositories', []) for g in entry['groups']}
    group_keys |= {c['owner'][1] for c in period_cells + lifetime_cells + (previous_cells or []) if c['owner'][0] == 'group'}
    measured_ids = sorted(set(projects_rows) | {s['registry_id'] for s in sessions.values() if s['registry_id']})
    if reporting and reporting['unclaimed']:
        group_keys |= {repo_candidates(r)[0][1] for r in measured_ids if repo_candidates(r)[0][0] == 'group'}
    totals = {'period': _metrics(period_cells), 'lifetime': _metrics(lifetime_cells), 'previous': _metrics(previous_cells) if previous_cells is not None else None}
    attention_by_owner = defaultdict(list)
    for interval in attention:
        candidates = repo_candidates(interval['project_id']) if interval['project_id'] in keys_by_measured or interval['project_id'] in projects_rows else [project_candidate(interval['project_id'])]
        owner = _owner(candidates, 'attention')
        attention_by_owner[owner].append(interval)
        if owner[0] == 'group':
            group_keys.add(owner[1])

    def in_period(day, period):
        return day and period and (period['from_day'] is None or day >= period['from_day']) and day <= period['to_day']

    def period_measures(members, period, active_members=None):
        if period is None:
            return None
        active_members = members if active_members is None else active_members
        return _measures([i for i in members if in_period(i['last_at'][:10], period)],
                         [i for i in active_members if i['performance'] and in_period(i['performance']['date'], period)], split)

    def timed(intervals, period):
        selected_intervals = [i for i in intervals if in_period(i.get('day'), period)]
        if not selected_intervals:
            return None
        modes = {mode: sum(i['attention_seconds'] for i in selected_intervals if i['mode'] == mode)
                 for mode in ('plan', 'guide', 'review', 'rework', 'direct')}
        return {'recorded_seconds': sum(modes.values()), 'by_mode': modes,
                'basis': 'explicit completed timer intervals split into their exact UTC dates; missing timer use is unknown'}

    lifetime_bounds = {'from_day': None, 'to_day': bounds['to_day']}
    totals['outcomes'] = {'period': period_measures(items, bounds), 'previous': period_measures(items, previous_bounds),
                          'lifetime': period_measures(items, lifetime_bounds)}
    totals['attention'] = {'period': timed(attention, bounds), 'previous': timed(attention, previous_bounds),
                           'lifetime': timed(attention, lifetime_bounds)}
    groups = []
    for key in sorted(group_keys) if reporting else []:
        mine = lambda cells: [c for c in cells if c['owner'] == ('group', key)]
        members = [i for i in items if i['group'] == key]
        active_members = [i for i in items if i['_performance_group'] == key]
        recorded = attention_by_owner.get(('group', key), [])
        groups.append({'key': key, 'period': _metrics(mine(period_cells), totals['period']), 'lifetime': _metrics(mine(lifetime_cells), totals['lifetime']),
                       'previous': _metrics(mine(previous_cells), totals['previous']) if previous_cells is not None else None,
                       'outcomes': _measures(members, active_members, split),
                       'outcomes_period': period_measures(members, bounds, active_members),
                       'outcomes_previous': period_measures(members, previous_bounds, active_members),
                       'attention': timed(recorded, bounds), 'attention_previous': timed(recorded, previous_bounds),
                       'attention_lifetime': timed(recorded, lifetime_bounds)})

    def shared(cells, scope_totals):
        rest = [c for c in cells if c['owner'][0] != 'group']
        parts = defaultdict(list)
        for c in rest:
            parts[c['owner'][1]].append(c)
        return {**_metrics(rest, scope_totals), 'parts': [{'basis': basis, **_metrics(values)} for basis, values in sorted(parts.items())]}

    repositories = []
    for registry_id in measured_ids:
        keys = sorted(keys_by_measured.get(registry_id, ()))
        candidate = repo_candidates(registry_id)[0]
        association = 'bucket' if registry_id in BUCKET_BASIS or registry_id in observatory.BUCKET_IDS else 'conflict' if len(keys) > 1 else ('grouped' if candidate[0] == 'group' else 'shared' if candidate[1] == 'repository-in-several-workspaces' else 'without-workspace') if keys else ('unclaimed' if candidate[0] == 'group' else 'without-workspace')
        row = projects_rows.get(registry_id)
        repositories.append({'repository': public(registry_id), 'label': row['public_label'] if row else None, 'category': row['category'] if row else None, 'repository_keys': keys,
                             'groups': sorted({g for k in keys for g in groups_by_key.get(k, [])}) if keys else ([candidate[1]] if candidate[0] == 'group' else []),
                             'association': association, 'resolutions': resolutions.get(registry_id, [])})

    detail = detail if isinstance(detail, dict) else {}
    offset = detail.get('offset') if isinstance(detail.get('offset'), int) and not isinstance(detail.get('offset'), bool) and detail.get('offset') >= 0 else 0
    limit = detail.get('limit') if isinstance(detail.get('limit'), int) and not isinstance(detail.get('limit'), bool) and 0 <= detail.get('limit') <= DETAIL_LIMIT else DETAIL_LIMIT
    selected = detail.get('group') if isinstance(detail.get('group'), str) else None
    chosen = sorted((i for i in items if selected is None or i['group'] == selected), key=lambda i: (i['last_at'], i['outcome_id']), reverse=True)
    related = [s for s in sessions.values() if selected is None or any(project_candidate(pid) == ('group', selected) for pid in s['outcomes'].values()) or (s['registry_id'] and repo_candidates(s['registry_id']) == [('group', selected)])]
    related.sort(key=lambda s: (_session_latest(s), s['session_id']), reverse=True)
    public_session = lambda s: {k: v for k, v in s.items() if k not in ('_usage_days', '_split', 'registry_id')}
    coverage = coverage or {}
    gaps = [{'source': 'import', 'import_id': i['import_id'], 'status': i['status'], 'detail_code': i['detail_code']} for i in coverage.get('imports', []) if i.get('status') != 'current']
    gaps += [{'source': 'usage-source', 'source_key': s['source_key'], 'status': s['status'], 'detail_code': s['detail_code']} for s in coverage.get('sources', []) if s.get('status') in ('unavailable', 'stale', 'partial', 'never-observed')]
    unobserved = sum(s['status'] != 'observed' for s in sessions.values())
    if unobserved:
        gaps.append({'source': 'managed-sessions', 'status': 'not-observed', 'count': unobserved, 'detail_code': 'bound_native_session_without_measurement'})
    shared_items = [i for i in items if i['group'] is None]
    shared_active = [i for i in items if i['_performance_group'] is None]
    shared_attention = [i for owner, intervals in attention_by_owner.items() if owner[0] != 'group' for i in intervals]
    return {**base, 'status': 'current', 'period': bounds, 'groups': groups,
            'shared': {'period': shared(period_cells, totals['period']), 'lifetime': shared(lifetime_cells, totals['lifetime']),
                       'previous': shared(previous_cells, totals['previous']) if previous_cells is not None else None,
                       'outcomes_period': period_measures(shared_items, bounds, shared_active), 'outcomes_previous': period_measures(shared_items, previous_bounds, shared_active),
                       'outcomes_lifetime': period_measures(shared_items, lifetime_bounds, shared_active),
                       'attention': timed(shared_attention, bounds), 'attention_previous': timed(shared_attention, previous_bounds),
                       'attention_lifetime': timed(shared_attention, lifetime_bounds)},
            'previous_period': previous_bounds, 'run_usage': _run_usage(items, sessions, run_outcomes),
            'totals': totals, 'repositories': repositories,
            'sessions': [public_session(s) for s in related[offset:offset + limit]], 'sessions_total': len(related),
            'outcomes': [{k: v for k, v in i.items() if not k.startswith('_')} for i in chosen[offset:offset + limit]], 'outcomes_total': len(chosen),
            'detail': {'group': selected, 'offset': offset, 'limit': limit}, 'coverage_gaps': gaps}


# --------------------------------------------------------------------------- DS15 feature history
# Restricted, read-only retrieval of prior attempts by the producer's stable lineage joins
# (feature_id / milestone_outcome_id / attempt_id), never by titles or private paths.

FEATURE_HISTORY_CONTRACT = 'telemetry-feature-history-v1'
FEATURE_HISTORY_LIMIT = 50
COMPARABLE_SETTINGS = ('model', 'effort', 'workflow_identity', 'policy_revision', 'scope_revision')


def _identifiers(value):
    import re
    values = value if isinstance(value, list) else []
    return sorted({v for v in values if isinstance(v, str) and re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}', v)})[:FEATURE_HISTORY_LIMIT]


def _settings(rows):
    out = {}
    for key in COMPARABLE_SETTINGS:
        values = {r[key] for r in rows if r.get(key) is not None}
        out[key] = next(iter(values)) if len(values) == 1 else 'mixed' if values else None
    return out


def _session_usage(connection, pairs):
    tokens = cost = unpriced = 0
    observed = 0
    for vendor, sid in sorted(pairs):
        s = observatory.session_row(connection, vendor, sid, 'vendor,tokens_json,cost_usd,unpriced_tokens')
        if s is None:
            continue
        observed += 1
        tokens += usage.token_total(s['vendor'], observatory.vendor_classes(s['vendor'], json.loads(s['tokens_json'])))
        cost += float(s['cost_usd'])
        unpriced += int(s['unpriced_tokens'])
    return {'sessions_bound': len(pairs), 'sessions_observed': observed, 'tokens': tokens if observed else None,
            'api_equivalent_cost_usd': round(cost, 6) if observed else None, 'unpriced_tokens': unpriced if observed else None}


def _attempt(attempt_id, rows):
    dispositions = [r.get('disposition') for r in rows if r['kind'] == 'outcome.disposition' and r.get('disposition')]
    checks = [r.get('status') for r in rows if r['kind'] == 'check.result' and r.get('status')]
    review = next((r for r in reversed(rows) if r['kind'] == 'review.recorded'), {})
    origins = _intervention_origins(rows)
    actions = defaultdict(int)
    for r in rows:
        if r['kind'] == 'human.intervention' and r.get('action'):
            actions[usage.safe_identifier(r['action'])] += 1
    return {'attempt_id': attempt_id, 'outcome_ids': sorted({r['outcome_id'] for r in rows}), 'first_at': rows[0]['at'], 'last_at': rows[-1]['at'],
            'events': len(rows), 'settings': _settings(rows), 'dispositions': dispositions, 'final_disposition': dispositions[-1] if dispositions else None,
            'delivered': 'satisfied' in dispositions, 'checks_passed': sum(c in outcomes.CHECKS_PASSED for c in checks),
            'checks_failed': sum(c in outcomes.CHECKS_FAILED for c in checks), 'checks_observed': len(checks),
            'repairs_of': sorted({r['repair_of'] for r in rows if r.get('repair_of')}),
            'supersedes': sorted({r['supersedes_outcome_id'] for r in rows if r.get('supersedes_outcome_id')}),
            'research_outcomes': sorted({r['research_outcome_id'] for r in rows if r.get('research_outcome_id')}),
            'review_verdict': review.get('verdict'), 'acceptance_basis': review.get('acceptance_basis'),
            'interventions_by_origin': origins['by_origin'], 'authenticated_human_intents': len(origins['intents']) if origins['observed'] else None,
            'commands_by_action': dict(sorted(actions.items())),
            'native_sessions': len({(r['vendor'], r['native_session_id']) for r in rows if r.get('vendor') and r.get('native_session_id')})}


def feature_history_view(connection, request, *, performance_at=None):
    """Prior attempts, interventions, failures and results for requested features or milestones.

    Consumption is counted once: a session owned only by one feature's outcomes belongs to that
    feature; one shared by several features (or the milestone's own orchestration) stays a
    milestone-level shared portion; one shared with outcomes outside the milestone keeps its
    tokens visible with dollars unsplit. Delivery or passing checks are never human acceptance.
    """
    request = request if isinstance(request, dict) else {}
    features, milestones = _identifiers(request.get('feature_ids')), _identifiers(request.get('milestone_outcome_ids'))
    base = {'contract': FEATURE_HISTORY_CONTRACT, 'requested': {'feature_ids': features, 'milestone_outcome_ids': milestones}, 'milestones': [],
            'not_observed': {'feature_ids': [], 'milestone_outcome_ids': []},
            'basis': 'Producer lineage joins only. Attempts group by explicit attempt_id; rows without one form an unidentified attempt. '
                     'Settings differences are reported, not judged; like-for-like requires identical settings and scope revision. '
                     'Delivered disposition, checks and machine review are not human acceptance or value.'}
    if not features and not milestones:
        return {**base, 'status': 'not-requested'}
    by_outcome, native_owners = _receipts(connection)
    active = performance_rows(connection, performance_at) if performance_at is not None else {}
    lineage = {}
    for oid, rows in by_outcome.items():
        for r in rows:
            if r.get('feature_id') and r.get('milestone_outcome_id'):
                lineage.setdefault(oid, (r['milestone_outcome_id'], r['feature_id']))
                break
    wanted = set(milestones) | {m for m, f in lineage.values() if f in features}
    found_features = {f for m, f in lineage.values() if f in features}
    base['not_observed'] = {'feature_ids': sorted(set(features) - found_features),
                            'milestone_outcome_ids': sorted(set(milestones) - {m for m, _f in lineage.values()} - set(by_outcome))}
    for milestone in sorted(wanted):
        members = {oid: f for oid, (m, f) in lineage.items() if m == milestone}
        orchestration = [milestone] if milestone in by_outcome else []
        owner_of = {**members, **{oid: None for oid in orchestration}}
        pairs = defaultdict(set)
        for oid in owner_of:
            for r in by_outcome[oid]:
                if r.get('vendor') and r.get('native_session_id'):
                    pairs[(r['vendor'], r['native_session_id'])].add(oid)
        exclusive, across, outside = defaultdict(set), set(), set()
        for pair in pairs:
            owners = native_owners[pair]
            if owners - set(owner_of):
                outside.add(pair)
                continue
            keys = {owner_of[o] for o in owners}
            if len(keys) == 1 and None not in keys:
                exclusive[next(iter(keys))].add(pair)
            else:
                across.add(pair)
        feature_rows = []
        for feature in sorted(set(members.values())):
            rows = sorted((r for oid, f in members.items() if f == feature for r in by_outcome[oid]), key=lambda r: (r['at'], r.get('ledger_seq') or 0, r['event_id']))
            attempts = defaultdict(list)
            for r in rows:
                attempts[r.get('attempt_id')].append(r)
            ordered = sorted(attempts.items(), key=lambda item: (item[1][0]['at'], item[0] or ''))
            history = [_attempt(attempt_id, attempt_rows) for attempt_id, attempt_rows in ordered]
            changes = []
            identified = [a for a in history if a['attempt_id'] is not None]
            for before, after in zip(identified, identified[1:]):
                changed = {k: [before['settings'][k], after['settings'][k]] for k in COMPARABLE_SETTINGS if before['settings'][k] != after['settings'][k]}
                changes.append({'from': before['attempt_id'], 'to': after['attempt_id'], 'changed_settings': changed,
                                'previous_final_disposition': before['final_disposition'], 'like_for_like': not changed})
            review = next((r for r in reversed(rows) if r['kind'] == 'review.recorded'), {})
            delivered = any(r['kind'] == 'outcome.disposition' and r.get('disposition') == 'satisfied' for r in rows)
            accepted = delivered and review.get('verdict') == 'accepted' and review.get('acceptance_basis') == 'human'
            feature_rows.append({'feature_id': feature, 'project_id': next((r.get('project_id') for r in rows if r.get('project_id')), None),
                                 'attempts': history, 'attempt_changes': changes,
                                 'result': {'delivered': delivered, 'review_verdict': review.get('verdict'), 'acceptance_basis': review.get('acceptance_basis'),
                                            'acceptance': 'human-accepted' if accepted else 'needs-changes' if review.get('verdict') == 'needs-changes'
                                            else 'review-without-human-basis' if review else 'not-reviewed'},
                                 'usage': {'attribution': 'exclusive-feature-sessions', **_session_usage(connection, exclusive.get(feature, set()))}})
            if performance_at is not None:
                feature_rows[-1]['result']['performance'] = performance_summary(
                    active.get(oid) for oid, f in members.items() if f == feature)
        exclusive_total = _session_usage(connection, set().union(*exclusive.values()) if exclusive else set())
        shared_across = _session_usage(connection, across)
        shared_outside = _session_usage(connection, outside)
        shared_outside['api_equivalent_cost_usd'] = None
        shared_outside['basis'] = 'sessions also owned by outcomes outside this milestone; tokens shown whole, dollars never split'
        known = [v for v in (exclusive_total['tokens'], shared_across['tokens']) if v is not None]
        base['milestones'].append({
            'milestone_outcome_id': milestone, 'features': feature_rows,
            'orchestration_outcome_observed': bool(orchestration),
            'usage': {'feature_exclusive': exclusive_total, 'shared_across_features': shared_across, 'shared_outside_milestone': shared_outside,
                      'milestone_tokens': sum(known) if known else None,
                      'basis': 'feature_exclusive plus shared_across_features is this milestone\'s whole-session union, each session once; '
                               'shared_outside_milestone is reported separately and never added.'}})
    return {**base, 'status': 'observed' if base['milestones'] else 'not-observed'}


EXPERIMENT_CONTRACT = 'telemetry-experiment-v1'
EXPERIMENT_DEFAULT_RULE = {'candidate_arm': 'A', 'baseline_arm': 'B', 'min_token_drop': 0.25, 'min_delivered_per_arm': 6}


def _arm_of(feature, arms):
    """The one arm whose settings every settings-bearing attempt matches; mixed or unassigned otherwise."""
    keys = sorted({k for spec in arms.values() for k in spec})
    matched = set()
    for attempt in feature['attempts']:
        settings = attempt['settings']
        if all(settings.get(k) is None for k in keys):
            continue  # an attempt that records no settings carries no arm evidence
        hits = {name for name, spec in arms.items() if all(settings.get(k) == v for k, v in spec.items())}
        if len(hits) != 1:
            return 'mixed' if any(settings.get(k) == 'mixed' for k in keys) or len(hits) > 1 else 'unassigned'
        matched |= hits
    if not matched:
        return 'unassigned'
    return next(iter(matched)) if len(matched) == 1 else 'mixed'


def _arm_measures(features):
    delivered = [f for f in features if f['result']['delivered']]
    tokens = [f['usage']['tokens'] for f in features]
    costs = [f['usage']['api_equivalent_cost_usd'] for f in features]
    known_tokens = sum(t for t in tokens if t is not None)
    attempts = sum(len(f['attempts']) for f in features)
    repairs = sum(sum(1 for a in f['attempts'] if a['repairs_of']) for f in features)
    verdicts = {'accepted': 0, 'needs_changes': 0, 'not_reviewed': 0}
    basis = {}
    for f in features:
        verdict = f['result']['review_verdict']
        key = 'accepted' if verdict == 'accepted' else 'needs_changes' if verdict == 'needs-changes' else 'not_reviewed'
        verdicts[key] += 1
        if verdict in ('accepted', 'needs-changes'):
            label = f['result']['acceptance_basis'] or 'unknown'
            basis[label] = basis.get(label, 0) + 1
    per_delivered = (known_tokens / len(delivered)) if delivered else None
    return {'features': len(features), 'delivered': len(delivered),
            'tokens': known_tokens, 'features_without_observed_usage': sum(t is None for t in tokens),
            'tokens_per_delivered_feature': round(per_delivered, 1) if per_delivered is not None else None,
            'api_equivalent_cost_usd': round(sum(c for c in costs if c is not None), 6),
            'api_equivalent_per_delivered_feature': round(sum(c for c in costs if c is not None) / len(delivered), 6) if delivered else None,
            'attempts': attempts, 'repairs': repairs,
            'rework_per_feature': round((attempts + repairs) / len(features), 3) if features else None,
            'checks_failed': sum(a['checks_failed'] for f in features for a in f['attempts']),
            'verdicts': verdicts, 'verdict_basis': dict(sorted(basis.items()))}


def experiment_view(connection, request):
    """Compare pre-assigned setting arms (for example effort) across a milestone's features.

    Each feature joins the arm whose settings all its settings-bearing attempts match; a feature
    whose attempts span arms is mixed and excluded. Tokens are the feature's exclusive sessions,
    divided by the arm's delivered features, so undelivered spend still counts against the arm.
    A review verdict counts whichever surface recorded it; its acceptance basis is reported apart.
    """
    request = request if isinstance(request, dict) else {}
    raw_arms = request.get('arms') if isinstance(request.get('arms'), dict) else {}
    arms = {}
    for name, spec in raw_arms.items():
        if isinstance(name, str) and isinstance(spec, dict) and spec and all(k in COMPARABLE_SETTINGS and isinstance(v, str) for k, v in spec.items()):
            arms[name] = dict(spec)
    rule = dict(EXPERIMENT_DEFAULT_RULE)
    supplied = request.get('rule') if isinstance(request.get('rule'), dict) else {}
    for key in ('candidate_arm', 'baseline_arm'):
        if isinstance(supplied.get(key), str):
            rule[key] = supplied[key]
    if isinstance(supplied.get('min_token_drop'), (int, float)) and not isinstance(supplied.get('min_token_drop'), bool) and 0 < supplied['min_token_drop'] < 1:
        rule['min_token_drop'] = float(supplied['min_token_drop'])
    if isinstance(supplied.get('min_delivered_per_arm'), int) and not isinstance(supplied.get('min_delivered_per_arm'), bool) and supplied['min_delivered_per_arm'] >= 1:
        rule['min_delivered_per_arm'] = supplied['min_delivered_per_arm']
    base = {'contract': EXPERIMENT_CONTRACT, 'arms': arms, 'rule': rule,
            'basis': 'Arms come from the settings recorded on each attempt, not from intent. Tokens and API-equivalent dollars are '
                     'feature-exclusive sessions only; milestone-shared usage is reported apart. A verdict is the reviewer\'s, '
                     'not proof of value; delivery and checks are never acceptance.'}
    if len(arms) < 2 or rule['candidate_arm'] not in arms or rule['baseline_arm'] not in arms:
        return {**base, 'status': 'invalid-request', 'error': 'arms must name at least two setting sets, including the rule\'s candidate and baseline'}
    history = feature_history_view(connection, {k: request.get(k) for k in ('feature_ids', 'milestone_outcome_ids')})
    if history['status'] != 'observed' or not any(m['features'] for m in history['milestones']):
        return {**base, 'status': 'not-observed' if history['status'] != 'not-requested' else 'not-requested', 'not_observed': history.get('not_observed')}
    grouped = {name: [] for name in arms}
    excluded = {'mixed': [], 'unassigned': []}
    shared = 0
    for milestone in history['milestones']:
        shared += milestone['usage']['shared_across_features']['tokens'] or 0
        for feature in milestone['features']:
            arm = _arm_of(feature, arms)
            (grouped[arm] if arm in grouped else excluded[arm]).append(feature)
    measures = {name: _arm_measures(items) for name, items in grouped.items()}
    candidate, baseline = measures[rule['candidate_arm']], measures[rule['baseline_arm']]
    minimum = int(rule['min_delivered_per_arm'])
    if candidate['delivered'] < minimum or baseline['delivered'] < minimum or not baseline['tokens_per_delivered_feature']:
        decision = {'result': 'insufficient', 'reason': f'needs at least {minimum} delivered features in each compared arm'}
    else:
        drop = 1 - candidate['tokens_per_delivered_feature'] / baseline['tokens_per_delivered_feature']
        no_more_rework = (candidate['rework_per_feature'] or 0) <= (baseline['rework_per_feature'] or 0)
        adopt = drop >= float(rule['min_token_drop']) and no_more_rework
        decision = {'result': 'adopt_candidate' if adopt else 'keep_baseline', 'token_drop': round(drop, 3),
                    'rework_not_higher': no_more_rework}
    return {**base, 'status': 'observed', 'measures': measures, 'decision': decision,
            'excluded': {k: sorted(f['feature_id'] for f in v) for k, v in excluded.items()},
            'milestone_shared_tokens': shared,
            'milestones': [m['milestone_outcome_id'] for m in history['milestones']]}


# --------------------------------------------------------------------------- AT01 feedback baseline
# The opt-in ``feedback`` scope of telemetry-consumer-v1 (version 1). One reproducible baseline over a
# stated local-date window: every count is computed from the full eligible set before the detail limit,
# and every population keeps its own anchor. Definitions live in metric_catalog.py.

FEEDBACK_CONTRACT = 'telemetry-feedback-v1'
FEEDBACK_VERSION = 1
FEEDBACK_DEFAULT_TIMEZONE = 'America/Chicago'
FEEDBACK_DEFAULT_DATES = 28
FEEDBACK_MAX_DATES = 366
FEEDBACK_STALE_AFTER_SECONDS = 2 * 3600
FEEDBACK_FIELDS = frozenset({'version', 'start', 'end', 'as_of', 'timezone', 'project_id', 'workflow_identity', 'detail_limit', 'comparison',
                             'findings'})
FEEDBACK_METRICS = {
    'first_seen_outcomes': 'feedback_first_seen_outcomes',
    'supported_starts': 'feedback_supported_starts',
    'linked_original_requests': 'feedback_linked_original_requests',
    'coverage': 'feedback_baseline_coverage',
}
FEEDBACK_METRIC_VERSIONS = {metric: 1 for metric in FEEDBACK_METRICS.values()}
# Request lineage's retired fields change the answer under the same feedback request.
FEEDBACK_METRIC_VERSIONS[FEEDBACK_METRICS['linked_original_requests']] = 2
FEEDBACK_STATUSES = ('delivered', 'repaired', 'failed', 'incomplete', 'unknown', 'not_classified')
FEEDBACK_OBSERVED = ('delivered', 'repaired', 'failed', 'incomplete')
FEEDBACK_ATTRIBUTIONS = ('exact', 'correlated', 'shared', 'unattributed', 'not_classified')
FEEDBACK_MAX_SOURCE_VERSIONS = 20
FEEDBACK_ANCHORS = {
    'first_seen_outcomes': 'the earliest receipt of the outcome, of any kind, timed at or before as_of',
    'supported_starts': 'the earliest outcome.started receipt of the outcome timed at or before as_of',
    'linked_original_requests': ('the earliest receipt, timed at or before as_of, of any outcome that belongs to the request '
                                 '(the request_lineage anchor)'),
}
FEEDBACK_BASIS = ('Counts come from validated outcome receipts timed at or before as_of, before any detail limit. Each population keeps its '
                  'own anchor, so the three counts are parallel and never subtracted from one another. A missing delivery link leaves the '
                  'delivery outcome unknown; it is neither a failure nor a delivery. Upstream creation counts and emitter loss need '
                  'producer evidence that outcome-receipts-v1 does not carry, so they stay unavailable.')
FEEDBACK_CUTOFF = {
    'basis': 'receipt event time at or before as_of',
    'ingestion_history': 'not consulted',
    'late_arrivals': ('A receipt timed before as_of but ingested after an earlier read joins a later read at the same as_of. Compare '
                      'population_digest and generation.run_id to see it; earlier responses are never rewritten.'),
    'reconstructable': 'by event time only; the store cannot say what an earlier generation had ingested',
}


class FeedbackRequestError(ValueError):
    """A feedback request the reader will not widen or guess; only the feedback slice fails."""


def _feedback_date(value, name):
    try:
        if isinstance(value, str) and len(value) == 10 and dt.date.fromisoformat(value).isoformat() == value:
            return dt.date.fromisoformat(value)
    except ValueError:
        pass
    raise FeedbackRequestError(f'feedback.{name} must be a local calendar date (YYYY-MM-DD)')


def _feedback_instant(value):
    """An explicit instant: a date and time with an offset. A bare date or a naive time is refused, never assumed UTC."""
    if not isinstance(value, str) or 'T' not in value or len(value) > 40:
        return None
    text = value.strip()
    try:
        parsed = dt.datetime.fromisoformat(text[:-1] + '+00:00' if text.endswith('Z') else text)
    except ValueError:
        return None
    return parsed.astimezone(dt.timezone.utc) if parsed.tzinfo is not None else None


def _feedback_zone(name):
    if not isinstance(name, str) or not name or len(name) > 64:
        raise FeedbackRequestError('feedback.timezone must be an IANA name')
    if name == 'UTC':
        return dt.timezone.utc
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError
    try:
        return ZoneInfo(name)
    except (ZoneInfoNotFoundError, ValueError) as error:
        raise FeedbackRequestError('feedback.timezone is not a known IANA name') from error


def _local_midnight(day, zone):
    """The UTC instant at which ``day`` begins in ``zone`` (midnight is never skipped or repeated there)."""
    return dt.datetime.combine(day, dt.time(), zone).astimezone(dt.timezone.utc)


def _feedback_known(connection, field, value, as_of):
    """Whether a stored receipt timed at or before as_of names ``value`` in ``field``; a filter on a value unseen at the
    cutoff is refused, not emptied, so the same as_of gives the same answer after later ingestion."""
    return any(r.get(field) == value and (at := usage.parse_timestamp(r.get('at'))) is not None and at <= as_of
               for rows in _receipts(connection)[0].values() for r in rows)


def feedback_refusal(now, error):
    """The one shape of a refused feedback request, on the store and the no-store path alike."""
    return {'contract': FEEDBACK_CONTRACT, 'version': FEEDBACK_VERSION, 'metric_ids': dict(FEEDBACK_METRICS),
            'metric_versions': dict(FEEDBACK_METRIC_VERSIONS), 'observed_at': _feedback_iso(now.astimezone(dt.timezone.utc)),
            'status': 'error', 'status_reasons': ['invalid_request'], 'error': str(error)}


def feedback_request(connection, request, now):
    """The validated request: bounds, cutoff, zone, filters and limit. Raises FeedbackRequestError.

    Everything that needs no store is checked first (feedback_request_static), so the no-store path refuses the same
    requests with the same message; a filter value must then name a receipt timed at or before as_of.
    """
    parsed = feedback_request_static(request, now)
    for field, value in parsed['filters'].items():
        if not _feedback_known(connection, field, value, parsed['as_of']):
            raise FeedbackRequestError(f'feedback.{field} names no recorded receipt')
    return parsed


def feedback_request_static(request, now):
    """The request checks that need no store: fields, version, zone, cutoff, bounds, limit and filter syntax."""
    if not isinstance(request, dict):
        raise FeedbackRequestError('feedback must be an object')
    unknown = sorted(str(key) for key in request if key not in FEEDBACK_FIELDS)
    if unknown:
        raise FeedbackRequestError(f'feedback has unsupported fields: {", ".join(unknown)}')
    version = request.get('version')
    if isinstance(version, bool) or version != FEEDBACK_VERSION:
        raise FeedbackRequestError(f'feedback.version must be {FEEDBACK_VERSION}')
    zone_name = request.get('timezone', FEEDBACK_DEFAULT_TIMEZONE)
    zone = _feedback_zone(zone_name)
    now = now.astimezone(dt.timezone.utc)
    if 'as_of' in request:
        as_of = _feedback_instant(request['as_of'])
        if as_of is None:
            raise FeedbackRequestError('feedback.as_of must be an ISO 8601 instant with an offset')
        if as_of > now:
            raise FeedbackRequestError('feedback.as_of is later than the read time')
    else:
        as_of = now
    today = now.astimezone(zone).date()
    end = _feedback_date(request['end'], 'end') if 'end' in request else today
    start = _feedback_date(request['start'], 'start') if 'start' in request else end - dt.timedelta(days=FEEDBACK_DEFAULT_DATES)
    if start >= end:
        raise FeedbackRequestError('feedback.start must be earlier than the exclusive feedback.end')
    if (end - start).days > FEEDBACK_MAX_DATES:
        raise FeedbackRequestError(f'feedback spans at most {FEEDBACK_MAX_DATES} local dates')
    limit = request.get('detail_limit', DETAIL_LIMIT)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 0 <= limit <= DETAIL_LIMIT:
        raise FeedbackRequestError(f'feedback.detail_limit must be an integer from 0 to {DETAIL_LIMIT}')
    filters = {}
    for field in ('project_id', 'workflow_identity'):
        if field not in request:
            continue
        value = request[field]
        if not isinstance(value, str) or not outcomes.IDENTIFIER_RE.fullmatch(value):
            raise FeedbackRequestError(f'feedback.{field} must be a bounded identifier')
        filters[field] = value
    start_at, end_at = _local_midnight(start, zone), _local_midnight(end, zone)
    # AT07: the optional matched comparison is validated by its own section, so a bad comparison fails only that section.
    return {'zone': zone, 'timezone': zone_name, 'start': start, 'end': end, 'start_at': start_at, 'end_at': end_at,
            'as_of': as_of, 'filters': filters, 'detail_limit': limit, 'today': today, 'comparison': request.get('comparison'),
            # AT08: findings are opt-in; without the key the response shape and its cost are unchanged.
            'findings': request.get('findings'), 'findings_requested': 'findings' in request}


def _feedback_iso(value):
    return value.astimezone(dt.timezone.utc).isoformat(timespec='seconds').replace('+00:00', 'Z') if value else None


def _digest(values):
    return hashlib.sha256('\n'.join(sorted(values)).encode('utf-8')).hexdigest()


def feedback_comparison_key(parsed):
    """A stable key for one question: the same bounds, cutoff, zone, filters and definitions give the same key.

    It omits the generation and the detail limit, so a later re-read of the same question compares with an earlier one.
    """
    identity = {'contract': FEEDBACK_CONTRACT, 'version': FEEDBACK_VERSION, 'metric_versions': FEEDBACK_METRIC_VERSIONS,
                'timezone': parsed['timezone'], 'start': parsed['start'].isoformat(), 'end': parsed['end'].isoformat(),
                'start_at': _feedback_iso(parsed['start_at']), 'end_at': _feedback_iso(parsed['end_at']),
                'as_of': _feedback_iso(parsed['as_of']), 'filters': parsed['filters']}
    return 'fb1-' + hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(',', ':')).encode('utf-8')).hexdigest()


def _feedback_generation(connection, now):
    """The read's generation, its age and any newer run that did not finish successfully."""
    runs = observatory.newest_runs(connection)
    success, newest = runs.get('success'), runs.get('any')
    if success is None:
        return {'run_id': None, 'finished_at': None, 'digest': None, 'status': 'never-collected', 'age_seconds': None,
                'freshness': 'unavailable', 'newer_run': None}
    finished = usage.parse_timestamp(success['finished_at'])
    age = int((now - finished).total_seconds()) if finished else None
    newer = None
    if newest is not None and newest['run_id'] != success['run_id']:
        started = usage.parse_timestamp(newest['started_at'])
        newer = {'run_id': int(newest['run_id']), 'status': str(newest['status']), 'started_at': _feedback_iso(started),
                 'age_seconds': int((now - started).total_seconds()) if started else None}
    return {'run_id': int(success['run_id']), 'finished_at': _feedback_iso(finished), 'digest': success['semantic_digest'], 'status': 'ok',
            'age_seconds': age, 'freshness': 'stale' if age is None or age > FEEDBACK_STALE_AFTER_SECONDS else 'current',
            'newer_run': newer}


def _feedback_sources(connection, parsed):
    """Each receipt root's collection state, and whether its last successful scan reached the window's observable end."""
    if not observatory.has_table(connection, 'receipt_roots'):
        return []
    reach = min(parsed['end_at'], parsed['as_of'])
    rows = []
    for row in connection.execute('SELECT root_id, producer, status, last_scan_at, last_success_at, events_ingested, events_rejected, detail_code '
                                  'FROM receipt_roots ORDER BY root_id'):
        success = usage.parse_timestamp(row['last_success_at'])
        rejections = {}
        for part in str(row['detail_code'] or '').split(','):
            name, _, count = part.partition(':')
            if name and count.isdigit() and outcomes.IDENTIFIER_RE.fullmatch(name):
                rejections[name] = int(count)
        if success is None:
            state, reason = 'missing', 'never_collected' if row['status'] != 'absent' else 'receipt_root_unavailable'
        elif row['status'] == 'absent':
            state, reason = 'partial', 'receipt_root_unavailable'
        elif success < reach:
            state, reason = 'partial', 'collected_before_window_end'
        else:
            state, reason = 'complete', None
        rows.append({'root_id': str(row['root_id']), 'producer': str(row['producer']), 'status': str(row['status']),
                     'last_success_at': _feedback_iso(success), 'coverage': state, 'reason': reason,
                     'events_ingested': int(row['events_ingested'] or 0), 'events_rejected': int(row['events_rejected'] or 0),
                     'last_scan_rejections': dict(sorted(rejections.items()))})
    return rows


def _feedback_population(connection, parsed):
    """Every outcome visible at as_of, with the facts each population needs; one pass over the read's receipts."""
    as_of = parsed['as_of']
    performance = performance_rows(connection, as_of)
    import economics  # economics imports this module at load time
    fields = read_memo(connection, ('feedback_outcome_fields', as_of), lambda: economics.outcome_fields(connection, as_of=as_of))
    found = []
    for oid, rows in _receipts(connection)[0].items():
        visible = [(at, r) for r in rows if (at := usage.parse_timestamp(r['at'])) is not None and at <= as_of]
        if not visible:
            continue
        first = min(at for at, _ in visible)
        starts = [at for at, r in visible if r['kind'] == 'outcome.started']
        projects = {r['project_id'] for _, r in visible if r.get('project_id')}
        workflows = [r['workflow_identity'] for _, r in visible if r.get('workflow_identity') is not None]
        # Only an identifier-valid definition is ever echoed; free text keeps its classification, as AT03's definition_id does.
        valid_workflows = [w for w in workflows if isinstance(w, str) and outcomes.IDENTIFIER_RE.fullmatch(w)]
        workflow_state = ('multiple' if len(set(valid_workflows)) > 1 else 'declared' if valid_workflows else
                          'declared_invalid' if workflows else 'not_declared')
        fact = performance.get(oid)
        attribution = ((fields.get(oid) or {}).get('performance') or {}) if fact else {}
        versions = {(str(r['producer']), str(r['source_version'])) for _, r in visible if isinstance(r.get('source_version'), str)}
        found.append({
            'outcome_id': oid, 'first_at': first, 'started_at': min(starts) if starts else None, 'start_receipts': len(starts),
            'outcome_kind': next((r.get('outcome_kind') for _, r in visible if r.get('outcome_kind')), None),
            'project_id': next(iter(projects)) if len(projects) == 1 else None, 'project_ids': projects,
            'workflow_identity': valid_workflows[-1] if valid_workflows else None, 'workflow_state': workflow_state,
            'workflows': {w for w in workflows if isinstance(w, str)}, 'request_linked': False,
            'status': fact['status'] if fact else 'not_classified',
            'reason': (fact['reason'] if fact else 'no_performance_receipt'),
            'project_code': attribution.get('project_id'),
            'project_attribution': (attribution.get('project_attribution') or 'not_classified') if fact else 'not_classified',
            'versions': versions,
        })
    return found


def _feedback_excluded(item, filters):
    if 'project_id' in filters and filters['project_id'] not in item['project_ids']:
        return 'project_filter'
    if 'project_id' in filters and len(item['project_ids']) > 1:
        return 'project_filter_ambiguous'
    if 'workflow_identity' in filters and filters['workflow_identity'] not in item['workflows']:
        return 'workflow_filter'
    return None


def _feedback_partition(items):
    """Exclusive partitions of one eligible set: each sums to the set's size."""
    status = {key: 0 for key in FEEDBACK_STATUSES}
    attribution = {key: 0 for key in FEEDBACK_ATTRIBUTIONS}
    missing, incomplete = Counter(), Counter()
    for item in items:
        status[item['status']] = status.get(item['status'], 0) + 1
        attribution[item['project_attribution']] = attribution.get(item['project_attribution'], 0) + 1
        if item['status'] in ('unknown', 'not_classified'):
            missing[item['reason'] or 'unknown'] += 1
        elif item['status'] == 'incomplete':
            incomplete[item['reason'] or 'unknown'] += 1
    return {'eligible': len(items), 'observed': sum(status[key] for key in FEEDBACK_OBSERVED),
            'missing': sum(missing.values()), 'missing_by_reason': dict(sorted(missing.items())),
            'by_status': status, 'incomplete_by_reason': dict(sorted(incomplete.items())), 'by_attribution': attribution}


def _feedback_select(found, filters, anchor, start_at, end_at):
    """(eligible, excluded-by-reason, population size) of the outcomes whose ``anchor`` falls in [start_at, end_at)."""
    eligible, excluded, population = [], Counter(), 0
    for item in found:
        at = item[anchor]
        if at is None or not start_at <= at < end_at:
            continue
        population += 1
        reason = _feedback_excluded(item, filters)
        if reason:
            excluded[reason] += 1
        else:
            eligible.append(item)
    return eligible, dict(sorted(excluded.items())), population


FEEDBACK_DETAIL_ORDER = 'first_seen_at descending, then outcome_id ascending'


def feedback_truncation(total, shown, limit):
    """The one shape of the AT01 detail truncation; an unmeasured read has a null total and omitted count."""
    return {'total': total, 'shown': shown, 'omitted': None if total is None else total - shown, 'limit': limit,
            'order': FEEDBACK_DETAIL_ORDER}


def _feedback_detail_row(item, zone):
    return {'outcome_id': item['outcome_id'], 'outcome_kind': item['outcome_kind'], 'first_seen_at': _feedback_iso(item['first_at']),
            'local_date': item['first_at'].astimezone(zone).date().isoformat(), 'project_id': item['project_id'],
            'project_code': item['project_code'], 'project_attribution': item['project_attribution'],
            'workflow_identity': item['workflow_identity'], 'workflow_identity_state': item['workflow_state'],
            'status': item['status'], 'reason': item['reason'],
            'started': item['started_at'] is not None, 'request_linked': item['request_linked']}


def feedback_view(connection, request, *, now=None, attention=None, managed=None, portfolio=None):
    """The AT01 baseline: precise bounds, generation, coverage, parallel populations and bounded detail.

    A bad request fails only this slice. Without a successful generation or any collected receipt source the
    populations are unmeasured (null), never zero. ``attention`` may be a zero-argument callable; it is then read only
    after the request has been validated and only when the populations are measured.
    """
    now = (now or dt.datetime.now(dt.timezone.utc)).astimezone(dt.timezone.utc)
    base = {'contract': FEEDBACK_CONTRACT, 'version': FEEDBACK_VERSION, 'metric_ids': dict(FEEDBACK_METRICS),
            'metric_versions': dict(FEEDBACK_METRIC_VERSIONS), 'observed_at': _feedback_iso(now)}
    try:
        parsed = feedback_request(connection, request, now)
    except FeedbackRequestError as error:
        return feedback_refusal(now, error)
    zone, start_at, end_at, as_of = parsed['zone'], parsed['start_at'], parsed['end_at'], parsed['as_of']
    generation = _feedback_generation(connection, now)
    sources = _feedback_sources(connection, parsed)
    measured = generation['status'] == 'ok' and any(source['last_success_at'] for source in sources)
    reasons = []
    if generation['status'] != 'ok':
        reasons.append('never-collected')
    if not sources:
        reasons.append('no_receipt_source')
    elif not any(source['last_success_at'] for source in sources):
        reasons.append('receipt_source_never_collected')
    if generation['freshness'] == 'stale' and generation['status'] == 'ok':
        reasons.append('stale_generation')
    newer = generation.get('newer_run')
    if newer and (newer['status'] == 'failure' or newer['age_seconds'] is None or newer['age_seconds'] > FEEDBACK_STALE_AFTER_SECONDS):
        reasons.append('interrupted_generation')
    elif newer:
        reasons.append('collection_in_progress')
    if end_at > as_of:
        reasons.append('window_open_at_as_of')
    if any(source['coverage'] != 'complete' for source in sources):
        reasons.append('partial_source_coverage')
    if not measured:
        status = 'unavailable'
    elif 'stale_generation' in reasons:
        status = 'stale'
    elif 'interrupted_generation' in reasons:
        status = 'interrupted'
    elif {'window_open_at_as_of', 'partial_source_coverage'} & set(reasons):
        status = 'provisional'
    else:
        status = 'current'
    hours = (end_at - start_at).total_seconds() / 3600
    view = {**base, 'status': status, 'status_reasons': reasons, 'comparison_key': feedback_comparison_key(parsed),
            'bounds': {'timezone': parsed['timezone'], 'start_date': parsed['start'].isoformat(), 'end_date': parsed['end'].isoformat(),
                       'end_exclusive': True, 'local_dates': (parsed['end'] - parsed['start']).days,
                       'start_at': _feedback_iso(start_at), 'end_at': _feedback_iso(end_at),
                       'hours': int(hours) if hours == int(hours) else hours,
                       'includes_today': parsed['end'] > parsed['today'],
                       'utc_accounting': 'UTC dates and windows elsewhere in this view are unchanged; these bounds are local'},
            'as_of': _feedback_iso(as_of), 'cutoff': dict(FEEDBACK_CUTOFF), 'generation': generation,
            'filters': dict(parsed['filters']), 'anchors': dict(FEEDBACK_ANCHORS), 'basis': FEEDBACK_BASIS}
    boundaries = {'emitter': {'status': 'unavailable', 'upstream_creations': None, 'emitter_loss': None,
                              'reason': 'no_producer_creation_evidence',
                              'detail': 'outcome-receipts-v1 carries no producer creation count; emitter loss cannot be stated'}}
    view['coverage'] = {'status': 'missing' if not measured else 'complete' if not any(s['coverage'] != 'complete' for s in sources) else 'partial',
                        'sources': sources, 'boundaries': boundaries}
    if not measured:
        for key in FEEDBACK_ANCHORS:
            view[key] = None
        view['detail'] = []
        view['truncation'] = feedback_truncation(None, 0, parsed['detail_limit'])
        boundaries['collection'] = {'status': 'unavailable'}
        boundaries['oa_join'] = {'status': 'unavailable'}
        view['request_lineage'] = None
        view['workflow_comparison'] = None
        view['involvement'] = None
        view['result_evidence'] = None
        view['downstream_use'] = None
        view['matched_comparison'] = None
        if parsed['findings_requested']:
            view['findings'] = findings_view(connection, parsed['findings'], view=view, parsed=parsed, starts=[], sources=sources)
        return view
    found = _feedback_population(connection, parsed)
    filters = parsed['filters']
    first, first_excluded, first_population = _feedback_select(found, filters, 'first_at', start_at, end_at)
    starts, start_excluded, start_population = _feedback_select(found, filters, 'started_at', start_at, end_at)
    # Original requests: exactly AT02's request population (request_lineage), so the two counts are one set: each
    # (producer, parent_intent_id) once, a correction's intent on a command is an intervention rather than a request,
    # and the same intent text from two producers is two requests.
    lineage_found, decided = lineage(connection, as_of)
    _members, request_population, request_eligible, request_excluded = _lineage_requests(lineage_found, decided, start_at, end_at, filters)
    resolved = {key[1] for key, (request, _gap) in decided.items() if request is not None}
    for item in found:
        item['request_linked'] = item['outcome_id'] in resolved
    days = {}
    for offset in range((parsed['end'] - parsed['start']).days):
        days[(parsed['start'] + dt.timedelta(days=offset)).isoformat()] = 0
    for item in first:
        days[item['first_at'].astimezone(zone).date().isoformat()] += 1
    groups = {}
    for item in first:
        groups.setdefault(item['outcome_kind'], []).append(item)
    versions, invalid_versions = defaultdict(set), set()
    for item in first:
        for producer, version in item['versions']:
            # Only an identifier-valid source_version is echoed (the bound AT07 applies); any other value is replaced by its
            # classification, declared_invalid, and counted.
            if outcomes.IDENTIFIER_RE.fullmatch(version):
                versions[producer].add(version)
            else:
                versions[producer].add('declared_invalid')
                invalid_versions.add((producer, version))
    view['source_versions'] = {'receipt_interface': outcomes.RECEIPT_INTERFACE,
                               'producers': {producer: sorted(values)[:FEEDBACK_MAX_SOURCE_VERSIONS] for producer, values in sorted(versions.items())},
                               'truncated': any(len(values) > FEEDBACK_MAX_SOURCE_VERSIONS for values in versions.values()),
                               'invalid_values': len(invalid_versions)}
    view['first_seen_outcomes'] = {
        'metric_id': FEEDBACK_METRICS['first_seen_outcomes'], 'anchor': FEEDBACK_ANCHORS['first_seen_outcomes'],
        'population': first_population, 'excluded': sum(first_excluded.values()), 'excluded_by_reason': first_excluded,
        **_feedback_partition(first), 'started': sum(item['started_at'] is not None for item in first),
        'request_linked': sum(item['request_linked'] for item in first),
        'population_digest': _digest(item['outcome_id'] for item in first),
        'groups': [{'outcome_kind': kind, **_feedback_partition(items)} for kind, items in sorted(groups.items(), key=lambda pair: (pair[0] is None, pair[0] or ''))],
        'by_local_date': [{'date': day, 'eligible': count} for day, count in days.items()],
    }
    view['supported_starts'] = {
        'metric_id': FEEDBACK_METRICS['supported_starts'], 'anchor': FEEDBACK_ANCHORS['supported_starts'],
        'population': start_population, 'excluded': sum(start_excluded.values()), 'excluded_by_reason': start_excluded,
        **_feedback_partition(starts), 'start_receipts': sum(item['start_receipts'] for item in starts),
        'first_seen_before_start': sum(item['first_at'] < item['started_at'] for item in starts),
        'first_seen_before_window': sum(item['first_at'] < start_at for item in starts),
        'population_digest': _digest(item['outcome_id'] for item in starts),
        'upstream_creations': None, 'upstream_reason': 'no_producer_creation_evidence',
    }
    view['linked_original_requests'] = {
        'metric_id': FEEDBACK_METRICS['linked_original_requests'], 'anchor': FEEDBACK_ANCHORS['linked_original_requests'],
        'population': request_population, 'requests': len(request_eligible),
        'linked_outcomes': sum(len(keys) for _request, keys, _anchor in request_eligible),
        'excluded': sum(request_excluded.values()), 'excluded_by_reason': dict(sorted(request_excluded.items())),
        'first_seen_without_request_link': sum(not item['request_linked'] for item in first),
        'population_digest': _digest(f'{request[0]}\x1f{request[1]}' for request, _keys, _anchor in request_eligible),
        'basis': ('the request_lineage population: distinct (producer, parent_intent_id) requests resolved from outcome.started intents '
                  'and structured parent links, with its anchor, filters and requests_digest (population_digest equals '
                  'request_lineage.requests_digest). A correction\'s intent on a command is an intervention, not a request; an '
                  'outcome that reaches no request is not linked to an original request, never assumed to be one.'),
    }
    starts_by_status = view['supported_starts']['by_status']
    boundaries['collection'] = {'status': 'complete' if view['coverage']['status'] == 'complete' else 'partial',
                                'events_rejected': sum(source['events_rejected'] for source in sources),
                                'detail': 'cumulative rejected receipt lines per root since it was configured; not windowed'}
    boundaries['oa_join'] = {'status': 'observed', 'starts_without_delivery_link': view['supported_starts']['missing_by_reason'].get('missing_delivery_link', 0),
                             'starts_with_conflicting_link': view['supported_starts']['missing_by_reason'].get('conflicting_delivery_link', 0),
                             'starts_with_delivery_evidence': sum(starts_by_status[key] for key in FEEDBACK_OBSERVED),
                             'detail': 'ingested starts whose owner timing or exact OA Run proof is absent or conflicting at as_of'}
    if callable(attention):
        attention = attention()
    view['request_lineage'] = request_lineage_view(connection, parsed)
    view['workflow_comparison'] = workflow_comparison_view(connection, parsed)
    view['involvement'] = involvement_view(connection, parsed, attention=attention)
    view['result_evidence'] = result_evidence_view(connection, parsed)
    view['downstream_use'] = downstream_use_view(connection, parsed, managed=managed, portfolio=portfolio)
    view['matched_comparison'] = matched_comparison_view(connection, parsed, generation=generation, attention=attention, managed=managed)
    ordered = sorted(first, key=lambda item: (-item['first_at'].timestamp(), item['outcome_id']))
    view['detail'] = [_feedback_detail_row(item, zone) for item in ordered[:parsed['detail_limit']]]
    view['truncation'] = feedback_truncation(len(first), len(view['detail']), parsed['detail_limit'])
    if parsed['findings_requested']:
        try:
            view['findings'] = findings_view(connection, parsed['findings'], view=view, parsed=parsed, starts=starts, sources=sources)
        except sqlite3.Error as error:
            view['findings'] = findings_view(connection, parsed['findings'], view=view, parsed=parsed, starts=[], sources=sources,
                                             read_error=type(error).__name__)
    return view


# --------------------------------------------------------------------------- AT02 request lineage
REQUEST_LINEAGE_VERSION = 2
REQUEST_LINEAGE_DEFINITION = 'docs/OUTCOME_ADAPTER.md#request-lineage-2026-12-16-at02'
REQUEST_ORIGINS = ('manual', 'automation', 'scheduled-promotion', 'unknown')
EFFECT_CONFIRMED = frozenset({'succeeded', 'applied', 'ok', 'done', 'published', 'delivered', 'passed'})
EFFECT_FAILED = frozenset({'failed', 'red', 'rejected'})
REQUEST_OUTCOME_IDS = 20
REQUEST_LINEAGE_BASIS = (
    'A request is one producer parent_intent_id: the intent on the outcome.started receipts of an outcome; else the request of the '
    'outcome its parent_outcome_id or repair_of names inside the same producer (an intent seen only on a non-start receipt, such as '
    'an admission command carrying a correction\'s intent, never overrides that link); else, with no link, its earliest receipt '
    'naming one. Identifiers are compared only inside one producer; text, timing, session, folder and project never join. Every edge '
    'comes from a receipt timed at or before as_of. Attempts are distinct attempt_id values per outcome; effects are distinct producer '
    'effect_id values, and a second receipt for one effect is an acknowledgment, not a second effect. A missing, unresolved, cyclic or '
    'contradictory link is a named gap; a parent loop through an outcome that declares its own request keeps that outcome as the '
    'root and is reported as cyclic_link. No parent or request is invented.')


def _effect_class(status):
    status = str(status) if isinstance(status, str) else None
    return 'confirmed' if status in EFFECT_CONFIRMED else 'failed' if status in EFFECT_FAILED else 'uncertain'


# Stands in for a declared value that is not text (a list, map or number): it matches no bounded pattern, so it reads as
# declared_invalid and is never echoed.
_NOT_TEXT = '\x00not-text'


def _declared_text(value):
    return value if isinstance(value, str) else _NOT_TEXT


def _lineage_outcomes(connection, as_of):
    """Each (producer, outcome) visible at as_of with the structured links and identities its receipts carry."""
    value = outcomes.evidence_value
    found = {}
    for _row, r in _outcome_records(connection):
        at = usage.parse_timestamp(r.get('at'))
        if at is None or at > as_of:
            continue
        key = (str(r.get('producer')), str(r.get('outcome_id')))
        item = found.get(key)
        if item is None:
            item = found[key] = {
                'key': key, 'first_at': at, 'start_intents': set(), 'first_intent': None, 'intents': set(), 'links': {}, 'child_kinds': set(),
                'attempts': set(), 'attempt_sessions': defaultdict(set), 'commands': set(), 'authenticated': set(), 'origins': set(),
                'effects': defaultdict(list), 'results': set(), 'reviews': set(), 'environments': set(), 'projects': set(),
                'workflows': set(), 'evidence': Counter(), 'receipts': 0,
                # AT03 classification facts: declared by the producer's receipts, never inferred.
                'workflow_kinds': set(), 'workflow_kind_invalid': 0, 'definitions': set(), 'clients': set(), 'vendors': set(),
                'hosts': set(), 'channels': set(), 'start_models': set(), 'start_efforts': set(), 'sessions': set(),
                # AT04: per-command origin/intent/category, stopped-interval references and observed (non-attention) timing.
                'command_records': [], 'bindings': [], 'origin_observed': False, 'last_at': at, 'turns': set(),
                'wait_rows': [],
                # AT05: the receipts that can evidence a result stage, in ledger order, with their event time.
                'result_rows': [],
                # AT06: the receipts carrying a structured upstream reference or a use identity, in ledger order.
                'link_rows': [],
                # AT07: declared workload class and producer source versions, the event time of each command record
                # (aligned with command_records) and of the first actor_origin, so a fixed follow-up horizon can apply.
                'outcome_kinds': set(), 'source_versions': set(), 'command_record_at': [], 'origin_at': None}
            # AT07: every visible receipt with its event time, so a request is classified only by facts timed by its horizon.
            item['timed_rows'] = []
        item['receipts'] += 1
        item['first_at'] = min(item['first_at'], at)
        item['last_at'] = max(item['last_at'], at)
        item['timed_rows'].append((at, r))
        kind, get = r.get('kind'), r.get
        intent = value('parent_intent_id', get('parent_intent_id'))
        actor = value('actor_origin', get('actor_origin'))
        if actor is not None:
            item['origin_observed'] = True
            item['origin_at'] = at if item['origin_at'] is None else min(item['origin_at'], at)
        if get('outcome_kind') is not None:
            item['outcome_kinds'].add(_declared_text(get('outcome_kind')))
        if get('source_version') is not None:
            item['source_versions'].add(_declared_text(get('source_version')))
        interval = value('stopped_interval_id', get('stopped_interval_id'))
        if interval:
            item['bindings'].append((interval, actor, intent, at))
        if get('native_session_id') and get('vendor') and get('native_turn_id'):
            item['turns'].add((str(get('vendor')), str(get('native_session_id')), str(get('native_turn_id'))))
        if kind in ('question.opened', 'question.answered', 'outcome.disposition'):
            item['wait_rows'].append(r)
        if kind in RESULT_EVIDENCE_KINDS or get('observed_use') is not None or get('benefit') is not None:
            item['result_rows'].append((at, r))
        if get('upstream_outcome_id') is not None or get('upstream_result_version') is not None or get('use_id') is not None:
            item['link_rows'].append((at, r))
        if intent:
            item['intents'].add(intent)
            if item['first_intent'] is None:
                item['first_intent'] = intent
            if kind == 'outcome.started':
                item['start_intents'].add(intent)
        for field in ('parent_outcome_id', 'repair_of'):
            target = value(field, get(field))
            if target:
                item['links'].setdefault(target, set()).add(field)
        if value('child_kind', get('child_kind')):
            item['child_kinds'].add(get('child_kind'))
        attempt = value('attempt_id', get('attempt_id'))
        if attempt:
            item['attempts'].add(attempt)
            if kind == 'session.bound' and get('native_session_id'):
                item['attempt_sessions'][attempt].add((str(get('vendor')), str(get('native_session_id'))))
        if kind == 'human.intervention':
            item['commands'].add(str(get('command_id') or get('event_id')))
            if get('actor_origin') == 'human-authenticated' and intent:
                item['authenticated'].add(intent)
            item['command_records'].append((str(get('command_id') or get('event_id')), actor, intent,
                                            value('intervention_category', get('intervention_category'))))
            item['command_record_at'].append(at)
        if value('request_origin', get('request_origin')):
            item['origins'].add(get('request_origin'))
        effect = value('effect_id', get('effect_id'))
        if effect:
            item['effects'][effect].append((_effect_class(get('status')), value('destination_digest', get('destination_digest'))))
        if kind == 'result.produced':
            item['results'].add(str(value('result_version', get('result_version')) or get('commit') or get('event_id')))
        if kind == 'review.recorded':
            item['reviews'].add(str(get('feedback_id') or get('event_id')))
        if isinstance(get('environment'), str):
            item['environments'].add(get('environment'))
        if get('project_id'):
            item['projects'].add(get('project_id'))
        if get('workflow_identity') is not None:
            # A non-text definition can match no identifier filter; it is kept only as an invalid, never-echoed marker.
            if isinstance(get('workflow_identity'), str):
                item['workflows'].add(get('workflow_identity'))
            item['definitions'].add(_declared_text(get('workflow_identity')))
        kind_value = value('workflow_kind', get('workflow_kind'))
        if kind_value:
            item['workflow_kinds'].add(kind_value)
        elif get('workflow_kind_status') == outcomes.WORKFLOW_KIND_INVALID:
            item['workflow_kind_invalid'] += 1
        if get('client') is not None:
            item['clients'].add(_declared_text(get('client')))
        if get('vendor') is not None:
            item['vendors'].add(get('vendor'))
            if get('native_session_id') is not None:
                item['sessions'].add((str(get('vendor')), str(get('native_session_id'))))
        if get('host_os') is not None:
            item['hosts'].add(get('host_os'))
        if get('channel') is not None:
            item['channels'].add(get('channel'))
        if kind == 'outcome.started':
            if get('model') is not None:
                item['start_models'].add(_declared_text(get('model')))
            if get('effort') is not None:
                item['start_efforts'].add(_declared_text(get('effort')))
        for field in outcomes.EVIDENCE_FIELDS:
            if field not in ('parent_outcome_id', 'child_kind', 'request_origin', 'effect_id', 'destination_digest') and value(field, get(field)) is not None:
                item['evidence'][field] += 1
    return found


def _resolve_requests(found):
    """Assign each outcome a request or one named gap, by a worklist over structured links: no recursion, so a cycle stops."""
    decided = {}
    dependents = defaultdict(set)
    pending = []
    for key, item in found.items():
        producer = key[0]
        if len(item['start_intents']) > 1:
            decided[key] = (None, 'contradictory_request')
        elif item['start_intents']:
            decided[key] = ((producer, next(iter(item['start_intents']))), None)
        elif not item['links']:
            # Legacy fallback: an outcome with no start intent and no structured link takes the earliest intent it carries.
            decided[key] = ((producer, item['first_intent']), None) if item['first_intent'] else (None, 'no_request_link')
        else:
            # An explicit parent_outcome_id or repair_of link outranks an intent seen only on a non-start receipt (for
            # example an admission command carrying a correction's intent): the outcome stays with the linked request.
            pending.append(key)
            for target in item['links']:
                if (producer, target) in found:
                    dependents[(producer, target)].add(key)
    queue = list(decided)
    waiting = set(pending)
    while queue:
        done = queue.pop()
        for key in dependents.get(done, ()):
            if key not in waiting:
                continue
            producer = key[0]
            targets = [(producer, target) for target in found[key]['links']]
            present = [target for target in targets if target in found]
            if any(target not in decided for target in present):
                continue
            requests = {decided[target][0] for target in present if decided[target][0] is not None}
            if len(requests) > 1:
                decided[key] = (None, 'contradictory_request')
            elif requests:
                decided[key] = (next(iter(requests)), None)
            elif len(present) < len(targets):
                decided[key] = (None, 'unresolved_link')
            elif any(decided[target][1] == 'cyclic_link' for target in present):
                decided[key] = (None, 'cyclic_link')
            else:
                decided[key] = (None, 'linked_outcome_without_request')
            waiting.discard(key)
            queue.append(key)
    for key in waiting:
        present = [(key[0], target) for target in found[key]['links'] if (key[0], target) in found]
        # Still undecided: every remaining path waits on itself, or a missing target with no other route.
        decided[key] = (None, 'cyclic_link' if present else 'unresolved_link')
    return decided


def _parent_cycles(found):
    """The outcomes on a parent_outcome_id/repair_of loop: a strongly connected set of two or more, or a self link.

    Iterative (Tarjan), so a long chain or a loop never recurses.
    """
    edges = {key: [(key[0], target) for target in item['links'] if (key[0], target) in found] for key, item in found.items()}
    index, low, on_stack, stack, cyclic = {}, {}, set(), [], set()
    counter = 0
    for root in found:
        if root in index:
            continue
        index[root] = low[root] = counter
        counter += 1
        stack.append(root)
        on_stack.add(root)
        work = [(root, iter(edges[root]))]
        while work:
            node, children = work[-1]
            descended = False
            for child in children:
                if child not in index:
                    index[child] = low[child] = counter
                    counter += 1
                    stack.append(child)
                    on_stack.add(child)
                    work.append((child, iter(edges[child])))
                    descended = True
                    break
                if child in on_stack:
                    low[node] = min(low[node], index[child])
            if descended:
                continue
            work.pop()
            if work:
                low[work[-1][0]] = min(low[work[-1][0]], low[node])
            if low[node] == index[node]:
                component = []
                while True:
                    member = stack.pop()
                    on_stack.discard(member)
                    component.append(member)
                    if member == node:
                        break
                if len(component) > 1 or node in edges[node]:
                    cyclic.update(component)
    return cyclic


def _request_role(key, item, found, decided):
    """root, child, fork or repair, and whether a parent edge contradicts the outcome's own request.

    An outcome that declares its own request on outcome.started and whose parent links loop back to it is that request's
    root: its declared origin and attempts are kept, and the loop is reported as cyclic_link by the reader.
    """
    if item.get('on_cycle') and item['start_intents']:
        return 'root', False
    request = decided[key][0]
    producer = key[0]
    parents = [(producer, t) for t, fields in item['links'].items() if 'parent_outcome_id' in fields and (producer, t) in found]
    repairs = [(producer, t) for t, fields in item['links'].items() if 'repair_of' in fields and (producer, t) in found]
    contradicts = any(decided[t][0] is not None and decided[t][0] != request for t in parents + repairs)
    if parents and not contradicts:
        return ('fork' if item['child_kinds'] == {'fork'} else 'child'), contradicts
    if repairs and not contradicts:
        return 'repair', contradicts
    return 'root', contradicts


def _lineage_excluded(item, filters):
    return _feedback_excluded({'project_ids': item['projects'], 'workflows': item['workflows']}, filters)


FILTER_SEMANTICS = (
    'With a project_id or workflow_identity filter a request is eligible when at least one of its outcomes passes the filter. '
    'Per-outcome facts (outcomes, attempts, effects, results, reviews, delivery and result stages) then come only from the outcomes '
    'that pass; the request\'s other outcomes are counted in outcomes_outside_filter and never mixed in. Request-level facts '
    '(the anchor, the request origin, interventions and confirmed attention) belong to the whole request.')


def _lineage_requests(found, decided, start_at, end_at, filters):
    """(members, population, eligible [(request, keys, anchor)], excluded-by-reason): the one request population every
    request-level view (AT01 to AT07) uses, so their totals are the same set.

    ``members`` keeps every outcome of a request. Each eligible entry carries only the outcomes that pass the filters (all of
    them without a filter); the anchor is the whole request's, so a filter never moves a request in or out of the window.
    """
    members = defaultdict(list)
    for key, (request, _gap) in decided.items():
        if request is not None:
            members[request].append(key)
    population, eligible, excluded = 0, [], Counter()
    for request, keys in members.items():
        anchor = min(found[key]['first_at'] for key in keys)
        if not start_at <= anchor < end_at:
            continue
        population += 1
        reasons = [_lineage_excluded(found[key], filters) for key in keys]
        if all(reasons):
            excluded[reasons[0]] += 1
            continue
        eligible.append((request, [key for key, reason in zip(keys, reasons) if not reason], anchor))
    return members, population, eligible, excluded


def _filter_block(members, eligible, filters):
    """How a filtered read treated the eligible requests' outcomes; every outcome of an eligible request is in or outside."""
    outside = sum(len(members[request]) - len(keys) for request, keys, _anchor in eligible)
    return {'applied': dict(filters), 'outcomes_outside_filter': outside,
            'requests_with_outcomes_outside_filter': sum(len(members[request]) > len(keys) for request, keys, _anchor in eligible),
            'semantics': FILTER_SEMANTICS}


def lineage(connection, as_of):
    """The memoized structured-link pass and request resolution of one read at ``as_of``."""
    def build():
        found = _lineage_outcomes(connection, as_of)
        for key in _parent_cycles(found):
            found[key]['on_cycle'] = True
        return found, _resolve_requests(found)
    return read_memo(connection, ('request_lineage', as_of), build)


INTERACTION_DELIVERED = ('delivered', 'repaired')


def interaction_receipts(connection, as_of, span_of):
    """AT14: OA facts by (project code, span) from this read's memoized receipt pass, request lineage and performance.

    ``span_of(instant)`` names the reporting span an instant falls in, or None. Each outcome's project is its existing
    attribution (the performance project when it has a performance fact), so an unattributed outcome keys under None.
    Returns (cells, runs, read): ``cells`` hold question.opened receipts, failed check receipts and performance facts per
    cell and the verified deliveries of outcomes without a recorded request by declared workflow kind; ``runs`` lists each
    requested outcome verified delivered in a span with whether it opened a question by its delivery, its first receipt,
    its delivery (the owner evidence end) and bound sessions, for the caller's one turn pass to decide with_jo or without_jo
    over that interval only, so a closed span never changes later; ``read`` counts outcomes and receipts scanned.
    """
    import economics  # economics imports this module at load time

    read = {'outcomes': 0, 'receipts': 0, 'first_at': None, 'last_at': None}
    cells = defaultdict(lambda: {'oa_questions': 0, 'failed_checks': 0, 'performance': [], 'without_request': Counter()})
    runs = []
    if not observatory.has_table(connection, 'outcome_events'):
        return cells, runs, None
    found, decided = lineage(connection, as_of)
    performance = performance_rows(connection, as_of)
    fields = read_memo(connection, ('feedback_outcome_fields', as_of), lambda: economics.outcome_fields(connection, as_of=as_of))
    for key, item in found.items():
        read['outcomes'] += 1
        read['receipts'] += item['receipts']
        read['first_at'] = item['first_at'] if read['first_at'] is None else min(read['first_at'], item['first_at'])
        read['last_at'] = item['last_at'] if read['last_at'] is None else max(read['last_at'], item['last_at'])
        oid = key[1]
        field = fields.get(oid) or {}
        fact = performance.get(oid)
        project = (field.get('performance') or {}).get('project_id') if fact is not None else field.get('project_id')
        asked = []
        for at, r in item['timed_rows']:
            kind = r.get('kind')
            if kind == 'question.opened':
                asked.append(at)
                span = span_of(at)
                if span is not None:
                    cells[(project, span)]['oa_questions'] += 1
            elif kind == 'check.result' and str(r.get('status')) in outcomes.CHECKS_FAILED:
                span = span_of(at)
                if span is not None:
                    cells[(project, span)]['failed_checks'] += 1
        if fact is None:
            continue
        day = dt.date.fromisoformat(fact['date'])
        span = span_of(dt.datetime(day.year, day.month, day.day, tzinfo=dt.timezone.utc))
        if span is None:
            continue
        cell = cells[(project, span)]
        cell['performance'].append(fact)
        if fact['status'] not in INTERACTION_DELIVERED:
            continue
        if decided.get(key, (None, None))[0] is None:
            kinds = item['workflow_kinds']
            cell['without_request'][next(iter(kinds)) if len(kinds) == 1 else WORKFLOW_MULTIPLE if kinds else 'not_declared'] += 1
            continue
        owner = owner_evidence(connection, as_of).get(key) or {}
        delivered_at = owner.get('end') or dt.datetime(day.year, day.month, day.day, tzinfo=dt.timezone.utc) + dt.timedelta(days=1)
        runs.append({'cell': (project, span), 'questioned': any(at <= delivered_at for at in asked if at is not None),
                     'first_at': item['first_at'], 'delivered_at': delivered_at, 'sessions': sorted(item['sessions'])})
    return cells, runs, read


def _intervention_owners(connection, as_of):
    """AT04's distinct command units of every request at as_of and the requests each intervention unit belongs to.

    One rule for every section: a command seen with conflicting origins is unknown, and an intervention intent named by two
    requests belongs to neither.
    """
    def build():
        found, decided = lineage(connection, as_of)
        members = defaultdict(list)
        for key, (request, _gap) in decided.items():
            if request is not None:
                members[request].append(key)
        command_cache, unit_owners = {}, defaultdict(set)
        for request, keys in members.items():
            commands = command_cache[request] = _command_units(found, keys)
            for unit in _intervention_units(request, commands)[0]:
                unit_owners[unit].add(request)
        return command_cache, unit_owners
    return read_memo(connection, ('intervention_owners', as_of), build)


def _human_authenticated(request, commands):
    """Whether a distinct command whose single origin is human-authenticated carries the request's own intent."""
    return any(entry['origin'] == 'human-authenticated' and request[1] in entry['intents']
               for (producer, _command), entry in commands.items() if producer == request[0])


def _event_conflicts(connection, as_of):
    """Distinct conflicting deliveries recorded at or before as_of (the table exists once a collection has seen one)."""
    if not observatory.has_table(connection, 'outcome_event_conflicts'):
        return 0
    return sum(1 for row in connection.execute('SELECT observed_at FROM outcome_event_conflicts')
               if (at := usage.parse_timestamp(row[0])) is not None and at <= as_of)


def request_lineage_view(connection, parsed, *, performance=None):
    """AT02: one row per original request, its outcomes, attempts, effects, delivery and origin, with explicit gaps."""
    as_of, zone, start_at, end_at, filters = parsed['as_of'], parsed['zone'], parsed['start_at'], parsed['end_at'], parsed['filters']
    performance = performance if performance is not None else performance_rows(connection, as_of)
    found, decided = lineage(connection, as_of)
    excluded_reason = lambda item: _lineage_excluded(item, filters)
    members, population, eligible, excluded = _lineage_requests(found, decided, start_at, end_at, filters)
    command_cache, _unit_owners = _intervention_owners(connection, as_of)
    gaps = Counter()
    effect_owners = defaultdict(set)
    for request, keys in members.items():
        for key in keys:
            for effect in found[key]['effects']:
                effect_owners[(key[0], effect)].add(request)
    rows = []
    totals = Counter()
    origin_counts, origin_unknown = {name: 0 for name in REQUEST_ORIGINS}, Counter()
    effect_totals, targets = Counter(), defaultdict(set)
    evidence = Counter()
    delivered_requests = 0
    for request, keys, anchor in eligible:
        roles = {key: _request_role(key, found[key], found, decided) for key in keys}
        request_gaps = Counter()
        for key in keys:
            if roles[key][1]:
                request_gaps['contradictory_parent_request'] += 1
            if found[key].get('on_cycle'):
                request_gaps['cyclic_link'] += 1
            if len(found[key]['environments']) > 1:
                request_gaps['environment_conflict'] += 1
        roots = [key for key in keys if roles[key][0] == 'root']
        children = [key for key in keys if roles[key][0] in ('child', 'fork')]
        repairs = [key for key in keys if roles[key][0] == 'repair']
        attempts = sum(len(found[key]['attempts']) for key in roots)
        retries = sum(max(0, len(found[key]['attempts']) - 1) for key in roots)
        commands = {(key[0], command) for key in keys for command in found[key]['commands']}
        intents = {intent for key in keys for intent in found[key]['intents']}
        effects = {}
        for key in keys:
            for effect, receipts in found[key]['effects'].items():
                effects.setdefault(effect, []).extend(receipts)
        proven = uncertain = failed = contradictory = acknowledgments = 0
        for effect, receipts in effects.items():
            classes = {cls for cls, _target in receipts}
            destinations = {target for _cls, target in receipts if target}
            acknowledgments += len(receipts) - 1
            if {'confirmed', 'failed'} <= classes or len(destinations) > 1 or len(effect_owners[(request[0], effect)]) > 1:
                contradictory += 1
                request_gaps['contradictory_effect'] += 1
            elif 'confirmed' in classes:
                proven += 1
            elif 'failed' in classes:
                failed += 1
            else:
                uncertain += 1
            if len(destinations) == 1:
                targets[(request[0], next(iter(destinations)))].add(effect)
            elif not destinations:
                effect_totals['effects_without_target'] += 1
        effect_totals.update({'effects': len(effects), 'receipts': sum(len(r) for r in effects.values()), 'repeated_acknowledgments': acknowledgments,
                              'proven': proven, 'uncertain': uncertain, 'failed': failed, 'contradictory': contradictory})
        statuses = [(performance.get(key[1]) or {}).get('status') for key in keys]
        verified = sum(status in ('delivered', 'repaired') for status in statuses)
        delivered_requests += verified > 0
        # The origin is request-level: the declared origins of all the request's root outcomes, and the same distinct
        # command units AT04 uses (a command seen with conflicting origins is unknown and never authenticates a human).
        all_roles = {key: _request_role(key, found[key], found, decided)[0] for key in members[request]}
        declared = set().union(*(found[key]['origins'] for key, role in all_roles.items() if role == 'root'))
        authenticated = _human_authenticated(request, command_cache[request])
        if not declared:
            origin, why = ('manual', None) if authenticated else ('unknown', 'not_declared')
        elif len(declared) > 1:
            origin, why = 'unknown', 'conflicting_origin'
        else:
            origin = next(iter(declared))
            why = None
            if origin == 'manual' and not authenticated:
                origin, why = 'unknown', 'manual_not_authenticated'
            elif origin == 'unknown':
                why = 'declared_unknown'
        origin_counts[origin] += 1
        if why:
            origin_unknown[why] += 1
        resumed = sum(len(sessions) > 1 for key in keys for sessions in found[key]['attempt_sessions'].values())
        totals.update({
            'requests': 1, 'intents': len(intents), 'intents_beyond_origin': len(intents - {request[1]}), 'outcomes': len(keys),
            'root_outcomes': len(roots), 'child_outcomes': len(children), 'fork_outcomes': sum(roles[key][0] == 'fork' for key in keys),
            'repair_outcomes': len(repairs), 'attempts': attempts, 'retries': retries,
            'child_attempts': sum(len(found[key]['attempts']) for key in children), 'repair_attempts': sum(len(found[key]['attempts']) for key in repairs),
            'outcomes_without_attempt_id': sum(not found[key]['attempts'] for key in keys), 'resumed_attempts': resumed,
            'commands': len(commands), 'scoped_results': sum(len(found[key]['results']) for key in keys),
            'reviews': sum(len(found[key]['reviews']) for key in keys), 'effects': len(effects)})
        gaps.update(request_gaps)
        for key in keys:
            evidence.update(found[key]['evidence'])
        ordered_ids = sorted(key[1] for key in keys)
        rows.append({'request_id': request[1], 'producer': request[0], 'anchor_at': anchor, 'origin': origin, 'origin_reason': why,
                     'outcomes': len(keys), 'root_outcomes': len(roots), 'child_outcomes': len(children), 'repair_outcomes': len(repairs),
                     'attempts': attempts, 'retries': retries, 'effects': len(effects), 'proven_effects': proven, 'uncertain_effects': uncertain,
                     'verified_delivered_outcomes': verified, 'gaps': sorted(request_gaps),
                     'outcome_ids': ordered_ids[:REQUEST_OUTCOME_IDS], 'outcome_ids_truncated': len(ordered_ids) > REQUEST_OUTCOME_IDS})
    # Outcomes first seen in the window that reach no request: each keeps one reason, so the reasons partition them.
    orphans = []
    for key, (request, gap) in decided.items():
        item = found[key]
        if request is None and start_at <= item['first_at'] < end_at and not excluded_reason(item):
            orphans.append((key, gap, item))
            evidence.update(item['evidence'])
            effect_totals['effects_without_request'] += len(item['effects'])
    orphan_reasons = Counter(gap for _key, gap, _item in orphans)
    gaps.update(orphan_reasons)
    shared_targets = {target: effects for target, effects in targets.items() if len(effects) > 1}
    effects_block = {key: effect_totals.get(key, 0) for key in ('effects', 'receipts', 'repeated_acknowledgments', 'proven', 'failed', 'uncertain',
                                                               'contradictory', 'effects_without_target', 'effects_without_request')}
    effects_block.update({'targets': len(targets), 'targets_with_multiple_effects': len(shared_targets),
                          'effects_on_shared_targets': sum(len(effects) for effects in shared_targets.values()),
                          'basis': 'distinct producer effect_id; confirmed by a succeeded, applied, ok, done, published, delivered or passed '
                                   'status, failed by failed, red or rejected, otherwise uncertain. Uncertain dispatches are never proven.'})
    conflicts = _event_conflicts(connection, as_of)
    rows.sort(key=lambda row: (-row['anchor_at'].timestamp(), row['producer'], row['request_id']))
    limit = parsed['detail_limit']
    detail = []
    for row in rows[:limit]:
        detail.append({**row, 'anchor_at': _feedback_iso(row['anchor_at']), 'local_date': row['anchor_at'].astimezone(zone).date().isoformat()})
    orphans.sort(key=lambda entry: (-entry[2]['first_at'].timestamp(), entry[0]))
    identities = {name: totals.get(name, 0) for name in (
        'requests', 'intents', 'intents_beyond_origin', 'outcomes', 'root_outcomes', 'child_outcomes', 'fork_outcomes', 'repair_outcomes',
        'attempts', 'retries', 'child_attempts', 'repair_attempts', 'outcomes_without_attempt_id', 'resumed_attempts', 'commands',
        'scoped_results', 'reviews', 'effects')}
    return {
        'status': 'observed', 'version': REQUEST_LINEAGE_VERSION, 'definition': REQUEST_LINEAGE_DEFINITION,
        'anchor': 'the earliest receipt, timed at or before as_of, of any outcome that belongs to the request', 'basis': REQUEST_LINEAGE_BASIS,
        'population': population, 'eligible': len(rows), 'excluded': sum(excluded.values()), 'excluded_by_reason': dict(sorted(excluded.items())),
        'requests_digest': _digest(f'{row["producer"]}\x1f{row["request_id"]}' for row in rows),
        'filter': _filter_block(members, eligible, filters),
        'identities': identities, 'effects': effects_block,
        'delivery': {'requests_with_verified_delivery': delivered_requests,
                     'verified_delivered_outcomes': sum(row['verified_delivered_outcomes'] for row in rows),
                     'requests_without_verified_delivery': len(rows) - delivered_requests,
                     'basis': 'task-owner timing or the exact OA Run proof per outcome (performance); a missing link is unknown, not a failure'},
        'origin': {'by_origin': origin_counts, 'unknown_by_reason': dict(sorted(origin_unknown.items())),
                   'basis': 'the producer request_origin on the request\'s root outcomes; manual also needs a distinct command (AT04\'s '
                            'command units) whose only origin is human-authenticated and which carries the request\'s intent. A command '
                            'seen with conflicting origins is unknown, and a command parent alone never authenticates a human.'},
        'outcomes_without_request': {
            'total': len(orphans), 'by_reason': dict(sorted(orphan_reasons.items())),
            'detail': [{'producer': key[0], 'outcome_id': key[1], 'reason': gap, 'first_seen_at': _feedback_iso(item['first_at'])}
                       for key, gap, item in orphans[:limit]],
            'omitted': max(0, len(orphans) - limit)},
        'gaps': {'by_reason': dict(sorted(gaps.items())), 'event_id_conflicts': conflicts,
                 'orphan_receipts': sum(item['receipts'] for _key, _gap, item in orphans),
                 'receipts_without_outcome': None, 'receipts_without_outcome_reason': 'outside_the_shared_receipt_pass',
                 'detail': ('event_id_conflicts counts distinct conflicting deliveries recorded at or before as_of (not limited to the read '
                            'dates); the stored original is kept. '
                            'orphan_receipts counts the receipts of outcomes first seen in the window that reach no request. Receipts that '
                            'name no outcome cannot reach a request and are not read here.')},
        'optional_evidence': {'receipts_with': {field: evidence.get(field, 0) for field in outcomes.EVIDENCE_FIELDS
                                                if field not in ('parent_outcome_id', 'child_kind', 'request_origin', 'effect_id', 'destination_digest')},
                              'basis': 'valid optional values on receipts of the eligible requests and of outcomes without a request; '
                                       'invalid values were dropped at ingestion and count as absent'},
        'detail': detail,
        'truncation': {'total': len(rows), 'shown': len(detail), 'omitted': len(rows) - len(detail), 'limit': limit,
                       'order': 'anchor_at descending, then producer and request_id ascending'},
    }


# --------------------------------------------------------------------------- AT03 workflow comparison
WORKFLOW_COMPARISON_VERSION = 1
WORKFLOW_COMPARISON_DEFINITION = 'docs/OUTCOME_ADAPTER.md#workflow-comparison-2026-12-16-at03'
WORKFLOW_MULTIPLE = 'multiple'
WORKFLOW_UNKNOWN = 'unknown'
WORKFLOW_CHANNELS = ('text', 'voice', 'dictation', 'mobile', 'handoff')
_CLIENT_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9 ._-]{0,63}')
_MODEL_RE = re.compile(r'[A-Za-z0-9][A-Za-z0-9._:/@\[\]-]{0,127}')
_EFFORT_RE = re.compile(r'[a-z][a-z0-9_-]{0,31}')
WORKFLOW_GROUP_KEY = ('workflow_family', 'originating_system', 'provider', 'client', 'execution_environment', 'channel')
WORKFLOW_DIMENSIONS = {
    'workflow_family': ('declared', 'the producer workflow_kind (workflow.id) on the request\'s root outcomes, mapped by the versioned '
                                    'family mapping; a valid kind outside the mapping is unknown (unmapped_kind), never guessed'),
    'originating_system': ('declared', 'the receipt producer that owns the request'),
    'environment': ('declared', 'the receipt environment (personal or work)'),
    'provider': ('declared', 'the receipt vendor; the provider, which is not the client'),
    'client': ('declared', 'the receipt client the producer recorded; the client, which is not the provider'),
    'requested_model': ('declared', 'model on the root outcomes\' outcome.started receipts: the producer\'s requested setting'),
    'requested_effort': ('declared', 'effort on the root outcomes\' outcome.started receipts: the producer\'s requested setting'),
    'observed_model': ('observed', 'models the provider transcripts of the request\'s bound native sessions recorded at or before as_of; '
                                   'more than one (a model switch or mixed sessions) is multiple. Session-level models count only for a '
                                   'session last observed by as_of; otherwise only turns started by then count, and without them the '
                                   'value is unknown (not_reconstructable_at_cutoff)'),
    'observed_effort': ('observed', 'effort the provider transcripts of the bound sessions recorded per turn, for turns started at or '
                                    'before as_of'),
    'observed_client': ('observed', 'client the provider transcripts of the bound sessions recorded at or before as_of, by the same '
                                    'session and turn rule as observed_model'),
    'host': ('declared', 'receipt host_os: where the provider process ran, never the working-directory filesystem'),
    'execution_environment': ('derived', 'the bound sessions\' working directories (a drive-letter or UNC path ran on Windows, a POSIX '
                                         'path on WSL); independent of the transcript folder and host'),
    'channel': ('declared', 'explicit receipt channel evidence only (text, voice, dictation, mobile, handoff); never derived from '
                            'host, client platform, model or prose'),
    'folder_project': ('observed', 'the folder (working-directory registry) project of the bound sessions; ad-hoc is an unmapped folder'),
    'oa_project': ('declared', 'the receipt project_id mapped through the explicit economics project links; an unlinked Project is '
                               'unknown (unmapped_project) and disagreeing Projects are multiple'),
    'project_attribution': ('derived', 'the existing outcome project attribution state (exact, correlated, shared, unattributed)'),
}
WORKFLOW_COMPARISON_BASIS = (
    'One row per eligible original request from the same request population as request_lineage, so retries, delegated agents and '
    'repairs never add a request. Every dimension partitions that population: a single value, multiple (distinct values are never '
    'resolved by preference) or unknown with a named reason. Requested settings (receipts) and observed choices (provider '
    'transcripts) are separate dimensions. Folder association, the OA Project overlay and the attribution state stay separate.')


def _one(values, reason):
    """(value, unknown reason): one distinct value, multiple, or unknown."""
    values = set(values)
    if not values:
        return WORKFLOW_UNKNOWN, reason
    if len(values) > 1:
        return WORKFLOW_MULTIPLE, None
    return next(iter(values)), None


def _bounded(values, pattern):
    """(valid values, any invalid): values outside ``pattern`` are not grouped and never echoed."""
    valid = {value for value in values if isinstance(value, str) and pattern.fullmatch(value)}
    return valid, len(valid) < len(values)


def _declared(values, pattern):
    valid, invalid = _bounded(values, pattern)
    if not valid:
        return WORKFLOW_UNKNOWN, 'declared_invalid' if invalid else 'not_declared'
    return _one(valid, None)


def _session_facts(connection, cache, session, as_of=None):
    """Folder, execution environment and the observed model, effort and client of one bound session at ``as_of``.

    Turn evidence (signal_turns) counts only for turns that started at or before as_of. Session-level values carry no
    time, so they count only when the session's last observation is at or before as_of; otherwise, without turn
    evidence for that value, it is not reconstructable at the cutoff (never filled from later data).
    """
    if session in cache:
        return cache[session]
    import consumer  # consumer imports this module; its session reader owns the folder and working-directory rules
    vendor, session_id = session
    # The existing restricted session reader, one session per call: folder project, execution environment and models.
    row = consumer.sessions_view(connection, [(vendor, session_id)])[0]
    facts = None
    if row['status'] == 'observed':
        last = usage.parse_timestamp(row.get('last_observed_at'))
        complete = as_of is None or (last is not None and last <= as_of)
        session_models = {m for m in row.get('models') or [] if isinstance(m, str)}
        session_clients, switches = set(), 0
        if observatory.has_table(connection, 'signal_sessions'):
            for signal in connection.execute('SELECT client, models_json, model_switches FROM signal_sessions WHERE session_id=? AND vendor=?',
                                             (session_id, vendor)):
                if signal['client']:
                    session_clients.add(str(signal['client']))
                try:
                    session_models |= {m for m in json.loads(signal['models_json'] or '[]') if isinstance(m, str)}
                except (TypeError, ValueError):
                    pass
                switches += int(signal['model_switches'] or 0)
        turn_models, turn_clients, efforts = set(), set(), set()
        if observatory.has_table(connection, 'signal_turns'):
            for turn in connection.execute('SELECT started_at, model, client, effort FROM signal_turns WHERE session_id=? AND vendor=?',
                                           (session_id, vendor)):
                started = usage.parse_timestamp(turn['started_at'])
                if as_of is not None and (started is None or started > as_of):
                    continue
                if turn['model']:
                    turn_models.add(str(turn['model']))
                if turn['client']:
                    turn_clients.add(str(turn['client']))
                if turn['effort'] is not None:
                    efforts.add(str(turn['effort']))
        facts = {'folder': str(row['project_id']), 'execution': row['execution_env'], 'efforts': efforts,
                 'models': (session_models | turn_models) if complete else turn_models,
                 'clients': (session_clients | turn_clients) if complete else turn_clients,
                 'switches': switches if complete else int(len(turn_models) > 1),
                 'models_reconstructable': complete or bool(turn_models),
                 'clients_reconstructable': complete or bool(turn_clients)}
    cache[session] = facts
    return facts


def _oa_project(projects, links, public):
    named = {project for project in projects if project}
    if not named:
        return WORKFLOW_UNKNOWN, 'no_project'
    codes = {links[project] for project in named if project in links}
    unmapped = named - set(links)
    if len(codes) > 1 or (codes and unmapped):
        return WORKFLOW_MULTIPLE, None
    if codes:
        code = next(iter(codes))
        return public.get(code, code), None
    return WORKFLOW_UNKNOWN, 'unmapped_project'


def _request_values(connection, keys, found, decided, performance, fields, links, public, cache, request, *, read_sessions=True,
                    as_of=None):
    """AT03's classification of one request: {dimension: (value, unknown reason)} and the facts its counters need.

    Shared with the AT07 matched comparison so both use one unit of analysis. Without ``read_sessions`` the
    session-derived dimensions (folder, execution environment, observed model, effort and client) are not read.
    With ``as_of`` the observed settings use only evidence at or before it (see _session_facts).
    """
    roles = {key: _request_role(key, found[key], found, decided)[0] for key in keys}
    roots = [key for key in keys if roles[key] == 'root'] or list(keys)
    values = {}
    # Workflow family: each root outcome's kinds must agree, then the roots must agree.
    families, reasons = set(), set()
    kind_receipts, switch = 0, False
    for key in roots:
        item = found[key]
        kind_receipts += bool(item['workflow_kinds'])
        if len(item['workflow_kinds']) > 1:
            families.add(WORKFLOW_MULTIPLE)
        elif item['workflow_kinds']:
            family, why = outcomes.workflow_family(next(iter(item['workflow_kinds'])))
            families.add(family)
            if why:
                reasons.add(why)
        else:
            families.add(WORKFLOW_UNKNOWN)
            reasons.add('declared_invalid' if item['workflow_kind_invalid'] else 'not_declared')
    if len(families) > 1:
        values['workflow_family'] = (WORKFLOW_MULTIPLE, None)
    else:
        family = next(iter(families))
        values['workflow_family'] = (family, (sorted(reasons)[0] if reasons else None) if family == WORKFLOW_UNKNOWN else None)
    declared_definitions = {d for key in roots for d in found[key]['definitions']}
    valid_definitions, invalid_definition = _bounded(declared_definitions, outcomes.IDENTIFIER_RE)
    definition_state = ('multiple' if len(valid_definitions) > 1 else 'declared' if valid_definitions else
                        'declared_invalid' if invalid_definition else 'not_declared')
    values['originating_system'] = (request[0], None)
    values['environment'] = _one({e for key in keys for e in found[key]['environments'] if e in outcomes.ENVIRONMENTS}, 'not_declared')
    values['provider'] = _one({v for key in keys for v in found[key]['vendors'] if v in outcomes.RECEIPT_VENDORS}, 'not_declared')
    values['client'] = _declared({c for key in keys for c in found[key]['clients']}, _CLIENT_RE)
    values['requested_model'] = _declared({m for key in roots for m in found[key]['start_models']}, _MODEL_RE)
    values['requested_effort'] = _declared({e for key in roots for e in found[key]['start_efforts']}, _EFFORT_RE)
    values['host'] = _one({h for key in keys for h in found[key]['hosts'] if h in ('wsl', 'windows')}, 'not_declared')
    channels = {c for key in keys for c in found[key]['channels'] if c in outcomes.EVIDENCE_ENUMS['channel']}
    if not channels:
        values['channel'] = (WORKFLOW_UNKNOWN, 'no_source_evidence')
    elif channels == {'unknown'}:
        values['channel'] = (WORKFLOW_UNKNOWN, 'declared_unknown')
    else:
        values['channel'] = _one(channels - {'unknown'}, None)
    sessions = {session for key in keys for session in found[key]['sessions']}
    facts = [f for f in (_session_facts(connection, cache, session, as_of) for session in sorted(sessions)) if f is not None] if read_sessions else []
    no_session = 'no_bound_session' if not sessions else 'session_not_observed'
    if facts:
        values['folder_project'] = _one({f['folder'] for f in facts}, None)
        values['execution_environment'] = _one({f['execution'] for f in facts if f['execution'] != 'unknown'}, 'working_directory_unknown')
        values['observed_model'] = _declared({m for f in facts for m in f['models']}, _MODEL_RE)
        values['observed_effort'] = _declared({e for f in facts for e in f['efforts']}, _EFFORT_RE)
        values['observed_client'] = _declared({c for f in facts for c in f['clients']}, _CLIENT_RE)
        if values['observed_model'][1] == 'not_declared':
            values['observed_model'] = (WORKFLOW_UNKNOWN, 'not_observed')
        if values['observed_effort'][1] == 'not_declared':
            values['observed_effort'] = (WORKFLOW_UNKNOWN, 'not_observed')
        if values['observed_client'][1] == 'not_declared':
            values['observed_client'] = (WORKFLOW_UNKNOWN, 'not_observed')
        # A session still active after as_of whose value has no turn evidence by then cannot be read at that cutoff.
        if not all(f['models_reconstructable'] for f in facts):
            values['observed_model'] = (WORKFLOW_UNKNOWN, 'not_reconstructable_at_cutoff')
        if not all(f['clients_reconstructable'] for f in facts):
            values['observed_client'] = (WORKFLOW_UNKNOWN, 'not_reconstructable_at_cutoff')
        switch = any(f['switches'] or len(f['models']) > 1 for f in facts)
    elif read_sessions:
        for name in ('folder_project', 'execution_environment', 'observed_model', 'observed_effort', 'observed_client'):
            values[name] = (WORKFLOW_UNKNOWN, no_session)
    values['oa_project'] = _oa_project({p for key in keys for p in found[key]['projects']}, links, public)
    attributions = set()
    for key in keys:
        fact = performance.get(key[1])
        attributions.add((((fields.get(key[1]) or {}).get('performance') or {}).get('project_attribution') or 'not_classified')
                         if fact else 'not_classified')
    values['project_attribution'] = _one(attributions - {'not_classified'}, 'not_classified')
    return values, {'roles': roles, 'roots': roots, 'kind_receipts': kind_receipts, 'definition_state': definition_state, 'switch': switch}


def workflow_comparison_view(connection, parsed):
    """AT03: the request population grouped by workflow family, system and client, each classification with its evidence gap."""
    import consumer  # the existing OA Project links and public labels; consumer imports this module at load time
    as_of, start_at, end_at, filters = parsed['as_of'], parsed['start_at'], parsed['end_at'], parsed['filters']
    performance = performance_rows(connection, as_of)
    import economics  # economics imports this module at load time
    fields = read_memo(connection, ('feedback_outcome_fields', as_of), lambda: economics.outcome_fields(connection, as_of=as_of))
    found, decided = lineage(connection, as_of)
    _members, population, eligible, excluded = _lineage_requests(found, decided, start_at, end_at, filters)
    links, public = consumer._oa_project_codes(connection)
    cache = {}
    dimensions = {name: {'groups': Counter(), 'unknown_by_reason': Counter()} for name in WORKFLOW_DIMENSIONS}
    groups = {}
    definitions = Counter()
    kinds = Counter()
    switches = 0
    for request, keys, _anchor in eligible:
        values, info = _request_values(connection, keys, found, decided, performance, fields, links, public, cache, request, as_of=as_of)
        roles = info['roles']
        kinds['receipts_with_kind'] += info['kind_receipts']
        definitions[info['definition_state']] += 1
        switches += info['switch']
        for name, (value, why) in values.items():
            dimensions[name]['groups'][value] += 1
            if value == WORKFLOW_UNKNOWN:
                dimensions[name]['unknown_by_reason'][why or 'unknown'] += 1
        group_key = tuple(values[name][0] for name in WORKFLOW_GROUP_KEY)
        group = groups.setdefault(group_key, Counter())
        statuses = [(performance.get(key[1]) or {}).get('status') for key in keys]
        group.update({'requests': 1, 'outcomes': len(keys),
                      'attempts': sum(len(found[key]['attempts']) for key in keys if roles[key] == 'root'),
                      'retries': sum(max(0, len(found[key]['attempts']) - 1) for key in keys if roles[key] == 'root'),
                      'requests_with_verified_delivery': int(any(status in ('delivered', 'repaired') for status in statuses))})
    total = len(eligible)
    dimension_view = {}
    for name, (observation, basis) in WORKFLOW_DIMENSIONS.items():
        counts = dimensions[name]['groups']
        unknown = counts.get(WORKFLOW_UNKNOWN, 0)
        dimension_view[name] = {'observation': observation, 'basis': basis,
                                'groups': dict(sorted(counts.items(), key=lambda pair: (pair[0] in (WORKFLOW_UNKNOWN, WORKFLOW_MULTIPLE), pair[0]))),
                                'classified': total - unknown, 'unknown': unknown,
                                'unknown_by_reason': dict(sorted(dimensions[name]['unknown_by_reason'].items())), 'multiple': counts.get(WORKFLOW_MULTIPLE, 0)}
    family = dimension_view['workflow_family']
    family['groups'] = {name: family['groups'].get(name, 0) for name in outcomes.WORKFLOW_FAMILIES + (WORKFLOW_MULTIPLE,)}
    rows = [{**dict(zip(WORKFLOW_GROUP_KEY, key)), **{k: counts.get(k, 0) for k in ('requests', 'outcomes', 'attempts', 'retries', 'requests_with_verified_delivery')}}
            for key, counts in groups.items()]
    rows.sort(key=lambda row: (-row['requests'], tuple(str(row[name]) for name in WORKFLOW_GROUP_KEY)))
    limit = parsed['detail_limit']
    kind_receipts = kinds['receipts_with_kind']
    return {
        'status': 'observed', 'metric_id': 'feedback_workflow_comparison', 'version': WORKFLOW_COMPARISON_VERSION, 'definition': WORKFLOW_COMPARISON_DEFINITION,
        'basis': WORKFLOW_COMPARISON_BASIS,
        'mapping': {'version': outcomes.WORKFLOW_FAMILY_MAPPING_VERSION, 'families': list(outcomes.WORKFLOW_FAMILIES),
                    'unknown': 'a missing, invalid or unmapped workflow_kind; other_known is a recognised kind outside the five families'},
        'population': population, 'requests': total, 'excluded': sum(excluded.values()), 'excluded_by_reason': dict(sorted(excluded.items())),
        'requests_digest': _digest(f'{request[0]}\x1f{request[1]}' for request, _keys, _anchor in eligible),
        'dimensions': dimension_view,
        'definition_id': {'source': 'workflow_identity', 'by_state': {state: definitions.get(state, 0) for state in ('declared', 'multiple', 'declared_invalid', 'not_declared')},
                          'basis': 'the producer workflow definition, kept separate from workflow_kind; never used as a family'},
        'model_switch_requests': switches,
        'producer_support': {'workflow_kind': {'root_outcomes_with_kind': kind_receipts,
                                               'status': 'observed' if kind_receipts else 'not_emitted',
                                               'detail': ('no root outcome in the population carries workflow_kind; the producer has not emitted it '
                                                          'and the family stays unknown (not_declared)') if not kind_receipts else None}},
        'groups': rows[:limit], 'group_key': list(WORKFLOW_GROUP_KEY),
        'truncation': {'total': len(rows), 'shown': min(limit, len(rows)), 'omitted': max(0, len(rows) - limit), 'limit': limit,
                       'order': 'requests descending, then the group key ascending'},
    }


# --------------------------------------------------------------------------- AT04 human involvement and rework
# Version 2 (AT15): the authenticated intervention counts and the confirmed timer attention are retired from the restricted
# read (RETIRED_REASON); commands.by_origin stays as operator commands by sender. Observed timing is unchanged.
INVOLVEMENT_VERSION = 2
INVOLVEMENT_DEFINITION = 'docs/ATTENTION_ECONOMICS.md#human-involvement-and-rework-2026-12-16-at04'
INVOLVEMENT_METRICS = {
    'interventions': 'feedback_human_interventions',
    'attention': 'feedback_confirmed_request_attention',
    'observed': 'feedback_request_observed_timing',
}
INVOLVEMENT_METRIC_VERSIONS = {'feedback_human_interventions': 2, 'feedback_confirmed_request_attention': 2,
                               'feedback_request_observed_timing': 1}
INTERVENTION_CATEGORIES = ('correction', 'repeated-explanation', 'manual-transfer', 'intervention', 'stop', 'resume')
INTERVENTION_UNKNOWN = ('no_category', 'declared_unknown', 'conflicting_category')
# Only the operator's authenticated command or the owning coordinator may attest that a stopped interval belongs to a request.
ATTESTING_ORIGINS = frozenset({'human-authenticated', 'coordinator'})
BINDING_REJECTIONS = ('untrusted_reference', 'no_request_reference', 'unmatched_request_reference', 'ledger_unavailable', 'open',
                      'cancelled', 'overlapping', 'invalid_interval', 'unmatched', 'not_contained', 'ambiguous', 'no_request')
INTERVENTION_BASIS = (
    'One intervention is one distinct producer parent_intent_id carried by a human.intervention whose command has the single trusted '
    'actor_origin human-authenticated, inside one request and other than the request\'s own intent. Commands are distinct command_id '
    'values (else event_id): a replay counts once, and a command seen with two origins is unknown and never human. Coordinator, watcher '
    'and agent commands fanned out from the same intent add no intervention. A category (correction, repeated-explanation, '
    'manual-transfer, intervention, stop, resume) counts only from an explicit intervention_category on that intent\'s authenticated '
    'commands; otherwise the intervention is unknown-reason. A turn, repair, pause, wait or negative verdict never names a category. '
    'A request is measured only when some receipt of it carries actor_origin evidence; then zero is an observed zero, else unknown.')
ATTENTION_BASIS = (
    'Confirmed attention is the union of explicitly opted-in operator timer intervals that were stopped (completed, not cancelled or '
    'active), survived the ledger\'s overlap and validity checks, ended at or before both as_of and the attesting receipt, and are named '
    'by stopped_interval_id on a receipt of this request whose actor_origin is human-authenticated or coordinator and whose '
    'parent_intent_id is the request\'s intent or one of its authenticated intervention intents. An interval named for two requests is '
    'ambiguous and counts for neither. Time overlap, project, session or folder never join an interval to a request; unbound intervals '
    'stay at project scope. A request without a confirmed interval has unknown attention, never zero.')
OBSERVED_BASIS = (
    'Observed producer timing, not human attention: receipt span is last minus first receipt of the request at as_of; waits are closed '
    'question or waiting-disposition intervals merged per outcome; turns and sessions are distinct native identifiers the receipts name. '
    'Model time is not joined here; see the execution_timing scope.')


def _median(values):
    values = sorted(values)
    if not values:
        return None
    middle = len(values) // 2
    return values[middle] if len(values) % 2 else (values[middle - 1] + values[middle]) / 2


def _command_units(found, keys, cutoff=None):
    """Distinct commands of a request: origin (conflicts are unknown), intents and declared categories.

    With ``cutoff`` (AT07's follow-up horizon) only command receipts timed at or before it are read.
    """
    commands = {}
    for key in keys:
        times = found[key]['command_record_at']
        for index, (command, origin, intent, category) in enumerate(found[key]['command_records']):
            if cutoff is not None and times[index] > cutoff:
                continue
            entry = commands.setdefault((key[0], command), {'origins': set(), 'intents': set(), 'categories': set(), 'receipts': 0})
            entry['origins'].add(origin or 'unknown')
            entry['receipts'] += 1
            if intent:
                entry['intents'].add(intent)
            if category:
                entry['categories'].add(category)
    for entry in commands.values():
        entry['origin'] = next(iter(entry['origins'])) if len(entry['origins']) == 1 else 'unknown'
        entry['conflicting_origin'] = len(entry['origins']) > 1
    return commands


def _intervention_units(request, commands):
    """Authenticated human intents beyond the request's own, each with its categories; and owner-less categories."""
    units, owned_categories, ownerless = {}, 0, 0
    for (producer, command), entry in commands.items():
        if entry['origin'] != 'human-authenticated':
            ownerless += bool(entry['categories'])
            continue
        for intent in entry['intents'] or {command}:
            if (producer, intent) == request:
                owned_categories += bool(entry['categories'])
                continue
            unit = units.setdefault((producer, intent), {'categories': set(), 'commands': set()})
            unit['categories'] |= entry['categories']
            unit['commands'].add(command)
    return units, owned_categories, ownerless


def _unit_category(categories):
    if not categories:
        return None, 'no_category'
    if len(categories) > 1:
        return None, 'conflicting_category'
    category = next(iter(categories))
    return (None, 'declared_unknown') if category == 'unknown' else (category, None)


def _ledger_lookup(attention, interval_id):
    """None when the interval is a stopped, valid ledger interval; otherwise the rejection reason."""
    if attention.get('active_event_id') == interval_id:
        return 'open'
    if interval_id in attention['intervals']:
        return None
    return attention['excluded'].get(interval_id, 'unmatched')


def involvement_view(connection, parsed, *, attention=None):
    """AT04: attributable human interventions per request, confirmed request attention and observed timing, kept apart."""
    as_of, zone, start_at, end_at = parsed['as_of'], parsed['zone'], parsed['start_at'], parsed['end_at']
    found, decided = lineage(connection, as_of)
    filters = parsed['filters']
    members, population, eligible, excluded = _lineage_requests(found, decided, start_at, end_at, filters)
    ledger_read = isinstance(attention, dict) and attention.get('status') == 'read'
    ledger_status = 'read' if ledger_read else attention.get('status', 'unavailable') if isinstance(attention, dict) else 'not_provided'
    ledger_reason = attention.get('reason') if isinstance(attention, dict) else 'not_provided'
    # A timer that was never used (no ledger records) or holds no valid stopped interval by as_of measures nothing: its
    # attention is unknown (null), never an observed zero. A used timer makes a zero a measured zero.
    timer_used = ledger_read and any(i['ended_at'] <= as_of for i in attention['intervals'].values())
    if ledger_read and not timer_used:
        ledger_reason = 'no_timer_ledger' if attention.get('ledger_records') == 0 else 'no_valid_stopped_interval'

    # Intent -> requests, over every request (not only the window), so an intent or interval shared by two requests is ambiguous.
    command_cache, unit_owners = _intervention_owners(connection, as_of)

    def references(request, keys):
        """(interval id, reason or None, receipt time) for each stopped-interval reference on the request's receipts."""
        units = _intervention_units(request, command_cache[request])[0]
        valid_intents = {request[1]} | {intent for (_producer, intent) in units}
        output = []
        for key in keys:
            for interval, actor, intent, at in found[key]['bindings']:
                if actor not in ATTESTING_ORIGINS:
                    output.append((interval, 'untrusted_reference', at))
                elif not intent:
                    output.append((interval, 'no_request_reference', at))
                elif intent not in valid_intents:
                    output.append((interval, 'unmatched_request_reference', at))
                else:
                    output.append((interval, None, at))
        return output

    interval_owners = defaultdict(set)
    request_refs = {}
    for request, keys in members.items():
        refs = request_refs[request] = references(request, keys)
        for interval, reason, _at in refs:
            if reason is None:
                interval_owners[interval].add(request)

    by_category = {name: 0 for name in INTERVENTION_CATEGORIES}
    unknown_by_reason = {name: 0 for name in INTERVENTION_UNKNOWN}
    commands_by_origin = Counter()
    totals = Counter()
    rejected = Counter()
    confirmed_ids = set()
    spans, rows = [], []
    for request, keys, anchor in eligible:
        commands = command_cache[request]
        units, owned_categories, ownerless = _intervention_units(request, commands)
        for entry in commands.values():
            commands_by_origin[entry['origin']] += 1
        measured = any(found[key]['origin_observed'] for key in keys)
        counted = 0
        request_categories = Counter()
        for unit, data in units.items():
            if len(unit_owners[unit]) > 1:
                totals['interventions_in_multiple_requests'] += 1
                continue
            counted += 1
            category, why = _unit_category(data['categories'])
            if category:
                by_category[category] += 1
                request_categories[category] += 1
            else:
                unknown_by_reason[why] += 1
                request_categories['unknown'] += 1
        totals.update({'commands': len(commands), 'command_receipts': sum(e['receipts'] for e in commands.values()),
                       'commands_with_conflicting_origin': sum(e['conflicting_origin'] for e in commands.values()),
                       'categories_on_request_intent': owned_categories, 'categories_without_authenticated_owner': ownerless})
        if measured:
            totals['measured_requests'] += 1
            totals['interventions'] += counted
            totals['requests_with_interventions'] += counted > 0
            totals['requests_measured_zero'] += counted == 0
        # Attention: one union of distinct confirmed intervals for the request.
        request_intervals = {}
        for interval, reason, at in request_refs[request]:
            totals['interval_references'] += 1
            if reason is None:
                if not ledger_read:
                    reason = 'ledger_unavailable'
                else:
                    reason = _ledger_lookup(attention, interval)
                    if reason is None:
                        stopped = attention['intervals'][interval]
                        if stopped['ended_at'] > as_of or stopped['ended_at'] > at:
                            reason = 'not_contained'
                        elif len(interval_owners[interval]) > 1:
                            reason = 'ambiguous'
            if reason:
                rejected[reason] += 1
            elif interval in request_intervals:
                totals['repeated_attestations'] += 1
            else:
                request_intervals[interval] = attention['intervals'][interval]
        confirmed_ids.update(request_intervals)
        attention_seconds = sum(i['seconds'] for i in request_intervals.values()) if request_intervals else None
        if request_intervals:
            totals['requests_with_confirmed_attention'] += 1
            totals['confirmed_seconds'] += attention_seconds
            totals['confirmed_intervals'] += len(request_intervals)
        # Observed producer timing (never attention).
        first = min(found[key]['first_at'] for key in keys)
        last = max(found[key]['last_at'] for key in keys)
        span = (last - first).total_seconds()
        spans.append(span)
        waits = [_waiting(found[key]['wait_rows']) for key in keys if found[key]['wait_rows']]
        wait_seconds = sum(w for w, _open in waits if w is not None) if any(w is not None for w, _open in waits) else None
        totals['open_waits'] += sum(open_count for _w, open_count in waits)
        if wait_seconds is not None:
            totals['requests_with_closed_waits'] += 1
            totals['closed_wait_seconds'] += wait_seconds
        turns = set().union(*(found[key]['turns'] for key in keys))
        sessions = set().union(*(found[key]['sessions'] for key in keys))
        totals['native_turns'] += len(turns)
        totals['bound_sessions'] += len(sessions)
        rows.append({'request_id': request[1], 'producer': request[0], 'anchor_at': anchor, 'measured': measured,
                     'interventions': counted if measured else None, 'by_category': dict(sorted(request_categories.items())),
                     'commands': len(commands), 'confirmed_attention_seconds': attention_seconds,
                     'confirmed_intervals': len(request_intervals), 'receipt_span_seconds': span, 'closed_wait_seconds': wait_seconds,
                     'native_turns': len(turns), 'bound_sessions': len(sessions)})
    # Bindings on outcomes that reach no request cannot name an exact request.
    for key, (request, _gap) in decided.items():
        item = found[key]
        if request is None and start_at <= item['first_at'] < end_at and item['bindings']:
            rejected['no_request'] += len(item['bindings'])
            totals['interval_references'] += len(item['bindings'])
    # Project scope: stopped, valid intervals that ended in the window at or before as_of and confirmed for no request. Timer
    # intervals carry the project code, so a project filter keeps only the code its receipt project_id is explicitly linked to.
    project_scope, project_scope_reason, scope_code = None, None if timer_used else ledger_reason, None
    if timer_used and 'project_id' in filters:
        import consumer  # the existing explicit OA Project links; consumer imports this module at load time
        scope_code = consumer._oa_project_codes(connection)[0].get(filters['project_id'])
        if scope_code is None:
            project_scope_reason = 'project_filter_not_linked'
    if timer_used and project_scope_reason is None:
        unbound = [i for event_id, i in attention['intervals'].items()
                   if event_id not in confirmed_ids and start_at <= i['ended_at'] < end_at and i['ended_at'] <= as_of
                   and (scope_code is None or i['project_id'] == scope_code)]
        by_project = Counter()
        for i in unbound:
            by_project[i['project_id']] += i['seconds']
        project_scope = {'intervals': len(unbound), 'seconds': sum(i['seconds'] for i in unbound), 'seconds_by_project': dict(sorted(by_project.items())),
                         'basis': 'stopped timer intervals that ended in the window and were confirmed for no request; the timer is project-only, '
                                  'so this time is never assigned to a request, outcome or session'}
    measured_requests = totals['measured_requests']
    numerator = totals['interventions']
    rows.sort(key=lambda row: (-row['anchor_at'].timestamp(), row['producer'], row['request_id']))
    limit = parsed['detail_limit']
    detail = [{**row, 'anchor_at': _feedback_iso(row['anchor_at']), 'local_date': row['anchor_at'].astimezone(zone).date().isoformat()}
              for row in rows[:limit]]
    confirmed = totals['requests_with_confirmed_attention']
    return {
        'status': 'observed', 'version': INVOLVEMENT_VERSION, 'definition': INVOLVEMENT_DEFINITION,
        'metric_ids': dict(INVOLVEMENT_METRICS), 'metric_versions': dict(INVOLVEMENT_METRIC_VERSIONS),
        'population': population, 'eligible': len(eligible), 'excluded': sum(excluded.values()), 'excluded_by_reason': dict(sorted(excluded.items())),
        'requests_digest': _digest(f'{request[0]}\x1f{request[1]}' for request, _keys, _anchor in eligible),
        'interventions': {
            'numerator': numerator if measured_requests else None, 'denominator': measured_requests,
            'per_measured_request': round(numerator / measured_requests, 4) if measured_requests else None,
            'eligible_requests': len(eligible), 'requests_unmeasured': len(eligible) - measured_requests,
            'requests_with_interventions': totals['requests_with_interventions'], 'requests_measured_zero': totals['requests_measured_zero'],
            'by_category': by_category, 'unknown_reason': sum(unknown_by_reason.values()), 'unknown_by_reason': unknown_by_reason,
            'interventions_in_multiple_requests': totals['interventions_in_multiple_requests'],
            'categories_on_request_intent': totals['categories_on_request_intent'],
            'categories_without_authenticated_owner': totals['categories_without_authenticated_owner'],
            'commands': {'distinct': totals['commands'], 'receipts': totals['command_receipts'], 'by_origin': dict(sorted(commands_by_origin.items())),
                         'conflicting_origin': totals['commands_with_conflicting_origin']},
            'deduplication': 'distinct (producer, parent_intent_id) of human-authenticated commands per request, excluding the request\'s own '
                             'intent (a command without an intent is its own unit); commands by distinct command_id; an intent named in two '
                             'requests counts for neither',
            'basis': INTERVENTION_BASIS},
        'attention': {
            'status': 'observed' if timer_used else 'not_observed' if ledger_read else ledger_status,
            'ledger': {'status': ledger_status, 'reason': ledger_reason},
            'confirmed': {'seconds': totals['confirmed_seconds'] if timer_used else None, 'intervals': totals['confirmed_intervals'],
                          'requests': confirmed},
            'coverage': {'requests_with_confirmed_attention': confirmed, 'eligible_requests': len(eligible),
                         'requests_unknown': len(eligible) - confirmed},
            'references': {'total': totals['interval_references'], 'accepted': totals['confirmed_intervals'] + totals['repeated_attestations'],
                           'repeated_attestations': totals['repeated_attestations'],
                           'rejected_by_reason': {name: rejected.get(name, 0) for name in BINDING_REJECTIONS}},
            'project_scope': project_scope, 'project_scope_reason': project_scope_reason,
            'project_scope_filter': {'project_id': filters.get('project_id'), 'project_code_linked': scope_code is not None}
                                    if 'project_id' in filters else None,
            'not_attention': ['receipt spans', 'waits', 'turns', 'model time', 'session elapsed time'],
            'basis': ATTENTION_BASIS},
        'observed': {
            'receipt_span_seconds': {'total': sum(spans), 'median': _median(spans), 'requests': len(spans)},
            'waits': {'closed_seconds': totals['closed_wait_seconds'] if totals['requests_with_closed_waits'] else None,
                      'requests_with_closed_waits': totals['requests_with_closed_waits'], 'open_waits': totals['open_waits']},
            'native_turns': totals['native_turns'], 'bound_sessions': totals['bound_sessions'],
            'model_time': {'seconds': None, 'reason': 'not_joined_here; see the execution_timing scope'},
            'basis': OBSERVED_BASIS},
        'not_inferred': ['time saved', 'voice or channel from prose', 'attention from overlap, session span, turns or project'],
        'detail': detail,
        'truncation': {'total': len(rows), 'shown': len(detail), 'omitted': len(rows) - len(detail), 'limit': limit,
                       'order': 'anchor_at descending, then producer and request_id ascending'},
    }


# --------------------------------------------------------------------------- AT05 result evidence
# Version 2 (AT15): the accepted, needs-changes and benefit stages, the verdicts, corrections and feedback counts are retired from
# the restricted read (RETIRED_REASON); produced, delivered, verified and used are unchanged.
RESULT_EVIDENCE_VERSION = 2
RESULT_EVIDENCE_DEFINITION = 'docs/OUTCOME_ADAPTER.md#result-evidence-2026-12-16-at05'
RESULT_EVIDENCE_METRICS = {'stages': 'feedback_result_stages', 'verdicts': 'feedback_result_verdicts'}
RESULT_EVIDENCE_METRIC_VERSIONS = {'feedback_result_stages': 2, 'feedback_result_verdicts': 2}
RESULT_EVIDENCE_KINDS = frozenset({'result.produced', 'check.result', 'publication.result', 'review.recorded', 'feedback.recorded'})
RESULT_FACTS = ('produced', 'delivered', 'verified', 'used', 'accepted', 'needs_changes', 'benefit')
# Every state a fact can take, and the ones that are evidence (the rest are unknown for coverage).
RESULT_FACT_STATES = {
    'produced': ('observed', 'failed', 'unknown'),
    'delivered': ('verified', 'failed', 'stopped', 'missing_boundary', 'invalid_boundary', 'conflicting_link', 'ambiguous_attempts',
                  'missing_link', 'not_classified'),
    'verified': ('passed', 'failed', 'unknown'),
    'used': ('used', 'not-used', 'unknown'),
    'accepted': ('accepted', 'needs-changes', 'conflicting', 'unanswered'),
    'needs_changes': ('observed', 'not_observed'),
    'benefit': ('stated', 'not-stated', 'conflicting', 'unauthenticated', 'unknown'),
}
RESULT_FACT_OBSERVED = {
    'produced': {'observed', 'failed'}, 'delivered': {'verified', 'failed', 'stopped', 'missing_boundary'},
    'verified': {'passed', 'failed'}, 'used': {'used', 'not-used'}, 'accepted': {'accepted', 'needs-changes', 'conflicting'},
    'needs_changes': {'observed'}, 'benefit': {'stated', 'not-stated'},
}
# Outcome delivery states, strongest first; a request takes the first state any of its outcomes has.
DELIVERY_OUTCOME_STATES = ('verified', 'repaired', 'failed', 'stopped', 'missing_boundary', 'invalid_boundary', 'conflicting_link',
                           'ambiguous_attempts', 'missing_link', 'not_classified')
RESULT_FAILED = frozenset({'failed', 'red', 'rejected'})
VERDICT_NOT_COUNTED = ('no_verdict', 'no_actor_origin', 'non_human_origin', 'basis_not_human')
RESULT_VERSION_LIMIT = 10
RESULT_HISTORY_LIMIT = 10
RESULT_FACT_BASIS = {
    'produced': 'result.produced receipts at or before as_of; a failed status alone is failed. Versions are the producer result_version, '
                'else the full commit; a draft is a produced artifact and nothing more.',
    'delivered': 'the established performance projection: linked owner task timing (linked_task) or the exact single-attempt OA Run proof '
                 '(oa_run_proof). Without either, more than one attempt is ambiguous_attempts (the single-attempt fallback cannot apply), '
                 'otherwise missing_link. An acknowledgment, notification, check or disposition is never delivery.',
    'verified': 'the latest automated check.result per outcome (passed, ok, green or succeeded passes; failed or red fails); a request '
                'passes when any outcome\'s latest check passes. Never acceptance or delivery.',
    'used': 'explicit producer observed_use per use_id (else event): the latest value per identity. Use never implies acceptance or value.',
    'accepted': 'the current explicit verdict of an authenticated human (review.recorded with verdict, acceptance_basis human and '
                'actor_origin human-authenticated), deduplicated by feedback_id. A verdict on a later-produced version supersedes an '
                'earlier version\'s verdict, which is kept as a snapshot; disagreeing verdicts on one version are a conflict. No verdict '
                'is unanswered, never a rejection.',
    'needs_changes': 'any authenticated needs-changes verdict, current or superseded; a correction or repair is not a verdict.',
    'benefit': 'explicit benefit on a human-authenticated receipt, latest per feedback_id (else event). A benefit on any other receipt '
               'is unauthenticated and not counted. Never inferred from use, delivery or acceptance.',
}
RESULT_EVIDENCE_BASIS = (
    'One row per AT02 request (same population, cutoff, filters and requests_digest as request_lineage). Each stage is an independent '
    'fact with its own basis, time, version and coverage; no stage is inferred from another, and the counts are not an ordered funnel. '
    'The established performance projection, its status, review and UTC date rules are read, never changed.')


def _result_version(r):
    version = outcomes.evidence_value('result_version', r.get('result_version'))
    if version:
        return version
    commit = r.get('commit')
    return commit if isinstance(commit, str) and re.fullmatch(r'[0-9a-f]{40}(?:[0-9a-f]{24})?', commit) else None


def _owner_delivery(connection, as_of):
    return read_memo(connection, ('result_owner_outcomes', as_of), lambda: execution_timing.owner_outcomes(connection, as_of))


def _outcome_delivery(key, item, performance, owner):
    fact = performance.get(key[1])
    if fact is None:
        return 'not_classified'
    status, reason = fact['status'], fact['reason']
    if status in ('delivered', 'repaired'):
        return 'verified' if status == 'delivered' else 'repaired'
    if status == 'failed':
        return 'failed'
    if status == 'incomplete':
        return 'stopped' if reason == 'stopped' else 'missing_boundary'
    if reason == 'conflicting_delivery_link':
        return 'conflicting_link'
    if reason == 'missing_delivery_link':
        return 'ambiguous_attempts' if len(item['attempts']) > 1 else 'missing_link'
    return 'invalid_boundary'


def _latest(entries):
    """The latest (at, value) of each identity: entries are (identity, at, value) in ledger order."""
    latest = {}
    for identity, at, value in entries:
        if identity not in latest or at >= latest[identity][0]:
            latest[identity] = (at, value)
    return latest


def _request_evidence(keys, found, performance, owners, end_at):
    """The seven independent facts of one request, plus its verdict history, deduplicated identities and counters."""
    counters = Counter()
    not_counted = Counter()
    produced, checks, uses, benefits = [], {}, [], []
    verdict_receipts, feedback_ids = [], set()
    version_born = {}
    for key in keys:
        item = found[key]
        producer, oid = key
        for at, r in item['result_rows']:
            kind = r.get('kind')
            identity = (producer, str(r.get('feedback_id') or r.get('event_id')))
            if kind == 'result.produced':
                version = _result_version(r)
                failed = r.get('status') in RESULT_FAILED
                produced.append((at, oid, version, failed))
                if version is not None and not failed:
                    version_born.setdefault((oid, version), at)
            elif kind == 'check.result':
                status = r.get('status')
                if status in outcomes.CHECKS_PASSED or status in outcomes.CHECKS_FAILED:
                    prior = checks.get(oid)
                    if prior is None or at >= prior[0]:
                        checks[oid] = (at, status in outcomes.CHECKS_PASSED, _result_version(r))
            elif kind == 'feedback.recorded':
                feedback_ids.add(identity)
            if kind == 'review.recorded':
                if r.get('verdict') is None:
                    not_counted['no_verdict'] += 1
                elif outcomes.evidence_value('actor_origin', r.get('actor_origin')) is None:
                    not_counted['no_actor_origin'] += 1
                elif r.get('actor_origin') != 'human-authenticated':
                    not_counted['non_human_origin'] += 1
                elif r.get('acceptance_basis') != 'human':
                    not_counted['basis_not_human'] += 1
                else:
                    verdict_receipts.append((identity, at, oid, outcomes.evidence_value('result_version', r.get('result_version')), r['verdict']))
            use = outcomes.evidence_value('observed_use', r.get('observed_use'))
            # On a reference (a valid upstream_outcome_id) observed_use qualifies that AT06 link's use of the upstream result,
            # never a use of this request's own result.
            if use in ('used', 'not-used') and not outcomes.evidence_value('upstream_outcome_id', r.get('upstream_outcome_id')):
                uses.append(((producer, str(outcomes.evidence_value('use_id', r.get('use_id')) or r.get('event_id'))), at, use))
            benefit = outcomes.evidence_value('benefit', r.get('benefit'))
            if benefit in ('stated', 'not-stated'):
                benefits.append((identity, at, benefit, r.get('actor_origin') == 'human-authenticated'))
    # Produced.
    good = [entry for entry in produced if not entry[3]]
    versions = []
    for at, _oid, version, _failed in sorted(good, key=lambda entry: entry[0]):
        if version is not None and version not in versions:
            versions.append(version)
    produced_fact = {'state': 'observed' if good else 'failed' if produced else 'unknown', 'basis': 'result.produced',
                     'at': _feedback_iso(min(entry[0] for entry in (good or produced))) if produced else None,
                     'versions': versions[:RESULT_VERSION_LIMIT], 'versions_truncated': len(versions) > RESULT_VERSION_LIMIT}
    counters['produced_versions'] = len({(oid, version) for _at, oid, version, failed in good if version is not None})
    # Delivered: the performance projection per outcome, strongest state for the request.
    outcome_states = {key: _outcome_delivery(key, found[key], performance, owners) for key in keys}
    request_state = next(state for state in DELIVERY_OUTCOME_STATES if state in outcome_states.values())
    delivered_keys = [key for key, state in outcome_states.items() if state in ('verified', 'repaired')]
    bases = {(owners.get(key) or {}).get('basis') for key in delivered_keys} - {None}
    ends = [owner.get('end') or owner.get('start') for key in delivered_keys if (owner := owners.get(key))]
    repaired_targets = {target for key in keys if outcome_states[key] == 'repaired'
                        for target, fields in found[key]['links'].items() if 'repair_of' in fields}
    acknowledged = any(cls == 'confirmed' for key in keys for receipts in found[key]['effects'].values() for cls, _ in receipts)
    delivered_versions = sorted({version for at, oid, version, failed in good if version and (keys[0][0], oid) in delivered_keys})
    delivered_fact = {
        'state': 'verified' if request_state == 'repaired' else request_state,
        'basis': (next(iter(bases)) if len(bases) == 1 else 'mixed' if bases else None) if delivered_keys else None,
        'at': _feedback_iso(min(ends)) if ends else None,
        'versions': delivered_versions[:RESULT_VERSION_LIMIT],
        'repaired': 'repaired' in outcome_states.values(),
        'failed_outcomes': sum(state == 'failed' for state in outcome_states.values()),
        'acknowledged_without_verified_delivery': acknowledged and not delivered_keys,
        'outcomes_by_state': dict(sorted(Counter(outcome_states.values()).items())),
    }
    counters['original_failures_preserved'] = sum(1 for key, state in outcome_states.items()
                                                  if state == 'failed' and key[1] in repaired_targets)
    counters['unverified_repairs'] = sum(bool((performance.get(key[1]) or {}).get('repair_gap')) for key in keys)
    # Verified (automated checks).
    passed = [entry for entry in checks.values() if entry[1]]
    latest_check = max(passed or checks.values(), key=lambda entry: entry[0]) if checks else None
    verified_fact = {'state': 'passed' if passed else 'failed' if checks else 'unknown', 'basis': 'automated_check',
                     'at': _feedback_iso(latest_check[0]) if latest_check else None, 'version': latest_check[2] if latest_check else None}
    # Used.
    latest_use = _latest(uses)
    used_values = {value for _at, value in latest_use.values()}
    used_state = 'used' if 'used' in used_values else 'not-used' if used_values else 'unknown'
    used_at = [at for at, value in latest_use.values() if value == used_state]
    used_fact = {'state': used_state, 'basis': 'producer_observed_use', 'at': _feedback_iso(min(used_at)) if used_at else None,
                 'uses': sum(value == 'used' for _at, value in latest_use.values())}
    # Verdicts: one identity per feedback_id; a version per (outcome, declared version or the outcome's single version at review time).
    identities = {}
    for identity, at, oid, version, verdict in verdict_receipts:
        if version is None:
            born = [v for (o, v), when in version_born.items() if o == oid and when <= at]
            version = born[0] if len(born) == 1 else None
        entry = identities.setdefault(identity, {'at': at, 'last_at': at, 'key': (oid, version), 'verdicts': set(), 'receipts': 0})
        entry['verdicts'].add(verdict)
        entry['receipts'] += 1
        entry['last_at'] = max(entry['last_at'], at)
    by_version = {}
    for entry in identities.values():
        slot = by_version.setdefault(entry['key'], {'verdicts': set(), 'first_at': entry['at'], 'last_at': entry['last_at'], 'identities': 0})
        slot['verdicts'] |= entry['verdicts']
        slot['first_at'] = min(slot['first_at'], entry['at'])
        slot['last_at'] = max(slot['last_at'], entry['last_at'])
        slot['identities'] += 1
    order = sorted(by_version, key=lambda vk: (version_born.get(vk, by_version[vk]['first_at']), vk[0], vk[1] or ''))
    history = []
    for index, vk in enumerate(order):
        slot = by_version[vk]
        verdict = next(iter(slot['verdicts'])) if len(slot['verdicts']) == 1 else 'conflicting'
        history.append({'outcome_id': vk[0], 'version': vk[1], 'verdict': verdict, 'status': 'current' if index == len(order) - 1 else 'superseded',
                        'first_at': _feedback_iso(slot['first_at']), 'last_at': _feedback_iso(slot['last_at']), 'feedback_identities': slot['identities']})
    current = history[-1] if history else None
    accepted_fact = {'state': current['verdict'] if current else 'unanswered', 'basis': 'authenticated_human_verdict',
                     'at': current['last_at'] if current else None, 'version': current['version'] if current else None}
    asked = [entry for entry in history if entry['verdict'] == 'needs-changes'] + \
            [entry for entry in history if entry['verdict'] == 'conflicting' and 'needs-changes' in by_version[(entry['outcome_id'], entry['version'])]['verdicts']]
    needs_fact = {'state': 'observed' if asked else 'not_observed', 'basis': 'authenticated_human_verdict',
                  'at': min(entry['first_at'] for entry in asked) if asked else None, 'version': asked[-1]['version'] if asked else None}
    counters.update({'verdict_identities': len(identities), 'verdict_receipts': sum(e['receipts'] for e in identities.values()),
                     'superseded': sum(entry['status'] == 'superseded' for entry in history),
                     'conflicts': sum(entry['verdict'] == 'conflicting' for entry in history),
                     'after_window': sum(1 for _identity, at, *_rest in verdict_receipts if at >= end_at)})
    # Benefit: authenticated explicit statements only.
    trusted = _latest([(identity, at, value) for identity, at, value, authenticated in benefits if authenticated])
    trusted_values = {value for _at, value in trusted.values()}
    if trusted_values:
        benefit_state = next(iter(trusted_values)) if len(trusted_values) == 1 else 'conflicting'
    else:
        benefit_state = 'unauthenticated' if benefits else 'unknown'
    benefit_fact = {'state': benefit_state, 'basis': 'authenticated_explicit_benefit',
                    'at': _feedback_iso(min(at for at, _value in trusted.values())) if trusted else None}
    facts = {'produced': produced_fact, 'delivered': delivered_fact, 'verified': verified_fact, 'used': used_fact,
             'accepted': accepted_fact, 'needs_changes': needs_fact, 'benefit': benefit_fact}
    conflicts = [entry for entry in history if entry['verdict'] == 'conflicting']
    # Corrections are not counted here: result_evidence_view uses involvement's intervention units (one rule).
    return facts, history, outcome_states, not_counted, counters, len(feedback_ids), conflicts


RESULT_PROJECT_SCOPE = {
    'reviews': None, 'feedback': None, 'authenticated_verdicts': None, 'reason': 'outside_the_shared_receipt_pass',
    'basis': 'A review or feedback receipt that names no outcome is never assigned to a request, outcome or result version; it stays at '
             'project scope. The shared receipt pass reads only receipts that name an outcome, so this read does not count them.'}


def result_evidence_view(connection, parsed, *, performance=None):
    """AT05: per request, produced, delivered, verified, used, accepted, needs-changes and benefit as independent facts."""
    as_of, zone, start_at, end_at, filters = parsed['as_of'], parsed['zone'], parsed['start_at'], parsed['end_at'], parsed['filters']
    performance = performance if performance is not None else performance_rows(connection, as_of)
    owners = _owner_delivery(connection, as_of)
    found, decided = lineage(connection, as_of)
    members, population, eligible, excluded = _lineage_requests(found, decided, start_at, end_at, filters)
    command_cache, unit_owners = _intervention_owners(connection, as_of)
    by_state = {fact: {state: 0 for state in RESULT_FACT_STATES[fact]} for fact in RESULT_FACTS}
    outcomes_by_state = {state: 0 for state in DELIVERY_OUTCOME_STATES}
    not_counted = {reason: 0 for reason in VERDICT_NOT_COUNTED}
    totals, counters, conflicting_versions = Counter(), Counter(), []
    evidence = Counter()
    rows = []
    for request, keys, anchor in eligible:
        keys = sorted(keys)
        facts, history, states, skipped, extra, feedback, conflicts = _request_evidence(keys, found, performance, owners, end_at)
        # Corrections are AT04's intervention units: a distinct command with the single origin human-authenticated, its
        # intent other than the request's own, and the one category correction. A unit named by two requests counts for
        # neither (reported as shared), exactly as in involvement.
        corrections = shared_corrections = 0
        for unit, data in _intervention_units(request, command_cache[request])[0].items():
            if _unit_category(data['categories'])[0] != 'correction':
                continue
            if len(unit_owners[unit]) > 1:
                shared_corrections += 1
            else:
                corrections += 1
        for fact, value in facts.items():
            by_state[fact][value['state']] += 1
        for state in states.values():
            outcomes_by_state[state] += 1
        for reason, count in skipped.items():
            not_counted[reason] += count
        counters.update(extra)
        for key in keys:
            evidence.update(found[key]['evidence'])
        conflicting_versions.extend({'producer': request[0], 'request_id': request[1], 'outcome_id': entry['outcome_id'],
                                     'version': entry['version']} for entry in conflicts)
        reviewed = bool(history)
        # int(): a Counter that starts empty stores the first mapping's values as given, so a bool would leak into the counts.
        totals.update({name: int(value) for name, value in {
            'reviewed': reviewed, 'accepted': facts['accepted']['state'] == 'accepted',
            'needs_changes': facts['needs_changes']['state'] == 'observed', 'known_used': facts['used']['state'] == 'used',
            'explicit_benefit': facts['benefit']['state'] == 'stated',
            'delivered_unanswered': facts['delivered']['state'] == 'verified' and not reviewed,
            'acknowledged_without_verified_delivery': facts['delivered']['acknowledged_without_verified_delivery'],
            'corrections': corrections, 'corrections_in_multiple_requests': shared_corrections, 'feedback': feedback}.items()})
        ordered_ids = [key[1] for key in keys]
        rows.append({'request_id': request[1], 'producer': request[0], 'anchor_at': anchor, **facts,
                     'verdict_history': history[-RESULT_HISTORY_LIMIT:], 'verdict_history_omitted': max(0, len(history) - RESULT_HISTORY_LIMIT),
                     'corrections': corrections, 'feedback': feedback,
                     'outcome_ids': ordered_ids[:REQUEST_OUTCOME_IDS], 'outcome_ids_truncated': len(ordered_ids) > REQUEST_OUTCOME_IDS})
    orphans = sum(1 for key, (request, _gap) in decided.items()
                  if request is None and start_at <= found[key]['first_at'] < end_at and not _lineage_excluded(found[key], filters))
    count = len(rows)
    facts_block = {}
    for fact in RESULT_FACTS:
        observed = sum(by_state[fact][state] for state in RESULT_FACT_OBSERVED[fact])
        facts_block[fact] = {'by_state': by_state[fact], 'requests_observed': observed, 'requests_unknown': count - observed,
                             'basis': RESULT_FACT_BASIS[fact]}
    facts_block['produced']['versions'] = counters['produced_versions']
    rows.sort(key=lambda row: (-row['anchor_at'].timestamp(), row['producer'], row['request_id']))
    limit = parsed['detail_limit']
    detail = [{**row, 'anchor_at': _feedback_iso(row['anchor_at']), 'local_date': row['anchor_at'].astimezone(zone).date().isoformat()}
              for row in rows[:limit]]
    support = {field: evidence.get(field, 0) for field in ('result_version', 'observed_use', 'use_id', 'benefit')}
    return {
        'status': 'observed', 'version': RESULT_EVIDENCE_VERSION, 'definition': RESULT_EVIDENCE_DEFINITION,
        'metric_ids': dict(RESULT_EVIDENCE_METRICS), 'metric_versions': dict(RESULT_EVIDENCE_METRIC_VERSIONS),
        'basis': RESULT_EVIDENCE_BASIS, 'funnel_inferred': False,
        'population': population, 'eligible': count, 'excluded': sum(excluded.values()), 'excluded_by_reason': dict(sorted(excluded.items())),
        'requests_digest': _digest(f'{row["producer"]}\x1f{row["request_id"]}' for row in rows),
        'outcomes_without_request': orphans,
        'totals': {'eligible': count, 'reviewed': totals['reviewed'], 'unanswered': count - totals['reviewed'],
                   'accepted': totals['accepted'], 'needs_changes': totals['needs_changes'], 'known_used': totals['known_used'],
                   'explicit_benefit': totals['explicit_benefit'], 'delivered_unanswered': totals['delivered_unanswered'],
                   'corrections': totals['corrections'], 'corrections_in_multiple_requests': totals['corrections_in_multiple_requests'],
                   'feedback': totals['feedback'],
                   'basis': 'independent counts over the same eligible requests; none is a subset of another and no rate between them '
                            'is implied. reviewed counts requests with at least one authenticated verdict; unanswered is the rest, '
                            'never a rejection. corrections uses involvement\'s intervention units (category correction); one '
                            'named by two requests counts for neither and adds one to corrections_in_multiple_requests for each '
                            'request that names it.'},
        'facts': facts_block,
        'delivery': {'outcomes': sum(outcomes_by_state.values()), 'outcomes_by_state': outcomes_by_state,
                     'original_failures_preserved': counters['original_failures_preserved'],
                     'unverified_repairs': counters['unverified_repairs'],
                     'acknowledged_without_verified_delivery': totals['acknowledged_without_verified_delivery'],
                     'basis': RESULT_FACT_BASIS['delivered']},
        'verdicts': {'authenticated': counters['verdict_identities'], 'receipts': counters['verdict_receipts'],
                     'duplicate_receipts': counters['verdict_receipts'] - counters['verdict_identities'],
                     'superseded': counters['superseded'], 'conflicts': counters['conflicts'],
                     'conflicting_versions': conflicting_versions[:limit], 'after_window': counters['after_window'],
                     'not_counted_by_reason': {reason: n for reason, n in not_counted.items() if n},
                     'basis': RESULT_FACT_BASIS['accepted']},
        'project_scope': dict(RESULT_PROJECT_SCOPE),
        'producer_support': {'receipts_with': support,
                             'status': {field: 'observed' if n else 'not_emitted' for field, n in support.items()},
                             'basis': 'valid optional values on the eligible requests\' receipts; until a producer emits a field its '
                                      'stage stays unknown, never zero'},
        'not_inferred': ['acceptance or value from use', 'use from delivery', 'delivery from a check, acknowledgment or disposition',
                         'rejection from a missing review', 'needs-changes from a correction or repair', 'an ordered funnel'],
        'detail': detail,
        'truncation': {'total': count, 'shown': len(detail), 'omitted': count - len(detail), 'limit': limit,
                       'order': 'anchor_at descending, then producer and request_id ascending'},
    }


# --------------------------------------------------------------------------- AT06 cross-project enablement

DOWNSTREAM_USE_VERSION = 1
DOWNSTREAM_USE_DEFINITION = 'docs/ATTENTION_ECONOMICS.md#cross-project-enablement-2026-12-16-at06'
DOWNSTREAM_USE_METRICS = {'links': 'feedback_cross_project_links', 'acquisition': 'feedback_cross_project_acquisition'}
# feedback_cross_project_links version 2 (AT15): link benefit (an authenticated benefit statement) is retired from the restricted
# read (RETIRED_REASON). The section version and the acquisition metric are unchanged.
DOWNSTREAM_USE_METRIC_VERSIONS = {'feedback_cross_project_links': 2, 'feedback_cross_project_acquisition': 1}
LINK_STATES = ('verified', 'possible', 'rejected')
# A link takes the first reason that applies, tested in this order (receiving side, then upstream, then version, use and delivery).
LINK_REJECTED = ('self_link', 'downstream_failed', 'declared_not_used', 'unsupported_attribution', 'same_project', 'upstream_failed',
                 'reversed_order', 'stale_version', 'cyclic_link')
LINK_POSSIBLE = ('unresolved_upstream', 'missing_upstream_version', 'upstream_version_not_produced', 'missing_use_id', 'use_unknown',
                 'receiving_not_verified')
LINK_BENEFITS = ('attested', 'not_stated', 'conflicting', 'unauthenticated', 'unknown')
LINK_FIELDS = ('upstream_outcome_id', 'upstream_result_version', 'use_id')
LINK_RESOLVED = frozenset({'exact', 'correlated'})
LINK_USE_IDS = 5
LINK_GAPS = {
    'reference_without_upstream_outcome': ('upstream_outcome_id', 'a receipt names an upstream result version but not the upstream '
                                                                  'outcome_id that produced it'),
    'reference_without_version': ('upstream_result_version', 'a reference names the upstream outcome but not the result version used'),
    'reference_without_use_id': ('use_id', 'a reference names an upstream result but no use identity'),
    'reference_without_request': ('parent_intent_id', 'a reference is on an outcome that resolves to no request'),
}
# Kept apart from LINK_GAPS: a producer that never emitted the reference fields leaves links unobserved, not a defective reference.
LINK_NOT_EMITTED = ('upstream_outcome_id', 'the producer has emitted no upstream_outcome_id on any receipt at as_of, so its links, '
                                           'enablement and benefit are not observed (null), never zero')
DOWNSTREAM_USE_BASIS = (
    'A directed link exists only where a receiving request\'s own receipt names a valid upstream_outcome_id, its '
    'upstream_result_version and a use_id, read at or before as_of through the restricted receipt pass. Receiving requests are the '
    'AT02 eligible requests (same population, cutoff, filters and requests_digest); the upstream result may come from any earlier '
    'request. Projects come from the restricted as_of mapping (exact or correlated, one code per endpoint). Shared sessions, folders, '
    'Projects, names, free text and coincident timing never form or join a link, and no chain of links is followed to infer value.')
LINK_BENEFIT_BASIS = ('explicit benefit on a human-authenticated receipt of the receiving request carrying the link\'s use_id, latest per '
                      'feedback_id (else event). Never inferred from the link, use, delivery or acceptance.')
ACQUISITION_BASIS = (
    'The established private phase-usage union (phase_usage_union) at the read\'s cutoff over the verified links\' endpoint outcomes: '
    'each upstream result keeps its original acquisition once however many links, duplicates or imports reuse it, and a receiving '
    'request is never charged for it. Whole sessions count only when every owner is selected; explicit turn portions are unioned. '
    'Per-project amounts use each endpoint\'s own project; what no single project claims stays shared, and unpriced or unobserved '
    'amounts stay visible.')


def _span(intervals):
    """Union and sum of elapsed intervals in seconds: never human time and never apportioned."""
    ordered = sorted((start, end) for start, end in intervals if start is not None and end is not None and end >= start)
    union, low, high = 0.0, None, None
    for start, end in ordered:
        if high is None or start > high:
            if high is not None:
                union += (high - low).total_seconds()
            low, high = start, end
        else:
            high = max(high, end)
    if high is not None:
        union += (high - low).total_seconds()
    return {'intervals': len(ordered), 'union_seconds': round(union), 'sum_seconds': round(sum((end - start).total_seconds() for start, end in ordered)),
            'first_at': _feedback_iso(ordered[0][0]) if ordered else None, 'last_at': _feedback_iso(max(end for _start, end in ordered)) if ordered else None}


def _link_project(keys, fields):
    """(code, attribution) of outcomes from the restricted as_of mapping: one exact or correlated code, never a shared one."""
    strengths, codes = set(), set()
    for key in keys:
        performance = (fields.get(key[1]) or {}).get('performance') or {}
        strength = performance.get('project_attribution') or 'not_classified'
        strengths.add(strength)
        if strength in LINK_RESOLVED and performance.get('project_id'):
            codes.add(performance['project_id'])
    if 'shared' in strengths:
        return None, 'shared'
    if len(codes) > 1:
        return None, 'multiple'
    if codes:
        return next(iter(codes)), 'exact' if 'exact' in strengths else 'correlated'
    return None, 'unattributed' if 'unattributed' in strengths else 'not_classified'


def _upstream_versions(item):
    """(version -> first successful production time, versions produced only as failures) of one upstream outcome."""
    good, failed = {}, set()
    for at, r in item['result_rows']:
        if r.get('kind') != 'result.produced':
            continue
        version = _result_version(r)
        if version is None:
            continue
        if r.get('status') in RESULT_FAILED:
            failed.add(version)
        elif version not in good or at < good[version]:
            good[version] = at
    return good, failed - set(good)


def _cycle_components(edges):
    """Strongly connected components (iterative Kosaraju) of the claimed request graph; only used to reject cycles."""
    forward, backward = defaultdict(set), defaultdict(set)
    for source, target in edges:
        forward[source].add(target)
        backward[target].add(source)
    order, seen = [], set()
    for start in list(forward) + list(backward):
        if start in seen:
            continue
        seen.add(start)
        stack = [(start, iter(forward[start]))]
        while stack:
            node, successors = stack[-1]
            following = next((n for n in successors if n not in seen), None)
            if following is None:
                stack.pop()
                order.append(node)
            else:
                seen.add(following)
                stack.append((following, iter(forward[following])))
    component, sizes = {}, Counter()
    for start in reversed(order):
        if start in component:
            continue
        component[start] = start
        stack = [start]
        while stack:
            node = stack.pop()
            for previous in backward[node]:
                if previous not in component:
                    component[previous] = start
                    stack.append(previous)
    for root in component.values():
        sizes[root] += 1
    return component, sizes


def _request_delivery(keys, found, performance, owners):
    """The receiving request's delivery: its strongest outcome state (AT05), basis and first delivered time."""
    states = {key: _outcome_delivery(key, found[key], performance, owners) for key in keys}
    state = next(state for state in DELIVERY_OUTCOME_STATES if state in states.values())
    delivered = [key for key, value in states.items() if value in ('verified', 'repaired')]
    ends = [owner.get('end') or owner.get('start') for key in delivered if (owner := owners.get(key))]
    bases = {(owners.get(key) or {}).get('basis') for key in delivered} - {None}
    return {'state': state, 'at': min(ends) if ends else None,
            'basis': (next(iter(bases)) if len(bases) == 1 else 'mixed' if bases else None)}


def _summary(union):
    components = union['components']
    known = [c['tokens'] for c in components if c['tokens'] is not None]
    priced = [c['api_equivalent_cost_usd'] for c in components]
    unpriced = [c['unpriced_tokens'] for c in components]
    return {'tokens': sum(known) if known else None,
            'api_equivalent_cost_usd': round(sum(priced), 6) if components and None not in priced else None,
            'unpriced_tokens': sum(unpriced) if components and None not in unpriced else None,
            'shared_session_tokens': sum(c['shared_session_tokens'] for c in components),
            'unallocated_session_tokens': sum(c['unallocated_session_tokens'] for c in components),
            'sessions_bound': sum(c['sessions_bound'] for c in components), 'sessions_observed': sum(c['sessions_observed'] for c in components),
            'outcomes': union['outcomes_requested'], 'outcomes_observed': union['outcomes_observed'],
            'status': union['status'], 'reasons': union['reasons'],
            'components': [{'vendor': c['vendor'], 'environment': c['environment'], 'tokens': c['tokens'],
                            'api_equivalent_cost_usd': c['api_equivalent_cost_usd'], 'unpriced_tokens': c['unpriced_tokens'],
                            'status': c['status'], 'pricing': c['pricing']} for c in components]}


def _acquisition(connection, verified, found, as_of, public, managed, portfolio):
    """The original acquisition of the verified links' endpoints, per project, and its reconciliation to the portfolio total."""
    sessions = managed.get() if isinstance(managed, ManagedSessions) else managed
    if sessions is None:
        sessions = read_memo(connection, 'downstream_managed_sessions', lambda: _managed_sessions(connection))
    # Receipts and session owners as they stood at the cutoff: a later receipt never changes this read's acquisition.
    receipts = _receipts_at(connection, as_of)
    sessions = _sessions_at(connection, sessions, receipts, as_of)
    cutoff = _feedback_iso(as_of)
    union = lambda ids: _summary(phase_usage_union(connection, sorted(ids), finished_at=cutoff, managed=sessions, receipts=receipts))
    upstream_ids, receiving_ids, owner, upstream_spans, receiving_spans = set(), set(), {}, {}, {}
    for link in verified:
        upstream_ids.add(link['upstream'])
        owner.setdefault(link['upstream'], link['upstream_code'])
        upstream_spans[(link['producer'], link['upstream'], link['version'])] = (found[(link['producer'], link['upstream'])]['first_at'], link['produced_at'])
        for key in link['receiving_keys']:
            receiving_ids.add(key[1])
            owner.setdefault(key[1], link['receiving_code'])
        receiving_spans[link['request']] = (link['anchor'], link['delivered_at'])
    endpoint_ids = upstream_ids | receiving_ids
    endpoints = union(endpoint_ids)
    by_code = defaultdict(set)
    for oid in endpoint_ids:
        by_code[owner[oid]].add(oid)
    by_project = sorted(({'project': public.get(code, code), **union(ids)} for code, ids in by_code.items()), key=lambda row: row['project'])
    by_outcome = receipts[0]
    bound = {(r['vendor'], r['native_session_id']) for oid in endpoint_ids for r in by_outcome.get(oid, ())
             if r.get('vendor') in ('anthropic', 'openai') and r.get('native_session_id')}
    observed = [sessions[pair]['tokens'] for pair in bound if (sessions.get(pair) or {}).get('status') == 'observed'
                and sessions[pair].get('tokens') is not None]
    session_tokens = sum(observed)
    attributed = sum(row['tokens'] or 0 for row in by_project)
    claimed = endpoints['tokens'] or 0
    total = (portfolio or {}).get('tokens') if isinstance(portfolio, dict) else None
    parts = {'attributed_by_project': attributed, 'shared_across_projects': claimed - attributed,
             'unclaimed_in_endpoint_sessions': session_tokens - claimed,
             'outside_endpoint_sessions': total - session_tokens if isinstance(total, int) else None}
    if not isinstance(total, int):
        status, reason = 'unavailable', 'portfolio_total_not_supplied'
    elif any(value < 0 for value in parts.values()):
        status, reason = 'not_reconciled', 'negative_part'
    else:
        status, reason = 'reconciled', None
    return {
        'status': 'observed', 'basis': ACQUISITION_BASIS,
        'upstream': union(upstream_ids), 'receiving': union(receiving_ids), 'endpoints': endpoints, 'by_project': by_project,
        'reconciliation': {
            'status': status, 'reason': reason, 'portfolio_tokens': total if isinstance(total, int) else None,
            'portfolio_unpriced_tokens': (portfolio or {}).get('unpriced_tokens') if isinstance(portfolio, dict) else None,
            'endpoint_session_tokens': session_tokens, 'endpoint_sessions': len(bound), 'endpoint_sessions_not_observed': len(bound) - len(observed),
            'endpoint_tokens': claimed, **parts,
            'basis': 'portfolio_tokens = attributed_by_project + shared_across_projects + unclaimed_in_endpoint_sessions + '
                     'outside_endpoint_sessions. The portfolio total is the same read\'s lifetime accounting total; endpoint sessions '
                     'are the observed sessions bound to any endpoint outcome; a negative part is reported, never clipped.'},
        'spans': {'upstream': _span(upstream_spans.values()), 'receiving': _span(receiving_spans.values()),
                  'basis': 'elapsed receipt intervals: each unique upstream result from its outcome\'s first receipt to the referenced '
                           'version\'s production, and each receiving request from its anchor to its first verified delivery. Unioned '
                           'and summed separately; never human time, never apportioned.'},
    }


def downstream_use_view(connection, parsed, *, managed=None, portfolio=None):
    """AT06: directed links from a versioned upstream result to an identified use and verified result in a distinct project."""
    as_of, zone, start_at, end_at, filters = parsed['as_of'], parsed['zone'], parsed['start_at'], parsed['end_at'], parsed['filters']
    value = outcomes.evidence_value
    performance = performance_rows(connection, as_of)
    owners = _owner_delivery(connection, as_of)
    found, decided = lineage(connection, as_of)
    members, population, eligible, excluded = _lineage_requests(found, decided, start_at, end_at, filters)
    eligible_requests = {request for request, _keys, _anchor in eligible}
    producers = sorted({request[0] for request in eligible_requests})
    receipts_with = {producer: Counter() for producer in producers}
    # A producer has emitted the reference fields when any receipt visible at as_of, in any window or project, carries a valid
    # upstream_outcome_id; until then its links are not observed (null), never an observed zero.
    emitted = defaultdict(set)
    for key, item in found.items():
        for _at, r in item['link_rows']:
            if value('upstream_outcome_id', r.get('upstream_outcome_id')):
                emitted[key[0]].update(field for field in LINK_FIELDS if value(field, r.get(field)))
    gaps, claims, requests, unlinked_benefits = Counter(), {}, {}, set()
    # Claims come from every request visible at as_of, so a cycle is judged on the whole claimed graph; the window and
    # filters only choose which claims are reported and counted.
    for request, keys in members.items():
        in_scope = request in eligible_requests
        anchor = min(found[key]['first_at'] for key in keys)
        producer = request[0]
        rows = {}
        for key in sorted(keys):
            for at, r in found[key]['link_rows'] + found[key]['result_rows']:
                rows.setdefault(id(r), (at, key, r))
        if not rows:
            continue
        uses, benefits, referenced = defaultdict(list), [], set()
        for at, key, r in sorted(rows.values(), key=itemgetter(0)):
            upstream = value('upstream_outcome_id', r.get('upstream_outcome_id'))
            version = value('upstream_result_version', r.get('upstream_result_version'))
            use = value('use_id', r.get('use_id'))
            if upstream:
                if in_scope:
                    receipts_with[producer].update({'upstream_outcome_id': 1, 'upstream_result_version': bool(version), 'use_id': bool(use)})
                    gaps[producer, 'reference_without_version'] += not version
                    gaps[producer, 'reference_without_use_id'] += not use
                claim = claims.setdefault((producer, upstream, version, request[1]), {
                    'producer': producer, 'upstream': upstream, 'version': version, 'request': request, 'receipts': 0,
                    'used_at': at, 'use_ids': set(), 'outcomes': set()})
                claim['receipts'] += 1
                claim['used_at'] = min(claim['used_at'], at)
                claim['outcomes'].add(key[1])
                if use:
                    claim['use_ids'].add(use)
                    referenced.add(use)
            elif version and in_scope:
                gaps[producer, 'reference_without_upstream_outcome'] += 1
            # Only the reference itself qualifies its use: elsewhere observed_use is AT05 use of this request's own result.
            observed = value('observed_use', r.get('observed_use'))
            if upstream and use and observed is not None:
                uses[use].append((at, observed))
            benefit = value('benefit', r.get('benefit'))
            if benefit in ('stated', 'not-stated'):
                benefits.append((use, (producer, str(r.get('feedback_id') or r.get('event_id'))), at, benefit,
                                 r.get('actor_origin') == 'human-authenticated'))
        latest_use = {use: _latest([(use, at, state) for at, state in entries])[use][1] for use, entries in uses.items()}
        if in_scope:
            unlinked_benefits.update(identity for use, identity, *_rest in benefits if use is not None and use not in referenced)
        requests[request] = {'keys': sorted(keys), 'anchor': anchor, 'uses': latest_use, 'benefits': benefits}
    orphans = 0
    for key, (request, _gap) in decided.items():
        item = found[key]
        if request is None and start_at <= item['first_at'] < end_at and not _lineage_excluded(item, filters):
            count = sum(1 for _at, r in item['link_rows'] if value('upstream_outcome_id', r.get('upstream_outcome_id')))
            gaps[key[0], 'reference_without_request'] += count
            orphans += count
    after = 0
    for _row, r in _outcome_records(connection):
        if r.get('upstream_outcome_id') is None and r.get('upstream_result_version') is None:
            continue
        at = usage.parse_timestamp(r.get('at'))
        if at is not None and at > as_of and (value('upstream_outcome_id', r.get('upstream_outcome_id'))
                                              or value('upstream_result_version', r.get('upstream_result_version'))):
            after += 1
    fields, public = {}, {}
    if claims:
        import consumer  # the existing OA Project links and public labels; consumer imports this module at load time
        import economics  # economics imports this module at load time
        fields = read_memo(connection, ('feedback_outcome_fields', as_of), lambda: economics.outcome_fields(connection, as_of=as_of))
        _links, public = consumer._oa_project_codes(connection)
    deliveries = {}
    links = []
    for claim in claims.values():
        producer, upstream, version, request = claim['producer'], claim['upstream'], claim['version'], claim['request']
        facts = requests[request]
        keys = facts['keys']
        if request not in deliveries:
            deliveries[request] = (_request_delivery(keys, found, performance, owners), _link_project(keys, fields))
        delivery, (receiving_code, receiving_attribution) = deliveries[request]
        upstream_key = (producer, upstream)
        item = found.get(upstream_key)
        upstream_code, upstream_attribution = _link_project([upstream_key], fields) if item is not None else (None, None)
        good, failed_only = _upstream_versions(item) if item is not None else ({}, set())
        produced_at = good.get(version)
        use_states = {facts['uses'].get(use, 'referenced') for use in claim['use_ids']}
        used_at = claim['used_at']
        if upstream_key in keys:
            reason = 'self_link'
        elif delivery['state'] == 'failed':
            reason = 'downstream_failed'
        elif use_states and use_states <= {'not-used'}:
            reason = 'declared_not_used'
        elif receiving_code is None:
            reason = 'unsupported_attribution'
        elif item is None:
            reason = 'unresolved_upstream'
        elif upstream_code is None:
            reason = 'unsupported_attribution'
        elif upstream_code == receiving_code:
            reason = 'same_project'
        elif version is None:
            reason = 'missing_upstream_version'
        elif version in failed_only:
            reason = 'upstream_failed'
        elif produced_at is None:
            reason = 'upstream_version_not_produced'
        elif produced_at > used_at or (delivery['at'] is not None and produced_at > delivery['at']):
            reason = 'reversed_order'
        elif any(other != version and produced_at < when <= used_at for other, when in good.items()):
            reason = 'stale_version'
        elif not claim['use_ids']:
            reason = 'missing_use_id'
        elif not use_states & {'used', 'referenced'}:
            reason = 'use_unknown'
        elif delivery['state'] not in ('verified', 'repaired'):
            reason = 'receiving_not_verified'
        else:
            reason = None
        state = 'rejected' if reason in LINK_REJECTED else 'possible' if reason in LINK_POSSIBLE else 'verified'
        node = decided[upstream_key][0] if item is not None and decided[upstream_key][0] is not None else ('outcome', *upstream_key)
        links.append({**claim, 'state': state, 'reason': reason, 'node': node, 'delivery': delivery, 'anchor': facts['anchor'],
                      'delivered_at': delivery['at'], 'receiving_keys': keys, 'produced_at': produced_at,
                      'upstream_code': upstream_code, 'upstream_attribution': upstream_attribution,
                      'receiving_code': receiving_code, 'receiving_attribution': receiving_attribution})
    # A cycle of claims cannot all be true and is never resolved by choosing a direction: every claim in it is rejected.
    open_links = [link for link in links if link['state'] != 'rejected']
    component, sizes = _cycle_components((link['node'], link['request']) for link in open_links)
    for link in open_links:
        root = component.get(link['node'])
        if root is not None and root == component.get(link['request']) and sizes[root] > 1:
            link['state'], link['reason'] = 'rejected', 'cyclic_link'
    links = [link for link in links if link['request'] in eligible_requests]
    benefit_states = Counter()
    for link in links:
        statements = [entry for entry in requests[link['request']]['benefits'] if entry[0] in link['use_ids']]
        trusted = _latest([(identity, at, benefit) for _use, identity, at, benefit, authenticated in statements if authenticated])
        values = {benefit for _at, benefit in trusted.values()}
        if values:
            link['benefit'] = 'conflicting' if len(values) > 1 else 'attested' if values == {'stated'} else 'not_stated'
        else:
            link['benefit'] = 'unauthenticated' if statements else 'unknown'
        if link['state'] == 'verified':
            benefit_states[link['benefit']] += 1
    verified = [link for link in links if link['state'] == 'verified']
    by_state = Counter(link['state'] for link in links)
    possible_by_reason = {reason: 0 for reason in LINK_POSSIBLE}
    rejected_by_reason = {reason: 0 for reason in LINK_REJECTED}
    for link in links:
        if link['state'] == 'possible':
            possible_by_reason[link['reason']] += 1
        elif link['state'] == 'rejected':
            rejected_by_reason[link['reason']] += 1
    rows = []
    for link in links:
        uses = sorted(link['use_ids'])
        outcome_ids = sorted(link['outcomes'])
        rows.append({
            'producer': link['producer'], 'receiving_request_id': link['request'][1],
            'receiving_outcome_ids': outcome_ids[:REQUEST_OUTCOME_IDS], 'upstream_outcome_id': link['upstream'],
            'upstream_result_version': link['version'], 'use_ids': uses[:LINK_USE_IDS], 'use_ids_omitted': max(0, len(uses) - LINK_USE_IDS),
            'reference_receipts': link['receipts'], 'state': link['state'], 'reason': link['reason'], 'benefit': link['benefit'],
            'used_at': link['used_at'], 'upstream_produced_at': _feedback_iso(link['produced_at']),
            'receiving_delivery': link['delivery']['state'], 'receiving_delivery_basis': link['delivery']['basis'],
            'receiving_delivered_at': _feedback_iso(link['delivery']['at']),
            'upstream_project': public.get(link['upstream_code'], link['upstream_code']) if link['upstream_code'] else None,
            'upstream_attribution': link['upstream_attribution'],
            'receiving_project': public.get(link['receiving_code'], link['receiving_code']) if link['receiving_code'] else None,
            'receiving_attribution': link['receiving_attribution']})
    rows.sort(key=lambda row: (LINK_STATES.index(row['state']), -row['used_at'].timestamp(), row['producer'], row['receiving_request_id'],
                               row['upstream_outcome_id'], row['upstream_result_version'] or ''))
    limit = parsed['detail_limit']
    detail = [{**row, 'used_at': _feedback_iso(row['used_at']), 'local_date': row['used_at'].astimezone(zone).date().isoformat()}
              for row in rows[:limit]]
    gap_rows = [{'field': LINK_GAPS[reason][0], 'reason': reason, 'count': count, 'owner': producer, 'detail': LINK_GAPS[reason][1]}
                for (producer, reason), count in sorted(gaps.items()) if count]
    by_producer = Counter(request[0] for request in eligible_requests)
    gap_rows += [{'field': LINK_NOT_EMITTED[0], 'reason': 'reference_fields_not_emitted', 'count': by_producer[producer], 'owner': producer,
                  'detail': LINK_NOT_EMITTED[1]} for producer in producers if producer not in emitted]
    support = {}
    for producer in producers:
        counts = receipts_with[producer]
        support[producer] = {'status': 'observed' if producer in emitted else 'not_emitted',
                             'reference_receipts': counts['upstream_outcome_id'],
                             'receipts_with': {field: counts[field] for field in LINK_FIELDS},
                             'fields_needed': [field for field in LINK_FIELDS if field not in emitted.get(producer, ())]}
    # Links, enablement and benefit are observed once some eligible producer emits the reference fields; before that they are null.
    observed = not producers or any(producer in emitted for producer in producers)
    known = lambda count: count if observed else None
    acquisition = (_acquisition(connection, verified, found, as_of, public, managed, portfolio) if verified else
                   {'status': 'no_verified_links', 'basis': ACQUISITION_BASIS, 'upstream': None, 'receiving': None, 'endpoints': None,
                    'by_project': [], 'reconciliation': None, 'spans': None})
    return {
        'status': 'observed', 'version': DOWNSTREAM_USE_VERSION, 'definition': DOWNSTREAM_USE_DEFINITION,
        'metric_ids': dict(DOWNSTREAM_USE_METRICS), 'metric_versions': dict(DOWNSTREAM_USE_METRIC_VERSIONS),
        'basis': DOWNSTREAM_USE_BASIS, 'transitive_value_inferred': False,
        'population': population, 'eligible': len(eligible), 'excluded': sum(excluded.values()),
        'excluded_by_reason': dict(sorted(excluded.items())),
        'requests_digest': _digest(f'{request[0]}\x1f{request[1]}' for request, _keys, _anchor in eligible),
        'totals': {
            'links': known(len(verified)), 'possible_links': known(by_state['possible']), 'rejected_links': known(by_state['rejected']),
            'link_identities': known(len(links)), 'reference_receipts': sum(link['receipts'] for link in links),
            'upstream_results': known(len({(link['producer'], link['upstream'], link['version']) for link in verified})),
            'upstream_outcomes': known(len({(link['producer'], link['upstream']) for link in verified})),
            'receiving_results': known(len({link['request'] for link in verified})),
            'upstream_projects': known(len({link['upstream_code'] for link in verified})),
            'receiving_projects': known(len({link['receiving_code'] for link in verified})),
            'attested_benefit': known(benefit_states['attested']),
            'basis': 'independent counts: links are verified (upstream result, receiving request) identities, however many receipts '
                     'or imports repeat them; upstream results, receiving results and projects are each distinct over verified links. '
                     'Link, enablement and benefit counts are null (not observed) until an eligible producer has emitted '
                     'upstream_outcome_id on some receipt at as_of; reference_receipts counts the receipts seen either way.'},
        'links_by_state': {state: known(by_state[state]) for state in LINK_STATES},
        'possible_by_reason': {reason: known(count) for reason, count in possible_by_reason.items()},
        'rejected_by_reason': {reason: known(count) for reason, count in rejected_by_reason.items()},
        'enablement': {'direct': known(len(verified)), 'attested_benefit': known(benefit_states['attested']), 'possible': known(by_state['possible']),
                       'basis': 'direct: a verified link (structured use of a produced version by a verified result in a distinct '
                                'project). attested_benefit: the subset whose use an authenticated human stated a benefit for. possible: '
                                'a reference that is not yet verifiable; never counted as enablement. Null until a producer emits '
                                'the reference fields.'},
        'benefit': {**{state: known(benefit_states[state]) for state in LINK_BENEFITS},
                    'on_unverified_links': known(sum(link['benefit'] == 'attested' for link in links if link['state'] != 'verified')),
                    'without_use_link': len(unlinked_benefits), 'basis': LINK_BENEFIT_BASIS},
        'coverage': {'reference_receipts': sum(link['receipts'] for link in links), 'references_after_cutoff': after,
                     'references_without_request': orphans, 'gaps': gap_rows, 'producer_support': support,
                     'basis': 'a gap names the producer that owns the missing field. references_after_cutoff counts every receipt '
                              'timed after as_of that carries an upstream reference, across the ledger and regardless of filters; '
                              'it is never joined.'},
        'acquisition': acquisition,
        'not_inferred': ['a link from shared sessions, folders, Projects, names, free text or coincident timing',
                         'value through a chain of links', 'benefit from use, delivery or acceptance',
                         'upstream cost charged again to a receiving project', 'human time'],
        'detail': detail,
        'truncation': {'total': len(rows), 'shown': len(detail), 'omitted': len(rows) - len(detail), 'limit': limit,
                       'order': 'state (verified, possible, rejected), then used_at descending, producer, receiving_request_id, '
                                'upstream_outcome_id and upstream_result_version ascending'},
    }


# --------------------------------------------------------------------------- AT07 matched-period comparison

MATCHED_COMPARISON_VERSION = 1
MATCHED_COMPARISON_DEFINITION = 'docs/ATTENTION_ECONOMICS.md#matched-period-comparison-2026-12-16-at07'
MATCHED_COMPARISON_METRICS = {'comparison': 'feedback_matched_comparison', 'tokens': 'feedback_matched_token_efficiency'}
# feedback_matched_comparison version 2 (AT12): its delivery values follow COMPARISON_RULES version 3. Version 3 (AT16): a
# request with no outcome first seen by its horizon is excluded as no_outcome_by_horizon (COMPARISON_RULES version 4). Version 4
# (AT15): the accepted, needs_changes, review_coverage, attention_coverage, manual_touches, corrections and rework metrics and the
# review gate are retired from the restricted read (RETIRED_REASON); repairs replaces rework. The rules stay at version 4. The
# request shape (MATCHED_COMPARISON_VERSION) and the token efficiency metric are unchanged.
MATCHED_COMPARISON_METRIC_VERSIONS = {'feedback_matched_comparison': 4, 'feedback_matched_token_efficiency': 1}
COMPARISON_FIELDS = frozenset({'version', 'change_at', 'changed_dimension', 'before', 'after', 'dates', 'horizon_hours'})
COMPARISON_DEFAULT_DATES = 28
COMPARISON_MAX_DATES = 91
COMPARISON_DEFAULT_HORIZON_HOURS = 72
COMPARISON_MAX_HORIZON_HOURS = 28 * 24
COMPARISON_SIDES = ('before', 'after')
# The one dimension a comparison declares as changed, and the bounded form each declared value must take.
COMPARISON_CHANGED = {
    'workflow_definition': outcomes.IDENTIFIER_RE, 'source_version': outcomes.IDENTIFIER_RE, 'requested_model': _MODEL_RE,
    'requested_effort': _EFFORT_RE, 'client': _CLIENT_RE, 'provider': re.compile('anthropic|openai|cursor'),
}
# Held constant: every supported one except the changed dimension forms the stratum key, in this order.
COMPARISON_MATCH = ('project', 'workflow_family', 'originating_system', 'provider', 'client', 'workload_class',
                    'requested_model', 'requested_effort', 'workflow_definition')
COMPARISON_RULES = {
    # Version 2 (AT11): delivery is judged at each request's horizon. Version 3 (AT12): the one-way rule, over only the
    # request's own outcomes. Version 4 (AT16): a request with no outcome first seen by its horizon is excluded by name.
    # An earlier comparison key reads as a different comparison and is never re-judged.
    'version': 4, 'min_matched_per_side': 10, 'max_coverage_change_pp': 10.0, 'interval_z': 1.96,
    'delivery': 'judged at anchor + horizon over only the request\'s own outcomes, those first seen by the horizon, from only the '
                'link, attempt and boundary receipts timed by it: verified, failed or stopped when that evidence is terminal by the '
                'horizon. When it shows only an absence (a missing link, a missing boundary or no delivery receipt), the outcome is '
                'not_by_horizon if the read holds a terminal delivery report for it as of as_of, otherwise unknown with that '
                'reason. A report is one of the outcome\'s own delivery sources judged on its own: a task group naming it and no '
                'other outcome that had a start, an end and a terminal state without a disagreement, or its exact OA Run proof, '
                'whatever other task groups or attempts exist and in whatever order they arrive. A report stays one when its group '
                'later gains a conflicting report or another outcome; a disagreement or another outcome before the group was ever '
                'clean establishes none. A conflicting link, ambiguous attempts or an '
                'invalid boundary timed by the horizon stays unknown with its reason. One-way: for the delivery evidence (link, '
                'attempt, boundary and terminal-report receipts) of the request\'s own outcomes, the only change a receipt timed '
                'after the horizon can make is unknown to not_by_horizon, and an outcome first seen after the horizon never decides '
                'delivery. The request\'s outcomes follow AT02 lineage as of as_of, so a later receipt that moves an outcome to '
                'another request changes which outcomes it has, and with them its delivery',
    'exclusion': 'a request none of whose outcomes (after the read\'s filters) was first seen by anchor + horizon is excluded as '
                 'no_outcome_by_horizon, after partial_current_day and follow_up_unobserved and before classification: it is never '
                 'classified, judged for delivery or counted in coverage',
    'standardization': 'direct: each stratum matched on both sides is weighted by its share of both sides\' matched requests; '
                       'a metric uses the strata whose denominator is positive on both sides and renormalizes their weights',
    'interval': 'normal approximation of the standardized difference (binary p(1-p)/n, or the Agresti-Coull p~(1-p~)/(n+z^2) with '
                'p~ = (x+z^2/2)/(n+z^2) where p(1-p) is 0; counts s^2/n per stratum from sum_squares); approximate and never a '
                'significance test. A difference is established only when the claim is comparable, the interval excludes 0, every '
                'stratum used has at least two requests on each side and no count stratum has zero variance',
}
COMPARISON_EXCLUSIONS = ('project_filter', 'project_filter_ambiguous', 'workflow_filter', 'partial_current_day', 'follow_up_unobserved',
                         'no_outcome_by_horizon', 'changed_dimension_unknown', 'mixed_versions', 'other_version')
DELIVERY_HORIZON_STATES = ('verified', 'failed', 'stopped', 'not_by_horizon', 'unknown')
# name: (kind, numerator, denominator, coverage gates, basis). Outcome metrics can carry a claim; coverage metrics never do.
# A gate withholds the claim when its coverage changes beyond the tolerance; without '~' it also needs evidence on some side.
COMPARISON_METRIC_RULES = {
    'verified_results': ('rate', 'verified', 'eligible', ('delivery',),
                         'requests delivered (verified or repaired, by linked owner task timing or the exact OA Run proof) by anchor + horizon, '
                         'over eligible requests'),
    'verified_given_evidence': ('rate', 'verified', 'evidenced', ('delivery',),
                                'verified results over requests with delivery evidence by the horizon (verified, failed, stopped or not by the horizon)'),
    'rework': ('rate', 'rework', 'eligible', ('~origin', '~review'),
               'requests with a repair outcome, an authenticated correction or an authenticated needs-changes verdict by the horizon'),
    'repairs': ('rate', 'repaired', 'eligible', (), 'requests with a repair_of outcome first seen by the horizon'),
    'corrections': ('rate', 'corrected', 'measured', ('origin',),
                    'requests with an authenticated correction (AT05 identity) by the horizon, over requests with actor_origin evidence'),
    'needs_changes': ('rate', 'needs_changes', 'reviewed', ('review',),
                      'requests with an authenticated needs-changes verdict by the horizon, over requests with any authenticated verdict'),
    'manual_touches': ('mean', 'touches', 'measured', ('origin',),
                       'AT04 interventions (distinct authenticated human intents beyond the request\'s own) by the horizon, per request '
                       'with actor_origin evidence'),
    'accepted': ('rate', 'accepted', 'reviewed', ('review',), 'requests whose current authenticated verdict by the horizon is accepted, over reviewed requests'),
    'known_use': ('rate', 'used', 'eligible', ('use',), 'requests with explicit observed use by the horizon (AT05), over eligible requests'),
    'downstream_use': ('rate', 'downstream', 'eligible', ('links',),
                       'requests whose outcome is the upstream of a verified AT06 link used by the horizon, over eligible requests'),
    'delivery_coverage': ('coverage', 'evidenced', 'eligible', (), 'requests with delivery evidence by the horizon'),
    'origin_coverage': ('coverage', 'measured', 'eligible', (), 'requests with actor_origin evidence by the horizon'),
    'review_coverage': ('coverage', 'reviewed', 'eligible', (), 'requests with an authenticated verdict by the horizon'),
    'use_coverage': ('coverage', 'use_evidenced', 'eligible', (), 'requests with explicit observed_use evidence by the horizon'),
    'attention_coverage': ('coverage', 'attended', 'eligible', (), 'requests with AT04 confirmed attention (at as_of; see attention)'),
}
COMPARISON_GATES = {'delivery': 'delivery_coverage', 'origin': 'origin_coverage', 'review': 'review_coverage', 'use': 'use_coverage'}
MATCHED_COMPARISON_BASIS = (
    'Both sides use the AT02 request anchor, the same follow-up horizon after each anchor, the same eligibility filters, the same '
    'time zone and the same as_of cutoff. Each side is a run of complete local dates: by default the 28 before the change day and the '
    '28 after it. The transition day, a partial current day, requests whose horizon ends after as_of and requests whose changed '
    'dimension is unknown, mixed or another version are excluded by reason. Only facts timed at or before anchor + horizon count. '
    'Requests are matched on every supported held-constant dimension; the unsliced (raw) view keeps every eligible request so a '
    'composition change stays visible. Differences are descriptive: no cause, saving or value is claimed.')
TOKEN_EFFICIENCY_BASIS = (
    'The established private phase-usage union over every outcome of the side\'s requests first seen by each request\'s horizon '
    '(roots with each retried attempt, failed attempts, delegated children and repairs), from receipts and session owners as they '
    'stood at as_of. Each request covers only its anchor to anchor + horizon: receipts after it never bind a session, and a whole '
    'session counts only inside its owners\' spans, so a session or turn shared by attempts counts once and later follow-up never '
    'joins. tokens_per_verified_result divides that union by the verified results of the same requests; it is reported only when '
    'the union is exact and there is at least one verified result. The matched view also standardizes it by stratum with the '
    'rates\' weights, and when the matched composition changed the crude pooled deltas are withheld (composition_changed). '
    'Classes come from whole collected sessions; explicit turn portions are tokens only. Dollars are API-equivalent, never an invoice.')


class ComparisonRequestError(ValueError):
    """A comparison request the reader will not widen or guess; only the matched comparison fails."""


def comparison_request(raw, parsed):
    """The validated comparison: change instant and day, the declared dimension and values, window length and horizon."""
    if not isinstance(raw, dict):
        raise ComparisonRequestError('feedback.comparison must be an object')
    unknown = sorted(str(key) for key in raw if key not in COMPARISON_FIELDS)
    if unknown:
        raise ComparisonRequestError(f'feedback.comparison has unsupported fields: {", ".join(unknown)}')
    version = raw.get('version')
    if isinstance(version, bool) or version != MATCHED_COMPARISON_VERSION:
        raise ComparisonRequestError(f'feedback.comparison.version must be {MATCHED_COMPARISON_VERSION}')
    change_at = _feedback_instant(raw.get('change_at'))
    if change_at is None:
        raise ComparisonRequestError('feedback.comparison.change_at must be an ISO 8601 instant with an offset')
    dimension = raw.get('changed_dimension')
    if dimension not in COMPARISON_CHANGED:
        raise ComparisonRequestError(f'feedback.comparison.changed_dimension must be one of: {", ".join(COMPARISON_CHANGED)}')
    values = {}
    for side in COMPARISON_SIDES:
        value = raw.get(side)
        if not isinstance(value, str) or not COMPARISON_CHANGED[dimension].fullmatch(value):
            raise ComparisonRequestError(f'feedback.comparison.{side} must be a bounded {dimension} value')
        values[side] = value
    if values['before'] == values['after']:
        raise ComparisonRequestError('feedback.comparison.before and after must differ')
    numbers = {}
    for name, default, highest in (('dates', COMPARISON_DEFAULT_DATES, COMPARISON_MAX_DATES),
                                   ('horizon_hours', COMPARISON_DEFAULT_HORIZON_HOURS, COMPARISON_MAX_HORIZON_HOURS)):
        value = raw.get(name, default)
        if isinstance(value, bool) or not isinstance(value, int) or not 1 <= value <= highest:
            raise ComparisonRequestError(f'feedback.comparison.{name} must be an integer from 1 to {highest}')
        numbers[name] = value
    zone = parsed['zone']
    day = change_at.astimezone(zone).date()
    dates = numbers['dates']
    windows = {'before': (day - dt.timedelta(days=dates), day), 'after': (day + dt.timedelta(days=1), day + dt.timedelta(days=1 + dates))}
    return {'change_at': change_at, 'change_day': day, 'dimension': dimension, 'values': values, 'dates': dates,
            'horizon': dt.timedelta(hours=numbers['horizon_hours']), 'horizon_hours': numbers['horizon_hours'], 'windows': windows}


def _comparison_window(spec, side, parsed):
    """The side's local dates, its complete dates at as_of and the UTC instants that bound them."""
    zone, as_of = parsed['zone'], parsed['as_of']
    first, end = spec['windows'][side]
    complete = first
    while complete < end and _local_midnight(complete + dt.timedelta(days=1), zone) <= as_of:
        complete += dt.timedelta(days=1)
    start_at, end_at, complete_at = _local_midnight(first, zone), _local_midnight(end, zone), _local_midnight(complete, zone)
    hours = (complete_at - start_at).total_seconds() / 3600
    return {'start_date': first.isoformat(), 'end_date': end.isoformat(), 'end_exclusive': True, 'local_dates': (end - first).days,
            'complete_dates': (complete - first).days, 'complete_end_date': complete.isoformat(),
            'start_at': start_at, 'end_at': end_at, 'complete_end_at': complete_at,
            'hours': int(hours) if hours == int(hours) else hours,
            'partial_date': complete.isoformat() if complete < end and _local_midnight(complete, zone) <= as_of else None}


def _distribution(values):
    """n, nearest-rank p25/p75/p90, the midpoint median and the maximum, in seconds."""
    values = sorted(values)
    if not values:
        return {'n': 0, 'p25': None, 'median': None, 'p75': None, 'p90': None, 'max': None}
    rank = lambda q: values[max(0, math.ceil(len(values) * q) - 1)]
    return {'n': len(values), 'p25': rank(0.25), 'median': _median(values), 'p75': rank(0.75), 'p90': rank(0.9), 'max': values[-1]}


DELIVERY_TERMINAL = ('verified', 'repaired', 'failed', 'stopped')


def _horizon_evidence(connection, keys, found, cutoff, as_of):
    """(performance, owners, items) of a request's outcomes from only the link, attempt and boundary evidence timed by ``cutoff``.

    The AT05 classification (``_performance_fact``) over each outcome's own receipts and owner evidence as
    ``performance_rows(connection, cutoff)`` would read them, without recomputing the whole pass for the cutoff: a conflict,
    attempt or boundary first timed after the horizon does not exist for this request.
    """
    by_outcome = _receipts(connection)[0]
    owners = {}

    def evidence(key):
        if key not in owners:
            owners[key] = execution_timing.owner_outcome_at(connection, key, cutoff, as_of) or {}
        return owners[key]

    performance = {}
    for key in keys:
        if key[1] not in performance and (fact := _performance_fact(key[1], by_outcome.get(key[1], ()), evidence, by_outcome, cutoff)):
            performance[key[1]] = fact
    value = outcomes.evidence_value
    items = {key: {**found[key], 'attempts': {attempt for at, r in found[key]['timed_rows']
                                              if at <= cutoff and (attempt := value('attempt_id', r.get('attempt_id')))}}
             for key in keys}
    return performance, {key: owner for key, owner in owners.items() if owner}, items


# The horizon's evidence shows only an absence (no link, no end boundary or no delivery receipt at all); any other unknown
# reason (conflicting_link, ambiguous_attempts, invalid_boundary) is a defect timed by the horizon.
DELIVERY_ABSENCE = ('missing_link', 'missing_boundary', 'not_classified')


def _horizon_delivery(keys, cutoff, horizon, reported):
    """(state, first verified delivery, unknown reason): the AT05 delivery projection, judged at ``cutoff`` (AT11, AT12).

    ``keys`` are the request's own outcomes, first seen by the cutoff. ``horizon`` is ``_horizon_evidence``: a terminal state
    counts only when its boundary and receipts are timed by the cutoff. An outcome that is not terminal by then is
    not_by_horizon only when the horizon's evidence shows an absence and ``reported(key)`` holds a terminal delivery report
    for it as of as_of (``execution_timing.terminal_report``, each delivery source on its own); otherwise it is unknown for
    the reason the horizon's evidence gives. A defect timed by the horizon stays unknown with its reason whatever arrives
    later. So for the delivery evidence of these outcomes, the only change a receipt timed after the horizon can make is
    unknown -> not_by_horizon, never undone. Which outcomes they are follows AT02 lineage as of as_of, not the horizon.
    """
    timed_performance, timed_owners, items = horizon
    states, delivered, unknown = [], [], []
    for key in keys:
        state = _outcome_delivery(key, items[key], timed_performance, timed_owners)
        owner = timed_owners.get(key) or {}
        at = owner.get('end') or owner.get('start')
        if state in DELIVERY_TERMINAL and at is not None and at <= cutoff:
            if state in ('verified', 'repaired'):
                states.append('verified')
                delivered.append(at)
            else:
                states.append(state)
        elif state in DELIVERY_TERMINAL or (state in DELIVERY_ABSENCE and reported(key)):
            states.append('not_by_horizon')
        elif state != 'not_classified':
            states.append('unknown')
            unknown.append(state)
    if not states:  # no outcome of the request had a delivery-relevant receipt by the horizon
        states, unknown = ['unknown'], ['not_classified']
    state = next(name for name in DELIVERY_HORIZON_STATES if name in states)
    return state, (min(delivered) if delivered else None), (sorted(unknown)[0] if state == 'unknown' else None)


def _horizon_items(keys, found, cutoff):
    """Copies of the request's outcomes that keep only result and command evidence timed by ``cutoff``."""
    output = {}
    for key in keys:
        item = found[key]
        times = item['command_record_at']
        output[key] = {**item, 'result_rows': [(at, r) for at, r in item['result_rows'] if at <= cutoff],
                       'command_records': [record for index, record in enumerate(item['command_records']) if times[index] <= cutoff],
                       'command_record_at': [at for at in times if at <= cutoff]}
    return output


def _classification(rows):
    """The classification facts _lineage_outcomes declares for an outcome, from ``rows`` (time, receipt) only."""
    value = outcomes.evidence_value
    facts = {'workflow_kinds': set(), 'workflow_kind_invalid': 0, 'definitions': set(), 'workflows': set(), 'clients': set(),
             'vendors': set(), 'sessions': set(), 'hosts': set(), 'channels': set(), 'start_models': set(), 'start_efforts': set(),
             'environments': set(), 'projects': set(), 'outcome_kinds': set(), 'source_versions': set()}
    for _at, r in rows:
        get = r.get
        if get('outcome_kind') is not None:
            facts['outcome_kinds'].add(_declared_text(get('outcome_kind')))
        if get('source_version') is not None:
            facts['source_versions'].add(_declared_text(get('source_version')))
        if isinstance(get('environment'), str):
            facts['environments'].add(get('environment'))
        if get('project_id'):
            facts['projects'].add(get('project_id'))
        if get('workflow_identity') is not None:
            if isinstance(get('workflow_identity'), str):
                facts['workflows'].add(get('workflow_identity'))
            facts['definitions'].add(_declared_text(get('workflow_identity')))
        kind_value = value('workflow_kind', get('workflow_kind'))
        if kind_value:
            facts['workflow_kinds'].add(kind_value)
        elif get('workflow_kind_status') == outcomes.WORKFLOW_KIND_INVALID:
            facts['workflow_kind_invalid'] += 1
        if get('client') is not None:
            facts['clients'].add(_declared_text(get('client')))
        if get('vendor') is not None:
            facts['vendors'].add(get('vendor'))
            if get('native_session_id') is not None:
                facts['sessions'].add((str(get('vendor')), str(get('native_session_id'))))
        if get('host_os') is not None:
            facts['hosts'].add(get('host_os'))
        if get('channel') is not None:
            facts['channels'].add(get('channel'))
        if get('kind') == 'outcome.started':
            if get('model') is not None:
                facts['start_models'].add(_declared_text(get('model')))
            if get('effort') is not None:
                facts['start_efforts'].add(_declared_text(get('effort')))
    return facts


def _classified_by(item, cutoff):
    """The outcome as classified only by its receipts timed at or before ``cutoff`` (the item itself when none is later)."""
    if item['last_at'] <= cutoff:
        return item
    return {**item, **_classification([(at, r) for at, r in item['timed_rows'] if at <= cutoff])}


def _last_receipt(keys, found, by_outcome, cutoff):
    last = None
    for producer, oid in keys:
        item = found[(producer, oid)]
        if item['last_at'] <= cutoff:
            candidate = item['last_at']
        else:
            stamps = [at for r in by_outcome.get(oid, ()) if r.get('producer') == producer
                      and (at := usage.parse_timestamp(r.get('at'))) is not None and at <= cutoff]
            candidate = max(stamps) if stamps else None
        if candidate is not None and (last is None or candidate > last):
            last = candidate
    return last


def _comparison_value(records, numerator, denominator):
    members = [r for r in records if r[denominator]]
    total = sum(int(r[numerator]) for r in members)
    return {'numerator': total, 'denominator': len(members), 'value': round(total / len(members), 4) if members else None}


def _stratum_cell(records, numerator, denominator, kind):
    """One stratum side's published numerator and denominator (and, for a per-request mean, the sum of squares)."""
    values = [int(r[numerator]) for r in records if r[denominator]]
    cell = {'numerator': sum(values), 'denominator': len(values)}
    if kind == 'mean':
        cell['sum_squares'] = sum(v * v for v in values)
    return cell


def _stratum_stats(cell, kind):
    """(mean, variance, n, degenerate) of one stratum side from its published cell alone.

    A rate whose p(1-p) is zero takes the Agresti-Coull variance, so a 0/n or n/n stratum never claims certainty; a mean
    keeps its sample variance and is degenerate when that is zero (or when n < 2)."""
    n, x = cell['denominator'], cell['numerator']
    if not n:
        return None
    mean = x / n
    if kind == 'mean':
        variance = (cell['sum_squares'] - n * mean * mean) / (n - 1) / n if n > 1 else 0.0
        return mean, variance, n, variance <= 0
    variance = mean * (1 - mean) / n
    if variance == 0:
        z2 = COMPARISON_RULES['interval_z'] ** 2
        adjusted = (x + z2 / 2) / (n + z2)
        variance = adjusted * (1 - adjusted) / (n + z2)
    return mean, variance, n, False


def _standardized(cells, weights, kind):
    """Directly standardized side values over the strata defined on both sides, with an approximate interval.

    ``cells`` is {stratum: {side: published cell}} in the order the strata rows are returned, so the response alone recomputes it."""
    used = {}
    for key, sides in cells.items():
        stats = {side: _stratum_stats(sides[side], kind) for side in COMPARISON_SIDES}
        if all(stats.values()):
            used[key] = stats
    if not used:
        return {'before': None, 'after': None, 'delta': None, 'interval': None, 'strata_used': 0, 'weight_covered': 0.0,
                'strata_below_two': 0, 'strata_degenerate': 0}
    total = sum(weights[key] for key in used)
    values = {side: sum(weights[key] / total * used[key][side][0] for key in used) for side in COMPARISON_SIDES}
    variance = sum((weights[key] / total) ** 2 * (used[key]['before'][1] + used[key]['after'][1]) for key in used)
    delta = values['after'] - values['before']
    spread = COMPARISON_RULES['interval_z'] * variance ** 0.5
    return {'before': round(values['before'], 4), 'after': round(values['after'], 4), 'delta': delta,
            'interval': (delta - spread, delta + spread), 'strata_used': len(used), 'weight_covered': round(total, 4),
            'strata_below_two': sum(any(stats[side][2] < 2 for side in COMPARISON_SIDES) for stats in used.values()),
            'strata_degenerate': sum(any(stats[side][3] for side in COMPARISON_SIDES) for stats in used.values())}


def _unit(kind, value):
    """A rate difference in percentage points; a per-request mean difference as is."""
    if value is None:
        return None
    return round(value * 100, 2) if kind in ('rate', 'coverage') else round(value, 4)


def _token_pool(connection, records, window, as_of, horizon, sessions, receipts):
    """The nonduplicated usage of every outcome of ``records`` and its classes, coverage and unknown cost.

    ``receipts`` and ``sessions`` are already cut at as_of (_receipts_at, _sessions_at). Each request covers only its own
    anchor to anchor + horizon: its outcomes keep only receipts timed by that horizon, an outcome first seen after it is left
    out, and a whole session must lie inside the span of the requests that own it."""
    spans = {oid: (r['anchor'], r['cutoff']) for r in records for _producer, oid in r['pool_keys']}
    ids = sorted(spans)
    by_outcome = dict(receipts[0])
    for oid, (_start, end) in spans.items():
        kept = [row for row in receipts[0].get(oid, ()) if (at := usage.parse_timestamp(row.get('at'))) is not None and at <= end]
        if kept:
            by_outcome[oid] = kept
        else:
            by_outcome.pop(oid, None)
    receipts = (by_outcome, receipts[1])
    verified = sum(r['verified'] for r in records)
    if not ids:
        return {'outcomes': 0, 'requests': 0, 'verified_results': verified, 'tokens': None, 'status': 'no_requests', 'reasons': [],
                'tokens_per_verified_result': None, 'reason': 'no_requests', 'tokens_per_request': None, 'api_equivalent_cost_usd': None,
                'unpriced_tokens': None, 'tokens_without_dollars': None, 'shared_session_tokens': None, 'unallocated_session_tokens': None,
                'classes': [], 'bounds': None, 'coverage': None}
    latest = max(r['anchor'] for r in records) + horizon
    finished = min(latest, as_of)
    union = phase_usage_union(connection, ids, started_at=_feedback_iso(window['start_at']), finished_at=_feedback_iso(finished),
                              managed=sessions, receipts=receipts, bounds=spans)
    summary = _summary(union)
    pairs = {(r['vendor'], r['native_session_id']) for oid in ids for r in by_outcome.get(oid, ())
             if r.get('vendor') in ('anthropic', 'openai') and r.get('native_session_id')}
    bound = sum(1 for oid in ids if any(r.get('vendor') in ('anthropic', 'openai') and r.get('native_session_id') for r in by_outcome.get(oid, ())))
    whole = {hashlib.sha256(f'{vendor}:{sid}'.encode()).hexdigest(): (vendor, sid) for vendor, sid in pairs}
    classes = []
    for component in union['components']:
        totals, whole_tokens = Counter(), 0
        for digest_key, evidence in component['evidence_sessions'].items():
            if evidence != 'whole' or digest_key not in whole:
                continue
            vendor, sid = whole[digest_key]
            values = getattr(sessions, 'classes', {}).get((vendor, sid))
            if values is None:
                continue  # a whole session without stored classes stays in tokens_without_classes
            totals.update(values)
            whole_tokens += usage.token_total(vendor, values)
        classes.append({'vendor': component['vendor'], 'environment': component['environment'], 'pricing': component['pricing'],
                        'whole_session_classes': dict(sorted(totals.items())),
                        'tokens_without_classes': (component['tokens'] - whole_tokens) if component['tokens'] is not None else None})
    tokens = summary['tokens']
    if not verified:
        ratio, reason = None, 'no_verified_results'
    elif tokens is None:
        ratio, reason = None, 'usage_unavailable'
    elif summary['status'] != 'exact':
        ratio, reason = None, 'partial_usage'
    else:
        ratio, reason = round(tokens / verified, 2), None
    without_dollars = sum(c['tokens'] or 0 for c in union['components'] if c['api_equivalent_cost_usd'] is None)
    return {'outcomes': len(ids), 'requests': len(records), 'verified_results': verified, 'tokens': tokens, 'status': summary['status'],
            'reasons': summary['reasons'], 'tokens_per_verified_result': ratio, 'reason': reason,
            'tokens_per_request': round(tokens / len(records), 2) if tokens is not None and summary['status'] == 'exact' else None,
            'api_equivalent_cost_usd': summary['api_equivalent_cost_usd'], 'unpriced_tokens': summary['unpriced_tokens'],
            'tokens_without_dollars': without_dollars, 'shared_session_tokens': summary['shared_session_tokens'],
            'unallocated_session_tokens': summary['unallocated_session_tokens'], 'classes': classes,
            'bounds': {'started_at': _feedback_iso(window['start_at']), 'finished_at': _feedback_iso(finished)},
            'coverage': {'outcomes': len(ids), 'outcomes_with_bound_usage': bound, 'sessions_bound': summary['sessions_bound'],
                         'sessions_observed': summary['sessions_observed']}}


def _not_requested(reason, detail):
    return {'status': reason, 'version': MATCHED_COMPARISON_VERSION, 'definition': MATCHED_COMPARISON_DEFINITION,
            'metric_ids': dict(MATCHED_COMPARISON_METRICS), 'detail': detail}


def matched_comparison_view(connection, parsed, *, generation=None, attention=None, managed=None):
    """AT07: useful results, rework and token use on both sides of one declared change, matched and standardized."""
    raw = parsed.get('comparison')
    if raw is None:
        return _not_requested('not_requested', 'add feedback.comparison with change_at, changed_dimension, before and after')
    try:
        spec = comparison_request(raw, parsed)
    except ComparisonRequestError as error:
        return {**_not_requested('error', None), 'error': str(error)}
    import consumer  # the existing OA Project links and public labels; consumer imports this module at load time
    import economics  # economics imports this module at load time
    from collections import ChainMap
    as_of, zone, filters, horizon = parsed['as_of'], parsed['zone'], parsed['filters'], spec['horizon']
    dimension, declared = spec['dimension'], spec['values']
    performance = performance_rows(connection, as_of)
    fields = read_memo(connection, ('feedback_outcome_fields', as_of), lambda: economics.outcome_fields(connection, as_of=as_of))
    found, decided = lineage(connection, as_of)
    report_cache = {}

    def reported(key):
        """A terminal delivery report for the outcome as of as_of: terminal in the read's own AT05 projection (a subset),
        else in any one of its own delivery sources on its own (execution_timing.terminal_report). Asked only of an outcome
        whose horizon shows an absence."""
        if key not in report_cache:
            report_cache[key] = (_outcome_delivery(key, found[key], performance, None) in DELIVERY_TERMINAL
                                 or execution_timing.terminal_report(connection, key, as_of))
        return report_cache[key]

    links, public = consumer._oa_project_codes(connection)
    # Receipts as they stood at as_of: a later receipt never adds an owner, a session or usage to this read.
    receipts = _receipts_at(connection, as_of)
    windows = {side: _comparison_window(spec, side, parsed) for side in COMPARISON_SIDES}
    transition = (_local_midnight(spec['change_day'], zone), _local_midnight(spec['change_day'] + dt.timedelta(days=1), zone))
    members = defaultdict(list)
    for key, (request, _gap) in decided.items():
        if request is not None:
            members[request].append(key)
    # AT04 intervention owners over every request, so an intent named by two requests counts for neither.
    unit_owners = defaultdict(set)
    for request, keys in members.items():
        for unit in _intervention_units(request, _command_units(found, keys))[0]:
            unit_owners[unit].add(request)
    # AT06 verified links, any receiving request anchored from the before window to as_of: (producer, upstream) -> first use.
    downstream_view = downstream_use_view(connection, {**parsed, 'start_at': windows['before']['start_at'], 'end_at': as_of + dt.timedelta(seconds=1),
                                                       'filters': {}, 'detail_limit': 10 ** 9}, managed=managed, portfolio=None)
    first_use = {}
    for row in downstream_view['detail']:
        if row['state'] == 'verified':
            used = usage.parse_timestamp(row['used_at'])
            key = (row['producer'], row['upstream_outcome_id'])
            first_use[key] = min(used, first_use.get(key, used))
    link_support = any(entry['status'] == 'observed' for entry in downstream_view['coverage']['producer_support'].values())
    attended = {}
    ledger = 'not_provided'
    for side in COMPARISON_SIDES:
        window = windows[side]
        involvement = involvement_view(connection, {**parsed, 'start_at': window['start_at'], 'end_at': window['end_at'], 'detail_limit': 10 ** 9},
                                       attention=attention)
        ledger = involvement['attention']['ledger']['status']
        for row in involvement['detail']:
            attended[(row['producer'], row['request_id'])] = row['confirmed_attention_seconds'] is not None
    cache = {}
    sides, excluded, populations, versions_seen = {}, {}, {}, {}
    next_unobserved = {}
    for side in COMPARISON_SIDES:
        window = windows[side]
        _members, population, eligible, filtered = _lineage_requests(found, decided, window['start_at'], window['end_at'], filters)
        populations[side] = population
        reasons = Counter(filtered)
        records = []
        seen = Counter()
        for request, keys, anchor in sorted(eligible, key=lambda entry: (entry[2], entry[0])):
            keys = sorted(keys)
            cutoff = anchor + horizon
            if anchor >= window['complete_end_at']:
                reasons['partial_current_day'] += 1
                continue
            if cutoff > as_of:
                reasons['follow_up_unobserved'] += 1
                next_unobserved[side] = min(cutoff, next_unobserved.get(side, cutoff))
                continue
            # Classification reads only receipts timed by the horizon: a later receipt never moves the request between versions,
            # definitions, classes or strata. Outcomes first seen after the horizon are not part of it.
            pool_keys = [key for key in keys if found[key]['first_at'] <= cutoff]
            if not pool_keys:
                # AT16: a filter can keep only outcomes first seen after the horizon. Nothing is judged by the horizon, so the
                # request is excluded by name before classification: never classified, judged or counted in coverage.
                reasons['no_outcome_by_horizon'] += 1
                continue
            classified = ChainMap({key: _classified_by(found[key], cutoff) for key in pool_keys}, found)
            values, info = _request_values(connection, pool_keys, classified, decided, performance, fields, links, public, cache, request,
                                           read_sessions=False)
            roots = info['roots']
            values['project'] = values['oa_project']
            values['workload_class'] = _declared({k for key in roots for k in classified[key]['outcome_kinds']}, outcomes.IDENTIFIER_RE)
            values['workflow_definition'] = _declared({d for key in roots for d in classified[key]['definitions']}, outcomes.IDENTIFIER_RE)
            versions = {v for key in pool_keys for v in classified[key]['source_versions']}
            values['source_version'] = _declared(versions, outcomes.IDENTIFIER_RE)
            changed = values[dimension][0]
            seen[changed] += 1
            if changed == WORKFLOW_UNKNOWN:
                reasons['changed_dimension_unknown'] += 1
                continue
            if changed == WORKFLOW_MULTIPLE or changed == declared['after' if side == 'before' else 'before']:
                reasons['mixed_versions'] += 1
                continue
            if changed != declared[side]:
                reasons['other_version'] += 1
                continue
            # Delivery and its unknown reason from the link, attempt and boundary evidence timed by the horizon (AT11), over only
            # the request's own outcomes, first seen by the horizon, as every horizon helper below (AT12). The one late change of
            # delivery evidence allowed is unknown -> not_by_horizon, when the horizon shows an absence and a terminal report exists
            # as of as_of. Membership itself is AT02 lineage as of as_of, so a later contradictory start can still move an outcome.
            timed = _horizon_evidence(connection, pool_keys, found, cutoff, as_of)
            delivery, delivered_at, missing = _horizon_delivery(pool_keys, cutoff, timed, reported)
            horizon_performance, horizon_owners, horizon_found = timed
            bounded = _horizon_items(pool_keys, horizon_found, cutoff)
            facts, history, *_rest = _request_evidence(pool_keys, bounded, horizon_performance, horizon_owners, cutoff)
            units = _intervention_units(request, _command_units(found, pool_keys, cutoff))[0]
            touches = sum(1 for unit in units if len(unit_owners[unit]) == 1)
            # One rule with involvement and result_evidence: corrections are unshared intervention units of category correction.
            corrections = sum(1 for unit, data in units.items()
                              if len(unit_owners[unit]) == 1 and _unit_category(data['categories'])[0] == 'correction')
            measured = any(found[key]['origin_at'] is not None and found[key]['origin_at'] <= cutoff for key in pool_keys)
            repaired = any(info['roles'][key] == 'repair' for key in pool_keys)
            needs_changes = facts['needs_changes']['state'] == 'observed'
            bounds = [at for key in pool_keys
                      if (at := (horizon_owners.get(key) or {}).get('end') or (horizon_owners.get(key) or {}).get('start')) is not None
                      and at <= cutoff]
            last = max([at for at in (_last_receipt(pool_keys, found, receipts[0], cutoff), *bounds) if at is not None], default=None)
            records.append({
                'request': request, 'keys': keys, 'pool_keys': pool_keys, 'anchor': anchor, 'cutoff': cutoff, 'values': values,
                'source_versions': sorted(v for v in versions if isinstance(v, str) and outcomes.IDENTIFIER_RE.fullmatch(v)), 'eligible': True,
                'delivery': delivery, 'missing': missing, 'verified': delivery == 'verified', 'evidenced': delivery != 'unknown',
                'repaired': repaired, 'corrected': corrections > 0, 'needs_changes': needs_changes, 'reviewed': bool(history),
                'accepted': facts['accepted']['state'] == 'accepted', 'used': facts['used']['state'] == 'used',
                'use_evidenced': facts['used']['state'] in ('used', 'not-used'), 'measured': measured, 'touches': touches if measured else 0,
                'rework': repaired or corrections > 0 or needs_changes,
                'downstream': any(first_use.get(key) is not None and first_use[key] <= cutoff for key in pool_keys),
                'attended': attended.get(request, False),
                'time_to_result': (delivered_at - anchor).total_seconds() if delivered_at else None,
                'span': (last - anchor).total_seconds() if last else 0.0})
        sides[side], excluded[side], versions_seen[side] = records, reasons, seen
    # The transition day: requests anchored on the change day belong to neither side.
    _m, transition_requests, _e, _x = _lineage_requests(found, decided, transition[0], transition[1], filters)
    # Supported held-constant dimensions: some request on either side declares one value for it.
    held = [name for name in COMPARISON_MATCH if name != dimension]
    supported = [name for name in held if any(r['values'][name][0] not in (WORKFLOW_UNKNOWN, WORKFLOW_MULTIPLE)
                                              for side in COMPARISON_SIDES for r in sides[side])]
    unsupported = [name for name in held if name not in supported]
    unmatched = {side: Counter() for side in COMPARISON_SIDES}
    strata = defaultdict(lambda: {'before': [], 'after': []})
    for side in COMPARISON_SIDES:
        for r in sides[side]:
            reason = None
            for name in supported:
                value = r['values'][name][0]
                if value == WORKFLOW_UNKNOWN:
                    reason = f'{name}_unknown'
                elif value == WORKFLOW_MULTIPLE:
                    reason = f'{name}_multiple'
                if reason:
                    break
            r['stratum'] = None if reason else tuple(r['values'][name][0] for name in supported)
            if reason:
                unmatched[side][reason] += 1
            else:
                strata[r['stratum']][side].append(r)
    matched = {side: [] for side in COMPARISON_SIDES}
    for key, groups in list(strata.items()):
        if groups['before'] and groups['after']:
            for side in COMPARISON_SIDES:
                matched[side].extend(groups[side])
        else:
            for side in COMPARISON_SIDES:
                unmatched[side]['no_counterpart'] += len(groups[side])
            del strata[key]
    total_matched = sum(len(matched[side]) for side in COMPARISON_SIDES)
    weights = {key: (len(groups['before']) + len(groups['after'])) / total_matched for key, groups in strata.items()} if total_matched else {}
    # Status: what can be compared, how mature it is, and the next useful observation.
    reasons, maturity, following = [], [], []
    minimum = COMPARISON_RULES['min_matched_per_side']
    if spec['change_at'] > as_of:
        reasons.append('change_after_cutoff')
        following.append({'reason': 'change_after_cutoff', 'side': 'after', 'at': _feedback_iso(spec['change_at']),
                          'what': 'a read whose as_of is after the declared change'})
    for side in COMPARISON_SIDES:
        window = windows[side]
        if window['complete_dates'] == 0:
            reasons.append(f'window_without_complete_dates:{side}')
        if window['complete_dates'] < window['local_dates']:
            maturity.append(f'window_incomplete:{side}')
            following.append({'reason': f'window_incomplete:{side}', 'side': side,
                              'at': _feedback_iso(_local_midnight(dt.date.fromisoformat(window['complete_end_date']) + dt.timedelta(days=1), zone) + horizon),
                              'what': f'one more complete local date on the {side} side with its {spec["horizon_hours"]}-hour follow-up observed'})
        if excluded[side].get('follow_up_unobserved'):
            maturity.append(f'follow_up_unobserved:{side}')
            following.append({'reason': f'follow_up_unobserved:{side}', 'side': side, 'at': _feedback_iso(next_unobserved[side]),
                              'what': f'the earliest excluded {side} request\'s follow-up horizon ends'})
        if not versions_seen[side].get(declared[side]):
            reasons.append(f'change_not_observed:{side}')
            following.append({'reason': f'change_not_observed:{side}', 'side': side, 'at': None,
                              'what': f'an eligible {side} request declaring {dimension} {declared[side]}'})
    if not strata and not any(reason.startswith(('change_', 'window_without')) for reason in reasons):
        reasons.append('no_matched_strata')
        following.append({'reason': 'no_matched_strata', 'side': 'after', 'at': None,
                          'what': 'a request on each side in one stratum of the supported held-constant dimensions'})
    insufficient = bool(reasons)
    for side in COMPARISON_SIDES:
        if not insufficient and len(matched[side]) < minimum:
            reasons.append(f'matched_below_minimum:{side}')
            mature = _local_midnight(spec['windows'][side][1], zone) + horizon
            following.append({'reason': f'matched_below_minimum:{side}', 'side': side, 'needed': minimum - len(matched[side]),
                              'at': _feedback_iso(mature) if side == 'after' and mature > as_of else None,
                              'what': f'{minimum - len(matched[side])} more matched {side} requests in the existing strata'
                                      + ('' if side == 'after' else '; the before window is closed, so a later change or longer dates')})
    status = 'insufficient' if insufficient else 'descriptive' if reasons else 'comparable'
    if generation and generation.get('freshness') == 'stale':
        maturity.append('stale_generation')
    sources = _feedback_sources(connection, {'end_at': windows['after']['end_at'] + horizon, 'as_of': as_of})
    if any(source['coverage'] != 'complete' for source in sources):
        maturity.append('partial_source_coverage')
        following.append({'reason': 'partial_source_coverage', 'side': 'after', 'at': None,
                          'what': 'a successful collection of every receipt root after the after window\'s last follow-up horizon'})
    # Each matched stratum's published cells (every metric's numerator and denominator per side, and the sum of squares of a
    # per-request mean), in the order the strata rows are returned: the standardized values recompute from the response alone.
    ordered = sorted(strata.items(), key=lambda pair: -weights[pair[0]])
    cells = {name: {key: {side: _stratum_cell(groups[side], rule[1], rule[2], rule[0]) for side in COMPARISON_SIDES} for key, groups in ordered}
             for name, rule in COMPARISON_METRIC_RULES.items()}
    # Metrics: raw (unsliced), matched (crude) and standardized, each with numerator and denominator.
    metrics = {}
    crude = {name: {side: _comparison_value(matched[side], rule[1], rule[2]) for side in COMPARISON_SIDES}
             for name, rule in COMPARISON_METRIC_RULES.items()}
    tolerance = COMPARISON_RULES['max_coverage_change_pp']
    coverage_changes = {}
    for gate, name in COMPARISON_GATES.items():
        before, after = crude[name]['before']['value'], crude[name]['after']['value']
        coverage_changes[gate] = None if before is None or after is None else round((after - before) * 100, 2)
    for name, (kind, numerator, denominator, gates, basis) in COMPARISON_METRIC_RULES.items():
        rawview = {side: _comparison_value(sides[side], numerator, denominator) for side in COMPARISON_SIDES}
        std = _standardized(cells[name], weights, kind)
        withheld = []
        if kind != 'coverage':
            if status == 'insufficient':
                withheld.append('insufficient_comparison')
            if any(crude[name][side]['denominator'] == 0 for side in COMPARISON_SIDES):
                withheld.append('no_denominator')
            for gate in gates:
                required, gate = not gate.startswith('~'), gate.lstrip('~')
                if gate == 'links':
                    if not link_support:
                        withheld.append('no_evidence:links')
                    continue
                coverage = crude[COMPARISON_GATES[gate]]
                if required and not coverage['before']['numerator'] and not coverage['after']['numerator']:
                    withheld.append(f'no_evidence:{gate}')
                elif coverage_changes[gate] is not None and abs(coverage_changes[gate]) > tolerance:
                    withheld.append(f'coverage_changed:{gate}')
        claim = 'not_applicable' if kind == 'coverage' else 'withheld' if withheld else 'descriptive' if status == 'descriptive' else 'comparable'
        delta = std['delta']
        direction = None if delta is None else 'higher' if round(delta, 9) > 0 else 'lower' if round(delta, 9) < 0 else 'equal'
        interval = [_unit(kind, bound) for bound in std['interval']] if std['interval'] else None
        # A stratum with fewer than two requests on a side, or a count stratum without spread, keeps the difference descriptive.
        small = ['stratum_below_two'] * bool(std['strata_below_two']) + ['degenerate_variance'] * bool(std['strata_degenerate'])
        established = claim == 'comparable' and interval is not None and (interval[0] > 0 or interval[1] < 0) and not small
        metrics[name] = {
            'kind': kind, 'unit': 'percentage_points' if kind != 'mean' else 'per_request', 'basis': basis,
            'numerator': numerator, 'denominator': denominator,
            'raw': {**rawview, 'delta' + ('_pp' if kind != 'mean' else ''): _unit(kind, None if None in (rawview['before']['value'], rawview['after']['value'])
                                                                                  else rawview['after']['value'] - rawview['before']['value'])},
            'matched': {**crude[name], 'delta' + ('_pp' if kind != 'mean' else ''): _unit(kind, None if None in (crude[name]['before']['value'], crude[name]['after']['value'])
                                                                                          else crude[name]['after']['value'] - crude[name]['before']['value'])},
            'standardized': {'before': std['before'], 'after': std['after'], 'delta' + ('_pp' if kind != 'mean' else ''): _unit(kind, delta),
                             'interval' + ('_pp' if kind != 'mean' else ''): interval, 'strata_used': std['strata_used'],
                             'weight_covered': std['weight_covered'], 'strata_below_two': std['strata_below_two'],
                             'strata_degenerate': std['strata_degenerate']},
            'direction': direction if claim != 'not_applicable' else None, 'established': established, 'claim': claim,
            'established_withheld': small, 'withheld_reasons': withheld}
    # Elapsed distributions (never attention) and token efficiency over the nonduplicated attempt pool.
    elapsed = {}
    for view_name, groups in (('raw', sides), ('matched', matched)):
        block = {}
        for measure in ('time_to_result', 'span'):
            block[measure] = {side: _distribution([r[measure] for r in groups[side] if r[measure] is not None]) for side in COMPARISON_SIDES}
            medians = [block[measure][side]['median'] for side in COMPARISON_SIDES]
            block[measure]['delta_median_seconds'] = None if None in medians else medians[1] - medians[0]
        elapsed[view_name] = block
    sessions = managed.get() if isinstance(managed, ManagedSessions) else managed
    if sessions is None:
        sessions = read_memo(connection, 'downstream_managed_sessions', lambda: _managed_sessions(connection))
    # Session owners as they stood at as_of (receipts is already the as_of cut): a later binding never changes the pools.
    sessions = _sessions_at(connection, sessions, receipts, as_of)
    stratum_tokens = {key: {side: _token_pool(connection, groups[side], windows[side], as_of, horizon, sessions, receipts)
                            for side in COMPARISON_SIDES} for key, groups in ordered}
    # Composition: the unsliced shares of every held-constant dimension, and the strata with their weights.
    composition = {}
    for name in held:
        counts = {side: Counter(r['values'][name][0] for r in sides[side]) for side in COMPARISON_SIDES}
        composition[name] = {value: {side: counts[side].get(value, 0) for side in COMPARISON_SIDES}
                             for value in sorted(set(counts['before']) | set(counts['after']))}
    shares = []
    distance = 0.0
    for key, groups in ordered:
        row = {'key': dict(zip(supported, key)), 'before': len(groups['before']), 'after': len(groups['after']),
               'weight': round(weights[key], 4)}
        for side in COMPARISON_SIDES:
            row[f'{side}_share'] = round(len(groups[side]) / len(matched[side]), 4)
        distance += abs(row['after_share'] - row['before_share']) / 2
        row['metrics'] = {name: cells[name][key] for name in COMPARISON_METRIC_RULES}
        row['tokens'] = {side: {field: stratum_tokens[key][side][field] for field in ('tokens', 'verified_results', 'tokens_per_verified_result', 'status')}
                         for side in COMPARISON_SIDES}
        shares.append(row)
    changed = distance > 0
    tokens = {}
    for view_name, groups in (('raw', sides), ('matched', matched)):
        pools = {side: _token_pool(connection, groups[side], windows[side], as_of, horizon, sessions, receipts) for side in COMPARISON_SIDES}
        ratios = [pools[side]['tokens_per_verified_result'] for side in COMPARISON_SIDES]
        per_request = [pools[side]['tokens_per_request'] for side in COMPARISON_SIDES]
        pools['delta_tokens_per_verified_result'] = None if None in ratios else round(ratios[1] - ratios[0], 2)
        pools['delta_tokens_per_request'] = None if None in per_request else round(per_request[1] - per_request[0], 2)
        tokens[view_name] = pools
    # Token efficiency standardized like the rates: each stratum's own tokens per verified result, weighted by its share of both
    # sides' matched requests over the strata whose pools are exact with a verified result on both sides.
    used = [key for key, _groups in ordered
            if all(stratum_tokens[key][side]['tokens_per_verified_result'] is not None for side in COMPARISON_SIDES)]
    covered = sum(weights[key] for key in used)
    standard = {side: sum(weights[key] / covered * stratum_tokens[key][side]['tokens'] / stratum_tokens[key][side]['verified_results']
                          for key in used) if used else None for side in COMPARISON_SIDES}
    pools = tokens['matched']
    pools['standardized'] = {
        'before': round(standard['before'], 2) if used else None, 'after': round(standard['after'], 2) if used else None,
        'delta_tokens_per_verified_result': round(standard['after'] - standard['before'], 2) if used else None,
        'strata_used': len(used), 'weight_covered': round(covered, 4),
        'basis': 'direct standardization of each matched stratum\'s tokens / verified_results (strata[].tokens) with the rates\' '
                 'weights, over the strata exact with a verified result on both sides; weights renormalized over those strata'}
    # A changed workload mix makes the crude pooled difference a composition effect: it is withheld, never shown as a win.
    pools['delta_withheld_reason'] = 'composition_changed' if changed else None
    if changed:
        pools['delta_tokens_per_verified_result'] = pools['delta_tokens_per_request'] = None
    reported = pools['standardized']['delta_tokens_per_verified_result'] if changed else pools['delta_tokens_per_verified_result']
    token_claim = 'withheld' if status == 'insufficient' or reported is None else 'descriptive'
    limit = parsed['detail_limit']
    # What blocks the comparison is named before what only matures it.
    following.sort(key=lambda entry: entry['reason'] not in reasons)
    missing = {}
    for side in COMPARISON_SIDES:
        records = sides[side]
        missing[side] = {'delivery_unknown_by_reason': dict(sorted(Counter(r['missing'] for r in records if r['missing']).items())),
                         'origin_unmeasured': sum(not r['measured'] for r in records),
                         'unreviewed': sum(not r['reviewed'] for r in records),
                         'use_unknown': sum(not r['use_evidenced'] for r in records),
                         'attention_unknown': sum(not r['attended'] for r in records),
                         'dimensions_unknown': {name: sum(r['values'][name][0] == WORKFLOW_UNKNOWN for r in records) for name in held}}
    definitions = {'matched_comparison': MATCHED_COMPARISON_VERSION, 'rules': COMPARISON_RULES['version'], 'feedback': FEEDBACK_VERSION,
                   'request_lineage': REQUEST_LINEAGE_VERSION, 'workflow_comparison': WORKFLOW_COMPARISON_VERSION,
                   'workflow_family_mapping': outcomes.WORKFLOW_FAMILY_MAPPING_VERSION, 'involvement': INVOLVEMENT_VERSION,
                   'result_evidence': RESULT_EVIDENCE_VERSION, 'downstream_use': DOWNSTREAM_USE_VERSION}
    bounds = {side: {key: (_feedback_iso(value) if isinstance(value, dt.datetime) else value) for key, value in windows[side].items()}
              for side in COMPARISON_SIDES}
    identity = {'contract': FEEDBACK_CONTRACT, 'definitions': definitions, 'metric_versions': MATCHED_COMPARISON_METRIC_VERSIONS,
                'timezone': parsed['timezone'], 'as_of': _feedback_iso(as_of),
                'filters': filters, 'change_at': _feedback_iso(spec['change_at']), 'changed_dimension': dimension, 'values': declared,
                'dates': spec['dates'], 'horizon_hours': spec['horizon_hours'],
                'windows': {side: [bounds[side]['start_at'], bounds[side]['end_at']] for side in COMPARISON_SIDES}}
    key = 'mc1-' + hashlib.sha256(json.dumps(identity, sort_keys=True, separators=(',', ':')).encode('utf-8')).hexdigest()
    source_versions = {side: sorted({v for r in sides[side] for v in r['source_versions']})[:FEEDBACK_MAX_SOURCE_VERSIONS]
                       for side in COMPARISON_SIDES}
    detail = []
    for side in COMPARISON_SIDES:
        for r in sides[side]:
            detail.append({'side': side, 'producer': r['request'][0], 'request_id': r['request'][1], 'anchor_at': _feedback_iso(r['anchor']),
                           'local_date': r['anchor'].astimezone(zone).date().isoformat(), 'horizon_end_at': _feedback_iso(r['cutoff']),
                           'matched': r['stratum'] is not None and r['stratum'] in strata, 'delivery': r['delivery'], 'rework': r['rework'],
                           'touches': r['touches'] if r['measured'] else None, 'time_to_result_seconds': r['time_to_result'],
                           'stratum': dict(zip(supported, r['stratum'])) if r['stratum'] is not None else None})
    detail.sort(key=lambda row: (COMPARISON_SIDES.index(row['side']), row['anchor_at'], row['producer'], row['request_id']))
    shown = detail[:limit]
    return {
        'status': status, 'reasons': reasons, 'maturity': 'provisional' if maturity else 'mature', 'maturity_reasons': maturity,
        'next_observation': following[0] if following else None, 'next_observations': following,
        'version': MATCHED_COMPARISON_VERSION, 'definition': MATCHED_COMPARISON_DEFINITION,
        'metric_ids': dict(MATCHED_COMPARISON_METRICS), 'metric_versions': dict(MATCHED_COMPARISON_METRIC_VERSIONS),
        'basis': MATCHED_COMPARISON_BASIS, 'comparison_key': key,
        'change': {'at': _feedback_iso(spec['change_at']), 'local_date': spec['change_day'].isoformat(), 'dimension': dimension,
                   'before': declared['before'], 'after': declared['after'],
                   'verified': not any(reason.startswith('change_') for reason in reasons),
                   'observed_values': {side: {('multiple' if v == WORKFLOW_MULTIPLE else v): n for v, n in sorted(versions_seen[side].items())}
                                       for side in COMPARISON_SIDES}},
        'windows': bounds, 'transition_day': {'date': spec['change_day'].isoformat(), 'start_at': _feedback_iso(transition[0]),
                                              'end_at': _feedback_iso(transition[1]), 'requests_excluded': transition_requests},
        'horizon': {'hours': spec['horizon_hours'], 'anchor': 'the AT02 request anchor', 'basis': 'facts timed at or before anchor + horizon'},
        'as_of': _feedback_iso(as_of), 'timezone': parsed['timezone'], 'filters': dict(filters),
        'pinned': {'as_of': _feedback_iso(as_of), 'generation': {key_: (generation or {}).get(key_) for key_ in ('run_id', 'digest', 'finished_at')},
                   'definitions': definitions, 'rules': dict(COMPARISON_RULES), 'source_versions': source_versions,
                   'populations': {side: _digest(f'{r["request"][0]}\x1f{r["request"][1]}' for r in sides[side]) for side in COMPARISON_SIDES},
                   'matched': {side: _digest(f'{r["request"][0]}\x1f{r["request"][1]}' for r in matched[side]) for side in COMPARISON_SIDES},
                   'reproduce': 'the same request at the same as_of, filters, definitions and rules reads the same populations and '
                                'values: evidence is cut by event time, so receipts timed after as_of and later generations never '
                                'enter it; pinned.generation and coverage.sources describe the read, not the evidence, and a '
                                'backfilled receipt timed before as_of changes the population digests'},
        'counts': {side: {'population': populations[side], 'excluded': sum(excluded[side].values()),
                          'excluded_by_reason': {reason: excluded[side].get(reason, 0) for reason in COMPARISON_EXCLUSIONS},
                          'raw': len(sides[side]), 'matched': len(matched[side]), 'unmatched': sum(unmatched[side].values()),
                          'unmatched_by_reason': dict(sorted(unmatched[side].items()))} for side in COMPARISON_SIDES},
        'exposure': {side: {'local_dates': windows[side]['local_dates'], 'complete_dates': windows[side]['complete_dates'],
                            'hours': windows[side]['hours'], 'eligible_requests': len(sides[side]), 'matched_requests': len(matched[side]),
                            'horizon_hours': spec['horizon_hours'], 'follow_up_hours': len(sides[side]) * spec['horizon_hours']}
                     for side in COMPARISON_SIDES},
        'matching': {'changed_dimension': dimension, 'held_constant': supported, 'unsupported': {name: 'no_evidence' for name in unsupported},
                     'basis': 'a held-constant dimension is supported when some eligible request on either side declares one value for it; '
                              'a request unknown or multiple in a supported dimension is unmatched, and a stratum without both sides is '
                              'no_counterpart'},
        'strata': shares, 'composition': {'changed': changed, 'distance': round(distance, 4), 'by_dimension': composition,
                                          'basis': 'distance is half the summed absolute share differences of the matched strata; '
                                                   'by_dimension counts every eligible (unsliced) request'},
        'coverage': {'changes_pp': coverage_changes, 'tolerance_pp': tolerance, 'sources': sources, 'link_producers': link_support,
                     'attention_ledger': ledger, 'missing': missing},
        'metrics': metrics, 'elapsed': {**elapsed, 'basis': 'time_to_result is anchor to first verified delivery by the horizon; span is '
                                                            'anchor to the last receipt or owner timing by the horizon. Machine time, never attention.'},
        'tokens': {**tokens, 'metric_id': MATCHED_COMPARISON_METRICS['tokens'], 'claim': token_claim, 'basis': TOKEN_EFFICIENCY_BASIS},
        'attention': {'ledger': ledger, 'metric': 'attention_coverage',
                      'basis': 'coverage only: AT04 confirmed request attention at as_of (the AT04 containment rule, not the horizon); '
                               'never a rate, a delta claim or time saved'},
        'claims': {'causal': False, 'savings': False},
        'not_inferred': ['a cause of any difference', 'savings, value or ROI', 'improvement from better coverage',
                         'human time from elapsed spans', 'a result for an unmatched or unobserved request'],
        'detail': shown,
        'truncation': {'total': len(detail), 'shown': len(shown), 'omitted': len(detail) - len(shown), 'limit': limit,
                       'order': 'side (before, after), then anchor_at ascending'},
    }


# --------------------------------------------------------------------------- AT08 actionable findings for OA reviews

FINDINGS_VERSION = 1
FINDINGS_SUPPORTED_VERSIONS = (1,)
FINDINGS_DEFINITION = 'docs/OUTCOME_ADAPTER.md#actionable-findings-2026-12-16-at08'
FINDINGS_FIELDS = frozenset({'version', 'recovery_checks', 'limit'})
FINDINGS_LIMIT = 20
FINDINGS_MAX_CHECKS = 20
FINDINGS_RULES = {
    # Version 2 (AT10): rejections after the baseline count in every receipt root, and outcome causes recover per affected
    # (project, producer, workflow) combination. A version-1 check reads as definitions_changed, never re-judged.
    'version': 2, 'min_affected': 2, 'min_eligible': 5, 'recovery_min_denominator_share': 0.5,
    'severity_share': {'high': 0.5, 'medium': 0.2}, 'group_rows': 10, 'sample_ids': 5,
    'basis': 'a cause is actionable when at least min_affected items show it (one unavailable receipt root suffices); severity is the affected share of the cause\'s own '
             'denominator (high >= 0.5, medium >= 0.2, else low), capped at medium for absence evidence and low for unanswered reviews',
    'recovery_scope': 'recovery is judged inside the cause\'s affected scope: for an outcome cause the baseline keeps each affected '
                      '(project, producer, workflow) combination with its own baseline denominator (at most scope_combinations; more '
                      'is scope_not_bounded), and each must reach the required share of it in the later read, as must the total; for a '
                      'receipt-root cause each affected root must be read again',
    'scope_combinations': 24,
    'class_match_basis': 'unattributed, declared_invalid, multiple and unknown name a classification, not a project, producer or '
                         'workflow; a combination holding one matches only items given that same classification (never an identifier '
                         'that happens to be spelled the same), is listed in matched_by_class, and its free text is never echoed',
    'count_basis': 'a finding\'s count and denominator describe one population: a comparison regression is the after-side shortfall (or '
                   'excess) against the before-side rate on the after-side denominator, and a coverage change is the after-side difference '
                   'from the before-side coverage; neither is floored to a minimum or exceeds its denominator',
    'rejection_basis': 'rejected receipts are counted cumulatively per receipt root since it was configured, against every receipt line it '
                       'read; recovery counts only rejections and reads after the baseline, so a scan that reads nothing clears and shows nothing; '
                       'a rejection after the baseline in any receipt root of the later read persists, counted before counters_reset: a '
                       'recorded root above its baseline count, and a root outside the baseline scope from 0 only when that scope recorded '
                       'every affected root (with omitted keys it is not counted and the check is scope_not_bounded)',
}
FINDINGS_SCOPE_DIMENSIONS = ('projects', 'producers', 'workflows', 'roots', 'roots_read', 'roots_rejected')
FINDINGS_SCOPE_KEYS = 64
FINDINGS_SCOPE_COMBINATIONS = FINDINGS_RULES['scope_combinations']
FINDINGS_COMBINATION_FIELDS = ('project', 'producer', 'workflow')
# Labels that name a classification rather than a declared identifier; matched only as that class.
FINDINGS_CLASS_LABELS = ('unattributed', 'declared_invalid', 'multiple', 'unknown')
# Outcome causes whose recovery is judged per affected (project, producer, workflow) combination.
FINDINGS_COMBINATION_CAUSES = frozenset({'oa_join/missing_delivery_link', 'oa_join/conflicting_delivery_link',
                                         'oa_join/delivery_link_not_emitted_for_kind', 'delivery/failed'})
FINDINGS_NEXT_STEP = ('compare a new baseline: read the findings again, then send the recovery_check that read returns with a later, '
                      'non-overlapping window')
# A declared label that is not a bounded identifier is never echoed; it is grouped under this classification instead.
FINDINGS_INVALID_LABEL = 'declared_invalid'
FINDINGS_BOUNDARIES = ('emission', 'ingestion', 'oa_join', 'delivery', 'verified_use', 'human_feedback')
FINDINGS_STATUSES = ('findings', 'no_finding', 'insufficient', 'stale', 'incompatible', 'partial', 'unavailable', 'error')
RECOVERY_STATES = ('recovered', 'persists', 'not_demonstrated', 'incompatible', 'rejected')
FINDINGS_SEVERITY = ('high', 'medium', 'low')
# Evidence gaps: a stage nobody has evidenced yet. Returned with the same typed shape and recovery check, but never counted as an
# actionable defect, so a population with only these gaps is no_finding.
FINDINGS_EVIDENCE_GAPS = frozenset({'verified_use/observed_use_not_emitted', 'human_feedback/delivered_unanswered',
                                    'oa_join/delivery_link_not_emitted_for_kind'})
_CAUSE_KEY_RE = re.compile(r'c1:[a-z_]{1,24}/[a-z0-9_]{1,64}')
FINDINGS_OWNERS = {
    # The existing OA owners named by the shared contract; Telemetry returns evidence and never applies an action.
    'review': 'OA AL08/AL09 (generation, request counts, missing joins, corrections, verified use, repeated causes, comparable periods)',
    'research_return': 'OA AL17A/AL17B (research and report-return evidence; no Wave 5 scope change)',
    'stability': 'OA AL19/AL21 (before and after coverage, reliability regressions, cause, affected systems and later recovery)',
    'qualification': 'OA AL22-24/AL31 (reproducible checks and evidence gaps for final qualification and the playbook)',
}
# cause: boundary, evidence class, severity cap, the party that must act, the owner role, the action and the recovery condition.
FINDINGS_CAUSES = {
    'ingestion/receipt_root_unavailable': (
        'ingestion', 'collection_state', 'high', 'agent-telemetry', 'stability',
        'restore the configured receipt root on the collecting host and let the next normal collection read it; no manual import',
        'a later healthy generation reads every receipt root with complete coverage'),
    'ingestion/receipt_root_never_collected': (
        'ingestion', 'collection_state', 'high', 'agent-telemetry', 'stability',
        'confirm the receipt root path in the private configuration; the next normal collection must succeed for it',
        'a later healthy generation reads every receipt root with complete coverage'),
    'ingestion/receipts_rejected': (
        'ingestion', 'collector_counter', 'medium', 'oa-producer', 'stability',
        'return the rejection reasons to the producer owner; the writer must emit receipts the outcome-receipts-v1 reader accepts',
        'after the baseline, later scans of every affected receipt root read new receipts (at least the required number in total) and '
        'reject none of them; the count is cumulative, so a scan that reads nothing neither clears nor recovers it'),
    'oa_join/missing_delivery_link': (
        'oa_join', 'observed', 'high', 'oa-producer', 'review',
        'the producer emits the owner task timing (timing.interval with task_id and terminal_state) or the exact single-attempt OA Run '
        'proof for each started outcome',
        'in a later healthy generation, a window that starts after the baseline window shows no ingested start without a delivery link '
        'among at least the required starts'),
    'oa_join/delivery_link_not_emitted_for_kind': (
        'oa_join', 'absence', 'medium', 'oa-producer', 'review',
        'the OA owner decides whether these outcome kinds should carry a delivery link; none of their starts in this population has '
        'one, so the absence is a producer contract question, not a broken join',
        'a later window in which these outcome kinds carry delivery evidence, or an owner decision that they need none'),
    'oa_join/conflicting_delivery_link': (
        'oa_join', 'observed', 'high', 'oa-producer', 'review',
        'the producer keeps one owner for each outcome identity so its delivery link resolves to one task owner',
        'in a later healthy generation, a later window shows no start with a conflicting delivery link among at least the required starts'),
    'delivery/failed': (
        'delivery', 'observed', 'high', 'oa', 'stability',
        'the OA reliability owner reviews the failed deliveries; Telemetry names no cause beyond the failed terminal state',
        'in a later healthy generation, a later window shows no failed delivery among at least the required delivery-evidenced starts'),
    'verified_use/observed_use_not_emitted': (
        'verified_use', 'absence', 'medium', 'oa-producer', 'research_return',
        'the producer emits observed_use with a use_id on the receiving receipt (outcome-receipts-v1, optional, already accepted by this '
        'reader); until then use stays unknown, never zero',
        'in a later healthy generation, a later window has observed_use evidence on its delivered requests'),
    'verified_use/reference_without_upstream_outcome': (
        'verified_use', 'observed', 'medium', 'oa-producer', 'research_return',
        'the producer adds upstream_outcome_id to each upstream reference', 'a later window carries no reference without upstream_outcome_id'),
    'verified_use/reference_without_version': (
        'verified_use', 'observed', 'medium', 'oa-producer', 'research_return',
        'the producer adds upstream_result_version to each upstream reference', 'a later window carries no reference without upstream_result_version'),
    'verified_use/reference_without_use_id': (
        'verified_use', 'observed', 'medium', 'oa-producer', 'research_return',
        'the producer adds use_id to each upstream reference', 'a later window carries no reference without use_id'),
    'verified_use/reference_without_request': (
        'verified_use', 'observed', 'medium', 'oa-producer', 'research_return',
        'the producer adds parent_intent_id to the outcome that carries the reference', 'a later window carries no reference without a request'),
    'human_feedback/delivered_unanswered': (
        'human_feedback', 'observed', 'low', 'oa', 'review',
        'the OA review owner decides whether these delivered results need an explicit verdict; Telemetry never requests one',
        'in a later healthy generation, a later window has no delivered request without an authenticated verdict'),
}
# The comparison causes are named per metric or coverage gate; their recovery is a new declared change and comparison.
COMPARISON_ADVERSE = {'verified_results': 'lower', 'verified_given_evidence': 'lower', 'accepted': 'lower', 'known_use': 'lower',
                      'downstream_use': 'lower', 'rework': 'higher', 'repairs': 'higher', 'corrections': 'higher',
                      'needs_changes': 'higher', 'manual_touches': 'higher'}
# AT15: the matched-comparison metrics and the gate whose values can come only from the operator's input (a review verdict, an authenticated
# command or correction, the attention timer) are retired from the restricted read, and no finding is derived from them.
COMPARISON_RETIRED_METRICS = ('accepted', 'needs_changes', 'review_coverage', 'attention_coverage', 'manual_touches', 'corrections',
                              'rework')
COMPARISON_RETIRED_GATES = ('review',)
FINDINGS_RETIRED_CAUSES = frozenset({'human_feedback/delivered_unanswered',
                                     *(f'comparison/{name}_regression' for name in COMPARISON_RETIRED_METRICS if name in COMPARISON_ADVERSE),
                                     *(f'measurement/{gate}_coverage_changed' for gate in COMPARISON_RETIRED_GATES)})
COMPARISON_BOUNDARY = {'verified_results': 'delivery', 'verified_given_evidence': 'delivery', 'accepted': 'human_feedback',
                       'known_use': 'verified_use', 'downstream_use': 'verified_use', 'rework': 'human_feedback', 'repairs': 'delivery',
                       'corrections': 'human_feedback', 'needs_changes': 'human_feedback', 'manual_touches': 'human_feedback',
                       'delivery': 'oa_join', 'origin': 'emission', 'review': 'human_feedback', 'use': 'verified_use'}
FINDINGS_BASIS = (
    'Findings are derived from the sections of this same feedback read (one generation, one cutoff, one population); they add no scan. '
    'Repeated symptoms are grouped by cause, never by project, and each finding keeps every affected project count (top rows plus an '
    'exact remainder). A finding is classified at the first boundary its evidence establishes: emission is never established because '
    'outcome-receipts-v1 carries no creation count, and later stages of affected items are not inferred. Recovery needs a caller-supplied '
    'recovery_check from an earlier finding, a later healthy generation, a later non-overlapping window, the same definitions and scope, '
    'and an equivalent denominator in total and inside every affected (project, producer, workflow) combination or receipt root; a '
    'newer empty generation, or one in which an affected combination is silent, never clears a finding, a new rejection in any receipt '
    'root persists, and the baseline\'s unknown items stay unknown. Labels that are not bounded identifiers are classified '
    '(declared_invalid), never echoed, and a classification matches only that classification.')


class FindingsRequestError(ValueError):
    """A findings request the reader will not guess; only the findings section fails."""


def _findings_definitions():
    return {'findings': FINDINGS_VERSION, 'rules': FINDINGS_RULES['version'], 'feedback': FEEDBACK_VERSION,
            'request_lineage': REQUEST_LINEAGE_VERSION, 'result_evidence': RESULT_EVIDENCE_VERSION,
            'downstream_use': DOWNSTREAM_USE_VERSION, 'matched_comparison': MATCHED_COMPARISON_VERSION}


def findings_request(raw):
    """(version state, limit, checks) for a findings request. Raises FindingsRequestError on a malformed request."""
    if not isinstance(raw, dict):
        raise FindingsRequestError('feedback.findings must be an object')
    unknown = sorted(str(key) for key in raw if key not in FINDINGS_FIELDS)
    if unknown:
        raise FindingsRequestError(f'feedback.findings has unsupported fields: {", ".join(unknown)}')
    version = raw.get('version')
    if isinstance(version, bool) or not isinstance(version, int):
        raise FindingsRequestError('feedback.findings.version must be an integer')
    limit = raw.get('limit', FINDINGS_LIMIT)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 0 <= limit <= FINDINGS_LIMIT:
        raise FindingsRequestError(f'feedback.findings.limit must be an integer from 0 to {FINDINGS_LIMIT}')
    checks = raw.get('recovery_checks', [])
    if not isinstance(checks, list) or len(checks) > FINDINGS_MAX_CHECKS:
        raise FindingsRequestError(f'feedback.findings.recovery_checks must be a list of at most {FINDINGS_MAX_CHECKS} objects')
    return version, limit, checks


def _bounded_int(value):
    return not isinstance(value, bool) and isinstance(value, int) and 0 <= value < 10 ** 12


def _recovery_check(check):
    """The validated earlier check, or a reason it is malformed. Nothing in it widens the read."""
    if not isinstance(check, dict):
        return None, 'not_an_object'
    # The descriptive fields a finding returned with its check are accepted back and never read as inputs.
    if set(check) - {'version', 'cause_key', 'definitions', 'timezone', 'filters', 'baseline', 'condition', 'falsified_if',
                     'earliest_window_start_at'}:
        return None, 'unsupported_fields'
    key = check.get('cause_key')
    if not isinstance(key, str) or not _CAUSE_KEY_RE.fullmatch(key):
        return None, 'invalid_cause_key'
    if check.get('version') != FINDINGS_VERSION or isinstance(check.get('version'), bool):
        return None, 'unsupported_check_version'
    definitions = check.get('definitions')
    if not isinstance(definitions, dict) or len(definitions) > 16 or not all(
            isinstance(k, str) and len(k) <= 32 and _bounded_int(v) for k, v in definitions.items()):
        return None, 'invalid_definitions'
    filters = check.get('filters')
    if not isinstance(filters, dict) or set(filters) - {'project_id', 'workflow_identity'} or not all(
            isinstance(v, str) and outcomes.IDENTIFIER_RE.fullmatch(v) for v in filters.values()):
        return None, 'invalid_filters'
    if not isinstance(check.get('timezone'), str) or len(check['timezone']) > 64:
        return None, 'invalid_timezone'
    baseline = check.get('baseline')
    if not isinstance(baseline, dict):
        return None, 'invalid_baseline'
    parsed = {}
    for name in ('generation_run_id', 'affected', 'denominator', 'local_dates'):
        if not _bounded_int(baseline.get(name)):
            return None, f'invalid_baseline_{name}'
        parsed[name] = baseline[name]
    for name in ('as_of', 'window_start_at', 'window_end_at'):
        at = _feedback_instant(baseline.get(name))
        if at is None:
            return None, f'invalid_baseline_{name}'
        parsed[name] = at
    if parsed['local_dates'] < 1:
        return None, 'invalid_baseline_local_dates'
    versions = baseline.get('source_versions', {})
    if not isinstance(versions, dict) or len(versions) > FEEDBACK_MAX_SOURCE_VERSIONS or not all(
            isinstance(p, str) and outcomes.IDENTIFIER_RE.fullmatch(p) and isinstance(v, list) and len(v) <= FEEDBACK_MAX_SOURCE_VERSIONS
            and all(isinstance(x, str) and outcomes.IDENTIFIER_RE.fullmatch(x) for x in v) for p, v in versions.items()):
        return None, 'invalid_baseline_source_versions'
    parsed['source_versions'] = {p: sorted(v) for p, v in versions.items()}
    # The affected scope: every affected project, producer, workflow or receipt root with its baseline denominator.
    scope = baseline.get('scope')
    if not isinstance(scope, dict) or set(scope) - set(FINDINGS_SCOPE_DIMENSIONS) - {'omitted_keys', 'combinations', 'omitted_combinations'}:
        return None, 'invalid_baseline_scope'
    for name in ('omitted_keys', 'omitted_combinations'):
        if name in scope and not _bounded_int(scope[name]):
            return None, 'invalid_baseline_scope'
    combinations = scope.get('combinations')
    if combinations is not None:
        if not isinstance(combinations, list) or len(combinations) > FINDINGS_SCOPE_COMBINATIONS:
            return None, 'invalid_baseline_scope'
        for entry in combinations:
            if not (isinstance(entry, dict) and set(entry) == {*FINDINGS_COMBINATION_FIELDS, 'classes', 'denominator'}
                    and _bounded_int(entry['denominator'])
                    and all(isinstance(entry[f], str) and outcomes.IDENTIFIER_RE.fullmatch(entry[f]) for f in FINDINGS_COMBINATION_FIELDS)
                    and isinstance(entry['classes'], list) and all(c in FINDINGS_COMBINATION_FIELDS for c in entry['classes'])
                    and len(set(entry['classes'])) == len(entry['classes'])
                    and all(entry[c] in FINDINGS_CLASS_LABELS for c in entry['classes'])):
                return None, 'invalid_baseline_scope'
    for dimension in FINDINGS_SCOPE_DIMENSIONS:
        values = scope.get(dimension, {})
        if not isinstance(values, dict) or len(values) > FINDINGS_SCOPE_KEYS or not all(
                isinstance(k, str) and outcomes.IDENTIFIER_RE.fullmatch(k) and _bounded_int(v) for k, v in values.items()):
            return None, 'invalid_baseline_scope'
    parsed['scope'] = {dimension: dict(scope[dimension]) for dimension in FINDINGS_SCOPE_DIMENSIONS if dimension in scope}
    parsed['scope']['omitted_keys'] = scope.get('omitted_keys', 0)
    if combinations is not None:
        parsed['scope']['combinations'] = [dict(entry, classes=list(entry['classes'])) for entry in combinations]
        parsed['scope']['omitted_combinations'] = scope.get('omitted_combinations', 0)
    return {'cause_key': key, 'definitions': dict(definitions), 'timezone': check['timezone'], 'filters': dict(filters),
            'baseline': parsed}, None


def _counted_rows(counter, limit):
    """Top rows by count plus the exact remainder, so the rows and the remainder always sum to the total."""
    ordered = sorted(counter.items(), key=lambda pair: (-pair[1], pair[0]))
    shown = [{'key': key, 'count': count} for key, count in ordered[:limit]]
    rest = ordered[limit:]
    return {'distinct': len(ordered), 'rows': shown, 'omitted_keys': len(rest), 'omitted_count': sum(count for _key, count in rest),
            'total': sum(counter.values())}


def _severity(count, denominator, cap):
    share = count / denominator if denominator else None
    thresholds = FINDINGS_RULES['severity_share']
    level = 'high' if share is not None and share >= thresholds['high'] else 'medium' if share is not None and share >= thresholds['medium'] else 'low'
    return FINDINGS_SEVERITY[max(FINDINGS_SEVERITY.index(level), FINDINGS_SEVERITY.index(cap))], share


def _boundary_states(boundary, *, ingestion_ok):
    """The state each boundary has for a finding classified at ``boundary``: earlier ones as established, later ones not inferred."""
    states = {}
    position = FINDINGS_BOUNDARIES.index(boundary)
    for index, name in enumerate(FINDINGS_BOUNDARIES):
        if name == 'emission':
            states[name] = 'gap' if boundary == 'emission' else 'not_established'
        elif index < position:
            states[name] = 'observed' if (name != 'ingestion' or ingestion_ok) else 'partial'
        elif index == position:
            states[name] = 'gap'
        else:
            states[name] = 'not_inferred'
    if boundary == 'human_feedback':
        states['verified_use'] = 'independent'  # a verdict never needs, and never implies, observed use
    return states


def _finding_unit(reason, has_items):
    if has_items or reason.startswith(('oa_join/', 'delivery/')):
        return 'outcomes'
    if reason.startswith('ingestion/receipt_root'):
        return 'receipt roots'
    if reason == 'ingestion/receipts_rejected' or reason.startswith('verified_use/reference'):
        return 'receipts'
    if reason.startswith('measurement/'):
        return 'coverage gate'
    return 'requests'


def _visible(rows, as_of):
    """The receipts of one outcome timed at or before as_of, in ledger order."""
    return [r for r in rows if (at := usage.parse_timestamp(r.get('at'))) is not None and at <= as_of]


def _findings_producers(connection, starts, as_of):
    """Each start's producers from its receipts visible at as_of, from the read's memoized receipt pass (no new scan)."""
    by_outcome = _receipts(connection)[0]
    return {item['outcome_id']: {str(r['producer']) for r in _visible(by_outcome.get(item['outcome_id'], ()), as_of)} for item in starts}


def _findings_linked(connection, as_of):
    """(producer, outcome_kind) pairs with delivery evidence on any outcome visible at as_of, also before the read window.

    Reads the performance projection and receipt pass this read already memoized at as_of; it adds no scan.
    """
    performance = performance_rows(connection, as_of)
    by_outcome = _receipts(connection)[0]
    linked = set()
    for oid, fact in performance.items():
        if (fact or {}).get('status') not in FEEDBACK_OBSERVED:
            continue
        visible = _visible(by_outcome.get(oid, ()), as_of)
        kind = next((r.get('outcome_kind') for r in visible if r.get('outcome_kind')), None)
        linked.update((str(r['producer']), kind) for r in visible)
    return linked


def _label(value, missing='unattributed'):
    """A declared value safe to return: a bounded identifier, else its classification. Free text is never echoed."""
    if value is None or value == '':
        return missing
    return value if isinstance(value, str) and outcomes.IDENTIFIER_RE.fullmatch(value) else FINDINGS_INVALID_LABEL


def findings_unavailable(raw, reason, now=None):
    """The findings section when the feedback read itself cannot run: nothing found, nothing cleared, nothing counted.

    actionable and evidence_gaps are null (not observed), never zero.
    """
    try:
        version, limit, raw_checks = findings_request(raw)
    except FindingsRequestError as error:
        return {'contract': FEEDBACK_CONTRACT, 'version': FINDINGS_VERSION, 'status': 'error', 'error': str(error), 'findings': [], 'recovery': [],
                'actionable': None, 'evidence_gaps': None}
    recovery = []
    for entry in raw_checks:
        check, why = _recovery_check(entry)
        recovery.append({'status': 'rejected', 'reason': why, 'cause_key': None} if check is None else
                        {'status': 'not_demonstrated', 'reason': reason, 'cause_key': check['cause_key'],
                         'original_unknown_effects': 'preserved'})
    return {'contract': FEEDBACK_CONTRACT, 'version': FINDINGS_VERSION, 'supported_versions': list(FINDINGS_SUPPORTED_VERSIONS),
            'definition': FINDINGS_DEFINITION, 'read_only': True,
            'status': 'unavailable' if version in FINDINGS_SUPPORTED_VERSIONS else 'incompatible', 'status_reasons': [reason],
            'findings': [], 'actionable': None, 'evidence_gaps': None, 'recovery': recovery,
            'truncation': {'total': None, 'shown': 0, 'omitted': None, 'limit': limit}}


def _item_label(value, values):
    if len(values) > 1:
        return 'multiple'
    return _label(value)


def _workflow_label(item):
    """An outcome's workflow label. The feedback population keeps only an identifier-valid workflow_identity, so a free-text
    one is recovered from its declared state as declared_invalid instead of reading as unattributed."""
    if len(item['workflows']) > 1:
        return 'multiple'
    if item.get('workflow_state') == 'declared_invalid':
        return FINDINGS_INVALID_LABEL
    return _label(item['workflow_identity'])


def _classified(label, identifier):
    """A (label, is_class) pair: is_class when the label is a classification, never when an identifier is spelled like one."""
    return label, label in FINDINGS_CLASS_LABELS and label != identifier


def _scope_counts(items, producers_of):
    """Each scope dimension's count of ``items`` per key, and each (project, producer, workflow) combination's: the denominator a
    recovery needs inside every affected key. A combination keeps whether each label is a classification, so a class matches only
    that class."""
    counts = {'projects': Counter(), 'producers': Counter(), 'workflows': Counter(), 'combinations': Counter()}
    for item in items:
        project = _item_label(item['project_id'], item['project_ids'])
        workflow = _workflow_label(item)
        counts['projects'][project] += 1
        counts['workflows'][workflow] += 1
        project_key = _classified(project, item['project_id'] if len(item['project_ids']) <= 1 else None)
        workflow_key = _classified(workflow, item['workflow_identity'] if len(item['workflows']) <= 1
                                   and item.get('workflow_state') != 'declared_invalid' else None)
        for producer in producers_of.get(item['outcome_id']) or {None}:
            label = _label(producer, 'unknown')
            counts['producers'][label] += 1
            counts['combinations'][(project_key, _classified(label, producer), workflow_key)] += 1
    return counts


def _combination_entry(key, denominator):
    """The returned form of one combination: its three labels, the fields matched as a class, and a denominator."""
    entry = {field: label for field, (label, _is_class) in zip(FINDINGS_COMBINATION_FIELDS, key)}
    entry['classes'] = [field for field, (_label, is_class) in zip(FINDINGS_COMBINATION_FIELDS, key) if is_class]
    entry['denominator'] = int(denominator)
    return entry


def _combination_key(entry):
    return tuple((entry[field], field in entry['classes']) for field in FINDINGS_COMBINATION_FIELDS)


def _baseline_scope(affected_keys, population):
    """The recovery baseline's scope: each affected key with its baseline denominator, bounded per dimension."""
    scope, omitted = {}, 0
    for dimension in FINDINGS_SCOPE_DIMENSIONS:
        keys = affected_keys.get(dimension)
        if keys is None:
            continue
        counts = population.get(dimension) or {}
        ordered = sorted(keys, key=lambda key: (-counts.get(key, 0), key))
        kept = [key for key in ordered if outcomes.IDENTIFIER_RE.fullmatch(key)][:FINDINGS_SCOPE_KEYS]
        omitted += len(ordered) - len(kept)
        scope[dimension] = {key: int(counts.get(key, 0)) for key in kept}
    scope['omitted_keys'] = omitted
    combinations = affected_keys.get('combinations')
    if combinations is not None:
        counts = population.get('combinations') or {}
        ordered = sorted(combinations, key=lambda key: (-counts.get(key, 0), key))
        valid = [key for key in ordered if all(outcomes.IDENTIFIER_RE.fullmatch(label) for label, _is_class in key)]
        kept = valid[:FINDINGS_SCOPE_COMBINATIONS]
        scope['combinations'] = [_combination_entry(key, counts.get(key, 0)) for key in kept]
        scope['omitted_combinations'] = len(ordered) - len(kept)
    return scope


COMPARISON_COUNT_BASIS = {
    'lower': 'after-side shortfall: the before-side rate times the after-side denominator, less the after-side numerator, over the '
             'after-side denominator',
    'higher': 'after-side excess: the after-side numerator less the before-side rate (or mean) times the after-side denominator, over '
              'the after-side denominator and never above it',
    'either': 'after-side coverage difference: the after-side numerator against the before-side coverage times the after-side '
              'denominator, in either direction, over the after-side denominator',
}


def _after_side_difference(matched, direction):
    """(count, denominator) on the after side: its shortfall or excess against the before-side rate, one population, never above it."""
    before, after = matched.get('before') or {}, matched.get('after') or {}
    denominator = int(round(after.get('denominator') or 0))
    if not before.get('denominator') or not denominator or after.get('numerator') is None or before.get('numerator') is None:
        return 0, denominator
    expected = before['numerator'] / before['denominator'] * denominator
    if direction == 'lower':
        gap = expected - after['numerator']
    elif direction == 'higher':
        gap = after['numerator'] - expected
    else:
        gap = abs(after['numerator'] - expected)
    count = int(math.floor(round(max(0.0, gap), 9) + 0.5))
    return min(count, denominator), denominator


def _valid_versions(view):
    """Producer source versions safe to return and compare: bounded identifiers only; others are counted, never echoed."""
    producers = ((view.get('source_versions') or {}).get('producers') or {})
    kept, withheld = {}, 0
    for producer, values in producers.items():
        if not (isinstance(producer, str) and outcomes.IDENTIFIER_RE.fullmatch(producer)):
            withheld += len(values) if isinstance(values, list) else 1
            continue
        valid = sorted(v for v in values if isinstance(v, str) and outcomes.IDENTIFIER_RE.fullmatch(v))
        withheld += len(values) - len(valid)
        kept[producer] = valid
    return kept, withheld


def findings_view(connection, raw, *, view, parsed, starts, sources, read_error=None):
    """AT08: one bounded, typed finding per cause from this read's sections, with a falsifiable recovery check."""
    base = {'contract': FEEDBACK_CONTRACT, 'version': FINDINGS_VERSION, 'supported_versions': list(FINDINGS_SUPPORTED_VERSIONS),
            'definition': FINDINGS_DEFINITION, 'definitions': _findings_definitions(), 'rules': dict(FINDINGS_RULES),
            'statuses': list(FINDINGS_STATUSES), 'basis': FINDINGS_BASIS, 'owners': dict(FINDINGS_OWNERS), 'read_only': True}
    try:
        version, limit, raw_checks = findings_request(raw)
    except FindingsRequestError as error:
        return {**base, 'status': 'error', 'error': str(error), 'findings': [], 'recovery': [], 'actionable': None, 'evidence_gaps': None}
    if version not in FINDINGS_SUPPORTED_VERSIONS:
        return {**base, 'status': 'incompatible', 'status_reasons': [f'unsupported_findings_version:{version}'], 'findings': [], 'recovery': [],
                'actionable': None, 'evidence_gaps': None,
                'detail': f'this reader returns findings version {", ".join(map(str, FINDINGS_SUPPORTED_VERSIONS))}; '
                          'request a supported version or omit findings for the earlier response'}
    checks = []
    for entry in raw_checks:
        check, why = _recovery_check(entry)
        checks.append((check, why))
    generation = view.get('generation') or {}
    as_of = parsed['as_of']
    feedback_status = view.get('status')
    versions, versions_withheld = _valid_versions(view)
    inputs = {'generation': {key: generation.get(key) for key in ('run_id', 'digest', 'finished_at', 'freshness')},
              'as_of': _feedback_iso(as_of), 'observed_at': view.get('observed_at'), 'comparison_key': view.get('comparison_key'),
              'bounds': {key: (view.get('bounds') or {}).get(key) for key in ('timezone', 'start_at', 'end_at', 'local_dates')},
              'filters': dict(parsed['filters']), 'definitions': _findings_definitions(),
              # Only bounded identifiers are returned; a free-text or oversized version is counted as withheld, never echoed.
              'source_versions': {'receipt_interface': (view.get('source_versions') or {}).get('receipt_interface'), 'producers': versions,
                                  'truncated': bool((view.get('source_versions') or {}).get('truncated')), 'withheld': versions_withheld}}
    unavailable = read_error is not None or feedback_status == 'unavailable'
    if unavailable:
        reasons = ['read_failed'] if read_error is not None else list(view.get('status_reasons') or ['unavailable'])
        recovery = [_recovery_result(check, why, None, None, inputs, parsed, healthy=False, health_reason='read_unavailable')
                    for check, why in checks]
        # Nothing was observed, so the counts are null (not observed), never an observed zero.
        return {**base, 'status': 'unavailable', 'status_reasons': reasons, 'inputs': inputs, 'findings': [], 'actionable': None,
                'evidence_gaps': None,
                'below_threshold': [], 'insufficient_inputs': [], 'unobserved': [], 'recovery': recovery,
                'last_good': {'generation': inputs['generation'],
                              'detail': 'no finding is cleared by an unavailable read; earlier findings keep their own timestamps'},
                'truncation': {'total': None, 'shown': 0, 'omitted': None, 'limit': limit}}
    rules = FINDINGS_RULES
    rows_limit, sample_limit = rules['group_rows'], min(rules['sample_ids'], parsed['detail_limit'])
    producers_of = _findings_producers(connection, starts, as_of)
    bad_roots = {source['producer']: source for source in sources
                 if source['coverage'] == 'missing' or source['reason'] == 'receipt_root_unavailable'}
    ingestion_ok = not any(source['coverage'] != 'complete' for source in sources)
    causes = {}
    denominators = {}
    # Each cause's denominator population per scope key (project, producer, workflow, receipt root), so a recovery can require an
    # equivalent denominator inside the cause's own affected scope, not only in total.
    scopes = {}

    def add(reason, count, denominator, *, items=None, extra=None, scope=None, population=None, affected_scope=None):
        if reason in FINDINGS_RETIRED_CAUSES:
            return  # AT15: evidence that only the operator's input can supply is never a finding
        causes[reason] = {'count': count, 'denominator': denominator, 'items': items or [], 'extra': extra or {}, 'scope': scope or {}}
        denominators[reason] = denominator
        if population is not None:
            scopes[reason] = _scope_counts(population, producers_of)
            causes[reason]['affected_scope'] = {dimension: set(counter) for dimension, counter in
                                                _scope_counts(items or [], producers_of).items()}
        else:
            scopes[reason] = (affected_scope or {}).get('population') or {}
            causes[reason]['affected_scope'] = (affected_scope or {}).get('affected') or {}

    # Ingestion: unavailable or never-collected roots, and receipts the reader rejected.
    complete_roots = Counter(_label(s['root_id'], 'unknown') for s in sources if s['coverage'] == 'complete')
    for reason, picked in (('receipt_root_unavailable', [s for s in sources if s['reason'] == 'receipt_root_unavailable']),
                           ('receipt_root_never_collected', [s for s in sources if s['reason'] == 'never_collected'])):
        held = [item for item in starts if producers_of[item['outcome_id']] & {s['producer'] for s in picked}]
        add(f'ingestion/{reason}', len(picked), len(sources), items=held,
            scope={'roots': sorted({_label(s['root_id'], 'unknown') for s in picked}),
                   'producers': sorted({_label(s['producer'], 'unknown') for s in picked})},
            extra={'possibly_affected_starts': len(held)},
            # Recovery needs every affected root read again with complete coverage.
            affected_scope={'population': {'roots': complete_roots}, 'affected': {'roots': {_label(s['root_id'], 'unknown') for s in picked}}})
    # Rejections are cumulative per root (each receipt line is counted once by the reader), against every line it read, so a later
    # scan that reads nothing neither hides nor clears them. The by-reason detail is the most recent scan's, the only one stored.
    last_scan = Counter()
    for source in sources:
        last_scan.update(source['last_scan_rejections'])
    rejected_roots = [s for s in sources if s['events_rejected']]
    read_by_root = Counter({_label(s['root_id'], 'unknown'): s['events_ingested'] + s['events_rejected'] for s in sources})
    rejected_by_root = Counter({_label(s['root_id'], 'unknown'): s['events_rejected'] for s in sources})
    affected_roots = {_label(s['root_id'], 'unknown') for s in rejected_roots}
    add('ingestion/receipts_rejected', sum(s['events_rejected'] for s in sources), sum(read_by_root.values()),
        scope={'roots': sorted(affected_roots)},
        extra={'rejected_by_reason': dict(sorted(last_scan.items())),
               'rejected_basis': 'count and denominator are cumulative per receipt root since it was configured (each line counted '
                                 'once); rejected_by_reason is the most recent scan of each root, the only breakdown the store keeps'},
        affected_scope={'population': {'roots_read': read_by_root, 'roots_rejected': rejected_by_root},
                        'affected': {'roots_read': affected_roots, 'roots_rejected': affected_roots}})
    # OA join and delivery over the supported starts; an item whose producer root is unavailable stays at ingestion.
    joinable = [item for item in starts if not (producers_of[item['outcome_id']] & set(bad_roots))]
    evidenced = [item for item in joinable if item['status'] in FEEDBACK_OBSERVED]
    # A missing link is a join defect for an outcome kind its producer has linked in any receipt visible at as_of, also before this
    # window, so starts that all stop joining are a join regression. A kind its producer has never linked is an evidence gap (the
    # producer does not emit links for it), never a broken join.
    linked = _findings_linked(connection, as_of)
    linked_kinds = {kind for _producer, kind in linked}
    in_window_kinds = {item['outcome_kind'] for item in evidenced}
    upstream = {'emission': 'not_established', 'reason': 'no_producer_creation_evidence',
                'detail': 'outcome-receipts-v1 carries no creation count, so a loss before ingestion cannot be stated'}
    linked_item = lambda item: any((producer, item['outcome_kind']) in linked for producer in producers_of[item['outcome_id']])
    linkable = [item for item in joinable if linked_item(item)]
    for reason in ('missing_delivery_link', 'conflicting_delivery_link'):
        hit = [item for item in linkable if item['status'] in ('unknown', 'not_classified') and item['reason'] == reason]
        regressed = sorted({_label(item['outcome_kind'], 'unknown') for item in hit if item['outcome_kind'] not in in_window_kinds})
        add(f'oa_join/{reason}', len(hit), len(linkable), items=hit, population=linkable,
            extra={'starts_with_delivery_evidence': len(evidenced),
                   'outcome_kinds_with_links': sorted({_label(k, 'unknown') for k in linked_kinds}),
                   'outcome_kinds_linked_only_before': regressed,
                   'linkage_basis': 'outcome kinds each producer has linked with delivery evidence on any outcome visible at as_of, '
                                    'including before the window; a listed kind with no linked start in the window stopped joining',
                   'upstream': upstream})
    unlinked = [item for item in joinable if not linked_item(item)]
    add('oa_join/delivery_link_not_emitted_for_kind', len(unlinked), len(joinable), items=unlinked, population=joinable,
        extra={'producer_field': 'timing.interval', 'upstream': upstream})
    failed = [item for item in evidenced if item['status'] == 'failed']
    add('delivery/failed', len(failed), len(evidenced), items=failed, population=evidenced)
    # Verified use and human feedback over the AT05 request matrix; link gaps from AT06 name the missing producer field.
    result = view.get('result_evidence') or {}
    if result.get('status') == 'observed':
        delivered = result['facts']['delivered']['by_state'].get('verified', 0)
        support = (result.get('producer_support') or {}).get('status') or {}
        not_emitted = support.get('observed_use') == 'not_emitted'
        add('verified_use/observed_use_not_emitted', delivered if not_emitted else 0, delivered,
            extra={'producer_field': 'observed_use', 'requests_eligible': result['eligible']})
        add('human_feedback/delivered_unanswered', result['totals']['delivered_unanswered'], delivered,
            extra={'reviewed': result['totals']['reviewed'], 'requests_eligible': result['eligible']})
    downstream = view.get('downstream_use') or {}
    if downstream.get('status') == 'observed':
        references = (downstream.get('coverage') or {}).get('reference_receipts', 0)
        gaps = {row['reason']: row for row in (downstream.get('coverage') or {}).get('gaps', [])}
        for reason in LINK_GAPS:
            row = gaps.get(reason)
            add(f'verified_use/{reason}', row['count'] if row else 0, references,
                extra={'producer_field': LINK_GAPS[reason][0], 'producer': row['owner'] if row else None})
    # AT07: an established adverse matched difference, or a coverage change that withheld a claim (measurement only).
    insufficient_inputs, unsupported = [], []
    comparison = view.get('matched_comparison') or {}
    if comparison.get('status') == 'error':
        unsupported.append({'input': 'matched_comparison', 'reason': 'comparison_request_error', 'detail': comparison.get('error')})
    elif comparison.get('status') == 'insufficient':
        insufficient_inputs.append({'input': 'matched_comparison', 'reasons': comparison.get('reasons'),
                                    'next_observation': comparison.get('next_observation')})
    elif comparison.get('status') in ('comparable', 'descriptive'):
        gates = Counter()
        for name, metric in comparison['metrics'].items():
            if name in COMPARISON_RETIRED_METRICS:
                continue  # AT15: a retired metric is neither a regression nor withheld by a gate
            for reason in metric['withheld_reasons']:
                if reason.startswith('coverage_changed:'):
                    gates[reason.split(':', 1)[1]] += 1
            adverse = COMPARISON_ADVERSE.get(name)
            if adverse and metric['claim'] == 'comparable' and metric['established'] and metric['direction'] == adverse:
                matched = metric['matched']
                count, denominator = _after_side_difference(matched, adverse)
                if denominator:
                    add(f'comparison/{name}_regression', count, denominator,
                        extra={'compared': {side: matched[side] for side in COMPARISON_SIDES}, 'metric': name, 'direction': metric['direction'],
                               'standardized': metric['standardized'], 'change': comparison['change'],
                               'comparison_key': comparison['comparison_key'], 'count_basis': COMPARISON_COUNT_BASIS[adverse],
                               'product_recommendation': True})
        for gate, metrics_withheld in gates.items():
            name = COMPARISON_GATES[gate]
            crude = comparison['metrics'][name]['matched']
            count, denominator = _after_side_difference(crude, 'either')
            add(f'measurement/{gate}_coverage_changed', count, denominator,
                extra={'compared': {side: crude[side] for side in COMPARISON_SIDES}, 'coverage_change_pp': comparison['coverage']['changes_pp'][gate],
                       'metrics_withheld': metrics_withheld, 'change': comparison['change'], 'comparison_key': comparison['comparison_key'],
                       'count_basis': COMPARISON_COUNT_BASIS['either'], 'product_recommendation': False})
    # Build typed findings: one per cause, grouped across projects with every project count kept.
    findings, below = [], []
    healthy = feedback_status == 'current'
    degraded = feedback_status in ('stale', 'interrupted')
    for reason, cause in sorted(causes.items()):
        if (cause['count'] or 0) <= 0:  # zero, or not observed (null): neither is a finding
            continue
        key = f'c1:{reason}'
        if reason.startswith(('comparison/', 'measurement/')):
            dimension = reason.split('/', 1)[1]
            boundary = COMPARISON_BOUNDARY.get(cause['extra'].get('metric') or dimension.rsplit('_coverage_changed', 1)[0], 'delivery')
            spec = (boundary, 'derived_matched' if reason.startswith('comparison/') else 'measurement_change', 'medium', 'oa', 'stability',
                    'the OA stability owner reviews the declared change against the matched comparison'
                    if reason.startswith('comparison/') else
                    'no product action: capture of this evidence changed between the sides; the owner stabilizes capture before any comparison claim',
                    'a new declared change compared with the same definitions and rules; never a re-read of this one')
        else:
            spec = FINDINGS_CAUSES[reason]
        boundary, evidence_class, cap, actor, role, action, condition = spec
        # One unavailable receipt root already blocks every start it would carry, so it needs no repetition.
        if cause['count'] < (1 if reason.startswith('ingestion/receipt_root') else rules['min_affected']):
            below.append({'cause_key': key, 'boundary': boundary, 'count': cause['count'], 'denominator': cause['denominator']})
            continue
        severity, share = _severity(cause['count'], cause['denominator'], cap)
        items = cause['items']
        # Every label is a bounded identifier or its classification: free text (a prose workflow, a project name) is never echoed.
        item_scope = _scope_counts(items, producers_of)
        projects, workflows, producers = item_scope['projects'], item_scope['workflows'], item_scope['producers']
        kinds = Counter(_label(item['outcome_kind'], 'unknown') for item in items)
        times = sorted(item['started_at'] or item['first_at'] for item in items)
        ids = sorted(item['outcome_id'] for item in items)
        recoverable = not reason.startswith(('comparison/', 'measurement/'))
        product = cause['extra'].pop('product_recommendation', boundary in ('delivery',) and reason == 'delivery/failed')
        affected = {'count': cause['count'], 'denominator': cause['denominator'], 'share': round(share, 4) if share is not None else None,
                    'unit': _finding_unit(reason, bool(items)),
                    **cause['scope']}
        if items:
            affected.update({'projects': _counted_rows(projects, rows_limit), 'workflows': _counted_rows(workflows, rows_limit),
                             'outcome_kinds': _counted_rows(kinds, rows_limit)})
            # A receipt-root cause already names its producers; outcome causes count them like projects.
            affected.setdefault('producers', _counted_rows(producers, rows_limit))
        else:
            affected.update({'projects': None, 'workflows': None,
                             'projects_reason': 'this evidence is request- or collection-level; the AT05/AT06 sections of this read hold '
                                                'its population'})
        finding = {
            'cause_key': key, 'boundary': boundary, 'reason': reason.split('/', 1)[1], 'evidence_class': evidence_class,
            'established_boundary': boundary, 'boundaries': _boundary_states(boundary, ingestion_ok=ingestion_ok),
            'severity': severity, 'actionable': reason not in FINDINGS_EVIDENCE_GAPS,
            'kind': 'evidence_gap' if reason in FINDINGS_EVIDENCE_GAPS else 'defect',
            'product_recommendation': bool(product), 'degraded': degraded,
            'affected': affected, **cause['extra'],
            'coverage': {'sources': 'complete' if ingestion_ok else 'partial', 'feedback_status': feedback_status,
                         'denominator': cause['denominator']},
            'timestamps': {'first_affected_at': _feedback_iso(times[0]) if times else None,
                           'last_affected_at': _feedback_iso(times[-1]) if times else None,
                           'as_of': _feedback_iso(as_of), 'observed_at': view.get('observed_at'),
                           'generation_finished_at': generation.get('finished_at')},
            'inputs': {'generation_run_id': generation.get('run_id'), 'generation_digest': generation.get('digest'),
                       'comparison_key': view.get('comparison_key'), 'definitions': _findings_definitions()},
            'owner': {'acts': actor, 'role': role, 'existing_owner': FINDINGS_OWNERS[role],
                      'stability': FINDINGS_OWNERS['stability'], 'qualification': FINDINGS_OWNERS['qualification']},
            'suggested_action': action, 'applied': False,
            'producer_gap': ({'owner': 'OA producer', 'interface': outcomes.RECEIPT_INTERFACE,
                              'field': cause['extra'].get('producer_field') or ('timing.interval' if reason.startswith('oa_join/') else None),
                              'recovery_order': 'reader first (already released), then producer emission, then a later generation read'}
                             if actor == 'oa-producer' else None),
            'sample_outcome_ids': ids[:sample_limit], 'sample_omitted': max(0, len(ids) - sample_limit),
            'affected_digest': _digest(ids) if ids else None,
            # The next observation that would test this cause: the recovery condition (or, for a comparison, a new declared change).
            'next_check': condition,
        }
        finding['recovery_check'] = ({
            'version': FINDINGS_VERSION, 'cause_key': key, 'definitions': _findings_definitions(), 'timezone': parsed['timezone'],
            'filters': dict(parsed['filters']),
            'baseline': {'generation_run_id': generation.get('run_id'), 'affected': cause['count'], 'denominator': cause['denominator'],
                         'local_dates': (parsed['end'] - parsed['start']).days, 'as_of': _feedback_iso(as_of),
                         'window_start_at': _feedback_iso(parsed['start_at']), 'window_end_at': _feedback_iso(parsed['end_at']),
                         'source_versions': versions,
                         # Each affected project, producer, workflow or receipt root with its own baseline denominator.
                         'scope': _baseline_scope(cause.get('affected_scope') or {}, scopes.get(reason) or {})},
            'condition': condition,
            'falsified_if': 'the later read shows this cause again (persists), or it is not healthy, not later, overlapping, incompatible '
                            'or below the required denominator in total or inside any affected combination or receipt root '
                            '(not_demonstrated)',
            'earliest_window_start_at': _feedback_iso(parsed['end_at']),
        } if recoverable and generation.get('run_id') is not None else None)
        finding['finding_id'] = 'f1-' + hashlib.sha256(json.dumps(
            [key, view.get('comparison_key'), generation.get('run_id'), generation.get('digest'), finding['affected_digest'], cause['count'],
             cause['denominator']], separators=(',', ':')).encode('utf-8')).hexdigest()[:32]
        findings.append(finding)
    findings.sort(key=lambda f: (not f['actionable'], FINDINGS_SEVERITY.index(f['severity']), -f['affected']['count'], f['cause_key']))
    actionable = sum(f['actionable'] for f in findings)
    # What the read cannot establish at all: listed, never a finding and never zero.
    unobserved = [{'subject': 'emission', 'reason': 'no_producer_creation_evidence',
                   'detail': 'upstream creations and emitter loss need producer evidence outcome-receipts-v1 does not carry'}]
    workflow = view.get('workflow_comparison') or {}
    channel = ((workflow.get('dimensions') or {}).get('channel') or {})
    if channel.get('unknown'):
        unobserved.append({'subject': 'channel', 'reason': 'no_channel_evidence', 'requests': channel['unknown'],
                           'detail': 'Voice, dictation, text, mobile and handoff need explicit receipt evidence; host, client, model or '
                                     'prose never establish them'})
    unobserved.append({'subject': 'human_attention', 'reason': 'not_inferred',
                       'detail': 'confirmed attention comes only from attested intervals (see involvement); elapsed time is never attention'})
    eligible = max(len(starts), result.get('eligible') or 0)
    reasons = list(view.get('status_reasons') or [])
    # An evidence gap that covers every joinable start leaves the join unjudged: the read cannot say there is no finding.
    blind = bool(joinable) and len(unlinked) == len(joinable)
    if degraded:
        status = 'stale'
    elif unsupported or not ingestion_ok or feedback_status == 'provisional':
        status = 'partial'
    elif actionable:
        status = 'findings'
    elif eligible < rules['min_eligible'] or insufficient_inputs or blind:
        status = 'insufficient'
        if eligible < rules['min_eligible']:
            reasons.append(f'eligible_below_minimum:{eligible}<{rules["min_eligible"]}')
        if insufficient_inputs:
            reasons.append('comparison_insufficient')
        if blind:
            reasons.append('no_delivery_evidence_for_any_start')
    else:
        status = 'no_finding'
    current = {f['cause_key']: f for f in findings}
    current.update({entry['cause_key']: {**entry, 'affected': {'count': entry['count']}} for entry in below})
    recovery = [_recovery_result(check, why, current, {f'c1:{name}': value for name, value in denominators.items()}, inputs, parsed,
                                 healthy=healthy, health_reason=None if healthy else f'feedback_status:{feedback_status}',
                                 scopes={f'c1:{name}': value for name, value in scopes.items()})
                for check, why in checks]
    shown = findings[:limit]
    return {**base, 'status': status, 'status_reasons': reasons, 'inputs': inputs, 'actionable': actionable,
            'evidence_gaps': len(findings) - actionable, 'findings': shown,
            'below_threshold': below[:FINDINGS_LIMIT], 'insufficient_inputs': insufficient_inputs, 'unsupported': unsupported,
            'unobserved': unobserved, 'recovery': recovery,
            'last_good': {'generation': inputs['generation'], 'degraded': degraded,
                          'detail': 'findings are read from the last successful generation; a stale or interrupted read keeps them '
                                    'with degraded true and clears none'},
            'not_inferred': ['a cause before the first established boundary', 'emitter loss', 'later stages of affected items',
                             'recovery from an empty, overlapping, unhealthy or incompatible read', 'a product change from a coverage change',
                             'human time'],
            'truncation': {'total': len(findings), 'shown': len(shown), 'omitted': len(findings) - len(shown), 'limit': limit,
                           'order': 'actionable before evidence gaps, then severity (high, medium, low), then affected count '
                                    'descending, then cause_key'}}


def _scope_shortfall(baseline, current, share):
    """Each affected scope key whose later denominator is below its required share of the key's own baseline denominator."""
    short = []
    for dimension in FINDINGS_SCOPE_DIMENSIONS:
        for key, then in sorted((baseline.get(dimension) or {}).items()):
            need = max(1, math.ceil(then * share))
            have = int((current.get(dimension) or {}).get(key, 0))
            if have < need:
                short.append({'dimension': dimension, 'key': key, 'denominator': have, 'required_denominator': need})
    return short


def _combination_shortfall(combinations, current, share):
    """(short, matched_by_class): each affected combination below its required share of its own baseline denominator, and each
    combination holding a classification, with the later denominator it was matched on as that class."""
    short, by_class = [], []
    for entry in combinations:
        need = max(1, math.ceil(entry['denominator'] * share))
        have = int(current.get(_combination_key(entry), 0))
        row = {**{field: entry[field] for field in FINDINGS_COMBINATION_FIELDS}, 'classes': list(entry['classes']),
               'denominator': have, 'required_denominator': need}
        if have < need:
            short.append({'dimension': 'combination', **row})
        if entry['classes']:
            by_class.append(row)
    return short, by_class


def _recovery_result(check, why, current, denominators, inputs, parsed, *, healthy, health_reason, scopes=None):
    """One earlier recovery check against this read. Only a later, healthy, compatible, equivalent read can show recovery.

    Equivalent means the required denominator in total and inside every affected (project, producer, workflow) combination or
    receipt root, so a later window in which the affected scope is silent while other work goes on never shows recovery. A rejected
    receipt counted after the baseline in any receipt root persists.
    """
    if check is None:
        return {'status': 'rejected', 'reason': why, 'cause_key': None}
    base = {'cause_key': check['cause_key'], 'baseline': {
        **{k: (_feedback_iso(v) if isinstance(v, dt.datetime) else v) for k, v in check['baseline'].items()}},
        'original_unknown_effects': 'preserved: the baseline\'s affected items keep their recorded state; recovery is shown only by later '
                                    'requests and never reclassifies earlier ones'}
    baseline = check['baseline']
    reason = check['cause_key'][3:]
    if check['definitions'] != _findings_definitions():
        return {**base, 'status': 'incompatible', 'reason': 'definitions_changed',
                'detail': {'check': check['definitions'], 'reader': _findings_definitions()}, 'next_step': FINDINGS_NEXT_STEP}
    if check['timezone'] != parsed['timezone'] or check['filters'] != parsed['filters']:
        return {**base, 'status': 'incompatible', 'reason': 'scope_changed', 'next_step': FINDINGS_NEXT_STEP}
    if reason in FINDINGS_RETIRED_CAUSES:
        return {**base, 'status': 'incompatible', 'reason': 'cause_retired', 'next_step': FINDINGS_NEXT_STEP}
    if reason.startswith(('comparison/', 'measurement/')) or reason not in FINDINGS_CAUSES:
        return {**base, 'status': 'not_demonstrated', 'reason': 'no_recovery_rule_for_cause'}
    if current is None:
        return {**base, 'status': 'not_demonstrated', 'reason': health_reason or 'read_unavailable'}
    versions = (inputs.get('source_versions') or {}).get('producers') or {}
    changed = {p: sorted(v) for p, v in versions.items()} != baseline['source_versions'] if baseline['source_versions'] else None
    base['source_versions_changed'] = changed
    scope = baseline.get('scope') or {}
    now_scope = (scopes or {}).get(check['cause_key']) or {}
    if reason == 'ingestion/receipts_rejected':
        # Cumulative counters: only reads and rejections after the baseline count, so a scan that reads nothing shows nothing.
        # The recorded (affected) roots carry the coverage rule. A recorded root counts the rejections above its baseline; one whose
        # counters fell below it (a rebuilt store) adds nothing, as its rejections since the baseline cannot be told apart. A root
        # outside the baseline scope counts from 0 (it rejected nothing then, or it would have been recorded), but only when that
        # scope recorded every affected root: with omitted keys it may be an omitted affected root, so it is never counted and the
        # check reads scope_not_bounded below. New rejections are counted before counters_reset, so a rebuilt store never hides one.
        recorded = set(scope.get('roots_read') or {}) | set(scope.get('roots_rejected') or {})
        roots = sorted(recorded)
        read_then, rejected_then = scope.get('roots_read') or {}, scope.get('roots_rejected') or {}
        read_now, rejected_now = now_scope.get('roots_read') or {}, now_scope.get('roots_rejected') or {}
        reset = [r for r in roots if read_now.get(r, 0) < read_then.get(r, 0) or rejected_now.get(r, 0) < rejected_then.get(r, 0)]
        new_by_root = Counter({r: rejected_now.get(r, 0) - rejected_then.get(r, 0) for r in roots if r not in reset})
        if not scope.get('omitted_keys'):
            new_by_root.update({r: count for r, count in rejected_now.items() if r not in recorded})
        new_by_root = +new_by_root  # a root whose counter did not move contributes nothing
        new_rejected = sum(new_by_root.values())
        if new_rejected > 0:
            return {**base, 'status': 'persists', 'reason': 'cause_observed', 'current_affected': new_rejected,
                    'current_affected_basis': 'receipts rejected after the baseline: each recorded root above its baseline count (a root '
                                              'whose counters fell below it adds nothing) and, when the baseline scope recorded every '
                                              'affected root, every other root of this read counted from 0',
                    'new_rejections_by_root': _counted_rows(new_by_root, FINDINGS_RULES['group_rows']),
                    'roots_below_baseline': len(reset), 'degraded': not healthy}
        if reset:
            return {**base, 'status': 'not_demonstrated', 'reason': 'counters_reset', 'next_step': FINDINGS_NEXT_STEP,
                    'detail': 'a receipt root\'s cumulative counters are below the baseline (a rebuilt store); compare a new baseline'}
        new_read = {r: read_now.get(r, 0) - read_then.get(r, 0) for r in roots}
    else:
        present = current.get(check['cause_key'])
        if present is not None and present['affected']['count'] > 0:
            return {**base, 'status': 'persists', 'reason': 'cause_observed', 'current_affected': present['affected']['count'],
                    'degraded': not healthy}
    if not healthy:
        return {**base, 'status': 'not_demonstrated', 'reason': health_reason}
    run_id = inputs['generation'].get('run_id')
    if run_id is None or run_id <= baseline['generation_run_id']:
        return {**base, 'status': 'not_demonstrated', 'reason': 'generation_not_later'}
    if parsed['start_at'] < baseline['window_end_at'] or parsed['as_of'] <= baseline['as_of']:
        return {**base, 'status': 'not_demonstrated', 'reason': 'window_overlaps_baseline',
                'earliest_window_start_at': _feedback_iso(baseline['window_end_at'])}
    by_combination = reason in FINDINGS_COMBINATION_CAUSES
    if by_combination and 'combinations' not in scope:
        # A check written before combinations were recorded cannot show equivalence inside each one.
        return {**base, 'status': 'not_demonstrated', 'reason': 'scope_combinations_missing', 'next_step': FINDINGS_NEXT_STEP,
                'detail': 'the baseline scope records no affected (project, producer, workflow) combinations, so equivalence inside '
                          'the affected scope cannot be judged'}
    if scope.get('omitted_keys') or (by_combination and scope.get('omitted_combinations')):
        omitted = scope.get('omitted_combinations') if by_combination and scope.get('omitted_combinations') else scope.get('omitted_keys')
        unit = 'combinations' if by_combination and scope.get('omitted_combinations') else 'keys'
        unjudged = (', and a rejection in a receipt root it did not record cannot be told apart from one it omitted'
                    if reason == 'ingestion/receipts_rejected' else '')
        return {**base, 'status': 'not_demonstrated', 'reason': 'scope_not_bounded', 'next_step': FINDINGS_NEXT_STEP,
                'detail': f'the baseline scope omitted {omitted} affected {unit}, so equivalence cannot be checked inside each{unjudged}'}
    if reason == 'ingestion/receipts_rejected':
        # At least as many new receipts as the baseline rejected (and min_eligible), and at least one from every affected root.
        required = max(FINDINGS_RULES['min_eligible'], baseline['affected'])
        observed = sum(new_read.values())
        short = [{'dimension': 'roots_read', 'key': r, 'denominator': new_read[r], 'required_denominator': 1} for r in roots if new_read[r] < 1]
        if observed < required or short:
            return {**base, 'status': 'not_demonstrated', 'reason': 'coverage_not_equivalent', 'denominator': observed,
                    'required_denominator': required, 'denominator_basis': 'receipt lines read after the baseline',
                    'scope_shortfall': short[:FINDINGS_RULES['group_rows']], 'scope_shortfall_omitted': max(0, len(short) - FINDINGS_RULES['group_rows'])}
        return {**base, 'status': 'recovered', 'reason': 'cause_absent_with_equivalent_coverage', 'denominator': observed,
                'required_denominator': required, 'denominator_basis': 'receipt lines read after the baseline',
                'generation_run_id': run_id, 'window_start_at': _feedback_iso(parsed['start_at'])}
    dates = (parsed['end'] - parsed['start']).days
    share = FINDINGS_RULES['recovery_min_denominator_share'] * dates / baseline['local_dates']
    minimum = 1 if reason.startswith('ingestion/receipt_root') else FINDINGS_RULES['min_eligible']
    required = max(minimum, math.ceil(baseline['denominator'] * share))
    observed = denominators.get(check['cause_key']) or 0  # an unobserved (null) denominator never meets a requirement
    if by_combination:
        short, by_class = _combination_shortfall(scope['combinations'], now_scope.get('combinations') or {}, share)
        base.update({'matched_by_class': by_class, 'class_match_basis': FINDINGS_RULES['class_match_basis']})
    else:
        short = _scope_shortfall(scope, now_scope, share)
    if observed < required or short:
        return {**base, 'status': 'not_demonstrated', 'reason': 'coverage_not_equivalent', 'denominator': observed, 'required_denominator': required,
                'scope_shortfall': short[:FINDINGS_RULES['group_rows']], 'scope_shortfall_omitted': max(0, len(short) - FINDINGS_RULES['group_rows'])}
    return {**base, 'status': 'recovered', 'reason': 'cause_absent_with_equivalent_coverage', 'denominator': observed,
            'required_denominator': required, 'generation_run_id': run_id, 'window_start_at': _feedback_iso(parsed['start_at'])}


# --------------------------------------------------------------------------- AT15 retired manual-input measures
# A measure whose value can come only from the operator's input is retired from every restricted read: a review verdict or acceptance basis
# (review.recorded), a benefit statement, a human-authenticated command or receipt (only OA's Telegram bridge records one), the
# attention timer, or an operator classification (investment_class) or user-entered scenario value. human_interventions retires
# with them: it calls every command human. The computations behind them are unchanged (public datasets keep their bytes and the
# timer, economics ledger and receipts stay); at the consumer boundary each retired field keeps its key, reads null, and each read
# lists its retired fields once under 'retired' with the reason, the date and the passive replacement.
RETIRED_REASON = 'retired_manual_input'
RETIRED_ON = '2026-12-17'
ECONOMICS_COMMANDS_REPLACEMENT = (
    'accounting.totals.outcomes.period.interventions_by_origin or economics.weekly_account.interventions.by_origin'
)
RETIRED_SOURCES = {
    'review_verdict': 'a review verdict or acceptance basis (review.recorded, feedback.recorded)',
    'benefit_statement': 'a benefit statement',
    'authenticated_command': 'a human-authenticated command or receipt; only OA\'s Telegram bridge records one',
    'attention_timer': 'the attention timer',
    'operator_classification': 'an operator classification (investment_class) or a user-entered scenario value',
    'every_command_as_human': 'every recorded command counted as human, whoever sent it',
}
RETIRED_REPLACEMENTS = {
    'interaction': 'the AT14 interaction section (consumer scope interaction; economics.weekly_account.interaction)',
    'interventions_by_origin': 'interventions_by_origin: operator commands by sender, as the producer declared it',
    ECONOMICS_COMMANDS_REPLACEMENT: 'operator commands by sender in workspace accounting and the weekly account',
    'repairs': 'repairs: recorded repair_of links',
}


def retired_entry(field, paths, sources, replacement):
    """One 'retired' list entry: the field, where it was, why, when and what replaces it."""
    return {'field': field, 'paths': list(paths), 'sources': list(sources), 'reason': RETIRED_REASON, 'date': RETIRED_ON,
            'replacement': replacement}


def _rule(field, paths, sources, replacement, when=None):
    assert set(sources) <= set(RETIRED_SOURCES) and replacement in RETIRED_REPLACEMENTS
    return field, tuple(paths), tuple(sources), replacement, when


_REVIEW, _BENEFIT, _AUTH, _TIMER, _CLASS, _EVERY = (
    ('review_verdict',), ('benefit_statement',), ('authenticated_command',), ('attention_timer',), ('operator_classification',),
    ('every_command_as_human',))
_ITEM_RULES = lambda prefix: (  # quality and accounting outcome rows, and accounting run usage
    _rule('verdict', [f'{prefix}.verdict'], _REVIEW, 'interaction'),
    _rule('acceptance_basis', [f'{prefix}.acceptance_basis'], _REVIEW, 'interaction'),
    _rule('feedback_count', [f'{prefix}.feedback_count'], _REVIEW, 'interaction'),
    _rule('human_interventions', [f'{prefix}.human_interventions'], _EVERY, 'interventions_by_origin'),
    _rule('authenticated_human_intents', [f'{prefix}.authenticated_human_intents'], _AUTH, 'interventions_by_origin'),
)


def _merge_rules(*groups):
    """Rules naming one field are merged into one entry: each read lists a retired field once."""
    merged = {}
    for field, paths, sources, replacement, when in (rule for group in groups for rule in group):
        if field in merged:
            old = merged[field]
            assert old[3] == replacement and old[4] is when, field
            merged[field] = (field, old[1] + paths, tuple(dict.fromkeys(old[2] + sources)), replacement, when)
        else:
            merged[field] = (field, paths, sources, replacement, when)
    return tuple(merged.values())


RETIRED_TOP = (_rule('attention', ['attention'], _TIMER, 'interaction'),)
RETIRED_QUALITY = _merge_rules((
    _rule('human_accepted', ['groups[*].human_accepted'], _REVIEW, 'interaction'),
    _rule('needs_changes', ['groups[*].needs_changes'], _REVIEW, 'repairs'),
    _rule('unclassified_reviews', ['groups[*].unclassified_reviews'], _REVIEW, 'interaction'),
    _rule('feedback', ['groups[*].feedback'], _REVIEW, 'interaction'),
    _rule('human_interventions', ['groups[*].human_interventions'], _EVERY, 'interventions_by_origin'),
    _rule('authenticated_human_intents', ['groups[*].authenticated_human_intents'], _AUTH, 'interventions_by_origin'),
), _ITEM_RULES('outcomes[*]'))
_MEASURE_BLOCKS = ('totals.outcomes.period', 'totals.outcomes.previous', 'totals.outcomes.lifetime', 'groups[*].outcomes',
                   'groups[*].outcomes_period', 'groups[*].outcomes_previous', 'shared.outcomes_period', 'shared.outcomes_previous',
                   'shared.outcomes_lifetime')
RETIRED_ACCOUNTING = _merge_rules(
    tuple(_rule(field, [f'{block}.{field}' for block in _MEASURE_BLOCKS], sources, replacement) for field, sources, replacement in (
        ('human_accepted', _REVIEW, 'interaction'), ('reviewed', _REVIEW, 'interaction'), ('needs_changes', _REVIEW, 'repairs'),
        ('delivered_unreviewed', _REVIEW, 'interaction'), ('acceptance_rate', _REVIEW, 'interaction'),
        ('human_interventions', _EVERY, 'interventions_by_origin'))),
    (_rule('attention', ['totals.attention', 'groups[*].attention', 'shared.attention'], _TIMER, 'interaction'),
     _rule('attention_previous', ['groups[*].attention_previous', 'shared.attention_previous'], _TIMER, 'interaction'),
     _rule('attention_lifetime', ['groups[*].attention_lifetime', 'shared.attention_lifetime'], _TIMER, 'interaction')),
    _ITEM_RULES('run_usage.*'), _ITEM_RULES('outcomes[*]'))
_ECONOMICS_BLOCKS = ('report.totals', 'report.previous', 'report.shared', 'report.shared.previous', 'report.projects[*]',
                     'report.projects[*].previous', 'projects[*]')
_ECONOMICS_CHANGES = ('report.change', 'report.shared.change', 'report.projects[*].change')
_CONTEXTS = ('context.contexts.*', 'context.previous.contexts.*', 'current_context.*')


def _goal_on_acceptance(assessment):
    return assessment.get('metric') == 'human_accepted'


RETIRED_ECONOMICS = _merge_rules(
    tuple(_rule(field, [f'{block}.{field}' for block in _ECONOMICS_BLOCKS], _TIMER, 'interaction')
          for field in ('recorded_attention_seconds', 'recorded_attention_hours', 'mode_seconds')),
    tuple(_rule(field, [f'{block}.results.{field}' for block in _ECONOMICS_BLOCKS], sources, replacement) for field, sources, replacement in (
        ('reviewed', _REVIEW, 'interaction'), ('human_accepted', _REVIEW, 'interaction'), ('needs_changes', _REVIEW, 'repairs'),
        ('delivered_unreviewed', _REVIEW, 'interaction'), ('human_interventions', _EVERY, ECONOMICS_COMMANDS_REPLACEMENT))),
    (_rule('human_accepted', [f'{block}.{part}.human_accepted' for block in _ECONOMICS_CHANGES
                              for part in ('values', 'observed_values', 'reasons')] + ['report.trend[*].human_accepted'],
           _REVIEW, 'interaction'),
     _rule('recorded_attention_hours', [f'{block}.{part}.recorded_attention_hours' for block in _ECONOMICS_CHANGES
                                        for part in ('values', 'observed_values', 'reasons')], _TIMER, 'interaction'),
     _rule('attention_hours', ['report.trend[*].attention_hours'], _TIMER, 'interaction'),
     _rule('coverage.attention', ['report.coverage.attention'], _TIMER, 'interaction'),
     _rule('investment_class', [f'{block}.investment_class' for block in _CONTEXTS], _CLASS, 'interaction')),
    # A goal on human acceptance reads its observed value and verdict from review verdicts.
    (_rule('goal_assessment.observed', [f'{block}.goal_assessment.observed' for block in _CONTEXTS], _REVIEW, 'interaction',
           when=_goal_on_acceptance),
     _rule('goal_assessment.met', [f'{block}.goal_assessment.met' for block in _CONTEXTS], _REVIEW, 'interaction',
           when=_goal_on_acceptance)))
_FEATURES = 'milestones[*].features[*]'
RETIRED_FEATURE_HISTORY = _merge_rules((
    _rule('review_verdict', [f'{_FEATURES}.attempts[*].review_verdict', f'{_FEATURES}.result.review_verdict'], _REVIEW, 'interaction'),
    _rule('acceptance_basis', [f'{_FEATURES}.attempts[*].acceptance_basis', f'{_FEATURES}.result.acceptance_basis'], _REVIEW,
          'interaction'),
    _rule('acceptance', [f'{_FEATURES}.result.acceptance'], _REVIEW, 'interaction'),
    _rule('authenticated_human_intents', [f'{_FEATURES}.attempts[*].authenticated_human_intents'], _AUTH, 'interventions_by_origin'),
))
RETIRED_EXPERIMENT = (
    _rule('verdicts', ['measures.*.verdicts'], _REVIEW, 'interaction'),
    _rule('verdict_basis', ['measures.*.verdict_basis'], _REVIEW, 'interaction'),
)


def _manual_origin(row):
    return row.get('origin') == 'manual'


RETIRED_REQUEST_LINEAGE = (
    _rule('reviews', ['identities.reviews'], _REVIEW, 'interaction'),
    _rule('benefit', ['optional_evidence.receipts_with.benefit'], _BENEFIT, 'interaction'),
    _rule('stopped_interval_id', ['optional_evidence.receipts_with.stopped_interval_id'], _TIMER, 'interaction'),
    # A manual origin needs a human-authenticated command; automation, scheduled-promotion and unknown stay.
    _rule('manual', ['origin.by_origin.manual'], _AUTH, 'interventions_by_origin'),
    _rule('origin', ['detail[*].origin'], _AUTH, 'interventions_by_origin', when=_manual_origin),
)
RETIRED_INVOLVEMENT = (
    _rule('interventions', [f'interventions.{key}' for key in (
        'numerator', 'per_measured_request', 'requests_with_interventions', 'requests_measured_zero', 'interventions_in_multiple_requests',
        'categories_on_request_intent', 'categories_without_authenticated_owner', 'unknown_reason')] + ['detail[*].interventions'],
        _AUTH, 'interventions_by_origin'),
    _rule('by_category', ['interventions.by_category', 'detail[*].by_category'], _AUTH, 'interventions_by_origin'),
    _rule('unknown_by_reason', ['interventions.unknown_by_reason'], _AUTH, 'interventions_by_origin'),
    _rule('attention', ['attention'], _TIMER, 'interaction'),
    _rule('confirmed_attention_seconds', ['detail[*].confirmed_attention_seconds'], _TIMER, 'interaction'),
    _rule('confirmed_intervals', ['detail[*].confirmed_intervals'], _TIMER, 'interaction'),
)
RETIRED_RESULT_EVIDENCE = (
    _rule('accepted', ['facts.accepted', 'totals.accepted', 'detail[*].accepted'], _REVIEW, 'interaction'),
    _rule('needs_changes', ['facts.needs_changes', 'totals.needs_changes', 'detail[*].needs_changes'], _REVIEW, 'repairs'),
    _rule('benefit', ['facts.benefit', 'producer_support.receipts_with.benefit', 'producer_support.status.benefit', 'detail[*].benefit'],
          _BENEFIT, 'interaction'),
    _rule('explicit_benefit', ['totals.explicit_benefit'], _BENEFIT, 'interaction'),
    _rule('reviewed', ['totals.reviewed'], _REVIEW, 'interaction'),
    _rule('unanswered', ['totals.unanswered'], _REVIEW, 'interaction'),
    _rule('delivered_unanswered', ['totals.delivered_unanswered'], _REVIEW, 'interaction'),
    _rule('feedback', ['totals.feedback', 'detail[*].feedback'], _REVIEW, 'interaction'),
    _rule('corrections', ['totals.corrections', 'detail[*].corrections'], _AUTH, 'repairs'),
    _rule('corrections_in_multiple_requests', ['totals.corrections_in_multiple_requests'], _AUTH, 'repairs'),
    _rule('verdicts', ['verdicts'], _REVIEW, 'interaction'),
    _rule('verdict_history', ['detail[*].verdict_history', 'detail[*].verdict_history_omitted'], _REVIEW, 'interaction'),
    _rule('project_scope', ['project_scope.reviews', 'project_scope.feedback', 'project_scope.authenticated_verdicts'], _REVIEW,
          'interaction'),
)
RETIRED_DOWNSTREAM_USE = (
    _rule('attested_benefit', ['totals.attested_benefit', 'enablement.attested_benefit'], _BENEFIT, 'interaction'),
    _rule('benefit', ['benefit', 'detail[*].benefit'], _BENEFIT, 'interaction'),
)
_COMPARISON_SOURCES = {'accepted': (_REVIEW, 'interaction'), 'needs_changes': (_REVIEW, 'repairs'),
                       'review_coverage': (_REVIEW, 'interaction'), 'attention_coverage': (_TIMER, 'interaction'),
                       'manual_touches': (_AUTH, 'interventions_by_origin'), 'corrections': (_AUTH, 'repairs'),
                       'rework': (_REVIEW + _AUTH, 'repairs')}
RETIRED_MATCHED_COMPARISON = _merge_rules(
    tuple(_rule(name, [f'metrics.{name}', f'strata[*].metrics.{name}'], *_COMPARISON_SOURCES[name]) for name in COMPARISON_RETIRED_METRICS),
    (_rule('rework', ['detail[*].rework'], _REVIEW + _AUTH, 'repairs'),
     _rule('touches', ['detail[*].touches'], _AUTH, 'interventions_by_origin'),
     _rule('review_gate', [f'coverage.changes_pp.{gate}' for gate in COMPARISON_RETIRED_GATES], _REVIEW, 'interaction'),
     _rule('unreviewed', ['coverage.missing.*.unreviewed'], _REVIEW, 'interaction'),
     _rule('attention_unknown', ['coverage.missing.*.attention_unknown'], _TIMER, 'interaction'),
     _rule('attention_ledger', ['coverage.attention_ledger'], _TIMER, 'interaction'),
     _rule('attention', ['attention'], _TIMER, 'interaction')))
# A retired cause is never returned as a finding, so it has no path; its sources and replacement follow its metric or gate.
RETIRED_FINDINGS = tuple(_rule(f'c1:{cause}', [], *(_COMPARISON_SOURCES[cause.split('/', 1)[1].rsplit('_regression', 1)[0]]
                                                    if cause.startswith('comparison/') else (_REVIEW, 'interaction')))
                         for cause in sorted(FINDINGS_RETIRED_CAUSES))
RETIRED_FEEDBACK_SECTIONS = (('request_lineage', RETIRED_REQUEST_LINEAGE), ('involvement', RETIRED_INVOLVEMENT),
                             ('result_evidence', RETIRED_RESULT_EVIDENCE), ('downstream_use', RETIRED_DOWNSTREAM_USE),
                             ('matched_comparison', RETIRED_MATCHED_COMPARISON))


def _retire_path(node, parts, when):
    """Null the field at ``parts`` under ``node`` wherever it exists: '[*]' is every list item, '*' every mapping value."""
    if not parts:
        return
    head, rest = parts[0], parts[1:]
    if head == '[*]':
        for item in node if isinstance(node, list) else ():
            _retire_path(item, rest, when)
        return
    if not isinstance(node, dict):
        return
    for key in (list(node) if head == '*' else [head] if head in node else []):
        if rest:
            _retire_path(node[key], rest, when)
        elif when is None or when(node):
            node[key] = None


def _split_path(path):
    return [part for piece in path.split('.') for part in (['[*]'] if piece == '[*]' else
            [piece[:-3], '[*]'] if piece.endswith('[*]') else [piece])]


def retire(section, rules):
    """Retire ``rules`` in one read in place: every key is kept and reads null; the read lists its retired fields once."""
    if not isinstance(section, dict):
        return section
    for _field, paths, _sources, _replacement, when in rules:
        for path in paths:
            _retire_path(section, _split_path(path), when)
    section['retired'] = [retired_entry(field, paths, sources, replacement) for field, paths, sources, replacement, _when in rules]
    return section


def retire_manual_input(view):
    """AT15: the restricted read boundary. Call once on the assembled consumer view, after every block is computed.

    Only restricted reads pass here; the computations they share with public output are not touched. The weekly account retires
    its own fields (economics.weekly_account revision 2), and findings never derive a cause from a retired measure.
    """
    if not isinstance(view, dict):
        return view
    retire(view, RETIRED_TOP)
    for key, rules in (('quality', RETIRED_QUALITY), ('accounting', RETIRED_ACCOUNTING), ('feature_history', RETIRED_FEATURE_HISTORY),
                       ('experiment', RETIRED_EXPERIMENT)):
        retire(view.get(key), rules)
    economics = view.get('economics')
    if isinstance(economics, dict):
        retire(economics, RETIRED_ECONOMICS)
        retire(economics.get('workspace'), RETIRED_ACCOUNTING)
    feedback = view.get('feedback')
    if isinstance(feedback, dict):
        for key, rules in RETIRED_FEEDBACK_SECTIONS:
            retire(feedback.get(key), rules)
        retire(feedback.get('findings'), RETIRED_FINDINGS)
    return view
