"""Execution timing from stable, metadata-only boundaries in the observatory."""

from __future__ import annotations

import datetime as dt
import json
import re
import sqlite3
import statistics
from collections import Counter, defaultdict
from contextlib import closing
from itertools import groupby
from typing import Any

INTERFACE = "telemetry-execution-timing-v1"
RECEIPT_KIND = "timing.interval"
METRICS = {
    "task": "timing_resolution", "task_failure": "timing_task_failure",
    "run": "timing_runner", "run_failure": "timing_runner_failure",
    "queue": "timing_queue", "wait": "timing_wait", "active": "timing_active",
    "idle": "timing_idle", "context": "timing_context", "session": "timing_session",
    "turn": "timing_codex_turn", "turn_failure": "timing_codex_aborted",
}
SOURCE_METRICS = {
    "task_receipts": ("task", "task_failure"),
    "runner_receipts": ("run", "run_failure", "queue", "wait", "active", "idle"),
    "context_receipts": ("context",),
    "claude_signals": ("session",),
    "codex_signals": ("session", "turn", "turn_failure"),
}
UNAVAILABLE = (
    "Legacy task and runner receipts without explicit boundaries",
    "Untimed context operations and compaction markers",
    "Cursor and chat-only session time",
    "Call-level active model time",
)
COMPONENTS = ("queue", "wait", "active", "idle")
DIMENSIONS = ("model", "client", "runner", "workflow")
PUBLIC_FIELDS = ("schema_version", "metric_id", "source", "date", "status", "reason",
                 "terminal_state", "intervals_us", "duration_us")
DAY = re.compile(r"\d{4}-\d{2}-\d{2}")
IDENTIFIER = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}")
VALUE = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.:+-]{0,63}")

SCHEMA = """
CREATE TABLE IF NOT EXISTS execution_timing_receipts (
  producer TEXT NOT NULL,
  event_id TEXT NOT NULL,
  payload TEXT NOT NULL,
  PRIMARY KEY (producer, event_id, payload)
) WITHOUT ROWID;
"""


def ensure_schema(connection: sqlite3.Connection) -> None:
    connection.execute(SCHEMA)


def has_table(connection: sqlite3.Connection, table: str) -> bool:
    return connection.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,),
    ).fetchone() is not None


def instant(value: Any) -> dt.datetime | None:
    """Accept only timestamps carrying an explicit UTC offset."""
    if not isinstance(value, str) or "T" not in value:
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
        return parsed.astimezone(dt.timezone.utc) if parsed.tzinfo is not None else None
    except (ValueError, OverflowError):
        return None


def iso(value: dt.datetime) -> str:
    return value.isoformat(timespec="microseconds").replace("+00:00", "Z")


def safe_dimension(value: Any) -> str | None:
    return value if isinstance(value, str) and VALUE.fullmatch(value) else None


def receipt_metadata(record: dict[str, Any]) -> dict[str, Any]:
    """Validate a producer's affirmative, exact timing evidence."""
    kind = record.get("timing_type")
    if not isinstance(kind, str) or kind not in ("task", "run", "context", *COMPONENTS):
        raise ValueError("timing_type_invalid")
    at = instant(record.get("at"))
    if record.get("linkage") != "exact" or at is None:
        raise ValueError("timing_boundary_invalid")
    clean = {"timing_type": kind, "at": iso(at), "evidence_digest": record["evidence_digest"]}
    keys = ["task_id"]
    if kind == "run" or kind in COMPONENTS:
        keys.append("attempt_id")
    if kind == "context" or kind in COMPONENTS:
        keys.append("interval_id")
    for key in keys:
        value = record.get(key)
        if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
            raise ValueError("timing_identity_invalid")
        clean[key] = value
    for key in ("start_at", "end_at"):
        if record.get(key) is not None:
            value = instant(record[key])
            if value is None:
                raise ValueError("timing_boundary_invalid")
            clean[key] = iso(value)
    if "start_at" not in clean and "end_at" not in clean:
        raise ValueError("timing_boundary_missing")
    state = record.get("terminal_state")
    if kind in ("task", "run") and "end_at" in clean:
        success = "verified" if kind == "task" else "succeeded"
        if state not in (success, "failed", "stopped"):
            raise ValueError("timing_terminal_invalid")
        clean["terminal_state"] = state
    elif state is not None:
        raise ValueError("timing_terminal_invalid")
    for key in DIMENSIONS:
        value = safe_dimension(record.get(key))
        if value is not None:
            clean[key] = value
    # An optional task-owner join is separate from the timing boundary.
    outcome_id = record.get("outcome_id")
    if kind == "task" and isinstance(outcome_id, str) and IDENTIFIER.fullmatch(outcome_id):
        clean["outcome_id"] = outcome_id
    return clean


def ingest(connection: sqlite3.Connection, record: dict[str, Any]) -> bool:
    payload = json.dumps(record["timing"], sort_keys=True, separators=(",", ":"))
    return connection.execute(
        "INSERT OR IGNORE INTO execution_timing_receipts VALUES(?,?,?)",
        (record["producer"], record["event_id"], payload),
    ).rowcount == 1


def preserve_rebuild_history(canonical, target: sqlite3.Connection) -> None:
    if not canonical.is_file():
        return
    with closing(sqlite3.connect(f"file:{canonical}?mode=ro", uri=True)) as source, target:
        if has_table(source, "execution_timing_receipts"):
            target.executemany(
                "INSERT OR IGNORE INTO execution_timing_receipts VALUES(?,?,?)",
                source.execute("SELECT producer,event_id,payload FROM execution_timing_receipts"),
            )


def microseconds(delta: dt.timedelta) -> int:
    return (delta.days * 86_400 + delta.seconds) * 1_000_000 + delta.microseconds


def merge_intervals(intervals):
    """Return disjoint intervals, counting overlapping children once."""
    merged = []
    for start, end in sorted(intervals):
        if merged and start <= merged[-1][1]:
            merged[-1] = (merged[-1][0], max(merged[-1][1], end))
        else:
            merged.append((start, end))
    return merged


def union_microseconds(intervals) -> int:
    return sum(microseconds(end - start) for start, end in merge_intervals(intervals))


def observation(metric, source, intervals, *, issue=None, state=None, dimensions=None, anchor=None):
    starts = [start for start, _ in intervals if start is not None]
    ends = [end for _, end in intervals if end is not None]
    anchored = anchor or max(ends or starts, default=None)
    if issue is None and any(start is not None and end is not None and end < start for start, end in intervals):
        issue = "clock_reversal"
    if issue is None and any(start is None or end is None for start, end in intervals):
        issue = "missing_boundary"
    complete = issue is None
    offsets = []
    if complete:
        origin = min(starts)
        offsets = [[microseconds(start - origin), microseconds(end - origin)]
                   for start, end in sorted(set(intervals))]
    return {
        "schema_version": 1, "metric_id": metric, "source": source,
        "date": anchored.date().isoformat() if anchored is not None else None,
        "status": "complete" if complete else "incomplete" if issue == "missing_boundary" else "invalid",
        "reason": issue, "terminal_state": state,
        "intervals_us": offsets, "duration_us": union_microseconds(intervals) if complete else None,
        "_dimensions": dimensions or {},
    }


def _resolve_parts(events):
    """Stable interval identity permits a missing bound to be filled, and quarantines disagreement."""
    starts = {instant(row.get("start_at")) for row, _ in events} - {None}
    ends = {instant(row.get("end_at")) for row, _ in events} - {None}
    states = {row.get("terminal_state") for row, _ in events} - {None}
    conflict = len(starts) > 1 or len(ends) > 1 or len(states) > 1 or any(flag for _, flag in events)
    dimensions = {}
    for key in DIMENSIONS:
        values = {row.get(key) for row, _ in events} - {None}
        if values:
            dimensions[key] = next(iter(values)) if len(values) == 1 else "mixed"
    return (max(starts, default=None), max(ends, default=None),
            next(iter(states)) if len(states) == 1 else None,
            "conflicting_boundary" if conflict else None, dimensions)


def _receipt_groups(connection: sqlite3.Connection, as_of: dt.datetime):
    import observatory

    return observatory.read_memo(connection, ("timing_receipts", as_of),
                                 lambda: _read_receipt_groups(connection, as_of))


def _read_receipt_groups(connection: sqlite3.Connection, as_of: dt.datetime):
    grouped = defaultdict(list)
    for producer, records in _timed_receipts(connection, as_of)[0]:
        redelivered = _redelivered(records)
        for record in records:
            grouped[_group_key(producer, record)].append((record, redelivered))
    return grouped


def _group_key(producer, record):
    return (producer, record["task_id"], record.get("attempt_id"), record["timing_type"], record.get("interval_id"))


def _redelivered(records) -> bool:
    """Redelivery can add the optional join without changing the timing evidence; any other difference is a conflict."""
    if len(records) < 2:
        return False
    return len({json.dumps({k: v for k, v in row.items() if k != "outcome_id"}, sort_keys=True) for row in records}) > 1


def _timed_receipts(connection: sqlite3.Connection, as_of: dt.datetime):
    """One scan: each event's variants timed by ``as_of`` as (producer, records), in ledger order, and each group's events."""
    import observatory

    return observatory.read_memo(connection, ("timing_receipts_timed", as_of),
                                 lambda: _read_timed_receipts(connection, as_of))


def _read_timed_receipts(connection: sqlite3.Connection, as_of: dt.datetime):
    import observatory

    events, by_group = [], defaultdict(list)
    if not observatory.has_table(connection, "execution_timing_receipts"):
        return events, by_group
    rows = connection.execute("""
        SELECT producer, event_id, payload FROM execution_timing_receipts ORDER BY producer, event_id
    """)
    for (producer, _), variants in groupby(rows, key=lambda row: (row[0], row[1])):
        records = [json.loads(row[2]) for row in variants]
        records = [record for record in records if instant(record["at"]) <= as_of]
        if not records:
            continue
        for record in records:
            groups = by_group[_group_key(producer, record)]
            if not groups or groups[-1] != len(events):
                groups.append(len(events))
        events.append((producer, records))
    return events, by_group


def _group_at(connection, as_of, group, cutoff):
    """One group's (record, redelivered) events as ``_receipt_groups(connection, cutoff)`` holds them, from its own events only."""
    events, by_group = _timed_receipts(connection, as_of)
    output = []
    for index in by_group.get(group, ()):
        producer, records = events[index]
        records = [record for record in records if instant(record["at"]) <= cutoff]
        redelivered = _redelivered(records)
        output.extend((record, redelivered) for record in records if _group_key(producer, record) == group)
    return output


def _implementation(rows, as_of):
    """Recover an OA Run from its producer's own single-attempt delivery proof."""
    relevant = {"outcome.started", "session.bound", "result.produced", "check.result",
                "publication.result", "outcome.disposition"}
    lifecycle = []
    for row in rows:
        if row["kind"] in relevant:
            at = instant(row["at"])
            if at is None:
                return None
            if at <= as_of:
                lifecycle.append(row)
    if not lifecycle or lifecycle[0].get("outcome_kind") != "implementation":
        return None
    if any(r.get("producer") != "obsidian-agent" or r.get("outcome_kind") != "implementation"
           or r.get("measurement_version") != 2 or type(r.get("ledger_seq")) is not int for r in lifecycle):
        return None
    lifecycle.sort(key=lambda r: r["ledger_seq"])
    admissions = [r for r in lifecycle if r["kind"] == "outcome.started"]
    bindings = [r for r in lifecycle if r["kind"] == "session.bound"]
    terminal = [r for r in lifecycle if r["kind"] == "outcome.disposition"
                and r.get("disposition") in ("satisfied", "stopped", "retired", "cancelled")]
    if (len(admissions) != 1 or lifecycle[0] is not admissions[0] or not bindings
            or len(terminal) != 1 or lifecycle[-1] is not terminal[0]):
        return None
    end = terminal[0]
    attempt = end.get("attempt_id")
    native = end.get("native_session_id")
    if (not isinstance(attempt, str) or not IDENTIFIER.fullmatch(attempt)
            or not isinstance(native, str) or not native or end.get("linkage") != "exact" or any(r.get("attempt_id") != attempt for r in bindings)
            or any(r.get("attempt_id") not in (None, attempt) for r in lifecycle)):
        return None
    start_at, end_at = instant(admissions[0]["at"]), instant(end["at"])
    if start_at is None or end_at is None or start_at > end_at:
        return None
    last = {r["kind"]: r for r in lifecycle}
    if end["disposition"] == "satisfied":
        result = last.get("result.produced", {})
        commit = result.get("commit")
        if not isinstance(commit, str) or not re.fullmatch(r"[0-9a-f]{40}(?:[0-9a-f]{24})?", commit):
            return None
        proof = [result, last.get("check.result", {})]
        if "publication.result" in last:
            proof.append(last["publication.result"])
        for r in proof:
            at = instant(r.get("at"))
            if (r.get("status") != "succeeded" or r.get("linkage") != "exact" or r.get("commit") != commit
                    or r.get("attempt_id") != attempt or r.get("native_session_id") != native
                    or at is None or not start_at <= at <= end_at
                    or not bindings[0]["ledger_seq"] <= result["ledger_seq"] <= r["ledger_seq"] <= end["ledger_seq"]):
                return None
        state = "verified"
    elif end["disposition"] == "stopped":
        state = "stopped"
    else:
        return None
    return {"start": start_at, "end": end_at, "state": state, "issue": None, "attempts": 1,
            "failed_attempts": 0, "attempt": attempt, "basis": "oa_run_proof",
            "dimensions": {"runner": "obsidian-agent", "client": safe_dimension(end.get("client")),
                           "workflow": safe_dimension(end.get("workflow_identity")),
                           "model": _one_dimension(safe_dimension(r.get("model")) for r in lifecycle)}}


def _implementations(connection, as_of):
    import observatory
    import outcome_quality

    def read():
        if not observatory.has_table(connection, "outcome_events"):
            return {}
        result = {}
        for oid, rows in outcome_quality._receipts(connection)[0].items():
            if not any(r.get("outcome_kind") == "implementation" for r in rows):
                continue
            if evidence := _implementation(rows, as_of):
                result["obsidian-agent", oid] = evidence
        owners = Counter(item["attempt"] for item in result.values())
        return {k: v for k, v in result.items() if owners[v["attempt"]] == 1}

    return observatory.read_memo(connection, ("oa_implementations", as_of), read)


def owner_outcomes(connection: sqlite3.Connection, as_of: dt.datetime) -> dict:
    """Explicit linked task timing takes precedence over OA Run evidence, even on a conflict.

    Each entry names its ``basis``: ``linked_task`` (an owner task interval carrying the outcome id) or
    ``oa_run_proof`` (the producer's exact single-attempt OA Run delivery proof).
    """
    grouped = _receipt_groups(connection, as_of)
    attempts = defaultdict(list)
    linked = defaultdict(list)
    for (producer, task, attempt, kind, _), events in grouped.items():
        if kind not in ("task", "run"):
            continue
        start, end, state, issue, _ = _resolve_parts(events)
        if (start is not None and start > as_of) or (end is not None and end > as_of):
            continue
        if kind == "run":
            if start is not None and issue is None and (end is None or start <= end):
                attempts[producer, task].append(state if end is not None else None)
            continue
        identities = {row["outcome_id"] for row, _ in events if "outcome_id" in row}
        for outcome_id in identities:
            linked[producer, outcome_id].append((task, start, end, state, issue, len(identities) > 1))
    result = _implementations(connection, as_of).copy()
    for key, tasks in linked.items():
        result[key] = _linked_owner(tasks, attempts[key[0], tasks[0][0]])
    return result


def _linked_owner(tasks, runs) -> dict:
    """One outcome's owner entry from its linked tasks; ``runs`` are the attempts of its single task."""
    if len(tasks) != 1 or tasks[0][-1]:
        return {"issue": "conflicting_delivery_link", "basis": "linked_task"}
    _task, start, end, state, issue, _ = tasks[0]
    return {"start": start, "end": end, "state": state, "basis": "linked_task",
            "issue": issue or ("clock_reversal" if start and end and end < start else None),
            "attempts": len(runs) if runs else None,
            "failed_attempts": runs.count("failed") if any(runs) else None}


def _owner_links(connection, as_of):
    """Per read: each (producer, outcome)'s task groups naming it, each (producer, task)'s run groups and each OA attempt's
    candidate outcomes, all as visible at ``as_of``; a cutoff at or before ``as_of`` sees a subset of each."""
    import observatory
    import outcome_quality

    def read():
        links, runs, candidates = defaultdict(list), defaultdict(list), defaultdict(set)
        events, by_group = _timed_receipts(connection, as_of)
        for group, indexes in by_group.items():
            producer, task, _attempt, kind, _interval = group
            if kind == "run":
                runs[producer, task].append(group)
            elif kind == "task":
                named = {record["outcome_id"] for index in indexes for record in events[index][1]
                         if "outcome_id" in record and _group_key(producer, record) == group}
                for outcome_id in named:
                    links[producer, outcome_id].append(group)
        if observatory.has_table(connection, "outcome_events"):
            for oid, rows in outcome_quality._receipts(connection)[0].items():
                if any(r.get("outcome_kind") == "implementation" for r in rows):
                    for r in rows:
                        if r["kind"] == "outcome.disposition" and isinstance(r.get("attempt_id"), str):
                            candidates[r["attempt_id"]].add(oid)
        return links, runs, candidates

    return observatory.read_memo(connection, ("owner_links", as_of), read)


def owner_outcome_at(connection: sqlite3.Connection, key, cutoff: dt.datetime, as_of: dt.datetime) -> dict | None:
    """``owner_outcomes(connection, cutoff).get(key)``, derived from only this outcome's own link, attempt and boundary
    receipts timed by ``cutoff`` (``cutoff <= as_of``), without recomputing every owner at that cutoff."""
    producer, outcome_id = key
    links, run_groups, _candidates = _owner_links(connection, as_of)
    tasks = []
    for group in links.get(key, ()):
        events = _group_at(connection, as_of, group, cutoff)
        if not events:
            continue
        start, end, state, issue, _ = _resolve_parts(events)
        if (start is not None and start > cutoff) or (end is not None and end > cutoff):
            continue
        identities = {row["outcome_id"] for row, _ in events if "outcome_id" in row}
        if outcome_id in identities:
            tasks.append((group[1], start, end, state, issue, len(identities) > 1))
    if tasks:
        runs = []
        for group in run_groups.get((producer, tasks[0][0]), ()):
            events = _group_at(connection, as_of, group, cutoff)
            if not events:
                continue
            start, end, state, issue, _ = _resolve_parts(events)
            if (start is not None and start > cutoff) or (end is not None and end > cutoff):
                continue
            if start is not None and issue is None and (end is None or start <= end):
                runs.append(state if end is not None else None)
        return _linked_owner(tasks, runs)
    return _oa_proof_at(connection, key, cutoff, as_of)


def _oa_proof_at(connection, key, cutoff, as_of):
    """The outcome's exact single-attempt OA Run proof from its receipts timed by ``cutoff``, unless another outcome proves
    the same attempt by then (as in _implementations); None otherwise."""
    import observatory
    import outcome_quality

    producer, outcome_id = key
    if producer != "obsidian-agent" or not observatory.has_table(connection, "outcome_events"):
        return None
    by_outcome = outcome_quality._receipts(connection)[0]
    rows = by_outcome.get(outcome_id)
    if not rows or not any(r.get("outcome_kind") == "implementation" for r in rows):
        return None
    evidence = _implementation(rows, cutoff)
    if evidence is None:
        return None
    # An attempt proven by two outcomes at the cutoff proves neither, as in _implementations.
    candidates = _owner_links(connection, as_of)[2]
    owners = sum(1 for peer in candidates.get(evidence["attempt"], ())
                 if (other := _implementation(by_outcome[peer], cutoff)) is not None and other["attempt"] == evidence["attempt"])
    return evidence if owners == 1 else None


TASK_TERMINAL = ("verified", "failed", "stopped")


def terminal_report(connection: sqlite3.Connection, key, as_of: dt.datetime) -> bool:
    """Whether the outcome's own delivery sources hold a terminal delivery report as of ``as_of`` (AT12).

    A report is either a task group naming the outcome that, from its own receipts up to the first instant it named the
    outcome and carried a start, an end and a terminal state, had them without a disagreement or a clock reversal, named no
    other outcome (AT05 cannot tell which outcome a shared task delivered), and had both boundaries at or before as_of; or the
    outcome's exact OA Run proof at one of the receipt times of the outcomes that could prove its attempt. Each source is
    judged on its own, so another task group naming the outcome, another attempt, or a conflicting report or other outcome
    that the same group gains after it was already a clean report never removes a report, in any arrival order, and a fixed
    as_of always gives the same answer. A disagreement or another outcome in the group before it was ever clean establishes
    no report from that group. This is not the AT05 projection, which still resolves those cases to
    conflicting_delivery_link or ambiguous_attempts. Reads only this outcome's own groups and peers from the read's memoized
    passes: one resolution per task group, and nothing is recomputed over the store.
    """
    import observatory
    import outcome_quality

    producer, outcome_id = key
    links, _run_groups, candidates = _owner_links(connection, as_of)
    events, by_group = _timed_receipts(connection, as_of)
    for group in links.get(key, ()):
        # The first instant by which the group names the outcome and carries a start, an end and a terminal state. Values,
        # disagreements and named outcomes only accumulate, so the group holds a report exactly when it is clean and names this
        # outcome alone at that instant: one resolution.
        first = dict.fromkeys(("outcome_id", "start_at", "end_at", "terminal_state"))
        other = None  # the first instant the group names another outcome, as AT05's shared-task identities
        for index in by_group.get(group, ()):
            event_producer, records = events[index]
            for record in records:
                at = instant(record["at"])
                if at is None or _group_key(event_producer, record) != group:
                    continue
                if "outcome_id" in record and record["outcome_id"] != outcome_id:
                    other = at if other is None else min(other, at)
                for name in first:
                    if (record.get(name) == outcome_id if name == "outcome_id" else record.get(name) is not None):
                        first[name] = at if first[name] is None else min(first[name], at)
        if None in first.values() or (other is not None and other <= max(first.values())):
            continue
        start, end, state, issue, _ = _resolve_parts(_group_at(connection, as_of, group, max(first.values())))
        if issue is None and state in TASK_TERMINAL and start is not None and end is not None and start <= end <= as_of:
            return True
    if producer != "obsidian-agent" or not observatory.has_table(connection, "outcome_events"):
        return False
    by_outcome = outcome_quality._receipts(connection)[0]
    rows = by_outcome.get(outcome_id, ())
    ends = [at for r in rows if r["kind"] == "outcome.disposition" and r.get("disposition") in ("satisfied", "stopped")
            and isinstance(r.get("attempt_id"), str) and outcome_id in candidates.get(r["attempt_id"], ())
            and (at := instant(r.get("at"))) is not None and at <= as_of]
    if not ends:
        return False  # no terminal disposition of a proof candidate by as_of: no OA Run proof at any time
    peers = {peer for r in rows if r["kind"] == "outcome.disposition" and isinstance(r.get("attempt_id"), str)
             for peer in candidates.get(r["attempt_id"], ())}
    times = {at for peer in peers for r in by_outcome.get(peer, ())
             if (at := instant(r.get("at"))) is not None and min(ends) <= at <= as_of}
    return any(_oa_proof_at(connection, key, cutoff, as_of) is not None for cutoff in sorted(times))


def _receipt_observations(connection: sqlite3.Connection, as_of: dt.datetime):
    grouped = _receipt_groups(connection, as_of)
    declared_runs = {(p, attempt) for p, _, attempt, kind, _ in grouped if kind == "run"}
    for (producer, _), item in owner_outcomes(connection, as_of).items():
        if "attempt" not in item or (producer, item["attempt"]) in declared_runs:
            continue
        stopped = item["state"] == "stopped"
        yield observation(METRICS["run_failure" if stopped else "run"], "runner_receipts",
                          [(item["start"], item["end"])], state="stopped" if stopped else "succeeded",
                          dimensions=item["dimensions"])
    components = defaultdict(list)
    for (producer, task, attempt, kind, _), events in grouped.items():
        start, end, state, issue, dimensions = _resolve_parts(events)
        if (start is not None and start > as_of) or (end is not None and end > as_of):
            continue
        if kind in COMPONENTS:
            components[(producer, task, attempt, kind)].append((start, end, issue, dimensions))
            continue
        failed = state in ("failed", "stopped")
        metric = METRICS[f"{kind}_failure" if failed else kind]
        source = {"task": "task_receipts", "run": "runner_receipts", "context": "context_receipts"}[kind]
        yield observation(metric, source, [(start, end)], issue=issue, state=state, dimensions=dimensions)
    for (producer, task, attempt, kind), parts in components.items():
        parent = grouped.get((producer, task, attempt, "run", None))
        start, end, state, issue, dimensions = _resolve_parts(parent) if parent else (None, None, None, None, {})
        if end is not None and end > as_of:
            end, state = None, None
        intervals = [(low, high) for low, high, _, _ in parts]
        if issue is None:
            issue = next((problem for _, _, problem, _ in parts if problem), None)
        if issue is None and any(low is not None and high is not None and high < low for low, high in intervals):
            issue = "clock_reversal"
        if issue is None:
            issue = _component_issue(kind, start, end, intervals)
        recent_end = end if end is not None and end <= as_of and kind != "queue" else None
        yield observation(METRICS[kind], "runner_receipts", intervals, issue=issue,
                          state=state, dimensions=dimensions, anchor=recent_end)


def _component_issue(kind, start, end, intervals):
    if start is None or (end is None and kind != "queue"):
        return "missing_boundary"
    if end is not None and end < start:
        return "outside_attempt"
    for low, high in intervals:
        if low is None or high is None:
            continue
        if kind == "queue" and (len(intervals) != 1 or high != start):
            return "outside_attempt"
        if kind != "queue" and (low < start or high > end):
            return "outside_attempt"
    return None


def _one_dimension(values):
    known = set(values) - {None}
    return next(iter(known)) if len(known) == 1 else "mixed" if known else None


def _session_observations(connection: sqlite3.Connection, as_of: dt.datetime):
    if not has_table(connection, "signal_sessions"):
        return
    sessions = connection.execute("""
        SELECT vendor,session_id,first_at,last_at,client,models_json,file_id
        FROM signal_sessions WHERE vendor IN ('anthropic','openai')
        ORDER BY vendor,session_id
    """)
    for (vendor, session), copies in groupby(sessions, key=lambda row: (row[0], row[1])):
        rows = list(copies)
        parts = [(instant(row[2]), instant(row[3])) for row in rows]
        # File-only fallback IDs cannot prove uniqueness across mirrors.
        if all(session == f"file-{row[6]}" for row in rows):
            issue = "missing_identity"
        elif any(start is not None and end is not None and end < start for start, end in parts):
            issue = "clock_reversal"
        else:
            issue = None
        starts = [start for start, _ in parts if start is not None and start <= as_of]
        ends = [end for _, end in parts if end is not None and end <= as_of]
        if not starts and not ends and any(start or end for start, end in parts):
            continue
        dimensions = {
            "client": _one_dimension(safe_dimension(row[4]) for row in rows),
            "model": _one_dimension(safe_dimension(model) for row in rows for model in json.loads(row[5])),
        }
        source = "claude_signals" if vendor == "anthropic" else "codex_signals"
        yield observation(METRICS["session"], source,
                          [(min(starts, default=None), max(ends, default=None))], issue=issue, dimensions=dimensions)


def _codex_turn_observations(connection: sqlite3.Connection, as_of: dt.datetime):
    if not has_table(connection, "signal_timing_turns"):
        return
    rows = connection.execute("""
        SELECT t.turn_key,t.boundary,t.at,t.state,s.model,s.client
        FROM signal_timing_turns t JOIN signal_turns s USING (file_id,turn_key)
        ORDER BY t.turn_key
    """)
    for _, copies in groupby(rows, key=lambda row: row[0]):
        rows = list(copies)
        starts = {value for row in rows if row[1] == "start" and (value := instant(row[2])) is not None and value <= as_of}
        ends = {(value, row[3]) for row in rows if row[1] == "end" and (value := instant(row[2])) is not None and value <= as_of}
        if not starts and not ends:
            continue
        start = max(starts, default=None)
        end, state = max(ends, default=(None, None))
        conflict = len(starts) > 1 or len(ends) > 1
        kind = "turn_failure" if state == "aborted" and not conflict else "turn"
        yield observation(METRICS[kind], "codex_signals", [(start, end)],
                          issue="conflicting_boundary" if conflict else None, state=state if not conflict else None,
                          dimensions={"model": _one_dimension(safe_dimension(row[4]) for row in rows),
                                      "client": _one_dimension(safe_dimension(row[5]) for row in rows)})


def read_observations(connection: sqlite3.Connection, as_of: dt.datetime) -> list[dict]:
    return [*_session_observations(connection, as_of), *_codex_turn_observations(connection, as_of),
            *_receipt_observations(connection, as_of)]


def public_rows(rows) -> list[dict]:
    records = [{key: row[key] for key in PUBLIC_FIELDS} for row in rows]
    return sorted(records, key=lambda row: (
        row["date"] or "", row["metric_id"], row["source"], row["status"],
        row["reason"] or "", row["terminal_state"] or "", row["intervals_us"],
    ))


def valid_public_row(row: dict) -> bool:
    if row["metric_id"] not in {METRICS[kind] for kind in SOURCE_METRICS[row["source"]]}:
        return False
    intervals = row["intervals_us"]
    duration = row["duration_us"]
    if row["status"] != "complete":
        return not intervals and duration is None and row["reason"] is not None
    if not intervals or row["date"] is None or row["reason"] is not None:
        return False
    if not all(isinstance(pair, list) and len(pair) == 2 and all(type(value) is int for value in pair)
               and 0 <= pair[0] <= pair[1] for pair in intervals):
        return False
    return intervals[0][0] == 0 and duration == sum(end - start for start, end in merge_intervals(intervals))


def summarize(rows) -> dict:
    durations = [row["duration_us"] for row in rows if row["status"] == "complete"]
    reasons = Counter(row["reason"] for row in rows if row["reason"])
    dates = [row["date"] for row in rows if row["date"] is not None]
    incomplete = reasons.get("missing_boundary", 0)
    return {"n": len(durations), "eligible": len(rows), "incomplete": incomplete,
            "invalid": sum(reasons.values()) - incomplete, "exclusions": dict(sorted(reasons.items())),
            "mean_seconds": statistics.mean(durations) / 1_000_000 if durations else None,
            "median_seconds": statistics.median(durations) / 1_000_000 if durations else None,
            "observed_from": min(dates, default=None), "observed_to": max(dates, default=None)}


def window_report(rows, from_day, to_day, *, group_by=(), sample_limit=0) -> dict:
    selected = [row for row in rows if row["date"] is not None and row["date"] <= to_day
                and (from_day is None or row["date"] >= from_day)]
    undated = [row for row in rows if row["date"] is None]
    by_metric = defaultdict(list)
    by_source = defaultdict(list)
    for row in selected:
        by_metric[row["metric_id"]].append(row)
        by_source[row["source"]].append(row)
    report = {
        "contract": INTERFACE, "status": "observed" if selected else "no_observations",
        "from": from_day, "to": to_day, "timezone": "UTC",
        "metrics": {metric: summarize(by_metric[metric]) for metric in METRICS.values()},
        "sources": {source: _source_coverage(by_source[source]) for source in SOURCE_METRICS},
        "undated": dict(sorted(Counter(row["reason"] for row in undated if row["reason"]).items())),
        "unsupported": list(UNAVAILABLE),
    }
    if group_by:
        report["groups"] = {dimension: _grouped_metrics(by_metric, dimension) for dimension in group_by}
    if sample_limit:
        report["samples"] = public_rows(selected)[:sample_limit]
    return report


def _source_coverage(rows) -> dict:
    dates = [row["date"] for row in rows]
    return {"status": "observed" if rows else "no_observations", "observations": len(rows),
            "observed_from": min(dates, default=None), "observed_to": max(dates, default=None)}


def _grouped_metrics(by_metric, dimension) -> list[dict]:
    groups = []
    for metric, rows in sorted(by_metric.items()):
        values = defaultdict(list)
        for row in rows:
            values[row["_dimensions"].get(dimension) or "unknown"].append(row)
        ranked = sorted(values.items(), key=lambda pair: (-len(pair[1]), pair[0]))
        groups.extend({"metric_id": metric, "value": value, "rollup": False, **summarize(sample)}
                      for value, sample in ranked[:6])
        if ranked[6:]:
            rest = [row for _, sample in ranked[6:] for row in sample]
            groups.append({"metric_id": metric, "value": "other", "rollup": True, **summarize(rest)})
    return groups


def browser_windows(rows, today: str) -> dict:
    end = dt.date.fromisoformat(today)
    earliest = min((row["date"] for row in rows if row["date"] is not None), default=None)
    return {
        key: window_report(rows, (end - dt.timedelta(days=int(key) - 1)).isoformat() if key != "all" else earliest, today)
        for key in ("7", "30", "90", "all")
    }


def _day(value) -> str:
    if not isinstance(value, str) or not DAY.fullmatch(value):
        raise ValueError("timing_window_invalid")
    return dt.date.fromisoformat(value).isoformat()


def consumer_view(connection, request, now: dt.datetime) -> dict:
    if not isinstance(request, dict):
        raise ValueError("timing_scope_invalid")
    now = now.astimezone(dt.timezone.utc)
    days = request.get("days", 30)
    to_day = _day(request["to"]) if "to" in request else now.date().isoformat()
    if to_day > now.date().isoformat():
        raise ValueError("timing_window_invalid")
    if "from" in request:
        from_day = _day(request["from"])
    elif days == "all":
        from_day = None
    elif type(days) is int and 1 <= days <= 366:
        from_day = (dt.date.fromisoformat(to_day) - dt.timedelta(days=days - 1)).isoformat()
    else:
        raise ValueError("timing_window_invalid")
    if from_day is not None and from_day > to_day:
        raise ValueError("timing_window_invalid")
    groups = request.get("group_by", [])
    if not isinstance(groups, list) or any(group not in DIMENSIONS for group in groups):
        raise ValueError("timing_group_invalid")
    limit = request.get("sample_limit", 0)
    if type(limit) is not int or not 0 <= limit <= 100:
        raise ValueError("timing_sample_limit_invalid")
    # Recompute the period from retained observations known now; the archived
    # manifest with its generation and hash is the reproducible baseline.
    rows = read_observations(connection, now) if connection is not None else []
    if from_day is None:
        from_day = min((row["date"] for row in rows if row["date"] is not None and row["date"] <= to_day), default=None)
    report = window_report(rows, from_day, to_day, group_by=dict.fromkeys(groups), sample_limit=limit)
    if connection is None:
        report["status"] = "not-configured"
    return {"as_of": iso(now), **report}
