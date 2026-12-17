#!/usr/bin/env python3
"""Versioned read-only consumer boundary over the private observatory.

Obsidian Agent (and any other local first-party consumer) reads ONE consistent
generation from the canonical ``observatory.sqlite3`` plus the two capacity
captures, and receives a minimal private view: contract/generation, metrics
with units and basis, attribution strength, provenance and coverage. It never
returns raw working directories, transcripts or prompts, and it performs no
collection: a consumer request cannot trigger a scan.

Usage (from the repository root, read-only):

    python3 consumer.py --json                       # default scope: projects + capacity + coverage
    python3 consumer.py --json --scope '{"sessions": [["openai","<uuid>"]]}'
    python3 consumer.py --json --scope '{"project_id": "obsidian-agent", "days": 30}'
    python3 consumer.py --json --scope '{"days": "all", "history": {"from": "2026-09-01", "to": "2026-09-16"}}'
    python3 consumer.py --json --scope '{"signals": {"days": 30, "timezone": "America/Chicago"}}'
    python3 consumer.py --json --scope '{"experiment": {"milestone_outcome_ids": ["oc-..."], "arms": {"A": {"effort": "high"}, "B": {"effort": "xhigh"}}}}'
    python3 consumer.py --json --scope '{"top_sessions": {"day": "2026-11-30", "limit": 3}}'
    python3 consumer.py --json --scope '{"interaction": {"weeks": 4}}'   # AT14: per project and ISO week, opt-in
    python3 consumer.py --json --scope '{"feedback": {"version": 1}}'   # 28 complete America/Chicago dates
    python3 consumer.py --json --scope '{"feedback": {"version": 1, "findings": {"version": 1}}}'   # AT08 findings, opt-in

Additive private fields (OA-USAGE-001): ``period`` (inclusive UTC 7/30/90-day or all-history
usage from per-source daily events, by environment, account and source, with the current day
partial through its watermark), ``projects[].period``, ``sources`` (identity, provenance,
coverage and current/partial/stale/unavailable/never-observed state), ``conflicts``,
``coverage.imports``/``coverage.import_snapshots``, ``history`` when requested, and account
identity on ``capacity`` rows. ``projects[].window`` keeps its whole-session meaning.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import gc
import itertools
import json
import operator
import re
import sqlite3
import sys
from pathlib import Path
from typing import Any

import outcome_quality
import code_evidence
import forecasting
import economics
import execution_timing
import observatory
import portfolio
import signals
import usage
from tools import attention as attention_ledger

CONTRACT = "telemetry-consumer-v1"
PRODUCER = "agent-telemetry"
STALE_AFTER_SECONDS = 2 * 3600
MAX_SESSIONS = 200
MAX_ATTENTION_INTERVALS = 50
PUBLICATION_STATUSES = {"success", "partial", "failure", "blocked", "pending"}
PUBLICATION_STAGES = {"collect", "scrub", "commit", "publish"}
COLLECTION_STATUSES = {"success", "failure"}
UNKNOWN_COLLECTION = {"status": "unknown", "last_error": None, "observed_at": None}


def utc_now() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _iso(value: dt.datetime | None) -> str | None:
    return None if value is None else value.astimezone(dt.timezone.utc).isoformat(timespec="seconds").replace("+00:00", "Z")


def open_read_only(path: Path) -> sqlite3.Connection:
    connection = sqlite3.connect(f"file:{path}?mode=ro", uri=True, timeout=5.0)
    connection.row_factory = sqlite3.Row
    return connection


def generation(connection: sqlite3.Connection) -> dict[str, Any]:
    if observatory.in_read_scope(connection):
        row = observatory.newest_runs(connection).get("success")
    else:
        row = connection.execute("SELECT run_id, started_at, finished_at, mode, semantic_digest FROM runs WHERE status='success' ORDER BY run_id DESC LIMIT 1").fetchone()
    if row is None:
        return {"run_id": None, "finished_at": None, "digest": None, "status": "never-collected"}
    return {"run_id": int(row["run_id"]), "started_at": row["started_at"], "finished_at": row["finished_at"], "mode": row["mode"], "digest": row["semantic_digest"], "status": "ok"}


def collection_view(connection: sqlite3.Connection) -> dict[str, Any]:
    """The latest completed collection run, failed or not, so a broken run is visible at once.

    A run counts as successful only after its public outputs were written; a run whose machine
    layers or schema validation failed is reported here with its sanitized detail code.
    """

    if observatory.in_read_scope(connection):
        row = observatory.newest_runs(connection).get("completed")
    else:
        row = connection.execute(
            "SELECT status, detail_code, started_at, finished_at FROM runs WHERE status IN ('success','failure') ORDER BY run_id DESC LIMIT 1"
        ).fetchone()
    if row is None:
        return dict(UNKNOWN_COLLECTION)
    status = str(row["status"]) if row["status"] in COLLECTION_STATUSES else "unknown"
    observed = usage.parse_timestamp(row["finished_at"]) or usage.parse_timestamp(row["started_at"])
    return {
        "status": status,
        "last_error": (str(row["detail_code"]) if row["detail_code"] else "unknown") if status == "failure" else None,
        "observed_at": _iso(observed),
    }


def publication_view(state_root: Path) -> dict[str, Any]:
    """Publication health from the state root's publish-status record; never raises."""

    unknown = {"status": "unknown", "last_success_at": None, "last_attempt_at": None, "reason": None, "stage": None, "detail_code": None, "detail": "no publish-status record in the telemetry state root"}
    try:
        value = json.loads((state_root / "publish-status.json").read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return unknown
    if not isinstance(value, dict):
        return unknown
    status = str(value.get("status") or "")
    if status not in PUBLICATION_STATUSES:
        status = "unknown"
    reason = usage.safe_identifier(value.get("reason"), "") or None
    last_success_at = _iso(usage.parse_timestamp(value.get("last_success_at")))
    last_attempt_at = _iso(usage.parse_timestamp(value.get("last_attempt_at")))
    stage = value.get("stage") if value.get("stage") in PUBLICATION_STAGES else None
    detail_code = usage.safe_identifier(value.get("detail"), "") or None
    detail = f"publication {status}" + (f" ({reason})" if reason else "")
    if stage:
        detail += f" at {stage} stage" + (f": {detail_code}" if detail_code else "")
    if status == "partial" and isinstance(value.get("backlog_remaining"), int):
        detail += f"; {max(0, value['backlog_remaining'])} commits still to publish"
    detail += f"; last success {last_success_at}" if last_success_at else "; no successful publication recorded"
    if last_attempt_at:
        detail += f"; last attempt {last_attempt_at}"
    return {"status": status, "last_success_at": last_success_at, "last_attempt_at": last_attempt_at, "reason": reason, "stage": stage, "detail_code": detail_code, "detail": detail}


def _age_status(finished_at: str | None, now: dt.datetime) -> str:
    parsed = usage.parse_timestamp(finished_at)
    if parsed is None:
        return "unavailable"
    return "stale" if (now - parsed.astimezone(dt.timezone.utc)).total_seconds() > STALE_AFTER_SECONDS else "current"


def _tokens(vendor: str, tokens_json: str) -> int:
    try:
        return usage.token_total(vendor, observatory.vendor_classes(vendor, json.loads(tokens_json)))
    except (ValueError, KeyError, TypeError):
        return 0


def projects_view(connection: sqlite3.Connection, *, days: Any, project_id: str | None, now: dt.datetime | None = None) -> list[dict[str, Any]]:
    rows = []
    since = None
    now = now or utc_now()
    periods = portfolio.project_periods(connection, portfolio.DEFAULT_PERIOD_DAYS if days is None else days, now)
    if isinstance(days, int) and not isinstance(days, bool) and days > 0:
        since = _iso(now - dt.timedelta(days=days))
    windows: dict[Any, dict[str, Any]] | None = None
    filing: dict[str, Any] | None = None
    for row in observatory.projects_by_cost(connection):
        public_id = row["public_label"] or row["project_code"]
        if project_id and project_id not in (public_id, row["project_id"], row["project_code"]):
            continue
        item = {
            "project_id": public_id,
            "project_code": row["project_code"],
            "category": row["category"],
            "sessions": int(row["sessions"]),
            "tokens": int(row["tokens"]),
            "api_equivalent_cost_usd": float(row["cost_usd"]),
            "unpriced_tokens": int(row["unpriced_tokens"]),
            "first_seen_at": row["first_seen_at"],
            "last_seen_at": row["last_seen_at"],
            # A bulk bucket resolves by an explicit rule but names no project, like each of its sessions.
            "attribution": "correlated" if row["registered"] and row["project_id"] not in observatory.BUCKET_IDS else "unattributed",
            "basis": "lifetime deduplicated provider usage; API-equivalent dollars price known token classes only",
        }
        if filing is None:
            filing = _filing_facts(connection)
        item.update(_project_filing(filing, str(row["project_id"]), row["last_seen_at"]))
        if periods:
            item["period"] = periods.get(str(row["project_id"])) or {**next(iter(periods.values())), **{key: 0 for key in ("tokens", "unpriced_tokens", "sessions", "session_days")}, "api_equivalent_cost_usd": 0.0}
        if since:
            if windows is None:
                windows = _project_windows(connection, since)
            window = windows.get(row["project_id"]) or {"sessions": set(), "cost": [], "unpriced": 0, "tokens": 0}
            item["window"] = {"days": days, "since": since, "sessions": len(window["sessions"]), "tokens": window["tokens"], "api_equivalent_cost_usd": round(float(sum(window["cost"]) if window["cost"] else 0.0), 6), "unpriced_tokens": window["unpriced"], "basis": "sessions whose last observation falls in the window; a session spanning the boundary counts whole"}
        rows.append(item)
    return rows


def _link_issues(connection: sqlite3.Connection) -> dict[str, str]:
    """Session key -> recorded link issue (worktree_unreadable), from one pass over the small restricted table."""

    def read() -> dict[str, str]:
        if not observatory.has_table(connection, "session_link_issues"):
            return {}
        return {str(key): str(code) for key, code in connection.execute("SELECT session_key, detail_code FROM session_link_issues")}

    return observatory.read_memo(connection, "link_issues", read)


def _filing_facts(connection: sqlite3.Connection) -> dict[str, Any]:
    """Restricted filing facts for every project row: the read's one session pass plus one pass per filing table."""

    def read() -> dict[str, Any]:
        resolutions: dict[str, dict[str, int]] = {}
        for row in _session_scan(connection):
            project, resolution = str(row[3]), str(row[9])
            counts = resolutions.setdefault(project, {})
            counts[resolution] = counts.get(resolution, 0) + 1
        activity: dict[str, tuple[Any, Any]] = {}
        roots: dict[str, tuple[Any, Any]] = {}
        if observatory.has_table(connection, "filing_activity"):
            for subject, kind, project, state, last in connection.execute(
                    "SELECT subject, kind, project_id, activity, last_session_at FROM filing_activity"):
                if kind in ("registry", "automatic") and (kind == "registry" or str(project) not in activity):
                    activity[str(project)] = (state, last)
                elif kind == "derived_root":
                    roots[str(subject).split(":", 1)[1]] = (state, last)
        return {"resolutions": resolutions, "activity": activity,
                "derived": code_evidence.derived_roots(connection, roots)}

    return observatory.read_memo(connection, "project_filing", read)


def _project_filing(facts: dict[str, Any], project: str, last_seen_at: Any) -> dict[str, Any]:
    """AT13's additive keys on a restricted project row: sessions per resolution, activity, last session date, derived roots."""
    state, last = facts["activity"].get(project, (None, last_seen_at))
    return {
        "resolutions": dict(sorted(facts["resolutions"].get(project, {}).items())),
        "activity": state,
        "last_session_at": last,
        "derived_roots": facts["derived"].get(project, []),
    }


SESSION_SCAN = ("host_os", "raw_cwd", "last_ts", "project_id", "vendor", "session_id", "cost_usd", "unpriced_tokens", "tokens_json", "resolution")


def _session_scan(connection: sqlite3.Connection) -> list[tuple[Any, ...]]:
    """Every session's SESSION_SCAN columns, in table order; a consumer read reads the table once."""

    def read() -> list[tuple[Any, ...]]:
        cursor = connection.cursor()
        cursor.row_factory = None
        return cursor.execute(f"SELECT {', '.join(SESSION_SCAN)} FROM sessions").fetchall()

    return observatory.read_memo(connection, "session_scan", read)


def _project_windows(connection: sqlite3.Connection, since: str) -> dict[Any, dict[str, Any]]:
    """Each project's sessions whose last observation is at or after ``since``, from one read of the table.

    The same rows, in the same table order, that a per-project ``project_id=? AND last_ts>=?`` filter reads:
    distinct ``vendor:session_id`` keys, the dollars in that order, unpriced tokens and session tokens.
    """
    windows: dict[Any, dict[str, Any]] = {}
    for _host_os, _raw_cwd, last_ts, project, vendor, session_id, cost, unpriced, tokens_json, _resolution in _session_scan(connection):
        if last_ts is None or not last_ts >= since:
            continue
        window = windows.setdefault(project, {"sessions": set(), "cost": [], "unpriced": 0, "tokens": 0})
        if vendor is not None and session_id is not None:
            window["sessions"].add(f"{vendor}:{session_id}")
        if cost is not None:
            window["cost"].append(float(cost))
        window["unpriced"] += int(unpriced or 0)
        window["tokens"] += _tokens(str(vendor), str(tokens_json))
    return windows



EXECUTION_BASIS = ("derived from the session's recorded working directory: a POSIX path (including /mnt/<drive>) ran in WSL; "
                   "a drive-letter or UNC path (including \\\\wsl.localhost) ran on Windows; host_os names only the transcript folder")
OA_ATTRIBUTION_BASIS = ("Obsidian Agent receipts that name this native session, mapped through the explicit economics project links; "
                        "an OA Project without a link is unmapped, never guessed. The folder-based project_id is unchanged; this is an overlay")
_DRIVE_PATH = re.compile(r"^[A-Za-z]:[\\/]")


def execution_env(raw_cwd: Any) -> str:
    """Where a session's work ran, from its working directory; never from the transcript folder."""
    if not isinstance(raw_cwd, str) or not raw_cwd:
        return "unknown"
    if _DRIVE_PATH.match(raw_cwd) or raw_cwd.startswith("\\\\") or raw_cwd.startswith("//"):
        return "windows"
    if raw_cwd.startswith("/"):
        return "wsl"
    return "unknown"


def _oa_project_codes(connection: sqlite3.Connection) -> tuple[dict[str, str], dict[str, str]]:
    """OA project id -> Telemetry project code, and code -> public project id, from explicit links only."""
    return observatory.read_memo(connection, "oa_project_codes", lambda: _read_oa_project_codes(connection))


def _read_oa_project_codes(connection: sqlite3.Connection) -> tuple[dict[str, str], dict[str, str]]:
    row = connection.execute("SELECT value FROM meta WHERE key='economics_project_links'").fetchone()
    try:
        links = json.loads(row[0]) if row else {}
    except (TypeError, json.JSONDecodeError):
        links = {}
    links = {str(k): str(v) for k, v in links.items() if isinstance(k, str) and isinstance(v, str)} if isinstance(links, dict) else {}
    public = {str(r["project_code"]): str(r["public_label"] or r["project_code"]) for r in observatory.project_rows(connection)}
    return links, public


def _oa_session_projects(connection: sqlite3.Connection) -> dict[tuple[str, str], set[str | None]]:
    return outcome_quality.read_memo(connection, "oa_session_projects", lambda: _read_oa_session_projects(connection))


# Value types whose equal values print alike and are alike in truth: text and null. A stored value equal to one
# of them (of the values JSON and SQLite give) is one of them, so equal rows of these types file the same way.
_PRINTS_AS_EQUAL = frozenset({str, type(None)})


def _read_oa_session_projects(connection: sqlite3.Connection) -> dict[tuple[str, str], set[str | None]]:
    if not observatory.has_table(connection, "outcome_events"):
        return {}
    found: dict[tuple[str, str], set[str | None]] = {}
    if not observatory.in_read_scope(connection):
        rows = connection.execute("SELECT DISTINCT vendor, native_session_id, project_id FROM outcome_events WHERE native_session_id IS NOT NULL AND vendor IS NOT NULL")
    else:
        # Inside a read: the events with an outcome come from the read's one ordered pass, and only the
        # events without one (a keyed search) are read here.
        native, project = (outcome_quality.COLUMN[name] for name in ("native_session_id", "project_id"))
        bound = outcome_quality._bound_records(connection)
        # Each distinct (vendor, session, project) once, in first-seen order, when every distinct value is text or
        # null: a dropped row equals a kept one, so it files the same way and the map below is the same. Any other
        # stored value (true and 1 are equal keys that print differently; a list is no key) files row by row, as before.
        try:
            rows = list(dict.fromkeys(zip(map(operator.itemgetter("vendor"), map(operator.itemgetter(1), bound)),
                                          map(operator.itemgetter(native), map(operator.itemgetter(0), bound)),
                                          map(operator.itemgetter(project), map(operator.itemgetter(0), bound)))))
        except TypeError:
            rows = None
        if rows is None or not set(map(type, itertools.chain.from_iterable(rows))) <= _PRINTS_AS_EQUAL:
            rows = [(record["vendor"], row[native], row[project]) for row, record in bound]
        rows += connection.execute("SELECT DISTINCT vendor, native_session_id, project_id FROM outcome_events WHERE outcome_id IS NULL AND native_session_id IS NOT NULL AND vendor IS NOT NULL").fetchall()
    for row in rows:
        found.setdefault((str(row[0]), str(row[1])), set()).add(str(row[2]) if row[2] else None)
    return found


def _oa_attribution(projects: set[str | None], links: dict[str, str], public: dict[str, str]) -> dict[str, Any]:
    named = {item for item in projects if item}
    codes = sorted({links[item] for item in named if item in links})
    if not named:
        status = "no_project"
    elif len(codes) > 1:
        status = "multiple"
    elif codes:
        status = "mapped"
    else:
        status = "unmapped"
    return {"status": status, "project_code": codes[0] if status == "mapped" else None,
            "project_id": public.get(codes[0], codes[0]) if status == "mapped" else None,
            "project_codes": codes, "unmapped_projects": len(named - set(links)), "basis": "oa_receipt"}


def oa_attribution_view(connection: sqlite3.Connection) -> dict[str, Any]:
    """Restricted overlay: OA's recorded Project for each OA-run session next to the folder-based project."""
    receipts = _oa_session_projects(connection)
    links, public = _oa_project_codes(connection)
    by_status: dict[str, int] = {}
    projects: dict[str, dict[str, Any]] = {}
    observed = 0
    for (vendor, session_id), named in sorted(receipts.items()):
        row = observatory.session_row(connection, vendor, session_id, "project_code, public_label, tokens_json, cost_usd")
        if row is None:
            continue
        observed += 1
        item = _oa_attribution(named, links, public)
        by_status[item["status"]] = by_status.get(item["status"], 0) + 1
        if item["status"] != "mapped":
            continue
        bucket = projects.setdefault(item["project_id"], {"project_id": item["project_id"], "project_code": item["project_code"], "sessions": 0,
                                                         "tokens": 0, "api_equivalent_cost_usd": 0.0, "folder_projects": {}})
        bucket["sessions"] += 1
        bucket["tokens"] += _tokens(vendor, str(row["tokens_json"]))
        bucket["api_equivalent_cost_usd"] = round(bucket["api_equivalent_cost_usd"] + float(row["cost_usd"]), 6)
        folder = str(row["public_label"] or row["project_code"])
        bucket["folder_projects"][folder] = bucket["folder_projects"].get(folder, 0) + 1
    return {"status": "ok" if receipts else "not-observed", "basis": OA_ATTRIBUTION_BASIS, "sessions": observed,
            "receipt_only_sessions": len(receipts) - observed, "by_status": dict(sorted(by_status.items())),
            "projects": sorted(projects.values(), key=lambda item: (-item["tokens"], item["project_id"]))}

def sessions_view(connection: sqlite3.Connection, pairs: list[tuple[str, str]]) -> list[dict[str, Any]]:
    out = []
    receipts = _oa_session_projects(connection)
    links, public = _oa_project_codes(connection)
    link_issues = _link_issues(connection)
    for vendor, session_id in list(dict.fromkeys(pairs))[:MAX_SESSIONS]:
        row = observatory.session_row(connection, vendor, session_id)
        if row is None:
            out.append({"vendor": vendor, "session_id": session_id, "status": "not-observed", "attribution": "unattributed"})
            continue
        classes = observatory.vendor_classes(vendor, json.loads(row["tokens_json"]))
        out.append(
            {
                "vendor": vendor,
                "session_id": session_id,
                "status": "observed",
                "host_os": row["host_os"],
                "execution_env": execution_env(row["raw_cwd"]),
                "project_id": row["public_label"] or row["project_code"],
                "attribution": "exact",
                "linkage": row["linkage"],
                "models": json.loads(row["models_json"]),
                "tokens": usage.token_total(vendor, classes),
                "token_classes": classes,
                "api_equivalent_cost_usd": float(row["cost_usd"]),
                "unpriced_tokens": int(row["unpriced_tokens"]),
                "first_observed_at": row["first_ts"],
                "last_observed_at": row["last_ts"],
                "source_files": int(row["source_count"]),
                "basis": "native transcript usage events deduplicated by event id across roots; last observation is not proof of completion",
            }
        )
        if (vendor, session_id) in receipts:
            out[-1]["oa_attribution"] = _oa_attribution(receipts[(vendor, session_id)], links, public)
        issue = link_issues.get(observatory.session_key(vendor, session_id))
        if issue:
            out[-1]["link_issue"] = issue
    return out


TOP_SESSIONS_CONTRACT = "telemetry-top-sessions-v1"
TOP_SESSIONS_METRIC = "top_sessions_day"  # its definition and derivation live in metric_catalog.py
TOP_SESSIONS_DEFAULT = 3
TOP_SESSIONS_MAX = 10
_UTC_DAY = re.compile(r"\d{4}-\d{2}-\d{2}")
# The day's usage rows through the day index. A row counts only when no row of the same event id has a lower file id:
# the collector's duplicate rule (observatory.DEDUP_QUERY), over every file and every day, answered by a keyed search of
# the event index per row. The search drops the row's own index entry by rowid, which the index entry holds, so only
# another copy of the event reads its table row to compare file ids; a row is never below its own file id, so the
# answer is unchanged.
TOP_SESSIONS_QUERY = ("SELECT o.vendor, o.session_id, " + ", ".join(f"o.{column}" for column in observatory.TOKEN_COLUMNS)
                      + " FROM usage_observations AS o WHERE o.day_utc=? AND NOT EXISTS"
                      " (SELECT 1 FROM usage_observations AS d WHERE d.event_id=o.event_id AND d.rowid<>o.rowid AND d.file_id<o.file_id)")
_SESSION_OF = operator.itemgetter(0, 1)
_TOKEN_VALUES = tuple(operator.itemgetter(index) for index in range(2, 2 + len(observatory.TOKEN_COLUMNS)))
TOP_SESSION_COLUMNS = "project_code, public_label, first_ts, last_ts, tokens_json, cost_usd, unpriced_tokens"
TOP_SESSIONS_BASIS = ("tokens are the session's usage rows dated that UTC day, one row per event id (the lowest file id, the collector's "
                      "duplicate rule); dollars and unpriced tokens are the session's recorded totals, given only when the whole "
                      "session lies inside that day")


def _top_sessions_request(request: Any) -> tuple[str, int]:
    """The scope's UTC day and limit; a ValueError names the argument, as the signals scope does."""
    request = request if isinstance(request, dict) else {}
    day = request.get("day")
    try:
        valid = isinstance(day, str) and bool(_UTC_DAY.fullmatch(day)) and dt.date.fromisoformat(day).isoformat() == day
    except ValueError:
        valid = False
    if not valid:
        raise ValueError("top_sessions.day must be a UTC date (YYYY-MM-DD)")
    limit = request.get("limit", TOP_SESSIONS_DEFAULT)
    if isinstance(limit, bool) or not isinstance(limit, int) or not 1 <= limit <= TOP_SESSIONS_MAX:
        raise ValueError(f"top_sessions.limit must be an integer from 1 to {TOP_SESSIONS_MAX}")
    return day, limit


def _whole_day_reason(row: sqlite3.Row | None, day: str, classes: dict[str, int]) -> str | None:
    """None when the session's recorded dollars are exactly its usage on ``day``; otherwise why they are not.

    The store prices whole sessions. Its record covers that day alone when the recorded first and last observation
    fall on the day and the recorded token classes equal the day's: no usage without a date, no rows newer than it.
    """
    if row is None:
        return "session-total-differs"
    first, last = usage.parse_timestamp(row["first_ts"]), usage.parse_timestamp(row["last_ts"])
    if first is None or last is None:
        return "session-total-differs"
    if first.date().isoformat() != day or last.date().isoformat() != day:
        return "session-spans-days"
    try:
        recorded = json.loads(row["tokens_json"])
    except (TypeError, ValueError):
        return "session-total-differs"
    if not isinstance(recorded, dict) or any(usage.safe_int(recorded.get(key)) != classes[key] for key in observatory.TOKEN_COLUMNS):
        return "session-total-differs"
    return None


def _token_sum(values: list[Any]) -> int:
    """``sum(map(usage.safe_int, values))``, added directly when every value is a non-negative int, as a stored count is.

    A float makes the sum a float, and a text, blob or null value makes it raise, so an int sum with a non-negative
    minimum means every value is a non-negative int, which ``usage.safe_int`` returns unchanged.
    """
    try:
        total, low = sum(values), min(values)
    except (TypeError, ValueError):
        total = low = None
    if type(total) is int and low >= 0:
        return total
    return sum(map(usage.safe_int, values))


def top_sessions_view(connection: sqlite3.Connection, request: Any) -> dict[str, Any]:
    """One UTC day's sessions with the most tokens (MC-R09): one indexed read of the day and a keyed lookup per listed session.

    A session is named by its one-way public id and its public project, never by its provider id or working directory.
    """
    day, limit = _top_sessions_request(request)
    cursor = connection.cursor()
    cursor.row_factory = None
    # The day's rows per session, in read order: a session's rows arrive in runs, so each run is filed once.
    rows: dict[tuple[str, str], list[tuple[Any, ...]]] = {}
    for (vendor, session_id), run in itertools.groupby(cursor.execute(TOP_SESSIONS_QUERY, (day,)), _SESSION_OF):
        rows.setdefault((str(vendor), str(session_id)), []).extend(run)
    used = {key: {column: _token_sum(list(map(value, items))) for column, value in zip(observatory.TOKEN_COLUMNS, _TOKEN_VALUES)}
            for key, items in rows.items()}
    ranked = sorted(((usage.token_total(vendor, observatory.vendor_classes(vendor, classes)), vendor, observatory.public_session_id(vendor, session_id), session_id, classes)
                     for (vendor, session_id), classes in used.items()), key=lambda item: (-item[0], item[1], item[2]))
    sessions = []
    for rank, (tokens, vendor, public_id, session_id, classes) in enumerate(ranked[:limit], 1):
        row = observatory.session_row(connection, vendor, session_id, TOP_SESSION_COLUMNS)
        reason = _whole_day_reason(row, day, classes)
        # Row keys are the ones Obsidian Agent's published adapter reads (console_sources/usage.py ``_top_sessions``).
        sessions.append({
            "rank": rank,
            "vendor": vendor,
            "session_ref": public_id,
            "project": None if row is None else row["public_label"] or row["project_code"],
            "tokens": tokens,
            "api_equivalent_cost_usd": None if reason else float(row["cost_usd"]),
            "unpriced_tokens": None if reason else int(row["unpriced_tokens"]),
            "reason": reason,
        })
    return {"contract": TOP_SESSIONS_CONTRACT, "metric_id": TOP_SESSIONS_METRIC, "status": "current", "day": day, "limit": limit,
            "sessions_on_day": len(used), "sessions": sessions, "basis": TOP_SESSIONS_BASIS}


def _reset_passed(window: dict[str, Any], now: dt.datetime) -> dict[str, Any]:
    """A passed reset is not a renewal: keep the observed values and mark them stale until observed again."""

    resets = usage.parse_timestamp(window.get("resets_at"))
    observed = usage.parse_timestamp(window.get("observed_at"))
    passed = bool(resets and resets.astimezone(dt.timezone.utc) <= now and (observed is None or observed.astimezone(dt.timezone.utc) < resets.astimezone(dt.timezone.utc)))
    window["reset_passed"] = passed
    if passed and window.get("used_percent") is not None:
        window["status"] = "stale"
        window["detail"] = "reset time passed; no newer observation, so the window is not assumed renewed"
    return window


def capacity_view(state_root: Path, connection: sqlite3.Connection, now: dt.datetime) -> list[dict[str, Any]]:
    windows = [_reset_passed(window, now) for window in _capacity_rows(state_root, connection, now)]
    newest: dict[tuple[str, str, str], dict[str, Any]] = {}
    output = []
    for window in windows:
        key = (str(window.get("account_id") or ""), str(window.get("vendor") or ""), str(window.get("window") or ""))
        if not key[0] or window.get("used_percent") is None:
            output.append(window)
            continue
        prior = newest.get(key)
        if prior is None or str(window.get("observed_at") or "") > str(prior.get("observed_at") or ""):
            newest[key] = window
    # One account seen through several copies is one allowance pool: its newest observation per window.
    return output + [newest[key] for key in sorted(newest)]


def _capacity_rows(state_root: Path, connection: sqlite3.Connection, now: dt.datetime) -> list[dict[str, Any]]:
    windows: list[dict[str, Any]] = []
    claude_identity = portfolio.capacity_identity(connection, "capture:claude")
    claude_path = state_root / "claude-usage.json"
    if claude_path.is_file():
        try:
            captured = json.loads(claude_path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            captured = None
        if isinstance(captured, dict):
            observed_at = captured.get("observed_at")
            for window in captured.get("quota_windows") or []:
                if not isinstance(window, dict):
                    continue
                windows.append({"account": "claude-code", "vendor": "anthropic", "window": window.get("window"), "used_percent": window.get("used_percent"), "remaining_percent": window.get("remaining_percent"), "resets_at": window.get("resets_at"), "observed_at": observed_at, "status": _age_status(observed_at, now), "source": captured.get("source"), "origin": "local", **claude_identity})
    else:
        windows.append({"account": "claude-code", "vendor": "anthropic", "window": None, "used_percent": None, "status": "unavailable", "detail": "no /usage capture on this host", "origin": "local", **claude_identity})
    row = connection.execute("SELECT parser_state_json, last_ts, host_os, root_id FROM source_files WHERE vendor='openai' AND parser_state_json LIKE '%rate_limits%' ORDER BY last_ts DESC LIMIT 1").fetchone()
    if row is not None:
        try:
            limits = json.loads(row["parser_state_json"]).get("rate_limits") or {}
        except (ValueError, AttributeError):
            limits = {}
        observed_at = limits.get("observed_at") if isinstance(limits, dict) else None
        for name in ("primary", "secondary", "credits"):
            window = limits.get(name) if isinstance(limits, dict) else None
            if not isinstance(window, dict) or window.get("used_percent") is None:
                continue
            windows.append({"account": "codex", "vendor": "openai", "window": f"{name} ({int(window.get('window_minutes') or 0) // 60}h)" if window.get("window_minutes") else name, "used_percent": window.get("used_percent"), "remaining_percent": window.get("remaining_percent"), "resets_at": window.get("resets_at"), "observed_at": observed_at, "status": _age_status(observed_at, now), "source": f"codex rate_limits event on {row['host_os']}", "host_os": row["host_os"], "origin": "local", **portfolio.capacity_identity(connection, f"local:{row['root_id']}")})
    else:
        windows.append({"account": "codex", "vendor": "openai", "window": None, "used_percent": None, "status": "unavailable", "detail": "no rate-limit event observed", "origin": "local", "account_status": "unknown", "environment": None})
    for imported in portfolio.imported_capacity(connection):
        windows.append({"account": {"anthropic": "claude-code", "openai": "codex"}.get(str(imported["vendor"]), str(imported["vendor"])), "vendor": imported["vendor"], "window": imported["window"], "used_percent": imported["used_percent"], "remaining_percent": imported["remaining_percent"], "resets_at": imported["resets_at"], "observed_at": imported["observed_at"], "status": _age_status(imported["observed_at"], now), "source": imported["source"], "host_os": imported["host_os"], "origin": "import", **{key: imported[key] for key in ("account_id", "account_key", "account_label", "account_status", "environment")}})
    windows.append({"account": "cursor", "vendor": "cursor", "window": None, "used_percent": None, "status": "not-configured", "detail": "no Cursor measurement root is configured on this host", "account_status": "unknown", "environment": None})
    return windows


def coverage_view(connection: sqlite3.Connection, now: dt.datetime) -> dict[str, Any]:
    roots = []
    identities = {item["root_id"]: item for item in portfolio.sources_view(connection, now) if item["origin"] == "local"}
    for row in observatory.source_root_rows(connection):
        # Environment is authoritative only when configured; an unconfigured root is unknown, not Personal.
        environment = identities[row["root_id"]]["environment"] if row["root_id"] in identities else (row["environment"] if "environment" in row.keys() and not portfolio.has_identities(connection) else None)
        roots.append({"root_id": row["root_id"], "vendor": row["vendor"], "host_os": row["host_os"], "environment": environment, "status": row["status"], "last_success_at": row["last_success_at"], "freshness": _age_status(row["last_success_at"], now), "files": int(row["files_seen"]), "partial_files": int(row["partial_files"]), "error_files": int(row["error_files"])})
    missing = []
    if not any(r["vendor"] == "cursor" for r in roots):
        missing.append({"source": "cursor", "status": "not-configured", "detail": "Cursor CLI measurement requires the work host; see W-* routes"})
    additions = portfolio.coverage_additions(connection, now)
    work_imports = [item for item in additions["imports"] if item["environment"] == "work"]
    if not any(r["environment"] == "work" for r in roots) and not work_imports:
        missing.append({"source": "work-host", "status": "not-configured", "detail": "no work-host roots or Work metadata imports configured"})
    elif not any(r["environment"] == "work" for r in roots) and all(item["status"] == "never-observed" for item in work_imports):
        missing.append({"source": "work-host", "status": "never-observed", "detail": "a Work metadata import is configured but no snapshot has been accepted"})
    environments: dict[str, int] = {}
    for row in _session_scan(connection):
        key = f"{row[0]}:{execution_env(row[1])}"  # host_os, raw_cwd
        environments[key] = environments.get(key, 0) + 1
    return {"roots": roots, "missing": missing, **additions, "unpriced_note": "unpriced_tokens are volumes whose model/price is unknown; they are never folded into dollars",
            "execution_env": {"basis": EXECUTION_BASIS, "sessions_by_folder_and_execution": dict(sorted(environments.items()))}}


def attention_view(project_root: Path, state_root: Path, now: dt.datetime) -> dict[str, Any]:
    view: dict[str, Any] = {"authority": "agent-telemetry tools/attention.py", "publication_enabled": None}
    try:
        view["active"] = attention_ledger.timer_status(state_root, now=now)
    except attention_ledger.AttentionError as error:
        view["active"] = {"status": "error", "reason": error.reason}
    try:
        project_map = attention_ledger.load_public_project_map(project_root)
        parsed = attention_ledger.parse_ledger(state_root, project_map, now=now)
        intervals = sorted(parsed.intervals, key=lambda i: i.started_at)[-MAX_ATTENTION_INTERVALS:]
        view["intervals"] = [{"event_id": i.event_id, "project_id": i.project_id, "mode": i.mode, "started_at": _iso(i.started_at), "ended_at": _iso(i.ended_at), "attention_seconds": i.attention_seconds, "state": "stopped"} for i in intervals]
        view["projects"] = sorted(project_map)
    except attention_ledger.AttentionError as error:
        view["intervals"] = []
        view["projects"] = []
        view["error"] = error.reason
    return view


def _attention_intervals(project_root: Path, state_root: Path, now: dt.datetime) -> list[dict[str, Any]]:
    """Every recorded interval (not the recent display cap) for workspace-level attention joins."""
    try:
        project_map = attention_ledger.load_public_project_map(project_root)
        parsed = attention_ledger.parse_ledger(state_root, project_map, now=now)
    except attention_ledger.AttentionError:
        return []
    return [{"project_id": s.project_id, "mode": s.mode, "attention_seconds": s.attention_seconds, "day": s.date}
            for i in parsed.intervals for s in attention_ledger.split_interval_utc(i)]


def attention_evidence(project_root: Path, state_root: Path, now: dt.datetime) -> dict[str, Any]:
    """AT04: the timer ledger keyed by event id for exact request bindings; read-only, content-free, never a new timer.

    Valid stopped intervals come from the ledger's own parser (cancelled, overlapping, duplicate and malformed rows are
    excluded there). Each excluded event id keeps one reason so a binding to it is rejected by name, and the active
    timer's id is open. Nothing here joins an interval to a request; that needs a producer reference.
    """
    try:
        project_map = attention_ledger.load_public_project_map(project_root)
        raw = list(attention_ledger._iter_ledger_objects(state_root))
        active = attention_ledger.read_active_state(state_root)
    except attention_ledger.AttentionError as error:
        return {"status": "unavailable", "reason": error.reason}
    lines = [json.dumps(value, sort_keys=True) for value in raw]
    parsed = attention_ledger.parse_ledger_lines(lines, project_map, now=now)
    intervals = {i.event_id: {"project_id": i.project_id, "mode": i.mode, "started_at": i.started_at, "ended_at": i.ended_at,
                              "seconds": i.attention_seconds} for i in parsed.intervals}
    seen: dict[str, int] = {}
    for value in raw:
        if isinstance(value.get("event_id"), str):
            seen[value["event_id"]] = seen.get(value["event_id"], 0) + 1
    excluded: dict[str, str] = {}
    for value, line in zip(raw, lines):
        event_id = value.get("event_id")
        if not isinstance(event_id, str) or event_id in intervals or event_id in excluded:
            continue
        if seen[event_id] > 1:
            excluded[event_id] = "invalid_interval"
        elif value.get("status") == "cancelled":
            excluded[event_id] = "cancelled"
        else:
            # Valid on its own but not in the full ledger: only the overlap check removes it.
            alone = attention_ledger.parse_ledger_lines([line], project_map, now=now)
            excluded[event_id] = "overlapping" if alone.intervals else "invalid_interval"
    # ledger_records lets a reader tell a timer that was never used (no ledger records) from a used one; neither is a zero.
    return {"status": "read", "reason": None, "intervals": intervals, "excluded": excluded, "ledger_records": len(raw),
            "active_event_id": active.get("event_id") if isinstance(active, dict) else None}


def _age_seconds(value: Any, now: dt.datetime) -> int | None:
    parsed = usage.parse_timestamp(value)
    return None if parsed is None else int((now - parsed.astimezone(dt.timezone.utc)).total_seconds())


def freshness_view(project_root: Path, state_root: Path, capacity: list[dict[str, Any]], collection: dict[str, Any], publication: dict[str, Any], now: dt.datetime) -> dict[str, Any]:
    """Each stage from provider observation to the served page keeps its own time, age and state.

    Success at one stage never implies a later one: a fresh collection is not a commit, a pushed
    commit is not a served page, and a served page is not adoption by any open browser. Browser
    adoption is not observable here; installed scheduler state is reported by ``collect.py --doctor``.
    """
    providers = [{"vendor": row.get("vendor"), "window": row.get("window"), "account_id": row.get("account_id"), "observed_at": row.get("observed_at"),
                  "age_seconds": _age_seconds(row.get("observed_at"), now), "status": row.get("status")}
                 for row in capacity if row.get("vendor") in ("anthropic", "openai")]
    page: dict[str, Any] = {"generated_at": None, "age_seconds": None, "status": "unavailable"}
    try:
        text = (project_root / "data" / "telemetry.js").read_text(encoding="utf-8")
        payload = json.loads(text[text.index("{"): text.rindex("}") + 1])
        page = {"generated_at": _iso(usage.parse_timestamp(payload.get("generated_at"))), "age_seconds": _age_seconds(payload.get("generated_at"), now), "status": "present"}
    except (OSError, ValueError):
        pass
    served: dict[str, Any] = {"checked_at": None, "age_seconds": None, "status": "unknown", "reason": None, "expected_commit": None}
    try:
        pages = json.loads((state_root / "pages-status.json").read_text(encoding="utf-8"))
        if isinstance(pages, dict):
            served = {"checked_at": _iso(usage.parse_timestamp(pages.get("checked_at"))), "age_seconds": _age_seconds(pages.get("checked_at"), now),
                      "status": pages.get("status") if pages.get("status") in ("success", "failure", "pending") else "unknown",
                      "reason": usage.safe_identifier(pages.get("reason"), "") or None,
                      "expected_commit": pages.get("expected_commit") if isinstance(pages.get("expected_commit"), str) and len(pages["expected_commit"]) == 40 else None}
    except (OSError, ValueError):
        pass
    import cadence

    return {
        "contract": "telemetry-freshness-v1",
        "target_minutes": cadence.page_policy(),
        "stages": {
            "provider_observation": providers,
            "collection": {"observed_at": collection.get("observed_at"), "age_seconds": _age_seconds(collection.get("observed_at"), now), "status": collection.get("status")},
            "local_page_payload": page,
            "publication": {"last_success_at": publication.get("last_success_at"), "age_seconds": _age_seconds(publication.get("last_success_at"), now),
                            "status": publication.get("status"), "stage": publication.get("stage")},
            "served_page": served,
            "browser_adoption": {"status": "not-observable", "detail": "each open page adopts a strictly newer compatible payload locally; no browser signal reaches Telemetry"},
        },
        "basis": "Ages are seconds since each stage's own timestamp. A retained, stale or failed stage never inherits a later or earlier stage's success.",
    }


def pricing_view(project_root: Path) -> dict[str, Any]:
    """Each exact model id prices.json prices, with the vendor its row prices it for; never a price."""
    try:
        prices = usage.load_prices(project_root / "prices.json")
    except (OSError, ValueError):
        return {"status": "unavailable", "models": {}}
    view = {"status": "current", "verified_at": prices.get("verified_at"), "models": {model: row.get("vendor") for model, row in prices["models"].items() if isinstance(row, dict)}}
    # Additive assessment metadata: why an observed model stays unpriced and which earlier rate rows were
    # superseded. Still no rates; closed history keeps whatever it originally recorded.
    if isinstance(prices.get("basis"), str):
        view["basis"] = prices["basis"]
    if isinstance(prices.get("unpriced_models"), dict):
        view["unpriced_models"] = {model: usage.safe_identifier(row.get("reason")) for model, row in prices["unpriced_models"].items() if isinstance(row, dict)}
    if isinstance(prices.get("superseded"), list):
        view["superseded"] = [{"model": row.get("model"), "superseded_on": row.get("superseded_on"), "reason": usage.safe_identifier(row.get("reason"))} for row in prices["superseded"] if isinstance(row, dict)]
    return view


@contextlib.contextmanager
def _collector_paused() -> Any:
    """Pause Python's cyclic garbage collector for one read; reference counting still frees memory.

    A read turns the collector off only when it finds it on, and turns back on only what it turned off,
    so an overlapping read that finds it already off never leaves it off for the rest of the process.
    """
    paused = gc.isenabled()
    if paused:
        gc.disable()
    try:
        yield
    finally:
        if paused:
            gc.enable()


def consumer_view(project_root: Path, state_root: Path, scope: dict[str, Any] | None = None, *, now: dt.datetime | None = None) -> dict[str, Any]:
    # AT15: the restricted read boundary. Every block is computed first; then each measure that needs the operator's input keeps its key,
    # reads null and is listed under its read's 'retired'. Nothing shared with public output changes.
    return outcome_quality.retire_manual_input(_consumer_view(project_root, state_root, scope, now=now))


def _consumer_view(project_root: Path, state_root: Path, scope: dict[str, Any] | None = None, *, now: dt.datetime | None = None) -> dict[str, Any]:
    now = now or utc_now()
    scope = dict(scope or {})
    store = state_root / observatory.STORE_NAME
    base = {"contract": CONTRACT, "producer": PRODUCER, "generated_at": _iso(now), "scope": forecasting.consumer_scope(scope), "pricing": pricing_view(project_root),
        "forecasting": forecasting.view(None, scope, capacity=[], generation={}, now=now)}
    base['economics'] = economics.consumer_view(None, project_root, state_root, scope, now, {}, None, None, [])
    if not store.is_file():
        _add_execution_timing(base, None, scope, now)
        quality = {"status": "not-observed", "groups": [], "outcomes": [], "outcomes_total": 0,
                   "performance": outcome_quality.performance_summary(()), "performance_outcomes": []}
        if "feedback" in scope:
            base["feedback"] = _feedback_without_store(now, "no-store", scope.get("feedback"))
        return {**base, "status": "not-configured", "generation": {"status": "no-store"}, "projects": [], "sessions": [], "capacity": [], "coverage": {"roots": [], "missing": [{"source": "observatory", "status": "not-configured"}]}, "attention": attention_view(project_root, state_root, now), "publication": publication_view(state_root), "collection": dict(UNKNOWN_COLLECTION), "quality": quality, "oa_attribution": {"status": "not-configured"}, "accounting": {"status": "not-configured", "run_usage": {}, "previous_period": None, "groups": [], "shared": None, "totals": None, "repositories": [], "sessions": [], "sessions_total": 0, "outcomes": [], "outcomes_total": 0, "coverage_gaps": [{"source": "observatory", "status": "not-configured"}]}}
    try:
        return _store_view(project_root, state_root, store, scope, base, now)
    except sqlite3.DatabaseError as error:
        # Only an opted-in feedback read turns an unreadable store into a typed answer; every other read keeps its behavior.
        if "feedback" not in scope:
            raise
        return {**base, "status": "error", "error": f"store unreadable: {type(error).__name__}", "generation": {"status": "read_failed"},
                "feedback": _feedback_without_store(now, "read_failed", scope.get("feedback"))}


def _store_view(project_root: Path, state_root: Path, store: Path, scope: dict[str, Any], base: dict[str, Any], now: dt.datetime) -> dict[str, Any]:
    connection = open_read_only(store)
    try:
        connection.execute("BEGIN")
        # One read, one transaction: memoized store passes are shared by every block of the view. The read
        # builds large acyclic structures, so the cycle collector is paused for it rather than re-walking them.
        # The memo is released before the collector resumes: the collector counts every container the read
        # allocated, and its first walk after the read then covers only what is still alive.
        with _collector_paused(), outcome_quality.read_scope(connection):
            gen = generation(connection)
            pairs = [(str(v), str(s)) for v, s in (scope.get("sessions") or []) if isinstance((v, s), tuple) or True]
            view = {
                **base,
                "status": _age_status(gen.get("finished_at"), now) if gen.get("status") == "ok" else "unavailable",
                "generation": gen,
                "projects": projects_view(connection, days=scope.get("days"), project_id=scope.get("project_id"), now=now),
                "period": portfolio.period_view(connection, scope.get("days", portfolio.DEFAULT_PERIOD_DAYS), now),
                "sources": portfolio.sources_view(connection, now),
                "conflicts": portfolio.conflicts_view(connection),
                "sessions": sessions_view(connection, [(v, s) for v, s in pairs]) if pairs else [],
                "capacity": forecasting.capacity_references(connection, capacity_view(state_root, connection, now)),
                "coverage": coverage_view(connection, now),
                "attention": attention_view(project_root, state_root, now),
                "units": {"tokens": "provider-reported tokens (vendor-specific classes)", "api_equivalent_cost_usd": "recorded token classes priced against prices.json; not an invoice", "used_percent": "account window utilisation as the provider reported it"},
                "publication": publication_view(state_root),
                "collection": collection_view(connection),
                "quality": outcome_quality.quality_view(connection, project_id=scope.get("outcome_project_id"), days=scope.get("days") if isinstance(scope.get("days"), int) else None, now=now),
                "oa_attribution": oa_attribution_view(connection),
            }
            # One managed-session map per read, built on first use and shared by forecasting and both accounting calls.
            managed = outcome_quality.ManagedSessions(connection)
            view["forecasting"] = forecasting.view(connection, scope, capacity=view["capacity"], generation=gen, now=now, managed=managed)
            view["accounting"] = outcome_quality.accounting_view(
                connection, reporting=scope.get("reporting"), days=scope.get("days", portfolio.DEFAULT_PERIOD_DAYS), now=now,
                registry=observatory.read_registry(project_root, state_root), attention=_attention_intervals(project_root, state_root, now),
                coverage={"imports": view["coverage"].get("imports", []), "sources": view["sources"]}, detail=scope.get("accounting_detail"),
                run_outcomes=scope.get("accounting_outcomes") if isinstance(scope.get("accounting_outcomes"), list) else None, managed=managed)
            view['economics'] = economics.consumer_view(connection, project_root, state_root, scope, now, gen, view['accounting'],
                observatory.read_registry(project_root, state_root), _attention_intervals(project_root, state_root, now), managed=managed)
            if managed.row_reads:
                print(f"agent-telemetry consumer: {managed.row_reads} managed sessions read from observation rows (usage rollup missing or stale)", file=sys.stderr)
            if "history" in scope:
                view["history"] = portfolio.history_view(connection, scope.get("history"), now)
            if "feature_history" in scope:
                view["feature_history"] = outcome_quality.feature_history_view(connection, scope.get("feature_history"), performance_at=now)
            if "experiment" in scope:
                view["experiment"] = outcome_quality.experiment_view(connection, scope.get("experiment"))
            if "signals" in scope:
                try:
                    view["signals"] = signals.baseline_view(connection, scope.get("signals") if isinstance(scope.get("signals"), dict) else {}, now)
                except ValueError as error:
                    view["signals"] = {"status": "error", "error": str(error)}
            if "interaction" in scope:
                try:
                    view["interaction"] = signals.interaction_view(connection, scope.get("interaction"), now)
                except ValueError as error:
                    view["interaction"] = {"status": "error", "error": str(error)}
            if "top_sessions" in scope:
                try:
                    view["top_sessions"] = top_sessions_view(connection, scope.get("top_sessions"))
                except ValueError as error:
                    view["top_sessions"] = {"status": "error", "error": str(error)}
            if "feedback" in scope:
                # AT06 reconciles cross-project acquisition to this read's own lifetime accounting total and managed sessions.
                totals = view["accounting"].get("totals") if isinstance(view.get("accounting"), dict) else None
                # The timer ledger is read only after the request is validated and the populations are measured.
                view["feedback"] = outcome_quality.feedback_view(connection, scope.get("feedback"), now=now,
                                                                 attention=lambda: attention_evidence(project_root, state_root, now), managed=managed,
                                                                 portfolio=totals.get("lifetime") if isinstance(totals, dict) else None)
            _add_execution_timing(view, connection, scope, now)
            view["freshness"] = freshness_view(project_root, state_root, view["capacity"], view["collection"], view["publication"], now)
    finally:
        connection.close()
    return view


def _feedback_without_store(now: dt.datetime, reason: str, request: Any) -> dict[str, Any]:
    """No store to read: an invalid request is refused exactly as the store path refuses it, else the slice is unavailable."""
    try:
        outcome_quality.feedback_request_static(request, now)
    except outcome_quality.FeedbackRequestError as error:
        return outcome_quality.feedback_refusal(now, error)
    return feedback_unavailable(now, reason, request)


def feedback_unavailable(now: dt.datetime, reason: str, request: Any = None) -> dict[str, Any]:
    """The opt-in feedback slice when there is no store to read: unmeasured (null), never zero."""
    limit = outcome_quality.DETAIL_LIMIT
    if isinstance(request, dict):
        try:
            limit = outcome_quality.feedback_request_static(request, now)["detail_limit"]
        except outcome_quality.FeedbackRequestError:
            pass
    view = {"contract": outcome_quality.FEEDBACK_CONTRACT, "version": outcome_quality.FEEDBACK_VERSION, "status": "unavailable",
            "status_reasons": [reason], "observed_at": _iso(now), "metric_ids": dict(outcome_quality.FEEDBACK_METRICS),
            "metric_versions": dict(outcome_quality.FEEDBACK_METRIC_VERSIONS), "generation": {"status": reason},
            **{key: None for key in outcome_quality.FEEDBACK_ANCHORS}, "request_lineage": None, "workflow_comparison": None,
            "involvement": None, "result_evidence": None, "downstream_use": None, "matched_comparison": None, "detail": [],
            "truncation": outcome_quality.feedback_truncation(None, 0, limit)}
    if isinstance(request, dict) and "findings" in request:
        view["findings"] = outcome_quality.findings_unavailable(request["findings"], reason)
    return view


def _add_execution_timing(view, connection, scope, now) -> None:
    if "execution_timing" in scope:
        try:
            view["execution_timing"] = execution_timing.consumer_view(connection, scope["execution_timing"], now)
        except (ValueError, OverflowError):
            view["execution_timing"] = {"status": "error", "error": "invalid timing scope"}


def generation_probe(state_root: Path) -> tuple[int, dict[str, Any]]:
    """The view's generation object from one read-only statement, without building the view."""
    store = state_root / observatory.STORE_NAME
    if not store.is_file():
        return 0, {"contract": CONTRACT, "probe": "generation", "generation": {"status": "no-store"}}
    try:
        connection = open_read_only(store)
        try:
            gen = generation(connection)
        finally:
            connection.close()
    except sqlite3.Error as error:
        return 70, {"contract": CONTRACT, "status": "error", "error": f"store unreadable: {type(error).__name__}"}
    return 0, {"contract": CONTRACT, "probe": "generation", "generation": gen}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="read-only consumer view over the private observatory")
    parser.add_argument("--project-root", type=Path, default=Path(__file__).resolve().parent)
    parser.add_argument("--state-root", type=Path, default=None)
    parser.add_argument("--scope", default="{}", help="JSON object: project_id, days, sessions [[vendor, id], ...]")
    parser.add_argument("--json", action="store_true", help="print the view as JSON (the only output form)")
    parser.add_argument("--generation", action="store_true", help="print only the generation the full view would carry, from one statement")
    args = parser.parse_args(argv)
    if args.generation:
        status, value = generation_probe(args.state_root or attention_ledger.default_state_root())
        print(json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True))
        return status
    try:
        scope = json.loads(args.scope)
        if not isinstance(scope, dict):
            raise ValueError("scope must be an object")
    except ValueError as error:
        print(json.dumps({"contract": CONTRACT, "status": "error", "error": f"invalid scope: {error}"}))
        return 64
    state_root = args.state_root or attention_ledger.default_state_root()
    view = consumer_view(args.project_root, state_root, scope)
    print(json.dumps(view, sort_keys=True, separators=(",", ":"), ensure_ascii=True))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
