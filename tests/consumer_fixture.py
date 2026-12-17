"""A deterministic test-built store and fixture project root for consumer parity (TQ-R02).

Self-contained on purpose: it imports only the collector's long-standing entry points, so the
start commit's modules can build the same store and record the expected consumer bytes.
Every value is synthetic. The store holds managed sessions with one event duplicated across
two files, one event id under two session ids, one row without a day and one session that
spans days, plus forecast observations so forecasting reads the managed-session map too.

Rule for every test (AT09): give each collector, observatory, stability or tool call an explicit temporary
state root (``cache_root`` in its config, ``--state-root``, or ``AGENT_TELEMETRY_STATE_DIR`` for a subprocess)
and never let it fall back to ``~/.local/state/agent-telemetry``. Importing this module installs a guard for the
whole run that fails, by name, any test that resolves or opens that real default root.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import functools
import hashlib
import importlib
import io
import json
import os
import pathlib
import sqlite3
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from unittest import mock

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 9, 16, 12, 0, tzinfo=UTC)
SALT = "5a" * 32
S1 = "11111111-1111-4111-8111-111111111111"  # partitioned between two runs; spans days; duplicated event; a row without a day
S2 = "22222222-2222-4222-8222-222222222222"  # exclusive to one run; shares one event id with S3
S3 = "33333333-3333-4333-8333-333333333333"  # shares one event id with S2; older usage
S4 = "44444444-4444-4444-8444-444444444444"  # not managed
S5 = "55555555-5555-4555-8555-555555555555"  # bound but never observed
C1 = "66666666-6666-4666-8666-666666666666"  # Codex, managed, two days
REPORTING = {"interface": "workspace-reporting-v1", "repositories": [
    {"key": "repository:a", "groups": ["workspace:alpha"], "checkouts": ["/fixture/repo-a"]},
    {"key": "repository:b", "groups": ["workspace:beta"], "checkouts": ["/fixture/repo-b"]},
], "projects": {"project_alpha": "workspace:alpha", "project_beta": "workspace:beta"}, "unclaimed": "own-group"}


def request(scope: str = "milestone-next") -> dict[str, object]:
    return {"interface": "telemetry-phase-request-v1", "scope_id": scope, "scope_revision": "a" * 64, "phase": "implementation",
            "scope_kind": "milestone", "project_id": "project_beta",
            "choices": [{"vendor": "anthropic", "account_id": "acct-fixture", "environment": "personal", "model": "claude-opus-5"}]}


SCOPES: dict[str, dict[str, object]] = {
    "default": {},
    "period": {"days": 7, "history": {"days": 7}, "weekly_account": True},
    "sessions": {"days": 30, "sessions": [["anthropic", S1], ["anthropic", S2], ["openai", C1], ["anthropic", S4], ["anthropic", S5]]},
    "reporting": {"days": 30, "reporting": REPORTING, "accounting_outcomes": ["run-one", "run-two", "run-three", "run-four"],
                  "accounting_detail": {"limit": 10}, "feature_history": {"feature_ids": ["feat-a"], "milestone_outcome_ids": ["ms-1"]}},
    "forecast_comparisons": {"days": 30, "forecast": request(), "forecast_comparisons": ["fc-" + "0" * 64], "reporting": REPORTING},
}


def _write(path: Path, rows: list[dict[str, object]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(b"".join((json.dumps(row, separators=(",", ":")) + "\n").encode() for row in rows))


def _claude(session: str, cwd: str, message: str, timestamp: str | None, tokens: int) -> dict[str, object]:
    row: dict[str, object] = {"sessionId": session, "cwd": cwd, "message": {"id": message, "model": "claude-opus-5", "content": "UNIQUE_PRIVATE_MESSAGE_BODY",
        "usage": {"input_tokens": tokens - 10, "cache_creation_input_tokens": 3, "cache_creation": {"ephemeral_5m_input_tokens": 3, "ephemeral_1h_input_tokens": 0},
                  "cache_read_input_tokens": 7, "output_tokens": 10}}}
    if timestamp is not None:
        row["timestamp"] = timestamp
    return row


def _codex(session: str, cwd: str, turns: list[tuple[str, int]]) -> list[dict[str, object]]:
    rows: list[dict[str, object]] = [
        {"timestamp": turns[0][0], "type": "session_meta", "payload": {"id": session, "cwd": cwd, "cli_version": "fixture"}},
        {"timestamp": turns[0][0], "type": "turn_context", "payload": {"model": "gpt-5.6-sol"}},
    ]
    total = {"input_tokens": 0, "cached_input_tokens": 0, "output_tokens": 0, "reasoning_output_tokens": 0}
    for timestamp, tokens in turns:
        last = {"input_tokens": tokens, "cached_input_tokens": tokens // 4, "output_tokens": 5, "reasoning_output_tokens": 2}
        for key in total:
            total[key] += last[key]
        rows.append({"timestamp": timestamp, "type": "event_msg", "payload": {"type": "token_count", "info": {
            "total_token_usage": {**total, "total_tokens": total["input_tokens"] + total["output_tokens"]}, "last_token_usage": last}}})
    return rows


def _receipt(seq: int, kind: str, outcome_id: str, project_id: str | None, *, session: str | None, vendor: str = "anthropic",
             at: str = "2026-09-15T10:00:00Z", **extra: object) -> dict[str, object]:
    record: dict[str, object] = {
        "interface": "outcome-receipts-v1", "producer": "obsidian-agent",
        "event_id": hashlib.sha256(f"{seq}:{kind}:{outcome_id}".encode()).hexdigest()[:32], "ledger_seq": seq,
        "kind": kind, "at": at, "outcome_id": outcome_id, "project_id": project_id, "outcome_kind": "direct",
        "evidence_digest": hashlib.sha256(f"evidence-{seq}".encode()).hexdigest(), "linkage": "exact" if session else "unattributed",
        "vendor": vendor if session else None, "client": "Claude Code" if vendor == "anthropic" else "Codex", "host_os": "wsl",
        "environment": "personal", "native_session_id": session, "measurement_version": 2,
    }
    record.update(extra)
    return record


def project_root(base: Path) -> Path:
    """Fixture data files only: never the repository's own data or price files."""
    root = base / "project"
    (root / "data").mkdir(parents=True, exist_ok=True)
    (root / "prices.json").write_text(json.dumps({"schema_version": 1, "verified_at": "2026-09-01", "models": {
        "claude-opus-5": {"vendor": "anthropic", "input": 5.0, "output": 25.0, "cache_read": 0.5, "cache_write": 6.25, "cache_write_1h": 10.0},
        "gpt-5.6-sol": {"vendor": "openai", "input": 1.25, "cached_input": 0.125, "output": 10.0}},
        "unpriced_models": {"model-fixture-unpriced": {"reason": "no_exact_rate_card"}}}, sort_keys=True), encoding="utf-8")
    (root / "projects.json").write_text(json.dumps({"schema_version": 1, "projects": [
        {"project_id": "fixture-repo-a", "public_label": "fixture-repo-a", "category": "project", "public_tail_matches": [], "match_fingerprints": []}]}), encoding="utf-8")
    (root / "data" / "telemetry.js").write_text('window.TELEMETRY = {"generated_at": "2026-09-16T11:45:00Z"};\n', encoding="utf-8")
    (root / "subscriptions.local.json").write_text(json.dumps({"subscriptions": []}), encoding="utf-8")
    return root


def config(base: Path) -> dict[str, object]:
    roots = []
    for root_id, vendor, host_os in (("wsl_claude", "anthropic", "wsl"), ("wsl_codex", "openai", "wsl"), ("windows_claude", "anthropic", "windows")):
        path = base / "sources" / root_id
        path.mkdir(parents=True, exist_ok=True)
        roots.append({"root_id": root_id, "vendor": vendor, "host_os": host_os, "path": str(path), "backfill_timeout_seconds": 30,
                      "incremental_timeout_seconds": 30, "environment": "personal", "account_id": "acct-fixture"})
    return {"schema_version": 2, "cache_root": str(base / "state"), "observatory": {
        "enabled": True, "producer_id": "producer-fixture", "roots": roots,
        "registry_paths": [{"path": "/fixture/repo-a", "project_id": "fixture-repo-a"}, {"path": "/fixture/repo-b", "project_id": "fixture-repo-b"}],
        "receipt_roots": [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(base / "receipts")}]}}


def write_sources(base: Path) -> None:
    sources = base / "sources"
    _write(sources / "wsl_claude" / "p" / f"{S1}.jsonl", [
        _claude(S1, "/fixture/repo-a", "s1-m1", "2026-09-14T23:50:00Z", 60),
        _claude(S1, "/fixture/repo-a", "s1-m2", "2026-09-15T10:10:00Z", 40),
        _claude(S1, "/fixture/repo-a", "s1-m3", None, 25),
    ])
    # The same S1 message copied into a second root: one event in two files.
    _write(sources / "windows_claude" / "p" / f"{S1}.jsonl", [_claude(S1, "/fixture/repo-a", "s1-m1", "2026-09-14T23:50:00Z", 60)])
    _write(sources / "wsl_claude" / "p" / f"{S2}.jsonl", [
        _claude(S2, "/fixture/repo-b", "s2-m1", "2026-09-15T11:00:00Z", 30),
        _claude(S2, "/fixture/repo-b", "shared-message", "2026-09-15T11:05:00Z", 20),
    ])
    _write(sources / "wsl_claude" / "p" / f"{S3}.jsonl", [
        _claude(S3, "/fixture/repo-b", "s3-m1", "2026-08-01T09:00:00Z", 90),
        _claude(S3, "/fixture/repo-b", "shared-message", "2026-09-15T11:05:00Z", 20),
    ])
    _write(sources / "wsl_claude" / "p" / f"{S4}.jsonl", [_claude(S4, "/fixture/other", "s4-m1", "2026-09-16T08:00:00Z", 15)])
    _write(sources / "wsl_codex" / "c" / f"{C1}.jsonl", _codex(C1, "/fixture/repo-a", [("2026-09-13T22:00:00Z", 100), ("2026-09-14T02:00:00Z", 50)]))


def write_receipts(base: Path) -> None:
    import forecasting

    lineage = {"feature_id": "feat-a", "milestone_outcome_id": "ms-1"}
    rows = [
        _receipt(1, "outcome.started", "run-one", "project_alpha", session=S1, **lineage, attempt_id="att-1"),
        _receipt(2, "session.bound", "run-one", "project_alpha", session=S1, adopted=False, **lineage, attempt_id="att-1"),
        _receipt(3, "usage.observed", "run-one", "project_alpha", session=S1, usage={"input_tokens": 29, "output_tokens": 1}, usage_scope="turn", model="claude-opus-5", **lineage, attempt_id="att-1"),
        _receipt(4, "outcome.started", "run-two", "project_beta", session=S1),
        _receipt(5, "session.bound", "run-two", "project_beta", session=S1, adopted=True),
        _receipt(6, "usage.observed", "run-two", "project_beta", session=S1, usage={"input_tokens": 19, "output_tokens": 1}, usage_scope="turn", model="claude-opus-5"),
        _receipt(7, "outcome.started", "run-three", "project_beta", session=S2, at="2026-09-15T10:30:00Z", model="claude-opus-5", effort="high", phase="implementation"),
        _receipt(8, "session.bound", "run-three", "project_beta", session=S2, at="2026-09-15T10:30:00Z", adopted=False, model="claude-opus-5"),
        _receipt(9, "outcome.disposition", "run-three", "project_beta", session=None, at="2026-09-15T12:00:00Z", disposition="satisfied"),
        _receipt(10, "review.recorded", "run-three", "project_beta", session=None, at="2026-09-15T12:05:00Z", verdict="accepted", acceptance_basis="human"),
        _receipt(11, "outcome.started", "run-four", "project_alpha", session=S3, **lineage, attempt_id="att-2", repair_of="run-one"),
        _receipt(12, "session.bound", "run-four", "project_alpha", session=S3, adopted=False, **lineage, attempt_id="att-2"),
        _receipt(13, "session.bound", "run-four", "project_alpha", session=C1, vendor="openai", adopted=False, **lineage, attempt_id="att-2"),
        _receipt(14, "outcome.started", "run-five", "project_beta", session=S5),
        _receipt(15, "session.bound", "run-five", "project_beta", session=S5, adopted=False),
    ]
    proposed = forecasting.request_metadata(request("run-three"))
    observation = {"interface": "telemetry-phase-observation-v1", "observation_id": "run-three", "revision": 1, "request": proposed,
                   "outcome_ids": ["run-three"], "started_at": "2026-09-15T10:30:00Z", "finished_at": "2026-09-15T12:00:00Z",
                   "finish": "completed", "coverage": "complete", "includes": forecasting.includes(proposed)}
    rows.append(_receipt(16, "forecast.observed", "run-three", "project_beta", session=None, at="2026-09-15T12:00:00Z", observation=observation))
    _write(base / "receipts" / "events.jsonl", rows)


def write_ordering_receipts(base: Path) -> None:
    """More receipts whose answers depend on event order, appended to the fixture's own (TQ CPU repair).

    Two events share one stored time with ledger order opposite to event-id order; fractional raw
    times normalise to one stored second; dispositions, publications, checks, updates, questions,
    interventions with origins, repeated tool calls, feedback, a review, mixed models and a commit
    each change a printed field. One session-bound receipt names no outcome at all.
    """
    tie = "2026-09-15T13:00:00Z"
    low, high = "0" * 31 + "1", "f" * 31 + "e"
    common = {"session": None, "measurement_version": 2}
    rows = [
        _receipt(101, "outcome.started", "run-order", "project_alpha", at="2026-09-15T12:30:00Z", model="claude-opus-5", effort="high", workflow_identity="wf-a", policy_revision="p1", **common),
        _receipt(102, "outcome.disposition", "run-order", "project_alpha", at=tie, disposition="waiting", event_id=high, **common),
        _receipt(103, "outcome.disposition", "run-order", "project_alpha", at=tie, disposition="satisfied", event_id=low, **common),
        _receipt(104, "publication.result", "run-order", "project_alpha", at="2026-09-15T13:05:00.900Z", status="published", event_id="e" * 32, **common),
        _receipt(105, "publication.result", "run-order", "project_alpha", at="2026-09-15T13:05:00.100Z", status="failed", event_id="1" * 32, **common),
        _receipt(106, "check.result", "run-order", "project_alpha", at="2026-09-15T13:06:00Z", status="passed", **common),
        _receipt(107, "check.result", "run-order", "project_alpha", at="2026-09-15T13:06:01Z", status="red", **common),
        _receipt(108, "check.result", "run-order", "project_alpha", at="2026-09-15T13:06:02Z", status="pending", **common),
        _receipt(109, "update.result", "run-order", "project_alpha", at="2026-09-15T13:07:00Z", status="applied", linkage="correlated", **common),
        _receipt(110, "update.result", "run-order", "project_alpha", at="2026-09-15T13:07:01Z", status="parked", **common),
        _receipt(111, "question.opened", "run-order", "project_alpha", at="2026-09-15T13:10:00Z", question_id="q-1", **common),
        _receipt(112, "question.answered", "run-order", "project_alpha", at="2026-09-15T13:20:00Z", question_id="q-1", **common),
        _receipt(113, "question.opened", "run-order", "project_alpha", at="2026-09-15T13:25:00Z", question_id="q-2", **common),
        _receipt(114, "human.intervention", "run-order", "project_alpha", at="2026-09-15T13:30:00Z", command_id="cmd-1", action="approve", actor_origin="human-authenticated", parent_intent_id="intent-1", **common),
        _receipt(115, "human.intervention", "run-order", "project_alpha", at="2026-09-15T13:31:00Z", command_id="cmd-1", action="approve", actor_origin="watcher", **common),
        _receipt(116, "human.intervention", "run-order", "project_alpha", at="2026-09-15T13:32:00Z", command_id="cmd-2", action="stop", **common),
        _receipt(117, "tool.observed", "run-order", "project_alpha", at="2026-09-15T13:40:00Z", tool_call_digest="a" * 64, tool_status="started", model="claude-sonnet-5", **common),
        _receipt(118, "tool.observed", "run-order", "project_alpha", at="2026-09-15T13:41:00Z", tool_call_digest="a" * 64, tool_status="failed", **common),
        _receipt(119, "tool.observed", "run-order", "project_alpha", at="2026-09-15T13:42:00Z", tool_call_digest="b" * 64, tool_status="succeeded", workflow_identity="wf-b", **common),
        _receipt(120, "feedback.recorded", "run-order", "project_alpha", at="2026-09-15T13:50:00Z", feedback_id="fb-1", **common),
        _receipt(121, "feedback.recorded", "run-order", "project_alpha", at="2026-09-15T13:51:00Z", **common),
        _receipt(122, "review.recorded", "run-order", "project_alpha", at="2026-09-15T13:55:00Z", verdict="needs-changes", acceptance_basis="review-recorded", **common),
        _receipt(123, "result.produced", "run-order", "project_alpha", at="2026-09-15T13:56:00Z", commit="c" * 40, repair_of="run-two", **common),
        _receipt(124, "outcome.started", "run-late", "project_beta", at="2026-09-16T09:00:00.700Z", environment="work", **common),
        _receipt(125, "phase.changed", "run-late", "project_beta", at="2026-09-16T09:00:00.200Z", phase="implementation", event_id="2" * 32, **common),
        _receipt(126, "outcome.disposition", "run-late", "project_beta", at="2026-09-16T09:30:00Z", disposition="abandoned", **common),
    ]
    unowned = _receipt(127, "session.bound", "", "project_gamma", session=S4, at="2026-09-16T08:30:00Z", adopted=True)
    del unowned["outcome_id"]
    rows.append(unowned)
    path = base / "receipts" / "events.jsonl"
    with path.open("ab") as handle:
        handle.write(b"".join((json.dumps(row, separators=(",", ":")) + "\n").encode() for row in rows))


def build(base: Path, *, ordering: bool = False) -> tuple[Path, Path]:
    """Collect the fixture into ``base/state``; returns (project root, state root).

    ``ordering`` adds ``write_ordering_receipts`` to the fixture's receipts before collection.
    """
    import observatory

    project = project_root(base)
    settings = config(base)
    state = Path(str(settings["cache_root"]))
    state.mkdir(parents=True, exist_ok=True, mode=0o700)
    (state / observatory.SALT_NAME).write_text(SALT + "\n", encoding="ascii")
    (state / "publish-status.json").write_text(json.dumps({"status": "success", "last_success_at": "2026-09-16T11:50:00Z", "last_attempt_at": "2026-09-16T11:50:00Z"}), encoding="utf-8")
    write_sources(base)
    write_receipts(base)
    if ordering:
        write_ordering_receipts(base)
    with mock.patch.object(observatory, "utc_now", return_value=NOW):
        observatory.collect_observatory(settings, project, {}, NOW)
        observatory.finish_run(state, None, "success", "ok")
    return project, state


def views(project: Path, state: Path, scopes: dict[str, dict[str, object]] | None = None) -> dict[str, str]:
    """The consumer's printed bytes for each recorded scope, at the fixed clock."""
    import consumer

    return {name: json.dumps(consumer.consumer_view(project, state, scope, now=NOW), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
            for name, scope in (SCOPES if scopes is None else scopes).items()}


# The scopes recorded on the ordering store, ``build(base, ordering=True)``.
ORDERING_SCOPES = {name: SCOPES[name] for name in ("default", "sessions", "reporting")}


def public_outcome_rows(state: Path) -> str:
    """The collector's public and local outcome rows (``outcomes.public_rows``) as JSON bytes."""
    import outcomes

    connection = sqlite3.connect(f"file:{state / 'observatory.sqlite3'}?mode=ro", uri=True)
    connection.row_factory = sqlite3.Row
    try:
        return json.dumps(outcomes.public_rows(connection), sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    finally:
        connection.close()


# --- shared by the parity, rollup and read-path tests ---------------------------------------

STORE_NAME = "observatory.sqlite3"
EXPECTED = json.loads((Path(__file__).resolve().parent / "consumer_parity_expected.json").read_text(encoding="ascii"))


def printed(project: Path, state: Path, scope: dict[str, object]) -> tuple[str, str]:
    """The consumer's JSON bytes and its standard error for one scope."""
    import consumer

    error = io.StringIO()
    with contextlib.redirect_stderr(error):
        view = consumer.consumer_view(project, state, scope, now=NOW)
    return json.dumps(view, sort_keys=True, separators=(",", ":"), ensure_ascii=True), error.getvalue()


def compatibility_bytes(expected: str, observed: str) -> str:
    """Compare the original snapshot after projecting out the named OA14 additions."""
    def project(before, after):
        if isinstance(before, dict) and isinstance(after, dict):
            additions = {"performance", "performance_outcomes", "performance_attribution"}
            if {"from", "to", "code_revisions"}.issubset(before):
                additions.update(("verified_delivered", "incomplete", "failed", "repaired", "unknown"))
            if {"project_code", "sessions", "attribution", "basis"}.issubset(before):
                # AT13: a project row's additive filing keys.
                additions.update(("resolutions", "activity", "last_session_at", "derived_roots"))
            if before.get("contract") == "weekly-attention-account-v1":
                # AT14: the account's additive interaction section.
                additions.add("interaction")
                # Current advice is tested separately against owner outcomes, not legacy review evidence.
                after = {**after, **{key: before[key] for key in ("next_adjustment", "other_adjustments", "unavailable")
                                     if key in after}}
            return {key: project(before.get(key), value) for key, value in after.items()
                    if key in before or key not in additions}
        if isinstance(before, list) and isinstance(after, list) and len(before) == len(after):
            return [project(old, new) for old, new in zip(before, after)]
        return after

    return json.dumps(project(json.loads(expected), json.loads(observed)), sort_keys=True,
                      separators=(",", ":"), ensure_ascii=True)


def first_difference(left: object, right: object, path: str = "$") -> str | None:
    if type(left) is not type(right):
        return path
    if isinstance(left, dict):
        for key in sorted(set(left) | set(right)):
            if key not in left or key not in right:
                return f"{path}.{key}"
            found = first_difference(left[key], right[key], f"{path}.{key}")
            if found:
                return found
        return None
    if isinstance(left, list):
        for index, (a, b) in enumerate(zip(left, right)):
            found = first_difference(a, b, f"{path}[{index}]")
            if found:
                return found
        return None if len(left) == len(right) else f"{path}[{min(len(left), len(right))}]"
    return None if left == right else path


class FixtureStore(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)
        self.project, self.state = build(self.base)
        self.store = self.state / STORE_NAME

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def assertParity(self, name: str, text: str) -> None:
        expected = EXPECTED["scopes"][name]
        text = compatibility_bytes(expected, text)
        if text != expected:
            self.fail(f"{name}: first differing key path {first_difference(json.loads(expected), json.loads(text))}")

    def write(self, sql: str, params: tuple[object, ...] = ()) -> None:
        connection = sqlite3.connect(self.store)
        try:
            with connection:
                connection.execute("PRAGMA foreign_keys=ON")
                connection.execute(sql, params)
        finally:
            connection.close()


# --- Live collector state guard (AT09) -------------------------------------------------------------------------
# The real default state roots are fixed from this process's environment when the guard installs, so the guard
# works whether or not the caller isolated HOME. Three layers share one report: every ``Path.home()`` call in the
# modules below (each is a default-root resolution), the three resolver functions (their XDG_STATE_HOME and
# AGENT_TELEMETRY_STATE_DIR branches too), and an audit hook that blocks any open or write under a real root reached
# some other way. A violation raises at once, so nothing under the root is touched, and the test's last cleanup fails
# it by name if production code swallowed the error.

_STATE_ROOT_SOURCES = tuple(os.sep + os.path.join(*name.split("/")) for name in (
    "collect.py", "observatory.py", "stability.py", "tools/attention.py", "tools/consumer_profile.py"))
_STATE_ROOT_FUNCTIONS = (("observatory", "configured_state_root"), ("tools.attention", "default_state_root"),
                         ("tools.consumer_profile", "default_state_root"))
_AUDITED_EVENTS = frozenset({
    "open", "os.mkdir", "os.rename", "os.remove", "os.rmdir", "os.listdir", "os.scandir", "os.chmod", "os.chown",
    "os.utime", "os.truncate", "os.link", "os.symlink", "os.chdir", "shutil.copyfile", "shutil.copytree",
    "shutil.move", "shutil.rmtree", "sqlite3.connect"})
_TWO_PATH_EVENTS = frozenset({"os.rename", "os.link", "os.symlink", "shutil.copyfile", "shutil.copytree", "shutil.move"})
_TESTS_DIR = os.path.dirname(os.path.realpath(__file__))
_LIVE_ROOTS: set[str] = set()
_RUNNING: list[unittest.TestCase] = []
_VIOLATIONS: dict[str, list[str]] = {}
_AUDITING = threading.local()


class LiveStateRootError(AssertionError):
    """A test resolved or opened the collector's real default state root."""


def _normal(path: object) -> str:
    return os.path.realpath(os.path.abspath(os.path.expanduser(os.fsdecode(path))))  # type: ignore[arg-type]


def _default_roots() -> set[str]:
    """Every root the collector or its tools would use outside a test, from this process's environment."""
    homes = {os.path.expanduser("~")}
    with contextlib.suppress(ImportError, KeyError, OSError):
        import pwd

        homes.add(pwd.getpwuid(os.getuid()).pw_dir)  # the account's own home, even when HOME points elsewhere
    roots = {os.path.join(home, ".local", "state", "agent-telemetry") for home in homes if home and home != "~"}
    if os.environ.get("XDG_STATE_HOME"):
        roots.add(os.path.join(os.environ["XDG_STATE_HOME"], "agent-telemetry"))
    if os.environ.get("AGENT_TELEMETRY_STATE_DIR"):
        roots.add(os.environ["AGENT_TELEMETRY_STATE_DIR"])
    return {_normal(root) for root in roots}


def _live_entry(value: object) -> str | None:
    """The entry under a real root that ``value`` names, or None. File descriptors were checked when opened."""
    if not isinstance(value, (str, bytes, os.PathLike)):
        return None
    text = os.fsdecode(value)
    if text.startswith("file:"):
        text = text[5:].split("?", 1)[0]
    if text in ("", ":memory:"):
        return None
    path = _normal(text)
    for root in _LIVE_ROOTS:
        if path == root or path.startswith(root + os.sep):
            return os.path.relpath(path, root)
    return None


def _name_from_stack() -> str:
    """The innermost test, test class or test module on the stack; else the running test (another thread)."""
    frame = sys._getframe(2)
    while frame is not None:
        local = frame.f_locals
        owner = local.get("self", local.get("cls"))
        if isinstance(owner, unittest.TestCase):
            return owner.id()
        if isinstance(owner, type) and issubclass(owner, unittest.TestCase):
            return f"{owner.__module__}.{owner.__qualname__}"
        if frame.f_code.co_name == "<module>" and os.path.dirname(os.path.realpath(frame.f_code.co_filename)) == _TESTS_DIR:
            return str(frame.f_globals.get("__name__"))
        frame = frame.f_back
    return _RUNNING[-1].id() if _RUNNING else "a test outside any running test"


def _message(name: str, sites: list[str]) -> str:
    return (f"{name} resolved or opened the real default collector state root ({'; '.join(sites)}). Give the test an "
            "explicit temporary state root: cache_root in its config, --state-root, or AGENT_TELEMETRY_STATE_DIR.")


def _violation(site: str) -> None:
    name = _name_from_stack()
    _VIOLATIONS.setdefault(name, []).append(site)
    raise LiveStateRootError(_message(name, [site]))


def _guarded_home(cls: type[Path]) -> Path:
    home = _ORIGINAL_HOME.__func__(cls)
    caller = sys._getframe(1)
    filename = caller.f_code.co_filename
    if filename.endswith(_STATE_ROOT_SOURCES) and _normal(home / ".local" / "state" / "agent-telemetry") in _LIVE_ROOTS:
        source = next(name for name in _STATE_ROOT_SOURCES if filename.endswith(name)).lstrip(os.sep)
        _violation(f"{source.replace(os.sep, '/')}:{caller.f_lineno} {caller.f_code.co_name}")
    return home


def _guard_function(module_name: str, attribute: str) -> None:
    try:
        module = importlib.import_module(module_name)
    except ImportError:
        return
    original = getattr(module, attribute, None)
    if original is None or getattr(original, "live_state_guard", False):
        return

    @functools.wraps(original)
    def guarded(*args: object, **kwargs: object) -> Path:
        root = original(*args, **kwargs)
        if _normal(root) in _LIVE_ROOTS:
            _violation(f"{module_name}.{attribute}")
        return root

    guarded.live_state_guard = True  # type: ignore[attr-defined]
    setattr(module, attribute, guarded)


def _audit(event: str, args: tuple[object, ...]) -> None:
    if event not in _AUDITED_EVENTS or not _LIVE_ROOTS or getattr(_AUDITING, "busy", False):
        return
    _AUDITING.busy = True
    try:
        for value in args[:2] if event in _TWO_PATH_EVENTS else args[:1]:
            entry = _live_entry(value)
            if entry is not None:
                _violation(f"{event} {entry}")
    finally:
        _AUDITING.busy = False


def _report(test: unittest.TestCase) -> None:
    """Last cleanup of every test: fail it by name for a violation that production code swallowed."""
    name = test.id()
    sites = _VIOLATIONS.pop(name, [])
    for key in [key for key in _VIOLATIONS if name.startswith(key + ".")]:  # its class or module fixtures
        sites += [f"{site} in {key} fixtures" for site in _VIOLATIONS.pop(key)]
    if not sites:
        return
    result = getattr(getattr(test, "_outcome", None), "result", None)
    reported = [*getattr(result, "failures", ()), *getattr(result, "errors", ())]
    if any((case.test_case if isinstance(case, unittest.case._SubTest) else case) is test and LiveStateRootError.__name__ in text for case, text in reported):
        return
    raise LiveStateRootError(_message(name, sites))


def _guarded_run(self: unittest.TestCase, result: unittest.TestResult | None = None) -> unittest.TestResult | None:
    self.addCleanup(_report, self)  # registered first, so it runs after the test's own cleanups
    _RUNNING.append(self)
    try:
        return _ORIGINAL_RUN(self, result)
    finally:
        _RUNNING.pop()


_guarded_run.live_state_guard = True  # type: ignore[attr-defined]
_ORIGINAL_HOME = pathlib.Path.__dict__["home"]
_ORIGINAL_RUN = unittest.TestCase.run


@contextlib.contextmanager
def watched(root: Path):
    """Treat ``root`` as a real default state root for the guard's own tests."""
    added = _normal(root) not in _LIVE_ROOTS
    _LIVE_ROOTS.add(_normal(root))
    try:
        yield
    finally:
        if added:
            _LIVE_ROOTS.discard(_normal(root))


def install_live_state_guard() -> None:
    """Idempotent; the first import of this module installs it for the whole process."""
    if getattr(unittest.TestCase.run, "live_state_guard", False):
        return
    _LIVE_ROOTS.update(_default_roots())
    for module_name, attribute in _STATE_ROOT_FUNCTIONS:
        _guard_function(module_name, attribute)
    pathlib.Path.home = classmethod(_guarded_home)  # type: ignore[method-assign,assignment]
    unittest.TestCase.run = _guarded_run  # type: ignore[method-assign]
    sys.addaudithook(_audit)


install_live_state_guard()


class LiveStateGuardTests(unittest.TestCase):
    """The guard's own tests. Each case runs as an inner test against a temporary stand-in for the real root."""

    def inner(self, name: str, body, *, environment: dict[str, str] | None = None, watch: tuple[str, ...] = ()):
        """Run ``body(test, home)`` as test ``name`` with HOME at a watched stand-in root; returns (result, test, home)."""
        with tempfile.TemporaryDirectory() as temporary:
            home = Path(temporary) / "home"
            roots = [home / ".local" / "state" / "agent-telemetry", *(Path(temporary) / item for item in watch)]
            for root in roots:
                root.mkdir(parents=True)
                (root / "SENTINEL").write_text("live\n", encoding="utf-8")
            case = type(name, (unittest.TestCase,), {"test_leak": lambda test: body(test, home)})("test_leak")
            result = unittest.TestResult()
            values = {key: value for key, value in os.environ.items() if key not in {"XDG_STATE_HOME", "AGENT_TELEMETRY_STATE_DIR"}}
            values.update({"HOME": str(home)}, **{key: value.format(base=temporary) for key, value in (environment or {}).items()})
            with contextlib.ExitStack() as stack:
                stack.enter_context(mock.patch.dict(os.environ, values, clear=True))
                for root in roots:
                    stack.enter_context(watched(root))
                case.run(result)
            for root in roots:  # nothing created, nothing rewritten
                self.assertEqual([path.name for path in root.iterdir()], ["SENTINEL"])
                self.assertEqual((root / "SENTINEL").read_text(encoding="utf-8"), "live\n")
            for _case, text in result.failures:
                self.assertNotIn(temporary, text.splitlines()[-1])  # the message never echoes the root's path
        return result, case, home

    def assertFailsByName(self, result: unittest.TestResult, case: unittest.TestCase, site: str) -> None:
        self.assertEqual(result.errors, [])
        self.assertEqual(len(result.failures), 1, result.failures)
        failed, text = result.failures[0]
        self.assertIs(failed, case)
        self.assertIn(f"{case.id()} resolved or opened the real default collector state root", text)
        self.assertIn(site, text)

    def test_the_guard_watches_this_process_default_roots(self) -> None:
        self.assertIn(_normal(Path(os.path.expanduser("~")) / ".local" / "state" / "agent-telemetry"), _LIVE_ROOTS)
        self.assertTrue(getattr(unittest.TestCase.run, "live_state_guard", False))
        import observatory
        from tools import attention, consumer_profile

        for function in (observatory.configured_state_root, attention.default_state_root, consumer_profile.default_state_root):
            self.assertTrue(getattr(function, "live_state_guard", False), function.__name__)

    def test_each_python_resolution_of_the_default_root_fails_its_test_by_name(self) -> None:
        import collect
        import observatory
        import stability
        from tools import attention, consumer_profile

        def snapshot(test, home):
            sources = {name: {"enabled": False, "root": "<DISABLED>"} for name in collect.SOURCE_NAMES}
            collect.collect_snapshot({"default_timeout_seconds": 1, "sources": sources}, NOW)

        def collector_main(test, home):  # collect.main swallows the error and returns 2; the cleanup still fails the test
            settings = home.parent / "sources.json"
            settings.write_text(json.dumps({"sources": {}}), encoding="utf-8")
            with contextlib.redirect_stderr(io.StringIO()), contextlib.redirect_stdout(io.StringIO()):
                test.assertEqual(collect.main(["--config", str(settings), "--check"]), 2)

        def explicit_live_cache_root(test, home):
            observatory.configured_state_root({"cache_root": str(home / ".local" / "state" / "agent-telemetry")})

        def opened(test, home):
            with open(home / ".local" / "state" / "agent-telemetry" / "collect.lock", "a+", encoding="utf-8"):
                pass

        cases = [
            ("CollectSnapshot", snapshot, {}, (), "collect.py:", "collect_snapshot"),
            ("CollectMain", collector_main, {}, (), "collect.py:", " main"),
            ("ObservatoryRoot", lambda test, home: observatory.configured_state_root({}), {}, (), "observatory.py:", "configured_state_root"),
            ("ObservatoryLiveCacheRoot", explicit_live_cache_root, {}, (), "observatory.configured_state_root", ""),
            ("StabilityFreshness", lambda test, home: stability.main(["--fresh-within-minutes", "5"]), {}, (), "stability.py:", " main"),
            ("AttentionHome", lambda test, home: attention.default_state_root(), {}, (), "tools/attention.py:", "default_state_root"),
            ("AttentionXdg", lambda test, home: attention.default_state_root(), {"XDG_STATE_HOME": "{base}/xdg"}, ("xdg/agent-telemetry",),
             "tools.attention.default_state_root", ""),
            ("AttentionOverride", lambda test, home: attention.default_state_root(), {"AGENT_TELEMETRY_STATE_DIR": "{base}/override"}, ("override",),
             "tools.attention.default_state_root", ""),
            ("ConsumerProfileHome", lambda test, home: consumer_profile.default_state_root(), {}, (), "tools/consumer_profile.py:", "default_state_root"),
            ("ConsumerProfileXdg", lambda test, home: consumer_profile.default_state_root(), {"XDG_STATE_HOME": "{base}/xdg"}, ("xdg/agent-telemetry",),
             "tools.consumer_profile.default_state_root", ""),
            ("OpenUnderRoot", opened, {}, (), "open collect.lock", ""),
        ]
        for name, body, environment, watch, site, function in cases:
            with self.subTest(name):
                result, case, _home = self.inner(f"Leaky{name}Test", body, environment=environment, watch=watch)
                self.assertFailsByName(result, case, site)
                self.assertIn(function, result.failures[0][1])

    def test_a_swallowed_resolution_still_fails_the_test(self) -> None:
        import observatory

        def swallowed(test, home):
            with contextlib.suppress(Exception):
                observatory.configured_state_root({})

        result, case, _home = self.inner("SwallowedTest", swallowed)
        self.assertFailsByName(result, case, "observatory.py:")

    def test_a_resolution_in_class_setup_names_the_class(self) -> None:
        import observatory

        with tempfile.TemporaryDirectory() as temporary:
            home = Path(temporary)
            root = home / ".local" / "state" / "agent-telemetry"
            root.mkdir(parents=True)

            class FixtureLeakTest(unittest.TestCase):
                @classmethod
                def setUpClass(cls) -> None:
                    with contextlib.suppress(Exception):
                        observatory.configured_state_root({})

                def test_leak(self) -> None:
                    pass

            result = unittest.TestResult()
            with mock.patch.dict(os.environ, {"HOME": str(home)}), watched(root):
                unittest.TestSuite([FixtureLeakTest("test_leak")]).run(result)
            self.assertEqual(list(root.iterdir()), [])
        self.assertEqual(len(result.failures), 1, result.failures)
        fixture_class = f"{FixtureLeakTest.__module__}.{FixtureLeakTest.__qualname__}"
        self.assertIn(f"{fixture_class}.test_leak resolved or opened the real default", result.failures[0][1])
        self.assertIn("observatory.py:", result.failures[0][1])
        self.assertIn(f"configured_state_root in {fixture_class} fixtures", result.failures[0][1])

    def test_an_isolated_test_passes(self) -> None:
        import observatory
        from tools import attention

        def isolated(test, home):
            with tempfile.TemporaryDirectory() as other:
                test.assertEqual(observatory.configured_state_root({"cache_root": other}), Path(other))
                with mock.patch.dict(os.environ, {"AGENT_TELEMETRY_STATE_DIR": other}):
                    test.assertEqual(attention.default_state_root(), Path(other))
                with mock.patch.dict(os.environ, {"HOME": other}):
                    test.assertEqual(observatory.configured_state_root({}), Path(other) / ".local" / "state" / "agent-telemetry")
                test.assertEqual(Path.home(), home)  # a test's own Path.home() is not a state-root resolution

        result, _case, _home = self.inner("IsolatedTest", isolated)
        self.assertTrue(result.wasSuccessful(), result.failures + result.errors)
