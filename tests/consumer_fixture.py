"""A deterministic test-built store and fixture project root for consumer parity (TQ-R02).

Self-contained on purpose: it imports only the collector's long-standing entry points, so the
start commit's modules can build the same store and record the expected consumer bytes.
Every value is synthetic. The store holds managed sessions with one event duplicated across
two files, one event id under two session ids, one row without a day and one session that
spans days, plus forecast observations so forecasting reads the managed-session map too.
"""

from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import io
import json
import sqlite3
import tempfile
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
            if before.get("contract") == "weekly-attention-account-v1":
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
