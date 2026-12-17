#!/usr/bin/env python3
"""Restricted-tier turn and session signals from the configured provider roots.

The usage adapter keeps token classes per model call. This adapter keeps the
metadata around those calls that the transcripts already record: who or what
initiated a turn, which client and platform carried it, its model, effort and
call counts, when it started and ended, aborts, compactions, model switches and
fork/resume lineage. It reads the same configured roots and the files the usage
scan already knows, through a bounded incremental byte cursor.

Only enumerated metadata, counts and timestamps are stored. Prompt, response,
tool input/output, reasoning and file content are never read into a stored value;
the parser inspects only record types, flags and identifiers. Rows live only in
the restricted local store and never enter the public tier or a portfolio export.
Native session and turn identifiers are restricted attribution keys, as in the
usage tables. The tables are additive and created idempotently, so an earlier
collector can still open the store.
"""

from __future__ import annotations

import argparse
import collections
import datetime as dt
import hashlib
import json
import os
import re
import sqlite3
import sys
import time
from pathlib import Path
from typing import Any, Iterable

from execution_timing import instant

PARSER_VERSION = 4
DEFAULT_BUDGET_SECONDS = 45.0
MAX_OPEN_IDS = 4096
SAFE_VALUE_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:+/-]{0,63}$")
CLAUDE_TURN_ORIGINS = {
    "human": "human", "sdk": "sdk", "scheduled": "scheduled", "task_notification": "task_notification",
    "auto_continuation": "continuation",
}
CLAUDE_ORIGIN_KINDS = {"human": "human", "task-notification": "task_notification", "scheduled": "scheduled"}
# promptSource "sdk" is a delivery path (the desktop app sends typed prompts
# through the SDK), so it never decides origin on its own.
CLAUDE_PROMPT_SOURCES = {"typed": "human", "queued": "human", "system": "system"}
CLAUDE_SDK_ENTRYPOINTS = {"sdk-cli", "sdk-py", "sdk-ts"}
CODEX_AUTOMATION_ORIGINATORS = {"codex_exec"}
CODEX_INTERACTIVE_ORIGINATORS = {"Codex Desktop", "codex_cli_rs", "codex_vscode", "codex_work_desktop"}
CODEX_OA_ORIGINATORS = {"obsidian-agent", "obsidian-agent-bridge"}
CODEX_TERMINAL_ORIGINATORS = {"codex_cli_rs"}
# Codex Desktop and the terminal client record what started each turn on task_started
# (turn_attribution.turn_trigger). Read after the subagent, OA originator and exec rules.
# "user" is the terminal client's own trigger and reads human only there.
CODEX_TRIGGER_ORIGINS = {
    "composer": "human", "remote_ios": "human", "queue": "human",
    "automation_heartbeat_scheduled": "scheduled", "resume_interrupted_task": "continuation",
    "app_tool_send_message": "automated", "app_tool_create_thread": "automated",
}
# Claude writes one of these as the whole content of a user record when a person stops a turn.
# Compared only for exact equality; no other text is searched, stored or logged.
CLAUDE_STOP_MARKERS = frozenset({"[Request interrupted by user]", "[Request interrupted by user for tool use]"})
# Tools whose only purpose is to ask the person a question. Counted by name; tool input is never read.
QUESTION_TOOLS = frozenset({"AskUserQuestion", "ExitPlanMode", "request_user_input", "request_user_input_async"})
# Additive signal_turns columns (parser version 4), added to an older store in place.
ADDED_TURN_COLUMNS = (("client_trigger", "TEXT"), ("agent_questions", "INTEGER NOT NULL DEFAULT 0"))

RELEVANT = {
    "anthropic": re.compile(rb'"type":\s*"(?:user|assistant|system|pr-link|fork-context-ref|derived-from)"'),
    "openai": re.compile(
        rb'"type":\s*"(?:session_meta|turn_context|compacted|token_usage_record|task_started|user_message|token_count|'
        rb'task_complete|turn_aborted|function_call|custom_tool_call|local_shell_call|web_search_call)"'
    ),
}

SCHEMA = """
CREATE TABLE IF NOT EXISTS signal_files (
  file_id TEXT PRIMARY KEY,
  root_id TEXT NOT NULL,
  vendor TEXT NOT NULL,
  host_os TEXT NOT NULL,
  size_bytes INTEGER NOT NULL,
  mtime_ns INTEGER NOT NULL,
  cursor_offset INTEGER NOT NULL,
  cursor_tail_sha256 TEXT,
  parser_version INTEGER NOT NULL,
  state_json TEXT NOT NULL,
  status TEXT NOT NULL,
  scanned_at TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS signal_turns (
  file_id TEXT NOT NULL,
  turn_key TEXT NOT NULL,
  vendor TEXT NOT NULL,
  session_id TEXT NOT NULL,
  native_turn_id TEXT,
  root_turn_id TEXT,
  parent_turn_id TEXT,
  started_at TEXT,
  ended_at TEXT,
  origin TEXT NOT NULL,
  origin_source TEXT NOT NULL,
  client TEXT,
  client_platform TEXT,
  sidechain INTEGER NOT NULL DEFAULT 0,
  model TEXT,
  models_json TEXT NOT NULL DEFAULT '[]',
  requested_model TEXT,
  effort TEXT,
  model_calls INTEGER NOT NULL DEFAULT 0,
  tool_calls INTEGER NOT NULL DEFAULT 0,
  api_errors INTEGER NOT NULL DEFAULT 0,
  user_messages INTEGER NOT NULL DEFAULT 0,
  aborted INTEGER NOT NULL DEFAULT 0,
  abort_reason TEXT,
  duration_ms INTEGER,
  duration_source TEXT,
  ttft_ms INTEGER,
  client_trigger TEXT,
  agent_questions INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(file_id, turn_key)
);
CREATE INDEX IF NOT EXISTS signal_turns_key ON signal_turns(vendor, turn_key);
CREATE INDEX IF NOT EXISTS signal_turns_session ON signal_turns(session_id);
CREATE INDEX IF NOT EXISTS signal_turns_started ON signal_turns(started_at);
CREATE TABLE IF NOT EXISTS signal_sessions (
  file_id TEXT PRIMARY KEY,
  vendor TEXT NOT NULL,
  session_id TEXT NOT NULL,
  client TEXT,
  client_version TEXT,
  source_kind TEXT,
  lineage_kind TEXT NOT NULL DEFAULT 'none',
  parent_session_id TEXT,
  first_at TEXT,
  last_at TEXT,
  turns INTEGER NOT NULL DEFAULT 0,
  model_switches INTEGER NOT NULL DEFAULT 0,
  models_json TEXT NOT NULL DEFAULT '[]',
  compactions_auto INTEGER NOT NULL DEFAULT 0,
  compactions_manual INTEGER NOT NULL DEFAULT 0,
  compactions_unknown INTEGER NOT NULL DEFAULT 0,
  compaction_pre_tokens INTEGER NOT NULL DEFAULT 0,
  compaction_post_tokens INTEGER NOT NULL DEFAULT 0,
  pr_links INTEGER NOT NULL DEFAULT 0,
  aborted_turns INTEGER NOT NULL DEFAULT 0
);
CREATE INDEX IF NOT EXISTS signal_sessions_session ON signal_sessions(session_id);
CREATE TABLE IF NOT EXISTS signal_timing_turns (
  file_id TEXT NOT NULL,
  turn_key TEXT NOT NULL,
  boundary TEXT NOT NULL CHECK (boundary IN ('start','end')),
  at TEXT NOT NULL,
  state TEXT NOT NULL,
  PRIMARY KEY(file_id, turn_key, boundary, at, state)
) WITHOUT ROWID;
"""

TURN_COLUMNS = (
    "file_id", "turn_key", "vendor", "session_id", "native_turn_id", "root_turn_id", "parent_turn_id",
    "started_at", "ended_at", "origin", "origin_source", "client", "client_platform", "sidechain", "model",
    "models_json", "requested_model", "effort", "model_calls", "tool_calls", "api_errors", "user_messages",
    "aborted", "abort_reason", "duration_ms", "duration_source", "ttft_ms", "client_trigger", "agent_questions",
)
SESSION_COLUMNS = (
    "file_id", "vendor", "session_id", "client", "client_version", "source_kind", "lineage_kind",
    "parent_session_id", "first_at", "last_at", "turns", "model_switches", "models_json", "compactions_auto",
    "compactions_manual", "compactions_unknown", "compaction_pre_tokens", "compaction_post_tokens", "pr_links",
    "aborted_turns",
)


def ensure_schema(connection: sqlite3.Connection) -> None:
    connection.executescript(SCHEMA)
    present = {str(row[1]) for row in connection.execute("PRAGMA table_info(signal_turns)")}
    for name, declaration in ADDED_TURN_COLUMNS:
        if name not in present:
            connection.execute(f"ALTER TABLE signal_turns ADD COLUMN {name} {declaration}")


def safe_value(value: Any) -> str | None:
    """Return a short enumerated identifier, or None; never free text."""
    if isinstance(value, bool) or value is None:
        return None
    text = str(value)
    if not SAFE_VALUE_RE.fullmatch(text):
        return "other"
    return text


def safe_id(value: Any) -> str | None:
    """Native identifiers (UUID-like) are restricted attribution keys."""
    if not isinstance(value, str) or not 0 < len(value) <= 128:
        return None
    return value if re.fullmatch(r"[A-Za-z0-9_.:-]+", value) else None


def parse_ts(value: Any) -> dt.datetime | None:
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        seconds = float(value) / 1000.0 if value > 10_000_000_000 else float(value)
        try:
            return dt.datetime.fromtimestamp(seconds, dt.timezone.utc)
        except (OverflowError, OSError, ValueError):
            return None
    if not isinstance(value, str) or not value:
        return None
    try:
        parsed = dt.datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def iso(value: dt.datetime | None) -> str | None:
    return value.isoformat().replace("+00:00", "Z") if value else None


def _codex_timing_boundary(record, payload, field):
    value = payload.get(field)
    if value is None:
        return instant(record.get("timestamp"))
    return instant(value) if isinstance(value, str) else parse_ts(value)


def int_or_none(value: Any) -> int | None:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        return None
    number = int(value)
    return number if number >= 0 else None


def turn_key(vendor: str, identity: str) -> str:
    return hashlib.sha256(f"{vendor}\x00turn\x00{identity}".encode()).hexdigest()


def tail_fingerprint(handle: Any, offset: int) -> str | None:
    if offset <= 0:
        return None
    start = max(0, offset - 4096)
    handle.seek(start)
    return hashlib.sha256(handle.read(offset - start)).hexdigest()


def new_session_state(vendor: str) -> dict[str, Any]:
    return {
        "vendor": vendor, "session_id": None, "client": None, "client_version": None, "source_kind": None,
        "lineage_kind": "none", "parent_session_id": None, "first_at": None, "last_at": None,
        "model_switches": 0, "models": [], "last_model": None, "compactions_auto": 0,
        "compactions_manual": 0, "compactions_unknown": 0, "compaction_pre_tokens": 0,
        "compaction_post_tokens": 0, "pr_links": 0, "entrypoints": {}, "open": {}, "turn_index": 0,
        "originator": None,
    }


def _note_time(session: dict[str, Any], when: dt.datetime | None) -> None:
    if when is not None:
        first = parse_ts(session.get("first_at"))
        last = parse_ts(session.get("last_at"))
        session["first_at"] = iso(min(first or when, when))
        session["last_at"] = iso(max(last or when, when))


def _note_model(session: dict[str, Any], model: str | None, *, sidechain: bool) -> None:
    if not model or model == "<synthetic>":
        return
    if model not in session["models"]:
        session["models"].append(model)
    if sidechain:
        return
    if session.get("last_model") and session["last_model"] != model:
        session["model_switches"] += 1
    session["last_model"] = model


def _new_turn(identity: str, vendor: str, when: dt.datetime | None, **fields: Any) -> dict[str, Any]:
    turn = {
        "turn_key": turn_key(vendor, identity), "native_turn_id": None, "root_turn_id": None,
        "parent_turn_id": None, "started_at": iso(when), "ended_at": None, "origin": "unknown",
        "origin_source": "none", "client": None, "client_platform": None, "sidechain": 0, "model": None,
        "models": [], "requested_model": None, "effort": None, "model_calls": 0, "tool_calls": 0,
        "api_errors": 0, "user_messages": 0, "aborted": 0, "abort_reason": None, "duration_ms": None,
        "duration_source": None, "ttft_ms": None, "client_trigger": None, "agent_questions": 0,
        "message_ids": [], "tool_ids": [], "dirty": True,
    }
    turn.update(fields)
    return turn


def _bounded_append(values: list[str], item: str) -> bool:
    if item in values:
        return False
    values.append(item)
    if len(values) > MAX_OPEN_IDS:
        del values[: len(values) - MAX_OPEN_IDS]
    return True


def _claude_is_prompt(record: dict[str, Any]) -> bool:
    if "toolUseResult" in record or "sourceToolAssistantUUID" in record or "sourceToolUseID" in record:
        return False
    if record.get("isMeta") or record.get("isCompactSummary") or record.get("isVisibleInTranscriptOnly"):
        return False
    message = record.get("message") if isinstance(record.get("message"), dict) else {}
    content = message.get("content")
    if isinstance(content, str):
        return True
    if isinstance(content, list):
        kinds = {block.get("type") for block in content if isinstance(block, dict)}
        return "tool_result" not in kinds and bool(kinds & {"text", "image", "document"})
    return False


def _claude_is_stop(record: dict[str, Any]) -> bool:
    """A person stopped the open turn: interruptedByCancel, or content that is exactly one fixed marker."""
    if record.get("interruptedByCancel") is True:
        return True
    message = record.get("message") if isinstance(record.get("message"), dict) else {}
    content = message.get("content")
    if isinstance(content, str):
        return content in CLAUDE_STOP_MARKERS
    if isinstance(content, list) and len(content) == 1 and isinstance(content[0], dict) and content[0].get("type") == "text":
        text = content[0].get("text")
        return isinstance(text, str) and text in CLAUDE_STOP_MARKERS
    return False


def _claude_origin(record: dict[str, Any]) -> tuple[str, str]:
    # A sidechain prompt is written by the parent agent, whatever else it says.
    if record.get("isSidechain") is True:
        return "subagent", "isSidechain"
    origin = record.get("turnOrigin")
    if isinstance(origin, str) and origin:
        return CLAUDE_TURN_ORIGINS.get(origin, "other"), "turnOrigin"
    kind = record.get("origin").get("kind") if isinstance(record.get("origin"), dict) else None
    if isinstance(kind, str) and kind:
        return CLAUDE_ORIGIN_KINDS.get(kind, "other"), "origin.kind"
    source = record.get("promptSource")
    if source in CLAUDE_PROMPT_SOURCES:
        return CLAUDE_PROMPT_SOURCES[str(source)], "promptSource"
    entrypoint = record.get("entrypoint")
    if entrypoint in CLAUDE_SDK_ENTRYPOINTS:
        return "sdk", "entrypoint"
    if isinstance(entrypoint, str) and entrypoint:
        return "interactive_unattributed", "entrypoint"
    return "unknown", "none"


def _claude_chain(record: dict[str, Any]) -> str:
    agent = safe_id(record.get("agentId")) or ""
    return ("side:" + agent) if record.get("isSidechain") is True else "main"


def apply_claude(record: dict[str, Any], session: dict[str, Any], changed: dict[str, dict[str, Any]], offset: int) -> None:
    kind = record.get("type")
    when = parse_ts(record.get("timestamp"))
    if isinstance(record.get("sessionId"), str) and not session.get("session_id"):
        session["session_id"] = safe_id(record.get("sessionId"))
    entrypoint = safe_value(record.get("entrypoint"))
    if entrypoint and kind in {"user", "assistant"}:
        session["entrypoints"][entrypoint] = session["entrypoints"].get(entrypoint, 0) + 1
    version = record.get("version")
    if isinstance(version, str) and re.fullmatch(r"[0-9][0-9A-Za-z.+-]{0,31}", version):
        session["client_version"] = version
    if kind in {"user", "assistant", "system", "attachment"}:
        _note_time(session, when)
    open_turns: dict[str, Any] = session["open"]
    if kind == "user" and _claude_is_stop(record):
        # A stop marks the open turn on its own chain; it never opens a turn.
        stopped = open_turns.get(_claude_chain(record))
        if stopped is not None:
            stopped["aborted"], stopped["abort_reason"] = 1, "interrupted"
            changed[stopped["turn_key"]] = stopped
        return
    if kind == "user" and _claude_is_prompt(record):
        identity = safe_id(record.get("uuid")) or safe_id(record.get("promptId")) or f"offset:{session.get('session_id')}:{offset}"
        chain = _claude_chain(record)
        previous = open_turns.pop(chain, None)
        if previous is not None:
            changed[previous["turn_key"]] = previous
        origin, origin_source = _claude_origin(record)
        turn = _new_turn(
            identity, "anthropic", when, origin=origin, origin_source=origin_source,
            client=entrypoint, client_platform=safe_value(record.get("clientPlatform")),
            sidechain=int(record.get("isSidechain") is True), native_turn_id=safe_id(record.get("promptId")),
        )
        turn["user_messages"] = 1
        open_turns[chain] = turn
        session["turn_index"] += 1
        changed[turn["turn_key"]] = turn
        return
    if kind == "assistant":
        message = record.get("message") if isinstance(record.get("message"), dict) else {}
        model = safe_value(message.get("model"))
        sidechain = record.get("isSidechain") is True
        _note_model(session, model if model != "other" else None, sidechain=sidechain)
        turn = open_turns.get(_claude_chain(record))
        if turn is None:
            return
        message_id = safe_id(message.get("id")) or safe_id(record.get("requestId"))
        if message_id and _bounded_append(turn["message_ids"], message_id):
            turn["model_calls"] += 1
        if model and model != "<synthetic>" and model not in turn["models"]:
            turn["models"].append(model)
            turn["model"] = turn["model"] or model
        turn["requested_model"] = safe_value(record.get("requestedModel")) or turn["requested_model"]
        turn["effort"] = safe_value(record.get("perTurnEffort") or record.get("effort")) or turn["effort"]
        content = message.get("content")
        if isinstance(content, list):
            for block in content:
                if isinstance(block, dict) and block.get("type") in {"tool_use", "server_tool_use"}:
                    tool_id = safe_id(block.get("id")) or f"{message_id}:{len(turn['tool_ids'])}"
                    if _bounded_append(turn["tool_ids"], tool_id):
                        turn["tool_calls"] += 1
                        if block.get("name") in QUESTION_TOOLS:
                            turn["agent_questions"] = turn.get("agent_questions", 0) + 1
        if record.get("isApiErrorMessage") is True:
            turn["api_errors"] += 1
        text = iso(when)
        if text and (turn["ended_at"] is None or text > turn["ended_at"]):
            turn["ended_at"] = text
            started = parse_ts(turn["started_at"])
            if started and when and when >= started:
                turn["duration_ms"] = int((when - started).total_seconds() * 1000)
                turn["duration_source"] = "derived_last_model_response"
        turn["dirty"] = True
        changed[turn["turn_key"]] = turn
        return
    if kind == "system" and record.get("subtype") == "compact_boundary":
        metadata = record.get("compactMetadata") if isinstance(record.get("compactMetadata"), dict) else {}
        trigger = metadata.get("trigger")
        key = "compactions_auto" if trigger == "auto" else "compactions_manual" if trigger == "manual" else "compactions_unknown"
        session[key] += 1
        session["compaction_pre_tokens"] += int_or_none(metadata.get("preTokens")) or 0
        session["compaction_post_tokens"] += int_or_none(metadata.get("postTokens")) or 0
        return
    if kind == "pr-link":
        session["pr_links"] += 1
        return
    if kind == "fork-context-ref":
        parent = safe_id(record.get("parentSessionId"))
        if parent and parent != session.get("session_id"):
            session["lineage_kind"], session["parent_session_id"] = "fork", parent
        return
    if kind == "derived-from":
        sessions = record.get("sessions") if isinstance(record.get("sessions"), list) else []
        parents = [safe_id(item.get("sessionId") if isinstance(item, dict) else item) for item in sessions]
        parents = [item for item in parents if item and item != session.get("session_id")]
        if parents and session["lineage_kind"] == "none":
            session["lineage_kind"], session["parent_session_id"] = "derived", parents[0]


def _codex_origin(session: dict[str, Any], turn: dict[str, Any]) -> tuple[str, str]:
    if session.get("source_kind") == "subagent" or turn.get("parent_turn_id"):
        return "subagent", "session_source" if session.get("source_kind") == "subagent" else "turn_attribution"
    originator = session.get("originator")
    if originator in CODEX_OA_ORIGINATORS:
        return "oa_managed", "originator"
    if originator in CODEX_AUTOMATION_ORIGINATORS or session.get("source_kind") == "exec":
        return "automated", "originator" if originator in CODEX_AUTOMATION_ORIGINATORS else "session_source"
    trigger = turn.get("client_trigger")
    if trigger:
        if trigger == "user":
            return ("human" if originator in CODEX_TERMINAL_ORIGINATORS else "other"), "turn_trigger"
        return CODEX_TRIGGER_ORIGINS.get(str(trigger), "other"), "turn_trigger"
    if originator in CODEX_INTERACTIVE_ORIGINATORS:
        if turn.get("user_messages"):
            return "human", "originator_user_message"
        return "continuation", "originator_no_user_message"
    return "unknown", "none"


RECENT_TURNS = 8


def _codex_turn(session: dict[str, Any], changed: dict[str, dict[str, Any]], identity: str | None, when: dt.datetime | None) -> dict[str, Any]:
    open_turns: dict[str, Any] = session["open"]
    current = open_turns.get("current")
    if identity and current is not None and current.get("native_turn_id") == identity:
        return current
    if identity is None and current is not None:
        return current
    recent: list[dict[str, Any]] = session.setdefault("recent", [])
    if identity:
        # A late event (a completion or usage record) for a turn that already
        # closed updates that turn in place instead of starting a blank one.
        for turn in recent:
            if turn.get("native_turn_id") == identity:
                changed[turn["turn_key"]] = turn
                return turn
    if current is not None:
        changed[current["turn_key"]] = current
        recent.append(current)
        del recent[: max(0, len(recent) - RECENT_TURNS)]
    key = identity or f"implicit:{session.get('session_id')}:{session['turn_index']}"
    turn = _new_turn(key, "openai", when, native_turn_id=identity)
    open_turns["current"] = turn
    session["turn_index"] += 1
    changed[turn["turn_key"]] = turn
    return turn


def apply_codex(record: dict[str, Any], session: dict[str, Any], changed: dict[str, dict[str, Any]], offset: int,
                boundaries: set[tuple[str, str, str, str]] | None = None) -> None:
    kind = record.get("type")
    payload = record.get("payload") if isinstance(record.get("payload"), dict) else {}
    when = parse_ts(record.get("timestamp"))
    _note_time(session, when)
    if kind == "session_meta":
        if session.get("session_id") is None:
            session["session_id"] = safe_id(payload.get("id"))
        originator = payload.get("originator")
        session["originator"] = originator if isinstance(originator, str) and len(originator) <= 64 else None
        session["client"] = safe_value(originator.replace(" ", "_")) if isinstance(originator, str) else None
        version = payload.get("cli_version")
        if isinstance(version, str) and re.fullmatch(r"[0-9][0-9A-Za-z.+-]{0,31}", version):
            session["client_version"] = version
        source = payload.get("source")
        session["source_kind"] = "subagent" if isinstance(source, dict) and "subagent" in source else safe_value(source)
        if payload.get("thread_source") == "subagent":
            session["source_kind"] = "subagent"
        fork = safe_id(payload.get("forked_from_id"))
        parent = safe_id(payload.get("parent_thread_id"))
        if fork or parent:
            session["lineage_kind"] = "subagent" if session["source_kind"] == "subagent" else "fork"
            session["parent_session_id"] = parent or fork
        return
    if kind == "turn_context":
        turn = _codex_turn(session, changed, safe_id(payload.get("turn_id")), when)
        model = safe_value(payload.get("model"))
        _note_model(session, model, sidechain=False)
        if model and model not in turn["models"]:
            turn["models"].append(model)
            turn["model"] = turn["model"] or model
        turn["effort"] = safe_value(payload.get("effort")) or turn["effort"]
        turn["root_turn_id"] = safe_id(payload.get("root_turn_id")) or turn["root_turn_id"]
        changed[turn["turn_key"]] = turn
        return
    if kind == "compacted":
        # Rollouts record the compaction window, not whether it was automatic.
        session["compactions_unknown"] += 1
        return
    if kind == "event_msg":
        event = payload.get("type")
        if event == "task_started":
            identity = safe_id(payload.get("turn_id"))
            turn = _codex_turn(session, changed, identity, when)
            started = parse_ts(payload.get("started_at")) or when
            if boundaries is not None and identity:
                exact_start = _codex_timing_boundary(record, payload, "started_at")
                if exact_start is not None:
                    boundaries.add((turn["turn_key"], "start", iso(exact_start), ""))
            turn["started_at"] = iso(started) or turn["started_at"]
            turn["root_turn_id"] = safe_id(payload.get("root_turn_id")) or turn["root_turn_id"]
            attribution = payload.get("turn_attribution") if isinstance(payload.get("turn_attribution"), dict) else {}
            turn["parent_turn_id"] = safe_id(attribution.get("parent_turn_id"))
            turn["client_trigger"] = safe_value(attribution.get("turn_trigger")) or turn.get("client_trigger")
            changed[turn["turn_key"]] = turn
        elif event == "user_message":
            turn = _codex_turn(session, changed, None, when)
            turn["user_messages"] += 1
            changed[turn["turn_key"]] = turn
        elif event == "token_count":
            turn = session["open"].get("current")
            info = payload.get("info") if isinstance(payload.get("info"), dict) else {}
            total = info.get("total_token_usage") if isinstance(info.get("total_token_usage"), dict) else {}
            value = int_or_none(total.get("total_tokens"))
            if turn is not None and value is not None and value != session.get("last_counter"):
                turn["counter_calls"] = turn.get("counter_calls", 0) + 1
                changed[turn["turn_key"]] = turn
            if value is not None:
                session["last_counter"] = value
        elif event in {"task_complete", "turn_aborted"}:
            identity = safe_id(payload.get("turn_id"))
            turn = _codex_turn(session, changed, identity, when)
            finished = parse_ts(payload.get("completed_at")) or when
            if boundaries is not None and identity:
                exact_end = _codex_timing_boundary(record, payload, "completed_at")
                if exact_end is not None:
                    state = "aborted" if event == "turn_aborted" else "succeeded"
                    boundaries.add((turn["turn_key"], "end", iso(exact_end), state))
            turn["ended_at"] = iso(finished) or turn["ended_at"]
            duration = int_or_none(payload.get("duration_ms"))
            if duration is not None:
                turn["duration_ms"], turn["duration_source"] = duration, "provider_duration_ms"
            turn["ttft_ms"] = int_or_none(payload.get("time_to_first_token_ms"))
            if event == "turn_aborted":
                turn["aborted"] = 1
                turn["abort_reason"] = safe_value(payload.get("reason"))
            changed[turn["turn_key"]] = turn
        return
    if kind == "token_usage_record":
        turn = _codex_turn(session, changed, safe_id(payload.get("turn_id")), when)
        response = safe_id(payload.get("response_id"))
        if response and _bounded_append(turn["message_ids"], response):
            turn["record_calls"] = turn.get("record_calls", 0) + 1
        changed[turn["turn_key"]] = turn
        return
    if kind == "response_item" and payload.get("type") in {"function_call", "custom_tool_call", "local_shell_call", "web_search_call"}:
        turn = session["open"].get("current")
        if turn is None:
            return
        call = safe_id(payload.get("call_id")) or safe_id(payload.get("id")) or f"offset:{offset}"
        if _bounded_append(turn["tool_ids"], call):
            turn["tool_calls"] += 1
            if payload.get("name") in QUESTION_TOOLS:
                turn["agent_questions"] = turn.get("agent_questions", 0) + 1
            changed[turn["turn_key"]] = turn


def _finish_turn(session: dict[str, Any], turn: dict[str, Any]) -> None:
    if session["vendor"] == "openai":
        turn["origin"], turn["origin_source"] = _codex_origin(session, turn)
        turn["client"] = session.get("client")
        # Per-response usage records are exact; counter changes are the fallback
        # for rollouts that predate them. Never add the two.
        turn["model_calls"] = turn.get("record_calls") or turn.get("counter_calls") or 0


def _turn_row(file_id: str, session: dict[str, Any], turn: dict[str, Any]) -> tuple[Any, ...]:
    _finish_turn(session, turn)
    values = {
        "file_id": file_id, "vendor": session["vendor"], "session_id": session.get("session_id") or f"file-{file_id}",
        "models_json": json.dumps(turn["models"][:16]), **turn, "agent_questions": int(turn.get("agent_questions") or 0),
    }
    return tuple(values.get(column) for column in TURN_COLUMNS)


def _session_row(file_id: str, session: dict[str, Any], turns: int, aborted: int) -> tuple[Any, ...]:
    entrypoints = session.get("entrypoints") or {}
    client = session.get("client")
    if session["vendor"] == "anthropic" and entrypoints:
        client = max(sorted(entrypoints), key=lambda name: entrypoints[name])
    values = {
        **session, "file_id": file_id, "session_id": session.get("session_id") or f"file-{file_id}",
        "client": client, "turns": turns, "models_json": json.dumps(session["models"][:32]), "aborted_turns": aborted,
    }
    return tuple(values.get(column) for column in SESSION_COLUMNS)


def _compact_state(session: dict[str, Any]) -> dict[str, Any]:
    state = dict(session)
    state["open"] = {
        name: {key: value for key, value in turn.items() if key != "dirty"}
        for name, turn in session["open"].items()
    }
    state["recent"] = [
        {key: (value[-64:] if key in {"message_ids", "tool_ids"} else value) for key, value in turn.items() if key != "dirty"}
        for turn in session.get("recent", [])
    ]
    return state


def scan_file(
    connection: sqlite3.Connection,
    *,
    file_id: str,
    root_id: str,
    vendor: str,
    host_os: str,
    path: Path,
    deadline: float,
    observed_at: str,
    expected: tuple[int, int] | None = None,
) -> str:
    """Advance one file's cursor; return its status. Rows commit with the cursor."""
    prior = connection.execute(
        "SELECT size_bytes,mtime_ns,cursor_offset,cursor_tail_sha256,parser_version,state_json,status FROM signal_files WHERE file_id=?",
        (file_id,),
    ).fetchone()
    try:
        stat = path.stat()
    except OSError:
        # The provider pruned this transcript. Keep any rows, and record the
        # usage scan's last-known size/mtime so the file stops being a candidate
        # until that scan sees it change. The status keeps a later reappearance
        # from being mistaken for an up-to-date cursor.
        size, mtime = expected if expected is not None else (-1, -1)
        if prior is not None:
            connection.execute("UPDATE signal_files SET size_bytes=?,mtime_ns=?,status='source_missing',scanned_at=? WHERE file_id=?",
                               (size, mtime, observed_at, file_id))
        else:
            connection.execute(
                """INSERT INTO signal_files(file_id,root_id,vendor,host_os,size_bytes,mtime_ns,cursor_offset,cursor_tail_sha256,
                   parser_version,state_json,status,scanned_at) VALUES(?,?,?,?,?,?,0,NULL,?,'{}','source_missing',?)""",
                (file_id, root_id, vendor, host_os, size, mtime, PARSER_VERSION, observed_at),
            )
        return "source_missing"
    if (prior is not None and prior[0] == stat.st_size and prior[1] == stat.st_mtime_ns and prior[4] == PARSER_VERSION
            and prior[6] != "source_missing"):
        return "unchanged"
    reset = prior is None or prior[4] != PARSER_VERSION or stat.st_size < int(prior[2])
    session = new_session_state(vendor)
    start = 0
    with path.open("rb") as handle:
        if not reset:
            if tail_fingerprint(handle, int(prior[2])) != prior[3]:
                reset = True
            else:
                try:
                    loaded = json.loads(prior[5])
                    session = loaded if isinstance(loaded, dict) and loaded.get("vendor") == vendor else session
                    start = int(prior[2])
                except (json.JSONDecodeError, TypeError, ValueError):
                    reset = True
        if reset:
            session, start = new_session_state(vendor), 0
        changed: dict[str, dict[str, Any]] = {}
        boundaries: set[tuple[str, str, str, str]] = set()
        relevant = RELEVANT[vendor]
        handle.seek(start)
        offset = start
        status = "ok"
        lines = 0
        while True:
            line_start = handle.tell()
            line = handle.readline()
            if not line:
                break
            if not line.endswith(b"\n"):
                status = "partial_line"
                break
            offset = handle.tell()
            lines += 1
            record = None
            if relevant.search(line):
                try:
                    record = json.loads(line)
                except (json.JSONDecodeError, UnicodeDecodeError):
                    record = None
            if isinstance(record, dict):
                if vendor == "anthropic":
                    apply_claude(record, session, changed, line_start)
                else:
                    apply_codex(record, session, changed, line_start, boundaries)
            if lines % 2000 == 0 and time.monotonic() > deadline:
                status = "budget"
                break
        tail = tail_fingerprint(handle, offset)
    for turn in session["open"].values():
        changed[turn["turn_key"]] = turn
    if reset:
        connection.execute("DELETE FROM signal_turns WHERE file_id=?", (file_id,))
        connection.execute("DELETE FROM signal_timing_turns WHERE file_id=?", (file_id,))
    rows = [_turn_row(file_id, session, turn) for turn in changed.values()]
    if rows:
        connection.executemany(
            f"INSERT OR REPLACE INTO signal_turns({','.join(TURN_COLUMNS)}) VALUES({','.join('?' for _ in TURN_COLUMNS)})", rows
        )
    if boundaries:
        connection.executemany(
            "INSERT OR IGNORE INTO signal_timing_turns VALUES(?,?,?,?,?)",
            ((file_id, *boundary) for boundary in boundaries),
        )
    counts = connection.execute(
        "SELECT count(*), coalesce(sum(aborted),0) FROM signal_turns WHERE file_id=?", (file_id,)
    ).fetchone()
    connection.execute(
        f"INSERT OR REPLACE INTO signal_sessions({','.join(SESSION_COLUMNS)}) VALUES({','.join('?' for _ in SESSION_COLUMNS)})",
        _session_row(file_id, session, int(counts[0]), int(counts[1])),
    )
    # Closed turns are final once written; only open turns stay in parser state.
    for turn in session["open"].values():
        turn["message_ids"] = turn["message_ids"][-MAX_OPEN_IDS:]
        turn["tool_ids"] = turn["tool_ids"][-MAX_OPEN_IDS:]
    connection.execute(
        """INSERT OR REPLACE INTO signal_files(file_id,root_id,vendor,host_os,size_bytes,mtime_ns,cursor_offset,
           cursor_tail_sha256,parser_version,state_json,status,scanned_at) VALUES(?,?,?,?,?,?,?,?,?,?,?,?)""",
        (
            file_id, root_id, vendor, host_os, stat.st_size if status == "ok" else offset, stat.st_mtime_ns if status == "ok" else 0,
            offset, tail, PARSER_VERSION, json.dumps(_compact_state(session), separators=(",", ":")), status, observed_at,
        ),
    )
    return status


def collect(
    connection: sqlite3.Connection,
    config: dict[str, Any],
    now: dt.datetime,
    *,
    budget_seconds: float | None = None,
) -> dict[str, Any]:
    """Advance signal cursors for files the usage scan already knows, newest first."""
    import observatory

    obs = config.get("observatory") if isinstance(config.get("observatory"), dict) else {}
    options = obs.get("signals") if isinstance(obs.get("signals"), dict) else {}
    if options.get("enabled") is False:
        return {"status": "disabled"}
    budget = float(budget_seconds if budget_seconds is not None else options.get("budget_seconds") or DEFAULT_BUDGET_SECONDS)
    ensure_schema(connection)
    observed_at = iso(now) or ""
    deadline = time.monotonic() + budget
    roots = {root["root_id"]: root for root in observatory.configured_roots(config)}
    candidates = connection.execute(
        """
        SELECT f.file_id, f.root_id, f.vendor, f.host_os, f.relative_path, f.size_bytes, f.mtime_ns
        FROM source_files f LEFT JOIN signal_files s ON s.file_id=f.file_id
        WHERE s.file_id IS NULL OR (s.parser_version<>? AND s.status<>'source_missing')
           OR s.size_bytes<>f.size_bytes OR s.mtime_ns<>f.mtime_ns
        ORDER BY f.mtime_ns DESC
        """,
        (PARSER_VERSION,),
    ).fetchall()
    counts: collections.Counter[str] = collections.Counter()
    for file_id, root_id, vendor, host_os, relative, size, mtime in candidates:
        if time.monotonic() > deadline:
            counts["deferred"] += 1
            continue
        root = roots.get(str(root_id))
        if root is None or not Path(root["path"]).is_dir():
            counts["root_unavailable"] += 1
            continue
        try:
            with connection:
                status = scan_file(
                    connection, file_id=str(file_id), root_id=str(root_id), vendor=str(vendor), host_os=str(host_os),
                    path=Path(root["path"]) / str(relative), deadline=deadline, observed_at=observed_at,
                    expected=(int(size), int(mtime)),
                )
        except (OSError, sqlite3.DatabaseError, ValueError, TypeError) as exc:
            counts["error"] += 1
            counts["error:" + type(exc).__name__] += 1
            continue
        counts[status] += 1
    remaining = counts["deferred"] + counts["budget"]
    previous = connection.execute("SELECT value FROM meta WHERE key='signals_last_run'").fetchone()
    try:
        previous_backlog = int(json.loads(previous[0]).get("backlog")) if previous else None
    except (TypeError, ValueError, AttributeError, json.JSONDecodeError):
        previous_backlog = None
    summary = {
        "status": "partial" if remaining or counts["error"] else "ok",
        "parser_version": PARSER_VERSION,
        "candidates": len(candidates),
        "backlog": remaining,
        "previous_backlog": previous_backlog,
        "counts": dict(sorted(counts.items())),
        "observed_at": observed_at,
    }
    with connection:
        connection.execute("INSERT OR REPLACE INTO meta(key,value) VALUES('signals_last_run',?)", (json.dumps(summary, sort_keys=True),))
    return summary


DEDUP_TURNS = """
SELECT * FROM (
  SELECT t.*, row_number() OVER (PARTITION BY t.vendor, t.turn_key ORDER BY t.model_calls DESC, t.file_id) AS duplicate_rank
  FROM signal_turns t
) WHERE duplicate_rank=1
"""


# The opt-in reads keep one row per (vendor, turn_key) too, preferring the copy read by the newest parser, and carry
# that file's parser version and status so a row from an older parser can be presented honestly.
VERSIONED_TURNS = """
SELECT * FROM (
  SELECT t.*, f.parser_version AS file_parser_version, f.status AS file_status,
         row_number() OVER (PARTITION BY t.vendor, t.turn_key
                            ORDER BY coalesce(f.parser_version, 0) DESC, t.model_calls DESC, t.file_id) AS duplicate_rank
  FROM signal_turns t LEFT JOIN signal_files f ON f.file_id=t.file_id
) WHERE duplicate_rank=1
"""
TRIGGER_PARSER_VERSION = 4
OLD_CODEX_RULE = "originator_no_user_message"
RESTATED_SOURCE = "parsed_before_turn_trigger"


def restate(turn: dict[str, Any]) -> bool:
    """Present a Codex interactive turn that a parser before turn triggers called continuation as unknown, in place.

    Codex stopped writing user_message, so that rule cannot tell a person's turn from a continuation. A file still on
    disk is re-read through the backlog; a file the provider deleted keeps its row, which reads unknown from here on.
    """
    if (turn.get("vendor") == "openai" and turn.get("origin_source") == OLD_CODEX_RULE
            and int(turn.get("file_parser_version") or 0) < TRIGGER_PARSER_VERSION):
        turn["origin"], turn["origin_source"] = "unknown", RESTATED_SOURCE
        return True
    return False


def census(connection: sqlite3.Connection) -> dict[str, Any]:
    """Coverage of each signal by vendor and month, counts only."""
    tables = {str(row[0]) for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if not {"signal_turns", "signal_sessions", "signal_files"} <= tables:
        return {"status": "not_collected"}
    rows: dict[str, Any] = {}
    query = f"""
      SELECT vendor, substr(started_at,1,7) AS month, count(*) AS turns,
             sum(origin_source<>'none') AS origin_any,
             sum(origin_source IN ('turnOrigin','origin.kind','promptSource')) AS origin_observed,
             sum(origin='human') AS human, sum(origin IN ('sdk','automated','oa_managed','scheduled','task_notification','system')) AS automated,
             sum(origin='subagent' OR sidechain=1) AS subagent, sum(origin='interactive_unattributed') AS interactive_unattributed,
             sum(origin='continuation') AS continuation, sum(origin='unknown') AS unknown,
             sum(duration_ms IS NOT NULL) AS with_duration, sum(duration_source='provider_duration_ms') AS provider_duration,
             sum(effort IS NOT NULL) AS with_effort, sum(model IS NOT NULL) AS with_model,
             sum(aborted) AS aborted, sum(api_errors>0) AS turns_with_api_errors,
             sum(model_calls) AS model_calls, sum(tool_calls) AS tool_calls,
             sum(client_platform IS NOT NULL) AS with_client_platform
      FROM ({DEDUP_TURNS}) GROUP BY vendor, month ORDER BY vendor, month
    """
    cursor = connection.execute(query)
    names = [item[0] for item in cursor.description]
    rows["turns"] = [dict(zip(names, row)) for row in cursor.fetchall()]
    cursor = connection.execute(
        """
        SELECT vendor, substr(first_at,1,7) AS month, count(*) AS files, count(DISTINCT session_id) AS sessions,
               sum(model_switches>0) AS sessions_with_model_switch, sum(model_switches) AS model_switches,
               sum(compactions_auto) AS compactions_auto, sum(compactions_manual) AS compactions_manual,
               sum(lineage_kind<>'none') AS with_lineage, sum(pr_links>0) AS with_pr_link
        FROM signal_sessions GROUP BY vendor, month ORDER BY vendor, month
        """
    )
    names = [item[0] for item in cursor.description]
    rows["sessions"] = [dict(zip(names, row)) for row in cursor.fetchall()]
    last = connection.execute("SELECT value FROM meta WHERE key='signals_last_run'").fetchone()
    rows["last_run"] = json.loads(last[0]) if last else None
    rows["files"] = dict(connection.execute("SELECT status, count(*) FROM signal_files GROUP BY status").fetchall())
    return rows



ORIGIN_CLASSES = {
    "human": "human", "subagent": "subagent", "sdk": "automated", "automated": "automated",
    "scheduled": "automated", "task_notification": "automated", "system": "automated",
    "oa_managed": "oa_managed", "continuation": "continuation",
    "interactive_unattributed": "interactive_unattributed", "unknown": "unknown",
}
UNATTENDED_CLASSES = {"automated", "oa_managed", "continuation"}
SIGNAL_METRIC_IDS = {
    "initiated_turns": "signal_initiated_turns", "turn_calls": "signal_turn_calls",
    "turn_duration": "signal_turn_duration", "compactions": "signal_compactions",
    "model_switches": "signal_model_switches", "lineage": "signal_lineage",
}
WEEKDAYS = ("Mon", "Tue", "Wed", "Thu", "Fri", "Sat", "Sun")


def origin_class(origin: Any, sidechain: Any = 0) -> str:
    """Collapse a stored origin into the reporting class; a sidechain is always a subagent."""
    if sidechain:
        return "subagent"
    return ORIGIN_CLASSES.get(str(origin), "other")


def distribution(values: Iterable[Any]) -> dict[str, Any]:
    """n, mean and nearest-rank median/p90/p99/max of the non-null values."""
    ordered = sorted(float(value) for value in values if value is not None)
    if not ordered:
        return {"n": 0}
    pick = lambda share: ordered[min(len(ordered) - 1, int(round(share * (len(ordered) - 1))))]  # noqa: E731
    clean = lambda value: int(value) if float(value).is_integer() else round(value, 3)  # noqa: E731
    return {"n": len(ordered), "mean": round(sum(ordered) / len(ordered), 3), "median": clean(pick(0.5)),
            "p90": clean(pick(0.9)), "p99": clean(pick(0.99)), "max": clean(ordered[-1])}


def _scope_window(scope: dict[str, Any], now: dt.datetime) -> tuple[str | None, Any]:
    days = scope.get("days", 30)
    if days == "all":
        return None, "all"
    if isinstance(days, bool) or not isinstance(days, int) or not 1 <= days <= 3660:
        raise ValueError("signals.days must be an integer from 1 to 3660 or \"all\"")
    return iso(now - dt.timedelta(days=days)), days


def _zone(scope: dict[str, Any]) -> tuple[dt.tzinfo, str]:
    name = scope.get("timezone", "UTC")
    if not isinstance(name, str) or not name:
        raise ValueError("signals.timezone must be an IANA name")
    if name == "UTC":
        return dt.timezone.utc, name
    from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

    try:
        return ZoneInfo(name), name
    except (ZoneInfoNotFoundError, ValueError) as exc:
        raise ValueError("signals.timezone is not a known IANA name") from exc


def baseline_view(connection: sqlite3.Connection, scope: dict[str, Any] | None, now: dt.datetime) -> dict[str, Any]:
    """Restricted baseline for the signal_* catalog rows: counts and distributions only, no identifiers."""
    scope = dict(scope or {})
    since, window = _scope_window(scope, now)
    zone, zone_name = _zone(scope)
    tables = {str(row[0]) for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
    if not {"signal_turns", "signal_sessions", "signal_files"} <= tables:
        return {"status": "not_collected", "metric_ids": SIGNAL_METRIC_IDS}
    query = f"SELECT * FROM ({VERSIONED_TURNS})" + (" WHERE started_at>=?" if since else "")
    cursor = connection.execute(query, (since,) if since else ())
    names = [item[0] for item in cursor.description]
    turns = [dict(zip(names, row)) for row in cursor.fetchall()]
    restated = 0
    for turn in turns:
        restated += restate(turn)
        turn["class"] = origin_class(turn["origin"], turn["sidechain"])
        turn["when"] = parse_ts(turn["started_at"])

    initiated: collections.Counter[str] = collections.Counter(f"{t['vendor']}:{t['class']}" for t in turns)
    origin_sources: collections.Counter[str] = collections.Counter(f"{t['vendor']}:{t['origin_source']}" for t in turns)
    platforms: collections.Counter[str] = collections.Counter(str(t["client_platform"]) for t in turns if t["client_platform"])
    hours: collections.Counter[int] = collections.Counter()
    weekdays: collections.Counter[str] = collections.Counter()
    active_days: set[dt.date] = set()
    for turn in turns:
        if turn["class"] == "human" and turn["when"] is not None:
            local = turn["when"].astimezone(zone)
            hours[local.hour] += 1
            weekdays[WEEKDAYS[local.weekday()]] += 1
            active_days.add(local.date())

    grouped: dict[str, list[dict[str, Any]]] = collections.defaultdict(list)
    for turn in turns:
        grouped[f"{turn['vendor']}:{turn['class']}"].append(turn)
    calls = {key: {"model_calls": distribution(t["model_calls"] for t in items),
                   "tool_calls": distribution(t["tool_calls"] for t in items)} for key, items in sorted(grouped.items())}
    durations = {key: {"seconds": distribution(None if t["duration_ms"] is None else t["duration_ms"] / 1000 for t in items),
                       "source": dict(collections.Counter(str(t["duration_source"]) for t in items)),
                       "aborted": sum(int(t["aborted"]) for t in items),
                       "turns_with_api_errors": sum(1 for t in items if t["api_errors"])}
                 for key, items in sorted(grouped.items())}

    by_session: dict[tuple[str, str], list[dict[str, Any]]] = collections.defaultdict(list)
    for turn in turns:
        by_session[(str(turn["vendor"]), str(turn["session_id"]))].append(turn)
    session_groups: dict[str, dict[str, list[float]]] = collections.defaultdict(lambda: collections.defaultdict(list))
    fan_out: dict[str, collections.Counter[str]] = collections.defaultdict(collections.Counter)
    for (vendor, _sid), items in by_session.items():
        main = [t for t in items if t["class"] != "subagent"]
        starts = [t["when"] for t in items if t["when"] is not None]
        if not main or not starts:
            continue
        if any(t["class"] == "human" for t in main):
            kind = "interactive"
            for turn in items:
                fan_out[vendor][turn["class"]] += int(turn["model_calls"])
        elif all(t["class"] in UNATTENDED_CLASSES for t in main):
            kind = "unattended"
        else:
            kind = "unattributed"
        ends = [parse_ts(t["ended_at"]) for t in items if t["ended_at"]]
        span_min = (max([e for e in ends if e is not None] + starts) - min(starts)).total_seconds() / 60
        turn_min = sum(int(t["duration_ms"] or 0) for t in main) / 60000
        bucket = session_groups[f"{vendor}:{kind}"]
        bucket["initiated_turns"].append(len(main))
        bucket["span_minutes"].append(span_min)
        bucket["summed_turn_minutes"].append(turn_min)
        if span_min >= 1:
            bucket["turn_time_over_span"].append(min(1.0, turn_min / span_min))
    sessions = {key: {name: distribution(values) for name, values in sorted(group.items())}
                for key, group in sorted(session_groups.items())}
    shares = {}
    for vendor, counter in sorted(fan_out.items()):
        total = sum(counter.values())
        shares[vendor] = {"model_calls": total, "share_by_origin": {k: round(v / total, 3) for k, v in sorted(counter.items())} if total else {}}

    session_filter = " WHERE coalesce(last_at, first_at)>=?" if since else ""
    params = (since,) if since else ()
    transcripts = {}
    for row in connection.execute(
        f"""SELECT vendor, count(*), sum(compactions_auto), sum(compactions_manual), sum(compactions_unknown),
                   sum(compaction_pre_tokens), sum(compaction_post_tokens), sum(model_switches>0), sum(model_switches),
                   sum(lineage_kind='fork'), sum(lineage_kind='subagent'), sum(lineage_kind='derived'), sum(pr_links>0)
            FROM signal_sessions{session_filter} GROUP BY vendor ORDER BY vendor""", params):
        transcripts[str(row[0])] = {
            "transcripts": row[1],
            "compactions": {"auto": row[2], "manual": row[3], "unknown_trigger": row[4],
                            "client_pre_tokens": row[5], "client_post_tokens": row[6]},
            "model_switches": {"transcripts_with_switch": row[7], "switches": row[8]},
            "lineage": {"fork": row[9], "subagent": row[10], "derived": row[11]},
            "transcripts_with_pr_link": row[12],
        }
    last = connection.execute("SELECT value FROM meta WHERE key='signals_last_run'").fetchone()
    observed = sum(1 for t in turns if t["origin_source"] in {"turnOrigin", "origin.kind", "promptSource", "isSidechain", "turn_trigger"})
    return {
        "status": "ok",
        "metric_ids": SIGNAL_METRIC_IDS,
        "window": {"days": window, "since": since, "until": iso(now), "timezone": zone_name},
        "coverage": {
            "turns": len(turns),
            "first_turn_at": min((t["started_at"] for t in turns if t["started_at"]), default=None),
            "last_turn_at": max((t["started_at"] for t in turns if t["started_at"]), default=None),
            "origin_observed_turns": observed,
            "origin_derived_turns": len(turns) - observed,
            "by_parser_version": dict(sorted(collections.Counter(str(t.get("file_parser_version")) for t in turns).items())),
            "restated_before_turn_trigger": restated,
            "signal_files": dict(connection.execute("SELECT status, count(*) FROM signal_files GROUP BY status ORDER BY status").fetchall()),
            "last_run": json.loads(last[0]) if last else None,
            "note": "Signals exist only for transcripts present when collection ran; turns from files the provider pruned earlier are unavailable.",
        },
        "initiated_turns": {
            "by_vendor_origin": dict(sorted(initiated.items())),
            "origin_source": dict(sorted(origin_sources.items())),
            "client_platform": dict(sorted(platforms.items())),
            "human_by_local_hour": {f"{hour:02d}": hours[hour] for hour in range(24)},
            "human_by_local_weekday": {day: weekdays[day] for day in WEEKDAYS},
            "human_active_days": len(active_days),
        },
        "turn_calls": calls,
        "turn_duration": durations,
        "sessions": sessions,
        "interactive_fan_out": shares,
        "transcripts": transcripts,
        "caveats": [
            "Counts, not minutes: no value here measures human attention or value.",
            "A session span includes idle time between turns; summed turn time is agent elapsed time, not model compute.",
            "Claude turn durations are derived from timestamps; Codex durations are provider-measured.",
        ],
    }

INTERACTION_VERSION = 1
INTERACTION_DEFAULT_WEEKS = 4
INTERACTION_MAX_WEEKS = 26
INTERACTION_METRIC_IDS = {
    "turns_started": "interaction_turns_started", "turns_stopped": "interaction_turns_stopped",
    "agent_questions": "interaction_agent_questions", "oa_runs": "interaction_requested_oa_runs",
}
INTERACTION_METRIC_VERSIONS = {metric: 1 for metric in INTERACTION_METRIC_IDS.values()}
CODEX_INTERACTIVE_CLIENTS = {name.replace(" ", "_") for name in CODEX_INTERACTIVE_ORIGINATORS}
INTERACTION_BASIS = (
    "Counts only, from what the clients and Obsidian Agent already record. A turn is one deduplicated provider turn, filed under "
    "the project its session files under. turns_started: root turns (no sidechain, no parent turn) whose origin reads human. "
    "turns_stopped.by_person: root turns in an interactive client stopped with abort_reason interrupted, unless OA's own worker "
    "ran the turn (origin oa_managed), whatever started it; other abort reasons, subagent and sidechain turns, OA-run turns and "
    "non-interactive clients are counted apart by reason and never as the person's. agent_questions: calls of the question tools "
    "by name, and OA question.opened receipts, kept apart. A count reads null whenever any of its turns could not carry its signal "
    "(an unknown origin, or a turn read before parser 4), with their number beside it. oa_runs: OA outcomes with a recorded "
    "request (AT02 lineage) that reached a verified delivery in the span, split with_jo (a question.opened or a human turn in a "
    "bound session between the first receipt and the verified delivery) and without_jo, which needs every bound session read in "
    "full by parser 4 and no turn of unknown origin in that interval; otherwise unknown with its reason, never without_jo. "
    "No minutes, ratio, score or value is derived.")


def interaction_request(raw: Any) -> int:
    """The scope's closed ISO week count; a ValueError names the argument, as the signals scope does."""
    if raw is None:
        raw = {}
    if not isinstance(raw, dict):
        raise ValueError('interaction must be an object such as {"weeks": 4}')
    if set(raw) - {"weeks"}:
        raise ValueError("interaction accepts only weeks")
    weeks = raw.get("weeks", INTERACTION_DEFAULT_WEEKS)
    if isinstance(weeks, bool) or not isinstance(weeks, int) or not 0 <= weeks <= INTERACTION_MAX_WEEKS:
        raise ValueError(f"interaction.weeks must be an integer from 0 to {INTERACTION_MAX_WEEKS}")
    return weeks


def iso_week_spans(weeks: int, now: dt.datetime) -> list[dict[str, Any]]:
    """``weeks`` closed ISO weeks in UTC, oldest first, then the current week marked partial."""
    today = now.astimezone(dt.timezone.utc).date()
    monday = today - dt.timedelta(days=today.weekday())
    spans = []
    for back in range(weeks, -1, -1):
        start = monday - dt.timedelta(days=7 * back)
        year, number, _ = start.isocalendar()
        spans.append({"week": f"{year}-W{number:02d}", "from": start.isoformat(), "to": (start + dt.timedelta(days=6)).isoformat(),
                      "partial": back == 0})
    return spans


def _span_finder(spans: list[dict[str, Any]], key: str, now: dt.datetime) -> Any:
    edges = [(dt.datetime.fromisoformat(span["from"]).replace(tzinfo=dt.timezone.utc),
              dt.datetime.fromisoformat(span["to"]).replace(tzinfo=dt.timezone.utc) + dt.timedelta(days=1), span[key]) for span in spans]

    def span_of(when: dt.datetime | None) -> str | None:
        if when is None or when > now:
            return None
        for start, end, label in edges:
            if start <= when < end:
                return label
        return None

    return span_of, edges[0][0] if edges else None


def _blank_cell() -> dict[str, Any]:
    return {"started": collections.Counter(), "stopped": 0, "other_stops": collections.Counter(),
            "client_questions": collections.Counter(), "old_parser_turns": 0,
            # Turns that could not carry a count's signal: the count reads null beside their number, never a partial count.
            "unknown_origin_roots": 0, "no_stop_signal": 0, "no_question_signal": 0}


def _read_in_full(parser_version: Any, status: Any, cursor: Any, size: Any, mtime: Any,
                  usage_present: Any, usage_size: Any, usage_mtime: Any) -> bool:
    """Whether the signal pass has read one transcript in full, by the collector's own backlog test (``collect``).

    A present file is read in full only when it is not a signal candidate there (it has a signal row, the current parser
    read it, and its size and mtime equal the usage scan's source_files row), its status is ok and its cursor reached its
    size. A file the provider deleted (source_missing) is read in full only when the current parser's cursor reached the
    size the usage scan last recorded for it. A grown file waiting in the backlog is never read in full.
    """
    if not usage_present or int(parser_version or 0) < TRIGGER_PARSER_VERSION:
        return False
    if status == "source_missing":
        return int(cursor or 0) >= int(usage_size or 0)
    candidate = int(parser_version or 0) != PARSER_VERSION or size != usage_size or mtime != usage_mtime
    return not candidate and status == "ok" and int(cursor or 0) >= int(size or 0)


def _known(count: int, unknown: int, available: bool = True) -> int | None:
    return count if available and not unknown else None


def interaction_view(connection: sqlite3.Connection, request: Any, now: dt.datetime, *,
                     spans: list[dict[str, Any]] | None = None, span_key: str = "week",
                     code_coverage: dict[str, Any] | None = None) -> dict[str, Any]:
    """AT14: per project and span, the turns a person started and stopped, the questions agents asked, and the requested OA
    runs verified delivered with and without the person, beside tokens, cost and machine-observed results.

    One pass over deduplicated turns and one keyed pass over the read's OA receipts (shared with the other reads).
    """
    import code_evidence
    import consumer  # the read's memoized session, project and OA-session maps; consumer imports this module
    import observatory
    import outcome_quality
    import portfolio

    clock = time.perf_counter()
    if spans is None:
        spans = iso_week_spans(interaction_request(request), now)
    span_of, window_start = _span_finder(spans, span_key, now)
    labels = [span[span_key] for span in spans]
    has = lambda name: observatory.has_table(connection, name)  # noqa: E731  one memoized catalog read per consumer read
    projects = {str(row["project_id"]): (str(row["public_label"] or row["project_code"]), str(row["project_code"]))
                for row in (observatory.project_rows(connection) if has("projects") else [])}
    by_code = {code: public for public, code in projects.values()}
    session_project = ({(str(vendor), str(sid)): projects.get(str(project), (None, None))[1]
                        for _h, _c, _l, project, vendor, sid, *_rest in consumer._session_scan(connection)} if has("sessions") else {})

    # OA: the read's receipt pass, lineage and performance, keyed by (project code, span).
    oa_cells, runs, oa_read = outcome_quality.interaction_receipts(connection, now, span_of)
    needed = {session for run in runs for session in run["sessions"]}
    lower = min([window_start] + [run["first_at"] for run in runs]) if window_start else None

    cells: dict[tuple[Any, str], dict[str, Any]] = collections.defaultdict(_blank_cell)
    turns_collected = has("signal_turns") and has("signal_files")
    turn_columns = {str(row[1]) for row in connection.execute("PRAGMA table_info(signal_turns)")} if turns_collected else set()
    questions_recorded = "agent_questions" in turn_columns
    scanned = in_window = restated = unfiled = 0
    versions: collections.Counter[str] = collections.Counter()
    missing_files = 0
    human_starts: dict[tuple[str, str], list[dt.datetime]] = collections.defaultdict(list)
    unknown_starts: dict[tuple[str, str], list[dt.datetime | None]] = collections.defaultdict(list)
    if turns_collected and lower is not None:
        # One statement: the window function numbers every stored turn, so the rows it visits are the whole table,
        # counted by the same statement (scalar subquery), whatever the window.
        cursor = connection.execute(f"SELECT v.*, (SELECT count(*) FROM signal_turns) AS rows_visited FROM ({VERSIONED_TURNS}) v "
                                    "WHERE v.started_at>=?", (iso(lower),))
        names = [item[0] for item in cursor.description]
        visited = None
        for row in cursor:
            turn = dict(zip(names, row))
            visited = turn["rows_visited"]
            restated_now = restate(turn)
            cls = origin_class(turn["origin"], turn["sidechain"])
            when = parse_ts(turn["started_at"])
            session = (str(turn["vendor"]), str(turn["session_id"]))
            if session in needed:
                if cls == "human" and when is not None:
                    human_starts[session].append(when)
                elif turn["origin"] == "unknown":
                    unknown_starts[session].append(when)
            label = span_of(when)
            if label is None:
                continue
            in_window += 1
            restated += restated_now
            version = int(turn.get("file_parser_version") or 0)
            versions[str(version)] += 1
            missing_files += turn.get("file_status") == "source_missing"
            if session not in session_project:
                unfiled += 1
            cell = cells[(session_project.get(session), label)]
            vendor = str(turn["vendor"])
            if version < PARSER_VERSION:
                cell["old_parser_turns"] += 1
                # Parsers before 4 counted no question tools, and read a Claude stop record as a new turn.
                cell["no_question_signal"] += 1
                cell["no_stop_signal"] += vendor == "anthropic"
            root = not turn["sidechain"] and not turn["parent_turn_id"] and cls != "subagent"
            if root and cls == "human":
                cell["started"][f"{vendor}:{turn.get('client_trigger') or 'none'}"] += 1
            elif root and turn["origin"] == "unknown":
                cell["unknown_origin_roots"] += 1
            if turn["aborted"]:
                # Decided by the turn's own client and origin, never by which receipts name its session: in an interactive
                # client an interrupted root turn is the person's stop unless OA's own worker ran it, whatever started it.
                client = turn["client"]
                interactive = (client in CODEX_INTERACTIVE_CLIENTS) if vendor == "openai" else (
                    client is not None and client not in CLAUDE_SDK_ENTRYPOINTS)
                if turn["abort_reason"] != "interrupted":
                    cell["other_stops"]["other_abort_reason"] += 1
                elif not root:
                    cell["other_stops"]["subagent"] += 1
                elif cls == "oa_managed":
                    cell["other_stops"]["oa_run"] += 1
                elif not interactive:
                    cell["other_stops"]["non_interactive_client"] += 1
                else:
                    cell["stopped"] += 1
            if questions_recorded and turn.get("agent_questions"):
                cell["client_questions"][vendor] += int(turn["agent_questions"])
        scanned = visited if visited is not None else connection.execute("SELECT count(*) FROM signal_turns").fetchone()[0]
    # A bound session's turns: never read, read but not in full by parser 4 (an older parser, a file waiting in the signal
    # backlog or a partial read), or read in full. One keyed search per bound session.
    session_reads: dict[tuple[str, str], str] = {}
    for session in needed:
        files = connection.execute(
            "SELECT f.parser_version, f.status, f.cursor_offset, f.size_bytes, f.mtime_ns, u.file_id IS NOT NULL, u.size_bytes, u.mtime_ns "
            "FROM signal_sessions s JOIN signal_files f ON f.file_id=s.file_id LEFT JOIN source_files u ON u.file_id=f.file_id "
            "WHERE s.session_id=? AND s.vendor=?", (session[1], session[0])).fetchall() if has("signal_sessions") and turns_collected else []
        session_reads[session] = ("unobserved" if not files else "full" if all(_read_in_full(*row) for row in files) else "not_in_full")

    # Requested OA runs verified delivered in a span: with or without the person, or unknown when a bound session was never read.
    run_cells: dict[tuple[Any, str], dict[str, Any]] = collections.defaultdict(
        lambda: {"requested_delivered": 0, "without_jo": 0, "with_jo": 0, "without_jo_no_bound_session": 0, "unknown": collections.Counter()})
    for run in runs:
        target = run_cells[run["cell"]]
        target["requested_delivered"] += 1
        # Only between the run's first receipt and its verified delivery, so a closed span never changes later.
        inside = lambda when: when is not None and run["first_at"] < when <= run["delivered_at"]  # noqa: E731
        human = any(inside(when) for session in run["sessions"] for when in human_starts.get(session, ()))
        states = {session_reads.get(session, "unobserved") for session in run["sessions"]}
        if run["questioned"] or human:
            target["with_jo"] += 1
        elif "unobserved" in states:
            target["unknown"]["session_turns_unobserved"] += 1
        elif "not_in_full" in states:
            target["unknown"]["session_not_read_in_full"] += 1
        elif any(when is None or inside(when) for session in run["sessions"] for when in unknown_starts.get(session, ())):
            target["unknown"]["turn_origin_unknown"] += 1
        else:
            target["without_jo"] += 1
            target["without_jo_no_bound_session"] += not run["sessions"]

    # Beside: tokens and API-equivalent cost from the daily usage rollup (the read's memoized all-history window), and
    # commits from the project's configured and derived code roots (the read's memoized observations, keyed derived reads).
    day_label = {}
    for span in spans:
        start = dt.date.fromisoformat(span["from"])
        for offset in range((dt.date.fromisoformat(span["to"]) - start).days + 1):
            day_label[(start + dt.timedelta(days=offset)).isoformat()] = span[span_key]
    usage_buckets = portfolio._collect_buckets(
        connection, None, now.astimezone(dt.timezone.utc).date().isoformat(),
        lambda r: [(projects.get(str(r["project_id"]), (None, None))[1], day_label[r["day_utc"]])] if r["day_utc"] in day_label else []
    ) if has("portfolio_daily") else {}

    def code_of(project: Any) -> str | None:
        # Code tables name a registry project id or an automatic project's code; anything else is left out, never echoed.
        project = str(project)
        return projects[project][1] if project in projects else project if project in by_code else None

    commits: dict[tuple[Any, str], set[str]] = collections.defaultdict(set)
    rooted: set[str] = set()
    if has("code_roots"):
        coverage = code_coverage if code_coverage is not None else code_evidence.coverage(connection)
        rooted |= {code for code in map(code_of, coverage.get("by_project") or {}) if code}
    if has("code_observations"):
        for row in code_evidence.observation_rows(connection):
            label = span_of(parse_ts(row["at"]))
            if label is not None and code_of(row["project_id"]):
                commits[(code_of(row["project_id"]), label)].add(str(row["native_revision"]))
    if has("derived_code_observations"):
        for project, roots in consumer._filing_facts(connection)["derived"].items():
            code = code_of(project)
            if not code:
                continue
            rooted.add(code)
            for root in roots:
                for revision, at in connection.execute("SELECT native_revision, at FROM derived_code_observations WHERE root_id=?", (root["root_id"],)):
                    label = span_of(parse_ts(at))
                    if label is not None:
                        commits[(code, label)].add(str(revision))

    keys = {key for key in list(cells) + list(oa_cells) + list(run_cells) + list(usage_buckets) + list(commits)}
    codes = sorted({code for code, _label in keys}, key=lambda code: (code is None, str(code)))
    rows = []
    oa_observed = oa_read is not None
    for code in codes:
        weeks = []
        for label, span in zip(labels, spans):
            cell = cells.get((code, label)) or _blank_cell()
            oa = oa_cells.get((code, label))
            run = run_cells.get((code, label))
            facts = oa["performance"] if oa else []
            summary = outcome_quality.performance_summary(facts)
            metrics = portfolio._metrics(usage_buckets.get((code, label))) if (code, label) in usage_buckets else None
            without_request = oa["without_request"] if oa else collections.Counter()
            weeks.append({
                span_key: label, "from": span["from"], "to": span["to"], "partial": span["partial"],
                "turns_started": {"total": _known(sum(cell["started"].values()), cell["unknown_origin_roots"], turns_collected),
                                  "by_vendor_trigger": dict(sorted(cell["started"].items())),
                                  "turns_unknown_origin": cell["unknown_origin_roots"]},
                "turns_stopped": {"by_person": _known(cell["stopped"], cell["no_stop_signal"], turns_collected),
                                  "other_stops": dict(sorted(cell["other_stops"].items())),
                                  "turns_without_stop_signal": cell["no_stop_signal"]},
                "agent_questions": {
                    "client_tools": {"total": _known(sum(cell["client_questions"].values()), cell["no_question_signal"], questions_recorded),
                                     "by_vendor": dict(sorted(cell["client_questions"].items())),
                                     "turns_without_question_signal": cell["no_question_signal"]},
                    "oa_receipts": (oa["oa_questions"] if oa else 0) if oa_observed else None},
                "oa_runs": {
                    "requested_delivered": run["requested_delivered"] if run else 0,
                    "without_jo": run["without_jo"] if run else 0, "with_jo": run["with_jo"] if run else 0,
                    "without_jo_no_bound_session": run["without_jo_no_bound_session"] if run else 0,
                    "unknown": dict(sorted(run["unknown"].items())) if run else {},
                    "without_request": {"total": sum(without_request.values()), "by_workflow_kind": dict(sorted(without_request.items()))},
                } if oa_observed else None,
                "beside": {
                    "tokens": metrics["tokens"] if metrics else 0, "api_equivalent_cost_usd": metrics["api_equivalent_cost_usd"] if metrics else 0.0,
                    "unpriced_tokens": metrics["unpriced_tokens"] if metrics else 0,
                    "verified_delivered": summary["verified_delivered"] if oa_observed else None,
                    "commits": len(commits.get((code, label), ())) if code in rooted else None,
                    "attempts": summary["attempts"], "failed_attempts": summary["failed_attempts"],
                    "failed_checks": (oa["failed_checks"] if oa else 0) if oa_observed else None,
                    "repaired": summary["repaired"] if oa_observed else None,
                },
                "turns_before_parser_4": cell["old_parser_turns"],
            })
        rows.append({"project_id": by_code.get(code, code) if code is not None else None, "project_code": code,
                     "filing": "filed" if code is not None else "unfiled", span_key + "s": weeks})
    last = connection.execute("SELECT value FROM meta WHERE key='signals_last_run'").fetchone() if has("meta") else None
    unknown = []
    if not turns_collected:
        unknown += ["turns_started", "turns_stopped", "agent_questions.client_tools"]
    elif not questions_recorded:
        unknown.append("agent_questions.client_tools")
    if not oa_observed:
        unknown += ["agent_questions.oa_receipts", "oa_runs", "verified_delivered", "failed_checks", "repaired"]
    return {
        "status": "ok", "version": INTERACTION_VERSION, "metric_ids": INTERACTION_METRIC_IDS, "metric_versions": INTERACTION_METRIC_VERSIONS,
        "spans": spans, "as_of": iso(now), "timezone": "UTC", "projects": rows,
        "coverage": {
            "turns": {"status": "observed" if turns_collected else "not_collected", "turns": in_window,
                      "by_parser_version": dict(sorted(versions.items())), "restated_before_turn_trigger": restated,
                      "from_missing_files": missing_files, "unfiled_turns": unfiled,
                      "question_column": "present" if questions_recorded else "missing",
                      "backlog": (json.loads(last[0]).get("backlog") if last else None),
                      "note": "Turns read by a parser before version 4 carry no stop, question or trigger evidence; "
                              "turns_before_parser_4 counts them per span. A count reads null whenever any of its turns could not "
                              "carry its signal, with their number beside it (turns_unknown_origin, turns_without_stop_signal, "
                              "turns_without_question_signal); a breakdown lists only the turns observed. Turns from transcripts "
                              "pruned before collection are unavailable."},
            "oa_receipts": {"status": "observed" if oa_observed else "not-observed",
                            "from": iso(oa_read["first_at"]) if oa_read and oa_read["first_at"] else None,
                            "to": iso(oa_read["last_at"]) if oa_read and oa_read["last_at"] else None,
                            "outcomes": oa_read["outcomes"] if oa_read else 0},
            "usage": {"status": "observed" if has("portfolio_daily") else "not-observed", "basis": "portfolio_daily by UTC date"},
            "code": {"projects_with_roots": len(rooted), "basis": "configured and derived code roots; null commits mean no root"},
            "unknown": unknown,
        },
        "cost": {"seconds": round(time.perf_counter() - clock, 6), "turn_rows_scanned": scanned,
                 "receipt_rows_scanned": oa_read["receipts"] if oa_read else 0, "outcomes_read": oa_read["outcomes"] if oa_read else 0},
        "basis": INTERACTION_BASIS,
        "caveats": ["Counts, not minutes: no value here measures attention, effort or value.",
                    "The desktop app's end-of-turn question box is not counted; telling a question from a recap needs tool input, which is never read."],
    }


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Restricted-tier turn/session signal adapter")
    parser.add_argument("--config", type=Path, default=Path(__file__).resolve().parent / "sources.local.json")
    parser.add_argument("--collect", action="store_true", help="advance signal cursors once (hold collect.lock)")
    parser.add_argument("--budget-seconds", type=float, default=None)
    parser.add_argument("--census", action="store_true", help="print restricted coverage counts as JSON")
    parser.add_argument("--baseline", action="store_true", help="print the restricted signal baseline as JSON")
    parser.add_argument("--days", default="30", help="baseline window in days, or all")
    parser.add_argument("--timezone", default="UTC", help="IANA time zone for the human-turn hour and weekday counts")
    parser.add_argument("--store", type=Path, default=None, help="read an isolated store instead of the configured one")
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    import observatory

    args = parse_args(argv)
    config = json.loads(args.config.read_text(encoding="utf-8"))
    store = args.store or observatory.configured_state_root(config) / observatory.STORE_NAME
    if args.collect:
        connection = observatory.connect_store(store)
        try:
            summary = collect(connection, config, dt.datetime.now(dt.timezone.utc), budget_seconds=args.budget_seconds)
        finally:
            connection.close()
        print(json.dumps(summary, sort_keys=True))
    if args.census:
        connection = sqlite3.connect(f"file:{store}?mode=ro", uri=True)
        try:
            print(json.dumps(census(connection), indent=1, sort_keys=True))
        finally:
            connection.close()
    if args.baseline:
        days: Any = "all" if args.days == "all" else int(args.days)
        connection = sqlite3.connect(f"file:{store}?mode=ro", uri=True)
        try:
            view = baseline_view(connection, {"days": days, "timezone": args.timezone}, dt.datetime.now(dt.timezone.utc))
        finally:
            connection.close()
        print(json.dumps(view, indent=1, sort_keys=True))
    return 0


if __name__ == "__main__":
    sys.exit(main())
