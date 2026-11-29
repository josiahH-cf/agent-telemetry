from __future__ import annotations

import datetime as dt
import json
import sqlite3
import tempfile
import unittest
from pathlib import Path

import observatory
import signals
from tests.test_observatory import PROJECT_ROOT, fixture_config, loop_snapshot, write_lines


UTC = dt.timezone.utc
SENTINEL = "UNIQUE_SIGNAL_SENTINEL_BODY"


def claude_prompt(uuid: str, ts: str, *, session: str = "s-claude", origin: str | None = "human", sidechain: bool = False,
                  entrypoint: str = "claude-desktop", platform: str | None = None) -> dict[str, object]:
    row: dict[str, object] = {
        "type": "user", "uuid": uuid, "promptId": "p-" + uuid, "timestamp": ts, "sessionId": session,
        "isSidechain": sidechain, "userType": "external", "entrypoint": entrypoint, "cwd": "/fixture",
        "version": "2.1.33", "message": {"role": "user", "content": SENTINEL + " prompt"},
    }
    if origin is not None:
        row["turnOrigin"] = origin
    if platform:
        row["clientPlatform"] = platform
    if sidechain:
        row["agentId"] = "agent-1"
    return row


def claude_answer(message: str, ts: str, *, session: str = "s-claude", model: str = "claude-opus-5-5", tool: str | None = None,
                  sidechain: bool = False, error: bool = False) -> dict[str, object]:
    content: list[dict[str, object]] = [{"type": "text", "text": SENTINEL + " answer"}]
    if tool:
        content.append({"type": "tool_use", "id": tool, "name": "Bash", "input": {"command": SENTINEL}})
    row: dict[str, object] = {
        "type": "assistant", "uuid": "a-" + message + ts, "timestamp": ts, "sessionId": session, "isSidechain": sidechain,
        "entrypoint": "claude-desktop", "requestId": "req-" + message, "requestedModel": model, "effort": "high",
        "perTurnEffort": "high", "cwd": "/fixture",
        "message": {"id": message, "model": model, "role": "assistant", "content": content,
                    "usage": {"input_tokens": 1, "cache_creation_input_tokens": 0, "cache_read_input_tokens": 0, "output_tokens": 1}},
    }
    if sidechain:
        row["agentId"] = "agent-1"
    if error:
        row["isApiErrorMessage"] = True
    return row


def tool_result(ts: str, *, session: str = "s-claude") -> dict[str, object]:
    return {"type": "user", "uuid": "tr-" + ts, "timestamp": ts, "sessionId": session, "isSidechain": False,
            "toolUseResult": {"stdout": SENTINEL}, "sourceToolAssistantUUID": "x", "entrypoint": "claude-desktop",
            "message": {"role": "user", "content": [{"type": "tool_result", "tool_use_id": "t1", "content": SENTINEL}]}}


def compact(ts: str, trigger: str, *, session: str = "s-claude") -> dict[str, object]:
    return {"type": "system", "subtype": "compact_boundary", "timestamp": ts, "sessionId": session, "isSidechain": False,
            "compactMetadata": {"trigger": trigger, "preTokens": 900, "postTokens": 100}, "content": SENTINEL}


def codex_session(session: str, *, originator: str = "Codex Desktop", source: object = "vscode", fork: str | None = None) -> list[dict[str, object]]:
    meta: dict[str, object] = {"id": session, "cwd": "/fixture", "originator": originator, "cli_version": "0.171.0",
                               "source": source, "base_instructions": {"text": SENTINEL}}
    if fork:
        meta["forked_from_id"] = fork
        meta["parent_thread_id"] = fork
    return [{"timestamp": "2026-11-20T10:00:00Z", "type": "session_meta", "payload": meta}]


def codex_turn(turn: str, start: int, *, user: bool = True, aborted: bool = False, responses: int = 2, parent: str | None = None) -> list[dict[str, object]]:
    ts = lambda second: f"2026-11-20T10:{start:02d}:{second:02d}Z"  # noqa: E731
    rows: list[dict[str, object]] = [
        {"timestamp": ts(1), "type": "event_msg", "payload": {"type": "task_started", "turn_id": turn, "root_turn_id": turn,
                                                            "started_at": 1_795_000_000 + start * 60,
                                                            "turn_attribution": {"parent_turn_id": parent} if parent else None}},
        {"timestamp": ts(2), "type": "turn_context", "payload": {"turn_id": turn, "model": "gpt-6.2-sol", "effort": "xhigh"}},
    ]
    if user:
        rows.append({"timestamp": ts(3), "type": "event_msg", "payload": {"type": "user_message", "message": SENTINEL}})
    for index in range(responses):
        rows.append({"timestamp": ts(4 + index), "type": "token_usage_record",
                     "payload": {"turn_id": turn, "response_id": f"resp-{turn}-{index}", "usage": {"input_tokens": 1, "output_tokens": 1, "total_tokens": 2}}})
        rows.append({"timestamp": ts(4 + index), "type": "event_msg", "payload": {"type": "token_count", "info": {"total_token_usage": {"total_tokens": 2 * (index + 1) + start * 100}}}})
    rows.append({"timestamp": ts(20), "type": "response_item", "payload": {"type": "function_call", "call_id": "call-" + turn, "arguments": SENTINEL}})
    if aborted:
        rows.append({"timestamp": ts(30), "type": "event_msg", "payload": {"type": "turn_aborted", "turn_id": turn, "reason": "interrupted"}})
    else:
        rows.append({"timestamp": ts(30), "type": "event_msg", "payload": {"type": "task_complete", "turn_id": turn, "duration_ms": 29000,
                                                                         "time_to_first_token_ms": 1200, "last_agent_message": SENTINEL}})
    return rows


class SignalTests(unittest.TestCase):
    def collect(self, config: dict[str, object], now: dt.datetime) -> sqlite3.Connection:
        observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
        connection = sqlite3.connect(Path(str(config["cache_root"])) / observatory.STORE_NAME)
        connection.row_factory = sqlite3.Row
        return connection

    def roots(self, config: dict[str, object]) -> dict[str, Path]:
        return {row["root_id"]: Path(str(row["path"])) for row in config["observatory"]["roots"]}  # type: ignore[index]

    def claude_fixture(self) -> list[dict[str, object]]:
        return [
            claude_prompt("u1", "2026-11-20T09:00:00Z", platform="desktop_app"),
            claude_answer("m1", "2026-11-20T09:00:05Z", tool="t1"),
            claude_answer("m1", "2026-11-20T09:00:06Z", tool="t1"),  # streamed second line of one call
            tool_result("2026-11-20T09:00:07Z"),
            claude_answer("m2", "2026-11-20T09:00:09Z", model="claude-fable-5-2"),
            claude_prompt("u2", "2026-11-20T09:05:00Z", origin="sdk", entrypoint="sdk-cli"),
            claude_answer("m3", "2026-11-20T09:05:04Z", error=True),
            compact("2026-11-20T09:06:00Z", "auto"),
            claude_prompt("u3", "2026-11-20T09:07:00Z", origin=None, sidechain=True),
            claude_answer("m4", "2026-11-20T09:07:02Z", sidechain=True, model="claude-haiku-5-5"),
            claude_prompt("u4", "2026-11-20T09:08:00Z", origin=None, entrypoint="cli"),
            {"type": "pr-link", "sessionId": "s-claude", "prNumber": 1, "prUrl": SENTINEL, "timestamp": "2026-11-20T09:09:00Z"},
            {"type": "api-request-blob", "sessionId": "s-claude", "message": {"role": "user", "content": SENTINEL + ' "type":"user"'}},
        ]

    def test_claude_turn_origins_calls_and_durations_without_content(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            write_lines(self.roots(config)["wsl_claude"] / "project" / "11111111-1111-1111-1111-111111111111.jsonl", self.claude_fixture())
            connection = self.collect(config, dt.datetime(2026, 11, 20, 10, tzinfo=UTC))
            turns = {row["native_turn_id"]: dict(row) for row in connection.execute("SELECT * FROM signal_turns")}
            session = dict(connection.execute("SELECT * FROM signal_sessions").fetchone())
            store_bytes = (root / "state" / observatory.STORE_NAME).read_bytes()
            connection.close()
        self.assertNotIn(SENTINEL.encode(), store_bytes)
        human = turns["p-u1"]
        self.assertEqual((human["origin"], human["origin_source"], human["client"], human["client_platform"]),
                         ("human", "turnOrigin", "claude-desktop", "desktop_app"))
        self.assertEqual((human["model_calls"], human["tool_calls"], human["model"]), (2, 1, "claude-opus-5-5"))
        self.assertEqual(json.loads(human["models_json"]), ["claude-opus-5-5", "claude-fable-5-2"])
        self.assertEqual((human["duration_ms"], human["duration_source"]), (9000, "derived_last_model_response"))
        self.assertEqual((turns["p-u2"]["origin"], turns["p-u2"]["api_errors"]), ("sdk", 1))
        self.assertEqual((turns["p-u3"]["origin"], turns["p-u3"]["sidechain"]), ("subagent", 1))
        self.assertEqual(turns["p-u4"]["origin"], "interactive_unattributed")
        self.assertEqual(len(turns), 4)  # the tool result is not a turn
        self.assertEqual((session["compactions_auto"], session["compaction_pre_tokens"], session["pr_links"]), (1, 900, 1))
        self.assertEqual(session["model_switches"], 2)  # opus -> fable -> opus on the main chain; sidechain excluded

    def test_claude_origin_uses_observed_fields_and_sdk_delivery_is_not_automation(self) -> None:
        # The desktop app delivers typed prompts through the SDK, so promptSource
        # "sdk" alone never makes a turn automated; origin.kind and typed/queued do decide.
        cases = {
            "h-kind": ({"origin": {"kind": "human"}, "promptSource": "sdk"}, "human", "origin.kind"),
            "t-kind": ({"origin": {"kind": "task-notification"}, "promptSource": "sdk"}, "task_notification", "origin.kind"),
            "sdk-desktop": ({"promptSource": "sdk"}, "interactive_unattributed", "entrypoint"),
            "typed": ({"promptSource": "typed", "entrypoint": "cli"}, "human", "promptSource"),
            "queued": ({"promptSource": "queued", "entrypoint": "cli"}, "human", "promptSource"),
            "system": ({"promptSource": "system"}, "system", "promptSource"),
            "auto": ({"turnOrigin": "auto_continuation", "promptSource": "sdk"}, "continuation", "turnOrigin"),
            "headless": ({"entrypoint": "sdk-cli", "promptSource": "sdk"}, "sdk", "entrypoint"),
        }
        for name, (fields, origin, source) in cases.items():
            record = claude_prompt(name, "2026-11-20T09:00:00Z", origin=None)
            record.update(fields)
            with self.subTest(name=name):
                self.assertEqual(signals._claude_origin(record), (origin, source))

    def test_appended_lines_resume_and_replay_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            path = self.roots(config)["wsl_claude"] / "project" / "22222222-2222-2222-2222-222222222222.jsonl"
            rows = self.claude_fixture()
            write_lines(path, rows[:3])
            now = dt.datetime(2026, 11, 20, 10, tzinfo=UTC)
            connection = self.collect(config, now)
            first = connection.execute("SELECT model_calls, ended_at FROM signal_turns").fetchall()
            connection.close()
            write_lines(path, rows)  # the same bytes plus appended lines
            connection = self.collect(config, now + dt.timedelta(minutes=15))
            resumed = {row["native_turn_id"]: dict(row) for row in connection.execute("SELECT * FROM signal_turns")}
            connection.close()
            # Replay: a second unchanged collection and a forced full re-read agree.
            connection = self.collect(config, now + dt.timedelta(minutes=30))
            connection.execute("DELETE FROM signal_files")
            connection.commit()
            connection.close()
            connection = self.collect(config, now + dt.timedelta(minutes=45))
            replayed = {row["native_turn_id"]: dict(row) for row in connection.execute("SELECT * FROM signal_turns")}
            counts = connection.execute("SELECT count(*) FROM signal_turns").fetchone()[0]
            connection.close()
        self.assertEqual([tuple(row) for row in first], [(1, "2026-11-20T09:00:06Z")])
        self.assertEqual(resumed["p-u1"]["model_calls"], 2)
        self.assertEqual(resumed, replayed)
        self.assertEqual(counts, 4)

    def test_mirrored_and_resumed_copies_count_one_turn(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            rows = self.claude_fixture()
            name = "33333333-3333-3333-3333-333333333333.jsonl"
            write_lines(self.roots(config)["wsl_claude"] / "project" / name, rows)
            write_lines(self.roots(config)["windows_claude"] / "project" / name, rows)
            connection = self.collect(config, dt.datetime(2026, 11, 20, 10, tzinfo=UTC))
            raw = connection.execute("SELECT count(*) FROM signal_turns").fetchone()[0]
            unique = connection.execute(f"SELECT count(*) FROM ({signals.DEDUP_TURNS})").fetchone()[0]
            census = signals.census(connection)
            connection.close()
        self.assertEqual((raw, unique), (8, 4))
        month = census["turns"][0]
        self.assertEqual((month["turns"], month["human"], month["subagent"], month["automated"]), (4, 1, 1, 1))

    def test_codex_turns_origin_abort_lineage_and_single_call_source(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            base = self.roots(config)["wsl_codex"] / "2026" / "11" / "20"
            write_lines(base / "rollout-parent.jsonl", codex_session("thread-parent") + codex_turn("turn-a", 1) + codex_turn("turn-b", 2, user=False, aborted=True))
            write_lines(base / "rollout-child.jsonl", codex_session("thread-child", source={"subagent": {"thread_spawn": {}}}, fork="thread-parent")
                        + codex_turn("turn-c", 3, user=True, parent="turn-a"))
            write_lines(base / "rollout-exec.jsonl", codex_session("thread-exec", originator="codex_exec", source="exec") + codex_turn("turn-d", 4))
            connection = self.collect(config, dt.datetime(2026, 11, 20, 11, tzinfo=UTC))
            turns = {row["native_turn_id"]: dict(row) for row in connection.execute("SELECT * FROM signal_turns")}
            sessions = {row["session_id"]: dict(row) for row in connection.execute("SELECT * FROM signal_sessions")}
            store_bytes = (root / "state" / observatory.STORE_NAME).read_bytes()
            connection.close()
        self.assertNotIn(SENTINEL.encode(), store_bytes)
        self.assertEqual((turns["turn-a"]["origin"], turns["turn-a"]["model_calls"], turns["turn-a"]["tool_calls"]), ("human", 2, 1))
        self.assertEqual((turns["turn-a"]["duration_ms"], turns["turn-a"]["duration_source"], turns["turn-a"]["ttft_ms"]),
                         (29000, "provider_duration_ms", 1200))
        self.assertEqual((turns["turn-a"]["effort"], turns["turn-a"]["client"]), ("xhigh", "Codex_Desktop"))
        self.assertEqual((turns["turn-b"]["origin"], turns["turn-b"]["aborted"], turns["turn-b"]["abort_reason"]),
                         ("continuation", 1, "interrupted"))
        self.assertEqual((turns["turn-c"]["origin"], turns["turn-c"]["parent_turn_id"]), ("subagent", "turn-a"))
        self.assertEqual(turns["turn-d"]["origin"], "automated")
        self.assertEqual((sessions["thread-child"]["lineage_kind"], sessions["thread-child"]["parent_session_id"]),
                         ("subagent", "thread-parent"))
        self.assertEqual(sessions["thread-parent"]["aborted_turns"], 1)

    def test_codex_late_event_for_an_earlier_turn_updates_it_in_place(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            first = codex_turn("turn-x", 1)
            completion = first.pop()  # deliver turn-x's completion after turn-y has started
            rows = codex_session("thread-late") + first + codex_turn("turn-y", 2)[:2] + [completion] + codex_turn("turn-y", 2)[2:]
            write_lines(self.roots(config)["wsl_codex"] / "2026" / "11" / "20" / "rollout-late.jsonl", rows)
            connection = self.collect(config, dt.datetime(2026, 11, 20, 11, tzinfo=UTC))
            turns = {row["native_turn_id"]: dict(row) for row in connection.execute("SELECT * FROM signal_turns")}
            connection.close()
        self.assertEqual((turns["turn-x"]["model_calls"], turns["turn-x"]["tool_calls"], turns["turn-x"]["duration_ms"]), (2, 1, 29000))
        self.assertEqual((turns["turn-y"]["model_calls"], turns["turn-y"]["duration_ms"]), (2, 29000))

    def test_budget_defers_without_losing_cursor_and_disable_is_honoured(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            write_lines(self.roots(config)["wsl_claude"] / "project" / "44444444-4444-4444-4444-444444444444.jsonl", self.claude_fixture())
            observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), dt.datetime(2026, 11, 20, 10, tzinfo=UTC))
            connection = observatory.connect_store(root / "state" / observatory.STORE_NAME)
            connection.execute("DELETE FROM signal_files")
            connection.execute("DELETE FROM signal_turns")
            connection.commit()
            deferred = signals.collect(connection, config, dt.datetime(2026, 11, 20, 10, 5, tzinfo=UTC), budget_seconds=0.0)
            resumed = signals.collect(connection, config, dt.datetime(2026, 11, 20, 10, 6, tzinfo=UTC), budget_seconds=30.0)
            turns = connection.execute("SELECT count(*) FROM signal_turns").fetchone()[0]
            config["observatory"]["signals"] = {"enabled": False}  # type: ignore[index]
            disabled = signals.collect(connection, config, dt.datetime(2026, 11, 20, 10, 7, tzinfo=UTC))
            connection.close()
        self.assertEqual((deferred["status"], deferred["backlog"]), ("partial", 1))
        self.assertEqual((resumed["status"], turns), ("ok", 4))
        self.assertEqual(disabled, {"status": "disabled"})

    def test_pruned_transcript_keeps_rows_and_stops_being_a_candidate(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            path = self.roots(config)["wsl_claude"] / "project" / "66666666-6666-6666-6666-666666666666.jsonl"
            write_lines(path, self.claude_fixture())
            now = dt.datetime(2026, 11, 20, 10, tzinfo=UTC)
            # The usage scan knew this file before the signal pass existed.
            config["observatory"]["signals"] = {"enabled": False}  # type: ignore[index]
            self.collect(config, now).close()
            path.unlink()
            config["observatory"]["signals"] = {"enabled": True}  # type: ignore[index]
            connection = self.collect(config, now + dt.timedelta(minutes=15))
            first = json.loads(connection.execute("SELECT value FROM meta WHERE key='signals_last_run'").fetchone()[0])
            connection.close()
            connection = self.collect(config, now + dt.timedelta(minutes=30))
            second = json.loads(connection.execute("SELECT value FROM meta WHERE key='signals_last_run'").fetchone()[0])
            kept = connection.execute("SELECT count(*) FROM signal_turns").fetchone()[0]
            status = connection.execute("SELECT status FROM signal_files").fetchone()[0]
            connection.close()
        self.assertEqual(first["counts"], {"source_missing": 1})
        self.assertEqual((second["candidates"], second["status"]), (0, "ok"))
        self.assertEqual((kept, status), (0, "source_missing"))  # nothing to keep: it was never read

    def test_rebuild_keeps_signal_rows_for_pruned_transcripts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            path = self.roots(config)["wsl_claude"] / "project" / "55555555-5555-5555-5555-555555555555.jsonl"
            write_lines(path, self.claude_fixture())
            now = dt.datetime(2026, 11, 20, 10, tzinfo=UTC)
            self.collect(config, now).close()
            path.unlink()
            observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now, rebuild=True)
            connection = sqlite3.connect(root / "state" / observatory.STORE_NAME)
            kept = connection.execute("SELECT count(*) FROM signal_turns").fetchone()[0]
            connection.close()
        self.assertEqual(kept, 4)


if __name__ == "__main__":
    unittest.main()
