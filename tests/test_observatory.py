from __future__ import annotations

import contextlib
import datetime as dt
import hashlib
import json
import sqlite3
import stat
import tempfile
import unittest
from pathlib import Path

import observatory


PROJECT_ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc


def write_lines(path: Path, rows: list[dict[str, object]], torn: dict[str, object] | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = b"".join((json.dumps(row, separators=(",", ":")) + "\n").encode() for row in rows)
    if torn is not None:
        payload += json.dumps(torn, separators=(",", ":")).encode()
    path.write_bytes(payload)


def claude_rows(session: str, message: str, cwd: str, *, model: str = "claude-opus-5") -> list[dict[str, object]]:
    return [
        {
            "timestamp": "2026-08-20T01:02:03Z",
            "sessionId": session,
            "cwd": cwd,
            "message": {
                "id": message,
                "model": model,
                "content": "UNIQUE_PRIVATE_MESSAGE_BODY",
                "usage": {
                    "input_tokens": 2,
                    "cache_creation_input_tokens": 7,
                    "cache_creation": {"ephemeral_5m_input_tokens": 3, "ephemeral_1h_input_tokens": 4},
                    "cache_read_input_tokens": 11,
                    "output_tokens": 5,
                },
            },
        }
    ]


def codex_rows(session: str, cwd: str, *, model: str = "gpt-5.6-sol") -> list[dict[str, object]]:
    return [
        {"timestamp": "2026-08-20T02:00:00Z", "type": "session_meta", "payload": {"id": session, "cwd": cwd, "cli_version": "fixture"}},
        {"timestamp": "2026-08-20T02:00:01Z", "type": "turn_context", "payload": {"model": model}},
        {
            "timestamp": "2026-08-20T02:00:02Z",
            "type": "event_msg",
            "payload": {
                "type": "token_count",
                "private_text": "UNIQUE_PRIVATE_CODE_BODY",
                "info": {
                    "total_token_usage": {"input_tokens": 20, "cached_input_tokens": 8, "output_tokens": 6, "reasoning_output_tokens": 2, "total_tokens": 26},
                    "last_token_usage": {"input_tokens": 20, "cached_input_tokens": 8, "output_tokens": 6, "reasoning_output_tokens": 2},
                },
            },
        },
    ]


def fixture_config(root: Path) -> dict[str, object]:
    state = root / "state"
    roots = []
    for root_id, vendor, host in (
        ("wsl_claude", "anthropic", "wsl"),
        ("wsl_codex", "openai", "wsl"),
        ("windows_claude", "anthropic", "windows"),
        ("windows_codex", "openai", "windows"),
    ):
        source = root / root_id
        source.mkdir(parents=True)
        roots.append({"root_id": root_id, "vendor": vendor, "host_os": host, "path": str(source), "backfill_timeout_seconds": 30, "incremental_timeout_seconds": 30})
    return {
        "schema_version": 2,
        "cache_root": str(state),
        "observatory": {"enabled": True, "roots": roots, "registry_paths": []},
    }


def loop_snapshot() -> dict[str, object]:
    return {
        "metrics": {
            "overview": {"accepted_rows": 3, "judge_rounds": 4, "judge_acceptance_rate": 0.5},
            "worth": {"accepted_features": 2},
            "ledger": {"rounds": [{"spec": "spec-a", "round": 1, "accepted": True}], "specs": [{"spec": "spec-a", "outcome": "accepted"}]},
            "tests": {"latest": {"hash": "abc123", "tests": 10, "failures": 0}},
            "efficacy": {"accepted_rows": 3, "publications": 1, "deploys": 1},
            "errors": {"proof_failures": 0, "incidents": 0},
        }
    }


class CanonicalizationTests(unittest.TestCase):
    def test_observed_cross_os_forms_canonicalize_to_one_identity(self) -> None:
        linux = "/" + "/".join(("home", "account", "Project"))
        slash = chr(92)
        unc_localhost = slash * 2 + slash.join(("wsl.localhost", "Distro", "home", "account", "Project"))
        unc_dollar = slash * 2 + slash.join(("wsl$", "Distro", "home", "account", "Project"))
        drive = "C:" + slash + slash.join(("Users", "Account", "Project"))
        mounted = "/" + "/".join(("mnt", "c", "users", "account", "project"))
        self.assertEqual(observatory.canonicalize_path(linux), observatory.canonicalize_path(unc_localhost))
        self.assertEqual(observatory.canonicalize_path(linux), observatory.canonicalize_path(unc_dollar))
        self.assertEqual(observatory.canonicalize_path(drive), observatory.canonicalize_path(mounted))

    def test_registry_precedes_ad_hoc_and_remote_is_never_guessed_local(self) -> None:
        salt = "a" * 64
        base = "/" + "/".join(("home", "account", "known"))
        registry = {
            "public": {"known": {"public_label": "known", "category": "fixture"}},
            "tail_rules": [],
            "mappings": [{"canonical_path": base, "project_id": "known", "match": "prefix", "public_label": "known", "category": "fixture"}],
        }
        known = observatory.resolve_project(base + "/worktree", "local/session.jsonl", registry, salt)
        unknown = observatory.resolve_project(base + "-other", "local/session.jsonl", registry, salt)
        remote = observatory.resolve_project(None, "ssh-fixture/session.jsonl", registry, salt)
        self.assertEqual(known["project_id"], "known")
        self.assertEqual(unknown["project_id"], "ad-hoc")
        self.assertTrue(str(unknown["candidate_code"]).startswith("proj-"))
        self.assertEqual(remote["project_id"], "remote")


class StoreTests(unittest.TestCase):
    def populate(self, root: Path, config: dict[str, object]) -> None:
        cwd = "/" + "/".join(("home", "account", "project"))
        slash = chr(92)
        windows_cwd = "C:" + slash + slash.join(("Users", "Account", "Project"))
        values = {row["root_id"]: Path(str(row["path"])) for row in config["observatory"]["roots"]}  # type: ignore[index]
        write_lines(values["wsl_claude"] / "project" / "one.jsonl", claude_rows("claude-wsl", "message-wsl", cwd))
        write_lines(values["windows_claude"] / "Project" / "two.jsonl", claude_rows("claude-windows", "message-windows", windows_cwd))
        write_lines(values["wsl_codex"] / "2026" / "08" / "20" / "one.jsonl", codex_rows("codex-wsl", cwd))
        write_lines(values["windows_codex"] / "2026" / "08" / "20" / "two.jsonl", codex_rows("codex-windows", windows_cwd))

    def test_windows_claude_known_paths_refresh_between_half_hour_discovery(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            self.populate(root, config)
            now = dt.datetime.now(UTC).replace(microsecond=0)
            first, first_roots = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            windows = root / "windows_claude"
            existing = windows / "Project" / "two.jsonl"
            write_lines(existing, claude_rows("claude-windows", "message-windows", "/fixture")
                        + claude_rows("claude-windows", "message-added", "/fixture"))
            write_lines(windows / "New" / "new.jsonl", claude_rows("new-session", "new-message", "/fixture"))
            second, roots = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now + dt.timedelta(minutes=15))
            win = next(row for row in roots if row["root_id"] == "windows_claude")
            self.assertEqual(win["strategy"], "known_claude_paths")
            self.assertEqual((win["files"], win["changed"]), (1, 1))
            self.assertEqual(second["totals"]["sessions"], first["totals"]["sessions"])
            third, roots = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now + dt.timedelta(minutes=30))
            win = next(row for row in roots if row["root_id"] == "windows_claude")
            self.assertEqual(win["strategy"], "periodic_claude_discovery")
            self.assertEqual(win["files"], 2)
            self.assertEqual(third["totals"]["sessions"], first["totals"]["sessions"] + 1)
            # A deliberate rebuild still enumerates every transcript.
            _, roots = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now + dt.timedelta(minutes=31), rebuild=True)
            self.assertEqual(next(row for row in roots if row["root_id"] == "windows_claude")["strategy"], "full_tree")

    def test_known_claude_reuses_one_fresh_metadata_read_without_reparsing(self) -> None:
        from unittest import mock
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            config = fixture_config(base)
            self.populate(base, config)
            now = dt.datetime.now(UTC).replace(microsecond=0)
            observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            selected = next(row for row in config["observatory"]["roots"] if row["root_id"] == "windows_claude")
            selected = {**selected, "path": Path(str(selected["path"]))}
            transcript = selected["path"] / "Project" / "two.jsonl"
            original_stat, stats = Path.stat, []
            def observed_stat(path, *args, **kwargs):
                if path == transcript:
                    stats.append(path)
                return original_stat(path, *args, **kwargs)
            connection = observatory.connect_store(Path(str(config["cache_root"])) / observatory.STORE_NAME)
            try:
                before = connection.execute("SELECT parser_state_json FROM source_files WHERE root_id='windows_claude'").fetchone()[0]
                with mock.patch.object(Path, "stat", observed_stat), mock.patch.object(
                        observatory.usage, "scan_claude_file", side_effect=AssertionError("unchanged file was reparsed")):
                    result = observatory.scan_one_root(connection, selected, Path(str(config["cache_root"])), now + dt.timedelta(minutes=15))
                self.assertEqual((result["strategy"], result["files"], result["changed"], result["reused"]), ("known_claude_paths", 1, 0, 1))
                self.assertEqual(len(stats), 1)
                self.assertEqual(connection.execute("SELECT parser_state_json FROM source_files WHERE root_id='windows_claude'").fetchone()[0], before)
            finally:
                connection.close()

    def test_known_claude_changed_and_missing_files_keep_original_parser_and_history(self) -> None:
        from unittest import mock
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            config = fixture_config(base)
            self.populate(base, config)
            now = dt.datetime.now(UTC).replace(microsecond=0)
            observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            selected = next(row for row in config["observatory"]["roots"] if row["root_id"] == "windows_claude")
            selected = {**selected, "path": Path(str(selected["path"]))}
            transcript = selected["path"] / "Project" / "two.jsonl"
            write_lines(transcript, claude_rows("claude-windows", "message-windows", "/fixture")
                        + claude_rows("claude-windows", "later-message", "/fixture"))
            connection = observatory.connect_store(Path(str(config["cache_root"])) / observatory.STORE_NAME)
            try:
                with mock.patch.object(observatory.usage, "scan_claude_file", wraps=observatory.usage.scan_claude_file) as parser:
                    result = observatory.scan_one_root(connection, selected, Path(str(config["cache_root"])), now + dt.timedelta(minutes=15))
                self.assertEqual((result["files"], result["changed"], result["reused"]), (1, 1, 0))
                self.assertEqual(parser.call_count, 1)
                before = connection.execute("SELECT parser_state_json FROM source_files WHERE root_id='windows_claude'").fetchone()[0]
                transcript.unlink()
                result = observatory.scan_one_root(connection, selected, Path(str(config["cache_root"])), now + dt.timedelta(minutes=20))
                self.assertEqual((result["files"], result["changed"], result["reused"]), (0, 0, 0))
                self.assertEqual(connection.execute("SELECT parser_state_json FROM source_files WHERE root_id='windows_claude'").fetchone()[0], before)
            finally:
                connection.close()

    def test_known_claude_metadata_timeout_keeps_marker_and_parser_state(self) -> None:
        from unittest import mock
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            config = fixture_config(base)
            self.populate(base, config)
            now = dt.datetime.now(UTC).replace(microsecond=0)
            observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            selected = next(row for row in config["observatory"]["roots"] if row["root_id"] == "windows_claude")
            selected = {**selected, "path": Path(str(selected["path"]))}
            transcript = selected["path"] / "Project" / "two.jsonl"
            original_stat = Path.stat
            def interrupted_stat(path, *args, **kwargs):
                if path == transcript:
                    raise observatory.usage.ScanTimeout("injected metadata deadline")
                return original_stat(path, *args, **kwargs)
            connection = observatory.connect_store(Path(str(config["cache_root"])) / observatory.STORE_NAME)
            try:
                marker = connection.execute("SELECT value FROM meta WHERE key='claude_discovery:windows_claude'").fetchone()[0]
                before = connection.execute("SELECT parser_state_json FROM source_files WHERE root_id='windows_claude'").fetchone()[0]
                with mock.patch.object(Path, "stat", interrupted_stat):
                    result = observatory.scan_one_root(connection, selected, Path(str(config["cache_root"])), now + dt.timedelta(minutes=15))
                self.assertEqual(result["status"], "timeout")
                self.assertEqual(connection.execute("SELECT value FROM meta WHERE key='claude_discovery:windows_claude'").fetchone()[0], marker)
                self.assertEqual(connection.execute("SELECT parser_state_json FROM source_files WHERE root_id='windows_claude'").fetchone()[0], before)
            finally:
                connection.close()

    def test_append_after_metadata_observation_is_detected_on_next_tick(self) -> None:
        from unittest import mock
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            config = fixture_config(base)
            self.populate(base, config)
            now = dt.datetime.now(UTC).replace(microsecond=0)
            observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            selected = next(row for row in config["observatory"]["roots"] if row["root_id"] == "windows_claude")
            selected = {**selected, "path": Path(str(selected["path"]))}
            transcript = selected["path"] / "Project" / "two.jsonl"
            observe = observatory._known_claude_metadata
            def append_after(paths, metadata):
                result = observe(paths, metadata)
                write_lines(transcript, claude_rows("claude-windows", "message-windows", "/fixture")
                            + claude_rows("claude-windows", "later-message", "/fixture"))
                return result
            connection = observatory.connect_store(Path(str(config["cache_root"])) / observatory.STORE_NAME)
            try:
                with mock.patch.object(observatory, "_known_claude_metadata", append_after):
                    first = observatory.scan_one_root(connection, selected, Path(str(config["cache_root"])), now + dt.timedelta(minutes=15))
                self.assertEqual((first["changed"], first["reused"]), (0, 1))
                later = observatory.scan_one_root(connection, selected, Path(str(config["cache_root"])), now + dt.timedelta(minutes=16))
                self.assertEqual((later["changed"], later["reused"]), (1, 0))
                stable = observatory.scan_one_root(connection, selected, Path(str(config["cache_root"])), now + dt.timedelta(minutes=17))
                self.assertEqual((stable["changed"], stable["reused"]), (0, 1))
            finally:
                connection.close()

    def test_failed_windows_claude_discovery_does_not_advance_the_marker(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            config = fixture_config(base)
            self.populate(base, config)
            now = dt.datetime.now(UTC).replace(microsecond=0)
            observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            selected = next(row for row in config["observatory"]["roots"] if row["root_id"] == "windows_claude")
            selected = {**selected, "path": Path(str(selected["path"]))}
            write_lines(selected["path"] / "New" / "new.jsonl", claude_rows("new", "new", "/fixture"))
            connection = observatory.connect_store(Path(str(config["cache_root"])) / observatory.STORE_NAME)
            try:
                prior = connection.execute("SELECT value FROM meta WHERE key='claude_discovery:windows_claude'").fetchone()[0]
                with self.assertRaises(observatory.ObservatoryError):
                    observatory.scan_one_root(connection, selected, Path(str(config["cache_root"])), now + dt.timedelta(minutes=30), fault_after_files=1)
                self.assertEqual(connection.execute("SELECT value FROM meta WHERE key='claude_discovery:windows_claude'").fetchone()[0], prior)
                resumed = observatory.scan_one_root(connection, selected, Path(str(config["cache_root"])), now + dt.timedelta(minutes=45))
                self.assertEqual((resumed["strategy"], resumed["files"]), ("periodic_claude_discovery", 2))
            finally:
                connection.close()

    def test_four_roots_transactional_incremental_and_metadata_only(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            self.populate(root, config)
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            first, roots = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            second, second_roots = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now + dt.timedelta(minutes=1))
            store_path = Path(str(config["cache_root"])) / observatory.STORE_NAME
            raw_store = store_path.read_bytes()
            connection = observatory.connect_store(store_path)
            try:
                cursors = connection.execute("SELECT count(*) FROM source_files WHERE cursor_offset>0").fetchone()[0]
                session_rows = connection.execute("SELECT count(*) FROM sessions").fetchone()[0]
            finally:
                connection.close()
        self.assertEqual({item["root_id"] for item in roots}, {"wsl_claude", "wsl_codex", "windows_claude", "windows_codex"})
        self.assertEqual(first["totals"]["sessions"], 4)
        self.assertEqual(first["by_host_os"]["wsl"]["sessions"], 2)
        self.assertEqual(first["by_host_os"]["windows"]["sessions"], 2)
        self.assertEqual(first["by_vendor"]["anthropic"]["tokens"], 50)
        self.assertEqual(first["by_vendor"]["openai"]["tokens"], 52)
        self.assertEqual(first["loop_headline"]["judge_rounds"], 4)
        self.assertEqual(second["store"]["semantic_digest"], first["store"]["semantic_digest"])
        self.assertTrue(all(item["changed"] == 0 for item in second_roots))
        self.assertEqual(cursors, 4)
        self.assertEqual(session_rows, 4)
        self.assertNotIn(b"UNIQUE_PRIVATE_MESSAGE_BODY", raw_store)
        self.assertNotIn(b"UNIQUE_PRIVATE_CODE_BODY", raw_store)

    def test_cross_os_duplicate_event_is_counted_once(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            roots = {row["root_id"]: Path(str(row["path"])) for row in config["observatory"]["roots"]}  # type: ignore[index]
            cwd = "/" + "/".join(("home", "account", "same"))
            rows = claude_rows("same-session", "same-message", cwd)
            write_lines(roots["wsl_claude"] / "one" / "same.jsonl", rows)
            write_lines(roots["windows_claude"] / "two" / "same.jsonl", rows)
            summary, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), dt.datetime(2026, 8, 20, 3, tzinfo=UTC))
        self.assertEqual(summary["observations"], {"raw": 2, "unique": 1, "deduplicated": 1})
        self.assertEqual(summary["totals"]["sessions"], 1)
        self.assertEqual(summary["by_vendor"]["anthropic"]["tokens"], 25)

    def test_repeated_cumulative_snapshot_inside_one_rollout_is_idempotent(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            roots = {row["root_id"]: Path(str(row["path"])) for row in config["observatory"]["roots"]}  # type: ignore[index]
            rows = codex_rows("repeated-session", "/fixture")
            rows.append(dict(rows[-1]))
            write_lines(roots["wsl_codex"] / "2026" / "08" / "20" / "repeat.jsonl", rows)
            summary, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), dt.datetime(2026, 8, 20, 3, tzinfo=UTC), rebuild=True)
        self.assertEqual(summary["observations"], {"raw": 1, "unique": 1, "deduplicated": 0})
        self.assertEqual(summary["by_vendor"]["openai"]["tokens"], 26)

    def test_interrupted_root_transaction_rolls_back(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            self.populate(root, config)
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            store_path = Path(str(config["cache_root"])) / observatory.STORE_NAME
            connection = observatory.connect_store(store_path)
            before = connection.execute("SELECT count(*) FROM usage_observations").fetchone()[0]
            root_spec = observatory.configured_roots(config)[0]
            source = Path(root_spec["path"]) / "project" / "one.jsonl"
            source.write_bytes(source.read_bytes() + (json.dumps(claude_rows("claude-wsl", "message-new", "/fixture")[0]) + "\n").encode())
            with self.assertRaises(observatory.ObservatoryError):
                observatory.scan_one_root(connection, root_spec, Path(str(config["cache_root"])), now, fault_after_files=1)
            after = connection.execute("SELECT count(*) FROM usage_observations").fetchone()[0]
            connection.close()
        self.assertEqual(after, before)

    def test_native_compaction_cross_root_dedup_and_passive_consumer_agree(self) -> None:
        import consumer
        from tests.test_usage import CodexAccountingRepairTests

        fixture = CodexAccountingRepairTests()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            roots = {row["root_id"]: Path(str(row["path"])) for row in config["observatory"]["roots"]}
            rows = fixture.header() + fixture.scenario()
            copied = json.loads(json.dumps(rows))
            # Response identity, rather than its copied observation time, owns compaction dedup.
            for row in copied:
                if row["type"] == "token_usage_record" and row["payload"]["response_id"] == "compact-one":
                    row["timestamp"] = "2026-08-20T01:00:12Z"
            write_lines(roots["wsl_codex"] / "native.jsonl", rows)
            write_lines(roots["windows_codex"] / "native-copy.jsonl", copied)
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            summary, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            state = Path(str(config["cache_root"]))
            observatory.finish_run(state, None, "success", "ok")
            store = state / observatory.STORE_NAME
            before = (store.read_bytes(), store.stat().st_mtime_ns)
            scope = {"days": 7, "sessions": [["openai", fixture.SESSION]]}
            view = consumer.consumer_view(PROJECT_ROOT, state, scope, now=now)
            repeated = consumer.consumer_view(PROJECT_ROOT, state, scope, now=now)
            self.assertEqual((store.read_bytes(), store.stat().st_mtime_ns), before)
            self.assertEqual(view["sessions"], repeated["sessions"])
            self.assertEqual(view["sessions"][0]["tokens"], 295)
            self.assertEqual(view["sessions"][0]["unpriced_tokens"], 295)
            self.assertEqual(view["sessions"][0]["linkage"], "unattributed")
            self.assertEqual(view["period"]["totals"]["tokens"], 295)
            self.assertEqual(summary["observations"], {"raw": 6, "unique": 3, "deduplicated": 3})
            self.assertEqual(summary["totals"]["sessions"], 1)
            self.assertEqual(summary["by_vendor"]["openai"]["tokens"], 295)
            self.assertEqual(summary["by_vendor"]["openai"]["unpriced_tokens"], 295)

    def test_native_parser_upgrade_replaces_old_rows_without_store_rebuild(self) -> None:
        from tests.test_usage import CodexAccountingRepairTests

        fixture = CodexAccountingRepairTests()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            source = next(Path(str(row["path"])) for row in config["observatory"]["roots"] if row["root_id"] == "wsl_codex")
            write_lines(source / "native.jsonl", fixture.header() + fixture.scenario())
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            state = Path(str(config["cache_root"]))
            connection = observatory.connect_store(state / observatory.STORE_NAME)
            root_spec = next(row for row in observatory.configured_roots(config) if row["root_id"] == "wsl_codex")
            try:
                old = json.loads(connection.execute("SELECT parser_state_json FROM source_files").fetchone()[0])
                old.pop("codex_parser_version", None)
                old["turns"] = [
                    ["2026-08-20", "2026-08-20T01:00:03+00:00", fixture.MODEL, 100, 40, 0, 20, 8, 120],
                    ["2026-08-20", "2026-08-20T01:00:06+00:00", fixture.MODEL, 100, 40, 0, 20, 8, 120],
                ]
                with connection:
                    observatory.upsert_source_file(connection, root_spec, "native.jsonl", old, now.isoformat())
                before = connection.execute("SELECT parser_state_json FROM source_files").fetchone()[0]
                before_rows = [tuple(row) for row in connection.execute("SELECT * FROM usage_observations ORDER BY event_id")]
                with self.assertRaises(observatory.ObservatoryError):
                    observatory.scan_one_root(connection, root_spec, state, now, fault_after_files=1)
                self.assertEqual(connection.execute("SELECT parser_state_json FROM source_files").fetchone()[0], before)
                self.assertEqual([tuple(row) for row in connection.execute("SELECT * FROM usage_observations ORDER BY event_id")], before_rows)
            finally:
                connection.close()
            corrected, scans = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            scan = next(row for row in scans if row["root_id"] == "wsl_codex")
            self.assertEqual(scan["changed"], 1)
            self.assertEqual(scan["cursor_resets"], 1)
            self.assertEqual(corrected["by_vendor"]["openai"]["tokens"], 295)
            unchanged, scans = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            self.assertEqual(unchanged["totals"], corrected["totals"])
            self.assertTrue(all(row["changed"] == 0 for row in scans))

    def test_missing_compaction_usage_is_partial_and_session_is_not_observed(self) -> None:
        import consumer
        from tests.test_usage import CodexAccountingRepairTests

        fixture = CodexAccountingRepairTests()
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            source = next(Path(str(row["path"])) for row in config["observatory"]["roots"] if row["root_id"] == "wsl_codex")
            path = source / "native.jsonl"
            rows = fixture.header() + [fixture.compact(2, "missing"), fixture.response(3, "missing", None)]
            write_lines(path, rows)
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            _, scans = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            self.assertEqual(next(row for row in scans if row["root_id"] == "wsl_codex")["status"], "partial")
            view = consumer.consumer_view(PROJECT_ROOT, Path(str(config["cache_root"])), {"sessions": [["openai", fixture.SESSION]]}, now=now)
            self.assertEqual(view["sessions"][0]["status"], "not-observed")
            self.assertNotIn("tokens", view["sessions"][0])
            write_lines(path, rows + [fixture.response(4, "missing", fixture.counter(30, 4))])
            summary, scans = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            self.assertEqual(next(row for row in scans if row["root_id"] == "wsl_codex")["status"], "ok")
            self.assertEqual(summary["by_vendor"]["openai"]["tokens"], 34)

    def test_rebuild_equals_incremental_semantically(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            self.populate(root, config)
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            incremental, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            rebuilt, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now, rebuild=True)
        self.assertEqual(rebuilt["store"]["semantic_digest"], incremental["store"]["semantic_digest"])
        self.assertEqual(rebuilt["totals"], incremental["totals"])

    def test_rebuild_retains_usage_whose_provider_transcript_was_pruned(self) -> None:
        # Providers delete old transcripts (Claude Code's cleanup period, Codex
        # rotation). The canonical store is then the only retained copy, so a
        # rebuild must carry those rows forward instead of shrinking history.
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            self.populate(root, config)
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            incremental, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            (root / "wsl_claude" / "project" / "one.jsonl").unlink()
            (root / "windows_codex" / "2026" / "08" / "20" / "two.jsonl").unlink()
            rebuilt, roots = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now, rebuild=True)
            store = sqlite3.connect(root / "state" / observatory.STORE_NAME)
            try:
                retained = store.execute("SELECT count(*) FROM source_files").fetchone()[0]
                missing = dict(store.execute("SELECT root_id, missing_cached FROM source_roots"))
            finally:
                store.close()
        self.assertEqual(rebuilt["totals"], incremental["totals"])
        self.assertEqual(retained, 4)
        self.assertEqual((missing["wsl_claude"], missing["windows_codex"]), (1, 1))
        self.assertEqual({row["root_id"]: row["status"] for row in roots}["wsl_claude"], "partial")

    def test_absent_roots_are_named_and_unknown_models_remain_unpriced(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            specs = config["observatory"]["roots"]  # type: ignore[index]
            present = Path(str(specs[0]["path"]))
            write_lines(present / "one" / "one.jsonl", claude_rows("unknown-session", "unknown-message", "/fixture", model="future-model"))
            for spec in specs[1:]:
                Path(str(spec["path"])).rmdir()
            summary, roots = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), dt.datetime(2026, 8, 20, 3, tzinfo=UTC))
        self.assertEqual(sum(item["status"] == "absent" for item in roots), 3)
        self.assertEqual(summary["by_vendor"]["anthropic"]["cost_usd"], 0.0)
        self.assertEqual(summary["by_vendor"]["anthropic"]["unpriced_tokens"], 25)

    def test_absent_windows_mount_degrades_named_without_losing_wsl_collection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            roots = {row["root_id"]: Path(str(row["path"])) for row in config["observatory"]["roots"]}  # type: ignore[index]
            cwd = "/" + "/".join(("home", "account", "project"))
            write_lines(roots["wsl_claude"] / "one" / "one.jsonl", claude_rows("wsl-a", "message-a", cwd))
            write_lines(roots["wsl_codex"] / "2026" / "08" / "20" / "one.jsonl", codex_rows("wsl-o", cwd))
            roots["windows_claude"].rmdir()
            roots["windows_codex"].rmdir()
            summary, results = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), dt.datetime(2026, 8, 20, 3, tzinfo=UTC))
        statuses = {row["root_id"]: row["status"] for row in results}
        self.assertEqual(statuses["windows_claude"], "absent")
        self.assertEqual(statuses["windows_codex"], "absent")
        self.assertEqual(summary["by_host_os"]["wsl"]["sessions"], 2)
        self.assertEqual(summary["by_host_os"]["windows"]["sessions"], 0)

    def test_corrupted_store_cursor_state_resets_without_double_counting(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            self.populate(root, config)
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            before, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            store_path = Path(str(config["cache_root"])) / observatory.STORE_NAME
            connection = observatory.connect_store(store_path)
            with connection:
                connection.execute("UPDATE source_files SET parser_state_json='{' WHERE root_id='wsl_claude'")
            connection.close()
            after, roots = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now + dt.timedelta(minutes=1))
        result = next(row for row in roots if row["root_id"] == "wsl_claude")
        self.assertGreaterEqual(result["cursor_resets"], 1)
        self.assertEqual(after["totals"], before["totals"])

    def test_schema_migrates_from_empty_as_found_layout(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "store.sqlite3"
            sqlite3.connect(path).close()
            connection = observatory.connect_store(path)
            try:
                version = connection.execute("PRAGMA user_version").fetchone()[0]
                tables = {row[0] for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            finally:
                connection.close()
        self.assertEqual(version, observatory.STORE_SCHEMA_VERSION)
        self.assertTrue({"source_files", "usage_observations", "sessions", "projects", "daily_rollups"} <= tables)

    def test_run_reads_success_only_after_outputs_are_finalized(self) -> None:
        import consumer

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            self.populate(root, config)
            state = Path(str(config["cache_root"]))
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            summary, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            run_id = summary["run_id"]
            connection = consumer.open_read_only(state / observatory.STORE_NAME)
            try:
                rows = connection.execute("SELECT run_id, status, detail_code FROM runs ORDER BY run_id").fetchall()
                self.assertEqual([(r["run_id"], r["status"], r["detail_code"]) for r in rows], [(run_id, "collected", "outputs_pending")])
                self.assertEqual(consumer.generation(connection)["status"], "never-collected")
                self.assertTrue(observatory.finish_run(state, run_id, "failure", "outputs_failed:schema_missing_projects"))
                self.assertEqual(consumer.generation(connection)["status"], "never-collected")
                failed = consumer.collection_view(connection)
                self.assertEqual((failed["status"], failed["last_error"]), ("failure", "outputs_failed:schema_missing_projects"))
                self.assertIsInstance(failed["observed_at"], str)
                second, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now + dt.timedelta(minutes=30))
                self.assertTrue(observatory.finish_run(state, None, "success", "ok"))  # None finalizes the pending run
                self.assertFalse(observatory.finish_run(state, None, "success", "ok"))  # nothing left pending
                generation = consumer.generation(connection)
                self.assertEqual((generation["run_id"], generation["status"]), (second["run_id"], "ok"))
                self.assertEqual(consumer.collection_view(connection)["status"], "success")
                self.assertEqual(connection.execute("SELECT status FROM runs WHERE run_id=?", (run_id,)).fetchone()[0], "failure")
            finally:
                connection.close()

    def test_loop_history_survives_an_unavailable_and_uncached_loop_source(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            store = observatory.connect_store(Path(temporary) / "state" / "observatory.sqlite3")
            try:
                observatory.ingest_loop_snapshot(store, loop_snapshot())
                tables = ("loop_rounds", "loop_specs", "test_runs", "publications", "incidents")
                before = {table: [tuple(row) for row in store.execute(f"SELECT * FROM {table} ORDER BY 1")] for table in tables}
                self.assertEqual(len(before["loop_rounds"]), 1)
                absent = {
                    "sources": {"suite_state": {"status": "absent", "available": False, "skips": [{"reason": "root_missing", "count": 1}]}},
                    "metrics": {"ledger": {"rounds": [], "specs": []}, "overview": {}},
                }
                observatory.ingest_loop_snapshot(store, absent)
                self.assertEqual({table: [tuple(row) for row in store.execute(f"SELECT * FROM {table} ORDER BY 1")] for table in tables}, before)
                historical = {**loop_snapshot(), "sources": {"suite_state": {"status": "historical", "available": False, "skips": [{"reason": "cached_last_good", "count": 1}]}}}
                observatory.ingest_loop_snapshot(store, historical)
                self.assertEqual({table: [tuple(row) for row in store.execute(f"SELECT * FROM {table} ORDER BY 1")] for table in tables}, before)
            finally:
                store.close()

    def test_machine_layers_validate_manifest_reconcile_and_execute_join(self) -> None:
        # The desktop process points tempfile at DrvFS, whose permission bits
        # are synthetic; use the native Linux filesystem for this mode check.
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            self.populate(root, config)
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            summary, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            snapshot = loop_snapshot()
            snapshot.update({"generated_at": observatory.iso(now), "collection": {"date": "2026-08-20"}})
            snapshot["metrics"]["observatory"] = summary  # type: ignore[index]
            snapshot["metrics"]["attention"] = {  # type: ignore[index]
                "publication_enabled": True,
                "status": "available",
                "days": [
                    {
                        "schema_version": 1,
                        "date": "2026-08-19",
                        "project_id": "ad-hoc",
                        "attention_seconds": 90,
                        "interval_segments": 1,
                        "mode_seconds": {"plan": 0, "guide": 30, "review": 60, "rework": 0, "direct": 0},
                        "transitions_in": 0,
                        "source": "operator_timer",
                    }
                ],
            }
            output_root = root / "output"
            (output_root / "data" / "schema").mkdir(parents=True)
            for schema in (PROJECT_ROOT / "data" / "schema").glob("*.schema.json"):
                (output_root / "data" / "schema" / schema.name).write_bytes(schema.read_bytes())
            written = observatory.write_machine_layers(output_root, Path(str(config["cache_root"])), snapshot)
            manifest = json.loads((output_root / "data" / "machine" / "MANIFEST.json").read_text())
            for entry in manifest["datasets"]:
                path = output_root / entry["path"]
                rows = [json.loads(line) for line in path.read_text().splitlines()]
                schema = json.loads((output_root / entry["schema"]).read_text())
                self.assertEqual(len(rows), entry["rows"])
                self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), entry["sha256"])
                self.assertEqual([error for row in rows for error in observatory.validate_record(row, schema)], [])
            machine = output_root / "data" / "machine"
            projects = {row["project_id"]: row for row in map(json.loads, (machine / "projects.jsonl").read_text().splitlines())}
            attention_days = [row for row in map(json.loads, (machine / "attention_days.jsonl").read_text().splitlines())]
            sessions = [row for row in map(json.loads, (machine / "sessions.jsonl").read_text().splitlines()) if row["project_id"] in projects]
            public_sessions = (machine / "sessions.jsonl").read_text()
            local_sessions = (Path(str(config["cache_root"])) / "machine" / "sessions.jsonl").read_text()
            state_mode = stat.S_IMODE(Path(str(config["cache_root"])).stat().st_mode)
            store_mode = stat.S_IMODE((Path(str(config["cache_root"])) / observatory.STORE_NAME).stat().st_mode)
            local_mode = stat.S_IMODE((Path(str(config["cache_root"])) / "machine" / "sessions.jsonl").stat().st_mode)
        self.assertEqual(len(sessions), sum(item["sessions"] for item in projects.values()))
        self.assertEqual(attention_days[0]["attention_seconds"], 90)
        self.assertIn(attention_days[0]["project_id"], {row["project_code"] for row in projects.values()})
        self.assertEqual(next(row for row in manifest["datasets"] if row["dataset"] == "attention_days")["rows"], 1)
        self.assertTrue(snapshot["metrics"]["observatory"]["reconciliation"]["store_envelope_machine"]["attention_seconds"])  # type: ignore[index]
        self.assertEqual(snapshot["metrics"]["observatory"]["reconciliation"]["status"], "ok")  # type: ignore[index]
        self.assertTrue(any(path.name == "MANIFEST.json" for path in written))
        self.assertNotIn("raw_cwd", public_sessions)
        self.assertIn("raw_cwd", local_sessions)
        self.assertEqual((state_mode, store_mode, local_mode), (0o700, 0o600, 0o600))

    def test_disabled_snapshot_cannot_write_poisoned_attention_rows(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            root = Path(temporary)
            config = fixture_config(root)
            self.populate(root, config)
            now = dt.datetime(2026, 8, 20, 3, tzinfo=UTC)
            summary, _ = observatory.collect_observatory(config, PROJECT_ROOT, loop_snapshot(), now)
            snapshot = loop_snapshot()
            snapshot.update({"generated_at": observatory.iso(now), "collection": {"date": "2026-08-20"}})
            snapshot["metrics"]["observatory"] = summary  # type: ignore[index]
            snapshot["metrics"]["attention"] = {  # type: ignore[index]
                "publication_enabled": False,
                "status": "disabled",
                "days": [{"event_id": "must-not-publish", "path": "/private"}],
            }
            output_root = root / "output"
            (output_root / "data" / "schema").mkdir(parents=True)
            for schema in (PROJECT_ROOT / "data" / "schema").glob("*.schema.json"):
                (output_root / "data" / "schema" / schema.name).write_bytes(schema.read_bytes())
            observatory.write_machine_layers(output_root, Path(str(config["cache_root"])), snapshot)
            attention_path = output_root / "data" / "machine" / "attention_days.jsonl"
            attention_payload = attention_path.read_text(encoding="utf-8")
            manifest = json.loads((output_root / "data" / "machine" / "MANIFEST.json").read_text())
        self.assertEqual(attention_payload, "")
        entry = next(row for row in manifest["datasets"] if row["dataset"] == "attention_days")
        self.assertEqual(entry["rows"], 0)
        self.assertIn("completeness depends on operator timer use", entry["semantics"])

    def test_machine_writer_preserves_exact_closed_attention_line_bytes(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            root = Path(temporary)
            output_root = root / "output"
            state = root / "state"
            connection = observatory.connect_store(state / observatory.STORE_NAME)
            connection.close()
            (output_root / "data" / "schema").mkdir(parents=True)
            for schema in (PROJECT_ROOT / "data" / "schema").glob("*.schema.json"):
                (output_root / "data" / "schema" / schema.name).write_bytes(schema.read_bytes())
            (output_root / "projects.json").write_text(
                json.dumps({"projects": [{"project_id": "proj-safe", "public_label": "Approved project Ω"}]}),
                encoding="utf-8",
            )
            existing = {
                "source": "operator_timer",
                "transitions_in": 0,
                "mode_seconds": {"direct": 0, "rework": 0, "review": 0, "guide": 0, "plan": 60},
                "interval_segments": 1,
                "attention_seconds": 60,
                "project_id": "proj-safe",
                "date": "2026-08-18",
                "schema_version": 1,
            }
            existing_line = json.dumps(existing, ensure_ascii=True, separators=(", ", ": ")) + "\n"
            machine_root = output_root / "data" / "machine"
            machine_root.mkdir()
            attention_path = machine_root / "attention_days.jsonl"
            attention_path.write_text(existing_line, encoding="utf-8")
            added = {
                "schema_version": 1,
                "date": "2026-08-19",
                "project_id": "proj-safe",
                "attention_seconds": 120,
                "interval_segments": 1,
                "mode_seconds": {"plan": 0, "guide": 120, "review": 0, "rework": 0, "direct": 0},
                "transitions_in": 0,
                "source": "operator_timer",
            }
            snapshot = {
                "generated_at": "2026-08-20T12:00:00+00:00",
                "collection": {"date": "2026-08-20"},
                "metrics": {
                    "observatory": {
                        "totals": {"sessions": 0, "tokens": 0, "cost_usd": 0, "unpriced_tokens": 0}
                    },
                    "attention": {
                        "publication_enabled": True,
                        "status": "available",
                        "days": [existing, added],
                    },
                },
            }
            observatory.write_machine_layers(output_root, state, snapshot)
            lines = attention_path.read_text(encoding="utf-8").splitlines(keepends=True)
            snapshot["metrics"]["attention"] = {  # type: ignore[index]
                "publication_enabled": False,
                "status": "disabled",
                "days": [{"event_id": "must-not-publish", "path": "/private"}],
            }
            observatory.write_machine_layers(output_root, state, snapshot)
            disabled_lines = attention_path.read_text(encoding="utf-8").splitlines(keepends=True)
        self.assertEqual(lines[0], existing_line)
        self.assertEqual(json.loads(lines[1]), added)
        self.assertEqual(disabled_lines, lines)

    def test_registry_only_project_preserves_approved_human_label_join_key(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            root = Path(temporary)
            (root / "projects.json").write_text(
                json.dumps({"projects": [{"project_id": "proj-safe", "public_label": "Approved project Ω"}]}),
                encoding="utf-8",
            )
            public = {name: [] for name in observatory.DATASET_NAMES}
            local = {name: [] for name in observatory.DATASET_NAMES}
            observatory.add_registry_only_projects(root, public, local)
        self.assertEqual(public["projects"][0]["project_id"], "Approved project Ω")
        self.assertEqual(local["projects"][0]["internal_project_id"], "proj-safe")

    def test_attention_row_invariants_reject_private_fields_and_bad_mode_sum(self) -> None:
        row = {
            "schema_version": 1,
            "date": "2026-08-20",
            "project_id": "proj-safe",
            "attention_seconds": 9,
            "interval_segments": 1,
            "mode_seconds": {"plan": 2, "guide": 2, "review": 2, "rework": 2, "direct": 2},
            "transitions_in": 0,
            "source": "operator_timer",
            "event_id": "must-not-publish",
        }
        self.assertEqual(set(observatory.validate_attention_row(row)), {"attention_mode_sum", "attention_private_field"})



# AT13 fixtures: temporary git repositories, worktrees and clones; nothing outside a temporary directory.
FILING_NOW = dt.datetime(2026, 8, 21, 12, tzinfo=UTC)
FIXTURE_ORIGIN = "https://" + "fixture-user" + "@" + "Git.Example.test:8443/Owner/Registered.git"
FIXTURE_ORIGIN_SCP = "git" + "@" + "git.example.test:Owner/Registered"


def git(cwd: Path, *args: str) -> None:
    import os
    import subprocess

    environment = {**os.environ, "GIT_CONFIG_NOSYSTEM": "1", "GIT_AUTHOR_NAME": "Fixture", "GIT_COMMITTER_NAME": "Fixture",
                   "GIT_AUTHOR_EMAIL": "fixture" + "@" + "example.invalid", "GIT_COMMITTER_EMAIL": "fixture" + "@" + "example.invalid"}
    subprocess.run(["git", "-c", "core.hooksPath=/dev/null", "-c", "commit.gpgsign=false", "-c", "init.defaultBranch=main", *args],
                   cwd=cwd, check=True, capture_output=True, env=environment)


def make_repository(path: Path, origin: str | None = None, commits: int = 1) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    git(path, "init", "-q")
    for index in range(commits):
        (path / "file.txt").write_text(f"{index}\n", encoding="utf-8")
        git(path, "add", "file.txt")
        git(path, "commit", "-q", "-m", f"fixture {index}")
    if origin:
        git(path, "remote", "add", "origin", origin)
    return path


def claude_session(source: Path, relative: str, session: str, cwd: str | None, timestamp: str = "2026-08-20T01:02:03Z") -> None:
    rows = claude_rows(session, "message-" + session, cwd or "")
    rows[0]["timestamp"] = timestamp
    if cwd is None:
        rows[0].pop("cwd")
    write_lines(source / relative, rows)


class FilingTests(unittest.TestCase):
    """AT13: every session files under its repository's project; buckets only outside any repository."""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)
        self.config = fixture_config(self.base)
        self.roots = {row["root_id"]: Path(str(row["path"])) for row in self.config["observatory"]["roots"]}  # type: ignore[index]
        work = self.base / "work"
        self.registered = make_repository(work / "repos" / "privatealpha", FIXTURE_ORIGIN, commits=3)
        self.unregistered = make_repository(work / "repos" / "privatebeta", commits=2)
        self.clone = make_repository(work / "clones" / "privategamma", FIXTURE_ORIGIN_SCP)
        (work / "workspaces").mkdir(parents=True)
        self.worktree = work / "workspaces" / "run-1"
        git(self.registered, "worktree", "add", "-q", str(self.worktree), "-b", "run-1")
        self.automatic_worktree = work / "workspaces" / "run-2"
        git(self.unregistered, "worktree", "add", "-q", str(self.automatic_worktree), "-b", "run-2")
        self.home = work / "home-folder"
        self.scratch = work / "scratch"
        self.home.mkdir()
        self.scratch.mkdir()
        self.config["observatory"]["registry_paths"] = [  # type: ignore[index]
            {"path": str(self.registered), "project_id": "fixture-registered", "match": "prefix"}]
        (self.registered / "sub").mkdir()
        claude = self.roots["wsl_claude"]
        windows = self.roots["windows_claude"]
        claude_session(windows, "ssh-fixture-host/ssh-registered.jsonl", "ssh-registered", str(self.registered / "sub"))
        claude_session(windows, "ssh-fixture-host/ssh-worktree.jsonl", "ssh-worktree", str(self.automatic_worktree))
        claude_session(windows, "ssh-fixture-host/ssh-none.jsonl", "ssh-none", None)
        claude_session(windows, "ssh-fixture-host/ssh-scratch.jsonl", "ssh-scratch", str(self.scratch))
        claude_session(claude, "p/local-worktree.jsonl", "local-worktree", str(self.worktree))
        claude_session(claude, "p/local-clone.jsonl", "local-clone", str(self.clone))
        claude_session(claude, "p/local-unregistered.jsonl", "local-unregistered", str(self.unregistered))
        claude_session(claude, "p/local-home.jsonl", "local-home", str(self.home))
        claude_session(claude, "p/local-scratch.jsonl", "local-scratch", str(self.scratch))
        claude_session(claude, "p/local-none.jsonl", "local-none", None)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def collect(self, now: dt.datetime = FILING_NOW, *, rebuild: bool = False) -> dict[str, object]:
        summary, _roots = observatory.collect_observatory(self.config, PROJECT_ROOT, loop_snapshot(), now, rebuild=rebuild)
        return summary

    def store(self) -> sqlite3.Connection:
        connection = sqlite3.connect(Path(str(self.config["cache_root"])) / observatory.STORE_NAME)
        connection.row_factory = sqlite3.Row
        return connection

    def filed(self) -> dict[str, tuple[str, str]]:
        connection = self.store()
        try:
            # Keyed by transcript name: the collector derives a non-UUID file's session id.
            return {Path(str(row["relative_path"])).stem: (str(row["project_id"]), str(row["resolution"]))
                    for row in connection.execute("SELECT f.relative_path, s.project_id, s.resolution FROM sessions s "
                                                  "JOIN source_files f ON f.vendor=s.vendor AND f.session_id=s.session_id")}
        finally:
            connection.close()

    def test_sessions_file_under_their_repository_project(self) -> None:
        summary = self.collect()
        filed = self.filed()
        # Red on the base: remote, ad-hoc, ad-hoc, ad-hoc and an unregistered repository.
        self.assertEqual(filed["ssh-registered"], ("fixture-registered", "registry_rollup"))
        self.assertEqual(filed["local-worktree"], ("fixture-registered", "worktree"))
        self.assertEqual(filed["local-clone"], ("fixture-registered", "clone_origin"))
        automatic, resolution = filed["local-unregistered"]
        self.assertRegex(automatic, r"^proj-[0-9a-f]{8}$")
        self.assertEqual(resolution, "automatic")
        # An SSH session inside a worktree of an automatic repository follows the worktree.
        self.assertEqual(filed["ssh-worktree"], (automatic, "worktree"))
        # Limits: no usable folder and folders outside any repository keep their bucket.
        self.assertEqual(filed["ssh-none"], ("remote", "remote_source"))
        self.assertEqual(filed["ssh-scratch"], ("remote", "remote_source"))
        self.assertEqual(filed["local-none"], ("ad-hoc", "cwd_unavailable"))
        self.assertEqual(filed["local-home"], ("ad-hoc", "unregistered_cwd"))
        self.assertEqual(filed["local-scratch"], ("ad-hoc", "unregistered_cwd"))
        # Totals do not depend on filing: ten sessions of 25 tokens each.
        totals = summary["totals"]  # type: ignore[index]
        self.assertEqual((totals["sessions"], totals["tokens"]), (10, 250))  # type: ignore[index]
        connection = self.store()
        try:
            project_tokens = connection.execute("SELECT sum(tokens), sum(cost_usd) FROM projects").fetchone()
            session_cost = connection.execute("SELECT sum(cost_usd) FROM sessions").fetchone()[0]
            registered = {str(row[0]): row[1] for row in connection.execute("SELECT project_id, registered FROM projects")}
        finally:
            connection.close()
        self.assertEqual(project_tokens[0], 250)
        self.assertAlmostEqual(project_tokens[1], session_cost)
        self.assertAlmostEqual(totals["cost_usd"], session_cost, places=6)  # type: ignore[index]
        self.assertEqual(registered[automatic], 1)

    def test_recent_unregistered_repository_registers_automatically_and_anonymously(self) -> None:
        self.collect()
        connection = self.store()
        try:
            tables = {str(row[0]) for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertIn("automatic_projects", tables)  # red on the base: nothing registers a repository
            codes = [str(row[0]) for row in connection.execute("SELECT project_code FROM automatic_projects")]
            candidates = [row[0] for row in connection.execute("SELECT canonical_path FROM unregistered_candidates")]
            public, _local = observatory.machine_datasets(connection)
        finally:
            connection.close()
        self.assertEqual(len(codes), 1)
        # Only folders outside any repository remain unregistered candidates (beside the existing no-folder candidate).
        self.assertEqual(sorted(path for path in candidates if path), sorted([str(self.home), str(self.scratch)]))
        row = next(item for item in public["projects"] if item["project_code"] == codes[0])
        self.assertEqual((row["project_id"], row["public_label"]), (codes[0], None))
        text = json.dumps(public)
        for private in (str(self.base), "privatealpha", "privatebeta", "privategamma", "workspaces", "example.test", "Owner", "fixture-host"):
            self.assertNotIn(private, text)
        self.assertEqual(public["code_changes"], [])

    def test_followed_link_survives_a_deleted_worktree_and_a_rebuild(self) -> None:
        import shutil

        self.collect()
        before = self.filed()
        shutil.rmtree(self.automatic_worktree)
        shutil.rmtree(self.worktree)
        # A worktree deleted before it was first seen keeps its bucket.
        late = self.base / "work" / "workspaces" / "run-3"
        git(self.registered, "worktree", "add", "-q", str(late), "-b", "run-3")
        shutil.rmtree(late)
        claude_session(self.roots["wsl_claude"], "p/local-late.jsonl", "local-late", str(late))
        self.collect(FILING_NOW + dt.timedelta(minutes=15))
        after = self.filed()
        self.assertEqual(after["local-worktree"], before["local-worktree"])
        self.assertEqual(after["ssh-worktree"], before["ssh-worktree"])
        self.assertEqual(after["local-late"], ("ad-hoc", "unregistered_cwd"))
        self.collect(FILING_NOW + dt.timedelta(minutes=30), rebuild=True)
        rebuilt = self.filed()
        self.assertEqual(rebuilt["local-worktree"], before["local-worktree"])
        self.assertEqual(rebuilt["ssh-worktree"], before["ssh-worktree"])
        self.assertEqual(rebuilt["local-unregistered"], before["local-unregistered"])
        # A registration is kept once made, even after its sessions age out of the window.
        self.collect(FILING_NOW + dt.timedelta(days=200))
        self.assertEqual(self.filed()["local-unregistered"], before["local-unregistered"])

    def test_a_collection_that_cannot_finish_filing_keeps_the_last_good_store(self) -> None:
        from unittest import mock

        self.collect()
        before = self.filed()
        claude_session(self.roots["wsl_claude"], "p/local-later.jsonl", "local-later", str(self.unregistered))
        with mock.patch.object(observatory, "record_activity", side_effect=RuntimeError("injected filing failure")):
            with self.assertRaises(RuntimeError):
                self.collect(FILING_NOW + dt.timedelta(minutes=15))
        self.assertEqual(self.filed(), before)

    def test_unreadable_worktree_pointer_is_reported_not_guessed(self) -> None:
        broken = self.base / "work" / "workspaces" / "broken"
        broken.mkdir()
        (broken / ".git").write_text("gitdir: " + str(self.base / "missing" / ".git" / "worktrees" / "broken") + "\n", encoding="utf-8")
        claude_session(self.roots["wsl_claude"], "p/local-broken.jsonl", "local-broken", str(broken))
        self.collect()
        self.assertEqual(self.filed()["local-broken"], ("ad-hoc", "unregistered_cwd"))
        connection = self.store()
        try:
            issues = {str(row[0]): str(row[1]) for row in connection.execute(
                "SELECT f.relative_path, i.detail_code FROM session_link_issues i JOIN sessions s ON s.session_key=i.session_key "
                "JOIN source_files f ON f.vendor=s.vendor AND f.session_id=s.session_id")}
            links = [str(row[0]) for row in connection.execute("SELECT canonical_path FROM folder_links")]
        finally:
            connection.close()
        self.assertEqual(issues, {"p/local-broken.jsonl": "worktree_unreadable"})
        self.assertNotIn(str(broken), links)

    def test_old_repository_is_not_registered_and_keeps_its_bucket(self) -> None:
        old = make_repository(self.base / "work" / "repos" / "old")
        claude_session(self.roots["wsl_claude"], "p/local-old.jsonl", "local-old", str(old), "2026-01-01T00:00:00Z")
        self.collect()
        self.assertEqual(self.filed()["local-old"], ("ad-hoc", "unregistered_cwd"))

    def test_registry_entries_and_registrations_carry_activity_without_deletion(self) -> None:
        self.collect()
        self.collect(FILING_NOW + dt.timedelta(days=120))
        connection = self.store()
        try:
            rows = {str(row["subject"]): (row["activity"], row["last_session_at"])
                    for row in connection.execute("SELECT subject, activity, last_session_at FROM filing_activity")}
            automatic = connection.execute("SELECT count(*) FROM automatic_projects").fetchone()[0]
        finally:
            connection.close()
        self.assertEqual(rows["registry:fixture-registered"], ("inactive", "2026-08-20T01:02:03+00:00"))
        self.assertTrue(any(key.startswith("automatic:") and value[0] == "inactive" for key, value in rows.items()))
        self.assertTrue(any(key.startswith("derived_root:") and value[0] == "inactive" for key, value in rows.items()))
        self.assertEqual(automatic, 1)
        self.assertEqual(self.filed()["local-worktree"], ("fixture-registered", "worktree"))



BACKSLASH = chr(92)


class FilingRepairTests(unittest.TestCase):
    """AT13 review repairs: unreadable pieces never stop a collection, one decision files and registers,
    registered origins last, and Windows-form pointers are followed."""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)
        self.config = fixture_config(self.base)
        self.claude = Path(str(self.config["observatory"]["roots"][0]["path"]))  # type: ignore[index]
        self.work = self.base / "work"
        self.work.mkdir()

    def tearDown(self) -> None:
        for path in [self.base, *self.base.rglob("*")]:
            with contextlib.suppress(OSError):
                if path.is_dir() and not path.is_symlink():
                    path.chmod(0o755)
        self.temporary.cleanup()

    def register(self, path: Path, project: str) -> None:
        self.config["observatory"]["registry_paths"] = [{"path": str(path), "project_id": project}]  # type: ignore[index]

    def collect(self, now: dt.datetime = FILING_NOW, *, rebuild: bool = False) -> dict[str, object]:
        return observatory.collect_observatory(self.config, PROJECT_ROOT, loop_snapshot(), now, rebuild=rebuild)[0]

    def rows(self, sql: str) -> list[tuple[object, ...]]:
        connection = sqlite3.connect(Path(str(self.config["cache_root"])) / observatory.STORE_NAME)
        try:
            return [tuple(row) for row in connection.execute(sql)]
        finally:
            connection.close()

    def filed(self) -> dict[str, tuple[str, str, object]]:
        return {Path(str(rel)).stem: (str(project), str(resolution), candidate) for rel, project, resolution, candidate in self.rows(
            "SELECT f.relative_path, s.project_id, s.resolution, s.candidate_code FROM sessions s "
            "JOIN source_files f ON f.vendor=s.vendor AND f.session_id=s.session_id")}

    @staticmethod
    def poison_config(repository: Path) -> None:
        with open(repository / ".git" / "config", "ab") as handle:
            handle.write(b"# fixture \xff not utf-8\n")

    def test_a_pointer_into_an_untraversable_folder_is_unreadable_not_a_failed_collection(self) -> None:
        import os

        if os.geteuid() == 0:
            self.skipTest("root bypasses permissions")
        locked = self.base / "locked"
        make_repository(locked / "repo")
        odd = self.work / "odd"
        odd.mkdir()
        (odd / ".git").write_text("gitdir: " + str(locked / "repo" / ".git" / "worktrees" / "odd") + "\n", encoding="utf-8")
        locked.chmod(0)
        claude_session(self.claude, "p/odd.jsonl", "odd", str(odd))
        claude_session(self.claude, "p/plain.jsonl", "plain", str(self.work))
        try:
            summary = self.collect()  # red on 9973290ded: PermissionError aborted every collection
        finally:
            locked.chmod(0o755)
        self.assertEqual(summary["totals"]["sessions"], 2)  # type: ignore[index]
        filed = self.filed()
        self.assertEqual(filed["odd"][:2], ("ad-hoc", "unregistered_cwd"))
        self.assertIsNone(filed["odd"][2])  # not known to be outside a repository
        self.assertEqual(self.rows("SELECT detail_code FROM session_link_issues"), [("worktree_unreadable",)])

    def test_a_repository_found_without_its_unreadable_origin_files_the_session(self) -> None:
        registered = make_repository(self.work / "alpha")
        (registered / "sub").mkdir()
        self.poison_config(registered)
        self.register(registered, "fixture-alpha")
        claude_session(self.claude, "p/sub.jsonl", "sub", str(registered / "sub"))
        nested = registered / ".claude" / "worktrees" / "wt"
        nested.mkdir(parents=True)
        (nested / ".git").write_text("gitdir: " + str(self.base / "gone" / ".git" / "worktrees" / "wt") + "\n", encoding="utf-8")
        claude_session(self.claude, "p/nested.jsonl", "nested", str(nested))
        self.collect()
        filed = self.filed()
        # Red on 9973290ded: both read ad-hoc and were listed as unregistered candidates.
        self.assertEqual(filed["sub"], ("fixture-alpha", "automatic", None))
        # A broken pointer stops the search at its own .git entry (AT13 follow-up): it keeps its bucket, never a candidate.
        self.assertEqual(filed["nested"], ("ad-hoc", "unregistered_cwd", None))
        self.assertEqual(sorted(self.rows("SELECT detail_code FROM session_link_issues")), [("worktree_unreadable",)] * 2)
        self.assertEqual(self.rows("SELECT canonical_path FROM folder_links WHERE canonical_path LIKE '%/sub' OR canonical_path LIKE '%/wt'"), [])

    def test_registration_and_filing_come_from_one_decision(self) -> None:
        beta = make_repository(self.work / "beta")
        self.poison_config(beta)
        claude_session(self.claude, "p/beta.jsonl", "beta", str(beta))
        self.collect()
        project, resolution, candidate = self.filed()["beta"]
        codes = [str(row[0]) for row in self.rows("SELECT project_code FROM automatic_projects")]
        # Red on 9973290ded: a registration that owned no session, and the session listed as a candidate.
        self.assertEqual((codes, resolution, candidate), ([project], "automatic", None))
        self.assertEqual(self.rows("SELECT canonical_path FROM unregistered_candidates WHERE canonical_path IS NOT NULL"), [])

    def test_a_clone_keeps_its_project_after_the_registered_checkout_moves_and_a_rebuild(self) -> None:
        import shutil

        registered = make_repository(self.work / "alpha", FIXTURE_ORIGIN, commits=2)
        clone = make_repository(self.work / "copy", FIXTURE_ORIGIN_SCP)
        self.register(registered, "fixture-alpha")
        claude_session(self.claude, "p/clone.jsonl", "clone", str(clone))
        self.collect()
        self.assertEqual(self.filed()["clone"][:2], ("fixture-alpha", "clone_origin"))
        shutil.move(str(registered), str(self.work / "moved"))
        self.collect(FILING_NOW + dt.timedelta(minutes=15))  # red on 9973290ded: re-filed to a new automatic code
        self.assertEqual(self.filed()["clone"][:2], ("fixture-alpha", "clone_origin"))
        self.collect(FILING_NOW + dt.timedelta(days=200), rebuild=True)
        self.assertEqual(self.filed()["clone"][:2], ("fixture-alpha", "clone_origin"))
        self.assertEqual(self.rows("SELECT count(*) FROM automatic_projects"), [(0,)])

    def test_windows_form_worktree_pointers_are_followed(self) -> None:
        registered = make_repository(self.work / "alpha")
        (self.work / "workspaces").mkdir()
        followed = {}
        for name, form in (("wsl", lambda path: "//wsl.localhost/FixtureDistro" + path),
                           ("unc", lambda path: BACKSLASH * 2 + "wsl$" + BACKSLASH + "FixtureDistro" + path.replace("/", BACKSLASH))):
            worktree = self.work / "workspaces" / name
            git(registered, "worktree", "add", "-q", str(worktree), "-b", name)
            pointer = (worktree / ".git").read_text(encoding="utf-8").split(":", 1)[1].strip()
            (worktree / ".git").write_text("gitdir: " + form(pointer) + "\n", encoding="utf-8")
            claude_session(self.claude, f"p/{name}.jsonl", name, str(worktree))
            followed[name] = ("fixture-alpha", "worktree", None)
        self.register(registered, "fixture-alpha")
        self.collect()
        filed = self.filed()
        # Red on 9973290ded: read worktree_unreadable and stayed ad-hoc.
        self.assertEqual({name: filed[name] for name in followed}, followed)
        self.assertEqual(self.rows("SELECT count(*) FROM session_link_issues"), [(0,)])
        drive = "C" + ":/" + "/".join(("Users", "Fixture", "repo", ".git"))
        self.assertEqual(observatory._pointer_path(drive, Path("/unused")), Path("/", "mnt", "c", "users", "fixture", "repo", ".git"))

    def test_the_default_read_reports_link_issues_per_session_not_per_project(self) -> None:
        import consumer

        odd = self.work / "odd"
        odd.mkdir()
        (odd / ".git").write_text("gitdir: " + str(self.base / "gone") + "\n", encoding="utf-8")
        claude_session(self.claude, "p/odd.jsonl", "odd", str(odd))
        self.collect()
        session_id = self.rows("SELECT session_id FROM sessions")[0][0]
        connection = consumer.open_read_only(Path(str(self.config["cache_root"])) / observatory.STORE_NAME)
        try:
            projects = consumer.projects_view(connection, days=None, project_id=None, now=FILING_NOW)
            sessions = consumer.sessions_view(connection, [("anthropic", str(session_id))])
        finally:
            connection.close()
        row = next(item for item in projects if item["project_id"] == "ad-hoc")
        self.assertEqual(set(row) - {"project_id", "project_code", "category", "sessions", "tokens", "api_equivalent_cost_usd", "unpriced_tokens",
                                     "first_seen_at", "last_seen_at", "attribution", "basis", "period"},
                         {"resolutions", "activity", "last_session_at", "derived_roots"})
        self.assertEqual(sessions[0]["link_issue"], "worktree_unreadable")


    # AT13 follow-up on db70149c70: no session's filing is inherited from an enclosing folder or frozen at first sight.

    def issues(self) -> list[tuple[object, ...]]:
        return self.rows("SELECT f.relative_path, i.detail_code FROM session_link_issues i JOIN sessions s ON s.session_key=i.session_key "
                         "JOIN source_files f ON f.vendor=s.vendor AND f.session_id=s.session_id ORDER BY 1")

    def test_a_registered_repository_keeps_every_origin_it_is_seen_with(self) -> None:
        other = "https://" + "git.example.test/Owner/Renamed.git"
        registered = make_repository(self.work / "alpha", commits=2)  # local-only when first seen
        self.register(registered, "fixture-alpha")
        claude_session(self.claude, "p/main.jsonl", "main", str(registered))
        self.collect()
        git(registered, "remote", "add", "origin", FIXTURE_ORIGIN)  # published later
        clone = make_repository(self.work / "copy", FIXTURE_ORIGIN_SCP)
        claude_session(self.claude, "p/clone.jsonl", "clone", str(clone))
        self.collect(FILING_NOW + dt.timedelta(minutes=15))
        # Red on db70149c70: the registry folder's origin was frozen as none, so the clone took its own automatic code.
        self.assertEqual(self.filed()["clone"][:2], ("fixture-alpha", "clone_origin"))
        # A later origin is added beside the earlier one, so a clone of either keeps its project as it ages and through a rebuild.
        git(registered, "remote", "set-url", "origin", other)
        renamed = make_repository(self.work / "copy2", other)
        claude_session(self.claude, "p/renamed.jsonl", "renamed", str(renamed))
        self.collect(FILING_NOW + dt.timedelta(minutes=30))
        filed = self.filed()
        self.assertEqual((filed["clone"][:2], filed["renamed"][:2]), (("fixture-alpha", "clone_origin"),) * 2)
        import shutil

        shutil.move(str(registered), str(self.work / "moved"))
        self.collect(FILING_NOW + dt.timedelta(days=200), rebuild=True)
        filed = self.filed()
        self.assertEqual((filed["clone"][:2], filed["renamed"][:2]), (("fixture-alpha", "clone_origin"),) * 2)
        self.assertEqual(self.rows("SELECT count(*) FROM automatic_projects"), [(0,)])

    def test_an_unreadable_git_entry_stops_the_search_instead_of_filing_an_enclosing_repository(self) -> None:
        import os

        outer = make_repository(self.work / "outer")
        broken = outer / "workspaces" / "run-1"
        broken.mkdir(parents=True)
        (broken / ".git").write_text("gitdir: " + str(self.base / "deleted-main" / ".git" / "worktrees" / "run-1") + "\n", encoding="utf-8")
        claude_session(self.claude, "p/broken.jsonl", "broken", str(broken))
        locked = make_repository(outer / "vendor" / "inner")
        (locked / "sub").mkdir()
        claude_session(self.claude, "p/locked.jsonl", "locked", str(locked / "sub"))
        lock = os.geteuid() != 0
        if lock:
            (locked / ".git").chmod(0)
        try:
            self.collect()
        finally:
            (locked / ".git").chmod(0o755)
        filed = self.filed()
        # Red on db70149c70: both walked past their own .git entry and filed (and registered) the enclosing repository.
        self.assertEqual(filed["broken"], ("ad-hoc", "unregistered_cwd", None))
        expected = [("p/broken.jsonl", "worktree_unreadable")]
        if lock:
            self.assertEqual(filed["locked"], ("ad-hoc", "unregistered_cwd", None))
            expected.append(("p/locked.jsonl", "worktree_unreadable"))
        self.assertEqual(self.issues(), expected)
        self.assertEqual(self.rows("SELECT count(*) FROM automatic_projects"), [(0,)] if lock else [(1,)])
        self.assertEqual(self.rows("SELECT count(*) FROM folder_links"), [(0,)] if lock else [(1,)])

    def test_a_worktree_deleted_before_it_was_first_seen_never_inherits_its_parents_link(self) -> None:
        import shutil

        registered = make_repository(self.work / "alpha")
        late = registered / ".claude" / "worktrees" / "late"
        late.parent.mkdir(parents=True)
        git(registered, "worktree", "add", "-q", str(late), "-b", "late")
        shutil.rmtree(late)
        self.register(registered, "fixture-alpha")  # exact: subfolders do not roll up
        claude_session(self.claude, "p/main.jsonl", "main", str(registered))
        claude_session(self.claude, "p/late.jsonl", "late", str(late))
        self.collect()
        filed = self.filed()
        self.assertEqual(filed["main"][:2], ("fixture-alpha", "registry_exact"))
        # Red on db70149c70: the deleted folder inherited the registry folder's recorded link.
        self.assertEqual(filed["late"][:2], ("ad-hoc", "unregistered_cwd"))
        self.collect(FILING_NOW + dt.timedelta(minutes=15), rebuild=True)
        self.assertEqual(self.filed()["late"][:2], ("ad-hoc", "unregistered_cwd"))

    # AT13 follow-up 2 on 1bf2bc5c63: current origins first, and a .git folder that is not a repository is skipped.

    def test_an_origin_a_registered_checkout_had_briefly_never_captures_an_automatic_repository(self) -> None:
        fork, other = "https://" + "git.example.test/Me/Fork.git", "https://" + "git.example.test/Me/Other.git"
        alpha = make_repository(self.work / "alpha", fork)
        beta = make_repository(self.work / "beta", other)  # unregistered and recent: registered automatically
        self.register(alpha, "fixture-alpha")
        claude_session(self.claude, "p/beta.jsonl", "beta", str(beta))
        self.collect()
        first = self.filed()["beta"][:2]
        self.assertEqual(first[1], "automatic")
        git(alpha, "remote", "set-url", "origin", other)  # pointed elsewhere for one collection
        self.collect(FILING_NOW + dt.timedelta(minutes=15))
        git(alpha, "remote", "set-url", "origin", fork)
        self.collect(FILING_NOW + dt.timedelta(minutes=30))
        # Red on 1bf2bc5c63: the accumulated origin kept full priority and re-filed beta for good.
        self.assertEqual(self.filed()["beta"][:2], first)
        self.collect(FILING_NOW + dt.timedelta(minutes=45), rebuild=True)
        self.assertEqual(self.filed()["beta"][:2], first)

    def test_one_entrys_earlier_origin_never_outranks_another_entrys_current_origin(self) -> None:
        upstream_url, fork_url = "https://" + "git.example.test/Org/Upstream.git", "https://" + "git.example.test/Me/Fork.git"
        upstream = make_repository(self.work / "b", upstream_url)
        fork = make_repository(self.work / "alpha-longer-path", fork_url)  # the longer path comes first in registry order
        self.config["observatory"]["registry_paths"] = [  # type: ignore[index]
            {"path": str(upstream), "project_id": "fixture-upstream"}, {"path": str(fork), "project_id": "fixture-fork"}]
        clone = make_repository(self.work / "upstream-clone", upstream_url)
        claude_session(self.claude, "p/clone.jsonl", "clone", str(clone))
        self.collect()
        self.assertEqual(self.filed()["clone"][:2], ("fixture-upstream", "clone_origin"))
        git(fork, "remote", "set-url", "origin", upstream_url)  # the fork briefly tracks upstream
        self.collect(FILING_NOW + dt.timedelta(minutes=15))
        git(fork, "remote", "set-url", "origin", fork_url)
        self.collect(FILING_NOW + dt.timedelta(minutes=30))
        # Red on 1bf2bc5c63: the fork's stale digest outranked the upstream entry's current origin.
        self.assertEqual(self.filed()["clone"][:2], ("fixture-upstream", "clone_origin"))

    def test_an_earlier_origin_still_files_a_clone_when_nothing_current_matches(self) -> None:
        import shutil

        old, new = "https://" + "git.example.test/Owner/Old.git", "https://" + "git.example.test/Owner/New.git"
        alpha = make_repository(self.work / "alpha", old)
        self.register(alpha, "fixture-alpha")
        claude_session(self.claude, "p/main.jsonl", "main", str(alpha))
        self.collect()
        git(alpha, "remote", "set-url", "origin", new)  # renamed upstream
        stale = make_repository(self.work / "stale-clone", old)
        claude_session(self.claude, "p/stale.jsonl", "stale", str(stale))
        self.collect(FILING_NOW + dt.timedelta(minutes=15))
        self.assertEqual(self.filed()["stale"][:2], ("fixture-alpha", "clone_origin"))
        # When the registered folder cannot be read, its most recently read origin stays current.
        shutil.move(str(alpha), str(self.work / "moved"))
        fresh = make_repository(self.work / "fresh-clone", new)
        claude_session(self.claude, "p/fresh.jsonl", "fresh", str(fresh))
        self.collect(FILING_NOW + dt.timedelta(minutes=30), rebuild=True)
        filed = self.filed()
        self.assertEqual((filed["stale"][:2], filed["fresh"][:2]), (("fixture-alpha", "clone_origin"),) * 2)
        self.assertEqual(self.rows("SELECT count(*) FROM automatic_projects"), [(0,)])

    def test_a_dot_git_folder_that_is_not_a_repository_is_skipped_like_git_skips_it(self) -> None:
        alpha = make_repository(self.work / "alpha")
        case = alpha / "fixtures" / "case"
        (case / ".git").mkdir(parents=True)  # readable, but no HEAD, objects or refs
        self.register(alpha, "fixture-alpha")  # exact: subfolders do not roll up
        claude_session(self.claude, "p/case.jsonl", "case", str(case))
        self.collect()
        # Red on 1bf2bc5c63: the empty .git folder stopped the search and the session read ad-hoc.
        self.assertEqual(self.filed()["case"][:2], ("fixture-alpha", "automatic"))
        self.assertEqual(self.rows("SELECT count(*) FROM session_link_issues"), [(0,)])

class OriginTests(unittest.TestCase):
    def test_origin_forms_normalize_to_one_value_and_store_only_a_digest(self) -> None:
        forms = [FIXTURE_ORIGIN, FIXTURE_ORIGIN_SCP, "ssh://" + "git" + "@" + "GIT.example.test:22/Owner/Registered/", "git.example.test:Owner/Registered.git"]
        self.assertEqual({observatory.normalize_origin(form) for form in forms}, {"git.example.test/Owner/Registered"})
        digest = observatory.origin_digest("git.example.test/Owner/Registered", "a" * 64)
        self.assertTrue(digest.startswith("orig-"))
        self.assertNotIn("example", digest)
        self.assertIsNone(observatory.normalize_origin(""))

    def test_reads_resolve_from_stored_links_without_git(self) -> None:
        from unittest import mock

        registry = {"public": {}, "tail_rules": [], "mappings": [
            {"canonical_path": "/fixture/registered", "project_id": "fixture-registered", "match": "exact", "public_label": None, "category": "project"}],
            "links": {"/fixture/workspaces/run-1": {"repository_path": "/fixture/registered", "origin_digest": None, "via": "worktree"}},
            "automatic": {}, "origins": {}}
        with mock.patch("subprocess.run", side_effect=AssertionError("a read ran git")), \
                mock.patch.object(observatory, "probe_repository", side_effect=AssertionError("a read probed the filesystem")):
            resolved = observatory.resolve_project("/fixture/workspaces/run-1", "", registry, "")
            below = observatory.resolve_project("/fixture/workspaces/run-1/sub", "", registry, "")
        self.assertEqual((resolved["project_id"], resolved["resolution"]), ("fixture-registered", "worktree"))
        # Only a folder's own recorded link files it: a subfolder never inherits it (AT13 follow-up).
        self.assertEqual((below["project_id"], below["resolution"]), ("ad-hoc", "unregistered_cwd"))


if __name__ == "__main__":
    unittest.main()
