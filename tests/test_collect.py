from __future__ import annotations

import datetime as dt
import json
import os
import re
import subprocess
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import collect
from tests.consumer_fixture import LiveStateGuardTests  # noqa: F401  installs the live-state guard; discovery runs its tests here


PROJECT_ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc


def write_json(path: Path, value: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding="utf-8")


def make_suite(root: Path) -> str:
    """Write a sanitizable governed-loop suite-state fixture and return its secret sentinel."""
    secret = "SENTINEL-RAW-PROSE"
    driver = root / "driver"
    driver.mkdir(parents=True)
    events = [
        {"ts": "2026-08-01T10:00:00+00:00", "kind": "dispatch", "row": "r1", "round": "round1"},
        {"ts": "2026-08-01T10:01:00+00:00", "kind": "proof", "row": "r1", "name": "checklist", "exit": 1, "tail": secret},
        {"ts": "2026-08-01T10:02:00+00:00", "kind": "verdict", "row": "r1", "round": "round1", "exit": 0, "tail": secret},
        {"ts": "2026-08-01T10:02:01+00:00", "kind": "step", "row": "r1", "round": "round1", "state": "DISPATCHED_ACCEPT"},
        {"ts": "2026-08-01T10:03:00+00:00", "kind": "merged", "row": "r1"},
        {"ts": "2026-08-01T10:04:00+00:00", "kind": "future-kind", "row": "r1", "detail": secret},
    ]
    payload = "".join(json.dumps(item) + "\n" for item in events).encode() + b'{"ts":"partial"'
    (driver / "driver-log.jsonl").write_bytes(payload)
    write_json(
        driver / "state.json",
        {"done": ["r1"], "escalated": [], "held": [], "current": None, "curve_base": {"r1": [3, 2], "r2": 4}},
    )
    round1 = root / "seals" / "spec-x" / "round1"
    write_json(round1 / "builder-identity.json", {"family": "anthropic", "provider": "anthropic", "model": "claude-opus-5", "evidence": [{"note": secret}]})
    write_json(
        round1 / "judge-identity.json",
        {
            "builder_vendor": "anthropic",
            "declared": {"vendor": "openai", "model": "gpt-5.5", "command": secret},
            "surfaces": {
                "a": {"independence_level": "distinct_vendor", "note": secret},
                "b": {"independence_level": "distinct_vendor"},
            },
        },
    )
    write_json(
        round1 / "merged-verdict.json",
        {"final": "ACCEPT", "judges_accepted": True, "row": "r1", "reason": f"2 NEW blocking {secret}", "noted": secret},
    )
    write_json(round1 / "digest.json", {"sealed_at_round_end": True, "files": [secret]})
    (root / "seals" / "spec-x" / "round2").mkdir(parents=True)
    (root / "seals" / "spec-x" / "round10").mkdir(parents=True)
    junit = root / "test-results" / "broad-abc123.xml"
    junit.parent.mkdir(parents=True)
    junit.write_text(
        '<testsuite tests="12" time="1.5" failures="1" errors="0" skipped="2" timestamp="2026-08-01T10:01:30+00:00" hostname="fixture-host"><testcase name="private"/></testsuite>',
        encoding="utf-8",
    )
    write_json(
        root / "publications" / "r1-abc123-independently-judged-acceptance.json",
        {"recorded_at": "2026-08-01T10:03:00+00:00", "reason": secret},
    )
    write_json(root / "deploys" / "1785580000000-r1.json", {"row": "r1", "notes": secret})
    return secret


def make_agent_repo(root: Path) -> None:
    """Write a Git repository fixture carrying one accepted loop row and a model policy."""
    subprocess.run(["git", "init", "-b", "main", str(root)], check=True, stdout=subprocess.DEVNULL)
    subprocess.run(["git", "-C", str(root), "config", "user.name", "fixture"], check=True)
    subprocess.run(["git", "-C", str(root), "config", "user.email", "fixture" + "@" + "example.invalid"], check=True)
    suite = root / "tools" / "suite"
    write_json(suite / "models.json", {"interface": "model-policy-v1", "candidates": [{"id": "openai-codex", "vendor": "openai", "model": "gpt-5.5"}], "tiers": {"large": ["openai-codex"]}})
    write_json(suite / "roster.json", {"floor": "distinct_vendor", "tier": "large"})
    (root / "seed.txt").write_text("one", encoding="utf-8")
    subprocess.run(["git", "-C", str(root), "add", "--", "seed.txt", "tools/suite/models.json", "tools/suite/roster.json"], check=True)
    env = {**os.environ, "GIT_AUTHOR_DATE": "2026-08-01T10:03:00+00:00", "GIT_COMMITTER_DATE": "2026-08-01T10:03:00+00:00"}
    subprocess.run(["git", "-C", str(root), "commit", "-m", "loop: accept row r1 (abc123)"], check=True, stdout=subprocess.DEVNULL, env=env)


def make_spec_corpus(root: Path) -> None:
    active = root / "review" / "feature-specs" / "spec-x.md"
    active.parent.mkdir(parents=True)
    active.write_text("---\nfeature_id: spec-x\nstatus: review\nwave: C\nsuite: governance\ncreated: 2026-08-01\n---\n", encoding="utf-8")
    archived = root / "archive" / "features" / "2026" / "spec-y.md"
    archived.parent.mkdir(parents=True)
    archived.write_text("---\nfeature_id: spec-y\nstatus: accepted\ncreated: 2026-07-30\n---\n", encoding="utf-8")


def loop_config(root: Path, *, suite: Path, repo: Path, corpus: Path, state: Path) -> dict[str, object]:
    """A collection configuration whose retired-loop sources and observatory roots live under root."""
    roots = []
    for root_id, vendor, host in (("wsl_claude", "anthropic", "wsl"), ("wsl_codex", "openai", "wsl"), ("windows_claude", "anthropic", "windows"), ("windows_codex", "openai", "windows")):
        source = root / "transcripts" / root_id
        source.mkdir(parents=True, exist_ok=True)
        roots.append({"root_id": root_id, "vendor": vendor, "host_os": host, "path": str(source), "backfill_timeout_seconds": 30, "incremental_timeout_seconds": 30})
    return {
        "schema_version": 2,
        "cache_root": str(state),
        "default_timeout_seconds": 30,
        "observatory": {"enabled": True, "roots": roots, "registry_paths": []},
        "sources": {
            "suite_state": {"enabled": True, "root": str(suite)},
            "agent_repo": {"enabled": True, "root": str(repo)},
            "spec_corpus": {"enabled": True, "root": str(corpus)},
            "provider_usage": {"enabled": False, "root": "<DISABLED>"},
            "anthropic_usage": {"enabled": True, "root": str(root / "transcripts" / "wsl_claude")},
            "openai_usage": {"enabled": False, "roots": []},
        },
    }


def output_project(root: Path, *, schemas: bool = True) -> Path:
    """An output project root carrying the tracked inputs write_outputs needs."""
    out = root / "out"
    (out / "data").mkdir(parents=True)
    for name in ("projects.json", "prices.json"):
        (out / name).write_bytes((PROJECT_ROOT / name).read_bytes())
    if schemas:
        (out / "data" / "schema").mkdir()
        for schema in (PROJECT_ROOT / "data" / "schema").glob("*.schema.json"):
            (out / "data" / "schema" / schema.name).write_bytes(schema.read_bytes())
    return out


class SuiteAdapterTests(unittest.TestCase):
    def make_suite(self, root: Path) -> str:
        return make_suite(root)

    def test_suite_adapter_is_numeric_sorted_partial_safe_and_complete(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            secret = self.make_suite(root)
            result = collect.adapt_suite_state(root, dt.datetime(2026, 8, 2, tzinfo=UTC))
        self.assertEqual(result["meta"]["ingested"]["events"], 6)
        self.assertEqual(result["meta"]["ingested"]["round_directories"], 3)
        self.assertEqual(result["meta"]["ingested"]["complete_rounds"], 1)
        self.assertEqual(result["judges"]["rounds_by_spec"][0]["rounds"], [1, 2, 10])
        self.assertEqual(result["models"]["builder_by_model"], {"claude-opus-5": 1})
        self.assertEqual(result["tests"]["latest"]["tests"], 12)
        self.assertEqual(result["durations"]["judge_rounds"]["matched"], 1)
        self.assertIn("other", result["usage"]["event_kinds"])
        serialized = json.dumps(result)
        self.assertNotIn(secret, serialized)
        self.assertEqual(collect.forbidden_value_violations(result), [])
        reasons = {item["reason"] for item in result["meta"]["skips"]}
        self.assertIn("partial_trailing_line", reasons)
        self.assertIn("round_in_flight", reasons)

    def test_extreme_round_duration_is_clamped_and_counted_as_anomaly(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "driver.jsonl"
            rows = [
                {"ts": "2026-08-01T00:00:00+00:00", "kind": "dispatch", "row": "r1", "round": "round1"},
                {"ts": "2026-08-03T01:00:00+00:00", "kind": "verdict", "row": "r1", "round": "round1"},
            ]
            path.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            result = collect.parse_driver_log(path)
        durations = result["round_durations"]
        self.assertEqual(durations["matched"], 1)
        self.assertEqual(durations["anomalies"], 1)
        self.assertEqual(durations["minutes"]["median"], 2_880)

    def test_junit_parser_uses_suite_attributes_only(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.make_suite(root)
            result = collect.parse_junit(root / "test-results", collect.collections.Counter())
        self.assertEqual(result["parseable"], 1)
        self.assertEqual(result["series"][0]["seconds"], 1.5)
        self.assertNotIn("testcase", json.dumps(result))
        self.assertNotIn("host" + "name", json.dumps(result))
        self.assertNotIn("fixture-host", json.dumps(result))

    def test_empty_suite_root_is_named_absent_not_an_adapter_error(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            result = collect.adapt_suite_state(Path(temporary), dt.datetime(2026, 8, 2, tzinfo=UTC))
        self.assertEqual(result["meta"]["status"], "absent")
        reasons = {item["reason"] for item in result["meta"]["skips"]}
        self.assertIn("driver_log_absent", reasons)


class OtherAdapterTests(unittest.TestCase):
    def test_source_time_budget_returns_named_timeout(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            config = {"enabled": True, "root": temporary, "timeout_seconds": 0.05}
            with mock.patch.dict(collect.ADAPTERS, {"suite_state": lambda _root, _now: time.sleep(1)}):
                result = collect.run_source("suite_state", config, dt.datetime(2026, 8, 2, tzinfo=UTC), 2)
        self.assertEqual(result["meta"]["status"], "timeout")
        self.assertEqual(result["meta"]["skips"][0]["reason"], "source_timeout")

    def test_permission_failure_is_named_without_raw_exception(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            config = {"enabled": True, "root": temporary, "timeout_seconds": 1}
            with mock.patch.dict(collect.ADAPTERS, {"suite_state": mock.Mock(side_effect=PermissionError("private detail"))}):
                result = collect.run_source("suite_state", config, dt.datetime(2026, 8, 2, tzinfo=UTC), 2)
        self.assertEqual(result["meta"]["status"], "absent")
        self.assertEqual(result["meta"]["skips"], [{"reason": "source_unreadable", "count": 1}])
        self.assertNotIn("private detail", json.dumps(result))

    def test_agent_repo_adapter_excludes_commands_and_parses_accepts(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(["git", "init", "-b", "main", str(root)], check=True, stdout=subprocess.DEVNULL)
            subprocess.run(["git", "-C", str(root), "config", "user.name", "fixture"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.email", "fixture" + "@" + "example.invalid"], check=True)
            suite = root / "tools" / "suite"
            write_json(
                suite / "models.json",
                {
                    "interface": "model-policy-v1",
                    "candidates": [{"id": "openai-codex", "vendor": "openai", "model": "gpt-5.5", "command": "SENTINEL-COMMAND"}],
                    "tiers": {"large": ["openai-codex"]},
                    "note": "SENTINEL-NOTE",
                },
            )
            write_json(suite / "roster.json", {"floor": "distinct_vendor", "tier": "large", "note": "SENTINEL-NOTE"})
            (root / "seed.txt").write_text("one", encoding="utf-8")
            subprocess.run(["git", "-C", str(root), "add", "--", "seed.txt", "tools/suite/models.json", "tools/suite/roster.json"], check=True)
            env = {**os.environ, "GIT_AUTHOR_DATE": "2026-08-01T10:00:00+00:00", "GIT_COMMITTER_DATE": "2026-08-01T10:00:00+00:00"}
            subprocess.run(["git", "-C", str(root), "commit", "-m", "loop: accept row r1 (abc123)"], check=True, stdout=subprocess.DEVNULL, env=env)
            result = collect.adapt_agent_repo(root, dt.datetime(2026, 8, 2, tzinfo=UTC))
        self.assertEqual(result["meta"]["ingested"]["accept_commits"], 1)
        self.assertEqual(result["accept_commits"][0]["row"], "r1")
        self.assertNotIn("SENTINEL", json.dumps(result))
        self.assertEqual(result["policy"]["roster"]["floor"], "distinct_vendor")

    def test_agent_policy_uses_one_captured_git_revision_not_mid_run_worktree(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(["git", "init", "-b", "main", str(root)], check=True, stdout=subprocess.DEVNULL)
            subprocess.run(["git", "-C", str(root), "config", "user.name", "fixture"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.email", "fixture" + "@" + "example.invalid"], check=True)
            suite = root / "tools" / "suite"
            write_json(suite / "models.json", {"interface": "stable", "candidates": [{"id": "one", "vendor": "openai", "model": "gpt-stable"}]})
            write_json(suite / "roster.json", {"floor": "stable_floor", "tier": "stable_tier"})
            subprocess.run(["git", "-C", str(root), "add", "--", "tools/suite/models.json", "tools/suite/roster.json"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-m", "fixture"], check=True, stdout=subprocess.DEVNULL)
            write_json(suite / "models.json", {"interface": "torn", "candidates": [{"id": "two", "vendor": "anthropic", "model": "claude-torn"}]})
            write_json(suite / "roster.json", {"floor": "torn_floor", "tier": "torn_tier"})
            result = collect.adapt_agent_repo(root, dt.datetime(2026, 8, 2, tzinfo=UTC))
        self.assertEqual(result["policy"]["interface"], "stable")
        self.assertEqual(result["policy"]["roster"]["floor"], "stable_floor")

    def test_spec_corpus_reads_frontmatter_only(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            active = root / "review" / "feature-specs" / "feature-one.md"
            active.parent.mkdir(parents=True)
            active.write_text(
                "---\nfeature_id: feature-one\nstatus: review\nwave: C\nsuite: governance\ncreated: 2026-08-01\ntitle: SENTINEL TITLE\ntarget_repository: "
                + "/"
                + "home/"
                + "someone/private\n---\nSENTINEL BODY\n",
                encoding="utf-8",
            )
            archived = root / "archive" / "features" / "2026" / "feature-two.md"
            archived.parent.mkdir(parents=True)
            archived.write_text("---\nfeature_id: feature-two\nstatus: accepted\ncreated: 2026-08-02\n---\n", encoding="utf-8")
            result = collect.adapt_spec_corpus(root, dt.datetime(2026, 8, 2, tzinfo=UTC))
        self.assertEqual(result["counts"]["files"], 2)
        self.assertEqual(result["counts"]["by_location"], {"active": 1, "archived": 1})
        self.assertNotIn("SENTINEL", json.dumps(result))
        self.assertEqual(collect.forbidden_value_violations(result), [])

    def test_provider_adapter_reads_snapshot_without_prose(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            extra_quota = {
                f"window_{index:02d}": {
                    "remaining_percent": 100 - index,
                    "used_percent": index,
                    "window_minutes": index + 1,
                }
                for index in range(20)
            }
            write_json(
                root / "usage" / "provider-usage.json",
                {
                    "generated_at": "2026-08-02T09:00:00+00:00",
                    "window_days": 7,
                    "issues": ["SENTINEL ISSUE"],
                    "providers": [
                        {
                            "provider": "codex",
                            "usage": {"status": "available", "total_tokens": 100, "input_tokens": 70, "output_tokens": 30, "sessions": 2, "source": "SENTINEL"},
                            "remaining": {"status": "available", "percent": 52, "reason": "SENTINEL"},
                            "quota": {"status": "available", "primary": {"remaining_percent": 52, "used_percent": 48, "window_minutes": 10080, "resets_at": "2026-08-03T00:00:00+00:00"}, "monthly": {"remaining_percent": 80, "used_percent": 20, "window_minutes": 43200}, **extra_quota},
                        }
                    ],
                },
            )
            result = collect.adapt_provider_usage(root, dt.datetime(2026, 8, 2, 10, tzinfo=UTC))
        self.assertEqual(result["providers"][0]["total_tokens"], 100)
        self.assertEqual(result["providers"][0]["remaining_percent"], 52.0)
        self.assertEqual(
            [row["window"] for row in result["providers"][0]["quota_windows"]],
            ["primary", "monthly", *sorted(extra_quota)],
        )
        self.assertNotIn("SENTINEL", json.dumps(result))

    def test_utc_bucketing_is_environment_independent_across_dst_transition(self) -> None:
        value = dt.datetime.fromisoformat("2026-11-01T04:30:00+00:00")
        original = os.environ.get("TZ")
        try:
            os.environ["TZ"] = "UTC"
            time.tzset()
            utc_day = collect.event_day(value)
            os.environ["TZ"] = "America/Chicago"
            time.tzset()
            central_day = collect.event_day(value)
        finally:
            if original is None:
                os.environ.pop("TZ", None)
            else:
                os.environ["TZ"] = original
            time.tzset()
        self.assertEqual((utc_day, central_day), ("2026-11-01", "2026-11-01"))

    def test_spec_corpus_outage_reuses_sanitized_last_good_with_named_skip(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            cache_root = Path(temporary)
            now = dt.datetime(2026, 8, 20, 12, tzinfo=UTC)
            available = {
                "meta": collect.meta(status="ok", ingested={"records": 1}),
                "records": [{"feature_id": "feature-one"}],
                "counts": {"records": 1},
            }
            collect.spec_corpus_with_last_good(available, cache_root, now)
            absent = collect.unavailable_result("absent", "root_missing")
            result = collect.spec_corpus_with_last_good(absent, cache_root, now + dt.timedelta(minutes=30))
        self.assertEqual(result["records"], [{"feature_id": "feature-one"}])
        self.assertFalse(result["meta"]["available"])
        self.assertIn("cached_last_good", {item["reason"] for item in result["meta"]["skips"]})


class HistoryAndPrivacyTests(unittest.TestCase):
    def test_privacy_scanner_blocks_windows_account_path_and_slug_forms(self) -> None:
        slash = bytes((92,))
        samples = (
            b"C:" + slash + b"Users" + slash + b"private-account" + slash + b"project",
            b"/" + b"mnt/c/" + b"Users/private-account/project",
            b"Users" + b"-private-account-project",
            b"--wsl-" + b"localhost-distro-home-private-account-project",
        )
        for sample in samples:
            with self.subTest(sample=sample[:12]):
                self.assertIn("username_path", collect.sensitive_content_reasons(sample))

    def minimal_snapshot(self, date: str, rollups: dict[str, dict[str, object]]) -> dict[str, object]:
        generated = f"{date}T12:00:00+00:00"
        return {
            "schema_version": 1,
            "generated_at": generated,
            "collection": {"date": date, "duration_seconds": 0.1, "sources_enabled": 1, "sources_available": 1, "coverage_corrections": []},
            "sources": {},
            "metrics": {"overview": {}},
            "history": [],
            "_daily_rollups": rollups,
        }

    def test_closed_history_is_never_rewritten_and_records_correction(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            old = collect.default_daily("2026-08-01", "2026-08-03T12:00:00+00:00")
            old["events"] = 2
            current = collect.default_daily("2026-08-03", "2026-08-03T12:00:00+00:00")
            first = self.minimal_snapshot("2026-08-03", {"2026-08-01": old, "2026-08-03": current})
            collect.write_outputs(first, root)
            closed = root / "data" / "history" / "daily-2026-08-01.json"
            before = closed.read_bytes()
            changed = collect.default_daily("2026-08-01", "2026-08-03T13:00:00+00:00")
            changed["events"] = 99
            current2 = collect.default_daily("2026-08-03", "2026-08-03T13:00:00+00:00")
            second = self.minimal_snapshot("2026-08-03", {"2026-08-01": changed, "2026-08-03": current2})
            collect.write_outputs(second, root)
            self.assertEqual(before, closed.read_bytes())
            self.assertEqual(second["collection"]["coverage_corrections"][0]["date"], "2026-08-01")

    def test_daily_rollups_fill_zero_activity_days(self) -> None:
        suite = {
            "usage": {"events_by_day": {"2026-08-01": 2, "2026-08-03": 1}},
            "errors": {},
            "judges": {},
            "durations": {},
            "tests": {},
            "efficacy": {},
            "models": {},
        }
        result = collect.build_daily_rollups(suite, {}, None, "2026-08-03T12:00:00+00:00", "2026-08-03")
        self.assertEqual(list(result), ["2026-08-01", "2026-08-02", "2026-08-03"])
        self.assertEqual(result["2026-08-02"]["events"], 0)

    def test_disabled_sources_preserve_history_and_emit_named_states(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            prior = collect.default_daily("2026-08-01", "2026-08-01T12:00:00+00:00")
            first = self.minimal_snapshot("2026-08-01", {"2026-08-01": prior})
            collect.write_outputs(first, root)
            config = {"default_timeout_seconds": 1, "cache_root": str(root / "state"),
                      "sources": {name: {"enabled": False, "root": "<DISABLED>"} for name in collect.SOURCE_NAMES}}
            snapshot, _results = collect.collect_snapshot(config, dt.datetime(2026, 8, 2, tzinfo=UTC))
            collect.write_outputs(snapshot, root)
            self.assertEqual(snapshot["collection"]["sources_enabled"], 0)
            self.assertEqual(len(snapshot["history"]), 1)
            self.assertTrue(all(item["status"] == "disabled" for item in snapshot["sources"].values()))

    def test_primary_js_payload_is_parseable(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            snapshot = self.minimal_snapshot("2026-08-01", {})
            collect.write_outputs(snapshot, root)
            text = (root / "data" / "telemetry.js").read_text(encoding="utf-8")
            prefix = "window.TELEMETRY="
            self.assertTrue(text.startswith(prefix))
            parsed = json.loads(text[len(prefix) :].strip().removesuffix(";"))
            self.assertEqual(parsed["schema_version"], 1)

    def test_unchanged_round_ledger_keeps_original_generation_time(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "rounds.json"
            record = {"spec": "spec-x", "round": 1, "verdict": "ACCEPT"}
            first = collect.merge_round_records(path, [record], "2026-08-20T01:00:00+00:00")
            write_json(path, first)
            second = collect.merge_round_records(path, [record], "2026-08-20T02:00:00+00:00")
        self.assertEqual(second["generated_at"], "2026-08-20T01:00:00+00:00")

    def test_dashboard_uses_bounded_same_origin_snapshot_loading(self) -> None:
        text = (PROJECT_ROOT / "index.html").read_text(encoding="utf-8")
        self.assertIn('src="data/telemetry.js"', text)
        self.assertIn('src="dashboard.js"', text)
        self.assertIn('id="window-controls"', text)
        self.assertIn('id="reliability-cards"', text)
        for window in ("7", "30", "90", "all"):
            self.assertIn(f'data-window="{window}"', text)
        self.assertNotIn("fetch(" , text)
        self.assertNotIn("XMLHttpRequest", text)
        self.assertIn('<link rel="icon" href="data:,">', text)
        for section in ("overview", "activity", "mix", "execution-timing", "attention", "outcomes", "reliability", "evidence"):
            self.assertIn(f'id="{section}"', text)
        self.assertEqual(text.count("<section "), 8)
        for check in ("overview", "reliability"):
            self.assertIn(f'id="{check}-check"', text)
        self.assertIn('id="metric-dialog"', text)
        self.assertIn('data-lazy-body', text)
        self.assertIn('@media (max-width:440px)', text)
        self.assertNotIn("prefers-color-scheme", text)
        self.assertNotIn("theme-toggle", text)
        self.assertNotIn("if (false)", text)
        dashboard = (PROJECT_ROOT / "dashboard.js").read_text(encoding="utf-8")
        self.assertIn("Date.now()", dashboard)
        self.assertIn("__AGENT_TELEMETRY_TEST__", dashboard)
        self.assertIn('new URL("data/telemetry.js", baseURI)', dashboard)
        self.assertIn('script.dataset.telemetryRefresh = "true"', dashboard)
        self.assertIn('snapshotDecision(data, candidate)', dashboard)
        self.assertIn('document.visibilityState === "hidden"', dashboard)
        for forbidden in ("fetch(", "XMLHttpRequest", "location.reload", "WebSocket", "EventSource"):
            self.assertNotIn(forbidden, dashboard)

    def test_dashboard_core_dark_palette_meets_wcag_aa_text_contrast(self) -> None:
        text = (PROJECT_ROOT / "index.html").read_text(encoding="utf-8")

        def rgb(value: str) -> tuple[float, float, float]:
            return tuple(int(value[index : index + 2], 16) / 255 for index in (1, 3, 5))  # type: ignore[return-value]

        def luminance(value: str) -> float:
            channels = [component / 12.92 if component <= 0.04045 else ((component + 0.055) / 1.055) ** 2.4 for component in rgb(value)]
            return 0.2126 * channels[0] + 0.7152 * channels[1] + 0.0722 * channels[2]

        def contrast(foreground: str, background: str) -> float:
            bright, dark = sorted((luminance(foreground), luminance(background)), reverse=True)
            return (bright + 0.05) / (dark + 0.05)

        palette = dict(re.findall(r"--([a-z0-9]+):(#[0-9a-fA-F]{6})", text))
        self.assertGreaterEqual(contrast(palette["text"], palette["bg"]), 4.5)
        self.assertGreaterEqual(contrast(palette["muted"], palette["bg"]), 4.5)
        self.assertGreaterEqual(contrast(palette["text"], palette["panel"]), 4.5)
        self.assertGreaterEqual(contrast(palette["muted"], palette["panel"]), 4.5)

    def test_subscription_config_exposes_vendor_totals_and_calendar_proration(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "subscriptions.local.json"
            write_json(path, {"monthly_usd": {"anthropic": 200, "openai": 200}})
            result = collect.read_subscription_amortization(path, 10)
        self.assertEqual(result["monthly_by_vendor"], {"anthropic": 200.0, "openai": 200.0})
        self.assertEqual(result["monthly_total_usd"], 400.0)
        self.assertEqual(result["usd_per_accepted"], 40.0)
        self.assertEqual(result["allocation_basis"], "calendar_day_proration")
        self.assertAlmostEqual(result["daily_total_usd"], 13.142, places=3)

    def test_claude_slash_usage_snapshot_is_local_normalized_and_stale_aware(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            observed = dt.datetime(2026, 8, 20, 12, tzinfo=UTC)
            collect.record_local_claude_usage(
                root,
                five_hour_used=37,
                five_hour_resets_at="2026-08-20T16:00:00+00:00",
                seven_day_used=61,
                seven_day_resets_at="2026-08-24T00:00:00+00:00",
                now=observed,
            )
            fresh = collect.read_local_claude_usage(root, observed + dt.timedelta(hours=1))
            stale = collect.read_local_claude_usage(root, observed + dt.timedelta(days=8))
        self.assertEqual(fresh["source"], "claude_slash_usage_local_snapshot")
        self.assertEqual(fresh["remaining_percent"], 39.0)
        self.assertEqual(fresh["quota_status"], "available")
        self.assertEqual(stale["quota_status"], "stale")

    def test_measurement_history_accumulates_today_and_never_rewrites_closed_day(self) -> None:
        def observation(day: str, observed_at: str, quota: str) -> dict[str, object]:
            return {
                "schema_version": 2,
                "date": day,
                "observed_at": observed_at,
                "sources": {"suite_state": {"status": "ok", "available": True, "coverage": {}, "skips": {}}},
                "vendors": {
                    "anthropic": {"quota_status": quota, "remaining_status": quota},
                    "openai": {"quota_status": "available", "remaining_status": "available"},
                },
                "accepted_features": 1,
                "rounds": 2,
                "publish": {"status": "success", "reason": "fixture", "last_success_at": observed_at},
            }

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            first = self.minimal_snapshot("2026-08-20", {})
            first["_measurement_observation"] = observation("2026-08-20", "2026-08-20T12:00:00+00:00", "unavailable")
            collect.write_outputs(first, root)
            second = self.minimal_snapshot("2026-08-20", {})
            second["_measurement_observation"] = observation("2026-08-20", "2026-08-20T12:30:00+00:00", "available")
            collect.write_outputs(second, root)
            closed = root / "data" / "history" / "measurement-2026-08-20.json"
            payload = json.loads(closed.read_text(encoding="utf-8"))
            before = closed.read_bytes()
            future = self.minimal_snapshot("2026-08-21", {})
            future["_measurement_observation"] = observation("2026-08-21", "2026-08-21T12:00:00+00:00", "available")
            collect.write_outputs(future, root)
            after = closed.read_bytes()
        self.assertEqual(payload["observations"], 2)
        self.assertEqual(payload["vendors"]["anthropic"]["quota_status_counts"], {"available": 1, "unavailable": 1})
        self.assertEqual(before, after)

    def test_privacy_scanner_detects_paths_and_credentials(self) -> None:
        private_path = "/" + "home/" + "fixture/private"
        credential = "gh" + "p_example"
        self.assertTrue(collect.forbidden_value_violations({"a": private_path, "b": credential}))

    def test_repository_scrub_blocks_seeded_violation_without_echoing_value(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(["git", "init", "-b", "main", str(root)], check=True, stdout=subprocess.DEVNULL)
            seeded = "private" + "@" + "example.invalid"
            (root / "public.txt").write_text(seeded, encoding="utf-8")
            violations = collect.repository_scrub_violations(root)
        self.assertEqual(violations, [{"path": "public.txt", "reason": "email_pattern"}])
        self.assertNotIn(seeded, json.dumps(violations))

    def test_publish_guard_and_state_are_machine_local(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            now = dt.datetime(2026, 8, 20, 12, tzinfo=UTC)
            self.assertTrue(collect.publish_due(root, now))
            collect.record_publish_state(root, "success", "fixture", now)
            self.assertFalse(collect.publish_due(root, now + dt.timedelta(minutes=14, seconds=59)))
            self.assertTrue(collect.publish_due(root, now + dt.timedelta(minutes=15)))
            # Completing late in one bucket must not skip the following slot.
            collect.record_publish_state(root, "success", "fixture", now + dt.timedelta(minutes=3))
            self.assertTrue(collect.publish_due(root, now + dt.timedelta(minutes=15)))
            collect.record_publish_state(root, "failure", "fixture_failure", now + dt.timedelta(hours=21))
            self.assertEqual(collect.read_publish_state(root)["last_success_at"], "2026-08-20T12:03:00+00:00")
            self.assertTrue(collect.publish_due(root, now + dt.timedelta(hours=21, seconds=1)))

    def test_speculative_publish_state_is_due_and_rolls_back_on_failure(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            prior = dt.datetime(2026, 8, 19, 12, tzinfo=UTC)
            collect.record_publish_state(root, "success", "pushed", prior)
            collect.record_publish_state(root, "success", "scheduled_push", prior + dt.timedelta(days=1))
            self.assertTrue(collect.publish_due(root, prior + dt.timedelta(days=1, minutes=1)))
            collect.record_publish_state(root, "failure", "git_push_failed", prior + dt.timedelta(days=1, minutes=2))
            self.assertEqual(collect.read_publish_state(root)["last_success_at"], "2026-08-19T12:00:00+00:00")

    def test_repository_has_no_private_literals_outside_ignored_local_config(self) -> None:
        forbidden = ["/" + "home/" + "fixture", "/" + "mnt/" + "x", "gh" + "o_", "gh" + "p_", "sk-" + "ant", "A" + "KIA"]
        offenders: list[str] = []
        for path in PROJECT_ROOT.rglob("*"):
            if not path.is_file() or path.name == "sources.local.json" or ".git" in path.parts or "__pycache__" in path.parts:
                continue
            if path.suffix not in {".py", ".json", ".js", ".html", ".md", ".txt"} and path.name not in {".gitignore"}:
                continue
            text = path.read_text(encoding="utf-8", errors="replace")
            if any(token in text for token in forbidden):
                offenders.append(str(path.relative_to(PROJECT_ROOT)))
        self.assertEqual(offenders, [])

    def test_governance_routes_to_agents_and_catalog_instead_of_readme_duplication(self) -> None:
        readme = (PROJECT_ROOT / "README.md").read_text(encoding="utf-8")
        agents = (PROJECT_ROOT / "AGENTS.md").read_text(encoding="utf-8")
        claude = (PROJECT_ROOT / "CLAUDE.md").read_text(encoding="utf-8")
        self.assertEqual(readme.count("[AGENTS.md](AGENTS.md)"), 1)
        self.assertEqual(claude.count("[AGENTS.md](AGENTS.md)"), 1)
        self.assertIn("## Data consumers", agents)
        self.assertIn("## Maintainers and agents", agents)
        self.assertIn("data/machine/metrics.jsonl", agents)
        self.assertIn(".githooks/pre-commit", agents)
        self.assertNotIn("### Repository guardrails", readme)
        self.assertNotIn("### Automation inventory", readme)


LOOP_DATASETS = ("rounds", "specs", "tests", "publications", "incidents")


def machine_bytes(out: Path) -> dict[str, bytes]:
    return {name: (out / "data" / "machine" / f"{name}.jsonl").read_bytes() for name in LOOP_DATASETS}


class RetiredLoopHistoryTests(unittest.TestCase):
    def test_historical_loop_attribution_does_not_change_with_new_provider_metadata(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary)
            at = dt.datetime(2026, 9, 9, 10, tzinfo=UTC)
            first = {'rounds': [{'spec': 'fixture', 'round': 1, 'usd': 12}],
                     'row_time': {'fixture': {'seconds': 60}}, 'time': {'seconds': 60}, 'totals': {'tokens': 10}}
            collect.loop_usage_with_last_good(first, state, at)
            path = collect.last_good_path(state, 'loop_usage')
            before = path.read_bytes()
            latest = {**first, 'rounds': [{'spec': 'fixture', 'round': 1, 'usd': 99}],
                      'totals': {'tokens': 20}}
            served, status = collect.loop_usage_with_last_good(latest, state, at+dt.timedelta(days=1), refresh_live=False)
            self.assertEqual(served['rounds'], first['rounds'])
            self.assertEqual(served['totals'], latest['totals'])
            self.assertEqual(status['served_from'], 'last_good')
            self.assertEqual(path.read_bytes(), before)

    def test_retired_loop_sources_serve_last_good_when_their_roots_disappear(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            root = Path(temporary)
            suite, repo, corpus, state = root / "suite", root / "repo", root / "corpus", root / "state"
            make_suite(suite)
            make_agent_repo(repo)
            make_spec_corpus(corpus)
            out = output_project(root)
            config = loop_config(root, suite=suite, repo=repo, corpus=corpus, state=state)
            first_at = dt.datetime(2026, 9, 9, 10, tzinfo=UTC)

            first, _ = collect.collect_snapshot(config, first_at, project_root=out)
            self.assertTrue(first["sources"]["suite_state"]["available"])
            self.assertEqual(first["metrics"]["overview"]["judge_rounds"], 1)
            self.assertEqual(len(first["metrics"]["ledger"]["rounds"]), 1)
            self.assertEqual(first["metrics"]["loop_history"]["served_from"], "live")
            self.assertEqual(first["metrics"]["loop_history"]["last_collected_at"], first["generated_at"])
            first_ledger = json.loads(json.dumps(first["metrics"]["ledger"]))
            first_loop = {key: json.loads(json.dumps(first["metrics"][key])) for key in ("tests", "efficacy", "errors", "judges", "specs", "worth")}
            collect.write_outputs(first, out)
            live_bytes = machine_bytes(out)
            self.assertEqual(len(live_bytes["rounds"].splitlines()), 1)

            # The loop is retired: its state root, repository and spec corpus all disappear.
            for path in (suite, repo, corpus):
                os.rename(path, path.with_name(path.name + ".gone"))
            second_at = first_at + dt.timedelta(minutes=30)
            second, _ = collect.collect_snapshot(config, second_at, project_root=out)
            for name in ("suite_state", "agent_repo", "spec_corpus"):
                with self.subTest(source=name):
                    meta = second["sources"][name]
                    self.assertEqual(meta["status"], "historical")
                    self.assertFalse(meta["available"])
                    self.assertIn("cached_last_good", {item["reason"] for item in meta["skips"]})
            self.assertEqual(second["metrics"]["overview"]["judge_rounds"], 1)
            self.assertEqual(second["metrics"]["overview"]["accepted_rows"], 1)
            self.assertEqual(second["metrics"]["ledger"], first_ledger)
            for key, value in first_loop.items():
                self.assertEqual(second["metrics"][key], value, key)
            history = second["metrics"]["loop_history"]
            self.assertEqual((history["status"], history["retired_on"], history["served_from"]), ("historical", "2026-09-08", "last_good"))
            self.assertEqual(history["last_collected_at"], first["generated_at"])
            collect.write_outputs(second, out)
            self.assertEqual(machine_bytes(out), live_bytes)
            self.assertEqual(collect.commit_subject(second), f"collect: {second['collection']['date']} {second['metrics']['observatory']['totals']['sessions']} sessions")

            # A partial deletion (the seals are gone, the driver log stays) may not shrink published history either.
            for path in (suite, repo, corpus):
                os.rename(path.with_name(path.name + ".gone"), path)
            os.rename(suite / "seals", suite / "seals.gone")
            third, _ = collect.collect_snapshot(config, second_at + dt.timedelta(minutes=30), project_root=out)
            suite_meta = third["sources"]["suite_state"]
            self.assertEqual(suite_meta["status"], "historical")
            self.assertEqual({"cached_last_good", "source_shrunk"} & {item["reason"] for item in suite_meta["skips"]}, {"cached_last_good", "source_shrunk"})
            self.assertTrue(third["sources"]["agent_repo"]["available"])
            self.assertEqual(third["metrics"]["ledger"], first_ledger)
            self.assertEqual(third["metrics"]["loop_history"]["served_from"], "last_good")
            collect.write_outputs(third, out)
            self.assertEqual(machine_bytes(out), live_bytes)
            serialized = json.dumps(second) + json.dumps(third)
            self.assertNotIn("SENTINEL", serialized)
            self.assertEqual(collect.forbidden_value_violations(second), [])

    def test_collection_failure_marks_the_run_and_the_consumer_sees_it_immediately(self) -> None:
        import consumer
        import observatory

        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            root = Path(temporary)
            state = root / "state"
            out = output_project(root, schemas=False)  # no data/schema: the machine layers cannot validate
            config = loop_config(root, suite=root / "no-suite", repo=root / "no-repo", corpus=root / "no-corpus", state=state)
            config["sources"] = {name: {"enabled": False, "root": "<DISABLED>"} for name in collect.SOURCE_NAMES}
            config_path = root / "config.json"
            write_json(config_path, config)
            self.assertEqual(collect.main(["--config", str(config_path), "--project-root", str(out)]), 2)
            failed = consumer.consumer_view(out, state, {})
            self.assertEqual(failed["generation"]["status"], "never-collected")
            self.assertEqual(failed["status"], "unavailable")
            self.assertEqual((failed["collection"]["status"], failed["collection"]["last_error"]), ("failure", "outputs_failed:schema_missing_projects"))
            (out / "data" / "schema").mkdir()
            for schema in (PROJECT_ROOT / "data" / "schema").glob("*.schema.json"):
                (out / "data" / "schema" / schema.name).write_bytes(schema.read_bytes())
            self.assertEqual(collect.main(["--config", str(config_path), "--project-root", str(out)]), 0)
            healthy = consumer.consumer_view(out, state, {})
            connection = consumer.open_read_only(state / observatory.STORE_NAME)
            try:
                statuses = [row[0] for row in connection.execute("SELECT status FROM runs ORDER BY run_id")]
            finally:
                connection.close()
        self.assertEqual(statuses, ["failure", "success"])
        self.assertEqual(healthy["generation"]["status"], "ok")
        self.assertEqual(healthy["status"], "current")
        self.assertEqual((healthy["collection"]["status"], healthy["collection"]["last_error"]), ("success", None))
        self.assertIsInstance(healthy["collection"]["observed_at"], str)



class FilingHistoryTests(unittest.TestCase):
    """AT13: re-filing changes only current-date history files and the regenerated machine rows."""

    def test_refiling_keeps_closed_day_history_bytes_and_files_the_session_under_its_repository(self) -> None:
        from tests.test_observatory import claude_rows, make_repository

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = root / "state"
            out = output_project(root)
            config = loop_config(root, suite=root / "no-suite", repo=root / "no-repo", corpus=root / "no-corpus", state=state)
            config["sources"] = {name: {"enabled": False, "root": "<DISABLED>"} for name in collect.SOURCE_NAMES}
            config_path = root / "config.json"
            write_json(config_path, config)
            folder = root / "work" / "privaterepo"
            folder.mkdir(parents=True)
            rows = claude_rows("refiled", "message-refiled", str(folder))
            rows[0]["timestamp"] = (dt.datetime.now(UTC) - dt.timedelta(days=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
            transcript = root / "transcripts" / "wsl_claude" / "p" / "refiled.jsonl"
            transcript.parent.mkdir(parents=True, exist_ok=True)
            transcript.write_text("".join(json.dumps(row) + "\n" for row in rows), encoding="utf-8")
            self.assertEqual(collect.main(["--config", str(config_path), "--project-root", str(out)]), 0)
            history = out / "data" / "history"
            today = {path.name for path in history.iterdir()}
            # Closed days: one of each written family, frozen under an earlier date.
            for path in sorted(history.iterdir()):
                closed = history / re.sub(r"\d{4}-\d{2}-\d{2}", "2026-08-01", path.name)
                closed.write_bytes(path.read_bytes())
            (history / "daily-2026-08-01.json").write_text('{"date": "2026-08-01"}\n', encoding="utf-8")
            closed_bytes = {path.name: path.read_bytes() for path in history.iterdir() if path.name not in today}
            before = [json.loads(line) for line in (out / "data" / "machine" / "sessions.jsonl").read_text(encoding="utf-8").splitlines()]
            make_repository(folder)  # the folder is now a repository with a recent session
            self.assertEqual(collect.main(["--config", str(config_path), "--project-root", str(out)]), 0)
            after = [json.loads(line) for line in (out / "data" / "machine" / "sessions.jsonl").read_text(encoding="utf-8").splitlines()]
            projects = (out / "data" / "machine" / "projects.jsonl").read_text(encoding="utf-8")
            public = "".join(path.read_text(encoding="utf-8") for path in (out / "data").rglob("*") if path.is_file() and path.suffix in (".json", ".jsonl", ".js"))
            self.assertEqual({path.name: path.read_bytes() for path in history.iterdir() if path.name not in today}, closed_bytes)
        self.assertEqual([(row["project_id"], row["attribution"]) for row in before], [("ad-hoc", "unregistered_cwd")])
        self.assertRegex(after[0]["project_id"], r"^proj-[0-9a-f]{8}$")
        self.assertEqual(after[0]["attribution"], "automatic")
        self.assertEqual((after[0]["tokens"], after[0]["api_equivalent_cost_usd"]), (before[0]["tokens"], before[0]["api_equivalent_cost_usd"]))
        self.assertIn(after[0]["project_id"], projects)
        self.assertNotIn("privaterepo", public)
        self.assertNotIn(temporary, public)


if __name__ == "__main__":
    unittest.main()
