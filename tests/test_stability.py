from __future__ import annotations

import datetime as dt
import contextlib
import fcntl
import json
import os
import signal
import socket
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest import mock

import collect
import stability
from tools import attention


PROJECT_ROOT = Path(__file__).resolve().parents[1]
UTC = dt.timezone.utc


class StabilityTests(unittest.TestCase):
    def test_tracked_manifest_accepts_repo_and_rejects_planted_tracked_file(self) -> None:
        self.assertEqual(stability.tracked_manifest_violations(PROJECT_ROOT), [])
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(["git", "init", "-b", "main", str(root)], check=True, stdout=subprocess.DEVNULL)
            (root / "README.md").write_text("safe\n", encoding="utf-8")
            (root / "accidental-notes.txt").write_text("local\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(root), "add", "--", "README.md", "accidental-notes.txt"], check=True)
            violations = stability.tracked_manifest_violations(root)
        self.assertEqual(violations, ["accidental-notes.txt"])

    def test_every_machine_dataset_and_schema_is_allowlisted_for_publication(self) -> None:
        import observatory

        for name in observatory.DATASET_NAMES:
            with self.subTest(dataset=name):
                self.assertTrue(stability.tracked_path_allowed(f"data/machine/{name}.jsonl"))
                self.assertIn(f"data/schema/{name}.schema.json", stability.STATIC_TRACKED_PATHS)
        self.assertTrue(stability.tracked_path_allowed("data/machine/MANIFEST.json"))
        self.assertFalse(stability.tracked_path_allowed("data/machine/private.jsonl"))

    def test_doctor_reports_failed_publication_and_collection_immediately(self) -> None:
        import observatory

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "repo"
            state = Path(temporary) / "state"
            root.mkdir()
            state.mkdir()
            subprocess.run(["git", "init", "-b", "main", str(root)], check=True, stdout=subprocess.DEVNULL)
            (root / "README.md").write_text("safe\n", encoding="utf-8")
            (root / "data").mkdir()
            (root / "data" / "telemetry.json").write_text(json.dumps({"schema_version": 2}), encoding="utf-8")
            (root / "prices.json").write_text(json.dumps({"schema_version": 2, "verified_at": "2026-09-01"}), encoding="utf-8")
            now = dt.datetime(2026, 9, 9, 10, tzinfo=UTC)
            failure = {"schema_version": 2, "status": "failure", "reason": "collect_failed", "last_attempt_at": "2026-09-09T09:38:00+00:00", "last_success_at": "2026-09-09T08:18:46+00:00"}
            (state / "publish-status.json").write_text(json.dumps(failure), encoding="utf-8")
            self.assertEqual(stability._publish_status(state, now), ("warn", "status_failure_reason_collect_failed_last_success_age_hours_1.7"))
            (state / "publish-status.json").write_text(json.dumps({**failure, "status": "success", "reason": "pushed"}), encoding="utf-8")
            self.assertEqual(stability._publish_status(state, now), ("warn", "last_success_age_hours_1.7"))
            (state / "publish-status.json").write_text(json.dumps({**failure, "status": "success", "last_success_at": "2026-09-09T09:50:00+00:00"}), encoding="utf-8")
            self.assertEqual(stability._publish_status(state, now), ("ok", "last_success_age_hours_0.2"))
            self.assertEqual(stability._collection_status(state), ("warn", "store_absent"))
            store = observatory.connect_store(state / stability.OBSERVATORY_STORE)
            try:
                self.assertEqual(stability._collection_status(state), ("warn", "no_completed_collection"))
                with store:
                    store.execute("INSERT INTO runs(started_at,finished_at,mode,status,detail_code) VALUES(?,?,?,?,?)", ("2026-09-09T09:30:00+00:00", "2026-09-09T09:31:00+00:00", "incremental", "failure", "outputs_failed:schema_validation_outcomes_enum:environment"))
                    store.execute("INSERT INTO runs(started_at,mode,status,detail_code) VALUES(?,?,?,?)", ("2026-09-09T10:00:00+00:00", "incremental", "collected", "outputs_pending"))
                self.assertEqual(stability._collection_status(state), ("warn", "latest_failure_outputs_failed:schema_validation_outcomes_enum:environment"))
                (state / "publish-status.json").write_text(json.dumps(failure), encoding="utf-8")
                doctor = stability.run_doctor({"schema_version": 2}, root, state, now, {"suite_state": {"status": "historical", "available": False}})
                checks = {item["name"]: item for item in doctor["checks"]}
                self.assertEqual(checks["last_collection"]["status"], "warn")
                self.assertIn("outputs_failed", checks["last_collection"]["detail"])
                self.assertEqual(checks["publish"]["status"], "warn")
                self.assertIn("status_failure_reason_collect_failed", checks["publish"]["detail"])
                self.assertEqual(checks["sources"]["detail"], "available_0_of_0")  # a historical source is not expected live
                with store:
                    store.execute("UPDATE runs SET status='success', detail_code='ok', finished_at='2026-09-09T10:01:00+00:00' WHERE status='collected'")
                self.assertEqual(stability._collection_status(state), ("ok", "latest_success_ok"))
            finally:
                store.close()

    def test_collection_log_counts_real_gaps_and_open_gap(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "collect.log").write_text(
                "\n".join(
                    [
                        "2026-08-20T10:00:00Z mode=refresh trigger=cron start",
                        "2026-08-20T10:00:10Z mode=refresh trigger=cron finish exit=0",
                        "2026-08-20T10:30:00Z mode=refresh trigger=cron start",
                        "2026-08-20T10:30:10Z mode=refresh trigger=cron finish exit=0",
                        "2026-08-20T12:00:00Z mode=refresh trigger=cron start",
                    ]
                )
                + "\n",
                encoding="utf-8",
            )
            result = stability.parse_collection_log(root, dt.datetime(2026, 8, 20, 13, tzinfo=UTC))
        self.assertEqual(result["status"], "gap")
        self.assertGreaterEqual(result["missed_intervals"], 3)
        self.assertTrue(result["gaps"][-1]["open"])

    def test_cadence_cutover_preserves_legacy_counts_and_measures_new_gaps(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "collect.log").write_text(
                "2026-10-01T10:00:00Z mode=refresh trigger=cron start\n"
                "2026-10-01T10:30:00Z mode=refresh trigger=cron start\n"
                "2026-10-01T11:30:00Z mode=refresh trigger=cron cadence_minutes=5 start\n"
                "2026-10-01T11:35:00Z mode=refresh trigger=cron cadence_minutes=5 start\n"
                "2026-10-01T11:45:00Z mode=refresh trigger=cron cadence_minutes=5 start\n",
                encoding="utf-8",
            )
            value = stability.parse_collection_log(root, dt.datetime(2026, 10, 1, 11, 45, tzinfo=UTC))
        self.assertEqual(value["expected_interval_minutes"], 15)
        self.assertEqual(value["missed_intervals"], 2)
        self.assertEqual([row["expected_interval_minutes"] for row in value["gaps"]], [30, 5])
        self.assertEqual(value["malformed_log_records"], 0)

    def test_cron_contract_requires_fifteen_minutes_and_no_reboot_entry(self) -> None:
        lines = (
            "*/15 * * * * nice ionice wrapper refresh cron # agent-telemetry-refresh\n"
            "17 3 * * * nice ionice wrapper publish cron # agent-telemetry-publish\n"
        )
        reboot = "@reboot nice ionice wrapper catchup reboot # agent-telemetry-reboot\n"
        for text, expected in ((lines, "ok"), (lines.replace("*/15", "*/5"), "warn"),
                               (lines + reboot, "warn"), (lines + lines.splitlines()[0] + "\n", "warn")):
            with self.subTest(expected=expected), mock.patch("stability.subprocess.run", return_value=subprocess.CompletedProcess([], 0, stdout=text)):
                self.assertEqual(stability._cron_status()[0], expected)

    def test_clock_watermark_blocks_backward_time_without_advancing_it(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            high = dt.datetime(2026, 8, 20, 12, tzinfo=UTC)
            stability.record_clock_success(root, high)
            result = stability.check_clock(root, high - dt.timedelta(minutes=5))
            stored = json.loads((root / stability.CLOCK_FILE).read_text(encoding="utf-8"))
        self.assertFalse(result["allowed"])
        self.assertEqual(result["status"], "clock_skew")
        self.assertEqual(stored["last_success_at"], "2026-08-20T12:00:00+00:00")

    def test_windows_freshness_gate_is_a_fast_noop_only_after_completed_collection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            now = dt.datetime(2026, 8, 20, 12, tzinfo=UTC)
            never = stability.collection_freshness(root, now, 20)
            stability.record_clock_success(root, now - dt.timedelta(minutes=10))
            fresh = stability.collection_freshness(root, now, 20)
            stale = stability.collection_freshness(root, now + dt.timedelta(minutes=11), 20)
        self.assertEqual(never["status"], "never_completed")
        self.assertTrue(fresh["fresh"])
        self.assertFalse(stale["fresh"])

    def test_windows_task_check_requires_both_exact_names(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            executable = Path(temporary) / "schtasks.exe"
            executable.write_bytes(b"fixture")
            xml = """<?xml version="1.0"?>
<Task xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
  <Triggers>{trigger}</Triggers>
  <Principals><Principal><LogonType>InteractiveToken</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal></Principals>
  <Settings><StartWhenAvailable>true</StartWhenAvailable><DisallowStartIfOnBatteries>{battery}</DisallowStartIfOnBatteries><StopIfGoingOnBatteries>false</StopIfGoingOnBatteries><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy></Settings>
  <Actions><Exec><Command>wsl.exe</Command><Arguments>-d Ubuntu -- /local/agent-telemetry/run-telemetry.sh {action}</Arguments></Exec></Actions>
</Task>"""

            def query(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                name = args[3]
                if name == "agent-telemetry-logon":
                    body = xml.format(trigger="<LogonTrigger><Delay>PT5M</Delay></LogonTrigger>", battery="false", action="catchup windows-task-logon")
                else:
                    body = xml.format(
                        trigger="<TimeTrigger><Repetition><Interval>PT30M</Interval></Repetition></TimeTrigger>",
                        battery="false",
                        action="refresh windows-task-continuity",
                    )
                return subprocess.CompletedProcess(args, 0, stdout=body)

            complete = mock.Mock(side_effect=query)
            with mock.patch.object(stability, "WINDOWS_SCHTASKS", executable), mock.patch("stability.subprocess.run", complete):
                status, detail = stability._windows_task_status()
        self.assertEqual((status, detail), ("ok", "two_tasks_action_schedule_and_power_policy_ok"))
        queried = [call.args[0][3] for call in complete.call_args_list]
        self.assertEqual(tuple(queried), stability.WINDOWS_TASK_NAMES)

    def test_windows_task_check_accepts_s4u_headless_continuity(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            executable = Path(temporary) / "schtasks.exe"
            executable.write_bytes(b"fixture")
            xml = """<Task xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
<Triggers>{trigger}</Triggers><Principals><Principal><LogonType>{logon}</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal></Principals><Settings><StartWhenAvailable>true</StartWhenAvailable><DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries><StopIfGoingOnBatteries>false</StopIfGoingOnBatteries><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy></Settings>
<Actions><Exec><Command>wsl.exe</Command><Arguments>-d Ubuntu -- /local/agent-telemetry/run-telemetry.sh {action}</Arguments></Exec></Actions></Task>"""

            def query(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                logon = args[3] == "agent-telemetry-logon"
                body = xml.format(
                    trigger="<LogonTrigger><Delay>PT5M</Delay></LogonTrigger>" if logon else "<TimeTrigger><Repetition><Interval>PT30M</Interval></Repetition></TimeTrigger>",
                    logon="InteractiveToken" if logon else "S4U",
                    action="catchup windows-task-logon" if logon else "refresh windows-task-continuity",
                )
                return subprocess.CompletedProcess(args, 0, stdout=body)

            with mock.patch.object(stability, "WINDOWS_SCHTASKS", executable), mock.patch("stability.subprocess.run", side_effect=query):
                status, detail = stability._windows_task_status()
        self.assertEqual((status, detail), ("ok", "two_tasks_action_schedule_and_power_policy_ok"))

    def test_windows_task_check_rejects_default_battery_policy(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            executable = Path(temporary) / "schtasks.exe"
            executable.write_bytes(b"fixture")
            xml = """<Task xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
<Triggers>{trigger}</Triggers><Principals><Principal><LogonType>InteractiveToken</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal></Principals><Settings><StartWhenAvailable>true</StartWhenAvailable><DisallowStartIfOnBatteries>{battery}</DisallowStartIfOnBatteries><StopIfGoingOnBatteries>false</StopIfGoingOnBatteries><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy></Settings>
<Actions><Exec><Command>wsl.exe</Command><Arguments>-d Ubuntu -- /local/agent-telemetry/run-telemetry.sh {action}</Arguments></Exec></Actions></Task>"""

            def query(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                logon = args[3] == "agent-telemetry-logon"
                body = xml.format(
                    trigger="<LogonTrigger><Delay>PT5M</Delay></LogonTrigger>" if logon else "<TimeTrigger><Repetition><Interval>PT30M</Interval></Repetition></TimeTrigger>",
                    battery="false" if logon else "true",
                    action="catchup windows-task-logon" if logon else "refresh windows-task-continuity",
                )
                return subprocess.CompletedProcess(args, 0, stdout=body)

            with mock.patch.object(stability, "WINDOWS_SCHTASKS", executable), mock.patch("stability.subprocess.run", side_effect=query):
                status, detail = stability._windows_task_status()
        self.assertEqual((status, detail), ("warn", "task_power_policy_mismatch"))

    def test_windows_task_check_enforces_availability_without_requiring_schema_defaults(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            executable = Path(temporary) / "schtasks.exe"
            executable.write_bytes(b"fixture")
            xml = """<Task xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
<Triggers>{trigger}</Triggers><Principals><Principal><LogonType>InteractiveToken</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal></Principals><Settings>{policy}<DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries><StopIfGoingOnBatteries>false</StopIfGoingOnBatteries><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy></Settings>
<Actions><Exec><Command>wsl.exe</Command><Arguments>-d Ubuntu -- /local/agent-telemetry/run-telemetry.sh {action}</Arguments></Exec></Actions></Task>"""

            def status(policy: str, *, trigger_enabled: bool = True) -> tuple[str, str]:
                def query(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                    logon = args[3] == "agent-telemetry-logon"
                    enabled = "" if trigger_enabled else "<Enabled>false</Enabled>"
                    body = xml.format(
                        trigger=(
                            f"<LogonTrigger><Delay>PT5M</Delay>{enabled}</LogonTrigger>"
                            if logon
                            else f"<TimeTrigger>{enabled}<Repetition><Interval>PT30M</Interval></Repetition></TimeTrigger>"
                        ),
                        policy=policy,
                        action="catchup windows-task-logon" if logon else "refresh windows-task-continuity",
                    )
                    return subprocess.CompletedProcess(args, 0, stdout=body)

                with mock.patch.object(stability, "WINDOWS_SCHTASKS", executable), mock.patch("stability.subprocess.run", side_effect=query):
                    return stability._windows_task_status()

            self.assertEqual(status("<StartWhenAvailable>true</StartWhenAvailable>"), ("ok", "two_tasks_action_schedule_and_power_policy_ok"))
            for policy in (
                "",
                "<StartWhenAvailable>false</StartWhenAvailable>",
                "<StartWhenAvailable>true</StartWhenAvailable><Enabled>false</Enabled>",
            ):
                with self.subTest(policy=policy):
                    self.assertEqual(status(policy), ("warn", "task_availability_policy_mismatch"))
            self.assertEqual(
                status("<StartWhenAvailable>true</StartWhenAvailable><WakeToRun>true</WakeToRun>"),
                ("warn", "task_power_policy_mismatch"),
            )
            self.assertEqual(
                status("<StartWhenAvailable>true</StartWhenAvailable>", trigger_enabled=False),
                ("warn", "task_availability_policy_mismatch"),
            )

    def test_doctor_emits_text_and_required_check_names(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "repo"
            state = Path(temporary) / "state"
            root.mkdir()
            state.mkdir()
            subprocess.run(["git", "init", "-b", "main", str(root)], check=True, stdout=subprocess.DEVNULL)
            (root / "README.md").write_text("safe\n", encoding="utf-8")
            subprocess.run(["git", "-C", str(root), "add", "--", "README.md"], check=True)
            (root / "data").mkdir()
            (root / "data" / "telemetry.json").write_text(json.dumps({"schema_version": 2}), encoding="utf-8")
            (root / "prices.json").write_text(json.dumps({"schema_version": 2, "verified_at": "2026-08-20"}), encoding="utf-8")
            (state / stability.DISK_FILE).write_text(json.dumps({"headline": "not_a_near_term_concern"}), encoding="utf-8")
            result = stability.run_doctor(
                {"schema_version": 2},
                root,
                state,
                dt.datetime(2026, 8, 20, 12, tzinfo=UTC),
                {"suite_state": {"status": "ok", "available": True}},
            )
        names = {item["name"] for item in result["checks"]}
        self.assertTrue({"sources", "scan_caches", "collection_cadence", "publish", "pages", "claude_usage_capture", "attention", "scheduler", "windows_tasks", "lock", "prices", "schemas", "observatory_store", "provider_roots", "code_sources", "machine_manifest", "reconciliation", "git_hooks", "git_integrity", "tracked_manifest", "clock", "collection_age", "disk"} <= names)
        # The page payload carries at most 24 doctor checks; every check must still fit.
        self.assertLessEqual(len(result["checks"]), 24)
        self.assertIn("[doctor] status=", stability.doctor_text(result))

    def test_code_sources_doctor_names_stalled_and_unreadable_git_sources(self) -> None:
        import observatory

        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary)
            config = {"observatory": {"code_roots": [{"root_id": f"code_{index}"} for index in range(3)]}}
            self.assertEqual(stability._code_sources_status({}, state), ("ok", "not_configured"))
            connection = observatory.connect_store(state / stability.OBSERVATORY_STORE)
            rows = [("code_0", "current", None), ("code_1", "retained-last-good", "code_history_rewritten"), ("code_2", "unavailable", "git_read_failed"),
                    ("code_old", "disabled", "source_disabled")]
            with connection:
                for root_id, status, detail in rows:
                    connection.execute("INSERT INTO code_roots VALUES(?,?,?,?,?,?,?)", (root_id, "fixture", "/PRIVATE_PATH_SENTINEL", status, detail, None, "{}"))
            self.assertEqual(stability._code_sources_status(config, state),
                             ("warn", "current_1_partial_0_retained_1_unavailable_1_of_3_code_history_rewritten+git_read_failed"))
            with connection:
                connection.execute("UPDATE code_roots SET status='current',detail_code=NULL WHERE root_id<>'code_old'")
                connection.execute("UPDATE code_roots SET status='partial',detail_code='code_history_rewritten' WHERE root_id='code_1'")
            connection.close()
            status, detail = stability._code_sources_status(config, state)
            self.assertEqual((status, detail), ("ok", "current_2_partial_1_retained_0_unavailable_0_of_3"))
            self.assertNotIn("PRIVATE_PATH_SENTINEL", detail)

    def test_claude_usage_capture_doctor_tracks_attempt_and_cache_age(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            now = dt.datetime(2026, 8, 20, 17, 30, tzinfo=UTC)
            config = {"claude_usage_capture": {"enabled": True, "max_cache_age_seconds": 3600}}
            (root / stability.CLAUDE_USAGE_CAPTURE_FILE).write_text(
                json.dumps(
                    {
                        "status": "automatic_success",
                        "last_attempt_at": "2026-08-20T17:29:58+00:00",
                        "last_success_at": "2026-08-20T17:25:00+00:00",
                    }
                ),
                encoding="utf-8",
            )
            healthy = stability._claude_usage_capture_status(config, root, now)
            (root / stability.CLAUDE_USAGE_CAPTURE_FILE).write_text(
                json.dumps(
                    {
                        "status": "automatic_timeout",
                        "last_attempt_at": "2026-08-20T17:29:58+00:00",
                        "last_success_at": "2026-08-20T17:25:00+00:00",
                    }
                ),
                encoding="utf-8",
            )
            failed = stability._claude_usage_capture_status(config, root, now)
        self.assertEqual(healthy[0], "ok")
        self.assertIn("automatic_success", healthy[1])
        self.assertEqual(failed[0], "warn")
        self.assertIn("automatic_timeout", failed[1])

    def test_attention_doctor_is_sanitized_and_checks_ledger_permissions(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary)
            now = dt.datetime(2026, 8, 20, 17, 30, tzinfo=UTC)
            healthy = stability._attention_status(
                {"attention": {"publish_attention_aggregates": False}},
                PROJECT_ROOT,
                state,
                now,
            )
            ledger = state / "attention-intervals.jsonl"
            ledger.write_text("", encoding="utf-8")
            ledger.chmod(0o644)
            invalid = stability._attention_status(
                {"attention": {"publish_attention_aggregates": True}},
                PROJECT_ROOT,
                state,
                now,
            )
        self.assertEqual(healthy[0], "ok")
        self.assertIn("publication_disabled", healthy[1])
        self.assertIn("ledger_ok", healthy[1])
        self.assertIn("active_no", healthy[1])
        self.assertEqual(invalid[0], "warn")
        self.assertIn("ledger_permissions_invalid", invalid[1])
        self.assertNotIn(str(state), invalid[1])

    def test_attention_doctor_treats_acknowledged_cancel_as_normal_evidence(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            state = Path(temporary) / "state"
            started = dt.datetime(2026, 8, 20, 17, tzinfo=UTC)
            attention.start_timer(PROJECT_ROOT, state, "obsidian-agent", "review", now=started)
            attention.cancel_timer(state, acknowledge_cancel=True, now=started + dt.timedelta(minutes=5))
            result = stability._attention_status(
                {"attention": {"publish_attention_aggregates": False}},
                PROJECT_ROOT,
                state,
                started + dt.timedelta(minutes=6),
            )
        self.assertEqual(result[0], "ok")
        self.assertIn("excluded_0_cancelled_1", result[1])

    def test_attention_doctor_uses_same_snapshot_closed_history_conflicts(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            result = stability._attention_status(
                {},
                PROJECT_ROOT,
                Path(temporary),
                dt.datetime(2026, 8, 21, 12, tzinfo=UTC),
                current_attention={"closed_history_conflicts": 2},
            )
        self.assertEqual(result[0], "warn")
        self.assertIn("closed_conflicts_2", result[1])

    def test_attention_doctor_fails_on_corrupt_public_closed_history(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            root = Path(temporary) / "repo"
            state = Path(temporary) / "state"
            (root / "data" / "schema").mkdir(parents=True)
            (root / "data" / "machine").mkdir(parents=True)
            (root / "projects.json").write_bytes((PROJECT_ROOT / "projects.json").read_bytes())
            (root / "data" / "schema" / "attention_days.schema.json").write_bytes(
                (PROJECT_ROOT / "data" / "schema" / "attention_days.schema.json").read_bytes()
            )
            (root / "data" / "machine" / "attention_days.jsonl").write_text(
                '{"attention_seconds":-1}\n', encoding="utf-8"
            )
            result = stability._attention_status(
                {"attention": {"publish_attention_aggregates": True}},
                root,
                state,
                dt.datetime(2026, 8, 20, 12, tzinfo=UTC),
            )
        self.assertEqual(result[0], "fail")
        self.assertIn("public_attention", result[1])
        self.assertNotIn(str(root), result[1])

    def test_git_hook_doctor_requires_local_path_and_executable_hooks(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(["git", "init", "-b", "main", str(root)], check=True, stdout=subprocess.DEVNULL)
            (root / ".githooks").mkdir()
            for name in ("pre-commit", "pre-push"):
                path = root / ".githooks" / name
                path.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
                path.chmod(0o755)
            subprocess.run(["git", "-C", str(root), "config", "--local", "core.hooksPath", ".githooks"], check=True)
            self.assertEqual(stability._git_hooks_status(root), ("ok", "path_and_two_executable_hooks_ok"))
            (root / ".githooks" / "pre-push").unlink()
            self.assertEqual(stability._git_hooks_status(root), ("fail", "executable_1_of_2"))

    def test_history_audit_reports_machine_metadata_without_echoing_value(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            subprocess.run(["git", "init", "-b", "main", str(root)], check=True, stdout=subprocess.DEVNULL)
            subprocess.run(["git", "-C", str(root), "config", "user.name", "fixture"], check=True)
            subprocess.run(["git", "-C", str(root), "config", "user.email", "fixture" + "@" + "example.invalid"], check=True)
            key = "host" + "name"
            value = socket.gethostname()
            (root / "public.json").write_text(json.dumps({key: value}), encoding="utf-8")
            subprocess.run(["git", "-C", str(root), "add", "--", "public.json"], check=True)
            subprocess.run(["git", "-C", str(root), "commit", "-m", "fixture"], check=True, stdout=subprocess.DEVNULL)
            audit = collect.repository_history_audit(root)
        reasons = {item["reason"] for item in audit["findings"]}
        self.assertIn("machine_metadata_key", reasons)
        self.assertIn("machine_metadata_value", reasons)
        self.assertNotIn(value, json.dumps(audit))
        self.assertEqual(audit["personal_identity_commits"], 1)

    def test_pages_check_records_success_and_clears_request(self) -> None:
        class Response:
            status = 200

            def __enter__(self) -> "Response":
                return self

            def __exit__(self, *_args: object) -> None:
                return None

            def read(self, _limit: int) -> bytes:
                return b"<html><head><title>Agent telemetry</title></head></html>"

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            collect.request_pages_check(root, "abc123")
            with mock.patch("collect.urllib.request.urlopen", return_value=Response()):
                result = collect.check_pages_outcome(root, dt.datetime(2026, 8, 20, 12, tzinfo=UTC), delays=(0,))
            request_exists = (root / "pages-check-request.json").exists()
        self.assertEqual(result["status"], "success")
        self.assertFalse(request_exists)

    def test_wrapper_checks_pages_only_after_lock_supervisor_returns(self) -> None:
        script = (PROJECT_ROOT / "run-telemetry.sh").read_text(encoding="utf-8")
        supervisor = script.index('python3 "$PROJECT_ROOT/stability.py" --lock-run')
        pages = script.index('python3 "$PROJECT_ROOT/collect.py" --check-pages')
        fresh_gate = script.index('--fresh-within-minutes "$WINDOWS_FRESH_MINUTES"')
        capture = script.index('python3 "$PROJECT_ROOT/collect.py" --capture-claude-usage')
        collection = script.index('python3 "$PROJECT_ROOT/collect.py";', capture)
        self.assertLess(supervisor, pages)
        self.assertLess(fresh_gate, capture)
        self.assertLess(capture, collection)
        self.assertNotIn('exec python3 "$PROJECT_ROOT/stability.py"', script)
        self.assertNotIn('--check-pages\n    )', script)
        self.assertIn('--fresh-within-minutes "$WINDOWS_FRESH_MINUTES"', script)
        self.assertIn('windows-task-*', script)

    def test_wrapper_catchup_respects_publish_due_and_due_bypasses_fresh_noop(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = root / "state"
            trace = root / "trace"
            wrapper = root / "run-telemetry.sh"
            wrapper.write_bytes((PROJECT_ROOT / "run-telemetry.sh").read_bytes())
            (root / "cadence.py").write_bytes((PROJECT_ROOT / "cadence.py").read_bytes())
            wrapper.chmod(0o755)
            (root / "collect.py").write_text(
                """import os,sys
with open(os.environ['TRACE'], 'a', encoding='utf-8') as handle:
    handle.write('collect ' + ' '.join(sys.argv[1:]) + '\\n')
if sys.argv[1:] == ['--publish-due']:
    raise SystemExit(0 if os.environ.get('PUBLISH_DUE') == '1' else 1)
""",
                encoding="utf-8",
            )
            (root / "stability.py").write_text(
                """import os,sys
with open(os.environ['TRACE'], 'a', encoding='utf-8') as handle:
    handle.write('stability ' + ' '.join(sys.argv[1:]) + '\\n')
if '--fresh-within-minutes' in sys.argv:
    raise SystemExit(0 if os.environ.get('COLLECTION_FRESH') == '1' else 1)
""",
                encoding="utf-8",
            )
            (root / "publish.py").write_text(
                """import os,sys
with open(os.environ['TRACE'], 'a', encoding='utf-8') as handle:
    handle.write('publish ' + ' '.join(sys.argv[1:]) + '\\n')
""",
                encoding="utf-8",
            )
            environment = {
                **os.environ,
                "AGENT_TELEMETRY_LOCKED": "1",
                "AGENT_TELEMETRY_STATE_DIR": str(state),
                "COLLECTION_FRESH": "1",
                "PYTHONDONTWRITEBYTECODE": "1",
                "TRACE": str(trace),
            }

            not_due = subprocess.run(
                [str(wrapper), "catchup", "reboot"],
                check=False,
                env={**environment, "PUBLISH_DUE": "0"},
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            self.assertEqual(not_due.returncode, 0)
            not_due_trace = trace.read_text(encoding="utf-8")
            self.assertIn("collect --publish-due", not_due_trace)
            self.assertIn("collect --capture-claude-usage", not_due_trace)
            self.assertIn("collect \n", not_due_trace)
            self.assertNotIn("collect --scrub", not_due_trace)
            self.assertNotIn("publish --repo", not_due_trace)

            trace.unlink()
            fallback = subprocess.run(
                [str(wrapper), "refresh", "windows-task-continuity"],
                check=False,
                env={**environment, "PUBLISH_DUE": "0"},
                capture_output=True,
                text=True,
            )
            self.assertEqual(fallback.returncode, 0)
            self.assertIn("state=fresh_noop", fallback.stdout)
            fallback_trace = trace.read_text(encoding="utf-8")
            self.assertIn("--fresh-within-minutes 15", fallback_trace)
            self.assertNotIn("--capture-claude-usage", fallback_trace)
            self.assertNotIn("--update-source", fallback_trace)

            trace.unlink()
            due = subprocess.run(
                [str(wrapper), "catchup", "windows-task-logon"],
                check=False,
                env={**environment, "PUBLISH_DUE": "1"},
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            self.assertEqual(due.returncode, 0)
            due_trace = trace.read_text(encoding="utf-8")
            self.assertNotIn("--fresh-within-minutes", due_trace)
            self.assertIn("collect --scrub", due_trace)
            self.assertIn("collect --commit-existing", due_trace)
            self.assertIn("publish --repo", due_trace)

    def _stage_wrapper(self, root: Path) -> Path:
        """A wrapper copy whose collector/publisher stubs fail at the stage named by FAIL_STAGE."""
        wrapper = root / "run-telemetry.sh"
        wrapper.write_bytes((PROJECT_ROOT / "run-telemetry.sh").read_bytes())
        (root / "cadence.py").write_bytes((PROJECT_ROOT / "cadence.py").read_bytes())
        wrapper.chmod(0o755)
        (root / "collect.py").write_text(
            """import os,sys
args = sys.argv[1:]
with open(os.environ['TRACE'], 'a', encoding='utf-8') as handle:
    handle.write('collect ' + ' '.join(args) + '\\n')
fail = os.environ.get('FAIL_STAGE')
if args == ['--publish-due']:
    raise SystemExit(0)
if args == [] and fail == 'collect':
    raise SystemExit(2)
if args == ['--scrub'] and fail == 'scrub':
    raise SystemExit(3)
if args == ['--commit-existing'] and fail == 'commit':
    raise SystemExit(4)
if args == ['--commit-existing'] and fail == 'commit_crash':
    raise SystemExit(1)
""",
            encoding="utf-8",
        )
        (root / "stability.py").write_text("raise SystemExit(1)\n", encoding="utf-8")
        (root / "publish.py").write_text(
            """import os,sys
with open(os.environ['TRACE'], 'a', encoding='utf-8') as handle:
    handle.write('publish ' + ' '.join(sys.argv[1:3]) + '\\n')
raise SystemExit({'publish': 5, 'partial': 6}.get(os.environ.get('FAIL_STAGE'), 0))
""",
            encoding="utf-8",
        )
        return wrapper

    def test_wrapper_reports_each_publication_stage_and_stops_at_the_failed_one(self) -> None:
        cases = {
            "collect": (2, "collect=failed scrub=not_run commit=not_run publish=not_run", "--record-publish failure --publish-reason collect_failed --publish-stage collect"),
            "scrub": (3, "collect=ok scrub=blocked commit=not_run publish=not_run", "--record-publish blocked --publish-reason scrub_gate --publish-stage scrub"),
            "commit": (4, "collect=ok scrub=ok commit=failed publish=not_run", None),
            "commit_crash": (4, "collect=ok scrub=ok commit=failed publish=not_run", "--record-publish failure --publish-reason collect_commit_failed --publish-stage commit"),
            "publish": (5, "collect=ok scrub=ok commit=ok publish=failed", None),
            "partial": (0, "collect=ok scrub=ok commit=ok publish=partial", None),
            "none": (0, "collect=ok scrub=ok commit=ok publish=ok", None),
        }
        for stage, (expected_exit, stages, record) in cases.items():
            with self.subTest(stage=stage), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                state = root / "state"
                trace = root / "trace"
                wrapper = self._stage_wrapper(root)
                result = subprocess.run(
                    [str(wrapper), "publish", "manual"],
                    check=False,
                    env={**os.environ, "AGENT_TELEMETRY_LOCKED": "1", "AGENT_TELEMETRY_STATE_DIR": str(state), "PYTHONDONTWRITEBYTECODE": "1", "TRACE": str(trace), "FAIL_STAGE": stage},
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                lines = trace.read_text(encoding="utf-8").splitlines()
                self.assertEqual(result.returncode, expected_exit)
                self.assertIn(f"stages {stages}", result.stdout)
                self.assertIn(f"finish exit={expected_exit}", result.stdout)
                records = [line for line in lines if "--record-publish" in line]
                self.assertEqual(records, [f"collect {record}"] if record else [])
                ran_publisher = any(line.startswith("publish --repo") for line in lines)
                self.assertEqual(ran_publisher, stage in {"publish", "partial", "none"})
                if stage in {"collect", "scrub"}:
                    self.assertNotIn("collect --commit-existing", lines)

    def test_wrapper_takes_over_published_source_first_and_goes_on_with_the_new_version(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            trace = root / "trace"
            wrapper = self._stage_wrapper(root)
            publisher = (root / "publish.py").read_text(encoding="utf-8")
            (root / "publish.py").write_text(
                publisher.replace(
                    "raise SystemExit(",
                    """if '--update-source' in sys.argv:
    from pathlib import Path
    here = Path(__file__).with_name('run-telemetry.sh')
    new = here.with_name('new.sh')
    new.write_text(here.read_text().replace('COLLECT_STAGE=failed', 'echo the new version runs; COLLECT_STAGE=failed'))
    new.chmod(0o755)
    new.replace(here)
    raise SystemExit(10)
raise SystemExit(""",
                    1,
                ),
                encoding="utf-8",
            )
            result = subprocess.run(
                [str(wrapper), "publish", "manual"],
                check=False,
                env={**os.environ, "AGENT_TELEMETRY_LOCKED": "1", "AGENT_TELEMETRY_STATE_DIR": str(root / "state"), "PYTHONDONTWRITEBYTECODE": "1", "TRACE": str(trace)},
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            lines = trace.read_text(encoding="utf-8").splitlines()
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(sum("--update-source" in line for line in lines), 1)  # the new version doesn't ask again
        self.assertEqual(result.stdout.count("the new version runs"), 1)
        self.assertLess(next(i for i, line in enumerate(lines) if "--update-source" in line), lines.index("collect --capture-claude-usage"))
        self.assertEqual(lines.count("collect "), 1)

    def test_wrapper_collects_although_the_published_source_could_not_be_taken_over(self) -> None:
        for code in (4, 5):
            with self.subTest(code=code), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                trace = root / "trace"
                wrapper = self._stage_wrapper(root)
                publisher = (root / "publish.py").read_text(encoding="utf-8")
                (root / "publish.py").write_text(publisher.replace("raise SystemExit(", f"if '--update-source' in sys.argv:\n    raise SystemExit({code})\nraise SystemExit(", 1), encoding="utf-8")
                result = subprocess.run(
                    [str(wrapper), "publish", "manual"],
                    check=False,
                    env={**os.environ, "AGENT_TELEMETRY_LOCKED": "1", "AGENT_TELEMETRY_STATE_DIR": str(root / "state"), "PYTHONDONTWRITEBYTECODE": "1", "TRACE": str(trace)},
                    stdout=subprocess.PIPE,
                    stderr=subprocess.PIPE,
                    text=True,
                )
                self.assertEqual(result.returncode, 0)
                self.assertIn("source_update=degraded", result.stdout)
                self.assertIn("stages collect=ok scrub=ok commit=ok publish=ok", result.stdout)

    def test_wrapper_refresh_without_due_publication_reports_not_due_stages(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            trace = root / "trace"
            wrapper = self._stage_wrapper(root)
            (root / "collect.py").write_text(
                (root / "collect.py").read_text(encoding="utf-8").replace("raise SystemExit(0)\nif args == []", "raise SystemExit(1)\nif args == []"),
                encoding="utf-8",
            )
            result = subprocess.run(
                [str(wrapper), "refresh", "cron"],
                check=False,
                env={**os.environ, "AGENT_TELEMETRY_LOCKED": "1", "AGENT_TELEMETRY_STATE_DIR": str(root / "state"), "PYTHONDONTWRITEBYTECODE": "1", "TRACE": str(trace)},
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
        self.assertEqual(result.returncode, 0)
        self.assertIn("stages collect=ok scrub=not_due commit=not_due publish=not_due", result.stdout)

    def test_overlapping_triggers_share_the_real_lock_without_a_second_collection(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = root / "state"
            state.mkdir()
            trace = root / "trace"
            wrapper = self._stage_wrapper(root)
            (root / "stability.py").unlink()
            # Python resolves the symlink, so the real supervisor imports from the repository.
            (root / "stability.py").symlink_to(PROJECT_ROOT / "stability.py")
            environment = {**os.environ, "AGENT_TELEMETRY_STATE_DIR": str(state), "PYTHONDONTWRITEBYTECODE": "1", "TRACE": str(trace)}
            environment.pop("AGENT_TELEMETRY_LOCKED", None)
            with (state / "collect.lock").open("a+b") as held:
                fcntl.flock(held.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                windows = subprocess.run([str(wrapper), "publish", "windows-task-continuity"], check=False, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                cron = subprocess.run([str(wrapper), "publish", "cron"], check=False, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
                busy_trace = trace.exists()
                fcntl.flock(held.fileno(), fcntl.LOCK_UN)
            after = subprocess.run([str(wrapper), "publish", "cron"], check=False, env=environment, stdout=subprocess.PIPE, stderr=subprocess.PIPE, text=True)
            lines = trace.read_text(encoding="utf-8").splitlines()
            log = (state / "collect.log").read_text(encoding="utf-8")
        self.assertEqual(windows.returncode, 0)
        self.assertEqual(cron.returncode, 75)
        self.assertFalse(busy_trace)  # neither overlapping trigger collected, committed or published
        self.assertIn("trigger=windows-task-continuity state=lock_busy_noop", log)
        self.assertEqual(after.returncode, 0)
        self.assertEqual(lines.count("collect --commit-existing"), 1)
        self.assertEqual(sum(line.startswith("publish --repo") for line in lines), 1)

    def test_wrapper_normalizes_reboot_lock_contention(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = root / "state"
            wrapper = root / "run-telemetry.sh"
            wrapper.write_bytes((PROJECT_ROOT / "run-telemetry.sh").read_bytes())
            (root / "cadence.py").write_bytes((PROJECT_ROOT / "cadence.py").read_bytes())
            wrapper.chmod(0o755)
            (root / "stability.py").write_text("raise SystemExit(75)\n", encoding="utf-8")
            result = subprocess.run(
                [str(wrapper), "catchup", "reboot"],
                check=False,
                env={**os.environ, "AGENT_TELEMETRY_STATE_DIR": str(state), "PYTHONDONTWRITEBYTECODE": "1"},
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                text=True,
            )
            self.assertEqual(result.returncode, 0)
            log = (state / "collect.log").read_text(encoding="utf-8")
            self.assertIn("mode=catchup trigger=reboot finish exit=0", log)
            self.assertIn("trigger=reboot state=lock_busy_noop", log)

    def test_agent_guide_fits_and_loads_safety_rules_first(self) -> None:
        guide = (PROJECT_ROOT / "AGENTS.md").read_bytes()
        with self.subTest(requirement="byte count"):
            self.assertLessEqual(len(guide), 32_000, "AGENTS.md exceeds the guide's byte budget")

        codex_lines = guide[:32_768].splitlines()
        for title in ("Repository guardrails and Git behavior", "Retention and recovery"):
            with self.subTest(heading=title):
                heading = f"### {title}".encode("utf-8")
                self.assertTrue(
                    heading in codex_lines,
                    f"{title} must be within the first 32,768 bytes of AGENTS.md",
                )
                self.assertLess(
                    codex_lines.index(heading),
                    codex_lines.index(b"## Data consumers"),
                    f"{title} must precede the data consumer guidance",
                )

        with self.subTest(requirement="Claude import"):
            claude = (PROJECT_ROOT / "CLAUDE.md").read_text(encoding="utf-8")
            self.assertEqual(claude.splitlines().count("@AGENTS.md"), 1)

    def test_machine_contract_uses_available_read_only_sql_interface(self) -> None:
        contract = (PROJECT_ROOT / "AGENTS.md").read_text(encoding="utf-8")
        self.assertIn("python3 - <<'PY'", contract)
        self.assertIn("?mode=ro", contract)
        self.assertIn("uri=True", contract)
        self.assertNotIn("sqlite3 -readonly", contract)

    def test_lock_supervisor_releases_lock_when_hard_killed_while_child_lives(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            lock = root / "probe.lock"
            pid_file = root / "child.pid"
            child_code = "import os,pathlib,sys,time;pathlib.Path(sys.argv[1]).write_text(str(os.getpid()));time.sleep(20)"
            supervisor = subprocess.Popen(
                [sys.executable, str(PROJECT_ROOT / "stability.py"), "--lock-run", str(lock), "--", sys.executable, "-c", child_code, str(pid_file)],
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            for _ in range(80):
                if pid_file.is_file():
                    break
                time.sleep(0.025)
            self.assertTrue(pid_file.is_file())
            child_pid = int(pid_file.read_text(encoding="utf-8"))
            os.kill(supervisor.pid, signal.SIGKILL)
            supervisor.wait(timeout=3)
            try:
                with lock.open("a+b") as handle:
                    fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
                    fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
            finally:
                with contextlib.suppress(ProcessLookupError):
                    os.kill(child_pid, signal.SIGTERM)


if __name__ == "__main__":
    unittest.main()
