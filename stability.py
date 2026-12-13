#!/usr/bin/env python3
"""Self-observation and publication-safety helpers for agent telemetry.

Only sanitized status codes and aggregate counts leave this module. Machine paths,
host identity, and raw command output stay local.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import fcntl
import hashlib
import json
import math
import os
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time
import xml.etree.ElementTree as ET
from pathlib import Path
from typing import Any, Iterable

import claude_usage_capture
import cadence
from tools import attention as attention_ledger


SCHEMA_VERSION = 2
EXPECTED_INTERVAL_MINUTES = cadence.COLLECTION_INTERVAL_MINUTES
GAP_THRESHOLD_MINUTES = cadence.GAP_THRESHOLD_MINUTES
PRICE_WARNING_DAYS = 90
CLOCK_FILE = "clock-watermark.json"
DISK_FILE = "disk-snapshot.json"
PAGES_FILE = "pages-status.json"
CLAUDE_USAGE_CAPTURE_FILE = "claude-usage-capture.json"
OBSERVATORY_STORE = "observatory.sqlite3"
OBSERVATORY_STORE_SCHEMA_VERSION = 6  # additive private managed-session usage rollup
WINDOWS_TASK_NAMES = ("agent-telemetry-logon", "agent-telemetry-continuity")
WINDOWS_SCHTASKS = Path("/") / "mnt" / "c" / "Windows" / "System32" / "schtasks.exe"

STATIC_TRACKED_PATHS = {
    "AGENTS.md",
    "CLAUDE.md",
    ".githooks/pre-commit",
    ".githooks/pre-push",
    ".gitignore",
    "README.md",
    "claude_usage_capture.py",
    "cadence.py",
    "collect.py",
    "consumer.py",
    "forecasting.py",
    "economics.py",
    "execution_timing.py",
    "code_evidence.py",
    "metric_catalog.py",
    "dashboard.js",
    "data/schema/attention_days.schema.json",
    "data/schema/days.schema.json",
    "data/schema/incidents.schema.json",
    "data/schema/metrics.schema.json",
    "data/schema/forecasting.schema.json",
    "data/schema/outcomes.schema.json",
    "data/schema/code_changes.schema.json",
    "data/schema/execution_timing.schema.json",
    "data/schema/projects.schema.json",
    "data/schema/publications.schema.json",
    "data/schema/rounds.schema.json",
    "data/schema/sessions.schema.json",
    "data/schema/specs.schema.json",
    "data/schema/tests.schema.json",
    "docs/OUTCOME_ADAPTER.md",
    "docs/FORECASTING.md",
    "docs/CAPACITY_REFRESH.md",
    "docs/ATTENTION_GUIDANCE_SPIKE.md",
    "docs/ATTENTION_ECONOMICS.md",
    "docs/STABILITY.md",
    "docs/SIGNALS.md",
    "index.html",
    "git_guard.py",
    "observatory.py",
    "outcomes.py", "outcome_quality.py",
    "portfolio.py",
    "prices.json",
    "projects.json",
    "publish.py",
    "run-telemetry.sh",
    "sources.example.json",
    "signals.py",
    "stability.py",
    "tests/test_collect.py",
    "tests/test_signals.py",
    "tests/test_attribution_overlay.py",
    "tests/test_effort_experiment.py",
    "tests/test_retention_thresholds.py",
    "tests/test_attention.py",
    "tests/test_attention_collect.py",
    "tests/test_attention_catalog.py",
    "tests/test_attention_ui.py",
    "tests/test_economics.py",
    "tests/test_capacity.py",
    "tests/test_claude_usage_capture.py",
    "tests/test_dashboard.py",
    "tests/test_outcomes.py",
    "tests/test_forecasting.py",
    "tests/test_portfolio.py",
    "tests/test_workspace_accounting.py",
    "tests/test_usage_insight_inputs.py",
    "tests/test_git_guard.py",
    "tests/test_guidance_spike.py",
    "tests/test_imports.py",
    "tests/test_measurement_producer.py",
    "tests/test_observatory.py",
    "tests/test_publish.py",
    "tests/test_retention.py",
    "tests/test_stability.py",
    "tests/test_usage.py",
    "tests/test_consumer_profile.py",
    "tests/test_consumer_query.py",
    "tests/test_store_rollup.py",
    "tests/test_consumer_shared_pass.py",
    "tests/test_consumer_top_sessions.py",
    "tests/test_consumer_top_sessions_rule.py",
    "tests/test_consumer_receipt_pass.py",
    "tests/test_consumer_managed_walk.py",
    "tests/test_execution_timing.py",
    "tests/test_implementation_receipts.py",
    "tests/test_consumer_collector_resume.py",
    "tests/consumer_fixture.py",
    "tests/consumer_parity_expected.json",
    "tools/retention.py",
    "tools/consumer_profile.py",
    "tools/__init__.py",
    "tools/attention.py",
    "tools/economics.py",
    "usage.py",
}
GENERATED_TRACKED_RE = re.compile(
    r"^data/(?:telemetry\.(?:json|js)|rounds\.json|"
    r"history/(?:cost|daily|measurement|global)-\d{4}-\d{2}-\d{2}\.json|"
    r"machine/(?:MANIFEST\.json|(?:attention_days|code_changes|days|execution_timing|incidents|metrics|outcomes|projects|publications|rounds|sessions|specs|tests)\.jsonl))$"
)
LOG_RE = re.compile(
    r"^(?P<timestamp>\S+)\s+mode=(?P<mode>refresh|publish|catchup|lock-probe)"
    r"(?:\s+trigger=(?P<trigger>[A-Za-z0-9_.:+-]+))?"
    r"(?:\s+cadence_minutes=(?P<cadence>\d+))?\s+(?P<event>start|finish)(?:\s+exit=(?P<exit>\d+))?$"
)
SAFE_DETAIL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_.:+-]{0,159}$")
# Retired sources served from their last-good snapshot are not expected to be live.
NOT_LIVE_SOURCE_STATUSES = {"disabled", "historical"}


def parse_timestamp(value: Any) -> dt.datetime | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        parsed = dt.datetime.fromisoformat(text)
    except ValueError:
        return None
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=dt.timezone.utc)
    return parsed.astimezone(dt.timezone.utc)


def iso(value: dt.datetime | None) -> str | None:
    return value.replace(microsecond=0).isoformat() if value else None


def safe_int(value: Any, default: int = 0) -> int:
    if isinstance(value, bool):
        return int(value)
    try:
        return max(0, int(value))
    except (TypeError, ValueError, OverflowError):
        return default


def rounded(value: float | None, digits: int = 3) -> float | None:
    return round(value, digits) if value is not None and math.isfinite(value) else None


def atomic_json(path: Path, value: Any) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    descriptor, temporary = tempfile.mkstemp(prefix=f".{path.name}.", dir=path.parent)
    try:
        with os.fdopen(descriptor, "w", encoding="utf-8", newline="\n") as handle:
            json.dump(value, handle, indent=2, sort_keys=True, ensure_ascii=True)
            handle.write("\n")
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(temporary, path)
    except Exception:
        try:
            os.unlink(temporary)
        except OSError:
            pass
        raise


def tracked_path_allowed(path: str) -> bool:
    return path in STATIC_TRACKED_PATHS or bool(GENERATED_TRACKED_RE.fullmatch(path))


def tracked_manifest_violations(project_root: Path, paths: Iterable[str] | None = None) -> list[str]:
    if paths is None:
        try:
            raw = subprocess.run(
                ["git", "-C", str(project_root), "ls-files", "-z"],
                check=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=10,
            ).stdout
        except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired) as exc:
            raise RuntimeError("tracked_manifest_inventory_failed") from exc
        paths = [os.fsdecode(item) for item in raw.split(b"\0") if item]
    return sorted(path for path in paths if not tracked_path_allowed(path))


def _read_json_object(path: Path) -> dict[str, Any]:
    try:
        value = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    return value if isinstance(value, dict) else {}


def read_clock_status(state_root: Path, now: dt.datetime) -> dict[str, Any]:
    now = now.astimezone(dt.timezone.utc)
    path = state_root / CLOCK_FILE
    previous = _read_json_object(path)
    high_water = parse_timestamp(previous.get("last_success_at"))
    if high_water and now < high_water:
        skew_seconds = (high_water - now).total_seconds()
        return {
            "allowed": False,
            "schema_version": SCHEMA_VERSION,
            "status": "clock_skew",
            "observed_at": iso(now),
            "last_success_at": iso(high_water),
            "skew_seconds": rounded(skew_seconds, 3),
            "last_anomaly_at": iso(now),
        }
    return {
        "allowed": True,
        "schema_version": SCHEMA_VERSION,
        "status": str(previous.get("status") or "ok"),
        "last_success_at": iso(high_water),
        "last_anomaly_at": iso(parse_timestamp(previous.get("last_anomaly_at"))),
        "skew_seconds": rounded(float(previous.get("skew_seconds") or 0), 3),
    }


def check_clock(state_root: Path, now: dt.datetime) -> dict[str, Any]:
    """Refuse a collection whose clock precedes the last successful timestamp."""
    value = read_clock_status(state_root, now)
    if not value["allowed"]:
        atomic_json(state_root / CLOCK_FILE, {key: item for key, item in value.items() if key != "allowed"})
    return value


def record_clock_success(state_root: Path, now: dt.datetime) -> dict[str, Any]:
    previous = _read_json_object(state_root / CLOCK_FILE)
    value = {
        "schema_version": SCHEMA_VERSION,
        "status": "ok",
        "last_success_at": iso(now.astimezone(dt.timezone.utc)),
        "last_anomaly_at": iso(parse_timestamp(previous.get("last_anomaly_at"))),
        "skew_seconds": rounded(float(previous.get("skew_seconds") or 0), 3),
    }
    atomic_json(state_root / CLOCK_FILE, value)
    return value


def collection_freshness(
    state_root: Path,
    now: dt.datetime,
    max_age_minutes: float,
) -> dict[str, Any]:
    """Return a sanitized freshness decision from the last completed collection."""
    value = _read_json_object(state_root / CLOCK_FILE)
    completed = parse_timestamp(value.get("last_success_at"))
    if completed is None:
        return {"fresh": False, "status": "never_completed", "age_minutes": None}
    age = max(0.0, (now.astimezone(dt.timezone.utc) - completed).total_seconds() / 60)
    return {
        "fresh": age < max(0.0, max_age_minutes),
        "status": "fresh" if age < max(0.0, max_age_minutes) else "stale",
        "age_minutes": rounded(age, 1),
    }


def parse_collection_log(state_root: Path, now: dt.datetime) -> dict[str, Any]:
    events: list[dict[str, Any]] = []
    malformed = 0
    for name in ("collect.log.1", "collect.log"):
        path = state_root / name
        try:
            lines = path.read_text(encoding="utf-8", errors="replace").splitlines()
        except OSError:
            continue
        for line in lines:
            if "mode=" not in line or not line.endswith(("start", "finish", "exit=0", "exit=1", "exit=2", "exit=75")):
                continue
            match = LOG_RE.fullmatch(line.strip())
            if not match:
                malformed += 1
                continue
            timestamp = parse_timestamp(match.group("timestamp"))
            if timestamp:
                events.append({
                    "timestamp": timestamp,
                    "mode": match.group("mode"),
                    "trigger": match.group("trigger") or "legacy_unlabeled",
                    "event": match.group("event"),
                    "exit": safe_int(match.group("exit")) if match.group("exit") is not None else None,
                    "interval_minutes": safe_int(match.group("cadence")) or cadence.LEGACY_INTERVAL_MINUTES,
                })
    events.sort(key=lambda item: item["timestamp"])
    starts = [item for item in events if item["event"] == "start" and item["mode"] != "lock-probe"]
    finishes = [item for item in events if item["event"] == "finish" and item["mode"] != "lock-probe"]
    gaps: list[dict[str, Any]] = []
    missed = 0
    longest = 0.0
    for before, after in zip(starts, starts[1:]):
        minutes = (after["timestamp"] - before["timestamp"]).total_seconds() / 60
        interval = before["interval_minutes"]
        if minutes > interval * 1.5:
            count = max(1, math.floor(minutes / interval) - 1)
            missed += count
            longest = max(longest, minutes)
            gaps.append({"from": iso(before["timestamp"]), "to": iso(after["timestamp"]), "minutes": rounded(minutes, 1), "missed_intervals": count, "expected_interval_minutes": interval})
    current_age = None
    if starts:
        current_age = max(0.0, (now.astimezone(dt.timezone.utc) - starts[-1]["timestamp"]).total_seconds() / 60)
        interval = starts[-1]["interval_minutes"]
        if current_age > interval * 1.5:
            count = max(1, math.floor(current_age / interval))
            missed += count
            longest = max(longest, current_age)
            gaps.append({"from": iso(starts[-1]["timestamp"]), "to": iso(now), "minutes": rounded(current_age, 1), "missed_intervals": count, "expected_interval_minutes": interval, "open": True})
    status = "unknown" if not starts else "gap" if gaps else "ok"
    failed_finishes = sum(item.get("exit") not in (None, 0) for item in finishes)
    return {
        "status": status,
        "expected_interval_minutes": EXPECTED_INTERVAL_MINUTES,
        "gap_threshold_minutes": GAP_THRESHOLD_MINUTES,
        "observed_starts": len(starts),
        "observed_finishes": len(finishes),
        "failed_finishes": failed_finishes,
        "first_start_at": iso(starts[0]["timestamp"]) if starts else None,
        "last_start_at": iso(starts[-1]["timestamp"]) if starts else None,
        "last_finish_at": iso(finishes[-1]["timestamp"]) if finishes else None,
        "current_age_minutes": rounded(current_age, 1),
        "missed_intervals": missed,
        "longest_gap_minutes": rounded(longest, 1) if gaps else 0.0,
        "gaps": gaps[-20:],
        "malformed_log_records": malformed,
    }


def _cache_header_status(state_root: Path) -> tuple[int, int]:
    checked = 0
    invalid = 0
    for path in sorted(state_root.glob("*-cache-v5-*.json")):
        checked += 1
        try:
            with path.open("rb") as handle:
                prefix = handle.read(512)
                handle.seek(max(0, path.stat().st_size - 512))
                suffix = handle.read(512)
            valid = b'"cache_version":5' in prefix and suffix.rstrip().endswith(b"}")
        except OSError:
            valid = False
        invalid += int(not valid)
    return checked, invalid


def _cron_status() -> tuple[str, str]:
    try:
        result = subprocess.run(
            ["crontab", "-l"],
            check=False,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=5,
        )
    except (OSError, subprocess.TimeoutExpired):
        return "warn", "crontab_unreadable"
    text = result.stdout
    tags = ("agent-telemetry-refresh", "agent-telemetry-publish")
    present = sum(tag in text for tag in tags)
    priority_lines = [line.strip() for line in text.splitlines() if "# agent-telemetry-" in line and not line.lstrip().startswith("#")]
    prioritized = bool(priority_lines) and all("nice" in line and "ionice" in line for line in priority_lines)
    expected = {
        "agent-telemetry-refresh": f"*/{EXPECTED_INTERVAL_MINUTES} * * * *",
        "agent-telemetry-publish": "17 3 * * *",
    }
    schedule_ok = len(priority_lines) == len(tags) and all(
        len(rows := [line for line in priority_lines if line.endswith(f"# {tag}")]) == 1
        and rows[0].startswith(schedule + " ")
        for tag, schedule in expected.items()
    )
    if present == len(tags) and prioritized and schedule_ok:
        return "ok", "two_entries_present_and_reduced_priority"
    if present == len(tags) and prioritized:
        return "warn", "schedule_or_tag_count_mismatch"
    return "warn", f"entries_{present}_of_{len(tags)}_priority_{'ok' if prioritized else 'missing'}"


def _windows_task_status() -> tuple[str, str]:
    if not WINDOWS_SCHTASKS.is_file():
        return "warn", "task_scheduler_unavailable"
    task_xml: dict[str, ET.Element] = {}
    for name in WINDOWS_TASK_NAMES:
        try:
            result = subprocess.run(
                [str(WINDOWS_SCHTASKS), "/Query", "/TN", name, "/XML"],
                check=False,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                timeout=10,
            )
        except (OSError, subprocess.TimeoutExpired):
            return "warn", "task_query_failed"
        if result.returncode != 0:
            return "warn", "tasks_missing"
        try:
            task_xml[name] = ET.fromstring(result.stdout.lstrip("\ufeff"))
        except ET.ParseError:
            return "warn", "task_xml_invalid"

    namespace = {"t": "http://schemas.microsoft.com/windows/2004/02/mit/task"}

    def text_at(root: ET.Element, path: str) -> str:
        node = root.find(path, namespace)
        return (node.text or "").strip() if node is not None else ""

    expected = {
        "agent-telemetry-logon": "catchup windows-task-logon",
        "agent-telemetry-continuity": "refresh windows-task-continuity",
    }
    wrapped = False
    for name, suffix in expected.items():
        root = task_xml[name]
        actions = root.findall(".//t:Actions/*", namespace)
        command = text_at(root, ".//t:Actions/t:Exec/t:Command").replace("\\", "/").lower()
        arguments = text_at(root, ".//t:Actions/t:Exec/t:Arguments")
        if len(actions) != 1 or not actions[0].tag.endswith("}Exec"):
            return "warn", "task_contract_mismatch"
        if command.rsplit("/", 1)[-1] != "wsl.exe":
            return "warn", "task_contract_mismatch"
        if not re.fullmatch(
            rf"-d Ubuntu -- /[^\s]+/agent-telemetry/run-telemetry\.sh {re.escape(suffix)}",
            arguments,
        ):
            # A second program launching the exact wrapper still violates the sole-action contract;
            # name it, and keep checking so an independent interval mismatch is not hidden behind it.
            if not re.fullmatch(
                rf"-d Ubuntu -- \S+( \S+)* /[^\s]+/agent-telemetry/run-telemetry\.sh {re.escape(suffix)}",
                arguments,
            ):
                return "warn", "task_contract_mismatch"
            wrapped = True
        if text_at(root, ".//t:Settings/t:MultipleInstancesPolicy") != "IgnoreNew":
            return "warn", "task_contract_mismatch"
        enabled_values = {
            (node.text or "").strip().lower()
            for node in root.findall(".//t:Enabled", namespace)
        }
        if "false" in enabled_values:
            return "warn", "task_availability_policy_mismatch"
        if text_at(root, ".//t:Settings/t:StartWhenAvailable").lower() != "true":
            return "warn", "task_availability_policy_mismatch"
        # S4U lets the continuity task wake headless (session 0, no console flash); both stay least-privilege.
        if text_at(root, ".//t:Principals/t:Principal/t:LogonType") not in ("InteractiveToken", "S4U"):
            return "warn", "task_principal_mismatch"
        if text_at(root, ".//t:Principals/t:Principal/t:RunLevel") == "HighestAvailable":
            return "warn", "task_principal_mismatch"
        if text_at(root, ".//t:Settings/t:DisallowStartIfOnBatteries").lower() != "false":
            return "warn", "task_power_policy_mismatch"
        if text_at(root, ".//t:Settings/t:StopIfGoingOnBatteries").lower() != "false":
            return "warn", "task_power_policy_mismatch"
        if text_at(root, ".//t:Settings/t:WakeToRun").lower() == "true":
            return "warn", "task_power_policy_mismatch"

    logon = task_xml["agent-telemetry-logon"]
    continuity = task_xml["agent-telemetry-continuity"]
    if logon.find(".//t:LogonTrigger", namespace) is None:
        return "warn", "task_trigger_mismatch"
    if text_at(logon, ".//t:LogonTrigger/t:Delay") != f"PT{cadence.WINDOWS_LOGON_DELAY_MINUTES}M":
        return "warn", "logon_delay_mismatch"
    interval = text_at(continuity, ".//t:TimeTrigger/t:Repetition/t:Interval")
    if wrapped:
        detail = "task_action_wrapped"
        if interval != f"PT{cadence.WINDOWS_CONTINUITY_INTERVAL_MINUTES}M":
            detail += "+continuity_interval_" + (interval if re.fullmatch(r"PT[0-9HMS]{1,12}", interval) else "unknown")
        return "warn", detail
    if interval != f"PT{cadence.WINDOWS_CONTINUITY_INTERVAL_MINUTES}M":
        return "warn", "task_trigger_mismatch"
    return "ok", "two_tasks_action_schedule_and_power_policy_ok"


def _lock_status(state_root: Path) -> tuple[str, str]:
    if os.environ.get("AGENT_TELEMETRY_LOCK_HELD") == "1":
        return "ok", "held_by_current_collection"
    path = state_root / "collect.lock"
    path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with path.open("a+b") as handle:
            fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            fcntl.flock(handle.fileno(), fcntl.LOCK_UN)
    except (OSError, BlockingIOError):
        return "warn", "busy"
    return "ok", "free"


def _price_status(project_root: Path, now: dt.datetime) -> tuple[str, str, int | None]:
    value = _read_json_object(project_root / "prices.json")
    try:
        verified = dt.date.fromisoformat(str(value.get("verified_at")))
    except ValueError:
        return "fail", "verified_at_invalid", None
    age = max(0, (now.date() - verified).days)
    status = "warn" if age > PRICE_WARNING_DAYS else "ok"
    return status, f"verified_age_days_{age}", age


def _schema_status(config: dict[str, Any], project_root: Path) -> tuple[str, str]:
    versions = [safe_int(config.get("schema_version"), -1)]
    for path in (project_root / "prices.json", project_root / "data" / "telemetry.json"):
        value = _read_json_object(path)
        if value:
            versions.append(safe_int(value.get("schema_version"), -1))
    valid = bool(versions) and all(value == SCHEMA_VERSION for value in versions)
    return ("ok", "all_schema_versions_match") if valid else ("fail", "schema_version_mismatch")


def _safe_detail(value: Any, default: str = "unknown") -> str:
    text = str(value or "")
    return text if SAFE_DETAIL_RE.fullmatch(text) else default


def _publish_status(state_root: Path, now: dt.datetime) -> tuple[str, str]:
    """A failed or blocked publication is a warning immediately, not only once its last success is old."""
    value = _read_json_object(state_root / "publish-status.json")
    success = parse_timestamp(value.get("last_success_at"))
    publish_state = str(value.get("status") or "")
    if success:
        age = max(0.0, (now - success).total_seconds() / 3600)
        age_detail = f"last_success_age_hours_{rounded(age, 1)}"
    elif publish_state not in {"failure", "blocked"}:
        return "warn", "no_success_recorded"
    else:
        age, age_detail = 0.0, "no_success_recorded"
    if publish_state in {"failure", "blocked"}:
        stage = f"_stage_{_safe_detail(value.get('stage'))}" if value.get("stage") else ""
        cause = f"_detail_{_safe_detail(value.get('detail'))}" if value.get("detail") else ""
        return "warn", f"status_{publish_state}_reason_{_safe_detail(value.get('reason'))}{stage}{cause}_{age_detail}"
    status = "warn" if age * 60 > cadence.PUBLISH_STALE_MINUTES else "ok"
    if publish_state == "partial":
        # A draining backlog is progress; its age still comes from the last full publication.
        return status, f"status_partial_backlog_remaining_{_safe_detail(value.get('backlog_remaining'))}_{age_detail}"
    return status, age_detail


def _collection_status(state_root: Path) -> tuple[str, str]:
    """Report the latest completed collection run from the canonical store, read-only."""
    store = state_root / OBSERVATORY_STORE
    if not store.is_file():
        return "warn", "store_absent"
    try:
        connection = sqlite3.connect(f"file:{store}?mode=ro", uri=True, timeout=3)
        try:
            row = connection.execute(
                "SELECT status, detail_code FROM runs WHERE status IN ('success','failure') ORDER BY run_id DESC LIMIT 1"
            ).fetchone()
        finally:
            connection.close()
    except (OSError, sqlite3.Error):
        return "warn", "store_unreadable"
    if row is None:
        return "warn", "no_completed_collection"
    detail = _safe_detail(row[1])
    if row[0] == "success":
        return "ok", f"latest_success_{detail}"
    return "warn", f"latest_failure_{detail}"


def _pages_status(state_root: Path) -> tuple[str, str]:
    value = _read_json_object(state_root / PAGES_FILE)
    status = str(value.get("status") or "unknown")
    if status == "success":
        return "ok", "latest_check_http_200_title_match"
    if status in {"failure", "degraded"}:
        return "warn", str(value.get("reason") or "pages_check_degraded")
    return "warn", "no_pages_outcome_recorded"


def _claude_usage_capture_status(
    config: dict[str, Any],
    state_root: Path,
    now: dt.datetime,
) -> tuple[str, str]:
    capture = config.get("claude_usage_capture") if isinstance(config.get("claude_usage_capture"), dict) else {}
    if not capture.get("enabled"):
        return "ok", "disabled"
    value = _read_json_object(state_root / CLAUDE_USAGE_CAPTURE_FILE)
    allowed = {
        "automatic_success",
        "automatic_cli_absent",
        "automatic_command_failed",
        "automatic_timeout",
        "automatic_output_limit",
        "automatic_inference_guard",
        "automatic_cache_unavailable",
        "automatic_cached_fallback",
        "automatic_config_invalid",
        "manual_recorded",
    }
    status = str(value.get("status") or "never_attempted")
    if status not in allowed:
        status = "unknown"
    attempted = parse_timestamp(value.get("last_attempt_at"))
    succeeded = parse_timestamp(value.get("last_success_at"))
    attempt_age = max(0.0, (now - attempted).total_seconds()) if attempted else math.inf
    success_age = max(0.0, (now - succeeded).total_seconds()) if succeeded else math.inf
    max_age_seconds = claude_usage_capture.valid_max_cache_age_seconds(
        capture.get("max_cache_age_seconds", claude_usage_capture.DEFAULT_MAX_CACHE_AGE_SECONDS)
    ) or claude_usage_capture.DEFAULT_MAX_CACHE_AGE_SECONDS
    healthy = status in {"automatic_success", "manual_recorded"} and attempt_age <= GAP_THRESHOLD_MINUTES * 60 and success_age <= max_age_seconds
    detail = f"status_{status}_attempt_age_minutes_{rounded(attempt_age / 60, 1)}_success_age_minutes_{rounded(success_age / 60, 1)}"
    return ("ok" if healthy else "warn"), detail


def _attention_status(
    config: dict[str, Any],
    project_root: Path,
    state_root: Path,
    now: dt.datetime,
    current_attention: dict[str, Any] | None = None,
) -> tuple[str, str]:
    attention_config = config.get("attention") if isinstance(config.get("attention"), dict) else {}
    publication = attention_ledger.attention_publication_enabled(attention_config)
    schema_ok = (project_root / "data" / "schema" / "attention_days.schema.json").is_file()
    try:
        lock_context = contextlib.nullcontext() if os.environ.get("AGENT_TELEMETRY_LOCK_HELD") == "1" else attention_ledger.attention_lock(state_root)
        with lock_context:
            project_map = attention_ledger.load_public_project_map(project_root)
            projects = frozenset(project_map)
            parsed = attention_ledger.parse_ledger(state_root, projects, now=now)
            active_state = attention_ledger.read_active_state(state_root)
            active = active_state is not None
            deferred_dates = attention_ledger.active_deferred_dates(state_root, now=now)
            public_rows = attention_ledger.read_public_attention_rows(
                project_root / "data" / "machine" / "attention_days.jsonl"
            )
            current_date = now.astimezone(dt.timezone.utc).date().isoformat()
            if any(str(row.get("date")) >= current_date for row in public_rows):
                raise attention_ledger.AttentionError(
                    "public_attention_unclosed_or_future_row"
                )
            if any(
                str(row.get("project_id")) not in project_map
                for row in public_rows
            ):
                raise attention_ledger.AttentionError(
                    "public_attention_project_mapping_invalid"
                )
        if isinstance(current_attention, dict):
            attention = current_attention
        else:
            envelope = _read_json_object(project_root / "data" / "telemetry.json")
            metrics = envelope.get("metrics") if isinstance(envelope.get("metrics"), dict) else {}
            attention = metrics.get("attention") if isinstance(metrics.get("attention"), dict) else {}
        conflicts = safe_int(attention.get("closed_history_conflicts"))
        cancelled = safe_int(parsed.excluded_counts.get("cancelled"))
        excluded = sum(
            safe_int(value)
            for reason, value in parsed.excluded_counts.items()
            if reason != "cancelled"
        )
        detail = (
            f"publication_{'enabled' if publication else 'disabled'}_ledger_ok_"
            f"rows_{parsed.rows_seen}_excluded_{excluded}_cancelled_{cancelled}_"
            f"deferred_dates_{len(deferred_dates)}_"
            f"active_{'yes' if active else 'no'}_"
            f"schema_{'ok' if schema_ok else 'missing'}_public_rows_{len(public_rows)}_"
            f"closed_conflicts_{conflicts}"
        )
        status = "fail" if not schema_ok else "warn" if conflicts or excluded else "ok"
        return status, detail
    except attention_ledger.AttentionError as exc:
        public_hazard = exc.reason.startswith("public_attention")
        return "fail" if public_hazard or not schema_ok else "warn", (
            f"publication_{'enabled' if publication else 'disabled'}_ledger_{exc.reason}_"
            f"schema_{'ok' if schema_ok else 'missing'}"
        )


def _disk_status(project_root: Path, state_root: Path) -> tuple[str, str, dict[str, Any]]:
    usage = shutil.disk_usage(project_root)
    snapshot = _read_json_object(state_root / DISK_FILE)
    free_percent = usage.free / usage.total if usage.total else 0.0
    headline = str(snapshot.get("headline") or "measurement_pending")
    status = "warn" if free_percent < 0.1 or not snapshot else "ok"
    detail = f"free_percent_{rounded(free_percent * 100, 1)}_{headline}"
    public = {
        "measured_at": snapshot.get("measured_at"),
        "free_bytes": usage.free,
        "free_percent": rounded(free_percent, 4),
        "headline": headline,
        "projected_annual_growth_bytes": safe_int(snapshot.get("projected_annual_growth_bytes")),
        "runway_years": rounded(float(snapshot.get("runway_years"))) if isinstance(snapshot.get("runway_years"), (int, float)) else None,
    }
    return status, detail, public


def _observatory_status(config: dict[str, Any], state_root: Path) -> tuple[tuple[str, str], tuple[str, str]]:
    observatory_config = config.get("observatory") if isinstance(config.get("observatory"), dict) else {}
    configured = observatory_config.get("roots") if isinstance(observatory_config.get("roots"), list) else []
    expected_ids = {str(item.get("root_id")) for item in configured if isinstance(item, dict) and item.get("root_id")}
    reachable = sum(Path(str(item.get("path"))).expanduser().is_dir() for item in configured if isinstance(item, dict) and item.get("path"))
    store = state_root / OBSERVATORY_STORE
    if not store.is_file():
        return ("fail", "store_absent"), ("warn", f"reachable_{reachable}_of_{len(expected_ids)}_store_absent")
    try:
        connection = sqlite3.connect(f"file:{store}?mode=ro", uri=True, timeout=3)
        try:
            integrity = str(connection.execute("PRAGMA quick_check").fetchone()[0])
            version = safe_int(connection.execute("PRAGMA user_version").fetchone()[0], -1)
            rows = connection.execute("SELECT root_id,status,error_files FROM source_roots").fetchall()
            parser_rows = connection.execute("SELECT parser_state_json FROM source_files").fetchall()
            import observatory

            rollup = observatory.managed_rollup_counts(connection)
        finally:
            connection.close()
    except (OSError, sqlite3.Error):
        return ("fail", "store_unreadable"), ("warn", f"reachable_{reachable}_of_{len(expected_ids)}_store_unreadable")
    parser_invalid = 0
    for row in parser_rows:
        try:
            parser_invalid += int(not isinstance(json.loads(row[0]), dict))
        except (TypeError, json.JSONDecodeError):
            parser_invalid += 1
    stored = {str(row[0]): (str(row[1]), safe_int(row[2])) for row in rows}
    healthy = sum(root_id in stored and stored[root_id][0] in {"ok", "partial"} for root_id in expected_ids)
    root_errors = sum(stored[root_id][1] for root_id in expected_ids if root_id in stored)
    store_ok = integrity == "ok" and version == OBSERVATORY_STORE_SCHEMA_VERSION and parser_invalid == 0
    store_detail = f"integrity_{integrity}_schema_{version}_invalid_cursors_{parser_invalid}"
    if rollup is not None:  # report-only: a scan committed before its rebuild leaves marks until the next one
        store_detail += f"_rollup_built_{rollup['built']}_marked_{rollup['marked']}_unbuilt_{rollup['unbuilt']}"
    roots_ok = bool(expected_ids) and reachable == len(expected_ids) and healthy == len(expected_ids) and root_errors == 0
    roots_detail = f"reachable_{reachable}_healthy_{healthy}_expected_{len(expected_ids)}_file_errors_{root_errors}"
    return ("ok" if store_ok else "fail", store_detail), ("ok" if roots_ok else "warn", roots_detail)



def _signals_status(config: dict[str, Any], state_root: Path, now: dt.datetime) -> tuple[str, str]:
    """The turn-signal pass by its last recorded run; its failures never stop a collection, so the doctor names them."""
    observatory_config = config.get("observatory") if isinstance(config.get("observatory"), dict) else {}
    options = observatory_config.get("signals") if isinstance(observatory_config.get("signals"), dict) else {}
    if options.get("enabled") is False:
        return "ok", "disabled"
    store = state_root / OBSERVATORY_STORE
    if not store.is_file():
        return "warn", "store_absent"
    try:
        connection = sqlite3.connect(f"file:{store}?mode=ro", uri=True, timeout=3)
        try:
            row = connection.execute("SELECT value FROM meta WHERE key='signals_last_run'").fetchone()
        finally:
            connection.close()
    except (OSError, sqlite3.Error):
        return "warn", "store_unreadable"
    if row is None:
        return "warn", "not_run"
    try:
        last = json.loads(row[0])
    except (TypeError, json.JSONDecodeError):
        return "warn", "last_run_unreadable"
    if not isinstance(last, dict):
        return "warn", "last_run_unreadable"
    status = str(last.get("status") or "unknown")
    if status == "error":
        return "warn", f"error_{_safe_detail(last.get('detail_code'))}"
    observed = parse_timestamp(last.get("observed_at"))
    age = int((now - observed).total_seconds() // 60) if observed else None
    if age is None or age > GAP_THRESHOLD_MINUTES:
        return "warn", f"stale_minutes_{age if age is not None else 'unknown'}"
    counts = last.get("counts") if isinstance(last.get("counts"), dict) else {}
    errors = safe_int(counts.get("error"))
    if errors:
        return "warn", f"file_errors_{errors}"
    backlog = safe_int(last.get("backlog"))
    previous = last.get("previous_backlog")
    if backlog and isinstance(previous, int) and backlog > previous:
        return "warn", f"backlog_growing_{previous}_to_{backlog}"
    return "ok", f"status_{_safe_detail(status)}_backlog_{backlog}"


STATUS_ORDER = {"ok": 0, "warn": 1, "fail": 2}


def _combined(primary: tuple[str, str], secondary: tuple[str, str], label: str) -> tuple[str, str]:
    """One check carrying two findings: the worse status, both details, still a safe page token."""
    status = max(primary[0], secondary[0], key=lambda value: STATUS_ORDER.get(value, 1))
    detail = f"{primary[1]}_{label}_{secondary[1]}"
    return status, detail if SAFE_DETAIL_RE.fullmatch(detail) else f"{primary[1]}_{label}_{secondary[0]}"

RETENTION_STORE_WARN_BYTES = 5 * 1024 ** 3
RETENTION_LOOKUP_WARN_MS = 1000


def _tree_bytes(root: Path) -> int:
    total = 0
    for directory, _dirs, files in os.walk(root):
        for name in files:
            with contextlib.suppress(OSError):
                total += os.lstat(os.path.join(directory, name)).st_size
    return total


def _retention_status(config: dict[str, Any], project_root: Path, state_root: Path) -> tuple[str, str]:
    """Report-only storage thresholds: store size and one indexed lookup. Nothing is pruned or rewritten."""
    observatory_config = config.get("observatory") if isinstance(config.get("observatory"), dict) else {}
    options = observatory_config.get("retention") if isinstance(observatory_config.get("retention"), dict) else {}
    store_warn = safe_int(options.get("store_warn_bytes"), RETENTION_STORE_WARN_BYTES) or RETENTION_STORE_WARN_BYTES
    lookup_warn = safe_int(options.get("lookup_warn_ms"), RETENTION_LOOKUP_WARN_MS) or RETENTION_LOOKUP_WARN_MS
    store = state_root / OBSERVATORY_STORE
    if not store.is_file():
        return "warn", "store_absent"
    size = sum(path.stat().st_size for path in (store, store.with_name(store.name + "-wal")) if path.is_file())
    try:
        connection = sqlite3.connect(f"file:{store}?mode=ro", uri=True, timeout=3)
        try:
            row = connection.execute("SELECT max(day_utc) FROM usage_observations").fetchone()
            started = time.monotonic()
            connection.execute("SELECT vendor, model, sum(input_tokens), sum(output_tokens), count(*) FROM usage_observations WHERE day_utc=? GROUP BY vendor, model", (row[0] if row else None,)).fetchall()
            lookup_ms = int((time.monotonic() - started) * 1000)
        finally:
            connection.close()
    except (OSError, sqlite3.Error):
        return "warn", "store_unreadable"
    git_mib = _tree_bytes(project_root / ".git") // (1024 * 1024) if (project_root / ".git").is_dir() else 0
    detail = f"store_mib_{size // (1024 * 1024)}_lookup_ms_{lookup_ms}_git_mib_{git_mib}"
    if size > store_warn:
        return "warn", f"store_over_threshold_{detail}"
    if lookup_ms > lookup_warn:
        return "warn", f"lookup_slow_{detail}"
    return "ok", detail

def _code_sources_status(config: dict[str, Any], state_root: Path) -> tuple[str, str]:
    """Configured Git metadata sources by recorded state; a stalled or unreadable source is named."""
    observatory_config = config.get("observatory") if isinstance(config.get("observatory"), dict) else {}
    configured = observatory_config.get("code_roots") if isinstance(observatory_config.get("code_roots"), list) else []
    if not configured:
        return "ok", "not_configured"
    store = state_root / OBSERVATORY_STORE
    try:
        connection = sqlite3.connect(f"file:{store}?mode=ro", uri=True, timeout=3)
        try:
            exists = connection.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='code_roots'").fetchone()
            rows = connection.execute("SELECT status,detail_code FROM code_roots WHERE status<>'disabled'").fetchall() if exists else []
        finally:
            connection.close()
    except (OSError, sqlite3.Error):
        return "warn", "store_unreadable"
    counts = {state: sum(str(row[0]) == state for row in rows) for state in ("current", "partial", "retained-last-good", "unavailable")}
    reasons = sorted({_safe_detail(row[1]) for row in rows if row[0] in ("retained-last-good", "unavailable") and row[1]})
    stalled = counts["retained-last-good"] + counts["unavailable"]
    detail = f"current_{counts['current']}_partial_{counts['partial']}_retained_{counts['retained-last-good']}_unavailable_{counts['unavailable']}_of_{len(configured)}"
    if stalled:
        detail += "_" + "+".join(reasons or ["unknown"])
    return ("warn" if stalled or len(rows) < len(configured) else "ok"), detail


def _machine_manifest_status(project_root: Path) -> tuple[str, str]:
    manifest = _read_json_object(project_root / "data" / "machine" / "MANIFEST.json")
    datasets = manifest.get("datasets") if isinstance(manifest.get("datasets"), list) else []
    invalid = 0
    for entry in datasets:
        if not isinstance(entry, dict):
            invalid += 1
            continue
        relative = str(entry.get("path") or "")
        schema_relative = str(entry.get("schema") or "")
        path = project_root / relative
        schema = project_root / schema_relative
        if not relative.startswith("data/machine/") or not schema_relative.startswith("data/schema/") or not path.is_file() or not schema.is_file():
            invalid += 1
            continue
        try:
            digest = hashlib.sha256(path.read_bytes()).hexdigest()
            with path.open(encoding="utf-8") as handle:
                rows = sum(1 for _line in handle)
        except OSError:
            invalid += 1
            continue
        invalid += int(digest != entry.get("sha256") or rows != safe_int(entry.get("rows"), -1))
    import observatory

    expected = set(observatory.DATASET_NAMES)
    observed = {str(entry.get("dataset")) for entry in datasets if isinstance(entry, dict)}
    status = "ok" if observed == expected and invalid == 0 else "fail"
    return status, f"datasets_{len(datasets)}_invalid_{invalid}"


def _reconciliation_status(project_root: Path) -> tuple[str, str]:
    envelope = _read_json_object(project_root / "data" / "telemetry.json")
    metrics = envelope.get("metrics") if isinstance(envelope.get("metrics"), dict) else {}
    observatory = metrics.get("observatory") if isinstance(metrics.get("observatory"), dict) else {}
    reconciliation = observatory.get("reconciliation") if isinstance(observatory.get("reconciliation"), dict) else {}
    comparisons = reconciliation.get("store_envelope_machine") if isinstance(reconciliation.get("store_envelope_machine"), dict) else {}
    ok = reconciliation.get("status") == "ok" and bool(comparisons) and all(value is True for value in comparisons.values())
    return ("ok", f"fields_{len(comparisons)}_match") if ok else ("fail", "store_envelope_machine_mismatch")


def _git_hooks_status(project_root: Path) -> tuple[str, str]:
    try:
        configured = subprocess.run(
            ["git", "-C", str(project_root), "config", "--local", "--get", "core.hooksPath"],
            check=True,
            text=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            timeout=5,
        ).stdout.strip()
    except (OSError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
        return "fail", "hooks_path_unset"
    hooks = [project_root / ".githooks" / name for name in ("pre-commit", "pre-push")]
    executable = sum(path.is_file() and not path.is_symlink() and bool(path.stat().st_mode & 0o111) for path in hooks)
    if configured != ".githooks":
        return "fail", "hooks_path_mismatch"
    if executable != len(hooks):
        return "fail", f"executable_{executable}_of_{len(hooks)}"
    return "ok", "path_and_two_executable_hooks_ok"


REPOSITORY_INTEGRITY_PROBES = (
    (("rev-parse", "--git-dir"), "not_a_repository", None),
    (("rev-parse", "--verify", "--quiet", "HEAD"), "head_unresolvable", None),
    (("cat-file", "-t", "HEAD"), "head_object_unreadable", "commit"),
    (("cat-file", "-t", "HEAD^{tree}"), "head_tree_unreadable", "tree"),
)
OBJECT_ID_RE = re.compile(r"^[0-9a-f]{40}(?:[0-9a-f]{24})?$")


def repository_integrity(project_root: Path) -> dict[str, Any]:
    """Read-only HEAD commit/tree preflight for the generated commit and publish stages.

    An empty or unreadable HEAD object otherwise makes Git compare the index with
    nothing and report every tracked path as staged. Git's own stderr names object
    paths, so only a fixed reason is returned. Nothing is repaired here: a damaged
    checkout stays intact for its recovery owner.
    """
    head = None
    for args, reason, expected in REPOSITORY_INTEGRITY_PROBES:
        try:
            result = subprocess.run(
                ["git", "-C", str(project_root), *args],
                check=False,
                text=True,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                timeout=10,
            )
        except (OSError, subprocess.TimeoutExpired):
            return {"status": "unavailable", "reason": "git_unavailable", "head": head}
        output = result.stdout.strip()
        if result.returncode or result.stderr.strip() or (expected is not None and output != expected):
            return {"status": "invalid", "reason": reason, "head": head}
        if reason == "head_unresolvable":
            head = output if OBJECT_ID_RE.fullmatch(output) else None
    return {"status": "ok", "reason": "head_commit_and_tree_readable", "head": head}


def _repository_integrity_status(project_root: Path) -> tuple[str, str]:
    value = repository_integrity(project_root)
    if value["status"] == "ok":
        return "ok", value["reason"]
    return ("fail" if value["status"] == "invalid" else "warn"), value["reason"]


def run_doctor(
    config: dict[str, Any],
    project_root: Path,
    state_root: Path,
    now: dt.datetime,
    source_meta: dict[str, Any] | None = None,
    current_attention: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Return a sanitized, deterministic self-check for text and envelope use."""
    now = now.astimezone(dt.timezone.utc)
    checks: list[dict[str, str]] = []

    def add(name: str, status: str, detail: str) -> None:
        checks.append({"name": name, "status": status, "detail": detail})

    source_meta = source_meta or {}
    enabled = sum(item.get("status") not in NOT_LIVE_SOURCE_STATUSES for item in source_meta.values() if isinstance(item, dict))
    available = sum(bool(item.get("available")) for item in source_meta.values() if isinstance(item, dict))
    add("sources", "ok" if enabled and available == enabled else "warn", f"available_{available}_of_{enabled}")

    cache_count, invalid_caches = _cache_header_status(state_root)
    add("scan_caches", "ok" if cache_count and not invalid_caches else "warn", f"valid_{cache_count - invalid_caches}_invalid_{invalid_caches}")

    cadence = parse_collection_log(state_root, now)
    add("collection_cadence", "ok" if cadence["status"] == "ok" else "warn", f"status_{cadence['status']}_missed_{cadence['missed_intervals']}")
    add("last_collection", *_collection_status(state_root))

    publish_status, publish_detail = _publish_status(state_root, now)
    add("publish", publish_status, publish_detail)
    pages_status, pages_detail = _pages_status(state_root)
    add("pages", pages_status, pages_detail)
    add("claude_usage_capture", *_claude_usage_capture_status(config, state_root, now))
    add(
        "attention",
        *_attention_status(
            config, project_root, state_root, now, current_attention=current_attention
        ),
    )
    cron_status, cron_detail = _cron_status()
    add("scheduler", cron_status, cron_detail)
    task_status, task_detail = _windows_task_status()
    add("windows_tasks", task_status, task_detail)
    lock_status, lock_detail = _lock_status(state_root)
    add("lock", lock_status, lock_detail)
    price_status, price_detail, price_age = _price_status(project_root, now)
    add("prices", price_status, price_detail)
    schema_status, schema_detail = _schema_status(config, project_root)
    add("schemas", schema_status, schema_detail)
    store_check, roots_check = _observatory_status(config, state_root)
    # The page carries at most 24 checks, so the signal pass reports inside the store check.
    add("observatory_store", *_combined(store_check, _signals_status(config, state_root, now), "signals"))
    add("provider_roots", *roots_check)
    add("code_sources", *_code_sources_status(config, state_root))
    machine_status, machine_detail = _machine_manifest_status(project_root)
    add("machine_manifest", machine_status, machine_detail)
    reconcile_status, reconcile_detail = _reconciliation_status(project_root)
    add("reconciliation", reconcile_status, reconcile_detail)
    hooks_status, hooks_detail = _git_hooks_status(project_root)
    add("git_hooks", hooks_status, hooks_detail)
    add("git_integrity", *_repository_integrity_status(project_root))

    try:
        manifest = tracked_manifest_violations(project_root)
        add("tracked_manifest", "fail" if manifest else "ok", f"violations_{len(manifest)}")
    except RuntimeError:
        manifest = []
        add("tracked_manifest", "fail", "inventory_failed")

    clock = read_clock_status(state_root, now)
    add("clock", "fail" if not clock["allowed"] else "ok", str(clock.get("status") or "unknown"))
    freshness = collection_freshness(state_root, now, GAP_THRESHOLD_MINUTES)
    add("collection_age", "ok" if freshness["fresh"] else "warn", f"status_{freshness['status']}_minutes_{freshness['age_minutes']}")
    disk_status, disk_detail, disk = _disk_status(project_root, state_root)
    # Report-only storage thresholds share the disk check for the same 24-check page limit.
    add("disk", *_combined((disk_status, disk_detail), _retention_status(config, project_root, state_root), "retention"))

    overall = "fail" if any(item["status"] == "fail" for item in checks) else "warn" if any(item["status"] == "warn" for item in checks) else "ok"
    return {
        "schema_version": SCHEMA_VERSION,
        "observed_at": iso(now),
        "status": overall,
        "checks": checks,
        "cadence": cadence,
        "clock": {key: value for key, value in clock.items() if key != "allowed"},
        "disk": disk,
        "price_age_days": price_age,
        "tracked_manifest_violations": len(manifest),
    }


def doctor_text(doctor: dict[str, Any]) -> str:
    lines = [f"[doctor] status={doctor.get('status', 'fail')}"]
    for item in doctor.get("checks", []):
        lines.append(f"[doctor] {item.get('name', 'unknown')}={item.get('status', 'fail')} detail={item.get('detail', 'unavailable')}")
    return "\n".join(lines)


def run_with_lock(lock_path: Path, command: list[str]) -> int:
    """Hold a non-inheritable lock in this supervisor, never in its child."""
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    try:
        with lock_path.open("a+b") as handle:
            os.set_inheritable(handle.fileno(), False)
            try:
                fcntl.flock(handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            except BlockingIOError:
                print("[lock] busy")
                return 75
            environment = dict(os.environ)
            environment["AGENT_TELEMETRY_LOCKED"] = "1"
            environment["AGENT_TELEMETRY_LOCK_HELD"] = "1"
            try:
                result = subprocess.run(command, env=environment, close_fds=True, check=False)
            except OSError:
                print("[lock] child_start_failed")
                return 70
            return result.returncode
    except OSError:
        print("[lock] unavailable")
        return 70


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Agent telemetry reliability helpers")
    parser.add_argument("--lock-run", type=Path, help="hold a non-inheritable lock while running the command")
    parser.add_argument("--state-root", type=Path, help="machine-local state directory")
    parser.add_argument("--fresh-within-minutes", type=float, help="exit zero when the last completed collection is newer than this age")
    parser.add_argument("command", nargs=argparse.REMAINDER)
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    if args.fresh_within_minutes is not None:
        state_root = args.state_root or Path.home() / ".local" / "state" / "agent-telemetry"
        value = collection_freshness(state_root, dt.datetime.now(dt.timezone.utc), args.fresh_within_minutes)
        print(f"[freshness] status={value['status']} age_minutes={value['age_minutes']}")
        return 0 if value["fresh"] else 1
    if args.lock_run:
        command = list(args.command)
        if command and command[0] == "--":
            command = command[1:]
        if not command:
            print("[lock] command_required")
            return 64
        return run_with_lock(args.lock_run, command)
    return 64


if __name__ == "__main__":
    raise SystemExit(main())
