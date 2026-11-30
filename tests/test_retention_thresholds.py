"""ST-58 U5: the doctor reports storage thresholds and never prunes."""

from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest import mock

import observatory
import stability
from tests.test_portfolio import PROJECT_ROOT, collect, config_for, state_of
from tests.test_workspace_accounting import S1, claude_session
from tests.test_portfolio import root_path, write_lines


class RetentionThresholdTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.config = config_for(Path(self.temporary.name), "personal", producer="producer-personal-sentinel", environment="personal", account="acct-personal-sentinel", host=None)
        write_lines(root_path(self.config, "wsl_claude") / "p" / f"{S1}.jsonl", claude_session(S1, "/fixture/repo", [("2026-09-15T10:00:00Z", 60)]))
        collect(self.config)
        self.store = state_of(self.config) / observatory.STORE_NAME

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def status(self, retention: dict[str, object] | None = None) -> tuple[str, str]:
        if retention is not None:
            self.config["observatory"]["retention"] = retention  # type: ignore[index]
        return stability._retention_status(self.config, PROJECT_ROOT, state_of(self.config))

    def test_defaults_are_ok_and_report_sizes_and_lookup_time(self) -> None:
        before = (self.store.stat().st_size, self.store.stat().st_mtime_ns)
        status, detail = self.status()
        self.assertEqual(status, "ok")
        self.assertRegex(detail, r"^store_mib_\d+_lookup_ms_\d+_git_mib_\d+$")
        self.assertEqual((self.store.stat().st_size, self.store.stat().st_mtime_ns), before)  # read-only

    def test_store_above_the_threshold_warns(self) -> None:
        status, detail = self.status({"store_warn_bytes": 1})
        self.assertEqual(status, "warn")
        self.assertTrue(detail.startswith("store_over_threshold_"))

    def test_a_slow_indexed_lookup_warns(self) -> None:
        with mock.patch.object(stability.time, "monotonic", side_effect=[100.0, 102.5]):
            status, detail = self.status()
        self.assertEqual(status, "warn")
        self.assertTrue(detail.startswith("lookup_slow_"))
        self.assertIn("lookup_ms_2500", detail)

    def test_the_doctor_reports_thresholds_and_the_signal_pass_inside_existing_checks(self) -> None:
        import datetime as dt

        result = stability.run_doctor(self.config, PROJECT_ROOT, state_of(self.config), dt.datetime(2026, 9, 16, 12, tzinfo=dt.timezone.utc), {})
        checks = {item["name"]: item for item in result["checks"]}
        self.assertLessEqual(len(result["checks"]), 24)  # the page limit
        self.assertNotIn("retention", checks)
        self.assertNotIn("signals", checks)
        self.assertRegex(checks["disk"]["detail"], r"_retention_store_mib_\d+_lookup_ms_\d+_git_mib_\d+$")
        self.assertIn("_signals_", checks["observatory_store"]["detail"])
        self.assertEqual(stability._combined(("ok", "a"), ("warn", "b"), "x"), ("warn", "a_x_b"))
        self.assertEqual(stability._combined(("fail", "a"), ("ok", "b"), "x"), ("fail", "a_x_b"))
        self.assertEqual(stability._combined(("ok", "a" * 150), ("warn", "b" * 20), "x"), ("warn", "a" * 150 + "_x_warn"))

    def test_an_absent_store_warns_without_creating_one(self) -> None:
        os.remove(self.store)
        self.assertEqual(self.status(), ("warn", "store_absent"))
        self.assertFalse(self.store.exists())


if __name__ == "__main__":
    unittest.main()
