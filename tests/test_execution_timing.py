from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import shutil
import statistics
import subprocess
import tempfile
import unittest
from contextlib import closing
from pathlib import Path

import collect
import consumer
import execution_timing as timing
import metric_catalog
import observatory
import outcomes
import signals
from test_observatory import PROJECT_ROOT, loop_snapshot, write_lines

UTC = dt.timezone.utc
START = dt.datetime(2026, 12, 12, tzinfo=UTC)
NOW = START + dt.timedelta(days=1)
SENTINEL = "PRIVATE_TIMING_SENTINEL"
SOURCE = "fixture-owner"


def timestamp(minutes: float) -> dt.datetime:
    return START + dt.timedelta(minutes=minutes)


def receipt(event: int, kind: str, task: str, start: float | None, end: float | None, **extra) -> dict:
    return {
        "interface": outcomes.RECEIPT_INTERFACE, "event_id": f"{event:032x}",
        "producer": SOURCE, "kind": timing.RECEIPT_KIND, "timing_type": kind,
        "task_id": task, "at": timestamp(90).isoformat(), "linkage": "exact", "evidence_digest": "e" * 64,
        "start_at": timestamp(start).isoformat() if start is not None else None,
        "end_at": timestamp(end).isoformat() if end is not None else None,
        "content": SENTINEL, "cwd": f"/fixture/{SENTINEL}", **extra,
    }


def fixture_receipts() -> list[dict]:
    task = "fixture-task"
    rows = [
        receipt(1, "task", task + "-2", 0, 2, terminal_state="verified"),
        receipt(2, "task", task + f"-{SENTINEL}", 0, 4, terminal_state="verified"),
        receipt(3, "task", task, 0, 9, terminal_state="verified"),
        receipt(4, "task", task + "-open", 0, None),
        receipt(5, "task", task + "-reverse", 8, 7, terminal_state="verified"),
        receipt(6, "task", task + "-stop", 0, 1, terminal_state="stopped"),
        receipt(7, "run", task, 0, 1, attempt_id="attempt-first", terminal_state="failed", runner="fixture-runner"),
        receipt(8, "run", task, 2, 8, attempt_id="attempt-retry", terminal_state="succeeded", runner="fixture-runner",
                workflow="fixture-workflow", model="fixture-model", client="fixture-client"),
        receipt(9, "queue", task, 1, 2, attempt_id="attempt-retry", interval_id="queue"),
        receipt(10, "active", task, 2, 6, attempt_id="attempt-retry", interval_id="child-a"),
        receipt(11, "active", task, 4, 8, attempt_id="attempt-retry", interval_id="child-b"),
        receipt(12, "wait", task, 5, 6, attempt_id="attempt-retry", interval_id="wait-a"),
        receipt(13, "idle", task, 7, 7, attempt_id="attempt-retry", interval_id="idle"),
        receipt(14, "context", task, 0, 0.5, interval_id="context"),
        receipt(15, "wait", task, 0, 1, attempt_id="attempt-retry", interval_id="outside"),
        receipt(17, "wait", task, 0, 0.5, attempt_id="attempt-first", interval_id="wait-first"),
    ]
    rows += [rows[1], {**rows[9], "event_id": f"{16:032x}"}]
    return rows


def build_sample(root: Path) -> tuple[dict, dict, dict]:
    """Write an isolated, synthetic snapshot and return its page, manifest and restricted report."""
    state = root / "state"
    receipts = root / "receipts"
    source = {"root_id": "fixture_receipts", "producer": SOURCE, "environment": "work", "path": receipts}
    write_lines(receipts / "evidence.jsonl", fixture_receipts())
    write_lines(receipts / "mirror.jsonl", fixture_receipts())
    with closing(observatory.connect_store(state / observatory.STORE_NAME)) as connection:
        outcomes.ingest_receipt_root(connection, source, NOW)
        outcomes.ingest_receipt_root(connection, source, NOW)
        summary = observatory.public_summary(connection)
    (root / "data" / "schema").parent.mkdir()
    shutil.copytree(PROJECT_ROOT / "data" / "schema", root / "data" / "schema")
    history = root / "data" / "history"
    history.mkdir()
    (history / "daily-2026-12-12.json").write_text('{"date": "2026-12-12"}\n')
    snapshot = loop_snapshot()
    snapshot.update({"generated_at": NOW.isoformat(), "collection": {"date": NOW.date().isoformat()},
                     "_observatory_state_root": str(state)})
    snapshot["metrics"]["observatory"] = summary
    collect.write_outputs(snapshot, root)
    payload = (root / "data" / "telemetry.js").read_text()
    page = json.loads(payload.removeprefix("window.TELEMETRY=").removesuffix(";\n"))
    manifest = json.loads((root / "data" / "machine" / "MANIFEST.json").read_text())
    view = consumer.consumer_view(root, state, {
        "execution_timing": {"days": 7, "group_by": ["model", "client", "runner", "workflow"], "sample_limit": 100},
    }, now=NOW)
    return page, manifest, view["execution_timing"]


class ExecutionTimingTests(unittest.TestCase):
    def test_required_sample_and_interval_union(self):
        intervals = [(START, timestamp(4)), (timestamp(2), timestamp(6)), (START, timestamp(4))]
        self.assertEqual(timing.union_microseconds(intervals), 360_000_000)
        rows = [timing.observation("timing_resolution", "task_receipts", [(START, timestamp(minutes))])
                for minutes in (2, 4, 9)]
        rows.append(timing.observation("timing_resolution", "task_receipts", [(START, None)]))
        stats = timing.summarize(rows)
        self.assertEqual((stats["n"], stats["incomplete"], stats["mean_seconds"], stats["median_seconds"]),
                         (3, 1, 300, 240))
        self.assertEqual(timing.summarize(rows[:2])["median_seconds"], 180)

    def test_publication_path_matches_restricted_reader_and_recomputes_sample(self):
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            page, manifest, view = build_sample(root)
            entry = next(item for item in manifest["datasets"] if item["dataset"] == "execution_timing")
            payload = (root / entry["path"]).read_bytes()
            self.assertEqual(hashlib.sha256(payload).hexdigest(), entry["sha256"])
            rows = [json.loads(line) for line in payload.splitlines()]
            self.assertEqual(len(rows), entry["rows"])
            self.assertEqual(len(manifest["datasets"]), 13)
            metrics = page["windows"]["7"]["execution_timing"]["metrics"]
            self.assertEqual(metrics, entry["report"]["windows"]["7"]["metrics"])
            self.assertEqual(metrics, view["metrics"])
            self.assertEqual((view["from"], view["to"]), ("2026-12-07", "2026-12-13"))
            self.assertEqual(view["sources"]["codex_signals"]["status"], "no_observations")
            self.assertEqual(view["metrics"]["timing_session"]["n"], 0)
            self.assertIsNone(view["metrics"]["timing_session"]["mean_seconds"])
            self.assertEqual(metrics["timing_resolution"]["exclusions"], {"missing_boundary": 1, "clock_reversal": 1})
            self.assertEqual((metrics["timing_resolution"]["n"], metrics["timing_resolution"]["eligible"]), (3, 5))
            self.assertEqual(metrics["timing_resolution"]["observed_from"], "2026-12-12")
            resolution = [sum(high - low for low, high in row["intervals_us"]) / 60_000_000
                          for row in rows if row["metric_id"] == "timing_resolution" and row["status"] == "complete"]
            self.assertEqual(sorted(resolution), [2, 4, 9])
            self.assertEqual((statistics.mean(resolution), statistics.median(resolution)), (5, 4))
            active = next(row for row in rows if row["metric_id"] == "timing_active")
            self.assertEqual(active["intervals_us"], [[0, 240_000_000], [120_000_000, 360_000_000]])
            self.assertEqual(active["duration_us"], 360_000_000)
            self.assertEqual(metrics["timing_runner_failure"]["mean_seconds"], 60)
            self.assertEqual(metrics["timing_runner"]["mean_seconds"], 360)
            self.assertEqual(metrics["timing_queue"]["mean_seconds"], 60)
            self.assertEqual(metrics["timing_wait"]["exclusions"], {"outside_attempt": 1})
            self.assertEqual(metrics["timing_wait"]["mean_seconds"], 30)
            self.assertEqual(metrics["timing_idle"]["mean_seconds"], 0)
            self.assertEqual(metrics["timing_context"]["median_seconds"], 30)
            for dimension in ("model", "client", "runner", "workflow"):
                group = next(row for row in view["groups"][dimension] if row["metric_id"] == "timing_runner")
                self.assertEqual((group["value"], group["n"]), (f"fixture-{dimension}", 1))
            for public_path in (root / entry["path"], root / "data" / "telemetry.js", root / "data" / "telemetry.json"):
                public = public_path.read_text()
                for private in (SENTINEL, "fixture-task", "attempt-retry", "fixture-runner", SOURCE):
                    self.assertNotIn(private, public)
            self.assertEqual((root / "data" / "history" / "daily-2026-12-12.json").read_text(), '{"date": "2026-12-12"}\n')
            with closing(observatory.connect_store(root / "state" / observatory.STORE_NAME)) as store:
                self.assertEqual(store.execute("SELECT count(*) FROM outcome_events").fetchone()[0], 0)
                self.assertNotIn('"content"', "".join(row[0] for row in store.execute("SELECT payload FROM execution_timing_receipts")))
                empty = timing.consumer_view(store, {"from": "2026-12-13", "to": "2026-12-13"}, NOW)
                self.assertEqual(empty["status"], "no_observations")

    def test_supported_turn_boundaries_and_resumed_native_session(self):
        session = "fixture-native-session"
        turn = "fixture-native-turn"

        def event(minutes, kind, **others):
            return {"type": "event_msg", "timestamp": timestamp(minutes).isoformat(),
                    "payload": {"type": kind, "turn_id": turn, "last_agent_message": SENTINEL, **others}}

        header = {"type": "session_meta", "timestamp": timestamp(0).isoformat(),
                  "payload": {"id": session, "originator": "Codex Desktop"}}
        start = event(1, "task_started", started_at=timestamp(0.5).timestamp())
        end = event(5, "task_complete", completed_at=timestamp(4.5).timestamp(), duration_ms=100)
        no_start = event(6, "task_complete")
        no_start["payload"]["turn_id"] = "no-start"
        aborted = event(7, "turn_aborted")
        aborted["payload"]["turn_id"] = "aborted"
        abort_start = event(5, "task_started")
        abort_start["payload"]["turn_id"] = "aborted"
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            with closing(observatory.connect_store(root / "state" / observatory.STORE_NAME)) as store:
                signals.ensure_schema(store)

                def scan(file_id, rows):
                    path = root / f"{file_id}.jsonl"
                    write_lines(path, rows)
                    with store:
                        signals.scan_file(store, file_id=file_id, root_id="fixture", vendor="openai",
                                          host_os="wsl", path=path, deadline=float("inf"), observed_at=NOW.isoformat())

                scan("initial", [header, start, end])
                scan("mirror", [header, start, end])
                scan("resumed", [{**header, "timestamp": timestamp(4).isoformat()}, end, no_start])
                scan("resumed", [{**header, "timestamp": timestamp(4).isoformat()}, end, no_start, abort_start, aborted])
                report = timing.consumer_view(store, {"days": 7, "group_by": ["client"], "sample_limit": 100}, NOW)
                stats = report["metrics"]
                self.assertEqual((stats["timing_session"]["n"], stats["timing_session"]["mean_seconds"]), (1, 420))
                self.assertEqual((stats["timing_codex_turn"]["n"], stats["timing_codex_turn"]["incomplete"],
                                  stats["timing_codex_turn"]["mean_seconds"]), (1, 1, 240))
                self.assertEqual(stats["timing_codex_aborted"]["mean_seconds"], 120)
                self.assertEqual(report["groups"]["client"][0]["value"], "Codex_Desktop")
                for private in (SENTINEL, turn, session):
                    self.assertNotIn(private, json.dumps(report))

    def test_partial_recovery_conflicting_boundaries_and_exact_attribution(self):
        start = receipt(1, "task", "one", 0, None)
        end = receipt(2, "task", "one", None, 5, terminal_state="verified")
        reversed_end = receipt(3, "task", "two", 5, 2, terminal_state="verified")
        never_verify = receipt(4, "task", "unverified", 0, 2)
        guesses = {**start, "event_id": f"{5:032x}", "linkage": "correlated"}
        clock = {**start, "event_id": f"{6:032x}", "start_at": "2026-12-12T00:00:00"}
        # Identical event IDs that disagree in supported metadata are retained and quarantined.
        conflict = {**end, "end_at": timestamp(4).isoformat()}
        midnight = receipt(7, "context", "local-offset", -2, -1, interval_id="offset")
        midnight["start_at"] = "2026-12-12T01:58:00+02:00"
        midnight["end_at"] = "2026-12-12T01:59:00+02:00"
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            receipts = root / "receipts"
            source = {"root_id": "fixture_receipts", "producer": SOURCE, "environment": "work", "path": receipts}
            report_path = receipts / "receipts.jsonl"
            with closing(observatory.connect_store(root / "state" / observatory.STORE_NAME)) as store:
                write_lines(report_path, [start, guesses, clock, never_verify], torn=end)
                capture = outcomes.ingest_receipt_root(store, source, NOW)
                before = timing.read_observations(store, NOW)
                self.assertEqual(timing.summarize(before)["incomplete"], 1)
                self.assertEqual(capture["rejections"], {"timing_boundary_invalid": 2, "timing_terminal_invalid": 1})
                with report_path.open("a") as handle:
                    handle.write("\n")
                    for row in (conflict, reversed_end, midnight):
                        handle.write(json.dumps(row) + "\n")
                outcomes.ingest_receipt_root(store, source, NOW)
                after = timing.read_observations(store, NOW)
                report = timing.window_report(after, "2026-12-11", "2026-12-12")
                self.assertEqual(report["metrics"]["timing_resolution"]["exclusions"],
                                 {"clock_reversal": 1, "conflicting_boundary": 1})
                self.assertEqual(report["metrics"]["timing_context"]["observed_from"], "2026-12-11")
                self.assertEqual(report["metrics"]["timing_context"]["mean_seconds"], 60)
                with closing(observatory.connect_store(root / "rebuilt" / observatory.STORE_NAME)) as rebuilt:
                    timing.ensure_schema(rebuilt)
                    timing.preserve_rebuild_history(root / "state" / observatory.STORE_NAME, rebuilt)
                    self.assertEqual(timing.public_rows(timing.read_observations(rebuilt, NOW)), timing.public_rows(after))

    def test_owner_delivery_names_its_basis_without_changing_public_rows(self):
        linked = receipt(1, "task", "linked-task", 0, 5, terminal_state="verified", outcome_id="oc-linked")
        second = receipt(2, "task", "other-task", 0, 5, terminal_state="verified", outcome_id="oc-twice")
        third = receipt(3, "task", "third-task", 0, 5, terminal_state="verified", outcome_id="oc-twice")
        with tempfile.TemporaryDirectory() as scratch:
            root = Path(scratch)
            source = {"root_id": "fixture_receipts", "producer": SOURCE, "environment": "work", "path": root / "receipts"}
            with closing(observatory.connect_store(root / "state" / observatory.STORE_NAME)) as store:
                write_lines(root / "receipts" / "receipts.jsonl", [linked, second, third])
                outcomes.ingest_receipt_root(store, source, NOW)
                owners = timing.owner_outcomes(store, NOW)
                self.assertEqual(owners[SOURCE, "oc-linked"]["basis"], "linked_task")
                self.assertEqual(owners[SOURCE, "oc-linked"]["state"], "verified")
                # Two tasks naming one outcome stay a conflicting link; the basis is still the task owner.
                self.assertEqual(owners[SOURCE, "oc-twice"], {"issue": "conflicting_delivery_link", "basis": "linked_task"})
                public = timing.public_rows(timing.read_observations(store, NOW))
                self.assertTrue(public)
                self.assertFalse(any("basis" in row for row in public))

    def test_high_cardinality_machine_input_keeps_fixed_page_and_group_sizes(self):
        from test_dashboard import synthetic_snapshot

        snapshot = synthetic_snapshot()
        date = snapshot["collection"]["date"]
        start = dt.datetime.fromisoformat(date).replace(tzinfo=UTC)
        rows = [timing.observation("timing_runner", "runner_receipts", [(start, start + dt.timedelta(seconds=index))],
                                   dimensions={"runner": f"fixture-{index:04d}"}) for index in range(1000)]
        timing_windows = timing.browser_windows(rows, date)
        snapshot["metrics"]["execution_timing"] = {"windows": timing_windows}
        page = metric_catalog.build_page_envelope(snapshot)
        self.assertLess(len(metric_catalog.page_payload_text(page).encode()), metric_catalog.PAGE_TARGET_BYTES)
        for window in page["windows"].values():
            report = window["execution_timing"]
            self.assertEqual(set(report["metrics"]), set(timing.METRICS.values()))
            self.assertNotIn("samples", report)
            self.assertNotIn("groups", report)
        grouped = timing.window_report(rows, date, date, group_by=["runner"])["groups"]["runner"]
        self.assertEqual(len(grouped), 7)
        self.assertEqual(grouped[-1]["n"], 994)
        self.assertEqual(grouped[-1]["median_seconds"], 502.5)

    def test_dashboard_duration_units_and_coverage_controls(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("Node is unavailable")
        rendered = subprocess.run(
            [node, "-e", "console.log(JSON.stringify([300,240,0,0.0000005].map(require('./dashboard.js').timingDuration)))"],
            cwd=PROJECT_ROOT, capture_output=True, check=True, text=True, timeout=10,
        )
        self.assertEqual(json.loads(rendered.stdout), ["5 min", "4 min", "0 s", "0.5 µs"])
        html = (PROJECT_ROOT / "index.html").read_text()
        self.assertRegex(html, r'<section id="execution-timing"[^>]*hidden>')
        self.assertIn('<details class="timing-coverage"><summary>Source coverage</summary>', html)
        stylesheet = re.search(r"<style>(.*?)</style>", html, re.S)[1]
        self.assertIn("repeat(auto-fit,minmax(190px,1fr))", stylesheet)
        self.assertIn(":focus-visible { outline:3px solid var(--amber)", stylesheet)
        self.assertIn(".timing-cards .detail,.timing-cards .label { overflow-wrap:anywhere;", stylesheet)

        def luminance(hex_color):
            rgb = [int(hex_color[i:i + 2], 16) / 255 for i in (0, 2, 4)]
            channels = [v / 12.92 if v <= 0.04045 else ((v + 0.055) / 1.055) ** 2.4 for v in rgb]
            return sum(channel * weight for channel, weight in zip(channels, (0.2126, 0.7152, 0.0722)))

        for color in ("text", "muted", "cyan", "amber"):
            foreground = re.search(rf"--{color}:#(\w{{6}})", stylesheet)[1]
            self.assertGreater((luminance(foreground) + 0.05) / (luminance("151c26") + 0.05), 4.5)
        # Check the timing section's shared grid at the supported small and large breakpoints.
        self.assertIn("@media (max-width:440px) { section { padding:15px; } .cards { grid-template-columns:1fr 1fr;", stylesheet)
        narrow = 390 - 20 - 2 * (15 + 1)
        wide = min(1440 - 48, 1280) - 2 * (27 + 1)
        self.assertEqual(int((wide + 11) / (190 + 11)), 6)
        self.assertGreater((narrow - 11) / 2 - 2 * (12 + 1), 110)

    def test_refresh_accepts_changed_exclusions_and_rejects_malformed_timing(self):
        node = shutil.which("node")
        if node is None:
            self.skipTest("Node is unavailable")
        sample = timing.observation("timing_resolution", "task_receipts", [(START, None)])
        report = timing.window_report([sample], "2026-12-12", "2026-12-12")
        candidate = {"payload_kind": "bounded_page_envelope", "schema_version": 1,
                     "generated_at": NOW.isoformat(), "catalog": [], "point_in_time": {},
                     "contract": {"window_keys": ["7"]}, "windows": {"7": {"execution_timing": report}}}
        script = """
        const {snapshotDecision} = require('./dashboard.js');
        const empty = JSON.parse(process.argv[1]);
        const current = structuredClone(empty);
        current.generated_at = '2026-12-12T00:00:00Z';
        empty.windows['7'].execution_timing.metrics.timing_resolution.exclusions = {};
        const invalid = structuredClone(empty);
        invalid.windows['7'].execution_timing.metrics = [];
        const missing = structuredClone(empty);
        delete missing.windows['7'].execution_timing;
        const legacy = structuredClone(missing);
        legacy.generated_at = current.generated_at;
        console.log(JSON.stringify([snapshotDecision(current, empty), snapshotDecision(current, invalid),
          snapshotDecision(current, missing), snapshotDecision(legacy, empty)]));
        """
        rendered = subprocess.run([node, "-e", script, json.dumps(candidate)], cwd=PROJECT_ROOT,
                                  capture_output=True, check=True, text=True, timeout=10)
        self.assertEqual(json.loads(rendered.stdout), ["newer", "invalid", "invalid", "newer"])


class MatchedComparisonTimingTests(unittest.TestCase):
    """AT07: a matched-period comparison in the same read leaves the UTC execution timing report unchanged."""

    def test_execution_timing_is_unchanged_by_a_feedback_comparison(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            page, _manifest, report = build_sample(root)
            # A successful collection run in the isolated store, so the feedback read is measured.
            with closing(observatory.connect_store(root / "state" / observatory.STORE_NAME)) as connection:
                connection.execute("INSERT INTO runs(started_at, finished_at, mode, status, semantic_digest) VALUES(?,?,?,?,?)",
                                   ("2026-12-12T23:58:00Z", "2026-12-12T23:59:00Z", "incremental", "success", "d" * 64))
                connection.commit()
            scope = {"execution_timing": {"days": 7, "group_by": ["model", "client", "runner", "workflow"], "sample_limit": 100}}
            comparison = {"version": 1, "change_at": "2026-12-11T12:00:00Z", "changed_dimension": "workflow_definition",
                          "before": "def-old", "after": "def-new", "dates": 1, "horizon_hours": 1}
            plain = consumer.consumer_view(root, root / "state", scope, now=NOW)
            compared = consumer.consumer_view(root, root / "state", {**scope, "feedback": {
                "version": 1, "start": "2026-12-12", "end": "2026-12-13", "timezone": "UTC", "comparison": comparison}}, now=NOW)
            self.assertEqual(plain["execution_timing"], report)
            self.assertEqual(compared["execution_timing"], report)
            matched = compared["feedback"]["matched_comparison"]
            self.assertEqual(matched["status"], "insufficient")  # timing receipts alone are no request on either side
            self.assertIn("change_not_observed:after", matched["reasons"])
            self.assertEqual(matched["windows"]["after"]["start_date"], "2026-12-12")
            self.assertNotIn(SENTINEL, json.dumps(matched))
            # The page catalog lists every metric definition; no page data carries the comparison.
            data = json.dumps({key: value for key, value in page.items() if key != "catalog"})
            for marker in ("matched_comparison", "comparison_key", "def-old", "def-new"):
                self.assertNotIn(marker, data)
            surfaces = {row["metric_id"]: row["surface"] for row in page["catalog"]}
            self.assertEqual({surfaces.get("feedback_matched_comparison"), surfaces.get("feedback_matched_token_efficiency")} - {None},
                             set() if "feedback_matched_comparison" not in surfaces else {"machine-only"})

class OwnerAtCutoffTests(unittest.TestCase):
    """AT11: one outcome's owner evidence at a cutoff equals the full owner pass at that cutoff, from its own receipts only."""

    def linked(self, event: int, task: str, outcome: str, start: float | None, end: float | None, at: float, **extra) -> dict:
        state = {"terminal_state": extra.pop("terminal_state", "verified")} if end is not None else {}
        return {**receipt(event, "task", task, start, end, **state, **extra), "outcome_id": outcome, "at": timestamp(at).isoformat()}

    def test_owner_outcome_at_equals_owner_outcomes_at_every_cutoff(self):
        rows = [
            # A link that a second task, received later, turns into a conflict.
            self.linked(1, "task-a", "out-late-conflict", 0, 10, 10, terminal_state="failed"),
            self.linked(2, "task-b", "out-late-conflict", 20, 30, 300),
            # A conflict already timed early, and a link whose end arrives later than its start.
            self.linked(3, "task-c", "out-early-conflict", 0, 5, 5),
            self.linked(4, "task-d", "out-early-conflict", 0, 6, 6),
            self.linked(5, "task-e", "out-open", 0, None, 2),
            self.linked(6, "task-e", "out-open", 0, 40, 40),
            # A later redelivery of the same event with different evidence, and one task naming two outcomes later on.
            self.linked(7, "task-f", "out-redelivered", 0, 3, 3),
            {**self.linked(7, "task-f", "out-redelivered", 1, 3, 200)},
            self.linked(8, "task-g", "out-shared", 0, 4, 4),
            self.linked(9, "task-g", "out-other", 0, 4, 250),
            # Attempts of a linked task, one received only later.
            {**receipt(10, "run", "task-a", 0, 5, attempt_id="att-1", terminal_state="failed"), "at": timestamp(5).isoformat()},
            {**receipt(11, "run", "task-a", 6, 9, attempt_id="att-2", terminal_state="succeeded"), "at": timestamp(400).isoformat()},
            # A boundary received after its own end.
            self.linked(12, "task-h", "out-backfilled", 0, 1, 500),
        ]
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = {"root_id": "fixture_receipts", "producer": SOURCE, "environment": "work", "path": root / "receipts"}
            write_lines(root / "receipts" / "evidence.jsonl", rows)
            as_of = timestamp(600)
            with closing(observatory.connect_store(root / "state" / observatory.STORE_NAME)) as connection:
                outcomes.ingest_receipt_root(connection, source, NOW)
                stored = connection.execute("SELECT COUNT(*) FROM execution_timing_receipts").fetchone()[0]
                self.assertEqual(stored, len(rows))  # every variant, including the redelivery, is evidence
                keys = {(SOURCE, row["outcome_id"]) for row in rows if "outcome_id" in row}
                with observatory.read_scope(connection):
                    late = timing.owner_outcomes(connection, as_of)[SOURCE, "out-late-conflict"]
                    self.assertEqual(late["issue"], "conflicting_delivery_link")
                    for minutes in (0, 2, 3, 5, 10, 39, 40, 199, 200, 250, 299, 300, 400, 499, 500, 600):
                        cutoff = timestamp(minutes)
                        full = timing.owner_outcomes(connection, cutoff)
                        for key in sorted(keys):
                            with self.subTest(cutoff=minutes, outcome=key[1]):
                                self.assertEqual(timing.owner_outcome_at(connection, key, cutoff, as_of), full.get(key))
                    early = timing.owner_outcome_at(connection, (SOURCE, "out-late-conflict"), timestamp(100), as_of)
                    self.assertEqual((early["state"], early["issue"], early["attempts"], early["failed_attempts"]), ("failed", None, 1, 1))

    def test_terminal_report_judges_each_task_group_on_its_own(self):
        """AT12: a terminal delivery report is one task group naming the outcome with a start, an end and a terminal state."""
        rows = [
            # A report, then a stale second task (a start only) naming the outcome; and the same two in the other order.
            self.linked(1, "task-a", "out-done-then-stale", 0, 10, 10),
            self.linked(2, "task-b", "out-done-then-stale", 5, None, 20),
            self.linked(3, "task-c", "out-stale-then-done", 0, None, 5),
            self.linked(4, "task-d", "out-stale-then-done", 6, 12, 30),
            # A report, then a disagreeing report in the same group.
            self.linked(5, "task-e", "out-conflicted-later", 0, 8, 8),
            self.linked(6, "task-e", "out-conflicted-later", 0, 9, 40, terminal_state="failed"),
            # Never a report: a start only, a disagreement from the first receipt, a clock reversal, an end after as_of.
            self.linked(7, "task-f", "out-open", 0, None, 3),
            self.linked(8, "task-g", "out-disagree", 0, 5, 7),
            self.linked(9, "task-g", "out-disagree", 1, 5, 7),
            self.linked(10, "task-h", "out-reversed", 9, 4, 9),
            self.linked(11, "task-i", "out-future", 0, 700, 50),
            # One task group naming two outcomes from the receipt that completes it: a report for neither.
            self.linked(12, "task-j", "out-shared-a", 0, 10, 10),
            self.linked(13, "task-j", "out-shared-b", 0, 10, 10),
            # A clean report for one outcome alone stays a report when the group later names another outcome too.
            self.linked(14, "task-k", "out-alone-first", 0, 10, 10),
            self.linked(15, "task-k", "out-joined-later", 0, 10, 45),
        ]
        reported = {"out-done-then-stale", "out-stale-then-done", "out-conflicted-later", "out-alone-first"}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = {"root_id": "fixture_receipts", "producer": SOURCE, "environment": "work", "path": root / "receipts"}
            write_lines(root / "receipts" / "evidence.jsonl", rows)
            as_of = timestamp(600)
            with closing(observatory.connect_store(root / "state" / observatory.STORE_NAME)) as connection:
                outcomes.ingest_receipt_root(connection, source, NOW)
                with observatory.read_scope(connection):
                    full = timing.owner_outcomes(connection, as_of)
                    for outcome in sorted({row["outcome_id"] for row in rows} | {"out-unlinked"}):
                        key = (SOURCE, outcome)
                        with self.subTest(outcome=outcome):
                            self.assertEqual(timing.terminal_report(connection, key, as_of), outcome in reported)
                            owner = full.get(key) or {}
                            # The AT05 owner entry at as_of being terminal implies a report (the comparison's cheap first check).
                            if owner and not owner.get("issue") and owner.get("start") and owner.get("end"):
                                self.assertTrue(timing.terminal_report(connection, key, as_of))
                    # Outside the report the AT05 owner pass still resolves two links or a disagreement to an issue.
                    self.assertEqual(full[SOURCE, "out-done-then-stale"]["issue"], "conflicting_delivery_link")
                    self.assertEqual(full[SOURCE, "out-stale-then-done"]["issue"], "conflicting_delivery_link")
                    self.assertEqual(full[SOURCE, "out-conflicted-later"]["issue"], "conflicting_boundary")
                    for outcome in ("out-shared-a", "out-shared-b", "out-alone-first", "out-joined-later"):
                        self.assertEqual(full[SOURCE, outcome]["issue"], "conflicting_delivery_link")
                # A report is held only from the receipt that completes it: an earlier as_of has none.
                with observatory.read_scope(connection):
                    self.assertFalse(timing.terminal_report(connection, (SOURCE, "out-stale-then-done"), timestamp(29)))
                with observatory.read_scope(connection):
                    self.assertTrue(timing.terminal_report(connection, (SOURCE, "out-stale-then-done"), timestamp(30)))


if __name__ == "__main__":
    unittest.main()
