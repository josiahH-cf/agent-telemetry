from __future__ import annotations

import datetime as dt
import hashlib
import json
import shutil
import sqlite3
import tempfile
import unittest
from pathlib import Path

import observatory
import outcomes
from tests import consumer_fixture  # noqa: F401  installs the live-state guard

UTC = dt.timezone.utc
NOW = dt.datetime(2026, 9, 9, 1, 0, tzinfo=UTC)


def receipt(seq: int, kind: str, outcome_id: str = "oc-1", **extra) -> dict:
    record = {
        "interface": "outcome-receipts-v1",
        "producer": "obsidian-agent",
        "event_id": hashlib.sha256(f"{seq}:{kind}".encode()).hexdigest()[:32],
        "ledger_seq": seq,
        "kind": kind,
        "at": f"2026-09-09T00:{seq:02d}:00Z",
        "outcome_id": outcome_id,
        "project_id": "project_private-name",
        "outcome_kind": "direct",
        "evidence_digest": hashlib.sha256(f"evidence-{seq}".encode()).hexdigest(),
        "linkage": "exact",
        "vendor": "openai",
        "client": "Codex",
        "host_os": "wsl",
        "environment": "personal",
        "native_session_id": "11111111-2222-4333-8444-555555555555",
    }
    record.update(extra)
    return record


def write(path: Path, rows: list[dict], torn: dict | None = None) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    payload = "".join(json.dumps(r, sort_keys=True) + "\n" for r in rows)
    if torn is not None:
        payload += json.dumps(torn)
    path.write_text(payload, encoding="utf-8")


class OutcomeReceiptTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.store = observatory.connect_store(self.root / "state" / "observatory.sqlite3")
        self.receipts = self.root / "receipts"
        self.config = {"observatory": {"receipt_roots": [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(self.receipts)}]}}

    def tearDown(self) -> None:
        self.store.close()
        self.temporary.cleanup()

    def test_owner_delivery_is_independent_of_review_and_generic_checks(self):
        from economics import results

        rows = []
        for index, verdict in enumerate((None, "accepted", "needs-changes"), 1):
            oid = f"fixture-outcome-{index}"
            seq = index * 10
            rows.extend([
                receipt(seq, "outcome.started", oid),
                receipt(seq + 1, "outcome.disposition", oid, disposition="satisfied"),
                receipt(seq + 2, "timing.interval", oid, timing_type="task", task_id=f"fixture-task-{index}",
                        start_at=f"2026-09-09T00:{seq}:00Z", end_at=f"2026-09-09T00:{seq + 1}:00Z",
                        terminal_state="verified"),
            ])
            if verdict:
                rows.append(receipt(seq + 3, "review.recorded", oid, verdict=verdict, acceptance_basis="human",
                                    at="2026-09-10T00:00:00Z", note="CONTENT_SENTINEL"))
        rows.extend([receipt(41, "outcome.disposition", "legacy", disposition="satisfied"),
                     receipt(42, "check.result", "legacy", status="passed")])
        write(self.receipts / "performance.jsonl", rows)
        outcomes.ingest_receipt_roots(self.store, self.config, NOW)
        public, local = outcomes.public_rows(self.store, as_of=NOW + dt.timedelta(days=2))
        totals = results(public, True)
        self.assertEqual(totals["performance"]["verified_delivered"], 3)
        self.assertEqual(totals["performance"]["unknown"], 1)
        self.assertEqual(totals["verified_delivered"], 1)  # original passing-check cohort
        self.assertEqual(totals["human_accepted"], 1)
        self.assertEqual({r["performance"]["date"] for r in public}, {"2026-09-09"})
        self.assertEqual([r["performance"] for r in local if r["internal_outcome_id"] != "legacy"],
                         [local[0]["performance"]] * 3)
        self.assertNotIn("CONTENT_SENTINEL", json.dumps(public))

    def test_owner_outcome_cohorts_reconcile_across_machine_reader_and_page(self):
        import consumer
        import economics
        import metric_catalog
        from tests.test_attention_ui import render_results

        def boundary(seq, oid, start, end, state=None, **extra):
            return receipt(seq, "timing.interval", oid, timing_type="task", task_id=f"private-task-{oid}",
                           start_at=start, end_at=end, terminal_state=state, **extra)

        day = "2026-09-09"
        at = lambda minute: f"{day}T00:{minute:02d}:00Z"
        rows = [
            receipt(1, "outcome.started", "failed"),
            boundary(2, "failed", at(1), at(2), "failed"),
            receipt(3, "outcome.started", "repair", repair_of="failed"),
            receipt(4, "check.result", "repair", status="failed"),
            boundary(5, "repair", at(3), None),
            receipt(6, "timing.interval", timing_type="run", task_id="private-task-repair",
                    attempt_id="private-attempt-a", start_at=at(3), end_at=at(4), terminal_state="failed"),
            receipt(7, "timing.interval", timing_type="run", task_id="private-task-repair",
                    attempt_id="private-attempt-b", start_at=at(4), end_at=at(5), terminal_state="succeeded"),
            boundary(8, "repair", None, at(5), "verified"),
            receipt(9, "outcome.started", "open"),
            boundary(10, "open", at(9), None),
            receipt(11, "outcome.started", "stopped"),
            boundary(12, "stopped", at(11), at(12), "stopped"),
            receipt(13, "outcome.started", "conflicting"),
            boundary(14, "conflicting", at(13), at(14), "verified"),
            boundary(15, "conflicting", at(13), at(15), "verified"),
            receipt(16, "outcome.started", "unlinked"),
            {**boundary(17, "unlinked", at(16), at(17), "verified"), "outcome_id": None},
            receipt(18, "outcome.started", "unconfirmed", repair_of="missing-outcome"),
            boundary(19, "unconfirmed", at(18), at(19), "verified"),
            receipt(20, "review.recorded", "review-only", verdict="accepted", acceptance_basis="human"),
            receipt(21, "outcome.started", "reversed"),
            boundary(22, "reversed", at(22), at(21), "verified"),
            receipt(23, "outcome.started", "ambiguous"),
            boundary(24, "ambiguous", at(23), at(24), "verified"),
            {**boundary(25, "ambiguous", at(23), at(24), "verified"), "task_id": "other-task"},
        ]
        write(self.receipts / "performance.jsonl", rows)
        self.assertEqual(outcomes.ingest_receipt_roots(self.store, self.config, NOW)[0]["status"], "ok")
        next_day = NOW + dt.timedelta(days=1)
        project = Path(__file__).resolve().parents[1]
        public, _ = outcomes.public_rows(self.store, as_of=next_day)
        schema = json.loads((project / "data/schema/outcomes.schema.json").read_text())
        for row in public:
            self.assertEqual(observatory.validate_record(row, schema), [])
        serialized = json.dumps(public)
        self.assertNotIn("private-task", serialized)
        self.assertNotIn("private-attempt", serialized)
        expected = {
            "status": "observed", "outcomes": 9, "verified_delivered": 2, "incomplete": 2, "failed": 1,
            "repaired": 1, "unknown": 4, "attempts": 2, "failed_attempts": 1,
            "attempts_observed": 1, "failed_attempts_observed": 1, "unverified_repairs": 1,
            "gaps": {"clock_reversal": 1, "conflicting_boundary": 1, "conflicting_delivery_link": 1,
                     "missing_delivery_link": 1, "missing_boundary": 1, "stopped": 1},
        }
        # Review the repair on a later day, after its closed outcome cohort.
        write(self.receipts / "review.jsonl", [receipt(26, "review.recorded", "repair", verdict="needs-changes",
                                                       acceptance_basis="human", at="2026-09-10T00:10:00Z")])
        outcomes.ingest_receipt_roots(self.store, self.config, next_day)
        from tests.test_economics import PROJECT_ROOT

        shutil.copytree(PROJECT_ROOT / "data/schema", self.root / "data/schema")
        history = self.root / "data/history"
        history.mkdir()
        closed = history / f"global-{day}.json"
        closed.write_bytes(b'{"rollups": []}\n')
        state = self.root / "state"
        snapshot = economics._consumer_snapshot(self.store, self.root, state, next_day)
        observatory.write_machine_layers(self.root, state, snapshot, metric_catalog.catalog_rows())
        self.assertEqual(closed.read_bytes(), b'{"rollups": []}\n')
        manifest = json.loads((self.root / "data/machine/MANIFEST.json").read_text())
        entry = next(row for row in manifest["datasets"] if row["dataset"] == "outcomes")
        self.assertEqual(entry["path"], "data/machine/outcomes.jsonl")
        self.assertEqual(entry["schema"], "data/schema/outcomes.schema.json")
        self.assertEqual(entry["performance_coverage"], {"from": day, "to": day})
        machine = (self.root / entry["path"]).read_bytes()
        self.assertEqual(hashlib.sha256(machine).hexdigest(), entry["sha256"])
        self.assertNotIn(b"private-task", machine)
        self.assertNotIn(b"private-attempt", machine)
        self.assertEqual(snapshot["metrics"]["observatory"]["reconciliation"]["status"], "ok")
        inconsistent = json.loads(json.dumps(snapshot))
        inconsistent["metrics"]["economics"]["outcomes"].pop()
        with self.assertRaisesRegex(observatory.ObservatoryError, "store_envelope_machine_reconciliation_failed"):
            observatory.write_machine_layers(self.root, state, inconsistent, metric_catalog.catalog_rows())
        self.assertEqual((self.root / entry["path"]).read_bytes(), machine)
        page = metric_catalog.build_page_envelope(snapshot)
        report = page["windows"]["7"]["investment_results"]
        view = consumer.consumer_view(self.root, self.root / "state", {"days": 7}, now=next_day)
        for performance in (economics.results([json.loads(line) for line in machine.splitlines()], True)["performance"],
                            economics.results(public, True)["performance"], report["totals"]["results"]["performance"],
                            view["quality"]["performance"], view["economics"]["report"]["totals"]["results"]["performance"],
                            view["accounting"]["totals"]["outcomes"]["period"]["performance"]):
            self.assertEqual(performance, expected)
        self.assertEqual(sum(bucket["verified_delivered"] for bucket in report["trend"]), 2)
        rendered = render_results(page, "7")
        self.assertFalse(rendered["hidden"])
        for label, count in (("Verified delivery", "2"), ("Incomplete outcomes", "2"),
                             ("Failed outcomes", "1"), ("Verified repairs", "1"),
                             ("Unknown outcomes", "4"), ("Observed attempts", "2")):
            self.assertIn(f'class="label">{label}</span>', rendered["cards"])
            self.assertRegex(rendered["cards"], rf"Explain {label}[^<]*>i</button></div><span class=\"value\">{count}<")
        self.assertNotIn("Human accepted", rendered["cards"])
        self.assertIn("1 no owner link", rendered["cards"])
        self.assertTrue(rendered["helpOpened"])
        self.assertIn("complete exact task interval", rendered["definition"])
        empty = consumer.consumer_view(self.root, self.root / "state", {"days": 7}, now=next_day + dt.timedelta(days=8))
        self.assertEqual(empty["economics"]["report"]["totals"]["results"]["performance"]["status"], "not-observed")
        self.assertIsNone(empty["quality"]["performance"]["attempts"])
        empty_page = metric_catalog.build_page_envelope(
            economics._consumer_snapshot(self.store, self.root, self.root / "state", next_day + dt.timedelta(days=8)))
        self.assertEqual(render_results(empty_page, "7")["cards"], "")
        self.assertTrue(render_results(empty_page, "7")["hidden"])
        self.assertTrue(any(row["review_verdict"] == "needs-changes" for row in
                            outcomes.public_rows(self.store, as_of=next_day)[0]))

    def test_verified_outcomes_without_a_reporting_group_are_counted_as_unassigned(self):
        import consumer

        rows = []
        for seq, project in ((1, "project_mapped"), (3, "project_unmapped")):
            outcome_id = f"fixture-outcome-{seq}"
            rows.extend([
                receipt(seq, "outcome.started", outcome_id, project_id=project),
                receipt(seq + 1, "timing.interval", outcome_id, timing_type="task", task_id=f"fixture-task-{seq}",
                        start_at="2026-09-09T00:00:00Z", end_at="2026-09-09T00:01:00Z", terminal_state="verified"),
            ])
        write(self.receipts / "performance.jsonl", rows)
        outcomes.ingest_receipt_roots(self.store, self.config, NOW)
        scope = {"days": 7, "reporting": {"interface": "workspace-reporting-v1",
                                         "projects": {"project_mapped": "workspace:fixture"}}}
        accounting = consumer.consumer_view(self.root, self.root / "state", scope, now=NOW)["accounting"]
        grouped = accounting["groups"][0]["outcomes_period"]["performance"]
        unassigned = accounting["shared"]["outcomes_period"]["performance"]
        total = accounting["totals"]["outcomes"]["period"]["performance"]
        self.assertEqual((grouped["verified_delivered"], unassigned["verified_delivered"],
                          total["verified_delivered"]), (1, 1, 2))

    def test_all_history_includes_verified_owner_boundaries_before_the_receipts(self):
        import consumer

        rows = [receipt(1, "outcome.started"),
                receipt(2, "timing.interval", timing_type="task", task_id="fixture-task",
                        start_at="2026-09-05T12:00:00Z", end_at="2026-09-05T12:05:00Z", terminal_state="verified")]
        write(self.receipts / "performance.jsonl", rows)
        outcomes.ingest_receipt_roots(self.store, self.config, NOW)
        view = consumer.consumer_view(self.root, self.root / "state", {"days": "all"}, now=NOW + dt.timedelta(days=1))
        performance = view["quality"]["performance"]
        self.assertEqual(performance["verified_delivered"], 1)
        report = view["economics"]["report"]
        self.assertEqual(report["period"]["from"], "2026-09-05")
        self.assertEqual(report["totals"]["results"]["performance"], performance)

    def test_quality_uses_explicit_verdicts_deduplicates_tools_and_excludes_prose(self):
        import outcome_quality
        rows=[receipt(1,'outcome.started'), receipt(2,'outcome.disposition',disposition='satisfied'),
            receipt(3,'review.recorded',verdict=None,acceptance_basis='review-recorded',note='CONTENT_SENTINEL'),
            receipt(4,'feedback.recorded',feedback_id='ref-1',original_text='CONTENT_SENTINEL'),
            receipt(5,'tool.observed',tool_call_digest='a'*64,tool_status='succeeded'),
            receipt(6,'tool.observed',tool_call_digest='a'*64,tool_status='succeeded')]
        write(self.receipts/'a.jsonl',rows)
        outcomes.ingest_receipt_roots(self.store,self.config,NOW)
        view=outcome_quality.quality_view(self.store)
        item=view['outcomes'][0]
        self.assertTrue(item['delivered'])
        self.assertIsNone(item['verdict'])
        self.assertEqual(item['tool_calls'],1)
        self.assertIsNone(item['api_equivalent_cost_usd'])
        self.assertNotIn('CONTENT_SENTINEL',json.dumps(view))
        self.assertNotIn('CONTENT_SENTINEL',self.store.execute("SELECT group_concat(record_json) FROM outcome_events").fetchone()[0])
        write(self.receipts/'b.jsonl',[receipt(7,'review.recorded',verdict='accepted',acceptance_basis='human')])
        outcomes.ingest_receipt_roots(self.store,self.config,NOW)
        current=outcome_quality.quality_view(self.store)
        self.assertEqual(current['groups'][0]['human_accepted'],1)

    def test_result_stage_evidence_is_ingested_typed_while_legacy_review_counts_are_unchanged(self):
        import outcome_quality
        rows=[receipt(1,'outcome.started'), receipt(2,'outcome.disposition',disposition='satisfied'),
            receipt(3,'result.produced',status='succeeded',result_version='v-1'),
            receipt(4,'phase.changed',observed_use='used',use_id='use-1'),
            receipt(5,'feedback.recorded',feedback_id='fb-1',benefit='stated',actor_origin='human-authenticated',comment='CONTENT_SENTINEL'),
            receipt(6,'review.recorded',verdict='accepted',acceptance_basis='human',feedback_id='fb-2',result_version='v-1',note='CONTENT_SENTINEL'),
            receipt(7,'phase.changed',observed_use='maybe',benefit='CONTENT_SENTINEL',result_version='has spaces')]
        write(self.receipts/'a.jsonl',rows)
        outcomes.ingest_receipt_roots(self.store,self.config,NOW)
        stored={json.loads(r)['ledger_seq']:json.loads(r) for (r,) in self.store.execute("SELECT record_json FROM outcome_events")}
        self.assertEqual(len(stored),7)
        self.assertEqual(stored[3]['result_version'],'v-1')
        self.assertEqual((stored[4]['observed_use'],stored[4]['use_id']),('used','use-1'))
        self.assertEqual((stored[5]['benefit'],stored[5]['actor_origin']),('stated','human-authenticated'))
        self.assertEqual(stored[6]['result_version'],'v-1')
        # Invalid optional values are dropped, the receipt is kept, and no prose is stored.
        self.assertFalse({'observed_use','benefit','result_version'} & set(stored[7]))
        self.assertNotIn('CONTENT_SENTINEL',json.dumps(stored))
        # The legacy quality group still counts an explicit human acceptance exactly as before.
        group=outcome_quality.quality_view(self.store,now=NOW)['groups'][0]
        self.assertEqual((group['human_accepted'],group['needs_changes'],group['feedback']),(1,0,1))

    def test_shared_session_cost_is_never_assigned_whole_to_each_outcome(self):
        import outcome_quality
        rows=[receipt(1,'outcome.started','one'),receipt(2,'outcome.disposition','one',disposition='satisfied'),receipt(3,'outcome.started','two')]
        write(self.receipts/'a.jsonl',rows)
        outcomes.ingest_receipt_roots(self.store,self.config,NOW)
        items=outcome_quality.quality_view(self.store)['outcomes']
        self.assertEqual(len(items),2)
        self.assertTrue(all(i['usage_attribution']=='shared-session' and i['api_equivalent_cost_usd'] is None for i in items))

    def test_migration_two_adds_receipt_tables_without_touching_transcript_tables(self) -> None:
        tables = {row[0] for row in self.store.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.assertTrue({"outcome_events", "receipt_roots", "receipt_cursors", "usage_observations", "sessions"} <= tables)
        self.assertEqual(self.store.execute("PRAGMA user_version").fetchone()[0], observatory.STORE_SCHEMA_VERSION)

    def test_ingest_is_idempotent_across_duplicate_files_and_replays(self) -> None:
        rows = [receipt(1, "outcome.started"), receipt(2, "question.opened", question_id="q-1"), receipt(3, "question.answered", question_id="q-1"), receipt(4, "check.result", status="passed"), receipt(5, "outcome.disposition", disposition="satisfied")]
        write(self.receipts / "2026-09.jsonl", rows)
        write(self.receipts / "2026-09-copy.jsonl", rows[:3], torn=rows[3])  # a copied file plus a torn tail
        first = outcomes.ingest_receipt_roots(self.store, self.config, NOW)
        self.assertEqual(first[0]["status"], "ok")
        self.assertEqual(self.store.execute("SELECT count(*) FROM outcome_events").fetchone()[0], 5)
        again = outcomes.ingest_receipt_roots(self.store, self.config, NOW + dt.timedelta(minutes=1))
        self.assertEqual(again[0]["ingested"], 0)
        self.assertEqual(self.store.execute("SELECT count(*) FROM outcome_events").fetchone()[0], 5)
        # the torn tail completes later and is read exactly once
        with (self.receipts / "2026-09-copy.jsonl").open("a", encoding="utf-8") as handle:
            handle.write("\n" + json.dumps(receipt(6, "publication.result", status="published")) + "\n")
        outcomes.ingest_receipt_roots(self.store, self.config, NOW + dt.timedelta(minutes=2))
        self.assertEqual(self.store.execute("SELECT count(*) FROM outcome_events").fetchone()[0], 6)

    def test_a_legacy_loop_refresh_cannot_erase_successor_receipts(self) -> None:
        write(self.receipts / "2026-09.jsonl", [receipt(1, "outcome.started"), receipt(2, "outcome.disposition", disposition="satisfied")])
        outcomes.ingest_receipt_roots(self.store, self.config, NOW)
        observatory.ingest_loop_snapshot(self.store, {"metrics": {"ledger": {"rounds": [{"spec": "old", "round": 1}], "specs": []}}})
        self.assertEqual(self.store.execute("SELECT count(*) FROM outcome_events").fetchone()[0], 2)
        self.assertEqual(self.store.execute("SELECT count(*) FROM loop_rounds").fetchone()[0], 1)

    def test_rejected_records_are_named_and_never_stored(self) -> None:
        bad = [
            {**receipt(1, "outcome.started"), "producer": "someone-else"},
            {**receipt(2, "outcome.started"), "linkage": "guessed"},
            {**receipt(3, "made.up")},
            {**receipt(4, "outcome.started"), "vendor": "gemini"},
        ]
        write(self.receipts / "bad.jsonl", bad + [receipt(5, "outcome.started")])
        result = outcomes.ingest_receipt_roots(self.store, self.config, NOW)[0]
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["rejected"], 4)
        self.assertEqual(set(result["rejections"]), {"producer_mismatch", "linkage_invalid", "kind_unknown", "vendor_unknown"})
        self.assertEqual(self.store.execute("SELECT count(*) FROM outcome_events").fetchone()[0], 1)

    def test_cursor_usage_receipts_become_usage_observations_kept_unpriced_and_distinct(self) -> None:
        rows = [
            receipt(1, "outcome.started", vendor="cursor", client="Cursor CLI", host_os="windows", environment="work", native_session_id="cursor-session-1"),
            receipt(2, "usage.observed", vendor="cursor", client="Cursor CLI", host_os="windows", environment="work", native_session_id="cursor-session-1", model="claude-sonnet-5", usage={"input_tokens": 100, "output_tokens": 20, "total_tokens": 120}),
            receipt(3, "usage.observed", vendor="cursor", client="Cursor CLI", host_os="windows", environment="work", native_session_id="cursor-session-1", model="claude-sonnet-5", usage={"input_tokens": 50, "output_tokens": 5, "total_tokens": 55}),
        ]
        write(self.receipts / "cursor.jsonl", rows)
        outcomes.ingest_receipt_roots(self.store, self.config, NOW)
        observations = self.store.execute("SELECT vendor, session_id, model, input_tokens, output_tokens FROM usage_observations ORDER BY timestamp_utc").fetchall()
        self.assertEqual([(o["vendor"], o["session_id"], o["model"]) for o in observations], [("cursor", "cursor-session-1", "claude-sonnet-5")] * 2)
        registry = observatory.normalize_registry({"cache_root": str(self.root / "state"), "observatory": {"registry_paths": []}}, Path(__file__).resolve().parents[1], "salt")
        observatory.regenerate_derived(self.store, registry, "salt", {"models": {"claude-sonnet-5": {"vendor": "anthropic", "input": 3.0, "output": 15.0}}}, NOW)
        session = self.store.execute("SELECT vendor, host_os, cost_usd, unpriced_tokens, tokens_json FROM sessions WHERE session_id='cursor-session-1'").fetchone()
        self.assertEqual(session["vendor"], "cursor")
        self.assertEqual(session["cost_usd"], 0.0)  # a Cursor client using a Claude model is NOT priced as Claude Code
        self.assertEqual(session["unpriced_tokens"], 175)
        summary = observatory.public_summary(self.store)
        cursor_rows = [row for row in summary["projects"] if row["by_vendor"].get("cursor", {}).get("sessions")]
        self.assertEqual(len(cursor_rows), 1)
        self.assertEqual(cursor_rows[0]["by_vendor"]["cursor"]["sessions"], 1)
        self.assertEqual(cursor_rows[0]["by_vendor"]["anthropic"]["sessions"], 0)  # never merged into Claude Code

    def test_public_outcome_rows_carry_counts_and_enums_only(self) -> None:
        rows = [receipt(1, "outcome.started"), receipt(2, "question.opened", question_id="q"), receipt(3, "question.answered", question_id="q"), receipt(4, "check.result", status="failed"), receipt(5, "check.result", status="passed"), receipt(6, "publication.result", status="published"), receipt(7, "update.result", status="applied"), receipt(8, "outcome.disposition", disposition="satisfied")]
        write(self.receipts / "a.jsonl", rows)
        outcomes.ingest_receipt_roots(self.store, self.config, NOW)
        public, local = outcomes.public_rows(self.store)
        self.assertEqual(len(public), 1)
        row = public[0]
        self.assertTrue(row["outcome_id"].startswith("outc-"))
        self.assertEqual((row["questions"], row["answers"], row["checks_passed"], row["checks_failed"], row["publication_status"], row["updates_applied"], row["disposition"], row["linkage"]), (1, 1, 1, 1, "published", 1, "satisfied", "exact"))
        serialized = json.dumps(row)
        for forbidden in ("project_private-name", "oc-1", "11111111-2222", "/home", "title", "prompt"):
            self.assertNotIn(forbidden, serialized)
        self.assertEqual(local[0]["project_id"], "project_private-name")
        schema = json.loads((Path(__file__).resolve().parents[1] / "data/schema/outcomes.schema.json").read_text())
        self.assertEqual(observatory.validate_record(row, schema), [])

    def test_producer_succeeded_status_counts_as_passed_check_and_applied_update(self) -> None:
        import economics
        import outcome_quality

        rows = [receipt(1, "outcome.started", "verified"), receipt(2, "check.result", "verified", status="succeeded"),
                receipt(3, "check.result", "verified", status="pending"), receipt(4, "check.result", "verified", status="not-required"),
                receipt(5, "update.result", "verified", status="succeeded"), receipt(6, "outcome.disposition", "verified", disposition="satisfied"),
                receipt(7, "outcome.started", "repaired"), receipt(8, "check.result", "repaired", status="failed"),
                receipt(9, "check.result", "repaired", status="succeeded"), receipt(10, "outcome.disposition", "repaired", disposition="satisfied")]
        write(self.receipts / "a.jsonl", rows)
        outcomes.ingest_receipt_roots(self.store, self.config, NOW)
        public = {row["checks_passed"] + 10 * row["checks_failed"]: row for row in outcomes.public_rows(self.store)[0]}
        verified, repaired = public[1], public[11]
        self.assertEqual((verified["checks_passed"], verified["checks_failed"], verified["updates_applied"], verified["updates_failed"]), (1, 0, 1, 0))
        self.assertEqual((repaired["checks_passed"], repaired["checks_failed"]), (1, 1))
        totals = economics.results(list(public.values()), True)
        # Pending and not-required checks are neither passes nor failures; a recorded failure keeps the conservative cohort.
        self.assertEqual((totals["verified_delivered"], totals["verification_observed"], totals["checks_passed"], totals["checks_failed"]), (1, 2, 2, 1))
        attempt = outcome_quality._attempt("attempt", [dict(json.loads(r["record_json"])) for r in self.store.execute("SELECT record_json FROM outcome_events WHERE outcome_id='verified' ORDER BY at")])
        self.assertEqual((attempt["checks_passed"], attempt["checks_failed"], attempt["checks_observed"]), (1, 0, 3))

    def test_a_cursor_transcript_root_is_refused_as_a_receipt_root_matter(self) -> None:
        with self.assertRaises(observatory.ObservatoryError) as caught:
            observatory.configured_roots({"observatory": {"roots": [{"root_id": "cursor_x", "vendor": "cursor", "host_os": "windows", "path": "/tmp"}]}})
        self.assertEqual(str(caught.exception), "cursor_roots_are_receipt_roots")

    def test_environment_is_normalized_and_unknown_values_are_named_rejections(self) -> None:
        rows = [
            receipt(1, "outcome.started", environment="Personal"),
            receipt(2, "outcome.disposition", disposition="satisfied", environment="Personal"),
            receipt(3, "outcome.started", outcome_id="oc-2", environment=None),
            receipt(4, "outcome.started", outcome_id="oc-3", environment=" Work "),
            receipt(5, "outcome.started", outcome_id="oc-4", environment="Prod"),
            receipt(6, "outcome.started", outcome_id="oc-5", environment=7),
        ]
        write(self.receipts / "mixed.jsonl", rows)
        result = outcomes.ingest_receipt_roots(self.store, self.config, NOW)[0]
        self.assertEqual(result["status"], "partial")
        self.assertEqual(result["rejections"], {"environment_unknown": 2})
        self.assertEqual(self.store.execute("SELECT count(*) FROM outcome_events").fetchone()[0], 4)
        stored = {row[0] for row in self.store.execute("SELECT environment FROM outcome_events")}
        self.assertEqual(stored, {"personal", "work"})
        verbatim = self.store.execute("SELECT record_json FROM outcome_events WHERE event_id=?", (rows[0]["event_id"],)).fetchone()[0]
        self.assertEqual(json.loads(verbatim)["environment"], "Personal")  # the local tier keeps the exact receipt
        public, _local = outcomes.public_rows(self.store)
        self.assertEqual([row["environment"] for row in public], ["personal", "personal", "work"])
        schema = json.loads((Path(__file__).resolve().parents[1] / "data/schema/outcomes.schema.json").read_text())
        self.assertEqual([error for row in public for error in observatory.validate_record(row, schema)], [])

    def test_public_rows_normalize_environments_stored_before_normalization_existed(self) -> None:
        write(self.receipts / "a.jsonl", [receipt(1, "outcome.started"), receipt(2, "outcome.started", outcome_id="oc-2")])
        outcomes.ingest_receipt_roots(self.store, self.config, NOW)
        with self.store:
            self.store.execute("UPDATE outcome_events SET environment='Personal' WHERE outcome_id='oc-1'")
            self.store.execute("UPDATE outcome_events SET environment='Staging' WHERE outcome_id='oc-2'")
        public, _local = outcomes.public_rows(self.store)
        self.assertEqual([row["environment"] for row in public], ["personal", "personal"])  # no store rewrite needed
        schema = json.loads((Path(__file__).resolve().parents[1] / "data/schema/outcomes.schema.json").read_text())
        self.assertEqual([error for row in public for error in observatory.validate_record(row, schema)], [])

    def test_optional_request_evidence_is_typed_and_bounded_and_never_rejects_a_legacy_receipt(self) -> None:
        """AT02: optional evidence for later features keeps only documented enums, digests and bounded identifiers."""
        good = {"parent_outcome_id": "oc-parent", "child_kind": "delegated", "request_origin": "scheduled-promotion", "channel": "dictation",
                "intervention_category": "manual-transfer", "stopped_interval_id": "interval-1", "result_version": "v.2",
                "observed_use": "not-used", "benefit": "not-stated", "upstream_outcome_id": "oc-research", "upstream_result_version": "r-7",
                "use_id": "use:1", "effect_id": "eff-1", "effect_kind": "push", "destination_digest": "d" * 64}
        bad = {"parent_outcome_id": "has spaces", "child_kind": "clone", "request_origin": "human", "channel": "Voice",
               "intervention_category": "correction because it was wrong", "stopped_interval_id": "x" * 200, "result_version": ["v1"],
               "observed_use": {"used": True}, "benefit": 5, "upstream_outcome_id": "", "upstream_result_version": None,
               "use_id": "not an id!", "effect_id": "eff 1", "effect_kind": {"k": "v"}, "destination_digest": "D" * 64,
               "workflow_kind": "Implementation work", "free_text": "PRIVATE_PROSE"}
        write(self.receipts / "a.jsonl", [receipt(1, "outcome.started", "oc-good", **good), receipt(2, "publication.result", "oc-bad", status="succeeded", **bad),
                                          receipt(3, "outcome.started", "oc-legacy")])
        result = outcomes.ingest_receipt_roots(self.store, self.config, NOW)[0]
        self.assertEqual((result["status"], result["ingested"], result["rejected"]), ("ok", 3, 0))
        stored = {r[0]: json.loads(r[1]) for r in self.store.execute("SELECT outcome_id, record_json FROM outcome_events")}
        self.assertEqual({key: stored["oc-good"][key] for key in good}, good)
        # Every invalid optional value is dropped (unknown); a free-text workflow_kind leaves only its content-free marker.
        self.assertEqual(set(bad) & set(stored["oc-bad"]), set())
        self.assertEqual(stored["oc-bad"]["status"], "succeeded")
        self.assertEqual(stored["oc-bad"]["workflow_kind_status"], "invalid")
        self.assertNotIn("Implementation work", json.dumps(stored))
        self.assertNotIn("PRIVATE_PROSE", json.dumps(stored))
        self.assertTrue(set(outcomes.EVIDENCE_FIELDS) <= set(outcomes.ENRICHMENT_FIELDS))
        public, _local = outcomes.public_rows(self.store)
        text = json.dumps(public)
        for private in ("oc-parent", "interval-1", "oc-research", "use:1", "eff-1", "d" * 64, "scheduled-promotion", "dictation"):
            self.assertNotIn(private, text)
        schema = json.loads((Path(__file__).resolve().parents[1] / "data/schema/outcomes.schema.json").read_text())
        self.assertEqual([error for row in public for error in observatory.validate_record(row, schema)], [])

    def test_a_reader_treats_a_stored_value_from_before_validation_as_absent(self) -> None:
        for key, value, kept in (("effect_id", "eff 1", None), ("destination_digest", "not-hex", None), ("child_kind", "fork", "fork"),
                                 ("repair_of", {"x": 1}, None), ("parent_intent_id", "intent-1", "intent-1"), ("workflow_kind", "research", "research"),
                                 ("workflow_kind", "Research Notes", None), ("workflow_kind", "a" * 65, None)):
            with self.subTest(key=key):
                self.assertEqual(outcomes.evidence_value(key, value), kept)

    def test_an_event_id_collision_across_producers_keeps_the_first_and_is_named(self) -> None:
        other = self.root / "other"
        self.config["observatory"]["receipt_roots"].append({"root_id": "other_root", "producer": "other-agent", "environment": "personal", "path": str(other)})
        first = receipt(1, "outcome.started", "oc-first")
        write(self.receipts / "a.jsonl", [first])
        write(other / "a.jsonl", [{**first, "producer": "other-agent"}])
        results = {row["root_id"]: row for row in outcomes.ingest_receipt_roots(self.store, self.config, NOW)}
        self.assertEqual(results["other_root"]["rejections"], {"event_id_conflict": 1})
        self.assertEqual([tuple(r) for r in self.store.execute("SELECT producer FROM outcome_events")], [("obsidian-agent",)])
        conflict = [tuple(r) for r in self.store.execute("SELECT event_id, root_id, producer, reason FROM outcome_event_conflicts")]
        self.assertEqual(conflict, [(first["event_id"], "other_root", "other-agent", "incompatible_evidence")])
        again = {row["root_id"]: row for row in outcomes.ingest_receipt_roots(self.store, self.config, NOW + dt.timedelta(minutes=1))}
        self.assertEqual(again["other_root"]["rejected"], 0)


class WorkflowKindReceiptTests(unittest.TestCase):
    """AT03: optional workflow_kind is a bounded machine identifier from the producer's workflow.id."""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.store = observatory.connect_store(self.root / "state" / "observatory.sqlite3")
        self.receipts = self.root / "receipts"
        self.config = {"observatory": {"receipt_roots": [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(self.receipts)}]}}

    def tearDown(self) -> None:
        self.store.close()
        self.temporary.cleanup()

    def stored(self) -> dict[str, dict]:
        return {r[0]: json.loads(r[1]) for r in self.store.execute("SELECT outcome_id, record_json FROM outcome_events")}

    def test_a_valid_workflow_kind_survives_normalization(self) -> None:
        write(self.receipts / "a.jsonl", [receipt(1, "outcome.started", "oc-new", workflow_kind="workflow.research", workflow_identity="def-research-v3")])
        result = outcomes.ingest_receipt_roots(self.store, self.config, NOW)[0]
        self.assertEqual((result["ingested"], result["rejected"]), (1, 0))
        record = self.stored()["oc-new"]
        self.assertEqual(record.get("workflow_kind"), "workflow.research")
        self.assertEqual(record.get("workflow_identity"), "def-research-v3")  # the definition stays a separate value

    def test_old_mixed_and_new_receipts_stay_usable_and_bad_kinds_are_dropped_unechoed(self) -> None:
        bad = {"free-text": "Fix the login bug PRIVATE_PROSE", "oversized": "workflow." + "y" * 70, "upper": "Workflow.Research",
               "list": ["research"], "map": {"id": "research"}, "number": 7, "empty": "", "trailing": "workflow.", "spaced": "workflow research"}
        rows = [receipt(1, "outcome.started", "oc-legacy"), receipt(2, "outcome.started", "oc-new", workflow_kind="implementation")]
        rows += [receipt(10 + index, "outcome.started", f"oc-{name}", workflow_kind=value) for index, (name, value) in enumerate(bad.items())]
        write(self.receipts / "mixed.jsonl", rows)
        result = outcomes.ingest_receipt_roots(self.store, self.config, NOW)[0]
        self.assertEqual((result["status"], result["ingested"], result["rejected"]), ("ok", len(rows), 0))
        stored = self.stored()
        self.assertNotIn("workflow_kind", stored["oc-legacy"])
        self.assertNotIn("workflow_kind_status", stored["oc-legacy"])  # absence is not_declared, never invalid
        self.assertEqual(stored["oc-new"]["workflow_kind"], "implementation")
        for name in bad:
            with self.subTest(case=name):
                self.assertNotIn("workflow_kind", stored[f"oc-{name}"])
                self.assertEqual(stored[f"oc-{name}"]["workflow_kind_status"], "invalid")
        text = json.dumps(stored) + str(self.store.execute("SELECT detail_code FROM receipt_roots").fetchone()[0])
        for leaked in ("PRIVATE_PROSE", "y" * 70, "Workflow.Research", "workflow research"):
            self.assertNotIn(leaked, text)
        public, _local = outcomes.public_rows(self.store)
        self.assertNotIn("implementation", json.dumps([{k: v for k, v in row.items() if k != "outcome_kind"} for row in public]))

    def test_a_redelivery_adds_a_missing_kind_but_never_replaces_one(self) -> None:
        legacy = receipt(1, "outcome.started", "oc-1")
        write(self.receipts / "a.jsonl", [legacy])
        outcomes.ingest_receipt_roots(self.store, self.config, NOW)
        write(self.receipts / "b.jsonl", [{**legacy, "workflow_kind": "workflow.research"}])
        result = outcomes.ingest_receipt_roots(self.store, self.config, NOW + dt.timedelta(minutes=1))[0]
        self.assertEqual((result["ingested"], result["rejected"]), (0, 0))
        self.assertEqual(self.stored()["oc-1"]["workflow_kind"], "workflow.research")
        write(self.receipts / "c.jsonl", [{**legacy, "workflow_kind": "implementation"}])
        result = outcomes.ingest_receipt_roots(self.store, self.config, NOW + dt.timedelta(minutes=2))[0]
        self.assertEqual(result["rejections"], {"event_id_conflict": 1})
        self.assertEqual(self.stored()["oc-1"]["workflow_kind"], "workflow.research")

    def test_the_family_mapping_is_versioned_and_never_guesses(self) -> None:
        self.assertEqual(outcomes.WORKFLOW_FAMILY_MAPPING_VERSION, 1)
        self.assertEqual(outcomes.WORKFLOW_FAMILIES, ("research", "implementation", "writing", "planning", "administration", "other_known", "unknown"))
        self.assertTrue(set(outcomes.WORKFLOW_FAMILY_MAPPING.values()) <= set(outcomes.WORKFLOW_FAMILIES) - {"unknown"})
        self.assertTrue(all(outcomes.workflow_kind_valid(kind) for kind in outcomes.WORKFLOW_FAMILY_MAPPING))
        for kind, expected in (("workflow.research", ("research", None)), ("implementation-oa", ("implementation", None)),
                               ("workflow.batch", ("other_known", None)), ("workflow.brand-new", ("unknown", "unmapped_kind")),
                               ("research notes", ("unknown", "declared_invalid")), (None, ("unknown", "not_declared")),
                               ("a" * 65, ("unknown", "declared_invalid"))):
            with self.subTest(kind=str(kind)[:20]):
                self.assertEqual(outcomes.workflow_family(kind), expected)


class ConsumerBoundaryTests(unittest.TestCase):
    def test_consumer_view_reports_publication_and_collection_health_additively(self) -> None:
        import consumer

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = root / "state"
            store = observatory.connect_store(state / "observatory.sqlite3")
            try:
                with store:
                    store.execute("INSERT INTO runs(started_at,finished_at,mode,status,detail_code,semantic_digest) VALUES(?,?,?,?,?,?)", ("2026-09-09T02:00:00+00:00", "2026-09-09T02:01:00+00:00", "incremental", "success", "ok", "gen-1"))
                    store.execute("INSERT INTO runs(started_at,finished_at,mode,status,detail_code,semantic_digest) VALUES(?,?,?,?,?,?)", ("2026-09-09T03:30:00+00:00", "2026-09-09T03:31:00+00:00", "incremental", "failure", "outputs_failed:schema_validation_outcomes_enum:environment", "gen-2"))
                    store.execute("INSERT INTO runs(started_at,mode,status,detail_code) VALUES(?,?,?,?)", ("2026-09-09T04:00:00+00:00", "incremental", "collected", "outputs_pending"))
            finally:
                store.close()
            (root / "projects.json").write_text(json.dumps({"schema_version": 1, "projects": []}))
            now = dt.datetime(2026, 9, 9, 4, 30, tzinfo=UTC)
            without_record = consumer.consumer_view(root, state, {}, now=now)
            (state / "publish-status.json").write_text(json.dumps({"schema_version": 2, "status": "failure", "reason": "collect_failed", "last_attempt_at": "2026-09-09T04:08:56+00:00", "last_success_at": "2026-09-08T08:18:46+00:00"}))
            view = consumer.consumer_view(root, state, {}, now=now)
            no_store = consumer.consumer_view(root, root / "missing-state", {}, now=now)
            serialized = json.dumps(view)
            self.assertNotIn(str(state), serialized)
        baseline_keys = {"contract", "producer", "generated_at", "scope", "status", "generation", "projects", "sessions", "capacity", "coverage", "attention", "units"}
        self.assertTrue(baseline_keys <= set(view))
        self.assertEqual(view["generation"]["run_id"], 1)  # a failed or unfinished run never becomes the generation
        self.assertEqual(view["status"], "stale")
        self.assertEqual(view["collection"], {"status": "failure", "last_error": "outputs_failed:schema_validation_outcomes_enum:environment", "observed_at": "2026-09-09T03:31:00Z"})
        publication = dict(view["publication"])
        detail = publication.pop("detail")
        self.assertEqual(publication, {"status": "failure", "last_success_at": "2026-09-08T08:18:46Z", "last_attempt_at": "2026-09-09T04:08:56Z", "reason": "collect_failed", "stage": None, "detail_code": None})
        self.assertIn("collect_failed", detail)
        self.assertEqual(without_record["publication"]["status"], "unknown")
        self.assertIsNone(without_record["publication"]["reason"])
        self.assertIsNone(without_record["publication"]["last_success_at"])
        self.assertIsInstance(without_record["publication"]["detail"], str)
        self.assertEqual(no_store["status"], "not-configured")
        self.assertEqual(no_store["collection"], {"status": "unknown", "last_error": None, "observed_at": None})
        self.assertEqual(no_store["publication"]["status"], "unknown")

    def test_consumer_publication_names_stopped_stage_separately_from_collection(self) -> None:
        import consumer

        with tempfile.TemporaryDirectory() as temporary:
            state = Path(temporary)
            (state / "publish-status.json").write_text(json.dumps({"schema_version": 2, "status": "blocked", "reason": "collect_commit_failed", "stage": "commit", "detail": "repository_integrity:head_object_unreadable", "last_attempt_at": "2026-10-20T17:07:35+00:00", "last_success_at": "2026-10-17T01:07:07+00:00"}))
            publication = consumer.publication_view(state)
            (state / "publish-status.json").write_text(json.dumps({"status": "failure", "reason": "x", "stage": "elsewhere", "detail": "/private/path"}))
            unsafe = consumer.publication_view(state)
        self.assertEqual(publication["status"], "blocked")
        self.assertEqual(publication["stage"], "commit")
        self.assertEqual(publication["detail_code"], "repository_integrity:head_object_unreadable")
        self.assertEqual(publication["last_success_at"], "2026-10-17T01:07:07Z")
        self.assertIn("at commit stage: repository_integrity:head_object_unreadable", publication["detail"])
        self.assertLessEqual(len(publication["detail"]), 300)
        self.assertIsNone(unsafe["stage"])
        self.assertIsNone(unsafe["detail_code"])
        self.assertNotIn("/private/path", json.dumps(unsafe))

    def test_consumer_view_reports_generation_capacity_coverage_and_sessions_from_one_store(self) -> None:
        import consumer

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = root / "state"
            store = observatory.connect_store(state / "observatory.sqlite3")
            try:
                with store:
                    store.execute("INSERT INTO runs(started_at,finished_at,mode,status,semantic_digest) VALUES(?,?,?,?,?)", ("2026-09-09T00:00:00+00:00", "2026-09-09T00:01:00+00:00", "incremental", "success", "abc123"))
                    store.execute("INSERT INTO source_roots(root_id,vendor,host_os,root_path,status,last_success_at) VALUES(?,?,?,?,?,?)", ("wsl_codex", "openai", "wsl", "/private/root", "ok", "2026-09-09T00:00:30+00:00"))
                    store.execute("INSERT INTO projects VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", ("obsidian-agent", "proj-code", "obsidian-agent", "governed", "real", "/private/path", 1, "2026-09-01T00:00:00+00:00", "2026-09-09T00:00:00+00:00", None, None, None, None, 2, 1000, 1.5, 10))
                    store.execute("INSERT INTO sessions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)", (observatory.session_key("openai", "s1"), "s1", "sess-0000000000000001", "openai", "wsl", "obsidian-agent", "proj-code", "obsidian-agent", "governed", "/private/cwd", "/private/cwd", "2026-09-09T00:00:00+00:00", "2026-09-09T00:00:40+00:00", "correlated", "registry", json.dumps(["gpt-6-astra"]), json.dumps({"input_tokens": 700, "cached_input_tokens": 0, "cache_write_5m_tokens": 0, "cache_write_1h_tokens": 0, "cache_read_tokens": 0, "cache_write_tokens": 0, "output_tokens": 300, "reasoning_output_tokens": 0}), 1.5, 10, 1, None, "2026-09-09T00:01:00+00:00"))
            finally:
                store.close()
            (state / "claude-usage.json").write_text(json.dumps({"observed_at": "2026-09-09T00:00:00+00:00", "quota_windows": [{"window": "five_hour", "used_percent": 31.0, "remaining_percent": 69.0, "resets_at": "2026-09-09T02:00:00+00:00"}]}))
            (root / "projects.json").write_text(json.dumps({"schema_version": 1, "projects": [{"project_id": "obsidian-agent", "public_label": "obsidian-agent"}]}))
            sessions = [["openai", "s1"]] * consumer.MAX_SESSIONS + [["openai", "missing"]]
            view = consumer.consumer_view(root, state, {"days": 7, "sessions": sessions}, now=dt.datetime(2026, 9, 9, 0, 30, tzinfo=UTC))
        self.assertEqual(view["contract"], "telemetry-consumer-v1")
        self.assertEqual(view["status"], "current")
        self.assertEqual(view["generation"]["digest"], "abc123")
        self.assertEqual(view["projects"][0]["window"]["tokens"], 1000)
        self.assertEqual([s["status"] for s in view["sessions"]], ["observed", "not-observed"])
        self.assertEqual(view["sessions"][0]["attribution"], "exact")
        windows = {w["account"]: w for w in view["capacity"]}
        self.assertEqual(windows["claude-code"]["used_percent"], 31.0)
        self.assertEqual(windows["codex"]["status"], "unavailable")
        self.assertEqual(windows["cursor"]["status"], "not-configured")
        self.assertEqual({m["source"] for m in view["coverage"]["missing"]}, {"cursor", "work-host"})
        serialized = json.dumps(view)
        self.assertNotIn("/private", serialized)

    def test_consumer_view_names_the_models_the_price_table_prices_per_vendor_additively(self) -> None:
        import consumer

        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            state = root / "state"
            observatory.connect_store(state / "observatory.sqlite3").close()
            (root / "projects.json").write_text(json.dumps({"schema_version": 1, "projects": []}))
            (root / "prices.json").write_text(json.dumps({"verified_at": "2026-08-20", "models": {"a": {"vendor": "openai", "input": 1.25, "output": 10.0}, "b": {"vendor": "anthropic", "input": 3.0}, "note": "not a row"}}))
            full = consumer.consumer_view(root, state, {}, now=NOW)
            no_store = consumer.consumer_view(root, root / "missing-state", {}, now=NOW)
            (root / "prices.json").write_text("{ not json")
            invalid = consumer.consumer_view(root, root / "missing-state", {}, now=NOW)
            (root / "prices.json").unlink()
            missing = consumer.consumer_view(root, root / "missing-state", {}, now=NOW)
        expected = {"status": "current", "verified_at": "2026-08-20", "models": {"a": "openai", "b": "anthropic"}}
        self.assertEqual(full["pricing"], expected)
        self.assertEqual(no_store["pricing"], expected)
        self.assertEqual(full["contract"], "telemetry-consumer-v1")
        self.assertNotIn("1.25", json.dumps(full["pricing"]))  # membership only: no price leaves Telemetry
        self.assertEqual(invalid["pricing"], {"status": "unavailable", "models": {}})
        self.assertEqual(missing["pricing"], {"status": "unavailable", "models": {}})


if __name__ == "__main__":
    unittest.main()
