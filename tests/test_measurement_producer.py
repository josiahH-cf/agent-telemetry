"""DS15 Telemetry producer: pricing coverage, lineage, trusted intent, history, weekly account, freshness."""
from __future__ import annotations

import datetime as dt
import hashlib
import json
import statistics
import subprocess
import tempfile
import unittest
from collections import Counter
from pathlib import Path
from unittest import mock
from zoneinfo import ZoneInfo

import consumer
import economics
import execution_timing
import metric_catalog
import observatory
import outcome_quality
import outcomes
import signals
import stability
import usage
from tests.test_economics import snapshot as economics_snapshot

UTC = dt.timezone.utc
PROJECT_ROOT = Path(__file__).resolve().parents[1]
PRICES = usage.load_prices(PROJECT_ROOT / "prices.json")
NOW = dt.datetime(2026, 10, 1, 12, tzinfo=UTC)


def receipt(seq: int, kind: str, outcome_id: str, **extra) -> dict:
    record = {
        "interface": "outcome-receipts-v1", "producer": "obsidian-agent",
        "event_id": hashlib.sha256(f"{seq}:{kind}:{outcome_id}".encode()).hexdigest()[:32],
        "ledger_seq": seq, "kind": kind, "at": f"2026-09-25T{seq // 60:02d}:{seq % 60:02d}:00Z",
        "outcome_id": outcome_id, "project_id": "project_private-name", "outcome_kind": "direct",
        "evidence_digest": hashlib.sha256(f"evidence-{seq}-{outcome_id}".encode()).hexdigest(),
        "linkage": "exact", "vendor": "openai", "client": "Codex", "host_os": "wsl", "environment": "personal",
        "native_session_id": None,
    }
    record.update(extra)
    return record


def write(path: Path, rows: list[dict], *, extra_lines: str = "") -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("".join(json.dumps(r, sort_keys=True) + "\n" for r in rows) + extra_lines, encoding="utf-8")


class StoreCase(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.store = observatory.connect_store(self.root / "state" / "observatory.sqlite3")
        self.receipts = self.root / "receipts"
        self.config = {"observatory": {"receipt_roots": [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(self.receipts)}]}}

    def tearDown(self) -> None:
        self.store.close()
        self.temporary.cleanup()

    def ingest(self) -> list[dict]:
        return outcomes.ingest_receipt_roots(self.store, self.config, NOW)

    def session(self, sid: str, tokens: int, cost: float = 0.0, unpriced: int = 0) -> None:
        classes = {key: 0 for key in observatory.TOKEN_COLUMNS}
        classes["input_tokens"] = tokens
        self.store.execute(
            "INSERT INTO sessions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (observatory.session_key("openai", sid), sid, f"pub-{sid}", "openai", "wsl", "proj", "proj", None, "registered", None, None,
             "2026-09-25T00:00:00Z", "2026-09-25T01:00:00Z", "correlated", "registered", "[]", json.dumps(classes), cost, unpriced, 1, None, "2026-09-25T02:00:00Z"),
        )
        self.store.commit()


class PricingCoverageTests(unittest.TestCase):
    def price(self, vendor: str, model: str, **tokens: int) -> dict:
        return usage.price_tokens(vendor, model, tokens, PRICES)

    def test_official_exact_rows_for_observed_models(self) -> None:
        rows = PRICES["models"]
        self.assertEqual({k: rows["claude-fable-5-1"][k] for k in ("input", "cache_write", "cache_write_1h", "cache_read", "output")},
                         {"input": 10.0, "cache_write": 12.5, "cache_write_1h": 20.0, "cache_read": 0.25, "output": 50.0})
        self.assertEqual({k: rows["claude-opus-5-5"][k] for k in ("input", "cache_write", "cache_write_1h", "cache_read", "output")},
                         {"input": 4.0, "cache_write": 5.0, "cache_write_1h": 8.0, "cache_read": 0.2, "output": 20.0})
        # Retrieved 2026-11-29 from the official card: Fable 5.2 hits are 0.025x input, Sonnet 5.5 hits 0.05x.
        for model, rates in {"claude-fable-5-2": (8.0, 10.0, 16.0, 0.2, 40.0), "claude-sonnet-5-5": (2.0, 2.5, 4.0, 0.1, 10.0)}.items():
            with self.subTest(model=model):
                self.assertEqual(tuple(rows[model][k] for k in ("input", "cache_write", "cache_write_1h", "cache_read", "output")), rates)
                self.assertEqual((rows[model]["vendor"], rows[model]["retrieved_at"]), ("anthropic", "2026-11-29"))
        # Retrieved 2026-12-28: Opus 5.6 and Sonnet 5.6 stand on the card with the rates of the model before them.
        for model, rates in {"claude-opus-5-6": (4.0, 5.0, 8.0, 0.2, 20.0), "claude-sonnet-5-6": (2.0, 2.5, 4.0, 0.1, 10.0)}.items():
            with self.subTest(model=model):
                self.assertEqual(tuple(rows[model][k] for k in ("input", "cache_write", "cache_write_1h", "cache_read", "output")), rates)
                self.assertEqual((rows[model]["vendor"], rows[model]["retrieved_at"]), ("anthropic", "2026-12-28"))
        official_openai = {  # short context input, cached input, output; long context input, cached, output
            "gpt-6-astra": (10.0, 1.0, 50.0, 20.0, 2.0, 75.0), "gpt-6.1-sol": (2.0, 0.1, 10.0, 4.0, 0.2, 15.0),
            "gpt-6-sol": (2.0, 0.2, 10.0, 4.0, 0.4, 15.0), "gpt-6-luna": (0.1, 0.01, 0.5, 0.2, 0.02, 0.75),
            "gpt-5.6-sol": (4.0, 0.4, 20.0, 8.0, 0.8, 30.0),
            "gpt-6.2-astra": (8.0, 0.4, 40.0, 16.0, 0.8, 60.0), "gpt-6.2-sol": (2.0, 0.1, 10.0, 4.0, 0.2, 15.0),
            "gpt-6.1-terra": (1.0, 0.05, 5.0, 2.0, 0.1, 7.5), "gpt-6.3-astra": (8.0, 0.4, 40.0, 16.0, 0.8, 60.0),
        }
        retrieved = {"gpt-6.2-astra": "2026-11-29", "gpt-6.2-sol": "2026-11-29", "gpt-6.1-terra": "2026-11-29", "gpt-6.3-astra": "2026-12-28"}
        for model, (i, c, o, li, lc, lo) in official_openai.items():
            row = rows[model]
            with self.subTest(model=model):
                self.assertEqual((row["input"], row["cache_read"], row["output"]), (i, c, o))
                self.assertEqual(row["long_context_threshold"], 272000)
                self.assertAlmostEqual(row["input"] * row["long_context_input_multiplier"], li)
                self.assertAlmostEqual(row["cache_read"] * row["long_context_input_multiplier"], lc)
                self.assertAlmostEqual(row["output"] * row["long_context_output_multiplier"], lo)
                self.assertEqual(row["retrieved_at"], retrieved.get(model, "2026-10-20"))
                self.assertTrue(row["source"].startswith("https://developers.openai.com/"))
                self.assertIsNone(row["cache_write"])  # distinct 30m/12h write rates; records report no duration
        self.assertEqual(PRICES["verified_at"], "2026-12-28")

    def test_unknown_neighbours_and_unratified_models_stay_unpriced(self) -> None:
        for vendor, model in (("openai", "codex-auto-review"), ("openai", "gpt-5.3-codex-spark"), ("openai", "unknown"),
                              ("openai", "gpt-6.1-sol-mini"), ("anthropic", "claude-haiku-5-5"), ("anthropic", "claude-opus-5-5-fast"),
                              ("anthropic", "unknown")):
            with self.subTest(model=model):
                result = self.price(vendor, model, input_tokens=1000, output_tokens=10)
                self.assertEqual(result["usd"], 0.0)
                self.assertEqual(result["unpriced_tokens"], 1010)
        self.assertEqual(set(PRICES["unpriced_models"]), {"codex-auto-review", "gpt-5.3-codex-spark", "claude-haiku-5-5", "unknown"})
        # Haiku 5.5 rates depend on each request's prompt length; aggregate pricing cannot apply that tier.
        self.assertEqual(PRICES["unpriced_models"]["claude-haiku-5-5"]["reason"], "per_request_prompt_length_tier_not_applied_by_aggregate_pricing")
        # "unknown" is the collector's placeholder when a usage record carries no valid model id; no rate card prices it.
        self.assertEqual((usage.safe_identifier(None), usage.safe_identifier("<synthetic>")), ("unknown", "unknown"))
        self.assertEqual(PRICES["unpriced_models"]["unknown"]["reason"], "no_valid_model_id_in_usage_record")
        # MC-R07: every model on the 2026-12-01 list of observed models without a price row carries that day's check.
        for model in ("claude-haiku-5-5", "unknown"):
            with self.subTest(listed=model):
                entry = PRICES["unpriced_models"][model]
                self.assertEqual(set(entry), {"vendor", "reason", "source", "retrieved_at"})
                self.assertEqual((entry["vendor"], entry["retrieved_at"]), ("anthropic", "2026-12-01"))
                self.assertEqual(entry["source"], "https://platform.claude.com/docs/en/about-claude/pricing")
        self.assertTrue(all(model not in PRICES["models"] for model in PRICES["unpriced_models"]))

    def test_subset_semantics_and_unreported_cache_write_duration(self) -> None:
        # OpenAI cached input is a subset of input; reasoning is a subset of output and never added again.
        result = self.price("openai", "gpt-6.1-sol", input_tokens=200_000, cached_input_tokens=180_000, output_tokens=10_000, reasoning_output_tokens=9_000)
        self.assertAlmostEqual(result["usd"], (20_000 * 2.0 + 180_000 * 0.1 + 10_000 * 10.0) / 1_000_000)
        self.assertEqual(result["unpriced_tokens"], 0)
        # The card lists distinct 30m/12h write rates; records do not report duration, so those tokens stay unpriced.
        written = self.price("openai", "gpt-6-astra", input_tokens=1000, cache_write_tokens=400, output_tokens=0)
        self.assertEqual(written["unpriced_tokens"], 400)
        self.assertAlmostEqual(written["usd"], 600 * 10.0 / 1_000_000)
        # Anthropic classes are disjoint; Fable 5.1 cache hits are 0.025x input.
        anthropic = self.price("anthropic", "claude-fable-5-1", input_tokens=1_000_000, cache_read_tokens=1_000_000, cache_write_1h_tokens=1_000_000, output_tokens=1_000_000)
        self.assertAlmostEqual(anthropic["usd"], 10.0 + 0.25 + 20.0 + 50.0)

    def test_long_context_applies_per_turn_only_above_threshold(self) -> None:
        turns = [{"input_tokens": 300_000, "cached_input_tokens": 0, "output_tokens": 1000}, {"input_tokens": 1000, "cached_input_tokens": 0, "output_tokens": 1000}]
        result = usage.price_tokens("openai", "gpt-6.1-sol", {"input_tokens": 301_000, "output_tokens": 2000}, PRICES, turns)
        self.assertAlmostEqual(result["usd"], (300_000 * 4.0 + 1000 * 15.0 + 1000 * 2.0 + 1000 * 10.0) / 1_000_000)

    def test_superseded_rates_are_history_not_pricing_and_consumer_exposes_reasons(self) -> None:
        superseded = {row["model"]: row for row in PRICES["superseded"]}
        self.assertEqual(superseded["gpt-5.6-sol"]["previous"]["output"], 30.0)
        self.assertEqual(superseded["gpt-5.6-sol"]["previous"]["verified_at"], "2026-08-20")
        current = self.price("openai", "gpt-5.6-sol", input_tokens=250_000, output_tokens=0)
        self.assertAlmostEqual(current["usd"], 1.0)
        view = consumer.pricing_view(PROJECT_ROOT)
        self.assertEqual(view["unpriced_models"], {"codex-auto-review": "no_exact_row_on_official_rate_card", "gpt-5.3-codex-spark": "no_exact_row_on_official_rate_card",
                                                   "claude-haiku-5-5": "per_request_prompt_length_tier_not_applied_by_aggregate_pricing",
                                                   "unknown": "no_valid_model_id_in_usage_record"})
        self.assertIn({"model": "gpt-5.6-sol", "superseded_on": "2026-10-20", "reason": "official_standard_rate_changed_effective_date_unpublished"}, view["superseded"])
        self.assertEqual(view["basis"], "standard_api_list_price_equivalent")
        self.assertNotIn("30.0", json.dumps(view))

    def test_vendor_mismatch_never_borrows_a_row(self) -> None:
        self.assertEqual(self.price("anthropic", "gpt-6-astra", input_tokens=10)["unpriced_tokens"], 10)


class LineageTests(StoreCase):
    def lineage_rows(self) -> list[dict]:
        return [
            receipt(1, "outcome.started", "oc-feature", feature_id="ds03-telemetry-recovery", milestone_outcome_id="oc-milestone", attempt_id="att-1",
                    scope_revision="a" * 64, supersedes_outcome_id="oc-older", research_outcome_id="oc-research", actor_origin="coordinator", parent_intent_id="intent-1"),
            receipt(2, "outcome.disposition", "oc-feature", disposition="satisfied", feature_id="bad id with spaces", milestone_outcome_id="oc-milestone",
                    scope_revision="not-hex", actor_origin="operator"),
        ]

    def test_lineage_survives_restricted_allowlist_and_stays_private(self) -> None:
        write(self.receipts / "a.jsonl", self.lineage_rows())
        result = self.ingest()
        self.assertEqual((result[0]["ingested"], result[0]["rejected"]), (2, 0))
        stored = [json.loads(r[0]) for r in self.store.execute("SELECT record_json FROM outcome_events ORDER BY ledger_seq")]
        self.assertEqual(stored[0]["feature_id"], "ds03-telemetry-recovery")
        self.assertEqual(stored[0]["milestone_outcome_id"], "oc-milestone")
        self.assertEqual(stored[0]["scope_revision"], "a" * 64)
        self.assertEqual((stored[0]["actor_origin"], stored[0]["parent_intent_id"]), ("coordinator", "intent-1"))
        # Malformed optional lineage is dropped (unknown); the receipt itself is still accepted.
        self.assertNotIn("feature_id", stored[1])
        self.assertNotIn("scope_revision", stored[1])
        self.assertNotIn("actor_origin", stored[1])
        public, _local = outcomes.public_rows(self.store)
        text = json.dumps(public)
        for private in ("ds03-telemetry-recovery", "oc-milestone", "intent-1", "att-1", "oc-research"):
            self.assertNotIn(private, text)

    def test_one_time_backfill_adds_lineage_discarded_by_an_earlier_adapter(self) -> None:
        write(self.receipts / "a.jsonl", self.lineage_rows(), extra_lines="not json\n")
        with mock.patch.object(outcomes, "LINEAGE_FIELDS", ()), mock.patch.object(outcomes, "LINEAGE_IDENTIFIERS", ()):
            first = self.ingest()
        self.assertEqual((first[0]["ingested"], first[0]["rejected"]), (2, 1))
        # An installation upgraded from the earlier adapter has no backfill marker.
        self.store.execute("DELETE FROM meta WHERE key LIKE 'receipt_lineage_v1:%'")
        self.store.commit()
        stored = json.loads(self.store.execute("SELECT record_json FROM outcome_events WHERE ledger_seq=1").fetchone()[0])
        self.assertNotIn("feature_id", stored)
        before = {r[0]: r[1] for r in self.store.execute("SELECT event_id, ingested_at FROM outcome_events")}
        second = self.ingest()
        self.assertEqual((second[0]["ingested"], second[0]["rejected"]), (0, 0))
        stored = json.loads(self.store.execute("SELECT record_json FROM outcome_events WHERE ledger_seq=1").fetchone()[0])
        self.assertEqual((stored["feature_id"], stored["milestone_outcome_id"], stored["attempt_id"]), ("ds03-telemetry-recovery", "oc-milestone", "att-1"))
        self.assertEqual({r[0]: r[1] for r in self.store.execute("SELECT event_id, ingested_at FROM outcome_events")}, before)
        self.assertEqual(self.store.execute("SELECT events_rejected FROM receipt_roots").fetchone()[0], 1)
        self.assertEqual(self.store.execute("SELECT count(*) FROM outcome_events").fetchone()[0], 2)
        # The marker makes the re-read happen once; later runs continue from the cursor.
        with mock.patch.object(outcomes, "_merge_lineage") as merge:
            self.ingest()
        merge.assert_not_called()

    def test_backfill_never_replaces_a_stored_lineage_value(self) -> None:
        write(self.receipts / "a.jsonl", self.lineage_rows()[:1])
        self.ingest()
        row = self.lineage_rows()[0]
        outcomes._merge_lineage(self.store, row["event_id"], {**row, "feature_id": "other-feature", "actor_origin": "human-authenticated"})
        stored = json.loads(self.store.execute("SELECT record_json FROM outcome_events").fetchone()[0])
        self.assertEqual((stored["feature_id"], stored["actor_origin"]), ("ds03-telemetry-recovery", "coordinator"))


class TrustedIntentTests(StoreCase):
    def rows(self) -> list[dict]:
        hi = lambda seq, oid, command, origin=None, **extra: receipt(seq, "human.intervention", oid, command_id=command, action="begin", measurement_version=2,
                                                                       **({"actor_origin": origin} if origin else {}), **extra)
        go = hi(2, "oc-parent", "cmd-go", "human-authenticated", parent_intent_id="intent-1")
        replay = {**go, "event_id": hashlib.sha256(b"replay").hexdigest()[:32], "ledger_seq": 3}
        return [
            receipt(1, "outcome.started", "oc-parent", measurement_version=2), go, replay,
            receipt(4, "outcome.started", "oc-child-b", measurement_version=2), hi(5, "oc-child-b", "cmd-admit-b", "coordinator", parent_intent_id="intent-1"),
            receipt(6, "outcome.started", "oc-child-c", measurement_version=2), hi(7, "oc-child-c", "cmd-admit-c", "coordinator", parent_intent_id="intent-1"),
            hi(8, "oc-child-c", "cmd-stop-c", "watcher", parent_intent_id="intent-1"), hi(9, "oc-child-c", "cmd-resume-c", "agent", parent_intent_id="intent-1"),
            receipt(10, "outcome.started", "oc-legacy", measurement_version=2), hi(11, "oc-legacy", "cmd-x"),
            receipt(12, "outcome.started", "oc-other", measurement_version=2, actor_origin="coordinator"),
            hi(13, "oc-other", "cmd-h2", "human-authenticated", parent_intent_id="intent-1"), hi(14, "oc-other", "cmd-h3", "human-authenticated"),
            hi(15, "oc-other", "cmd-conflict", "human-authenticated"), {**hi(16, "oc-other", "cmd-conflict", "agent"), "event_id": hashlib.sha256(b"conflict").hexdigest()[:32]},
        ]

    def test_only_trusted_human_origin_counts_and_each_parent_intent_once(self) -> None:
        write(self.receipts / "a.jsonl", self.rows())
        self.ingest()
        view = outcome_quality.quality_view(self.store)
        items = {i["outcome_id"]: i for i in view["outcomes"]}
        self.assertEqual(items["oc-parent"]["human_interventions"], 1)  # replayed command once
        self.assertEqual(items["oc-parent"]["authenticated_human_intents"], 1)
        self.assertEqual(items["oc-child-c"]["interventions_by_origin"], {"coordinator": 1, "watcher": 1, "agent": 1})
        self.assertEqual(items["oc-child-c"]["authenticated_human_intents"], 0)
        # No origin evidence: the command is recorded, but human intent stays unknown rather than assumed.
        self.assertEqual(items["oc-legacy"]["human_interventions"], 1)
        self.assertEqual(items["oc-legacy"]["interventions_by_origin"], {"unknown": 1})
        self.assertIsNone(items["oc-legacy"]["authenticated_human_intents"])
        self.assertEqual(items["oc-other"]["interventions_by_origin"], {"human-authenticated": 2, "unknown": 1})
        self.assertTrue(all("_human_intents" not in i for i in view["outcomes"]))
        group = view["groups"][0]
        # intent-1 spans parent and fan-out children and a later re-confirmation; cmd-h3 is a second intent.
        self.assertEqual(group["authenticated_human_intents"], 2)
        self.assertEqual(group["interventions_by_origin"], {"human-authenticated": 3, "coordinator": 2, "watcher": 1, "agent": 1, "unknown": 2})
        self.assertEqual(group["human_interventions"], 9)
        self.assertNotIn("intent-1", json.dumps(view))


class FeatureHistoryTests(StoreCase):
    def test_attempts_failures_acceptance_and_once_only_consumption(self) -> None:
        lineage = {"milestone_outcome_id": "oc-milestone"}
        a = dict(feature_id="feat-a", **lineage)
        b = dict(feature_id="feat-b", **lineage)
        rows = [
            receipt(1, "outcome.started", "oc-milestone", native_session_id="sm"),
            receipt(2, "outcome.started", "oc-fa", attempt_id="at-1", model="gpt-6.1-sol", effort="high", native_session_id="sa", **a),
            receipt(3, "check.result", "oc-fa", attempt_id="at-1", status="failed", **a),
            receipt(4, "human.intervention", "oc-fa", attempt_id="at-1", command_id="stop-1", action="stop", actor_origin="watcher", **a),
            receipt(5, "outcome.disposition", "oc-fa", attempt_id="at-1", disposition="stopped", **a),
            receipt(6, "outcome.started", "oc-fa", attempt_id="at-2", model="gpt-6-astra", effort="high", native_session_id="sab", repair_of="oc-fa", **a),
            receipt(7, "check.result", "oc-fa", attempt_id="at-2", status="passed", **a),
            receipt(8, "outcome.disposition", "oc-fa", attempt_id="at-2", disposition="satisfied", **a),
            receipt(9, "review.recorded", "oc-fa", attempt_id="at-2", verdict="accepted", acceptance_basis="human", **a),
            receipt(10, "outcome.started", "oc-fb", attempt_id="bt-1", native_session_id="sab", **b),
            receipt(11, "usage.observed", "oc-fb", attempt_id="bt-1", native_session_id="so", **b),
            receipt(12, "usage.observed", "oc-fb", attempt_id="bt-1", native_session_id="missing", **b),
            receipt(13, "check.result", "oc-fb", attempt_id="bt-1", status="passed", **b),
            receipt(14, "outcome.disposition", "oc-fb", attempt_id="bt-1", disposition="satisfied", **b),
            receipt(15, "outcome.started", "oc-outside", native_session_id="so"),
        ]
        write(self.receipts / "a.jsonl", rows)
        self.ingest()
        for sid, tokens, cost in (("sa", 100, 1.0), ("sab", 50, 0.5), ("so", 30, 0.3), ("sm", 7, 0.07)):
            self.session(sid, tokens, cost)
        view = outcome_quality.feature_history_view(self.store, {"feature_ids": ["feat-a", "feat-zzz", "../private/path"]})
        self.assertEqual(view["status"], "observed")
        self.assertEqual(view["requested"]["feature_ids"], ["feat-a", "feat-zzz"])
        self.assertEqual(view["not_observed"]["feature_ids"], ["feat-zzz"])
        milestone = view["milestones"][0]
        self.assertEqual(milestone["milestone_outcome_id"], "oc-milestone")
        features = {f["feature_id"]: f for f in milestone["features"]}
        attempts = features["feat-a"]["attempts"]
        self.assertEqual([x["attempt_id"] for x in attempts], ["at-1", "at-2"])
        self.assertEqual((attempts[0]["final_disposition"], attempts[0]["checks_failed"], attempts[0]["commands_by_action"]), ("stopped", 1, {"stop": 1}))
        self.assertEqual(attempts[1]["repairs_of"], ["oc-fa"])
        change = features["feat-a"]["attempt_changes"][0]
        self.assertEqual(change["changed_settings"], {"model": ["gpt-6.1-sol", "gpt-6-astra"]})
        self.assertFalse(change["like_for_like"])
        self.assertEqual(features["feat-a"]["result"]["acceptance"], "human-accepted")
        # Delivered with passing checks is still not human acceptance.
        self.assertEqual(features["feat-b"]["result"]["acceptance"], "not-reviewed")
        self.assertTrue(features["feat-b"]["result"]["delivered"])
        self.assertEqual(features["feat-a"]["usage"]["tokens"], 100)
        self.assertEqual((features["feat-b"]["usage"]["sessions_bound"], features["feat-b"]["usage"]["tokens"]), (1, None))
        usage_view = milestone["usage"]
        self.assertEqual(usage_view["shared_across_features"]["tokens"], 57)
        self.assertEqual(usage_view["milestone_tokens"], 157)
        self.assertEqual(usage_view["shared_outside_milestone"]["tokens"], 30)
        self.assertIsNone(usage_view["shared_outside_milestone"]["api_equivalent_cost_usd"])
        by_milestone = outcome_quality.feature_history_view(self.store, {"milestone_outcome_ids": ["oc-milestone"]})
        self.assertEqual(by_milestone["milestones"], view["milestones"])
        self.assertEqual(outcome_quality.feature_history_view(self.store, {})["status"], "not-requested")


class WeeklyAccountTests(StoreCase):
    def setUp(self) -> None:
        super().setUp()
        self.project = self.root / "project"
        self.project.mkdir()
        codes = ["proj-00000000", "proj-00000018", "proj-00000019"]
        (self.project / "projects.json").write_text(json.dumps({"projects": [{"project_id": c, "public_label": None} for c in codes]}))
        self.state = self.root / "state"
        for revision, (code, klass) in enumerate((("proj-00000019", "maintenance"), ("proj-00000018", "maintenance"), ("proj-00000000", "client")), 1):
            economics.append_record(self.project, self.state, {
                "kind": "context", "entry_id": f"class-{code}", "revision": 1, "project_id": code, "effective_at": "2026-09-01T00:00:00Z",
                "provenance": "operator classification", "status": "active", "goal": "PRIVATE_GOAL_SENTINEL", "investment_class": klass}, NOW)

    def test_revision_2_ignores_classes_and_keeps_measured_totals(self) -> None:
        # AT15: the operator's investment classes above are recorded but no longer group the account.
        write(self.receipts / "a.jsonl", TrustedIntentTests.rows(self))
        self.ingest()
        value = economics_snapshot()
        goal_outcome = value["metrics"]["economics"]["outcomes"][0]["performance"]
        goal_outcome.update(status="incomplete", reason="missing_boundary")
        account = economics.weekly_account(self.store, self.state, NOW, value)
        self.assertEqual((account["contract"], account["revision"]), ("weekly-attention-account-v1", 2))
        self.assertEqual(account["period"], {"from": "2026-09-24", "to": "2026-09-30", "closed_utc": True})
        self.assertEqual(account["total_tokens"], 20 * 70 + 9)  # the same project rows revision 1 summed by class
        for key in ("classes", "investment", "corrections"):
            self.assertIsNone(account[key], key)
        delivery_fields = ("goal_delivered", "goal_human_accepted", "maintenance_delivered", "maintenance_human_accepted")
        self.assertEqual(account["delivery"], dict.fromkeys(delivery_fields))
        self.assertEqual((account["performance"]["goal"], account["performance"]["maintenance"]), (None, None))
        self.assertEqual(account["performance"]["total"]["incomplete"], 1)
        self.assertEqual((account["rework"]["needs_changes"], account["rework"]["avoidable"]), (None, None))
        self.assertIsNotNone(account["rework"]["repairs"])
        self.assertEqual(account["interventions"]["authenticated_human_intents"], None)
        # Each command once by its declared sender: the replayed cmd-go once; cmd-x has no origin and cmd-conflict two, so both are unknown.
        self.assertEqual(account["interventions"]["by_origin"], {"agent": 1, "coordinator": 2, "human-authenticated": 3, "unknown": 2, "watcher": 1})
        self.assertEqual((account["effort"]["status"], account["effort"]["recorded_attention_seconds"]), ("retired", None))
        # Revision 1 led with rebalance-maintenance and classify-projects here; only the two evidence rules remain.
        kinds = [a["kind"] for a in [account["next_adjustment"], *account["other_adjustments"]]]
        self.assertEqual(kinds, ["pricing-coverage"])
        self.assertEqual(account["unavailable"], ["return_on_investment", "human_value"])
        retired = {entry["field"]: entry for entry in account["retired"]}
        self.assertEqual(set(retired), {"classes", "investment", *delivery_fields, "goal", "maintenance", "needs_changes", "avoidable",
                                        "recorded_attention_seconds", "authenticated_human_intents", "corrections"})
        self.assertEqual({(e["reason"], e["date"]) for e in retired.values()}, {("retired_manual_input", "2026-12-17")})
        self.assertIn("interaction section", account["qualification"])
        self.assertNotIn("PRIVATE_GOAL_SENTINEL", json.dumps(account))

    def test_unknown_effort_and_origin_stay_unavailable(self) -> None:
        # Revision 2 has no timer or authenticated-intent measure to be unknown: both are retired, and commands stay by sender.
        value = economics_snapshot()
        value["metrics"]["attention"]["days"] = []
        write(self.receipts / "a.jsonl", [receipt(1, "outcome.started", "oc-x", measurement_version=2),
                                          receipt(2, "human.intervention", "oc-x", command_id="cmd-x", action="begin")])
        self.ingest()
        account = economics.weekly_account(self.store, self.state, NOW, value)
        self.assertEqual(account["effort"], {**account["effort"], "recorded_attention_seconds": None, "status": "retired"})
        self.assertNotIn("human_attention_minutes", account["unavailable"])
        self.assertIsNone(account["interventions"]["authenticated_human_intents"])
        self.assertEqual(account["interventions"]["by_origin"], {"unknown": 1})
        self.assertNotIn("producer-actor-origin", [a["kind"] for a in [account["next_adjustment"], *account["other_adjustments"]] if a])

    def test_investment_class_is_validated(self) -> None:
        with self.assertRaisesRegex(ValueError, "economics_investment_class_invalid"):
            economics.validate_record({"kind": "context", "entry_id": "x", "revision": 1, "project_id": "proj-00000000", "effective_at": "2026-09-01T00:00:00Z",
                                       "provenance": "p", "status": "active", "investment_class": "productive"})


class FreshnessTests(unittest.TestCase):
    def test_each_stage_keeps_its_own_state_and_success_does_not_propagate(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "data").mkdir()
            (root / "data" / "telemetry.js").write_text('window.TELEMETRY={"generated_at":"2026-10-01T11:55:00+00:00"};\n')
            (root / "pages-status.json").write_text(json.dumps({"checked_at": "2026-10-01T11:40:00+00:00", "status": "failure", "reason": "http_404", "expected_commit": "a" * 40}))
            capacity = [{"vendor": "openai", "window": "primary (5h)", "observed_at": "2026-09-30T12:00:00Z", "status": "stale", "account_id": "acct"},
                        {"vendor": "cursor", "status": "not-configured"}]
            view = consumer.freshness_view(root, root, capacity, {"status": "success", "observed_at": "2026-10-01T11:58:00Z"},
                                           {"status": "success", "last_success_at": "2026-10-01T11:59:00Z", "stage": "publish"}, NOW)
        stages = view["stages"]
        self.assertEqual(stages["provider_observation"], [{"vendor": "openai", "window": "primary (5h)", "account_id": "acct", "observed_at": "2026-09-30T12:00:00Z", "age_seconds": 86400, "status": "stale"}])
        self.assertEqual((stages["collection"]["status"], stages["collection"]["age_seconds"]), ("success", 120))
        self.assertEqual(stages["local_page_payload"]["age_seconds"], 300)
        self.assertEqual(stages["publication"]["status"], "success")
        self.assertEqual((stages["served_page"]["status"], stages["served_page"]["reason"]), ("failure", "http_404"))
        self.assertEqual(stages["browser_adoption"]["status"], "not-observable")
        self.assertEqual(view["target_minutes"]["collection_interval_minutes"], 15)

    def test_missing_records_are_unknown_not_fresh(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            view = consumer.freshness_view(root, root, [], {"status": "unknown", "observed_at": None}, {"status": "unknown", "last_success_at": None}, NOW)
        self.assertEqual(view["stages"]["served_page"]["status"], "unknown")
        self.assertEqual(view["stages"]["local_page_payload"]["status"], "unavailable")
        self.assertIsNone(view["stages"]["collection"]["age_seconds"])


class WindowsTaskDetailTests(unittest.TestCase):
    XML = """<Task xmlns="http://schemas.microsoft.com/windows/2004/02/mit/task">
<Triggers>{trigger}</Triggers><Principals><Principal><LogonType>S4U</LogonType><RunLevel>LeastPrivilege</RunLevel></Principal></Principals><Settings><StartWhenAvailable>true</StartWhenAvailable><DisallowStartIfOnBatteries>false</DisallowStartIfOnBatteries><StopIfGoingOnBatteries>false</StopIfGoingOnBatteries><MultipleInstancesPolicy>IgnoreNew</MultipleInstancesPolicy></Settings>
<Actions><Exec><Command>wsl.exe</Command><Arguments>-d Ubuntu -- {prefix}/local/agent-telemetry/run-telemetry.sh {action}</Arguments></Exec></Actions></Task>"""

    def status(self, prefix: str, interval: str, *, delay: str = "PT5M") -> tuple[str, str]:
        with tempfile.TemporaryDirectory() as temporary:
            executable = Path(temporary) / "schtasks.exe"
            executable.write_bytes(b"fixture")

            def query(args: list[str], **_kwargs: object) -> subprocess.CompletedProcess[str]:
                logon = args[3] == "agent-telemetry-logon"
                body = self.XML.format(trigger=f"<LogonTrigger><Delay>{delay}</Delay></LogonTrigger>" if logon else f"<TimeTrigger><Repetition><Interval>{interval}</Interval></Repetition></TimeTrigger>",
                                       prefix=prefix, action="catchup windows-task-logon" if logon else "refresh windows-task-continuity")
                return subprocess.CompletedProcess(args, 0, stdout=body)

            with mock.patch.object(stability, "WINDOWS_SCHTASKS", executable), mock.patch("stability.subprocess.run", side_effect=query):
                return stability._windows_task_status()

    def test_logon_wait_is_required_without_changing_continuity(self) -> None:
        self.assertEqual(self.status("", "PT30M", delay=""), ("warn", "logon_delay_mismatch"))
        self.assertEqual(self.status("", "PT30M", delay="PT1M"), ("warn", "logon_delay_mismatch"))
        self.assertEqual(self.status("", "PT30M"), ("ok", "two_tasks_action_schedule_and_power_policy_ok"))

    def test_wrapped_action_and_interval_are_named_separately(self) -> None:
        wrapper = "/local/bin/profile-runner profile-name -- "
        self.assertEqual(self.status(wrapper, "PT15M"), ("warn", "task_action_wrapped+continuity_interval_PT15M"))
        self.assertEqual(self.status(wrapper, "PT30M"), ("warn", "task_action_wrapped"))
        self.assertEqual(self.status("", "PT5M"), ("warn", "task_trigger_mismatch"))
        self.assertEqual(self.status("", "PT30M"), ("ok", "two_tasks_action_schedule_and_power_policy_ok"))
        self.assertTrue(stability.SAFE_DETAIL_RE.fullmatch("task_action_wrapped+continuity_interval_PT30M"))



# --------------------------------------------------------------------------- AT01 feedback baseline
# Moving dates: every window is relative to the real clock, never pinned to the shared contract's reference totals.
CHICAGO = ZoneInfo("America/Chicago")


def local_start(day: dt.date, zone: dt.tzinfo = CHICAGO) -> dt.datetime:
    return dt.datetime.combine(day, dt.time(), zone).astimezone(UTC)


def zulu(value: dt.datetime) -> str:
    return value.astimezone(UTC).isoformat(timespec="seconds").replace("+00:00", "Z")


def timing(seq: int, outcome_id: str, start: dt.datetime, end: dt.datetime, state: str) -> dict:
    """A task owner's exact delivery link (timing.interval) for one outcome."""
    return {"interface": "outcome-receipts-v1", "producer": "obsidian-agent", "kind": "timing.interval",
            "event_id": hashlib.sha256(f"timing:{seq}:{outcome_id}".encode()).hexdigest()[:32], "at": zulu(end), "linkage": "exact",
            "evidence_digest": hashlib.sha256(f"timing-evidence-{seq}".encode()).hexdigest(), "timing_type": "task",
            "task_id": f"task-{outcome_id}", "outcome_id": outcome_id, "start_at": zulu(start), "end_at": zulu(end), "terminal_state": state}


class FeedbackCase(StoreCase):
    def setUp(self) -> None:
        super().setUp()
        self.now = dt.datetime.now(UTC).replace(microsecond=0)
        self.today = self.now.astimezone(CHICAGO).date()
        self.window_start = local_start(self.today - dt.timedelta(days=28))
        self.window_end = local_start(self.today)
        self.seq = 0
        self.batches = 0
        self.record_run("success", self.now - dt.timedelta(minutes=5))

    def record_run(self, status: str, at: dt.datetime) -> int:
        finished = zulu(at) if status in ("success", "failure") else None
        cursor = self.store.execute("INSERT INTO runs(started_at, finished_at, mode, status, semantic_digest) VALUES(?,?,?,?,?)",
                                    (zulu(at - dt.timedelta(minutes=1)), finished, "incremental", status, "d" * 64))
        self.store.commit()
        return int(cursor.lastrowid)

    def next_seq(self) -> int:
        self.seq += 1
        return self.seq

    def started(self, outcome_id: str, at: dt.datetime, *, kind: str = "implementation", **extra) -> dict:
        return receipt(self.next_seq(), "outcome.started", outcome_id, at=zulu(at), outcome_kind=kind, **extra)

    def emit(self, rows: list[dict], *, extra_lines: str = "", ingest_at: dt.datetime | None = None) -> None:
        """Write one receipt file and ingest it through the producer's real receipt path."""
        self.batches += 1
        write(self.receipts / f"batch-{self.batches:03d}.jsonl", rows, extra_lines=extra_lines)
        outcomes.ingest_receipt_roots(self.store, self.config, ingest_at or self.now)

    def read(self, request: dict | None = None, *, now: dt.datetime | None = None) -> dict:
        with outcome_quality.read_scope(self.store):
            return outcome_quality.feedback_view(self.store, {"version": 1, **(request or {})}, now=now or self.now)

    def assertReconciles(self, population: dict) -> None:
        eligible = population["eligible"]
        self.assertEqual(sum(population["by_status"].values()), eligible)
        self.assertEqual(sum(population["by_attribution"].values()), eligible)
        self.assertEqual(population["observed"] + population["missing"], eligible)
        self.assertEqual(sum(population["missing_by_reason"].values()), population["missing"])
        self.assertEqual(sum(population["incomplete_by_reason"].values()), population["by_status"]["incomplete"])
        self.assertEqual(population["population"], eligible + population["excluded"])
        self.assertEqual(sum(population["excluded_by_reason"].values()), population["excluded"])
        if "groups" in population:
            self.assertEqual(sum(group["eligible"] for group in population["groups"]), eligible)
            self.assertEqual(sum(day["eligible"] for day in population["by_local_date"]), eligible)
            for group in population["groups"]:
                self.assertEqual(sum(group["by_status"].values()), group["eligible"])
                self.assertEqual(group["observed"] + group["missing"], group["eligible"])


class FeedbackDetailLimitTests(FeedbackCase):
    def seed(self, count: int = 125) -> list[str]:
        """``count`` implementation outcomes spread over the 28 dates: some delivered, some stopped, the rest unlinked."""
        rows, ids = [], []
        for index in range(count):
            oid = f"impl-{index:03d}"
            ids.append(oid)
            at = self.window_start + dt.timedelta(days=index % 28, hours=3 + index % 17, minutes=index % 50)
            rows.append(self.started(oid, at))
            if index % 3 == 0:
                rows.append(timing(self.next_seq(), oid, at, at + dt.timedelta(minutes=40), "verified"))
            elif index % 25 == 1:
                rows.append(timing(self.next_seq(), oid, at, at + dt.timedelta(minutes=10), "stopped"))
        self.emit(rows)
        return ids

    def test_counts_come_from_every_eligible_row_before_the_detail_limit(self) -> None:
        ids = self.seed(125)
        view = self.read()
        first = view["first_seen_outcomes"]
        self.assertEqual(view["status"], "current", view["status_reasons"])
        self.assertEqual(first["eligible"], 125)
        self.assertEqual(view["truncation"], {"total": 125, "shown": 100, "omitted": 25, "limit": 100,
                                              "order": "first_seen_at descending, then outcome_id ascending"})
        self.assertEqual(len(view["detail"]), 100)
        delivered = sum(1 for i in range(125) if i % 3 == 0)
        stopped = sum(1 for i in range(125) if i % 3 and i % 25 == 1)
        self.assertEqual(first["by_status"]["delivered"], delivered)
        self.assertEqual(first["by_status"]["incomplete"], stopped)
        self.assertEqual(first["incomplete_by_reason"], {"stopped": stopped})
        self.assertEqual(first["missing_by_reason"], {"missing_delivery_link": 125 - delivered - stopped})
        self.assertEqual(first["observed"], delivered + stopped)
        self.assertReconciles(first)
        self.assertEqual(first["population_digest"], hashlib.sha256("\n".join(sorted(ids)).encode()).hexdigest())
        # Counterexample: the existing bounded detail list holds only 100 of the 125, with no omitted count.
        with outcome_quality.read_scope(self.store):
            quality = outcome_quality.quality_view(self.store, now=self.now)
        self.assertEqual((len(quality["outcomes"]), len(quality["performance_outcomes"])), (100, 100))
        self.assertNotIn("omitted", quality)

    def test_the_detail_order_is_stable_and_a_smaller_limit_is_its_prefix(self) -> None:
        self.seed(125)
        full, again, small = self.read(), self.read(), self.read({"detail_limit": 7})
        self.assertEqual(full["detail"], again["detail"])
        self.assertEqual(small["detail"], full["detail"][:7])
        self.assertEqual(small["truncation"]["omitted"], 118)
        self.assertEqual(small["comparison_key"], full["comparison_key"])
        self.assertEqual(small["first_seen_outcomes"], full["first_seen_outcomes"])
        none = self.read({"detail_limit": 0})
        self.assertEqual((none["detail"], none["truncation"]["omitted"]), ([], 125))
        keys = [(-dt.datetime.fromisoformat(row["first_seen_at"].replace("Z", "+00:00")).timestamp(), row["outcome_id"]) for row in full["detail"]]
        self.assertEqual(keys, sorted(keys))
        # Rows carry identifiers, enums and times only.
        self.assertEqual(set(full["detail"][0]), {"outcome_id", "outcome_kind", "first_seen_at", "local_date", "project_id", "project_code",
                                                  "project_attribution", "workflow_identity", "workflow_identity_state", "status", "reason",
                                                  "started", "request_linked"})


class FeedbackBoundaryTests(FeedbackCase):
    def test_both_time_edges_are_start_inclusive_and_end_exclusive(self) -> None:
        second = dt.timedelta(seconds=1)
        self.emit([self.started("at-start", self.window_start), self.started("before-start", self.window_start - second),
                   self.started("before-end", self.window_end - second), self.started("at-end", self.window_end)])
        view = self.read()
        self.assertEqual(view["bounds"]["start_at"], zulu(self.window_start))
        self.assertEqual(view["bounds"]["end_at"], zulu(self.window_end))
        self.assertEqual((view["bounds"]["local_dates"], view["bounds"]["end_exclusive"], view["bounds"]["includes_today"]), (28, True, False))
        self.assertEqual(sorted(row["outcome_id"] for row in view["detail"]), ["at-start", "before-end"])
        days = view["first_seen_outcomes"]["by_local_date"]
        self.assertEqual((days[0], days[-1]), ({"date": (self.today - dt.timedelta(days=28)).isoformat(), "eligible": 1},
                                               {"date": (self.today - dt.timedelta(days=1)).isoformat(), "eligible": 1}))

    def test_a_dst_date_has_its_real_length_and_its_late_evening_stays_on_that_date(self) -> None:
        day = self.today - dt.timedelta(days=2)
        while local_start(day + dt.timedelta(days=1)) - local_start(day) == dt.timedelta(hours=24):
            day -= dt.timedelta(days=1)  # the most recent Chicago date that is not 24 hours long
        length = local_start(day + dt.timedelta(days=1)) - local_start(day)
        late = local_start(day + dt.timedelta(days=1)) - dt.timedelta(minutes=30)  # 23:30 local: already the next UTC date
        self.assertNotEqual(late.date(), day)
        self.emit([self.started("dst-late", late), self.started("dst-next", local_start(day + dt.timedelta(days=1)) + dt.timedelta(minutes=30))])
        view = self.read({"start": day.isoformat(), "end": (day + dt.timedelta(days=1)).isoformat()})
        self.assertIn(length, (dt.timedelta(hours=23), dt.timedelta(hours=25)))
        self.assertEqual(view["bounds"]["hours"], int(length.total_seconds() // 3600))
        self.assertEqual([row["outcome_id"] for row in view["detail"]], ["dst-late"])
        self.assertEqual(view["detail"][0]["local_date"], day.isoformat())
        # The same instants read in UTC fall on different dates.
        utc = self.read({"start": day.isoformat(), "end": (day + dt.timedelta(days=1)).isoformat(), "timezone": "UTC"})
        self.assertEqual(utc["bounds"]["hours"], 24)
        self.assertNotIn("dst-late", [row["outcome_id"] for row in utc["detail"]])

    def test_anchors_differ_and_each_population_reconciles_on_its_own(self) -> None:
        inside = self.window_start + dt.timedelta(days=3)
        early = receipt(self.next_seq(), "phase.changed", "anchored-early", at=zulu(self.window_start - dt.timedelta(hours=2)), outcome_kind="implementation")
        self.emit([early, self.started("anchored-early", inside), self.started("plain", inside),
                   receipt(self.next_seq(), "phase.changed", "never-started", at=zulu(inside), outcome_kind="implementation")])
        view = self.read()
        first, starts = view["first_seen_outcomes"], view["supported_starts"]
        self.assertEqual((first["eligible"], first["started"]), (2, 1))  # plain and never-started
        self.assertEqual((starts["eligible"], starts["first_seen_before_window"], starts["first_seen_before_start"]), (2, 1, 1))
        self.assertEqual(starts["start_receipts"], 2)
        self.assertNotEqual(first["population_digest"], starts["population_digest"])
        self.assertReconciles(first)
        self.assertReconciles(starts)
        self.assertEqual(set(view["anchors"]), {"first_seen_outcomes", "supported_starts", "linked_original_requests"})


class FeedbackGenerationTests(FeedbackCase):
    def test_missing_source_and_never_collected_are_unmeasured_not_zero(self) -> None:
        view = self.read()  # one successful run, but no receipt root was ever collected
        self.assertEqual((view["status"], view["first_seen_outcomes"], view["truncation"]["total"]), ("unavailable", None, None))
        self.assertIn("no_receipt_source", view["status_reasons"])
        self.store.execute("DELETE FROM runs")
        self.store.commit()
        self.emit([self.started("one", self.window_start + dt.timedelta(days=1))])
        never = self.read()
        self.assertEqual((never["status"], never["generation"]["status"], never["supported_starts"]), ("unavailable", "never-collected", None))

    def test_an_absent_root_keeps_its_last_good_receipts_but_coverage_is_partial(self) -> None:
        self.emit([self.started("one", self.window_start + dt.timedelta(days=1))])
        self.config["observatory"]["receipt_roots"][0]["path"] = str(self.root / "gone")
        outcomes.ingest_receipt_roots(self.store, self.config, self.now)
        view = self.read()
        self.assertEqual((view["status"], view["coverage"]["status"]), ("provisional", "partial"))
        self.assertEqual(view["coverage"]["sources"][0]["reason"], "receipt_root_unavailable")
        self.assertEqual(view["first_seen_outcomes"]["eligible"], 1)

    def test_an_empty_measured_window_is_an_observed_zero(self) -> None:
        self.emit([self.started("old", self.window_start - dt.timedelta(days=3))])
        view = self.read()
        first = view["first_seen_outcomes"]
        self.assertEqual((view["status"], first["population"], first["eligible"], first["observed"], first["missing"]), ("current", 0, 0, 0, 0))
        self.assertEqual(view["truncation"], {"total": 0, "shown": 0, "omitted": 0, "limit": 100, "order": "first_seen_at descending, then outcome_id ascending"})
        self.assertEqual(view["linked_original_requests"]["requests"], 0)

    def test_collection_that_stopped_short_of_the_window_end_is_partial(self) -> None:
        self.emit([self.started("one", self.window_start + dt.timedelta(days=1))], ingest_at=self.window_end - dt.timedelta(hours=6))
        view = self.read()
        self.assertEqual((view["status"], view["coverage"]["sources"][0]["reason"]), ("provisional", "collected_before_window_end"))

    def test_stale_and_interrupted_generations_are_named_and_keep_their_counts(self) -> None:
        self.emit([self.started("one", self.window_start + dt.timedelta(days=1))])
        stale = self.read(now=self.now + dt.timedelta(hours=3))
        self.assertEqual((stale["status"], stale["first_seen_outcomes"]["eligible"]), ("stale", 1))
        self.assertGreater(stale["generation"]["age_seconds"], 2 * 3600)
        self.record_run("running", self.now)
        running = self.read()
        self.assertEqual(running["status"], "current")
        self.assertIn("collection_in_progress", running["status_reasons"])
        hung = self.read(now=self.now + dt.timedelta(minutes=30) + dt.timedelta(hours=2))
        self.assertIn("interrupted_generation", hung["status_reasons"])
        self.record_run("failure", self.now)
        failed = self.read()
        self.assertEqual((failed["status"], failed["generation"]["newer_run"]["status"]), ("interrupted", "failure"))
        self.assertEqual(failed["first_seen_outcomes"]["eligible"], 1)

    def test_an_open_window_is_provisional(self) -> None:
        self.emit([self.started("one", self.window_start + dt.timedelta(days=1))])
        view = self.read({"start": (self.today - dt.timedelta(days=2)).isoformat(), "end": (self.today + dt.timedelta(days=1)).isoformat()})
        self.assertEqual(view["status"], "provisional")
        self.assertTrue(view["bounds"]["includes_today"])
        self.assertIn("window_open_at_as_of", view["status_reasons"])

    def test_a_new_generation_and_a_replay_leave_the_old_cutoff_unchanged(self) -> None:
        as_of = self.window_end - dt.timedelta(hours=1)
        batch = [self.started(f"early-{i}", self.window_start + dt.timedelta(days=i, hours=5)) for i in range(5)]
        self.emit(batch)
        before = self.read({"as_of": zulu(as_of)})
        # A later generation: new work after the cutoff, a late delivery for an earlier outcome, and the whole first batch replayed.
        late = as_of + dt.timedelta(minutes=30)
        self.emit([self.started("after-cutoff", late), timing(self.next_seq(), "early-0", late - dt.timedelta(minutes=5), late, "verified"), *batch])
        write(self.receipts / "batch-001.jsonl", batch)  # the original file rewritten in place: read again from its start
        outcomes.ingest_receipt_roots(self.store, self.config, self.now)
        self.record_run("success", self.now)
        after = self.read({"as_of": zulu(as_of)})
        self.assertNotEqual(after["generation"]["run_id"], before["generation"]["run_id"])
        for key in ("comparison_key", "first_seen_outcomes", "supported_starts", "linked_original_requests", "detail", "truncation", "bounds"):
            self.assertEqual(after[key], before[key], key)
        self.assertEqual(self.store.execute("SELECT count(*) FROM outcome_events").fetchone()[0], 6)
        current = self.read()
        self.assertEqual(current["first_seen_outcomes"]["eligible"], 6)
        self.assertEqual(current["first_seen_outcomes"]["by_status"]["delivered"], 1)
        self.assertNotEqual(current["comparison_key"], before["comparison_key"])


class FeedbackRequestTests(FeedbackCase):
    def test_bad_bounds_versions_and_unknown_fields_fail_only_the_feedback_slice(self) -> None:
        self.emit([self.started("one", self.window_start + dt.timedelta(days=1), project_id="project_alpha")])
        bad = {
            "no version": {"version": None}, "version 2": {"version": 2}, "unknown field": {"days": 90},
            "reversed": {"start": self.today.isoformat(), "end": (self.today - dt.timedelta(days=1)).isoformat()},
            "empty range": {"start": self.today.isoformat(), "end": self.today.isoformat()},
            "too long": {"start": (self.today - dt.timedelta(days=400)).isoformat(), "end": self.today.isoformat()},
            "not a date": {"start": "2026-02-30"}, "naive as_of": {"as_of": zulu(self.now)[:-1]}, "date as_of": {"as_of": self.today.isoformat()},
            "future as_of": {"as_of": zulu(self.now + dt.timedelta(minutes=1))}, "zone": {"timezone": "Mars/Base"},
            "limit": {"detail_limit": 101}, "negative limit": {"detail_limit": -1}, "bool limit": {"detail_limit": True},
            "unknown project": {"project_id": "project_never_seen"}, "free text workflow": {"workflow_identity": "fix the thing"},
        }
        for name, request in bad.items():
            with self.subTest(name), outcome_quality.read_scope(self.store):
                view = outcome_quality.feedback_view(self.store, {"version": 1, **request}, now=self.now)
                self.assertEqual(view["status"], "error")
                self.assertNotIn("first_seen_outcomes", view)
        with outcome_quality.read_scope(self.store):
            self.assertEqual(outcome_quality.feedback_view(self.store, [], now=self.now)["status"], "error")

    def test_filters_exclude_with_a_reason_and_keep_the_partition(self) -> None:
        inside = self.window_start + dt.timedelta(days=2)
        self.emit([self.started("alpha", inside, project_id="project_alpha", workflow_identity="wf-build"),
                   self.started("beta", inside, project_id="project_beta", workflow_identity="wf-build"),
                   self.started("alpha-research", inside, project_id="project_alpha", workflow_identity="wf-research")])
        alpha = self.read({"project_id": "project_alpha"})["first_seen_outcomes"]
        self.assertEqual((alpha["population"], alpha["eligible"], alpha["excluded_by_reason"]), (3, 2, {"project_filter": 1}))
        both = self.read({"project_id": "project_alpha", "workflow_identity": "wf-build"})
        self.assertEqual((both["first_seen_outcomes"]["eligible"], both["first_seen_outcomes"]["excluded_by_reason"]),
                         (1, {"project_filter": 1, "workflow_filter": 1}))
        self.assertEqual(both["filters"], {"project_id": "project_alpha", "workflow_identity": "wf-build"})
        self.assertReconciles(both["first_seen_outcomes"])
        self.assertNotEqual(both["comparison_key"], self.read()["comparison_key"])

    def test_linked_original_requests_count_each_intent_once_by_its_own_anchor(self) -> None:
        inside = self.window_start + dt.timedelta(days=4)
        self.emit([
            self.started("child-a", inside, parent_intent_id="intent-1"),
            self.started("child-b", inside + dt.timedelta(hours=1), parent_intent_id="intent-1"),
            receipt(self.next_seq(), "phase.changed", "older", at=zulu(self.window_start - dt.timedelta(days=1)), parent_intent_id="intent-0", outcome_kind="implementation"),
            self.started("older-retry", inside, parent_intent_id="intent-0"),
            self.started("unlinked", inside),
        ])
        view = self.read()
        requests = view["linked_original_requests"]
        self.assertEqual((requests["population"], requests["requests"], requests["linked_outcomes"]), (1, 1, 2))
        self.assertEqual(requests["first_seen_without_request_link"], 1)
        # One request identity across AT01 and AT02: (producer, request intent).
        self.assertEqual(requests["population_digest"], hashlib.sha256(b"obsidian-agent\x1fintent-1").hexdigest())
        self.assertEqual(requests["population_digest"], view["request_lineage"]["requests_digest"])

    def test_upstream_creation_and_emitter_loss_stay_unavailable_while_collection_and_join_gaps_are_separate(self) -> None:
        inside = self.window_start + dt.timedelta(days=5)
        self.emit([self.started("linked", inside), timing(self.next_seq(), "linked", inside, inside + dt.timedelta(hours=1), "verified"),
                   self.started("unlinked", inside)], extra_lines="{not json}\n")
        view = self.read()
        boundaries = view["coverage"]["boundaries"]
        self.assertEqual((boundaries["emitter"]["status"], boundaries["emitter"]["upstream_creations"], boundaries["emitter"]["emitter_loss"]),
                         ("unavailable", None, None))
        self.assertIsNone(view["supported_starts"]["upstream_creations"])
        self.assertEqual(boundaries["collection"]["events_rejected"], 1)
        self.assertEqual(view["coverage"]["sources"][0]["last_scan_rejections"], {"unparseable": 1})
        self.assertEqual((boundaries["oa_join"]["starts_without_delivery_link"], boundaries["oa_join"]["starts_with_delivery_evidence"]), (1, 1))

    def test_an_independent_recomputation_of_the_receipts_matches_the_read(self) -> None:
        rows = []
        for index in range(40):
            at = self.window_start + dt.timedelta(hours=7 * index)
            rows.append(self.started(f"r-{index:02d}", at, kind="implementation" if index % 4 else "research"))
        self.emit(rows)
        view = self.read()
        # Recompute from the emitted receipts alone: parse instants, keep [start, end), group by Chicago date and kind.
        kept = [row for row in rows if self.window_start <= dt.datetime.fromisoformat(row["at"].replace("Z", "+00:00")) < self.window_end]
        by_date: dict[str, int] = {}
        for row in kept:
            day = dt.datetime.fromisoformat(row["at"].replace("Z", "+00:00")).astimezone(CHICAGO).date().isoformat()
            by_date[day] = by_date.get(day, 0) + 1
        self.assertEqual({d["date"]: d["eligible"] for d in view["first_seen_outcomes"]["by_local_date"] if d["eligible"]}, by_date)
        groups = {g["outcome_kind"]: g["eligible"] for g in view["first_seen_outcomes"]["groups"]}
        self.assertEqual(groups, {kind: sum(1 for r in kept if r["outcome_kind"] == kind) for kind in {r["outcome_kind"] for r in kept}})
        self.assertEqual(view["first_seen_outcomes"]["population_digest"], hashlib.sha256("\n".join(sorted(r["outcome_id"] for r in kept)).encode()).hexdigest())

    def test_the_documented_synthetic_example_holds(self) -> None:
        """docs/OUTCOME_ADAPTER.md, Feedback baseline: three outcomes across the November DST change."""
        at = lambda text: dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
        self.emit([
            self.started("syn-a", at("2026-11-01T05:00:00Z"), parent_intent_id="intent-x"),
            timing(self.next_seq(), "syn-a", at("2026-11-01T05:00:00Z"), at("2026-11-01T07:00:00Z"), "verified"),
            receipt(self.next_seq(), "phase.changed", "syn-b", at="2026-10-31T23:00:00Z", outcome_kind="implementation"),
            self.started("syn-b", at("2026-11-02T15:00:00Z"), parent_intent_id="intent-x"),
            self.started("syn-c", at("2026-11-03T05:30:00Z")),
        ])
        view = self.read({"start": "2026-11-01", "end": "2026-11-03", "as_of": "2026-11-04T00:00:00Z"})
        self.assertEqual((view["bounds"]["start_at"], view["bounds"]["end_at"], view["bounds"]["hours"]),
                         ("2026-11-01T05:00:00Z", "2026-11-03T06:00:00Z", 49))
        first, starts, requests = view["first_seen_outcomes"], view["supported_starts"], view["linked_original_requests"]
        self.assertEqual((first["population"], first["eligible"], first["observed"], first["missing"], first["started"]), (2, 2, 1, 1, 2))
        self.assertEqual(first["missing_by_reason"], {"missing_delivery_link": 1})
        self.assertEqual(first["by_local_date"], [{"date": "2026-11-01", "eligible": 1}, {"date": "2026-11-02", "eligible": 1}])
        self.assertEqual((starts["eligible"], starts["first_seen_before_window"]), (3, 1))
        self.assertEqual({k: v for k, v in starts["by_status"].items() if v}, {"delivered": 1, "unknown": 2})
        # intent-x is anchored by syn-b's earlier receipt (before the window), exactly as request_lineage anchors it.
        self.assertEqual((requests["requests"], requests["linked_outcomes"], requests["first_seen_without_request_link"]), (0, 0, 1))
        self.assertEqual(requests["requests"], view["request_lineage"]["identities"]["requests"])
        self.assertEqual(view["coverage"]["boundaries"]["oa_join"]["starts_without_delivery_link"], 2)
        self.assertEqual((view["truncation"]["total"], view["truncation"]["shown"], view["truncation"]["omitted"]), (2, 2, 0))

    def test_every_reported_metric_is_declared_machine_only_with_unit_source_and_derivation(self) -> None:
        import metric_catalog

        catalog = {row["metric_id"]: row for row in metric_catalog.catalog_rows()}
        view = self.read()
        versions = dict.fromkeys(view["metric_ids"].values(), 1)
        versions["feedback_linked_original_requests"] = 2
        for metric_id in view["metric_ids"].values():
            row = catalog[metric_id]
            self.assertEqual(row["surface"], "machine-only")
            self.assertTrue(row["unit"] and row["sources"] and row["derivation"].startswith(f"Version {versions[metric_id]}.") and row["caveats"])
        self.assertEqual(view["metric_versions"], versions)

    def test_a_filter_value_first_seen_after_as_of_is_refused_before_and_after_it_arrives(self) -> None:
        as_of = self.window_end - dt.timedelta(hours=1)
        self.emit([self.started("early", self.window_start + dt.timedelta(days=2), project_id="project_alpha")])
        request = {"as_of": zulu(as_of), "project_id": "project_late"}
        before = self.read(request)
        self.emit([self.started("late", as_of + dt.timedelta(minutes=10), project_id="project_late")])
        after = self.read(request)
        # The same as_of gives the same answer: a value known only from a later receipt is not known at that cutoff.
        self.assertEqual((before["status"], after["status"]), ("error", "error"))
        self.assertEqual(after["error"], before["error"])
        # At a later as_of the value is known and the filter is accepted.
        self.assertNotEqual(self.read({"project_id": "project_late"})["status"], "error")

    def test_detail_rows_never_echo_free_text_workflow_identity_or_an_oversized_source_version(self) -> None:
        prose = "please fix the login page for the customer"
        self.emit([self.started("one", self.window_start + dt.timedelta(days=3), parent_intent_id="intent-1", workflow_identity=prose,
                                source_version="x" * 2000)])
        view = self.read()
        text = json.dumps(view)
        self.assertNotIn(prose, text)
        self.assertNotIn("x" * 129, text)
        row = view["detail"][0]
        self.assertEqual((row["workflow_identity"], row["workflow_identity_state"]), (None, "declared_invalid"))
        self.assertEqual(view["source_versions"]["producers"], {"obsidian-agent": ["declared_invalid"]})
        self.assertEqual(view["source_versions"]["invalid_values"], 1)

    def test_the_view_carries_no_prose_path_or_private_text(self) -> None:
        inside = self.window_start + dt.timedelta(days=6)
        self.emit([self.started("one", inside, feedback_text="UNIQUE_PRIVATE_FEEDBACK", workflow_identity="wf-a", source_version="oa-1.2.3")])
        text = json.dumps(self.read())
        self.assertNotIn("UNIQUE_PRIVATE_FEEDBACK", text)
        self.assertNotIn(str(self.receipts), text)
        self.assertIn("oa-1.2.3", text)



# --------------------------------------------------------------------------- AT02 request lineage
OTHER_PRODUCER = "other-agent"


def digest(label: str) -> str:
    return hashlib.sha256(label.encode()).hexdigest()


class RequestLineageCase(FeedbackCase):
    """Every fixture is synthetic and goes through the real receipt path into an isolated temporary store."""

    def setUp(self) -> None:
        super().setUp()
        self.other = self.root / "other-receipts"
        self.config["observatory"]["receipt_roots"].append(
            {"root_id": "other_outcomes", "producer": OTHER_PRODUCER, "environment": "personal", "path": str(self.other)})
        self.day = self.window_start + dt.timedelta(days=10)

    def ev(self, kind: str, outcome_id: str, at: dt.datetime, **extra) -> dict:
        return receipt(self.next_seq(), kind, outcome_id, at=zulu(at), outcome_kind="implementation", **extra)

    def emit_other(self, rows: list[dict]) -> None:
        self.batches += 1
        write(self.other / f"batch-{self.batches:03d}.jsonl", [{**row, "producer": OTHER_PRODUCER} for row in rows])
        outcomes.ingest_receipt_roots(self.store, self.config, self.now)

    def lineage(self, request: dict | None = None, **kwargs) -> dict:
        view = self.read(request, **kwargs)
        self.assertIn("request_lineage", view, "the feedback read has no request lineage")
        return view["request_lineage"]

    def fan_out(self, t0: dt.datetime) -> list[dict]:
        """One manual request: two parent attempts (the first dispatch uncertain), one delegated child, a duplicate acknowledgment."""
        return [
            self.ev("outcome.started", "req-parent", t0, parent_intent_id="intent-r", request_origin="manual", attempt_id="att-1"),
            self.ev("human.intervention", "req-parent", t0 + dt.timedelta(minutes=1), command_id="cmd-go", action="begin",
                    actor_origin="human-authenticated", parent_intent_id="intent-r"),
            self.ev("session.bound", "req-parent", t0 + dt.timedelta(minutes=2), attempt_id="att-1", vendor="openai", native_session_id="sess-1"),
            self.ev("publication.result", "req-parent", t0 + dt.timedelta(minutes=10), attempt_id="att-1", status="unknown",
                    effect_id="eff-first", effect_kind="push", destination_digest=digest("target-1")),
            self.ev("session.bound", "req-parent", t0 + dt.timedelta(minutes=20), attempt_id="att-2", vendor="openai", native_session_id="sess-2"),
            self.ev("outcome.started", "req-child", t0 + dt.timedelta(minutes=21), parent_intent_id="intent-r", parent_outcome_id="req-parent",
                    child_kind="delegated", request_origin="automation", attempt_id="att-c1"),
            self.ev("human.intervention", "req-child", t0 + dt.timedelta(minutes=21), command_id="cmd-admit", action="admit",
                    actor_origin="coordinator", parent_intent_id="intent-r"),
            self.ev("publication.result", "req-parent", t0 + dt.timedelta(minutes=30), attempt_id="att-2", status="succeeded",
                    effect_id="eff-second", effect_kind="push", destination_digest=digest("target-1")),
            # The same effect acknowledged a second time by a different receipt.
            self.ev("publication.result", "req-parent", t0 + dt.timedelta(minutes=31), attempt_id="att-2", status="succeeded",
                    effect_id="eff-second", effect_kind="push", destination_digest=digest("target-1")),
            timing(self.next_seq(), "req-parent", t0, t0 + dt.timedelta(minutes=40), "verified"),
        ]


class RequestLineageCountTests(RequestLineageCase):
    def test_fan_out_retry_and_a_duplicate_acknowledgment_count_one_request(self) -> None:
        self.emit(self.fan_out(self.day))
        view = self.read()
        # The earlier reads count two first-seen outcomes for what is one original request.
        self.assertEqual(view["first_seen_outcomes"]["eligible"], 2)
        lineage = view["request_lineage"]
        self.assertEqual(lineage["status"], "observed")
        ids = lineage["identities"]
        self.assertEqual(ids["requests"], 1)
        self.assertEqual((ids["root_outcomes"], ids["child_outcomes"], ids["repair_outcomes"]), (1, 1, 0))
        self.assertEqual((ids["attempts"], ids["retries"], ids["child_attempts"]), (2, 1, 1))
        self.assertEqual((ids["intents"], ids["commands"]), (1, 2))
        effects = lineage["effects"]
        self.assertEqual((effects["effects"], effects["receipts"], effects["repeated_acknowledgments"]), (2, 3, 1))
        self.assertEqual((effects["proven"], effects["uncertain"], effects["failed"], effects["contradictory"]), (1, 1, 0, 0))
        self.assertEqual((effects["targets"], effects["targets_with_multiple_effects"]), (1, 1))
        delivery = lineage["delivery"]
        self.assertEqual((delivery["requests_with_verified_delivery"], delivery["verified_delivered_outcomes"]), (1, 1))
        self.assertEqual(lineage["origin"]["by_origin"], {"manual": 1, "automation": 0, "scheduled-promotion": 0, "unknown": 0})
        row = lineage["detail"][0]
        self.assertEqual((row["request_id"], row["producer"], row["root_outcomes"], row["child_outcomes"], row["attempts"]),
                         ("intent-r", "obsidian-agent", 1, 1, 2))
        self.assertEqual(lineage["outcomes_without_request"]["total"], 0)
        self.assertEqual(lineage["truncation"], {"total": 1, "shown": 1, "omitted": 0, "limit": 100,
                                                 "order": "anchor_at descending, then producer and request_id ascending"})

    def test_two_real_effects_on_one_target_stay_two(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "two-effects", t0, parent_intent_id="intent-two"),
            self.ev("update.result", "two-effects", t0 + dt.timedelta(minutes=5), status="applied", effect_id="eff-a", destination_digest=digest("shared")),
            self.ev("update.result", "two-effects", t0 + dt.timedelta(minutes=6), status="applied", effect_id="eff-b", destination_digest=digest("shared")),
        ])
        effects = self.lineage()["effects"]
        self.assertEqual((effects["effects"], effects["proven"], effects["repeated_acknowledgments"]), (2, 2, 0))
        self.assertEqual((effects["targets"], effects["targets_with_multiple_effects"], effects["effects_on_shared_targets"]), (1, 1, 2))

    def test_an_uncertain_dispatch_is_never_proven_and_a_conflict_stays_visible(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "uncertain", t0, parent_intent_id="intent-u"),
            self.ev("publication.result", "uncertain", t0 + dt.timedelta(minutes=1), status="unknown", effect_id="eff-u"),
            self.ev("publication.result", "uncertain", t0 + dt.timedelta(minutes=2), status="succeeded", effect_id="eff-x"),
            self.ev("publication.result", "uncertain", t0 + dt.timedelta(minutes=3), status="failed", effect_id="eff-x"),
        ])
        lineage = self.lineage()
        effects = lineage["effects"]
        self.assertEqual((effects["proven"], effects["uncertain"], effects["contradictory"], effects["effects_without_target"]), (0, 1, 1, 2))
        self.assertEqual(lineage["gaps"]["by_reason"]["contradictory_effect"], 1)

    def test_the_same_outcome_id_in_two_producers_is_two_outcomes(self) -> None:
        t0 = self.day
        self.emit([self.ev("outcome.started", "oc-same", t0, parent_intent_id="intent-same")])
        self.emit_other([self.ev("outcome.started", "oc-same", t0 + dt.timedelta(minutes=1), parent_intent_id="intent-same")])
        lineage = self.lineage()
        self.assertEqual((lineage["identities"]["requests"], lineage["identities"]["root_outcomes"]), (2, 2))
        self.assertEqual(sorted(row["producer"] for row in lineage["detail"]), ["obsidian-agent", OTHER_PRODUCER])

    def test_fork_and_resume_add_no_request_or_attempt(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "forked-from", t0, parent_intent_id="intent-f", attempt_id="att-f"),
            self.ev("session.bound", "forked-from", t0 + dt.timedelta(minutes=1), attempt_id="att-f", vendor="anthropic", native_session_id="s-1"),
            self.ev("session.bound", "forked-from", t0 + dt.timedelta(hours=3), attempt_id="att-f", vendor="anthropic", native_session_id="s-2"),
            self.ev("outcome.started", "fork", t0 + dt.timedelta(hours=4), parent_outcome_id="forked-from", child_kind="fork"),
        ])
        ids = self.lineage()["identities"]
        self.assertEqual((ids["requests"], ids["attempts"], ids["retries"], ids["resumed_attempts"]), (1, 1, 0, 1))
        self.assertEqual((ids["child_outcomes"], ids["fork_outcomes"]), (1, 1))

    def test_a_replay_in_a_different_order_gives_the_same_lineage(self) -> None:
        rows = self.fan_out(self.day)
        self.emit(rows)
        first = self.lineage()
        other = observatory.connect_store(self.root / "replay" / "observatory.sqlite3")
        try:
            replay = self.root / "replay-receipts"
            for index, chunk in enumerate((rows[6:], list(reversed(rows[:6])), rows[3:5])):
                write(replay / f"part-{index}.jsonl", chunk)
            config = {"observatory": {"receipt_roots": [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(replay)}]}}
            outcomes.ingest_receipt_roots(other, config, self.now)
            other.execute("INSERT INTO runs(started_at, finished_at, mode, status, semantic_digest) VALUES(?,?,?,?,?)",
                          (zulu(self.now - dt.timedelta(minutes=6)), zulu(self.now - dt.timedelta(minutes=5)), "incremental", "success", "d" * 64))
            other.commit()
            with outcome_quality.read_scope(other):
                second = outcome_quality.feedback_view(other, {"version": 1}, now=self.now)["request_lineage"]
        finally:
            other.close()
        self.assertEqual(second, first)

    def test_a_repair_that_crosses_local_midnight_stays_with_its_request(self) -> None:
        day = self.today - dt.timedelta(days=5)
        late = local_start(day + dt.timedelta(days=1)) - dt.timedelta(minutes=20)
        early = local_start(day + dt.timedelta(days=1)) + dt.timedelta(minutes=10)
        self.emit([
            self.ev("outcome.started", "broken", late, parent_intent_id="intent-m"),
            timing(self.next_seq(), "broken", late, late + dt.timedelta(minutes=5), "failed"),
            self.ev("outcome.started", "repair", early, repair_of="broken"),
            timing(self.next_seq(), "repair", early, early + dt.timedelta(minutes=30), "verified"),
        ])
        # The window holds only the original's local date; the repair's edge is still inside the cutoff.
        lineage = self.lineage({"start": day.isoformat(), "end": (day + dt.timedelta(days=1)).isoformat()})
        ids = lineage["identities"]
        self.assertEqual((ids["requests"], ids["root_outcomes"], ids["repair_outcomes"]), (1, 1, 1))
        self.assertEqual(lineage["delivery"]["verified_delivered_outcomes"], 1)
        self.assertEqual(lineage["detail"][0]["local_date"], day.isoformat())


class RequestLineageGapTests(RequestLineageCase):
    def test_two_requests_in_one_session_are_not_merged(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "first", t0, parent_intent_id="intent-1", vendor="anthropic", native_session_id="shared-session"),
            self.ev("outcome.started", "second", t0 + dt.timedelta(minutes=3), parent_intent_id="intent-2", vendor="anthropic", native_session_id="shared-session"),
        ])
        self.assertEqual(self.lineage()["identities"]["requests"], 2)

    def test_an_orphan_gets_no_invented_parent_and_a_cycle_does_not_recurse(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "legacy", t0),
            self.ev("outcome.started", "orphan", t0, parent_outcome_id="never-seen"),
            self.ev("outcome.started", "loop-a", t0, parent_outcome_id="loop-b"),
            self.ev("outcome.started", "loop-b", t0, parent_outcome_id="loop-a"),
            self.ev("outcome.started", "self", t0, repair_of="self"),
        ])
        lineage = self.lineage()
        self.assertEqual(lineage["identities"]["requests"], 0)
        missing = lineage["outcomes_without_request"]
        self.assertEqual(missing["by_reason"], {"cyclic_link": 3, "no_request_link": 1, "unresolved_link": 1})
        self.assertEqual(missing["total"], 5)
        self.assertEqual(lineage["gaps"]["by_reason"]["cyclic_link"], 3)

    def test_contradictory_request_links_stay_unknown(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "twice", t0, parent_intent_id="intent-a"),
            self.ev("outcome.started", "twice", t0 + dt.timedelta(minutes=1), parent_intent_id="intent-b"),
            self.ev("outcome.started", "anchor", t0, parent_intent_id="intent-c"),
            self.ev("outcome.started", "child", t0 + dt.timedelta(minutes=2), parent_intent_id="intent-d", parent_outcome_id="anchor"),
        ])
        lineage = self.lineage()
        self.assertEqual(lineage["outcomes_without_request"]["by_reason"], {"contradictory_request": 1})
        self.assertEqual(lineage["gaps"]["by_reason"]["contradictory_parent_request"], 1)
        # The child keeps its own direct request link; the contradictory parent edge is a gap, not a merge.
        self.assertEqual(lineage["identities"]["requests"], 2)

    def test_origin_separates_automation_scheduled_manual_and_unknown(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "auto", t0, parent_intent_id="i-auto", request_origin="automation"),
            self.ev("outcome.started", "promo", t0, parent_intent_id="i-promo", request_origin="scheduled-promotion"),
            self.ev("outcome.started", "manual", t0, parent_intent_id="i-manual", request_origin="manual"),
            self.ev("human.intervention", "manual", t0, command_id="cmd-1", action="begin", actor_origin="human-authenticated", parent_intent_id="i-manual"),
            # A command parent alone does not authenticate a human.
            self.ev("outcome.started", "claimed", t0, parent_intent_id="i-claimed", request_origin="manual"),
            self.ev("human.intervention", "claimed", t0, command_id="cmd-2", action="begin", parent_intent_id="i-claimed"),
            self.ev("outcome.started", "silent", t0, parent_intent_id="i-silent"),
        ])
        origin = self.lineage()["origin"]
        self.assertEqual(origin["by_origin"], {"manual": 1, "automation": 1, "scheduled-promotion": 1, "unknown": 2})
        self.assertEqual(origin["unknown_by_reason"], {"manual_not_authenticated": 1, "not_declared": 1})

    def test_a_late_receipt_resolves_its_orphan_exactly_once_in_a_later_generation(self) -> None:
        t0 = self.day
        parent = self.ev("outcome.started", "late-parent", t0, parent_intent_id="intent-late")
        child = self.ev("outcome.started", "early-child", t0 + dt.timedelta(minutes=5), parent_outcome_id="late-parent")
        self.emit([child])
        before = self.lineage()
        self.assertEqual((before["identities"]["requests"], before["outcomes_without_request"]["by_reason"]), (0, {"unresolved_link": 1}))
        self.emit([parent])
        self.record_run("success", self.now)
        after = self.lineage()
        self.assertEqual((after["identities"]["requests"], after["identities"]["child_outcomes"], after["outcomes_without_request"]["total"]), (1, 1, 0))
        self.assertNotEqual(after["requests_digest"], before["requests_digest"])
        # Re-importing everything changes nothing.
        self.emit([parent, child])
        self.assertEqual(self.lineage(), after)
        # An earlier cutoff still shows the earlier answer: the late parent is timed before it, so it is included by event time.
        self.assertEqual(self.lineage({"as_of": zulu(t0 + dt.timedelta(minutes=1))})["identities"]["requests"], 1)

    def test_optional_evidence_coverage_counts_only_valid_values(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "rich", t0, parent_intent_id="intent-rich", channel="voice", result_version="v-2",
                    observed_use="used", benefit="stated", upstream_outcome_id="research-1", upstream_result_version="v-1", use_id="use-1"),
            self.ev("human.intervention", "rich", t0, command_id="cmd-r", intervention_category="correction", stopped_interval_id="interval-9"),
            self.ev("outcome.started", "poor", t0, parent_intent_id="intent-poor", channel="telepathy", observed_use={"free": "map"}, benefit="it was great"),
        ])
        lineage = self.lineage()
        coverage = lineage["optional_evidence"]
        self.assertEqual(coverage["receipts_with"]["channel"], 1)
        self.assertEqual(coverage["receipts_with"]["observed_use"], 1)
        self.assertEqual(coverage["receipts_with"]["intervention_category"], 1)
        self.assertEqual(coverage["receipts_with"]["stopped_interval_id"], 1)
        self.assertEqual(coverage["receipts_with"]["upstream_outcome_id"], 1)
        self.assertEqual(lineage["identities"]["requests"], 2)  # the invalid optional values never rejected the receipt
        self.assertNotIn("telepathy", json.dumps(lineage))
        self.assertNotIn("it was great", json.dumps(lineage))


class RequestLineageIngestionTests(RequestLineageCase):
    def test_an_event_id_collision_with_incompatible_evidence_is_a_conflict_and_keeps_the_original(self) -> None:
        original = self.ev("outcome.started", "kept", self.day, parent_intent_id="intent-kept")
        self.emit([original])
        clash = {**original, "outcome_id": "intruder", "evidence_digest": digest("other evidence")}
        self.emit([clash])
        stored = json.loads(self.store.execute("SELECT record_json FROM outcome_events WHERE event_id=?", (original["event_id"],)).fetchone()[0])
        self.assertEqual(stored["outcome_id"], "kept")
        root = self.store.execute("SELECT events_rejected, detail_code FROM receipt_roots WHERE root_id='oa_outcomes'").fetchone()
        self.assertEqual(root[0], 1)
        self.assertIn("event_id_conflict:1", root[1])
        lineage = self.lineage()
        self.assertEqual(lineage["gaps"]["event_id_conflicts"], 1)
        self.assertEqual(lineage["identities"]["requests"], 1)
        # Re-import is idempotent: the conflict is reported once.
        self.emit([clash, original])
        self.assertEqual(self.store.execute("SELECT events_rejected FROM receipt_roots WHERE root_id='oa_outcomes'").fetchone()[0], 1)
        self.assertEqual(self.lineage()["gaps"]["event_id_conflicts"], 1)

    def test_compatible_enrichment_is_kept_and_never_replaces_a_value(self) -> None:
        plain = self.ev("outcome.started", "enriched", self.day)
        self.emit([plain])
        self.assertEqual(self.lineage()["identities"]["requests"], 0)
        self.emit([{**plain, "parent_intent_id": "intent-e", "channel": "text"}])
        stored = json.loads(self.store.execute("SELECT record_json FROM outcome_events WHERE event_id=?", (plain["event_id"],)).fetchone()[0])
        self.assertEqual((stored["parent_intent_id"], stored["channel"]), ("intent-e", "text"))
        self.assertEqual(self.lineage()["identities"]["requests"], 1)
        self.assertEqual(self.lineage()["gaps"]["event_id_conflicts"], 0)
        # A redelivery naming another value for a stored field is a conflict; the stored value stays.
        self.emit([{**plain, "parent_intent_id": "intent-other"}])
        stored = json.loads(self.store.execute("SELECT record_json FROM outcome_events WHERE event_id=?", (plain["event_id"],)).fetchone()[0])
        self.assertEqual(stored["parent_intent_id"], "intent-e")
        self.assertEqual(self.lineage()["gaps"]["event_id_conflicts"], 1)

    def test_historical_gaps_restart_and_idempotent_reimport_keep_the_counts(self) -> None:
        rows = self.fan_out(self.day) + [self.ev("outcome.started", "historical", self.day)]
        write(self.receipts / "torn.jsonl", rows[:4], extra_lines=json.dumps(rows[4])[:40])  # interrupted mid-line
        outcomes.ingest_receipt_roots(self.store, self.config, self.now)
        write(self.receipts / "torn.jsonl", rows)  # the producer finishes the file after the restart
        outcomes.ingest_receipt_roots(self.store, self.config, self.now)
        once = self.lineage()
        self.assertEqual(once["outcomes_without_request"]["by_reason"], {"no_request_link": 1})
        count = self.store.execute("SELECT count(*) FROM outcome_events").fetchone()[0]
        for _ in range(2):
            write(self.receipts / "copy.jsonl", rows)
            outcomes.ingest_receipt_roots(self.store, self.config, self.now)
        self.assertEqual(self.store.execute("SELECT count(*) FROM outcome_events").fetchone()[0], count)
        self.assertEqual(self.lineage(), once)
        self.assertEqual(self.store.execute("SELECT events_rejected FROM receipt_roots WHERE root_id='oa_outcomes'").fetchone()[0], 0)

    def test_the_lineage_stays_private_and_out_of_public_rows(self) -> None:
        self.emit(self.fan_out(self.day))
        public, _local = outcomes.public_rows(self.store)
        text = json.dumps(public)
        for private in ("intent-r", "req-child", "eff-second", "att-c1", digest("target-1"), "delegated"):
            self.assertNotIn(private, text)


class RequestLineageSeamTests(RequestLineageCase):
    """One request identity, origin and cutoff across the request sections (integration seams of AT01 to AT03)."""

    def correction_rows(self, t0: dt.datetime) -> list[dict]:
        minutes = lambda n: t0 + dt.timedelta(minutes=n)
        return [
            self.ev("outcome.started", "req-parent", t0, parent_intent_id="intent-r", request_origin="manual", attempt_id="att-1"),
            self.ev("human.intervention", "req-parent", minutes(1), command_id="go", action="begin", actor_origin="human-authenticated",
                    parent_intent_id="intent-r"),
            self.ev("human.intervention", "req-parent", minutes(5), command_id="fix", action="correct", actor_origin="human-authenticated",
                    parent_intent_id="intent-r-fix", intervention_category="correction"),
        ]

    def test_a_correction_intent_is_not_a_second_original_request_in_any_section(self) -> None:
        self.emit(self.correction_rows(self.day))
        view = self.read()
        # Before the fix AT01 counted the correction's intent as a second original request (2 against AT02's 1).
        self.assertEqual(view["linked_original_requests"]["requests"], 1)
        self.assertEqual(view["request_lineage"]["identities"]["requests"], 1)
        self.assertEqual((view["involvement"]["eligible"], view["result_evidence"]["eligible"]), (1, 1))
        self.assertEqual(view["linked_original_requests"]["population_digest"], view["request_lineage"]["requests_digest"])

    def test_the_same_intent_text_in_two_producers_is_two_requests_in_at01_and_at02(self) -> None:
        self.emit([self.ev("outcome.started", "o-1", self.day, parent_intent_id="intent-same")])
        self.emit_other([self.ev("outcome.started", "o-2", self.day + dt.timedelta(minutes=3), parent_intent_id="intent-same")])
        view = self.read()
        self.assertEqual((view["linked_original_requests"]["requests"], view["request_lineage"]["identities"]["requests"]), (2, 2))
        self.assertEqual(view["linked_original_requests"]["population_digest"], view["request_lineage"]["requests_digest"])

    def test_an_intent_on_a_non_start_receipt_never_overrides_an_explicit_parent_or_repair_link(self) -> None:
        t0 = self.day
        minutes = lambda n: t0 + dt.timedelta(minutes=n)
        self.emit(self.correction_rows(t0) + [
            # The delegated child names its parent; only its admission command carries the correction's intent.
            self.ev("outcome.started", "child", minutes(6), parent_outcome_id="req-parent", child_kind="delegated", attempt_id="c1"),
            self.ev("human.intervention", "child", minutes(6), command_id="admit", actor_origin="coordinator", parent_intent_id="intent-r-fix"),
            # The repair names what it repairs; a later receipt carries some other intent.
            self.ev("outcome.started", "repair", minutes(20), repair_of="req-parent", attempt_id="r1"),
            self.ev("phase.changed", "repair", minutes(21), parent_intent_id="intent-elsewhere"),
        ])
        view = self.read()
        ids = view["request_lineage"]["identities"]
        self.assertEqual((ids["requests"], ids["root_outcomes"], ids["child_outcomes"], ids["repair_outcomes"]), (1, 1, 1, 1))
        self.assertEqual(view["linked_original_requests"]["requests"], 1)
        self.assertEqual(view["request_lineage"]["detail"][0]["request_id"], "intent-r")

    def test_a_parent_loop_through_a_declared_request_is_cyclic_and_keeps_its_origin_and_attempt(self) -> None:
        t0 = self.day
        self.emit([
            # cyc-x declares its own request and also names cyc-y as parent; cyc-y names cyc-x: the links form a loop.
            self.ev("outcome.started", "cyc-x", t0, parent_intent_id="intent-x", request_origin="automation", attempt_id="att-x",
                    parent_outcome_id="cyc-y"),
            self.ev("outcome.started", "cyc-y", t0 + dt.timedelta(minutes=1), parent_outcome_id="cyc-x", attempt_id="att-y"),
        ])
        lineage = self.lineage()
        self.assertEqual(lineage["gaps"]["by_reason"].get("cyclic_link"), 2)
        self.assertEqual((lineage["identities"]["requests"], lineage["identities"]["root_outcomes"]), (1, 1))
        self.assertEqual(lineage["origin"]["by_origin"]["automation"], 1)
        row = lineage["detail"][0]
        self.assertEqual((row["request_id"], row["root_outcomes"]), ("intent-x", 1))
        self.assertGreaterEqual(row["attempts"], 1)

    def test_a_command_with_conflicting_origins_authenticates_no_manual_request(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "o-1", t0, parent_intent_id="intent-m", request_origin="manual", attempt_id="a1"),
            self.ev("human.intervention", "o-1", t0 + dt.timedelta(minutes=1), command_id="go", actor_origin="human-authenticated",
                    parent_intent_id="intent-m"),
            self.ev("human.intervention", "o-1", t0 + dt.timedelta(minutes=2), command_id="go", actor_origin="agent", parent_intent_id="intent-m"),
        ])
        view = self.read()
        # AT04 treats the command as unknown origin, so AT02 cannot use it to authenticate a manual request.
        self.assertEqual(view["involvement"]["interventions"]["commands"]["conflicting_origin"], 1)
        self.assertEqual(view["request_lineage"]["origin"]["by_origin"]["manual"], 0)

    def test_observed_settings_use_only_evidence_at_or_before_as_of(self) -> None:
        signals.ensure_schema(self.store)
        self.session("sess-1", 100)
        as_of = self.window_end - dt.timedelta(hours=1)
        t0 = self.window_start + dt.timedelta(days=2)
        turn = lambda key, at, effort: self.store.execute(
            "INSERT INTO signal_turns(file_id, turn_key, vendor, session_id, started_at, ended_at, origin, origin_source, effort) VALUES(?,?,?,?,?,?,?,?,?)",
            ("file-1", key, "openai", "sess-1", zulu(at), zulu(at + dt.timedelta(minutes=1)), "human", "observed", effort))
        turn("t1", t0 + dt.timedelta(minutes=5), "high")
        self.store.commit()
        self.emit([self.ev("outcome.started", "o-1", t0, parent_intent_id="intent-1", attempt_id="a1"),
                   self.ev("session.bound", "o-1", t0 + dt.timedelta(minutes=1), attempt_id="a1", vendor="openai", native_session_id="sess-1")])
        dimensions = lambda: self.read({"as_of": zulu(as_of)})["workflow_comparison"]["dimensions"]
        before = dimensions()["observed_effort"]["groups"]
        turn("t2", as_of + dt.timedelta(minutes=30), "low")  # the same session continues after the cutoff
        self.store.commit()
        self.assertEqual(dimensions()["observed_effort"]["groups"], before)
        self.assertEqual(before.get("high"), 1)
        # A session-level model carries no time: a session last observed after as_of cannot place it at the cutoff.
        self.store.execute("UPDATE sessions SET models_json=?, last_ts=? WHERE session_id='sess-1'",
                           (json.dumps(["gpt-test"]), zulu(as_of + dt.timedelta(minutes=40))))
        self.store.commit()
        model = dimensions()["observed_model"]
        self.assertEqual(model["unknown_by_reason"], {"not_reconstructable_at_cutoff": 1})
        self.assertEqual(self.read()["workflow_comparison"]["dimensions"]["observed_model"]["groups"].get("gpt-test"), 1)

    def test_an_event_id_conflict_recorded_after_as_of_is_not_counted_at_that_as_of(self) -> None:
        as_of = self.now - dt.timedelta(hours=1)
        original = self.ev("outcome.started", "kept", self.day, parent_intent_id="intent-kept")
        self.emit([original], ingest_at=as_of - dt.timedelta(hours=1))
        self.emit([{**original, "outcome_id": "intruder", "evidence_digest": digest("other evidence")}])  # recorded at now
        self.assertEqual(self.lineage({"as_of": zulu(as_of)})["gaps"]["event_id_conflicts"], 0)
        self.assertEqual(self.lineage()["gaps"]["event_id_conflicts"], 1)


# --------------------------------------------------------------------------- AT04 human involvement and rework
from tests.test_attention import ledger_record as attention_record, write_projects  # noqa: E402
from tools import attention as attention_ledger  # noqa: E402

TIMER_PROJECT = "proj-public-a"


def interval_id(number: int) -> str:
    return f"{number:08d}-2222-4222-8222-{number:012d}"


class InvolvementCase(RequestLineageCase):
    """Synthetic receipts through the real receipt path; timer intervals through the real local timer or ledger format."""

    def setUp(self) -> None:
        super().setUp()
        # The ledger needs native 0600/0700 modes; the WSL TEMP may be drvfs.
        self.timer_dir = tempfile.TemporaryDirectory(dir="/tmp")
        base = Path(self.timer_dir.name)
        self.project_root = base / "repo"
        self.state_root = base / "state" / "agent-telemetry"
        write_projects(self.project_root, TIMER_PROJECT, "proj-public-b")

    def tearDown(self) -> None:
        self.timer_dir.cleanup()
        super().tearDown()

    def timer(self, event_id: str, start: dt.datetime, minutes: int) -> None:
        """An explicitly opted-in operator interval, started and stopped with the existing timer."""
        attention_ledger.start_timer(self.project_root, self.state_root, TIMER_PROJECT, "rework", now=start, event_id=event_id)
        attention_ledger.stop_timer(self.state_root, now=start + dt.timedelta(minutes=minutes))

    def raw_ledger(self, *records: dict) -> None:
        self.state_root.mkdir(parents=True, exist_ok=True, mode=0o700)
        path = self.state_root / attention_ledger.LEDGER_FILE
        with path.open("a", encoding="utf-8") as handle:
            for record in records:
                handle.write(json.dumps(record, sort_keys=True) + "\n")
        path.chmod(0o600)

    def evidence(self) -> dict:
        return consumer.attention_evidence(self.project_root, self.state_root, self.now)

    def involvement(self, request: dict | None = None, *, attention: object = "ledger") -> dict:
        evidence = self.evidence() if attention == "ledger" else attention
        with outcome_quality.read_scope(self.store):
            view = outcome_quality.feedback_view(self.store, {"version": 1, **(request or {})}, now=self.now, attention=evidence)
        self.assertIn("involvement", view, "the feedback read has no involvement section")
        return view["involvement"]

    def correction(self, t0: dt.datetime, intent: str = "intent-r", outcome: str = "req-parent") -> list[dict]:
        """A manual request, then one authenticated correction fanned out to two coordinator child commands and a watcher."""
        minutes = lambda n: t0 + dt.timedelta(minutes=n)
        return [
            self.ev("outcome.started", outcome, t0, parent_intent_id=intent, request_origin="manual", attempt_id="att-1"),
            self.ev("human.intervention", outcome, minutes(1), command_id=f"{outcome}-go", action="begin",
                    actor_origin="human-authenticated", parent_intent_id=intent),
            self.ev("human.intervention", outcome, minutes(5), command_id=f"{outcome}-fix", action="correct",
                    actor_origin="human-authenticated", parent_intent_id=f"{intent}-fix", intervention_category="correction"),
            self.ev("outcome.started", f"{outcome}-c1", minutes(6), parent_intent_id=intent, parent_outcome_id=outcome, child_kind="delegated"),
            self.ev("human.intervention", f"{outcome}-c1", minutes(6), command_id=f"{outcome}-child-1", action="admit",
                    actor_origin="coordinator", parent_intent_id=f"{intent}-fix"),
            self.ev("outcome.started", f"{outcome}-c2", minutes(7), parent_intent_id=intent, parent_outcome_id=outcome, child_kind="delegated"),
            self.ev("human.intervention", f"{outcome}-c2", minutes(7), command_id=f"{outcome}-child-2", action="admit",
                    actor_origin="coordinator", parent_intent_id=f"{intent}-fix"),
            self.ev("human.intervention", outcome, minutes(8), command_id=f"{outcome}-watch", action="observe",
                    actor_origin="watcher", parent_intent_id=f"{intent}-fix"),
        ]

    def bind(self, outcome: str, at: dt.datetime, interval: str, *, intent: str | None = "intent-r", origin: str | None = "coordinator") -> dict:
        extra = {"stopped_interval_id": interval}
        if intent:
            extra["parent_intent_id"] = intent
        if origin:
            extra["actor_origin"] = origin
        return self.ev("outcome.disposition", outcome, at, disposition="active", **extra)


class InvolvementInterventionTests(InvolvementCase):
    def test_one_correction_fanned_out_to_two_child_commands_and_a_watcher_is_one_authenticated_intent(self) -> None:
        self.emit(self.correction(self.day))
        view = self.read()
        # The request view sees five commands and two intents for what is one human correction.
        self.assertEqual(view["request_lineage"]["identities"]["commands"], 5)
        self.assertEqual(view["request_lineage"]["identities"]["requests"], 1)
        involvement = self.involvement()
        self.assertEqual(involvement["status"], "observed")
        interventions = involvement["interventions"]
        self.assertEqual((interventions["numerator"], interventions["denominator"], interventions["eligible_requests"]), (1, 1, 1))
        self.assertEqual(interventions["by_category"]["correction"], 1)
        self.assertEqual(sum(interventions["by_category"].values()), 1)
        self.assertEqual(interventions["unknown_reason"], 0)
        self.assertEqual(interventions["commands"]["distinct"], 5)
        self.assertEqual(interventions["commands"]["by_origin"], {"coordinator": 2, "human-authenticated": 2, "watcher": 1})
        self.assertIn("parent_intent_id", interventions["deduplication"])
        row = involvement["detail"][0]
        self.assertEqual((row["request_id"], row["interventions"], row["by_category"]), ("intent-r", 1, {"correction": 1}))
        # No attested duration: the correction is shown and attention stays unknown.
        self.assertIsNone(row["confirmed_attention_seconds"])
        self.assertEqual(involvement["attention"]["coverage"]["requests_unknown"], 1)

    def test_repeated_commands_count_once_and_conflicting_origins_are_never_human(self) -> None:
        t0 = self.day
        rows = self.correction(t0)
        replay = dict(rows[2], event_id=digest("replayed-fix")[:32], ledger_seq=self.next_seq(), at=zulu(t0 + dt.timedelta(minutes=9)))
        replay["evidence_digest"] = digest("replay")
        rows += [replay,
                 self.ev("human.intervention", "req-parent", t0 + dt.timedelta(minutes=10), command_id="cmd-split", actor_origin="human-authenticated",
                         parent_intent_id="intent-split", intervention_category="stop"),
                 self.ev("human.intervention", "req-parent", t0 + dt.timedelta(minutes=11), command_id="cmd-split", actor_origin="agent",
                         parent_intent_id="intent-split", intervention_category="stop")]
        self.emit(rows)
        interventions = self.involvement()["interventions"]
        self.assertEqual(interventions["numerator"], 1)
        self.assertEqual(interventions["by_category"]["stop"], 0)
        self.assertEqual(interventions["commands"]["conflicting_origin"], 1)
        self.assertEqual(interventions["commands"]["distinct"], 6)
        self.assertEqual(interventions["commands"]["receipts"], 8)

    def test_distinct_interventions_each_count_by_their_explicit_category(self) -> None:
        t0 = self.day
        rows = self.correction(t0)
        for offset, (intent, category) in enumerate((("explain", "repeated-explanation"), ("transfer", "manual-transfer"),
                                                     ("steer", "intervention"), ("halt", "stop"), ("go-on", "resume")), start=20):
            rows.append(self.ev("human.intervention", "req-parent", t0 + dt.timedelta(minutes=offset), command_id=f"cmd-{intent}",
                                actor_origin="human-authenticated", parent_intent_id=f"intent-{intent}", intervention_category=category))
        self.emit(rows)
        interventions = self.involvement()["interventions"]
        self.assertEqual(interventions["numerator"], 6)
        self.assertEqual(interventions["by_category"], {"correction": 1, "repeated-explanation": 1, "manual-transfer": 1,
                                                        "intervention": 1, "stop": 1, "resume": 1})
        self.assertEqual(interventions["unknown_reason"], 0)

    def test_unlabeled_manual_actions_keep_a_separate_unknown_reason_count(self) -> None:
        t0 = self.day
        rows = [self.ev("outcome.started", "req-u", t0, parent_intent_id="intent-u", actor_origin="coordinator"),
                self.ev("human.intervention", "req-u", t0 + dt.timedelta(minutes=1), command_id="cmd-bare", actor_origin="human-authenticated",
                        parent_intent_id="intent-bare"),
                self.ev("human.intervention", "req-u", t0 + dt.timedelta(minutes=2), command_id="cmd-unknown", actor_origin="human-authenticated",
                        parent_intent_id="intent-unknown", intervention_category="unknown"),
                self.ev("human.intervention", "req-u", t0 + dt.timedelta(minutes=3), command_id="cmd-two-a", actor_origin="human-authenticated",
                        parent_intent_id="intent-two", intervention_category="correction"),
                self.ev("human.intervention", "req-u", t0 + dt.timedelta(minutes=4), command_id="cmd-two-b", actor_origin="human-authenticated",
                        parent_intent_id="intent-two", intervention_category="manual-transfer"),
                # A watcher's label has no authenticated owner and names nothing.
                self.ev("human.intervention", "req-u", t0 + dt.timedelta(minutes=5), command_id="cmd-watch", actor_origin="watcher",
                        parent_intent_id="intent-watch", intervention_category="correction"),
                # Prose-like or invalid labels are dropped at ingestion.
                self.ev("human.intervention", "req-u", t0 + dt.timedelta(minutes=6), command_id="cmd-prose", actor_origin="human-authenticated",
                        parent_intent_id="intent-prose", intervention_category="he dictated a correction")]
        self.emit(rows)
        interventions = self.involvement()["interventions"]
        self.assertEqual(interventions["numerator"], 4)
        self.assertEqual(sum(interventions["by_category"].values()), 0)
        self.assertEqual(interventions["unknown_by_reason"], {"no_category": 2, "declared_unknown": 1, "conflicting_category": 1})
        self.assertEqual(interventions["unknown_reason"], 4)
        self.assertEqual(interventions["categories_without_authenticated_owner"], 1)

    def test_turns_repairs_pauses_and_negative_verdicts_name_no_category(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "req-q", t0, parent_intent_id="intent-q", actor_origin="coordinator", vendor="openai",
                    native_session_id="sess-q", native_turn_id="turn-1"),
            self.ev("outcome.started", "req-q", t0 + dt.timedelta(minutes=1), parent_intent_id="intent-q", actor_origin="coordinator", vendor="openai",
                    native_session_id="sess-q", native_turn_id="turn-2"),
            self.ev("question.opened", "req-q", t0 + dt.timedelta(minutes=2), question_id="q-1"),
            self.ev("question.answered", "req-q", t0 + dt.timedelta(minutes=12), question_id="q-1"),
            self.ev("review.recorded", "req-q", t0 + dt.timedelta(minutes=13), verdict="needs_changes", feedback_id="fb-1"),
            self.ev("outcome.started", "req-q-repair", t0 + dt.timedelta(minutes=14), repair_of="req-q", actor_origin="coordinator"),
        ])
        involvement = self.involvement()
        interventions = involvement["interventions"]
        self.assertEqual((interventions["numerator"], interventions["denominator"], interventions["requests_measured_zero"]), (0, 1, 1))
        self.assertEqual(sum(interventions["by_category"].values()), 0)
        self.assertEqual(interventions["unknown_reason"], 0)
        observed = involvement["observed"]
        self.assertEqual(observed["native_turns"], 2)
        self.assertEqual(observed["waits"]["closed_seconds"], 600)
        self.assertEqual(observed["receipt_span_seconds"]["total"], 14 * 60)
        self.assertIsNone(involvement["attention"]["confirmed"]["seconds"] or None)
        self.assertEqual(involvement["attention"]["coverage"]["requests_unknown"], 1)

    def test_an_operator_silent_run_is_measured_zero_and_a_run_without_origin_evidence_is_unknown(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "req-silent", t0, parent_intent_id="intent-silent", request_origin="automation"),
            self.ev("human.intervention", "req-silent", t0 + dt.timedelta(minutes=1), command_id="cmd-auto", actor_origin="coordinator",
                    parent_intent_id="intent-silent"),
            self.ev("outcome.started", "req-blind", t0 + dt.timedelta(hours=1), parent_intent_id="intent-blind"),
            self.ev("human.intervention", "req-blind", t0 + dt.timedelta(hours=1, minutes=1), command_id="cmd-none", parent_intent_id="intent-other"),
        ])
        interventions = self.involvement()["interventions"]
        self.assertEqual((interventions["numerator"], interventions["denominator"]), (0, 1))
        self.assertEqual((interventions["eligible_requests"], interventions["requests_unmeasured"], interventions["requests_measured_zero"]), (2, 1, 1))
        self.assertEqual(interventions["per_measured_request"], 0.0)
        rows = {row["request_id"]: row for row in self.involvement()["detail"]}
        self.assertEqual(rows["intent-silent"]["interventions"], 0)
        self.assertIsNone(rows["intent-blind"]["interventions"])

    def test_no_measured_request_leaves_the_rate_unavailable(self) -> None:
        self.emit([self.ev("outcome.started", "req-blind", self.day, parent_intent_id="intent-blind")])
        interventions = self.involvement()["interventions"]
        self.assertEqual((interventions["numerator"], interventions["denominator"], interventions["per_measured_request"]), (None, 0, None))

    def test_one_intervention_intent_named_by_two_requests_counts_for_neither(self) -> None:
        t0 = self.day
        rows = self.correction(t0)
        rows.append(self.ev("outcome.started", "req-other", t0 + dt.timedelta(hours=2), parent_intent_id="intent-o", actor_origin="coordinator"))
        rows.append(self.ev("human.intervention", "req-other", t0 + dt.timedelta(hours=2, minutes=1), command_id="cmd-shared",
                            actor_origin="human-authenticated", parent_intent_id="intent-r-fix", intervention_category="correction"))
        self.emit(rows)
        interventions = self.involvement()["interventions"]
        self.assertEqual(interventions["numerator"], 0)
        self.assertEqual(interventions["interventions_in_multiple_requests"], 2)

    def test_involvement_lineage_and_workflow_comparison_share_one_request_population(self) -> None:
        """The integrated read: AT04 counts the same requests (and digest) as AT02's lineage and AT03's comparison."""
        t0 = self.day
        rows = self.correction(t0) + self.correction(t0 + dt.timedelta(hours=3), intent="intent-s", outcome="req-second")
        rows.append(self.ev("outcome.started", "req-blind", t0 + dt.timedelta(hours=5), parent_intent_id="intent-blind"))
        # An outcome with no request link stays outside every request population.
        rows.append(self.ev("outcome.disposition", "orphan", t0 + dt.timedelta(hours=6), disposition="active"))
        self.emit(rows)
        attention = self.evidence()
        with outcome_quality.read_scope(self.store):
            view = outcome_quality.feedback_view(self.store, {"version": 1}, now=self.now, attention=attention)
        lineage, comparison, involvement = view["request_lineage"], view["workflow_comparison"], view["involvement"]
        self.assertEqual(lineage["eligible"], 3)
        self.assertEqual((comparison["requests"], involvement["eligible"]), (3, 3))
        self.assertEqual({lineage["requests_digest"], comparison["requests_digest"], involvement["requests_digest"]},
                         {lineage["requests_digest"]})
        self.assertEqual(lineage["outcomes_without_request"]["total"], 1)
        interventions = involvement["interventions"]
        self.assertEqual((interventions["numerator"], interventions["denominator"], interventions["requests_unmeasured"]), (2, 2, 1))
        self.assertEqual(interventions["eligible_requests"], interventions["denominator"] + interventions["requests_unmeasured"])
        self.assertEqual(sum(interventions["by_category"].values()) + interventions["unknown_reason"], interventions["numerator"])
        # Each AT03 dimension still partitions the same requests.
        for dimension in comparison["dimensions"].values():
            self.assertEqual(sum(dimension["groups"].values()), 3)


class InvolvementAttentionTests(InvolvementCase):
    def test_an_attested_matching_ten_minute_interval_counts_once(self) -> None:
        t0 = self.day
        self.timer(interval_id(1), t0 + dt.timedelta(minutes=2), 10)
        rows = self.correction(t0)
        rows += [self.bind("req-parent", t0 + dt.timedelta(minutes=20), interval_id(1)),
                 # The same interval attested again by the operator and on a child: still one interval.
                 self.bind("req-parent", t0 + dt.timedelta(minutes=21), interval_id(1), origin="human-authenticated"),
                 self.bind("req-parent-c1", t0 + dt.timedelta(minutes=22), interval_id(1), intent="intent-r-fix")]
        self.emit(rows)
        attention = self.involvement()["attention"]
        self.assertEqual(attention["status"], "observed")
        self.assertEqual(attention["confirmed"], {"seconds": 600, "intervals": 1, "requests": 1})
        self.assertEqual(attention["references"]["repeated_attestations"], 2)
        self.assertEqual(sum(attention["references"]["rejected_by_reason"].values()), 0)
        self.assertEqual(attention["coverage"], {"requests_with_confirmed_attention": 1, "eligible_requests": 1, "requests_unknown": 0})
        self.assertEqual(attention["project_scope"]["intervals"], 0)
        self.assertEqual(self.involvement()["detail"][0]["confirmed_attention_seconds"], 600)

    def test_open_overlapping_cancelled_unmatched_untrusted_and_unreferenced_bindings_are_rejected(self) -> None:
        t0 = self.day
        at = lambda minutes: t0 + dt.timedelta(minutes=minutes)
        overlap_a = {**attention_record(3, TIMER_PROJECT, "rework", at(30), at(45)), "event_id": interval_id(3)}
        overlap_b = {**attention_record(4, TIMER_PROJECT, "rework", at(40), at(50)), "event_id": interval_id(4)}
        cancelled = {**attention_record(5, TIMER_PROJECT, "rework", at(60), at(70), status="cancelled"), "event_id": interval_id(5)}
        self.raw_ledger(overlap_a, overlap_b, cancelled)
        self.timer(interval_id(6), at(80), 10)
        attention_ledger.start_timer(self.project_root, self.state_root, TIMER_PROJECT, "review", now=at(100), event_id=interval_id(7))
        rows = self.correction(t0)
        rows += [self.bind("req-parent", at(110), interval_id(3)),                        # overlapping
                 self.bind("req-parent", at(110), interval_id(5)),                        # cancelled
                 self.bind("req-parent", at(110), interval_id(7)),                        # open (still running)
                 self.bind("req-parent", at(110), interval_id(9)),                        # unmatched: no such interval
                 self.bind("req-parent", at(110), interval_id(6), origin="agent"),        # untrusted
                 self.bind("req-parent", at(110), interval_id(6), origin="watcher"),      # untrusted
                 self.bind("req-parent", at(110), interval_id(6), origin=None),           # no origin: untrusted
                 self.bind("req-parent", at(110), interval_id(6), intent=None),           # no request reference
                 self.bind("req-parent", at(110), interval_id(6), intent="intent-elsewhere"),
                 self.bind("req-parent", at(85), interval_id(6))]                         # attested before it stopped
        self.emit(rows)
        attention = self.involvement()["attention"]
        rejected = attention["references"]["rejected_by_reason"]
        self.assertEqual({k: v for k, v in rejected.items() if v}, {
            "overlapping": 1, "cancelled": 1, "open": 1, "unmatched": 1, "untrusted_reference": 3, "no_request_reference": 1,
            "unmatched_request_reference": 1, "not_contained": 1})
        self.assertEqual(attention["confirmed"], {"seconds": 0, "intervals": 0, "requests": 0})
        self.assertEqual(attention["coverage"]["requests_unknown"], 1)
        # The stopped interval named only by rejected references stays at project scope.
        self.assertEqual((attention["project_scope"]["intervals"], attention["project_scope"]["seconds"]), (1, 600))
        self.assertEqual(attention["project_scope"]["seconds_by_project"], {TIMER_PROJECT: 600})

    def test_project_only_and_overlapping_time_never_join_a_request(self) -> None:
        t0 = self.day
        # The interval sits inside the request's span, in the same project, with no producer reference.
        self.timer(interval_id(11), t0 + dt.timedelta(minutes=2), 10)
        self.emit(self.correction(t0))
        involvement = self.involvement()
        self.assertEqual(involvement["attention"]["confirmed"]["requests"], 0)
        self.assertEqual(involvement["attention"]["project_scope"]["intervals"], 1)
        self.assertIsNone(involvement["detail"][0]["confirmed_attention_seconds"])

    def test_one_interval_named_for_two_requests_is_ambiguous_and_an_orphan_has_no_request(self) -> None:
        t0 = self.day
        self.timer(interval_id(21), t0 + dt.timedelta(minutes=2), 10)
        rows = self.correction(t0) + self.correction(t0 + dt.timedelta(hours=3), intent="intent-s", outcome="req-second")
        rows += [self.bind("req-parent", t0 + dt.timedelta(minutes=30), interval_id(21)),
                 self.bind("req-second", t0 + dt.timedelta(hours=3, minutes=30), interval_id(21), intent="intent-s"),
                 self.ev("outcome.disposition", "orphan", t0 + dt.timedelta(minutes=40), disposition="active",
                         stopped_interval_id=interval_id(21), actor_origin="coordinator")]
        self.emit(rows)
        attention = self.involvement()["attention"]
        rejected = attention["references"]["rejected_by_reason"]
        self.assertEqual((rejected["ambiguous"], rejected["no_request"]), (2, 1))
        self.assertEqual(attention["confirmed"]["requests"], 0)

    def test_a_missing_or_unused_timer_stays_unknown_and_only_a_used_timer_measures_zero(self) -> None:
        t0 = self.day
        self.emit(self.correction(t0) + [self.bind("req-parent", t0 + dt.timedelta(minutes=30), interval_id(31))])
        unprovided = self.involvement(attention=None)["attention"]
        self.assertEqual(unprovided["status"], "not_provided")
        self.assertIsNone(unprovided["confirmed"]["seconds"])
        self.assertIsNone(unprovided["project_scope"])
        self.assertEqual(unprovided["references"]["rejected_by_reason"]["ledger_unavailable"], 1)
        unreadable = self.involvement(attention={"status": "unavailable", "reason": "ledger_permissions_invalid"})["attention"]
        self.assertEqual((unreadable["status"], unreadable["ledger"]["reason"]), ("unavailable", "ledger_permissions_invalid"))
        # The operator never ran the timer: no ledger records. Before the fix this was an observed zero.
        never = self.involvement()["attention"]
        self.assertEqual((never["status"], never["ledger"]["reason"], never["project_scope_reason"]),
                         ("not_observed", "no_timer_ledger", "no_timer_ledger"))
        self.assertIsNone(never["confirmed"]["seconds"])
        self.assertIsNone(never["project_scope"])
        self.assertEqual(never["references"]["rejected_by_reason"]["unmatched"], 1)
        # A ledger holding only a cancelled interval has no valid stopped interval: still unknown, with its own reason.
        self.raw_ledger({**attention_record(32, TIMER_PROJECT, "rework", t0 + dt.timedelta(minutes=40), t0 + dt.timedelta(minutes=50),
                                            status="cancelled"), "event_id": interval_id(32)})
        unused = self.involvement()["attention"]
        self.assertEqual((unused["status"], unused["ledger"]["reason"]), ("not_observed", "no_valid_stopped_interval"))
        self.assertIsNone(unused["confirmed"]["seconds"])
        self.assertIsNone(unused["project_scope"])
        # A used timer: a valid stopped interval no request names makes the unattested request a measured zero.
        self.timer(interval_id(33), t0 + dt.timedelta(minutes=60), 10)
        measured = self.involvement()["attention"]
        self.assertEqual((measured["status"], measured["project_scope_reason"]), ("observed", None))
        self.assertEqual(measured["confirmed"]["seconds"], 0)
        self.assertEqual((measured["project_scope"]["intervals"], measured["project_scope"]["seconds"]), (1, 600))
        self.assertEqual(measured["coverage"]["requests_unknown"], 1)

    def test_a_project_filter_keeps_project_scope_attention_to_its_linked_timer_code(self) -> None:
        t0 = self.day
        self.timer(interval_id(61), t0 + dt.timedelta(minutes=2), 10)
        attention_ledger.start_timer(self.project_root, self.state_root, "proj-public-b", "rework", now=t0 + dt.timedelta(minutes=20),
                                     event_id=interval_id(62))
        attention_ledger.stop_timer(self.state_root, now=t0 + dt.timedelta(minutes=25))
        self.emit(self.correction(t0) + [self.ev("outcome.started", "beta-run", t0 + dt.timedelta(minutes=30), parent_intent_id="intent-b",
                                                 project_id="project_beta")])
        whole = self.involvement()["attention"]
        self.assertEqual(whole["project_scope"]["seconds_by_project"], {TIMER_PROJECT: 600, "proj-public-b": 300})
        self.assertIsNone(whole["project_scope_filter"])
        # Without an explicit link a filtered read cannot place project-only timer time; before the fix it reported both projects.
        unlinked = self.involvement({"project_id": "project_private-name"})["attention"]
        self.assertIsNone(unlinked["project_scope"])
        self.assertEqual(unlinked["project_scope_reason"], "project_filter_not_linked")
        self.assertEqual(unlinked["project_scope_filter"], {"project_id": "project_private-name", "project_code_linked": False})
        self.store.execute("INSERT OR REPLACE INTO meta(key, value) VALUES('economics_project_links', ?)",
                           (json.dumps({"project_private-name": TIMER_PROJECT, "project_beta": "proj-public-b"}),))
        self.store.commit()
        alpha = self.involvement({"project_id": "project_private-name"})["attention"]
        self.assertEqual(alpha["project_scope"]["seconds_by_project"], {TIMER_PROJECT: 600})
        beta = self.involvement({"project_id": "project_beta"})["attention"]
        self.assertEqual(beta["project_scope"]["seconds_by_project"], {"proj-public-b": 300})

    def test_an_invalid_feedback_request_is_refused_alike_with_and_without_a_store_before_the_ledger_is_read(self) -> None:
        self.emit(self.correction(self.day))
        invalid = {"feedback": {"version": 2, "bogus": 1}}
        with mock.patch.object(consumer, "attention_evidence", side_effect=AssertionError("ledger read")) as evidence:
            stored = consumer.consumer_view(self.project_root, self.root / "state", invalid, now=self.now)["feedback"]
            absent = consumer.consumer_view(self.project_root, self.root / "absent", invalid, now=self.now)["feedback"]
        evidence.assert_not_called()
        self.assertEqual((stored["status"], stored["status_reasons"]), ("error", ["invalid_request"]))
        self.assertEqual(absent, stored)
        # A valid request without a store and a measured read report truncation in one shape.
        valid = {"feedback": {"version": 1}}
        unavailable = consumer.consumer_view(self.project_root, self.root / "absent", valid, now=self.now)["feedback"]
        measured = consumer.consumer_view(self.project_root, self.root / "state", valid, now=self.now)["feedback"]
        self.assertEqual(set(unavailable["truncation"]), set(measured["truncation"]))
        self.assertEqual((unavailable["truncation"]["total"], unavailable["truncation"]["omitted"]), (None, None))

    def test_the_binding_survives_ingestion_replay_and_reads_are_stable(self) -> None:
        t0 = self.day
        self.timer(interval_id(41), t0 + dt.timedelta(minutes=2), 10)
        rows = self.correction(t0) + [self.bind("req-parent", t0 + dt.timedelta(minutes=20), interval_id(41))]
        self.emit(rows)
        first = self.involvement()
        self.emit(list(reversed(rows)))
        self.assertEqual(self.involvement(), first)
        stored = [json.loads(text) for (text,) in self.store.execute("SELECT record_json FROM outcome_events")]
        self.assertEqual(sum(r.get("stopped_interval_id") == interval_id(41) for r in stored), 1)

    def test_every_involvement_metric_is_declared_and_the_view_is_private(self) -> None:
        import metric_catalog

        t0 = self.day
        self.timer(interval_id(51), t0 + dt.timedelta(minutes=2), 10)
        self.emit(self.correction(t0) + [self.bind("req-parent", t0 + dt.timedelta(minutes=20), interval_id(51))])
        involvement = self.involvement()
        catalog = {row["metric_id"]: row for row in metric_catalog.catalog_rows()}
        for metric_id in involvement["metric_ids"].values():
            row = catalog[metric_id]
            self.assertEqual(row["surface"], "machine-only")
            self.assertTrue(row["unit"] and row["sources"] and row["caveats"])
            # AT15 retired the interventions and confirmed attention (version 2); observed timing stays version 1.
            self.assertTrue(row["derivation"].startswith(f"Version {involvement['metric_versions'][metric_id]}."), metric_id)
        text = json.dumps(involvement, default=str)
        self.assertNotIn(str(self.state_root), text)
        self.assertNotIn(str(self.receipts), text)
        public, _local = outcomes.public_rows(self.store)
        public_text = json.dumps(public)
        for private in (interval_id(51), "intent-r-fix", "correction", "req-parent-c1"):
            self.assertNotIn(private, public_text)

    def test_without_the_feedback_scope_the_consumer_reads_no_bindings(self) -> None:
        with mock.patch.object(consumer, "attention_evidence", side_effect=AssertionError("read")) as evidence:
            view = consumer.consumer_view(self.project_root, self.root / "state", {}, now=self.now)
        evidence.assert_not_called()
        self.assertNotIn("feedback", view)
        no_store = consumer.consumer_view(self.project_root, self.root / "absent", {"feedback": {"version": 1}}, now=self.now)
        self.assertIsNone(no_store["feedback"]["involvement"])



# --------------------------------------------------------------------------- AT05 result evidence
SECRET_PROSE = "SENTINEL-PROSE-the-operator-wrote-this-feedback"


class ResultEvidenceCase(RequestLineageCase):
    """Synthetic receipts through the real receipt path into an isolated store; every stage is an independent fact."""

    def evidence(self, request: dict | None = None, **kwargs) -> dict:
        view = self.read(request, **kwargs)
        self.assertIn("result_evidence", view, "the feedback read has no result evidence matrix")
        return view["result_evidence"]

    def row(self, view: dict, request_id: str) -> dict:
        return next(row for row in view["detail"] if row["request_id"] == request_id)

    def report(self, t0: dt.datetime, outcome: str = "rep-1", intent: str = "intent-rep", *, verified: bool = True) -> list[dict]:
        """A report produced as version v1 and, when ``verified``, delivered under a linked owner task."""
        rows = [
            self.ev("outcome.started", outcome, t0, parent_intent_id=intent, attempt_id="att-1"),
            self.ev("result.produced", outcome, t0 + dt.timedelta(minutes=5), status="succeeded", result_version="v1"),
        ]
        if verified:
            rows.append(timing(self.next_seq(), outcome, t0, t0 + dt.timedelta(minutes=10), "verified"))
        return rows

    def review(self, outcome: str, at: dt.datetime, verdict: str, feedback_id: str, *, version: str | None = "v1",
               basis: str = "human", origin: str | None = "human-authenticated", **extra) -> dict:
        fields = {"verdict": verdict, "acceptance_basis": basis, "feedback_id": feedback_id, **extra}
        if version:
            fields["result_version"] = version
        if origin:
            fields["actor_origin"] = origin
        return self.ev("review.recorded", outcome, at, **fields)

    def used(self, outcome: str, at: dt.datetime, use_id: str = "use-1", **extra) -> dict:
        return self.ev("phase.changed", outcome, at, observed_use="used", use_id=use_id, actor_origin="agent", **extra)

    def assertHorizonMatchesFullPass(self) -> None:
        """AT11 drift guard: each outcome's horizon classification equals the whole performance pass at that cutoff."""
        with outcome_quality.read_scope(self.store):
            found, _decided = outcome_quality.lineage(self.store, self.now)
            keys = sorted(found)
            seen = 0
            for cutoff in sorted({at for item in found.values() for at, _r in item["timed_rows"]} | {self.now}):
                full = outcome_quality.performance_rows(self.store, cutoff)
                owners = execution_timing.owner_outcomes(self.store, cutoff)
                performance, timed_owners, items = outcome_quality._horizon_evidence(self.store, keys, found, cutoff, self.now)
                with self.subTest(cutoff=zulu(cutoff)):
                    self.assertEqual(performance, {key[1]: full[key[1]] for key in keys if key[1] in full})
                    seen += len(timed_owners)
                    for key, owner in timed_owners.items():
                        self.assertEqual(owner, owners.get(key), key)
                    for key in keys:
                        self.assertTrue(items[key]["attempts"] <= found[key]["attempts"])
            self.assertTrue(seen)  # the fixture exercises owner evidence, so equal empty results cannot pass by accident

    def assertMatrixReconciles(self, view: dict) -> None:
        eligible = view["eligible"]
        self.assertEqual(view["population"], eligible + view["excluded"])
        for name, fact in view["facts"].items():
            self.assertEqual(sum(fact["by_state"].values()), eligible, name)
            self.assertEqual(fact["requests_observed"] + fact["requests_unknown"], eligible, name)
        totals = view["totals"]
        self.assertEqual(totals["reviewed"] + totals["unanswered"], eligible)
        self.assertEqual(sum(view["delivery"]["outcomes_by_state"].values()), view["delivery"]["outcomes"])


class ResultEvidenceStageTests(ResultEvidenceCase):
    def test_a_delivered_unreviewed_report_that_is_later_used_shows_delivery_and_use_but_no_verdict_or_value(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [self.used("rep-1", t0 + dt.timedelta(hours=3))])
        view = self.evidence()
        self.assertEqual(view["status"], "observed")
        self.assertEqual(view["eligible"], 1)
        row = self.row(view, "intent-rep")
        self.assertEqual(row["delivered"]["state"], "verified")
        self.assertEqual(row["delivered"]["basis"], "linked_task")
        self.assertEqual(row["produced"]["state"], "observed")
        self.assertEqual(row["produced"]["versions"], ["v1"])
        self.assertEqual(row["used"]["state"], "used")
        # Use alone establishes neither acceptance nor value: the verdict is unanswered and benefit unknown.
        self.assertEqual(row["accepted"]["state"], "unanswered")
        self.assertEqual(row["needs_changes"]["state"], "not_observed")
        self.assertEqual(row["benefit"]["state"], "unknown")
        totals = view["totals"]
        self.assertEqual((totals["eligible"], totals["reviewed"], totals["known_used"], totals["explicit_benefit"], totals["unanswered"]),
                         (1, 0, 1, 0, 1))
        self.assertEqual(totals["accepted"], 0)
        self.assertFalse(view["funnel_inferred"])
        self.assertMatrixReconciles(view)

    def test_use_without_delivery_and_an_unauthenticated_benefit_claim_establish_only_use(self) -> None:
        t0 = self.day
        self.emit(self.report(t0, verified=False) + [
            self.used("rep-1", t0 + dt.timedelta(hours=1), benefit="stated"),
            self.ev("feedback.recorded", "rep-1", t0 + dt.timedelta(hours=2), feedback_id="fb-anon", benefit="stated"),
        ])
        row = self.row(self.evidence(), "intent-rep")
        self.assertEqual(row["used"]["state"], "used")
        self.assertEqual(row["delivered"]["state"], "missing_link")
        self.assertEqual(row["accepted"]["state"], "unanswered")
        self.assertEqual(row["benefit"]["state"], "unauthenticated")
        view = self.evidence()
        self.assertEqual(view["totals"]["explicit_benefit"], 0)
        self.assertEqual(view["totals"]["known_used"], 1)
        self.assertMatrixReconciles(view)

    def test_an_explicit_authenticated_benefit_counts_separately_from_acceptance(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [
            self.ev("feedback.recorded", "rep-1", t0 + dt.timedelta(hours=2), feedback_id="fb-1", benefit="stated",
                    actor_origin="human-authenticated"),
        ])
        view = self.evidence()
        row = self.row(view, "intent-rep")
        self.assertEqual(row["benefit"]["state"], "stated")
        self.assertEqual(row["accepted"]["state"], "unanswered")
        self.assertEqual(row["used"]["state"], "unknown")
        self.assertEqual((view["totals"]["explicit_benefit"], view["totals"]["reviewed"], view["totals"]["known_used"]), (1, 0, 0))

    def test_automated_checks_and_a_draft_are_neither_delivery_nor_acceptance(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "draft-1", t0, parent_intent_id="intent-draft", attempt_id="att-1"),
            self.ev("result.produced", "draft-1", t0 + dt.timedelta(minutes=2), status="draft", result_version="d1"),
            self.ev("check.result", "draft-1", t0 + dt.timedelta(minutes=3), status="passed", result_version="d1"),
        ])
        view = self.evidence()
        row = self.row(view, "intent-draft")
        self.assertEqual(row["produced"]["state"], "observed")
        self.assertEqual(row["verified"]["state"], "passed")
        self.assertEqual(row["verified"]["basis"], "automated_check")
        self.assertEqual(row["delivered"]["state"], "missing_link")
        self.assertEqual(row["accepted"]["state"], "unanswered")
        self.assertEqual(view["facts"]["verified"]["by_state"]["passed"], 1)
        self.assertMatrixReconciles(view)

    def test_a_failed_check_after_a_pass_is_the_latest_verification(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [
            self.ev("check.result", "rep-1", t0 + dt.timedelta(minutes=6), status="passed"),
            self.ev("check.result", "rep-1", t0 + dt.timedelta(minutes=7), status="failed"),
        ])
        row = self.row(self.evidence(), "intent-rep")
        self.assertEqual(row["verified"]["state"], "failed")
        self.assertEqual(row["delivered"]["state"], "verified")

    def test_an_acknowledgment_without_delivery_evidence_stays_unknown_delivery(self) -> None:
        t0 = self.day
        self.emit(self.report(t0, verified=False) + [
            self.ev("publication.result", "rep-1", t0 + dt.timedelta(minutes=8), status="succeeded", effect_id="eff-1",
                    destination_digest=digest("dest")),
        ])
        view = self.evidence()
        row = self.row(view, "intent-rep")
        self.assertEqual(row["delivered"]["state"], "missing_link")
        self.assertTrue(row["delivered"]["acknowledged_without_verified_delivery"])
        self.assertEqual(view["delivery"]["acknowledged_without_verified_delivery"], 1)
        self.assertEqual(view["facts"]["delivered"]["by_state"]["verified"], 0)


class ResultEvidenceVerdictTests(ResultEvidenceCase):
    def test_unauthenticated_and_machine_recorded_verdicts_are_not_counted(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [
            self.review("rep-1", t0 + dt.timedelta(hours=1), "accepted", "fb-anon", origin=None),
            self.review("rep-1", t0 + dt.timedelta(hours=2), "accepted", "fb-agent", origin="agent"),
            self.review("rep-1", t0 + dt.timedelta(hours=3), "accepted", "fb-recorded", basis="review-recorded"),
        ])
        view = self.evidence()
        row = self.row(view, "intent-rep")
        self.assertEqual(row["accepted"]["state"], "unanswered")
        verdicts = view["verdicts"]
        self.assertEqual(verdicts["authenticated"], 0)
        self.assertEqual(verdicts["not_counted_by_reason"], {"basis_not_human": 1, "no_actor_origin": 1, "non_human_origin": 1})
        self.assertEqual(view["totals"]["reviewed"], 0)
        self.assertMatrixReconciles(view)

    def test_duplicate_feedback_counts_once(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [
            self.review("rep-1", t0 + dt.timedelta(hours=1), "accepted", "fb-1"),
            self.review("rep-1", t0 + dt.timedelta(hours=1, minutes=1), "accepted", "fb-1"),
        ])
        view = self.evidence()
        self.assertEqual(view["verdicts"]["authenticated"], 1)
        self.assertEqual(view["verdicts"]["receipts"], 2)
        self.assertEqual(view["verdicts"]["duplicate_receipts"], 1)
        self.assertEqual((view["totals"]["reviewed"], view["totals"]["accepted"]), (1, 1))

    def test_changes_requested_stays_visible_beside_the_delivery(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [self.review("rep-1", t0 + dt.timedelta(hours=1), "needs-changes", "fb-1")])
        view = self.evidence()
        row = self.row(view, "intent-rep")
        self.assertEqual(row["delivered"]["state"], "verified")
        self.assertEqual(row["needs_changes"]["state"], "observed")
        self.assertEqual(row["accepted"]["state"], "needs-changes")
        self.assertEqual((view["totals"]["reviewed"], view["totals"]["accepted"], view["totals"]["needs_changes"]), (1, 0, 1))

    def test_a_verdict_on_a_newer_version_supersedes_and_keeps_the_earlier_snapshot(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [
            self.review("rep-1", t0 + dt.timedelta(hours=1), "needs-changes", "fb-1", version="v1"),
            self.ev("result.produced", "rep-1", t0 + dt.timedelta(hours=2), status="succeeded", result_version="v2"),
            self.review("rep-1", t0 + dt.timedelta(hours=3), "accepted", "fb-2", version="v2"),
        ])
        view = self.evidence()
        row = self.row(view, "intent-rep")
        self.assertEqual(row["produced"]["versions"], ["v1", "v2"])
        self.assertEqual(row["accepted"]["state"], "accepted")
        self.assertEqual(row["accepted"]["version"], "v2")
        self.assertEqual(row["needs_changes"]["state"], "observed")
        self.assertEqual([(s["version"], s["verdict"], s["status"]) for s in row["verdict_history"]],
                         [("v1", "needs-changes", "superseded"), ("v2", "accepted", "current")])
        self.assertEqual(view["verdicts"]["superseded"], 1)
        self.assertEqual(view["verdicts"]["conflicts"], 0)

    def test_disagreeing_verdicts_on_one_version_are_a_conflict_not_a_supersession(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [
            self.review("rep-1", t0 + dt.timedelta(hours=1), "accepted", "fb-1"),
            self.review("rep-1", t0 + dt.timedelta(hours=2), "needs-changes", "fb-2"),
        ])
        view = self.evidence()
        row = self.row(view, "intent-rep")
        self.assertEqual(row["accepted"]["state"], "conflicting")
        self.assertEqual(row["accepted"]["version"], "v1")
        self.assertEqual((view["verdicts"]["conflicts"], view["verdicts"]["superseded"]), (1, 0))
        self.assertEqual(view["verdicts"]["conflicting_versions"][0]["version"], "v1")
        self.assertEqual(view["totals"]["accepted"], 0)
        self.assertEqual(view["totals"]["reviewed"], 1)

    def test_a_late_review_of_an_earlier_version_does_not_supersede_the_newer_verdict(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [
            self.ev("result.produced", "rep-1", t0 + dt.timedelta(hours=1), status="succeeded", result_version="v2"),
            self.review("rep-1", t0 + dt.timedelta(hours=2), "accepted", "fb-2", version="v2"),
            self.review("rep-1", t0 + dt.timedelta(hours=3), "needs-changes", "fb-1", version="v1"),
        ])
        row = self.row(self.evidence(), "intent-rep")
        self.assertEqual((row["accepted"]["state"], row["accepted"]["version"]), ("accepted", "v2"))
        self.assertEqual([s["status"] for s in row["verdict_history"]], ["superseded", "current"])

    def test_late_reviews_join_later_reads_without_rewriting_an_earlier_cutoff(self) -> None:
        # A window that closed yesterday, so the cutoff after it is always in the past whatever the clock says.
        end_day = self.today - dt.timedelta(days=1)
        window_end = local_start(end_day)
        bounds = {"end": end_day.isoformat()}
        t0 = window_end - dt.timedelta(hours=6)
        self.emit(self.report(t0))
        cutoff = window_end + dt.timedelta(hours=2)
        first = self.evidence({**bounds, "as_of": zulu(cutoff)})
        # A review timed after the window but before the cutoff joins the request; one after the cutoff does not.
        self.emit([self.review("rep-1", window_end + dt.timedelta(minutes=30), "accepted", "fb-late")])
        again = self.evidence({**bounds, "as_of": zulu(cutoff)})
        self.assertEqual(self.row(again, "intent-rep")["accepted"]["state"], "accepted")
        self.assertEqual(again["verdicts"]["after_window"], 1)
        self.assertEqual(self.row(first, "intent-rep")["accepted"]["state"], "unanswered")
        self.emit([self.review("rep-1", window_end + dt.timedelta(hours=3), "needs-changes", "fb-later", version="v1")])
        pinned = self.evidence({**bounds, "as_of": zulu(cutoff)})
        self.assertEqual(pinned["totals"], again["totals"])
        self.assertEqual(pinned["detail"], again["detail"])
        later = self.evidence(bounds)
        self.assertEqual(self.row(later, "intent-rep")["accepted"]["state"], "conflicting")

    def test_a_project_only_review_stays_at_project_scope(self) -> None:
        t0 = self.day
        project_review = self.review("rep-1", t0 + dt.timedelta(hours=1), "accepted", "fb-project")
        del project_review["outcome_id"]
        self.emit(self.report(t0) + [project_review])
        view = self.evidence()
        self.assertEqual(self.row(view, "intent-rep")["accepted"]["state"], "unanswered")
        self.assertEqual(view["totals"]["reviewed"], 0)
        self.assertEqual(view["verdicts"]["authenticated"], 0)
        # It is stored, joins no request, and is not counted by this read (it is outside the shared receipt pass).
        stored = self.store.execute("SELECT count(*) FROM outcome_events WHERE outcome_id IS NULL AND kind='review.recorded'").fetchone()[0]
        self.assertEqual(stored, 1)
        self.assertEqual(view["project_scope"]["reason"], "outside_the_shared_receipt_pass")
        self.assertIsNone(view["project_scope"]["reviews"])

    def test_corrections_and_feedback_identities_are_deduplicated(self) -> None:
        t0 = self.day
        fix = dict(command_id="cmd-fix", action="correct", actor_origin="human-authenticated", parent_intent_id="intent-fix",
                   intervention_category="correction")
        self.emit(self.report(t0) + [
            self.ev("human.intervention", "rep-1", t0 + dt.timedelta(hours=1), **fix),
            self.ev("human.intervention", "rep-1", t0 + dt.timedelta(hours=1, minutes=1), **fix),
            self.ev("feedback.recorded", "rep-1", t0 + dt.timedelta(hours=2), feedback_id="fb-9", actor_origin="human-authenticated"),
            self.ev("feedback.recorded", "rep-1", t0 + dt.timedelta(hours=2, minutes=1), feedback_id="fb-9", actor_origin="human-authenticated"),
        ])
        view = self.evidence()
        row = self.row(view, "intent-rep")
        self.assertEqual((row["corrections"], row["feedback"]), (1, 1))
        # A correction is not a verdict and never becomes needs-changes.
        self.assertEqual(row["needs_changes"]["state"], "not_observed")
        self.assertEqual(view["totals"]["corrections"], 1)
        self.assertEqual(view["totals"]["feedback"], 1)

    def test_raw_feedback_text_never_leaves_the_producer(self) -> None:
        t0 = self.day
        prose = self.review("rep-1", t0 + dt.timedelta(hours=1), "needs-changes", "fb-1")
        prose.update({"comment": SECRET_PROSE, "text": SECRET_PROSE, "feedback_text": SECRET_PROSE})
        note = self.ev("feedback.recorded", "rep-1", t0 + dt.timedelta(hours=2), feedback_id="fb-2", body=SECRET_PROSE,
                       actor_origin="human-authenticated", benefit=SECRET_PROSE)
        self.emit(self.report(t0) + [prose, note])
        stored = "\n".join(row[0] for row in self.store.execute("SELECT record_json FROM outcome_events"))
        self.assertNotIn(SECRET_PROSE, stored)
        view = self.read()
        self.assertNotIn(SECRET_PROSE, json.dumps(view, default=str))
        # An invalid benefit value is dropped at ingestion: the benefit is unknown, not stated.
        self.assertEqual(self.row(view["result_evidence"], "intent-rep")["benefit"]["state"], "unknown")


class ResultEvidenceDeliveryTests(ResultEvidenceCase):
    def test_delivery_states_reconcile_separately_and_a_repair_keeps_the_original_failure(self) -> None:
        t0 = self.day
        hour = lambda n: t0 + dt.timedelta(hours=n)
        start_only = timing(self.next_seq(), "open-1", hour(6), hour(7), "verified")
        del start_only["end_at"], start_only["terminal_state"]
        start_only["at"] = zulu(hour(6))
        conflicting = [timing(self.next_seq(), "conf-1", hour(8), hour(9), "verified"),
                       {**timing(self.next_seq(), "conf-1", hour(8), hour(9), "verified"), "task_id": "task-other"}]
        self.emit([
            # clean delivery
            self.ev("outcome.started", "clean-1", hour(0), parent_intent_id="i-clean", attempt_id="a1"),
            timing(self.next_seq(), "clean-1", hour(0), hour(1), "verified"),
            # confirmed failure
            self.ev("outcome.started", "fail-1", hour(1), parent_intent_id="i-fail", attempt_id="a1"),
            timing(self.next_seq(), "fail-1", hour(1), hour(2), "failed"),
            # stop
            self.ev("outcome.started", "stop-1", hour(2), parent_intent_id="i-stop", attempt_id="a1"),
            timing(self.next_seq(), "stop-1", hour(2), hour(3), "stopped"),
            # exact repair of a confirmed failure
            self.ev("outcome.started", "orig-1", hour(3), parent_intent_id="i-repair", attempt_id="a1"),
            timing(self.next_seq(), "orig-1", hour(3), hour(4), "failed"),
            self.ev("outcome.started", "fix-1", hour(4), repair_of="orig-1", attempt_id="a1"),
            timing(self.next_seq(), "fix-1", hour(4), hour(5), "verified"),
            # missing link
            self.ev("outcome.started", "miss-1", hour(5), parent_intent_id="i-miss", attempt_id="a1"),
            # missing boundary
            self.ev("outcome.started", "open-1", hour(6), parent_intent_id="i-open", attempt_id="a1"),
            start_only,
            # ambiguous multiple attempts without a task link: the single-attempt fallback cannot apply
            self.ev("outcome.started", "multi-1", hour(7), parent_intent_id="i-multi", attempt_id="a1"),
            self.ev("session.bound", "multi-1", hour(7), attempt_id="a1", vendor="openai", native_session_id="s1"),
            self.ev("session.bound", "multi-1", hour(7), attempt_id="a2", vendor="openai", native_session_id="s2"),
            # conflicting delivery links
            self.ev("outcome.started", "conf-1", hour(8), parent_intent_id="i-conf", attempt_id="a1"),
            *conflicting,
        ])
        view = self.evidence()
        state = {row["request_id"]: row["delivered"]["state"] for row in view["detail"]}
        self.assertEqual(state, {"i-clean": "verified", "i-fail": "failed", "i-stop": "stopped", "i-repair": "verified",
                                 "i-miss": "missing_link", "i-open": "missing_boundary", "i-multi": "ambiguous_attempts",
                                 "i-conf": "conflicting_link"})
        repair = self.row(view, "i-repair")["delivered"]
        self.assertTrue(repair["repaired"])
        self.assertEqual(repair["failed_outcomes"], 1)
        delivery = view["delivery"]
        self.assertEqual(delivery["outcomes"], 9)
        self.assertEqual(delivery["outcomes_by_state"]["failed"], 2)
        self.assertEqual(delivery["outcomes_by_state"]["repaired"], 1)
        self.assertEqual(delivery["original_failures_preserved"], 1)
        self.assertEqual(view["facts"]["delivered"]["by_state"]["verified"], 2)
        self.assertMatrixReconciles(view)
        # The matrix sits beside the legacy projection; it never changes it.
        legacy = outcome_quality.performance_rows(self.store, self.now)
        self.assertEqual(legacy["fix-1"]["status"], "repaired")
        self.assertEqual(legacy["orig-1"]["status"], "failed")
        self.assertEqual(legacy["multi-1"]["reason"], "missing_delivery_link")
        self.assertEqual(legacy["conf-1"]["reason"], "conflicting_delivery_link")
        self.assertHorizonMatchesFullPass()

    def test_an_exact_oa_run_proof_is_named_as_its_basis(self) -> None:
        t0 = self.day
        commit = "c" * 40
        run = lambda kind, minute, **extra: receipt(self.next_seq(), kind, "run-1", **{
            "at": zulu(t0 + dt.timedelta(minutes=minute)), "outcome_kind": "implementation", "measurement_version": 2,
            "attempt_id": "att-run", "native_session_id": "sess-run", **extra})
        self.emit([
            run("outcome.started", 0, attempt_id=None, native_session_id=None, parent_intent_id="i-run"),
            run("session.bound", 1),
            run("result.produced", 2, status="succeeded", commit=commit),
            run("check.result", 3, status="succeeded", commit=commit),
            run("outcome.disposition", 4, disposition="satisfied"),
        ])
        row = self.row(self.evidence(), "i-run")
        self.assertEqual((row["delivered"]["state"], row["delivered"]["basis"]), ("verified", "oa_run_proof"))
        self.assertEqual(row["verified"]["state"], "passed")
        self.assertEqual(row["produced"]["versions"], [commit])
        # A second outcome proving the same attempt later makes the attempt prove neither, only from that time on.
        self.emit([receipt(self.next_seq(), kind, "run-2", **{
            "at": zulu(t0 + dt.timedelta(minutes=minute)), "outcome_kind": "implementation", "measurement_version": 2,
            "attempt_id": "att-run", "native_session_id": "sess-run", **extra}) for kind, minute, extra in (
                ("outcome.started", 10, {"attempt_id": None, "native_session_id": None, "parent_intent_id": "i-run-2"}),
                ("session.bound", 11, {}), ("result.produced", 12, {"status": "succeeded", "commit": commit}),
                ("check.result", 13, {"status": "succeeded", "commit": commit}), ("outcome.disposition", 14, {"disposition": "satisfied"}))])
        self.assertHorizonMatchesFullPass()
        with outcome_quality.read_scope(self.store):
            found, _decided = outcome_quality.lineage(self.store, self.now)
            early = outcome_quality._horizon_evidence(self.store, [("obsidian-agent", "run-1")], found, t0 + dt.timedelta(minutes=5), self.now)
        self.assertEqual((early[0]["run-1"]["status"], early[1][("obsidian-agent", "run-1")]["basis"]), ("delivered", "oa_run_proof"))
        self.assertEqual(outcome_quality.performance_rows(self.store, self.now)["run-1"]["status"], "unknown")

    def test_two_versions_of_one_result_are_one_request_with_two_versions(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [
            self.ev("result.produced", "rep-1", t0 + dt.timedelta(minutes=7), status="succeeded", result_version="v2"),
            self.ev("result.produced", "rep-1", t0 + dt.timedelta(minutes=8), status="succeeded", result_version="v2"),
        ])
        view = self.evidence()
        self.assertEqual(view["eligible"], 1)
        row = self.row(view, "intent-rep")
        self.assertEqual(row["produced"]["versions"], ["v1", "v2"])
        self.assertEqual(view["facts"]["produced"]["versions"], 2)

    def test_legacy_performance_totals_and_utc_dates_are_unchanged_by_reviews_use_and_benefit(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + self.report(t0, "rep-2", "intent-2", verified=False))
        with outcome_quality.read_scope(self.store):
            before = outcome_quality.quality_view(self.store, now=self.now)
        self.emit([
            self.review("rep-1", t0 + dt.timedelta(hours=1), "needs-changes", "fb-1"),
            self.used("rep-2", t0 + dt.timedelta(hours=2)),
            self.ev("feedback.recorded", "rep-1", t0 + dt.timedelta(hours=3), feedback_id="fb-2", benefit="stated",
                    actor_origin="human-authenticated"),
        ])
        with outcome_quality.read_scope(self.store):
            after = outcome_quality.quality_view(self.store, now=self.now)
            self.read()
        self.assertEqual(after["performance"], before["performance"])
        self.assertEqual(after["performance_outcomes"], before["performance_outcomes"])
        self.assertEqual({row["outcome_id"]: row["date"] for row in after["performance_outcomes"]},
                         {row["outcome_id"]: row["date"] for row in before["performance_outcomes"]})
        rep1 = next(row for row in after["performance_outcomes"] if row["outcome_id"] == "rep-1")
        self.assertEqual(rep1["date"], (t0 + dt.timedelta(minutes=10)).astimezone(UTC).date().isoformat())

    def test_the_matrix_uses_the_request_lineage_population(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + self.report(t0 + dt.timedelta(hours=1), "rep-2", "intent-2") + [
            self.ev("outcome.started", "orphan-1", t0, attempt_id="a1")])
        view = self.read()
        matrix, lineage = view["result_evidence"], view["request_lineage"]
        self.assertEqual((matrix["eligible"], matrix["requests_digest"]), (lineage["eligible"], lineage["requests_digest"]))
        self.assertEqual(matrix["outcomes_without_request"], 1)
        limited = self.evidence({"detail_limit": 1})
        self.assertEqual(limited["truncation"], {"total": 2, "shown": 1, "omitted": 1, "limit": 1,
                                                 "order": "anchor_at descending, then producer and request_id ascending"})
        self.assertEqual(limited["totals"], matrix["totals"])


class ResultEvidenceConsumerTests(ResultEvidenceCase):
    def test_default_reads_do_not_carry_the_matrix_and_unmeasured_reads_are_null(self) -> None:
        self.assertIsNone(consumer.feedback_unavailable(self.now, "no-store")["result_evidence"])
        with outcome_quality.read_scope(self.store):
            self.store.execute("DELETE FROM runs")
            self.store.commit()
            view = outcome_quality.feedback_view(self.store, {"version": 1}, now=self.now)
        self.assertIsNone(view["result_evidence"])
        catalog = {row["metric_id"] for row in metric_catalog.catalog_rows()}
        for metric in outcome_quality.RESULT_EVIDENCE_METRICS.values():
            self.assertIn(metric, catalog)


class ResultEvidenceSeamTests(ResultEvidenceCase):
    """Corrections, filters and totals that AT05 shares with the other request sections."""

    def test_a_shared_correction_intent_counts_for_neither_request_in_both_sections(self) -> None:
        t0 = self.day
        fix = dict(action="correct", actor_origin="human-authenticated", parent_intent_id="intent-fix", intervention_category="correction")
        rows = self.report(t0, "rep-1", "intent-a") + self.report(t0 + dt.timedelta(hours=2), "rep-2", "intent-b")
        rows += [self.ev("human.intervention", "rep-1", t0 + dt.timedelta(hours=1), command_id="cmd-1", **fix),
                 self.ev("human.intervention", "rep-2", t0 + dt.timedelta(hours=3), command_id="cmd-2", **fix)]
        self.emit(rows)
        view = self.read()
        interventions, totals = view["involvement"]["interventions"], view["result_evidence"]["totals"]
        # Before the fix AT05 counted the one correction intent as a correction of each request (2) while AT04 counted it
        # for neither. Both now count it for neither and report it as shared once per request that names it.
        self.assertEqual((interventions["by_category"]["correction"], interventions["interventions_in_multiple_requests"]), (0, 2))
        self.assertEqual((totals["corrections"], totals["corrections_in_multiple_requests"]), (0, 2))

    def test_a_correction_with_conflicting_origins_is_counted_in_neither_section(self) -> None:
        t0 = self.day
        rows = self.report(t0, "rep-1", "intent-a")
        rows += [self.ev("human.intervention", "rep-1", t0 + dt.timedelta(hours=1), command_id="cmd-split", actor_origin="human-authenticated",
                         parent_intent_id="intent-fix", intervention_category="correction"),
                 self.ev("human.intervention", "rep-1", t0 + dt.timedelta(hours=1, minutes=1), command_id="cmd-split", actor_origin="agent",
                         parent_intent_id="intent-fix", intervention_category="correction")]
        self.emit(rows)
        view = self.read()
        interventions = view["involvement"]["interventions"]
        self.assertEqual(interventions["commands"]["conflicting_origin"], 1)
        self.assertEqual(view["result_evidence"]["totals"]["corrections"], interventions["by_category"]["correction"])
        self.assertEqual(view["result_evidence"]["totals"]["corrections"], 0)

    def test_a_project_filter_keeps_another_projects_outcome_facts_out_of_the_request_sections(self) -> None:
        t0 = self.day
        self.emit([
            self.ev("outcome.started", "a-root", t0, parent_intent_id="intent-x", project_id="project_alpha", attempt_id="a1"),
            timing(self.next_seq(), "a-root", t0, t0 + dt.timedelta(minutes=30), "failed"),
            self.ev("outcome.started", "b-child", t0 + dt.timedelta(minutes=5), parent_intent_id="intent-x", parent_outcome_id="a-root",
                    child_kind="delegated", project_id="project_beta", attempt_id="b1"),
            timing(self.next_seq(), "b-child", t0 + dt.timedelta(minutes=5), t0 + dt.timedelta(minutes=50), "verified"),
        ])
        alpha, beta, whole = self.read({"project_id": "project_alpha"}), self.read({"project_id": "project_beta"}), self.read()
        # Before the fix the alpha read counted project_beta's child and its verified delivery.
        self.assertEqual((alpha["request_lineage"]["identities"]["outcomes"], alpha["first_seen_outcomes"]["eligible"]), (1, 1))
        self.assertEqual(alpha["result_evidence"]["facts"]["delivered"]["by_state"]["verified"], 0)
        self.assertEqual(alpha["request_lineage"]["filter"]["outcomes_outside_filter"], 1)
        self.assertEqual(beta["result_evidence"]["facts"]["delivered"]["by_state"]["verified"], 1)
        # The request keeps its whole anchor, so each filtered read and the unfiltered read count the same one request.
        self.assertEqual([v["request_lineage"]["eligible"] for v in (alpha, beta, whole)], [1, 1, 1])
        self.assertEqual(whole["request_lineage"]["identities"]["outcomes"], 2)

    def test_totals_are_integer_counts_for_a_single_request(self) -> None:
        t0 = self.day
        self.emit(self.report(t0) + [self.review("rep-1", t0 + dt.timedelta(hours=1), "accepted", "fb-1")])
        view = self.evidence()
        for key, value in view["totals"].items():
            if key != "basis":
                self.assertIs(type(value), int, key)
        self.assertIs(type(view["delivery"]["acknowledged_without_verified_delivery"]), int)
        self.assertNotIn("true", json.dumps(view["totals"]))


# --------------------------------------------------------------------------- AT07 matched-period comparison
# Moving dates: the change is 40 Chicago dates before today, so both 28-date windows are complete and mature at the read.


class MatchedComparisonCase(InvolvementCase):
    """Synthetic requests on both sides of a declared change, through the real receipt path into an isolated store."""

    def setUp(self) -> None:
        super().setUp()
        self.change_day = self.today - dt.timedelta(days=40)
        self.change_at = local_start(self.change_day) + dt.timedelta(hours=15)
        self.first = {"before": self.change_day - dt.timedelta(days=28), "after": self.change_day + dt.timedelta(days=1)}
        # Both receipt roots exist, so source coverage is complete unless a test says otherwise.
        self.other.mkdir(parents=True, exist_ok=True)

    def move_change(self, day: dt.date) -> None:
        self.change_day = day
        self.change_at = local_start(day) + dt.timedelta(hours=15)
        self.first = {"before": day - dt.timedelta(days=28), "after": day + dt.timedelta(days=1)}

    def anchor(self, side: str, index: int, hour: int = 10) -> dt.datetime:
        return local_start(self.first[side] + dt.timedelta(days=index % 28)) + dt.timedelta(hours=hour, minutes=index // 28)

    def usage_session(self, sid: str, tokens: int, start: dt.datetime, end: dt.datetime) -> None:
        """A collected provider session (whole-session usage) bound to exactly one outcome by its receipts."""
        classes = {key: 0 for key in observatory.TOKEN_COLUMNS}
        classes["input_tokens"], classes["output_tokens"] = tokens - tokens // 10, tokens // 10
        self.store.execute(
            "INSERT INTO sessions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
            (observatory.session_key("openai", sid), sid, f"pub-{sid}", "openai", "wsl", "proj", "proj", None, "registered", None, None,
             zulu(start), zulu(end), "correlated", "registered", "[]", json.dumps(classes), 0.0, tokens, 1, None, zulu(end)))
        self.store.commit()

    def work(self, rid: str, side: str, index: int, *, family: str = "implementation", delivered: bool | None = True,
             definition: str | None = None, tokens: int | None = None, after: dt.timedelta = dt.timedelta(hours=2),
             anchor: dt.datetime | None = None) -> list[dict]:
        """One request (one outcome, one attempt) on ``side``; delivered, failed (False) or without a delivery link (None)."""
        t0 = anchor or self.anchor(side, index)
        outcome = f"out-{rid}"
        extra = {}
        if tokens is not None:
            extra["native_session_id"] = f"sess-{rid}"
            self.usage_session(f"sess-{rid}", tokens, t0 + dt.timedelta(minutes=1), t0 + dt.timedelta(minutes=30))
        rows = [self.ev("outcome.started", outcome, t0, parent_intent_id=f"intent-{rid}", attempt_id="att-1", actor_origin="agent",
                        workflow_identity=definition or ("def-old" if side == "before" else "def-new"), workflow_kind=family, **extra)]
        if delivered is not None:
            rows.append(timing(self.next_seq(), outcome, t0, t0 + after, "verified" if delivered else "failed"))
        return rows

    def compare(self, comparison: dict | None = None, request: dict | None = None, *, now: dt.datetime | None = None) -> dict:
        body = {"version": 1, "change_at": zulu(self.change_at), "changed_dimension": "workflow_definition",
                "before": "def-old", "after": "def-new", **(comparison or {})}
        with outcome_quality.read_scope(self.store):
            view = outcome_quality.feedback_view(self.store, {"version": 1, "comparison": body, **(request or {})},
                                                 now=now or self.now, attention=self.evidence())
        self.assertIn("matched_comparison", view, "the feedback read has no matched comparison")
        return view["matched_comparison"]

    def mix(self, side: str, research: int, implementation: int, *, implementation_rate: float = 0.5, offset: int = 0) -> list[dict]:
        """``research`` requests that are all delivered and ``implementation`` requests delivered at ``implementation_rate``."""
        rows = []
        for n in range(research):
            rows += self.work(f"{side}-r{n}", side, offset + n, family="research")
        delivered = round(implementation * implementation_rate)
        for n in range(implementation):
            rows += self.work(f"{side}-i{n}", side, offset + research + n, delivered=n < delivered)
        return rows


class MatchedComparisonMixTests(MatchedComparisonCase):
    def test_an_apparent_win_from_a_workload_mix_reversal_is_no_difference_once_matched(self) -> None:
        # Before: mostly hard implementation work. After: mostly research that always delivers. Within each workload class
        # the delivery rate is identical on both sides, so the crude rise is composition only.
        self.emit(self.mix("before", 2, 8) + self.mix("after", 8, 2))
        view = self.compare()
        self.assertEqual(view["status"], "comparable", view["reasons"])
        verified = view["metrics"]["verified_results"]
        # Independent recomputation: before 2 + 4 of 10, after 8 + 1 of 10.
        self.assertEqual((verified["matched"]["before"]["numerator"], verified["matched"]["before"]["denominator"]), (6, 10))
        self.assertEqual((verified["matched"]["after"]["numerator"], verified["matched"]["after"]["denominator"]), (9, 10))
        self.assertEqual(verified["matched"]["delta_pp"], 30.0)
        # Stratum weights are each class's share of both sides: research (2 + 8) / 20, implementation (8 + 2) / 20.
        weights = {stratum["key"]["workflow_family"]: stratum["weight"] for stratum in view["strata"]}
        self.assertEqual(weights, {"research": 0.5, "implementation": 0.5})
        standardized = verified["standardized"]
        self.assertEqual((standardized["before"], standardized["after"], standardized["delta_pp"]), (0.75, 0.75, 0.0))
        self.assertEqual(verified["direction"], "equal")
        self.assertFalse(verified["established"])
        self.assertTrue(view["composition"]["changed"])
        self.assertEqual(view["claims"], {"causal": False, "savings": False})


def local_at(day: dt.date, hour: int, minute: int = 0) -> dt.datetime:
    """A Chicago wall-clock time on ``day`` as a UTC instant (DST-aware, unlike midnight plus hours)."""
    return dt.datetime.combine(day, dt.time(hour, minute), CHICAGO).astimezone(UTC)


def local_hours(day: dt.date) -> float:
    return (local_start(day + dt.timedelta(days=1)) - local_start(day)).total_seconds() / 3600


class MatchedComparisonRecomputeTests(MatchedComparisonCase):
    BEFORE_HOURS = [1, 2, 3, 4, 5, 6, 7, 8, 9]  # delivered before-side requests' time to result
    AFTER_HOURS = [2, 4, 6, 8, 10, 12]

    def seed(self) -> None:
        rows = []
        for n in range(12):
            delivered = n < len(self.BEFORE_HOURS)
            rows += self.work(f"b{n}", "before", n, delivered=delivered, tokens=100 + 10 * n,
                              after=dt.timedelta(hours=self.BEFORE_HOURS[n] if delivered else 3))
        for n in range(12):
            delivered = n < len(self.AFTER_HOURS)
            rows += self.work(f"a{n}", "after", n, delivered=delivered, tokens=50 + 5 * n,
                              after=dt.timedelta(hours=self.AFTER_HOURS[n] if delivered else 3))
        # Research only before: no after counterpart, so it stays in the raw view and out of the matched one.
        for n in range(3):
            rows += self.work(f"r{n}", "before", 12 + n, family="research", tokens=1000)
        self.emit(rows)

    def test_matched_counts_medians_pp_and_token_deltas_recompute_independently(self) -> None:
        self.seed()
        view = self.compare()
        self.assertEqual(view["status"], "comparable", view["reasons"])
        self.assertEqual(view["maturity"], "mature", view["maturity_reasons"])
        counts = view["counts"]
        self.assertEqual((counts["before"]["raw"], counts["before"]["matched"], counts["before"]["unmatched"]), (15, 12, 3))
        self.assertEqual(counts["before"]["unmatched_by_reason"], {"no_counterpart": 3})
        self.assertEqual((counts["after"]["raw"], counts["after"]["matched"], counts["after"]["unmatched"]), (12, 12, 0))
        self.assertEqual(counts["before"]["population"], counts["before"]["raw"] + counts["before"]["excluded"])
        # Rates and percentage points, from the fixture alone.
        before, after = len(self.BEFORE_HOURS) / 12, len(self.AFTER_HOURS) / 12
        verified = view["metrics"]["verified_results"]
        self.assertEqual(verified["matched"]["before"], {"numerator": 9, "denominator": 12, "value": round(before, 4)})
        self.assertEqual(verified["matched"]["after"], {"numerator": 6, "denominator": 12, "value": round(after, 4)})
        self.assertEqual(verified["matched"]["delta_pp"], round((after - before) * 100, 2))
        self.assertEqual(verified["raw"]["before"], {"numerator": 12, "denominator": 15, "value": 0.8})
        self.assertEqual(verified["standardized"]["delta_pp"], -25.0)
        spread = 1.96 * (before * (1 - before) / 12 + after * (1 - after) / 12) ** 0.5
        self.assertEqual(verified["standardized"]["interval_pp"], [round((after - before - spread) * 100, 2), round((after - before + spread) * 100, 2)])
        self.assertFalse(verified["established"])  # the interval spans zero
        self.assertEqual(verified["direction"], "lower")
        # Medians of time to result, in seconds.
        elapsed = view["elapsed"]["matched"]["time_to_result"]
        self.assertEqual(elapsed["before"]["median"], statistics.median(self.BEFORE_HOURS) * 3600)
        self.assertEqual(elapsed["after"]["median"], statistics.median(self.AFTER_HOURS) * 3600)
        self.assertEqual(elapsed["delta_median_seconds"], (statistics.median(self.AFTER_HOURS) - statistics.median(self.BEFORE_HOURS)) * 3600)
        self.assertEqual((elapsed["before"]["n"], elapsed["after"]["n"]), (9, 6))
        # Tokens: every attempt's usage, over the verified results of the same requests.
        before_tokens, after_tokens = sum(100 + 10 * n for n in range(12)), sum(50 + 5 * n for n in range(12))
        pools = view["tokens"]["matched"]
        self.assertEqual((pools["before"]["tokens"], pools["after"]["tokens"]), (before_tokens, after_tokens))
        self.assertEqual(pools["before"]["tokens_per_verified_result"], round(before_tokens / 9, 2))
        self.assertEqual(pools["after"]["tokens_per_verified_result"], round(after_tokens / 6, 2))
        self.assertEqual(pools["delta_tokens_per_verified_result"], round(round(after_tokens / 6, 2) - round(before_tokens / 9, 2), 2))
        self.assertEqual(pools["delta_tokens_per_request"], round(after_tokens / 12 - before_tokens / 12, 2))
        self.assertEqual(view["tokens"]["raw"]["before"]["tokens"], before_tokens + 3000)
        self.assertEqual(view["tokens"]["raw"]["before"]["tokens_per_verified_result"], round((before_tokens + 3000) / 12, 2))
        # Token classes, unknown cost and coverage are displayed.
        classes = pools["before"]["classes"][0]["whole_session_classes"]
        self.assertEqual(sum(classes.values()), before_tokens)
        self.assertEqual(pools["before"]["coverage"]["outcomes_with_bound_usage"], 12)
        self.assertEqual(pools["before"]["unpriced_tokens"], before_tokens)
        self.assertEqual(view["tokens"]["claim"], "descriptive")
        # Exposure and the unsliced composition keep the research share visible.
        self.assertEqual(view["exposure"]["before"]["eligible_requests"], 15)
        self.assertEqual(view["composition"]["by_dimension"]["workflow_family"]["research"], {"before": 3, "after": 0})
        shown = [{name: value for name, value in row.items() if name not in ("metrics", "tokens")} for row in view["strata"]]
        self.assertEqual(shown, [{"key": {"workflow_family": "implementation", "originating_system": "obsidian-agent", "provider": "openai",
                                          "client": "Codex", "workload_class": "implementation"},
                                  "before": 12, "after": 12, "weight": 1.0, "before_share": 1.0, "after_share": 1.0}])
        # The stratum row carries the per-side cells the standardized values recompute from.
        stratum = view["strata"][0]
        self.assertEqual(stratum["metrics"]["verified_results"], {"before": {"numerator": 9, "denominator": 12},
                                                                  "after": {"numerator": 6, "denominator": 12}})
        self.assertEqual((stratum["tokens"]["before"]["tokens"], stratum["tokens"]["before"]["verified_results"]), (before_tokens, 9))

    def test_retries_and_failed_attempts_join_the_token_pool_once(self) -> None:
        self.seed()
        t0 = self.anchor("after", 0)
        # A failed retry of the first after request on its own session, and a second receipt naming the same session.
        self.emit([self.ev("outcome.started", "out-a0-retry", t0 + dt.timedelta(minutes=40), parent_intent_id="intent-a0", attempt_id="att-2",
                           actor_origin="agent", workflow_identity="def-new", workflow_kind="implementation", native_session_id="sess-a0-retry"),
                   self.ev("session.bound", "out-a0-retry", t0 + dt.timedelta(minutes=41), attempt_id="att-2", native_session_id="sess-a0-retry"),
                   timing(self.next_seq(), "out-a0-retry", t0 + dt.timedelta(minutes=40), t0 + dt.timedelta(hours=1), "failed")])
        self.usage_session("sess-a0-retry", 70, t0 + dt.timedelta(minutes=40), t0 + dt.timedelta(minutes=50))
        view = self.compare()
        pools = view["tokens"]["matched"]
        self.assertEqual(view["counts"]["after"]["matched"], 12)  # a retry never adds a request
        self.assertEqual(pools["after"]["tokens"], sum(50 + 5 * n for n in range(12)) + 70)
        self.assertEqual(pools["after"]["outcomes"], 13)
        self.assertEqual(pools["after"]["verified_results"], 6)


class MatchedComparisonQualityTests(MatchedComparisonCase):
    def test_cheaper_tokens_per_request_do_not_hide_a_quality_regression(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n, delivered=n < 9, tokens=100)
            rows += self.work(f"a{n}", "after", n, delivered=n < 4, tokens=60)
        self.emit(rows)
        view = self.compare()
        verified = view["metrics"]["verified_results"]
        self.assertEqual(verified["matched"]["delta_pp"], -50.0)
        self.assertEqual((verified["direction"], verified["claim"]), ("lower", "comparable"))
        self.assertTrue(verified["established"])
        pools = view["tokens"]["matched"]
        self.assertEqual(pools["delta_tokens_per_request"], -40.0)  # cheaper per request
        self.assertEqual((pools["before"]["tokens_per_verified_result"], pools["after"]["tokens_per_verified_result"]), (111.11, 150.0))
        self.assertEqual(pools["delta_tokens_per_verified_result"], 38.89)  # dearer per verified result
        self.assertEqual(view["tokens"]["claim"], "descriptive")
        self.assertEqual(view["claims"], {"causal": False, "savings": False})

    def test_delivery_after_the_horizon_is_not_a_verified_result(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n, after=dt.timedelta(hours=2 if n < 5 else 100))
        self.emit(rows)
        view = self.compare()
        verified = view["metrics"]["verified_results"]
        self.assertEqual((verified["matched"]["before"]["numerator"], verified["matched"]["after"]["numerator"]), (10, 5))
        states = Counter(row["delivery"] for row in view["detail"] if row["side"] == "after")
        self.assertEqual(states, {"verified": 5, "not_by_horizon": 5})
        self.assertEqual(view["elapsed"]["matched"]["time_to_result"]["after"]["max"], 7200.0)
        # A wider horizon admits the late deliveries and is a different comparison.
        wide = self.compare({"horizon_hours": 120})
        self.assertEqual(wide["metrics"]["verified_results"]["matched"]["after"]["numerator"], 10)
        self.assertNotEqual(wide["comparison_key"], view["comparison_key"])

    def test_worse_delivery_coverage_withholds_the_claim(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n, delivered=n < 8)
            rows += self.work(f"a{n}", "after", n, delivered=True if n < 5 else None)
        self.emit(rows)
        view = self.compare()
        self.assertEqual(view["coverage"]["changes_pp"]["delivery"], -50.0)
        for name in ("verified_results", "verified_given_evidence"):
            metric = view["metrics"][name]
            self.assertEqual(metric["claim"], "withheld", name)
            self.assertIn("coverage_changed:delivery", metric["withheld_reasons"])
            self.assertFalse(metric["established"])
        # Better-looking evidence-conditional rate (5/5 after 8/10) is shown, never claimed.
        given = view["metrics"]["verified_given_evidence"]["matched"]
        self.assertEqual((given["before"]["value"], given["after"]["value"]), (0.8, 1.0))
        self.assertEqual(view["metrics"]["delivery_coverage"]["matched"]["after"], {"numerator": 5, "denominator": 10, "value": 0.5})
        self.assertEqual(view["metrics"]["delivery_coverage"]["claim"], "not_applicable")
        self.assertEqual(sum(view["coverage"]["missing"]["after"]["delivery_unknown_by_reason"].values()), 5)

    def test_no_verified_results_suppresses_tokens_per_verified_result(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n, delivered=False, tokens=100)
            rows += self.work(f"a{n}", "after", n, delivered=n < 3, tokens=80)
        self.emit(rows)
        view = self.compare()
        pools = view["tokens"]["matched"]
        self.assertIsNone(pools["before"]["tokens_per_verified_result"])
        self.assertEqual(pools["before"]["reason"], "no_verified_results")
        self.assertEqual(pools["before"]["tokens_per_request"], 100.0)
        self.assertEqual(pools["after"]["tokens_per_verified_result"], round(800 / 3, 2))
        self.assertIsNone(pools["delta_tokens_per_verified_result"])
        self.assertEqual(pools["delta_tokens_per_request"], -20.0)
        self.assertEqual(view["tokens"]["claim"], "withheld")

    def test_usage_that_is_not_bound_leaves_the_ratio_unavailable(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n)
        self.emit(rows)
        pools = self.compare()["tokens"]["matched"]
        for side in ("before", "after"):
            self.assertIsNone(pools[side]["tokens_per_verified_result"])
            self.assertIn(pools[side]["reason"], ("usage_unavailable", "partial_usage"))
            self.assertEqual(pools[side]["coverage"]["outcomes_with_bound_usage"], 0)

    def test_confirmed_attention_is_coverage_only_and_touches_are_counted(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n)
        # One after request has an attested operator interval and one authenticated intervention beyond its own intent.
        t0 = self.anchor("after", 0)
        self.timer(interval_id(1), t0 + dt.timedelta(minutes=2), 10)
        rows += [self.ev("human.intervention", "out-a0", t0 + dt.timedelta(minutes=5), command_id="fix-a0", action="correct",
                         actor_origin="human-authenticated", parent_intent_id="intent-a0-fix", intervention_category="correction"),
                 self.bind("out-a0", t0 + dt.timedelta(minutes=20), interval_id(1), intent="intent-a0")]
        self.emit(rows)
        view = self.compare()
        attention = view["metrics"]["attention_coverage"]
        self.assertEqual(attention["matched"]["after"], {"numerator": 1, "denominator": 10, "value": 0.1})
        self.assertEqual(attention["matched"]["before"]["numerator"], 0)
        self.assertEqual((attention["claim"], attention["direction"]), ("not_applicable", None))
        self.assertEqual(view["attention"]["ledger"], "read")
        self.assertNotIn("confirmed_attention_seconds", json.dumps(view))  # never a time or time saved
        touches = view["metrics"]["manual_touches"]["matched"]
        self.assertEqual((touches["before"]["numerator"], touches["after"]["numerator"], touches["after"]["denominator"]), (0, 1, 10))
        corrections = view["metrics"]["corrections"]["matched"]["after"]
        self.assertEqual((corrections["numerator"], corrections["denominator"]), (1, 10))
        self.assertEqual(view["metrics"]["rework"]["matched"]["after"]["numerator"], 1)


class MatchedComparisonMatchingTests(MatchedComparisonCase):
    def test_strata_without_a_counterpart_leave_the_comparison_insufficient(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n, family="research")
            rows += self.work(f"a{n}", "after", n, family="implementation")
        self.emit(rows)
        view = self.compare()
        self.assertEqual(view["status"], "insufficient")
        self.assertEqual(view["reasons"], ["no_matched_strata"])
        self.assertEqual(view["next_observation"]["reason"], "no_matched_strata")
        for side in ("before", "after"):
            self.assertEqual(view["counts"][side]["unmatched_by_reason"], {"no_counterpart": 10})
            self.assertEqual(view["counts"][side]["matched"], 0)
        self.assertEqual(view["strata"], [])
        verified = view["metrics"]["verified_results"]
        self.assertEqual(verified["raw"]["before"]["denominator"], 10)  # the raw view still shows every request
        self.assertIsNone(verified["standardized"]["delta_pp"])
        self.assertEqual(verified["claim"], "withheld")
        self.assertIn("insufficient_comparison", verified["withheld_reasons"])
        self.assertEqual(view["tokens"]["claim"], "withheld")
        self.assertFalse(any(metric["established"] for metric in view["metrics"].values()))

    def test_an_unknown_held_dimension_is_unmatched_by_reason(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n)
        rows.append(self.ev("outcome.started", "out-nokind", self.anchor("after", 11), parent_intent_id="intent-nokind", attempt_id="att-1",
                            actor_origin="agent", workflow_identity="def-new"))
        self.emit(rows)
        view = self.compare()
        self.assertEqual(view["counts"]["after"]["unmatched_by_reason"], {"workflow_family_unknown": 1})
        self.assertEqual((view["counts"]["after"]["raw"], view["counts"]["after"]["matched"]), (11, 10))
        self.assertEqual(view["coverage"]["missing"]["after"]["dimensions_unknown"]["workflow_family"], 1)
        self.assertEqual(view["matching"]["unsupported"], {"project": "no_evidence", "requested_model": "no_evidence",
                                                           "requested_effort": "no_evidence"})

    def test_the_declared_dimension_changes_and_every_other_observed_one_is_held(self) -> None:
        rows = []
        for n in range(10):
            for side, version in (("before", "v1"), ("after", "v2")):
                row = self.work(f"{side}{n}", side, n, definition="def-a")
                row[0]["source_version"] = version
                rows += row
        # A definition only seen after the change has no counterpart.
        extra = self.work("a-other", "after", 11, definition="def-b")
        extra[0]["source_version"] = "v2"
        self.emit(rows + extra)
        view = self.compare({"changed_dimension": "source_version", "before": "v1", "after": "v2"})
        self.assertEqual(view["status"], "comparable", view["reasons"])
        self.assertNotIn("source_version", view["matching"]["held_constant"])
        self.assertIn("workflow_definition", view["matching"]["held_constant"])
        self.assertEqual(view["counts"]["after"]["unmatched_by_reason"], {"no_counterpart": 1})
        self.assertEqual(view["pinned"]["source_versions"], {"before": ["v1"], "after": ["v2"]})
        self.assertEqual(view["change"]["observed_values"], {"before": {"v1": 10}, "after": {"v2": 11}})

    def test_transition_day_mixed_other_and_unknown_versions_are_excluded_by_reason(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n)
        t = self.anchor("before", 12)
        rows += self.work("newbefore", "before", 13, definition="def-new")  # the after value before the change
        rows += self.work("other", "before", 14, definition="def-other")
        rows.append(self.ev("outcome.started", "out-nodef", t, parent_intent_id="intent-nodef", attempt_id="att-1", actor_origin="agent",
                            workflow_kind="implementation"))
        rows.append(self.ev("outcome.started", "out-m1", t, parent_intent_id="intent-mixed", attempt_id="att-1", actor_origin="agent",
                            workflow_identity="def-old", workflow_kind="implementation"))
        rows.append(self.ev("outcome.started", "out-m2", t + dt.timedelta(minutes=5), parent_intent_id="intent-mixed", attempt_id="att-2",
                            actor_origin="agent", workflow_identity="def-new", workflow_kind="implementation"))
        rows += self.work("transition", "before", 0, anchor=self.change_at + dt.timedelta(hours=1))
        rows += self.work("transition-early", "before", 0, anchor=local_at(self.change_day, 0, 30))
        self.emit(rows)
        view = self.compare()
        excluded = view["counts"]["before"]["excluded_by_reason"]
        self.assertEqual((excluded["mixed_versions"], excluded["other_version"], excluded["changed_dimension_unknown"]), (2, 1, 1))
        self.assertEqual(view["counts"]["before"]["raw"], 10)
        self.assertEqual(view["counts"]["before"]["population"], 14)
        self.assertEqual(view["transition_day"]["requests_excluded"], 2)
        self.assertEqual(view["transition_day"]["date"], self.change_day.isoformat())
        self.assertNotIn("intent-transition", {row["request_id"] for row in view["detail"]})
        self.assertEqual(view["change"]["observed_values"]["before"], {"def-new": 1, "def-old": 10, "def-other": 1, "multiple": 1, "unknown": 1})


class MatchedComparisonWindowTests(MatchedComparisonCase):
    def test_a_small_comparison_stays_descriptive_and_names_the_next_observation(self) -> None:
        rows = []
        for n in range(3):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n, delivered=False)
        self.emit(rows)
        view = self.compare()
        self.assertEqual(view["status"], "descriptive")
        self.assertEqual(view["reasons"], ["matched_below_minimum:before", "matched_below_minimum:after"])
        self.assertEqual(view["next_observation"]["reason"], "matched_below_minimum:before")
        self.assertEqual(view["next_observation"]["needed"], 7)
        self.assertIn("before window is closed", view["next_observation"]["what"])
        verified = view["metrics"]["verified_results"]
        self.assertEqual(verified["matched"]["delta_pp"], -100.0)
        self.assertEqual(verified["claim"], "descriptive")
        self.assertFalse(verified["established"])

    def test_a_partial_current_day_and_unobserved_follow_up_keep_it_provisional(self) -> None:
        self.move_change(self.today - dt.timedelta(days=10))
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n)
        for n in range(10):
            day = self.first["after"] + dt.timedelta(days=n // 2)  # today-9 .. today-5
            rows += self.work(f"a{n}", "after", n, anchor=local_at(day, 10 + n % 2))
        late = local_at(self.today - dt.timedelta(days=1), 10)
        rows += self.work("late", "after", 0, anchor=late)
        midnight = local_start(self.today)
        rows += self.work("today", "after", 0, anchor=midnight + (self.now - midnight) / 2, delivered=None)
        self.emit(rows)
        view = self.compare()
        window = view["windows"]["after"]
        self.assertEqual((window["local_dates"], window["complete_dates"], window["partial_date"]), (28, 9, self.today.isoformat()))
        self.assertEqual(view["exposure"]["after"]["complete_dates"], 9)
        excluded = view["counts"]["after"]["excluded_by_reason"]
        self.assertEqual((excluded["partial_current_day"], excluded["follow_up_unobserved"]), (1, 1))
        self.assertEqual(view["status"], "comparable")
        self.assertEqual(view["maturity"], "provisional")
        self.assertEqual(view["maturity_reasons"], ["window_incomplete:after", "follow_up_unobserved:after"])
        following = {entry["reason"]: entry for entry in view["next_observations"]}
        self.assertEqual(following["follow_up_unobserved:after"]["at"], zulu(late + dt.timedelta(hours=72)))
        self.assertEqual(following["window_incomplete:after"]["at"], zulu(local_start(self.today + dt.timedelta(days=1)) + dt.timedelta(hours=72)))
        self.assertNotIn("intent-late", {row["request_id"] for row in view["detail"]})

    def test_a_change_after_the_cutoff_or_without_its_values_is_insufficient(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n)
        self.emit(rows)
        view = self.compare()
        self.assertEqual(view["status"], "insufficient")
        self.assertEqual(view["reasons"], ["change_not_observed:after"])
        self.assertFalse(view["change"]["verified"])
        self.assertEqual(view["next_observation"]["what"], "an eligible after request declaring workflow_definition def-new")
        future = self.compare({"change_at": zulu(self.now + dt.timedelta(days=2))})
        self.assertEqual(future["status"], "insufficient")
        self.assertIn("change_after_cutoff", future["reasons"])
        self.assertEqual(future["next_observation"]["reason"], "change_after_cutoff")

    def test_local_dates_across_a_dst_change_keep_their_true_length(self) -> None:
        # The most recent Chicago date that is not 24 hours long, at least 45 days back, inside a before window.
        shifted = next(day for back in range(45, 450) if local_hours(day := self.today - dt.timedelta(days=back)) != 24)
        self.move_change(shifted + dt.timedelta(days=10))
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n)
        rows += self.work("dst-late", "before", 0, anchor=local_at(shifted, 23, 30))
        rows += self.work("dst-next", "before", 0, anchor=local_at(shifted + dt.timedelta(days=1), 0, 30))
        rows += self.work("last-before", "before", 0, anchor=local_at(self.change_day - dt.timedelta(days=1), 23, 30))
        rows += self.work("first-after", "after", 0, anchor=local_at(self.change_day + dt.timedelta(days=1), 0, 30))
        self.emit(rows)
        view = self.compare()
        window = view["windows"]["before"]
        self.assertEqual(window["hours"], 28 * 24 + local_hours(shifted) - 24)
        self.assertEqual(view["exposure"]["before"]["hours"], window["hours"])
        self.assertEqual(window["start_at"], zulu(local_start(self.change_day - dt.timedelta(days=28))))
        self.assertEqual(view["windows"]["after"]["hours"], 28 * 24)
        dates = {row["request_id"]: (row["side"], row["local_date"]) for row in view["detail"]}
        self.assertEqual(dates["intent-dst-late"], ("before", shifted.isoformat()))
        self.assertEqual(dates["intent-dst-next"], ("before", (shifted + dt.timedelta(days=1)).isoformat()))
        self.assertEqual(dates["intent-last-before"], ("before", (self.change_day - dt.timedelta(days=1)).isoformat()))
        self.assertEqual(dates["intent-first-after"], ("after", (self.change_day + dt.timedelta(days=1)).isoformat()))
        self.assertEqual(view["timezone"], "America/Chicago")


class MatchedComparisonReproductionTests(MatchedComparisonCase):
    def test_a_fixed_cutoff_reproduces_after_later_receipts_and_a_new_generation(self) -> None:
        # The after window is still open: requests after the pinned cutoff land inside it.
        self.move_change(self.today - dt.timedelta(days=20))
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n, tokens=100)
            rows += self.work(f"a{n}", "after", n % 6, delivered=n < 6, tokens=90)
        self.emit(rows)
        as_of = zulu(self.now - dt.timedelta(days=5))
        first = self.compare(request={"as_of": as_of})
        # Later: a late delivery and a new after request (both timed after as_of) and a new collection run.
        later = self.now - dt.timedelta(hours=1)
        self.emit([timing(self.next_seq(), "out-a9", later - dt.timedelta(minutes=5), later, "verified")]
                  + self.work("new", "after", 0, anchor=local_at(self.today - dt.timedelta(days=4), 10), tokens=40))
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        second = self.compare(request={"as_of": as_of})

        def evidence(view: dict) -> dict:
            view = json.loads(json.dumps(view))
            view["pinned"].pop("generation")
            view["coverage"].pop("sources")
            return view

        self.assertNotEqual(first["pinned"]["generation"], second["pinned"]["generation"])
        self.assertEqual(evidence(first), evidence(second))
        self.assertEqual(first["comparison_key"], second["comparison_key"])
        self.assertEqual(first["pinned"]["definitions"]["matched_comparison"], 1)
        self.assertEqual(first["pinned"]["rules"]["min_matched_per_side"], 10)
        self.assertEqual(first["as_of"], as_of)
        # The current read sees the new evidence and a different population.
        current = self.compare()
        self.assertEqual(current["pinned"]["populations"]["before"], first["pinned"]["populations"]["before"])
        self.assertNotEqual(current["pinned"]["populations"]["after"], first["pinned"]["populations"]["after"])
        self.assertEqual(current["counts"]["after"]["raw"], first["counts"]["after"]["raw"] + 1)
        self.assertNotEqual(current["comparison_key"], first["comparison_key"])

    def test_a_bad_comparison_fails_only_that_section(self) -> None:
        self.emit(self.work("b0", "before", 0))
        base = {"version": 1, "change_at": zulu(self.change_at), "changed_dimension": "workflow_definition", "before": "def-old", "after": "def-new"}
        for name, change in (("dimension", {"changed_dimension": "mood"}), ("same", {"after": "def-old"}), ("dates", {"dates": 0}),
                             ("horizon", {"horizon_hours": True}), ("version", {"version": 2}), ("field", {"extra": 1}),
                             ("instant", {"change_at": "2026-11-01"}), ("value", {"before": "has space"})):
            with self.subTest(name=name):
                with outcome_quality.read_scope(self.store):
                    view = outcome_quality.feedback_view(self.store, {"version": 1, "comparison": {**base, **change}}, now=self.now)
                self.assertEqual(view["matched_comparison"]["status"], "error")
                self.assertTrue(view["matched_comparison"]["error"].startswith("feedback.comparison"))
                self.assertEqual(view["status"], self.read()["status"])
                self.assertIsNotNone(view["request_lineage"])
        with outcome_quality.read_scope(self.store):
            view = outcome_quality.feedback_view(self.store, {"version": 1, "comparison": "not-an-object"}, now=self.now)
        self.assertEqual(view["matched_comparison"], {**view["matched_comparison"], "status": "error",
                                                      "error": "feedback.comparison must be an object"})

    def test_without_a_comparison_the_feedback_read_is_unchanged(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n)
        self.emit(rows)
        plain = self.read()
        self.assertEqual(plain["matched_comparison"]["status"], "not_requested")
        compared = self.read({"comparison": {"version": 1, "change_at": zulu(self.change_at), "changed_dimension": "workflow_definition",
                                             "before": "def-old", "after": "def-new"}})
        for key in ("request_lineage", "workflow_comparison", "result_evidence", "downstream_use", "detail", "truncation"):
            self.assertEqual(compared[key], plain[key], key)
        self.assertIsNone(consumer.feedback_unavailable(self.now, "store_missing")["matched_comparison"])

    def test_the_comparison_metrics_are_declared_and_restricted(self) -> None:
        rows = {row["metric_id"]: row for row in metric_catalog.CATALOG}
        for metric in outcome_quality.MATCHED_COMPARISON_METRICS.values():
            with self.subTest(metric=metric):
                self.assertEqual(rows[metric]["surface"], "machine-only")
                self.assertNotIn(metric, metric_catalog.PAGE_METRIC_IDS)
        doc = (PROJECT_ROOT / "docs" / "ATTENTION_ECONOMICS.md").read_text(encoding="utf-8")
        self.assertIn("## Matched-period comparison (2026-12-16, AT07)", doc)


def rebuild_standardized(view: dict, name: str) -> dict:
    """The standardized side values, delta and interval of one metric from the returned strata rows and pinned rules alone."""
    kind = view["metrics"][name]["kind"]
    z = view["pinned"]["rules"]["interval_z"]
    total = sum(stratum["before"] + stratum["after"] for stratum in view["strata"])

    def stats(cell: dict) -> tuple[float, float, int]:
        n, x = cell["denominator"], cell["numerator"]
        mean = x / n
        if kind == "mean":
            variance = (cell["sum_squares"] - n * mean * mean) / (n - 1) / n if n > 1 else 0.0
        else:
            variance = mean * (1 - mean) / n
            if variance == 0:  # the Wilson-type (Agresti-Coull) substitute the rules name
                adjusted_n = n + z * z
                p = (x + z * z / 2) / adjusted_n
                variance = p * (1 - p) / adjusted_n
        return mean, variance, n

    used = [(stratum, {side: stats(stratum["metrics"][name][side]) for side in ("before", "after")}) for stratum in view["strata"]
            if stratum["metrics"][name]["before"]["denominator"] and stratum["metrics"][name]["after"]["denominator"]]
    weights = [(stratum["before"] + stratum["after"]) / total for stratum, _cells in used]
    covered = sum(weights)
    values = {side: sum(w / covered * cells[side][0] for w, (_s, cells) in zip(weights, used)) for side in ("before", "after")}
    variance = sum((w / covered) ** 2 * (cells["before"][1] + cells["after"][1]) for w, (_s, cells) in zip(weights, used))
    delta = values["after"] - values["before"]
    spread = z * variance ** 0.5
    scale = 100 if kind != "mean" else 1
    digits = 2 if kind != "mean" else 4
    return {"before": round(values["before"], 4), "after": round(values["after"], 4), "delta": round(delta * scale, digits),
            "interval": [round((delta - spread) * scale, digits), round((delta + spread) * scale, digits)],
            "small": any(cells[side][2] < 2 for _s, cells in used for side in ("before", "after"))}


class MatchedComparisonSeamTests(MatchedComparisonCase):
    """AT07 seams: horizon-bound classification and tokens, the as_of cut, small strata and independent recomputation."""

    def request(self, rid: str, side: str, index: int, *, definition: str | None = None, **extra) -> list[dict]:
        t0 = self.anchor(side, index)
        outcome = f"out-{rid}"
        return [self.ev("outcome.started", outcome, t0, parent_intent_id=f"intent-{rid}", attempt_id="att-1", actor_origin="agent",
                        workflow_identity=definition or ("def-old" if side == "before" else "def-new"), workflow_kind="implementation", **extra),
                timing(self.next_seq(), outcome, t0, t0 + dt.timedelta(hours=2), "verified")]

    def test_a_receipt_after_the_horizon_never_reclassifies_a_request(self) -> None:
        rows = []
        for n in range(12):
            rows += self.request(f"b{n}", "before", 16 + n, definition="def-same", source_version="v1")
            rows += self.request(f"a{n}", "after", n, definition="def-same", source_version="v2")
        self.emit(rows)
        spec = {"changed_dimension": "source_version", "before": "v1", "after": "v2"}
        clean = self.compare(spec)
        # Four days after b11's anchor (past its 72-hour horizon, before as_of) the upgraded producer stamps v2, a new
        # definition and a new workload class on b11's outcome.
        late = self.anchor("before", 27) + dt.timedelta(days=4)
        self.emit([receipt(self.next_seq(), "feedback.recorded", "out-b11", at=zulu(late), feedback_id="fb-late", source_version="v2",
                           actor_origin="agent", workflow_identity="def-other", outcome_kind="research")])
        later = self.compare(spec)
        self.assertEqual(clean["maturity"], "mature")
        self.assertEqual(later["counts"]["before"], clean["counts"]["before"])
        self.assertEqual(later["strata"], clean["strata"])
        self.assertEqual(later["pinned"]["source_versions"], clean["pinned"]["source_versions"])
        self.assertEqual(later["pinned"]["source_versions"]["before"], ["v1"])

    def test_tokens_after_a_requests_horizon_stay_out_of_its_pool(self) -> None:
        rows = []
        for n in range(12):
            rows += self.work(f"b{n}", "before", n, tokens=100)
            rows += self.work(f"a{n}", "after", n, tokens=100)
        self.emit(rows)
        clean = self.compare()
        # Ten days after b0's anchor (its 72-hour horizon long closed) a retry of b0 runs a 1000-token session, and b1's own
        # outcome binds a second session after its horizon.
        late = self.anchor("before", 0) + dt.timedelta(days=10)
        self.emit([self.ev("outcome.started", "out-b0-late", late, parent_intent_id="intent-b0", attempt_id="att-2", actor_origin="agent",
                           workflow_identity="def-old", workflow_kind="implementation", native_session_id="sess-b0-late"),
                   timing(self.next_seq(), "out-b0-late", late, late + dt.timedelta(hours=1), "verified"),
                   self.ev("session.bound", "out-b1", late, attempt_id="att-3", native_session_id="sess-b1-late")])
        self.usage_session("sess-b0-late", 1000, late + dt.timedelta(minutes=1), late + dt.timedelta(minutes=30))
        self.usage_session("sess-b1-late", 500, late + dt.timedelta(minutes=1), late + dt.timedelta(minutes=30))
        later = self.compare()
        pool, before = later["tokens"]["matched"]["before"], clean["tokens"]["matched"]["before"]
        self.assertEqual(later["metrics"]["verified_results"]["matched"], clean["metrics"]["verified_results"]["matched"])
        self.assertEqual((pool["tokens"], pool["outcomes"], pool["status"]), (before["tokens"], 12, "exact"))
        self.assertEqual(pool["tokens"], 1200)
        self.assertEqual(pool["tokens_per_verified_result"], before["tokens_per_verified_result"])

    def test_singleton_or_degenerate_strata_never_establish_a_difference(self) -> None:
        rows = []
        for n in range(10):
            for side, delivered in (("before", True), ("after", n != 9)):
                t0 = self.anchor(side, n)
                outcome = f"out-{side}-{n}"
                rows += [receipt(self.next_seq(), "outcome.started", outcome, at=zulu(t0), outcome_kind=f"class{n}",
                                 parent_intent_id=f"intent-{side}-{n}", attempt_id="att-1", actor_origin="agent",
                                 workflow_identity="def-old" if side == "before" else "def-new", workflow_kind="implementation"),
                         timing(self.next_seq(), outcome, t0, t0 + dt.timedelta(hours=2), "verified" if delivered else "failed")]
        self.emit(rows)
        view = self.compare()
        verified = view["metrics"]["verified_results"]
        self.assertEqual((view["status"], len(view["strata"])), ("comparable", 10))
        self.assertEqual(verified["claim"], "comparable")
        self.assertFalse(verified["established"])  # 10/10 against 9/10 in ten singleton strata
        self.assertIn("stratum_below_two", verified["established_withheld"])
        self.assertGreater(verified["standardized"]["interval_pp"][1], verified["standardized"]["interval_pp"][0])
        self.assertEqual(verified["standardized"]["strata_below_two"], 10)

    def test_a_receipt_after_a_pinned_cutoff_leaves_the_token_pool_unchanged(self) -> None:
        self.move_change(self.today - dt.timedelta(days=20))
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n, tokens=100)
            rows += self.work(f"a{n}", "after", n % 6, delivered=n < 6, tokens=90)
        self.emit(rows)
        as_of = zulu(self.now - dt.timedelta(days=5))
        first = self.compare(request={"as_of": as_of})
        # After as_of an unrelated outcome names b0's session, which ended weeks before the cutoff.
        self.emit([self.ev("outcome.started", "out-x", self.now - dt.timedelta(hours=1), parent_intent_id="intent-x", attempt_id="att-1",
                           actor_origin="agent", workflow_identity="def-new", workflow_kind="implementation", native_session_id="sess-b0")])
        second = self.compare(request={"as_of": as_of})
        self.assertEqual(first["tokens"]["matched"]["before"]["status"], "exact")
        self.assertEqual(second["tokens"], first["tokens"])

    def test_a_workload_mix_reversal_is_no_token_win_once_standardized(self) -> None:
        rows = []
        for side, research, implementation in (("before", 2, 8), ("after", 8, 2)):
            for n in range(research):
                rows += self.work(f"{side}-r{n}", side, n, family="research", tokens=100)
            for n in range(implementation):
                rows += self.work(f"{side}-i{n}", side, research + n, delivered=n < implementation // 2, tokens=1000)
        self.emit(rows)
        view = self.compare()
        tokens = view["tokens"]["matched"]
        self.assertTrue(view["composition"]["changed"])
        # The crude pools differ only by mix (1366.67 against 311.11); that difference is withheld, never shown as a win.
        self.assertEqual((tokens["before"]["tokens_per_verified_result"], tokens["after"]["tokens_per_verified_result"]), (1366.67, 311.11))
        self.assertIsNone(tokens["delta_tokens_per_verified_result"])
        self.assertIsNone(tokens["delta_tokens_per_request"])
        self.assertEqual(tokens["delta_withheld_reason"], "composition_changed")
        # Within each workload class tokens per verified result are equal: research 100, implementation 2000.
        standardized = tokens["standardized"]
        self.assertEqual((standardized["before"], standardized["after"], standardized["delta_tokens_per_verified_result"]),
                         (1050.0, 1050.0, 0.0))
        self.assertEqual((standardized["strata_used"], standardized["weight_covered"]), (2, 1.0))
        self.assertEqual(view["tokens"]["claim"], "descriptive")

    def test_the_standardized_values_rebuild_from_the_returned_rows(self) -> None:
        rows = []
        for side, research, implementation, delivered in (("before", 4, 8, 4), ("after", 7, 5, 3)):
            for n in range(research):
                rows += self.work(f"{side}-r{n}", side, n, family="research", tokens=100 + n)
            for n in range(implementation):
                rows += self.work(f"{side}-i{n}", side, research + n, delivered=n < delivered, tokens=900 + 10 * n)
        # Authenticated corrections on some requests so the per-request mean (manual touches) has spread.
        for side, n in (("before", 4), ("before", 5), ("after", 7)):
            outcome = f"out-{side}-i{n - (4 if side == 'before' else 7)}"
            t0 = self.anchor(side, n)
            rows.append(self.ev("human.intervention", outcome, t0 + dt.timedelta(minutes=5), command_id=f"fix-{outcome}", action="correct",
                                actor_origin="human-authenticated", parent_intent_id=f"intent-fix-{outcome}", intervention_category="correction"))
        self.emit(rows)
        view = self.compare()
        self.assertEqual(view["status"], "comparable", view["reasons"])
        for name in ("verified_results", "rework", "manual_touches"):
            with self.subTest(metric=name):
                metric = view["metrics"][name]
                rebuilt = rebuild_standardized(view, name)
                key = "_pp" if metric["kind"] != "mean" else ""
                std = metric["standardized"]
                self.assertEqual((rebuilt["before"], rebuilt["after"]), (std["before"], std["after"]))
                self.assertEqual(rebuilt["delta"], std["delta" + key])
                self.assertEqual(rebuilt["interval"], std["interval" + key])
        # Every detail row names its stratum, and the strata rows' counts are the detail rows' counts.
        counts = Counter((row["side"], json.dumps(row["stratum"], sort_keys=True)) for row in view["detail"] if row["matched"])
        for stratum in view["strata"]:
            key = json.dumps(stratum["key"], sort_keys=True)
            self.assertEqual((counts[("before", key)], counts[("after", key)]), (stratum["before"], stratum["after"]))
            self.assertEqual(stratum["metrics"]["verified_results"]["before"]["denominator"], stratum["before"])
        # The standardized token efficiency rebuilds from the strata rows' token cells.
        tokens = view["tokens"]["matched"]["standardized"]
        total = sum(s["before"] + s["after"] for s in view["strata"])
        used = [s for s in view["strata"] if all(s["tokens"][side]["tokens_per_verified_result"] is not None for side in ("before", "after"))]
        covered = sum((s["before"] + s["after"]) / total for s in used)
        rebuilt = {side: round(sum((s["before"] + s["after"]) / total / covered * s["tokens"][side]["tokens"] / s["tokens"][side]["verified_results"]
                                   for s in used), 2) for side in ("before", "after")}
        self.assertEqual((rebuilt["before"], rebuilt["after"]), (tokens["before"], tokens["after"]))

    # AT11: delivery, its unknown reason and every claim are judged only from link, attempt and boundary evidence timed by
    # each request's horizon; a receipt after the horizon never re-judges a request.

    def delivery_pair(self) -> tuple[list[dict], dt.datetime]:
        """12 before requests (2 verified, 10 failed) and 12 after (11 verified, a0 failed), all mature at now."""
        rows = []
        for n in range(12):
            rows += self.work(f"b{n}", "before", n, delivered=n < 2)
            rows += self.work(f"a{n}", "after", n, delivered=n != 0)
        return rows, self.anchor("after", 0)

    def delivery_of(self, view: dict, request: str) -> str:
        return next(row["delivery"] for row in view["detail"] if row["request_id"] == request)

    def claims(self, view: dict) -> dict:
        return {name: (metric["claim"], metric["established"], metric.get("withheld_reasons"), metric["matched"])
                for name, metric in view["metrics"].items()}

    def late_task(self, outcome: str, at: dt.datetime, task: str = "task-second", state: str = "verified") -> dict:
        return {**timing(self.next_seq(), outcome, at - dt.timedelta(minutes=30), at, state), "task_id": task}

    def test_a_late_receipt_naming_a_second_task_never_rejudges_a_request_after_its_horizon(self) -> None:
        rows, anchor = self.delivery_pair()
        self.emit(rows)
        pinned_at = zulu(self.now - dt.timedelta(hours=2))
        pinned = self.compare(request={"as_of": pinned_at})
        self.assertEqual(self.delivery_of(pinned, "intent-a0"), "failed")
        self.assertEqual(pinned["metrics"]["delivery_coverage"]["matched"]["after"]["numerator"], 12)
        for name in ("verified_results", "verified_given_evidence"):
            self.assertEqual((pinned["metrics"][name]["claim"], pinned["metrics"][name]["established"]), ("comparable", True), name)
        # Weeks after a0's 72-hour horizon, a receipt names a second task for its outcome.
        late = self.now - dt.timedelta(hours=1)
        self.assertGreater(late - anchor, dt.timedelta(days=7))
        self.emit([self.late_task("out-a0", late)])
        current = self.compare()
        self.assertEqual(self.delivery_of(current, "intent-a0"), "failed")
        self.assertEqual(current["coverage"]["missing"]["after"]["delivery_unknown_by_reason"], {})
        self.assertEqual(current["metrics"]["delivery_coverage"]["matched"], pinned["metrics"]["delivery_coverage"]["matched"])
        self.assertEqual(current["coverage"]["changes_pp"], pinned["coverage"]["changes_pp"])
        self.assertEqual(self.claims(current), self.claims(pinned))
        self.assertEqual(current["detail"], pinned["detail"])
        self.assertEqual(current["elapsed"], pinned["elapsed"])
        # The pinned read at its own as_of is unchanged by the late receipt.
        def evidence(view: dict) -> dict:
            view = json.loads(json.dumps(view))
            view["pinned"].pop("generation")
            view["coverage"].pop("sources")
            return view

        self.assertEqual(evidence(self.compare(request={"as_of": pinned_at})), evidence(pinned))
        # The unpinned read differs from the pinned one only in its as_of and identity, never in what it says about a request.
        self.assertEqual(current["counts"], pinned["counts"])
        self.assertEqual(current["strata"], pinned["strata"])
        # Outside the comparison the AT05 projection still sees the conflict as of the read.
        with outcome_quality.read_scope(self.store):
            facts = outcome_quality.performance_rows(self.store, self.now)
        self.assertEqual((facts["out-a0"]["status"], facts["out-a0"]["reason"]), ("unknown", "conflicting_delivery_link"))

    def test_a_conflict_timed_by_the_horizon_still_counts(self) -> None:
        rows, anchor = self.delivery_pair()
        rows.append(self.late_task("out-a0", anchor + dt.timedelta(hours=3)))
        self.emit(rows)
        view = self.compare()
        self.assertEqual(self.delivery_of(view, "intent-a0"), "unknown")
        self.assertEqual(view["coverage"]["missing"]["after"]["delivery_unknown_by_reason"], {"conflicting_link": 1})
        self.assertEqual(view["metrics"]["delivery_coverage"]["matched"]["after"]["numerator"], 11)
        # A receipt after the horizon that would resolve nothing leaves the reason as the horizon saw it.
        self.emit([self.late_task("out-a0", self.now - dt.timedelta(hours=1), task="task-third")])
        self.assertEqual(self.compare()["coverage"]["missing"]["after"]["delivery_unknown_by_reason"], {"conflicting_link": 1})

    def test_a_late_attempt_or_boundary_changes_neither_the_state_nor_the_unknown_reason(self) -> None:
        rows = []
        for n in range(12):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n, delivered=True if n > 3 else None)
        # a0, a1: no delivery link. a1 has a second attempt by its horizon; a2, a3 have only a start boundary, and a3 a
        # disagreeing second start by its horizon.
        for name in ("a1",):
            rows.append(self.ev("session.bound", f"out-{name}", self.anchor("after", 1) + dt.timedelta(hours=1), attempt_id="att-2"))
        for index, name in ((2, "a2"), (3, "a3")):
            t0 = self.anchor("after", index)
            start = {**timing(self.next_seq(), f"out-{name}", t0, t0, "verified"), "at": zulu(t0 + dt.timedelta(minutes=5))}
            start.pop("end_at"), start.pop("terminal_state")
            rows.append(start)
            if name == "a3":
                rows.append({**start, "event_id": hashlib.sha256(f"second-{name}".encode()).hexdigest()[:32], "start_at": zulu(t0 + dt.timedelta(minutes=1)),
                             "at": zulu(t0 + dt.timedelta(minutes=6))})
        self.emit(rows)
        expected = {"intent-a0": "missing_link", "intent-a1": "ambiguous_attempts", "intent-a2": "missing_boundary",
                    "intent-a3": "invalid_boundary"}

        def reasons(view: dict) -> tuple[dict, dict]:
            return (view["coverage"]["missing"]["after"]["delivery_unknown_by_reason"],
                    {row["request_id"]: row["delivery"] for row in view["detail"] if row["request_id"] in expected})

        clean = self.compare()
        self.assertEqual(reasons(clean), (dict(Counter(expected.values())), dict.fromkeys(expected, "unknown")))
        # Weeks later: a second attempt for a0, a disagreeing start for a2 and a second task for a1; none was known by the horizon.
        late = self.now - dt.timedelta(hours=1)
        a2 = self.anchor("after", 2)
        self.emit([self.ev("session.bound", "out-a0", late, attempt_id="att-9"),
                   {**timing(self.next_seq(), "out-a2", a2 + dt.timedelta(minutes=2), a2, "verified"), "at": zulu(late),
                    "task_id": "task-out-a2", "end_at": None, "terminal_state": None},
                   {**self.late_task("out-a1", late), "end_at": None, "terminal_state": None}])
        later = self.compare()
        self.assertEqual(reasons(later), reasons(clean))
        self.assertEqual(self.claims(later), self.claims(clean))

    def test_a_terminal_delivery_known_only_after_the_horizon_stays_not_by_horizon(self) -> None:
        rows = []
        for n in range(12):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n, delivered=True if n > 0 else None)
        self.emit(rows)
        t0 = self.anchor("after", 0)
        # A receipt timed after the horizon reports a delivery inside it: it was not known by the horizon.
        self.emit([{**timing(self.next_seq(), "out-a0", t0, t0 + dt.timedelta(hours=1), "verified"),
                    "at": zulu(t0 + dt.timedelta(days=5))}])
        view = self.compare()
        self.assertEqual(self.delivery_of(view, "intent-a0"), "not_by_horizon")
        self.assertEqual(view["metrics"]["verified_results"]["matched"]["after"]["numerator"], 11)

    # AT12: the one-way rule. A request's delivery reads the same pinned and unpinned, except that a request whose horizon
    # evidence shows only an absence reads not_by_horizon once a terminal delivery report for one of its own outcomes
    # arrives, and never moves back. Adapted from the five LateEvidence probes of the M7 follow-up checks.

    def late_summary(self, view: dict, requests: list[str]) -> dict:
        metrics = view["metrics"]
        return {"delivery": {request: self.delivery_of(view, request) for request in requests},
                "unknown_by_reason": view["coverage"]["missing"]["after"]["delivery_unknown_by_reason"],
                "after_delivery_coverage": metrics["delivery_coverage"]["matched"]["after"],
                "claims": {name: (metrics[name]["claim"], metrics[name].get("withheld_reasons"), metrics[name]["matched"]["after"])
                           for name in ("verified_results", "verified_given_evidence")}}

    def late_pair(self, after_rows) -> None:
        rows = []
        for n in range(12):
            rows += self.work(f"b{n}", "before", n, delivered=True)
        for n in range(12):
            rows += after_rows(n)
        self.emit(rows)

    def late_reads(self, late_rows, requests: list[str]) -> tuple[dict, dict]:
        """(pinned, unpinned) summaries around receipts timed weeks after every request's horizon; the pinned read reproduces."""
        pinned_at = zulu(self.now - dt.timedelta(hours=2))
        pinned = self.compare(request={"as_of": pinned_at})
        late = self.now - dt.timedelta(hours=1)
        for request in requests:
            self.assertGreater(late - self.anchor("after", int(request[len("intent-a"):])), dt.timedelta(days=7))
        self.emit(late_rows(late))
        current = self.compare()
        self.assertEqual(self.late_summary(self.compare(request={"as_of": pinned_at}), requests), self.late_summary(pinned, requests),
                         "a pinned read never changes")
        return self.late_summary(pinned, requests), self.late_summary(current, requests)

    def test_a_late_second_task_never_moves_a_not_by_horizon_request_to_unknown(self) -> None:
        # a0, a1 are delivered five days after their anchors (after the 72-hour horizon); weeks later a receipt names a second
        # task for each outcome. Base (rules version 2): pinned not_by_horizon, unpinned unknown (missing_link: 2), 10/12.
        def after(n: int) -> list[dict]:
            rows = self.work(f"a{n}", "after", n, delivered=None if n < 2 else True)
            if n < 2:
                t0 = self.anchor("after", n)
                rows.append(timing(self.next_seq(), f"out-a{n}", t0 + dt.timedelta(days=5), t0 + dt.timedelta(days=5, hours=1), "verified"))
            return rows
        self.late_pair(after)
        requests = ["intent-a0", "intent-a1"]
        pinned, current = self.late_reads(lambda late: [self.late_task(f"out-a{n}", late) for n in range(2)], requests)
        self.assertEqual(current, pinned)
        self.assertEqual(pinned["delivery"], dict.fromkeys(requests, "not_by_horizon"))
        self.assertEqual((pinned["unknown_by_reason"], pinned["after_delivery_coverage"]["numerator"]), ({}, 12))
        self.assertEqual({name: claim[0] for name, claim in current["claims"].items()},
                         {"verified_results": "comparable", "verified_given_evidence": "comparable"})
        # Outside the comparison the AT05 projection still sees the conflict as of the read.
        with outcome_quality.read_scope(self.store):
            self.assertEqual(outcome_quality.performance_rows(self.store, self.now)["out-a0"]["reason"], "conflicting_delivery_link")

    def test_a_late_retry_first_seen_after_the_horizon_never_decides_delivery(self) -> None:
        # a0, a1 have no link by their horizon; weeks later a retry outcome of each request starts and is delivered.
        # Base: unpinned not_by_horizon with coverage 12/12.
        self.late_pair(lambda n: self.work(f"a{n}", "after", n, delivered=None if n < 2 else True))

        def late_rows(late: dt.datetime) -> list[dict]:
            rows = []
            for n in range(2):
                oid = f"out-a{n}-retry"
                rows += [self.ev("outcome.started", oid, late - dt.timedelta(hours=1), parent_intent_id=f"intent-a{n}", attempt_id="att-2",
                                 actor_origin="agent", workflow_identity="def-new", workflow_kind="implementation"),
                         timing(self.next_seq(), oid, late - dt.timedelta(hours=1), late, "verified")]
            return rows
        pinned, current = self.late_reads(late_rows, ["intent-a0", "intent-a1"])
        self.assertEqual(current, pinned)
        self.assertEqual(current["delivery"], {"intent-a0": "unknown", "intent-a1": "unknown"})
        self.assertEqual((current["unknown_by_reason"], current["after_delivery_coverage"]["numerator"]), ({"missing_link": 2}, 10))

    def test_an_outcome_first_seen_after_the_horizon_never_decides_delivery(self) -> None:
        # One read: a0 has no link by its horizon, and a retry outcome is first seen and delivered five days after the anchor.
        # Base: a0 read not_by_horizon with coverage 12/12.
        def after(n: int) -> list[dict]:
            rows = self.work(f"a{n}", "after", n, delivered=None if n == 0 else True)
            if n == 0:
                t0 = self.anchor("after", 0) + dt.timedelta(days=5)
                rows += [self.ev("outcome.started", "out-a0-retry", t0, parent_intent_id="intent-a0", attempt_id="att-2", actor_origin="agent",
                                 workflow_identity="def-new", workflow_kind="implementation"),
                         timing(self.next_seq(), "out-a0-retry", t0, t0 + dt.timedelta(hours=1), "verified")]
            return rows
        self.late_pair(after)
        view = self.compare()
        self.assertEqual(self.delivery_of(view, "intent-a0"), "unknown")
        self.assertEqual(view["coverage"]["missing"]["after"]["delivery_unknown_by_reason"], {"missing_link": 1})
        self.assertEqual(view["metrics"]["delivery_coverage"]["matched"]["after"]["numerator"], 11)
        self.assertEqual(view["counts"]["after"]["matched"], 12)  # the retry adds no request

    def test_a_late_delivery_link_is_the_one_permitted_change_and_never_moves_back(self) -> None:
        # a0, a1: no delivery link by the horizon; weeks later a verified task interval (start, end and receipt) arrives.
        self.late_pair(lambda n: self.work(f"a{n}", "after", n, delivered=None if n < 2 else True))
        requests = ["intent-a0", "intent-a1"]
        pinned_at = zulu(self.now - dt.timedelta(hours=2))
        pinned, current = self.late_reads(
            lambda late: [timing(self.next_seq(), f"out-a{n}", late - dt.timedelta(minutes=30), late, "verified") for n in range(2)], requests)
        self.assertEqual(pinned["delivery"], dict.fromkeys(requests, "unknown"))
        self.assertEqual((pinned["unknown_by_reason"], pinned["after_delivery_coverage"]["numerator"]), ({"missing_link": 2}, 10))
        self.assertEqual(current["delivery"], dict.fromkeys(requests, "not_by_horizon"))
        self.assertEqual((current["unknown_by_reason"], current["after_delivery_coverage"]["numerator"]), ({}, 12))
        # Never a verified result: the late delivery counts against its side.
        self.assertEqual(current["claims"]["verified_results"][2], pinned["claims"]["verified_results"][2])
        # Never back: a second task and another attempt arrive later still; the request stays not_by_horizon.
        later = self.now - dt.timedelta(minutes=30)
        self.emit([row for n in range(2) for row in (self.late_task(f"out-a{n}", later, task="task-third", state="failed"),
                                                      self.ev("session.bound", f"out-a{n}", later, attempt_id="att-9"))])
        self.assertEqual(self.late_summary(self.compare(), requests), current)
        self.assertEqual(self.late_summary(self.compare(request={"as_of": pinned_at}), requests), pinned)

    def test_a_late_end_boundary_is_the_one_permitted_change_and_never_moves_back(self) -> None:
        # a0, a1: a task start by the horizon but no end (missing_boundary); the end arrives weeks later.
        def after(n: int) -> list[dict]:
            if n >= 2:
                return self.work(f"a{n}", "after", n, delivered=True)
            t0 = self.anchor("after", n)
            start = {**timing(self.next_seq(), f"out-a{n}", t0, t0, "verified"), "at": zulu(t0 + dt.timedelta(minutes=5)), "task_id": f"task-a{n}"}
            start.pop("end_at"), start.pop("terminal_state")
            return self.work(f"a{n}", "after", n, delivered=None) + [start]
        self.late_pair(after)
        requests = ["intent-a0", "intent-a1"]

        def end(at: dt.datetime, n: int, state: str = "verified") -> dict:
            return {**timing(self.next_seq(), f"out-a{n}", self.anchor("after", n), at, state), "task_id": f"task-a{n}"}
        pinned, current = self.late_reads(lambda late: [end(late, n) for n in range(2)], requests)
        self.assertEqual((pinned["delivery"], pinned["unknown_by_reason"]), (dict.fromkeys(requests, "unknown"), {"missing_boundary": 2}))
        self.assertEqual((current["delivery"], current["unknown_by_reason"]), (dict.fromkeys(requests, "not_by_horizon"), {}))
        # A later report disagreeing with that end makes the task conflict as of the read; the report already held stays.
        self.emit([end(self.now - dt.timedelta(minutes=30), n, "failed") for n in range(2)])
        with outcome_quality.read_scope(self.store):
            self.assertEqual(outcome_quality.performance_rows(self.store, self.now)["out-a0"]["status"], "unknown")
        self.assertEqual(self.late_summary(self.compare(), requests), current)

    def stale_and_done(self, order: tuple[str, str]) -> list[tuple[str, dict]]:
        """a0 has no link by its horizon. After it, a stale task names out-a0 with only a start and a completed task names it
        with a start, an end and a terminal state, emitted in ``order``; the (delivery, unknown reasons) after each receipt."""
        t0 = self.anchor("after", 0)
        stale = {**timing(self.next_seq(), "out-a0", t0 + dt.timedelta(hours=90), t0 + dt.timedelta(hours=90), "verified"),
                 "at": zulu(t0 + dt.timedelta(hours=90, minutes=1)), "task_id": "task-stale"}
        stale.pop("end_at"), stale.pop("terminal_state")
        done = {**timing(self.next_seq(), "out-a0", t0 + dt.timedelta(hours=95), t0 + dt.timedelta(hours=101), "verified"),
                "task_id": "task-done"}
        self.late_pair(lambda n: self.work(f"a{n}", "after", n, delivered=None if n == 0 else True))

        def state() -> tuple[str, dict]:
            view = self.compare()
            return self.delivery_of(view, "intent-a0"), view["coverage"]["missing"]["after"]["delivery_unknown_by_reason"]
        seen = [state()]
        for name in order:
            self.emit([{"done": done, "stale": stale}[name]])
            seen.append(state())
        # The AT05 projection outside the comparison sees two task links, a conflict, as of the read.
        with outcome_quality.read_scope(self.store):
            self.assertEqual(outcome_quality.performance_rows(self.store, self.now)["out-a0"]["reason"], "conflicting_delivery_link")
        return seen

    def test_a_stale_second_task_after_the_report_never_moves_the_request_back(self) -> None:
        self.assertEqual(self.stale_and_done(("done", "stale")),
                         [("unknown", {"missing_link": 1}), ("not_by_horizon", {}), ("not_by_horizon", {})])

    def test_a_report_after_a_stale_second_task_is_still_a_terminal_report(self) -> None:
        self.assertEqual(self.stale_and_done(("stale", "done")),
                         [("unknown", {"missing_link": 1}), ("unknown", {"missing_link": 1}), ("not_by_horizon", {})])

    def shared_task(self, gap: dt.timedelta) -> tuple[dict, dict]:
        """a0 and a1 have no link by their horizons. Weeks later one task group (task-shared) names out-a0 with a start, an end
        and a terminal state, and ``gap`` later names out-a1 with the same values; the (pinned, unpinned) summaries."""
        self.late_pair(lambda n: self.work(f"a{n}", "after", n, delivered=None if n < 2 else True))

        def late_rows(late: dt.datetime) -> list[dict]:
            rows = [self.late_task(f"out-a{n}", late - dt.timedelta(minutes=30), task="task-shared") for n in range(2)]
            rows[1]["at"] = zulu(late - dt.timedelta(minutes=30) + gap)
            return rows
        pinned, current = self.late_reads(late_rows, ["intent-a0", "intent-a1"])
        # AT05 cannot tell which outcome a task naming two outcomes delivered: a conflicting link for each, as of the read.
        with outcome_quality.read_scope(self.store):
            facts = outcome_quality.performance_rows(self.store, self.now)
        self.assertEqual((facts["out-a0"]["reason"], facts["out-a1"]["reason"]), ("conflicting_delivery_link",) * 2)
        return ({"delivery": pinned["delivery"], "unknown": pinned["unknown_by_reason"]},
                {"delivery": current["delivery"], "unknown": current["unknown_by_reason"]})

    def test_a_task_naming_two_outcomes_is_a_terminal_report_for_neither(self) -> None:
        # A report that cannot be established from the AT05 delivery sources keeps the horizon's unknown reason (base: the same).
        neither = {"delivery": {"intent-a0": "unknown", "intent-a1": "unknown"}, "unknown": {"missing_link": 2}}
        self.assertEqual(self.shared_task(dt.timedelta(0)), (neither, neither))

    def test_a_clean_report_stays_a_report_when_its_task_later_names_another_outcome(self) -> None:
        pinned, current = self.shared_task(dt.timedelta(minutes=20))
        self.assertEqual(pinned, {"delivery": {"intent-a0": "unknown", "intent-a1": "unknown"}, "unknown": {"missing_link": 2}})
        self.assertEqual(current, {"delivery": {"intent-a0": "not_by_horizon", "intent-a1": "unknown"}, "unknown": {"missing_link": 1}})

    def test_a_defect_timed_by_the_horizon_stays_unknown_with_its_reason(self) -> None:
        rows = []
        for n in range(12):
            rows += self.work(f"b{n}", "before", n)
            rows += self.work(f"a{n}", "after", n, delivered=True if n > 2 else None)
        # By the horizon: a0 two task links (conflicting_link), a1 two attempts without a link (ambiguous_attempts),
        # a2 two disagreeing starts of one task (invalid_boundary).
        a0, a1, a2 = (self.anchor("after", n) for n in range(3))
        rows += [self.late_task("out-a0", a0 + dt.timedelta(hours=1), task="task-one"), self.late_task("out-a0", a0 + dt.timedelta(hours=2), task="task-two"),
                 self.ev("session.bound", "out-a1", a1 + dt.timedelta(hours=1), attempt_id="att-2")]
        start = {**timing(self.next_seq(), "out-a2", a2, a2, "verified"), "at": zulu(a2 + dt.timedelta(minutes=5)), "task_id": "task-a2"}
        start.pop("end_at"), start.pop("terminal_state")
        rows += [start, {**start, "event_id": hashlib.sha256(b"second-a2").hexdigest()[:32], "start_at": zulu(a2 + dt.timedelta(minutes=1)),
                         "at": zulu(a2 + dt.timedelta(minutes=6))}]
        self.emit(rows)
        expected = {"intent-a0": "conflicting_link", "intent-a1": "ambiguous_attempts", "intent-a2": "invalid_boundary"}

        def reasons(view: dict) -> tuple[dict, dict]:
            return (view["coverage"]["missing"]["after"]["delivery_unknown_by_reason"],
                    {request: self.delivery_of(view, request) for request in expected})
        clean = self.compare()
        self.assertEqual(reasons(clean), (dict(Counter(expected.values())), dict.fromkeys(expected, "unknown")))
        # Weeks later a terminal delivery report arrives for each outcome; a defect timed by the horizon is never overridden.
        late = self.now - dt.timedelta(hours=1)
        self.emit([timing(self.next_seq(), "out-a1", late - dt.timedelta(minutes=30), late, "verified"),
                   {**timing(self.next_seq(), "out-a2", a2, late, "verified"), "task_id": "task-a2"},
                   self.late_task("out-a0", late, task="task-one")])
        later = self.compare()
        self.assertEqual(reasons(later), reasons(clean))
        self.assertEqual(self.claims(later), self.claims(clean))

    def oa_run(self, rid: str, index: int, done: dt.timedelta) -> list[dict]:
        """An OA implementation run on the after side whose exact single-attempt OA Run proof completes ``done`` after its anchor."""
        t0, oid, commit = self.anchor("after", index), f"out-{rid}", "c" * 40
        run = lambda kind, at, **extra: self.ev(kind, oid, at, **{"measurement_version": 2, "attempt_id": f"att-{rid}",
                                                                   "native_session_id": f"sess-{rid}", **extra})
        return [run("outcome.started", t0, attempt_id=None, native_session_id=None, parent_intent_id=f"intent-{rid}", actor_origin="agent",
                    workflow_identity="def-new", workflow_kind="implementation"),
                run("session.bound", t0 + dt.timedelta(minutes=1)),
                run("result.produced", t0 + done - dt.timedelta(minutes=2), status="succeeded", commit=commit),
                run("check.result", t0 + done - dt.timedelta(minutes=1), status="succeeded", commit=commit),
                run("outcome.disposition", t0 + done, disposition="satisfied")]

    def test_an_oa_run_proof_after_the_horizon_is_kept_when_a_later_attempt_breaks_it(self) -> None:
        rows = []
        for n in range(12):
            rows += self.work(f"b{n}", "before", n)
            rows += self.oa_run("a0", 0, dt.timedelta(days=5)) if n == 0 else self.work(f"a{n}", "after", n)
        self.emit(rows)
        t0 = self.anchor("after", 0)
        # Between the horizon and the proof the request has only an absence by its horizon and no report: unknown.
        early = self.compare(request={"as_of": zulu(t0 + dt.timedelta(days=4))})
        self.assertEqual(self.delivery_of(early, "intent-a0"), "unknown")
        self.assertEqual(early["coverage"]["missing"]["after"]["delivery_unknown_by_reason"], {"missing_link": 1})
        pinned_at = zulu(self.now - dt.timedelta(hours=2))
        pinned = self.compare(request={"as_of": pinned_at})
        self.assertEqual(self.delivery_of(pinned, "intent-a0"), "not_by_horizon")
        # Weeks later a second attempt of the same outcome: the AT05 projection loses the proof, the comparison keeps it.
        self.emit([self.ev("session.bound", "out-a0", self.now - dt.timedelta(hours=1), measurement_version=2, attempt_id="att-other",
                           native_session_id="sess-other")])
        with outcome_quality.read_scope(self.store):
            self.assertEqual(outcome_quality.performance_rows(self.store, self.now)["out-a0"]["status"], "unknown")
        current = self.compare()
        self.assertEqual(self.delivery_of(current, "intent-a0"), "not_by_horizon")
        self.assertEqual(self.late_summary(current, ["intent-a0"]), self.late_summary(pinned, ["intent-a0"]))
        self.assertEqual(self.late_summary(self.compare(request={"as_of": pinned_at}), ["intent-a0"]), self.late_summary(pinned, ["intent-a0"]))

    def test_the_delivery_horizon_rule_is_versioned_in_the_comparison_key(self) -> None:
        rows, _anchor = self.delivery_pair()
        self.emit(rows)
        view = self.compare()
        self.assertEqual((view["pinned"]["rules"]["version"], view["pinned"]["definitions"]["rules"]), (4, 4))
        self.assertEqual(view["pinned"]["definitions"]["matched_comparison"], 1)  # the request shape is unchanged
        self.assertIn("horizon", view["pinned"]["rules"]["delivery"])
        # An earlier (rules version 3) key for the same request and as_of reads as a different comparison, never the same one.
        with mock.patch.dict(outcome_quality.COMPARISON_RULES, {"version": 3}):
            earlier = self.compare()
        self.assertNotEqual(earlier["comparison_key"], view["comparison_key"])

    def test_the_one_way_rule_raises_only_the_comparison_metric_version(self) -> None:
        rows, _anchor = self.delivery_pair()
        self.emit(rows)
        view = self.compare()
        self.assertEqual(view["metric_versions"], {"feedback_matched_comparison": 4, "feedback_matched_token_efficiency": 1})  # AT15
        self.assertEqual(view["version"], 1)  # MATCHED_COMPARISON_VERSION, the request shape
        self.assertIn("One-way", view["pinned"]["rules"]["delivery"])
        self.assertIn("lineage as of as_of", view["pinned"]["rules"]["delivery"])  # membership is not frozen at the horizon
        self.assertIn("a task group naming it and no other outcome", view["pinned"]["rules"]["delivery"])
        # A consumer keyed by metric version sees a different comparison under the earlier metric version.
        with mock.patch.dict(outcome_quality.MATCHED_COMPARISON_METRIC_VERSIONS, {"feedback_matched_comparison": 3}):
            self.assertNotEqual(self.compare()["comparison_key"], view["comparison_key"])
        catalog = {row["metric_id"]: row for row in metric_catalog.catalog_rows()}
        comparison = catalog["feedback_matched_comparison"]["derivation"]
        self.assertTrue(comparison.startswith("Version 4. Comparison rules version 4."), comparison[:60])
        for phrase in ("One-way rule", "unknown to not_by_horizon, never back", "first seen after it never decides delivery",
                       "conflicting_link, ambiguous_attempts or invalid_boundary timed by the horizon stays unknown",
                       "For the delivery evidence", "follow AT02 lineage as of as_of", "Receipts timed after as_of never change a pinned read",
                       "a task group naming two outcomes is a report for neither"):
            self.assertIn(phrase, comparison)
        self.assertTrue(catalog["feedback_matched_token_efficiency"]["derivation"].startswith("Version 1."))

    def test_horizon_classification_declares_what_the_lineage_pass_declares(self) -> None:
        # Drift guard: the horizon re-classification over every visible receipt equals the lineage pass's own facts.
        t0 = self.anchor("before", 3)
        rows = self.request("g0", "before", 3, source_version="v1", client="Codex", model="gpt-5", effort="high",
                            channel="text", native_session_id="sess-g0")
        rows += [self.ev("feedback.recorded", "out-g0", t0 + dt.timedelta(hours=1), feedback_id="fb-g0", source_version="v2",
                         workflow_identity="def-other", workflow_kind="research", client="Claude"),
                 receipt(self.next_seq(), "outcome.started", "out-g1", at=zulu(t0), parent_intent_id="intent-g1", workflow_identity=7,
                         outcome_kind=3)]
        self.emit(rows)
        with outcome_quality.read_scope(self.store):
            found, _decided = outcome_quality.lineage(self.store, self.now)
        # The fixture exercises the declared facts, so an equal empty classification cannot pass by accident.
        self.assertTrue(any(len(item["clients"]) == 2 and item["start_models"] and item["start_efforts"] and len(item["source_versions"]) == 2
                            and len(item["workflow_kinds"]) == 2 and item["channels"] and item["sessions"] and item["projects"]
                            for item in found.values()))
        for key, item in found.items():
            with self.subTest(outcome=key[1]):
                facts = outcome_quality._classification(item["timed_rows"])
                self.assertEqual(facts, {name: item[name] for name in facts})
                self.assertIs(outcome_quality._classified_by(item, item["last_at"]), item)

    def membership_state(self, view: dict, request: str = "intent-a0") -> tuple:
        row = next((r for r in view["detail"] if r["request_id"] == request), None)
        return (row and row["delivery"]), view["coverage"]["missing"]["after"]["delivery_unknown_by_reason"]

    def test_a_filtered_request_with_no_outcome_by_its_horizon_is_an_exclusion_not_a_crash(self) -> None:
        # AT16, the M8 empty-pool probe. intent-x starts with a def-other outcome; its only def-new outcome is first seen five
        # days later, after the 72-hour horizon. Filtered by workflow_identity def-new, the request keeps only that late outcome,
        # so it has nothing to judge by its horizon. Before AT16 this raised StopIteration and failed the whole read.
        rows = []
        for n in range(12):
            rows += self.work(f"b{n}", "before", n) + self.work(f"a{n}", "after", n)
        self.emit(rows)
        filtered = {"workflow_identity": "def-new"}
        baseline = self.compare(request=filtered)
        t0 = self.anchor("after", 13)
        self.emit([self.ev("outcome.started", "out-x-first", t0, parent_intent_id="intent-x", attempt_id="att-1", actor_origin="agent",
                           workflow_identity="def-other", workflow_kind="implementation"),
                   self.ev("outcome.started", "out-x-late", t0 + dt.timedelta(days=5), parent_intent_id="intent-x", attempt_id="att-2",
                           actor_origin="agent", workflow_identity="def-new", workflow_kind="implementation")])
        view = self.compare(request=filtered)
        self.assertNotEqual(view["status"], "error", view.get("error"))
        after = view["counts"]["after"]
        # Counted once, under its own reason, on its side; never classified, matched or listed.
        self.assertEqual(after["excluded_by_reason"]["no_outcome_by_horizon"], 1)
        self.assertEqual(view["counts"]["before"]["excluded_by_reason"]["no_outcome_by_horizon"], 0)
        self.assertEqual(after["population"], baseline["counts"]["after"]["population"] + 1)
        self.assertEqual(after["excluded"], baseline["counts"]["after"]["excluded"] + 1)
        self.assertEqual(after["population"], after["raw"] + after["excluded"])
        self.assertEqual(sum(after["excluded_by_reason"].values()), after["excluded"])
        self.assertNotIn("intent-x", {row["request_id"] for row in view["detail"]})
        # Every request with an outcome by its horizon reads exactly as before: delivery, coverage, metrics, tokens and claims.
        for name in ("status", "reasons", "maturity", "detail", "strata", "metrics", "tokens", "claims", "matching",
                     "composition", "exposure", "elapsed", "change"):
            with self.subTest(section=name):
                self.assertEqual(view[name], baseline[name])
        # coverage.sources describes the read (receipts ingested), not the evidence; every other coverage value is unchanged.
        self.assertEqual({k: v for k, v in view["coverage"].items() if k != "sources"},
                         {k: v for k, v in baseline["coverage"].items() if k != "sources"})
        for side in ("before", "after"):
            self.assertEqual({k: v for k, v in view["counts"][side].items() if k not in ("population", "excluded", "excluded_by_reason")},
                             {k: v for k, v in baseline["counts"][side].items() if k not in ("population", "excluded", "excluded_by_reason")})
            self.assertEqual(view["pinned"]["populations"][side], baseline["pinned"]["populations"][side])
        # Unfiltered, the request keeps its def-other outcome by the horizon and is classified as before (other_version).
        unfiltered = self.compare()
        self.assertEqual(unfiltered["counts"]["after"]["excluded_by_reason"]["no_outcome_by_horizon"], 0)
        # The rules text and the catalogue name the exclusion under the raised versions.
        self.assertEqual((view["pinned"]["rules"]["version"], view["metric_versions"]["feedback_matched_comparison"]), (4, 4))
        self.assertIn("no_outcome_by_horizon", view["pinned"]["rules"]["exclusion"])
        catalog = {row["metric_id"]: row for row in metric_catalog.catalog_rows()}
        self.assertIn("excluded as no_outcome_by_horizon", catalog["feedback_matched_comparison"]["derivation"])
        self.assertEqual(unfiltered["counts"]["after"]["excluded_by_reason"]["other_version"], 1)

    def test_request_membership_follows_lineage_as_of_as_of_the_documented_exception(self) -> None:
        # AT16, the M8 membership probe, kept as the exception Jo chose on December 17, 2026 (option A): a request's outcomes are
        # AT02 lineage as of as_of. intent-a0 has out-a0 (no link) and out-a0b (delivered 2 h after the anchor) by its horizon, so
        # it reads verified. Weeks later a second outcome.started for out-a0b names another intent: the unpinned read loses that
        # outcome and reads unknown (missing_link); the pinned read never changes.
        rows = []
        for n in range(12):
            rows += self.work(f"b{n}", "before", n, delivered=True)
            rows += self.work(f"a{n}", "after", n, delivered=None if n == 0 else True)
        t0 = self.anchor("after", 0)
        rows += [self.ev("outcome.started", "out-a0b", t0 + dt.timedelta(minutes=10), parent_intent_id="intent-a0", attempt_id="att-2",
                         actor_origin="agent", workflow_identity="def-new", workflow_kind="implementation"),
                 timing(self.next_seq(), "out-a0b", t0 + dt.timedelta(minutes=10), t0 + dt.timedelta(hours=2), "verified")]
        self.emit(rows)
        pinned_at = zulu(self.now - dt.timedelta(hours=2))
        pinned = self.membership_state(self.compare(request={"as_of": pinned_at}))
        self.emit([self.ev("outcome.started", "out-a0b", self.now - dt.timedelta(hours=1), parent_intent_id="intent-other", attempt_id="att-3",
                           actor_origin="agent", workflow_identity="def-new", workflow_kind="implementation")])
        current = self.membership_state(self.compare())
        again = self.membership_state(self.compare(request={"as_of": pinned_at}))
        self.assertEqual(pinned, ("verified", {}))
        self.assertEqual(again, pinned)
        self.assertEqual(current, ("unknown", {"missing_link": 1}))


# --------------------------------------------------------------------------- AT08 actionable findings

FINDINGS = {"version": 1}
JOIN = "c1:oa_join/missing_delivery_link"
FAILED = "c1:delivery/failed"


class FindingsCase(MatchedComparisonCase):
    """Synthetic receipts through the real receipt path into an isolated store; findings are read, never applied."""

    def start(self, oid: str, at: dt.datetime, project: str, *, intent: str | None = None, delivered: bool | None = None,
              workflow: str = "def-impl", **extra) -> list[dict]:
        rows = [self.ev("outcome.started", oid, at, project_id=project, workflow_identity=workflow,
                        parent_intent_id=intent or f"intent-{oid}", attempt_id="att-1", **extra)]
        if delivered is not None:
            rows.append(timing(self.next_seq(), oid, at, at + dt.timedelta(minutes=30), "verified" if delivered else "failed"))
        return rows

    def batch(self, prefix: str, first: dt.date, project: str, count: int, delivered: bool | None, *, days: int = 1) -> list[dict]:
        rows = []
        for n in range(count):
            rows += self.start(f"{prefix}-{n}", local_at(first + dt.timedelta(days=n % days), 9, n), project, delivered=delivered)
        return rows

    def two_projects(self) -> None:
        """Repeated missing delivery links in two projects, beside delivered work in both."""
        day = self.day.astimezone(CHICAGO).date()
        self.emit(self.batch("a-miss", day, "proj-a", 3, None) + self.batch("b-miss", day + dt.timedelta(days=1), "proj-b", 2, None)
                  + self.batch("a-ok", day, "proj-a", 3, True) + self.batch("b-ok", day, "proj-b", 2, True))

    def findings(self, findings: dict | None = None, request: dict | None = None, *, now: dt.datetime | None = None) -> dict:
        view = self.read({"findings": {**FINDINGS, **(findings or {})}, **(request or {})}, now=now)
        self.assertIn("findings", view, "the feedback read returns no findings section")
        return view["findings"]

    def cause(self, view: dict, key: str) -> dict:
        matches = [f for f in view["findings"] if f["cause_key"] == key]
        self.assertEqual(len(matches), 1, [f["cause_key"] for f in view["findings"]])
        return matches[0]


class FindingsCauseTests(FindingsCase):
    def test_repeated_signals_across_two_projects_are_one_actionable_cause_with_every_project_count(self) -> None:
        self.two_projects()
        plain = self.read()
        # Counterexample: the earlier read counts the symptom but returns no cause, owner action or recovery check.
        self.assertEqual(plain["supported_starts"]["missing_by_reason"], {"missing_delivery_link": 5})
        self.assertNotIn("findings", plain)
        view = self.findings()
        self.assertEqual(view["status"], "findings", view.get("status_reasons"))
        self.assertEqual(view["actionable"], 1)
        finding = self.cause(view, JOIN)
        self.assertEqual((finding["boundary"], finding["reason"], finding["evidence_class"]), ("oa_join", "missing_delivery_link", "observed"))
        affected = finding["affected"]
        self.assertEqual((affected["count"], affected["denominator"], affected["share"], affected["unit"]), (5, 10, 0.5, "outcomes"))
        self.assertEqual(affected["projects"]["rows"], [{"key": "proj-a", "count": 3}, {"key": "proj-b", "count": 2}])
        self.assertEqual((affected["projects"]["distinct"], affected["projects"]["total"]), (2, 5))
        self.assertEqual(affected["workflows"]["rows"], [{"key": "def-impl", "count": 5}])
        self.assertEqual(finding["severity"], "high")
        self.assertEqual(finding["boundaries"], {"emission": "not_established", "ingestion": "observed", "oa_join": "gap",
                                                 "delivery": "not_inferred", "verified_use": "not_inferred", "human_feedback": "not_inferred"})
        self.assertEqual(finding["upstream"]["emission"], "not_established")
        self.assertEqual(finding["owner"]["acts"], "oa-producer")
        self.assertIn("AL08", finding["owner"]["existing_owner"])
        self.assertEqual(finding["producer_gap"]["field"], "timing.interval")
        self.assertFalse(finding["applied"])
        self.assertEqual(finding["timestamps"]["as_of"], zulu(self.now))
        self.assertEqual(finding["inputs"]["generation_run_id"], view["inputs"]["generation"]["run_id"])
        check = finding["recovery_check"]
        self.assertEqual((check["cause_key"], check["baseline"]["affected"], check["baseline"]["denominator"]), (JOIN, 5, 10))
        self.assertEqual(check["earliest_window_start_at"], zulu(self.window_end))
        self.assertEqual(sorted(finding["sample_outcome_ids"]), ["a-miss-0", "a-miss-1", "a-miss-2", "b-miss-0", "b-miss-1"])

    def test_an_independent_second_cause_is_its_own_finding(self) -> None:
        self.two_projects()
        day = self.day.astimezone(CHICAGO).date() + dt.timedelta(days=2)
        self.emit(self.batch("b-fail", day, "proj-b", 2, False))
        view = self.findings()
        self.assertEqual(view["actionable"], 2)
        join, failed = self.cause(view, JOIN), self.cause(view, FAILED)
        self.assertEqual((join["affected"]["count"], join["affected"]["denominator"]), (5, 12))
        self.assertEqual((failed["affected"]["count"], failed["affected"]["denominator"]), (2, 7))
        self.assertEqual(failed["affected"]["projects"]["rows"], [{"key": "proj-b", "count": 2}])
        self.assertEqual(failed["boundaries"]["oa_join"], "observed")
        self.assertEqual(failed["boundaries"]["delivery"], "gap")
        self.assertTrue(failed["product_recommendation"])
        self.assertFalse(join["product_recommendation"])
        self.assertNotEqual(join["finding_id"], failed["finding_id"])

    def test_a_kind_the_producer_never_links_is_an_evidence_gap_not_a_join_defect(self) -> None:
        self.two_projects()
        self.emit([self.started(f"rev-{n}", self.day + dt.timedelta(hours=n), kind="review", project_id="proj-a") for n in range(4)])
        view = self.findings()
        join = self.cause(view, JOIN)
        self.assertEqual((join["affected"]["count"], join["affected"]["denominator"]), (5, 10))
        self.assertEqual(join["outcome_kinds_with_links"], ["implementation"])
        gap = self.cause(view, "c1:oa_join/delivery_link_not_emitted_for_kind")
        self.assertEqual((gap["kind"], gap["actionable"], gap["evidence_class"]), ("evidence_gap", False, "absence"))
        self.assertEqual(gap["affected"]["outcome_kinds"]["rows"], [{"key": "review", "count": 4}])
        self.assertEqual((view["actionable"], view["status"]), (1, "findings"))

    def test_a_single_occurrence_is_below_threshold_and_a_quiet_population_is_no_finding(self) -> None:
        day = self.day.astimezone(CHICAGO).date()
        self.emit(self.batch("ok", day, "proj-a", 6, True) + self.batch("fail", day, "proj-a", 1, False))
        view = self.findings()
        self.assertEqual((view["status"], view["actionable"]), ("no_finding", 0))
        self.assertTrue(all(f["kind"] == "evidence_gap" and not f["actionable"] for f in view["findings"]))
        self.assertEqual(view["below_threshold"], [{"cause_key": FAILED, "boundary": "delivery", "count": 1, "denominator": 7}])

    def test_too_few_requests_are_insufficient_not_healthy(self) -> None:
        self.emit(self.batch("ok", self.day.astimezone(CHICAGO).date(), "proj-a", 2, True))
        view = self.findings()
        self.assertEqual(view["status"], "insufficient")
        self.assertIn("eligible_below_minimum:2<5", view["status_reasons"])

    def test_missing_upstream_link_evidence_names_the_producer_field(self) -> None:
        self.two_projects()
        at = self.day + dt.timedelta(days=3)
        rows = []
        for n in range(2):
            rows += self.start(f"recv-{n}", at + dt.timedelta(hours=n), "proj-b", delivered=True)
            rows.append(self.ev("phase.changed", f"recv-{n}", at + dt.timedelta(hours=n, minutes=40), upstream_result_version="rv1",
                                use_id=f"use-{n}", observed_use="used", actor_origin="agent", project_id="proj-b"))
        self.emit(rows)
        view = self.findings()
        finding = self.cause(view, "c1:verified_use/reference_without_upstream_outcome")
        self.assertEqual(finding["producer_gap"]["field"], "upstream_outcome_id")
        self.assertEqual(finding["affected"]["unit"], "receipts")
        self.assertEqual(finding["boundaries"]["delivery"], "observed")
        self.assertIsNone(finding["affected"]["projects"])
        self.assertIn("AL17A", finding["owner"]["existing_owner"])

    def test_an_unavailable_root_classifies_its_starts_at_ingestion_not_the_join(self) -> None:
        self.two_projects()
        rows = [{**row, "producer": OTHER_PRODUCER} for row in self.batch("o-miss", self.day.astimezone(CHICAGO).date(), "proj-c", 3, None)]
        write(self.other / "batch-x.jsonl", rows)
        outcomes.ingest_receipt_roots(self.store, self.config, self.now)
        import shutil
        shutil.rmtree(self.other)
        outcomes.ingest_receipt_roots(self.store, self.config, self.now)
        view = self.findings()
        self.assertEqual(view["status"], "partial")
        root = self.cause(view, "c1:ingestion/receipt_root_unavailable")
        self.assertEqual((root["affected"]["roots"], root["possibly_affected_starts"]), (["other_outcomes"], 3))
        self.assertEqual(root["boundaries"]["ingestion"], "gap")
        self.assertEqual(root["owner"]["acts"], "agent-telemetry")
        join = self.cause(view, JOIN)
        self.assertEqual(join["affected"]["count"], 5, "the unavailable root's starts are not blamed on the join")
        self.assertEqual(join["boundaries"]["ingestion"], "partial")

    def test_a_coverage_change_is_a_measurement_finding_never_a_product_recommendation(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n, delivered=n < 8)
            rows += self.work(f"a{n}", "after", n, delivered=True if n < 5 else None)
        self.emit(rows)
        comparison = {"version": 1, "change_at": zulu(self.change_at), "changed_dimension": "workflow_definition",
                      "before": "def-old", "after": "def-new"}
        view = self.findings(request={"comparison": comparison})
        finding = self.cause(view, "c1:measurement/delivery_coverage_changed")
        self.assertFalse(finding["product_recommendation"])
        self.assertEqual(finding["evidence_class"], "measurement_change")
        self.assertEqual(finding["coverage_change_pp"], -50.0)
        self.assertEqual(finding["compared"]["after"], {"numerator": 5, "denominator": 10, "value": 0.5})
        self.assertIsNone(finding["recovery_check"])
        self.assertFalse(any(f["cause_key"].startswith("c1:comparison/") for f in view["findings"]))


class FindingsRecoveryTests(FindingsCase):
    def baseline(self) -> tuple[dict, dt.date]:
        """A finding in an earlier closed window, read at an earlier cutoff by the first generation."""
        early = self.today - dt.timedelta(days=30)
        for n in range(5):
            self.emit(self.start(f"old-miss-{n}", local_at(early + dt.timedelta(days=n), 9), "proj-a" if n % 2 else "proj-b"))
            self.emit(self.start(f"old-ok-{n}", local_at(early + dt.timedelta(days=n), 11), "proj-a", delivered=True))
        end = early + dt.timedelta(days=10)
        view = self.findings(request={"start": early.isoformat(), "end": end.isoformat(), "as_of": zulu(local_start(end) + dt.timedelta(days=1))})
        return self.cause(view, JOIN)["recovery_check"], end

    def later(self, check: dict, start: dt.date, *, now: dt.datetime | None = None) -> dict:
        # A later window of the baseline's length (10 dates), so the required denominator is not scaled up.
        view = self.findings({"recovery_checks": [check]}, {"start": start.isoformat(),
                                                            "end": (start + dt.timedelta(days=10)).isoformat()}, now=now)
        self.assertEqual(len(view["recovery"]), 1)
        return view["recovery"][0]

    def test_a_later_healthy_generation_with_equivalent_coverage_demonstrates_recovery(self) -> None:
        check, end = self.baseline()
        # The same generation cannot show recovery even on a later window.
        self.emit(self.batch("new-ok", end + dt.timedelta(days=2), "proj-a", 6, True, days=5))
        self.assertEqual(self.later(check, end)["reason"], "generation_not_later")
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        # proj-b held three of the five missing links. While it is silent, other projects' work in total demonstrates nothing.
        silent = self.later(check, end)
        self.assertEqual((silent["status"], silent["reason"]), ("not_demonstrated", "coverage_not_equivalent"), json.dumps(silent))
        self.assertEqual([(short["dimension"], short["project"], short["producer"], short["workflow"]) for short in silent["scope_shortfall"]],
                         [("combination", "proj-b", "obsidian-agent", "def-impl")])
        self.emit(self.batch("new-b", end + dt.timedelta(days=2), "proj-b", 2, True))
        result = self.later(check, end)
        self.assertEqual(result["status"], "recovered", json.dumps(result))
        self.assertEqual((result["denominator"], result["required_denominator"]), (8, 5))
        self.assertEqual(result["scope_shortfall"] if "scope_shortfall" in result else [], [])
        self.assertIn("preserved", result["original_unknown_effects"])
        # The baseline's unknown items keep their state in a re-read of the baseline window.
        early = end - dt.timedelta(days=10)
        again = self.findings(request={"start": early.isoformat(), "end": end.isoformat()})
        self.assertEqual(self.cause(again, JOIN)["affected"]["count"], 5)
        # A window overlapping the baseline window never shows recovery.
        self.assertEqual(self.later(check, end - dt.timedelta(days=3))["reason"], "window_overlaps_baseline")

    def test_a_newer_empty_generation_cannot_clear_a_finding(self) -> None:
        check, end = self.baseline()
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        result = self.later(check, end)
        self.assertEqual((result["status"], result["reason"]), ("not_demonstrated", "coverage_not_equivalent"))
        self.assertEqual(result["denominator"], 0)

    def test_a_cause_still_present_in_the_later_window_persists(self) -> None:
        check, end = self.baseline()
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        self.emit(self.batch("new-ok", end + dt.timedelta(days=2), "proj-a", 6, True, days=5)
                  + self.batch("new-miss", end + dt.timedelta(days=3), "proj-b", 2, None))
        result = self.later(check, end)
        self.assertEqual((result["status"], result["current_affected"]), ("persists", 2))

    def test_a_changed_definition_or_scope_is_incompatible(self) -> None:
        check, end = self.baseline()
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        # Equivalent later work inside the affected scope (both projects), so only the changed check decides the result.
        self.emit(self.batch("new-ok", end + dt.timedelta(days=2), "proj-a", 6, True, days=5)
                  + self.batch("new-b", end + dt.timedelta(days=2), "proj-b", 2, True))
        changed = json.loads(json.dumps(check))
        changed["definitions"]["result_evidence"] = 99
        result = self.later(changed, end)
        self.assertEqual((result["status"], result["reason"]), ("incompatible", "definitions_changed"))
        rescoped = {**check, "timezone": "UTC"}
        self.assertEqual(self.later(rescoped, end)["reason"], "scope_changed")
        # A producer version change is reported beside the result, never a reason to refuse it.
        versioned = json.loads(json.dumps(check))
        versioned["baseline"]["source_versions"] = {"obsidian-agent": ["v-old"]}
        result = self.later(versioned, end)
        self.assertEqual((result["status"], result["source_versions_changed"]), ("recovered", True))

    def test_a_stale_generation_keeps_findings_degraded_and_clears_nothing(self) -> None:
        check, end = self.baseline()
        self.emit(self.batch("new-ok", end + dt.timedelta(days=2), "proj-a", 6, True, days=5))
        self.record_run("success", self.now - dt.timedelta(hours=1))
        stale_now = self.now + dt.timedelta(hours=5)
        view = self.findings({"recovery_checks": [check]}, {"start": (end - dt.timedelta(days=10)).isoformat()}, now=stale_now)
        self.assertEqual(view["status"], "stale")
        self.assertTrue(self.cause(view, JOIN)["degraded"])
        self.assertTrue(view["last_good"]["degraded"])
        self.assertEqual(view["last_good"]["generation"]["freshness"], "stale")
        later = self.later(check, end, now=stale_now)
        self.assertEqual((later["status"], later["reason"]), ("not_demonstrated", "feedback_status:stale"))

    def test_a_failed_read_returns_unavailable_and_clears_nothing(self) -> None:
        check, end = self.baseline()
        import sqlite3
        with mock.patch.object(outcome_quality, "_findings_producers", side_effect=sqlite3.OperationalError("disk I/O error")):
            view = self.findings({"recovery_checks": [check]})
        self.assertEqual((view["status"], view["status_reasons"]), ("unavailable", ["read_failed"]))
        self.assertEqual(view["recovery"][0]["status"], "not_demonstrated")
        self.assertEqual(view["findings"], [])
        # An unreadable store answers an opted-in feedback read with a typed failure; the default read still raises as before.
        state = self.root / "broken"
        state.mkdir()
        (state / observatory.STORE_NAME).write_bytes(b"not a database" * 100)
        broken = consumer.consumer_view(PROJECT_ROOT, state, {"feedback": {"version": 1, "findings": {"version": 1, "recovery_checks": [check]}}},
                                        now=self.now)
        findings = broken["feedback"]["findings"]
        self.assertEqual((broken["status"], findings["status"], findings["recovery"][0]["status"]), ("error", "unavailable", "not_demonstrated"))
        import sqlite3 as sqlite
        with self.assertRaises(sqlite.DatabaseError):
            consumer.consumer_view(PROJECT_ROOT, state, {}, now=self.now)

    # AT10: recovery across receipt roots and affected (project, producer, workflow) combinations -----------------------
    def closed(self, rows_for_day) -> tuple[dt.date, dt.date]:
        """Five dates of synthetic receipts in a closed earlier window of 10 dates, 30 days back."""
        early = self.today - dt.timedelta(days=30)
        for n in range(5):
            self.emit(rows_for_day(n, early + dt.timedelta(days=n)))
        return early, early + dt.timedelta(days=10)

    def pinned(self, early: dt.date, end: dt.date) -> dict:
        return {"start": early.isoformat(), "end": end.isoformat(), "as_of": zulu(local_start(end) + dt.timedelta(days=1))}

    def combination_baseline(self) -> tuple[dict, dt.date]:
        """Every missing link at the baseline is proj-b x def-impl; proj-a delivers def-impl."""
        early, end = self.closed(lambda n, day: self.start(f"old-miss-{n}", local_at(day, 9), "proj-b")
                                 + self.start(f"old-ok-{n}", local_at(day, 11), "proj-a", delivered=True))
        return self.cause(self.findings(request=self.pinned(early, end)), JOIN)["recovery_check"], end

    def test_T30_a_new_rejection_in_a_root_clean_at_the_baseline_persists_with_its_count(self) -> None:
        early, end = self.closed(lambda n, day: self.start(f"ok-{n}", local_at(day, 11), "proj-a", delivered=True))
        self.emit([], extra_lines="{not json\n{still not json\n{nor this\n")  # three lines the reader rejects in oa_outcomes
        check = self.cause(self.findings(request=self.pinned(early, end)), REJECTED)["recovery_check"]
        self.assertEqual(set(check["baseline"]["scope"]["roots_rejected"]), {"oa_outcomes"})
        # Later: oa_outcomes reads six good lines while a second configured root rejects every one of its four lines.
        second = self.root / "receipts-2"
        second.mkdir()
        self.config["observatory"]["receipt_roots"].append(
            {"root_id": "oa_second", "producer": "second-agent", "environment": "personal", "path": str(second)})
        write(second / "batch-001.jsonl", [], extra_lines="{broken\n{broken again\n{and again\n{and once more\n")
        self.emit(self.batch("new-ok", end + dt.timedelta(days=2), "proj-a", 6, True, days=5), ingest_at=self.now + dt.timedelta(minutes=2))
        self.record_run("success", self.now + dt.timedelta(minutes=3))
        later_now = self.now + dt.timedelta(minutes=5)
        view = self.findings({"recovery_checks": [check]}, {"start": end.isoformat(), "end": (end + dt.timedelta(days=10)).isoformat()},
                             now=later_now)
        self.assertEqual(self.cause(view, REJECTED)["affected"]["count"], 7)
        result = view["recovery"][0]
        self.assertEqual((result["status"], result["reason"], result["current_affected"]), ("persists", "cause_observed", 4), json.dumps(result))
        self.assertEqual(result["new_rejections_by_root"]["rows"], [{"key": "oa_second", "count": 4}])

    def test_T31_a_silent_affected_combination_is_named_and_never_recovers(self) -> None:
        check, end = self.combination_baseline()
        self.assertEqual(check["baseline"]["scope"]["combinations"],
                         [{"project": "proj-b", "producer": "obsidian-agent", "workflow": "def-impl", "classes": [], "denominator": 5}])
        # Later proj-b runs only def-other and proj-a runs only def-impl: each dimension alone meets its share.
        rows = []
        for n in range(6):
            day = end + dt.timedelta(days=2 + n % 5)
            rows += self.start(f"b-other-{n}", local_at(day, 9, n), "proj-b", delivered=True, workflow="def-other")
            rows += self.start(f"a-impl-{n}", local_at(day, 10, n), "proj-a", delivered=True)
        self.emit(rows)
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        result = self.later(check, end)
        self.assertEqual((result["status"], result["reason"]), ("not_demonstrated", "coverage_not_equivalent"), json.dumps(result))
        self.assertEqual(result["scope_shortfall"], [{"dimension": "combination", "project": "proj-b", "producer": "obsidian-agent",
                                                      "workflow": "def-impl", "classes": [], "denominator": 0, "required_denominator": 3}])
        self.assertEqual(result["scope_shortfall_omitted"], 0)
        self.assertGreaterEqual(result["denominator"], result["required_denominator"], "the total alone would have shown recovery")
        # A later window that sees the affected combination again without the cause recovers.
        self.emit(self.batch("b-impl", end + dt.timedelta(days=3), "proj-b", 3, True))
        result = self.later(check, end)
        self.assertEqual((result["status"], result["reason"]), ("recovered", "cause_absent_with_equivalent_coverage"), json.dumps(result))
        self.assertEqual(result["matched_by_class"], [])

    def test_an_earlier_check_without_the_combination_scope_never_recovers(self) -> None:
        check, end = self.combination_baseline()
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        self.emit(self.batch("b-impl", end + dt.timedelta(days=2), "proj-b", 6, True, days=5))
        self.assertEqual(self.later(check, end)["status"], "recovered")
        # A check returned before AT10 carries rules version 1 and no combinations: the reader says it changed.
        earlier = json.loads(json.dumps(check))
        earlier["definitions"]["rules"] = 1
        del earlier["baseline"]["scope"]["combinations"]
        result = self.later(earlier, end)
        self.assertEqual((result["status"], result["reason"]), ("incompatible", "definitions_changed"), json.dumps(result))
        self.assertIn("new baseline", result["next_step"])
        # Even with current definitions, a check whose scope lacks the combinations is never judged equivalent.
        stripped = json.loads(json.dumps(check))
        del stripped["baseline"]["scope"]["combinations"]
        result = self.later(stripped, end)
        self.assertEqual((result["status"], result["reason"]), ("not_demonstrated", "scope_combinations_missing"), json.dumps(result))
        self.assertIn("new baseline", result["next_step"])

    def test_counters_below_the_baseline_still_read_counters_reset(self) -> None:
        early, end = self.closed(lambda n, day: self.start(f"ok-{n}", local_at(day, 11), "proj-a", delivered=True))
        self.emit([], extra_lines="{not json\n{still not json\n")
        check = self.cause(self.findings(request=self.pinned(early, end)), REJECTED)["recovery_check"]
        rebuilt = json.loads(json.dumps(check))
        rebuilt["baseline"]["scope"]["roots_rejected"]["oa_outcomes"] = 50  # the recorded root now reads below its baseline
        self.emit(self.batch("new-ok", end + dt.timedelta(days=2), "proj-a", 6, True, days=5), ingest_at=self.now + dt.timedelta(minutes=2))
        self.record_run("success", self.now + dt.timedelta(minutes=3))
        result = self.later(rebuilt, end, now=self.now + dt.timedelta(minutes=5))
        self.assertEqual((result["status"], result["reason"]), ("not_demonstrated", "counters_reset"), json.dumps(result))

    def test_a_root_left_out_by_the_scope_bound_is_never_counted_from_zero(self) -> None:
        # One more rejecting root than the scope keeps: the omitted root's baseline rejection is not new.
        early, end = self.closed(lambda n, day: self.start(f"ok-{n}", local_at(day, 11), "proj-a", delivered=True))
        bound = outcome_quality.FINDINGS_SCOPE_KEYS
        for index in range(bound + 1):
            path = self.root / f"rj{index:02d}"
            path.mkdir()
            self.config["observatory"]["receipt_roots"].append(
                {"root_id": f"rj{index:02d}", "producer": "rj-agent", "environment": "personal", "path": str(path)})
            write(path / "batch-001.jsonl", [], extra_lines="{bad\n")
        outcomes.ingest_receipt_roots(self.store, self.config, self.now)
        cause = self.cause(self.findings(request=self.pinned(early, end)), REJECTED)
        check = cause["recovery_check"]
        scope = check["baseline"]["scope"]
        self.assertEqual((cause["affected"]["count"], len(scope["roots_rejected"])), (bound + 1, bound))
        self.assertNotIn(f"rj{bound:02d}", scope["roots_rejected"])
        self.assertGreater(scope["omitted_keys"], 0)
        # Later: good lines only; no root rejects anything after the baseline.
        self.emit(self.batch("new-ok", end + dt.timedelta(days=2), "proj-a", 6, True, days=5), ingest_at=self.now + dt.timedelta(minutes=2))
        self.record_run("success", self.now + dt.timedelta(minutes=3))
        later_now = self.now + dt.timedelta(minutes=5)
        result = self.later(check, end, now=later_now)
        # Counterexample: counting the omitted root from 0 read persists with current_affected 1, though nothing new was rejected.
        self.assertEqual((result["status"], result["reason"]), ("not_demonstrated", "scope_not_bounded"), json.dumps(result))
        self.assertEqual(result["next_step"], outcome_quality.FINDINGS_NEXT_STEP)
        # A new rejection in a recorded root still persists with its count.
        write(self.root / "rj00" / "batch-002.jsonl", [], extra_lines="{bad again\n")
        outcomes.ingest_receipt_roots(self.store, self.config, later_now)
        result = self.later(check, end, now=later_now + dt.timedelta(minutes=1))
        self.assertEqual((result["status"], result["reason"], result["current_affected"]), ("persists", "cause_observed", 1), json.dumps(result))
        self.assertEqual(result["new_rejections_by_root"]["rows"], [{"key": "rj00", "count": 1}])

    def test_a_new_rejection_elsewhere_persists_before_counters_reset(self) -> None:
        early, end = self.closed(lambda n, day: self.start(f"ok-{n}", local_at(day, 11), "proj-a", delivered=True))
        self.emit([], extra_lines="{not json\n{still not json\n{nor this\n")
        check = self.cause(self.findings(request=self.pinned(early, end)), REJECTED)["recovery_check"]
        # A rebuilt store: the file holding the three rejected lines was rotated away, then the store was rebuilt from what remains.
        (self.receipts / f"batch-{self.batches:03d}.jsonl").unlink()
        self.store.close()
        (self.root / "state" / "observatory.sqlite3").unlink()
        self.store = observatory.connect_store(self.root / "state" / "observatory.sqlite3")
        outcomes.ingest_receipt_roots(self.store, self.config, self.now)
        for _ in range(3):  # the rebuilt store numbers runs again; its generation must still be later than the baseline's
            self.record_run("success", self.now - dt.timedelta(minutes=1))
        self.emit(self.batch("new-ok", end + dt.timedelta(days=2), "proj-a", 6, True, days=5), ingest_at=self.now + dt.timedelta(minutes=2))
        self.record_run("success", self.now + dt.timedelta(minutes=3))
        reset = self.later(check, end, now=self.now + dt.timedelta(minutes=5))
        self.assertEqual((reset["status"], reset["reason"]), ("not_demonstrated", "counters_reset"), json.dumps(reset))
        # A second root, absent at the baseline, now rejects four lines. Its baseline of 0 cannot fall, so they persist.
        second = self.root / "receipts-2"
        second.mkdir()
        self.config["observatory"]["receipt_roots"].append(
            {"root_id": "oa_second", "producer": "second-agent", "environment": "personal", "path": str(second)})
        write(second / "batch-001.jsonl", [], extra_lines="{broken\n{broken again\n{and again\n{and once more\n")
        outcomes.ingest_receipt_roots(self.store, self.config, self.now + dt.timedelta(minutes=6))
        self.record_run("success", self.now + dt.timedelta(minutes=7))
        result = self.later(check, end, now=self.now + dt.timedelta(minutes=9))
        # Counterexample: counters_reset returned first and the four new rejections went unreported.
        self.assertEqual((result["status"], result["reason"], result["current_affected"]), ("persists", "cause_observed", 4), json.dumps(result))
        self.assertEqual(result["new_rejections_by_root"]["rows"], [{"key": "oa_second", "count": 4}])
        self.assertEqual(result["roots_below_baseline"], 1)

    def test_a_changed_time_zone_reads_incompatible_with_the_next_step(self) -> None:
        check, end = self.combination_baseline()
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        self.emit(self.batch("b-impl", end + dt.timedelta(days=2), "proj-b", 6, True, days=5))
        self.assertEqual(self.later(check, end)["status"], "recovered")
        result = self.later({**check, "timezone": "UTC"}, end)
        self.assertEqual((result["status"], result["reason"]), ("incompatible", "scope_changed"), json.dumps(result))
        self.assertEqual(result["next_step"], outcome_quality.FINDINGS_NEXT_STEP)

    def test_too_many_affected_combinations_are_scope_not_bounded(self) -> None:
        bound = outcome_quality.FINDINGS_SCOPE_COMBINATIONS
        early, end = self.closed(lambda n, day: [row for p in range(bound + 1) if p % 5 == n
                                                 for row in self.start(f"miss-{p}", local_at(day, 9, p), f"proj-{p:02d}")]
                                 + self.start(f"ok-{n}", local_at(day, 11), "proj-a", delivered=True))
        check = self.cause(self.findings(request=self.pinned(early, end)), JOIN)["recovery_check"]
        scope = check["baseline"]["scope"]
        self.assertEqual((len(scope["combinations"]), scope["omitted_combinations"]), (bound, 1))
        rows = []
        for p in range(bound + 1):
            rows += self.start(f"new-{p}", local_at(end + dt.timedelta(days=2), 9, p), f"proj-{p:02d}", delivered=True)
        self.emit(rows)
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        result = self.later(check, end)
        self.assertEqual((result["status"], result["reason"]), ("not_demonstrated", "scope_not_bounded"), json.dumps(result))

    def test_a_classification_label_in_an_affected_combination_matches_only_as_that_class(self) -> None:
        early, end = self.closed(lambda n, day: self.start(f"old-miss-{n}", local_at(day, 9), "Private Client Name")
                                 + self.start(f"old-ok-{n}", local_at(day, 11), "proj-a", delivered=True))
        view = self.findings(request=self.pinned(early, end))
        self.assertNotIn("Private Client Name", json.dumps(view))
        check = self.cause(view, JOIN)["recovery_check"]
        self.assertEqual(check["baseline"]["scope"]["combinations"],
                         [{"project": "declared_invalid", "producer": "obsidian-agent", "workflow": "def-impl", "classes": ["project"],
                           "denominator": 5}])
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        # A project literally named like the class is an identifier, not the class: it never satisfies the combination.
        self.emit(self.batch("literal", end + dt.timedelta(days=2), "declared_invalid", 6, True, days=5))
        result = self.later(check, end)
        self.assertEqual((result["status"], result["reason"]), ("not_demonstrated", "coverage_not_equivalent"), json.dumps(result))
        self.assertEqual([(s["project"], s["classes"]) for s in result["scope_shortfall"]], [("declared_invalid", ["project"])])
        # Another free-text project matches by class: recovery is shown, discloses the class match and echoes no free text.
        self.emit(self.batch("other-text", end + dt.timedelta(days=3), "Another Private Name", 3, True))
        later = self.findings({"recovery_checks": [check]}, {"start": end.isoformat(), "end": (end + dt.timedelta(days=10)).isoformat()})
        result = later["recovery"][0]
        self.assertEqual(result["status"], "recovered", json.dumps(result))
        self.assertEqual(result["matched_by_class"], [{"project": "declared_invalid", "producer": "obsidian-agent", "workflow": "def-impl",
                                                       "classes": ["project"], "denominator": 3, "required_denominator": 3}])
        self.assertIn("class", result["class_match_basis"])
        text = json.dumps(later)
        for private in ("Private Client Name", "Another Private Name"):
            self.assertNotIn(private, text)

    def test_rereads_and_a_replayed_import_give_the_same_findings(self) -> None:
        self.two_projects()
        first = self.findings()
        second = self.findings()
        self.assertEqual(first, second)
        for path in sorted(self.receipts.glob("*.jsonl")):
            write(self.receipts / f"replay-{path.name}", [json.loads(line) for line in path.read_text().splitlines()])
        outcomes.ingest_receipt_roots(self.store, self.config, self.now)
        self.assertEqual(self.findings()["findings"], first["findings"])


class FindingsContractTests(FindingsCase):
    def test_the_whole_request_to_review_contract_on_isolated_fixtures(self) -> None:
        """Research return, correction, shared usage and unknown Voice evidence, read through the consumer."""
        day = self.day.astimezone(CHICAGO).date()
        t0 = local_at(day, 9)
        rows = [self.ev("outcome.started", "research-1", t0, parent_intent_id="intent-research", attempt_id="att-1", workflow_kind="research",
                        project_id="proj-research", native_session_id="sess-shared", vendor="openai"),
                self.ev("result.produced", "research-1", t0 + dt.timedelta(minutes=20), status="succeeded", result_version="rv1",
                        project_id="proj-research"),
                timing(self.next_seq(), "research-1", t0, t0 + dt.timedelta(minutes=30), "verified"),
                self.ev("phase.changed", "research-1", t0 + dt.timedelta(hours=2), observed_use="used", use_id="use-research",
                        actor_origin="agent", project_id="proj-research")]
        rows += self.correction(t0 + dt.timedelta(hours=3), intent="intent-impl", outcome="impl-1")
        rows.append(self.ev("phase.changed", "impl-1", t0 + dt.timedelta(hours=4), upstream_outcome_id="research-1",
                            upstream_result_version="rv1", use_id="use-impl", observed_use="used", actor_origin="agent",
                            native_session_id="sess-shared", vendor="openai"))
        rows.append(timing(self.next_seq(), "impl-1", t0 + dt.timedelta(hours=3), t0 + dt.timedelta(hours=5), "verified"))
        rows += self.batch("other", day + dt.timedelta(days=1), "proj-b", 4, None)
        self.usage_session("sess-shared", 1000, t0, t0 + dt.timedelta(hours=5))
        self.emit(rows)
        state = self.root / "state"
        view = consumer.consumer_view(PROJECT_ROOT, state, {"feedback": {"version": 1, "findings": {"version": 1}}}, now=self.now)
        feedback = view["feedback"]
        self.assertEqual(feedback["status"], "current", feedback["status_reasons"])
        # AT15: intervention categories are retired; the correction command still counts once, by its sender.
        self.assertIsNone(feedback["involvement"]["interventions"]["by_category"])
        self.assertGreaterEqual(feedback["involvement"]["interventions"]["commands"]["by_origin"]["human-authenticated"], 1)
        self.assertGreaterEqual(feedback["result_evidence"]["totals"]["known_used"], 1)
        findings = feedback["findings"]
        join = self.cause(findings, JOIN)
        # proj-b's four starts and the correction's two delegated children carry no delivery link; one cause, both projects.
        self.assertEqual(join["affected"]["projects"]["rows"], [{"key": "proj-b", "count": 4}, {"key": "project_private-name", "count": 2}])
        channel = next(entry for entry in findings["unobserved"] if entry["subject"] == "channel")
        self.assertGreaterEqual(channel["requests"], 1)
        self.assertIn("Voice", channel["detail"])
        self.assertFalse(any("voice" in f["cause_key"] or "channel" in f["cause_key"] for f in findings["findings"]))
        self.assertFalse(any(f["cause_key"].startswith("c1:verified_use/observed_use") for f in findings["findings"]),
                         "observed_use is emitted, so use is not an absence finding")
        # Shared usage stays in downstream use and is never a finding.
        self.assertFalse(any("shared" in f["cause_key"] for f in findings["findings"]))
        # Private data never leaves the restricted read: no receipt paths, roots or evidence digests in findings, and no
        # finding reaches the public tier.
        text = json.dumps(findings)
        self.assertNotIn(str(self.root), text)
        self.assertNotIn("evidence_digest", text)
        public = json.dumps(outcomes.public_rows(self.store)[0])
        for private in ("c1:oa_join", "proj-b", "recovery_check", "use-research"):
            self.assertNotIn(private, public)

    def test_an_old_caller_is_unchanged_and_an_older_reader_refuses_findings_by_name(self) -> None:
        self.two_projects()
        plain = self.read()
        extended = self.read({"findings": FINDINGS})
        self.assertNotIn("findings", plain)
        self.assertEqual({k: v for k, v in extended.items() if k != "findings"}, plain)
        default = consumer.consumer_view(PROJECT_ROOT, self.root / "state", {}, now=self.now)
        self.assertNotIn("feedback", default)
        # The pre-AT08 reader names the unsupported field, which is the caller's signal to fall back to the plain read.
        older = outcome_quality.FEEDBACK_FIELDS - {"findings"}
        with mock.patch.object(outcome_quality, "FEEDBACK_FIELDS", older):
            refused = self.read({"findings": FINDINGS})
        self.assertEqual((refused["status"], refused["error"]), ("error", "feedback has unsupported fields: findings"))
        # A newer findings version is incompatible here, and the rest of the feedback read is intact.
        newer = self.read({"findings": {"version": 2}})
        self.assertEqual((newer["findings"]["status"], newer["findings"]["supported_versions"]), ("incompatible", [1]))
        self.assertEqual(newer["supported_starts"], plain["supported_starts"])
        self.assertEqual(consumer.feedback_unavailable(self.now, "no-store", {"version": 1, "findings": FINDINGS})["findings"]["status"],
                         "unavailable")
        self.assertNotIn("findings", consumer.feedback_unavailable(self.now, "no-store"))

    def test_an_older_writer_without_optional_fields_still_yields_the_join_finding(self) -> None:
        rows = []
        for n in range(4):
            rows.append(receipt(self.next_seq(), "outcome.started", f"legacy-{n}", at=zulu(self.day + dt.timedelta(hours=n)),
                                outcome_kind="implementation"))
        rows += self.batch("ok", self.day.astimezone(CHICAGO).date(), "proj-a", 2, True)
        self.emit(rows)
        finding = self.cause(self.findings(), JOIN)
        self.assertEqual(finding["affected"]["count"], 4)
        self.assertEqual(finding["affected"]["projects"]["rows"], [{"key": "project_private-name", "count": 4}])
        self.assertEqual(finding["affected"]["workflows"]["rows"], [{"key": "unattributed", "count": 4}])

    def test_malformed_findings_fail_only_that_section_and_bad_checks_are_rejected(self) -> None:
        self.two_projects()
        plain = self.read()
        for name, raw in (("object", "yes"), ("field", {"version": 1, "extra": 1}), ("version", {"version": True}),
                          ("limit", {"version": 1, "limit": 21}), ("checks", {"version": 1, "recovery_checks": {}}),
                          ("many", {"version": 1, "recovery_checks": [{}] * 21})):
            with self.subTest(name=name):
                view = self.read({"findings": raw})
                self.assertEqual(view["findings"]["status"], "error")
                self.assertTrue(view["findings"]["error"].startswith("feedback.findings"))
                self.assertEqual(view["supported_starts"], plain["supported_starts"])
        good = self.cause(self.findings(), JOIN)["recovery_check"]
        bad = [("text", "not_an_object"), ({**good, "cause_key": "DROP TABLE"}, "invalid_cause_key"),
               ({**good, "extra": 1}, "unsupported_fields"), ({**good, "filters": {"project_id": "has space"}}, "invalid_filters"),
               ({**good, "baseline": {**good["baseline"], "affected": -1}}, "invalid_baseline_affected"),
               ({**good, "baseline": {**good["baseline"], "as_of": "2026-01-01"}}, "invalid_baseline_as_of")]
        view = self.findings({"recovery_checks": [entry for entry, _ in bad]})
        self.assertEqual([r["reason"] for r in view["recovery"]], [why for _, why in bad])
        self.assertTrue(all(r["status"] == "rejected" for r in view["recovery"]))
        self.assertEqual(view["actionable"], 1)

    def test_detail_is_bounded_without_dropping_project_counts(self) -> None:
        day = self.day.astimezone(CHICAGO).date()
        rows = []
        for p in range(12):
            rows += self.batch(f"p{p:02d}", day, f"proj-{p:02d}", 2 if p < 11 else 3, None)
        rows += self.batch("fail", day, "proj-00", 2, False) + self.batch("ok", day, "proj-00", 3, True)
        self.emit(rows)
        view = self.findings({"limit": 1})
        self.assertEqual(view["truncation"]["total"], view["actionable"] + view["evidence_gaps"])
        self.assertEqual((view["actionable"], view["truncation"]["shown"], view["truncation"]["omitted"]),
                         (2, 1, view["truncation"]["total"] - 1))
        projects = view["findings"][0]["affected"]["projects"]
        self.assertEqual(view["findings"][0]["cause_key"], JOIN)
        self.assertEqual((projects["distinct"], len(projects["rows"]), projects["omitted_keys"]), (12, 10, 2))
        self.assertEqual(sum(row["count"] for row in projects["rows"]) + projects["omitted_count"], 25)
        self.assertEqual(projects["rows"][0], {"key": "proj-11", "count": 3})
        self.assertEqual(len(view["findings"][0]["sample_outcome_ids"]), 5)
        self.assertEqual(view["findings"][0]["sample_omitted"], 20)
        self.assertLessEqual(len(self.read({"findings": FINDINGS, "detail_limit": 2})["findings"]["findings"][0]["sample_outcome_ids"]), 2)

    def test_findings_add_no_store_scan_and_the_default_read_never_builds_them(self) -> None:
        self.two_projects()
        with mock.patch.object(outcome_quality, "findings_view", side_effect=AssertionError("built without opt-in")):
            consumer.consumer_view(PROJECT_ROOT, self.root / "state", {}, now=self.now)
            consumer.consumer_view(PROJECT_ROOT, self.root / "state", {"feedback": {"version": 1}}, now=self.now)
        counts = {}
        for scope in ({"feedback": {"version": 1}}, {"feedback": {"version": 1, "findings": FINDINGS}}):
            with mock.patch.object(outcome_quality, "_read_receipts", wraps=outcome_quality._read_receipts) as receipts:
                consumer.consumer_view(PROJECT_ROOT, self.root / "state", scope, now=self.now)
            counts["findings" in scope["feedback"]] = receipts.call_count
        self.assertEqual(counts[True], counts[False])
        self.assertEqual(counts[True], 1)

    def test_the_findings_contract_is_documented_with_its_owners_and_rollback(self) -> None:
        doc = (PROJECT_ROOT / "docs" / "OUTCOME_ADAPTER.md").read_text(encoding="utf-8")
        self.assertIn("## Actionable findings (2026-12-16, AT08)", doc)
        for phrase in ("Capability negotiation", "Read-only canary", "Rollback", "AL19/AL21", "recovery_check"):
            self.assertIn(phrase, doc)
        stability_doc = (PROJECT_ROOT / "docs" / "STABILITY.md").read_text(encoding="utf-8")
        self.assertIn("AT08", stability_doc)
        self.assertEqual(outcome_quality.FINDINGS_DEFINITION.split("#")[0], "docs/OUTCOME_ADAPTER.md")


# --------------------------------------------------------------------------- AT08 seams: recovery scope, join regression, rejection, counts, labels
REJECTED = "c1:ingestion/receipts_rejected"
LINK_GAP = "c1:oa_join/delivery_link_not_emitted_for_kind"


class FindingsSeamTests(FindingsCase):
    """Synthetic receipts only. Each test fixes one seam between a cause's count, its scope and its recovery."""

    def closed_window(self, rows_for_day) -> tuple[dict, dt.date, dt.date]:
        """A closed earlier window (10 dates, 30 days back) read at an earlier cutoff by the current generation."""
        early = self.today - dt.timedelta(days=30)
        for n in range(5):
            self.emit(rows_for_day(n, early + dt.timedelta(days=n)))
        end = early + dt.timedelta(days=10)
        return self.window(early, end), early, end

    def window(self, early: dt.date, end: dt.date, *, now: dt.datetime | None = None) -> dict:
        return self.findings(request={"start": early.isoformat(), "end": end.isoformat(),
                                      "as_of": zulu(local_start(end) + dt.timedelta(days=1))}, now=now)

    def later(self, check: dict, start: dt.date, *, now: dt.datetime | None = None) -> dict:
        view = self.findings({"recovery_checks": [check]}, {"start": start.isoformat(), "end": (start + dt.timedelta(days=10)).isoformat()},
                             now=now)
        self.assertEqual(len(view["recovery"]), 1)
        return view["recovery"][0]

    # Item 22 ----------------------------------------------------------------------------------------------------------
    def test_recovery_needs_equivalent_coverage_inside_the_affected_project_not_only_in_total(self) -> None:
        view, _early, end = self.closed_window(lambda n, day: self.start(f"old-miss-{n}", local_at(day, 9), "proj-b")
                                               + self.start(f"old-ok-{n}", local_at(day, 11), "proj-a", delivered=True))
        finding = self.cause(view, JOIN)
        check = finding["recovery_check"]
        scope = check["baseline"]["scope"]
        # Every missing link was in proj-b, so the baseline keeps proj-b (not proj-a) with proj-b's own denominator.
        self.assertEqual(set(scope["projects"]), {"proj-b"})
        self.assertGreater(scope["projects"]["proj-b"], 0)
        self.assertEqual(set(scope["producers"]), {"obsidian-agent"})
        self.assertEqual(set(scope["workflows"]), {"def-impl"})
        self.assertEqual(scope["omitted_keys"], 0)
        # Later only proj-a works and delivers; proj-b, the affected scope, emits nothing.
        self.emit(self.batch("new-ok", end + dt.timedelta(days=2), "proj-a", 6, True, days=5))
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        silent = self.later(check, end)
        self.assertEqual((silent["status"], silent["reason"]), ("not_demonstrated", "coverage_not_equivalent"), json.dumps(silent))
        self.assertGreaterEqual(silent["denominator"], silent["required_denominator"], "the total alone would have shown recovery")
        # The affected scope is judged per (project, producer, workflow) combination; proj-b's is silent.
        shortfall = {(short["dimension"], short["project"], short["producer"], short["workflow"]): short for short in silent["scope_shortfall"]}
        self.assertEqual(set(shortfall), {("combination", "proj-b", "obsidian-agent", "def-impl")})
        self.assertEqual(shortfall["combination", "proj-b", "obsidian-agent", "def-impl"]["denominator"], 0)
        self.assertGreaterEqual(shortfall["combination", "proj-b", "obsidian-agent", "def-impl"]["required_denominator"], 1)
        # Equivalent work in proj-b without the cause demonstrates recovery.
        self.emit(self.batch("new-b", end + dt.timedelta(days=3), "proj-b", scope["projects"]["proj-b"], True))
        result = self.later(check, end)
        self.assertEqual(result["status"], "recovered", json.dumps(result))

    def test_a_tampered_or_oversized_baseline_scope_is_rejected_or_never_recovers(self) -> None:
        view, _early, end = self.closed_window(lambda n, day: self.start(f"old-miss-{n}", local_at(day, 9), "proj-b")
                                               + self.start(f"old-ok-{n}", local_at(day, 11), "proj-a", delivered=True))
        check = self.cause(view, JOIN)["recovery_check"]
        missing = json.loads(json.dumps(check))
        del missing["baseline"]["scope"]
        prose = json.loads(json.dumps(check))
        prose["baseline"]["scope"]["projects"] = {"a private project name": 5}
        unknown = json.loads(json.dumps(check))
        unknown["baseline"]["scope"]["channels"] = {}
        omitted = json.loads(json.dumps(check))
        omitted["baseline"]["scope"]["omitted_keys"] = 3
        self.emit(self.batch("new-ok", end + dt.timedelta(days=2), "proj-a", 6, True, days=5)
                  + self.batch("new-b", end + dt.timedelta(days=2), "proj-b", 5, True))
        self.record_run("success", self.now - dt.timedelta(minutes=1))
        view = self.findings({"recovery_checks": [missing, prose, unknown, omitted]},
                             {"start": end.isoformat(), "end": (end + dt.timedelta(days=10)).isoformat()})
        self.assertEqual([(r["status"], r["reason"]) for r in view["recovery"]],
                         [("rejected", "invalid_baseline_scope")] * 3 + [("not_demonstrated", "scope_not_bounded")])

    # Item 23 ----------------------------------------------------------------------------------------------------------
    def test_starts_that_all_stop_joining_after_earlier_links_are_an_actionable_join_regression(self) -> None:
        # The producer linked implementation outcomes before this window; now none of the window's starts carries a link.
        self.emit(self.batch("old-ok", self.today - dt.timedelta(days=45), "proj-a", 4, True))
        day = self.day.astimezone(CHICAGO).date()
        self.emit(self.batch("a-miss", day, "proj-a", 3, None) + self.batch("b-miss", day + dt.timedelta(days=1), "proj-b", 3, None))
        view = self.findings()
        self.assertNotEqual(view["status"], "no_finding")
        self.assertEqual((view["status"], view["actionable"]), ("findings", 1), view.get("status_reasons"))
        join = self.cause(view, JOIN)
        self.assertEqual((join["kind"], join["actionable"], join["boundary"], join["boundaries"]["oa_join"]), ("defect", True, "oa_join", "gap"))
        # Every start in the read is affected, counted against the same population.
        self.assertEqual(join["affected"]["count"], join["affected"]["denominator"])
        self.assertEqual(join["affected"]["count"], 6)
        self.assertEqual({row["key"] for row in join["affected"]["projects"]["rows"]}, {"proj-a", "proj-b"})
        self.assertIn("implementation", join["outcome_kinds_with_links"])
        self.assertEqual(join["outcome_kinds_linked_only_before"], ["implementation"])
        self.assertEqual(join["producer_gap"]["field"], "timing.interval")
        self.assertTrue(join["next_check"])
        self.assertEqual(join["next_check"], join["recovery_check"]["condition"])
        self.assertNotIn(LINK_GAP, [f["cause_key"] for f in view["findings"]], "a kind linked before is never only an evidence gap")

    def test_a_link_timed_after_the_cutoff_does_not_turn_an_evidence_gap_into_a_join_defect(self) -> None:
        day = self.day.astimezone(CHICAGO).date()
        self.emit(self.batch("a-miss", day, "proj-a", 3, None) + self.batch("b-miss", day, "proj-b", 3, None))
        # The producer's first link is timed after the cutoff (and after the window), so the cut read has not seen it.
        self.emit(self.batch("late-ok", day + dt.timedelta(days=5), "proj-a", 2, True))
        window = {"start": day.isoformat(), "end": (day + dt.timedelta(days=2)).isoformat()}
        cut = self.findings(request={**window, "as_of": zulu(local_start(day + dt.timedelta(days=3)))})
        self.assertNotIn(JOIN, [f["cause_key"] for f in cut["findings"]])
        self.assertIn(LINK_GAP, [f["cause_key"] for f in cut["findings"]])
        # Read at the present cutoff, the same starts are a join defect against the producer's now-visible link.
        present = self.findings(request=window)
        self.assertIn(JOIN, [f["cause_key"] for f in present["findings"]])
        self.assertNotIn(LINK_GAP, [f["cause_key"] for f in present["findings"]])

    def test_an_evidence_gap_over_every_start_is_insufficient_never_no_finding(self) -> None:
        # The producer never linked any start: the join cannot be judged, so the read cannot say there is no finding.
        day = self.day.astimezone(CHICAGO).date()
        self.emit(self.batch("a-miss", day, "proj-a", 3, None) + self.batch("b-miss", day, "proj-b", 3, None))
        view = self.findings()
        self.assertEqual(view["actionable"], 0)
        gap = self.cause(view, LINK_GAP)
        self.assertEqual(gap["affected"]["count"], gap["affected"]["denominator"])
        self.assertEqual(view["status"], "insufficient", view.get("status_reasons"))
        self.assertIn("no_delivery_evidence_for_any_start", view["status_reasons"])

    # Item 24 ----------------------------------------------------------------------------------------------------------
    def test_an_empty_later_scan_neither_clears_nor_recovers_rejected_receipts(self) -> None:
        _view, early, end = self.closed_window(lambda n, day: self.start(f"ok-{n}", local_at(day, 11), "proj-a", delivered=True))
        self.emit([], extra_lines="{not json\n{still not json\n{nor this\n")
        first = self.window(early, end)
        rejected = self.cause(first, REJECTED)
        self.assertEqual(rejected["affected"]["count"], 3)
        self.assertLessEqual(rejected["affected"]["count"], rejected["affected"]["denominator"])
        self.assertEqual(rejected["rejected_by_reason"], {"unparseable": 3})
        check = rejected["recovery_check"]
        self.assertEqual(set(check["baseline"]["scope"]["roots_rejected"]), {"oa_outcomes"})
        # A later collection that reads nothing new: no fix and no new receipt.
        later_now = self.now + dt.timedelta(minutes=5)
        self.emit([], ingest_at=self.now + dt.timedelta(minutes=2))
        self.record_run("success", self.now + dt.timedelta(minutes=3))
        again = self.cause(self.window(early, end, now=later_now), REJECTED)
        self.assertEqual((again["affected"]["count"], again["affected"]["denominator"]),
                         (rejected["affected"]["count"], rejected["affected"]["denominator"]), "an empty scan changes nothing")
        result = self.later(check, end, now=later_now)
        self.assertEqual((result["status"], result["reason"]), ("not_demonstrated", "coverage_not_equivalent"), json.dumps(result))
        self.assertEqual(result["denominator"], 0)
        # Later scans that read new receipts from the same root and reject none of them demonstrate recovery.
        fixed_now = self.now + dt.timedelta(minutes=10)
        self.emit(self.batch("fixed", end + dt.timedelta(days=2), "proj-a", 5, True), ingest_at=self.now + dt.timedelta(minutes=6))
        self.record_run("success", self.now + dt.timedelta(minutes=7))
        result = self.later(check, end, now=fixed_now)
        self.assertEqual(result["status"], "recovered", json.dumps(result))
        self.assertGreaterEqual(result["denominator"], result["required_denominator"])
        # A later rejection persists, counted only after the baseline.
        self.emit([], extra_lines="{bad again\n", ingest_at=self.now + dt.timedelta(minutes=11))
        result = self.later(check, end, now=self.now + dt.timedelta(minutes=12))
        self.assertEqual((result["status"], result["current_affected"]), ("persists", 1))

    # Item 25 ----------------------------------------------------------------------------------------------------------
    def comparison(self) -> dict:
        return {"version": 1, "change_at": zulu(self.change_at), "changed_dimension": "workflow_definition", "before": "def-old",
                "after": "def-new"}

    def test_a_comparison_regression_counts_the_after_side_shortfall_on_the_after_side_denominator(self) -> None:
        rows = []
        for n in range(40):
            rows += self.work(f"b{n}", "before", n, delivered=n < 20)
        for n in range(10):
            rows += self.work(f"a{n}", "after", n, delivered=False)
        self.emit(rows)
        view = self.findings(request={"comparison": self.comparison()})
        finding = self.cause(view, "c1:comparison/verified_results_regression")
        affected, compared = finding["affected"], finding["compared"]
        self.assertEqual(affected["denominator"], compared["after"]["denominator"])
        expected = compared["before"]["numerator"] / compared["before"]["denominator"] * compared["after"]["denominator"]
        self.assertEqual(affected["count"], int(expected - compared["after"]["numerator"] + 0.5))
        self.assertLessEqual(affected["count"], affected["denominator"])
        self.assertEqual(affected["share"], round(affected["count"] / affected["denominator"], 4))
        self.assertEqual(finding["severity"], "medium", "comparison causes are capped at medium")
        self.assertIn("after-side", finding["count_basis"])
        for each in view["findings"]:
            if each["affected"]["denominator"]:
                self.assertLessEqual(each["affected"]["count"], each["affected"]["denominator"], each["cause_key"])

    def test_a_coverage_change_carries_its_real_after_side_count(self) -> None:
        rows = []
        for n in range(10):
            rows += self.work(f"b{n}", "before", n, delivered=True)
            rows += self.work(f"a{n}", "after", n, delivered=True if n < 7 else None)
        self.emit(rows)
        finding = self.cause(self.findings(request={"comparison": self.comparison()}), "c1:measurement/delivery_coverage_changed")
        compared, affected = finding["compared"], finding["affected"]
        expected = compared["before"]["numerator"] / compared["before"]["denominator"] * compared["after"]["denominator"]
        self.assertEqual((affected["count"], affected["denominator"]),
                         (int(abs(compared["after"]["numerator"] - expected) + 0.5), compared["after"]["denominator"]))
        self.assertEqual(affected["count"], 3, "three after-side requests lost their delivery evidence; not a floor")
        self.assertEqual(finding["severity"], "medium")
        self.assertFalse(finding["product_recommendation"])

    # Item 26 ----------------------------------------------------------------------------------------------------------
    def test_free_text_workflows_and_project_ids_are_classified_never_echoed(self) -> None:
        day = self.day.astimezone(CHICAGO).date()
        rows = []
        for n in range(3):
            rows += self.start(f"miss-{n}", local_at(day, 9, n), "proj-a", workflow="PRIVATE free text copied from a prompt")
        for n in range(2):
            rows += self.start(f"named-{n}", local_at(day, 10, n), "Private Client Name")
        rows += self.batch("ok", day, "proj-a", 3, True)
        self.emit(rows)
        view = self.findings()
        text = json.dumps(view)
        for private in ("PRIVATE free text", "copied from a prompt", "Private Client Name"):
            self.assertNotIn(private, text)
        join = self.cause(view, JOIN)
        self.assertIn({"key": "declared_invalid", "count": 3}, join["affected"]["workflows"]["rows"])
        self.assertIn({"key": "declared_invalid", "count": 2}, join["affected"]["projects"]["rows"])
        scope = join["recovery_check"]["baseline"]["scope"]
        self.assertIn("declared_invalid", scope["workflows"])
        self.assertIn("declared_invalid", scope["projects"])
        # The returned check is accepted back unchanged.
        self.assertEqual(self.findings({"recovery_checks": [join["recovery_check"]]})["recovery"][0]["status"], "persists")

    # Item 27 ----------------------------------------------------------------------------------------------------------
    def test_a_failed_or_unsupported_findings_read_reports_null_counts(self) -> None:
        self.two_projects()
        import sqlite3
        with mock.patch.object(outcome_quality, "_findings_producers", side_effect=sqlite3.OperationalError("disk I/O error")):
            failed = self.findings()
        self.assertEqual((failed["status"], failed["actionable"], failed["evidence_gaps"]), ("unavailable", None, None))
        self.assertIsNone(failed["truncation"]["total"])
        for raw, status in (({"version": 2}, "incompatible"), ({"version": 1, "limit": 99}, "error")):
            with self.subTest(status=status):
                section = self.read({"findings": raw})["findings"]
                self.assertEqual((section["status"], section["actionable"], section["evidence_gaps"]), (status, None, None))
        # A measured read still reports an observed zero.
        self.assertEqual(self.findings()["actionable"], 1)


class FindingsUnavailableCountTests(unittest.TestCase):
    def test_an_unavailable_findings_read_reports_null_counts_not_zero(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            view = consumer.consumer_view(PROJECT_ROOT, Path(temporary) / "no-store", {"feedback": {"version": 1, "findings": FINDINGS}}, now=NOW)
        findings = view["feedback"]["findings"]
        self.assertEqual(findings["status"], "unavailable")
        self.assertIsNone(findings["actionable"], "not observed, never an observed zero")
        self.assertIsNone(findings["evidence_gaps"])
        self.assertEqual(findings["findings"], [])
        for raw, status in (({"version": 2}, "incompatible"), ({"version": 1, "extra": 1}, "error")):
            with self.subTest(status=status):
                section = consumer.feedback_unavailable(NOW, "no-store", {"version": 1, "findings": raw})["findings"]
                self.assertEqual((section["status"], section["actionable"], section["evidence_gaps"]), (status, None, None))



# --------------------------------------------------------------------------- AT15 retired manual-input measures
import contextlib  # noqa: E402
import io  # noqa: E402
import re  # noqa: E402

from tests.test_portfolio import NOW as AT15_NOW, state_of  # noqa: E402
from tests.test_workspace_accounting import (AT06_FEEDBACK, AT06_SESSIONS, AT07_COMPARISON, AT07_SESSIONS, T as AT15_DAY,  # noqa: E402
                                             at06_store, at07_rows, implementation_rows, owner_timing,
                                             receipt as accounting_receipt, research_rows)

AT15_INTERVAL = interval_id(15)
AT15_SESSION = "55555555-5555-4555-8555-555555555555"  # run-manual's own session, so its run usage is read
# Every sender of an operator command: two human-authenticated (one a correction), and one each from the others.
AT15_SENDERS = {"agent": 1, "coordinator": 1, "human-authenticated": 2, "unknown": 1, "watcher": 1}
AT15_ECONOMICS_COMMANDS = "accounting.totals.outcomes.period.interventions_by_origin or economics.weekly_account.interventions.by_origin"
AT15_REPORTING = {"interface": "workspace-reporting-v1", "repositories": [], "unclaimed": "own-group",
                  "projects": {"project_impl": "workspace:impl", "project_research": "workspace:research"}}
AT15_SCOPE = {"days": 7, "weekly_account": True, "reporting": AT15_REPORTING, "accounting_outcomes": ["run-manual", "run-rework"],
              "feature_history": {"feature_ids": ["feat-m", "feat-n"]},
              "experiment": {"feature_ids": ["feat-m", "feat-n"], "arms": {"A": {"effort": "low"}, "B": {"effort": "high"}}},
              "feedback": {**AT06_FEEDBACK, "comparison": AT07_COMPARISON, "findings": {"version": 1}}}
# The scopes OA's Usage and observation pages and its producer check send (read-only inventory of OA's readers).
AT15_OA_SCOPES = {
    "usage": {"days": 7, "top_sessions": {"day": "2026-09-15", "limit": 3}, "history": {"days": 7}, "weekly_account": True,
              "feature_history": {"feature_ids": ["feat-m"]}, "accounting_outcomes": ["run-manual", "run-rework", "run-impl"],
              "reporting": AT15_REPORTING, "accounting_detail": {"limit": 0}},
    "drill_down": {"days": 7, "reporting": AT15_REPORTING, "accounting_detail": {"group": "workspace:impl", "offset": 0, "limit": 100}},
    "observation": {"days": 7, "feature_history": {"feature_ids": ["feat-m"], "milestone_outcome_ids": ["ms-m"]}},
    "producer_check": {"days": 7, "weekly_account": True, "feature_history": {"feature_ids": ["feat-m"], "milestone_outcome_ids": ["ms-m"]}},
}
# The keys those pages read (OA's readers, not changed here). A key under a container that reads null is not read.
AT15_OA_KEYS = (
    "economics.weekly_account.contract", "economics.weekly_account.period.from", "economics.weekly_account.period.to",
    "economics.weekly_account.effort.status", "economics.weekly_account.effort.recorded_attention_seconds",
    "economics.weekly_account.rework.repairs", "economics.weekly_account.rework.avoidable",
    "economics.weekly_account.interventions.authenticated_human_intents", "economics.weekly_account.interventions.by_origin",
    "economics.weekly_account.next_adjustment", "economics.weekly_account.qualification", "economics.weekly_account.as_of",
    "feature_history.status", "feature_history.basis", "feature_history.not_observed", "feature_history.milestones[*].milestone_outcome_id",
    "feature_history.milestones[*].usage.milestone_tokens", "feature_history.milestones[*].features[*].feature_id",
    "feature_history.milestones[*].features[*].result.acceptance", "feature_history.milestones[*].features[*].attempts[*].outcome_ids",
    "quality.basis", "quality.outcomes[*].verdict", "quality.outcomes[*].last_at", "quality.outcomes[*].outcome_id",
    "quality.outcomes[*].project_id", "quality.outcomes[*].feedback_count",
    *(f"quality.groups[*].{key}" for key in (
        "environment", "model", "workflow_identity", "outcome_kind", "policy_revision", "delivered", "outcomes", "human_accepted",
        "unclassified_reviews", "needs_changes", "feedback", "repairs", "human_interventions", "tokens", "api_equivalent_cost_usd",
        "unpriced_tokens", "tool_calls", "tool_failures", "elapsed_seconds", "closed_waiting_seconds", "open_waits",
        "usage_outcomes_observed", "tool_outcomes_observed", "measurement_outcomes_observed")),
    "accounting.status", "accounting.basis", "accounting.period.days", "accounting.period.from_day", "accounting.period.to_day",
    "accounting.previous_period", "accounting.metrics", "accounting.share_denominators.token_share",
    "accounting.share_denominators.dollar_share", "accounting.coverage_gaps", "accounting.repositories", "accounting.shared.period.tokens",
    "accounting.shared.lifetime.tokens", "accounting.totals.period.tokens", "accounting.totals.lifetime.tokens", "accounting.outcomes_total",
    *(f"accounting.groups[*].{key}" for key in ("key", "period", "lifetime", "previous", "outcomes", "attention")),
    *(f"accounting.groups[*].outcomes.{key}" for key in (
        "outcomes", "delivered", "reviewed", "needs_changes", "human_accepted", "delivered_unreviewed", "acceptance_rate", "attempts",
        "repairs", "human_interventions", "run_wait_seconds", "open_waits", "cost_cohort")),
    *(f"accounting.run_usage.*.{key}" for key in (
        "allocation", "tokens", "api_equivalent_cost_usd", "unpriced_tokens", "pricing", "session_tokens", "token_classes", "attempts",
        "delivered", "verdict", "feedback_count", "repairs", "human_interventions", "project_id", "outcome_id", "last_at", "sessions")),
    *(f"accounting.outcomes[*].{key}" for key in (
        "outcome_id", "sessions", "project_id", "delivered", "verdict", "attempts", "repair_of", "attributed_tokens", "allocation",
        "last_at", "outcome_kind", "workflow_identity", "model", "policy_revision", "environment")),
    "attention",
)


def at15_rows() -> list[dict]:
    """A review verdict each way, a benefit statement, commands from every sender, a timer binding and a request without one."""
    lineage = lambda feature, attempt: {"feature_id": feature, "milestone_outcome_id": "ms-m", "attempt_id": attempt}
    r = lambda seq, kind, oid, at, **extra: accounting_receipt(seq, kind, oid, "project_impl", session=None, at=AT15_DAY + at, **extra)
    command = lambda seq, command_id, origin=None, **extra: r(seq, "human.intervention", "run-manual", f"06:{seq - 40:02d}:00Z",
                                                            command_id=command_id, action="begin",
                                                            **({"actor_origin": origin} if origin else {}), **extra)
    return [
        {**r(40, "outcome.started", "run-manual", "06:00:00Z", parent_intent_id="intent-manual", request_origin="manual",
             workflow_kind="implementation", model="claude-opus-5", effort="high", **lineage("feat-m", "att-m1")),
         "native_session_id": AT15_SESSION, "vendor": "anthropic", "linkage": "exact"},
        command(41, "cmd-human", "human-authenticated", parent_intent_id="intent-manual"),
        command(42, "cmd-coord", "coordinator", parent_intent_id="intent-manual"),
        command(43, "cmd-watch", "watcher"),
        command(44, "cmd-agent", "agent"),
        command(45, "cmd-unknown"),
        command(46, "cmd-fix", "human-authenticated", parent_intent_id="intent-manual-fix", intervention_category="correction"),
        r(47, "outcome.disposition", "run-manual", "06:50:00Z", disposition="satisfied", stopped_interval_id=AT15_INTERVAL,
          actor_origin="coordinator", parent_intent_id="intent-manual"),
        r(48, "review.recorded", "run-manual", "06:55:00Z", verdict="accepted", acceptance_basis="human", actor_origin="human-authenticated",
          **lineage("feat-m", "att-m1")),
        r(49, "feedback.recorded", "run-manual", "06:56:00Z", feedback_id="fb-m", benefit="stated", actor_origin="human-authenticated"),
        owner_timing(50, "run-manual", AT15_DAY + "06:00:00Z", AT15_DAY + "06:50:00Z"),
        r(51, "outcome.started", "run-rework", "05:00:00Z", parent_intent_id="intent-rework", request_origin="manual",
          workflow_kind="implementation", model="claude-opus-5", effort="low", **lineage("feat-n", "att-n1")),
        r(52, "outcome.disposition", "run-rework", "05:30:00Z", disposition="satisfied"),
        r(53, "review.recorded", "run-rework", "05:40:00Z", verdict="needs-changes", acceptance_basis="human",
          actor_origin="human-authenticated", **lineage("feat-n", "att-n1")),
        r(54, "outcome.started", "run-auto", "04:00:00Z", workflow_kind="source-promotion"),
        r(55, "outcome.disposition", "run-auto", "04:30:00Z", disposition="satisfied"),
        owner_timing(56, "run-auto", AT15_DAY + "04:00:00Z", AT15_DAY + "04:30:00Z"),
    ]


def at15_store(base: Path, extra_rows: tuple[dict, ...] = ()) -> Path:
    """Collected through the real paths into isolated state, plus one stopped timer interval and one investment class."""
    config = at06_store(base, research_rows() + implementation_rows() + at07_rows() + at15_rows() + list(extra_rows),
                        sessions={**AT06_SESSIONS, **AT07_SESSIONS, AT15_SESSION: [(AT15_DAY + "06:20:00Z", 50)]})
    state = state_of(config)
    start = dt.datetime(2026, 9, 15, 6, 10, tzinfo=UTC)
    attention_ledger.start_timer(PROJECT_ROOT, state, "obsidian-agent", "rework", now=start, event_id=AT15_INTERVAL)
    attention_ledger.stop_timer(state, now=start + dt.timedelta(minutes=30))
    economics.append_record(PROJECT_ROOT, state, {
        "kind": "context", "entry_id": "class-oa", "revision": 1, "project_id": "obsidian-agent", "effective_at": "2026-09-01T00:00:00Z",
        "provenance": "operator classification", "status": "active", "investment_class": "maintenance",
        "goal_metric": "human_accepted", "goal_target": 1}, AT15_NOW)
    return state


def at15_values(node: object, path: str) -> list[object]:
    """Every value at a dotted path ('[*]' each list item, '*' each mapping value); missing keys are skipped."""
    values = [node]
    for part in re.findall(r"[^.\[\]]+|\[\*\]", path):
        found = []
        for value in values:
            if part == "[*]" and isinstance(value, list):
                found.extend(value)
            elif part == "*" and isinstance(value, dict):
                found.extend(value.values())
            elif isinstance(value, dict) and part in value:
                found.append(value[part])
        values = found
    return values


def at15_missing(node: object, path: str) -> list[str]:
    """Containers on the path that lack the final key; a container that reads null holds nothing to read."""
    head, _, last = path.rpartition(".")
    containers = at15_values(node, head) if head else [node]
    return [head for container in containers if isinstance(container, dict) and last not in container]


class ManualInputRetirementTests(unittest.TestCase):
    """AT15: what only the operator's input can supply reads null in every restricted read, each listed once under 'retired'."""

    @classmethod
    def setUpClass(cls) -> None:
        cls.temporary = tempfile.TemporaryDirectory(dir="/tmp")  # the timer ledger needs native file modes
        cls.state = at15_store(Path(cls.temporary.name))
        cls.view = cls.read(AT15_SCOPE)
        cls.unretired = cls.read(AT15_SCOPE, retire=False)

    @classmethod
    def tearDownClass(cls) -> None:
        cls.temporary.cleanup()

    @classmethod
    def read(cls, scope: dict, *, retire: bool = True) -> dict:
        with contextlib.redirect_stderr(io.StringIO()), contextlib.ExitStack() as stack:
            if not retire:
                stack.enter_context(mock.patch.object(outcome_quality, "retire_manual_input", lambda view: view, create=True))
            return consumer.consumer_view(PROJECT_ROOT, cls.state, scope, now=AT15_NOW)

    def assertRetired(self, section: dict, fields: dict[str, str]) -> None:
        """Each field is listed once with the reason, date and replacement, and every one of its paths reads null."""
        entries = section.get("retired")
        self.assertIsInstance(entries, list, "the read lists no retired fields")
        names = [entry["field"] for entry in entries]
        self.assertEqual(len(names), len(set(names)), "a retired field is listed more than once")
        listed = {entry["field"]: entry for entry in entries}
        for field, replacement in fields.items():
            with self.subTest(field=field):
                self.assertIn(field, listed)
                entry = listed[field]
                self.assertEqual((entry["reason"], entry["date"], entry["replacement"]), ("retired_manual_input", "2026-12-17", replacement))
                for path in entry["paths"]:
                    self.assertEqual({repr(value) for value in at15_values(section, path)} - {"None"}, set(), path)
        for entry in entries:
            self.assertEqual((entry["reason"], entry["date"]), ("retired_manual_input", "2026-12-17"))
            self.assertIn(entry["replacement"], ("interaction", "interventions_by_origin", AT15_ECONOMICS_COMMANDS, "repairs"))

    def manual(self, rows: list[dict], key: str = "outcome_id") -> dict:
        return next(row for row in rows if row[key] == "run-manual")

    def test_the_unretired_read_presents_every_source_as_measured(self) -> None:
        # The fixture itself: each of the five sources reaches a measured value when nothing is retired.
        view = self.unretired
        self.assertEqual(self.manual(view["quality"]["outcomes"])["verdict"], "accepted")
        self.assertEqual(view["economics"]["report"]["totals"]["recorded_attention_seconds"], 1800)
        self.assertEqual(view["economics"]["context"]["contexts"]["obsidian-agent"]["investment_class"], "maintenance")
        self.assertEqual(view["feedback"]["result_evidence"]["totals"]["explicit_benefit"], 2)
        self.assertEqual(view["feedback"]["involvement"]["interventions"]["numerator"], 1)
        self.assertEqual(self.manual(view["quality"]["outcomes"])["interventions_by_origin"], AT15_SENDERS)

    def test_quality_reads_retire_and_show_commands_by_sender(self) -> None:
        quality = self.view["quality"]
        self.assertRetired(quality, {"human_accepted": "interaction", "needs_changes": "repairs", "unclassified_reviews": "interaction",
                                     "feedback": "interaction", "human_interventions": "interventions_by_origin",
                                     "authenticated_human_intents": "interventions_by_origin", "verdict": "interaction",
                                     "acceptance_basis": "interaction", "feedback_count": "interaction"})
        row = self.manual(quality["outcomes"])
        self.assertEqual({key: row[key] for key in ("verdict", "acceptance_basis", "feedback_count", "human_interventions",
                                                     "authenticated_human_intents")}, dict.fromkeys(
            ("verdict", "acceptance_basis", "feedback_count", "human_interventions", "authenticated_human_intents")))
        self.assertEqual(row["interventions_by_origin"], AT15_SENDERS)
        group = next(g for g in quality["groups"] if g["interventions_by_origin"])
        self.assertEqual(group["interventions_by_origin"], AT15_SENDERS)
        self.assertEqual((group["human_accepted"], group["needs_changes"], group["human_interventions"]), (None, None, None))

    def test_accounting_retires_reviews_attention_and_human_counts(self) -> None:
        for name, accounting in (("accounting", self.view["accounting"]), ("economics.workspace", self.view["economics"]["workspace"])):
            with self.subTest(read=name):
                self.assertRetired(accounting, {"human_accepted": "interaction", "reviewed": "interaction", "needs_changes": "repairs",
                                                "delivered_unreviewed": "interaction", "acceptance_rate": "interaction",
                                                "human_interventions": "interventions_by_origin", "attention": "interaction",
                                                "attention_previous": "interaction", "attention_lifetime": "interaction",
                                                "verdict": "interaction", "acceptance_basis": "interaction", "feedback_count": "interaction",
                                                "authenticated_human_intents": "interventions_by_origin"})
                period = accounting["totals"]["outcomes"]["period"]
                self.assertEqual(period["interventions_by_origin"], AT15_SENDERS)
                self.assertIsNone(accounting["totals"]["attention"])
                self.assertTrue(all(group["attention"] is None for group in accounting["groups"]))
        run = self.view["accounting"]["run_usage"]["run-manual"]
        self.assertEqual((run["acceptance_basis"], run["human_interventions"], run["interventions_by_origin"]), (None, None, AT15_SENDERS))
        self.assertIsNone(run["verdict"])
        self.assertIn("run_usage.*.verdict", [path for e in self.view["accounting"]["retired"] if e["field"] == "verdict" for path in e["paths"]])

    def test_quality_and_accounting_split_outcomes_by_recorded_request(self) -> None:
        # run-auto reaches no request; it stays without_request under its declared kind, never called automated.
        self.assertIn("requests", self.view["accounting"]["totals"]["outcomes"]["period"], "outcomes are not split by recorded request")
        self.assertEqual(self.view["accounting"].get("request_split_basis"), self.view["quality"].get("request_split_basis"))
        period = self.view["accounting"]["totals"]["outcomes"]["period"]["requests"]
        self.assertEqual(period["without_request"], {"total": 1, "by_workflow_kind": {"source-promotion": 1}})
        self.assertEqual(period["with_request"]["by_workflow_kind"]["implementation"], 5)
        self.assertEqual(period["with_request"]["total"] + period["without_request"]["total"] + period["unresolved"],
                         self.view["accounting"]["totals"]["outcomes"]["period"]["outcomes"])
        groups = self.view["quality"]["groups"]
        self.assertEqual(sum(g["requests"]["without_request"]["total"] for g in groups), 1)
        self.assertEqual(sum(g["requests"]["with_request"]["total"] + g["requests"]["without_request"]["total"]
                             + g["requests"]["unresolved"] for g in groups), self.view["quality"]["outcomes_total"])
        self.assertNotIn("automat", json.dumps({"q": groups, "a": period}))

    def test_request_split_counts_contradictory_and_unresolved_links_separately(self) -> None:
        links = (
            ("contradictory-run", {"parent_intent_id": "intent-one"}),
            ("contradictory-run", {"parent_intent_id": "intent-two"}),
            ("unresolved-run", {"repair_of": "absent-run"}),
        )
        receipts = tuple(
            accounting_receipt(seq, "outcome.started", outcome, "project_impl", session=None,
                               at=AT15_DAY + f"03:{seq - 60:02d}:00Z", workflow_kind="implementation", **evidence)
            for seq, (outcome, evidence) in enumerate(links, 60)
        )
        with tempfile.TemporaryDirectory() as temporary:
            state = at15_store(Path(temporary), receipts)
            view = consumer.consumer_view(PROJECT_ROOT, state, AT15_SCOPE, now=AT15_NOW)
        reasons = view["feedback"]["request_lineage"]["outcomes_without_request"]["by_reason"]
        self.assertEqual((reasons["contradictory_request"], reasons["unresolved_link"]), (1, 1))
        before = self.view["accounting"]["totals"]["outcomes"]["lifetime"]["requests"]
        split = view["accounting"]["totals"]["outcomes"]["lifetime"]["requests"]
        self.assertEqual(split, {**before, "unresolved": before["unresolved"] + 2})
        for bucket in ("with_request", "without_request", "unresolved"):
            def count(groups: list[dict]) -> int:
                return sum(group["requests"][bucket] if bucket == "unresolved" else group["requests"][bucket]["total"] for group in groups)
            self.assertEqual(count(view["quality"]["groups"]), count(self.view["quality"]["groups"]) + (2 if bucket == "unresolved" else 0))

    def test_economics_retires_attention_acceptance_and_classification(self) -> None:
        economics_view = self.view["economics"]
        self.assertRetired(economics_view, {"recorded_attention_seconds": "interaction", "recorded_attention_hours": "interaction",
                                            "mode_seconds": "interaction", "human_accepted": "interaction", "reviewed": "interaction",
                                            "needs_changes": "repairs", "delivered_unreviewed": "interaction",
                                            "human_interventions": AT15_ECONOMICS_COMMANDS, "attention_hours": "interaction",
                                            "coverage.attention": "interaction", "investment_class": "interaction",
                                            "goal_assessment.observed": "interaction", "goal_assessment.met": "interaction"})
        totals = economics_view["report"]["totals"]
        self.assertEqual((totals["recorded_attention_seconds"], totals["results"]["human_accepted"]), (None, None))
        context = economics_view["context"]["contexts"]["obsidian-agent"]
        self.assertEqual((context["investment_class"], context["goal_assessment"]["observed"], context["goal_assessment"]["met"]),
                         (None, None, None))
        self.assertEqual(context["goal_assessment"]["target"], 1)  # the operator's goal itself stays
        self.assertEqual(totals["results"]["delivered"], self.unretired["economics"]["report"]["totals"]["results"]["delivered"])

    def test_the_weekly_account_is_revision_2_without_classes_or_timer(self) -> None:
        account = self.view["economics"]["weekly_account"]
        self.assertEqual((account["contract"], account.get("revision")), ("weekly-attention-account-v1", 2))
        delivery_fields = ("goal_delivered", "goal_human_accepted", "maintenance_delivered", "maintenance_human_accepted")
        self.assertEqual(account["delivery"], dict.fromkeys(delivery_fields))
        self.assertRetired(account, {"classes": "interaction", "investment": "interaction",
                                     **dict.fromkeys(delivery_fields, "interaction"),
                                     "goal": "interaction", "maintenance": "interaction", "needs_changes": "repairs",
                                     "avoidable": "repairs", "recorded_attention_seconds": "interaction",
                                     "authenticated_human_intents": "interventions_by_origin", "corrections": "interaction"})
        self.assertEqual((account["effort"]["status"], account["effort"]["recorded_attention_seconds"]), ("retired", None))
        self.assertEqual(account["interventions"]["by_origin"], AT15_SENDERS)
        self.assertIsNotNone(account["rework"]["repairs"])
        self.assertIsNotNone(account["total_tokens"])
        self.assertIn("interaction section", account["qualification"])
        for block in ("rework", "effort", "interventions"):
            self.assertIn("interaction section", account[block]["basis"])
        kinds = [a["kind"] for a in [account["next_adjustment"], *account["other_adjustments"]] if a]
        self.assertFalse({"classify-projects", "rebalance-maintenance", "producer-actor-origin"} & set(kinds))
        self.assertTrue(account["interaction"]["projects"])

    def test_feature_history_and_experiment_retire_verdicts(self) -> None:
        self.assertRetired(self.view["feature_history"], {"review_verdict": "interaction", "acceptance_basis": "interaction",
                                                          "acceptance": "interaction",
                                                          "authenticated_human_intents": "interventions_by_origin"})
        features = {f["feature_id"]: f for m in self.view["feature_history"]["milestones"] for f in m["features"]}
        self.assertEqual((features["feat-m"]["result"]["acceptance"], features["feat-m"]["result"]["delivered"]), (None, True))
        self.assertEqual([a["interventions_by_origin"] for a in features["feat-m"]["attempts"] if a["interventions_by_origin"]], [AT15_SENDERS])
        self.assertRetired(self.view["experiment"], {"verdicts": "interaction", "verdict_basis": "interaction"})
        self.assertEqual(self.view["experiment"]["measures"]["B"]["delivered"], 1)

    def test_feedback_sections_retire_acceptance_benefit_attention_and_interventions(self) -> None:
        feedback = self.view["feedback"]
        self.assertRetired(feedback["involvement"], {"interventions": "interventions_by_origin", "by_category": "interventions_by_origin",
                                                     "attention": "interaction", "confirmed_attention_seconds": "interaction"})
        self.assertEqual(feedback["involvement"]["interventions"]["commands"]["by_origin"], AT15_SENDERS)
        self.assertEqual((feedback["involvement"]["version"], feedback["involvement"]["metric_versions"]),
                         (2, {"feedback_human_interventions": 2, "feedback_confirmed_request_attention": 2,
                              "feedback_request_observed_timing": 1}))
        self.assertRetired(feedback["result_evidence"], {"accepted": "interaction", "needs_changes": "repairs", "benefit": "interaction",
                                                         "verdicts": "interaction", "corrections": "repairs", "feedback": "interaction"})
        self.assertEqual((feedback["result_evidence"]["version"], feedback["result_evidence"]["metric_versions"]),
                         (2, {"feedback_result_stages": 2, "feedback_result_verdicts": 2}))
        self.assertEqual(feedback["result_evidence"]["facts"]["delivered"], self.unretired["feedback"]["result_evidence"]["facts"]["delivered"])
        self.assertRetired(feedback["downstream_use"], {"attested_benefit": "interaction", "benefit": "interaction"})
        self.assertEqual(feedback["downstream_use"]["metric_versions"]["feedback_cross_project_links"], 2)
        self.assertRetired(feedback["request_lineage"], {"reviews": "interaction", "manual": "interventions_by_origin",
                                                         "benefit": "interaction", "stopped_interval_id": "interaction"})
        origins = {row["request_id"]: row["origin"] for row in feedback["request_lineage"]["detail"]}
        self.assertEqual((origins["intent-manual"], origins["intent-impl"]), (None, "unknown"))

    def test_retired_lineage_fields_change_the_feedback_comparison_key(self) -> None:
        feedback = self.view["feedback"]
        self.assertEqual(feedback["request_lineage"]["version"], 2)
        self.assertEqual(feedback["metric_versions"]["feedback_linked_original_requests"], 2)
        self.assertEqual(feedback["version"], 1)
        with mock.patch.dict(outcome_quality.FEEDBACK_METRIC_VERSIONS, {"feedback_linked_original_requests": 1}):
            earlier_key = self.read(AT15_SCOPE)["feedback"]["comparison_key"]
        self.assertNotEqual(feedback["comparison_key"], earlier_key)
        catalog = {row["metric_id"]: row for row in metric_catalog.catalog_rows()}["feedback_linked_original_requests"]
        self.assertTrue(catalog["derivation"].startswith("Version 2."))
        self.assertIn("2026-12-17 (retired_manual_input)", catalog["caveats"])

    def test_the_matched_comparison_retires_its_manual_metrics_and_review_gate(self) -> None:
        comparison = self.view["feedback"]["matched_comparison"]
        retired = ("accepted", "needs_changes", "review_coverage", "attention_coverage", "manual_touches", "corrections", "rework")
        self.assertRetired(comparison, {**{name: "repairs" if name in ("needs_changes", "corrections", "rework") else
                                           "interventions_by_origin" if name == "manual_touches" else "interaction" for name in retired},
                                        "review_gate": "interaction"})
        self.assertEqual({name: comparison["metrics"][name] for name in retired}, dict.fromkeys(retired))
        self.assertIsNone(comparison["coverage"]["changes_pp"]["review"])
        self.assertEqual(comparison["metrics"]["repairs"], self.unretired["feedback"]["matched_comparison"]["metrics"]["repairs"])
        self.assertEqual(comparison["metric_versions"]["feedback_matched_comparison"], 4)
        self.assertEqual(comparison["pinned"]["definitions"]["rules"], 4)

    def test_findings_never_derive_a_cause_from_a_retired_measure(self) -> None:
        causes_of = lambda findings: {f["cause_key"] for f in findings["findings"] + findings.get("below_threshold", [])}
        findings = self.view["feedback"]["findings"]
        unretired, causes = causes_of(self.unretired["feedback"]["findings"]), causes_of(findings)
        listed = {entry["field"] for entry in findings.get("retired", [])}
        self.assertIn("c1:human_feedback/delivered_unanswered", listed)
        self.assertFalse(causes & listed)
        self.assertEqual(causes, unretired - listed)

    def test_the_default_read_retires_the_attention_block(self) -> None:
        view = self.read({})
        self.assertIsNone(view["attention"])
        self.assertRetired(view, {"attention": "interaction"})
        self.assertNotIn("1800", json.dumps(view["accounting"]["totals"]))

    def test_only_retired_fields_change(self) -> None:
        # Against the same read with nothing retired: every difference is a listed retired path or a retired list itself.
        def patterns(entries: list[dict], prefix: str) -> list[re.Pattern]:
            out = []
            for entry in entries:
                for path in entry["paths"]:
                    pattern = re.escape(prefix + path).replace(r"\[\*\]", r"\[\d+\]").replace(r"\.\*", r"\.[^.]+")
                    out.append(re.compile(pattern + r"(\..*|\[\d+\].*)?"))
            return out

        allowed = [re.compile(r"(.*\.)?retired(\[.*|\..*)?")]
        for prefix, section in (("", self.view), ("quality.", self.view["quality"]), ("accounting.", self.view["accounting"]),
                                ("economics.", self.view["economics"]), ("economics.workspace.", self.view["economics"]["workspace"]),
                                ("feature_history.", self.view["feature_history"]), ("experiment.", self.view["experiment"]),
                                *((f"feedback.{key}.", self.view["feedback"][key]) for key in (
                                    "request_lineage", "involvement", "result_evidence", "downstream_use", "matched_comparison"))):
            allowed += patterns(section.get("retired", []), prefix)
        differences = []

        def walk(before: object, after: object, path: str) -> None:
            if isinstance(before, dict) and isinstance(after, dict):
                for key in set(before) | set(after):
                    walk(before.get(key, "<missing>"), after.get(key, "<missing>"), f"{path}.{key}" if path else key)
            elif isinstance(before, list) and isinstance(after, list) and len(before) == len(after):
                for index, (old, new) in enumerate(zip(before, after)):
                    walk(old, new, f"{path}[{index}]")
            elif before != after:
                differences.append(path)

        walk({k: v for k, v in self.unretired.items() if k != "economics"}, {k: v for k, v in self.view.items() if k != "economics"}, "")
        walk({**self.unretired["economics"], "weekly_account": None}, {**self.view["economics"], "weekly_account": None}, "economics")
        unexplained = sorted(path for path in differences if not any(p.fullmatch(path) for p in allowed))
        self.assertTrue(differences)
        self.assertEqual(unexplained, [])

    def test_oa_pages_keep_every_key_and_the_producer_check_passes(self) -> None:
        for name, scope in AT15_OA_SCOPES.items():
            view = self.read(scope)
            with self.subTest(scope=name):
                for path in AT15_OA_KEYS:
                    if path.split(".")[0] in view and not (path.startswith("economics.weekly_account") and not scope.get("weekly_account")):
                        self.assertEqual(at15_missing(view, path), [], path)
                # What makes OA's readers fail: a null list, a null list item or map value, a null mode or a null period.
                self.assertIsInstance(view["quality"]["outcomes"], list)
                for path in ("quality.groups[*]", "quality.outcomes[*]", "accounting.groups[*]", "accounting.repositories[*]",
                             "accounting.coverage_gaps[*]", "accounting.run_usage.*", "feature_history.milestones[*]",
                             "feature_history.milestones[*].features[*]", "feature_history.milestones[*].features[*].attempts[*]"):
                    self.assertNotIn(None, at15_values(view, path), path)
                for group in view["accounting"]["groups"]:
                    self.assertIsNotNone(group["period"])
                    self.assertTrue(group["attention"] is None or all(isinstance(v, int) for v in group["attention"]["by_mode"].values()))
                if "weekly_account" in scope:
                    self.assertEqual(view["economics"]["weekly_account"]["contract"], "weekly-attention-account-v1")
                if "feature_history" in scope:
                    history = view["feature_history"]
                    self.assertEqual(history["requested"], {"feature_ids": scope["feature_history"]["feature_ids"],
                                                            "milestone_outcome_ids": scope["feature_history"].get("milestone_outcome_ids", [])})
                    self.assertEqual((history["contract"], history["status"]), ("telemetry-feature-history-v1", "observed"))
                    self.assertIsInstance(history["milestones"], list)
                self.assertEqual((view["contract"], view["producer"], view["status"]), ("telemetry-consumer-v1", "agent-telemetry", "current"))
                self.assertEqual(view["pricing"]["basis"], "standard_api_list_price_equivalent")
                self.assertEqual(view["freshness"]["contract"], "telemetry-freshness-v1")
                self.assertEqual(view["freshness"]["stages"]["browser_adoption"]["status"], "not-observable")


if __name__ == "__main__":
    unittest.main()
