"""ST-58 U6: comparing pre-assigned setting arms (experiment E1: effort high vs xhigh)."""

from __future__ import annotations

import consumer
import outcome_quality
from tests.test_measurement_producer import PROJECT_ROOT, NOW, StoreCase, receipt, write

ARMS = {"A": {"effort": "high"}, "B": {"effort": "xhigh"}}
MILESTONE = "oc-ms-e1"


class EffortExperimentTests(StoreCase):
    seq = 0

    def next_seq(self) -> int:
        self.seq += 1
        return self.seq

    def feature(self, name: str, attempts: list[tuple[str, str | None]], tokens: int, *, delivered: bool = True,
                verdict: str | None = None, basis: str | None = None, failed_checks: int = 0, repair: bool = False) -> list[dict]:
        lineage = {"feature_id": name, "milestone_outcome_id": MILESTONE}
        outcome = f"oc-{name}"
        sid = f"session-{name}"
        rows = []
        for index, (attempt, effort) in enumerate(attempts):
            extra = {"attempt_id": attempt, "model": "gpt-6.1-sol", **lineage}
            if effort is not None:
                extra["effort"] = effort
            if repair and index > 0:
                extra["repair_of"] = outcome
            rows.append(receipt(self.next_seq(), "outcome.started", outcome, native_session_id=sid, **extra))
            for _ in range(failed_checks if index == 0 else 0):
                rows.append(receipt(self.next_seq(), "check.result", outcome, attempt_id=attempt, status="failed", **lineage))
        last = attempts[-1][0]
        rows.append(receipt(self.next_seq(), "outcome.disposition", outcome, attempt_id=last, disposition="satisfied" if delivered else "stopped", **lineage))
        if verdict:
            rows.append(receipt(self.next_seq(), "review.recorded", outcome, attempt_id=last, verdict=verdict, acceptance_basis=basis, **lineage))
        self.pending_sessions.append((sid, tokens, tokens / 100))
        return rows

    def build(self, rows: list[dict]) -> None:
        write(self.receipts / "e1.jsonl", [receipt(self.next_seq(), "outcome.started", MILESTONE)] + rows)
        self.ingest()
        for sid, tokens, cost in self.pending_sessions:
            self.session(sid, tokens, cost)

    def setUp(self) -> None:
        super().setUp()
        self.pending_sessions: list[tuple[str, int, float]] = []
        self.seq = 0

    def arms(self, a_tokens: int, b_tokens: int, *, a_count: int = 6, b_count: int = 6, **a_extra) -> list[dict]:
        rows: list[dict] = []
        for index in range(a_count):
            rows += self.feature(f"fa{index}", [(f"fa{index}-1", "high")], a_tokens, **(a_extra if index == 0 else {}))
        for index in range(b_count):
            rows += self.feature(f"fb{index}", [(f"fb{index}-1", "xhigh")], b_tokens)
        return rows

    def view(self, **request) -> dict:
        return outcome_quality.experiment_view(self.store, {"milestone_outcome_ids": [MILESTONE], "arms": ARMS, **request})

    def test_a_large_enough_token_drop_without_more_rework_adopts_the_candidate(self) -> None:
        self.build(self.arms(70, 100, verdict="accepted", basis="review-recorded"))
        view = self.view()
        self.assertEqual(view["status"], "observed")
        self.assertEqual(view["decision"], {"result": "adopt_candidate", "token_drop": 0.3, "rework_not_higher": True})
        a = view["measures"]["A"]
        self.assertEqual((a["features"], a["delivered"], a["tokens_per_delivered_feature"], a["attempts"], a["repairs"]), (6, 6, 70.0, 6, 0))
        self.assertEqual(a["verdicts"], {"accepted": 1, "needs_changes": 0, "not_reviewed": 5})
        self.assertEqual(a["verdict_basis"], {"review-recorded": 1})  # a console Accept counts, its basis shown apart
        self.assertEqual(view["measures"]["B"]["api_equivalent_per_delivered_feature"], 1.0)

    def test_a_small_drop_keeps_the_baseline(self) -> None:
        self.build(self.arms(80, 100))
        self.assertEqual(self.view()["decision"]["result"], "keep_baseline")

    def test_more_rework_keeps_the_baseline_even_with_a_large_drop(self) -> None:
        rows = self.arms(70, 100)
        rows += self.feature("fa-repaired", [("r-1", "high"), ("r-2", "high")], 70, repair=True, failed_checks=2)
        self.build(rows)
        view = self.view()
        self.assertEqual((view["decision"]["result"], view["decision"]["rework_not_higher"]), ("keep_baseline", False))
        self.assertEqual((view["measures"]["A"]["repairs"], view["measures"]["A"]["checks_failed"]), (1, 2))

    def test_too_few_delivered_features_is_insufficient(self) -> None:
        self.build(self.arms(50, 100, a_count=5))
        self.assertEqual(self.view()["decision"]["result"], "insufficient")

    def test_undelivered_spend_counts_against_its_arm(self) -> None:
        rows = self.arms(70, 100)
        rows += self.feature("fa-stopped", [("s-1", "high")], 140, delivered=False)
        self.build(rows)
        a = self.view()["measures"]["A"]
        self.assertEqual((a["features"], a["delivered"], a["tokens"], a["tokens_per_delivered_feature"]), (7, 6, 560, 93.3))

    def test_mixed_and_unassigned_features_are_excluded_and_named(self) -> None:
        rows = self.arms(70, 100)
        rows += self.feature("f-mixed", [("m-1", "high"), ("m-2", "xhigh")], 10)
        rows += self.feature("f-medium", [("u-1", "medium")], 10)
        rows += self.feature("f-policy-only", [("p-0", None), ("p-1", "high")], 70)  # a settings-free attempt carries no arm evidence
        self.build(rows)
        view = self.view()
        self.assertEqual(view["excluded"], {"mixed": ["f-mixed"], "unassigned": ["f-medium"]})
        self.assertEqual(view["measures"]["A"]["features"], 7)

    def test_invalid_requests_are_named_not_guessed(self) -> None:
        self.build(self.arms(70, 100))
        self.assertEqual(outcome_quality.experiment_view(self.store, {"milestone_outcome_ids": [MILESTONE]})["status"], "invalid-request")
        self.assertEqual(self.view(arms={"A": {"effort": "high"}, "B": {"colour": "red"}})["status"], "invalid-request")
        self.assertEqual(self.view(rule={"candidate_arm": "Z"})["status"], "invalid-request")
        self.assertEqual(outcome_quality.experiment_view(self.store, {"milestone_outcome_ids": ["oc-none"], "arms": ARMS})["status"], "not-observed")

    def test_consumer_experiment_scope(self) -> None:
        self.build(self.arms(70, 100))
        view = consumer.consumer_view(PROJECT_ROOT, self.root / "state", {"experiment": {"milestone_outcome_ids": [MILESTONE], "arms": ARMS}}, now=NOW)
        self.assertEqual(view["experiment"]["decision"]["result"], "adopt_candidate")
