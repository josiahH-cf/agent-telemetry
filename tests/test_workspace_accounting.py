"""OA-USAGE-002: one accounting path for workspace, project, repository, task and run usage.

The Console owns the reporting map (which canonical Project and which measured
repository belong to which workspace); this store owns every measured quantity.
Fixture values are synthetic, never real usage.
"""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import shutil
import tempfile
import unittest
from pathlib import Path

import consumer
import observatory
from tests.test_portfolio import NOW, PROJECT_ROOT, claude_event, codex_session, collect, config_for, root_path, state_of, write_lines

S1 = "11111111-1111-4111-8111-111111111111"
S2 = "22222222-2222-4222-8222-222222222222"
S3 = "33333333-3333-4333-8333-333333333333"
CODEX = "44444444-4444-4444-8444-444444444444"


def receipt(seq: int, kind: str, outcome_id: str, project_id: str | None, *, session: str | None = S1, vendor: str = "anthropic", at: str = "2026-09-15T10:00:00Z", **extra: object) -> dict[str, object]:
    record: dict[str, object] = {
        "interface": "outcome-receipts-v1", "producer": "obsidian-agent",
        "event_id": hashlib.sha256(f"{seq}:{kind}:{outcome_id}".encode()).hexdigest()[:32], "ledger_seq": seq,
        "kind": kind, "at": at, "outcome_id": outcome_id, "project_id": project_id, "outcome_kind": "direct",
        "evidence_digest": hashlib.sha256(f"evidence-{seq}".encode()).hexdigest(), "linkage": "exact" if session else "unattributed",
        "vendor": vendor if session else None, "client": "Claude Code" if vendor == "anthropic" else "Codex", "host_os": "wsl", "environment": "personal",
        "native_session_id": session, "measurement_version": 2,
    }
    record.update(extra)
    return record


def turn(seq: int, outcome_id: str, project_id: str, tokens: int, *, session: str = S1, at: str = "2026-09-15T10:00:00Z", scope: str | None = "turn", attempt: str | None = None) -> dict[str, object]:
    extra: dict[str, object] = {"usage": {"input_tokens": tokens - 1, "output_tokens": 1}, "model": "claude-opus-5"}
    if scope:
        extra["usage_scope"] = scope
    if attempt:
        extra["attempt_id"] = attempt
    return receipt(seq, "usage.observed", outcome_id, project_id, session=session, at=at, **extra)


def claude_session(session: str, cwd: str, rows: list[tuple[str, int]]) -> list[dict[str, object]]:
    events = []
    for index, (timestamp, tokens) in enumerate(rows):
        event = claude_event(session, f"{session}-m{index}", timestamp, input_tokens=tokens - 10, output_tokens=10)
        event["cwd"] = cwd
        events.append(event)
    return events


class WorkspaceAccountingTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.base = Path(self.temporary.name)
        self.config = config_for(self.base, "personal", producer="producer-personal-sentinel", environment="personal", account="acct-personal-sentinel", host=None)
        self.config["observatory"]["registry_paths"] = [  # type: ignore[index]
            {"path": "/fixture/repo-a", "project_id": "fixture-repo-a"},
            {"path": "/fixture/repo-b", "project_id": "fixture-repo-b"},
            {"path": "/fixture/repo-c", "project_id": "fixture-repo-c"},
        ]
        self.receipts = self.base / "receipts"
        self.config["observatory"]["receipt_roots"] = [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(self.receipts)}]  # type: ignore[index]

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def claude(self, session: str, cwd: str, rows: list[tuple[str, int]]) -> None:
        write_lines(root_path(self.config, "wsl_claude") / "p" / f"{session}.jsonl", claude_session(session, cwd, rows))

    def accounting(self, reporting: dict[str, object], *, days: object = 7, detail: dict[str, object] | None = None, now: dt.datetime = NOW,
                   computed: bool = False) -> dict[str, object]:
        """The restricted accounting read; ``computed`` reads it before AT15 retires manual-input fields at the boundary."""
        scope: dict[str, object] = {"days": days, "reporting": reporting}
        if detail is not None:
            scope["accounting_detail"] = detail
        read = consumer._consumer_view if computed else consumer.consumer_view
        return read(PROJECT_ROOT, state_of(self.config), scope, now=now)["accounting"]  # type: ignore[return-value]

    @staticmethod
    def group(view: dict[str, object], key: str) -> dict[str, object]:
        return next(g for g in view["groups"] if g["key"] == key)  # type: ignore[index, union-attr]

    def reporting(self, *, repositories: list[dict[str, object]] | None = None, projects: dict[str, str] | None = None) -> dict[str, object]:
        return {"interface": "workspace-reporting-v1", "repositories": repositories if repositories is not None else [
            {"key": "repository:a", "groups": ["workspace:alpha"], "checkouts": ["/fixture/repo-a"]},
            {"key": "repository:b", "groups": ["workspace:beta"], "checkouts": ["/fixture/repo-b"]},
        ], "projects": projects if projects is not None else {"project_alpha": "workspace:alpha", "project_beta": "workspace:beta"}, "unclaimed": "own-group"}

    # A2 / A3 / B3 -----------------------------------------------------------------------------
    def test_shared_session_partitions_exact_portions_and_keeps_the_remainder_shared(self) -> None:
        self.claude(S1, "/fixture/repo-a", [("2026-09-15T10:00:00Z", 60), ("2026-09-15T10:05:00Z", 40)])
        write_lines(self.receipts / "a.jsonl", [
            receipt(1, "outcome.started", "run-one", "project_alpha"), receipt(2, "session.bound", "run-one", "project_alpha", adopted=False),
            turn(3, "run-one", "project_alpha", 30),
            receipt(4, "outcome.started", "run-two", "project_beta"), receipt(5, "session.bound", "run-two", "project_beta", adopted=True),
            turn(6, "run-two", "project_beta", 20),
        ])
        collect(self.config)
        view = self.accounting(self.reporting())
        session = next(s for s in view["sessions"] if s["session_id"] == S1)  # type: ignore[index, union-attr]
        self.assertEqual(session["tokens"], 100)
        self.assertEqual(session["allocation"], "partitioned")
        self.assertEqual({p["outcome_id"]: p["tokens"] for p in session["portions"]}, {"run-one": 30, "run-two": 20})
        self.assertEqual(session["shared_tokens"], 50)
        alpha, beta = self.group(view, "workspace:alpha"), self.group(view, "workspace:beta")
        self.assertEqual(alpha["period"]["tokens"], 30)
        self.assertEqual(beta["period"]["tokens"], 20)
        self.assertEqual(view["shared"]["period"]["tokens"], 50)
        self.assertEqual(view["totals"]["period"]["tokens"], 100)
        self.assertEqual(sum(g["period"]["tokens"] for g in view["groups"]) + view["shared"]["period"]["tokens"], 100)
        # Session dollars cannot be split between two groups: they stay whole in Shared.
        self.assertIsNone(alpha["period"]["api_equivalent_cost_usd"])
        self.assertEqual(alpha["period"]["tokens_without_dollars"], 30)
        self.assertGreater(view["shared"]["period"]["api_equivalent_cost_usd"], 0)
        self.assertAlmostEqual(view["totals"]["period"]["api_equivalent_cost_usd"], consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {"days": 7}, now=NOW)["period"]["totals"]["api_equivalent_cost_usd"], places=6)
        # Reading the same generation again, or from another consumer, never charges it again.
        self.assertEqual(self.accounting(self.reporting())["totals"], view["totals"])

    def test_untrustworthy_partition_stays_whole_at_session_scope(self) -> None:
        self.claude(S1, "/fixture/repo-a", [("2026-09-15T10:00:00Z", 100)])
        self.claude(S2, "/fixture/repo-a", [("2026-09-15T11:00:00Z", 100)])
        write_lines(self.receipts / "a.jsonl", [
            receipt(1, "session.bound", "run-one", "project_alpha", adopted=False), turn(2, "run-one", "project_alpha", 70),
            receipt(3, "session.bound", "run-two", "project_beta", adopted=True), turn(4, "run-two", "project_beta", 60),
            # Historical receipts without an explicit counter scope carry no trustworthy boundary.
            receipt(5, "session.bound", "run-three", "project_alpha", session=S2, adopted=False), turn(6, "run-three", "project_alpha", 30, session=S2, scope=None),
            receipt(7, "session.bound", "run-four", "project_beta", session=S2, adopted=True), turn(8, "run-four", "project_beta", 20, session=S2, scope=None),
        ])
        collect(self.config)
        view = self.accounting(self.reporting())
        sessions = {s["session_id"]: s for s in view["sessions"]}  # type: ignore[index, union-attr]
        for sid in (S1, S2):
            self.assertEqual(sessions[sid]["tokens"], 100)
            self.assertEqual(sessions[sid]["allocation"], "unknown")
            self.assertEqual(sessions[sid]["portions"], [])
            self.assertIsNone(sessions[sid]["shared_tokens"])
        self.assertEqual(view["shared"]["period"]["tokens"], 200)
        self.assertEqual(self.group(view, "workspace:alpha")["period"]["tokens"], 0)
        outcome = next(o for o in view["outcomes"] if o["outcome_id"] == "run-one")  # type: ignore[index, union-attr]
        self.assertIsNone(outcome["attributed_tokens"])
        self.assertEqual(outcome["allocation"], "unknown")

    def test_cross_linked_repository_usage_is_shared_not_charged_twice(self) -> None:
        self.claude(S3, "/fixture/repo-c", [("2026-09-15T12:00:00Z", 80)])
        collect(self.config)
        reporting = self.reporting(repositories=[{"key": "repository:c", "groups": ["workspace:alpha", "workspace:beta"], "checkouts": ["/fixture/repo-c"]}])
        view = self.accounting(reporting)
        self.assertEqual(self.group(view, "workspace:alpha")["period"]["tokens"], 0)
        self.assertEqual(self.group(view, "workspace:beta")["period"]["tokens"], 0)
        self.assertEqual((view["shared"]["period"]["outside_managed_run_tokens"], view["shared"]["period"]["managed_run_tokens"]), (80, 0))
        parts = {p["basis"]: p for p in view["shared"]["period"]["parts"]}
        self.assertEqual(parts["repository-in-several-workspaces"]["tokens"], 80)
        self.assertEqual(view["totals"]["period"]["tokens"], 80)
        repository = next(r for r in view["repositories"] if r["repository"] == "fixture-repo-c")  # type: ignore[index, union-attr]
        self.assertEqual(repository["association"], "shared")
        self.assertEqual(repository["groups"], ["workspace:alpha", "workspace:beta"])

    def test_conflicting_checkouts_and_unclaimed_repositories_stay_explicit(self) -> None:
        self.claude(S1, "/fixture/repo-a", [("2026-09-15T10:00:00Z", 10)])
        self.claude(S3, "/fixture/repo-c", [("2026-09-15T12:00:00Z", 30)])
        collect(self.config)
        reporting = self.reporting(repositories=[
            {"key": "repository:a", "groups": ["workspace:alpha"], "checkouts": ["/fixture/repo-a"]},
            {"key": "repository:other", "groups": ["workspace:beta"], "checkouts": ["/fixture/repo-a/"]},
        ])
        view = self.accounting(reporting)
        repositories = {r["repository"]: r for r in view["repositories"]}  # type: ignore[index, union-attr]
        self.assertEqual(repositories["fixture-repo-a"]["association"], "conflict")
        self.assertEqual(repositories["fixture-repo-a"]["repository_keys"], ["repository:a", "repository:other"])
        self.assertEqual({p["basis"]: p["tokens"] for p in view["shared"]["period"]["parts"]}["repository-identity-conflict"], 10)
        # A measured repository nobody declared forms its own repository-only group (no guess).
        self.assertEqual(repositories["fixture-repo-c"]["association"], "unclaimed")
        self.assertEqual(repositories["fixture-repo-c"]["groups"], ["repository:fixture-repo-c"])
        self.assertEqual(self.group(view, "repository:fixture-repo-c")["period"]["tokens"], 30)
        self.assertEqual(repositories["fixture-repo-a"]["resolutions"], [{"checkout": "/fixture/repo-a", "resolution": "registry_exact"}, {"checkout": "/fixture/repo-a/", "resolution": "registry_exact"}])

    # AT13 -------------------------------------------------------------------------------------
    def test_worktree_session_links_its_outcome_and_reads_resolve_without_git(self) -> None:
        from unittest import mock

        import economics
        from tests.test_observatory import git, make_repository

        repository = make_repository(self.base / "repos" / "alpha")
        (self.base / "workspaces").mkdir()
        worktree = self.base / "workspaces" / "run-wt"
        git(repository, "worktree", "add", "-q", str(worktree), "-b", "run-wt")
        self.config["observatory"]["registry_paths"] = [{"path": str(repository), "project_id": "fixture-repo-a"}]  # type: ignore[index]
        self.claude(S1, str(worktree), [("2026-09-15T10:00:00Z", 60)])
        write_lines(self.receipts / "a.jsonl", [
            receipt(1, "outcome.started", "run-wt", "project_alpha"), receipt(2, "session.bound", "run-wt", "project_alpha", adopted=False)])
        collect(self.config)
        connection = observatory.connect_store(state_of(self.config) / observatory.STORE_NAME)
        try:
            session = connection.execute("SELECT project_id, resolution FROM sessions WHERE session_id=?", (S1,)).fetchone()
            fields = economics.outcome_fields(connection, as_of=NOW)["run-wt"]
        finally:
            connection.close()
        # Red on the base: the worktree outside its repository's folder read ad-hoc and the outcome unattributed.
        self.assertEqual(tuple(session), ("fixture-repo-a", "worktree"))
        self.assertEqual((fields["project_id"], fields["project_attribution"]), ("fixture-repo-a", "correlated"))
        shutil.rmtree(worktree)
        reporting = self.reporting(repositories=[{"key": "repository:a", "groups": ["workspace:alpha"], "checkouts": [str(worktree)]}])
        with mock.patch("subprocess.run", side_effect=AssertionError("a read ran git")), \
                mock.patch.object(observatory, "probe_repository", side_effect=AssertionError("a read probed a folder")):
            view = self.accounting(reporting)
        repositories = {r["repository"]: r for r in view["repositories"]}  # type: ignore[index, union-attr]
        self.assertEqual(repositories["fixture-repo-a"]["resolutions"], [{"checkout": str(worktree), "resolution": "worktree"}])
        self.assertEqual(self.group(view, "workspace:alpha")["period"]["tokens"], 60)

    # B4 ---------------------------------------------------------------------------------------
    def test_attempts_retries_repairs_periods_and_replays(self) -> None:
        self.claude(S1, "/fixture/repo-a", [("2026-09-01T09:00:00Z", 40)])  # failed first attempt, outside 7 days
        self.claude(S2, "/fixture/repo-a", [("2026-09-15T09:00:00Z", 50)])  # retry, inside
        self.claude(S3, "/fixture/repo-a", [("2026-09-15T15:00:00Z", 25)])  # explicitly linked repair
        rows = [
            receipt(1, "outcome.started", "task-run", "project_alpha", at="2026-09-01T08:59:00Z"),
            receipt(2, "session.bound", "task-run", "project_alpha", adopted=False, attempt_id="attempt-1", at="2026-09-01T09:00:00Z"),
            turn(3, "task-run", "project_alpha", 40, at="2026-09-01T09:01:00Z", attempt="attempt-1"),
            receipt(4, "outcome.disposition", "task-run", "project_alpha", disposition="waiting", at="2026-09-01T09:02:00Z"),
            receipt(5, "session.bound", "task-run", "project_alpha", session=S2, adopted=False, attempt_id="attempt-2", at="2026-09-15T09:00:00Z"),
            turn(6, "task-run", "project_alpha", 50, session=S2, at="2026-09-15T09:01:00Z", attempt="attempt-2"),
            receipt(7, "outcome.disposition", "task-run", "project_alpha", session=S2, disposition="satisfied", at="2026-09-15T09:05:00Z"),
            receipt(8, "outcome.started", "repair-run", "project_alpha", session=S3, repair_of="task-run", at="2026-09-15T14:59:00Z"),
            receipt(9, "session.bound", "repair-run", "project_alpha", session=S3, adopted=False, attempt_id="attempt-r1", repair_of="task-run", at="2026-09-15T15:00:00Z"),
            turn(10, "repair-run", "project_alpha", 25, session=S3, at="2026-09-15T15:01:00Z", attempt="attempt-r1"),
        ]
        write_lines(self.receipts / "a.jsonl", rows)
        write_lines(self.receipts / "a-replayed-copy.jsonl", rows)
        collect(self.config)
        collect(self.config, NOW + dt.timedelta(minutes=5))
        period = self.accounting(self.reporting(), days=7, now=NOW + dt.timedelta(minutes=5))
        lifetime = self.accounting(self.reporting(), days="all", now=NOW + dt.timedelta(minutes=5))
        self.assertEqual(self.group(period, "workspace:alpha")["period"]["tokens"], 75)
        self.assertEqual(self.group(period, "workspace:alpha")["lifetime"]["tokens"], 115)
        self.assertEqual(self.group(lifetime, "workspace:alpha")["period"]["tokens"], 115)
        outcomes = {o["outcome_id"]: o for o in period["outcomes"]}  # type: ignore[index, union-attr]
        self.assertEqual(outcomes["task-run"]["attempts"], 2)
        self.assertEqual(outcomes["task-run"]["attributed_tokens"], 90)  # all attempts, not only the latest success
        self.assertEqual(outcomes["task-run"]["allocation"], "exact")
        self.assertEqual(outcomes["repair-run"]["repair_of"], "task-run")
        self.assertEqual([(s["session_id"], s["tokens"], s["session_tokens"]) for s in outcomes["task-run"]["sessions"]], [(S1, 40, 40), (S2, 50, 50)])
        self.assertEqual(self.accounting(self.reporting(), detail={"limit": 0}, now=NOW + dt.timedelta(minutes=5))["outcomes"], [])
        measures = self.group(period, "workspace:alpha")["outcomes"]
        self.assertEqual((measures["outcomes"], measures["attempts"], measures["repairs"]), (2, 3, 1))

    def test_cumulative_counter_reset_is_partial_not_exact(self) -> None:
        write_lines(root_path(self.config, "wsl_codex") / "2026" / f"{CODEX}.jsonl", [
            {**row, "payload": {**row["payload"], "cwd": "/fixture/repo-b"}} if row["type"] == "session_meta" else row  # type: ignore[index, dict-item]
            for row in codex_session(CODEX, [("2026-09-15T10:00:00Z", {"input_tokens": 90, "output_tokens": 10}), ("2026-09-15T10:10:00Z", {"input_tokens": 45, "output_tokens": 5}), ("2026-09-15T10:20:00Z", {"input_tokens": 36, "output_tokens": 4})])
        ])

        def cumulative(seq: int, total: int, at: str) -> dict[str, object]:
            return receipt(seq, "usage.observed", "codex-run", "project_beta", session=CODEX, vendor="openai", at=at, usage={"input_tokens": total - total // 10, "output_tokens": total // 10}, usage_scope="cumulative", model="gpt-5.6-sol")

        write_lines(self.receipts / "codex.jsonl", [
            receipt(1, "session.bound", "codex-run", "project_beta", session=CODEX, vendor="openai", adopted=False, at="2026-09-15T09:59:00Z"),
            cumulative(2, 100, "2026-09-15T10:00:01Z"), cumulative(3, 150, "2026-09-15T10:10:01Z"), cumulative(4, 40, "2026-09-15T10:20:01Z"),
        ])
        collect(self.config)
        view = self.accounting(self.reporting())
        session = next(s for s in view["sessions"] if s["session_id"] == CODEX)  # type: ignore[index, union-attr]
        self.assertEqual(session["tokens"], 190)
        self.assertEqual(session["allocation"], "partial")
        self.assertEqual(session["portions"], [{"outcome_id": "codex-run", "project_id": "project_beta", "tokens": 150, "basis": "exact-interval"}])
        self.assertEqual(session["unallocated_tokens"], 40)
        outcome = next(o for o in view["outcomes"] if o["outcome_id"] == "codex-run")  # type: ignore[index, union-attr]
        self.assertEqual(outcome["allocation"], "partial")
        self.assertEqual(outcome["attributed_tokens"], 150)

    # B6 ---------------------------------------------------------------------------------------
    def test_reviews_waits_and_missing_measurement_coverage(self) -> None:
        write_lines(self.receipts / "a.jsonl", [
            receipt(1, "outcome.started", "delivered", "project_alpha", session=None),
            receipt(2, "outcome.disposition", "delivered", "project_alpha", session=None, disposition="satisfied"),
            receipt(3, "outcome.started", "accepted", "project_alpha", session=None),
            receipt(4, "outcome.disposition", "accepted", "project_alpha", session=None, disposition="satisfied"),
            receipt(5, "review.recorded", "accepted", "project_alpha", session=None, verdict="accepted", acceptance_basis="human"),
            receipt(6, "human.intervention", "accepted", "project_alpha", session=None, command_id="cmd-1", action="stop"),
            receipt(7, "question.opened", "accepted", "project_alpha", session=None, question_id="q1", at="2026-09-15T10:00:00Z"),
            receipt(8, "question.opened", "accepted", "project_alpha", session=None, question_id="q2", at="2026-09-15T10:05:00Z"),
            receipt(9, "question.answered", "accepted", "project_alpha", session=None, question_id="q1", at="2026-09-15T10:10:00Z"),
            receipt(10, "question.answered", "accepted", "project_alpha", session=None, question_id="q2", at="2026-09-15T10:12:00Z"),
            receipt(11, "question.opened", "accepted", "project_alpha", session=None, question_id="q3", at="2026-09-15T11:00:00Z"),
        ])
        # A replay under new receipt identities of the same review and command.
        write_lines(self.receipts / "b.jsonl", [
            receipt(12, "review.recorded", "accepted", "project_alpha", session=None, verdict="accepted", acceptance_basis="human"),
            receipt(13, "human.intervention", "accepted", "project_alpha", session=None, command_id="cmd-1", action="stop"),
        ])
        legacy = receipt(14, "outcome.started", "legacy", "project_beta", session=None)
        legacy.pop("measurement_version")
        write_lines(self.receipts / "c.jsonl", [legacy, {**receipt(15, "outcome.disposition", "legacy", "project_beta", session=None, disposition="satisfied"), "measurement_version": None}])
        collect(self.config)
        view = self.accounting(self.reporting())
        alpha = self.group(view, "workspace:alpha")["outcomes"]
        # AT15: the restricted read retires the review counts and human_interventions; the command counts once by its sender.
        self.assertEqual((alpha["delivered"], alpha["human_accepted"], alpha["reviewed"], alpha["delivered_unreviewed"]), (2, None, None, None))
        self.assertEqual((alpha["human_interventions"], alpha["interventions_by_origin"]), (None, {"unknown": 1}))
        # The computation under the boundary is unchanged: the replayed review and command still count once.
        computed = self.group(self.accounting(self.reporting(), computed=True), "workspace:alpha")["outcomes"]
        self.assertEqual((computed["human_accepted"], computed["reviewed"], computed["delivered_unreviewed"]), (1, 1, 1))
        self.assertEqual(computed["human_interventions"], 1)
        self.assertEqual(alpha["run_wait_seconds"], 720)  # union of overlapping waits, closed only
        self.assertEqual(alpha["open_waits"], 1)
        beta = self.group(view, "workspace:beta")["outcomes"]
        self.assertIsNone(beta["human_interventions"])
        self.assertIsNone(beta["repairs"])
        self.assertEqual(beta["measurement_outcomes_observed"], 0)

    # B7 ---------------------------------------------------------------------------------------
    def test_cohort_rates_and_shares_require_their_own_complete_denominators(self) -> None:
        self.claude(S1, "/fixture/repo-a", [("2026-09-15T10:00:00Z", 60)])
        self.claude(S2, "/fixture/repo-b", [("2026-09-15T11:00:00Z", 40)])
        write_lines(self.receipts / "a.jsonl", [
            receipt(1, "outcome.started", "measured", "project_alpha"), receipt(2, "session.bound", "measured", "project_alpha", adopted=False),
            receipt(3, "outcome.disposition", "measured", "project_alpha", disposition="satisfied"),
            receipt(4, "outcome.started", "unmeasured", "project_alpha", session=None, model="another-model"),
            receipt(5, "outcome.disposition", "unmeasured", "project_alpha", session=None, disposition="satisfied"),
        ])
        collect(self.config)
        view = self.accounting(self.reporting())
        cohort = self.group(view, "workspace:alpha")["outcomes"]["cost_cohort"]
        self.assertEqual((cohort["outcomes"], cohort["attributed"]), (2, 1))
        self.assertIsNone(cohort["tokens_per_delivered"])
        self.assertEqual(cohort["status"], "insufficient-evidence")
        self.assertIn("1 of 2", cohort["reason"])
        self.assertFalse(cohort["comparable"])
        self.assertIn("not an efficiency comparison", cohort["reason"])
        alpha = self.group(view, "workspace:alpha")["outcomes"]
        self.assertIsNone(alpha["acceptance_rate"])  # retired by AT15; nothing explicitly reviewed either
        self.assertIsNone(alpha["delivered_unreviewed"])  # retired by AT15
        computed = self.group(self.accounting(self.reporting(), computed=True), "workspace:alpha")["outcomes"]
        self.assertEqual((computed["acceptance_rate"], computed["delivered_unreviewed"]), (None, 2))
        shares = self.group(view, "workspace:alpha")["period"]
        self.assertEqual(shares["token_share"], 0.6)
        self.assertEqual(view["share_denominators"]["token_share"], "measured tokens in the selected period, Shared/Unassigned included")
        self.assertIn("priced", view["share_denominators"]["dollar_share"])
        self.assertNotIn("used_percent", json.dumps(view))
        import metric_catalog
        catalog = {row["metric_id"] for row in metric_catalog.catalog_rows()}
        self.assertLessEqual(set(view["metrics"].values()), catalog)

    # B8 ---------------------------------------------------------------------------------------
    def test_history_beyond_the_recent_limit_reconciles_and_missing_sources_stay_visible(self) -> None:
        rows = []
        for index in range(150):
            rows.append(receipt(index * 2 + 1, "outcome.started", f"run-{index:03d}", "project_alpha", session=None, at=f"2026-09-{1 + index % 15:02d}T08:00:00Z"))
            rows.append(receipt(index * 2 + 2, "outcome.disposition", f"run-{index:03d}", "project_alpha", session=None, disposition="satisfied", at=f"2026-09-{1 + index % 15:02d}T09:00:00Z"))
        write_lines(self.receipts / "many.jsonl", rows)
        self.claude(S1, "/fixture/repo-a", [("2026-09-15T10:00:00Z", 10)])
        self.claude(S3, "/fixture/elsewhere", [("2026-09-15T10:00:00Z", 27)])
        self.config["observatory"]["imports"] = [{"import_id": "work_export", "path": str(self.base / "missing-work-import"), "environment": "work"}]  # type: ignore[index]
        collect(self.config)
        full = consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {"days": 30, "reporting": self.reporting(), "accounting_detail": {"group": "workspace:alpha", "offset": 100, "limit": 100}}, now=NOW)
        view = full["accounting"]
        self.assertEqual(self.group(view, "workspace:alpha")["outcomes"]["outcomes"], 150)
        self.assertEqual(view["outcomes_total"], 150)
        self.assertEqual(len(view["outcomes"]), 50)
        self.assertEqual(view["detail"], {"group": "workspace:alpha", "offset": 100, "limit": 100})
        self.assertEqual(sum(g["period"]["tokens"] for g in view["groups"]) + view["shared"]["period"]["tokens"], full["period"]["totals"]["tokens"])
        self.assertEqual({p["basis"]: p["tokens"] for p in view["shared"]["period"]["parts"]}["unregistered-directories"], 27)
        self.assertIn("work_export", json.dumps(view["coverage_gaps"]))

    # Preservation -----------------------------------------------------------------------------
    def test_quality_contract_is_unchanged_and_receipt_scope_fields_are_retained_privately(self) -> None:
        write_lines(self.receipts / "a.jsonl", [turn(1, "run-one", "project_alpha", 30, attempt="attempt-1")])
        collect(self.config)
        full = consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {"days": 7}, now=NOW)
        item = full["quality"]["outcomes"][0]
        for key in ("outcome_id", "project_id", "delivered", "verdict", "usage_attribution", "tokens", "api_equivalent_cost_usd", "closed_waiting_seconds", "open_waits"):
            self.assertIn(key, item)
        self.assertEqual(full["accounting"]["groups"], [])  # no reporting map: nothing is grouped by guess
        connection = consumer.open_read_only(state_of(self.config) / observatory.STORE_NAME)
        try:
            record = json.loads(connection.execute("SELECT record_json FROM outcome_events").fetchone()["record_json"])
        finally:
            connection.close()
        self.assertEqual((record["usage_scope"], record["attempt_id"]), ("turn", "attempt-1"))



class WorkflowComparisonTotalsTests(unittest.TestCase):
    """AT03: grouping never changes the request total; a producer that does not emit workflow_kind is named."""

    def test_legacy_only_receipts_name_the_missing_producer_and_keep_every_request(self) -> None:
        from tests.test_attribution_overlay import FEEDBACK
        with tempfile.TemporaryDirectory() as temporary:
            base = Path(temporary)
            config = config_for(base, "personal", producer="producer-personal-sentinel", environment="personal", account=None, host=None)
            receipts = base / "receipts"
            config["observatory"]["receipt_roots"] = [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(receipts)}]  # type: ignore[index]
            write_lines(receipts / "a.jsonl", [
                receipt(1, "outcome.started", "run-a", "project_a", session=None, parent_intent_id="intent-a", workflow_identity="def-a"),
                receipt(2, "outcome.started", "run-a-retry", "project_a", session=None, repair_of="run-a"),
                receipt(3, "outcome.started", "run-b", "project_b", session=None, parent_intent_id="intent-b"),
                receipt(4, "outcome.started", "run-orphan", "project_b", session=None),
            ])
            collect(config)
            view = consumer.consumer_view(PROJECT_ROOT, state_of(config), {"feedback": FEEDBACK}, now=NOW)["feedback"]
            filtered = consumer.consumer_view(PROJECT_ROOT, state_of(config), {"feedback": {**FEEDBACK, "project_id": "project_a"}}, now=NOW)["feedback"]
        comparison, lineage = view["workflow_comparison"], view["request_lineage"]
        self.assertEqual((comparison["requests"], lineage["eligible"], lineage["outcomes_without_request"]["total"]), (2, 2, 1))
        self.assertEqual(comparison["dimensions"]["workflow_family"]["groups"]["unknown"], 2)
        self.assertEqual(comparison["dimensions"]["workflow_family"]["unknown_by_reason"], {"not_declared": 2})
        self.assertEqual(comparison["producer_support"]["workflow_kind"]["status"], "not_emitted")
        self.assertEqual(comparison["definition_id"]["by_state"]["declared"], 1)
        self.assertEqual(comparison["dimensions"]["oa_project"]["unknown_by_reason"], {"unmapped_project": 2})
        self.assertEqual((filtered["workflow_comparison"]["requests"], filtered["request_lineage"]["eligible"]), (1, 1))
        self.assertEqual((filtered["workflow_comparison"]["excluded"], filtered["workflow_comparison"]["excluded_by_reason"]),
                         (filtered["request_lineage"]["excluded"], filtered["request_lineage"]["excluded_by_reason"]))
        self.assertEqual(filtered["workflow_comparison"]["requests_digest"], filtered["request_lineage"]["requests_digest"])


# AT06 cross-project enablement fixture. Every value is synthetic. Receipt project ids are private OA Project ids; the
# explicit economics links resolve each to a registered Telemetry code, so every endpoint has one exact, distinct project.
# Sessions run in an unregistered folder, so a folder never supplies a project.
AT06_LINKS = {"project_research": "proj-f2d91d0e", "project_impl": "obsidian-agent", "project_second": "obsidian-system",
              "project_extra": "proj-d3be0ad3"}
AT06_FEEDBACK = {"version": 1, "start": "2026-09-15", "end": "2026-09-16", "timezone": "UTC"}
AT06_FOLDER = "/fixture/oa-task-workspace"
T = "2026-09-15T"


def owner_timing(seq: int, outcome_id: str, start: str, end: str, state: str = "verified") -> dict[str, object]:
    """A task owner's exact delivery link (timing.interval) for one outcome."""
    return {"interface": "outcome-receipts-v1", "producer": "obsidian-agent", "kind": "timing.interval",
            "event_id": hashlib.sha256(f"timing:{seq}:{outcome_id}".encode()).hexdigest()[:32], "at": end, "linkage": "exact",
            "evidence_digest": hashlib.sha256(f"timing-evidence-{seq}".encode()).hexdigest(), "timing_type": "task",
            "task_id": f"task-{outcome_id}", "outcome_id": outcome_id, "start_at": start, "end_at": end, "terminal_state": state}


def use_reference(seq: int, outcome_id: str, project_id: str | None, upstream: str | None, version: str | None, use_id: str | None,
                  *, session: str | None, at: str, **extra: object) -> dict[str, object]:
    """The receiving outcome's structured producer reference: which upstream result version this use consumed."""
    fields: dict[str, object] = {"phase": "working", "actor_origin": "agent"}
    for key, value in (("upstream_outcome_id", upstream), ("upstream_result_version", version), ("use_id", use_id)):
        if value is not None:
            fields[key] = value
    return receipt(seq, "phase.changed", outcome_id, project_id, session=session, at=at, **fields, **extra)


def research_rows() -> list[dict[str, object]]:
    """A research outcome in project_research: 30 exact turn tokens in session S1, result version rv1."""
    return [
        receipt(1, "outcome.started", "run-research", "project_research", session=S1, at=T + "08:00:00Z", parent_intent_id="intent-research"),
        turn(2, "run-research", "project_research", 30, session=S1, at=T + "08:10:00Z"),
        receipt(3, "result.produced", "run-research", "project_research", session=S1, at=T + "08:30:00Z", status="succeeded", result_version="rv1"),
        owner_timing(4, "run-research", T + "08:00:00Z", T + "08:40:00Z"),
    ]


def implementation_rows(*, reference: bool = True, benefit: bool = True) -> list[dict[str, object]]:
    """An implementation in project_impl (whole session S2) that used research rv1, verified, with an attested benefit."""
    rows = [receipt(10, "outcome.started", "run-impl", "project_impl", session=S2, at=T + "09:00:00Z", parent_intent_id="intent-impl")]
    if reference:
        rows.append(use_reference(11, "run-impl", "project_impl", "run-research", "rv1", "use-impl", session=S2, at=T + "09:05:00Z"))
    rows += [receipt(12, "result.produced", "run-impl", "project_impl", session=S2, at=T + "10:30:00Z", status="succeeded", result_version="iv1"),
             owner_timing(13, "run-impl", T + "09:00:00Z", T + "11:00:00Z")]
    if benefit:
        rows.append(receipt(15, "feedback.recorded", "run-impl", "project_impl", session=S2, at=T + "11:30:00Z", feedback_id="fb-impl",
                            use_id="use-impl", benefit="stated", actor_origin="human-authenticated"))
    return rows


def duplicate_link_rows() -> list[dict[str, object]]:
    """The same use of rv1 by run-impl reported again by a second receipt."""
    return [use_reference(14, "run-impl", "project_impl", "run-research", "rv1", "use-impl", session=S2, at=T + "09:06:00Z")]


def second_receiver_rows() -> list[dict[str, object]]:
    """A second receiving project that reuses the research session S1 with its own exact 20-token turn."""
    return [
        receipt(20, "outcome.started", "run-second", "project_second", session=S1, at=T + "09:20:00Z", parent_intent_id="intent-second"),
        use_reference(21, "run-second", "project_second", "run-research", "rv1", "use-second", session=S1, at=T + "09:25:00Z"),
        turn(22, "run-second", "project_second", 20, session=S1, at=T + "09:30:00Z"),
        owner_timing(23, "run-second", T + "09:20:00Z", T + "10:00:00Z"),
    ]


AT06_SESSIONS = {S1: [(T + "08:10:00Z", 60), (T + "09:30:00Z", 40)], S2: [(T + "09:10:00Z", 80)]}


def at06_store(base: Path, rows: list[dict[str, object]], sessions: dict[str, list[tuple[str, int]]] | None = None) -> dict[str, object]:
    """Synthetic transcripts and receipts collected through the real restricted receipt path into an isolated store."""
    config = config_for(base, "personal", producer="producer-personal-sentinel", environment="personal", account="acct-personal-sentinel", host=None)
    receipts = base / "receipts"
    config["observatory"]["receipt_roots"] = [{"root_id": "oa_outcomes", "producer": "obsidian-agent", "environment": "personal", "path": str(receipts)}]  # type: ignore[index]
    config["economics"] = {"project_links": dict(AT06_LINKS)}
    for session, usage_rows in (AT06_SESSIONS if sessions is None else sessions).items():
        write_lines(root_path(config, "wsl_claude") / "p" / f"{session}.jsonl", claude_session(session, AT06_FOLDER, usage_rows))
    write_lines(receipts / "a.jsonl", rows)
    collect(config)
    return config


def at06_feedback(config: dict[str, object], scope: dict[str, object] | None = None) -> dict[str, object]:
    """The feedback read as computed, before AT15 retires manual-input fields at the restricted boundary.

    The AT06 link and benefit rules are unchanged and still computed; ManualInputRetirementTests covers the boundary."""
    return consumer._consumer_view(PROJECT_ROOT, state_of(config), {"feedback": {**AT06_FEEDBACK, **(scope or {})}}, now=NOW)["feedback"]  # type: ignore[return-value]


class CrossProjectAcquisitionTests(unittest.TestCase):
    """AT06: an enabling result keeps its original acquisition cost; links never charge it again, and amounts reconcile."""

    def assertReconciles(self, acquisition: dict[str, object]) -> None:
        reconciliation = acquisition["reconciliation"]
        self.assertEqual(reconciliation["status"], "reconciled", reconciliation)
        parts = ("attributed_by_project", "shared_across_projects", "unclaimed_in_endpoint_sessions", "outside_endpoint_sessions")
        self.assertTrue(all(reconciliation[part] >= 0 for part in parts))
        self.assertEqual(sum(reconciliation[part] for part in parts), reconciliation["portfolio_tokens"])
        by_project = sum(row["tokens"] or 0 for row in acquisition["by_project"])
        self.assertEqual(by_project, reconciliation["attributed_by_project"])
        self.assertEqual(by_project + reconciliation["shared_across_projects"], acquisition["endpoints"]["tokens"])

    def test_one_to_many_keeps_upstream_cost_and_reconciles_to_the_portfolio_total(self) -> None:
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            one = at06_store(Path(first), research_rows() + implementation_rows())
            many = at06_store(Path(second), research_rows() + implementation_rows() + duplicate_link_rows() + second_receiver_rows())
            before = at06_feedback(one)["downstream_use"]
            view = at06_feedback(many)
            after = view["downstream_use"]
            portfolio = consumer.consumer_view(PROJECT_ROOT, state_of(many), {}, now=NOW)["accounting"]["totals"]["lifetime"]["tokens"]
        self.assertEqual((before["totals"]["links"], before["totals"]["receiving_results"]), (1, 1))
        self.assertEqual((after["totals"]["links"], after["totals"]["receiving_results"], after["totals"]["upstream_results"]), (2, 2, 1))
        # The research is acquired once: a second receiving project and a duplicate link never charge it again.
        self.assertEqual(before["acquisition"]["upstream"]["tokens"], 30)
        self.assertEqual(after["acquisition"]["upstream"]["tokens"], 30)
        self.assertEqual(after["acquisition"]["receiving"]["tokens"], 100)  # 80 whole session + 20 exact turn in the reused session
        self.assertEqual(after["acquisition"]["endpoints"]["tokens"], 130)
        self.assertEqual({row["project"]: row["tokens"] for row in after["acquisition"]["by_project"]},
                         {"proj-f2d91d0e": 30, "obsidian-agent": 80, "obsidian-system": 20})
        reconciliation = after["acquisition"]["reconciliation"]
        self.assertEqual(reconciliation["portfolio_tokens"], portfolio)
        self.assertEqual((reconciliation["shared_across_projects"], reconciliation["unclaimed_in_endpoint_sessions"]), (0, 50))
        self.assertEqual(reconciliation["endpoint_session_tokens"], 180)
        self.assertReconciles(after["acquisition"])
        self.assertReconciles(before["acquisition"])
        spans = after["acquisition"]["spans"]
        self.assertEqual((spans["upstream"]["intervals"], spans["upstream"]["union_seconds"]), (1, 1800))
        self.assertEqual(spans["receiving"]["union_seconds"], 7200)  # 09:00-11:00 contains 09:20-10:00
        self.assertEqual(spans["receiving"]["sum_seconds"], 9600)

    def test_many_to_one_unions_shared_upstream_usage_and_keeps_it_visible(self) -> None:
        sessions = {S3: [(T + "08:20:00Z", 70)], S2: [(T + "09:10:00Z", 80)], S1: [(T + "07:00:00Z", 25)]}
        rows = [
            receipt(1, "outcome.started", "run-up-one", "project_research", session=S3, at=T + "08:00:00Z", parent_intent_id="intent-up-one"),
            receipt(2, "result.produced", "run-up-one", "project_research", session=S3, at=T + "08:30:00Z", status="succeeded", result_version="u1v1"),
            receipt(3, "outcome.started", "run-up-two", "project_extra", session=S3, at=T + "08:15:00Z", parent_intent_id="intent-up-two"),
            receipt(4, "result.produced", "run-up-two", "project_extra", session=S3, at=T + "08:45:00Z", status="succeeded", result_version="u2v1"),
            receipt(5, "outcome.started", "run-receiver", "project_impl", session=S2, at=T + "09:00:00Z", parent_intent_id="intent-receiver"),
            use_reference(6, "run-receiver", "project_impl", "run-up-one", "u1v1", "use-one", session=S2, at=T + "09:05:00Z"),
            use_reference(7, "run-receiver", "project_impl", "run-up-two", "u2v1", "use-two", session=S2, at=T + "09:06:00Z"),
            owner_timing(8, "run-receiver", T + "09:00:00Z", T + "10:00:00Z"),
            # Unrelated usage elsewhere in the portfolio: never part of a link.
            receipt(9, "outcome.started", "run-unrelated", "project_second", session=S1, at=T + "07:00:00Z", parent_intent_id="intent-unrelated"),
        ]
        with tempfile.TemporaryDirectory() as temporary:
            config = at06_store(Path(temporary), rows, sessions)
            view = at06_feedback(config)["downstream_use"]
            portfolio = consumer.consumer_view(PROJECT_ROOT, state_of(config), {}, now=NOW)["accounting"]["totals"]["lifetime"]["tokens"]
        totals = view["totals"]
        self.assertEqual((totals["links"], totals["upstream_results"], totals["upstream_outcomes"], totals["receiving_results"]), (2, 2, 2, 1))
        self.assertEqual((totals["upstream_projects"], totals["receiving_projects"]), (2, 1))
        acquisition = view["acquisition"]
        # One session serves both upstream results: the union counts it once, and it belongs to neither project alone.
        self.assertEqual(acquisition["upstream"]["tokens"], 70)
        self.assertEqual({row["project"]: row["tokens"] for row in acquisition["by_project"]},
                         {"proj-f2d91d0e": None, "proj-d3be0ad3": None, "obsidian-agent": 80})
        reconciliation = acquisition["reconciliation"]
        self.assertEqual(reconciliation["shared_across_projects"], 70)
        self.assertEqual(reconciliation["outside_endpoint_sessions"], 25)
        self.assertEqual(reconciliation["portfolio_tokens"], portfolio)
        self.assertReconciles(acquisition)
        spans = acquisition["spans"]["upstream"]
        self.assertEqual((spans["intervals"], spans["union_seconds"], spans["sum_seconds"]), (2, 2700, 3600))

    def test_without_the_accounting_total_the_reconciliation_is_unavailable_not_guessed(self) -> None:
        import outcome_quality
        with tempfile.TemporaryDirectory() as temporary:
            config = at06_store(Path(temporary), research_rows() + implementation_rows())
            connection = consumer.open_read_only(state_of(config) / observatory.STORE_NAME)
            try:
                with outcome_quality.read_scope(connection):
                    view = outcome_quality.feedback_view(connection, dict(AT06_FEEDBACK), now=NOW)["downstream_use"]
            finally:
                connection.close()
        self.assertEqual(view["totals"]["links"], 1)
        self.assertEqual(view["acquisition"]["upstream"]["tokens"], 30)
        self.assertEqual(view["acquisition"]["reconciliation"]["status"], "unavailable")
        self.assertEqual(view["acquisition"]["reconciliation"]["reason"], "portfolio_total_not_supplied")
        self.assertIsNone(view["acquisition"]["reconciliation"]["portfolio_tokens"])


def cycle_rows(b_start: str) -> list[dict[str, object]]:
    """Requests A (project_impl) and B (project_second) each claim the other's produced version enabled it."""
    return [
        receipt(1, "outcome.started", "run-b", "project_second", session=None, at=b_start, parent_intent_id="intent-b"),
        receipt(2, "outcome.started", "run-a", "project_impl", session=None, at=T + "09:00:00Z", parent_intent_id="intent-a"),
        receipt(3, "result.produced", "run-a", "project_impl", session=None, at=T + "09:01:00Z", status="succeeded", result_version="ca1"),
        use_reference(4, "run-b", "project_second", "run-a", "ca1", "use-b", session=None, at=T + "09:10:00Z"),
        receipt(5, "result.produced", "run-b", "project_second", session=None, at=T + "09:20:00Z", status="succeeded", result_version="cb1"),
        use_reference(6, "run-a", "project_impl", "run-b", "cb1", "use-a", session=None, at=T + "09:30:00Z"),
        owner_timing(7, "run-a", T + "09:00:00Z", T + "10:00:00Z"),
        owner_timing(8, "run-b", b_start, T + "10:00:00Z"),
    ]


def whole_session_rows() -> list[dict[str, object]]:
    """Upstream research alone in whole session S3; an implementation in S2 uses its uv1."""
    return [
        receipt(1, "outcome.started", "run-up", "project_research", session=S3, at=T + "08:00:00Z", parent_intent_id="intent-up"),
        receipt(2, "result.produced", "run-up", "project_research", session=S3, at=T + "08:30:00Z", status="succeeded", result_version="uv1"),
        owner_timing(3, "run-up", T + "08:00:00Z", T + "08:40:00Z"),
        receipt(10, "outcome.started", "run-impl", "project_impl", session=S2, at=T + "09:00:00Z", parent_intent_id="intent-impl"),
        use_reference(11, "run-impl", "project_impl", "run-up", "uv1", "use-impl", session=S2, at=T + "09:05:00Z"),
        owner_timing(12, "run-impl", T + "09:00:00Z", T + "10:00:00Z"),
    ]


def link_states(view: dict[str, object]) -> dict[str, tuple[object, object]]:
    return {row["receiving_request_id"]: (row["state"], row["reason"]) for row in view["detail"]}  # type: ignore[index, union-attr]


class CrossProjectSeamTests(unittest.TestCase):
    """AT06 seams: cycles, the as_of cut, AT05 use and unobserved link evidence."""

    def test_a_cycle_hidden_by_the_project_filter_or_window_is_still_rejected(self) -> None:
        from tests.test_attribution_overlay import rejection_rows  # that module imports this one
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            config = at06_store(Path(first), rejection_rows(), {})
            unfiltered = link_states(at06_feedback(config)["downstream_use"])
            filtered = at06_feedback(config, {"project_id": "project_impl"})["downstream_use"]
            cycle = at06_store(Path(second), cycle_rows("2026-09-14T20:00:00Z"), {})
            narrow = at06_feedback(cycle)["downstream_use"]  # 2026-09-15 only; intent-b is anchored the day before
            wide = at06_feedback(cycle, {"start": "2026-09-14"})["downstream_use"]
        self.assertEqual(unfiltered["intent-cyc-a"], ("rejected", "cyclic_link"))
        self.assertEqual(link_states(filtered)["intent-cyc-a"], ("rejected", "cyclic_link"))
        self.assertNotIn("intent-cyc-b", link_states(filtered))  # the partner claim decides the cycle but is not reported
        self.assertEqual(link_states(wide), {"intent-a": ("rejected", "cyclic_link"), "intent-b": ("rejected", "cyclic_link")})
        self.assertEqual(link_states(narrow), {"intent-a": ("rejected", "cyclic_link")})
        self.assertEqual((narrow["totals"]["links"], narrow["totals"]["rejected_links"]), (0, 1))

    def test_a_receipt_after_the_cutoff_leaves_the_acquisition_at_that_cutoff_unchanged(self) -> None:
        sessions = {S3: [(T + "08:10:00Z", 60)], S2: [(T + "09:10:00Z", 80)]}
        later = [receipt(40, "outcome.started", "run-later", "project_second", session=S3, at=T + "13:00:00Z", parent_intent_id="intent-later")]
        cutoff = {"as_of": T + "12:00:00Z"}
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            before = at06_feedback(at06_store(Path(first), whole_session_rows(), sessions), cutoff)["downstream_use"]
            after = at06_feedback(at06_store(Path(second), whole_session_rows() + later, sessions), cutoff)["downstream_use"]
        self.assertEqual(before["acquisition"]["upstream"]["tokens"], 60)
        self.assertEqual(after["totals"], before["totals"])
        self.assertEqual(after["acquisition"]["upstream"], before["acquisition"]["upstream"])
        self.assertEqual(after["acquisition"]["receiving"], before["acquisition"]["receiving"])
        self.assertEqual(after["acquisition"]["reconciliation"]["endpoint_sessions"], before["acquisition"]["reconciliation"]["endpoint_sessions"])

    def test_observed_use_on_a_reference_belongs_to_the_link_not_to_the_receiving_result(self) -> None:
        def rows(observed_use: str | None) -> list[dict[str, object]]:
            extra = {"observed_use": observed_use} if observed_use else {}
            return research_rows() + [
                receipt(10, "outcome.started", "run-impl", "project_impl", session=S2, at=T + "09:00:00Z", parent_intent_id="intent-impl"),
                use_reference(11, "run-impl", "project_impl", "run-research", "rv1", "use-impl", session=S2, at=T + "09:05:00Z", **extra),
                receipt(12, "result.produced", "run-impl", "project_impl", session=S2, at=T + "10:30:00Z", status="succeeded", result_version="iv1"),
                owner_timing(13, "run-impl", T + "09:00:00Z", T + "11:00:00Z")]
        out = {}
        with tempfile.TemporaryDirectory() as temporary:
            for label in (None, "used", "not-used"):
                feedback = at06_feedback(at06_store(Path(temporary) / str(label), rows(label)))
                link = next(row for row in feedback["downstream_use"]["detail"] if row["receiving_request_id"] == "intent-impl")
                result = next(row for row in feedback["result_evidence"]["detail"] if row["request_id"] == "intent-impl")
                out[label] = ((link["state"], link["reason"]), result["used"]["state"], feedback["result_evidence"]["totals"]["known_used"])
        self.assertEqual(out[None], (("verified", None), "unknown", 0))
        self.assertEqual(out["used"], (("verified", None), "unknown", 0))
        self.assertEqual(out["not-used"], (("rejected", "declared_not_used"), "unknown", 0))

    def test_links_of_a_producer_that_never_emitted_references_are_unobserved_not_zero(self) -> None:
        nothing = ("links", "possible_links", "rejected_links", "link_identities", "upstream_results", "receiving_results", "attested_benefit")
        with tempfile.TemporaryDirectory() as first, tempfile.TemporaryDirectory() as second:
            legacy = at06_feedback(at06_store(Path(first), research_rows() + implementation_rows(reference=False)))["downstream_use"]
            later_day = [receipt(50, "outcome.started", "run-next", "project_impl", session=None, at="2026-09-16T08:00:00Z",
                                 parent_intent_id="intent-next"), owner_timing(51, "run-next", "2026-09-16T08:00:00Z", "2026-09-16T09:00:00Z")]
            emitting = at06_store(Path(second), research_rows() + implementation_rows() + later_day)
            zero = at06_feedback(emitting, {"start": "2026-09-16", "end": "2026-09-17"})["downstream_use"]
        self.assertEqual(legacy["coverage"]["producer_support"]["obsidian-agent"]["status"], "not_emitted")
        for name in nothing:
            self.assertIsNone(legacy["totals"][name], name)
        self.assertEqual(legacy["links_by_state"], {"verified": None, "possible": None, "rejected": None})
        self.assertEqual((legacy["enablement"]["direct"], legacy["enablement"]["attested_benefit"], legacy["enablement"]["possible"]),
                         (None, None, None))
        self.assertIsNone(legacy["benefit"]["attested"])
        gap = next(row for row in legacy["coverage"]["gaps"] if row["reason"] == "reference_fields_not_emitted")
        self.assertEqual((gap["field"], gap["owner"], gap["count"]), ("upstream_outcome_id", "obsidian-agent", legacy["eligible"]))
        # A producer that has emitted references at the cutoff, with none in this window, is an observed zero.
        self.assertEqual(zero["coverage"]["producer_support"]["obsidian-agent"]["status"], "observed")
        self.assertEqual((zero["eligible"], zero["totals"]["links"], zero["enablement"]["direct"]), (1, 0, 0))
        self.assertFalse(any(row["reason"] == "reference_fields_not_emitted" for row in zero["coverage"]["gaps"]))


# --------------------------------------------------------------------------- AT07 matched-period comparison
S3 = "33333333-3333-4333-8333-333333333333"
S4 = "44444444-4444-4444-8444-444444444444"
AT07_BEFORE = "2026-09-13T"
AT07_SESSIONS = {S3: [(AT07_BEFORE + "08:10:00Z", 90), (AT07_BEFORE + "08:50:00Z", 30)], S4: [(T + "07:10:00Z", 70)]}
AT07_COMPARISON = {"version": 1, "change_at": "2026-09-14T12:00:00Z", "changed_dimension": "workflow_definition",
                   "before": "def-old", "after": "def-new", "dates": 1, "horizon_hours": 12}


def at07_rows() -> list[dict[str, object]]:
    """One request before the change (a failed first attempt and a verified retry sharing one session) and one after it."""
    started = {"workflow_kind": "implementation", "actor_origin": "agent"}
    return [
        receipt(30, "outcome.started", "run-before", "project_impl", session=S3, at=AT07_BEFORE + "08:00:00Z", parent_intent_id="intent-before",
                attempt_id="att-1", workflow_identity="def-old", **started),
        owner_timing(31, "run-before", AT07_BEFORE + "08:00:00Z", AT07_BEFORE + "08:30:00Z", "failed"),
        receipt(32, "outcome.started", "run-before-retry", "project_impl", session=S3, at=AT07_BEFORE + "08:40:00Z",
                parent_intent_id="intent-before", attempt_id="att-2", workflow_identity="def-old", **started),
        owner_timing(33, "run-before-retry", AT07_BEFORE + "08:40:00Z", AT07_BEFORE + "09:30:00Z"),
        receipt(34, "outcome.started", "run-after", "project_impl", session=S4, at=T + "07:00:00Z", parent_intent_id="intent-after",
                attempt_id="att-1", workflow_identity="def-new", **started),
        owner_timing(35, "run-after", T + "07:00:00Z", T + "07:45:00Z"),
    ]


class MatchedTokenPoolTests(unittest.TestCase):
    """AT07: the token pool of a matched comparison through real collection, whole sessions and the restricted receipt path."""

    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.config = at06_store(Path(self.temporary.name), at07_rows(), sessions=AT07_SESSIONS)

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def test_a_failed_attempt_and_its_retry_share_one_session_counted_once_with_classes(self) -> None:
        view = at06_feedback(self.config, {"comparison": AT07_COMPARISON})["matched_comparison"]
        self.assertEqual(view["counts"]["before"]["matched"], 1)  # two attempts, one request
        self.assertEqual(view["status"], "descriptive")
        pools = view["tokens"]["matched"]
        before, after = pools["before"], pools["after"]
        self.assertEqual((before["outcomes"], before["tokens"], before["status"]), (2, 120, "exact"))
        self.assertEqual((after["outcomes"], after["tokens"]), (1, 70))
        self.assertEqual((before["tokens_per_verified_result"], after["tokens_per_verified_result"]), (120.0, 70.0))
        self.assertEqual(pools["delta_tokens_per_verified_result"], -50.0)
        # Classes of the whole collected session: two messages of (tokens - 10) input and 10 output.
        classes = before["classes"][0]
        self.assertEqual(classes["vendor"], "anthropic")
        self.assertEqual(classes["whole_session_classes"]["input_tokens"], 100)
        self.assertEqual(classes["whole_session_classes"]["output_tokens"], 20)
        self.assertEqual(classes["tokens_without_classes"], 0)
        self.assertEqual(before["coverage"]["outcomes_with_bound_usage"], 2)
        self.assertIsNotNone(before["api_equivalent_cost_usd"])
        self.assertEqual(view["tokens"]["claim"], "descriptive")  # one request a side is never a saving
        self.assertEqual(view["claims"], {"causal": False, "savings": False})
        # The failed first attempt stays failed; the request is verified by its retry.
        self.assertEqual(view["metrics"]["verified_results"]["matched"]["before"], {"numerator": 1, "denominator": 1, "value": 1.0})
        self.assertEqual(view["elapsed"]["matched"]["time_to_result"]["before"]["median"], 90 * 60.0)

    def test_the_comparison_leaves_accounting_and_lifetime_totals_unchanged(self) -> None:
        plain = consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {"feedback": dict(AT06_FEEDBACK)}, now=NOW)
        compared = consumer.consumer_view(PROJECT_ROOT, state_of(self.config), {"feedback": {**AT06_FEEDBACK, "comparison": AT07_COMPARISON}},
                                          now=NOW)
        for key in ("accounting", "oa_attribution", "projects", "period", "economics", "quality"):
            self.assertEqual(compared[key], plain[key], key)
        for key in ("request_lineage", "workflow_comparison", "involvement", "result_evidence", "downstream_use"):
            self.assertEqual(compared["feedback"][key], plain["feedback"][key], key)
        self.assertEqual(plain["feedback"]["matched_comparison"]["status"], "not_requested")


if __name__ == "__main__":
    unittest.main()
