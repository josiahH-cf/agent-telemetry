#!/usr/bin/env python3
"""Single-source metric catalog and bounded dashboard-envelope builder.

The complete observatory remains in ``data/telemetry.json`` and the public
machine tier.  This module deliberately emits only fixed-cardinality browser
data: four exact windows, capped rankings, and capped trend buckets.
"""

from __future__ import annotations

import datetime as dt
import json
import math
import re
import statistics
from collections import defaultdict
from typing import Any, Iterable

import cadence
import economics


CATALOG_SCHEMA_VERSION = 1
PAGE_SCHEMA_VERSION = 1
PAGE_TARGET_BYTES = 500_000
PAGE_HARD_LIMIT_BYTES = 1_000_000
TOP_N = 6
MAX_TREND_POINTS = 48
MAX_CAPACITY_WINDOWS_PER_PROVIDER = 2
ATTENTION_MODES = ("plan", "guide", "review", "rework", "direct")
EVIDENCE_CLASSES = frozenset({"observed", "derived", "self-reported", "scenario"})
WINDOW_DAYS = (7, 30, 90)
PRIOR_DELTA_METRICS = {
    "window_tokens",
    "window_cost_usd",
    "window_session_days",
    "window_active_days",
    "window_project_identities",
    "window_ad_hoc_tokens",
    "window_remote_tokens",
    "accepted_features",
    "acceptance_efficiency",
    "mean_cost_per_accepted",
    "median_round_minutes",
    "window_rounds",
    "window_accepted_rounds",
    "window_findings",
    "window_loop_cost_usd",
}


def _public_project_key(value: Any) -> str:
    """Preserve the existing machine-tier project join-key contract."""
    return value if isinstance(value, str) and value else ""


def _metric(
    metric_id: str,
    label: str,
    definition: str,
    derivation: str,
    sources: list[str],
    caveats: str,
    unit: str,
    surface: str = "page",
    evidence_class: str | None = None,
) -> dict[str, Any]:
    if evidence_class is not None and evidence_class not in EVIDENCE_CLASSES:
        raise ValueError(f"unsupported_evidence_class:{evidence_class}")
    if metric_id in PRIOR_DELTA_METRICS:
        caveats += " The prior delta is unavailable for all-time or when a complete preceding equal-length window falls before that metric's observed source coverage."
        caveats += " A window ending on the open collection date compares that partial UTC day with a complete preceding day, so the delta is biased low until the date closes."
    row = {
        "schema_version": CATALOG_SCHEMA_VERSION,
        "metric_id": metric_id,
        "display_label": label,
        "definition": definition,
        "derivation": derivation,
        "sources": sources,
        "caveats": caveats,
        "unit": unit,
        "surface": surface,
    }
    if evidence_class is not None:
        row["evidence_class"] = evidence_class
    return row


def _timing_metric(metric_id: str, label: str, definition: str, derivation: str,
                   sources: list[str], caveats: str) -> dict[str, Any]:
    return _metric(
        metric_id, label, definition,
        derivation + " Count complete samples by terminal UTC date (last observed record for session spans). "
        "Anchor excluded samples at the latest known terminal boundary, otherwise the latest start. "
        "Report the arithmetic mean and midpoint median in seconds, with complete, incomplete and invalid counts.",
        sources, caveats, "seconds", "page", "derived",
    )


CATALOG: tuple[dict[str, Any], ...] = (
    _timing_metric("timing_resolution", "Verified task resolution",
        "Wall time from the task owner's attributable request to its verified resolution.",
        "Use one task-owner envelope per producer and task across retries. Take verified end minus request.",
        ["outcome-receipts-v1 timing.interval"], "Generic outcome spans and claims of completion supply neither boundary."),
    _timing_metric("timing_task_failure", "Task failure or stop",
        "Wall time from the attributable request to a terminal failure or stop.",
        "Subtract the request from the owner-declared failed or stopped end for that task.",
        ["outcome-receipts-v1 timing.interval"], "Excluded from verified resolution."),
    _timing_metric("timing_session", "Observed coding-session span",
        "Elapsed time from the first to last supported transcript record of one native session.",
        "Union mirror and resume bounds by provider and session; subtract the earliest instant from the latest.",
        ["signal_sessions"], "Gaps between records remain in the span. A single observed instant defines a zero span. Pruned or unscanned transcripts may leave gaps in coverage."),
    _timing_metric("timing_runner", "Successful runner attempt",
        "Wall time from admission to the successful terminal state of one runner attempt.",
        "Deduplicate by producer, task and attempt; subtract admission from terminal timestamp.",
        ["outcome-receipts-v1 timing.interval", "private outcome_events"], "OA also covers single-attempt implementations at their checked delivery boundary. Retries require explicit timing for each attempt."),
    _timing_metric("timing_runner_failure", "Runner failure or stop",
        "Wall time from admission to a failed or stopped runner terminal state.",
        "Subtract admission from the failed or stopped terminal timestamp for the same attempt.",
        ["outcome-receipts-v1 timing.interval", "private outcome_events"], "Includes single-attempt OA stops. Excluded from successful runner durations."),
    _timing_metric("timing_queue", "Runner queue",
        "Wall time from explicit queue entry to the same attempt's admission.",
        "Subtract the queue entry from the queue exit, which must equal the admitted start.",
        ["outcome-receipts-v1 timing.interval"], "Queue coverage begins with supported runner receipts."),
    _timing_metric("timing_wait", "Runner wait",
        "Wall time covered by the recorded wait intervals of one runner attempt.",
        "Take the union of wait intervals inside the admitted-to-terminal envelope for the attempt.",
        ["outcome-receipts-v1 timing.interval"], "Missing intervals leave wait unobserved. Categories can overlap one another."),
    _timing_metric("timing_active", "Runner active execution",
        "Wall time covered by the recorded active intervals of one runner attempt.",
        "Take the union of active intervals inside the admitted-to-terminal envelope for the attempt.",
        ["outcome-receipts-v1 timing.interval"], "Concurrent child intervals count once. This measures runner execution."),
    _timing_metric("timing_idle", "Runner idle",
        "Wall time covered by recorded idle intervals of one runner attempt.",
        "Take the union of explicit idle intervals inside the admitted-to-terminal envelope.",
        ["outcome-receipts-v1 timing.interval"], "Gaps between transcript records and unclassified residual time remain unknown."),
    _timing_metric("timing_context", "Context operation",
        "Elapsed time of an explicitly timed context operation.",
        "Subtract the operation's recorded start from its end once per producer, task and operation.",
        ["outcome-receipts-v1 timing.interval"], "Compaction markers and context-read receipts alone provide no elapsed interval."),
    _timing_metric("timing_codex_turn", "Completed Codex turn",
        "Elapsed execution of one Codex turn with explicit start and terminal events.",
        "Use the recorded task_started and task_complete boundaries by stable native turn ID across mirrors.",
        ["Codex rollout task_started and task_complete"], "May include tool time and provider wait. Call-level active model time is unavailable."),
    _timing_metric("timing_codex_aborted", "Aborted Codex turn",
        "Elapsed execution of one aborted Codex turn with explicit start and terminal events.",
        "Use the recorded task_started and turn_aborted boundaries for the same stable native turn ID.",
        ["Codex rollout task_started and turn_aborted"], "Excluded from completed Codex turn durations."),
    _metric('economics_attention_hours', 'Recorded operator attention',
        'Explicit completed operator timer attention in the economics report closed UTC period.',
        'SUM attention_days.attention_seconds / 3600 in the displayed latest closed 7/30/90-day or all-history period; null without timer rows. The five mode totals use the same dates.',
        ['attention_days'], 'Unrecorded attention remains unknown. Closed-date economics periods differ from the existing inclusive-current-day activity selector bounds, and are printed beside the report.', 'hours', 'page', 'observed'),
    _metric('economics_api_equivalent_usd', 'API-equivalent investment',
        'Exact-model API-list-price-equivalent dollars in the economics report closed UTC period.',
        'SUM days.api_equivalent_cost_usd by displayed closed UTC dates. All observed ordinary attempts, repair and unattributed provider activity stay included; shared native sessions enter once. Unpriced tokens are separate. The Shared/Unassigned detail is the part of the same total in ad-hoc or remote buckets or outside a registered project.',
        ['days', 'prices.json'], 'This is not actual spending, a subscription bill or an estimate of cash savings. Native-session costs on outcomes overlap these investment totals and must never be added to them. Its closed dates differ from the inclusive-current-day activity window above it.', 'API-equivalent USD', 'page', 'derived'),
    _metric('economics_investment_results', 'Investment and recorded results',
        'Recorded human attention and exact API-equivalent investment beside successor outcomes and code-change evidence, by registered project.',
        'Use latest closed inclusive UTC 7/30/90-day windows (all retained closed dates for all-time); join attention by projects.project_code and usage by projects.project_id. Outcome project association is exact for an explicit registered mapping or full receipt revision matched to configured Git metadata, correlated for one observed native-session project, shared for conflicting projects, otherwise unattributed. Count each outcome once. Aggregate code_changes once by change_id. Rank six projects by API-equivalent cost then stable code; exact other and Shared/Unassigned keep all totals visible.',
        ['attention_days', 'days', 'projects', 'outcomes', 'code_changes'],
        'Attention completeness depends on timer use. Active results select by performance.date, independently of review. Compatibility result counts select by last_at. Loop history is a separate frozen cohort. Project prose and goals stay private.', 'mixed explicit units', 'page', 'derived'),
    _metric('economics_delivered', 'Delivered outcomes',
        'Distinct successor outcomes with a recorded satisfied disposition in the selected last-receipt cohort.',
        'COUNT unique outcomes with delivered=true WHERE last_at UTC date is in the reporting period; delivered is any satisfied disposition. Null before receipt coverage or when the adapter has never observed outcomes.',
        ['outcomes'], 'Producer-recorded delivery is not proof of acceptance, correctness or goal attainment; active or reopened outcomes can retain earlier delivery evidence.', 'outcomes', 'machine-only', 'derived'),
    _metric('economics_accepted', 'Delivered and human accepted',
        'Delivered outcomes whose latest explicit review is accepted on a human basis.',
        'COUNT delivered=true AND review_verdict=accepted AND acceptance_basis=human. Display reviewed and delivered_unreviewed denominators separately; latest explicit verdict owns review classification.',
        ['outcomes'], 'Missing reviews are unknown, never rejection or acceptance. Human acceptance is explicit evidence, not a universal quality judgment.', 'outcomes', 'machine-only', 'derived'),
    _metric('economics_verified', 'Delivered with passing checks',
        'Delivered outcomes with passing checks and no recorded failed checks in their retained receipt cohort.',
        'COUNT delivered=true AND checks_passed>0 AND checks_failed=0; display outcomes with verification_observed and all pass/fail receipt counts beside it. A check.result passes with status passed, ok, green or succeeded and fails with failed or red; pending, not-required and other statuses are neither.',
        ['outcomes'], 'Checks are producer observations, not a complete test suite. Earlier failed checks remain visible; a repaired outcome may therefore be delivered without entering this conservative passing-check cohort.', 'outcomes', 'machine-only', 'derived'),
    _metric('outcome_verified_delivery', 'Verified delivery',
        'Count a verified resolution on a complete exact task interval or an OA implementation verified at its own delivery boundary.',
        'COUNT outcomes.performance.status in (delivered, repaired) by performance.date within the inclusive window. Use an explicit timing task for that producer and outcome. Otherwise require one OA attempt with an exact successful result, matching successful check, matching publication if recorded, and satisfied terminal. Use the terminal UTC date.',
        ['outcomes', 'execution_timing', 'timing.interval', 'private outcome_events'], 'A disposition or check alone is insufficient. Local verification can count without publication or installation. Human acceptance and personal benefit require their own evidence.', 'outcomes', 'page', 'derived'),
    _metric('outcome_incomplete', 'Incomplete outcomes',
        'Outcomes with an incomplete linked owner task, a stopped task or a stopped single-attempt OA implementation.',
        'COUNT outcomes.performance.status=incomplete by performance.date. Use the linked task end when available, else its start.',
        ['outcomes', 'execution_timing'], 'A stopped task remains evidence of work that did not reach verified resolution.', 'outcomes', 'page', 'derived'),
    _metric('outcome_failed', 'Failed outcomes',
        'Outcomes whose owner declared failure on a complete exact task interval.',
        'COUNT outcomes.performance.status=failed by task end UTC date. Generic check failures and failed runner attempts alone do not establish a failed task.',
        ['outcomes', 'execution_timing'], 'A prior failed task remains in the count when a separately verified repair references it.', 'outcomes', 'page', 'derived'),
    _metric('outcome_repaired', 'Verified repairs',
        'Verified deliveries with an exact repair reference to an earlier owner-declared failed outcome.',
        'COUNT outcomes.performance.status=repaired by task end UTC date. Require an exact repair_of reference under the same producer to a valid failed task ending at or before the repair task starts.',
        ['outcomes', 'execution_timing', 'private outcome_events'], 'Repairs are included in verified delivery. Unconfirmed repair references stay visible as gaps.', 'outcomes', 'page', 'derived'),
    _metric('outcome_unknown', 'Unknown outcomes',
        'Outcomes whose owner delivery link or boundary is missing, conflicting or invalid.',
        'COUNT outcomes.performance.status=unknown by the last non-review receipt UTC date. Report missing links, conflicting joins or boundaries, and reversed clocks as distinct gaps.',
        ['outcomes', 'execution_timing'], 'Missing owner evidence stays unknown even if a review or generic check exists.', 'outcomes', 'page', 'derived'),
    _metric('outcome_attempts', 'Observed attempts',
        'Distinct linked runner attempts with a valid admission boundary.',
        'SUM known outcomes.performance.attempts over the selected outcome dates. Count failed attempts separately from valid failed run intervals. Show outcome coverage for both measures; no qualifying evidence yields null.',
        ['outcomes', 'execution_timing'], 'Count explicit runner receipts or the single bound attempt of a qualifying OA implementation. Partial runner capture can leave the attempt or failure total incomplete.', 'attempts', 'page', 'derived'),
    _metric('economics_code_changes', 'Recorded code changes',
        'First-parent revisions and numeric change metadata from explicitly configured read-only Git sources.',
        'COUNT unique code_changes.change_id in UTC at window; SUM known files_changed, insertions and deletions separately. Public identity hashes stable project code and native revision. Merge shortstats without evidence remain null. Sources backfill at most their configured bounded batch each collection; MANIFEST source_coverage identifies partial, missing, disabled or retained sources independently of observed row-date coverage. When a source history no longer contains its cursor, that collection reports partial code_history_rewritten and resumes from the common ancestor, or restarts the bounded backfill when none exists; source_coverage.rewrites_resumed counts those resumptions.',
        ['code_changes'], 'No code, filename, author or message is collected. Text line counts exclude binary content. Commits and lines are change metadata, never productivity, code quality or delivered outcomes. Recorded revisions are never erased, so after a rewrite or branch switch a replaced revision stays counted beside its replacement.', 'revisions and text lines', 'page', 'observed'),
    _metric('economics_project_association', 'Outcomes with project association',
        'Recorded successor outcomes with a registered project in the closed outcome reporting period.',
        'For the page, COUNT outcomes.performance.project_attribution exact or correlated by performance.date. Compatibility attribution uses project_attribution and last_at. Exact uses an explicit mapping or matched full revision; correlated uses one observed native-session project. Shared and unattributed outcomes stay in Shared/Unassigned.',
        ['outcomes'], 'Association is not usage attribution and does not split shared dollars. Missing association means the project is not established, not that the outcome belongs to no project. A producer canonical Project is not a Telemetry project unless explicitly linked.', 'outcomes', 'page', 'derived'),
    _metric('economics_effort_results', 'Attempts, repair and verification evidence',
        'Recorded attempts, repairs, interventions, checks and receipt spans beside the same last-receipt outcome cohort.',
        'Per outcome count distinct explicit attempt_id values, otherwise distinct session.bound event identities, otherwise zero only for complete refinement capture and null when unobserved. Repairs and human interventions use existing distinct reference/feedback unions, zero only where refinement measurement_since supports observation. Sum known values and show measured/complete outcome denominators. Sum recorded check.result pass/fail counts; receipt elapsed is last_at-first_at and closed waiting_seconds is the union of closed wait intervals. Sum per-outcome spans without calling them wall-clock duration.',
        ['outcomes', 'private outcome_events'], 'Partial attempt/reference capture is a lower bound; absent evidence is unknown. Spans can overlap across outcomes. Checks, interventions and repair counts do not score quality, difficulty or human effort. Public outcome rows and the consumer carry these fields; the bounded page omits them.', 'counts and summed receipt seconds', 'machine-only', 'derived'),
    _metric('economics_period_change', 'Change across comparable periods',
        'Signed differences between the latest closed UTC reporting window and the immediately preceding equal-length window.',
        'For each investment/result field subtract previous from current only when both are observed and both windows lie within that evidence family coverage; values require healthy capture. When those dates are covered but capture is partial, separately labelled observed_values show the difference in retained observations and values remains null. All-time has no previous period. Goals and context never modify measured values.',
        ['attention_days', 'days', 'outcomes', 'code_changes'], 'Comparable dates do not ensure equal work scope, complete timer use or unchanged source capture. Mixed outcomes and incomplete refinement capture remain descriptive and explicitly qualified.', 'same unit as compared field', 'page', 'derived'),
    _metric('economics_actual_cash', 'Recorded actual cash spending',
        'Explicit USD cash entries, independently recorded from API-equivalent pricing and subscription rate estimates.',
        'SUM latest immutable cash-entry revisions whose booked UTC date lies inside the period. Deduplicate by operator-supplied entry_id; a recorded zero is zero, no entry is null. Project allocations require an explicit registered project code; unassigned entries remain separate.',
        ['private economics ledger'], 'Entry coverage is not a complete invoice ledger. Cash entries may include subscription payments; never add subscription estimates to them. Private by default; public aggregation needs explicit configuration.', 'actual USD', 'machine-only', 'self-reported'),
    _metric('economics_subscription_estimate', 'Configured subscription estimate',
        'Calendar-day allocation of explicitly dated configured monthly subscriptions, separate from recorded payments.',
        'For each vendor and UTC date covered by exactly one subscriptions.local.json periods row, monthly_usd / calendar days in that month. Sum covered dates; expose covered vendor-days and missing vendor-days. Undated monthly_usd is a current rate only and supplies no historical estimate.',
        ['subscriptions.local.json'], 'A configured rate is not a billed payment. No project allocation or cash saving is inferred; legacy subscription_amortization keeps its existing meaning.', 'estimated USD', 'page', 'self-reported'),
    _metric('economics_project_context', 'Dated project context',
        'Operator-supplied goals, status and context with effective dates, recorded dates and provenance, kept restricted.',
        'Select latest effective context per registered project with effective_at<=period end and recorded_at<=report as_of. Evaluate only an explicitly named goal metric and target; retain version identity. Immutable daily local report archives preserve the first generated closed-date report; later context cannot replace it.',
        ['private economics ledger', 'private economics report archive'], 'Context is interpretation, never a measurement adjustment. No default hourly value, opportunity cost, counterfactual or worth judgment is inferred.', 'context revision', 'machine-only', 'self-reported'),
    _metric('phase_forecast_tokens', 'Selected phase token forecast',
        'Prospective provider tokens for the selected phase; implementation covers the whole milestone, features, verification and ordinary repair.',
        'Recompute the median of qualified completed phase unions with the same phase, scope kind, provider/account choices, exact requested model/effort, workflow and optional feature count. Prefer a project cohort with at least three samples, otherwise disclose a cross-project cohort. Each observation revision and attributed usage unit enters once. Earlier research/planning is excluded. Bounds are the empirical minimum and maximum with at least two samples, never a confidence interval.',
        ['private forecast_events', 'sessions', 'private outcome_events'],
        'No matching sample means unavailable, not zero. Scope completeness is producer-declared; missing, partial, changed or overlapping evidence cannot calibrate. Unknown choices remain broad. Later observations refit future medians, never admitted predictions.', 'tokens', 'machine-only', 'derived'),
    _metric('phase_forecast_api_equivalent_usd', 'Selected phase API-equivalent forecast',
        'Prospective API-list-price-equivalent dollars, separate from subscription allowance and invoices.',
        'Use the phase token forecast cohort and take the median of API-equivalent cost only for unions consisting entirely of exact whole sessions with zero unpriced tokens. Keep unpriced token forecasts separately. Never split dollars by token share or use subscription prices.',
        ['private forecast_events', 'sessions', 'prices.json'],
        'Historical exact-model prices are the basis; this is not a new invoice or a reprice of history. Shared portions and unpriced samples have no full-dollar estimate.', 'API-equivalent USD', 'machine-only', 'derived'),
    _metric('phase_forecast_unpriced_tokens', 'Selected phase unpriced token forecast',
        'Observed unpriced token volume in comparable completed phase unions.',
        'Median unpriced_tokens over the phase forecast cohort where whole-session pricing coverage is observed. No price is inferred for an unknown exact model.',
        ['private forecast_events', 'sessions'], 'Separate from dollars; unknown portion pricing remains unavailable.', 'tokens', 'machine-only', 'derived'),
    _metric('phase_forecast_allowance', 'Selected phase full-window allowance estimate',
        'Estimated increase in provider-reported used percentage on one explicitly identified account window, on its full 0–100 allowance scale.',
        'Median nonnegative after-minus-before used percentage for qualified completed phase unions, using retained provider capacity observation IDs for the same vendor, account, environment, window and non-null reset. Require bracketing observations within two hours, no reset crossing, explicit isolated-account coverage and no observed competing account usage. Match the requested current window and require current capacity. Never convert tokens or dollars into quota.',
        ['private forecast_events', 'private forecast_capacity', 'source_identities', 'usage_observations'],
        'Account-wide movement is an inferential allowance sample, never exact run consumption. Assumes comparable work fits in the reported reset window; unseen concurrency may remain. Unknown identity, concurrency, missing captures or resets make the allowance estimate unavailable.', 'percentage points of full allowance window', 'machine-only', 'derived'),
    _metric('phase_forecast_error', 'Admitted phase forecast error',
        'Signed and absolute differences between an immutable admitted forecast and qualified later consumption in the same units.',
        'For the same scope/revision and execution choices, signed_error = attributed actual - admitted estimate; absolute_error = abs(signed_error). Recompute mean absolute error and mean signed error over qualified comparisons, one current observation revision per admitted forecast. Allowance comparisons remain estimated. Exclude changed, unfinished, conflicting, overlapping or incompletely observed phases.',
        ['private forecast_events', 'sessions', 'private outcome_events', 'private forecast_capacity'],
        'Revision corrections change comparison provenance, never the admitted prediction. Fewer errors or more samples alone do not prove accuracy improved.', 'tokens, API-equivalent USD, percentage points of full allowance window', 'machine-only', 'derived'),
    _metric('successor_human_acceptance', 'Recorded human acceptance',
        'Delivered successor outcomes whose latest explicit review verdict is accepted.',
        'Group outcome_events by outcome identity; choose the latest review.recorded by timestamp and ledger sequence; count only verdict=accepted and acceptance_basis=human.',
        ['outcomes', 'private outcome_events'], 'Delivery and historical reviewed-without-verdict records are not acceptance. This does not infer quality.', 'outcomes', 'machine-only', 'observed'),
    _metric('successor_effort_and_repairs', 'Outcome effort and repairs',
        'Usage attribution, recorded repairs, interventions, elapsed time and closed waiting intervals for comparable task and workflow classes.',
        'Group private consumer outcome rows by outcome_kind and workflow identity. Sum exact exclusively linked native-session cost once; shared or missing attribution remains null. Count distinct repair references, feedback references, command identities and tool-call digests; elapsed is first-to-last receipt; waiting is the union of closed recorded wait intervals.',
        ['sessions', 'private outcome_events'], 'API-equivalent dollars are not an invoice. No score proves value or model superiority. Missing observations remain null and coverage accompanies totals. human_interventions counts intervention commands of any recorded origin; it is not authenticated human intent (see authenticated_human_intents).', 'counts, seconds, API-equivalent USD', 'machine-only', 'derived'),
    _metric('authenticated_human_intents', 'Authenticated human intents',
        'Distinct genuine human parent intents behind recorded intervention commands, separated from coordinator, watcher, agent and unknown origins.',
        'Group human.intervention receipts by command_id (event_id when absent) so retries and replays count once; a command whose receipts disagree on actor_origin is unknown. Count distinct parent_intent_id values (the command when absent) among commands whose producer-declared actor_origin is human-authenticated, across every outcome in scope, so one intent fanned out to automated admission, Stop, Resume or retries counts once. Report command counts by origin beside it. Null when no receipt in scope carries actor_origin.',
        ['private outcome_events'], 'Only the producer can authenticate a human action; Telemetry never infers it from a command name, client or non-watcher origin. Unknown origin is not zero human involvement and an intent count is not attention, effort or value.', 'intents, commands', 'machine-only', 'derived'),
    _metric('feature_attempt_history', 'Feature attempt history',
        'Prior attempts, settings changes, failures, repairs, interventions, results and once-only consumption for requested features or milestones.',
        'Select outcomes by producer feature_id and milestone_outcome_id lineage. Group a feature\'s receipts by explicit attempt_id (rows without one form an unidentified attempt), ordered by first receipt. Settings are model, effort, workflow, policy revision and scope revision; consecutive identified attempts report changed settings and are like-for-like only when none changed. A native session owned only by one feature is that feature\'s; one owned by several features or the milestone orchestration is shared_across_features; one also owned outside the milestone is shared_outside_milestone with dollars unsplit. Milestone tokens are feature_exclusive plus shared_across_features.',
        ['private outcome_events', 'sessions'], 'Delivered disposition, passing checks and machine review are not human acceptance. Lineage is restricted and never published. Receipts ingested before lineage support are backfilled once from the same receipt files.', 'attempts, counts, tokens, API-equivalent USD', 'machine-only', 'derived'),
    # AT01 feedback baseline (consumer scope ``feedback`` version 1). Restricted consumer read; no page or public dataset.
    _metric('feedback_first_seen_outcomes', 'First-seen outcomes in a local-date window',
        'Outcomes whose earliest receipt falls in a stated local-date window, partitioned by delivery evidence, missing reason and project attribution.',
        'Version 1. Keep receipts timed at or before as_of. For each outcome take the earliest such receipt of any kind; count it when that instant is in [start local midnight, end local midnight) of the request time zone (default the 28 complete America/Chicago dates before the read date). Apply known OA Project and workflow filters, counting each excluded outcome once by reason. Partition the eligible set exactly once each: performance status (delivered, repaired, failed, incomplete, unknown, not_classified) from owner timing or exact OA Run proof at as_of; observed = delivered + repaired + failed + incomplete; missing = unknown + not_classified by reason; project attribution exact, correlated, shared, unattributed or not_classified. Counts use the full eligible set before the bounded detail list, which orders by first receipt descending then outcome id. population_digest is SHA-256 of the sorted outcome ids joined by newlines.',
        ['private outcome_events', 'execution_timing_receipts', 'runs', 'receipt_roots'],
        'A missing delivery link is unknown, never a failure or delivery. First receipt may follow the producer creation, so this population cannot measure source loss by subtraction. Zero is reported only when a receipt source was collected; otherwise the count is null. Receipts arriving after an earlier read but timed before as_of join a later read at the same as_of.', 'outcomes', 'machine-only', 'derived'),
    _metric('feedback_supported_starts', 'Ingested outcome starts in a local-date window',
        'Outcomes whose earliest ingested outcome.started receipt falls in the window, with the same partitions and the OA join gap.',
        'Version 1. Same cutoff, bounds, filters and partitions as feedback_first_seen_outcomes, anchored on the earliest outcome.started receipt at or before as_of. start_receipts counts the start receipts behind them; first_seen_before_start and first_seen_before_window show where the anchors differ. starts_without_delivery_link counts ingested starts whose owner delivery link is absent at as_of.',
        ['private outcome_events', 'execution_timing_receipts', 'receipt_roots'],
        'These are ingested starts. Producer creations and emitter loss are unavailable because outcome-receipts-v1 carries no creation count; they are stated only when producer evidence exists. Rejected receipt lines are a collection gap, reported per root and not windowed.', 'outcomes', 'machine-only', 'derived'),
    _metric('feedback_linked_original_requests', 'Linked original requests in a local-date window',
        'Original requests anchored in the window, exactly the request_lineage population, and the outcomes that belong to them.',
        'Version 2. Use request_lineage version 2 with the same as_of, bounds, filters, identities and requests_digest. Resolve each request within its producer from the start intent or explicit parent and repair links. Child and correction intents do not add to the request count. Count each request whose earliest member receipt by as_of falls in the window and whose members include at least one outcome that passes the filters. Count exclusions by reason. linked_outcomes counts distinct in-filter members of counted requests. first_seen_without_request_link counts eligible first-seen outcomes that resolve to no request.',
        ['private outcome_events'],
        'Unlinked outcomes do not create requests. Restated 2026-12-17 (retired_manual_input): review, benefit, timer-binding and authenticated manual-origin fields read null. The interaction section reports passive involvement and interventions_by_origin reports operator commands by sender. The revised metric version changes the feedback comparison key.', 'requests, outcomes', 'machine-only', 'derived'),
    _metric('feedback_baseline_coverage', 'Feedback baseline coverage and status',
        'Generation, freshness, per-source receipt coverage, boundaries and the comparison key that qualify the feedback populations.',
        'Version 1. Generation is the newest successful run; stale after 2 hours; a newer failed run, or a newer unfinished run older than 2 hours, is interrupted. Each receipt root is complete when its last successful scan is at or after the earlier of the window end and as_of, partial when earlier or the root is now absent, and missing when never collected. Status precedence: unavailable, stale, interrupted, provisional (open window or partial coverage), current. comparison_key is fb1- plus SHA-256 of the canonical JSON of contract, version, metric versions, time zone, local dates, UTC bounds, as_of and filters; it omits generation and detail limit.',
        ['runs', 'receipt_roots'],
        'Coverage describes collection, not producer completeness. The cutoff is by receipt event time; the store cannot reconstruct what an earlier generation had ingested.', 'status, timestamps, counts', 'machine-only', 'observed'),
    # AT03 workflow comparison (consumer scope ``feedback`` version 1, block workflow_comparison). Restricted; no page or public dataset.
    _metric('feedback_workflow_comparison', 'Requests by workflow, system and client',
        'Eligible original requests partitioned separately by workflow family, originating system, environment, provider, client, requested and observed model and effort, host, execution environment, channel, folder project, OA Project and attribution state, each with its unknown reasons.',
        'Version 1. Use the request_lineage population (same as_of, bounds, filters and request ids), so retries, delegated agents and repairs never add a request. For each request: workflow_family maps the producer workflow_kind on its root outcomes through workflow family mapping version 1 (research, implementation, writing, planning, administration, other_known; a missing, invalid or unmapped kind is unknown with that reason); requested model and effort come from the root outcome.started receipts; observed model, effort and client come from the provider transcripts of the bound native sessions at or before as_of (turns that started by then; session-level values only for a session last observed by then, else not_reconstructable_at_cutoff); execution environment is the bound sessions\' working-directory rule; channel is only explicit receipt channel evidence; folder project, OA Project overlay (explicit economics links only) and attribution state stay separate. More than one distinct value is multiple and is never resolved by preference. Every dimension sums to requests. groups cross workflow_family, originating_system, provider, client, execution_environment and channel, ordered by requests then key and bounded by detail_limit.',
        ['private outcome_events', 'sessions', 'signal_sessions', 'signal_turns', 'economics project links'],
        'A workflow family is the producer\'s declared kind, not an inference from prose, folder or model. Voice, dictation, text, mobile and handoff need explicit evidence; host, client platform and model never imply a channel. workflow_identity stays the definition id and is never a family. Unknown is not zero, and a comparison across groups is descriptive, not causal.', 'requests', 'machine-only', 'derived'),
    # AT04 human involvement (consumer scope ``feedback`` version 1, ``involvement``). Restricted consumer read; no page or public dataset.
    _metric('feedback_human_interventions', 'Attributable human interventions per request',
        'Interventions per eligible AT02 request, by explicit category, with a separate unknown-reason count, numerator, denominator and deduplication basis.',
        'Version 1. Use the AT02 requests whose anchor is in the feedback window and pass its filters. Commands are distinct (producer, command_id, else event_id); a command seen with two actor_origin values is unknown. One intervention is one distinct (producer, parent_intent_id) of a human-authenticated command within the request, excluding the request\'s own intent; coordinator, watcher and agent commands sharing that intent add nothing. An intent named in two requests counts for neither (interventions_in_multiple_requests). Its category is the single intervention_category (correction, repeated-explanation, manual-transfer, intervention, stop, resume) on its authenticated commands; none is no_category, the literal unknown is declared_unknown, two values are conflicting_category. A request is measured when any of its receipts carries actor_origin; numerator sums interventions over measured requests, denominator counts them, and per_measured_request divides them when the denominator is positive.',
        ['private outcome_events'],
        'A turn, repair, pause, wait or negative verdict never names a category, and a category on a non-authenticated command names nothing. Zero is an observed zero only for a measured request; without actor_origin evidence the request is unknown. No category is inferred from prose, client or channel.', 'interventions, requests, commands', 'machine-only', 'derived'),
    _metric('feedback_confirmed_request_attention', 'Confirmed operator attention per request',
        'Stopped operator timer intervals attested to an exact request, their coverage, named rejections and the unbound project-only remainder.',
        'Version 1. Read the restricted timer ledger with its own parser (completed, non-cancelled, non-overlapping, valid intervals). A receipt of a request naming stopped_interval_id is accepted only when its actor_origin is human-authenticated or coordinator, its parent_intent_id is the request\'s intent or one of its authenticated intervention intents, the interval is a valid stopped ledger interval (not the active timer), it ended at or before as_of and the attesting receipt, and no other request names it. Each request sums its distinct accepted intervals once; repeated attestations are counted separately. Rejections are untrusted_reference, no_request_reference, unmatched_request_reference, ledger_unavailable, open, cancelled, overlapping, invalid_interval, unmatched, not_contained, ambiguous and no_request. project_scope sums valid intervals that ended in the window at or before as_of and were confirmed for no request; under a project filter only the filtered project\'s linked timer code counts (project_filter_not_linked when it has none).',
        ['private outcome_events', 'local attention ledger'],
        'Never joined by time overlap, project, session or folder. A request without a confirmed interval has unknown attention, never zero; a ledger that was not read, holds no records (no_timer_ledger) or has no valid stopped interval by as_of (no_valid_stopped_interval) leaves seconds and project_scope null. The timer is project-only, so unbound time stays at project scope. No timer is started and no time saved is inferred.', 'seconds, intervals, requests', 'machine-only', 'derived'),
    _metric('feedback_request_observed_timing', 'Observed request timing (not attention)',
        'Receipt span, closed waits, native turns and bound sessions of eligible requests, reported apart from attention and model time.',
        'Version 1. Receipt span is the last minus first receipt of the request\'s outcomes at or before as_of (total and median over eligible requests). Waits are closed question.opened/answered and waiting/active disposition intervals merged per outcome; open waits are counted. Turns and sessions are distinct (vendor, native session[, native turn]) identifiers on the receipts. Model time is not joined here.',
        ['private outcome_events'],
        'Elapsed spans, waits and turns are observations of the run, not human attention, effort or time saved.', 'seconds, turns, sessions', 'machine-only', 'observed'),
    # AT05 result evidence (consumer scope ``feedback`` version 1, ``result_evidence``). Restricted consumer read; no page or public dataset.
    _metric('feedback_result_stages', 'Result stages per request: produced, delivered, verified, used, benefit',
        'For each eligible AT02 request, independent facts for a produced artifact, actual delivery, automated verification, observed use, explicit human acceptance, needs-changes and explicit benefit, each with its state, basis, time, version and coverage, plus independent reviewed, unanswered, known-used and explicit-benefit counts.',
        'Version 1. Use the request_lineage population (same as_of, bounds, filters and requests_digest). produced: result.produced receipts (a failed status alone is failed) with versions from result_version, else the full commit. delivered: the established per-outcome performance projection (linked owner task timing, else the exact single-attempt OA Run proof), named as linked_task or oa_run_proof; per outcome verified, repaired, failed, stopped, missing_boundary, invalid_boundary, conflicting_link, ambiguous_attempts (no task link and more than one attempt_id, so the single-attempt fallback cannot apply), missing_link or not_classified; a request takes its strongest outcome state, a repaired request is verified and its original failed outcome stays failed (original_failures_preserved). verified: latest check.result per outcome, passed when any outcome\'s latest check passes. used: latest observed_use per use_id (else event). benefit: latest explicit benefit per feedback_id (else event) on human-authenticated receipts; benefit on other receipts is unauthenticated. Each fact\'s by_state sums to eligible; requests_observed plus requests_unknown equals eligible. totals: reviewed plus unanswered equals eligible; accepted, needs_changes, known_used, explicit_benefit, delivered_unanswered, corrections (feedback_human_interventions units of category correction owned by exactly one request; a unit shared by requests counts for neither and adds one to corrections_in_multiple_requests for each request that names it) and feedback (distinct feedback_id) are independent integer counts.',
        ['private outcome_events', 'execution timing receipts'],
        'The stages are independent facts, not an ordered funnel; no stage is inferred from another. Use establishes neither acceptance nor value; delivery is never established by a check, acknowledgment, notification or disposition; a missing review is unanswered, never a rejection. Unknown is not zero. The established performance projection, its UTC dates and legacy review counts are unchanged.', 'requests, outcomes, versions', 'machine-only', 'derived'),
    _metric('feedback_result_verdicts', 'Authenticated verdicts, supersession and conflicts per request',
        'Explicit authenticated human verdicts per eligible AT02 request, deduplicated by feedback identity, with the current verdict, superseded snapshots, conflicts by version, late arrivals, verdicts not counted by reason and project-only reviews kept at project scope.',
        'Version 1. A verdict counts only on a review.recorded receipt with verdict accepted or needs-changes, acceptance_basis human and actor_origin human-authenticated, timed at or before as_of; otherwise it is not counted as no_verdict, no_actor_origin, non_human_origin or basis_not_human. Identities are distinct (producer, feedback_id, else event_id); a further receipt of one identity is a duplicate. Each identity attaches to (outcome, result_version), else the outcome\'s single produced version at review time, else the unversioned outcome. Versions are ordered by first production time (else first review time); the latest reviewed version is current and earlier ones are superseded snapshots kept in verdict_history. Two different verdicts on one version are conflicting, reported with the affected version, and count as neither accepted nor needs-changes. after_window counts authenticated verdict receipts timed at or after the window end and at or before as_of. Review and feedback receipts that name no outcome stay at project scope and join no request; project_scope reports them as null with reason outside_the_shared_receipt_pass.',
        ['private outcome_events'],
        'Only the producer can authenticate a human verdict. A superseded verdict is history, not a conflict. A correction, repair or negative check is never a verdict, and a missing review is never a rejection. No rating is requested and no review is forced.', 'verdicts, requests, receipts', 'machine-only', 'derived'),
    # AT06 cross-project enablement (consumer scope ``feedback`` version 1). Restricted consumer read; no page or public dataset.
    _metric('feedback_cross_project_links', 'Verified cross-project links from structured producer references',
        'Directed links from a versioned upstream result to an identified use and a verified receiving result in a distinct, resolved project, separated into verified (direct enablement), possible (not yet verifiable) and rejected references, with independent counts of links, unique upstream results and receiving results, explicitly attested benefit, and named producer coverage gaps.',
        'Version 1. Receiving requests are the eligible AT02 requests (same as_of, bounds, filters and requests_digest); the upstream result may come from any earlier request. A reference is a receipt of the receiving request, timed at or before as_of, with a valid upstream outcome identity; a link identity is (producer, upstream outcome, upstream result version, receiving request), however many receipts or imports repeat it. A link is verified only when the upstream outcome resolves, both endpoints map to one exact or correlated project in the restricted as_of mapping and the projects differ, the named version was produced (not only failed) no later than the use and the receiving delivery, no newer version was produced before the use, the reference carries a use identity whose latest observed use on the reference receipts is not not-used or unknown (observed use elsewhere is the AT05 use of a request\'s own result and never touches a link), and the receiving request is delivered (verified or repaired) at the cutoff. The first failing test names one reason: rejected for self_link, downstream_failed, declared_not_used, unsupported_attribution, same_project, upstream_failed, reversed_order, stale_version or cyclic_link (every claim in a cycle of the request-level claims visible at as_of, whatever the window or filters); possible for unresolved_upstream, missing_upstream_version, upstream_version_not_produced, missing_use_id, use_unknown or receiving_not_verified. Benefit is attested only by the latest human-authenticated explicit benefit per feedback identity carrying the link use identity. Coverage gaps name the producer and the field it must emit; until an eligible producer has emitted upstream_outcome_id on some receipt at as_of, link, enablement and benefit counts are null with a reference_fields_not_emitted gap. References timed after the cutoff are counted and never joined.',
        ['private outcome_events', 'execution timing receipts', 'restricted project mapping'],
        'Shared sessions, folders, Projects, names, free text and coincident timing never form or join a link. No chain of links is followed to infer transitive value, and benefit is never inferred from a link, use, delivery or acceptance. A possible link is not enablement. Until a producer emits the reference fields, links are a named coverage gap, never zero evidence of no use.', 'links, results, requests, receipts', 'machine-only', 'derived'),
    _metric('feedback_cross_project_acquisition', 'Original acquisition of linked results, reconciled to the portfolio total',
        'For the verified links, the private phase-usage union of the upstream results, the receiving results and all endpoints, per endpoint project, with shared, unclaimed, unpriced and unobserved amounts kept visible and a reconciliation to the same read lifetime accounting total, plus unioned and summed elapsed spans.',
        'Version 1. Apply the established phase-usage union at the cutoff, from receipts and session owners as they stood at as_of, to the upstream outcomes, the receiving request outcomes, their union and each project set (each endpoint outcome follows its own resolved project). A whole session counts only when every owner is selected; explicit turn portions are unioned, so a result reused by several links, duplicate references or repeated imports is acquired once and never charged to a receiving project. portfolio_tokens = attributed_by_project + shared_across_projects (endpoint usage no single project claims) + unclaimed_in_endpoint_sessions (observed endpoint-session tokens outside the endpoint union) + outside_endpoint_sessions; a negative part is reported as not reconciled, and without the read accounting total the reconciliation is unavailable. Spans: each unique upstream result from its outcome first receipt to the referenced version production, and each receiving request from its anchor to its first delivery; union and sum are separate.',
        ['private outcome_events', 'sessions', 'usage_observations', 'accounting lifetime total'],
        'Dollars are never split by token share and exist only where whole sessions are selected; split portions are tokens only. Elapsed spans are not human time, effort or time saved. No amount is attributed to a link, and no value, ROI or saving is inferred.', 'tokens, API-equivalent USD, seconds', 'machine-only', 'derived'),
    # AT07 matched-period comparison (consumer scope ``feedback`` version 1, opt-in ``comparison``). Restricted; no page or public dataset.
    _metric('feedback_matched_comparison', 'Matched before/after comparison of one declared change',
        'For one declared change (change_at, the single changed dimension and its before and after values), the AT02 requests of complete local dates on each side, their raw (unsliced) and matched counts, exclusions, unmatched cases, missingness, exposure, strata and weights, and per metric the numerator, denominator, crude and directly standardized values: verified useful results, verified given delivery evidence, rework, repairs, corrections, needs-changes, accepted, known use, downstream use and manual touches, each with its coverage, plus elapsed distributions and the status, maturity and next useful observation.',
        'Version 3. Comparison rules version 4. Both sides use the AT02 request anchor, the same horizon after each anchor (default 72 hours), the same filters, time zone and as_of. Windows are the dates (default 28) local dates before the change day and the same count from the day after it; the transition day is excluded. A request anchored on a partial current day, whose anchor + horizon is after as_of, whose changed dimension is unknown, multiple, the other side\'s value or another value is excluded by reason. A request\'s outcomes are those first seen by anchor + horizon; an outcome first seen after it never decides delivery or any other fact. A request with no such outcome (a filter can keep only outcomes first seen after the horizon) is excluded as no_outcome_by_horizon after the partial-day and follow-up checks and before classification, and is never classified, judged for delivery or counted in coverage. Only facts timed at or before anchor + horizon count: delivery is the AT05 projection from only the link, attempt and boundary receipts timed by the horizon (verified, failed or stopped when terminal by then). One-way rule: when that evidence shows only an absence (missing_link, missing_boundary or no delivery receipt) the outcome is not_by_horizon if the read holds a terminal delivery report for it as of as_of, otherwise unknown with that reason. A report is one of the outcome\'s own delivery sources judged on its own: a task group naming it and no other outcome that had a start, an end and a terminal state without a disagreement, or its exact OA Run proof, whatever other task groups or attempts exist and in whatever order they arrive. A report stays one when its group later gains a conflicting report or another outcome; a disagreement or another outcome before the group was ever clean establishes none, so a task group naming two outcomes is a report for neither; a conflicting_link, ambiguous_attempts or invalid_boundary timed by the horizon stays unknown with its reason. For the delivery evidence (link, attempt, boundary and terminal-report receipts) of the request\'s own outcomes, the only change a receipt timed after the horizon can make is unknown to not_by_horizon, never back. A request\'s outcomes follow AT02 lineage as of as_of, so a later receipt that moves an outcome to another request (a contradictory start) changes which outcomes it has, and with them its delivery. Receipts timed after as_of never change a pinned read; a receipt backfilled before as_of can, as the caveats say. Rework is a repair outcome, an authenticated correction or an authenticated needs-changes verdict, manual touches are AT04 interventions. Held-constant dimensions (project, workflow family, originating system, provider, client, workload class, requested model and effort, workflow definition, minus the changed one) are supported when some eligible request declares one value; a request unknown or multiple in a supported one is unmatched, and a stratum without both sides is no_counterpart. Each matched stratum is weighted by its share of both sides\' matched requests; a metric uses the strata with a positive denominator on both sides and renormalizes. Classification (changed dimension, workload class, definition, source version and held-constant values) also uses only receipts timed by anchor + horizon. Rates are reported in percentage points with a normal-approximation interval (z 1.96; Agresti-Coull variance where p(1-p) is 0); established needs a comparable claim, an interval excluding zero, at least two requests per side in every stratum used and no count stratum with zero variance. Strata rows carry each metric\'s per-side numerator and denominator, and detail rows their stratum key, so the standardized values recompute from the response. A claim is withheld when the comparison is insufficient, a denominator is empty, required evidence is absent on both sides, or its coverage changes by more than 10 percentage points. Fewer than 10 matched requests on a side is descriptive. comparison_key hashes the request identity, definitions, metric versions and windows.',
        ['private outcome_events', 'execution timing receipts', 'restricted project mapping', 'local attention ledger'],
        'Descriptive, never causal: no cause, saving, value, ROI or improvement from better coverage is claimed. Unmatched and unobserved requests have no result. Elapsed spans are machine time, never attention or human time; attention is coverage only. A small or unmatched comparison stays descriptive or insufficient with the next useful observation named. A receipt backfilled before as_of changes the population digests.', 'requests, percentage points, per request, seconds', 'machine-only', 'derived'),
    _metric('feedback_matched_token_efficiency', 'Tokens per verified result over the nonduplicated attempt pool',
        'Per side of a matched comparison, the established private phase-usage union over every outcome of the side\'s requests (roots, retried and failed attempts, delegated children and repairs), its whole-session token classes, tokens without classes, unpriced and dollar-less tokens, coverage, and tokens per verified result and per request, with their differences.',
        'Version 1. Apply the established phase-usage union to every outcome of the side\'s eligible (raw) or matched requests first seen by each request\'s horizon, from receipts and session owners as they stood at as_of, bounded from the side start to the side\'s last anchor + horizon; each request covers only its anchor to anchor + horizon (later receipts never bind a session to it and a whole session counts only inside its owners\' spans), so a session or turn shared by attempts counts once and later follow-up never joins. tokens_per_verified_result = union tokens / verified results of the same requests, only when the union is exact and verified results are positive (else null with no_verified_results, usage_unavailable or partial_usage); tokens_per_request divides by the requests. The matched view also standardizes tokens per verified result by stratum with the rates\' weights, and withholds the crude deltas (composition_changed) when the matched composition changed. Classes come from whole collected sessions; explicit turn portions are tokens only.',
        ['private outcome_events', 'sessions', 'usage_observations'],
        'Cheaper tokens per request can hide fewer verified results; read the quality metrics beside it. Dollars are API-equivalent and never an invoice; unknown cost stays unknown. A difference is descriptive and never a saving.', 'tokens, API-equivalent USD', 'machine-only', 'derived'),
    _metric('weekly_attention_account', 'Weekly maintenance versus goal account',
        'A qualitative account of the latest closed UTC week: maintenance versus goal execution, delivery, rework, recorded or unknown effort, trusted interventions and one suggested next adjustment.',
        'Use the economics 7-day closed period. Classify each measured project only by its latest effective operator context investment_class (maintenance, client, personal, other), otherwise unclassified; Shared/Unassigned stays separate. Sum period tokens, API-equivalent dollars, unpriced tokens, timer seconds and recorded results per class. Adjustments are deterministic rules over those values in a fixed priority order: rebalance-maintenance, classify-projects, producer-actor-origin, delivery-evidence, pricing-coverage. Delivery counts use verified outcomes.',
        ['economics report', 'private economics ledger', 'private outcome_events', 'operator timer'], 'No productivity score, human minutes inferred from tokens/runtime/latency/churn, inferred value or ROI. A machine account is not the operator\'s judgement of usefulness.', 'tokens, API-equivalent USD, seconds, counts', 'machine-only', 'derived'),
    _metric('pipeline_freshness', 'Measurement pipeline freshness',
        'Separate timestamps, ages and states for provider observation, collection, local page payload, publication and the served-page check; browser adoption is not observable.',
        'Age is the consumer read time minus each stage\'s own timestamp: capacity observed_at, latest completed collection finish, local data/telemetry.js generated_at, publish-status last_success_at and pages-status checked_at. No stage inherits another stage\'s status.',
        ['capacity captures', 'runs', 'data/telemetry.js', 'publish-status.json', 'pages-status.json'], 'A fresh collection is not a commit, a pushed commit is not a served page, and a served page is not adoption by an open browser. Installed scheduler cadence is reported by doctor.', 'seconds', 'machine-only', 'observed'),
    _metric('workspace_accounting_tokens', 'Workspace measured usage',
        'Tokens and API-equivalent dollars attributed to a reporting group (workspace) in a period, with a Shared/Unassigned portion that closes the partition.',
        'Start from private per-repository period rows. A managed native session whose exact run portions, repository and runs all resolve to one group stays whole there; otherwise each exact run portion follows its recorded Project, the session remainder and whole-session dollars stay with the owners only when they agree, and repository usage outside managed sessions follows the repository when exactly one declared repository resolves to it and that repository has exactly one group. Groups plus Shared/Unassigned equal the period total.',
        ['restricted observatory.sqlite3 portfolio_daily', 'sessions', 'usage_observations', 'private outcome_events', 'consumer reporting map'],
        'The reporting map is the first-party consumer\'s explicit grouping, not an inference. Dollars are never split by token share: tokens without dollars at a scope are counted separately. Repository and task rows overlap the group total. Unobserved activity is a coverage gap, never an amount.', 'tokens, API-equivalent USD', 'machine-only', 'derived'),
    _metric('signal_initiated_turns', 'Initiated turns by origin',
        'Deduplicated provider turns, each started by one initiating prompt or task, grouped by who or what initiated it.',
        'Version 2. COUNT signal_turns after keeping one row per (vendor, turn_key). Claude: a user record that is not a tool result, meta, or compact summary starts a turn; subagent for a sidechain; else the record\'s turnOrigin (human, sdk, scheduled, task_notification; auto_continuation is continuation); else origin.kind (human, task-notification); else promptSource typed or queued (human) or system; else sdk for an SDK entrypoint; else interactive_unattributed for an interactive client. promptSource sdk alone is a delivery path, never an origin. Codex: task_started/turn_id starts a turn; subagent for a subagent thread or a parent_turn_id, oa_managed for an Obsidian Agent originator, automated for codex_exec; after those rules, task_started turn_attribution.turn_trigger decides (origin_source turn_trigger): composer, remote_ios, queue and the terminal client\'s user are human, automation_heartbeat_scheduled is scheduled, resume_interrupted_task is continuation, app_tool_send_message and app_tool_create_thread are automated, and any other value is other; without a trigger, human for an interactive client turn with a user_message, continuation for one without. A Claude stop record (one of the two fixed interruption markers, or interruptedByCancel) marks the open turn stopped and opens none. A Codex interactive-client turn read before parser version 4 and decided by the no-user-message rule is restated unknown (parsed_before_turn_trigger) until its file re-parses; a deleted file keeps it unknown. origin_source names the deciding field.',
        ['restricted observatory.sqlite3 signal_turns'],
        'turnOrigin and origin.kind are observed only from the Claude client versions that write them; earlier turns are derived from the entrypoint and are not proof of a human prompt. oa_managed turns need the Obsidian Agent receipts to separate a person from automation. A turn is not a model call or a tool call, and counts never measure attention.', 'turns', 'machine-only', 'observed'),
    _metric('interaction_turns_started', 'Root turns the person started',
        'Root provider turns a person started, per project and ISO week, by vendor and trigger.',
        'Version 1. One pass over deduplicated signal_turns started in the window: a root turn (not subagent) whose origin is human counts in the UTC ISO week of its start, keyed vendor:trigger (Claude carries no trigger and reads none). Project is the session\'s project as AT13 files it; sessions without one stay unfiled. Scope: the opt-in consumer interaction read (closed weeks plus the current week marked partial) and the weekly account. Coverage: by parser version and restated turns; without collected turn signals the count is unknown, never zero, and a week\'s total is null whenever any of its root turns reads origin unknown (a Codex turn restated as parsed_before_turn_trigger included), with turns_unknown_origin beside it; the breakdown lists only the turns observed.',
        ['restricted observatory.sqlite3 signal_turns', 'sessions'],
        'Counts turns, never attention, minutes or value. Claude turns from deleted files read before parser 4 may keep a stop record as its own unattributed turn. Sample verification: every count equals a hand count over a synthetic two-project, two-ISO-week store (tests/test_consumer_query.py InteractionScopeTests and the weekly account test in tests/test_economics.py); no live sample is claimed.', 'turns', 'machine-only', 'observed'),
    _metric('interaction_turns_stopped', 'Root turns the person stopped',
        'Interactive root turns the person stopped, per project and ISO week; other stops are counted apart by reason.',
        'Version 1. In the same turn pass, decided by the turn\'s own client and origin: abort_reason interrupted on a root turn from an interactive client counts by_person unless the turn reads oa_managed (OA\'s own worker), whatever started it; every other stop counts under other_stops by reason (subagent, oa_run, non_interactive_client, other_abort_reason). A session an OA receipt names is not thereby OA-run. by_person is null whenever any of the week\'s Claude turns was read before parser 4, which read a stop record as a new turn, with turns_without_stop_signal beside it. Claude stops come only from the two fixed interruption markers or interruptedByCancel; Codex from turn_aborted. Scope and coverage as interaction_turns_started.',
        ['restricted observatory.sqlite3 signal_turns'],
        'A stop is not a judgement of the work. Sample verification: every count equals a hand count over a synthetic two-project, two-ISO-week store (tests/test_consumer_query.py InteractionScopeTests and the weekly account test in tests/test_economics.py); no live sample is claimed.', 'turns', 'machine-only', 'observed'),
    _metric('interaction_agent_questions', 'Questions the agent asked',
        'Client question-tool calls and Obsidian Agent question.opened receipts, per project and ISO week, by source.',
        'Version 1. client_tools sums signal_turns.agent_questions, the count of tool calls named AskUserQuestion, ExitPlanMode, request_user_input or request_user_input_async (tool input is never read), by vendor in the turn pass; the total is null whenever any of the week\'s turns was read before parser 4, which counted no question tools, with turns_without_question_signal beside it. oa_receipts counts question.opened receipts by their timestamp week in the one keyed receipt pass. Scope as interaction_turns_started; coverage names turn and receipt sources separately.',
        ['restricted observatory.sqlite3 signal_turns', 'private outcome_events'],
        'A question asked is not a question answered, and a tool call may be declined. Sample verification: every count equals a hand count over a synthetic two-project, two-ISO-week store (tests/test_consumer_query.py InteractionScopeTests and the weekly account test in tests/test_economics.py); no live sample is claimed.', 'questions', 'machine-only', 'observed'),
    _metric('interaction_requested_oa_runs', 'Requested OA runs with and without the person',
        'Obsidian Agent outcomes with a recorded request (AT02 lineage), verified delivered in the week, split by whether the person took part.',
        'Version 1. Verified delivery is the AT05 performance fact (delivered or repaired) dated in the week. with_jo when the run opened a question, or a bound session has a human turn, between the run\'s first receipt and its verified delivery (the owner evidence end), so a closed week never changes later. without_jo needs every bound session read in full by parser 4 and no turn of unknown origin in that interval; otherwise unknown with its reason: session_turns_unobserved (no transcribed turns), session_not_read_in_full (an older parser, a partial read, or a file the collector\'s backlog test still selects because its size or mtime differs from the usage scan\'s) or turn_origin_unknown. Outcomes without a recorded request are counted apart by declared workflow kind. Tokens, cost, verified deliveries, commits, attempts, failed checks and repairs sit beside each count with coverage per source. Scope as interaction_turns_started.',
        ['private outcome_events', 'restricted observatory.sqlite3 signal_turns', 'signal_sessions', 'sessions'],
        'Not a productivity score or ratio; no human time is inferred. A person working outside a bound session is not seen. Sample verification: every count equals a hand count over a synthetic two-project, two-ISO-week store (tests/test_consumer_query.py InteractionScopeTests and the weekly account test in tests/test_economics.py); no live sample is claimed.', 'outcomes', 'machine-only', 'derived'),
    _metric('signal_turn_calls', 'Model and tool calls per turn',
        'Distinct model responses and tool invocations inside one initiated turn.',
        'Claude: distinct message.id (else requestId) per turn; tool calls are distinct tool_use or server_tool_use block ids. Codex: distinct token_usage_record response_id per turn, falling back to cumulative-counter changes only for rollouts without usage records (never both); tool calls are distinct function, custom-tool, shell and web-search call ids. Sidechain calls stay on their own subagent turn.',
        ['restricted observatory.sqlite3 signal_turns'],
        'A retried request that produced a new response counts as another call. Streamed duplicates of one response count once.', 'calls', 'machine-only', 'observed'),
    _metric('signal_turn_duration', 'Turn duration',
        'Elapsed time from a turn\'s start to its end, with the source of each value named.',
        'Codex: task_complete or turn_aborted duration_ms (provider_duration_ms), with time_to_first_token_ms separate. Claude: last assistant timestamp minus the prompt timestamp (derived_last_model_response). Null when a turn has no end evidence.',
        ['restricted observatory.sqlite3 signal_turns'],
        'Agent elapsed time includes tool execution and waiting; it is not model compute time and never human attention. A session span adds idle gaps between turns.', 'milliseconds', 'machine-only', 'observed'),
    _metric('signal_compactions', 'Context compactions',
        'Compaction events per transcript, by trigger where the provider records one.',
        'Claude: system compact_boundary records, auto or manual by compactMetadata.trigger, with preTokens and postTokens summed. Codex: compacted records, trigger unknown.',
        ['restricted observatory.sqlite3 signal_sessions'],
        'A compaction count says nothing about whether the dropped context was needed. Pre/post token sizes are the client\'s estimate, not billed tokens.', 'compactions', 'machine-only', 'observed'),
    _metric('signal_model_switches', 'Model switches',
        'Changes of the responding model along a transcript\'s main chain.',
        'Count adjacent main-chain model responses whose exact model id differs (Claude message.model excluding <synthetic>; Codex turn_context model). Sidechain and subagent models are listed but not counted as switches.',
        ['restricted observatory.sqlite3 signal_sessions'],
        'A switch can be the user\'s choice, a client default, or a server fallback; the transcript does not say which.', 'switches', 'machine-only', 'observed'),
    _metric('signal_lineage', 'Fork, subagent and resume lineage',
        'Links from a transcript to the session it was forked, spawned or derived from.',
        'Codex session_meta forked_from_id or parent_thread_id (subagent when the thread source is a subagent, else fork); Claude fork-context-ref parentSessionId (fork) or derived-from sessions (derived).',
        ['restricted observatory.sqlite3 signal_sessions'],
        'Usage copied into a resumed Claude transcript keeps its original message id and is counted once by the usage adapter; lineage only names the relationship.', 'links', 'machine-only', 'observed'),
    _metric('execution_environment', 'Where a session ran',
        'The environment a session\'s work ran in (wsl, windows or unknown), separate from host_os, which names only the transcript folder the usage was read from.',
        'Derived at read time from the session\'s recorded working directory: a POSIX path, including /mnt/<drive>, is wsl; a drive-letter path or a UNC path, including one into the WSL file system, is windows (a Windows client working on WSL files); otherwise unknown. Mirrored sessions keep their dedup-chosen host_os.',
        ['restricted observatory.sqlite3 sessions'],
        'Restricted; nothing is stored or published. A missing or relative working directory is unknown, never inferred from the folder.', 'enumeration', 'machine-only', 'derived'),
    _metric('oa_project_overlay', 'OA-recorded Project per session',
        'For a session that Obsidian Agent receipts name, the Project OA recorded, shown next to the folder-based project and never replacing it.',
        'Distinct receipt project values per native provider session, mapped only through the explicit economics project links: one mapped code is mapped, several are multiple, named but unlinked is unmapped, no project is no_project.',
        ['restricted observatory.sqlite3 outcome_events', 'meta economics_project_links', 'sessions'],
        'Restricted overlay; public projects, days and history keep folder attribution. An unlinked OA Project is counted, never guessed.', 'sessions', 'machine-only', 'observed'),
    _metric('effort_experiment_comparison', 'Setting-arm comparison',
        'Per pre-assigned setting arm (for example effort high vs xhigh) across a milestone\'s features: delivered features, exclusive tokens and API-equivalent dollars per delivered feature, attempts, repairs, failed checks and review verdicts, with a pre-set decision rule.',
        'feature_history_view features; a feature joins the arm all its settings-bearing attempts match, else mixed or unassigned and excluded. Tokens per delivered feature = the arm\'s exclusive feature tokens / its delivered features. Decision: adopt the candidate when its tokens per delivered feature drop by at least min_token_drop and (attempts + repairs) per feature do not rise; insufficient below min_delivered_per_arm in either arm.',
        ['restricted observatory.sqlite3 outcome_events', 'sessions'],
        'Arms come from recorded attempt settings, not intent. A review verdict counts whichever surface recorded it and its acceptance basis is reported apart; a verdict is not proof of value. Milestone-shared usage is excluded from arm tokens and reported apart.', 'features', 'machine-only', 'derived'),
    _metric('run_usage_allocation', 'Run usage allocation',
        'The part of a native session\'s measured usage exactly bounded to one outcome run, and the state of the rest.',
        'Turn-scoped usage receipts are exact portions. Cumulative receipts yield exact interval deltas only from a runtime-started session baseline and while counters do not decrease; a reset or missing counter makes the session partial. Portions must not exceed the measured session. A session bound to one outcome with no usage receipts is exclusive and whole. Otherwise allocation is unknown.',
        ['private outcome_events', 'sessions'], 'No run cost is estimated from elapsed time, message counts or equal division. An outcome\'s usage is the union over all its attempts. Historical receipts without an explicit counter scope stay unknown.', 'tokens', 'machine-only', 'derived'),
    _metric('contribution_share', 'Contribution share',
        'A group\'s share of the period\'s measured tokens, or of the period\'s priced API-equivalent dollars.',
        'token_share = group tokens / all measured tokens in the period including Shared/Unassigned; dollar_share = group priced dollars / all priced dollars in the period. Null when the denominator is zero or the group has no priced dollars at this scope.',
        ['restricted observatory.sqlite3 portfolio_daily', 'private outcome_events'], 'The two shares have different denominators and neither is subscription-allowance consumption.', 'ratio', 'machine-only', 'derived'),
    _metric('review_acceptance_rate', 'Reviewed acceptance rate',
        'Accepted outcomes among outcomes with an explicit review verdict.',
        'COUNT latest verdict=accepted / COUNT latest verdict in (accepted, needs-changes); null when no outcome has a verdict. Delivered-but-unreviewed outcomes are reported beside it and never enter either side.',
        ['private outcome_events'], 'Historical review denominator. Unreviewed work is neither accepted nor rejected. Use outcome_verified_delivery for current performance.', 'ratio', 'machine-only', 'derived'),
    _metric('cohort_tokens_per_delivered_outcome', 'Tokens per delivered outcome',
        'Exactly attributed run tokens divided by delivered outcomes, only for a cohort whose every outcome has exact usage attribution.',
        'SUM attributed tokens over the cohort / COUNT delivered; null with a stated reason when any outcome is partial, unknown or unbound, or when nothing was delivered.',
        ['private outcome_events', 'sessions'], 'Descriptive only; mixed work kinds, workflows, models and policies do not establish efficiency or value.', 'tokens per outcome', 'machine-only', 'derived'),
    _metric(
        "lifetime_sessions",
        "Deduplicated sessions",
        "Provider sessions observed across Claude Code and Codex CLI on WSL and Windows.",
        "COUNT of canonical session rows after event-level and cross-root deduplication by vendor plus provider session id.",
        ["sessions"],
        "A session may span calendar days; this is a lifetime point-in-time count, not session-days.",
        "sessions",
    ),
    _metric(
        "lifetime_tokens",
        "Machine-wide tokens",
        "All observed billable token classes across both providers and host operating systems.",
        "SUM Anthropic(input + cache_write_5m + cache_write_1h + cache_read + output) + SUM OpenAI(input + output); cached_input is already inside input and reasoning_output is already inside output.",
        ["sessions"],
        "Token classes are provider-specific and should not be treated as equal units of work.",
        "tokens",
    ),
    _metric(
        "lifetime_cost_usd",
        "Exact API-equivalent cost",
        "API-list-price equivalent for usage whose exact observed model has a configured price.",
        "SUM per session of exact-model token-class quantity / 1,000,000 x the matching price; OpenAI non-cached input is input - cached_input and reasoning is not added again.",
        ["sessions", "prices.json"],
        "This is not either provider subscription invoice; unpriced tokens are excluded.",
        "USD",
    ),
    _metric(
        "lifetime_unpriced_tokens",
        "Unpriced tokens",
        "Observed tokens excluded from exact dollars because no exact model-price row matched.",
        "SUM sessions.unpriced_tokens; no prefix, declared-model, or vendor-average fallback is used.",
        ["sessions", "prices.json"],
        "Best-effort ranges remain separate and never enter exact API-equivalent cost.",
        "tokens",
    ),
    _metric(
        "tokens_by_vendor",
        "Token share by provider",
        "Lifetime observed token composition between Anthropic and OpenAI.",
        "GROUP lifetime session token totals by vendor, then divide each vendor total by the two-vendor sum.",
        ["sessions"],
        "Composition describes measured volume, not quality or productivity.",
        "tokens",
    ),
    _metric(
        "tokens_by_host_os",
        "Token share by host OS",
        "Lifetime observed token composition by the operating system hosting the provider process.",
        "GROUP lifetime session token totals by host_os (wsl or windows), then divide each total by the host sum.",
        ["sessions"],
        "host_os is process location, not the working directory's filesystem.",
        "tokens",
    ),
    _metric(
        "window_tokens",
        "Window tokens",
        "Observed provider tokens whose UTC daily bucket falls inside the selected inclusive window.",
        "SUM days.tokens WHERE date >= window.from AND date <= window.to; tile delta = current total - the immediately preceding equal-length UTC window total.",
        ["days"],
        "UTC date boundaries are used; cached and reasoning subsets are not double-counted.",
        "tokens",
    ),
    _metric(
        "window_cost_usd",
        "Window exact cost",
        "Exact API-equivalent dollars in the selected inclusive UTC window.",
        "SUM days.api_equivalent_cost_usd WHERE date >= window.from AND date <= window.to; tile delta = current total - the immediately preceding equal-length UTC window total.",
        ["days", "prices.json"],
        "Unpriced usage is excluded and subscription fees are not included.",
        "USD",
    ),
    _metric(
        "window_session_days",
        "Window session-days",
        "Daily session presences in the selected inclusive UTC window.",
        "SUM days.sessions WHERE date >= window.from AND date <= window.to; tile delta = current total - the immediately preceding equal-length UTC window total.",
        ["days"],
        "One provider session active on two UTC dates contributes two session-days.",
        "session-days",
    ),
    _metric(
        "window_active_days",
        "Active UTC days",
        "Calendar days in the selected window with at least one observed token or session-day.",
        "COUNT DISTINCT date after daily aggregation WHERE tokens > 0 OR session_days > 0; tile delta subtracts the immediately preceding equal-length UTC window count.",
        ["days"],
        "Zero-activity days remain in the window denominator but not this numerator.",
        "days",
    ),
    _metric(
        "daily_tokens",
        "Token trend",
        "Machine-wide token volume over the selected UTC window.",
        "SUM days.tokens by date; adjacent UTC dates are summed into consecutive buckets only when the series exceeds 48 points.",
        ["days"],
        "Bucket labels show their inclusive bounds; plotted downsampling preserves the exact window total.",
        "tokens",
    ),
    _metric(
        "daily_cost_usd",
        "Exact-cost trend",
        "Machine-wide exact API-equivalent dollars over the selected UTC window.",
        "SUM days.api_equivalent_cost_usd by date using the same consecutive at-most-48 buckets as the token trend.",
        ["days", "prices.json"],
        "Unpriced tokens remain outside this line and are reported separately.",
        "USD",
    ),
    _metric(
        "window_project_identities",
        "Active identities",
        "Public project identities or explicit bulk buckets active in the selected UTC window.",
        "COUNT DISTINCT days.project_id WHERE date is inside the inclusive window and tokens > 0 OR sessions > 0; tile delta subtracts the immediately preceding equal-length UTC window count.",
        ["days", "projects"],
        "Anonymous project codes do not expose the local registry mapping.",
        "identities",
    ),
    _metric(
        "window_ad_hoc_tokens",
        "Ad-hoc tokens",
        "Tokens assigned to the explicit ad-hoc bulk bucket in the selected window.",
        "SUM days.tokens WHERE project_id = 'ad-hoc' AND date is inside the inclusive window; tile delta subtracts the immediately preceding equal-length UTC window total.",
        ["days"],
        "Ad-hoc is a measured bulk bucket, not a single project.",
        "tokens",
    ),
    _metric(
        "window_remote_tokens",
        "Remote tokens",
        "Tokens assigned to the explicit remote bulk bucket in the selected window.",
        "SUM days.tokens WHERE project_id = 'remote' AND date is inside the inclusive window; tile delta subtracts the immediately preceding equal-length UTC window total.",
        ["days"],
        "Remote is a measured bulk bucket and must not be reverse-engineered.",
        "tokens",
    ),
    _metric(
        "unregistered_candidates",
        "Unregistered candidates",
        "Current anonymous working-directory clusters not covered by a registry entry or explicit bulk bucket.",
        "COUNT of the current observatory unregistered-candidate code set after canonicalization.",
        ["data/telemetry.json"],
        "This is point-in-time and outside the selected date window; codes and mappings are not shown on the compact page.",
        "clusters",
    ),
    _metric(
        "tokens_by_project",
        "Token share by project",
        "Selected-window token composition for the six highest-volume public identities plus one exact tail rollup.",
        "SUM days.tokens by project_id inside the window; sort descending with project_id tie-break; show first 6 and other = total - SUM(top 6).",
        ["days", "projects"],
        "The other slice states how many identities it combines; exhaustive rows remain in projects.jsonl.",
        "tokens",
    ),
    _metric(
        "tokens_by_model",
        "Token share by model",
        "Lifetime token composition for the six highest-volume observed session-model buckets plus one exact tail rollup.",
        "Assign each canonical session to its one observed model, or to mixed/unknown when it has multiple/no observed models; SUM provider-correct session tokens by bucket; show first 6 and other = total - SUM(top 6).",
        ["sessions"],
        "Point-in-time lifetime composition because exact per-day model allocation is not stored; exhaustive session rows remain in sessions.jsonl.",
        "tokens",
    ),
    _metric(
        "accepted_features",
        "Accepted feature cycles",
        "Distinct governed-loop specs with an accepted round ending inside the selected UTC window.",
        "COUNT DISTINCT rounds.spec_id WHERE accepted = true AND ended_at date is inside the inclusive window; tile delta subtracts the immediately preceding equal-length UTC window count.",
        ["rounds", "specs"],
        "An accepted spec is counted once even if multiple retained round records carry terminal evidence.",
        "features",
    ),
    _metric(
        "acceptance_efficiency",
        "Acceptance efficiency",
        "Share of governed-loop specs represented in the window that reached acceptance in that window.",
        "accepted_features / COUNT DISTINCT rounds.spec_id in the window; null when no specs are represented; tile delta is current ratio - the immediately preceding equal-length UTC window ratio, in percentage points.",
        ["rounds"],
        "This is an outcome ratio, not judge-round acceptance rate.",
        "ratio",
    ),
    _metric(
        "mean_cost_per_accepted",
        "Mean exact cost / accepted",
        "Mean selected-window governed-loop exact cost per accepted feature cycle.",
        "SUM rounds.api_equivalent_cost_usd for all window rounds / accepted_features; null when accepted_features = 0; tile delta subtracts the immediately preceding equal-length UTC window mean.",
        ["rounds", "prices.json"],
        "The numerator includes non-terminal attempts for specs represented in the window; unpriced usage and subscriptions are excluded.",
        "USD/feature",
    ),
    _metric(
        "median_round_minutes",
        "Median round duration",
        "Median complete governed-loop judge-round wall time in the selected window.",
        "Median of duration_minutes for rounds ending inside the window; raw verdict timestamp - dispatch timestamp is clamped to [0, 2,880] minutes and every clamp increments the anomaly count; tile delta subtracts the immediately preceding equal-length UTC window median.",
        ["rounds"],
        "Wall clock includes queue idle; clamped boundary values remain in the distribution and the all-time anomaly count stays in the full envelope because source anomalies are not day-attributed.",
        "minutes",
    ),
    _metric(
        "rounds_by_day",
        "Round outcomes over time",
        "Accepted and non-accepted governed-loop rounds by UTC completion date.",
        "COUNT rounds by ended_at UTC date and accepted boolean, then sum adjacent dates into at most 48 consecutive buckets.",
        ["rounds"],
        "A round belongs to exactly one bucket using its ended_at timestamp.",
        "rounds",
    ),
    _metric(
        "spec_cost_rank",
        "Most expensive feature cycles",
        "Six highest exact-cost governed-loop specs in the selected window plus an exact tail rollup.",
        "SUM round exact cost by spec_id inside the window; sort descending with spec_id tie-break; other = total - SUM(top 6).",
        ["rounds"],
        "This ranks API-equivalent exact cost only; unpriced tokens remain separate.",
        "USD",
    ),
    _metric(
        "data_age_minutes",
        "Data age",
        "Elapsed time since the bounded page envelope was generated.",
        "MAX(0, browser_now - generated_at) in minutes, recomputed in the browser every minute.",
        ["data/telemetry.js"],
        "Client clock error can affect this display; the collector's separate clock guard protects writes.",
        "minutes",
    ),
    _metric(
        "doctor_status",
        "Doctor status",
        "Latest overall result of the observatory self-check battery.",
        "fail if any doctor check fails; else warn if any warns; else ok.",
        ["data/telemetry.json"],
        "Point-in-time; individual check rows are available in the collapsed diagnostics and full envelope.",
        "status",
    ),
    _metric(
        "missed_intervals",
        "Missed intervals",
        "Estimated scheduled collection intervals absent from the observed wrapper log, using the cadence recorded at each start.",
        "For a gap use the preceding start's cadence_minutes (5 for the current wrapper; unmarked legacy starts retain 30). For each closed start gap over 1.5 x that interval add MAX(1, FLOOR(gap_minutes / interval) - 1); for an open gap over 1.5 x that interval add MAX(1, FLOOR(age_minutes / interval)).",
        ["data/telemetry.json"],
        "Only observed log coverage is assessed; powered-off periods before logging began cannot be reconstructed.",
        "intervals",
    ),
    _metric(
        "disk_runway_years",
        "Disk runway",
        "Conservative years of free space at the shorter measured drive-level growth bound.",
        "MIN by governed drive of free_bytes / projected_annual_growth_bytes, using the documented 30-day mtime-cohort upper-bound method.",
        ["data/telemetry.json"],
        "This is an upper-bound growth projection, not a fitted forecast.",
        "years",
    ),
    _metric(
        "source_root_status",
        "Provider-root state",
        "Current completeness state of the four provider roots spanning two vendors and two host OSes.",
        "COUNT current source_roots as complete when status = ok and error_files = 0; all partial, absent, timeout, or error states enter the explicitly labeled other slice.",
        ["data/telemetry.json"],
        "A partial root with only a live trailing record can remain usable and therefore does not necessarily make the overall doctor warn.",
        "roots",
    ),
    _metric(
        "measurement_probe_health",
        "Observed probe health",
        "Share of collection-time source probes reported healthy in the selected measurement window.",
        "SUM source status_counts.ok / SUM all source status counts across measurement days inside the window.",
        ["data/telemetry.json"],
        "Measurement history begins when the capability was installed and is never backfilled.",
        "ratio",
    ),
    _metric(
        "window_rounds",
        "Judge rounds",
        "Governed-loop rounds ending inside the selected inclusive UTC window.",
        "COUNT rounds WHERE ended_at date is inside the window; tile delta subtracts the immediately preceding equal-length UTC window count.",
        ["rounds"],
        "Complete retained round records only.",
        "rounds",
    ),
    _metric(
        "window_accepted_rounds",
        "Accepted rounds",
        "Governed-loop rounds with an acceptance verdict inside the selected window.",
        "COUNT rounds WHERE accepted = true AND ended_at date is inside the window; tile delta subtracts the immediately preceding equal-length UTC window count.",
        ["rounds"],
        "This is a round count and differs from distinct accepted feature cycles.",
        "rounds",
    ),
    _metric(
        "window_findings",
        "Blocking findings",
        "Structured blocking findings reported by selected-window judge rounds.",
        "SUM rounds.findings WHERE ended_at date is inside the window; tile delta subtracts the immediately preceding equal-length UTC window total.",
        ["rounds"],
        "Structured arrays are authoritative; legacy prose parsing is used only for old records.",
        "findings",
    ),
    _metric(
        "window_loop_cost_usd",
        "Loop exact cost",
        "Exact API-equivalent cost attributed to governed-loop rounds in the selected window.",
        "SUM rounds.api_equivalent_cost_usd WHERE ended_at date is inside the window; tile delta subtracts the immediately preceding equal-length UTC window total.",
        ["rounds", "prices.json"],
        "Unpriced usage and subscription amortization are excluded.",
        "USD",
    ),
    _metric(
        "round_duration_trend",
        "Round-duration trend",
        "Median governed-loop round duration over consecutive selected-window UTC buckets.",
        "For each at-most-48 consecutive bucket, median(duration_minutes) over complete rounds after raw deltas are clamped to [0, 2,880] minutes with clamps counted as anomalies.",
        ["rounds"],
        "Wall time includes queue idle; source anomalies are not day-attributed, so the all-time clamp count appears beside the median headline.",
        "minutes",
    ),
    _metric(
        "recent_spec_ledger",
        "Recent feature evidence",
        "Six most recently completed governed-loop specs represented in the selected window.",
        "GROUP rounds by spec_id; order by MAX(ended_at) descending then spec_id; show first 6 with exact grouped rounds, tokens, cost, findings, and outcome.",
        ["rounds", "specs"],
        "This compact ledger is a preview; complete immutable rows remain at the documented machine URLs.",
        "records",
    ),
    _metric(
        "recorded_operator_attention_hours",
        "Recorded operator attention",
        "Operator attention explicitly captured by the content-free local timer in the selected inclusive UTC window.",
        "SUM attention_days.attention_seconds / 3600 WHERE date is inside the inclusive selected UTC window; null when the window has no recorded attention rows.",
        ["attention_days"],
        "Recorded is not total human work: completeness depends on the operator starting and stopping the timer, and no missing time is inferred.",
        "hours",
        "page",
        "observed",
    ),
    _metric(
        "recorded_stewardship_attention_hours",
        "Recorded agent-stewardship attention",
        "Recorded attention explicitly classified as guiding, reviewing, or reworking agent work.",
        "SUM attention_days.mode_seconds.guide + review + rework / 3600 inside the inclusive selected UTC window; plan and direct modes are excluded.",
        ["attention_days"],
        "This is deterministic arithmetic over explicit operator mode choices, not automatically detected effort or cognitive workload.",
        "hours",
        "page",
        "derived",
    ),
    _metric(
        "recorded_rework_attention_hours",
        "Recorded rework attention",
        "Recorded attention explicitly classified as correcting or redoing an unsatisfactory attempt.",
        "SUM attention_days.mode_seconds.rework / 3600 inside the inclusive selected UTC window; null when the window has no recorded attention rows.",
        ["attention_days"],
        "The mode is selected by the operator; it is not inferred from agent behavior, elapsed time, or outcome quality.",
        "hours",
        "page",
        "derived",
    ),
    _metric(
        "recorded_rework_share",
        "Recorded rework share",
        "Share of all recorded attention in the selected window classified as rework.",
        "SUM attention_days.mode_seconds.rework / SUM attention_days.attention_seconds inside the inclusive selected UTC window; null when the denominator is zero or absent.",
        ["attention_days"],
        "This is a composition of recorded timer intervals, not a project-quality or productivity score.",
        "ratio",
        "page",
        "derived",
    ),
    _metric(
        "recorded_project_transitions",
        "Recorded project transitions",
        "Transitions into a different project between adjacent valid recorded attention segments.",
        "For valid completed nonoverlapping intervals, split at UTC midnight, reset adjacency on each UTC date, sort segments chronologically, and increment the destination project's transitions_in when adjacent project_id values differ; then SUM transitions_in inside the inclusive selected UTC window, or null when no attention row exists.",
        ["attention_days"],
        "This is a count, not a fixed time or cognitive penalty; gaps create no additional transitions.",
        "transitions",
        "page",
        "derived",
    ),
    _metric(
        "attention_top_project_share",
        "Top-project attention share",
        "Concentration of recorded attention in the selected window's most-attended project.",
        "MAX per-project attention_seconds / SUM attention_days.attention_seconds inside the inclusive selected UTC window; null when no attention is recorded.",
        ["attention_days"],
        "Concentration does not establish quality, worth, harm, neglect, or the absence of unrecorded work.",
        "ratio",
        "page",
        "derived",
    ),
    _metric(
        "recorded_attention_dropoff_projects",
        "Previously attended projects with no recorded attention.",
        "Projects with recorded attention in the immediately preceding equal UTC window and none in the latest complete attention comparison window.",
        "For 7-, 30-, and 90-day views, use the latest complete equal-length attention window (ending on the selected date, or the prior UTC date while current-date rows await closure), then COUNT DISTINCT project_id values in its immediately preceding equal window that are absent from that complete window; null for all-time, stale coverage, or incomplete prior coverage.",
        ["attention_days"],
        "No current recorded interval does not prove no work, no agent progress, harm, failure, or neglect. Daily attention rows finalize only after UTC date closure, so the count is provisional through the displayed attention coverage bound and may change after the current date closes.",
        "projects",
        "page",
        "derived",
    ),
    _metric(
        "attention_mode_composition",
        "Recorded attention composition",
        "Fixed plan, guide, review, rework, and direct recorded-attention totals and shares.",
        "SUM each of the five attention_days.mode_seconds values inside the inclusive selected UTC window; divide each by total recorded attention for shares, which are null when no attention is recorded.",
        ["attention_days"],
        "Modes are explicit operator classifications and remain unlike evidence; they are never collapsed into a productivity score.",
        "composition",
        "page",
        "derived",
    ),
    _metric(
        "attention_project_ledger",
        "Attention and cost resource ledger",
        "A bounded per-project ledger that keeps recorded human attention and API-list-price-equivalent cost in separate units.",
        "Map attention_days.project_id through projects.project_code and map days.project_id through projects.project_id; UNION those stable project codes, aggregate attention modes and transitions from attention_days and exact API-equivalent USD plus unpriced tokens from days; rank by attention_seconds descending then stable project code; show first 6 and an exact other rollup.",
        ["attention_days", "projects", "days", "prices.json"],
        "Hours and dollars are never added; API-equivalent dollars are not an invoice, subscriptions are excluded, and no governed-loop outcome is attached without a verified project-to-spec join.",
        "records",
        "page",
        "derived",
    ),
    _metric(
        "scenario_attention_delta_hours",
        "Scenario attention delta",
        "Browser-only difference between user-entered counterfactual manual attention and recorded project attention.",
        "counterfactual_manual_hours - recorded_project_attention_hours; positive means attention returned, negative means additional attention required, and the sign is preserved.",
        ["attention_days", "data/telemetry.js"],
        "This counterfactual depends on browser-only assumptions, is blank by default, and is never stored or presented as observed time saved.",
        "hours",
        "page",
        "scenario",
    ),
    _metric(
        "scenario_attention_equivalent_hours",
        "Scenario attention-equivalent total",
        "Browser-only attention-equivalent total under exactly one user-selected cash basis.",
        "recorded_attention_hours + chosen_cash_basis_USD / user_entered_value_of_attention_USD_per_hour; require a positive hourly value and exactly one basis: none, selected-project exact API-equivalent cost, or user-entered actual cash.",
        ["attention_days", "days", "data/telemetry.js"],
        "API-equivalent and actual cash are never combined; API-equivalent cost is not an invoice, and the result is a scenario rather than an observation.",
        "hours",
        "page",
        "scenario",
    ),
    _metric(
        "scenario_opportunity_cost_usd",
        "Scenario opportunity cost",
        "Browser-only value of explicitly displaced recorded attention under a named next-best alternative.",
        "displaced_attention_hours = recorded_project_attention_hours x displaced_share_percent / 100; scenario_opportunity_cost_usd = displaced_attention_hours x user_entered_alternative_value_per_hour; require a nonempty alternative name, share from 0 through 100 percent, nonnegative value, and recorded project attention.",
        ["attention_days", "data/telemetry.js"],
        "The output depends entirely on browser-only assumptions and must never be ranked, persisted, or described without the Scenario qualifier.",
        "USD",
        "page",
        "scenario",
    ),
    _metric(
        "claude_quota_remaining_percent",
        "Claude usage-window remaining",
        "Latest normalized vendor-reported remaining percentages for each reported Claude usage window.",
        "Normalize every reported Claude window independently with remaining percentage, reset, observation age, freshness, capture state, and source; evaluate freshness after the source reads, independently of the rounded collection-start/accounting date; the bounded page selects at most two deterministically, preferring five-hour then seven-day and otherwise shortest then longest duration; never merge windows or infer a provider-wide number.",
        [
            "claude_slash_usage_local_snapshot",
            "provider_usage_snapshot",
            "data/telemetry.json",
        ],
        "The fixed Usage left sidebar shows each account-wide allowance window separately, with observation age and reset. These percentages are shared capacity signals, not per-model balances, billing or remaining messages. Stale and retained values remain labelled; raw command output and account identifiers are never published.",
        "percent",
        "page",
        "observed",
    ),
    _metric(
        "openai_quota_remaining_percent",
        "Codex usage-window remaining",
        "Latest normalized vendor-reported remaining percentages for each reported Codex/OpenAI usage window.",
        "Normalize every reported Codex/OpenAI window independently with remaining percentage, reset, duration, observation age, freshness, capture state, and source; evaluate freshness after the source reads, independently of the rounded collection-start/accounting date; the bounded page selects at most two deterministically, preferring primary then secondary and otherwise shortest then longest duration; never merge windows or fill null with a guess.",
        ["rollout_token_count", "provider_usage_snapshot", "data/telemetry.json"],
        "The fixed Usage left sidebar shows each reported allowance window separately, with observation age and reset. These are account-wide rollout observations, not per-model balances, billing, remaining messages, or a promise of availability. Collection cannot create a newer provider observation; stale and retained values remain labelled.",
        "percent",
        "page",
        "observed",
    ),
    _metric(
        "subscription_cost_per_accepted",
        "Subscription cost / accepted",
        "Configured monthly provider subscriptions amortized over accepted feature cycles.",
        "SUM configured vendor monthly USD / accepted_features; current local configuration totals 400 USD/month.",
        ["data/telemetry.json"],
        "Machine-only local configuration; never add this value to API-equivalent dollars.",
        "USD/feature",
        "machine-only",
    ),
    _metric(
        "window_unpriced_tokens",
        "Window unpriced tokens",
        "Observed tokens in the selected inclusive UTC window excluded from exact dollars because no exact model-price row matched.",
        "SUM private per-source daily unpriced_tokens WHERE date >= window.from AND date <= window.to, priced per UTC day, source, vendor and project with the collector's exact-model rows.",
        ["restricted observatory.sqlite3 portfolio_daily", "prices.json"],
        "Private consumer measurement; never folded into exact dollars and never a complete zero-cost claim while unpriced or unobserved sources remain.",
        "tokens",
        "machine-only",
    ),
    _metric(
        "window_sessions",
        "Window sessions",
        "Distinct provider sessions with at least one usage event in the selected inclusive UTC window.",
        "COUNT DISTINCT vendor plus provider session id over private per-source daily session presences WHERE date >= window.from AND date <= window.to.",
        ["restricted observatory.sqlite3 portfolio_session_days"],
        "Private consumer measurement; distinct from window_session_days, which counts one session on two UTC dates twice, and from a session's lifetime values.",
        "sessions",
        "machine-only",
    ),
    _metric(
        "top_sessions_day",
        "Heaviest sessions of a UTC day",
        "The sessions with the most tokens on one requested UTC day, each as rank, vendor, session_ref (the one-way public session id), project (the approved public label, else the project code), tokens that day and, only when the whole session lies inside that day, api_equivalent_cost_usd and unpriced_tokens.",
        "Usage rows WHERE day_utc = day, keeping a row only when no row with the same event_id has a lower file_id (the collector's duplicate rule); SUM token classes per vendor and provider session; rank by the vendor token total descending, then vendor, then session_ref; keep limit rows (default 3, at most 10). api_equivalent_cost_usd and unpriced_tokens are the session's recorded totals when its recorded first and last observation fall on that day and its recorded classes equal the day's; otherwise both are null with reason session-spans-days or session-total-differs.",
        ["restricted observatory.sqlite3 usage_observations", "sessions", "prices.json"],
        "Private consumer measurement (the top_sessions scope); nothing is stored or published. The store prices whole sessions, so a session crossing midnight has tokens on each day and no daily dollars; the provider session id and working directory are never returned.",
        "tokens",
        "machine-only",
        "derived",
    ),
    _metric(
        "best_effort_unpriced_cost",
        "Best-effort unpriced range",
        "Separate low, midpoint, and high dollar estimates for observed unpriced tokens.",
        "Apply the configured verified rate envelope only to eligible unpriced token classes; report low/midpoint/high separately and never add them to exact cost.",
        ["data/telemetry.json", "prices.json"],
        "Machine-only estimate; older events without exact models cannot be priced exactly.",
        "USD range",
        "machine-only",
    ),
    _metric(
        "duration_anomaly_count",
        "Round-duration clamp anomalies",
        "Count of matched judge-round wall-time deltas outside the accepted zero-to-48-hour range.",
        "For each matched dispatch/verdict pair, increment once when raw seconds < 0 or > 172,800; clamp that delta to the nearest boundary before adding it to the duration distribution.",
        ["data/telemetry.json"],
        "Machine-only all-time count because source anomalies are not attributed to a publishable day.",
        "anomalies",
        "machine-only",
    ),
    _metric(
        "complete_project_rows",
        "Complete project rows",
        "Every public project identity and bulk bucket in the machine tier.",
        "One projects.jsonl record per public project_id with lifetime aggregates.",
        ["projects"],
        "Machine-only exhaustive detail; the page shows top six plus other.",
        "records",
        "machine-only",
    ),
    _metric(
        "complete_round_rows",
        "Complete round rows",
        "Every retained governed-loop round in numeric order.",
        "One rounds.jsonl record per stable round_id; sort round_number numerically within spec_id.",
        ["rounds"],
        "Machine-only exhaustive detail; the page shows a capped recent-spec preview.",
        "records",
        "machine-only",
    ),
    _metric(
        "raw_daily_activity",
        "Complete daily activity",
        "Every UTC project/vendor/host daily rollup in the machine tier.",
        "One days.jsonl record per date, project_id, vendor, and host_os tuple.",
        ["days"],
        "Machine-only exhaustive detail; page trends are exact but capped to 48 consecutive buckets.",
        "records",
        "machine-only",
    ),
)



# AT15 (2026-12-17): what only the operator's input can supply is retired from the restricted reads (the reason
# retired_manual_input, as outcome_quality.RETIRED_REASON). Every row stays with its id, label, definition, sources, unit
# and evidence class; its derivation version rises, its caveats state the retirement and its replacement, and a row the
# page no longer renders becomes machine-only. Public datasets keep their bytes.
RETIRED_ON = "2026-12-17"
RETIRED_REASON = "retired_manual_input"
_VERDICT = "a review verdict and its acceptance basis"
_BENEFIT = "a benefit statement"
_COMMAND = "a human-authenticated command, which only OA's Telegram bridge records"
_TIMER = "the attention timer"
_SCENARIO = "the attention timer and user-entered scenario values"
_INTERACTION = "AT14's interaction section"
_BY_ORIGIN = "interventions_by_origin, the operator commands by sender"
_REPAIRS = "repairs"
RETIRED_METRICS: dict[str, tuple[str, str]] = {
    "economics_accepted": (_VERDICT, _INTERACTION),
    "successor_human_acceptance": (_VERDICT, _INTERACTION),
    "review_acceptance_rate": (_VERDICT, _INTERACTION),
    "feedback_result_verdicts": (_VERDICT, _INTERACTION),
    "authenticated_human_intents": (_COMMAND, _BY_ORIGIN),
    "feedback_human_interventions": (_COMMAND, _BY_ORIGIN),
    "feedback_confirmed_request_attention": (_TIMER, _INTERACTION),
    **dict.fromkeys(("economics_attention_hours", "recorded_operator_attention_hours", "recorded_stewardship_attention_hours",
                     "recorded_rework_attention_hours", "recorded_rework_share", "recorded_project_transitions",
                     "recorded_attention_dropoff_projects", "attention_top_project_share", "attention_mode_composition",
                     "attention_project_ledger"), (_TIMER, _INTERACTION)),
    **dict.fromkeys(("scenario_attention_delta_hours", "scenario_attention_equivalent_hours", "scenario_opportunity_cost_usd"),
                    (_SCENARIO, _INTERACTION)),
}
# Complete derivations for the remaining measures, with a caveat naming the retirement.
RESTATED_METRICS: dict[str, tuple[str, str]] = {
    "weekly_attention_account": (
        "Revision 2 of weekly-attention-account-v1 uses the latest seven closed UTC dates. Sum measured project tokens "
        "including the Shared/Unassigned portion. Report verified outcome performance and recorded repair counts. "
        "Count each intervention command by its recorded sender for outcomes in the last-receipt cohort. "
        "The interaction section reports passive observations by project for the same dates. Suggest delivery-evidence "
        "when delivery or repair evidence is missing, then pricing-coverage when there are unpriced tokens.",
        f"The investment classes, review verdicts, timer seconds and authenticated intents of revision 1 are retired; "
        f"{_INTERACTION}, {_BY_ORIGIN} and {_REPAIRS} replace them, and every key OA's weekly panel reads stays present."),
    "economics_investment_results": (
        "Use the latest closed inclusive UTC 7-, 30- or 90-day window, or all retained closed dates. Join usage by "
        "projects.project_id and sum exact API-equivalent cost, with unpriced tokens reported separately. Count outcomes "
        "once in the performance.date cohort for verified performance and in the last_at cohort for compatibility results. "
        "An explicit registered mapping or full receipt revision matched to Git metadata gives exact project association. "
        "One observed native-session project gives correlated association. Conflicting projects are shared and missing "
        "association is unattributed. Count code changes once by change_id. The page ranks six projects by cost then stable "
        "code, with exact Other and Shared/Unassigned totals.",
        f"Recorded attention ({_TIMER}), human acceptance ({_VERDICT}) and investment classes are retired; {_INTERACTION} "
        "replaces them. The page no longer shows recorded attention."),
    "economics_period_change": (
        "Subtract the immediately preceding equal-length closed UTC window from the selected closed UTC window for each "
        "reported investment or result field. Both values must be observed and both windows must fall within that evidence "
        "family's coverage. Healthy capture qualifies values. When covered dates have partial capture, values is null and "
        "observed_values shows the change in retained observations. All-time has no previous window. Context and goals do "
        "not change the measurements.",
        f"Changes in recorded attention ({_TIMER}) and human acceptance ({_VERDICT}) are retired; {_INTERACTION} replaces them."),
    "economics_project_context": (
        "Select each registered project's latest eligible context from the latest revision of each entry. Eligibility "
        "requires effective_at on or before the period end and recorded_at on or before as_of. Retain the revision and "
        "evaluate explicit targets where the named outcome metric is observed. If verified deliveries fall short of the "
        "target and some deliveries are unknown, the assessment is unresolved. Later context cannot replace the first archived "
        "report for a closed date.",
        f"Investment class and human-acceptance goal results ({_VERDICT}) are retired; {_INTERACTION} reports passive involvement."),
    "feedback_result_stages": (
        "Use the request_lineage population at the same cutoff, bounds and filters. Production comes from result.produced "
        "receipts, with failed-only production identified separately. Identify the version by result_version or full "
        "commit. Delivery uses linked owner task timing or exact single-attempt OA Run proof. Report each outcome as "
        "verified, repaired, failed, stopped or unknown with its reason. Use the strongest outcome state for the request. "
        "A verified repair preserves evidence of the original failure. Verification uses the latest check.result for "
        "each outcome and is passed when one outcome's latest check passes. Use takes the latest observed_use per use_id "
        "or event and counts known use separately. Each stage partitions eligible requests by state, including unknowns.",
        f"Acceptance and needs-changes ({_VERDICT}), benefit ({_BENEFIT}) and corrections ({_COMMAND}) are retired; "
        f"{_INTERACTION} and {_REPAIRS} replace them."),
    "feedback_cross_project_links": (
        "Use eligible AT02 receiving requests at the same bounds, filters and as_of. An upstream result may come from an "
        "earlier request. Deduplicate valid references by producer, upstream outcome, version and receiving request. "
        "Verify when both outcomes resolve to distinct exact or correlated projects, the referenced version was produced "
        "by the use and receiving delivery and remains current at use, the reference carries a use_id with observed use, "
        "and the receiving request is delivered or repaired by as_of. Use evidence on other receipts stays with the "
        "request's own result. The first failure gives one reason. Rejected reasons are self_link, downstream_failed, "
        "declared_not_used, unsupported_attribution, same_project, upstream_failed, reversed_order, stale_version and "
        "cyclic_link. Detect cycles over all claims visible by as_of across windows and filters. Possible reasons are "
        "unresolved_upstream, missing_upstream_version, upstream_version_not_produced, missing_use_id, use_unknown and "
        "receiving_not_verified. Report references after as_of separately and exclude them from joins. Until an eligible "
        "producer emits upstream_outcome_id by as_of, link and enablement counts are null with reference_fields_not_emitted.",
        f"Attested benefit ({_BENEFIT}) is retired; {_INTERACTION} replaces it."),
    "feedback_matched_comparison": (
        "Comparison rules version 4. Match AT02 requests across the same number of complete local dates before and after "
        "the transition day (default 28 each), with one cutoff, time zone and set of filters. Exclude partial current-day "
        "requests and requests whose horizon extends beyond as_of. Requests with no kept outcome first seen by their "
        "horizon are excluded as no_outcome_by_horizon before classification. Classify the changed and held-constant "
        "dimensions at anchor plus the follow-up horizon (default 72 hours). Exclude unknown, multiple, other-side or "
        "other values of the changed dimension. Hold project, workflow family, originating system, provider, client, "
        "workload class, requested model and effort, and workflow definition constant except the changed dimension. "
        "A dimension with a declared value in the eligible pool is supported. Unknown or multiple values in a supported "
        "dimension and strata without both sides are unmatched. A request's outcomes follow AT02 lineage as of as_of, "
        "so a later contradictory start can change membership in an unpinned read. Use outcomes first seen by the horizon. "
        "An outcome first seen after it never decides delivery or any other fact. Classify delivery from link, attempt "
        "and boundary receipts timed by the horizon. One-way rule: an absent link, boundary or delivery receipt becomes "
        "not_by_horizon only if the outcome has a terminal report by as_of. Qualifying reports use the outcome's exact "
        "OA Run proof or a clean task group with a start, end and terminal state naming that outcome alone. A report "
        "survives later conflicting receipts. A group that never had a clean single-outcome terminal state supplies no "
        "report, so a task group naming two outcomes is a report for neither. A conflicting_link, ambiguous_attempts or "
        "invalid_boundary timed by the horizon stays unknown. For the delivery evidence of a request's own outcomes, "
        "the only change a receipt timed after the horizon can make is unknown to not_by_horizon, never back. "
        "Receipts timed after as_of never change a pinned read. Report verified results, verified given delivery evidence, "
        "repairs, known use, verified downstream use and coverage alongside the elapsed distributions. Each stratum is weighted by its share of "
        "both sides' matched requests. Per metric renormalize over strata with positive denominators on both sides. "
        "Report rate changes in percentage points with normal intervals (z 1.96, Agresti-Coull variance at the boundary). "
        "An established change requires a comparable claim, an interval excluding zero and at least two requests per "
        "side in every contributing stratum. A zero-variance count stratum prevents an established claim. Withhold claims "
        "for insufficient comparisons, empty denominators, required evidence absent on both sides or a coverage change "
        "over ten percentage points. Fewer than ten matched requests on a side is descriptive. The comparison key binds "
        "the request, definitions, metric versions and windows.",
        f"Review verdicts, {_TIMER} and human-authenticated commands are retired; {_REPAIRS}, {_BY_ORIGIN} and {_INTERACTION} "
        "replace them. A comparison_key from an earlier version does not match."),
    "successor_effort_and_repairs": (
        "Group restricted outcomes by kind and workflow identity. Count exact exclusively linked native-session cost "
        "once. Shared or missing attribution is null. Count distinct repair references and tool-call digests. "
        "Count recorded operator commands by sender in interventions_by_origin. Elapsed time is first to last receipt "
        "and waiting is the union of closed wait intervals.",
        f"human_interventions called every command human and is retired with human acceptance ({_VERDICT}); {_BY_ORIGIN} and "
        f"{_INTERACTION} replace them."),
    "economics_effort_results": (
        "Within the last-receipt cohort count distinct attempt_id values per outcome, falling back to distinct session.bound "
        "events. Count recorded repair references once. Report zero only where complete refinement capture establishes "
        "observation and keep unavailable counts null. Sum known measurements with their observed and complete "
        "denominators. Sum recorded passed and failed checks. Sum outcome elapsed spans from first to last receipt "
        "and use the union of closed wait intervals for each outcome's waiting seconds.",
        f"human_interventions called every command human and is retired; {_BY_ORIGIN} replaces it."),
    "feature_attempt_history": (
        "Select outcomes by producer feature_id and milestone_outcome_id lineage. Group receipts by explicit attempt_id "
        "and order by first receipt. Receipts without an attempt id form an unidentified attempt. Compare model, effort, "
        "workflow, policy revision and scope revision on consecutive identified attempts. An exclusive native session "
        "counts for its feature. Sessions spanning features or milestone orchestration are shared_across_features. "
        "Sessions also owned outside the milestone are shared_outside_milestone with unsplit dollars. Milestone tokens "
        "combine feature_exclusive and shared_across_features. Report results, repairs, checks and commands by sender.",
        f"Acceptance ({_VERDICT}) and authenticated intents ({_COMMAND}) are retired; {_INTERACTION} and {_BY_ORIGIN} replace them."),
    "effort_experiment_comparison": (
        "Use feature history to assign a feature to the arm matched by all of its settings-bearing attempts. Mixed and "
        "unassigned features are excluded. Within each arm report delivered features, exclusive tokens and API-equivalent "
        "dollars per delivered feature, attempts, repairs and failed checks. The decision rule requires both arms to "
        "reach min_delivered_per_arm. It favors the candidate if its exclusive tokens per delivered feature drop by at "
        "least min_token_drop and its attempts plus repairs per feature do not increase.",
        f"Review verdicts ({_VERDICT}) are retired; {_INTERACTION} replaces them."),
}


def _raised_version(derivation: str, restatement: str | None = None) -> str:
    """Advance the derivation version, retaining its text unless a restatement replaces it."""
    match = re.match(r"Version (\d+)\. ", derivation)
    previous = int(match.group(1)) if match else 1
    text = derivation[match.end():] if match else derivation
    return f"Version {previous + 1}. {restatement if restatement is not None else text}"


def _retire_row(row: dict[str, Any]) -> dict[str, Any]:
    metric_id = row["metric_id"]
    if metric_id in RETIRED_METRICS:
        source, replacement = RETIRED_METRICS[metric_id]
        shown = " The page no longer shows it." if row["surface"] == "page" else ""
        return {**row, "derivation": _raised_version(row["derivation"]),
                "caveats": f"{row['caveats']} Retired {RETIRED_ON} ({RETIRED_REASON}): its value can come only from {source}. "
                           f"Restricted reads keep the key, read null and list it under retired; {replacement} replaces it.{shown} "
                           "Public datasets are unchanged.",
                "surface": "machine-only"}
    if metric_id in RESTATED_METRICS:
        derivation, caveat = RESTATED_METRICS[metric_id]
        return {**row, "derivation": _raised_version(row["derivation"], derivation),
                "caveats": f"{row['caveats']} Restated {RETIRED_ON} ({RETIRED_REASON}): {caveat}"}
    return row


assert set(RETIRED_METRICS) | set(RESTATED_METRICS) <= {row["metric_id"] for row in CATALOG}
CATALOG = tuple(_retire_row(row) for row in CATALOG)

PAGE_METRIC_IDS = frozenset(row["metric_id"] for row in CATALOG if row["surface"] == "page")


def catalog_rows() -> list[dict[str, Any]]:
    """Return stable catalog rows without exposing mutable module objects."""
    return [json.loads(json.dumps(row)) for row in CATALOG]


def _number(value: Any) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return 0.0
    return result if math.isfinite(result) else 0.0


def _integer(value: Any) -> int:
    return max(0, int(_number(value)))


def _rounded(value: float, digits: int = 6) -> float:
    return round(value, digits)


def _optional_number(value: Any, *, minimum: float | None = None, maximum: float | None = None) -> float | None:
    if isinstance(value, bool):
        return None
    try:
        result = float(value)
    except (TypeError, ValueError, OverflowError):
        return None
    if not math.isfinite(result) or (minimum is not None and result < minimum) or (maximum is not None and result > maximum):
        return None
    return result


def _safe_identifier(value: Any, default: str = "unknown") -> str:
    text = str(value or "").strip()
    return text if re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_.:+-]{0,159}", text) else default


def _safe_timestamp(value: Any) -> str | None:
    if not isinstance(value, str) or not value.strip():
        return None
    text = value.strip()
    try:
        parsed = dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        return None
    if parsed.tzinfo is None:
        return None
    return text


def _day(value: Any) -> str | None:
    text = str(value or "")
    if len(text) < 10:
        return None
    if len(text) == 10:
        candidate = text
    else:
        try:
            parsed = dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
        except ValueError:
            return None
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=dt.timezone.utc)
        candidate = parsed.astimezone(dt.timezone.utc).date().isoformat()
    try:
        dt.date.fromisoformat(candidate)
    except ValueError:
        return None
    return candidate


def _add_days(day: str, amount: int) -> str:
    return (dt.date.fromisoformat(day) + dt.timedelta(days=amount)).isoformat()


def _quota_freshness(value: Any) -> str:
    aliases = {"fresh": "available", "capture_error": "error"}
    status = aliases.get(_safe_identifier(value, "unavailable").lower(), _safe_identifier(value, "unavailable").lower())
    return status if status in {"available", "stale", "retained_last_good", "unavailable", "error"} else "unavailable"


def _quota_window_label(provider: str, window: str) -> str:
    labels = {
        ("anthropic", "five_hour"): "Five-hour",
        ("anthropic", "seven_day"): "Seven-day",
        ("openai", "primary"): "Primary",
        ("openai", "secondary"): "Secondary",
    }
    return labels.get((provider, window), window.replace("_", " ").replace("-", " ").strip().title() or "Reported window")


def _quota_display_label(value: Any, provider: str, window: str) -> str:
    text = str(value or "").strip()
    if text and len(text) <= 80 and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 ()/_.+-]*", text):
        return text
    return _quota_window_label(provider, window)


def _select_quota_windows(provider: str, rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    known_order = {
        "anthropic": ("five_hour", "seven_day"),
        "openai": ("primary", "secondary"),
    }[provider]
    by_key = {str(row["window"]): row for row in rows}
    chosen = [by_key[key] for key in known_order if key in by_key][:MAX_CAPACITY_WINDOWS_PER_PROVIDER]
    remaining = [row for row in rows if row["window"] not in {item["window"] for item in chosen}]
    remaining.sort(
        key=lambda row: (
            row.get("window_minutes") is None,
            _number(row.get("window_minutes")),
            str(row.get("window")),
        )
    )
    slots = MAX_CAPACITY_WINDOWS_PER_PROVIDER - len(chosen)
    if slots >= 2 and len(remaining) > 1:
        chosen.extend([remaining[0], remaining[-1]])
    elif slots and remaining:
        chosen.append(remaining[-1] if len(chosen) == 1 else remaining[0])
    return chosen[:MAX_CAPACITY_WINDOWS_PER_PROVIDER]


def _capacity_now(snapshot: dict[str, Any]) -> dict[str, Any]:
    metrics = snapshot.get("metrics") if isinstance(snapshot.get("metrics"), dict) else {}
    cost = metrics.get("cost") if isinstance(metrics.get("cost"), dict) else {}
    usage_left = cost.get("usage_left") if isinstance(cost.get("usage_left"), dict) else {}
    providers: list[dict[str, Any]] = []
    for provider, display_label in (("anthropic", "Claude (Anthropic)"), ("openai", "Codex (OpenAI)")):
        raw = usage_left.get(provider) if isinstance(usage_left.get(provider), dict) else {}
        inherited_observed = _safe_timestamp(raw.get("observed_at"))
        inherited_age = _optional_number(raw.get("age_hours"), minimum=0)
        inherited_freshness = _quota_freshness(raw.get("freshness_status") or raw.get("quota_status") or raw.get("remaining_status"))
        inherited_capture = _safe_identifier(raw.get("capture_status"), "unavailable")
        inherited_source = _safe_identifier(raw.get("source"), "unavailable")
        normalized: list[dict[str, Any]] = []
        seen: set[str] = set()
        raw_windows = raw.get("quota_windows") if isinstance(raw.get("quota_windows"), list) else []
        for item in raw_windows:
            if not isinstance(item, dict):
                continue
            window = _safe_identifier(item.get("window"), "")
            if not window or window in seen:
                continue
            seen.add(window)
            remaining = _optional_number(item.get("remaining_percent"), minimum=0, maximum=100)
            used = _optional_number(item.get("used_percent"), minimum=0, maximum=100)
            minutes = _optional_number(item.get("window_minutes"), minimum=1)
            normalized.append(
                {
                    "provider": provider,
                    "window": window,
                    "display_label": _quota_display_label(item.get("display_label"), provider, window),
                    "remaining_percent": _rounded(remaining, 2) if remaining is not None else None,
                    "used_percent": _rounded(used, 2) if used is not None else None,
                    "window_minutes": int(minutes) if minutes is not None else None,
                    "resets_at": _safe_timestamp(item.get("resets_at")),
                    "observed_at": _safe_timestamp(item.get("observed_at")) or inherited_observed,
                    "age_hours": _rounded(age, 2) if (age := _optional_number(item.get("age_hours"), minimum=0)) is not None else inherited_age,
                    "freshness_status": _quota_freshness(item.get("freshness_status") or inherited_freshness),
                    "capture_status": _safe_identifier(item.get("capture_status"), inherited_capture),
                    "source": _safe_identifier(item.get("source"), inherited_source),
                }
            )
        selected = _select_quota_windows(provider, normalized)
        providers.append(
            {
                "provider": provider,
                "display_label": display_label,
                "freshness_status": inherited_freshness,
                "capture_status": inherited_capture,
                "source": inherited_source,
                "observed_at": inherited_observed,
                "age_hours": _rounded(inherited_age, 2) if inherited_age is not None else None,
                "freshness_max_age_hours": _rounded(max_age, 3) if (max_age := _optional_number(raw.get("freshness_max_age_hours"), minimum=0)) is not None else None,
                "reported_window_count": len(normalized),
                "shown_window_count": len(selected),
                "additional_windows": max(0, len(normalized) - len(selected)),
                "windows": selected,
            }
        )
    return {
        "providers": providers,
        "provider_count": len(providers),
        "max_windows_per_provider": MAX_CAPACITY_WINDOWS_PER_PROVIDER,
    }


def _median(values: Iterable[Any]) -> float | None:
    clean = [_number(value) for value in values if value is not None and math.isfinite(_number(value))]
    return _rounded(statistics.median(clean), 3) if clean else None


def _top_rows(values: dict[str, dict[str, float]], value_key: str, *, top_n: int = TOP_N) -> list[dict[str, Any]]:
    ordered = sorted(values.items(), key=lambda item: (-_number(item[1].get(value_key)), item[0]))
    rows = [{"label": label, **{key: _rounded(value) for key, value in fields.items()}} for label, fields in ordered[:top_n]]
    tail = ordered[top_n:]
    if tail:
        keys = sorted({key for _, fields in tail for key in fields})
        rows.append(
            {
                "label": "other",
                **{key: _rounded(sum(_number(fields.get(key)) for _, fields in tail)) for key in keys},
                "other_count": len(tail),
            }
        )
    return rows


def _bucket_series(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Sum adjacent rows into at most MAX_TREND_POINTS exact buckets."""
    if not rows:
        return []
    width = max(1, math.ceil(len(rows) / MAX_TREND_POINTS))
    output: list[dict[str, Any]] = []
    for index in range(0, len(rows), width):
        group = rows[index : index + width]
        numeric_keys = sorted({key for row in group for key, value in row.items() if key not in {"date", "from", "to"} and isinstance(value, (int, float))})
        bucket = {
            "from": str(group[0].get("date") or group[0].get("from")),
            "to": str(group[-1].get("date") or group[-1].get("to")),
        }
        for key in numeric_keys:
            if key == "median_round_minutes":
                bucket[key] = _median(row.get(key) for row in group if row.get(key) is not None)
            else:
                bucket[key] = _rounded(sum(_number(row.get(key)) for row in group))
        output.append(bucket)
    return output


def _bucket_round_series(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Aggregate consecutive calendar days while preserving round-level medians."""
    if not rows:
        return []
    width = max(1, math.ceil(len(rows) / MAX_TREND_POINTS))
    output: list[dict[str, Any]] = []
    for index in range(0, len(rows), width):
        group = rows[index : index + width]
        durations = [duration for row in group for duration in row.get("_durations", [])]
        output.append(
            {
                "from": str(group[0]["date"]),
                "to": str(group[-1]["date"]),
                "accepted": sum(_integer(row.get("accepted")) for row in group),
                "not_accepted": sum(_integer(row.get("not_accepted")) for row in group),
                "rounds": sum(_integer(row.get("rounds")) for row in group),
                "median_round_minutes": _median(durations),
            }
        )
    return output


def _usage_days(snapshot: dict[str, Any]) -> tuple[list[dict[str, Any]], dict[str, list[dict[str, Any]]]]:
    observatory = snapshot.get("metrics", {}).get("observatory", {})
    aggregate: dict[str, dict[str, Any]] = {}
    raw_by_day: dict[str, list[dict[str, Any]]] = defaultdict(list)
    for raw in observatory.get("daily", []) if isinstance(observatory.get("daily"), list) else []:
        if not isinstance(raw, dict) or not (day := _day(raw.get("date"))):
            continue
        raw_by_day[day].append(raw)
        item = aggregate.setdefault(
            day,
            {
                "date": day,
                "tokens": 0.0,
                "cost_usd": 0.0,
                "unpriced_tokens": 0.0,
                "session_days": 0.0,
                "anthropic_tokens": 0.0,
                "openai_tokens": 0.0,
                "wsl_tokens": 0.0,
                "windows_tokens": 0.0,
            },
        )
        tokens = _number(raw.get("tokens"))
        item["tokens"] += tokens
        item["cost_usd"] += _number(raw.get("cost_usd"))
        item["unpriced_tokens"] += _number(raw.get("unpriced_tokens"))
        item["session_days"] += _number(raw.get("sessions"))
        vendor = str(raw.get("vendor") or "")
        host = str(raw.get("host_os") or "")
        if vendor in {"anthropic", "openai"}:
            item[f"{vendor}_tokens"] += tokens
        if host in {"wsl", "windows"}:
            item[f"{host}_tokens"] += tokens
    return [aggregate[key] for key in sorted(aggregate)], raw_by_day


def _attention_source(snapshot: dict[str, Any]) -> dict[str, Any]:
    metrics = snapshot.get("metrics") if isinstance(snapshot.get("metrics"), dict) else {}
    value = metrics.get("attention") if isinstance(metrics.get("attention"), dict) else {}
    coverage = value.get("coverage") if isinstance(value.get("coverage"), dict) else {}
    coverage_from = _day(coverage.get("from"))
    coverage_to = _day(coverage.get("to"))
    if coverage_from and coverage_to and coverage_from > coverage_to:
        coverage_from = coverage_to = None
    publication_enabled = value.get("publication_enabled") is True
    return {
        "publication_enabled": publication_enabled,
        "status": _safe_identifier(value.get("status"), "unavailable") if publication_enabled else "disabled",
        "finalization_status": _safe_identifier(
            value.get("finalization_status"),
            "current_date_pending_utc_close" if publication_enabled else "not_applicable",
        ),
        "coverage": {"from": coverage_from, "to": coverage_to},
        "days": value.get("days") if isinstance(value.get("days"), list) else [],
    }


def _attention_days(snapshot: dict[str, Any]) -> tuple[dict[str, Any], list[dict[str, Any]]]:
    source = _attention_source(snapshot)
    if not source["publication_enabled"]:
        return source, []
    rows: list[dict[str, Any]] = []
    for raw in source["days"]:
        if not isinstance(raw, dict) or raw.get("source") != "operator_timer" or not (day := _day(raw.get("date"))):
            continue
        project_id = _public_project_key(raw.get("project_id"))
        seconds = raw.get("attention_seconds")
        segments = raw.get("interval_segments")
        transitions = raw.get("transitions_in")
        modes = raw.get("mode_seconds") if isinstance(raw.get("mode_seconds"), dict) else {}
        if (
            not project_id
            or not isinstance(seconds, int)
            or isinstance(seconds, bool)
            or seconds <= 0
            or not isinstance(segments, int)
            or isinstance(segments, bool)
            or segments <= 0
            or not isinstance(transitions, int)
            or isinstance(transitions, bool)
            or transitions < 0
            or set(modes) != set(ATTENTION_MODES)
            or any(not isinstance(modes[mode], int) or isinstance(modes[mode], bool) or modes[mode] < 0 for mode in ATTENTION_MODES)
            or sum(modes[mode] for mode in ATTENTION_MODES) != seconds
        ):
            continue
        rows.append(
            {
                "date": day,
                "project_id": project_id,
                "attention_seconds": seconds,
                "interval_segments": segments,
                "mode_seconds": {mode: modes[mode] for mode in ATTENTION_MODES},
                "transitions_in": transitions,
            }
        )
    rows.sort(key=lambda row: (row["date"], row["project_id"]))
    return source, rows


def _attention_ledger_row(project_id: str, values: dict[str, Any], *, other_count: int | None = None) -> dict[str, Any]:
    seconds = _integer(values.get("attention_seconds"))
    has_attention = bool(values.get("has_attention"))
    stewardship = sum(_integer(values.get(mode)) for mode in ("guide", "review", "rework"))
    row = {
        "project_id": project_id,
        "recorded_attention_hours": _rounded(seconds / 3600) if has_attention else None,
        "stewardship_hours": _rounded(stewardship / 3600) if has_attention else None,
        "rework_hours": _rounded(_integer(values.get("rework")) / 3600) if has_attention else None,
        "transitions_in": _integer(values.get("transitions_in")) if has_attention else None,
        "api_equivalent_cost_usd": _rounded(_number(values.get("api_equivalent_cost_usd"))),
        "unpriced_tokens": _integer(values.get("unpriced_tokens")),
    }
    if other_count is not None:
        row["other_count"] = other_count
    return row


def _attention_economics(
    snapshot: dict[str, Any],
    key: str,
    from_day: str,
    to_day: str,
    usage_rows: list[dict[str, Any]],
) -> dict[str, Any]:
    source, all_rows = _attention_days(snapshot)
    selected = [row for row in all_rows if from_day <= row["date"] <= to_day]
    total_seconds = sum(row["attention_seconds"] for row in selected)
    mode_totals = {mode: sum(row["mode_seconds"][mode] for row in selected) for mode in ATTENTION_MODES}
    observatory = snapshot.get("metrics", {}).get("observatory", {})
    project_rows = observatory.get("projects") if isinstance(observatory.get("projects"), list) else []
    code_to_public: dict[str, str] = {}
    public_to_code: dict[str, str] = {}
    for row in project_rows:
        if not isinstance(row, dict):
            continue
        code = _public_project_key(row.get("project_code"))
        public_id = _public_project_key(row.get("project_id"))
        if code and public_id:
            code_to_public[code] = public_id
            public_to_code[public_id] = code
    projects: dict[str, dict[str, Any]] = defaultdict(lambda: defaultdict(float))
    for row in selected:
        values = projects[row["project_id"]]
        values["has_attention"] = True
        values["attention_seconds"] += row["attention_seconds"]
        values["transitions_in"] += row["transitions_in"]
        for mode in ATTENTION_MODES:
            values[mode] += row["mode_seconds"][mode]
    if source["publication_enabled"]:
        for row in usage_rows:
            public_id = _public_project_key(row.get("project_id")) if isinstance(row, dict) else ""
            if not public_id:
                continue
            project_code = public_to_code.get(public_id, public_id)
            values = projects[project_code]
            cost_value = row.get("api_equivalent_cost_usd") if "api_equivalent_cost_usd" in row else row.get("cost_usd")
            values["api_equivalent_cost_usd"] += _number(cost_value)
            values["unpriced_tokens"] += _integer(row.get("unpriced_tokens"))
    ordered = sorted(projects.items(), key=lambda item: (-_number(item[1].get("attention_seconds")), item[0]))
    ledger = [
        _attention_ledger_row(code_to_public.get(project_id, project_id), values)
        for project_id, values in ordered[:TOP_N]
    ]
    tail = ordered[TOP_N:]
    if tail:
        combined: dict[str, Any] = defaultdict(float)
        combined["has_attention"] = any(bool(values.get("has_attention")) for _, values in tail)
        for _project_id, values in tail:
            for field in (
                "attention_seconds",
                "transitions_in",
                "plan",
                "guide",
                "review",
                "rework",
                "direct",
                "api_equivalent_cost_usd",
                "unpriced_tokens",
            ):
                combined[field] += _number(values.get(field))
        ledger.append(_attention_ledger_row("other", combined, other_count=len(tail)))
    coverage = source["coverage"]
    dropoff: int | None = None
    dropoff_comparison: dict[str, str] | None = None
    if key != "all" and source["publication_enabled"] and source["status"] in {"available", "no_records"}:
        equal_days = (dt.date.fromisoformat(to_day) - dt.date.fromisoformat(from_day)).days + 1
        expected_to = _add_days(to_day, -1) if source["finalization_status"] == "current_date_pending_utc_close" else to_day
        comparison_from = _add_days(expected_to, 1 - equal_days)
        prior_from = _add_days(comparison_from, -equal_days)
        prior_to = _add_days(comparison_from, -1)
        if coverage["from"] and coverage["to"] and coverage["from"] <= prior_from and coverage["to"] >= expected_to:
            current_projects = {row["project_id"] for row in all_rows if comparison_from <= row["date"] <= expected_to}
            prior_projects = {row["project_id"] for row in all_rows if prior_from <= row["date"] <= prior_to}
            dropoff = len(prior_projects - current_projects)
            dropoff_comparison = {
                "from": comparison_from,
                "to": expected_to,
                "prior_from": prior_from,
                "prior_to": prior_to,
            }
    has_records = bool(selected)
    transitions = sum(row["transitions_in"] for row in selected)
    top_seconds = max((values.get("attention_seconds", 0) for values in projects.values() if values.get("has_attention")), default=0)
    totals = {
        "recorded_attention_hours": _rounded(total_seconds / 3600) if has_records else None,
        "stewardship_attention_hours": _rounded(sum(mode_totals[mode] for mode in ("guide", "review", "rework")) / 3600) if has_records else None,
        "rework_attention_hours": _rounded(mode_totals["rework"] / 3600) if has_records else None,
        "rework_share": _rounded(mode_totals["rework"] / total_seconds) if total_seconds else None,
        "recorded_project_transitions": transitions if has_records else None,
        "top_project_share": _rounded(_number(top_seconds) / total_seconds) if total_seconds else None,
        "dropoff_projects": dropoff,
    }
    composition = [
        {
            "mode": mode,
            "seconds": mode_totals[mode] if has_records else None,
            "hours": _rounded(mode_totals[mode] / 3600) if has_records else None,
            "share": _rounded(mode_totals[mode] / total_seconds) if total_seconds else None,
        }
        for mode in ATTENTION_MODES
    ]
    return {
        "publication_enabled": source["publication_enabled"],
        "status": source["status"],
        "finalization_status": source["finalization_status"],
        "coverage": dict(coverage),
        "has_records": has_records,
        "totals": totals,
        "dropoff_comparison": dropoff_comparison,
        "mode_composition": composition,
        "project_ledger": ledger if source["publication_enabled"] else [],
    }


def _rounds(snapshot: dict[str, Any]) -> list[dict[str, Any]]:
    value = snapshot.get("metrics", {}).get("ledger", {}).get("rounds", [])
    return [row for row in value if isinstance(row, dict) and _day(row.get("ended_at"))] if isinstance(value, list) else []


def _measurement(snapshot: dict[str, Any], from_day: str, to_day: str) -> dict[str, Any]:
    daily = snapshot.get("metrics", {}).get("measurement", {}).get("daily", [])
    healthy = 0
    total = 0
    latest_gaps: set[str] = set()
    for item in daily if isinstance(daily, list) else []:
        day = _day(item.get("date")) if isinstance(item, dict) else None
        if not day or not (from_day <= day <= to_day):
            continue
        sources = item.get("sources") if isinstance(item.get("sources"), dict) else {}
        for source in sources.values():
            counts = source.get("status_counts") if isinstance(source, dict) and isinstance(source.get("status_counts"), dict) else {}
            for status, count in counts.items():
                total += _integer(count)
                if status == "ok":
                    healthy += _integer(count)
        latest_gaps.update(str(gap) for gap in item.get("latest_gaps", []) if isinstance(gap, str))
    return {
        "healthy": healthy,
        "total": total,
        "ratio": _rounded(healthy / total) if total else None,
        "latest_gap_count": len(latest_gaps),
    }


def _window(
    snapshot: dict[str, Any],
    key: str,
    from_day: str,
    to_day: str,
    usage_days: list[dict[str, Any]],
    usage_raw: dict[str, list[dict[str, Any]]],
    all_rounds: list[dict[str, Any]],
) -> dict[str, Any]:
    selected_map = {row["date"]: row for row in usage_days if from_day <= row["date"] <= to_day}
    selected_days: list[dict[str, Any]] = []
    cursor = from_day
    while cursor <= to_day:
        selected_days.append(
            selected_map.get(
                cursor,
                {
                    "date": cursor,
                    "tokens": 0,
                    "cost_usd": 0.0,
                    "unpriced_tokens": 0,
                    "session_days": 0,
                    "anthropic_tokens": 0,
                    "openai_tokens": 0,
                    "wsl_tokens": 0,
                    "windows_tokens": 0,
                },
            )
        )
        cursor = _add_days(cursor, 1)
    raw_rows = [row for day in sorted(usage_raw) if from_day <= day <= to_day for row in usage_raw[day]]
    selected_rounds = [row for row in all_rounds if from_day <= str(_day(row.get("ended_at"))) <= to_day]
    summary = {
        "tokens": _integer(sum(_number(row.get("tokens")) for row in selected_days)),
        "cost_usd": _rounded(sum(_number(row.get("cost_usd")) for row in selected_days)),
        "unpriced_tokens": _integer(sum(_number(row.get("unpriced_tokens")) for row in selected_days)),
        "session_days": _integer(sum(_number(row.get("session_days")) for row in selected_days)),
        "active_days": sum(bool(_number(row.get("tokens")) or _number(row.get("session_days"))) for row in selected_days),
    }
    vendor = {
        name: {"tokens": sum(_number(row.get(f"{name}_tokens")) for row in selected_days)}
        for name in ("anthropic", "openai")
    }
    host = {
        name: {"tokens": sum(_number(row.get(f"{name}_tokens")) for row in selected_days)}
        for name in ("wsl", "windows")
    }
    projects: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    for row in raw_rows:
        if not (_number(row.get("tokens")) or _number(row.get("sessions"))):
            continue
        project_id = str(row.get("project_id") or "unknown")
        projects[project_id]["tokens"] += _number(row.get("tokens"))
        projects[project_id]["cost_usd"] += _number(row.get("cost_usd"))
        projects[project_id]["session_days"] += _number(row.get("sessions"))
    spec_groups: dict[str, list[dict[str, Any]]] = defaultdict(list)
    round_days: dict[str, dict[str, Any]] = {}
    valid_durations: list[float] = []
    for row in selected_rounds:
        spec_groups[str(row.get("spec") or "unknown")].append(row)
        day = str(_day(row.get("ended_at")))
        item = round_days.setdefault(day, {"date": day, "accepted": 0, "not_accepted": 0, "rounds": 0, "median_round_minutes": None, "_durations": []})
        item["rounds"] += 1
        item["accepted" if bool(row.get("accepted")) else "not_accepted"] += 1
        duration = _number(row.get("duration_minutes")) if row.get("duration_minutes") is not None else None
        if duration is not None and 0 <= duration <= 2_880:
            valid_durations.append(duration)
            item["_durations"].append(duration)
    for item in round_days.values():
        item["median_round_minutes"] = _median(item["_durations"])
    cursor = from_day
    while cursor <= to_day:
        round_days.setdefault(cursor, {"date": cursor, "accepted": 0, "not_accepted": 0, "rounds": 0, "median_round_minutes": None, "_durations": []})
        cursor = _add_days(cursor, 1)
    accepted_specs = {spec for spec, rows in spec_groups.items() if any(bool(row.get("accepted")) for row in rows)}
    spec_values: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(float))
    recent_specs: list[dict[str, Any]] = []
    for spec, rows in spec_groups.items():
        latest = max(str(row.get("ended_at") or "") for row in rows)
        accepted = any(bool(row.get("accepted")) for row in rows)
        values = {
            "cost_usd": sum(_number(row.get("total_usd")) for row in rows),
            "tokens": sum(_number(row.get("total_tokens")) for row in rows),
            "findings": sum(_number(row.get("findings")) for row in rows),
            "rounds": len(rows),
        }
        spec_values[spec].update(values)
        recent_specs.append(
            {
                "spec": spec,
                "outcome": "accepted" if accepted else str(rows[-1].get("verdict") or "not accepted").lower(),
                "rounds": len(rows),
                "tokens": _integer(values["tokens"]),
                "cost_usd": _rounded(values["cost_usd"]),
                "findings": _integer(values["findings"]),
                "latest_at": latest,
            }
        )
    recent_specs.sort(key=lambda row: (str(row["latest_at"]), str(row["spec"])), reverse=True)
    rounds_cost = sum(_number(row.get("total_usd")) for row in selected_rounds)
    outcomes = {
        "accepted_features": len(accepted_specs),
        "terminal_specs": len(spec_groups),
        "acceptance_efficiency": _rounded(len(accepted_specs) / len(spec_groups)) if spec_groups else None,
        "mean_cost_per_accepted": _rounded(rounds_cost / len(accepted_specs)) if accepted_specs else None,
        "median_round_minutes": _median(valid_durations),
        "rounds": len(selected_rounds),
        "accepted_rounds": sum(bool(row.get("accepted")) for row in selected_rounds),
        "findings": _integer(sum(_number(row.get("findings")) for row in selected_rounds)),
        "cost_usd": _rounded(rounds_cost),
        "tokens": _integer(sum(_number(row.get("total_tokens")) for row in selected_rounds)),
        "unpriced_tokens": _integer(sum(_number(row.get("unpriced_tokens")) for row in selected_rounds)),
    }
    return {
        "key": key,
        "from": from_day,
        "to": to_day,
        "inclusive_days": (dt.date.fromisoformat(to_day) - dt.date.fromisoformat(from_day)).days + 1,
        "summary": summary,
        "by_vendor": [{"label": label, "tokens": _integer(fields["tokens"])} for label, fields in vendor.items()],
        "by_host_os": [{"label": label, "tokens": _integer(fields["tokens"])} for label, fields in host.items()],
        "project_count": len(projects),
        "bucket_tokens": {bucket: _integer(projects.get(bucket, {}).get("tokens")) for bucket in ("ad-hoc", "remote")},
        "top_projects": _top_rows(projects, "tokens"),
        "daily": _bucket_series(selected_days),
        "outcomes": outcomes,
        "rounds_by_day": _bucket_round_series([round_days[day] for day in sorted(round_days)]),
        "top_specs": _top_rows(spec_values, "cost_usd"),
        "recent_specs": recent_specs[:TOP_N],
        "measurement": _measurement(snapshot, from_day, to_day),
        "attention_economics": _attention_economics(snapshot, key, from_day, to_day, raw_rows),
        "investment_results": economics.report(snapshot, key) if key in ('7', '30', '90', 'all') else None,
    }


def _comparison_slice(window: dict[str, Any], *, usage_covered: bool, rounds_covered: bool) -> dict[str, Any]:
    """Keep only fixed-cardinality values needed for equal-window tile deltas."""
    summary = window.get("summary") if isinstance(window.get("summary"), dict) else {}
    outcomes = window.get("outcomes") if isinstance(window.get("outcomes"), dict) else {}
    return {
        "from": window.get("from"),
        "to": window.get("to"),
        "summary": {key: summary.get(key) for key in ("tokens", "cost_usd", "session_days", "active_days")} if usage_covered else None,
        "project_count": window.get("project_count") if usage_covered else None,
        "bucket_tokens": dict(window.get("bucket_tokens") or {}) if usage_covered else None,
        "outcomes": {
            key: outcomes.get(key)
            for key in (
                "accepted_features",
                "acceptance_efficiency",
                "mean_cost_per_accepted",
                "median_round_minutes",
                "rounds",
                "accepted_rounds",
                "findings",
                "cost_usd",
            )
        } if rounds_covered else None,
    }


def build_page_envelope(snapshot: dict[str, Any]) -> dict[str, Any]:
    """Create the exact, bounded client payload from the complete snapshot."""
    usage_days, usage_raw = _usage_days(snapshot)
    all_rounds = _rounds(snapshot)
    _attention, attention_rows = _attention_days(snapshot)
    collection_day = _day(snapshot.get("collection", {}).get("date")) or dt.datetime.now(dt.timezone.utc).date().isoformat()
    available_days = [row["date"] for row in usage_days] + [str(_day(row.get("ended_at"))) for row in all_rounds] + [row["date"] for row in attention_rows]
    available_days = sorted(day for day in available_days if day and day != "None")
    available_from = available_days[0] if available_days else collection_day
    available_to = max(collection_day, available_days[-1]) if available_days else collection_day
    usage_from = min((row["date"] for row in usage_days), default=None)
    rounds_from = min((str(_day(row.get("ended_at"))) for row in all_rounds), default=None)
    windows: dict[str, Any] = {}
    for days in WINDOW_DAYS:
        from_day = max(available_from, _add_days(available_to, -(days - 1)))
        current = _window(snapshot, str(days), from_day, available_to, usage_days, usage_raw, all_rounds)
        equal_days = current["inclusive_days"]
        prior_from = _add_days(from_day, -equal_days)
        prior_to = _add_days(from_day, -1)
        usage_covered = bool(usage_from and prior_from >= usage_from)
        rounds_covered = bool(rounds_from and prior_from >= rounds_from)
        if usage_covered or rounds_covered:
            prior = _window(snapshot, f"prior-{days}", prior_from, prior_to, usage_days, usage_raw, all_rounds)
            current["comparison"] = _comparison_slice(prior, usage_covered=usage_covered, rounds_covered=rounds_covered)
        else:
            current["comparison"] = None
        windows[str(days)] = current
    windows["all"] = _window(snapshot, "all", available_from, available_to, usage_days, usage_raw, all_rounds)
    windows["all"]["comparison"] = None

    metrics = snapshot.get("metrics", {})
    timing_windows = metrics.get("execution_timing", {}).get("windows", {})
    for key, window in windows.items():
        if key in timing_windows:
            window["execution_timing"] = timing_windows[key]
    observatory = metrics.get("observatory", {}) if isinstance(metrics.get("observatory"), dict) else {}
    reliability = metrics.get("reliability", {}) if isinstance(metrics.get("reliability"), dict) else {}
    now = metrics.get("now", {}) if isinstance(metrics.get("now"), dict) else {}
    loop_history = metrics.get("loop_history", {}) if isinstance(metrics.get("loop_history"), dict) else {}
    roots = observatory.get("source_roots") if isinstance(observatory.get("source_roots"), list) else []
    root_rows = [
        {
            "root_id": str(row.get("root_id") or "unknown"),
            "vendor": str(row.get("vendor") or "unknown"),
            "host_os": str(row.get("host_os") or "unknown"),
            "status": str(row.get("status") or "unknown"),
            "files": _integer(row.get("files")),
            "file_errors": _integer(row.get("error_files")),
            "last_success_at": row.get("last_success_at") or row.get("last_scan_at"),
        }
        for row in roots[:4]
        if isinstance(row, dict)
    ]
    checks = reliability.get("checks") if isinstance(reliability.get("checks"), list) else []
    safe_checks = [
        {"name": str(row.get("name") or "unknown"), "status": str(row.get("status") or "unknown"), "detail": str(row.get("detail") or "unavailable")}
        for row in checks
        if isinstance(row, dict)
    ][:24]
    totals = observatory.get("totals") if isinstance(observatory.get("totals"), dict) else {}
    by_vendor = observatory.get("by_vendor") if isinstance(observatory.get("by_vendor"), dict) else {}
    by_host = observatory.get("by_host_os") if isinstance(observatory.get("by_host_os"), dict) else {}
    by_model = observatory.get("by_model") if isinstance(observatory.get("by_model"), dict) else {}
    page = {
        "schema_version": PAGE_SCHEMA_VERSION,
        "payload_kind": "bounded_page_envelope",
        "generated_at": snapshot.get("generated_at"),
        "collection_date": collection_day,
        "coverage": {"from": available_from, "to": available_to},
        "default_window": "30",
        "catalog": catalog_rows(),
        "capacity_now": _capacity_now(snapshot),
        "point_in_time": {
            "totals": {
                "sessions": _integer(totals.get("sessions")),
                "tokens": _integer(totals.get("tokens")),
                "cost_usd": _rounded(_number(totals.get("cost_usd"))),
                "unpriced_tokens": _integer(totals.get("unpriced_tokens")),
            },
            "by_vendor": [
                {"label": vendor, "tokens": _integer((by_vendor.get(vendor) or {}).get("tokens")), "sessions": _integer((by_vendor.get(vendor) or {}).get("sessions")), "cost_usd": _rounded(_number((by_vendor.get(vendor) or {}).get("cost_usd")))}
                for vendor in ("anthropic", "openai")
            ],
            "by_host_os": [
                {"label": host, "tokens": _integer((by_host.get(host) or {}).get("tokens")), "sessions": _integer((by_host.get(host) or {}).get("sessions")), "cost_usd": _rounded(_number((by_host.get(host) or {}).get("cost_usd")))}
                for host in ("wsl", "windows")
            ],
            "project_identities": len(observatory.get("projects", [])) if isinstance(observatory.get("projects"), list) else 0,
            "unregistered_candidates": _integer((observatory.get("unregistered_candidates") or {}).get("count")),
            "roots": root_rows,
            "top_models": _top_rows({str(model): dict(values) for model, values in by_model.items() if isinstance(values, dict)}, "tokens"),
            "doctor": {"status": str(reliability.get("status") or "unknown"), "checks": safe_checks},
            "cadence": {
                "missed_intervals": _integer((reliability.get("cadence") or {}).get("missed_intervals")),
                "longest_gap_minutes": _rounded(_number((reliability.get("cadence") or {}).get("longest_gap_minutes")), 1),
                "last_finish_at": (reliability.get("cadence") or {}).get("last_finish_at"),
            },
            "disk": {
                "runway_years": _rounded(_number((reliability.get("disk") or {}).get("runway_years")), 3),
                "measured_at": (reliability.get("disk") or {}).get("measured_at"),
            },
            "now": {
                "current_state": str(now.get("current_state") or "unknown"),
                "last_driver_event_at": now.get("last_driver_event_at"),
                "last_publish_at": now.get("last_publish_at"),
                "publish_status": str(now.get("publish_status") or "unknown"),
            },
            "reconciliation": str((observatory.get("reconciliation") or {}).get("status") or "unknown"),
            "store_integrity": str((observatory.get("store") or {}).get("integrity") or "unknown"),
            # The governed loop is retired; sections 05/07 render its datasets as frozen history.
            "loop_history": {
                "status": str(loop_history.get("status") or "unknown"),
                "retired_on": loop_history.get("retired_on"),
                "served_from": loop_history.get("served_from"),
                "last_collected_at": loop_history.get("last_collected_at"),
                "coverage_to": loop_history.get("coverage_to"),
            },
        },
        "windows": windows,
        "contract": {
            "top_n": TOP_N,
            "max_trend_points": MAX_TREND_POINTS,
            "max_capacity_windows_per_provider": MAX_CAPACITY_WINDOWS_PER_PROVIDER,
            "attention_modes": list(ATTENTION_MODES),
            "window_keys": ["7", "30", "90", "all"],
            "refresh_policy": cadence.page_policy(),
            "page_target_bytes": PAGE_TARGET_BYTES,
            "page_hard_limit_bytes": PAGE_HARD_LIMIT_BYTES,
            "complete_envelope": "data/telemetry.json",
            "machine_manifest": "data/machine/MANIFEST.json",
            "metric_catalog": "data/machine/metrics.jsonl",
            "tile_comparison": "current minus immediately preceding equal-length UTC window; unavailable for all-time",
        },
    }
    return page


def page_payload_text(page: dict[str, Any]) -> str:
    """Return the compact browser assignment and enforce the hard budget."""
    payload = "window.TELEMETRY=" + json.dumps(page, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + ";\n"
    size = len(payload.encode("utf-8"))
    if size >= PAGE_HARD_LIMIT_BYTES:
        raise ValueError(f"page_payload_exceeds_hard_limit:{size}")
    return payload


def surface_signature(page: dict[str, Any], window_key: str = "30") -> dict[str, int]:
    """Structural cardinality used by the scale-proof regression fixture."""
    window = page.get("windows", {}).get(window_key, {})
    point = page.get("point_in_time", {})
    capacity = page.get("capacity_now", {})
    attention = window.get("attention_economics", {}) if isinstance(window.get("attention_economics"), dict) else {}
    return {
        "catalog_page_metrics": sum(row.get("surface") == "page" for row in page.get("catalog", [])),
        "vendor_slices": len(point.get("by_vendor", [])),
        "host_slices": len(point.get("by_host_os", [])),
        "root_rows": len(point.get("roots", [])),
        "project_rank_rows": len(window.get("top_projects", [])),
        "model_rank_rows": len(point.get("top_models", [])),
        "trend_paths": 4,
        "spec_rank_rows": len(window.get("top_specs", [])),
        "ledger_preview_rows": len(window.get("recent_specs", [])),
        "capacity_provider_slots": len(capacity.get("providers", [])),
        "capacity_window_limit": _integer(capacity.get("provider_count")) * _integer(capacity.get("max_windows_per_provider")),
        "attention_mode_slots": len(attention.get("mode_composition", [])),
        "attention_ledger_rows": len(attention.get("project_ledger", [])),
        "economics_project_rows": len(window.get('investment_results', {}).get('projects', [])),
        "economics_trend_buckets": len(window.get('investment_results', {}).get('trend', [])),
    }
