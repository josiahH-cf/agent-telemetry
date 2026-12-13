# Outcome-adapter contract

Global provider telemetry gives every registered project sessions, usage,
cost, host environment, and UTC time without inspecting the project itself. An
outcome adapter adds project-native success, quality, publication, and cycle
time while preserving that no-crawl boundary.

An adapter is a read-only function with this logical interface:

```text
collect(source_configuration, collection_watermark) -> {
  specs[], rounds[], tests[], publications[], incidents[], provenance
}
```

Required properties:

1. Read only operator-configured evidence roots; never discover repositories by
   walking the machine.
2. Retain numeric facts, enums, stable project-native identifiers, timestamps,
   and evidence digests. Keep prose findings, commands, paths, and raw evidence
   pointers in the local tier only.
3. State exact, correlated, or unattributed linkage to provider sessions.
4. Make retry and incremental cursors transactional and reconstructable.
5. Emit UTC timestamps, explicit null versus zero, stable ordering, coverage
   bounds, and named skips for unknown or unavailable input.
6. Reconcile adapter totals with its source-native headline before publishing.
7. Add schemas, fixtures, manifest entries, privacy tests, and a migration note
   without changing historical closed records.

The governed feature-cycle adapter (`ingest_loop_snapshot` over the
`suite_state`, `agent_repo` and `spec_corpus` sources plus the usage-derived
round attribution) is the historical reference implementation. The loop was
retired on 2026-09-08: its datasets remain published unchanged, and each of its
sources is served from a sanitized last-good snapshot in the private state root
(`<source>-last-good.json`, `loop-usage-last-good.json`) whenever a live read is
unavailable or would shrink the recorded counts; such a source reports status
`historical` with the skip `cached_last_good` (and `source_shrunk` when a live
read was refused). A source the operator disables stays `disabled`, and the
store keeps its already-ingested loop rows either way, so the five loop datasets
never collapse to zero rows. The second adapter is the successor outcome-receipt
adapter described below; adding it required no provider-store or
project-identity redesign.

## Successor outcome receipts (2026-09-08)

`outcomes.py` is the second adapter: it reads only configured
`observatory.receipt_roots` (JSONL `outcome-receipts-v1` records appended by
the Obsidian Agent console rebuild's outcome runtime), keeps every event once
by its stable id with transactional per-file cursors, stores exact
environment/client/native identity in the local tier, and derives the public
`outcomes` dataset of counts and enums. Its tables are independent of the
retired suite's `ingest_loop_snapshot`, so an old refresh cannot erase new
receipts. Records of kind `usage.observed` with vendor `cursor` are the
supported Cursor CLI measurement source (no transcript parser exists for it);
they stay unpriced and are never merged into Claude Code because the model
matches. Receipt `environment` labels are normalised (stripped, lower-cased) and
must resolve to `personal` or `work`; any other value is rejected with the named
reason `environment_unknown`, and an absent label takes the receipt root's
environment. The read-only consumer boundary for first-party local consumers is
`consumer.py` (`telemetry-consumer-v1`).

## Consumer boundary health fields (2026-09-09)

`consumer_view` is additive; every earlier field is unchanged. Two objects
report the health of this installation's own collection and publication so a
first-party consumer (the Obsidian Agent Console) can show a broken public tier
without Agent Telemetry sending any alert:

```json
"publication": {
  "status": "success | failure | blocked | pending | unknown",
  "last_success_at": "UTC ISO-8601 with Z, or null",
  "last_attempt_at": "UTC ISO-8601 with Z, or null",
  "reason": "allowlisted publish reason such as collect_failed, or null",
  "detail": "one plain sentence; always a string"
},
"collection": {
  "status": "success | failure | unknown",
  "last_error": "sanitized run detail code when status is failure, else null",
  "observed_at": "UTC ISO-8601 with Z of the run's finish, or null"
}
```

`publication` is read from the state root's `publish-status.json` (status
`unknown` with null timestamps when the record is absent or unreadable; the
call never raises). `collection` is the latest completed store run: a run is
`success` only after the machine layers, schema validation and page outputs
were written, so `generation` never advances to a run whose public outputs
failed, and a failed run is visible immediately with a detail code such as
`outputs_failed:schema_validation_outcomes_enum:environment`. Both objects are
present in the `not-configured` (no store) view as well, with `collection` set
to `unknown`.



## Refinement metadata (2026-09-10)

The additive v1 receipt kinds `review.recorded`, `feedback.recorded`,
`human.intervention` and `tool.observed` retain only explicit verdict/basis,
stable references, command identity, tool-call digest and known tool status.
Optional workflow identity, policy revision, actual model/effort and repair
reference connect ordinary work to its measurements. Unknown extra fields are
discarded before storage; feedback words remain with the producer. Historical
reviews without a verdict remain unclassified. No provider parser is duplicated.

`telemetry-consumer-v1.quality` returns comparable-class groups and at most 100
recent outcome metadata rows; `outcomes_total` describes coverage. Cost is the
sum of exclusively linked observed native sessions. A session shared by multiple
outcomes remains `shared-session` with null per-outcome cost. No causal value,
quality or universally best model is inferred from this comparison. Acceptance
and effort definitions live in the metric catalog. Elapsed is the receipt span;
closed waiting intervals are unioned and open waits counted separately. These
are not operator attention. Public outcome rows retain their existing contract.

Install this compatible consumer before a producer emits these additive kinds.
No ledger reset, receipt rewrite, additional scan, or scheduler is required.

## Workspace accounting (2026-09-16)

Receipts may carry `usage_scope` (`turn` or `cumulative`) on `usage.observed`
and an opaque `attempt_id`; any other scope value is rejected as
`usage_scope_invalid`. `telemetry-consumer-v1.accounting` is additive. A
first-party consumer passes its explicit reporting map as scope `reporting`
(`workspace-reporting-v1`: declared repository keys with their groups and
checkout paths, canonical Project to group, and whether an unclaimed measured
repository forms its own group). The consumer resolves checkout paths through the
collector's own registry rules, read-only, and returns, for the selected period
and all retained history:

- group totals, and a Shared/Unassigned portion with a named basis per part,
  which together equal the measured total;
- exact run portions per native session, with the session remainder and
  unknown or partial allocation;
- outcome measures per group: delivered, reviewed, accepted, needs changes,
  delivered-but-unreviewed, attempts, repairs, interventions, run waits and a
  cost cohort for compatibility. Use the additive `performance` counts for
  current outcome reporting;
- recorded attention joined at group level;
- measured repositories with their association (grouped, shared, conflict,
  unclaimed, bucket) and coverage gaps.

Outcome and session detail is paged with `accounting_detail` (group, offset,
limit up to 100) over the complete history. Definitions are the catalog rows
`workspace_accounting_tokens`, `run_usage_allocation`, `contribution_share`,
`review_acceptance_rate` and `cohort_tokens_per_delivered_outcome`. No public
row, closed record or collection behavior changes.

## Shared Usage inputs (2026-09-16)

Three additive parts serve one first-party Usage experience across the Console's
Usage, Now and Project views:

- **Previous period.** For a 7-, 30- or 90-day period, `accounting` adds a
  `previous` figure to each group, to `totals` and to `shared`, plus the
  `previous_period` bounds. These cover the preceding equal-length window under the
  same definitions. All history has no previous period.
- **Run figures.** Scope `accounting_outcomes` (up to 200 outcome IDs) returns
  `run_usage`: each bound run's attributed tokens, allocation and review facts. Only
  a run made entirely of exclusive whole sessions carries API-equivalent dollars and
  token classes, with a pricing state of `priced`, `partly-priced` or `unpriced`.
  Exact portions read `not-split`. A shared session keeps only its session total.
- **Daily history.** `history` accepts `days`, so its daily rows use the period's
  own inclusive UTC bounds and add up to the period total.

Opening a view never triggers collection.

## Verified outcome reporting

An owner can supply the optional `outcome_id` on an exact `timing.interval`
receipt with `timing_type: task`. It names an existing outcome under that same
producer. One bound can carry the link and the other can arrive separately with
the same `task_id`. Use the owner’s verified resolution boundary and evidence
digest. Identical delivery intervals count once. The collector never guesses an
outcome by matching task and outcome text, a session, a revision, a satisfied
disposition, a check or a review. Previously retained timing receipts without a
link remain usable for timing and supply no delivery evidence.

When no explicit task link exists, OA already records some implementation
deliveries under one outcome and one attempt. For that producer, measurement
version 2 must show one admission, a bound session, and a single terminal
disposition that remains final. The last successful result and check must
name the same full commit. Any publication record must also end successfully
on that commit. Result, check, publication when present, and the satisfied
terminal must all carry the same exact native session and attempt. Earlier
failures cannot replace a later missing or failed check. A stopped terminal
is incomplete. Multiple attempts, conflicting ownership or a reopened
outcome leave this path unavailable. Explicit linked task timing always wins.

These Runs span admission through the verified outcome or stop. Count one
runner duration per attempt unless the runner already supplied explicit
timing. This span includes waiting. The original task request and its
resolution require separate evidence. A local-only implementation ends at
verified local delivery. Publication and installation retain their own proofs.

The optional `performance` object on each public outcome row contains only the
classification, UTC date, gap reason, attempt counts and the approved public
project association. A complete exact task reported as `verified` counts as
delivered. A complete `failed` task counts as failed. A linked missing boundary
or valid `stopped` terminal counts as incomplete. Missing links, ambiguous
links, conflicting boundaries and reversed clocks stay unknown. Open and
terminal outcomes use the task end date where present, else the task start.
Unknowns use the last non-review receipt date. Review-only records do not enter
this cohort. Attempt totals count distinct run intervals under the same task
with observed admission. Failed-attempt totals count complete failed runner
intervals. Null indicates absent qualifying evidence, and observed counts can
remain partial.

A verified task counts as a repair only when its outcome carries an exact
`repair_of` reference to a different outcome under the same owner whose linked
task ended in a valid failure at or before the repair started. The failed task
stays in its original cohort. A verified repair is included in verified
delivery. If the repair reference cannot be proven, the verified delivery
still counts and the repair gap is reported separately. None of these facts
establishes personal benefit or human acceptance.

For example, a failed owner task on December 8 and its independently verified
repair on December 9 yield one failure and one verified delivery, including one
verified repair, in a window covering both dates. An open task in that window
adds one incomplete outcome. A satisfied disposition with a passing check but
without an owner link adds one unknown. Adding an accepted or needs-changes
review to the repair changes only its review record.

Machine clients can continue to resolve `data/machine/outcomes.jsonl`, its v1
schema and the existing metric IDs. The manifest adds `performance_coverage`
for the observed dates in the new cohort. `delivered` still means any satisfied
disposition. `review_verdict` and `acceptance_basis` still describe the latest
explicit review. The previous `verified_delivered` report field still means
satisfied with a passing check and zero recorded failures. Legacy review
counts and rates remain resolvable using their original last-receipt periods
and denominators. The current counts live under `quality.performance`,
`accounting.*.performance` in outcome measure objects, and
`economics.report.totals.results.performance`. `quality.performance_outcomes`
gives up to 100 restricted examples ordered by outcome date and identity.
Feature history carries the owner classifications alongside operational history.
The existing effort experiment keeps its own definitions.

## Explicit execution timing

Configured receipt roots accept the additive `timing.interval` kind under
`outcome-receipts-v1`. It uses the ordinary producer, event ID, evidence digest
and UTC receipt timestamp; `linkage` must be `exact`. The owner declares these
boundaries from its own records. The consumer and dashboard cannot assert them.

- `timing_type: task` needs a stable `task_id` across retries. `start_at` is the
  attributable request. `end_at` needs `terminal_state: verified` for verified
  resolution, or `failed` or `stopped` for a separate terminal duration.
- `timing_type: run` also needs a stable `attempt_id`. `start_at` is admission
  and `end_at` requires `succeeded`, `failed` or `stopped`.
- `queue`, `wait`, `active` and `idle` need the same task and attempt keys and
  a stable `interval_id` for each interval, including concurrent child
  intervals. Queue end must equal admission. Wait, active and idle bounds
  must fall inside a valid attempt envelope. Each category unions its own
  intervals. Categories are measured independently and can overlap.
- `context` needs `task_id` and `interval_id` for each operation. The bounds
  are the operation's own start and finish. Component and context intervals
  omit `terminal_state`.

Boundaries are ISO 8601 timestamps with explicit offsets. A receipt can carry
one boundary; a subsequent event can supply the other under the same stable
identity. Replays of the same evidence remain idempotent. Disagreements and
clock reversals exclude that sample and leave unrelated measurements in place.
Optional short `model`, `client`, `runner` and `workflow` identifiers stay in
restricted grouping. Other optional fields are discarded. The additive
private timing table and existing receipt cursor advance together and rebuilds
carry forward retained timing events. Earlier outcome metrics, receipt
semantics and closed history keep their existing contracts.

## Selected-phase forecasting (2026-10-01)

The additive restricted local `forecast.admitted` and `forecast.observed` receipt
kinds are accepted under `outcome-receipts-v1`, with recursively allowlisted
versioned metadata defined by
[`FORECASTING.md`](FORECASTING.md) and
[`forecasting.schema.json`](../data/schema/forecasting.schema.json).
They enter separate private `forecast_events`, never public outcome event
counts or rows. Store schema 4 also retains already-observed quota metadata in
private `forecast_capacity`. No provider source is written or newly probed.

`telemetry-consumer-v1.forecasting` produces whole selected-phase predictions,
immutable admission comparisons, separately attributed earlier spending and
qualified calibration. Complete implementation means the full milestone,
including features, verification and ordinary repair. Usage comes from native
session/explicit counter unions; duplicated parent/child turns need the same
native turn ID. Incomplete, changed or overlapping evidence cannot become exact
training data. Capacity deltas remain inferential and account/window-specific.
`capacity[].observation_id` refers only to a retained allowlisted observation.

Install this adapter before Console emits the new kinds. The producer owns the
participant list, scope revision, finish/completeness declarations and the
forecast shown at Go; it must not send raw plans or re-create Telemetry's fitting
logic. Higher observation revisions append correction evidence without altering
admitted forecasts or closed history. Unknown extra fields, including nested
usage prose, are discarded before private storage; existing supported counters
retain their semantics. This interface supplies information, never execution
authority. Console integration and live accuracy evidence remain separate work.

## Attention Economics (2026-10-01)

Store schema 5 adds bounded configured Git metadata and the read-only
`telemetry-consumer-v1.economics` capability. Public outcomes gain optional
registered project association and descriptive review/refinement/span fields;
existing required fields and semantics remain unchanged. Native-session,
explicit mapping and full-revision joins retain their different linkage bases.
Shared dollars and missing measurement stay unknown rather than being split or
inferred. The public `code_changes` dataset joins stable project codes, never
private receipt project IDs. See [ATTENTION_ECONOMICS.md](ATTENTION_ECONOMICS.md)
for configuration, private context/cash revisions, closed reporting periods,
consumer fields, producer requirements and interpretation limits.

## Lineage, trusted origin and feature history (2026-10-20)

`outcome-receipts-v1` accepts additional optional restricted metadata on every
non-forecast kind:

- `feature_id`, `milestone_outcome_id`, `parent_intent_id`,
  `supersedes_outcome_id`, `research_outcome_id`: stable producer identifiers
  (`[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}`), used as joins, never titles or paths;
- `scope_revision`: the producer's 64-hex scope digest;
- `actor_origin`: `human-authenticated`, `coordinator`, `watcher`, `agent` or
  `unknown`, declared by the producer that authenticated the action.

A malformed optional value is dropped and treated as unknown; the receipt is
still accepted, so no record an earlier adapter accepted becomes rejected. These
fields stay in private `record_json` and never enter the public `outcomes`
dataset. The first collection with this adapter re-reads each receipt root once
from its start: event ids keep the replay idempotent, only missing lineage keys
are added to already-stored records, stored values are never replaced, and
rejections before the earlier cursor are not counted again. A per-root `meta`
marker (`receipt_lineage_v1:<root>`) records completion.

`telemetry-consumer-v1` adds, without changing earlier fields:

- `quality.outcomes[]` and `quality.groups[]`: `interventions_by_origin`
  (distinct commands by origin) and `authenticated_human_intents` (distinct
  parent intents of `human-authenticated` commands, counted once across every
  outcome in the group). Without any `actor_origin` evidence the intent count is
  null. The existing `human_interventions` keeps its meaning: intervention
  commands of any origin. `accounting.run_usage` repeats both new fields.
- `feature_history` when scope contains
  `{"feature_history": {"feature_ids": [...], "milestone_outcome_ids": [...]}}`
  (at most 50 of each): contract `telemetry-feature-history-v1`. Each milestone
  lists its features, their attempts (explicit `attempt_id`, settings,
  dispositions, checks, repairs, supersession and research references,
  interventions by origin, commands by action), changed settings between
  attempts, the result's acceptance state, and once-only usage:
  `feature_exclusive` plus `shared_across_features` form the milestone total;
  `shared_outside_milestone` keeps tokens visible and dollars unsplit.
- `freshness`: see [CAPACITY_REFRESH.md](CAPACITY_REFRESH.md).

Producers should send `actor_origin` and `parent_intent_id` on
`human.intervention`: retries and replays reuse the command ID, and automated
child admission, Stop, Resume or fan-out reuse the parent intent with a
non-human origin. Telemetry never infers a human from a command name, client or
non-watcher origin. Delivered disposition, passing checks and machine review are
not human acceptance.

## Identity spaces and result vocabulary (2026-11-01)

Two identity spaces cross this boundary under similar names. Telemetry project
identities are `projects.project_id`/`project_code`, the public
`outcomes.project_id`, and the consumer's `projects[]`, `sessions[]` and
`accounting.repositories[]` rows. The producer's canonical Project is the
receipt `project_id`: it appears as local-tier `outcomes.project_id` (with the
Telemetry code beside it as `public_project_code`), in consumer
`quality.outcomes[]`, `accounting.outcomes[]`, `run_usage` and `portions`, and
as scope `outcome_project_id`. A canonical Project becomes a Telemetry project
only through an explicit `economics.project_links` entry or the consumer's own
`workspace-reporting-v1` map; equal-looking names are not a join.
`sessions[].attribution: "exact"` means the requested native session was
observed; its project linkage is the separate `linkage` field.

The `ad-hoc` and `remote` buckets resolve by explicit rules but name no project.
Their consumer `projects[].attribution` is `unattributed`, like each of their
sessions, and a bucket session never supplies an outcome's project association.

A `check.result` passes with status `passed`, `ok`, `green` or `succeeded` and
fails with `failed` or `red`; an `update.result` is applied with `applied`,
`ok`, `done` or `succeeded`. `pending`, `not-required` and other words are
neither. `updates_failed` keeps its original meaning, including `parked` and
`unknown`.

Producer sessions that run in workspace checkouts or job directories outside a
registered repository path resolve to `ad-hoc`; Telemetry matches path text and
never reads worktree metadata to find their repository. Such outcomes can still
gain an exact association when a receipt carries the checkout's full commit
revision and that repository is a configured Git source, or through an explicit
`economics.project_links` entry.

From its 2026-11-01 release the producer also sends `commit` on
`result.produced` (the candidate revision) and `check.result` (the revision its
checks name, integrated first), and only as a full 40- or 64-hex object id. The
field is outside the receipt identity, so a redelivered event keeps one receipt;
earlier receipts are unchanged. The adapter already retains `commit` on every
kind, so no ingestion change was needed. `receipt_code_revisions` keeps its
derivation, distinct commit references on an outcome's receipts, so a candidate
and a differing integrated or published revision count separately. Only a
revision present in configured first-parent Git evidence joins a project; a
candidate that never reached such a history joins nothing.

## OA project overlay and setting-arm experiments (2026-11-30, ST-58)

`telemetry-consumer-v1` adds, without changing earlier fields:

- `oa_attribution` in every view: for each native session that receipts name,
  the OA Project mapped through the explicit `economics.project_links` table,
  as `mapped`, `multiple`, `unmapped` (an OA Project with no link, never
  guessed) or `no_project`. The summary gives sessions by status, receipt-only
  sessions, and per mapped Project its sessions, tokens, API-equivalent dollars
  and the folder-based projects those sessions sit in. A requested session row
  carries the same `oa_attribution`. Folder attribution, and therefore the
  public `projects`, `days` and history, is unchanged.
- `execution_env` on requested session rows, and
  `coverage.execution_env.sessions_by_folder_and_execution`: where the work ran
  (`wsl`, `windows`, `unknown`) from the working directory, next to `host_os`,
  which names only the transcript folder. A Windows client working on WSL
  files through `\\wsl.localhost` counts as `windows`.
- `experiment` when scope contains
  `{"experiment": {"milestone_outcome_ids": [...] | "feature_ids": [...], "arms": {"A": {"effort": "high"}, "B": {"effort": "xhigh"}}, "rule": {...}}}`:
  contract `telemetry-experiment-v1`. Arms are sets of `COMPARABLE_SETTINGS`
  values. A feature joins the arm that every attempt recording those settings
  matches; one whose attempts span arms is `mixed`, one matching none is
  `unassigned`, and both are excluded by name. Per arm it reports features,
  delivered features, exclusive tokens and API-equivalent dollars, tokens and
  dollars per delivered feature (undelivered spend still counts), attempts,
  repairs, failed checks, review verdicts and their acceptance basis. The
  default rule (`candidate_arm` A, `baseline_arm` B, `min_token_drop` 0.25,
  `min_delivered_per_arm` 6) returns `adopt_candidate`, `keep_baseline` or
  `insufficient`. A console or Dot review verdict counts with basis
  `review-recorded`; only a Telegram-authenticated one has basis `human`.

The producer runs an experiment by fixing each feature's settings before its
first start (OA's per-feature `milestone-program-destination` override with a
reason naming the arm). Telemetry never assigns arms.

## Heaviest sessions of one UTC day (2026-12-01, MC-R09)

`telemetry-consumer-v1` adds, without changing earlier fields:

- `top_sessions` when scope contains
  `{"top_sessions": {"day": "YYYY-MM-DD", "limit": 3}}`: contract
  `telemetry-top-sessions-v1`, one UTC day's sessions with the most tokens.
  `day` is required and must be a UTC calendar date; `limit` defaults to 3 and
  accepts an integer from 1 to 10. Any other value answers
  `{"status": "error", "error": "top_sessions.limit must be an integer from 1 to 10"}`
  (or the matching `top_sessions.day` message), as `signals` does, and the
  rest of the view is unchanged. Without a store the view has no
  `top_sessions` block.
- The block gives `metric_id` (`top_sessions_day` in the metric catalog),
  `day`, `limit`, `sessions_on_day` (sessions with counted usage that day),
  `basis` and `sessions`, ranked by `tokens`, highest first, ties by `vendor`
  and then `session_ref`. Each row has exactly `rank`, `vendor`,
  `session_ref` (the one-way identifier the public `sessions` dataset
  publishes as `session_id`, never the provider's id), `project` (the
  project's approved public label, else its project code: the value
  `sessions[].project_id` gives), `tokens`, `api_equivalent_cost_usd`,
  `unpriced_tokens` and `reason`. These are the keys Obsidian Agent's Usage
  & cost source reads; a test pins them and the types it accepts.
- Tokens are the session's usage rows dated that day under the collector's
  duplicate rule: one row per event id, the lowest file id. An event copied
  into two files counts once, and an event id under two sessions counts only
  under the session that holds its lowest file id. The read takes the day's
  rows through the day index, checks each for a duplicate by a keyed search
  of the event index and reads no table in full; each listed session is one
  keyed lookup.
- The store prices whole sessions, not days. Dollars and unpriced tokens are
  the session's recorded totals, given only when the whole session lies
  inside that day: its recorded first and last observation fall on the day
  and its recorded token classes equal its usage that day. Otherwise both are
  null and `reason` names why: `session-spans-days` when the recorded
  first or last observation falls on another day, `session-total-differs`
  when the session's record is missing or holds other usage than that day's
  (usage without a date, or rows a collection added before its derived
  rebuild). `reason` is null when dollars are given. A session the store has
  not recorded yet also has a null `project`.
