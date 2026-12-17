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

Since AT13 (2026-12-17) a declared checkout resolves through the registry plus
the store's recorded folder links and automatic registrations, so an OA run
workspace, a Claude or Codex worktree or an OA-managed clone outside its
repository's folder resolves to that repository's project, with resolution
`worktree`, `clone_origin` or `automatic`, even after the workspace is deleted.
The read never runs git or probes a folder: links are recorded only during
collection, the first time a session's folder is seen. A checkout with no
recorded link of its own and no registry rule stays unresolved; it never
inherits an enclosing folder's link. Outcomes whose bound
sessions now file under one registered or automatic project read `correlated`
by the existing association rule; explicit links, the OA attribution overlay
and the other association strengths are unchanged.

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

## Feedback baseline (2026-12-16, AT01)

`telemetry-consumer-v1` adds an opt-in `feedback` scope, version 1, read in the
same transaction and memoized receipt pass as the rest of the view. Without the
scope the response keeps its existing shape, bytes and statements; the no-store
path is unchanged and gains `feedback` (`status: unavailable`, reason
`no-store`, null populations) only when the scope is requested. Definitions are
the machine-only catalog rows `feedback_first_seen_outcomes`,
`feedback_supported_starts`, `feedback_linked_original_requests` and
`feedback_baseline_coverage`.

### Request

```bash
python3 consumer.py --json --scope '{"feedback": {"version": 1}}'
python3 consumer.py --json --scope '{"feedback": {"version": 1, "start": "2026-11-17", "end": "2026-12-15",
  "as_of": "2026-12-16T01:30:05Z", "timezone": "America/Chicago", "project_id": "project_example",
  "workflow_identity": "wf-example", "detail_limit": 25}}'
```

- `version` is required and must be `1`. Any other field is refused; nothing
  unknown can widen a query.
- `start` and `end` are local calendar dates in `timezone`; `end` is exclusive.
  The default is the 28 complete dates before the read date (today excluded).
  At most 366 dates.
- `timezone` is an IANA name, default `America/Chicago`. A date starts at local
  midnight, so a DST date lasts 23 or 25 hours. UTC dates elsewhere in the view
  (quality, accounting, performance) keep their existing meaning.
- `as_of` is an instant with an offset, at or before the read time; default the
  read time. Only receipts timed at or before it are used.
- `project_id` (the producer's Project) and `workflow_identity` filter on values
  some stored receipt timed at or before `as_of` carries; an unseen or free-text
  value is an error rather than an empty answer, and a value first seen after
  `as_of` is refused at that `as_of` even after later ingestion.
- `detail_limit` is 0 to 100, default 100.

A bad request answers `{"status": "error", "status_reasons": ["invalid_request"],
"error": "..."}` (plus `contract`, `version`, `metric_ids`, `metric_versions` and
`observed_at`) in `feedback` only; every other key of the view is unchanged. The
no-store and unreadable-store paths refuse an invalid request with the same
shape and message. The request is validated before the timer ledger is read.

### Response

- `status`: `unavailable` (no successful generation, no receipt source, or none
  ever collected: populations are null, never zero), `stale` (generation older
  than two hours), `interrupted` (a newer run failed, or is unfinished after two
  hours), `provisional` (window still open at `as_of`, or a receipt source's last
  successful scan is earlier than the window's observable end or its root is now
  absent), else `current`. `status_reasons` lists every condition that applied,
  including `collection_in_progress`.
- `bounds` (local dates, UTC `start_at`/`end_at`, `hours`, `includes_today`),
  `as_of`, `observed_at`, `generation` (run id, finish, digest, age, freshness,
  `newer_run`), `filters`, `metric_ids`, `metric_versions`, `source_versions`
  (receipt interface and each producer's `source_version` values in the
  population; a value that is not a bounded identifier is listed as
  `declared_invalid` and counted in `invalid_values`, never echoed), `anchors`,
  `cutoff` and `basis`.
- Three parallel populations, each with its own anchor. They are never
  subtracted from one another:
  - `first_seen_outcomes`: the outcome's earliest receipt of any kind.
  - `supported_starts`: its earliest `outcome.started` receipt, with
    `start_receipts`, `first_seen_before_start` and `first_seen_before_window`
    showing where the two anchors part.
  - `linked_original_requests`: exactly the `request_lineage` population: each
    (producer, `parent_intent_id`) request once, resolved as in Request lineage
    and anchored at the earliest receipt of any of its outcomes, with the same
    filters. Its `population_digest` equals `request_lineage.requests_digest`.
    A correction's intent carried only on a command is an intervention, not a
    second request, and the same intent text from two producers is two
    requests. `linked_outcomes` and `first_seen_without_request_link` (an
    outcome that reaches no request).
- Each outcome population gives `population`, `excluded` and
  `excluded_by_reason`, `eligible`, and exact partitions of the eligible set:
  `by_status` (`delivered`, `repaired`, `failed`, `incomplete`, `unknown`,
  `not_classified`), `observed` plus `missing` with `missing_by_reason`,
  `incomplete_by_reason`, and `by_attribution` (`exact`, `correlated`, `shared`,
  `unattributed`, `not_classified`). First-seen outcomes add `groups` by
  outcome kind and `by_local_date`.
- `coverage.sources` gives each receipt root's state, last success, cumulative
  ingested and rejected lines and the last scan's rejection reasons.
  `coverage.boundaries` keeps the three places evidence can end apart:
  `emitter` is always `unavailable` with null `upstream_creations` and
  `emitter_loss`, because outcome-receipts-v1 carries no creation count;
  `collection` reports rejected receipt lines (not windowed); `oa_join` counts
  ingested starts without, or with conflicting, owner delivery links.
- Counts come from the full eligible set before `detail`. `detail` lists at most
  `detail_limit` eligible first-seen outcomes, newest first receipt first, then
  outcome id; `truncation` always has `total`, `shown`, `omitted`, `limit` and
  `order` (an unmeasured or unavailable read has null `total` and `omitted`). A
  row carries identifiers, enums, times and booleans only: `workflow_identity`
  is an identifier-valid definition or null, with `workflow_identity_state`
  (`declared`, `multiple`, `declared_invalid`, `not_declared`) as in the
  workflow comparison, so free text is never echoed.
- `comparison_key` (`fb1-` plus SHA-256 of the canonical bounds, cutoff, zone,
  filters and definitions, without generation or detail limit) names the
  question. Each population's `population_digest` is SHA-256 of its sorted
  identifiers joined by newlines, so OA can compare its own set member for
  member.

A missing delivery link leaves the outcome unknown; it is neither delivery nor
failure, and no delivery or missing review establishes human value. The cutoff
uses receipt event time: a receipt timed before `as_of` but ingested after an
earlier read joins a later read with the same key, which the changed
`population_digest` and `generation.run_id` show. Earlier responses are never
rewritten, and the store cannot say what an earlier generation had ingested.
Losses before ingestion, such as scheduled promotions a writer dropped during a
restart, are outside these receipts and stay with the producer's own records.

### Synthetic example

Three outcomes and one intent, read for local dates 2026-11-01 to 2026-11-03
(exclusive) in America/Chicago with `as_of` 2026-11-04T00:00:00Z. The DST change
makes the window 49 hours: `start_at` 2026-11-01T05:00:00Z, `end_at`
2026-11-03T06:00:00Z.

| Outcome | Earliest receipt | `outcome.started` | Owner link | Intent on the start receipt |
| --- | --- | --- | --- | --- |
| `syn-a` | 2026-11-01T05:00:00Z | same | verified | `intent-x` |
| `syn-b` | 2026-10-31T23:00:00Z | 2026-11-02T15:00:00Z | none | `intent-x` |
| `syn-c` | 2026-11-03T05:30:00Z | same | none | none |

`syn-c` falls on 2026-11-02 local (23:30 CST), so all three are inside the
window by their own anchors except `syn-b`'s first receipt (2026-10-31 local).
`syn-a` and `syn-b` form one request, `intent-x`, anchored at the earliest
receipt of either outcome, `syn-b`'s 2026-10-31 receipt, so the request belongs
to the previous window. Within this window `linked_original_requests` therefore
counts no request; `syn-c` carries no intent and reaches no request.
The response, abbreviated to its non-zero counts:

```json
{"first_seen_outcomes": {"population": 2, "eligible": 2, "observed": 1, "missing": 1,
  "missing_by_reason": {"missing_delivery_link": 1}, "started": 2,
  "by_local_date": [{"date": "2026-11-01", "eligible": 1}, {"date": "2026-11-02", "eligible": 1}]},
 "supported_starts": {"eligible": 3, "first_seen_before_window": 1,
  "by_status": {"delivered": 1, "unknown": 2}},
 "linked_original_requests": {"requests": 0, "linked_outcomes": 0, "first_seen_without_request_link": 1},
 "coverage": {"boundaries": {"emitter": {"status": "unavailable", "upstream_creations": null},
  "oa_join": {"starts_without_delivery_link": 2}}},
 "truncation": {"total": 2, "shown": 2, "omitted": 0}}
```

### Independent recomputation

Recompute first-seen counts from the restricted store without `consumer.py`,
opening it read-only and returning counts only:

```python
import datetime as dt, sqlite3, collections
from zoneinfo import ZoneInfo

zone = ZoneInfo("America/Chicago")
start = dt.datetime(2026, 11, 1, tzinfo=zone)
end = dt.datetime(2026, 11, 3, tzinfo=zone)
as_of = dt.datetime(2026, 11, 4, tzinfo=dt.timezone.utc)
parse = lambda text: dt.datetime.fromisoformat(text.replace("Z", "+00:00"))
with sqlite3.connect("file:STORE?mode=ro", uri=True) as connection:  # STORE: the local observatory.sqlite3
    first = {}
    for outcome_id, at in connection.execute("SELECT outcome_id, at FROM outcome_events WHERE outcome_id IS NOT NULL"):
        if parse(at) <= as_of:
            first[outcome_id] = min(parse(at), first.get(outcome_id, parse(at)))
kept = {o for o, at in first.items() if start <= at < end}
print(len(kept), collections.Counter(first[o].astimezone(zone).date().isoformat() for o in kept))
```

Its total equals `first_seen_outcomes.population` and its date counts equal
`by_local_date` when no filter applies; SHA-256 of the sorted kept identifiers
joined by newlines equals `population_digest`. The public tier reproduces the
same population for a published snapshot: filter `outcomes.jsonl` rows by parsed
`first_at` and group by `outcome_kind` and `performance.status`, `reason` and
`project_attribution`. The public `performance` object was computed at that
snapshot's generation time, so compare it with a read whose `as_of` is the
manifest's `generated_at`. A test performs this recomputation on synthetic
receipts.

## Request lineage (2026-12-16, AT02)

The opt-in `feedback` scope (version 1, unchanged request fields) adds
`request_lineage`: one original request followed through its attempts, child
and repair work, effects and delivery without counting it twice. It is read in
the same transaction and from the same memoized receipt pass as the rest of
`feedback`; without the scope nothing is computed and the view is unchanged. On
the no-store and unmeasured paths `request_lineage` is `null`. Version 2
returns null for the manual-input fields listed under
[retired manual-input measures](#retired-manual-input-measures-2026-12-17-at15).

### Producer contract (outcome-receipts-v1, optional)

Every non-forecast receipt kind may carry these fields. Each is a documented
enum, a 64-hex digest or a bounded opaque identifier
(`[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}`). A missing or invalid value is dropped
before storage and read as unknown; it never rejects a receipt, so every record
an earlier adapter accepted is still accepted. No map, list or prose crosses.
`workflow_kind` is defined by AT03 below.

| Field | Values | Used by |
| --- | --- | --- |
| `parent_intent_id` (existing) | identifier | the original request |
| `parent_outcome_id` | identifier | delegated child or fork, same producer |
| `child_kind` | `delegated`, `fork`, `unknown` | child role |
| `request_origin` | `manual`, `automation`, `scheduled-promotion`, `unknown` | origin |
| `effect_id`, `effect_kind` | identifier | one external effect |
| `destination_digest` | 64-hex | the effect's target, never its name |
| `result_version` | identifier | scoped result; AT05 |
| `channel` | `text`, `voice`, `dictation`, `mobile`, `handoff`, `unknown` | AT03 |
| `intervention_category` | `correction`, `repeated-explanation`, `manual-transfer`, `intervention`, `stop`, `resume`, `unknown` | AT04 |
| `stopped_interval_id` | identifier of an attested, stopped interval | AT04 |
| `observed_use` | `used`, `not-used`, `unknown` | AT05 |
| `benefit` | `stated`, `not-stated`, `unknown` | AT05 |
| `upstream_outcome_id`, `upstream_result_version`, `use_id` | identifier | AT06 |

Only the producer that observed a fact should send it. Telemetry never derives
a channel from a client or a host, a category from a turn or a verdict, or use
and benefit from delivery. These fields stay in private `record_json`; the
public `outcomes` dataset and its schema are unchanged.

Install this reader before a producer emits the fields. A producer release then
sends them prospectively through the existing restricted receipt path; there is
no backfill and no historical guess. Until a producer emits them their counts
are observed zero within the measured population, reported per field in
`optional_evidence.receipts_with`.

### Event identity, collisions and enrichment

A receipt whose `event_id` is already stored is compared with the stored one.
It is the same evidence when `producer`, `kind`, `outcome_id`, event time and
`evidence_digest` agree. Then any optional lineage or evidence key the stored
record lacks is added (compatible enrichment) and no stored value is replaced.
Otherwise the stored original stays, the delivery counts once as the named
rejection `event_id_conflict` on its receipt root, and one content-free row
(event id, a digest of the incoming record, root, producer, kind, reason
`incompatible_evidence` or `enrichment_value_differs`) is kept in the private
table `outcome_event_conflicts`. Re-importing the same conflicting line adds
nothing and is not counted again. A rebuild re-reads the configured roots in
root and file order, so the first delivery in that order is the one kept.

### Counting rules

- **Boundary.** Identifiers are compared only inside one producer. The same
  outcome or intent identifier from two producers names two things. An outcome
  whose receipts declare two environments is reported as `environment_conflict`.
  Text, timing, native session, folder and project never join.
- **Request.** The producer's `parent_intent_id` on the outcome's
  `outcome.started` receipts. Two different intents on start receipts are
  `contradictory_request`. Without a start intent an outcome joins the request
  of the outcome its `parent_outcome_id` or `repair_of` names; an intent seen
  only on a non-start receipt (for example a coordinator's admission command
  carrying a correction's intent) never overrides that link, so a delegated
  child stays with its parent's request and the correction stays one
  intervention. Only an outcome with neither a start intent nor a link takes
  the intent of its earliest receipt that names one. Links are resolved by a
  worklist, not recursion: a link to an outcome not visible at `as_of` is
  `unresolved_link`, a loop (including a self-link) is `cyclic_link`, a link to
  an outcome without a request is `linked_outcome_without_request`, and no link
  at all is `no_request_link`. These reasons partition
  `outcomes_without_request` (outcomes first seen in the window). Nothing is
  invented.
- **Roles.** An outcome whose parent link resolves is a `child` (or `fork` when
  every `child_kind` says so); one whose `repair_of` resolves is a `repair`; any
  other member is a `root`. A child whose own intent differs from its parent's
  request keeps its own request and the edge is `contradictory_parent_request`.
  A parent loop that passes through an outcome declaring its own request on
  `outcome.started` keeps that outcome as the root, with its declared origin and
  attempts; each member of the loop is still reported in `gaps.by_reason` as
  `cyclic_link`.
- **Intents and commands.** `intents` are the distinct intents the request's
  receipts name; `intents_beyond_origin` excludes the request's own (for
  example a correction). `commands` are distinct `human.intervention` command
  ids, so a replayed command counts once.
- **Attempts.** Distinct `attempt_id` per outcome. `attempts` and `retries`
  (attempts beyond the first) cover root outcomes; children and repairs have
  their own counts. A resumed attempt (one attempt bound to two native
  sessions) is still one attempt and counts in `resumed_attempts`.
- **Effects.** One effect is one producer `effect_id`. A further receipt for it
  is a `repeated_acknowledgment`, never a second effect. Confirmed statuses
  (`succeeded`, `applied`, `ok`, `done`, `published`, `delivered`, `passed`)
  prove it; `failed`, `red` or `rejected` fail it; anything else (`unknown`,
  `pending`, `parked`, none) leaves it `uncertain`, which is never proven.
  Confirmed and failed together, two targets, or one effect under two requests
  is `contradictory`. Two effect ids on one `destination_digest` are two
  effects (`targets_with_multiple_effects`, `effects_on_shared_targets`).
  Telemetry never issues, retries or reconciles an effect.
- **Delivery.** The existing per-outcome performance classification (task
  owner timing or the exact OA Run proof). A missing link stays unknown.
- **Origin.** The `request_origin` declared on the request's root outcomes.
  `manual` also needs a distinct command (the same command units as Human
  involvement) whose only `actor_origin` is `human-authenticated` and which
  carries the request's intent; otherwise it is `unknown` with
  `manual_not_authenticated`. A command seen with conflicting origins is
  unknown in every section and never authenticates a human, and a command
  parent alone never does. With no declaration an authenticated human command
  makes it `manual`; else `unknown` with `not_declared`. Two declarations are
  `conflicting_origin`.
- **Cutoff and window.** Every receipt, and so every edge, is used only when
  timed at or before `as_of`. A request is in the window when its anchor (the
  earliest receipt of any member outcome) is. A member's later receipts still
  count, so a repair after local midnight stays with its request. A receipt that
  arrives late joins a later read; earlier responses are never rewritten, and
  `requests_digest` (SHA-256 of sorted `producer`, unit separator, request id)
  changes to show it.
- **Filters.** With a `project_id` or `workflow_identity` filter a request is
  eligible when at least one of its outcomes passes. Per-outcome facts
  (outcomes, attempts, effects, results, reviews, delivery and the result
  stages) then come only from the outcomes that pass, so a filtered read never
  reports another project's delivery. `filter.outcomes_outside_filter` and
  `filter.requests_with_outcomes_outside_filter` count what was left out.
  Request-level facts (anchor, origin, interventions and confirmed attention)
  belong to the whole request, so a request reaching two projects appears in
  both filtered reads.

### Response

`request_lineage` gives `status`, `version`, `definition`, `anchor`, `basis`,
`population`, `eligible`, `excluded` (by the AT01 filters, when no member
outcome passes), `requests_digest`, `filter` (applied filters, outcomes left
outside them and the semantics above), `identities` (requests, intents, outcomes
by role, attempts, retries, resumed attempts, commands, scoped results, reviews,
effects), `effects`, `delivery`, `origin`, `outcomes_without_request` (total,
partition, bounded detail), `gaps` (`by_reason`, `event_id_conflicts` recorded at
or before `as_of`, `orphan_receipts`), `optional_evidence`, a bounded `detail`
per request (newest anchor first; at most 20 outcome ids each) and
`truncation`.

Synthetic example: request `intent-r` starts `req-parent` (declared `manual`,
human-authenticated `cmd-go`). Attempt `att-1` dispatches `eff-first` with status
`unknown`; attempt `att-2` publishes `eff-second` to the same target, which is
acknowledged twice. A coordinator admits `req-child` with `parent_outcome_id`.
The owner verifies `req-parent`. The response (abbreviated):

```json
{"identities": {"requests": 1, "root_outcomes": 1, "child_outcomes": 1, "attempts": 2, "retries": 1,
  "child_attempts": 1, "intents": 1, "commands": 2},
 "effects": {"effects": 2, "receipts": 3, "repeated_acknowledgments": 1, "proven": 1, "uncertain": 1,
  "targets": 1, "targets_with_multiple_effects": 1},
 "delivery": {"requests_with_verified_delivery": 1, "verified_delivered_outcomes": 1},
 "origin": {"by_origin": {"manual": 1, "automation": 0, "scheduled-promotion": 0, "unknown": 0}}}
```

AT01's `first_seen_outcomes` counts two outcomes for the same request.

### Evidence gaps

- No producer emits the new optional fields yet; each is observed zero until a
  separate producer release, verified by ingestion and readback against the
  same generation and cutoff.
- The definitions live in this section rather than in `metric_catalog.py`,
  which is outside AT02's edit scope; a catalog row can follow additively.
- Receipts that name no outcome cannot reach a request and are not counted here
  (`receipts_without_outcome` is null with its reason), so the read stays on the
  one shared receipt pass.
- `event_id_conflicts` counts conflicts recorded (their `observed_at`) at or
  before `as_of`, so a pinned read is reproducible after later ingestion; it is
  not limited to the read dates, and exists only from this reader's first
  collection; earlier collisions were ignored without record.
- Effects without `effect_id`, such as earlier `publication.result` receipts,
  are not counted as effects; their delivery is still classified per outcome.

## Workflow comparison (2026-12-16, AT03)

The opt-in `feedback` scope (version 1, unchanged request fields) adds
`workflow_comparison`: the eligible original requests of `request_lineage`,
partitioned separately by workflow family, originating system, client,
provider, model, effort, host, execution environment, channel and project
evidence. It uses the same as_of, bounds, filters and request population as
`request_lineage` (`requests` and `requests_digest` are equal), so retries,
delegated agents and repairs never add a request. It is read in the same
transaction from the same memoized receipt pass. Without the scope nothing is
computed and the default view is unchanged; on the no-store and unmeasured
paths `workflow_comparison` is `null`. Catalog id: `feedback_workflow_comparison`.

### Producer contract: `workflow_kind` (outcome-receipts-v1, optional)

| Field | Source | Validation | Missing | Invalid |
| --- | --- | --- | --- | --- |
| `workflow_kind` | the producer's `workflow.id` (a kind) | lower-case words joined by `.`, `-` or `_`: `[a-z][a-z0-9]*([._-][a-z0-9]+)*`, at most 64 characters, a string | unknown (`not_declared`) | dropped before storage; only the fixed marker `workflow_kind_status: "invalid"` is kept, read as unknown (`declared_invalid`) |
| `workflow_identity` (existing) | the producer's `workflow.definition_id` | stored as before; grouped only when it is a bounded identifier | `definition_id` `not_declared` | `declared_invalid`, never echoed |

`workflow_kind` and `workflow_identity` stay separate values: a definition is
never used as a family and a kind never stands in for a definition. Any
non-forecast kind may carry `workflow_kind`; the comparison reads it from the
request's root outcomes (all of a request's outcomes when none is a root). A
receipt is never rejected for this field, so every record an earlier adapter
accepted, with or without it, is still accepted. A compatible redelivery may add
a missing `workflow_kind` to a stored receipt; a different value is the named
`event_id_conflict` and the stored original stays.

**Versioned family mapping** (`outcomes.WORKFLOW_FAMILY_MAPPING`, version 1).
Families: `research`, `implementation`, `writing`, `planning`,
`administration`, `other_known`, `unknown`. The five family names are canonical
kinds. Listed producer kinds: `workflow.research`,
`workflow.research-synthesis-recovery` → research; `implementation-oa`,
`implementation-telemetry`, `implementation-espansr` → implementation;
`contextual-plan`, `workflow.weekly` → planning; `workflow.batch`,
`batch.advance`, `milestone.advance`, `workflow.harness`,
`workflow.source-promotion`, `workflow.consolidation`, `workflow.daily-refresh`,
`contextual` → other_known. A valid kind outside the mapping is `unknown`
(`unmapped_kind`), never a guessed family. A change of mapping is a new version.

**Deployment order.** (1) Release and install this reader; it accepts both
receipt generations, with and without `workflow_kind`. (2) Only then may the OA
receipt writer add `workflow_kind = workflow.id` beside the existing
`workflow_identity = workflow.definition_id`, prospectively, through the
existing restricted receipt path; no backfill and no historical kind.
(3) Verify actual ingestion and readback against the same generation and
cutoff: `producer_support.workflow_kind.status` turns from `not_emitted` to
`observed`. **Rollback:** revert the OA writer first, then this reader; the
reader ignores the field's absence, and stored receipts keep their kind.

### Classification rules

Each dimension is a partition of `requests`: one value, `multiple` (distinct
values are never resolved by preference), or `unknown` with a named reason.

| Dimension | Observation | Source |
| --- | --- | --- |
| `workflow_family` | declared | root outcomes' `workflow_kind` through the mapping |
| `originating_system` | declared | the receipt producer |
| `environment` | declared | receipt environment |
| `provider` | declared | receipt `vendor` (the provider, not the client) |
| `client` | declared | receipt `client` (bounded; otherwise `declared_invalid`) |
| `requested_model`, `requested_effort` | declared | `model`, `effort` on root `outcome.started` receipts |
| `observed_model`, `observed_effort`, `observed_client` | observed | provider transcripts of the request's bound native sessions (`sessions`, `signal_sessions`, `signal_turns`) at or before `as_of`: turns count when they started by then; session-level values count only for a session last observed by then, else, without turn evidence, the value is `unknown` (`not_reconstructable_at_cutoff`); a model switch is `multiple` |
| `host` | declared | receipt `host_os`: where the provider process ran |
| `execution_environment` | derived | the bound sessions' working directories (the existing rule) |
| `channel` | declared | explicit receipt `channel` only |
| `folder_project` | observed | the bound sessions' folder project; `ad-hoc` is an unmapped folder |
| `oa_project` | declared | receipt `project_id` through the explicit economics project links; unlinked is `unmapped_project`, disagreeing Projects are `multiple` |
| `project_attribution` | derived | the existing `exact`, `correlated`, `shared`, `unattributed` state |

Voice, dictation, text, mobile and handoff need the explicit `channel`; a host,
client platform (for example `ios`), model or prose never implies one. A
mirrored session counts once (sessions are keyed by vendor and session id). A
WSL provider process (`host` `wsl`) whose session worked in a Windows folder
keeps both facts (`execution_environment` `windows`). Folder association, the
OA Project overlay and the attribution state are reported separately.

### Response

`workflow_comparison` gives `status`, `metric_id`, `version`, `definition`,
`basis`, `mapping` (version and families), `population`, `requests`,
`excluded`, `excluded_by_reason`, `requests_digest`, `dimensions` (per name:
`observation`, `basis`, `groups`, `classified`, `unknown`, `unknown_by_reason`,
`multiple`; `workflow_family.groups` always lists every family),
`definition_id.by_state`, `model_switch_requests`, `producer_support`
(`workflow_kind.status` `observed` or `not_emitted`), bounded `groups` crossing
`workflow_family`, `originating_system`, `provider`, `client`,
`execution_environment` and `channel` (requests, outcomes, root attempts and
retries, requests with verified delivery), `group_key` and `truncation`.

### Synthetic producer-to-reader round trip

Producer receipts (abbreviated, synthetic):

```json
{"kind": "outcome.started", "outcome_id": "run-impl", "parent_intent_id": "intent-impl", "workflow_kind": "implementation-oa",
 "workflow_identity": "def-impl", "vendor": "anthropic", "client": "Claude Code", "model": "claude-opus-5", "effort": "high", "attempt_id": "a1"}
{"kind": "session.bound", "outcome_id": "run-impl", "attempt_id": "a2"}
{"kind": "outcome.started", "outcome_id": "run-research", "parent_intent_id": "intent-research", "workflow_kind": "workflow.research",
 "vendor": "openai", "client": "Codex", "channel": "voice"}
{"kind": "outcome.started", "outcome_id": "run-free", "parent_intent_id": "intent-free", "workflow_kind": "Fix the login bug"}
```

Read with `python3 consumer.py --json --scope '{"feedback": {"version": 1}}'`
(abbreviated):

```json
{"workflow_comparison": {"requests": 3,
  "dimensions": {"workflow_family": {"groups": {"research": 1, "implementation": 1, "writing": 0, "planning": 0, "administration": 0,
                                               "other_known": 0, "unknown": 1, "multiple": 0},
                                    "unknown_by_reason": {"declared_invalid": 1}},
                 "channel": {"groups": {"voice": 1, "unknown": 2}, "unknown_by_reason": {"no_source_evidence": 2}}},
  "groups": [{"workflow_family": "implementation", "provider": "anthropic", "client": "Claude Code", "requests": 1, "attempts": 2, "retries": 1}],
  "producer_support": {"workflow_kind": {"status": "observed"}}}}
```

The free text never reaches storage, logs or the response. The full fixture is
`tests/test_attribution_overlay.py` (`WorkflowComparisonTests`).

### Evidence gaps

- **Live missing producer.** The OA receipt writer emits `workflow_identity`
  (from `workflow.definition_id`) but not `workflow_kind`; OA's own lineage map
  records the kind as ledger-only. Until a separate OA release emits it, every
  live request's family is `unknown` (`not_declared`) and
  `producer_support.workflow_kind.status` is `not_emitted`. The round trip above
  is synthetic and is not a live handoff.
- No producer emits `channel` yet, so live channels are `unknown`
  (`no_source_evidence`).
- Observed client, model and effort exist only where the signal pass has read
  the bound session's transcript; otherwise `not_observed`. Requests without a
  bound native session are `no_bound_session` for every session-derived
  dimension. Only evidence at or before `as_of` counts: a turn that started
  later is ignored, and a session-level value of a session last observed after
  `as_of` cannot be placed in time, so without earlier turn evidence the value
  is `unknown` (`not_reconstructable_at_cutoff`).
- The mapping lists only kinds seen in the producer's source; a new kind stays
  `unmapped_kind` until a later mapping version names it.

## Result evidence (2026-12-16, AT05)

The opt-in `feedback` scope (version 1, unchanged request fields) adds
`result_evidence`: for each AT02 request, whether a result was produced,
delivered, verified, used, accepted, sent back for changes or explicitly
valuable. Each of these is an independent fact with its own basis, time,
version and coverage. None is inferred from another, and the counts are not an
ordered funnel (`funnel_inferred` is always `false`). It is read in the same
transaction and from the same memoized receipt pass as the rest of `feedback`;
without the scope nothing is computed. On the no-store and unmeasured paths
`result_evidence` is `null`.

The established performance projection (`quality.performance`, the public
`outcomes.performance` object, its UTC dates and gap reasons) and the legacy
review fields and counts are read here and never changed. The legacy
`human_accepted` group count keeps its original rule; the stricter verdict rule
below applies only to this section.

### Facts

| Fact | States | Evidence |
| --- | --- | --- |
| `produced` | `observed`, `failed`, `unknown` | `result.produced`; versions are `result_version`, else the full commit. A draft is produced and nothing more. |
| `delivered` | `verified`, `failed`, `stopped`, `missing_boundary`, `invalid_boundary`, `conflicting_link`, `ambiguous_attempts`, `missing_link`, `not_classified` | The performance projection per outcome. `basis` is `linked_task` (owner task timing carrying the outcome) or `oa_run_proof` (the exact single-attempt OA Run proof). |
| `verified` | `passed`, `failed`, `unknown` | The latest automated `check.result` per outcome. |
| `used` | `used`, `not-used`, `unknown` | The producer's `observed_use`, latest per `use_id` (else event); a receipt carrying a valid `upstream_outcome_id` is excluded, because its `observed_use` qualifies the cross-project link only. |
| `accepted` | `accepted`, `needs-changes`, `conflicting`, `unanswered` | The current authenticated verdict. |
| `needs_changes` | `observed`, `not_observed` | Any authenticated `needs-changes` verdict, current or superseded. |
| `benefit` | `stated`, `not-stated`, `conflicting`, `unauthenticated`, `unknown` | Explicit `benefit` on a `human-authenticated` receipt, latest per `feedback_id` (else event). |

Each row also carries `at` (the earliest establishing receipt, or for delivery
the owner's end bound), the version or versions involved, `verdict_history`,
deduplicated `corrections` and `feedback`, and up to 20 outcome ids.
`corrections` are Human involvement's intervention units of category
`correction`: a distinct command whose only origin is `human-authenticated`,
an intent other than the request's own, and one declared category. A command
seen with conflicting origins or categories is not a correction, and one
correction intent named by two requests counts for neither; each request that
names it adds one to `totals.corrections_in_multiple_requests`, as Human
involvement's `interventions_in_multiple_requests` does.

### Rules

- **Delivery.** An outcome is `verified` or `repaired` only with linked task
  evidence or the exact OA Run proof. Without either, an outcome with more than
  one `attempt_id` is `ambiguous_attempts`, because the single-attempt fallback
  cannot apply; otherwise it is `missing_link`. Two task links to one outcome
  are `conflicting_link`; a reversed clock or disagreeing boundary is
  `invalid_boundary`. A request takes its strongest outcome state in that
  order. A repaired request is `verified` with `repaired: true`, and its
  original failed outcome still counts as `failed`
  (`delivery.original_failures_preserved`). A confirmed effect, notification,
  passing check or satisfied disposition never establishes delivery; a request
  with a confirmed effect but no verified delivery is
  `acknowledged_without_verified_delivery`.
- **Verdicts.** A verdict counts only on `review.recorded` with `verdict`
  `accepted` or `needs-changes`, `acceptance_basis` `human` and `actor_origin`
  `human-authenticated`. Others are reported in `not_counted_by_reason`
  (`no_verdict`, `no_actor_origin`, `non_human_origin`, `basis_not_human`). One
  identity is one `(producer, feedback_id)`, else the event; a redelivered
  identity is a `duplicate_receipt`. Each identity attaches to its declared
  `result_version`, else the outcome's single version produced by then, else
  the unversioned outcome.
- **Supersession and conflict.** Versions are ordered by first production
  (else first review). The latest reviewed version is `current`; earlier ones
  stay in `verdict_history` as `superseded` snapshots. A late review of an
  earlier version does not supersede the newer one. Two different verdicts on
  one version are `conflicting`, listed in `verdicts.conflicting_versions` with
  the affected version, and count as neither accepted nor needs-changes.
- **No inference.** Use never establishes acceptance or value. A missing review
  is `unanswered`, never a rejection. A correction or repair is not a verdict.
  Benefit on an unauthenticated receipt is `unauthenticated` and not counted.
- **Project scope.** Review and feedback receipts that name no outcome stay at
  project scope: they are never assigned to a request, outcome or version.
  `project_scope` counts are `null` with reason
  `outside_the_shared_receipt_pass`, because this read stays on the one shared
  receipt pass, which reads only receipts that name an outcome.
- **Cutoff.** Every receipt is used only when timed at or before `as_of`. A
  verdict timed after the window but before `as_of` joins its request and is
  counted in `verdicts.after_window`. A later receipt joins a later read; a read
  at the same `as_of` returns the same totals and rows.

### Response

`result_evidence` gives `status`, `version`, `definition`, `metric_ids`,
`basis`, `funnel_inferred`, `population`, `eligible`, `excluded`,
`requests_digest` (equal to `request_lineage.requests_digest`),
`outcomes_without_request`, `totals`, `facts` (per fact `by_state`,
`requests_observed`, `requests_unknown`, `basis`), `delivery`, `verdicts`,
`project_scope`, `producer_support`, `not_inferred`, a bounded `detail` and
`truncation`.

`totals` exposes separately the reviewed numerator (`reviewed`), the eligible
population (`eligible`), `unanswered` (eligible minus reviewed), `accepted`,
`needs_changes`, `known_used`, `explicit_benefit`, `delivered_unanswered`,
`corrections`, `corrections_in_multiple_requests` and `feedback`, each an
integer count (never a JSON boolean, including when one request is eligible).
No rate between them is implied.

Synthetic example: a report `rep-1` (request `intent-rep`) is produced as
`v1` and delivered under a linked owner task. Nobody reviews it, and three
hours later the producer records `observed_use: used`. The response
(abbreviated):

```json
{"totals": {"eligible": 1, "reviewed": 0, "unanswered": 1, "accepted": 0, "known_used": 1, "explicit_benefit": 0},
 "detail": [{"request_id": "intent-rep",
   "produced": {"state": "observed", "versions": ["v1"]},
   "delivered": {"state": "verified", "basis": "linked_task"},
   "used": {"state": "used"}, "accepted": {"state": "unanswered"}, "benefit": {"state": "unknown"}}]}
```

A later authenticated `needs-changes` review of `v1` sets `accepted.state` to
`needs-changes` and `needs_changes.state` to `observed`; the delivery stays
`verified`. An `accepted` review of a new `v2` then becomes current and the
`v1` verdict is kept as a superseded snapshot.

### Independent recomputation

From the restricted store, for one request: read its outcomes' receipts at or
before `as_of`; delivery is `outcome_quality.performance_rows(store,
as_of)[outcome]['status']`; count distinct `feedback_id` values on
`review.recorded` rows with `actor_origin` `human-authenticated`,
`acceptance_basis` `human` and a verdict; check `observed_use` and `benefit`
directly. The fixtures in `tests/test_measurement_producer.py`
(`ResultEvidence*Tests`) recompute every count through actual receipt
ingestion.

### Evidence gaps

- No producer emits `observed_use`, `benefit` or `use_id` yet, and
  `result_version` only where a producer declares it; `producer_support`
  reports `not_emitted` and those stages stay unknown until a separate
  producer release, verified by ingestion and readback against the same
  generation and cutoff.
- Live reviews often lack `actor_origin`; they appear in
  `not_counted_by_reason.no_actor_origin` rather than as acceptance.
- `ambiguous_attempts` is detected from the outcome's own `attempt_id` values;
  one attempt claimed by two outcomes is excluded by the OA Run proof and reads
  as `missing_link` here.
- Project-only reviews are not counted in this read (see Rules); a count needs
  one further indexed statement, which the feedback read's statement budget
  does not include.
- Raw review and feedback text is dropped at ingestion by the receipt allowlist
  and never stored, logged or returned.

## Actionable findings (2026-12-16, AT08)

The opt-in `findings` object of the `feedback` scope returns at most one typed
finding per cause, built from the sections of the same feedback read: one
generation, one `as_of` cutoff and one population. It adds no store scan and
writes nothing. OA owns every decision and action. Telemetry returns evidence,
an owner and a check, and never applies a recommendation.

### Request

```json
{"feedback": {"version": 1, "start": "2026-11-17", "end": "2026-12-15",
              "findings": {"version": 1, "limit": 20,
                           "recovery_checks": [ /* recovery_check objects returned by an earlier read, at most 20 */ ]}}}
```

`findings.version` is required. `limit` (0–20, default 20) bounds the returned
findings, and `recovery_checks` holds at most 20 checks. Every other field of
`feedback` keeps its AT01–AT07 meaning. A malformed `findings` object fails
only this section (`status: "error"`). A malformed check is returned as
`rejected` with its reason, and the other checks are still evaluated.

### Capability negotiation

1. An old caller sends `feedback` without `findings` and gets exactly the
   earlier response. The key is absent and no finding is built. A default
   consumer read without `feedback` is unchanged as well.
2. A caller that wants findings adds `"findings": {"version": 1}`. A reader
   released before AT08 answers `feedback.status: "error"` with
   `feedback has unsupported fields: findings`. That message is the signal to
   repeat the plain request.
3. A reader with AT08 that does not support the requested version answers
   `findings.status: "incompatible"` with `supported_versions`. The rest of the
   feedback read stays intact.

### Response (`feedback.findings`)

`status` is one of these values:

- `findings`: at least one actionable cause.
- `no_finding`: a measured, healthy read with no actionable cause. Evidence gaps
  may still be listed.
- `insufficient`: fewer than `rules.min_eligible` (5) eligible starts or
  requests (`eligible_below_minimum`), a requested comparison that is
  insufficient (`comparison_insufficient`), or an evidence gap that covers
  every joinable start, so the join cannot be judged
  (`no_delivery_evidence_for_any_start`). Every reason that applies is
  listed. A read whose gap covers every start is never `no_finding`.
- `stale`: the generation is stale or interrupted. Findings come from the last
  successful generation, are marked `degraded: true` and clear nothing.
- `partial`: source coverage is partial, the read is provisional, or an input
  is unsupported (listed in `unsupported`).
- `incompatible`: the requested findings version is not supported.
- `unavailable`: there is no store, the feedback read is unmeasured, or a read
  failed (`read_failed`).
- `error`: the `findings` request is malformed.

For `unavailable`, `incompatible` and `error`, `actionable` and
`evidence_gaps` are null: nothing was observed, which is not an observed zero.

Each finding carries:

| Field | Meaning |
| --- | --- |
| `cause_key` | Stable `c1:<boundary>/<reason>`. Never per project, so repeated symptoms group under one key |
| `boundary`, `established_boundary`, `boundaries` | The first boundary the evidence establishes. Earlier boundaries are `observed`, or `partial` for incomplete ingestion. `emission` is always `not_established` because outcome-receipts-v1 carries no creation count. Later boundaries are `not_inferred` |
| `evidence_class` | `observed`, `collection_state`, `collector_counter`, `absence`, `derived_matched` or `measurement_change` |
| `kind`, `actionable` | `defect` (actionable) or `evidence_gap` (a stage nobody has evidenced yet; never counted in `actionable`) |
| `severity` | Affected share of the cause's own denominator: `high` ≥ 0.5, `medium` ≥ 0.2, otherwise `low`. Absence evidence is capped at medium and unanswered reviews at low |
| `affected` | `count`, `denominator`, `share`, `unit`, and for outcome-level causes `projects`, `workflows`, `producers` and `outcome_kinds`. Each has its top 10 rows plus `omitted_keys` and `omitted_count`, so the rows and the remainder sum to the count. The count and denominator describe one population: the count never exceeds the denominator and is never floored to a minimum. A label that is not a bounded identifier (`[A-Za-z0-9][A-Za-z0-9_.:-]{0,127}`), such as a prose workflow or project name, is grouped as `declared_invalid` and never echoed |
| `compared`, `count_basis` | Comparison and measurement causes only: the before and after numerator and denominator, and how the count was derived. A regression counts the after-side shortfall (or excess) against the before-side rate on the after-side denominator. A coverage change counts the after-side difference from the before-side coverage |
| `next_check` | The next observation that would test the cause: its recovery condition, or for a comparison a new declared change |
| `coverage`, `timestamps`, `inputs` | Source coverage, first and last affected times, as_of, generation run, digest and finish time, comparison key and definition versions |
| `owner`, `suggested_action`, `producer_gap`, `applied` | Who acts (`oa`, `oa-producer`, `agent-telemetry`), the existing OA owner, the suggested action, the exact producer field and the recovery order. `applied` is always false |
| `product_recommendation` | False for every measurement-only cause, so a capture change is never presented as a product change |
| `recovery_check` | A falsifiable check to send back later. Null for comparison and measurement causes, which recover only through a new declared change |
| `sample_outcome_ids`, `affected_digest` | At most `min(5, detail_limit)` restricted outcome IDs, plus a digest of the full affected set |

The response also contains `below_threshold` (causes seen fewer than
`min_affected` (2) times), `insufficient_inputs`, `unsupported`, `unobserved`,
`last_good` and `truncation`. `unobserved` lists what no receipt can establish:
emission loss, channel (Voice, dictation, text, mobile, handoff) and human
attention. These are never findings and never zero.

### Causes and owners

| Cause | Boundary | Acts | Existing OA owner |
| --- | --- | --- | --- |
| `ingestion/receipt_root_unavailable`, `ingestion/receipt_root_never_collected` | ingestion | agent-telemetry | AL19/AL21 (stability) |
| `ingestion/receipts_rejected` | ingestion | oa-producer | AL19/AL21 |
| `oa_join/missing_delivery_link`, `oa_join/conflicting_delivery_link` | oa_join | oa-producer | AL08/AL09 (review) |
| `oa_join/delivery_link_not_emitted_for_kind` (evidence gap) | oa_join | oa-producer | AL08/AL09 |
| `delivery/failed` | delivery | oa | AL19/AL21 |
| `verified_use/observed_use_not_emitted` (evidence gap), `verified_use/reference_without_*` | verified_use | oa-producer | AL17A/AL17B (research and report return) |
| `human_feedback/delivered_unanswered` (evidence gap) | human_feedback | oa | AL08/AL09 |
| `comparison/<metric>_regression`, `measurement/<gate>_coverage_changed` | from AT07 | oa | AL19/AL21 |

Every finding also names AL22–24/AL31 for qualification. A missing delivery
link is a join defect for an outcome kind its producer has linked with
delivery evidence on any outcome visible at `as_of`, including before the
read window (`outcome_kinds_with_links`). A listed kind with no linked start
in the window is named in `outcome_kinds_linked_only_before`: its starts
stopped joining, which is a join regression and an actionable finding, not an
evidence gap. A kind its producer has never linked at all, such as review
outcomes in the December store, is the `delivery_link_not_emitted_for_kind`
evidence gap. Whether that kind needs a link is OA's decision.

`ingestion/receipts_rejected` counts rejected receipt lines cumulatively per
receipt root, against every line that root has read. The reader counts each
line once, so a later scan that reads nothing neither hides nor clears the
count. `rejected_by_reason` is the most recent scan's breakdown, the only one
the store keeps. A start whose
producer's receipt root is unavailable is counted under the ingestion cause
(`possibly_affected_starts`) and never under the join. A comparison regression
is reported only when AT07 marks the matched metric `comparable` and
`established` in the adverse direction. A coverage change that withheld an
AT07 claim becomes a `measurement/` finding with
`product_recommendation: false`.

### Recovery

A finding's `recovery_check` records its baseline: generation run, affected
count, denominator, window, `as_of`, definitions and `scope`. For an outcome
cause (a missing, conflicting or never-emitted delivery link, or a failed
delivery) the `scope` keeps each affected (project, producer, workflow)
combination in `combinations`, each with its own baseline `denominator` and
the fields it matches as a class (`classes`), at most 24 combinations, plus
`omitted_combinations`. It also keeps each affected project, producer and
workflow on its own (at most 64 keys per dimension, plus `omitted_keys`) as
description. For a receipt-root cause the `scope` keeps each affected root.
Send the check back unchanged in `findings.recovery_checks`. A check without
a valid `scope` is `rejected` (`invalid_baseline_scope`). Each check then
returns one of `recovered`, `persists`, `not_demonstrated`, `incompatible` or
`rejected`:

- `incompatible`: the definition versions, time zone or filters differ. A
  check returned before rules version 2 (AT10, 2026-12-16) reads
  `definitions_changed` here and is never re-judged under the new rule.
- `persists`: the cause is present in this read. For rejected receipts, a
  rejection after the baseline in any receipt root of this read, counted as
  described below.
- `not_demonstrated`: one of these reasons applies:
  - the read is not healthy (`feedback_status:<status>`)
  - the generation is not later than the baseline's
  - the window starts before the baseline window's end, or the cutoff is not
    later
  - an outcome cause's scope records no combinations
    (`scope_combinations_missing`)
  - the baseline scope omitted combinations or keys, so equivalence cannot be
    checked inside each, and for rejected receipts a rejection in a root the
    scope does not name cannot be judged new (`scope_not_bounded`)
  - the denominator is below
    `max(5, ceil(baseline denominator × 0.5 × dates / baseline dates))`, or
    any affected combination (for receipt-root causes, any affected root) is
    below `max(1, ceil(its baseline denominator × 0.5 × dates / baseline
    dates))` (`coverage_not_equivalent`, with each short combination in
    `scope_shortfall`: at most 10 rows plus `scope_shortfall_omitted`)
- `recovered`: only when none of the above applies.

`incompatible` (`definitions_changed` or `scope_changed`), `counters_reset`,
`scope_combinations_missing` and `scope_not_bounded` carry `next_step`:
compare a new baseline, that is, read
the findings again and send the check that read returns with a later,
non-overlapping window.

A newer generation with an empty window is therefore `not_demonstrated`. It is
never a recovery. Neither is a later window in which the affected combination
is silent while other work goes on: if every missing link was proj-b ×
def-impl, a later window in which proj-b runs only def-other and proj-a runs
only def-impl meets each project and workflow on its own, but
`scope_shortfall` names the silent combination proj-b × obsidian-agent ×
def-impl with denominator 0.

`unattributed`, `declared_invalid`, `multiple` and (for producers) `unknown`
name a classification, not a project, producer or workflow. A combination
holding one is matched only by items given that same classification, never by
an identifier spelled the same way. Two different free-text labels are both
`declared_invalid`, so one can stand in for the other; every combination
matched by class is therefore listed in `matched_by_class` with its later
denominator, and the free text itself is never returned.

Rejected receipts recover on their own counters, not the read window. Only
lines read and rejected after the baseline count. A rejection after the
baseline in any receipt root of the later read `persists` with its count
(`current_affected`, and per root in `new_rejections_by_root`). A recorded
root counts the rejections above its baseline. A root clean or absent at the
baseline counts from 0, but only when the baseline scope recorded every
affected root: when the 64-key bound omitted some (`omitted_keys`), a
rejecting root the scope does not name may be an omitted one, so it is not
counted and the check reads `scope_not_bounded`. New rejections are counted
before counters are compared, so a rebuilt store never hides one: a recorded
root whose counters are below the baseline adds nothing to the count
(`roots_below_baseline` says how many such roots there are), and when nothing
new is rejected the check reads `counters_reset`. Recovery needs at least
`max(5, baseline affected)` new lines in total from the affected roots, at
least one new line from every affected root, and no new rejection anywhere. A
scan that reads nothing is `coverage_not_equivalent`.

A producer version change is reported as
`source_versions_changed`. It does not by itself block recovery, because that
change is usually the fix. `original_unknown_effects` stays `preserved`:
recovery is shown only by later requests, and the baseline's affected items
keep their recorded state in any re-read of the baseline window.

### Synthetic example

Synthetic receipts in project `proj-a` include three started implementation
outcomes with no delivery link and three delivered ones. Project `proj-b` has
two of each. All of them come from producer `obsidian-agent` with workflow
`def-impl`. The read returns one cause, not two per-project recommendations:

```json
{"status": "findings", "actionable": 1,
 "findings": [{"cause_key": "c1:oa_join/missing_delivery_link", "boundary": "oa_join", "severity": "high", "kind": "defect",
   "affected": {"count": 5, "denominator": 10, "share": 0.5, "unit": "outcomes",
                "projects": {"distinct": 2, "rows": [{"key": "proj-a", "count": 3}, {"key": "proj-b", "count": 2}],
                             "omitted_keys": 0, "omitted_count": 0, "total": 5}},
   "boundaries": {"emission": "not_established", "ingestion": "observed", "oa_join": "gap", "delivery": "not_inferred",
                  "verified_use": "not_inferred", "human_feedback": "not_inferred"},
   "owner": {"acts": "oa-producer", "role": "review"}, "producer_gap": {"field": "timing.interval"}, "applied": false,
   "next_check": "in a later healthy generation, a window that starts after the baseline window shows no ingested start without a delivery link among at least the required starts",
   "recovery_check": {"version": 1, "cause_key": "c1:oa_join/missing_delivery_link",
                      "baseline": {"generation_run_id": 1, "affected": 5, "denominator": 10, "local_dates": 28,
                                   "scope": {"projects": {"proj-a": 6, "proj-b": 4}, "producers": {"obsidian-agent": 10},
                                             "workflows": {"def-impl": 10}, "omitted_keys": 0,
                                             "combinations": [
                                               {"project": "proj-a", "producer": "obsidian-agent", "workflow": "def-impl",
                                                "classes": [], "denominator": 6},
                                               {"project": "proj-b", "producer": "obsidian-agent", "workflow": "def-impl",
                                                "classes": [], "denominator": 4}],
                                             "omitted_combinations": 0}}}}]}
```

A later read must meet all of these conditions to return `recovered`:

- it comes from a newer successful generation
- its window starts at or after the baseline window's end
- its status is `current`
- it has at least 5 starts
- at least 3 of them in `proj-a` × `obsidian-agent` × `def-impl` and 2 in
  `proj-b` × `obsidian-agent` × `def-impl` (half of each combination's
  baseline denominator for a window of the same length); `def-impl` work
  elsewhere, or other workflows in `proj-b`, never stands in for it
- it has no start without a delivery link

The `FindingsRecoveryTests` and `FindingsContractTests` in
`tests/test_measurement_producer.py` run this through actual receipt
ingestion and the consumer. One of them exercises a research return, a
correction, shared usage and unknown Voice evidence.

### Read-only canary

The registered owner can run this on the installed checkout. It opens the
store read-only (`mode=ro`), performs no collection and writes nothing:

```bash
python3 consumer.py --json --scope '{"feedback": {"version": 1, "findings": {"version": 1, "limit": 5}}}' \
  | python3 -c 'import json,sys; f=json.load(sys.stdin)["feedback"]["findings"]; print(f["status"], f["actionable"], [x["cause_key"] for x in f["findings"]])'
```

Print only the status, the counts and the cause keys. The full response is
restricted and must not be pasted into a public place. Compare it with the
same command without `findings`: every other key of `feedback` must be equal.

### Rollback

No store, schema, collector, publication or OA producer change belongs to
this feature, so rollback is a source revert of `outcome_quality.py` and
`consumer.py` forward on current main through the existing publisher. After a
revert, a findings request gets the pre-AT08 `unsupported fields: findings`
error (step 2 of capability negotiation). Callers that follow negotiation then
repeat the plain read, which is unchanged. To check a rollback, run the
canary. It should return that error, and the plain command should match its
pre-rollback output for the same `as_of`. Earlier findings and checks held by OA
stay valid evidence of what was read at their generation.

### Read-only OA integration and producer gaps

OA reads `feedback.findings` through its existing restricted consumer path and
keeps every decision. Telemetry sends no message, starts no poll, creates no
review and applies no fix. When a finding names `oa-producer`, its
`producer_gap` lists:

- the receipt interface and field
- the recovery order: reader first (already released), then producer emission,
  then a later generation read

The fixtures here are the producer test cases. A synthetic handoff is never
marked live. These producer gaps remain open:

- `timing.interval` or the exact OA Run proof for every started outcome (the
  join)
- `observed_use` with `use_id` on returned research and reports (verified use)
- `upstream_outcome_id`, `upstream_result_version` and `use_id` on every
  upstream reference (downstream use)

Emission loss stays unestablished until a producer emits a creation count.

## Retired manual-input measures (2026-12-17, AT15)

Since 2026-12-17 the restricted reads no longer measure anything whose value can
come only from the operator's input. Five sources are retired:

- `review_verdict`: a review verdict or its acceptance basis
- `benefit_statement`: a benefit statement
- `authenticated_command`: a human-authenticated command or receipt (only OA's
  Telegram bridge records these, so it counted the operator only there)
- `attention_timer`: the attention timer
- `operator_classification`: an operator `investment_class` or a user-entered
  scenario value

A sixth, `every_command_as_human`, retires `human_interventions`, which called
every command human.

### Where it applies

The retirement happens at the restricted read boundary only:
`consumer.consumer_view` computes the read as before and then calls
`outcome_quality.retire_manual_input`. The shared computations are unchanged,
so public machine datasets, `outcomes.jsonl` included, keep their bytes for the
same store. The local economics report archive also keeps its closed-day files.
No receipt, ledger record or timer interval is changed or removed, and the
timer tool still works.

### How a field retires

A retired field keeps its key and reads `null`. Each read that holds one lists it
once under `retired`:

```json
{"field": "human_accepted", "paths": ["groups[*].human_accepted"],
 "sources": ["review_verdict"], "reason": "retired_manual_input",
 "date": "2026-12-17", "replacement": "interaction"}
```

`paths` are relative to the section that holds the list: `.` separates keys,
`[*]` is each list item and `*` each mapping value. `replacement` is one of:

- `interaction`: AT14's interaction section
  ([SIGNALS.md](SIGNALS.md#interaction-read-at14))
- `interventions_by_origin`: operator commands by sender
- `repairs`: recorded repair outcomes

Quality and accounting show operator commands in `interventions_by_origin`,
by the sender the producer declared (`human-authenticated`, `coordinator`,
`watcher`, `agent`, or `unknown`). Economics result blocks point to
`accounting.totals.outcomes.period.interventions_by_origin` and
`economics.weekly_account.interventions.by_origin` for the sender counts.

### What retires, by read

- **Top level** (default read): `attention`.
- **`quality`**: in groups, `human_accepted`, `unclassified_reviews`,
  `needs_changes`, `feedback` and `human_interventions`; in outcomes, `verdict`,
  `acceptance_basis`, `feedback_count`, `human_interventions` and
  `authenticated_human_intents`.
- **`accounting`** and **`economics.workspace`**: in every measure block,
  `reviewed`, `human_accepted`, `needs_changes`, `delivered_unreviewed`,
  `acceptance_rate` and `human_interventions`; the group and total `attention`,
  `attention_previous` and `attention_lifetime`; and in `run_usage` and
  `outcomes`, the review, feedback and authenticated fields, including each
  run's `verdict`.
- **`economics`**: report attention and mode seconds; results review fields;
  `human_accepted` and `recorded_attention_hours` changes and trend values;
  `coverage.attention`; each context's `investment_class`; and the
  `goal_assessment.observed` and `.met` of a `human_accepted` goal. The goal
  itself stays.
- **`economics.weekly_account`**: see
  [ATTENTION_ECONOMICS.md](ATTENTION_ECONOMICS.md#retired-manual-input-measures-2026-12-17-at15).
- **`feature_history`**: each attempt's `review_verdict`, `acceptance_basis` and
  `authenticated_human_intents`, and each result's `acceptance`.
- **`experiment`**: `verdicts` and their basis.
- **`feedback.request_lineage`**: review, benefit and timer-binding counts, and
  the `manual` origin count and label. These are beyond the named minimum: each
  can come only from a retired source.
- **`feedback.involvement`** (version 2): the intervention counts and
  categories, the confirmed-attention block and each request's confirmed seconds.
  The command counts by sender, the denominator and the eligible requests stay.
- **`feedback.result_evidence`** (version 2): the `accepted`, `needs_changes`
  and `benefit` facts; the reviewed, unanswered, accepted, needs-changes,
  explicit-benefit, delivered-unanswered, feedback and correction totals;
  `verdicts`; verdict history; benefit producer support; and project-scope
  review counts.
- **`feedback.downstream_use`**: attested benefit.
- **`feedback.matched_comparison`** (`feedback_matched_comparison` version 4,
  rules still 4): the `accepted`, `needs_changes`, `review_coverage`,
  `attention_coverage`, `manual_touches`, `corrections` and `rework` metrics;
  the `review` coverage gate; unreviewed and attention-unknown coverage; and the
  attention block. `repairs` replaces `rework`.
- **`feedback.findings`**: a cause that needs a retired measure is never derived.
  These are `human_feedback/delivered_unanswered`,
  `comparison/{accepted,needs_changes,manual_touches,corrections,rework}_regression`
  and `measurement/review_coverage_changed`. They are listed under `retired`
  with no paths, and a recovery check on one reads `incompatible` with reason
  `cause_retired`.

### Outcomes by recorded request

Quality groups and every accounting measure block add `requests`:

```json
{"with_request": {"total": 5, "by_workflow_kind": {"implementation": 5}},
 "without_request": {"total": 1, "by_workflow_kind": {"source-promotion": 1}},
 "unresolved": 0}
```

The split uses the AT02 lineage at the read's `as_of`. `with_request` counts
outcomes that belong to a recorded original request. `without_request` counts
outcomes with reason `no_request_link` or `linked_outcome_without_request`.
`by_workflow_kind` is the `workflow_kind` OA declared on the outcome's receipts:
one value, `multiple` or `not_declared`. `unresolved` counts contradictory,
unresolved or cyclic links, an outcome id more than one producer holds, and
outcomes with no receipt by the cutoff. `request_split_basis` states the rule.
The split reuses the read's memoized receipts.

### Versions

`telemetry-consumer-v1`, `FEEDBACK_VERSION` 1 and `REPORTING_INTERFACE` are
unchanged. The following rise:

- `REQUEST_LINEAGE_VERSION` 2 and `feedback_linked_original_requests` 2. The
  request counts and membership use the same rules. The new version changes
  the feedback baseline comparison key to identify the retired lineage fields.
- `INVOLVEMENT_VERSION` 2: `feedback_human_interventions` 2,
  `feedback_confirmed_request_attention` 2
- `RESULT_EVIDENCE_VERSION` 2: `feedback_result_stages` 2,
  `feedback_result_verdicts` 2
- `feedback_cross_project_links` 2
- `feedback_matched_comparison` 4, so a `comparison_key`, pinned definitions or
  findings definitions taken earlier read as changed definitions

`DOWNSTREAM_USE_VERSION` stays 1. Its affected link metric rises to version 2.
The catalogue keeps every row. Affected derivations get a raised `Version N.`
prefix and a caveat that states the retirement. Rows the page no longer shows
become `machine-only`.

### OA compatibility

Every key OA's Usage and observation pages and its producer check read is still
present, no list or list item becomes null, and the producer check's contract,
pricing, freshness, weekly contract and feature-history conditions still hold.
OA's run details retain their `verdict` key with a null value and display
“not reviewed.” OA's current labels also display a retired review count as `0`
and a retired acceptance rate as having no verdicts.

### Rollback

Revert the AT15 commit forward on current main. Nothing is stored or migrated,
so no data needs repair. The next collection regenerates the catalogue rows.
Reads then return the retired values again, and keys taken under the raised
versions read as a different comparison.
