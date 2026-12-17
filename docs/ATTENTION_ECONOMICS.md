# Attention Economics — AE-01

## Evidence map and implementation plan (2026-10-01)

The baseline already provides exact-model API-equivalent pricing, deduplicated
provider sessions and UTC usage, a five-mode content-free timer, frozen governed
loop evidence, successor receipts, private workspace accounting, and equal-window
usage comparisons. The passive guidance spike rejects reconstructing guidance
from provider activity. Keep those mechanisms and their definitions.

A read-only inventory found usage from 2026-02-28, 308 successor outcomes from
2026-09-09, 803 frozen rounds and 81 frozen specifications. There were no eligible
completed timer intervals; the one recorded interval was cancelled. No historical
human attention is recoverable from that evidence. There were four explicit
reviews, receipt-backed checks, interventions, result and publication events.
Receipt commit references do not establish complete code-change history. Monthly
subscriptions were configured without historical effective dates. Actual cash
entries and dated goal/context records were not configured. These counts describe
the inventory snapshot, not permanent coverage guarantees.

Implement in this order:

1. **Metrics:** add catalog definitions before implementation. Keep attention in
   seconds/hours, elapsed spans in seconds, API-equivalent USD, cash USD and
   subscription estimates separate. Show counts and denominators, never a
   productivity, quality or token-volume score. Worth requires an explicit goal
   or assumption; the existing browser-only scenario remains hypothetical.
2. **Attribution:** reuse the registry, receipt/native-session joins and workspace
   accounting. Publish only registered stable project codes or approved labels.
   Conflicting/multiple project links are shared, missing links unattributed;
   session-to-repository correlation differs from an explicit project mapping.
   Union sessions, outcomes and code revisions once; preserve unassigned usage,
   shared session dollars, ordinary attempts, repairs and unknown counters.
3. **Context and spending:** add an append-only restricted operator ledger with
   stable IDs, recorded/effective dates and provenance. Store goal/status/context
   prose locally; never export it. Support explicit USD cash entries and dated
   subscription schedules. Undated monthly configuration is a current rate,
   never evidence of historical payments. No hourly value is assumed.
4. **Code evidence:** add an explicitly configured read-only Git metadata adapter.
   Read first-parent commit identity, UTC time and numeric shortstat only; never
   code, filenames, commit messages or authors. Bound scans and backfill, retain
   last-good rows, report incomplete/unavailable/rewritten source states, and
   deduplicate copies by registered project and revision. Publish an additive
   schema/dataset and reconcile it. Do not modify source repositories or Console.
5. **Reports:** generate four windows through normal collection. Economics
   comparisons use the latest closed 7/30/90 UTC dates and the preceding equal
   period; all-history has no previous period. Disclose source bounds, partial
   refinement capture, timer incompleteness and mixed outcome cohorts. Preserve
   closed daily history and archived report/context versions. Add a compatible
   read-only consumer capability using the existing reporting-map interface.
6. **Interface:** show investment alongside owner-verified delivery, unfinished
   and failed work, verified repairs, evidence gaps, bounded project detail,
   comparisons and numeric code metadata.
   Keep the dark/offline page, capacity bubble, scenario lab, prior measurements,
   fixed windows, six rows plus exact other, and at most 48 trend buckets.
7. **Acceptance:** verify attribution unions/remainders, shared/unassigned totals,
   unknown versus recorded zero, cross-midnight attention, context provenance and
   effective dates, subscription/cash separation, code privacy and bounded
   recovery/backfill, additive schemas and manifest reconciliation. Run full
   tests, check/doctor/collection/scrub, hash closed daily rows before and after,
   review the diff and inspect 390 px and 1,440 px layouts, disclosure focus,
   contrast, and page overflow. Integrate source commits linearly on main,
   publish through the configured wrapper, and verify remote and served bytes.

## Interpretation

Investment and recorded results are descriptive. Active performance uses the
owner’s exact task timing or OA implementation proof and reports the UTC terminal date.
Operational review records and the original last-receipt cohorts remain
accessible in the machine and consumer interfaces.
Passing check evidence does not establish all tests, correctness or goal value.
Elapsed receipt spans and waits are not human attention. A code revision or line
count establishes a recorded change, not quality, usefulness or causality.
Missing timer/cash/context evidence remains unknown. Frozen loop results remain
their own historical cohort and are not added to successor receipt counts.
Since 2026-12-17 the restricted reads retire recorded attention, human
acceptance, investment classes and scenario values, because only the operator's
input can supply them; see
[Retired manual-input measures](#retired-manual-input-measures-2026-12-17-at15).

Implementation/interface details and verification evidence are recorded below
as the work is completed.

## Collection and attribution

Normal collection migrates the project-owned store additively to schema 5,
collects bounded configured Git metadata, generates public machine rows and the
four investment reports, then archives the successful report locally. Opening
the consumer or dashboard never scans a repository or provider. The existing
scheduler and publication wrapper remain the only update path.

The public `code_changes` dataset is additive; discover it through the machine
manifest. Its additive `source_coverage` names capture states independently of
the observed rows' date bounds; rejected private configuration keys are never
published. Its `project_id` joins `projects.project_code`. Stable change identity
deduplicates copies of the same registered project/revision. `files_changed`
counts file touches per revision, not unique files across a period; insertions
and deletions are numeric text shortstats. Missing merge statistics stay null.
Coverage applies to configured first-parent histories, not every branch or file.
Native revisions and root paths stay restricted in SQLite. No code, filename,
message, author, diff, OS configuration or provider file is written or retained.

Add source entries only to ignored `sources.local.json`, for registered projects
and explicit absolute checkout paths already approved for attribution:

```json
"code_roots": [
  {"root_id": "project_code", "project_id": "REGISTERED_PROJECT_CODE",
   "path": "<ABSOLUTE_LOCAL_CHECKOUT_PATH>", "max_commits": 200,
   "since": "1970-01-01"}
]
```

This array is under `observatory`. Each collection reads at most the configured
batch (maximum 1,000 plus one continuation record) per source. Pending backfill,
unavailable roots, identity changes, rewritten ancestry and disabled roots have
named coverage states. Retained metadata survives outages and rebuilds; no source
history is erased. A duplicate source cannot duplicate public change rows.

Derived roots (AT13, 2026-12-17) need no configuration. Every registered or
automatically registered repository with a readable local checkout and no
configured root gets a derived root during collection: a salted `drv-` id that
names no path, read with the same bounded first-parent rules (200 commits per
collection from 1970-01-01) and without the `projects.json` check. Derived roots
and their commit counts stay in the restricted tier (`derived_code_roots` and
`derived_code_observations`) and appear only as `derived_roots` on restricted
project rows. They never enter public `code_changes` rows, `source_coverage`,
the manifest text or an outcome's revision association, which keep coming only
from explicitly configured roots. Each repository identity (origin digest, else
main path) counts once per project however many clones or worktrees it has, and
none is derived where a configured root of the same project already covers it.
Derived reads pass `log.showSignature=false`, `--no-textconv` and
`--no-ext-diff`. A derived root that cannot be read reads
`unavailable`, or `retained-last-good` once it has history, with its reason.
Configured and derived roots whose project had no session in 90 days carry the
restricted `activity` `inactive` with the last session date; nothing is deleted.

When a checkout's history no longer contains a source's cursor (an amended or
rebased tip, a branch switch or a detached checkout), that collection reports
`partial` with `code_history_rewritten` and resumes from the common ancestor, or
restarts the bounded backfill when none exists. Revisions already recorded stay
counted, so a replaced revision appears beside its replacement; additive
`source_coverage.rewrites_resumed` counts these resumptions. `collect.py --doctor`
names sources that remain `retained-last-good` or `unavailable` as `code_sources`.

An outcome's optional public association is `exact` for an explicit registry
code/approved label, an explicitly configured private receipt project link, or a
full receipt revision matching configured Git evidence. One observed native
session repository supplies `correlated` association; conflicting projects are
`shared`, missing evidence `unattributed`. Shortened revisions do not establish a
repository join. Configure private receipt project links under
`economics.project_links` only when that association is explicitly known.
Project association does not make shared per-outcome dollars exact. Usage totals
union measured project activity once; per-outcome figures are never added to
that total. Ordinary attempts and repairs stay in investment even without a
successful result. Shared/Unassigned is separately visible.

## Restricted context and actual spending

`tools/economics.py --record-file LOCAL_JSON_FILE` appends one bounded record to
the restricted `economics-ledger.jsonl` under the configured state directory.
The file is mode 600 and shares the timer/collector lock. Optional `--state-root`
and `--project-root` support an explicitly selected installation. The command
prints only a safe acceptance/rejection state, never supplied prose.

For a context entry, use a registered stable project code, a stable entry ID,
revision 1, a UTC effective date, and concrete provenance:

```json
{
  "kind": "context", "entry_id": "project-goal", "revision": 1,
  "project_id": "REGISTERED_PROJECT_CODE",
  "effective_at": "2026-10-01T00:00:00Z",
  "provenance": "Operator decision recorded locally",
  "status": "active", "goal": "An explicitly chosen project goal",
  "context": "Relevant private context",
  "goal_metric": "owner_verified_delivery", "goal_target": 1
}
```

Goal metric and target are optional. Use `owner_verified_delivery` for the
count of independently verified deliveries, including verified repairs. An
unmet threshold stays undetermined when outcome coverage includes unknowns. The
existing `delivered`, `human_accepted` and `verified_delivered` identifiers
retain their historical disposition, review and passing-check meanings.
The assessment reports the observed count versus that explicit target; it never
claims overall worth. Status is one of `planned`, `active`, `paused`, `completed`,
`retired`, `unknown`. README purpose can supply sourced context; it cannot prove
operator priorities, acceptance criteria, present status or monetary value.

Update with the same `entry_id` and the next revision; revisions must be
sequential. Repeating an identical revision is idempotent and a conflicting
revision is rejected. Every append supplies its own recorded date and event ID.
Context selection honors effective dates and report `as_of`; later context
cannot rewrite measurements or admitted forecasts. The private
`economics-reports/latest.json` and offline `latest.html` follow collection; the
HTML places private goals, provenance, status and recorded cash alongside
complete project measurements, with current versus period-effective context
labelled. Both files remain mode 600 outside Git, with no external requests.
The first report for each
closed UTC end-date is atomically archived under `economics-reports/YYYY-MM-DD.json`
and never replaced. Subsequent receipts may move an outcome to a later
last-receipt cohort; the archive preserves what an earlier report actually said.

A cash entry uses the same append mechanism:

```json
{
  "kind": "cash", "entry_id": "payment-one", "revision": 1,
  "project_id": null, "effective_at": "2026-10-01T00:00:00Z",
  "provenance": "Operator-entered payment evidence",
  "date": "2026-10-01", "amount_cents": 1234, "category": "subscription"
}
```

USD cents must be a nonnegative integer; categories are `subscription`, `api`,
`other`. A project allocation requires its explicit code, otherwise spending is
Shared/Unassigned. The latest entry revision is counted once by booked UTC date.
No entry is unknown, an explicit zero is observed zero. This is an incomplete
operator ledger, not a discovered invoice. Cash remains private by default;
optional `economics.publish_cash_aggregates: true` publishes only period totals,
entry counts and basis. This option requires its own explicit operator decision.
Do not add a subscription estimate to a cash entry for the same payment.

Legacy `subscriptions.local.json.monthly_usd` remains a current configured rate.
It is never backdated into a historical estimate. Add explicitly known dates to
the same ignored file to support period estimates:

```json
{
  "monthly_usd": {"openai": 200},
  "periods": [
    {"from": "2026-10-01", "to": null, "monthly_usd": {"openai": 200}}
  ]
}
```

Each covered vendor-day contributes monthly rate/calendar days in its month.
Overlapping vendor schedules are rejected. Missing vendor-days, partial sums
and current rates stay visible; only complete dated coverage supplies a period
estimate or difference. These are estimated allocations, separate from actual
payments and API-list-price equivalents. No project share is inferred.

## Consumer and producer interface

`telemetry-consumer-v1.economics` adds `contract: attention-economics-v1` with
generation, units, uncertainty, report, complete project rows, context, current
context and optional workspace accounting. Existing consumer fields keep their
meaning. Supported economics scopes are `days: 7`, `30`, `90`, `"all"`; omitted
days defaults to 30. Other requested windows return `unsupported-window` for
this capability without changing the existing consumer response.

The report has explicit closed period/previous-period bounds, totals, six
projects plus exact other, Shared/Unassigned, at most 48 trend buckets, family
coverage and qualified signed changes. Healthy capture and covered dates supply
`change.values`. Covered dates with partial capture can supply separate
`change.observed_values`, shown as a recorded difference with partial coverage;
the complete comparison stays null. Code/result capture missing for a project
remains unknown. Units include recorded human seconds/hours, API-equivalent USD,
cash USD, subscription estimated USD, counts, text lines, and **summed receipt
span seconds** (which can overlap). Private context contains provenance,
effective/recorded dates, revisions, explicit goal assessment, cash allocations
and previous-period entries. `current_context` can show decisions effective today
without applying them to a report ending yesterday.

Pass the existing `workspace-reporting-v1` map as scope `reporting` to obtain the
same repository/Project joins and union/allocation/remainder logic under
`economics.workspace`, using the closed economics dates. Existing accounting
also adds period/previous/lifetime outcome and attention figures. Cross-midnight
timer intervals split at exact UTC boundaries. Shared or unassigned attention
and outcomes participate in totals once. Local portfolio imports remain local;
their usage enters the restricted report, never the public report or archive's
public measurements.

Console can display this capability and edit records via the bounded local CLI;
this implementation changes Telemetry only. Producer adoption is required for
more complete evidence: emit existing explicit session/attempt bindings,
`measurement_version: 2` from `outcome.started`, repair references, intervention
identities, check results, and explicit review verdict/basis. Native usage
portions still require the existing usage scope contract. Receipt commit
references should be full revisions to support configured repository joins.
No new Console endpoint, scheduler, provider probe or write to a producer is
authorized or necessary for this Telemetry implementation.

## Completed validation

The isolated implementation passed all 296 repository tests, source probes,
normal collection, scrub, schema/store integrity, twelve-dataset manifest and
seven machine reconciliation checks. All 204 pre-existing closed daily files
and five frozen machine datasets kept their bytes across repeated collections.
Real and 1,000-project browser fixtures passed 390 px/1,440 px overflow, keyboard
disclosure/focus, contrast, four-window and cardinality checks. Production
activation, linear integration and served delivery are verified separately when
the configured publication wrapper runs. The sanitized register in
[STABILITY.md](STABILITY.md) records behavior and remaining evidence limits.

## Weekly maintenance versus goal account (2026-10-20)

Context entries accept an optional `investment_class`: `maintenance`
(configuring, prompting, debugging and maintaining OA/Telemetry), `client`,
`personal` or `other`. Record or correct it with the same append-only
`tools/economics.py --record-file` revision mechanism; it is never inferred.

Scope `{"days": 7, "weekly_account": true}` adds a private
`economics.weekly_account` (`weekly-attention-account-v1`) for the latest closed
UTC week. It groups measured projects by their latest effective class (otherwise
`unclassified`; Shared/Unassigned separate) and reports tokens, API-equivalent
dollars, unpriced tokens, recorded timer seconds and results per class; enabling
maintenance versus goal-execution investment; verified delivery, incomplete,
failed and repaired outcomes with gaps; recorded or unknown effort; interventions by trusted origin
with authenticated human intents; and operator context corrections. It names a
`next_adjustment` and `other_adjustments` from fixed rules over that evidence
(rebalance maintenance, classify projects, producer origin, delivery evidence,
pricing coverage), and lists what is `unavailable`, always
including return on investment and human value. No timer, form or review is
required; missing effort stays unknown, never inferred from tokens, runtime,
latency or churn. The account is evidence for the operator's own judgement, not
human acceptance of usefulness.

Revision 1, above, was replaced on 2026-12-17 by revision 2 (see
[Retired manual-input measures](#retired-manual-input-measures-2026-12-17-at15)).

## Human involvement and rework (2026-12-16, AT04)

The opt-in `feedback` scope of `telemetry-consumer-v1` (see
[OUTCOME_ADAPTER.md](OUTCOME_ADAPTER.md#request-lineage-2026-12-16-at02)) adds
`involvement` (version 1). It uses the same bounds, `as_of` cutoff, filters,
generation and AT02 requests as the rest of the feedback read, from the same
memoized receipt pass. Its `eligible` count and `requests_digest` equal those of
`request_lineage` and `workflow_comparison` in the same response, so retries,
children and repairs add no request. Without the scope the consumer does not read it, and the
no-store response carries `involvement: null`. Three blocks stay apart:
interventions, confirmed attention and observed timing.
Since 2026-12-17 (version 2) the restricted read retires the intervention counts
and the confirmed attention; see
[Retired manual-input measures](#retired-manual-input-measures-2026-12-17-at15).

### Interventions

The existing trusted-origin and parent-intent rules decide who acted. Commands
are distinct `command_id` values (else `event_id`), so a replay counts once. A
command seen with two `actor_origin` values is `unknown` and never human. One
**intervention** is one distinct producer `parent_intent_id` carried by a
`human-authenticated` command inside the request, other than the request's own
intent. A correction that fans out to coordinator child commands and a watcher
is therefore one intervention. An intent named in two requests counts for
neither (`interventions_in_multiple_requests`).

A category counts only from an explicit `intervention_category` on that
intent's authenticated commands: `correction`, `repeated-explanation`,
`manual-transfer`, `intervention`, `stop` or `resume`. Without one the
intervention keeps a separate unknown reason: `no_category`, `declared_unknown`
or `conflicting_category`. A category on a watcher, agent or coordinator command
names nothing (`categories_without_authenticated_owner`). A turn, repair, pause,
wait or negative verdict never names a category. Nothing is read from prose, and
no channel or voice is inferred.

A request is **measured** when some receipt of it carries `actor_origin`. Then
zero interventions is an observed zero (`requests_measured_zero`, for example an
operator-silent automated run); otherwise the request is `requests_unmeasured`
and its detail row shows `interventions: null`. `numerator` sums interventions
over measured requests, `denominator` counts measured requests, and
`per_measured_request` is null when the denominator is zero. `deduplication`
states the basis.

### Confirmed attention

The content-free timer is project-only. Its intervals are never joined to a
request by time overlap, project, session or folder. A request's attention is
confirmed only by an existing interval that is:

- explicitly recorded by the operator and **stopped** (completed in the ledger,
  not active, not cancelled) and valid by the ledger's own parser, which drops
  overlapping, duplicate and malformed rows;
- named by `stopped_interval_id` on a receipt of this request whose
  `actor_origin` is `human-authenticated` or `coordinator` (a trusted producer
  reference) and whose `parent_intent_id` is the request's intent or one of its
  authenticated intervention intents;
- **contained**: it ended at or before both `as_of` and the attesting receipt;
- **unambiguous**: no other request names it.

Each request counts each accepted interval once; further attestations are
`repeated_attestations`. Every other reference is rejected by name:
`untrusted_reference`, `no_request_reference`, `unmatched_request_reference`,
`ledger_unavailable`, `open`, `cancelled`, `overlapping`, `invalid_interval`,
`unmatched`, `not_contained`, `ambiguous`, or `no_request` (a reference on an
outcome that reaches no request).

`confirmed` gives seconds, intervals and requests; `coverage` gives requests with
confirmed attention, eligible requests and `requests_unknown`. A request without
a confirmed interval has unknown attention, never zero. When the ledger was not
read (`not_provided` or `unavailable` with its reason) `confirmed.seconds` and
`project_scope` are null. An absent or unused timer is not an observed zero:
when the ledger holds no records (`no_timer_ledger`) or no valid stopped interval
ended by `as_of` (`no_valid_stopped_interval`), `status` is `not_observed`,
`confirmed.seconds` and `project_scope` are null and `project_scope_reason`
names why. `status` is `observed` only when a valid stopped interval exists, and
then an unattested request window measures zero. `project_scope` sums valid
stopped intervals that ended in the window and were confirmed for no request.
That time stays with its project code only. Under a project filter it sums only
intervals of the filtered project's linked code (`project_scope_filter`); a
filtered project with no linked code gives null `project_scope` with reason
`project_filter_not_linked`.

### Observed timing (not attention)

`observed` reports the request's receipt span (last minus first receipt at
`as_of`, total and median), closed waits and open waits, distinct native turns
and bound sessions named by the receipts. Model time is not joined here; use the
`execution_timing` scope. These describe the run, not human effort.

### Synthetic example

Request `intent-r` starts with a human-authenticated `go` command. The operator
then sends one authenticated command with intent `intent-r-fix` and
`intervention_category: correction`. The coordinator admits two child outcomes
with that intent, and a watcher observes it. A ten-minute timer interval is
stopped and later attested by a coordinator receipt carrying
`stopped_interval_id` and `parent_intent_id: intent-r` (abbreviated):

```json
{"interventions": {"numerator": 1, "denominator": 1, "by_category": {"correction": 1, "...": 0},
  "unknown_reason": 0, "commands": {"distinct": 5, "by_origin": {"coordinator": 2, "human-authenticated": 2, "watcher": 1}}},
 "attention": {"confirmed": {"seconds": 600, "intervals": 1, "requests": 1},
  "coverage": {"requests_with_confirmed_attention": 1, "eligible_requests": 1, "requests_unknown": 0}}}
```

Without the attesting receipt the correction is still counted and attention is
unknown; the interval appears only under `project_scope`.

### Preservation and gaps

- Read-only: the ledger, active timer, published `attention_days` rows, the
  economics report and workspace accounting are unchanged. No timer is started,
  no survey or rating is requested and no time saved is inferred.
- The fields stay in the restricted store and the consumer response. The public
  `outcomes` dataset and schemas are unchanged.
- No producer emits `intervention_category` or `stopped_interval_id` yet. Until
  a separate producer release, the categories count as unknown reasons, and
  attention is unknown for every request. Verify that release by ingestion and
  readback against the same generation and cutoff.
- `coordinator` attestations are trusted because the coordinator owns the
  request. A different owner needs its own trust decision before its references
  count.

## Cross-project enablement (2026-12-16, AT06)

The opt-in `feedback` scope adds `downstream_use` (version 1). It answers one
question: did a result produced in one project enable a verified result in
another project? Related folders, shared sessions, shared Projects and work at
the same time cannot answer it. A link exists only when the receiving work's own
receipt names the upstream result it used. The section uses the same bounds,
`as_of` cutoff, filters, generation and AT02 request population as the rest of
the feedback read, from the same memoized receipt pass. Its `eligible` and
`requests_digest` equal those of `request_lineage`. Without the scope the
consumer does not compute it, and the no-store response carries
`downstream_use: null`.

### Producer contract

The receiving outcome's producer emits the reference on any
`outcome-receipts-v1` receipt of the receiving outcome. These fields are defined
in [OUTCOME_ADAPTER.md](OUTCOME_ADAPTER.md#request-lineage-2026-12-16-at02):

| Field | Meaning |
| --- | --- |
| `upstream_outcome_id` | the producer's outcome that produced the result used |
| `upstream_result_version` | that outcome's `result_version` (else full commit) that was used |
| `use_id` | the identity of this use; `observed_use` and `benefit` receipts refer to it |

Each value is a bounded identifier. Ingestion drops any other value, so free
text, names and paths never reach the reader and never join anything. The
upstream outcome is looked up under the same producer.

### Rules

A **link identity** is (producer, upstream outcome, upstream version, receiving
request). Duplicate receipts and repeated imports of one use are one link;
`reference_receipts` counts the receipts. Receiving requests are the eligible
AT02 requests. The upstream result may come from any request visible at
`as_of`.

A link takes the first reason that applies, in this order:

| Order | Reason | State |
| --- | --- | --- |
| 1 | `self_link`: the upstream outcome belongs to the receiving request | rejected |
| 2 | `downstream_failed`: the receiving request's delivery state is failed | rejected |
| 3 | `declared_not_used`: on the reference receipts, every use identity's latest `observed_use` is `not-used` | rejected |
| 4 | `unsupported_attribution`: the receiving request does not map to exactly one exact or correlated project | rejected |
| 5 | `unresolved_upstream`: no visible outcome has the upstream id | possible |
| 6 | `unsupported_attribution`: the upstream outcome does not map to exactly one exact or correlated project | rejected |
| 7 | `same_project`: both endpoints map to one project | rejected |
| 8 | `missing_upstream_version`: no version is named | possible |
| 9 | `upstream_failed`: the named version was produced only with a failed status | rejected |
| 10 | `upstream_version_not_produced`: the named version is not produced at `as_of` | possible |
| 11 | `reversed_order`: the version was produced after the first use or after the receiving delivery | rejected |
| 12 | `stale_version`: a newer version of the upstream outcome was produced before the use | rejected |
| 13 | `missing_use_id`: no reference carries a use identity | possible |
| 14 | `use_unknown`: on the reference receipts, every use identity's latest `observed_use` is `unknown` | possible |
| 15 | `receiving_not_verified`: the receiving request is not delivered (verified or repaired) at `as_of` | possible |
| 16 | `cyclic_link`: the claim lies on a cycle of request-level claims | rejected |

A link with none of these reasons is **verified**. Projects come from the
restricted as_of mapping (`economics.outcome_fields`, its `performance`
attribution). Delivery comes from the AT05 per-outcome projection; a request
takes its strongest outcome state. The cycle check runs over every
request-level claim visible at `as_of` that is not already rejected, whatever
the read's window or filters; those only choose which links are reported and
counted. So a cycle whose other claim lies outside the window or filter is
still rejected. Every claim on a cycle is rejected; no direction is chosen. The
check only rejects claims. No chain of links is followed to infer value.
`transitive_value_inferred` is always `false`.

**Enablement** keeps three counts apart. `direct` counts verified links.
`attested_benefit` counts the verified links whose use identity carries an
explicit `benefit: stated` on a `human-authenticated` receipt of the receiving
request: the latest value per `feedback_id` (else event), as in AT05. `possible`
counts links that cannot be verified yet; they are never enablement. `benefit`
gives verified links by `attested`, `not_stated`, `conflicting`,
`unauthenticated` and `unknown`. It also gives `on_unverified_links` and
`without_use_link`: benefit statements on eligible requests that carry a use
identity no reference names. A request's own AT05 benefit is never
cross-project benefit.

Only `observed_use` on a reference receipt qualifies the link, and there it
belongs to the link alone: AT05 never counts it as use of the receiving
request's own result. Elsewhere, `observed_use` is the AT05 fact that the
request's own result was used, so it never forms, rejects or confirms a link.

**Totals** are independent counts: `links`, `upstream_results` (distinct
producer, outcome and version), `upstream_outcomes`, `receiving_results`
(distinct receiving requests), `upstream_projects`, `receiving_projects`,
`link_identities`, `reference_receipts`, `possible_links`, `rejected_links` and
`attested_benefit`. `links_by_state` sums to `link_identities`.
`possible_by_reason` and `rejected_by_reason` list every reason, including
zeros.

Null means not observed. Until some eligible producer has emitted
`upstream_outcome_id` on a receipt visible at `as_of` (in any window or
project), the link, enablement and benefit counts are `null`, never `0`, and a
`reference_fields_not_emitted` gap names each such producer.
`reference_receipts` and `benefit.without_use_link` stay counts. Once a producer
has emitted the field, a window without references is an observed zero.

### Acquisition and reconciliation

When verified links exist, `acquisition` applies the established private
`phase_usage_union` at the cutoff, with only the receipts timed at or before
`as_of` and the session owners they bind, to four sets: the upstream outcomes, the
receiving request outcomes, both together (`endpoints`), and each project
(`by_project`). Each endpoint outcome follows its own resolved project. A whole
session counts only when every owner is selected. Explicit turn portions are
unioned. So a result reused by several links, a duplicate reference or a
repeated import is acquired once and never charged to a receiving project.
Dollars appear only for selected whole sessions; split portions are tokens only.
Unpriced and unobserved amounts stay visible.

`reconciliation` closes the endpoint usage against the same read's lifetime
accounting total:

```text
portfolio_tokens = attributed_by_project + shared_across_projects
                 + unclaimed_in_endpoint_sessions + outside_endpoint_sessions
```

`shared_across_projects` is endpoint usage that no single project's union
claims, such as a session that two upstream projects share.
`unclaimed_in_endpoint_sessions` is the rest of the observed sessions bound to
an endpoint by receipts visible at `as_of`. A receipt timed after the cutoff
never changes that read's acquisition or reconciliation. A negative part is reported as `not_reconciled`, never clipped.
When the accounting total is absent (a direct reader call), the status is
`unavailable` with reason `portfolio_total_not_supplied`.

`spans` gives the upstream and receiving elapsed intervals, with union and sum
reported separately. An upstream interval runs from the outcome's first receipt
to the version's production; a receiving interval runs from the request anchor
to its first delivery. These are machine intervals, never human time.

### Coverage

`coverage.gaps` names each missing field with the producer that owns it:

| Reason | Field the owner must emit |
| --- | --- |
| `reference_without_upstream_outcome` | `upstream_outcome_id` |
| `reference_without_version` | `upstream_result_version` |
| `reference_without_use_id` | `use_id` |
| `reference_without_request` | `parent_intent_id` |
| `reference_fields_not_emitted` | `upstream_outcome_id` (count: the producer's eligible requests, whose links are null) |

`producer_support` lists each eligible producer with `observed` (it has
emitted `upstream_outcome_id` on some receipt visible at `as_of`) or
`not_emitted`, its reference receipts in the read and `fields_needed` (the
reference fields it has never emitted).
`references_after_cutoff` counts the reference receipts timed after `as_of`,
across the ledger; they are never joined. Detail rows carry the minimum private
evidence that lets the receiving owner check a link: request and outcome ids,
upstream outcome and version, up to five use identities, state, reason,
benefit, times, delivery basis, and both projects with their attribution.

### Synthetic example

A research outcome in one project produces `rv1` with 30 exact turn tokens in a
session. An implementation in a second project (an 80-token whole session)
references `rv1` twice under `use-impl`, is delivered and receives an
authenticated stated benefit. A third project reuses the research session for 20
exact tokens and references `rv1` under `use-second` (abbreviated):

```json
{"totals": {"links": 2, "upstream_results": 1, "receiving_results": 2, "link_identities": 2, "reference_receipts": 3},
 "enablement": {"direct": 2, "attested_benefit": 1, "possible": 0},
 "acquisition": {"upstream": {"tokens": 30}, "receiving": {"tokens": 100}, "endpoints": {"tokens": 130},
  "reconciliation": {"status": "reconciled", "portfolio_tokens": 180, "attributed_by_project": 130,
   "shared_across_projects": 0, "unclaimed_in_endpoint_sessions": 50, "outside_endpoint_sessions": 0}}}
```

The research cost stays 30 whether one or two projects use it. Removing the
reference receipts leaves the links unobserved (`null`, with a
`reference_fields_not_emitted` gap) and `benefit.without_use_link: 1`. The
implementation's own AT05 benefit is unchanged.

### Independent recomputation

From the restricted store at the same `as_of`, select the receipts that carry a
valid `upstream_outcome_id`, group them by link identity and apply the rules in
the order above. Then compare `links_by_state`, the totals and the detail rows.
For acquisition, call `outcome_quality.phase_usage_union` with the verified
endpoint outcome ids, `finished_at` equal to `as_of`, and the receipts and
session owners cut at `as_of`. Compare `portfolio_tokens`
with `accounting.totals.lifetime.tokens` from the same read.

### Preservation, gaps and rollback

- Read-only: collection, the receipt adapter, request lineage, AT05 result
  evidence, accounting, economics and the default consumer read are unchanged.
  No test writes live data, nothing is pruned and no watch or review is started.
- The fields stay in the restricted store and the consumer response. Public
  datasets carry no link, use identity or upstream key. The two metric catalog
  rows are `machine-only`.
- No producer emits `upstream_outcome_id`, `upstream_result_version` or `use_id`
  yet. Until a separate producer release, every request shows
  `producer_support: not_emitted` and null links. That is a coverage gap, not
  evidence of no use. Verify that release by ingestion and readback against the
  same generation and cutoff.
- The upstream must share the receiving producer's outcome namespace. A
  cross-producer reference stays `unresolved_upstream` until the contract names
  the upstream producer.
- Rollback: revert the AT06 commit. It adds a reader, two catalog rows and this
  section. It stores nothing, so no data needs repair.

## Matched-period comparison (2026-12-16, AT07)

The opt-in `feedback` scope accepts `comparison` and adds `matched_comparison`
(version 1). It compares the requests on each side of one verified change. The
comparison describes differences and never claims a cause or a saving
(`claims: {"causal": false, "savings": false}`). It reuses the same as_of
cutoff, time zone, filters, generation, memoized receipt pass and AT02 request
anchor as the rest of the feedback read. The feedback `start` and `end` bound the
other sections. The comparison windows come only from `change_at`. Without
`comparison`, the section is `{"status": "not_requested"}`. A bad comparison
returns `{"status": "error", "error": ...}` and fails no other section. The
no-store response carries `matched_comparison: null`.

```json
{"feedback": {"version": 1, "timezone": "America/Chicago",
  "comparison": {"version": 1, "change_at": "2026-11-06T21:00:00Z", "changed_dimension": "workflow_definition",
                 "before": "def-old", "after": "def-new", "dates": 28, "horizon_hours": 72}}}
```

`changed_dimension` is one of `workflow_definition`, `source_version`,
`requested_model`, `requested_effort`, `client` or `provider`. The two values
must differ and be bounded identifiers. `dates` (1–91, default 28) and
`horizon_hours` (1–672, default 72) are optional.

### Windows, horizon and exclusions

The change day is the local date of `change_at`. The before side is the `dates`
complete local dates before the change day. The after side is the same number
starting the day after. The transition day belongs to neither side, and
`transition_day.requests_excluded` counts its requests. Windows use local
midnights, so a DST date keeps its true 23 or 25 hours in `exposure.hours`.

Each request counts only facts timed at or before its anchor plus the horizon.
That covers delivery, verdicts, corrections, use, links, interventions and
receipts, and the request's classification: the changed dimension, workload
class, workflow definition, source version and every held-constant value. So a
later receipt carrying a new version never moves a request into
`mixed_versions` or another stratum. An outcome first seen after the horizon is
not part of the request: it never decides delivery or any other fact, so a
retry that starts after the horizon cannot deliver the request.

Delivery is judged at the horizon over the request's own outcomes, from only
the link, attempt and boundary receipts timed by it (rules version 3, AT12;
version 2 was AT11). An outcome is `verified`, `failed` or `stopped` when that
evidence is terminal by the horizon. When it shows only an absence
(`missing_link`, `missing_boundary` or no delivery receipt at all), the outcome
is `not_by_horizon` if the read holds a terminal delivery report for it as of
`as_of`, and otherwise `unknown` with that reason. A terminal delivery report is
one of the outcome's own delivery sources judged on its own: a task group that
names this outcome and no other, and that had a start, an end and a terminal
state (verified, failed or stopped) without a disagreement; or the outcome's
exact OA Run proof. A task group naming two outcomes is a report for neither,
because AT05 cannot tell which outcome it delivered. A report counts whatever
other task groups or attempts exist, in whatever order they arrive, and stays a
report when its own group later gains a conflicting report or names another
outcome. A disagreement or a second outcome in a group before it ever completed
cleanly establishes no report from that group. A defect timed by the horizon
(`conflicting_link`, `ambiguous_attempts` or `invalid_boundary`) stays `unknown`
with its reason, whatever arrives later. The request takes its strongest
outcome state: `verified`, `failed`, `stopped`, `not_by_horizon`, then
`unknown`.

This is the one-way rule Jo chose on December 16, 2026. It covers the delivery
evidence of the request's own outcomes: their link, attempt, boundary and
terminal-report receipts. The only change such a receipt timed after the
horizon can make is `unknown` to `not_by_horizon`, when it completes a terminal
report for one of those outcomes, and it never moves back. No such receipt
makes a request `unknown` or changes its unknown reason. Which outcomes a
request has comes from AT02 lineage as of `as_of`, not from the horizon. So a
later receipt that moves an outcome to another request, such as a contradictory
start naming another intent, changes which outcomes the request has, and with
them its delivery: an unpinned read can then read a request `unknown` that an
earlier read showed `verified`. On December 17, 2026 Jo chose to keep this
(option A in the M8 follow-ups): membership stays AT02 lineage as of `as_of` and
is not frozen at the horizon. The case has not been observed in real data, and
AT02's request read counts such an outcome under `outcomes_without_request` as
`contradictory_request`, so it is visible if it starts. Pinned reads stay
reproducible.
A slow delivery still counts against its side, so a slowdown shows as fewer
verified results by the horizon. Outside the comparison, the AT05 projection
keeps judging delivery as of `as_of`, so two task links still read
`conflicting_delivery_link` there.

An eligible request in a window is excluded by the first reason that
applies:

| Reason | Meaning |
| --- | --- |
| `project_filter`, `project_filter_ambiguous`, `workflow_filter` | the read's filters, as in AT02 |
| `partial_current_day` | anchored on the local date that contains `as_of` |
| `follow_up_unobserved` | anchor + horizon is after `as_of` |
| `no_outcome_by_horizon` | none of the request's outcomes kept by the read's filters was first seen by anchor + horizon (rules version 4, AT16); the request is never classified, judged for delivery or counted in coverage |
| `changed_dimension_unknown` | the request declares no value for the changed dimension |
| `mixed_versions` | more than one value, or the other side's value |
| `other_version` | a value that is neither declared value |

`counts.<side>.population` equals `raw + excluded`. An incomplete window
(`window_incomplete:<side>`), unobserved follow-up, a stale generation or partial
receipt-root coverage makes `maturity: provisional`. Each comes with a dated
next observation where one exists.

### Matching and standardization

The held dimensions are `project` (OA Project), `workflow_family`,
`originating_system`, `provider`, `client`, `workload_class` (the producer
`outcome_kind`), `requested_model`, `requested_effort` and
`workflow_definition`, minus the changed one. A dimension is held constant when
some eligible request on either side declares a single value for it. Otherwise
it is listed in `matching.unsupported` as `no_evidence`. A request that is
unknown or multiple in a held dimension is unmatched (`<dimension>_unknown`,
`<dimension>_multiple`). A stratum with requests on only one side is
`no_counterpart`. `raw` keeps every eligible request, so a composition change
stays visible in `composition.by_dimension` and `composition.distance`, which
is half the summed share differences of the matched strata.

Each matched stratum's weight is its share of both sides' matched requests.
`standardized` is the direct standardization over the strata whose denominator
is positive on both sides, with renormalized weights. Its interval is a normal
approximation with z = 1.96: binary p(1−p)/n, or the Agresti–Coull
p̃(1−p̃)/(n+z²) with p̃ = (x+z²/2)/(n+z²) where p(1−p) is 0, and counts s²/n.
It is approximate and never a significance test. `established` requires a
comparable claim, an interval that excludes zero, at least two requests per
side in every stratum used and no count stratum with zero variance. Otherwise
`established_withheld` names `stratum_below_two` or `degenerate_variance`, and
`standardized` counts `strata_below_two` and `strata_degenerate`.

Each `strata` row carries `metrics` (per metric and side, its `numerator` and
`denominator`, plus `sum_squares` for `manual_touches`) and `tokens` (per side,
the stratum's pool `tokens`, `verified_results`, `tokens_per_verified_result`
and `status`). Each detail row carries its `stratum` key. So the weights,
standardized values and intervals recompute from the response alone.

### Status

| Status | When |
| --- | --- |
| `insufficient` | `change_after_cutoff`, `window_without_complete_dates:<side>`, `change_not_observed:<side>` or `no_matched_strata` |
| `descriptive` | fewer than 10 matched requests on a side (`matched_below_minimum:<side>`) |
| `comparable` | otherwise |

`next_observation` names the first blocker, or else what would mature the
comparison: an observation time, a count still needed or a missing declaration.

### Metrics

Every metric shows `raw`, `matched` and `standardized`, each with numerator,
denominator and value. Rates are in percentage points; `manual_touches` is a
per-request mean.

| Metric | Numerator / denominator | Claim gate |
| --- | --- | --- |
| `verified_results` | delivered (verified or repaired) by the horizon / eligible | delivery |
| `verified_given_evidence` | verified / requests with delivery evidence by the horizon | delivery |
| `rework` | repair outcome, authenticated correction or needs-changes / eligible | origin and review change only |
| `repairs` | requests with a `repair_of` outcome / eligible | none |
| `corrections` | authenticated corrections / requests with `actor_origin` | origin |
| `needs_changes`, `accepted` | authenticated verdicts / reviewed requests | review |
| `manual_touches` | AT04 interventions / requests with `actor_origin` | origin |
| `known_use` | explicit observed use / eligible | use |
| `downstream_use` | upstream of a verified AT06 link used by the horizon / eligible | producer link support |
| `*_coverage` | delivery, origin, review, use and attention evidence / eligible | never a claim |

A claim is `withheld` in four cases: the comparison is insufficient, a side has
no denominator, a gated evidence source is absent on both sides
(`no_evidence:<gate>`), or a gated coverage changes by more than 10 percentage
points (`coverage_changed:<gate>`). So better coverage is never reported as
improvement. Delivery after the horizon is `not_by_horizon`, never a verified
result. Under the one-way rule, a terminal report that arrives after the
horizon can only move a request from `unknown` to `not_by_horizon`. That raises
its side's delivery coverage and the denominator of `verified_given_evidence`,
so the delivery gate is re-evaluated, but it never changes the
`verified_results` numerator.

`elapsed` reports `time_to_result` (anchor to first delivery) and `span`
(anchor to the last receipt or owner timing). Both use the horizon cut, give
n, p25, median, p75, p90 and max, and report the median difference. These are
machine times. Attention is reported only as `attention_coverage` (AT04
confirmed attention at `as_of`) and is never turned into time saved.

### Token efficiency

`tokens` applies the established private `phase_usage_union` per side to every
outcome of the side's requests first seen by each request's horizon. That
includes retried and failed attempts, delegated children and repairs. Receipts
and session owners are cut at `as_of`, so a pinned read never changes when later
receipts arrive. Each request covers only its anchor to anchor plus the
horizon: its outcomes keep only receipts timed by then, and a whole session
counts only inside its owners' spans. A shared session or turn counts once, and
later follow-up never joins a side's tokens.

`tokens_per_verified_result` is the union divided by the verified results of the
same requests. It is null unless the union is exact and at least one result is
verified; the reason is then `no_verified_results`, `usage_unavailable` or
`partial_usage`. `tokens_per_request` is reported beside it, so a cheaper
request cannot hide fewer verified results. Each side also shows
whole-session token classes, `tokens_without_classes`, unpriced and dollar-less
tokens, and coverage. `matched.standardized` standardizes tokens per verified
result by stratum with the rates' weights, over the strata whose pools are exact
with a verified result on both sides. When `composition.changed` is true, the
crude `delta_tokens_per_verified_result` and `delta_tokens_per_request` are
`null` with `delta_withheld_reason: composition_changed`, so a workload-mix
change never shows as a token win. The token claim is `descriptive` or
`withheld`, never a saving.

### Pinned reproduction

`pinned` records `as_of`, the generation, every definition version, the rules,
source versions and population and matched digests. `comparison_key` hashes the
request identity, definitions, metric versions and windows. The same request at
the same `as_of` reads the same populations and values after later receipts and
runs. Only `pinned.generation` and `coverage.sources`, which describe the read,
differ. A receipt timed before `as_of` but ingested later (a backfill) changes
the population digests. A rule change raises a definition version, so an earlier
`comparison_key` reads as a different comparison and is never silently
re-judged: rules version 2 (AT11) replaced version 1, which took unknown
delivery states as of `as_of`, and rules version 3 (AT12) replaced version 2,
whose `not_by_horizon` used the AT05 projection as of `as_of` and counted
outcomes first seen after the horizon. With version 3, `metric_versions` read
`feedback_matched_comparison: 2` (its delivery values follow the new rule) and
`feedback_matched_token_efficiency: 1`, and `comparison_key` also hashes those
metric versions. Rules version 4 (AT16, December 17, 2026) replaced version 3,
under which a filtered read failed outright when a request kept no outcome first
seen by its horizon; version 4 excludes that request as `no_outcome_by_horizon`
and every other request reads as before. With version 4, `metric_versions` reads
`feedback_matched_comparison: 3` and `feedback_matched_token_efficiency: 1`. The request shape (`version: 1`) is unchanged. A pinned read
never changes after receipts timed after its `as_of`. An unpinned read taken
later says the same about each request, except the one-way change above and a
change of request membership: a later receipt that moves an outcome into or out
of the request under AT02 lineage changes what the read says about it.

### Synthetic example

Before the change, there are 2 research requests (all delivered) and 8
implementation requests (half delivered). After it, there are 8 research
requests and 2 implementation requests at the same per-class rates:

```json
{"status": "comparable", "strata": [{"key": {"workflow_family": "research"}, "weight": 0.5},
                                    {"key": {"workflow_family": "implementation"}, "weight": 0.5}],
 "metrics": {"verified_results": {"matched": {"before": {"numerator": 6, "denominator": 10}, "after": {"numerator": 9, "denominator": 10}, "delta_pp": 30.0},
                                  "standardized": {"before": 0.75, "after": 0.75, "delta_pp": 0.0}, "direction": "equal", "established": false}},
 "composition": {"changed": true}, "claims": {"causal": false, "savings": false}}
```

The crude 30-point rise is a workload-mix change, and the matched comparison
shows no difference.

### Independent recomputation

Use the restricted store at the same `as_of`. Select the AT02 requests anchored
in each window and apply the exclusions above. Group the requests by the
held-constant values. For each metric, count the numerator and denominator per
side and stratum from receipts timed by anchor plus horizon. Then compare them
with `matched`, the stratum weights and `standardized`. For tokens, call
`outcome_quality.phase_usage_union` with every outcome id of a side's requests
first seen by their horizons, `started_at` at the side start, `finished_at` at
the side's last horizon, receipts cut at `as_of` and at each request's horizon,
and `bounds` set to each outcome's request anchor and horizon. The test suite
does this from its fixtures for counts, medians, percentage points and token
deltas, and rebuilds the standardized values, intervals and token efficiency
from the returned strata rows alone.

### Preservation, gaps and rollback

- Read-only and opt-in: collection, the receipt adapter, AT02–AT06, pricing,
  experiments, execution timing (UTC), the established performance projection
  and the default consumer read are unchanged. No timer, watch, review or
  replay is started, and no human time is inferred.
- The section stays in the restricted consumer response. Public datasets carry
  none of it. The two metric catalog rows are `machine-only`.
- Requested model and effort come from root `outcome.started` receipts. Observed
  model and execution environment are not matched because they need transcript
  reads. Explicit turn portions are tokens without classes.
- Rollback: revert the AT07 commit. It adds a reader, two catalog rows and this
  section. It stores nothing, so no data needs repair.
- AT12 rollback: revert the AT12 commit forward on current main. Rules return to
  version 2 and `feedback_matched_comparison` to version 1, so keys taken under
  version 3 read as a different comparison again. Nothing is stored, so no data
  needs repair; the next collection regenerates the catalog row.

## Retired manual-input measures (2026-12-17, AT15)

Recorded attention, human acceptance, benefit, human-authenticated commands and
operator investment classes can come only from the operator's own input: a
timer started and stopped by hand, a review, a statement, a Telegram command or
a classification. Since 2026-12-17 the restricted reads no longer present them
as measured. Each such field keeps its key, reads `null` and is listed once under
`retired` with reason `retired_manual_input`, the date and its replacement. The
full inventory and the field shape are in
[OUTCOME_ADAPTER.md](OUTCOME_ADAPTER.md#retired-manual-input-measures-2026-12-17-at15).
How much of the work needed the operator is read from AT14's `interaction`
section ([SIGNALS.md](SIGNALS.md#interaction-read-at14)), as counts of turns,
stops and questions, never minutes.

### Weekly account, revision 2

`economics.weekly_account` keeps `contract` `weekly-attention-account-v1` and
adds `revision: 2`. Projects are no longer grouped by `investment_class`. The
account keeps every key OA's weekly panel reads:

- `total_tokens`: the same project rows revision 1 summed by class
- `performance.total`: verified, incomplete, failed and repaired outcomes with
  their gaps
- `rework.repairs`: recorded repair outcomes
- `interventions.by_origin`: operator commands by sender
- `interaction`, `next_adjustment`, `other_adjustments` and `unavailable`

The `retired` list names fields that read `null`. It includes `classes`,
`investment`, `performance.goal`, `performance.maintenance`,
`rework.needs_changes`, `rework.avoidable`, `effort.recorded_attention_seconds`,
`interventions.authenticated_human_intents` and `corrections`.
The `delivery` object keeps four retired keys with null values.
`goal_delivered`, `goal_human_accepted`, `maintenance_delivered` and
`maintenance_human_accepted` each have their own retirement entry.
`effort.status` is `retired`. `qualification` and the `rework`, `effort` and
`interventions` bases point to the interaction section. The adjustments are
`delivery-evidence` then `pricing-coverage`. `classify-projects`,
`rebalance-maintenance` and `producer-actor-origin` are dropped: each needed a
classification or an authenticated sender.

### Page and catalogue

The page no longer shows the Recorded attention section, its nav link or the
recorded-attention card under Delivery outcomes. The page payload and the
public `attention_days` dataset keep their fields and closed rows. The timer
tool, the context/cash ledger and every stored receipt are kept.
The catalogue keeps every row. A retired metric's derivation version rises, and
its caveats state the retirement, date, reason and replacement. The attention
and scenario rows the page no longer renders are `machine-only`.
`weekly_attention_account`, `economics_investment_results`,
`economics_period_change`, `feedback_result_stages`,
`feedback_cross_project_links` and `feedback_matched_comparison` are restated at
raised versions. `successor_effort_and_repairs`, `economics_effort_results`,
`economics_project_context`, `feature_attempt_history` and
`effort_experiment_comparison` also have raised versions for the retired fields
in their restricted reads.

### Preservation, gaps and rollback

- Public datasets, `outcomes.jsonl` included, keep their bytes for the same
  store. Only `metrics.jsonl` changes, in derivation, caveats and surface. The
  local economics report archive keeps its closed-day files, which still show
  attention and acceptance as they were computed.
- `actual_cash` is kept: it is a recorded spending fact, not one of the retired
  sources.
- Run details keep the `verdict` key and return null. OA's existing run line
  displays this as “not reviewed.”
- Economics result blocks point to the by-sender commands in workspace
  accounting and the weekly account. The public payload keeps its existing
  results fields.
- With corrections, manual touches and rework retired, the matched comparison's
  origin gate guards no remaining metric, so `measurement/origin_coverage_changed`
  cannot fire.
- Rollback: revert the AT15 commit forward on current main. Nothing is stored
  or migrated; the next collection regenerates the catalogue rows.
