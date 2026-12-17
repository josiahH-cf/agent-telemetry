# Source capability map and turn signals

This document is the source-by-source capability map behind the usage and
signal metrics. For each question it names where the value comes from, its unit
and scope, and whether it is **observed** (a field the provider wrote),
**derived** (computed here from observed fields, with the rule stated) or
**unavailable** (no supported source). Metric definitions stay in
`metric_catalog.py`; this map explains what the sources can and cannot support.
Measured coverage for one installation is restricted evidence and never belongs
in this public file.

## Sources

| Source | Client(s) that write it | Read by |
|---|---|---|
| Claude Code transcripts (`<root>/<project>/<session>.jsonl`, `subagents/*.jsonl`) | Claude Code CLI, the SDK/print mode, the Claude desktop app's Code tab | `usage.scan_claude_file` (tokens), `signals.apply_claude` (turns) |
| Codex rollouts (`<root>/YYYY/MM/DD/rollout-*.jsonl`) | Codex CLI, `codex exec`, Codex desktop, app-server clients | `usage.scan_codex_file` (tokens), `signals.apply_codex` (turns) |
| Obsidian Agent outcome receipts | Obsidian Agent runtime | `outcomes.py` (see `OUTCOME_ADAPTER.md`) |
| Claude `/usage` capture | installed Claude CLI | `claude_usage_capture.py` |
| Codex rate-limit snapshots | `token_count.rate_limits` in rollouts | `usage.sanitize_rate_limits` |

Chat-only products (for example claude.ai or ChatGPT conversations) write no
local transcript; their usage is **unavailable** here.

## Map

| Question | Claude Code | Codex | Unit / scope |
|---|---|---|---|
| Who initiated a turn | observed `turnOrigin` (`human`, `sdk`, `scheduled`, `task_notification`, `auto_continuation`) on recent client versions; else observed `origin.kind` (`human`, `task-notification`); else `promptSource` `typed`/`queued` (human) or `system`; derived from `entrypoint` otherwise (`sdk-cli` → sdk, interactive client → `interactive_unattributed`). `promptSource: sdk` is how the desktop app delivers typed prompts, so it never decides origin | derived: subagent thread or `turn_attribution.parent_turn_id` → subagent; `codex_exec` → automated; Obsidian Agent originator → `oa_managed`; then observed `task_started.turn_attribution.turn_trigger` (see below); with no trigger, interactive originator + `user_message` → human, without → continuation | one row per initiated turn |
| Turn vs model call vs tool call | a turn starts at a non-tool-result user record; model call = distinct `message.id`; tool call = distinct `tool_use` id | a turn is `task_started.turn_id`; model call = distinct `token_usage_record.response_id` (counter changes only for older rollouts); tool call = distinct call id | turns, calls |
| Subagent fan-out | observed `isSidechain` / `agentId`, separate subagent files | observed subagent `source`, `parent_thread_id`, `turn_attribution` | turns, links |
| Client and platform | observed `entrypoint`, `version`, `clientPlatform` (`desktop_app`, `ios`) | observed `originator`, `source`, `cli_version` | per turn / transcript |
| Start and end times | observed record timestamps; turn duration derived (last model response − prompt) | observed `started_at`, `completed_at`, `duration_ms`, `time_to_first_token_ms` | UTC, milliseconds |
| Session span vs active time | span derived from first/last record; active model time **unavailable** per call (the client `cost-state` totals are not collected) | span derived; per-turn `duration_ms` observed; idle between turns derived | session span ≠ active time ≠ human time |
| Human attention | **unavailable** from transcripts; only the explicit timer (`tools/attention.py`) records it | same | hours |
| Model and switches | observed `message.model`, `requestedModel`; switches derived along the main chain | observed `turn_context.model`; switches derived | model id, count |
| Effort / settings | observed `effort`, `perTurnEffort`, `permissionMode` | observed `effort`, `approval_policy`, `sandbox_policy` (only effort is kept) | enumerations |
| Token classes | observed input, 5m/1h cache writes, cache reads, output (disjoint) | observed input with cached and cache-write subsets, output with reasoning subset | tokens |
| Retries and errors | observed API-error assistant records; a retried call that produced a response counts as a call | observed `turn_aborted.reason`; counter vs per-response disagreements are reconciled in the usage adapter | counts |
| Resume, fork, mirror | resumed/forked transcripts replay original `message.id`s and prompt `uuid`s: usage and turns dedupe on them; `fork-context-ref` / `derived-from` give lineage | resume appends to the same rollout; forks carry `forked_from_id` and start a new counter (no copied usage) | links |
| Compactions | observed `compact_boundary` with trigger (auto/manual) and pre/post token estimates | observed `compacted` windows; trigger unavailable | count |
| Outcome links | observed `pr-link` count; receipts for managed runs | managed runs via receipts | count |

### Turn trigger, stops and questions (parser version 4)

Codex writes who started a turn as `task_started.turn_attribution.turn_trigger`.
The value is kept on the turn as `client_trigger` and decides origin only after
the subagent, Obsidian Agent originator and `codex_exec` rules, with
`origin_source` `turn_trigger`:

| Trigger | Origin |
|---|---|
| `composer`, `remote_ios`, `queue` | human |
| `user` from the terminal client (`codex_cli_rs`) | human (`other` from any other client) |
| `automation_heartbeat_scheduled` | scheduled |
| `resume_interrupted_task` | continuation |
| `app_tool_send_message`, `app_tool_create_thread` | automated |
| any other value | other |
| missing | the earlier `user_message` rule |

A Claude record whose content is exactly `[Request interrupted by user]` or
`[Request interrupted by user for tool use]` (a plain string or a single text
block, compared for equality only), or that carries `interruptedByCancel: true`,
marks the open turn on its chain stopped (`aborted` 1, `abort_reason`
`interrupted`) and opens no turn. Codex stops come from `turn_aborted`.

`agent_questions` counts tool calls named `AskUserQuestion`, `ExitPlanMode`,
`request_user_input` or `request_user_input_async` (`signals.QUESTION_TOOLS`) per
turn. Only the tool name is read; tool input is never read or kept.

Raising `PARSER_VERSION` to 4 adds the two columns in place and re-reads every
file still on disk through the normal backlog. A file already deleted keeps its
version 3 rows: a Codex interactive-client turn that the old
`originator_no_user_message` rule decided reads `unknown` with
`origin_source` `parsed_before_turn_trigger`, and coverage reports turns by the
parser version of their file. A Claude stop record from such a file stays its own
unattributed turn.

## Interaction read (AT14)

The opt-in restricted consumer scope
`python3 consumer.py --json --scope '{"interaction": {"weeks": 4}}'` returns, per
project as AT13 files it (unfiled sessions in their own row) and per UTC ISO week
(`weeks` closed weeks, 0–26, default 4, plus the current week marked `partial`):

- `turns_started`: root turns with origin human, by `vendor:trigger`;
- `turns_stopped`: interrupted root turns in an interactive client (`by_person`),
  unless OA's own worker ran the turn (origin `oa_managed`), whatever started it;
  the turn's own client and origin decide, never which receipts name its session.
  Other abort reasons, subagent and sidechain turns, OA-run turns and
  non-interactive clients are counted apart by reason;
- `agent_questions`: client question tools by vendor and Obsidian Agent
  `question.opened` receipts;
- `oa_runs`: outcomes with a recorded request (AT02 lineage) verified delivered in
  the week (AT05), split `with_jo` (a question, or a human turn in a bound
  session, between the run's first receipt and its verified delivery, so a closed
  week never changes later) and `without_jo`, which needs every bound session
  read in full by parser 4 and no turn of unknown origin in that interval. A
  file is read in full only by the collector's own backlog test: it is not a
  signal candidate (it has a signal row, the current parser read it, and its
  size and mtime equal the usage scan's), its status is ok and its cursor reached
  its size; a file the provider deleted only when the cursor reached the size the
  usage scan last recorded. A grown file waiting in the backlog is not.
  Otherwise the run is `unknown` with its reason (`session_turns_unobserved`,
  `session_not_read_in_full` or `turn_origin_unknown`). Outcomes without a
  request are counted apart by declared workflow kind.

Unknown is never zero. A count reads `null` whenever any of its turns could not
carry its signal, with their number beside it: `turns_started.total` beside
`turns_unknown_origin` (root turns whose origin reads unknown, including Codex
turns restated as `parsed_before_turn_trigger`), `turns_stopped.by_person`
beside `turns_without_stop_signal` (Claude turns read before parser 4), and
`agent_questions.client_tools.total` beside `turns_without_question_signal`
(turns read before parser 4). A breakdown lists only the turns observed.

Beside them: tokens, API-equivalent cost, verified deliveries, commits (null
without a code root), attempts, failed attempts, failed checks and repairs, with
coverage per source. A missing source is `null` and named in `coverage.unknown`,
never zero. The read makes one pass over deduplicated turns and one keyed pass
over receipts, and reports its time and rows scanned under `cost`;
`turn_rows_scanned` is every stored turn row, which the deduplicating window
function visits whatever the window. An invalid
request returns `{"status": "error", "error": ...}` naming the argument. The
weekly account carries the same counts for its closed days under
`weekly_account.interaction`. Counts are not attention, minutes, value or a
productivity score.

## Storage and privacy

`signals.py` writes three restricted tables in the canonical store:
`signal_files` (byte cursor and bounded open-turn state), `signal_turns` and
`signal_sessions`. A fourth restricted table, `signal_timing_turns`, retains
explicit Codex start and terminal boundaries. Values are enumerations,
identifiers, counts and timestamps only. Prompt, response, tool input/output,
reasoning and file content are parsed transiently and never stored. Raw signal
rows stay outside public data and portfolio exports. The tables are created
idempotently without changing the store's schema
version, so an earlier collector can still open the store.

Each collection advances signal cursors for files the usage scan already knows,
newest first, within `observatory.signals.budget_seconds` (default 45). A backlog
continues on the next collection and is reported in the `signals_last_run` meta
row. `observatory.signals.enabled: false` turns the pass off. Readers keep one
row per `(vendor, turn_key)` (`signals.DEDUP_TURNS`) so mirrored and resumed
copies count once. `python3 signals.py --census` prints restricted coverage
counts; `--collect --budget-seconds N` advances cursors once under the lock.

## Reading the signals

`signals.baseline_view` is the one reader for the `signal_*` catalog rows. It
returns counts and distributions only (n, mean, median, p90, p99, max), never a
session, turn or file identifier:

- initiated turns by vendor and origin class, the deciding field, client
  platform, and human-started turns by local hour and weekday;
- model and tool calls per turn, and turn duration with its source, by vendor
  and origin class;
- per session: initiated turns, span, summed turn time and their ratio,
  separately for interactive (at least one human-started turn), unattended and
  unattributed sessions;
- in interactive sessions, each origin class's share of model calls (the
  automated fan-out around a person's prompts);
- compactions, model switches and lineage per vendor;
- coverage: observed versus derived origins, signal file states and the last run.

The window is `days` (default 30, or `"all"`) ending now; hours and weekdays use
`timezone` (an IANA name, default `UTC`). Read it with
`python3 consumer.py --json --scope '{"signals": {"days": 30, "timezone": "America/Chicago"}}'`
or `python3 signals.py --baseline --days all --timezone America/Chicago`.
A turn count is not attention, and a session span is not active time.

The doctor's `observatory_store` check carries the signal pass as
`_signals_<detail>`: it warns when the pass failed, has not run within the
collection gap threshold, could not read a file, or left a larger backlog than
the run before.

Providers delete their own old transcripts. A store row whose transcript is gone
is the only retained copy, so `--rebuild` carries usage and signal rows forward
for files that no longer exist under an available configured root and reports
them as `missing_cached`.

## Workflow comparison inputs (AT03)

The restricted `feedback` scope's `workflow_comparison` uses these signals only
as **observed** choices for the native sessions an outcome receipt binds:
`observed_model` (transcript models; a switch is `multiple`), `observed_effort`
(per-turn effort) and `observed_client` (transcript client). They stay separate
from the producer's **requested** `model` and `effort` on `outcome.started`
receipts. Execution environment comes from the session's working directory, not
the transcript folder or host. No transcript field supplies a channel: Voice,
dictation, text, mobile and handoff are **unavailable** here, and a client
platform such as `ios` is not channel evidence. Workflow family is the
producer's declared `workflow_kind`, never mined from transcripts. See
[OUTCOME_ADAPTER.md](OUTCOME_ADAPTER.md#workflow-comparison-2026-12-16-at03).

## Execution timing

The Execution timing section and `execution_timing` machine dataset share one
observation set per collection. The metric catalog owns the labels and
formulas. The report uses inclusive UTC cohort dates in 7-, 30-, 90-day and
all-history windows through the snapshot's UTC date. The current date is open.
Coverage is the earliest and latest observed cohort date and the counts of
eligible, complete, incomplete and invalid samples. Coverage between those
dates can be uneven. An undated exclusion appears outside window arithmetic.
Empty groups and unavailable measurements have null means and medians.

| Evidence source | Observed boundaries and grouping | Availability |
|---|---|---|
| Claude Code CLI, SDK/print mode and desktop Code transcripts | First and last parsed user, assistant or system record times for a native session. Session client and recorded model or mixed model grouping are available locally. | Derived span includes resume gaps. Prompt to last assistant response cannot establish a terminal turn or call-level active time. |
| Codex CLI, desktop, `codex exec` and app-server rollouts | First and last supported rollout record times for the native session. Actual `task_started` to `task_complete` or `turn_aborted` on the same native turn. Use the payload boundary when supplied, otherwise the corresponding event's own timestamp. | Derived session and turn spans. Provider duration counters alone do not establish endpoints. Turn spans can contain tools and wait. |
| Task-owner timing receipts | Attributable request to the owner's verified resolution or declared failed/stopped terminal state. Retries retain their original task identity. | Requires the explicit owner receipt. A generic outcome start, passing check, result or satisfied disposition alone is insufficient. |
| OA implementation receipts | For a single bound attempt, Run admission to its verified terminal event or its explicit stop. | The [outcome adapter](OUTCOME_ADAPTER.md#verified-outcome-reporting) checks the complete chain. Excludes ambiguous attempts and superseded results. The span includes waits and ends at the declared delivery boundary. |
| Runner timing receipts | Admission to terminal on the same attempt. Queue entry ends at admission. Wait, idle and active execution require their own intervals inside the attempt. | Requires trusted boundaries and a stable attempt identity. Partial or conflicting evidence is excluded from averages. |
| Context operations | Explicit start and end of the same context operation. | Compaction or context-read markers without both boundaries have unavailable duration. |
| Cursor usage receipts and chat-only sources | No supported session span or terminal turn. | Unavailable. |

The receipt contract lives in [OUTCOME_ADAPTER.md](OUTCOME_ADAPTER.md). The
signal parser replays existing files under its existing budget to pick up
Codex boundaries. A pruned rollout whose boundaries were never collected
cannot supply them. Session endpoints are chronological bounds across files
with the same provider and native session ID. Actual turn boundaries are
unioned by native turn identity across copies, without substituting a model
or tool event for a start or end.

Read the bounded, read-only local report with optional dimensions and samples:

```bash
python3 consumer.py --json --scope '{"execution_timing":{"days":30,"group_by":["model","client","runner","workflow"],"sample_limit":10}}'
```

The scope accepts `days` from 1 to 366 or `"all"`, and explicit inclusive UTC
`from` and `to` dates. Each requested dimension ranks six groups per metric by
eligible sample count, with exact statistics recomputed on all remaining
samples for the `other` rollup. Unobserved settings are `unknown`, and conflicting
reported settings are `mixed`. The sample preview is bounded to at most 100
sanitized rows. It uses the same public projection as the machine dataset.

## Reproducing a timing baseline

The machine manifest entry links the schema and complete sample file and
includes the four bounded reports, generation watermark and sample checksum.
Preserve that manifest and its matching JSONL generation for a fixed
pre-routing comparison. Later reads over the same dates can incorporate late
evidence, such as a previously incomplete task that subsequently resolved.
This timing snapshot is independent of the immutable closed daily rollups.

To recompute a metric, filter by `metric_id` and inclusive `date` bounds. Each
complete sample has one or more sorted interval pairs in microseconds relative
to its earliest start. Union overlapping pairs and sum the disjoint lengths.
Divide by one million for seconds. Take the arithmetic mean and midpoint
median over complete samples, keeping other rows for exclusion counts. An
observed zero-duration interval is a complete sample. Identical public rows
can represent distinct native subjects and must each count. The dataset
publishes UTC cohort dates and relative offsets without exact clock instants,
native identities, paths, settings or content.
