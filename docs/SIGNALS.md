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
| Who initiated a turn | observed `turnOrigin` (`human`, `sdk`, `scheduled`, `task_notification`, `auto_continuation`) on recent client versions; else observed `origin.kind` (`human`, `task-notification`); else `promptSource` `typed`/`queued` (human) or `system`; derived from `entrypoint` otherwise (`sdk-cli` → sdk, interactive client → `interactive_unattributed`). `promptSource: sdk` is how the desktop app delivers typed prompts, so it never decides origin | derived: subagent thread or `turn_attribution.parent_turn_id` → subagent; `codex_exec` → automated; Obsidian Agent originator → `oa_managed`; interactive originator + `user_message` → human, without → continuation | one row per initiated turn |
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

## Storage and privacy

`signals.py` writes three restricted tables in the canonical store:
`signal_files` (byte cursor and bounded open-turn state), `signal_turns` and
`signal_sessions`. Values are enumerations, identifiers, counts and timestamps
only. Prompt, response, tool input/output, reasoning and file content are parsed
transiently and never stored. Rows never enter the public tier or a portfolio
export. The tables are created idempotently without changing the store's schema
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
