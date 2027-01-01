# Agent Telemetry

Agent Telemetry is a passive, metadata-only dashboard for Claude Code and Codex
CLI activity across WSL and Windows. It shows privacy-safe usage,
API-equivalent cost, collection health, historical governed-loop outcomes, and
successor outcome receipts without publishing prompts, messages, code, working
directories, or private project mappings.

The fixed **Usage left · Claude & Codex** bubble opens current provider allowance
windows, remaining percentages, resets and observation ages. An optional
attention-economics ledger remains in the main page. The investment report adds
closed-period comparisons of recorded attention, API-equivalent cost, verified
delivery, incomplete and failed work, verified repairs, evidence gaps and
configured Git change metadata. Dated private
goals and cash entries remain separate from measurements; see
[Attention Economics and its local interface](docs/ATTENTION_ECONOMICS.md).
Capacity uses already
captured vendor-reported windows shared across models, with stale or retained
values labelled; it never estimates messages from tokens. Human
attention is recorded only by the explicit local timer, never inferred from
sessions, prompts, agent runtime, or response latency.

## Quick start

```bash
cd "$HOME/agent-telemetry"
python3 collect.py --doctor
python3 collect.py
python3 -m unittest discover -s tests -v
```

Open `index.html` directly or from the published site. The page works without a
server and offers 7-, 30-, 90-day, and all-time views; machine-readable files
are under `data/machine/`. While visible, an open page checks the same-origin
bounded snapshot each minute, adopts only a newer compatible generation,
and retains last-good data on an unavailable or invalid check. This is a static
file read locally and a static Pages request when published; it never calls a
provider, model, API, or third party.

Collection and guarded publication run in 15-minute UTC slots; the next section
has the sources and timing. [The mapped plan and operational limits](docs/CAPACITY_REFRESH.md)
describe both the sidebar and refresh changes.

## Where the numbers come from and how often they are collected

Every number is computed from metadata that the tools already wrote on this
computer. Nothing is typed in by hand, and nothing is requested from a provider.

- **Usage and cost:** token counts, model ids and timestamps, read from Claude
  Code transcripts and Codex rollouts in four configured read-only roots (Claude
  and Codex, each in WSL and Windows). Prompts, messages, tool output and code
  are never read. Dollars are API-list-price equivalents for exact model ids in
  `prices.json`, not an invoice; a model with no exact price stays unpriced.
  Chat-only products such as claude.ai write no local transcript and are not
  counted.
- **Usage left:** the allowance percentages and resets each provider reports:
  Claude's built-in `/usage` (captured with zero turns, when enabled) and the
  rate-limit readings Codex writes into its rollouts. These are point-in-time
  readings, not history.
- **Outcomes and code changes:** receipts written by Obsidian Agent, and
  metadata-only Git change counts from configured repositories.
- **Loop history:** the governed-loop datasets are frozen history; the loop was
  retired on 2026-09-08.

How often:

- Collection and publication run in **15-minute UTC slots**, started by cron in
  WSL. When enabled, the Claude `/usage` capture runs just before each collection.
- Two Windows tasks back that up: a check every 30 minutes and one catch-up five
  minutes after logon. Each skips a collection when the last one is under one
  slot old. Nothing is collected while the computer is off.
- New Windows Claude transcript folders are looked for every 30 minutes, so a
  brand-new session there can take up to 30 minutes to appear. Known transcripts
  are refreshed every slot.
- An open page re-reads the published snapshot once a minute. That is a static
  file read; it collects nothing.
- Publication and Pages deployment can still delay what the site shows. The
  snapshot carries its own `generated_at` time, and each allowance reading shows
  its own age.

Definitions for each metric are in [`data/machine/metrics.jsonl`](data/machine/metrics.jsonl),
and [the source map](docs/SIGNALS.md) says what each client can and cannot report.

## Optional recorded attention

The content-free timer accepts one approved public `project_id` from
`projects.json` and one fixed mode: `plan`, `guide`, `review`, `rework`, or
`direct`.

```bash
python3 tools/attention.py start --project-id PROJECT_ID --mode MODE
python3 tools/attention.py status
python3 tools/attention.py stop
```

To discard an active interval while retaining cancelled evidence locally, run
`python3 tools/attention.py cancel --acknowledge-cancel`. Completed raw
intervals stay under `${XDG_STATE_HOME:-$HOME/.local/state}/agent-telemetry/`
with restricted permissions. They are incomplete whenever the operator does
not run the timer.

Publication is default-off. To opt in to content-free UTC daily aggregates,
set this in ignored `sources.local.json` and run the normal collection flow:

```json
"attention": {"publish_attention_aggregates": true}
```

Enabling publication authorizes all eligible completed intervals already in
the restricted local ledger, including missing closed dates; it is not limited
to timers started after the setting changed.

Only `attention_days.jsonl` aggregates are public. Its `project_id` is the
stable `projects.project_code`, not the mutable `public_label`; it retains the
registry code's anonymous-or-explicitly-approved public status. No event IDs,
sub-day timestamps, paths, names, notes, or raw intervals are published.
Scenario-lab inputs remain browser memory only and are never written to
telemetry.
Daily attention rows are finalized on the first successful collection after
their UTC date closes; this deliberate one-day boundary prevents an active
cross-midnight timer from ever requiring a closed-row rewrite.
Turning publication off stops new page exposure but preserves closed rows that
were already public; a never-enabled installation has a zero-row dataset. The
drop-off card uses the latest complete equal-length attention window and shows
its exact UTC dates rather than treating the open current date as complete.

Use the timer modes consistently: `plan` is deciding scope, approach, or
sequencing; `guide` is prompting, clarifying, redirecting, or approving agent
work; `review` is reading, checking, testing, or judging agent output; `rework`
is correcting or redoing work caused by an unsatisfactory attempt; and
`direct` is personally implementing or operating without delegating that
interval.

Read [AGENTS.md](AGENTS.md) for the authoritative data contract, metric catalog,
privacy and interpretation rules, maintainer runbook, automation removal,
repository guardrails, and extension contracts.

Local first-party consumers can request selected-phase consumption forecasts
through the additive read-only consumer. Complete implementation forecasts cover
the milestone, verification and ordinary repair, with earlier planning spending
separate. Frozen predictions, attributed actuals and qualified later observations
support calibration; account/window allowance estimates remain explicitly
inferential. See [the Console interface](docs/FORECASTING.md). Inputs and results
stay in the restricted local tier; the public dashboard remains passive.
