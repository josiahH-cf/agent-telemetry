# Agent Telemetry operating contract

This is the single authoritative entry point for both data consumers and
maintainers. Agent Telemetry is a passive, metadata-only observatory for Claude
Code and Codex CLI activity hosted in WSL and Windows. It publishes usage,
API-equivalent cost, source health, the historical governed-loop datasets (the
loop was retired on 2026-09-08; they stay published as frozen history), and
successor outcome receipts without publishing prompts, messages, tool output,
code, working directories, machine identity, or the private project mapping.

## Data consumers

### Published surfaces and fidelity tiers

Use the surface that matches the question:

- The published [dashboard](https://josiahh-cf.github.io/agent-telemetry/) is a
  bounded, human summary; a checkout opens the same `index.html` directly. Its
  7-, 30-, 90-day, and all-time views are generated together from one collection
  snapshot. Rankings show six rows plus an exact `other` rollup, and trends
  contain at most 48 buckets, so neither the payload nor the at-rest page grows
  with history.
- The dashboard masks project and feature labels with neutral display aliases;
  these are presentation labels, not replacement join keys. Existing approved
  public identities remain in the published datasets and browser payload.
  Activity charts stay visible. Optional recorded results and frozen loop
  panels appear only when the selected window has their evidence; null
  cards and empty rankings are omitted. Definitions remain in the metric catalog.
- The [page payload](data/telemetry.js) is the compact browser input. The
  [verbose envelope](data/telemetry.json) preserves broader generated views for
  inspection, but it is not a substitute for the versioned machine contract.
  A visible open page checks that same-origin compact payload each minute and
  adopts only a strictly newer compatible generation in place. Equal,
  older, invalid, unavailable, or timed-out checks retain last-good data. The
  check is a local file read or static Pages request, never a provider, model,
  API, or third-party call; the initial payload remains fully usable offline.
- The [public machine manifest](https://josiahh-cf.github.io/agent-telemetry/data/machine/MANIFEST.json)
  is the catalog for the complete public tier. It names each JSONL path, schema,
  row count, coverage bound, semantics, and SHA-256. The public datasets are
  `projects`, `sessions`, `days`, `attention_days`, `rounds`, `specs`, `tests`,
  `publications`, `incidents`, `outcomes`, `code_changes`, `execution_timing`, and
  `metrics`; schemas live under `data/schema/`.
- The [metric catalog](data/machine/metrics.jsonl) is the only authority for a
  metric's stable id, display label, definition, exact derivation, source,
  caveats, unit, and `page` versus `machine-only` surface decision. Dashboard
  disclosures are rendered from that catalog.
- The restricted local tier is outside Git under
  `${XDG_STATE_HOME:-$HOME/.local/state}/agent-telemetry/`. It mirrors the
  machine dataset family and adds private evidence fields. Its canonical
  `observatory.sqlite3` is the authoritative local SQL interface. Never copy a
  local-tier row into a commit, issue, prompt, or remote service merely because
  it is readable.

Relative links above resolve from both the repository and the published Pages
site. For automation, discover files through `MANIFEST.json` rather than
hard-coding the current list.

### Join keys and executed example

- `projects.project_id` joins `sessions.project_id` and `days.project_id`.
- `projects.project_code` joins `attention_days.project_id`; the attention key
  stays stable when an approved `public_label` changes and retains the code's
  existing anonymous-or-explicitly-approved public status. These rows are
  explicitly opted-in UTC timer aggregates, and missing rows are not observed
  zero attention.
- `rounds.spec_id` joins `specs.spec_id`; `rounds.round_id` is unique, and
  `round_number` is numeric.
- `sessions.session_id` is a one-way public identifier, not a provider UUID.
- `metrics.metric_id` is the stable key for definitions and dashboard metric
  disclosures.
- `code_changes.project_id` and the additive nullable `outcomes.project_id`
  join `projects.project_code`. Outcome `project_attribution` distinguishes
  explicit mapping/full-revision evidence (`exact`), native-session repository
  association (`correlated`), conflicting projects (`shared`), and absent
  association (`unattributed`). Do not invent a project for a null key.
- Active outcome counts use `outcomes.performance` and its UTC date and
  project association. Use linked task evidence or the exact OA Run proof.
  Historical disposition and review fields retain their existing semantics in
  public rows; restricted reads retire the review fields (below).
  See [Outcome reporting](docs/OUTCOME_ADAPTER.md#verified-outcome-reporting).
- `tests`, `publications`, and `incidents` are independently identified
  observations; do not invent a project join when their schemas provide none.
- `host_os` is where the provider process ran (`wsl` or `windows`), not the
  filesystem named by its working directory.

This standard-library example is also exercised by the machine-layer tests:

```python
import json
from pathlib import Path

root = Path("data/machine")
projects = {
    row["project_id"]: row
    for row in map(json.loads, (root / "projects.jsonl").read_text().splitlines())
}
sessions = [
    row
    for row in map(json.loads, (root / "sessions.jsonl").read_text().splitlines())
    if row["project_id"] in projects
]
assert len(sessions) == sum(project["sessions"] for project in projects.values())
```

For local SQL, open the store read-only and select only needed columns:

```bash
python3 - <<'PY'
import os
import sqlite3
from pathlib import Path

base = Path(os.environ.get("XDG_STATE_HOME", Path.home() / ".local" / "state"))
uri = f"file:{base / 'agent-telemetry' / 'observatory.sqlite3'}?mode=ro"
with sqlite3.connect(uri, uri=True) as connection:
    for row in connection.execute(
        "select vendor, host_os, count(*) from sessions group by vendor, host_os"
    ):
        print(*row)
PY
```

### Interpretation rules

- Dollars are exact-model API-list-price equivalents, not either provider's
  subscription invoice. `unpriced_tokens` is observed usage deliberately
  excluded when no exact price row matches. Best-effort ranges remain separate
  and are never added to exact dollars.
- Anthropic token classes are disjoint. OpenAI cached input is a subset of
  input, and reasoning output is a subset of output; neither subset may be
  added twice. Consult the metric catalog for the running formula.
- Dashboard windows are inclusive UTC windows ending on the generated date.
  They are exactly 7, 30, 90, or all retained days. For an arbitrary range,
  filter `days.jsonl` by `date`; do not reinterpret the date in local time.
- The additive Attention Economics report prints its own latest closed UTC
  dates ending yesterday, so timer aggregates and investment/results use the
  same dates. Its preceding equal-length window is qualified by source bounds,
  capture health and missing evidence. Existing activity windows stay unchanged.
- The dashboard is deliberately aggregated. Its `other` slices and collapsed
  detail do not imply missing collection; use the public JSONL tier for
  exhaustive rows.
- Anonymous `proj-` codes reveal neither a name nor a path. `ad-hoc` and
  `remote` are measured bulk buckets, not projects to reverse-engineer.
- `exact`, `correlated`, and `unattributed` are different linkage strengths.
  Do not collapse them silently.
- Null means not observed or not applicable. Zero means observed zero.
- Coverage begins at different times by provider root, host OS, project, and
  outcome adapter. Use each dataset's manifest coverage and row-level bounds.
- `rounds`, `specs`, `tests`, `publications`, and `incidents` are frozen
  governed-loop history. The loop was retired on 2026-09-08; once a live loop
  source is gone or would shrink, its last-good snapshot is served (source
  status `historical`, skip `cached_last_good`), so these datasets never shrink
  and the page marks the consolidated Loop history panel as historical with the
  last collected date whenever its selected window contains records. `outcomes`
  is the successor receipt dataset.
- Session counts are deduplicated provider sessions. `days.sessions` is
  session-days, so a session active on two UTC dates contributes twice there.
- Governed-round duration is verdict time minus dispatch time for the same row
  and round. It includes queue idle; invalid or extreme deltas are counted as
  anomalies under the catalog's stated clamp.
- Recorded operator attention comes only from the content-free local timer.
  Session spans, prompts, response latency, agent runtime, and inactivity never
  backfill it. Mode classifications are explicit, transitions are counts rather
  than fixed cognitive penalties, and completeness depends on timer use.
- Measured human input is retired (2026-12-17, AT15). Restricted reads no longer
  measure review verdicts and acceptance bases, benefit statements,
  human-authenticated commands, the attention timer, investment classes or
  scenario values, nor `human_interventions`, which called every command human.
  Each such field keeps its key, reads null and is listed once under `retired`
  with reason `retired_manual_input`. Read how much work needed the operator
  from AT14's `interaction` section, and commands from `interventions_by_origin`
  by sender. Public datasets keep their bytes, and the page no longer shows
  recorded attention. See
  [Retired manual-input measures](docs/OUTCOME_ADAPTER.md#retired-manual-input-measures-2026-12-17-at15).
- Provider capacity is point-in-time and independent of historical windows.
  A reported reset and the snapshot observation time are distinct from page
  generation and collection cadence; retained-last-good values are not current.
- Usage volume cannot establish prompt content, code quality, developer
  productivity, causal model superiority, or an invoice. Outcome metrics apply
  only where an explicit outcome adapter supplies evidence.

## Maintainers and agents

Current collection and boot policy (2026-11-02): collection and publication use
15-minute UTC slots; browser checks remain once per minute. Windows Claude's
project-directory tree is discovered every 30 minutes; between discoveries the
collector refreshes every known transcript. Known-file metadata uses at most eight
simultaneous reads and 64 queued reads; unchanged files need one fresh metadata
observation per tick and keep the same parser state; changed files retain the original parser and cursor
validation. No metadata is reused between ticks, and interrupted reads advance
no discovery marker. New-file discovery may therefore lag
by up to 30 minutes. Rebuild still walks the complete tree. Two reduced-priority
cron entries remain; the tagged reboot entry is retired. Windows continuity
stays at 30 minutes, and the existing logon task waits five minutes. Windows
fallbacks skip a second collection when the last completed collection is less
than one cadence old and publication is current. The logon task's target
recovery setting is one retry after two minutes. This
supersedes the earlier five-minute/three-trigger schedule only; public datasets,
closed history, source coverage, locks, publication and Pages owners stay intact.

### Non-negotiable invariants

1. Provider transcripts and rollouts, both governed repositories, loop state,
   specifications, backups, and operating-system configuration are read-only
   sources. The collector never writes a provider-owned file directly. The sole
   provider-state exception is invoking Claude's authenticated built-in
   `/usage`, which may refresh the CLI-owned local quota cache. Otherwise the
   writable scope is this repository, its local telemetry state, the three
   tagged cron entries, and the two existing named Windows tasks.
2. Collection retains usage metadata only. Raw session ids and working
   directories may exist in the restricted local tier solely for attribution.
   Never ingest message content, prompts, or code. The sole command-output
   exception is Claude's built-in `/usage`: bounded JSON may exist transiently
   in process memory only to prove zero turns, zero inference tokens, and zero
   cost; it is then discarded. Only allowlisted percentages, reset timestamps,
   cache observation time, and safe capture status may be retained. Never
   commit or publish real paths, host identity, account names, personal
   email, credentials, private project names, the mapping salt, or the anonymous
   mapping.
3. Publication is default-deny: every tracked path must be allowlisted, every
   public byte must pass scrub, and every project is anonymous unless its
   registry row explicitly supplies an approved `public_label`.
4. Closed daily history is append-only and byte-immutable. The current UTC day
   may change, and a missing day may be added. A retroactive disagreement is a
   current-day `coverage_correction`, never a historical rewrite.
5. The dashboard is passive and dark-only. It sends no alerts. Source failures
   become named states and retain last-good data where supported.
6. The browser surface is constant-size: fixed windows, at most six ranked
   entries plus `other`, at most 48 trend buckets, and cardinality-dependent
   detail collapsed by default. `data/telemetry.js` targets 500 KB and must stay
   below 1 MB.
7. The public machine tier is an additive public contract. Do not shrink,
   rename, or repurpose a dataset, field, path, schema, or URL. Version or add;
   never silently mutate semantics.
8. Pricing uses exact observed model strings. Unknown models remain unpriced.
   Daily buckets are UTC, rounds sort numerically, and sessions are keyed by
   vendor plus provider session id and deduplicated across source roots and
   governed-round references.
9. The implementation stays Python/JavaScript standard-library and hand-rolled
   SVG: no framework, package install, server-side component, or runtime network
   dependency for the dashboard.
10. Retention planning is read-only by default. Do not delete from a source the
    repository does not own, do not schedule retention, and never run a
    destructive Tier-B plan as an agent.

### Daily runbook

From the repository root:

```bash
cd "$HOME/agent-telemetry"
python3 collect.py --check
python3 collect.py --doctor
python3 collect.py
python3 collect.py --scrub
python3 -m unittest discover -s tests -v
```

- `--check` probes configured sources without writing.
- `--doctor` checks source availability, all four provider roots and cursors,
  cadence, the latest completed collection (`last_collection`: a run counts as
  successful only after its public outputs were written), publication and Pages
  state (a failed or blocked publication warns at once), Claude usage-capture
  health, both schedulers, the lock, prices,
  schemas, store integrity with the turn-signal pass (inside
  `observatory_store`), configured Git metadata sources, machine
  reconciliation, hooks, Git HEAD commit/tree integrity, the tracked manifest,
  clock watermark, collection age, and disk state with report-only storage
  thresholds (inside `disk`: the store over
  `observatory.retention.store_warn_bytes`, default 5 GiB, or one indexed lookup
  over `lookup_warn_ms`, default 1,000, warns; nothing is pruned). The page
  carries at most 24 checks, so new findings join an existing check.
- A normal collection transactionally updates the canonical store, full
  envelope, bounded page envelope, public/local machine tiers, current-day
  history, and durable rounds. A missing or timed-out source is isolated rather
  than aborting every adapter.
- `python3 collect.py --commit` collects, scrubs, and commits generated files
  only. `python3 collect.py --commit-existing` is reserved for the scheduler's
  already-generated snapshot.
- `./run-telemetry.sh publish manual` runs the production collect, scrub,
  generated-only commit, fetch/reconcile, push, and queued Pages-check path.
  Each run logs one `stages collect=… scrub=… commit=… publish=…` line, and
  `publish-status.json` records the stopped `stage` and a sanitized `detail`.
  When local `main` is more than ten commits ahead of the remote, one run
  pushes only the oldest ten, which keeps each guarded push inside the 60 s
  timeout. It records `partial` with `backlog_remaining`, keeps the last full
  success time, exits 6 and logs `publish=partial`. Each later fifteen-minute slot
  pushes the next chunk until `main` is caught up.
  A successful collection or new generation is not a commit, and a commit is
  not a published remote revision. An empty or unreadable HEAD commit/tree
  blocks the commit and publish stages as `repository_integrity:<reason>`;
  nothing is staged, repaired, reset, or pushed, and collection keeps running.
  Recover such a checkout only through a preserved, separately owned recovery.
- `python3 collect.py --rebuild` reconstructs a fresh store from read-only
  sources and swaps it in only after integrity succeeds. Use it only to repair
  cache/store state; it is slower than an incremental run.
- `python3 collect.py --audit-history` scans reachable blobs and commit identity
  without echoing matched values.
- `python3 tools/consumer_profile.py run --base COMMIT [--candidate COMMIT]`
  profiles one consumer read on a private online-backup copy of the store under
  `consumer-profile/` in the state root, with a fixed clock and copied data files.
  It migrates only the copy, compares the two versions' bytes, writes a
  value-free receipt and removes its copies. `watch --pid PID` captures the first
  consumer child carrying `--scope` under that process and keeps the scope
  privately. It refuses when free space is under twice the store's size.

The local log is
`${XDG_STATE_HOME:-$HOME/.local/state}/agent-telemetry/collect.log`. The wrapper
holds one non-inheritable lock, rotates that log at 1 MiB, treats overlapping
Windows starts as safe no-ops, and publishes in each new fifteen-minute UTC slot,
with the daily publication entry retained as a recovery backstop. Publication
slots are independent of collection duration. Earlier unmarked collection-log
entries retain their original 30-minute cadence interpretation.

The fixed **Usage left · Claude & Codex** bubble shows the existing provider
allowance windows, remaining percentages, resets and observation ages. Each
window is an account-wide capacity signal shared across models; stale and
retained values stay labelled, and absence is unknown. Historical activity and
API-equivalent cost remain under the date selector. The full map, plan, cadence
and operational limits are in [docs/CAPACITY_REFRESH.md](docs/CAPACITY_REFRESH.md).

### Local configuration and approved edits

All machine-local configuration uses the ignored `*.local.*` convention.

**Source roots.** Copy `sources.example.json` to `sources.local.json`, replace
only local placeholders, and enable only explicitly approved roots. Never put a
real root in a tracked example or document. The four canonical provider root ids
remain `wsl_claude`, `wsl_codex`, `windows_claude`, and `windows_codex`.

**Project registry and public names.** Sessions file under their project
without a registry edit. Each session gets one `resolution`: the folder rules
(`public_tail`, `registry_exact`, `registry_rollup`) first; otherwise the
folder's repository, found during collection only by reading git's own `.git`
pointer (`gitdir`, `commondir`) or repository root, files it under the
registered project whose folder rules or salted origin digest match (`worktree`
when a worktree pointer was followed, else `clone_origin`), or under the
repository's automatic registration (`automatic`). SSH sources follow the same
order on their recorded folder. Only a folder outside any repository, a
repository never registered or no usable folder keeps a bucket (`remote_source`
for SSH, else `unregistered_cwd` or `cwd_unavailable`). A repository that no
entry covers is registered automatically, in the restricted store only, once it
has a session in the last 90 days, under the salted `project_code` of its origin
digest or main repository path; it publishes only as an anonymous `proj-` code
and counts as registered for outcome linkage. Folder links and registrations are
recorded when first observed, kept once made and copied through `--rebuild`, so
a session stays filed after its worktree is deleted. Only a folder's own
recorded link files it, never an enclosing folder's, so a worktree deleted
before it was first seen keeps its bucket. A registry folder's own link is
recorded too, with every origin it is read with and when it was last read. A
clone matches each registry entry's current origin first (the one read this
run, or the most recently read one when the folder cannot be read), in
registry order, then automatic registrations, and only then an entry's earlier
origins; so a clone keeps its project after that checkout changes its origin or
moves, while an origin the checkout had only briefly never captures a
repository that already has its own registration. Walking up from a folder, a readable `.git` folder that is not a
repository (no valid HEAD, objects and refs) is skipped, as git skips it. The
search stops at an invalid or unreadable `.git` file, and at a `.git` folder
the collector cannot read: that folder then has no repository and reports
`worktree_unreadable`, never an enclosing repository. An unreadable or unprobeable pointer, folder or origin with no
recorded link never stops a collection: the session is filed for that run by
whatever repository was still found without it (a repository whose origin
alone is unreadable), the same decision that registers it, and is reported as
`worktree_unreadable`.
Reads never run git. Origins are compared and stored only as salted digests,
never as URLs, and no repository is ever taken from a folder name, scratch
folder or hash. Registry entries and registrations with no session in 90 days
read restricted `activity` `inactive` with their last session date; nothing is
deleted. A manual registry entry is needed only to approve a public label or to
override a folder. For that, put a private path only in
`sources.local.json` under `observatory.registry_paths`, then derive its salted
public values locally:

```bash
python3 observatory.py --registry-code 'PATH_ENTERED_LOCALLY'
```

Add only the returned project id/fingerprint to `projects.json`. Leave
`public_label` null for anonymity. Add a human-readable `public_label` only when
the operator has explicitly approved that exact name for publication. Run a
collection, the full tests, and scrub after every registry change. Never commit
the entered path, real name, salt, or local mapping.

**Prices.** Add a `prices.json` row only for an exact observed model id and only
from an authoritative vendor rate card. Record vendor, per-million token-class
rates, effective date, source URL, and any explicit long-context threshold and
multipliers; update top-level `verified_at`. Never infer a family price. Exercise
both vendor cost fixtures and confirm the unpriced bucket before collecting.
Each row records `retrieved_at`; an unpublished effective date stays null. A
changed official rate keeps the earlier row under `superseded` with its original
verification date. An observed model without an exact official row is listed in
`unpriced_models` with its reason. When the card lists distinct cache-write
durations that records do not report, keep `cache_write` null so those tokens
stay unpriced. Mode, tier and regional modifiers are never applied.

**Accounts, environments and Work imports.** Identity is never inferred from a
vendor, model, label, or host OS. A root, a receipt root, or `claude_usage_capture`
may carry an explicitly configured `environment` (`personal` or `work`), private
`account_id`, optional `account_label`, and `host_id` in `sources.local.json`;
unset values stay unknown. Give each installation an `observatory.producer_id`.
Another host (for example the Work machine) collects its own roots and runs
`python3 portfolio.py --export OUTBOX/FILE.json`, a metadata-only snapshot of its
local usage events, source identity, coverage, and quota captures. Move that file
with existing authenticated transport into a directory listed under
`observatory.imports` (`import_id`, `path`, `environment`); do not add a broker,
scheduler, or machine crawl. Collection imports accepted snapshots idempotently by
event identity and producer generation, keeps a private retained copy for
`--rebuild`, records event, identity, and generation conflicts instead of choosing,
rejects older or unsupported snapshots with a named reason, and keeps last-good
imported history while the import root is unavailable. Imported and per-source
period data stay in the restricted store (`portfolio.py`) and never enter the
public tier, the page, or closed history. `consumer.py` exposes them additively as
`period`, `sources`, `conflicts`, `history`, and account-scoped `capacity`; `pricing`
names each exact model id `prices.json` prices and its row's vendor, never a price.
Restricted receipt lineage, trusted intervention origin, `feature_history`,
`freshness`, the `oa_attribution` overlay, `execution_env`, `experiment` and the
`top_sessions` scope (one UTC day's heaviest sessions) are described in
[docs/OUTCOME_ADAPTER.md](docs/OUTCOME_ADAPTER.md); the `signals` scope is
described in [docs/SIGNALS.md](docs/SIGNALS.md), along with the
`execution_timing` scope and reproducible timing windows.
`consumer.py --json --generation` prints only the generation object the full view
carries, from one read-only statement (`no-store` when there is no store); an older
consumer refuses the flag with exit status 2 and no JSON. Managed-session usage comes
from the collector's private per-day rollup (store version 6), rebuilt in the
derived rebuild for each unbuilt or trigger-marked session; a missing or marked
rollup falls back to the session's rows with one standard-error line and the same
JSON. The doctor's store check reports built, marked and unbuilt counts.

**Selected-phase forecasts.** `consumer.py` adds the restricted local
`telemetry-forecasting-v1` capability described in [docs/FORECASTING.md](docs/FORECASTING.md).
Implementation forecasts cover the whole milestone, its features, verification
and ordinary repair; earlier research/planning spending stays separate. The
consumer fits completed comparable phase unions without collecting or writing.
Configured receipt roots accept private `forecast.admitted` and
`forecast.observed` metadata: immutable admitted predictions, append-only
observation revisions, exact usage unions and qualified calibration. Allowance
estimates use retained account/window observations and remain inferential;
account-wide quota movement is never exact run consumption. Unknown is not zero.
Forecasts, fitted samples and capacity history stay outside every public dataset
and portfolio export. Console owns Go and display; absence/uncertainty never gates
execution. No new provider probe, scheduler or endpoint is authorized by this contract.

**Subscriptions and Claude quota.** `subscriptions.local.json` may hold local
monthly provider amounts; it must remain ignored and is never an API-price
input. When `claude_usage_capture.enabled` is true, the locked scheduler runs
Claude's built-in `/usage` in zero-turn print mode before collection. It rejects
any result with an inference turn, tokens, cost, permission denial, stale cache,
or malformed fields. A window Claude reports as null, a limit the account's
plan does not have, is omitted rather than rejected; a cache with no valid
window still fails. Raw output is bounded in memory and discarded; only the
allowlisted five-hour and seven-day percentages, optional reset timestamps, and
Claude cache timestamp enter the local snapshot. A failure retains last-good
data and records a named doctor/measurement status. Manual entry remains the
fallback. Configure `command` as a user-relative or absolute executable path;
cron's minimal `PATH` must not be assumed:

```bash
python3 collect.py --record-claude-usage \
  --claude-five-hour-used "$FIVE_HOUR_USED" \
  --claude-seven-day-used "$SEVEN_DAY_USED"
```

The collector never calls the quota endpoint directly or handles Claude
credentials; the installed authenticated CLI owns that request. Do not replace
this with terminal scraping or direct access to undocumented endpoints.

**Recorded attention.** The timer is kept, but since 2026-12-17 no read measures
it: restricted reads retire recorded attention and the page no longer shows it.
Closed published rows stay. The local content-free timer is:

```bash
python3 tools/attention.py start --project-id PROJECT_ID --mode MODE
python3 tools/attention.py status
python3 tools/attention.py stop
```

Modes are `plan`, `guide`, `review`, `rework`, and `direct`. One timer may be
active. `cancel --acknowledge-cancel` appends cancelled evidence rather than
silently deleting it. The raw ledger and active state remain restricted under
the telemetry state directory. Set
`attention.publish_attention_aggregates` to `true` only in ignored
`sources.local.json` to publish content-free daily aggregates; the default is
false. Closed published attention rows are immutable, and dates touched by an
active cross-midnight timer are deferred until it stops or is cancelled. A
daily attention row is published only after its UTC date closes, so the current
UTC date remains unavailable rather than becoming a partial row that later
needs mutation.
Turning publication off stops new page exposure but never erases closed rows
that were already public. A never-enabled installation has a zero-row dataset.
Because the current date is withheld, bounded drop-off metrics use the latest
complete equal-length attention window and display its exact UTC dates.

Mode definitions are fixed: `plan` decides scope, approach, or sequencing;
`guide` prompts, clarifies, redirects, or approves agent work; `review` reads,
checks, tests, or judges agent output; `rework` corrects or redoes work caused by
an unsatisfactory attempt; and `direct` personally implements or operates
without delegating that interval.

**Tracked manifest.** Do not hand-edit generated `data/machine/MANIFEST.json`.
Classify a new source, test, document, hook, or schema in
`stability.py`'s `STATIC_TRACKED_PATHS`; classify a generated family narrowly in
`GENERATED_TRACKED_RE`. A new machine dataset also needs an additive schema,
writer, manifest entry, reconciliation, and compatibility tests.

**Sensitive terms.** Put one literal per line in ignored
`sensitive-terms.local.txt`; blank lines and `#` comments are ignored. The scrub
and hooks report only path and reason, never the matched text. After changing it,
run both `python3 collect.py --scrub` and the tests before any commit.

### Extension contracts

Attention Economics uses the restricted append-only context/cash ledger and
explicit read-only `observatory.code_roots` described in
[docs/ATTENTION_ECONOMICS.md](docs/ATTENTION_ECONOMICS.md). Project goals, status,
private provenance and prose never enter a public report or portfolio export.
Later context revisions cannot replace immutable local daily report archives
or admitted forecasts. Actual cash, dated subscription estimates, API-equivalent
dollars, summed receipt elapsed time and recorded human attention (retired from
the reads on 2026-12-17) are separate.
Code sources retain last-good metadata and never collect content, filenames,
authors or commit messages. No Console write, new scheduler or probe is implied.

- Add or change a metric in `metric_catalog.py` first. Give it a stable id,
  exact derivation with filters/clamps/units, sources, caveats, and an explicit
  `page` or `machine-only` surface. Regenerate `metrics.jsonl`; do not hand-type a
  second dashboard definition.
- A page metric must remain fixed-cardinality, have keyboard-accessible
  disclosure, and reconcile with the same snapshot's machine rows. Extend the
  high-cardinality fixture and check 390 px and 1,440 px layouts, focus,
  contrast, and page-level overflow.
- Add a provider source as a read-only, explicitly configured adapter with a
  bounded scan, stable cursor, named partial/error states, and content-sentinel
  fixtures. Do not discover provider roots by walking the machine.
- Turn and session signals (initiation origin, client, calls per turn, turn
  duration, compactions, model switches, fork/subagent lineage) come from
  `signals.py` over the same configured roots and known files, inside its own
  collection budget, into restricted tables only. The source capability map,
  with each value labelled observed, derived or unavailable, is
  [docs/SIGNALS.md](docs/SIGNALS.md). `--rebuild` keeps usage and signal rows
  whose provider transcript has since been pruned.
- Add an outcome adapter only under the contract in
  `docs/OUTCOME_ADAPTER.md`: explicit evidence roots, local-only prose/paths,
  stable identifiers, attribution strength, UTC, transactional cursors,
  schemas, privacy tests, and source reconciliation.
- Any public schema change is additive. Update the catalog/manifest, fixtures,
  reconciliation, and compatibility documentation in the same small commit.

### Repository guardrails and Git behavior

The repository tracks `.githooks/pre-commit` and `.githooks/pre-push`; local
configuration must point Git at them:

```bash
git config --local core.hooksPath .githooks
```

Pre-commit evaluates the staged snapshot, not merely the worktree: it enforces
the path allowlist, blocks local/state paths and `*.local.*`, scrubs staged
blobs and symlink targets, and requires noreply author/committer identity.
Pre-push repeats a complete scrub and ignore probe, permits only fast-forward
updates to `main`, and scans every outbound commit/tree/blob so a leak added and
later deleted still blocks. The pushed source must be `main` itself or one of
`main`'s own commits named by its full id. A backlog chunk is pushed this way,
and it can only send history that `main` would send anyway. Do not bypass a failure; fix the staged or outbound
object and retry.

If a maintainer must temporarily diagnose Git without hooks, the one-line local
disable is:

```bash
git config --local core.hooksPath /dev/null
```

Restore immediately with `git config --local core.hooksPath .githooks`, then run
the full tests, `python3 collect.py --scrub`, and `python3 collect.py --doctor`
before committing or pushing.

Commit and integration rules:

- Scheduled commits touch generated data only and use the `collect:` subject.
  Dirty non-generated files block the automated publication path.
- Make source changes as small, separately tested feature/security/documentation
  commits named for the relevant ST/track item. Stage explicit paths.
- Use the repository-local noreply identity for author and committer. Do not
  alter the global identity for this project.
- Push only `main` from this installation and only by fast-forward. Fetch first;
  let `publish.py` reconcile generated-only divergence and drain a backlog in
  chunks of `main`'s own commits. Never force-push,
  rewrite history, or reopen the completed historical identity gate.
- Keep history linear. Do not merge an unreviewed divergent source tree merely
  to unblock the scheduler.

GitHub `main` is protected with linear history required, force pushes disabled,
deletions disabled, and administrators included. Required pull requests,
reviews, status checks, signed commits, deployments, and repository restrictions
remain off so the current unattended job can push direct unsigned
fast-forwards. Tightening any of those settings first requires redesigning and
testing the automation path. Do not remove or weaken the active protection to
bypass a local guard failure.

### Automation inventory and exact removal

The installed WSL crontab has exactly two tagged, reduced-priority entries;
the installed file contains an expanded path, shown portably here as `$HOME`:

```cron
*/15 * * * * /usr/bin/nice -n 10 /usr/bin/ionice -c 3 $HOME/agent-telemetry/run-telemetry.sh refresh cron # agent-telemetry-refresh
17 3 * * * /usr/bin/nice -n 10 /usr/bin/ionice -c 3 $HOME/agent-telemetry/run-telemetry.sh publish cron # agent-telemetry-publish
```

The two current-user Windows tasks are:

| Task | Trigger | Sole action |
|---|---|---|
| `agent-telemetry-logon` | User logon, five-minute delay (S4U, headless) | `wsl.exe -d Ubuntu -- $HOME/agent-telemetry/run-telemetry.sh catchup windows-task-logon` |
| `agent-telemetry-continuity` | Every 30 minutes (S4U, headless) | `wsl.exe -d Ubuntu -- $HOME/agent-telemetry/run-telemetry.sh refresh windows-task-continuity` |

Both tasks are least-privilege/current-user, ignore overlapping instances, run
on battery, and invoke no second program. Both use an `S4U` logon (run whether
logged on or not) so they run headless in session 0 with no console window; the
logon task catches up when Windows starts the WSL distribution. No collection
can occur while the host is powered off.

WSL's fifteen-minute refresh runs while the distribution is active. The existing
Windows continuity task retains its 30-minute wake-up fallback. The logon delay
avoids a competing immediate boot collection; the retired cron reboot line must
not be restored. Doctor checks these exact schedules and names any mismatch.

Remove only the tagged WSL entries with:

```bash
crontab -l | sed '/# agent-telemetry-/d' | crontab -
```

Remove exactly the two Windows tasks from PowerShell with:

```powershell
schtasks.exe /Delete /TN 'agent-telemetry-logon' /F
schtasks.exe /Delete /TN 'agent-telemetry-continuity' /F
```

Do not create a third task or an untagged cron entry. Removing automation does
not remove the repository or local state. Disabling hooks is separate and uses
the local Git command documented above.

### Retention and recovery

`tools/retention.py inventory` is read-only. `plan` is also a dry run unless a
store, age, `--apply`, the exact acknowledgment, and Tier-B opt-in are all
provided. The project never schedules it. Provider transcripts, rollouts,
seals, the driver log, and proof output may be the only attribution or audit
evidence; age alone is not permission to delete them.

Treat recovery snapshots as whole units, keep closed committed history forever,
and rebuild only project-owned derived caches/store through the transactional
`--rebuild` path. An agent may measure or propose Tier-B retention, but may not
apply it.

The sanitized findings register and completed verification evidence live in
`docs/STABILITY.md`. That register records observations and repairs; this file
remains the governing operating contract.
