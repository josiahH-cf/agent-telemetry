# Usage-left sidebar and deterministic refresh

## Current operations

For Git and hook configuration and the retention rules, open the
[operating contract](../AGENTS.md#repository-safety).

### Current collection and boot policy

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

### Subscriptions and Claude quota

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

## Mapped work and implementation plan

**ST-46 — Glanceable allowance windows.** The fixed Usage & cost bubble opened
historical charts; actual remaining percentages required scrolling to a closed
footer. Move the existing provider capacity view into that fixed bubble, display
the reported windows together, and keep API-equivalent cost and historical usage
accessible in a main-page disclosure. Preserve metric ids, bounded cardinality,
source disclosures, keyboard operation, observation ages and honest unknown,
stale and retained states. Verify narrow and wide layouts, focus, disclosure
state and snapshot adoption.

**ST-47 — Freshness across the complete publication path.** Collection ran every
30 minutes, publication ordinarily ran daily, and open pages checked at :05 and
:35. Changing the browser alone cannot advance published data. Set collection
and publication to five-minute UTC slots and browser checks to each minute.
Reuse the three existing cron entries, two existing Windows tasks, low priority,
exclusive lock, scrub, generated-only commits and fast-forward publication.
Verify slot boundaries, duration independence, failures, concurrent starts,
historical cadence interpretation, installed schedules and the served website.

## Delivered behavior

The fixed **Usage left · Claude & Codex** bubble opens a screenshot-friendly
panel that stays in place while scrolling. It shows at most two reported windows
per provider, the remaining percentage, reset countdown and provider observation
age. Source and capture details retain exact timestamps and metric definitions.
The navigation link opens the panel; Escape closes it and restores focus.
Historical activity and API-equivalent cost charts remain under the UTC selector.

Each reported percentage describes an account-wide allowance window shared
across models, not a separate model balance or remaining-message count. Short
and long windows stay distinct. Additional reported windows are counted rather
than silently implying exhaustive coverage. Missing values are unknown. A reset
passing, a failed capture or an old observation never implies a refill or zero.
The public page exposes the existing sanitized provider snapshots; private
account-scoped detail remains in the local consumer contract.

Quota freshness is evaluated with a precise clock after the source adapters
return. A just-captured fractional-second timestamp or an observation arriving
during a scan must not be mistaken for a future observation merely because the
collection's accounting timestamp came earlier. Truly future observations stay
stale. The accounting date and generation timestamp retain their original
collection-start meaning, separate from provider observation time.

`cadence.py` owns the refresh policy. Since 2026-11-02, collection and publication
use 15-minute UTC slots while browser checks remain once per minute. The compact
envelope's existing `contract.refresh_policy` carries those actual intervals.
Publication duration does not shift the next slot. Failures and backlog chunks
retain last success and retry through the same guarded route; locks prevent
overlap, and the daily publication entry remains a recovery backstop.

Wrapper starts record `cadence_minutes=15`. Earlier marked five-minute records
and unmarked 30-minute records retain their historical cadence; gap counts are
not rewritten. The gap threshold is 1.5 collection intervals; publication-age
warning is 45 minutes. Windows continuity skips a collection younger than three
minutes when publication is current.

Windows Claude has project directories rather than Codex's dated partitions.
The collector discovers its full transcript tree every 30 minutes and refreshes
known files on intervening ticks. New-file discovery may lag by 30 minutes;
existing transcript usage remains incremental. A complete discovery marker is
committed with its parsed files, so interruption does not advance it. Explicit
rebuild retains full enumeration. Other provider roots keep their existing scan
rules, and source errors retain last-good evidence and named statuses.

Visible pages check the same-origin compact payload once per minute, bounded to
one in-flight request and a 15-second timeout. They adopt only a strictly newer
compatible generation, preserving focus, open panels, scroll and browser-only
scenario values. Hidden pages skip checks and recheck a due slot on return.
Offline, failed, older or invalid responses retain last-good data.

## Installed schedule and operational limits

The tagged WSL refresh entry runs at `*/15`; the daily publication backstop
remains at 03:17. The tagged cron `@reboot` entry is removed. No repository cron
installer exists; installation replaces only those exact tagged lines and
preserves every unrelated entry. Windows continuity retains its existing
30-minute trigger and offset. The existing `agent-telemetry-logon` trigger waits
five minutes. The native task owner can set one retry after two minutes for a
failed logon invocation. Verify the actual registered settings after updating.
Both tasks
keep their sole WSL action, principal, headless mode, battery and overlap
policies. Under the existing collection lock, a Windows fallback skips a
duplicate scan when a collection finished within 15 minutes and publication is
current. Due publication and stale collection still take their usual route.

Only the already configured, authenticated Claude built-in `/usage` capture is
refreshed. Its zero-turn/token/cost guard and metadata allowlist remain intact.
Codex windows come from the existing rollout metadata. Faster collection cannot
produce a fresh Codex observation when that source has not reported one or a
scan retains last-good data. Observation age and source state expose that limit.

Fifteen minutes is a target while the host and WSL are available, not real-time
streaming. The inspected ten recent completed runs had a median of 115 seconds
and a maximum of 221 seconds. Slow scans, locks, source failures, network or
Pages deployment lag can delay availability. Git push completion is distinct
from Pages deployment and from the provider observation time. The dashboard
remains passive and sends no alerts or provider requests.

## Freshness trace (2026-10-20)

`telemetry-consumer-v1.freshness` (`telemetry-freshness-v1`) reports the
five-minute targets and, separately, each stage's own timestamp, age and state:
provider observation (each capacity window, including stale and retained
values), the latest completed collection, the local `data/telemetry.js`
generation, the last successful publication and its stage, and the latest
served-page check with its reason and expected commit. Browser adoption is
`not-observable`: open pages adopt newer payloads locally and send nothing back.
No stage inherits another's success.

Doctor's Windows task check now names a wrapped action and a continuity
interval mismatch separately, for example
`task_action_wrapped+continuity_interval_PT30M`, instead of stopping at the
first mismatch. A second program in front of the wrapper still violates the
documented sole-action contract; doctor reports it rather than accepting it.
