# Stability pass findings and retention report

## AT10 — Findings recovery across receipt roots and combinations (2026-12-16)

- **As found:** a recovery check could read `recovered` while its cause
  persisted. Rejected receipts after the baseline were summed only over the
  roots already rejecting at the baseline, so with 3 rejections in one root
  and 4 new ones in a second root the read listed 7 of 29 rejected and still
  returned `recovered` (T30). Outcome causes were judged per project,
  producer and workflow on their own, so a baseline whose missing links were
  all proj-b × def-impl recovered when proj-b later ran only def-other and
  proj-a ran only def-impl (T31). Every free-text label folded into one
  `declared_invalid` key.
- **Repair:** findings rules version 2. New rejections count in every receipt
  root of the later read, a root outside the baseline counting from 0 when
  the baseline recorded every affected root (otherwise the check reads
  `scope_not_bounded`); any one `persists` with its count, even when a
  recorded root reads below its baseline. A recorded root below its baseline
  with nothing new rejected still reads `counters_reset`, and the coverage
  rule over the affected roots is unchanged. Outcome causes record up to 24
  affected (project, producer, workflow) combinations, each with its baseline
  denominator, and each must reach its share in the later read; a short one
  is named in `scope_shortfall`, and more than 24 read `scope_not_bounded`.
  Classifications (`unattributed`, `declared_invalid`, `multiple`, `unknown`)
  match only as that class and are listed in `matched_by_class`; free text is
  never echoed.
- **Compatibility:** a version 1 check reads `incompatible`
  (`definitions_changed`), and an outcome check without combinations reads
  `not_demonstrated` (`scope_combinations_missing`); both carry `next_step`:
  compare a new baseline. Recovery speaks only about later requests and never
  reclassifies earlier ones. Without `findings`, the feedback response and the
  default read are unchanged.
- **Review repair (same day, before release):** three rules-version-2 gaps.
  A rejecting root left out by the 64-key scope bound was counted from 0, so
  65 roots that each rejected one line at the baseline and nothing later read
  `persists` (1); it now reads `scope_not_bounded`. With a rebuilt store,
  `counters_reset` returned before roots outside the recorded scope were
  counted, so 4 new rejections in a root absent at the baseline went
  unreported; they now read `persists` with 4. An `incompatible`
  (`scope_changed`) result lacked the documented `next_step`; it now carries
  it.
- **Rollback:** revert the AT10 commit and its review repair forward on
  current main. Against the reverted reader a rules-version-2 rejected-receipts
  check reads `incompatible` (`definitions_changed`), and a rules-version-2
  outcome-cause check, which carries `combinations`, reads `rejected`
  (`invalid_baseline_scope`) because the older reader refuses that key before
  it compares definitions. Neither is silently re-judged.

## AT08 — Actionable findings returned to OA reviews (2026-12-16)

- **As found:** each AT01–AT07 section counted its own symptoms. A missing
  delivery link in two projects showed up as two project counts. No cause was
  named, no owner was named, and recovery could not be checked, so a later
  read with no rows looked like a fix.
- **Repair:** the opt-in `feedback.findings` (version 1) groups symptoms by a
  stable `cause_key` and keeps every project count. Each finding is classified
  at the first boundary the evidence establishes, from source emission through
  ingestion, OA join, delivery, verified use and human feedback. It names the
  existing OA owner: AL08/AL09 review, AL17A/AL17B research return,
  AL19/AL21 stability and AL22–24/AL31 qualification. It also returns a
  falsifiable `recovery_check`.
- **Recovery and states:**
  - Recovery needs all of these:
    - a later healthy generation
    - a later window that does not overlap the baseline
    - the same definitions and scope
    - an equivalent denominator in total and inside every affected
      (project, producer, workflow) combination or receipt root (the
      baseline `scope`; per combination since AT10, above)
  - A newer empty generation therefore cannot clear a finding, and neither
    can a later window in which only unaffected projects worked.
  - Rejected receipts are counted cumulatively per receipt root. A scan
    that reads nothing neither clears nor recovers them; recovery needs
    new receipts from every affected root and no new rejection in any root
    (since AT10, above).
  - When a producer has linked an outcome kind in any receipt visible at
    `as_of`, starts of that kind that stop joining are an actionable join
    finding. A gap that covers every start is `insufficient`, never
    `no_finding`.
  - A comparison count is the after-side shortfall on the after-side
    denominator, never floored and never above it.
  - Labels that are not bounded identifiers are returned as
    `declared_invalid`, never echoed.
  - Stale reads keep their findings as `degraded`.
  - Failed and unmeasured reads are `unavailable` and clear nothing. Their
    `actionable` and `evidence_gaps` are null (not observed), never 0.
  - Unsupported versions are `incompatible`.
  - Partial coverage is `partial`.
  - Measurement-only coverage changes never carry
    `product_recommendation: true`.
- **Compatibility:**
  - Without `findings`, the feedback response, the default read and their
    receipt pass count are unchanged. A test asserts that.
  - A pre-AT08 reader refuses the field by name, which is the caller's
    signal to repeat the plain read.
  - Legacy receipts without optional fields still produce the join finding.
- **Limits:**
  - At most 20 findings and 20 recovery checks.
  - 10 project, workflow and kind rows per finding, plus an exact remainder.
  - At most `min(5, detail_limit)` sample IDs.
  - No store, schema, collector, publication, scheduler or OA change.
  - Findings are restricted and never enter the public tier.
- **Rollback:** revert `outcome_quality.py` and `consumer.py` forward on
  current main. See [the outcome adapter's AT08
  section](OUTCOME_ADAPTER.md#actionable-findings-2026-12-16-at08) for the
  read-only canary and the rollback check.

## ST-58 — Decisions from the source review: readers, overlays, thresholds and an effort comparison (2026-11-30)

- **As found:** the ST-57 turn signals had no reader in repository code, and a
  failing signal pass was invisible because it never stops a collection. Every
  Obsidian Agent run sat in `ad-hoc`: OA receipts name the Project for 184 of
  265 OA-run sessions, but attribution is by working directory only. 798
  sessions read from the Windows transcript folder ran in WSL. The retention
  proposal had no check, and no repository view could compare setting arms
  across a milestone's features.
- **Repair (decided 2026-11-30):**
  - `signals.baseline_view`, also exposed as the consumer `signals` scope and
    `signals.py --baseline`, reads the six `signal_*` rows as counts and
    distributions only.
  - The doctor's `observatory_store` check now carries the signal pass: an
    error, a stale run, file errors or a growing backlog warn.
  - The doctor's `disk` check now carries report-only storage thresholds. It
    warns over 5 GiB or a 1 s indexed lookup and prunes nothing.
  - Both join existing checks because the page shows at most 24.
  - The consumer adds the restricted `oa_attribution` overlay, mapped only
    through the explicit project links, and `execution_env` from the working
    directory.
  - The `experiment` scope compares pre-assigned setting arms with a pre-set
    rule.
  - Public projects, days and closed history are unchanged.
  - Haiku 5.5 stays unpriced, and the July model-less Codex usage stays a
    permanent gap.
  - Signal aggregates stay restricted.
- **Evidence limits:**
  - Signals exist only for transcripts present when collection ran.
  - An OA Project without a link is `unmapped`, never guessed.
  - Arms come from recorded attempt settings. A console or Dot review verdict
    has basis `review-recorded`, because OA authenticates only Telegram actions
    as human.
- **Verification:**
  - Fixture tests cover every new path, including identifier-free output, time
    zone hours, mirrored sessions, unmapped and no-project receipts, thresholds,
    a slow lookup, adopt, keep, insufficient, rework, undelivered spend, and
    mixed and unassigned features.
  - The live store reproduces the Nov 29 baseline (1,051 human-started Claude
    turns, 17.7% fan-out share) in 0.34 s.
  - The overlay matches reconciliation R1 plus a day: 184 mapped, 16 unmapped,
    65 no project.
  - The storage thresholds read `ok`: store 1,309 MiB, lookup 1 ms.
  - On one real milestone, the comparison correctly returns `insufficient`: it
    ran `high` and `medium`, never `xhigh`, and no feature was reviewed.
- **Live delivery:**
  - Source commit `4a59c91c9` reached production in one hold of the collection
    lock (backup ref `refs/backup/st58-predeploy-20261130T101805Z`). The 394
    tests, scrub and doctor passed in the live checkout.
  - The scheduled 10:33Z run published it: collect, scrub, commit and publish
    ok, snapshot `7e04afe86`, Pages 200.
  - The page's doctor reads `observatory_store …_signals_status_ok_backlog_0`
    and `disk …_retention_store_mib_1310_lookup_ms_2_git_mib_943`.
  - The three catalog rows are in `metrics.jsonl`, and no native session id
    appears on the page.
  - Only the open day's public rows and history files changed.

## ST-57 — Turn and session signals, pruned-history rebuild, exact prices (2026-11-29)

- **As found:**
  - Transcripts record who started each turn, the client and platform, model
    and tool calls, durations, compactions, model switches and lineage, but
    none of it was collected.
  - `--rebuild` would have dropped the usage of 9,386 transcripts the providers
    had already deleted.
  - Codex subagent rollouts were merged into their parents, because the last
    of two session headers won (186.5M tokens, never double counted).
  - The Codex counter path read the wrong cache-write field.
  - Five observed models had no price.
- **Repair:**
  - `signals.py` adds restricted `signal_files`, `signal_turns` and
    `signal_sessions` through a bounded incremental cursor, with metadata only.
  - `--rebuild` carries forward rows whose transcript is gone.
  - The first session header wins.
  - `cache_write_input_tokens` is read.
  - Exact official rows were added for Fable 5.2, Sonnet 5.5, GPT-6.2 Astra,
    GPT-6.2 Sol and GPT-6.1 Terra. Haiku 5.5 stays unpriced, because its
    per-request prompt-length tier cannot be applied to totals.
- **Verification:**
  - A content sentinel never reaches the store.
  - Resume, replay and mirrored copies count once.
  - In an isolated restored store, a forced replay of 591 files left closed-day
    tokens identical. 375 tests pass.
- **Live delivery:** six commits, `80fd2320b` through `8f7830354`, deployed
  under the lock. The live backfill finished with backlog 0, and the next
  scheduled run published normally.

## ST-55 — Usage-left windows read as stale or failed while fresh (2026-11-02)

- **As found:** Claude's allowance capture had failed 656 runs in a row since
  2026-10-31, when the account's plan stopped having a five-hour limit.
  Claude's refreshed cache reports that window as null, and the reader required
  both allowlisted windows, so every fresh seven-day value was rejected as
  `automatic_cache_unavailable`. The page meanwhile kept a 2.3-day-old
  last-good value: 59% left against a current 20%. Codex had shown no fresh
  limit since 2026-08-26, and since 2026-10-02 every run read "Last reported ·
  capture failed", even with a limit observed minutes earlier. The scan keeps
  the cached records of 1,466 session files that are no longer in the
  configured stores (nearly all deleted, a few archived; their newest event is
  older than the files still read), and `cached_source_missing` counted that
  history as a failed capture of the current limit. The two earlier Claude gaps
  in the retained capacity history coincide with collections that did not run.
- **Repair:** a window Claude reports as null is omitted rather than rejected.
  A cache with no valid window, a malformed window or a missing window key
  still fails, and a successful capture replaces the last-good snapshot. A
  session file gone from its store no longer marks the Codex limit as retained,
  because it cannot hold a newer observation than the files still read.
  Timeouts, unreadable sources and a configured store that has vanished still
  do, and each observation's age still decides staleness.
- **Evidence limits:** the capture still reads only the two allowlisted
  windows. A cache whose window fields are renamed or removed fails closed
  under a named status rather than being guessed.
- **Verification:** new fixtures reproduced both live statuses against the
  previous code and pass after the repair. A review pass added a missing window
  key and a vanished Codex store; both failed against the first repair and
  pass now, and the full suite of 356 tests passes. With the repaired code, the
  installed CLI's real zero-turn `/usage` and cache gave `automatic_success`
  with only the seven-day window, written mode 0600 to an isolated state folder
  while the production capture files kept their bytes. The latest published
  Codex source metadata yields a fresh limit with capture status `observed`.
- **Live delivery:** source commit `1c95f50af` reached production in one hold
  of the collection lock, and the guarded manual publication pushed snapshot
  `bd290250a` (collect, scrub, commit and publish ok in one attempt). Its
  capture recorded `automatic_success` and reset the failure count, and the
  next scheduled run's capture also succeeded. Pages serves the page, payload
  and dashboard byte-identical to that snapshot. The live page at 390 and
  1,440 px reads "Capacity fresh", with Claude's seven-day window and the
  Codex window both fresh, no overflow and no browser errors.

## ST-54 — Project links, producer revisions and operator spending records (2026-11-01)

- **As found:** 10 of 2,058 outcomes had a project association. The producer's
  receipts already carried full revisions, but only on `publication.result`
  (59 receipts, 25 outcomes); its ledger also held full candidate, base and
  integrated revisions for 61 implementation outcomes that its result and check
  receipts never sent. Seven canonical Project ids on 83 outcomes had no
  explicit link. Three of them each declare exactly one current repository whose
  checkouts resolve to a registered project or, for one, to a checkout that was
  not registered (its sessions sat in `ad-hoc`). Most other outcomes are review
  and capture work with no repository. The economics ledger held no cash entry and
  the subscription rate had no dates, so actual spending was unknown and no
  period estimate existed. The producer's review command was last used on
  2026-09-20; 1,803 of 1,804 delivered outcomes have no review verdict.
- **Repair:** anonymous candidate 10 (`proj-afe9ae6c`) registers that checkout
  and one producer candidate location of the same repository. Private
  `economics.project_links` link the three Projects; a declaration is a link only
  where the Project's declared repository and the checkout's own remote agree,
  never by name. The producer (a separate repository and release) now sends the
  full revision on result and check receipts; the revision is outside the
  receipt identity, so a redelivered event keeps one receipt, and earlier receipts
  are unchanged. Payment evidence from provider billing receipts entered the
  restricted ledger as Shared/Unassigned cash; dated subscription periods cover
  only the intervals the same evidence dates. No public schema, field meaning or
  page rendering changed.
- **Evidence limits:** one outcome filed under a Project before that Project
  dropped its second repository is now `shared`, because its own session ran in a
  checkout of the other repository; the link does not hide the conflict. Four
  Projects stay unlinked: their declared repositories have no local checkout, none
  is declared, or no Project record exists. Producer revisions apply to receipts
  written after its deployment. The ledger lacks every recurring payment that
  arrived without an emailed receipt, and two plan changes have no dated
  evidence, so the all-history and earlier comparison windows remain partial.
  Telemetry records no review verdict on the operator's behalf; acceptance stays
  unknown until the operator records one in the producer.
- **Verification:** isolated collections against a copy of the private state:
  exact associations rose from 10 to 71 and one became `shared`; the new
  anonymous project holds 11 sessions that previously resolved to `ad-hoc`; all
  328 closed-day history files and the five frozen loop datasets kept their
  bytes, and only current-date files changed. Cash reports per window match the recorded entries,
  a repeated record returns `already-recorded`, and cash stays out of every public
  output. The 7-, 30- and 90-day windows gain dated subscription estimates; the
  page payload already carried the undated current rate. The producer's new check
  failed against its previous writer, and its portable gate passed.
- **Live delivery:** the producer release was installed first through its
  verified code-only deployment; its earlier receipt files kept their bytes.
  Source commit `a014eebc7` and the private configuration then reached
  production in one hold of the collection lock, and the guarded manual
  publication pushed snapshot `e47b90c93` (collect, scrub, commit and publish ok
  in one attempt). Pages serves the page, both changed documents and the
  projects, outcomes, metrics and page-payload files byte-identical to that
  commit. The live store retains three links with 71 exact and 1 shared
  association, the new anonymous project holds 10 sessions, cash reports match
  the 26 in-period entries, and no cash value appears in a public file. The live
  page at 390 and 1,440 px in all four windows shows the dated estimate for 7,
  30 and 90 days, with no overflow or browser errors and focus restored after
  keyboard disclosure.
- **Operator dating:** the operator then supplied the missing rates and chose
  the billing receipts where they disagreed with the remembered dates. One
  plan change is dated by the credit arithmetic of two later receipts and the
  other by the first notice that confirms it, so the weeks before that notice
  may be understated. The operator's rate fills one undocumented interval, and
  a documented lapse is a zero-rate row rather than a gap. Every vendor-day
  since history began is now dated: the all-history window and the earlier
  90-day comparison window gain complete estimates, and the 7-, 30- and 90-day
  estimates are unchanged. Recurring payments without an emailed receipt are
  still absent from the ledger.

## ST-53 — Attribution boundaries, rewritten Git evidence and results context (2026-11-01)

- **As found:** the consumer reported the `remote` bulk bucket as `correlated`
  although each of its sessions is `unattributed`, and outcome association
  treated every resolved row as a project, so a remote-only session would have
  published `project_id: "remote"` (no public row was affected). Receipts report a
  passing check or an applied update as `succeeded`, which the adapter did not
  recognise: 76 passing checks and 480 applied updates counted as zero, so
  delivered-with-passing-checks could never exceed zero. A configured Git source
  stopped permanently at its first history rewrite; three of seven sources,
  including both obsidian-agent checkouts (a one-commit rewrite of `main` and a
  detached checkout), had been `retained-last-good` since 2026-10-12 with no
  doctor signal, which also blocked full-revision outcome joins. Recorded
  results showed bare counts without the catalog's required denominators,
  same-period investment or association coverage, and six `page` metrics had no
  rendering. Activity deltas compared the open collection date with a complete
  preceding day without saying so.
- **Repair:** bulk buckets no longer supply consumer project attribution or
  outcome association. `succeeded` joins the pass/applied vocabularies; other
  words keep their meaning, including `unknown` updates counted as failed. A
  rewritten source resumes from the common ancestor, or restarts its bounded
  backfill, reports `partial` `code_history_rewritten` for that collection, keeps
  every recorded revision and adds `source_coverage.rewrites_resumed`; doctor adds
  `code_sources`. The results row adds catalog-defined same-period investment,
  project association (new `economics_project_association`), review and check
  denominators, Git-source coverage, timed attention and dated subscription
  estimates when observed, and healthy period changes with their
  `economics_period_change` disclosure. `economics_effort_results`, omitted from
  the page since ST-48, is now classified machine-only. The catalog and the
  comparison note disclose the open date. OUTCOME_ADAPTER.md names the Telemetry
  and producer identity spaces.
- **Evidence limits:** 137 observed outcome-bound native sessions all resolve to
  `ad-hoc` because the producer runs them in workspace checkouts and job
  directories outside registered paths; seven canonical Project ids on 83
  outcomes have no explicit link. Most outcomes therefore stay Shared/Unassigned
  until the producer sends full checkout revisions or the operator records
  explicit `economics.project_links`. No reviews were recorded in the latest
  30-day period, cash entries are absent and the subscription rate is undated.
  Seventeen other page-surface catalog metrics (loop-window, scenario,
  attention-share, bucket and probe metrics) have had no page rendering since
  ST-48; restoring or reclassifying them is a separate decision.
- **Verification:** the full suite passes; the ten new or changed regressions
  failed against the previous source. Three isolated collections ran against a
  copy of the private state: the stalled sources resumed with 239 new revisions
  (212 obsidian-agent), no duplicate and every earlier row retained, then stayed
  current without repeating a resumption. Passing checks rose from 0 to 76,
  delivered-with-passing-checks from 0 to 36 and exact project associations from
  2 to 10. All 328 closed-day history files and the five frozen loop datasets kept
  their bytes; only current-date files changed. Doctor reconciliation, the
  twelve-dataset manifest, consumer, page and machine rows agree for the same
  generation ($9,304.45, 1,719 outcomes, 31 verified, 9 associated), and the
  consumer left the store unchanged. Real and 1,000-project pages (about 221 KB and
  224 KB) at 390 and 1,440 px have no page or card overflow, keyboard disclosure
  restores focus, detail contrast is at least 9.38:1 and no browser errors occur.
  These checks ran before activation.
- **Live delivery:** source commit `4d6849dc3` reached `main` by fast-forward
  under the collection lock, and the guarded manual publication pushed it with
  production snapshot `9d8b6c647` (collect, scrub, commit and publish ok in one
  push attempt). Pages serves `index.html`, `dashboard.js` and `metrics.jsonl`
  byte-identical to that commit. The first production collection with the new
  code changed only current-date history files; the three stalled Git sources
  resumed (`rewrites_resumed` 3) and the live consumer reports `remote` as
  `unattributed`. The live page at 390 and 1,440 px in all four windows has no
  overflow, restores focus after keyboard disclosure and shows no browser
  errors.

## ST-52 — A publication backlog could not drain on its own (2026-10-22)

- **As found:** `publish.py` pushed all of local `main` in one `git push` with
  a 60 s timeout. The pre-push guard scans every outbound commit. After an
  outage of several hours, 190 commits took 396 s to push, so every five-minute
  cycle failed with `git_timeout`, and each cycle added another commit. The
  backlog was cleared by hand with one catch-up push held under `collect.lock`.
- **Measurement:** the read-only guard was run at cron priority (`nice 10`, idle
  I/O) against the installed checkout. It took 5.0 s for 1 commit, 13.9 s for
  5, 27.6 s for 10 and 56.9 s for 20. That is about 2.5 s fixed plus 2.7 s per
  commit, so twenty commits already reach the timeout.
- **Design:** when local `main` is more than ten commits ahead and the remote is
  an ancestor, one run pushes only the oldest ten commits, with
  `git push origin <tenth commit>:refs/heads/main`. Each push stays at about
  30 s. Every accepted chunk advances the remote, so a later failure loses at
  most one chunk of work. Scaling the timeout instead was rejected for three
  reasons. The lock would be held for as long as the backlog took (7 to 9
  minutes for 190 commits, longer after a day). A late failure, repeated by
  each retry, would discard the whole scan. And the timeout would depend on a
  stored cost model that drifts with tree size and machine load. Zero, one, or
  up to ten outbound commits push `refs/heads/main` exactly as before.
- **Guard:** for a commit-id source, Git passes the id itself as the hook's
  local ref, so the main-only rule refused every chunk. The guard now accepts
  `main` or one of `main`'s own commits named by its full id. Fast-forward is
  still required, every commit from the remote to the chunk is still scanned,
  and a sibling commit, an abbreviated id, or a mismatched id is still refused.
- **Status:** a chunk records `partial` with `backlog_remaining` and keeps the
  last full success time, so publication stays due and freshness stays truthful.
  The Pages check targets the pushed chunk. `publish.py` exits 6, and the
  wrapper logs `publish=partial` with exit 0. Doctor names the remaining backlog
  under the existing age rule, and the consumer reports `partial` with the count
  in its detail. Draining runs at nine net commits per five-minute slot, so a
  190-commit backlog clears in about 1 hour 45 minutes.
- **Verification:** bare-repository fixtures cover chunk selection, a
  three-run drain to completion with the recorded status, doctor, consumer and
  due-slot reads, and unchanged single pushes for zero and one outbound commits.
  A fixture runs the real guard as the hook: the first chunk passes, and the
  next range, which holds a planted and later removed leak, is refused without
  reaching the remote. Guard unit tests cover the accepted and refused sources,
  and the wrapper fixture covers the `partial` stage. A mutation pass broke each
  part in turn (guard acceptance, ancestry check, chunk selection and offset,
  pushed source, recorded status, wrapper mapping, doctor detail) and also
  replaced the planted leak with harmless text; a test failed for each of the
  nine.

## ST-51 — Measurement producer: pricing, attribution, lineage, intent and freshness (2026-10-20)

- **Pricing coverage:** a read-only pass over the private store at generation
  6881 found 46.86B of 171.34B all-time tokens unpriced. Exact observed model strings without a row
  were `claude-opus-5-5`, `claude-fable-5-1`, `claude-opus-4-6`, `gpt-6.1-sol`,
  `gpt-6-astra`, `gpt-6-sol`, `gpt-6-luna`, `gpt-5.3-codex-spark` and
  `codex-auto-review`, plus 12.7B OpenAI tokens whose records name no model.
  Every rate was re-read from the official vendor rate cards on 2026-10-20.
  Seven new exact rows were added; every existing row was re-verified. The
  official `gpt-5.6-sol` standard rate is now lower than the August row, so the
  August row is kept under `superseded` with its original verification date;
  the official card publishes no effective date. The OpenAI card now lists
  distinct 30-minute and 12-hour cache-write rates, and Codex records do not
  report the duration, so those tokens stay unpriced (none were observed). Two
  models have no exact official row and remain unpriced with a named reason.
  Batch, flex, fast, regional and data-residency modifiers are not observed and
  are never applied. A same-generation simulation moves the all-time unpriced
  volume to 12.75B tokens and API-equivalent dollars from $91,448 to $96,017.
  Closed daily files keep their bytes; the changed recomputation becomes the
  existing current-day `coverage_correction`.
- **Attribution trace:** daily rows, sessions and project totals reconcile
  exactly for all 17 project/provider pairs (tokens, unpriced tokens and
  dollars) at generation 6878; 14,735 sessions versus 14,997 session-days is
  the documented measure difference. The suspected first-working-directory rule
  was checked: 79 sessions span several working directories and none crosses a
  project boundary under the current registry. One like-for-like example
  (`obsidian-agent`, Anthropic, 7 days): the whole-session window reads
  127,774,001 tokens and the daily UTC period 61,345,939; the 66,428,062
  difference is exactly the pre-period usage of 20 boundary-spanning sessions.
  Both are valid, differently based measures; no mapping defect was found and
  none was changed.
- **Calibration:** the live store holds no `forecast.admitted` or
  `forecast.observed` receipt, and the producer does not yet emit those kinds.
  No genuine frozen estimate exists, so no calibration is claimed or
  fabricated. The existing comparison logic already separates scope changes,
  late starts, partial capture, unpriced dollars and overlaps from error.
- **Freshness:** the consumer adds `freshness` with independent ages for
  provider observation, collection, local page payload, publication and the
  served-page check; browser adoption is reported as not observable. Doctor's
  Windows check stopped at the first mismatch. The installed tasks now launch
  through an additional credential-profile program and the continuity task
  still repeats every 30 minutes; doctor now reports
  `task_action_wrapped+continuity_interval_PT30M` instead of one generic
  mismatch. Neither installed task was changed.
- **Lineage:** the producer already sent `feature_id` and `milestone_outcome_id`
  on about 11,800 receipts, but the restricted allowlist discarded them. They
  are now retained privately with optional scope revision, supersession,
  research, `actor_origin` and `parent_intent_id` references. A malformed
  optional value is dropped instead of rejecting a receipt. Each receipt root is
  re-read once from its start to add only missing lineage keys; ids keep the
  replay idempotent and rejections are not counted twice. Against a private
  copy of the live store this restored lineage on 11,800 events with no new
  rejection, and a real six-feature milestone read back its attempts, settings
  changes, dispositions and once-only usage. The copy was deleted.
- **Trusted intent:** every live intervention command, including automated
  retirement and fan-out admissions, arrived without an origin and was counted
  as a human intervention. The existing count keeps its meaning and catalog
  caveat; additive `interventions_by_origin` and `authenticated_human_intents`
  count only producer-declared human commands, one per parent intent. Without
  origin evidence the intent count is unknown, not zero.
- **Weekly account:** the economics consumer adds a private
  `weekly_account` that separates operator-classified maintenance from goal
  execution, shows delivery, rework, recorded or unknown effort and trusted
  interventions, and names one deterministic next adjustment. The live
  account for 2026-10-13..19 shows no classified project, 144 intervention
  commands of unknown origin and no recorded timer effort; its first
  adjustment is to classify projects.
- **Verification:** focused fixtures cover official rows and long-context
  columns, unknown neighbours, subset semantics, unreported write duration,
  superseded rows, lineage privacy and backfill, trusted origin and fan-out,
  feature history and once-only consumption, the weekly account, freshness
  stages and doctor details. Release, live collection and served readback
  belong to the publication owner.

## ST-50 — A damaged HEAD was reported as a non-generated commit (2026-10-20)

- **As found:** the installed checkout's HEAD named a loose commit whose object
  file was empty. Collection kept succeeding every five minutes, but every due
  publication since 2026-10-17 01:07 UTC stopped at the generated-only commit
  with `collect_commit_failed`. Git compared the index with an unreadable tree,
  reported every tracked path as staged, and still exited zero, so the guard
  named the cause `staged_non_generated_content`. Doctor stayed silent on Git.
- **Repair:** `stability.repository_integrity` is a read-only HEAD commit/tree
  preflight returning only a fixed reason. The commit stage and `publish.py`
  refuse a damaged checkout as blocked `repository_integrity:<reason>` before
  staging, fetching or pushing; any Git stderr from the staged diff is treated
  the same way. `--commit-existing` records its own named outcome and exits 4.
  Publication records add `stage` and `detail`; the consumer adds `stage` and
  `detail_code` and repeats both in its `detail` text. Doctor adds
  `git_integrity` and names a failed or blocked publication even before any
  success. The wrapper logs every stage result separately.
- **Preservation:** the preflight never rewrites an object, ref or index. A
  damaged checkout is repaired only by its separately owned, preserved recovery;
  collection and last-good measurements continue meanwhile.
- **Verification:** fixtures reproduce the empty HEAD object and prove the
  object, ref, index and remote are unchanged; wrapper fixtures distinguish
  collect, scrub, commit and publish failures; a real-lock fixture shows that
  overlapping triggers neither collect nor commit twice.

## ST-49 — Native compaction accounting (expected behavior)

- **Expected result:** count a Codex compaction only when a `compacted` marker
  joins a `token_usage_record` by response identity within the same session.
  Duplicate responses/markers must count once, including across configured
  roots. Ordinary cumulative `token_count` summaries retain their existing event
  identities; repeating an unchanged counter at a later timestamp adds no usage.
  Equal-sized new turns with advancing counters still count. Legacy summaries,
  cumulative-only records and counter resets remain supported.
- **Preservation:** input plus output is measured usage; cached input and
  reasoning output remain subsets. Raw reported totals (including nonzero
  `last_token_usage.total_tokens` on zero-class placeholders) are metadata, not
  extra measured tokens. Missing response usage is unavailable evidence, not an
  observed zero. Unknown models remain unpriced and attribution stays qualified.
- **Incrementality:** a fresh parse and append/resume must agree. Persist only
  metadata needed to match responses/markers, including across incomplete tails.
  Version the Codex parser state so an available old cached file is re-read once
  through the existing transactional ingestion; retain last-good unavailable
  sources. Preserve byte boundaries, fingerprints and prefix attribution.
- **Boundary:** use the existing parser, observatory store and passive consumer.
  No new collection trigger, scheduler, ledger, pricing policy or public schema.
  Closed history remains byte-immutable; the existing output writer records
  retroactive disagreements as current-day `coverage_correction` entries.
  Qualification uses synthetic metadata only; source activation is separate.
- **Qualification plan:** fail the two bug regressions before source repair;
  check duplicate/reordered metadata, zero-class placeholders, legacy/reset
  counters, torn tails, parser-state upgrade, cross-root deduplication and passive
  consumer agreement. Then run unit discovery, scrub and one bounded seam review.
- **Repair:** per-file Codex parser version 1 re-reads older available state once
  without a store rebuild. Hashed session/response keys and allowlisted numeric
  metadata join compactions across append boundaries; ordinary response records
  are not a second charge beside their cumulative summaries. Unchanged counters
  and replayed summaries cannot mint usage or move the delta baseline backward.
  Missing compaction usage marks the source partial; an absent session remains
  not observed. The ordinary event-id formula is unchanged. Compaction response
  totals stay in private parser state; their SQL cumulative snapshot is null.
- **Activation interface:** the source owner can install the qualified source
  through the existing guarded delivery path, preserving the old checkout and
  local state. The next ordinary locked collection re-reads available older
  Codex parser states transactionally; a timeout rolls back that root and keeps
  last-good evidence. Unavailable roots retain their prior accounting until
  readable. Compare fresh-source totals, committed store observations and the
  same-generation read-only consumer before declaring the installed measurement
  repaired. Let the existing output writer report closed-date corrections; do
  not delete cursors, rebuild live state or rewrite closed history to activate.
- **Fail-first and review:** the 12 new parser/store regressions ran against the
  unchanged parser and failed with 21 assertions (including append subtests).
  The repaired parser then passed 48 focused tests. One bounded seam review
  covered private response identity, ordinary event compatibility, numeric-only
  retention, raw versus measured totals, cursor upgrades/rollback, prefix/tail
  boundaries and passive consumer reads. It added explicit replay-baseline and
  missing-evidence checks before the final required qualification.
- **Qualification correction:** the unchanged upstream dashboard test required
  seven project rows in a current window that contains five. Ranked projects
  follow the existing six-plus-Other maximum, so the test must bound both real
  and synthetic row counts without padding either input. Controlled empty,
  five-project and overflow fixtures will check exact row counts, Other membership
  and token/cost conservation. Fixed structural equalities and the existing
  payload, refresh, provider and UTC checks remain. This correction changes only
  the test and this note; parser/store source, production dashboard and generated
  data stay byte-identical to the first private candidate. Freeze the complete
  corrected tree before required unit discovery and scrub, and keep final test
  evidence outside Git with the earlier failure and candidate intact.
- **Delivery import boundary:** repository-owned `tools` helpers must resolve
  locally in a fresh interpreter even when an unrelated regular `tools` package
  is present later on `PYTHONPATH`. Make the local directory an explicit package
  without eager imports or import-path rewrites. A synthetic competing-package
  regression must fail before that repair and then verify local attention helper
  identity throughout the collector, store and passive consumer import graph.
  Classify the new package/test paths in the existing tracked allowlist. Freeze
  the corrected tree before required unit discovery and scrub with the competing
  runtime path present; preserve prior delivery failures and candidate commits.
  Accounting, dashboard, pricing, generated data and live state stay unchanged.

## ST-48 — Dashboard clutter and exposed display identities (2026-10-02)

- **Live review:** the default page foregrounded investment tables and an
  entirely unobserved attention panel, while activity charts were collapsed.
  Approved project names and anonymous codes repeated across charts and tables.
  Empty frozen-loop charts, per-card explanations, evidence legends, blank
  scenario inputs and repeated reconciliation badges added little value.
- **Presentation:** activity and exact API-equivalent cost now lead the page.
  Null cards, empty rankings, attention without timer/drop-off evidence, and loop
  history without records are omitted. Recorded successor results use a compact
  row, with their own closed UTC dates. A single lazy collection-health panel
  retains named checks and provider-root states. In-place minute refresh,
  allowance freshness, catalog help, UTC windows and dark-only styling remain.
- **Charts:** project and feature rankings use neutral aliases in labels,
  tooltips and accessibility text. Six rows plus the exact Other rollup remain.
  Trends retain at most 48 buckets, now with unit scales, grid lines and exact
  pointer/keyboard value inspection. Unknown values break a line; observed zero
  remains zero. Arrow/Home/End inspection uses one tab stop per series.
- **Consumer compatibility:** the collector, connectors, private configuration,
  pricing, public keys, schemas, catalog rows, payload contract and all machine
  dataset URLs remain unchanged. Display masking does not remove approved
  identities from those public surfaces. The scenario calculator's exported
  arithmetic remains available; its blank dashboard form is removed. Existing
  activity/evidence anchor URLs remain as aliases to the consolidated panels.
- **Recovery:** fifteen zero-byte Git objects, including the current commit,
  were reconstructed from the matching remote objects only after their Git
  hashes were verified. Empty originals and the recovery snapshot stay locally
  outside the tracked tree. No branch reset, history rewrite or hook bypass was
  used; Git integrity succeeds.
- **Verification:** all 299 standard-library/Node tests pass; source check,
  scrub, schema/store integrity and twelve-dataset reconciliation pass. All 208
  pre-existing closed history files and five frozen loop datasets retain their
  exact bytes. Real and 1,000-project pages at 390 and 1,440 px fit without page
  overflow; all four windows keep bounded rankings and at most 48 trend buckets.
  The scale payload is about 215 KB, below the 500 KB target. Empty cards stay
  absent, recorded zeros remain, and default health tables are unmaterialized.
  Keyboard help restores focus on Escape; chart arrow/End navigation exposes
  exact values. The inspected default desktop page fell from about 6,157 px to
  2,294 px, with visible n/a occurrences falling from 74 to zero. Collection-age,
  cadence and the pre-existing Windows task mismatch remain honest named states.
- **Live delivery:** source commit `8a90b9b` and production snapshot `9cd25c4`
  reached main by guarded fast-forward publication. Pages serves the revised
  charts and masked rankings. All four live windows at 390 and 1,440 px have no
  overflow or visible n/a placeholders, and no browser errors. The natural minute
  refresh adopted a newer snapshot while retaining the selected 30-day window,
  open health disclosure and focused final chart bucket with its new exact value.

## AE-01 — Attention Economics (2026-10-01)

- **Plan and interface:** [ATTENTION_ECONOMICS.md](ATTENTION_ECONOMICS.md) maps
  existing evidence, missing history, metrics, joins, context, reports and checks,
  and specifies the additive private consumer/producer interface.
- **Action:** collection now relates recorded five-mode human attention and
  exact API-equivalent investment to delivery, explicit human acceptance,
  conservative passing-check evidence, attempts/repairs/interventions and
  configured first-parent Git metadata. Equal closed UTC periods have coverage
  and qualified changes. Explicit cash, dated subscription estimates, receipt
  spans and human attention remain separate. Private append-only context/cash
  revisions and an offline report preserve provenance and effective dates;
  immutable daily report archives preserve earlier interpretations.
- **Privacy and attribution:** public project codes/approved labels and existing
  workspace joins retain exact/correlated/shared/unattributed distinctions.
  Session, outcome and revision unions deduplicate shared/copy evidence and keep
  Shared/Unassigned visible. Code scans are bounded and read-only; no content,
  filenames, authors or messages are collected. Private prose, identity, cash
  allocation, native revisions and source paths stay outside Git and exports.
- **Verification:** 296 standard-library/Node tests pass, with 23 economics
  cases covering missing/zero, partial comparisons, shared cost/remainders,
  cross-midnight attention, code-only projects, full-revision joins, duplicate
  checkouts, rewritten/offline sources, bounded backfill/rebuild retention,
  old-store read-only consumers, cash/subscription separation, context revisions,
  HTML escaping and immutable report archives. Source check, isolated normal
  collection, scrub, schema/store integrity, twelve-dataset manifest and seven
  reconciliation checks pass. All 204 pre-existing closed daily files retain
  their bytes; all five frozen machine datasets retain their bytes across
  repeated collection. A related repair prevents fresh provider metadata from
  repricing the retained historical loop attribution.
- **Browser checks:** real and 1,000-project fixture pages at 390 and 1,440 px
  have no page-level horizontal overflow. Project detail remains at most six
  plus other, trends at most 48, and drilldowns start collapsed. Metric help
  opens by keyboard, traps focus and restores it on Escape; table regions are
  keyboard scrollable. All four windows render and no browser errors occur.
  Muted text measures 8.16:1 against the lightest section background. The
  isolated real page is about 204 KB and the scale fixture about 163 KB, below
  the 500 KB target and 1 MB hard cap. Existing allowance, activity, frozen-loop
  and scenario features are preserved.
- **Evidence limits:** the inventory has no eligible completed attention
  intervals; one cancelled record cannot establish historical human hours.
  Usage starts in February, successor receipts in September, and configured
  code metadata in November of the prior year. Most receipts lack an approved
  project association or complete review/refinement capture. Undated configured
  subscription rates are not historical payments. Six private README context
  snapshots explain purpose, not operator priorities or present status. One
  configured Git source is unavailable. These limitations remain visible;
  available evidence cannot establish project worth, quality or productivity.

## ST-46 / ST-47 — Usage-left sidebar and five-minute publication (2026-10-01)

- **Mapped plan:** [CAPACITY_REFRESH.md](CAPACITY_REFRESH.md) records the two
  tasks, the collection/publication/browser dependencies and operational limits.
- **ST-46 action:** the fixed Usage left bubble now displays the existing
  Claude/Codex quota metrics in a compact panel. Short and long allowance windows
  remain distinct, with reset countdowns, observation ages, source disclosures
  and labelled stale/retained/unknown states. Historical activity and exact
  API-equivalent cost remain under the main-page UTC selector.
- **ST-47 action:** existing schedulers target five-minute collection/publication
  slots; visible browsers check each minute. The shared lock, low priority,
  zero-inference Claude capture, metadata privacy and guarded fast-forward
  publication remain. Slot comparison prevents collection duration from skipping
  the next publication. Marked log starts preserve the original 30-minute
  interpretation of earlier log history. This supersedes ST-45's browser cadence
  and the original half-hour/daily availability design below.
- **Verification:** 272 standard-library/Node tests pass, including slot
  boundaries, late completion, failure retention, scheduler inventory, legacy
  cadence and the bounded high-cardinality fixture. Required source probes,
  collection against isolated project-owned state, scrub, store/schema integrity
  and machine reconciliation pass. Only current-day history differs. Real-browser
  checks at 390 and 1,440 px show no horizontal overflow; observed zero and
  unknown are distinct, and all four bounded allowance windows fit. A newer
  generated payload was adopted by the natural minute timer with sidebar
  disclosure and quota-help focus preserved. Escape restores toggle focus, the
  navigation link reopens the panel, and date selection leaves capacity intact.
  Source age and reset crossing independently change freshness without inventing
  a refill. The deployment schedule is verified separately on the production
  installation; isolated doctor warnings identify its absent cadence log and the
  then-current half-hour production schedulers rather than hiding those states.
- **Live freshness repair:** quota observations captured in the same fractional
  second as the rounded collection start, or during later adapter reads, could
  be incorrectly marked future/stale. Production now evaluates capacity with a
  precise post-adapter clock while preserving the original accounting date and
  generated timestamp. The regression fixture reproduces both cases and still
  rejects genuinely future observations. Capture failure and reset rules remain.
- **Delivery evidence:** guarded production publication pushed `c1f9f607a1bb`;
  the first installed five-minute cron tick pushed `efe7710a2a1c` at 16:12 UTC.
  Live Pages served the new sidebar and minute-check copy. Integration preserved
  all eleven concurrent generated files before production collection.
- **Windows installation limit:** the existing continuity task's update returned
  Access is denied. Its 30-minute wake-up fallback is preserved, doctor reports
  the target mismatch, and the operator-only interval update is documented.
  Five-minute WSL refresh/publication does not depend on changing that task.

## FORECAST-001 — Selected-phase consumption and immutable calibration (2026-10-01)

- **Observation:** the local consumer exposed measured usage, outcome accounting
  and capacity, but no selected-phase forecast or preserved admission comparison.
  Legacy outcome history does not establish the complete scope of a milestone.
- **Action:** added the restricted `telemetry-forecasting-v1` capability, executable
  nested metadata schema, and a completed-phase median estimator. Implementation
  means the full milestone, features, verification and ordinary repair. Earlier
  research/planning is a separate union. Five machine-only catalog definitions
  own token, API-equivalent, unpriced, full-window allowance and error semantics.
- **Evidence preservation:** private `forecast.admitted`/`forecast.observed`
  receipts and retained quota observations use store schema 4. Frozen predictions
  are content-addressed; corrections append observation revisions. Native usage
  unions deduplicate parent/child turns and sessions and include attempts/repairs.
  Partial, correlated, stopped, changed, conflicting and overlapping evidence is
  excluded from completed calibration. Quota movement remains estimated even
  when an isolated same-account/window pair qualifies. Known competing local or
  imported usage disqualifies allowance attribution. Private rows never enter
  public outcome counts, page/machine values, closed history or portfolio exports.
- **Verification:** 268 standard-library/Node tests pass, including 23 forecasting
  cases covering later fitting changes with frozen earlier predictions, signed
  errors, revisions/replay/conflicts, zero versus absent, unpriced models, native
  union/repair, counter and quota resets, concurrency/imports, privacy sentinels,
  read-only/old-store consumers and rebuild retention. Node checks use the existing
  installed runtime; no dependency was installed. Source probe, an incremental
  collection against isolated project-owned validation state, scrub, schema/store
  integrity and machine reconciliation pass. Its compact payload is 109,533 bytes;
  only current-UTC-day history files changed. Doctor has no failing checks after
  migration; the isolated state has no collection-log cadence history.
- **Related repairs:** quality-window filtering now honors the consumer's supplied
  observation time. The scale fixture checks retained all-history shapes and
  bounded empty recent windows, so retired loop history is not required to invent
  current rounds. Existing numeric accounting and public contracts are preserved.
- **Delivery boundary:** [FORECASTING.md](FORECASTING.md) specifies the Console
  request, freeze-at-Go, participant union, result/revision and allowance-reference
  interface. Console producer/display integration is separate. The inspected live
  data has no phase observations/admissions or explicit account bindings on quota
  windows: the real consumer returns a named unavailable forecast, not a fabricated
  estimate. Fixture comparisons establish behavior, not live predictive accuracy.

## V5 finishing-pass register

### ST-39 — Cardinality made the dashboard and browser payload grow without bound

- **Observation:** the former page rendered project, date, model, spec, and
  round collections directly. Its 4,133,840-byte browser payload fed 7,155 DOM
  elements, 2,459 visible elements, and 20,935 normalized visible characters at
  rest; continued ingestion would keep increasing all four measures.
- **Evidence:** structural capture identified the ledger as the dominant
  surface. A high-cardinality fixture with at least 50 projects across 365 days
  reproduced the growth risk independently of the live store.
- **Action:** **fixed / consolidated** — the browser now receives four fixed UTC
  windows (7/30/90/all), top-six rankings plus one exact `other` rollup, and
  trends capped at 48 consecutive buckets. The six-section page keeps only
  headlines and charts open; bounded tables materialize only after an explicit
  disclosure. Window headline deltas use the immediately preceding equal-length
  UTC window; all-time names the absence of a prior retained window. The
  complete public rows remain in the unchanged machine tier.
- **Verifying check:** `tests.test_dashboard` proves the live and
  high-cardinality envelopes have the same surface signature, every ranking and
  trend respects its cap, overlapping page/machine values reconcile, and both
  fixture payloads remain below the 500 KB target and 1 MB hard limit. Browser
  verification at 390 px and 1,440 px records no page-level overflow.

Explicit surface decisions:

- `claude_quota_remaining_percent`, `openai_quota_remaining_percent`,
  `subscription_cost_per_accepted`, and `best_effort_unpriced_cost` are
  machine-only because they are local/stale-prone or estimates and must not be
  confused with exact API-equivalent spend.
- `duration_anomaly_count` is machine-only because the source count is lifetime
  and cannot be attributed honestly to a selected day window.
- `complete_project_rows`, `complete_round_rows`, and `raw_daily_activity` are
  machine-only because their cardinality grows; the page uses capped rankings,
  recent previews, and trend buckets while preserving every row in JSONL.
- The former overlapping usage, duration, model, test/error, judge, and time
  views are consolidated into one token/cost activity pair, one lifetime model
  ranking, one round-duration view, one outcome summary, and collapsed
  diagnostic/evidence tables. This removes redundant denominators without
  deleting any collector family or machine-tier field.

### ST-40 — Displayed metrics lacked one executable definition and independent math check

- **Observation:** formulas were scattered between Python, prose, and renderer
  labels. That made it possible for a plausible chart to disagree with the
  canonical rows, especially around token subsets, UTC boundaries, duration
  clamps, numeric rounds, and tail rollups.
- **Evidence:** an independent recomputation found four model-window mismatches
  in an otherwise matching 111-value sample and then attacked the known trap
  classes. Targeted fixtures exposed offset-date bucketing, top-N tail handling,
  duration anomaly, median bucketing, and numeric-order risks.
- **Action:** **fixed** — `metric_catalog.py` is now the single formula source;
  the generated `metrics.jsonl` and schema publish definitions, exact
  derivations, sources, caveats, units, and page/machine surface decisions.
  Dashboard disclosures render that catalog. Model composition is explicitly
  lifetime where daily model allocation is unavailable; daily/window metrics
  derive from canonical UTC rows; anomalies remain counted rather than silently
  discarded.
- **Verifying check:** bidirectional catalog/page completeness, exact-window
  page/machine reconciliation, UTC offset boundaries, cached/reasoning subset
  pricing, Anthropic token classes, unpriced models, numeric round order,
  anomaly clamps, and exact `other = total - top` fixtures pass. Final published
  values are checked by an independent code path rather than importing the
  collector.

### ST-41 — Repository hygiene checks were callable but not enforced by Git

- **Observation:** the allowlist, ignore probes, scrub, and noreply audit could
  all pass in CI or a manual run while a future staged blob or outbound commit
  bypassed them.
- **Evidence:** adversarial fixtures distinguish the worktree from the Git
  index, include symlink and UNC-shaped targets, and place a restricted blob in
  an outbound commit before deleting it in a later commit.
- **Action:** **hardened** — tracked `.githooks/pre-commit` and
  `.githooks/pre-push` delegate to `git_guard.py`. Pre-commit scans the staged
  snapshot and identity; pre-push scans the current public tree, ignore probes,
  ref policy, and every outbound object. Local `core.hooksPath` points to the
  tracked directory. Failures report only a path/object class and reason, never
  the matched value.
- **Verifying check:** planted staged and outbound violations are blocked while
  clean generated-only commits and main fast-forward pushes pass. Doctor checks
  the configured path and executable hooks; the hook tests pin local/state path
  blocking, `*.local.*`, must-ignore behavior, noreply identity, main-only
  fast-forward policy, and historical-blob scanning. The first real release
  exposed an over-broad scan of unchanged remote-baseline fixture blobs; the
  guard now scans every blob changed by each outbound commit while the final
  tree still receives a full scrub. A regression proves inherited baseline
  blobs do not block and an introduced-then-deleted leak still does. The same
  release exposed that the publisher's symbolic `HEAD` source conflicted with
  main-only enforcement; it now pushes the explicit local and remote main refs,
  with an actual pre-push-ref fixture preventing regression.

### ST-42 — Consumer and maintainer guidance had no single authority

- **Observation:** `AGENTS.md` described only machine consumption while the
  README duplicated a large, partly stale operating manual; Claude-specific
  entry guidance was absent.
- **Evidence:** the prior README described a free-form `From`/`Through` UI after
  the bounded 7/30/90/all design had replaced it, and governance requirements
  were split across prose rather than routed from one file.
- **Action:** **fixed** — `AGENTS.md` now has explicit data-consumer and
  maintainer/agent sections covering tiers, URLs, catalog, joins, caveats,
  invariants, runbook, approved configuration edits, extension contracts,
  retention, hooks, Git behavior, automation inventory, and exact removal.
  `CLAUDE.md` only points to that authority, and the README is a human
  quick-start with one authoritative link.
- **Verifying check:** the worked join executes against generated machine data;
  both governance files are manifest-classified and scrubbed; link and content
  checks reject duplicated Claude rules, a missing AGENTS link, or a README that
  reintroduces a second operating contract.

### ST-43 — Claude subscription quota required manual transcription

- **Observation:** the collector could age and publish a normalized local Claude
  `/usage` snapshot, but every new observation required a person to copy two
  percentages. That made the measurement path correct but not continuous.
- **Evidence:** Claude Code 2.1.209 accepts its built-in `/usage` command through
  print mode. Two controlled probes exited in under three seconds with zero
  turns, zero API-model duration, zero tokens, zero cost, no permission denial,
  and no transcript creation. The command refreshed Claude's authenticated
  structured usage cache; its write timestamp correctly remained unchanged
  during the five-minute cache-throttle interval.
- **Action:** **fixed / guarded** — each non-noop scheduled run now executes the
  built-in command once inside the existing lock. It bounds and discards command
  output after verifying the zero-inference sentinels, then reads only the
  allowlisted five-hour and seven-day percentages, reset timestamps, and cache
  timestamp. Failures preserve last-good data and record a safe status. Manual
  percentage entry remains available as a fallback.
- **Verifying check:** fixtures cover zero and null values, exact timestamp use,
  one-hour staleness, malformed/out-of-range cache fields, missing CLI, timeout,
  oversized output, any future model routing, last-good preservation, private
  sentinels, file permissions, exact command arguments, wrapper ordering, and
  doctor health. A minimal-`PATH` live capture, the natural 18:30 UTC cron tick,
  and the finished protected publish all recorded `automatic_success`; both
  local state files are mode 0600, and the publish finished zero.

### ST-44 — Remote main allowed force, delete, and merge-history mistakes

- **Observation:** local hooks required main-only fast-forwards, but GitHub
  reported no classic branch protection and no ruleset. A credential or machine
  bypassing the local hooks therefore retained broader remote authority.
- **Evidence:** the pre-change protection endpoint returned not found, effective
  rules were empty, Pages published from `main:/`, and the authenticated owner
  had repository-administration scope.
- **Action:** **hardened / direct-publish compatible** — classic protection now
  requires linear history, blocks force pushes and deletion, and applies to
  administrators. Required pull requests, reviews, status checks, signatures,
  deployments, and actor restrictions remain off, preserving the existing
  direct unsigned scheduler design.
- **Verifying check:** the protection readback reports administrator enforcement
  and linear history on, force/deletion off, and every intentionally loose gate
  null or false. A source commit and a generated-only production commit both
  pushed as ordinary guarded fast-forwards after protection was enabled; the
  latter passed Pages verification. Policy fields follow GitHub's documented
  branch-protection API: <https://docs.github.com/en/rest/branches/branch-protection>.

### ST-45 — Open dashboards retained the startup usage snapshot indefinitely

- **Observation:** successful half-hour collections advanced
  `data/telemetry.js`, but an already-open dashboard kept the object captured at
  startup. Its one-minute timer updated client-time age and capacity state only;
  usage, cost, windows, and generated time remained frozen until a manual reload.
- **Evidence:** file and HTTP browser traces made no snapshot request after the
  initial load. A cache-busted classic script loaded correctly in both modes,
  while a full-page reload destroyed disclosure, focus, scroll, and browser-only
  scenario state. Pages keys its bounded static asset cache by query string.
- **Action:** **fixed / bounded** — visible pages check only the same-origin
  compact snapshot at minute 05 and 35, after the expected collector slot. One
  in-flight, 15-second-bounded request uses an integer time bucket. Only a
  strictly newer schema-compatible envelope with the complete window contract
  is adopted; every other result retains last-good data. Adoption rebinds the
  selected window in place and preserves disclosures, browser-only form values,
  focus, scroll, and dialog state. No provider, model, API, third party, storage,
  `fetch`, XHR, service worker, or page reload is involved.
- **Verifying check:** pure helpers pin the `:05`/`:35` schedule, file and Pages
  subpath URLs, and monotonic validation. Real Edge passes under the local file
  protocol and HTTP prove that a newer injected snapshot changes rendered usage
  and generated time while the selected window, URL, five open disclosure states, focused
  control, exact scroll position, and browser-only inputs survive. Equal, older,
  incompatible, and blocked loads leave the rendered signature unchanged,
  remove the probe script, and report a named last-good state without console
  exceptions or horizontal overflow.

### ST-46 — A producer label halted the public tier while every health surface stayed green

- **Observation:** from 2026-09-09T03:30Z every collection failed at the public
  outcomes schema check (`schema_validation_outcomes_enum:environment`) because
  successor receipts carried a mixed-case environment label the adapter never
  validated. The public payload, machine tier and history froze at 03:00Z and
  each scheduled publish recorded `collect_failed`, yet the store had already
  marked each run `success` before the outputs were written, the doctor's
  publish check tolerated 28 hours of failure, and the new `outcomes` dataset
  was not even allow-listed for the generated-only commit. Separately, the
  retired governed loop's sources were still re-read every half hour, and
  deleting them would have emptied five published datasets.
- **Evidence:** the collection log and `publish-status.json` recorded the
  failures; a read-only simulation showed 11 of 20 public outcome rows failing
  the enum; `tracked_path_allowed("data/machine/outcomes.jsonl")` was false.
- **Action:** **fixed** — receipt environments are normalised and unknown
  values are the named rejection `environment_unknown`; public rows normalise
  already-stored labels without a store rewrite; `outcomes` is allow-listed and
  a test pins every `DATASET_NAMES` entry; a store run is `collected` until
  `write_outputs` succeeds and only then `success` (`failure` with a sanitized
  `outputs_failed:<code>` otherwise), so a consumer generation never advances
  past a broken public tier; the doctor gains `last_collection` and its publish
  check warns immediately on failure/blocked; `consumer_view` adds the additive
  `publication` and `collection` health objects; the three loop sources and the
  usage-derived round attribution serve a sanitized last-good snapshot whenever
  a live read is unavailable or would shrink (status `historical`), the store
  never deletes loop rows for an unavailable uncached source, the page marks
  sections 05/07 historical with the last collected date, and the generated
  commit subject reports sessions instead of loop activity.
- **Verifying check:** unit tests cover the mixed-case, unknown and
  already-stored labels against the public schema; the allow-list over
  `DATASET_NAMES`; run states before and after finalization through
  `collect.main` with a consumer view on each side; the doctor and consumer
  fixtures for a failed publication; and a three-collection freeze fixture whose
  loop datasets stay byte-identical after its roots disappear and after a
  partial deletion.

### ST-47 — A source push from another clone stopped the publication until someone rebased by hand

- **Observation:** this installation commits data several times a day, and its
  publisher accepted a diverged remote only when nobody had changed a source
  file on either side. One documentation or source commit pushed from another
  clone while a data commit was still unpublished therefore ended every later
  publication with `divergence_non_generated`. Collections went on, and nothing
  on the public page said why it stood still.
- **Evidence:** the collection log has it on 2026-12-30 (two publications) and
  again on 2027-01-01 (UTC), each time until the local data commits were rebased
  by hand.
- **Action:** **fixed** — each run first takes over what the remote has
  (`publish.py --update-source`, a fast-forward that Git refuses over a changed
  file) and goes on with the new version of its own script. When unpublished data
  commits exist, the publisher recreates the generated tree on the remote head,
  keeps every source file from there, moves index and worktree together with a
  two-tree merge and stays linear. Source committed here and never pushed is
  still refused, unchanged. Without an answer from the remote the collection goes
  on and the log says `source_update=degraded`.
- **Verifying check:** unit tests cover a foreign source push with added,
  removed and renamed files below unpublished data, the refusal for local source
  commits on both sides, a loose file in the way, another branch, an unreachable
  remote, loose data across a fast-forward, and the run script going on exactly
  once with the new version.

## V4 global rebaseline register

This section is the phase-ordered findings register for the machine-wide,
dual-environment observatory rebaseline. Evidence is added only after the
corresponding check runs; the earlier stability report remains below as the
pre-rework baseline.

| ID | Risk | Severity | Action | Verifying check |
|---|---|---|---|---|
| ST-31 | Provider activity outside the original loop scope was not represented as a canonical dataset. | high | **fixed** — one transactional SQLite store ingests four global roots and the loop layer. | Real four-root backfill, three metadata-only hand oracles, `quick_check`, rebuild, and 3-way reconciliation pass. |
| ST-32 | Equivalent working-directory forms could split one project or publish a private mapping. | high | **fixed** — canonicalization precedes longest-prefix registry matching; anonymous, ad-hoc, and remote identities are explicit. | UNC/drive/mount/case fixtures, real bucket counts, and the expanded repository scrub pass. |
| ST-33 | A stopped Linux VM could prevent its own cron scheduler from reviving collection. | high | **fixed** — two limited Windows tasks invoke only the wrapper; freshness plus the existing lock prevent stacking. | Both exact tasks queried; a triggered logon run reached WSL and a forced overlap returned zero as `lock_busy_noop`. |
| ST-34 | Machine consumers lacked a stable global contract and local full-fidelity query surface. | medium | **fixed** — eight public JSONL datasets plus schemas/manifest and an untracked local tier derive from the store. | Per-line validation, manifest hashes/counts, executed worked join, scrub, and store=envelope=machine totals pass. |
| ST-35 | Dual-drive growth and retention consequences were not measured together. | medium | **hardened / Tier B proposals only** — both drives and every named store are inventoried; real plans remain dry-run. | Selected-candidate metadata is unchanged; destructive behavior passes only against a marked fixture. |
| ST-36 | Repeated cumulative token snapshots inside one rollout collided during a real full rebuild. | high | **fixed** — same-file event insertion is idempotent, preserving one stable cumulative observation. | The first temporary rebuild failed before replacement; a regression fixture and the second 4m40s real rebuild pass. |
| ST-37 | The periodic Windows task inherited the default stop/do-not-start-on-battery policy. | high | **fixed** — both task definitions now opt out of battery suppression, and doctor validates actions, triggers, repetition, instance policy, and power policy from task XML. | The adversarial query exposed the mismatch; the replacement task, targeted rejection fixture, real XML query, and doctor all pass. |
| ST-38 | The local SQL runbook assumed the optional SQLite shell was installed. | medium | **fixed** — the machine contract now uses Python's installed standard-library driver and opens the store explicitly read-only. | The documented command executes on this host; a contract fixture pins `mode=ro` and rejects the absent shell dependency. |

### V4 completion evidence

The pre-rework envelope held 59 accepted rows, 539 rounds, 11.95% judge
acceptance, 48 accepted features, and a 4,318-test latest run. The finished
envelope held the same 59 accepted rows and 48 accepted features; the live loop
added exactly two rounds and a newer 4,324-test run while this pass ran. All 539
common round records have identical token, exact-dollar, unpriced, verdict, and
acceptance fields. No closed pre-existing history file changed bytes.

The canonical store currently represents 9,773 deduplicated sessions and more
than 805,000 unique usage observations across both providers and both host
environments. The real rebuild reparsed 6,221 WSL Claude files, 2,342 WSL Codex
files, 1,105 Windows Claude files, and 651 Windows Codex files. It completed in
4m40s at reduced CPU and idle I/O priority; the next incremental run completed
in 1m04s, leaving about 28 times the 30-minute cadence as headroom. The global
dashboard was exercised from `file://` at 1,440 and 390 CSS pixels with no
runtime errors or page-level horizontal overflow, visible keyboard focus,
numeric sorting, range recomputation, and all six section checks green.

Measured 2026-08-20 UTC. This is the public, sanitized evidence register through
the v4 global rebaseline. Raw machine paths, host identity, transcript content,
and credential-shaped values are deliberately absent.

## Headline

The collector now fails named-and-fast, resumes line-safely, rejects backward
clock movement, serializes runs without passing its lock into children, measures
its own cadence, and publishes through a bounded generated-only reconciliation
path. The dashboard exposes current data age, missed collection intervals,
doctor status, and a conservative disk-runway estimate without adding an alert
channel.

"Up all the time" on this host means: collect every 30 minutes while the WSL
distribution is running, catch up on distribution startup, make every observed
gap visible, and publish at least daily with bounded recovery. It cannot mean
collecting while Windows is powered off or while the WSL VM is not running.

Disk is not a present concern on either drive. The shorter conservative bound is
the Windows drive: about 415.8 GB free against a 33.3 GB/year provider-record
mtime-cohort bound, or about 12.5 years. The WSL filesystem has about 983.9 GB
free and more than 21 years against the comparable non-rotating bound. First-day
database imports and worktrees are reported separately rather than mislabeled as
durable growth.

## As-found baseline

- Repository: `main` at `681a047`, aligned with `origin/main`; only current-day
  generated telemetry was modified. No non-generated work was present.
- Schedule: two tagged cron entries existed. Neither used reduced priority and
  no reboot catch-up entry existed.
- Cadence: the available log showed successful starts from 10:03 through 11:30
  UTC with no interval over the 45-minute gap threshold. One manually induced
  lock-busy outcome was correctly non-destructive.
- Identity: repo-local and global Git configuration both used the same personal
  email address; all six reachable commits had that identity. The global value
  is outside this project's authority.
- Governed source A was clean. Governed source B had one pre-existing modified
  test file. Those are the before/after porcelain baselines.
- Closed daily history was hashed before work. Current-day files were excluded
  because they are designed to evolve during collection.
- The specification's claimed committed hostname exposure was not reproducible:
  the full reachable object scan and current tree contained no hostname key or
  value. The collector nevertheless now blocks that metadata class by schema and
  scrub policy.

## Findings register

| ID | Severity | Before-fix evidence | Resolution | Verification |
|---|---|---|---|---|
| ST-01 | correctness | A cached byte offset placed mid-line returned one of two valid later usage records. | **fixed** — offsets require a preceding line boundary plus a trailing-prefix fingerprint; invalid cursors reset once. | Mid-line, append, torn-tail, and immediate-cache-hit tests pass. |
| ST-02 | correctness | A corrupt or prior-schema scan cache could not prove that its offsets still named the same bytes. | **hardened** — versioned headers, atomic writes, structural doctor checks, and named rebuild reasons. | Corrupt-cache, header-drift, and one-time migration tests pass; three live v5 caches validate. |
| ST-03 | correctness | The same instant bucketed to different dates when the process `TZ` changed; a backward host clock could move behind the last successful collect. | **fixed** — all event/day/week bucketing is UTC and collection refuses backward time with `clock_skew`. | DST/environment-independence and skew-watermark fixtures pass. |
| ST-04 | availability | A slow or absent mounted corpus could consume the general source budget every half hour. | **hardened** — mounted sources have a five-second ceiling and a sanitized last-good projection. | Absent-corpus fast-fallback and captured-revision tests pass. |
| ST-05 | correctness | The structured `new_blocking` field is an array in real seals, but integer coercion made every count zero; 82 reasons also missed the legacy prose regex. | **fixed** — structured arrays are authoritative, with prose only for old records. Unknown models/vendors remain counted and unpriced. | Real distribution now spans 0–17 findings; structured-count and unknown-vendor parity tests pass. |
| ST-06 | availability | No reboot catch-up existed and data age was frozen at collection time. | **fixed** — one `@reboot` catch-up, reduced-priority cron, cadence parsing, gap records, and client-time age updates. | Minimal-environment forced run and the 12:00 UTC natural tick exited 0; scheduler doctor check and browser/structural strip checks pass. |
| ST-07 | availability | The prior shell lock descriptor could be inherited by a descendant after its parent died. | **fixed** — a Python supervisor owns a close-on-exec descriptor and launches children with closed FDs. | Busy-lock and parent hard-kill fixtures prove exclusion and immediate release. |
| ST-08 | availability | The publish path had no safe answer for remote divergence, transient pushes, or Pages lag. | **hardened** — fetch/reconcile, generated-only commit recreation, non-generated refusal, 0/2/5-second retry bounds, and out-of-lock Pages checking. | Local bare-repo fixtures cover both divergence classes and a three-attempt transient failure. Cron-like SSH auth and two real push/Pages cycles succeed. |
| ST-09 | automation | Schedule, caches, publish age, lock, schemas, pricing age, disk, clock, and tracked files required separate manual checks. | **fixed** — `collect.py --doctor` emits text and the same sanitized result enters `metrics.reliability`. | Doctor unit tests plus a real run cover every check. |
| ST-10 | hygiene | A disabled inline v1 renderer and unreferenced Python results/helpers remained after two rebuilds. | **fixed** — obsolete renderer, unused derived map/parameter, and orphaned fixture helper were deleted. | AST/reference scan reports no unreferenced production function; six sections and all metric families still render. |
| ST-11 | host conflict | Collector cost beside the live loop had not been bounded empirically. | **tested-solid** — the scan is read-only on governed stores, uses no source locks, has per-source budgets, and finishes far inside one cadence interval. | Real runs took 9.6–13.7 seconds and peaked at 506–845 MB RSS (about 3.0–5.1% of 16.6 GB). Cron uses `nice -n 10` and idle I/O class. |
| ST-12 | storage | Durable evidence, rebuildable caches, temporary worktrees, and unbounded accumulators had no shared owner/consumer record. | **hardened / proposed Tier B** — measured report and dry-run-default retention planner below; only seven obsolete project-owned caches were removed. | Real dry-runs left byte/mtime metadata unchanged; destructive behavior ran only on a marked fixture. |
| ST-13 | hygiene | Ignore rules covered only five narrow cases and there was no default-deny tracked manifest. | **fixed** — curated defensive ignores, `*.local.*` convention, exact tracked manifest, expanded scrub classes, and generated-only staging. | Manifest passes and fails on a planted stray; seeded secret/path/email fixtures block without echoing values. |
| ST-14 | hygiene | Commit author and committer metadata exposed a personal address. | **fixed** — repo-local identity uses the GitHub noreply address; global configuration is unchanged; the gated rewrite changed author/committer identity only. | Zero forks/PRs and one display author verified; backup bundle valid; 15 main commits and ordered trees identical before/after; remote and Pages verified. |
| ST-15 | correctness | Header drift, permission failures, numeric round order, unreadable provider snapshots, and live partial writes could have been hidden assumptions. | **tested-solid** — tolerant schema adapters and named source states already covered most cases; missing cases now have fixtures. | Full v1+v2+v3 suite exercises these fault classes without touching live producers. |

## Restart and availability design

The installed Linux schedule has exactly three tagged entries: half-hour refresh,
daily publish, and reboot catch-up. Every entry lowers CPU priority and selects
the idle I/O scheduling class. The same exclusive lock covers all three, so a
reboot catch-up and a half-hour tick may race safely: one runs and the other exits
with the named busy status instead of stacking.

The final dual-environment design also has exactly two limited, current-user
Windows tasks with the `agent-telemetry-` prefix. The logon task calls catch-up;
the periodic task calls refresh at an offset from the Linux half-hour ticks.
Each action is only `wsl.exe`, the named distribution, and the documented
wrapper. The wrapper obtains the common lock before testing its 20-minute
freshness watermark. A manual Task Scheduler run reached the WSL wrapper and
returned `fresh_noop` in under two seconds. With the lock deliberately held, a
second real task run returned `lock_busy_noop`; Task Scheduler recorded result
zero and no collector stacked. The Windows-launched child inherits nice level
10 and idle I/O priority.

Two consecutive natural post-change Linux ticks began at 13:00:01 and 13:30:01
UTC and each finished zero in 69 seconds. Cadence gaps remain public data, not
inferred coverage. Collection still cannot run while Windows itself is powered
off; on the next Windows logon the logon task supplies catch-up. The README
contains exact, reversible creation and deletion commands. This follows
Microsoft's distinction between WSL startup and Windows Task Scheduler triggers:

- <https://learn.microsoft.com/windows/wsl/wsl-config>
- <https://learn.microsoft.com/powershell/module/scheduledtasks/new-scheduledtasktrigger>

## Publication and self-observation

The publication state machine records `pending`, `success`, `failure`, or
`blocked` locally. A remote-only fast-forward is accepted; a local fast-forward
pushes normally; two generated-only lines of history may be recreated on top of
the fetched remote tree. Any divergent commit that touches source, documentation,
tests, configuration, or another non-generated path blocks publication. No force
push exists in the routine publisher.

Pages verification runs after the publication lock is released and checks both
HTTP 200 and the expected title with bounded polls. The reliability envelope and
dashboard carry the latest outcome, schedule gaps, data age, disk snapshot, and
doctor state without exposing paths or raw errors.

## Dead code and field contract

The deleted surfaces were:

- the superseded disabled inline dashboard renderer;
- an unused `by_spec` derivation that was built but never returned or consumed;
- an unused descriptor parameter in prefix accounting;
- an orphaned fixture helper.

The only metadata-field removal in this pass is the JUnit `hostname` attribute.
It was not consumed by a chart or documented metric and is machine identity, not
telemetry. A contract test compares the exact top-level keys under `metrics` to
the `README.md` data dictionary, preventing silent family loss. Generated data
remains schema version 2 because no documented metric semantic changed.

## Disk and retention report

Method: recursive byte inventory plus a 30-day mtime cohort. “12-month bound”
annualizes bytes touched within the observable window; it is an upper bound, not
a fitted growth model. A one-day-old rebuilt store or regenerated tier is marked
as first-day activity and is not added to the credible drive runway. Sizes use
decimal units.

| Store | Current | Growth/day upper bound | 12-month bound | Runway alone | Owner / consumer and trimming effect |
|---|---:|---:|---:|---:|---|
| Telemetry repository, including Git | 26.8 MB | 26.81 MB | 9.79 GB | 100.5 y | Collector/Git write; dashboard, agents, and Pages read. First-day project age makes this intentionally high. |
| Canonical SQLite store | 490.5 MB | 490.53 MB | 179.16 GB | 5.5 y | Collector writes; every derived layer reads. This is a first-day rebuild bound, not credible durable growth; the store is fully rebuildable. |
| Local machine tier | 10.0 MB | 9.95 MB | 3.63 GB | 270.7 y | Regenerated in place for local agents; restricted and untracked. |
| Acceptance seals | 876.6 MB | 40.30 MB | 14.72 GB | 66.8 y | Driver writes; independent verification and telemetry read. Permanent evidence; do not trim. |
| Candidate worktrees | 232.4 MB | 165.99 MB | 60.63 GB | 16.2 y | Driver/builders own active trees and remove merged worktrees. Rotating, not durable accumulation. |
| Broad test results | 135.5 MB | 27.02 MB | 9.87 GB | 99.7 y | Proof runner writes; telemetry reads. Deletion reduces reconstruction evidence. |
| Driver log | 2.21 MB | 2.21 MB | 0.81 GB | 1,221.0 y | Driver appends; queue history and telemetry read. Keep append-only. |
| WSL Claude transcripts | 666.0 MB | 22.20 MB | 8.11 GB | 121.4 y | Provider runtime writes; seal hashes and telemetry read. Deletion weakens verification. |
| WSL Codex rollouts | 1.079 GB | 34.52 MB | 12.61 GB | 78.0 y | Provider runtime writes; sole exact OpenAI attribution evidence. |
| Windows Claude transcripts | 1.000 GB | 27.36 MB | 9.99 GB | 41.6 y | Windows provider runtime writes; observatory reads over the mounted drive. |
| Windows Codex rollouts | 4.356 GB | 63.79 MB | 23.30 GB | 17.8 y | Windows provider runtime writes; the largest and fastest-growing provider store. |
| Recovery stores | 192.9 MB | 0.29 MB | 0.10 GB | >10,000 y | Operator recovery points. Delete only as coherent snapshots after a verified replacement. |

The previously verified identity chain remains the governing dependency: sealed
builder records contain prefix hashes into provider records, and rollouts are
the only exact OpenAI attribution evidence. Transcript or rollout deletion is
therefore not a free cache trim even though the canonical store is rebuildable.

The repository remains far below the 250 MB Git-maintenance threshold; ordinary
Git auto-maintenance remains sufficient.

### Verified retention and proposals

- **Telemetry store/tier — accepted:** rebuilding proves the SQLite store is
  reconstructible, while the local machine tier is regenerated in place. No
  scheduled retention is needed.
- **Worktrees — existing mechanism verified:** the owning finalizer removes an
  accepted row's worktree and merged branch. Held or active work remains by
  design. No external policy is proposed.
- **Seals and driver log — accepted unbounded:** evidentiary value outweighs the
  measured growth at current runway.
- **Test results — proposal:** the proof owner may consider a 90-day raw window
  only after adding a durable ingestion manifest and a reconstruction test.
  Until then, deletion would weaken the source series.
- **Suite temporary files — proposal:** the harness owner may clear files older
  than seven days after proving no active process references them. The measured
  saving is only 248,841 bytes, so urgency is effectively zero.
- **Provider records on both drives — accepted pending upstream
  compaction/archive:** do not delete merely by age. A safe future mechanism
  must preserve session identity, token totals, and every sealed prefix hash
  before removing originals. Windows Codex is the first store to revisit.
- **Recovery snapshots — proposal:** retain the current snapshot until a newer
  full restore is verified, then retire the old top-level snapshot as one unit.
  Never prune copied members by their preserved source mtimes.

### Retention planner evidence

`tools/retention.py plan` is dry-run by default. Real-path previews selected:

| Explicit store/window | Candidate files or units | Bytes |
|---|---:|---:|
| broad test results, 7 days | 0 | 0 |
| WSL Claude transcripts, 90 days | 0 | 0 |
| WSL Codex rollouts, 90 days | 5 | 9,343,507 |
| Windows Claude transcripts, 90 days | 0 | 0 |
| Windows Codex rollouts, 90 days | 97 | 25,314,083 |
| whole recovery snapshots, 30 days | 0 | 0 |

Before/after digests were identical for every stable store and for all selected
Windows Codex candidates; its full-root digest changed only because the live
provider appended to a current, non-candidate file during measurement.
Destructive mode requires a per-store selection, `--allow-tier-b`, `--apply`,
and the exact acknowledgment `I_UNDERSTAND_THIS_DELETES_SELECTED_FILES`. It was
exercised only against a marked fixture. A separate test proves a real-store
apply is refused without Tier B opt-in. The operator should review every printed
candidate; this project does not authorize deletion in another owner's store.

## Publication hygiene

The tracked-file manifest is default-deny: every source, test, document, tool,
configuration file, and generated-data pattern must be named before Git may
track it. `.gitignore` now covers the documented `*.local.*` convention,
environment files, logs/backups/editor residue, IDE state, provider-local state,
test artifacts, caches/locks, core dumps, and Windows interop residue.

The full reachable-history audit checks every blob plus author/committer
identity. The expanded UNC/path detector now classifies 12 old synthetic
scanner or fixture blobs: one reserved-domain fixture address and 11 constructed
path-shape examples. None is a real account, machine path, credential, phone,
hostname value, or local configuration value. The three local configuration
files have zero historical commits. These fixture-only findings remain because
the historical rewrite gate is closed; tests now construct equivalent probes
without making current public source self-match.

Repo-local commits now use the public noreply identity. The global identity is
unchanged and should be updated separately by the operator if that is their
desired default for unrelated repositories. The historical gate verified zero
forks, zero open pull requests, and one display author. A valid pre-rewrite
bundle named `history-before-noreply-20260820T120100Z.bundle` is stored under the
machine-local telemetry state directory. The rewrite preserved the count and
ordered tree hash of all 15 main commits and every local branch, then updated
remote `main` with force-with-lease. The post-update site returned HTTP 200 with
the expected title. The fixture-only historical findings remain, as required by
the closed identity-only gate.
