# Direct-S3: buffered orgs (lane B)

Moves orgs whose SQL upload ledger is **not** empty onto the direct-S3 path. This is lane B of the all-orgs plan:
about 131 orgs on the inventory of Dec 16. Lane A, the empty-ledger orgs, is
[direct-s3-empty-cohorts.md](direct-s3-empty-cohorts.md) and its runner. **The runner does not cover lane B**: its
`marker-dry` dispatches without `backfill_run` and dies unless the receipt shows `sql: empty`
(`scripts/ops/direct-s3-empty-cohort.sh`, `verify_marker`). A buffered org reaches its marker only through the full
chain below. Every step is an existing guarded run of `.github/workflows/backlog-ops.yml` or
`deploy-private-ingest-worker.yml`, dispatched by hand. Each run's own gate is authoritative: pinned dispatcher, exact
`main`, bound receipts, plan before deploy, and the tools' own proofs.

The sources, which win over this page wherever they disagree:
- `docs/backlog-ops-workflow.md`: "Modes and order", "The two-phase cutover", "The marker without the hold", "The
  live stop binding", "Org scope", "Gates", "Drain verification and recovery" and "Admission quiet";
- `src/session-ingest/backlog-ops.ts` (the contract) and `scripts/backlog-ops.ts` (the credential step);
- `docs/selfhost-composition.md`, "Stopping the Worker's HTTP admission for an org".

Org ids never go into this repository, a log line, a run input or Relay. Runs record only the scope id
(`orgs_<32 hex>`).

## Release conditions (all of them, before the first lane-B cohort)

- **Lane B's own direct-S3 STOP release.** The owner decided the release for cohort 1 at 06:31:59Z. It requires:
  - an admission-renewal read-back (`ingest-admission-renewal.yml`, mode `readback`, always allowed);
  - a read of the bucket policy and lifecycle;
  - Desktop compatibility, if the orgs have active users.

  That release covers lane A's cohort 1. **It does not cover lane B.** Lane B needs its own release, filed by its
  executor with `request_owner_approval`, naming the lane-B cohorts and the same three checks. GAP: no mode on main
  reads the bucket policy or lifecycle. GAP: no mode on main checks Desktop compatibility. Both are evidence gathered
  outside this repository.
- **The trusted direct-fence attestation, for orgs whose desktops already upload direct.** Their uploads wait in the
  admission inbox (`<root>/.admission-inbox/<org>/`) for the org's marker. A missing marker is an await-authority
  deferral that never dead-letters (`selfhost-admission.ts`, `AWAIT_AUTHORITY_CODES`). On main, `admission-quiet-dry`
  counts every untombstoned inbox object (`inbox_pending`). So the quiet never passes, `marker-execute` needs a passing
  quiet, and the marker never comes: a **deadlock**. The quiet side of the fix is on `review/pipeline3-quiet-direct-path`
  (58a3e788): it credits a handed-off direct attempt only under a trusted direct-fence attestation, and the marker
  handoff still needs a live deployment read-back. That branch is not on main. GAP: the attestation builder (a trusted
  source of the deployment read-back) is not written, so even with 58a3e788 on main such an org's quiet cannot reach
  `marker-execute`. See "Interim path" below. Orgs with no direct uploads are not affected.
- **Turns.** For every org listed on the stop list, relayhistory's `TURNS_WRITE_PATH` must be `neon` (unset). Turns
  and recovery have no direct path.
- **The stop-list mechanics from lane A**, all still required:
  - `PRIVATE_INGEST_S3_FENCE_MIRROR=on`, live since before any catch-up is dispatched;
  - `PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER=true`, deployed, which a marked org needs to leave the list;
  - `BACKLOG_OPS_CLOUDFLARE_READ_TOKEN` set on both backlog environments;
  - the `BACKLOG_OPS_REARM_*` expectation set from the deployed sweeper.

  See [direct-s3-empty-cohorts.md](direct-s3-empty-cohorts.md), "Before the first cohort".

## Cross-cutting rules

- **One scope at a time, across both lanes.** `BACKLOG_OPS_ORGS` is one secret, set to the same value on
  `session-schema-production` (dry) and `session-backlog-execute` (execute). It must stay unchanged from the FULL run
  to the drain. Lane A's runner owns that secret while a lane-A cohort is open (its host-wide `open-cohort`), so no
  lane-B chain may start, or run, while a lane-A cohort is open, and the reverse. A cohort has 1 to 64 orgs. Prefer
  small cohorts: the catch-up window is 3 hours (below), and the marker's layout check lists each org's whole
  admission directory.
- **One `main` sha per cohort, from the FULL run to the drain.** Every bound run must be at the same commit. Announce
  FREEZE ON at the FULL run and FREEZE OFF after the drain. FREEZE can last more than a day.
- **Clocks.** The gates enforce all of these except the 24 h stop rule, which they enforce only indirectly through
  FULL's 24 h binding:
  - FULL is bound under 24 h, by the catch-up, the export, the marker and the drain.
  - The stop deploy is bound under 24 h, by both quiet runs and by `marker-execute`.
  - The stop must take effect within 24 h of the FULL run's dispatch.
  - The catch-up is bound under 3 h, by `marker-execute` (`marker_deadline_passed`) and by every `drain-execute`
    dispatch.
  - The quiet run's last read must be at most 10 minutes old when the marker writes (`backlog_ops_bound_quiet_stale`).
- **Overlapping runs and idle checks (AGENTS.md).** The executor's protected window runs from its first protected
  action, the stop-list write, through its final read-back. Throughout it, the executor records every run of
  `backlog-ops.yml` and `deploy-private-ingest-worker.yml` and every write to the variables involved, against the
  writes it expects to make.
  - Before each dispatch, confirm both workflows are idle. Read server-side counts per status (`queued`, `waiting`,
    `pending`, `requested`, `in_progress`), each must be zero.
  - After the window, confirm that nothing unexpected happened.
  - Any unexpected run or write, or any gap in that evidence, means **freeze and report**.
- **Concurrency groups.**
  - Every backlog-ops run holds `guarded-session-schema-production`, so one backlog operation runs at a time, queued
    behind any schema apply.
  - Ingest plans, deploys and `marker-execute` share `private-ingest-production`, where a newly queued run cancels the
    pending one. Exactly one dispatcher dispatches into that group at a time.
  - After each run, list the deploy workflow's runs concluded `cancelled` and report them.
  - See `docs/backlog-ops-workflow.md`, "Exclusion with ingest deploys".
- **Who dispatches.** A pinned dispatcher (`khaliqgant` or `AgentRelayBot`), as both actor and triggering actor,
  first attempt only.
  - Dry modes run in environment `session-schema-production` and executes in `session-backlog-execute`; the
    environment is derived from the mode, never an input.
  - Ingest plans and deploys run in `private-ingest-production`.
  - Each run waits for its environment's approval. Every write and every deploy is a gated action under the
    platform's rules (`request_owner_approval`, read back by the executor). Dry runs are not gated.
- **Stop rule for every step.** A run that does not conclude `success`, a refused org, a moved `main` or a scope
  mismatch stops the cohort where it is.
  - Before the marker, a stopped org's uploads get a retryable 503 and the desktop keeps its batches.
  - Never remove a marker to undo anything.
  - To stop every org at once, write the deployment-wide `.stop.json` (decision 0005), which needs its own approval.

## The chain, per cohort

Inputs are the workflow's dispatch inputs, and `<sha>` is the frozen `main`. A confirmation is typed exactly as the
contract builds it (`docs/backlog-ops-workflow.md`, "Modes and order").

### 0. Scope

- **Mode and inputs:** none. Set `BACKLOG_OPS_ORGS` (the cohort, comma-separated lowercase UUIDs) on both backlog
  environments, the same value.
- **Who, and approval:** owner-approved secret write (a gated action).
- **Read-back and pass:** every later receipt's `scope` equals `orgs_<32 hex>`, computed as `backlogOpsScope` does.
  Confirm before starting that no lane-A cohort is open.
- **Stop and rollback:** restore the secret's prior value. Nothing has run yet.
- **Irreversible:** nothing.
- GAP: no mode on main writes or reads back this scope for lane B. Lane A's runner does it only for its own chain.

### 1. FULL ledger read, while the orgs are live

`backfill-dry`, then `backfill-execute`.

- **Mode and inputs:**
  - `backfill-dry`: `sha`.
  - `backfill-execute`: `sha`, `dry_run=<backfill-dry>`, confirmation `BACKFILL-EXECUTE <sha> DRY <dry>`.
  - Optional on both: `slots_read=org` and `slot_pace_ms`, sized so the sum over the scope fits the job's 355 minutes
    (`docs/backlog-ops-workflow.md`, "Pacing").
- **Who, and approval:** the pinned dispatcher. The dry run is approved in `session-schema-production`. The execute is
  approved in `session-backlog-execute` and is a gated write: fences, owner stubs and revision shards.
- **Read-back and pass:**
  - The receipt exits 0 with all three sections `complete`, and carries a `fingerprint`.
  - A user left `needs_review` keeps a section incomplete, which blocks every later execute until that user is
    resolved.
- **Stop and rollback:** rerun the FULL run. Its writes are monotone and idempotent, and the orgs are still live, so
  nothing needs undoing.
- **Irreversible:** the S3 fences, owner stubs and revision shards it writes stay. They are monotone and correct
  ledger state, never removed.

### 2. Admission stop, within 24 h of the FULL run's dispatch

- **Mode and inputs:**
  1. Add the cohort to the environment variable `PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS`.
  2. Run the `deploy-private-ingest-worker.yml` plan.
  3. After reviewing the plan (only the stop list changes), run the deploy.

  The deploy run is `stop_deploy_run` for every later step.
- **Who, and approval:** the single dispatcher of `private-ingest-production`. The variable write and the deploy are
  gated. Run the idle pre-check before writing the variable and before each dispatch.
- **Read-back and pass:**
  - The deploy succeeds, its `private-ingest-readback` artifact passes, and gradual deployment has finished.
  - The Worker logs show `error_code: http_admission_stopped` for the orgs' traffic.
  - The `INGEST_ADMISSION` queue is empty, with no dead-letter replay for these orgs.
  - SQL shows no new admission since the deploy (`docs/selfhost-composition.md`, step 2b).
  - Re-read the variable after the write. An edit by anyone else stops the run.
- **Stop and rollback:** before any marker exists, remove the cohort from the list and plan and deploy again, under
  approval. SQL admission resumes and the FULL run stays valid. Never empty the list: there is no operator unbind of
  the Worker's binding (see lane A, "The stop list never empties").
- **Irreversible:** nothing yet. Once the marker exists, removing an org needs `..._STOPPED_BY_MARKER=true` (step 9).
- GAP: no tool on main writes the stop list for a lane-B cohort. Lane A's runner does it only inside its own chain,
  which cannot reach a buffered marker. Edit it by hand with the same discipline as the runner:
  - write only from a successful read;
  - re-read its `updated_at` right before the write;
  - read it back after the write;
  - keep the pre-image.

### 3. Admission quiet, first observation: gates the catch-up

`admission-quiet-dry`.

- **Mode and inputs:** `admission-quiet-dry`, `sha`, `stop_deploy_run`, optional `quiet_seconds` (300 to 1800; empty
  means 600). No confirmation.
- **Who, and approval:** the pinned dispatcher, approved in `session-schema-production`. It is read-only and holds the
  guarded group for about `quiet_seconds` plus 2 to 3 minutes, at most 50.
- **Read-back and pass:**
  - The run is green only on `verdict: pass` with `stop_in_force: true`, `gate: quiet_observation`, and every
    `org_<i>` passing.
  - A pass is a point-in-time observation, not a fence.
  - Nothing binds this receipt (`backlog_ops_bound_admission_receipt`), so dispatch the catch-up only after reading it
    yourself.
- **Stop and rollback:**
  - A `claim_after_stop` or `inbox_pending` failure means the stop did not take, or uploads are still arriving.
    Recheck step 2.
  - For an org whose desktops upload direct, `inbox_pending` is the deadlock under "Release conditions". Take that org
    out of the cohort: new scope, new chain.
- **Irreversible:** nothing. It writes nothing.

### 4. Catch-up: SQL to the S3 ledger, after the stop

`backfill-catchup-dry`, then `backfill-catchup-execute`.

- **Mode and inputs:**
  - `backfill-catchup-dry`: `sha`, `full_backfill_run=<FULL>`.
  - `backfill-catchup-execute`: `sha`, `dry_run`, `full_backfill_run`, confirmation
    `BACKFILL-CATCHUP-EXECUTE <sha> DRY <dry> FULL <full>`.
  - `t` (the FULL run's `created_at` minus 15 minutes) comes from the gate, never an input.
- **Who, and approval:** the pinned dispatcher. The execute is a gated write in `session-backlog-execute`.
- **Read-back and pass:** all three sections `complete` with `failed` 0, and `revisions_since_ms` equal to the gate's
  `t`. **The 3-hour window starts at this run's `created_at`.** Steps 5 to 8 must fit inside it.
- **Stop and rollback:** rerun the catch-up, which restarts the window. Its writes are monotone.
- **Irreversible:** the same monotone ledger writes as step 1.

### 5. Export, with the accepted stages proven

`export-dry`, `drain-dry`, then `export-execute`.

- **Mode and inputs:**
  - `export-dry`: `sha`.
  - `drain-dry`: `sha`. Optional `max_objects`; `rematerialize=on` only for a recovery.
  - `export-execute`: `sha`, `dry_run=<export-dry>`, `backfill_run=<FULL>`, confirmation
    `EXPORT-EXECUTE <sha> DRY <dry> BACKFILL <FULL>`. The export binds the **FULL** run, not the catch-up, and must be
    created after the catch-up.
- **Who, and approval:** the pinned dispatcher. The execute is a gated write: accepted sidecars and per-org
  completion.
- **Read-back and pass:** the export receipt has `failed = 0`, `fence_late = 0` and `orgs.incomplete = 0`. A nonzero
  `failed` is broken down in `failed_codes`, including `export_proof_mismatch` and `export_lock_lost`. The export
  refuses while the v2 claim-sessions reader gate is off (`export_claim_sessions_gate_off`).
- **Stop and rollback:** rerun the export. `export_lock_lost` is a hard stop. If the 3-hour window would run out
  before the drain, start over at step 4.
- **Irreversible:** the sidecars and completion records it writes.

### 6. Marker dry run

`marker-dry`.

- **Mode and inputs:** `marker-dry`, `sha`, `backfill_run=<catch-up execute>`, `full_backfill_run=<FULL>`. No
  confirmation.
- **Who, and approval:** the pinned dispatcher, approved in `session-schema-production`. Read-only.
- **Read-back and pass:**
  - The receipt shows `sql: unchanged`, the `reshard` counts clean, and every org `ready` or `present`
    (`orgs_refused` 0).
  - Its `bound_runs` names exactly this catch-up and this FULL.
  - Note the receipt's `scope` id for the execute's ATTEST clause.
- **Stop and rollback:** each refusal is a closed code:
  - `marker_sql_moved` or `marker_sql_controls_moved`: rerun the catch-up, then this step.
  - `marker_controls_pending`: wait for the control to resolve, rerun the catch-up, then this step.
  - `revision_layout_incomplete`, `rearm_sweeper_org_not_covered` and the rest: see "The marker without the hold".
- **Irreversible:** nothing.

### 7. Admission quiet again, then the marker execute

`admission-quiet-dry`, then `marker-execute`.

- **Mode and inputs:**
  1. A fresh `admission-quiet-dry` on the same `stop_deploy_run`, created after the marker dry run.
  2. Within 10 minutes of its last read, `marker-execute` with:
     - `sha`, `dry_run=<marker-dry>`, `backfill_run=<catch-up>`, `full_backfill_run=<FULL>`;
     - `stop_deploy_run`, `quiet_run=<this quiet>`;
     - confirmation
       `MARKER-EXECUTE <sha> DRY <dry> BACKFILL <catch-up> FULL <full> STOP <stop> QUIET <quiet> ATTEST <scope id> worker_http_admission_off,control_mirror_on`.
- **Who, and approval:** the pinned dispatcher, the single dispatcher of `private-ingest-production`. The execute
  holds that group for its whole run, so run the idle pre-check right before it. It is approved in
  `session-backlog-execute` and is a gated write. Check both attested facts against the operator evidence before
  typing them: the stop and drained queue with turns on `neon`, and the mirror on since before the catch-up.
- **Read-back and pass:**
  - The receipt exits 0, `orgs_written` plus `orgs_present` equals the cohort size, `stop_in_force` is true, and there
    is no `reconcile_required`.
  - The receipt records the exact `stop_deploy_run` and `quiet_run`.
  - The protected job re-proves, right before the write: the live deployment, the scope on the live stop list, the
    mirror `on`, no later deploy attempt, and the quiet age.
- **Stop and rollback:**
  - A refusal before the write writes nothing. Rerun the quiet, then the execute, still inside the 3-hour window.
  - `marker_write_unconfirmed` or `marker_write_failed` does not mean the marker is absent. Rerun `marker-dry` to see.
  - `reconcile_required`: markers may exist. Rerun `marker-dry`, find what moved, and decide with the owner. Nothing
    removes a marker.
- **Irreversible:** **the markers.** They are create-only and permanent. From here, the S3 ledger admits these orgs,
  and the inbox attempts waiting on authority start to be admitted (step 8b).

### 8. Drain, and the post-drain read-back, within 3 h of the catch-up

`drain-execute`, then `verify-dry`.

- **Mode and inputs:**
  - `drain-execute`: `sha`, `dry_run=<drain-dry>`, `backfill_run=<catch-up>`, `full_backfill_run=<FULL>`,
    `export_run=<export-execute>`, and `verify_after=on` for an unbounded drain. Confirmation
    `DRAIN-EXECUTE <sha> DRY <dry> BACKFILL <catch-up> FULL <full> EXPORT <export> VERIFY_AFTER`.
  - `verify_after` is refused with `max_objects`. When draining in slices, every slice is dispatched while the
    catch-up is under 3 h old, and you run `verify-dry` after the last slice.
- **Who, and approval:** the pinned dispatcher. Gated writes in `session-backlog-execute`: the canonical layout, the
  index, re-arm and the `drained` markers.
- **Read-back and pass:**
  - The drain receipt exits 0, and with `verify_after` it shows `verified: true`.
  - `verify-dry` (`sha` only, read-only, in the dry environment): `verify.ok` true, `orgs_failed` 0.
  - The drain writes nothing of an org without a valid marker (`fence_authority_missing`), and nothing beside a live
    `.drain/lock.json` lease.
- **Stop and rollback:**
  - A rerun skips what earlier runs wrote, through the create-only `drained` markers.
  - If the window passes before the drain is done, start over at step 4: a new catch-up, then export, marker-dry and
    drain. The marker already written is a no-op `present`. A new `drain-execute` must bind the new catch-up.
  - `missing` with stages already drained: use `rematerialize=on`, after checking with `verify-dry`.
- **Irreversible:** the canonical bytes and the `drained` markers.
- **Pacing:** marking and draining orgs with large sessions can flood the indexer. Watch its queue depth between
  cohorts.

### 8b. The admission inbox (orgs with direct uploads)

- No backlog-ops mode drains the admission inbox. The hosted async consumer admits each waiting attempt once the
  org's marker is valid; with await-authority on, an org probes once per 60 s.
- GAP: no mode on main reads back that a marked org's admission inbox has emptied. `admission-quiet-dry`'s LIST is
  the nearest read, but it is bound to the stop being in force and to a stop deploy under 24 h old.

### 9. Leave the stop list, then clean up

- **Mode and inputs:**
  1. Remove the cohort from `PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS`, then run the ingest plan and deploy.
  2. Afterwards, restore `BACKLOG_OPS_ORGS`.

  Remove the cohort only with `..._STOPPED_BY_MARKER=true` deployed, and only if at least one other org stays listed.
- **Who, and approval:** the single dispatcher. Gated: a variable write, a deploy and a secret write.
- **Read-back and pass:**
  - The deploy's read-back passes.
  - The marked orgs' signed uploads are admitted through S3.
  - The variable read back shows the cohort removed, and nothing else changed.
- **Stop and rollback:** a failed unstop leaves the cohort stopped. That is safe, because the markers carry the stop.
- **Irreversible:** nothing beyond the markers.
- GAP: no tool on main performs the lane-B unstop or cleanup. Lane A's `unstop-plan` requires its own chain's
  empty-ledger `marker-execute`.

### 10. Receipt

- The cohort's record is the set of run receipts: FULL, catch-up, both quiet runs, export, marker-dry,
  marker-execute, drain (and `verify-dry`). Add the deploy read-backs, the stop-list pre-images and read-backs, the
  idle checks and the cancelled-run post-checks, all counts only.
- GAP: no mode on main builds a cohort-level receipt binding these together. Keep them with the executor's report.

## Interim path for orgs that already upload direct (owner-gated exception, not a default)

Until the attestation builder exists, such an org cannot pass step 7. The only way through is the exception used on
Dec 22: **an operator writes the org's fence-authority marker by hand, on an explicit owner decision**.

- File it with `request_owner_approval`. Name the exact action (marker writes for a named scope id and org count), the
  conditions, and the stop criteria. Read the decision back before acting. A leader's decision never substitutes for
  it.
- **What it gives up:** `marker-execute`'s bound quiet observation and its live stop re-proof right before the write.
- **What still applies:**
  - steps 1 to 6, with a passing `marker-dry` (`orgs_ready`) inside the catch-up's 3-hour window;
  - the stop and mirror evidence;
  - the drain (step 8), which still requires a valid marker.

  Record why the quiet could not pass (`inbox_pending` from waiting direct attempts) with the evidence.
- GAP: no mode on main writes a buffered marker without a passing quiet. This exception runs outside
  `backlog-ops.yml`, so none of the workflow's gates apply to that write.

## Gaps on main, collected

1. No lane-B runner. Lane A's runner is empty-ledger only.
2. No tool writes or reads back the stop list or `BACKLOG_OPS_ORGS` for a lane-B cohort (steps 0, 2 and 9).
3. No mode reads the bucket policy or lifecycle, or checks Desktop compatibility (the release conditions).
4. No trusted direct-fence attestation builder. The quiet side is on 58a3e788, not on main. Orgs that already upload
   direct deadlock at quiet.
5. No mode binds an admission-quiet receipt to the catch-up (`backlog_ops_bound_admission_receipt`). The first quiet
   gates the catch-up only by the operator's reading.
6. No mode reads back the admission inbox emptying after the marker (8b).
7. No mode writes a buffered marker without a passing quiet (the interim path).
8. No cohort-level receipt (step 10).
