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
  `marker-execute`. **Such an org is a hard stop for this runbook:** it does not enter a lane-B cohort, and a cohort
  that finds one stops at step 0a or step 3 (below). It waits until the attestation builder is reviewed and on main.
  Orgs with no direct uploads are not affected.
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
- **Overlapping runs and idle checks (AGENTS.md).** The executor's protected window runs from its **first** action,
  the `BACKLOG_OPS_ORGS` write in step 0, through the FULL run, every later step, step 9's cleanup and the final
  read-back after it. Throughout that whole window, the executor records:
  - every run of `backlog-ops.yml` and `deploy-private-ingest-worker.yml`, dry runs included;
  - every write to the secrets and variables involved, against the writes it expects to make. These are
    `BACKLOG_OPS_ORGS` on both backlog environments, `PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS`,
    `PRIVATE_INGEST_S3_FENCE_MIRROR`, `PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER` and the `BACKLOG_OPS_REARM_*`
    expectation. Read their `updated_at` at the start, before and after each of its own writes, and at the end.

  The rules inside the window:
  - Before each dispatch, confirm both workflows are idle. Read server-side counts per status (`queued`, `waiting`,
    `pending`, `requested`, `in_progress`), each must be zero.
  - After the window, confirm that nothing it did not expect happened.
  - Any unexpected run or write, or any gap in that evidence, means **freeze and report**.

  These checks add to the single-dispatcher, concurrency and stop-list rules below and replace none of them.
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
- **Dispatch authority, for every dispatch, dry runs included.** Each dispatch in this runbook needs the executor's
  dispatch authority for that exact dispatch, under AGENTS.md "Owner authority". That covers every dry mode, both quiet
  runs, `verify-dry`, the ingest plans, and every write, deploy, variable and secret change.
  - Authority comes from a platform approval (`request_owner_approval`, filed by the executor and read back with
    `get_owner_approval_request` immediately before acting, its items matching the dispatch exactly), a
    delegate-marked approval, or the owner's own direct message.
  - When it rests on a platform approval, **its redemption must succeed** before the dispatch. A refused or
    unavailable redemption means stop and report. This runbook is stricter here than AGENTS.md's single-use allowance.
  - When it rests on a **delegate-marked approval**, the executor follows the platform's handling of the mark and its
    redemption must be **verified as succeeded** before the dispatch. The mark alone grants nothing; a refused,
    unavailable or unverifiable redemption means stop and report.
  - When it rests on the **owner's own direct message** to the executor (AGENTS.md "Owner authority", route 3), there is
    no request to redeem: the message itself is the authority, for exactly what it says.
  - Where the platform itself requires a platform approval for an action, only a platform approval satisfies it,
    whatever any message says; those gates are never met by a mark or a direct message.
  - "Redeemed successfully" in the per-step lines below means: redemption verified as succeeded for a platform or
    delegate-marked approval; not applicable to a direct owner message where AGENTS.md allows that route.
  - **Environment approval is separate.** The GitHub environment's protection (`session-schema-production`,
    `session-backlog-execute`, `private-ingest-production`) is approved on the run itself, after dispatch. It does not
    substitute for dispatch authority, and dispatch authority does not substitute for it.
- **Stop rule for every step.** A run that does not conclude `success`, a refused org, a moved `main` or a scope
  mismatch stops the cohort where it is.
  - Before the marker, a stopped org's uploads get a retryable 503 and the desktop keeps its batches.
  - Never remove a marker to undo anything.
  - To stop every org at once, write the deployment-wide `.stop.json` (decision 0005), which needs its own approval.

## The chain, per cohort

Inputs are the workflow's dispatch inputs, and `<sha>` is the frozen `main`. A confirmation is typed exactly as the
contract builds it (`docs/backlog-ops-workflow.md`, "Modes and order").

### 0a. Direct-upload check: HARD STOP

- Before step 0, exclude every org whose desktops already upload direct, meaning attempts waiting in its admission
  inbox for a marker. **If the cohort contains one, stop here.** Take the org out and build the scope without it. Do
  not run steps 0 to 9 for it. It waits for the attestation builder ("Release conditions").
- GAP: no mode on main reports per-org direct-upload attempts before the stop. Use the read-only inventory. Step 3 is
  the backstop: its `inbox_pending` is the same hard stop.

### 0. Scope

- **Mode and inputs:** none. Set `BACKLOG_OPS_ORGS` (the cohort, comma-separated lowercase UUIDs) on both backlog
  environments, the same value.
- **Dispatch authority:** for the secret write on both environments, with its redemption succeeded.
- **Who, and approval:** the executor. There is no environment approval: this is a secret write, not a run.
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
- **Dispatch authority:** for `backfill-dry` and, separately, for `backfill-execute`, each redeemed successfully
  before its dispatch.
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
- **Dispatch authority:** for the variable write, the plan and the deploy, each redeemed successfully before it.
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
- **Dispatch authority:** for this dry run, redeemed successfully before the dispatch.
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
  - **HARD STOP:** `inbox_pending` from direct-upload attempts waiting for the marker is the deadlock under "Release
    conditions". Do not go on to step 4 for this cohort. End this chain: roll the stop back as in step 2 (before any
    marker exists), or leave the orgs stopped. Exclude the org at step 0a, and start a new chain with a new scope and
    a new FULL.
- **Irreversible:** nothing. It writes nothing.

### 4. Catch-up: SQL to the S3 ledger, after the stop

`backfill-catchup-dry`, then `backfill-catchup-execute`.

- **Mode and inputs:**
  - `backfill-catchup-dry`: `sha`, `full_backfill_run=<FULL>`.
  - `backfill-catchup-execute`: `sha`, `dry_run`, `full_backfill_run`, confirmation
    `BACKFILL-CATCHUP-EXECUTE <sha> DRY <dry> FULL <full>`.
  - `t` (the FULL run's `created_at` minus 15 minutes) comes from the gate, never an input.
- **Dispatch authority:** for `backfill-catchup-dry` and, separately, for `backfill-catchup-execute`, each redeemed
  successfully before its dispatch.
- **Who, and approval:** the pinned dispatcher. The execute is a gated write in `session-backlog-execute`.
- **Read-back and pass:** all three sections `complete` with `failed` 0, and `revisions_since_ms` equal to the gate's
  `t`. **The 3-hour window starts at this run's `created_at`.** Steps 5 to 8 must fit inside it.
- **A new catch-up means a new export.** After ANY new `backfill-catchup-execute` (a rerun for `marker_sql_moved`, a
  pending control, or a lapsed window), repeat `export-execute` (step 5) before any drain. The drain binds a catch-up
  only with an export created after it. A new catch-up invalidates, for the drain and the marker:
  - every earlier `export-execute`;
  - the earlier `marker-dry`, whose `bound_runs` must name exactly the execute's catch-up. Repeat step 6, and step 7
    with a fresh quiet, if the markers are not yet written. A written marker stays and reports `present`;
  - any planned `drain-execute` that would bind the old catch-up or the old export;
  - the old 3-hour window, which is replaced by the new catch-up's.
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
- **Dispatch authority:** for `export-dry`, `drain-dry` and `export-execute`, each redeemed successfully before its
  dispatch.
- **Who, and approval:** the pinned dispatcher. The execute is a gated write: accepted sidecars and per-org
  completion.
- **Read-back and pass:** the export receipt has `failed = 0`, `fence_late = 0` and `orgs.incomplete = 0`. A nonzero
  `failed` is broken down in `failed_codes`, including `export_proof_mismatch` and `export_lock_lost`. The export
  refuses while the v2 claim-sessions reader gate is off (`export_claim_sessions_gate_off`).
- **Stop and rollback:** rerun the export. `export_lock_lost` is a hard stop. If the 3-hour window would run out
  before the drain, start over at step 4, then repeat this step: an export from before the new catch-up can no longer
  be bound by the drain.
- **Irreversible:** the sidecars and completion records it writes.

### 6. Marker dry run

`marker-dry`.

- **Mode and inputs:** `marker-dry`, `sha`, `backfill_run=<catch-up execute>`, `full_backfill_run=<FULL>`. No
  confirmation.
- **Dispatch authority:** for this dry run, redeemed successfully before the dispatch.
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
- **Dispatch authority:** for the quiet run and, separately, for `marker-execute`, each redeemed successfully before
  its dispatch.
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
- **Dispatch authority:** for each `drain-execute` (every slice) and for `verify-dry`, each redeemed successfully
  before its dispatch.
- **Who, and approval:** the pinned dispatcher. Gated writes in `session-backlog-execute`: the canonical layout, the
  index, re-arm and the `drained` markers.
- **Read-back and pass:**
  - The drain receipt exits 0, and with `verify_after` it shows `verified: true`.
  - `verify-dry` (`sha` only, read-only, in the dry environment): `verify.ok` true, `orgs_failed` 0.
  - The drain writes nothing of an org without a valid marker (`fence_authority_missing`), and nothing beside a live
    `.drain/lock.json` lease.
- **Stop and rollback:**
  - A rerun skips what earlier runs wrote, through the create-only `drained` markers.
  - If the window passes before the drain is done, start over at step 4: a new catch-up, then a **new
    `export-execute`**, then the drain. The new `drain-execute` binds the new catch-up and the new export. The old
    export is invalid for it. The marker already written stays, a no-op `present`.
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
- **Dispatch authority:** for the variable write, the plan, the deploy and the secret restore, each redeemed
  successfully before it.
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

## Dec 22 (historical only)

On Dec 22 a fence-authority marker was written by an operator on an owner decision, outside this workflow. That is
recorded here as history only. **It is not a path in this runbook**, and nothing in this runbook leads to it.

Any future exception would need its own separately reviewed, owner-authorized exception. That exception must
explicitly cover the failed quiet and the missing live proofs (the bound quiet observation and `marker-execute`'s live
stop re-proof right before the write). It is never part of this runbook's flow. Until the attestation builder is on
main, an org with direct-upload attempts stops at step 0a or step 3.

## Gaps on main, collected

1. No lane-B runner. Lane A's runner is empty-ledger only.
2. No tool writes or reads back the stop list or `BACKLOG_OPS_ORGS` for a lane-B cohort (steps 0, 2 and 9).
3. No mode reads the bucket policy or lifecycle, or checks Desktop compatibility (the release conditions).
4. No trusted direct-fence attestation builder. The quiet side is on 58a3e788, not on main. Orgs that already upload
   direct deadlock at quiet, a hard stop at step 0a or step 3.
5. No mode reports per-org direct-upload attempts before the stop (step 0a).
6. No mode binds an admission-quiet receipt to the catch-up (`backlog_ops_bound_admission_receipt`). The first quiet
   gates the catch-up only by the operator's reading.
7. No mode reads back the admission inbox emptying after the marker (8b).
8. No mode writes a buffered marker without a passing quiet. By design this runbook offers no exception (see "Dec 22
   (historical only)").
9. No cohort-level receipt (step 10).
