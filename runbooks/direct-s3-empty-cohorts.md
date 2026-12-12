# Direct-S3: empty-ledger cohorts

Moves orgs whose SQL upload ledger is empty onto the direct-S3 path, up to 64 orgs per cohort, with
`scripts/ops/direct-s3-empty-cohort.sh`. It automates the C1 lane of the all-orgs plan (decision 0005 rollout step 4;
`docs/backlog-ops-workflow.md`, "The marker without the hold" and "Admission quiet"). Buffered orgs need the full
chain (FULL, catch-up, export, marker, drain) and are not covered here.

The script only chains the existing guarded workflows. Every production step is still the workflow's own gate:
pinned dispatcher, exact `main`, bound receipts, plan-before-deploy, and the marker tool's own proofs. It adds the
checks between steps and stops on the first failure.

## Before the first cohort

- **Dispatcher.** `gh` must be authenticated as a pinned dispatcher: `khaliqgant` or `AgentRelayBot`
  (`src/hoopdb/schema-release-contract.ts`). Otherwise the gates refuse every run.
- **`PRIVATE_INGEST_S3_FENCE_MIRROR=on`** on `private-ingest-production`. This is what the marker's
  `control_mirror_on` attestation asserts.
- **`PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER=true`**, deployed, and **only after** the srv-writer
  marker-read grant (`3f2c566b`, T1032) is applied and verified with `simulate-principal-policy`. Without the grant,
  every org's signed uploads 503. Without the flag, a cohort can't leave the stop list, and the list is capped at
  about 5 KB (about 120 orgs). `preflight` warns, and `unstop-plan` refuses, while the flag is off.
- **Cohort file.** One lowercase org UUID per line, 1 to 64 lines, mode `0600`, on the dispatcher's host only. Build
  it from the read-only inventory as orgs that are empty and unmarked. Org ids never go on Relay, into a log line or
  into this repository. The scope id (`orgs_<32 hex>`) is computed exactly as `backlogOpsScope` does.
- **Freeze.** `main` must stay at the cohort's sha from `stop-plan` through `unstop-deploy`. Announce FREEZE ON/OFF.

## Phases (one invocation each)

```
S=scripts/ops/direct-s3-empty-cohort.sh; C=<cohort file>; SHA=<main sha>
$S preflight      $C $SHA
$S scope          $C $SHA                # BACKLOG_OPS_ORGS on both backlog environments
$S stop-plan      $C $SHA                # WRITES the stop-list variable (cohort added), then the ingest plan
$S stop-deploy    $C $SHA <plan run>     # after reviewing the plan: only the stop list changes
$S quiet          $C $SHA <deploy run>   # admission-quiet-dry: a quiet OBSERVATION, not a fence
$S marker-dry     $C $SHA                # refuses unless sql=empty and every org is ready/present
$S marker-execute $C $SHA <dry run>      # EMPTY-LEDGER ATTEST <scope> worker_http_admission_off,control_mirror_on
$S unstop-plan    $C $SHA                # WRITES the stop-list variable (cohort removed; the marker now carries the stop)
$S unstop-deploy  $C $SHA <plan run>
$S cleanup        $C $SHA                # BACKLOG_OPS_ORGS removed
```

Each phase keeps the run's log and receipt under `~/.agent-tmp/direct-s3-cohorts/<scope>/<sha>/` (mode 0700) and
appends to `journal.txt` there; the journal holds counts only. `chain` there binds the phases: each records its run
id once, and a later phase refuses unless its argument is exactly that recorded id and the earlier receipts still
verify (same scope, same sha). Starting over at a new `main` sha starts a new chain.

## Single executor and the open cohort

GitHub variables and secrets have no compare-and-set, so exclusive ownership cannot be enforced in GitHub. The
runner therefore runs on ONE designated host only: set `DIRECT_S3_EXECUTOR_HOST` to that host's short name
(`hostname -s`); on any other host every phase refuses. The executor today is pipeline-3's host (the AgentRelayBot
dispatcher). On that host, fixed state under `$HOME/.agent-tmp/direct-s3-executor/` (independent of
`DIRECT_S3_STATE`) serializes everything:

- `lock`: an atomic `mkdir` lock held by every invocation;
- `open-cohort`: the one open cohort (scope, sha and chain). `scope` opens it only when no cohort is open (or the
  open one's chain recorded `cleanup`); every mutating phase requires it to be this chain; `cleanup` records
  `cleanup=1` and then frees it, so an interrupted release still leaves a closed chain that frees the slot.

`PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS` and the `BACKLOG_OPS_ORGS` secrets are edited only by this runner on the
executor while a cohort is open; hand edits are not allowed. As detectors of any outside edit, the stop list is
rewritten only from a successful read, its `updated_at` is re-read right before the write (an edit since the read
stops the run), and the value is read back after the write (a later edit stops the run). The pre-image is kept as
`stop-list-before-add|remove`.

## Replays and interrupted phases

Before any side effect a phase records its intent in `chain`; when gh reports the run a dispatch created, its id is
recorded at once (`<key>_dispatched`). A phase whose result is already recorded refuses before acting. A phase whose
intent has no result refuses until it is reconciled with `record <key> <run id|none>`:

- if the attempt's run id is known, only that run can be recorded (verified, awaited, receipt-checked), never `none`;
- otherwise, if no run of that workflow with that phase's title exists since the intent (minus 60 s for clock skew),
  only `none` is accepted and the phase can run again;
- otherwise the attempt is ambiguous (stop and unstop plans share a title): nothing is adopted on inference. A human
  checks the run's inputs in GitHub and adopts it with `DIRECT_S3_ADOPT_CONFIRM='ADOPT <scope> <sha> <key> <run id>'`.
- `scope_set` and `cleanup` are idempotent: `record scope_set none` / `record cleanup none` clear the intent and the
  phase reruns (a partial secret write, or a lost response after the deletes). `cleanup` also aborts an open cohort
  whose `scope` never completed.

After `cleanup` (complete or aborted) the chain is closed and every phase but `preflight` refuses; a successor's
open cohort is never touched by it.

## Binding the attestations

`marker-execute` attests `worker_http_admission_off,control_mirror_on`. Before it dispatches, the runner requires:

- the latest quiet run (`quiet` may be re-run until the markers are written) to have passed for every org with
  `gate` `quiet_observation`, `stop_deploy_run` equal to this chain's stop deploy, `stop_in_force` true (its
  credential step read the live Worker's deployment, version and stop list), and `summary.stop_at` equal to the live
  readback `createdOn` from that deploy's log;
- that quiet run to be at most `DIRECT_S3_QUIET_MAX_AGE_SECONDS` (default 1200) old, so after an approval wait run
  `quiet <stop deploy run>` again;
- no ingest deploy run of any status after the stop deploy (the workflow can change the Worker before it fails);
- `PRIVATE_INGEST_S3_FENCE_MIRROR` `on` and unchanged since before the stop deploy was created, and every cohort org
  on the live stop list.

Receipts are checked against the canonical `backlog-ops-receipt/v1` envelope: `contract`, `mode` (the workflow
mode), `sha`, `run`, `scope`, `exitCode` 0 at the top, and the tool's counts under `summary`.

## Stop rules

- Any run that does not conclude `success`, any refused org, `sql` other than `empty`, a scope mismatch or a moved
  `main`: the script exits nonzero. The cohort stays where it is. A stopped org's uploads get a retryable 503, and
  the desktop keeps its batches.
- `marker_sql_not_empty` for an org means it is not empty-ledger after all (it uploaded since the inventory). Take it
  out of the cohort (new scope id, rerun from `scope`) and move it to the buffered lane.
- Never remove a marker to undo. To stop everything, write the deployment-wide `.stop.json` (decision 0005), which
  needs its own approval.

## Approvals

Every phase that writes production state or deploys needs Khaliq's OK under the platform's rules:

- `scope`: opens the cohort and writes the `BACKLOG_OPS_ORGS` secrets;
- `stop-plan`: **writes** the stop-list variable (the plan run itself is read-only);
- `stop-deploy`: deploys the ingest Worker;
- `marker-execute`: writes the markers;
- `unstop-plan`: **writes** the stop-list variable;
- `unstop-deploy`: deploys the ingest Worker;
- `cleanup`: deletes the secrets and closes the cohort;

Only `preflight`, `quiet` and `marker-dry` are read-only (`record` adds no write of its own). Pace cohorts on the indexer queue depth: marking an org
with large sessions can flood it (Rebel, Dec 8).
