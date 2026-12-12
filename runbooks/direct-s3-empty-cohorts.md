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

## Ownership of shared settings

`PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS` and the `BACKLOG_OPS_ORGS` secrets are shared. While cohorts run, only
this runner, on ONE executor host, edits them:

- a host-wide lock (`.lock`) serializes invocations;
- `.backlog-ops-orgs-owner` records which scope and sha the secret holds; `scope` refuses while another scope holds
  it, and `cleanup` deletes only its own;
- the stop list is rewritten from a successful read (a failed read stops; it is never treated as empty), its
  pre-image kept as `stop-list-before-add|remove`, and read back after the write: anything but exactly the written
  value stops the run (a concurrent writer). Hand edits of either setting during a cohort are not allowed.

## Stop rules

- Any run that does not conclude `success`, any refused org, `sql` other than `empty`, a scope mismatch or a moved
  `main`: the script exits nonzero. The cohort stays where it is. A stopped org's uploads get a retryable 503, and
  the desktop keeps its batches.
- `marker_sql_not_empty` for an org means it is not empty-ledger after all (it uploaded since the inventory). Take it
  out of the cohort (new scope id, rerun from `scope`) and move it to the buffered lane.
- Never remove a marker to undo. To stop everything, write the deployment-wide `.stop.json` (decision 0005), which
  needs its own approval.

## Approvals

Under the platform's rules, each production step needs Khaliq's OK: `scope`, `stop-deploy`, `marker-execute`,
`unstop-deploy` and `cleanup`. The plans and dry runs are read-only. Pace cohorts on the indexer queue depth:
marking an org with large sessions can flood it (Rebel, Dec 8).
