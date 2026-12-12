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

`PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS`, the `BACKLOG_OPS_ORGS` secrets and `DIRECT_S3_COHORT_CLAIM` are shared.
Only the runner holding the claim mutates them; hand edits of any of them while a cohort is open are not allowed.

- **The claim** is the variable `DIRECT_S3_COHORT_CLAIM` on `private-ingest-production`, value `<scope>/<sha>/<nonce>`.
  `scope` takes it only when it is empty, waits `DIRECT_S3_CLAIM_SETTLE_SECONDS` (default 5) and re-reads it, so a
  racing claimant loses before any secret is written. Every mutating phase re-checks that the claim is still this
  chain's; `cleanup` releases it. Because it lives in GitHub, a second host or state root cannot take or mutate an
  open cohort. A local lock (`.lock`) additionally serializes invocations on one host.
- **The stop list** is rewritten from a successful read (a failed read stops; it is never treated as empty). Its
  `updated_at` is re-read right before the write and must be unchanged (an edit since the read stops the run), and
  the value is read back after the write and must equal exactly what was written (a later edit stops the run).
  GitHub variables have no compare-and-set, so the remaining window is the API latency between the re-check and the
  write; the claim keeps other runners out of it. The pre-image is kept as `stop-list-before-add|remove`.

## Replays and interrupted phases

Before any side effect, a phase records its intent in `chain`. A phase whose result is already recorded refuses
before acting (no second dispatch). A phase whose intent has no result (it was interrupted, or gh reported a failure
after creating a run) refuses until it is reconciled:

- `record <key> <run id>`: the run that phase created. It is verified as this chain's dispatch (event, branch, sha,
  exact title, actor), awaited, and its receipt checked, then recorded.
- `record <key> none`: the phase had no lasting effect; its intent is cleared and the phase can run again. Check the
  workflow's run list and the variable first.

After `cleanup` (complete or aborted), the chain is closed and every phase but `preflight` refuses.

## Binding the attestations

`marker-execute` attests `worker_http_admission_off,control_mirror_on`. Before it dispatches, the runner checks:

- the quiet receipt passed for every org and observed THIS chain's stop deploy: its `summary.stop_at` equals the
  live readback `createdOn` recorded from that deploy's log;
- that stop deploy is still the latest successful ingest deploy;
- `PRIVATE_INGEST_S3_FENCE_MIRROR` is `on` and unchanged since before the stop deploy was created;
- every cohort org is on the live stop list.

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

- `scope`: takes the claim and writes the `BACKLOG_OPS_ORGS` secrets;
- `stop-plan`: **writes** the stop-list variable (the plan run itself is read-only);
- `stop-deploy`: deploys the ingest Worker;
- `marker-execute`: writes the markers;
- `unstop-plan`: **writes** the stop-list variable;
- `unstop-deploy`: deploys the ingest Worker;
- `cleanup`: deletes the secrets and releases the claim;
- `record`: adds no write of its own.

Only `preflight`, `quiet` and `marker-dry` are read-only. Pace cohorts on the indexer queue depth: marking an org
with large sessions can flood it (Rebel, Dec 8).
