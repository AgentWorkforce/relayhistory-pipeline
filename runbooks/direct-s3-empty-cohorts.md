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
- **The stop list never empties.** The private-ingest operator admits no unbind of the Worker's
  `INGEST_HTTP_ADMISSION_STOPPED_ORGS` binding, so a plan that empties the list is refused after the variable was
  already written, leaving the variable out of step with the live Worker. `unstop-plan` therefore refuses before its
  intent when the cohort is the only stopped set; leave that cohort stopped (its markers carry the stop) and run
  `cleanup`. Emptying the list needs a reviewed operator unbind arm first. Until that arm exists this is permanent:
  each cohort left stopped this way keeps its entries on the list, and they count toward the ~5 KB cap.
- **Aborts.** `cleanup` before `unstop-deploy` leaves the cohort on the stop list, and it warns (counts only) when
  that is unsafe: the stop-plan wrote the variable but no stop deploy is recorded (the variable may be ahead of the live Worker; a failed
  stop-deploy attempt may still have changed it;
  remove the cohort from it by hand from the `stop-list-before-add` pre-image before any ingest deploy), or orgs are
  stopped live with no marker (their uploads 503 until a reviewed unstop).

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
$S unstop-plan    $C $SHA                # WRITES the stop-list variable (cohort removed; the marker now carries the stop);
                                         # refuses, with nothing recorded, if no other org would stay on the list
$S unstop-deploy  $C $SHA <plan run>
$S cleanup        $C $SHA                # BACKLOG_OPS_ORGS removed
```

Each phase keeps the run's log and receipt under `~/.agent-tmp/direct-s3-cohorts/<scope>/<sha>/` (mode 0700) and
appends to `journal.txt` there; the journal holds counts only. `chain` there binds the phases: each records its run
id once, and a later phase refuses unless its argument is exactly that recorded id and the earlier receipts still
verify (same scope, same sha). Starting over at a new `main` sha starts a new chain.

## Single executor and the open cohort

GitHub variables and secrets have no compare-and-set, so exclusive ownership cannot be enforced in GitHub. The
runner is bound to the automation credential instead: it refuses unless `gh` is logged in as AgentRelayBot, whose
login exists only on the designated executor host (pipeline-3's). `DIRECT_S3_EXECUTOR_HOST` must also equal
`hostname -s` (a second, local guard). Host-wide state in `/var/tmp/relayhistory-direct-s3-executor` (not per HOME or
user; created 0700, and refused when owned by another account) serializes everything:

- `lock`: an atomic `mkdir` lock held by every invocation;
- `open-cohort`: the one open cohort (scope, sha and chain). `scope` opens it only when no cohort is open (or the
  open one's chain recorded `cleanup`); every mutating phase requires it to be this chain; `cleanup` records
  `cleanup=1` and then frees it, so an interrupted release still leaves a closed chain that frees the slot.

`PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS` and the `BACKLOG_OPS_ORGS` secrets are edited only by this runner on the
executor while a cohort is open; hand edits are not allowed. As detectors of any outside edit, the stop list is
rewritten only from a successful read, its `updated_at` is re-read right before the write (an edit since the read
stops the run), and the value is read back after the write (a later edit stops the run). The pre-image is kept as
`stop-list-before-add|remove`.

**Residual, stated plainly:** everything above is enforced by this script, which its caller can bypass. The
authoritative checks are the workflows' own gates; see "Binding the attestations" for the one this runner cannot
make authoritative.

## The shared queue

Before EVERY dispatch into the shared concurrency group (ingest plans and deploys, and `marker-execute`), and before
the plan phases write the stop list, the runner requires both `backlog-ops.yml` and `deploy-private-ingest-worker.yml`
to have no run `queued`, `waiting`, `pending`, `requested` or `in_progress`. It reads server-side filtered counts per
state, so an old pending run is never hidden behind recent completed ones, and any failed read stops. This is
pipeline-3's accepted pre-check (Khaliq accepted the queue semantics, #owner-decisions 257579007445561344). The
post-check stays manual: after each run, list the deploy workflow's runs concluded `cancelled` and report them.

## Replays and interrupted phases

Before any side effect a phase records its intent in `chain`; when gh reports the run a dispatch created, its id is
recorded at once (`<key>_dispatched`), and a dispatch GitHub refuses with a 4xx is recorded as such. A phase whose
result is already recorded refuses before acting. A phase whose intent has no result refuses until reconciled with
`record <key> <run id|none>`:

- if the attempt's run id is known, only that run can be recorded (verified, awaited, receipt-checked), never `none`;
- if the attempt stopped before any request left the host (any failure between the intent and the dispatch request:
  a stop-list read, pre-write re-check, write or read-back; `main` moved; a run queued in the shared group), the
  intent carries `<key>_not_sent` (written with the intent and removed only immediately before the request) and
  `none` is accepted at once; rerun the phase (the stop-list write is idempotent);
- otherwise, if no run id is known, `none` is accepted only when GitHub refused the dispatch with a 4xx, at least 120 s have
  passed since the intent, and a complete run listing (paged back past the intent, minus 60 s for skew) shows no run
  with that phase's title. Otherwise the attempt stays **held**: a run is never adopted by inference (stop and
  unstop plans share a title) and an uncertain dispatch is never replayed. To get out of a held attempt, abort the
  cohort with `cleanup` (its orgs stay on the stop list, a retryable 503, which is safe) and start a new chain at a
  new `main` sha.
- `scope_set` and `cleanup` are idempotent: `record scope_set none` / `record cleanup none` clear the intent and the
  phase reruns (a partial secret write, or a lost response after the deletes). `cleanup` also aborts an open cohort
  whose `scope` never completed.

After `cleanup` (complete or aborted) the chain is closed and every phase but `preflight` refuses; a successor's
open cohort is never touched by it.

Evidence of a run (its receipt) is fetched without destroying what is held: new material is staged beside the old,
and a receipt is used only when its whole envelope (contract, workflow mode, sha, run id, scope and, for
`marker-execute`, the dispatched `stop_deploy_run` and `quiet_run`) belongs to this exact dispatch, from the log's
receipt lines or else the run's artifact. Held material that does not belong is set aside as
`*.json.rejected.<time>` for inspection and never counted.

## Binding the attestations

`marker-execute` attests `worker_http_admission_off,control_mirror_on` as typed text. Before it dispatches, the runner
requires:

- as an early local filter (the protected job is authoritative): the latest quiet run (`quiet` may be re-run until the markers are written) to have passed for every org with
  `gate` `quiet_observation`, `stop_deploy_run` equal to this chain's stop deploy, `stop_in_force` true (its
  credential step re-read the live Worker's deployment, version and stop list after its last read), and
  `summary.stop_at` equal to the live readback `createdOn` from that deploy's log;
- that quiet's last observation (`summary.read3_end`) to be at most 600 s old (fixed), so after any wait run
  `quiet <stop deploy run>` again;
- no ingest deploy run of any status after the stop deploy (the workflow can change the Worker before it fails);
- `PRIVATE_INGEST_S3_FENCE_MIRROR` `on` and unchanged since before the stop deploy was created, and every cohort org
  on the live stop list.

After the run, the marker-execute receipt must record the exact `stop_deploy_run` and `quiet_run` the runner
dispatched, `stop_in_force: true` and no `reconcile_required`; otherwise the runner stops with RECONCILE (markers may
exist; the receipt stays in the chain directory as evidence; reconcile by hand, never remove a marker to undo).
Environment protections on `session-backlog-execute` are left as they are: the protected job re-checks freshness and
the live stop after any approval, right before the write.

**Authoritative check (precondition):** the protected `marker-execute` job re-proves all of this itself right before
it writes (review/claude-marker-execute-live-stop: it takes `stop_deploy_run` and `quiet_run`, verifies the quiet
receipt and its 600 s age, the live deployment, the cohort on the live stop list and the live fence mirror, and binds
any post-write drift into the receipt with `reconcile_required`). The runner passes both inputs and the matching
confirmation (`... STOP <stop deploy> QUIET <quiet> ATTEST ...`); until that change is on `main`, the dispatch fails
closed (the workflow refuses the unknown inputs). The runner's own checks above remain as an early, local filter.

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
