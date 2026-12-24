#!/usr/bin/env bash
# Direct-S3 empty-ledger cohort runner (decision 0005 rollout step 4; docs/backlog-ops-workflow.md "The marker without
# the hold", "Admission quiet"; runbooks/direct-s3-empty-cohorts.md).
#
# Moves one cohort of 1-64 EMPTY-LEDGER orgs onto the direct-S3 path, one phase per invocation, so every production
# step is its own dispatch with its own approval and its own receipt gate:
#
#   preflight       read-only: dispatcher identity, exact main, cohort file, scope id, live settings
#   scope           set the BACKLOG_OPS_ORGS secret (both backlog environments) to the cohort      [writes a secret]
#   stop-plan       add the cohort to PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS; ingest plan       [writes a variable]
#   stop-deploy     ingest deploy bound to the reviewed stop-plan run                                [deploy]
#   quiet           admission-quiet-dry bound to that stop deploy (a quiet OBSERVATION, not a fence)
#   marker-dry      empty-ledger marker-dry; requires sql=empty and every org ready/present
#   marker-execute  empty-ledger marker-execute (ATTEST); requires every org written/present           [writes markers]
#   unstop-plan     remove the cohort from the stop list (the marker now carries the stop); plan      [writes a variable]
#   unstop-deploy   ingest deploy bound to the reviewed unstop-plan run                              [deploy]
#   cleanup         delete the BACKLOG_OPS_ORGS secret; closes the chain and the open cohort          [deletes a secret]
#   record          reconcile an interrupted phase: record <key> <run id> (only the run that attempt reported) or
#                   record <key> none (only when GitHub refused the dispatch and no run provably exists)
#
# Every phase is bound into one chain per (scope, sha): $STATE/chain records each step's run id, and each phase
# refuses unless the steps before it are recorded for the same scope and sha and their receipts still verify.
#
# Single authoritative executor: GitHub variables and secrets have no compare-and-set, so exclusivity cannot be
# enforced there. The runner therefore runs on ONE designated host only (DIRECT_S3_EXECUTOR_HOST must equal this host's
# short name; the runbook names it) and everything that mutates the shared settings is serialized by host-level state
# under a FIXED path (/var/tmp/relayhistory-direct-s3-executor, independent of DIRECT_S3_STATE): an atomic lock for every
# invocation, and the one OPEN cohort (scope/sha) that alone may mutate until its cleanup closes it. The pre-write
# updated_at re-check and the read-back remain as detectors of any outside edit; outside edits are not allowed.
# Before any side effect a phase records its intent; a replay refuses until `record` reconciles it.
#
# Stop rule: a non-success run, a refused org, a moved main, a scope mismatch or a broken chain exits nonzero and the
# cohort stays where it is (a stopped org's uploads get a retryable 503; the desktop keeps its batches).
#
# Privacy: org ids live only in the cohort file (mode 0600) and the GitHub secret/variable; never printed. Logs,
# receipts and the chain stay under $STATE (0700). No credential is handled: gh must already be authenticated as a
# pinned dispatcher (khaliqgant or AgentRelayBot, src/hoopdb/schema-release-contract.ts).
#
# usage: direct-s3-empty-cohort.sh <phase> <cohort-file> <main-sha> [run id]   (record: <key> <run id|none>)
#   stop-deploy <stop-plan run> | quiet <stop-deploy run> | marker-execute <marker-dry run> | unstop-deploy <unstop-plan run>
set -euo pipefail
shopt -s inherit_errexit 2>/dev/null || true   # bash >= 4.4; on older bash every critical $(...) read below also
# propagates its failure explicitly (|| die / || exit 1), so a failed read never yields an empty string
umask 077

R=${DIRECT_S3_REPO:-AgentWorkforce/relayhistory-pipeline}
BACKLOG=backlog-ops.yml
INGEST=deploy-private-ingest-worker.yml
DRY_ENV=session-schema-production
EXEC_ENV=session-backlog-execute
INGEST_ENV=private-ingest-production
STOP_VAR=PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS
BY_MARKER_VAR=PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_BY_MARKER
MIRROR_VAR=PRIVATE_INGEST_S3_FENCE_MIRROR
# The executor is bound to the automation credential, not to a name the caller types: AgentRelayBot's gh login exists
# only on the designated executor host (pipeline-3's), so a run as any other identity refuses. The host check below is
# a second, local guard. (khaliqgant is also a pinned dispatcher for the workflows, but not an executor of this runner.)
PINNED_DISPATCHERS="AgentRelayBot"
ATTEST_CLAUSE="worker_http_admission_off,control_mirror_on"
STOP_LIST_MAX_BYTES=5000
POLL=${DIRECT_S3_POLL_SECONDS:-20}
QUIET_MAX_AGE_SECONDS=600        # fixed: an early local filter; the protected job enforces the same 600 s itself
NONE_SETTLE_SECONDS=120          # 'record <key> none' waits this long after the intent for a created run to become visible

die() { echo "STOP: $*" >&2; exit 1; }
[ $# -ge 3 ] || die "usage: $0 <phase> <cohort-file> <main-sha> [run id]"
PHASE=$1 COHORT=$2 SHA=$3 ARG=${4:-} ARG2=${5:-}

[[ "$SHA" =~ ^[0-9a-f]{40}$ ]] || die "sha must be 40 lowercase hex"
[ -f "$COHORT" ] || die "cohort file missing"
[ "$(stat -c %a "$COHORT" 2>/dev/null || stat -f %Lp "$COHORT")" = 600 ] || die "cohort file must be mode 0600"

# The cohort: one lowercase org UUID per line (blank lines and surrounding spaces ignored), 1-64, unique. Sorted and
# comma-joined exactly as backlogOpsScope does (byte order).
ORGS=$(sed -e 's/[[:space:]]//g' "$COHORT" | grep -v '^$' | LC_ALL=C sort || true)
N=$(printf '%s\n' "$ORGS" | grep -c . || true)
[ "$N" -ge 1 ] && [ "$N" -le 64 ] || die "cohort must hold 1-64 orgs (has $N)"
if printf '%s\n' "$ORGS" | grep -Evq '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$'; then die "cohort holds a non-UUID line"; fi
[ "$(printf '%s\n' "$ORGS" | LC_ALL=C sort -u | grep -c .)" = "$N" ] || die "cohort holds duplicates"
CSV=$(printf '%s\n' "$ORGS" | paste -sd, -)
SCOPE="orgs_$(printf '%s' "$CSV" | shasum -a 256 | cut -c1-32)"

ROOT=${DIRECT_S3_STATE:-$HOME/.agent-tmp/direct-s3-cohorts}
STATE=$ROOT/$SCOPE/$SHA
mkdir -p "$STATE"; chmod 700 "$ROOT" "$ROOT/$SCOPE" "$STATE"
CHAIN=$STATE/chain
touch "$CHAIN"

[ -n "${DIRECT_S3_EXECUTOR_HOST:-}" ] || die "DIRECT_S3_EXECUTOR_HOST is not set: the runner runs only on the designated executor"
[ "$(hostname -s)" = "$DIRECT_S3_EXECUTOR_HOST" ] || die "this host is not the designated executor ($DIRECT_S3_EXECUTOR_HOST)"
# Host-wide (not per HOME or per user): every invocation on the executor shares it. Created 0700 by the executor
# account, so another account on the host cannot take the lock or open a cohort. Fixed and unconditional: nothing in
# the environment or next to the script can change it (the offline tests rewrite this one line in their own copy).
HOSTDIR=/var/tmp/relayhistory-direct-s3-executor
mkdir -p "$HOSTDIR" 2>/dev/null || true
[ -O "$HOSTDIR" ] || die "$HOSTDIR is owned by another account: this account is not the executor"
chmod 700 "$HOSTDIR"
LOCK=$HOSTDIR/lock
mkdir "$LOCK" 2>/dev/null || die "another runner invocation holds $LOCK (remove it only if no runner is running)"
trap 'rmdir "$LOCK" 2>/dev/null || true' EXIT
OPEN=$HOSTDIR/open-cohort                            # "<scope>/<sha> <chain path>" of the one open cohort
ME_CHAIN="$SCOPE/$SHA $STATE/chain"


log() { echo "$(date -u +%FT%TZ) $SCOPE ${SHA:0:12} $PHASE $*" >> "$STATE/journal.txt"; echo "$*"; }
get() { { grep -m1 "^$1=" "$CHAIN" || true; } | cut -d= -f2-; }
put() { [ -z "$(get "$1")" ] || die "chain already records $1=$(get "$1") for this scope and sha"; drop "$1_not_sent"; echo "$1=$2" >> "$CHAIN"; }
# begin <key>: before any side effect. Refuses a replay (result already recorded) and an unreconciled earlier attempt
# (intent recorded, no result: it may have acted, e.g. a dispatch that created a run but reported failure).
begin() {
  [ -z "$(get "$1")" ] || die "chain already records $1=$(get "$1"): $PHASE already done for this scope and sha"
  [ -z "$(get "$1_intent")" ] || die "an earlier $PHASE attempt may have acted ($1_intent recorded, no result): inspect it, then 'record $1 <run id>' or 'record $1 none'"
  echo "$1_intent=$(date -u +%FT%TZ)" >> "$CHAIN"
  # Until dispatch() is about to send its request, this attempt provably dispatched nothing: every pre-send failure
  # (a stop-list write or read-back, a moved main, a queued run, a confirmation read) leaves '<key>_not_sent', which
  # 'record <key> none' accepts without a 4xx. Only dispatch() removes it, immediately before the request.
  echo "$1_not_sent=1" >> "$CHAIN"
  CUR_KEY=$1
}
CUR_KEY=""
drop() { { grep -v "^$1=" "$CHAIN" || true; } > "$CHAIN.tmp"; mv "$CHAIN.tmp" "$CHAIN"; }   # remove one key's lines
need() { [ -n "$(get "$1")" ] || die "chain has no $1 for this scope and sha: run that phase first"; }
# Quiet may be re-run (each a fresh live check of the stop); keys quiet.1, quiet.2, ...; the latest one counts.
quiet_count() { { grep -c '^quiet\.[0-9]*=' "$CHAIN" || true; }; }
latest_quiet() { local n; n=$(quiet_count); [ "$n" -gt 0 ] && get "quiet.$n" || true; }
bind() { need "$1"; [ "$ARG" = "$(get "$1")" ] || die "$PHASE must bind this chain's $1 run $(get "$1"), not '$ARG'"; }

need_main() { [ "$(gh api "repos/$R/git/ref/heads/main" --jq .object.sha)" = "$SHA" ] || die "main moved off $SHA (freeze broken)"; }
ME=""
need_dispatcher() {
  ME=$(gh api user --jq .login)
  for d in $PINNED_DISPATCHERS; do [ "$ME" = "$d" ] && return 0; done
  die "gh login '$ME' is not a pinned dispatcher; the workflow gates would refuse the run"
}
# Nothing may be queued, waiting, pending, requested or running in EITHER workflow of the shared concurrency group
# (backlog-ops and the ingest deploy, private-ingest-production) before any dispatch into it: a new queued run would
# cancel a pending one (the accepted queue semantics). Each state is a server-side filtered count (total_count), so an
# old pending run is never hidden behind recent completed ones; any failed or malformed read stops.
need_idle_all() {
  local wf st n
  for wf in "$BACKLOG" "$INGEST"; do
    for st in queued waiting pending requested in_progress; do
      n=$(gh api "repos/$R/actions/workflows/$wf/runs?status=$st&per_page=1" --jq .total_count) || die "cannot list $wf runs ($st)"
      [[ "$n" =~ ^[0-9]+$ ]] || die "unreadable $wf run count ($st)"
      [ "$n" = 0 ] || die "$wf has $n run(s) $st: nothing is dispatched into the shared group until it is idle"
    done
  done
}
need_idle() { need_idle_all; }

# Read an environment variable. Unset (404) reads as empty; any other failure STOPS: the stop list is rewritten from
# this read, so a failed read must never be mistaken for an empty list (that would drop every stopped org).
env_var() {
  local out
  if out=$(gh api "repos/$R/environments/$INGEST_ENV/variables/$1" --jq .value 2>&1); then printf '%s' "$out"; return 0; fi
  case "$out" in *"HTTP 404"*) return 0 ;; esac
  die "cannot read $1 on $INGEST_ENV: $out"
}

var_updated_at() { # the variable's updated_at, or "unset"; any other failure stops
  local out
  if out=$(gh api "repos/$R/environments/$INGEST_ENV/variables/$1" --jq .updated_at 2>&1); then printf '%s' "$out"; return 0; fi
  case "$out" in *"HTTP 404"*) printf unset; return 0 ;; esac
  die "cannot read $1 on $INGEST_ENV: $out"
}

# The open cohort: only it may mutate the shared settings. A cohort whose chain recorded cleanup is closed.
open_is_mine() { [ -s "$OPEN" ] && [ "$(cat "$OPEN")" = "$ME_CHAIN" ]; }
open_is_free() {
  [ -s "$OPEN" ] || return 0
  local other; other=$(cut -d' ' -f2- < "$OPEN")
  [ -f "$other" ] && grep -q '^cleanup=1$' "$other"
}
own_open() { open_is_mine || die "this chain is not the open cohort on this executor ($(cat "$OPEN" 2>/dev/null | cut -d' ' -f1))"; }

run_title() { case "$1" in "$BACKLOG") echo "backlog ops $2 $SHA" ;; "$INGEST") echo "private-ingest $2 $SHA" ;; esac; }

# Dispatch and bind the run THIS invocation created. gh prints the created run's URL; the id is taken from it, never
# guessed from a listing. The run must then be a workflow_dispatch on main at $SHA, titled exactly for this mode and
# triggered by this dispatcher. A failed dispatch stops at once (no polling for "some" run).
DISPATCHED=""
dispatch() {
  local wf=$1 mode=$2; shift 2
  # begin() recorded '<key>_not_sent'; it stays through these last pre-dispatch checks (main moved, a queued run).
  need_main
  need_idle_all   # again, immediately before this dispatch: a run queued since the phase's first check (e.g. during the
                  # stop-list write) must not be replaced by it
  local out id seen
  [ -n "$CUR_KEY" ] && drop "${CUR_KEY}_not_sent"   # from here on a request may reach GitHub
  if ! out=$(gh workflow run "$wf" -R "$R" --ref main -f mode="$mode" -f sha="$SHA" "$@" 2>&1); then
    # A 4xx is GitHub refusing the dispatch before creating a run; anything else (5xx, timeout) may have created one.
    case "$out" in *"HTTP 4"[0-9][0-9]*) [ -n "$CUR_KEY" ] && echo "${CUR_KEY}_dispatch_rejected=1" >> "$CHAIN" ;; esac
    die "dispatch of $wf $mode failed: $out"
  fi
  id=$(printf '%s\n' "$out" | sed -nE "s#.*github\.com/$R/actions/runs/([0-9]+).*#\1#p" | head -1)
  [ -n "$id" ] || die "gh did not report the created run for $wf $mode (needs gh >= 2.50): $out"
  [ -n "$CUR_KEY" ] && echo "${CUR_KEY}_dispatched=$id" >> "$CHAIN"   # recorded before anything else can fail
  seen=$(gh api "repos/$R/actions/runs/$id" \
    --jq '"\(.event)|\(.head_branch)|\(.head_sha)|\(.display_title)|\(.triggering_actor.login)"')
  [ "$seen" = "workflow_dispatch|main|$SHA|$(run_title "$wf" "$mode")|$ME" ] || die "run $id is not this dispatch ($seen)"
  DISPATCHED=$id
}

# Wait for a run, keep its log and receipt, require success.
await() {
  local id=$1 tag=$2 c j
  while [ "$(gh run view "$id" -R "$R" --json status --jq .status)" != completed ]; do sleep "$POLL"; done
  c=$(gh run view "$id" -R "$R" --json conclusion --jq .conclusion)
  fetch_evidence "$id" "$tag"
  log "$tag run $id $c"
  if [ "$tag" = marker-execute ] && [ "$c" != success ]; then
    # A failed marker-execute may still have written markers (a post-write refusal fails the run on purpose). Classify
    # its VALIDATED evidence before reporting the failure; never record it as a success.
    j=$STATE/$tag-$id.json
    # Counts are read only from a receipt whose whole envelope and stop/quiet binding belong to this dispatch.
    envelope_is "$j" marker-execute "$id" || die "RECONCILE: marker-execute $id concluded $c and no receipt bound to this exact dispatch (sha, run, scope, stop and quiet runs) is available from its log or artifact: markers may exist. Hold; reconcile by hand (marker-dry shows which orgs hold one)."
    [ "$(rf "$j" reconcile_required)" != True ] || die "RECONCILE: marker-execute $id concluded $c with reconcile_required (stop_refused=$(rf "$j" stop_refused); written=$(rf "$j" summary.orgs_written)). Markers may exist; reconcile by hand."
    die "RECONCILE: marker-execute $id concluded $c (written=$(rf "$j" summary.orgs_written), refused=$(rf "$j" summary.orgs_refused)); check before any retry (receipt: $j)"
  fi
  [ "$c" = success ] || die "$tag run $id concluded $c (log: $STATE/$tag-$id.log)"
}

# The workflow mode a receipt-bearing tag stands for (backlog-ops runs only); empty for ingest plan/deploy runs.
receipt_mode() { case "$1" in quiet) echo admission-quiet-dry ;; marker-dry|marker-execute) echo "$1" ;; *) echo "" ;; esac; }

# A receipt envelope that belongs to exactly this dispatch: contract, workflow mode, sha, run id and scope. (The exit
# code is judged by the caller: a failed run's receipt is still evidence.)
envelope_is() { # $1 file, $2 mode, $3 run id
  [ -s "$1" ] && [ "$(rf "$1" contract)" = backlog-ops-receipt/v1 ] && [ "$(rf "$1" mode)" = "$2" ] &&
    [ "$(rf "$1" sha)" = "$SHA" ] && [ "$(rf "$1" run)" = "$3" ] && [ "$(rf "$1" scope)" = "$SCOPE" ] || return 1
  # A marker-execute receipt must also be bound to the stop deploy and quiet run this chain dispatched it with.
  if [ "$2" = marker-execute ]; then
    [ "$(rf "$1" stop_deploy_run)" = "$(get stop_deploy)" ] && [ "$(rf "$1" quiet_run)" = "$(get marker_execute_quiet)" ] || return 1
  fi
}

# Fetch a run's evidence WITHOUT destroying what is already held. New material is staged beside the old and replaces
# it only when it is better: the log only when a fresh fetch succeeded; the receipt only from a candidate (the log's
# receipt line, else the run's backlog-ops-receipt artifact) whose envelope belongs to this exact dispatch. A receipt
# already held and valid is kept as is; a malformed or foreign log match never suppresses the artifact.
fetch_evidence() { # $1 run id, $2 tag
  local id=$1 tag=$2 mode j l d
  j=$STATE/$tag-$id.json; l=$STATE/$tag-$id.log; mode=$(receipt_mode "$tag")
  if gh run view "$id" -R "$R" --log > "$l.new" 2>/dev/null && [ -s "$l.new" ]; then mv "$l.new" "$l"; else rm -f "$l.new"; fi
  [ -n "$mode" ] || return 0
  envelope_is "$j" "$mode" "$id" && return 0
  # Held material that does not belong to this exact dispatch is set aside (kept for inspection), never used.
  [ ! -e "$j" ] || mv "$j" "$j.rejected.$(date -u +%Y%m%dT%H%M%SZ)"
  if [ -s "$l" ]; then
    { grep 'backlog_ops_receipt' "$l" || true; } | sed 's/.*backlog_ops_receipt //' | while IFS= read -r line; do
      printf '%s' "$line" > "$j.cand"; if envelope_is "$j.cand" "$mode" "$id"; then mv "$j.cand" "$j"; break; fi; done || true
    rm -f "$j.cand"
    envelope_is "$j" "$mode" "$id" && return 0
  fi
  d=$(mktemp -d "$STATE/artifact.XXXXXX")
  if gh run download "$id" -R "$R" -n backlog-ops-receipt -D "$d" >/dev/null 2>&1 && envelope_is "$d/backlog-ops-receipt.json" "$mode" "$id"; then
    mv "$d/backlog-ops-receipt.json" "$j"
  fi
  rm -rf "$d"
}

# Receipt field reader (python stdlib, isolated): an EXACT dotted path into the receipt envelope
# (backlog-ops-receipt/v1: contract, mode, sha, run, scope, exitCode at the top; the tool's counts under summary).
rf() { python3 -I -c 'import json,sys
try: v=json.load(open(sys.argv[1]))
except Exception: print(""); sys.exit(0)
for k in sys.argv[2].split("."): v=v.get(k) if isinstance(v,dict) else None
print("" if v is None else v)' "$1" "$2"; }
num() { local v; v=$(rf "$1" "$2"); [[ "$v" =~ ^[0-9]+$ ]] || die "receipt $1 has no numeric $2"; printf '%s' "$v"; }

# The receipt envelope backlog-ops writes for THIS run: contract, workflow mode, sha, run id, scope, exit code 0.
verify_envelope() { # $1 receipt, $2 workflow mode, $3 run id
  local j=$1
  [ -s "$j" ] || die "missing receipt $j"
  [ "$(rf "$j" contract)" = backlog-ops-receipt/v1 ] || die "receipt $j is not backlog-ops-receipt/v1"
  [ "$(rf "$j" mode)" = "$2" ] || die "receipt $j is mode '$(rf "$j" mode)', expected $2"
  [ "$(rf "$j" sha)" = "$SHA" ] || die "receipt $j is for sha '$(rf "$j" sha)'"
  [ "$(rf "$j" run)" = "$3" ] || die "receipt $j is for run '$(rf "$j" run)', expected $3"
  [ "$(rf "$j" scope)" = "$SCOPE" ] || die "receipt scope '$(rf "$j" scope)' != $SCOPE"
  [ "$(rf "$j" exitCode)" = 0 ] || die "receipt $j records exit code '$(rf "$j" exitCode)'"
}

# The marker receipt checks, reused whenever a later phase re-verifies the chain.
verify_marker() { # $1 dry|execute, $2 run id (execute: the stop deploy and quiet run it was dispatched with are bound)
  local j=$STATE/marker-$1-$2.json ready present written refused orgs
  # An execute that left no receipt bound to this exact dispatch may still have written markers.
  [ "$1" != execute ] || envelope_is "$j" marker-execute "$2" ||
    die "RECONCILE: marker-execute $2 left no receipt bound to this exact dispatch (sha, run, scope, stop and quiet runs): markers may exist. Hold; reconcile by hand."
  if [ "$1" = dry ]; then verify_envelope "$j" marker-dry "$2"; else verify_envelope "$j" marker-execute "$2"; fi
  orgs=$(num "$j" summary.orgs); refused=$(num "$j" summary.orgs_refused)
  ready=$(num "$j" summary.orgs_ready); present=$(num "$j" summary.orgs_present); written=$(num "$j" summary.orgs_written)
  [ "$orgs" = "$N" ] || die "marker receipt covers $orgs orgs, the cohort has $N"
  [ "$refused" = 0 ] || die "marker refused $refused orgs (see $j)"
  [ "$(rf "$j" summary.sql)" = empty ] || die "marker sql=$(rf "$j" summary.sql): not an empty-ledger cohort"
  [ "$(rf "$j" summary.stop)" = absent ] || die "deployment-wide stop is '$(rf "$j" summary.stop)'"
  if [ "$1" = dry ]; then
    [ "$(rf "$j" summary.mode)" = dry_run ] || die "not a dry-run marker summary"
    [ $((ready + present)) = "$N" ] && [ "$written" = 0 ] || die "marker-dry: ready+present != $N"
  else
    [ "$(rf "$j" summary.mode)" = execute ] || die "not an execute marker summary"
    # The protected job's own live binding, as it recorded it: the exact stop deploy and quiet run dispatched, the
    # stop still in force after the write, and no reconciliation flag. Anything else keeps the receipt as evidence
    # (it stays in $STATE) and stops: markers may exist; reconcile by hand (never remove one to undo).
    [ "$(rf "$j" stop_deploy_run)" = "$(get stop_deploy)" ] || die "RECONCILE: marker-execute $2 records stop deploy '$(rf "$j" stop_deploy_run)', dispatched with $(get stop_deploy)"
    [ "$(rf "$j" quiet_run)" = "$(get marker_execute_quiet)" ] || die "RECONCILE: marker-execute $2 records quiet run '$(rf "$j" quiet_run)', dispatched with $(get marker_execute_quiet)"
    [ "$(rf "$j" stop_in_force)" = True ] || die "RECONCILE: marker-execute $2 did not find the stop in force after the write (stop_refused=$(rf "$j" stop_refused))"
    [ "$(rf "$j" reconcile_required)" != True ] || die "RECONCILE: marker-execute $2 is marked reconcile_required"
    [ $((written + present)) = "$N" ] && [ "$ready" = 0 ] || die "marker-execute: written+present != $N"
  fi
}

# The quiet receipt must pass for every org AND observe exactly this chain's stop deploy: its stop_at is the live
# readback createdOn that this chain's stop-deploy run recorded.
verify_quiet() { # $1 run id
  local j=$STATE/quiet-$1.json want
  verify_envelope "$j" admission-quiet-dry "$1"
  [ "$(rf "$j" gate)" = quiet_observation ] || die "quiet receipt gate '$(rf "$j" gate)'"
  [ "$(rf "$j" stop_deploy_run)" = "$(get stop_deploy)" ] || die "quiet observed stop deploy '$(rf "$j" stop_deploy_run)', not this chain's $(get stop_deploy)"
  [ "$(rf "$j" stop_in_force)" = True ] || die "quiet did not find the stop in force (stop_in_force=$(rf "$j" stop_in_force))"
  [ "$(rf "$j" summary.verdict)" = pass ] || die "quiet verdict '$(rf "$j" summary.verdict)'"
  # The guarantee against the direct-path counts: an exact mirror of backlog-ops.ts checkQuietGuarantee, so a downgraded
  # or contradictory receipt stops here, before any intent or dispatch (marker-execute calls this via need_effective_stop).
  local gq; gq=$(quiet_guarantee_check "$j") || die "cannot check the quiet guarantee of $j"
  [ "$gq" = ok ] || die "quiet receipt $j: $gq"
  # The guarantee is a closed set; the weakest (direct-path attempts credited on a direct-fence attestation) must carry
  # the attested deployment, which marker-execute re-verifies before the write.
  case "$(rf "$j" summary.guarantee)" in
    observed_quiet|observed_quiet_settle|observed_quiet_with_stale) ;;
    observed_quiet_direct_waiting)
      [ "$(direct_fence_check "$j")" = ok ] ||
        die "quiet passed as observed_quiet_direct_waiting without a direct-fence attestation in its summary" ;;
    *) die "quiet guarantee '$(rf "$j" summary.guarantee)' is not one this runner knows" ;;
  esac
  [ "$(num "$j" summary.orgs)" = "$N" ] || die "quiet covered $(rf "$j" summary.orgs) orgs, the cohort has $N"
  want=$(cat "$STATE/stop-readback-created-ms" 2>/dev/null || true)
  [[ "$want" =~ ^[0-9]+$ ]] || die "no live readback recorded for this chain's stop deploy"
  [ "$(rf "$j" summary.stop_at)" = "$want" ] || die "quiet observed stop_at $(rf "$j" summary.stop_at), not this chain's stop deploy ($want)"
}

# The direct-fence attestation of a direct_waiting quiet, typed as backlog-ops.ts checkMarkerQuietReceipt types it:
# attested the JSON boolean true (never the string "True"/"true" or the number 1), and the digests and deployment id
# JSON strings of their exact shape (rf prints text, so it cannot tell these apart). Prints ok or no.
direct_fence_check() { # $1 receipt
  python3 -I -c 'import json,re,sys
try: s=json.load(open(sys.argv[1])).get("summary")
except Exception: print("no"); sys.exit(0)
f=s.get("direct_fence") if isinstance(s,dict) else None
d=lambda k,p: isinstance(f.get(k),str) and re.fullmatch(p,f[k]) is not None
print("ok" if isinstance(f,dict) and f.get("attested") is True and d("deployment_digest_a",r"d[0-9a-f]{32}")
  and d("deployment_digest_b",r"d[0-9a-f]{32}") and d("deployment_id",r"[a-z][a-z0-9_]{0,39}") else "no")' "$1"
}

# backlog-ops.ts checkQuietGuarantee, mirrored exactly: prints ok or the closed code it would refuse with.
quiet_guarantee_check() { # $1 receipt
  python3 -I -c 'import json,sys
G=["observed_quiet","observed_quiet_settle","observed_quiet_with_stale","observed_quiet_direct_waiting"]
R=["inbox_direct_r1","inbox_direct_r2","inbox_direct_r3"]
s=json.load(open(sys.argv[1])).get("summary")
s=s if isinstance(s,dict) else {}
d=lambda v: v if isinstance(v,dict) else {}
g=s.get("guarantee")
def out(c): print(c); sys.exit(0)
if not isinstance(g,str): out("backlog_ops_bound_quiet_guarantee_missing")
if g not in G: out("backlog_ops_bound_quiet_guarantee_unknown")
t=d(s.get("totals")); orgs=[d(o) for o in d(s.get("org_results")).values()]
present=[t[k] for k in R if k in t]+[o[k] for k in R for o in orgs if k in o]
# Number.isSafeInteger on what JSON.parse gives: 1.0 is the integer 1 there, a bool is never a number.
safe=lambda n: type(n) in (int,float) and (type(n) is int or n.is_integer()) and -9007199254740991<=n<=9007199254740991
if not all(safe(n) and n>=0 for n in present): out("backlog_ops_bound_quiet_direct_counts")
direct=any(n>0 for n in present)
if direct and g!="observed_quiet_direct_waiting": out("backlog_ops_bound_quiet_direct_downgraded")
if not direct and g=="observed_quiet_direct_waiting": out("backlog_ops_bound_quiet_direct_empty")
if not present: out("ok")
rows=d(s.get("org_results")); n=s.get("orgs")
if not (safe(n) and n>=1) or len(rows)!=n or any("org_%d"%(i+1) not in rows for i in range(int(n))): out("backlog_ops_bound_quiet_direct_rows")
for k in R:
  if k not in t: out("backlog_ops_bound_quiet_direct_total_missing")
  if any(k not in o for o in orgs) or sum(o[k] for o in orgs)!=t[k]: out("backlog_ops_bound_quiet_direct_sum")
for o in orgs:
  rg=o.get("guarantee")
  if not isinstance(rg,str) or rg not in G or (rg=="observed_quiet_direct_waiting")!=any(o[k]>0 for k in R): out("backlog_ops_bound_quiet_row_guarantee")
if g!=G[max(G.index(o["guarantee"]) for o in orgs)]: out("backlog_ops_bound_quiet_row_combination")
out("ok")' "$1"
}

# From a deploy run's log: the live readback (PRIVATE_INGEST_LIVE_READBACK_PASS) createdOn, in epoch ms.
readback_created_ms() { # $1 deploy log
  python3 -I -c 'import json,sys,datetime
for line in open(sys.argv[1], errors="replace"):
    if "PRIVATE_INGEST_LIVE_READBACK_PASS" not in line or "{" not in line: continue
    try: r=json.loads(line[line.index("{"):])
    except Exception: continue
    if r.get("status")=="PRIVATE_INGEST_LIVE_READBACK_PASS" and r.get("createdOn"):
        t=datetime.datetime.fromisoformat(r["createdOn"].replace("Z","+00:00"))
        print(int(t.timestamp()*1000)); break' "$1"
}

set_stop_list() { # $1 = add|remove; writes the variable, re-reads it, keeps the pre-image
  local raw cur next want at0 at1
  at0=$(var_updated_at "$STOP_VAR") || die "cannot read $STOP_VAR"; raw=$(env_var "$STOP_VAR") || die "cannot read $STOP_VAR"
  cur=$(printf '%s' "$raw" | tr ',' '\n' | grep -v '^$' || true)
  if [ "$1" = add ]; then next=$(printf '%s\n%s\n' "$cur" "$ORGS" | grep -v '^$' | LC_ALL=C sort -u)
  else next=$(printf '%s\n' "$cur" | grep -v '^$' | grep -vxF -f <(printf '%s\n' "$ORGS") || true); fi
  want=$(printf '%s\n' "$next" | grep -v '^$' | paste -sd, - || true)
  [ "${#want}" -le "$STOP_LIST_MAX_BYTES" ] || die "stop list would be ${#want} bytes (cap $STOP_LIST_MAX_BYTES): unstop earlier cohorts first"
  # Never write an empty list (backstop; unstop-plan refuses this before its intent): the operator admits no unbind of
  # INGEST_HTTP_ADMISSION_STOPPED_ORGS, so the plan would refuse AFTER the variable was emptied, leaving config that
  # no longer matches the live Worker and every later ingest plan refusing.
  [ -n "$want" ] || die "$1 would empty $STOP_VAR: the operator admits no unbind of the Worker's stop list; the cohort stays stopped (its markers carry the stop)"
  printf '%s' "$raw" > "$STATE/stop-list-before-$1"
  # No compare-and-set exists for GitHub variables. On the single executor no other runner writes; this re-check, right
  # before the write, catches any other edit since the read (to API latency); the read-back catches one after it.
  at1=$(var_updated_at "$STOP_VAR") || die "cannot read $STOP_VAR"; [ "$at1" = "$at0" ] || die "$STOP_VAR was edited since it was read ($at0 -> $at1); rerun"
  printf '%s' "$want" | gh variable set "$STOP_VAR" -R "$R" --env "$INGEST_ENV" || die "writing $STOP_VAR failed"
  local back; back=$(env_var "$STOP_VAR") || die "cannot read back $STOP_VAR"
  [ "$back" = "$want" ] || die "$STOP_VAR does not read back as written (concurrent writer?); pre-image in $STATE/stop-list-before-$1"
  log "stop list $1: $(printf '%s\n' "$cur" | grep -c . || true) -> $(printf '%s\n' "$want" | tr ',' '\n' | grep -c . || true) orgs"
}

# How many cohort orgs the live stop list holds: read FIRST (a failed read stops the script), then exact set
# membership of distinct entries, so duplicates cannot inflate it and a failed read can never read as 0.
stopped_count() {
  local raw; raw=$(env_var "$STOP_VAR") || exit 1
  LC_ALL=C comm -12 <(printf '%s' "$raw" | tr ',' '\n' | grep -v '^$' | LC_ALL=C sort -u) <(printf '%s\n' "$ORGS") | grep -c . || true
}
need_all_stopped() { local c; c=$(stopped_count) || die "cannot read $STOP_VAR"; [[ "$c" =~ ^[0-9]+$ ]] && [ "$c" = "$N" ] || die "$1 ($c of $N cohort orgs on $STOP_VAR)"; }
need_none_stopped() { local c; c=$(stopped_count) || die "cannot read $STOP_VAR"; [[ "$c" =~ ^[0-9]+$ ]] && [ "$c" = 0 ] || die "$1 ($c of $N cohort orgs still on $STOP_VAR)"; }
# How many distinct live stop-list entries are NOT in this cohort (what an unstop would leave). A failed read stops.
others_stopped_count() {
  local raw; raw=$(env_var "$STOP_VAR") || exit 1
  LC_ALL=C comm -23 <(printf '%s' "$raw" | tr ',' '\n' | grep -v '^$' | LC_ALL=C sort -u) <(printf '%s\n' "$ORGS") | grep -c . || true
}

# The stop deploy must still be what serves. The ingest workflow can change the Worker before it fails, so ANY later
# deploy run (in progress, failed or cancelled included) disqualifies it. The live check itself is the latest quiet
# run: its credential step reads the live Worker's deployment, version and stop list (admission-stop.ts) and records
# stop_in_force; it must be fresh, so an approval wait before marker-execute means re-running quiet.
need_effective_stop() {
  local dep latest q age
  dep=$(get stop_deploy)
  latest=$(gh run list -R "$R" --workflow "$INGEST" --limit 50 --json databaseId,displayTitle | python3 -I -c 'import json,sys
runs=[r for r in json.load(sys.stdin) if str(r.get("displayTitle","")).startswith("private-ingest deploy ")]
print(max((r["databaseId"] for r in runs), default=""))') || die "cannot list $INGEST runs"
  [ "$latest" = "$dep" ] || die "ingest deploy run $latest came after this chain's stop deploy $dep"
  created=$(gh api "repos/$R/actions/runs/$dep" --jq .created_at) || die "cannot read run $dep"
  mirror_at=$(var_updated_at "$MIRROR_VAR") || die "cannot read $MIRROR_VAR"
  [[ "$mirror_at" < "$created" ]] || die "$MIRROR_VAR changed after the stop deploy: the deployed mirror is unproven"
  q=$(latest_quiet); [ -n "$q" ] || die "no quiet run in this chain"
  verify_quiet "$q"
  observed_ms=$(num "$STATE/quiet-$q.json" summary.read3_end)   # its last read; the stop was re-proven in force after it
  age=$(( $(date +%s) - observed_ms / 1000 ))
  [ "$age" -le "$QUIET_MAX_AGE_SECONDS" ] || die "the latest quiet observation (run $q) is ${age}s old (max $QUIET_MAX_AGE_SECONDS): run 'quiet $dep' again first"
  # An early local filter only: the protected job re-checks freshness itself after any environment approval, right
  # before the write (backlog-ops marker-execute), so environment protections stay as they are.
}

ingest_confirmation() { # the exact deploy confirmation (scripts/private-ingest-ci.ts preflightPrivateIngest)
  local overlap
  overlap=$(gh api "repos/$R/contents/config/cloudflare/private-ingest-production.json?ref=$SHA" --jq .content | base64 -d |
    python3 -I -c 'import json,sys; v=json.load(sys.stdin).get("sessionIngest",{}).get("overlapGeneration"); print("" if v is None else v)')
  echo "DEPLOY 96bulls-session-ingest $SHA PLAN $1${overlap:+ OVERLAP $overlap}"
}

CLOSED=$(get cleanup)
[ -z "$CLOSED" ] || [ "$PHASE" = preflight ] || die "this chain (scope $SCOPE at ${SHA:0:12}) is closed: a new cohort run needs a new sha or a new cohort"

case "$PHASE" in
preflight)
  need_dispatcher; need_main; need_idle "$BACKLOG"; need_idle "$INGEST"
  [ "$(env_var $MIRROR_VAR)" = on ] || die "$MIRROR_VAR is not on: the marker's control_mirror_on attestation would be false"
  [ "$(env_var $BY_MARKER_VAR)" = true ] || echo "WARN: $BY_MARKER_VAR is not true: unstop-plan will refuse; this cohort would stay on the stop list" >&2
  log "orgs=$N open=$(cut -d' ' -f1 < "$OPEN" 2>/dev/null || echo none) ready; next: scope" ;;
scope)
  need_dispatcher; need_main
  open_is_mine || open_is_free || die "cohort $(cut -d' ' -f1 < "$OPEN") is open on this executor: finish its cleanup first"
  printf '%s' "$ME_CHAIN" > "$OPEN"   # opened before any setting is written; a partial scope reruns after 'record scope_set none'
  begin scope_set
  for e in "$DRY_ENV" "$EXEC_ENV"; do printf '%s' "$CSV" | gh secret set BACKLOG_OPS_ORGS -R "$R" --env "$e" || die "setting BACKLOG_OPS_ORGS on $e failed"; done
  put scope_set 1; log "cohort open; BACKLOG_OPS_ORGS set on $DRY_ENV and $EXEC_ENV; next: stop-plan" ;;
stop-plan)
  need scope_set; need_dispatcher; need_main; need_idle "$INGEST"; own_open
  begin stop_plan
  set_stop_list add
  dispatch "$INGEST" plan; await "$DISPATCHED" stop-plan; put stop_plan "$DISPATCHED"
  log "review the plan (only $STOP_VAR may change), then: stop-deploy $DISPATCHED" ;;
stop-deploy)
  bind stop_plan; need_dispatcher; need_idle "$INGEST"; own_open
  need_all_stopped "the cohort is not wholly on the stop list"
  begin stop_deploy
  dispatch "$INGEST" deploy -f plan_run="$ARG" -f confirmation="$(ingest_confirmation "$ARG")"
  await "$DISPATCHED" stop-deploy
  ms=$(readback_created_ms "$STATE/stop-deploy-$DISPATCHED.log"); [[ "$ms" =~ ^[0-9]+$ ]] || die "stop deploy $DISPATCHED has no live readback in its log"
  printf '%s' "$ms" > "$STATE/stop-readback-created-ms"
  put stop_deploy "$DISPATCHED"; log "next: quiet $DISPATCHED" ;;
quiet)
  bind stop_deploy; need_dispatcher; need_idle "$BACKLOG"; own_open
  [ -z "$(get marker_execute)" ] || die "markers are already written for this chain"
  k="quiet.$(( $(quiet_count) + 1 ))"
  begin "$k"
  dispatch "$BACKLOG" admission-quiet-dry -f stop_deploy_run="$ARG"; await "$DISPATCHED" quiet
  verify_quiet "$DISPATCHED"; put "$k" "$DISPATCHED"; log "$k recorded; next: marker-dry (or marker-execute if it is recorded)" ;;
marker-dry)
  [ -n "$(latest_quiet)" ] || die "chain has no quiet run: run quiet first"; need_dispatcher; need_idle "$BACKLOG"; own_open
  begin marker_dry
  dispatch "$BACKLOG" marker-dry; await "$DISPATCHED" marker-dry
  verify_marker dry "$DISPATCHED"; put marker_dry "$DISPATCHED"; log "next: marker-execute $DISPATCHED" ;;
marker-execute)
  bind marker_dry; need stop_deploy
  verify_marker dry "$ARG"
  need_dispatcher; need_idle "$BACKLOG"; need_idle "$INGEST"; own_open
  [ "$(env_var $MIRROR_VAR)" = on ] || die "$MIRROR_VAR is not on: control_mirror_on cannot be attested"
  need_all_stopped "worker_http_admission_off cannot be attested"
  need_effective_stop
  # A quiet that credited direct-path attempts holds only while the attested deployment still serves. This runner has
  # no trusted read-back of that deployment, so it cannot re-verify it here and refuses (the protected job refuses too:
  # backlog_ops_bound_quiet_direct_no_readback). Re-run quiet without an attestation, or wire a read-back first.
  [ "$(rf "$STATE/quiet-$(latest_quiet).json" summary.guarantee)" != observed_quiet_direct_waiting ] ||
    die "the latest quiet credited direct-path attempts (observed_quiet_direct_waiting): the attested deployment cannot be re-verified before the write (no trusted deployment read-back is wired)"
  begin marker_execute
  # The protected job re-proves the stop, the mirror and this quiet observation itself, right before the write
  # (backlog-ops marker-execute: stop_deploy_run, quiet_run). Until that workflow change is on main this dispatch
  # fails closed: the workflow refuses the unknown inputs.
  q=$(latest_quiet)
  drop marker_execute_quiet; echo "marker_execute_quiet=$q" >> "$CHAIN"   # with the intent: the receipt must name this quiet run
  dispatch "$BACKLOG" marker-execute -f dry_run="$ARG" -f stop_deploy_run="$(get stop_deploy)" -f quiet_run="$q" \
    -f confirmation="MARKER-EXECUTE $SHA DRY $ARG EMPTY-LEDGER STOP $(get stop_deploy) QUIET $q ATTEST $SCOPE $ATTEST_CLAUSE"
  await "$DISPATCHED" marker-execute
  verify_marker execute "$DISPATCHED"; put marker_execute "$DISPATCHED"
  log "markers written=$(rf "$STATE/marker-execute-$DISPATCHED.json" summary.orgs_written) present=$(rf "$STATE/marker-execute-$DISPATCHED.json" summary.orgs_present); next: unstop-plan" ;;
unstop-plan)
  need marker_execute; verify_marker execute "$(get marker_execute)"
  need_dispatcher; need_main; need_idle "$INGEST"; own_open
  [ "$(env_var $BY_MARKER_VAR)" = true ] || die "$BY_MARKER_VAR is not true: removing the cohort would reopen SQL admission for marked orgs"
  # Before the intent: an unstop that would empty the list cannot deploy (no operator unbind of the stop list), so it
  # is refused with nothing recorded and nothing written. The cohort stays stopped; its markers carry the stop anyway.
  o=$(others_stopped_count) || die "cannot read $STOP_VAR"
  [[ "$o" =~ ^[0-9]+$ ]] && [ "$o" -gt 0 ] || die "unstop would empty $STOP_VAR ($o other orgs on it): the operator admits no unbind of the Worker's stop list; leave this cohort stopped and run cleanup"
  begin unstop_plan
  set_stop_list remove
  dispatch "$INGEST" plan; await "$DISPATCHED" unstop-plan; put unstop_plan "$DISPATCHED"
  log "review the plan (only $STOP_VAR may change), then: unstop-deploy $DISPATCHED" ;;
unstop-deploy)
  bind unstop_plan; need marker_execute; verify_marker execute "$(get marker_execute)"
  need_dispatcher; need_idle "$INGEST"; own_open
  [ "$(env_var $BY_MARKER_VAR)" = true ] || die "$BY_MARKER_VAR is not true"
  need_none_stopped "the unstop plan no longer matches the live stop list"
  begin unstop_deploy
  dispatch "$INGEST" deploy -f plan_run="$ARG" -f confirmation="$(ingest_confirmation "$ARG")"
  await "$DISPATCHED" unstop-deploy; put unstop_deploy "$DISPATCHED"; log "next: cleanup" ;;
cleanup)
  need_dispatcher; need_idle "$BACKLOG"; own_open   # also aborts a cohort whose scope never completed
  begin cleanup
  for e in "$DRY_ENV" "$EXEC_ENV"; do   # an already-absent secret (a partial earlier cleanup) is fine; anything else stops
    if ! out=$(gh secret delete BACKLOG_OPS_ORGS -R "$R" --env "$e" 2>&1); then
      case "$out" in *"HTTP 404"*|*"Not Found"*) ;; *) die "deleting BACKLOG_OPS_ORGS on $e failed ($out); 'record cleanup none', then rerun cleanup" ;; esac
    fi
  done
  put cleanup 1; rm -f "$OPEN"        # recorded first: an interrupted release leaves a closed chain, which frees the slot
  if [ -n "$(get unstop_deploy)" ]; then log "BACKLOG_OPS_ORGS removed; cohort complete"
  else log "BACKLOG_OPS_ORGS removed; cohort ABORTED before unstop (its orgs stay on the stop list)"; fi ;;
record)
  # Reconcile an interrupted phase from POSITIVE evidence about that attempt only:
  #   - its dispatch reported a run id ("<key>_dispatched"): only that id can be recorded, never 'none';
  #   - otherwise only 'none', and only after a definitive 4xx refusal, the settle time and a complete listing with
  #     no same-title run since the intent; anything else stays held (abort with cleanup, restart at a new sha).
  # Non-run phases (scope_set, cleanup) are idempotent: 'none' clears the intent and the phase reruns.
  key=$ARG val=$ARG2
  intent=$(get "${key}_intent"); [ -n "$intent" ] || die "no unreconciled intent for '$key'"
  [ -z "$(get "$key")" ] || die "chain already records $key"
  need_dispatcher; own_open
  case "$key" in
    scope_set|cleanup)
      [ "$val" = none ] || die "record $key takes only 'none' (the phase is idempotent: rerun it)"
      drop "${key}_intent"; drop "${key}_not_sent"
      log "intent for $key cleared; rerun the phase"; exit 0 ;;
    stop_plan|unstop_plan) wf=$INGEST mode=plan tag=${key//_/-} ;;
    stop_deploy|unstop_deploy) wf=$INGEST mode=deploy tag=${key//_/-} ;;
    quiet.[0-9]*) wf=$BACKLOG mode=admission-quiet-dry tag=quiet ;;
    marker_dry) wf=$BACKLOG mode=marker-dry tag=marker-dry ;;
    marker_execute) wf=$BACKLOG mode=marker-execute tag=marker-execute ;;
    *) die "unknown chain key '$key'" ;;
  esac
  known=$(get "${key}_dispatched")
  if [ -n "$known" ]; then
    [ "$val" = "$known" ] || die "this attempt dispatched run $known; only it can be recorded"
  else
    # No run id is known. 'none' needs: GitHub refused the dispatch with a 4xx (definitive: no run was created), the
    # settle time since the intent has passed, and a COMPLETE listing (paged back past the intent) shows no run with
    # this phase's title. Anything else stays held: an uncertain dispatch is never replayed, and a run is never
    # adopted by inference (stop and unstop plans share a title). To get out of a held attempt, abort the cohort
    # ('cleanup'; its orgs stay stopped, which is safe) and start a new chain at a new main sha.
    [ "$val" = none ] || die "no run id is known for this attempt: a run cannot be adopted by inference. Abort with 'cleanup' and restart at a new sha"
    if [ -n "$(get "${key}_not_sent")" ]; then
      # The attempt stopped before any request left this host (e.g. a queued run blocked the dispatch after the
      # stop-list write, which is idempotent on rerun): nothing to reconcile on GitHub's side.
      drop "${key}_intent"; drop "${key}_not_sent"
      log "intent for $key cleared: the attempt stopped before dispatching; rerun the phase"; exit 0
    fi
    [ -n "$(get "${key}_dispatch_rejected")" ] || die "the dispatch did not fail with a definitive 4xx: a run may exist. Abort with 'cleanup' and restart at a new sha"
    waited=$(python3 -I -c 'import sys,datetime
t=datetime.datetime.strptime(sys.argv[1],"%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=datetime.timezone.utc)
print(int((datetime.datetime.now(datetime.timezone.utc)-t).total_seconds()))' "$intent")
    [ "$waited" -ge "$NONE_SETTLE_SECONDS" ] || die "wait $(( NONE_SETTLE_SECONDS - waited ))s more before 'record $key none'"
    cands=$(gh run list -R "$R" --workflow "$wf" --event workflow_dispatch --limit 500 \
      --json databaseId,createdAt,displayTitle | python3 -I -c 'import json,sys,datetime
title,intent=sys.argv[1:3]
since=(datetime.datetime.strptime(intent,"%Y-%m-%dT%H:%M:%SZ")-datetime.timedelta(seconds=60)).strftime("%Y-%m-%dT%H:%M:%SZ")
runs=json.load(sys.stdin)
# Complete only if the listing reaches back past the intent (or holds every run there is).
if len(runs)>=500 and min(r.get("createdAt","") for r in runs)>=since: print("INCOMPLETE"); sys.exit(0)
print(" ".join(str(r["databaseId"]) for r in runs if r.get("displayTitle")==title and r.get("createdAt","")>=since))' "$(run_title "$wf" "$mode")" "$intent") || die "cannot list $wf runs"
    [ "$cands" != INCOMPLETE ] || die "the run listing does not reach back to the intent: held"
    [ -z "$cands" ] || die "ambiguous: $wf $mode run(s) $cands exist since $intent and none is known to be this attempt's. Abort with 'cleanup' and restart at a new sha"
    drop "${key}_intent"; drop "${key}_dispatch_rejected"
    log "dispatch refused (4xx) and no run since $intent: intent for $key cleared; rerun the phase"; exit 0
  fi
  ME=$(gh api user --jq .login)
  seen=$(gh api "repos/$R/actions/runs/$val" \
    --jq '"\(.event)|\(.head_branch)|\(.head_sha)|\(.display_title)|\(.triggering_actor.login)"')
  [ "$seen" = "workflow_dispatch|main|$SHA|$(run_title "$wf" "$mode")|$ME" ] || die "run $val is not this chain's $key dispatch ($seen)"
  await "$val" "$tag"
  case "$key" in
    marker_dry) verify_marker dry "$val" ;;
    marker_execute) verify_marker execute "$val" ;;
    quiet.[0-9]*) verify_quiet "$val" ;;
    stop_deploy) ms=$(readback_created_ms "$STATE/stop-deploy-$val.log"); [[ "$ms" =~ ^[0-9]+$ ]] || die "no live readback in $val"; printf '%s' "$ms" > "$STATE/stop-readback-created-ms" ;;
  esac
  put "$key" "$val"; log "recorded $key=$val after verification" ;;
*) die "unknown phase $PHASE" ;;
esac
