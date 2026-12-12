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
#   cleanup         delete the BACKLOG_OPS_ORGS secret and release the claim; closes the chain       [deletes a secret]
#   record          reconcile an interrupted phase: record <key> <run id> (verified as this chain's dispatch) or
#                   record <key> none (the phase had no effect: re-run it)
#
# Every phase is bound into one chain per (scope, sha): $STATE/chain records each step's run id, and each phase
# refuses unless the steps before it are recorded for the same scope and sha and their receipts still verify.
#
# Single writer: the shared settings (the stop list and BACKLOG_OPS_ORGS) are mutated only under a CLAIM held in
# GitHub itself (the variable DIRECT_S3_COHORT_CLAIM on the ingest environment), so a second host or state root
# cannot take a cohort while one is open; every mutating phase re-checks that the claim is still this chain's.
# A local lock additionally serializes invocations on one host. Before any side effect a phase records its intent;
# a replay of a phase whose intent has no recorded result refuses until `record` reconciles it.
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
CLAIM_VAR=DIRECT_S3_COHORT_CLAIM
CLAIM_SETTLE_SECONDS=${DIRECT_S3_CLAIM_SETTLE_SECONDS:-5}
PINNED_DISPATCHERS="khaliqgant AgentRelayBot"
ATTEST_CLAUSE="worker_http_admission_off,control_mirror_on"
STOP_LIST_MAX_BYTES=5000
POLL=${DIRECT_S3_POLL_SECONDS:-20}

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

LOCK=$ROOT/.lock
mkdir "$LOCK" 2>/dev/null || die "another runner invocation holds $LOCK (remove it only if no runner is running)"
trap 'rmdir "$LOCK" 2>/dev/null || true' EXIT

log() { echo "$(date -u +%FT%TZ) $SCOPE ${SHA:0:12} $PHASE $*" >> "$STATE/journal.txt"; echo "$*"; }
get() { { grep -m1 "^$1=" "$CHAIN" || true; } | cut -d= -f2-; }
put() { [ -z "$(get "$1")" ] || die "chain already records $1=$(get "$1") for this scope and sha"; echo "$1=$2" >> "$CHAIN"; }
# begin <key>: before any side effect. Refuses a replay (result already recorded) and an unreconciled earlier attempt
# (intent recorded, no result: it may have acted, e.g. a dispatch that created a run but reported failure).
begin() {
  [ -z "$(get "$1")" ] || die "chain already records $1=$(get "$1"): $PHASE already done for this scope and sha"
  [ -z "$(get "$1_intent")" ] || die "an earlier $PHASE attempt may have acted ($1_intent recorded, no result): inspect it, then 'record $1 <run id>' or 'record $1 none'"
  echo "$1_intent=$(date -u +%FT%TZ)" >> "$CHAIN"
}
need() { [ -n "$(get "$1")" ] || die "chain has no $1 for this scope and sha: run that phase first"; }
bind() { need "$1"; [ "$ARG" = "$(get "$1")" ] || die "$PHASE must bind this chain's $1 run $(get "$1"), not '$ARG'"; }

need_main() { [ "$(gh api "repos/$R/git/ref/heads/main" --jq .object.sha)" = "$SHA" ] || die "main moved off $SHA (freeze broken)"; }
ME=""
need_dispatcher() {
  ME=$(gh api user --jq .login)
  for d in $PINNED_DISPATCHERS; do [ "$ME" = "$d" ] && return 0; done
  die "gh login '$ME' is not a pinned dispatcher; the workflow gates would refuse the run"
}
need_idle() {
  local busy; busy=$(gh run list -R "$R" --workflow "$1" --limit 20 --json status --jq '[.[]|select(.status!="completed")]|length')
  [ "$busy" = 0 ] || die "$1 has a run in progress"
}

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

# The GitHub-side claim: "<scope>/<sha>/<nonce>". Taken by `scope`, released by `cleanup`.
own_claim() {
  local mine cur; mine=$(get claim); [ -n "$mine" ] || die "this chain holds no claim (run scope first)"
  cur=$(env_var "$CLAIM_VAR"); [ "$cur" = "$mine" ] || die "the cohort claim is '$cur', not this chain's: another runner owns the shared settings"
}
take_claim() {
  local cur nonce want
  cur=$(env_var "$CLAIM_VAR"); [ -z "$cur" ] || die "the cohort claim is held by '$cur': finish or release that cohort first"
  nonce=$(od -An -N8 -tx1 /dev/urandom | tr -d ' \n'); want="$SCOPE/$SHA/$nonce"
  printf '%s' "$want" | gh variable set "$CLAIM_VAR" -R "$R" --env "$INGEST_ENV" || die "writing $CLAIM_VAR failed"
  sleep "$CLAIM_SETTLE_SECONDS"   # a racing claimant's write lands in this window; the re-read sees whoever won
  [ "$(env_var "$CLAIM_VAR")" = "$want" ] || die "lost the cohort claim to another runner"
  echo "claim=$want" >> "$CHAIN"
}

run_title() { case "$1" in "$BACKLOG") echo "backlog ops $2 $SHA" ;; "$INGEST") echo "private-ingest $2 $SHA" ;; esac; }

# Dispatch and bind the run THIS invocation created. gh prints the created run's URL; the id is taken from it, never
# guessed from a listing. The run must then be a workflow_dispatch on main at $SHA, titled exactly for this mode and
# triggered by this dispatcher. A failed dispatch stops at once (no polling for "some" run).
DISPATCHED=""
dispatch() {
  local wf=$1 mode=$2; shift 2
  need_main
  local out id seen
  out=$(gh workflow run "$wf" -R "$R" --ref main -f mode="$mode" -f sha="$SHA" "$@" 2>&1) || die "dispatch of $wf $mode failed: $out"
  id=$(printf '%s\n' "$out" | sed -nE "s#.*github\.com/$R/actions/runs/([0-9]+).*#\1#p" | head -1)
  [ -n "$id" ] || die "gh did not report the created run for $wf $mode (needs gh >= 2.50): $out"
  seen=$(gh api "repos/$R/actions/runs/$id" \
    --jq '"\(.event)|\(.head_branch)|\(.head_sha)|\(.display_title)|\(.triggering_actor.login)"')
  [ "$seen" = "workflow_dispatch|main|$SHA|$(run_title "$wf" "$mode")|$ME" ] || die "run $id is not this dispatch ($seen)"
  DISPATCHED=$id
}

# Wait for a run, keep its log and receipt, require success.
await() {
  local id=$1 tag=$2 c
  while [ "$(gh run view "$id" -R "$R" --json status --jq .status)" != completed ]; do sleep "$POLL"; done
  c=$(gh run view "$id" -R "$R" --json conclusion --jq .conclusion)
  gh run view "$id" -R "$R" --log > "$STATE/$tag-$id.log" 2>/dev/null || true
  { grep -m1 'backlog_ops_receipt' "$STATE/$tag-$id.log" || true; } | sed 's/.*backlog_ops_receipt //' > "$STATE/$tag-$id.json"
  log "$tag run $id $c"
  [ "$c" = success ] || die "$tag run $id concluded $c (log: $STATE/$tag-$id.log)"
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
verify_marker() { # $1 dry|execute, $2 run id
  local j=$STATE/marker-$1-$2.json ready present written refused orgs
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
    [ $((written + present)) = "$N" ] && [ "$ready" = 0 ] || die "marker-execute: written+present != $N"
  fi
}

# The quiet receipt must pass for every org AND observe exactly this chain's stop deploy: its stop_at is the live
# readback createdOn that this chain's stop-deploy run recorded.
verify_quiet() { # $1 run id
  local j=$STATE/quiet-$1.json want
  verify_envelope "$j" admission-quiet-dry "$1"
  [ "$(rf "$j" summary.verdict)" = pass ] || die "quiet verdict '$(rf "$j" summary.verdict)'"
  [ "$(num "$j" summary.orgs)" = "$N" ] || die "quiet covered $(rf "$j" summary.orgs) orgs, the cohort has $N"
  want=$(cat "$STATE/stop-readback-created-ms" 2>/dev/null || true)
  [[ "$want" =~ ^[0-9]+$ ]] || die "no live readback recorded for this chain's stop deploy"
  [ "$(rf "$j" summary.stop_at)" = "$want" ] || die "quiet observed stop_at $(rf "$j" summary.stop_at), not this chain's stop deploy ($want)"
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
  at0=$(var_updated_at "$STOP_VAR"); raw=$(env_var "$STOP_VAR")
  cur=$(printf '%s' "$raw" | tr ',' '\n' | grep -v '^$' || true)
  if [ "$1" = add ]; then next=$(printf '%s\n%s\n' "$cur" "$ORGS" | grep -v '^$' | LC_ALL=C sort -u)
  else next=$(printf '%s\n' "$cur" | grep -v '^$' | grep -vxF -f <(printf '%s\n' "$ORGS") || true); fi
  want=$(printf '%s\n' "$next" | grep -v '^$' | paste -sd, - || true)
  [ "${#want}" -le "$STOP_LIST_MAX_BYTES" ] || die "stop list would be ${#want} bytes (cap $STOP_LIST_MAX_BYTES): unstop earlier cohorts first"
  printf '%s' "$raw" > "$STATE/stop-list-before-$1"
  # No compare-and-set exists for GitHub variables. Under the claim no other runner writes; this re-check, right
  # before the write, catches any other edit since the read (to API latency); the read-back catches one after it.
  at1=$(var_updated_at "$STOP_VAR"); [ "$at1" = "$at0" ] || die "$STOP_VAR was edited since it was read ($at0 -> $at1); rerun"
  printf '%s' "$want" | gh variable set "$STOP_VAR" -R "$R" --env "$INGEST_ENV" || die "writing $STOP_VAR failed"
  [ "$(env_var "$STOP_VAR")" = "$want" ] || die "$STOP_VAR does not read back as written (concurrent writer?); pre-image in $STATE/stop-list-before-$1"
  log "stop list $1: $(printf '%s\n' "$cur" | grep -c . || true) -> $(printf '%s\n' "$want" | tr ',' '\n' | grep -c . || true) orgs"
}

# How many cohort orgs the live stop list holds: read FIRST (a failed read stops the script), then exact set
# membership of distinct entries, so duplicates cannot inflate it and a failed read can never read as 0.
stopped_count() {
  local raw; raw=$(env_var "$STOP_VAR")
  LC_ALL=C comm -12 <(printf '%s' "$raw" | tr ',' '\n' | grep -v '^$' | LC_ALL=C sort -u) <(printf '%s\n' "$ORGS") | grep -c . || true
}
need_all_stopped() { local c; c=$(stopped_count); [ "$c" = "$N" ] || die "$1 ($c of $N cohort orgs on $STOP_VAR)"; }
need_none_stopped() { local c; c=$(stopped_count); [ "$c" = 0 ] || die "$1 ($c of $N cohort orgs still on $STOP_VAR)"; }

# The stop deploy must still be what serves: no later successful ingest deploy, and the fence mirror (baked into
# that deploy) unchanged since before it was created.
need_effective_stop() {
  local dep latest created mirror_at
  dep=$(get stop_deploy)
  latest=$(gh run list -R "$R" --workflow "$INGEST" --status success --limit 50 --json databaseId,displayTitle \
    --jq '[.[]|select(.displayTitle|startswith("private-ingest deploy "))][0].databaseId')
  [ "$latest" = "$dep" ] || die "a later ingest deploy ($latest) replaced this chain's stop deploy $dep"
  created=$(gh api "repos/$R/actions/runs/$dep" --jq .created_at)
  mirror_at=$(gh api "repos/$R/environments/$INGEST_ENV/variables/$MIRROR_VAR" --jq .updated_at)
  [[ "$mirror_at" < "$created" ]] || die "$MIRROR_VAR changed after the stop deploy: the deployed mirror is unproven"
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
  log "orgs=$N claim='$(env_var $CLAIM_VAR)' ready; next: scope" ;;
scope)
  need_dispatcher; need_main
  [ -z "$(get claim)" ] || die "this chain already holds a claim: scope already ran"
  take_claim
  begin scope_set
  for e in "$DRY_ENV" "$EXEC_ENV"; do printf '%s' "$CSV" | gh secret set BACKLOG_OPS_ORGS -R "$R" --env "$e" || die "setting BACKLOG_OPS_ORGS on $e failed"; done
  put scope_set 1; log "claim taken; BACKLOG_OPS_ORGS set on $DRY_ENV and $EXEC_ENV; next: stop-plan" ;;
stop-plan)
  need scope_set; need_dispatcher; need_main; need_idle "$INGEST"; own_claim
  begin stop_plan
  set_stop_list add
  dispatch "$INGEST" plan; put stop_plan_dispatched "$DISPATCHED"; await "$DISPATCHED" stop-plan; put stop_plan "$DISPATCHED"
  log "review the plan (only $STOP_VAR may change), then: stop-deploy $DISPATCHED" ;;
stop-deploy)
  bind stop_plan; need_dispatcher; need_idle "$INGEST"; own_claim
  need_all_stopped "the cohort is not wholly on the stop list"
  begin stop_deploy
  dispatch "$INGEST" deploy -f plan_run="$ARG" -f confirmation="$(ingest_confirmation "$ARG")"
  put stop_deploy_dispatched "$DISPATCHED"; await "$DISPATCHED" stop-deploy
  ms=$(readback_created_ms "$STATE/stop-deploy-$DISPATCHED.log"); [[ "$ms" =~ ^[0-9]+$ ]] || die "stop deploy $DISPATCHED has no live readback in its log"
  printf '%s' "$ms" > "$STATE/stop-readback-created-ms"
  put stop_deploy "$DISPATCHED"; log "next: quiet $DISPATCHED" ;;
quiet)
  bind stop_deploy; need_dispatcher; need_idle "$BACKLOG"; own_claim
  begin quiet
  dispatch "$BACKLOG" admission-quiet-dry -f stop_deploy_run="$ARG"; put quiet_dispatched "$DISPATCHED"; await "$DISPATCHED" quiet
  verify_quiet "$DISPATCHED"; put quiet "$DISPATCHED"; log "next: marker-dry" ;;
marker-dry)
  need quiet; need_dispatcher; need_idle "$BACKLOG"; own_claim
  begin marker_dry
  dispatch "$BACKLOG" marker-dry; put marker_dry_dispatched "$DISPATCHED"; await "$DISPATCHED" marker-dry
  verify_marker dry "$DISPATCHED"; put marker_dry "$DISPATCHED"; log "next: marker-execute $DISPATCHED" ;;
marker-execute)
  bind marker_dry; need stop_deploy; need quiet
  verify_marker dry "$ARG"; verify_quiet "$(get quiet)"
  need_dispatcher; need_idle "$BACKLOG"; need_idle "$INGEST"; own_claim
  [ "$(env_var $MIRROR_VAR)" = on ] || die "$MIRROR_VAR is not on: control_mirror_on cannot be attested"
  need_all_stopped "worker_http_admission_off cannot be attested"
  need_effective_stop
  begin marker_execute
  dispatch "$BACKLOG" marker-execute -f dry_run="$ARG" \
    -f confirmation="MARKER-EXECUTE $SHA DRY $ARG EMPTY-LEDGER ATTEST $SCOPE $ATTEST_CLAUSE"
  put marker_execute_dispatched "$DISPATCHED"; await "$DISPATCHED" marker-execute
  verify_marker execute "$DISPATCHED"; put marker_execute "$DISPATCHED"
  log "markers written=$(rf "$STATE/marker-execute-$DISPATCHED.json" orgs_written) present=$(rf "$STATE/marker-execute-$DISPATCHED.json" orgs_present); next: unstop-plan" ;;
unstop-plan)
  need marker_execute; verify_marker execute "$(get marker_execute)"
  need_dispatcher; need_main; need_idle "$INGEST"; own_claim
  [ "$(env_var $BY_MARKER_VAR)" = true ] || die "$BY_MARKER_VAR is not true: removing the cohort would reopen SQL admission for marked orgs"
  begin unstop_plan
  set_stop_list remove
  dispatch "$INGEST" plan; put unstop_plan_dispatched "$DISPATCHED"; await "$DISPATCHED" unstop-plan; put unstop_plan "$DISPATCHED"
  log "review the plan (only $STOP_VAR may change), then: unstop-deploy $DISPATCHED" ;;
unstop-deploy)
  bind unstop_plan; need marker_execute; verify_marker execute "$(get marker_execute)"
  need_dispatcher; need_idle "$INGEST"; own_claim
  [ "$(env_var $BY_MARKER_VAR)" = true ] || die "$BY_MARKER_VAR is not true"
  need_none_stopped "the unstop plan no longer matches the live stop list"
  begin unstop_deploy
  dispatch "$INGEST" deploy -f plan_run="$ARG" -f confirmation="$(ingest_confirmation "$ARG")"
  put unstop_deploy_dispatched "$DISPATCHED"; await "$DISPATCHED" unstop-deploy; put unstop_deploy "$DISPATCHED"; log "next: cleanup" ;;
cleanup)
  need scope_set; need_dispatcher; need_idle "$BACKLOG"; own_claim
  begin cleanup
  for e in "$DRY_ENV" "$EXEC_ENV"; do   # an already-absent secret (a partial earlier cleanup) is fine; anything else stops
    if ! out=$(gh secret delete BACKLOG_OPS_ORGS -R "$R" --env "$e" 2>&1); then
      case "$out" in *"HTTP 404"*|*"Not Found"*) ;; *) die "deleting BACKLOG_OPS_ORGS on $e failed ($out); record cleanup none, then rerun cleanup" ;; esac
    fi
  done
  printf '%s' "" | gh variable set "$CLAIM_VAR" -R "$R" --env "$INGEST_ENV" || die "releasing $CLAIM_VAR failed; record cleanup none, then rerun cleanup"
  put cleanup 1
  if [ -n "$(get unstop_deploy)" ]; then log "claim released; BACKLOG_OPS_ORGS removed; cohort complete"
  else log "claim released; BACKLOG_OPS_ORGS removed; cohort ABORTED before unstop (its orgs stay on the stop list)"; fi ;;
record)
  # Reconcile an interrupted phase. <key> is the chain key of the phase (stop_plan, stop_deploy, quiet, marker_dry,
  # marker_execute, unstop_plan, unstop_deploy, scope_set, cleanup).
  key=$ARG val=$ARG2
  [ -n "$(get "${key}_intent")" ] || die "no unreconciled intent for '$key'"
  [ -z "$(get "$key")" ] || die "chain already records $key"
  need_dispatcher
  if [ "$val" = none ]; then
    # The earlier attempt had no lasting effect: clear the intent so the phase can run again.
    grep -v "^${key}_intent=\|^${key}_dispatched=" "$CHAIN" > "$CHAIN.tmp"; mv "$CHAIN.tmp" "$CHAIN"
    log "intent for $key cleared by operator (no effect); rerun the phase"
  else
    [[ "$val" =~ ^[0-9]+$ ]] || die "record needs a run id or 'none'"
    case "$key" in
      stop_plan|unstop_plan) wf=$INGEST mode=plan tag=${key//_/-} ;;
      stop_deploy|unstop_deploy) wf=$INGEST mode=deploy tag=${key//_/-} ;;
      quiet) wf=$BACKLOG mode=admission-quiet-dry tag=quiet ;;
      marker_dry) wf=$BACKLOG mode=marker-dry tag=marker-dry ;;
      marker_execute) wf=$BACKLOG mode=marker-execute tag=marker-execute ;;
      *) die "record <run id> applies to run phases only; use 'record $key none' and rerun" ;;
    esac
    seen=$(gh api "repos/$R/actions/runs/$val" \
      --jq '"\(.event)|\(.head_branch)|\(.head_sha)|\(.display_title)|\(.triggering_actor.login)"')
    [ "$seen" = "workflow_dispatch|main|$SHA|$(run_title "$wf" "$mode")|$ME" ] || die "run $val is not this chain's $key dispatch ($seen)"
    await "$val" "$tag"
    case "$key" in
      marker_dry) verify_marker dry "$val" ;;
      marker_execute) verify_marker execute "$val" ;;
      quiet) verify_quiet "$val" ;;
      stop_deploy) ms=$(readback_created_ms "$STATE/stop-deploy-$val.log"); [[ "$ms" =~ ^[0-9]+$ ]] || die "no live readback in $val"; printf '%s' "$ms" > "$STATE/stop-readback-created-ms" ;;
    esac
    put "$key" "$val"; log "recorded $key=$val after verification"
  fi ;;
*) die "unknown phase $PHASE" ;;
esac
