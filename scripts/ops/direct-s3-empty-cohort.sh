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
#   cleanup         delete the BACKLOG_OPS_ORGS secret this runner set                               [deletes a secret]
#
# Every phase is bound into one chain per (scope, sha): $STATE/chain records each step's run id, and each phase
# refuses unless the steps before it are recorded for the same scope and sha and their receipts still verify.
#
# Single executor: one host-wide lock (mkdir) serializes runner invocations; the shared stop list and the shared
# BACKLOG_OPS_ORGS secret are owned by this runner (one executor host). After a write the stop list is re-read and
# must equal exactly what was written.
#
# Stop rule: a non-success run, a refused org, a moved main, a scope mismatch or a broken chain exits nonzero and the
# cohort stays where it is (a stopped org's uploads get a retryable 503; the desktop keeps its batches).
#
# Privacy: org ids live only in the cohort file (mode 0600) and the GitHub secret/variable; never printed. Logs,
# receipts and the chain stay under $STATE (0700). No credential is handled: gh must already be authenticated as a
# pinned dispatcher (khaliqgant or AgentRelayBot, src/hoopdb/schema-release-contract.ts).
#
# usage: direct-s3-empty-cohort.sh <phase> <cohort-file> <main-sha> [run id]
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
PINNED_DISPATCHERS="khaliqgant AgentRelayBot"
ATTEST_CLAUSE="worker_http_admission_off,control_mirror_on"
STOP_LIST_MAX_BYTES=5000
POLL=${DIRECT_S3_POLL_SECONDS:-20}

die() { echo "STOP: $*" >&2; exit 1; }
[ $# -ge 3 ] || die "usage: $0 <phase> <cohort-file> <main-sha> [run id]"
PHASE=$1 COHORT=$2 SHA=$3 ARG=${4:-}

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

# Receipt field reader (python stdlib, isolated): the top level first (where backlog-ops puts scope), then summary.
rf() { python3 -I -c 'import json,sys
try: r=json.load(open(sys.argv[1]))
except Exception: print(""); sys.exit(0)
for src in (r, r.get("summary") or {}):
    v=src
    for k in sys.argv[2].split("."): v=v.get(k) if isinstance(v,dict) else None
    if v is not None: print(v); sys.exit(0)
print("")' "$1" "$2"; }
num() { local v; v=$(rf "$1" "$2"); [[ "$v" =~ ^[0-9]+$ ]] || die "receipt $1 has no numeric $2"; printf '%s' "$v"; }

# The marker receipt checks, reused whenever a later phase re-verifies the chain.
verify_marker() { # $1 receipt, $2 dry|execute
  local j=$1 ready present written refused orgs
  [ -s "$j" ] || die "missing marker receipt $j"
  [ "$(rf "$j" scope)" = "$SCOPE" ] || die "marker receipt scope '$(rf "$j" scope)' != $SCOPE"
  orgs=$(num "$j" orgs); refused=$(num "$j" orgs_refused)
  ready=$(num "$j" orgs_ready); present=$(num "$j" orgs_present); written=$(num "$j" orgs_written)
  [ "$orgs" = "$N" ] || die "marker receipt covers $orgs orgs, the cohort has $N"
  [ "$refused" = 0 ] || die "marker refused $refused orgs (see $j)"
  [ "$(rf "$j" sql)" = empty ] || die "marker sql=$(rf "$j" sql): not an empty-ledger cohort"
  [ "$(rf "$j" stop)" = absent ] || die "deployment-wide stop is '$(rf "$j" stop)'"
  if [ "$2" = dry ]; then
    [ "$(rf "$j" mode)" = dry_run ] || die "not a dry-run marker receipt"
    [ $((ready + present)) = "$N" ] && [ "$written" = 0 ] || die "marker-dry: ready+present != $N"
  else
    [ "$(rf "$j" mode)" = execute ] || die "not an execute marker receipt"
    [ $((written + present)) = "$N" ] && [ "$ready" = 0 ] || die "marker-execute: written+present != $N"
  fi
}

set_stop_list() { # $1 = add|remove; writes the variable, re-reads it, keeps the pre-image
  local raw cur next want
  raw=$(env_var "$STOP_VAR")
  cur=$(printf '%s' "$raw" | tr ',' '\n' | grep -v '^$' || true)
  if [ "$1" = add ]; then next=$(printf '%s\n%s\n' "$cur" "$ORGS" | grep -v '^$' | LC_ALL=C sort -u)
  else next=$(printf '%s\n' "$cur" | grep -v '^$' | grep -vxF -f <(printf '%s\n' "$ORGS") || true); fi
  want=$(printf '%s\n' "$next" | grep -v '^$' | paste -sd, - || true)
  [ "${#want}" -le "$STOP_LIST_MAX_BYTES" ] || die "stop list would be ${#want} bytes (cap $STOP_LIST_MAX_BYTES): unstop earlier cohorts first"
  printf '%s' "$raw" > "$STATE/stop-list-before-$1"
  printf '%s' "$want" | gh variable set "$STOP_VAR" -R "$R" --env "$INGEST_ENV" || die "writing $STOP_VAR failed"
  [ "$(env_var "$STOP_VAR")" = "$want" ] || die "$STOP_VAR does not read back as written (concurrent writer?); pre-image in $STATE/stop-list-before-$1"
  log "stop list $1: $(printf '%s\n' "$cur" | grep -c . || true) -> $(printf '%s\n' "$want" | tr ',' '\n' | grep -c . || true) orgs"
}

stopped_count() { env_var "$STOP_VAR" | tr ',' '\n' | { grep -cxF -f <(printf '%s\n' "$ORGS") || true; }; }

ingest_confirmation() { # the exact deploy confirmation (scripts/private-ingest-ci.ts preflightPrivateIngest)
  local overlap
  overlap=$(gh api "repos/$R/contents/config/cloudflare/private-ingest-production.json?ref=$SHA" --jq .content | base64 -d |
    python3 -I -c 'import json,sys; v=json.load(sys.stdin).get("sessionIngest",{}).get("overlapGeneration"); print("" if v is None else v)')
  echo "DEPLOY 96bulls-session-ingest $SHA PLAN $1${overlap:+ OVERLAP $overlap}"
}

OWNER=$ROOT/.backlog-ops-orgs-owner   # which scope/sha the shared BACKLOG_OPS_ORGS secret currently holds

case "$PHASE" in
preflight)
  need_dispatcher; need_main; need_idle "$BACKLOG"; need_idle "$INGEST"
  [ "$(env_var $MIRROR_VAR)" = on ] || die "$MIRROR_VAR is not on: the marker's control_mirror_on attestation would be false"
  [ "$(env_var $BY_MARKER_VAR)" = true ] || echo "WARN: $BY_MARKER_VAR is not true: unstop-plan will refuse; this cohort would stay on the stop list" >&2
  log "orgs=$N ready; next: scope" ;;
scope)
  need_dispatcher; need_main
  if [ -s "$OWNER" ] && [ "$(cat "$OWNER")" != "$SCOPE/$SHA" ]; then die "BACKLOG_OPS_ORGS is held by $(cat "$OWNER"): finish its cleanup first"; fi
  echo "$SCOPE/$SHA" > "$OWNER"
  for e in "$DRY_ENV" "$EXEC_ENV"; do printf '%s' "$CSV" | gh secret set BACKLOG_OPS_ORGS -R "$R" --env "$e" || die "setting BACKLOG_OPS_ORGS on $e failed"; done
  put scope_set 1; log "BACKLOG_OPS_ORGS set on $DRY_ENV and $EXEC_ENV; next: stop-plan" ;;
stop-plan)
  need scope_set; need_dispatcher; need_main; need_idle "$INGEST"
  set_stop_list add
  dispatch "$INGEST" plan; await "$DISPATCHED" stop-plan; put stop_plan "$DISPATCHED"
  log "review the plan (only $STOP_VAR may change), then: stop-deploy $DISPATCHED" ;;
stop-deploy)
  bind stop_plan; need_dispatcher; need_idle "$INGEST"
  [ "$(stopped_count)" = "$N" ] || die "the cohort is not wholly on $STOP_VAR"
  dispatch "$INGEST" deploy -f plan_run="$ARG" -f confirmation="$(ingest_confirmation "$ARG")"
  await "$DISPATCHED" stop-deploy; put stop_deploy "$DISPATCHED"; log "next: quiet $DISPATCHED" ;;
quiet)
  bind stop_deploy; need_dispatcher; need_idle "$BACKLOG"
  dispatch "$BACKLOG" admission-quiet-dry -f stop_deploy_run="$ARG"; await "$DISPATCHED" quiet
  [ "$(rf "$STATE/quiet-$DISPATCHED.json" scope)" = "$SCOPE" ] || die "quiet receipt scope '$(rf "$STATE/quiet-$DISPATCHED.json" scope)' != $SCOPE"
  put quiet "$DISPATCHED"; log "next: marker-dry" ;;
marker-dry)
  need quiet; need_dispatcher; need_idle "$BACKLOG"
  dispatch "$BACKLOG" marker-dry; await "$DISPATCHED" marker-dry
  verify_marker "$STATE/marker-dry-$DISPATCHED.json" dry; put marker_dry "$DISPATCHED"; log "next: marker-execute $DISPATCHED" ;;
marker-execute)
  bind marker_dry; need stop_deploy; need quiet
  verify_marker "$STATE/marker-dry-$ARG.json" dry
  need_dispatcher; need_idle "$BACKLOG"; need_idle "$INGEST"
  [ "$(env_var $MIRROR_VAR)" = on ] || die "$MIRROR_VAR is not on: control_mirror_on cannot be attested"
  [ "$(stopped_count)" = "$N" ] || die "the cohort is not wholly on $STOP_VAR: worker_http_admission_off cannot be attested"
  dispatch "$BACKLOG" marker-execute -f dry_run="$ARG" \
    -f confirmation="MARKER-EXECUTE $SHA DRY $ARG EMPTY-LEDGER ATTEST $SCOPE $ATTEST_CLAUSE"
  await "$DISPATCHED" marker-execute
  verify_marker "$STATE/marker-execute-$DISPATCHED.json" execute; put marker_execute "$DISPATCHED"
  log "markers written=$(rf "$STATE/marker-execute-$DISPATCHED.json" orgs_written) present=$(rf "$STATE/marker-execute-$DISPATCHED.json" orgs_present); next: unstop-plan" ;;
unstop-plan)
  need marker_execute; verify_marker "$STATE/marker-execute-$(get marker_execute).json" execute
  need_dispatcher; need_main; need_idle "$INGEST"
  [ "$(env_var $BY_MARKER_VAR)" = true ] || die "$BY_MARKER_VAR is not true: removing the cohort would reopen SQL admission for marked orgs"
  set_stop_list remove
  dispatch "$INGEST" plan; await "$DISPATCHED" unstop-plan; put unstop_plan "$DISPATCHED"
  log "review the plan (only $STOP_VAR may change), then: unstop-deploy $DISPATCHED" ;;
unstop-deploy)
  bind unstop_plan; need marker_execute; verify_marker "$STATE/marker-execute-$(get marker_execute).json" execute
  need_dispatcher; need_idle "$INGEST"
  [ "$(env_var $BY_MARKER_VAR)" = true ] || die "$BY_MARKER_VAR is not true"
  [ "$(stopped_count)" = 0 ] || die "the cohort is still on $STOP_VAR: the unstop plan no longer matches"
  dispatch "$INGEST" deploy -f plan_run="$ARG" -f confirmation="$(ingest_confirmation "$ARG")"
  await "$DISPATCHED" unstop-deploy; put unstop_deploy "$DISPATCHED"; log "next: cleanup" ;;
cleanup)
  [ -s "$OWNER" ] && [ "$(cat "$OWNER")" = "$SCOPE/$SHA" ] || die "BACKLOG_OPS_ORGS is not held by this scope and sha; nothing to clean"
  need scope_set; need_dispatcher; need_idle "$BACKLOG"
  for e in "$DRY_ENV" "$EXEC_ENV"; do   # an already-absent secret (a partial earlier cleanup) is fine; anything else stops
    if ! out=$(gh secret delete BACKLOG_OPS_ORGS -R "$R" --env "$e" 2>&1); then
      case "$out" in *"HTTP 404"*|*"Not Found"*) ;; *) die "deleting BACKLOG_OPS_ORGS on $e failed ($out); rerun cleanup" ;; esac
    fi
  done
  rm -f "$OWNER"; put cleanup 1
  if [ -n "$(get unstop_deploy)" ]; then log "BACKLOG_OPS_ORGS removed; cohort complete"
  else log "BACKLOG_OPS_ORGS removed; cohort ABORTED before unstop (its orgs stay on the stop list)"; fi ;;
*) die "unknown phase $PHASE" ;;
esac
