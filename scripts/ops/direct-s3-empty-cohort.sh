#!/usr/bin/env bash
# Direct-S3 empty-ledger cohort runner (decision 0005 rollout step 4; docs/backlog-ops-workflow.md "The marker without
# the hold", "Admission quiet"; runbooks/direct-s3-empty-cohorts.md).
#
# Moves one cohort of 1-64 EMPTY-LEDGER orgs onto the direct-S3 path, one phase per invocation, so that every
# production step is its own dispatch with its own approval and its own receipt gate:
#
#   preflight       read-only: dispatcher identity, exact main, cohort file, scope id, live settings
#   scope           set the BACKLOG_OPS_ORGS secret (both backlog environments) to the cohort
#   stop-plan       add the cohort to PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS; dispatch the ingest plan
#   stop-deploy     dispatch the ingest deploy bound to the reviewed plan run
#   quiet           admission-quiet-dry against the stop deploy (a quiet OBSERVATION, not a fence)
#   marker-dry      empty-ledger marker-dry; refuses unless every org is ready/present and sql == empty
#   marker-execute  empty-ledger marker-execute with the ATTEST clause; refuses unless every org written/present
#   unstop-plan     remove the cohort from the stop list (needs STOPPED_BY_MARKER=true live: the marker carries the stop)
#   unstop-deploy   dispatch the ingest deploy bound to the reviewed unstop plan run
#   cleanup         delete the BACKLOG_OPS_ORGS secret from both environments
#
# Stop rule: any non-success run, any refusal in a receipt, a moved main, or a mismatched scope exits nonzero and the
# cohort stays where it is (stopped orgs stay stopped: a 503 is retryable and the desktop keeps its batches).
#
# Privacy: org ids live only in the cohort file (mode 0600) and in the GitHub secret/variable; this script never prints
# them. Receipts and logs are written under $STATE (mode 0700). Nothing here holds a credential: gh must already be
# authenticated as a pinned dispatcher (khaliqgant or AgentRelayBot, src/hoopdb/schema-release-contract.ts).
#
# usage: direct-s3-empty-cohort.sh <phase> <cohort-file> <main-sha> [run ids per phase, see below]
#   stop-deploy    <plan run>          (the stop-plan run, after its receipt was reviewed)
#   quiet          <stop deploy run>
#   marker-execute <marker-dry run>
#   unstop-deploy  <unstop plan run>
set -euo pipefail
umask 077

R=AgentWorkforce/relayhistory-pipeline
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

die() { echo "STOP: $*" >&2; exit 1; }
[ $# -ge 3 ] || die "usage: $0 <phase> <cohort-file> <main-sha> [run id]"
PHASE=$1 COHORT=$2 SHA=$3 ARG=${4:-}

[[ "$SHA" =~ ^[0-9a-f]{40}$ ]] || die "sha must be 40 lowercase hex"
[ -f "$COHORT" ] || die "cohort file missing"
[ "$(stat -c %a "$COHORT" 2>/dev/null || stat -f %Lp "$COHORT")" = 600 ] || die "cohort file must be mode 0600"

# The cohort: one lowercase org UUID per line, 1-64, unique. Sorted and comma-joined exactly as backlogOpsScope does.
ORGS=$(grep -v '^[[:space:]]*$' "$COHORT" | tr -d '[:space:]' | sort)
N=$(printf '%s\n' "$ORGS" | grep -c .)
[ "$N" -ge 1 ] && [ "$N" -le 64 ] || die "cohort must hold 1-64 orgs (has $N)"
printf '%s\n' "$ORGS" | grep -Evq '^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$' && die "cohort holds a non-UUID line"
[ "$(printf '%s\n' "$ORGS" | sort -u | grep -c .)" = "$N" ] || die "cohort holds duplicates"
CSV=$(printf '%s\n' "$ORGS" | paste -sd, -)
SCOPE="orgs_$(printf '%s' "$CSV" | shasum -a 256 | cut -c1-32)"

STATE=${DIRECT_S3_STATE:-$HOME/.agent-tmp/direct-s3-cohorts}/$SCOPE
mkdir -p "$STATE"; chmod 700 "$STATE"
log() { echo "$(date -u +%FT%TZ) $SCOPE $PHASE $*" | tee -a "$STATE/journal.txt"; }

need_main() { [ "$(gh api "repos/$R/git/ref/heads/main" --jq .object.sha)" = "$SHA" ] || die "main moved off $SHA (freeze broken)"; }
need_dispatcher() {
  local me; me=$(gh api user --jq .login)
  for d in $PINNED_DISPATCHERS; do [ "$me" = "$d" ] && return 0; done
  die "gh login '$me' is not a pinned dispatcher; the workflow gates would refuse the run"
}
need_idle() {
  local busy; busy=$(gh run list -R "$R" --workflow "$1" --limit 5 --json status --jq '[.[]|select(.status!="completed")]|length')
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

# Dispatch, then find the run this dispatch created: the one workflow_dispatch run of the workflow created after the
# dispatch started whose title ends "<mode> <sha>" (both run-names: "backlog ops <mode> <sha>",
# "private-ingest <mode> <sha>"). Refuses if it cannot pin exactly one.
dispatch() {
  local wf=$1 mode=$2; shift 2
  local t0; t0=$(date -u +%FT%TZ)
  need_main
  gh workflow run "$wf" -R "$R" --ref main -f mode="$mode" -f sha="$SHA" "$@" >&2
  local id=""
  for _ in $(seq 1 30); do
    sleep 4
    id=$(gh run list -R "$R" --workflow "$wf" --event workflow_dispatch --limit 5 \
      --json databaseId,createdAt,displayTitle \
      --jq "[.[]|select(.createdAt>=\"$t0\" and (.displayTitle|endswith(\" $mode $SHA\")))]|if length==1 then .[0].databaseId else empty end")
    [ -n "$id" ] && break
  done
  [ -n "$id" ] || die "could not pin the dispatched $wf run"
  echo "$id"
}

# Wait for a run, keep its log, extract its receipt line (backlog_ops_receipt or the ingest JSON), require success.
await() {
  local id=$1 tag=$2 c
  while [ "$(gh run view "$id" -R "$R" --json status --jq .status)" != completed ]; do sleep 20; done
  c=$(gh run view "$id" -R "$R" --json conclusion --jq .conclusion)
  gh run view "$id" -R "$R" --log > "$STATE/$tag-$id.log" 2>/dev/null || true
  grep -m1 'backlog_ops_receipt' "$STATE/$tag-$id.log" | sed 's/.*backlog_ops_receipt //' > "$STATE/$tag-$id.json" || true
  log "$tag run $id $c"
  [ "$c" = success ] || die "$tag run $id concluded $c (log: $STATE/$tag-$id.log)"
}

# Receipt field reader (python stdlib; isolated mode).
rf() { python3 -I -c 'import json,sys
r=json.load(open(sys.argv[1])); s=r.get("summary",r)
v=s
for k in sys.argv[2].split("."): v=v.get(k) if isinstance(v,dict) else None
print("" if v is None else v)' "$1" "$2"; }

set_stop_list() { # $1 = add|remove
  local cur next raw
  raw=$(env_var "$STOP_VAR")
  cur=$(printf '%s' "$raw" | tr ',' '\n' | grep -v '^$' || true)
  if [ "$1" = add ]; then next=$(printf '%s\n%s\n' "$cur" "$ORGS" | grep -v '^$' | sort -u)
  else next=$(printf '%s\n' "$cur" | grep -v '^$' | grep -vxF -f <(printf '%s\n' "$ORGS") || true); fi
  local bytes; bytes=$(printf '%s' "$next" | paste -sd, - | wc -c | tr -d ' ')
  [ "$bytes" -le 5000 ] || die "stop list would be $bytes bytes (Worker var cap ~5 KB): unstop earlier cohorts first"
  printf '%s' "$next" | paste -sd, - | gh variable set "$STOP_VAR" -R "$R" --env "$INGEST_ENV"
  [ "$(env_var "$STOP_VAR")" = "$raw" ] || die "$STOP_VAR changed while being edited; rerun"
  log "stop list $1: $(printf '%s\n' "$cur" | grep -c . || true) -> $(printf '%s\n' "$next" | grep -c . || true) orgs"
}

ingest_confirmation() { # the exact deploy confirmation (scripts/private-ingest-ci.ts preflightPrivateIngest)
  local overlap
  overlap=$(gh api "repos/$R/contents/config/cloudflare/private-ingest-production.json?ref=$SHA" --jq .content | base64 -d |
    python3 -I -c 'import json,sys; v=json.load(sys.stdin).get("sessionIngest",{}).get("overlapGeneration"); print("" if v is None else v)')
  echo "DEPLOY 96bulls-session-ingest $SHA PLAN $1${overlap:+ OVERLAP $overlap}"
}

case "$PHASE" in
preflight)
  need_dispatcher; need_main; need_idle "$BACKLOG"; need_idle "$INGEST"
  log "orgs=$N mirror=$(env_var $MIRROR_VAR) by_marker=$(env_var $BY_MARKER_VAR) stop_list=$(env_var $STOP_VAR | tr ',' '\n' | grep -c . || true)"
  [ "$(env_var $MIRROR_VAR)" = on ] || die "$MIRROR_VAR is not on: the marker's control_mirror_on attestation would be false"
  [ "$(env_var $BY_MARKER_VAR)" = true ] || echo "WARN: $BY_MARKER_VAR is not true: unstop-plan will refuse; this cohort would stay on the stop list" >&2
  echo "scope $SCOPE ready; next: scope" ;;
scope)
  need_dispatcher
  for e in "$DRY_ENV" "$EXEC_ENV"; do printf '%s' "$CSV" | gh secret set BACKLOG_OPS_ORGS -R "$R" --env "$e"; done
  log "BACKLOG_OPS_ORGS set on $DRY_ENV and $EXEC_ENV"; echo "next: stop-plan" ;;
stop-plan)
  need_dispatcher; need_main; need_idle "$INGEST"; set_stop_list add
  id=$(dispatch "$INGEST" plan); await "$id" stop-plan
  echo "REVIEW the plan receipt in $STATE/stop-plan-$id.log (only $STOP_VAR may change), then: stop-deploy $id" ;;
stop-deploy)
  [[ "$ARG" =~ ^[0-9]+$ ]] || die "stop-deploy needs the reviewed stop-plan run id"
  need_dispatcher; need_idle "$INGEST"
  id=$(dispatch "$INGEST" deploy -f plan_run="$ARG" -f confirmation="$(ingest_confirmation "$ARG")")
  await "$id" stop-deploy; echo "$id" > "$STATE/stop-deploy.run"; echo "next: quiet $id" ;;
quiet)
  [[ "$ARG" =~ ^[0-9]+$ ]] || die "quiet needs the stop-deploy run id"
  need_dispatcher; need_idle "$BACKLOG"
  id=$(dispatch "$BACKLOG" admission-quiet-dry -f stop_deploy_run="$ARG"); await "$id" quiet; echo "$id" > "$STATE/quiet.run"
  echo "next: marker-dry" ;;
marker-dry)
  [ -s "$STATE/quiet.run" ] || die "no admission-quiet observation recorded for this scope"
  need_dispatcher; need_idle "$BACKLOG"
  id=$(dispatch "$BACKLOG" marker-dry); await "$id" marker-dry
  j="$STATE/marker-dry-$id.json"
  [ "$(rf "$j" scope)" = "$SCOPE" ] || die "marker-dry scope $(rf "$j" scope) != $SCOPE (BACKLOG_OPS_ORGS out of step)"
  [ "$(rf "$j" orgs_refused)" = 0 ] || die "marker-dry refused $(rf "$j" orgs_refused) orgs (see $j)"
  [ "$(rf "$j" sql)" = empty ] || die "marker-dry sql=$(rf "$j" sql): not an empty-ledger cohort"
  [ $(( $(rf "$j" orgs_ready) + $(rf "$j" orgs_present) )) = "$N" ] || die "marker-dry ready+present != $N"
  echo "$id" > "$STATE/marker-dry.run"; echo "next: marker-execute $id" ;;
marker-execute)
  [[ "$ARG" =~ ^[0-9]+$ ]] || die "marker-execute needs the marker-dry run id"
  [ -s "$STATE/stop-deploy.run" ] || die "no stop deploy recorded for this scope: worker_http_admission_off cannot be attested"
  need_dispatcher; need_idle "$BACKLOG"
  id=$(dispatch "$BACKLOG" marker-execute -f dry_run="$ARG" \
    -f confirmation="MARKER-EXECUTE $SHA DRY $ARG EMPTY-LEDGER ATTEST $SCOPE $ATTEST_CLAUSE")
  await "$id" marker-execute
  j="$STATE/marker-execute-$id.json"
  [ "$(rf "$j" orgs_refused)" = 0 ] || die "marker-execute refused $(rf "$j" orgs_refused) orgs (see $j)"
  [ $(( $(rf "$j" orgs_written) + $(rf "$j" orgs_present) )) = "$N" ] || die "marker-execute written+present != $N"
  log "markers: written=$(rf "$j" orgs_written) present=$(rf "$j" orgs_present)"; echo "next: unstop-plan" ;;
unstop-plan)
  need_dispatcher; need_main; need_idle "$INGEST"
  [ "$(env_var $BY_MARKER_VAR)" = true ] || die "$BY_MARKER_VAR is not true: removing the cohort would reopen SQL admission for marked orgs"
  set_stop_list remove
  id=$(dispatch "$INGEST" plan); await "$id" unstop-plan
  echo "REVIEW $STATE/unstop-plan-$id.log (only $STOP_VAR may change), then: unstop-deploy $id" ;;
unstop-deploy)
  [[ "$ARG" =~ ^[0-9]+$ ]] || die "unstop-deploy needs the reviewed unstop-plan run id"
  need_dispatcher; need_idle "$INGEST"
  id=$(dispatch "$INGEST" deploy -f plan_run="$ARG" -f confirmation="$(ingest_confirmation "$ARG")")
  await "$id" unstop-deploy; echo "next: cleanup" ;;
cleanup)
  need_dispatcher
  for e in "$DRY_ENV" "$EXEC_ENV"; do gh secret delete BACKLOG_OPS_ORGS -R "$R" --env "$e" || true; done
  log "BACKLOG_OPS_ORGS removed; cohort complete" ;;
*) die "unknown phase $PHASE" ;;
esac
