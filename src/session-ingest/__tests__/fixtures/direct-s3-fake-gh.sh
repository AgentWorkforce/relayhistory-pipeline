#!/usr/bin/env bash
# Stateful fake gh for direct-s3-empty-cohort-runner.test.ts. State under $FAKE:
#   login, main, next, vars/<NAME>, vars/<NAME>.at, secrets/<env>__<NAME>, runs/<id>.{title,conclusion,created,log},
#   dispatches (every dispatch's argv), extra_runs.json (runs created outside the runner, newest last).
# Switches (files): fail_var_read, fail_stop_read, concurrent_writer, edit_before_write, dispatch_fail,
#   dispatch_fail_after_create, no_url, foreign_actor, busy, secret_delete_fail, secret_set_fail_<env>, stale_quiet,
#   late_start, env_gate, queue_during_write, no_logs, no_artifact, foreign_log_receipt, wrong_binding_log, receipt_<mode>, conclusion_<mode>. Receipt placeholders: __RUN__, __SHA__, __STOP__ (the
#   stop_deploy_run input), __QUIET__ (the quiet_run input), __NOWMS__ (now in epoch ms; 1000 s earlier with
#   stale_quiet). busy_<workflow file>_<state>: the run count need_idle_all reads; fail_idle_read: that read fails.
set -u
F=$FAKE
args="$*"
arg_after() { local want=$1; shift; while [ $# -gt 0 ]; do [ "$1" = "$want" ] && { echo "$2"; return; }; shift; done; }
fval() { local k=$1; shift; while [ $# -gt 0 ]; do [ "$1" = -f ] && case "$2" in "$k="*) echo "${2#*=}"; return ;; esac; shift; done; }
bump() { local n; n=$(cat "$F/clock" 2>/dev/null || echo 0); n=$((n + 1)); echo "$n" > "$F/clock"; printf '2026-12-12T00:%02d:%02dZ' $((n / 60)) $((n % 60)); }
jq_of() { arg_after --jq "$@"; }

if [ "$1 $2" = "api user" ]; then cat "$F/login"; exit 0; fi
if [ "$1" = api ]; then
  path=$2; jq=$(jq_of "$@")
  case "$path" in
    repos/*/git/ref/heads/main) cat "$F/main" ;;
    repos/*/environments/*/variables/*)
      [ -e "$F/fail_var_read" ] && { echo "gh: Server Error (HTTP 500)" >&2; exit 1; }
      name=${path##*/}
      [ -e "$F/fail_stop_read" ] && [ "$name" = PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS ] && { echo "gh: Server Error (HTTP 502)" >&2; exit 1; }
      [ -e "$F/vars/$name" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
      if [ "$jq" = .updated_at ]; then
        # edit_before_write: the second updated_at read of the stop list sees a newer edit.
        if [ -e "$F/edit_before_write" ] && [ "$name" = PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS ]; then
          c=$(cat "$F/ubw" 2>/dev/null || echo 0); echo $((c + 1)) > "$F/ubw"; [ "$c" -ge 1 ] && { echo "2099-01-01T00:00:00Z"; exit 0; }
        fi
        cat "$F/vars/$name.at" 2>/dev/null || echo "2026-12-01T00:00:00Z"
      else cat "$F/vars/$name"; fi ;;
    repos/*/environments/*)
      if [ -e "$F/env_gate" ]; then echo 1; else echo 0; fi ;;
    repos/*/actions/workflows/*/runs\?status=*)
      # need_idle_all: a server-side filtered count per workflow and state (busy_<workflow>_<state> holds a count).
      [ -e "$F/fail_idle_read" ] && { echo "gh: Server Error (HTTP 500)" >&2; exit 1; }
      wfp=${path#repos/*/actions/workflows/}; wfn=${wfp%%/*}; st=${path#*status=}; st=${st%%&*}
      cat "$F/busy_${wfn}_${st}" 2>/dev/null || echo 0 ;;
    repos/*/actions/runs/*)
      id=${path##*/}
      if [ "$jq" = .created_at ]; then echo "2026-12-12T10:00:00Z"; exit 0; fi
      if [ "$jq" = .run_started_at ]; then
        if [ -e "$F/late_start" ]; then date -u -v+2000S +%Y-%m-%dT%H:%M:%SZ 2>/dev/null || date -u -d '+2000 seconds' +%Y-%m-%dT%H:%M:%SZ
        else date -u +%Y-%m-%dT%H:%M:%SZ; fi; exit 0
      fi
      if [ "$jq" = .updated_at ]; then
        if [ -e "$F/stale_quiet" ]; then echo "2026-01-01T00:00:00Z"; else date -u +%Y-%m-%dT%H:%M:%SZ; fi; exit 0
      fi
      actor=$(cat "$F/login"); [ -e "$F/foreign_actor" ] && actor=someone-else
      printf 'workflow_dispatch|main|%s|%s|%s\n' "$(cat "$F/main")" "$(cat "$F/runs/$id.title")" "$actor" ;;
    repos/*/contents/*) printf '{"sessionIngest":{}}' | base64 ;;
    *) echo "fake gh: unknown api $path" >&2; exit 2 ;;
  esac
  exit 0
fi
case "$1 $2" in
  "variable set")
    name=$3; cat > "$F/vars/$name"; bump > "$F/vars/$name.at"
    [ -e "$F/concurrent_writer" ] && [ "$name" = PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS ] && printf 'zzzz' > "$F/vars/$name"
    [ -e "$F/queue_during_write" ] && [ "$name" = PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS ] && echo 1 > "$F/busy_deploy-private-ingest-worker.yml_pending"
    true ;;
  "secret set")
    env=$(arg_after --env "$@")
    [ -e "$F/secret_set_fail_$env" ] && { echo "gh: Server Error (HTTP 500)" >&2; exit 1; }
    cat > "$F/secrets/${env}__$3" ;;
  "secret delete")
    env=$(arg_after --env "$@")
    [ -e "$F/secret_delete_fail" ] && { echo "gh: Forbidden (HTTP 403)" >&2; exit 1; }
    [ -e "$F/secrets/${env}__$3" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
    rm "$F/secrets/${env}__$3" ;;
  "run list")
    if [ "$(arg_after --json "$@")" = status ]; then if [ -e "$F/busy" ]; then echo 1; else echo 0; fi; exit 0; fi
    wf=$(arg_after --workflow "$@"); case "$wf" in backlog-ops.yml) pre="backlog ops " ;; *) pre="private-ingest " ;; esac
    python3 -I - "$F" "$pre" <<'PY'
import json,os,sys
F,pre=sys.argv[1:3]; runs=[]
d=os.path.join(F,"runs")
for n in os.listdir(d):
    if n.endswith(".title"):
        i=n[:-6]; t=open(os.path.join(d,n)).read().strip()
        c=open(os.path.join(d,i+".created")).read().strip()
        runs.append({"databaseId":int(i),"displayTitle":t,"createdAt":c})
x=os.path.join(F,"extra_runs.json")
if os.path.exists(x): runs+=json.load(open(x))
runs=[r for r in runs if r["displayTitle"].startswith(pre)]
runs.sort(key=lambda r:r["databaseId"],reverse=True)
print(json.dumps(runs))
PY
    ;;
  "workflow run")
    wf=$3; [ -e "$F/dispatch_fail" ] && { echo "could not create workflow dispatch event: HTTP 422" >&2; exit 1; }
    mode=$(fval mode "$@"); sha=$(fval sha "$@")
    id=$(cat "$F/next"); echo $((id + 1)) > "$F/next"
    case "$wf" in backlog-ops.yml) t="backlog ops $mode $sha" ;; *) t="private-ingest $mode $sha" ;; esac
    echo "$t" > "$F/runs/$id.title"; date -u +%Y-%m-%dT%H:%M:%SZ > "$F/runs/$id.created"
    stop=$(fval stop_deploy_run "$@"); quiet=$(fval quiet_run "$@")
    nowms=$(( $(date +%s) * 1000 )); [ -e "$F/stale_quiet" ] && nowms=$(( nowms - 1000000 ))
    if [ -e "$F/conclusion_$mode" ]; then cp "$F/conclusion_$mode" "$F/runs/$id.conclusion"; else echo success > "$F/runs/$id.conclusion"; fi
    : > "$F/runs/$id.log"
    if [ -e "$F/receipt_$mode" ]; then
      sed "s/__RUN__/$id/g; s/__SHA__/$sha/g; s/__STOP__/$stop/g; s/__QUIET__/$quiet/g; s/__NOWMS__/$nowms/g" "$F/receipt_$mode" > "$F/runs/$id.receipt"
      if [ -e "$F/foreign_log_receipt" ]; then   # a malformed line and another run's receipt in the log; the artifact is right
        printf 'job\tstep\tT backlog_ops_receipt {not json\n' >> "$F/runs/$id.log"
        printf 'job\tstep\tT backlog_ops_receipt %s\n' "$(sed "s/\"run\":\"$id\"/\"run\":\"1\"/" "$F/runs/$id.receipt")" >> "$F/runs/$id.log"
      elif [ -e "$F/wrong_binding_log" ]; then   # the log's receipt matches the envelope but names another stop run
        printf 'job\tstep\tT backlog_ops_receipt %s\n' "$(sed 's/"stop_deploy_run":"[0-9]*"/"stop_deploy_run":"7"/' "$F/runs/$id.receipt")" >> "$F/runs/$id.log"
      else printf 'job\tstep\tT backlog_ops_receipt %s\n' "$(cat "$F/runs/$id.receipt")" >> "$F/runs/$id.log"; fi
    fi
    if [ "$wf" != backlog-ops.yml ] && [ "$mode" = deploy ]; then
      printf 'job\tstep\tT {"status":"PRIVATE_INGEST_LIVE_READBACK_PASS","createdOn":"2026-12-12T10:00:30.000Z"}\n' >> "$F/runs/$id.log"
    fi
    printf '%s\n' "$args" >> "$F/dispatches"
    [ -e "$F/dispatch_fail_after_create" ] && { echo "HTTP 502 after create" >&2; exit 1; }
    [ -e "$F/no_url" ] || echo "https://github.com/$(arg_after -R "$@")/actions/runs/$id" ;;
  "run view")
    id=$3
    case "$args" in
      *"--log"*) [ -e "$F/no_logs" ] && { echo "logs unavailable" >&2; exit 1; }; cat "$F/runs/$id.log" ;;
      *conclusion*) cat "$F/runs/$id.conclusion" ;;
      *status*) echo completed ;;
    esac ;;
  "run download")
    id=$3; d=$(arg_after -D "$@")
    [ -e "$F/runs/$id.receipt" ] && [ ! -e "$F/no_artifact" ] || { echo "no artifact" >&2; exit 1; }
    mkdir -p "$d"; cp "$F/runs/$id.receipt" "$d/backlog-ops-receipt.json" ;;
  *) echo "fake gh: unknown $args" >&2; exit 2 ;;
esac
