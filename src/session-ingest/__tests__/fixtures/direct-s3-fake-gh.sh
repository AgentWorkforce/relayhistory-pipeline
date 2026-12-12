#!/usr/bin/env bash
# Stateful fake gh for direct-s3-empty-cohort-runner.test.ts. State under $FAKE:
#   login, main, next, vars/<NAME>, vars/<NAME>.at, secrets/<env>__<NAME>, runs/<id>.{title,conclusion,receipt,log},
#   latest_deploy, dispatches (every dispatch's argv).
# Switches (files): fail_var_read, concurrent_writer, edit_before_write, claim_thief, dispatch_fail, dispatch_fail_after_create,
#   no_url, foreign_actor, busy, secret_delete_fail, receipt_<mode>, conclusion_<mode>.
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
      [ -e "$F/vars/$name" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
      if [ "$jq" = .updated_at ]; then
        # edit_before_write: the second updated_at read of the stop list sees a newer edit.
        if [ -e "$F/edit_before_write" ] && [ "$name" = PRIVATE_INGEST_HTTP_ADMISSION_STOPPED_ORGS ]; then
          c=$(cat "$F/ubw" 2>/dev/null || echo 0); echo $((c + 1)) > "$F/ubw"; [ "$c" -ge 1 ] && { echo "2099-01-01T00:00:00Z"; exit 0; }
        fi
        cat "$F/vars/$name.at" 2>/dev/null || echo "2026-12-01T00:00:00Z"
      else cat "$F/vars/$name"; fi ;;
    repos/*/actions/runs/*)
      id=${path##*/}
      if [ "$jq" = .created_at ]; then echo "2026-12-12T10:00:00Z"; exit 0; fi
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
    [ -e "$F/claim_thief" ] && [ "$name" = DIRECT_S3_COHORT_CLAIM ] && printf 'orgs_thief/x/y' > "$F/vars/$name"
    true ;;
  "secret set") env=$(arg_after --env "$@"); cat > "$F/secrets/${env}__$3" ;;
  "secret delete")
    env=$(arg_after --env "$@")
    [ -e "$F/secret_delete_fail" ] && { echo "gh: Forbidden (HTTP 403)" >&2; exit 1; }
    [ -e "$F/secrets/${env}__$3" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
    rm "$F/secrets/${env}__$3" ;;
  "run list")
    if [ -n "$(arg_after --status "$@")" ]; then cat "$F/latest_deploy" 2>/dev/null; echo; exit 0; fi
    if [ -e "$F/busy" ]; then echo 1; else echo 0; fi ;;
  "workflow run")
    wf=$3; [ -e "$F/dispatch_fail" ] && { echo "could not create workflow dispatch event: HTTP 422" >&2; exit 1; }
    mode=$(fval mode "$@"); sha=$(fval sha "$@")
    id=$(cat "$F/next"); echo $((id + 1)) > "$F/next"
    case "$wf" in backlog-ops.yml) t="backlog ops $mode $sha" ;; *) t="private-ingest $mode $sha" ;; esac
    echo "$t" > "$F/runs/$id.title"
    if [ -e "$F/conclusion_$mode" ]; then cp "$F/conclusion_$mode" "$F/runs/$id.conclusion"; else echo success > "$F/runs/$id.conclusion"; fi
    : > "$F/runs/$id.log"
    [ -e "$F/receipt_$mode" ] && printf 'job\tstep\tT backlog_ops_receipt %s\n' "$(sed "s/__RUN__/$id/g; s/__SHA__/$sha/g" "$F/receipt_$mode")" >> "$F/runs/$id.log"
    if [ "$wf" != backlog-ops.yml ] && [ "$mode" = deploy ]; then
      printf 'job\tstep\tT {"status":"PRIVATE_INGEST_LIVE_READBACK_PASS","createdOn":"2026-12-12T10:00:30.000Z"}\n' >> "$F/runs/$id.log"
      echo "$id" > "$F/latest_deploy"
    fi
    printf '%s\n' "$args" >> "$F/dispatches"
    [ -e "$F/dispatch_fail_after_create" ] && { echo "HTTP 502 after create" >&2; exit 1; }
    [ -e "$F/no_url" ] || echo "https://github.com/$(arg_after -R "$@")/actions/runs/$id" ;;
  "run view")
    id=$3
    case "$args" in
      *"--log"*) cat "$F/runs/$id.log" ;;
      *conclusion*) cat "$F/runs/$id.conclusion" ;;
      *status*) echo completed ;;
    esac ;;
  *) echo "fake gh: unknown $args" >&2; exit 2 ;;
esac
