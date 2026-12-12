#!/usr/bin/env bash
set -u
F=$FAKE
args="$*"
arg_after() { local want=$1; shift; while [ $# -gt 0 ]; do [ "$1" = "$want" ] && { echo "$2"; return; }; shift; done; }
fval() { local k=$1; shift; while [ $# -gt 0 ]; do case "$1" in -f) case "$2" in "$k="*) echo "${2#*=}"; return ;; esac ;; esac; shift; done; }
case "$1 $2" in
  "api user") cat "$F/login"; exit 0 ;;
esac
if [ "$1" = api ]; then
  path=$2
  case "$path" in
    repos/*/git/ref/heads/main) cat "$F/main" ;;
    repos/*/environments/*/variables/*)
      [ -e "$F/fail_var_read" ] && { echo "gh: Server Error (HTTP 500)" >&2; exit 1; }
      name=${path##*/}
      [ -e "$F/vars/$name" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
      cat "$F/vars/$name" ;;
    repos/*/actions/runs/*)
      id=${path##*/}; actor=$(cat "$F/login"); [ -e "$F/foreign_actor" ] && actor=someone-else
      printf 'workflow_dispatch|main|%s|%s|%s\n' "$(cat "$F/main")" "$(cat "$F/runs/$id.title")" "$actor" ;;
    repos/*/contents/*) printf '{"sessionIngest":{}}' | base64 ;;
    *) echo "fake gh: unknown api $path" >&2; exit 2 ;;
  esac
  exit 0
fi
case "$1 $2" in
  "variable set")
    name=$3; env=$(arg_after --env "$@"); cat > "$F/vars/$name"
    [ -e "$F/concurrent_writer" ] && printf 'zzzz' > "$F/vars/$name"
    echo "$env" > /dev/null ;;
  "secret set") env=$(arg_after --env "$@"); cat > "$F/secrets/${env}__$3" ;;
  "secret delete")
    env=$(arg_after --env "$@")
    [ -e "$F/secret_delete_fail" ] && { echo "gh: Forbidden (HTTP 403)" >&2; exit 1; }
    [ -e "$F/secrets/${env}__$3" ] || { echo "gh: Not Found (HTTP 404)" >&2; exit 1; }
    rm "$F/secrets/${env}__$3" ;;
  "run list") if [ -e "$F/busy" ]; then echo 1; else echo 0; fi ;;
  "workflow run")
    wf=$3; [ -e "$F/dispatch_fail" ] && { echo "could not create workflow dispatch event: HTTP 422" >&2; exit 1; }
    mode=$(fval mode "$@"); sha=$(fval sha "$@")
    id=$(cat "$F/next"); echo $((id + 1)) > "$F/next"
    case "$wf" in backlog-ops.yml) t="backlog ops $mode $sha" ;; *) t="private-ingest $mode $sha" ;; esac
    echo "$t" > "$F/runs/$id.title"
    if [ -e "$F/conclusion_$mode" ]; then cp "$F/conclusion_$mode" "$F/runs/$id.conclusion"; else echo success > "$F/runs/$id.conclusion"; fi
    [ -e "$F/receipt_$mode" ] && cp "$F/receipt_$mode" "$F/runs/$id.receipt"
    printf '%s\n' "$args" >> "$F/dispatches"
    [ -e "$F/no_url" ] || echo "https://github.com/$(arg_after -R "$@")/actions/runs/$id"
    ;;
  "run view")
    id=$3
    case "$args" in
      *"--log"*) [ -e "$F/runs/$id.receipt" ] && printf 'job\tstep\t2026-12-12T00:00:00Z backlog_ops_receipt %s\n' "$(cat "$F/runs/$id.receipt")" ;;
      *conclusion*) cat "$F/runs/$id.conclusion" ;;
      *status*) echo completed ;;
    esac ;;
  *) echo "fake gh: unknown $args" >&2; exit 2 ;;
esac
