#!/usr/bin/env bash
# Run a private namespace in the foreground. Own and reap all child PIDs.
set -euo pipefail
cd "$(dirname "$0")/.."
scenario="${1:-remote}"
case "$scenario" in local|remote|recover) ;; *) echo "usage: bash scripts/demo.sh local|remote|recover" >&2; exit 2;; esac
for bin in queue-process node-scheduler business-demo; do
  test -x "bin/$bin" || { echo "run make build-node first" >&2; exit 2; }
done
run="$(mktemp -d /tmp/phdemo.XXXXXXXX)"
ns="ph_${run##*.}"
cfg="$run/node.json"
cat > "$cfg" <<EOF
{"namespace":"$ns","run_dir":"$run","processes":["p1","p2"],"queue_capacity":16,"queue_max_bytes":2048,"journal_capacity":64,"heartbeat_ms":100,"heartbeat_ttl_ms":1500,"load_ttl_ms":1000,"max_wait_ms":30000,"journal_retention_ms":60000}
EOF
declare -A live=()
last_pid=""
spawn() {
  local role="$1"; shift
  "$@" >"$run/$role.log" 2>&1 &
  last_pid=$!
  live["$last_pid"]=1
  echo "$role PID=$last_pid"
}
stop_one() {
  local pid="$1" sig="${2:-TERM}"
  if [[ -n "${live[$pid]:-}" ]]; then
    kill -s "$sig" "$pid" 2>/dev/null || true
    wait "$pid" || true
    unset 'live[$pid]'
  fi
}
ctl() { bin/business-demo -config "$cfg" "$@"; }
finish() {
  local rc=$?
  trap - EXIT
  # Only PIDs that are children of this script, not arbitrary PID files.
  for pid in "${!live[@]}"; do kill -TERM "$pid" 2>/dev/null || true; done
  for pid in "${!live[@]}"; do stop_one "$pid"; done
  if [[ $rc -ne 0 ]]; then
    for f in "$run"/*.log; do echo "=== $f ===" >&2; cat "$f" >&2; done
  fi
  if ctl -mode cleanup -session demo -discard; then
    rm -rf -- "$run"
  else
    echo "cleanup refused or failed; retained $run" >&2
    rc=1
  fi
  exit "$rc"
}
trap finish EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
spawn queue bin/queue-process -config "$cfg"; q=$last_pid
ctl -mode queue-ready
spawn node bin/node-scheduler -config "$cfg"; n=$last_pid
target_args=()
if [[ "$scenario" == recover ]]; then target_args=(-hold 60s); fi
spawn p2 bin/business-demo -config "$cfg" -id p2 "${target_args[@]}"; p2=$last_pid
ctl -mode ready -id p2
source_args=()
if [[ "$scenario" != local ]]; then source_args=(-busy); fi
spawn p1 bin/business-demo -config "$cfg" -id p1 -submit "${source_args[@]}"; p1=$last_pid
case "$scenario" in
  local)
    ctl -mode wait -target p1 -delivery 0 -execution 1
    ;;
  remote)
    ctl -mode wait -target p2 -delivery 1 -execution 1
    ;;
  recover)
    ctl -mode wait -state RUNNING -target p2 -delivery 1 -execution 1 >"$run/before.json"
    cat "$run/before.json"
    # Producer and executing consumer both exit; the SDK object must survive.
    stop_one "$p1" KILL
    stop_one "$p2" KILL
    stop_one "$n" KILL
    stop_one "$q" KILL
    spawn queue-restart bin/queue-process -config "$cfg"; q=$last_pid
    ctl -mode queue-ready
    spawn node-restart bin/node-scheduler -config "$cfg"; n=$last_pid
    spawn p2-restart bin/business-demo -config "$cfg" -id p2; p2=$last_pid
    ctl -mode wait -target p2 -delivery 2 -execution 2 >"$run/after.json"
    cat "$run/after.json"
    # Assert exact TaskID and reference stability rather than just state.
    python3 - "$run/before.json" "$run/after.json" <<'PY'
import json, sys
a,b=(json.load(open(p)) for p in sys.argv[1:])
assert a["task"] == b["task"], (a,b)
assert a["target_process_instance_id"] != b["target_process_instance_id"]
PY
    ;;
esac
ctl -mode inspect
# Running namespace must refuse explicit deletion.
if ctl -mode cleanup -discard; then
  echo "unsafe cleanup accepted" >&2; exit 1
fi
echo "DEMO_PASS scenario=$scenario"
