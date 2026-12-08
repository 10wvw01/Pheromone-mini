#!/usr/bin/env bash
# Run a private namespace in the foreground. Own and reap all child PIDs.
set -euo pipefail
cd "$(dirname "$0")/.."
scenario="${1:-remote}"
case "$scenario" in local|remote|recover|pending|mpsc|recover-commit) ;; *) echo "usage: bash scripts/demo.sh local|remote|recover|pending|mpsc|recover-commit" >&2; exit 2;; esac
for bin in queue-process node-scheduler business-demo; do
  test -x "bin/$bin" || { echo "run make build-node first" >&2; exit 2; }
done
run="$(mktemp -d /tmp/phdemo.XXXXXXXX)"
ns="ph_${run##*.}"
cfg="$run/node.json"
processes='["p1","p2"]'
if [[ "$scenario" == mpsc ]]; then processes='["p1","p2","p3"]'; fi
cat > "$cfg" <<EOF
{"namespace":"$ns","run_dir":"$run","processes":$processes,"queue_capacity":16,"queue_max_bytes":2048,"journal_capacity":64,"heartbeat_ms":100,"heartbeat_ttl_ms":1500,"load_ttl_ms":1000,"max_wait_ms":30000,"journal_retention_ms":60000}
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
  if ctl -mode cleanup -session demo -discard && { [[ "$scenario" != mpsc ]] || ctl -mode cleanup -session demo2 -discard; }; then
    # Check actual Linux SHM names are absent after explicit cleanup.
    if compgen -G "/dev/shm/${ns}_*" >/dev/null; then
      echo "SHM leaked for $ns" >&2
      rc=1
    else
      rm -rf -- "$run"
    fi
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
if [[ "$scenario" == mpsc ]]; then
  spawn p3 bin/business-demo -config "$cfg" -id p3; p3=$last_pid
  ctl -mode ready -id p3
  spawn p2 bin/business-demo -config "$cfg" -id p2 -busy -submit -session demo2 -submit-gate "$run/go"; p2=$last_pid
  ctl -mode ready -id p2 -busy
  spawn p1 bin/business-demo -config "$cfg" -id p1 -busy -submit -submit-gate "$run/go"; p1=$last_pid
  ctl -mode ready -id p1 -busy
  touch "$run/go"
else
if [[ "$scenario" == recover ]]; then target_args=(-hold 60s); fi
if [[ "$scenario" == recover-commit ]]; then target_args=(-hold-after 60s); fi
if [[ "$scenario" == pending ]]; then target_args=(-busy); fi
spawn p2 bin/business-demo -config "$cfg" -id p2 "${target_args[@]}"; p2=$last_pid
ctl -mode ready -id p2 "${target_args[@]}"
source_args=()
if [[ "$scenario" != local ]]; then source_args=(-busy); fi
spawn p1 bin/business-demo -config "$cfg" -id p1 -submit "${source_args[@]}"; p1=$last_pid
fi
case "$scenario" in
  local)
    ctl -mode wait -target p1 -delivery 0 -execution 1 >"$run/final.json"
    ;;
  remote)
    ctl -mode wait -target p2 -delivery 1 -execution 1 >"$run/final.json"
    ;;
  pending)
    ctl -mode wait -state NODE_PENDING >"$run/before.json"
    cat "$run/before.json"
    stop_one "$p2"
    spawn p2-available bin/business-demo -config "$cfg" -id p2; p2=$last_pid
    ctl -mode wait -target p2 -delivery 1 -execution 1 >"$run/final.json"
    ;;
  mpsc)
    ctl -mode wait -target p3 -delivery 1 -execution 1 >"$run/final.json"
    ctl -mode wait -session demo2 -target p3 -delivery 1 -execution 1 >"$run/final2.json"
    cat "$run/final2.json"
    ctl -mode inspect -session demo2
    python3 - "$run/final.json" "$run/final2.json" <<'PY'
import json, sys
a,b=(json.load(open(p)) for p in sys.argv[1:])
assert a["task"]["task_id"] != b["task"]["task_id"]
assert a["task"]["source_process_instance_id"] != b["task"]["source_process_instance_id"]
assert a["task"]["data_ref"] != b["task"]["data_ref"]
assert b["input_write_attempts"] >= 1 and b["queue_write_attempts"] >= 1
PY
    ;;
  recover|recover-commit)
    ctl -mode wait -state RUNNING -target p2 -delivery 1 -execution 1 >"$run/before.json"
    cat "$run/before.json"
    if [[ "$scenario" == recover-commit ]]; then
      # Output is already committed but Journal must still be RUNNING.
      for attempt in {1..100}; do
        if ctl -mode inspect >"$run/committed.json" 2>/dev/null; then break; fi
        sleep 0.05
      done
      ctl -mode inspect
      ctl -mode wait -state RUNNING -target p2 -delivery 1 -execution 1
    fi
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
    cp "$run/after.json" "$run/final.json"
    # Assert exact TaskID and reference stability rather than just state.
    python3 - "$run/before.json" "$run/after.json" <<'PY'
import json, sys
a,b=(json.load(open(p)) for p in sys.argv[1:])
assert a["task"] == b["task"], (a,b)
assert a["target_process_instance_id"] != b["target_process_instance_id"]
PY
    ;;
esac
cat "$run/final.json"
python3 - "$scenario" "$run/final.json" <<'PY'
import json, sys
scenario, path = sys.argv[1:]
r = json.load(open(path))
assert r["state"] == "COMPLETED"
assert r["source_check"] is not None
if scenario == "local":
    assert r.get("input_write_attempts", 0) == 0 and r["queue_write_attempts"] == 0
else:
    assert r["input_write_attempts"] >= 1 and r["queue_write_attempts"] >= 1
    assert r["target_check"] is not None
PY
ctl -mode drained
ctl -mode inspect
# Log evidence for normal complete Input/Output flow.
if [[ "$scenario" == remote ]]; then
  grep 'TASK_INPUT_WRITTEN' "$run/p1.log"
  grep 'TASK_INPUT_ACK' "$run/node.log"
  grep 'TASK_OUTPUT_WRITTEN' "$run/node.log"
  grep 'DEMO_WORKER_START' "$run/p2.log"
fi
# Running namespace must refuse explicit deletion.
if ctl -mode cleanup -discard; then
  echo "unsafe cleanup accepted" >&2; exit 1
fi
echo "DEMO_PASS scenario=$scenario"
