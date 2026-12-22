#!/bin/bash
# Run before the serial experiments, on the dedicated test namespace only.
set -euo pipefail
out=${OUT:?choose a fresh output directory}
ns=${NS:-pheromone-v141}
[[ $(kubectl get namespace "$ns" -o "jsonpath={.metadata.labels.owner}") == pheromone-mini-v141 ]]
mkdir "$out"
function run_client(){ if [[ -n ${CLIENT_WRAPPER:-} ]];then "$CLIENT_WRAPPER" "$@";else "$@";fi; }
function set_trace(){
 kubectl -n "$ns" set env deploy/mock-data-pool deploy/mock-event-bus deploy/runtime-1 deploy/node-scheduler TRACE="$1"
 kubectl -n "$ns" rollout status deployment --timeout=150s
}
trap 'set_trace on' EXIT
for flag in off on;do
 set_trace "$flag"
 run_client python3 scripts/k8s-ready.py
 run_client env TRACE="$flag" python3 scripts/session.py single_test 50 >"$out/pre-$flag.jsonl"
 run_client env TRACE="$flag" python3 scripts/session.py single_test 100 >"$out/control-$flag.jsonl"
done
trap - EXIT
