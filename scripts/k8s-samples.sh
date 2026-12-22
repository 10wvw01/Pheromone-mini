#!/bin/bash
# One Runtime Deployment, one active replica, sequential sessions only.
set -euo pipefail
WARMUP=${WARMUP:-50}; SAMPLES=${SAMPLES:-500}; ROUNDS=${ROUNDS:-3}
out=${OUT:?new output directory or existing controls directory}
ns=${NS:-pheromone-v141}
function cluster_command(){ kubectl -n "$ns" "$@"; }
function test_client(){ if [[ -n ${CLIENT_WRAPPER:-} ]];then "$CLIENT_WRAPPER" "$@";else "$@";fi; }
function ready_runtime(){
 cluster_command get pods -l app=runtime-1 -o json | python3 -c '
import json,sys
current=[p for p in json.load(sys.stdin)["items"] if not p["metadata"].get("deletionTimestamp")]
if len(current)==1 and any(c["type"]=="Ready" and c["status"]=="True" for c in current[0]["status"].get("conditions",[])):
 print(current[0]["metadata"]["name"])'
}
function sample(){
 local target=$1 count=$2
 test_client python3 scripts/k8s-ready.py
 if ! test_client python3 scripts/session.py "$bucket" "$count" >>"$target";then failed=1;fi
}
[[ $# -gt 0 ]] || { echo "usage: $0 cold|warm|hot [...]" >&2; exit 2; }
[[ $(kubectl get namespace "$ns" -o "jsonpath={.metadata.labels.owner}") == pheromone-mini-v141 ]]
[[ $(cluster_command get deployment runtime-1 -o "jsonpath={.spec.replicas}") == 1 ]]
failed=0
for mode in "$@";do
 case $mode in cold|warm|hot);;*) exit 2;;esac
 for bucket in single_test dual_test;do
   [[ -z ${ONLY_BUCKET:-} || $ONLY_BUCKET == "$bucket" ]] || continue
   name=tc01-single-event-single-task
   if [[ $bucket == dual_test ]];then name=tc02-single-event-dual-task;fi
   dir=$out/$name/$mode
   mkdir -p "$out/$name";mkdir "$dir"
   for ((round=1;round<=ROUNDS;round++));do
     echo "$(date -Is) $bucket $mode $round"
     instances=10
     if [[ $mode == hot ]];then instances=1;fi
     for ((i=1;i<=instances;i++));do
       old=$(ready_runtime)
       [[ -n "$old" ]]
       cluster_command delete pod "$old" --wait=true --timeout=90s >/dev/null
       until_ready=$((SECONDS+90))
       while (( SECONDS < until_ready ));do
         pod=$(ready_runtime)
         if [[ -n "$pod" && $pod != "$old" ]]; then break;fi
         sleep .35
       done
       [[ -n "$pod" && $pod != "$old" ]]
       cluster_command get pod "$pod" -o 'jsonpath={.metadata.uid}{" "}{.status.podIP}{" "}{.status.containerStatuses[0].containerID}{"\n"}' >>"$dir/pods-$round.txt"
       test_client python3 scripts/check-samples.py 1 >>"$dir/resources-$round.jsonl"
       if [[ -n ${CAPTURE:-} ]];then "$CAPTURE" >>"$dir/clock-$round.txt";fi
       if [[ $mode == hot ]];then
         sample "$dir/prime-$round.jsonl" 1
         test_client python3 scripts/check-samples.py 1 >"$dir/baseline-$round.jsonl"
         sample "$dir/pre-$round.jsonl" "$WARMUP"
         sample "$dir/round-$round.jsonl" "$SAMPLES"
         test_client python3 scripts/check-samples.py 1 >"$dir/end-$round.jsonl"
       else
         sample "$dir/round-$round.jsonl" 1
       fi
     done
   done
 done
done
exit "$failed"
