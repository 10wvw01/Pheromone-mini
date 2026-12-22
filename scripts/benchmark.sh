#!/bin/bash
# Local Linux systemd benchmark. Use a dedicated NS_HOME and fresh OUT.
set -euo pipefail
WARMUP=${WARMUP:-50}; SAMPLES=${SAMPLES:-500}; ROUNDS=${ROUNDS:-3}
out=${OUT:?set OUT to a new results directory}
mkdir "$out"
git rev-parse HEAD >"$out/commit"
git status --porcelain --untracked-files=no >"$out/tracked-changes"
go version >"$out/environment"
uname -a >>"$out/environment"
sha256sum build/* "$MINIO_BIN" >>"$out/environment"
failed=0
run(){ python3 scripts/session.py "$1" "$2" >>"$3" || failed=1; }
localctl(){ scripts/local.sh "$@"; }
trap 'localctl stop' EXIT
for TRACE in off on;do
 export TRACE
 localctl start
 scripts/register.sh >"$out/registration-$TRACE"
 run single_test "$WARMUP" "$out/pre-$TRACE.jsonl"
 run single_test 100 "$out/control-$TRACE.jsonl"
 if [[ $TRACE == off ]];then localctl stop;fi
done
localctl halt
for b in single_test dual_test;do
 case $b in
 single_test) name=tc01-single-event-single-task;;
 dual_test) name=tc02-single-event-dual-task;;
 esac
 for mode in ${MODES:-hot};do
 dir=$out/$name/$mode;mkdir -p "$dir"
 for ((round=1;round<=ROUNDS;round++));do
 echo "$(date -Iseconds) $name $mode $round"
 instances=10;count=1
 if [[ $mode == hot ]];then instances=1;count=$SAMPLES;fi
 for ((i=0;i<instances;i++));do
 export CACHE_ROOT=$(mktemp -d "$NS_HOME/cache.XXXXXXXX")
 if [[ $mode == warm ]];then
 for p in 1;do
 mkdir "$CACHE_ROOT/cache$p"
 for so in build/task_{a,b,c}.so;do hash=$(sha256sum "$so"|cut -d' ' -f1);ln "$PWD/$so" "$CACHE_ROOT/cache$p/$hash.so";done
 done
 fi
 localctl runtimes
 if [[ $mode == hot ]];then
 run "$b" 1 "$dir/prime-$round.jsonl"
 python3 scripts/check-samples.py 1 >"$dir/baseline-$round.jsonl"
 run "$b" "$WARMUP" "$dir/pre-$round.jsonl";fi
 curl -fsS http://127.0.0.1:8080/v1/resources >>"$dir/resources-$round.jsonl"
 run "$b" "$count" "$dir/round-$round.jsonl"
 localctl halt
 done
 done
 done
done
exit "$failed"
