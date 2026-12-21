#!/bin/bash
# Local Linux systemd benchmark. Use a dedicated NS_HOME and fresh OUT.
set -euo pipefail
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
 run single_test 50 "$out/pre-$TRACE.jsonl"
 run single_test 100 "$out/control-$TRACE.jsonl"
 if [[ $TRACE == off ]];then localctl stop;fi
done
localctl halt
for b in single_test dual_test demo;do
 case $b in
 single_test) name=tc01-single-event-single-task;;
 dual_test) name=tc02-single-event-dual-task;;
 demo) name=tc03-cross-process-chain;;
 esac
 for mode in cold warm hot;do
 dir=$out/$name/$mode;mkdir -p "$dir"
 for round in 1 2 3;do
 echo "$(date -Iseconds) $name $mode $round"
 instances=10;count=1
 if [[ $mode == hot ]];then instances=1;count=1000;fi
 for ((i=0;i<instances;i++));do
 export CACHE_ROOT=$(mktemp -d "$NS_HOME/cache.XXXXXXXX")
 if [[ $mode == warm ]];then
 for p in 1 2 3;do
 mkdir "$CACHE_ROOT/cache$p"
 for so in build/task_*.so;do hash=$(sha256sum "$so"|cut -d' ' -f1);ln "$PWD/$so" "$CACHE_ROOT/cache$p/$hash.so";done
 done
 fi
 localctl runtimes
 if [[ $b == demo ]];then localctl multi;fi
 if [[ $mode == hot ]];then
 run "$b" 1 "$dir/prime-$round.jsonl"
 n=1;if [[ $b == demo ]];then n=3;fi
 python3 scripts/check-samples.py "$n" >"$dir/baseline-$round.jsonl"
 run "$b" 50 "$dir/pre-$round.jsonl";fi
 curl -fsS http://127.0.0.1:8080/v1/resources >>"$dir/resources-$round.jsonl"
 run "$b" "$count" "$dir/round-$round.jsonl"
 localctl halt
 done
 done
 done
done
exit "$failed"
