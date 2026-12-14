set -euo pipefail
R=$(realpath "$(dirname "$0")")
export GOMAXPROCS=2
W=$(mktemp -d)
base=${BASE:-/tmp/noisebase}
C=/sys/fs/cgroup/noise-$$
sudo mkdir "$C"
echo '+cpu +memory' | sudo tee "$C/cgroup.subtree_control"
trap 'sudo rmdir "$C"' EXIT
(date -Is; git rev-parse HEAD; git -C "$base" rev-parse HEAD; go version; go env CGO_ENABLED; python3 -V; uname -a; lscpu; free; cat /sys/devices/system/clocksource/clocksource0/current_clocksource) >"$R/host.txt"
(cd "$base"; go build -o "$W/base/" ./cmd/...)
go build -o "$W/new/" ./cmd/...
CGO_ENABLED=1 go build -tags perftrace_vdso -o "$W/libc/" ./cmd/...
for g in G0 G1 G2 G3 G4; do
 b=new; s=$PWD; opts=()
 case $g in
 G0) b=base; s=$base;;
 G2) opts=(--defer-diagnostics);;
 G3|G4) opts=(--defer-diagnostics --trace-mode main);;
 esac
 if [[ $g == G4 ]]; then b=libc; fi
 (cd "$s"; sudo env PATH="$PATH" GOMAXPROCS=2 python3 -B scripts/v07-latency-chain.py "$W/$b" --delegated-path "$C" --results "$R/$g" --unblocked --direct-readable --lock-wait futex --defer-worker-logs --batch-trace --warmup 100 --samples 300 --rounds 3 "${opts[@]}") > "$R/$g.log" 2>&1
 sudo chown -R "$(id -u):$(id -g)" "$R/$g"
done
