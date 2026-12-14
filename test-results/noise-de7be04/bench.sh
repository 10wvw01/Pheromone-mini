set -euo pipefail
R=$(realpath "$(dirname "$0")")
export GOMAXPROCS=2 CGO_ENABLED=1
W=$(mktemp -d)
for variant in base new libc; do
 (
 tags=()
 case $variant in
 base) cd "${BASE:-/tmp/noisebase}";;
 libc) tags=(-tags perftrace_vdso);;
 esac
 printf '{"Replace":{"%s/internal/perftrace/capture_bench_test.go":"%s/micro.go.txt"}}' "$PWD" "$R" >"$W/overlay"
 go test -c -overlay="$W/overlay" "${tags[@]}" -o "$W/$variant" ./internal/perftrace
 if [[ $variant != base ]]; then
   go version -m "$W/$variant"
   strace -f -e clock_gettime -o "$R/$variant.strace" "$W/$variant" -test.v -test.run '^TestRawClockDomain$'
   grep -c CLOCK_MONOTONIC_RAW "$R/$variant.strace"
 fi
 "$W/$variant" -test.run '^$' -test.bench 'Benchmark(MonotonicRaw|Capture)$' -test.count 30 -test.benchtime 100ms > "$R/$variant.bench"
 )
done
