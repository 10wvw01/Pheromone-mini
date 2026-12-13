#!/bin/bash
# Run from repository root after the four captures.
set -eu
R=$(realpath "$(dirname "$0")")
overlay=$(mktemp)
trap 'rm -f "$overlay"' EXIT
printf '{"Replace":{"%s/internal/perftrace/single_mark_test.go":"%s/mark_test.go.txt"}}' "$PWD" "$R" >"$overlay"
GOMAXPROCS=2 go test -overlay="$overlay" ./internal/perftrace -run '^$' -bench '^BenchmarkSingleMark$' -count 30 -benchtime 100ms >"$R/mark.log"
