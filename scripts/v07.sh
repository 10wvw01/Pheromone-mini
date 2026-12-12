#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# 按子命令选择编译、运行验收、压测或停止已有部署。
case "${1:-}" in
  build)
    out=$2
    mkdir -p "$out"
    for role in queue-process node-scheduler business-process; do
      go build -o "$out/$role" "./cmd/$role"
    done
    ;;
  latency-chain)
    shift
    build_dir=${PHEROMONE_V07_BUILD:-}
    if [[ -z $build_dir ]]; then
      build_dir=$(mktemp -d /tmp/pheromone-latency-build.XXXXXX)
      trap 'rm -rf -- "$build_dir"' EXIT
      scripts/v07.sh build "$build_dir"
    fi
    python3 -B scripts/v07-latency-chain.py "$build_dir" "$@"
    ;;
  qat|nq)
    action=$1
    shift
    if [[ $action == qat ]]; then
      go test -race ./internal/queue ./internal/ipc -count=1
      exec scripts/v07-e2e.sh --ack-cut --recovery --check-socket-acl "$@"
    fi
    go test -race ./internal/node ./internal/queue ./tests/config ./tests/engine -count=1
    exec scripts/v07-e2e.sh --ack-cut --recovery --node-contract "$@"
    ;;
  start|e2e|recovery)
    action=$1
    shift
    case "$action" in
      start) exec scripts/v07-e2e.sh --serve "$@" ;;
      e2e) exec scripts/v07-e2e.sh "$@" ;;
      recovery) exec scripts/v07-e2e.sh --ack-cut --recovery "$@" ;;
    esac
    ;;
  stop)
    python3 - "$2" <<'PY'
import json
import os
import pathlib
import signal
import sys
import time

# 从部署标记读取记录的 supervisor 身份。
run = pathlib.Path(sys.argv[1]).resolve()
marker = run / "supervisor.json"
if not marker.exists():
    raise SystemExit("no running deployment supervisor in " + str(run))
supervisor = json.loads(marker.read_text())
pid = supervisor["pid"]
proc = pathlib.Path(f"/proc/{pid}")
# 校验 PID 的启动时刻和命令行，确认该进程仍是指定部署的 supervisor。
stat = (proc / "stat").read_text().rsplit(")", 1)[1].split()
args = (proc / "cmdline").read_bytes().split(b"\0")
if stat[19] != supervisor["start_ticks"] or os.fsencode(run) not in args or b"--serve" not in args:
    raise SystemExit("deployment supervisor identity no longer matches")
# 请求正常退出后等待标记移除，确认 supervisor 已完成清理。
os.kill(pid, signal.SIGTERM)
deadline = time.monotonic() + 30
while marker.exists() and time.monotonic() < deadline:
    time.sleep(0.05)
if marker.exists():
    raise SystemExit("deployment cleanup did not complete")
PY
    ;;
  *)
    echo 'Usage: scripts/v07.sh build OUTPUT_DIR | latency-chain | start | qat | nq | e2e | recovery | stop RUN_DIR' >&2
    exit 2
    ;;
esac
