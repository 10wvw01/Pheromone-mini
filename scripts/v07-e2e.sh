#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# 验收依赖固定的 Go 版本，启动前先检查工具链。
if [[ $(go env GOVERSION) != go1.24.13 ]]; then
  echo 'Pheromone-mini V0.7.0 requires Go 1.24.13' >&2
  exit 1
fi
# 链路验收可直接复用调用方提供的构建产物。
if [[ ${1:-} == --chain && -n ${PHEROMONE_V07_BUILD:-} ]]; then
  shift
  exec python3 -B scripts/v07-chain.py "$PHEROMONE_V07_BUILD" "$@"
fi
run_dir=$(mktemp -d /tmp/pheromone-v07.XXXXXX)
if [[ ${1:-} == --chain ]]; then
  trap 'rm -rf -- "$run_dir"' EXIT
fi
# 在本轮运行目录分别构建 Queue、Node 和业务进程。
for role in queue-process node-scheduler business-process; do
  go build -o "$run_dir/$role" "./cmd/$role"
done
if [[ ${1:-} == --chain ]]; then
  shift
  python3 -B scripts/v07-chain.py "$run_dir" "$@"
  exit
fi
# 涉及断点的验收场景另行编译带测试故障注入入口的 Queue 二进制。
for option in "$@"; do
  if [[ $option == --ack-cut || $option == --source-expired || $option == --target-resource-cut ]]; then
    go test -c -o "$run_dir/queue-fault-test" ./internal/queue
    break
  fi
done
python3 -B scripts/v07-e2e.py "$run_dir" "$@" | tee "$run_dir/evidence.log"
