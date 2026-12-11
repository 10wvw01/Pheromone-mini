# V0.7 实验一 · 同步诊断日志隔离

本轮从归档提交 `a843791d4a8b77114e1cdcf877e64c0cb12dac1a` 建立独立实验分支。采集的二进制及 Harness 使用提交 `dae7d5e7ab3ea44249de3a5ca73c3c893ddf6224`。四个进程设置 `PHEROMONE_HOTPATH_DEBUG=0`、`PHEROMONE_PERF_TRACE=1`、`PHEROMONE_PERF_CAPACITY=131072` 与 `GOMAXPROCS=2`。必要的实时控制、资源快照和错误继续同步输出。 [日志改动和保留项](logging-changes.md) · [实机环境](environment.json)

业务仍为 A/D 在 P1 本地执行，B 因真实 CPU 不足转发到 P2，C 因 P2 实际 Task Pool 满转发到 P1。Harness 通过共享内存独立读回最终结果 `800040010`。每轮独立部署四个进程，一次创建共享池，串行执行 50 条预热链和 100 条正式链，以 `sample_phase` 区分两阶段。 [实际采集状态](collection-status.json) · [资源清理](resource-cleanup.json)

单条冒烟和三轮正式采集均通过。150 条预热链及 300 条正式链全部成功，包含 1,200 个正式 Task。必需点位缺失、Trace 丢点、时钟读取错误和因果顺序错误均为 0。 [完整性检查](collection-status.json)

## 原始文件

- [冒烟](smoke/round-01/) 保留单条业务链的四进程 Trace、日志、配置、结果与 CPU 采样。
- [正式第 1 轮](formal/round-01/) · [正式第 2 轮](formal/round-02/) · [正式第 3 轮](formal/round-03/) 各包含 `deployment.json`、`configs/`、`run.json`、四个进程的 `raw-traces/`、`sessions.ndjson.gz` 及 `resource-samples.csv.gz`。gzip 文件可无损解压。
- `sessions.ndjson.gz` 包含 SessionID、样本阶段、实际 Worker 输入输出、DataAddr、控制命令和 SHM 回收。资源采样表保留内核 CPU 原始计数，业务和 Node 日志保留带时间戳的资源快照。
- [打点源码索引](source-index.md) · [Trace 字段](trace-schema.json) · [基础检查](tests/gates.json) · [基线归档](../shm-pool-latency/README.md)

## 采集命令

在使用 Go 1.24.13 的 Linux 环境中指定已授权的独立 cgroup v2 委派目录及新结果目录。冒烟和三轮正式采集复用同一套二进制。

```bash
export PHEROMONE_HOTPATH_DEBUG=0 PHEROMONE_PERF_TRACE=1 PHEROMONE_PERF_CAPACITY=131072 GOMAXPROCS=2
export PHEROMONE_V07_BUILD="$(mktemp -d /tmp/ph-shm-no-debug-build.XXXXXX)"
scripts/v07.sh build "$PHEROMONE_V07_BUILD"
scripts/v07.sh e2e --chain --delegated-path "$CGROUP_DIR" --rounds 1 --results "$RESULTS/smoke"
scripts/v07.sh latency-chain --delegated-path "$CGROUP_DIR" \
  --warmup 50 --samples 100 --rounds 3 --results "$RESULTS/formal"
python3 -B scripts/v07-check-raw.py "$RESULTS"
```
