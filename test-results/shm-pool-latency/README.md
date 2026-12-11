# V0.7 SHM Pool 跨进程原始采集

运行环境为 Ubuntu 24.04.4 LTS、Linux 6.8.0-138-generic、x86_64、2 个可用逻辑 CPU 和 Go 1.24.13，四个进程使用 `GOMAXPROCS=2`。P1/P2 各为 400m CPU、256 MiB、1 个 Worker，Task Pool 容量分别为 16 和 1。两个业务进程映射同一 memfd，A→D 的 Payload 为 8 字节 int64。Harness 从只读映射校验五个对象，确认 Queue、ACK、Pending 与 Worker 结算，通过 P1 的 DataSDK 回收 Session 的所有对象，再独立检查 Slot 状态与 Generation。 [环境](environment.json)

采集使用 Go 二进制提交 `ed2f0351e5d584c45fcb7d62dcf39f1d76952eb0`、Harness 提交 `805fe49935b2d71e650ce2949346133f647f7cd4`。两次冒烟和三轮正式采集复用同一组二进制。首次冒烟在 Session 结算时发现控制器遗漏 `begin`，其记录保存在 `attempts/smoke-initial/`。修订后重新执行一轮冒烟，随后依次启动三套独立进程。二进制的 SHA-256 和 Go 构建信息见环境记录。 [采集状态](collection-status.json)

三轮均完成 50 条预热链和 100 条正式链，全部通过。300 条正式链包含 1,200 个业务 Task。必需点位缺失、Trace 丢点和时钟读取错误均为 0。 [采集状态](collection-status.json) · [实机资源清理](resource-cleanup.json)

## 预热和打点状态

| 状态 | 原始记录 |
|---|---|
| 预热完成前，关闭打点 | 未采集 |
| 预热完成后，关闭打点 | 未采集 |
| 预热完成前，开启打点 | 150 条预热链，阶段为 `warmup` |
| 预热完成后，开启打点 | 300 条正式链，阶段为 `measurement` |

三轮均以 PerfTrace 正式模式 `1` 连续记录。预热链属于同轮部署的预热阶段，未另设零预热、关闭打点或 `detail` 对照轮次。各轮数据位于 [第 1 轮](formal/round-01/) · [第 2 轮](formal/round-02/) · [第 3 轮](formal/round-03/)。

## 运行方式

在 Linux 仓库根目录使用 Go 1.24.13 和已授权的空 cgroup v2 委派目录。结果目录需使用新路径。

```bash
export GOMAXPROCS=2
export PHEROMONE_V07_BUILD="$(mktemp -d /tmp/ph-shm-build.XXXXXX)"
scripts/v07.sh build "$PHEROMONE_V07_BUILD"
scripts/v07.sh e2e --chain --delegated-path "$CGROUP_DIR" --rounds 1 --results "$OUT/smoke"
scripts/v07.sh latency-chain --delegated-path "$CGROUP_DIR" \
  --warmup 50 --samples 100 --rounds 3 --results "$OUT/formal"
python3 -B scripts/v07-check-raw.py "$OUT"
```

## 文件

- `environment.json` 保存正式 RunID、内核、时钟域、Go 版本、二进制构建信息和 cgroup 现场配置。
- `smoke/round-01/` 保存冒烟的结果、配置、各进程日志、CPU 原始采样及四份原始 Trace。
- `formal/round-*/deployment.json` 记录进程身份、时钟域、memfd 和资源配置。`configs/` 保存该轮部署配置。
- `formal/round-*/raw-traces/` 保存各进程的 NDJSON Trace 和结构化业务、资源、调度日志，均为逐文件无损 gzip。
- `formal/round-*/sessions.ndjson.gz` 一行对应一次业务链，保留 `session_id`、`chain_index`、`sample_phase`、任务、控制命令、业务校验、结算与回收证据。`resource-samples.csv.gz` 保留各 cgroup 的 CPU 计数器和采样上下文。内存限额和部署时的 `memory.current` 见 `deployment.json`，采样期间的可用内存原始值见资源快照及准入日志。
- `formal/round-*/run.json` 保存该轮计划、尝试、业务通过、失败与清理状态。
- `collection-status.json` 保存采集及完整性检查结果。`tests/` 保存基础检查证据。
- [打点源码索引](source-index.md) · [原始 Trace 字段](trace-schema.json)

所有关键时间戳均为 `CLOCK_MONOTONIC_RAW` 的纳秒读数。Task 创建前用 SessionID 和输入 DataAddr 关联，创建后用 TaskID 关联。跨进程消息按 RequestID、DeliveryID、QueueID、Generation 和 TransferID 关联。Worker 只有在消费对应 Wake token 并随即取得同一任务时，T22 才包含用于因果关联的 `wake_id`。
