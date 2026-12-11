# V0.7.0 连续业务链性能证据

[实验报告](../../docs/V0.7.0-latency-breakdown.md) · [源码索引](source-index.md) · [Trace 数据字典](trace-schema.json)

- `formal/` 存放主路径实验。每轮目录包含四进程身份、Go 进程实际 cgroup 配额、Socket 和 SHM 配置、三次资源预热证据、结算及清理状态、预热和正式逐链记录、压缩的原始日志与 Trace、内核 CPU 样本及逐任务拆解。合并统计为 `summary.json`、`summary.csv`。全部时延列以 ns 保存，报告和图以 µs 为主。
- `detail/` 存放独立的 D01–D16 诊断轮，含 Node、Transfer、Probe、通知、RPC 和 ACK 数据。
- `attempts/smoke/` 存放正式采样前 3+10 条链的原始诊断冒烟证据。该轮使用冒烟时的工作树，独立于正式统计。
- `instrumentation-overhead/` 存放 30 组轮换顺序单链实验、原版预检的附加单链证据、Go 基准和开销汇总。
- `regression/` 存放构建、功能、Race、Fuzz、专项与原有十轮 Chain 的结果。

按 TaskID 检索时，可先在 `task-latency.csv.gz` 定位轮次、DataAddr、函数和主路径时间。跨进程任务的 `cross-process-breakdown.csv.gz` 中有 Input RequestID、Input/Output DeliveryID、TransferID 和 Transfer RequestID。再在该轮的四份 `raw-traces/*.ndjson.gz` 中用 TaskID、DataAddr 或已有 RPC 标识查询。T01–T04 先按输入 DataAddr 关联，再经 T05 校验 TaskID。队列通知按 EventID 并结合 QueueID、Generation 和 EventSequence 追踪。逐链功能证据位于 `sessions.ndjson.gz` 中同一 SessionID 的 `tasks`、`gates` 和 `data`。

```bash
round=test-results/latency-breakdown/formal/round-01
task='从 task-latency.csv.gz 复制 TaskID'
zgrep -F "$task," "$round"/task-latency.csv.gz
zgrep -F "\"task_id\":\"$task\"" "$round"/raw-traces/*.ndjson.gz
```

正式入口用 `--trace-mode 1`，详细诊断用 `--trace-mode detail`。控制器为每个进程设置角色和独立的输出文件。
直接启动组件时，可通过 `PHEROMONE_PERF_TRACE=1`（或 `detail`）及 `PHEROMONE_PERF_FILE=/path/to/process.ndjson` 启用，
并使用 `PHEROMONE_PERF_CAPACITY` 指定进程缓冲区容量。正常退出时批量写入；中途强制终止可能来不及导出缓冲区。
