# Pheromone-mini V0.7.0

Pheromone-mini 在一个 Linux 节点上做数据驱动调度。业务进程内的 Local Scheduler 匹配 DIRECT、BY_NAME 和 IMMEDIATE。资源与 Pool 容量允许时，任务直接在本进程入池。需要跨进程调度时，Node Scheduler 从 Task Input 领取任务，选择其他 READY 进程，由 Queue Process 将任务转入目标 Task Output。目标 Local 再次执行真实资源准入，入池后确认队列消息。

| 角色 | 入口 | 实现 |
| --- | --- | --- |
| Queue Process | `cmd/queue-process` | `internal/queue`，负责 POSIX SHM、UDS、租约、请求结果和 Transfer Journal |
| Node Scheduler | `cmd/node-scheduler` | `internal/node`，负责进程注册、资源状态和目标路由 |
| Business Process | `cmd/business-process` | `internal/engine`，嵌入 Local Scheduler，Demo 接入 Mock Data SDK 和 Pool |

## 构建和运行

需要 Linux、Go 1.24.13。辅助脚本使用 Bash 和 Python 3。

```sh
scripts/v07.sh build /tmp/pheromone-bin
scripts/v07.sh e2e
scripts/v07.sh recovery
```

E2E 启动 Queue、Node、业务 A、业务 B 四个独立进程。A 的 Mock Pool 返回 NoCapacity，B 通过原始 DataAddr 从共享测试目录读取数据。脚本在 `/tmp/pheromone-v07.*` 保存部署配置、进程日志和 `evidence.log`，退出时回收本次 Socket 和 SHM。

```sh
scripts/v07.sh start
# 从上一步输出取得 RUN_DIR，在另一终端提交测试数据。
printf '%s\n' '{"app_name":"ingest","bucket":"input","key":"ready","session_id":"demo","values":[11,21,34]}' > "$RUN_DIR/business-a.in"
scripts/v07.sh stop "$RUN_DIR"
```

`scripts/v07.sh recovery` 验证 ACK 前崩溃、租约重投、Node 与 Queue 重启、业务进程替换和来源 Pending 背压。性能测量使用 `scripts/v07.sh e2e --samples 100 --burst 600`。单进程接入示例可运行 `go run ./examples`。

功能验收脚本为 Business、Node 和 Queue 统一开启 Debug 日志。带 `--samples` 或 `--burst` 的运行、`latency-chain` 和跟踪开销对照统一使用 Info。Info 保留业务状态和链路控制所需事件，阶段延迟仍由独立的 `perftrace` 记录。直接启动二进制时默认 Info，可通过 `PHEROMONE_LOG_LEVEL` 设置级别。

## 部署与 API

- [queue.yaml](config/queue.yaml) 配置容量、租约、IPC 与 SHM。Queue 根据 `PHEROMONE_NODE_CONFIG` 加载部署清单，并在开放 Socket 前校验 Control SHM 的 ABI 和 App 摘要。
- [node_scheduler.yaml](config/node_scheduler.yaml) 由 Queue、Node 和业务进程共享。先启动 Queue，再启动 Node，最后启动业务进程。对每份 App 文件调用 `TriggerInit`，清单中的 App 全部通过初始化屏障后即可发送事件。
- `EventTriggerNotify` 接收不透明字符串 DataAddr。TaskPool 接收含 TaskID 的六字段任务。数据存储和读取由 Data SDK 完成。
- `1006 NODE_NOT_READY` 表示跨进程提交所需的 Node 注册暂不可用。`1007 PENDING_QUEUE_FULL` 表示来源待写容量耗尽。一次事件已成功接收的 action 保留，调用方可用错误中的 TaskID 诊断首个失败 action。
- `EXTERNAL_MANAGED` 使用部署环境既有 cgroup。`NODE_MANAGED` 使用具备 CPU 与内存控制器权限的 cgroup v2 委派目录，并在业务进程首次进入 Pool 前完成归组。配置字段见下方样例。

```yaml
cgroup:
  mode: NODE_MANAGED
  delegated_path: /sys/fs/cgroup/pheromone-delegated
  cpu_period_us: 100000
  cpu_quota_us: 200000
  memory_max_bytes: 536870912
```

在委派目录有权限时，可以执行 `scripts/v07.sh e2e --delegated-path "$CGROUP_DIR"`。QAT 的 Socket 权限用例需要能以另一个 UID 启动连接方，`scripts/v07.sh qat` 使用 `runuser -u nobody` 执行该用例。

E2E-CHAIN-01 使用独立的 cgroup v2 委派目录与四个 Linux 进程，验证 IMMEDIATE 数据触发、CPU 不足转发、真实队列满转发以及本地执行。使用 `scripts/v07.sh e2e --chain --delegated-path "$CGROUP_DIR" --rounds 10 --results "$RESULTS_DIR"`，其中结果目录须为新目录。脚本保留逐轮日志、实际配置、CPU 计数器和结算结果。

## 设计与验收

- [V0.7.0 总体设计](docs/V0.7.0-design.md)
- [Queue 契约](docs/V0.7.0-Queue-Process-Interface-Contract.md)
- [Node 与 Queue 联合契约](docs/V0.7.0-Node-Queue-Integration-Contract.md)
- [进程 IPC 参考](docs/V0.7.0-Process-IPC-API-Reference.md)
- [Linux 验收报告与复现矩阵](docs/V0.7.0-acceptance.md)
- [E2E-CHAIN-01 十轮验收与实测数据](docs/V0.7.0-chain-e2e-acceptance.md)
- [实施进度](docs/V0.7.0-implementation-progress.md)
- [V0.6 历史设计](docs/DESIGN.md)

### SHM 兼容性

当前发布布局为 ABI 2。已有 ABI 1 开发期对象须由运维保存证据后显式清理，或者为 ABI 2 配置全新的 Control SHM 名称。使用相同名称遇到布局或摘要不一致时，Queue 启动会失败并保留已有对象。

### SHM Pool / DataSDK 改造分支

本分支从 `feature/v07-latency-breakdown` 派生。A/B/C/D 每个任务实际循环累加 1～20000，输出为输入加 200010000（初始输入 10，最终 800040010）。T23～T24 保持纯函数体计时。原 test-results 与原验收文档均为历史基线，不代表本分支的性能。Chain 模式已接入 M02/M03 `shm` 包：控制器创建匿名 memfd，两个业务进程共享 MAP_SHARED 映射，业务数据不再逐对象写文件。非 Chain 模式继续使用旧 MockDataSDK。具体接口、适配边界与验证命令见 [改造设计](docs/V0.7-shm-pool-datasdk-plan.md)。本分支尚未完成正式实机性能验收。
