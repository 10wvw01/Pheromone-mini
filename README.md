# Pheromone-mini V0.7.0

Linux 单节点数据驱动调度。Business 进程嵌入 Local Scheduler；Node Scheduler 做跨进程目标选择；Queue Process 管理共享任务队列与控制面。Trigger 支持 DIRECT、BY_NAME、IMMEDIATE（按优先级匹配）。业务数据通过 DataSDK/SHM Pool 存储，DataAddr 为不透明 ObjRef 字符串。资源允许时本地入池，否则可转发的失败进入 Source Pending 和 Task Input，Node 选择目标，目标 Local 二次准入后入池并结算。

| 角色 | 入口 | 职责 |
| --- | --- | --- |
| Queue Process | cmd/queue-process | 队列共享区、控制接口、租约、账本、Transfer Journal、恢复 |
| Node Scheduler | cmd/node-scheduler | 进程身份、资源报告、目标路由 |
| Business Process | cmd/business-process | DataSDK、Local Scheduler、测试 Pool/Worker |

普通部署保留 Queue RPC；shared 模式中六种任务操作由调用方直接访问共享映射。DirectReadable 使用 futex 直连可读通知，控制面仍走 UDS。Chain 与普通多进程 E2E 均使用 memfd/MAP_SHARED；A/B/C/D 是实际循环计算的测试 fixture，不是通用 SO 执行器。

## 构建和验证

Linux、Go 1.24.13、Bash、Python3：

```bash
bash scripts/v07.sh build /tmp/pheromone-bin
go test ./... -count=1
go test -race ./shm -count=1
bash scripts/v07.sh e2e
bash scripts/v07.sh recovery
```

四函数功能验收（CGROUP_DIR 为具备 CPU/Memory 控制器权限的 cgroup v2 委派目录，RESULTS_DIR 为新目录）：

```bash
bash scripts/v07.sh e2e --chain --delegated-path "$CGROUP_DIR" --rounds 10 --results "$RESULTS_DIR" --queue-backend shared
```

最新无屏障实验：
```bash
GOMAXPROCS=2 bash scripts/v07.sh latency-chain --delegated-path "$CGROUP_DIR" --results "$RESULTS_DIR" --queue-backend shared --direct-readable --lock-wait futex --rounds 3 --warmup 50 --samples 100 --unblocked
python3 -B scripts/v07-latency-analyze.py "$RESULTS_DIR"
```
按部署权限调整运行方式；详细复现见性能文档。QAT、NQ、start/stop、单进程 examples 入口仍保留。

## 配置与 API

- [queue.yaml](config/queue.yaml)；[node_scheduler.yaml](config/node_scheduler.yaml)；[ABCD app.json](testsupport/chain/app.json)。
- 依赖顺序 Queue → Node → Business；所有 App 初始化完成后发送业务事件。NODE_MANAGED / EXTERNAL_MANAGED 配置 cgroup。
- TriggerInit(appJSONPath string) error；EventTriggerNotify(event DataReadyEvent, sourceFunction FunctionIdentity) error；TaskPool.TryEnqueue(task TaskInvocation) EnqueueResult。接口类型以源码为准。
- PHEROMONE_LOG_LEVEL 控制日志；性能 INFO 仍保留必要控制事件，PerfTrace 独立采集。
- Queue ABI 2 仍须检查布局摘要及模式；RPC/shared 共享区不在线混用，升级先排空并重新建立映射。

## 当前文档

- [总体软件设计](docs/V0.7.0-design.md)
- [Queue Process 契约](docs/V0.7.0-Queue-Process-Interface-Contract.md)
- [Node-Queue 联合契约](docs/V0.7.0-Node-Queue-Integration-Contract.md)
- [模块交互与 IPC 接口参考](docs/V0.7.0-Process-IPC-API-Reference.md)
- [DataSDK 与 SHM Pool](docs/V0.7.0-DataSDK-SHM-Pool.md)
- [共享队列直读直写实现](docs/shared-memory-queue-redesign.md)
- [Linux 验收与运行](docs/V0.7.0-acceptance.md)
- [ABCD E2E 专项验收](docs/V0.7.0-chain-e2e-acceptance.md)
- [ABCD 样例介绍 HTML](docs/Pheromone-mini%20V0.7%20%E7%AB%AF%E5%88%B0%E7%AB%AF%E8%B7%A8%E8%BF%9B%E7%A8%8B%E8%B0%83%E5%BA%A6%E6%A0%B7%E4%BE%8B%E4%BB%8B%E7%BB%8D.html)
- [最新时延拆解](docs/V0.7.0-latency-breakdown.md)

性能验收目标为单次跨进程调度 T05→T21 严格小于1ms，整链 A.T01→D.T25 仅作观测。2026-12-13 [真实资源准入复测](test-results/chain-real-linux-20261213/README.md)：B/C 跨进程 P50 698.706/684.328 µs，达标率93.50%/89.53%，P95/P99 尚未达标；3000 条正式链均通过功能校验。

2026-12-12 [正式实验](test-results/chain-e2e-linux-20261212/README.md)：最新无屏障 Mean 2272.204 µs，P50 2191.641 µs，300条正式链均通过功能检查，但均超过1ms。上一版扣除控制等待的 Mean 为4859.860 µs；相同场景新版扣控制等待为2304.887 µs。历史数据保留在 test-results，不代表当前实现；历史设计和过程文档可在 [清理前 Git 快照](https://github.com/10wvw01/Pheromone-mini/tree/0e654b2e25fe49e6a45f735fdcf45d000ecf93e7/docs) 查阅。
