# 同步诊断日志隔离

`PHEROMONE_HOTPATH_DEBUG=0` 在调用点跳过诊断日志。未设置或设为 `1` 时沿用原有日志行为。四个进程保留原有 Logger 与错误输出。正式采集保留 PerfTrace 模式 `1`、原有预分配缓冲和退出时批量导出。 [统一开关](../../internal/ipc/trace_linux.go#L9)

## 关闭的调用

| 模块 | 关闭的诊断 | 原先所在的位置 |
|---|---|---|
| 业务数据通知 | `Chain data committed`、`Chain EventTriggerNotify entered/returned` 及 `Logger.With` | T02 后至 T03 前，以及 D01.return 之后。保留 ObjRef 编码、PopBucket 和原有同步 API 调用 [代码](../../cmd/business-process/chain_linux.go#L524) |
| Trigger 与准入 | `Trigger matched`、`Resource admission`、`TASK_ACCEPTED`、`RESOURCE_INSUFFICIENT`、`POOL_NO_CAPACITY` | T05 后、T06/T20 后到入队前，以及预期拒绝后到 Pending 前。保留 Probe.Read、资源比较、T06/T07/T20 [Router](../../internal/engine/router.go#L53) · [资源准入](../../internal/engine/router.go#L124) |
| Task Pool | 每次入队尝试的 `Chain Pool.TryEnqueue` | 原 Task Pool Mutex 临界区内，T21 后至 `enqueue_return` 前。锁范围、队列操作及 Wake Channel 维持原样 [代码](../../cmd/business-process/chain_linux.go#L55) |
| Worker | `Chain Worker started` 及任务日志上下文、A/B/D 的计算诊断、A/C 的结束诊断、`Chain barrier released` | T22 至 T23 的准备路径，以及 T24 后、T25 后和 D16.exit 后的非实时证据 [执行](../../cmd/business-process/chain_linux.go#L411) · [屏障](../../cmd/business-process/chain_linux.go#L386) |
| Local Queue | Input 容量等待提示、`Local Output received`、`Local admitted forwarded task`、重复的 `Local acknowledged forwarded task` | Pending 等待、T19 后至目标准入、目标入池到 ACK 和 ACK 返回后。保留故障与异常日志 [Pending](../../internal/engine/local_queue_linux.go#L83) · [接收](../../internal/engine/local_queue_linux.go#L282) · [ACK](../../internal/engine/local_queue_linux.go#L402) |
| Node Scheduler | `Node Input received`、`Node target selected`、`Node Transfer confirmed`、`Node transferred task` | T11 后、T14 后到 T15 前和 Transfer 返回后。保留原候选、负载和 Transfer 操作 [接收](../../internal/node/watcher_linux.go#L275) · [路由](../../internal/node/watcher_linux.go#L403) |
| Queue Process | `Queue Input written`、`Queue Transfer committed`、`Queue Output acknowledged` | Queue 服务 `s.mu` 内，分别在 T10 后通知 Input 可读前、T18 后通知 Output 可读前、D14.settled 后返回前 [服务锁](../../internal/queue/service_linux.go#L135) · [调度](../../internal/queue/service_dispatch_linux.go#L48) |

## 保留的同步控制事件

| 事件 | 位置和保留原因 |
|---|---|
| `Chain barrier reached` | D16.enter 后、实际等待前，仅携带 SessionID 和 gate。Harness 据此执行 A/B 输出与 B Worker 屏障控制 |
| C 的 `Chain Worker calculated` | T24 后、C 输出 Put 前，仅携带函数名和 SessionID。Harness 确认 C 已实际完成计算，再释放 B Worker 屏障 |
| B/D 的 `Chain Worker finished` | T25 后、D15.finished 前，仅携带函数名和 SessionID。用于确认完成并检查 Worker、Pending 和 Queue 结算 |
| `Local Output ACK confirmed` | B/C 的 D14.return 后，保留 TaskID、SessionID、函数名及 DeliveryID。用于实时等待 ACK，可能与目标 Worker 同期执行 |
| `Chain placeholder enqueued`、`Chain placeholder drained` | 占位入队返回、原 Task Pool 锁释放后，以及占位 Task 出队后。Harness 随后用实际池长度确认 P2 容量用尽 |
| `Chain cached snapshot`、`Node accepted resource snapshot` | 原资源更新路径。Harness 用真实 Local 快照及匹配的 Node 接收快照判断就绪。Node 快照输出仍位于原 `s.mu` 临界区，可与路由竞争同一锁。首次报告的 Info 输出也保留 [Node](../../internal/node/server_linux.go#L204) |
| CPU 启停、进程注册与就绪、Session 就绪、池检查和 SHM 回收 | 用于负载控制、部署、结算和独立的回收验证。原有 Pool 检查在解锁后输出 [控制](../../cmd/business-process/chain_linux.go#L275) · [CPU](../../cmd/business-process/chain_linux.go#L545) |
| 真实错误、拒绝与异常路径 | 保留 Probe 失败、Pool 错误、拒绝、重复投递处理、进程及 IPC 故障等原有记录 |

上述控制和错误仍走同步输出。Task Pool 入队 Mutex 中的诊断输出已关闭，Queue 服务 Mutex 内正常 Input、Transfer、ACK 诊断也已关闭。Node 的资源快照是正常路径上保留的锁内控制输出。

## Harness 与证据

Worker 在任务输出提交后保存实际输入、输出和 DataAddr 到 Session 内存。现有 `inspect-pool` 命令可一并请求证据，在 Worker 空闲、队列为空、Pending 为零时每个进程输出一次 `Chain session evidence`。报告在 Task Pool 解锁后序列化。这增加了少量内存记录和结算期输出，复用了原控制通道与原来用于等待状态的轮询。Harness 继续从同一 memfd 独立读回五个对象，核对后进行既有回收。 [业务证据](../../cmd/business-process/chain_linux.go#L349) · [Harness](../../scripts/v07-chain.py#L630)

原始 T06/T20 通过 `value` 记录所用资源样本时间，和保留的 Local 快照关联。关闭诊断时 T14 的既有 `value` 字段填入选中 Node 报告的采样时间，替代原日志中的报告内容。T07、入队结果、Transfer Journal、Output ACK、T21/T22 与实际业务证据交叉校验。没有新增计时点，也没有改变已有计时语义。 [完整性检查](../../scripts/v07-check-raw.py#L200)

本轮代码行为差异限于诊断开关、必要控制输出、证据保存和 T14 关联字段。调度和准入算法、业务循环、资源负载与屏障、Queue 与 SHM 布局、IPC、DataAddr 和 Wake 机制沿用基线。
