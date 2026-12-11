# 日志隔离实验原始 Trace 源码索引

实验代码和控制器提交为 `dae7d5e7ab3ea44249de3a5ca73c3c893ddf6224`。事件时间由 Linux `CLOCK_MONOTONIC_RAW` 读取，进程退出时统一导出。 [时钟](../../internal/timing/clock_linux.go#L21) · [Trace 缓冲区和导出](../../internal/perftrace/trace.go)

| 点位 | 代码边界 | 源码 |
|---|---|---|
| T01 | `DataSdk.Put` 入口调用观察回调，提交成功后用 ObjRef 补齐事件标识 | [sdk.go:81](../../shm/sdk.go#L81) · [chain_linux.go:513](../../cmd/business-process/chain_linux.go#L513) |
| T02 | Alloc、Write、PushBucket 成功后，同步 WriteHook 入口的同一次时钟读数 | [sdk.go:81](../../shm/sdk.go#L81) · [chain_linux.go:504](../../cmd/business-process/chain_linux.go#L504) |
| T03、D01.return | 公共 `EventTriggerNotify` 入口和 API 返回 | [api.go:58](../../api/api.go#L58) |
| T04、T05 | Action 匹配完成。SessionID、TaskID、函数信息和 DataAddr 填充完成后进入 Router | [engine.go:263](../../internal/engine/engine.go#L263) |
| T06、T20 | 来源和目标 Local 的资源读数及准入比较完成，均位于实际 Task Pool 调用前 | [router.go:119](../../internal/engine/router.go#L119) |
| T07 | 来源 Router 决定因资源或容量原因转发 | [router.go:59](../../internal/engine/router.go#L59) |
| T08 | Task 进入来源 Local 的 Pending | [local_linux.go:130](../../internal/engine/local_linux.go#L130) |
| T09、T15 | 写 Task Input 和请求 Transfer 的 Queue Client 调用入口。取得 RequestID 后补齐关联 | [client_linux.go:56](../../internal/queue/client_linux.go#L56) · [trace_linux.go:34](../../internal/queue/trace_linux.go#L34) |
| T10 | Task Input 的 READY 发布 | [lane_decision_linux.go:63](../../internal/queue/lane_decision_linux.go#L63) · [lane_abi_linux.go:148](../../internal/queue/lane_abi_linux.go#L148) |
| T11 | Node 从 Input Receive 返回，已解码 Delivery | [watcher_linux.go:275](../../internal/node/watcher_linux.go#L275) |
| T12–T14 | Node 开始筛选候选，候选列表完成，最后选定可写的 Task Output | [watcher_linux.go:400](../../internal/node/watcher_linux.go#L400) |
| T16 | Queue 服务进入 Transfer 分支，解析请求前取时间 | [service_dispatch_linux.go:128](../../internal/queue/service_dispatch_linux.go#L128) |
| T17 | Transfer Journal 发布 COMMITTED | [transfer_linux.go:246](../../internal/queue/transfer_linux.go#L246) |
| T18 | 目标 Task Output 发布 READY | [transfer_linux.go:265](../../internal/queue/transfer_linux.go#L265) · [lane_abi_linux.go:148](../../internal/queue/lane_abi_linux.go#L148) |
| T19 | 目标 Local 从 Output Receive 返回，已解码 Delivery | [local_queue_linux.go:282](../../internal/engine/local_queue_linux.go#L282) |
| T21、T22 | Task Pool 实际追加任务、Worker 实际移除任务，均在现有队列锁内取时间 | [chain_linux.go:55](../../cmd/business-process/chain_linux.go#L55) · [chain_linux.go:102](../../cmd/business-process/chain_linux.go#L102) |
| T23、T24 | ObjRef 解析、Pin、Get、读取 int64、确定输出 bucket 后开始循环和加法，计算完成立即取时间 | [chain_linux.go:411](../../cmd/business-process/chain_linux.go#L411) |
| T25 | 上游输出 Put 已成功提交。A、B、C 的 T25 和下游 T02 来自同一次时钟读数 | [chain_linux.go:504](../../cmd/business-process/chain_linux.go#L504) |

| 辅助点 | 代码边界 | 源码 |
|---|---|---|
| `task_queue.enqueue_start`、D03.lock_request、D03.lock_acquired、T21、`task_queue.enqueue_return` | `TryEnqueue` 入口、申请原 Mutex、取得锁、成功追加、实际返回。按 `process_id` 和 `enqueue_id` 匹配一次尝试 | [chain_linux.go:55](../../cmd/business-process/chain_linux.go#L55) |
| D03.signaled、`worker.wake_observed` | 成功发送的带标识 Wake token 的发布边界，以及 Worker 实际接收该 token 的时刻。T22 仅在同一任务紧接观察后出队时附带同一 `wake_id` | [chain_linux.go:80](../../cmd/business-process/chain_linux.go#L80) · [chain_linux.go:102](../../cmd/business-process/chain_linux.go#L102) |
| `input.shm_start`、`input.shm_end` | Task Input 写入 WRITING Slot，含拷贝和 CRC。READY 发布仍由 T10 记录 | [input_writer_linux.go:92](../../internal/queue/input_writer_linux.go#L92) |
| `transfer.copy_start`、D09.dest_staged、D10.source_acked | Task Output Slot 写入起点，Journal 发布 DEST_STAGED 和 SOURCE_ACKED | [transfer_linux.go:221](../../internal/queue/transfer_linux.go#L221) · [transfer_linux.go:255](../../internal/queue/transfer_linux.go#L255) |
| D14.call、D14.settled、D14.return | Output ACK 请求、Queue 终态写入和客户端收到返回 | [trace_linux.go:45](../../internal/queue/trace_linux.go#L45) · [lane_decision_linux.go:97](../../internal/queue/lane_decision_linux.go#L97) · [client_linux.go:56](../../internal/queue/client_linux.go#L56) |
| D15.finished | Worker 结束执行，输入 Pin 已释放，原有 Worker 状态恢复为空闲 | [chain_linux.go:221](../../cmd/business-process/chain_linux.go#L221) |
| D16.enter、D16.release、D16.exit | Worker 进入测试屏障、控制命令发布关闭信号、Worker 实际退出等待 | [chain_linux.go:295](../../cmd/business-process/chain_linux.go#L295) · [chain_linux.go:386](../../cmd/business-process/chain_linux.go#L386) |
| `data_sdk.put_start`、`data_sdk.committed` | D 的最终输出 Put 入口和同步 Hook 入口。最终输出 commit 与 D.T25 使用同一读数 | [chain_linux.go:516](../../cmd/business-process/chain_linux.go#L516) |
| `cpu_load.started`、`cpu_load.stopped` | P1 真实 CPU 工作负载的 ticker 启停。控制器原始命令时间保存在 Session 的 `control` 中 | [chain_linux.go:545](../../cmd/business-process/chain_linux.go#L545) · [v07-chain.py](../../scripts/v07-chain.py) |

历史详细模式的附加点仍沿用原有开关和源码。 [历史源码索引](../latency-breakdown/source-index.md)

本轮 T14 的 `value` 为所选进程的 Node 负载报告采样时间。使用 `related_process_id` 和该采样时间关联保留的 Node 快照。 [日志关停与控制事件](logging-changes.md)
