# V0.7.0 时延打点源码索引

行号对应正式打点版本 `b40e0cb4d884c4f2aa6e8a17b4e28e0522a8ba59`。时间源为 Linux `CLOCK_MONOTONIC_RAW`。记录位置在既有临界区内时沿用原锁。 [时钟实现](../../internal/timing/clock_linux.go) · [批量采集](../../internal/perftrace/trace.go)

| 点位 | 函数和计时边界 | 源码 |
|---|---|---|
| T01–T02 | `chainFixture.publish`，SDK Commit 前及成功后，返回 DataAddr 后补齐标识 | [chain_linux.go:335](../../cmd/business-process/chain_linux.go#L335) |
| T03 | 公共 `EventTriggerNotify` 入口 | [api.go:58](../../api/api.go#L58) |
| T04–T05 | `Runtime.Notify` 已选定 Action，生成 TaskID 并构建 Invocation 后 | [engine.go:264](../../internal/engine/engine.go#L264) · [TaskID](../../internal/engine/task_id.go) |
| T06、T20 | `router.admit`，读取并比较资源后、调用 Pool 之前 | [router.go:95](../../internal/engine/router.go#L95) |
| T07 | Router 确定资源错误、不足或池满，需要转发 | [router.go:57](../../internal/engine/router.go#L57) |
| T08 | `localScheduler.forward` 在原锁内追加到 Pending | [local_linux.go:132](../../internal/engine/local_linux.go#L132) |
| T09、T15 | `queue.Client.Call` 开始，取得 RPC RequestID 后将原始入口时间写入记录 | [client_linux.go:56](../../internal/queue/client_linux.go#L56) · [trace_linux.go:35](../../internal/queue/trace_linux.go#L35) |
| T10 | Input 的 Ledger 决议调用 `publishSlotTraced`，校验后原子写入 READY | [lane_decision_linux.go:60](../../internal/queue/lane_decision_linux.go#L60) · [lane_abi_linux.go:148](../../internal/queue/lane_abi_linux.go#L148) |
| T11 | Node 的 `Receive` 返回并完成 Delivery 解码 | [watcher_linux.go:275](../../internal/node/watcher_linux.go#L275) |
| T12–T14 | `route` 调用 `candidates` 前后，可写检查通过后选定 Output | [watcher_linux.go:398](../../internal/node/watcher_linux.go#L398) |
| T16 | Queue 服务端进入 TRANSFER 分支，解析请求前取时间 | [service_dispatch_linux.go:124](../../internal/queue/service_dispatch_linux.go#L124) |
| T17 | Journal 状态写入 COMMITTED | [transfer_linux.go:246](../../internal/queue/transfer_linux.go#L246) |
| T18 | Transfer 调用 `publishSlotTraced` 发布目标 Output READY | [transfer_linux.go:265](../../internal/queue/transfer_linux.go#L265) · [lane_abi_linux.go:148](../../internal/queue/lane_abi_linux.go#L148) |
| T19 | 目标 Local 的 `Receive` 返回并完成 Delivery 解码 | [local_queue_linux.go:282](../../internal/engine/local_queue_linux.go#L282) |
| T21 | 测试 Task Pool 在原锁内成功追加任务 | [chain_linux.go:47](../../cmd/business-process/chain_linux.go#L47) |
| T22 | 单 Worker 在原锁内实际移除任务 | [chain_linux.go:66](../../cmd/business-process/chain_linux.go#L66) |
| T23–T24 | Data SDK 读取及校验后执行 A/B/C/D 算术，输出准备与屏障在 T24 之后 | [chain_linux.go:292](../../cmd/business-process/chain_linux.go#L292) |
| T25 | 函数输出 Commit 成功，同一时间戳可用作下一个函数的 T02 | [chain_linux.go:335](../../cmd/business-process/chain_linux.go#L335) |

| 辅助点 | 操作和计时边界 | 源码 |
|---|---|---|
| D01 | 公开 API 返回 | [api.go:62](../../api/api.go#L62) |
| D02 | Probe 读缓存、锁、命中、主动采样、等待采样、系统读取和 CPU 计算；资源比较用 T06/T20 作结束边界 | [router.go:95](../../internal/engine/router.go#L95) · [sample.go:47](../../internal/resource/sample.go#L47) · [base_linux.go:41](../../internal/resource/base_linux.go#L41) |
| D03 | 调用入池、Pool 锁、实际追加 T21、发信号、调用返回 | [router.go:140](../../internal/engine/router.go#L140) · [chain_linux.go:39](../../cmd/business-process/chain_linux.go#L39) |
| D04 | 请求帧到达并用原 ID 关联、服务锁申请和获取 | [server.go:103](../../internal/ipc/server.go#L103) · [service_linux.go:135](../../internal/queue/service_linux.go#L135) |
| D05 | Ledger admit、记录决议、决议应用和 resolve | [service_linux.go:149](../../internal/queue/service_linux.go#L149) · [lane_decision_linux.go:110](../../internal/queue/lane_decision_linux.go#L110) · [Ledger 实现](../../internal/queue/request_ledger_linux.go) |
| D06、D11 | Input/Output READABLE 发布、进入发送、发送返回、IPC 解码、Watcher 观察 | [subscription_linux.go:150](../../internal/queue/subscription_linux.go#L150) · [service_linux.go:100](../../internal/queue/service_linux.go#L100) · [connection.go:219](../../internal/ipc/connection.go#L219) · [Node](../../internal/node/watcher_linux.go#L154) · [Local](../../internal/engine/local_queue_linux.go#L313) |
| D07、D12 | Receive 调用、实际 LEASED、响应发送/收到/解析返回 | [trace_linux.go:36](../../internal/queue/trace_linux.go#L36) · [lane_decision_linux.go:80](../../internal/queue/lane_decision_linux.go#L80) · [server.go:145](../../internal/ipc/server.go#L145) · [connection.go:141](../../internal/ipc/connection.go#L141) |
| D08、D09、D10 | 原子写入 PREPARED、DEST_STAGED、SOURCE_ACKED 后分别采集 | [transfer_linux.go:104](../../internal/queue/transfer_linux.go#L104) · [DEST_STAGED](../../internal/queue/transfer_linux.go#L222) · [SOURCE_ACKED](../../internal/queue/transfer_linux.go#L252) |
| D13 | Transfer Client 返回，可晚于目标消费 | [trace_linux.go:41](../../internal/queue/trace_linux.go#L41) · [client_linux.go:56](../../internal/queue/client_linux.go#L56) |
| D14 | Output ACK 调用、终态写入、调用返回 | [trace_linux.go:46](../../internal/queue/trace_linux.go#L46) · [lane_decision_linux.go:102](../../internal/queue/lane_decision_linux.go#L102) |
| D15 | Worker 完成整个调用和屏障，标记执行状态已空闲 | [chain_linux.go:157](../../cmd/business-process/chain_linux.go#L157) |
| D16 | 进入等待、业务进程接收控制器释放命令并即将关闭 Channel、Worker 实际退出等待 | [chain_linux.go:216](../../cmd/business-process/chain_linux.go#L216) · [barrier](../../cmd/business-process/chain_linux.go#L269) |

Source Pending JSON、原锁、唤醒和出队见 `localScheduler.forward` 和 `sourceSession`。Input SHM 槽位填充与 CRC 见 `tryWriteInputCommitted` 及 `stageSlot`。Node 任务校验、全局负载锁、候选筛选/得分/排序和 Output 可写判断见 `scheduler.candidates` 及 `route`。Transfer 的租约与队列校验、Journal 查询和写入、Payload 编解码、拷贝和 CRC 复检见 `transferCommitted` 及 `resumeTransferTraced`。目标去重、身份校验、Invocation 转换及活动记录见 `admitTarget`。 [Pending](../../internal/engine/local_linux.go#L94) · [发送](../../internal/engine/local_queue_linux.go#L58) · [Input](../../internal/queue/input_writer_linux.go#L20) · [Node](../../internal/node/watcher_linux.go#L292) · [Transfer](../../internal/queue/transfer_linux.go#L15) · [目标校验](../../internal/engine/local_queue_linux.go#L329)
