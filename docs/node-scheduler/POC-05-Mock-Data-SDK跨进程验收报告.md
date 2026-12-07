# PoC 5 验收报告：Mock Data SDK 跨进程地址透传

- 日期：2026-12-08
- 分支：feature/node-scheduler
- 源码：[poc/05-mock-datasdk](../../poc/05-mock-datasdk/README.md)
- 验证代码 commit：3a6d7c5dc5f2a0116e2be2a26bb1b1017ae32131
- CI：[47943243875](https://github.com/10wvw01/Pheromone-mini/actions/runs/47943243875)
- 结论：**Mock 数据地址透传及四进程最小调度链通过。** 不是正式生产 Scheduler 或真实 Data SDK 的全量验收。

## 1. 环境与测试约束

Linux/Go 1.24.13/GCC/CGO，复用前四项 PoC 的 POSIX SHM、Queue Process UDS、Task Journal/Lease/ACK 和 Mock Pool。

测试夹具设定：
- Queue Process 管理 1 个 Task Input、2 个 Task Output（每业务进程一个）及 Journal；
- 两个业务进程分别四池，每池一个 Worker；源进程四池全忙，目标四池空闲；
- Task 队列容量 16，单记录容量 1024 Bytes；业务共享内存数据 10240 Bytes；
- CPU/Memory 采用固定模拟值 400m、64 MiB；Node 测试筛选阈值 100m、16 MiB；空闲 Worker 数为真实查询结果，通过实际 UDS 上报；
- Mock Data SDK 返回 SHM 对象名、偏移、长度组成的字符串；仅 SDK 解释，调度模块原样透传。这个字符串格式不是对真实统一地址 ABI 的定义。

## 2. 端到端路径

Mock Actor/SDK 写入共享业务数据 → Mock Trigger 生成 Task → Task Journal 登记 → 源四池均忙 → Task Input → Node Watcher Lease/Journal 接管/ACK → Node 按 IPC 负载选择 Process 2 → Task Output2 → 目标 Watcher Lease/二次准入 → 空闲 Mock Pool → 目标 Mock Data SDK 读取数据 → 完成状态。

节点、源和目标三方核对同一地址；数据不进入 Task 队列。测试结束前业务共享内存对象保留，所有子进程退出后由测试清理。真实 Data SDK 的跨会话引用保留/回收策略仍待验证。

## 3. CI 实测记录

| 项目 | 结果 |
|---|---|
| Queue Process PID | 8623 |
| Node PID | 8630 |
| Source PID | 8642 |
| Target PID | 8636 |
| 业务数据 | 10240 Bytes |
| 源/目标空闲 Worker 数 | 0 / 4 |
| Node 选中目标 | Process 2 |
| 统一地址 | 源、Node、目标及 Journal 完全一致 |
| SHA-256 | 75497849c172d88a38e271cc6ce82f31adbba1f16b6191d8ddaeb4e9f6268e52 |
| 字节内容 | 完全一致 |
| 最终 Journal | COMPLETED，ExecutionAttempt=1 |
| 三个共享队列 | 空 |
| 无效 Mock 数据引用 | 拒绝 |

日志：

    queuePID=8623 nodePID=8630 sourcePID=8642 targetPID=8636 bytes=10240 sha256=75497849c172d88a38e271cc6ce82f31adbba1f16b6191d8ddaeb4e9f6268e52 journal=COMPLETED

TestMockDataSDKFourProcessFlow、TestMockDataSDKRangeValidation 均 PASS；go build、go vet、go test -race、go test -count=10 通过。PoC 1–4 在同一 CI 中先行回归通过。

## 4. 本轮发现并修复的并发问题

SHM 写入已经可见时，独立 Watcher 可能在发布方更新 Journal 的 INPUT_QUEUED / OUTPUT_QUEUED 状态前先完成接管/准入。不能将已经成功交接的任务误报为投递失败，也不能覆盖更先进的状态。

PoC 3 增加发布状态冲突协调、允许 OUTPUT_PENDING 到 ACCEPTED；TestWatcherMayAdvanceBeforePublisherUpdatesJournal 在 [CI 47942960133](https://github.com/10wvw01/Pheromone-mini/actions/runs/47942960133) 及最终 CI 通过。该修复仅覆盖 PoC 单发布者/单派发尝试的状态竞争，不能替代正式实现的并发所有权与 attempt fencing。

## 5. 验收边界及正式实现前的剩余项

已通过的是 Mock 环境中的技术可行性与最小调度流，不等于原需求全部验收。主工程原有 EventTriggerNotify、Resource Sampler、Router 尚未接入这些 PoC。CPU/Memory 为模拟值，负载只上报一次；没有完成后台周期采样、进程心跳、完整 Pending Scheduler、目标失败重选、EventTriggerNotify 同步错误传递及全面故障注入。

正式实现还需补足：
- 队列限时写入覆盖锁争用时间；锁阻塞本身不能绕过总超时。
- 发布成功但 Notify 未发送、连接未断开时的最终唤醒保障。
- 任务派发尝试和执行尝试的所有权校验、过期回调隔离；Journal 容量与安全回收。
- 真实第三方 Pool / Data SDK 交付后，替换适配层并验证真实生命周期、共享内存引用可见性、引用回收和数据有效期。

以上不阻塞当前 Mock 技术预研结论，不得在生产实现验收中跳过。
