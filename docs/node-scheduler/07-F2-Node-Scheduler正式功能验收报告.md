# F2 验收报告：Node Scheduler 正式全局调度

- 分支：feature/node-scheduler
- 日期：2026-12-08
- 验证代码：2e964cf22a267a22bb1c68b1165e06fd9005b4ab
- 正式 CI：[47950776938](https://github.com/10wvw01/Pheromone-mini/actions/runs/47950776938)
- 五项 PoC 回归：[47950776963](https://github.com/10wvw01/Pheromone-mini/actions/runs/47950776963)
- 结论：**F2 Node 调度侧专项验收通过；真实 Local Scheduler 和 Worker 尚待 F3。**

## 1. 实现资产

| 文件 | 功能 |
|---|---|
| internal/node/scheduler_linux.go | 单 Input Watcher、Lease/Journal 接管/ACK、全局路由、Pending、Output 投递、准入结果 |
| internal/node/registry.go | 进程身份、心跳、负载时戳与 LoadSequence、候选过滤 |
| internal/node/control_linux.go | Node 控制面与数据面共同运行、UDS 准入协议 |
| internal/journal/journal_linux.go | 记录版本 CAS、目标及代次、拒绝快照和写入次数 |
| internal/contract/envelope.go | TaskEnvelope 和 TaskDelivery |
| internal/nodeconfig/config.go | 最大等待、重试、写入超时、Input Lease |
| cmd/node-scheduler/main_linux.go | 正式 Node 独立入口，从 RunControl 改为 Run |
| internal/node/scheduler_linux_test.go | 路由和状态机单元/组合测试 |
| tests/nodeprocess/dispatch_linux_test.go | 独立二进制跨进程、Node 重启和准入隔离 |

正式代码不依赖 poc。Local Scheduler 现有 Trigger/API 未改动。

## 2. 调度路径和职责

1. Watcher 订阅 input，再扫描 SHM；Lease 获取后解析 TaskEnvelope，通过 TaskID 与不可变字段核对 Journal。CREATED/INPUT_QUEUED 原子推进到 NODE_PENDING，再 ACK；重复消息不得回退状态。正常调用方必须预先登记，缺失 Journal 时 Node 按设计补建并记录警告，异常非法/冲突消息明确记录 TaskID（可取得时）和序列。Journal 暂时不可用时保留/重新 Lease 消息。
2. Pending 以 Journal 为权威索引；新注册、负载、接管和准入拒绝唤醒，100ms 定时扫描补偿与到期检查。无候选不忙轮询。
3. 核心 CPU/Memory/四池空闲/心跳/快照有效期过滤；先比较空闲 Worker 总数，再比较 CPU 可用量/需求与内存可用量/需求之和，同分按稳定 ID 轮询。源进程只接受接管后的新快照，拒绝进程仅接受拒绝后的新快照。注册表维护 LoadSequence；Journal 用同主机 Node 收到快照的时间戳持久化拒绝边界，以便 Node 重启后仍可比较（不依赖易重置的序号）。
4. 原子登记目标 ID、InstanceID、DeliveryAttempt 及 OUTPUT_PENDING，再写目标 Output。写入成功推进 OUTPUT_QUEUED；如果目标已推进更高版本，发布端 CAS 不覆盖。重启后尚处 OUTPUT_PENDING、同一目标重新注册时可以同代次重发。QueueWriteAttempts 和 DeliveryAttempt 独立；单目标每代次默认最多两次写入（含首次），失败后尝试其他目标；全失败继续 Pending，截止时 EXPIRED 并保留原因。
5. Output 消息是 TaskDelivery，不是裸 TaskEnvelope；目标核对 TaskID、目标 ID/InstanceID、DeliveryAttempt。目标准入 ACK 后进入 ACCEPTED，拒绝则回到 NODE_PENDING。目标 Watcher 负责 Queue ACK，Node 不直接操作目标队列消费位置。F3 必须在接受确认成功之前阻止 Worker 进入业务函数。

## 3. 准入 IPC 协议（v1）

使用现有 Node UDS，一请求一响应。请求字段：op、process_id、instance_id、task_id、delivery_attempt、reason（拒绝时）。Call 自动填入 version=1。

| op | 行为 |
|---|---|
| admission_check | 核验当前目标和派发代次、未过期、仍可准入；已确认的同一代次返回 duplicate=true |
| admission_accept | 目标 Pool 确认接收后，CAS 至 ACCEPTED；重复同代次接受返回 duplicate=true |
| admission_reject | 返回目标拒绝原因，CAS 至 NODE_PENDING；记录拒绝代次和负载边界 |

错误 code：INVALID、STALE_INSTANCE、STALE_DELIVERY、EXPIRED、RETRY。旧代次不得推进较新记录。RETRY/传输失败时目标不得提前 ACK 唯一队列副本；成功后才能 ACK，或按明确的失效状态处理旧消息。F3 还需要本地入队去重与执行 gate，不能把 duplicate=true 当作再次入队许可。Admission ACK 不是 Worker completion。

## 4. 配置与存储变化

| 参数 | 默认 |
|---|---|
| pending_retry_ms | 100 |
| max_wait_ms | 30000 |
| output_write_timeout_ms | 50 |
| output_write_retries | 2（含首次写入） |
| input_lease_ms | 5000 |

Node 最大等待从接管时开始，同时遵守 TaskEnvelope.Deadline（取较早者）；F3 负责按应用需求设置 Task deadline。以上为初始值，不是压测结论。输入 JSON 长度限定 2048 Bytes，Output 还须满足配置的队列记录上限；超出时明确错误/FAILED。DataRef 仍为不透明字符串，真实 SDK ABI 未确定。

**Journal 格式由 v1 升级至 v2**，单副本 payload 上限 8192 Bytes，容纳每个 Task 的拒绝快照及派发记录。旧 F1 v1 Journal 不自动迁移，不自动覆盖。已有测试部署应在停止全部相关进程后使用新 namespace，或经确认旧任务无需保留后由运维清理。不是线上无损升级方案。固定容量 Journal 尚未实现终态回收（F4）。

## 5. 实测结果

| 用例 | 结果 |
|---|---|
| TestPendingRejectReselectAndFence | PASS；旧源负载不选源、重复 Input 不回退、p2 拒绝后选 p3、旧 ACK 拒绝、重复 accept 幂等 |
| TestPendingAllowsSourceOrRejectedTargetOnlyAfterFreshReport | PASS；新负载才允许再次派发 |
| TestFullOutputRetriesThenAlternate | PASS；首目标满，两次写入超时，第二目标成功，总写入次数 3，DeliveryAttempt=2，ExecutionAttempt=0 |
| TestDeadlineAndCAS | PASS；到期 EXPIRED，旧记录版本不可覆盖终态 |
| TestResumeOutputPendingSameAttempt | PASS；同代次恢复投递 |
| TestNodeDispatchIndependentProcesses | PASS；独立 Queue/Node 二进制、无 Notify 时补偿接管、kill/restart Node、重选、旧 ACK 拒绝、最终 ACCEPTED，相关队列为空 |
| F1 基础包和进程重启回归 | PASS |
| gofmt、make build-node、go vet、专项 go test 与 go test -race | PASS |
| 五项独立 PoC 回归 | PASS |

实际日志：

    queue PID=5878, node old PID=5886, node new PID=5895, target=p3, attempt=2, state=ACCEPTED

实际 Node 进程被杀死后从 Journal 恢复 NODE_PENDING，测试客户端重新注册目标进程。目标客户端是测试夹具，不是已集成的第三方或真实 Local Scheduler；ExecutionAttempt=0，因为尚未运行 Worker。

## 6. 开发中发现与修复

- 首轮 CI gofmt 不通过，已修正。
- Output 写入可见后，目标 Admission 可能先于发布者更新 OUTPUT_QUEUED；用 Journal 版本 CAS 防止回退。Admission CAS 冲突时有界重读并重新核对完整代次。
- TaskEnvelope 的 Deadline 比较按时间点而非 Go time.Time 内部表示，避免序列化后的相同 Task 被误判为 TaskID 冲突。

## 7. 未完成边界

- F3：上游现有 EventTriggerNotify 接入、全部任务登记、四池真实 Goroutine Mock、真实 CPU/Memory 采样、Task Input 同步错误返回、目标二次资源准入、Worker gate 与本地入队去重。
- F4：进程失效确认与未完成任务恢复、Worker ExecutionAttempt fencing、Accepted/Running 恢复、旧 Output 消费者与进程代次隔离、Journal 终态回收。F2 仍使用每个稳定 ProcessID 一个 Output SHM，消息带 InstanceID 和 DeliveryAttempt；并非每个实例新建物理队列。OUTPUT_QUEUED 目前等显式准入或截止超时，不能把 F2 的 NODE_PENDING 重启实验宣称为完整 At-least-once 异常恢复验收。
- F5：实际四个 OS 进程的业务链、真实 SHM 数据、全部故障注入和目标环境复验。当前只是 Node 与 Queue 两个独立服务、测试客户端模拟源和目标。
- Journal 扫描复杂度、IPC 吞吐、队列与任务记录容量尚未压测。完整根模块 Linux/Windows 回归与专项 CI 分开，不将两者混同。

下一阶段 F3 在正式工程接入现有 Local Scheduler，而不是复制 PoC 的 Trigger 测试夹具。
