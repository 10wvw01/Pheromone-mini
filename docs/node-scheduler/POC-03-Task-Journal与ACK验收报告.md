# PoC 3 验收报告：Task Journal + Lease/ACK + At-least-once

- **分支**：`feature/node-scheduler`
- **日期**：2026-12-08
- **输入**：PoC 1 POSIX SHM queue/Region、PoC 2 Queue Process Subscribe/Notify
- **范围**：Task Journal、双副本提交、所有 Task 先登记、Input/Output Lease ACK、Admission ACK、Worker 生命周期、Node/业务进程异常恢复
- **结论**：**当前可用 Debian Linux 环境下通过；目标 Go 1.24.13 / 实际部署发行版复验待补。可以进入 PoC 4。**

## 1. 验证环境

| 项目 | 实测值 |
|---|---|
| OS | Debian GNU/Linux 13 (trixie) |
| 架构 / Kernel | x86_64 / 6.18.64 |
| Go / GCC | Go 1.23.2 / GCC 14.2.0 |
| POSIX SHM | `/dev/shm`，3 GiB 可用 |
| 项目目标 Go | 1.24.13 |

## 2. 验证用例与结果

| 用例 | 验证方式 | 结果 |
|---|---|---|
| TaskID 幂等 | 同一 TaskID 重复创建只保留一条记录 | PASS |
| TaskID 冲突 | 相同 TaskID、不同不可变参数明确报冲突 | PASS |
| Journal 多进程写入 | 4 个进程 × 100 Task，共 400 条 | PASS |
| Journal 容量边界 | 容量耗尽返回 ErrJournalFull，不覆盖旧任务 | PASS |
| 配置一致性 | Attach 时容量与创建配置不一致，明确拒绝 | PASS |
| 状态机与 CAS | 非预期状态更新被拒绝；非法终态转换被拒绝 | PASS |
| Journal 更新中崩溃 | 双副本写入时 kill 写入进程，保留旧 COMMITTED 版本 | PASS |
| Node 进程退出 | kill 打开 Journal 的进程，重开 SHM 后恢复原记录和状态 | PASS |
| 本地 Pool 入队顺序 | Mock Pool 在 TryEnqueue 内检查，Journal 已存在 CREATED | PASS |
| 本地资源不足 | Pool 拒绝后仍保留 CREATED 记录，可继续提交 Task Input | PASS |
| Task Input ACK | Lease → Journal NODE_PENDING → Queue ACK | PASS |
| Input ACK 前 Node 崩溃 | Journal 已接管但未 ACK，租约过期后重新投递；TaskID 去重 | PASS |
| Output Admission ACK | Pool 接收后先持久化 ACCEPTED，再 ACK Output | PASS |
| Admission ACK 后队列 ACK 前崩溃 | 重投后识别 ACCEPTED，不重复入队 | PASS |
| Admission ACK 前进程崩溃 | 允许重复执行，验证 At-least-once 而非 Exactly-once | PASS |
| Output 不确定提交恢复 | OUTPUT_PENDING 重试可能产生重复消息，目标按 TaskID 去重 | PASS |
| 目标 Pool 拒绝 | 状态退回 NODE_PENDING，可选择另一个目标进程 | PASS |
| Worker 生命周期 | RUNNING、COMPLETED、FAILED 状态及失败原因 | PASS |
| 业务进程异常 | kill 业务进程，LOCAL_ACCEPTED/RUNNING/OUTPUT_QUEUED 进入 RETRY_PENDING | PASS |
| 终态保护 | COMPLETED 不因业务进程退出而重新激活 | PASS |
| Lease ACK/NACK | Token 校验、ACK 删除、NACK 释放、过期后重新投递 | PASS |
| 消费者进程异常 | kill 持有 Lease 的消费者，租约过期后另一进程重新 Lease | PASS |
| Node 恢复枚举 | 返回待恢复状态，排除 RUNNING 和终态记录 | PASS |

## 3. 执行结果

实际执行：

| 命令 | 结果 |
|---|---|
| `go build ./...` | PASS |
| `go vet ./...` | PASS |
| `go test -race -count=1 ./...` | PASS |
| `go test -count=25 -timeout=60s ./...` | PASS，整套状态、并发和故障注入用例重复 25 轮 |
| 测试 SHM 残留检查 | PASS，测试完成后无 poc3 SHM 对象残留 |

## 4. 关键设计验证

### 4.1 所有 Task 先登记，再交给执行系统

本地路径：

`Journal.Create(CREATED) → Pool.TryEnqueue → LOCAL_ACCEPTED`

跨进程路径：

`Journal.Create(CREATED) → Task Input.Write → INPUT_QUEUED`

Journal 不可用时，不允许绕过 Journal 直接入 Pool 或写 Task Input。

### 4.2 Journal 使用双副本记录，避免更新中断破坏旧状态

每个 Task 使用两个固定记录槽位。更新时写入非活动副本：

`WRITING → payload/version → COMMITTED`

如果进程在 COMMITTED 前崩溃，恢复时仍能读取上一份已提交记录。本次故障注入验证通过。

### 4.3 Input ACK 顺序

`Input Lease → Journal 接管/状态更新 → Input ACK`

如果 Node Scheduler 在 Journal 接管后、Input ACK 前崩溃，租约过期后会重新投递；Journal 按 TaskID 识别重复任务，再完成 ACK。

### 4.4 Output Admission ACK 顺序

`Output Lease → Pool.TryEnqueue → Journal ACCEPTED → Output ACK`

如果 Journal 已经记录 ACCEPTED，但 Output ACK 丢失，重投时目标进程识别已有 ACCEPTED 状态，不再重复入队。

如果 Pool 已经接收，但进程在 Journal 记录 ACCEPTED 前崩溃，则可能重复执行。这是 At-least-once 的预期语义。

### 4.5 本地任务同样纳入异常恢复

本地 Pool 已接收、正在执行的任务也保存在 Journal 中。业务进程异常后，Node Scheduler 根据 ProcessInstanceID 将其未完成任务转入 RETRY_PENDING。

COMPLETED、FAILED、EXPIRED 等终态不会因进程心跳变化被重新激活。

## 5. 实现资产

- `poc/01-posix-shm-queue/lease_linux.go`：LeaseToken、Lease、Ack、Nack、租约过期恢复；
- `poc/01-posix-shm-queue/region_linux.go`：固定大小共享内存 Region 和跨进程 WithLock；
- `poc/02-queue-notify/server_linux.go`：25ms 租约回收检查，消息重新可见后唤醒 Watcher；
- `poc/03-task-journal-ack/journal.go`：Task Journal、双副本记录、状态机；
- `poc/03-task-journal-ack/lifecycle.go`：本地入队、Input/Output ACK、Worker 生命周期和异常恢复；
- `poc/03-task-journal-ack/poc3_test.go`：多进程、ACK 边界和故障注入测试。

## 6. 未覆盖范围与必须保留的限制

1. **Journal 容量与回收**：当前是固定容量，满载返回 ErrJournalFull，不覆盖记录；没有实现终态保留期、压缩和在线扩容。正式实现前必须确定 Journal 的容量规划和终态回收策略。
2. **真实 Pool 联调**：当前使用 Mock Pool 验证调用顺序和去重；四个真实第三方 Pool 的查询、TryEnqueue、Started/Completed/Failed 回调属于 PoC 4。
3. **Task Envelope 完整性**：当前使用最小 JSON 字段，DataRef 是不透明字符串，不是实际 Data SDK 指针；完整地址透传属于 PoC 5。
4. **完整调度服务集成**：当前验证 Journal 和 ACK 原语及恢复函数，不是已集成到生产 Node Scheduler 的代码。
5. **主机重启**：不承诺主机重启后恢复。
6. **目标环境**：当前 Go 1.23.2，低于生产模块 Go 1.24.13；目标部署发行版复验待补。

## 7. 验收结论

**PoC 3 在当前可用 Linux 环境通过。PoC 4 的验证范围已明确，但真实第三方四池源码/SDK/API 尚未提供，因此当前暂停，不用 Mock 替代真实联调。**

阻塞条件和需要补充的接口材料见 [PoC 4 阻塞说明](POC-04-第三方四池联调阻塞说明.md)。PoC 4 完成前不启动 PoC 5 的 Data SDK 地址跨进程透传。

## 后续回归补验（2026-12-08）

Linux/Go 1.24.13 CI 已通过；补充发布方写 SHM 后、更新 Journal 排队状态前被独立 Watcher 提前接管的状态协调，TestWatcherMayAdvanceBeforePublisherUpdatesJournal 通过。详见 [PoC 5 验收报告](POC-05-Mock-Data-SDK跨进程验收报告.md) 和 [CI](https://github.com/10wvw01/Pheromone-mini/actions/runs/47942960133)。原先 PoC 4 的真实第三方依赖阻塞按用户确认已解除，改用 Mock 验证。
