# PoC 2 验收报告：Queue Process Subscribe/Notify

- **分支**：`feature/node-scheduler`
- **日期**：2026-12-08
- **输入**：PoC 1 POSIX SHM queue library
- **范围**：Queue Process 独立进程、UDS Subscribe/Notify、阻塞唤醒、队列 ID 隔离、服务异常重启和 watcher 重连
- **结论**：**当前可用 Debian Linux 环境下通过；目标 Go 1.24.13 / 实际部署发行版复验待补。可以进入 PoC 3。**

## 1. 验证环境

与 PoC 1 相同：

| 项目 | 实测值 |
|---|---|
| OS | Debian GNU/Linux 13 (trixie) |
| 架构 / Kernel | x86_64 / 6.18.64 |
| Go / GCC | Go 1.23.2 / GCC 14.2.0 |
| POSIX SHM | `/dev/shm`，3 GiB 可用 |
| 项目目标 Go | 1.24.13 |

该环境具备 Linux 多进程、POSIX SHM、UDS 和 Cgo 能力。Go 版本低于生产模块目标版本，目标机复验仍待补。

## 2. 验证用例与结果

| 用例 | 验证方式 | 结果 |
|---|---|---|
| 多订阅者通知 | 同一 Queue ID 建立两个独立订阅，Notify 后两个订阅者均收到 WAKE | PASS |
| 阻塞等待 | Wait 在无通知时至少阻塞 50ms，Notify 后被唤醒 | PASS |
| 先写后订阅 | 写入 SHM 但不发送 Notify，随后 Subscribe + 初始扫描仍读到数据 | PASS |
| Queue ID 隔离 | 对 Queue 1 Notify，不唤醒 Queue 2 的订阅者 | PASS |
| Queue Process 异常退出 | kill 独立 Queue Process，旧订阅连接返回错误 | PASS |
| 通知服务不可用 | Queue Process 停止时 Notify 失败，但已写入 SHM 的数据仍保留 | PASS |
| Queue Process 重启 | 重启后 Attach 原有 SHM，Watcher 重新订阅并在阻塞前扫描到原消息 | PASS |
| UDS 权限 | socket 文件权限为 0600 | PASS |
| 单实例约束 | 同一路径已有服务时，第二个 Queue Process 启动被拒绝 | PASS |
| 租约过期唤醒 | 消费者 Lease 到期后，Queue Process reaper 恢复消息并唤醒阻塞 Watcher | PASS |

## 3. 执行结果

在上述环境实际执行：

| 命令 | 结果 |
|---|---|
| `go build ./...` | PASS |
| `go vet ./...` | PASS |
| `go test -race -count=1 ./...` | PASS |
| `go test -count=25 ./...` | PASS，整套通知、重启和多进程用例重复 25 轮 |
| 测试 SHM 残留检查 | PASS，测试完成后无 poc2 SHM 对象残留 |

## 4. 验证出的协作规则

### 4.1 SHM 是数据事实来源，UDS 只负责唤醒

- Producer 先提交 SHM 队列记录；
- 然后通过 UDS 发送 Notify；
- Queue Process 只向订阅者发送 WAKE；
- Watcher 收到 WAKE 后回到 SHM 读取记录；
- Notify 丢失不会删除 SHM 数据。

### 4.2 Watcher 必须按“先订阅、再扫描、后阻塞”的顺序执行

正确顺序：

1. 建立 UDS 连接；
2. 收到 SUBSCRIBED 确认；
3. 扫描 SHM 队列；
4. 队列非空则消费；
5. 队列为空才阻塞等待 WAKE；
6. 收到 WAKE 后重新扫描。

如果先扫描、后订阅，可能在两步之间发生写入和通知，造成永久漏唤醒。

### 4.3 Queue Process 重启不等于 SHM 队列重建

本次 kill Queue Process 后，POSIX SHM 对象仍然存在。重启服务时通过 OpenQueue Attach 原对象，而不是清空或重新创建队列。

Watcher 的旧 UDS 连接失效，需要重新 Subscribe，并先扫描现有 SHM 数据。

### 4.4 租约过期也必须触发唤醒

PoC 1/3 的 Lease 语义要求消费者崩溃后，消息在租约到期时重新可见。PoC 2 增加 25ms 周期 reaper：检查各队列的过期租约，恢复后发送合并 WAKE，避免 Watcher 永久阻塞而无人触发下一次队列扫描。

### 4.5 通知可以合并，不能把通知数量当成任务数量

每个订阅者使用容量为 1 的 wake channel，重复通知可以合并。Watcher 被唤醒后必须 drain 队列，不能假设一次 WAKE 对应一个 Task。

## 5. PoC 2 的实现边界

代码位于 `poc/02-queue-notify/`：

- `server_linux.go`：Queue Process，创建/Attach 多个 SHM 队列，提供 UDS Subscribe/Notify；
- `client_linux.go`：订阅、通知、阻塞等待、SHM drain 和 WaitForData；
- `notify_test.go`：多订阅者、阻塞、丢通知、进程 kill/restart、队列隔离和权限测试。

该 PoC 复用 `poc/01-posix-shm-queue`，没有复制第二份队列实现。

## 6. 未覆盖范围

1. **消费 ACK/Lease**：旧版 WaitForData 示例仍使用 destructive Read；Task 可靠投递使用 PoC 1 Lease/Ack/Nack API，PoC 3 已完成其状态语义验证。
2. **Task Journal**：尚未验证所有 Task 在本地 Pool 入队和跨进程投递前先登记 Journal。
3. **生产级服务治理**：不包含外部 supervisor、协议版本协商、持久订阅注册和更完整的权限认证。
4. **主机重启恢复**：不在需求范围。
5. **目标 Go 1.24.13 / 实际部署发行版**：当前容器只有 Go 1.23.2，需目标环境复验。

## 7. 验收结论

**PoC 2 在当前可用 Linux 环境通过，可以继续 PoC 3。**

下一阶段只聚焦 Task Journal 和 ACK：
- 所有 Task 在本地 Pool 入队或写 Task Input 前先登记；
- Input Lease → Journal 接管 → Input ACK；
- Output Lease → 目标 Pool 接收 → Admission ACK；
- Worker Started/Completed/Failed 状态反馈；
- Node Scheduler、业务进程异常时按 Journal 恢复；
- 验证重复投递、TaskID 去重和允许重复执行的 At-least-once 语义。

不提前开始 PoC 4 的第三方四池完整联调或 PoC 5 的 Data SDK 地址透传。
