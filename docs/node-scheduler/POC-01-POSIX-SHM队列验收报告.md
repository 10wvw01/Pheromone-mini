# PoC 1 验收报告：POSIX SHM MPSC/SPSC 队列

- **分支**：`feature/node-scheduler`
- **日期**：2026-12-08
- **范围**：POSIX SHM 对象创建/Attach、跨进程 MPSC/SPSC、有界队列、fcntl 文件记录锁、进程被 kill 后的共享状态恢复
- **结论**：**当前可用 Debian Linux 环境下通过；目标 Go 1.24.13 / 实际部署发行版复验待补。可以进入 PoC 2。**

## 1. 验证环境

| 项目 | 实测值 |
|---|---|
| OS | Debian GNU/Linux 13 (trixie) |
| 架构 | x86_64 |
| Kernel | 6.18.64 |
| Go | 1.23.2 |
| GCC | 14.2.0 |
| POSIX SHM | `/dev/shm`，3 GiB 可用 |
| 项目目标 Go | 1.24.13 |

当前容器具备 Linux 内核、POSIX SHM 挂载、Cgo/GCC 和多进程执行能力，不属于“完全没有可用环境”。但它不是目标部署发行版，且 Go 工具链低于仓库生产模块要求，因此本次结果不冒充目标机验收。

## 2. 验证用例与结果

| 用例 | 验证方式 | 结果 |
|---|---|---|
| MPSC | 4 个独立生产者进程，每个写入 250 条；单消费者读取共 1000 条，校验无重复 | PASS |
| SPSC | 独立生产者/消费者进程，传递 500 条有序消息，校验顺序和内容 | PASS |
| 有界队列 | 容量设为 2，写满后再写，35ms 超时返回；消费一条后可继续写 | PASS |
| 生产者崩溃：WRITING | 写入者持锁并停留在半写入状态，SIGKILL 后恢复程序清理未提交槽位 | PASS |
| 生产者崩溃：READY 未推进 tail | 写入者发布 READY 后、tail 提交前被 kill，恢复程序完成提交并保留消息 | PASS |
| 消费者崩溃：LEASED 未推进 head | 消费者将消息标为 LEASED 后被 kill，恢复程序重新标记 READY，消息可再次读取 | PASS |
| 创建者进程退出 | 创建者进程创建并写入 POSIX SHM 后被 kill，另一进程重新 Attach 并读取原消息 | PASS |\n| 同进程多句柄 unlink 约束 | 存在打开句柄时拒绝 unlink，全部关闭后允许 unlink | PASS |
| 同进程并发 | 8 个 goroutine 并发写入共 400 条，进程内 Go mutex 序列化成功 | PASS |
| 多句柄关闭 | 同一进程打开两个逻辑 Queue 句柄，关闭其中一个时，另一句柄持有的 fcntl 锁仍有效 | PASS |

## 3. 执行结果

以下命令均在上述环境实际执行：

| 命令 | 结果 |
|---|---|
| `go build -o /tmp/poc1-posix-shm-queue-bin .` | PASS |
| `go vet ./...` | PASS |
| `go test -race -count=1 ./...` | PASS |
| `go test -count=25 ./...` | PASS，整套多进程和故障注入用例重复 25 轮 |
| 检查测试遗留 SHM 对象 | PASS，`/dev/shm` 无 poc1 残留对象 |

## 4. 关键技术发现与设计修正

### 4.1 fcntl 锁是进程关联锁

Linux 上 `F_SETLKW` 记录锁在进程退出时由内核释放。本次通过 kill 持锁进程后，另一个进程成功获得锁并执行恢复，验证了该行为。

### 4.2 同一进程内必须额外串行化

fcntl 记录锁不能代替同一进程内 goroutine 互斥。因此队列实现增加按 SHM 名称共享的进程内 Go mutex。

### 4.3 必须避免同一进程重复打开并随意关闭同一 SHM 的 FD

POSIX 记录锁与进程关联；关闭该进程持有的、指向同一文件的任一 FD，可能释放该进程在该文件上的所有记录锁。

因此 PoC 实现增加进程级 Handle Registry：
- 同一 SHM 名称的多个逻辑 Queue 句柄共享一个底层 FD；
- 共享一个 Go mutex；
- 通过引用计数决定何时真正关闭 FD；
- Close 先等待正在执行的临界区退出，再释放映射和引用。

多句柄关闭测试已通过。这是将 fcntl 方案用于生产前必须保留的实现约束。

### 4.4 共享内存对象不会随创建者进程退出自动消失

创建者进程被 kill 后，只要没有执行 `shm_unlink`，其他进程仍可 Attach 并读取原内容。因此 Queue Process 退出与 SHM 对象销毁必须分离；异常退出时不能自动 unlink。

### 4.5 崩溃恢复依赖显式槽位状态和提交顺序

PoC 使用 `WRITING → READY → tail commit` 的发布顺序，并在恢复时区分：
- WRITING：未提交半写入，清理；
- READY 且 sequence 对应 tail+1：消息已发布但 tail 未推进，补完提交；
- 已提交队列中的 LEASED：消费者在 pop commit 前死亡，恢复为 READY。

这只是 PoC 队列结构恢复，不是 Task Journal 的最终状态机。

## 5. 未覆盖范围

以下不属于 PoC 1 的通过结论：

1. **Lease/ACK 可靠消费协议**：当前 Read 是 destructive pop；正式 ACK/NACK/租约在 PoC 3 验证。
2. **Queue Process 订阅/通知服务**：在 PoC 2 验证。
3. **Task Journal 和本地执行路径的登记/恢复**：在 PoC 3 验证。已冻结的设计仍要求所有 Task 在本地 Pool 入队或跨进程投递前先登记 Journal。
4. **主机重启恢复**：不在需求范围。
5. **目标部署发行版与 Go 1.24.13**：本次环境只有 Go 1.23.2，需在可用目标环境补测后才能作为生产环境验收。

## 6. 后续复用扩展

PoC 3 开始前，在同一 queue library 中增加了版本 2 槽位布局和 Lease/Ack/Nack/RecoverExpiredLeases API，并新增固定大小 Region API 供 Task Journal 使用。PoC 3 的 ACK/租约和 Journal 测试覆盖了这些新增接口；PoC 1 原有 MPSC/SPSC 和故障恢复测试在扩展后重新执行并通过。

## 7. 验收结论

**PoC 1 在当前可用 Linux 环境通过，可以继续 PoC 2。**

实现资产：
- `poc/01-posix-shm-queue/`：可复用 Go queue library、POSIX SHM 队列实现和多进程测试；
- 本报告：验证环境、测试结果、关键发现和未覆盖范围。

PoC 2 的验证范围限定为 Queue Process 的 Unix Domain Socket Subscribe/Notify：阻塞等待而非忙轮询、通知丢失后重新检查队列、Queue Process 被 kill 并重启后客户端重连，以及重连时先检查已有 READY 消息。PoC 2 不得提前引入 Task Journal/ACK 语义；这些留给 PoC 3。
