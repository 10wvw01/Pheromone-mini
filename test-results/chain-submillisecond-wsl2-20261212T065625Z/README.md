# A→D 无屏障链路实现验证

本轮沿用 WSL2、Intel Core i7-14700、Go 1.24.13、GOMAXPROCS=2。两业务进程各 0.4 核、256 MiB，各一个 Worker，池容量 16 和 1。完整链路使用原始 `A.T01→D.T25`。性能轮在会话内预置 B 来源 CPU 快照，并在 B 发布结果前占满其池的单个槽。A、D 仍本地执行，B 资源不足转发，C 池满转发。对照使用相同构件、INFO 和各轮 100 条预热。桥接定时锁组使用本次构件的定时锁开关，作为同构件对照。 [实施方案](../../docs/V0.7.0-chain-e2e-submillisecond-plan.md)

## 整链结果

时间单位为 ms。

| 模式 | 样本数 | 完整链路 P50 | P95 | P99 | 最大 | 超 1 ms | 四段 READY→领取 P50 / P99 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 共享桥接 + 定时锁 | 3000 | 3.174 | 4.718 | 5.582 | 12.930 | 3000 | 2.309 / 4.429 |
| 共享桥接 + 解锁唤醒 | 900 | 1.921 | 2.845 | 3.397 | 10.049 | 900 | 1.222 / 2.188 |
| 共享直连 + 定时锁 | 900 | 2.338 | 5.851 | 6.485 | 8.122 | 867 | 0.933 / 5.195 |
| 共享直连 + 解锁唤醒 | 3000 | 1.638 | 5.068 | 5.336 | 9.882 | 2915 | 0.811 / 4.629 |
| RPC | 3000 | 2.775 | 3.954 | 4.525 | 9.166 | 3000 | 1.502 / 2.574 |
| 调度让出前独立复测 | 1000 | 1.630 | 5.027 | 5.269 | 5.480 | 978 | 0.819 / 4.539 |
| 最终实现，直连通知后让出调度 | 1000 | 1.275 | 2.130 | 2.501 | 8.565 | 874 | 0.577 / 1.267 |

统计从逐链原始时间戳求分位数。四段等待按每条链相加后再统计。正式与详细轮分别运行。部分早期测试时间重叠，表内采用串行重跑的对应样本。最终 1,000 条由与合入代码行为相同的调度让出试验构件采集，合入后重新构建并完成详细轮和功能轮。验证记录标注二进制 SHA-256 和运行目录。 [汇总 CSV](comparison-us.csv) · [构件与有效性](runs.json)

## 路径归因

- 同构件桥接组用解锁唤醒后，整链 P99 从 5.582 ms 降到 3.397 ms。启用 lane 直连后，四段 READY→领取 P50 进一步降至 0.811 ms，整链 P50 为 1.638 ms，整链 P99 回到 5.336 ms。
- 让出调度前独立采集 200 条详细链。B 的 Output 有 189 条样本关联了直连提示与领取发起，提示入通道→发起 RECEIVE 的 P50/P99 为 38/3,954 µs。C 的 196 条可关联样本为 25/3,076 µs。B、C 这一间隔超过 1 ms 的样本分别有 43、29 条，这些样本后续领取没有 flock 冲突，业务进程采样窗口也没有 CPU throttling 增量。尾部移到了消费者发起领取之前，现有 trace 暂未区分 Go 运行时调度和主机调度。
- 让出调度试验只在成功投递可读提示后、重新进入 futex 等待前调用 `runtime.Gosched()`。200 条对照中，整链 P95 从 5.143 ms 降至 2.218 ms，最大值从 5.766 ms 增至 14.341 ms。随后 1,000 条独立试验复现了 P95 收益，P99 降为 2.501 ms，最大值为 8.565 ms。基于 P50、P95、P99 和超限比例的改善，已将让出调度并入直连路径。 [试验与逐链汇总](comparison-us.csv)
- 合入让出后的 200 条详细链，B、C 分别关联到 185、199 条 Output 提示→领取发起区间，P99 降至 480 / 53 µs，超过 1 ms 的样本分别为 1、1 条。 [合入后的详细诊断](final-diagnostic-latency.csv.gz)
- 最终正式轮逐条扣掉四段 READY→领取，剩余 P50/P99 为 0.690/1.404 ms。四段等待 P50 已降到 0.577 ms，距离 0.240 ms 分项预算仍有差距。 [最终逐链数据](final-chain-latency.csv) · [让出前逐链数据](before-yield-chain-latency.csv) · [让出前详细诊断](before-yield-diagnostic-latency.csv.gz)

## Output READY → 目标领取时序

时间以 Node 把 Output 槽位置为 READY（`T18`）为零点，取自合入调度让出后的详细轮第 43 条链。目标拿到投递并记录 `T19` 后，才执行资源准入、入池和后续结算。 [详细诊断](final-diagnostic-latency.csv.gz) · [Node 发布](../../internal/queue/transfer_linux.go#L285) · [目标消费循环](../../internal/engine/local_queue_linux.go#L291)

```mermaid
sequenceDiagram
    participant N as Node 转移 goroutine
    participant S as 共享 Output lane
    participant W as 目标进程 · 监听 goroutine
    participant C as 目标进程 · 消费 goroutine

    W->>S: FUTEX_WAIT，等待 lane 序号变化
    N->>S: 0 µs · 槽位置为 READY，记录 T18
    Note over N,S: 完成转移事务收尾，释放事务锁
    N->>S: +27 µs · FUTEX_WAKE
    S-->>W: 唤醒监听 goroutine
    W-->>C: +54 µs · 向本地 Go channel 投递可读提示
    rect rgb(255, 230, 213)
        Note over W,C: 等待约 3,720 µs<br/>提示已投递，消费循环尚未发起 RECEIVE
    end
    C->>S: +3,774 µs · 调用 RECEIVE
    Note over C,S: 取锁、选择 READY 槽位、建立租约
    S-->>C: +3,814 µs · 返回投递，记录 T19
    Note right of C: 随后执行目标准入和入池
```

这条样本在 `RECEIVE` 发起后约 40 µs 完成领取，其中 `flock` 获取约 1.4 µs。现有打点将主要停顿定位在本地提示投递与调用入口之间。要区分消费循环中的事件处理、Go goroutine 调度和 WSL2 线程调度，还需要在消费循环收到提示时补点，并关联运行时调度记录。 [监听与提示投递](../../internal/queue/chain_shared_linux.go#L206) · [事务锁](../../internal/queue/shared_transaction_linux.go#L81)

## 回归和验收

- `go test ./...` 通过。
- `go test -race ./internal/queue ./internal/node ./internal/ipc ./cmd/business-process` 通过。
- 合入调度让出后的共享直连功能轮保留真实 cgroup 压力和输出屏障，1 条预热与 5 条正式链全部通过。事务崩溃恢复、共享信号跨进程和丢失唤醒后复查均有 Go 测试覆盖。 [崩溃恢复测试](../../internal/queue/shared_transaction_linux_test.go) · [共享信号测试](../../internal/queue/shared_signal_linux_test.go)
- 合入让出版本 1,000 条正式轮的 `--require-sub-ms` 返回 退出码 1。功能、数据校验与结算通过，1 ms 硬性能目标未通过。
