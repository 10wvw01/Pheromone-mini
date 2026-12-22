# V1.5.0 代码整理后 E2E 复测

2026-12-23，Asia/Shanghai。Pod 日志使用 UTC。运行版本为 `9f1b6fea7e8cc347eb23d1bb8f665a66781e1f95`。本次重新编译、部署了三个程序和业务插件。

**结论**　本次 Go 普通和 race 测试、真实三 Pod E2E、故障恢复、队列、稳定性和离线核验全部通过。见[脚本退出状态](status.log)、[离线核验](verification.log)和[最终 Pod 状态](final-pods.txt)。

## 复现与修复

[修复前的原始数据](before-cleanup-fix.tar.gz)记录了同一单业务进程场景的三次失败。第一次在第二轮热请求完成 389 条后，Actor 收到 EVENT_BACKPRESSURE。第二次首轮完成 368 条后，TaskA 执行失败，数据池背压计数增加，Actor 等待结果超时。重新部署后，第三轮热请求完成 307 条时再次出现 EVENT_BACKPRESSURE。三次均未纳入修复后统计。

Node 写出 EVENT_ACK 后即可调度。先前数据池只检查 busy 标志，完整 ACK 已进入 UDS 接收缓冲区时，处理 ACK 的协程可能还没有释放单槽。新的 Put 因此被拒绝。

现在数据池通过 Linux MSG_PEEK 和 TIOCINQ 检查完整帧是否到达，订阅读取前在同一把锁下标记正在处理 ACK。若完整帧已到达或正在处理，竞争的 Put 等待当前事件完成清理后再尝试预留槽位。槽位仍占用且 ACK 不完整时直接返回背压。只有订阅读取方消费帧，仍需校验类型、应用和 ObjRef。没有增加事件槽位、业务重试、固定延时或新的 IPC 消息。

新增 TestSubscriptionAndSDK/ACKHandoff 使用真实 UDS 和 memfd。连续 256 次写入，在发送上一个 ACK 后立即发起下一次 Put，不等待上一条 Put 响应。故意少发一个字节时，额外 Put 必须返回 EVENT_BACKPRESSURE、零引用且 Arena 用量不变。将同一测试复制到 `69aae39` 后，第 4 个事件等待超时，出现两次背压，其中一次为预期的半帧拒绝。修复后带 race 连续 10 轮通过。对照日志分别为原始包内的 before.log 和 after.log。

## 环境与方法

Ubuntu 24.04.4，Linux 6.8，2 vCPU，3.6 GiB，Go 1.24.13，CGO，gcc 13.3，K3s v1.32.5+k3s1。命名空间 pheromone-v150，节点 pm150。pool 使用 512 MiB memfd Arena，测试 TTL 为 30 秒。node 和唯一业务 Pod source 只读挂载同一个 libvoicetask.so。构建与宿主机部署文件的 SHA-256 均为 `70116d2e26e836c046f732cd8774ebd531f8f212645b35a0ae86548918c97bd0`。

- go vet 通过。普通和 race 测试均通过 32/32 个顶层用例，覆盖 11 个测试包。ACK 回归为已有用例下新增的子测试。
- 每轮重启 source，再依次执行 1 次冷启动、50 次预热、500 次正式串行请求。三轮合计冷启动 3/3、预热 150/150、热请求 1500/1500。性能批次累计 3306 次 Put、4959 次 Get，零背压、零通知错误。3306 个对象全部回收，used、objects、owners 归零。
- 逐条核对来源、目标与 Actor ACK 的 ProcessID，以及每个 TaskID、MessageID 和输入输出引用。Actor 在 business-runtime 中创建，Worker 从 SO 加载 TaskA，Node 从同一 SO 加载 NewResultNotify。事件通知、任务下发、消息回投和数据访问均经过真实 UDS。

## 性能

从 Actor 发起 Put 前到 OnMessage 完成，输入 9 字节。预热样本单独保存。各阶段可重叠。下表单位为 ms，分位数使用合并原始样本的最近秩。

|阶段|样本|均值|P50|P95|P99|最小|最大|
|---|---:|---:|---:|---:|---:|---:|---:|
|冷启动|3|11.825|12.185|12.485|12.485|10.806|12.485|
|热请求|1500|5.166|4.798|9.226|11.883|2.543|18.328|

SO 首次加载平均 7.657 ms。热请求调度、Dispatch 和执行分别平均 0.070、1.022、2.877 ms。[全部阶段和分轮统计](latency.csv) 使用 µs。冷样本只有三个，未设绝对时延门槛。

## 故障与恢复

- 暂停 Node 时，首笔 Put 获得有效引用和 NotifyError，下一笔收到 EVENT_BACKPRESSURE 和零引用。恢复后闭环成功，重启 pool 后旧引用返回 OBJECT_EXPIRED。
- 重启 Node 产生新 Epoch，Runtime 获得新 ProcessID。真实 UDS 转发中丢弃一次 Message ACK，两次投递使用同一个 MessageID。
- 延迟 Dispatch 并丢弃首个 Task ACK，Node 只下发一次，Resolve 返回 RUNNING。终止唯一业务进程并等候重新注册后，下一次请求成功。
- 设置一个 Worker 和一个队列位置。暂停 pool 阻塞 Get，连续下发三个任务，前两个成功，第三个返回 QUEUE_FULL。旧 PID 的两次回投均返回 PROCESS_OFFLINE。恢复两个 Worker 和 32 个队列位置后，正常请求成功。

## 稳定性与限制

24 批各 100 次，2400/2400 个会话完成。逐条匹配调度、加载、执行、终态、消息投递、Actor ACK 和会话序号。4800 次事件 ACK 全部成功。pool 自故障重启以来共回收 4818 个对象，包含故障阶段和恢复检查。最终 used、objects、owners 均为零，累计 errors=1 对应故障测试的旧引用读取，pressure 和 notify_errors 均为零。

[内存采样](memory.csv)覆盖 127 秒，33 次采样中 node、pool、source 的 cgroup 内存峰值分别为 11.38、7.75、13.28 MiB。kubectl 管理通道出现一次 WebSocket 告警，记录在 soak.stderr。命令成功退出，采样字段和预期业务记录均完整。测试覆盖多个 30 秒 TTL 周期，未验证小时级运行。K3s 使用临时 systemd 单元，未验证主机重启恢复。

## 归档复核

[原始日志与运行脚本](raw.tar.gz)包含环境、制品摘要、Go 测试、修复前后对照、三轮分阶段 Pod 日志、故障记录和内存采样。以下命令在仓库根目录执行，无需连接集群。

```bash
out=$(mktemp -d)
tar -xzf test-results/v1.5.0/ack-handoff/raw.tar.gz -C "$out"
RESULTS="$out" python3 tests/e2e/v150/verify.py
diff -u test-results/v1.5.0/ack-handoff/latency.csv "$out/performance/latency.csv"
```

[上一次单业务进程报告](../three-pods/README.md)和[四 Pod 历史报告](../REPORT.md)保留供追溯。
