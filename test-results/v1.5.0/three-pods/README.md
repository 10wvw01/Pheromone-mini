# V1.5.0 单业务进程验收

2026-12-23 在单台 Linux 服务器上运行。宿主机使用 Asia/Shanghai，容器日志使用 UTC。三个 Go 程序和 SO 由 `d6f209ca3a4226158b7a618858bac4f997845262` 的 Go 源码构建，配套清单和验收脚本为本次三 Pod 修订版。示例 Actor 和 TaskA 直接调用 Put，无 Submit 包装或自动重试。

**结论**　本次三 Pod 测试套件通过。故障、Resolve、队列、稳定性和离线核验均以 0 退出。见[执行状态](status.log)、[核验日志](verification.log)和[最终 Pod 状态](final-pods.txt)。

## 环境和拓扑

Ubuntu 24.04.4，Linux 6.8，amd64，2 vCPU，3.6 GiB 内存，Go 1.24.13，CGO，gcc 13.3，K3s v1.32.5+k3s1，containerd 2.0.5。命名空间 `pheromone-v150`，节点 `pm150`。K3s 由临时 systemd 单元 pm150-k3s 运行，未配置主机重启自动恢复。

|Pod|CPU 上限|内存上限|职责|
|---|---:|---:|---|
|pool|1000m|896 MiB|512 MiB memfd Arena，测试 TTL 为 30 秒|
|node|1000m|384 MiB|匹配、资源准入、调度、MessageBuilder 和投递|
|source|2000m|512 MiB|唯一业务进程，包含 Actor、Adapter、两个 Worker 和 32 个队列位置|

`make deploy` 先构建程序和 libvoicetask.so，后安装 SO 并部署。Node 和 Runtime 挂载同一只读 SO。编译产物和宿主机部署文件的 SHA-256 均为 `9749c8dfbda4ef6f80d407787c50469201e9bd18408f0558f731a532dbb1fa9f`。每轮检查三个 Pod 的节点、挂载、UDS、TCP 套接字、权限和 memfd。Task 和 Message 使用同一个 runtime/source.sock。多候选选择、评分和同分轮询由调度器 Go 测试覆盖。

## 测试方法和结果

- `go vet ./...`、依赖校验、Go 格式检查和 Python 编译通过。普通与 race 测试各通过 32/32 个顶层测试，覆盖 11 个测试包，未跳过。包含真实 UDS、共享内存、资源调度、插件加载和 Actor 测试。
- 每轮重启 source，先测冷启动 1 次，预热 50 次，再串行测 500 次。三轮合计完成冷启动 3/3、预热 150/150、热请求 1500/1500。逐条校验注册 ProcessID、调度和执行目标、Actor ACK、TaskID、MessageID 和输入输出引用。池端 3306 次 Put、4959 次 Get，性能批次无背压或通知错误，回收 3306 个对象后 used、objects、owners 均为零。
- 暂停 Node 触发 NOTIFY_ERROR 和 EVENT_BACKPRESSURE。恢复后验证有效引用仍可读取，重启 pool 后旧引用失效。Node 重启产生新 Epoch。业务进程被 SIGKILL 后重新注册并完成闭环。
- 真实 UDS 转发中丢弃首个 Message ACK，验证同一 MessageID 两次投递。延迟 Dispatch 并丢弃 Task ACK，Resolve 返回 RUNNING，同一任务只下发一次。
- 临时设置一个 Worker 和一个队列位置，暂停 pool 使 Get 阻塞。三个任务中两个接收并成功，第三个返回 QUEUE_FULL。旧 PID 两次回投均返回 PROCESS_OFFLINE。恢复默认参数后验证新请求成功。

## 稳定性与回收

24 批各 100 次闭环全部完成，2400 个任务均在唯一业务进程内执行，4800 次 Put 获得 ACK。127 秒内[采样 33 次](memory.csv)，node、pool、source 的 cgroup 内存峰值分别为 12.12、7.73、13.07 MiB。最后 used、objects 和 owners 都归零。pool 自故障重启后累计回收 4818 个对象，包含稳定性测试前的请求。累计 errors=1 包含故障阶段旧引用 GET 失败，稳定性批次未发生背压。观察窗口覆盖多个 30 秒 TTL 周期，未覆盖小时级运行或主机重启。

## 端到端时延

从 Actor 发起 Put 前到 OnMessage 完成，输入为 9 字节。原始单位为 ns，下表为 ms。按最近秩统计分位数，预热数据单独保存。各阶段存在嵌套，耗时不能直接相加。

|阶段|样本|均值|P50|P95|P99|最小|最大|
|---|---:|---:|---:|---:|---:|---:|---:|
|冷启动|3|11.964|11.687|12.935|12.935|11.271|12.935|
|热请求|1500|5.336|4.927|9.525|13.036|2.526|19.948|

冷加载 SO 平均 7.672 ms。热请求的调度、Dispatch 和执行平均分别为 0.068、1.067 和 2.967 ms。[分轮与阶段统计](latency.csv) 以 µs 表示。冷样本较少，未做 V1.4.1 同配额对比。

## 初次失败与复测范围

[早期记录](attempts.tar.gz) 与三 Pod 正式数据分开保存。

- `full-d6f209c` 是调整业务场景前的四 Pod 试跑。queue.py 遮蔽了 Python 标准库，faults 和 resolve 提前退出，离线核验失败。改名为 queue_full.py 后在三 Pod 场景重测。
- `three-800m` 是首次单进程试跑。预热完成 22 条后，调度器可用 CPU 只有 36m，低于 TaskA 声明的 500m，任务返回 NO_RESOURCE。将唯一 Runtime 从 800m、384 MiB 调整到 2000m、512 MiB，保持准入算法和业务调用不变，重新构建部署并复测。
- 额外尝试的 `go build ./...` 失败。Go 会把 plugin 包按普通可执行程序链接，该包没有 main 函数。单独构建程序和使用 `-buildmode=plugin` 构建 SO 均成功。仓库构建入口为 `make build`。

## 离线复核

[原始记录](raw.tar.gz) 包含测试环境、部署清单、构建摘要、运行脚本、Go 测试、各阶段 Pod 日志、故障注入记录、内存采样和执行状态。可在仓库根目录执行以下命令重新计算分位数并核对日志关联。

```bash
out=$(mktemp -d)
tar -xzf test-results/v1.5.0/three-pods/raw.tar.gz -C "$out"
RESULTS="$out" python3 tests/e2e/v150/verify.py
diff -u test-results/v1.5.0/three-pods/latency.csv "$out/performance/latency.csv"
```
