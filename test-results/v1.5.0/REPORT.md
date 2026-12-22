# V1.5.0 四 Pod 历史验收报告

当前单业务进程部署的结果见[ACK 修复后复测报告](ack-handoff/README.md)，此前的[三 Pod 复测报告](three-pods/README.md)保留供对照。

2026-12-23，Asia/Shanghai。容器日志为 UTC。测试对象为 `0fec667a7fd065834393885b9619e83de899aad2` 的三个可执行程序及同批 Go 插件。后续提交补充测试、脚本、文档和证据。原始环境、制品 SHA256 见 [environment.txt](environment.txt)。

**结论**　按 08 设计执行的 Go、真实 UDS 集成、单节点四 Pod 功能、故障恢复和性能采样均通过。正式热样本 1,500/1,500，冷样本 3/3，预热 150/150。单独的多周期测试完成 2,400/2,400。首轮开发试验因背压中止，保留在独立目录，未并入正式统计。性能数据用于建立基线，设计未冻结绝对时延阈值。

## 实测拓扑与证据

Ubuntu 24.04.4，Linux 6.8，amd64，2 vCPU，3.6 GiB，Go 1.24.13、gcc 13.3、CGO，K3s v1.32.5+k3s1、containerd 2.0.5。独立命名空间 pheromone-v150。四个 Deployment 各一副本，全部绑定 pm150。此次 K3s 由临时 systemd 单元 pm150-k3s 运行，使用本地导入的 BusyBox sleep 沙箱镜像，未配置主机重启自动恢复。应用代码、镜像、宿主机配置和 Kubernetes 清单可重复部署。

|角色|CPU limit|内存 limit|证据|
|---|---:|---:|---|
|pool|1000m|896 MiB|512 MiB memfd 映射、30 秒测试保留期、1 秒扫描|
|node|1000m|384 MiB|单订阅、直接遍历、任务和消息暂存各 128、4 路下发|
|source|800m|384 MiB|初始 Actor、回调、自身也可执行任务|
|worker|1500m|512 MiB|常规高分目标、真实 TaskA SO|

[部署日志](deployment.log) · [最终 Pod 列表](final-pods.txt) · [第 1 轮环境](performance/1/environment/) · [故障后环境](faults/after/)。每轮保存 Pod 规格、UID、实际只读挂载及摘要、/proc/1/fd、Unix Socket、TCP/TCP6 表和 pool 的 /proc/1/maps。UID/GID 15000，Socket 0660。app.json 只在 pool/node，SO 只在 node/source/worker。同类挂载的文件 SHA 一致。进程网络表采样未发现 TCP 连接，代码依赖检查未引入 HTTP、MinIO 或 Mock。实测映射为 rw-s /memfd:pheromone-arena，未发现业务对象文件。此检查覆盖应用持久化路径和采样时文件描述符，未追踪内核换页。

## 执行方法与结果

`go vet ./...` 成功。普通及 race 各执行 11 个含测试包、32 个顶层测试，包含子测试共 56 个 PASS 记录，失败与跳过均为 0。未将无测试文件的包计为通过用例。[普通日志](go-test.log) · [race 日志](go-race.log) · [基线日志](v141.log) · [迁移表](../../docs/v1.5.0/implementation.md)。

|08 章节和编号|覆盖方式与证据|
|---|---|
|FUNC-01～10|TestFrozenABI、TestConfig、TestSubscriptionAndSDK。校验配置、导出名、类型、空引用、未知对象、跨 App 和不可达 Socket|
|DP-01～14|TestAllocatorOwners、TestConcurrentLifecycle、TestSlidingRetentionAndLease、TestSubscriptionAndSDK、TestConcurrentPutGet。验证对齐与合并、容量、Owner 幂等和超时、滑动 TTL、复制读取、Header 与索引计量。另见 [重启与通知](faults.log)|
|NS-01～13|TestStaging、TestMissingSO、TestSubscriptionAndSDK 及正式 E2E。重复 trigger 不重复创建工作项，多函数分别持有引用，未命中计数，暂存满拒绝，第二次 Retain 已提交但响应丢失时回滚两份 Owner。Builder 永久错误与超时均不重投|
|§5.4 资源回归|基线与本版执行同组策略、准入、评分、轮询、账本和乱序合并测试。resource/policy.go、scheduler/scoring/score.go、taskstate/state.go、taskqueue/queue.go、resourceprobe/probe.go 与基线相同。部署实测常规评分 1.4 与 2.8。[同分交替](faults.log)、[CPU 过滤](faults/filtered/node.log)、[离线执行](faults/offline-source.log)|
|RT-01～11|TestRealPluginDispatchAndResolve 动态编译真实 SO，UDS 下发、丢弃 ACK、查询、重复及冲突、队列满、SHA 错误、错误 ELF、符号、ABI、error、panic、成功。TestActiveDrain 覆盖在途终结和注销。Pod 另见 [队列记录](queue.log)|
|MSG-01～09|TestActor、TestStaging、[真实 ACK 丢失](faults/lost_ack/)、[失效 PID](queue/offline.log)。同一 MessageID 收到两次 ACK，仅一次 OnMessage 计算校验；Gob 恢复 *ResultNotify，类型未注册和 panic 失败|
|§6 IPC|TestFraming、TestRPC、TestSubscriptionAndSDK、跨 Pod 故障脚本。拆帧、连续帧、长度限制、未知版本、请求错配、并发和超时，UDS 路径及权限，丢失和错误 ACK，订阅重建、背压和重启|
|§7 基本闭环|每次以 Actor.Put 开始，校验 TaskA Get、计算输出、Builder Get、Gob 指针类型、来源 PID、Actor Get 和返回结果。按唯一引用、TaskID、MessageID 关联四端日志，[离线核验](verification.log)|
|FAIL-01～07|实际缺失 Socket、暂停 Node、丢失 ACK、重启各角色、SIGKILL Worker。[故障](faults.log)与 [进程退出](resolve.log)记录了新旧 Epoch、身份、有效未通知引用和旧引用 OBJECT_EXPIRED|
|FAIL-08～10|[真实 Dispatch 超时](resolve/unknown/node.log)约 100.8 ms，只下发一次，原目标 Resolve 得到 RUNNING，最终 SUCCEEDED。暂停时的第二次写入返回零引用与 EVENT_BACKPRESSURE。小容量真实 Arena 验证 POOL_FULL|
|FAIL-11～14|以不匹配的预期 SHA 和真实 SO 验证替换检测，未在线热替换。未注册 Gob、Get/Reaper 并发、Drain 见 Go 日志。正常滚动退出见 [Node 记录](faults/node-before.log)|
|§9 并发与内存|普通和 race 测试、[134 秒内存采样](memory.csv)、[完整稳定性日志](soak/)、[正式测试回收](performance/reclamation.log)|
|§10～11 性能与无业务落盘|见下表、各轮 environment、重启后引用拒绝和 [最终内存统计](final-pool.log)|

功能用例按断言组覆盖，多个编号共用同一条业务链路。上表不将重复覆盖的编号相加计算通过率。故障注入使用真实进程、暂停、重启和转发原始 UDS 字节，未模拟应用服务。单元测试中的固定资源快照只用于确定性准入和回归。

## 时延与资源

每轮重启 worker。先单采第一个任务的冷加载，再预热 50 次，正式串行 500 次。三轮使用同一配置和 9 字节业务输入。冷加载指 Runtime 首次校验并打开 SO，Node 在启动时预加载 Builder。E2E 从来源 Actor 发起 Put 前至 OnMessage 返回后采时。分位数采用升序最近秩，合并原始样本计算。各阶段存在嵌套或并行，不能直接求和。Put/Get 汇总不同调用点，Worker 执行包含加载和 SDK。原始单位 ns，下表为 **µs**。

|热阶段|N|均值|P50|P95|P99|最小|最大|
|---|---:|---:|---:|---:|---:|---:|---:|
|build|3000|0.651|0.250|0.421|0.669|0.070|696.779|
|dispatch|1500|1081.974|849.094|2446.999|4009.218|325.578|7124.529|
|e2e|1500|5768.595|5255.233|10826.280|15187.052|2591.334|19388.700|
|execution|1500|3141.168|2751.587|6356.569|9596.265|1317.665|15332.427|
|get|4500|555.598|409.368|1452.571|2482.376|131.578|6982.294|
|load|1500|2.139|1.699|2.329|9.857|0.780|206.448|
|notify|3000|1064.368|836.303|2577.135|4169.772|261.833|10249.538|
|put|3000|1850.163|1545.621|3894.251|6550.048|576.661|13336.981|
|schedule|1500|94.441|44.617|277.715|584.396|22.238|1761.100|
|stage_actor|1500|859.061|665.582|1896.525|3364.285|345.605|8221.187|
|stage_task|1500|368.596|259.513|952.111|1665.810|108.697|5941.730|
|store|3000|12.160|6.040|25.917|150.175|2.839|936.495|

三轮热均值 5.413、5.545、6.348 ms。冷 E2E 三次分别为 12.777、12.897、17.179 ms，均值 14.284 ms，冷加载均值 9.257 ms。冷样本少，分位数仅供定位。分轮、汇总、冷热全量见 [latency.csv](performance/latency.csv)，原始数据按 [1](performance/1/)、[2](performance/2/)、[3](performance/3/) 和 cold、warmup、hot 分目录保存。正式批次含冷与预热共 3,306 Put、4,959 Get，通知失败 0，背压 0，最终回收 3,306 个对象，Owner 和已用字节归零。

稳定性测试另以 24 × 100 次运行，覆盖多个 TTL 窗口并留出回收时间。33 次 cgroup 采样中 node/pool/worker/source 峰值分别为 12.86、7.81、11.51、8.05 MiB。Node 和 Runtime 保留有界任务历史及消息去重记录，测试结束时内存仍高于初值。Arena 归零，未观察到 Owner 遗留。134 秒观察不覆盖默认 10 分钟历史过期周期，无法推断小时级稳定性。2,399 个任务在 worker 执行，1 个任务因 worker 仅余 305m CPU，由 source 执行。逐项核对目标与执行日志后均一致。稳定性期间 3 次明确的写前背压均经有限退避恢复。

## 失败、修复与限制

- [首次压测](attempt-backpressure/)的 hot1 仅完成 1 个会话就因写前背压中止。Actor 回调可以早于数据池处理完前一个通知。修复后单槽在释放 Event Owner 后立即腾出，示例只对零引用且明确 EVENT_BACKPRESSURE 的写入有限重试，未知结果不重投。
- [队列试验](queue.log)使用单 Worker、队列容量 1，直接通过 UDS 注入使用真实先前输入的三个 Task。阻塞 Get 后前两项接收，第三项 QUEUE_FULL。恢复后前两项成功，来源进程已经重启，两个回投均为 PROCESS_OFFLINE。随后恢复 2 Worker 和 32 队列，重新完成正常闭环。
- [正式采集](performance/run.log)和 [稳定性采集](soak.stderr)各记录一次 kubectl WebSocket 流告警。采集命令返回成功，日志关联与样本数已离线复核。该告警来自 kubectl 管理通道。
- 未执行可选的 V1.4.1 同机同配额性能复测，不给出版本加速比。资源回归使用相同输入和基线算法。无跨节点、崩溃后业务恢复或 exactly-once 保证。

复核入口见 [README](../../README.md)。在历史版本 `d6f209c` 的工程根目录运行 `python3 tests/e2e/v150/verify.py`，无需访问集群即可重算分位数、核对样本和执行目标。
