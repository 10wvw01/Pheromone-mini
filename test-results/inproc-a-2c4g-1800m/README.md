# 进程内 Task A，2 vCPU / 4 GiB，1800m

[正式统计表](formal-20261214-180617-db21a2f8/summary/report.md) · [端到端 CSV](formal-20261214-180617-db21a2f8/summary/comparison.csv) · [全部分段 CSV](formal-20261214-180617-db21a2f8/summary/summary.csv)

三轮均通过。每轮独立启动 Queue、Node 和一个 Business Process，重新初始化 memfd、Trigger、Task Pool、Worker 和 PerfTrace。每轮 50 次预热后串行测量 100 次。450 次全部通过准入，读取输入 10，输出 200010010，均为 8 字节小端整数。无重试、无重复、无无效样本。每次完成后检查输出、释放输入输出并验证旧引用失效。

|轮次|Queue PID|Node PID|Business PID|memfd inode|准入可用 CPU 核|可用内存 B|准入快照 ns|
|---|---:|---:|---:|---:|---:|---:|---:|
|1|1942249|1942255|1942262|707|1.801656|2903056384|465102112133565|
|2|1942286|1942292|1942299|708|1.900781|2919223296|465102596956748|
|3|1942317|1942323|1942331|709|1.900763|2923253760|465103272838937|

Linux 6.8，nproc 和在线 CPU 均为 2，亲和性 0–1，GOMAXPROCS=2。在线 32 × 128 MiB，DMI 报告 4 GB，内核 MemTotal 为 3747728 KiB。cgroup v2 外部管理，叶节点没有 cpu.max，父级为 max 100000，内存无额外上限。1800m 是准入要求，沿用 8 MiB 内存声明。每轮等待连续 3 份达标的探针更新。每轮 150 次执行均处于同一缓存有效期，所以每轮只有一个不同的准入快照。结果反映短时串行执行，不能推断长期负载下的准入率。

## 构建与复现

从仓库根目录执行。此 VM 的 Go 1.24.13 在 PATH 之外，其他环境可直接使用匹配的 Go。每次创建新目录。独立功能验证 smoke-20261214-180603-2d8943af 通过，3 个样本未纳入正式统计。无缓存工程测试通过。

```bash
export PATH=/tmp/pheromone-go12413/golang.org/toolchain@v0.0.1-go1.24.13.linux-amd64/bin:$PATH
python3 scripts/inproc-a-2c4g.py --smoke
python3 scripts/inproc-a-2c4g.py
GOMAXPROCS=2 go test -count=1 ./...
```

实验在 feature/v07-shm-pool-datasdk 分支直接编译，HEAD 为 75f585086979df865b9ff794c53c7131b0330b5e。cmd/business-process/main.go 新增 --inproc-a 参数，cmd/business-process/inproc_a_linux.go 负责串行执行及校验。scripts/inproc-a-2c4g.py 负责构建、部署、校验、统计和归档。脚本检查调度核心及 chain_linux.go 相对基线无差异，并从 testsupport/chain/app.json 只保留 A 和 trigger_a，仅将 CPU 改成 1.8，逐字段核对 testsupport/inproc-a/app.json。

运行时只向 engine.New 提供本地 Pool 和 Probe，未注入 NodeConfig，因而没有可转发的 localScheduler。Router 正常准入，失败会返回错误并停止该轮。Queue 和 Node 使用隔离的 socket、锁和控制 SHM，仅作外围服务。每轮 deployment.json 记录真实 PID、退出码和 memfd，run.json 记录二进制摘要与校验。environment.json 的 git 指工作区 HEAD。

## 时间线核查

每轮 perftrace.jsonl 的 meta 对应 Business PID，5250 条事件，丢失和时钟错误均为 0。按 process_id、session_id、input_ref 选取输入事件，T05 起关联唯一 task_id，T25 使用 output_ref。a_result 仍会触发输出对象自己的 T01～T03，保留在原始记录中。以 CLOCK_MONOTONIC_RAW 纳秒时间戳计算差值，除以 1000000 得 ms。task-a-latency.csv 和 sessions.ndjson 含预热及正式明细，统计只用 phase=formal 且 valid=True 的行。resource-samples.csv 的 preflight 行对应探针更新，任务行由 T06 的 value 和 number 交叉核对缓存采样时间和 CPU。

|事件|基线源码与边界|
|---|---|
|T01、T02、T25|shm/sdk.go 的 Put 起点、notifyReady 提交时间、带生产任务的输出提交时间|
|T03|api/api.go 的 EventTriggerNotify 入口|
|T04、T05|internal/engine/engine.go 的 dispatch 匹配、TaskInvocation 构造完成|
|T06|internal/engine/router.go 的源端 Evaluate 返回后|
|T07～T10|Router 转发、local_linux.go 挂起、Queue 输入写请求和输入槽发布|
|T11～T14|internal/node/watcher_linux.go 收取、候选计算起止、选定目标|
|T15～T18|internal/queue 的 TRANSFER 请求、服务端处理入口、转移与目标槽发布|
|T19、T20|local_queue_linux.go 目标接收、router.go 目标准入|
|T21、T22|cmd/business-process/chain_linux.go 的 append 后和 Worker 移除任务后|
|T23、T24|同文件 execute 内 input + chainSum(chainSumLimit) 前后，chainSumLimit 为 20000|

三轮均无 T07～T20。T03 到 T21 与其他阶段重叠，不能再加到端到端。最近秩 P99 每轮取第 99 项，合并取第 297 项。每轮只有 100 个正式样本，P99 对少量慢样本敏感。
