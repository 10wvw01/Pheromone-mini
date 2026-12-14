# 实验方法与复现

本次在 2026-12-13 的同一 Linux 主机按 [历史正式实验](../chain-real-linux-20261213/formal/environment.json) 运行。见 [主机信息](host.txt)、各组 environment.json、round-*/deployment.json、configs、run.json、resource-samples.csv.gz 和 sessions.ndjson.gz。每轮 raw-traces 含四进程原始日志与 Trace。保留原生时间戳、分析器输出和 Go 原始单位，报告与派生时延表统一为 µs。

|组|提交|模式|延后诊断|PerfTrace 时钟|
|---|---|---|---|---|
|G0|75f5850|LEGACY|否|syscall|
|G1|de7be04|LEGACY|否|syscall|
|G2|de7be04|LEGACY|是|syscall|
|G3|de7be04|MAIN|是|syscall|
|G4|de7be04|MAIN|是|libc，独立 CGO 构建|

全部开启批量打点和 Worker 日志延后，INFO、无屏障、shared Queue、direct-readable、futex、memfd/MAP_SHARED，容量 131072 条/进程。G0 使用基线自己的采集器。G1～G3 复用同一套二进制。顺序运行 G0 至 G4，逐轮独立部署，每轮 100 次预热、300 次正式。微基准和离线分析均在采集结束后执行。未额外加压、绑核或修改业务和调度。

P1/P2 各一名 Worker、256 MiB，CPU 400/800m，池容量 16/1。每任务申请 8 MiB 和 200/600/200/200m CPU。共享池 32 槽，每槽 64 B，8 个桶，RingCap 16。业务传单个 8 B 整数，从 10 起每次加 1 到 20000 的和。A、D 本地执行，B 因 P1 CPU 不足转至 P2，C 在 P2 通过资源检查但占位导致满池，转至 P1。采集器检查占位入队和消费、资源、队列结算及执行证据。导出 Worker 证据后才刷诊断日志，检查窗口内指定 INFO 未提前写出。复核脚本另校验各轮配置、准入快照、Worker 三条事件、ACK、队列槽、清理、主阶段及诊断确认记录。

## 统计定义

- 合并各组三轮正式样本，算术平均，最近秩分位数，保留最大值及所有慢样本。预热仅用于校验。条件唤醒只统计实际匹配的信号。主表缺失辅助时刻的区间标 N/A，长格式 CSV 仅收录可测区间。
- 整链 A.T01→D.T25，不含链后导出和控制器验收。依照 [notifyReady](../../shm/sdk.go#L144)，前序 T25 与后序 T02 同时，后序 T01→02 包含在前序输出中。[逐链明细](chains-us.csv.gz) 从 B 起以 T02 计入总和，避免重复。每条链逐项相加必须与总时延一致。分位数不能相加。
- 以 T05→21 比较调度，B/C 六段及十六步逐任务核对。达标使用未舍入时间严格小于 1000 µs，both 为同链 B、C 都通过，pooled 为两者合计通过次数除以 1800，chain 为整链通过次数。各轮分母相应为 300 或 600。
- A/D、B/C 对相同统计量取绝对差，除以 D 或 C 计算相对偏差，分母零记 N/A。降幅为（参考值−当前值）/参考值。G0→G1 反映默认实现整体变更，G1→G2 隔离诊断延后，G2→G3 比较 MAIN，G3→G4 比较时钟构建。Worker 延后始终开启，无法单独估算其收益。固定顺序、共享虚机和仅三次部署限制因果推断。
- [微基准](bench.sh) 以 Go overlay 加入测试函数，单次目标 100 ms，每项 30 次，按每次 Go 输出的每操作平均值汇总。Mark 包含取时钟，Save 用已取时间，SaveBatch 每次写五个主阶段。基线没有 MAIN，忽略该版本 overlay 中同名循环。时钟域测试与 strace 单独运行，不对正式链路或计时循环附加跟踪。

## 复现命令

在干净的 de7be04 工作树中保留本目录的脚本和 micro.go.txt，将输出写入空目录（可复制脚本到 test-results 下另一同级目录）。使用 Go 1.24.13、Python 3、gcc、strace 和可创建 cgroup v2 子树的 sudo 环境。在仓库根目录执行。

```bash
export BASE=/tmp/noisebase
git worktree add --detach "$BASE" 75f5850
R=test-results/noise-de7be04
bash "$R/run.sh"
bash "$R/bench.sh" > "$R/clock.log"
python3 "$R/clock-path.py" > "$R/clock-path.log"
bash "$R/analyze.sh"
```

已有归档只需最后一条。分析调用仓库原生分析器，并沿用 [历史分段定义](../chain-e2e-linux-20261212/scheduling-report.py) 及 [历史复核框架](../perf-log-fbe08d7/verify.py)。原生报告含 ns 等原始字段，跨组比较以本目录派生表为准。
