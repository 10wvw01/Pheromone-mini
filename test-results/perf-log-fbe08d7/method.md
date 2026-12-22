# 采样与复核

沿用 [12 月 13 日真实准入测试](../chain-real-linux-20261213/) 的正式口径。代码版本 fbe08d72bb6c57d18db464a4c70d50829ac65a53，Linux 6.8.0-138-generic，AMD EPYC 9754，2 个逻辑 CPU，Go 1.24.13。上次 Go 默认并行度为 2，本次显式设置 GOMAXPROCS=2。共用一次构建的三个程序，校验值见各组 environment.json。

|组别|附加参数|Worker 日志|PerfTrace|
|---|---|---|---|
|G1|无|同步|逐条|
|G2|加 `--defer-worker-logs`|链后输出|逐条|
|G3|加 `--batch-trace`|同步|批量|
|G4|两项都加|链后输出|批量|

普通用户第一次启动 G1 时三次部署都在 business-1 注册阶段超时，未进入预热，未产生性能样本。保留 [启动记录](preflight/G1.log) 及对应目录，手动删除遗留空 cgroup 后统一使用 sudo 启动四组。G1 至 G4 顺序运行，各三轮独立部署。每轮顺序执行 100 次预热及 300 次正式采样。INFO、无屏障、shared 直连、futex、memfd、Trace 模式 1，容量 131072。无 detail 混入、无加压、无快照注入。未更改业务、调度、打点位置或配额。

P1/P2 各 256 MiB、1 Worker，配额 400m/800m，池容量 16/1。每任务申请 8 MiB，A/B/C/D 申请 200/600/200/200m。从 10 开始每次累加 1 至 20000。A 在 P1，B 因来源 CPU 不足转至 P2，C 在 P2 通过资源检查后遇到占位任务导致池满，转回 P1，D 在 P1。使用原脚本检查占位任务、队列、数据回收、执行路径、计算与退出清理。

## 计时与统计

以 CLOCK_MONOTONIC_RAW 逐条相减。正式样本合并后计算算术平均、最小、最近秩 P50/P95/P99 和最大值。原始 Trace、原生分析器输出及 Go 原始日志保留 ns，[对照表](tables.md)、[全量分段](latency-us.csv)、[节点差值](gap-us.csv)、[微基准](bench-us.csv) 统一为 µs。条件唤醒区间仅在对应事件存在时有定义，样本量见 N。无慢样本剔除。相邻任务输出提交和下一任务输入提交共用时间点，分位数不能相加。A/D 本地入池，B/C 经跨进程调度，T05→T21 路径不同。仅 B/C 逐次严格小于 1000 µs 参与验收，[达标表](pass.csv) 包含同链两次均通过的比例及两函数合并比例。

主区间按 [分析器 LEVEL](https://github.com/10wvw01/Pheromone-mini/blob/989f3a0d7ce76bcd1e310b78c905e641c7a1dac5/scripts/v07-latency-analyze.py) 定义。data_write、ready_notice、trigger_match、task_build 分别为 T01→02、02→03、03→04、04→05。资源检查为 T05→06。dispatch_enqueue 为 T05→21。worker_wait、data_read、function、output_with_control 分别为 T21→22、22→23、23→24、24→25。schedule、before_run、task_e2e 自 T03 至 T21、22、24。from_data_write、through_output 自 T01 至 T24、25。细分沿用 [调度脚本](https://github.com/10wvw01/Pheromone-mini/blob/989f3a0d7ce76bcd1e310b78c905e641c7a1dac5/test-results/chain-e2e-linux-20261212/scheduling-report.py)。A 差值为相同统计量相减，BCD 参考值取三个函数统计量的算术平均。

## 复核命令

在仓库根目录执行。采集时用 go build -o "$B/" ./cmd/... 构建，B 为独立构建目录。每组使用下列公共参数，另按表追加开关，C 为独立启用 cpu 和 memory 的空 cgroup v2 子树，输出到新目录。

```bash
sudo env PATH="$PATH" GOMAXPROCS=2 python3 -B scripts/v07-latency-chain.py "$B" --delegated-path "$C" --results "$OUT" --unblocked --direct-readable --lock-wait futex --samples 300
# 独立微基准
R=test-results/perf-log-fbe08d7
GOMAXPROCS=2 go test ./internal/perftrace -bench . -count 30 -benchtime 100ms > "$R/bench.log"
bash "$R/mark.sh"
```

已有归档仅需离线运行以下步骤。verify.py 沿用上次准入核验，另按 TaskID 检查 started、calculated、finished 顺序及延后标记，核对 B/C 六段和 16 步之和，逐条输出 [准入证据](admission.csv.gz)。

```bash
set -e
R=test-results/perf-log-fbe08d7
for g in G1 G2 G3 G4; do python3 -B scripts/v07-latency-analyze.py "$R/$g"; done
python3 -B "$R/verify.py"
python3 -B "$R/report.py"
```
