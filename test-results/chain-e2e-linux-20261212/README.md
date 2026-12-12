# Linux A→D E2E 性能复测

同台服务器复测了最新代码 `169ae20` 的 `A→B→C→D`，并从 `a843791` 的历史原始 Trace 重算基准。最新有屏障组的整链 P50 和 P99 小幅下降，最大值上升。按链扣除测试控制器等待后，P50 从 4.675 ms 降到 2.251 ms，P99 从 7.594 ms 降到 3.585 ms。最新无屏障组的整链 P50 为 2.192 ms，300 条正式链均超过 1 ms。

B、C 的跨进程调度拆到 T05→T21 的 16 个相邻区间，并补充 Input 写入、Transfer 事务和 Output ACK。A、D 的进程内调度，以及 B、C 在目标进程中的入池、唤醒和执行，也按节点逐项对比。 [逐步调度报告](scheduling-breakdown.md) · [分轮与分位数 CSV](scheduling-comparison.csv)

## 结果

延迟单位为 ms。每行使用 300 条正式链。 [逐轮和汇总 CSV](comparison.csv)

| A.T01 → D.T25 | P50 | P95 | P99 | 最大 | 超过 1 ms |
| --- | ---: | ---: | ---: | ---: | ---: |
| `a843791` 历史基准，有屏障 | 342.259 | 354.282 | 364.097 | 364.756 | 300/300 |
| `169ae20` 最新，有屏障 | 340.982 | 352.539 | 363.002 | 415.631 | 300/300 |
| `169ae20` 最新，无屏障 | 2.192 | 2.977 | 4.156 | 4.711 | 300/300 |

| 有屏障场景分解 | 历史 P50 | 最新 P50 | 变化 | 历史 P99 | 最新 P99 | 变化 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 整链延迟 | 342.259 | 340.982 | −0.37% | 364.097 | 363.002 | −0.30% |
| 控制器等待 | 337.503 | 338.716 | +0.36% | 359.017 | 360.832 | +0.51% |
| 整链扣除控制器等待 | 4.675 | 2.251 | −51.84% | 7.594 | 3.585 | −52.79% |
| 四段 READY→领取合计 | 2.181 | 0.889 | −59.24% | 4.023 | 1.803 | −55.17% |

有屏障组的整链墙钟主要消耗在测试控制器等待上，最大值从 364.756 ms 增至 415.631 ms（+13.95%）。逐链扣除控制等待后，剩余时间仍来自有屏障运行时的 CPU 和调度状态。无屏障组的 P95 为 2.977 ms，P99 为 4.156 ms，最大值为 4.711 ms，整链亚毫秒目标未达成。 [最新有屏障原始汇总](latest-blocked/summary.json) · [最新无屏障原始汇总](latest-unblocked/summary.json)

两组最新测试均通过 150 条预热和 300 条正式链，数据、路由、队列结算和资源清理检查全部通过。三组共 900 条正式链通过同一个离线分析器校验，缺失、无效样本、Trace 丢点和时钟错误均为 0。每组保留逐链 CSV，新采集还包括原始 Trace、会话、CPU 采样和部署配置。 [历史逐链数据](baseline/) · [有屏障证据](latest-blocked/) · [无屏障证据](latest-unblocked/)

## 测试口径

历史基准采集于 2026-12-11，归档提交为 `a843791d4a8b77114e1cdcf877e64c0cb12dac1a`。服务器原件位于 `/tmp/pheromone-shm-evidence.5QGplh/formal`，环境文件和三轮完整证据与该提交的归档逐文件一致。原构件由 `ed2f0351e5d584c45fcb7d62dcf39f1d76952eb0` 构建，至归档提交的 Go 源码及模块文件相同，控制器提交为 `805fe49935b2d71e650ce2949346133f647f7cd4`。 [原始基准](../shm-pool-latency/README.md)

新数据采集于 2026-12-12，三个二进制均由干净的 `169ae207087389428146521a22e6428f4045c7f2` 构建。三组在同一台 Ubuntu 24.04.4 服务器的同一次启动中运行，使用 Linux 6.8.0-138-generic、AMD EPYC 9754、2 个可用逻辑 CPU、Go 1.24.13 和 `GOMAXPROCS=2`。两业务进程各限 400m CPU 和 256 MiB，各一个 Worker，池容量为 16 和 1。各组均以 PerfTrace 模式 `1` 串行执行三轮，每轮先预热 50 条，再测量 100 条。 [旧环境](../shm-pool-latency/environment.json) · [最新有屏障环境](latest-blocked/environment.json) · [最新无屏障环境](latest-unblocked/environment.json)

- **有屏障对比**沿用真实 CPU 负载和控制器屏障。历史基准为 RPC 队列、DEBUG 诊断日志。最新组为共享队列、可读直连、futex 锁等待和 INFO 日志。两组差值包含以上实现与配置的共同影响。
- **最新无屏障组**保持共享队列配置，用会话内的 CPU 快照触发 B 的资源拒绝，随后走实际转发与执行。B 发布输出前占满其池的单个槽，C 仍因真实池满转发，A 和 D 本地执行。历史归档无同配置的无屏障数据。
- **整链延迟**取 `CLOCK_MONOTONIC_RAW` 的 `A.T01 → D.T25`，从 A 的输入写入开始到 D 的输出提交。按正式样本合并后取最近秩分位数，预热样本保留在逐链 CSV 中。控制等待按每条链内的控制器等待区间并集计算，包含在整链延迟中。四段 READY→领取为 B 和 C 各自的 `T10→T11` 与 `T18→T19` 之和，逐条求和后再统计。

## 复现

从干净的 `169ae20` 检出，在本机 Linux 上使用可从当前进程迁入的空 cgroup v2 委派目录，设置 `CGROUP_DIR` 和新建的 `OUT`。本次由 sudo 运行控制器，将测试角色迁入专用 cgroup。构建由普通用户执行。

```bash
export GOMAXPROCS=2
build_dir=$(mktemp -d /tmp/pheromone-ad-build.XXXXXX)
bash scripts/v07.sh build "$build_dir"

for mode in latest-blocked latest-unblocked; do
  flags=()
  if [[ "$mode" == latest-unblocked ]]; then flags+=(--unblocked); fi
  sudo env "PATH=$PATH" GOMAXPROCS=2 "PHEROMONE_V07_BUILD=$build_dir" \
    bash scripts/v07.sh latency-chain \
    --delegated-path "$CGROUP_DIR" --results "$OUT/$mode" \
    --queue-backend shared --direct-readable --lock-wait futex \
    --rounds 3 --warmup 50 --samples 100 "${flags[@]}"
  sudo chown -R "$(id -u):$(id -g)" "$OUT/$mode"
  python3 -B scripts/v07-latency-analyze.py "$OUT/$mode"
done
```

重算历史基准时，把 `../shm-pool-latency/formal/round-*` 和 `../shm-pool-latency/environment.json` 放在同一临时目录，再对该目录运行同一个分析器。
