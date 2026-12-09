# E2E-CHAIN-01 原始证据

[专项验收报告](../../docs/V0.7.0-chain-e2e-acceptance.md)包含环境、逐轮结论、复现命令和回归结果。

- [environment.json](environment.json)记录被测代码提交、Go、Linux、CPU、内存和父级 cgroup。
- [summary.csv](summary.csv)与 [summary.json](summary.json)记录正式十轮和累计计数。每轮分别创建实际运行目录、SessionID、cgroup、Socket 和 SHM。
- 每轮保留实际 App 与部署配置、四个进程的原始输出、共享 Mock Data SDK 中五个 Token 对应的数据、带 `CLOCK_MONOTONIC_RAW` 时间戳的 `cpu-samples.csv` 以及 `result.json`。后者记录 PID 和启动时钟、注册和订阅、每个任务的准入与流转、队列结算及退出检查。
- [attempts/01-delegation](attempts/01-delegation/round-01/result.json)保留开发期间失败的环境准备试跑。Node 在业务进程启动前退出。正式十轮使用修复后的控制器。
- [regression/status.tsv](regression/status.tsv)对应基础、Fuzz 和原有 V0.7 回归命令的日志及退出状态。
