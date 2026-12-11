# 正式测量前的记录

- 第一次准备原版对照时使用了没有 Git 元数据的源码归档。预检在读取实验版本时退出，错误为 `fatal: not a git repository` 与 `git rev-parse HEAD` 退出 128。该命令尚未启动四进程或尝试任何业务链。用基线的独立 Git 工作副本重跑，完成 30 条原版本预检单链。 [原版预检证据](../instrumentation-overhead/baseline-precheck.tar.gz)
- 实机冒烟启动一套四进程，在详细模式连续运行 3 条预热与 10 条测量链，全部通过功能及阶段校验。其早期导出中的目标通知 Watcher 点名称带有重复前缀，正式诊断前已更正。冒烟原始记录与正式数据独立保存。 [冒烟环境](smoke/environment.json) [冒烟有效性](smoke/summary.json)
