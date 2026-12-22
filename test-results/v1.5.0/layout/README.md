# 目录调整回归

构建提交 `cdc1a08c3963a549b50f6db72effef84c56a204c`。测试及 SO 夹具已迁入 tests/，简易实现集中在 mock/datapool、mock/ipc、mock/datasdk。业务方继续导入 pkg/taskapi。

- go vet 通过。普通与 race 各通过 11 个测试包、32 个顶层测试。
- 重新构建 SO 和三个进程，在 pm150 部署 4 个 Pod。每轮重启 worker，冷启动 1 次、预热 50 次、正式 500 次，共三轮。逐轮核对了 TaskID、MessageID、输入输出引用与来源和目标 PID。
- 1,500 个正式样本全部通过，端到端均值 5.886 ms，P95 10.883 ms，P99 14.668 ms。2 次写前背压经业务示例有限退避恢复，通知失败 0。
- [原始证据](raw.tar.gz)包含部署、测试和四端采样日志。分位数见 [latency.csv](latency.csv)。本次离线复核了上一版完整归档，未重复执行故障注入和长时间稳定性测试。
