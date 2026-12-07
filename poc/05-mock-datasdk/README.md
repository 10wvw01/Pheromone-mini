# PoC 5 — Mock Data SDK 跨进程统一地址透传

测试建立四个真实 Linux OS 进程：Queue Process、Node Scheduler 测试编排、业务进程 1、业务进程 2。POSIX SHM 队列、UDS 通知、Journal/ACK 与四池 Mock 均复用前序 PoC。

- Mock Data SDK 写入 10 KiB 业务数据，返回不透明字符串地址；只有 Mock Data SDK 解释它。Scheduler 不解引用、不复制业务数据。
- 源业务进程四个独立 Pool 全忙；最小 Actor/SDK/Trigger 测试夹具生成 Task，先登记 Journal，再写 Task Input。
- 两个业务进程用独立 UDS 上报资源快照；四池空闲数是真实查询，CPU/Memory 为固定模拟值。
- Node 根据快照选择进程 2，并写 Task Output2、发送通知；目标 Watcher 二次准入后入池，读取共享数据并计算 SHA-256。
- 父测试断言四个不同 PID、地址完全一致、数据字节和哈希一致、Journal COMPLETED、三个共享队列为空。

仅为 Mock 环境的端到端概念验证：真实 Trigger/API 接线、真实 Resource Sampler、周期心跳、完整调度服务治理和第三方 API 仍非本次验收范围。字符串格式不代表真实 Data SDK 地址协议。Data SDK 生命周期由模拟 SDK/测试管理；不修改 main 或生产调度代码。

运行：本目录 go test -count=1 -v ./...；go test -race -count=1 ./...；go test -count=10 ./...。Linux + CGO/GCC；依赖前四个 PoC 模块。
