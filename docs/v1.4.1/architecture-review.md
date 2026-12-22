# 架构复核

L1 cmd/node-scheduler 创建默认 Ledger、Dispatcher、Scheduler 和 Consumer。L2 managementapi.ResourceReader 只读 Views、Tasks。HTTP ResourceReporter 仅注册、上报、状态合并和退出。L3 scheduler.ResourceManager 通过 Start、Mark、Reserve、Views、Update、Outcome、Sweep 工作。ResourceReader、ResourceReporter 和 ResourceManager 是消费方接口，默认实现没有暴露锁及内部容器。ProcessID 仍参与同分排序、寻址和代际校验。

L4 pkg/contract 与 pkg/taskapi 统一 snake_case。wireTask 保留 event_context，DispatchResponse 保留 RequestID、TaskID 和版本关联。Go 编码器输出规范字段。解码仍沿用 Go 对部分仅大小写不同名称的兼容行为，未知字段按原接收器约束处理。L5 配置与时钟不依赖业务模块。

轮询只在当前函数范围同步，账本锁不跨网络。不同函数共享有界许可。确认前不释放资源，独立状态上报可能先完成结算。Probe、共享 Policy、ScoringPolicy、Task Queue、业务 SO、Trigger Index、App 注册和 Mock 存储逻辑与基线保持一致。没有新增中间件或外部资源算法。证据见 acceptance/architecture.log 和 final-race.log。
