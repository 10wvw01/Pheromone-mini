# 架构复核

- ARC-01～06。保留单模块、四入口、扁平 node/runtime/mock。pkg/contract 的 wireTask 处理嵌套 event_context，pkg/taskapi 只引用 context。Source、Publisher、Ledger、TaskDispatcher、ScoringPolicy 和 Loader 在使用侧定义。scripts/check-architecture.sh 检查实际 Go 导入、旧字段及触发归属。
- ARC-07～10。调度通过 Ledger.Views、Reserve、Update 操作账本。原子快照仅由注册管理发布。单 Pod 与多候选均经过 Scheduler.Schedule。TestTieAndExit、TestScoringReplacement 使用可控资源和 Fake Dispatcher，TestProbeAndQueue 注入假探针及节点接口。队列仍是具体 Go channel 类型，换实现需适配 Offer/Take 和初始化。未执行多 Pod 扩展。
- ARC-11～12。管理 API 与内部通信独立。Bus.Subscribe 经订阅握手返回有界通道，Consumer.Run 持有唯一重连循环，关闭或取消后撤销就绪。TestReconnect、TestBackpressure、TestLostHTTPAck 分别覆盖替代事件源、容量和丢失确认。HTTP 成功不直接承诺资源。
- ARC-13～16。两个入口注入 resource.Standard，Ledger 与 Runtime 各自持有状态。TestEpochPolicyHistory 注入替代策略。评分器仅依赖公共协议，非法得分和候选由 Schedule 拒绝。资源、评分、调度、队列、Runtime 与加载器业务实现对基线无差异。替换测试不代表接入专业总线或元戎。

证据见 acceptance/architecture-check.log、unit-tests.log、quality.log 和 admission.jsonl。Race 覆盖 internal 包，真实插件使用普通模式同构建产物。
