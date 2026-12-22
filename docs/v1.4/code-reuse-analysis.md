# 9188946 增量迁移评估

适合直接演进。L1 四个 cmd/*/main.go 装配 L2 adapter 与 communication/http，向 L3 注入接口。L4 pkg/contract/ipc.go 传输身份、请求和确认，pkg/taskapi 隔离业务插件。L5 internal/platform 提供对象存储、探针、时钟和加载器。以下省略 internal/ 前缀。

模块|代码位置及入口|现有能力|目标|方式|影响|风险|验证
---|---|---|---|---|---|---|---
注册|node/registry/registry.go Register、Restore|删除已用定义并订阅|允许复用，先持久化后发布|重构|managementapi.API、node-scheduler|部分激活|存储注错及恢复
制品|node/artifact/manager.go Upload、Get|ELF、摘要、平台检查|App 隔离|局改|objectstore.New|旧缓存|新卷及真实 SO
消费|node/eventconsumer/consumer.go Run|八协程派发，未检查关闭|统一订阅|局改|communication/http/bus.go|断连就绪|断线测试
触发|node/trigger/index.go Match|读锁按事件名查表|精确优先及桶兜底|重构|注册和消费|并发丢更新|并发注册与匹配
资源|node/noderesource/ledger.go Views|身份、序号、预占对账|保持|复用|注册、ACK|乱序|账本回归
调度|node/scheduler/schedule.go Schedule、Reconcile 及 scoring/score.go|Ledger、TaskDispatcher、ScoringPolicy|保持|复用|http/runtime.go|未知结果重复下发|替代评分和丢 ACK
状态|node/taskstate/state.go Merge|序号合并|保持|复用|账本|终态回退|乱序测试
运行时|runtime/manager/runtime.go、platform/pluginloader/loader.go|本地准入和符号解析|ABI v2|局改公共协议|business-runtime、插件|工具链不一致|同构建动态加载
队列|runtime/taskqueue/queue.go|有界入队|保持|复用|Runtime|超分|容量测试
控制池|runtime/controlpool/control.go|周期探测及报告|保持|复用|resourceprobe/probe.go|过期|实机快照
执行池|runtime/workerpool/worker.go|领取和执行|保持|复用|状态上报|异常释放|panic 测试
SDK|mock/sdk/sdk.go Put|传递上下文|FuncName|局改|pkg/taskapi/task.go|输出格式|读回
数据池|mock/datapool/pool.go Put|命中规则才发布|提交即发布|局改|mock-data-pool、adapter/datapool/api.go|发布失败丢数据|失败读回
总线|mock/eventbus/bus.go Subscribe|按事件名分发|固定主题|局改|mock-event-bus|背压|满缓冲及重订
公共设施|resource/policy.go Standard、pkg/contract/task.go Local|共享预算和版本|替换版本|局改|四进程|版本混用|构建及架构扫描

基线命令和退出码见 test-results/v1.4/acceptance/baseline.log。以 docs/kubernetes-single-report.md 和已复算的 kubernetes-single 原始数据为参照，保留单 Pod 双 Worker、100ms 刷新和 200ms 有效期。scripts/session.py 需要独立核对末端事件，verify-k8s.py 和 analyze.py 需要从每轮 1000 次迁移到 500 次。替换通信、探针和评分只验证接口边界。
