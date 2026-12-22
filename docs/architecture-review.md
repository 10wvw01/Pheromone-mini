# 架构复审

> 本文记录 2026-12-21 的本机实验与评审。2026-12-22 已将验证范围调整为 TC-01、TC-02，最新 Pod 实测与环境结论见 [Kubernetes 单业务 Pod 报告](kubernetes-single-report.md)。

|原则|本机审查结果与边界|
|---|---|
|ARC-01|单 Module，cmd 仅四个入口。插件单独构建。|
|ARC-02|node、runtime、mock 分包。|
|ARC-03|管理 API 和数据池接入独立，平台实现集中在 platform。|
|ARC-04|pkg/taskapi 无内部依赖，pkg/contract 仅使用公开上下文。|
|ARC-05|模块使用扁平包。|
|ARC-06|Store、TaskDispatcher、Probe、Queue、Loader 等由使用包声明。|
|ARC-07|Scheduler 通过账本方法操作资源。任务状态变更在账本锁下合并，网络调用在锁外。|
|ARC-08|本机三个场景复用四个入口及同一调度实现。Pod 回归未执行。|
|ARC-09|评分、调度通信、队列和加载通过接口装配。|
|ARC-10|入口通过构造函数或明确的结构体字段装配，无全局服务定位器。|
|ARC-11|节点调度和 Runtime 准入只使用逻辑身份，端点表由 HTTP 适配器持有。|
|ARC-12|用户管理和内部 IPC 分包，复用 HTTP 编解码和监听器。|
|ARC-13|采集、快照、预算、账本有独立职责，快照与账本由相同管理器协调。|
|ARC-14|两端调用 resource.Standard，策略为纯函数，本地账本各自独立。|
|ARC-15|评分不写账本，校验非法输出，最高分并列时轮询。|
|ARC-16|具体实现由 cmd 注入。标准日志由进程入口配置。|

|专项|证据与限制|
|---|---|
|ARCH-T01|scripts/check-architecture.sh 扫描直接导入，结合 go list 循环检查。不能自动证明锁语义或任意传递依赖。|
|ARCH-T02|TestScoringReplacement 和 TestConcurrentReservation 的 fake 走同一 Scheduler，未接真实专业总线。|
|ARCH-T03|TestLostHTTPAck、TestUnknownAndReconciliation、TestProbeAndQueue、TestBackpressure 与 faults.py。真实 HTTP 丢 ACK 后的完整网络故障矩阵未穷尽。|
|ARCH-T04|TestProbeAndQueue 注入确定性 Probe。过期与倒序报告另测。|
|ARCH-T05|TestBudget 和两端装配审查。|
|ARCH-T06|TestConcurrentReservation、TestUnknownAndReconciliation、TestTieAndExit 配合 race，实际故障测试检查退出与结算。|
|ARCH-T07|替换打分改变目标，拒绝 NaN、无穷、重复和陌生候选。测试策略仅供检查。|
|ARCH-T08|本机通过同一路径覆盖单任务、双任务和跨进程链。缺少集群回归。|

未取得真实通信总线或元戎资源管理和评分接口。运行时不得将插件上传端点或内部 IPC 暴露在不受信任的网络中。
