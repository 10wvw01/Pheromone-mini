# V1.4 实现追踪

以下证据相对 test-results/v1.4。U 为 acceptance/unit-tests.log，A 为 acceptance/registration.jsonl，F 为 acceptance/faults.log，R 为 acceptance/restored.json、restart.jsonl，I 为 acceptance/primitives.jsonl，S 为 acceptance/e2e-results.jsonl，V 为各 hot/resources、end 和 clock 文件，P 为 summary/summary.json 与 verified.json，K 为 environment/cluster.log。链路覆盖仅指对应实测路径。

编号|需求|文件|函数|用例|状态|证据|未完成原因
---|---|---|---|---|---|---|---
|GR-01|支持定义独立 App（函数定义与触发规则管理单元）|internal/node/registry/registry.go|Register|TestRestoreAndFanout|单测覆盖|U|—|
|GR-02|配置 SOName、FuncName；FuncName 在 App 内唯一|internal/node/registry/registry.go|Register|TestRestoreAndFanout|单测覆盖|U|—|
|GR-03|支持 CPU、Memory 资源需求配置|internal/node/registry/registry.go|Register|TestRestoreAndFanout|单测覆盖|U|—|
|GR-04|配置 BY_NAME / IMMEDIATE 及一个或多个目标函数|internal/node/registry/registry.go|Register|TestRestoreAndFanout|单测覆盖|U|—|
|GR-05|接收用户上传的 App JSON|internal/adapter/managementapi/api.go|API|register.sh|链路覆盖|A|—|
|GR-06|解析 functions、triggers 及制品引用|internal/adapter/managementapi/api.go|API|register.sh|链路覆盖|A|—|
|GR-07|校验 App、Bucket 归属、规则唯一性、函数引用、资源和制品|internal/node/registry/registry.go|build|TestInvalid|单测覆盖|U|—|
|GR-08|校验配置关联的 SO 制品是否已上传|internal/node/registry/registry.go|Register|faults.py|链路覆盖|F|—|
|GR-09|登记合法 App，处理重复注册及冲突|internal/node/registry/registry.go|Register|faults.py|链路覆盖|F|—|
|GR-10|将合法 App 配置及必要注册信息存储至 MinIO|internal/node/registry/registry.go|Register|register.sh|链路覆盖|A|—|
|GR-11|注册与重启恢复时安装不可变触发索引，不依赖 App 级订阅|internal/node/registry/registry.go|Restore|rollout restart|链路覆盖|R|—|
|GR-12|查询函数定义、触发规则及加载状态|internal/node/registry/registry.go|Detail|primitives.py|链路覆盖|I|—|
|AR-01|提供 HTTP SO 文件上传能力|internal/adapter/managementapi/api.go|API|register.sh|链路覆盖|A|—|
|AR-02|管理制品所属 App、SOName 及唯一标识|internal/node/artifact/manager.go|Upload|TestImmutable|单测覆盖|U|—|
|AR-03|校验文件类型、大小及目标平台兼容信息|internal/node/artifact/manager.go|Upload|TestImmutable|单测覆盖|U|—|
|AR-04|生成并保存文件摘要|internal/node/artifact/manager.go|Upload|TestImmutable|单测覆盖|U|—|
|AR-05|将 SO 文件上传至指定存储空间|internal/node/artifact/manager.go|Upload|register.sh|链路覆盖|A|—|
|AR-06|管理制品对应的 MinIO Bucket 和 Object Key|internal/node/artifact/manager.go|Get|TestImmutable|单测覆盖|U|—|
|AR-07|支持查询 SO 是否存在及其存储信息|internal/node/artifact/manager.go|Get|TestImmutable|单测覆盖|U|—|
|AR-08|为 Task 构建及 Runtime 下载提供制品定位信息|internal/node/artifact/manager.go|Get|register.sh|链路覆盖|A|—|
|AR-09|处理上传失败、文件缺失、冲突和完整性异常|internal/node/artifact/manager.go|Upload|TestImmutable|单测覆盖|U|—|
|EV-01|建立事件总线通信连接|internal/communication/http/bus.go|open|faults.py|链路覆盖|F|—|
|EV-02|Scheduler 启动订阅固定 data.written Topic|internal/communication/http/bus.go|Subscribe|faults.py|链路覆盖|F|—|
|EV-03|管理 Scheduler 级唯一订阅、取消和重连|internal/node/eventconsumer/consumer.go|Run|TestReconnect|单测覆盖|U|—|
|EV-04|接收事件总线分发的事件|internal/communication/http/bus.go|Subscribe|faults.py|链路覆盖|F|—|
|EV-05|解析完整 Event，保留 Bucket、Key、DataRef 等字段|internal/communication/http/bus.go|Subscribe|faults.py|链路覆盖|F|—|
|EV-06|校验事件协议及必要字段，不判断 Bucket、Key 是否满足业务触发条件|internal/node/eventconsumer/consumer.go|Run|TestReconnect|单测覆盖|U|—|
|EV-07|限制在途事件数量及处理并发|internal/node/eventconsumer/consumer.go|Run|TestReconnect|部分覆盖|U|验证有界实现，未做压力实验|
|EV-08|处理连接中断、重连、非法事件及订阅异常|internal/node/eventconsumer/consumer.go|Run|TestReconnect|单测覆盖|U|—|
|TR-01|加载 App Registry 注册的合法规则|internal/node/registry/registry.go|build|TestConcurrentApps|单测覆盖|U|—|
|TR-02|建立 Bucket+Key 与 Bucket 两类不可变函数索引|internal/node/registry/registry.go|build|TestConcurrentApps|单测覆盖|U|—|
|TR-03|Bucket 与 Key 大小写敏感精确匹配|internal/node/trigger/index.go|Match|primitives.py|链路覆盖|I|—|
|TR-04|匹配成功后生成一个 Task Instance|internal/node/trigger/index.go|Match|session.py|链路覆盖|S|—|
|TR-05|匹配成功后生成多个独立 Task Instance|internal/node/trigger/index.go|Match|session.py|链路覆盖|S|—|
|TR-06|获取目标 SO、函数、资源需求及制品位置|internal/node/trigger/index.go|Match|TestRestoreAndFanout|单测覆盖|U|—|
|TR-07|组合静态 函数定义及动态事件上下文|internal/node/trigger/index.go|Match|session.py|链路覆盖|S|—|
|TR-08|为每个 Task Instance 生成唯一标识|internal/node/trigger/index.go|Match|session.py|链路覆盖|S|—|
|TR-09|原样透传 Bucket、Key、EventID、SessionID、DataRef 等字段|internal/node/trigger/index.go|Match|primitives.py|链路覆盖|I|—|
|TR-10|将每个 Task Instance 独立提交至调度管理|internal/node/eventconsumer/consumer.go|Run|session.py|链路覆盖|S|—|
|TR-11|未命中正常结束；构建及提交失败独立记录|internal/node/eventconsumer/consumer.go|consume|primitives.py|链路覆盖|I|—|
|TR-12|仅按 Bucket 匹配，不检查 Key|internal/node/trigger/index.go|Match|primitives.py|链路覆盖|I|—|
|TR-13|BY_NAME 命中则跳过 IMMEDIATE；仅未命中时兜底，调度失败不回退|internal/node/trigger/index.go|Match|primitives.py|链路覆盖|I|—|
|NR-01|接收各业务 Runtime 注册|internal/node/noderesource/ledger.go|Register|k8s-samples.sh|链路覆盖|V|—|
|NR-02|分配或确认唯一 ProcessID，记录 PID、Pod 标识|internal/node/noderesource/ledger.go|Register|k8s-samples.sh|部分覆盖|V|PID、Pod UID 由外部采集，账本只保存逻辑身份|
|NR-03|记录跨进程 Task 下发的通信地址|internal/communication/http/runtime.go|API|session.py|链路覆盖|S|—|
|NR-04|记录资源配额、执行容量及 Runtime 执行能力|internal/node/noderesource/ledger.go|Report|k8s-samples.sh|链路覆盖|V|—|
|NR-05|管理初始化、就绪、离线等状态|internal/node/noderesource/ledger.go|view|faults.py|链路覆盖|F|—|
|NR-06|根据心跳、资源上报或通信状态检测进程存活|internal/node/noderesource/ledger.go|Sweep|faults.py|链路覆盖|F|—|
|NR-07|处理正常退出、异常退出及重启重新注册|internal/node/noderesource/ledger.go|Retire|faults.py|链路覆盖|F|—|
|NR-08|提供节点范围内业务进程列表及状态查询|internal/node/noderesource/ledger.go|Views|k8s-samples.sh|链路覆盖|V|—|
|NR-09|管理各进程 CPU 配额、使用量及可用量|internal/node/noderesource/ledger.go|view|k8s-samples.sh|链路覆盖|V|—|
|NR-10|管理各进程内存限制、使用量及可用量|internal/node/noderesource/ledger.go|view|k8s-samples.sh|链路覆盖|V|—|
|NR-11|管理 Worker 总数、空闲数及执行中数量|internal/node/noderesource/ledger.go|Report|k8s-samples.sh|链路覆盖|V|—|
|NR-12|管理各 Runtime 队列总容量、已用及剩余容量|internal/node/noderesource/ledger.go|view|k8s-samples.sh|链路覆盖|V|—|
|NR-13|接收各 Runtime 资源状态快照|internal/node/noderesource/ledger.go|Report|k8s-samples.sh|链路覆盖|V|—|
|NR-14|识别资源过期、无效及进程离线状态|internal/node/noderesource/ledger.go|Report|TestUnknownAndReconciliation|单测覆盖|U|—|
|NR-15|原子维护调度中的资源和队列容量预占|internal/node/noderesource/ledger.go|Reserve|TestConcurrentReservation|单测覆盖|U|—|
|NR-16|处理拒绝入队、下发失败、执行结束及进程退出后的资源结算|internal/node/noderesource/ledger.go|finish|faults.py|链路覆盖|F|—|
|NR-17|提供各进程资源视图及节点总体资源统计|internal/node/noderesource/ledger.go|Views|k8s-samples.sh|部分覆盖|V|提供逐进程视图，未验证节点聚合统计|
|SC-01|接收 Task 触发管理提交的任务|internal/node/scheduler/schedule.go|Schedule|TestScoringReplacement|单测覆盖|U|—|
|SC-02|获取当前可用进程及资源快照|internal/node/scheduler/schedule.go|Schedule|TestScoringReplacement|单测覆盖|U|—|
|SC-03|排除未就绪、离线及资源快照过期进程|internal/node/scheduler/schedule.go|Schedule|TestScoringReplacement|单测覆盖|U|—|
|SC-04|排除 CPU 可用资源不足的进程|internal/node/scheduler/schedule.go|Schedule|TestConcurrentReservation|单测覆盖|U|—|
|SC-05|排除内存可用资源不足的进程|internal/node/scheduler/schedule.go|Schedule|TestConcurrentReservation|单测覆盖|U|—|
|SC-06|排除队列已满或不具备目标任务执行能力的进程|internal/node/scheduler/schedule.go|Schedule|TestConcurrentReservation|单测覆盖|U|—|
|SC-07|根据资源情况对合法候选进程计算得分|internal/node/scheduler/scoring/score.go|Score|TestScoringReplacement|单测覆盖|U|—|
|SC-08|选择最高得分进程，支持确定性同分处理|internal/node/scheduler/schedule.go|Schedule|TestTieAndExit|单测覆盖|U|—|
|SC-09|向节点资源管理申请目标资源，防止并发超分配|internal/node/scheduler/schedule.go|Schedule|TestConcurrentReservation|单测覆盖|U|—|
|SC-10|将完整 Task Instance 下发至目标 Runtime，保持事件上下文不变|internal/node/scheduler/schedule.go|Schedule|session.py|链路覆盖|S|—|
|SC-11|区分接收成功、拒绝、通信失败和超时|internal/node/scheduler/schedule.go|Schedule|TestLostHTTPAck|单测覆盖|U|—|
|SC-12|无合适进程时直接失败并记录原因|internal/node/scheduler/schedule.go|Schedule|TestConcurrentReservation|单测覆盖|U|—|
|SC-13|记录候选进程、资源状态、评分及最终目标|internal/node/scheduler/schedule.go|Schedule|session.py|链路覆盖|S|—|
|ST-01|登记每次触发生成的 Task|internal/node/noderesource/ledger.go|Start|TestUnknownAndReconciliation|单测覆盖|U|—|
|ST-02|记录调度中、目标已选择及下发状态|internal/node/noderesource/ledger.go|Mark|TestUnknownAndReconciliation|单测覆盖|U|—|
|ST-03|记录 Runtime 接收、拒绝和结果未知状态|internal/node/noderesource/ledger.go|Update|TestUnknownAndReconciliation|单测覆盖|U|—|
|ST-04|接收 Task 开始、成功及失败状态|internal/node/noderesource/ledger.go|Update|TestUnknownAndReconciliation|单测覆盖|U|—|
|ST-05|记录任务最终结果及失败原因|internal/node/noderesource/ledger.go|finish|TestUnknownAndReconciliation|单测覆盖|U|—|
|ST-06|根据 TaskID 查询当前状态|internal/node/noderesource/ledger.go|Tasks|session.py|链路覆盖|S|—|
|ST-07|对已结束任务进行有界保留和清理|internal/node/noderesource/ledger.go|Sweep|TestEpochPolicyHistory|单测覆盖|U|—|
|RT-01|初始化通信服务、Task Queue 和两个协程池|cmd/business-runtime/main.go|main|e2e.sh|链路覆盖|S|—|
|RT-02|向 Node Scheduler 注册进程并获得身份|internal/runtime/manager/runtime.go|Run|local.sh restart|链路覆盖|R|—|
|RT-03|上报 Runtime 就绪状态和存活信息|internal/runtime/manager/runtime.go|Run|k8s-samples.sh|链路覆盖|V|—|
|RT-04|采集真实 CPU 配额、使用量及可用量|internal/platform/resourceprobe/probe.go|Sample|k8s-samples.sh|链路覆盖|V|—|
|RT-05|采集真实内存限制、占用及可用量|internal/platform/resourceprobe/probe.go|Sample|k8s-samples.sh|链路覆盖|V|—|
|RT-06|获取 Coroutine Pool 2 执行容量及状态|internal/runtime/manager/runtime.go|Run|k8s-samples.sh|链路覆盖|V|—|
|RT-07|获取 Task Queue 长度及剩余容量|internal/runtime/manager/runtime.go|Run|k8s-samples.sh|链路覆盖|V|—|
|RT-08|向节点资源管理上报统一资源快照|internal/runtime/manager/runtime.go|Run|k8s-samples.sh|链路覆盖|V|—|
|RT-09|接收完整 Task Instance|internal/runtime/manager/runtime.go|Receive|TestProbeAndQueue|单测覆盖|U|—|
|RT-10|校验任务及实际可用资源|internal/runtime/manager/runtime.go|Receive|TestProbeAndQueue|单测覆盖|U|—|
|RT-11|提交至 Task Queue 并返回实际入队结果|internal/runtime/manager/runtime.go|Receive|TestProbeAndQueue|单测覆盖|U|—|
|RT-12|上报 Task 执行状态、结果及资源释放信息|internal/runtime/manager/runtime.go|Change|session.py|链路覆盖|S|—|
|RT-13|停止接收任务、结算在途任务并注销进程|internal/runtime/manager/runtime.go|drain|faults.py|链路覆盖|F|—|
|TQ-01|初始化指定容量的 Task Queue|cmd/business-runtime/main.go|main|e2e.sh|链路覆盖|S|—|
|TQ-02|支持并发安全的任务入队|internal/runtime/taskqueue/queue.go|Offer|TestProbeAndQueue|单测覆盖|U|—|
|TQ-03|支持多个 Worker 并发领取不同任务|internal/runtime/taskqueue/queue.go|Take|TestProbeAndQueue|单测覆盖|U|—|
|TQ-04|统计已用及剩余队列容量|internal/runtime/taskqueue/queue.go|Offer|TestProbeAndQueue|单测覆盖|U|—|
|TQ-05|队列无剩余容量时拒绝入队|internal/runtime/taskqueue/queue.go|Offer|TestProbeAndQueue|单测覆盖|U|—|
|TQ-06|任务入队后通知等待的 Worker|internal/runtime/taskqueue/queue.go|Take|TestProbeAndQueue|单测覆盖|U|—|
|TQ-07|允许 Task 在无空闲 Worker 时进入队列等待|internal/runtime/taskqueue/queue.go|Take|TestProbeAndQueue|单测覆盖|U|—|
|TQ-08|Runtime 停止时结算剩余任务|internal/runtime/manager/runtime.go|drain|faults.py|部分覆盖|F|验证执行中退出，未独立验证满队列退出|
|CP1-01|创建指定数量的控制协程|cmd/business-runtime/main.go|main|e2e.sh|链路覆盖|S|—|
|CP1-02|创建接收及处理外部消息的 Actor|internal/runtime/controlpool/control.go|Handle|session.py|链路覆盖|S|—|
|CP1-03|接收测试程序或外部模块发送的业务消息|internal/communication/http/runtime.go|RuntimeAPI|session.py|链路覆盖|S|—|
|CP1-04|将消息提交至控制协程处理|internal/communication/http/runtime.go|RuntimeAPI|session.py|链路覆盖|S|—|
|CP1-05|解析外部消息并构造待写入数据|internal/runtime/controlpool/control.go|Handle|session.py|链路覆盖|S|—|
|CP1-06|生成或接收 SessionID|internal/communication/http/runtime.go|RuntimeAPI|session.py|链路覆盖|S|—|
|CP1-07|调用 Mock 编程框架 SDK|internal/runtime/controlpool/control.go|Handle|session.py|链路覆盖|S|—|
|CP1-08|处理数据写入成功及失败结果|internal/runtime/controlpool/control.go|Handle|session.py|部分覆盖|S|未对控制池单独注入失败|
|CP1-09|独立管理控制协程的执行容量和生命周期|internal/runtime/controlpool/control.go|Run|local.sh halt|链路覆盖|V|—|
|CP2-01|创建指定数量的 Worker 协程|cmd/business-runtime/main.go|main|e2e.sh|链路覆盖|S|—|
|CP2-02|维护空闲、执行中及退出状态|internal/runtime/workerpool/worker.go|Run|session.py|链路覆盖|S|—|
|CP2-03|阻塞等待并从 Task Queue 领取任务|internal/runtime/workerpool/worker.go|Run|session.py|链路覆盖|S|—|
|CP2-04|保留 Bucket、Key、DataRef 等事件上下文，供业务函数使用|internal/runtime/workerpool/worker.go|execute|session.py|链路覆盖|S|—|
|CP2-05|根据任务信息确定目标 SO 对象位置|internal/platform/pluginloader/loader.go|Load|k8s-samples.sh prime|链路覆盖|P|—|
|CP2-06|从 MinIO 下载本地缺失的 SO 文件|internal/platform/pluginloader/loader.go|Load|k8s-samples.sh prime|链路覆盖|P|—|
|CP2-07|校验下载文件与制品摘要是否一致|internal/platform/pluginloader/loader.go|Load|k8s-samples.sh prime|链路覆盖|P|—|
|CP2-08|复用已下载制品，并控制并发重复下载|internal/platform/pluginloader/loader.go|Load|k8s-samples.sh prime|链路覆盖|P|—|
|CP2-09|将真实 SO 加载至 Runtime 进程|internal/platform/pluginloader/loader.go|Load|k8s-samples.sh prime|链路覆盖|P|—|
|CP2-10|根据 FuncName 查找并复用函数入口|internal/platform/pluginloader/loader.go|Load|k8s-samples.sh prime|链路覆盖|P|—|
|CP2-11|构建本次调用参数及执行实例|internal/runtime/workerpool/worker.go|execute|session.py|链路覆盖|S|—|
|CP2-12|通过 Mock SDK 根据 DataRef 读取输入数据|internal/runtime/workerpool/worker.go|execute|session.py|链路覆盖|S|—|
|CP2-13|调用真实 SO 中的目标业务函数|internal/runtime/workerpool/worker.go|execute|session.py|链路覆盖|S|—|
|CP2-14|通过 Mock SDK 写入结果并支持后续事件触发|internal/runtime/workerpool/worker.go|execute|session.py|链路覆盖|S|—|
|CP2-15|收集函数执行结果，处理下载、加载、符号及执行异常|internal/runtime/workerpool/worker.go|execute|TestPanicAndError|单测覆盖|U|—|
|CP2-16|清理单次调用上下文，释放 Worker 执行名额|internal/runtime/manager/runtime.go|Change|faults.py|链路覆盖|F|—|
|MK-SDK-01|提供业务函数可使用的最小 SDK|cmd/business-runtime/main.go|main|e2e.sh|链路覆盖|S|—|
|MK-SDK-02|将业务数据写入统一数据池 Mock|internal/mock/sdk/sdk.go|Put|session.py|链路覆盖|S|—|
|MK-SDK-03|根据 DataRef 读取业务数据|internal/adapter/datapool/api.go|Get|session.py|链路覆盖|S|—|
|MK-SDK-04|返回对应的数据对象引用|internal/mock/sdk/sdk.go|Put|session.py|链路覆盖|S|—|
|MK-SDK-05|传递 Bucket、Key、SessionID 等信息|internal/mock/sdk/sdk.go|Put|session.py|链路覆盖|S|—|
|MK-SDK-06|模拟数据读写失败及异常结果|internal/mock/sdk/sdk.go|Put|TestFailure|单测覆盖|U|—|
|MK-DP-01|写入并提交实际数据，确保对象已可读才发布通知|internal/mock/datapool/pool.go|Put|session.py|链路覆盖|S|—|
|MK-DP-02|支持根据数据引用读取数据|internal/mock/datapool/pool.go|Get|session.py|链路覆盖|S|—|
|MK-DP-03|为数据对象分配有效引用|internal/mock/datapool/pool.go|Put|session.py|链路覆盖|S|—|
|MK-DP-04|每次成功提交后生成唯一 EventID 及原始上下文|internal/mock/datapool/pool.go|Put|TestTerminal|单测覆盖|U|—|
|MK-DP-05|每次提交成功后发布固定数据写入通知，无业务过滤|internal/mock/datapool/pool.go|Put|TestTerminal|单测覆盖|U|—|
|MK-DP-06|在业务链路完成后清理测试数据|internal/mock/datapool/pool.go|Delete|session.py|链路覆盖|S|—|
|MK-EB-01|提供最小事件总线服务|cmd/mock-event-bus/main.go|main|e2e.sh|链路覆盖|S|—|
|MK-EB-02|接收统一数据池发布的事件|internal/mock/eventbus/bus.go|Publish|TestBackpressure|单测覆盖|U|—|
|MK-EB-03|提供固定 data.written Topic 订阅|internal/mock/eventbus/bus.go|Subscribe|TestBackpressure|单测覆盖|U|—|
|MK-EB-04|维护固定 Topic 与订阅者关系|internal/mock/eventbus/bus.go|Subscribe|TestBackpressure|单测覆盖|U|—|
|MK-EB-05|按固定 Topic 分发，完整透传原始 Event|internal/mock/eventbus/bus.go|Publish|TestBackpressure|单测覆盖|U|—|
|MK-EB-06|支持非法事件、重复事件及连接异常测试|internal/communication/http/bus.go|BusAPI|TestReconnect + faults.py|部分覆盖|F|非法事件由 Fake 注入，未做总线重复投递专项|
|CM-01|实现 Scheduler、Runtime 及 Mock 模块之间的通信|internal/communication/http/http.go|Post|session.py|链路覆盖|S|—|
|CM-02|实现 Event、Task、资源快照等消息序列化|internal/communication/http/http.go|Decode|session.py|链路覆盖|S|—|
|CM-03|提供统一错误返回及通信超时处理|internal/communication/http/http.go|Post|session.py|链路覆盖|S|—|
|CM-04|提供 MinIO 客户端配置、连接及访问控制|internal/platform/objectstore/store.go|New|register.sh|链路覆盖|A|—|
|CM-05|支持单节点多 Pod 实例部署、启动及停止|scripts/deploy.sh|kubectl apply|K3s|链路覆盖|K|—|
|CM-06|检查 Scheduler、Runtime 及依赖服务的就绪状态|internal/communication/http/http.go|Serve|session.py|链路覆盖|S|—|
|CM-07|记录注册、触发、调度、加载和执行结果|internal/platform/logging/log.go|Configure|源码审查|部分覆盖|S|正式采样未启用逐条诊断日志|
|CM-08|通过 SessionID、EventID、TaskID 关联完整业务路径|internal/platform/timing/trace.go|Stamp|k8s-samples.sh|链路覆盖|P|—|
|CM-09|记录触发、调度、通信、入队、加载及执行时延|internal/platform/timing/trace.go|Stamp|k8s-samples.sh|链路覆盖|P|—|
|CM-10|输出原始样本及 Mean、P50、P95、P99 等统计指标|scripts/analyze.py|stats|analyze.py|链路覆盖|P|—|
|CM-11|支持单元、集成、并发、异常及端到端测试|scripts/session.py|run|e2e.sh|链路覆盖|S|—|
|CM-12|支持冷热态区分、多轮独立重复实验及结果归档|scripts/analyze.py|analyze|analyze.py|部分覆盖|P|未做可选冷温专项|

## 核心验收项

证据默认位于 test-results/v1.4/acceptance。

编号|范围|实现文件与入口|用例|结论|证据及限制
---|---|---|---|---|---
AT-01|制品上传与完整性|internal/node/artifact/manager.go Upload|TestImmutable、register.sh|PASS|registration.jsonl、unit-tests.log
AT-02|App 注册幂等|internal/node/registry/registry.go Register|primitives.py|PASS|primitives.jsonl
AT-03|非法配置、冲突与缺失|internal/node/registry/registry.go build|TestInvalid、TestRestoreAndFanout、faults.py|PASS|unit-tests.log、faults.log
AT-04|启动恢复|internal/node/registry/registry.go Restore|rollout restart|PASS|restored.json、restart.jsonl、recheck.jsonl
AT-05|进程注册|internal/node/noderesource/ledger.go Register|k8s-samples.sh|单 Pod PASS|六轮 resources 与 pods 文件，多 Pod 同时注册 NOT_RUN
AT-06|真实配额|internal/platform/resourceprobe/probe.go Sample|check-samples.py|PASS|clock、resources、end
AT-07|单 Task|internal/node/trigger/index.go Match|session.py single_test|PASS|e2e-results.jsonl、../verified.json
AT-08|双 Task|internal/node/trigger/index.go Match|session.py dual_test、pod-admission.py|PASS|admission.jsonl、../verified.json
AT-09|精确优先、兜底、资源不足不回退、未命中、发布失败|internal/node/trigger/index.go Match、internal/mock/datapool/pool.go Put|primitives.py、TestPublishFailure、TestTerminal|PASS|primitives.jsonl、primitives-restart.jsonl、unit-tests.log
AT-10|进程择优|internal/node/scheduler/schedule.go Schedule|TestScoringReplacement、TestTieAndExit|单测 PASS|unit-tests.log，多 Pod 实验 NOT_RUN
AT-11|资源和队列过滤|internal/node/scheduler/schedule.go Schedule|TestConcurrentReservation|PASS|unit-tests.log
AT-12|失败与独立执行|internal/node/scheduler/schedule.go Schedule|pod-admission.py|PASS|admission.jsonl
AT-13|忙时入队|internal/runtime/manager/runtime.go Receive|TestProbeAndQueue、pod-admission.py|PASS|admission.jsonl
AT-14|预占、乱序、未知结果和幂等|internal/node/noderesource/ledger.go Report、Update|TestLostHTTPAck、TestUnknownAndReconciliation、TestConcurrentReservation|PASS|quality.log、unit-tests.log
AT-15|真实插件、损坏、缺失、ABI|internal/platform/pluginloader/loader.go Load|TestCorruptionAndMissing、TestPlatformRejection、faults.py|PASS|faults.log、unit-tests.log、各轮 prime
AT-16|退出和结算|internal/runtime/manager/runtime.go drain|faults.py|PASS|faults.log 的 SIGTERM 和 SIGKILL
AT-17|跨进程链|internal/node/scheduler/schedule.go Schedule|TC-03|NOT_RUN|可选，本期不做链式实验
