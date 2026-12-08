# F3 验收报告：Local Scheduler 正式能力升级

- 分支：feature/node-scheduler
- 日期：2026-12-08
- 代码验收提交：680df2f65a13d6560483dc55cf029b67e83155e7
- [F3 正式专项 CI](https://github.com/10wvw01/Pheromone-mini/actions/runs/47953592247)：PASS
- [五项 PoC 回归](https://github.com/10wvw01/Pheromone-mini/actions/runs/47953592196)：PASS
- [根模块全量回归](https://github.com/10wvw01/Pheromone-mini/actions/runs/47953592276)：Windows 已通过；Linux 全量与 fuzz 以对应 CI 的最终结果为准。
- 结论：**F3 专项开发和验收通过，未开始 F4/F5。**

## 1. 正式代码与职责

| 文件 | 功能 |
|---|---|
| internal/engine/engine.go | 复用原 DIRECT、BY_NAME、IMMEDIATE 匹配；NodeDispatch/EncodeRef 注入；封存 App 注册、校验目标函数配置；同步错误聚合 |
| api/node_linux.go | ConfigureNodeLocal、Start、Close、实例身份、临时 Pool/SDK/执行接口 |
| api/api.go、internal/contract/types.go | 保留旧五字段 DataReadyEvent/TaskInvocation；APIError 增加可选 TaskID、Stage、QueueID |
| internal/local/service_linux.go | Local 生命周期、任务登记、核心采样/心跳 IPC、按需资源检查、Input 有限重试 |
| internal/local/pool.go | 四池空闲查询、空闲数排序、同分轮询、原子 TryEnqueue、NoCapacity 与 Error 区分 |
| internal/local/watcher_linux.go | 目标 Output 阻塞订阅、Lease、任务/进程/派发代次检查、二次资源准入、Accept/Reject/ACK、重连 |
| internal/local/worker_linux.go | 先确认准入再放行 Worker；RUNNING/COMPLETED/FAILED，执行代次校验，业务 panic 捕获 |
| mockpool/worker_pool.go | 每池独立有界 channel、Goroutine Worker 和空闲计数；原 mockpool/pool.go 保留 |
| internal/node/registry.go、control_linux.go | 核心采样时戳/序号/失效标识、状态查询、任务级资源 IPC |
| internal/node/scheduler_linux.go、internal/journal/journal_linux.go | 按需检查记录、发布与准入版本竞争协调、旧采样/旧代次隔离 |
| tests/nodeprocess/local_linux_test.go | 现有 Trigger、本地和远端执行、资源分离、公共 API 失败与真实 Linux 采样验证 |

F3 不依赖 poc。legacy 模式保留旧 Router、单例 Pool 和旧 App 注册方式；Linux node-mode 通过原 Runtime.Notify 的匹配结果接入 Local Service，不复制触发匹配逻辑。Journal v2 固定槽布局不变，新增 JSON 可选字段。

## 2. 进程启动与接口

Queue Process 和 Node Scheduler 独立启动。每个业务进程在首个 TriggerInit 之前调用：

    ConfigureNodeLocal(configPath string, processID string, pools [4]NodePool,
        encodeRef DataRefEncoder, execute NodeExecute) (*NodeLocal, error)

    type DataRefEncoder func(DataReadyEvent) (string, error)
    type NodeExecute func(context.Context, TaskEnvelope) error

    type NodePool interface {
        IdleWorkers() (int, error)
        TryEnqueue(task TaskEnvelope, run func()) EnqueueResult
    }

上游业务流程仍调用 TriggerInit(appJSONPath) 注册全部 App，再调用 NodeLocal.Start() 封存注册并注册进程、启动采样和 Watcher；使用原 EventTriggerNotify(event, sourceFunction)。Close 时停止调度、取消执行 context、等待已接收工作排空，最后释放本地 SHM 映射。第三方 Pool 生命周期由集成方管理。

原 DataReadyEvent.DataAddr 是 SDK 拥有的非空地址/句柄，Scheduler 不解引用、不计算偏移、不转换为 uintptr、不读取业务内容。仅由 SDK 提供的 encodeRef 将其变成跨进程不透明字符串；TaskEnvelope.DataRef 原样传给执行侧。测试 Mock Encoder 用本地指向字符串的句柄模拟 SDK，真实统一地址编码/解析与保留回收机制待第三方，F5 先接入真实 POSIX SHM 的 Mock Data SDK。

四池必须相互独立；TryEnqueue 只有 Accepted 才安排一次异步 run，不能同步执行 run 或在拒绝时执行它。此包装契约保证 Worker 能等待 Journal 准入确认，并非第三方最终 ABI。四池默认可接受相同任务类型；真实能力差异需联调。

## 3. 任务流程与错误

1. 原 Event Trigger 匹配目标并生成 Task；每个目标生成独立随机 TaskID，保留同一 SessionID 和 DataRef。
2. 首次操作为 Journal.Create(CREATED)。登记失败不能入 Pool 或写 Input。
3. 本地检查资源，按最大空闲 Worker 数和轮询选池；TryEnqueue 原子入队，无容量尝试其他池。Pool 错误明确返回，不伪装成容量不足；资源采样失败与实际不足分别记录。
4. 本地成功先 CAS 至 LOCAL_ACCEPTED，再放行 Worker；本地不足写唯一 Input，独立计数 InputWriteAttempts。提交成功即 API 成功（不是执行完成），Notify 失败不否定已提交消息。
5. Input 写入重试耗尽时 Journal 置 FAILED，记录失败原因；EventTriggerNotify 返回结构化 APIError（TaskID、Stage=INPUT_WRITE_FAILED、QueueID=input），fan-out 中失败逐个聚合，已成功任务不撤销。
6. 目标 Watcher Lease Output，核对目标实例和派发代次，调用 admission_check，核对本地注册的 App/Function/ResourceSpec，按本地环境二次检查后入池或返回 rejection。
7. 目标入池后先确认 Journal ACCEPTED 再放行 Worker；确认 RPC 不确定时保留同一次 reservation 并核对 Journal，不重复入池。Queue ACK 由目标 Watcher 完成。目标拒绝后 Node 重新选择；旧/终态投递不得执行。
8. Worker CAS 至 RUNNING（ExecutionAttempt++），业务执行结束 CAS 至 COMPLETED 或 FAILED；旧目标、旧派发/执行代次不能覆盖新状态。当前完成确认由共享 Journal 承担。

## 4. 采样与准入分离

- 继承 CPU/Memory 100ms rolling cache；默认每 100ms 后台读取核心快照并查询四个 Pool 空闲 Worker。独立 heartbeat 默认 500ms；心跳不能刷新负载时效。
- 核心 IPC 携带 ProcessInstanceID、SampleTime、Sequence、CPU Limit/Used/Available、Memory Limit/Used/Available、四池空闲数。无效状态带 InvalidReason；Node 拒绝乱序、过期及无效候选。
- GPU/Disk/Network 只随任务声明调用 Probe.Read；node-mode Init 不启动网络后台刷新。task_resource IPC 关联具体 TaskID/DeliveryAttempt，记录 SourceCheck/TargetCheck（CPU/Memory、disk/network、GPU 可见数/最大空闲显存、检查维度、错误）。该诊断不参与 Node 全局候选过滤；IPC 暂不可用时尝试直接记录共享 Journal。
- 源/目标分别使用自己的资源域；目标不能继承源检查结论。
- 默认新增参数：sample_interval_ms=100；input_write_timeout_ms=50；input_write_retries=2（含首次）。这些是可配置初值，不是性能调优结论。

## 5. 实测

Go 1.24.13/Linux/GCC/CGO；正式专项 gofmt、make build-node、go vet、go test、go test -race 全 PASS。

| 用例 | 结果 |
|---|---|
| TestF3ExistingTriggerLocalAndRemote | PASS；复用 BY_NAME 规则；先登记后本地执行；业务错误 FAILED；源四池全忙；目标磁盘不足拒绝；另一个目标执行，Journal COMPLETED |
| TestF3PublicAPIInputFull | PASS；公共 ConfigureNodeLocal/TriggerInit/EventTriggerNotify；Input 容量1且已满，两次写入失败，错误 TaskID 与 Journal 一致，FAILED、ExecutionAttempt=0 |
| TestInvalidAndOutOfOrderLoadIsNotSchedulable | PASS；无效快照排除、旧序号拒绝、新快照恢复 |
| F1/F2 专项回归 | PASS；共享队列、通知、Node 重启、Pending、准入代次等 |
| 五项历史 PoC 回归 | PASS |
| 原 Windows 单进程回归 | PASS |

F3 调度集成使用可控资源 Probe，以稳定触发本地成功、源四池满和目标 Disk 不足。Queue 和 Node 是真实独立二进制；三个逻辑业务 Local 实例位于同一测试进程，Pool/Journal/IPC/SHM/Worker 均为正式根模块。日志：

    queue PID=5930 node PID=6032 local=1 remote=1 rejected=0 attempts=3

其中 rejected=0 表示被拒目标实际执行次数为0（不是拒绝次数）；远端 Task 的 ExecutionAttempt=1。

另一个独立子进程通过真正公共 ConfigureNodeLocal 使用 Linux 默认 Probe，在没有业务 Task 的情况下连续上报；实际日志：

    real core report seq=2 cpu_limit=4.000 cpu_used=0.000 cpu_available=4.000 memory_limit=16759435264 memory_available=15431557120 pool_idle=[1 1 1 1]

此为 CI 环境样本，非目标部署机器容量或性能结论。

## 6. 开发中发现与修复

- 初版测试的 app.json resource_domain 字段与既有配置不匹配，修正为 resource_probe。
- 原静态接口测试锁定五字段 DataReadyEvent。早期尝试新增 DataRef 字段导致根模块回归失败，已恢复原结构，改用 SDK Encoder；不修改旧契约测试来绕过问题。
- 目标准入和资源诊断可先于 Node OUTPUT_QUEUED 状态更新，通过版本 CAS 重读并核对完整派发代次协调。
- 公共同步错误增加可选结构字段，原错误 JSON 在无字段时保持原格式。

## 7. F4/F5 未完成边界

- F4：所有 Task 的业务进程异常恢复、心跳超时/重新注册和代次隔离、未完成 ACCEPTED/RUNNING 及不确定确认恢复、Worker 完成上报重试和隔离、Journal 终态安全回收、全面故障注入。现有 flock 防止同一稳定 ProcessID 的协作 Local 消费者同时运行，但不是完整实例失效恢复。Worker 状态写入错误目前记录日志；未完成记录留待 F4 恢复。
- F5：独立 business-demo 二进制及多业务 OS 进程、真实 Mock SHM 数据链、完整需求覆盖和目标部署环境验证。
- 尚未联调真实 SDK/Pool；GPU 需真实 GPU adapter；默认 Linux Probe 对 GPU 不可用显式报错。非核心资源验证目前以磁盘模拟场景为主；不声称所有目标硬件环境已验证。
- IPC 串行控制服务、Journal 固定容量/扫描、默认采样/重试参数均待压测；关闭要求执行侧支持取消并保证已接收回调排空。
- 当前 API 同步错误覆盖失败任务，成功 TaskID 的公开异步状态查询/通知仍需 F4/F5 明确。不能将 ACCEPTED 或 EventTriggerNotify 成功视为业务完成。
