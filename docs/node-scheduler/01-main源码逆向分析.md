# 阶段 1：Pheromone-mini/main 源码逆向分析

- **分析对象**：10wvw01/Pheromone-mini 的 main 分支
- **基线提交**：e598385b316b10ef96d6e0349f2e30fe56873611
- **目标分支**：feature/node-scheduler
- **分析范围**：公共 API、Runtime、Trigger、Task Router、Pool、Resource、Config、示例和测试
- **结论性质**：以下“现状”均以该基线提交源码为准；升级建议不代表已经实现

---

## 1. 总体结论

当前 main 是一个**单进程、进程内 Local Scheduler**，负责：

1. 读取并注册一个或多个 App 的 app.json；
2. 接收 Data SDK 的数据就绪通知；
3. 根据 DIRECT、BY_NAME、IMMEDIATE 规则生成一个或多个 Task；
4. 读取资源快照并判断任务资源需求；
5. 调用当前进程唯一的下游 TaskPool 入队；
6. 对允许延迟的任务在进程内重试。

当前 main **没有** Node Scheduler、Queue Process、POSIX 共享内存 Task 队列、跨进程 Task Watcher、进程注册/心跳、全局负载上报或进程异常后的 Task 恢复机制。

当前实现可以作为新分支的 Local Scheduler 起点，但不能直接视为已经具备跨进程调度能力。

## 2. 源码目录与模块职责

| 路径 | 当前职责 | 本次升级判断 |
|---|---|---|
| api/api.go | 对外暴露 TriggerInit、EventTriggerNotify 及公共类型别名 | 保留 API 主入口，扩展错误和跨进程结果语义 |
| internal/wiring/wiring.go | 通过原子指针提供进程级 Runtime 单例 | 保留单业务进程一个 Local Scheduler Runtime 的原则 |
| internal/engine/engine.go | App 注册、运行状态、事件验证、Trigger 匹配和 Task 构建 | 增强事件派发结果处理、跨进程请求与生命周期 |
| internal/engine/router.go | 资源预检查、单 Pool 入队、进程内延时重试 | 重点改造为本地四池选择及跨进程转发 |
| internal/engine/pool.go | 将 TaskPool 接口适配到默认 mockpool | 改为第三方四个协程池的适配边界 |
| internal/contract/types.go | DataReadyEvent、TaskInvocation、ResourceSpec、TaskPool 等契约 | 扩展 Task ID、池选择/结果和跨进程消息所需契约 |
| internal/config/config.go | App、Function、Trigger、DIRECT 依赖和资源配置模型 | 评估进程/调度级配置是否需要独立于 App 配置 |
| internal/config/json.go | 严格 JSON 解码、字段和数值校验 | 尽量继承 |
| internal/resource/resource.go | Probe、Snapshot、GPU 接口和资源 Evaluate | 保留基础资源准入，扩展核心资源快照和池空闲信息 |
| internal/resource/sample.go | 采样缓存、后台刷新 Worker、采样时间控制 | 继承缓存/时钟机制，增加协程池采样及上报触发 |
| internal/resource/linux.go | Linux CPU/内存/可选资源采样入口 | 调整非核心资源采样时机 |
| internal/resource/base_linux.go | Linux CPU、Memory 基础采样和计算 | 优先继承 |
| internal/resource/cgroup_linux.go | cgroup v1/v2 和 CPU/Memory 限额解析 | 优先继承 |
| internal/timing/clock.go | 采样和重试使用的可替换时钟/定时器 | 可复用 |
| mockpool/pool.go | 进程内有界 mock 队列 | 仅用于示例/测试，不作为跨进程生产队列 |
| examples/ | 上游 API、模拟 SDK、单进程 E2E 示例 | 扩展为多进程示例和 E2E |
| tests/engine/ | Runtime、Trigger、Router、延迟重试和接口契约测试 | 继承并扩展 |
| tests/resource/ | Linux/Windows 资源采样和资源判断测试 | 继承并扩展 |
| tests/mocke2e/ | 复杂配置路由和数据驱动流程测试 | 保留现有单进程回归，另增跨进程测试 |

## 3. 当前真实调用链

### 3.1 初始化链路

    api.TriggerInit(appJSONPath)
      └── wiring.Instance()
            └── engine.Runtime.Init(appJSONPath)
                  ├── 读取 app.json
                  ├── config.Parse()
                  ├── validateApp()
                  ├── probe.Warm()（Probe 实现了可选 Warm 接口时）
                  └── 发布 App 配置到 Runtime.apps

源码位置：

- [api/api.go](../../api/api.go)
- [internal/wiring/wiring.go](../../internal/wiring/wiring.go)
- [internal/engine/engine.go](../../internal/engine/engine.go)
- [internal/config/config.go](../../internal/config/config.go)

实际行为：

1. TriggerInit 每次注册一个 App。
2. Runtime 以 app_name 为键维护 App Registry。
3. 同一 Runtime 不允许重复注册同名 App。
4. 多个 App 的 scheduler.delay_queue 配置必须一致。
5. 首条有效事件通知后 Runtime 进入 running 状态，之后不再允许注册新 App。
6. 初始化阶段会尝试启动资源 Probe 的后台采样；当前 Probe 接口本身只定义 Read，Warm 通过可选接口断言调用。

### 3.2 数据事件和 Trigger 匹配链路

    api.EventTriggerNotify(event, sourceFunction)
      └── wiring.Instance()
            └── Runtime.Notify()
                  ├── beginNotify()
                  │     ├── 检查 Runtime 状态
                  │     ├── 检查 AppName / Bucket / Key / SessionID / DataAddr
                  │     ├── 检查 App 是否已注册
                  │     └── 校验 sourceFunction（非零值时）
                  ├── DIRECT 匹配
                  ├── BY_NAME 精确匹配
                  ├── IMMEDIATE 兜底匹配
                  └── router.submit() 构建并提交 Task

当前 main 的匹配优先级以代码为准：

1. 如果来源函数存在 DIRECT 依赖，优先派发 DIRECT 目标，然后结束本次通知的普通 Trigger 匹配。
2. 没有 DIRECT 命中时，先查当前 Bucket 的 BY_NAME 精确 Key。
3. 只要至少命中一个 BY_NAME，就不再执行 IMMEDIATE 兜底。
4. 没有 BY_NAME 命中时，派发当前 Bucket 中 Key 为空的 IMMEDIATE 规则。

配置解析中，DIRECT 依赖要求一个 source、至少一个 target；Trigger 仅支持 IMMEDIATE 和 BY_NAME。IMMEDIATE 不允许配置 key_name；BY_NAME 必须配置非空 key_name。

**注意：当前 main 源码仍然包含 DIRECT 依赖路径。** 本次需求没有要求删除它，因此阶段 3 的改造清单应以 main 实际代码为准，不能仅根据早期版本讨论推断 DIRECT 已不存在。

源码位置：

- [internal/engine/engine.go](../../internal/engine/engine.go)
- [internal/config/config.go](../../internal/config/config.go)
- [tests/engine/engine_test.go](../../tests/engine/engine_test.go)

### 3.3 Task 当前数据契约

当前 DataReadyEvent：

| 字段 | 类型 | 含义 |
|---|---|---|
| AppName | string | 数据所属 App |
| Bucket | string | 数据桶 |
| Key | string | 数据 Key |
| SessionID | string | 会话标识 |
| DataAddr | unsafe.Pointer | Data SDK 提供的数据入口地址 |

当前 TaskInvocation：

| 字段 | 类型 | 含义 |
|---|---|---|
| AppName | string | 目标函数所属 App |
| FuncName | string | 目标函数名 |
| SOName | string | 目标 SO 名 |
| DataAddr | unsafe.Pointer | 数据地址 |
| SessionID | string | 会话标识 |

当前 TaskPool 契约只有一个方法：

    type TaskPool interface {
        TryEnqueue(task TaskInvocation) EnqueueResult
    }

返回值：

- EnqueueAccepted：接收成功；
- EnqueueNoCapacity：当前无容量；
- EnqueueError：其他入队错误。

当前 TaskPool 契约没有 Task ID、池标识、空闲 Worker 查询、执行状态回报或完成确认方法。

Data SDK 对 DataAddr 及数据生命周期负责；调度模块在当前实现中只将地址从 Event 搬运到 Task，不读取业务数据。

### 3.4 当前 Local Router 准入链路

    router.submit(task)
      └── router.attempt(task)
            ├── probe.Read(domain, function)
            ├── resource.Evaluate(function.Resource, snapshot)
            └── pool.TryEnqueue(task)

当前资源判断包括：

- CPU 可用量；
- Memory 可用量；
- 按任务声明检查 GPU；
- 按任务声明检查 Disk；
- 按任务声明检查 Network。

资源满足后调用唯一 TaskPool 的 TryEnqueue。

如果 TaskPool 返回 EnqueueNoCapacity：

- delay_queue 未启用：记录 PROCESS_DISPATCH_REQUIRED 日志，不进行延时重试；
- delay_queue 已启用：进入进程内延时队列重试。

其他 Pool 错误记录 POOL_ERROR 并终止本次提交。

### 3.5 当前延时重试机制

internal/engine/router.go 当前实现：

- 一个进程内 pendingTask 最小堆；
- 一个 Router 后台重试 goroutine；
- 一个按最近到期任务设置的定时器；
- 延时任务每次重试都会重新执行资源采样/读取、资源 Evaluate 和 TryEnqueue；
- 第一次延迟时固定最终 deadline；
- 队列容量默认上限为 4096（Dependencies.DelayLimit 可覆盖）；
- 关闭 Runtime 时取消等待中的延时任务并记录日志。

它是**进程内、内存态的延时重试队列**，不是跨进程 Node Scheduler 待调度队列，也不具备持久化和异常恢复能力。

## 4. 当前资源采样机制核实

### 4.1 后台采样和任务准入是两个不同动作

当前 main 已有后台异步资源采样，但完整资源准入检查发生在 Task 提交时。

初始化时：

    Runtime.Init()
      └── probe.Warm()
            └── Linux.Warm()
                  └── sampleCache.startRefresh()
                        └── 后台 goroutine 周期更新资源快照

Task 提交时：

    router.attempt()
      └── probe.Read()
            └── 读取有效缓存 / 缓存过期时补采样
                  └── resource.Evaluate()

### 4.2 当前采样参数

来自 internal/resource/sample.go：

| 参数 | 当前值 | 含义 |
|---|---:|---|
| sampleInterval | 100 ms | 后台滚动采样间隔 |
| sampleMaxAge | 200 ms | 资源样本最大有效年龄 |
| maxRollingWindow | 150 ms | 滚动采样窗口允许的最大跨度 |

后台采样 Worker 首次采样后继续刷新。初始化 Warm 会等待首次采样尝试完成。sampleCache 会合并并发刷新，避免同一资源被多个并发请求重复采样。

### 4.3 当前 Linux 资源采样事实

| 资源 | 当前 main 行为 | 本次目标行为 |
|---|---|---|
| CPU | 后台周期采样；Read 使用有效快照，过期时补采样 | 继承后台采样并上报 |
| Memory | 与 CPU 共用基础快照后台采样 | 继承后台采样并上报 |
| Network | 当配置中存在 NetworkMbps 需求时，Warm 可启动网络后台采样；Read 也会按需读取/刷新 | 按本次需求调整为任务到达时按需采样并反馈 |
| Disk | Read 中按任务需求调用 statfs | 任务到达时按需采样 |
| GPU | Read 中按任务需求调用 GPU adapter | 任务到达时按需采样 |
| 四个协程池空闲 Worker | 当前没有此接口和采样 | 新增后台查询和上报 |

CPU/Memory 的 Linux 采样综合使用 procfs、进程 CPU affinity 和 cgroup v1/v2 限额信息。Disk 使用 statfs。Network 通过 /proc/net/dev 统计网卡收发计数并计算窗口带宽。GPU 通过集成方提供的 GPU adapter 获取可见设备信息。

### 4.4 资源接口的现状限制

当前 resource.Probe 只定义：

    Read(context.Context, config.Domain, contract.FunctionInfo) (Snapshot, error)

后台 Warm 并未进入 Probe 接口，而是 Runtime 对 Probe 做可选接口断言。因此：

- 当前资源读取接口和后台采样生命周期不是同一个显式契约；
- 当前没有资源快照主动上报机制；
- 当前没有进程身份、全局负载报告或负载过期通知；
- 当前没有四个协程池的空闲 Worker 数据。

本次应将“本地资源采样”和“负载上报”定义成可测试的明确协作边界。

## 5. 当前 Pool 接入现状

### 5.1 默认 Pool

internal/engine/pool.go 的 downstreamPool.TryEnqueue 直接调用根目录 mockpool.TryEnqueue。

mockpool/pool.go：

- 使用一个进程级 Go channel；
- 容量为 4；
- TryEnqueue 使用非阻塞 select；
- 队列满时立即返回 EnqueueNoCapacity；
- TryDequeue 供示例消费者出队。

它只是单进程 mock 队列，不是生产协程池，也不是 POSIX 共享内存队列。

### 5.2 第三方 Pool 的当前契约

当前 TaskPool 不支持：

- 四个 Pool 的注册/枚举；
- 查询指定 Pool 的空闲 Worker 数量；
- 根据 Pool ID 指定入队；
- Worker 开始执行/执行完成回报；
- Task ID 去重或任务状态确认。

因此，四个 Pool 的适配接口必须在阶段 2 与第三方团队对齐，不能直接假设现有 TryEnqueue 已经满足新需求。

## 6. 当前错误返回行为及关键差距

这是本次升级必须优先解决的接口问题。

当前 Runtime.Notify 的 dispatch 闭包调用 router.submit，但不接收其执行结果；router.submit 没有返回值；router.attempt 的结果只表示是否需要延时重试。

因此，当前 EventTriggerNotify 的返回错误主要覆盖：

- Runtime 未初始化或状态不允许；
- Event 参数非法；
- App 未注册；
- 来源函数标识不合法。

**当前有效事件在触发匹配和 Router 提交后，通常返回 nil；Pool 入队失败、资源不足、延时队列满等情况主要通过日志处理，不能沿原调用栈反馈给调用方。**

本次需求要求 Local Scheduler 写 Task Input 失败、有限重试耗尽后沿原调用链返回 EventTriggerNotify 调用方。因此需要在阶段 2/3 设计可返回的派发结果和错误传播路径。

此外，Trigger 可能 fan-out 到多个目标函数。一个 Event 产生多个 Task 时，如果其中部分 Task 已经本地入队或写入 Task Input，另一个 Task 写入失败，需要明确部分成功语义，不能把整个 Event 简单视为全成功或全失败。

## 7. 当前 Task 生命周期与可靠性缺口

当前 main：

- 没有 Task ID；
- 没有跨进程 Task 状态机；
- 没有 Queue Input/Output ACK；
- 没有目标进程接收确认；
- 没有执行开始/完成状态回报；
- 没有进程注册和心跳；
- 没有未完成 Task 的恢复机制；
- 延时任务只保存在 Router 进程内存中；
- Router.Close 会取消并清理 pending 延时任务；
- 不支持 Node Scheduler 或 Queue Process 异常恢复。

因此 At-least-once 不能只靠给 Task 增加 ID 实现。阶段 4 必须确定任务状态权威来源、队列确认时机、在途任务回收、执行租约/超时和重派规则。

## 8. 当前配置模型

app.json 当前顶层字段：

- app_name
- description
- version
- scheduler.delay_queue
- scheduler.resource_probe
- functions[]
- dependencies[]
- triggers[]

函数资源声明包括 CPU、Memory、GPU、Disk 和 Network。App 的 Function 索引以 AppName + SOName + FuncName 作为标识，允许同一 App 不同 SO 存在同名函数。

当前 App 配置承担应用级函数/触发/资源需求和延时队列配置；进程身份、四个池的实例信息、Node Scheduler 地址、共享队列配置和进程级负载采样参数尚未出现在现有 App 配置模型中。

阶段 3 需要判断哪些属于节点/进程部署配置，不能未经分析全部塞进 app.json。

## 9. 示例和测试现状

### 9.1 示例

examples/ 通过真实公共 API 调用 TriggerInit 和 EventTriggerNotify，使用模拟 SDK 保存批次，并通过 mockpool 出队模拟任务执行。

示例包含多个 App、DIRECT、BY_NAME、IMMEDIATE、跨 App 数据读取和完整数据驱动流程，但所有调度和消费均在一个进程中。

示例没有验证：

- 多个业务进程；
- Node Scheduler；
- Queue Process；
- POSIX 共享内存队列；
- Task Watcher；
- 跨进程 DataAddr 传递；
- 进程异常恢复。

### 9.2 现有测试覆盖

| 测试目录/文件 | 现有覆盖重点 |
|---|---|
| tests/config/ | app.json 严格解析、配置合法性和 Fuzz |
| tests/engine/engine_test.go | Runtime 初始化、App 发布、DIRECT、BY_NAME/IMMEDIATE 优先级、延时重试、关闭行为、公共结构静态契约 |
| tests/resource/linux_test.go | Linux CPU/Memory/cgroup、异常采样、并发快照、可选资源、后台采样、网络带宽精度 |
| tests/resource/windows_test.go | Windows 资源探测 |
| tests/mocke2e/config_routing_test.go | 100 个复杂配置路由场景 |
| tests/mocke2e/complex_flows_test.go | 100 个复杂数据驱动流程场景 |
| tests/mocke2e/scenarios_test.go | Mock Pool 场景和验收测试 |

现有测试没有覆盖跨进程调度和故障恢复，需要新增专门的多进程测试、队列一致性测试和故障注入测试。

### 9.3 构建环境

当前 main 的 go.mod 使用 Go 1.24.0，并指定 toolchain Go 1.24.13。CI 包含 Linux 和 Windows 构建/测试。

本次目标分支按需求限定 Linux + POSIX Shared Memory；不应为此修改 main 的 Windows 支持。

## 10. 继承、增强、新增初步清单

| 分类 | 模块/能力 | 依据 |
|---|---|---|
| 继承 | TriggerInit、EventTriggerNotify 主入口 | 当前公共 API 已稳定 |
| 继承 | App Registry、配置解析、Trigger 匹配、Task Builder | 当前 Runtime/Config 已实现 |
| 继承 | CPU/Memory 采样计算、cgroup 识别、Snapshot 缓存 | 当前 Resource 已实现 |
| 继承 | 资源需求 Evaluate | 当前 Resource 已实现 |
| 增强 | Task Router | 从单 Pool 入队扩展为四池本地选择和跨进程转发 |
| 增强 | Resource Sampler | 增加四个协程池空闲 Worker 后台采样 |
| 增强 | Resource Checker | 增加协程池空闲准入和目标进程二次准入 |
| 增强 | Task/错误契约 | 增加 Task ID、派发结果和异步失败状态 |
| 增强 | Resource reporting | 增加 IPC 核心负载上报 |
| 新增 | Node Scheduler | 全局负载、进程选择、待调度任务和恢复 |
| 新增 | Queue Process | POSIX SHM 队列管理 |
| 新增 | Task Input / Task Output | 跨进程 Task 传递 |
| 新增 | Task Watcher | 订阅并读取对应共享队列 |
| 新增 | Process Registry / Heartbeat | 进程注册和存活管理 |
| 新增 | Task ACK / Recovery | At-least-once 所需状态和确认 |
| 新增 | 多进程 E2E / 故障注入测试 | 验证跨进程流程 |

## 11. 阶段 1 发现的关键设计约束

1. **错误传播必须改造**：当前 Notify/submit 不返回 Router 派发结果，无法满足 Task Input 写入失败向上游同步返回的要求。
2. **四池接口必须扩展**：当前 TaskPool 是单实例、单 TryEnqueue 方法，没有空闲 Worker 查询。
3. **采样与上报必须拆分**：当前 Probe 负责本地 Read/Warm，没有 IPC 上报。
4. **网络采样时机需要调整**：当前 Linux Warm 在配置存在 NetworkMbps 时可启动后台网络采样；新需求要求非核心资源按任务到达时按需采样。
5. **Task 可靠性机制从零补齐**：当前无 Task ID、ACK、进程状态或异常恢复。
6. **共享队列必须是新增子系统**：mockpool 的 Go channel 不能作为跨进程队列复用。
7. **DataAddr 保持 Data SDK 所有权**：调度模块只做不透明透传；阶段 2 需把当前 unsafe.Pointer 公共类型与 Data SDK 的跨进程地址表示/序列化契约对齐，不自行解释地址。
8. **App 配置与进程配置分层**：不能默认把 Node/Queue/进程身份配置放入 app.json。
9. **保留 main 的现有触发语义**：当前 main 仍实现 DIRECT，且 BY_NAME 命中优先于 IMMEDIATE 兜底。

## 12. 阶段 1 结论

main 分支提供了可复用的单进程 Local Scheduler 核心：App Registry、Trigger、Task 构建、CPU/Memory 采样和本地资源准入。

本次升级不是从零重写 Local Scheduler，而是围绕当前 Local Scheduler 增加四池资源视图、跨进程 Task 转发/接收及错误反馈；同时新增 Node Scheduler、Queue Process、共享队列、全局负载、进程生命周期和任务恢复能力。

**阶段 1 完成。下一阶段：与第三方 Task Coroutine Pool、Data SDK、上游 API 和 IPC/Queue 使用方对齐接口边界。**
