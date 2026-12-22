# V1.4.2 Business Runtime 详细软件设计

- 版本：V1.4.2
- 文档状态：详细设计草案，待评审
- 代码基线：V1.4.1-hardening
- 用户 ABI：02-用户开发契约与SO-ABI详细设计.md
- IPC 协议：03-IPC通信协议详细设计.md

## 1. 设计目标

Business Runtime 是业务函数的执行面。它负责：

1. 启动 Runtime 并通过 IPC 注册到 Node Scheduler。
2. 周期采集 CPU/MEM/Queue 等资源并上报。
3. 通过 UDS 接收 Node Scheduler 下发的 Task。
4. 校验 Task 身份、目标 Runtime、截止时间和 SO SHA256。
5. 对 TaskID 做幂等处理，执行本地队列准入。
6. Worker 从队列领取 Task，加载 SO 并查找 FuncHandler。
7. 为每次函数执行注入 DataSDK。
8. 执行函数并上报 Task 状态。
9. 通过 Data SDK IPC Client 调用 Data Pool Put/Get。
10. 通过 Actor Adapter 接收 Message，Gob 解码后调用 Actor.OnMessage。

Runtime 不读取 app.json 的业务映射，不构建 Event，不进行跨 Runtime 目标选择，也不保存业务对象本体。

## 2. 模块划分

```text
internal/runtime/
├── manager/
│   ├── runtime.go          # Runtime 生命周期、资源采集、状态
│   └── identity.go         # RuntimeIdentity
├── registration/
│   └── client.go           # REGISTER_RUNTIME / RETIRE_RUNTIME
├── receiver/
│   ├── server.go           # runtime.sock
│   ├── dispatch.go         # TASK_DISPATCH / TASK_RESOLVE
│   └── validate.go         # TaskEnvelope 校验
├── taskqueue/
│   ├── queue.go            # 有界 Task Queue
│   └── records.go          # TaskID -> TaskEnvelope
├── workerpool/
│   ├── worker.go           # Task 领取、执行、状态
│   └── status.go           # 状态上报
├── pluginloader/
│   ├── loader.go           # 固定目录 plugin.Open / Lookup
│   └── cache.go            # Plugin/Symbol 缓存
├── actor/
│   ├── adapter.go          # Actor Adapter
│   ├── registry.go         # 本地 Actor 回调表
│   ├── message.go          # MESSAGE_DELIVER
│   └── gob.go              # Gob Decode 和类型检查
└── sdkclient/
    └── datapool.go         # Data Pool UDS Client

pkg/taskapi/
├── types.go
├── datasdk.go
├── handlers.go
└── errors.go
```

## 3. Runtime 启动流程

### 3.1 初始化顺序

1. 加载 Runtime 环境配置。
2. 初始化日志、资源 Probe、Resource Policy。
3. 创建本地 Task Queue 和 Worker 状态表。
4. 创建 Data Pool UDS Client。
5. 创建 Node UDS Client。
6. 创建 runtime.sock Server。
7. 启动 Worker Pool。
8. 首次采集本地资源。
9. 发送 REGISTER_RUNTIME。
10. 获得 RuntimeIdentity 和资源上报周期。
11. 开始周期资源上报。
12. 完成 Data Pool/Node IPC 健康检查后进入 Ready。

Runtime 启动不需要 MinIO、SO 下载缓存、HTTP Service 或 app.json。

### 3.2 Ready 条件

- runtime.sock 创建成功。
- Data Pool IPC 连接成功。
- Node IPC 注册成功。
- 首次资源采样成功。
- RuntimeIdentity 有效。
- Task Queue、Worker Pool 正常。
- SO 目录挂载可读。

Node 不可用或 Data Pool 不可用时，Runtime 不 Ready；连接恢复后按策略重新注册或恢复 IPC 连接。

## 4. Runtime 身份

### 4.1 RuntimeIdentity

继续沿用框架内部身份：

```go
type RuntimeIdentity struct {
    SchedulerEpoch string
    ProcessID      string
    RuntimeID      string
}
```

- SchedulerEpoch 由 Node Scheduler 启动时生成。
- ProcessID 是 Node 在 Runtime 注册时分配的业务进程 ID，同时作为 taskapi.PID.ProcessID；不使用容器内可能重复的裸 Linux PID 作为跨 Pod 路由键。
- RuntimeID 是 Runtime 实例逻辑名称。
- RuntimeIdentity 不暴露给业务函数。
- Node 重启后 SchedulerEpoch 改变，旧身份失效，Runtime 必须重新注册。

### 4.2 Runtime 注册

Runtime 向 node.sock 发送 REGISTER_RUNTIME：

```go
type RegisterRuntimeRequest struct {
    RuntimeID string
    Endpoint  string
    Platform  Platform
    Workers   int
    QueueSize int
}
```

Node 返回 RuntimeIdentity、ReportInterval 和协议代际。Node 保存 Runtime Socket 地址，用于后续 Task Dispatch。

Endpoint 使用共享 HostPath 下的 UDS 路径，不使用 Pod IP 或 HTTP URL。

## 5. Task Receiver

### 5.1 接收流程

```mermaid
sequenceDiagram
    participant NS as Node Scheduler
    participant RX as Task Receiver
    participant RM as Runtime Manager
    participant Q as Task Queue
    NS->>RX: TASK_DISPATCH(TaskEnvelope)
    RX->>RX: Frame / Envelope Decode
    RX->>RX: 校验 Epoch / Target / Deadline / ABI
    RX->>RM: Receive(TaskEnvelope)
    RM->>RM: TaskID 幂等检查
    RM->>RM: 本地资源和队列准入
    RM->>Q: Offer(TaskID)
    Q-->>RM: Accepted
    RM-->>RX: QUEUED / Accepted=true
    RX-->>NS: TASK_ACK
```

### 5.2 校验项

- TaskID 非空。
- AppName 非空。
- Task.SoName 与 Artifact Descriptor 一致。
- Task.FuncName 非空且符合导出符号规则。
- Task.Pid 非空。
- Objs 中每个 ObjRef 非空且 Type 合法。
- Target RuntimeIdentity 与当前进程身份一致。
- SchedulerEpoch 一致。
- Deadline 未过期。
- SO SHA256 格式合法。
- Resource Demand 大于零。
- 协议版本受支持。

### 5.3 幂等

Runtime 为 TaskID 保存 Active/History 记录：

- 第一次收到：执行校验和准入。
- 同 TaskID、相同目标和相同关键字段：返回已有结果，不重复入队。
- 同 TaskID 但字段冲突：返回 TASK_ID_CONFLICT。
- 已经 SUCCEEDED/FAILED：返回终态记录。
- Task Resolve 只查询，不重新执行、不重新入队。

保留 V1.4.1 active/history 双表和有界历史清理思想。

## 6. Task Queue

### 6.1 队列设计

保留 V1.4.1 的有界 Channel Queue 思路，但 Queue 只保存 TaskID：

```go
type Queue chan string

func (q Queue) Offer(id string) bool
func (q Queue) Take(ctx context.Context) (string, bool)
```

Runtime Manager 通过 TaskID 在 Active Map 中找到完整 TaskEnvelope。

这样可避免 Channel 中重复保存大型 Task 结构，也便于 Resolve 和状态更新。

### 6.2 队列准入

接收 Task 时：

1. 检查 Runtime Ready。
2. 检查资源视图新鲜度。
3. 计算 Active Task 占用。
4. 检查 CPU/MEM 余量。
5. 检查 Queue Capacity。
6. 检查 Active/History 数量上限。
7. Queue Offer 成功后返回 Accepted=true。
8. Queue 满时返回 REJECTED / QUEUE_FULL。

Task ACK 只有在 Offer 成功后才可以标记 QUEUED/Accepted=true。

## 7. Worker Pool

### 7.1 Worker 执行步骤

1. Worker 从 Queue 获取 TaskID。
2. 从 Runtime Active Map Claim Task。
3. 状态更新为 PREPARING。
4. Plugin Loader 加载 SO 并查找 FuncHandler。
5. 创建绑定 Task.Context、AppName 和 PID 的 DataSDK。
6. 状态更新为 RUNNING。
7. 调用用户函数。
8. 捕获 panic。
9. 根据返回结果更新 SUCCEEDED/FAILED。
10. 向 Node 上报 DispatchResult。
11. Runtime Resource Snapshot 同步反映 Active Task 状态。

### 7.2 用户函数调用

```go
func (w *Worker) execute(ctx context.Context, env TaskEnvelope) {
    handler, err := w.Loader.Load(&env)
    if err != nil {
        w.fail(env, err)
        return
    }

    sdk := w.SDKFactory.New(
        ctx,
        env.AppName,
        env.Task.Pid,
    )

    err = handler(env.Task, sdk)
    if err != nil {
        w.fail(env, err)
        return
    }

    w.succeed(env)
}
```

其中 Loader 返回的 FuncHandler 必须严格匹配 taskapi.FuncHandler。SDKFactory 是 Runtime 内部装配，不暴露给业务。

### 7.3 Put NotifyError 处理

业务函数必须区分：

- Put 未提交：零值 ObjRef + 普通错误，Task 应失败。
- Put 已提交但 Event 通知暂未确认：有效 ObjRef + NotifyError。业务代码不得重复 Put，应按“已提交、框架正在重试通知”处理，不应直接把 NotifyError 作为 Task 失败返回。

Data Pool 最终是否成功投递由 Event Delivery Manager 管理。Task 成功表示业务函数按契约完成，不代表所有下游 Task 已经执行。

## 8. Plugin Loader

### 8.1 固定目录加载

V1.4.1 Plugin Loader 在本地缓存目录查找 SHA 文件，缺失时从 MinIO 下载。V1.4.2 改为直接从只读 SO_DIR 加载：

```text
SO_DIR/libvoicetask.so
```

不再包含 Store.Get、下载、缓存文件写入和 MinIO 依赖。

### 8.2 Load 流程

1. 根据 Task.SoName 在 SO_DIR 中定位文件。
2. 对路径做目录穿越检查。
3. 校验文件存在且可读。
4. 读取文件大小和 SHA256。
5. 与 TaskEnvelope.ArtifactSHA256 比较。
6. 校验 ELF、GOOS/GOARCH 和 ABI。
7. 根据 SHA256 获取 Plugin Cache。
8. 首次加载时 plugin.Open(path)。
9. Lookup FuncName。
10. 将符号断言为 taskapi.FuncHandler。
11. 缓存 Plugin 和 FuncHandler。

### 8.3 缓存结构

```go
type PluginEntry struct {
    Plugin *plugin.Plugin
    Funcs  map[string]taskapi.FuncHandler
}
```

Cache Key 使用 SHA256。SO 文件只读，进程运行期间不支持热替换。新 SO 必须更换进程或重启 Runtime。

### 8.4 SO 校验

Runtime 在首次加载时复核 SHA256，避免 Node 校验后文件被替换。若哈希不一致，返回 ARTIFACT_CORRUPTED，不执行函数。

## 9. Data SDK Client

### 9.1 绑定上下文

Runtime 为每个 Task 创建独立 DataSDK 实例：

- AppName 来自 TaskEnvelope。
- PID 来自 Task.Pid。
- Context 来自 Task 执行 Context。
- IPC Client 指向 datapool.sock。
- 操作超时来自 Runtime 配置。

不同 Task 不能共享带不同 PID/AppName 上下文的 DataSDK 实例。

### 9.2 Put/Get

Put：

1. 识别具名 struct 类型。
2. JSON Marshal。
3. 发送 PUT_OBJECT。
4. 接收 ObjRef/NotifyError。
5. 返回业务函数。

Get：

1. 校验 ObjRef 和 dst。
2. 发送 GET_OBJECT。
3. 接收对象字节。
4. JSON Unmarshal 到 dst。
5. 返回业务函数。

SDK 不提供 Bucket、Key、Options 或共享内存地址。

## 10. Actor Adapter（Business Runtime 进程内组件）

### 10.1 目标与部署约束

Actor Adapter 固定运行在 Business Runtime 业务进程内，且与业务进程位于同一个 Pod。V1.4.2 不支持 Actor 独立进程、独立 Pod 或独立 Socket。

Actor Adapter 负责将 Runtime 收到的 MessageWire 转换成业务可识别的 taskapi.Message，并调用本进程的 Actor.OnMessage。它复用 Runtime 的 ProcessID、RuntimeIdentity、UDS 连接和进程生命周期。

### 10.2 初始化与身份

1. Business Runtime 启动并向 Node 发送 REGISTER_RUNTIME。
2. Node 在 RuntimeIdentity 中分配 ProcessID。
3. Runtime 将该 ProcessID 包装为 taskapi.PID，供本进程 Actor Adapter 和 Actor DataSDK 使用。
4. Actor Adapter 在 Runtime 内注册本地 Actor Handler。
5. Actor Adapter 创建绑定 AppName 和当前进程 PID 的 DataSDK。
6. 不发送 REGISTER_ACTOR 或 ACTOR_HEARTBEAT；进程状态由 Runtime 注册、心跳和注销统一管理。

### 10.3 Message 接收流程

```mermaid
sequenceDiagram
    participant NS as Node Scheduler
    participant RT as Business Runtime
    participant AA as In-process Actor Adapter
    participant G as Gob Decoder
    participant A as User Actor

    NS->>RT: MESSAGE_DELIVER(MessageWire, PID)
    RT->>RT: Validate PID == RuntimeIdentity.ProcessID
    RT->>AA: Dispatch to local Actor Adapter
    AA->>AA: MessageID Dedup
    AA->>G: Decode MsgGob
    G-->>AA: concrete Message type
    AA->>AA: Build taskapi.Message
    AA->>A: OnMessage(Message)
    A-->>AA: return
    AA-->>RT: Message result
    RT->>NS: MESSAGE_ACK
```

### 10.4 Gob 解码

- Business Runtime 启动时导入业务消息公共包。
- 公共包 init 注册 Gob 类型。
- 解码失败返回 GOB_DECODE_ERROR。
- 解码后恢复具体指针类型，例如 *ResultNotify。
- 不将 Msg 转换为 map[string]any。

### 10.5 幂等和 ACK

- MessageID 首次到达时执行。
- 重复 MessageID 若已有完成记录，直接返回原 ACK。
- 同 MessageID 正在执行时，不并发执行第二次。
- OnMessage 正常返回后，Runtime 返回成功 ACK。
- Panic 时由 Runtime/Adapter 捕获并返回失败 ACK。
- 因为 OnMessage 无 error 返回值，业务内部错误必须由业务逻辑自行记录；ACK 仅表示调用正常返回，不保证业务副作用持久化。
- 去重表仅驻留内存，不承诺进程崩溃后的 exactly-once。

## 11. 资源采集和上报

### 11.1 保留 V1.4.1

保留：

- Linux Resource Probe。
- 100ms 初始采样周期。
- CPU/MEM 使用量采集。
- Runtime Queue 使用量统计。
- Worker Busy 数量。
- Active Task 状态快照。
- Snapshot Sequence。
- Runtime Register/Report/Retire 生命周期。

### 11.2 RESOURCE_REPORT

Runtime 通过 node.sock 上报 Snapshot。Node 验证：

- RuntimeIdentity。
- SchedulerEpoch。
- Sequence 单调递增。
- Timestamp 合法。
- 资源快照新鲜度。
- Active Task 与当前 Runtime 一致。

资源上报不通过 Data Pool，也不通过 Task Dispatch Socket。

## 12. Runtime 状态机

```mermaid
stateDiagram-v2
    [*] --> STARTING
    STARTING --> REGISTERING: 本地初始化成功
    REGISTERING --> READY: Node 注册成功且资源有效
    REGISTERING --> STOPPED: 注册失败/启动失败
    READY --> DEGRADED: 资源采样或 IPC 异常
    DEGRADED --> READY: 连接恢复且资源有效
    READY --> DRAINING: 收到关闭信号
    DEGRADED --> DRAINING: 收到关闭信号
    DRAINING --> STOPPED: Active Task 结算
    STOPPED --> [*]
```

### 12.1 READY

- 接收 Task。
- 接收 Message，并转交进程内 Actor Adapter。
- 正常资源上报。

### 12.2 DEGRADED

- 不再接收新 Task。
- 已运行 Task 尽可能继续执行。
- 重连 Node/Data Pool。
- 恢复资源上报后回到 READY。

### 12.3 DRAINING

1. 停止新 Task 准入。
2. 向 Node 发送 RETIRE_RUNTIME(drain)。
3. 等待 Active Task 终态。
4. 持续上报状态。
5. 结束后发送 RETIRE_RUNTIME(unregister)。
6. 关闭 Socket 和 Data SDK Client。

## 13. V1.4.1 源码改造映射

| V1.4.1 源码 | 当前职责 | V1.4.2 改造 |
|---|---|---|
| internal/runtime/manager/runtime.go | Runtime 注册、资源采集、Active/History、Drain | 保留主体，替换 NodeClient 为 UDS IPC |
| internal/runtime/taskqueue/queue.go | 有界 TaskID Queue | 原样复用 |
| internal/runtime/workerpool/worker.go | Claim、Loader、SDK、执行和状态 | 改为新 Task ABI 和 DataSDK |
| internal/platform/pluginloader/loader.go | MinIO 下载、SHA 校验、plugin.Open/Lookup | 删除 Store 下载，使用固定 SO_DIR 和新 FuncHandler |
| internal/runtime/controlpool/control.go | 控制池接收消息并 Put Bucket/Key | 改为 Actor Adapter；删除旧 Bucket/Key 写入 |
| internal/adapter/datapool | HTTP Data Pool Client | 替换为 UDS Data SDK Client |
| internal/communication/http/runtime.go | HTTP Register/Report/Dispatch/Resolve | 替换为 UDS Runtime/Node Client |
| cmd/business-runtime/main.go | HTTP、MinIO、Mock SDK 装配 | 改为 IPC、DataSDK、固定 SO 目录和 Actor Adapter 装配 |

## 14. 配置参数

保留 V1.4.1：

| 配置 | 默认值 | 用途 |
|---|---:|---|
| TASK_QUEUE_CAPACITY | 32 | 本地 Task Queue |
| Worker 数 | 2（当前入口默认） | 执行并发 |
| 资源采样周期 | 100ms | 资源采集 |
| 资源视图有效期 | 200ms | Node 判定资源是否新鲜 |

新增待评审：

- RUNTIME_SOCKET_PATH
- DATAPOOL_SOCKET_PATH
- NODE_SOCKET_PATH
- RUNTIME_ID
- SO_DIR
- SDK_OPERATION_TIMEOUT
- MAX_ACTIVE_TASKS
- MAX_TASK_HISTORY
- MESSAGE_DEDUP_TTL
- ACTOR_HEARTBEAT_INTERVAL
- ACTOR_LEASE_TIMEOUT

## 15. 测试与验收

| 编号 | 测试 | 验收条件 |
|---|---|---|
| RT-01 | Runtime 启动注册 | 获得有效 RuntimeIdentity |
| RT-02 | Node Epoch 变化 | Runtime 重新注册 |
| RT-03 | 资源上报 | Node 视图正确更新 |
| RT-04 | Task 合法下发 | 入队并 ACK |
| RT-05 | Task Queue 满 | REJECTED/QUEUE_FULL |
| RT-06 | TaskID 重复 | 不重复入队 |
| RT-07 | Task Resolve | 返回原任务状态，不重复执行 |
| RT-08 | SO 固定目录加载 | plugin.Open 成功 |
| RT-09 | SHA256 不一致 | 拒绝执行 |
| RT-10 | 函数符号不存在 | FUNCTION_NOT_FOUND |
| RT-11 | 函数 ABI 错误 | INVALID_FUNCTION_ABI |
| RT-12 | DataSDK Put/Get | 对象读写成功 |
| RT-13 | NotifyError | 不重复 Put，Task 不误判为未提交 |
| RT-14 | Worker Panic | Task FAILED |
| RT-15 | Message Gob Decode | 恢复具体消息类型 |
| RT-16 | Actor OnMessage | 调用正确 Actor |
| RT-17 | MessageID 重复 | 不重复调用 |
| RT-18 | Runtime 进程注销/Lease 失效 | 对应 PID 不再路由 |
| RT-19 | Drain | 停止准入并结算 Active Task |
| RT-20 | Runtime/Data Pool 断连 | 不错误宣告 READY |

## 16. 待评审问题

1. Actor 与 Runtime 同进程作为首个样例的部署方式是否满足业务代码运行模型。
2. Actor PID 的粒度：每个业务进程一个，还是每个 Actor 实例一个。
3. Message ACK 是否需要额外区分“调用正常返回”和“业务处理成功”。
4. Worker 数量是否保持 2，是否改为配置项。
5. SDK Operation Timeout 和 Task 执行超时的边界。
6. Runtime 断连期间已接收 Task 的处理策略。
7. Actor Message 待投递队列的容量、TTL 和重试上限。
8. Task Owner Lease 的续期机制。
