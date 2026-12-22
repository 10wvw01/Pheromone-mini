# V1.5.0 Node Scheduler 详细软件设计

- 版本：V1.5.0
- 文档状态：详细设计冻结版（实现阶段核对项见文末）
- 代码基线：V1.4.1-hardening
- 上层接口：用户开发契约 V1.0
- 通信协议：03-IPC通信协议详细设计.md

## 1. 设计目标

Node Scheduler 是 V1.5.0 的调度控制面，负责：

1. 从宿主机固定目录读取唯一 app.json。
2. 从宿主机固定 SO 目录校验业务制品。
3. 通过 UDS 订阅 Data Pool 的 Event。
4. 根据 Event Category/Type 匹配 Task 函数或 MessageBuilder。
5. 创建内部 TaskEnvelope / MessageEnvelope。
6. 在 Event ACK 前为下游 Task/Message 建立对象引用。
7. 对 Task 执行资源准入、候选 Runtime 筛选、目标评分和 IPC Dispatch。
8. 管理 Runtime 注册、资源视图、Task 状态、超时和幂等。
9. 根据 PID 将 Message 投递给 Actor Adapter。

Node Scheduler 不存储业务对象本体，不负责业务对象序列化，不直接访问共享内存 Arena，也不负责执行 Task 函数。

## 2. 模块划分

```text
internal/node/
├── config/
│   ├── loader.go             # app.json 读取和严格解析
│   ├── schema.go             # 配置结构体和 Schema 校验
│   └── digest.go             # 配置 SHA256
├── registry/
│   ├── app.go                # 单一 App 注册视图
│   └── snapshot.go           # 不可变配置快照
├── artifact/
│   ├── local.go              # 固定目录 SO 校验
│   ├── elf.go                # ELF/架构校验
│   └── digest.go             # SHA256 和制品描述
├── trigger/
│   ├── event_index.go        # Event -> Function 规则索引
│   └── matcher.go            # Event 匹配与 Task 构建
├── message/
│   ├── index.go              # Event -> MessageBuilder 索引
│   ├── builder.go            # MessageBuilder 加载和调用
│   ├── gob.go                # Message.Msg Gob 编码
│   └── router.go             # PID -> Runtime Endpoint
├── eventconsumer/
│   ├── consumer.go           # 有界 Event 消费
│   ├── source.go             # Data Pool UDS Subscription
│   ├── ack.go                # Event ACK
├── scheduler/
│   ├── schedule.go           # 资源准入、目标选择和下发
│   └── reconcile.go          # UNKNOWN Dispatch 对账
├── noderesource/
│   └── ledger.go             # Runtime 资源账本
├── taskstate/
│   ├── state.go              # Task 状态合并
│   └── owner.go              # Task 对象引用结算
└── ipc/
    ├── server.go             # node.sock
    ├── runtime.go            # Runtime 注册/资源/状态
    └── datapool.go           # Data Pool Client
```

包名可结合 V1.4.1 现有目录逐步调整，模块职责和接口方向不应改变。

## 3. 配置加载与 App Registry

### 3.1 配置来源

Node Scheduler 通过环境变量指定：

- APP_CONFIG_PATH：app.json 绝对路径。
- SO_DIR：业务 SO 固定目录。
- IPC_DIR：UDS Socket 根目录。
- DATAPOOL_SOCKET：Data Pool Socket。
- NODE_SOCKET：Node 自身 Socket。

app.json 不通过 HTTP 上传，不写入 MinIO，也不在 Node 内持久化副本。

### 3.2 加载流程

1. 读取 app.json 原始字节。
2. 计算 SHA256。
3. 使用严格 JSON Decoder 解析。
4. 拒绝未知字段、尾随 JSON 和非法类型。
5. 校验 app_name、objects、functions、messages。
6. 检查对象类型和函数名唯一性。
7. 检查 Event Category 和触发关系。
8. 校验所有 SO 文件名。
9. 构建完整 AppSnapshot；不构建事件索引表。
10. 只有全部校验成功后才原子安装快照。

Node Scheduler 启动阶段不允许先安装部分配置再逐项补齐。

### 3.3 配置结构

```go
type AppSnapshot struct {
    AppName      string
    ConfigSHA256 string
    Functions    []FunctionDefinition
    Messages     []MessageDefinition
    Artifacts    map[string]ArtifactDescriptor
}
```

配置快照安装后只读。Event Consumer 和 Scheduler 通过原子指针读取同一代快照，避免运行中配置对象被并发修改。

### 3.4 Ready 门禁

Node Scheduler 必须满足以下条件才进入 Ready：

- app.json 解析和 Schema 校验成功。
- 所有配置引用的 SO 均存在。
- 所有 SO 的 ELF、架构、SHA256 和 ABI 检查成功。
- Data Pool IPC 连接成功。
- 双方 app.json SHA256 一致。
- Event Subscription 已完成握手。
- Node IPC Server 已启动。

Runtime 是否全部 Ready 单独统计；如果没有任何 READY Runtime，Node 可以保持控制面 Ready，但业务执行面应报告无可调度目标。

## 4. Artifact Manager

### 4.1 职责

V1.4.1 的 Artifact Manager 通过 MinIO 上传和读取 SO。V1.5.0 改为固定目录本地制品管理：

```text
SO_DIR/
├── libvoicetask.so
├── libsession.so
└── libresult.so
```

### 4.2 制品描述

```go
type ArtifactDescriptor struct {
    SOName      string
    Path        string
    SHA256      string
    Size        int64
    ABI         string
    GoVersion   string
    GOOS        string
    GOARCH      string
}
```

### 4.3 校验流程

对 app.json 中每个不同的 so_name：

1. 确保名称为安全文件名，不允许绝对路径和目录穿越。
2. 确保文件存在且为普通文件。
3. 确保文件大小在上限内。
4. 计算 SHA256。
5. 解析 ELF Header。
6. 检查 ELF 类型为 ET_DYN。
7. 检查 Machine 与当前 Node 平台一致。
8. 记录文件路径、大小、SHA256 和平台 ABI。
9. 通过 Plugin Loader 预加载或符号检查 MessageBuilder。

Node Scheduler 不复制 SO 文件，不向 Runtime 发送 SO 字节。

### 4.4 Node 与 Runtime 一致性

Node 在 TaskEnvelope 中携带 SOName、SHA256 和 ABI 标识。Runtime 首次加载时重新读取文件并计算 SHA256，必须与 TaskEnvelope 一致。共享目录只读挂载可减少运行期间制品变化风险。

同一个 SO 可同时包含 Task 函数和 MessageBuilder；Node 只需要 Lookup messages 中配置的函数，Runtime 只需要 Lookup functions 中配置的函数。

## 5. 触发规则配置与直接匹配

Node Scheduler 不建立事件复合匹配键或额外事件索引表。配置快照保留 app.json 中的 functions、messages 原始规则；收到 Event 后直接遍历对应规则并比较字段。

```go
type TriggerEventDefinition struct {
    Category string
    Type     string
}

type FunctionDefinition struct {
    SOName        string
    FuncName      string
    Resource      ResourceDemand
    TriggerEvents []TriggerEventDefinition
}

type MessageDefinition struct {
    SOName        string
    FuncName      string
    AttachObjs    bool
    TriggerEvents []TriggerEventDefinition
}
```

匹配规则：

- Event.AppName 必须先与当前 AppSnapshot.AppName 一致；V1.5.0 的 app.json 描述单个 App。
- Task 路径只处理 Category=task，直接遍历 AppSnapshot.Functions，比较每个 definition.TriggerEvents 中的 Category 和 Type。
- Message 路径只处理 Category=actor，直接遍历 AppSnapshot.Messages，比较每个 definition.TriggerEvents 中的 Category 和 Type。
- 同一 Function/MessageDefinition 的 trigger_events 中，即使存在多个匹配项，对同一个 Event 也只生成一个对应工作项；匹配到后结束该 definition 的内层遍历。
- 一个 Event 可以匹配多个不同 Function 或 MessageDefinition；每个匹配定义分别生成一个工作项。
- 直接比较配置字段，不构造复合 Key，不计算 Hash，不维护额外索引或去重结构。
- AppSnapshot 安装后只读；配置变更时整体构建并原子替换快照。

直接匹配的核心逻辑如下：

```go
func hasMatchingTrigger(event taskapi.Event, triggers []TriggerEventDefinition) bool {
    for _, trigger := range triggers {
        if trigger.Category == event.Category && trigger.Type == event.Type {
            return true
        }
    }
    return false
}
```

Task Trigger Manager 和 Message Manager 分别遍历 Functions、Messages，并调用上述字段比较逻辑。Event.AppName 在进入匹配流程前与 AppSnapshot.AppName 校验一次，不参与每条 trigger_events 的比较。

该方式以当前单 App 配置规模和 Event 串行处理为前提，直接遍历 app.json 规则即可满足样机需求；V1.5.0 不引入额外匹配索引。

## 6. Event Consumer

### 6.1 职责

Event Consumer 通过 Data Pool UDS 长连接接收 EVENT_NOTIFY，负责：

- Event 协议校验。
- AppName、PoolEpoch 和 ObjRef 有效性校验。
- 串行处理 Event，不维护事件去重表。
- 根据 Category 分派 Task 或 Message 处理路径。
- 当前版本最大并发 Event 数固定为 1。
- 在成功创建下游工作项并完成对象 Retain 后发送 EVENT_ACK。
- 实施有界队列和背压。

### 6.2 消费流水线

```mermaid
flowchart TD
  A["Data Pool EVENT_NOTIFY"] --> B["Frame / Envelope 解码"]
  B --> C["Event 字段校验"]
  C --> D{"Category"}
  D -->|task| F["Task Trigger Match"]
  D -->|actor| G["Message Match + Builder"]
  F --> H["Task Object Retain"]
  G --> I["Message Object Retain"]
  H --> J["Task Staging Queue"]
  I --> K["Message Staging Queue"]
  J --> L["EVENT_ACK"]
  K --> L
  L --> M["后续异步调度/投递"]
```

### 6.3 Event ACK 前置条件

Event ACK 不能在刚收到 Frame 时立即发送。必须完成：

1. Event 格式校验。
2. 规则匹配。
3. Task/Message 工作项构建。
4. 下游 staging 队列容量预留。
5. 对需要的 ObjRef 执行 OBJECT_RETAIN。
6. 工作项进入 staging 队列.

任何步骤失败且尚未完成可靠入队时，不发送 EVENT_ACK。部分 Retain 必须回滚。收到 ACK 后 Data Pool 才释放 Event 自身持有的 Owner。

### 6.4 串行 Event 处理

- 当前场景按串行方式处理 Event，Event Consumer 同一时刻只处理一个 EVENT_NOTIFY。
- 当前一次 Put 只产生一个 Event，Event 直接携带唯一 ObjRef；EVENT_ACK 回传该 ObjRef，用于关联当前待确认通知。
- 不设置独立事件标识，不维护 Event 去重表，也不根据 ObjRef 判断事件是否曾经处理过。
- Data Pool 不自动重投未确认 Event，因此 Node 不需要通过事件去重处理 ACK 丢失后的重复通知。

### 6.5 背压

- MaxInflightEvents 达到上限后暂停读取 Event。
- Task/Message staging 队列满时不 ACK。
- Data Pool 等待 ACK 超时后返回 NotifyError，不自动重投 Event。
- 不允许 Event Consumer 将无限量 Event 缓存在 Go Channel 或 Slice。
- 匹配和构建的并发上限与下发并发上限分别控制。

## 7. Task Trigger Manager

### 7.1 匹配

输入为 taskapi.Event 和当前 AppSnapshot。

1. 校验 Event.AppName 与 AppSnapshot.AppName 一致。
2. Event.Category 必须为 task。
3. 直接遍历 AppSnapshot.Functions。
4. 对每个 FunctionDefinition，遍历其 TriggerEvents；当 TriggerEvent.Category == Event.Category 且 TriggerEvent.Type == Event.Type 时，将该 FunctionDefinition 加入匹配结果，并停止检查该定义的其他 TriggerEvents。
5. 匹配结果为零条时，计入 missed 统计；匹配多个 FunctionDefinition 时，每个定义生成一个独立 Task。

### 7.2 Task 构建

```go
type TaskEnvelope struct {
    TaskID      string
    AppName     string
    Task        taskapi.Task
    Artifact    ArtifactDescriptor
    Resource    ResourceDemand
    DeadlineNS  int64
    Target      RuntimeIdentity
    Revision    uint64
    Trace       TraceContext
}
```

Task 构建规则：

- TaskID 由 Node 生成。
- Task.SoName / FuncName 来自 FunctionDefinition。
- Task.Objs 从 Event.Objs 复制。
- Task.Pid 从 Event.Pid 原样继承。
- AppName 作为内部元数据保留；Event 的关联对象通过 Task.Objs 保留。
- Resource 来自 app.json functions.resource。
- Artifact 来自 Node 启动时构建的制品索引。
- Target 在资源调度阶段确定。
- Deadline 在调度阶段生成。

### 7.3 多函数匹配

一个 Event 匹配 N 个函数时：

1. 创建 N 个 TaskID。
2. 每个 Task 对同一 ObjRef 建立自己的 Task Owner。
3. 所有 Task 成功进入 staging 后才 ACK Event。
4. 每个 Task 独立准入、目标选择、下发和结算。
5. 任一 Task 失败不影响其他 Task 的独立状态。
6. 每个 Task 进入终态后释放自身对象 Owner。

## 8. Message Manager

### 8.1 匹配与构建

1. Event Category 必须为 actor。
2. 校验 Event.AppName 与 AppSnapshot.AppName 一致。
3. 遍历 AppSnapshot.Messages，比较每个 MessageDefinition.TriggerEvents 的 Category 和 Type；同一个定义匹配后只生成一个 Message。
4. 匹配结果为零条时，计入 missed 统计；匹配多个定义时分别构建 Message。
5. 从固定 SO 目录加载对应 Plugin。
6. Lookup MessageBuilder。
7. 构建绑定 Event.AppName 和 Event.Pid 的 DataSDK。
8. 调用 MessageBuilder(event, sdk)。
9. 将返回值 Gob Encode。
10. 构造内部 MessageEnvelope。
11. 根据 attach_objs 决定是否携带 Event.Objs。
12. 为 Message 对象引用执行 Retain。
13. 将 Message 放入有界 Message Staging Queue。

### 8.2 MessageEnvelope

```go
type MessageEnvelope struct {
    MessageID string
    AppName   string
    Pid       *taskapi.PID
    MsgGob    []byte
    Objs      []*taskapi.ObjRef
    Deadline  int64
    Revision  uint64
}
```

### 8.3 MessageBuilder 错误

错误分两类：

- 暂时性错误：Data Pool Get 超时、IPC 断连等；回滚已申请的引用，不 ACK Event，记录本次通知失败；Data Pool 不自动重投。
- 终态错误：Gob 不支持的类型、业务 Builder 返回不可恢复错误、配置/ABI 错误；记录失败状态并按终态策略释放引用，不能无限重试。

SO/符号/ABI 错误应在 Node 启动阶段尽可能提前发现。

### 8.4 Message 投递

Message Manager 将 MessageEnvelope 交给 Process Router：

- PID 对应的 Runtime 进程 READY：发送 MESSAGE_DELIVER。
- PID 对应的 Runtime 暂时离线：进入有界待投递队列，等待进程重新注册。
- 目标 Runtime 超过 Deadline 或达到重试上限：终结 Message，释放 Message Owner。
- ACK 丢失：通过 MessageID 查询/幂等重试，不生成新的 MessageID。

## 9. Process Router（进程消息路由）

### 9.1 进程身份与注册

V1.5.0 不单独注册 Actor。Business Runtime 启动时通过 REGISTER_RUNTIME 注册，Node 在 RuntimeIdentity 中分配 ProcessID；该 ProcessID 同时作为 taskapi.PID.ProcessID。

Node 维护唯一的进程路由表：

```go
type ProcessRoute struct {
    PID        taskapi.PID
    RuntimeID  string
    Endpoint   string
    State      string
    LastSeen   int64
    Epoch      string
}
```

ProcessRoute 的来源是 Runtime 注册与心跳，不存在独立 ActorRegistration、ActorRoute 或 Actor Endpoint。

### 9.2 Message 投递

1. Message Manager 从 Event.Pid 取得来源业务进程 PID。
2. Process Router 按 PID.ProcessID 查询 ProcessRoute。
3. 目标 Runtime 为 READY 时，Node 向其 runtime/source.sock 发送 MESSAGE_DELIVER。
4. Runtime 的 Message Handler 按 MessageID 做幂等检查。
5. Runtime 内部 Actor Adapter 完成 Gob Decode，并调用本进程注册的 Actor.OnMessage。
6. OnMessage 结束后，Runtime 返回 MESSAGE_ACK。

Actor Adapter 始终与业务进程同进程、同 Pod，不单独监听 Socket，不存在 Actor 独立部署模式。

### 9.3 PID 生命周期

- PID 在 Runtime 注册时由 Node 分配，复用 RuntimeIdentity.ProcessID。
- 同一个业务进程内的 Actor 与 Runtime 共用 PID。
- Runtime 心跳和连接状态决定 PID 对应进程是否 READY。
- Runtime 主动注销、Lease 超时或进程退出后，PID 标记失效。
- Runtime 进程重启后重新注册并获得新 PID；旧 PID 不自动映射到新进程。
- 旧 PID 对应的 Message 按进程离线、TTL 和重试策略处理，不得静默投递到其他进程。

## 10. Resource Manager 与 Scheduling Manager

### 10.1 保留 V1.4.1 核心实现

优先复用：

- `internal/node/noderesource/ledger.go`
- `internal/node/scheduler/schedule.go`
- `internal/node/scheduler/scoring/score.go`
- `internal/resource/policy.go`
- `internal/node/taskstate/state.go`

主要变化是输入 Task 和 Dispatcher 接口，资源算法和账本语义保持不变。

### 10.2 Runtime 资源账本

Node 管理每个 Runtime 的：

- RuntimeIdentity。
- 平台 ABI。
- CPU/MEM Limit 和 Used。
- Queue Capacity 和 Queue Used。
- Snapshot Sequence 和时间戳。
- READY/OFFLINE/STALE/DRAINING 状态。
- Active Task 及 Pending/Committed 资源占用。

Resource Report 必须校验 SchedulerEpoch、RuntimeIdentity、Sequence 和采样新鲜度。

### 10.3 资源可用量

沿用 V1.4.1 的 Default Policy：

```text
CPU Available =
  max(0, CPU Limit - max(CPU Used, CPU Reserve + CPU Committed) - CPU Pending)

MEM Available =
  max(0, MEM Limit - max(MEM Used, MEM Reserve + MEM Committed) - MEM Pending)

Queue Available =
  max(0, Queue Limit - Queue Used - Queue Pending)
```

初始 Reserve 沿用 V1.4.1：CPU 100m、Memory 128 MiB。是否调整属于独立资源策略变更，不因 IPC 重构而改变。

### 10.4 候选筛选

对每个 Task：

1. 只考虑 READY 且资源视图未过期的 Runtime。
2. 平台 ABI 必须与 SO Artifact 匹配。
3. Available CPU 必须满足 Task Demand。
4. Available Memory 必须满足 Task Demand。
5. Available Queue 至少有一个位置。
6. 过滤后形成候选集。

### 10.5 评分策略

严格沿用 V1.4.1 当前实现：

```text
Score = min(
    AvailableCPU / TaskNeedCPU,
    AvailableMemory / TaskNeedMemory
)
```

不是简单的 CPU/MEM 剩余比例，也不在 V1.5.0 引入新评分算法。

评分后：

- 分数从高到低排序。
- 同分按 ProcessID 排序。
- 只在同分组内部执行轮询旋转。
- 只有被 Runtime 明确接收的同分候选才推进轮询游标。
- 资源预占和 Dispatch 必须保持 V1.4.1 的账本一致性。

### 10.6 Dispatch

Node 生成 Task Deadline，向目标 Runtime Socket 发送 TASK_DISPATCH。

- 收到合法 Accepted ACK：更新 Task State 和资源账本。
- 明确 REJECTED：按原策略尝试后续候选。
- 超时/断连/响应不匹配：标记 DISPATCH_UNKNOWN。
- UNKNOWN 状态不盲目重新下发，交给 Reconcile 调用 TASK_RESOLVE。
- Task 状态 Revision 单调递增。

## 11. Task State Manager

### 11.1 状态

保留 V1.4.1 状态模型：

- CREATED
- SCHEDULING
- DISPATCHING
- QUEUED
- PREPARING
- RUNNING
- SUCCEEDED
- FAILED
- DISPATCH_UNKNOWN

### 11.2 状态合并

按 TaskID、Target RuntimeIdentity 和 Revision 合并：

- 旧 Revision 丢弃。
- 非法状态跳转拒绝。
- Accepted 后不能被旧 REJECTED 覆盖。
- SUCCEEDED/FAILED 为终态。
- 同一个终态只能结算一次。

### 11.3 对象引用结算

Task 在 Event ACK 前建立 Task Owner。Task 进入 SUCCEEDED/FAILED/明确 REJECTED 终态后，Node 通过 Data Pool IPC 执行 OBJECT_RELEASE(TaskID, ObjRef)。

Release 必须幂等。Task Dispatch UNKNOWN 时不能提前释放对象引用，直到 Resolve 得到明确状态或超时终结策略生效。

## 12. Event 消费、调度与 ACK 的整体时序

```mermaid
sequenceDiagram
    participant DP as Data Pool
    participant EC as Event Consumer
    participant TT as Task Trigger
    participant MM as Message Manager
    participant RL as Resource Ledger
    participant SC as Scheduling Manager
    participant RT as Runtime

    DP->>EC: EVENT_NOTIFY
    EC->>EC: Validate Event + ObjRef
    alt Category=task
        EC->>TT: Compare Event with functions[].trigger_events
        TT->>EC: Task definitions
        EC->>DP: OBJECT_RETAIN per TaskID
        EC->>EC: Enqueue Task Staging
    else Category=actor
        EC->>MM: Compare Event with messages[].trigger_events
        MM->>MM: Load SO + MessageBuilder + Gob Encode
        MM->>DP: OBJECT_RETAIN per MessageID
        MM->>EC: MessageEnvelope
        EC->>EC: Enqueue Message Staging
    end
    EC->>DP: EVENT_ACK
    DP-->>EC: ACK accepted
    EC->>SC: Schedule Task asynchronously
    SC->>RL: Views / Reserve
    SC->>RT: TASK_DISPATCH
    RT-->>SC: TASK_ACK
    RT->>SC: TASK_STATUS
    SC->>DP: OBJECT_RELEASE on terminal
```

Event ACK 不等待 Task 执行完成；它只确认 Node 已接管 Event 并为下游工作项建立了对象引用。

## 13. 线程/协程模型

建议 Node Scheduler 使用以下独立执行单元：

| 执行单元 | 数量/上限 | 职责 |
|---|---:|---|
| Data Pool Subscription Reader | 1 | 读取 Event Frame |
| Event Consumer | 1 | 串行解码、校验、规则匹配、构建并 ACK Event |
| Task Match Workers | 配置项 | Event -> Task |
| Message Builder Workers | 配置项 | Event -> Message |
| Task Scheduler Workers | 受 MAX_INFLIGHT_DISPATCH 限制 | 资源准入和 Dispatch |
| Message Delivery Workers | 配置项 | PID → Runtime 进程路由和 Message 投递 |
| Runtime IPC Server | 1 listener + per-connection handler | 注册、资源和状态上报 |
| Reconcile Worker | 1 | UNKNOWN Task Resolve |
| Runtime Lease Monitor | 1 | Runtime/ProcessID Lease 过期处理 |

所有队列有界。队列容量满时通过 Event 不 ACK 形成上游背压，不允许无限增长。

## 14. 配置参数

保留 V1.4.1 已验证的初始参数：

| 配置 | 默认值 | 用途 |
|---|---:|---|
| MAX_INFLIGHT_EVENTS | 1 | Event 在途上限（串行处理） |
| CONSUMER_WORKERS | 1 | Event 消费与匹配并发（串行处理） |
| MAX_INFLIGHT_DISPATCH | 4 | 同时进行的调度/下发上限 |
| DISPATCH_TIMEOUT | 100ms | 单次 Dispatch RPC 超时 |
| TASK_ACCEPT_DEADLINE | 500ms | Runtime 接收 Task 的截止时间 |
| TASK_QUEUE_CAPACITY | 32 | Runtime 本地队列容量 |

新增配置项（实现阶段确定默认值）：

- TASK_STAGING_CAPACITY
- MESSAGE_STAGING_CAPACITY
- MESSAGE_BUILDER_WORKERS
- MESSAGE_DISPATCH_TIMEOUT
- MESSAGE_RETRY_LIMIT

所有配置沿用 V1.4.1 的严格启动校验原则：非法、零值或越界参数拒绝启动。

## 15. V1.4.1 源码改造映射

| V1.4.1 源码 | 当前职责 | V1.5.0 改造 |
|---|---|---|
| internal/node/registry/registry.go | HTTP 注册、Store 持久化、Bucket/Key Trigger 构建 | 改为固定 app.json 加载和 AppSnapshot |
| internal/node/artifact/manager.go | MinIO 上传、读取、manifest 校验 | 改为固定 SO 目录校验 |
| internal/node/trigger/index.go | Bucket/Key、BY_NAME/IMMEDIATE 匹配 | 改为直接遍历 app.json trigger_events，按 Category/Type 比较 |
| internal/node/eventconsumer/consumer.go | Event 消费、并发、Task 调度 | 保留有界消费，增加 Event ACK、Retain 和 Task/Message 分流 |
| internal/node/scheduler/schedule.go | 准入、打分、Dispatch、Resolve | 保留算法，替换 Dispatcher 为 IPC |
| internal/node/scheduler/scoring/score.go | 资源余量评分 | 原样复用 |
| internal/node/noderesource/ledger.go | Runtime 注册、资源账本、状态和预占 | 原样复用或最小适配 |
| internal/node/taskstate/state.go | Task Revision/终态合并 | 保留状态合并，增加对象 Owner 结算 |
| internal/adapter/managementapi/api.go | Artifact/App HTTP 上传和查询 | 删除上传/注册；保留必要的只读管理/诊断接口 |
| internal/communication/http/runtime.go | Runtime 注册、资源上报、Dispatch/Resolve | 替换为 UDS IPC |
| cmd/node-scheduler/main.go | 旧 Store、Bus、HTTP 装配 | 改为 Config、Local Artifact、Data Pool IPC、Node IPC 装配 |

## 16. 测试与验收

| 编号 | 测试 | 验收条件 |
|---|---|---|
| NS-01 | app.json 正常加载 | AppSnapshot 构建成功 |
| NS-02 | 未知字段/非法配置 | 启动失败 |
| NS-03 | 配置 SHA256 不一致 | Node 不 Ready |
| NS-04 | SO 不存在 | Node 不 Ready |
| NS-05 | SO 架构/哈希错误 | 启动拒绝 |
| NS-06 | Event Category=task | 命中 functions |
| NS-07 | Event Category=actor | 命中 messages |
| NS-08 | 一个 Event 多函数 | 创建多个独立 Task |
| NS-09 | 多 Event 一个函数 | 每个 Event 均命中 |
| NS-10 | EVENT_ACK 关联校验 | ACK 中 ObjRef 必须与当前 Event 的 ObjRef 一致 |
| NS-11 | Event ACK 前 Retain 失败 | 不 ACK，已 Retain 回滚 |
| NS-12 | Event Staging 满 | 不 ACK，形成背压 |
| NS-13 | TriggerEvents 直接匹配 | 按 Category/Type 遍历配置，结果与 app.json 定义一致，不依赖索引表 |
| NS-14 | Runtime ACK 丢失 | Resolve，不盲目重派 |
| NS-15 | Task 终态 | 对象 Owner 释放一次 |
| NS-16 | MessageBuilder 成功 | Gob Message 正确构建 |
| NS-17 | MessageBuilder 失败 | 不 ACK，回滚 Retain，记录失败；Data Pool 不自动重投 |
| NS-18 | Process PID 路由 | 消息投递到正确业务进程的 Actor Adapter |
| NS-19 | Runtime Lease 过期 | PID 标记失效 |
| NS-20 | 资源账本回归 | 准入、Pending/Committed 和状态合并不退化 |

## 17. 实现阶段核对项

1. app.json 已冻结为单 App 配置；多 App 聚合不在 V1.5.0 范围。
2. MessageBuilder 是否只允许 Get，是否限制其调用 Put。
3. MessageBuilder 失败的可重试/终态错误分类。
4. ProcessID 与 RuntimeIdentity 的代际、唯一性和重启失效规则。
5. Task/Message staging 队列容量和并发参数。
6. Task 对象 Owner 的 Lease 续期策略。
7. 只读管理 HTTP API 的保留范围。
8. Message Dedup 的内存上限与 TTL；Event 不设置去重机制。

