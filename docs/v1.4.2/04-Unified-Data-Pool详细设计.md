# V1.4.2 Unified Data Pool 详细软件设计

- 版本：V1.4.2
- 文档状态：详细设计草案，待评审
- 架构基线：01-总体软件架构设计.md
- 用户接口基线：用户开发契约 V1.0
- IPC 基线：03-IPC通信协议详细设计.md

## 1. 设计目标

Unified Data Pool 是 V1.4.2 的数据面核心。它负责：

1. 接收 Data SDK 的 Put/Get 请求。
2. 校验 AppName、对象类型和 ObjRef。
3. 将序列化后的业务对象字节写入共享内存 Arena。
4. 维护 ObjRef 到对象存储位置的索引。
5. 根据 app.json 的 objects 映射构建语义 Event。
6. 向 Node Scheduler 的 Task Trigger Manager 投递 Event。
7. 管理 Event、Task、Message 对象引用的保留和释放。
8. 在内存达到容量上限时实施背压和对象回收。

明确不负责：

- Task 创建、函数匹配和资源调度。
- SO 加载和业务函数执行。
- 业务对象 JSON 反序列化。
- 磁盘持久化和 Data Pool 重启后的数据恢复。
- 直接向业务 Actor 投递 Message。

## 2. 模块划分

```text
internal/datapool/
├── server/
│   ├── server.go          # UDS Server 生命周期
│   └── handlers.go        # PUT_OBJECT / GET_OBJECT / SUBSCRIBE
├── service/
│   └── put.go             # Put 事务编排：预留、存储、构建 Event、投递
├── config/
│   ├── app.go             # app.json 加载
│   └── objectmap.go       # ObjectType -> EventDef
├── shm/
│   ├── arena.go           # mmap Arena 创建和关闭
│   ├── allocator.go       # 内存块分配与释放
│   └── header.go          # Arena Header / Epoch
├── object/
│   ├── manager.go         # 对象元数据和索引
│   ├── meta.go            # ObjectMeta / Owner
│   └── ref.go             # ObjRef 生成和校验
├── trigger/
│   ├── manager.go         # ObjectReady -> Event
│   └── event.go           # Event 构建
├── delivery/
│   ├── manager.go         # Event Outbox 和推送
│   ├── subscriber.go      # Node 订阅连接
│   ├── ack.go             # Event ACK
│   └── retry.go           # 重试和背压
└── lifecycle/
    ├── manager.go         # Retain / Release
    └── reaper.go          # 过期对象回收
```

模块依赖方向：

```mermaid
flowchart TD
  S["IPC Server"] --> P["Put/Get Service"]
  P --> O["Object Manager"]
  O --> A["Shared Memory Arena"]
  P --> T["Event Trigger Manager"]
  T --> D["Event Delivery Manager"]
  D --> N["Node Scheduler"]
  L["Object Lifecycle Manager"] --> O
  L --> A
  P --> L
```

约束：共享内存 Arena 不依赖 Event、Task 或业务配置；Object Manager 不负责网络/IPC；Event Delivery 不访问业务对象原始内存，只传输 Event DTO。

## 3. 启动与初始化

### 3.1 启动顺序

1. 读取环境配置。
2. 读取 app.json。
3. 严格校验 app.json。
4. 提取 app_name 和 objects 映射。
5. 计算 app.json SHA256。
6. 创建共享内存 Arena。
7. 初始化 Arena Header、Pool Epoch 和分配器。
8. 初始化 Object Manager 索引。
9. 初始化 Event Outbox 和重试 Worker。
10. 创建 datapool.sock 并启动 UDS Server。
11. 等待 Node Scheduler 建立 Event Subscription。
12. 完成配置摘要握手后进入 Ready。

Data Pool 不需要加载 functions/messages 的 SO，也不需要解析函数符号。

### 3.2 Ready 条件

- app.json 可读取且 Schema 校验成功。
- objects 映射非空且无重复类型。
- Arena 创建成功且容量符合配置。
- Pool Epoch 已生成。
- Object Manager 和 Event Delivery Manager 初始化完成。
- UDS Socket 可接受连接。

Node Scheduler 尚未订阅时，Data Pool 可以 Ready，但 Put 的事件通知可能返回 NotifyError；如果业务入口要求系统完全可调度，应由整体系统 Ready 门禁阻止业务请求。

## 4. app.json 对象映射

### 4.1 内部结构

```go
type EventDef struct {
    Category string
    Type     string
}

type ObjectRule struct {
    ObjectType string
    Event      EventDef
}

type ObjectMap struct {
    AppName string
    ByType  map[string]EventDef
}
```

Data Pool 只解析：

- app_name
- objects[].type
- objects[].event.category
- objects[].event.type

每个 ObjectType 只能对应一个 EventDef。Category 只能为 task 或 actor。不同 ObjectType 可以映射到相同 EventDef。

### 4.2 Put 类型校验

Data SDK 从 Go 具名 struct 获取类型名，序列化后把 ObjectType 随 PutObjectRequest 传给 Data Pool。

Data Pool 不反序列化业务 JSON，只校验：

1. AppName 与当前加载的 App 一致。
2. ObjectType 存在于 ObjectMap。
3. Payload 长度在允许范围内。
4. SourcePID 非空且格式有效。
5. Event Outbox 能预留一个事件槽位。

未通过校验时不得分配共享内存，也不得生成 ObjRef。

## 5. 共享内存 Arena

### 5.1 存储方案

建议采用 Linux 内存文件描述符/共享内存对象 + mmap 的方式创建固定容量 Arena。优先评估 memfd_create 或 POSIX shared memory；无论选择哪种方式，底层存储必须是内存驻留，不把业务数据写入持久化磁盘。

Arena 由 Data Pool 单独创建、映射、读写和回收。Runtime、Node Scheduler、Actor Adapter 不直接 mmap 或访问 Arena；它们通过 UDS 传输序列化数据。

这里的“共享内存”是 Data Pool 的对象存储介质，不是跨 Pod 零拷贝接口。跨 Pod 对象传输仍严格遵守 IPC 序列化/反序列化约束。

### 5.2 Arena 布局

```text
Arena (Capacity = configurable)
┌─────────────────────────────────────────────┐
│ Header                                      │
│  Magic / LayoutVersion / PoolEpoch          │
│  Capacity / UsedBytes / CreatedAt           │
├─────────────────────────────────────────────┤
│ Object Data Region                          │
│  [serialized object A]                      │
│  [serialized object B]                      │
│  [serialized object C]                      │
│  ...                                        │
├─────────────────────────────────────────────┤
│ Free Region                                 │
└─────────────────────────────────────────────┘
```

Header 只保存 Arena 级元数据。对象索引和分配器元数据首版放在 Data Pool 进程 Go Heap 中，避免首版引入复杂的共享内存内数据结构和崩溃恢复协议。

### 5.3 Arena Header

```go
type ArenaHeader struct {
    Magic        [8]byte
    LayoutVersion uint32
    HeaderSize    uint32
    Capacity      uint64
    UsedBytes     uint64
    PoolEpoch     [16]byte
    CreatedAtNS   int64
}
```

Header 用于启动时检查 Arena 是否符合当前布局。V1.4.2 不从旧 Arena 恢复对象索引；启动时创建全新的 Pool Epoch 和空索引。

### 5.4 内存分配器

首版采用固定容量 Arena + 空闲块链表（Free List）：

- 分配长度按 8 字节或更高对齐粒度向上取整。
- 空闲块按 Offset 排序。
- 首版采用 First Fit，找到满足请求的空闲块。
- 大块分配后拆分剩余空间。
- 释放时将相邻空闲块合并，降低外部碎片。
- 记录 Arena UsedBytes。
- 不允许分配超出 Arena Capacity。
- 不允许同一个 Offset 重复释放。

选择 Free List 的原因：实现简单、行为容易测试，足以支撑当前样机。后续若碎片和分配延迟成为瓶颈，再替换为 Slab/Buddy，不改变 Object Manager 和 Data SDK 接口。

### 5.5 对象写入和读取

- Put：Arena 分配区域后，将 SDK 传入的 JSON 字节复制到 mmap 区域。
- Get：Data Pool 在保护对象元数据和 Arena 区域有效性的锁范围内，把对象字节复制到独立 Go []byte，再释放锁并通过 IPC 返回。
- 对象创建后不可原地修改；业务更新必须 Put 新对象。
- Data Pool 不把 mmap 内的 slice 或 unsafe.Pointer 返回给 IPC 层。
- 释放对象时可先清零对应区域，再归还 Free List，降低旧业务数据残留风险。

## 6. 对象索引与 ObjRef

### 6.1 ObjectMeta

```go
type ObjectMeta struct {
    Ref          taskapi.ObjRef
    AppName      string
    Offset       uint64
    Size         uint64
    CreatedAtNS  int64
    RetainUntilNS int64
    Owners       map[OwnerKey]OwnerRecord
    State        ObjectState
}
```

### 6.2 索引

首版使用 Data Pool 进程内 Map：

```go
map[ObjectKey]*ObjectMeta
```

ObjectKey 至少由 AppName + ObjRef.ID 组成，避免不同 App 的逻辑引用冲突。

Data Pool 不保存业务对象完整字节到 Go Map；Map 只保存元数据和 Arena Offset/Size。

### 6.3 ObjRef 生成

- ID 使用 crypto/rand 生成不可预测的随机令牌。
- ID 需要与 Pool Epoch 关联；可以在内部 ID 编码中包含 Epoch 前缀，也可以由索引记录 Epoch。
- Type 保存对象结构体类型名。
- Data Pool 校验 AppName、ID、Type 和 Pool Epoch。
- Data Pool 重启后旧 ObjRef 必须返回 OBJECT_EXPIRED，不得错误指向新对象。

## 7. Put/Get Service 与 Object Manager 接口

Put 的事务由 PutService 编排，避免 Object Manager 直接依赖 Event Trigger 或 Event Delivery。

建议内部接口：

```go
type ObjectManager interface {
    NewRef(objectType string) (taskapi.ObjRef, error)
    Store(ctx context.Context, appName string, ref taskapi.ObjRef, pid *taskapi.PID, data []byte, initialOwner OwnerKey) error
    Read(ctx context.Context, appName string, ref taskapi.ObjRef) ([]byte, error)
    Retain(ctx context.Context, appName string, ref taskapi.ObjRef, owner OwnerKey, leaseUntil int64) error
    Release(ctx context.Context, appName string, ref taskapi.ObjRef, owner OwnerKey) error
}

type PutService interface {
    Put(ctx context.Context, req PutObjectRequest) (PutObjectResult, error)
}

type GetService interface {
    Get(ctx context.Context, appName string, ref taskapi.ObjRef) ([]byte, error)
}
```

PutService 依次协调 Event Slot 预留、ObjectManager.NewRef、EventKey 派生、ObjectManager.Store、Event Trigger.Build、Event Delivery.Enqueue/Notify。NewRef 只生成尚未提交的逻辑引用；Store 将 Arena 数据和带 Event Owner 的 ObjectMeta 一并提交。GetService 只调用 ObjectManager.Read。Retain/Release 由内部生命周期服务提供。

这些是 Data Pool 内部接口，不是用户 Data SDK 的公开 API。

### 7.1 Get 的完整读取路径

```mermaid
sequenceDiagram
    participant APP as Task / Actor 业务代码
    participant SDK as DataSDK
    participant UDS as Data Pool UDS Server
    participant GS as GetService
    participant OM as Object Manager
    participant IDX as Object Index
    participant ARENA as mmap Arena

    APP->>SDK: Get(&ObjRef, &dst)
    SDK->>SDK: 构造 GetObjectRequest(AppName, ObjRef)
    SDK->>UDS: GET_OBJECT (JSON Envelope + Frame)
    UDS->>GS: Get(AppName, ObjRef)
    GS->>OM: Read(AppName, ObjRef)
    OM->>IDX: 查询 AppName + ObjRef.ID
    IDX-->>OM: ObjectMeta(Offset, Size, Type, Epoch, State)
    OM->>OM: 校验 Type / PoolEpoch / State / Bounds
    OM->>ARENA: 复制 Arena[Offset:Offset+Size]
    ARENA-->>OM: 独立 []byte
    OM-->>GS: 序列化对象字节
    GS-->>UDS: GetObjectResponse(Data)
    UDS-->>SDK: GET_OBJECT_RESP
    SDK->>SDK: json.Unmarshal(Data, dst)
    SDK-->>APP: 返回 dst 或错误
```

读取步骤：

1. 业务代码传入 ObjRef 和目标结构体指针 dst。
2. DataSDK 取自身绑定的 AppName，与 ObjRef 一起构造 GET_OBJECT 请求，通过 UDS 发送给 Data Pool。
3. Data Pool 以 `AppName + ObjRef.ID` 查询进程内 Object Index；ObjRef 本身不携带 Arena 地址或 Offset。
4. Object Manager 校验 ObjRef.Type、PoolEpoch、对象状态，以及 Offset/Size 是否落在 Arena 有效范围内。
5. 在防止 Reaper 并发回收的临界区内，将 mmap Arena 中对应字节复制到独立 Go `[]byte`。锁不跨 IPC 网络写入。
6. Data Pool 将字节放入 GET_OBJECT_RESP，通过 UDS 返回。跨 Pod 传输的是序列化字节，不是共享内存指针。
7. DataSDK 对返回字节执行 JSON Unmarshal，写入调用方提供的 dst。
8. Get 完成后，业务进程持有的是自己的 Go 对象副本；后续 Data Pool 回收 Arena 中的原始对象，不会使已经返回的 dst 失效。

因此，ObjRef 是“查找数据的逻辑句柄”，不是数据地址。真正的地址映射关系只存在于 Data Pool 内部的 Object Index：`ObjRef → ObjectMeta → Arena Offset/Size`。当前设计采用复制读取，不是跨 Pod 零拷贝。

## 8. Put 事务设计

### 8.1 Put 流程

```mermaid
sequenceDiagram
  participant SDK as Data SDK
  participant IPC as Data Pool IPC Server
  participant OM as Object Manager
  participant ED as Event Delivery
  participant SHM as Shared Memory
  participant ET as Event Trigger

  SDK->>IPC: PUT_OBJECT(App, Type, PID, JSON bytes)
  IPC->>OM: Validate + Reserve Event Slot
  OM->>OM: 校验 App / ObjectType / Size
  OM->>ED: Reserve()
  ED-->>OM: Reservation
  OM->>OM: NewRef + Derive EventKey
  OM->>OM: Store: Allocate + Copy + ObjectMeta(Event Owner)
  OM->>ET: ObjectReady(ObjectType, ObjRef, EventKey, PID)
  ET->>ET: Build Event
  ET->>ED: Enqueue(Event)
  ED->>IPC: Deliver Event to Node
  IPC-->>ED: EVENT_ACK
  ED->>OM: Release Event Owner
  IPC-->>SDK: PUT_OBJECT_RESP
```

### 8.2 事务步骤

1. 校验 AppName、ObjectType、SourcePID 和 Payload。
2. 在 Event Delivery 中预留一个 Outbox 槽位；预留失败则返回 EVENT_BACKPRESSURE，不写对象。
3. 调用 ObjectManager.NewRef 生成 ObjRef（只生成逻辑引用，尚未分配 Arena 空间），并派生 EventKey = (AppName, PoolEpoch, ObjRef.ID)。
4. ObjectManager.Store 分配 Arena 空间、复制 Payload，并创建 ObjectMeta；初始 Owner 为 EVENT/EventKey.Digest()。ObjRef、EventKey、ObjectMeta 和初始 Owner 在对象提交时一并建立。
5. Store 失败则撤销 Outbox 槽位并释放已分配资源，返回错误。
6. 根据 ObjectType 映射构建 ObjectReady/Event，并使用步骤 3 派生的 EventKey。
7. 将 Event 放入 Outbox。
8. 尝试向 Node Scheduler 发送 Event，并等待首个 ACK 窗口。
9. Node ACK 后，Event Owner 释放；如果未 ACK，保留 Outbox 和 Event Owner，后台重试。
10. 返回包含 ObjRef 和 EventKey 的 PutObjectResponse。

### 8.3 失败回滚

| 失败位置 | 对象是否写入 | ObjRef | 处理 |
|---|---|---|---|
| App/Type 校验 | 否 | 零值 | 返回校验错误 |
| Event Slot 预留 | 否 | 零值 | 返回 EVENT_BACKPRESSURE |
| Arena 分配 | 否 | 零值 | 释放 Event Slot，返回 POOL_FULL |
| Arena 写入 | 不完整 | 零值 | 归还分配块和 Slot |
| ObjectMeta 插入 | 未提交 | 零值 | 释放 Arena 块和 Slot |
| Event 构建 | 对象已写入但未完成提交 | 原则上不返回有效 Ref | 回滚对象和 Slot；构建错误应由启动配置校验尽可能提前排除 |
| Event 首次通知/ACK 超时 | 是 | 有效 | 返回有效 ObjRef + NotifyError，保留 Outbox 重试 |

Event 构建所需字段在启动时已校验，因此运行时构建失败应视为内部错误并触发回滚，不允许产生无法追踪的对象。

## 9. Event Trigger Manager

### 9.1 输入

```go
type ObjectReady struct {
    AppName    string
    ObjectType string
    ObjRef     taskapi.ObjRef
    EventKey   taskapi.EventKey
    PID        *taskapi.PID
    CreatedAt  int64
}
```

ObjectReady 是 Data Pool 内部事件，不通过用户 SDK 暴露。

### 9.2 Event 构建

根据 ObjectMap 查询 ObjectType 对应 EventDef，生成：

```go
taskapi.Event{
    EventKey: ready.EventKey,
    AppName:  appName,
    Category: rule.Category,
    Type:     rule.Type,
    Objs:     []*taskapi.ObjRef{&ref},
    Pid:      sourcePID,
}
```

Data Pool 不匹配 functions/messages，不创建 Task，也不调用 SO。

### 9.3 Event 约束

- 一个 ObjectReady 只构建一个 Event。
- 一个 Event 当前只包含一个 ObjRef。
- EventKey = (AppName, PoolEpoch, ObjRef.ID)，在当前 Pool Epoch 内唯一。OwnerKey.ID 使用 EventKey 的稳定、无歧义 Digest 表示，以便与现有 OwnerKey 结构兼容。EventKey.Digest 按 AppName、PoolEpoch、ObjRefID 的固定顺序，对每个 UTF-8 字段先写入 8 字节大端长度再写入字段字节，最后计算 SHA-256 并返回小写十六进制字符串，避免简单字符串拼接产生歧义。
- EventKey 不单独随机生成；同一 ObjRef 在同一 App/Pool Epoch 下始终派生出相同 EventKey。
- Event 必须携带原始 PID。
- Event 构建失败不能静默丢弃 ObjectReady。

## 10. Event Delivery Manager

### 10.1 职责

- 管理有界内存 Outbox。
- 管理 Node Scheduler 订阅连接。
- 推送 EVENT_NOTIFY。
- 等待 EVENT_ACK。
- 对未确认 Event 重试。
- 对重复 ACK 做幂等处理。
- 将 Event Owner 的释放通知 Object Manager。

### 10.2 Outbox 结构

```go
type PendingEvent struct {
    Event      taskapi.Event
    Attempts   uint32
    NextRetry  int64
    CreatedAt  int64
    State      DeliveryState
}

// Event Outbox 以 PendingEvent.Event.EventKey 为索引键。
map[taskapi.EventKey]*PendingEvent
```

状态：

- PENDING：已进入 Outbox，尚未成功发送。
- IN_FLIGHT：已发送，等待 ACK。
- ACKED：已收到 ACK，待清理。
- DEAD：达到重试终止条件，进入有界 Dead 状态并产生错误计数/告警；Event Owner 至少保留到 DEAD_TTL，超过该期限后按终态清理策略释放，避免永久占用 Arena。

### 10.3 ACK 边界

Node Scheduler 只有在完成 Event 去重、匹配、下游 Task/Message 工作项构建、对象 Retain 和 staging 队列入队后，才允许发送 EVENT_ACK。

Data Pool 收到 ACK 后：

1. 校验 EventKey。
2. 将事件标记 ACKED。
3. 释放 Event Owner。
4. 从 Outbox 删除 PendingEvent。
5. 若对象已无 Owner 且 RetainUntil 已过期，则等待 Reaper 回收。

ACK 不代表 Task 执行成功。

### 10.4 重试

- 初次推送失败或 ACK 超时，保留 PendingEvent。
- 使用有上限的指数退避，设置最大间隔和最大重试次数。
- Node 重连后优先投递未确认 Event。
- EventKey 不变，Node 负责重复事件去重。
- 达到重试上限后进入 DEAD 并暴露状态，不得悄悄丢弃。
- DEAD 事件在内存中保留有限期限，超过 DEAD_TTL 后释放 Event Owner 并记录终态指标。
- 由于不做磁盘持久化，Data Pool 进程崩溃仍会丢失 Outbox。

## 11. 对象引用与生命周期

### 11.1 为什么需要内部引用

用户 SDK 不提供 Release/Consume，因此框架必须确保：

- Event 尚未 ACK 时，Event 引用保护对象。
- Task 尚未终态时，Task 引用保护输入对象。
- Message 尚未 ACK/终结时，Message 引用保护附带对象。
- Put 返回后，业务代码仍可在保留期内通过 ObjRef 读取对象。

### 11.2 Owner 模型

```go
type OwnerKey struct {
    Kind string // EVENT / TASK / MESSAGE
    ID   string
}

type OwnerRecord struct {
    CreatedAtNS int64
    LeaseUntilNS int64
}
```

每个 ObjectMeta 维护 Owner 集合，而不是只维护一个简单计数器。OwnerKey 唯一，使 Retain/Release 可幂等：

- 同一个 OwnerKey 重复 Retain 不重复增加引用。
- 同一个 OwnerKey 重复 Release 不会出现负计数。
- Task/Message 终态释放对应 Owner。
- Event ACK 释放 Event Owner。

### 11.3 Put 返回后的读取保留期

由于业务 SDK 没有 Release，建议采用 RetainUntil 滑动保留期：

- Put 成功时 RetainUntil = now + OBJECT_RETENTION_TTL。
- 每次成功 Get 后刷新 RetainUntil。
- 即使 Owner 集合为空，只要 RetainUntil 未过期，也不回收。
- 到期且 Owner 集合为空，才允许回收。
- Task/Message Owner Lease 不能早于对应任务/消息的有效截止时间。

OBJECT_RETENTION_TTL 是待评审配置，不能在未确认前写死到用户契约。建议先以 5 分钟作为实验默认值，通过端到端测试确认后冻结。

### 11.4 Reaper

周期性执行：

1. 扫描 Owner Lease 是否过期。
2. 清理过期 Owner。
3. 判断 Owner 集合是否为空。
4. 判断 RetainUntil 是否已过期。
5. 从 Object Index 删除对象。
6. 清零对象内存区域（若启用）。
7. 释放 Arena Block。
8. 更新 UsedBytes 和回收统计。

Reaper 必须与 Get/Retain/Release 使用一致的并发保护，禁止对象正在复制读取时被回收复用。

## 12. 并发与锁设计

建议首版使用清晰的粗粒度锁，优先保证正确性：

| 资源 | 锁/并发控制 | 保护内容 |
|---|---|---|
| Object Index | sync.RWMutex | ObjectMeta 查询、插入、删除 |
| Arena Allocator | sync.Mutex | Free List、分配和释放 |
| Owner Set | 由 Object Index 锁保护 | Retain/Release 幂等 |
| Event Outbox | 独立 Mutex + 有界队列 | Event 状态和重试 |
| Subscriber | 独立连接状态锁 | 订阅连接、写队列 |
| Config Map | 初始化后只读 | 无需运行期写锁 |

锁顺序统一为：

1. Event Slot 预留在进入对象写入事务前完成。
2. Object Index 锁不跨 IPC 网络写操作。
3. Arena Allocator 锁不跨 IPC 网络写操作。
4. 不持有 Object Index 锁等待 Node ACK。
5. Event ACK 先更新 Outbox 状态，再调用 Object Manager Release；不得形成循环锁依赖。

Get 在锁保护下把 mmap 字节复制到独立 []byte，释放锁后再通过 IPC 发送。

## 13. 容量和配置

建议环境变量：

| 配置 | 含义 | 初始建议 |
|---|---|---:|
| DATA_POOL_CAPACITY | Arena 总容量 | 512 MiB（待评审） |
| MAX_OBJECT_SIZE | 单对象最大字节数 | 16 MiB（待评审） |
| EVENT_OUTBOX_CAPACITY | 待确认 Event 上限 | 128（沿用 V1.4.1 初始事件规模） |
| EVENT_ACK_TIMEOUT | 首次 ACK 等待 | 500 ms（待压测） |
| EVENT_RETRY_MAX | Event 最大重试次数 | 10（待评审） |
| EVENT_RETRY_MAX_INTERVAL | 最大退避间隔 | 1 s（待评审） |
| OBJECT_RETENTION_TTL | 无 Owner 时的保留期 | 5 min（待评审） |
| OBJECT_REAPER_INTERVAL | Reaper 周期 | 1 s（待评审） |

所有配置在启动时校验范围；容量、对象大小和队列容量必须大于零。Arena 初始化失败或配置不合法时 Data Pool 不 Ready。

## 14. 可观测性

至少暴露内部状态和日志指标：

- Arena Capacity、UsedBytes、FreeBytes、LargestFreeBlock。
- Object Count、Expired Count、Reclaimed Count。
- Put Success/Failure、Get Success/Failure。
- Pool Full、Event Backpressure 次数。
- Event Outbox Pending/InFlight/Dead 数量。
- Event Notify/ACK 延迟、重试次数。
- Owner 数量、过期 Owner 数量。
- ObjRef NotFound/Expired 次数。
- 当前 Pool Epoch 和 app.json SHA256。

日志不得输出业务对象完整 Payload；ObjRef 可按需脱敏或只输出短摘要。

## 15. 测试与验收

| 编号 | 测试 | 验收条件 |
|---|---|---|
| DP-01 | Arena 初始化 | Header、Epoch、Capacity 正确 |
| DP-02 | Arena 超容量分配 | 返回 POOL_FULL，无越界写 |
| DP-03 | Free List 分配/释放 | 无重叠分配，释放后可复用 |
| DP-04 | 相邻块合并 | 释放相邻块后最大空闲块增加 |
| DP-05 | Put 合法对象 | 返回有效 ObjRef，数据在 Arena |
| DP-06 | Put 未登记类型 | 零值 ObjRef，无内存分配 |
| DP-07 | Put Event Slot 满 | 零值 ObjRef，未写入对象 |
| DP-08 | Put 后 Get | 字节一致，SDK 反序列化正确 |
| DP-09 | App 越权 Get | APP_SCOPE_MISMATCH |
| DP-10 | Type 不匹配 | TYPE_MISMATCH |
| DP-11 | Event 构建 | Category/Type/PID/ObjRef 正确 |
| DP-12 | Event ACK | Event Owner 释放 |
| DP-13 | Event ACK 丢失 | 同 EventKey 重试 |
| DP-14 | Node 断连 | Put 返回有效 ObjRef + NotifyError，Outbox 保留 |
| DP-15 | Node 恢复 | Pending Event 被重新投递 |
| DP-16 | Task Retain/Release | 引用计数/Owner 集合正确 |
| DP-17 | 重复 Retain/Release | 幂等，无负引用 |
| DP-18 | Get 与 Reaper 并发 | 无 use-after-free、无数据损坏 |
| DP-19 | TTL 回收 | 无 Owner 且过期后回收 |
| DP-20 | Pool 重启 | 新 Epoch 生效，旧 ObjRef 失效 |
| DP-21 | 无磁盘落盘 | 业务数据只存在内存 Arena |
| DP-22 | 并发 Put/Get | 无数据竞争、无内存越界 |

## 16. 待评审问题

1. Arena 采用 memfd_create 还是 POSIX shm；是否要求其他 Pod 能够打开同一共享内存对象（当前设计不允许客户端直接映射）。
2. Arena 默认容量和单对象最大尺寸。
3. Free List 是否作为首版分配器，或采用 Slab/Buddy。
4. Put 返回后无 Owner 对象的默认保留期。
5. Event Outbox 的容量、重试次数和 DEAD 处理策略。
6. Node 在 Event ACK 前 Retain 的引用集合及失败回滚细节。
7. Task/Message Owner Lease 的续期和过期策略。
8. 是否需要对回收内存执行清零，以及性能开销是否可接受。

