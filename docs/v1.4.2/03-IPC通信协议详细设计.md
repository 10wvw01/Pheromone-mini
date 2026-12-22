# V1.4.2 IPC 通信协议详细设计

- 版本：V1.4.2
- 文档状态：详细设计草案，待评审
- 代码基线：V1.4.1-hardening
- 目标分支：feature/v1.4.2-shm-datapool-ipc

## 1. 目标

定义 Node Scheduler、Unified Data Pool 和 Business Runtime（含进程内 Actor Adapter）之间的 IPC 传输协议，满足：

1. 所有跨 Pod 通信使用 Unix Domain Socket。
2. 所有跨 Pod 对象均序列化传输，接收端反序列化。
3. 支持同步请求/响应、异步事件通知和长连接订阅。
4. 支持消息版本、请求关联、超时、ACK、重试、幂等和背压。
5. 不传递 Go 指针、unsafe.Pointer、函数指针或裸共享内存地址。
6. 协议不依赖 Kubernetes Service、DNS、Pod IP 或 TCP 端口。

## 2. 参与方与 Socket

### 2.1 Socket 规划

建议统一宿主机 IPC 根目录：

```text
/run/pheromone-mini/v1.4.2/ipc/
├── datapool.sock
├── node.sock
└── runtime/
    ├── runtime-001.sock
    └── runtime-002.sock
```

| Socket | 服务端 | 客户端 | 方向和用途 |
|---|---|---|---|
| datapool.sock | Data Pool | Node、Business Runtime | Put/Get、订阅、Event ACK、对象引用操作 |
| node.sock | Node Scheduler | Business Runtime | Runtime 注册、资源上报、Task 状态上报、心跳 |
| runtime/*.sock | Business Runtime | Node Scheduler | Task Dispatch、Task Resolve、Message Deliver |

Actor Adapter 固定运行在 Business Runtime 进程内。Node 通过 PID 找到对应 Runtime Endpoint，将 MESSAGE_DELIVER 发送到 runtime/*.sock；Runtime 的消息处理器再调用本地 Actor Adapter。V1.4.2 不提供 Actor 独立进程、独立 Pod 或独立 Socket。

### 2.2 UDS 权限

- Socket 文件权限建议 0660。
- IPC 目录由 Init Container 或宿主机初始化，统一 UID/GID。
- 各 Pod 只挂载必需的 Socket 目录。
- 连接失败、权限拒绝和 Socket 路径不存在必须区分错误。
- 通过 UDS 文件系统权限限制访问；是否增加 SO_PEERCRED 校验在安全详细设计中决定。
- Socket 路径长度必须满足 Linux Unix Socket 路径限制，Runtime 文件名使用短 ID。

## 3. 传输与分帧

### 3.1 传输类型

采用 Unix Domain Socket Stream。所有 RPC 消息使用长度前缀，避免依赖单次 Read/Write 边界。

### 3.2 Frame 格式

```text
+----------------------+-----------------------------+
| Length: uint32 BE    | Payload: Length bytes       |
+----------------------+-----------------------------+
```

- Length 是 Payload 字节长度。
- Length 使用 4 字节无符号大端序。
- 读取端先 io.ReadFull 读取 Header，再按 Length 读取完整 Payload。
- 长度为 0、超过 MaxFrameSize 或无法完整读取时，关闭连接并记录协议错误。
- 写入端必须确保 Header 和 Payload 完整写出；不得假定一次 Write 写完整帧。

初始建议参数（待压测确认）：

| 参数 | 初始值 | 说明 |
|---|---:|---|
| MaxControlFrame | 1 MiB | 注册、资源、状态、ACK 等控制消息 |
| MaxObjectSize | 16 MiB | 单个业务对象序列化字节上限 |
| MaxFrameSize | 24 MiB | 覆盖对象字节经 JSON/Base64 包装后的帧 |
| RPCTimeout | 3 s | 普通 Put/Get/注册请求的默认上限 |
| EventAckTimeout | 500 ms | 单次 Event ACK 等待时间 |
| TaskAckTimeout | 500 ms | Task 接收 ACK 等待时间 |
| MessageAckTimeout | 1 s | Message 投递 ACK 等待时间 |

所有上限必须由统一配置加载并在启动日志中打印。实际值可根据对象大小和压测调整。

## 4. Envelope 格式

### 4.1 统一 Envelope

```go
type IPCEnvelope struct {
    Version   string          `json:"version"`
    RequestID string          `json:"request_id,omitempty"`
    Type      string          `json:"type"`
    AppName   string          `json:"app_name,omitempty"`
    Payload   json.RawMessage `json:"payload,omitempty"`
    Error     *IPCError       `json:"error,omitempty"`
}

type IPCError struct {
    Code    string `json:"code"`
    Message string `json:"message,omitempty"`
}
```

规则：

- Version 当前建议为 `ipc-v1`。
- RequestID 用于请求/响应关联；EVENT_NOTIFY 与 EVENT_ACK 通过当前事件携带的 ObjRef 关联，Task/Message 分别使用 TaskID 和 MessageID。
- Type 使用全大写下划线枚举。
- AppName 用于 App 作用域校验。
- Payload 按消息类型反序列化到对应 DTO。
- Error 只在失败响应中出现。
- 禁止把运行时 Go 对象直接塞进 Envelope。

### 4.2 Payload 编码

| 数据 | 编码 |
|---|---|
| IPC Envelope | JSON |
| 控制 DTO | JSON |
| Event/Task/Resource/Status | JSON DTO；Event/Task 携带 ObjRef 引用，不携带业务对象字节 |
| Put 业务对象 | SDK JSON 序列化后的 []byte；在 JSON DTO 中作为 Base64 字节串传输 |
| Get 业务对象 | Data Pool 返回的 []byte；在 JSON DTO 中作为 Base64 字节串传输，由 SDK JSON 反序列化 |
| Message.Msg | Gob 编码后的消息内容字节，放入 Message Wire DTO；经 JSON DTO 传输时 []byte 编码为 Base64 |
| ObjRef/PID | JSON 逻辑字段；ObjRef 是 Data Pool 对象的逻辑引用，不包含数据字节、Arena Offset 或进程指针 |

JSON 中的 []byte 按标准 Base64 表示。ObjRef 虽然语义上是引用，但在线路上仍作为普通 JSON 值对象序列化传输；绝不是 Go 指针、共享内存地址或发送方进程内的引用。禁止使用 Gob 传输 Task/Event/Resource 等控制协议；Gob 仅用于 Message.Msg 动态业务类型。

## 5. 消息类型总表

### 5.1 Data Pool RPC

| Type | 方向 | 请求/通知 | 响应/ACK | 用途 |
|---|---|---|---|---|
| DP_HELLO | Node/Runtime → Data Pool | HELLO | DP_HELLO_ACK | 协议版本和配置摘要握手 |
| PUT_OBJECT | Business Runtime → Data Pool | RPC | PUT_OBJECT_RESP | 写入对象并触发 Event |
| GET_OBJECT | Business Runtime/Node → Data Pool | RPC | GET_OBJECT_RESP | 根据 ObjRef 读取序列化对象 |
| SUBSCRIBE_EVENTS | Node → Data Pool | 长连接请求 | SUBSCRIBE_EVENTS_ACK | 建立 Event 订阅 |
| EVENT_NOTIFY | Data Pool → Node | 异步通知 | EVENT_ACK | 投递语义 Event |
| EVENT_ACK | Node → Data Pool | ACK | 无单独响应 | 确认 Event 已被 Node 接收 |
| OBJECT_RETAIN | Node/Runtime → Data Pool | 内部 RPC | OBJECT_RETAIN_RESP | 增加内部对象引用 |
| OBJECT_RELEASE | Node/Runtime → Data Pool | 内部 RPC | OBJECT_RELEASE_RESP | 释放内部对象引用 |
| DP_HEARTBEAT | Node → Data Pool | 心跳 | DP_HEARTBEAT_ACK | 检查服务和配置代际 |

### 5.2 Node Scheduler RPC

| Type | 方向 | 请求/通知 | 响应 | 用途 |
|---|---|---|---|---|
| NODE_HELLO | Runtime → Node | HELLO | NODE_HELLO_ACK | Node Epoch、协议版本 |
| REGISTER_RUNTIME | Runtime → Node | RPC | REGISTER_RUNTIME_RESP | 注册 Runtime |
| RESOURCE_REPORT | Runtime → Node | RPC/单向上报 | RESOURCE_REPORT_RESP | 上报资源快照 |
| TASK_STATUS | Runtime → Node | 状态通知 | TASK_STATUS_ACK | 上报任务状态 |
| RETIRE_RUNTIME | Runtime → Node | RPC | RETIRE_RUNTIME_RESP | Runtime Drain/Unregister |
Actor 不单独注册或发送心跳；PID 随 REGISTER_RUNTIME 响应分配，Actor Adapter 复用 Runtime 生命周期。

### 5.3 Runtime RPC

| Type | 方向 | 请求/通知 | 响应 | 用途 |
|---|---|---|---|---|
| TASK_DISPATCH | Node → Runtime | RPC | TASK_ACK | 下发 Task |
| TASK_RESOLVE | Node → Runtime | RPC | TASK_RESOLVE_RESP | 查询未知 ACK 的 Task 状态 |
| MESSAGE_DELIVER | Node → Runtime | RPC | MESSAGE_ACK | 投递 Message，由 Runtime 内部 Actor Adapter 处理 |
| RUNTIME_HEARTBEAT | Node → Runtime | 心跳 | RUNTIME_HEARTBEAT_ACK | 检查目标 Runtime 状态 |

## 6. 关键 DTO

### 6.1 PutObject

```go
type PutObjectRequest struct {
    RequestID   string `json:"request_id"`
    AppName     string `json:"app_name"`
    ObjectType  string `json:"object_type"`
    SourcePID   *taskapi.PID `json:"source_pid"`
    Data        []byte `json:"data"`
}

type PutObjectResponse struct {
    RequestID string         `json:"request_id"`
    ObjRef    taskapi.ObjRef `json:"obj_ref"`
    Committed bool           `json:"committed"`
    Notified  bool           `json:"notified"`
}
```

规则：

- Data 是 SDK JSON Marshal 后的字节。
- Data Pool 不反序列化业务对象，只校验 ObjectType 是否登记。
- Data Pool 写入共享内存后创建 ObjRef。
- Event 通知未确认时，响应仍返回有效 ObjRef，并附带 NotifyError。
- 若对象写入前校验失败、内存分配失败或事件队列无法预留，则返回零值 ObjRef 和错误。

### 6.2 GetObject

```go
type GetObjectRequest struct {
    RequestID string         `json:"request_id"`
    AppName   string         `json:"app_name"`
    ObjRef    taskapi.ObjRef `json:"obj_ref"`
}

type GetObjectResponse struct {
    RequestID string `json:"request_id"`
    ObjectType string `json:"object_type"`
    Data      []byte `json:"data"`
}
```

Data Pool 根据 AppName + ObjRef.ID 查询元数据，校验 Type 和对象状态，读取共享内存字节并返回。SDK 再反序列化到 dst。

### 6.3 Event

```go
type EventDTO struct {
    EventKey  taskapi.EventKey  `json:"event_key"`
    AppName  string             `json:"app_name"`
    Category string             `json:"category"`
    Type     string             `json:"type"`
    Objs     []taskapi.ObjRef   `json:"objs"`
    Pid      *taskapi.PID       `json:"pid"`
    Sequence uint64             `json:"sequence"`
    PoolEpoch string            `json:"pool_epoch"`
}
```

EventDTO 是 Wire 结构，不能包含 Go 指针。传输后接收端重建为逻辑 Event。Event 通知只携带事件元数据和 ObjRef，不携带业务对象 Data 字节。EventKey 由 AppName、PoolEpoch 和当前唯一 ObjRef.ID 组成；EventDTO 中的 AppName、PoolEpoch 与 EventKey 对应字段必须一致，且 EventKey.ObjRefID 必须等于当前唯一 ObjRef.ID。

### 6.4 TaskEnvelope

```go
type TaskEnvelope struct {
    TaskID       string            `json:"task_id"`
    AppName      string            `json:"app_name"`
    Task         taskapi.Task      `json:"task"`
    Target       RuntimeIdentity   `json:"target"`
    DeadlineNS   int64             `json:"deadline_ns"`
    ArtifactSHA  string            `json:"artifact_sha256"`
    Resource     ResourceDemand    `json:"resource"`
    Revision     uint64            `json:"revision"`
}
```

TaskEnvelope 是内部协议，Task 是用户 ABI。两者必须分离，避免框架内部字段改变插件函数签名。

### 6.5 MessageEnvelope

```go
type MessageWire struct {
    MessageID string          `json:"message_id"`
    AppName   string          `json:"app_name"`
    MsgGob    []byte           `json:"msg_gob"`
    Objs      []taskapi.ObjRef `json:"objs"`
    Pid       *taskapi.PID     `json:"pid"`
}
```

Node Scheduler 将 MessageBuilder 返回的 any 使用 Gob 编码到 MsgGob。Actor Adapter 使用 Gob Decode 恢复具体消息类型，再构建用户可见 taskapi.Message。

## 7. 请求、响应与超时

### 7.1 同步 RPC

Put/Get、Runtime 注册、资源上报、Task Dispatch、Task Resolve 和 Message Deliver 使用请求/响应模式：

1. 客户端生成 RequestID。
2. 编码 Envelope 并发送完整 Frame。
3. 服务端校验协议、字段和请求。
4. 服务端返回同 RequestID 的响应 Frame。
5. 客户端验证 RequestID 和响应 Type。
6. 超时、断连或关联 ID 不一致视为请求结果未知，不得直接假设服务端未执行。

### 7.2 并发连接

建议每个进程维护 UDS Client Connection Pool：

- 每条 RPC 连接同一时刻只允许一个请求，避免响应乱序。
- 并发请求通过多连接实现。
- 长连接 Event Subscription 使用独立连接。
- 连接断开后清理并按退避策略重连。
- 所有连接设置读写 Deadline。
- 连接池上限和空闲回收参数由统一配置管理。

## 8. Event 订阅与 ACK

### 8.1 建立订阅

1. Node Scheduler 连接 datapool.sock。
2. 发送 SUBSCRIBE_EVENTS，包含 AppName、配置 SHA256 和协议版本。
3. Data Pool 校验 AppName、配置摘要和订阅权限。
4. Data Pool 返回 SUBSCRIBE_EVENTS_ACK。
5. Data Pool 在该连接上推送 EVENT_NOTIFY。
6. Node Scheduler 处理事件后，通过同一连接发送 EVENT_ACK。

### 8.2 Event ACK 语义

EVENT_ACK 的关联身份是 EventKey，而不是 RequestID 或独立随机 EventID。

```go
type EventAckDTO struct {
    EventKey taskapi.EventKey `json:"event_key"`
}
```

EVENT_ACK 表示：

- Event 已通过基本校验，Node Scheduler 已完成 EventKey 去重检查。
- Node 已完成该 Event 对应的 functions/messages 匹配和下游工作项构建。
- 对每个生成的 Task/Message，Node 已为其需要的 ObjRef 完成 OBJECT_RETAIN，确保 Event ACK 后对象不会因 Event 引用释放而提前回收。
- Task/Message 工作项已进入 Node 的有界内存 staging 队列。
- 如果队列无容量、对象 Retain 失败或工作项构建失败，Node 不发送 EVENT_ACK；已部分 Retain 的引用必须回滚，并向 Data Pool 返回可识别的通知失败。

EVENT_ACK 不代表 Task 已被 Runtime 接收，也不代表业务函数或 Actor.OnMessage 已执行成功。ACK 后 Node 进程崩溃仍可能丢失内存 staging 工作项；V1.4.2 不承诺跨进程崩溃恢复。

### 8.3 串行投递与失败处理

- 当前场景按串行模式处理 Event：Data Pool 同一时刻最多投递一个 Event，等待该 Event ACK 后再处理下一次 Put 产生的通知。
- Node 在 ACK 前必须先为下游 Task/Message 建立对象引用所有权；收到 ACK 后 Data Pool 才释放 Event 自身持有的引用。
- 不设置 EventKey，不建立事件去重表。
- Data Pool 对一次 Event 只发起一次通知尝试，不在连接断开或 ACK 超时后自动重投，避免在没有去重机制时重复创建 Task/Message。
- 通知失败或 ACK 超时，Put 返回有效 ObjRef 和 NotifyError；对象仍按 Put 的 RetainUntil 保留期管理。通知结果可能处于未知状态，调用方不得将 NotifyError 理解为对象写入失败。
- V1.4.2 不承诺事件通知的 exactly-once 或自动恢复；需要重新触发时，由业务显式发起新的 Put/业务流程。

### 8.4 对象引用转移与背压

Event 关联的 ObjRef 在 Data Pool 中至少有一个 Event 引用。Node 处理 Event 时：

1. 每个匹配的 Task 若需要读取该对象，按 TaskID 对 ObjRef 执行 OBJECT_RETAIN。
2. 每个 attach_objs=true 的 Message 按 MessageID 对 ObjRef 执行 OBJECT_RETAIN。
3. 全部下游工作项成功进入 Node staging 队列后，发送 EVENT_ACK。
4. Data Pool 收到 EVENT_ACK 后释放 Event 自身引用。
5. Task 终态结算后由 Node/Runtime 协作释放 Task 引用；Message ACK/终结后释放 Message 引用。
6. Retain/Release 必须按 OwnerType + OwnerID + ObjRef 幂等；重复 Retain/Release 不得重复增加或减少引用计数。

### 8.5 背压

- Node 的 Event Consumer 达到 MaxInflightEvents 后停止读取新 Event。
- Data Pool 事件队列达到上限时，Put 在写入前无法预留事件槽位，应返回零值 ObjRef 和 EVENT_BACKPRESSURE。
- 已完成对象写入但通知暂时失败时，返回有效 ObjRef + NotifyError，事件仍留在 Data Pool 内存重试队列。
- 队列恢复后继续投递。

## 9. Task Dispatch 与状态

### 9.1 TASK_DISPATCH

Node Scheduler 向 Runtime Socket 发送 TaskEnvelope。Runtime 必须校验：

- RequestID/TaskID 非空。
- Target RuntimeIdentity 与本进程注册身份一致。
- SchedulerEpoch 一致。
- Deadline 未过期。
- SO SHA256 和 ABI 信息有效。
- Task 的 ObjRef 格式正确。

Runtime 只有在本地队列成功接收 Task 后才返回 Accepted=true 的 TASK_ACK。

### 9.2 Task ACK

ACK 状态建议保留 V1.4.1 的状态模型：

- REJECTED：未接收。
- QUEUED：已进入 Runtime Queue。
- PREPARING：Worker 已领取，正在加载 SO/准备执行。
- RUNNING：函数开始执行。
- SUCCEEDED：函数正常返回 nil。
- FAILED：函数返回错误或 Panic。

ACK 携带 TaskID、RuntimeIdentity、Revision、Accepted、State、Reason。Revision 单调递增。

### 9.3 未知结果与 Resolve

如果 Node 发送 Task 后发生超时/断连，结果属于 UNKNOWN：

1. Node 不立即将 Task 发送到其他 Runtime。
2. Node 通过 TASK_RESOLVE(TaskID) 查询原目标 Runtime。
3. Runtime 根据 TaskID 返回 active/history 状态。
4. Node 根据 Revision 合并状态。
5. 只有明确拒绝且确认未接收时，才允许按调度策略进入后续处理。

该机制沿用 V1.4.1 Scheduler.Reconcile 和 Runtime Resolve 的语义，替换传输层。

## 10. Message 投递与 ACK

1. Node 根据 Event 匹配 messages。
2. Node 加载 SO 并执行 MessageBuilder。
3. MessageBuilder 返回具体业务消息值。
4. Node 使用 Gob 编码 Msg。
5. Node 根据 PID 查找对应 Runtime Endpoint。
6. Node 发送 MESSAGE_DELIVER(MessageID, MsgGob, Objs, PID) 到 Runtime Socket。
7. Runtime 内部 Actor Adapter 按 MessageID 幂等检查。
8. Gob Decode 恢复具体类型。
9. 调用 Actor.OnMessage。
10. 正常返回后发送 MESSAGE_ACK；Panic 或解码失败返回失败状态。

Message ACK 表示本次 Actor.OnMessage 调用已经结束，不等同于业务副作用具备持久化事务保障。ACK 丢失可能触发重试，依靠 MessageID 做进程内去重；进程崩溃场景不承诺 exactly-once。

## 11. Runtime 注册与资源上报

### 11.1 REGISTER_RUNTIME

Runtime 启动后连接 node.sock，发送：

- RuntimeID（运行实例逻辑名称）。
- Runtime Socket 路径。
- 平台 ABI 信息。
- Worker 数量。
- 队列容量。

Node 返回 RuntimeIdentity：

- SchedulerEpoch。
- ProcessID（Node 生成的业务进程 ID，同时作为 taskapi.PID；不使用容器内可能重复的裸 Linux PID）。
- RuntimeID。
- 资源上报周期。

### 11.2 RESOURCE_REPORT

Runtime 按周期采集并上报：

- RuntimeIdentity。
- Sequence。
- Sample Timestamp。
- CPU/MEM Limit、Used。
- Queue Capacity、Queue Used。
- Worker 数、Busy 数。
- Active Task 摘要。

Node 校验身份、Sequence 和采样新鲜度，更新资源账本。资源采样和调度打分算法沿用 V1.4.1，通信 DTO 改为 IPC。

### 11.3 状态上报

Runtime Worker 在 Task 状态变化时通过 node.sock 上报 Task Status。Node 按 TaskID、Target、Revision 做单调状态合并，沿用 V1.4.1 taskstate.Record 的状态推进规则。

## 12. 错误码

建议统一错误码：

| 错误码 | 含义 |
|---|---|
| INVALID_FRAME | Frame 长度或格式非法 |
| UNSUPPORTED_VERSION | IPC 协议版本不支持 |
| UNKNOWN_MESSAGE_TYPE | 消息类型未知 |
| INVALID_ARGUMENT | 必填字段或字段值非法 |
| APP_CONFIG_MISMATCH | app.json 摘要不一致 |
| APP_NOT_FOUND | App 不存在 |
| OBJECT_TYPE_NOT_REGISTERED | 对象类型未登记 |
| POOL_FULL | 共享内存空间不足 |
| EVENT_BACKPRESSURE | Event 队列无容量 |
| OBJECT_NOT_FOUND | ObjRef 不存在 |
| OBJECT_EXPIRED | ObjRef 已过期 |
| TYPE_MISMATCH | 对象类型不匹配 |
| INVALID_EPOCH | Scheduler/Runtime/Pool 代际不一致 |
| DEADLINE_EXCEEDED | 请求或 Task 已过期 |
| QUEUE_FULL | Runtime Task Queue 满 |
| TASK_DUPLICATE | TaskID 重复 |
| TASK_NOT_FOUND | TaskID 不存在 |
| PROCESS_OFFLINE | PID 对应的业务进程不在线 |
| MESSAGE_DUPLICATE | MessageID 重复 |
| GOB_DECODE_ERROR | Message.Msg 解码失败 |
| PERMISSION_DENIED | Socket 或请求权限不允许 |
| INTERNAL_ERROR | 未分类内部错误 |

## 13. 连接生命周期

### 13.1 Data Pool

- 启动创建 datapool.sock。
- Node 建立长连接订阅。
- Business Runtime 建立短 RPC 或连接池；Actor Adapter 复用所在 Runtime 的连接。
- Node 断连后 Data Pool 保留内存待投递事件并重试。
- Data Pool 关闭时拒绝新 Put/Get，完成必要的连接关闭和内存清理。

### 13.2 Node Scheduler

- 启动 node.sock。
- 接受 Runtime 注册。
- 接受 Data Pool Event Subscription。
- 管理 Runtime 地址表及 PID → Runtime Endpoint 映射。
- 重启后 SchedulerEpoch 改变，旧 RuntimeIdentity 失效；Runtime 必须重新注册。

### 13.3 Runtime

- 启动 runtime.sock。
- 向 Node 注册。
- 周期上报资源。
- 接收 Task/Message。
- Drain 时停止接收新 Task，继续上报活动 Task，完成或超时后 Unregister。

## 14. V1.4.1 通信代码映射

| V1.4.1 文件/模块 | V1.4.2 目标 | 处理 |
|---|---|---|
| internal/communication/http/http.go | internal/communication/ipc/frame.go、codec.go | 替换 HTTP 编解码为 UDS Frame/Envelope |
| internal/communication/http/bus.go | internal/communication/ipc/datapool_client.go、subscription.go | 替换 Event Bus HTTP 发布/订阅 |
| internal/communication/http/runtime.go | internal/communication/ipc/node_client.go、dispatcher.go | 替换 Runtime 注册、资源上报、Task Dispatch、Resolve |
| internal/adapter/datapool/api.go | Data Pool IPC handlers | 删除 HTTP Data Pool API |
| internal/adapter/managementapi | 本地管理面适配 | 非跨 Pod 调用接口单独评估保留范围 |
| pkg/contract/ipc.go | pkg/contract/ipc/*.go | 复用 RequestID、Task ACK 语义，重写 Wire DTO |
| pkg/contract/wire.go | 新 Event/Task/Message Wire DTO | 禁止把用户 ABI 与内部 Wire 混在一起 |
| internal/node/eventconsumer | IPC Event Source Adapter | 保留有界消费与并发 |
| internal/runtime/manager | IPC Node Client | 保留资源采集、注册、Drain |
| internal/platform/pluginloader | 固定目录 Loader | 删除 MinIO Store 下载逻辑 |

## 15. IPC 验收测试

| 编号 | 测试 | 预期 |
|---|---|---|
| IPC-01 | UDS 正常连接 | 成功 |
| IPC-02 | Socket 文件不存在 | 明确连接错误 |
| IPC-03 | Socket 权限拒绝 | PERMISSION_DENIED |
| IPC-04 | Frame 分多次写入 | 接收端正确拼帧 |
| IPC-05 | 多帧连续写入 | 接收端逐帧解析 |
| IPC-06 | 长度为 0/超过上限 | 拒绝并关闭连接 |
| IPC-07 | Envelope 版本不支持 | UNSUPPORTED_VERSION |
| IPC-08 | RequestID 不匹配 | 客户端判定协议错误 |
| IPC-09 | 并发 RPC | 不串包、不串响应 |
| IPC-10 | Event 订阅建立 | Node Ready |
| IPC-11 | Event ACK 丢失 | Data Pool 重试，Node 去重 |
| IPC-12 | Node 消费队列满 | 不 ACK，形成背压 |
| IPC-13 | Task ACK 丢失 | Node Resolve，不盲目重派 |
| IPC-14 | Task 重复下发 | Runtime 按 TaskID 幂等 |
| IPC-15 | Runtime 重启 | 新 RuntimeIdentity 注册成功 |
| IPC-16 | Message Gob 解码 | Actor 恢复具体类型 |
| IPC-17 | Message ACK 丢失 | MessageID 重试/去重 |
| IPC-18 | Data Pool 重启 | 旧 ObjRef 失效，错误明确 |
| IPC-19 | 全链路无 HTTP/TCP Pod 间通信 | 验收通过 |
| IPC-20 | UDS 并发与背压压测 | 不丢帧、不死锁、队列有界 |

## 16. 待评审点

1. Frame 和对象最大尺寸的最终值。
2. UDS RPC 连接池规模、每连接并发模型。
3. Event ACK 的 Node 内部队列接收边界。
4. Event/Message 重试间隔、次数和终止策略。
5. Actor Adapter 注册、续租和 PID 失效规则。
6. OBJECT_RETAIN/OBJECT_RELEASE 的调用时机和幂等键。
7. SO_PEERCRED 是否纳入 V1.4.2 的 IPC 身份校验。
8. 管理面 API 是否保留本地 HTTP；无论如何不得用于 Pod 间内部通信。

