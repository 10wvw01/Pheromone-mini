# V1.4.2 用户开发契约与 SO ABI 详细设计

- 版本：V1.4.2
- 文档状态：详细设计草案，待评审
- 上层基线：用户开发契约 V1.0（已审查通过）
- 代码基线：V1.4.1-hardening
- 目标分支：feature/v1.4.2-shm-datapool-ipc

> 本文细化已冻结的用户开发契约，不增加 Data SDK 公开方法，不改变 Put/Get、Task、Message 和 app.json 的业务语义。具体 Go 类型和字段是 V1.4.2 的 ABI 草案，评审通过后再冻结。

## 1. 目标与边界

本文明确：

1. 业务代码导入的公共 API 包及 Go 类型。
2. DataSDK.Put/Get 的参数、返回值、上下文和错误语义。
3. Task 函数和 MessageBuilder 的导出签名。
4. Event、ObjRef、PID、Task、Message 的用户可见字段。
5. app.json 的完整字段、约束和示例。
6. SO 文件组织、函数符号查找、插件 ABI 和 Gob 类型注册。
7. 业务开发人员需要遵守的编译、类型和序列化规则。

底层 IPC Frame、共享内存布局、调度状态和对象回收不属于用户 ABI。

## 2. 公共包与 ABI 稳定性

建议保留 V1.4.1 已有公共包路径 `triggerEngine/pkg/taskapi`，在该包中统一定义用户 ABI 类型，避免 Task 函数签名引用多个互不兼容的公共包。

建议文件：

```text
pkg/taskapi/
├── types.go       # ObjRef、PID、Event、Task、Message
├── datasdk.go     # DataSDK、Put/Get
├── handlers.go    # FuncHandler、MessageBuilder、Actor
└── errors.go      # 公开错误类型和错误码
```

Node Scheduler、Business Runtime、业务 SO 和 Actor Adapter 必须依赖同一模块路径、同一版本的 `pkg/taskapi`。不得在业务 SO 中复制定义这些 ABI 类型。

## 3. 公共数据类型

### 3.1 ObjRef

```go
package taskapi

type ObjRef struct {
    ID   string `json:"id"`
    Type string `json:"type"`
}
```

语义：

- ID 是 Data Pool 生成的不透明引用令牌。
- Type 是业务对象 Go 结构体类型名。
- ObjRef 不包含共享内存地址、文件路径、进程内指针或可供用户自行解引用的偏移。
- ObjRef 只能由 Put 返回或由框架通过 Task/Message 注入。
- ID 内部可携带 Pool Epoch/随机标识信息，但不得依赖其字符串格式。

### 3.2 PID

```go
package taskapi

type PID struct {
    ProcessID string `json:"process_id"`
}
```

语义：

- PID 是业务进程 ID，用于标识产生业务数据的来源进程，不是 Actor 实例 ID。
- 一个 Business Runtime 进程对应一个 PID；运行在该进程 Pod 内的 Actor 与业务进程共用同一个 PID。
- PID 复用 Runtime 注册时由 Node 分配的 `RuntimeIdentity.ProcessID`，由 Runtime 注册响应返回，并绑定该 Runtime 的 UDS Endpoint。
- PID 在框架内作为进程级路由身份；不直接使用容器内裸 `os.Getpid()` 作为跨 Pod 路由键，因为不同 Pod 的 PID namespace 中可能出现相同数值。
- Task 执行时沿用触发该 Task 的来源 PID，不替换为当前执行 Runtime 的 PID。
- Task/Actor 使用 DataSDK.Put 写入新对象时，SDK 将当前绑定的来源 PID 传给 Data Pool。
- Event → Task → Event → Message 链路中，PID 保持业务来源进程身份不变。

### 3.3 EventKey 与 Event

EventKey 标识一次由 Put 产生的具体数据事件，不是规则匹配键。

```go
package taskapi

type EventKey struct {
    AppName   string `json:"app_name"`
    PoolEpoch string `json:"pool_epoch"`
    ObjRefID  string `json:"obj_ref_id"`
}

// Digest 返回 EventKey 的稳定、无歧义摘要，供内部 OwnerKey 使用。
func (k EventKey) Digest() string

type Event struct {
    EventKey EventKey  `json:"event_key"`
    AppName  string    `json:"app_name"`
    Category string    `json:"category"`
    Type     string    `json:"type"`
    Objs     []*ObjRef `json:"objs"`
    Pid      *PID      `json:"pid"`
}
```

EventKey 由 Data Pool 在 ObjRef 生成后派生，唯一身份为 `(AppName, PoolEpoch, ObjRef.ID)`。不依赖 ObjRef.ID 的内部字符串格式，也不额外生成随机 EventID。当前一次 Put 产生一个 ObjRef 和一个 Event，因此 AppName、PoolEpoch 与 ObjRef.ID 共同唯一确定该 Event。

Category 仅允许：

- `task`：用于匹配 functions。
- `actor`：用于匹配 messages。

V1.4.2 一次 Put 产生一个 Event，Event.Objs 当前只有一个元素。保留切片形态用于未来扩展。

Event 是 Node Scheduler 和 MessageBuilder 使用的逻辑事件，不含 Bucket、Key、共享内存地址或 Go 指针。

### 3.4 Task

```go
package taskapi

type Task struct {
    SoName   string    `json:"so_name"`
    FuncName string    `json:"func_name"`
    Objs     []*ObjRef `json:"objs"`
    Pid      *PID      `json:"pid"`
}
```

Task 是传入用户函数的稳定 ABI 对象。TaskID、AppName、EventKey、Deadline、RuntimeIdentity、资源需求、Artifact SHA、Trace 等调度元数据放在框架内部 TaskEnvelope，不暴露为用户必须处理的字段。

### 3.5 Message

```go
package taskapi

type Message struct {
    Msg  any       `json:"msg"`
    Objs []*ObjRef `json:"objs"`
    Pid  *PID      `json:"pid"`
}
```

Message 是 Actor.OnMessage 接收的业务消息：

- Msg 是 MessageBuilder 返回的具体业务消息值。
- Objs 是附带的数据对象引用。
- Pid 是业务来源身份。
- MessageID、AppName、投递重试次数和 ACK 状态放在框架内部 MessageEnvelope，不要求业务处理。

## 4. Data SDK 详细接口

### 4.1 唯一公开方法

```go
package taskapi

type DataSDK struct {
    // client / appName / pid / ctx / timeout 均为框架内部字段，不向业务导出。
}

type NotifyError struct {
    ObjRef  ObjRef
    EventKey EventKey
    Cause   error
}

func (e *NotifyError) Error() string
func (e *NotifyError) Unwrap() error

func (s *DataSDK) Put(obj any) (ObjRef, error)
func (s *DataSDK) Get(ref *ObjRef, dst any) error
```

业务侧只能使用 Put/Get。不得增加公开的 Bucket、Key、Options、Commit、Notify、Consume、Release 或共享内存访问方法。

### 4.2 SDK 上下文注入

DataSDK 实例由框架创建并注入，内部绑定：

- AppName：当前 App。
- PID：当前业务进程的进程级身份；Actor 与所在业务进程共用该 PID，Task 沿用来源 PID。
- Context：Actor 生命周期或 Task 执行生命周期。
- IPC Client：连接 Unified Data Pool 的 UDS Client。
- Operation Timeout：Put/Get 的内部操作超时。

因为冻结接口没有显式 context 参数，Put/Get 使用 SDK 创建时注入的 Context，并使用框架配置的操作超时。Task 被取消时，SDK 的内部 Context 随之取消。

业务代码不得自行构造 DataSDK。框架初始化函数只供 Node/Runtime 内部装配使用，不属于用户业务 API。

### 4.3 Put 输入规则

允许：

```go
ref, err := sdk.Put(&SessionDataA{SessionID: "s-001"})
```

也允许：

```go
value := SessionDataA{SessionID: "s-001"}
ref, err := sdk.Put(value)
```

要求：

1. 顶层对象必须是具名 Go struct，或指向具名 Go struct 的非 nil 指针。
2. 顶层对象类型名必须与 app.json objects.type 完全一致。
3. 顶层匿名 struct、map、slice、基础类型、nil 和未登记类型拒绝写入。
4. 一个 App 内对象类型名唯一；不同 Go package 不得在同一 App 中使用相同结构体类型名。
5. 对象通过 encoding/json 序列化；字段按 Go JSON 规则处理。
6. 序列化失败不分配对象空间。
7. SDK 自动附带 AppName、ObjectType 和 PID，不要求业务传入。

### 4.4 Put 内部步骤

1. 检查 SDK 实例、Context 和输入对象。
2. 通过 reflect 获取具名 struct 类型名。
3. JSON Marshal。
4. 生成 PutObject IPC 请求，附带 AppName、ObjectType、PID 和序列化字节。
5. Data Pool 校验 App/Type 映射并预留事件队列容量。
6. Data Pool 在共享内存分配空间并写入对象。
7. Data Pool 生成 ObjRef 和 ObjectMeta。
8. Data Pool 根据 app.json objects 映射构建 Event。
9. Data Pool 尝试向 Node Scheduler 投递 Event。
10. 返回 ObjRef 和相应结果。

### 4.5 Put 返回与错误语义

| 结果 | ObjRef | error | 业务处理 |
|---|---|---|---|
| 输入校验失败 | 零值 | INVALID_OBJECT | 修正对象 |
| 对象类型未登记 | 零值 | OBJECT_TYPE_NOT_REGISTERED | 修正 app.json/类型 |
| 共享内存不足 | 零值 | POOL_FULL | 框架容量问题 |
| Event 队列无法预留 | 零值 | EVENT_BACKPRESSURE | 稍后重试 Put |
| 写入成功、Event 已被 Node 确认接收 | 有效 | nil | 正常使用 ObjRef |
| 写入成功、首次 Event 通知未确认 | 有效 | NotifyError | 不得重复 Put，由框架重试 |

NotifyError 必须能通过 `errors.As` 或稳定错误码识别，并包含有效 ObjRef/EventKey 等诊断上下文。业务代码不能把 NotifyError 等同于“数据没有写入”，也不得重新 Put 同一业务对象。

对于 Task 函数，NotifyError 表示对象已提交、Event 仍由框架重试，不应直接作为业务执行失败返回。业务代码应识别该类型并按“已提交、待通知”处理；其他 Put 错误仍按失败处理。示例：

```go
ref, err := sdk.Put(&ResultDataB{SessionID: input.SessionID, Result: output})
if err != nil {
    var notifyErr *taskapi.NotifyError
    if errors.As(err, &notifyErr) {
        // ref 有效；不要重复 Put。Event Delivery Manager 正在重试。
        log.Printf("object committed, event pending: %s", ref.ID)
        return nil
    }
    return err
}
_ = ref
```

Actor 调用 Put 时也必须区分 NotifyError 与写入失败；可保留有效 ObjRef 并由框架重试通知。

Data Pool 的待投递事件队列仅驻留内存。Data Pool 进程崩溃时不承诺待投递事件恢复。

### 4.6 Get 输入规则

```go
var data SessionDataA
if err := sdk.Get(&ref, &data); err != nil {
    return err
}
```

要求：

- ref 必须非 nil。
- dst 必须是非 nil 指针。
- dst 指向具名 struct。
- dst 的类型名必须与 ref.Type 一致。
- AppName 由 SDK 注入，Data Pool 校验对象归属。
- 不向业务返回原始字节、内存地址或内部对象元数据。

### 4.7 Get 错误语义

| 错误码 | 含义 |
|---|---|
| INVALID_OBJREF | ObjRef 为空或格式非法 |
| OBJECT_NOT_FOUND | 对象不存在 |
| OBJECT_EXPIRED | 对象已被回收或 Pool Epoch 已变化 |
| OBJECT_TYPE_MISMATCH | ref.Type 与 dst 类型不一致 |
| APP_SCOPE_MISMATCH | ObjRef 不属于当前 SDK App |
| DECODE_ERROR | JSON 反序列化失败 |
| DATA_POOL_UNAVAILABLE | IPC 连接或 Data Pool 不可用 |
| OPERATION_TIMEOUT | 操作超时 |

## 5. 用户函数 ABI

### 5.1 Task 函数

```go
package taskapi

// 使用类型别名，确保 plugin.Lookup 返回的普通函数值可以直接断言。
type FuncHandler = func(task Task, sdk *DataSDK) error
```

用户导出函数：

```go
func TaskA(task taskapi.Task, sdk *taskapi.DataSDK) error {
    if len(task.Objs) != 1 {
        return errors.New("INVALID_INPUT_OBJECTS")
    }

    var input SessionDataA
    if err := sdk.Get(task.Objs[0], &input); err != nil {
        return err
    }

    output := process(input)

    _, err := sdk.Put(&ResultDataB{
        SessionID: input.SessionID,
        Result:    output,
    })
    return err
}
```

Task 函数要求：

- 必须导出，名称符合 Go 标识符规则。
- 必须严格匹配签名。
- 不接收 context、Bucket、Key、原始字节或共享内存地址。
- 函数通过 task.Objs 获取输入。
- 函数通过 sdk.Put 写入输出。
- 函数之间不直接调用。
- 返回 error 表示函数执行失败；nil 表示业务函数成功完成。

### 5.2 MessageBuilder

```go
package taskapi

type MessageBuilder = func(event Event, sdk *DataSDK) (any, error)
```

示例：

```go
func NewResultNotify(event taskapi.Event, sdk *taskapi.DataSDK) (any, error) {
    if len(event.Objs) != 1 {
        return nil, errors.New("INVALID_EVENT_OBJECTS")
    }

    var result ResultDataB
    if err := sdk.Get(event.Objs[0], &result); err != nil {
        return nil, err
    }

    return &ResultNotify{
        SessionID: result.SessionID,
        Code:      0,
    }, nil
}
```

MessageBuilder：

- 在 Node Scheduler 侧加载 SO 并执行。
- 根据 Event 和 DataSDK 构造业务消息。
- 返回值必须是 Gob 可编码且已注册的具体类型。
- 不进入 Runtime Task Queue，不消耗业务 Task 资源配额。
- 构造失败时按 Message 构建失败处理，不投递空消息。

### 5.3 Actor.OnMessage

```go
type Actor interface {
    OnMessage(m Message)
}
```

示例：

```go
func (a *SessionActor) OnMessage(m taskapi.Message) {
    notify, ok := m.Msg.(*ResultNotify)
    if !ok {
        return
    }

    var result ResultDataB
    if len(m.Objs) > 0 {
        if err := a.sdk.Get(m.Objs[0], &result); err != nil {
            return
        }
    }

    a.completeSession(notify.SessionID, result)
}
```

OnMessage 的具体执行由 Actor Adapter 完成。V1.4.2 保持无返回值接口；Adapter 捕获 panic，并将调用完成/失败转化为内部 Message ACK/状态。

## 6. Gob 类型注册规则

### 6.1 为什么使用 Gob

Message.Msg 的静态类型是 any。JSON 将接口动态值解码为 map[string]any，不能保证恢复成用户定义的 *ResultNotify。Gob 支持接口动态值编码，但要求两端注册具体类型。

### 6.2 类型定义和注册

业务公共包：

```go
package business

type ResultNotify struct {
    SessionID string
    Code      int
}

func init() {
    gob.Register(&ResultNotify{})
}
```

Node Scheduler 通过 plugin.Open 加载 MessageBuilder 所在 SO；SO 导入业务公共消息类型包，因此触发对应 init 注册。承载 Actor Adapter 的 Business Runtime 进程也必须导入同一公共包，使本进程完成相同类型注册。

### 6.3 Gob 约束

- 具体消息类型必须在发送端和接收端注册。
- 类型名和 Go package import path 必须稳定。
- 消息结构体需要导出可编码字段。
- 不允许把函数、channel、mutex、unsafe.Pointer 等放入消息。
- 不允许在同一进程重复注册冲突的 Gob 名称。
- Gob 解码失败、未注册类型和版本不兼容必须返回明确错误。
- Gob 仅用于 Message.Msg；业务对象仍使用 JSON。

## 7. app.json Schema

### 7.1 完整示例

```json
{
  "app_name": "smf-demo",
  "objects": [
    {
      "type": "SessionDataA",
      "event": {
        "category": "task",
        "type": "data-a-ready"
      }
    },
    {
      "type": "ResultDataB",
      "event": {
        "category": "actor",
        "type": "data-b-ready"
      }
    }
  ],
  "functions": [
    {
      "so_name": "libvoicetask.so",
      "func_name": "TaskA",
      "resource": {
        "cpu_cores": 0.5,
        "memory_mb": 64
      },
      "trigger_events": [
        {
          "category": "task",
          "type": "data-a-ready"
        }
      ]
    }
  ],
  "messages": [
    {
      "so_name": "libvoicetask.so",
      "func_name": "NewResultNotify",
      "attach_objs": true,
      "trigger_events": [
        {
          "category": "actor",
          "type": "data-b-ready"
        }
      ]
    }
  ]
}
```

### 7.2 顶层字段

| 字段 | 类型 | 必填 | 含义 |
|---|---|---|---|
| app_name | string | 是 | App 唯一名称 |
| objects | array | 是 | 对象类型到语义 Event 的映射 |
| functions | array | 是 | Event 到 Task 函数的映射 |
| messages | array | 否 | Event 到 MessageBuilder 的映射 |

V1.4.2 当前 app.json 描述一个 App；是否扩展为多 App 聚合配置不在本次 ABI 草案范围内。

### 7.3 objects

| 字段 | 类型 | 必填 | 含义 |
|---|---|---|---|
| type | string | 是 | 具名 Go struct 类型名 |
| event.category | string | 是 | task 或 actor |
| event.type | string | 是 | 业务语义事件名称 |

规则：

- type 在当前 App 内唯一。
- 每个 type 只能配置一个 Event。
- 不同 type 可以映射到相同 Category/Type。
- category 只能是 task 或 actor。
- 不允许空事件类型。
- Data Pool 用该配置校验 Put 并构建 Event。

### 7.4 functions

| 字段 | 类型 | 必填 | 含义 |
|---|---|---|---|
| so_name | string | 是 | 宿主机 SO 目录中的文件名 |
| func_name | string | 是 | SO 导出的 Task 函数名 |
| resource.cpu_cores | number | 是 | CPU 资源需求，单位核 |
| resource.memory_mb | integer | 是 | 内存需求，单位 MiB |
| trigger_events | array | 是 | 触发该 Task 的 Event 集合 |

规则：

- trigger_events.category 必须为 task。
- 同一函数可以绑定多个 Event。
- 一个 Event 可以匹配多个函数。
- 函数名在 App 内全局唯一。
- CPU 和内存需求必须大于零。
- so_name 只能是文件名，不允许目录穿越和绝对路径。

### 7.5 messages

| 字段 | 类型 | 必填 | 含义 |
|---|---|---|---|
| so_name | string | 是 | MessageBuilder 所在 SO |
| func_name | string | 是 | 导出的 MessageBuilder 名称 |
| attach_objs | boolean | 是 | 是否将 Event.Objs 复制到 Message.Objs |
| trigger_events | array | 是 | 触发消息构建的 Event 集合 |

规则：

- trigger_events.category 必须为 actor。
- func_name 必须唯一且导出。
- attach_objs=true 时，Message.Objs 使用 Event.Objs；false 时为空切片。
- MessageBuilder 返回的 Msg 必须是 Gob 已注册类型。
- messages 中的 func_name 与 functions 中的 func_name 也不得冲突。

### 7.6 配置校验

Node Scheduler 和 Data Pool 必须使用同一份 Schema 规则：

1. 严格 JSON 解析，拒绝未知字段和尾随多余 JSON。
2. 检查 app_name、数组和必填字段。
3. 检查命名规则和 App 内唯一性。
4. 检查 Event Category。
5. 检查 functions/messages 的 Event 类别约束。
6. 检查 SO 文件名和文件存在性。
7. Node Scheduler 额外校验 SO ELF、SHA256 和 ABI。
8. Data Pool 只需校验 objects 段，不加载 SO。
9. 两个 Pod 计算同一 app.json SHA256，启动握手时必须一致。

## 8. SO 文件和构建 ABI

### 8.1 文件组织

```text
/srv/pheromone-mini/v1.4.2/so/
└── libvoicetask.so
```

同一个 SO 可以同时导出多个 Task 函数和 MessageBuilder。SO 由 Node Scheduler 和 Business Runtime 从相同宿主机只读目录加载，不通过 IPC 传输文件字节。

### 8.2 插件加载

Node Scheduler：

1. 读取 app.json 中 messages 的 so_name。
2. 定位固定 SO 目录。
3. 校验文件大小、SHA256、ELF 类型、架构和 ABI。
4. plugin.Open。
5. Lookup MessageBuilder 函数名。
6. 断言为 taskapi.MessageBuilder。
7. 缓存 Plugin 和函数符号。

Runtime：

1. 接收内部 TaskEnvelope。
2. 根据 so_name 定位固定 SO 目录。
3. 核对 Task 中的 SHA256 与当前文件。
4. 校验平台/ABI。
5. plugin.Open。
6. Lookup func_name。
7. 断言为 taskapi.FuncHandler。
8. 缓存 Plugin 和函数符号。

### 8.3 Go Plugin 约束

- Linux 目标平台。
- Go 1.24.13 初始基线。
- 相同 GOOS/GOARCH。
- 相同 Go 工具链版本。
- 相同公共依赖版本和模块路径。
- 相同构建参数及兼容的 CGO 环境。
- 插件与宿主二进制整批构建、整批发布。
- 不复用 V1.4.1 的旧 ABI SO。
- 进程内插件不支持可靠卸载；不做热替换。

## 9. 用户完整开发样例

```go
package business

type SessionDataA struct {
    SessionID string
    Payload   []byte
}

type ResultDataB struct {
    SessionID string
    Result    []byte
}

type ResultNotify struct {
    SessionID string
    Code      int
}

func init() {
    gob.Register(&ResultNotify{})
}

func TaskA(task taskapi.Task, sdk *taskapi.DataSDK) error {
    if len(task.Objs) != 1 {
        return errors.New("INVALID_INPUT")
    }

    var input SessionDataA
    if err := sdk.Get(task.Objs[0], &input); err != nil {
        return err
    }

    result := process(input.Payload)

    _, err := sdk.Put(&ResultDataB{
        SessionID: input.SessionID,
        Result:    result,
    })
    return err
}

func NewResultNotify(event taskapi.Event, sdk *taskapi.DataSDK) (any, error) {
    if len(event.Objs) != 1 {
        return nil, errors.New("INVALID_EVENT")
    }

    var result ResultDataB
    if err := sdk.Get(event.Objs[0], &result); err != nil {
        return nil, err
    }

    return &ResultNotify{SessionID: result.SessionID, Code: 0}, nil
}
```

Actor 侧：

```go
func (a *SessionActor) OnMessage(m taskapi.Message) {
    notify, ok := m.Msg.(*ResultNotify)
    if !ok {
        return
    }
    a.finish(notify.SessionID)
}
```

## 10. ABI 兼容性和验收

必须覆盖以下测试：

| 编号 | 测试 | 预期 |
|---|---|---|
| ABI-01 | 正确 Task 函数签名 | Lookup 和类型断言成功 |
| ABI-02 | Task 函数参数类型不一致 | 启动校验或加载失败 |
| ABI-03 | MessageBuilder 正确签名 | Lookup 和类型断言成功 |
| ABI-04 | 未导出函数 | 配置校验失败 |
| ABI-05 | SO 文件不存在 | Node Ready 失败 |
| ABI-06 | SO SHA256 不一致 | Runtime 拒绝加载 |
| ABI-07 | SO 架构不一致 | 加载前拒绝 |
| SDK-01 | Put 已登记 struct 指针 | 返回有效 ObjRef |
| SDK-02 | Put 未登记类型 | 返回零 ObjRef 和错误 |
| SDK-03 | Put 匿名 struct/map/nil | 返回零 ObjRef 和错误 |
| SDK-04 | Get 正确类型 | 反序列化成功 |
| SDK-05 | Get 错误类型 | TYPE_MISMATCH |
| SDK-06 | Data Pool 不可用 | DATA_POOL_UNAVAILABLE |
| SDK-07 | 写入成功但通知失败 | 有效 ObjRef + NotifyError |
| MSG-01 | 两端均注册 Gob 类型 | 恢复原具体类型 |
| MSG-02 | Actor 未注册消息类型 | 返回解码错误 |
| MSG-03 | attach_objs=true | Message.Objs 与 Event.Objs 一致 |
| MSG-04 | attach_objs=false | Message.Objs 为空 |

## 11. 待评审点

以下内容属于实现前需要确认的细节，不改变已经冻结的业务模型：

1. SDK 操作超时和最大对象尺寸的默认值。
2. app.json 是否在 V1.4.2 严格限定单 App。
3. Runtime 注册响应中的 ProcessID 如何映射为 taskapi.PID（本设计已确定共用同一进程身份）。
4. Gob 消息类型包的目录和构建依赖组织。
5. SO SHA256 是 Node 启动时计算一次，还是每次 Runtime 首次加载时重新校验（建议启动计算并在 Runtime 首次加载时复核）。

