# Pheromone-mini V1.5.0 设计文档

本目录维护 Pheromone-mini V1.5.0 的冻结软件设计基线。

冻结说明：V1.5.0 冻结系统架构、用户开发契约、SO ABI、IPC 消息语义、对象生命周期和调度行为。各文档末尾的“实现阶段核对项”用于落实配置默认值、实现细节和测试验证，不得擅自改变已冻结的接口与行为语义。任何语义变更必须单独提出设计变更并评审。

## 当前状态

- 版本：V1.5.0
- 代码基线：`V1.4.1-hardening`
- 开发分支：`feature/v1.5.0-shm-datapool-ipc`
- 冻结日期：2026-12-23
- 阶段：总体软件架构设计已评审通过；详细软件设计基线已冻结，进入实现阶段
- 用户开发契约：V1.0，已冻结

## 文档目录

| 文档 | 内容 | 状态 |
|---|---|---|
| [01-总体软件架构设计](./01-总体软件架构设计.md) | 系统边界、Pod 职责、IPC、共享内存数据池、事件与任务链路、部署和迁移原则 | 冻结版 |
| [02-用户开发契约与 SO ABI 详细设计](./02-用户开发契约与SO-ABI详细设计.md) | Put/Get、Task、Message、app.json、SO 导出和 Gob 类型注册 | 详细设计冻结版（实现阶段核对项见文末） |
| [03-IPC 通信协议详细设计](./03-IPC通信协议详细设计.md) | UDS Frame、Envelope、请求响应、订阅、ACK、幂等、背压 | 详细设计冻结版（实现阶段核对项见文末） |
| [04-Unified Data Pool 详细设计](./04-Unified-Data-Pool详细设计.md) | mmap Arena、对象索引、分配器、Put/Get、引用生命周期、Event Pending Slot | 详细设计冻结版（实现阶段核对项见文末） |
| [05-Node Scheduler 详细设计](./05-Node-Scheduler详细设计.md) | 配置注册、SO 校验、Event 匹配、Task/Message、资源调度和状态管理 | 详细设计冻结版（实现阶段核对项见文末） |
| [06-Business Runtime 详细设计](./06-Business-Runtime详细设计.md) | Runtime 注册、队列、Worker、Plugin Loader、Data SDK Client、Actor Adapter | 详细设计冻结版（实现阶段核对项见文末） |
| [07-部署与运维详细设计](./07-部署与运维详细设计.md) | HostPath、Socket 权限、启动依赖、Ready、重启和运维 | 详细设计冻结版（实现阶段核对项见文末） |
| [08-测试与验收详细设计](./08-测试与验收详细设计.md) | ABI、IPC、共享内存、调度回归、跨 Pod E2E、异常和性能 | 详细设计冻结版（实现阶段核对项见文末） |

## 设计约束

1. 以 V1.4.1-hardening 为代码基线，优先复用已验证的资源管理、调度、任务状态和 Worker Pool 能力。
2. 用户开发契约 V1.0 是上层兼容基线；底层重构不得擅自改变用户接口。
3. 单台 Linux 服务器部署三个 Pod，分别为 Node Scheduler、Unified Data Pool 和 Business Runtime。全链路只有一个业务进程。所有跨 Pod 通信使用 Unix Domain Socket IPC。
4. 所有跨 Pod 对象均序列化传输，接收端反序列化；禁止跨进程传递 Go 指针或裸内存地址。
5. app.json 和业务 SO 使用宿主机固定目录，由指定 Pod 只读挂载。
6. 统一数据池使用共享内存作为业务对象存储介质，不做业务数据 IO 落盘。
7. V1.5.0 不承诺跨节点调度、持久化恢复或 exactly-once。
8. PID 是业务进程 ID，复用 RuntimeIdentity.ProcessID；Actor 固定运行在 Business Runtime 进程内，与该进程共用 PID，不单独部署。
9. 当前场景按串行方式处理 Event，不设置独立事件标识，不做事件去重；一次 Put 产生一个 Event，EVENT_ACK 通过该 Event 携带的 ObjRef 关联。Node Scheduler 直接比较 Event 的 AppName、Category、Type 与 app.json 中的触发规则，不建立事件匹配键或索引表。
10. IPC 跨 Pod 传输采用序列化 Frame：Put/Get 数据面传业务对象字节，Event/Task 传 ObjRef 引用，Message 同时传 Gob 消息字节和 ObjRef 引用。
11. Data Pool 对 Event 只发起一次通知尝试；通知失败或 ACK 超时返回 NotifyError，不自动重投，避免没有去重机制时重复创建下游工作项。
