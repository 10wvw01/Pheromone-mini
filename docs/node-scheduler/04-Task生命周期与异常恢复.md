# 阶段 4：Task 生命周期与异常恢复设计

- **输入**：需求基线 00、源码分析 01、接口边界 02、模块清单 03
- **目标分支**：feature/node-scheduler
- **目标语义**：At-least-once；不承诺 Exactly-once
- **文档性质**：任务状态、队列确认和进程异常恢复规则

---

## 1. 设计目标与术语

本阶段解决四个问题：

1. Task 在 Local Scheduler、Node Scheduler、共享队列和目标业务进程之间如何流转；
2. 队列消息何时可以确认消费；
3. 进程异常后如何识别和重新派发未完成 Task；
4. 如何区分队列写入重试、全局重新选择和任务执行恢复。

### 1.1 核心术语

| 术语 | 含义 |
|---|---|
| TaskID | 每个被触发的目标函数调用的唯一标识；一个 Event fan-out 产生多个 Task 时，每个 Task 各有自己的 TaskID |
| DeliveryAttempt | 一次跨进程投递尝试；目标进程改变或投递重新执行时递增 |
| ExecutionAttempt | 一次实际业务函数执行尝试；Worker 重新执行时递增 |
| ProcessInstanceID | 业务进程本次启动实例的唯一标识，不能只使用 PID |
| Queue ACK | 队列消费者确认当前队列消息已被可靠接管/处理 |
| Admission ACK | 目标 Local Scheduler 确认 Task 已被本地 Pool 接收 |
| Completion ACK | 业务执行完成结果已被任务状态管理机制确认 |
| Task Journal | 保存 Task 当前权威状态和恢复所需元数据的共享状态记录 |

TaskID 在整个 Task 生命周期中保持不变；DeliveryAttempt 和 ExecutionAttempt 用于区分重复投递和重复执行。

## 2. Task 状态模型

### 2.1 逻辑状态

| 状态 | 含义 | 主要责任方 |
|---|---|---|
| CREATED | Trigger 已生成 Task | Local Scheduler |
| LOCAL_CHECKING | 正在执行源/本地准入检查 | Local Scheduler |
| LOCAL_ACCEPTED | 本地第三方 Pool 已成功接收 | Local Scheduler / Pool |
| INPUT_PENDING | 等待写入 Task Input | Local Scheduler |
| INPUT_QUEUED | 已写入 Task Input，等待 Node Scheduler 接管 | Queue / Local Scheduler |
| NODE_PENDING | Node Scheduler 已接管，等待选择目标进程 | Node Scheduler |
| OUTPUT_PENDING | 已确定目标，等待写入目标 Task Output | Node Scheduler |
| OUTPUT_QUEUED | 已写入目标 Task Output，等待目标进程接收 | Queue / Node Scheduler |
| TARGET_CHECKING | 目标 Local Scheduler 正在二次准入检查 | 目标 Local Scheduler |
| ACCEPTED | 目标第三方 Pool 已成功接收 | 目标 Local Scheduler / Pool |
| RUNNING | 业务 Worker 已开始执行 | Pool / Local Scheduler |
| COMPLETED | 业务执行成功，完成结果已确认 | Pool / Node Scheduler |
| RETRY_PENDING | 因基础设施不确定性等待重新派发/执行 | Node Scheduler |
| FAILED | 明确的最终失败 | 对应责任方 |
| EXPIRED | 超过最大等待时间，任务被明确终止 | Node Scheduler |

LOCAL_ACCEPTED 是本地执行路径的接收状态；跨进程路径经过 INPUT_QUEUED、NODE_PENDING、OUTPUT_QUEUED、TARGET_CHECKING 等状态。

### 2.2 状态转换

    CREATED
      |
      v
    LOCAL_CHECKING
      |-- 本地资源满足且 Pool 入队成功 --> LOCAL_ACCEPTED --> RUNNING --> COMPLETED
      |
      |-- 本地无可用 Worker/资源不足
      v
    INPUT_PENDING --> INPUT_QUEUED
                         |
                         v
                     NODE_PENDING
                         |
              +----------+-----------+
              |                      |
          暂无可用进程             选择目标进程
              |                      |
         保持 NODE_PENDING       OUTPUT_PENDING
              |                      |
         新负载到达                 写 Output
              |                      |
              +----重新选择------ OUTPUT_QUEUED
                                     |
                                     v
                               TARGET_CHECKING
                                  |       |
                         Pool 接收成功   资源拒绝/入队失败
                                  |       |
                                  v       v
                               ACCEPTED  NODE_PENDING
                                  |
                                  v
                                RUNNING
                                  |
                          +-------+-------+
                          |               |
                       成功完成         业务执行失败
                          |               |
                          v               v
                      COMPLETED         FAILED

基础设施异常（进程退出、租约超时、确认不确定）将未完成任务转入 RETRY_PENDING，再按规则重新进入 NODE_PENDING/OUTPUT_PENDING。

### 2.3 终态

COMPLETED、FAILED、EXPIRED 为终态。

- COMPLETED：执行成功并完成确认；
- FAILED：出现明确且不可自动恢复的错误，或业务函数返回失败且没有启用业务级重试策略；
- EXPIRED：等待资源或调度超过配置的最大等待时间。

终态任务不能被普通心跳或负载更新重新激活。若业务明确需要再次执行，应创建新的 Task 或通过单独的业务重试策略生成新的 ExecutionAttempt。

## 3. 两层确认：队列确认与任务执行确认

不能把“从队列读到 Task”当作“Task 已完成”，也不能把“写入 Task Output”当作“目标进程已接收”。

### 3.1 Task Input 确认

推荐语义：

1. Node Scheduler 从 Task Input 读取 Task，先取得一条带租约的消息；
2. Node Scheduler 将 Task 元数据登记到共享 Task Journal；
3. Task Journal 记录成功后，Node Scheduler 才确认 Task Input 消息；
4. 若 Node Scheduler 在登记前崩溃，Task Input 消息保持未确认并在恢复后重新投递；
5. 若 Journal 已登记但 Input ACK 未完成，恢复后可能重复读取；通过 TaskID 去重。

**Input ACK 表示 Node Scheduler 已可靠接管 Task，不表示已经找到目标进程或业务执行完成。**

### 3.2 Task Output 确认

推荐语义：

1. Node Scheduler 将目标分配状态登记到 Task Journal；
2. 将 Task 写入目标 Task Output；
3. 目标 Task Watcher 读取后执行本地二次准入；
4. 目标 Local Scheduler 成功调用第三方 Pool.TryEnqueue 后，更新 Task 状态并发送 Admission ACK；
5. 目标进程只有在 Pool 实际接收成功后才能确认接收；
6. Node Scheduler 收到 Admission ACK 后，将任务标记为 ACCEPTED，并完成该次 Output 投递确认。

如果目标进程在 Pool 入队成功后、Admission ACK 发送前崩溃，恢复时可能重新投递同一 Task。允许重复投递，但必须保留同一个 TaskID，并通过本地/全局去重降低并发重复入队。

### 3.3 Execution Completion ACK

- Pool/执行包装层必须在 Worker 开始执行时报告 RUNNING；
- 业务执行成功后报告 COMPLETED；
- 业务函数返回错误时报告 FAILED，除非另有业务级重试策略；
- Node Scheduler 只有收到并记录完成确认后，才将 Task 标记为 COMPLETED；
- 完成确认丢失时，任务可能被重新派发，允许产生重复执行。

第三方 Pool 当前只有 TryEnqueue，尚无 Started/Completed 回调。该能力必须在接入第三方团队时补齐，否则无法可靠区分“已排队、正在执行、已完成”。

## 4. Task Journal 与状态权威性

### 4.1 必要性

Node Scheduler 有内存中的待调度任务；Local Scheduler 也有已经入本地 Pool 但尚未完成的任务。如果 Task 状态只保存在 Node Scheduler 或业务进程的 Go map/heap 中，相关进程崩溃时任务会丢失，无法满足本次增强版恢复要求。

因此需要一个**不依赖 Node Scheduler 进程内存的 Task Journal**，保存至少：

- TaskID；
- Task Envelope 或可恢复的完整任务描述；
- 当前 Task 状态；
- 当前目标 ProcessInstanceID；
- DeliveryAttempt；
- ExecutionAttempt；
- 最近一次状态更新时间；
- 任务创建时间和最大等待期限；
- 最近错误类别和原因；
- 当前队列投递/确认状态。

### 4.2 推荐状态存放边界

**所有由 Event Trigger 生成的 Task，无论最终走本地 Pool 还是跨进程 Task Input，都必须先登记 Task Journal。** 只有 Journal 成功登记后，Local Scheduler 才能将 Task 入本地 Pool 或提交 Task Input。这样业务进程异常时，Node Scheduler 才能同时恢复本地执行和跨进程执行中的未完成 Task。

本次运行时恢复不要求主机重启后恢复，但要求 Node Scheduler 和 Queue Process 单进程异常后可恢复。

建议由 Queue Process 管理的 POSIX SHM 区域承载 Task Journal/队列确认元数据，使其生命周期不依赖 Node Scheduler 进程。

该 Journal 是任务状态/恢复元数据，不是新的业务数据存储，也不改变 Data SDK 对业务数据的所有权。

如果后续决定不在共享内存中保存 Journal，则必须另行提供同等的进程崩溃恢复状态存储；仅使用 Node Scheduler 普通内存不满足需求。

### 4.3 原子性要求

以下操作需要具备可恢复的提交顺序：

- Task Input 读取与 Journal 接管；
- Journal 目标分配与 Task Output 投递；
- Task Output 投递与 Admission ACK；
- Worker 完成报告与 COMPLETED 状态提交。

允许崩溃后产生重复投递，不允许在无 Journal/队列副本的情况下提前删除唯一任务记录。

具体共享内存锁、事务标记、记录序号和崩溃恢复算法由阶段 5 设计。

## 5. At-least-once 的准确保证范围

本次采用 At-least-once，而不是 Exactly-once。

### 5.1 保证目标

对于已经成功登记到 Task Journal，且未被明确标记为 FAILED/EXPIRED 的 Task（包括本地 Pool 执行路径和跨进程 Task Input 路径）：

- Node Scheduler 崩溃后可以恢复；
- Queue Process 崩溃后可以重新连接并恢复；
- 目标业务进程崩溃后可以重新派发未完成任务；
- 未收到完成确认的任务允许重新执行；
- 每次重派使用相同 TaskID，并增加相应的尝试序号。

### 5.2 允许的重复场景

以下情况可能重复执行：

- Pool 已接收 Task，但 Admission ACK 未送达；
- Worker 已完成业务副作用，但 COMPLETED ACK 未记录；
- 业务进程执行期间异常退出，Node Scheduler 无法判断业务副作用是否已经发生；
- Node Scheduler 在写入 Output 后、更新状态前崩溃。

这属于 At-least-once 的预期行为，不是 Exactly-once。

### 5.3 业务失败与基础设施失败分离

- **基础设施不确定**：进程异常、确认丢失、队列恢复、目标进程失联等，进入恢复/重派流程；
- **业务函数明确返回错误**：默认记录 FAILED，不自动无限重试；
- **业务级重试**：如果业务需要，应由明确的业务策略控制，不与队列写入重试混用。

At-least-once 保证的是未终止任务的交付/执行尝试语义，不保证业务函数必然成功。

### 5.4 最大等待时间的例外

需求已确认 Node Scheduler 待调度任务有最大等待时间，超时后返回明确错误。

因此实际语义应准确表述为：

**在最大等待时间内，对未明确终止的已接收任务采用 At-least-once 恢复；达到 EXPIRED/FAILED 终态的任务不再保证后续执行，但必须保留终态和失败原因。**

不能同时声称“所有任务无条件至少执行一次”又允许等待超时后终止。

## 6. 不同进程异常的恢复规则

### 6.1 业务进程异常退出

检测方式：独立心跳/进程存活监控，不能依赖资源快照是否更新。

处理流程：

1. Node Scheduler 将对应 ProcessInstanceID 标记为 DEAD；
2. 从可调度候选集合中剔除；
3. 找出该实例拥有的 ACCEPTED、RUNNING 或其他未完成 Task；
4. 将未完成 Task 转入 RETRY_PENDING；
5. 重新选择其他健康进程；
6. 原进程重启后以新的 ProcessInstanceID 重新注册；
7. 旧进程代次的负载快照和租约不能继续生效。

如果任务已 COMPLETED 且完成确认已记录，不重新派发。

### 6.2 Node Scheduler 异常退出

恢复要求：

1. 外部进程管理器重启 Node Scheduler；
2. 新 Node Scheduler 连接 Queue Process 管理的共享内存；
3. 扫描/恢复 Task Journal 和未确认队列记录；
4. 恢复 NODE_PENDING、OUTPUT_PENDING、OUTPUT_QUEUED、RETRY_PENDING 等任务；
5. 重新收集业务进程注册和核心资源快照；
6. 不直接信任重启前的进程负载快照；
7. 对已完成任务保留 COMPLETED 状态，不重复派发。

### 6.3 Queue Process 异常退出

恢复要求：

1. 外部进程管理器重启 Queue Process；
2. Queue Process 重新连接已有 POSIX SHM 对象；
3. 校验队列元数据、读写序号和 Task Journal；
4. 恢复未确认消息和队列通知服务；
5. Local Scheduler 和 Node Scheduler 客户端重新 Attach/Subscribe；
6. Watcher 恢复后先检查是否存在待处理消息，再进入阻塞等待。

Queue Process 进程退出不应自动等同于共享内存对象已销毁。共享内存对象的创建、unlink 和重建规则必须在阶段 5 设计清楚。

### 6.4 Node Scheduler 与 Queue Process 同时异常

- 两者重启后，必须从共享内存中的队列状态/Task Journal 恢复；
- 无法判定已确认的任务不得静默删除；
- 状态不一致时按可能未完成处理，允许重复投递；
- 如果共享内存本身不可恢复，应明确报告恢复失败，不能假装 At-least-once 已满足。

### 6.5 主机重启

不承诺主机重启后恢复任务。

POSIX SHM 只用于本机进程间共享，不作为主机重启后的持久化任务存储。

## 7. 重试分类和责任人

| 重试类型 | 触发原因 | 责任方 | TaskID 是否变化 |
|---|---|---|---|
| Task Input 写入重试 | Input 满载/暂时不可写 | 源 Local Scheduler | 不变 |
| Task Output 写入重试 | Output 满载/暂时不可写 | Node Scheduler | 不变 |
| 目标进程重新选择 | 目标拒绝、失联或资源快照失效 | Node Scheduler | 不变 |
| 待调度重试 | 当前没有合适进程 | Node Scheduler | 不变 |
| 进程异常恢复 | 目标进程退出，Task 未完成 | Node Scheduler | 不变 |
| 业务函数重试 | 函数返回错误 | 业务策略（默认不自动重试） | 原 Task 或新 Task 由业务策略确定 |

队列写入重试只解决消息暂时无法写入，不代表业务 Task 已经执行失败。

## 8. 重复任务识别

至少在两个位置识别 TaskID：

1. Node Scheduler：避免相同 TaskID 被重复登记成两个独立 Task；
2. 目标 Local Scheduler：避免相同 TaskID 在同一进程实例中被重复入队。

处理原则：

- 已 COMPLETED：返回已完成确认，不重新执行；
- 已 ACCEPTED/RUNNING：返回当前状态，不重复并发入队；
- 未接收或投递未完成：允许继续接收/重派；
- 原执行进程已 DEAD 且任务未完成：允许新的 ExecutionAttempt；
- 任何去重状态都不能把未确认完成任务错误标记为 COMPLETED。

## 9. Event fan-out 与 Task 独立性

一个 Event 可能匹配多个目标动作，因此：

- 每个目标动作生成独立 TaskID；
- 每个 Task 独立记录状态和错误；
- 一个 Task 成功、本地或跨进程接收，不代表其他 Task 成功；
- 一个 Task 失败不能自动撤销已经被其他 Pool 接收的 Task；
- EventTriggerNotify 的同步错误应能识别部分成功情况；
- Task 的异步后续失败由 Task 状态/错误反馈机制单独通知。

## 10. 需要在阶段 5 解决的恢复技术细节

| 编号 | 设计问题 | 必须满足的结果 |
|---|---|---|
| R-01 | Task Journal 共享内存布局 | Node Scheduler 重启后可恢复待调度和在途 Task |
| R-02 | Task Input ACK 时机 | Node 接管前不丢失唯一副本 |
| R-03 | Task Output ACK 时机 | 目标 Pool 接收前不误确认 |
| R-04 | 共享内存并发状态原子性 | 崩溃中断写操作后可识别和修复 |
| R-05 | 进程启动代次 | 避免 PID 复用和旧进程迟到消息污染新实例 |
| R-06 | 任务租约/超时 | 识别失联的接收方和执行方 |
| R-07 | Pool 执行回调 | 可靠报告 Started/Completed/Failed |
| R-08 | 重复投递去重 | 同 TaskID 不并发重复入队；不误吞未完成任务 |
| R-09 | Task 最大等待时间 | 过期任务明确进入 EXPIRED 并保留错误原因 |
| R-10 | Queue Process 重启 | SHM 重新 Attach 后恢复队列和 Journal |

## 11. 阶段 4 结论

At-least-once 的关键不是简单增加重试次数，而是：

1. TaskID 在全生命周期保持稳定；
2. 队列消息在被下游可靠接管前不能确认删除；
3. Task 状态不能只保存在 Node Scheduler 进程内存；
4. Pool 必须提供执行开始/完成反馈；
5. 进程异常后对未确认完成的任务重新派发；
6. 允许重复执行，业务函数负责幂等；
7. 超时/失败必须是显式终态，不能静默丢弃。

**阶段 4 完成。下一阶段：将需求、源码继承、接口边界、队列和任务恢复规则合并为完整协作设计。**

## 12. 正式 F4 落地补充（2026-12-08）

- 采用每个随机 ProcessInstanceID 的独占 flock 生命周期锁作为内核退出证据；同一稳定 ProcessID 仍有单消费者锁。心跳超时且实例锁仍持有时仅 SUSPECT，不误重派 RUNNING。外部 supervisor 负责长期卡死进程终止/重启。
- 所有正常 Task 在发布 Input 前已登记。为使终态回收后迟到队列消息不能复活任务，正式 F4 Input Watcher 对缺失 Journal 的消息明确记录并 ACK 丢弃，不再从未登记 Input 重建。Journal 是任务状态权威；InputQueued 也可直接从 Journal 接管。
- 完成确认由共享 Journal CAS 提交；当前实例仍在执行时的临时写入错误只重试确认、不重跑函数；旧记录版本/执行代次无权覆盖新状态。业务错误默认 FAILED，明确的关闭取消可进入 RETRY_PENDING。
- 终态保留期限默认 60s，可配置；到期按旧副本、最新副本顺序清空，安全复用记录槽。任务状态查询是保留期内的查询，不是永久历史归档。旧实例锁文件不得在 namespace 运行期间删除。
- 真实第三方数据有效性和 Pool 回调契约仍待联调；F4 使用正式 Local Service 和 Mock Worker 的独立测试进程进行故障注入，F5 验证独立业务 demo 和真实 POSIX SHM 数据链。

实际结果见 [F4 验收报告](09-F4-任务可靠性与异常恢复验收报告.md)。
