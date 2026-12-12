# 共享任务队列直读直写实现

适用版本：Pheromone-mini V0.7.0；当前分支 `feature/v07-shm-pool-datasdk`；实现核对基准 [`0e654b2e25fe`](https://github.com/10wvw01/Pheromone-mini/tree/0e654b2e25fe49e6a45f735fdcf45d000ecf93e7)。本文描述已存在的实现，实验专用能力及未验收范围单独标明。

## 1. 启用与职责

最新 A→D 性能组选择 --queue-backend shared --direct-readable --lock-wait futex。普通部署未设置 PHEROMONE_CHAIN_QUEUE_CONFIG 时走 RPC。shared 由同一配置路径启用，所有参与进程须匹配布局，不混用。直连可读由 PHEROMONE_CHAIN_DIRECT_READABLE=1 启用；PHEROMONE_CHAIN_LOCK_TIMER=1 是仍可用的定时等待对照。默认 futex 锁等待并不等于 futex 互斥锁。

Queue Process 负责创建/恢复共享区、控制面、订阅、回收与状态事件。shared 路径的 TRY_WRITE、RECEIVE、RENEW_LEASE、TRANSFER、ACK、REJECT 在调用者进程内执行同一 Queue handler，不通过逐任务 UDS RPC。其他操作继续走控制连接。Queue 仍会转发 WRITABLE、JOURNAL_WRITABLE 等事件。

## 2. 映射与事务

Queue 监听 queue.sock 与 queue.sock.shm（unixpacket）。同 UID 的客户端经 SO_PEERCRED 校验，由 SCM_RIGHTS 接收 Control SHM 文件描述符。每次授权独立 open（不能 dup 同一 flock open-file-description），客户端再按共享注册表及部署配置映射任务 lane。控制区记录 ABI、部署摘要、Epoch、Dirty、Events、Released、RegistryRevision。shared 实验信任同 UID 的协作进程，不承诺不可信进程隔离或每 lane 页级权限隔离。

Client.callRequest 根据配置选择 callSharedRequest；callShared 组装请求身份与载荷，withTracedSharedTransaction 内刷新 Output 注册映射、重建当前消费者视图并执行 handleLocked。请求结果不明时保存原请求；仍有部分 JSON 请求编码用于协议/重放，不是完全消除 JSON。

共享事务：进程内 sync.Mutex + 独立打开控制文件的 flock(LOCK_EX|LOCK_NB)，冲突时等待 Released futex（1ms 有界重检）或 timer 对照；释放 flock 后更新 Released 并唤醒。进入时检查 Epoch；Dirty 非零先恢复，执行前置 Dirty=1，成功清零。进程退出由 OS 释放 flock，遗留操作由恢复路径处理。

## 3. 任务记录布局

Queue 配置 ABI=2；RPC lane magic PHERQLAN，头80B；shared lane magic PHERQLDS，头120B；SlotHeader 224B；步长 align8(224+MaxPayloadBytes)。共享 Task Record v1：版本1B、标志1B、8个 uint16 小端长度、连续 UTF-8 字符串。字段顺序 TaskID、SourceProcessID、TargetProcessID、AppName、FuncName、SOName、DataAddr、SessionID。Input 允许目标为空，其他字段必填；字段长度及总长度有界，CRC32C 检查由槽位实现。RPC 任务槽使用 JSON。具体布局以 lane_abi、task_record、control_header 源码为准。

## 4. 通知

发布 READY 后更新 lane 事件序号，事务结束后 futex wake。WatchReadable 在订阅存续期间持有独立映射，读取事件序号、检查 hasReady、通过 Go channel 通知消费循环，必要时 runtime.Gosched；随后带序号进入 futex 等待，EAGAIN/EINTR/超时后重检。事件为状态提示，可合并，真正领取仍校验租约、状态、代际。没有实现 futex_waitv/epoll/eventfd 多队列等待方案，不将其列为当前功能。

```mermaid
sequenceDiagram
 participant L as Source Local
 participant I as Shared Input
 participant N as Node
 participant O as Shared Output
 participant T as Target Local
 L->>I: TRY_WRITE / READY
 I-->>N: lane futex + watcher
 N->>I: RECEIVE / lease
 N->>N: candidates / route
 N->>O: TRANSFER / source ACK / target READY
 O-->>T: lane futex + watcher
 T->>O: RECEIVE / lease
 T->>T: admit + TryEnqueue
 T->>O: ACK
```

## 5. 恢复与部署约束

复用请求账本、槽位决策和 Transfer Journal；Queue 持续维护过期租约、已结算槽与退役注册。升级布局需排空 Pending、Input、Output、未决 Transfer 和未知请求，停止全部写者，使用独立共享对象重建。不能仅凭 ABI 数字相同就认定 RPC/shared 布局兼容。不要在线切换同一 lane 的编码。保留旧区用于对账，清理须由部署方确认。独立实验结果只证明已执行场景，不代表所有故障组合已在 shared 下重新实测。

源码：[internal/queue/chain_shared_linux.go](../internal/queue/chain_shared_linux.go)、[internal/queue/shared_transaction_linux.go](../internal/queue/shared_transaction_linux.go)、[internal/queue/shared_signal_linux.go](../internal/queue/shared_signal_linux.go)、[internal/queue/task_record_linux.go](../internal/queue/task_record_linux.go)、[internal/queue/lane_abi_linux.go](../internal/queue/lane_abi_linux.go)、[internal/queue/storage_linux.go](../internal/queue/storage_linux.go)。
