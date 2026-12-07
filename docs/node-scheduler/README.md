# Node Scheduler 升级设计文档

本目录记录 Pheromone-mini 从单进程 Local Scheduler 升级为单节点多进程 Node Scheduler 的需求和设计过程。

**基础代码分支：** main  
**开发分支：** feature/node-scheduler  
**设计范围：** Go、Linux、POSIX Shared Memory、单节点多进程  
**当前状态：** 阶段 1–5 文档已形成；进入实现前 PoC 和第三方接口确认阶段，尚未开始功能编码。

## 文档顺序

| 顺序 | 文档 | 内容 | 状态 |
|---|---|---|---|
| 00 | [需求基线](00-需求基线.md) | 四项核心职责、业务流程、队列、IPC、异常和验收约束 | 已确认 |
| 01 | [main 源码逆向分析](01-main源码逆向分析.md) | 当前代码结构、调用链、资源采样、Pool、错误和恢复缺口 | 已完成 |
| 02 | [接口边界](02-接口边界.md) | 上游 API、Data SDK、四个第三方 Pool、IPC、Queue 接口 | 已完成；少量第三方接口待确认 |
| 03 | [模块改造与新增清单](03-模块改造与新增清单.md) | 继承、增强、新增、替换及目录建议 | 已完成 |
| 04 | [Task 生命周期与异常恢复](04-Task生命周期与异常恢复.md) | Task 状态、ACK、Task Journal、At-least-once 恢复 | 已完成 |
| 05 | [完整协作设计](05-完整协作设计.md) | 进程架构、采样、准入、进程选择、共享队列、IPC 和恢复流程 | 已完成 |\n| 06 | [PoC 1 验收报告](POC-01-POSIX-SHM队列验收报告.md) | POSIX SHM MPSC/SPSC、多进程读写、满载和进程崩溃恢复 | 当前 Debian 环境通过；目标环境复验待补 |\n| 07 | [PoC 2 验收报告](POC-02-Queue-Process通知验收报告.md) | Queue Process UDS Subscribe/Notify、阻塞唤醒、异常重启和重连 | 当前 Debian 环境通过；目标环境复验待补 |\n| 08 | [PoC 3 验收报告](POC-03-Task-Journal与ACK验收报告.md) | Task Journal、双副本提交、Lease/ACK、Admission ACK、Worker 生命周期和异常恢复 | 当前 Debian 环境通过；目标环境复验待补 |

## 下一步

按阶段 5 第 15 节依次完成（严格串行）：

1. ~~POSIX SHM MPSC/SPSC 队列 PoC~~：当前 Debian 环境通过，目标环境复验待补；
2. ~~Queue Process 订阅通知 PoC~~：当前 Debian 环境通过，目标环境复验待补；
3. Task Journal 和 ACK PoC：下一步；
4. 四个第三方协程池接口联调；
5. Data SDK 统一地址跨进程透传验证。

PoC 通过、第三方接口确认后，再开始正式编码。