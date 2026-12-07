# Node Scheduler 升级设计文档

本目录记录 Pheromone-mini 从单进程 Local Scheduler 升级为单节点多进程 Node Scheduler 的需求和设计过程。

**基础代码分支：** main  
**开发分支：** feature/node-scheduler  
**设计范围：** Go、Linux、POSIX Shared Memory、单节点多进程  
**当前状态：** 阶段 1–5 设计文档完成；PoC 1–3 当前 Debian 环境通过；PoC 4 因缺少真实第三方四池 SDK/API 暂停；PoC 5 未启动。

## 文档顺序

| 顺序 | 文档 | 内容 | 状态 |
|---|---|---|---|
| 00 | [需求基线](00-需求基线.md) | 四项核心职责、业务流程、队列、IPC、异常和验收约束 | 已确认 |
| 01 | [main 源码逆向分析](01-main源码逆向分析.md) | 当前代码结构、调用链、资源采样、Pool、错误和恢复缺口 | 已完成 |
| 02 | [接口边界](02-接口边界.md) | 上游 API、Data SDK、四个第三方 Pool、IPC、Queue 接口 | 已完成；少量第三方接口待确认 |
| 03 | [模块改造与新增清单](03-模块改造与新增清单.md) | 继承、增强、新增、替换及目录建议 | 已完成 |
| 04 | [Task 生命周期与异常恢复](04-Task生命周期与异常恢复.md) | Task 状态、ACK、Task Journal、At-least-once 恢复 | 已完成 |
| 05 | [完整协作设计](05-完整协作设计.md) | 进程架构、采样、准入、进程选择、共享队列、IPC 和恢复流程 | 已完成 |
| 06 | [PoC 1 验收报告](POC-01-POSIX-SHM队列验收报告.md) | POSIX SHM MPSC/SPSC、多进程读写、满载和进程崩溃恢复 | 当前 Debian 环境通过；目标环境复验待补 |
| 07 | [PoC 2 验收报告](POC-02-Queue-Process通知验收报告.md) | Queue Process UDS Subscribe/Notify、阻塞唤醒、异常重启和重连 | 当前 Debian 环境通过；目标环境复验待补 |
| 08 | [PoC 3 验收报告](POC-03-Task-Journal与ACK验收报告.md) | Task Journal、双副本提交、Lease/ACK、Admission ACK、Worker 生命周期和异常恢复 | 当前 Debian 环境通过；目标环境复验待补 |
| 09 | [PoC 4 阻塞说明](POC-04-第三方四池联调阻塞说明.md) | 真实第三方四池接口联调所需依赖、接口材料和恢复条件 | BLOCKED：等待第三方源码/SDK/API |

## 下一步

按阶段 5 第 15 节严格串行推进：

1. ~~PoC 1：POSIX SHM MPSC/SPSC 队列~~：当前 Debian 环境通过；目标 Go 1.24.13 / 实际部署发行版复验待补。
2. ~~PoC 2：Queue Process 订阅通知~~：当前 Debian 环境通过；目标环境复验待补。
3. ~~PoC 3：Task Journal 和 ACK~~：当前 Debian 环境通过；目标环境复验待补。
4. **PoC 4：真实第三方四个协程池接口联调——BLOCKED。** 当前只有 Mock Pool，缺少真实第三方 Pool 源码/SDK/API 签名；等待材料，不用 Mock 冒充真实验收。
5. **PoC 5：Data SDK 统一地址跨进程透传——未启动。** 必须等待 PoC 4 完成。

PoC 4 恢复前，不启动 PoC 5，也不开始正式 Node Scheduler 功能编码。
