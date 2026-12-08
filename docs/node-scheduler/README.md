# Node Scheduler 升级设计文档

本目录记录 Pheromone-mini 从单进程 Local Scheduler 升级为单节点多进程 Node Scheduler 的需求和设计过程。

**基础代码分支：** main  
**开发分支：** feature/node-scheduler  
**设计范围：** Go、Linux、POSIX Shared Memory、单节点多进程  
**当前状态：** 五项 PoC 通过（4–5 为 Mock）；正式 F1–F5 专项验收通过，六种独立业务进程/真实 SHM 场景通过；真实第三方接口与目标部署复验仍待开展。

## 文档顺序

| 顺序 | 文档 | 内容 | 状态 |
|---|---|---|---|
| 00 | [需求基线](00-需求基线.md) | 四项核心职责、业务流程、队列、IPC、异常和验收约束 | 已确认 |
| 01 | [main 源码逆向分析](01-main源码逆向分析.md) | 当前代码结构、调用链、资源采样、Pool、错误和恢复缺口 | 已完成 |
| 02 | [接口边界](02-接口边界.md) | 上游 API、Data SDK、四个第三方 Pool、IPC、Queue 接口 | 已完成；少量第三方接口待确认 |
| 03 | [模块改造与新增清单](03-模块改造与新增清单.md) | 继承、增强、新增、替换及目录建议 | 已完成 |
| 04 | [Task 生命周期与异常恢复](04-Task生命周期与异常恢复.md) | Task 状态、ACK、Task Journal、At-least-once 恢复 | 已完成 |
| 05 | [完整协作设计](05-完整协作设计.md) | 进程架构、采样、准入、进程选择、共享队列、IPC 和恢复流程 | 已完成 |
| 06 | [PoC 1 验收报告](POC-01-POSIX-SHM队列验收报告.md) | POSIX SHM MPSC/SPSC、多进程读写、满载和进程崩溃恢复 | Linux/Go 1.24.13 CI 通过；目标部署环境待复验 |
| 07 | [PoC 2 验收报告](POC-02-Queue-Process通知验收报告.md) | Queue Process UDS Subscribe/Notify、阻塞唤醒、异常重启和重连 | Linux/Go 1.24.13 CI 通过；目标部署环境待复验 |
| 08 | [PoC 3 验收报告](POC-03-Task-Journal与ACK验收报告.md) | Task Journal、双副本提交、Lease/ACK、Admission ACK、Worker 生命周期和异常恢复 | Linux/Go 1.24.13 CI 通过；目标部署环境待复验 |
| 09 | [PoC 4 验收报告](POC-04-Mock四池验收报告.md) | 四个独立 Mock Pool、Worker 资源准入、Journal 生命周期 | Mock 通过 |
| 10 | [PoC 5 验收报告](POC-05-Mock-Data-SDK跨进程验收报告.md) | 四个独立进程、UDS 负载/通知、真实 SHM 数据地址透传 | Mock 通过 |
| 11 | [原 PoC 4 阻塞说明](POC-04-第三方四池联调阻塞说明.md) | 历史阻塞及真实第三方后续接入条件 | 已解除 Mock 预研阻塞 |
| 12 | [正式工程布局与开发计划](06-正式工程布局与开发计划.md) | 单仓库多进程、代码目录、分阶段开发及验收 | F1–F5 专项通过 |
| 13 | [F2 正式功能验收报告](07-F2-Node-Scheduler正式功能验收报告.md) | Node Watcher、Router、Pending、Output、Admission fencing、Node 重启 | 专项 CI 通过 |
| 14 | [F3 正式功能验收报告](08-F3-Local-Scheduler正式功能验收报告.md) | 原 Trigger 接入、四池、采样 IPC、Input 错误、目标准入与 Worker | 专项 CI 通过 |
| 15 | [F4 正式功能验收报告](09-F4-任务可靠性与异常恢复验收报告.md) | 实例锁、任务恢复、完成确认重试、终态安全回收、故障注入 | 专项 CI 通过 |

| 16 | [F5 完整业务集成与最终验收报告](10-F5-完整业务集成与最终验收报告.md) | 三二进制、真实 SHM 数据链、六场景、部署脚本及需求覆盖矩阵 | 专项 CI 通过 |

## 当前验证与下一步

用户已确认采用自定义 Mock 环境推进，真实第三方未交付不再阻塞本模块预研。五项 PoC 按顺序通过 [CI](https://github.com/10wvw01/Pheromone-mini/actions/runs/47943243875)。正式工程 F1–F5 专项 CI 已通过，已交付 business-demo、Mock SDK 及六个可独立执行的场景；真实共享数据和调度元数据在独立 OS 进程中验证。需求覆盖、尚未逐点实测的故障注入与环境限制见最终报告。真实第三方交付后替换接口适配器并复测，不将 Mock 验收等同于真实 SDK 验收。

PoC 5 的测试口径、工程缺口和正式实现前需补足项见 [PoC 5 验收报告](POC-05-Mock-Data-SDK跨进程验收报告.md)。
