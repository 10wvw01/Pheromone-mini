# Pheromone-mini

单节点、单进程内的数据驱动任务调度与 Trigger 预研，使用 Go 实现。

正式版本为 **v0.6**。本模块负责配置初始化、App Registry、DIRECT Dependency、Immediate / ByName Event Trigger、Task Builder 和 Task Router；上游通过两个 API 初始化配置和通知数据事件，下游 Task Coroutine Pool 只提供 TryEnqueue。

## 设计与示例

- [正式设计文档](docs/DESIGN.md)
- [可运行的 E2E 示例与接口说明](examples/README.md)

## 功能范围

- 实现语言为 Go。
- 上游只调用 TriggerInit(appJSONPath) 和 EventTriggerNotify(event, source) 两个 API。
- 每份 app.json 配置一个 App。启动时按文件逐份调用 TriggerInit，所有 App 注册成功后再发送通知。
- TriggerInit 读取用户编写的 app.json；functions[] 内嵌每个 Function 的 so_name、func_name 和完整 Resource（CPU / Memory / GPU / Disk / Network）；Task Router 必查 CPU / Memory，按需检查 GPU / Disk / Network。
- SDK 按 app_name + bucket + key 绑定一批数据，整批提交后调用 EventTriggerNotify。事件包含 AppName、Bucket、Key、SessionID 和指向整批数据入口的 DataAddr。
- Bucket 规则直接取自各 App 的 triggers[].bucket。不同 App 可使用同名 Bucket。没有匹配规则时，有效通知成功返回且不生成任务。旧配置请移除顶层 buckets 和 trigger_option。
- 函数来源标识包含 AppName、SOName、FuncName。Pool 的 TryEnqueue 按值接收 AppName、FuncName、SOName、DataAddr、SessionID，Router 在内部使用函数资源配置。
- Task Router 在 TryEnqueue 前检查 CPU / Memory；资源不足或探测 / 计算失败不调用 TryEnqueue，记录日志后按延时调度配置暂存重试或终止；延时重试也必查资源。
- 数据有效性、Session 任务完成判定和回收由 Data SDK 管控；进程内唯一 Pool 由下游实现管理。
- Pool 负责队列消费、协程调度和 Function 加载执行；本模块不规定 Go Plugin、cgo 或 native SO Loader 的具体实现。
- 不实现 Rerun、resource.timeout_ms、wake_one、跨进程和跨节点调度。

## 构建和接入

在 Linux 使用 Go 1.24.13 执行：

```sh
go build ./...
go test -count=1 ./...
go vet ./...
go test -race -count=1 ./...
```

Windows x64 上可在 PowerShell 使用 Go 1.24.13 执行：

```powershell
go build ./...
go test -count=1 ./...
go run ./examples
```

Windows 默认资源探测器使用 Win32 系统接口采集 CPU、物理内存和磁盘空间，沿用现有资源准入及失败处理。CPU 可用量是单处理器组的系统负载估算，内存使用系统物理内存统计。涉及 Windows Job Object 配额的部署应提供与实际配额对应的资源探测器。Windows 默认探测器对多处理器组、GPU 和网络带宽需求返回探测失败。

上游从 `triggerEngine/api` 调用 `TriggerInit` 和 `EventTriggerNotify`。同一进程内的各 App 共用一个下游 Pool，由下游管理。当前绑定到根目录 `mockpool`；真实 Pool 接入时替换 `internal/engine/pool.go` 的入队适配。Router 默认通过运行平台的资源接口完成准入。

测试代码、辅助包和测试数据统一放在 `tests/` 目录。全量测试包含 100 个复杂 `app.json` 配置路由场景（`TestComplexConfigRouting`）和 100 个复杂流程场景（`TestComplexDataDriven`）。


## 跨进程 Node Scheduler 升级（设计阶段）

本分支基于 main 开展单节点多进程 Node Scheduler 预研。生产调度代码仍保留 main 的单进程 Local Scheduler 实现；跨进程 Node Scheduler、Queue Process 尚未集成。独立 PoC 1 已完成 POSIX SHM 队列验证。

需求、阶段 1–5 设计文档及 PoC 验证记录统一放在 [docs/node-scheduler](docs/node-scheduler/README.md)：

- [需求基线](docs/node-scheduler/00-需求基线.md)
- [main 源码逆向分析](docs/node-scheduler/01-main源码逆向分析.md)
- [接口边界](docs/node-scheduler/02-接口边界.md)
- [模块改造与新增清单](docs/node-scheduler/03-模块改造与新增清单.md)
- [Task 生命周期与异常恢复](docs/node-scheduler/04-Task生命周期与异常恢复.md)
- [完整协作设计](docs/node-scheduler/05-完整协作设计.md)
- [PoC 1：POSIX SHM 队列验证报告](docs/node-scheduler/POC-01-POSIX-SHM队列验收报告.md)
- [PoC 1 独立代码与测试](poc/01-posix-shm-queue/README.md)
- [PoC 2：Queue Process 通知验证报告](docs/node-scheduler/POC-02-Queue-Process通知验收报告.md)
- [PoC 2 独立代码与测试](poc/02-queue-notify/README.md)
- [PoC 3：Task Journal + ACK 验证报告](docs/node-scheduler/POC-03-Task-Journal与ACK验收报告.md)
- [PoC 3 独立代码与测试](poc/03-task-journal-ack/README.md)

PoC 1、PoC 2、PoC 3 已在当前 Debian Linux 环境通过（Go 1.23.2）；目标 Go 1.24.13 / 实际部署发行版复验待补。PoC 4 当前 BLOCKED：仓库只有 Mock Pool，尚无真实第三方四个协程池源码、SDK 或完整 API 签名。已记录 [PoC 4 阻塞说明](docs/node-scheduler/POC-04-第三方四池联调阻塞说明.md)。等待真实依赖材料；在 PoC 4 通过前不启动 PoC 5。
