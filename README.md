# Pheromone-mini

单节点数据驱动任务调度与 Trigger 预研，使用 Go 实现。本开发分支在 v0.6 单进程基线之上新增 Linux 多进程 Node Scheduler；原单进程模式继续兼容。

原 main 单进程设计基线为 **v0.6**。本模块负责配置初始化、App Registry、DIRECT Dependency、Immediate / ByName Event Trigger、Task Builder 和 Task Router；上游通过两个 API 初始化配置和通知数据事件，下游 Task Coroutine Pool 只提供 TryEnqueue。

## 设计与示例

- [正式设计文档](docs/DESIGN.md)
- [可运行的 E2E 示例与接口说明](examples/README.md)

## 原 v0.6 单进程功能范围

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

## 原单进程模式构建和接入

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


## 跨进程 Node Scheduler 升级（F1–F5 Mock-first 验收）

本分支基于 main 开展单节点多进程开发。F1–F5 已完成正式工程专项验收，六种真实独立业务进程场景通过。第三方尚未完成开发，已按用户确认改为自定义 Mock Pool 和 Mock Data SDK，先验证本模块。

需求、设计和报告统一见 [docs/node-scheduler](docs/node-scheduler/README.md)。

| PoC | 代码 | 状态 |
|---|---|---|
| 1 POSIX SHM 队列 | [目录](poc/01-posix-shm-queue/README.md) | 通过 |
| 2 Queue Process 通知 | [目录](poc/02-queue-notify/README.md) | 通过 |
| 3 Task Journal + ACK | [目录](poc/03-task-journal-ack/README.md) | 通过 |
| 4 四个独立 Mock Pool | [目录](poc/04-mock-pools/README.md) | Mock 通过 |
| 5 Mock Data SDK 四进程端到端 | [目录](poc/05-mock-datasdk/README.md) | Mock 通过 |

五项 PoC 在 Linux/Go 1.24.13 的 [专用 CI](https://github.com/10wvw01/Pheromone-mini/actions/runs/47943243875) 顺序执行并通过；真实部署发行版和真实第三方联调仍待复验。PoC 5 使用真实 POSIX SHM/IPC、四个独立 OS 进程，Mock Actor/Trigger/Pool/Data SDK 和模拟 CPU/Memory。正式 Scheduler 已完成 F1–F5 专项集成和真实 Mock SHM 数据链验收。

运行方式：Linux + Go 1.24.13 + GCC/CGO，依次进入上述五个目录执行 go build ./...、go vet ./...、go test -count=1 -v ./...、go test -race -count=1 ./...。各目录是独立 Go 模块，不能只在仓库根目录执行 go test ./... 来代替。

### 正式工程构建

单仓库、单根 Go Module，Linux + Go 1.24.13 + GCC/CGO。PoC 为历史独立实验模块，正式代码不依赖 poc。

```sh
make build-node
./bin/queue-process -config configs/node.example.json
# 另一终端：启动 Node 控制面与 Task Input Watcher、Router、Pending
./bin/node-scheduler -config configs/node.example.json
```

Node Scheduler 已具备正式 SHM Input/Output 派发与准入结果处理；F3 已接入原 EventTriggerNotify、四个独立 Mock Pool、真实 Linux 资源采集及 Worker 生命周期。F5 已提供独立 business-demo 二进制，运行原 Trigger、真实 Linux Probe、正式调度代码、四个 Mock Pool 及真实 POSIX SHM Mock SDK。Local Scheduler 是集成到业务进程的模块，不单独启动。F2 专项 CI 与协议边界见 [验收报告](docs/node-scheduler/07-F2-Node-Scheduler正式功能验收报告.md)。Journal 格式已由 F1 v1 升级至 v2，旧共享内存不自动迁移；升级时应在全部进程停止后使用新的 namespace，或在确认不需要旧任务后由运维显式清理，不得删除正在使用的对象。正式工程分阶段推进见 [06-正式工程布局与开发计划](docs/node-scheduler/06-正式工程布局与开发计划.md)。

### Linux 业务进程接入（F3）

在首次 TriggerInit 前调用 ConfigureNodeLocal(nodeConfigPath, processID, pools, encodeRef, execute)。pools 是四个独立适配器；encodeRef 由 Data SDK 实现，将现有 DataReadyEvent.DataAddr 表示为跨进程可传递的不透明字符串；execute 由执行侧提供，收到未被调度层解释的 TaskEnvelope。随后调用原 TriggerInit 注册全部 App，调用返回句柄的 Start，业务 SDK 仍调用原 EventTriggerNotify；退出时关闭 NodeLocal 和调用方自有 Pool。旧五字段 DataReadyEvent/TaskInvocation 及旧单进程入口未改变。Windows 保留旧单进程模式，Linux node-mode 专有 API 不在 Windows 编译。

[F3 验收报告](docs/node-scheduler/08-F3-Local-Scheduler正式功能验收报告.md)；[正式 CI](https://github.com/10wvw01/Pheromone-mini/actions/runs/47953592247)。本阶段未验收真实第三方 SDK/Pool、跨进程业务数据实体和业务进程完整故障恢复。

### 任务可靠性与恢复（F4）

Linux Local Service 持有稳定 ProcessID 消费者锁及独立 ProcessInstanceID 生命周期锁。Node 通过心跳和锁状态区分 READY/SUSPECT/DEAD；已确认退出的实例的未完成 Task 从 Journal 恢复。Node 和 Queue 可独立或同时由外部进程管理器重启；活着的 Worker 不因控制服务重启被重派。TaskID 不变，跨进程投递和实际执行代次分别递增；业务副作用应具备幂等性。任务状态可通过 NodeLocal.TaskStatus(taskID)、NodeLocal.TasksBySession(sessionID) 或 Node UDS task_status 查询。终态保留默认 60000ms，超过后安全回收；旧 Input/Output 不得复活已回收任务。无永久历史归档。

F4 新增进程实例锁证明，旧 F3 运行中的实例没有这项证明。升级需停止全部相关进程并使用新 namespace；如需保留 F3 旧任务，先排空或另行人工迁移。运行期间禁止删除 SHM 或实例锁文件。长期卡死但仍持锁的业务进程由外部进程管理器处理；不承诺主机重启恢复。真实 Data SDK 需保证原进程退出后引用仍有效。详见 [F4 验收报告](docs/node-scheduler/09-F4-任务可靠性与异常恢复验收报告.md) 和 [专项 CI](https://github.com/10wvw01/Pheromone-mini/actions/runs/47955868783)。

### 最终业务 Demo 与验收（F5）

Linux 环境需 Go 1.24.13、GCC/CGO、make、Bash、Python 3。推荐在仓库根目录执行：

```sh
make build-node
bash scripts/demo.sh local
bash scripts/demo.sh remote
bash scripts/demo.sh pending
bash scripts/demo.sh mpsc
bash scripts/demo.sh recover
bash scripts/demo.sh recover-commit
make test-node
```

脚本每次创建独立临时 namespace、启动所需子进程、等待任务状态并校验 10 KiB 输入/20 KiB 输出与 SHA-256；退出时只停止自己启动的进程，在确认角色锁均可获得后删除本次测试 SHM，并验证无残留。它不是生产 supervisor。也可使用 make demo-remote 等目标（默认 bin 目录）。手工启动与清理、验收矩阵、已知边界见 [最终报告](docs/node-scheduler/10-F5-完整业务集成与最终验收报告.md)。[F5 CI](https://github.com/10wvw01/Pheromone-mini/actions/runs/47958219028) / [PoC 回归](https://github.com/10wvw01/Pheromone-mini/actions/runs/47958219016) / [全量回归](https://github.com/10wvw01/Pheromone-mini/actions/runs/47958218934)。

本分支不宣称已接入真实第三方 SDK/Pool 或动态 SO Loader。真实目标机器和全部生产故障点复验仍待完成；Mock 数据按会话保留至显式安全清理，不提供自动业务数据回收。
