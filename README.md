# Pheromone-mini V1.5.0

单节点 Linux 数据驱动调度样机。一次 `Put` 生成一个 ObjRef 和一个 Event。Node 先核对 App，再逐条比较 Category 和 Type，构建 Task 或 Message。所有 Pod 间业务和控制通信均走 HostPath 上的 UDS Stream。

|部署|职责|只读输入|
|---|---|---|
|pool|独占 memfd + MAP_SHARED Arena、First Fit 分配、对象索引、单槽通知、Owner 和 TTL|app.json|
|node|装载配置、校验插件、构建消息、调度 Task、结算和路由|app.json、so/|
|source|唯一的 Business Runtime 进程，包含 Actor、Actor Adapter 和 Worker Pool|so/|

**部署和验收都使用同一台服务器上的 3 个 Pod，只有一个业务进程。** `source` 是这个业务进程的 RuntimeID。Worker 在进程内执行任务，不单独启动 Pod。

1. source 中的 Actor 直接调用 `Put`，向 pool 写入 SessionDataA。pool 通知 node。
2. node 按 app.json 匹配 TaskA，检查唯一 Runtime 的就绪状态和资源，再通过 UDS 把 Task 发回 source。
3. 同一进程内的 Worker 从 SO 加载 TaskA，读取输入，把载荷转成大写，写入 ResultDataB。
4. node 收到第二个 Event，执行 NewResultNotify，按来源 ProcessID 将 Gob 消息和引用发回 source。Actor.OnMessage 读取结果并校验会话和计算值。

## 项目目录结构

下面列出 V1.5.0 的主要源码、配置和验证入口。三个可执行程序由 `cmd/` 组装。正式框架代码放在 `internal/`，简易实现放在 `mock/`，测试代码和夹具统一放在 `tests/`。

```text
Pheromone-mini/
├── Makefile                     # build、test、deploy、e2e 入口
├── go.mod                       # Go 模块、工具链版本和依赖
├── go.sum                       # 依赖校验
├── cmd/                         # 进程入口
│   ├── data-pool/               # 启动统一数据池
│   ├── node-scheduler/          # 启动调度器与事件订阅
│   └── business-runtime/        # 启动 Runtime 并绑定进程内 Actor
├── internal/                    # 正式框架实现
│   ├── app/                     # 严格解析 app.json、校验规则、计算摘要
│   ├── node/                    # 接收 Event、暂存 Task/Message、按 PID 投递
│   │   ├── noderesource/        # Runtime 资源账本与预占
│   │   ├── scheduler/           # 候选筛选、评分、下发和 Resolve
│   │   └── taskstate/           # 状态合并与终态结算
│   ├── runtime/                 # Task 处理、Worker 执行、Actor Adapter
│   │   ├── manager/             # 注册、资源上报、任务历史和退出
│   │   └── taskqueue/           # 有界 TaskID 队列
│   ├── resource/                # Node 与 Runtime 共用的资源准入策略
│   └── platform/                # 环境配置、插件加载、资源采集、日志和计时
├── mock/                        # 样机依赖，实际使用共享内存和 UDS
│   ├── datapool/                # memfd Arena、ObjRef、Owner、TTL、单槽通知
│   ├── ipc/                     # UDS 分帧、请求响应、消息结构和 ACK
│   └── datasdk/                 # Put/Get 客户端与 binding/ 注入绑定
├── pkg/
│   ├── taskapi/                 # 业务方使用的 ABI、DataSDK 和 NotifyError
│   └── contract/                # 框架调度、资源及状态契约
├── examples/v150/
│   ├── app.json                 # 对象、函数、消息及触发规则
│   ├── business/                # Actor、共享业务类型和 Gob 注册
│   └── plugin/                  # 编译为 SO 的 TaskA 和 NewResultNotify
├── deploy/kubernetes/v150.yaml  # 同节点三 Pod、配额、探针及 HostPath
├── scripts/
│   ├── v150/                    # build.sh 构建，deploy.sh 部署
│   └── pack-images.py           # 封装供 containerd 导入的镜像
├── tests/                       # 按模块分包的 Go 单元与集成测试
│   ├── runtime/testdata/        # 动态编译的测试插件
│   └── e2e/v150/                # 跨 Pod、故障、队列、稳定性及离线核验
├── docs/v1.5.0/                 # 冻结设计与实现追踪
├── test-results/v1.5.0/         # 已归档的报告、原始数据和日志
└── build/                       # 本机构建与测试产物，Git 忽略
```

**开发业务**从 [app.json](examples/v150/app.json)、[业务 ABI](pkg/taskapi/task.go) 和 [示例插件](examples/v150/plugin/main.go) 开始。**排查触发链路**可依次查看 [SDK 客户端](mock/datasdk/client.go)、[数据池服务](mock/datapool/server.go)、[事件暂存](internal/node/stage.go)、[调度器](internal/node/scheduler/schedule.go) 和 [Runtime](internal/runtime/runtime.go)。

根目录的 `config/runtime-policy.json` 是历史对象存储策略，`testsupport/` 保留旧版测试配置。V1.5.0 的进程参数在 [internal/platform/config/](internal/platform/config/) 解析，部署时使用 [Kubernetes 清单](deploy/kubernetes/v150.yaml) 和上面的单份 app.json。

## 构建与部署

`make deploy` 先执行 `make build`。[构建脚本](scripts/v150/build.sh) 将 Actor 编入 business-runtime，再用 `go build -buildmode=plugin` 把 TaskA 和 NewResultNotify 编成 `build/libvoicetask.so`。插件包没有可执行入口，直接使用 `go build ./...` 会因缺少 main 函数而失败。[部署脚本](scripts/v150/deploy.sh) 安装 SO 后启动 Pod。Worker 动态加载 TaskA，Node 调用同一 SO 中的 NewResultNotify。`make e2e` 使用当前部署，修改业务代码后应先重新执行 `make deploy`。

需要独立的 Linux amd64 单节点 K3s 主机、cgroup v2、Go 1.24.13、CGO、gcc、glibc、静态 /usr/bin/busybox、Python 3 和 sudo。使用区分大小写的文件系统。构建脚本将三个可执行文件及运行库打包为 containerd 可导入的镜像，SO 单独在宿主机发布。

```bash
go version
sudo k3s kubectl get nodes
make test
make deploy
sudo k3s kubectl -n pheromone-v150 get pods -o wide
```

`make deploy` 在本机导入 pheromone-mini:v1.5.0，停止 pheromone-v150 中带 app=pheromone-mini 标签的旧 Deployment，再安装配置和 SO 并重建三个 Pod。每次重部署会丢弃内存状态。默认选取单节点集群的首个 hostname，可用 NODE_NAME 显式指定本机标签。集群需已有可用的 Pod sandbox 镜像。部署无业务 Service、PVC、MinIO、hostIPC、hostNetwork 或特权容器。

- 宿主机配置为 `/srv/pheromone-mini/v1.5.0/app.json`，插件目录为同级 `so/`。
- `/run/pheromone-mini/v1.5.0/ipc` 映射为 `/run/pheromone/ipc`，UID/GID 15000，目录 0770，Socket 0660。仅允许互信的进程使用此目录。
- 固定配置见 [Kubernetes 清单](deploy/kubernetes/v150.yaml)。Runtime 必须有 CPU 与内存上限才能采样。部署默认 source 上限为 2000m CPU 和 512 MiB 内存，进程内有 2 个 Worker、32 个队列位置、100 ms 上报、200 ms 新鲜度，调度预留 100m CPU 和 128 MiB。
- [启动参数](internal/platform/config/service.go)使用字节数和 Go duration。Arena 默认 512 MiB，单对象 16 MiB，控制帧 1 MiB，总帧上限 24 MiB。默认保留 5 分钟，验收清单缩短为 30 秒。Get 刷新保留期。节点或进程退出可能丢失未完成工作，数据池重启后旧引用失效。
- 摘要不匹配时 Node 不就绪。变更配置或 SO 后整批重建、重启。仅加载受信任的 Go 插件，插件与宿主进程共享权限。

## 用户开发

以 [app.json](examples/v150/app.json)、[公共类型](examples/v150/business/types.go)、[插件](examples/v150/plugin/main.go) 和 [Actor](examples/v150/business/actor.go) 为例。使用同一模块的 `triggerEngine/pkg/taskapi`。在 objects 登记具名结构体和触发事件，在 functions 声明 task 触发器及资源需求，在 messages 声明 actor 触发器和 attach_objs。SO 只用文件名。业务函数与消息构造器必须导出且名称全局唯一。

```go
func TaskA(t taskapi.Task, sdk *taskapi.DataSDK) error
func NewResultNotify(ev taskapi.Event, sdk *taskapi.DataSDK) (any, error)
func (a *Actor) OnMessage(m taskapi.Message)
```

SDK 由框架注入，仅提供 `Put(obj any) (ObjRef, error)`、`Get(ref *ObjRef, dst any) error`。Put 接收具名结构体或它的非空指针。Get 需要同名结构体的非空指针。对象为 JSON，Gob 仅用于动态消息值。消息类型在两端导入的公共包 init 中注册。替换示例 Actor 时，在 cmd/business-runtime 中绑定相应业务处理器并同步编译。插件与主程序须使用相同工具链、依赖、CGO 和构建参数。

若 errors.As 匹配 *taskapi.NotifyError，引用有效，通知结果未知，禁止重投。示例直接调用 `Put`，不自动重试。收到 `EVENT_BACKPRESSURE` 时，Actor 停止当前批次，TaskA 将错误返回给 Runtime。Event ACK 表示工作项已完成构建、Retain 和暂存。Task 最终状态独立结算，Dispatch 结果未知时向原目标 Resolve。Message 允许按同一 MessageID 重试。系统不承诺 exactly-once。

## 验证

执行 `go test ./tests/...` 运行模块测试，执行 `make test` 检查全仓库及 race。最新结果的离线核验命令见[复测报告](test-results/v1.5.0/three-pods/README.md)。

先确认三个 Pod Ready。以下命令只在本地示例 Actor 写入启动指令，业务数据经真实 SDK、Arena 和插件往返。

```bash
sudo k3s kubectl -n pheromone-v150 exec deploy/source -- /bin/busybox sh -c 'echo smoke 1 >/tmp/run'
sudo k3s kubectl -n pheromone-v150 logs deploy/source --tail=10
make e2e
```

`make e2e` 每轮重启 source 并校验挂载、身份、Socket、冷加载和热样本。默认结果在 build/v150-results。以下故障脚本仅适用于隔离验收集群，会重启组件、暂停进程、临时转发 UDS 并丢弃指定 ACK、改变队列容量和终止业务进程。请按顺序运行，测试期间避免其他业务流量。

```bash
sudo env OUT=build/faults /usr/bin/python3 tests/e2e/v150/faults.py
sudo env OUT=build/resolve /usr/bin/python3 tests/e2e/v150/resolve.py
sudo env OUT=build/queue /usr/bin/python3 tests/e2e/v150/queue_full.py
OUT=build/soak python3 tests/e2e/v150/soak.py >build/memory.csv
```

[冻结设计](docs/v1.5.0/README.md) · [迁移追踪](docs/v1.5.0/implementation.md) · [单业务进程全量复测](test-results/v1.5.0/three-pods/README.md) · [历史验收报告](test-results/v1.5.0/REPORT.md)。历史 HTTP、MinIO 和单 Pod 脚本仅供对应旧版本复核，V1.5.0 入口为 Makefile、scripts/v150 和 tests/e2e/v150。
