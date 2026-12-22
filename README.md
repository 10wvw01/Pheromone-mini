# Pheromone-mini V1.5.0

单节点 Linux 数据驱动调度样机。一次 `Put` 生成一个 ObjRef 和一个 Event。Node 先核对 App，再逐条比较 Category 和 Type，构建 Task 或 Message。所有 Pod 间业务和控制通信均走 HostPath 上的 UDS Stream。

|部署|职责|只读输入|
|---|---|---|
|pool|独占 memfd + MAP_SHARED Arena、First Fit 分配、对象索引、单槽通知、Owner 和 TTL|app.json|
|node|装载配置、校验插件、构建消息、调度 Task、结算和路由|app.json、so/|
|source、worker|两个独立 Business Runtime，均含 Worker 和进程内 Actor Adapter|so/|

示例的来源 Actor 在 source 创建 SessionDataA。worker 有较高的资源配额，正常时优先执行 TaskA，把载荷转成大写，写入 ResultDataB。Node 在本进程执行 NewResultNotify。Gob 消息和附带引用按来源 ProcessID 返回 source，OnMessage 读取结果并校验会话和计算值。Linux PID 仅用于诊断。

## 目录布局

- `internal/` 只放正式框架代码，包括应用配置、Node、Runtime、资源策略和平台适配。
- `mock/datapool/`、`mock/ipc/` 和 `mock/datasdk/` 分别放 V1.5.0 的简易数据池、通信协议实现和 SDK 客户端及绑定。样机仍执行 memfd 读写、UDS 收发与序列化。
- `pkg/taskapi/` 保留用户 ABI 和 Put/Get 入口，`pkg/contract/` 保留调度契约。
- `tests/` 按模块存放 Go 测试，`tests/runtime/testdata/` 存放插件夹具，`tests/e2e/v150/` 存放跨 Pod、故障、稳定性和归档复核脚本。
- `scripts/v150/` 存放构建和部署脚本，`test-results/v1.5.0/` 存放验收证据。

## 构建与部署

需要独立的 Linux amd64 单节点 K3s 主机、cgroup v2、Go 1.24.13、CGO、gcc、glibc、静态 /usr/bin/busybox、Python 3 和 sudo。使用区分大小写的文件系统。构建脚本将三个可执行文件及运行库打包为 containerd 可导入的镜像，SO 单独在宿主机发布。

```bash
go version
sudo k3s kubectl get nodes
make test
make deploy
sudo k3s kubectl -n pheromone-v150 get pods -o wide
```

`make deploy` 在本机导入 pheromone-mini:v1.5.0，停止 pheromone-v150 中带 app=pheromone-mini 标签的旧 Deployment，再安装配置和 SO 并重建四个 Pod。每次重部署会丢弃内存状态。默认选取单节点集群的首个 hostname，可用 NODE_NAME 显式指定本机标签。集群需已有可用的 Pod sandbox 镜像。部署无业务 Service、PVC、MinIO、hostIPC、hostNetwork 或特权容器。

- 宿主机配置为 `/srv/pheromone-mini/v1.5.0/app.json`，插件目录为同级 `so/`。
- `/run/pheromone-mini/v1.5.0/ipc` 映射为 `/run/pheromone/ipc`，UID/GID 15000，目录 0770，Socket 0660。仅允许互信的进程使用此目录。
- 固定配置见 [Kubernetes 清单](deploy/kubernetes/v150.yaml)。Runtime 必须有 CPU 与内存上限才能采样。部署默认 2 Worker、32 个队列位置、100 ms 上报、200 ms 新鲜度，调度预留 100m CPU 和 128 MiB。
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

执行 `go test ./tests/...` 运行模块测试，执行 `make test` 检查全仓库及 race。使用 `python3 tests/e2e/v150/verify.py` 离线复核已归档的 V1.5.0 验收数据。

先确认四个 Pod Ready。以下命令只在本地示例 Actor 写入启动指令，业务数据经真实 SDK、Arena 和插件往返。

```bash
sudo k3s kubectl -n pheromone-v150 exec deploy/source -- /bin/busybox sh -c 'echo smoke 1 >/tmp/run'
sudo k3s kubectl -n pheromone-v150 logs deploy/source --tail=10
make e2e
```

`make e2e` 每轮重启 worker 并校验挂载、身份、Socket、冷加载和热样本。默认结果在 build/v150-results。以下故障脚本仅适用于隔离验收集群，会重启组件、暂停进程、临时转发 UDS 并丢弃指定 ACK、改变配额和终止 Worker。请按顺序运行，测试期间避免其他业务流量。

```bash
sudo env OUT=build/faults /usr/bin/python3 tests/e2e/v150/faults.py
sudo env OUT=build/resolve /usr/bin/python3 tests/e2e/v150/resolve.py
sudo env OUT=build/queue /usr/bin/python3 tests/e2e/v150/queue.py
OUT=build/soak python3 tests/e2e/v150/soak.py >build/memory.csv
```

[冻结设计](docs/v1.5.0/README.md) · [迁移追踪](docs/v1.5.0/implementation.md) · [本次实测与边界](test-results/v1.5.0/REPORT.md)。历史 HTTP、MinIO 和单 Pod 脚本仅供对应旧版本复核，V1.5.0 入口为 Makefile、scripts/v150 和 tests/e2e/v150。
