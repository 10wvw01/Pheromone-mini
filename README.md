# Pheromone-mini · Node Scheduler V1.4.1

单节点 Go 样机。数据提交后向固定主题 `data.written` 发布通知。Scheduler 按 Bucket 和 Key 精确匹配 BY_NAME，未命中才按 Bucket 匹配 IMMEDIATE。每个目标独立准入、调度、入队、执行和结算。末端写入也会发布，请把 IMMEDIATE 的输出放在无触发规则的独立桶。

|进程入口|职责|
|---|---|
|cmd/node-scheduler|App 和制品注册、恢复、统一订阅、触发、资源账本、评分、下发和状态|
|cmd/business-runtime|资源采集、控制池、队列、执行池、真实 Go 插件和 Data SDK|
|cmd/mock-data-pool|提交、读取、发布和会话清理|
|cmd/mock-event-bus|有界分发和订阅握手|

核心代码在 internal/node、runtime、mock 和 resource，通信在 internal/communication 和 adapter，基础设施在 internal/platform，协议与 ABI 在 pkg/contract 和 pkg/taskapi。Go 1.24.13、Linux amd64、CGO、gcc。插件与 Runtime 须同工具链、源码和构建参数。

## 本机实测入口

在独立 Linux systemd 主机设置 MINIO_BIN 和 MC_BIN 为可执行文件绝对路径，需要 cgroup v2 与 systemd-run 权限。

```bash
export NS_HOME="$(mktemp -d)"
make check-env build verify
scripts/local.sh start
make register
make e2e
scripts/local.sh stop
```

register.sh 先向 POST /v1/artifacts 上传 task-abi-v2、v1.4.1 的 SO，再将 examples/{single_test,dual_test,long}/app.json 提交到 POST /v1/apps。GET /v1/apps 和 GET /v1/apps/{app} 查询。long 用于小规模准入检查。

## Kubernetes 和复核

沿用[单 Pod 部署步骤](docs/v1.4/deployment-guide.md)，使用独立 pheromone-v141、owner=pheromone-mini-v141、pheromone-mini:v1.4.1 和全新存储。四进程和插件整批构建，IPC 为 snake_case。轮询按 App、SO、函数隔离。事件默认上限 128、Worker 8，下发并发 4，HTTP Dispatch 100ms，接收截止 500ms，队列 32。见[参数和限制](docs/v1.4.1/implementation-decisions.md)。

运行 `OUT=/tmp/new-run scripts/k8s-samples.sh hot`，TC-01 和 TC-02 各三轮，每轮 50 次预热和 500 次正式采样。使用 `scripts/verify-v141.sh` 离线核验[归档](test-results/v1.4.1)，包含独立功能测试和逐轮时钟证据。原版 `scripts/verify-v14.sh` 从 Git 读取基线工具复算历史数据。

[设计入口](docs/V1.4.1/index.html) · [源码复核](docs/v1.4.1/code-review.md) · [架构](docs/v1.4.1/architecture-review.md) · [追踪](docs/v1.4.1/implementation-traceability.md) · [验收](docs/v1.4.1/acceptance-report.md) · [性能](docs/v1.4.1/performance-report.md)。检出需区分路径大小写。
