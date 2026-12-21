# 部署与复现

## Linux 本机

在隔离测试主机按 README 执行。若没有 MinIO 二进制，实测版本来自 github.com/minio/minio 的 RELEASE.2025-09-07T16-13-09Z 源码和 github.com/minio/mc 的 RELEASE.2025-08-13T08-35-41Z。官方二进制地址实测返回 410。可将 go mod download -json 输出中的 Dir 复制到可写的独立目录，在该目录用 Go 1.24.13 执行 go build -o /absolute/path/minio .，mc 可使用 go install。

|服务|回环端口|依赖|
|---|---|---|
|MinIO|9000、9001|NS_HOME/store，单实例持久化|
|mock-event-bus|8083|NDJSON 长连接|
|mock-data-pool|8082|BUS、RULES|
|node-scheduler|8080|BUS、ADMIN_TOKEN、MinIO|
|business-runtime|18081 至 18083|ENDPOINT、NODE、POOL、CACHE、只读 MinIO 账号|

本机控制脚本按 NS_HOME 的摘要生成 unit 名，凭据仅写入私有目录。不要复用其他部署的目录。检查脚本退出码和 journalctl 对应 unit 的错误。启动受限时检查委派的 cgroup v2 CPU 和 Memory 控制器。脚本不主动调整宿主机内核参数。停止时 scripts/local.sh stop 仅操作对应 unit，保留本地存储和缓存。每轮性能实验需要额外磁盘空间。

### 单独复测故障

在新目录启动、注册并运行 make e2e 后，执行 scripts/local.sh restart，然后运行 python3 scripts/session.py single_test 1。确认 Scheduler 已从 MinIO 恢复，之后执行 python3 tests/e2e/faults.py。此脚本会重启测试总线，停止测试 MinIO 并终止测试 Runtime，只能在专用 NS_HOME 下执行。结束后执行 scripts/local.sh stop。

## Kubernetes 清单

清单已静态渲染。下列集群步骤未在本机通过。要求同节点 Linux amd64、cgroup v2、集群 DNS、默认 StorageClass、至少 2 GiB PVC 和隔离的测试网络。节点需可用镜像 pheromone-mini:v1.3 及 quay.io/minio/minio:RELEASE.2025-09-07T16-13-09Z，镜像仓库可达性需另行确认。使用 docker build -f deploy/docker/Dockerfile -t pheromone-mini:v1.3 . 构建，在目标节点加载同一镜像。应从该构建产物提取 SO，防止编译环境不同。

专用命名空间 pheromone-v13 必须带 owner=pheromone-mini-v13 标签。部署脚本可以初始化空命名空间。须提前创建下列 Secret，值从受保护的 env 文件通过 kubectl create secret generic --from-env-file 导入，不在仓库保存凭据。

|Secret|键与权限|
|---|---|
|ns-store|MINIO_ROOT_USER、MINIO_ROOT_PASSWORD，只给 sidecar|
|ns-admin|MINIO_ROOT_USER、MINIO_ROOT_PASSWORD、ADMIN_TOKEN，Scheduler 需要建桶及读写权限|
|ns-reader|MINIO_ROOT_USER、MINIO_ROOT_PASSWORD，值为独立只读服务账号，权限参照 config/runtime-policy.json|

新 PVC 首次启动可先部署 base 中的 PVC、node-scheduler Service 与 Deployment，替换 NODE_PLACEHOLDER。通过 kubectl port-forward service/node-scheduler 9000:9000 连接 sidecar，使用 mc 创建只读服务账号后再部署 Runtime。集群方式不能直接复用本机 NS_HOME 里的身份。注册时将节点 8080 端口转发到本机，设置 ADMIN_TOKEN，运行 make register。另转发 mock-data-pool 的 8082 和 runtime-1 的 18081 用于本地验证客户端。

```bash
export NODE_HOSTNAME="目标节点的主机名标签值"
make deploy-single
make e2e
make deploy-multi
```

多实例实验需先确保占用任务可落在大配额实例。可在测试命名空间暂时将 runtime-2 缩至零，待其离线后执行 python3 scripts/hold.py，再恢复其副本，核验三个 READY 实例和占用任务后执行 make e2e MODE=multi。只允许调整测试副本数，不能修改 Scheduler 的选择逻辑。

scripts/cleanup.sh multi 按名称删除该测试命名空间内的指定服务和部署，保留 PVC、Secret 和 Namespace。scripts/benchmark.sh 的进程重启、缓存和 CPU 限制依赖本机 systemd，不能作为 Pod 性能验收脚本。
