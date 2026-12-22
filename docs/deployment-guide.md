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

## Kubernetes 单业务 Pod

本轮采用单节点 K3s，4 Pod、5 容器。Scheduler 和 MinIO 共享 Pod。Runtime 只有一个副本，限额 1000m、512 MiB。测试为串行业务会话，长任务专项检查限于两个 Worker 和有界入队。

### 部署前准备

- 使用专用 Linux amd64 节点和命名空间 pheromone-v13。运行 kubectl create namespace pheromone-v13 和 kubectl label namespace pheromone-v13 owner=pheromone-mini-v13。只对新建的测试空间操作。
- 使用 Go 1.24.13、CGO 和相同源码执行 make build。可用 deploy/docker/Dockerfile 或 Linux amd64 下的 MINIO_BIN=/absolute/path/minio python3 scripts/pack-images.py 生成离线镜像。后者需要 glibc 和静态 busybox。将 build/pheromone-mini.tar 及 build/ns-minio.tar 导入节点 containerd 的 k8s.io 命名空间。实测用离线导入。构建 SO 和 Runtime 须使用相同工具链。
- 预备可绑定的 2 GiB PVC 和三个 Secret。ns-store 保存 MinIO 根账号，ns-admin 保存有建桶及目标桶读写权限的账号和 ADMIN_TOKEN，ns-reader 使用仅有 task-artifacts 对象读取权限的服务账号。三者的 MinIO 账号键为 MINIO_ROOT_USER、MINIO_ROOT_PASSWORD。请从受保护的 env 文件创建 Secret，勿提交值。
- 首次创建只读服务账号需要先启动 MinIO。实测先创建 ns-store 与 ns-admin，然后部署 PVC、四个 Service、总线、数据池和 Scheduler。以 MinIO 管理账号通过 mc admin user svcacct add 配合 config/runtime-policy.json 创建只读账号，填入 ns-reader 后才启动 Runtime。
- 已有完整依赖的常规集群可直接设置 NODE_HOSTNAME 后执行 make deploy-single。标准清单使用集群 DNS 和 MinIO 发布镜像。实测集群禁用 CoreDNS，先创建 Service 并将其 ClusterIP 写入 Pod hostAliases。使用离线镜像时需替换 MinIO 镜像名为 ns-minio:1，使用本地镜像策略。实测部署清单在 test-results/v1.3/kubernetes-single/environment，复用时应按本集群更新 IP、节点标签及镜像名。
- 测试客户端须可访问四个 ClusterIP。环境变量 NODE、POOL、BUS 和 ENDPOINT 分别指向 Scheduler 的 8080、数据池的 8082、总线的 8083 和 Runtime 的 18081，均为包含 http:// 的完整地址。在隔离网络中可用 CLIENT_WRAPPER 指定执行测试客户端的命令包装器。替换 Pod 时不要使用绑定旧 Pod 的 port-forward。
- 在凭据安全注入 ADMIN_TOKEN 后执行 make register 和 make e2e。只注册 single_test 和 dual_test。故障测试与性能测试须分开执行。

### 串行性能采集

运行过程中会多次替换该专用空间的 Runtime Pod。每次请求删除原 Pod，检查唯一未退出的就绪新 Pod、资源报告和客户端 Service 的可用性。以挂载前无其他卷的 Runtime 清单为前提。温态目录须位于目标节点，预先将三个 SO 以内容 SHA256 加 .so 为文件名放入 /var/ns13-warm，设为只读。不得使用其他用途的目录。温态用只读卷，进程启动时没有加载过插件。

```bash
export OUT="$PWD/build/k8s-$(date +%s)"
scripts/k8s-controls.sh
scripts/k8s-samples.sh cold
kubectl -n pheromone-v13 patch deployment runtime-1 --type strategic --patch-file deploy/kubernetes/experiments/warm.json
kubectl -n pheromone-v13 rollout status deployment/runtime-1
scripts/k8s-samples.sh warm
kubectl -n pheromone-v13 patch deployment runtime-1 --type=json -p='[{"op":"remove","path":"/spec/template/spec/containers/0/volumeMounts"},{"op":"remove","path":"/spec/template/spec/volumes"}]'
kubectl -n pheromone-v13 rollout status deployment/runtime-1
scripts/k8s-samples.sh hot
python3 scripts/verify-k8s.py "$OUT"
python3 scripts/analyze.py "$OUT" > "$OUT/summary.json"
python3 tests/e2e/pod-admission.py
```

每个模式必须写入新目录。verify-k8s 检查全部正式会话及打点、控制实验、Pod/Runtime 唯一性和冷热分类。分析脚本同时支持 jsonl 和 jsonl.gz。测试完成可用 scripts/cleanup.sh single 删除专用空间的四个部署和 Service，保留 PVC、Secret 和命名空间。
