# Pheromone-mini · Node Scheduler V1.3

单节点 Linux 事件驱动调度样机。当前验证范围为单业务 Pod 的 TC-01 和 TC-02。见 [Kubernetes 实测报告](docs/kubernetes-single-report.md) 和 [原始证据](test-results/v1.3/kubernetes-single)。之前的本机多进程测试单独归档。

[离线设计入口](docs/V1.3/index.html) · [155 项追踪](docs/implementation-traceability.md) · [架构审查](docs/architecture-review.md) · [设计决定](docs/implementation-decisions.md) · [复用记录](docs/code-reuse-report.md) · [部署指南](docs/deployment-guide.md) · [历史本机性能报告](docs/performance-report.md)

## 从消息到输出

1. business-runtime 的控制协程通过会话 SDK 写入外部消息。
2. mock-data-pool 保存实际字节，按独立的 Data-Event 规则发布事件。mock-event-bus 通过 NDJSON 推送完整 Event。
3. node-scheduler 只按 EventName 查内存索引。各 Task 分别过滤、评分、预占并经 HTTP 下发。
4. business-runtime 本地准入后入队。Worker 下载或复用 Go 插件，校验摘要，解析入口并执行。SDK 写回结果可能触发下一事件。

|目录|职责|
|---|---|
|cmd|四个独立程序及依赖装配|
|pkg/contract、pkg/taskapi|跨进程契约、插件 ABI|
|internal/node|Group、制品、事件、触发、节点账本、评分调度和状态|
|internal/runtime|进程生命周期、本地准入、任务队列、控制协程及 Worker|
|internal/resource|两端共享的无状态预算策略|
|internal/communication、internal/adapter|内部 HTTP、用户管理、数据池接入|
|internal/platform、internal/mock|MinIO、时钟、cgroup v2、插件、日志及三个 Mock 模块|
|examples、config|Task A、B、C、Group JSON 和上游规则|
|deploy、scripts、tests/e2e|镜像与清单、运行脚本、独立故障测试|

## 本机运行

要求 Go 1.24.13、Linux amd64、CGO、GCC、systemd、cgroup v2、Python 3、curl、openssl 和 MinIO server、mc。使用专用目录与空闲端口。脚本通过 sudo -n 创建本次测试的临时服务。

```bash
export NS_HOME="$(mktemp -d)"
export MINIO_BIN="$(command -v minio)" MC_BIN="$(command -v mc)"
make check-env build verify
scripts/local.sh start
make register
make e2e
scripts/local.sh stop
```

`make register` 先用 multipart 上传各 SO 及构建信息，再 POST examples/scenarios 下的 JSON。管理令牌来自 ADMIN_TOKEN 或 NS_HOME/admin。上传和注册可重复执行，同名不同内容会被拒绝。只在受控网络中运行可信插件。

单实例测试包括 TC-01 的单任务、TC-02 的双任务和长任务重叠检查。测试检查输出字节和累加结果 200010000。

## 验证与归档

```bash
make test check-architecture
export OUT="$NS_HOME/experiment-1"
make benchmark
python3 scripts/analyze.py "$OUT" > "$OUT/summary.json"
```

本地性能脚本自行启动和停止服务，OUT 必须尚不存在。先结束手动部署。Kubernetes 使用独立的单业务 Pod 测试脚本，部署和预置缓存方法见[部署指南](docs/deployment-guide.md)。

```bash
make deploy-single
make register
make e2e
python3 scripts/verify-k8s.py test-results/v1.3/kubernetes-single
python3 scripts/analyze.py test-results/v1.3/kubernetes-single
```

实验使用可访问 Service 的独立测试客户端。运行期间请勿把测试端点暴露到公网。历史设计文件和旧实验保留，当前验证不运行 TC-03 或大规模并发压力实验。
