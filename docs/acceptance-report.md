# V1.3 本机验收记录

> 本文记录 2026-12-21 的本机实验与评审。2026-12-22 已将验证范围调整为 TC-01、TC-02，最新 Pod 实测与环境结论见 [Kubernetes 单业务 Pod 报告](kubernetes-single-report.md)。

**交付门禁未通过。** 实际运行源码为 7af497992f3b9fa36b6422dba6612ac3cd449c6b。其后仅补充测试、检查及部署脚本、文档和证据。所有数据在 test-results/v1.3。参考 [155 项明细](implementation-traceability.md)、[架构专项](architecture-review.md) 与 [性能报告](performance-report.md)。

## 执行环境和阶段

Linux amd64，2 vCPU，约 3.6 GiB，内核 6.8.0-138-generic，Go 1.24.13，CGO 和 GCC，cgroup v2。单节点本机服务为独立 systemd 临时进程。MinIO 独立运行。K3s v1.33.6+k3s1 在隔离环境尝试启动，保护内核设置时 kubelet 拒绝 vm.overcommit_memory=0 和 kernel.panic=5。见 environment/k3s.log。未改宿主机参数。无可用集群，未构建或运行容器镜像。Kustomize 渲染数量见 architecture/kustomize.log。

|阶段|结果|
|---|---|
|P1|替换旧运行路径，四个入口通过 build、vet。各模块增量编译，首次四程序联合构建在 HTTP 装配后完成。|
|P2|真实 MinIO 写入 manifest、SO 和配置，重启重新加载。|
|P3|控制消息、真实字节、引用及 NDJSON 流已联通。|
|P4|一对一、一对多、直接发布改变 Bucket/Key 已验证。|
|P5|真实 Go 插件和输出验证，长任务执行区间重叠。|
|P6|实测 cgroup、本地三进程、并发预算及无资源拒绝。|
|P7|本机三条路径已验证。缺少 Pod 回归及一部分异常专项。|
|P8|三轮正式数据已归档，最终预热有两次跨进程断言失败，脚本非零。仅本地提交。|

go mod tidy、go vet ./...、go build ./cmd/...、go test ./... -count=1 和 go test -race ./internal/... -count=1 已执行。语句覆盖 31.8%，不计外部非插桩进程。真实 SO 使用普通模式构建。测试、竞态及覆盖报告位于 unit-tests。首轮故障脚本沿用 SIGTERM 模拟异常，新增排空使任务正常完成，故改为同时检查 SIGTERM 正常结束和 SIGKILL 进程丢失。重启测试客户端关闭旧连接；SIGKILL 仅发送给本测试 unit 主进程。

## AT 项目

|编号|本机结果|证据或限制|
|---|---|---|
|AT-01|已验证|registration-on、TestImmutable、TestCorruptionAndMissing，ELF、同名冲突、文件摘要|
|AT-02|已验证|registration-on 中 Group ACTIVE、重复提交幂等|
|AT-03|已验证|faults.log 拒绝额外字段和缺失 SO，TestRestoreAndFanout 检查冲突|
|AT-04|已验证|integration-tests/restored.json、post-restart.jsonl，原配置重启后仍执行|
|AT-05|已验证|TC-03 各轮 resources 含三个不同 READY 进程|
|AT-06|已验证|真实 CPU、内存配额和采集值见 resources、faults.log|
|AT-07|本机已验证|single.jsonl，单 Task、唯一目标、真实输出及释放|
|AT-08|本机已验证|single.jsonl 双任务同源、不同 ID 和输出，长任务不同 Worker 且执行重叠|
|AT-09|已验证|faults.log 的两组不同 Bucket 和 Key，未命中不分发|
|AT-10|已验证|TC-03 Decision 字段和 TestScoringReplacement|
|AT-11|已验证|TestConcurrentReservation 分别限制 CPU、内存和队列|
|AT-12|已验证|TestUnknownAndReconciliation 验证无可用容量时不再下发，首轮预热记录 NO_RESOURCE|
|AT-13|已验证|TestProbeAndQueue 在唯一 Worker 持有任务时继续入队|
|AT-14|已验证|并发 100 个请求的三个资源限制用例及 race|
|AT-15|已验证|L01 至 L07、输出字节、真实缺失函数、摘要及 ABI 测试|
|AT-16|已验证|faults.log 中 SIGKILL 后 OFFLINE 结算及 SIGTERM 排空|
|AT-17|部分通过|正式样本全部跨进程。TC-03 热态第三轮 2 个预热会话未跨进程，Pod 场景未验|

TC-02 中单分支失败不撤销另一分支，可见 prior/140db0a 下预热的 FAILED 与 SUCCEEDED 同事件样本。最终版本未穷尽故障注入矩阵。真实 HTTP 丢 ACK 由 TestLostHTTPAck 使用 httptest 在应用入队后替换传输响应，检查保留预占、Resolve 及单次发送。TestPanicAndError 使用测试 Loader 触发返回错误和 panic，不能替代真实插件加载证据。Mock 的异常主要通过测试驱动、停止依赖或注入事件产生。尚缺真实异常 SO 全矩阵、长期断网后积压与历史清理压力证明、排空超时专项及 Pod 联调。测试通过范围以本表和原始记录为准。

## 后续门禁

需在符合要求的 Linux 集群上实际构建镜像、验证 Secret 与 PVC、同节点 4 和 6 Pod 部署、时间基准和正式实验。补足需求追踪中未覆盖项。复现受控负载下同进程链，验证稳定跨进程条件。不得以正式会话全部成功替代预热失败的说明。
