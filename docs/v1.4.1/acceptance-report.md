# V1.4.1 验收

基线 b46e805。实测 8edfef4，后续仅增加测试、归档工具、文档与证据。路径相对 test-results/v1.4.1。

- PASS。go vet ./...、go build ./cmd/...、go test ./... -count=1、go test -race ./... -count=1 及 scripts/check-architecture.sh。见 acceptance/final-unit.log、final-race.log、architecture.log。
- PASS。原始 snake_case 输入、嵌套输出、缺失请求 ID、未知字段、可选帧和实际 HTTP 下发。管理与调度可分别注入 Fake，默认 Ledger 完成实机回归。
- PASS。独立游标，预占、拒绝及 UNKNOWN 不提前推进，迟到确认提交一次。同函数十次交替，跨函数十个任务峰值 2。事件上限 2、Worker 1 时阻止第三次接收，恢复后处理全部三条，注入 panic 的一条记录失败。关闭与取消归还许可，订阅满显式拒绝。
- PASS。150ms 延迟、100ms 专用超时，已接收与未接收两种 Resolve 均单次下发。HTTP 异常、超时、取消和拒绝释放并发许可。普通 POST 仍为 2s。实机生效值见 environment 下两个 limits 日志。
- PASS。acceptance/e2e-results.jsonl、admission.jsonl、primitives.jsonl、restart.jsonl、primitives-restart.jsonl 和 recheck.jsonl 记录回归。正式 3000 会话全成功，独立核对事件、任务、缓存、时钟、身份及资源结算。结束时 acceptance/consumer.json 中 failed 和 inflight 均为零。原始数据 gzip 后已复算。
- FAIL 后复测 PASS。首次附加 long 在插件加载后仅余 129m，第二个任务被拒绝，见 acceptance/initial.jsonl。TC-01、TC-02 当时均成功。使用原 check-samples.py 等待新鲜空闲快照后重跑通过。没有改变配额、计算、超时或准入。该附加试验未混入正式统计。
- NOT_RUN。TC-03、大规模并发、压力、吞吐极限、多 Pod 扩展、32 Dispatch 实机及冷温专项。DEFERRED。Pod 身份、OS PID、节点级统计和多 Pod 资源管理。
