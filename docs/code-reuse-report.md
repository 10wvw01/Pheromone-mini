# V0.7 复用记录

基线为 36395211e2c737feb1648306b03c97564144f5be。历史文件可用 git show 配合该提交及路径查看。

|基线位置或机制|处理|V1.3 落点和理由|
|---|---|---|
|internal/timing/clock_linux.go|直接复用|移动到 internal/platform/timing，保留 CLOCK_MONOTONIC_RAW 系统调用|
|internal/resource、internal/node/cgroup_linux.go|仅参考设计|resourceprobe 按进程 cgroup 路径读取配额、usage_usec 与 memory.current，无法确认配额时停止准入|
|internal/node/protocol.go、server_linux.go|仅参考设计|HTTP 注册增加 RuntimeID、ProcessID、SchedulerEpoch，旧进程拓扑不适用|
|internal/node/scheduler_linux.go 的 freshReport、updateEligibility、retire|仅参考设计|noderesource 重新实现快照、代际、预占及离线结算|
|候选过滤、最紧张比例、确定性轮询|重构后复用算法思路|scheduler 和 scoring 独立，过滤同时检查 ABI 与队列，重新校验预占|
|internal/contract|仅参考设计|公共上下文增加 SessionID、EventID、DataRef 和不可变制品引用|
|internal/perftrace|仅参考设计|改为任务值携带定长数组，避免热路径逐点落盘|
|scripts/v07-latency-analyze.py 等|仅参考设计|scripts/analyze.py 按会话与事件聚合，额外检查加载状态，历史脚本不参与构建|
|旧 cmd、engine、queue、ipc、shm、旧配置和依赖其协议的测试|退出运行路径|原实现和测试可从基线还原。既有实验数据保留，未触碰用户原工作树|
