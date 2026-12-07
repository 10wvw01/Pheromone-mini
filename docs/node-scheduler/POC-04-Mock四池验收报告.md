# PoC 4 验收报告：四个独立 Mock Pool

- 日期：2026-12-08
- 分支：feature/node-scheduler
- 测试口径：用户已确认第三方尚未开发完成，采用自定义 Mock 环境验证调度侧，不等待真实 SDK。
- 源码：[poc/04-mock-pools](../../poc/04-mock-pools/README.md)
- 首次全量 CI：[47942481281](https://github.com/10wvw01/Pheromone-mini/actions/runs/47942481281)
- 修复后的五项回归 CI：[47943243875](https://github.com/10wvw01/Pheromone-mini/actions/runs/47943243875)
- 结论：**Mock 环境验收通过，真实第三方联调待交付后开展。**

## 1. Mock 契约与实现

四个 Pool 各自拥有独立有界 channel、Worker Goroutine、空闲 Worker 计数和互斥锁。测试默认每池一个 Worker；不是生产配置。空闲查询不预留，TryEnqueue 在池内原子占用可立即执行的 Worker。PoolSet 按空闲数降序选择、同分按编号，入队 NoCapacity 时尝试下一候选，查询或入队异常与真正资源不足分别反馈。

Mock execution wrapper 复用 PoC 3 Task Journal。所有 Task 先登记 Journal，再允许本地 Pool 或 Task Input 接收；Worker 在入队状态提交后才开始业务执行，结束报告 Completed/Failed。该 gate 为 Mock 适配方案，不预设真实 Pool 必须采用相同 API/实现。

## 2. 实测

| 测试 | 结论 |
|---|---|
| TestFourIndependentPools | PASS；四池独立 |
| TestConcurrentAdmission | PASS；100 路争抢 4 个 Worker，4 接收、96 容量不足 |
| TestQueryEnqueueRaceAndErrors | PASS；查询后竞争及错误分类 |
| TestWorkerReleasedAfterExecution | PASS；执行后释放 Worker |
| TestJournalLifecycleWithActualMockWorker | PASS；真实 Goroutine Started/Completed/Failed |
| TestJournalFullPreventsEnqueue | PASS；Journal 满则不入队 |
| TestFourBusyPoolsFallbackAndRemoteAdmission | PASS；四池忙转 Input、Node 接管、Output、远端池及 ACK |

GitHub Actions Linux / Go 1.24.13：go build、go vet、go test -count=1 -v、go test -race -count=1、go test -count=25 均通过。最后一项为同进程组合前序真实 SHM/Journal 模块的功能测试；四个 OS 进程完整流转见 PoC 5。

## 3. 限制

- 不代表真实第三方协程池接口已冻结或可编译；真实接口到位后替换适配器并复测。
- Mock 每个池可接受相同 Task 类型，实际池能力范围待真实接口确认。
- 不把 Mock Worker 容量策略、池选择及 gate 实现当成未经用户确认的生产协议。
- 不替代真实 CPU/Memory 采样、进程心跳、完整 Node Scheduler 的端到端异常注入测试。
