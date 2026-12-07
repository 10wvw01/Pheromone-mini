# PoC 4 — 四个独立 Mock Pool

用户已确认：第三方尚未开发完成，本轮采用自建 Mock 环境验证调度方契约，不等待真实第三方交付。

- 四个独立 Pool、四个独立任务队列、独立 Goroutine Worker 和空闲计数；每池默认一个 Worker（测试参数）。
- 查询是快照，实际入队原子预留 Worker；区分容量不足与接口错误。选择按空闲 Worker 数降序，同分按池编号。
- 复用 PoC 3 Journal 和 PoC 1 SHM 队列；执行包装层通过 gate 确保 Journal 入队确认后才报告 Started，结束报告 Completed/Failed。
- 四池满载时由测试调用原有 SubmitInput → HandleInputLease → DispatchOutput → HandleOutput 验证远端执行。
- 只模拟第三方契约，不声明真实 SDK API 已确定，不替换生产 mockpool，不修改 main。
- CI 在 Go 1.24.13/Linux 逐项测试；本模块使用 Go 1.23 基线方便本地预研。

运行：在本目录执行 go build ./...、go vet ./...、go test -race -count=1 ./... 和 go test -count=25 ./...。跨进程完整数据链属于 PoC 5。
