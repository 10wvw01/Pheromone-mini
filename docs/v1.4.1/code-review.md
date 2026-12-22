# b46e805 复核

已按 README 与 docs/V1.4、docs/v1.4 的单 Pod 口径运行 scripts/verify-v14.sh，六轮 3000 会话复算一致。

1. pkg/contract/wire.go 已处理函数与事件上下文，但 Target、Deadline、Trace、ipc.go 信封、Snapshot、DispatchResult、taskstate.Record 和 HTTP Register 仍依赖 Go 字段名。session.py、retire.py、check-samples.py、analyze.py、verify-k8s.py 和 e2e 需同步。
2. managementapi.API 只读 Views/Tasks，http.Dispatcher.API 调用 Register/Report/Update/Retire，两者直接绑定 Ledger。scheduler.Schedule 已按接口调用 Start/Mark/Views/Reserve/Update，Reconcile 调 Sweep。拆分消费方接口，保留 cmd/node-scheduler 装配与 ProcessID。
3. Schedule 在 Reserve 前全局 round.Add，拒绝及通信错误均误推进。资源报告及状态上报可早于 ACK，需要从账本取回最终确认。
4. http.Bus.Subscribe 在解码后缓存 256 条，Consumer.consume 同步 Match 后缓冲 256 个 Task。需要接收前限流，并将事件和调度分开。
5. Ledger.Reserve 写死 500ms，Dispatcher.Dispatch 复用 Post 的 2s。并发许可应先于预占，超时后仍由原账本对账。Runtime.Receive 检查截止并缓存结果，Resolve 不重新入队。

registry.Restore → trigger.Index.Install → Consumer.Run 和 Data Pool 提交发布、固定主题、共享资源公式、评分、双池和插件调用保持原路径。
