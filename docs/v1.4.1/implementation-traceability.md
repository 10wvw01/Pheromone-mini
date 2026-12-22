# 整改追踪

证据根为 test-results/v1.4.1。单测均见 acceptance/final-unit.log 和 final-race.log。

编号|实现位置和入口|验证|结果
---|---|---|---
H1|pkg/contract/{task,wire,ipc}.go、pkg/taskapi、taskstate.Record、http.Register|TestRawContract、TestHTTPDeadline、TestLostHTTPAck、真实四进程|PASS
H2|managementapi.ResourceReader、transport.ResourceReporter、scheduler.ResourceManager、noderesource.Ledger.Outcome|TestReaderSwap、TestIndependent、TestEpochPolicyHistory、TestScoringReplacement|PASS
H3-A/F|scheduler.Schedule 函数级选择|TestIndependent、TestConcurrentCursor、TestDispatchBound|PASS
H3-B/C|Schedule 失败处理|TestFailedSelection、TestSingleSlotReuse|PASS
H3-D/E|Reconcile 和 settle|TestUnknownCursor、TestReportBeforeResolve|PASS
H4|eventconsumer.Consumer.Run、consume、match，transport.Bus.Subscribe|TestBackpressure、TestCloseAndCancelPermit、TestReconnect、TestPublishFailure|PASS
H5-A/F|Scheduler.slots 与函数许可|TestDispatchBound、TestConcurrentCursor|PASS
H5-B/C/D|dispatch、Reconcile、Runtime.Receive|TestHTTPDeadline、TestLostHTTPAck、TestUnknownAndReconciliation|PASS
H5-E|Schedule 的 defer 释放|TestCancelReleases、TestSingleSlotReuse、TestHTTPFailureSlot|PASS
配置|internal/platform/config.Load、cmd 两入口|TestLimits、environment/runtime.log 和 scheduler.log|PASS
实机|scripts/session.py、k8s-samples.sh、verify-v141.sh|verified.json、summary、各场景 round-1 至 round-3|PASS
身份与聚合|保留原逻辑身份|Pod UID、PodName、OS PID、节点汇总及多 Pod 资源扩展|DEFERRED
可选|无强制门禁|链式、压力、吞吐极限、多 Pod、32 并发实机及冷温专项|NOT_RUN
