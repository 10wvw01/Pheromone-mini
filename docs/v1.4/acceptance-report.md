# V1.4 验收

证据根为 test-results/v1.4，以下文件默认位于 acceptance。只对表列范围给出结论。TC-03、大规模并发、压力、吞吐极限、多 Pod 扩展和冷温性能专项均为 OPTIONAL / NOT_RUN。

编号|范围|实现文件与入口|用例|结论|证据及限制
---|---|---|---|---|---
AT-01|制品上传与完整性|internal/node/artifact/manager.go Upload|TestImmutable、register.sh|PASS|registration.jsonl、unit-tests.log
AT-02|App 注册幂等|internal/node/registry/registry.go Register|primitives.py|PASS|primitives.jsonl
AT-03|非法配置、冲突与缺失|internal/node/registry/registry.go build|TestInvalid、TestRestoreAndFanout、faults.py|PASS|unit-tests.log、faults.log
AT-04|启动恢复|internal/node/registry/registry.go Restore|rollout restart|PASS|restored.json、restart.jsonl、recheck.jsonl
AT-05|进程注册|internal/node/noderesource/ledger.go Register|k8s-samples.sh|单 Pod PASS|六轮 resources 与 pods 文件，多 Pod 同时注册 NOT_RUN
AT-06|真实配额|internal/platform/resourceprobe/probe.go Sample|check-samples.py|PASS|clock、resources、end
AT-07|单 Task|internal/node/trigger/index.go Match|session.py single_test|PASS|e2e-results.jsonl、../verified.json
AT-08|双 Task|internal/node/trigger/index.go Match|session.py dual_test、pod-admission.py|PASS|admission.jsonl、../verified.json
AT-09|精确优先、兜底、资源不足不回退、未命中、发布失败|internal/node/trigger/index.go Match、internal/mock/datapool/pool.go Put|primitives.py、TestPublishFailure、TestTerminal|PASS|primitives.jsonl、primitives-restart.jsonl、unit-tests.log
AT-10|进程择优|internal/node/scheduler/schedule.go Schedule|TestScoringReplacement、TestTieAndExit|单测 PASS|unit-tests.log，多 Pod 实验 NOT_RUN
AT-11|资源和队列过滤|internal/node/scheduler/schedule.go Schedule|TestConcurrentReservation|PASS|unit-tests.log
AT-12|失败与独立执行|internal/node/scheduler/schedule.go Schedule|pod-admission.py|PASS|admission.jsonl
AT-13|忙时入队|internal/runtime/manager/runtime.go Receive|TestProbeAndQueue、pod-admission.py|PASS|admission.jsonl
AT-14|预占、乱序、未知结果和幂等|internal/node/noderesource/ledger.go Report、Update|TestLostHTTPAck、TestUnknownAndReconciliation、TestConcurrentReservation|PASS|quality.log、unit-tests.log
AT-15|真实插件、损坏、缺失、ABI|internal/platform/pluginloader/loader.go Load|TestCorruptionAndMissing、TestPlatformRejection、faults.py|PASS|faults.log、unit-tests.log、各轮 prime
AT-16|退出和结算|internal/runtime/manager/runtime.go drain|faults.py|PASS|faults.log 的 SIGTERM 和 SIGKILL
AT-17|跨进程链|internal/node/scheduler/schedule.go Schedule|TC-03|NOT_RUN|可选，本期不做链式实验

## 强制门禁

门禁|结论|依据
---|---|---
Gate-01|PASS|指定祖先、code-reuse-analysis.md、architecture-review.md 与 baseline.log
Gate-02|PASS|quality.log、unit-tests.log、architecture-check.log、coverage.log、environment/build。跨包单测覆盖率 57.3%，不包括外部进程
Gate-03|PASS|上述必验路径、异常和重启实测。专项首次失败与修复见 implementation-decisions.md
Gate-04|PASS|verified.json、每轮原始文件及 summary，scripts/verify-v14.sh 解压读取并比对全部统计
Gate-05|PASS|完整 HTML 与 examples、155 项追踪、17 项范围说明、性能报告、提交审查

未独立验证的子条件见 implementation-traceability.md。未将单 Pod 结果外推为多 Pod 能力。
