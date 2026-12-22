# V1.5.0 实现清单与基线追踪

基线 62a5a8348b29e1496d902db73f15385d0f53c546 至 889374b 仅增加冻结设计。按依赖顺序实施下列迁移。

|V1.4.1|V1.5.0 工作项|验证|
|---|---|---|
|pkg/taskapi、旧 TaskContext|冻结 ABI、按来源 PID 注入 SDK|FUNC、真实插件|
|HTTP、Bus|mock/ipc 分帧、关联、独立订阅|IPC、断连|
|Mock SDK|mock/datasdk 客户端及绑定，pkg/taskapi 保留 Put/Get|FUNC、ABI|
|Mock Pool|mock/datapool 单槽、memfd、Owner 和回收|DP、race|
|registry、trigger、MinIO|internal/app 严格配置、固定文件 pluginloader、直接遍历|NS、RT|
|eventconsumer|internal/node 串行构建、回滚、ACK、异步结算|NS、MSG|
|scheduler、noderesource、taskstate、resource|保留账本、评分、准入与 Revision，适配 IPC 和引用|原有回归及跨 Pod|
|manager、taskqueue、resourceprobe|保留采集、准入和队列，改造 Worker、注册和 Drain|RT|
|controlpool|进程内 Actor、Gob、按 MessageID 去重|MSG|
|单 Pod 与 HTTP 脚本|三 Pod HostPath、UDS、冷热门禁和结果归档|DEP、FAIL、性能|

06 §7.3 的“正在重试通知”与冻结总则冲突。遵照总则和 02、03、04、08，NotifyError 后不重投。旧版本脚本和归档仅用于历史复核，使用对应版本检出执行。

简易依赖统一在 mock/，实际数据通路与冻结协议保持一致。Go 测试使用 tests/ 下的独立包，插件夹具位于 tests/runtime/testdata，验收脚本位于 tests/e2e/v150。
