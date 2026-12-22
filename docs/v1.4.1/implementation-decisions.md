# V1.4.1 实施决定

保持环境变量配置，由 internal/platform/config.Load 解析并由两个入口注入，启动时输出生效参数。计数必须为正整数，持续时间需包含单位。越界、零值、空串和格式错误拒绝启动。

变量|默认值|允许范围|用途
---|---|---|---
MAX_INFLIGHT_EVENTS|128|1–65536|解码前申请，匹配与实例构造完释放
CONSUMER_WORKERS|8|1–256|执行 Trigger 的 Worker
MAX_INFLIGHT_DISPATCH|4|1–1024|资源查询及预占前申请，调度返回时释放
DISPATCH_TIMEOUT|100ms|1ms–1m|只约束 Dispatch 请求上下文
TASK_ACCEPT_DEADLINE|500ms|1ms–1m|Scheduler 生成绝对单调截止，Runtime 校验
TASK_QUEUE_CAPACITY|32|1–2048|业务 Runtime 本地队列

事件流改为订阅后按需拉取。适配器不另存已解码 Event。消费者上限包括等待、匹配和构造，不包括已构造的任务。事件队列最多 128，任务队列 128，调度工作协程数取 Worker 数与下发上限较大者。满时先阻止读取，HTTP 内核缓冲耗尽后传导至订阅端，发布端可收到 429。提交成功后发布失败保留 DataRef。连接中断没有可靠重放保证。

同函数选择和 Dispatch 使用同一个函数级许可，等待可取消，函数间只共享下发容量。轮询先排序再对各同分组旋转，只有同分选择成功接收才计一次。未知结果暂不计数，后续同函数可以按已确认位置选择。Outcome 从账本读取接收和终态，下一次选择前或定时对账时按 TaskID 结清一次。Resolve 不重复下发。对账仍沿用原来最多十次查询及失联结算。

保留 task-abi-v2 的调用签名。JSON 标签和构建标识更新后整批重建，禁止复用 V1.4 插件、缓存和旧 manifest。新数据使用独立命名空间 pheromone-v141 和独立 PV。仅测试工具采集 Pod 与宿主进程证据，资源模型不扩展这些字段。
