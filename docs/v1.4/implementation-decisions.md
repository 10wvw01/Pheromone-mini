# 实施决定及限制

- 保留四进程和内部调度接口。契约 JSON 使用独立 wireTask，业务上下文保持扁平。ABI task-abi-v2，BuildID v1.4，部署身份另用 SHA256 核对。输入文档未改动。
- 配置存入 apps 桶的 {app_name}/registration.json，保存 App 和固定制品引用。注册先校验，管理锁串行构建完整候选索引，持久化后 atomic.Pointer.Store。恢复全部成功才发布。注册及恢复从 task-artifacts 校验 manifest 和实际字节，增加管理路径 I/O。热路径只读一次索引。
- 固定主题 data.written，无可靠重放或事件去重。App ACTIVE 与订阅就绪独立。三种 App 的每次成功写入均发布。末端桶应无匹配规则。额外专项首版使用回写原桶的示例插件，IMMEDIATE 再次命中。检测时计数增量已达 16，测试断言失败，已缩容停止 Runtime。改用 tests/integration/probe 在独立桶写输出，重启前后各六项通过。首版诊断发生于正式实验之后，未并入统计。生产配置仍须防止业务递归。
- 异常用例首次改名遗漏函数引用，按预期被 INVALID_CONFIG 拒绝。修正引用后实测 FUNCTION_NOT_FOUND。重启测试曾在资源列表为空时触发 Python TypeError，修正 check-samples.py 的空列表处理，未修改超时，再次重启通过。后续变更仅测试工具、断言、文档和归档。
- 使用最新规模取代设计中的旧规模。热态以 3×500 为准，TC-03、冷温和压力专项不影响交付。正式采样使用低开销全局原子计数差，要求测试独占。相同输入多次投递产生不同 TaskID。未引入事件持久化、自循环检测或跨进程重试。
