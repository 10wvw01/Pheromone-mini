# 历史阻塞说明：真实第三方四池接口联调

> 2026-12-08 更新：用户确认第三方尚未开发完成，采用自定义 Mock 环境验证调度侧。本轮 PoC 4 阻塞解除，Mock 验收已通过，见 [PoC 4 验收报告](POC-04-Mock四池验收报告.md)；PoC 5 同样已完成 Mock 验收。下文仅保留真实第三方交付后的接口接入检查项，不再作为 Mock 工作的暂停条件。

## 2. 真实第三方接口需求

每个业务进程内有四个独立 Pool；每个 Pool 有独立 Task Queue 和 Worker。

| 接口/能力 | 必须验证的行为 | 当前状态 |
|---|---|---|
| 查询空闲 Worker | 指定 Pool 返回当前可用 Worker 数量 | 第三方新接口待提供 |
| TryEnqueue | 尝试将 Task 原子提交给指定 Pool | 当前仓库只有 Mock Pool 适配 |
| 入队结果 | 明确区分 Accepted、NoCapacity、Error | 需以真实接口签名确认 |
| Worker Started | Worker 真正开始执行时报告 TaskID | 回调/执行包装层待确认 |
| Worker Completed | 业务执行完成后报告成功 | 回调/执行包装层待确认 |
| Worker Failed | 业务执行失败后报告错误 | 回调/执行包装层待确认 |
| Pool 能力范围 | 四个 Pool 是否执行相同函数集合，Task 是否可任意跨池 | 待确认 |

Started/Completed/Failed 是 PoC 3 Task Journal 生命周期闭环的外部依赖；没有这些反馈，系统无法可靠区分已排队、执行中和已完成任务。

## 3. 恢复推进所需的最小材料

请提供以下任意一种可实际编译/调用的材料：

1. 第三方四个 Pool 的源码仓库或 Go SDK/模块地址；
2. 若暂时不能提供源码，提供可编译的 Go 接口定义、结构体和调用示例；
3. 空闲 Worker 查询、TryEnqueue 的完整参数/返回值/错误语义；
4. Worker Started/Completed/Failed 的回调或执行包装接入方式；
5. 依赖的 Go 版本、目标 Linux 发行版及运行方式。

## 4. 恢复后 PoC 4 的验证范围

拿到真实依赖后，按以下顺序执行：

1. 编译并连接四个真实 Pool，不使用 Mock Pool 替代；
2. 分别查询四个 Pool 的空闲 Worker 数量；
3. 验证查询结果与 TryEnqueue 之间的并发竞争；
4. 验证 Accepted / NoCapacity / Error 三种结果；
5. 验证本地 Pool 入队前 Task Journal 已有 CREATED 记录；
6. 验证 Worker Started / Completed / Failed 更新同一个 TaskID 的 Journal；
7. 验证 Pool 拒绝时可以按已冻结设计交回跨进程调度路径；
8. 执行构建、race、重复测试，并记录真实依赖版本。


真实第三方交付后按上述检查项补充联调。不影响自定义 Mock 环境开发。
