# PoC 4 阻塞说明：真实第三方四池接口联调

- **状态：BLOCKED，尚未开始真实池联调**
- **开发分支：** `feature/node-scheduler`
- **前置：** PoC 1、PoC 2、PoC 3 已在当前 Debian Linux 环境通过
- **下一项：** PoC 4——四个真实第三方独立 Task Coroutine Pool 接口联调
- **PoC 5：** 暂不启动，必须等待 PoC 4 完成

## 1. 阻塞原因

当前仓库可用的 Pool 实现仍是 mockpool。已有的 Pool 接入边界只能确认 TryEnqueue 这一类窄接口；没有可供本次验证的真实第三方 Pool 源码、SDK、包名、仓库地址或可编译依赖。

此前已明确第三方团队将提供四个独立协程池及查询空闲 Worker 的接口，但当前材料没有给出实际 API 签名和生命周期回调实现。

因此，继续用 Mock Pool 编写适配器只能重复 PoC 3 的模拟验证，不能证明真实四池接口可编译、可调用或满足 At-least-once。**不把 Mock Pool 测试冒充 PoC 4 通过。**

## 2. 当前已知的第三方接口需求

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

## 5. 暂停边界

在真实第三方 Pool 依赖和接口定义到位之前：

- 不实现伪造的“真实池”适配层；
- 不将 Mock Pool 的成功结果作为 PoC 4 验收；
- 不启动 PoC 5 的 Data SDK 地址跨进程透传；
- 保留 PoC 1–3 已通过的代码和测试，不回退已验证成果。

**当前暂停在 PoC 4 的真实依赖接入点，等待第三方接口材料或用户决策。**
