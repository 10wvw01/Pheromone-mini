package engine

import (
	"triggerEngine/internal/contract"
	"triggerEngine/mockpool"
)

// downstreamPool forwards to the process-wide downstream entry point.
// When the real Pool is available, switch the downstream binding here.
type downstreamPool struct{}

// TryEnqueue 尝试将调用放入适配的任务池。
// 参数：task 为待处理的任务调用。
// 返回：任务池返回的受理状态。
func (downstreamPool) TryEnqueue(task contract.TaskInvocation) contract.EnqueueResult {
	return mockpool.TryEnqueue(task)
}
