// Package mockpool provides the temporary process-wide downstream queue.
package mockpool

import "triggerEngine/internal/contract"

const capacity = 4

// The queue is ready at package initialization and lives until process exit.
var queue = make(chan contract.TaskInvocation, capacity)

// TryEnqueue accepts a request by value and borrows its batch address.
// TryEnqueue 尝试将调用加入共享模拟任务池。
// 参数：task 为待处理的任务调用。
// 返回：任务池返回的受理状态。
func TryEnqueue(task contract.TaskInvocation) contract.EnqueueResult {
	select {
	case queue <- task:
		return contract.EnqueueAccepted
	default:
		return contract.EnqueueNoCapacity
	}
}

// TryDequeue is used by the demo consumer to retrieve an accepted request.
// TryDequeue 尝试从共享模拟任务池取出调用。
// 返回：取到的调用及是否有调用可取。
func TryDequeue() (contract.TaskInvocation, bool) {
	select {
	case task := <-queue:
		return task, true
	default:
		return contract.TaskInvocation{}, false
	}
}
