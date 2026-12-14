// Package api 提供应用初始化和数据就绪通知接口。
package api

import (
	"triggerEngine/internal/contract"
	"triggerEngine/internal/perftrace"
	"triggerEngine/internal/wiring"
)

type (
	// DataReadyEvent 是 V0.7.0 的数据就绪通知，DataAddr 为不透明 string token。
	DataReadyEvent = contract.DataReadyEvent
	// FunctionIdentity 标识通知的来源函数。
	FunctionIdentity = contract.FunctionIdentity
	// GPUResourceSpec 描述 V0.6 §14.7 的 GPU 资源需求。
	GPUResourceSpec = contract.GPUResourceSpec
	// ResourceSpec 描述 V0.6 §10.5.4 的函数资源需求。
	ResourceSpec = contract.ResourceSpec
	// FunctionInfo 携带 V0.6 §10.5.4 定义的执行入口和资源配置。
	FunctionInfo = contract.FunctionInfo
	// ForwardTask 是 Local、Node、Queue 共用的跨进程任务描述。
	ForwardTask = contract.ForwardTask
	// TaskInvocation 是 V0.7.0 定义的六字段任务描述。
	TaskInvocation = contract.TaskInvocation
	// StatusCode 是 V0.6 附录 D §D.8 定义的接口状态码。
	StatusCode = contract.StatusCode
	// APIError 是 V0.6 §10.5.6 定义的结构化接口错误。
	APIError = contract.APIError
	// EnqueueResult 表示 V0.6 §10.5.7 定义的任务池接收结果。
	EnqueueResult = contract.EnqueueResult
	// TaskPool 是 V0.6 §10.7 定义的下游入队接口。
	TaskPool = contract.TaskPool
)

const (
	ErrNotInitialized   = contract.ErrNotInitialized
	ErrInvalidArgument  = contract.ErrInvalidArgument
	ErrConfigRead       = contract.ErrConfigRead
	ErrInvalidConfig    = contract.ErrInvalidConfig
	ErrInvalidState     = contract.ErrInvalidState
	ErrNodeNotReady     = contract.ErrNodeNotReady
	ErrPendingQueueFull = contract.ErrPendingQueueFull
	ErrInternal         = contract.ErrInternal

	EnqueueAccepted   = contract.EnqueueAccepted
	EnqueueNoCapacity = contract.EnqueueNoCapacity
	EnqueueError      = contract.EnqueueError
)

// TriggerInit 按 V0.6 接口设计 §10.6.1 读取并注册一个应用。调用方须在发送业务通知前完成所有应用的初始化。
// 参数：appJSONPath 为应用 JSON 配置路径。
// 返回：操作失败原因，成功时为 nil。
func TriggerInit(appJSONPath string) error {
	return wiring.Instance().Init(appJSONPath)
}

// EventTriggerNotify 处理 SDK 成功提交后的数据就绪通知。
// 函数产出时，SDK 从协程池提供的本次调用上下文透传 sourceFunction。外部 Actor 产出时传 FunctionIdentity{}。
// event.DataAddr 必须是非空不透明 token；由 Data SDK 负责 token 解析、寻址和数据生命周期。
// 参数：event 为待匹配的就绪事件，含应用、桶、键、会话和数据地址；sourceFunction 为生产数据的函数身份，外部 Actor 使用零值。
// 返回：操作失败原因，成功时为 nil。
func EventTriggerNotify(event DataReadyEvent, sourceFunction FunctionIdentity) error {
	at := perftrace.Now()
	record := perftrace.Event(event)
	perftrace.Save(at, "T03", record)
	err := wiring.Instance().Notify(event, sourceFunction)
	record.Result = "ok"
	if err != nil {
		record.Result = "error"
	}
	perftrace.Mark("D01.return", record)
	return err
}

// EventTriggerNotifyWithPublisherContext is an experiment-only diagnostic entry.
// It records T03 before collecting the publisher's OS context, so context sampling
// does not enter the measured T02→T03 interval or change the normal API path.
func EventTriggerNotifyWithPublisherContext(event DataReadyEvent, sourceFunction FunctionIdentity,
	operation *perftrace.PublisherOperation) error {
	at := perftrace.Now()
	record := perftrace.Event(event)
	if operation != nil {
		record.PublisherContext = operation.Complete(at)
	}
	perftrace.Save(at, "T03", record)
	err := wiring.Instance().Notify(event, sourceFunction)
	record.Result = "ok"
	if err != nil {
		record.Result = "error"
	}
	perftrace.Mark("D01.return", record)
	return err
}
