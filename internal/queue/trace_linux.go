package queue

import "triggerEngine/internal/perftrace"

// DeliveryTrace 构造投递阶段跟踪上下文。
// 参数：d 为投递内容及租约信息。
// 返回：perftrace.Record 值。
func DeliveryTrace(d Delivery) perftrace.Record {
	record := perftrace.Forward(d.Task)
	record.Queue, record.Generation, record.Delivery, record.Attempt = d.QueueID, d.QueueGeneration, d.DeliveryID, d.Attempt
	return record
}

// transferTrace 构造任务转移的跟踪记录。
// 参数：req 为本次调用的请求。
// 返回：perftrace.Record 值。
func transferTrace(req TransferRequest) perftrace.Record {
	return perftrace.Record{Queue: req.TargetQueueID, Generation: req.TargetQueueGeneration, Delivery: req.SourceDeliveryID, Process: req.TargetProcessID}
}

// receiveStage 记录接收投递过程中的阶段。
// 参数：queueID 为队列的逻辑标识。
// 返回：该操作生成或使用的文本。
func receiveStage(queueID string) string {
	if queueID == TaskInputQueueID {
		return "D07"
	}
	return "D12"
}

// TraceReadable 记录读侧收到的就绪提示。
// 参数：point 为测试等待触发的故障注入阶段；event 为待处理的事件。
func TraceReadable(point string, event QueueEvent) {
	if !perftrace.Detailed() || event.EventType != EventReadable {
		return
	}
	stage := "D11"
	if event.QueueID == TaskInputQueueID {
		stage = "D06"
	}
	perftrace.Detail(stage+"."+point, perftrace.Record{Event: event.EventID, Sequence: event.EventSequence, Queue: event.QueueID,
		Generation: event.QueueGeneration, Value: uint64(event.ReadyCount)})
}

// callTrace 建立用于 Queue 调用的跟踪上下文。
// 参数：request 为与当前请求类型对应的值。
// 返回：调用阶段名、返回阶段名和跟踪记录；未跟踪操作返回空阶段名。
func callTrace(request any) (string, string, perftrace.Record) {
	switch req := request.(type) {
	case WriteRequest:
		r := perftrace.Forward(req.Task)
		r.Queue, r.Generation = req.QueueID, req.QueueGeneration
		return "T09", "input.write_return", r
	case TransferRequest:
		return "T15", "D13.return", transferTrace(req)
	case ReceiveRequest:
		stage := receiveStage(req.QueueID)
		return stage + ".call", stage + ".return", perftrace.Record{Queue: req.QueueID, Generation: req.QueueGeneration}
	case AckRequest:
		return "D14.call", "D14.return", perftrace.Record{Queue: req.QueueID, Generation: req.QueueGeneration, Delivery: req.DeliveryID}
	}
	return "", "", perftrace.Record{}
}
