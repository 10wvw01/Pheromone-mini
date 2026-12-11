package queue

import "triggerEngine/internal/perftrace"

func DeliveryTrace(d Delivery) perftrace.Record {
	record := perftrace.Forward(d.Task)
	record.Queue, record.Generation, record.Delivery, record.Attempt = d.QueueID, d.QueueGeneration, d.DeliveryID, d.Attempt
	return record
}

func transferTrace(req TransferRequest) perftrace.Record {
	return perftrace.Record{Queue: req.TargetQueueID, Generation: req.TargetQueueGeneration, Delivery: req.SourceDeliveryID, Process: req.TargetProcessID}
}

func receiveStage(queueID string) string {
	if queueID == TaskInputQueueID {
		return "D07"
	}
	return "D12"
}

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
