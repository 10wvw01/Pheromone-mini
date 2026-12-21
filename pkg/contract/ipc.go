package contract

type DispatchRequest struct {
	RequestID, SchedulerEpoch, TargetProcessID, TargetRuntimeID string
	AcceptDeadlineNS                                            int64
	Task                                                        TaskInstance
}
type DispatchResponse struct {
	RequestID, TaskID string
	StateRev          uint64
	DispatchResult
}

func (x DispatchResult) ValidAck() bool {
	if x.Rev == 0 {
		return false
	}
	switch x.State {
	case "REJECTED":
		return !x.Accepted
	case "QUEUED", "PREPARING", "RUNNING", "SUCCEEDED", "FAILED":
		return x.Accepted
	}
	return false
}
