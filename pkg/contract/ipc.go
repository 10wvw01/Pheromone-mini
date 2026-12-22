package contract

type DispatchRequest struct {
	RequestID        string       `json:"request_id"`
	SchedulerEpoch   string       `json:"scheduler_epoch"`
	TargetProcessID  string       `json:"target_process_id"`
	TargetRuntimeID  string       `json:"target_runtime_id"`
	AcceptDeadlineNS int64        `json:"accept_deadline_ns"`
	Task             TaskInstance `json:"task"`
}
type DispatchResponse struct {
	RequestID string `json:"request_id"`
	TaskID    string `json:"task_id"`
	StateRev  uint64 `json:"state_rev"`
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
