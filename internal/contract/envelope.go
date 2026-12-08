package contract

import "time"

// TaskEnvelope is the versioned inter-process task description. DataRef is
// an opaque Data SDK token; only the SDK adapter may interpret it.
type TaskEnvelope struct {
	Version                 uint16       `json:"version"`
	TaskID                  string       `json:"task_id"`
	SourceProcessInstanceID string       `json:"source_process_instance_id"`
	AppName                 string       `json:"app_name"`
	FuncName                string       `json:"func_name"`
	SOName                  string       `json:"so_name"`
	SessionID               string       `json:"session_id"`
	DataRef                 string       `json:"data_ref"`
	Resource                ResourceSpec `json:"resource"`
	Deadline                time.Time    `json:"deadline"`
}

const TaskEnvelopeVersion uint16 = 1

// TaskDelivery identifies one cross-process dispatch. Old queued copies must
// never be admitted merely because their TaskID matches a newer attempt.
type TaskDelivery struct {
	Task                    TaskEnvelope `json:"task"`
	TargetProcessID         string       `json:"target_process_id"`
	TargetProcessInstanceID string       `json:"target_process_instance_id"`
	DeliveryAttempt         uint32       `json:"delivery_attempt"`
}
