package node

import "triggerEngine/internal/queue"

const (
	StateRegistering = "REGISTERING"
	StateNotReady    = "NOT_READY"
	StateReady       = "READY"
	StateDraining    = "DRAINING"
	StateDead        = "DEAD"

	ReasonNormalShutdown = "NORMAL_SHUTDOWN"
	ReasonSourceExited   = "SOURCE_PROCESS_EXITED"
	ReasonUnregistered   = "SOURCE_PROCESS_UNREGISTERED"
	ReasonTargetExited   = "TARGET_PROCESS_EXITED"
	ReasonInvalidTask    = "INVALID_TASK"
)

type RegisterRequest struct {
	PID          int    `json:"pid"`
	StartTicks   uint64 `json:"start_ticks"`
	NodeBootID   string `json:"node_boot_id"`
	ConfigDigest string `json:"config_digest"`
}

type RegisterResponse struct {
	ProcessID    string                `json:"process_id"`
	ProcessState string                `json:"process_state"`
	ConfigDigest string                `json:"config_digest"`
	TaskInput    queue.QueueDescriptor `json:"task_input"`
	TaskOutput   queue.QueueDescriptor `json:"task_output"`
}

type LoadReport struct {
	ProcessID               string   `json:"process_id"`
	NodeBootID              string   `json:"node_boot_id"`
	Sequence                uint64   `json:"sequence"`
	SampledAtMonotonicRawNS uint64   `json:"sampled_at_monotonic_raw_ns"`
	CPUAvailableCores       float64  `json:"cpu_available_cores"`
	MemoryAvailableBytes    uint64   `json:"memory_available_bytes"`
	CPUResourceDomainIDs    []string `json:"cpu_resource_domain_ids"`
	MemoryResourceDomainIDs []string `json:"memory_resource_domain_ids"`
	CgroupVersion           int      `json:"cgroup_version"`
	CgroupPath              string   `json:"cgroup_path"`
}

type LoadResult struct {
	ProcessID string `json:"process_id"`
	Sequence  uint64 `json:"sequence"`
	Status    string `json:"status"`
}

type UnregisterRequest struct {
	ProcessID  string `json:"process_id"`
	ReasonCode string `json:"reason_code"`
}

type UnregisterResponse struct {
	ProcessID    string `json:"process_id"`
	ProcessState string `json:"process_state"`
	QueueState   string `json:"queue_state"`
}

type ProcessStateEvent struct {
	ProcessID    string `json:"process_id"`
	ProcessState string `json:"process_state"`
	Reason       string `json:"reason"`
}
