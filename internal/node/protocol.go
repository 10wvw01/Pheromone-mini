package node

import "triggerEngine/internal/queue"

// 进程状态用于路由资格判定，原因码用于解释注销、退出或任务拒绝。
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

// RegisterRequest 携带 PID、启动刻度、启动域和配置摘要，供 Node 校验注册身份与部署一致性。
type RegisterRequest struct {
	PID          int    `json:"pid"`
	StartTicks   uint64 `json:"start_ticks"`
	NodeBootID   string `json:"node_boot_id"`
	ConfigDigest string `json:"config_digest"`
}

// RegisterResponse 返回 Node 分配的进程身份、当前进程状态及来源和目标队列描述。
type RegisterResponse struct {
	ProcessID    string                `json:"process_id"`
	ProcessState string                `json:"process_state"`
	ConfigDigest string                `json:"config_digest"`
	TaskInput    queue.QueueDescriptor `json:"task_input"`
	TaskOutput   queue.QueueDescriptor `json:"task_output"`
}

// LoadReport 描述业务进程同一采样时刻的资源余量和资源域，序号用于忽略旧报告。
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

// LoadResult 确认 Node 对指定进程某个序号的负载报告的受理结果。
type LoadResult struct {
	ProcessID string `json:"process_id"`
	Sequence  uint64 `json:"sequence"`
	Status    string `json:"status"`
}

// UnregisterRequest 请求撤销指定进程的注册，并附上退出原因码。
type UnregisterRequest struct {
	ProcessID  string `json:"process_id"`
	ReasonCode string `json:"reason_code"`
}

// UnregisterResponse 返回注销后的进程状态和关联输出队列的状态。
type UnregisterResponse struct {
	ProcessID    string `json:"process_id"`
	ProcessState string `json:"process_state"`
	QueueState   string `json:"queue_state"`
}

// ProcessStateEvent 是 Node 异步发布的进程状态变化，携带进程标识和状态原因。
type ProcessStateEvent struct {
	ProcessID    string `json:"process_id"`
	ProcessState string `json:"process_state"`
	Reason       string `json:"reason"`
}
