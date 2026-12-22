package contract

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"runtime"
	"triggerEngine/pkg/taskapi"
)

func ID() string { var b [16]byte; rand.Read(b[:]); return hex.EncodeToString(b[:]) }

type Platform struct {
	ABI   string `json:"abi_version"`
	Build string `json:"build_id"`
	Go    string `json:"go_version"`
	OS    string `json:"os"`
	Arch  string `json:"arch"`
}

func Local() Platform {
	return Platform{"task-abi-v2", "v1.4", runtime.Version(), runtime.GOOS, runtime.GOARCH}
}

type Artifact struct {
	Platform
	SHA    string `json:"sha256"`
	Key    string `json:"object_key"`
	Size   int64  `json:"size_bytes"`
	Bucket string `json:"bucket"`
	ID     string `json:"artifact_id"`
}
type Demand struct {
	Cores float64 `json:"cpu_cores"`
	MB    int64   `json:"memory_mb"`
}
type FunctionDefinition struct {
	SO       string `json:"so_name"`
	Func     string `json:"func_name"`
	Resource Demand `json:"resource"`
}
type Primitive struct {
	Key       json.RawMessage `json:"key_name,omitempty"`
	Functions []string        `json:"functions"`
}
type TriggerRule struct {
	Bucket    string    `json:"bucket"`
	Name      string    `json:"trigger_name"`
	Type      string    `json:"primitive_type"`
	Primitive Primitive `json:"primitive"`
}
type AppDefinition struct {
	AppName   string               `json:"app_name"`
	Functions []FunctionDefinition `json:"functions"`
	Triggers  []TriggerRule        `json:"triggers"`
}
type Trace struct {
	T        [19]int64
	L        [8]int64
	WorkerID int
}
type Message struct {
	SessionID string `json:"session_id"`
	Bucket    string `json:"bucket"`
	Key       string `json:"key"`
	Payload   []byte `json:"payload"`
	Start     int64
}
type Event struct {
	EventID string `json:"event_id"`

	SessionID string `json:"session_id"`
	Bucket    string `json:"bucket"`
	Key       string `json:"key"`
	DataRef   string `json:"data_ref"`
	Trace
}
type RuntimeIdentity struct{ SchedulerEpoch, ProcessID, RuntimeID string }
type TaskInstance struct {
	taskapi.TaskContext
	Definition FunctionDefinition
	Artifact   Artifact
	Target     RuntimeIdentity
	Deadline   int64
	Trace
}
type DispatchResult struct {
	Task          TaskInstance
	State, Reason string
	Rev           uint64
	Accepted      bool
}

func (r DispatchResult) Done() bool {
	return r.State == "FAILED" || r.State == "SUCCEEDED" || r.State == "REJECTED"
}

type Budget struct{ CPU, Memory, Queue int64 }

func (d Demand) Need() Budget { return Budget{int64(d.Cores*1000 + 0.5), d.MB << 20, 1} }
func (b Budget) Fits(n Budget) bool {
	return b.CPU >= n.CPU && b.Memory >= n.Memory && b.Queue >= n.Queue
}

type Snapshot struct {
	RuntimeIdentity
	Platform
	Sequence      uint64
	At            int64
	Limit, Used   Budget
	Workers, Busy int
	Active        []DispatchResult
}
type ProcessResourceView struct {
	Snapshot
	State                         string
	Available, Pending, Committed Budget
}
type ScoredCandidate struct {
	RuntimeIdentity
	Score float64
}
