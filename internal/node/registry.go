// Package node manages node-wide process state and scheduling.
package node

import (
	"errors"
	"math"
	"sort"
	"sync"
	"time"

	"triggerEngine/internal/contract"
)

var ErrUnknownProcess = errors.New("unknown process")
var ErrStaleInstance = errors.New("stale or conflicting process instance")
var ErrInvalidLoad = errors.New("invalid load snapshot")

const (
	ProcessReady   = "READY"
	ProcessSuspect = "SUSPECT"
	ProcessDead    = "DEAD"
)

type Load struct {
	SampleTime      time.Time `json:"sample_time,omitempty"`
	Sequence        uint64    `json:"sequence,omitempty"`
	InvalidReason   string    `json:"invalid_reason,omitempty"`
	CPULimit        float64   `json:"cpu_limit,omitempty"`
	CPUUsed         float64   `json:"cpu_used,omitempty"`
	MemoryLimit     uint64    `json:"memory_limit_bytes,omitempty"`
	MemoryUsed      uint64    `json:"memory_used_bytes,omitempty"`
	CPUAvailable    float64   `json:"cpu_available"`
	MemoryAvailable uint64    `json:"memory_available_bytes"`
	PoolIdle        [4]int    `json:"pool_idle"`
}

type Process struct {
	State        string
	ID           string
	Instance     string
	HeartbeatAt  time.Time
	LoadAt       time.Time
	LoadSequence uint64
	Load         Load
}

type Registry struct {
	mu           sync.RWMutex
	processes    map[string]Process
	allowed      map[string]bool
	heartbeatTTL time.Duration
	loadTTL      time.Duration
}

func NewRegistry(ids []string, heartbeatTTL, loadTTL time.Duration) *Registry {
	r := &Registry{processes: make(map[string]Process), allowed: make(map[string]bool), heartbeatTTL: heartbeatTTL, loadTTL: loadTTL}
	for _, id := range ids {
		r.allowed[id] = true
	}
	return r
}

// Register refuses to replace a live instance. A restarted process can claim
// its stable ID after the old instance expires; old reports are then rejected.
func (r *Registry) Register(id, instance string, now time.Time) error {
	return r.register(id, instance, now, false, false)
}

func (r *Registry) register(id, instance string, now time.Time, proofHeld, previousDead bool) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	if !r.allowed[id] {
		return ErrUnknownProcess
	}
	if instance == "" || len(instance) > 128 {
		return ErrStaleInstance
	}
	for otherID, p := range r.processes {
		if otherID != id && p.Instance == instance {
			return ErrStaleInstance
		}
	}
	old, ok := r.processes[id]
	if ok && old.Instance == instance {
		if old.State == ProcessDead || (!proofHeld && !fresh(now, old.HeartbeatAt, r.heartbeatTTL)) {
			return ErrStaleInstance
		}
		if proofHeld {
			old.HeartbeatAt, old.State = now, ProcessReady
			// Re-registration after suspect requires a new load report.
			old.LoadAt = time.Time{}
			r.processes[id] = old
		}
		return nil
	}
	if ok && !previousDead && old.State != ProcessDead && fresh(now, old.HeartbeatAt, r.heartbeatTTL) {
		return ErrStaleInstance
	}
	r.processes[id] = Process{ID: id, Instance: instance, HeartbeatAt: now, State: ProcessReady}
	return nil
}

func fresh(now, at time.Time, ttl time.Duration) bool {
	return !at.IsZero() && !now.Before(at) && now.Sub(at) <= ttl
}

func (r *Registry) Heartbeat(id, instance string, now time.Time) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.processes[id]
	if !ok || p.Instance != instance || p.State == ProcessDead || !fresh(now, p.HeartbeatAt, r.heartbeatTTL) {
		return ErrStaleInstance
	}
	p.HeartbeatAt, p.State = now, ProcessReady
	r.processes[id] = p
	return nil
}

func (r *Registry) Report(id, instance string, load Load, now time.Time) error {
	if (load.Sequence != 0 && load.SampleTime.IsZero()) || len(load.InvalidReason) > 256 || (!load.SampleTime.IsZero() && (load.SampleTime.After(now) || now.Sub(load.SampleTime) > r.loadTTL)) {
		return ErrInvalidLoad
	}
	if math.IsNaN(load.CPUAvailable) || math.IsInf(load.CPUAvailable, 0) || load.CPUAvailable < 0 {
		return ErrInvalidLoad
	}
	for _, n := range load.PoolIdle {
		if n < 0 || n > 65536 {
			return ErrInvalidLoad
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.processes[id]
	if !ok || p.Instance != instance || p.State == ProcessDead || !fresh(now, p.HeartbeatAt, r.heartbeatTTL) {
		return ErrStaleInstance
	}
	if (load.Sequence == 0 && p.Load.Sequence != 0) || (load.Sequence != 0 && load.Sequence <= p.Load.Sequence) {
		return ErrInvalidLoad
	}
	p.Load, p.LoadAt = load, now
	p.LoadSequence++
	r.processes[id] = p
	return nil
}

func idle(load Load) int {
	var n int
	for _, x := range load.PoolIdle {
		n += x
	}
	return n
}

// Candidates uses only background core resource data; Local Scheduler must
// independently re-check all requested dimensions before actual admission.
func (r *Registry) Candidates(req contract.ResourceSpec, now time.Time) []Process {
	if math.IsNaN(req.CPUCores) || math.IsInf(req.CPUCores, 0) || req.CPUCores <= 0 || req.MemoryMB == 0 || req.MemoryMB > math.MaxUint64/(1<<20) {
		return nil
	}
	r.mu.RLock()
	defer r.mu.RUnlock()
	var out []Process
	for _, p := range r.processes {
		if p.State != ProcessReady || !fresh(now, p.HeartbeatAt, r.heartbeatTTL) || !fresh(now, p.LoadAt, r.loadTTL) || p.Load.InvalidReason != "" || (!p.Load.SampleTime.IsZero() && !fresh(now, p.Load.SampleTime, r.loadTTL)) {
			continue
		}
		if idle(p.Load) == 0 || p.Load.CPUAvailable < req.CPUCores || p.Load.MemoryAvailable < req.MemoryMB*(1<<20) {
			continue
		}
		out = append(out, p)
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if idle(a.Load) != idle(b.Load) {
			return idle(a.Load) > idle(b.Load)
		}
		if a.Load.CPUAvailable != b.Load.CPUAvailable {
			return a.Load.CPUAvailable > b.Load.CPUAvailable
		}
		if a.Load.MemoryAvailable != b.Load.MemoryAvailable {
			return a.Load.MemoryAvailable > b.Load.MemoryAvailable
		}
		return a.ID < b.ID
	})
	return out
}

func (r *Registry) Live(id, instance string, now time.Time) (Process, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.processes[id]
	return p, ok && p.Instance == instance && p.State == ProcessReady && fresh(now, p.HeartbeatAt, r.heartbeatTTL)
}

// Snapshot returns diagnostic state even for a process with invalid load.
func (r *Registry) Snapshot(id string) (Process, bool) {
	r.mu.RLock()
	defer r.mu.RUnlock()
	p, ok := r.processes[id]
	return p, ok
}

// UpdateHealth changes only the same instance, not a replacement that raced
// with the monitor. DEAD is irreversible for the instance.
func (r *Registry) UpdateHealth(id, instance string, observedHeartbeat time.Time, state string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	p, ok := r.processes[id]
	if !ok || p.Instance != instance || p.State == ProcessDead || !p.HeartbeatAt.Equal(observedHeartbeat) {
		return
	}
	p.State = state
	r.processes[id] = p
}

func (r *Registry) Processes() []Process {
	r.mu.RLock()
	defer r.mu.RUnlock()
	out := make([]Process, 0, len(r.processes))
	for _, p := range r.processes {
		out = append(out, p)
	}
	return out
}
