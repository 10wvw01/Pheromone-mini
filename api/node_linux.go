//go:build linux

package api

import (
	"errors"

	"triggerEngine/internal/engine"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/local"
	"triggerEngine/internal/nodeconfig"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/timing"
	"triggerEngine/internal/wiring"
)

// NodePool is the temporary adapter contract for each independent Pool.
type NodePool = local.Pool
type NodeExecute = local.Execute

// DataRefEncoder is implemented by Data SDK, not the scheduler.
type DataRefEncoder = engine.DataRefEncoder

// NodeLocal is the process-scoped Local Scheduler lifecycle handle.
type NodeLocal struct {
	runtime *engine.Runtime
	service *local.Service
}

// ConfigureNodeLocal must be called before the first TriggerInit. It attaches
// to the independently started Queue Process and installs node-mode dispatch.
// DataRef is supplied by Data SDK; the executor receives it unmodified.
func ConfigureNodeLocal(configPath, processID string, pools [4]NodePool, encodeRef DataRefEncoder, execute NodeExecute) (*NodeLocal, error) {
	if encodeRef == nil {
		return nil, errors.New("Data SDK reference adapter required")
	}
	cfg, err := nodeconfig.Load(configPath)
	if err != nil {
		return nil, err
	}
	probe := resource.NewSystem(timing.System{})
	svc, err := local.New(cfg, processID, pools, probe, execute)
	if err != nil {
		return nil, err
	}
	r := engine.New(engine.Dependencies{Probe: probe, NodeDispatch: svc.Submit, EncodeRef: encodeRef})
	if err := wiring.Install(r); err != nil {
		r.Close()
		svc.Close()
		return nil, err
	}
	return &NodeLocal{runtime: r, service: svc}, nil
}

// Start seals the registered Apps before announcing process readiness.
func (l *NodeLocal) Start() error {
	if err := l.runtime.Seal(); err != nil {
		return err
	}
	return l.service.Start(l.runtime.LookupTask)
}

func (l *NodeLocal) InstanceID() string { return l.service.InstanceID() }

// Close stops node-mode scheduling. Pool lifetimes belong to the caller;
// accepted jobs must be drained, and executors must honor cancellation.
func (l *NodeLocal) Close() {
	l.service.Close()
	l.runtime.Close()
}

// TaskStatus exposes the retained authoritative task state.
type TaskStatus = journal.Record

func (l *NodeLocal) TaskStatus(taskID string) (TaskStatus, error) {
	return l.service.TaskStatus(taskID)
}

// TasksBySession retrieves task IDs and asynchronous outcomes for a session.
// Records are available until the configured terminal retention expires.
func (l *NodeLocal) TasksBySession(sessionID string) ([]TaskStatus, error) {
	return l.service.TasksBySession(sessionID)
}
