//go:build linux

// Package local implements the node-mode dispatch adapter for the existing
// Event Trigger runtime. The legacy single-process router is unchanged.
package local

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/node"
	"triggerEngine/internal/nodeconfig"
	"triggerEngine/internal/processlease"
	"triggerEngine/internal/queue"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/shmqueue"
)

type Execute func(context.Context, contract.TaskEnvelope) error
type Lookup func(contract.TaskEnvelope) (contract.FunctionInfo, config.Domain, error)

type Service struct {
	cfg      nodeconfig.Config
	id       string
	instance string
	probe    resource.Probe
	router   poolRouter
	execute  Execute
	lookup   Lookup
	journal  *journal.Journal
	input    *shmqueue.Queue
	output   *shmqueue.Queue
	lock     *os.File
	owner    *os.File

	ctx    context.Context
	cancel context.CancelFunc
	mu     sync.Mutex
	ready  bool
	closed bool
	active sync.WaitGroup
	loops  sync.WaitGroup
	jobs   sync.WaitGroup
	seq    atomic.Uint64
}

func randomID() (string, error) {
	var b [16]byte
	_, err := rand.Read(b[:])
	return hex.EncodeToString(b[:]), err
}

// New attaches resources but does not advertise readiness. Start is called
// after all App configurations are registered. A stable process ID has exactly
// one cooperating local consumer, enforced with an OS-released flock.
func New(c nodeconfig.Config, id string, pools [4]Pool, probe resource.Probe, execute Execute) (*Service, error) {
	if err := c.Validate(); err != nil {
		return nil, err
	}
	found := false
	for _, p := range c.Processes {
		found = found || p == id
	}
	if !found || probe == nil || execute == nil {
		return nil, errors.New("configured process ID, probe and executor required")
	}
	for _, p := range pools {
		if p == nil {
			return nil, errors.New("four independent pools required")
		}
	}
	instance, err := randomID()
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Service{cfg: c, id: id, instance: instance, probe: probe, router: poolRouter{pools: pools}, execute: execute, ctx: ctx, cancel: cancel}
	if err := s.attach(); err != nil {
		s.Close()
		return nil, err
	}
	return s, nil
}

func (s *Service) attach() error {
	var err error
	s.lock, err = os.OpenFile(s.cfg.NodeSocket()+"."+s.id+".consumer.lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	if err := syscall.Flock(int(s.lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("local consumer already running: %w", err)
	}
	s.owner, err = processlease.Hold(s.cfg, s.instance)
	if err != nil {
		return err
	}
	s.journal, err = journal.Open(s.cfg.JournalName())
	if err != nil {
		return err
	}
	s.input, err = shmqueue.OpenQueue(s.cfg.InputName())
	if err != nil {
		return err
	}
	s.output, err = shmqueue.OpenQueue(s.cfg.OutputName(s.id))
	return err
}

func (s *Service) InstanceID() string { return s.instance }

func (s *Service) call(req node.Request) (node.Response, error) {
	req.ID, req.Instance = s.id, s.instance
	return node.Call(s.ctx, s.cfg.NodeSocket(), req)
}

func (s *Service) Start(lookup Lookup) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed || s.ready || lookup == nil {
		return errors.New("local scheduler cannot start")
	}
	if _, err := s.call(node.Request{Op: "register"}); err != nil {
		return err
	}
	s.lookup = lookup
	s.ready = true
	s.loops.Add(3)
	go func() { defer s.loops.Done(); s.heartbeat() }()
	go func() { defer s.loops.Done(); s.sampleLoop() }()
	go func() { defer s.loops.Done(); s.watchOutput() }()
	return nil
}

func (s *Service) heartbeat() {
	ticker := time.NewTicker(time.Duration(s.cfg.HeartbeatMS) * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
			if _, err := s.call(node.Request{Op: "heartbeat"}); err != nil {
				if _, regErr := s.call(node.Request{Op: "register"}); regErr != nil && s.ctx.Err() == nil {
					slog.Warn("LOCAL_HEARTBEAT_FAILED", "process", s.id, "error", regErr)
				}
			}
		}
	}
}

func short(s string) string {
	if len(s) > 240 {
		return s[:240]
	}
	return s
}

func (s *Service) sampleLoop() {
	ticker := time.NewTicker(s.cfg.SampleInterval())
	defer ticker.Stop()
	for s.ctx.Err() == nil {
		// Empty optional resource request: no GPU/Disk/Network sampling.
		snap, probeErr := s.probe.Read(s.ctx, config.Domain{}, contract.FunctionInfo{})
		idle, poolErr := s.router.idle()
		load := node.Load{Sequence: s.seq.Add(1), SampleTime: snap.SampleTime,
			CPULimit: snap.CPULimit, CPUUsed: snap.CPUUsed, CPUAvailable: snap.CPUAvailable,
			MemoryLimit: snap.MemoryLimit, MemoryUsed: snap.MemoryUsed, MemoryAvailable: snap.MemoryAvailable, PoolIdle: idle}
		if err := errors.Join(probeErr, poolErr); err != nil {
			load = node.Load{Sequence: load.Sequence, SampleTime: time.Now(), InvalidReason: short(err.Error())}
		}
		if load.SampleTime.IsZero() {
			load.SampleTime = time.Now()
		}
		if _, err := s.call(node.Request{Op: "load", Load: load}); err != nil && s.ctx.Err() == nil {
			slog.Warn("LOCAL_LOAD_REPORT_FAILED", "process", s.id, "error", err)
		}
		select {
		case <-s.ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

func taskError(id, stage string, cause error) error {
	queueID := ""
	if stage == "INPUT_WRITE_FAILED" || stage == "INPUT_STATE" {
		queueID = "input"
	}
	return &contract.DispatchError{TaskID: id, Stage: stage, QueueID: queueID, Cause: cause}
}

func (s *Service) check(task contract.TaskEnvelope, fn contract.FunctionInfo, domain config.Domain, delivery uint32) (bool, error) {
	snap, err := s.probe.Read(s.ctx, domain, fn)
	var dimension string
	if err == nil {
		dimension, err = resource.Evaluate(fn.Resource, snap)
	}
	check := journal.ResourceCheck{At: time.Now(), CPUAvailable: snap.CPUAvailable, MemoryAvailable: snap.MemoryAvailable,
		DiskAvailable: snap.DiskAvailable, NetworkAvailable: snap.NetworkAvailable, Dimension: dimension}
	for _, gpu := range snap.Devices {
		if gpu.Visible {
			check.VisibleGPU++
			check.MaxGPUFreeBytes = max(check.MaxGPUFreeBytes, gpu.FreeBytes)
		}
	}
	if err != nil {
		check.Error = short(err.Error())
		// Invalid samples must remain serializable and explicitly invalid.
		check.CPUAvailable, check.NetworkAvailable = 0, 0
	}
	if _, reportErr := s.call(node.Request{Op: "task_resource", TaskID: task.TaskID, DeliveryAttempt: delivery, Check: &check}); reportErr != nil {
		// Telemetry is diagnostic, not a substitute for the local decision.
		// Preserve locally in SHM if the control message is unavailable.
		if storeErr := s.journal.RecordCheck(task.TaskID, s.id, s.instance, delivery, check); storeErr != nil {
			slog.Warn("TASK_CHECK_REPORT_FAILED", "task_id", task.TaskID, "ipc_error", reportErr, "journal_error", storeErr)
		}
	}
	if err != nil {
		return false, fmt.Errorf("resource probe: %w", err)
	}
	return dimension == "", nil
}

func (s *Service) Submit(task contract.TaskInvocation, dataRef string, fn contract.FunctionInfo, domain config.Domain) error {
	s.mu.Lock()
	if !s.ready || s.closed {
		s.mu.Unlock()
		return errors.New("node-mode local scheduler is not started")
	}
	s.active.Add(1)
	s.mu.Unlock()
	defer s.active.Done()
	id, err := randomID()
	if err != nil {
		return err
	}
	x := contract.TaskEnvelope{Version: contract.TaskEnvelopeVersion, TaskID: id, SourceProcessInstanceID: s.instance,
		AppName: task.AppName, FuncName: task.FuncName, SOName: task.SOName, SessionID: task.SessionID,
		DataRef: dataRef, Resource: fn.Resource, Deadline: time.Now().Add(s.cfg.MaxWait())}
	fail := func(stage string, err error) error { return taskError(id, stage, err) }
	if _, _, err := s.journal.Create(x); err != nil {
		return fail("JOURNAL_CREATE", err)
	}
	if dataRef == "" {
		return s.failCreated(id, "DATA_REF", errors.New("SDK reference required"))
	}
	if payload, e := json.Marshal(x); e != nil || len(payload) > 2048 {
		return s.failCreated(id, "TASK_ENVELOPE", errors.New("task envelope exceeds recoverable input limit"))
	}
	ok, probeErr := s.check(x, fn, domain, 0)
	if ok {
		gate, err := s.enqueue(x, 0)
		if err == nil {
			rec, err := s.journal.Get(id)
			if err == nil {
				_, err = s.journal.CompareAndSwap(rec, journal.LocalAccepted, func(r *journal.Record) {
					r.TargetProcessID, r.TargetProcessInstanceID = s.id, s.instance
				})
			}
			gate <- err == nil
			if err == nil {
				slog.Info("LOCAL_TASK_ACCEPTED", "task_id", id, "process", s.id)
			}
			if err != nil {
				return s.failCreated(id, "LOCAL_ADMISSION", err)
			}
			return nil
		}
		if !errors.Is(err, ErrNoCapacity) && !errors.Is(err, ErrPoolQuery) {
			return s.failCreated(id, "POOL_ERROR", err)
		}
		slog.Info("LOCAL_FALLBACK", "task_id", id, "reason", err)
	} else if probeErr != nil {
		slog.Warn("LOCAL_RESOURCE_UNKNOWN", "task_id", id, "error", probeErr)
	}
	return s.submitInput(x)
}

func (s *Service) failCreated(id, stage string, cause error) error {
	r, err := s.journal.Get(id)
	if err == nil && r.State == journal.Created {
		_, err = s.journal.CompareAndSwap(r, journal.Failed, func(r *journal.Record) {
			r.LastError = stage + ": " + short(cause.Error())
		})
	}
	return taskError(id, stage, errors.Join(cause, err))
}

func (s *Service) submitInput(x contract.TaskEnvelope) error {
	payload, err := json.Marshal(x)
	_, maxBytes := s.input.Layout()
	if err != nil || len(payload) > min(2048, int(maxBytes)) {
		return s.failCreated(x.TaskID, "INPUT_WRITE_FAILED", errors.New("TaskEnvelope too large or invalid"))
	}
	for i := 0; i < s.cfg.InputWriteLimit(); i++ {
		if err = s.ctx.Err(); err != nil {
			break
		}
		r, getErr := s.journal.Get(x.TaskID)
		if getErr != nil {
			return s.failCreated(x.TaskID, "INPUT_WRITE_FAILED", getErr)
		}
		if r.State != journal.Created {
			return taskError(x.TaskID, "INPUT_STATE", journal.ErrStateConflict)
		}
		r, err = s.journal.CompareAndSwap(r, journal.Created, func(r *journal.Record) { r.InputWriteAttempts++ })
		if err != nil {
			return s.failCreated(x.TaskID, "INPUT_WRITE_FAILED", err)
		}
		remaining := time.Until(x.Deadline)
		if remaining <= 0 {
			err = context.DeadlineExceeded
			break
		}
		err = s.input.Write(payload, min(remaining, s.cfg.InputWriteTimeout()))
		if err != nil {
			continue
		}
		// SHM commit is the synchronous success boundary, even if the Node
		// consumed it first or notification is temporarily unavailable.
		if _, e := s.journal.CompareAndSwap(r, journal.InputQueued, nil); e != nil && !errors.Is(e, journal.ErrStateConflict) {
			slog.Warn("INPUT_STATE_UPDATE_FAILED", "task_id", x.TaskID, "error", e)
		}
		slog.Info("TASK_INPUT_WRITTEN", "task_id", x.TaskID, "process", s.id, "envelope_bytes", len(payload))
		if _, e := queue.Notify(s.cfg.QueueSocket(), "input"); e != nil {
			slog.Warn("INPUT_NOTIFY_FAILED", "task_id", x.TaskID, "error", e)
		}
		return nil
	}
	if err == nil {
		err = errors.New("input write attempts exhausted")
	}
	return s.failCreated(x.TaskID, "INPUT_WRITE_FAILED", err)
}

// Close stops new admissions, cancels callbacks, joins loops and accepted
// jobs, then releases SHM handles. The adapter must drain accepted jobs.
func (s *Service) Close() {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return
	}
	s.closed = true
	s.cancel()
	s.mu.Unlock()
	s.active.Wait()
	s.loops.Wait()
	s.jobs.Wait()
	if s.output != nil {
		_ = s.output.Close()
	}
	if s.input != nil {
		_ = s.input.Close()
	}
	if s.journal != nil {
		_ = s.journal.Close()
	}
	if s.owner != nil {
		_ = s.owner.Close()
	}
	if s.lock != nil {
		_ = s.lock.Close()
	}
}

// TaskStatus and TasksBySession read the shared authority. Terminal results
// remain available only for the configured retention window.
func (s *Service) TaskStatus(id string) (journal.Record, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return journal.Record{}, errors.New("local scheduler closed")
	}
	s.active.Add(1)
	s.mu.Unlock()
	defer s.active.Done()
	return s.journal.Get(id)
}

func (s *Service) TasksBySession(session string) ([]journal.Record, error) {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil, errors.New("local scheduler closed")
	}
	s.active.Add(1)
	s.mu.Unlock()
	defer s.active.Done()
	rows, err := s.journal.List()
	if err != nil {
		return nil, err
	}
	out := rows[:0]
	for _, r := range rows {
		if r.Task.SessionID == session {
			out = append(out, r)
		}
	}
	return out, nil
}
