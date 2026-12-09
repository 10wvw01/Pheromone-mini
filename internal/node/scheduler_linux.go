package node

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math"
	"os"
	"sync"
	"syscall"
	"time"

	"triggerEngine/internal/config"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/process"
	"triggerEngine/internal/queue"
)

type registration struct {
	output     queue.QueueDescriptor
	state      string
	report     LoadReport
	peer       *nodePeer
	drainUntil time.Time
	exited     bool
	registered bool
}

type scheduler struct {
	cfg        config.NodeSchedulerConfig
	cgroup     *cgroupManager
	bootID     string
	digest     string
	apps       map[string]*config.App
	queue      *queue.Client
	queueMu    sync.Mutex
	mu         sync.Mutex
	processes  map[string]*registration
	input      queue.QueueDescriptor
	queueReady bool
	wake       chan struct{}
}

func Run(ctx context.Context, manifest string) error {
	cfg, err := config.LoadNodeSchedulerConfig(manifest)
	if err != nil {
		return err
	}
	if cfg.ProcessMonitorIntervalMS > uint64(math.MaxInt64/time.Millisecond) ||
		cfg.SourceSettleTimeoutMS > uint64(math.MaxInt64/time.Millisecond) {
		return fmt.Errorf("Node monitor and source settlement intervals exceed time.Duration")
	}
	lock, err := os.OpenFile(cfg.NodeLockPath, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("acquire Node instance lock: %w", err)
	}
	cgroup, err := openCgroupManager(cfg.Cgroup)
	if err != nil {
		return err
	}
	configs := make([]*config.App, 0, len(cfg.AppConfigPaths))
	apps := make(map[string]*config.App, len(cfg.AppConfigPaths))
	for _, path := range cfg.AppConfigPaths {
		data, err := os.ReadFile(path)
		if err != nil {
			return err
		}
		app, err := config.Parse(data)
		if err != nil {
			return fmt.Errorf("load app config %q: %w", path, err)
		}
		configs = append(configs, app)
		apps[app.Name] = app
	}
	digest, err := config.DigestApps(configs)
	if err != nil {
		return err
	}
	bootID, err := process.BootID()
	if err != nil {
		return err
	}
	q, err := queue.NewClient(cfg.QueueSocketPath, ipc.DefaultMaxFrameBytes)
	if err != nil {
		return err
	}
	defer q.Close()
	s := &scheduler{
		cfg: cfg, cgroup: cgroup, bootID: bootID, digest: digest, apps: apps, queue: q,
		processes: make(map[string]*registration), wake: make(chan struct{}, 1),
	}
	queueCtx, cancelConnect := context.WithTimeout(ctx, 2*time.Second)
	attached, err := s.attachQueue(queueCtx)
	cancelConnect()
	if err != nil {
		return fmt.Errorf("initialize Node Queue Watcher: %w", err)
	}
	dirMode, socketMode, err := cfg.SocketModes()
	if err != nil {
		return err
	}
	listener, err := ipc.ListenUnixGroup(cfg.NodeSocketPath, dirMode, socketMode, cfg.SocketGroup)
	if err != nil {
		return err
	}
	defer listener.Close()
	serveCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	var workers sync.WaitGroup
	workers.Add(2)
	go func() {
		defer workers.Done()
		s.watchQueue(serveCtx, attached)
	}()
	go func() {
		defer workers.Done()
		s.monitor(serveCtx)
	}()
	err = s.serve(serveCtx, listener)
	cancel()
	workers.Wait()
	return err
}

func (s *scheduler) signal() {
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

func (s *scheduler) badQueueConnection(err error) {
	if queue.IsCode(err, queue.CodeQueueProcessUnavailable) {
		s.mu.Lock()
		s.queueReady = false
		s.mu.Unlock()
		s.signal()
	}
}

func (s *scheduler) monitor(ctx context.Context) {
	ticker := time.NewTicker(time.Duration(s.cfg.ProcessMonitorIntervalMS) * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
		now, err := ipc.MonotonicRawNowNS()
		if err != nil {
			continue
		}
		s.mu.Lock()
		var retire []string
		for id, entry := range s.processes {
			alive, identityErr := process.Check(entry.output.PID, entry.output.StartTicks)
			if identityErr != nil && (entry.state == StateReady || entry.state == StateNotReady) {
				s.setState(id, entry, StateNotReady, "PROCESS_IDENTITY_UNAVAILABLE")
				continue
			}
			if entry.state == StateDead && !alive && identityErr == nil {
				if err := s.cgroup.release(id); err != nil {
					slog.Debug("remove exited process cgroup", "process_id", id, "error", err)
				} else {
					delete(s.processes, id)
				}
				continue
			}
			if entry.state != StateDead && entry.state != StateDraining && !alive && identityErr == nil {
				entry.exited = true
				entry.drainUntil = time.Now()
				s.setState(id, entry, StateDraining, ReasonTargetExited)
			}
			switch entry.state {
			case StateDraining:
				if entry.output.QueueState == queue.QueueStateRetired && (entry.exited || time.Now().After(entry.drainUntil)) {
					s.setState(id, entry, StateDead, ReasonTargetExited)
				} else if entry.output.QueueState != queue.QueueStateRetired && s.queueReady {
					retire = append(retire, id)
				}
			case StateNotReady, StateReady:
				s.updateEligibility(id, entry, now)
			}
		}
		s.mu.Unlock()
		for _, id := range retire {
			operation, cancel := context.WithTimeout(ctx, time.Second)
			_, err := s.retire(operation, id)
			cancel()
			s.badQueueConnection(err)
		}
		s.signal()
	}
}

func (s *scheduler) setState(id string, entry *registration, state, reason string) {
	if entry.state == state {
		return
	}
	entry.state = state
	if entry.peer != nil {
		entry.peer.publish(ProcessStateEvent{ProcessID: id, ProcessState: state, Reason: reason})
	}
}

func (s *scheduler) updateEligibility(id string, entry *registration, now uint64) {
	if entry.state == StateDraining || entry.state == StateDead {
		return
	}
	switch {
	case !entry.registered || !s.queueReady || entry.output.QueueState != queue.QueueStateActive ||
		entry.output.SubscriptionState != queue.SubscriptionStateSubscribed:
		s.setState(id, entry, StateNotReady, "OUTPUT_UNAVAILABLE")
	case !freshReport(entry.report, now):
		s.setState(id, entry, StateNotReady, "STALE")
	default:
		s.setState(id, entry, StateReady, "")
	}
}

func freshReport(report LoadReport, now uint64) bool {
	at := report.SampledAtMonotonicRawNS
	return at > 0 && at <= now && now-at <= uint64(200*time.Millisecond)
}

func (s *scheduler) retire(ctx context.Context, id string) (UnregisterResponse, error) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	s.mu.Lock()
	entry := s.processes[id]
	if entry == nil {
		s.mu.Unlock()
		return UnregisterResponse{}, errors.New("process is not registered")
	}
	output := entry.output
	s.mu.Unlock()
	if output.QueueState != queue.QueueStateRetired {
		req := queue.RetireTaskOutputRequest{
			ProcessID: id, QueueID: output.QueueID, QueueGeneration: output.QueueGeneration, ReasonCode: ReasonTargetExited,
		}
		if err := s.queue.Call(ctx, "RETIRE_TASK_OUTPUT", req, &output); err != nil {
			return UnregisterResponse{}, err
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	entry.output = output
	if entry.exited || time.Now().After(entry.drainUntil) {
		s.setState(id, entry, StateDead, ReasonTargetExited)
	}
	return UnregisterResponse{ProcessID: id, ProcessState: entry.state, QueueState: output.QueueState}, nil
}
