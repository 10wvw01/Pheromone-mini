//go:build linux

package main

import (
	"bufio"
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"os"
	"sync"
	"time"

	"triggerEngine/api"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/resource"
	"triggerEngine/testsupport/mockdatasdk"
)

const chainPlaceholder = "chain-test-placeholder"

// chainPool is the fixture's bounded waiting queue. The single worker removes
// an item before executing it. The lock makes the lengths in the enqueue trace
// describe the same queue operation that made the capacity decision.
type chainPool struct {
	mu    sync.Mutex
	tasks []contract.TaskInvocation
	wake  chan struct{}
	log   *slog.Logger
}

func (p *chainPool) TryEnqueue(task contract.TaskInvocation) contract.EnqueueResult {
	p.mu.Lock()
	defer p.mu.Unlock()
	length, capacity := len(p.tasks), cap(p.tasks)
	result, label := contract.EnqueueNoCapacity, "NoCapacity"
	if length < capacity {
		p.tasks = append(p.tasks, task)
		result, label = contract.EnqueueAccepted, "Accepted"
		select {
		case p.wake <- struct{}{}:
		default:
		}
	}
	ipc.Trace(p.log, "Chain Pool.TryEnqueue", "task_id", task.TaskID, "func_name", task.FuncName,
		"session_id", task.SessionID, "data_addr", task.DataAddr, "queue_length", length, "queue_capacity", capacity,
		"available_slots", capacity-length, "queue_length_after", len(p.tasks), "result", label)
	return result
}

func (p *chainPool) next(ctx context.Context) (contract.TaskInvocation, bool) {
	for ctx.Err() == nil {
		p.mu.Lock()
		if len(p.tasks) != 0 {
			task := p.tasks[0]
			copy(p.tasks, p.tasks[1:])
			p.tasks[len(p.tasks)-1] = contract.TaskInvocation{}
			p.tasks = p.tasks[:len(p.tasks)-1]
			p.mu.Unlock()
			return task, true
		}
		p.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-p.wake:
		}
	}
	return contract.TaskInvocation{}, false
}

type chainFixture struct {
	store   *mockdatasdk.Store
	log     *slog.Logger
	probe   *resource.Linux
	pool    *chainPool
	release map[string]chan struct{}
	load    chan bool
}

func newChainFixture(store *mockdatasdk.Store, log *slog.Logger, probe *resource.Linux, capacity int) *chainFixture {
	return &chainFixture{
		store: store, log: log, probe: probe,
		pool: &chainPool{tasks: make([]contract.TaskInvocation, 0, capacity), wake: make(chan struct{}, 1), log: log},
		release: map[string]chan struct{}{
			"a-output": make(chan struct{}), "b-output": make(chan struct{}), "b-worker": make(chan struct{}),
		},
		load: make(chan bool),
	}
}

func (f *chainFixture) run(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	updates, err := f.probe.SubscribeSnapshotUpdates(ctx)
	if err != nil {
		return err
	}
	ipc.Trace(f.log, "Chain pool ready", "queue_capacity", cap(f.pool.tasks), "queue_length", 0, "workers", 1)
	var workers sync.WaitGroup
	workers.Add(3)
	go func() {
		defer workers.Done()
		for update := range updates {
			s := update.Snapshot
			ipc.Trace(f.log, "Chain cached snapshot", "sequence", update.Sequence,
				"sampled_at_monotonic_raw_ns", update.SampledAtMonotonicRawNS, "cpu_limit", s.CPULimit,
				"cpu_used", s.CPUUsed, "cpu_available", s.CPUAvailable, "memory_available", s.MemoryAvailable,
				"cpu_domains", s.CPUResourceDomainIDs, "cgroup", s.CgroupPath)
		}
	}()
	go func() {
		defer workers.Done()
		f.cpuLoad(ctx)
	}()
	go func() {
		defer workers.Done()
		for {
			task, ok := f.pool.next(ctx)
			if !ok {
				return
			}
			if err := f.execute(ctx, task); err != nil {
				f.log.Error("Chain Worker failed", "task_id", task.TaskID, "error", err)
				cancel()
				return
			}
		}
	}()
	go f.control(ctx, cancel)
	<-ctx.Done()
	workers.Wait()
	return nil
}

func (f *chainFixture) control(ctx context.Context, cancel context.CancelFunc) {
	lines := bufio.NewScanner(os.Stdin)
	released := make(map[string]bool, len(f.release))
	submitted := false
	for lines.Scan() {
		var cmd struct {
			Action string `json:"action"`
			Gate   string `json:"gate"`
			submission
		}
		err := json.Unmarshal(lines.Bytes(), &cmd)
		if err == nil {
			switch cmd.Action {
			case "submit":
				if submitted || cmd.App != "chain" || cmd.Bucket != "input" || cmd.Key != "ready" || len(cmd.Values) != 1 {
					err = fmt.Errorf("invalid or repeated initial event")
					break
				}
				submitted = true
				err = f.publish(cmd.submission, contract.TaskInvocation{})
			case "release":
				gate := f.release[cmd.Gate]
				if gate == nil || released[cmd.Gate] {
					err = fmt.Errorf("invalid or repeated gate %q", cmd.Gate)
					break
				}
				released[cmd.Gate] = true
				close(gate)
			case "start-load", "stop-load":
				select {
				case f.load <- cmd.Action == "start-load":
				case <-ctx.Done():
					return
				}
			case "placeholder":
				result := f.pool.TryEnqueue(contract.TaskInvocation{TaskID: chainPlaceholder})
				if result != contract.EnqueueAccepted {
					err = fmt.Errorf("placeholder rejected by pool: %v", result)
				}
			case "inspect-pool":
				f.pool.mu.Lock()
				length, capacity := len(f.pool.tasks), cap(f.pool.tasks)
				ipc.Trace(f.log, "Chain Pool inspected", "queue_capacity", capacity, "queue_length", length,
					"available_slots", capacity-length)
				f.pool.mu.Unlock()
			default:
				err = fmt.Errorf("unknown chain control action %q", cmd.Action)
			}
		}
		if err != nil {
			f.log.Error("Chain control failed", "error", err)
			cancel()
			return
		}
	}
	if err := lines.Err(); err != nil {
		f.log.Error("Chain control failed", "error", err)
	}
	cancel()
}

func (f *chainFixture) barrier(ctx context.Context, name string, log *slog.Logger) error {
	ipc.Trace(log, "Chain barrier reached", "gate", name)
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("timed out at chain gate %q", name)
	case <-f.release[name]:
		ipc.Trace(log, "Chain barrier released", "gate", name)
		return nil
	}
}

func (f *chainFixture) execute(ctx context.Context, task contract.TaskInvocation) error {
	if task.TaskID == chainPlaceholder {
		ipc.Trace(f.log, "Chain placeholder drained", "task_id", task.TaskID)
		return nil
	}
	log := f.log.With("task_id", task.TaskID, "func_name", task.FuncName, "session_id", task.SessionID, "data_addr", task.DataAddr)
	ipc.Trace(log, "Chain Worker started")
	values, err := f.store.Read(task.DataAddr)
	if err != nil {
		return err
	}
	if len(values) != 1 {
		return fmt.Errorf("expected one chain value, got %d", len(values))
	}
	var result int64
	var bucket, gate string
	switch task.FuncName {
	case "A":
		result, bucket, gate = values[0]+1, "a_result", "a-output"
	case "B":
		result, bucket, gate = values[0]+2, "b_result", "b-output"
	case "C":
		result, bucket = values[0]+3, "c_result"
	case "D":
		result, bucket = values[0]+4, "d_result"
	default:
		return fmt.Errorf("unknown chain function %q", task.FuncName)
	}
	ipc.Trace(log, "Chain Worker calculated", "input", values[0], "output", result)
	if gate != "" {
		if err := f.barrier(ctx, gate, log); err != nil {
			return err
		}
	}
	if err := f.publish(submission{App: task.AppName, Bucket: bucket, Key: "ready",
		SessionID: task.SessionID, Values: []int64{result}}, task); err != nil {
		return err
	}
	if task.FuncName == "B" {
		if err := f.barrier(ctx, "b-worker", log); err != nil {
			return err
		}
	}
	ipc.Trace(log, "Chain Worker finished", "input", values[0], "output", result)
	return nil
}

func (f *chainFixture) publish(input submission, task contract.TaskInvocation) error {
	token, err := f.store.Commit(input.Values)
	if err != nil {
		return err
	}
	log := f.log.With("session_id", input.SessionID, "producer_task_id", task.TaskID, "producer_func", task.FuncName,
		"bucket", input.Bucket, "key", input.Key, "data_addr", token)
	ipc.Trace(log, "Chain data committed", "values", input.Values)
	ipc.Trace(log, "Chain EventTriggerNotify entered")
	err = api.EventTriggerNotify(api.DataReadyEvent{AppName: input.App, Bucket: input.Bucket, Key: input.Key,
		SessionID: input.SessionID, DataAddr: token}, api.FunctionIdentity{AppName: task.AppName, SOName: task.SOName, FuncName: task.FuncName})
	if err == nil {
		ipc.Trace(log, "Chain EventTriggerNotify returned")
	}
	return err
}

func (f *chainFixture) cpuLoad(ctx context.Context) {
	var ticker *time.Ticker
	var tick <-chan time.Time
	defer func() {
		if ticker != nil {
			ticker.Stop()
			ipc.Trace(f.log, "Chain CPU load stopped")
		}
	}()
	for {
		select {
		case <-ctx.Done():
			return
		case start := <-f.load:
			if start && ticker == nil {
				ticker = time.NewTicker(10 * time.Millisecond)
				tick = ticker.C
				ipc.Trace(f.log, "Chain CPU load started")
			}
			if !start && ticker != nil {
				ticker.Stop()
				ticker, tick = nil, nil
				ipc.Trace(f.log, "Chain CPU load stopped")
			}
		case <-tick:
			// A real CPU burst in the business process cgroup. The controller
			// gates on measured Probe and kernel counters.
			until := time.Now().Add(3 * time.Millisecond)
			for time.Now().Before(until) {
			}
		}
	}
}
