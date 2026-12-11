//go:build linux

package main

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/metrics"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"triggerEngine/internal/perftrace"

	"triggerEngine/api"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/resource"
	"triggerEngine/shm"
)

const chainPlaceholder = "chain-test-placeholder"

const chainSumLimit int64 = 20000

var chainDataConfig = shm.PoolConfig{SlotSize: 64, SlotCount: 32, BucketCount: 8, RingCap: 16}

// chainSum performs the actual loop for each task, rather than using a
// precomputed arithmetic-series constant. Keep the loop inside T23–T24.
//
//go:noinline
func chainSum(limit int64) int64 {
	var sum int64
	for i := int64(1); i <= limit; i++ {
		sum += i
	}
	return sum
}

// chainPool is the fixture's bounded waiting queue. The single worker removes
// an item before executing it. The lock makes the lengths in the enqueue trace
// describe the same queue operation that made the capacity decision.
type chainPool struct {
	mu        sync.Mutex
	tasks     []contract.TaskInvocation
	wake      chan perftrace.Record
	busy      bool
	enqueueID uint64
	log       *slog.Logger
}

func (p *chainPool) TryEnqueue(task contract.TaskInvocation) contract.EnqueueResult {
	started := perftrace.Now()
	record := perftrace.Task(task)
	defer func() { perftrace.Mark("task_queue.enqueue_return", record) }()
	lockRequested := perftrace.Now()
	p.mu.Lock()
	defer p.mu.Unlock()
	lockAcquired := perftrace.Now()
	p.enqueueID++
	record.EnqueueID, record.Operation = p.enqueueID, "task_pool"
	length, capacity := len(p.tasks), cap(p.tasks)
	result, label := contract.EnqueueNoCapacity, "NoCapacity"
	record.QueueDepth = perftrace.QueueDepth{Capacity: capacity, Before: length, After: length}
	record.Result, record.WakeState = label, "not_enqueued"
	var appended, signaled uint64
	if length < capacity {
		p.tasks = append(p.tasks, task)
		appended = perftrace.Now()
		result, label = contract.EnqueueAccepted, "Accepted"
		record.Result = label
		record.QueueDepth.After++
		record.WakeID, record.WakeState = record.EnqueueID, "sent"
		// Timestamp the send boundary before publication. A waiting receiver
		// can observe the token before this goroutine resumes after the send.
		send := perftrace.Now()
		select {
		case p.wake <- record:
			signaled = send
		default:
			record.WakeID, record.WakeState = 0, "coalesced"
		}
	}
	perftrace.Save(started, "task_queue.enqueue_start", record)
	perftrace.Save(lockRequested, "D03.lock_request", record)
	perftrace.Save(lockAcquired, "D03.lock_acquired", record)
	perftrace.Save(appended, "T21", record)
	perftrace.Save(signaled, "D03.signaled", record)
	if ipc.HotPathDebug() {
		ipc.Trace(p.log, "Chain Pool.TryEnqueue", "task_id", task.TaskID, "func_name", task.FuncName,
			"session_id", task.SessionID, "data_addr", task.DataAddr, "queue_length", length, "queue_capacity", capacity,
			"available_slots", capacity-length, "queue_length_after", len(p.tasks), "result", label)
	}
	return result
}

func (p *chainPool) next(ctx context.Context) (contract.TaskInvocation, bool) {
	var wake perftrace.Record
	for ctx.Err() == nil {
		p.mu.Lock()
		if len(p.tasks) != 0 {
			task := p.tasks[0]
			copy(p.tasks, p.tasks[1:])
			p.tasks[len(p.tasks)-1] = contract.TaskInvocation{}
			p.tasks = p.tasks[:len(p.tasks)-1]
			taken := perftrace.Now()
			p.busy = true
			record := perftrace.Task(task)
			record.Operation = "task_pool"
			switch {
			case wake.WakeID == 0:
				record.WakeState = "poll"
			case wake.TaskID == task.TaskID && wake.Session == task.SessionID:
				record.WakeID, record.WakeState = wake.WakeID, "matched"
			default:
				record.WakeState = "different_signal"
			}
			perftrace.Save(taken, "T22", record)
			p.mu.Unlock()
			return task, true
		}
		p.mu.Unlock()
		select {
		case <-ctx.Done():
		case wake = <-p.wake:
			perftrace.Mark("worker.wake_observed", wake)
		}
	}
	return contract.TaskInvocation{}, false
}

type chainFixture struct {
	dataPool *shm.ShmPool
	sdk      *shm.DataSdk
	sequence atomic.Uint64
	log      *slog.Logger
	probe    *resource.Linux
	pool     *chainPool
	active   atomic.Pointer[chainSession]
	pending  func() int
	load     chan bool
}

type chainSession struct {
	id          string
	release     map[string]chan struct{}
	released    map[string]bool
	submitted   bool
	placeholder bool
	loadRunning bool
	initialAddr string
	executions  []chainExecution
	reported    bool
}

type chainExecution struct {
	TaskID     string `json:"task_id"`
	Func       string `json:"func_name"`
	Data       string `json:"data_addr"`
	OutputData string `json:"output_data_addr"`
	Input      int64  `json:"input"`
	Output     int64  `json:"output"`
}

func newChainSession(id string) *chainSession {
	session := &chainSession{id: id, released: make(map[string]bool), release: map[string]chan struct{}{
		"a-output": make(chan struct{}), "b-output": make(chan struct{}), "b-worker": make(chan struct{}),
	}}
	if !ipc.HotPathDebug() {
		session.executions = make([]chainExecution, 0, 4)
	}
	return session
}

func newChainFixture(dataPool *shm.ShmPool, log *slog.Logger, probe *resource.Linux, capacity int) *chainFixture {
	fixture := &chainFixture{
		dataPool: dataPool, sdk: shm.NewDataSdk(dataPool), log: log, probe: probe,
		pool: &chainPool{tasks: make([]contract.TaskInvocation, 0, capacity), wake: make(chan perftrace.Record, 1), log: log},
		load: make(chan bool),
	}
	fixture.active.Store(newChainSession(""))
	return fixture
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
	workers.Add(4)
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
			err := f.execute(ctx, task)
			f.pool.mu.Lock()
			f.pool.busy = false
			perftrace.Mark("D15.finished", perftrace.Task(task))
			f.pool.mu.Unlock()
			if err != nil {
				f.log.Error("Chain Worker failed", "task_id", task.TaskID, "error", err)
				cancel()
				return
			}
		}
	}()
	go func() {
		defer workers.Done()
		f.control(ctx, cancel)
	}()
	<-ctx.Done()
	workers.Wait()
	return nil
}

func (f *chainFixture) control(ctx context.Context, cancel context.CancelFunc) {
	lines := stdinLines(ctx, f.log)
	session := f.active.Load()
	for {
		var line string
		select {
		case <-ctx.Done():
			return
		case text, ok := <-lines:
			if !ok {
				cancel()
				return
			}
			line = text
		}
		var cmd struct {
			Action   string   `json:"action"`
			Gate     string   `json:"gate"`
			Refs     []string `json:"refs"`
			Evidence bool     `json:"evidence"`
			submission
		}
		err := json.Unmarshal([]byte(line), &cmd)
		if err == nil && cmd.Action != "begin" && session.id != "" && cmd.SessionID != session.id {
			err = fmt.Errorf("control %q names session %q, expected %q", cmd.Action, cmd.SessionID, session.id)
		}
		if err == nil {
			switch cmd.Action {
			case "begin":
				f.pool.mu.Lock()
				idle := !f.pool.busy && len(f.pool.tasks) == 0
				f.pool.mu.Unlock()
				if !idle || session.loadRunning || cmd.SessionID == "" || cmd.SessionID == session.id || f.pending() != 0 {
					err = fmt.Errorf("invalid session transition to %q", cmd.SessionID)
					break
				}
				session = newChainSession(cmd.SessionID)
				f.active.Store(session)
				ipc.Trace(f.log, "Chain session ready", "session_id", session.id)
			case "submit":
				if session.submitted || cmd.App != "chain" || cmd.Bucket != "input" || cmd.Key != "ready" || len(cmd.Values) != 1 {
					err = fmt.Errorf("invalid or repeated initial event")
					break
				}
				session.submitted = true
				session.initialAddr, err = f.publish(cmd.submission, contract.TaskInvocation{})
			case "release":
				gate := session.release[cmd.Gate]
				if gate == nil || session.released[cmd.Gate] {
					err = fmt.Errorf("invalid or repeated gate %q", cmd.Gate)
					break
				}
				session.released[cmd.Gate] = true
				perftrace.Mark("D16.release", perftrace.Record{Session: session.id, Operation: cmd.Gate})
				close(gate)
			case "start-load", "stop-load":
				select {
				case f.load <- cmd.Action == "start-load":
					session.loadRunning = cmd.Action == "start-load"
				case <-ctx.Done():
					return
				}
			case "placeholder":
				if session.placeholder {
					err = fmt.Errorf("repeated placeholder for %q", session.id)
					break
				}
				session.placeholder = true
				id := chainPlaceholder
				if session.id != "" {
					id += ":" + session.id
				}
				result := f.pool.TryEnqueue(contract.TaskInvocation{TaskID: id, SessionID: session.id})
				if result != contract.EnqueueAccepted {
					err = fmt.Errorf("placeholder rejected by pool: %v", result)
				} else if !ipc.HotPathDebug() {
					ipc.Trace(f.log, "Chain placeholder enqueued", "task_id", id, "session_id", session.id)
				}
			case "reclaim-data":
				f.pool.mu.Lock()
				idle := !f.pool.busy && len(f.pool.tasks) == 0
				f.pool.mu.Unlock()
				if !idle || f.pending() != 0 || len(cmd.Refs) != 5 {
					err = fmt.Errorf("data reclaim requires a settled five-object chain")
					break
				}
				for _, token := range cmd.Refs {
					var ref shm.ObjRef
					ref, err = shm.ParseObjRef(token)
					if err == nil {
						err = f.sdk.Consume(&ref)
					}
					if err == nil {
						if _, readErr := f.sdk.Get(&ref); !errors.Is(readErr, shm.ErrStaleRef) {
							err = fmt.Errorf("reclaimed reference %s remains valid: %v", token, readErr)
						}
					}
					if err != nil {
						break
					}
				}
				if err == nil {
					stats := f.sdk.Stats()
					ipc.Trace(f.log, "Chain SHM reclaimed", "session_id", session.id, "free_slots", stats.FreeSlots,
						"alloc_fail", stats.AllocFail, "ring_full", stats.RingFull, "double_free", stats.DoubleFree,
						"stale_refs_rejected", len(cmd.Refs))
				}
			case "inspect-pool":
				f.pool.mu.Lock()
				length, capacity, busy := len(f.pool.tasks), cap(f.pool.tasks), f.pool.busy
				var executions []chainExecution
				if cmd.Evidence && !ipc.HotPathDebug() && !busy && length == 0 {
					// The worker publishes its evidence before clearing busy under
					// this lock. Serialize the copy after releasing the lock.
					executions = append(executions, session.executions...)
				}
				f.pool.mu.Unlock()
				ipc.Trace(f.log, "Chain Pool inspected", "queue_capacity", capacity, "queue_length", length,
					"available_slots", capacity-length, "worker_busy", busy, "pending", f.pending(),
					"load_running", session.loadRunning, "session_id", session.id)
				if session.id != "" && !busy && length == 0 {
					stats := []metrics.Sample{{Name: "/gc/cycles/total:gc-cycles"}, {Name: "/sched/goroutines:goroutines"},
						{Name: "/cpu/classes/gc/total:cpu-seconds"}}
					metrics.Read(stats)
					ipc.Trace(f.log, "Chain runtime counters", "session_id", session.id, "gc_cycles", stats[0].Value.Uint64(),
						"goroutines", stats[1].Value.Uint64(), "gc_cpu_seconds", stats[2].Value.Float64())
					if cmd.Evidence && !ipc.HotPathDebug() && !session.reported && f.pending() == 0 {
						ipc.Trace(f.log, "Chain session evidence", "session_id", session.id,
							"initial_data_addr", session.initialAddr, "executions", executions)
						session.reported = true
					}
				}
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
}

func (f *chainFixture) barrier(ctx context.Context, name string, log *slog.Logger, task contract.TaskInvocation) error {
	record := perftrace.Task(task)
	record.Operation = name
	perftrace.Mark("D16.enter", record)
	if log != nil {
		ipc.Trace(log, "Chain barrier reached", "gate", name)
	} else {
		ipc.Trace(f.log, "Chain barrier reached", "gate", name, "session_id", task.SessionID)
	}
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("timed out at chain gate %q", name)
	case <-f.active.Load().release[name]:
		perftrace.Mark("D16.exit", record)
		if log != nil {
			ipc.Trace(log, "Chain barrier released", "gate", name)
		}
		return nil
	}
}

func (f *chainFixture) execute(ctx context.Context, task contract.TaskInvocation) error {
	if task.TaskID == chainPlaceholder || strings.HasPrefix(task.TaskID, chainPlaceholder+":") {
		ipc.Trace(f.log, "Chain placeholder drained", "task_id", task.TaskID, "session_id", task.SessionID)
		return nil
	}
	var log *slog.Logger
	if ipc.HotPathDebug() {
		log = f.log.With("task_id", task.TaskID, "func_name", task.FuncName, "session_id", task.SessionID, "data_addr", task.DataAddr)
		ipc.Trace(log, "Chain Worker started")
	}
	record := perftrace.Task(task)
	perftrace.Detail("worker.read_start", record)
	ref, err := shm.ParseObjRef(task.DataAddr)
	if err != nil {
		return err
	}
	if err := f.sdk.Pin(&ref); err != nil {
		return err
	}
	defer f.sdk.Unpin(&ref)
	payload, err := f.sdk.Get(&ref)
	if err != nil {
		return err
	}
	if len(payload) != 8 {
		return fmt.Errorf("expected one int64, got %d bytes", len(payload))
	}
	input := int64(binary.LittleEndian.Uint64(payload))
	var result int64
	var bucket, gate string
	switch task.FuncName {
	case "A":
		bucket, gate = "a_result", "a-output"
	case "B":
		bucket, gate = "b_result", "b-output"
	case "C":
		bucket = "c_result"
	case "D":
		bucket = "d_result"
	default:
		return fmt.Errorf("unknown chain function %q", task.FuncName)
	}
	perftrace.Mark("T23", record)
	result = input + chainSum(chainSumLimit)
	perftrace.Mark("T24", record)
	if log != nil {
		ipc.Trace(log, "Chain Worker calculated", "input", input, "output", result)
	} else if task.FuncName == "C" {
		ipc.Trace(f.log, "Chain Worker calculated", "func_name", task.FuncName, "session_id", task.SessionID)
	}
	if gate != "" {
		if err := f.barrier(ctx, gate, log, task); err != nil {
			return err
		}
	}
	token, err := f.publish(submission{App: task.AppName, Bucket: bucket, Key: "ready",
		SessionID: task.SessionID, Values: []int64{result}}, task)
	if err != nil {
		return err
	}
	if task.FuncName == "B" {
		if err := f.barrier(ctx, "b-worker", log, task); err != nil {
			return err
		}
	}
	if log != nil {
		ipc.Trace(log, "Chain Worker finished", "input", input, "output", result)
	} else {
		session := f.active.Load()
		session.executions = append(session.executions, chainExecution{
			TaskID: task.TaskID, Func: task.FuncName, Data: task.DataAddr, OutputData: token, Input: input, Output: result,
		})
		if task.FuncName == "B" || task.FuncName == "D" {
			ipc.Trace(f.log, "Chain Worker finished", "func_name", task.FuncName, "session_id", task.SessionID)
		}
	}
	return nil
}

func (f *chainFixture) publish(input submission, task contract.TaskInvocation) (string, error) {
	if len(input.Values) != 1 {
		return "", fmt.Errorf("chain data requires exactly one int64")
	}
	var payload [8]byte
	binary.LittleEndian.PutUint64(payload[:], uint64(input.Values[0]))
	// Numeric physical bucket routing is separate from the named App trigger.
	// This fixture has one publisher per causal edge; the hook drains the
	// just-published ring entry before making the task visible.
	key := uint64(os.Getpid())<<32 | f.sequence.Add(1)
	var hookErr error
	var token string
	var start uint64
	writer := shm.NewDataSdkWithObservedPut(f.dataPool, shm.WriteHookFunc(func(ref *shm.ObjRef, _ *shm.DataSdk) {
		committed := perftrace.Now()
		token = ref.String()
		record := perftrace.Record{Session: input.SessionID, App: input.App, Data: token, Producer: task.TaskID, Result: input.Bucket}
		if task.TaskID != "" {
			output := perftrace.Task(task)
			output.Data = token
			perftrace.Save(committed, "T25", output)
		}
		if input.Bucket != "d_result" {
			perftrace.Save(start, "T01", record)
			perftrace.Save(committed, "T02", record)
		} else {
			perftrace.Save(start, "data_sdk.put_start", record)
			perftrace.Save(committed, "data_sdk.committed", record)
		}
		idx, ok := f.dataPool.PopBucket(ref.Bucket)
		if !ok || idx != ref.Slot {
			hookErr = fmt.Errorf("unexpected SHM bucket entry for %s", token)
			return
		}
		var log *slog.Logger
		if ipc.HotPathDebug() {
			log = f.log.With("session_id", input.SessionID, "producer_task_id", task.TaskID, "producer_func", task.FuncName,
				"bucket", input.Bucket, "key", input.Key, "data_addr", token)
			ipc.Trace(log, "Chain data committed", "values", input.Values)
			ipc.Trace(log, "Chain EventTriggerNotify entered")
		}
		hookErr = api.EventTriggerNotify(api.DataReadyEvent{AppName: input.App, Bucket: input.Bucket, Key: input.Key,
			SessionID: input.SessionID, DataAddr: token}, api.FunctionIdentity{AppName: task.AppName, SOName: task.SOName, FuncName: task.FuncName})
		if log != nil && hookErr == nil {
			ipc.Trace(log, "Chain EventTriggerNotify returned")
		}
	}), func() { start = perftrace.Now() })
	if _, err := writer.Put(key, payload[:]); err != nil {
		return token, err
	}
	// The hook has no error return in M03. Preserve trigger errors explicitly;
	// do not recycle a potentially dispatched object on ambiguous failure.
	return token, hookErr
}

func (f *chainFixture) cpuLoad(ctx context.Context) {
	var ticker *time.Ticker
	var tick <-chan time.Time
	defer func() {
		if ticker != nil {
			ticker.Stop()
			perftrace.Mark("cpu_load.stopped", perftrace.Record{Session: f.active.Load().id})
			ipc.Trace(f.log, "Chain CPU load stopped", "session_id", f.active.Load().id)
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
				perftrace.Mark("cpu_load.started", perftrace.Record{Session: f.active.Load().id})
				ipc.Trace(f.log, "Chain CPU load started", "session_id", f.active.Load().id)
			}
			if !start && ticker != nil {
				ticker.Stop()
				ticker, tick = nil, nil
				perftrace.Mark("cpu_load.stopped", perftrace.Record{Session: f.active.Load().id})
				ipc.Trace(f.log, "Chain CPU load stopped", "session_id", f.active.Load().id)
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
