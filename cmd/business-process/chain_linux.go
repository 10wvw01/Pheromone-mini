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
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"triggerEngine/internal/perftrace"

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
// chainSum 计算链路样例负载的整数和。
// 参数：limit 为该资源或操作的上限值。
// 返回：整数求和结果。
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
	readyJobs chan func()
}

// TryEnqueue 尝试把调用送入链路测试的有界队列。
// 参数：task 为待处理的任务调用。
// 返回：任务池返回的受理状态。
func (p *chainPool) TryEnqueue(task contract.TaskInvocation) contract.EnqueueResult {
	started := perftrace.AuxiliaryNow()
	record := perftrace.Task(task)
	if perftrace.CaptureStage("task_queue.enqueue_return") {
		defer func() { perftrace.Mark("task_queue.enqueue_return", record) }()
	}
	lockRequested := perftrace.AuxiliaryNow()
	p.mu.Lock()
	lockAcquired := perftrace.AuxiliaryNow()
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
		send := perftrace.AuxiliaryNow()
		select {
		case p.wake <- record:
			signaled = send
		default:
			record.WakeID, record.WakeState = 0, "coalesced"
		}
	}
	// Save the captured boundaries after releasing the pool lock. The queue
	// depth in the record is the snapshot taken under the lock.
	p.mu.Unlock()
	if perftrace.MainOnly() {
		perftrace.Save(appended, "T21", record)
	} else {
		perftrace.SaveBatch(record,
			perftrace.Stamp{At: started, Stage: "task_queue.enqueue_start"},
			perftrace.Stamp{At: lockRequested, Stage: "D03.lock_request"},
			perftrace.Stamp{At: lockAcquired, Stage: "D03.lock_acquired"},
			perftrace.Stamp{At: appended, Stage: "T21"},
			perftrace.Stamp{At: signaled, Stage: "D03.signaled"})
	}
	trace := ipc.Trace
	if strings.HasPrefix(task.TaskID, chainPlaceholder+":") {
		trace = ipc.ControlEvent
	}
	trace(p.log, "Chain Pool.TryEnqueue", "task_id", task.TaskID, "func_name", task.FuncName,
		"session_id", task.SessionID, "data_addr", task.DataAddr, "queue_length", length, "queue_capacity", capacity,
		"available_slots", capacity-length, "queue_length_after", record.QueueDepth.After, "result", label)
	return result
}

// next 等待下一个调用或上下文取消。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：下一条任务调用及是否成功取得；上下文取消时布尔值为 false。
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
			p.mu.Unlock()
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
			return task, true
		}
		p.mu.Unlock()
		select {
		case <-ctx.Done():
		case job := <-p.readyJobs:
			job()
		case wake = <-p.wake:
			perftrace.Mark("worker.wake_observed", wake)
		}
	}
	return contract.TaskInvocation{}, false
}

// chainWorkerEvidence contains the original logical event timestamps, not
// timestamps from the later JSON export. Only the single worker appends.
type chainWorkerEvidence struct {
	task                       contract.TaskInvocation
	started, calculated, ended uint64
	input, output              int64
	outputRef                  string
}

type chainFixture struct {
	sdk                 *shm.DataSdk
	sequence            atomic.Uint64
	log                 *slog.Logger
	probe               *resource.Linux
	pool                *chainPool
	active              atomic.Pointer[chainSession]
	unblocked           bool
	pending             func() int
	load                chan bool
	deferWorkerLogs     bool
	workerEvidence      [4]chainWorkerEvidence
	workerEvidenceCount int
	ready               *readyContext
	rootCauseTrace      bool
	rootCauseDelay      time.Duration
	rootCauseConfigErr  error
	controlPublisher    *perftrace.PublisherTracker
	workerPublisher     *perftrace.PublisherTracker
}

type chainSession struct {
	id          string
	release     map[string]chan struct{}
	released    map[string]bool
	submitted   bool
	placeholder bool
	loadRunning bool
}

// newChainSession 建立指定标识的链路会话。
// 参数：id 为当前记录或对象的标识。
// 返回：指向 chainSession 的引用。
func newChainSession(id string) *chainSession {
	return &chainSession{id: id, released: make(map[string]bool), release: map[string]chan struct{}{
		"a-output": make(chan struct{}), "b-output": make(chan struct{}), "b-worker": make(chan struct{}),
	}}
}

// newChainFixture 构建含共享数据池、资源探针和任务池的链路夹具。
// 参数：dataPool 为指向 shm.ShmPool 的引用；log 为写入诊断信息的日志器；probe 为指向 resource.Linux 的引用；capacity 为允许容纳的最大条目数。
// 返回：指向 chainFixture 的引用。
func newChainFixture(dataPool *shm.ShmPool, log *slog.Logger, probe *resource.Linux, capacity int) *chainFixture {
	delayMS := 0
	var rootCauseConfigErr error
	if raw := os.Getenv("PHEROMONE_ROOT_CAUSE_DELAY_MS"); raw != "" {
		delayMS, rootCauseConfigErr = strconv.Atoi(raw)
		if rootCauseConfigErr == nil && (delayMS < 0 || delayMS > 1000) {
			rootCauseConfigErr = fmt.Errorf("PHEROMONE_ROOT_CAUSE_DELAY_MS must be between 0 and 1000")
		}
	}
	fixture := &chainFixture{
		sdk:                shm.NewDataSdk(dataPool),
		log:                log,
		probe:              probe,
		pool:               &chainPool{tasks: make([]contract.TaskInvocation, 0, capacity), wake: make(chan perftrace.Record, 1), log: log},
		load:               make(chan bool),
		rootCauseTrace:     os.Getenv("PHEROMONE_ROOT_CAUSE_TRACE") == "1",
		rootCauseDelay:     time.Duration(delayMS) * time.Millisecond,
		rootCauseConfigErr: rootCauseConfigErr,
	}
	if fixture.rootCauseTrace {
		fixture.controlPublisher = perftrace.NewPublisherTracker("control")
		fixture.workerPublisher = perftrace.NewPublisherTracker("worker")
	}
	if mode := os.Getenv("PHEROMONE_READY_CONTEXT"); mode != "" {
		fixture.ready = newReadyContext(mode)
		fixture.pool.readyJobs = fixture.ready.worker
	}
	fixture.active.Store(newChainSession(""))
	return fixture
}

// run 启动链路夹具并处理任务。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：操作失败原因，成功时为 nil。
func (f *chainFixture) run(ctx context.Context) error {
	if f.rootCauseConfigErr != nil {
		return f.rootCauseConfigErr
	}
	if f.rootCauseDelay > 0 && !f.rootCauseTrace {
		return fmt.Errorf("root-cause delay requires PHEROMONE_ROOT_CAUSE_TRACE=1")
	}
	if f.rootCauseTrace {
		if !perftrace.Enabled() || !perftrace.MainOnly() || !f.unblocked || !f.deferWorkerLogs ||
			os.Getenv("PHEROMONE_DEFER_CHAIN_DIAGNOSTICS") != "1" || os.Getenv("PHEROMONE_PERF_BATCH") != "1" ||
			f.ready != nil || f.controlPublisher == nil || f.workerPublisher == nil {
			return fmt.Errorf("root-cause trace requires PerfTrace main, unblocked chain, deferred worker/diagnostic logs, batch trace, and no ready-context mode")
		}
	}
	if f.ready != nil {
		if err := f.ready.validate(f.unblocked, f.deferWorkerLogs); err != nil {
			return err
		}
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	updates, err := f.probe.SubscribeSnapshotUpdates(ctx)
	if err != nil {
		return err
	}
	ipc.ControlEvent(f.log, "Chain pool ready", "queue_capacity", cap(f.pool.tasks), "queue_length", 0, "workers", 1)
	var workers sync.WaitGroup
	workers.Add(4)
	go func() {
		defer workers.Done()
		for update := range updates {
			s := update.Snapshot
			ipc.ControlEvent(f.log, "Chain cached snapshot", "sequence", update.Sequence,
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
			finished := perftrace.AuxiliaryNow()
			f.pool.mu.Unlock()
			perftrace.Save(finished, "D15.finished", perftrace.Task(task))
			if err == nil && f.deferWorkerLogs && task.FuncName == "D" {
				ipc.ControlEvent(f.log, "Chain terminal completed", "session_id", task.SessionID, "task_id", task.TaskID)
			}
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

// control 接收并分派夹具的控制命令。
// 参数：ctx 为控制等待、取消和截止时间的上下文；cancel 为context.CancelFunc 值。
func (f *chainFixture) control(ctx context.Context, cancel context.CancelFunc) {
	lines := stdinLines(ctx, f.log)
	session := f.active.Load()
	var readyJobs <-chan func()
	if f.ready != nil {
		readyJobs = f.ready.control
	}
	for {
		var line string
		select {
		case <-ctx.Done():
			return
		case job := <-readyJobs:
			job()
			continue
		case text, ok := <-lines:
			if !ok {
				cancel()
				return
			}
			line = text
		}
		var cmd struct {
			Action  string   `json:"action"`
			Gate    string   `json:"gate"`
			Refs    []string `json:"refs"`
			Group   string   `json:"group"`
			IdleMS  int      `json:"idle_ms"`
			Prewarm int      `json:"prewarm"`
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
				idle := !f.pool.busy && len(f.pool.tasks) == 0 && f.workerEvidenceCount == 0
				f.pool.mu.Unlock()
				if !idle || session.loadRunning || cmd.SessionID == "" || cmd.SessionID == session.id || f.pending() != 0 {
					err = fmt.Errorf("invalid session transition to %q", cmd.SessionID)
					break
				}
				session = newChainSession(cmd.SessionID)
				f.active.Store(session)
				ipc.ControlEvent(f.log, "Chain session ready", "session_id", session.id)
			case "submit":
				if session.submitted || cmd.App != "chain" || cmd.Bucket != "input" || cmd.Key != "ready" || len(cmd.Values) != 1 {
					err = fmt.Errorf("invalid or repeated initial event")
					break
				}
				session.submitted = true
				if f.rootCauseTrace {
					_, err = f.publishWithPublisher(ctx, cmd.submission, contract.TaskInvocation{}, f.controlPublisher)
				} else if f.ready != nil && f.ready.mode != "isolate" {
					_, err = f.publishReadyContext(ctx, cmd.submission, contract.TaskInvocation{}, "control")
				} else {
					_, err = f.publish(cmd.submission, contract.TaskInvocation{})
				}
			case "ready-probe":
				if f.ready == nil || f.ready.mode != "isolate" || session.id == "" || session.submitted {
					err = fmt.Errorf("invalid ready-probe session")
					break
				}
				session.submitted = true
				err = f.runReadyProbe(ctx, session.id, cmd.Group, cmd.IdleMS, cmd.Prewarm)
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
					ipc.ControlEvent(f.log, "Chain SHM reclaimed", "session_id", session.id, "free_slots", stats.FreeSlots,
						"alloc_fail", stats.AllocFail, "ring_full", stats.RingFull, "double_free", stats.DoubleFree,
						"stale_refs_rejected", len(cmd.Refs))
				}
			case "flush-worker-evidence":
				if !f.deferWorkerLogs {
					err = fmt.Errorf("deferred worker evidence not enabled")
					break
				}
				f.pool.mu.Lock()
				if f.pool.busy || len(f.pool.tasks) != 0 {
					f.pool.mu.Unlock()
					break // controller retries after the measured chain has ended
				}
				count := f.workerEvidenceCount
				rows := f.workerEvidence
				f.workerEvidence = [4]chainWorkerEvidence{}
				f.workerEvidenceCount = 0
				f.pool.mu.Unlock()
				if count > 0 {
					for i := 0; i < count; i++ {
						f.exportWorkerEvidence(rows[i])
					}
					if f.ready != nil {
						f.ready.flush(f.log)
					}
					ipc.ControlEvent(f.log, "Chain Worker evidence flushed", "session_id", session.id, "count", count)
				}
			case "inspect-pool":
				f.pool.mu.Lock()
				length, capacity, busy := len(f.pool.tasks), cap(f.pool.tasks), f.pool.busy
				f.pool.mu.Unlock()
				ipc.ControlEvent(f.log, "Chain Pool inspected", "queue_capacity", capacity, "queue_length", length,
					"available_slots", capacity-length, "worker_busy", busy, "pending", f.pending(),
					"load_running", session.loadRunning, "session_id", session.id)
				if session.id != "" && !busy && length == 0 {
					stats := []metrics.Sample{{Name: "/gc/cycles/total:gc-cycles"}, {Name: "/sched/goroutines:goroutines"},
						{Name: "/cpu/classes/gc/total:cpu-seconds"}}
					metrics.Read(stats)
					ipc.ControlEvent(f.log, "Chain runtime counters", "session_id", session.id, "gc_cycles", stats[0].Value.Uint64(),
						"goroutines", stats[1].Value.Uint64(), "gc_cpu_seconds", stats[2].Value.Float64())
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

// barrier 等待指定执行阶段的测试屏障放行。
// 参数：ctx 为控制等待、取消和截止时间的上下文；name 为该操作生成或使用的文本；log 为写入诊断信息的日志器；task 为待处理的任务调用。
// 返回：操作失败原因，成功时为 nil。
func (f *chainFixture) barrier(ctx context.Context, name string, log *slog.Logger, task contract.TaskInvocation) error {
	record := perftrace.Task(task)
	record.Operation = name
	perftrace.Mark("D16.enter", record)
	ipc.ControlEvent(log, "Chain barrier reached", "gate", name)
	timer := time.NewTimer(15 * time.Second)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return fmt.Errorf("timed out at chain gate %q", name)
	case <-f.active.Load().release[name]:
		perftrace.Mark("D16.exit", record)
		ipc.Trace(log, "Chain barrier released", "gate", name)
		return nil
	}
}

// execute 执行一次链路调用并记录结果。
// 参数：ctx 为控制等待、取消和截止时间的上下文；task 为待处理的任务调用。
// 返回：操作失败原因，成功时为 nil。
func (f *chainFixture) execute(ctx context.Context, task contract.TaskInvocation) error {
	if task.TaskID == chainPlaceholder || strings.HasPrefix(task.TaskID, chainPlaceholder+":") {
		ipc.ControlEvent(f.log, "Chain placeholder drained", "task_id", task.TaskID, "session_id", task.SessionID)
		return nil
	}
	var evidence chainWorkerEvidence
	log := f.log
	if f.deferWorkerLogs {
		evidence.task = task
		evidence.started = perftrace.Now()
	} else {
		log = f.log.With("task_id", task.TaskID, "func_name", task.FuncName, "session_id", task.SessionID, "data_addr", task.DataAddr)
		ipc.ControlEvent(log, "Chain Worker started")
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
	if f.deferWorkerLogs {
		evidence.calculated = perftrace.Now()
		perftrace.Save(evidence.calculated, "T24", record)
		evidence.input, evidence.output = input, result
	} else {
		perftrace.Mark("T24", record)
		ipc.ControlEvent(log, "Chain Worker calculated", "input", input, "output", result)
	}
	if gate != "" && !f.unblocked {
		if err := f.barrier(ctx, gate, log, task); err != nil {
			return err
		}
	}
	if f.unblocked && task.FuncName == "B" {
		placeholder := contract.TaskInvocation{TaskID: chainPlaceholder + ":" + task.SessionID, SessionID: task.SessionID}
		if result := f.pool.TryEnqueue(placeholder); result != contract.EnqueueAccepted {
			return fmt.Errorf("placeholder rejected by pool: %v", result)
		}
	}
	output := submission{App: task.AppName, Bucket: bucket, Key: "ready",
		SessionID: task.SessionID, Values: []int64{result}}
	var outputRef shm.ObjRef
	if f.rootCauseTrace {
		outputRef, err = f.publishWithPublisher(ctx, output, task, f.workerPublisher)
	} else if f.ready != nil && f.ready.mode != "isolate" && task.FuncName == "C" {
		outputRef, err = f.publishReadyContext(ctx, output, task, "worker")
	} else {
		outputRef, err = f.publish(output, task)
	}
	if err != nil {
		return err
	}
	if task.FuncName == "B" && !f.unblocked {
		if err := f.barrier(ctx, "b-worker", log, task); err != nil {
			return err
		}
	}
	if f.deferWorkerLogs {
		evidence.ended = perftrace.Now()
		evidence.outputRef = outputRef.String()
		if evidence.started == 0 || evidence.calculated == 0 || evidence.ended == 0 ||
			f.workerEvidenceCount >= len(f.workerEvidence) {
			return fmt.Errorf("invalid or full deferred worker evidence")
		}
		f.workerEvidence[f.workerEvidenceCount] = evidence
		f.workerEvidenceCount++
	} else {
		ipc.ControlEvent(log, "Chain Worker finished", "input", input, "output", result, "output_data_addr", outputRef.String())
	}
	return nil
}

// exportWorkerEvidence runs in the control goroutine after D.T25 and worker
// quiescence. The wall-clock log time is export time; monotonic_raw_ns is
// the original event time used by the existing acceptance controller.
func (f *chainFixture) exportWorkerEvidence(e chainWorkerEvidence) {
	log := f.log.With("task_id", e.task.TaskID, "func_name", e.task.FuncName, "session_id", e.task.SessionID,
		"data_addr", e.task.DataAddr, "deferred", true)
	log.Info("Chain Worker started", "monotonic_raw_ns", e.started)
	log.Info("Chain Worker calculated", "monotonic_raw_ns", e.calculated, "input", e.input, "output", e.output)
	log.Info("Chain Worker finished", "monotonic_raw_ns", e.ended, "input", e.input, "output", e.output,
		"output_data_addr", e.outputRef)
}

// publish 将任务产出发布为后续数据就绪事件。
// 参数：input 为submission 值；task 为待处理的任务调用。
// 返回：已提交的共享对象引用，以及写入或通知错误。
func (f *chainFixture) publish(input submission, task contract.TaskInvocation) (shm.ObjRef, error) {
	return f.publishWithTrace(input, task, nil, 0)
}

// publishWithPublisher optionally injects a delay before T01 and correlates this
// publisher's previous T03 with the current T01/T03. The delay is outside T02→T03.
func (f *chainFixture) publishWithPublisher(ctx context.Context, input submission, task contract.TaskInvocation,
	publisher *perftrace.PublisherTracker) (shm.ObjRef, error) {
	var injectedDelayNS uint64
	if f.rootCauseDelay > 0 && rootCauseDelayApplies(input.Bucket) {
		start := perftrace.Now()
		timer := time.NewTimer(f.rootCauseDelay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return shm.ObjRef{}, ctx.Err()
		case <-timer.C:
		}
		end := perftrace.Now()
		if start > 0 && end >= start {
			injectedDelayNS = end - start
		}
	}
	return f.publishWithTrace(input, task, publisher, injectedDelayNS)
}

func rootCauseDelayApplies(bucket string) bool {
	return bucket == "input" || bucket == "c_result"
}

func (f *chainFixture) publishWithTrace(input submission, task contract.TaskInvocation,
	publisher *perftrace.PublisherTracker, injectedDelayNS uint64) (shm.ObjRef, error) {
	if len(input.Values) != 1 {
		return shm.ObjRef{}, fmt.Errorf("chain data requires exactly one int64")
	}
	var payload [8]byte
	binary.LittleEndian.PutUint64(payload[:], uint64(input.Values[0]))
	key := uint64(os.Getpid())<<32 | f.sequence.Add(1)
	return f.sdk.Put(key, payload[:], shm.PutOptions{
		AppName: input.App, Bucket: input.Bucket, Key: input.Key, SessionID: input.SessionID,
		Source:    contract.FunctionIdentity{AppName: task.AppName, SOName: task.SOName, FuncName: task.FuncName},
		StoreOnly: input.StoreOnly,
		Trace: &shm.PutTrace{Logger: f.log, LogPrefix: "Chain ", LogAttrs: []any{"values", input.Values},
			ProducerTaskID: task.TaskID, FinalOutput: input.Bucket == "d_result",
			Publisher: publisher, InjectedDelayNS: injectedDelayNS},
	})
}

// cpuLoad 生成持续到取消的 CPU 负载。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
func (f *chainFixture) cpuLoad(ctx context.Context) {
	var ticker *time.Ticker
	var tick <-chan time.Time
	defer func() {
		if ticker != nil {
			ticker.Stop()
			perftrace.Mark("cpu_load.stopped", perftrace.Record{Session: f.active.Load().id})
			ipc.ControlEvent(f.log, "Chain CPU load stopped", "session_id", f.active.Load().id)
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
				ipc.ControlEvent(f.log, "Chain CPU load started", "session_id", f.active.Load().id)
			}
			if !start && ticker != nil {
				ticker.Stop()
				ticker, tick = nil, nil
				perftrace.Mark("cpu_load.stopped", perftrace.Record{Session: f.active.Load().id})
				ipc.ControlEvent(f.log, "Chain CPU load stopped", "session_id", f.active.Load().id)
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
