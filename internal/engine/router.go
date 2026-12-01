package engine

import (
	"container/heap"
	"context"
	"log/slog"
	"reflect"
	"strings"
	"sync"
	"time"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/timing"
)

// pendingTask 持有排队所需的任务元数据和重试时间。最终期限在首次延迟时固定，见 V0.6 §9.5 和 §14.5。
type pendingTask struct {
	task          contract.TaskInvocation
	function      contract.FunctionInfo
	domain        config.Domain
	delay         config.Delay
	log           *slog.Logger
	logFields     taskLogFields
	firstDeferred time.Time
	deadline      time.Time
	next          time.Time
}

type taskLogFields struct {
	bucket, key, sourceSO, sourceFunc string
	route, trigger                    string
	owned                             bool
}

// own copies the event strings that may outlive Notify.
func (f *taskLogFields) own() {
	if f.owned {
		return
	}
	f.bucket = strings.Clone(f.bucket)
	f.key = strings.Clone(f.key)
	f.sourceSO = strings.Clone(f.sourceSO)
	f.sourceFunc = strings.Clone(f.sourceFunc)
	f.owned = true
}

// canCheckUnboundLevel reports whether With leaves the handler's level filter unchanged.
func canCheckUnboundLevel(handler slog.Handler) bool {
	switch handler.(type) {
	case *slog.TextHandler, *slog.JSONHandler:
		return true
	}
	// slog.Default uses an unexported handler. Other handlers keep With-before-Enabled semantics.
	typ := reflect.TypeOf(handler)
	return typ != nil && typ.Kind() == reflect.Pointer && typ.Elem().PkgPath() == "log/slog" && typ.Elem().Name() == "defaultHandler"
}

// delayHeap 按下次尝试时间排序，支持调度协程优先处理最早到期的任务，见 V0.6 §14.4。
type delayHeap []*pendingTask

// Len 返回等待重试的任务数量。
func (h delayHeap) Len() int { return len(h) }

// Less 按下一次尝试时间排列任务，最早到期的任务排在前面。
func (h delayHeap) Less(i, j int) bool { return h[i].next.Before(h[j].next) }

// Swap 交换等待队列中两个任务的位置，供堆调整顺序。
func (h delayHeap) Swap(i, j int) { h[i], h[j] = h[j], h[i] }

// Push 将任务追加到堆的底层切片，位置由容器堆调整。
func (h *delayHeap) Push(x any) { *h = append(*h, x.(*pendingTask)) }

// Pop 移除堆调整后放在切片末尾的任务，并清除原位置的引用。
func (h *delayHeap) Pop() any {
	last := len(*h) - 1
	x := (*h)[last]
	(*h)[last] = nil
	*h = (*h)[:last]
	return x
}

// router 执行资源预检查、任务池入队和进程级延迟重试，见 V0.6 §9.2–9.5。
type router struct {
	pool              contract.TaskPool
	probe             resource.Probe
	clock             timing.Clock
	log               *slog.Logger
	checkUnboundLevel bool

	ctx    context.Context
	cancel context.CancelFunc
	wake   chan struct{}
	worker sync.WaitGroup

	mu      sync.Mutex
	started bool
	pending delayHeap
	// count 包括已从队列取出、正在锁外采集资源的任务。
	count int
	limit int
}

// newRouter 保存调度所需的依赖，并创建统一的取消信号。
func newRouter(d Dependencies) *router {
	ctx, cancel := context.WithCancel(context.Background())
	return &router{
		pool: d.Pool, probe: d.Probe, clock: d.Clock, log: d.Logger,
		checkUnboundLevel: canCheckUnboundLevel(d.Logger.Handler()),
		ctx:               ctx, cancel: cancel, wake: make(chan struct{}, 1), limit: d.DelayLimit,
	}
}

// submit 按 V0.6 §14.1、§14.5 先执行一次完整提交，出现允许延迟的结果时才安排重试。
func (r *router) submit(task contract.TaskInvocation, function contract.FunctionInfo, domain config.Domain, delay config.Delay, fields taskLogFields) {
	p := pendingTask{task: task, function: function, domain: domain, delay: delay, logFields: fields}
	if r.attempt(&p) {
		r.schedule(&p, nil)
	}
}

func (r *router) logTask(p *pendingTask, level slog.Level, message string, args ...any) {
	ctx := context.Background()
	if p.log == nil {
		if r.checkUnboundLevel && !r.log.Enabled(ctx, level) {
			return
		}
		f := p.logFields
		f.own()
		p.log = r.log.With("app_name", p.task.AppName, "bucket", f.bucket,
			"source_so_name", f.sourceSO, "source_func_name", f.sourceFunc,
			"route_path", f.route, "trigger_name", f.trigger, "so_name", p.task.SOName, "func_name", p.task.FuncName,
			"session_id", p.task.SessionID, "key", f.key)
		p.logFields = taskLogFields{}
	}
	p.log.Log(ctx, level, message, args...)
}

// stopAttempt 按 V0.6 §14.5–14.6 拒绝期限已到或调度已被取消的尝试。
func (r *router) stopAttempt(p *pendingTask) bool {
	if !p.deadline.IsZero() && !r.clock.Now().Before(p.deadline) {
		r.logTask(p, slog.LevelInfo, "TASK_DELAY_EXPIRED", "delay_state", "expired", "first_deferred", p.firstDeferred, "deadline", p.deadline)
		return true
	}
	if r.ctx.Err() != nil {
		r.logTask(p, slog.LevelInfo, "TASK_CANCELLED", "delay_state", "closed")
		return true
	}
	return false
}

// attempt 按 V0.6 §14.1、§14.3 每次重新检查资源，再调用任务池。返回 true 表示允许重试。
func (r *router) attempt(p *pendingTask) bool {
	if r.stopAttempt(p) {
		return false
	}
	// §14.5 要求每次重试先检查资源。采集可能等待，因此完成后再次检查期限和取消状态。
	s, err := r.probe.Read(r.ctx, p.domain, p.function)
	if r.stopAttempt(p) {
		return false
	}
	dimension := ""
	if err == nil {
		dimension, err = resource.Evaluate(p.function.Resource, s)
	}
	if err != nil {
		return r.deferTask(p, "RESOURCE_PROBE_FAILED", "probe_failure_reason", resource.Reason(err), "error", err)
	}
	if dimension != "" {
		return r.deferTask(p, "RESOURCE_INSUFFICIENT", "dimension", dimension,
			"cpu_available", s.CPUAvailable, "memory_available", s.MemoryAvailable,
			"disk_available", s.DiskAvailable, "network_available", s.NetworkAvailable,
			"sample_time", s.SampleTime, "source", s.Source, "resource_request", p.function.Resource)
	}
	if r.stopAttempt(p) {
		return false
	}
	result := r.pool.TryEnqueue(p.task)
	// 只有暂时没有容量的情况可以重试。
	switch result {
	case contract.EnqueueAccepted:
		r.logTask(p, slog.LevelDebug, "TASK_ACCEPTED", "pool_result", result, "delay_state", "accepted")
		return false
	case contract.EnqueueNoCapacity:
		if !p.delay.Enabled {
			r.logTask(p, slog.LevelInfo, "PROCESS_DISPATCH_REQUIRED", "pool_result", result, "delay_reason", "POOL_NO_CAPACITY",
				"delay_enabled", false, "delay_state", "rejected")
			return false
		}
		return r.deferTask(p, "POOL_NO_CAPACITY", "pool_result", result)
	default:
		r.logTask(p, slog.LevelError, "POOL_ERROR", "pool_result", result, "delay_state", "terminated")
		return false
	}
}

// deferTask 按 V0.6 §9.5 记录延迟原因，在首次延迟时固定最终期限。
func (r *router) deferTask(p *pendingTask, reason string, fields ...any) bool {
	now := r.clock.Now()
	state := "rejected"
	if p.delay.Enabled {
		// 按 §9.5 以首次延迟时间计算固定期限。后续失败原因变化时仍沿用同一期限。
		if p.deadline.IsZero() {
			p.firstDeferred = now
			p.deadline = now.Add(p.delay.MaxWait)
		}
		state = "deferred"
	}
	r.logTask(p, slog.LevelInfo, reason, append(fields, "delay_reason", reason, "delay_enabled", p.delay.Enabled,
		"delay_state", state, "first_deferred", p.firstDeferred, "deadline", p.deadline)...)
	return p.delay.Enabled && !r.stopAttempt(p)
}

// schedule 按 V0.6 §14.4–14.5 安排下次尝试。已经入队的任务重试时沿用现有名额。
// queued is nil for the initial attempt, whose state is copied only after admission.
func (r *router) schedule(p, queued *pendingTask) {
	first := queued == nil
	// 下一次唤醒时间不得晚于最终期限。
	p.next = r.clock.Now().Add(p.delay.RetryInterval)
	if p.deadline.Before(p.next) {
		p.next = p.deadline
	}

	r.mu.Lock()
	if r.ctx.Err() != nil {
		if !first {
			r.count--
		}
		r.mu.Unlock()
		r.logTask(p, slog.LevelInfo, "TASK_CANCELLED", "delay_state", "closed")
		return
	}
	// 首次加入队列时检查容量，正在重试的任务已经占用一个名额。
	if first && r.count >= r.limit {
		r.mu.Unlock()
		r.logTask(p, slog.LevelInfo, "TASK_DELAY_FULL", "delay_state", "rejected", "deadline", p.deadline)
		return
	}
	if first {
		entry := *p
		if entry.log == nil {
			entry.logFields.own()
		}
		queued = &entry
		r.count++
	}
	heap.Push(&r.pending, queued)
	if !r.started {
		r.started = true
		r.worker.Add(1)
		go func() {
			defer r.worker.Done()
			r.run()
		}()
	}
	r.mu.Unlock()
	if first {
		// 新任务可能更早到期，通知重试协程重新检查队列。
		select {
		case r.wake <- struct{}{}:
		default:
		}
	}
}

// run 按 V0.6 §14.4 用一个定时器等待队首任务。收到新的调度安排时重新确定唤醒时间。
func (r *router) run() {
	for r.ctx.Err() == nil {
		r.mu.Lock()
		var timer timing.Timer
		var fired <-chan time.Time
		if len(r.pending) != 0 {
			next := r.pending[0].next
			if !next.After(r.clock.Now()) {
				// 在锁外采集资源和提交任务，让其他调用仍可加入队列。
				p := heap.Pop(&r.pending).(*pendingTask)
				r.mu.Unlock()
				if r.attempt(p) {
					r.schedule(p, p)
				} else {
					r.mu.Lock()
					r.count--
					r.mu.Unlock()
				}
				continue
			}
			timer = r.clock.NewTimerAt(next)
			fired = timer.C()
		}
		r.mu.Unlock()
		// 等待取消、新任务或定时器通知。
		select {
		case <-r.ctx.Done():
		case <-r.wake:
		case <-fired:
		}
		if timer != nil {
			timer.Stop()
		}
	}
}

// close 按 V0.6 §14.6 取消排队任务，并等待重试协程结束。
func (r *router) close() {
	r.mu.Lock()
	r.cancel()
	cancelled := r.pending
	r.count -= len(cancelled)
	r.pending = nil
	r.mu.Unlock()
	for _, p := range cancelled {
		r.logTask(p, slog.LevelInfo, "TASK_CANCELLED", "delay_state", "closed", "deadline", p.deadline)
	}
	r.worker.Wait()
}
