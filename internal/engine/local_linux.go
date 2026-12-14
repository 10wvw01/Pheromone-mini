package engine

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"strings"
	"sync"
	"time"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/node"
	"triggerEngine/internal/process"
	"triggerEngine/internal/queue"
	"triggerEngine/internal/resource"
)

type localScheduler struct {
	cfg            config.NodeSchedulerConfig
	runtime        *Runtime
	log            *slog.Logger
	ctx            context.Context
	cancel         context.CancelFunc
	workers        sync.WaitGroup
	nodeID         *ipc.RequestIdentity
	warmOnce       sync.Once
	source         *queue.Client
	target         *queue.Client
	mu             sync.Mutex
	nodeConn       *ipc.Conn
	info           node.RegisterResponse
	pending        []sourceItem
	bytes          uint64
	sourceWake     chan struct{}
	sourceWritable bool
	targetWake     chan struct{}
	drained        chan struct{}
}

type sourceItem struct {
	task        queue.ForwardTask
	size        uint64
	firstResult chan error
}

// newLocalScheduler 构造业务进程侧调度器。
// 参数：cfg 为用于本次操作的配置；runtime 为指向 Runtime 的引用；log 为写入诊断信息的日志器。
// 返回：指向 localScheduler 的引用；操作失败原因，成功时为 nil。
func newLocalScheduler(cfg config.NodeSchedulerConfig, runtime *Runtime, log *slog.Logger) (*localScheduler, error) {
	source, err := queue.NewClient(cfg.QueueSocketPath, ipc.DefaultMaxFrameBytes)
	if err != nil {
		return nil, err
	}
	target, err := queue.NewClient(cfg.QueueSocketPath, ipc.DefaultMaxFrameBytes)
	if err != nil {
		return nil, err
	}
	nodeID, err := ipc.NewRequestIdentity(ipc.NodeProtocol)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &localScheduler{
		cfg: cfg, runtime: runtime, log: log, ctx: ctx, cancel: cancel, nodeID: nodeID, source: source, target: target,
		sourceWake: make(chan struct{}, 1), targetWake: make(chan struct{}, 1), drained: make(chan struct{}, 1),
	}, nil
}

// wake 唤醒等待处理的本地调度循环。
// 参数：ch 为chan struct{} 值。
func wake(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}

// start 启动业务进程侧的后台调度工作。
// 参数：digest 为该操作生成或使用的文本。
func (l *localScheduler) start(digest string) {
	l.workers.Add(3)
	go func() {
		defer l.workers.Done()
		l.report(digest)
	}()
	go func() {
		defer l.workers.Done()
		l.flushSources()
	}()
	go func() {
		defer l.workers.Done()
		l.watchTargets()
	}()
}

// forward 把需要跨进程处理的任务加入来源侧待提交队列。
// 参数：task 为待处理的任务调用。
// 返回：操作失败原因，成功时为 nil。
func (l *localScheduler) forward(task contract.TaskInvocation) error {
	record := perftrace.Task(task)
	perftrace.Detail("pending.lock_request", record)
	l.mu.Lock()
	perftrace.Detail("pending.lock_acquired", record)
	if l.nodeConn == nil || l.info.ProcessID == "" {
		l.mu.Unlock()
		return apiError(contract.ErrNodeNotReady, "NODE_NOT_READY task_id=%s", task.TaskID)
	}
	select {
	case <-l.nodeConn.Done():
		l.mu.Unlock()
		return apiError(contract.ErrNodeNotReady, "NODE_NOT_READY task_id=%s", task.TaskID)
	default:
	}
	forward := queue.ForwardTask{
		TaskID: task.TaskID, SourceProcessID: l.info.ProcessID, AppName: task.AppName,
		SOName: task.SOName, FuncName: task.FuncName, DataAddr: strings.Clone(task.DataAddr), SessionID: task.SessionID,
	}
	record.Process = forward.SourceProcessID
	perftrace.Detail("pending.encode_start", record)
	payload, err := json.Marshal(forward)
	perftrace.Detail("pending.encode_end", record)
	if err != nil {
		l.mu.Unlock()
		return apiError(contract.ErrInternal, "%v", err)
	}
	size := uint64(len(payload))
	if uint64(len(l.pending)) >= l.cfg.SourcePending.MaxTasks || size > l.cfg.SourcePending.MaxBytes-l.bytes {
		l.mu.Unlock()
		return apiError(contract.ErrPendingQueueFull, "PENDING_QUEUE_FULL task_id=%s", task.TaskID)
	}
	item := sourceItem{task: forward, size: size}
	if len(l.pending) == 0 && l.sourceWritable {
		// Reserve capacity until the first TryWrite confirms acceptance.
		// QUEUE_FULL and unknown outcomes retain this same FIFO entry.
		item.firstResult = make(chan error, 1)
	}
	l.pending = append(l.pending, item)
	at := perftrace.Now()
	l.bytes += size
	l.mu.Unlock()
	perftrace.Save(at, "T08", record)
	perftrace.Detail("pending.signal", record)
	wake(l.sourceWake)
	if item.firstResult == nil {
		return nil
	}
	select {
	case err := <-item.firstResult:
		return err
	case <-l.runtime.router.ctx.Done():
		return nil
	}
}

// infoSnapshot 取得业务进程当前注册信息的快照。
// 返回：调用时的注册信息副本。
func (l *localScheduler) infoSnapshot() node.RegisterResponse {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.info
}

// setRegistration 保存向 Node 注册后返回的信息。
// 参数：conn 为本次会话使用的底层连接；reg 为node.RegisterResponse 值。
func (l *localScheduler) setRegistration(conn *ipc.Conn, reg node.RegisterResponse) {
	l.mu.Lock()
	l.nodeConn = conn
	if reg.ProcessID != "" {
		l.info = reg
	}
	l.mu.Unlock()
	wake(l.sourceWake)
	wake(l.targetWake)
}

// report 向 Node 上报业务进程负载。
// 参数：digest 为该操作生成或使用的文本。
func (l *localScheduler) report(digest string) {
	bootID, err := process.BootID()
	if err != nil {
		l.log.Error("Local boot identity unavailable", "error", err)
		return
	}
	pid := os.Getpid()
	ticks, err := process.StartTicks(pid)
	if err != nil {
		l.log.Error("Local process start identity unavailable", "error", err)
		return
	}
	registration := node.RegisterRequest{PID: pid, StartTicks: ticks, NodeBootID: bootID, ConfigDigest: digest}
	for l.ctx.Err() == nil {
		ctx, cancel := context.WithTimeout(l.ctx, time.Second)
		conn, err := ipc.DialUnix(ctx, l.cfg.NodeSocketPath, ipc.NodeProtocol, ipc.DefaultMaxFrameBytes)
		cancel()
		if err == nil {
			err = l.reportConnection(conn, registration)
			l.setRegistration(nil, node.RegisterResponse{})
			_ = conn.Close()
		}
		if l.ctx.Err() == nil {
			l.log.Debug("Local Node connection will retry", "error", err)
			if !waitReconnect(l.ctx) {
				return
			}
		}
	}
}

// reportConnection 使用当前连接上报负载快照。
// 参数：conn 为本次会话使用的底层连接；req 为本次调用的请求。
// 返回：操作失败原因，成功时为 nil。
func (l *localScheduler) reportConnection(conn *ipc.Conn, req node.RegisterRequest) error {
	ctx, cancel := context.WithTimeout(l.ctx, time.Second)
	var registration node.RegisterResponse
	err := l.callNode(ctx, conn, "REGISTER_PROCESS", req, &registration)
	cancel()
	if err != nil {
		return err
	}
	if l.cfg.Cgroup.Mode == "NODE_MANAGED" {
		l.warmOnce.Do(func() {
			l.runtime.mu.Lock()
			apps := make([]*config.App, 0, len(l.runtime.apps))
			for _, app := range l.runtime.apps {
				apps = append(apps, app)
			}
			l.runtime.mu.Unlock()
			for _, app := range apps {
				l.runtime.warmProbe(app)
			}
		})
	}
	l.setRegistration(conn, registration)
	perftrace.SetProcessID(registration.ProcessID)
	l.log.Info("Local registered", "process_id", registration.ProcessID,
		"queue_id", registration.TaskOutput.QueueID, "queue_generation", registration.TaskOutput.QueueGeneration)
	var updates <-chan resource.SnapshotUpdate
	if probe, ok := l.runtime.router.probe.(resource.SnapshotUpdateSource); ok {
		reportCtx, cancel := context.WithCancel(l.ctx)
		defer cancel()
		updates, err = probe.SubscribeSnapshotUpdates(reportCtx)
		if err != nil {
			return err
		}
	}
	var lastEvent uint64
	for {
		select {
		case <-l.ctx.Done():
			return l.ctx.Err()
		case <-conn.Done():
			return conn.Err()
		case event, ok := <-conn.Events():
			if !ok {
				return conn.Err()
			}
			if event.EventSequence > lastEvent+1 {
				return errors.New("gap in Node state event sequence")
			}
			if event.EventSequence <= lastEvent {
				continue
			}
			lastEvent = event.EventSequence
			var state node.ProcessStateEvent
			if err := json.Unmarshal(event.Payload, &state); err != nil {
				return err
			}
			l.log.Info("Local process state", "process_id", state.ProcessID, "state", state.ProcessState, "reason", state.Reason)
		case update, ok := <-updates:
			if !ok {
				updates = nil
				continue
			}
			now, err := ipc.MonotonicRawNowNS()
			if err != nil || update.SampledAtMonotonicRawNS > now || now-update.SampledAtMonotonicRawNS > uint64(200*time.Millisecond) {
				continue
			}
			snapshot := update.Snapshot
			report := node.LoadReport{
				ProcessID: registration.ProcessID, NodeBootID: req.NodeBootID, Sequence: update.Sequence,
				SampledAtMonotonicRawNS: update.SampledAtMonotonicRawNS, CPUAvailableCores: snapshot.CPUAvailable,
				MemoryAvailableBytes: snapshot.MemoryAvailable, CPUResourceDomainIDs: snapshot.CPUResourceDomainIDs,
				MemoryResourceDomainIDs: snapshot.MemoryResourceDomainIDs, CgroupVersion: snapshot.CgroupVersion, CgroupPath: snapshot.CgroupPath,
			}
			var result node.LoadResult
			ctx, cancel := context.WithTimeout(l.ctx, 200*time.Millisecond)
			err = l.callNode(ctx, conn, "PROCESS_LOAD_REPORT", report, &result)
			cancel()
			if err != nil || result.Status == "UNKNOWN_PROCESS" {
				if err != nil {
					return err
				}
				return errors.New("Node no longer recognizes Local registration")
			}
		}
	}
}

// callNode 在 Node 连接上发起一次请求。
// 参数：ctx 为控制等待、取消和截止时间的上下文；conn 为本次会话使用的底层连接；method 为要调用的 RPC 方法名；input 为与当前请求类型对应的值；output 为与当前请求类型对应的值。
// 返回：操作失败原因，成功时为 nil。
func (l *localScheduler) callNode(ctx context.Context, conn *ipc.Conn, method string, input, output any) error {
	req, err := l.nodeID.NewNodeRequest(method, input)
	if err != nil {
		return err
	}
	return conn.CallNode(ctx, req, output)
}

// waitReconnect 等待下一次连接尝试或取消。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：等待结束且上下文仍可继续时为 true。
func waitReconnect(ctx context.Context) bool {
	timer := time.NewTimer(40 * time.Millisecond)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// SourcePendingCount reports the instantaneous FIFO depth for diagnostics.
// SourcePendingCount 统计等待发送到来源 lane 的任务。
// 返回：来源待处理队列当前的任务数。
func (r *Runtime) SourcePendingCount() int {
	if r.local == nil {
		return 0
	}
	r.local.mu.Lock()
	defer r.local.mu.Unlock()
	return len(r.local.pending)
}
