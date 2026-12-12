package node

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"math"
	"sort"
	"time"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/process"
	"triggerEngine/internal/queue"
)

type queueSession struct {
	conn             *ipc.Conn
	readable         queue.ReadableWatch
	input            queue.SubscriptionSnapshot
	registrySequence uint64
	held             map[string]*heldDelivery
	roundRobin       map[contract.FunctionIdentity]string
	writable         map[string]bool
	journalWritable  bool
	observed         map[string]uint64
	nextOrder        uint64
}

type heldDelivery struct {
	delivery  queue.Delivery
	nextRenew time.Time
	order     uint64
}

// attachQueue 连接 Queue 并建立调度所需的会话。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：队列连接及其会话状态；操作失败原因，成功时为 nil。
func (s *scheduler) attachQueue(ctx context.Context) (*queueSession, error) {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	if err := s.queue.Resume(ctx); queue.IsCode(err, queue.CodeQueueProcessUnavailable) ||
		queue.IsCode(err, queue.CodeRequestLedgerFull) {
		return nil, err
	}
	conn, err := s.queue.Connection(ctx)
	if err != nil {
		return nil, err
	}
	session := &queueSession{
		conn: conn, held: make(map[string]*heldDelivery),
		roundRobin: make(map[contract.FunctionIdentity]string), observed: make(map[string]uint64),
		writable: make(map[string]bool), journalWritable: true,
	}
	events := []string{queue.EventJournalWritable, queue.EventRequestLedgerWritable, queue.EventQueueStateChanged}
	if !queue.DirectReadable() {
		events = append(events, queue.EventReadable)
	}
	err = s.queue.Call(ctx, "SUBSCRIBE", queue.SubscribeRequest{
		QueueID: queue.TaskInputQueueID, SubscriberID: "node-input", Mode: queue.SubscriptionConsumer,
		EventMask: events,
	}, &session.input)
	if err != nil {
		return nil, err
	}
	var registry queue.RegistrySnapshot
	err = s.queue.Call(ctx, "SUBSCRIBE_REGISTRY_EVENTS", queue.RegistrySubscribeRequest{
		SubscriberID: "node-output-registry", WatcherRole: "NODE_TASK_WATCHER",
	}, &registry)
	if err != nil {
		return nil, err
	}
	session.registrySequence = registry.EventSequence
	s.mu.Lock()
	for _, output := range registry.Queues {
		if output.NodeBootID != s.bootID || output.ConfigDigest != s.digest ||
			output.OwnerProcessID != process.ID(s.bootID, output.PID, output.StartTicks) {
			s.mu.Unlock()
			return nil, fmt.Errorf("invalid restored Queue owner identity in %q", output.QueueID)
		}
		entry := s.processes[output.OwnerProcessID]
		if entry == nil {
			entry = &registration{state: StateNotReady}
			s.processes[output.OwnerProcessID] = entry
		}
		entry.output = output
		if output.QueueState == queue.QueueStateRetired {
			s.setState(output.OwnerProcessID, entry, StateDead, "QUEUE_RETIRED")
		} else if alive, err := process.Check(output.PID, output.StartTicks); (err == nil && !alive) || output.QueueState == queue.QueueStateRetiring {
			entry.exited = err == nil && !alive
			s.setState(output.OwnerProcessID, entry, StateDraining, ReasonTargetExited)
		} else if err != nil {
			s.setState(output.OwnerProcessID, entry, StateNotReady, "PROCESS_IDENTITY_UNAVAILABLE")
		}
	}
	s.input = queue.QueueDescriptor{
		QueueID: session.input.QueueID, NodeBootID: s.bootID, QueueGeneration: session.input.QueueGeneration,
		Capacity: session.input.Capacity, QueueState: session.input.QueueState, SubscriptionState: queue.SubscriptionStateSubscribed,
	}
	s.queueReady = true
	s.mu.Unlock()
	s.signal()
	return session, nil
}

// watchQueue 监督 Queue 会话并执行读取和路由。
// 参数：ctx 为控制等待、取消和截止时间的上下文；session 为当前已建立的队列会话。
func (s *scheduler) watchQueue(ctx context.Context, session *queueSession) {
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
	defer func() {
		if session != nil && session.readable.Close != nil {
			session.readable.Close()
		}
	}()
	for ctx.Err() == nil {
		if session == nil {
			attachCtx, cancel := context.WithTimeout(ctx, time.Second)
			next, err := s.attachQueue(attachCtx)
			cancel()
			if err != nil {
				_ = s.queue.Close()
				select {
				case <-ticker.C:
				case <-ctx.Done():
				}
				continue
			}
			session = next
		}
		connected := true
		if session.readable.Close == nil {
			setup, cancel := context.WithTimeout(ctx, time.Second)
			var err error
			session.readable, err = s.queue.WatchReadable(setup, ctx, session.input)
			cancel()
			connected = err == nil
			if err != nil {
				slog.Warn("Node readable subscription setup failed", "error", err)
			}
		}
		var needRead bool
		if connected {
			needRead, connected = s.waitQueue(ctx, session, ticker.C)
		}
		if connected {
			operation, cancel := context.WithTimeout(ctx, time.Second)
			watchErr := s.step(operation, session, needRead)
			cancel()
			if watchErr == nil {
				continue
			}
			slog.Warn("Node Queue Watcher will resubscribe", "error", watchErr)
		}
		s.mu.Lock()
		s.queueReady = false
		for id, entry := range s.processes {
			s.updateEligibility(id, entry, 0)
		}
		s.mu.Unlock()
		if session.readable.Close != nil {
			session.readable.Close()
		}
		_ = s.queue.Close()
		session = nil
	}
}

// waitQueue 等待 Queue 活动、调度时钟或取消。
// 参数：ctx 为控制等待、取消和截止时间的上下文；session 为当前已建立的队列会话；tick 为接收通道 <-chan time.Time。
// 返回：是否应尝试领取来源投递，以及当前 Queue 会话是否仍可继续。
func (s *scheduler) waitQueue(ctx context.Context, session *queueSession, tick <-chan time.Time) (bool, bool) {
	select {
	case <-ctx.Done():
		return false, false
	case <-session.conn.Done():
		return false, false
	case <-tick:
		return false, true
	case _, ok := <-session.readable.Wake:
		return ok, ok
	case <-s.wake:
		return true, true
	case envelope, ok := <-session.conn.Events():
		if !ok {
			return false, false
		}
		var event queue.QueueEvent
		if err := json.Unmarshal(envelope.Payload, &event); err != nil {
			return false, false
		}
		queue.TraceReadable("watcher", event)
		switch envelope.MessageType {
		case queue.EventWritable:
			session.writable[event.QueueID] = event.Writable
		case queue.EventJournalWritable:
			session.journalWritable = true
		case queue.EventSubscribed, queue.EventUnsubscribed, queue.EventQueueRetired, queue.EventQueueStateChanged:
			if envelope.QueueID != queue.TaskInputQueueID {
				// 用注册表事件序号过滤重复事件；序号跳跃时由上层重新建立会话。
				if envelope.EventSequence <= session.registrySequence {
					return false, true
				}
				if envelope.EventSequence != session.registrySequence+1 {
					return false, false
				}
				session.registrySequence = envelope.EventSequence
				s.applyRegistryEvent(event)
			}
		}
		return envelope.MessageType == queue.EventReadable || envelope.MessageType == queue.EventRequestLedgerWritable, true
	}
}

// applyRegistryEvent 将注册表事件归并到 Node 的队列视图。
// 参数：event 为待处理的事件。
func (s *scheduler) applyRegistryEvent(event queue.QueueEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for id, entry := range s.processes {
		if entry.output.QueueID != event.QueueID || entry.output.QueueGeneration != event.QueueGeneration {
			continue
		}
		entry.output.SubscriptionState = event.SubscriptionState
		if event.EventType == queue.EventQueueRetired {
			entry.output.QueueState = queue.QueueStateRetired
			if entry.state != StateDraining {
				// Queue recovered a retirement that Node had started before
				// losing its IPC connection.
				s.setState(id, entry, StateDead, "QUEUE_RETIRED")
			}
		}
		if now, err := ipc.MonotonicRawNowNS(); err == nil {
			s.updateEligibility(id, entry, now)
		}
		break
	}
}

// step 推进一轮输出观察、投递接收和路由。
// 参数：ctx 为控制等待、取消和截止时间的上下文；session 为当前已建立的队列会话；needRead 为是否成功、命中或满足该函数所述条件。
// 返回：操作失败原因，成功时为 nil。
func (s *scheduler) step(ctx context.Context, session *queueSession, needRead bool) error {
	s.queueMu.Lock()
	defer s.queueMu.Unlock()
	if err := s.observeOutputs(ctx, session); err != nil {
		return err
	}
	if needRead {
		if err := s.receive(ctx, session); err != nil {
			return err
		}
	}
	// 快照化已领取的投递，以便按顺序尝试路由并删除完成项。
	tasks := make([]*heldDelivery, 0, len(session.held))
	for _, task := range session.held {
		tasks = append(tasks, task)
	}
	sort.Slice(tasks, func(i, j int) bool { return tasks[i].order < tasks[j].order })
	for _, task := range tasks {
		settled, err := s.route(ctx, session, task)
		if err != nil {
			return err
		}
		if settled {
			delete(session.held, task.delivery.DeliveryID)
			needRead = true
		}
	}
	if needRead {
		return s.receive(ctx, session)
	}
	return nil
}

// observeOutputs 发现并跟踪可作为路由来源的输出队列。
// 参数：ctx 为控制等待、取消和截止时间的上下文；session 为当前已建立的队列会话。
// 返回：操作失败原因，成功时为 nil。
func (s *scheduler) observeOutputs(ctx context.Context, session *queueSession) error {
	s.mu.Lock()
	var outputs []queue.QueueDescriptor
	for _, entry := range s.processes {
		if entry.output.QueueState == queue.QueueStateActive && session.observed[entry.output.QueueID] != entry.output.QueueGeneration {
			outputs = append(outputs, entry.output)
		}
	}
	s.mu.Unlock()
	for _, output := range outputs {
		var snap queue.SubscriptionSnapshot
		err := s.queue.Call(ctx, "SUBSCRIBE", queue.SubscribeRequest{
			QueueID: output.QueueID, QueueGeneration: output.QueueGeneration, SubscriberID: "node-output-observer",
			Mode: queue.SubscriptionObserver, EventMask: []string{queue.EventWritable},
		}, &snap)
		if queue.IsCode(err, queue.CodeQueueRetired) {
			continue
		}
		if err != nil {
			return err
		}
		session.observed[output.QueueID] = output.QueueGeneration
		session.writable[output.QueueID] = snap.Writable
	}
	return nil
}

// receive 从可读的来源队列领取投递。
// 参数：ctx 为控制等待、取消和截止时间的上下文；session 为当前已建立的队列会话。
// 返回：操作失败原因，成功时为 nil。
func (s *scheduler) receive(ctx context.Context, session *queueSession) error {
	for session.readable.HasReady == nil || session.readable.HasReady() {
		req := queue.ReceiveRequest{
			QueueID: session.input.QueueID, QueueGeneration: session.input.QueueGeneration, SubscriptionID: session.input.SubscriptionID,
		}
		var delivery queue.Delivery
		err := s.queue.Call(ctx, "RECEIVE", req, &delivery)
		if queue.IsCode(err, queue.CodeQueueEmpty) || queue.IsCode(err, queue.CodeInflightLimitReached) {
			return nil
		}
		if err != nil {
			return err
		}
		perftrace.Mark("T11", queue.DeliveryTrace(delivery))
		ipc.Trace(slog.Default(), "Node Input received", "task_id", delivery.Task.TaskID, "session_id", delivery.Task.SessionID,
			"data_addr", delivery.Task.DataAddr, "delivery_id", delivery.DeliveryID, "queue_id", delivery.QueueID)
		session.nextOrder++
		session.held[delivery.DeliveryID] = &heldDelivery{delivery: delivery, order: session.nextOrder, nextRenew: time.Now().Add(renewAfter(delivery))}
	}
	return nil
}

// renewAfter 计算投递应再次续租的间隔。
// 参数：delivery 为queue.Delivery 值。
// 返回：在租约期间等待到下一次续租的时长。
func renewAfter(delivery queue.Delivery) time.Duration {
	return max(time.Millisecond, time.Duration(delivery.LeaseDurationMS)*time.Millisecond/3)
}

type candidate struct {
	output queue.QueueDescriptor
	score  float64
	report LoadReport
}

// candidates 按需求、进程状态和轮转游标筛选目标。
// 参数：task 为待处理的任务调用；requirement 为任务需要的资源条件；cursor 为上次成功选择的候选进程，用于轮转。
// 返回：一组 candidate。
func (s *scheduler) candidates(task queue.ForwardTask, requirement contract.ResourceSpec, cursor string) []candidate {
	trace := perftrace.Forward(task)
	now, err := ipc.MonotonicRawNowNS()
	if err != nil {
		return nil
	}
	perftrace.Detail("node.load_lock_request", trace)
	s.mu.Lock()
	defer s.mu.Unlock()
	perftrace.Detail("node.load_lock_acquired", trace)
	detailed := perftrace.Detailed()
	var visited, ready, source, stale, insufficient uint64
	var candidates []candidate
	for id, entry := range s.processes {
		report := entry.report
		if detailed {
			visited++
			if entry.state == StateReady {
				ready++
			}
			switch {
			case id == task.SourceProcessID:
				source++
			case entry.state != StateReady:
			case !freshReport(report, now):
				stale++
			case report.CPUAvailableCores < requirement.CPUCores || report.MemoryAvailableBytes < requirement.MemoryMB*config.MiB:
				insufficient++
			}
		}
		// | entry.state != StateReady|排除来源进程和不可路由目标，并用最新报告检查资源余量。
		if id == task.SourceProcessID || entry.state != StateReady || !freshReport(report, now) ||
			report.CPUAvailableCores < requirement.CPUCores || report.MemoryAvailableBytes < requirement.MemoryMB*config.MiB {
			continue
		}
		perftrace.Detail("node.score_start", trace)
		// 用可用资源相对需求的最紧张维度给候选评分。
		score := math.Inf(1)
		if requirement.CPUCores > 0 {
			score = report.CPUAvailableCores / requirement.CPUCores
		}
		if requirement.MemoryMB > 0 {
			score = min(score, float64(report.MemoryAvailableBytes)/float64(requirement.MemoryMB*config.MiB))
		}
		scoreTrace := trace
		scoreTrace.Number, scoreTrace.Process = score, id
		perftrace.Detail("node.score_end", scoreTrace)
		candidates = append(candidates, candidate{output: entry.output, score: score, report: report})
	}
	perftrace.Detail("node.sort_start", trace)
	sort.Slice(candidates, func(i, j int) bool {
		a, b := candidates[i], candidates[j]
		if a.score != b.score {
			return a.score > b.score
		}
		left, right := a.output.OwnerProcessID, b.output.OwnerProcessID
		if (left > cursor) != (right > cursor) {
			return left > cursor
		}
		return left < right
	})
	end := uint64(0)
	if detailed {
		end = perftrace.Now()
	}
	if detailed {
		trace.Value = visited
		perftrace.Save(end, "node.sort_end", trace)
		trace.Value, trace.Sequence, trace.Generation, trace.Attempt = ready, source, stale, uint32(insufficient)
		trace.Number = float64(len(candidates))
		perftrace.Save(end, "node.counts", trace)
		perftrace.Detail("node.load_lock_release", trace)
	}
	return candidates
}

// route 向候选目标转移当前持有的投递。
// 参数：ctx 为控制等待、取消和截止时间的上下文；session 为当前已建立的队列会话；held 为指向 heldDelivery 的引用。
// 返回：当前投递是否已处理及路由错误。
func (s *scheduler) route(ctx context.Context, session *queueSession, held *heldDelivery) (bool, error) {
	task := held.delivery.Task
	trace := queue.DeliveryTrace(held.delivery)
	perftrace.Detail("node.validate_start", trace)
	function := contract.FunctionIdentity{AppName: task.AppName, SOName: task.SOName, FuncName: task.FuncName}
	app := s.apps[task.AppName]
	reason, waitForSource := s.sourceRouteState(task.SourceProcessID)
	if reason != "" {
		return s.reject(ctx, held, reason)
	}
	if app == nil || task.TargetProcessID != "" {
		return s.reject(ctx, held, ReasonInvalidTask)
	}
	fn, ok := app.Functions[function]
	if !ok {
		return s.reject(ctx, held, ReasonInvalidTask)
	}
	perftrace.Detail("node.validate_end", trace)
	// 在继续等待目标容量之前延长来源投递的租约。
	if !time.Now().Before(held.nextRenew) {
		var lease queue.LeaseInfo
		err := s.queue.Call(ctx, "RENEW_LEASE", queue.RenewLeaseRequest{
			QueueID: held.delivery.QueueID, QueueGeneration: held.delivery.QueueGeneration, DeliveryID: held.delivery.DeliveryID,
		}, &lease)
		if err != nil {
			return deliveryGone(err), ignoreGone(err)
		}
		held.nextRenew = time.Now().Add(renewAfter(held.delivery))
	}
	if waitForSource || !session.journalWritable {
		return false, nil
	}
	perftrace.Mark("T12", trace)
	// 按候选顺序尝试转移；容量事件用于跳过当前不可写的目标。
	candidates := s.candidates(task, fn.Resource, session.roundRobin[function])
	perftrace.Mark("T13", trace)
	for _, target := range candidates {
		output := target.output
		trace.Process, trace.Queue, trace.Generation = output.OwnerProcessID, output.QueueID, output.QueueGeneration
		perftrace.Detail("node.output_check_start", trace)
		if writable, observed := session.writable[output.QueueID]; observed && !writable {
			continue
		}
		perftrace.Mark("T14", trace)
		ipc.Trace(slog.Default(), "Node target selected", "task_id", task.TaskID, "session_id", task.SessionID, "data_addr", task.DataAddr,
			"source_process_id", task.SourceProcessID, "target_process_id", output.OwnerProcessID, "score", target.score,
			"target_snapshot", target.report)
		var result queue.TransferResult
		err := s.queue.Call(ctx, "TRANSFER", queue.TransferRequest{
			SourceQueueID: held.delivery.QueueID, SourceQueueGeneration: held.delivery.QueueGeneration,
			SourceDeliveryID: held.delivery.DeliveryID, TargetQueueID: output.QueueID,
			TargetQueueGeneration: output.QueueGeneration, TargetProcessID: output.OwnerProcessID,
		}, &result)
		switch {
		case err == nil:
			if result.Status == queue.TransferCommitted {
				session.roundRobin[function] = output.OwnerProcessID
				ipc.Trace(slog.Default(), "Node Transfer confirmed", "task_id", task.TaskID, "session_id", task.SessionID,
					"source_process_id", task.SourceProcessID, "target_process_id", output.OwnerProcessID,
					"data_addr", task.DataAddr, "transfer_id", result.TransferID, "status", result.Status)
				slog.Info("Node transferred task", "task_id", task.TaskID, "session_id", task.SessionID,
					"source_process_id", task.SourceProcessID, "target_process_id", output.OwnerProcessID,
					"target_pid", output.PID, "data_addr", task.DataAddr,
					"source_delivery_id", held.delivery.DeliveryID, "source_attempt", held.delivery.Attempt)
			}
			return result.Status != queue.TransferInProgress, nil
		case queue.IsCode(err, queue.CodeQueueFull):
			session.writable[output.QueueID] = false
			continue
		case queue.IsCode(err, queue.CodeQueueRetired),
			queue.IsCode(err, queue.CodeQueueUnsubscribed), queue.IsCode(err, queue.CodeQueueGenerationMismatch):
			continue
		case queue.IsCode(err, queue.CodeTransferJournalFull):
			session.journalWritable = false
			return false, nil
		default:
			return deliveryGone(err), ignoreGone(err)
		}
	}
	return false, nil
}

// sourceRouteState 判断来源进程是否可路由或需等待注册。
// 参数：id 为当前记录或对象的标识。
// 返回：无法路由的原因及是否应等待来源重新登记。
func (s *scheduler) sourceRouteState(id string) (reason string, waitForRegistration bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	entry := s.processes[id]
	if entry == nil {
		if pid, startTicks, ok := process.ParseID(s.bootID, id); ok {
			if alive, err := process.Check(pid, startTicks); err == nil && !alive {
				return ReasonSourceExited, false
			}
		}
		return ReasonInvalidTask, false
	}
	if entry.exited {
		return ReasonSourceExited, false
	}
	if entry.state == StateDead || (entry.state == StateDraining && !time.Now().Before(entry.drainUntil)) {
		return ReasonUnregistered, false
	}
	return "", !entry.registered
}

// reject 结算无法继续路由的投递。
// 参数：ctx 为控制等待、取消和截止时间的上下文；held 为指向 heldDelivery 的引用；reason 为记录操作原因的说明。
// 返回：是否成功、命中或满足该函数所述条件；操作失败原因，成功时为 nil。
func (s *scheduler) reject(ctx context.Context, held *heldDelivery, reason string) (bool, error) {
	err := s.queue.Call(ctx, "REJECT", queue.RejectRequest{
		QueueID: held.delivery.QueueID, QueueGeneration: held.delivery.QueueGeneration,
		DeliveryID: held.delivery.DeliveryID, ReasonCode: reason,
	}, nil)
	return err == nil || deliveryGone(err), ignoreGone(err)
}

// deliveryGone 判断错误是否表示投递已失效。
// 参数：err 为当前操作返回的错误。
// 返回：是否成功、命中或满足该函数所述条件。
func deliveryGone(err error) bool {
	return queue.IsCode(err, queue.CodeDeliveryNotFound) || queue.IsCode(err, queue.CodeLeaseExpired) ||
		queue.IsCode(err, queue.CodeTransferExpired) || queue.IsCode(err, queue.CodeDeliveryStateConflict)
}

// ignoreGone 忽略已失效投递并保留其他错误。
// 参数：err 为当前操作返回的错误。
// 返回：操作失败原因，成功时为 nil。
func ignoreGone(err error) error {
	if deliveryGone(err) {
		return nil
	}
	return err
}
