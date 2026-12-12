package engine

import (
	"context"
	"encoding/json"
	"errors"
	"time"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/node"
	"triggerEngine/internal/queue"
)

// flushSources 持续把待提交任务写入来源 lane。
func (l *localScheduler) flushSources() {
	var unknown *queue.WriteRequest
	for l.ctx.Err() == nil {
		info := l.infoSnapshot()
		if info.ProcessID == "" {
			select {
			case <-l.ctx.Done():
			case <-l.sourceWake:
			}
			continue
		}
		// 重新连接后先重试结果未知的提交，避免后续待处理项越过队首。
		if unknown != nil {
			err := l.writeSource(*unknown)
			if queue.IsCode(err, queue.CodeQueueProcessUnavailable) || queue.IsCode(err, queue.CodeRequestLedgerFull) {
				if !waitReconnect(l.ctx) {
					return
				}
				continue
			}
			l.finishSource(*unknown, err)
			unknown = nil
		}
		ctx, cancel := context.WithTimeout(l.ctx, time.Second)
		_ = l.source.Resume(ctx)
		conn, err := l.source.Connection(ctx)
		var snap queue.SubscriptionSnapshot
		if err == nil {
			err = l.source.Call(ctx, "SUBSCRIBE", queue.SubscribeRequest{
				QueueID: info.TaskInput.QueueID, QueueGeneration: info.TaskInput.QueueGeneration,
				SubscriberID: info.ProcessID + ":source", Mode: queue.SubscriptionObserver,
				EventMask: []string{queue.EventWritable, queue.EventRequestLedgerWritable, queue.EventQueueStateChanged},
			}, &snap)
		}
		cancel()
		if err == nil {
			unknown = l.sourceSession(conn, info.TaskInput, snap)
		}
		_ = l.source.Close()
		if !waitReconnect(l.ctx) {
			return
		}
	}
}

// sourceSession 建立来源 lane 的提交会话。
// 参数：conn 为本次会话使用的底层连接；input 为queue.QueueDescriptor 值；snap 为queue.SubscriptionSnapshot 值。
// 返回：指向 queue.WriteRequest 的引用。
func (l *localScheduler) sourceSession(conn *ipc.Conn, input queue.QueueDescriptor, snap queue.SubscriptionSnapshot) *queue.WriteRequest {
	defer l.setSourceWritable(false)
	var ledgerBlocked *queue.WriteRequest

	for {
		l.setSourceWritable(snap.Writable)
		l.mu.Lock()
		var item sourceItem
		if len(l.pending) != 0 {
			item = l.pending[0]
		}
		l.mu.Unlock()
		// 同时检查本地待提交项、账本背压和队列容量提示；最终是否写入由 Queue 决定。
		if item.size != 0 && ledgerBlocked == nil && snap.Writable && snap.AvailableSlots > 0 && snap.AvailableBytes >= item.size {
			perftrace.Detail("pending.taken", perftrace.Forward(item.task))
			req := queue.WriteRequest{QueueID: input.QueueID, QueueGeneration: input.QueueGeneration, Task: item.task}
			err := l.writeSource(req)
			if queue.IsCode(err, queue.CodeQueueProcessUnavailable) {
				l.completeSourceAttempt(req.Task.TaskID, nil)
				return &req
			}
			if queue.IsCode(err, queue.CodeRequestLedgerFull) {
				l.completeSourceAttempt(req.Task.TaskID, nil)
				ledgerBlocked = &req
			} else if queue.IsCode(err, queue.CodeQueueFull) {
				var response *queue.Error
				if errors.As(err, &response) {
					l.log.Info("Source Pending waiting for Task Input capacity", "task_id", req.Task.TaskID,
						"request_id", response.RequestID)
				}
				l.completeSourceAttempt(req.Task.TaskID, nil)
				snap.Writable = false
			} else {
				l.finishSource(req, err)
				if snap.AvailableSlots > 0 {
					bytesPerSlot := snap.AvailableBytes / uint64(snap.AvailableSlots)
					snap.AvailableSlots--
					snap.AvailableBytes -= bytesPerSlot
					snap.Writable = snap.AvailableSlots > 0
				}
				continue
			}
		} else if item.firstResult != nil {
			l.completeSourceAttempt(item.task.TaskID, nil)
		}
		select {
		case <-l.ctx.Done():
			return ledgerBlocked
		case <-conn.Done():
			return ledgerBlocked
		case <-l.sourceWake:
			if updated := l.infoSnapshot(); updated.TaskInput.QueueGeneration != input.QueueGeneration {
				return ledgerBlocked
			}
		case envelope, ok := <-conn.Events():
			if !ok {
				return ledgerBlocked
			}
			var event queue.QueueEvent
			if err := json.Unmarshal(envelope.Payload, &event); err != nil {
				return ledgerBlocked
			}
			// 订阅快照无法接续该事件时结束会话，由外层重新订阅恢复视图。
			if !snap.ApplyEvent(event) {
				continue
			}
			switch event.EventType {
			case queue.EventQueueStateChanged, queue.EventQueueRetired:
				return ledgerBlocked
			case queue.EventRequestLedgerWritable:
				ledgerBlocked = nil
			}
		}
	}
}

// setSourceWritable 更新来源侧可写状态。
// 参数：writable 为来源队列当前是否有写入空间。
func (l *localScheduler) setSourceWritable(writable bool) {
	l.mu.Lock()
	l.sourceWritable = writable
	if !writable && len(l.pending) != 0 {
		completeSourceItem(&l.pending[0], nil)
	}
	l.mu.Unlock()
}

// completeSourceAttempt 完成本次来源写入尝试并推进队列状态。
// 参数：taskID 为任务唯一标识；err 为当前操作返回的错误。
func (l *localScheduler) completeSourceAttempt(taskID string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.pending) != 0 && l.pending[0].task.TaskID == taskID {
		completeSourceItem(&l.pending[0], err)
	}
}

// completeSourceItem 结束一个来源待处理项。
// 参数：item 为待处理队列中的当前条目；err 为当前操作返回的错误。
func completeSourceItem(item *sourceItem, err error) {
	if item.firstResult != nil {
		item.firstResult <- err
		item.firstResult = nil
	}
}

// writeSource 向来源 lane 提交任务。
// 参数：req 为本次调用的请求。
// 返回：操作失败原因，成功时为 nil。
func (l *localScheduler) writeSource(req queue.WriteRequest) error {
	ctx, cancel := context.WithTimeout(l.ctx, 500*time.Millisecond)
	defer cancel()
	var result queue.WriteResult
	return l.source.Call(ctx, "TRY_WRITE", req, &result)
}

// finishSource 收尾来源侧任务的处理状态。
// 参数：req 为本次调用的请求；err 为当前操作返回的错误。
func (l *localScheduler) finishSource(req queue.WriteRequest, err error) {
	if queue.IsCode(err, queue.CodeQueueFull) {
		return
	}
	if err != nil {
		message := "Source Pending task write failed"
		if queue.IsCode(err, queue.CodeRequestExpired) {
			message = "SUBMIT_OUTCOME_UNKNOWN"
		}
		var rpc *queue.Error
		requestID := ""
		if errors.As(err, &rpc) {
			requestID = rpc.RequestID
		}
		l.log.Error(message, "task_id", req.Task.TaskID, "source_process_id", req.Task.SourceProcessID, "request_id", requestID, "error", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.pending) == 0 || l.pending[0].task.TaskID != req.Task.TaskID {
		return
	}
	if err != nil && !queue.IsCode(err, queue.CodeRequestExpired) {
		completeSourceItem(&l.pending[0], apiError(contract.ErrInternal, "TryWrite task_id=%s: %v", req.Task.TaskID, err))
	} else {
		completeSourceItem(&l.pending[0], nil)
	}
	l.bytes -= l.pending[0].size
	l.pending[0] = sourceItem{}
	l.pending = l.pending[1:]
	record := perftrace.Forward(req.Task)
	record.Value = uint64(len(l.pending))
	perftrace.Detail("pending.removed", record)
	if len(l.pending) == 0 {
		l.pending = nil
		wake(l.drained)
	}
}

type targetSettlement struct {
	delivery queue.Delivery
	reason   string
	terminal bool
}

// watchTargets 监听目标 lane 上的可读事件并消费任务。
func (l *localScheduler) watchTargets() {
	// 按任务标识记住已经入池的转发任务，重连重投时据此去重。
	accepted := make(map[string]queue.ForwardTask)
	var pending *targetSettlement
	var priorOutput queue.QueueDescriptor
	for l.ctx.Err() == nil {
		info := l.infoSnapshot()
		if info.ProcessID == "" {
			select {
			case <-l.ctx.Done():
			case <-l.targetWake:
			}
			continue
		}
		output := info.TaskOutput
		if priorOutput.QueueID != "" && (priorOutput.QueueID != output.QueueID || priorOutput.QueueGeneration != output.QueueGeneration) {
			clear(accepted)
		}
		priorOutput = output
		if pending != nil {
			err := l.settleTarget(*pending)
			if queue.IsCode(err, queue.CodeQueueProcessUnavailable) || queue.IsCode(err, queue.CodeRequestLedgerFull) {
				if !waitReconnect(l.ctx) {
					return
				}
				continue
			}
			if err == nil && pending.terminal {
				delete(accepted, pending.delivery.Task.TaskID)
			}
			pending = nil
		}
		ctx, cancel := context.WithTimeout(l.ctx, time.Second)
		_ = l.target.Resume(ctx)
		conn, err := l.target.Connection(ctx)
		var snap queue.SubscriptionSnapshot
		events := []string{queue.EventQueueStateChanged, queue.EventRequestLedgerWritable}
		if !queue.DirectReadable() {
			events = append(events, queue.EventReadable)
		}
		if err == nil {
			err = l.target.Call(ctx, "SUBSCRIBE", queue.SubscribeRequest{
				QueueID: output.QueueID, QueueGeneration: output.QueueGeneration,
				SubscriberID: info.ProcessID + ":target", Mode: queue.SubscriptionConsumer,
				EventMask: events,
			}, &snap)
		}
		cancel()
		if err == nil {
			pending = l.targetSession(conn, info, snap, accepted)
		} else if queue.IsCode(err, queue.CodeQueueRetired) {
			clear(accepted)
		}
		_ = l.target.Close()
		if !waitReconnect(l.ctx) {
			return
		}
	}
}

// targetSession 建立目标 lane 的消费会话。
// 参数：conn 为本次会话使用的底层连接；info 为node.RegisterResponse 值；snap 为queue.SubscriptionSnapshot 值；accepted 为按任务标识保存的已入池任务记录。
// 返回：指向 targetSettlement 的引用。
func (l *localScheduler) targetSession(conn *ipc.Conn, info node.RegisterResponse, snap queue.SubscriptionSnapshot,
	accepted map[string]queue.ForwardTask,
) *targetSettlement {
	setup, cancel := context.WithTimeout(l.ctx, time.Second)
	readable, err := l.target.WatchReadable(setup, l.ctx, snap)
	cancel()
	if err != nil {
		l.log.Warn("Local readable subscription setup failed", "error", err)
		return nil
	}
	defer readable.Close()
	needRead := snap.ReadyCount > 0
	for {
		for needRead && l.ctx.Err() == nil && readable.HasReady() {
			var delivery queue.Delivery
			ctx, cancel := context.WithTimeout(l.ctx, time.Second)
			err := l.target.Call(ctx, "RECEIVE", queue.ReceiveRequest{
				QueueID: snap.QueueID, QueueGeneration: snap.QueueGeneration, SubscriptionID: snap.SubscriptionID,
			}, &delivery)
			cancel()
			if queue.IsCode(err, queue.CodeQueueEmpty) || queue.IsCode(err, queue.CodeInflightLimitReached) {
				needRead = false
				break
			}
			if err != nil {
				return nil
			}
			record := queue.DeliveryTrace(delivery)
			record.Process = info.ProcessID
			perftrace.Mark("T19", record)
			ipc.Trace(l.log, "Local Output received", "task_id", delivery.Task.TaskID, "session_id", delivery.Task.SessionID,
				"data_addr", delivery.Task.DataAddr, "delivery_id", delivery.DeliveryID, "queue_id", delivery.QueueID)
			settlement := l.admitTarget(delivery, info.ProcessID, accepted)
			if err := l.settleTarget(settlement); err != nil {
				if queue.IsCode(err, queue.CodeQueueProcessUnavailable) || queue.IsCode(err, queue.CodeRequestLedgerFull) {
					return &settlement
				}
				if !queue.IsCode(err, queue.CodeLeaseExpired) && !queue.IsCode(err, queue.CodeDeliveryNotFound) {
					return nil
				}
			} else if settlement.terminal {
				delete(accepted, delivery.Task.TaskID)
			}
		}
		select {
		case <-l.ctx.Done():
			return nil
		case <-conn.Done():
			return nil
		case _, ok := <-readable.Wake:
			if !ok {
				return nil
			}
			needRead = true
		case <-l.targetWake:
			if newInfo := l.infoSnapshot(); newInfo.TaskOutput.QueueGeneration != snap.QueueGeneration {
				return nil
			}
		case event, ok := <-conn.Events():
			if !ok {
				return nil
			}
			var update queue.QueueEvent
			if err := json.Unmarshal(event.Payload, &update); err != nil {
				return nil
			}
			queue.TraceReadable("watcher", update)
			if !snap.ApplyEvent(update) {
				continue
			}
			switch update.EventType {
			case queue.EventQueueStateChanged, queue.EventQueueRetired:
				return nil
			default:
				needRead = snap.ReadyCount > 0
			}
		}
	}
}

// admitTarget 尝试将收到的目标任务交给本地池。
// 参数：delivery 为 Queue 领取响应，包含转发任务和当前租约；targetID 为目标对象或业务进程的标识；accepted 为按任务标识保存的已入池任务记录。
// 返回：原投递、是否按已受理结算及拒绝原因，供调用方发送 ACK 或 REJECT。
func (l *localScheduler) admitTarget(delivery queue.Delivery, targetID string, accepted map[string]queue.ForwardTask) targetSettlement {
	task := delivery.Task
	result := targetSettlement{delivery: delivery}
	record := queue.DeliveryTrace(delivery)
	perftrace.Detail("target.validate_start", record)
	// 对同标识的投递检查内容；内容相同则只做结算，冲突则拒绝。
	if prior, exists := accepted[task.TaskID]; exists {
		if prior != task {
			result.reason = node.ReasonInvalidTask
		} else {
			result.terminal = true
			l.log.Info("Local suppressed duplicate task admission", "task_id", task.TaskID, "delivery_id", delivery.DeliveryID,
				"attempt", delivery.Attempt)
		}
		return result
	}
	l.runtime.mu.Lock()
	app := l.runtime.apps[task.AppName]
	l.runtime.mu.Unlock()
	if app == nil || task.TargetProcessID != targetID || task.SourceProcessID == targetID || task.TaskID == "" ||
		task.DataAddr == "" || task.SessionID == "" {
		result.reason = node.ReasonInvalidTask
		return result
	}
	fn, ok := app.Functions[contract.FunctionIdentity{AppName: task.AppName, SOName: task.SOName, FuncName: task.FuncName}]
	if !ok {
		result.reason = node.ReasonInvalidTask
		return result
	}
	// 只用租约的一部分进行资源检查和入池，为结算保留时间。
	timeout := min(200*time.Millisecond, time.Duration(delivery.LeaseDurationMS)*time.Millisecond/2)
	ctx, cancel := context.WithTimeout(l.ctx, timeout)
	defer cancel()
	invocation := contract.TaskInvocation{
		TaskID: task.TaskID, AppName: task.AppName, SOName: task.SOName,
		FuncName: task.FuncName, SessionID: task.SessionID, DataAddr: task.DataAddr,
	}
	perftrace.Detail("target.validate_end", record)
	reason, _, _, _ := l.runtime.router.admit(ctx, invocation, fn.FunctionInfo, app.Domain, "target")
	if reason == "TASK_ACCEPTED" {
		accepted[task.TaskID] = task
		perftrace.Detail("target.active", record)
		result.terminal = true
		l.log.Info("Local admitted forwarded task", "task_id", task.TaskID, "session_id", task.SessionID,
			"source_process_id", task.SourceProcessID, "target_process_id", task.TargetProcessID, "data_addr", task.DataAddr)
	} else {
		result.reason = reason
	}
	return result
}

// settleTarget 将目标任务的处理结果确认给 Queue。
// 参数：settlement 为targetSettlement 值。
// 返回：操作失败原因，成功时为 nil。
func (l *localScheduler) settleTarget(settlement targetSettlement) error {
	ctx, cancel := context.WithTimeout(l.ctx, time.Second)
	defer cancel()
	delivery := settlement.delivery
	if settlement.reason != "" {
		err := l.target.Call(ctx, "REJECT", queue.RejectRequest{
			QueueID: delivery.QueueID, QueueGeneration: delivery.QueueGeneration, DeliveryID: delivery.DeliveryID,
			ReasonCode: settlement.reason,
		}, nil)
		if err == nil {
			l.log.Info("Local rejected forwarded task", "task_id", delivery.Task.TaskID, "session_id", delivery.Task.SessionID,
				"delivery_id", delivery.DeliveryID, "reason", settlement.reason)
		}
		return err
	}
	err := l.target.Call(ctx, "ACK", queue.AckRequest{
		QueueID: delivery.QueueID, QueueGeneration: delivery.QueueGeneration, DeliveryID: delivery.DeliveryID,
	}, nil)
	if err == nil {
		ipc.Trace(l.log, "Local Output ACK confirmed", "task_id", delivery.Task.TaskID, "session_id", delivery.Task.SessionID,
			"data_addr", delivery.Task.DataAddr, "delivery_id", delivery.DeliveryID, "queue_id", delivery.QueueID)
		l.log.Info("Local acknowledged forwarded task", "task_id", delivery.Task.TaskID, "delivery_id", delivery.DeliveryID,
			"queue_id", delivery.QueueID, "final_state", "ACKED")
	}
	return err
}

// close 停止本地调度并释放连接。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：操作失败原因，成功时为 nil。
func (l *localScheduler) close(ctx context.Context) error {
	defer func() {
		l.cancel()
		l.workers.Wait()
		_ = l.source.Close()
		_ = l.target.Close()
	}()

	flush := ctx
	if deadline, ok := ctx.Deadline(); ok {
		reserve := min(250*time.Millisecond, max(0, time.Until(deadline)/4))
		var cancel context.CancelFunc
		flush, cancel = context.WithDeadline(ctx, deadline.Add(-reserve))
		defer cancel()
	}
	// 先尝试排空来源待提交项，再用剩余关闭时间向 Node 注销。
	flushErr := l.waitForSourceDrain(flush)
	l.mu.Lock()
	conn, info := l.nodeConn, l.info
	l.mu.Unlock()
	if conn == nil || info.ProcessID == "" {
		return flushErr
	}
	var result node.UnregisterResponse
	err := l.callNode(ctx, conn, "UNREGISTER_PROCESS", node.UnregisterRequest{
		ProcessID: info.ProcessID, ReasonCode: node.ReasonNormalShutdown,
	}, &result)
	return errors.Join(flushErr, err)
}

// waitForSourceDrain 等待来源侧的未完成提交排空。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
// 返回：操作失败原因，成功时为 nil。
func (l *localScheduler) waitForSourceDrain(ctx context.Context) error {
	for {
		l.mu.Lock()
		count := len(l.pending)
		l.mu.Unlock()
		if count == 0 {
			return nil
		}
		wake(l.sourceWake)
		select {
		case <-ctx.Done():
			l.log.Warn("PENDING_TASKS_REMAINING", "pending_tasks", count)
			return ctx.Err()
		case <-l.drained:
		}
	}
}
