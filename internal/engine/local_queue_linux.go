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
				if ipc.HotPathDebug() {
					var response *queue.Error
					if errors.As(err, &response) {
						l.log.Info("Source Pending waiting for Task Input capacity", "task_id", req.Task.TaskID,
							"request_id", response.RequestID)
					}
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

func (l *localScheduler) setSourceWritable(writable bool) {
	l.mu.Lock()
	l.sourceWritable = writable
	if !writable && len(l.pending) != 0 {
		completeSourceItem(&l.pending[0], nil)
	}
	l.mu.Unlock()
}

func (l *localScheduler) completeSourceAttempt(taskID string, err error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.pending) != 0 && l.pending[0].task.TaskID == taskID {
		completeSourceItem(&l.pending[0], err)
	}
}

func completeSourceItem(item *sourceItem, err error) {
	if item.firstResult != nil {
		item.firstResult <- err
		item.firstResult = nil
	}
}

func (l *localScheduler) writeSource(req queue.WriteRequest) error {
	ctx, cancel := context.WithTimeout(l.ctx, 500*time.Millisecond)
	defer cancel()
	var result queue.WriteResult
	return l.source.Call(ctx, "TRY_WRITE", req, &result)
}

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

func (l *localScheduler) watchTargets() {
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
		if err == nil {
			err = l.target.Call(ctx, "SUBSCRIBE", queue.SubscribeRequest{
				QueueID: output.QueueID, QueueGeneration: output.QueueGeneration,
				SubscriberID: info.ProcessID + ":target", Mode: queue.SubscriptionConsumer,
				EventMask: []string{queue.EventReadable, queue.EventQueueStateChanged, queue.EventRequestLedgerWritable},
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

func (l *localScheduler) targetSession(conn *ipc.Conn, info node.RegisterResponse, snap queue.SubscriptionSnapshot,
	accepted map[string]queue.ForwardTask,
) *targetSettlement {
	needRead := snap.ReadyCount > 0
	for {
		for needRead && l.ctx.Err() == nil {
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
			if ipc.HotPathDebug() {
				ipc.Trace(l.log, "Local Output received", "task_id", delivery.Task.TaskID, "session_id", delivery.Task.SessionID,
					"data_addr", delivery.Task.DataAddr, "delivery_id", delivery.DeliveryID, "queue_id", delivery.QueueID)
			}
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

func (l *localScheduler) admitTarget(delivery queue.Delivery, targetID string, accepted map[string]queue.ForwardTask) targetSettlement {
	task := delivery.Task
	result := targetSettlement{delivery: delivery}
	record := queue.DeliveryTrace(delivery)
	perftrace.Detail("target.validate_start", record)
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
		if ipc.HotPathDebug() {
			l.log.Info("Local admitted forwarded task", "task_id", task.TaskID, "session_id", task.SessionID,
				"source_process_id", task.SourceProcessID, "target_process_id", task.TargetProcessID, "data_addr", task.DataAddr)
		}
	} else {
		result.reason = reason
	}
	return result
}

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
		if ipc.HotPathDebug() {
			ipc.Trace(l.log, "Local Output ACK confirmed", "task_id", delivery.Task.TaskID, "session_id", delivery.Task.SessionID,
				"data_addr", delivery.Task.DataAddr, "delivery_id", delivery.DeliveryID, "queue_id", delivery.QueueID)
			l.log.Info("Local acknowledged forwarded task", "task_id", delivery.Task.TaskID, "delivery_id", delivery.DeliveryID)
		} else {
			ipc.Trace(l.log, "Local Output ACK confirmed", "task_id", delivery.Task.TaskID, "session_id", delivery.Task.SessionID,
				"func_name", delivery.Task.FuncName, "delivery_id", delivery.DeliveryID)
		}
	}
	return err
}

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
