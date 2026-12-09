package engine

import (
	"context"
	"encoding/json"
	"errors"
	"time"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/ipc"
	"triggerEngine/internal/node"
	"triggerEngine/internal/queue"
	"triggerEngine/internal/resource"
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
	for {
		l.mu.Lock()
		var item sourceItem
		if len(l.pending) != 0 {
			item = l.pending[0]
		}
		l.mu.Unlock()
		if item.size != 0 && snap.Writable && snap.AvailableSlots > 0 && snap.AvailableBytes >= item.size {
			req := queue.WriteRequest{QueueID: input.QueueID, QueueGeneration: input.QueueGeneration, Task: item.task}
			err := l.writeSource(req)
			if queue.IsCode(err, queue.CodeQueueProcessUnavailable) || queue.IsCode(err, queue.CodeRequestLedgerFull) {
				return &req
			}
			if queue.IsCode(err, queue.CodeQueueFull) {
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
		}
		select {
		case <-l.ctx.Done():
			return nil
		case <-conn.Done():
			return nil
		case <-l.sourceWake:
			if updated := l.infoSnapshot(); updated.TaskInput.QueueGeneration != input.QueueGeneration {
				return nil
			}
		case envelope, ok := <-conn.Events():
			if !ok {
				return nil
			}
			if envelope.QueueID != input.QueueID || envelope.QueueGeneration != input.QueueGeneration ||
				envelope.EventSequence <= snap.EventSequence {
				continue
			}
			if envelope.MessageType == queue.EventQueueStateChanged {
				return nil
			}
			if envelope.MessageType == queue.EventWritable {
				var event queue.QueueEvent
				if err := json.Unmarshal(envelope.Payload, &event); err != nil {
					return nil
				}
				snap.EventSequence, snap.Writable = event.EventSequence, event.Writable
				snap.AvailableSlots, snap.AvailableBytes = event.AvailableSlots, event.AvailableBytes
			}
		}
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
		l.log.Error("Source Pending task write failed", "task_id", req.Task.TaskID, "source_process_id", req.Task.SourceProcessID, "error", err)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if len(l.pending) == 0 || l.pending[0].task.TaskID != req.Task.TaskID {
		return
	}
	l.bytes -= l.pending[0].size
	l.pending[0] = sourceItem{}
	l.pending = l.pending[1:]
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
			if event.QueueID == snap.QueueID && event.QueueGeneration == snap.QueueGeneration && event.EventSequence > snap.EventSequence {
				snap.EventSequence = event.EventSequence
				switch event.MessageType {
				case queue.EventQueueStateChanged, queue.EventQueueRetired:
					return nil
				case queue.EventReadable:
					needRead = true
				}
			}
		}
	}
}

func (l *localScheduler) admitTarget(delivery queue.Delivery, targetID string, accepted map[string]queue.ForwardTask) targetSettlement {
	task := delivery.Task
	result := targetSettlement{delivery: delivery}
	if prior, exists := accepted[task.TaskID]; exists {
		if prior != task {
			result.reason = node.ReasonInvalidTask
		} else {
			result.terminal = true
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
	result.reason = l.runtime.router.admitCrossProcess(ctx, invocation, fn.FunctionInfo, app.Domain)
	if result.reason == "" {
		accepted[task.TaskID] = task
		result.terminal = true
		l.log.Info("Local admitted forwarded task", "task_id", task.TaskID, "session_id", task.SessionID,
			"source_process_id", task.SourceProcessID, "target_process_id", task.TargetProcessID, "data_addr", task.DataAddr)
	}
	return result
}

func (l *localScheduler) settleTarget(settlement targetSettlement) error {
	ctx, cancel := context.WithTimeout(l.ctx, time.Second)
	defer cancel()
	delivery := settlement.delivery
	if settlement.reason != "" {
		return l.target.Call(ctx, "REJECT", queue.RejectRequest{
			QueueID: delivery.QueueID, QueueGeneration: delivery.QueueGeneration, DeliveryID: delivery.DeliveryID,
			ReasonCode: settlement.reason,
		}, nil)
	}
	err := l.target.Call(ctx, "ACK", queue.AckRequest{
		QueueID: delivery.QueueID, QueueGeneration: delivery.QueueGeneration, DeliveryID: delivery.DeliveryID,
	}, nil)
	if err == nil {
		l.log.Info("Local acknowledged forwarded task", "task_id", delivery.Task.TaskID, "delivery_id", delivery.DeliveryID)
	}
	return err
}

func (r *router) admitCrossProcess(ctx context.Context, task contract.TaskInvocation, fn contract.FunctionInfo, domain config.Domain) string {
	snapshot, err := r.probe.Read(ctx, domain, fn)
	if err != nil || ctx.Err() != nil {
		return "RESOURCE_PROBE_FAILED"
	}
	dimension, err := resource.Evaluate(fn.Resource, snapshot)
	switch {
	case err != nil:
		return "RESOURCE_PROBE_FAILED"
	case dimension != "":
		return "RESOURCE_INSUFFICIENT"
	}
	switch r.pool.TryEnqueue(task) {
	case contract.EnqueueAccepted:
		return ""
	case contract.EnqueueNoCapacity:
		return "POOL_NO_CAPACITY"
	default:
		return "POOL_ERROR"
	}
}

func (l *localScheduler) close(ctx context.Context) error {
	defer func() {
		l.cancel()
		l.workers.Wait()
		_ = l.source.Close()
		_ = l.target.Close()
	}()
	for {
		l.mu.Lock()
		count := len(l.pending)
		l.mu.Unlock()
		if count == 0 {
			break
		}
		wake(l.sourceWake)
		select {
		case <-ctx.Done():
			l.log.Warn("PENDING_TASKS_REMAINING", "pending_tasks", count)
			return ctx.Err()
		case <-l.drained:
		}
	}
	l.mu.Lock()
	conn, info := l.nodeConn, l.info
	l.mu.Unlock()
	if conn != nil && info.ProcessID != "" {
		var result node.UnregisterResponse
		if err := l.callNode(ctx, conn, "UNREGISTER_PROCESS", node.UnregisterRequest{
			ProcessID: info.ProcessID, ReasonCode: node.ReasonNormalShutdown,
		}, &result); err != nil && !errors.Is(err, context.Canceled) {
			return err
		}
	}
	return nil
}
