package queue

import (
	"context"
	"log/slog"
	"time"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/ipc"
)

// dispatch 将 Queue RPC 分派给对应的存储或订阅操作。
// 参数：peer 为请求所属的客户端会话；req 为本次调用的请求；ticket 为账本受理请求后生成的提交凭证；now 为用于计算时效的当前时间。
// 返回：与当前请求类型对应的值；操作失败原因，成功时为 nil。
func (s *queueService) dispatch(peer *subscriptionPeer, req ipc.IncomingRequest, ticket ledgerTicket, now uint64) (any, error) {
	storage, subscriptions := s.storage, s.subscriptions
	commit := storage.commitLaneDecision(ticket, req.RequestID)
	switch req.MessageType {
	case "CREATE_TASK_OUTPUT":
		input, err := decodeQueuePayload[CreateTaskOutputRequest](req)
		if err != nil {
			return nil, err
		}
		result, err := storage.createTaskOutput(input)
		if err == nil {
			result = s.subscriptionState(result)
			subscriptions.publishRegistry(QueueEvent{
				QueueID: result.QueueID, QueueGeneration: result.QueueGeneration,
				EventType: EventQueueStateChanged, SubscriptionState: result.SubscriptionState,
			})
		}
		return result, err
	case "RETIRE_TASK_OUTPUT":
		input, err := decodeQueuePayload[RetireTaskOutputRequest](req)
		if err != nil {
			return nil, err
		}
		result, err := storage.retireTaskOutput(input)
		if err == nil {
			subscriptions.retire(result)
		}
		return result, err
	case "LIST_TASK_OUTPUTS":
		if _, err := decodeQueuePayload[struct{}](req); err != nil {
			return nil, err
		}
		results, err := storage.listTaskOutputs()
		for i := range results {
			results[i] = s.subscriptionState(results[i])
		}
		return results, err
	case "TRY_WRITE":
		input, err := taskPayload[WriteRequest](s, req)
		if err != nil {
			return nil, err
		}
		result, err := storage.tryWriteInputCommitted(input, commit)
		if err == nil && !result.Duplicate {
			ipc.Trace(slog.Default(), "Queue Input written", "task_id", input.Task.TaskID, "session_id", input.Task.SessionID,
				"data_addr", input.Task.DataAddr, "source_process_id", input.Task.SourceProcessID,
				"queue_id", result.QueueID, "queue_generation", result.QueueGeneration, "accepted", result.Accepted)
			s.notifyReady(storage.input, TaskInputQueueID)
		}
		return result, err
	case "RECEIVE":
		input, err := taskPayload[ReceiveRequest](s, req)
		if err != nil {
			return nil, err
		}
		lane, err := s.lane(input.QueueID, input.QueueGeneration, false)
		if err != nil {
			return nil, err
		}
		if input.SubscriptionID == "" {
			return nil, queueError(CodeSubscriptionRequired, "Receive requires SubscriptionID")
		}
		sub, err := subscriptions.consumer(input.QueueID, input.SubscriptionID, peer)
		if err != nil {
			return nil, err
		}
		duration, inflight := s.leaseLimits(input.QueueID)
		return lane.receiveCommitted(input.QueueID, sub.id, now, duration, inflight, commit)
	case "RENEW_LEASE":
		input, err := taskPayload[RenewLeaseRequest](s, req)
		if err != nil {
			return nil, err
		}
		lane, err := s.lane(input.QueueID, input.QueueGeneration, false)
		if err != nil {
			return nil, err
		}
		sub, err := subscriptions.consumer(input.QueueID, "", peer)
		if err != nil {
			return nil, err
		}
		duration, _ := s.leaseLimits(input.QueueID)
		return lane.renewLeaseCommitted(input.QueueID, input.DeliveryID, sub.id, now, duration, commit)
	case "ACK":
		input, err := taskPayload[AckRequest](s, req)
		if err != nil {
			return nil, err
		}
		if input.QueueID == TaskInputQueueID {
			return nil, queueError(CodeTransferRequired, "Task Input ACK requires Transfer")
		}
		result, err := s.settle(peer, input.QueueID, input.QueueGeneration, input.DeliveryID, "", now, commit)
		if err == nil && !result.Duplicate {
			ipc.Trace(slog.Default(), "Queue Output acknowledged", "delivery_id", result.DeliveryID,
				"queue_id", result.QueueID, "queue_generation", result.QueueGeneration, "final_state", result.FinalState)
		}
		return result, err
	case "REJECT":
		input, err := taskPayload[RejectRequest](s, req)
		if err != nil {
			return nil, err
		}
		if input.ReasonCode == "" {
			return nil, queueError(CodeInvalidArgument, "Reject requires a reason code")
		}
		result, err := s.settle(peer, input.QueueID, input.QueueGeneration, input.DeliveryID, input.ReasonCode, now, commit)
		if err == nil && !result.Duplicate {
			slog.Info("Queue delivery rejected", "queue_id", input.QueueID, "delivery_id", input.DeliveryID,
				"reason_code", input.ReasonCode, "reason_message", input.ReasonMessage)
		}
		return result, err
	case "TRANSFER":
		at := perftrace.Now()
		input, err := taskPayload[TransferRequest](s, req)
		if err != nil {
			return nil, err
		}
		sub, _ := subscriptions.consumer(TaskInputQueueID, "", peer)
		record := transferTrace(input)
		record.Request = req.RequestID
		perftrace.Save(at, "T16", record)
		result, err := storage.transferCommitted(input, sub.id, subscriptions.hasConsumer(input.TargetQueueID), now, ticket, record)
		if err == nil {
			if lane := storage.outputs[input.TargetQueueID]; result.Status == TransferCommitted && lane != nil {
				ipc.Trace(slog.Default(), "Queue Transfer committed", "task_id", result.TaskID, "transfer_id", result.TransferID,
					"source_delivery_id", result.SourceDeliveryID, "target_process_id", input.TargetProcessID,
					"queue_id", result.TargetQueueID, "queue_generation", result.TargetQueueGeneration, "status", result.Status)
				s.notifyReady(lane, input.TargetQueueID)
			}
			s.notifyReady(storage.input, TaskInputQueueID)
		}
		return result, err
	case "SUBSCRIBE":
		input, err := decodeQueuePayload[SubscribeRequest](req)
		if err != nil {
			return nil, err
		}
		lane, err := s.lane(input.QueueID, input.QueueGeneration, input.Mode == SubscriptionConsumer)
		if err != nil {
			return nil, err
		}
		result, err := subscriptions.subscribe(lane, input, peer)
		if err == nil && input.Mode == SubscriptionConsumer && lane.layout.binaryTasks {
			lane.setSharedConsumer(result.SubscriptionID)
		}
		return result, err
	case "UNSUBSCRIBE":
		input, err := decodeQueuePayload[UnsubscribeRequest](req)
		if err != nil {
			return nil, err
		}
		if input.QueueID == "" || input.SubscriptionID == "" {
			return nil, queueError(CodeInvalidArgument, "Unsubscribe requires QueueID and SubscriptionID")
		}
		s.unsubscribe(input.QueueID, input.SubscriptionID, peer)
	case "SUBSCRIBE_REGISTRY_EVENTS":
		input, err := decodeQueuePayload[RegistrySubscribeRequest](req)
		if err != nil {
			return nil, err
		}
		outputs, err := storage.listTaskOutputs()
		if err != nil {
			return nil, err
		}
		return subscriptions.subscribeRegistry(input, peer, outputs)
	case "UNSUBSCRIBE_REGISTRY_EVENTS":
		input, err := decodeQueuePayload[RegistryUnsubscribeRequest](req)
		if err != nil {
			return nil, err
		}
		if input.SubscriptionID == "" {
			return nil, queueError(CodeInvalidArgument, "registry Unsubscribe requires SubscriptionID")
		}
		subscriptions.remove(input.SubscriptionID, "", peer)
	default:
		return nil, queueError(CodeInvalidArgument, "unknown Queue operation")
	}
	return struct{}{}, nil
}

// subscriptionState 读取用于建立订阅的队列状态。
// 参数：desc 为QueueDescriptor 值。
// 返回：QueueDescriptor 值。
func (s *queueService) subscriptionState(desc QueueDescriptor) QueueDescriptor {
	if s.subscriptions.hasConsumer(desc.QueueID) {
		desc.SubscriptionState = SubscriptionStateSubscribed
	}
	return desc
}

// leaseLimits 取得 lane 的租约限制。
// 参数：id 为当前记录或对象的标识。
// 返回：该操作所述的数值；该操作所述的数值。
func (s *queueService) leaseLimits(id string) (uint64, uint64) {
	if id == TaskInputQueueID {
		lane := s.storage.cfg.TaskInput
		return lane.LeaseDurationMS, lane.MaxInflight
	}
	lane := s.storage.cfg.TaskOutput
	return lane.LeaseDurationMS, lane.MaxInflightPerProcess
}

// settle 结算投递并通知相关订阅。
// 参数：peer 为请求所属的客户端会话；id 为当前记录或对象的标识；generation 为用于区分队列实例复用的代际；deliveryID 为包含队列代际、槽位序号和尝试号的投递标识；reason 为记录操作原因的说明；now 为用于计算时效的当前时间；commit 为laneCommit 值。
// 返回：SettlementResult 值；操作失败原因，成功时为 nil。
func (s *queueService) settle(peer *subscriptionPeer, id string, generation uint64, deliveryID, reason string, now uint64, commit laneCommit) (SettlementResult, error) {
	lane, err := s.lane(id, generation, false)
	if err != nil {
		return SettlementResult{}, err
	}
	sub, err := s.subscriptions.consumer(id, "", peer)
	if err != nil {
		return SettlementResult{}, err
	}
	result, err := lane.settleCommitted(id, deliveryID, sub.id, now, reason, commit)
	if err == nil && !result.Duplicate {
		s.notifyReady(lane, id)
	}
	return result, err
}

// unsubscribe 解除当前订阅。
// 参数：queueID 为队列的逻辑标识；id 为当前记录或对象的标识；peer 为请求所属的客户端会话。
func (s *queueService) unsubscribe(queueID, id string, peer *subscriptionPeer) {
	if !s.subscriptions.remove(id, queueID, peer) {
		return
	}
	lane := s.storage.outputs[queueID]
	if queueID == TaskInputQueueID {
		lane = s.storage.input
	}
	if lane != nil && lane.layout.binaryTasks {
		lane.setSharedConsumer("")
	}
	if lane != nil && queueID != TaskInputQueueID {
		s.subscriptions.publish(lane, queueID, EventUnsubscribed)
	}
}

// notifyReady 向订阅者通知队列就绪。
// 参数：lane 为正在访问的共享内存队列；id 为当前记录或对象的标识。
func (s *queueService) notifyReady(lane *laneMemory, id string) {
	if queueSnapshot(lane).ReadyCount > 0 {
		s.storage.markReadable(lane)
		if !DirectReadable() {
			s.subscriptions.publish(lane, id, EventReadable)
		}
	}
}

// maintain 周期维护队列状态直到取消。
// 参数：ctx 为控制等待、取消和截止时间的上下文。
func (s *queueService) maintain(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			s.mu.Lock()
			if s.fault == nil {
				if err := s.storage.withSharedTransaction(ctx, s.sweep); err != nil && ctx.Err() == nil {
					s.fault = err
				}
			}
			s.mu.Unlock()
		}
	}
}

// sweep 执行一次到期清理和回收扫描。
// 返回：操作失败原因，成功时为 nil。
func (s *queueService) sweep() error {
	now, err := ipc.MonotonicNowNS()
	if err != nil {
		return err
	}
	raw, err := ipc.MonotonicRawNowNS()
	if err != nil {
		return err
	}
	if s.storage.ledger.expireClients(raw) {
		s.subscriptions.publish(s.storage.input, TaskInputQueueID, EventRequestLedgerWritable)
	}
	s.expireDeliveries(s.storage.input, TaskInputQueueID, now)
	for id, lane := range s.storage.outputs {
		s.expireDeliveries(lane, id, now)
	}
	return s.reclaim()
}

// expireDeliveries 处理已过期的投递。
// 参数：lane 为正在访问的共享内存队列；id 为当前记录或对象的标识；now 为用于计算时效的当前时间。
func (s *queueService) expireDeliveries(lane *laneMemory, id string, now uint64) {
	changed := false
	for index := uint32(0); index < lane.layout.capacity; index++ {
		row, _ := lane.slot(index)
		changed = expireLease(row, now) || changed
	}
	if changed {
		s.notifyReady(lane, id)
	}
}

// reclaim 执行服务侧队列资源回收。
// 返回：操作失败原因，成功时为 nil。
func (s *queueService) reclaim() error {
	before := make(map[string]uint32, len(s.storage.outputs)+1)
	before[TaskInputQueueID] = queueSnapshot(s.storage.input).AvailableSlots
	for id, lane := range s.storage.outputs {
		before[id] = queueSnapshot(lane).AvailableSlots
	}
	journalWritable, err := s.storage.reclaim()
	if err != nil {
		return err
	}
	if journalWritable {
		s.subscriptions.publish(s.storage.input, TaskInputQueueID, EventJournalWritable)
	}
	for id, count := range before {
		lane := s.storage.outputs[id]
		if id == TaskInputQueueID {
			lane = s.storage.input
		}
		if count < queueSnapshot(lane).AvailableSlots {
			s.subscriptions.publish(lane, id, EventWritable)
		}
	}
	return nil
}

// taskPayload reuses the already typed shared call. The encoded form is
// retained for the same ledger fingerprint and replay as RPC.
func taskPayload[T any](s *queueService, req ipc.IncomingRequest) (T, error) {
	if payload, ok := s.sharedPayload.(T); ok {
		return payload, nil
	}
	return decodeQueuePayload[T](req)
}
