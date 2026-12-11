package queue

import (
	"context"
	"log/slog"
	"time"
	"triggerEngine/internal/perftrace"

	"triggerEngine/internal/ipc"
)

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
		input, err := decodeQueuePayload[WriteRequest](req)
		if err != nil {
			return nil, err
		}
		result, err := storage.tryWriteInputCommitted(input, commit)
		if err == nil && !result.Duplicate {
			if ipc.HotPathDebug() {
				ipc.Trace(slog.Default(), "Queue Input written", "task_id", input.Task.TaskID, "session_id", input.Task.SessionID,
					"data_addr", input.Task.DataAddr, "source_process_id", input.Task.SourceProcessID,
					"queue_id", result.QueueID, "queue_generation", result.QueueGeneration, "accepted", result.Accepted)
			}
			subscriptions.publish(storage.input, TaskInputQueueID, EventReadable)
		}
		return result, err
	case "RECEIVE":
		input, err := decodeQueuePayload[ReceiveRequest](req)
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
		input, err := decodeQueuePayload[RenewLeaseRequest](req)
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
		input, err := decodeQueuePayload[AckRequest](req)
		if err != nil {
			return nil, err
		}
		if input.QueueID == TaskInputQueueID {
			return nil, queueError(CodeTransferRequired, "Task Input ACK requires Transfer")
		}
		result, err := s.settle(peer, input.QueueID, input.QueueGeneration, input.DeliveryID, "", now, commit)
		if err == nil && !result.Duplicate {
			if ipc.HotPathDebug() {
				ipc.Trace(slog.Default(), "Queue Output acknowledged", "delivery_id", result.DeliveryID,
					"queue_id", result.QueueID, "queue_generation", result.QueueGeneration, "final_state", result.FinalState)
			}
		}
		return result, err
	case "REJECT":
		input, err := decodeQueuePayload[RejectRequest](req)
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
		input, err := decodeQueuePayload[TransferRequest](req)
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
				if ipc.HotPathDebug() {
					ipc.Trace(slog.Default(), "Queue Transfer committed", "task_id", result.TaskID, "transfer_id", result.TransferID,
						"source_delivery_id", result.SourceDeliveryID, "target_process_id", input.TargetProcessID,
						"queue_id", result.TargetQueueID, "queue_generation", result.TargetQueueGeneration, "status", result.Status)
				}
				subscriptions.publish(lane, input.TargetQueueID, EventReadable)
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
		return subscriptions.subscribe(lane, input, peer)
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

func (s *queueService) subscriptionState(desc QueueDescriptor) QueueDescriptor {
	if s.subscriptions.hasConsumer(desc.QueueID) {
		desc.SubscriptionState = SubscriptionStateSubscribed
	}
	return desc
}

func (s *queueService) leaseLimits(id string) (uint64, uint64) {
	if id == TaskInputQueueID {
		lane := s.storage.cfg.TaskInput
		return lane.LeaseDurationMS, lane.MaxInflight
	}
	lane := s.storage.cfg.TaskOutput
	return lane.LeaseDurationMS, lane.MaxInflightPerProcess
}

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

func (s *queueService) unsubscribe(queueID, id string, peer *subscriptionPeer) {
	if s.subscriptions.remove(id, queueID, peer) && queueID != TaskInputQueueID {
		if lane := s.storage.outputs[queueID]; lane != nil {
			s.subscriptions.publish(lane, queueID, EventUnsubscribed)
		}
	}
}

func (s *queueService) notifyReady(lane *laneMemory, id string) {
	if queueSnapshot(lane).ReadyCount > 0 {
		s.subscriptions.publish(lane, id, EventReadable)
	}
}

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
				if err := s.sweep(); err != nil {
					s.fault = err
				}
			}
			s.mu.Unlock()
		}
	}
}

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
