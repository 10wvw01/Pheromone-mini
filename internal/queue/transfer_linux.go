package queue

import (
	"encoding/binary"
	"encoding/json"
	"hash/crc32"
	"math"
	"triggerEngine/internal/perftrace"
)

func (s *queueStorage) transfer(req TransferRequest, sourceSubscription string, targetSubscribed bool, now uint64) (TransferResult, error) {
	return s.transferCommitted(req, sourceSubscription, targetSubscribed, now, ledgerTicket{}, perftrace.Record{})
}

func (s *queueStorage) transferCommitted(req TransferRequest, sourceSubscription string, targetSubscribed bool, now uint64, ticket ledgerTicket, trace perftrace.Record) (TransferResult, error) {
	perftrace.Detail("transfer.storage_lock_request", trace)
	s.mu.Lock()
	perftrace.Detail("transfer.storage_lock_acquired", trace)
	perftrace.Detail("transfer.validate_start", trace)
	defer s.mu.Unlock()

	if req.SourceQueueID != TaskInputQueueID || req.TargetQueueID != outputQueuePrefix+req.TargetProcessID ||
		req.TargetProcessID == "" || req.TargetQueueGeneration == 0 {
		return TransferResult{}, queueError(CodeInvalidArgument, "Transfer requires a Task Input source and its target's Task Output")
	}
	if req.SourceQueueGeneration != s.input.layout.generation {
		return TransferResult{}, queueError(CodeQueueGenerationMismatch, "source Queue Generation differs")
	}
	perftrace.Detail("transfer.journal_find_start", trace)
	existing, free, err := s.journal.find(req.SourceDeliveryID)
	perftrace.Detail("transfer.journal_find_end", trace)
	if err != nil {
		return TransferResult{}, err
	}
	if existing != nil {
		record, err := readTransferRecord(existing)
		if err != nil {
			return TransferResult{}, err
		}
		if record.targetGeneration != req.TargetQueueGeneration || record.targetProcessID != req.TargetProcessID {
			return TransferResult{}, queueError(CodeTransferIDConflict, "Transfer already fixed a different target")
		}
		return s.resumeTransferTraced(existing, record, trace)
	}
	if sourceSubscription == "" {
		return TransferResult{}, queueError(CodeSubscriptionRequired, "Task Input requires a CONSUMER subscription")
	}
	source, err := s.input.deliverySlot(req.SourceDeliveryID)
	if err != nil {
		return TransferResult{}, err
	}
	perftrace.Detail("transfer.lease_start", trace)
	if err := checkLease(source, sourceSubscription, now); err != nil {
		return TransferResult{}, err
	}
	perftrace.Detail("transfer.lease_end", trace)
	lane := s.outputs[req.TargetQueueID]
	if lane == nil {
		return TransferResult{}, queueError(CodeQueueNotFound, "target Task Output is not mapped")
	}
	if lane.layout.generation != req.TargetQueueGeneration {
		return TransferResult{}, queueError(CodeQueueGenerationMismatch, "target Queue Generation differs")
	}
	if loadState(lane.data[laneStateOffset:]) != laneActive {
		return TransferResult{}, queueError(CodeQueueRetired, "target Task Output is not ACTIVE")
	}
	if !targetSubscribed {
		return TransferResult{}, queueError(CodeQueueUnsubscribed, "target has no CONSUMER")
	}
	if s.ownerExited(req.TargetQueueID) {
		return TransferResult{}, queueError(CodeQueueRetired, "target process has exited")
	}
	idx, seq, err := nextOutputSlot(lane)
	if err != nil {
		return TransferResult{}, err
	}
	if free == nil {
		return TransferResult{}, queueError(CodeTransferJournalFull, "Transfer Journal has no free record")
	}
	perftrace.Detail("transfer.validate_end", trace)
	perftrace.Detail("transfer.payload_start", trace)
	taskID, payload, err := transferPayload(source, req.TargetProcessID)
	trace.TaskID = taskID
	perftrace.Detail("transfer.payload_end", trace)
	if err != nil {
		return TransferResult{}, err
	}
	if uint64(len(payload)) > uint64(lane.layout.payload) {
		return TransferResult{}, queueError(CodeMessageTooLarge, "target payload exceeds slot capacity")
	}
	record := transferRecord{
		sourceDeliveryID: req.SourceDeliveryID, targetProcessID: req.TargetProcessID, targetGeneration: req.TargetQueueGeneration,
		targetSequence: seq, targetIndex: idx, targetPayloadLength: uint32(len(payload)),
		targetPayloadChecksum: crc32.Checksum(payload, controlChecksumTable),
	}
	// Publish the recoverable intent before mutating the selected destination
	// slot. No other writer can reserve it while the storage lock is held.
	perftrace.Detail("transfer.journal_write_start", trace)
	if ticket.row != nil {
		if err := s.ledger.bindTransfer(ticket, &record); err != nil {
			return TransferResult{}, err
		}
	}
	writeTransferRecord(free, record)
	perftrace.Detail("D08.prepared", trace)
	s.journalStage(journalPrepared)
	return s.resumeTransferTraced(free, record, trace)
}

func nextOutputSlot(lane *laneMemory) (uint32, uint64, error) {
	free := lane.layout.capacity
	sequence := binary.LittleEndian.Uint64(lane.data[64:72])
	for index := uint32(0); index < lane.layout.capacity; index++ {
		row, _ := lane.slot(index)
		switch loadState(row) {
		case SlotFree:
			if free == lane.layout.capacity {
				free = index
			}
		case SlotWriting:
			return 0, 0, queueError(CodeQueueRecoveryFailed, "Task Output contains an unresolved WRITING slot")
		default:
			sequence = max(sequence, binary.LittleEndian.Uint64(row[slotSequenceOffset:]))
		}
	}
	if free == lane.layout.capacity {
		return 0, 0, queueError(CodeQueueFull, "target Task Output has no free slot")
	}
	if sequence == math.MaxUint64 {
		return 0, 0, queueError(CodeQueueRecoveryFailed, "Task Output sequence exhausted")
	}
	return free, sequence + 1, nil
}

func transferPayload(source []byte, targetProcessID string) (string, []byte, error) {
	taskID, payload, err := checkSlotPayload(source)
	if err != nil {
		return "", nil, err
	}
	var task ForwardTask
	if err := json.Unmarshal(payload, &task); err != nil || task.TaskID != taskID || task.TargetProcessID != "" {
		return "", nil, queueError(CodeQueueRecoveryFailed, "invalid source ForwardTask")
	}
	task.TargetProcessID = targetProcessID
	encoded, err := json.Marshal(task)
	return taskID, encoded, err
}

func (s *queueStorage) resumeTransfer(row []byte, record transferRecord) (TransferResult, error) {
	return s.resumeTransferTraced(row, record, perftrace.Record{})
}

func (s *queueStorage) resumeTransferTraced(row []byte, record transferRecord, trace perftrace.Record) (TransferResult, error) {
	source, err := s.input.deliverySlot(record.sourceDeliveryID)
	if err != nil {
		return TransferResult{}, queueError(CodeQueueRecoveryFailed, "invalid Transfer Journal source: %v", err)
	}
	taskID, payload, err := transferPayload(source, record.targetProcessID)
	if err != nil {
		return TransferResult{}, err
	}
	if uint64(len(payload)) != uint64(record.targetPayloadLength) ||
		crc32.Checksum(payload, controlChecksumTable) != record.targetPayloadChecksum {
		return TransferResult{}, queueError(CodeQueueRecoveryFailed, "Transfer Journal payload reference differs")
	}
	result := TransferResult{
		TransferID: TaskInputQueueID + "#" + record.sourceDeliveryID,
		TaskID:     taskID, SourceQueueID: TaskInputQueueID, SourceDeliveryID: record.sourceDeliveryID,
		TargetQueueID: outputQueuePrefix + record.targetProcessID, TargetQueueGeneration: record.targetGeneration,
	}
	trace.TaskID, trace.Transfer, trace.Queue = taskID, result.TransferID, result.TargetQueueID
	trace.Delivery, trace.Generation = result.SourceDeliveryID, result.TargetQueueGeneration
	state := loadState(row)
	if state == journalPublished || state == journalAborted {
		wantSource := SlotAcked
		result.Status = TransferCommitted
		if state == journalAborted {
			wantSource, result.Status = SlotRejected, TransferAborted
		}
		if loadState(source) != wantSource {
			return TransferResult{}, queueError(CodeQueueRecoveryFailed, "terminal Transfer Journal has an unsettled source")
		}
		return result, nil
	}
	lane := s.outputs[result.TargetQueueID]
	if lane == nil || lane.layout.generation != record.targetGeneration {
		return TransferResult{}, queueError(CodeQueueRecoveryFailed, "Transfer Journal target is missing or has changed generation")
	}
	target, err := lane.slot(record.targetIndex)
	if err != nil {
		return TransferResult{}, err
	}
	targetState, sourceState := loadState(target), loadState(source)
	if state != journalPrepared && state != journalAborting && (targetState == SlotFree ||
		binary.LittleEndian.Uint64(target[slotSequenceOffset:]) != record.targetSequence) {
		return TransferResult{}, queueError(CodeQueueRecoveryFailed, "Transfer Journal target slot sequence differs")
	}
	laneActiveNow := loadState(lane.data[laneStateOffset:]) == laneActive
	if laneActiveNow && s.ownerExited(result.TargetQueueID) {
		storeState(lane.data[laneStateOffset:], laneRetiring)
		laneActiveNow = false
	}
	if state <= journalDestStaged && !laneActiveNow {
		if (sourceState != SlotLeased && sourceState != SlotRejected) || (targetState != SlotFree && targetState != SlotWriting) {
			return TransferResult{}, queueError(CodeQueueRecoveryFailed, "invalid source or target state during Transfer abort")
		}
		// Persist the abort decision before freeing the reservation. Recovery
		// repeats settlement for this intermediate state.
		storeState(row, journalAborting)
		return finishTransferAbort(row, source, target, result)
	}
	if state == journalAborting {
		return finishTransferAbort(row, source, target, result)
	}
	if state == journalPrepared {
		if sourceState != SlotLeased || (targetState != SlotFree && targetState != SlotWriting) {
			return TransferResult{}, queueError(CodeQueueRecoveryFailed, "invalid source or target state during PREPARED")
		}
		// A partial WRITING slot is unpublished and belongs to this intent.
		storeState(target, SlotFree)
		perftrace.Detail("transfer.copy_start", trace)
		if err := lane.stageSlot(record.targetIndex, record.targetSequence, taskID, payload); err != nil {
			return TransferResult{}, err
		}
		storeState(row, journalDestStaged)
		perftrace.Detail("D09.dest_staged", trace)
		s.journalStage(journalDestStaged)
		state, targetState = journalDestStaged, SlotWriting
	}
	perftrace.Detail("transfer.crc_start", trace)
	storedID, storedPayload, err := checkSlotPayload(target)
	if err != nil || storedID != taskID || uint64(len(storedPayload)) != uint64(record.targetPayloadLength) ||
		crc32.Checksum(storedPayload, controlChecksumTable) != record.targetPayloadChecksum {
		return TransferResult{}, queueError(CodeQueueRecoveryFailed, "staged Transfer destination failed payload validation")
	}
	perftrace.Detail("transfer.crc_end", trace)
	if state == journalDestStaged && laneActiveNow && s.ownerExited(result.TargetQueueID) {
		storeState(lane.data[laneStateOffset:], laneRetiring)
		storeState(row, journalAborting)
		return finishTransferAbort(row, source, target, result)
	}
	if state == journalDestStaged {
		if sourceState != SlotLeased || targetState != SlotWriting {
			return TransferResult{}, queueError(CodeQueueRecoveryFailed, "invalid source or target state during DEST_STAGED")
		}
		storeState(row, journalCommitted)
		perftrace.Mark("T17", trace)
		s.journalStage(journalCommitted)
		state = journalCommitted
	}
	if state == journalCommitted {
		if (sourceState != SlotLeased && sourceState != SlotAcked) || targetState != SlotWriting {
			return TransferResult{}, queueError(CodeQueueRecoveryFailed, "invalid source or target state during COMMITTED")
		}
		commitSettlement(source, SlotAcked, "")
		storeState(row, journalSourceAcked)
		perftrace.Detail("D10.source_acked", trace)
		s.journalStage(journalSourceAcked)
		sourceState = SlotAcked
	}
	if sourceState != SlotAcked {
		return TransferResult{}, queueError(CodeQueueRecoveryFailed, "SOURCE_ACKED Transfer has an unsettled source")
	}
	switch targetState {
	case SlotWriting:
		if laneActiveNow {
			if err := lane.publishSlotTraced(record.targetIndex, "T18", trace); err != nil {
				return TransferResult{}, err
			}
		} else {
			commitSettlement(target, SlotRejected, "TARGET_PROCESS_EXITED")
		}
	case SlotReady:
		if !laneActiveNow {
			commitSettlement(target, SlotRejected, "TARGET_PROCESS_EXITED")
		}
	case SlotRejected:
		if laneActiveNow {
			return TransferResult{}, queueError(CodeQueueRecoveryFailed, "ACTIVE Task Output rejected an unpublished Transfer")
		}
	default:
		return TransferResult{}, queueError(CodeQueueRecoveryFailed, "invalid target state during SOURCE_ACKED")
	}
	binary.LittleEndian.PutUint64(lane.data[64:72], max(record.targetSequence, binary.LittleEndian.Uint64(lane.data[64:72])))
	storeState(row, journalPublished)
	s.journalStage(journalPublished)
	result.Status = TransferCommitted
	return result, nil
}

func finishTransferAbort(row, source, target []byte, result TransferResult) (TransferResult, error) {
	if (loadState(source) != SlotLeased && loadState(source) != SlotRejected) ||
		(loadState(target) != SlotFree && loadState(target) != SlotWriting) {
		return TransferResult{}, queueError(CodeQueueRecoveryFailed, "invalid source or target state during Transfer abort")
	}
	commitSettlement(source, SlotRejected, "TARGET_PROCESS_EXITED")
	storeState(target, SlotFree)
	storeState(row, journalAborted)
	result.Status = TransferAborted
	return result, nil
}

func (s *queueStorage) recoverTransfers() error {
	seen := make(map[string]struct{})
	for offset := 0; offset < len(s.journal.data); offset += journalRecordSize {
		row := s.journal.data[offset : offset+journalRecordSize]
		switch loadState(row) {
		case journalFree:
			continue
		case journalWriting:
			storeState(row, journalFree)
			continue
		}
		record, err := readTransferRecord(row)
		if err != nil {
			return err
		}
		if _, duplicate := seen[record.sourceDeliveryID]; duplicate {
			return queueError(CodeQueueRecoveryFailed, "duplicate source DeliveryID in Transfer Journal")
		}
		seen[record.sourceDeliveryID] = struct{}{}
	}
	for offset := 0; offset < len(s.journal.data); offset += journalRecordSize {
		row := s.journal.data[offset : offset+journalRecordSize]
		if loadState(row) == journalFree {
			continue
		}
		record, err := readTransferRecord(row)
		if err != nil {
			return err
		}
		result, err := s.resumeTransfer(row, record)
		if err != nil {
			return err
		}
		if err := s.ledger.resolveTransfer(record, result); err != nil {
			return err
		}
	}
	return nil
}

func (s *queueStorage) journalStage(state uint32) {
	if s.afterJournalState != nil {
		s.afterJournalState(state)
	}
}

// The Node owns normal liveness monitoring. When Queue is recovering a
// logged target, a confirmed PID exit also prevents committing to a dead lane
// before Node can reconnect and send Retire. An unreadable /proc is inconclusive.
func (s *queueStorage) ownerExited(queueID string) bool {
	if s.checkProcess == nil {
		return false
	}
	records, err := s.registry.read()
	if err != nil {
		return false
	}
	record, exists := records[queueID]
	if !exists {
		return false
	}
	alive, err := s.checkProcess(int(record.pid), record.startTicks)
	return err == nil && !alive
}
