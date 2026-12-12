package queue

import (
	"encoding/binary"

	"triggerEngine/internal/ipc"
)

// reclaim only runs after RPC results and Transfer outcomes are durable.
// Terminal responses remain in the Request Ledger. The retired slot identity
// also answers repeated settlements until another task reuses that slot.
// reclaim 扫描并回收可释放的队列资源。
// 返回：是否成功、命中或满足该函数所述条件；err 为当前操作返回的错误。
func (s *queueStorage) reclaim() (journalWritable bool, err error) {
	// 先保护尚被转移日志引用的来源投递，再回收可释放的终态槽位。
	pinnedSources := make(map[string]bool)
	for offset := 0; offset < len(s.journal.data); offset += journalRecordSize {
		row := s.journal.data[offset : offset+journalRecordSize]
		state := loadState(row)
		if state == journalFree {
			continue
		}
		record, err := readTransferRecord(row)
		if err != nil {
			return false, err
		}
		if state != journalPublished && state != journalAborted {
			pinnedSources[record.sourceDeliveryID] = true
			continue
		}
		if state == journalPublished {
			if output := s.outputs[outputQueuePrefix+record.targetProcessID]; output != nil {
				target, err := output.slot(record.targetIndex)
				if err != nil {
					return false, err
				}
				if output.layout.generation != record.targetGeneration ||
					binary.LittleEndian.Uint64(target[slotSequenceOffset:]) != record.targetSequence {
					return false, queueError(CodeQueueRecoveryFailed, "terminal Transfer target has changed before reclamation")
				}
				if targetState := loadState(target); targetState == SlotReady || targetState == SlotLeased {
					pinnedSources[record.sourceDeliveryID] = true
					continue
				}
			}
		}
		// The outcome is complete and no recovery path needs the reservation.
		// Free the journal before allowing either slot's sequence to change.
		storeState(row, journalFree)
		journalWritable = true
	}
	for index := uint32(0); index < s.input.layout.capacity; index++ {
		row, _ := s.input.slot(index)
		if state := loadState(row); state == SlotAcked || state == SlotRejected {
			id := formatDeliveryID(s.input.layout.generation, index, binary.LittleEndian.Uint64(row[slotSequenceOffset:]), slotAttempt(row))
			if !pinnedSources[id] {
				releaseTerminalSlot(row, state)
			}
		}
	}
	for _, output := range s.outputs {
		for index := uint32(0); index < output.layout.capacity; index++ {
			row, _ := output.slot(index)
			if state := loadState(row); state == SlotAcked || state == SlotRejected {
				releaseTerminalSlot(row, state)
			}
		}
	}
	return journalWritable, nil
}

// releaseTerminalSlot 释放已进入终态的槽位。
// 参数：row 为当前持久记录的字节视图；state 为读取或发布的状态值。
func releaseTerminalSlot(row []byte, state uint32) {
	binary.LittleEndian.PutUint32(row[60:64], state)
	storeState(row, SlotFree)
}

// Recycle a retired registry record only when requests from the retention
// window and all live source / target references have been accounted for.
// The source lane keeps the generation watermark independently of tombstones.
// reclaimRetiredRegistry 回收已退役的注册表记录。
// 参数：records 为map[string]registryRecord 值。
// 返回：操作失败原因，成功时为 nil。
func (s *queueStorage) reclaimRetiredRegistry(records map[string]registryRecord) error {
	if s.checkProcess == nil || s.ledger.layout.retentionNS == 0 {
		return nil
	}
	now, err := ipc.MonotonicRawNowNS()
	if err != nil {
		return err
	}
	// 扫描仍可能参与调度或恢复的输入和转移记录，避免提前删除来源进程的历史注册。
	references := make(map[string]bool)
	for i := uint32(0); i < s.input.layout.capacity; i++ {
		row, _ := s.input.slot(i)
		if state := loadState(row); state != SlotReady && state != SlotLeased {
			continue
		}
		_, payload, err := checkSlotPayload(row)
		if err != nil {
			return err
		}
		task, err := s.input.decodeTask(payload)
		if err != nil {
			return queueError(CodeQueueRecoveryFailed, "bad active task in Registry reclamation: %v", err)
		}
		references[task.SourceProcessID] = true
	}
	for offset := 0; offset < len(s.journal.data); offset += journalRecordSize {
		row := s.journal.data[offset : offset+journalRecordSize]
		if loadState(row) == journalFree {
			continue
		}
		transfer, err := readTransferRecord(row)
		if err != nil {
			return err
		}
		references[transfer.targetProcessID] = true
	}
	for _, entry := range records {
		if entry.kind != QueueTypeTaskOutput || references[entry.processID] {
			continue
		}
		row := s.registry.row(entry)
		if loadState(row) != registryRetired {
			continue
		}
		retired := binary.LittleEndian.Uint64(row[registryRetiredAt:])
		if retired == 0 || retired >= now || now-retired <= s.ledger.layout.retentionNS {
			continue
		}
		if alive, err := s.checkProcess(int(entry.pid), entry.startTicks); err == nil && !alive {
			storeState(row, registryFree)
		}
	}
	return nil
}
