package queue

import (
	"bytes"
	"encoding/binary"
	"math"
	"strconv"
	"strings"
	"triggerEngine/internal/perftrace"
	"unicode/utf8"
)

// tryWriteInput is the storage half of TryWrite. The service must resolve the
// Request Ledger before calling it and publish the READABLE event afterwards.
// tryWriteInput 尝试将任务写入目标输入 lane。
// 参数：req 为本次调用的请求。
// 返回：WriteResult 值；操作失败原因，成功时为 nil。
func (s *queueStorage) tryWriteInput(req WriteRequest) (WriteResult, error) {
	return s.tryWriteInputCommitted(req, s.input.commitDirect)
}

// tryWriteInputCommitted 写入目标输入 lane 并将结果纳入提交过程。
// 参数：req 为本次调用的请求；commit 为laneCommit 值。
// 返回：WriteResult 值；操作失败原因，成功时为 nil。
func (s *queueStorage) tryWriteInputCommitted(req WriteRequest, commit laneCommit) (WriteResult, error) {
	if req.QueueID != TaskInputQueueID {
		return WriteResult{}, queueError(CodeInvalidArgument, "TryWrite requires the Task Input QueueID")
	}
	if err := validateInputTask(req.Task); err != nil {
		return WriteResult{}, err
	}
	record := perftrace.Forward(req.Task)
	record.Queue, record.Generation, record.Operation = req.QueueID, req.QueueGeneration, "task_input"
	perftrace.Detail("input.encode_start", record)
	payload, err := s.input.encodeTask(req.Task, s.input.layout.payload)
	perftrace.Detail("input.encode_end", record)
	if err != nil {
		return WriteResult{}, err
	}
	perftrace.Detail("input.lock_request", record)
	s.mu.Lock()
	perftrace.Detail("input.lock_acquired", record)
	defer s.mu.Unlock()
	lane := s.input
	if req.QueueGeneration != lane.layout.generation {
		return WriteResult{}, queueError(CodeQueueGenerationMismatch, "Task Input generation has changed")
	}
	if uint64(len(payload)) > uint64(lane.layout.payload) {
		return WriteResult{}, queueError(CodeMessageTooLarge, "Task Input payload exceeds slot capacity")
	}
	if loadState(lane.data[laneStateOffset:]) != laneActive {
		return WriteResult{}, queueError(CodeQueueRetired, "Task Input is not ACTIVE")
	}

	result := WriteResult{
		Accepted: true, QueueID: req.QueueID, QueueGeneration: req.QueueGeneration, TaskID: req.Task.TaskID,
	}
	free := lane.layout.capacity
	sequence := binary.LittleEndian.Uint64(lane.data[64:72])
	for index := uint32(0); index < lane.layout.capacity; index++ {
		row, err := lane.slot(index)
		if err != nil {
			return WriteResult{}, err
		}
		state := loadState(row)
		switch state {
		case SlotFree:
			if free == lane.layout.capacity {
				free = index
			}
		case SlotWriting:
			return WriteResult{}, queueError(CodeQueueRecoveryFailed, "Task Input slot %d is pending recovery", index)
		case SlotReady, SlotLeased, SlotAcked, SlotRejected:
			sequence = max(sequence, binary.LittleEndian.Uint64(row[8:16]))
			id, storedPayload, err := checkSlotPayload(row)
			if err != nil {
				return WriteResult{}, err
			}
			if id == req.Task.TaskID {
				if !bytes.Equal(storedPayload, payload) {
					return WriteResult{}, queueError(CodeTaskIDConflict, "TaskID %q already has different content", id)
				}
				result.Duplicate = true
				return result, nil
			}
		default:
			return WriteResult{}, queueError(CodeQueueRecoveryFailed, "invalid Task Input slot state at index %d", index)
		}
	}
	if free == lane.layout.capacity {
		return WriteResult{}, queueError(CodeQueueFull, "Task Input has no free slot")
	}
	if sequence == math.MaxUint64 {
		return WriteResult{}, queueError(CodeQueueRecoveryFailed, "Task Input sequence exhausted")
	}
	sequence++
	perftrace.Mark("input.shm_start", record)
	if err := lane.stageSlot(free, sequence, req.Task.TaskID, payload); err != nil {
		return WriteResult{}, err
	}
	perftrace.Mark("input.shm_end", record)
	decision := laneDecision{
		Operation: decisionWrite, QueueID: req.QueueID, Generation: req.QueueGeneration,
		Index: free, SlotSequence: sequence,
	}
	if err := commit(decision, result); err != nil {
		return WriteResult{}, err
	}
	return result, nil
}

// validateInputTask 检查写入任务与输入 lane 的约束。
// 参数：task 为待处理的任务调用。
// 返回：操作失败原因，成功时为 nil。
func validateInputTask(task ForwardTask) error {
	epoch, suffix, found := strings.Cut(task.TaskID, ":")
	sequence, err := strconv.ParseUint(suffix, 10, 64)
	if !found || epoch == "" || err != nil || sequence == 0 || strconv.FormatUint(sequence, 10) != suffix ||
		len(task.TaskID) > slotTaskIDEnd-slotTaskIDStart || task.TargetProcessID != "" {
		return queueError(CodeInvalidArgument, "invalid Task Input TaskID or TargetProcessID")
	}
	for _, field := range []string{task.TaskID, task.SourceProcessID, task.AppName, task.FuncName, task.SOName, task.DataAddr, task.SessionID} {
		if field == "" || !utf8.ValidString(field) {
			return queueError(CodeInvalidArgument, "missing or invalid Task Input field")
		}
	}
	return nil
}
