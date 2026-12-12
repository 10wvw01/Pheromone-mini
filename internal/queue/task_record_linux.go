//go:build linux

package queue

import (
	"encoding/binary"
	"encoding/json"
	"math"
	"unicode/utf8"
)

const (
	taskRecordVersion    = 1
	taskRecordFieldCount = 8
	taskRecordHeaderSize = 2 + taskRecordFieldCount*2
)

// encodeTaskRecord 将任务编码成共享队列数据面的有界二进制记录。
// 前两个字节保留给版本和标志，随后是八个字符串长度及其连续字节。
// limit 为槽位载荷容量。编码不包含 Go 指针，调用方可将结果复制到映射区。
func encodeTaskRecord(task ForwardTask, limit uint32) ([]byte, error) {
	fields := [taskRecordFieldCount]string{
		task.TaskID, task.SourceProcessID, task.TargetProcessID, task.AppName,
		task.FuncName, task.SOName, task.DataAddr, task.SessionID,
	}
	size := taskRecordHeaderSize
	for i, field := range fields {
		if (i != 2 && field == "") || !utf8.ValidString(field) {
			return nil, queueError(CodeInvalidArgument, "missing or invalid task record field %d", i)
		}
		if len(field) > math.MaxUint16 {
			return nil, queueError(CodeMessageTooLarge, "task record field %d exceeds format limit", i)
		}
		size += len(field)
	}
	if uint64(size) > uint64(limit) {
		return nil, queueError(CodeMessageTooLarge, "task record exceeds slot capacity")
	}

	data := make([]byte, size)
	data[0] = taskRecordVersion
	offset := taskRecordHeaderSize
	for i, field := range fields {
		binary.LittleEndian.PutUint16(data[2+i*2:], uint16(len(field)))
		offset += copy(data[offset:], field)
	}
	return data, nil
}

// decodeTaskRecord 校验共享槽位中的二进制任务记录，并返回独立于映射的任务值。
// 字段顺序与编码一致。来源记录允许目标进程标识为空；其余字段必填。
func decodeTaskRecord(data []byte) (ForwardTask, error) {
	if len(data) < taskRecordHeaderSize || data[0] != taskRecordVersion || data[1] != 0 {
		return ForwardTask{}, queueError(CodeQueueRecoveryFailed, "invalid task record header")
	}
	var task ForwardTask
	fields := [taskRecordFieldCount]*string{
		&task.TaskID, &task.SourceProcessID, &task.TargetProcessID, &task.AppName,
		&task.FuncName, &task.SOName, &task.DataAddr, &task.SessionID,
	}
	offset := taskRecordHeaderSize
	for i, field := range fields {
		size := int(binary.LittleEndian.Uint16(data[2+i*2:]))
		if (i != 2 && size == 0) || size > len(data)-offset {
			return ForwardTask{}, queueError(CodeQueueRecoveryFailed, "invalid task record field %d length", i)
		}
		value := data[offset : offset+size]
		if !utf8.Valid(value) {
			return ForwardTask{}, queueError(CodeQueueRecoveryFailed, "invalid UTF-8 in task record field %d", i)
		}
		*field = string(value)
		offset += size
	}
	if offset != len(data) {
		return ForwardTask{}, queueError(CodeQueueRecoveryFailed, "unexpected trailing task record bytes")
	}
	return task, nil
}

// encodeTask 按 lane 布局生成任务载荷。
func (l *laneMemory) encodeTask(task ForwardTask, limit uint32) ([]byte, error) {
	if l.layout.binaryTasks {
		return encodeTaskRecord(task, limit)
	}
	return json.Marshal(task)
}

// decodeTask 按 lane 布局解释已经过槽位校验的载荷。
func (l *laneMemory) decodeTask(payload []byte) (ForwardTask, error) {
	if l.layout.binaryTasks {
		return decodeTaskRecord(payload)
	}
	var task ForwardTask
	err := json.Unmarshal(payload, &task)
	return task, err
}
