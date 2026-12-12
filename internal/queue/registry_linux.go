package queue

import (
	"encoding/binary"
	"hash/crc32"
	"strings"
	"unicode/utf8"
)

const (
	registryRecordSize = 440
	registryRetiredAt  = 432
	registryFree       = 0
	registryWriting    = 1
	registryPublished  = 2
	registryCreating   = 3
	registryUnlinking  = 4
	registryRetired    = 5
	outputQueuePrefix  = "pq://v1/task-output/"
)

type registryRecord struct {
	processID  string
	shmName    string
	pid        uint32
	startTicks uint64
	generation uint64
	capacity   uint32
	kind       uint32
}

// queueID 生成 lane 对外队列标识。
// 返回：与该注册记录关联的逻辑队列标识。
func (r registryRecord) queueID() string {
	if r.kind == QueueTypeTaskInput {
		return TaskInputQueueID
	}
	return outputQueuePrefix + r.processID
}

// validate 验证持久注册记录字段。
// 返回：操作失败原因，成功时为 nil。
func (r registryRecord) validate() error {
	if r.generation == 0 || r.capacity == 0 || !utf8.ValidString(r.processID) ||
		len(r.processID) > 128 || strings.ContainsAny(r.processID, "/\x00") {
		return queueError(CodeInvalidArgument, "invalid Queue Registry metadata")
	}
	if _, err := sharedMemoryPath(r.shmName); err != nil {
		return queueError(CodeInvalidArgument, "%v", err)
	}
	switch r.kind {
	case QueueTypeTaskInput:
		if r.processID == "" && r.pid == 0 && r.startTicks == 0 {
			return nil
		}
	case QueueTypeTaskOutput:
		if r.processID != "" && r.pid > 0 && r.startTicks > 0 {
			return nil
		}
	}
	return queueError(CodeInvalidArgument, "invalid Queue Registry owner or kind")
}

// Use the mutable state word for publish ordering. Immutable registry
// metadata remains checksummed and independent of the lifecycle in each lane.
type registryMemory struct {
	data []byte
}

// openRegistryMemory 打开或创建注册表共享内存映射。
// 参数：data 为当前解析或处理的输入数据。
// 返回：指向 registryMemory 的引用；操作失败原因，成功时为 nil。
func openRegistryMemory(data []byte) (*registryMemory, error) {
	if len(data) < registryRecordSize || len(data)%registryRecordSize != 0 {
		return nil, queueError(CodeQueueRecoveryFailed, "mis-sized Queue Registry region")
	}
	registry := &registryMemory{data: data}
	if _, err := registry.read(); err != nil {
		return nil, err
	}
	return registry, nil
}

// read 读取指定注册记录。
// 返回：map[string]registryRecord 值；操作失败原因，成功时为 nil。
func (r *registryMemory) read() (map[string]registryRecord, error) {
	records := make(map[string]registryRecord)
	names := make(map[string]struct{})
	for offset := 0; offset < len(r.data); offset += registryRecordSize {
		row := r.data[offset : offset+registryRecordSize]
		switch loadState(row) {
		case registryFree, registryWriting:
			continue
		case registryPublished, registryCreating, registryUnlinking, registryRetired:
		default:
			return nil, queueError(CodeQueueRecoveryFailed, "invalid Queue Registry record state at %d", offset)
		}
		entry, err := decodeRegistryRecord(row)
		if err != nil {
			return nil, err
		}
		if entry.kind == QueueTypeTaskInput && loadState(row) != registryPublished {
			return nil, queueError(CodeQueueRecoveryFailed, "invalid Task Input Registry lifecycle")
		}
		queueID := entry.queueID()
		if _, exists := records[queueID]; exists {
			return nil, queueError(CodeQueueRecoveryFailed, "duplicate Queue Registry record %q", queueID)
		}
		if _, exists := names[entry.shmName]; exists {
			return nil, queueError(CodeQueueRecoveryFailed, "duplicate Queue Registry SHM name %q", entry.shmName)
		}
		names[entry.shmName] = struct{}{}
		records[queueID] = entry
	}
	return records, nil
}

// add requires an unpublished slot. A WRITING record remains available to
// recovery for cleanup before the Queue service admits new operations.
// add 加入一条注册记录。
// 参数：entry 为registryRecord 值。
// 返回：两个输入整数之和。
func (r *registryMemory) add(entry registryRecord) error {
	return r.store(entry, registryPublished)
}

// store 把注册记录写入持久槽位。
// 参数：entry 为registryRecord 值；state 为读取或发布的状态值。
// 返回：操作失败原因，成功时为 nil。
func (r *registryMemory) store(entry registryRecord, state uint32) error {
	if err := entry.validate(); err != nil {
		return err
	}
	records, err := r.read()
	if err != nil {
		return err
	}
	if stored, exists := records[entry.queueID()]; exists {
		if stored == entry {
			return nil
		}
		return queueError(CodeProcessIDConflict, "Queue Registry already contains %q", entry.queueID())
	}
	for _, stored := range records {
		if stored.shmName == entry.shmName {
			return queueError(CodeProcessIDConflict, "Queue Registry already maps shared memory %q", entry.shmName)
		}
	}
	for offset := 0; offset < len(r.data); offset += registryRecordSize {
		row := r.data[offset : offset+registryRecordSize]
		if loadState(row) != registryFree {
			continue
		}
		storeState(row, registryWriting)
		clear(row[4:])
		binary.LittleEndian.PutUint32(row[8:12], entry.kind)
		binary.LittleEndian.PutUint32(row[12:16], entry.pid)
		binary.LittleEndian.PutUint64(row[16:24], entry.startTicks)
		binary.LittleEndian.PutUint64(row[24:32], entry.generation)
		binary.LittleEndian.PutUint32(row[32:36], entry.capacity)
		binary.LittleEndian.PutUint32(row[36:40], uint32(len(entry.processID)))
		binary.LittleEndian.PutUint32(row[40:44], uint32(len(entry.shmName)))
		copy(row[48:176], entry.processID)
		copy(row[176:registryRetiredAt], entry.shmName)
		binary.LittleEndian.PutUint32(row[4:8], crc32.Checksum(row[8:registryRetiredAt], controlChecksumTable))
		storeState(row, state)
		return nil
	}
	return queueError(CodeQueueFull, "Queue Registry has no free record")
}

// decodeRegistryRecord 解码持久格式中的注册记录。
// 参数：row 为当前持久记录的字节视图。
// 返回：registryRecord 值；操作失败原因，成功时为 nil。
func decodeRegistryRecord(row []byte) (registryRecord, error) {
	processLen := binary.LittleEndian.Uint32(row[36:40])
	shmLen := binary.LittleEndian.Uint32(row[40:44])
	if processLen > 128 || shmLen > 256 ||
		binary.LittleEndian.Uint32(row[4:8]) != crc32.Checksum(row[8:registryRetiredAt], controlChecksumTable) {
		return registryRecord{}, queueError(CodeQueueRecoveryFailed, "invalid Queue Registry lengths or checksum")
	}
	entry := registryRecord{
		kind:       binary.LittleEndian.Uint32(row[8:12]),
		pid:        binary.LittleEndian.Uint32(row[12:16]),
		startTicks: binary.LittleEndian.Uint64(row[16:24]),
		generation: binary.LittleEndian.Uint64(row[24:32]),
		capacity:   binary.LittleEndian.Uint32(row[32:36]),
		processID:  string(row[48 : 48+int(processLen)]),
		shmName:    string(row[176 : 176+int(shmLen)]),
	}
	if err := entry.validate(); err != nil {
		return registryRecord{}, queueError(CodeQueueRecoveryFailed, "invalid Queue Registry record: %v", err)
	}
	return entry, nil
}

// The registry was validated on open. Callers serialize mutations with the
// storage lock and obtain entries from read or store before looking up a row.
// row 取得对应注册表行的字节视图。
// 参数：entry 为registryRecord 值。
// 返回：该函数处理的字节数据。
func (r *registryMemory) row(entry registryRecord) []byte {
	for offset := 0; offset < len(r.data); offset += registryRecordSize {
		row := r.data[offset : offset+registryRecordSize]
		switch loadState(row) {
		case registryPublished, registryCreating, registryUnlinking, registryRetired:
			stored, err := decodeRegistryRecord(row)
			if err == nil && stored == entry {
				return row
			}
		}
	}
	panic("Queue Registry entry missing")
}
