package queue

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"os"
	"sync/atomic"
	"triggerEngine/internal/perftrace"
	"unsafe"
)

const (
	laneMagic            = "PHERQLAN"
	sharedLaneMagic      = "PHERQLDS"
	laneHeaderSize       = 80
	sharedLaneHeaderSize = 120
	laneEventOffset      = laneHeaderSize
	slotHeaderSize       = 224
	slotTaskIDStart      = 64
	slotTaskIDEnd        = 128
	laneStateOffset      = 56
)

const (
	laneActive uint32 = iota + 1
	laneRetiring
	laneRetired
)

type laneLayout struct {
	generation  uint64
	capacity    uint32
	payload     uint32
	kind        uint32
	binaryTasks bool
}

// headerSize 返回对应 ABI 的固定头大小。直连布局预留事件序号。
func (l laneLayout) headerSize() int {
	if l.binaryTasks {
		return sharedLaneHeaderSize
	}
	return laneHeaderSize
}

// sizes 计算 lane 槽位及映射所需字节数。
// 返回：映射总字节数、单个槽位的步长及布局校验错误。
func (l laneLayout) sizes() (size, stride int, err error) {
	if l.generation == 0 || l.capacity == 0 || l.payload == 0 ||
		(l.kind != QueueTypeTaskInput && l.kind != QueueTypeTaskOutput) {
		return 0, 0, fmt.Errorf("invalid Queue SHM layout")
	}
	row := (uint64(l.payload) + slotHeaderSize + 7) &^ 7
	if row > math.MaxUint32 || uint64(l.capacity) > (uint64(math.MaxInt)-uint64(l.headerSize()))/row {
		return 0, 0, fmt.Errorf("Queue SHM layout exceeds representable size")
	}
	return l.headerSize() + int(l.capacity)*int(row), int(row), nil
}

type laneMemory struct {
	*sharedMemory
	layout laneLayout
	stride int
}

// openLaneMemory 创建或重开 lane 共享内存映射。
// 参数：name 为该操作生成或使用的文本；layout 为laneLayout 值；create 为是否初始化共享区。
// 返回：lane 的共享内存映射及布局；操作失败原因，成功时为 nil。
func openLaneMemory(name string, layout laneLayout, create bool) (*laneMemory, error) {
	size, stride, err := layout.sizes()
	if err != nil {
		return nil, err
	}
	memory, err := mapSharedMemory(name, size, create)
	if err != nil {
		return nil, err
	}
	lane := &laneMemory{sharedMemory: memory, layout: layout, stride: stride}
	if create {
		lane.initializeHeader()
		return lane, nil
	}
	return validateLaneMapping(lane)
}

// openLaneDescriptor 从控制连接交付的描述符映射既有 lane。
// 从注册快照取得的 layout 必须与映射中的共享内存头一致。
func openLaneDescriptor(file *os.File, layout laneLayout, writable bool) (*laneMemory, error) {
	size, stride, err := layout.sizes()
	if err != nil {
		return nil, err
	}
	memory, err := mapSharedMemoryFile(file, size, writable)
	if err != nil {
		return nil, err
	}
	return validateLaneMapping(&laneMemory{sharedMemory: memory, layout: layout, stride: stride})
}

// validateLaneMapping 检查已有映射，检查失败时释放映射。
func validateLaneMapping(lane *laneMemory) (*laneMemory, error) {
	if err := lane.validateHeader(); err != nil {
		if closeErr := lane.close(); closeErr != nil {
			err = fmt.Errorf("%w; unmap Queue SHM: %v", err, closeErr)
		}
		return nil, err
	}
	return lane, nil
}

// storageMagic 让现有 Queue 拒绝打开使用二进制任务记录的草案 lane。
func (l *laneMemory) storageMagic() string {
	if l.layout.binaryTasks {
		return sharedLaneMagic
	}
	return laneMagic
}

// initializeHeader 初始化 lane 共享内存头。
func (l *laneMemory) initializeHeader() {
	h := l.data[:l.layout.headerSize()]
	copy(h[:8], l.storageMagic())
	binary.LittleEndian.PutUint32(h[8:12], controlABIVersion)
	binary.LittleEndian.PutUint32(h[12:16], uint32(l.layout.headerSize()))
	binary.LittleEndian.PutUint64(h[16:24], l.layout.generation)
	binary.LittleEndian.PutUint64(h[24:32], uint64(len(l.data)))
	binary.LittleEndian.PutUint32(h[32:36], l.layout.capacity)
	binary.LittleEndian.PutUint32(h[36:40], uint32(l.stride))
	binary.LittleEndian.PutUint32(h[40:44], l.layout.payload)
	binary.LittleEndian.PutUint32(h[44:48], l.layout.kind)
	binary.LittleEndian.PutUint32(h[48:52], crc32.Checksum(h[:48], controlChecksumTable))
	// Bytes 56 onward contain the lifecycle state and reserved sequence words.
	// State is published independently of the checksummed immutable layout.
	storeState(h[laneStateOffset:], laneActive)
}

// validateHeader 校验已映射的 lane 头与预期 ABI。
// 返回：操作失败原因，成功时为 nil。
func (l *laneMemory) validateHeader() error {
	h := l.data[:l.layout.headerSize()]
	if string(h[:8]) != l.storageMagic() || binary.LittleEndian.Uint32(h[8:12]) != controlABIVersion ||
		binary.LittleEndian.Uint32(h[12:16]) != uint32(l.layout.headerSize()) ||
		binary.LittleEndian.Uint64(h[16:24]) != l.layout.generation ||
		binary.LittleEndian.Uint64(h[24:32]) != uint64(len(l.data)) ||
		binary.LittleEndian.Uint32(h[32:36]) != l.layout.capacity ||
		binary.LittleEndian.Uint32(h[36:40]) != uint32(l.stride) ||
		binary.LittleEndian.Uint32(h[40:44]) != l.layout.payload ||
		binary.LittleEndian.Uint32(h[44:48]) != l.layout.kind ||
		binary.LittleEndian.Uint32(h[48:52]) != crc32.Checksum(h[:48], controlChecksumTable) {
		return queueError(CodeQueueRecoveryFailed, "Queue SHM header layout or checksum mismatch")
	}
	state := loadState(h[laneStateOffset:])
	if state < laneActive || state > laneRetired {
		return queueError(CodeQueueRecoveryFailed, "invalid Queue SHM lifecycle state %d", state)
	}
	return nil
}

// slot 按索引取得 lane 槽位视图。
// 参数：index 为条目索引。
// 返回：该函数处理的字节数据；操作失败原因，成功时为 nil。
func (l *laneMemory) slot(index uint32) ([]byte, error) {
	if index >= l.layout.capacity {
		return nil, queueError(CodeQueueRecoveryFailed, "slot index %d exceeds Queue SHM capacity", index)
	}
	start := l.layout.headerSize() + int(index)*l.stride
	return l.data[start : start+slotHeaderSize+int(l.layout.payload)], nil
}

// stageSlot 暂存槽位载荷和相关字段。
// 参数：index 为条目索引；sequence 为当前槽位或报告的序号；taskID 为任务唯一标识；payload 为协议或槽位中的业务载荷。
// 返回：操作失败原因，成功时为 nil。
func (l *laneMemory) stageSlot(index uint32, sequence uint64, taskID string, payload []byte) error {
	row, err := l.slot(index)
	if err != nil {
		return err
	}
	if sequence == 0 || len(taskID) == 0 || len(taskID) > slotTaskIDEnd-slotTaskIDStart || len(payload) == 0 {
		return queueError(CodeInvalidArgument, "invalid Queue SHM slot identity or payload")
	}
	if uint64(len(payload)) > uint64(l.layout.payload) {
		return queueError(CodeMessageTooLarge, "payload is larger than the Queue SHM slot")
	}
	if loadState(row) != SlotFree {
		return queueError(CodeQueueFull, "Queue SHM slot is occupied")
	}
	storeState(row, SlotWriting)
	clear(row[4:slotHeaderSize])
	binary.LittleEndian.PutUint64(row[8:16], sequence)
	binary.LittleEndian.PutUint32(row[48:52], uint32(len(payload)))
	binary.LittleEndian.PutUint32(row[56:60], uint32(len(taskID)))
	copy(row[slotTaskIDStart:slotTaskIDEnd], taskID)
	copy(row[slotHeaderSize:], payload)
	binary.LittleEndian.PutUint32(row[52:56], slotChecksum(row, payload))
	return nil
}

// publishSlot 把暂存槽位发布成可读状态。
// 参数：index 为条目索引。
// 返回：操作失败原因，成功时为 nil。
func (l *laneMemory) publishSlot(index uint32) error {
	return l.publishSlotTraced(index, "", perftrace.Record{})
}

// publishSlotTraced 发布槽位并记录细分跟踪阶段。
// 参数：index 为条目索引；stage 为待记录或读取的跟踪阶段名称；record 为需要读取、写入或重放的记录。
// 返回：操作失败原因，成功时为 nil。
func (l *laneMemory) publishSlotTraced(index uint32, stage string, record perftrace.Record) error {
	row, err := l.slot(index)
	if err != nil {
		return err
	}
	if loadState(row) != SlotWriting {
		return queueError(CodeQueueRecoveryFailed, "cannot publish slot %d outside WRITING", index)
	}
	if _, _, err := checkSlotPayload(row); err != nil {
		return err
	}
	storeState(row, SlotReady)
	if stage != "" {
		perftrace.Mark(stage, record)
	}
	return nil
}

// The caller holds the Queue lock for slot mutations. The returned payload is
// a view of the mapping and is only valid until the slot is changed or unmapped.
// checkSlotPayload 检查槽位载荷长度和校验和。
// 参数：row 为当前持久记录的字节视图。
// 返回：taskID 为任务唯一标识；payload 为协议或槽位中的业务载荷；err 为当前操作返回的错误。
func checkSlotPayload(row []byte) (taskID string, payload []byte, err error) {
	n := binary.LittleEndian.Uint32(row[48:52])
	taskLen := binary.LittleEndian.Uint32(row[56:60])
	if n == 0 || uint64(n) > uint64(len(row)-slotHeaderSize) ||
		taskLen == 0 || taskLen > slotTaskIDEnd-slotTaskIDStart ||
		binary.LittleEndian.Uint64(row[8:16]) == 0 {
		return "", nil, queueError(CodeQueueRecoveryFailed, "invalid Queue SHM slot bounds or sequence")
	}
	payload = row[slotHeaderSize : slotHeaderSize+int(n)]
	if binary.LittleEndian.Uint32(row[52:56]) != slotChecksum(row, payload) {
		return "", nil, queueError(CodeQueueRecoveryFailed, "Queue SHM slot checksum mismatch")
	}
	return string(row[slotTaskIDStart : slotTaskIDStart+int(taskLen)]), payload, nil
}

// slotChecksum 计算槽位载荷校验和。
// 参数：row 为当前持久记录的字节视图；payload 为协议或槽位中的业务载荷。
// 返回：当前槽位载荷的校验值。
func slotChecksum(row, payload []byte) uint32 {
	crc := crc32.Checksum(row[8:16], controlChecksumTable)
	crc = crc32.Update(crc, controlChecksumTable, row[48:52])
	crc = crc32.Update(crc, controlChecksumTable, row[56:60])
	crc = crc32.Update(crc, controlChecksumTable, row[slotTaskIDStart:slotTaskIDEnd])
	return crc32.Update(crc, controlChecksumTable, payload)
}

// Mapped addresses and the layout's state offsets are aligned to eight bytes.
// Convert the numeric value through NativeEndian so the on-disk ABI is always LE.
// loadState 原子读取槽位状态。
// 参数：word 为该函数处理的字节数据。
// 返回：原子读取的当前状态值。
func loadState(word []byte) uint32 {
	var encoded [4]byte
	binary.NativeEndian.PutUint32(encoded[:], atomic.LoadUint32((*uint32)(unsafe.Pointer(&word[0]))))
	return binary.LittleEndian.Uint32(encoded[:])
}

// storeState 原子发布槽位状态。
// 参数：word 为该函数处理的字节数据；state 为读取或发布的状态值。
func storeState(word []byte, state uint32) {
	var encoded [4]byte
	binary.LittleEndian.PutUint32(encoded[:], state)
	atomic.StoreUint32((*uint32)(unsafe.Pointer(&word[0])), binary.NativeEndian.Uint32(encoded[:]))
}

// storeUint64 在偏移处原子写入无符号字段。
// 参数：word 为该函数处理的字节数据；value 为该操作所述的数值。
func storeUint64(word []byte, value uint64) {
	var encoded [8]byte
	binary.LittleEndian.PutUint64(encoded[:], value)
	atomic.StoreUint64((*uint64)(unsafe.Pointer(&word[0])), binary.NativeEndian.Uint64(encoded[:]))
}
