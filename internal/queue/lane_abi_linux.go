package queue

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
	"math"
	"sync/atomic"
	"triggerEngine/internal/perftrace"
	"unsafe"
)

const (
	laneMagic       = "PHERQLAN"
	laneHeaderSize  = 80
	slotHeaderSize  = 224
	slotTaskIDStart = 64
	slotTaskIDEnd   = 128
	laneStateOffset = 56
)

const (
	laneActive uint32 = iota + 1
	laneRetiring
	laneRetired
)

type laneLayout struct {
	generation uint64
	capacity   uint32
	payload    uint32
	kind       uint32
}

func (l laneLayout) sizes() (size, stride int, err error) {
	if l.generation == 0 || l.capacity == 0 || l.payload == 0 ||
		(l.kind != QueueTypeTaskInput && l.kind != QueueTypeTaskOutput) {
		return 0, 0, fmt.Errorf("invalid Queue SHM layout")
	}
	row := (uint64(l.payload) + slotHeaderSize + 7) &^ 7
	if row > math.MaxUint32 || uint64(l.capacity) > (uint64(math.MaxInt)-laneHeaderSize)/row {
		return 0, 0, fmt.Errorf("Queue SHM layout exceeds representable size")
	}
	return laneHeaderSize + int(l.capacity)*int(row), int(row), nil
}

type laneMemory struct {
	*sharedMemory
	layout laneLayout
	stride int
}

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
	} else if err := lane.validateHeader(); err != nil {
		if closeErr := lane.close(); closeErr != nil {
			return nil, fmt.Errorf("%w; unmap Queue SHM: %v", err, closeErr)
		}
		return nil, err
	}
	return lane, nil
}

func (l *laneMemory) initializeHeader() {
	h := l.data[:laneHeaderSize]
	copy(h[:8], laneMagic)
	binary.LittleEndian.PutUint32(h[8:12], controlABIVersion)
	binary.LittleEndian.PutUint32(h[12:16], laneHeaderSize)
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

func (l *laneMemory) validateHeader() error {
	h := l.data[:laneHeaderSize]
	if string(h[:8]) != laneMagic || binary.LittleEndian.Uint32(h[8:12]) != controlABIVersion ||
		binary.LittleEndian.Uint32(h[12:16]) != laneHeaderSize ||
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

func (l *laneMemory) slot(index uint32) ([]byte, error) {
	if index >= l.layout.capacity {
		return nil, queueError(CodeQueueRecoveryFailed, "slot index %d exceeds Queue SHM capacity", index)
	}
	start := laneHeaderSize + int(index)*l.stride
	return l.data[start : start+slotHeaderSize+int(l.layout.payload)], nil
}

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

func (l *laneMemory) publishSlot(index uint32) error {
	return l.publishSlotTraced(index, "", perftrace.Record{})
}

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

func slotChecksum(row, payload []byte) uint32 {
	crc := crc32.Checksum(row[8:16], controlChecksumTable)
	crc = crc32.Update(crc, controlChecksumTable, row[48:52])
	crc = crc32.Update(crc, controlChecksumTable, row[56:60])
	crc = crc32.Update(crc, controlChecksumTable, row[slotTaskIDStart:slotTaskIDEnd])
	return crc32.Update(crc, controlChecksumTable, payload)
}

// Mapped addresses and the layout's state offsets are aligned to eight bytes.
// Convert the numeric value through NativeEndian so the on-disk ABI is always LE.
func loadState(word []byte) uint32 {
	var encoded [4]byte
	binary.NativeEndian.PutUint32(encoded[:], atomic.LoadUint32((*uint32)(unsafe.Pointer(&word[0]))))
	return binary.LittleEndian.Uint32(encoded[:])
}

func storeState(word []byte, state uint32) {
	var encoded [4]byte
	binary.LittleEndian.PutUint32(encoded[:], state)
	atomic.StoreUint32((*uint32)(unsafe.Pointer(&word[0])), binary.NativeEndian.Uint32(encoded[:]))
}

func storeUint64(word []byte, value uint64) {
	var encoded [8]byte
	binary.LittleEndian.PutUint64(encoded[:], value)
	atomic.StoreUint64((*uint64)(unsafe.Pointer(&word[0])), binary.NativeEndian.Uint64(encoded[:]))
}
