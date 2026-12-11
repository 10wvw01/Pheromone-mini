package shm

import (
	"encoding/binary"
	"fmt"
	"sync/atomic"
	"unsafe"
)

const (
	headerSize = 256
	metaSize   = 64
	slotHeader = 64
	magic      = 0x53484D50
	maxRegion  = 1 << 30
)

type PoolConfig struct{ SlotSize, SlotCount, BucketCount, RingCap uint32 }

type layout struct {
	meta, rings, free, slots, stride, ringStride, total int
}

func align64(n uint64) uint64 { return (n + 63) &^ 63 }

func calculate(c PoolConfig) (layout, error) {
	power := func(n uint32) bool { return n != 0 && n&(n-1) == 0 }
	if c.SlotSize == 0 || c.SlotCount < 2 || c.RingCap < 2 || !power(c.SlotCount) || !power(c.BucketCount) || !power(c.RingCap) {
		return layout{}, fmt.Errorf("invalid SHM config: slots and ring capacity must be powers of two >= 2, buckets a power of two")
	}
	if c.SlotSize > maxRegion || c.SlotCount > maxRegion/64 || c.BucketCount > maxRegion/64 || c.RingCap > maxRegion/16 {
		return layout{}, fmt.Errorf("SHM config exceeds 1 GiB")
	}
	stride := align64(slotHeader + uint64(c.SlotSize))
	ringStride := align64(64 + 16*uint64(c.RingCap))
	meta := uint64(headerSize)
	rings := meta + uint64(c.BucketCount)*metaSize
	free := rings + uint64(c.BucketCount)*ringStride
	slots := free + align64(64+16*uint64(c.SlotCount))
	total := slots + uint64(c.SlotCount)*stride
	if total > maxRegion {
		return layout{}, fmt.Errorf("SHM region exceeds 1 GiB")
	}
	return layout{int(meta), int(rings), int(free), int(slots), int(stride), int(ringStride), int(total)}, nil
}

func RegionSize(c PoolConfig) (int, error) {
	l, err := calculate(c)
	return l.total, err
}

func u32(b []byte, off int) *uint32 { return (*uint32)(unsafe.Pointer(&b[off])) }
func u64(b []byte, off int) *uint64 { return (*uint64)(unsafe.Pointer(&b[off])) }

func load32(b []byte, off int) uint32     { return atomic.LoadUint32(u32(b, off)) }
func load64(b []byte, off int) uint64     { return atomic.LoadUint64(u64(b, off)) }
func store32(b []byte, off int, v uint32) { atomic.StoreUint32(u32(b, off), v) }
func store64(b []byte, off int, v uint64) { atomic.StoreUint64(u64(b, off), v) }
func add64(b []byte, off int, v uint64)   { atomic.AddUint64(u64(b, off), v) }

func initialize(b []byte, c PoolConfig, l layout) {
	clear(b)
	binary.LittleEndian.PutUint16(b[4:6], 1)
	for i, v := range []uint32{c.SlotSize, c.SlotCount, c.BucketCount, c.RingCap} {
		store32(b, 8+4*i, v)
	}
	for i, v := range []int{l.stride, l.free, l.meta, l.rings, l.slots, l.total} {
		store64(b, 24+8*i, uint64(v))
	}
	for i := uint32(0); i < c.BucketCount; i++ {
		off := l.rings + int(i)*l.ringStride
		store64(b, l.meta+int(i)*metaSize+24, uint64(off))
		newRing(b[off:], c.RingCap).init()
	}
	r := newRing(b[l.free:], c.SlotCount)
	r.init()
	for i := uint32(0); i < c.SlotCount; i++ {
		store32(b, l.slots+int(i)*l.stride+4, 1)
		if !r.enqueue(uint64(i)) {
			panic("initial free ring capacity mismatch")
		}
	}
	store64(b, 104, uint64(c.SlotCount))
	store32(b, 0, magic)
}

func validateHeader(b []byte, c PoolConfig, l layout) error {
	if len(b) != l.total || load32(b, 0) != magic || binary.LittleEndian.Uint16(b[4:6]) != 1 {
		return fmt.Errorf("invalid SHM header")
	}
	for i, v := range []uint32{c.SlotSize, c.SlotCount, c.BucketCount, c.RingCap} {
		if load32(b, 8+4*i) != v {
			return fmt.Errorf("SHM configuration mismatch")
		}
	}
	for i, v := range []int{l.stride, l.free, l.meta, l.rings, l.slots, l.total} {
		if load64(b, 24+8*i) != uint64(v) {
			return fmt.Errorf("SHM layout mismatch")
		}
	}
	for i := uint32(0); i < c.BucketCount; i++ {
		if load64(b, l.meta+int(i)*metaSize+24) != uint64(l.rings+int(i)*l.ringStride) {
			return fmt.Errorf("SHM bucket %d layout mismatch", i)
		}
	}
	return nil
}
