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

// align64 把字节数向上取整到 64 字节边界。
// 参数：n 为该操作所述的数值。
// 返回：向上对齐后的字节数。
func align64(n uint64) uint64 { return (n + 63) &^ 63 }

// calculate 检查池配置并计算共享区布局。
// 参数：c 为槽位和桶的布局配置。
// 返回：layout 值；操作失败原因，成功时为 nil。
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

// RegionSize 计算配置对应的共享区总大小。
// 参数：c 为槽位和桶的布局配置。
// 返回：共享区需要的总字节数及配置校验错误。
func RegionSize(c PoolConfig) (int, error) {
	l, err := calculate(c)
	return l.total, err
}

// u32 把指定偏移转换为 32 位字段指针。
// 参数：b 为待访问的共享区或编码缓冲区；off 为相对于缓冲区起点的字节偏移。
// 返回：指向 uint32 的引用。
func u32(b []byte, off int) *uint32 { return (*uint32)(unsafe.Pointer(&b[off])) }

// u64 把指定偏移转换为 64 位字段指针。
// 参数：b 为待访问的共享区或编码缓冲区；off 为相对于缓冲区起点的字节偏移。
// 返回：指向 uint64 的引用。
func u64(b []byte, off int) *uint64 { return (*uint64)(unsafe.Pointer(&b[off])) }

// load32 原子读取偏移处的 32 位字段。
// 参数：b 为待访问的共享区或编码缓冲区；off 为相对于缓冲区起点的字节偏移。
// 返回：该位置原子读取的 32 位无符号值。
func load32(b []byte, off int) uint32 { return atomic.LoadUint32(u32(b, off)) }

// load64 原子读取偏移处的 64 位字段。
// 参数：b 为待访问的共享区或编码缓冲区；off 为相对于缓冲区起点的字节偏移。
// 返回：该位置原子读取的 64 位无符号值。
func load64(b []byte, off int) uint64 { return atomic.LoadUint64(u64(b, off)) }

// store32 原子写入偏移处的 32 位字段。
// 参数：b 为待访问的共享区或编码缓冲区；off 为相对于缓冲区起点的字节偏移；v 为待处理的值。
func store32(b []byte, off int, v uint32) { atomic.StoreUint32(u32(b, off), v) }

// store64 原子写入偏移处的 64 位字段。
// 参数：b 为待访问的共享区或编码缓冲区；off 为相对于缓冲区起点的字节偏移；v 为待处理的值。
func store64(b []byte, off int, v uint64) { atomic.StoreUint64(u64(b, off), v) }

// add64 原子累加偏移处的 64 位字段。
// 参数：b 为待访问的共享区或编码缓冲区；off 为相对于缓冲区起点的字节偏移；v 为待处理的值。
func add64(b []byte, off int, v uint64) { atomic.AddUint64(u64(b, off), v) }

// initialize 初始化共享池头、槽位和环。
// 参数：b 为待访问的共享区或编码缓冲区；c 为槽位和桶的布局配置；l 为layout 值。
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

// validateHeader 校验已存在共享区的头部与配置。
// 参数：b 为待访问的共享区或编码缓冲区；c 为槽位和桶的布局配置；l 为layout 值。
// 返回：操作失败原因，成功时为 nil。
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
