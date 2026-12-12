package shm

import (
	"errors"
	"fmt"
	"runtime"
	"sync/atomic"
	"unsafe"
)

const (
	Free uint32 = iota
	Allocated
	Written
	Queued
	Consumed
)

const exclusive = uint32(1 << 31)

var (
	ErrRingFull    = errors.New("shm bucket ring full")
	ErrPoolFull    = errors.New("shm pool full")
	ErrStaleRef    = errors.New("stale object reference")
	ErrAlreadyFree = errors.New("slot already free")
	ErrBusy        = errors.New("slot is pinned or being modified")
)

type TooLargeError struct{ Size, Capacity uint32 }

// Error 生成超长对象错误文本。
// 返回：用于日志或调用方诊断的错误文本。
func (e TooLargeError) Error() string {
	return fmt.Sprintf("payload %d exceeds slot size %d", e.Size, e.Capacity)
}

type BadStateError struct{ Expected, Actual uint32 }

// Error 生成非法槽位状态错误文本。
// 返回：用于日志或调用方诊断的错误文本。
func (e BadStateError) Error() string {
	return fmt.Sprintf("expected slot state %d, got %d", e.Expected, e.Actual)
}

type BadIndexError struct{ Index uint32 }

// Error 生成槽位或桶索引错误文本。
// 返回：用于日志或调用方诊断的错误文本。
func (e BadIndexError) Error() string { return fmt.Sprintf("invalid slot or bucket index %d", e.Index) }

type PoolStats struct {
	AllocFail, RingFull, WriteBytes, DoubleFree, FreeSlots uint64
}

type ShmPool struct {
	cfg         PoolConfig
	l           layout
	data        []byte
	closeRegion func() error
}

// NewShmPool 构建并初始化内存池。
// 参数：cfg 为用于本次操作的配置。
// 返回：底层共享对象池；操作失败原因，成功时为 nil。
func NewShmPool(cfg PoolConfig) (*ShmPool, error) {
	l, err := calculate(cfg)
	if err != nil {
		return nil, err
	}
	raw := make([]byte, l.total+63)
	// 从额外分配的内存中取出 64 字节对齐的共享区，以便布局中的原子字段正确对齐。
	off := int((-uintptr(unsafe.Pointer(&raw[0]))) & 63)
	b := raw[off : off+l.total]
	initialize(b, cfg, l)
	return &ShmPool{cfg: cfg, l: l, data: b}, nil
}

// Config 取得共享池配置。
// 返回：槽位和桶的布局配置。
func (p *ShmPool) Config() PoolConfig { return p.cfg }

// Close 释放池持有的映射资源。
// 返回：操作失败原因，成功时为 nil。
func (p *ShmPool) Close() error {
	if p.closeRegion != nil {
		err := p.closeRegion()
		if err != nil {
			return err
		}
		p.closeRegion = nil
	}
	p.data = nil
	return nil
}

// Stats 读取共享池统计计数。
// 返回：共享池的统计快照。
func (p *ShmPool) Stats() PoolStats {
	return PoolStats{load64(p.data, 72), load64(p.data, 80), load64(p.data, 88), load64(p.data, 96), load64(p.data, 104)}
}

// slot 按索引取得池槽位视图。
// 参数：idx 为槽位索引。
// 返回：指定槽位的字节视图及索引是否有效。
func (p *ShmPool) slot(idx uint32) ([]byte, bool) {
	if idx >= p.cfg.SlotCount {
		return nil, false
	}
	off := p.l.slots + int(idx)*p.l.stride
	return p.data[off : off+p.l.stride], true
}

// freeRing 取得空闲槽位环。
// 返回：Ring 值。
func (p *ShmPool) freeRing() Ring { return newRing(p.data[p.l.free:], p.cfg.SlotCount) }

// bucketRing 取得指定桶的就绪环。
// 参数：bucket 为桶的索引或名称。
// 返回：Ring 值。
func (p *ShmPool) bucketRing(bucket uint32) Ring {
	return newRing(p.data[p.l.rings+int(bucket)*p.l.ringStride:], p.cfg.RingCap)
}

// meta 取得指定桶的元数据视图。
// 参数：bucket 为桶的索引或名称。
// 返回：指定桶元数据的字节视图。
func (p *ShmPool) meta(bucket uint32) []byte {
	off := p.l.meta + int(bucket)*metaSize
	return p.data[off : off+metaSize]
}

// Alloc 从空闲环分配槽位。
// 返回：空闲槽位索引及是否分配成功。
func (p *ShmPool) Alloc() (uint32, bool) {
	v, ok := p.freeRing().dequeue(nil)
	if !ok {
		add64(p.data, 72, 1)
		return 0, false
	}
	idx := uint32(v)
	s, _ := p.slot(idx)
	if !atomic.CompareAndSwapUint32(u32(s, 0), Free, Allocated) {
		panic("free ring contains non-free slot")
	}
	add64(p.data, 104, ^uint64(0))
	return idx, true
}

// Write 写入槽位的对象标识、路由桶及内容。
// 参数：idx 为槽位索引；key 为用于匹配或索引数据的键；bucket 为桶的索引或名称；bytes 为待写入的对象字节。
// 返回：操作失败原因，成功时为 nil。
func (p *ShmPool) Write(idx uint32, key uint64, bucket uint32, bytes []byte) error {
	s, ok := p.slot(idx)
	if !ok {
		return BadIndexError{idx}
	}
	if bucket >= p.cfg.BucketCount {
		return BadIndexError{bucket}
	}
	if uint64(len(bytes)) > uint64(p.cfg.SlotSize) {
		return TooLargeError{uint32(len(bytes)), p.cfg.SlotSize}
	}
	if state := load32(s, 0); state != Allocated {
		return BadStateError{Allocated, state}
	}
	copy(s[slotHeader:], bytes)
	store64(s, 8, key)
	store32(s, 16, bucket)
	store32(s, 20, uint32(len(bytes)))
	store32(s, 0, Written)
	add64(p.data, 88, uint64(len(bytes)))
	return nil
}

// PushBucket 将可用对象登记到指定桶。
// 参数：bucket 为桶的索引或名称；idx 为槽位索引。
// 返回：操作失败原因，成功时为 nil。
func (p *ShmPool) PushBucket(bucket, idx uint32) error {
	s, err := p.publishSlot(bucket, idx)
	if err != nil {
		return err
	}
	p.prune(bucket)
	// READY must be published before the ring sequence is visible to consumers.
	// 环条目同时保存索引和代际，旧索引在槽位复用后可以被识别并丢弃。
	value := uint64(load32(s, 4))<<32 | uint64(idx)
	if !p.bucketRing(bucket).enqueue(value) {
		store32(s, 0, Written)
		add64(p.data, 80, 1)
		add64(p.meta(bucket), 16, 1)
		return ErrRingFull
	}
	add64(p.meta(bucket), 0, 1)
	return nil
}

// publishSlot 校验槽位 idx 的桶归属并原子发布其中的对象。
// 返回可读的槽位视图及索引、桶归属或状态错误。
func (p *ShmPool) publishSlot(bucket, idx uint32) ([]byte, error) {
	s, ok := p.slot(idx)
	if !ok {
		return nil, BadIndexError{idx}
	}
	if bucket >= p.cfg.BucketCount || load32(s, 16) != bucket {
		return nil, BadIndexError{bucket}
	}
	if !atomic.CompareAndSwapUint32(u32(s, 0), Written, Queued) {
		return nil, BadStateError{Written, load32(s, 0)}
	}
	return s, nil
}

// live 检查环条目指向的槽位代际是否仍有效。
// 参数：value 为该操作所述的数值。
// 返回：条目中的槽位仍处于对应的有效代际时为 true。
func (p *ShmPool) live(value uint64) bool {
	s, ok := p.slot(uint32(value))
	return ok && load32(s, 4) == uint32(value>>32) && load32(s, 0) == Queued
}

// PopBucket 跳过失效条目并取出桶内有效槽位。
// 参数：bucket 为桶的索引或名称。
// 返回：桶中下一个有效槽位索引及是否找到。
func (p *ShmPool) PopBucket(bucket uint32) (uint32, bool) {
	if bucket >= p.cfg.BucketCount {
		return 0, false
	}
	r := p.bucketRing(bucket)
	for {
		v, ok := r.dequeue(nil)
		if !ok {
			return 0, false
		}
		if p.live(v) {
			p.prune(bucket)
			return uint32(v), true
		}
	}
}

// prune 从桶的队首清理无效条目。
// 参数：bucket 为桶的索引或名称。
func (p *ShmPool) prune(bucket uint32) {
	if bucket >= p.cfg.BucketCount {
		return
	}
	r := p.bucketRing(bucket)
	for {
		if _, ok := r.dequeue(func(v uint64) bool { return !p.live(v) }); !ok {
			return
		}
	}
}

// SlotState 读取槽位状态、代际、对象键和长度。
// 参数：idx 为槽位索引。
// 返回：槽位状态、代际、对象键、载荷长度及索引是否有效。
func (p *ShmPool) SlotState(idx uint32) (state, gen uint32, key uint64, length uint32, ok bool) {
	s, ok := p.slot(idx)
	if !ok {
		return 0, 0, 0, 0, false
	}
	return load32(s, 0), load32(s, 4), load64(s, 8), load32(s, 20), true
}

// SlotBytes is a borrowed view. The caller owns the slot or holds a pin.
// SlotBytes 取得槽位对象的内容切片。
// 参数：idx 为槽位索引。
// 返回：槽位当前载荷的借用视图；无效槽位返回 nil。
func (p *ShmPool) SlotBytes(idx uint32) []byte {
	s, ok := p.slot(idx)
	if !ok {
		return nil
	}
	n := load32(s, 20)
	if n > p.cfg.SlotSize {
		return nil
	}
	return s[slotHeader : slotHeader+int(n) : slotHeader+int(n)]
}

// release checks generation again while holding exclusive reclamation rights.
// The high bit of ref_cnt excludes pins and other reclamation operations.
// release 校验槽位引用并将槽位归还空闲环。
// 参数：idx 为槽位索引；ref 为共享对象引用，含槽位索引和代际；consumed 为是否成功、命中或满足该函数所述条件。
// 返回：操作失败原因，成功时为 nil。
func (p *ShmPool) release(idx uint32, ref *ObjRef, consumed bool) error {
	s, ok := p.slot(idx)
	if !ok {
		return BadIndexError{idx}
	}
	if !atomic.CompareAndSwapUint32(u32(s, 24), 0, exclusive) {
		return ErrBusy
	}
	state := load32(s, 0)
	if ref != nil {
		if err := p.checkSlot(s, ref); err != nil {
			store32(s, 24, 0)
			return err
		}
	}
	if state == Free || (consumed && state != Queued && state != Consumed) {
		store32(s, 24, 0)
		add64(p.data, 96, 1)
		if state == Free {
			return ErrAlreadyFree
		}
		return BadStateError{Queued, state}
	}
	bucket := load32(s, 16)
	if consumed {
		store32(s, 0, Consumed)
		add64(p.meta(bucket), 8, 1)
	}
	atomic.AddUint32(u32(s, 4), 1)
	store32(s, 20, 0)
	store32(s, 0, Free)
	store32(s, 24, 0)
	add64(p.data, 104, 1)
	// A consumer can have reserved a free-ring cell but not yet released
	// its sequence. Wait for that in-flight operation, never lose a slot.
	// 槽位状态更新后把索引归还空闲环，后续分配可以复用该位置。
	for !p.freeRing().enqueue(uint64(idx)) {
		runtime.Gosched()
	}
	if state == Queued || state == Consumed {
		p.prune(bucket)
	}
	return nil
}

// Free 按索引回收槽位。
// 参数：idx 为槽位索引。
func (p *ShmPool) Free(idx uint32) { _ = p.release(idx, nil, false) }

// MarkConsumedAndFree 标记槽位已消费并回收。
// 参数：idx 为槽位索引。
func (p *ShmPool) MarkConsumedAndFree(idx uint32) { _ = p.release(idx, nil, true) }
