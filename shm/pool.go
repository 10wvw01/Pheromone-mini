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

func (e TooLargeError) Error() string {
	return fmt.Sprintf("payload %d exceeds slot size %d", e.Size, e.Capacity)
}

type BadStateError struct{ Expected, Actual uint32 }

func (e BadStateError) Error() string {
	return fmt.Sprintf("expected slot state %d, got %d", e.Expected, e.Actual)
}

type BadIndexError struct{ Index uint32 }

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

func NewShmPool(cfg PoolConfig) (*ShmPool, error) {
	l, err := calculate(cfg)
	if err != nil {
		return nil, err
	}
	raw := make([]byte, l.total+63)
	off := int((-uintptr(unsafe.Pointer(&raw[0]))) & 63)
	b := raw[off : off+l.total]
	initialize(b, cfg, l)
	return &ShmPool{cfg: cfg, l: l, data: b}, nil
}

func (p *ShmPool) Config() PoolConfig { return p.cfg }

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

func (p *ShmPool) Stats() PoolStats {
	return PoolStats{load64(p.data, 72), load64(p.data, 80), load64(p.data, 88), load64(p.data, 96), load64(p.data, 104)}
}

func (p *ShmPool) slot(idx uint32) ([]byte, bool) {
	if idx >= p.cfg.SlotCount {
		return nil, false
	}
	off := p.l.slots + int(idx)*p.l.stride
	return p.data[off : off+p.l.stride], true
}

func (p *ShmPool) freeRing() Ring { return newRing(p.data[p.l.free:], p.cfg.SlotCount) }

func (p *ShmPool) bucketRing(bucket uint32) Ring {
	return newRing(p.data[p.l.rings+int(bucket)*p.l.ringStride:], p.cfg.RingCap)
}

func (p *ShmPool) meta(bucket uint32) []byte {
	off := p.l.meta + int(bucket)*metaSize
	return p.data[off : off+metaSize]
}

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

func (p *ShmPool) PushBucket(bucket, idx uint32) error {
	s, ok := p.slot(idx)
	if !ok {
		return BadIndexError{idx}
	}
	if bucket >= p.cfg.BucketCount || load32(s, 16) != bucket {
		return BadIndexError{bucket}
	}
	p.prune(bucket)
	if !atomic.CompareAndSwapUint32(u32(s, 0), Written, Queued) {
		return BadStateError{Written, load32(s, 0)}
	}
	// READY must be published before the ring sequence is visible to consumers.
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

func (p *ShmPool) live(value uint64) bool {
	s, ok := p.slot(uint32(value))
	return ok && load32(s, 4) == uint32(value>>32) && load32(s, 0) == Queued
}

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

func (p *ShmPool) SlotState(idx uint32) (state, gen uint32, key uint64, length uint32, ok bool) {
	s, ok := p.slot(idx)
	if !ok {
		return 0, 0, 0, 0, false
	}
	return load32(s, 0), load32(s, 4), load64(s, 8), load32(s, 20), true
}

// SlotBytes is a borrowed view. The caller owns the slot or holds a pin.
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
	for !p.freeRing().enqueue(uint64(idx)) {
		runtime.Gosched()
	}
	if state == Queued || state == Consumed {
		p.prune(bucket)
	}
	return nil
}

func (p *ShmPool) Free(idx uint32) { _ = p.release(idx, nil, false) }

func (p *ShmPool) MarkConsumedAndFree(idx uint32) { _ = p.release(idx, nil, true) }
