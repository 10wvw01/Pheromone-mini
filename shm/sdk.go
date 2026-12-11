package shm

import (
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
)

type ObjRef struct {
	Slot, Gen   uint32
	Key         uint64
	Len, Bucket uint32
}

func (r ObjRef) String() string {
	var b [24]byte
	binary.LittleEndian.PutUint32(b[0:4], r.Slot)
	binary.LittleEndian.PutUint32(b[4:8], r.Gen)
	binary.LittleEndian.PutUint64(b[8:16], r.Key)
	binary.LittleEndian.PutUint32(b[16:20], r.Len)
	binary.LittleEndian.PutUint32(b[20:24], r.Bucket)
	return "shm://v1/" + hex.EncodeToString(b[:])
}

func ParseObjRef(token string) (ObjRef, error) {
	s, ok := strings.CutPrefix(token, "shm://v1/")
	if !ok || len(s) != 48 {
		return ObjRef{}, fmt.Errorf("invalid SHM ObjRef")
	}
	b, err := hex.DecodeString(s)
	if err != nil {
		return ObjRef{}, err
	}
	return ObjRef{binary.LittleEndian.Uint32(b[:4]), binary.LittleEndian.Uint32(b[4:8]), binary.LittleEndian.Uint64(b[8:16]), binary.LittleEndian.Uint32(b[16:20]), binary.LittleEndian.Uint32(b[20:24])}, nil
}

type WriteHook interface {
	OnWrite(r *ObjRef, sdk *DataSdk)
}

type WriteHookFunc func(*ObjRef, *DataSdk)

func (f WriteHookFunc) OnWrite(r *ObjRef, sdk *DataSdk) { f(r, sdk) }

type DataSdk struct {
	pool       *ShmPool
	mu         sync.RWMutex
	hook       WriteHook
	onPutStart func()
}

func NewDataSdk(pool *ShmPool) *DataSdk { return &DataSdk{pool: pool} }

func NewDataSdkWithHook(pool *ShmPool, hook WriteHook) *DataSdk {
	return &DataSdk{pool: pool, hook: hook}
}

// NewDataSdkWithObservedPut installs a synchronous Put-entry observer.
func NewDataSdkWithObservedPut(pool *ShmPool, hook WriteHook, onStart func()) *DataSdk {
	return &DataSdk{pool: pool, hook: hook, onPutStart: onStart}
}

func (s *DataSdk) SetHook(hook WriteHook) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.hook == nil {
		s.hook = hook
	}
}

func (s *DataSdk) RouteBucket(key uint64) uint32 {
	return uint32((key * 0x9E3779B97F4A7C15 >> 48) % uint64(s.pool.cfg.BucketCount))
}

func (s *DataSdk) Stats() PoolStats { return s.pool.Stats() }

func (s *DataSdk) Put(key uint64, bytes []byte) (ObjRef, error) {
	if s.onPutStart != nil {
		s.onPutStart()
	}
	s.mu.RLock()
	hook := s.hook
	s.mu.RUnlock()
	bucket := s.RouteBucket(key)
	idx, ok := s.pool.Alloc()
	if !ok {
		return ObjRef{}, ErrPoolFull
	}
	if err := s.pool.Write(idx, key, bucket, bytes); err != nil {
		s.rollback(idx)
		return ObjRef{}, err
	}
	_, gen, _, _, _ := s.pool.SlotState(idx)
	if err := s.pool.PushBucket(bucket, idx); err != nil {
		s.rollback(idx)
		return ObjRef{}, err
	}
	ref := ObjRef{Slot: idx, Gen: gen, Key: key, Len: uint32(len(bytes)), Bucket: bucket}
	if hook != nil {
		hook.OnWrite(&ref, s)
	}
	return ref, nil
}

func (s *DataSdk) rollback(idx uint32) {
	// A racing Pin can hold the guard briefly before discovering a stale
	// reference. The unpublished slot remains owned by Put until it is freed.
	for {
		err := s.pool.release(idx, nil, false)
		if err == nil {
			return
		}
		if err != ErrBusy {
			panic(err)
		}
		runtime.Gosched()
	}
}

func (s *DataSdk) checked(r *ObjRef) ([]byte, error) {
	if r == nil {
		return nil, ErrStaleRef
	}
	slot, ok := s.pool.slot(r.Slot)
	if !ok {
		return nil, BadIndexError{r.Slot}
	}
	return slot, s.pool.checkSlot(slot, r)
}

func (p *ShmPool) checkSlot(slot []byte, r *ObjRef) error {
	if load32(slot, 4) != r.Gen {
		return ErrStaleRef
	}
	state := load32(slot, 0)
	if state != Queued && state != Consumed {
		return BadStateError{Queued, state}
	}
	if load64(slot, 8) != r.Key || load32(slot, 16) != r.Bucket || load32(slot, 20) != r.Len ||
		r.Len > p.cfg.SlotSize || load32(slot, 4) != r.Gen {
		return ErrStaleRef
	}
	return nil
}

// Get returns a borrowed zero-copy view; the caller must retain ownership or
// Pin/Unpin while using it. Never keep a slice after releasing its slot.
func (s *DataSdk) Get(r *ObjRef) ([]byte, error) {
	slot, err := s.checked(r)
	if err != nil {
		return nil, err
	}
	end := slotHeader + int(r.Len)
	return slot[slotHeader:end:end], nil
}

// Pin and Unpin are the explicit task-lifetime extension to the M03 API.
func (s *DataSdk) Pin(r *ObjRef) error {
	slot, err := s.checked(r)
	if err != nil {
		return err
	}
	for {
		n := load32(slot, 24)
		if n >= exclusive-1 {
			return ErrBusy
		}
		if atomic.CompareAndSwapUint32(u32(slot, 24), n, n+1) {
			break
		}
	}
	if _, err := s.checked(r); err != nil {
		atomic.AddUint32(u32(slot, 24), ^uint32(0))
		return err
	}
	return nil
}

func (s *DataSdk) Unpin(r *ObjRef) {
	if r == nil {
		return
	}
	slot, ok := s.pool.slot(r.Slot)
	if !ok || load32(slot, 4) != r.Gen {
		return
	}
	for {
		n := load32(slot, 24)
		if n == 0 || n >= exclusive {
			return
		}
		if atomic.CompareAndSwapUint32(u32(slot, 24), n, n-1) {
			return
		}
	}
}

func (s *DataSdk) Set(r *ObjRef, bytes []byte) error {
	slot, err := s.checked(r)
	if err != nil {
		return err
	}
	if uint64(len(bytes)) > uint64(s.pool.cfg.SlotSize) {
		return TooLargeError{uint32(len(bytes)), s.pool.cfg.SlotSize}
	}
	if !atomic.CompareAndSwapUint32(u32(slot, 24), 0, exclusive) {
		return ErrBusy
	}
	defer store32(slot, 24, 0)
	if _, err := s.checked(r); err != nil {
		return err
	}
	if state := load32(slot, 0); state != Queued {
		return BadStateError{Queued, state}
	}
	copy(slot[slotHeader:], bytes)
	r.Len = uint32(len(bytes))
	store32(slot, 20, r.Len)
	add64(s.pool.data, 88, uint64(len(bytes)))
	return nil
}

func (s *DataSdk) Delete(r *ObjRef) error {
	if r == nil {
		return ErrStaleRef
	}
	return s.pool.release(r.Slot, r, false)
}

func (s *DataSdk) MarkConsumed(r *ObjRef) {
	_ = s.Consume(r)
}

// Consume is the error-returning form used by the harness for strict checks.
func (s *DataSdk) Consume(r *ObjRef) error {
	if r == nil {
		return ErrStaleRef
	}
	return s.pool.release(r.Slot, r, true)
}
