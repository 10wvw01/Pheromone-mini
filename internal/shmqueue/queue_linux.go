//go:build linux

package shmqueue

import (
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"
)

const (
	queueMagic      uint64 = 0x504f433153484d51 // POC1SHMQ
	queueVersion    uint32 = 2
	headerBytes            = 64
	slotHeaderBytes        = 40

	slotEmpty   uint32 = 0
	slotWriting uint32 = 1
	slotReady   uint32 = 2
	slotLeased  uint32 = 3
)

var (
	ErrEmpty   = errors.New("queue empty")
	ErrTimeout = errors.New("queue write timeout")
	ErrClosed  = errors.New("queue closed")

	processHandlesMu sync.Mutex
	processHandles   = make(map[string]*processHandle)
)

type processHandle struct {
	fd   int
	refs int
	mu   sync.Mutex // One process-local mutex per SHM object; fcntl locks are process-associated.
}

type Queue struct {
	name     string
	handle   *processHandle
	mem      []byte
	capacity uint32
	maxBytes uint32
	slotSize uint32
	closed   bool
	closeMu  sync.Mutex
}

func registerProcessHandle(name string, fd int) *processHandle {
	processHandlesMu.Lock()
	defer processHandlesMu.Unlock()
	if h := processHandles[name]; h != nil {
		h.refs++
		_ = syscall.Close(fd)
		return h
	}
	h := &processHandle{fd: fd, refs: 1}
	processHandles[name] = h
	return h
}

func acquireProcessHandle(name string) (*processHandle, error) {
	processHandlesMu.Lock()
	defer processHandlesMu.Unlock()
	if h := processHandles[name]; h != nil {
		h.refs++
		return h, nil
	}
	fd, err := posixSHMOpen(name, syscall.O_RDWR, 0)
	if err != nil {
		return nil, fmt.Errorf("shm_open attach: %w", err)
	}
	h := &processHandle{fd: fd, refs: 1}
	processHandles[name] = h
	return h, nil
}

func releaseProcessHandleLocked(name string, h *processHandle) error {
	// Caller holds h.mu. Closing any descriptor for a file releases all
	// process-associated POSIX record locks on that file.
	processHandlesMu.Lock()
	defer processHandlesMu.Unlock()
	if current := processHandles[name]; current != h {
		return errors.New("process handle registry mismatch")
	}
	h.refs--
	if h.refs > 0 {
		return nil
	}
	delete(processHandles, name)
	return syscall.Close(h.fd)
}

func releaseProcessHandle(name string, h *processHandle) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	return releaseProcessHandleLocked(name, h)
}

func CreateQueue(name string, capacity, maxBytes uint32) (*Queue, error) {
	if err := validateName(name); err != nil {
		return nil, err
	}
	if capacity == 0 || capacity > 65536 || maxBytes == 0 || maxBytes > 65536 {
		return nil, errors.New("capacity and maxBytes must be in [1,65536]")
	}
	slotSize := align8(uint32(slotHeaderBytes) + maxBytes)
	total := int64(headerBytes) + int64(capacity)*int64(slotSize)
	fd, err := posixSHMOpen(name, syscall.O_CREAT|syscall.O_EXCL|syscall.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("shm_open create: %w", err)
	}
	cleanup := func() { _ = syscall.Close(fd); _ = posixSHMUnlink(name) }
	if err := posixFtruncate(fd, total); err != nil {
		cleanup()
		return nil, fmt.Errorf("ftruncate: %w", err)
	}
	mem, err := syscall.Mmap(fd, 0, int(total), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("mmap: %w", err)
	}
	clear(mem)
	binary.LittleEndian.PutUint64(mem[0:8], queueMagic)
	binary.LittleEndian.PutUint32(mem[8:12], queueVersion)
	binary.LittleEndian.PutUint32(mem[12:16], capacity)
	binary.LittleEndian.PutUint32(mem[16:20], slotSize)
	binary.LittleEndian.PutUint32(mem[20:24], maxBytes)
	h := registerProcessHandle(name, fd)
	return &Queue{name: name, handle: h, mem: mem, capacity: capacity, maxBytes: maxBytes, slotSize: slotSize}, nil
}

func OpenQueue(name string) (*Queue, error) {
	if err := validateName(name); err != nil {
		return nil, err
	}
	h, err := acquireProcessHandle(name)
	if err != nil {
		return nil, err
	}
	var st syscall.Stat_t
	if err := syscall.Fstat(h.fd, &st); err != nil {
		_ = releaseProcessHandle(name, h)
		return nil, err
	}
	if st.Size < headerBytes {
		_ = releaseProcessHandle(name, h)
		return nil, errors.New("shared memory object too small")
	}
	mem, err := syscall.Mmap(h.fd, 0, int(st.Size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		_ = releaseProcessHandle(name, h)
		return nil, fmt.Errorf("mmap attach: %w", err)
	}
	if binary.LittleEndian.Uint64(mem[0:8]) != queueMagic || binary.LittleEndian.Uint32(mem[8:12]) != queueVersion {
		_ = syscall.Munmap(mem)
		_ = releaseProcessHandle(name, h)
		return nil, errors.New("invalid queue magic/version")
	}
	capacity := binary.LittleEndian.Uint32(mem[12:16])
	slotSize := binary.LittleEndian.Uint32(mem[16:20])
	maxBytes := binary.LittleEndian.Uint32(mem[20:24])
	expected := int64(headerBytes) + int64(capacity)*int64(slotSize)
	if capacity == 0 || capacity > 65536 || maxBytes == 0 || maxBytes > 65536 || slotSize != align8(uint32(slotHeaderBytes)+maxBytes) || expected != st.Size {
		_ = syscall.Munmap(mem)
		_ = releaseProcessHandle(name, h)
		return nil, errors.New("invalid queue layout")
	}
	return &Queue{name: name, handle: h, mem: mem, capacity: capacity, maxBytes: maxBytes, slotSize: slotSize}, nil
}

func validateName(name string) error {
	if len(name) < 2 || len(name) > 255 || name[0] != '/' {
		return fmt.Errorf("POSIX SHM name must start with '/': %q", name)
	}
	for _, r := range name[1:] {
		if r == '/' || r == 0 {
			return fmt.Errorf("POSIX SHM name cannot contain another '/': %q", name)
		}
	}
	return nil
}

func (q *Queue) Close() error {
	if q == nil {
		return nil
	}
	q.closeMu.Lock()
	defer q.closeMu.Unlock()
	if q.closed {
		return nil
	}
	// Serialize with active operations before unmapping memory or releasing the
	// shared descriptor. lock() uses the same closeMu -> handle.mu lock order.
	q.handle.mu.Lock()
	defer q.handle.mu.Unlock()
	q.closed = true
	unmapErr := syscall.Munmap(q.mem)
	releaseErr := releaseProcessHandleLocked(q.name, q.handle)
	if unmapErr != nil {
		return unmapErr
	}
	return releaseErr
}

func UnlinkQueue(name string) error {
	// Unlinking while this process still owns a descriptor permits the name to be
	// recreated while the old descriptor remains registered, splitting lock and
	// mapping identity. Require all local handles to close first.
	processHandlesMu.Lock()
	defer processHandlesMu.Unlock()
	if processHandles[name] != nil {
		return errors.New("close all local queue handles before shm_unlink")
	}
	return posixSHMUnlink(name)
}

// lockUntil uses nonblocking record locks and a bounded retry interval. A
// suspended (not just exited) peer must not stall a writer indefinitely.
func (q *Queue) lockUntil(deadline time.Time) error {
	if q == nil {
		return ErrClosed
	}
	for {
		if q.closeMu.TryLock() {
			if q.closed {
				q.closeMu.Unlock()
				return ErrClosed
			}
			if q.handle.mu.TryLock() {
				q.closeMu.Unlock()
				lk := syscall.Flock_t{Type: syscall.F_WRLCK, Whence: int16(io.SeekStart), Start: 0, Len: 1}
				err := syscall.FcntlFlock(uintptr(q.handle.fd), syscall.F_SETLK, &lk)
				if err == nil {
					return nil
				}
				q.handle.mu.Unlock()
				if err != syscall.EINTR && err != syscall.EAGAIN && err != syscall.EACCES {
					return fmt.Errorf("fcntl lock: %w", err)
				}
			} else {
				q.closeMu.Unlock()
			}
		}
		remaining := time.Until(deadline)
		if remaining <= 0 {
			return ErrTimeout
		}
		time.Sleep(min(remaining, time.Millisecond))
	}
}

func (q *Queue) lock() error {
	return q.lockUntil(time.Now().Add(time.Second))
}

func (q *Queue) unlock() error {
	lk := syscall.Flock_t{Type: syscall.F_UNLCK, Whence: int16(io.SeekStart), Start: 0, Len: 1}
	err := syscall.FcntlFlock(uintptr(q.handle.fd), syscall.F_SETLK, &lk)
	q.handle.mu.Unlock()
	if err != nil {
		return fmt.Errorf("fcntl unlock: %w", err)
	}
	return nil
}

func (q *Queue) withLock(fn func() error) error {
	return q.withLockUntil(time.Now().Add(time.Second), fn)
}

func (q *Queue) withLockUntil(deadline time.Time, fn func() error) error {
	if err := q.lockUntil(deadline); err != nil {
		return err
	}
	defer q.unlock()
	return fn()
}

func (q *Queue) head() uint64       { return atomic.LoadUint64((*uint64)(unsafe.Pointer(&q.mem[24]))) }
func (q *Queue) tail() uint64       { return atomic.LoadUint64((*uint64)(unsafe.Pointer(&q.mem[32]))) }
func (q *Queue) setHead(v uint64)   { atomic.StoreUint64((*uint64)(unsafe.Pointer(&q.mem[24])), v) }
func (q *Queue) setTail(v uint64)   { atomic.StoreUint64((*uint64)(unsafe.Pointer(&q.mem[32])), v) }
func (q *Queue) incRecoveries()     { p := (*uint64)(unsafe.Pointer(&q.mem[40])); atomic.AddUint64(p, 1) }
func (q *Queue) Recoveries() uint64 { return atomic.LoadUint64((*uint64)(unsafe.Pointer(&q.mem[40]))) }

func (q *Queue) slotOffset(seq uint64) int {
	return headerBytes + int(seq%uint64(q.capacity))*int(q.slotSize)
}
func (q *Queue) slotState(off int) uint32 {
	return atomic.LoadUint32((*uint32)(unsafe.Pointer(&q.mem[off])))
}
func (q *Queue) setSlotState(off int, v uint32) {
	atomic.StoreUint32((*uint32)(unsafe.Pointer(&q.mem[off])), v)
}
func (q *Queue) slotSeq(off int) uint64 {
	return atomic.LoadUint64((*uint64)(unsafe.Pointer(&q.mem[off+8])))
}
func (q *Queue) setSlotSeq(off int, v uint64) {
	atomic.StoreUint64((*uint64)(unsafe.Pointer(&q.mem[off+8])), v)
}

// recoverLocked repairs interrupted operations. Caller must hold the fcntl lock.
func (q *Queue) recoverLocked() error {
	head, tail := q.head(), q.tail()
	if tail < head || tail-head > uint64(q.capacity) {
		return fmt.Errorf("corrupt queue counters: head=%d tail=%d capacity=%d", head, tail, q.capacity)
	}
	for seq := head; seq < tail; seq++ {
		off := q.slotOffset(seq)
		state := q.slotState(off)
		if q.slotSeq(off) != seq+1 {
			return fmt.Errorf("slot sequence mismatch at %d", seq)
		}
		switch state {
		case slotReady:
		case slotLeased:
			// A lease without a deadline is an interrupted in-critical-section read.
			// A normal delivery lease is restored only after its deadline expires.
			if until := q.slotLeaseUntil(off); until == 0 || until <= time.Now().UnixNano() {
				q.setSlotState(off, slotReady)
				q.clearSlotLease(off)
				q.incRecoveries()
			}
		default:
			return fmt.Errorf("invalid committed slot state=%d seq=%d", state, seq)
		}
	}
	if tail-head < uint64(q.capacity) {
		off := q.slotOffset(tail)
		state := q.slotState(off)
		switch state {
		case slotWriting:
			// Producer died before publishing READY; discard this uncommitted partial write.
			q.setSlotState(off, slotEmpty)
			q.clearSlotLease(off)
			binary.LittleEndian.PutUint32(q.mem[off+4:off+8], 0)
			q.incRecoveries()
		case slotReady:
			// Producer died after publishing READY but before advancing tail; finish commit.
			if q.slotSeq(off) == tail+1 {
				q.setTail(tail + 1)
				q.incRecoveries()
			} else {
				q.setSlotState(off, slotEmpty)
			}
		case slotEmpty:
		default:
			q.setSlotState(off, slotEmpty)
			q.incRecoveries()
		}
	}
	return nil
}

func (q *Queue) Recover() error { return q.withLock(q.recoverLocked) }

// Layout returns immutable queue configuration.
func (q *Queue) Layout() (uint32, uint32) { return q.capacity, q.maxBytes }

// HasReady performs a bounded recovery/check for the notification service.
func (q *Queue) HasReady() (bool, error) {
	var ready bool
	err := q.withLockUntil(time.Now().Add(10*time.Millisecond), func() error {
		if err := q.recoverLocked(); err != nil {
			return err
		}
		ready = q.head() != q.tail() && q.slotState(q.slotOffset(q.head())) == slotReady
		return nil
	})
	return ready, err
}

func (q *Queue) Write(payload []byte, timeout time.Duration) error {
	if len(payload) > int(q.maxBytes) {
		return fmt.Errorf("payload too large: %d > %d", len(payload), q.maxBytes)
	}
	deadline := time.Now().Add(timeout)
	for {
		full := false
		err := q.withLockUntil(deadline, func() error {
			if err := q.recoverLocked(); err != nil {
				return err
			}
			head, tail := q.head(), q.tail()
			if tail-head >= uint64(q.capacity) {
				full = true
				return nil
			}
			off := q.slotOffset(tail)
			q.setSlotState(off, slotWriting)
			binary.LittleEndian.PutUint32(q.mem[off+4:off+8], uint32(len(payload)))
			q.setSlotSeq(off, tail+1)
			copy(q.mem[off+slotHeaderBytes:off+slotHeaderBytes+len(payload)], payload)
			q.setSlotState(off, slotReady)
			q.setTail(tail + 1)
			return nil
		})
		if err != nil {
			return err
		}
		if !full {
			return nil
		}
		if timeout <= 0 || !time.Now().Before(deadline) {
			return ErrTimeout
		}
		time.Sleep(min(time.Until(deadline), time.Millisecond))
	}
}

func (q *Queue) Read() ([]byte, error) {
	var result []byte
	err := q.withLock(func() error {
		if err := q.recoverLocked(); err != nil {
			return err
		}
		head, tail := q.head(), q.tail()
		if head == tail {
			return ErrEmpty
		}
		off := q.slotOffset(head)
		state := q.slotState(off)
		if state == slotLeased {
			return ErrLeased
		}
		if state != slotReady {
			return fmt.Errorf("head slot is not READY: state=%d", state)
		}
		n := binary.LittleEndian.Uint32(q.mem[off+4 : off+8])
		if n > q.maxBytes {
			return fmt.Errorf("invalid payload length %d", n)
		}
		q.setSlotState(off, slotLeased)
		result = append([]byte(nil), q.mem[off+slotHeaderBytes:off+slotHeaderBytes+int(n)]...)
		// Legacy destructive pop for simple tests. Reliable task delivery uses Lease/ACK.
		q.setHead(head + 1)
		q.setSlotState(off, slotEmpty)
		q.clearSlotLease(off)
		return nil
	})
	return result, err
}

// Depth is a non-consuming diagnostic count, including leased messages.
func (q *Queue) Depth() (uint64, error) {
	var n uint64
	err := q.withLock(func() error {
		if err := q.recoverLocked(); err != nil {
			return err
		}
		n = q.tail() - q.head()
		return nil
	})
	return n, err
}
