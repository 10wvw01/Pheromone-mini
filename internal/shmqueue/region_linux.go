//go:build linux

package shmqueue

import (
	"errors"
	"fmt"
	"io"
	"sync"
	"syscall"
	"time"
)

// Region is a fixed-size POSIX SHM mapping protected by the same process-shared
// fcntl record lock and process-local handle registry as Queue. The callback
// passed to WithLock must not retain the byte slice after it returns.
type Region struct {
	name    string
	handle  *processHandle
	mem     []byte
	closed  bool
	closeMu sync.Mutex
}

func CreateRegion(name string, size int64) (*Region, error) {
	if err := validateName(name); err != nil {
		return nil, err
	}
	if size <= 0 {
		return nil, errors.New("region size must be > 0")
	}
	fd, err := posixSHMOpen(name, syscall.O_CREAT|syscall.O_EXCL|syscall.O_RDWR, 0600)
	if err != nil {
		return nil, fmt.Errorf("shm_open create region: %w", err)
	}
	cleanup := func() { _ = syscall.Close(fd); _ = posixSHMUnlink(name) }
	if err := posixFtruncate(fd, size); err != nil {
		cleanup()
		return nil, fmt.Errorf("ftruncate region: %w", err)
	}
	mem, err := syscall.Mmap(fd, 0, int(size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		cleanup()
		return nil, fmt.Errorf("mmap region: %w", err)
	}
	clear(mem)
	h := registerProcessHandle(name, fd)
	return &Region{name: name, handle: h, mem: mem}, nil
}

func OpenRegion(name string) (*Region, error) {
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
	if st.Size <= 0 {
		_ = releaseProcessHandle(name, h)
		return nil, errors.New("shared region is empty")
	}
	mem, err := syscall.Mmap(h.fd, 0, int(st.Size), syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		_ = releaseProcessHandle(name, h)
		return nil, fmt.Errorf("mmap region attach: %w", err)
	}
	return &Region{name: name, handle: h, mem: mem}, nil
}

func (r *Region) Size() int {
	if r == nil {
		return 0
	}
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	if r.closed {
		return 0
	}
	return len(r.mem)
}

func (r *Region) WithLock(fn func([]byte) error) error {
	if r == nil || fn == nil {
		return ErrClosed
	}
	deadline := time.Now().Add(time.Second)
	for {
		if r.closeMu.TryLock() {
			if r.closed {
				r.closeMu.Unlock()
				return ErrClosed
			}
			if r.handle.mu.TryLock() {
				r.closeMu.Unlock()
				lk := syscall.Flock_t{Type: syscall.F_WRLCK, Whence: int16(io.SeekStart), Start: 0, Len: 1}
				err := syscall.FcntlFlock(uintptr(r.handle.fd), syscall.F_SETLK, &lk)
				if err == nil {
					break
				}
				r.handle.mu.Unlock()
				if err != syscall.EINTR && err != syscall.EAGAIN && err != syscall.EACCES {
					return fmt.Errorf("fcntl region lock: %w", err)
				}
			} else {
				r.closeMu.Unlock()
			}
		}
		if !time.Now().Before(deadline) {
			return ErrTimeout
		}
		time.Sleep(time.Millisecond)
	}
	defer func() {
		unlock := syscall.Flock_t{Type: syscall.F_UNLCK, Whence: int16(io.SeekStart), Start: 0, Len: 1}
		_ = syscall.FcntlFlock(uintptr(r.handle.fd), syscall.F_SETLK, &unlock)
		r.handle.mu.Unlock()
	}()
	return fn(r.mem)
}

func (r *Region) Close() error {
	if r == nil {
		return nil
	}
	r.closeMu.Lock()
	defer r.closeMu.Unlock()
	if r.closed {
		return nil
	}
	r.handle.mu.Lock()
	defer r.handle.mu.Unlock()
	r.closed = true
	unmapErr := syscall.Munmap(r.mem)
	releaseErr := releaseProcessHandleLocked(r.name, r.handle)
	if unmapErr != nil {
		return unmapErr
	}
	return releaseErr
}

func UnlinkRegion(name string) error { return UnlinkQueue(name) }
