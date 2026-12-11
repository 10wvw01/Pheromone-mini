//go:build unix

package shm

import "syscall"

func NewShmPoolMmap(cfg PoolConfig) (*ShmPool, error) {
	l, err := calculate(cfg)
	if err != nil {
		return nil, err
	}
	b, err := syscall.Mmap(-1, 0, l.total, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_ANON|syscall.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	initialize(b, cfg, l)
	return &ShmPool{cfg: cfg, l: l, data: b, closeRegion: func() error { return syscall.Munmap(b) }}, nil
}
