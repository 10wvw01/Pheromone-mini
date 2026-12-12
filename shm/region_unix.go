//go:build unix

package shm

import "syscall"

// NewShmPoolMmap 使用匿名共享映射构建池。
// 参数：cfg 为用于本次操作的配置。
// 返回：底层共享对象池；操作失败原因，成功时为 nil。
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
