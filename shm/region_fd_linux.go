package shm

import (
	"fmt"
	"syscall"
)

// OpenShmPoolFD maps a descriptor inherited from the harness. The first
// process initializes it; all later processes validate rather than truncate it.
// No path is involved. The caller owns the descriptor and initialization order.
// OpenShmPoolFD 从文件描述符初始化或重开共享池映射。
// 参数：cfg 为用于本次操作的配置；fd 为底层共享内存文件描述符；create 为是否初始化共享区。
// 返回：底层共享对象池；操作失败原因，成功时为 nil。
func OpenShmPoolFD(cfg PoolConfig, fd int, create bool) (*ShmPool, error) {
	l, err := calculate(cfg)
	if err != nil {
		return nil, err
	}
	var stat syscall.Stat_t
	if err := syscall.Fstat(fd, &stat); err != nil {
		return nil, err
	}
	if create {
		if stat.Size != 0 {
			return nil, fmt.Errorf("refusing to reinitialize nonempty SHM descriptor")
		}
		if err := syscall.Ftruncate(fd, int64(l.total)); err != nil {
			return nil, err
		}
	} else if stat.Size != int64(l.total) {
		return nil, fmt.Errorf("SHM descriptor size %d, want %d", stat.Size, l.total)
	}
	b, err := syscall.Mmap(fd, 0, l.total, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	if create {
		initialize(b, cfg, l)
	} else if err := validateHeader(b, cfg, l); err != nil {
		_ = syscall.Munmap(b)
		return nil, err
	}
	return &ShmPool{cfg: cfg, l: l, data: b, closeRegion: func() error { return syscall.Munmap(b) }}, nil
}
