package queue

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"syscall"
)

const linuxSHMDirectory = "/dev/shm"

type sharedMemory struct {
	data []byte
}

// sharedMemoryPath 把共享对象名称转换为文件路径。
// 参数：name 为该操作生成或使用的文本。
// 返回：共享对象在操作系统中的文件路径及名称校验错误。
func sharedMemoryPath(name string) (string, error) {
	// Linux implements the POSIX SHM namespace on the /dev/shm tmpfs.
	base, ok := strings.CutPrefix(name, "/")
	if !ok || base == "" || base == "." || base == ".." ||
		len(base) > 255 || strings.ContainsAny(base, "/\x00") {
		return "", fmt.Errorf("invalid POSIX shared memory name %q", name)
	}
	return filepath.Join(linuxSHMDirectory, base), nil
}

// mapSharedMemory creates an exclusive object or maps an existing object of
// the exact configured size. Recovery never truncates an existing object.
// mapSharedMemory 建立或重开共享内存映射。
// 参数：name 为该操作生成或使用的文本；size 为待申请、处理或比较的大小；create 为是否初始化共享区。
// 返回：指向 sharedMemory 的引用；操作失败原因，成功时为 nil。
func mapSharedMemory(name string, size int, create bool) (*sharedMemory, error) {
	path, err := sharedMemoryPath(name)
	if err != nil {
		return nil, err
	}
	if size <= 0 {
		return nil, fmt.Errorf("invalid shared memory size %d", size)
	}
	flags := os.O_RDWR | syscall.O_NOFOLLOW | syscall.O_NONBLOCK
	if create {
		flags |= os.O_CREATE | os.O_EXCL
	}
	file, err := os.OpenFile(path, flags, 0600)
	if err != nil {
		return nil, fmt.Errorf("open shared memory %s: %w", name, err)
	}
	defer file.Close()

	if create {
		err = syscall.Fallocate(int(file.Fd()), 0, 0, int64(size))
	}
	var memory *sharedMemory
	if err == nil {
		memory, err = mapSharedMemoryFile(file, size, true)
	}
	if err != nil {
		if create {
			err = errors.Join(err, os.Remove(path))
		}
		return nil, fmt.Errorf("map shared memory %s: %w", name, err)
	}
	return memory, nil
}

// mapSharedMemoryFile 从已授权的文件描述符映射共享区。只读映射供观察者使用，
// 写入者必须持有可读写描述符。文件由调用方管理，可在映射建立后关闭。
func mapSharedMemoryFile(file *os.File, size int, writable bool) (*sharedMemory, error) {
	info, err := file.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errors.New("object is not a regular shared memory file")
	}
	if size <= 0 || info.Size() != int64(size) {
		return nil, fmt.Errorf("object size is %d, expected %d", info.Size(), size)
	}
	protection := syscall.PROT_READ
	if writable {
		protection |= syscall.PROT_WRITE
	}
	data, err := syscall.Mmap(int(file.Fd()), 0, size, protection, syscall.MAP_SHARED)
	if err != nil {
		return nil, err
	}
	return &sharedMemory{data: data}, nil
}

// close 解除映射并关闭底层文件资源。
// 返回：操作失败原因，成功时为 nil。
func (m *sharedMemory) close() error {
	if m.data == nil {
		return nil
	}
	if err := syscall.Munmap(m.data); err != nil {
		return err
	}
	m.data = nil
	return nil
}

// unlinkSharedMemory 从共享内存命名空间删除对象。
// 参数：name 为该操作生成或使用的文本。
// 返回：操作失败原因，成功时为 nil。
func unlinkSharedMemory(name string) error {
	path, err := sharedMemoryPath(name)
	if err != nil {
		return err
	}
	return os.Remove(path)
}

// acquireInstanceLock 取得 Queue 实例排他锁。
// 参数：path 为要访问的文件或套接字路径。
// 返回：指向 os.File 的引用；操作失败原因，成功时为 nil。
func acquireInstanceLock(path string) (*os.File, error) {
	file, err := os.OpenFile(path, os.O_RDWR|os.O_CREATE|syscall.O_NOFOLLOW, 0600)
	if err != nil {
		return nil, fmt.Errorf("open Queue lock: %w", err)
	}
	if err := syscall.Flock(int(file.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return nil, fmt.Errorf("acquire Queue lock: %w", errors.Join(err, file.Close()))
	}
	// Keep the inode until administrators explicitly clean the environment.
	// Closing the descriptor releases the lock without a pathname race.
	return file, nil
}
