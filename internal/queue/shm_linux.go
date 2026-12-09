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

	var data []byte
	info, err := file.Stat()
	switch {
	case err != nil:
	case !info.Mode().IsRegular():
		err = errors.New("object is not a regular shared memory file")
	case create:
		err = syscall.Fallocate(int(file.Fd()), 0, 0, int64(size))
	case info.Size() != int64(size):
		err = fmt.Errorf("object size is %d, expected %d", info.Size(), size)
	}
	if err == nil {
		data, err = syscall.Mmap(int(file.Fd()), 0, size, syscall.PROT_READ|syscall.PROT_WRITE, syscall.MAP_SHARED)
	}
	if err != nil {
		if create {
			err = errors.Join(err, os.Remove(path))
		}
		return nil, fmt.Errorf("map shared memory %s: %w", name, err)
	}
	return &sharedMemory{data: data}, nil
}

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

func unlinkSharedMemory(name string) error {
	path, err := sharedMemoryPath(name)
	if err != nil {
		return err
	}
	return os.Remove(path)
}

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
