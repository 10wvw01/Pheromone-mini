//go:build linux && amd64

package perftrace

import (
	"syscall"
	"unsafe"
)

func captureThreadContext() (int, int, error) {
	tid := syscall.Gettid()
	var cpu, node uint32
	_, _, errno := syscall.RawSyscall(309, uintptr(unsafe.Pointer(&cpu)), uintptr(unsafe.Pointer(&node)), 0)
	if errno != 0 {
		return tid, -1, errno
	}
	return tid, int(cpu), nil
}
