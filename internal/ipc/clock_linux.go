//go:build linux

package ipc

import (
	"fmt"
	"math"
	"syscall"
	"unsafe"
)

const clockMonotonicRaw = 4

func monotonicRawNowNS() (uint64, error) {
	var ts syscall.Timespec
	_, _, errno := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, uintptr(clockMonotonicRaw), uintptr(unsafe.Pointer(&ts)), 0)
	if errno != 0 {
		return 0, errno
	}
	if ts.Sec < 0 || ts.Nsec < 0 || ts.Nsec >= 1_000_000_000 {
		return 0, fmt.Errorf("invalid timespec returned by clock_gettime")
	}
	sec := uint64(ts.Sec)
	nsec := uint64(ts.Nsec)
	if sec > (math.MaxUint64-nsec)/1_000_000_000 {
		return 0, fmt.Errorf("CLOCK_MONOTONIC_RAW nanoseconds overflow")
	}
	return sec*1_000_000_000 + nsec, nil
}
