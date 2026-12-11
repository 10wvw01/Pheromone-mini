//go:build linux

package timing

import (
	"fmt"
	"math"
	"syscall"
	"unsafe"
)

const (
	clockMonotonic    = 1
	clockMonotonicRaw = 4
)

func MonotonicNowNS() (uint64, error) {
	return clockNowNS(clockMonotonic)
}

func MonotonicRawNowNS() (uint64, error) {
	return clockNowNS(clockMonotonicRaw)
}

func clockNowNS(clock uintptr) (uint64, error) {
	var ts syscall.Timespec
	_, _, errno := syscall.Syscall(syscall.SYS_CLOCK_GETTIME, clock, uintptr(unsafe.Pointer(&ts)), 0)
	if errno != 0 {
		return 0, errno
	}
	if ts.Sec < 0 || ts.Nsec < 0 || ts.Nsec >= 1_000_000_000 {
		return 0, fmt.Errorf("invalid timespec returned by clock_gettime")
	}
	sec := uint64(ts.Sec)
	nsec := uint64(ts.Nsec)
	if sec > (math.MaxUint64-nsec)/1_000_000_000 {
		return 0, fmt.Errorf("clock_gettime nanoseconds overflow")
	}
	return sec*1_000_000_000 + nsec, nil
}
