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

// MonotonicNowNS 读取 Linux 单调时钟纳秒值。
// 返回：单调时钟纳秒值及系统调用错误。
func MonotonicNowNS() (uint64, error) {
	return clockNowNS(clockMonotonic)
}

// MonotonicRawNowNS 读取 Linux 原始单调时钟纳秒值。
// 返回：原始单调时钟纳秒值及系统调用错误。
func MonotonicRawNowNS() (uint64, error) {
	return clockNowNS(clockMonotonicRaw)
}

// clockNowNS 调用系统时钟并换算为纳秒。
// 参数：clock 为该操作所述的数值。
// 返回：指定系统时钟的纳秒值及系统调用错误。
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
