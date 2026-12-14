//go:build linux && (!cgo || !perftrace_vdso)

package perftrace

import "triggerEngine/internal/timing"

// rawNow 读取 Linux 原始单调时钟。
// 返回：平台跟踪时钟的纳秒值。
func rawNow() (uint64, error) { return timing.MonotonicRawNowNS() }
