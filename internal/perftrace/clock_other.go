//go:build !linux

package perftrace

import "errors"

// rawNow 提供非 Linux 平台上的跟踪时钟。
// 返回：平台跟踪时钟的纳秒值。
func rawNow() (uint64, error) { return 0, errors.ErrUnsupported }
