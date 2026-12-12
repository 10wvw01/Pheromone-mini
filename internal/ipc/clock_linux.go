//go:build linux

package ipc

import "triggerEngine/internal/timing"

// MonotonicNowNS 读取单调时钟的纳秒值。
// 返回：自单调时钟起点累计的纳秒数及系统调用错误。
func MonotonicNowNS() (uint64, error) { return timing.MonotonicNowNS() }

// MonotonicRawNowNS 读取未校准单调时钟的纳秒值。
// 返回：自原始单调时钟起点累计的纳秒数及系统调用错误。
func MonotonicRawNowNS() (uint64, error) { return timing.MonotonicRawNowNS() }
