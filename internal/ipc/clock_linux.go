//go:build linux

package ipc

import "triggerEngine/internal/timing"

func MonotonicNowNS() (uint64, error)    { return timing.MonotonicNowNS() }
func MonotonicRawNowNS() (uint64, error) { return timing.MonotonicRawNowNS() }
