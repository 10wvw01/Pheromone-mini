//go:build !linux

package ipc

import "errors"

func monotonicRawNowNS() (uint64, error) {
	return 0, errors.New("CLOCK_MONOTONIC_RAW is available only on Linux")
}
