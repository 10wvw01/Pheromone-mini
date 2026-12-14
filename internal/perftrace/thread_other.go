//go:build !linux

package perftrace

import "fmt"

func captureThreadContext() (int, int, error) {
	return -1, -1, fmt.Errorf("publisher OS thread context is only supported on Linux")
}
