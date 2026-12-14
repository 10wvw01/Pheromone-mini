//go:build linux && !amd64 && !arm64

package perftrace

import (
	"fmt"
	"syscall"
)

func captureThreadContext() (int, int, error) {
	return syscall.Gettid(), -1, fmt.Errorf("getcpu syscall is not implemented for this Linux architecture")
}
