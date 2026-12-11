//go:build !linux

package perftrace

import "errors"

func rawNow() (uint64, error) { return 0, errors.ErrUnsupported }
