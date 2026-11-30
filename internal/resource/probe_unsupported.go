//go:build !linux && !windows

package resource

import (
	"context"
	"fmt"
	"runtime"

	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/timing"
)

type unsupportedProbe struct{}

func NewSystem(timing.Clock) Probe {
	return unsupportedProbe{}
}

func (unsupportedProbe) Read(context.Context, config.Domain, contract.FunctionInfo) (Snapshot, error) {
	return Snapshot{}, ReadFailure(fmt.Errorf("resource probe unavailable on %s", runtime.GOOS))
}
