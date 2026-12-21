package main

import (
	"context"
	"time"
	"triggerEngine/pkg/taskapi"
)

// Occupy one worker and hold an admission budget during the controlled chain test.
func Hold(ctx context.Context, t taskapi.TaskContext, s taskapi.DataSDK) error {
	timer := time.NewTimer(5 * time.Minute)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.C:
		return nil
	}
}
