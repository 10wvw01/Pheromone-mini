// Separate output bucket prevents IMMEDIATE from consuming its own output.
package main

import (
	"context"
	"triggerEngine/pkg/taskapi"
)

func Validate(ctx context.Context, t taskapi.TaskContext, s taskapi.DataSDK) error {
	b, e := s.Get(ctx, t.DataRef)
	if e != nil {
		return e
	}
	_, e = s.Put(ctx, "probe_results", t.FuncName, b)
	return e
}
func Fallback(ctx context.Context, t taskapi.TaskContext, s taskapi.DataSDK) error {
	return Validate(ctx, t, s)
}
func Blocked(ctx context.Context, t taskapi.TaskContext, s taskapi.DataSDK) error {
	return Validate(ctx, t, s)
}
