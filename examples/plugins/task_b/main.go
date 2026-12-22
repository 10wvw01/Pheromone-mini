package main

import (
	"context"
	"fmt"
	"time"
	"triggerEngine/pkg/taskapi"
)

func TaskB(ctx context.Context, t taskapi.TaskContext, s taskapi.DataSDK) error {
	b, e := s.Get(ctx, t.DataRef)
	if e != nil {
		return e
	}
	if t.Bucket == "long" {
		time.Sleep(250 * time.Millisecond)
	}
	sum := 0
	for i := 1; i <= 20000; i++ {
		sum += i
	}
	b = fmt.Appendf(b, "|%s:%s:%d", t.FuncName, t.TaskID, sum)
	_, e = s.Put(ctx, t.Bucket, "b_output", b)
	return e
}
