package config_test

import (
	"testing"
	"time"
	"triggerEngine/internal/platform/config"
)

func TestLimits(t *testing.T) {
	for _, key := range []string{"MAX_INFLIGHT_EVENTS", "CONSUMER_WORKERS", "MAX_INFLIGHT_DISPATCH", "TASK_QUEUE_CAPACITY", "DISPATCH_TIMEOUT", "TASK_ACCEPT_DEADLINE"} {
		t.Run(key, func(t *testing.T) {
			for _, v := range []string{"0", "-1", "0ms", "-1ms", "90m", "9999999", ""} {
				t.Setenv(key, v)
				if _, err := config.Load(); err == nil {
					t.Fatal(v)
				}
			}
		})
	}
	t.Setenv("MAX_INFLIGHT_DISPATCH", "32")
	t.Setenv("DISPATCH_TIMEOUT", "80ms")
	l, e := config.Load()
	if e != nil || l.MaxInflightDispatch != 32 || l.DispatchTimeout != 80*time.Millisecond || l.AcceptDeadline != 500*time.Millisecond {
		t.Fatal(l, e)
	}
}
