package config

import (
	"fmt"
	"os"
	"strconv"
	"time"
)

type Limits struct {
	MaxInflightEvents, WorkerCount, MaxInflightDispatch, QueueCapacity int
	DispatchTimeout, AcceptDeadline                                    time.Duration
}

func Defaults() Limits { return Limits{128, 8, 4, 32, 100 * time.Millisecond, 500 * time.Millisecond} }
func Load() (Limits, error) {
	l := Defaults()
	for _, p := range []struct {
		name  string
		value *int
		max   int
	}{
		{"MAX_INFLIGHT_EVENTS", &l.MaxInflightEvents, 65536}, {"CONSUMER_WORKERS", &l.WorkerCount, 256}, {"MAX_INFLIGHT_DISPATCH", &l.MaxInflightDispatch, 1024}, {"TASK_QUEUE_CAPACITY", &l.QueueCapacity, 2048}} {
		if s, ok := os.LookupEnv(p.name); ok {
			n, e := strconv.Atoi(s)
			if e != nil || n < 1 || n > p.max {
				return l, fmt.Errorf("%s must be 1..%d", p.name, p.max)
			}
			*p.value = n
		}
	}
	for k, v := range map[string]*time.Duration{"DISPATCH_TIMEOUT": &l.DispatchTimeout, "TASK_ACCEPT_DEADLINE": &l.AcceptDeadline} {
		if s, ok := os.LookupEnv(k); ok {
			d, e := time.ParseDuration(s)
			if e != nil || d < time.Millisecond || d > time.Minute {
				return l, fmt.Errorf("%s must be 1ms..1m", k)
			}
			*v = d
		}
	}
	return l, nil
}
