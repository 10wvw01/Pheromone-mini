package eventconsumer

import (
	"context"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"
	"triggerEngine/internal/platform/config"
	c "triggerEngine/pkg/contract"
)

type Trigger interface {
	Match(c.Event) []c.TaskInstance
}
type Scheduler interface {
	Schedule(context.Context, c.TaskInstance)
}

type Source interface {
	Subscribe(context.Context) (func() (c.Event, bool), error)
}
type Consumer struct {
	Ready                              atomic.Bool
	Limits                             config.Limits
	inflight                           atomic.Int64
	failed                             atomic.Uint64
	received, matched, missed, created atomic.Uint64
}

func (v *Consumer) Status() map[string]int64 {
	return map[string]int64{"inflight": v.inflight.Load(), "failed": int64(v.failed.Load())}
}
func (v *Consumer) Counts() map[string]uint64 {
	return map[string]uint64{"received": v.received.Load(), "matched": v.matched.Load(), "missed": v.missed.Load(), "created": v.created.Load()}
}
func (v *Consumer) Run(ctx context.Context, source Source, index Trigger, s Scheduler) {
	cfg := v.Limits
	if cfg == (config.Limits{}) {
		cfg = config.Defaults()
	}
	permits := make(chan struct{}, cfg.MaxInflightEvents)
	events := make(chan c.Event, min(128, cfg.MaxInflightEvents))
	jobs := make(chan c.TaskInstance, 128)
	var workers, schedulers sync.WaitGroup
	for range cfg.WorkerCount {
		workers.Add(1)
		go func() {
			defer workers.Done()
			for e := range events {
				tasks := v.match(index, e)
				v.inflight.Add(-1)
				<-permits
				for _, t := range tasks {
					jobs <- t
				}
			}
		}()
	}
	for range max(cfg.WorkerCount, cfg.MaxInflightDispatch) {
		schedulers.Add(1)
		go func() {
			defer schedulers.Done()
			for t := range jobs {
				s.Schedule(ctx, t)
			}
		}()
	}
	defer func() { close(events); workers.Wait(); close(jobs); schedulers.Wait() }()
	for ctx.Err() == nil {
		next, err := source.Subscribe(ctx)
		if err == nil {
			v.Ready.Store(true)
			v.consume(ctx, next, events, permits)
			v.Ready.Store(false)
			if ctx.Err() == nil {
				slog.Warn("event stream closed")
			}
		} else {
			slog.Warn("subscription unavailable", "error", err)
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(time.Second):
		}
	}
}

// Reserve before decoding. The adapter never queues decoded events.
func (v *Consumer) consume(ctx context.Context, next func() (c.Event, bool), events chan<- c.Event, permits chan struct{}) {
	for ctx.Err() == nil {
		select {
		case permits <- struct{}{}:
		case <-ctx.Done():
			return
		}
		e, ok := next()
		if !ok {
			<-permits
			return
		}
		v.inflight.Add(1)
		events <- e
	}
}
func (v *Consumer) match(index Trigger, e c.Event) (tasks []c.TaskInstance) {
	defer func() {
		if x := recover(); x != nil {
			v.failed.Add(1)
			slog.Error("trigger panic", "event", e.EventID, "error", x)
		}
	}()
	if e.EventID == "" || e.SessionID == "" || e.Bucket == "" || e.Key == "" || e.DataRef == "" {
		v.failed.Add(1)
		slog.Warn("invalid event")
		return nil
	}
	v.received.Add(1)
	tasks = index.Match(e)
	if len(tasks) == 0 {
		v.missed.Add(1)
	} else {
		v.created.Add(uint64(len(tasks)))
		v.matched.Add(1)
	}
	return tasks
}
