package eventconsumer

import (
	"context"
	"log/slog"
	"sync/atomic"
	"time"
	c "triggerEngine/pkg/contract"
)

type Trigger interface {
	Match(c.Event) []c.TaskInstance
}
type Scheduler interface {
	Schedule(context.Context, c.TaskInstance)
}

type Source interface {
	Subscribe(context.Context) (<-chan c.Event, error)
}
type Consumer struct {
	Ready                              atomic.Bool
	received, matched, missed, created atomic.Uint64
}

func (v *Consumer) Counts() map[string]uint64 {
	return map[string]uint64{"received": v.received.Load(), "matched": v.matched.Load(), "missed": v.missed.Load(), "created": v.created.Load()}
}
func (v *Consumer) Run(ctx context.Context, source Source, index Trigger, s Scheduler) {
	jobs := make(chan c.TaskInstance, 256)
	for range 8 {
		go func() {
			for t := range jobs {
				s.Schedule(ctx, t)
			}
		}()
	}
	defer close(jobs)
	for ctx.Err() == nil {
		events, err := source.Subscribe(ctx)
		if err == nil {
			v.Ready.Store(true)
			v.consume(ctx, events, index, jobs)
			v.Ready.Store(false)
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
func (v *Consumer) consume(ctx context.Context, events <-chan c.Event, index Trigger, jobs chan<- c.TaskInstance) {
	for {
		select {
		case <-ctx.Done():
			return
		case e, ok := <-events:
			if !ok {
				return
			}
			if e.EventID == "" || e.SessionID == "" || e.Bucket == "" || e.Key == "" || e.DataRef == "" {
				slog.Warn("invalid event")
				continue
			}
			tasks := index.Match(e)
			v.received.Add(1)
			if len(tasks) == 0 {
				v.missed.Add(1)
			} else {
				v.created.Add(uint64(len(tasks)))
				v.matched.Add(1)
			}
			for _, t := range tasks {
				slog.Debug("trigger", "session", t.SessionID, "event", t.EventID, "task", t.TaskID)
				select {
				case jobs <- t:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}
