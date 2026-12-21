package eventconsumer

import (
	"context"
	"log/slog"
	c "triggerEngine/pkg/contract"
)

type Trigger interface {
	Match(c.Event) []c.TaskInstance
}
type Scheduler interface {
	Schedule(context.Context, c.TaskInstance)
}

func Run(ctx context.Context, events <-chan c.Event, index Trigger, s Scheduler) {
	jobs := make(chan c.TaskInstance, 256)
	for range 8 {
		go func() {
			for t := range jobs {
				s.Schedule(ctx, t)
			}
		}()
	}
	defer close(jobs)
	for {
		select {
		case <-ctx.Done():
			return
		case e := <-events:
			if e.EventID == "" || e.EventName == "" || e.SessionID == "" || e.Bucket == "" || e.Key == "" || e.DataRef == "" {
				slog.Warn("invalid event")
				continue
			}
			for _, t := range index.Match(e) {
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
