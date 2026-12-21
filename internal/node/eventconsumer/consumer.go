package eventconsumer

import (
	"context"
	"log"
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
				log.Print("invalid event")
				continue
			}
			for _, t := range index.Match(e) {
				select {
				case jobs <- t:
				case <-ctx.Done():
					return
				}
			}
		}
	}
}
