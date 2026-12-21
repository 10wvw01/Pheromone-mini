package controlpool

import (
	"context"
	"log/slog"
	c "triggerEngine/pkg/contract"
	"triggerEngine/pkg/taskapi"
)

type SmcActor struct{ SDK func(string) taskapi.DataSDK }

func (a SmcActor) Handle(ctx context.Context, m c.Message) {
	ref, e := a.SDK(m.SessionID).Put(ctx, m.Bucket, m.Key, m.Payload)
	if e != nil {
		slog.Error("control.put", "session", m.SessionID, "committed", ref != "", "error", e)
		return
	}
	slog.Debug("control.put", "session", m.SessionID, "ref", ref)
}

type Pool struct {
	Queue chan c.Message
	SDK   func(string) taskapi.DataSDK
}

func (p Pool) Run(ctx context.Context) {
	actor := SmcActor{p.SDK}
	for {
		select {
		case <-ctx.Done():
			for {
				select {
				case m, ok := <-p.Queue:
					if !ok {
						return
					}
					slog.Warn("control.cancelled", "session", m.SessionID)
				default:
					return
				}
			}
		case m, ok := <-p.Queue:
			if !ok {
				return
			}
			actor.Handle(ctx, m)
		}
	}
}
