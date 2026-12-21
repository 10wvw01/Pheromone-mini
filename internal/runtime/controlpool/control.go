package controlpool

import (
	"context"
	"log"
	c "triggerEngine/pkg/contract"
	"triggerEngine/pkg/taskapi"
)

type Pool struct {
	Queue chan c.Message
	SDK   func(string) taskapi.DataSDK
}

func (p Pool) Run(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case m := <-p.Queue:
			if _, e := p.SDK(m.SessionID).Put(ctx, m.Bucket, m.Key, m.Payload); e != nil {
				log.Print(m.SessionID, e)
			}
		}
	}
}
