package sdk

import (
	"context"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
)

type Client interface {
	Get(context.Context, string) ([]byte, error)
	Write(context.Context, c.Message) (string, error)
}
type Session struct {
	Client
	ID string
}

func (s Session) Put(ctx context.Context, b, k string, data []byte) (string, error) {
	return s.Write(ctx, c.Message{SessionID: s.ID, Bucket: b, Key: k, Payload: data, Start: timing.Stamp()})
}
