package datapool

import (
	"context"
	"errors"
	"testing"
	c "triggerEngine/pkg/contract"
)

type bus struct {
	p     *Pool
	calls int
}

func (b *bus) Publish(_ context.Context, e c.Event) error {
	if v, ok := b.p.Get(e.DataRef); !ok || string(v) != "hello" {
		panic("not committed")
	}
	b.calls++
	return errors.New("offline")
}
func TestPublishFailure(t *testing.T) {
	p := &Pool{Rules: map[string]map[string]string{"x": {"y": "a"}}}
	b := &bus{p: p}
	p.Bus = b
	m := c.Message{Bucket: "x", Key: "y", Payload: []byte("hello")}
	x, e := p.Put(t.Context(), m)
	if e == nil || x.Status != "FAILED" || !x.Committed {
		t.Fatal(x)
	}
	m.Key = "z"
	y, e := p.Put(t.Context(), m)
	if e != nil || b.calls != 1 || x.Ref == y.Ref {
		t.Fatal(y)
	}
}
