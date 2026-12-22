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
	p := &Pool{}
	b := &bus{p: p}
	p.Bus = b
	m := c.Message{SessionID: "s", Bucket: "x", Key: "y", Payload: []byte("hello")}
	x, e := p.Put(t.Context(), m)
	if e == nil || x.Status != "FAILED" || !x.Committed {
		t.Fatal(x)
	}
	m.Key = "z"
	y, e := p.Put(t.Context(), m)
	if e == nil || b.calls != 2 || x.Ref == y.Ref {
		t.Fatal(y)
	}
}

type sink chan c.Event

func (s sink) Publish(_ context.Context, e c.Event) error { s <- e; return nil }
func TestTerminal(t *testing.T) {
	s := make(sink, 3)
	p := &Pool{Bus: s}
	if _, err := p.Put(t.Context(), c.Message{}); err == nil || len(s) != 0 {
		t.Fatal("invalid write")
	}
	for _, key := range []string{"unmatched", "output"} {
		r, err := p.Put(t.Context(), c.Message{SessionID: "s", Bucket: "b", Key: key, Payload: []byte("x")})
		if err != nil || !r.Committed || r.Status != "PUBLISHED" || len(s) != 1 {
			t.Fatal(r)
		}
		e := <-s
		if e.EventID == "" || e.SessionID != "s" || e.Bucket != "b" || e.Key != key || e.DataRef != r.Ref {
			t.Fatal(e)
		}
	}
}
