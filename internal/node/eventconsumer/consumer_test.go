package eventconsumer

import (
	"context"
	"sync/atomic"
	"testing"
	"time"
	"triggerEngine/internal/node/trigger"
	c "triggerEngine/pkg/contract"
)

type fake struct {
	calls atomic.Int32
	got   chan c.TaskInstance
}

func (f *fake) Subscribe(ctx context.Context) (func() (c.Event, bool), error) {
	ch := make(chan c.Event, 2)
	if f.calls.Add(1) == 1 {
		close(ch)
	} else {
		ch <- c.Event{}
		ch <- c.Event{SessionID: "s", EventID: "e", Bucket: "b", Key: "k", DataRef: "d"}
	}
	return func() (c.Event, bool) {
		select {
		case e, ok := <-ch:
			return e, ok
		case <-ctx.Done():
			return c.Event{}, false
		}
	}, nil
}
func (f *fake) Schedule(ctx context.Context, t c.TaskInstance) { f.got <- t }
func TestReconnect(t *testing.T) {
	ctx, stop := context.WithCancel(t.Context())
	defer stop()
	v := new(Consumer)
	i := new(trigger.Index)
	i.Install(&trigger.Snapshot{Immediate: map[string][]trigger.Rule{"b": {{App: "x"}}}})
	f := &fake{got: make(chan c.TaskInstance, 2)}
	done := make(chan struct{})
	go func() { defer close(done); v.Run(ctx, f, i, f) }()
	select {
	case x := <-f.got:
		if x.EventID != "e" || f.calls.Load() != 2 || !v.Ready.Load() || v.Counts()["received"] != 1 {
			t.Fatal(x)
		}
	case <-time.After(3 * time.Second):
		t.Fatal("reconnect")
	}
	stop()
	<-done
	if v.Ready.Load() {
		t.Fatal("ready after shutdown")
	}
}
