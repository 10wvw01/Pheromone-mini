package eventconsumer

import (
	"context"
	"testing"
	"time"
	"triggerEngine/internal/platform/config"
	c "triggerEngine/pkg/contract"
)

type blocked struct {
	input            chan c.Event
	started, release chan struct{}
}

func (b blocked) Subscribe(ctx context.Context) (func() (c.Event, bool), error) {
	return func() (c.Event, bool) {
		select {
		case e, ok := <-b.input:
			return e, ok
		case <-ctx.Done():
			return c.Event{}, false
		}
	}, nil
}
func (b blocked) Match(e c.Event) []c.TaskInstance {
	b.started <- struct{}{}
	<-b.release
	if e.Key == "panic" {
		panic("fault")
	}
	return nil
}
func TestBackpressure(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 3*time.Second)
	defer stop()
	cfg := config.Defaults()
	cfg.MaxInflightEvents = 2
	cfg.WorkerCount = 1
	v := &Consumer{Limits: cfg}
	b := blocked{make(chan c.Event), make(chan struct{}, 3), make(chan struct{})}
	done := make(chan struct{})
	go func() { defer close(done); v.Run(ctx, b, b, new(fake)) }()
	e := c.Event{SessionID: "s", EventID: "e", Bucket: "b", Key: "panic", DataRef: "d"}
	b.input <- e
	<-b.started
	e.Key = "ok"
	b.input <- e
	select {
	case b.input <- e:
		t.Fatal("third received")
	default:
	}
	close(b.release)
	select {
	case b.input <- e:
	case <-ctx.Done():
		t.Fatal("stalled")
	}
	for range 2 {
		select {
		case <-b.started:
		case <-ctx.Done():
			t.Fatal("lost")
		}
	}
	stop()
	<-done
	if v.inflight.Load() != 0 || v.failed.Load() != 1 || v.received.Load() != 3 || v.missed.Load() != 2 {
		t.Fatal(v.Counts())
	}
}

func TestCloseAndCancelPermit(t *testing.T) {
	for _, cancelled := range []bool{false, true} {
		ctx, cancel := context.WithCancel(t.Context())
		permits := make(chan struct{}, 2)
		events := make(chan c.Event, 2)
		v := new(Consumer)
		v.consume(ctx, func() (c.Event, bool) {
			if len(permits) != 1 {
				t.Fatal("read without permit")
			}
			if cancelled {
				cancel()
			}
			return c.Event{}, false
		}, events, permits)
		cancel()
		if len(permits) != 0 || len(events) != 0 {
			t.Fatal("leak")
		}
	}
}
