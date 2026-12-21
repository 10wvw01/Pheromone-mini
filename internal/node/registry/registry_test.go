package registry

import (
	"context"
	"errors"
	"testing"
	"triggerEngine/internal/node/trigger"
	c "triggerEngine/pkg/contract"
)

type fixture struct {
	store map[string][]byte
	fail  bool
}

func (f *fixture) Put(_ context.Context, b, k string, d []byte) error { f.store[k] = d; return nil }
func (f *fixture) Get(_ context.Context, b, k string) ([]byte, error) { return f.store[k], nil }
func (f *fixture) List(_ context.Context, b string) (out []string, e error) {
	for k := range f.store {
		out = append(out, k)
	}
	return
}
func (f *fixture) Subscribe(ctx context.Context, id string, n []string, activate func()) error {
	if f.fail {
		return errors.New("offline")
	}
	activate()
	return nil
}

type artifacts struct{}

func (artifacts) Get(ctx context.Context, g, k string) (c.Artifact, error) {
	if k != "a.so" {
		return c.Artifact{}, errors.New("missing")
	}
	return c.Artifact{Platform: c.Local()}, nil
}
func TestRestoreAndFanout(t *testing.T) {
	f := &fixture{map[string][]byte{}, true}
	index := new(trigger.Index)
	r := New(f, artifacts{}, index, f)
	a := c.Definition{Name: "a", SO: "a.so", Func: "Entry", Resource: c.Demand{Cores: .2, MB: 32}}
	b := a
	b.Name = "b"
	g := c.Group{Name: "demo", Tasks: []c.Definition{a, b}, Mappings: []c.Mapping{{Event: "input", Targets: []string{"a", "b"}}}}
	event := c.Event{EventName: "input", SessionID: "s", DataRef: "ref", Bucket: "x", Key: "y", EventID: "id"}
	if _, e := r.Register(t.Context(), g, false); e == nil || len(index.Match(event)) != 0 || len(f.store) != 1 {
		t.Fatal("pending")
	}
	f.fail = false
	for range 2 {
		if _, e := r.Register(t.Context(), g, false); e != nil {
			t.Fatal(e)
		}
	}
	index = new(trigger.Index)
	r = New(f, artifacts{}, index, f)
	if e := r.Restore(t.Context()); e != nil {
		t.Fatal(e)
	}
	for range 2 {
		event.Bucket = c.ID()
		event.Key = c.ID()
		out := index.Match(event)
		if len(out) != 2 || out[0].TaskID == out[1].TaskID || out[0].Bucket != event.Bucket || out[1].Key != event.Key {
			t.Fatal(out)
		}
	}
	event.EventName = "unknown"
	if len(index.Match(event)) > 0 {
		t.Fatal("mismatch")
	}
	g.Name = "other"
	if _, e := r.Register(t.Context(), g, false); e == nil {
		t.Fatal("conflict")
	}
	g.Mappings = []c.Mapping{{Event: "ok", Targets: []string{"a", "a"}}}
	if _, e := r.Register(t.Context(), g, false); e == nil {
		t.Fatal("duplicate")
	}
	g.Tasks = []c.Definition{{Name: "z", SO: "bad.so", Func: "Entry", Resource: a.Resource}}
	if _, e := r.Register(t.Context(), g, false); e == nil {
		t.Fatal("invalid SO")
	}
}
