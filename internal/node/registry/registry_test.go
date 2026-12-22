package registry

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"testing"
	"triggerEngine/internal/node/trigger"
	c "triggerEngine/pkg/contract"
)

type fixture struct {
	store map[string][]byte
	fail  bool
}

func (f *fixture) Put(_ context.Context, b, k string, d []byte) error {
	if f.fail {
		return errors.New("offline")
	}
	f.store[k] = d
	return nil
}
func (f *fixture) Get(_ context.Context, b, k string) ([]byte, error) { return f.store[k], nil }
func (f *fixture) List(_ context.Context, b string) (out []string, e error) {
	for k := range f.store {
		out = append(out, k)
	}
	return
}

type artifacts struct{}

func (artifacts) Get(ctx context.Context, g, k string) (c.Artifact, error) {
	if k != "a.so" {
		return c.Artifact{}, errors.New("missing")
	}
	return c.Artifact{Platform: c.Local()}, nil
}
func demo(id string) c.AppDefinition {
	a := c.FunctionDefinition{SO: "a.so", Func: "Entry", Resource: c.Demand{Cores: .2, MB: 32}}
	b := a
	b.Func = "Other"
	return c.AppDefinition{AppName: id, Functions: []c.FunctionDefinition{a, b}, Triggers: []c.TriggerRule{
		{Bucket: id, Name: "exact", Type: "BY_NAME", Primitive: c.Primitive{Key: json.RawMessage(`"input"`), Functions: []string{"Entry", "Other"}}},
		{Bucket: id, Name: "fallback", Type: "IMMEDIATE", Primitive: c.Primitive{Functions: []string{"Other"}}}}}
}
func TestRestoreAndFanout(t *testing.T) {
	f := &fixture{map[string][]byte{}, true}
	i := new(trigger.Index)
	r := New(f, artifacts{}, i)
	a := demo("demo")
	e := c.Event{SessionID: "s", EventID: "id", Bucket: "demo", Key: "input", DataRef: "ref"}
	if _, err := r.Register(t.Context(), a); err == nil || len(i.Match(e)) != 0 || len(f.store) != 0 {
		t.Fatal("partial publish")
	}
	f.fail = false
	for range 2 {
		if _, err := r.Register(t.Context(), a); err != nil {
			t.Fatal(err)
		}
	}
	a.Triggers[0].Primitive.Functions[0] = "Other"
	if len(i.Match(e)) != 2 {
		t.Fatal("alias")
	}
	i = new(trigger.Index)
	r = New(f, artifacts{}, i)
	if err := r.Restore(t.Context()); err != nil {
		t.Fatal(err)
	}
	x := i.Match(e)
	y := i.Match(e)
	if len(x) != 2 || len(y) != 2 || x[0].TaskID == x[1].TaskID || x[0].TaskID == y[0].TaskID || x[0].DataRef != "ref" || x[1].EventID != "id" || x[1].Bucket != "demo" || x[0].Key != "input" {
		t.Fatal(x)
	}
	e.Key = "INPUT"
	if z := i.Match(e); len(z) != 1 || z[0].FuncName != "Other" {
		t.Fatal(z)
	}
	e.Bucket = "Demo"
	if len(i.Match(e)) != 0 {
		t.Fatal("case")
	}
	a = demo("demo")
	a.Functions[0].Resource.MB++
	if _, err := r.Register(t.Context(), a); err == nil || err.Error() != "APP_CONFLICT" {
		t.Fatal(err)
	}
	a.AppName = "next"
	if _, err := r.Register(t.Context(), a); err == nil || err.Error() != "BUCKET_CONFLICT" {
		t.Fatal(err)
	}
	f.store["broken"] = []byte("{}")
	j := new(trigger.Index)
	if New(f, artifacts{}, j).Restore(t.Context()) == nil || len(j.Match(c.Event{Bucket: "demo"})) != 0 {
		t.Fatal("partial restore")
	}
}
func TestInvalid(t *testing.T) {
	r := New(&fixture{store: map[string][]byte{}}, artifacts{}, new(trigger.Index))
	for n, mut := range []func(c.AppDefinition){
		func(a c.AppDefinition) { a.Functions[1] = a.Functions[0] },
		func(a c.AppDefinition) { a.Functions[0].SO = "bad.so" },
		func(a c.AppDefinition) { a.Functions[0].SO = "../a.so" },
		func(a c.AppDefinition) { a.Functions[0].Resource.Cores = .0001 },
		func(a c.AppDefinition) { a.Triggers[1].Name = "exact" },
		func(a c.AppDefinition) { a.Triggers[1].Type = "DIRECT" },
		func(a c.AppDefinition) { a.Triggers[1].Primitive.Key = json.RawMessage("null") },
		func(a c.AppDefinition) { a.Triggers[0].Primitive.Key = nil },
		func(a c.AppDefinition) { a.Triggers[0].Primitive.Functions[1] = "Entry" },
		func(a c.AppDefinition) { a.Triggers[0].Primitive.Functions[1] = "Missing" },
		func(a c.AppDefinition) { a.Triggers[0].Primitive.Functions = nil },
		func(a c.AppDefinition) { a.Triggers[1] = a.Triggers[0]; a.Triggers[1].Name = "again" },
		func(a c.AppDefinition) { a.Triggers[0] = a.Triggers[1]; a.Triggers[0].Name = "again" },
	} {
		a := demo("demo")
		mut(a)
		if _, err := r.Register(t.Context(), a); err == nil {
			t.Fatal(n)
		}
	}
	if _, err := Parse([]byte(`{"extra":1}`)); err == nil {
		t.Fatal("unknown field")
	}
}
func TestConcurrentApps(t *testing.T) {
	i := new(trigger.Index)
	r := New(&fixture{store: map[string][]byte{}}, artifacts{}, i)
	var wg sync.WaitGroup
	for j := range 20 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			id := fmt.Sprintf("app%d", j)
			if _, err := r.Register(t.Context(), demo(id)); err != nil {
				t.Error(err)
			}
			for k := range 20 {
				if n := len(i.Match(c.Event{Bucket: fmt.Sprintf("app%d", k), Key: "input"})); n != 0 && n != 2 {
					t.Error(n)
				}
			}
		}()
	}
	wg.Wait()
	for j := range 20 {
		if len(i.Match(c.Event{Bucket: fmt.Sprintf("app%d", j), Key: "input"})) != 2 {
			t.Fatal(j)
		}
	}
}
