package node_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
	"triggerEngine/internal/app"
	"triggerEngine/internal/node"
	"triggerEngine/internal/platform/config"
	"triggerEngine/mock/datapool"
	"triggerEngine/mock/datasdk"
	"triggerEngine/mock/ipc"
	api "triggerEngine/pkg/taskapi"
)

type Sample struct{ Value string }

func TestStaging(t *testing.T) {
	s := config.Read()
	d := t.TempDir()
	s.Pool = d + "/pool"
	ctx := t.Context()
	rule := app.Trigger{Category: "task", Type: "run"}
	a := &app.App{Name: "app", Objects: []app.Object{{Type: "Sample", Event: rule}}}
	for _, name := range []string{"First", "Second"} {
		a.Functions = append(a.Functions, app.Function{Rule: app.Rule{Func: name, Triggers: []app.Trigger{rule, rule}}})
	}
	ar, e := datapool.Open(4096, time.Minute)
	if e != nil {
		t.Fatal(e)
	}
	t.Cleanup(func() { ar.Close() })
	dp := datapool.Server{Settings: s, App: a, Arena: ar}
	if e = dp.Run(ctx); e != nil {
		t.Fatal(e)
	}
	ref, e := datasdk.New(ctx, s, "app", "source").Put(Sample{"x"})
	var ne *api.NotifyError
	if !errors.As(e, &ne) {
		t.Fatal(e)
	}
	s.Tasks, s.Messages = 4, 2
	builders := map[string]api.MessageBuilder{}
	n := node.NewStager(s, a, nil, builders)
	release := func(o ipc.Owner) {
		if o.ID != "" {
			if err := ipc.Call(ctx, s, s.Pool, ipc.Request("OBJECT_RELEASE", a.Name, o), nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	ev := ipc.EventDTO{AppName: "app", PoolEpoch: ref.ID[:32], Pid: &api.PID{ProcessID: "source"}, Objs: []api.ObjRef{ref}, Category: "task", Type: "run"}
	for range 2 {
		if e = n.Stage(ctx, ev, nil); e != nil {
			t.Fatal(e)
		}
	}
	if len(n.Tasks()) != 4 || n.Stage(ctx, ev, nil) == nil {
		t.Fatal("staging")
	}
	ids := map[string]bool{}
	for range 4 {
		w := <-n.Tasks()
		if ids[w.Task.TaskID] || w.Task.PID != *ev.Pid || w.Owner.Ref != ref {
			t.Fatal(w)
		}
		ids[w.Task.TaskID] = true
		release(w.Owner)
	}
	ev.Type = "none"
	if n.Stage(ctx, ev, nil) != nil || n.Missed() != 1 {
		t.Fatal("missed")
	}
	ev.Type = "run"
	// Forward to the real pool, dropping only the second Retain response.
	var count, releases atomic.Int32
	fault := s
	fault.Pool = d + "/fault"
	n = node.NewStager(fault, a, nil, builders)
	e = ipc.Serve(ctx, s, fault.Pool, func(l ipc.Link, f ipc.Frame) (any, error) {
		e := ipc.Call(ctx, s, s.Pool, f, nil)
		if f.Type == "OBJECT_RETAIN" && count.Add(1) == 2 {
			return nil, ipc.Handled
		}
		if f.Type == "OBJECT_RELEASE" && e == nil {
			releases.Add(1)
		}
		return nil, e
	})
	if e != nil {
		t.Fatal(e)
	}
	if n.Stage(ctx, ev, nil) == nil || len(n.Tasks()) != 0 || releases.Load() != 2 {
		t.Fatal("rollback", releases.Load())
	}
	n = node.NewStager(s, a, nil, builders)
	ev.Category = "actor"
	attach := false
	a.Messages = []app.Message{{Rule: app.Rule{Func: "Build", Triggers: []app.Trigger{{Category: "actor", Type: "run"}}}, Attach: &attach}}
	builders["Build"] = func(api.Event, *api.DataSDK) (any, error) { return "result", nil }
	for _, attach = range []bool{false, true} {
		if e = n.Stage(ctx, ev, nil); e != nil {
			t.Fatal(e)
		}
		w := <-n.Messages()
		if (len(w.Message.Objs) == 1) != attach || (w.Owner.ID != "") != attach {
			t.Fatal(w)
		}
		release(w.Owner)
	}
	for _, failure := range []error{context.DeadlineExceeded, errors.New("business")} {
		builders["Build"] = func(api.Event, *api.DataSDK) (any, error) { return nil, failure }
		if n.Stage(ctx, ev, nil) == nil || len(n.Messages()) != 0 {
			t.Fatal("builder failure")
		}
	}
}
func TestMissingSO(t *testing.T) {
	s := config.Read()
	s.App = "../../examples/v150/app.json"
	s.SO = t.TempDir()
	if _, e := node.New(s); e == nil {
		t.Fatal("missing SO")
	}
}
