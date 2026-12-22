package node

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"
	"triggerEngine/internal/app"
	"triggerEngine/internal/communication/ipc"
	"triggerEngine/internal/datapool"
	"triggerEngine/internal/platform/config"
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
	ref, e := (ipc.Pool{Service: s}).SDK(ctx, "app", "source").Put(Sample{"x"})
	var ne *api.NotifyError
	if !errors.As(e, &ne) {
		t.Fatal(e)
	}
	n := Node{app: a, s: s, tasks: make(chan item, 4), messages: make(chan item, 2)}
	ev := ipc.EventDTO{AppName: "app", PoolEpoch: ref.ID[:32], Pid: &api.PID{ProcessID: "source"}, Objs: []api.ObjRef{ref}, Category: "task", Type: "run"}
	for range 2 {
		if e = n.stage(ctx, ev, nil); e != nil {
			t.Fatal(e)
		}
	}
	if len(n.tasks) != 4 || n.stage(ctx, ev, nil) == nil {
		t.Fatal("staging")
	}
	ids := map[string]bool{}
	for range 4 {
		w := <-n.tasks
		if ids[w.task.TaskID] || w.task.PID != *ev.Pid || w.owner.Ref != ref {
			t.Fatal(w)
		}
		ids[w.task.TaskID] = true
		n.ownership(ctx, w.owner, false)
	}
	ev.Type = "none"
	if n.stage(ctx, ev, nil) != nil || n.missed.Load() != 1 {
		t.Fatal("missed")
	}
	ev.Type = "run"
	// Forward to the real pool, dropping only the second Retain response.
	var count, releases atomic.Int32
	n.s.Pool = d + "/fault"
	e = ipc.Serve(ctx, s, n.s.Pool, func(l ipc.Link, f ipc.Frame) (any, error) {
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
	if n.stage(ctx, ev, nil) == nil || len(n.tasks) != 0 || releases.Load() != 2 {
		t.Fatal("rollback", releases.Load())
	}
	n.s = s
	ev.Category = "actor"
	attach := false
	a.Messages = []app.Message{{Rule: app.Rule{Func: "Build", Triggers: []app.Trigger{{Category: "actor", Type: "run"}}}, Attach: &attach}}
	n.builders = map[string]api.MessageBuilder{"Build": func(api.Event, *api.DataSDK) (any, error) { return "result", nil }}
	for _, attach = range []bool{false, true} {
		if e = n.stage(ctx, ev, nil); e != nil {
			t.Fatal(e)
		}
		w := <-n.messages
		if (len(w.msg.Objs) == 1) != attach || (w.owner.ID != "") != attach {
			t.Fatal(w)
		}
		n.ownership(ctx, w.owner, false)
	}
	for _, failure := range []error{context.DeadlineExceeded, errors.New("business")} {
		n.builders["Build"] = func(api.Event, *api.DataSDK) (any, error) { return nil, failure }
		if n.stage(ctx, ev, nil) == nil || len(n.messages) != 0 {
			t.Fatal("builder failure")
		}
	}
}
func TestMissingSO(t *testing.T) {
	s := config.Read()
	s.App = "../../examples/v150/app.json"
	s.SO = t.TempDir()
	if _, e := New(s); e == nil {
		t.Fatal("missing SO")
	}
}
