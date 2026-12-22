package runtime

import (
	"context"
	"encoding/hex"
	"errors"
	"go/ast"
	"go/token"
	"log"
	"os"
	"time"
	"triggerEngine/internal/app"
	"triggerEngine/internal/platform/config"
	"triggerEngine/internal/platform/pluginloader"
	"triggerEngine/internal/platform/resourceprobe"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/runtime/manager"
	"triggerEngine/internal/runtime/taskqueue"
	"triggerEngine/mock/datasdk"
	"triggerEngine/mock/ipc"
	c "triggerEngine/pkg/contract"
	api "triggerEngine/pkg/taskapi"
)

type Runtime struct {
	S       config.Service
	Manager *manager.Runtime
	App     string
	Adapter Adapter
	Loader  pluginloader.Loader
}

func (r *Runtime) call(ctx context.Context, k string, v, out any) error {
	return ipc.Call(ctx, r.S, r.S.Node, ipc.Request(k, r.App, v), out)
}
func (r *Runtime) Register(ctx context.Context, instance string) (c.RuntimeIdentity, error) {
	var hello ipc.Hello
	if e := r.call(ctx, "NODE_HELLO", nil, &hello); e != nil {
		return c.RuntimeIdentity{}, e
	}
	if !hello.Ready {
		return c.RuntimeIdentity{}, errors.New("NODE_NOT_READY")
	}
	var out ipc.Registered
	e := r.call(ctx, "REGISTER_RUNTIME", ipc.Registration{ID: r.S.ID, Endpoint: r.S.Runtime, Platform: c.Local(), Workers: r.S.Workers, Capacity: r.S.QueueCapacity, Instance: instance}, &out)
	if e == nil {
		if out.ProcessID == "" || out.RuntimeID != r.S.ID || out.SchedulerEpoch != hello.Epoch {
			return c.RuntimeIdentity{}, errors.New("INVALID_EPOCH")
		}
		log.Printf("registered identity=%+v", out)
	}
	return out.RuntimeIdentity, e
}
func (r *Runtime) Report(ctx context.Context, s c.Snapshot) error {
	var hello ipc.Hello
	if e := ipc.Call(ctx, r.S, r.S.Pool, ipc.Request("DP_HEARTBEAT", r.App, nil), &hello); e != nil {
		return e
	}
	return r.call(ctx, "RESOURCE_REPORT", s, nil)
}
func (r *Runtime) Retire(ctx context.Context, id c.RuntimeIdentity, exit bool) error {
	return r.call(ctx, "RETIRE_RUNTIME", ipc.Retire{RuntimeIdentity: id, Exit: exit}, nil)
}
func (r *Runtime) Handle(_ ipc.Link, f ipc.Frame) (any, error) {
	bad := errors.New("INVALID_ARGUMENT")
	if f.AppName != r.App {
		return nil, errors.New("APP_SCOPE_MISMATCH")
	}
	id := r.Manager.Identity()
	switch f.Type {
	case "RUNTIME_HEARTBEAT":
		return ipc.Hello{Epoch: id.SchedulerEpoch, Ready: r.Manager.Ready()}, nil
	case "TASK_DISPATCH":
		var t ipc.TaskEnvelope
		if f.Decode(&t) != nil || t.TaskID == "" || t.AppName != r.App || t.Task.Pid == nil || t.Task.Pid.ProcessID == "" || !app.Safe(t.Task.SoName) || !ast.IsExported(t.Task.FuncName) || !token.IsIdentifier(t.Task.FuncName) || len(t.Task.Objs) != 1 || t.Task.Objs[0] == nil || !token.IsIdentifier(t.Task.Objs[0].Type) || !app.Valid(t.Resource) || t.Revision == 0 {
			return nil, bad
		}
		for _, v := range []string{t.ArtifactSHA, t.Task.Objs[0].ID} {
			if _, e := hex.DecodeString(v); e != nil || len(v) != 64 {
				return nil, bad
			}
		}
		return r.Manager.Receive(t.Instance(), false), nil
	case "TASK_RESOLVE":
		var q ipc.Resolve
		if f.Decode(&q) != nil || q.Target != id || q.ID == "" {
			return nil, bad
		}
		x, ok := r.Manager.Get(q.ID)
		if !ok || x.Task.Target != id {
			return nil, errors.New("TASK_NOT_FOUND")
		}
		return x, nil
	case "MESSAGE_DELIVER":
		var m ipc.MessageWire
		if f.Decode(&m) != nil || m.AppName != r.App || !r.Manager.Ready() {
			return nil, errors.New("PROCESS_OFFLINE")
		}
		ack := r.Adapter.Deliver(m, id.ProcessID)
		log.Printf("message=%s pid=%s ack=%t reason=%s", m.MessageID, id.ProcessID, ack.OK, ack.Reason)
		return ack, nil
	}
	return nil, errors.New("UNKNOWN_MESSAGE_TYPE")
}
func (r *Runtime) SDK(ctx context.Context, pid string) *api.DataSDK {
	return datasdk.New(ctx, r.S, r.App, pid)
}
func (r *Runtime) Execute(ctx context.Context, t c.TaskInstance) {
	start := time.Now()
	defer func() {
		if recover() != nil {
			r.Manager.Change(t, "FAILED", "FUNCTION_PANIC")
		}
		log.Printf("metric=execution ns=%d task=%s", time.Since(start), t.TaskID)
	}()
	fn, _, cold, e := r.Loader.Lookup(t.Definition.SO, t.FuncName, t.Artifact.SHA, false)
	log.Printf("metric=load ns=%d cold=%t task=%s source=%s target=%s", time.Since(start), cold, t.TaskID, t.PID.ProcessID, t.Target.ProcessID)
	if e != nil {
		r.Manager.Change(t, "FAILED", e.Error())
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	r.Manager.Change(t, "RUNNING", "")
	if e = fn.(api.FuncHandler)(ipc.Task(t).Task, r.SDK(ctx, t.PID.ProcessID)); e != nil {
		r.Manager.Change(t, "FAILED", "FUNCTION_ERROR")
		return
	}
	r.Manager.Change(t, "SUCCEEDED", "")
}
func (r *Runtime) Run(ctx context.Context, onReady func(context.Context, *Runtime)) error {
	s := r.S
	if info, e := os.Stat(s.SO); e != nil || !info.IsDir() {
		return errors.New("SO_DIR unavailable")
	}
	r.Loader.Dir = s.SO
	r.Adapter.TTL = s.Dedup
	r.Manager = &manager.Runtime{Policy: resource.Standard(), Workers: s.Workers, Capacity: s.QueueCapacity, Q: make(taskqueue.Queue, s.QueueCapacity), Client: r, Probe: &resourceprobe.Linux{}, Updates: make(chan c.DispatchResult, 1024)}
	for {
		var h ipc.Hello
		if e := ipc.Call(ctx, s, s.Pool, ipc.Request("DP_HELLO", "", nil), &h); e == nil && h.App != "" {
			r.App = h.App
			log.Printf("app=%s config_sha256=%s", h.App, h.SHA)
			break
		}
		select {
		case <-ctx.Done():
			return nil
		case <-time.After(250 * time.Millisecond):
		}
	}
	work, stop := context.WithCancel(context.Background())
	defer stop()
	if e := ipc.Serve(work, s, s.Runtime, r.Handle); e != nil {
		return e
	}
	for i := range s.Workers {
		go func() {
			for {
				t, ok := r.Manager.Claim(work, i)
				if !ok {
					return
				}
				r.Execute(work, t)
			}
		}()
	}
	go func() {
		for {
			select {
			case <-work.Done():
				return
			case x := <-r.Manager.Updates:
				if e := r.call(work, "TASK_STATUS", x, nil); e != nil {
					log.Print(e)
				}
			}
		}
	}()
	config.Health(ctx, r.Manager.Ready)
	if onReady != nil {
		go onReady(ctx, r)
	}
	r.Manager.Run(ctx)
	return nil
}
