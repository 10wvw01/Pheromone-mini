package runtime_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/gob"
	"fmt"
	"os"
	"os/exec"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	b "triggerEngine/examples/v150/business"
	"triggerEngine/internal/platform/config"
	"triggerEngine/internal/platform/timing"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/runtime"
	"triggerEngine/internal/runtime/manager"
	"triggerEngine/internal/runtime/taskqueue"
	"triggerEngine/mock/ipc"
	c "triggerEngine/pkg/contract"
	a "triggerEngine/pkg/taskapi"
)

type handler func(a.Message)

func (h handler) OnMessage(m a.Message) { h(m) }
func TestActor(t *testing.T) {
	var calls atomic.Int32
	adapter := runtime.Adapter{TTL: time.Minute, Handler: func(string) a.Actor {
		return handler(func(m a.Message) {
			calls.Add(1)
			if m.Msg.(*b.ResultNotify).Code != 0 {
				panic("actor")
			}
		})
	}}
	makeMsg := func(code int) ipc.MessageWire {
		var v any = &b.ResultNotify{Code: code}
		var buf bytes.Buffer
		if e := gob.NewEncoder(&buf).Encode(&v); e != nil {
			t.Fatal(e)
		}
		return ipc.MessageWire{MessageID: c.ID(), Pid: &a.PID{ProcessID: "origin"}, MsgGob: buf.Bytes()}
	}
	m := makeMsg(0)
	if adapter.Deliver(m, "wrong").Reason != "PROCESS_OFFLINE" {
		t.Fatal("wrong PID")
	}
	var wg sync.WaitGroup
	for range 12 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if !adapter.Deliver(m, "origin").OK {
				t.Error("duplicate")
			}
		}()
	}
	wg.Wait()
	if calls.Load() != 1 || adapter.Deliver(makeMsg(1), "origin").Reason != "ACTOR_PANIC" {
		t.Fatal(calls.Load())
	}
	m = makeMsg(0)
	m.MsgGob = bytes.ReplaceAll(m.MsgGob, []byte("ResultNotify"), []byte("AbsentNotify"))
	if adapter.Deliver(m, "origin").Reason != "GOB_DECODE_ERROR" {
		t.Fatal("type")
	}
}

// Fixed quota inputs isolate admission from host cgroup configuration.
type inputs struct{ c.RuntimeIdentity }

func (inputs) Sample() (c.Snapshot, error) {
	return c.Snapshot{At: timing.Now(), Limit: c.Budget{CPU: 2000, Memory: 512 << 20}}, nil
}
func (i inputs) Register(context.Context, string) (c.RuntimeIdentity, error) {
	return i.RuntimeIdentity, nil
}
func (inputs) Report(context.Context, c.Snapshot) error { return nil }
func TestRealPluginDispatchAndResolve(t *testing.T) {
	s := config.Read()
	d := t.TempDir()
	path := d + "/test.so"
	args := []string{"build", "-buildmode=plugin", "-o", path}
	bi, _ := debug.ReadBuildInfo()
	for _, v := range bi.Settings {
		if v.Key == "-race" && v.Value == "true" {
			args = append(args, "-race")
		}
	}
	if out, e := exec.Command("go", append(args, "./testdata")...).CombinedOutput(); e != nil {
		t.Fatal(e, string(out))
	}
	data, e := os.ReadFile(path)
	if e != nil {
		t.Fatal(e)
	}
	sha := fmt.Sprintf("%x", sha256.Sum256(data))
	id := c.RuntimeIdentity{ProcessID: "p", SchedulerEpoch: "e", RuntimeID: "r"}
	i := inputs{id}
	r := runtime.Runtime{S: s, App: "app", Manager: &manager.Runtime{Capacity: 1, Workers: 1, Client: i, Probe: i, Policy: resource.Standard(), Q: make(taskqueue.Queue, 1)}}
	r.Loader.Dir = d
	data[18] = 0
	data[19] = 0
	os.WriteFile(d+"/arch.so", data, 0600)
	if _, _, _, e := r.Loader.Lookup("arch.so", "Pass", "", false); e == nil || e.Error() != "INVALID_ELF" {
		t.Fatal(e)
	}
	ctx := t.Context()
	go r.Manager.Run(ctx)
	until := time.Now().Add(2 * time.Second)
	for !r.Manager.Ready() {
		if time.Now().After(until) {
			t.Fatal("not ready")
		}
		time.Sleep(5 * time.Millisecond)
	}
	sock := d + "/rt"
	if e := ipc.Serve(ctx, s, sock, r.Handle); e != nil {
		t.Fatal(e)
	}
	for _, tc := range []struct{ fn, reason string }{{"Corrupt", "ARTIFACT_CORRUPTED"}, {"Invalid", "INVALID_FUNCTION_ABI"}, {"Missing", "FUNCTION_NOT_FOUND"}, {"Fail", "FUNCTION_ERROR"}, {"Crash", "FUNCTION_PANIC"}, {"Pass", ""}} {
		t.Run(tc.fn, func(t *testing.T) {
			task := c.TaskInstance{TaskID: c.ID(), AppName: r.App, Target: id, Deadline: timing.Now() + 1e9, FuncName: tc.fn, Definition: c.FunctionDefinition{SO: "test.so", Func: tc.fn, Resource: c.Demand{Cores: 0.1, MB: 1}}, Artifact: c.Artifact{SHA: sha, Platform: c.Local()}, PID: a.PID{ProcessID: "other"}, Ref: a.ObjRef{ID: c.ID() + c.ID(), Type: "Sample"}}
			if tc.fn == "Corrupt" {
				task.Artifact.SHA = strings.Repeat("0", 64)
			}
			f := ipc.Request("TASK_DISPATCH", r.App, ipc.Task(task))
			l, e := ipc.Dial(ctx, s, sock)
			if e != nil {
				t.Fatal(e)
			}
			if e = l.WriteFrame(f); e != nil {
				t.Fatal(e)
			}
			l.Close() // discard real ACK
			var x c.DispatchResult
			resolve := func() error {
				return ipc.Call(ctx, s, sock, ipc.Request("TASK_RESOLVE", r.App, ipc.Resolve{ID: task.TaskID, Target: id}), &x)
			}
			for range 50 {
				if resolve() == nil {
					break
				}
				time.Sleep(time.Millisecond)
			}
			if x.State != "QUEUED" || !x.Accepted {
				t.Fatal(x)
			}
			if e = ipc.Call(ctx, s, sock, f, &x); e != nil || !x.Accepted {
				t.Fatal(x, e)
			}
			conflict := task
			conflict.PID.ProcessID = "conflict"
			if e = ipc.Call(ctx, s, sock, ipc.Request("TASK_DISPATCH", r.App, ipc.Task(conflict)), &x); e != nil || x.Reason != "TASK_ID_CONFLICT" {
				t.Fatal(x, e)
			}
			overflow := task
			overflow.TaskID = c.ID()
			if e = ipc.Call(ctx, s, sock, ipc.Request("TASK_DISPATCH", r.App, ipc.Task(overflow)), &x); e != nil || x.Accepted || x.Reason != "QUEUE_FULL" {
				t.Fatal(x, e)
			}
			claimed, _ := r.Manager.Claim(ctx, 0)
			r.Execute(ctx, claimed)
			if e = resolve(); e != nil || !x.Done() || x.Reason != tc.reason || (tc.reason == "") != (x.State == "SUCCEEDED") {
				t.Fatal(x, e)
			}
		})
	}
}
