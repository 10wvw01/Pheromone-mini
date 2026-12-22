package scheduler_test

import (
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"
	"triggerEngine/internal/node/scheduler"
	"triggerEngine/internal/node/scheduler/scoring"
	"triggerEngine/internal/platform/config"
	c "triggerEngine/pkg/contract"
)

type resources struct {
	mu      sync.Mutex
	reject  bool
	targets []string
	pending map[string]c.TaskInstance
	results map[string]c.DispatchResult
	updated chan struct{}
}

func (r *resources) Start(c.TaskInstance) bool { return true }
func (r *resources) Views() (out []c.ProcessResourceView) {
	for _, id := range []string{"p2", "p1"} {
		var v c.ProcessResourceView
		v.ProcessID = id
		v.State = "READY"
		v.Platform = c.Local()
		v.Available = c.Budget{CPU: 1000, Memory: 512 << 20, Queue: 32}
		out = append(out, v)
	}
	return
}
func (r *resources) Reserve(t *c.TaskInstance, id c.RuntimeIdentity) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.targets = append(r.targets, id.ProcessID)
	if r.reject {
		return false
	}
	t.Target = id
	r.pending[t.TaskID] = *t
	return true
}
func (r *resources) Mark(id, state, why string, d []string) {}
func (r *resources) Sweep() (out []c.TaskInstance) {
	r.mu.Lock()
	defer r.mu.Unlock()
	for _, t := range r.pending {
		out = append(out, t)
	}
	return
}
func (r *resources) Update(x c.DispatchResult) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.results[x.Task.TaskID] = x
	delete(r.pending, x.Task.TaskID)
	select {
	case r.updated <- struct{}{}:
	default:
	}
}
func (r *resources) Outcome(id string) (bool, bool) {
	r.mu.Lock()
	defer r.mu.Unlock()
	x, ok := r.results[id]
	return x.Accepted, ok
}

type controlled struct {
	mode                string
	sent                c.TaskInstance
	entered, release    chan struct{}
	active, peak, calls atomic.Int32
}

func (d *controlled) Dispatch(ctx context.Context, _ c.RuntimeIdentity, x c.TaskInstance) (c.DispatchResult, error) {
	d.calls.Add(1)
	if d.entered != nil {
		n := d.active.Add(1)
		defer d.active.Add(-1)
		for p := d.peak.Load(); n > p; p = d.peak.Load() {
			if d.peak.CompareAndSwap(p, n) {
				break
			}
		}
		d.entered <- struct{}{}
		select {
		case <-d.release:
		case <-ctx.Done():
			return c.DispatchResult{}, ctx.Err()
		}
	}
	switch d.mode {
	case "unknown":
		d.sent = x
		return c.DispatchResult{}, context.DeadlineExceeded
	case "reject":
		return c.DispatchResult{Task: x, State: "REJECTED", Rev: 1}, nil
	}
	return c.DispatchResult{Task: x, State: "QUEUED", Accepted: true, Rev: 1}, nil
}
func (d *controlled) Resolve(_ context.Context, _ c.RuntimeIdentity, id string) (c.DispatchResult, error) {
	if d.mode == "reject" {
		return c.DispatchResult{Task: d.sent, State: "REJECTED", Rev: 1}, nil
	}
	return c.DispatchResult{Task: d.sent, State: "QUEUED", Accepted: true, Rev: 1}, nil
}
func rig() (*scheduler.Scheduler, *resources, *controlled) {
	r := &resources{pending: map[string]c.TaskInstance{}, results: map[string]c.DispatchResult{}, updated: make(chan struct{}, 32)}
	d := new(controlled)
	cfg := config.Defaults()
	cfg.MaxInflightDispatch = 2
	return &scheduler.Scheduler{L: r, D: d, S: scoring.Default{}, Limits: cfg}, r, d
}
func named(n string) c.TaskInstance {
	x := task()
	x.FuncName = n
	x.Definition.Func = n
	x.AppName = "app"
	x.Definition.SO = "a.so"
	return x
}
func TestIndependent(t *testing.T) {
	s, r, _ := rig()
	for _, name := range []string{"A", "B", "A", "B"} {
		s.Schedule(t.Context(), named(name))
	}
	if fmt.Sprint(r.targets) != "[p1 p1 p2 p2]" {
		t.Fatal(r.targets)
	}
}
func TestFailedSelection(t *testing.T) {
	s, r, d := rig()
	r.reject = true
	s.Schedule(t.Context(), named("A"))
	r.reject = false
	d.mode = "reject"
	s.Schedule(t.Context(), named("A"))
	d.mode = ""
	s.Schedule(t.Context(), named("A"))
	if fmt.Sprint(r.targets) != "[p1 p2 p1 p1]" {
		t.Fatal(r.targets)
	}
}
func TestUnknownCursor(t *testing.T) {
	for _, mode := range []string{"reject", "accept"} {
		s, r, d := rig()
		d.mode = "unknown"
		s.Schedule(t.Context(), named("A"))
		if len(r.Sweep()) != 1 {
			t.Fatal("released")
		}
		d.mode = mode
		ctx, stop := context.WithCancel(t.Context())
		done := make(chan struct{})
		go func() { defer close(done); s.Reconcile(ctx) }()
		select {
		case <-r.updated:
		case <-time.After(time.Second):
			t.Fatal("resolve")
		}
		stop()
		<-done
		d.mode = ""
		s.Schedule(t.Context(), named("A"))
		if len(r.Sweep()) != 0 || d.calls.Load() != 2 || r.targets[1] != map[string]string{"reject": "p1", "accept": "p2"}[mode] {
			t.Fatal(mode, r.targets)
		}
	}
}
func TestDispatchBound(t *testing.T) {
	s, r, d := rig()
	d.entered = make(chan struct{}, 10)
	d.release = make(chan struct{})
	var group sync.WaitGroup
	for i := range 10 {
		group.Add(1)
		go func() { defer group.Done(); s.Schedule(t.Context(), named(fmt.Sprint(i))) }()
	}
	for range 2 {
		select {
		case <-d.entered:
		case <-time.After(time.Second):
			t.Fatal("unrelated functions blocked")
		}
	}
	close(d.release)
	group.Wait()
	t.Log("peak", d.peak.Load(), "completed", len(r.results))
	if d.peak.Load() != 2 || len(r.results) != 10 {
		t.Fatal("bound")
	}
}
func TestConcurrentCursor(t *testing.T) {
	s, r, _ := rig()
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() { defer wg.Done(); s.Schedule(t.Context(), named("A")) }()
	}
	wg.Wait()
	if fmt.Sprint(r.targets) != "[p1 p2 p1 p2 p1 p2 p1 p2 p1 p2]" {
		t.Fatal(r.targets)
	}
}
func TestCancelReleases(t *testing.T) {
	s, _, d := rig()
	s.Limits.MaxInflightDispatch = 1
	d.entered = make(chan struct{}, 2)
	d.release = make(chan struct{})
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan struct{})
	go func() { defer close(done); s.Schedule(ctx, named("A")) }()
	<-d.entered
	cancel()
	<-done
	close(d.release)
	ctx2, stop := context.WithTimeout(t.Context(), time.Second)
	defer stop()
	s.Schedule(ctx2, named("B"))
	if d.calls.Load() != 2 {
		t.Fatal("leak")
	}
}

func TestSingleSlotReuse(t *testing.T) {
	s, r, d := rig()
	s.Limits.MaxInflightDispatch = 1
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	for _, mode := range []string{"", "reject", "unknown", "unknown", ""} {
		d.mode = mode
		s.Schedule(ctx, named("A"))
	}
	if d.calls.Load() != 5 || len(r.Sweep()) != 2 || fmt.Sprint(r.targets) != "[p1 p2 p2 p2 p2]" {
		t.Fatal(r.targets)
	}
}
func TestReportBeforeResolve(t *testing.T) {
	s, r, d := rig()
	d.mode = "unknown"
	s.Schedule(t.Context(), named("A"))
	r.Update(c.DispatchResult{Task: d.sent, Rev: 2, Accepted: true, State: "RUNNING"})
	d.mode = ""
	s.Schedule(t.Context(), named("A"))
	s.Schedule(t.Context(), named("A"))
	if fmt.Sprint(r.targets) != "[p1 p2 p1]" {
		t.Fatal(r.targets)
	}
}
