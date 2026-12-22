package scheduler_test

import (
	"context"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"triggerEngine/internal/node/noderesource"
	"triggerEngine/internal/node/scheduler"
	"triggerEngine/internal/node/scheduler/scoring"
	"triggerEngine/internal/platform/timing"
	"triggerEngine/internal/resource"
	c "triggerEngine/pkg/contract"
)

type fake struct {
	calls   atomic.Int32
	timeout bool
}

func (f *fake) Dispatch(ctx context.Context, id c.RuntimeIdentity, t c.TaskInstance) (c.DispatchResult, error) {
	f.calls.Add(1)
	if f.timeout {
		return c.DispatchResult{}, context.DeadlineExceeded
	}
	return c.DispatchResult{Task: t, Rev: 1, Accepted: true, State: "QUEUED"}, nil
}
func (f *fake) Resolve(context.Context, c.RuntimeIdentity, string) (c.DispatchResult, error) {
	return c.DispatchResult{}, context.DeadlineExceeded
}

type custom string

func (p custom) Score(t c.TaskInstance, v []c.ProcessResourceView) ([]c.ScoredCandidate, error) {
	a, e := (scoring.Default{}).Score(t, v)
	switch p {
	case "low":
		for i := range a {
			a[i].Score = -a[i].Score
		}
	case "nan":
		a[0].Score = math.NaN()
	case "inf":
		a[0].Score = math.Inf(1)
	case "duplicate":
		a[1] = a[0]
	case "foreign":
		a[0].RuntimeID = "bad"
	}
	return a, e
}
func fixture(l *noderesource.Ledger, cpu, mem, q int64) c.Snapshot {
	id := l.Register(c.ID())
	s := c.Snapshot{RuntimeIdentity: id, Platform: c.Local(), At: timing.Now(), Sequence: 1, Limit: c.Budget{CPU: cpu, Memory: mem << 20, Queue: q}, Workers: 2, Busy: 2}
	if e := l.Report(s); e != nil {
		panic(e)
	}
	return s
}
func task() c.TaskInstance {
	var t c.TaskInstance
	t.TaskID = c.ID()
	t.Definition.Resource = c.Demand{Cores: .2, MB: 32}
	t.Artifact.Platform = c.Local()
	return t
}
func TestScoringReplacement(t *testing.T) {
	for _, mode := range []custom{"low", "nan", "inf", "duplicate", "foreign", "normal"} {
		l := noderesource.New(resource.Default{})
		lo := fixture(l, 400, 512, 1)
		hi := fixture(l, 1000, 512, 1)
		d := new(fake)
		s := scheduler.Scheduler{L: l, S: mode, D: d}
		x := task()
		s.Schedule(t.Context(), x)
		r := l.Tasks("", x.TaskID)[0]
		switch mode {
		case "low":
			if r.Task.Target != lo.RuntimeIdentity {
				t.Fatal(r)
			}
		case "normal":
			if r.Task.Target != hi.RuntimeIdentity {
				t.Fatal(r)
			}
		default:
			if r.Reason != "INVALID_SCORE" || d.calls.Load() != 0 {
				t.Fatal(mode, r)
			}
		}
	}
}
func TestConcurrentReservation(t *testing.T) {
	for _, limit := range [][3]int64{{400, 512, 32}, {2000, 64, 32}, {2000, 512, 2}} {
		l := noderesource.New(resource.Default{})
		fixture(l, limit[0], limit[1], limit[2])
		d := new(fake)
		s := scheduler.Scheduler{L: l, S: scoring.Default{}, D: d}
		var wg sync.WaitGroup
		for range 100 {
			wg.Add(1)
			go func() { defer wg.Done(); s.Schedule(t.Context(), task()) }()
		}
		wg.Wait()
		if d.calls.Load() != 2 || l.Views()[0].Pending.CPU != 400 {
			t.Fatal(l.Views())
		}
	}
}
func TestUnknownAndReconciliation(t *testing.T) {
	l := noderesource.New(resource.Default{})
	snap := fixture(l, 200, 32, 1)
	d := &fake{timeout: true}
	s := scheduler.Scheduler{L: l, S: scoring.Default{}, D: d}
	x := task()
	s.Schedule(t.Context(), x)
	s.Schedule(t.Context(), x)
	s.Schedule(t.Context(), task())
	if d.calls.Load() != 1 || len(l.Sweep()) != 1 || l.Views()[0].Available.CPU != 0 {
		t.Fatal(l.Views())
	}
	ack := c.DispatchResult{Task: l.Sweep()[0], Accepted: true, Rev: 1, State: "QUEUED"}
	running := ack
	running.Rev = 3
	running.State = "RUNNING"
	snap.Sequence++
	snap.Active = []c.DispatchResult{running}
	if l.Report(snap) != nil || l.Report(snap) == nil {
		t.Fatal("sequence")
	}
	l.Update(ack)
	v := l.Views()[0]
	if v.Available.Queue != 1 || v.Committed.CPU != 200 || v.Pending.CPU != 0 {
		t.Fatal(v)
	}
	done := running
	done.Rev++
	done.State = "SUCCEEDED"
	l.Update(done)
	l.Update(done)
	snap.Sequence++
	l.Report(snap)
	if l.Views()[0].Available != snap.Limit || l.Tasks("", x.TaskID)[0].State != "SUCCEEDED" {
		t.Fatal("stale state resurrected")
	}
	snap.At -= 3e8
	snap.Sequence++
	if l.Report(snap) == nil {
		t.Fatal("expired")
	}
}
func TestTieAndExit(t *testing.T) {
	l := noderesource.New(resource.Default{})
	fixture(l, 800, 512, 4)
	fixture(l, 800, 512, 4)
	s := scheduler.Scheduler{L: l, S: scoring.Default{}, D: new(fake)}
	first := ""
	for i := range 2 {
		x := task()
		s.Schedule(t.Context(), x)
		r := l.Tasks("", x.TaskID)[0]
		if r.Task.Target.ProcessID == first {
			t.Fatal("tie")
		}
		first = r.Task.Target.ProcessID
		if i == 0 {
			r.State = "SUCCEEDED"
			r.Rev++
			l.Update(r.DispatchResult)
		} else {
			l.Retire(r.Task.Target, true)
			if l.Tasks("", x.TaskID)[0].State != "FAILED" {
				t.Fatal("exit")
			}
		}
	}
}

func TestPlatformRejection(t *testing.T) {
	l := noderesource.New(resource.Default{})
	fixture(l, 1000, 512, 32)
	d := new(fake)
	s := scheduler.Scheduler{L: l, S: scoring.Default{}, D: d}
	x := task()
	x.Artifact.ABI = "incompatible"
	s.Schedule(t.Context(), x)
	if d.calls.Load() != 0 || l.Tasks("", x.TaskID)[0].Reason != "NO_RESOURCE" {
		t.Fatal("platform filter")
	}
}
