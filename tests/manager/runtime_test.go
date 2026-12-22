package manager_test

import (
	"context"
	"testing"
	"time"
	"triggerEngine/internal/platform/timing"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/runtime/manager"
	"triggerEngine/internal/runtime/taskqueue"
	c "triggerEngine/pkg/contract"
)

type probe struct{}

func (probe) Sample() (c.Snapshot, error) {
	return c.Snapshot{At: timing.Now(), Limit: c.Budget{CPU: 1000, Memory: 512 << 20}}, nil
}

type node chan c.Snapshot

func (n node) Register(_ context.Context, id string) (c.RuntimeIdentity, error) {
	return c.RuntimeIdentity{RuntimeID: id, ProcessID: "p"}, nil
}
func (n node) Report(ctx context.Context, s c.Snapshot) error {
	select {
	case n <- s:
	case <-ctx.Done():
	}
	return nil
}
func TestProbeAndQueue(t *testing.T) {
	n := make(node, 1)
	r := manager.Runtime{Client: n, Probe: probe{}, Q: make(taskqueue.Queue, 1), Capacity: 1, Workers: 1, Policy: resource.Standard()}
	go r.Run(t.Context())
	var s c.Snapshot
	select {
	case s = <-n:
	case <-time.After(time.Second):
		t.Fatal("no sample")
	}
	var x c.TaskInstance
	x.Target = s.RuntimeIdentity
	x.Definition.Resource = c.Demand{Cores: .2, MB: 32}
	x.Artifact.Platform = c.Local()
	x.Deadline = timing.Now() + 1e9
	x.TaskID = "1"
	one := r.Receive(x, false)
	if !one.Accepted || one != r.Receive(x, false) {
		t.Fatal(one)
	}
	x.TaskID = "2"
	if r.Receive(x, false).Reason != "QUEUE_FULL" {
		t.Fatal("overflow")
	}
	claimed, _ := r.Claim(t.Context(), 1)
	if claimed.T[15] < claimed.T[14] {
		t.Fatal("timestamps")
	}
	x.TaskID = "3"
	if !r.Receive(x, false).Accepted {
		t.Fatal("busy worker")
	}
	x.TaskID = "4"
	if r.Receive(x, true).Accepted || r.Receive(x, false).Accepted {
		t.Fatal("late")
	}
	x.TaskID = "5"
	x.Deadline = 1
	if r.Receive(x, false).Reason != "REQUEST_EXPIRED" {
		t.Fatal("expired")
	}
	r.Change(claimed, "SUCCEEDED", "")
	r.Change(claimed, "FAILED", "")
	if y, _ := r.Get("1"); y.State != "SUCCEEDED" {
		t.Fatal(y)
	}
}

type drainClient struct {
	node
	events chan bool
}

func (d drainClient) Retire(ctx context.Context, id c.RuntimeIdentity, exit bool) error {
	d.events <- exit
	return nil
}
func TestActiveDrain(t *testing.T) {
	d := drainClient{make(node, 10), make(chan bool, 2)}
	r := manager.Runtime{Client: d, Probe: probe{}, Q: make(taskqueue.Queue, 1), Capacity: 1, Workers: 1, Policy: resource.Standard()}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	go r.Run(ctx)
	s := <-d.node
	for !r.Ready() {
		time.Sleep(time.Millisecond)
	}
	task := c.TaskInstance{TaskID: "one", Target: s.RuntimeIdentity, Deadline: timing.Now() + 1e9, Artifact: c.Artifact{Platform: c.Local()}, Definition: c.FunctionDefinition{Resource: c.Demand{Cores: .1, MB: 1}}}
	if !r.Receive(task, false).Accepted {
		t.Fatal("admission")
	}
	claimed, _ := r.Claim(ctx, 1)
	cancel()
	if <-d.events || r.Ready() {
		t.Fatal("not draining")
	}
	task.TaskID = "new"
	if r.Receive(task, false).Accepted {
		t.Fatal("admission during drain")
	}
	r.Change(claimed, "SUCCEEDED", "")
	select {
	case exit := <-d.events:
		if !exit {
			t.Fatal("not retired")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("not retired")
	}
	var last c.Snapshot
	for len(d.node) > 0 {
		last = <-d.node
	}
	if len(last.Active) != 1 || last.Active[0].State != "SUCCEEDED" {
		t.Fatal(last)
	}
}
