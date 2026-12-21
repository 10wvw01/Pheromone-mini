package manager

import (
	"context"
	"testing"
	"time"
	"triggerEngine/internal/platform/timing"
	"triggerEngine/internal/resource"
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
	r := Runtime{Client: n, Probe: probe{}, Q: make(taskqueue.Queue, 1), Capacity: 1, Workers: 1, Policy: resource.Standard()}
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
