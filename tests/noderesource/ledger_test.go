package noderesource_test

import (
	"testing"
	"triggerEngine/internal/node/noderesource"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
)

type capped struct{}

func (capped) Available(l, u, a, p c.Budget) c.Budget { return c.Budget{CPU: 17} }
func TestEpochPolicyHistory(t *testing.T) {
	now := timing.Now()
	l := noderesource.NewWithClock(capped{}, func() int64 { return now })
	id := l.Register("r")
	s := c.Snapshot{RuntimeIdentity: id, Sequence: 1, At: now}
	if l.Report(s) != nil || l.Views()[0].Available.CPU != 17 {
		t.Fatal("policy")
	}
	s.SchedulerEpoch = "old"
	s.Sequence++
	if e := l.Report(s); e == nil || e.Error() != "INVALID_EPOCH" {
		t.Fatal(e)
	}
	var x c.TaskInstance
	x.TaskID = "old"
	l.Start(x)
	l.Mark(x.TaskID, "FAILED", "NO_RESOURCE", nil)
	now += 601e9
	l.Sweep()
	if len(l.Tasks("", x.TaskID)) != 0 {
		t.Fatal("expired history")
	}
}

func TestFreshnessDrainAndOffline(t *testing.T) {
	now := timing.Now()
	l := noderesource.NewWithClock(capped{}, func() int64 { return now })
	id := l.Register("same")
	s := c.Snapshot{RuntimeIdentity: id, Sequence: 1, At: now}
	if e := l.Report(s); e != nil {
		t.Fatal(e)
	}
	if l.Views()[0].State != "READY" {
		t.Fatal(l.Views())
	}
	now += 3e8
	if l.Views()[0].State != "STALE" {
		t.Fatal(l.Views())
	}
	if !l.Retire(id, false) || l.Views()[0].State != "DRAINING" {
		t.Fatal(l.Views())
	}
	now += 2e9
	l.Sweep()
	if l.Views()[0].State != "OFFLINE" || l.Register("same").ProcessID == id.ProcessID {
		t.Fatal(l.Views())
	}
}
