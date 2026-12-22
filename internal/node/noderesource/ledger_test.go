package noderesource

import (
	"testing"
	"triggerEngine/internal/platform/timing"
	c "triggerEngine/pkg/contract"
)

type capped struct{}

func (capped) Available(l, u, a, p c.Budget) c.Budget { return c.Budget{CPU: 17} }
func TestEpochPolicyHistory(t *testing.T) {
	l := New(capped{})
	id := l.Register("r")
	s := c.Snapshot{RuntimeIdentity: id, Sequence: 1, At: timing.Now()}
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
	l.tasks[x.TaskID].Finished = timing.Now() - 601e9
	l.Sweep()
	if len(l.Tasks("", x.TaskID)) != 0 {
		t.Fatal("expired history")
	}
}
