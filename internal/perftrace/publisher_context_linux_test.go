//go:build linux

package perftrace

import (
	"testing"
	"time"
)

func TestPublisherTrackerSequentialHistory(t *testing.T) {
	oldBuffer, oldMode := buffer, mode
	defer func() { buffer, mode = oldBuffer, oldMode }()
	buffer, mode = &recorder{records: make([]Record, 16)}, "main"

	tracker := NewPublisherTracker("control")
	first := tracker.Begin("input", "session-1", 0)
	if first.evidence.T01TID <= 0 || first.evidence.T01CPU < 0 || first.evidence.ContextError != "" {
		t.Fatalf("invalid first execution context: %+v", first.evidence)
	}
	t01 := Now()
	first.SetStart(t01)
	if first.evidence.T01NS != t01 || first.evidence.PreviousT03NS != 0 {
		t.Fatalf("invalid first T01 snapshot: %+v", first.evidence)
	}
	t03 := Now()
	completed := first.Complete(t03)
	time.Sleep(time.Millisecond)
	if completed.T03NS != t03 || completed.T03ContextEndNS < t03 ||
		completed.T03TID <= 0 || completed.T03CPU < 0 || completed.ContextError != "" {
		t.Fatalf("invalid T03 context: %+v", completed)
	}

	second := tracker.Begin("c_result", "session-2", 50_000_000)
	t01Second := Now()
	second.SetStart(t01Second)
	evidence := second.Evidence()
	if evidence.Sequence != 2 || evidence.PreviousSequence != 1 ||
		evidence.PreviousT03NS != t03 || evidence.PreviousContextEndNS != completed.T03ContextEndNS ||
		evidence.PreviousBucket != "input" || evidence.PreviousSessionID != "session-1" ||
		evidence.PrecedingGapNS != t01Second-t03 ||
		evidence.PrecedingGapNetNS != t01Second-completed.T03ContextEndNS-evidence.T01ContextCaptureNS ||
		evidence.T01ContextCaptureNS == 0 ||
		evidence.InjectedDelayNS != 50_000_000 {
		t.Fatalf("previous publisher operation not correlated: %+v", evidence)
	}
}
