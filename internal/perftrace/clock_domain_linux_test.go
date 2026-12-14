//go:build linux

package perftrace

import (
	"testing"

	"triggerEngine/internal/timing"
)

func TestRawClockDomain(t *testing.T) {
	for i := 0; i < 100; i++ {
		before, err := timing.MonotonicRawNowNS()
		if err != nil {
			t.Fatal(err)
		}
		got, err := rawNow()
		if err != nil {
			t.Fatal(err)
		}
		after, err := timing.MonotonicRawNowNS()
		if err != nil {
			t.Fatal(err)
		}
		if got < before || got > after {
			t.Fatalf("raw clock differs from the shared Linux clock domain: %d <= %d <= %d", before, got, after)
		}
	}
}
