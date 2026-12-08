package node

import (
	"errors"
	"testing"
	"time"

	"triggerEngine/internal/contract"
)

func TestRegistrySeparatesHeartbeatAndLoad(t *testing.T) {
	r := NewRegistry([]string{"p1", "p2"}, 2*time.Second, 500*time.Millisecond)
	now := time.Now()
	req := contract.ResourceSpec{CPUCores: 0.1, MemoryMB: 16}
	for _, id := range []string{"p1", "p2"} {
		if err := r.Register(id, id+"-1", now); err != nil {
			t.Fatal(err)
		}
	}
	if err := r.Report("p1", "p1-1", Load{CPUAvailable: 1, MemoryAvailable: 64 << 20}, now); err != nil {
		t.Fatal(err)
	}
	if err := r.Report("p2", "p2-1", Load{CPUAvailable: 1, MemoryAvailable: 64 << 20, PoolIdle: [4]int{1, 1, 1, 1}}, now); err != nil {
		t.Fatal(err)
	}
	if got := r.Candidates(req, now); len(got) != 1 || got[0].ID != "p2" {
		t.Fatalf("unexpected candidates: %+v", got)
	}
	if err := r.Heartbeat("p2", "p2-1", now.Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	if got := r.Candidates(req, now.Add(time.Second)); len(got) != 0 {
		t.Fatalf("heartbeat refreshed stale load: %+v", got)
	}
	if err := r.Register("p2", "p2-2", now.Add(time.Second)); !errors.Is(err, ErrStaleInstance) {
		t.Fatal(err)
	}
	if err := r.Register("p2", "p2-2", now.Add(4*time.Second)); err != nil {
		t.Fatal(err)
	}
	if err := r.Report("p2", "p2-1", Load{}, now.Add(4*time.Second)); !errors.Is(err, ErrStaleInstance) {
		t.Fatal(err)
	}
}

func TestRegistryCoreResourceFilterAndOrdering(t *testing.T) {
	r := NewRegistry([]string{"p1", "p2", "p3", "p4"}, time.Second, time.Second)
	now := time.Now()
	for _, id := range []string{"p1", "p2", "p3", "p4"} {
		if err := r.Register(id, id, now); err != nil {
			t.Fatal(err)
		}
	}
	loads := []Load{
		{CPUAvailable: 0.01, MemoryAvailable: 64 << 20, PoolIdle: [4]int{9}},
		{CPUAvailable: 1, MemoryAvailable: 1, PoolIdle: [4]int{9}},
		{CPUAvailable: 1, MemoryAvailable: 64 << 20, PoolIdle: [4]int{1}},
		{CPUAvailable: 1, MemoryAvailable: 64 << 20, PoolIdle: [4]int{2}},
	}
	for i, id := range []string{"p1", "p2", "p3", "p4"} {
		if err := r.Report(id, id, loads[i], now); err != nil {
			t.Fatal(err)
		}
	}
	got := r.Candidates(contract.ResourceSpec{CPUCores: 0.1, MemoryMB: 16}, now)
	if len(got) != 2 || got[0].ID != "p4" || got[1].ID != "p3" {
		t.Fatalf("unexpected candidates: %+v", got)
	}
}

func TestInvalidAndOutOfOrderLoadIsNotSchedulable(t *testing.T) {
	r := NewRegistry([]string{"p1"}, time.Second, time.Second)
	now := time.Now()
	if err := r.Register("p1", "i1", now); err != nil {
		t.Fatal(err)
	}
	load := Load{Sequence: 1, SampleTime: now, CPUAvailable: 1, MemoryAvailable: 64 << 20, PoolIdle: [4]int{1}}
	req := contract.ResourceSpec{CPUCores: 0.1, MemoryMB: 16}
	if err := r.Report("p1", "i1", load, now); err != nil || len(r.Candidates(req, now)) != 1 {
		t.Fatalf("valid sample rejected: %v", err)
	}
	invalid := Load{Sequence: 2, SampleTime: now.Add(time.Millisecond), InvalidReason: "probe failed"}
	if err := r.Report("p1", "i1", invalid, now.Add(time.Millisecond)); err != nil {
		t.Fatal(err)
	}
	if err := r.Report("p1", "i1", load, now.Add(2*time.Millisecond)); !errors.Is(err, ErrInvalidLoad) {
		t.Fatal(err)
	}
	if len(r.Candidates(req, now.Add(2*time.Millisecond))) != 0 {
		t.Fatal("invalid resource state treated as available")
	}
	load.Sequence, load.SampleTime = 3, now.Add(3*time.Millisecond)
	if err := r.Report("p1", "i1", load, load.SampleTime); err != nil || len(r.Candidates(req, load.SampleTime)) != 1 {
		t.Fatalf("fresh recovery rejected: %v", err)
	}
}
