//go:build linux

package node

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
	"time"

	"triggerEngine/internal/journal"
	"triggerEngine/internal/processlease"
	"triggerEngine/internal/shmqueue"
)

func TestF4RecoverAllOwnedStatesAndFence(t *testing.T) {
	s, reg := fixture(t, 16)
	instance := "0123456789abcdef0123456789abcdef"
	f, err := processlease.Hold(s.cfg, instance)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	old := time.Now().Add(-20 * time.Second)
	if err := reg.Register("p1", instance, old); err != nil {
		t.Fatal(err)
	}
	records := make(map[journal.State]journal.Record)
	for _, state := range []journal.State{journal.Created, journal.LocalAccepted, journal.InputQueued, journal.OutputPending, journal.OutputQueued, journal.Accepted, journal.Running, journal.Completed} {
		x := task(string(state))
		x.SourceProcessInstanceID = instance
		r, _, err := s.journal.Create(x)
		if err != nil {
			t.Fatal(err)
		}
		move := func(next journal.State) {
			t.Helper()
			r, err = s.journal.CompareAndSwap(r, next, func(r *journal.Record) {
				if next == journal.LocalAccepted || next == journal.OutputPending {
					r.TargetProcessID, r.TargetProcessInstanceID = "p1", instance
					if next == journal.OutputPending {
						r.DeliveryAttempt = 1
					}
				}
				if next == journal.Running {
					r.ExecutionAttempt++
				}
			})
			if err != nil {
				t.Fatal(err)
			}
		}
		switch state {
		case journal.LocalAccepted:
			move(journal.LocalAccepted)
		case journal.InputQueued:
			move(journal.InputQueued)
		case journal.OutputPending, journal.OutputQueued, journal.Accepted:
			move(journal.NodePending)
			move(journal.OutputPending)
			if state != journal.OutputPending {
				move(journal.OutputQueued)
			}
			if state == journal.Accepted {
				move(journal.Accepted)
			}
		case journal.Running, journal.Completed:
			move(journal.LocalAccepted)
			move(journal.Running)
			if state == journal.Completed {
				move(journal.Completed)
			}
		}
		records[state] = r
	}
	s.schedule(context.Background())
	if p, _ := reg.Snapshot("p1"); p.State != ProcessSuspect {
		t.Fatal(p)
	}
	for _, state := range []journal.State{journal.Created, journal.LocalAccepted, journal.OutputPending, journal.OutputQueued, journal.Accepted, journal.Running, journal.Completed} {
		if got := record(t, s, string(state)); got.State != state {
			t.Fatalf("live owner changed %s to %s", state, got.State)
		}
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}
	// Simulate Node restart with an empty registry. The instance lock is
	// sufficient to establish death without trusting stale load snapshots.
	s.registry = NewRegistry(s.cfg.Processes, time.Second, time.Second)
	s.schedule(context.Background())
	for _, state := range []journal.State{journal.Created, journal.LocalAccepted, journal.OutputPending, journal.OutputQueued, journal.Accepted, journal.Running} {
		if got := record(t, s, string(state)); got.State != journal.RetryPending || got.LastError == "" {
			t.Fatalf("not recovered: %+v", got)
		}
	}
	if got := record(t, s, string(journal.Completed)); got.State != journal.Completed {
		t.Fatal(got)
	}
	if got := record(t, s, string(journal.InputQueued)); got.State != journal.NodePending {
		t.Fatal(got)
	}
	if _, err := s.journal.CompareAndSwap(records[journal.Running], journal.Completed, nil); !errors.Is(err, journal.ErrStateConflict) {
		t.Fatalf("stale completion accepted: %v", err)
	}
}

func TestF4ReclaimedInputCannotResurrectTask(t *testing.T) {
	s, _ := fixture(t, 4)
	x := task("retired")
	r, _, err := s.journal.Create(x)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := s.journal.CompareAndSwap(r, journal.Failed, nil); err != nil {
		t.Fatal(err)
	}
	if n, err := s.journal.Reclaim(time.Now()); err != nil || n != 1 {
		t.Fatalf("reclaim %d %v", n, err)
	}
	b, err := json.Marshal(x)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.input.Write(b, time.Second); err != nil {
		t.Fatal(err)
	}
	token, err := shmqueue.NewLeaseToken()
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.input.Lease(token, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.consume(l, token); err != nil {
		t.Fatal(err)
	}
	if _, err := s.journal.Get(x.TaskID); !errors.Is(err, journal.ErrTaskNotFound) {
		t.Fatal("stale input resurrected reclaimed task", err)
	}
	if _, err := s.input.Read(); !errors.Is(err, shmqueue.ErrEmpty) {
		t.Fatal(err)
	}
}

func TestF4RecoveredTaskExpiresInsteadOfRedispatching(t *testing.T) {
	s, _ := fixture(t, 4)
	instance := "fedcba9876543210fedcba9876543210"
	f, err := processlease.Hold(s.cfg, instance)
	if err != nil {
		t.Fatal(err)
	}
	x := task("dead-past-deadline")
	x.SourceProcessInstanceID = instance
	x.Deadline = time.Now().Add(-time.Second)
	r, _, err := s.journal.Create(x)
	if err != nil {
		t.Fatal(err)
	}
	r, err = s.journal.CompareAndSwap(r, journal.LocalAccepted, func(r *journal.Record) {
		r.TargetProcessID, r.TargetProcessInstanceID = "p1", instance
	})
	if err != nil {
		t.Fatal(err)
	}
	r, err = s.journal.CompareAndSwap(r, journal.Running, func(r *journal.Record) { r.ExecutionAttempt = 1 })
	if err != nil {
		t.Fatal(err)
	}
	s.schedule(context.Background())
	if got := record(t, s, x.TaskID); got.State != journal.Running {
		t.Fatal("scheduling deadline must not interrupt a live execution", got)
	}
	_ = f.Close()
	s.schedule(context.Background())
	s.schedule(context.Background())
	if got := record(t, s, x.TaskID); got.State != journal.Expired || got.ExecutionAttempt != 1 || got.LastError == "" {
		t.Fatal(got)
	}
}
