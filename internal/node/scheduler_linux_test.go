//go:build linux

package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"testing"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/nodeconfig"
	"triggerEngine/internal/queue"
	"triggerEngine/internal/shmqueue"
)

func fixture(t *testing.T, capacity uint32) (*Scheduler, *Registry) {
	t.Helper()
	dir, err := os.MkdirTemp("", "ph-f2-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	c := nodeconfig.Config{
		Namespace: fmt.Sprintf("f2_%d_%d", os.Getpid(), time.Now().UnixNano()),
		RunDir:    dir, Processes: []string{"p1", "p2", "p3"},
		QueueCapacity: capacity, QueueMaxBytes: 2048, JournalCapacity: 32,
		HeartbeatMS: 100, HeartbeatTTLMS: 10000, LoadTTLMS: 10000,
		OutputWriteTimeoutMS: 10, OutputWriteRetries: 2,
	}
	j, err := journal.OpenOrCreate(c.JournalName(), c.JournalCapacity)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close(); _ = j.Unlink() })
	specs := []queue.QueueSpec{{ID: "input", Name: c.InputName(), Capacity: capacity, MaxBytes: 2048}}
	for _, id := range c.Processes {
		specs = append(specs, queue.QueueSpec{ID: "out:" + id, Name: c.OutputName(id), Capacity: capacity, MaxBytes: 2048})
	}
	server, err := queue.StartServer(c.QueueSocket(), specs)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = server.Close()
		for _, spec := range specs {
			_ = shmqueue.UnlinkQueue(spec.Name)
		}
	})
	reg := NewRegistry(c.Processes, 10*time.Second, 10*time.Second)
	s, err := OpenScheduler(c, reg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s, reg
}

func task(id string) contract.TaskEnvelope {
	return contract.TaskEnvelope{
		Version: 1, TaskID: id, SourceProcessInstanceID: "i1", AppName: "app",
		FuncName: "b", SOName: "b.so", SessionID: "session", DataRef: "opaque-reference",
		Resource: contract.ResourceSpec{CPUCores: 0.1, MemoryMB: 16},
	}
}

func report(t *testing.T, r *Registry, id, instance string, n int) {
	t.Helper()
	now := time.Now()
	if err := r.Register(id, instance, now); err != nil {
		t.Fatal(err)
	}
	if err := r.Report(id, instance, Load{CPUAvailable: 1, MemoryAvailable: 64 << 20, PoolIdle: [4]int{n}}, now); err != nil {
		t.Fatal(err)
	}
}

func record(t *testing.T, s *Scheduler, id string) journal.Record {
	t.Helper()
	r, err := s.journal.Get(id)
	if err != nil {
		t.Fatal(err)
	}
	return r
}

func claim(t *testing.T, s *Scheduler, x contract.TaskEnvelope) {
	t.Helper()
	if _, _, err := s.journal.Create(x); err != nil {
		t.Fatal(err)
	}
	body, err := json.Marshal(x)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.input.Write(body, time.Second); err != nil {
		t.Fatal(err)
	}
	token, err := shmqueue.NewLeaseToken()
	if err != nil {
		t.Fatal(err)
	}
	lease, err := s.input.Lease(token, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.consume(lease, token); err != nil {
		t.Fatal(err)
	}
}

func delivery(t *testing.T, s *Scheduler, id string) (contract.TaskDelivery, shmqueue.MessageLease, shmqueue.LeaseToken) {
	t.Helper()
	token, err := shmqueue.NewLeaseToken()
	if err != nil {
		t.Fatal(err)
	}
	l, err := s.outputs[id].Lease(token, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	var d contract.TaskDelivery
	if err := json.Unmarshal(l.Payload, &d); err != nil {
		t.Fatal(err)
	}
	return d, l, token
}

func result(d contract.TaskDelivery, op string) Request {
	return Request{Version: 1, Op: op, ID: d.TargetProcessID, Instance: d.TargetProcessInstanceID, TaskID: d.Task.TaskID, DeliveryAttempt: d.DeliveryAttempt, Reason: "no capacity"}
}

func TestPendingRejectReselectAndFence(t *testing.T) {
	s, r := fixture(t, 8)
	x := task("fenced")
	report(t, r, "p1", "i1", 9)
	claim(t, s, x)
	claim(t, s, x)
	s.schedule(context.Background())
	if got := record(t, s, x.TaskID); got.State != journal.NodePending || got.DeliveryAttempt != 0 {
		t.Fatalf("old source load must not select source: %+v", got)
	}
	report(t, r, "p2", "i2", 4)
	report(t, r, "p3", "i3", 1)
	s.schedule(context.Background())
	d, l, token := delivery(t, s, "p2")
	if !journal.EqualTask(d.Task, x) || d.DeliveryAttempt != 1 || d.TargetProcessInstanceID != "i2" {
		t.Fatalf("unexpected delivery: %+v", d)
	}
	if out := s.Admission(result(d, "admission_reject"), time.Now()); out.Error != "" {
		t.Fatal(out.Error)
	}
	if err := s.outputs["p2"].Ack(token, l.Sequence); err != nil {
		t.Fatal(err)
	}
	s.schedule(context.Background())
	d2, l2, token2 := delivery(t, s, "p3")
	if d2.DeliveryAttempt != 2 {
		t.Fatal(d2)
	}
	if out := s.Admission(result(d, "admission_accept"), time.Now()); out.Error == "" {
		t.Fatal("stale attempt accepted")
	}
	if out := s.Admission(result(d2, "admission_check"), time.Now()); out.Error != "" {
		t.Fatal(out.Error)
	}
	if out := s.Admission(result(d2, "admission_accept"), time.Now()); out.Error != "" {
		t.Fatal(out.Error)
	}
	if out := s.Admission(result(d2, "admission_accept"), time.Now()); out.Error != "" || !out.Duplicate {
		t.Fatalf("non-idempotent accept: %+v", out)
	}
	if err := s.outputs["p3"].Ack(token2, l2.Sequence); err != nil {
		t.Fatal(err)
	}
	claim(t, s, x)
	got := record(t, s, x.TaskID)
	if got.State != journal.Accepted || got.DeliveryAttempt != 2 || got.ExecutionAttempt != 0 || got.QueueWriteAttempts != 2 {
		t.Fatalf("unexpected final state: %+v", got)
	}
}

func TestPendingAllowsSourceOrRejectedTargetOnlyAfterFreshReport(t *testing.T) {
	s, r := fixture(t, 8)
	report(t, r, "p1", "i1", 3)
	x := task("source-refresh")
	claim(t, s, x)
	s.schedule(context.Background())
	if got := record(t, s, x.TaskID); got.State != journal.NodePending {
		t.Fatal(got)
	}
	report(t, r, "p1", "i1", 3)
	s.schedule(context.Background())
	d, l, token := delivery(t, s, "p1")
	if out := s.Admission(result(d, "admission_reject"), time.Now()); out.Error != "" {
		t.Fatal(out.Error)
	}
	if err := s.outputs["p1"].Ack(token, l.Sequence); err != nil {
		t.Fatal(err)
	}
	s.schedule(context.Background())
	if got := record(t, s, x.TaskID); got.State != journal.NodePending || got.DeliveryAttempt != 1 {
		t.Fatal(got)
	}
	report(t, r, "p1", "i1", 3)
	s.schedule(context.Background())
	d, _, _ = delivery(t, s, "p1")
	if d.DeliveryAttempt != 2 {
		t.Fatal(d)
	}
}

func TestFullOutputRetriesThenAlternate(t *testing.T) {
	s, r := fixture(t, 1)
	report(t, r, "p2", "i2", 4)
	report(t, r, "p3", "i3", 1)
	if err := s.outputs["p2"].Write([]byte("full"), time.Second); err != nil {
		t.Fatal(err)
	}
	x := task("full")
	claim(t, s, x)
	s.schedule(context.Background())
	d, _, _ := delivery(t, s, "p3")
	got := record(t, s, x.TaskID)
	if d.DeliveryAttempt != 2 || got.State != journal.OutputQueued || got.QueueWriteAttempts != 3 || got.ExecutionAttempt != 0 {
		t.Fatalf("delivery=%+v record=%+v", d, got)
	}
}

func TestDeadlineAndCAS(t *testing.T) {
	s, _ := fixture(t, 8)
	x := task("expire")
	x.Deadline = time.Now().Add(-time.Second)
	claim(t, s, x)
	before := record(t, s, x.TaskID)
	s.schedule(context.Background())
	after := record(t, s, x.TaskID)
	if after.State != journal.Expired || after.LastError == "" {
		t.Fatal(after)
	}
	if _, err := s.journal.CompareAndSwap(before, journal.OutputPending, nil); !errors.Is(err, journal.ErrStateConflict) {
		t.Fatal(err)
	}
	claim(t, s, x)
	if got := record(t, s, x.TaskID); got.State != journal.Expired {
		t.Fatal(got)
	}
}

func TestResumeOutputPendingSameAttempt(t *testing.T) {
	s, r := fixture(t, 8)
	report(t, r, "p2", "i2", 1)
	x := task("resume")
	claim(t, s, x)
	old := record(t, s, x.TaskID)
	_, err := s.journal.CompareAndSwap(old, journal.OutputPending, func(r *journal.Record) {
		r.TargetProcessID, r.TargetProcessInstanceID = "p2", "i2"
		r.DeliveryAttempt = 1
	})
	if err != nil {
		t.Fatal(err)
	}
	s.schedule(context.Background())
	d, _, _ := delivery(t, s, "p2")
	if d.DeliveryAttempt != 1 || record(t, s, x.TaskID).State != journal.OutputQueued {
		t.Fatal(d)
	}
}
