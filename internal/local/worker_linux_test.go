//go:build linux

package local

import (
	"context"
	"fmt"
	"os"
	"sync/atomic"
	"testing"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/nodeconfig"
	"triggerEngine/internal/shmqueue"
)

func TestCompletionRetriesWithoutReexecutingBusiness(t *testing.T) {
	name := fmt.Sprintf("/f4_ack_%d_%d", os.Getpid(), time.Now().UnixNano())
	j, err := journal.OpenOrCreate(name, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = j.Close(); _ = j.Unlink() }()
	region, err := shmqueue.OpenRegion(name)
	if err != nil {
		t.Fatal(err)
	}
	defer region.Close()
	task := contract.TaskEnvelope{TaskID: "once"}
	r, _, err := j.Create(task)
	if err != nil {
		t.Fatal(err)
	}
	_, err = j.CompareAndSwap(r, journal.LocalAccepted, func(r *journal.Record) {
		r.TargetProcessID, r.TargetProcessInstanceID = "p1", "i1"
	})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	var runs atomic.Int32
	entered, release := make(chan struct{}), make(chan struct{})
	s := &Service{cfg: nodeconfig.Config{PendingRetryMS: 10}, id: "p1", instance: "i1", journal: j, ctx: ctx,
		execute: func(context.Context, contract.TaskEnvelope) error {
			runs.Add(1)
			close(entered)
			<-release
			return nil
		}}
	done := make(chan struct{})
	go func() { defer close(done); s.runWorker(task, 0) }()
	select {
	case <-entered:
	case <-time.After(3 * time.Second):
		t.Fatal("worker did not enter business function")
	}
	// Hold the real journal lock longer than one region operation timeout.
	// Worker returns from the function during this window.
	err = region.WithLock(func([]byte) error {
		close(release)
		time.Sleep(1250 * time.Millisecond)
		select {
		case <-done:
			return fmt.Errorf("completion abandoned during lock contention")
		default:
			return nil
		}
	})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("completion was not retried")
	}
	r, err = j.Get(task.TaskID)
	if err != nil || r.State != journal.Completed || r.ExecutionAttempt != 1 || runs.Load() != 1 {
		t.Fatalf("record=%+v business_runs=%d err=%v", r, runs.Load(), err)
	}
	// A duplicate callback must not execute the already completed task.
	s.runWorker(task, 0)
	if runs.Load() != 1 {
		t.Fatal("duplicate callback executed business")
	}
}
