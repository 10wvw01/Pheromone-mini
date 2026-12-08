//go:build linux

package nodeprocess

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/node"
	"triggerEngine/internal/nodeconfig"
	"triggerEngine/internal/queue"
	"triggerEngine/internal/shmqueue"
)

// The producer and target are test clients; both actual scheduler binaries
// are independent OS processes. F3 will replace the clients with Local Scheduler.
func TestNodeDispatchIndependentProcesses(t *testing.T) {
	dir, err := os.MkdirTemp("", "ph-f2-e2e-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	c := nodeconfig.Config{
		Namespace: fmt.Sprintf("f2_e2e_%d_%d", os.Getpid(), time.Now().UnixNano()),
		RunDir:    dir, Processes: []string{"p1", "p2", "p3"},
		QueueCapacity: 8, QueueMaxBytes: 2048, JournalCapacity: 32,
		HeartbeatMS: 100, HeartbeatTTLMS: 15000, LoadTTLMS: 15000, MaxWaitMS: 15000,
	}
	for _, name := range []string{c.InputName(), c.OutputName("p1"), c.OutputName("p2"), c.OutputName("p3"), c.JournalName()} {
		name := name
		t.Cleanup(func() {
			if err := shmqueue.UnlinkRegion(name); err != nil && !errors.Is(err, syscall.ENOENT) {
				t.Error(err)
			}
		})
	}
	config := filepath.Join(dir, "node.json")
	body, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(config, body, 0600); err != nil {
		t.Fatal(err)
	}
	qbin, nbin := build(t, dir, "queue-process"), build(t, dir, "node-scheduler")
	qproc := start(t, qbin, config)
	eventually(t, func() error {
		_, err := queue.Notify(c.QueueSocket(), "input")
		return err
	})
	nproc := start(t, nbin, config)
	ctx := context.Background()
	call := func(req node.Request) (node.Response, error) {
		return node.Call(ctx, c.NodeSocket(), req)
	}
	reg := func(id, instance string, idle int) {
		t.Helper()
		eventually(t, func() error {
			_, err := call(node.Request{Op: "register", ID: id, Instance: instance})
			return err
		})
		_, err := call(node.Request{Op: "load", ID: id, Instance: instance, Load: node.Load{CPUAvailable: 1, MemoryAvailable: 64 << 20, PoolIdle: [4]int{idle}}})
		if err != nil {
			t.Fatal(err)
		}
	}
	reg("p1", "i1", 0)
	j, err := journal.Open(c.JournalName())
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	in, err := shmqueue.OpenQueue(c.InputName())
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	x := contract.TaskEnvelope{
		Version: 1, TaskID: "f2-independent", SourceProcessInstanceID: "i1",
		AppName: "demo", FuncName: "consume", SOName: "demo.so", SessionID: "session",
		DataRef: "opaque-shared-data-ref", Resource: contract.ResourceSpec{CPUCores: 0.1, MemoryMB: 16},
	}
	if _, _, err := j.Create(x); err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(x)
	if err != nil {
		t.Fatal(err)
	}
	if err := in.Write(payload, time.Second); err != nil {
		t.Fatal(err)
	}
	// No Notify: exercise F1 compensation with the actual Node watcher.
	eventually(t, func() error {
		r, err := j.Get(x.TaskID)
		if err != nil {
			return err
		}
		if r.State != journal.NodePending {
			return fmt.Errorf("state=%s", r.State)
		}
		return nil
	})
	// Kill the Node while it owns a pending task, then re-register clients.
	stop(t, nproc, syscall.SIGKILL)
	nproc2 := start(t, nbin, config)
	reg("p2", "i2", 4)
	receive := func(id string) (*shmqueue.Queue, contract.TaskDelivery, shmqueue.MessageLease, shmqueue.LeaseToken) {
		t.Helper()
		q, err := shmqueue.OpenQueue(c.OutputName(id))
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = q.Close() })
		token, err := shmqueue.NewLeaseToken()
		if err != nil {
			t.Fatal(err)
		}
		var l shmqueue.MessageLease
		eventually(t, func() error {
			var err error
			l, err = q.Lease(token, 5*time.Second)
			return err
		})
		var d contract.TaskDelivery
		if err := json.Unmarshal(l.Payload, &d); err != nil {
			t.Fatal(err)
		}
		if !journal.EqualTask(x, d.Task) || d.TargetProcessID != id {
			t.Fatalf("changed task: %+v", d)
		}
		return q, d, l, token
	}
	req := func(d contract.TaskDelivery, op string) node.Request {
		return node.Request{Op: op, ID: d.TargetProcessID, Instance: d.TargetProcessInstanceID, TaskID: d.Task.TaskID, DeliveryAttempt: d.DeliveryAttempt, Reason: "target no capacity"}
	}
	q2, d2, l2, tok2 := receive("p2")
	if d2.DeliveryAttempt != 1 {
		t.Fatal(d2)
	}
	if _, err := call(req(d2, "admission_reject")); err != nil {
		t.Fatal(err)
	}
	if err := q2.Ack(tok2, l2.Sequence); err != nil {
		t.Fatal(err)
	}
	reg("p3", "i3", 1)
	q3, d3, l3, tok3 := receive("p3")
	if d3.DeliveryAttempt != 2 {
		t.Fatal(d3)
	}
	if _, err := call(req(d2, "admission_accept")); err == nil {
		t.Fatal("accepted stale delivery")
	}
	if _, err := call(req(d3, "admission_check")); err != nil {
		t.Fatal(err)
	}
	if _, err := call(req(d3, "admission_accept")); err != nil {
		t.Fatal(err)
	}
	if err := q3.Ack(tok3, l3.Sequence); err != nil {
		t.Fatal(err)
	}
	r, err := j.Get(x.TaskID)
	if err != nil || r.State != journal.Accepted || r.DeliveryAttempt != 2 || r.ExecutionAttempt != 0 || r.QueueWriteAttempts != 2 {
		t.Fatalf("journal=%+v err=%v", r, err)
	}
	for _, q := range []*shmqueue.Queue{in, q2, q3} {
		if _, err := q.Read(); !errors.Is(err, shmqueue.ErrEmpty) {
			t.Fatalf("queue not empty: %v", err)
		}
	}
	t.Logf("queue PID=%d, node old PID=%d, node new PID=%d, target=%s, attempt=%d, state=%s", qproc.cmd.Process.Pid, nproc.cmd.Process.Pid, nproc2.cmd.Process.Pid, r.TargetProcessID, r.DeliveryAttempt, r.State)
	stop(t, nproc2, syscall.SIGTERM)
	stop(t, qproc, syscall.SIGTERM)
}
