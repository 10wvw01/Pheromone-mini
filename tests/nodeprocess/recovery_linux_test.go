//go:build linux

package nodeprocess

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/node"
	"triggerEngine/internal/nodeconfig"
	"triggerEngine/internal/queue"
)

// Actual independent business processes run F3's Local Service and real
// four-worker Mock Pool. Only resource values and business data are fixtures.
func TestF4BusinessHelper(t *testing.T) {
	if os.Getenv("PH_F4_HELPER") != "1" {
		return
	}
	c, err := nodeconfig.Load(os.Getenv("PH_F4_CONFIG"))
	if err != nil {
		t.Fatal(err)
	}
	id := os.Getenv("PH_F4_ID")
	p := &localProbe{}
	p.disk.Store(32 << 20)
	s, rt, _ := startLocal(t, c, id, os.Getenv("PH_F4_APP"), p, func(ctx context.Context, x contract.TaskEnvelope) error {
		if x.DataRef != "recover-ref" {
			return errors.New("wrong data reference")
		}
		if os.Getenv("PH_F4_BLOCK") == "1" {
			<-ctx.Done()
			return ctx.Err()
		}
		return nil
	})
	if err := os.WriteFile(filepath.Join(c.RunDir, id+".instance"), []byte(s.InstanceID()), 0600); err != nil {
		t.Fatal(err)
	}
	if os.Getenv("PH_F4_SUBMIT") == "1" {
		if err := rt.Notify(event("recover-ref"), contract.FunctionIdentity{}); err != nil {
			t.Fatal(err)
		}
	}
	// Parent controls termination, including SIGSTOP/SIGKILL injection.
	time.Sleep(time.Minute)
}

func f4Business(t *testing.T, c nodeconfig.Config, path, app, id string, submit, block bool) (*process, string) {
	t.Helper()
	marker := filepath.Join(c.RunDir, id+".instance")
	_ = os.Remove(marker)
	cmd := exec.Command(os.Args[0], "-test.run=^TestF4BusinessHelper$", "-test.v")
	cmd.Env = append(os.Environ(), "PH_F4_HELPER=1", "PH_F4_CONFIG="+path, "PH_F4_APP="+app, "PH_F4_ID="+id)
	if submit {
		cmd.Env = append(cmd.Env, "PH_F4_SUBMIT=1")
	}
	if block {
		cmd.Env = append(cmd.Env, "PH_F4_BLOCK=1")
	}
	cmd.Stdout, cmd.Stderr = os.Stdout, os.Stderr
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	p := &process{cmd: cmd, done: make(chan error, 1)}
	go func() {
		p.done <- cmd.Wait()
		close(p.done)
	}()
	t.Cleanup(func() {
		_ = p.cmd.Process.Kill()
		<-p.done
	})
	var instance string
	eventually(t, func() error {
		data, err := os.ReadFile(marker)
		if err == nil {
			instance = string(data)
			if len(instance) != 32 {
				return errors.New("instance not ready")
			}
		}
		return err
	})
	return p, instance
}

func TestF4BusinessCrashAndDoubleServiceRestart(t *testing.T) {
	c, path, app := f3Config(t, 8)
	c.HeartbeatTTLMS = 700
	c.MaxWaitMS = 30000
	body, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	qbin, nbin := build(t, c.RunDir, "queue-process"), build(t, c.RunDir, "node-scheduler")
	qready := func() error {
		_, err := queue.Notify(c.QueueSocket(), "input")
		return err
	}
	qproc := start(t, qbin, path)
	eventually(t, qready)
	nproc := start(t, nbin, path)
	j, err := journal.Open(c.JournalName())
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	p1, i1 := f4Business(t, c, path, app, "p1", true, true)
	p2, i2 := f4Business(t, c, path, app, "p2", false, true)
	r1 := findRecord(t, j, "recover-ref", journal.Running)
	if r1.TargetProcessInstanceID != i1 || r1.DeliveryAttempt != 0 || r1.ExecutionAttempt != 1 {
		t.Fatalf("source not running locally: %+v", r1)
	}
	// A live but suspended process must become SUSPECT, not be recovered.
	if err := p1.cmd.Process.Signal(syscall.SIGSTOP); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() error {
		res, err := node.Call(context.Background(), c.NodeSocket(), node.Request{Op: "status", ID: "p1"})
		if err != nil {
			return err
		}
		if res.Process == nil || res.Process.State != node.ProcessSuspect {
			return errors.New("waiting for SUSPECT")
		}
		return nil
	})
	if got, err := j.Get(r1.Task.TaskID); err != nil || got.State != journal.Running || got.ExecutionAttempt != 1 {
		t.Fatalf("suspended owner was recovered: %+v %v", got, err)
	}
	stop(t, p1, syscall.SIGKILL)
	var r2 journal.Record
	eventually(t, func() error {
		var err error
		r2, err = j.Get(r1.Task.TaskID)
		if err != nil {
			return err
		}
		if r2.State != journal.Running || r2.TargetProcessInstanceID != i2 || r2.ExecutionAttempt != 2 {
			return fmt.Errorf("waiting remote running: %+v", r2)
		}
		return nil
	})
	// Both control services crash while target Worker is still alive.
	stop(t, nproc, syscall.SIGKILL)
	stop(t, qproc, syscall.SIGKILL)
	q2 := start(t, qbin, path)
	eventually(t, qready)
	n2 := start(t, nbin, path)
	eventually(t, func() error {
		res, err := node.Call(context.Background(), c.NodeSocket(), node.Request{Op: "status", ID: "p2"})
		if err != nil {
			return err
		}
		if res.Process == nil || res.Process.Instance != i2 || res.Process.State != node.ProcessReady || res.Process.LoadSequence == 0 {
			return errors.New("waiting target re-registration and fresh load")
		}
		return nil
	})
	if got, err := j.Get(r1.Task.TaskID); err != nil || got.State != journal.Running || got.ExecutionAttempt != 2 {
		t.Fatalf("service restart duplicated live execution: %+v %v", got, err)
	}
	p3, i3 := f4Business(t, c, path, app, "p3", false, false)
	stop(t, p2, syscall.SIGKILL)
	r3 := findRecord(t, j, "recover-ref", journal.Completed)
	if r3.Task.TaskID != r1.Task.TaskID || r3.TargetProcessInstanceID != i3 ||
		r3.ExecutionAttempt != 3 || r3.DeliveryAttempt != 2 {
		t.Fatalf("recovery outcome: %+v", r3)
	}
	if _, err := j.CompareAndSwap(r2, journal.Completed, nil); !errors.Is(err, journal.ErrStateConflict) {
		t.Fatalf("old execution state accepted: %v", err)
	}
	// New process instance, not reuse of old identity; late old heartbeat rejected.
	p1new, i1new := f4Business(t, c, path, app, "p1", false, false)
	if i1 == i1new {
		t.Fatal("instance ID reused")
	}
	if _, err := node.Call(context.Background(), c.NodeSocket(), node.Request{Op: "heartbeat", ID: "p1", Instance: i1}); err == nil {
		t.Fatal("late old heartbeat accepted")
	}
	res, err := node.Call(context.Background(), c.NodeSocket(), node.Request{Op: "task_status", TaskID: r1.Task.TaskID})
	if err != nil || res.Task == nil || res.Task.State != journal.Completed {
		t.Fatalf("async status query: %+v %v", res, err)
	}
	t.Logf("source PID=%d target PID=%d final PID=%d replacement PID=%d queue=%d->%d node=%d->%d task=%s delivery=%d execution=%d state=%s",
		p1.cmd.Process.Pid, p2.cmd.Process.Pid, p3.cmd.Process.Pid, p1new.cmd.Process.Pid,
		qproc.cmd.Process.Pid, q2.cmd.Process.Pid, nproc.cmd.Process.Pid, n2.cmd.Process.Pid,
		r3.Task.TaskID, r3.DeliveryAttempt, r3.ExecutionAttempt, r3.State)
	stop(t, p1new, syscall.SIGKILL)
	stop(t, p3, syscall.SIGKILL)
	stop(t, n2, syscall.SIGTERM)
	stop(t, q2, syscall.SIGTERM)
}
