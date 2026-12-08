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
	"triggerEngine/internal/shmqueue"
)

func build(t *testing.T, dir, name string) string {
	t.Helper()
	bin := filepath.Join(dir, name)
	cmd := exec.Command("go", "build", "-o", bin, "./cmd/"+name)
	cmd.Dir = "../.."
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("build %s: %v: %s", name, err, out)
	}
	return bin
}

type process struct {
	cmd  *exec.Cmd
	done chan error
}

func start(t *testing.T, bin, config string) *process {
	t.Helper()
	cmd := exec.Command(bin, "-config", config)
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
		// Kill is safe after exit. A closed completion channel permits
		// cleanup even if the test already observed the process exit.
		_ = p.cmd.Process.Kill()
		<-p.done
	})
	return p
}

func stop(t *testing.T, p *process, sig os.Signal) {
	t.Helper()
	if err := p.cmd.Process.Signal(sig); err != nil {
		t.Fatal(err)
	}
	select {
	case err := <-p.done:
		if sig != syscall.SIGKILL && err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("process did not stop")
	}
}

func eventually(t *testing.T, fn func() error) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		if err := fn(); err == nil {
			return
		} else if time.Now().After(deadline) {
			t.Fatal(err)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestIndependentProcessEntrypoints(t *testing.T) {
	dir, err := os.MkdirTemp("", "ph-node-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	c := nodeconfig.Config{
		Namespace: fmt.Sprintf("ph_test_%d_%d", os.Getpid(), time.Now().UnixNano()),
		RunDir:    dir, Processes: []string{"p1", "p2"},
		QueueCapacity: 8, QueueMaxBytes: 2048, JournalCapacity: 8,
		HeartbeatMS: 100, HeartbeatTTLMS: 2000, LoadTTLMS: 1000,
	}
	for _, name := range []string{c.InputName(), c.OutputName("p1"), c.OutputName("p2"), c.JournalName()} {
		name := name
		t.Cleanup(func() {
			if err := shmqueue.UnlinkRegion(name); err != nil && !errors.Is(err, syscall.ENOENT) {
				t.Error(err)
			}
		})
	}
	body, err := json.Marshal(c)
	if err != nil {
		t.Fatal(err)
	}
	config := filepath.Join(dir, "node.json")
	if err := os.WriteFile(config, body, 0600); err != nil {
		t.Fatal(err)
	}
	queueBin := build(t, dir, "queue-process")
	nodeBin := build(t, dir, "node-scheduler")
	qproc := start(t, queueBin, config)
	eventually(t, func() error {
		_, err := os.Stat(c.QueueSocket())
		return err
	})
	nproc := start(t, nodeBin, config)
	if qproc.cmd.Process.Pid == nproc.cmd.Process.Pid {
		t.Fatal("roles must be distinct processes")
	}
	ctx := context.Background()
	eventually(t, func() error {
		_, err := node.Call(ctx, c.NodeSocket(), node.Request{Op: "register", ID: "p2", Instance: "i2"})
		return err
	})
	_, err = node.Call(ctx, c.NodeSocket(), node.Request{Op: "load", ID: "p2", Instance: "i2", Load: node.Load{CPUAvailable: 1, MemoryAvailable: 64 << 20, PoolIdle: [4]int{1}}})
	if err != nil {
		t.Fatal(err)
	}
	res, err := node.Call(ctx, c.NodeSocket(), node.Request{Op: "candidates", Resource: contract.ResourceSpec{CPUCores: 0.1, MemoryMB: 16}})
	if err != nil || len(res.Candidates) != 1 || res.Candidates[0].ID != "p2" {
		t.Fatalf("candidates=%+v err=%v", res, err)
	}
	q, err := shmqueue.OpenQueue(c.OutputName("p1"))
	if err != nil {
		t.Fatal(err)
	}
	defer q.Close()
	j, err := journal.Open(c.JournalName())
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	task := contract.TaskEnvelope{Version: 1, TaskID: "task-1", DataRef: "opaque"}
	if _, _, err := j.Create(task); err != nil {
		t.Fatal(err)
	}
	if err := q.Write([]byte("survives-restart"), time.Second); err != nil {
		t.Fatal(err)
	}
	stop(t, qproc, syscall.SIGKILL)
	qproc2 := start(t, queueBin, config)
	eventually(t, func() error {
		// A new connection, not the stale socket inode, proves readiness.
		_, err := queue.Notify(c.QueueSocket(), "input")
		return err
	})
	got, err := q.Read()
	if err != nil || string(got) != "survives-restart" {
		t.Fatalf("queue=%q err=%v", got, err)
	}
	rec, err := j.Get(task.TaskID)
	if err != nil || rec.Task != task {
		t.Fatalf("journal=%+v err=%v", rec, err)
	}
	t.Logf("queue PID=%d, restarted PID=%d, node PID=%d; SHM and Journal preserved", qproc.cmd.Process.Pid, qproc2.cmd.Process.Pid, nproc.cmd.Process.Pid)
	stop(t, qproc2, syscall.SIGTERM)
	stop(t, nproc, syscall.SIGTERM)
}
