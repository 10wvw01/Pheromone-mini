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
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"
	"unsafe"

	"triggerEngine/api"
	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/engine"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/local"
	"triggerEngine/internal/node"
	"triggerEngine/internal/nodeconfig"
	"triggerEngine/internal/queue"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/shmqueue"
	"triggerEngine/mockpool"
)

// Deterministic resource adapter isolates F3 scheduling and resource
// separation from CI host load. The production API uses NewSystem.
type localProbe struct {
	core, optional atomic.Int64
	disk           atomic.Uint64
	invalid        atomic.Bool
}

func (p *localProbe) Read(_ context.Context, _ config.Domain, fn contract.FunctionInfo) (resource.Snapshot, error) {
	if fn.Resource.DiskMB != 0 {
		p.optional.Add(1)
	} else {
		p.core.Add(1)
	}
	if p.invalid.Load() {
		return resource.Snapshot{}, errors.New("mock telemetry unavailable")
	}
	return resource.Snapshot{CPUAvailable: 2, CPULimit: 2, MemoryAvailable: 64 << 20, MemoryLimit: 64 << 20,
		DiskAvailable: p.disk.Load(), SampleTime: time.Now(), Source: "test"}, nil
}

func poolSet(t *testing.T) ([4]local.Pool, [4]*mockpool.WorkerPool) {
	t.Helper()
	var adapters [4]local.Pool
	var pools [4]*mockpool.WorkerPool
	for i := range pools {
		pools[i] = mockpool.NewWorkerPool(1)
		adapters[i] = pools[i]
		t.Cleanup(pools[i].Close)
	}
	return adapters, pools
}

const f3App = `{
  "app_name": "f3",
  "version": "0.6.0",
  "scheduler": {
    "delay_queue": {"enabled": false, "retry_interval_ms": 10, "max_wait_ms": 1000},
    "resource_probe": {"disk_path": "/tmp"}
  },
  "functions": [
    {"so_name":"b.so","func_name":"b","resource":{"cpu_cores":0.1,"memory_mb":8,"disk_mb":1}},
    {"so_name":"fallback.so","func_name":"fallback","resource":{"cpu_cores":0.1,"memory_mb":8}}
  ],
  "triggers":[
    {"bucket":"normalized","trigger_name":"exact","primitive_type":"BY_NAME","primitive":{"function":"b","key_name":"ready"}},
    {"bucket":"normalized","trigger_name":"fallback","primitive_type":"IMMEDIATE","primitive":{"function":"fallback"}}
  ]
}`

func f3Config(t *testing.T, capacity uint32) (nodeconfig.Config, string, string) {
	t.Helper()
	dir, err := os.MkdirTemp("", "ph-f3-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(dir) })
	c := nodeconfig.Config{
		Namespace: fmt.Sprintf("f3_%d_%d", os.Getpid(), time.Now().UnixNano()),
		RunDir:    dir, Processes: []string{"p1", "p2", "p3"},
		QueueCapacity: capacity, QueueMaxBytes: 2048, JournalCapacity: 64,
		HeartbeatMS: 100, HeartbeatTTLMS: 5000, LoadTTLMS: 500,
		SampleIntervalMS: 50, InputWriteTimeoutMS: 20, InputWriteRetries: 2,
		MaxWaitMS: 10000,
	}
	for _, name := range []string{c.InputName(), c.OutputName("p1"), c.OutputName("p2"), c.OutputName("p3"), c.JournalName()} {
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
	path, app := filepath.Join(dir, "node.json"), filepath.Join(dir, "app.json")
	if err := os.WriteFile(path, body, 0600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(app, []byte(f3App), 0600); err != nil {
		t.Fatal(err)
	}
	return c, path, app
}

func startF3Queue(t *testing.T, c nodeconfig.Config, path string) *process {
	t.Helper()
	p := start(t, build(t, c.RunDir, "queue-process"), path)
	eventually(t, func() error {
		_, err := queue.Notify(c.QueueSocket(), "input")
		return err
	})
	return p
}

func startLocal(t *testing.T, c nodeconfig.Config, id, app string, probe *localProbe, execute local.Execute) (*local.Service, *engine.Runtime, [4]*mockpool.WorkerPool) {
	t.Helper()
	adapters, pools := poolSet(t)
	s, err := local.New(c, id, adapters, probe, execute)
	if err != nil {
		t.Fatal(err)
	}
	r := engine.New(engine.Dependencies{Probe: probe, NodeDispatch: s.Submit, EncodeRef: encodeMockRef})
	t.Cleanup(func() { s.Close(); r.Close() })
	if err := r.Init(app); err != nil {
		t.Fatal(err)
	}
	if err := r.Seal(); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() error { return s.Start(r.LookupTask) })
	return s, r, pools
}

// Only the mock SDK knows the representation of its local handle.
func encodeMockRef(event contract.DataReadyEvent) (string, error) {
	if event.DataAddr == nil {
		return "", errors.New("missing mock SDK handle")
	}
	return *(*string)(event.DataAddr), nil
}

func event(ref string) contract.DataReadyEvent {
	handle := new(string)
	*handle = ref
	return contract.DataReadyEvent{AppName: "f3", Bucket: "normalized", Key: "ready", SessionID: "session", DataAddr: unsafe.Pointer(handle)}
}

func findRecord(t *testing.T, j *journal.Journal, ref string, state journal.State) journal.Record {
	t.Helper()
	var got journal.Record
	eventually(t, func() error {
		rows, err := j.List()
		if err != nil {
			return err
		}
		for _, row := range rows {
			if row.Task.DataRef == ref {
				got = row
				if row.State == state {
					return nil
				}
			}
		}
		return fmt.Errorf("ref=%s state=%s wanted=%s", ref, got.State, state)
	})
	return got
}

func TestF3ExistingTriggerLocalAndRemote(t *testing.T) {
	c, path, app := f3Config(t, 8)
	qproc := startF3Queue(t, c, path)
	nproc := start(t, build(t, c.RunDir, "node-scheduler"), path)
	j, err := journal.Open(c.JournalName())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = j.Close() })
	p1, p2, p3 := &localProbe{}, &localProbe{}, &localProbe{}
	p1.disk.Store(32 << 20)
	p3.disk.Store(32 << 20)
	p3.invalid.Store(true)
	var localRuns, badRuns, remoteRuns atomic.Int32
	execution := func(_ context.Context, task contract.TaskEnvelope) error {
		r, err := j.Get(task.TaskID)
		if err != nil || r.State != journal.Running || r.ExecutionAttempt != 1 {
			return fmt.Errorf("worker ran before journal confirmation: %+v %v", r, err)
		}
		if task.DataRef == "business-failure" {
			return errors.New("business failure")
		}
		localRuns.Add(1)
		return nil
	}
	s1, rt, pools := startLocal(t, c, "p1", app, p1, execution)
	_, _, _ = startLocal(t, c, "p2", app, p2, func(context.Context, contract.TaskEnvelope) error {
		badRuns.Add(1)
		return nil
	})
	_, _, _ = startLocal(t, c, "p3", app, p3, func(_ context.Context, x contract.TaskEnvelope) error {
		if x.DataRef != "remote-opaque" || x.FuncName != "b" {
			return errors.New("remote data changed")
		}
		remoteRuns.Add(1)
		return nil
	})
	// Core reporting is independent of tasks; disk is not sampled in the background.
	eventually(t, func() error {
		if p1.core.Load() < 2 || p2.core.Load() < 2 || p3.core.Load() < 2 {
			return errors.New("waiting for core reports")
		}
		return nil
	})
	if p1.optional.Load()+p2.optional.Load()+p3.optional.Load() != 0 {
		t.Fatal("non-core sampled without task")
	}
	if err := rt.Notify(event("local-opaque"), contract.FunctionIdentity{}); err != nil {
		t.Fatal(err)
	}
	r := findRecord(t, j, "local-opaque", journal.Completed)
	if r.TargetProcessInstanceID != s1.InstanceID() || r.DeliveryAttempt != 0 || r.ExecutionAttempt != 1 ||
		r.Task.FuncName != "b" || r.SourceCheck == nil || r.SourceCheck.DiskAvailable == 0 {
		t.Fatalf("local record=%+v", r)
	}
	if err := rt.Notify(event("business-failure"), contract.FunctionIdentity{}); err != nil {
		t.Fatal(err)
	}
	r = findRecord(t, j, "business-failure", journal.Failed)
	if r.ExecutionAttempt != 1 || r.LastError != "business failure" {
		t.Fatal(r)
	}
	// Occupy every source pool, keeping its workers occupied until test cleanup.
	release := make(chan struct{})
	defer close(release)
	for _, pool := range pools {
		eventually(t, func() error {
			if pool.TryEnqueue(contract.TaskEnvelope{}, func() { <-release }) != contract.EnqueueAccepted {
				return errors.New("worker not yet idle")
			}
			return nil
		})
	}
	// Force p2 to be selected first: keep p3's core snapshot invalid
	// until p2 has rejected on its own disk availability.
	if err := rt.Notify(event("remote-opaque"), contract.FunctionIdentity{}); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() error {
		rows, err := j.List()
		if err != nil {
			return err
		}
		for _, row := range rows {
			if row.Task.DataRef == "remote-opaque" && row.RejectedAttempt != 0 && row.TargetCheck != nil &&
				row.TargetCheck.Dimension == "disk" {
				return nil
			}
		}
		return errors.New("waiting for target disk rejection")
	})
	p3.invalid.Store(false)
	r = findRecord(t, j, "remote-opaque", journal.Completed)
	if r.TargetProcessID != "p3" || r.DeliveryAttempt < 2 || r.ExecutionAttempt != 1 || r.SourceCheck == nil ||
		r.TargetCheck == nil || r.TargetCheck.DiskAvailable == 0 || badRuns.Load() != 0 || remoteRuns.Load() != 1 || localRuns.Load() != 1 {
		t.Fatalf("remote=%+v local=%d rejected=%d remote=%d", r, localRuns.Load(), badRuns.Load(), remoteRuns.Load())
	}
	t.Logf("queue PID=%d node PID=%d local=%d remote=%d rejected=%d attempts=%d", qproc.cmd.Process.Pid, nproc.cmd.Process.Pid, localRuns.Load(), remoteRuns.Load(), badRuns.Load(), r.DeliveryAttempt)
}

// Public EventTriggerNotify must return a bounded synchronous failure after
// Input retries. Only the Node control plane is started to hold Input full.
func TestF3PublicAPIInputFull(t *testing.T) {
	// A fresh process owns the public singleton; repeated -count tests do not
	// reuse an already closed runtime.
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	cmd := exec.CommandContext(ctx, os.Args[0], "-test.run=^TestF3PublicAPIInputFullHelper$", "-test.v")
	cmd.Env = append(os.Environ(), "PH_F3_API_HELPER=1")
	out, err := cmd.CombinedOutput()
	t.Logf("%s", out)
	if err != nil {
		t.Fatal(err)
	}
}

func TestF3PublicAPIInputFullHelper(t *testing.T) {
	if os.Getenv("PH_F3_API_HELPER") != "1" {
		return
	}
	c, path, app := f3Config(t, 1)
	startF3Queue(t, c, path)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- node.RunControl(ctx, c) }()
	t.Cleanup(func() { cancel(); <-done })
	adapters, pools := poolSet(t)
	l, err := api.ConfigureNodeLocal(path, "p1", adapters, encodeMockRef, func(context.Context, contract.TaskEnvelope) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(l.Close)
	if err := api.TriggerInit(app); err != nil {
		t.Fatal(err)
	}
	eventually(t, func() error { return l.Start() })
	// Real Linux probe: observe a background report before any task arrives.
	var load node.Load
	eventually(t, func() error {
		res, err := node.Call(ctx, c.NodeSocket(), node.Request{Op: "status", ID: "p1"})
		if err != nil {
			return err
		}
		if res.Process == nil {
			return errors.New("missing process status")
		}
		load = res.Process.Load
		if load.Sequence < 2 || load.SampleTime.IsZero() || load.InvalidReason != "" ||
			load.CPULimit <= 0 || load.MemoryLimit == 0 || load.PoolIdle != [4]int{1, 1, 1, 1} {
			return fmt.Errorf("waiting for real CPU/memory and idle samples: %+v", load)
		}
		return nil
	})
	t.Logf("real core report seq=%d cpu_limit=%.3f cpu_used=%.3f cpu_available=%.3f memory_limit=%d memory_available=%d pool_idle=%v",
		load.Sequence, load.CPULimit, load.CPUUsed, load.CPUAvailable, load.MemoryLimit, load.MemoryAvailable, load.PoolIdle)
	release := make(chan struct{})
	defer close(release)
	for _, pool := range pools {
		if pool.TryEnqueue(contract.TaskEnvelope{}, func() { <-release }) != contract.EnqueueAccepted {
			t.Fatal("cannot occupy source")
		}
	}
	in, err := shmqueue.OpenQueue(c.InputName())
	if err != nil {
		t.Fatal(err)
	}
	defer in.Close()
	if err := in.Write([]byte("full"), time.Second); err != nil {
		t.Fatal(err)
	}
	begin := time.Now()
	err = api.EventTriggerNotify(event("input-full"), api.FunctionIdentity{})
	if err == nil || !strings.Contains(err.Error(), "stage=INPUT_WRITE_FAILED queue=input") || !strings.Contains(err.Error(), "task=") {
		t.Fatalf("missing synchronous error: %v", err)
	}
	var detail *api.APIError
	if !errors.As(err, &detail) || detail.TaskID == "" || detail.QueueID != "input" || detail.Stage != "INPUT_WRITE_FAILED" {
		t.Fatalf("missing structured dispatch error: %+v", detail)
	}
	if time.Since(begin) > 3*time.Second {
		t.Fatal("unbounded input submission")
	}
	j, err := journal.Open(c.JournalName())
	if err != nil {
		t.Fatal(err)
	}
	defer j.Close()
	r := findRecord(t, j, "input-full", journal.Failed)
	if r.Task.TaskID != detail.TaskID || r.InputWriteAttempts != 2 || r.ExecutionAttempt != 0 || !strings.Contains(r.LastError, "INPUT_WRITE_FAILED") {
		t.Fatal(r)
	}
	status, err := l.TaskStatus(detail.TaskID)
	if err != nil || status.State != journal.Failed {
		t.Fatalf("public status query: %+v %v", status, err)
	}
	rows, err := l.TasksBySession("session")
	if err != nil || len(rows) != 1 || rows[0].Task.TaskID != detail.TaskID {
		t.Fatalf("public session query: %+v %v", rows, err)
	}
}
