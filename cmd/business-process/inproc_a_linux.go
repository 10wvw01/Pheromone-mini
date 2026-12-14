package main

import (
	"context"
	"encoding/binary"
	"fmt"
	"log/slog"
	"runtime"
	"strings"
	"time"

	"triggerEngine/api"
	"triggerEngine/internal/config"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/engine"
	"triggerEngine/internal/perftrace"
	"triggerEngine/internal/resource"
	"triggerEngine/internal/timing"
	"triggerEngine/internal/wiring"
	"triggerEngine/shm"
)

// Only the serial actor calls Read. Preserve Linux.Warm and the exact snapshot
// used by the router, including cache hits.
type observedProbe struct {
	*resource.Linux
	snapshot resource.Snapshot
	err      error
}

func (p *observedProbe) Read(ctx context.Context, d config.Domain, fn contract.FunctionInfo) (resource.Snapshot, error) {
	p.snapshot, p.err = p.Linux.Read(ctx, d, fn)
	return p.snapshot, p.err
}

func runtimeStats(label string) {
	var m runtime.MemStats
	runtime.ReadMemStats(&m)
	slog.Info(label, "gc", m.NumGC, "goroutines", runtime.NumGoroutine(), "gomaxprocs", runtime.GOMAXPROCS(0))
}

func runInprocA(ctx context.Context, data *shm.ShmPool, paths []string, prefix string) error {
	probe := &observedProbe{Linux: resource.NewLinux(timing.System{}, nil)}
	f := newChainFixture(data, slog.Default(), probe.Linux, 16)
	f.unblocked, f.deferWorkerLogs = true, true
	rt := engine.New(engine.Dependencies{AppConfigPaths: paths, Logger: f.log, Pool: f.pool, Probe: probe})
	defer rt.Close()
	if err := wiring.Install(rt); err != nil {
		return err
	}
	for _, path := range paths {
		if err := api.TriggerInit(path); err != nil {
			return err
		}
	}

	ctx, cancel := context.WithCancel(ctx)
	ready, done := make(chan struct{}), make(chan struct{})
	completed := make(chan error)
	go func() {
		defer close(done)
		close(ready)
		for {
			task, ok := f.pool.next(ctx)
			if !ok {
				return
			}
			f.workerEvidenceCount = 0
			err := f.execute(ctx, task)
			f.pool.mu.Lock()
			f.pool.busy = false
			finished := perftrace.Now()
			f.pool.mu.Unlock()
			perftrace.Save(finished, "D15.finished", perftrace.Task(task))
			select {
			case completed <- err:
			case <-ctx.Done():
				return
			}
		}
	}()
	defer func() { cancel(); <-done }()
	<-ready
	runtimeStats("ready")
	failures := 0
	if err := waitForCapacity(ctx, probe.Linux); err != nil {
		return err
	}
	count := 150
	if strings.HasPrefix(prefix, "smoke-") {
		count = 3
	}
	for i := 1; i <= count; i++ {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		id := fmt.Sprintf("%s-%03d", prefix, i)
		probe.snapshot, probe.err = resource.Snapshot{}, nil
		input, err := f.publish(submission{App: "chain", Bucket: "input", Key: "ready", SessionID: id, Values: []int64{10}}, contract.TaskInvocation{})
		var output shm.ObjRef
		var value uint64
		var size int
		var taskID string
		if err == nil {
			select {
			case err = <-completed:
			case <-ctx.Done():
				return ctx.Err()
			}
			if err == nil {
				e := f.workerEvidence[0]
				taskID = e.task.TaskID
				output, err = shm.ParseObjRef(e.outputRef)
				if err == nil {
					var payload []byte
					payload, err = f.sdk.Get(&output)
					size = len(payload)
					if size == 8 {
						value = binary.LittleEndian.Uint64(payload)
					}
					if err == nil && (e.input != 10 || e.task.SessionID != id || e.task.DataAddr != input.String() || e.task.FuncName != "A" || size != 8 || value != 200010010) {
						err = fmt.Errorf("invalid task or output: %+v size=%d value=%d", e.task, size, value)
					}
				}
			}
		}
		released := 0
		for _, obj := range []shm.ObjRef{input, output} {
			if obj.Len == 0 {
				continue
			}
			if releaseErr := f.sdk.Consume(&obj); releaseErr != nil {
				return releaseErr
			}
			if _, getErr := f.sdk.Get(&obj); getErr != shm.ErrStaleRef {
				return fmt.Errorf("expected stale reference after consume: %v, got %v", obj, getErr)
			}
			released++
		}
		stats := f.sdk.Stats()
		s := probe.snapshot
		slog.Info("sample", "session_id", id, "task_id", taskID,
			"input_ref", input.String(), "output_ref", output.String(), "value", value, "size", size, "error", err, "probe_error", probe.err,
			"cpu_available", s.CPUAvailable, "cpu_used", s.CPUUsed, "memory_available", s.MemoryAvailable,
			"snapshot_ns", s.SampledAtMonotonicRawNS, "released", released, "stats", stats)
		if stats.FreeSlots != 32 || stats.AllocFail+stats.DoubleFree+stats.RingFull != 0 {
			return fmt.Errorf("SHM check: %+v", stats)
		}
		if err != nil {
			failures++
			break
		}
	}
	runtimeStats("finished")
	if failures != 0 {
		return fmt.Errorf("%d failed attempts", failures)
	}
	return nil
}

// Only preflight waits for fresh probe windows. Never retry an invocation.
func waitForCapacity(parent context.Context, probe *resource.Linux) error {
	ctx, cancel := context.WithTimeout(parent, 30*time.Second)
	defer cancel()
	updates, err := probe.SubscribeSnapshotUpdates(ctx)
	if err != nil {
		return err
	}
	var last uint64
	consecutive := 0
	for u := range updates {
		s := u.Snapshot
		slog.Info("preflight", "sequence", u.Sequence, "snapshot_ns", u.SampledAtMonotonicRawNS, "cpu_available", s.CPUAvailable, "memory_available", s.MemoryAvailable)
		if u.Sequence != last+1 {
			consecutive = 0
		}
		last = u.Sequence
		if s.CPUAvailable >= 1.8 && s.MemoryAvailable >= 8<<20 && u.SampledAtMonotonicRawNS > 0 {
			consecutive++
			if consecutive == 3 {
				return nil
			}
		} else {
			consecutive = 0
		}
	}
	return fmt.Errorf("three consecutive eligible snapshots unavailable: %w", ctx.Err())
}
