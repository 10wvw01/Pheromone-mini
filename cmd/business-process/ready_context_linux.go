//go:build linux

package main

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/ipc"
	"triggerEngine/shm"
)

// readyContext is enabled only in the diagnostic fixture. Its mailboxes run
// callbacks on the existing control goroutine or the actual single worker,
// never on a newly spawned stand-in goroutine.
type readyContext struct {
	mode    string
	control chan func()
	worker  chan func()
	mu      sync.Mutex
	records []readyPublication
}

type readyPublication struct {
	session, bucket, token, producer, actor string
}

func newReadyContext(mode string) *readyContext {
	return &readyContext{mode: mode, control: make(chan func()), worker: make(chan func())}
}

func (r *readyContext) validate(unblocked, deferred bool) error {
	if (r.mode != "isolate" && r.mode != "native" && r.mode != "swap") || !unblocked || !deferred {
		return fmt.Errorf("ready-context requires isolate/native/swap, unblocked and deferred worker logs")
	}
	return nil
}

// The result channel is buffered so cancellation cannot strand the executing
// goroutine. Mailbox handoff and all diagnostic reporting lie outside T02–T03.
func readyJob[T any](ctx context.Context, mailbox chan func(), work func() (T, error)) (T, error) {
	type result struct {
		value T
		err   error
	}
	done := make(chan result, 1)
	var zero T
	select {
	case mailbox <- func() {
		value, err := work()
		done <- result{value, err}
	}:
	case <-ctx.Done():
		return zero, ctx.Err()
	}
	select {
	case r := <-done:
		return r.value, r.err
	case <-ctx.Done():
		return zero, ctx.Err()
	}
}

func (f *chainFixture) publishReadyContext(ctx context.Context, input submission, task contract.TaskInvocation, caller string) (shm.ObjRef, error) {
	actor := caller
	if f.ready.mode == "swap" {
		if caller == "control" {
			actor = "worker"
		} else {
			actor = "control"
		}
	}
	work := func() (shm.ObjRef, error) {
		ref, err := f.publish(input, task)
		if err == nil {
			f.ready.mu.Lock()
			f.ready.records = append(f.ready.records, readyPublication{input.SessionID, input.Bucket, ref.String(), task.TaskID, actor})
			f.ready.mu.Unlock()
		}
		return ref, err
	}
	if actor == caller {
		return work()
	}
	if actor == "worker" {
		return readyJob(ctx, f.ready.worker, work)
	}
	return readyJob(ctx, f.ready.control, work)
}

// Called only from the control goroutine after the original worker quiescence
// check; do not emit evidence during the chain.
func (r *readyContext) flush(log *slog.Logger) {
	r.mu.Lock()
	rows := r.records
	r.records = nil
	r.mu.Unlock()
	for _, row := range rows {
		ipc.ControlEvent(log, "Chain ready publication", "session_id", row.session,
			"bucket", row.bucket, "data_addr", row.token, "producer_task_id", row.producer,
			"actor", row.actor, "mode", r.mode)
	}
}

type readyProbeSpec struct {
	actor      string
	continuous bool
}

func readySpec(group string) (readyProbeSpec, error) {
	switch group {
	case "E1":
		return readyProbeSpec{"control", false}, nil
	case "E2":
		return readyProbeSpec{"control", true}, nil
	case "E3":
		return readyProbeSpec{"worker", false}, nil
	case "E4":
		return readyProbeSpec{"worker", true}, nil
	default:
		return readyProbeSpec{}, fmt.Errorf("unknown ready-probe group %q", group)
	}
}

func readyPause(ctx context.Context, delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (f *chainFixture) runReadyProbe(ctx context.Context, session, group string, idleMS, prewarm int) error {
	spec, err := readySpec(group)
	if err != nil {
		return err
	}
	if idleMS < 1 || idleMS > 1000 || prewarm < 1 || prewarm > 16 {
		return fmt.Errorf("invalid ready-probe parameters")
	}
	f.pool.mu.Lock()
	idle := !f.pool.busy && len(f.pool.tasks) == 0 && f.workerEvidenceCount == 0
	f.pool.mu.Unlock()
	if !idle || f.pending() != 0 || f.sdk.Stats().FreeSlots != uint64(chainDataConfig.SlotCount) {
		return fmt.Errorf("ready-probe requires a settled empty fixture")
	}
	work := func() ([]string, error) {
		refs := make([]shm.ObjRef, 0, prewarm+1)
		input := submission{App: "chain", Bucket: "ready_context_probe", Key: "ready",
			SessionID: session, Values: []int64{10}}
		put := func() error {
			ref, err := f.publish(input, contract.TaskInvocation{})
			if err != nil {
				return err
			}
			refs = append(refs, ref)
			return nil
		}
		delay := time.Duration(idleMS) * time.Millisecond
		if spec.continuous {
			if err := readyPause(ctx, delay); err != nil {
				return nil, err
			}
		}
		for i := 0; i < prewarm; i++ {
			if err := put(); err != nil {
				return nil, err
			}
		}
		if !spec.continuous {
			if err := readyPause(ctx, delay); err != nil {
				return nil, err
			}
		}
		if err := put(); err != nil {
			return nil, err
		}
		// Validate and reclaim only after all measured operations. All groups
		// hold the same number of objects at the measured commit.
		tokens := make([]string, 0, len(refs))
		for _, ref := range refs {
			data, err := f.sdk.Get(&ref)
			if err != nil || len(data) != 8 || binary.LittleEndian.Uint64(data) != 10 {
				return nil, fmt.Errorf("ready-probe payload invalid: %v", err)
			}
			tokens = append(tokens, ref.String())
			if err := f.sdk.Consume(&ref); err != nil {
				return nil, err
			}
			if _, err := f.sdk.Get(&ref); !errors.Is(err, shm.ErrStaleRef) {
				return nil, fmt.Errorf("ready-probe reference remains valid: %v", err)
			}
		}
		return tokens, nil
	}
	var tokens []string
	if spec.actor == "worker" {
		tokens, err = readyJob(ctx, f.ready.worker, work)
	} else {
		tokens, err = work()
	}
	if err != nil {
		return err
	}
	f.pool.mu.Lock()
	idle = !f.pool.busy && len(f.pool.tasks) == 0 && f.workerEvidenceCount == 0
	f.pool.mu.Unlock()
	stats := f.sdk.Stats()
	if !idle || f.pending() != 0 || stats.FreeSlots != uint64(chainDataConfig.SlotCount) ||
		stats.AllocFail != 0 || stats.DoubleFree != 0 || stats.RingFull != 0 {
		return fmt.Errorf("ready-probe did not settle: %+v", stats)
	}
	ipc.ControlEvent(f.log, "Chain ready probe completed", "session_id", session, "group", group,
		"actor", spec.actor, "continuous", spec.continuous, "idle_ms", idleMS, "prewarm", prewarm,
		"refs", tokens, "data_addr", tokens[len(tokens)-1], "free_slots", stats.FreeSlots)
	return nil
}
