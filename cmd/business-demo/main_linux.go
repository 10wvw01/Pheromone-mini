//go:build linux

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"log"
	"log/slog"
	"os"
	"os/signal"
	"syscall"
	"time"

	"triggerEngine/api"
	"triggerEngine/internal/contract"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/mockdatasdk"
	"triggerEngine/internal/node"
	"triggerEngine/internal/nodeconfig"
	"triggerEngine/internal/queue"
	"triggerEngine/internal/shmqueue"
	"triggerEngine/mockpool"
)

type options struct {
	mode, config, app, id, session, state, target string
	gate                                          string
	submit, busy, discard                         bool
	hold, holdAfter, timeout                      time.Duration
	execution, delivery                           uint
}

func main() {
	var o options
	flag.StringVar(&o.mode, "mode", "serve", "serve, ready, queue-ready, wait, inspect, drained, cleanup")
	flag.StringVar(&o.config, "config", "configs/node.example.json", "node config")
	flag.StringVar(&o.app, "app", "configs/demo.app.json", "app config")
	flag.StringVar(&o.id, "id", "p1", "business process ID")
	flag.StringVar(&o.session, "session", "demo", "unique SDK session")
	flag.StringVar(&o.state, "state", "COMPLETED", "wait state")
	flag.StringVar(&o.target, "target", "", "expected target")
	flag.BoolVar(&o.submit, "submit", false, "mock Actor submits one event")
	flag.BoolVar(&o.busy, "busy", false, "occupy all four mock pools")
	flag.BoolVar(&o.discard, "discard", false, "explicitly authorize offline data deletion")
	flag.DurationVar(&o.hold, "hold", 0, "delay business execution for fault injection")
	flag.DurationVar(&o.holdAfter, "hold-after", 0, "delay completion after output commit for fault injection")
	flag.StringVar(&o.gate, "submit-gate", "", "wait for this file before mock Actor submits")
	flag.DurationVar(&o.timeout, "timeout", 15*time.Second, "readiness/wait timeout")
	flag.UintVar(&o.execution, "execution", 0, "expected execution attempt, 0 ignores")
	flag.UintVar(&o.delivery, "delivery", 0, "expected delivery attempt (when target set)")
	flag.Parse()
	c, err := nodeconfig.Load(o.config)
	if err != nil {
		log.Fatal(err)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, c, o); err != nil {
		log.Fatal(err)
	}
}

func run(ctx context.Context, c nodeconfig.Config, o options) error {
	sdk := &mockdatasdk.SDK{Namespace: c.Namespace}
	switch o.mode {
	case "serve":
		return serve(ctx, c, o, sdk)
	case "queue-ready":
		return wait(ctx, o.timeout, func() error {
			_, err := queue.Notify(c.QueueSocket(), "input")
			return err
		})
	case "ready":
		return wait(ctx, o.timeout, func() error {
			res, err := node.Call(ctx, c.NodeSocket(), node.Request{Op: "status", ID: o.id})
			if err != nil {
				return err
			}
			if res.Process == nil || res.Process.State != node.ProcessReady || res.Process.Load.InvalidReason != "" || res.Process.LoadSequence == 0 ||
				time.Since(res.Process.LoadAt) > time.Duration(c.LoadTTLMS)*time.Millisecond {
				return errors.New("waiting for valid core report")
			}
			want := [4]int{1, 1, 1, 1}
			if o.busy {
				want = [4]int{}
			}
			if res.Process.Load.PoolIdle != want {
				return errors.New("waiting for pool availability")
			}
			return json.NewEncoder(os.Stdout).Encode(res.Process)
		})
	case "wait":
		return wait(ctx, o.timeout, func() error {
			j, err := journal.Open(c.JournalName())
			if err != nil {
				return err
			}
			defer j.Close()
			rows, err := j.List()
			if err != nil {
				return err
			}
			var count int
			var found journal.Record
			for _, r := range rows {
				if r.Task.SessionID == o.session {
					count++
					found = r
				}
			}
			if count != 1 {
				return fmt.Errorf("session task count=%d, expected 1", count)
			}
			if string(found.State) != o.state || (o.target != "" && (found.TargetProcessID != o.target || found.DeliveryAttempt != uint32(o.delivery))) ||
				(o.execution != 0 && found.ExecutionAttempt != uint32(o.execution)) {
				return fmt.Errorf("unexpected task state=%s target=%s delivery=%d execution=%d reason=%s", found.State, found.TargetProcessID, found.DeliveryAttempt, found.ExecutionAttempt, found.LastError)
			}
			return json.NewEncoder(os.Stdout).Encode(found)
		})
	case "inspect":
		r, err := sdk.Inspect(o.session)
		if err != nil {
			return err
		}
		if !r.Committed || r.InputBytes != mockdatasdk.InputSize || r.OutputBytes != mockdatasdk.OutputSize {
			return errors.New("output is not committed")
		}
		return json.NewEncoder(os.Stdout).Encode(r)
	case "drained":
		return wait(ctx, o.timeout, func() error {
			names := []string{c.InputName()}
			for _, id := range c.Processes {
				names = append(names, c.OutputName(id))
			}
			depth := make(map[string]uint64)
			for _, name := range names {
				q, err := shmqueue.OpenQueue(name)
				if err != nil {
					return err
				}
				n, err := q.Depth()
				_ = q.Close()
				if err != nil {
					return err
				}
				depth[name] = n
				if n != 0 {
					return fmt.Errorf("queue %s depth=%d", name, n)
				}
			}
			return json.NewEncoder(os.Stdout).Encode(depth)
		})
	case "cleanup":
		if !o.discard {
			return errors.New("offline cleanup requires -discard")
		}
		return cleanup(c, o.session)
	default:
		return errors.New("unknown mode")
	}
}

func wait(ctx context.Context, timeout time.Duration, fn func() error) error {
	if timeout <= 0 {
		return errors.New("positive timeout required")
	}
	ctx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		err := fn()
		if err == nil {
			return nil
		}
		select {
		case <-ctx.Done():
			return errors.Join(ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

func serve(ctx context.Context, c nodeconfig.Config, o options, sdk *mockdatasdk.SDK) error {
	var adapters [4]api.NodePool
	var pools [4]*mockpool.WorkerPool
	release := make(chan struct{})
	for i := range pools {
		pools[i] = mockpool.NewWorkerPool(1)
		adapters[i] = pools[i]
	}
	defer func() {
		close(release)
		for _, p := range pools {
			p.Close()
		}
	}()
	if o.busy {
		for _, p := range pools {
			if p.TryEnqueue(contract.TaskEnvelope{}, func() { <-release }) != contract.EnqueueAccepted {
				return errors.New("cannot occupy demo pool")
			}
		}
	}
	execute := func(ctx context.Context, task contract.TaskEnvelope) error {
		slog.Info("DEMO_WORKER_START", "pid", os.Getpid(), "process", o.id, "task_id", task.TaskID, "ref", task.DataRef)
		if task.AppName != "node-demo" || task.FuncName != "consume" || task.SOName != "demo.so" {
			return errors.New("unexpected demo function")
		}
		if o.hold > 0 {
			timer := time.NewTimer(o.hold)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
		if err := sdk.Consume(task); err != nil {
			return err
		}
		if o.holdAfter > 0 {
			timer := time.NewTimer(o.holdAfter)
			defer timer.Stop()
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-timer.C:
			}
		}
		return nil
	}
	local, err := api.ConfigureNodeLocal(o.config, o.id, adapters, sdk.Encode, execute)
	if err != nil {
		return err
	}
	defer local.Close()
	if err := api.TriggerInit(o.app); err != nil {
		return err
	}
	if err := wait(ctx, o.timeout, local.Start); err != nil {
		return err
	}
	slog.Info("DEMO_LOCAL_READY", "pid", os.Getpid(), "process", o.id, "instance", local.InstanceID())
	if o.submit {
		// Mock Actor receives an external message and calls the mock SDK.
		// Wait for the real resource sampler and pool state before submitting.
		if err := wait(ctx, o.timeout, func() error {
			r, err := node.Call(ctx, c.NodeSocket(), node.Request{Op: "status", ID: o.id})
			if err != nil {
				return err
			}
			if r.Process == nil || r.Process.LoadSequence == 0 || r.Process.Load.InvalidReason != "" {
				return errors.New("waiting core sample")
			}
			return nil
		}); err != nil {
			return err
		}
		if o.gate != "" {
			if err := wait(ctx, o.timeout, func() error {
				_, err := os.Stat(o.gate)
				return err
			}); err != nil {
				return err
			}
		}
		input := bytes.Repeat([]byte("0123456789abcdef"), mockdatasdk.InputSize/16)
		handle, err := sdk.Write(o.session, input)
		if err != nil {
			return err
		}
		defer sdk.ReleaseHandle(handle)
		slog.Info("DEMO_SDK_COMMITTED", "session", o.session, "bytes", len(input), "pid", os.Getpid())
		event := api.DataReadyEvent{AppName: "node-demo", Bucket: "input", Key: "ready", SessionID: o.session, DataAddr: handle}
		if err := api.EventTriggerNotify(event, api.FunctionIdentity{}); err != nil {
			return err
		}
		slog.Info("DEMO_EVENT_SUBMITTED", "session", o.session, "pid", os.Getpid())
	}
	<-ctx.Done()
	return nil
}

// Acquire all role locks before removing any objects. Do not unlink lock
// inodes: doing so would permit a second owner while a lock is still held.
func cleanup(c nodeconfig.Config, session string) error {
	data, err := mockdatasdk.Name(c.Namespace, session)
	if err != nil {
		return err
	}
	paths := []string{c.QueueSocket() + ".lock", c.NodeSocket() + ".lock"}
	names := []string{c.InputName(), c.JournalName(), data}
	for _, id := range c.Processes {
		paths = append(paths, c.NodeSocket()+"."+id+".consumer.lock")
		names = append(names, c.OutputName(id))
	}
	if err := os.MkdirAll(c.RunDir, 0700); err != nil {
		return err
	}
	var locks []*os.File
	defer func() {
		for _, f := range locks {
			_ = f.Close()
		}
	}()
	for _, path := range paths {
		f, err := os.OpenFile(path, os.O_CREATE|os.O_RDWR, 0600)
		if err != nil {
			return err
		}
		locks = append(locks, f)
		if err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
			return fmt.Errorf("namespace still active: %s: %w", path, err)
		}
	}
	for _, name := range names {
		if err := shmqueue.UnlinkRegion(name); err != nil && !errors.Is(err, syscall.ENOENT) {
			return err
		}
	}
	return nil
}
