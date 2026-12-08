//go:build linux

package node

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"path/filepath"
	"syscall"
	"time"

	"triggerEngine/internal/contract"
	"triggerEngine/internal/journal"
	"triggerEngine/internal/nodeconfig"
	"triggerEngine/internal/processlease"
)

type Request struct {
	Version         uint16                 `json:"version"`
	Op              string                 `json:"op"`
	ID              string                 `json:"process_id,omitempty"`
	Instance        string                 `json:"instance_id,omitempty"`
	TaskID          string                 `json:"task_id,omitempty"`
	DeliveryAttempt uint32                 `json:"delivery_attempt,omitempty"`
	Reason          string                 `json:"reason,omitempty"`
	Check           *journal.ResourceCheck `json:"check,omitempty"`
	Load            Load                   `json:"load"`
	Resource        contract.ResourceSpec  `json:"resource"`
}

type Response struct {
	Error      string          `json:"error,omitempty"`
	Code       string          `json:"code,omitempty"`
	Candidates []Process       `json:"candidates,omitempty"`
	Process    *Process        `json:"process,omitempty"`
	Duplicate  bool            `json:"duplicate,omitempty"`
	Task       *journal.Record `json:"task,omitempty"`
}

// Call sends one bounded control-plane message. Task payloads use SHM.
func Call(ctx context.Context, socket string, req Request) (Response, error) {
	var out Response
	conn, err := (&net.Dialer{Timeout: time.Second}).DialContext(ctx, "unix", socket)
	if err != nil {
		return out, err
	}
	defer conn.Close()
	stop := context.AfterFunc(ctx, func() { _ = conn.Close() })
	defer stop()
	_ = conn.SetDeadline(time.Now().Add(time.Second))
	req.Version = 1
	if err := json.NewEncoder(conn).Encode(req); err != nil {
		return out, err
	}
	if err := json.NewDecoder(io.LimitReader(conn, 1<<16)).Decode(&out); err != nil {
		return out, err
	}
	if out.Error != "" {
		return out, errors.New(out.Error)
	}
	return out, nil
}

func handle(r *Registry, req Request, now time.Time) Response {
	var out Response
	var err error
	if req.Version != 1 {
		return Response{Error: "unsupported IPC version"}
	}
	switch req.Op {
	case "register":
		err = r.Register(req.ID, req.Instance, now)
	case "heartbeat":
		err = r.Heartbeat(req.ID, req.Instance, now)
	case "load":
		err = r.Report(req.ID, req.Instance, req.Load, now)
	case "candidates":
		out.Candidates = r.Candidates(req.Resource, now)
	case "status":
		p, ok := r.Snapshot(req.ID)
		if ok {
			out.Process = &p
		} else {
			err = ErrUnknownProcess
		}
	default:
		err = fmt.Errorf("unknown operation %q", req.Op)
	}
	if err != nil {
		out.Error = err.Error()
	}
	return out
}

// RunControl serves only the control plane, for focused tests.
func RunControl(ctx context.Context, c nodeconfig.Config) error {
	return run(ctx, c, false)
}

// Run starts the formal Node Scheduler control and data planes.
func Run(ctx context.Context, c nodeconfig.Config) error {
	return run(ctx, c, true)
}

func run(ctx context.Context, c nodeconfig.Config, dispatch bool) error {
	if err := c.Validate(); err != nil {
		return err
	}
	socket := c.NodeSocket()
	if err := os.MkdirAll(filepath.Dir(socket), 0700); err != nil {
		return err
	}
	lock, err := os.OpenFile(socket+".lock", os.O_CREATE|os.O_RDWR, 0600)
	if err != nil {
		return err
	}
	defer lock.Close()
	if err := syscall.Flock(int(lock.Fd()), syscall.LOCK_EX|syscall.LOCK_NB); err != nil {
		return fmt.Errorf("node process already running: %w", err)
	}
	if st, err := os.Lstat(socket); err == nil {
		if st.Mode()&os.ModeSocket == 0 {
			return errors.New("refusing to remove non-socket path")
		}
		if err := os.Remove(socket); err != nil {
			return err
		}
	} else if !os.IsNotExist(err) {
		return err
	}
	ln, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer ln.Close()
	if err := os.Chmod(socket, 0600); err != nil {
		return err
	}
	stop := context.AfterFunc(ctx, func() { _ = ln.Close() })
	defer stop()
	r := NewRegistry(c.Processes, time.Duration(c.HeartbeatTTLMS)*time.Millisecond, time.Duration(c.LoadTTLMS)*time.Millisecond)
	var scheduler *Scheduler
	if dispatch {
		scheduler, err = OpenScheduler(c, r)
		if err != nil {
			return err
		}
		defer scheduler.Close()
		workCtx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() {
			defer close(done)
			scheduler.Run(workCtx)
		}()
		defer func() { cancel(); <-done }()
	}
	slog.Info("NODE_CONTROL_READY", "socket", socket, "dispatch", dispatch)
	for {
		conn, err := ln.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			return err
		}
		// Short, bounded requests only; single service loop serializes control
		// operations. Load testing and concurrent handling are later milestones.
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		var req Request
		err = json.NewDecoder(io.LimitReader(conn, 1<<16)).Decode(&req)
		if err == nil {
			var response Response
			if req.Op == "register" && processlease.Managed(req.Instance) && req.Version == 1 {
				response = registerManaged(c, r, req, time.Now())
				if scheduler != nil && response.Error == "" {
					scheduler.Wake()
				}
			} else if scheduler != nil && req.Op == "task_status" && req.Version == 1 {
				rec, e := scheduler.journal.Get(req.TaskID)
				if e != nil {
					response = Response{Error: e.Error()}
				} else {
					response = Response{Task: &rec}
				}
			} else if scheduler != nil && req.Op == "task_resource" {
				response = scheduler.RecordCheck(req, time.Now())
			} else if scheduler != nil && (req.Op == "admission_check" || req.Op == "admission_accept" || req.Op == "admission_reject") {
				response = scheduler.Admission(req, time.Now())
			} else {
				response = handle(r, req, time.Now())
				if scheduler != nil && response.Error == "" && (req.Op == "register" || req.Op == "load") {
					scheduler.Wake()
				}
			}
			_ = json.NewEncoder(conn).Encode(response)
		} else {
			_ = json.NewEncoder(conn).Encode(Response{Error: "invalid request"})
		}
		_ = conn.Close()
	}
}

// A managed client can rejoin after transient IPC loss only while its own
// crash-released instance lock is still held. Replacements must not overlap.
func registerManaged(c nodeconfig.Config, r *Registry, req Request, now time.Time) Response {
	known, held, err := processlease.State(c, req.Instance)
	if err != nil || !known || !held {
		return Response{Error: "instance ownership not held", Code: "STALE_INSTANCE"}
	}
	previousDead := false
	if old, ok := r.Snapshot(req.ID); ok && old.Instance != req.Instance && processlease.Managed(old.Instance) {
		known, held, err = processlease.State(c, old.Instance)
		if err != nil || !known || held {
			return Response{Error: "previous instance ownership not released", Code: "STALE_INSTANCE"}
		}
		previousDead = true
	}
	if err := r.register(req.ID, req.Instance, now, true, previousDead); err != nil {
		return Response{Error: err.Error(), Code: "STALE_INSTANCE"}
	}
	return Response{}
}
