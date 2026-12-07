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
	"triggerEngine/internal/nodeconfig"
)

type Request struct {
	Version  uint16                `json:"version"`
	Op       string                `json:"op"`
	ID       string                `json:"process_id,omitempty"`
	Instance string                `json:"instance_id,omitempty"`
	Load     Load                  `json:"load"`
	Resource contract.ResourceSpec `json:"resource"`
}

type Response struct {
	Error      string    `json:"error,omitempty"`
	Candidates []Process `json:"candidates,omitempty"`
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
	default:
		err = fmt.Errorf("unknown operation %q", req.Op)
	}
	if err != nil {
		out.Error = err.Error()
	}
	return out
}

// RunControl is the first Node Scheduler milestone: registry and control IPC.
// Task dispatch and recovery are deliberately not started by this entry point yet.
func RunControl(ctx context.Context, c nodeconfig.Config) error {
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
	slog.Info("NODE_CONTROL_READY", "socket", socket)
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
			_ = json.NewEncoder(conn).Encode(handle(r, req, time.Now()))
		} else {
			_ = json.NewEncoder(conn).Encode(Response{Error: "invalid request"})
		}
		_ = conn.Close()
	}
}
