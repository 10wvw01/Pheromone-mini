package ipc

import (
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net"
	"os"
	"strings"
	"syscall"
	"time"
	"triggerEngine/internal/platform/config"
	c "triggerEngine/pkg/contract"
)

const Version = "ipc-v1"

type Frame = IPCEnvelope
type Link struct {
	net.Conn
	Cfg config.Service
}

func New(kind, id, app string, v any) Frame {
	b, e := json.Marshal(v)
	if e != nil {
		panic(e)
	}
	return Frame{Version, id, kind, app, b, nil}
}
func (f Frame) Decode(v any) error {
	if json.Unmarshal(f.Payload, v) != nil {
		return errors.New("INVALID_ARGUMENT")
	}
	return nil
}
func response(k string) string {
	switch k {
	case "TASK_DISPATCH":
		return "TASK_ACK"
	case "MESSAGE_DELIVER":
		return "MESSAGE_ACK"
	case "EVENT_NOTIFY":
		return "EVENT_ACK"
	case "TASK_STATUS", "DP_HELLO", "NODE_HELLO", "SUBSCRIBE_EVENTS", "DP_HEARTBEAT", "RUNTIME_HEARTBEAT":
		return k + "_ACK"
	}
	return k + "_RESP"
}
func (f Frame) Reply(v any, e error) Frame {
	r := New(response(f.Type), f.RequestID, f.AppName, v)
	if e != nil {
		r.Error = &IPCError{strings.Fields(e.Error())[0], e.Error()}
	}
	return r
}
func (l Link) valid(f Frame, n int) bool {
	return n <= l.Cfg.Frame && (n <= l.Cfg.Control || f.Type == "PUT_OBJECT" || f.Type == "GET_OBJECT_RESP")
}
func (l Link) WriteFrame(f Frame) error {
	b, e := json.Marshal(f)
	if e != nil || !l.valid(f, len(b)) {
		return errors.New("INVALID_FRAME")
	}
	var h [4]byte
	binary.BigEndian.PutUint32(h[:], uint32(len(b)))
	for _, p := range [][]byte{h[:], b} {
		for len(p) > 0 {
			n, e := l.Write(p)
			if e != nil {
				return e
			}
			if n == 0 {
				return io.ErrShortWrite
			}
			p = p[n:]
		}
	}
	return nil
}
func (l Link) ReadFrame() (f Frame, e error) {
	var h [4]byte
	if _, e = io.ReadFull(l, h[:]); e != nil {
		return
	}
	n := int(binary.BigEndian.Uint32(h[:]))
	if n == 0 || n > l.Cfg.Frame {
		return f, errors.New("INVALID_FRAME")
	}
	b := make([]byte, n)
	if _, e = io.ReadFull(l, b); e != nil {
		return
	}
	if json.Unmarshal(b, &f) != nil || f.Type == "" || !l.valid(f, n) {
		return f, errors.New("INVALID_FRAME")
	}
	if f.Version != Version {
		return f, errors.New("UNSUPPORTED_VERSION")
	}
	return
}
func (l Link) Exchange(f Frame, out any) error {
	if e := l.WriteFrame(f); e != nil {
		return e
	}
	r, e := l.ReadFrame()
	if e != nil {
		return e
	}
	if r.Type != response(f.Type) || r.RequestID != f.RequestID || r.AppName != f.AppName {
		return errors.New("INVALID_RESPONSE")
	}
	if out != nil && len(r.Payload) > 0 && string(r.Payload) != "null" {
		if e = r.Decode(out); e != nil {
			return e
		}
	}
	if r.Error != nil {
		if r.Error.Message == "" {
			return errors.New(r.Error.Code)
		}
		return errors.New(r.Error.Message)
	}
	if out != nil && (len(r.Payload) == 0 || string(r.Payload) == "null") {
		return errors.New("INVALID_RESPONSE")
	}
	return nil
}
func Dial(ctx context.Context, s config.Service, path string) (Link, error) {
	d := net.Dialer{Timeout: s.RPC}
	conn, e := d.DialContext(ctx, "unix", path)
	if errors.Is(e, os.ErrPermission) {
		return Link{}, fmt.Errorf("PERMISSION_DENIED %w", e)
	}
	return Link{conn, s}, e
}
func Call(ctx context.Context, s config.Service, path string, f Frame, out any) error {
	ctx, cancel := context.WithTimeout(ctx, s.RPC)
	defer cancel()
	l, e := Dial(ctx, s, path)
	if e != nil {
		return e
	}
	defer l.Close()
	deadline, _ := ctx.Deadline()
	l.SetDeadline(deadline)
	stop := context.AfterFunc(ctx, func() { l.Close() })
	defer stop()
	return l.Exchange(f, out)
}

type Handler func(Link, Frame) (any, error)

func Serve(ctx context.Context, s config.Service, path string, h Handler) error {
	if fi, e := os.Lstat(path); e == nil {
		if fi.Mode()&os.ModeSocket == 0 {
			return errors.New("not socket")
		}
		conn, e := net.DialTimeout("unix", path, time.Second)
		if e == nil {
			conn.Close()
			return errors.New("socket busy")
		}
		if !errors.Is(e, syscall.ECONNREFUSED) {
			return e
		}
		if e = os.Remove(path); e != nil {
			return e
		}
	}
	ln, e := net.Listen("unix", path)
	if e != nil {
		return e
	}
	if e = os.Chmod(path, 0660); e != nil {
		ln.Close()
		return e
	}
	log.Printf("listen=%s mode=0660", path)
	go func() { <-ctx.Done(); ln.Close() }()
	slots := make(chan struct{}, s.Connections)
	go func() {
		for {
			conn, e := ln.Accept()
			if e != nil {
				if ctx.Err() == nil {
					log.Fatal(e)
				}
				return
			}
			select {
			case slots <- struct{}{}:
			default:
				conn.Close()
				continue
			}
			go func(l Link) {
				defer func() { l.Close(); <-slots }()
				l.SetDeadline(time.Now().Add(s.RPC))
				f, e := l.ReadFrame()
				if e != nil {
					log.Print(e)
					if f.Type != "" {
						l.WriteFrame(f.Reply(nil, e))
					}
					return
				}
				var v any
				if f.RequestID == "" || f.Error != nil {
					e = errors.New("INVALID_ARGUMENT")
				} else {
					v, e = h(l, f)
				}
				if errors.Is(e, Handled) {
					return
				}
				if e != nil {
					log.Printf("type=%s err=%v", f.Type, e)
				}

				if err := l.WriteFrame(f.Reply(v, e)); err != nil {
					log.Print(err)
				}
			}(Link{conn, s})
		}
	}()
	return nil
}

var Handled = errors.New("subscription closed")

func Request(k, a string, v any) Frame { return New(k, c.ID(), a, v) }
