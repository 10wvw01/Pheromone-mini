package ipc_test

import (
	"context"
	"encoding/binary"
	"errors"
	"net"
	"os"
	"strings"
	"sync"
	"testing"
	"time"
	"triggerEngine/internal/platform/config"
	"triggerEngine/mock/ipc"
)

func TestFraming(t *testing.T) {
	s := config.Read()
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	go func() {
		for range 2 {
			body := []byte(`{"version":"ipc-v1","type":"DP_HELLO"}`)
			for _, x := range append(binary.BigEndian.AppendUint32(nil, uint32(len(body))), body...) {
				a.Write([]byte{x})
			}
		}
	}()
	for range 2 {
		if f, e := (ipc.Link{Conn: b, Cfg: s}).ReadFrame(); e != nil || f.Type != "DP_HELLO" {
			t.Fatal(f, e)
		}
	}
	for _, n := range []uint32{0, uint32(s.Frame + 1)} {
		go a.Write(binary.BigEndian.AppendUint32(nil, n))
		if _, e := (ipc.Link{Conn: b, Cfg: s}).ReadFrame(); e == nil {
			t.Fatal(n)
		}
	}
}
func TestRPC(t *testing.T) {
	s := config.Read()
	p := t.TempDir() + "/sock"
	ctx := t.Context()
	f := ipc.Request("DP_HELLO", "app", 1)
	if e := ipc.Call(ctx, s, p, f, nil); !errors.Is(e, os.ErrNotExist) {
		t.Fatal(e)
	}
	e := ipc.Serve(ctx, s, p, func(l ipc.Link, f ipc.Frame) (any, error) {
		switch f.Type {
		case "MISMATCH":
			r := f.Reply(1, nil)
			r.RequestID = "other"
			l.WriteFrame(r)
			return nil, ipc.Handled
		case "SLOW":
			time.Sleep(60 * time.Millisecond)
		}
		return f.Payload, nil
	})
	if e != nil {
		t.Fatal(e)
	}
	info, e := os.Stat(p)
	if e != nil || info.Mode().Perm() != 0660 {
		t.Fatal(info, e)
	}
	if os.Geteuid() != 0 {
		os.Chmod(p, 0)
		e = ipc.Call(ctx, s, p, f, nil)
		os.Chmod(p, 0660)
		if e == nil || !strings.Contains(e.Error(), "PERMISSION_DENIED") {
			t.Fatal(e)
		}
	}
	bad := f
	bad.Version = "ipc-v0"
	if e = ipc.Call(ctx, s, p, bad, nil); e == nil || e.Error() != "UNSUPPORTED_VERSION" {
		t.Fatal(e)
	}
	if e = ipc.Call(ctx, s, p, ipc.Request("MISMATCH", "app", nil), nil); e == nil || e.Error() != "INVALID_RESPONSE" {
		t.Fatal(e)
	}
	short, stop := context.WithTimeout(ctx, 10*time.Millisecond)
	defer stop()
	if ipc.Call(short, s, p, ipc.Request("SLOW", "app", nil), nil) == nil {
		t.Fatal("timeout")
	}
	var wg sync.WaitGroup
	for i := range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range 20 {
				n := i*20 + j
				var got int
				if e := ipc.Call(ctx, s, p, ipc.Request("ECHO", "test", n), &got); e != nil || got != n {
					t.Error(n, got, e)
				}
			}
		}()
	}
	wg.Wait()
}
