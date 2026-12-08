package ipc

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"runtime"
	"testing"
	"time"
)

func TestUnixNodeIPCUsesRealSocket(t *testing.T) {
	if runtime.GOOS != "linux" {
		t.Skip("V0.7.0 UDS integration is Linux-only")
	}
	socketPath := filepath.Join(t.TempDir(), "node.sock")
	listener, err := ListenUnix(socketPath, 0700, 0600)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		done <- ServeListener(ctx, listener, NodeProtocol, 1<<20, func(_ context.Context, _ *Peer, req IncomingRequest) (any, error) {
			var payload struct {
				Value string `json:"value"`
			}
			if err := json.Unmarshal(req.Payload, &payload); err != nil {
				return nil, err
			}
			return map[string]string{"echo": payload.Value}, nil
		})
	}()

	deadline := time.Now().Add(time.Second)
	var client *Conn
	for time.Now().Before(deadline) {
		client, err = DialUnix(ctx, socketPath, NodeProtocol, 1<<20)
		if err == nil {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	if err != nil {
		cancel()
		t.Fatal(err)
	}
	identity, err := NewRequestIdentity(NodeProtocol)
	if err != nil {
		t.Fatal(err)
	}
	req, err := identity.NewNodeRequest("REGISTER_PROCESS", map[string]string{"value": "source-A"})
	if err != nil {
		t.Fatal(err)
	}
	var response struct {
		Echo string `json:"echo"`
	}
	if err := client.CallNode(ctx, req, &response); err != nil {
		t.Fatal(err)
	}
	if response.Echo != "source-A" {
		t.Fatalf("echo = %q", response.Echo)
	}
	_ = client.Close()
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if _, err := os.Lstat(socketPath); !os.IsNotExist(err) {
		t.Fatalf("socket path should be unlinked on close, stat error=%v", err)
	}
}
