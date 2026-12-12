package ipc

import (
	"context"
	"encoding/json"
	"net"
	"os"
	"path/filepath"
	"testing"
	"time"
)

// TestUnixNodeIPCUsesRealSocket 验证 Node IPC 可通过实际 Unix 套接字运行。
// 参数：t 为测试上下文，用于断言及清理。
func TestUnixNodeIPCUsesRealSocket(t *testing.T) {
	socketPath := filepath.Join(t.TempDir(), "ipc", "node.sock")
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

// TestUnixListenerProtectsActiveSocketAndExistingDirectory 验证创建监听器时保护活动套接字及已有目录。
// 参数：t 为测试上下文，用于断言及清理。
func TestUnixListenerProtectsActiveSocketAndExistingDirectory(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "queue.sock")
	listener, err := ListenUnix(path, 0700, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	if second, err := ListenUnix(path, 0700, 0600); err == nil {
		second.Close()
		t.Fatal("replaced active socket")
	}
	if _, err := ListenUnix(filepath.Join(dir, "other.sock"), 0755, 0600); err == nil {
		t.Fatal("modified existing directory mode")
	}
	info, err := os.Stat(dir)
	if err != nil || info.Mode().Perm() != 0700 {
		t.Fatalf("existing directory changed: %v", err)
	}
}

// TestUnixListenerRecoversStaleSocket 验证能在陈旧套接字路径上重新监听。
// 参数：t 为测试上下文，用于断言及清理。
func TestUnixListenerRecoversStaleSocket(t *testing.T) {
	dir := t.TempDir()
	if err := os.Chmod(dir, 0700); err != nil {
		t.Fatal(err)
	}
	path := filepath.Join(dir, "stale.sock")
	addr := &net.UnixAddr{Name: path, Net: "unix"}
	old, err := net.ListenUnix("unix", addr)
	if err != nil {
		t.Fatal(err)
	}
	old.SetUnlinkOnClose(false)
	if err := old.Close(); err != nil {
		t.Fatal(err)
	}
	listener, err := ListenUnix(path, 0700, 0600)
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
}
