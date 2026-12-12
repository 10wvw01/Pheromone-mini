package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestDisconnectIsNotDefiniteRemoteRejection 验证断线结果与远端明确拒绝的区别。
// 参数：t 为测试上下文，用于断言及清理。
func TestDisconnectIsNotDefiniteRemoteRejection(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	defer serverSide.Close()
	client, err := NewConn(clientSide, NodeProtocol, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	identity, err := NewRequestIdentity(NodeProtocol)
	if err != nil {
		t.Fatal(err)
	}
	req, err := identity.NewNodeRequest("REGISTER_PROCESS", nil)
	if err != nil {
		t.Fatal(err)
	}
	go func() {
		_, _ = ReadFrame(serverSide, 1024)
		_ = serverSide.Close()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	err = client.CallNode(ctx, req, nil)
	var remote *RemoteError
	if err == nil || errors.As(err, &remote) {
		t.Fatalf("disconnect must be a transport error, got %v", err)
	}

	// Reconnect with the same identity and original envelope, not a new ID.
	clientSide2, serverSide2 := net.Pipe()
	defer serverSide2.Close()
	ctx2, cancel2 := context.WithTimeout(context.Background(), time.Second)
	defer cancel2()
	go func() {
		_ = ServeConn(ctx2, serverSide2, NodeProtocol, 1024, func(_ context.Context, _ *Peer, got IncomingRequest) (any, error) {
			if got.RequestID != req.RequestID || got.RequestSequence != req.RequestSequence {
				return nil, errors.New("request identity changed on reconnect")
			}
			return map[string]bool{"accepted": true}, nil
		})
	}()
	reconnected, err := NewConn(clientSide2, NodeProtocol, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer reconnected.Close()
	var result struct {
		Accepted bool `json:"accepted"`
	}
	if err := reconnected.CallNode(ctx2, req, &result); err != nil || !result.Accepted {
		t.Fatalf("replay failed: %+v, %v", result, err)
	}
}

// TestCancelBlockedWriteClosesConnection 验证取消阻塞写入时连接关闭。
// 参数：t 为测试上下文，用于断言及清理。
func TestCancelBlockedWriteClosesConnection(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	defer serverSide.Close()
	client, err := NewConn(clientSide, NodeProtocol, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	identity, err := NewRequestIdentity(NodeProtocol)
	if err != nil {
		t.Fatal(err)
	}
	req, err := identity.NewNodeRequest("REGISTER_PROCESS", nil)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- client.CallNode(ctx, req, nil) }()
	select {
	case err := <-result:
		if err == nil {
			t.Fatal("blocked write unexpectedly succeeded")
		}
	case <-time.After(2 * time.Second):
		t.Fatal("cancelled write did not unblock")
	}
}

// TestEventBufferOverflowDisconnects 验证事件缓冲溢出时连接终止。
// 参数：t 为测试上下文，用于断言及清理。
func TestEventBufferOverflowDisconnects(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	defer serverSide.Close()
	client, err := NewConn(clientSide, NodeProtocol, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	go func() {
		for i := 0; i <= cap(client.events); i++ {
			body, err := json.Marshal(EventEnvelope{ProtocolVersion: ProtocolVersion, MessageType: "PROCESS_STATE_CHANGED", EventID: "overflow-test", EventSequence: uint64(i + 1), Payload: json.RawMessage("{}")})
			if err != nil || WriteFrame(serverSide, body, 1024) != nil {
				return
			}
		}
	}()
	select {
	case <-client.Done():
		if !errors.Is(client.Err(), ErrEventBufferFull) {
			t.Fatalf("overflow error = %v", client.Err())
		}
	case <-time.After(2 * time.Second):
		t.Fatal("event overflow was not detected")
	}
}

// TestOversizeRequestLeavesConnectionUsable 验证超长请求被拒绝后连接仍可用。
// 参数：t 为测试上下文，用于断言及清理。
func TestOversizeRequestLeavesConnectionUsable(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	go func() {
		_ = ServeConn(ctx, serverSide, NodeProtocol, 512, func(context.Context, *Peer, IncomingRequest) (any, error) {
			return nil, nil
		})
	}()
	client, err := NewConn(clientSide, NodeProtocol, 512)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	identity, err := NewRequestIdentity(NodeProtocol)
	if err != nil {
		t.Fatal(err)
	}
	oversize, err := identity.NewNodeRequest("REGISTER_PROCESS", map[string]string{"value": strings.Repeat("x", 512)})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CallNode(ctx, oversize, nil); !errors.Is(err, ErrFrameTooBig) {
		t.Fatalf("oversize request error = %v", err)
	}
	valid, err := identity.NewNodeRequest("REGISTER_PROCESS", nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CallNode(ctx, valid, nil); err != nil {
		t.Fatalf("valid call after oversize request: %v", err)
	}
}

// TestPreviousCallCleanupPreservesReplay 验证旧调用清理不会删除重放调用的等待项。
// 参数：t 为测试上下文，用于断言及清理。
func TestPreviousCallCleanupPreservesReplay(t *testing.T) {
	previous := make(chan callResult, 1)
	replay := make(chan callResult, 1)
	client := &Conn{pending: map[string]chan callResult{"test:1": replay}}
	client.removePending("test:1", previous)
	if client.pending["test:1"] != replay {
		t.Fatal("cleanup removed the newer call")
	}
}

// TestQueueResponseTimeoutReplaysOriginalEnvelope 验证 Queue 响应超时后重发原信封。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueResponseTimeoutReplaysOriginalEnvelope(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	identity, err := NewRequestIdentity(QueueProtocol)
	if err != nil {
		t.Fatal(err)
	}
	req, err := identity.NewQueueRequest("TRY_WRITE", map[string]string{"task_id": "task-1"})
	if err != nil {
		t.Fatal(err)
	}
	clientSide, serverSide := net.Pipe()
	received := make(chan IncomingRequest, 2)
	release := make(chan struct{})
	var calls atomic.Int32
	go func() {
		_ = ServeConn(ctx, serverSide, QueueProtocol, 1024, func(ctx context.Context, _ *Peer, got IncomingRequest) (any, error) {
			attempt := calls.Add(1)
			received <- got
			if attempt == 1 {
				select {
				case <-release:
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}
			return map[string]bool{"accepted": true}, nil
		})
	}()
	client, err := NewConn(clientSide, QueueProtocol, 1024)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	timeout, stop := context.WithTimeout(ctx, 250*time.Millisecond)
	defer stop()
	if err := client.CallQueue(timeout, req, nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("waiting for first response: %v", err)
	}
	var response struct {
		Accepted bool `json:"accepted"`
	}
	if err := client.CallQueue(ctx, req, &response); err != nil || !response.Accepted {
		t.Fatalf("replay result: %+v, %v", response, err)
	}
	close(release)
	for range 2 {
		select {
		case got := <-received:
			if got.RequestID != req.RequestID || got.ClientInstanceID != req.ClientInstanceID ||
				got.RequestSequence != req.RequestSequence || got.MessageType != req.MessageType ||
				got.RequestCreatedMonotonicRawNS != req.RequestCreatedMonotonicRawNS || string(got.Payload) != string(req.Payload) {
				t.Fatalf("request changed on replay: %+v", got)
			}
		case <-ctx.Done():
			t.Fatal("request was not received")
		}
	}
}
