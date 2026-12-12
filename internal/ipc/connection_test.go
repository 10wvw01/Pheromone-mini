package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// TestRequestIdentityCreatesSeparatedNodeAndQueueEnvelopes 验证请求标识生成彼此隔离的 Node 与 Queue 信封。
// 参数：t 为测试上下文，用于断言及清理。
func TestRequestIdentityCreatesSeparatedNodeAndQueueEnvelopes(t *testing.T) {
	identity, err := NewRequestIdentity(NodeProtocol)
	if err != nil {
		t.Fatal(err)
	}
	nodeReq, err := identity.NewNodeRequest("REGISTER_PROCESS", map[string]string{"name": "worker"})
	if err != nil {
		t.Fatal(err)
	}
	queueIdentity, err := NewRequestIdentity(QueueProtocol)
	if err != nil {
		t.Fatal(err)
	}
	queueReq, err := queueIdentity.NewQueueRequest("TRY_WRITE", map[string]string{"task_id": "task-1"})
	if err != nil {
		t.Fatal(err)
	}
	if nodeReq.ClientInstanceID == queueReq.ClientInstanceID {
		t.Fatal("Node IPC and Queue IPC must use independent client identities")
	}
	if nodeReq.RequestSequence != 1 || queueReq.RequestSequence != 1 {
		t.Fatalf("unexpected request sequences: %d, %d", nodeReq.RequestSequence, queueReq.RequestSequence)
	}
	nodeBody, err := json.Marshal(nodeReq)
	if err != nil {
		t.Fatal(err)
	}
	var nodeFields map[string]json.RawMessage
	if err := json.Unmarshal(nodeBody, &nodeFields); err != nil {
		t.Fatal(err)
	}
	if _, exists := nodeFields["request_created_monotonic_raw_ns"]; exists {
		t.Fatal("Node IPC must not carry Queue monotonic timestamp")
	}
	if queueReq.RequestCreatedMonotonicRawNS == 0 {
		t.Fatal("Queue IPC must carry CLOCK_MONOTONIC_RAW timestamp")
	}
	if err := ValidateNodeRequest(nodeReq); err != nil {
		t.Fatal(err)
	}
	if err := ValidateQueueRequest(queueReq); err != nil {
		t.Fatal(err)
	}
}

// TestNodeConnectionCorrelatesConcurrentResponsesAndEvents 验证并发 Node 响应按标识关联且事件独立交付。
// 参数：t 为测试上下文，用于断言及清理。
func TestNodeConnectionCorrelatesConcurrentResponsesAndEvents(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	serverCtx, cancelServer := context.WithCancel(context.Background())
	defer cancelServer()
	go func() {
		_ = ServeConn(serverCtx, serverSide, NodeProtocol, 1<<20, func(ctx context.Context, peer *Peer, req IncomingRequest) (any, error) {
			var payload struct {
				Value string `json:"value"`
			}
			if err := json.Unmarshal(req.Payload, &payload); err != nil {
				return nil, err
			}
			if payload.Value == "slow" {
				time.Sleep(30 * time.Millisecond)
			}
			if payload.Value == "emit" {
				if err := peer.SendEvent(EventEnvelope{EventID: "event-1", EventSequence: 1, MessageType: "PROCESS_STATE_CHANGED", Payload: json.RawMessage(`{"process_state":"READY"}`)}); err != nil {
					return nil, err
				}
			}
			return map[string]string{"value": payload.Value}, nil
		})
	}()
	client, err := NewConn(clientSide, NodeProtocol, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()

	identity, err := NewRequestIdentity(NodeProtocol)
	if err != nil {
		t.Fatal(err)
	}
	slow, err := identity.NewNodeRequest("PROCESS_LOAD_REPORT", map[string]string{"value": "slow"})
	if err != nil {
		t.Fatal(err)
	}
	fast, err := identity.NewNodeRequest("REGISTER_PROCESS", map[string]string{"value": "fast"})
	if err != nil {
		t.Fatal(err)
	}
	type answer struct {
		got string
		err error
	}
	results := make(chan answer, 2)
	var wg sync.WaitGroup
	for _, req := range []NodeRequestEnvelope{slow, fast} {
		wg.Add(1)
		go func(req NodeRequestEnvelope) {
			defer wg.Done()
			var payload struct {
				Value string `json:"value"`
			}
			err := client.CallNode(context.Background(), req, &payload)
			results <- answer{got: payload.Value, err: err}
		}(req)
	}
	wg.Wait()
	close(results)
	seen := map[string]bool{}
	for result := range results {
		if result.err != nil {
			t.Fatal(result.err)
		}
		seen[result.got] = true
	}
	if !seen["slow"] || !seen["fast"] {
		t.Fatalf("responses were not correlated: %v", seen)
	}

	emit, err := identity.NewNodeRequest("UNREGISTER_PROCESS", map[string]string{"value": "emit"})
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CallNode(context.Background(), emit, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case event := <-client.Events():
		if event.MessageType != "PROCESS_STATE_CHANGED" || event.EventSequence != 1 {
			t.Fatalf("unexpected event: %+v", event)
		}
	case <-time.After(time.Second):
		t.Fatal("event was not delivered")
	}
}

// TestQueueConnectionUsesQueueProtocolAndAllowsSameEnvelopeReplay 验证 Queue 线协议和相同信封重放。
// 参数：t 为测试上下文，用于断言及清理。
func TestQueueConnectionUsesQueueProtocolAndAllowsSameEnvelopeReplay(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	serverCtx, cancelServer := context.WithCancel(context.Background())
	defer cancelServer()
	var calls atomic.Int32
	go func() {
		_ = ServeConn(serverCtx, serverSide, QueueProtocol, 1<<20, func(_ context.Context, _ *Peer, req IncomingRequest) (any, error) {
			calls.Add(1)
			if req.RequestCreatedMonotonicRawNS == 0 || req.Protocol != QueueProtocol {
				return nil, errors.New("invalid Queue request metadata")
			}
			return map[string]bool{"accepted": true}, nil
		})
	}()
	client, err := NewConn(clientSide, QueueProtocol, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	identity, err := NewRequestIdentity(QueueProtocol)
	if err != nil {
		t.Fatal(err)
	}
	req, err := identity.NewQueueRequest("TRY_WRITE", map[string]string{"task_id": "task-1"})
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		var result struct {
			Accepted bool `json:"accepted"`
		}
		if err := client.CallQueue(context.Background(), req, &result); err != nil {
			t.Fatal(err)
		}
		if !result.Accepted {
			t.Fatal("Queue response was not decoded")
		}
	}
	if calls.Load() != 2 {
		t.Fatalf("same envelope should be replayable by the transport; handler calls=%d", calls.Load())
	}
	if err := client.CallNode(context.Background(), NodeRequestEnvelope{}, nil); !errors.Is(err, ErrProtocolMismatch) {
		t.Fatalf("cross-protocol call error = %v", err)
	}
}

// TestServeConnReturnsRemoteErrorCode 验证服务端错误码能传到客户端。
// 参数：t 为测试上下文，用于断言及清理。
func TestServeConnReturnsRemoteErrorCode(t *testing.T) {
	clientSide, serverSide := net.Pipe()
	serverCtx, cancelServer := context.WithCancel(context.Background())
	defer cancelServer()
	go func() {
		_ = ServeConn(serverCtx, serverSide, NodeProtocol, 1<<20, func(context.Context, *Peer, IncomingRequest) (any, error) {
			return nil, &RPCError{Code: "PROCESS_NOT_FOUND", Message: "unknown process"}
		})
	}()
	client, err := NewConn(clientSide, NodeProtocol, 1<<20)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	identity, err := NewRequestIdentity(NodeProtocol)
	if err != nil {
		t.Fatal(err)
	}
	req, err := identity.NewNodeRequest("UNREGISTER_PROCESS", map[string]string{"process_id": "missing"})
	if err != nil {
		t.Fatal(err)
	}
	err = client.CallNode(context.Background(), req, nil)
	var remote *RemoteError
	if !errors.As(err, &remote) || remote.Code != "PROCESS_NOT_FOUND" {
		t.Fatalf("remote error = %v", err)
	}
}
