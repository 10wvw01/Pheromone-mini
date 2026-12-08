package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"testing"
	"time"
)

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
