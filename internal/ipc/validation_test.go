package ipc

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"strings"
	"testing"
	"time"
)

// TestStrictRequestEnvelope 验证请求信封的严格解析规则。
// 参数：t 为测试上下文，用于断言及清理。
func TestStrictRequestEnvelope(t *testing.T) {
	identity, err := NewRequestIdentity(NodeProtocol)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := identity.NewNodeRequest("TRY_WRITE", nil); !errors.Is(err, ErrInvalidEnvelope) {
		t.Fatalf("accepted Queue method on Node client: %v", err)
	}
	if _, err := identity.NewNodeRequest("REGISTER_PROCESS", []string{"invalid"}); !errors.Is(err, ErrInvalidEnvelope) {
		t.Fatalf("accepted array payload: %v", err)
	}
	req, err := identity.NewNodeRequest("REGISTER_PROCESS", map[string]string{"value": "ok"})
	if err != nil {
		t.Fatal(err)
	}
	if req.RequestSequence != 1 {
		t.Fatal("invalid request consumed sequence number")
	}
	body, err := json.Marshal(req)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := decodeRequest(NodeProtocol, body); err != nil {
		t.Fatal(err)
	}
	input := string(body)
	for name, invalid := range map[string][]byte{
		"queue timestamp": []byte(strings.Replace(input, "{", "{\"request_created_monotonic_raw_ns\":1,", 1)),
		"duplicate":       []byte(strings.Replace(input, "{", "{\"protocol_version\":1,", 1)),
		"wrong case":      []byte(strings.Replace(input, "protocol_version", "Protocol_Version", 1)),
		"unknown field":   []byte(strings.Replace(input, "{", "{\"extra\":true,", 1)),
		"wrong method":    []byte(strings.Replace(input, "REGISTER_PROCESS", "TRY_WRITE", 1)),
		"trailing":        append(append([]byte{}, body...), []byte("{}")...),
		"invalid utf8":    []byte(strings.Replace(input, "ok", string([]byte{0xff}), 1)),
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := decodeRequest(NodeProtocol, invalid); !errors.Is(err, ErrInvalidEnvelope) {
				t.Fatalf("accepted malformed envelope: %v", err)
			}
		})
	}
	if _, err := decodeRequest(QueueProtocol, body); !errors.Is(err, ErrInvalidEnvelope) {
		t.Fatalf("Node envelope accepted on Queue socket: %v", err)
	}
}

// TestUnsupportedVersionReturnsRPCError 验证不支持的协议版本会收到 RPC 错误。
// 参数：t 为测试上下文，用于断言及清理。
func TestUnsupportedVersionReturnsRPCError(t *testing.T) {
	for _, protocol := range []ProtocolKind{NodeProtocol, QueueProtocol} {
		t.Run(string(protocol), func(t *testing.T) {
			client, server := net.Pipe()
			defer client.Close()
			ctx, cancel := context.WithTimeout(context.Background(), time.Second)
			defer cancel()
			if err := client.SetDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			handlerCalled := make(chan struct{}, 1)
			serverDone := make(chan error, 1)
			go func() {
				serverDone <- ServeConn(ctx, server, protocol, 1024, func(context.Context, *Peer, IncomingRequest) (any, error) {
					handlerCalled <- struct{}{}
					return nil, nil
				})
			}()

			fields := map[string]any{
				"protocol_version":   ProtocolVersion + 1,
				"client_instance_id": "test",
				"request_sequence":   1,
				"request_id":         "test:1",
				"message_type":       "REGISTER_PROCESS",
				"payload":            map[string]string{},
			}
			if protocol == QueueProtocol {
				fields["message_type"] = "LIST_TASK_OUTPUTS"
				fields["request_created_monotonic_raw_ns"] = 1
			}
			body, err := json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			if err := WriteFrame(client, body, 1024); err != nil {
				t.Fatal(err)
			}
			reply, err := ReadFrame(client, 1024)
			if err != nil {
				t.Fatal(err)
			}
			var response ResponseEnvelope
			if err := json.Unmarshal(reply, &response); err != nil {
				t.Fatal(err)
			}
			if response.RequestID != "test:1" || response.Success || response.ErrorCode != "PROTOCOL_VERSION_UNSUPPORTED" {
				t.Fatalf("unexpected response: %+v", response)
			}
			if err := client.Close(); err != nil {
				t.Fatal(err)
			}
			if err := <-serverDone; err != nil {
				t.Fatal(err)
			}
			select {
			case <-handlerCalled:
				t.Fatal("unsupported request reached handler")
			default:
			}
		})
	}
}
